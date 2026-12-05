//! A single peer holding a feed and its keyed blobs, backed by [`Corestore`].
//!
//! Unlike the JS implementation (which has separate `Writer`/`Reader` classes), this ports both
//! into one [`Peer`]: it's a writer when the underlying Hypercore's key pair carries a secret
//! key, and a read-only reader otherwise.
//!
//! A full peer is 4 cores (`keys`, `feed`, `blob_keys`, `blobs`; see `SCHEMA.md`). The `keys` core is
//! bootstrap/discovery indirection: a [`Peer::writer`] writes its other 3 cores' public keys into
//! it once; a [`Peer::reader`] only needs to know the `keys` core's public key up front, and
//! learns the rest by replicating and reading it — mirroring JS `writer.js`'s bootstrap append and
//! `reader.js`'s `keysCore.get(0)`.
//!
//! All 4 cores replicate over one physical connection, multiplexed via
//! [`Corestore::replicate`] — a [`Peer::reader`] can open the `feed`/`blob_keys`/`blobs` cores
//! *after* the connection is already running (once it learns their keys from the `keys` core),
//! and they still attach to that same connection automatically.

use std::time::{Duration, Instant};

use corestore::Corestore;
use hyperbee::Hyperbee;
use hypercore::{
    GetOptions, Hypercore, HypercoreError, PartialKeypair, VerifyingKey,
    hypercore_handshake::CipherTrait, replication::UpdateOptions,
};
use hyperswarm::Topic;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{Feed, KeyedBlobs, KeyedBlobsError, feed::FeedError};

/// Errors produced by [`Peer`].
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum PeerError {
    /// An error from [`Corestore`].
    #[error("error from corestore: {0}")]
    Corestore(#[from] corestore::Error),
    /// An error from the feed.
    #[error("error from feed: {0}")]
    Feed(#[from] FeedError),
    /// An error from the underlying [`Hyperbee`].
    #[error("error from hyperbee: {0}")]
    Hyperbee(#[from] hyperbee::HyperbeeError),
    /// An error from the keyed blobs store.
    #[error("error from keyed blobs: {0}")]
    KeyedBlobs(#[from] KeyedBlobsError),
    /// An error from one of the peer's cores, used directly rather than through the feed or
    /// the keyed blobs.
    #[error("error from hypercore: {0}")]
    Hypercore(#[from] hypercore::HypercoreError),
    /// An error from the swarm, or from the DHT underneath it.
    #[error("error from hyperswarm: {0}")]
    Swarm(#[from] hyperswarm::Error),
    /// Gave up waiting for a peer to supply the `keys` core's bootstrap entry. JS's equivalent
    /// is `reader.js`'s "Could not connect to the writer peer".
    ///
    /// `peers` separates the two failure modes: `0` means nobody announcing this feed's topic
    /// was ever reached, anything higher means a peer connected but never served block 0.
    #[error(
        "timed out after {elapsed:?} waiting for the writer's keys entry \
         ({peers} peer(s) replicating the keys core)"
    )]
    DiscoveryTimeout {
        /// How long the wait lasted.
        elapsed: Duration,
        /// Peers replicating the `keys` core when the wait was abandoned.
        peers: usize,
    },
    /// A writer gave up waiting for its first DHT announce round to complete.
    #[error("timed out after {0:?} announcing this feed on the DHT")]
    AnnounceTimeout(Duration),
    /// JSON encoding or decoding failed — reading the `keys` core's bootstrap entry, or storing
    /// a feed item or metadata value.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    /// A public key in the `keys` entry wasn't validly `base64url`-encoded.
    #[error("error decoding a public key: {0}")]
    KeyEncoding(#[from] data_encoding::DecodeError),
    /// A public key in the `keys` entry didn't decode to 32 bytes.
    #[error("a public key in the keys entry was not 32 bytes")]
    InvalidPublicKeyLength,
    /// A public key in the `keys` entry was not a valid ed25519 point.
    #[error("invalid public key: {0}")]
    InvalidPublicKey(#[from] signature::Error),
}

/// The public keys of a [`Peer`]'s `feed`, `blob_keys`, and `blobs` cores — the payload of the
/// `keys` core's bootstrap entry (JS: `writer.js`'s `keys.append({ keys: {...} })`).
#[derive(Debug, Clone, Copy)]
pub struct PeerKeys {
    /// The feed core's public key.
    pub feed: VerifyingKey,
    /// The `blob_keys` core's public key.
    pub blob_keys: VerifyingKey,
    /// The `blobs` core's public key.
    pub blobs: VerifyingKey,
}

/// On-the-wire (JSON) shape of [`PeerKeys`]. The keys are `base64url`-encoded as JS's
/// `encodedStrFromBuffer`/`bufferFromEncodedStr` do, but the field names are snake_case
/// (`blob_keys`, where JS writes `blobKeys`), as everywhere in hrss's schema (`SCHEMA.md`).
#[derive(Debug, Serialize, Deserialize)]
struct RawPeerKeys {
    feed: String,
    blob_keys: String,
    blobs: String,
}

/// The `keys` core's bootstrap entry: `{ "keys": { "feed": ..., "blob_keys": ..., "blobs": ... } }`.
#[derive(Debug, Serialize, Deserialize)]
struct KeysEntry {
    keys: RawPeerKeys,
}

/// `base64url`-encode a public key. This is the string form of a feed address: what
/// [`Peer::feed_id`] returns and what a reader is given (JS: `encodedStrFromBuffer`, and what
/// `writer.js`'s `discoveryKeyString()` returns).
pub fn encode_public_key(key: &VerifyingKey) -> String {
    data_encoding::BASE64URL_NOPAD.encode(key.as_bytes())
}

/// Decode a `base64url` feed address back into a public key (JS: `bufferFromEncodedStr`).
pub fn decode_public_key(s: &str) -> Result<VerifyingKey, PeerError> {
    let bytes = data_encoding::BASE64URL_NOPAD.decode(s.as_bytes())?;
    let bytes: [u8; 32] = bytes
        .try_into()
        .map_err(|_| PeerError::InvalidPublicKeyLength)?;
    Ok(VerifyingKey::from_bytes(&bytes)?)
}

/// The DHT topic a feed is announced under: the `keys` core's *discovery key*, derived from
/// its *public key* (JS: `keysCore.discoveryKey`).
///
/// The two are deliberately different. The public key is what users share and what grants
/// read access; the discovery key is a one-way hash of it, so announcing on the DHT does not
/// hand the feed's contents to anyone watching the DHT.
pub fn topic_for_keys_core(keys_core_public_key: &VerifyingKey) -> Topic {
    Topic(hypercore_protocol::discovery_key(
        keys_core_public_key.as_bytes(),
    ))
}

impl From<&PeerKeys> for RawPeerKeys {
    fn from(keys: &PeerKeys) -> Self {
        Self {
            feed: encode_public_key(&keys.feed),
            blob_keys: encode_public_key(&keys.blob_keys),
            blobs: encode_public_key(&keys.blobs),
        }
    }
}

impl TryFrom<RawPeerKeys> for PeerKeys {
    type Error = PeerError;

    fn try_from(raw: RawPeerKeys) -> Result<Self, PeerError> {
        Ok(Self {
            feed: decode_public_key(&raw.feed)?,
            blob_keys: decode_public_key(&raw.blob_keys)?,
            blobs: decode_public_key(&raw.blobs)?,
        })
    }
}

/// Downloads of all 4 of a [`Peer`]'s cores, from [`Peer::download_everything`]. Dropping it
/// stops them.
#[must_use = "dropping a PeerDownload stops the download"]
#[derive(Debug)]
pub struct PeerDownload {
    _downloads: [hypercore::replication::Download; 4],
}

/// A peer for a single hyper-rss feed and its keyed blobs. Acts as a writer when it holds the
/// feed core's secret key, and a reader otherwise. See the [module docs](self) for why this
/// replaces JS's separate `Writer`/`Reader` types.
#[derive(Debug)]
pub struct Peer {
    store: Corestore,
    keys: PeerKeys,
    keys_core: Hypercore,
    is_writer: bool,
    feed: Feed,
    keyed_blobs: KeyedBlobs,
    /// Set only by the `*_with_swarm` constructors; see [`crate::swarm`].
    pub(crate) discovery: Option<crate::swarm::Discovery>,
}

impl Peer {
    /// Create a writer: creates (or opens) `{name}-keys`, `name` (feed), `{name}-blobKeys`, and
    /// `{name}-blobs` as locally-owned, writable named cores in `store`. If the `keys` core is
    /// still empty, writes the other 3 cores' public keys into it (JS: `writer.js`'s bootstrap
    /// append, gated on `keys.length === 0`).
    pub async fn writer(store: &Corestore, name: &str) -> Result<Self, PeerError> {
        let feed_hc = store.get_from_name(name).await?;
        let blob_keys_hc = store.get_from_name(&format!("{name}-blobKeys")).await?;
        let blobs_hc = store.get_from_name(&format!("{name}-blobs")).await?;
        let keys_core = store.get_from_name(&format!("{name}-keys")).await?;

        let keys = PeerKeys {
            feed: feed_hc.key_pair().public,
            blob_keys: blob_keys_hc.key_pair().public,
            blobs: blobs_hc.key_pair().public,
        };
        if keys_core.info().length == 0 {
            let entry = KeysEntry {
                keys: RawPeerKeys::from(&keys),
            };
            let bytes = serde_json::to_vec(&entry).expect("KeysEntry always serializes");
            keys_core.append(&bytes).await?;
        }

        Self::from_hypercores(
            store.clone(),
            feed_hc,
            blob_keys_hc,
            blobs_hc,
            keys_core,
            keys,
        )
    }

    /// Bootstrap a reader from just the `keys` core's public key: opens that core, starts
    /// multiplexed replication over `stream` (see [`Peer::add_stream`]), then waits for the
    /// writer's bootstrap entry to learn the other 3 cores' public keys (JS: `reader.js`'s
    /// `keysCore.get(0)`). The `feed`/`blob_keys`/`blobs` cores, opened only *after* this point,
    /// attach to this same already-running connection automatically — no extra streams needed.
    ///
    /// This waits with no internal timeout, matching JS's plain `await`; wrap the call in
    /// [`tokio::time::timeout`] if you want one.
    pub async fn reader(
        store: &Corestore,
        keys_core_public_key: VerifyingKey,
        stream: impl CipherTrait + 'static,
    ) -> Result<Self, PeerError> {
        // TODO(spawn): tracked in ../../TODO.md alongside the other `add_stream` spawn sites.
        tokio::spawn(store.replicate(stream));
        Self::reader_on_store(store, keys_core_public_key, None).await
    }

    /// A reader for the feed whose `keys` core has this public key, replicated by whatever
    /// already replicates `store`: an aggregator's shared
    /// [`SwarmReplication`](crate::SwarmReplication), for example, after joining
    /// [`topic_for_keys_core`]. Waits for the writer's bootstrap entry (JS: `reader.js`'s
    /// `keysCore.get(0)`), then opens the other three cores, which attach to that replication.
    ///
    /// `timeout` of `None` waits forever. Hitting it is a [`PeerError::DiscoveryTimeout`].
    pub async fn reader_on_store(
        store: &Corestore,
        keys_core_public_key: VerifyingKey,
        timeout: Option<Duration>,
    ) -> Result<Self, PeerError> {
        let keys_core = store.get_from_verifying_key(&keys_core_public_key).await?;
        let start = Instant::now();
        let block_zero = keys_core
            .get_with_options(
                0,
                GetOptions {
                    wait: true,
                    timeout,
                },
            )
            .await;
        let keys = keys_from_block_zero(&keys_core, block_zero, start)?;
        Self::from_keys(store, keys_core, keys).await
    }

    /// Open the `feed`/`blob_keys`/`blobs` cores named by a bootstrap entry just read off the
    /// `keys` core. They attach to the already-running connection automatically, so this
    /// needs no stream of its own.
    pub(crate) async fn from_keys(
        store: &Corestore,
        keys_core: Hypercore,
        keys: PeerKeys,
    ) -> Result<Self, PeerError> {
        let feed_hc = store.get_from_verifying_key(&keys.feed).await?;
        let blob_keys_hc = store.get_from_verifying_key(&keys.blob_keys).await?;
        let blobs_hc = store.get_from_verifying_key(&keys.blobs).await?;

        Self::from_hypercores(
            store.clone(),
            feed_hc,
            blob_keys_hc,
            blobs_hc,
            keys_core,
            keys,
        )
    }

    fn from_hypercores(
        store: Corestore,
        feed_hc: Hypercore,
        blob_keys_hc: Hypercore,
        blobs_hc: Hypercore,
        keys_core: Hypercore,
        keys: PeerKeys,
    ) -> Result<Self, PeerError> {
        let feed_key_pair: PartialKeypair = feed_hc.key_pair();
        let is_writer = feed_key_pair.secret.is_some();
        let feed = Feed::new(Hyperbee::from_hypercore(feed_hc)?);
        let keyed_blobs = KeyedBlobs::from_hypercores(blob_keys_hc, blobs_hc)?;
        Ok(Self {
            store,
            keys,
            keys_core,
            is_writer,
            discovery: None,
            feed,
            keyed_blobs,
        })
    }

    /// Whether this peer can append to the feed (it holds the feed core's secret key).
    pub fn is_writer(&self) -> bool {
        self.is_writer
    }

    /// The feed core's public key.
    pub fn public_key(&self) -> VerifyingKey {
        self.keys.feed
    }

    /// The public keys of this peer's `feed`, `blob_keys`, and `blobs` cores.
    pub fn public_keys(&self) -> PeerKeys {
        self.keys
    }

    /// This peer's `keys` core public key — the identifier to share with a [`Peer::reader`] so
    /// it can discover the other 3 cores' keys.
    pub fn keys_core_public_key(&self) -> VerifyingKey {
        self.keys_core.key_pair().public
    }

    /// How many peers are replicating this feed right now, counted on its `keys` core, which
    /// every peer holding the feed replicates alongside the other three. `0` means no one this
    /// peer can sync with is connected: the feed is offline as far as it can tell.
    pub fn connected_peer_count(&self) -> usize {
        self.keys_core.peer_count()
    }

    /// Add a replication connection for this peer: every core currently open (and any opened
    /// later) is multiplexed over `stream` via [`Corestore::replicate`]. Call this once per
    /// physical connection (e.g. once per incoming swarm connection).
    pub async fn add_stream(&self, stream: impl CipherTrait + 'static) -> Result<(), PeerError> {
        // TODO(spawn): tracked in ../../TODO.md alongside the other `add_stream` spawn sites.
        tokio::spawn(self.store.replicate(stream));
        Ok(())
    }

    /// Fetch the newest state of all 4 cores from connected peers (JS: `Peer.update`). Resolves
    /// `Ok(true)` if any core grew, and `Ok(false)` if peers confirmed there is nothing newer,
    /// which is always the answer on a writer.
    ///
    /// This updates each core's *verified length*, not its blocks, which are fetched when read.
    ///
    /// A reader also follows the writer in the background, so `Ok(false)` can mean the news
    /// arrived just before this call: check the data rather than looping until `Ok(true)`.
    ///
    /// With [`UpdateOptions`]'s defaults this waits forever if no peer ever connects, so set
    /// [`UpdateOptions::timeout`] unless a connection is already up. Each core gets the whole
    /// timeout, and they run concurrently.
    pub async fn update(&self, options: UpdateOptions) -> Result<bool, PeerError> {
        let (keys_grew, feed_grew, keyed_blobs_grew) = tokio::try_join!(
            self.keys_core.update(options.clone()),
            self.feed.update(options.clone()),
            self.keyed_blobs.update(options),
        )?;
        Ok(keys_grew || feed_grew || keyed_blobs_grew)
    }

    /// Download every block of all 4 cores, media included, and keep downloading what the
    /// writer appends, for as long as the returned [`PeerDownload`] lives. This is what makes a
    /// reader a seeder: other readers can then fetch the whole feed from it, even with the
    /// writer offline. Without it a reader holds, and so serves, only the blocks it has read.
    ///
    /// Replication must be running, as for [`Peer::update`].
    pub fn download_everything(&self) -> PeerDownload {
        let [blob_keys, blobs] = self.keyed_blobs.download_everything();
        PeerDownload {
            _downloads: [
                self.keys_core.download(0..),
                self.feed.download_everything(),
                blob_keys,
                blobs,
            ],
        }
    }

    /// The peer's feed.
    pub fn feed(&self) -> &Feed {
        &self.feed
    }

    /// The peer's keyed blobs store.
    pub fn keyed_blobs(&self) -> &KeyedBlobs {
        &self.keyed_blobs
    }
}

/// Wait for the writer's bootstrap entry on the `keys` core and decode it (JS: `reader.js`'s
/// `keysCore.get(0)`), calling `refresh` every `lookup_interval` while waiting. That is how
/// the swarm path re-issues its DHT lookup; see [`Peer::reader_with_swarm`] for why it is
/// necessary.
///
/// `timeout` of `None` waits forever. Hitting it is a [`PeerError::DiscoveryTimeout`].
///
/// # Panics
/// If `lookup_interval` is zero.
pub(crate) async fn await_keys_entry(
    keys_core: &Hypercore,
    timeout: Option<Duration>,
    lookup_interval: Duration,
    mut refresh: impl FnMut(),
) -> Result<PeerKeys, PeerError> {
    assert!(
        !lookup_interval.is_zero(),
        "DiscoveryOptions::lookup_interval must be non-zero"
    );
    let start = Instant::now();
    let get_block_zero = keys_core.get_with_options(
        0,
        GetOptions {
            wait: true,
            timeout,
        },
    );
    tokio::pin!(get_block_zero);
    let mut refresh_interval = tokio::time::interval_at(
        tokio::time::Instant::now() + lookup_interval,
        lookup_interval,
    );
    refresh_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let block_zero = loop {
        tokio::select! {
            block_zero = &mut get_block_zero => break block_zero,
            _ = refresh_interval.tick() => refresh(),
        }
    };
    keys_from_block_zero(keys_core, block_zero, start)
}

/// The keys in a waiting `get` of the `keys` core's block 0, begun at `start`. A hypercore
/// timeout becomes [`PeerError::DiscoveryTimeout`].
fn keys_from_block_zero(
    keys_core: &Hypercore,
    block_zero: Result<Option<Vec<u8>>, HypercoreError>,
    start: Instant,
) -> Result<PeerKeys, PeerError> {
    match block_zero {
        Err(HypercoreError::Timeout { .. }) => Err(PeerError::DiscoveryTimeout {
            elapsed: start.elapsed(),
            peers: keys_core.peer_count(),
        }),
        block_zero => decode_keys_entry(block_zero?),
    }
}

/// Decode the `keys` core's block 0, read by a waiting `get`.
fn decode_keys_entry(block_zero: Option<Vec<u8>>) -> Result<PeerKeys, PeerError> {
    let bytes = block_zero.expect("a waiting Hypercore::get resolves with the block, never None");
    let entry: KeysEntry = serde_json::from_slice(&bytes)?;
    PeerKeys::try_from(entry.keys)
}

#[cfg(test)]
pub(crate) mod test {
    use super::*;
    use hypercore::hypercore_handshake::{
        Cipher,
        state_machine::{SecStream, hc_specific::generate_keypair},
    };
    use serde_json::json;
    use tokio_util::compat::TokioAsyncReadCompatExt;
    use uint24le_framing::Uint24LELengthPrefixedFraming;

    use crate::{
        FeedItem, Kind, Metadata,
        feed::test::{item_titled, items_newest_first},
    };

    /// Create a pair of connected in-memory encrypted streams, mirroring
    /// `bee/src/test/replicate.rs`'s helper of the same name.
    fn create_connected_streams() -> (impl CipherTrait + 'static, impl CipherTrait + 'static) {
        let (a_b, b_a) = tokio::io::duplex(64 * 1024);
        let a_b = Uint24LELengthPrefixedFraming::new(a_b.compat());
        let b_a = Uint24LELengthPrefixedFraming::new(b_a.compat());
        let keypair = generate_keypair().unwrap();
        let initiator = Cipher::new(
            Some(Box::new(a_b)),
            SecStream::new_initiator_xx(&[]).unwrap().into(),
        );
        let responder = Cipher::new(
            Some(Box::new(b_a)),
            SecStream::new_responder_xx(&keypair, &[]).unwrap().into(),
        );
        (initiator, responder)
    }

    /// How long [`wait_until`] waits for something to replicate before failing.
    const REPLICATION_BUDGET: Duration = Duration::from_secs(5);

    /// Polls `condition` until it holds. Fails on its first error rather than retrying: once
    /// replication is attached, reads wait for blocks instead of failing on them, so an error
    /// here is a real bug (retrying on errors is what hid the `get` bug fixed in core
    /// `5b6ba0f`).
    pub(crate) async fn wait_until(
        what: &str,
        mut condition: impl AsyncFnMut() -> Result<bool, Box<dyn std::error::Error>>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let start = Instant::now();
        while !condition().await? {
            assert!(
                start.elapsed() < REPLICATION_BUDGET,
                "timed out after {REPLICATION_BUDGET:?} waiting for {what}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Ok(())
    }

    /// Connect a fresh writer and reader `Peer` over one multiplexed connection, carrying all
    /// 4 cores (`keys`, `feed`, `blob_keys`, `blobs`).
    pub(crate) async fn connected_writer_and_reader()
    -> Result<(Peer, Peer), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        let reader = connect_a_reader(&writer).await?;
        Ok((writer, reader))
    }

    pub(crate) async fn unconnected_writer() -> Result<Peer, Box<dyn std::error::Error>> {
        Ok(Peer::writer(&Corestore::new_mem().await, "feed").await?)
    }

    pub(crate) async fn connect_a_reader(
        writer: &Peer,
    ) -> Result<Peer, Box<dyn std::error::Error>> {
        let (a_to_b, b_to_a) = create_connected_streams();
        writer.add_stream(a_to_b).await?;
        let store = Corestore::new_mem().await;
        Ok(Peer::reader(&store, writer.keys_core_public_key(), b_to_a).await?)
    }

    /// [`UpdateOptions`] with a deadline, so a broken `update` fails the test instead of
    /// hanging it.
    pub(crate) fn update_options_with_timeout() -> UpdateOptions {
        UpdateOptions {
            timeout: Some(REPLICATION_BUDGET),
            ..Default::default()
        }
    }

    /// A writer with two items and a multi-block blob, a reader of it (`seeder`), and a reader
    /// connected only to `seeder` (`listener`), which never talks to the writer. Whatever the
    /// listener reads, it got from the seeder. `seed` decides whether the seeder downloads
    /// everything.
    async fn writer_seeder_and_listener(
        seed: bool,
    ) -> Result<(Peer, Peer, Option<PeerDownload>, Peer), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        writer.feed().append(&item_titled("first")).await?;
        writer.feed().append(&item_titled("second")).await?;
        // Four 64 KiB blocks.
        writer.keyed_blobs().put(&[7u8; 200_000], None).await?;

        let seeder = connect_a_reader(&writer).await?;
        let seeding = seed.then(|| seeder.download_everything());
        let (seeder_side, listener_side) = create_connected_streams();
        seeder.add_stream(seeder_side).await?;
        let listener = Peer::reader(
            &Corestore::new_mem().await,
            writer.keys_core_public_key(),
            listener_side,
        )
        .await?;
        Ok((writer, seeder, seeding, listener))
    }

    /// Read the listener's whole feed and its blob, waiting for whatever blocks are missing.
    async fn read_everything(
        writer: &Peer,
        listener: &Peer,
    ) -> Result<(Vec<FeedItem>, Option<Vec<u8>>), Box<dyn std::error::Error>> {
        // The seeder may not have learnt the writer's lengths yet, so `update` can answer
        // "nothing newer" at first. Listing the blob keys reads blocks, so it waits for them.
        wait_until("the listener to learn the writer's lengths", async || {
            listener.update(update_options_with_timeout()).await?;
            Ok(listener.feed().version() == writer.feed().version()
                && !listener.keyed_blobs().get_keys().await?.is_empty())
        })
        .await?;
        let items = items_newest_first(listener.feed()).await?;
        let blob = listener
            .keyed_blobs()
            .get(&crate::BlobKey::of_blob(&[7u8; 200_000]))
            .await?;
        Ok((items, blob))
    }

    /// A reader that downloads everything is a seeder: a reader connected only to it gets the
    /// whole feed, media included.
    #[tokio::test]
    async fn a_reader_that_downloads_everything_seeds_the_whole_feed()
    -> Result<(), Box<dyn std::error::Error>> {
        let (writer, _seeder, _seeding, listener) = writer_seeder_and_listener(true).await?;
        let (items, blob) =
            tokio::time::timeout(REPLICATION_BUDGET, read_everything(&writer, &listener))
                .await
                .expect("timed out reading the feed from the seeder")?;
        let titles: Vec<_> = items
            .iter()
            .map(|item| item.metadata.data["title"].clone())
            .collect();
        assert_eq!(titles, [json!("second"), json!("first")]);
        assert_eq!(blob, Some(vec![7u8; 200_000]));
        Ok(())
    }

    /// The negative control: without `download_everything` the reader holds only what it read
    /// (the `keys` entry), so it cannot serve the feed.
    #[tokio::test]
    async fn a_reader_that_downloads_nothing_cannot_seed_the_feed()
    -> Result<(), Box<dyn std::error::Error>> {
        let (writer, _seeder, _seeding, listener) = writer_seeder_and_listener(false).await?;
        let read = tokio::time::timeout(
            Duration::from_millis(500),
            read_everything(&writer, &listener),
        )
        .await;
        assert!(
            read.is_err(),
            "the listener read the feed from a reader that never downloaded it"
        );
        Ok(())
    }

    #[tokio::test]
    async fn writer_is_writer_reader_is_not() -> Result<(), Box<dyn std::error::Error>> {
        let (writer, reader) = connected_writer_and_reader().await?;
        assert!(writer.is_writer());
        assert!(!reader.is_writer());
        Ok(())
    }

    #[tokio::test]
    async fn reader_discovers_the_writers_keys() -> Result<(), Box<dyn std::error::Error>> {
        let (writer, reader) = connected_writer_and_reader().await?;
        assert_eq!(reader.public_key(), writer.public_key());
        let (w, r) = (writer.public_keys(), reader.public_keys());
        assert_eq!(w.blob_keys, r.blob_keys);
        assert_eq!(w.blobs, r.blobs);
        Ok(())
    }

    /// Everything is written before the reader connects, so its cores start empty and `update`
    /// has to wait for all of them. (Polling `update` for a write made after connecting would
    /// be racy: the reader can pick it up in the background between two calls.)
    #[tokio::test]
    async fn update_brings_a_new_reader_up_to_date_on_every_core()
    -> Result<(), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        let item = item_titled("hello");
        writer.feed().append(&item).await?;
        writer.keyed_blobs().put(b"not really a png", None).await?;

        let reader = connect_a_reader(&writer).await?;
        assert!(reader.update(update_options_with_timeout()).await?);

        assert!(reader.feed().has_key(item.key()).await?);
        assert_eq!(
            reader
                .keyed_blobs()
                .get(&crate::BlobKey::of_blob(b"not really a png"))
                .await?,
            Some(b"not really a png".to_vec())
        );
        Ok(())
    }

    /// The `update_asks_*` tests each leave one core as the only one with news, so `Ok(true)`
    /// can only have come from asking it. Reading the data afterwards would prove nothing: the
    /// reader follows the writer in the background, so a skipped core still catches up.
    #[tokio::test]
    async fn update_asks_the_keys_core() -> Result<(), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        let (a_to_b, b_to_a) = create_connected_streams();
        writer.add_stream(a_to_b).await?;

        // `Peer::reader` would read the keys core before returning, so open one directly.
        let store = Corestore::new_mem().await;
        let keys_core = store
            .get_from_verifying_key(&writer.keys_core_public_key())
            .await?;
        let reader = Peer::from_keys(&store, keys_core, writer.public_keys()).await?;
        reader.add_stream(b_to_a).await?;

        assert!(reader.update(update_options_with_timeout()).await?);
        Ok(())
    }

    #[tokio::test]
    async fn update_asks_the_feed_core() -> Result<(), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        writer.feed().append(&item_titled("hello")).await?;

        let reader = connect_a_reader(&writer).await?;
        assert!(reader.update(update_options_with_timeout()).await?);
        Ok(())
    }

    #[tokio::test]
    async fn update_asks_the_keyed_blobs() -> Result<(), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        writer.keyed_blobs().put(b"not really a png", None).await?;

        let reader = connect_a_reader(&writer).await?;
        assert!(reader.update(update_options_with_timeout()).await?);
        Ok(())
    }

    /// Two of the reader's cores are empty here, and `update` must not wait on them.
    #[tokio::test]
    async fn update_reports_nothing_new_once_a_reader_has_caught_up()
    -> Result<(), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        writer.feed().append(&item_titled("hello")).await?;

        let reader = connect_a_reader(&writer).await?;
        reader.update(update_options_with_timeout()).await?;

        assert!(!reader.update(update_options_with_timeout()).await?);
        Ok(())
    }

    /// A writer's cores are writable, so there is nothing to fetch, and it must not wait for a
    /// peer to tell it so.
    #[tokio::test]
    async fn update_on_a_writer_with_no_peers_returns_false()
    -> Result<(), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        assert!(!writer.update(update_options_with_timeout()).await?);
        Ok(())
    }

    /// This is the stored format (`SCHEMA.md`, layer 3), so changing it breaks every existing feed.
    #[test]
    fn the_keys_entry_serializes_to_the_documented_shape() {
        let key = VerifyingKey::from_bytes(&[
            215, 90, 152, 1, 130, 177, 10, 183, 213, 75, 254, 211, 201, 100, 7, 58, 14, 225, 114,
            243, 218, 166, 35, 37, 175, 2, 26, 104, 247, 7, 81, 26,
        ])
        .expect("a valid public key");
        let keys = PeerKeys {
            feed: key,
            blob_keys: key,
            blobs: key,
        };
        let encoded = encode_public_key(&key);
        assert_eq!(
            serde_json::to_value(KeysEntry {
                keys: RawPeerKeys::from(&keys),
            })
            .unwrap(),
            json!({"keys": {"feed": encoded, "blob_keys": encoded, "blobs": encoded}})
        );
    }

    /// An in-memory writable core standing in for a writer's `keys` core.
    async fn writable_keys_core() -> Hypercore {
        hypercore::HypercoreBuilder::new(hypercore::Storage::new_memory().await.unwrap())
            .build()
            .await
            .unwrap()
    }

    /// With nothing to deliver block 0, the wait ends in `DiscoveryTimeout` at the timeout,
    /// and `refresh` runs every `lookup_interval` until then.
    #[tokio::test]
    async fn await_keys_entry_times_out_and_refreshes_meanwhile() {
        let keys_core = writable_keys_core().await;
        let mut refreshes = 0;
        let result = await_keys_entry(
            &keys_core,
            Some(Duration::from_millis(250)),
            Duration::from_millis(50),
            || refreshes += 1,
        )
        .await;
        assert!(
            matches!(result, Err(PeerError::DiscoveryTimeout { peers: 0, .. })),
            "{result:?}"
        );
        // Ticks at 50, 100, 150 and 200 ms (250 races the timeout). Slack below for a loaded machine.
        assert!((2..=5).contains(&refreshes), "refreshed {refreshes} times");
    }

    /// The wait resolves as soon as block 0 lands, here by a local append.
    #[tokio::test]
    async fn await_keys_entry_resolves_when_block_zero_arrives() {
        let keys_core = writable_keys_core().await;
        let own_key = keys_core.key_pair().public;
        let keys = PeerKeys {
            feed: own_key,
            blob_keys: own_key,
            blobs: own_key,
        };
        let entry = serde_json::to_vec(&KeysEntry {
            keys: RawPeerKeys::from(&keys),
        })
        .unwrap();
        let append_later = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            keys_core.append(&entry).await.unwrap();
        };
        let wait = await_keys_entry(
            &keys_core,
            Some(Duration::from_secs(5)),
            Duration::from_secs(60),
            || {},
        );
        let (found, ()) = tokio::join!(wait, append_later);
        let found = found.unwrap();
        assert_eq!(
            (found.feed, found.blob_keys, found.blobs),
            (keys.feed, keys.blob_keys, keys.blobs)
        );
    }

    #[tokio::test]
    async fn writer_and_reader_replicate_a_feed() -> Result<(), Box<dyn std::error::Error>> {
        let (writer, reader) = connected_writer_and_reader().await?;

        let item = item_titled("hello");
        writer.feed().append(&item).await?;

        wait_until("the writer's item to replicate", async || {
            Ok(reader.feed().has_key(item.key()).await?)
        })
        .await?;
        assert_eq!(items_newest_first(reader.feed()).await?, [item]);
        Ok(())
    }

    #[tokio::test]
    async fn writer_and_reader_replicate_feed_metadata() -> Result<(), Box<dyn std::error::Error>> {
        let (writer, reader) = connected_writer_and_reader().await?;
        let metadata = Metadata::new(Kind::new("test/feed", 1), json!({"title": "A feed"}));

        writer.feed().set_metadata(&metadata).await?;

        wait_until("the writer's metadata to replicate", async || {
            Ok(reader.feed().metadata().await?.is_some())
        })
        .await?;
        assert_eq!(reader.feed().metadata().await?, Some(metadata));
        Ok(())
    }

    #[tokio::test]
    async fn writer_and_reader_replicate_keyed_blobs() -> Result<(), Box<dyn std::error::Error>> {
        let (writer, reader) = connected_writer_and_reader().await?;

        writer.keyed_blobs().put(b"not really a png", None).await?;

        wait_until("the writer's blob to replicate", async || {
            Ok(reader
                .keyed_blobs()
                .get(&crate::BlobKey::of_blob(b"not really a png"))
                .await?
                .is_some())
        })
        .await?;
        assert_eq!(
            reader
                .keyed_blobs()
                .get(&crate::BlobKey::of_blob(b"not really a png"))
                .await?,
            Some(b"not really a png".to_vec())
        );
        Ok(())
    }
}
