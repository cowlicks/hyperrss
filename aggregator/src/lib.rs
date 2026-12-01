//! Follow hyperrss feeds and serve them as plain RSS, so existing podcast and feed apps can
//! subscribe to them.
//!
//! An [`Aggregator`] follows any number of feeds over one [`Corestore`] and one swarm, and
//! [`router`] serves each `hyperrss/rss-feed` feed as an RSS 2.0 document whose file URLs
//! (enclosures, images, and media embedded in items' HTML) point back at the aggregator, which
//! streams them from the peer-to-peer network (with HTTP Range support, so players can seek):
//!
//! - `GET /`: the followed feeds and their RSS URLs, as plain text.
//! - `GET /feeds/{feed_id}/rss.xml`: a feed as RSS 2.0.
//! - `GET /feeds/{feed_id}/blobs/{blob_key}`: a file's bytes, by its blob key (its SHA-256). The
//!   feed stores blob references, `hyperrss-blob:<blob_key>`, which the RSS document turns into
//!   these URLs.
//!
//! This is the Rust counterpart of JS hyper-rss's aggregator, with standard RSS as its interface
//! instead of JS's JSON-RPC and web UI. Only clients that fetch feeds on the same machine or
//! network can use it: podcast apps that poll feeds from their own servers cannot reach it.

mod http;
mod range;
mod rss;

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use corestore::Corestore;
use hyperrss::{
    JoinOpts, Peer, PeerError, Swarm, SwarmReplication, Topic, UpdateOptions, decode_public_key,
    topic_for_keys_core,
};
use thiserror::Error;
use tokio::{sync::OnceCell, task::JoinHandle};
use tracing::{debug, info, warn};

pub use http::router;

/// File in the storage directory listing the followed feeds, as a JSON array of feed ids.
const FOLLOWED_FEEDS_FILE: &str = "followed_feeds.json";
/// Directory in the storage directory holding the [`Corestore`].
const CORES_DIR: &str = "cores";

/// Errors produced by [`Aggregator`].
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum AggregatorError {
    /// Reading or writing a file in the storage directory failed.
    #[error("could not access {path}: {source}")]
    Storage {
        /// The file or directory.
        path: PathBuf,
        /// Why it failed.
        #[source]
        source: std::io::Error,
    },
    /// The followed-feeds file is not a JSON array of feed ids.
    #[error("{path} is not a list of feed ids: {source}")]
    FollowedFeedsFile {
        /// The file.
        path: PathBuf,
        /// Why it could not be read.
        #[source]
        source: serde_json::Error,
    },
    /// An error from the [`Corestore`].
    #[error("error from the corestore: {0}")]
    Corestore(#[from] corestore::Error),
    /// A feed id is not the `base64url` public key of a `keys` core.
    #[error("{feed_id:?} is not a feed id: {source}")]
    InvalidFeedId {
        /// The id.
        feed_id: String,
        /// Why it is not one.
        #[source]
        source: PeerError,
    },
    /// The feed is not followed by this aggregator.
    #[error("feed {0} is not followed")]
    NotFollowed(String),
    /// Opening a followed feed failed, including not finding its writer in time
    /// ([`PeerError::DiscoveryTimeout`]).
    #[error("could not open feed {feed_id}: {source}")]
    OpenFeed {
        /// The feed.
        feed_id: String,
        /// Why it could not be opened.
        #[source]
        source: PeerError,
    },
}

/// Options for an [`Aggregator`].
#[derive(Debug, Clone)]
pub struct AggregatorOptions {
    /// How long opening a feed waits to find its writer and read its bootstrap entry. A feed not
    /// found in time is retried on the next request for it. Defaults to 30 seconds.
    pub open_timeout: Duration,
    /// How often the followed feeds' DHT lookups are re-issued, so a writer that announced after
    /// the last lookup is still found. Defaults to 15 seconds.
    pub lookup_interval: Duration,
    /// How long fetching a feed's newest state from its peers may take, before serving what the
    /// aggregator already has. Done when a feed is first opened and on every RSS request.
    /// Defaults to 10 seconds.
    pub update_timeout: Duration,
    /// How long a request waits to read a feed's items, or an item, before failing with
    /// `504 Gateway Timeout`. Defaults to 60 seconds.
    pub request_timeout: Duration,
    /// How long streaming an enclosure waits for each block before ending the response.
    /// Defaults to 60 seconds.
    pub block_timeout: Duration,
    /// The most items an RSS document holds, the newest ones. Defaults to 100.
    pub rss_item_limit: usize,
}

impl Default for AggregatorOptions {
    fn default() -> Self {
        Self {
            open_timeout: Duration::from_secs(30),
            lookup_interval: Duration::from_secs(15),
            update_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(60),
            block_timeout: Duration::from_secs(60),
            rss_item_limit: 100,
        }
    }
}

/// A followed feed: its id and the DHT topic it is found under.
type FollowedFeed = (String, Topic);

/// Follows hyperrss feeds over one [`Corestore`] and one swarm. See the [crate docs](crate).
#[derive(Debug)]
pub struct Aggregator {
    store: Corestore,
    replication: SwarmReplication,
    storage_dir: PathBuf,
    options: AggregatorOptions,
    /// Shared with the task that re-issues lookups.
    followed: Arc<Mutex<Vec<FollowedFeed>>>,
    /// Each followed feed's reader, opened on first use. A cell per feed, so opening one slow
    /// feed does not hold up requests for the others.
    peers: Mutex<HashMap<String, Arc<OnceCell<Arc<Peer>>>>>,
    lookup_refresher: JoinHandle<()>,
}

impl Drop for Aggregator {
    fn drop(&mut self) {
        self.lookup_refresher.abort();
    }
}

impl Aggregator {
    /// An aggregator keeping its data in `storage_dir`, discovering peers over `swarm`. Resumes
    /// following the feeds it followed before. Does not bootstrap the DHT: against the public
    /// network, call [`Swarm::bootstrap`] first.
    pub async fn open(
        storage_dir: impl Into<PathBuf>,
        swarm: Swarm,
        options: AggregatorOptions,
    ) -> Result<Self, AggregatorError> {
        let storage_dir = storage_dir.into();
        std::fs::create_dir_all(&storage_dir).map_err(|source| AggregatorError::Storage {
            path: storage_dir.clone(),
            source,
        })?;
        let store = Corestore::new_disk(storage_dir.join(CORES_DIR)).await?;
        let replication = SwarmReplication::start(&store, swarm);

        let mut followed = Vec::new();
        for feed_id in read_followed_feed_ids(&storage_dir.join(FOLLOWED_FEEDS_FILE))? {
            let topic = topic_for_feed_id(&feed_id)?;
            replication.swarm().join(topic, JoinOpts::Both);
            followed.push((feed_id, topic));
        }
        info!(followed = followed.len(), "opened aggregator");
        let followed = Arc::new(Mutex::new(followed));
        let lookup_refresher = refresh_lookups(
            replication.swarm().clone(),
            followed.clone(),
            options.lookup_interval,
        );

        Ok(Self {
            store,
            replication,
            storage_dir,
            options,
            followed,
            peers: Mutex::new(HashMap::new()),
            lookup_refresher,
        })
    }

    /// Follow the feed with this id (the `base64url` public key of its `keys` core), remembering
    /// it across restarts. Returns whether it was newly followed. The feed is opened on first
    /// use, not here.
    pub fn follow(&self, feed_id: &str) -> Result<bool, AggregatorError> {
        let topic = topic_for_feed_id(feed_id)?;
        let mut followed = lock(&self.followed);
        if followed.iter().any(|(id, _)| id == feed_id) {
            return Ok(false);
        }
        followed.push((feed_id.to_string(), topic));
        let feed_ids: Vec<&str> = followed.iter().map(|(id, _)| id.as_str()).collect();
        write_followed_feed_ids(&self.storage_dir.join(FOLLOWED_FEEDS_FILE), &feed_ids)?;
        // Both, not just as a client: an aggregator holding a feed should also serve it to others.
        self.replication.swarm().join(topic, JoinOpts::Both);
        info!(%feed_id, "following feed");
        Ok(true)
    }

    /// The ids of the followed feeds, in the order they were followed.
    pub fn followed_feed_ids(&self) -> Vec<String> {
        lock(&self.followed)
            .iter()
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// The options this aggregator was opened with.
    pub fn options(&self) -> &AggregatorOptions {
        &self.options
    }

    /// A reader for a followed feed, opening it first if this is its first use. Concurrent calls
    /// for one feed share one attempt; a failed attempt is retried by the next call.
    pub async fn feed(&self, feed_id: &str) -> Result<Arc<Peer>, AggregatorError> {
        if !lock(&self.followed).iter().any(|(id, _)| id == feed_id) {
            return Err(AggregatorError::NotFollowed(feed_id.to_string()));
        }
        let keys_core_public_key = decode_feed_id(feed_id)?;
        let cell = lock(&self.peers)
            .entry(feed_id.to_string())
            .or_default()
            .clone();
        let peer = cell
            .get_or_try_init(|| async {
                debug!(%feed_id, "opening feed");
                let peer = Peer::reader_on_store(
                    &self.store,
                    keys_core_public_key,
                    Some(self.options.open_timeout),
                )
                .await
                .map_err(|source| AggregatorError::OpenFeed {
                    feed_id: feed_id.to_string(),
                    source,
                })?;
                // A just-opened reader's cores are empty until a peer tells it their length, and
                // reading an empty feed finds nothing rather than waiting.
                self.update_feed(feed_id, &peer).await;
                Ok::<_, AggregatorError>(Arc::new(peer))
            })
            .await?;
        Ok(peer.clone())
    }

    /// Fetch `peer`'s newest state from its peers, for at most
    /// [`AggregatorOptions::update_timeout`]. A failure is logged, not returned: the aggregator
    /// then serves what it already has, so an offline writer does not stop it serving the
    /// episodes it holds.
    pub async fn update_feed(&self, feed_id: &str, peer: &Peer) {
        let options = UpdateOptions {
            timeout: Some(self.options.update_timeout),
            ..UpdateOptions::default()
        };
        match peer.update(options).await {
            Ok(grew) => debug!(%feed_id, grew, "updated feed"),
            Err(e) => warn!(%feed_id, error = %e, "could not update feed, serving what is held"),
        }
    }
}

/// Take a lock, ignoring poisoning: the data stays usable after a panic elsewhere.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn decode_feed_id(feed_id: &str) -> Result<hyperrss::VerifyingKey, AggregatorError> {
    decode_public_key(feed_id).map_err(|source| AggregatorError::InvalidFeedId {
        feed_id: feed_id.to_string(),
        source,
    })
}

fn topic_for_feed_id(feed_id: &str) -> Result<Topic, AggregatorError> {
    Ok(topic_for_keys_core(&decode_feed_id(feed_id)?))
}

/// Re-join every followed topic every `interval`. Joining replaces a topic's lookup with a fresh
/// one, which is how a writer that announced after the last lookup gets found.
fn refresh_lookups(
    swarm: Swarm,
    followed: Arc<Mutex<Vec<FollowedFeed>>>,
    interval: Duration,
) -> JoinHandle<()> {
    // TODO(spawn): tracked in ../../TODO.md alongside the other spawn sites.
    tokio::spawn(async move {
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            let topics: Vec<Topic> = lock(&followed).iter().map(|(_, topic)| *topic).collect();
            debug!(topics = topics.len(), "re-issuing followed feeds' lookups");
            for topic in topics {
                swarm.join(topic, JoinOpts::Both);
            }
        }
    })
}

fn read_followed_feed_ids(path: &Path) -> Result<Vec<String>, AggregatorError> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(AggregatorError::Storage {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    serde_json::from_slice(&bytes).map_err(|source| AggregatorError::FollowedFeedsFile {
        path: path.to_path_buf(),
        source,
    })
}

/// Write the list to a temporary file and rename it over the old one, so a crash leaves either
/// the old list or the new one, never half of one.
fn write_followed_feed_ids(path: &Path, feed_ids: &[&str]) -> Result<(), AggregatorError> {
    let temporary = path.with_extension("json.tmp");
    let to_error = |path: &Path| {
        let path = path.to_path_buf();
        move |source| AggregatorError::Storage { path, source }
    };
    let json = serde_json::to_vec_pretty(feed_ids).expect("a list of strings always serializes");
    std::fs::write(&temporary, json).map_err(to_error(&temporary))?;
    std::fs::rename(&temporary, path).map_err(to_error(path))
}
