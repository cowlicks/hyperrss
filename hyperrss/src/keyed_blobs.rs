//! Port of [`KeyedBlobs`] from `js/hyper-rss/peer/src/blobs.js`.
//!
//! Pairs a `blob_keys` [`Hyperbee`] (an index mapping a [`BlobKey`] to a [`BlobEntry`]: the
//! [`PutBlob`] id and the blob's [`Metadata`]) with a `blobs` [`Hyperblobs`] (the raw, block-chunked byte
//! storage the id points into). `blob_keys` never holds blob bytes, only what is needed to locate
//! and serve them.
//!
//! Unlike JS, keys are not chosen by the caller: a blob's key is the SHA-256 of its bytes, and a key
//! once written is never bound to anything else (`SCHEMA.md`, layer 3). That is what lets
//! [`KeyedBlobs::get_entry`] cache what it reads for good.

use std::{collections::HashMap, sync::Mutex};

use futures_lite::{AsyncRead, Stream, StreamExt};
use hyperbee::{Hyperbee, HyperbeeError, traverse::TraverseConfig};
use hyperblobs::{
    GetOptions, Hyperblobs, HyperblobsBuilder, HyperblobsBuilderError, PutBlob, PutOptions,
};
use hypercore::{
    Hypercore, HypercoreError,
    replication::{Download, UpdateOptions},
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{BlobHasher, BlobKey, Metadata};

/// Errors produced by [`KeyedBlobs`].
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum KeyedBlobsError {
    /// An error from the `blob_keys` [`Hyperbee`].
    #[error("error from hyperbee: {0}")]
    Hyperbee(#[from] HyperbeeError),
    /// An error from the `blobs` [`Hyperblobs`].
    #[error("error from hyperblobs: {0}")]
    Hyperblobs(#[from] hyperblobs::Error),
    /// An error building [`Hyperblobs`].
    #[error("error building hyperblobs: {0}")]
    HyperblobsBuilder(#[from] HyperblobsBuilderError),
    /// A stored [`BlobEntry`] failed to decode as JSON.
    #[error("error decoding the blob entry for key {0}: {1}")]
    Decode(BlobKey, serde_json::Error),
    /// A key in `blob_keys` had no value.
    #[error("key {0} has no blob entry")]
    MissingBlobEntry(BlobKey),
    /// A key in `blob_keys` is not a [`BlobKey`], so another writer broke the schema.
    #[error("key {0:?} in blob_keys is not a blob key")]
    InvalidStoredKey(Vec<u8>),
    /// [`KeyedBlobs::put_reader`] was given bytes that are not the blob its key names. They were
    /// written to `blobs` but not recorded, so they belong to no blob.
    #[error("the blob put as {expected} has key {actual}")]
    WrongKey {
        /// The key given.
        expected: BlobKey,
        /// The key of the bytes read.
        actual: BlobKey,
    },
}

/// `inner`, hashing what is read through it into a [`BlobHasher`].
struct HashingReader<R> {
    inner: R,
    hasher: BlobHasher,
}

impl<R: AsyncRead + Unpin> AsyncRead for HashingReader<R> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &mut [u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let poll = std::pin::Pin::new(&mut self.inner).poll_read(context, buffer);
        if let std::task::Poll::Ready(Ok(read)) = poll {
            self.hasher.update(&buffer[..read]);
        }
        poll
    }
}

/// The value stored under a [`BlobKey`] in `blob_keys`: where the blob is in `blobs`, and what it
/// is.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlobEntry {
    /// Where the blob's bytes are in `blobs`. Its `byte_length` is the blob's size. Stored in
    /// `PutBlob`'s own camelCase serialization, matching JS Hyperblobs: the one exception to
    /// snake_case in hrss's schema.
    pub id: PutBlob,
    /// What the blob is, in the shape of its blob kind. Describes only the bytes (their type, for
    /// example), never how a feed uses them: the same bytes are one entry however many items refer
    /// to them, and the first metadata they are stored with is the one they keep.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Metadata>,
}

impl BlobEntry {
    /// The blob's MIME type, by the `content_type` convention (`metadata.data.content_type`), which
    /// any blob kind may follow. `None` if the entry has none.
    pub fn content_type(&self) -> Option<&str> {
        self.metadata.as_ref()?.data.get("content_type")?.as_str()
    }
}

/// What [`KeyedBlobs::put`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobPutOutcome {
    /// The blob's key.
    pub blob_key: BlobKey,
    /// `false` if the store already held these bytes, in which case nothing was written and the
    /// metadata it was stored with first is kept.
    pub newly_stored: bool,
}

/// A content-addressed blob store built on one `blob_keys` [`Hyperbee`] and one `blobs`
/// [`Hyperblobs`]. See the [module docs](self) for the storage layout.
#[derive(Debug)]
pub struct KeyedBlobs {
    keys: Hyperbee,
    blobs: Hyperblobs,
    /// Every entry [`KeyedBlobs::get_entry`] has found. Never invalidated, since a key is never
    /// rebound. Unbounded: an entry is about a hundred bytes and a feed has hundreds of blobs.
    entry_cache: Mutex<HashMap<BlobKey, BlobEntry>>,
}

impl KeyedBlobs {
    /// Wrap a `blob_keys` and `blobs` [`Hypercore`] as a [`KeyedBlobs`].
    pub fn from_hypercores(
        blob_keys: Hypercore,
        blobs: Hypercore,
    ) -> Result<Self, KeyedBlobsError> {
        let keys = Hyperbee::from_hypercore(blob_keys)?;
        let blobs = HyperblobsBuilder::default().core(blobs).build()?;
        Ok(Self {
            keys,
            blobs,
            entry_cache: Mutex::default(),
        })
    }

    /// Fetch the newest state of the `blob_keys` and `blobs` Hypercores from connected peers,
    /// returning whether either grew. See [`Peer::update`](crate::Peer::update) for what this does
    /// and does not guarantee.
    pub async fn update(&self, options: UpdateOptions) -> Result<bool, HypercoreError> {
        let (blob_keys_grew, blobs_grew) = tokio::try_join!(
            self.keys.core().update(options.clone()),
            self.blobs.core().update(options),
        )?;
        Ok(blob_keys_grew || blobs_grew)
    }

    /// Download every block of the `blob_keys` and `blobs` Hypercores, including ones appended
    /// later, for as long as the returned [`Download`]s live. See
    /// [`Peer::download_everything`](crate::Peer::download_everything).
    pub fn download_everything(&self) -> [Download; 2] {
        [
            self.keys.core().download(0..),
            self.blobs.core().download(0..),
        ]
    }

    fn decode_entry(key: &BlobKey, value: Option<Vec<u8>>) -> Result<BlobEntry, KeyedBlobsError> {
        let bytes = value.ok_or_else(|| KeyedBlobsError::MissingBlobEntry(key.clone()))?;
        serde_json::from_slice(&bytes).map_err(|e| KeyedBlobsError::Decode(key.clone(), e))
    }

    /// Store `blob` under its [`BlobKey`] with its `metadata`, unless the store already holds these
    /// bytes. The first metadata a blob is stored with is the one it keeps.
    pub async fn put(
        &self,
        blob: &[u8],
        metadata: Option<Metadata>,
    ) -> Result<BlobPutOutcome, KeyedBlobsError> {
        self.put_reader(BlobKey::of_blob(blob), blob, metadata)
            .await
    }

    /// Store the blob `reader` yields, whose key is `blob_key`, with its `metadata`, unless the
    /// store already holds it, in which case nothing is read. As [`KeyedBlobs::put`], for a blob
    /// too large to hold in memory: work out its key as it is staged somewhere (with a
    /// [`BlobHasher`]), then give it here, read from where it was staged.
    ///
    /// # Errors
    /// [`KeyedBlobsError::WrongKey`] if the bytes read are not the blob `blob_key` names. Like a
    /// failed read, that leaves the bytes written before it in `blobs`, belonging to no blob, so
    /// read from a complete copy (a file) rather than from the network.
    pub async fn put_reader(
        &self,
        blob_key: BlobKey,
        reader: impl AsyncRead + Unpin,
        metadata: Option<Metadata>,
    ) -> Result<BlobPutOutcome, KeyedBlobsError> {
        if self.keys.get(blob_key.as_str().as_bytes()).await?.is_some() {
            return Ok(BlobPutOutcome {
                blob_key,
                newly_stored: false,
            });
        }
        let mut hashing = HashingReader {
            inner: reader,
            hasher: BlobHasher::default(),
        };
        let id = self
            .blobs
            .put_reader(&mut hashing, &PutOptions::default())
            .await?;
        let actual = hashing.hasher.finish();
        if actual != blob_key {
            return Err(KeyedBlobsError::WrongKey {
                expected: blob_key,
                actual,
            });
        }
        let entry = BlobEntry { id, metadata };
        let entry_bytes = serde_json::to_vec(&entry).expect("a BlobEntry always serializes");
        self.keys
            .put(blob_key.as_str().as_bytes(), Some(&entry_bytes))
            .await?;
        Ok(BlobPutOutcome {
            blob_key,
            newly_stored: true,
        })
    }

    /// Get the entry stored under `blob_key`, without fetching the blob's bytes. Cached once found,
    /// so only the first lookup of a key may wait for `blob_keys` blocks from peers.
    pub async fn get_entry(
        &self,
        blob_key: &BlobKey,
    ) -> Result<Option<BlobEntry>, KeyedBlobsError> {
        if let Some(entry) = self.lock_entry_cache().get(blob_key) {
            return Ok(Some(entry.clone()));
        }
        let Some((_, value)) = self.keys.get(blob_key.as_str().as_bytes()).await? else {
            // Not cached: the key may be written, or replicated to us, later.
            return Ok(None);
        };
        let entry = Self::decode_entry(blob_key, value)?;
        self.lock_entry_cache()
            .insert(blob_key.clone(), entry.clone());
        Ok(Some(entry))
    }

    fn lock_entry_cache(&self) -> std::sync::MutexGuard<'_, HashMap<BlobKey, BlobEntry>> {
        // The cache holds only finished entries, so one left by a panicking thread is still valid.
        self.entry_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Get the blob stored under `blob_key`.
    pub async fn get(&self, blob_key: &BlobKey) -> Result<Option<Vec<u8>>, KeyedBlobsError> {
        match self.get_entry(blob_key).await? {
            None => Ok(None),
            Some(entry) => Ok(Some(
                self.blobs.get(&entry.id, &GetOptions::default()).await?,
            )),
        }
    }

    /// Get the bytes of the blob `id` from `start` through `inclusive_end`, or to the end of the
    /// blob if `inclusive_end` is `None` (JS: `getRange`). Takes an id rather than a key, as JS
    /// does, so a caller serving many ranges of one blob looks it up once with
    /// [`KeyedBlobs::get_entry`].
    ///
    /// The range is clamped to the blob, so one running past its end returns fewer bytes, or none.
    /// Unlike JS, it never reads on into the next blob. An inverted range returns no bytes.
    ///
    /// `block_read_options` says how each block read waits for a block not stored locally, the
    /// equivalent of JS's `blobsOpts` (`wait` and `timeout`):
    /// - The default waits indefinitely, even while no peer is replicating yet, like JS.
    /// - [`GetOptions::with_timeout`](hypercore::GetOptions::with_timeout) fails a block read
    ///   that takes longer with [`HypercoreError::Timeout`]. It bounds each block, not the
    ///   whole range.
    /// - [`GetOptions::without_waiting`](hypercore::GetOptions::without_waiting) reads only local
    ///   blocks, failing with `BlockNotAvailable` on the first missing one.
    pub async fn get_range(
        &self,
        id: &PutBlob,
        start: u64,
        inclusive_end: Option<u64>,
        block_read_options: hypercore::GetOptions,
    ) -> Result<Vec<u8>, KeyedBlobsError> {
        let range = Self::range_options(start, inclusive_end, block_read_options);
        Ok(self.blobs.get(id, &range).await?)
    }

    /// Stream the same bytes as [`KeyedBlobs::get_range`] one block at a time, so a large range
    /// can be served without holding all of it in memory. `block_read_options` is as for
    /// [`KeyedBlobs::get_range`]. The stream ends after yielding an [`Err`].
    pub fn range_stream(
        &self,
        id: &PutBlob,
        start: u64,
        inclusive_end: Option<u64>,
        block_read_options: hypercore::GetOptions,
    ) -> impl Stream<Item = Result<Vec<u8>, KeyedBlobsError>> + '_ {
        let range = Self::range_options(start, inclusive_end, block_read_options);
        self.blobs.read_stream(id, &range).map(|chunk| Ok(chunk?))
    }

    fn range_options(
        start: u64,
        inclusive_end: Option<u64>,
        hypercore::GetOptions { wait, timeout }: hypercore::GetOptions,
    ) -> GetOptions {
        GetOptions {
            wait,
            timeout,
            start: Some(start),
            end: inclusive_end,
            ..Default::default()
        }
    }

    /// Stream all keys in `blob_keys`, in ascending key order.
    pub async fn key_stream<'a>(
        &self,
    ) -> Result<impl Stream<Item = Result<BlobKey, KeyedBlobsError>> + 'a, KeyedBlobsError> {
        let stream = self.keys.traverse(TraverseConfig::default()).await?;
        Ok(stream.map(|kv| {
            let key = kv?.key;
            std::str::from_utf8(&key)
                .ok()
                .and_then(|hex| hex.parse().ok())
                .ok_or(KeyedBlobsError::InvalidStoredKey(key))
        }))
    }

    /// Collect all keys in `blob_keys`, in ascending key order.
    pub async fn get_keys(&self) -> Result<Vec<BlobKey>, KeyedBlobsError> {
        let mut stream = Box::pin(self.key_stream().await?);
        let mut out = vec![];
        while let Some(key) = stream.next().await {
            out.push(key?);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::peer::test::{connect_a_reader, unconnected_writer, update_options_with_timeout};
    use hypercore::{HypercoreBuilder, Storage};
    use std::time::Duration;

    /// The block size [`KeyedBlobs::put`] chunks at, since it uses [`PutOptions::default`].
    const BLOCK_SIZE: usize = 64 * 1024;
    const TWO_AND_A_HALF_BLOCKS: usize = 2 * BLOCK_SIZE + BLOCK_SIZE / 2;

    /// Bytes that differ from their neighbours and don't repeat on a block boundary, so a read
    /// from the wrong offset can't match by accident.
    fn patterned_bytes(length: usize) -> Vec<u8> {
        (0..length).map(|index| (index % 251) as u8).collect()
    }

    /// Read a range through both [`KeyedBlobs::get_range`] and [`KeyedBlobs::range_stream`],
    /// require them to agree, and return the bytes.
    async fn read_range_both_ways(
        keyed_blobs: &KeyedBlobs,
        id: &PutBlob,
        start: u64,
        inclusive_end: Option<u64>,
    ) -> Result<Vec<u8>, KeyedBlobsError> {
        let from_get_range = keyed_blobs
            .get_range(id, start, inclusive_end, Default::default())
            .await?;
        let chunks = stream_chunks(keyed_blobs, id, start, inclusive_end).await?;
        assert_eq!(from_get_range, chunks.concat());
        Ok(from_get_range)
    }

    async fn stream_chunks(
        keyed_blobs: &KeyedBlobs,
        id: &PutBlob,
        start: u64,
        inclusive_end: Option<u64>,
    ) -> Result<Vec<Vec<u8>>, KeyedBlobsError> {
        let mut stream =
            Box::pin(keyed_blobs.range_stream(id, start, inclusive_end, Default::default()));
        let mut chunks = vec![];
        while let Some(chunk) = stream.next().await {
            chunks.push(chunk?);
        }
        Ok(chunks)
    }

    /// A blob put from a reader is stored under the key given, as `put` would store it.
    #[tokio::test]
    async fn put_reader_stores_a_blob_under_its_key() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let blob = patterned_bytes(TWO_AND_A_HALF_BLOCKS);
        let key = BlobKey::of_blob(&blob);
        let outcome = keyed_blobs.put_reader(key.clone(), &blob[..], None).await?;
        assert!(outcome.newly_stored);
        assert_eq!(outcome.blob_key, key);
        assert_eq!(keyed_blobs.get(&key).await?, Some(blob.clone()));

        // Stored already: nothing is read, so even a reader that would fail is fine.
        let unread = keyed_blobs
            .put_reader(key.clone(), FailingReader, None)
            .await?;
        assert!(!unread.newly_stored);
        assert!(!keyed_blobs.put(&blob, None).await?.newly_stored);
        Ok(())
    }

    struct FailingReader;

    impl AsyncRead for FailingReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
            _buffer: &mut [u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Err(std::io::Error::other("never read")))
        }
    }

    #[tokio::test]
    async fn put_reader_refuses_bytes_that_are_not_the_keys_blob() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let claimed = BlobKey::of_blob(b"what was downloaded");
        let result = keyed_blobs
            .put_reader(claimed.clone(), &b"something else"[..], None)
            .await;
        assert!(matches!(
            result,
            Err(KeyedBlobsError::WrongKey { expected, actual })
                if expected == claimed && actual == BlobKey::of_blob(b"something else")
        ));
        assert_eq!(keyed_blobs.get(&claimed).await?, None, "not recorded");
        Ok(())
    }

    #[tokio::test]
    async fn a_range_can_cross_a_block_boundary() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let blob = patterned_bytes(TWO_AND_A_HALF_BLOCKS);
        let id = put_for_id(&keyed_blobs, &blob).await?;

        let start = BLOCK_SIZE - 10;
        let inclusive_end = BLOCK_SIZE + 9;
        let bytes =
            read_range_both_ways(&keyed_blobs, &id, start as u64, Some(inclusive_end as u64))
                .await?;

        assert_eq!(bytes, blob[start..=inclusive_end]);
        Ok(())
    }

    #[tokio::test]
    async fn the_end_of_a_range_is_inclusive() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let blob = patterned_bytes(100);
        let id = put_for_id(&keyed_blobs, &blob).await?;

        assert_eq!(
            read_range_both_ways(&keyed_blobs, &id, 5, Some(5)).await?,
            blob[5..=5]
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_range_with_no_end_reads_to_the_end_of_the_blob() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let blob = patterned_bytes(TWO_AND_A_HALF_BLOCKS);
        let id = put_for_id(&keyed_blobs, &blob).await?;

        let start = BLOCK_SIZE + 1;
        assert_eq!(
            read_range_both_ways(&keyed_blobs, &id, start as u64, None).await?,
            blob[start..]
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_range_past_the_end_stops_at_its_own_blob() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let blob = patterned_bytes(100);
        let id = put_for_id(&keyed_blobs, &blob).await?;
        keyed_blobs.put(&[255; 100], None).await?;

        assert_eq!(
            read_range_both_ways(&keyed_blobs, &id, 10, Some(1_000)).await?,
            blob[10..]
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_range_is_relative_to_its_own_blob() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        keyed_blobs.put(&[255; 100], None).await?;
        let blob = patterned_bytes(100);
        let id = put_for_id(&keyed_blobs, &blob).await?;

        assert_eq!(
            read_range_both_ways(&keyed_blobs, &id, 10, Some(19)).await?,
            blob[10..=19]
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_inverted_range_returns_no_bytes() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let id = put_for_id(&keyed_blobs, &patterned_bytes(100)).await?;

        assert!(
            read_range_both_ways(&keyed_blobs, &id, 10, Some(5))
                .await?
                .is_empty()
        );
        Ok(())
    }

    /// An id pointing past everything the store holds, so none of its blocks exist.
    fn id_past_the_end(id: &PutBlob) -> PutBlob {
        PutBlob {
            block_offset: id.block_offset + 100,
            byte_offset: id.byte_offset + 100 * BLOCK_SIZE as u64,
            ..id.clone()
        }
    }

    /// `block_read_options` reaches the block reads: a timeout bounds a missing block, in both
    /// `get_range` and `range_stream`.
    #[tokio::test]
    async fn a_range_read_of_a_missing_block_honors_the_timeout() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let id = put_for_id(&keyed_blobs, &patterned_bytes(10)).await?;
        let missing = id_past_the_end(&id);
        let with_timeout = || hypercore::GetOptions::with_timeout(Duration::from_millis(50));
        let is_timeout = |result: &Result<Vec<u8>, KeyedBlobsError>| {
            matches!(
                result,
                Err(KeyedBlobsError::Hyperblobs(
                    hyperblobs::Error::HypercoreError(HypercoreError::Timeout { .. })
                ))
            )
        };

        let from_get_range = tokio::time::timeout(
            Duration::from_secs(5),
            keyed_blobs.get_range(&missing, 0, None, with_timeout()),
        )
        .await
        .expect("the timeout did not reach get_range");
        assert!(is_timeout(&from_get_range), "{from_get_range:?}");

        let mut stream = Box::pin(keyed_blobs.range_stream(&missing, 0, None, with_timeout()));
        let from_stream = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("the timeout did not reach range_stream")
            .expect("a chunk or error is yielded");
        assert!(is_timeout(&from_stream), "{from_stream:?}");
        Ok(())
    }

    /// Without waiting, a missing block fails the read at once.
    #[tokio::test]
    async fn a_range_read_without_waiting_fails_on_a_missing_block() -> Result<(), KeyedBlobsError>
    {
        let keyed_blobs = new_keyed_blobs().await;
        let id = put_for_id(&keyed_blobs, &patterned_bytes(10)).await?;
        let result = keyed_blobs
            .get_range(
                &id_past_the_end(&id),
                0,
                None,
                hypercore::GetOptions::without_waiting(),
            )
            .await;
        assert!(
            matches!(
                result,
                Err(KeyedBlobsError::Hyperblobs(
                    hyperblobs::Error::BlockNotAvailable(_)
                ))
            ),
            "{result:?}"
        );
        Ok(())
    }

    /// What makes the stream worth having: the range arrives a block at a time, trimmed at both
    /// ends, rather than as one buffer.
    #[tokio::test]
    async fn range_stream_yields_one_chunk_per_block() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let id = put_for_id(&keyed_blobs, &patterned_bytes(TWO_AND_A_HALF_BLOCKS)).await?;

        let chunk_lengths: Vec<usize> =
            stream_chunks(&keyed_blobs, &id, 10, Some((2 * BLOCK_SIZE + 9) as u64))
                .await?
                .iter()
                .map(Vec::len)
                .collect();

        assert_eq!(chunk_lengths, [BLOCK_SIZE - 10, BLOCK_SIZE, 10]);
        Ok(())
    }

    #[tokio::test]
    async fn a_reader_gets_a_range_over_replication() -> Result<(), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        let blob = patterned_bytes(TWO_AND_A_HALF_BLOCKS);
        let blob_key = writer.keyed_blobs().put(&blob, None).await?.blob_key;

        let reader = connect_a_reader(&writer).await?;
        reader.update(update_options_with_timeout()).await?;
        let id = reader
            .keyed_blobs()
            .get_entry(&blob_key)
            .await?
            .expect("the writer stored this key before the reader connected")
            .id;

        let start = BLOCK_SIZE - 10;
        let bytes = read_range_both_ways(reader.keyed_blobs(), &id, start as u64, None).await?;
        assert_eq!(bytes, blob[start..]);
        Ok(())
    }

    /// Each core is written on its own, so `Ok(true)` can only have come from asking that core.
    #[tokio::test]
    async fn update_asks_the_blob_keys_core() -> Result<(), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        writer
            .keyed_blobs()
            .keys
            .put(b"key", Some(b"value"))
            .await?;

        let reader = connect_a_reader(&writer).await?;
        let grew = reader
            .keyed_blobs()
            .update(update_options_with_timeout())
            .await?;
        assert!(grew);
        Ok(())
    }

    #[tokio::test]
    async fn update_asks_the_blobs_core() -> Result<(), Box<dyn std::error::Error>> {
        let writer = unconnected_writer().await?;
        writer
            .keyed_blobs()
            .blobs
            .put(b"blob", &PutOptions::default())
            .await?;

        let reader = connect_a_reader(&writer).await?;
        let grew = reader
            .keyed_blobs()
            .update(update_options_with_timeout())
            .await?;
        assert!(grew);
        Ok(())
    }

    /// This is the stored format (`SCHEMA.md`, layer 3), so changing it breaks every existing feed.
    #[tokio::test]
    async fn a_blob_is_stored_under_its_sha256_with_its_id_and_metadata()
    -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let outcome = keyed_blobs
            .put(b"some bytes", Some(file_metadata("text/plain")))
            .await?;
        let id = keyed_blobs
            .get_entry(&outcome.blob_key)
            .await?
            .expect("just put")
            .id;

        let (_, stored) = keyed_blobs
            .keys
            .get(BlobKey::of_blob(b"some bytes").as_str().as_bytes())
            .await?
            .expect("the key was put");
        let stored: serde_json::Value =
            serde_json::from_slice(&stored.expect("the key has a value")).expect("stored as JSON");

        assert_eq!(
            stored,
            serde_json::json!({
                "id": {
                    "byteOffset": id.byte_offset,
                    "blockOffset": id.block_offset,
                    "blockLength": id.block_length,
                    "byteLength": 10,
                },
                "metadata": {
                    "kind": { "name": "hyperrss/file", "version": 1 },
                    "data": { "content_type": "text/plain" },
                },
            })
        );
        Ok(())
    }

    async fn put_for_id(keyed_blobs: &KeyedBlobs, blob: &[u8]) -> Result<PutBlob, KeyedBlobsError> {
        let outcome = keyed_blobs.put(blob, None).await?;
        Ok(keyed_blobs
            .get_entry(&outcome.blob_key)
            .await?
            .expect("just put")
            .id)
    }

    /// Metadata of the kind `hyperrss/file` (`SCHEMA.md`, layer 5), defined in `hyperrss-import`,
    /// which this crate cannot depend on.
    fn file_metadata(content_type: &str) -> Metadata {
        Metadata::new(
            crate::Kind::new("hyperrss/file", 1),
            serde_json::json!({ "content_type": content_type }),
        )
    }

    async fn new_keyed_blobs() -> KeyedBlobs {
        let blob_keys = HypercoreBuilder::new(Storage::new_memory().await.unwrap())
            .build()
            .await
            .unwrap();
        let blobs = HypercoreBuilder::new(Storage::new_memory().await.unwrap())
            .build()
            .await
            .unwrap();
        KeyedBlobs::from_hypercores(blob_keys, blobs).unwrap()
    }

    const TEST_BLOB: &[u8] = b"Mello wort?";

    /// Port of the JS test "KeyedBlobs.get" from `js/hyper-rss/peer/src/test.js`.
    #[tokio::test]
    async fn get_returns_a_put_blob() {
        let kb = new_keyed_blobs().await;
        let outcome = kb.put(TEST_BLOB, None).await.unwrap();

        assert_eq!(outcome.blob_key, BlobKey::of_blob(TEST_BLOB));
        assert!(outcome.newly_stored);
        let gotten = kb.get(&outcome.blob_key).await.unwrap();
        assert_eq!(gotten.as_deref(), Some(TEST_BLOB));
    }

    #[tokio::test]
    async fn get_on_missing_key_is_none() {
        let kb = new_keyed_blobs().await;
        assert!(
            kb.get(&BlobKey::of_blob(b"missing"))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn the_same_bytes_are_stored_once_with_their_first_metadata() {
        let kb = new_keyed_blobs().await;

        let first = kb
            .put(TEST_BLOB, Some(file_metadata("text/plain")))
            .await
            .unwrap();
        let second = kb
            .put(TEST_BLOB, Some(file_metadata("application/octet-stream")))
            .await
            .unwrap();

        assert!(first.newly_stored);
        assert!(!second.newly_stored);
        assert_eq!(first.blob_key, second.blob_key);
        assert_eq!(
            kb.get_keys().await.unwrap(),
            std::slice::from_ref(&first.blob_key)
        );
        let entry = kb.get_entry(&first.blob_key).await.unwrap().unwrap();
        assert_eq!(entry.content_type(), Some("text/plain"));
    }

    #[tokio::test]
    async fn get_keys_lists_every_blob_key_in_order() {
        let kb = new_keyed_blobs().await;
        let one = kb.put(b"one", None).await.unwrap().blob_key;
        let two = kb.put(b"two", None).await.unwrap().blob_key;

        let mut expected = vec![one, two];
        expected.sort();
        assert_eq!(kb.get_keys().await.unwrap(), expected);
    }
}
