//! Port of [`KeyedBlobs`] from `js/hyper-rss/peer/src/blobs.js`.
//!
//! Pairs a `blob_keys` [`Hyperbee`] (an index mapping an application key to a [`PutBlob`] id) with
//! a `blobs` [`Hyperblobs`] (the raw, block-chunked byte storage the id points into). `blob_keys`
//! never holds blob bytes, only the id needed to locate them in `blobs`.

use futures_lite::{Stream, StreamExt};
use hyperbee::{Hyperbee, HyperbeeError, traverse::TraverseConfig};
use hyperblobs::{
    GetOptions, Hyperblobs, HyperblobsBuilder, HyperblobsBuilderError, PutBlob, PutOptions,
};
use hypercore::{
    Hypercore, HypercoreError,
    replication::{Download, UpdateOptions},
};
use thiserror::Error;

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
    /// A stored blob id failed to decode as JSON.
    #[error("error decoding blob id for key {0:?}: {1}")]
    Decode(Vec<u8>, serde_json::Error),
    /// A key in `blob_keys` had no associated blob id.
    #[error("key {0:?} has no associated blob id")]
    MissingBlobId(Vec<u8>),
}

/// A content-addressed, keyed blob store built on one `blob_keys` [`Hyperbee`] and one `blobs`
/// [`Hyperblobs`]. See the [module docs](self) for the storage layout.
#[derive(Debug)]
pub struct KeyedBlobs {
    keys: Hyperbee,
    blobs: Hyperblobs,
}

impl KeyedBlobs {
    /// Wrap a `blob_keys` and `blobs` [`Hypercore`] as a [`KeyedBlobs`].
    pub fn from_hypercores(
        blob_keys: Hypercore,
        blobs: Hypercore,
    ) -> Result<Self, KeyedBlobsError> {
        let keys = Hyperbee::from_hypercore(blob_keys)?;
        let blobs = HyperblobsBuilder::default().core(blobs).build()?;
        Ok(Self { keys, blobs })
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

    fn decode_id(key: &[u8], value: Option<Vec<u8>>) -> Result<PutBlob, KeyedBlobsError> {
        let bytes = value.ok_or_else(|| KeyedBlobsError::MissingBlobId(key.to_vec()))?;
        serde_json::from_slice(&bytes).map_err(|e| KeyedBlobsError::Decode(key.to_vec(), e))
    }

    /// Store `blob` under `key`, unconditionally. Returns the id used to fetch it again.
    pub async fn put(&self, key: &[u8], blob: &[u8]) -> Result<PutBlob, KeyedBlobsError> {
        let id = self.blobs.put(blob, &PutOptions::default()).await?;
        // `PutBlob`'s own serialization, camelCase to match JS Hyperblobs: the one exception to
        // snake_case in hrss's schema (`SCHEMA.md`, layer 3).
        let id_bytes = serde_json::to_vec(&id).expect("PutBlob always serializes");
        self.keys.put(key, Some(&id_bytes)).await?;
        Ok(id)
    }

    /// Store `blob` under `key` only if `key` isn't already present. Returns `None` if `key` was
    /// already present.
    pub async fn maybe_put(
        &self,
        key: &[u8],
        blob: &[u8],
    ) -> Result<Option<PutBlob>, KeyedBlobsError> {
        if self.keys.get(key).await?.is_some() {
            return Ok(None);
        }
        Ok(Some(self.put(key, blob).await?))
    }

    /// Get the id stored under `key`, without fetching the blob's bytes.
    pub async fn get_id(&self, key: &[u8]) -> Result<Option<PutBlob>, KeyedBlobsError> {
        match self.keys.get(key).await? {
            None => Ok(None),
            Some((_, value)) => Some(Self::decode_id(key, value)).transpose(),
        }
    }

    /// Get the blob stored under `key`.
    pub async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KeyedBlobsError> {
        match self.get_id(key).await? {
            None => Ok(None),
            Some(id) => Ok(Some(self.blobs.get(&id, &GetOptions::default()).await?)),
        }
    }

    /// Get the bytes of the blob `id` from `start` through `inclusive_end`, or to the end of the
    /// blob if `inclusive_end` is `None` (JS: `getRange`). Takes an id rather than a key, as JS
    /// does, so a caller serving many ranges of one blob looks it up once with
    /// [`KeyedBlobs::get_id`].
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
    ) -> Result<impl Stream<Item = Result<Vec<u8>, KeyedBlobsError>> + 'a, KeyedBlobsError> {
        let stream = self.keys.traverse(TraverseConfig::default()).await?;
        Ok(stream.map(|kv| Ok(kv?.key)))
    }

    /// Collect all keys in `blob_keys`, in ascending key order.
    pub async fn get_keys(&self) -> Result<Vec<Vec<u8>>, KeyedBlobsError> {
        let mut stream = Box::pin(self.key_stream().await?);
        let mut out = vec![];
        while let Some(key) = stream.next().await {
            out.push(key?);
        }
        Ok(out)
    }

    /// Collect every `(key, blob)` pair in the store, in ascending key order.
    pub async fn get_keys_and_blobs(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KeyedBlobsError> {
        let mut stream = Box::pin(self.keys.traverse(TraverseConfig::default()).await?);
        let mut out = vec![];
        while let Some(kv) = stream.next().await {
            let kv = kv?;
            let id = Self::decode_id(&kv.key, kv.value)?;
            let blob = self.blobs.get(&id, &GetOptions::default()).await?;
            out.push((kv.key, blob));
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

    #[tokio::test]
    async fn a_range_can_cross_a_block_boundary() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let blob = patterned_bytes(TWO_AND_A_HALF_BLOCKS);
        let id = keyed_blobs.put(b"key", &blob).await?;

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
        let id = keyed_blobs.put(b"key", &blob).await?;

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
        let id = keyed_blobs.put(b"key", &blob).await?;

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
        let id = keyed_blobs.put(b"first", &blob).await?;
        keyed_blobs.put(b"second", &[255; 100]).await?;

        assert_eq!(
            read_range_both_ways(&keyed_blobs, &id, 10, Some(1_000)).await?,
            blob[10..]
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_range_is_relative_to_its_own_blob() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        keyed_blobs.put(b"first", &[255; 100]).await?;
        let blob = patterned_bytes(100);
        let id = keyed_blobs.put(b"second", &blob).await?;

        assert_eq!(
            read_range_both_ways(&keyed_blobs, &id, 10, Some(19)).await?,
            blob[10..=19]
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_inverted_range_returns_no_bytes() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let id = keyed_blobs.put(b"key", &patterned_bytes(100)).await?;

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
        let id = keyed_blobs.put(b"key", &patterned_bytes(10)).await?;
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
        let id = keyed_blobs.put(b"key", &patterned_bytes(10)).await?;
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
        let id = keyed_blobs
            .put(b"key", &patterned_bytes(TWO_AND_A_HALF_BLOCKS))
            .await?;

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
        writer.keyed_blobs().put(b"key", &blob).await?;

        let reader = connect_a_reader(&writer).await?;
        reader.update(update_options_with_timeout()).await?;
        let id = reader
            .keyed_blobs()
            .get_id(b"key")
            .await?
            .expect("the writer stored this key before the reader connected");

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
    async fn a_blob_id_is_stored_as_putblobs_camel_case_json() -> Result<(), KeyedBlobsError> {
        let keyed_blobs = new_keyed_blobs().await;
        let id = keyed_blobs.put(b"key", b"some bytes").await?;

        let (_, stored) = keyed_blobs
            .keys
            .get(b"key")
            .await?
            .expect("the key was put");
        let stored: serde_json::Value =
            serde_json::from_slice(&stored.expect("the key has a value")).expect("stored as JSON");

        assert_eq!(
            stored,
            serde_json::json!({
                "byteOffset": id.byte_offset,
                "blockOffset": id.block_offset,
                "blockLength": id.block_length,
                "byteLength": 10,
            })
        );
        Ok(())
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

    const TEST_KEY: &[u8] = b"foobar";
    const TEST_BLOB: &[u8] = b"Mello wort?";

    /// Port of the JS test "KeyedBlobs.get" from `js/hyper-rss/peer/src/test.js`.
    #[tokio::test]
    async fn get_returns_a_put_blob() {
        let kb = new_keyed_blobs().await;
        kb.put(TEST_KEY, TEST_BLOB).await.unwrap();

        let gotten = kb.get(TEST_KEY).await.unwrap();
        assert_eq!(gotten.as_deref(), Some(TEST_BLOB));
    }

    #[tokio::test]
    async fn get_on_missing_key_is_none() {
        let kb = new_keyed_blobs().await;
        assert!(kb.get(b"missing").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn maybe_put_does_not_overwrite_an_existing_key() {
        let kb = new_keyed_blobs().await;

        let first_id = kb.maybe_put(TEST_KEY, TEST_BLOB).await.unwrap();
        assert!(first_id.is_some());

        let second = kb.maybe_put(TEST_KEY, b"different data").await.unwrap();
        assert!(second.is_none());
        assert_eq!(kb.get(TEST_KEY).await.unwrap().as_deref(), Some(TEST_BLOB));
    }

    #[tokio::test]
    async fn get_keys_and_blobs_collects_everything_stored() {
        let kb = new_keyed_blobs().await;
        kb.put(b"a", b"one").await.unwrap();
        kb.put(b"b", b"two").await.unwrap();

        let keys = kb.get_keys().await.unwrap();
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);

        let keys_and_blobs = kb.get_keys_and_blobs().await.unwrap();
        assert_eq!(
            keys_and_blobs,
            vec![
                (b"a".to_vec(), b"one".to_vec()),
                (b"b".to_vec(), b"two".to_vec())
            ]
        );
    }
}
