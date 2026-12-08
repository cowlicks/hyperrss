//! A [`Feed`]: a stream of [`FeedItem`]s, built on [`Hyperbee`].
//!
//! Three namespaces live inside one [`Hyperbee`] via [`Hyperbee::sub`]:
//!
//! - `key` maps an [`ItemKey`] to its item, for getting an item directly.
//! - `order` maps a position to an [`ItemKey`], since a [`Hyperbee`] is ordered by key bytes, not
//!   insertion time. Iterating it is iterating the feed.
//! - `metadata` holds the feed's own [`Metadata`].
//!
//! A position is a `u64`, stored as 8 big-endian bytes so byte order is numeric order. The first
//! item goes in the middle of the range, at [`FIRST_POSITION`], and each [`Feed::append`] goes
//! [`POSITION_GAP`] after the newest, each [`Feed::prepend`] that far before the oldest. The gaps
//! leave room to put an item between two others later, without moving either.

use std::sync::Arc;

use futures_lite::{Stream, StreamExt};
use hyperbee::{
    Hyperbee, HyperbeeError,
    prefixed::{Prefixed, PrefixedConfig},
    traverse::{TraverseConfigBuilder, TraverseConfigBuilderError},
};
use hypercore::{
    HypercoreError,
    replication::{Download, UpdateOptions},
};
use thiserror::Error;

use crate::{FeedItem, ItemKey, Metadata};

const KEY_NAMESPACE: &[u8] = b"key";
const ORDER_NAMESPACE: &[u8] = b"order";
const METADATA_NAMESPACE: &[u8] = b"metadata";
/// Where the feed's [`Metadata`] is stored, within the `metadata` namespace.
const FEED_METADATA_KEY: &[u8] = b"feed";

/// Errors produced by [`Feed`].
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum FeedError {
    /// An error from the underlying [`Hyperbee`].
    #[error("error from hyperbee: {0}")]
    Hyperbee(#[from] HyperbeeError),
    /// An error building a traversal over the `order` namespace.
    #[error("error building order traversal: {0}")]
    TraverseConfigBuilder(#[from] TraverseConfigBuilderError),
    /// An item or the feed's metadata could not be encoded or decoded.
    #[error("error encoding or decoding feed data: {0}")]
    Encoding(#[from] serde_json::Error),
    /// An `order` namespace key was not 8 bytes, so not a position.
    #[error("order key {0:?} is not a valid position: positions are 8 bytes")]
    InvalidOrderKey(Vec<u8>),
    /// [`Feed::prepend`] found no position left before the oldest item. Feeds written before
    /// positions started in the middle of the range (2^63) have their oldest item at 0, so they
    /// take no prepends.
    #[error("no position is left before the feed's oldest item, at {0}")]
    NoPositionBeforeOldest(u64),
    /// [`Feed::append`] found no position left after the newest item.
    #[error("no position is left after the feed's newest item, at {0}")]
    NoPositionAfterNewest(u64),
    /// An `order` namespace entry had no associated item key.
    #[error("order entry at position {0:?} has no associated item key")]
    MissingOrderValue(Vec<u8>),
    /// An `order` namespace entry held something other than an [`ItemKey`].
    #[error("order entry held {0:?}, which is not an item key")]
    InvalidItemKey(Vec<u8>),
    /// An `order` namespace entry pointed at a key missing from the `key` namespace.
    #[error("order entry pointed at item {0}, which is missing from the key namespace")]
    MissingKeyEntry(ItemKey),
    /// A `key` namespace entry had no value.
    #[error("item {0} has no value")]
    MissingItemValue(ItemKey),
    /// [`Feed::append`] was given an item whose key the feed already holds. Item keys never
    /// change, so this is the same item again: use [`Feed::replace_item`] to change it.
    #[error("item {0} is already in the feed")]
    DuplicateKey(ItemKey),
    /// [`Feed::replace_item`] was given an item the feed does not hold.
    #[error("item {0} is not in the feed")]
    ItemNotFound(ItemKey),
}

/// Where a feed's first item goes: the middle of the range, leaving as much room before it, for
/// [`Feed::prepend`], as after it, for [`Feed::append`].
const FIRST_POSITION: u64 = 1 << 63;
/// How far apart [`Feed::append`] and [`Feed::prepend`] put items: room for about 32 items
/// between two neighbours, each halving the gap, and for 2^31 appends and as many prepends.
const POSITION_GAP: u64 = 1 << 32;

/// `position` as an `order` namespace key.
fn position_bytes(position: u64) -> [u8; 8] {
    position.to_be_bytes()
}

/// The position an `order` namespace key holds.
fn position_from_bytes(bytes: &[u8]) -> Result<u64, FeedError> {
    <[u8; 8]>::try_from(bytes)
        .map(u64::from_be_bytes)
        .map_err(|_| FeedError::InvalidOrderKey(bytes.to_vec()))
}

/// The item stored under `key` in the `key` namespace, if there is one.
async fn read_item(key_sub: &Prefixed, key: ItemKey) -> Result<Option<FeedItem>, FeedError> {
    let Some((_, value)) = key_sub.get(key.as_bytes()).await? else {
        return Ok(None);
    };
    let value = value.ok_or(FeedError::MissingItemValue(key))?;
    Ok(Some(serde_json::from_slice(&value)?))
}

/// A stream of [`FeedItem`]s with [`Metadata`] of its own. See the [module docs](self) for how
/// this is laid out on top of [`Hyperbee`].
#[derive(Debug)]
pub struct Feed {
    bee: Hyperbee,
}

impl Feed {
    /// Wrap a [`Hyperbee`] as a [`Feed`].
    pub fn new(bee: Hyperbee) -> Self {
        Self { bee }
    }

    /// The number of blocks in the underlying Hypercore.
    pub fn version(&self) -> u64 {
        self.bee.version()
    }

    /// Fetch the newest state of the underlying Hypercore from connected peers. See
    /// [`Peer::update`](crate::Peer::update) for what this does and does not guarantee.
    pub async fn update(&self, options: UpdateOptions) -> Result<bool, HypercoreError> {
        self.bee.core().update(options).await
    }

    /// Download every block of the underlying Hypercore, including ones appended later, for as
    /// long as the returned [`Download`] lives. See
    /// [`Peer::download_everything`](crate::Peer::download_everything).
    pub fn download_everything(&self) -> Download {
        self.bee.core().download(0..)
    }

    fn key_sub(&self) -> Prefixed {
        self.bee.sub(KEY_NAMESPACE, PrefixedConfig::default())
    }

    fn order_sub(&self) -> Prefixed {
        self.bee.sub(ORDER_NAMESPACE, PrefixedConfig::default())
    }

    fn metadata_sub(&self) -> Prefixed {
        self.bee.sub(METADATA_NAMESPACE, PrefixedConfig::default())
    }

    /// Whether the feed holds an item with this `key`.
    pub async fn has_key(&self, key: ItemKey) -> Result<bool, FeedError> {
        Ok(self.key_sub().get(key.as_bytes()).await?.is_some())
    }

    /// The position of the newest item, or of the oldest when `newest` is false. `None` for an
    /// empty feed.
    async fn end_position(&self, newest: bool) -> Result<Option<u64>, FeedError> {
        let conf = TraverseConfigBuilder::default().reversed(newest).build()?;
        let mut stream = Box::pin(self.order_sub().traverse(&conf).await?);
        match stream.next().await {
            None => Ok(None),
            Some(entry) => Ok(Some(position_from_bytes(&entry?.key)?)),
        }
    }

    /// Add `item` to the end of the feed, as its newest item.
    ///
    /// # Errors
    /// [`FeedError::DuplicateKey`] if the feed already holds an item with this key, in which case
    /// nothing is written. The check and the writes are separate steps, so two appends of the same
    /// item racing each other on one writer can both get through.
    pub async fn append(&self, item: &FeedItem) -> Result<(), FeedError> {
        self.check_new(item).await?;
        let position = match self.end_position(true).await? {
            None => FIRST_POSITION,
            Some(newest) => newest
                .checked_add(POSITION_GAP)
                .ok_or(FeedError::NoPositionAfterNewest(newest))?,
        };
        self.put_at(position, item).await
    }

    /// Add `item` to the start of the feed, as its oldest item: for entries older than any the
    /// feed holds, such as an importer filling in a source's history.
    ///
    /// # Errors
    /// As [`Feed::append`], and [`FeedError::NoPositionBeforeOldest`] if there is no room before
    /// the oldest item.
    pub async fn prepend(&self, item: &FeedItem) -> Result<(), FeedError> {
        self.check_new(item).await?;
        let position = match self.end_position(false).await? {
            None => FIRST_POSITION,
            Some(oldest) => oldest
                .checked_sub(POSITION_GAP)
                .ok_or(FeedError::NoPositionBeforeOldest(oldest))?,
        };
        self.put_at(position, item).await
    }

    /// [`FeedError::DuplicateKey`] if the feed already holds an item with `item`'s key.
    async fn check_new(&self, item: &FeedItem) -> Result<(), FeedError> {
        if self.has_key(item.key()).await? {
            return Err(FeedError::DuplicateKey(item.key()));
        }
        Ok(())
    }

    /// Store `item` and list it at `position`.
    async fn put_at(&self, position: u64, item: &FeedItem) -> Result<(), FeedError> {
        let key = item.key();
        // The item goes first: a crash between these leaves an item the feed doesn't list, where
        // the other order would leave a listed item that fails every read.
        self.key_sub()
            .put(key.as_bytes(), Some(&serde_json::to_vec(item)?))
            .await?;
        self.order_sub()
            .put(&position_bytes(position), Some(key.as_bytes()))
            .await?;
        Ok(())
    }

    /// The item with this `key`, if the feed holds one.
    pub async fn get(&self, key: ItemKey) -> Result<Option<FeedItem>, FeedError> {
        read_item(&self.key_sub(), key).await
    }

    /// Replace the stored value of `item`, which keeps its key and its position in the feed.
    /// Get the item with [`Feed::get`] (or from a stream), change its `metadata` or `data`, and
    /// pass it back.
    ///
    /// # Errors
    /// [`FeedError::ItemNotFound`] if the feed holds no item with this key, in which case nothing
    /// is written. Use [`Feed::append`] to add one.
    pub async fn replace_item(&self, item: &FeedItem) -> Result<(), FeedError> {
        let key = item.key();
        if !self.has_key(key).await? {
            return Err(FeedError::ItemNotFound(key));
        }
        self.key_sub()
            .put(key.as_bytes(), Some(&serde_json::to_vec(item)?))
            .await?;
        Ok(())
    }

    /// Stream the feed from its newest item to its oldest.
    pub async fn newest_first<'a>(
        &self,
    ) -> Result<impl Stream<Item = Result<FeedItem, FeedError>> + Send + 'a, FeedError> {
        self.items_in_order(true).await
    }

    /// Stream the feed from its oldest item to its newest.
    pub async fn oldest_first<'a>(
        &self,
    ) -> Result<impl Stream<Item = Result<FeedItem, FeedError>> + Send + 'a, FeedError> {
        self.items_in_order(false).await
    }

    /// Stream the items in feed order, or in reverse when `newest_first` is set.
    async fn items_in_order<'a>(
        &self,
        newest_first: bool,
    ) -> Result<impl Stream<Item = Result<FeedItem, FeedError>> + Send + 'a, FeedError> {
        let conf = TraverseConfigBuilder::default()
            .reversed(newest_first)
            .build()?;
        let order_stream = self.order_sub().traverse(&conf).await?;
        let key_sub = Arc::new(self.key_sub());
        Ok(order_stream.then(move |order_entry| {
            let key_sub = key_sub.clone();
            async move {
                let order_entry = order_entry?;
                position_from_bytes(&order_entry.key)?;
                let key_bytes = order_entry
                    .value
                    .ok_or(FeedError::MissingOrderValue(order_entry.key))?;
                let key = ItemKey::from_bytes(&key_bytes)
                    .ok_or_else(|| FeedError::InvalidItemKey(key_bytes.clone()))?;
                read_item(&key_sub, key)
                    .await?
                    .ok_or(FeedError::MissingKeyEntry(key))
            }
        }))
    }

    /// Set the feed's [`Metadata`], replacing any already set.
    pub async fn set_metadata(&self, metadata: &Metadata) -> Result<(), FeedError> {
        let encoded = serde_json::to_vec(metadata)?;
        self.metadata_sub()
            .put(FEED_METADATA_KEY, Some(&encoded))
            .await?;
        Ok(())
    }

    /// The feed's [`Metadata`], if it has been set.
    pub async fn metadata(&self) -> Result<Option<Metadata>, FeedError> {
        let stored = self.metadata_sub().get(FEED_METADATA_KEY).await?;
        match stored.and_then(|(_, value)| value) {
            None => Ok(None),
            Some(encoded) => Ok(Some(serde_json::from_slice(&encoded)?)),
        }
    }
}

#[cfg(test)]
pub(crate) mod test {
    use serde_json::json;

    use super::*;
    use crate::Kind;

    async fn new_feed() -> Feed {
        Feed::new(
            Hyperbee::from_ram()
                .await
                .expect("build in-memory Hyperbee"),
        )
    }

    /// An item of a kind that only exists for tests, with `title` as its title.
    pub(crate) fn item_titled(title: &str) -> FeedItem {
        FeedItem::new(
            Metadata::new(Kind::new("test/item", 1), json!({"title": title})),
            json!({"body": format!("the body of {title}")}),
        )
    }

    pub(crate) async fn items_newest_first(feed: &Feed) -> Result<Vec<FeedItem>, FeedError> {
        let mut stream = Box::pin(feed.newest_first().await?);
        let mut items = vec![];
        while let Some(item) = stream.next().await {
            items.push(item?);
        }
        Ok(items)
    }

    /// Put a placeholder item at `position`, so the next append goes after it.
    async fn skip_to_position(feed: &Feed, position: u64) -> Result<(), FeedError> {
        let placeholder = item_titled("placeholder");
        feed.key_sub()
            .put(
                placeholder.key().as_bytes(),
                Some(&serde_json::to_vec(&placeholder)?),
            )
            .await?;
        feed.order_sub()
            .put(
                &position_bytes(position),
                Some(placeholder.key().as_bytes()),
            )
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn items_stream_newest_first() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let (first, second, third) = (
            item_titled("first"),
            item_titled("second"),
            item_titled("third"),
        );

        for item in [&first, &second, &third] {
            feed.append(item).await?;
        }

        assert_eq!(items_newest_first(&feed).await?, [third, second, first]);
        Ok(())
    }

    #[tokio::test]
    async fn an_empty_feed_streams_nothing() -> Result<(), FeedError> {
        assert!(items_newest_first(&new_feed().await).await?.is_empty());
        Ok(())
    }

    /// Decimal order keys sorted `1000000` before `999999`.
    #[tokio::test]
    async fn order_survives_a_million_items() -> Result<(), FeedError> {
        let feed = new_feed().await;
        skip_to_position(&feed, FIRST_POSITION + 999_998 * POSITION_GAP).await?;
        let (before, after) = (item_titled("999,999"), item_titled("1,000,000"));

        feed.append(&before).await?;
        feed.append(&after).await?;

        let items = items_newest_first(&feed).await?;
        assert_eq!(items[..2], [after, before]);
        Ok(())
    }

    /// Positions are raw bytes, so they contain the namespace separator and need carrying.
    #[tokio::test]
    async fn order_survives_a_carry_between_position_bytes() -> Result<(), FeedError> {
        let feed = new_feed().await;
        // The gap is 2^32, so the carry is into the byte above it: 0x80000000_ffffffff steps
        // across 0x80000001_ffffffff.
        skip_to_position(&feed, FIRST_POSITION + 0xff * POSITION_GAP + 0xffff_ffff).await?;
        let (at_255, at_256, at_257) = (item_titled("255"), item_titled("256"), item_titled("257"));

        for item in [&at_255, &at_256, &at_257] {
            feed.append(item).await?;
        }

        assert_eq!(
            items_newest_first(&feed).await?[..3],
            [at_257, at_256, at_255]
        );
        Ok(())
    }

    /// Positions are compared as bytes, so their bytes must sort as the numbers do.
    #[test]
    fn positions_sort_as_bytes_as_they_do_as_numbers() -> Result<(), FeedError> {
        let positions = [
            0,
            POSITION_GAP - 1,
            FIRST_POSITION - 1,
            FIRST_POSITION,
            u64::MAX,
        ];
        for pair in positions.windows(2) {
            assert!(position_bytes(pair[0]) < position_bytes(pair[1]));
        }
        assert_eq!(
            position_from_bytes(&position_bytes(FIRST_POSITION))?,
            FIRST_POSITION
        );
        Ok(())
    }

    #[test]
    fn a_position_of_another_length_is_rejected() {
        for bytes in [&b"short"[..], &[0; 9]] {
            assert!(matches!(
                position_from_bytes(bytes),
                Err(FeedError::InvalidOrderKey(_))
            ));
        }
    }

    #[tokio::test]
    async fn the_first_item_goes_in_the_middle_and_items_are_a_gap_apart() -> Result<(), FeedError>
    {
        let feed = new_feed().await;
        feed.append(&item_titled("first")).await?;
        feed.append(&item_titled("second")).await?;
        feed.prepend(&item_titled("older")).await?;
        assert_eq!(
            feed.end_position(false).await?,
            Some(FIRST_POSITION - POSITION_GAP)
        );
        assert_eq!(
            feed.end_position(true).await?,
            Some(FIRST_POSITION + POSITION_GAP)
        );
        Ok(())
    }

    #[tokio::test]
    async fn prepended_items_come_before_the_oldest() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let (older, oldest, first, second) = (
            item_titled("older"),
            item_titled("oldest"),
            item_titled("first"),
            item_titled("second"),
        );
        // Into an empty feed, a prepend is the first item, as an append would be.
        feed.prepend(&first).await?;
        feed.append(&second).await?;
        feed.prepend(&older).await?;
        feed.prepend(&oldest).await?;

        assert_eq!(
            items_oldest_first(&feed).await?,
            [oldest, older, first, second.clone()]
        );
        assert!(matches!(
            feed.prepend(&second).await,
            Err(FeedError::DuplicateKey(key)) if key == second.key()
        ));
        Ok(())
    }

    #[tokio::test]
    async fn there_is_no_room_before_position_zero_or_after_the_last() -> Result<(), FeedError> {
        let feed = new_feed().await;
        skip_to_position(&feed, 0).await?;
        assert!(matches!(
            feed.prepend(&item_titled("older")).await,
            Err(FeedError::NoPositionBeforeOldest(0))
        ));
        skip_to_position(&feed, u64::MAX - 1).await?;
        assert!(matches!(
            feed.append(&item_titled("newer")).await,
            Err(FeedError::NoPositionAfterNewest(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn an_order_key_that_is_not_a_position_fails_reads() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let item = item_titled("item");
        feed.append(&item).await?;
        feed.order_sub()
            .put(
                &[0x80, 0, 0, 0, 0, 0, 0, 0, 0x80],
                Some(item.key().as_bytes()),
            )
            .await?;
        assert!(matches!(
            items_newest_first(&feed).await,
            Err(FeedError::InvalidOrderKey(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn has_key_reports_presence() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let (present, absent) = (item_titled("present"), item_titled("absent"));

        feed.append(&present).await?;

        assert!(feed.has_key(present.key()).await?);
        assert!(!feed.has_key(absent.key()).await?);
        Ok(())
    }

    #[tokio::test]
    async fn an_order_entry_with_no_item_is_an_error() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let missing = item_titled("never stored");
        feed.order_sub()
            .put(
                &position_bytes(FIRST_POSITION),
                Some(missing.key().as_bytes()),
            )
            .await?;

        assert!(matches!(
            items_newest_first(&feed).await,
            Err(FeedError::MissingKeyEntry(key)) if key == missing.key()
        ));
        Ok(())
    }

    async fn items_oldest_first(feed: &Feed) -> Result<Vec<FeedItem>, FeedError> {
        let mut stream = Box::pin(feed.oldest_first().await?);
        let mut items = vec![];
        while let Some(item) = stream.next().await {
            items.push(item?);
        }
        Ok(items)
    }

    #[tokio::test]
    async fn items_stream_oldest_first() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let (first, second, third) = (
            item_titled("first"),
            item_titled("second"),
            item_titled("third"),
        );

        for item in [&first, &second, &third] {
            feed.append(item).await?;
        }

        assert_eq!(items_oldest_first(&feed).await?, [first, second, third]);
        Ok(())
    }

    /// Appending an item twice used to overwrite it and add a second `order` entry, so it was
    /// listed twice.
    #[tokio::test]
    async fn appending_an_item_twice_is_rejected() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let item = item_titled("once");
        feed.append(&item).await?;

        let again = feed.append(&item).await;

        assert!(
            matches!(again, Err(FeedError::DuplicateKey(key)) if key == item.key()),
            "{again:?}"
        );
        assert_eq!(items_newest_first(&feed).await?, [item]);
        Ok(())
    }

    #[tokio::test]
    async fn get_finds_an_item_by_key() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let (present, absent) = (item_titled("present"), item_titled("absent"));

        feed.append(&present).await?;

        assert_eq!(feed.get(present.key()).await?, Some(present));
        assert_eq!(feed.get(absent.key()).await?, None);
        Ok(())
    }

    #[tokio::test]
    async fn replace_item_changes_the_value_and_keeps_the_position() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let (first, second, third) = (
            item_titled("first"),
            item_titled("second"),
            item_titled("third"),
        );
        for item in [&first, &second, &third] {
            feed.append(item).await?;
        }

        let mut edited = feed.get(second.key()).await?.expect("second was appended");
        edited.data = json!({"body": "edited"});
        feed.replace_item(&edited).await?;

        assert_eq!(feed.get(second.key()).await?, Some(edited.clone()));
        assert_eq!(items_oldest_first(&feed).await?, [first, edited, third]);
        Ok(())
    }

    #[tokio::test]
    async fn replacing_an_item_not_in_the_feed_is_rejected() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let stranger = item_titled("never appended");

        let result = feed.replace_item(&stranger).await;

        assert!(
            matches!(result, Err(FeedError::ItemNotFound(key)) if key == stranger.key()),
            "{result:?}"
        );
        assert!(items_newest_first(&feed).await?.is_empty());
        assert_eq!(feed.get(stranger.key()).await?, None);
        Ok(())
    }

    #[tokio::test]
    async fn metadata_is_unset_until_it_is_set() -> Result<(), FeedError> {
        assert_eq!(new_feed().await.metadata().await?, None);
        Ok(())
    }

    #[tokio::test]
    async fn set_metadata_replaces_the_old_metadata() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let old = Metadata::new(Kind::new("test/feed", 1), json!({"title": "old"}));
        let new = Metadata::new(Kind::new("test/other-feed", 2), json!({"title": "new"}));

        feed.set_metadata(&old).await?;
        feed.set_metadata(&new).await?;

        assert_eq!(feed.metadata().await?, Some(new));
        Ok(())
    }

    #[tokio::test]
    async fn metadata_does_not_show_up_as_an_item() -> Result<(), FeedError> {
        let feed = new_feed().await;
        let item = item_titled("the only item");
        feed.set_metadata(&Metadata::new(Kind::new("test/feed", 1), json!({})))
            .await?;

        feed.append(&item).await?;

        assert_eq!(items_newest_first(&feed).await?, [item]);
        Ok(())
    }
}
