//! The general shape of a feed, its items and its blobs.
//!
//! A [`Feed`](crate::Feed), each [`FeedItem`] and each blob describe themselves with a
//! [`Metadata`], whose [`Kind`] says what they are and how to read their data. Nothing here is specific to any kind of
//! content: a `Kind` decides what "author" or "published" mean, or whether they exist at all, so
//! that a feed of podcasts and a feed of something nobody has thought of yet look the same here.
//!
//! How to treat a kind it doesn't know about is up to each client.
//!
//! # Conventions across kinds
//!
//! A kind can define its data however it likes, but following these lets a client do something
//! useful with kinds it doesn't know:
//!
//! - `metadata.data.title`: a string, the human readable title.
//! - `metadata.data.content_type`: a string, a blob's MIME type, in a blob's metadata (see
//!   [`BlobEntry::content_type`](crate::BlobEntry::content_type)).

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// What a feed or item is, which decides the shape of its data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kind {
    /// The kind's name. Prefix it with something that identifies who defines it, like
    /// `hyperrss/example-item`, since two publishers could otherwise pick the same name.
    pub name: String,
    /// Bumped for breaking changes to the kind's data. Adding an optional field isn't breaking,
    /// because readers ignore fields they don't know.
    pub version: u32,
}

impl Kind {
    /// A [`Kind`] with the given `name` and `version`.
    pub fn new(name: impl Into<String>, version: u32) -> Self {
        Self {
            name: name.into(),
            version,
        }
    }
}

/// Describes a feed, an item or a blob.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Metadata {
    /// What this describes. Decides the shape of [`Metadata::data`].
    pub kind: Kind,
    /// The metadata itself, in the shape `kind` defines.
    pub data: Value,
}

impl Metadata {
    /// [`Metadata`] of the given `kind`.
    pub fn new(kind: Kind, data: Value) -> Self {
        Self { kind, data }
    }
}

/// Identifies a [`FeedItem`] within its feed. It is random, and never changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ItemKey(Uuid);

impl ItemKey {
    fn random() -> Self {
        Self(Uuid::new_v4())
    }

    pub(crate) fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Option<Self> {
        Uuid::from_slice(bytes).ok().map(Self)
    }
}

impl std::fmt::Display for ItemKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Parses the form [`Display`](std::fmt::Display) writes: a hyphenated UUID, as in an item's
/// stored `key` field.
impl std::str::FromStr for ItemKey {
    type Err = uuid::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(s).map(Self)
    }
}

/// A single item in a [`Feed`](crate::Feed).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedItem {
    key: ItemKey,
    /// Describes this item. Its [`Kind`] also decides the shape of [`FeedItem::data`].
    pub metadata: Metadata,
    /// The item's content, in the shape its kind defines. Large or binary content belongs in
    /// [`KeyedBlobs`](crate::KeyedBlobs), referenced from here.
    pub data: Value,
}

impl FeedItem {
    /// A new item, with a new random [`ItemKey`].
    pub fn new(metadata: Metadata, data: Value) -> Self {
        Self {
            key: ItemKey::random(),
            metadata,
            data,
        }
    }

    /// This item's key.
    pub fn key(&self) -> ItemKey {
        self.key
    }
}

#[cfg(test)]
mod test {
    use serde_json::json;

    use super::*;

    fn item() -> FeedItem {
        FeedItem::new(
            Metadata::new(
                Kind::new("test/note", 2),
                json!({"title": "Hello", "anything": ["the", "kind", "wants"]}),
            ),
            json!({"body": "world"}),
        )
    }

    #[test]
    fn new_items_get_different_keys() {
        assert_ne!(item().key(), item().key());
    }

    #[test]
    fn an_item_key_round_trips_through_its_bytes() {
        let key = item().key();
        assert_eq!(ItemKey::from_bytes(key.as_bytes()), Some(key));
    }

    #[test]
    fn an_item_key_round_trips_through_its_string_form() {
        let key = item().key();
        assert_eq!(key.to_string().parse::<ItemKey>().ok(), Some(key));
        assert!("not a key".parse::<ItemKey>().is_err());
    }

    #[test]
    fn a_wrong_length_item_key_is_rejected() {
        assert_eq!(ItemKey::from_bytes(b"too short"), None);
    }

    /// This is the stored format, so changing it breaks every existing feed.
    #[test]
    fn an_item_serializes_to_the_documented_shape() -> Result<(), serde_json::Error> {
        let item = item();
        assert_eq!(
            serde_json::to_value(&item)?,
            json!({
                "key": item.key().to_string(),
                "metadata": {
                    "kind": {"name": "test/note", "version": 2},
                    "data": {"title": "Hello", "anything": ["the", "kind", "wants"]},
                },
                "data": {"body": "world"},
            })
        );
        Ok(())
    }

    #[test]
    fn an_item_round_trips_through_json() -> Result<(), serde_json::Error> {
        let item = item();
        let decoded: FeedItem = serde_json::from_slice(&serde_json::to_vec(&item)?)?;
        assert_eq!(decoded, item);
        Ok(())
    }
}
