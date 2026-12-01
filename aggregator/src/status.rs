//! What an application shows about each followed feed: [`FeedStatus`], read by
//! [`Aggregator::feed_statuses`](crate::Aggregator::feed_statuses) and
//! [`Aggregator::refresh_all`](crate::Aggregator::refresh_all).
//!
//! These types are part of the aggregator's public interface. They are serialized as they are in
//! the JSON API (see the [crate docs](crate)), apart from the URLs the HTTP layer adds.

use futures_lite::StreamExt;
use hyperrss::{BlobKey, FeedError, ItemKey, Peer};
use hyperrss_import::{RSS_FEED_KIND, RSS_FEED_KIND_VERSION, RssFeedMetadata};
use serde::Serialize;

/// One followed feed, as far as the aggregator knows it right now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FeedStatus {
    /// The feed's id: the `base64url` public key of its `keys` core.
    pub feed_id: String,
    /// What the feed holds, read from the blocks this aggregator has. `None` if it could not be
    /// read, which [`FeedStatus::problem`] explains.
    pub summary: Option<FeedSummary>,
    /// How many peers are replicating the feed right now. `0` if none are, or the feed is not
    /// open: the feed is offline as far as this aggregator can tell.
    pub connected_peer_count: usize,
    /// How the most recent attempt to fetch the feed's newest state went.
    pub last_update: LastUpdate,
    /// Why the feed could not be opened or read, if it could not. A feed this aggregator has never
    /// fetched cannot be opened until a peer that has it is found.
    pub problem: Option<String>,
}

/// How the most recent attempt to fetch a feed's newest state from its peers went, since the
/// aggregator was opened.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum LastUpdate {
    /// Not tried since the aggregator was opened, so the feed shows what was held before.
    NotThisSession,
    /// A peer was reached and had nothing newer than the feed already knew. An open feed learns
    /// new lengths in the background as peers announce them, so this can follow growth that
    /// happened just before the update.
    UpToDate,
    /// A peer was reached and the feed grew during the update.
    Grew,
    /// No peer answered in time, or the update failed.
    Failed {
        /// Why.
        error: String,
    },
}

/// The parts of a feed a list of feeds shows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FeedSummary {
    /// The feed's title, from its metadata's `title` (a convention every kind may follow).
    pub title: Option<String>,
    /// The feed's description, for a `hyperrss/rss-feed`.
    pub description: Option<String>,
    /// The feed's website, for a `hyperrss/rss-feed`.
    pub link: Option<String>,
    /// The feed's image (podcast artwork), for a `hyperrss/rss-feed`.
    pub image: Option<BlobKey>,
    /// The feed's newest items, newest first, at most
    /// [`AggregatorOptions::recent_item_count`](crate::AggregatorOptions::recent_item_count).
    pub recent_items: Vec<ItemSummary>,
}

/// The parts of an item a list of feeds shows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ItemSummary {
    /// The item's key.
    pub key: ItemKey,
    /// Its title, from its metadata's `title` convention.
    pub title: Option<String>,
    /// When it was published, as RFC 3339, from its metadata's `published` (which
    /// `hyperrss/rss-item` has).
    pub published: Option<String>,
}

/// Read `peer`'s metadata and its newest `recent_item_count` items. Reads at the newest length
/// `peer` knows, so blocks it does not hold are fetched from peers; the caller bounds the wait.
pub(crate) async fn read_feed_summary(
    peer: &Peer,
    recent_item_count: usize,
) -> Result<FeedSummary, FeedError> {
    let metadata = peer.feed().metadata().await?;
    let mut summary = FeedSummary {
        title: None,
        description: None,
        link: None,
        image: None,
        recent_items: Vec::new(),
    };
    if let Some(metadata) = metadata {
        summary.title = string_field(&metadata.data, "title");
        let kind = &metadata.kind;
        if kind.name == RSS_FEED_KIND && kind.version <= RSS_FEED_KIND_VERSION {
            // A malformed one still has its title, read above by the convention.
            if let Ok(rss) = serde_json::from_value::<RssFeedMetadata>(metadata.data) {
                summary.description = rss.description;
                summary.link = rss.link;
                summary.image = rss.image;
            }
        }
    }
    let mut items = Box::pin(peer.feed().newest_first().await?);
    while summary.recent_items.len() < recent_item_count {
        let Some(item) = items.next().await else {
            break;
        };
        let item = item?;
        summary.recent_items.push(ItemSummary {
            key: item.key(),
            title: string_field(&item.metadata.data, "title"),
            published: string_field(&item.metadata.data, "published"),
        });
    }
    Ok(summary)
}

fn string_field(data: &serde_json::Value, name: &str) -> Option<String> {
    data.get(name)?.as_str().map(ToString::to_string)
}
