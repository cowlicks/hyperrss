//! Helpers shared by `hyperrss-aggregator`'s and `hyperrss-aggregator-http`'s integration tests:
//! an isolated DHT, and writers of RSS feeds to follow. `hyperrss-aggregator-http` includes this
//! file by path.
#![allow(dead_code)]

use std::net::SocketAddr;

use corestore::Corestore;
use futures_lite::StreamExt;
use hyperdht::adht::Dht;
use hyperrss::{BlobKey, DhtConfig, DiscoveryOptions, FeedItem, Kind, Metadata, Peer, Swarm};
use hyperrss_import::{
    FileMetadata, RSS_FEED_KIND, RSS_FEED_KIND_VERSION, RSS_ITEM_KIND, RSS_ITEM_KIND_VERSION,
    RssFeedMetadata, RssItemData, RssItemMetadata,
};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// 64 blocks of 64 KiB, so a response spans many of the aggregator's 256 KiB read chunks and
/// downloads a few dozen blocks in sequence. Streaming a real episode once stalled around block 34,
/// from block requests multiplying in `core` (fixed in `0502ee6`); a 10-block enclosure was too
/// small to show it.
pub const ENCLOSURE_BYTES: usize = 4 * 1024 * 1024;
pub const ARTWORK_BYTES: &[u8] = b"podcast artwork";
pub const EPISODE_IMAGE_BYTES: &[u8] = b"episode 1 artwork";

/// Start an isolated DHT and return the address to bootstrap against.
pub async fn bootstrap_node() -> Result<SocketAddr> {
    let mut bootstrap = Dht::with_config(
        DhtConfig::default()
            .empty_bootstrap_nodes()
            .set_address("127.0.0.1:0".parse()?)
            // Bound to loopback, so its `local_addr` is an address peers can use.
            .bind("127.0.0.1:0")?,
    )
    .await?;
    let addr = bootstrap.local_addr()?;
    tokio::spawn(async move { while bootstrap.next().await.is_some() {} });
    Ok(addr)
}

pub fn patterned_bytes(length: usize) -> Vec<u8> {
    (0..length).map(|index| (index % 251) as u8).collect()
}

/// A writer announcing an RSS feed with one episode whose enclosure is [`ENCLOSURE_BYTES`] long,
/// and whose summary embeds the episode's image.
pub async fn writer_with_an_episode(bootstrap: SocketAddr) -> Result<Peer> {
    writer_of_a_podcast(bootstrap, "A test podcast").await
}

/// [`writer_with_an_episode`], with the podcast titled `podcast_title`.
pub async fn writer_of_a_podcast(bootstrap: SocketAddr, podcast_title: &str) -> Result<Peer> {
    let writer = Peer::writer_with_swarm(
        &Corestore::new_mem().await,
        "podcast",
        Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap)).await?,
        DiscoveryOptions::default(),
    )
    .await?;
    let put = async |bytes: &[u8], content_type: &str| -> Result<BlobKey> {
        let metadata = FileMetadata {
            content_type: Some(content_type.to_string()),
        }
        .into_metadata();
        Ok(writer
            .keyed_blobs()
            .put(bytes, Some(metadata))
            .await?
            .blob_key)
    };
    let artwork = put(ARTWORK_BYTES, "image/png").await?;
    let episode_image = put(EPISODE_IMAGE_BYTES, "image/jpeg").await?;
    let audio = put(&patterned_bytes(ENCLOSURE_BYTES), "audio/mpeg").await?;
    let feed_metadata = RssFeedMetadata {
        title: Some(podcast_title.to_string()),
        description: Some("Episodes for tests".to_string()),
        link: Some("https://example.com".to_string()),
        image: Some(artwork),
    };
    writer
        .feed()
        .set_metadata(&Metadata::new(
            Kind::new(RSS_FEED_KIND, RSS_FEED_KIND_VERSION),
            serde_json::to_value(&feed_metadata)?,
        ))
        .await?;
    let metadata = RssItemMetadata {
        title: Some("Episode 1".to_string()),
        published: Some("2025-01-02T03:04:05+00:00".to_string()),
    };
    let data = RssItemData {
        source_id: "episode-1".to_string(),
        link: Some("https://example.com/1".to_string()),
        summary: Some(format!(
            r#"The first one <img src="{}">"#,
            episode_image.to_reference()
        )),
        content: None,
        enclosures: vec![audio],
        image: Some(episode_image),
        duration_seconds: Some(1234),
    };
    writer
        .feed()
        .append(&FeedItem::new(
            Metadata::new(
                Kind::new(RSS_ITEM_KIND, RSS_ITEM_KIND_VERSION),
                serde_json::to_value(&metadata)?,
            ),
            serde_json::to_value(&data)?,
        ))
        .await?;
    Ok(writer)
}

/// A feed id no writer has, so it can never be opened.
pub const UNREACHABLE_FEED_ID: &str = "mTUZOb3inKBFeL7H4w_asSR6TyEOMlsRADeYqh-DjR0";
