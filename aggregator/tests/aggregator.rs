//! An [`Aggregator`] following a writer over an isolated local DHT, read over HTTP the way a
//! podcast app would read it.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use corestore::Corestore;
use futures_lite::StreamExt;
use hyperdht::adht::Dht;
use hyperrss::{DhtConfig, DiscoveryOptions, FeedItem, Kind, Metadata, Peer, Swarm};
use hyperrss_aggregator::{Aggregator, AggregatorOptions, router};
use hyperrss_import::{
    RSS_FEED_KIND, RSS_FEED_KIND_VERSION, RSS_ITEM_KIND, RSS_ITEM_KIND_VERSION, RssFeedMetadata,
    RssItemData, RssItemMetadata, StoredFile,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// 64 blocks of 64 KiB, so a response spans many of the aggregator's 256 KiB read chunks and
/// downloads a few dozen blocks in sequence. Streaming a real episode once stalled around block 34,
/// from block requests multiplying in `core` (fixed in `0502ee6`); a 10-block enclosure was too
/// small to show it.
const ENCLOSURE_BYTES: usize = 4 * 1024 * 1024;
const ARTWORK_BYTES: &[u8] = b"podcast artwork";
const EPISODE_IMAGE_BYTES: &[u8] = b"episode 1 artwork";

/// Start an isolated DHT and return the address to bootstrap against.
async fn bootstrap_node() -> Result<SocketAddr> {
    let mut bootstrap = Dht::with_config(
        DhtConfig::default()
            .empty_bootstrap_nodes()
            .set_address("127.0.0.1:0".parse()?),
    )
    .await?;
    let addr = bootstrap.local_addr()?;
    tokio::spawn(async move { while bootstrap.next().await.is_some() {} });
    Ok(addr)
}

fn patterned_bytes(length: usize) -> Vec<u8> {
    (0..length).map(|index| (index % 251) as u8).collect()
}

/// A writer announcing an RSS feed with one episode whose enclosure is [`ENCLOSURE_BYTES`] long.
async fn writer_with_an_episode(bootstrap: SocketAddr) -> Result<Peer> {
    let writer = Peer::writer_with_swarm(
        &Corestore::new_mem().await,
        "podcast",
        Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap)).await?,
        DiscoveryOptions::default(),
    )
    .await?;
    let feed_metadata = RssFeedMetadata {
        title: Some("A test podcast".to_string()),
        description: Some("Episodes for tests".to_string()),
        link: Some("https://example.com".to_string()),
        source_url: "https://example.com/feed.xml".to_string(),
        image: Some(StoredFile {
            blob_key: "podcast-artwork".to_string(),
            content_type: Some("image/png".to_string()),
            byte_length: ARTWORK_BYTES.len() as u64,
            original_url: "https://example.com/artwork.png".to_string(),
        }),
    };
    writer
        .feed()
        .set_metadata(&Metadata::new(
            Kind::new(RSS_FEED_KIND, RSS_FEED_KIND_VERSION),
            serde_json::to_value(&feed_metadata)?,
        ))
        .await?;
    writer
        .keyed_blobs()
        .put(b"podcast-artwork", ARTWORK_BYTES)
        .await?;
    writer
        .keyed_blobs()
        .put(b"episode-1-image", EPISODE_IMAGE_BYTES)
        .await?;
    writer
        .keyed_blobs()
        .put(b"episode-1-audio", &patterned_bytes(ENCLOSURE_BYTES))
        .await?;
    let metadata = RssItemMetadata {
        title: Some("Episode 1".to_string()),
        published: Some("2025-01-02T03:04:05+00:00".to_string()),
    };
    let data = RssItemData {
        source_id: "episode-1".to_string(),
        link: Some("https://example.com/1".to_string()),
        summary: Some("The first one".to_string()),
        content: None,
        enclosures: vec![StoredFile {
            blob_key: "episode-1-audio".to_string(),
            content_type: Some("audio/mpeg".to_string()),
            byte_length: ENCLOSURE_BYTES as u64,
            original_url: "https://example.com/1.mp3".to_string(),
        }],
        image: Some(StoredFile {
            blob_key: "episode-1-image".to_string(),
            content_type: Some("image/jpeg".to_string()),
            byte_length: EPISODE_IMAGE_BYTES.len() as u64,
            original_url: "https://example.com/1.jpg".to_string(),
        }),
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

/// Serve `aggregator`'s routes on a local port, returning their origin.
async fn serve(aggregator: Arc<Aggregator>) -> Result<String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, router(aggregator)).await.unwrap() });
    Ok(origin)
}

/// The value of the first attribute that `prefix` ends in, such as `<enclosure url="`, in an RSS
/// document.
fn first_attribute<'rss>(rss: &'rss str, prefix: &str) -> &'rss str {
    let after = rss
        .split_once(prefix)
        .unwrap_or_else(|| panic!("the RSS has no {prefix}: {rss}"))
        .1;
    &after[..after.find('"').expect("the attribute is closed")]
}

/// The whole path a podcast app takes: subscribe to the aggregator's RSS URL for a feed found only
/// by its id, then fetch the episode whole and by byte range.
#[tokio::test(flavor = "multi_thread")]
async fn a_followed_feed_is_served_as_rss_with_playable_enclosures() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let writer = writer_with_an_episode(bootstrap).await?;
    let storage = tempfile::tempdir()?;
    let aggregator = Arc::new(
        Aggregator::open(
            storage.path(),
            Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap)).await?,
            AggregatorOptions::default(),
        )
        .await?,
    );
    assert!(aggregator.follow(&writer.feed_id())?);
    let origin = serve(aggregator.clone()).await?;
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()?;

    let rss_url = format!("{origin}/feeds/{}/rss.xml", writer.feed_id());
    let response = http.get(&rss_url).send().await?;
    assert_eq!(response.status(), 200, "{}", response.text().await?);
    assert_eq!(
        response.headers()["content-type"],
        "application/rss+xml; charset=utf-8"
    );
    let rss = response.text().await?;
    assert!(rss.contains("<title>A test podcast</title>"), "{rss}");
    assert!(rss.contains("<title>Episode 1</title>"), "{rss}");
    assert!(
        rss.contains("<itunes:duration>1234</itunes:duration>"),
        "{rss}"
    );
    let enclosure = first_attribute(&rss, "<enclosure url=\"").to_string();
    assert!(enclosure.starts_with(&origin), "{enclosure}");

    let whole = http.get(&enclosure).send().await?;
    assert_eq!(whole.status(), 200);
    assert_eq!(whole.headers()["content-type"], "audio/mpeg");
    assert_eq!(whole.headers()["accept-ranges"], "bytes");
    assert_eq!(
        whole.headers()["content-length"],
        ENCLOSURE_BYTES.to_string().as_str()
    );
    assert_eq!(whole.bytes().await?, patterned_bytes(ENCLOSURE_BYTES));

    // Across the boundary between the first and second read chunks.
    let part = http
        .get(&enclosure)
        .header("range", "bytes=262000-262199")
        .send()
        .await?;
    assert_eq!(part.status(), 206);
    assert_eq!(
        part.headers()["content-range"],
        format!("bytes 262000-262199/{ENCLOSURE_BYTES}").as_str()
    );
    assert_eq!(
        part.bytes().await?,
        patterned_bytes(ENCLOSURE_BYTES)[262_000..262_200]
    );

    let past_the_end = http
        .get(&enclosure)
        .header("range", format!("bytes={ENCLOSURE_BYTES}-"))
        .send()
        .await?;
    assert_eq!(past_the_end.status(), 416);
    assert_eq!(
        past_the_end.headers()["content-range"],
        format!("bytes */{ENCLOSURE_BYTES}").as_str()
    );

    // The channel's artwork comes before any item's image.
    let feed_base = rss_url.trim_end_matches("/rss.xml");
    let image_urls: Vec<&str> = rss
        .split("<itunes:image href=\"")
        .skip(1)
        .map(|after| &after[..after.find('"').expect("the attribute is closed")])
        .collect();
    let item_key = enclosure
        .split("/items/")
        .nth(1)
        .and_then(|after| after.split('/').next())
        .expect("the enclosure URL names its item");
    let episode_image = format!("{feed_base}/items/{item_key}/image");
    assert_eq!(image_urls, [format!("{feed_base}/image"), episode_image]);
    for (url, content_type, bytes) in [
        (image_urls[0], "image/png", ARTWORK_BYTES),
        (image_urls[1], "image/jpeg", EPISODE_IMAGE_BYTES),
    ] {
        let image = http.get(url).send().await?;
        assert_eq!(image.status(), 200, "{url}");
        assert_eq!(image.headers()["content-type"], content_type);
        assert_eq!(image.bytes().await?, bytes);
    }

    let index = http.get(format!("{origin}/")).send().await?.text().await?;
    assert!(index.contains(&rss_url), "{index}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_feed_not_followed_is_not_found() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let storage = tempfile::tempdir()?;
    let aggregator = Aggregator::open(
        storage.path(),
        Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap)).await?,
        AggregatorOptions::default(),
    )
    .await?;
    let origin = serve(Arc::new(aggregator)).await?;
    let some_feed_id = "mTUZOb3inKBFeL7H4w_asSR6TyEOMlsRADeYqh-DjR0";

    let not_followed = reqwest::get(format!("{origin}/feeds/{some_feed_id}/rss.xml")).await?;
    assert_eq!(not_followed.status(), 404);

    let not_an_id = reqwest::get(format!("{origin}/feeds/not-a-feed-id/rss.xml")).await?;
    assert_eq!(
        not_an_id.status(),
        404,
        "an unknown id is simply not followed"
    );
    Ok(())
}

/// Followed feeds are remembered across restarts.
#[tokio::test(flavor = "multi_thread")]
async fn followed_feeds_survive_a_restart() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let storage = tempfile::tempdir()?;
    let feed_id = "mTUZOb3inKBFeL7H4w_asSR6TyEOMlsRADeYqh-DjR0";
    let swarm = || Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap));
    {
        let aggregator =
            Aggregator::open(storage.path(), swarm().await?, AggregatorOptions::default()).await?;
        assert!(aggregator.follow(feed_id)?);
        assert!(!aggregator.follow(feed_id)?, "following twice is a no-op");
    }

    let reopened =
        Aggregator::open(storage.path(), swarm().await?, AggregatorOptions::default()).await?;
    assert_eq!(reopened.followed_feed_ids(), [feed_id]);
    assert!(matches!(
        reopened.follow("not-a-feed-id"),
        Err(hyperrss_aggregator::AggregatorError::InvalidFeedId { .. })
    ));
    Ok(())
}
