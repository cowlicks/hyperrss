//! An [`Aggregator`] following a writer over an isolated local DHT, read over HTTP the way a
//! podcast app would read it.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use corestore::Corestore;
use futures_lite::StreamExt;
use hyperdht::adht::Dht;
use hyperrss::{BlobKey, DhtConfig, DiscoveryOptions, FeedItem, Kind, Metadata, Peer, Swarm};
use hyperrss_aggregator::{Aggregator, AggregatorOptions, LastUpdate, router};
use hyperrss_import::{
    RSS_FEED_KIND, RSS_FEED_KIND_VERSION, RSS_ITEM_KIND, RSS_ITEM_KIND_VERSION, RssFeedMetadata,
    RssItemData, RssItemMetadata,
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

/// A writer announcing an RSS feed with one episode whose enclosure is [`ENCLOSURE_BYTES`] long,
/// and whose summary embeds the episode's image.
async fn writer_with_an_episode(bootstrap: SocketAddr) -> Result<Peer> {
    writer_of_a_podcast(bootstrap, "A test podcast").await
}

/// [`writer_with_an_episode`], with the podcast titled `podcast_title`.
async fn writer_of_a_podcast(bootstrap: SocketAddr, podcast_title: &str) -> Result<Peer> {
    let writer = Peer::writer_with_swarm(
        &Corestore::new_mem().await,
        "podcast",
        Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap)).await?,
        DiscoveryOptions::default(),
    )
    .await?;
    let put = async |bytes: &[u8], content_type| -> Result<BlobKey> {
        Ok(writer
            .keyed_blobs()
            .put(bytes, Some(content_type))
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
    let artwork_url = format!("{feed_base}/blobs/{}", BlobKey::of_blob(ARTWORK_BYTES));
    let episode_image_url = format!(
        "{feed_base}/blobs/{}",
        BlobKey::of_blob(EPISODE_IMAGE_BYTES)
    );
    assert_eq!(image_urls, [&artwork_url, &episode_image_url]);
    for (url, content_type, bytes) in [
        (&artwork_url, "image/png", ARTWORK_BYTES),
        (&episode_image_url, "image/jpeg", EPISODE_IMAGE_BYTES),
    ] {
        let image = http.get(url).send().await?;
        assert_eq!(image.status(), 200, "{url}");
        assert_eq!(image.headers()["content-type"], content_type);
        assert_eq!(image.bytes().await?, bytes);
    }
    // The summary's embedded image points at the same URL, escaped as RSS text.
    assert!(
        rss.contains(&format!(
            "<description>The first one &lt;img src=&quot;{episode_image_url}&quot;&gt;</description>"
        )),
        "{rss}"
    );

    let missing = format!("{feed_base}/blobs/{}", BlobKey::of_blob(b"not stored"));
    assert_eq!(http.get(&missing).send().await?.status(), 404);
    let not_a_key = format!("{feed_base}/blobs/not-a-blob-key");
    assert_eq!(http.get(&not_a_key).send().await?.status(), 400);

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

/// A feed id no writer has, so it can never be opened.
const UNREACHABLE_FEED_ID: &str = "mTUZOb3inKBFeL7H4w_asSR6TyEOMlsRADeYqh-DjR0";

async fn json(response: reqwest::Response) -> Result<serde_json::Value> {
    Ok(serde_json::from_str(&response.text().await?)?)
}

async fn post_json(http: &reqwest::Client, url: &str, body: &str) -> Result<reqwest::Response> {
    Ok(http
        .post(url)
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await?)
}

#[tokio::test(flavor = "multi_thread")]
async fn feeds_are_followed_and_unfollowed_over_the_api_and_remembered() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let storage = tempfile::tempdir()?;
    let swarm = || Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap));
    let options = AggregatorOptions {
        feed_status_timeout: Duration::from_millis(200),
        ..AggregatorOptions::default()
    };
    let aggregator =
        Arc::new(Aggregator::open(storage.path(), swarm().await?, options.clone()).await?);
    let origin = serve(aggregator.clone()).await?;
    let http = reqwest::Client::new();
    let feeds = format!("{origin}/api/feeds");
    let follow_body = format!(r#"{{"feed_id": "{UNREACHABLE_FEED_ID}"}}"#);

    let followed = post_json(&http, &feeds, &follow_body).await?;
    assert_eq!(followed.status(), 201);
    assert_eq!(
        json(followed).await?,
        serde_json::json!({"newly_followed": true})
    );
    assert_eq!(post_json(&http, &feeds, &follow_body).await?.status(), 200);
    let not_an_id = post_json(&http, &feeds, r#"{"feed_id": "nope"}"#).await?;
    assert_eq!(not_an_id.status(), 400);

    // Never fetched, so it is listed with only its id and why it could not be read.
    let listed = json(http.get(&feeds).send().await?).await?;
    let [feed] = listed.as_array().expect("a list").as_slice() else {
        panic!("one feed: {listed}");
    };
    assert_eq!(feed["feed_id"], UNREACHABLE_FEED_ID);
    assert_eq!(feed["summary"], serde_json::Value::Null);
    assert_eq!(feed["connected_peer_count"], 0);
    assert_eq!(
        feed["last_update"],
        serde_json::json!({"state": "not_this_session"})
    );
    assert!(feed["problem"].is_string(), "{feed}");
    assert_eq!(
        feed["rss_url"],
        format!("{origin}/feeds/{UNREACHABLE_FEED_ID}/rss.xml")
    );

    let unfollow = format!("{feeds}/{UNREACHABLE_FEED_ID}");
    assert_eq!(http.delete(&unfollow).send().await?.status(), 204);
    assert_eq!(http.delete(&unfollow).send().await?.status(), 404);
    assert!(aggregator.followed_feed_ids().is_empty());

    let reopened = Aggregator::open(storage.path(), swarm().await?, options).await?;
    assert!(
        reopened.followed_feed_ids().is_empty(),
        "the unfollow was saved"
    );
    Ok(())
}

/// A refresh fetches each feed's metadata and newest items, a feed that cannot be reached does not
/// hold up the others, and afterwards the list shows what was fetched from local data alone, even
/// with every writer gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_fetches_every_feed_and_the_list_then_shows_it_offline() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let first = writer_of_a_podcast(bootstrap, "First podcast").await?;
    let second = writer_of_a_podcast(bootstrap, "Second podcast").await?;
    let storage = tempfile::tempdir()?;
    let swarm = || Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap));
    let options = AggregatorOptions {
        open_timeout: Duration::from_secs(10),
        ..AggregatorOptions::default()
    };
    let feed_ids = [
        first.feed_id(),
        second.feed_id(),
        UNREACHABLE_FEED_ID.to_string(),
    ];
    {
        let aggregator = Aggregator::open(storage.path(), swarm().await?, options.clone()).await?;
        for feed_id in &feed_ids {
            aggregator.follow(feed_id)?;
        }

        let statuses = aggregator.refresh_all().await;

        let ids: Vec<&str> = statuses
            .iter()
            .map(|status| status.feed_id.as_str())
            .collect();
        assert_eq!(ids, feed_ids, "in the order they were followed");
        for (status, title) in statuses.iter().zip(["First podcast", "Second podcast"]) {
            let summary = status
                .summary
                .as_ref()
                .unwrap_or_else(|| panic!("{status:?}"));
            assert_eq!(summary.title.as_deref(), Some(title));
            assert_eq!(summary.image, Some(BlobKey::of_blob(ARTWORK_BYTES)));
            let item_titles: Vec<_> = summary
                .recent_items
                .iter()
                .map(|item| item.title.as_deref())
                .collect();
            assert_eq!(item_titles, [Some("Episode 1")]);
            assert_eq!(status.last_update, LastUpdate::Grew);
            assert!(status.connected_peer_count > 0, "{status:?}");
            assert_eq!(status.problem, None);
        }
        let unreachable = &statuses[2];
        assert_eq!(unreachable.summary, None);
        assert!(unreachable.problem.is_some(), "{unreachable:?}");
    }
    drop((first, second));

    let reopened = Aggregator::open(
        storage.path(),
        swarm().await?,
        AggregatorOptions {
            feed_status_timeout: Duration::from_secs(5),
            ..options
        },
    )
    .await?;
    let statuses = reopened.feed_statuses().await;
    for (status, title) in statuses.iter().zip(["First podcast", "Second podcast"]) {
        let summary = status
            .summary
            .as_ref()
            .unwrap_or_else(|| panic!("{status:?}"));
        assert_eq!(summary.title.as_deref(), Some(title));
        assert_eq!(summary.recent_items.len(), 1);
        assert_eq!(status.connected_peer_count, 0, "every writer is gone");
        assert_eq!(status.last_update, LastUpdate::NotThisSession);
    }
    assert_eq!(statuses[2].summary, None);
    Ok(())
}
