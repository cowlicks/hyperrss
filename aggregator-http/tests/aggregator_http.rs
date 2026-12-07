//! An aggregator following a writer over an isolated local DHT, read over HTTP the way a podcast
//! app, or an application managing its feeds, would read it.

#[path = "../../aggregator/tests/common/mod.rs"]
mod common;

use std::{sync::Arc, time::Duration};

use common::{
    ARTWORK_BYTES, ENCLOSURE_BYTES, EPISODE_IMAGE_BYTES, Result, UNREACHABLE_FEED_ID,
    bootstrap_node, patterned_bytes, writer_with_an_episode,
};
use hyperrss::{BlobKey, DhtConfig, Swarm};
use hyperrss_aggregator::{Aggregator, AggregatorOptions};
use hyperrss_aggregator_http::{ServeOptions, blob_routes, feed_routes, router};

/// Serve `aggregator`'s routes on a local port, returning their origin.
async fn serve(aggregator: Arc<Aggregator>) -> Result<String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        axum::serve(listener, router(aggregator, ServeOptions::default()))
            .await
            .unwrap()
    });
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
    assert_eq!(response.headers()["content-location"], rss_url.as_str());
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
async fn feeds_are_followed_and_unfollowed_over_the_api() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let storage = tempfile::tempdir()?;
    let swarm = || Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap));
    let options = AggregatorOptions {
        feed_status_timeout: Duration::from_millis(200),
        ..AggregatorOptions::default()
    };
    let aggregator = Arc::new(Aggregator::open(storage.path(), swarm().await?, options).await?);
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
    Ok(())
}

/// An application serving blobs apart from the other routes, as the desktop app does: the RSS,
/// from one server, points its files at the other.
#[tokio::test(flavor = "multi_thread")]
async fn blobs_served_apart_are_linked_under_the_blob_origin() -> Result<()> {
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

    let blob_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let blob_origin = format!("http://{}/some-prefix", blob_listener.local_addr()?);
    let blobs = axum::Router::new().nest(
        "/some-prefix",
        blob_routes(aggregator.clone(), ServeOptions::default()),
    );
    tokio::spawn(async move { axum::serve(blob_listener, blobs).await.unwrap() });
    let options = ServeOptions {
        blob_origin: Some(blob_origin.clone()),
        ..ServeOptions::default()
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let routes = feed_routes(aggregator, options);
    tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });

    let rss = reqwest::get(format!("{origin}/feeds/{}/rss.xml", writer.feed_id()))
        .await?
        .text()
        .await?;
    let enclosure = first_attribute(&rss, "<enclosure url=\"");
    assert_eq!(
        enclosure,
        format!(
            "{blob_origin}/feeds/{}/blobs/{}",
            writer.feed_id(),
            BlobKey::of_blob(&patterned_bytes(ENCLOSURE_BYTES))
        )
    );
    let episode = reqwest::get(enclosure).await?;
    assert_eq!(episode.status(), 200);
    assert_eq!(episode.bytes().await?, patterned_bytes(ENCLOSURE_BYTES));
    Ok(())
}

/// Once a feed is held, `?update_from_peers=false` serves it without waiting for its peers, so a
/// page can show it at once even when nobody is serving the feed any more.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_feed_is_served_at_once_without_updating_from_peers() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let writer = writer_with_an_episode(bootstrap).await?;
    let feed_id = writer.feed_id();
    let storage = tempfile::tempdir()?;
    let update_timeout = Duration::from_secs(30);
    let aggregator = Arc::new(
        Aggregator::open(
            storage.path(),
            Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap)).await?,
            AggregatorOptions {
                update_timeout,
                ..AggregatorOptions::default()
            },
        )
        .await?,
    );
    assert!(aggregator.follow(&feed_id)?);
    let origin = serve(aggregator).await?;
    let rss_url = format!("{origin}/feeds/{feed_id}/rss.xml");
    let rss = reqwest::get(&rss_url).await?.text().await?;
    assert!(rss.contains("Episode 1"), "{rss}");

    drop(writer);
    let started = std::time::Instant::now();
    let held = reqwest::get(format!("{rss_url}?update_from_peers=false")).await?;
    assert_eq!(held.status(), 200);
    assert!(held.text().await?.contains("Episode 1"));
    assert!(
        started.elapsed() < update_timeout / 3,
        "took {:?}, as if it waited for a peer",
        started.elapsed()
    );
    Ok(())
}
