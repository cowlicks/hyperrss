//! The app: the reader with an aggregator in the same process, following a real writer over an
//! isolated DHT, used the way the page uses it.

#[path = "../../aggregator/tests/common/mod.rs"]
mod common;

use std::{sync::Arc, time::Duration};

use common::{Result, bootstrap_node, writer_with_an_episode};
use hyperrss::{DhtConfig, Swarm};
use hyperrss_aggregator::{Aggregator, AggregatorOptions};
use hyperrss_aggregator_http::ServeOptions;
use hyperrss_reader::{app_router, http_client};
use serde_json::Value;

async fn get_json(http: &reqwest::Client, url: &str) -> Result<(u16, Value)> {
    let response = http.get(url).send().await?;
    let status = response.status().as_u16();
    Ok((status, serde_json::from_str(&response.text().await?)?))
}

/// The page's path through the app: it learns it follows feeds, follows one, refreshes, and shows
/// the feed by fetching the aggregator's RSS for it through the reader.
#[tokio::test(flavor = "multi_thread")]
async fn the_app_follows_refreshes_and_shows_a_feed() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let writer = writer_with_an_episode(bootstrap).await?;
    let storage = tempfile::tempdir()?;
    let aggregator = Aggregator::open(
        storage.path(),
        Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap)).await?,
        AggregatorOptions::default(),
    )
    .await?;
    let app = app_router(
        Arc::new(aggregator),
        ServeOptions::default(),
        http_client()?,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()?;

    let (_, config) = get_json(&http, &format!("{origin}/reader/config")).await?;
    assert_eq!(config, serde_json::json!({"follows_feeds": true}));
    let (status, _) = get_json(&http, &format!("{origin}/reader/feed")).await?;
    assert_eq!(status, 400, "the app has no default feed");

    let followed = http
        .post(format!("{origin}/api/feeds"))
        .header("content-type", "application/json")
        .body(format!(r#"{{"feed_id": "{}"}}"#, writer.feed_id()))
        .send()
        .await?;
    assert_eq!(followed.status(), 201);

    let refreshed = http.post(format!("{origin}/api/refresh")).send().await?;
    let statuses: Value = serde_json::from_str(&refreshed.text().await?)?;
    let status = &statuses[0];
    assert_eq!(status["summary"]["title"], "A test podcast", "{statuses}");
    let rss_url = status["rss_url"].as_str().expect("an RSS URL").to_string();

    let (status, feed) = get_json(
        &http,
        &format!("{origin}/reader/feed?url={}", percent_encode(&rss_url)),
    )
    .await?;
    assert_eq!(status, 200, "{feed}");
    assert_eq!(feed["title"], "A test podcast");
    assert_eq!(feed["items"][0]["title"], "Episode 1");
    let enclosure_url = feed["items"][0]["enclosures"][0]["url"].as_str().unwrap();
    assert!(
        enclosure_url.starts_with(&format!("{origin}/feeds/{}/blobs/", writer.feed_id())),
        "{enclosure_url}"
    );
    Ok(())
}

/// Enough percent-encoding for a URL in a query string.
fn percent_encode(text: &str) -> String {
    text.bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (byte as char).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}
