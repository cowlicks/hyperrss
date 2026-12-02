//! The reader's routes against a local HTTP server serving fixture feeds.

use std::sync::{Arc, Mutex};

use axum::{Router, extract::State, http::StatusCode, routing::get};
use hyperrss_reader::{ReaderMode, ReaderState, http_client, router};
use serde_json::Value;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn podcast_xml(episode_titles: &[&str]) -> String {
    let items: String = episode_titles
        .iter()
        .enumerate()
        .map(|(index, title)| {
            format!(
                r#"<item><guid>{title}</guid><title>{title}</title>
                <pubDate>{:02} Jan 2025 00:00:00 GMT</pubDate>
                <enclosure url="https://example.com/{index}.mp3" length="10" type="audio/mpeg"/>
                <itunes:duration>0:01:40</itunes:duration></item>"#,
                index + 1
            )
        })
        .collect();
    format!(
        r#"<?xml version="1.0"?>
        <rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"><channel>
        <title>Fixture podcast</title><link>https://example.com/</link>
        <description>For tests</description>
        <itunes:image href="https://example.com/artwork.png"/>{items}</channel></rss>"#
    )
}

/// Serves `/feed.xml` (whatever the shared string holds), `/broken` (500) and `/not-a-feed`.
async fn start_feed_server(feed_xml: Arc<Mutex<String>>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new()
        .route(
            "/feed.xml",
            get(|State(feed_xml): State<Arc<Mutex<String>>>| async move {
                feed_xml.lock().unwrap().clone()
            }),
        )
        .route(
            "/broken",
            get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "oops") }),
        )
        .route("/not-a-feed", get(|| async { "<html>a web page</html>" }))
        .with_state(feed_xml);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    origin
}

/// Serves the reader for `feed_url` on a local port, returning its origin.
async fn start_reader(feed_url: String) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let state = ReaderState {
        mode: ReaderMode::OneFeed { feed_url },
        http_client: http_client().unwrap(),
    };
    tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    origin
}

#[tokio::test]
async fn the_feed_is_served_as_json_and_refetched_on_every_request() -> TestResult {
    let feed_xml = Arc::new(Mutex::new(podcast_xml(&["first"])));
    let feed_url = format!("{}/feed.xml", start_feed_server(feed_xml.clone()).await);
    let reader = start_reader(feed_url.clone()).await;
    let http = reqwest::Client::new();

    let response = http.get(format!("{reader}/reader/feed")).send().await?;
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], "application/json");
    let feed: Value = serde_json::from_str(&response.text().await?)?;
    assert_eq!(feed["feed_url"], feed_url.as_str());
    assert_eq!(feed["title"], "Fixture podcast");
    assert_eq!(feed["artwork_url"], "https://example.com/artwork.png");
    let item = &feed["items"][0];
    assert_eq!(item["title"], "first");
    assert_eq!(item["duration_seconds"], 100);
    assert_eq!(item["duration_text"], "1:40");
    assert_eq!(item["published"], "2025-01-01T00:00:00Z");
    assert_eq!(item["enclosures"][0]["display_as"], "audio");
    assert_eq!(item["enclosures"][0]["byte_length"], 10);

    *feed_xml.lock().unwrap() = podcast_xml(&["first", "second"]);
    let response = http.get(format!("{reader}/reader/feed")).send().await?;
    let feed: Value = serde_json::from_str(&response.text().await?)?;
    let titles: Vec<&str> = feed["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["title"].as_str().unwrap())
        .collect();
    assert_eq!(titles, ["second", "first"], "the new item, newest first");
    Ok(())
}

#[tokio::test]
async fn a_feed_that_cannot_be_fetched_or_parsed_is_a_bad_gateway_with_the_reason() -> TestResult {
    let feed_server = start_feed_server(Arc::new(Mutex::new(String::new()))).await;
    let http = reqwest::Client::new();
    for (path, expected_reason) in [
        ("/broken", "500 Internal Server Error"),
        ("/not-a-feed", "could not parse"),
        ("/missing", "404 Not Found"),
    ] {
        let feed_url = format!("{feed_server}{path}");
        let reader = start_reader(feed_url.clone()).await;
        let response = http.get(format!("{reader}/reader/feed")).send().await?;
        assert_eq!(response.status(), 502, "{path}");
        let body: Value = serde_json::from_str(&response.text().await?)?;
        assert_eq!(body["feed_url"], feed_url.as_str());
        let error = body["error"].as_str().unwrap();
        assert!(error.contains(expected_reason), "{path}: {error}");
    }
    Ok(())
}

#[tokio::test]
async fn the_page_and_its_script_and_styles_are_served() -> TestResult {
    let reader = start_reader("http://127.0.0.1:1/feed.xml".to_string()).await;
    let http = reqwest::Client::new();
    for (path, content_type, expected_text) in [
        ("/", "text/html; charset=utf-8", "<script src=\"/app.js\">"),
        (
            "/app.js",
            "text/javascript; charset=utf-8",
            "async function loadFeed(",
        ),
        (
            "/style.css",
            "text/css; charset=utf-8",
            "prefers-color-scheme: dark",
        ),
    ] {
        let response = http.get(format!("{reader}{path}")).send().await?;
        assert_eq!(response.status(), 200, "{path}");
        assert_eq!(response.headers()["content-type"], content_type, "{path}");
        assert!(response.text().await?.contains(expected_text), "{path}");
    }
    Ok(())
}

#[tokio::test]
async fn one_feed_mode_says_so_and_fetches_another_feed_when_asked() -> TestResult {
    let feed_server = start_feed_server(Arc::new(Mutex::new(podcast_xml(&["first"])))).await;
    let reader = start_reader("http://127.0.0.1:1/unreachable.xml".to_string()).await;
    let http = reqwest::Client::new();

    let config: Value = serde_json::from_str(
        &http
            .get(format!("{reader}/reader/config"))
            .send()
            .await?
            .text()
            .await?,
    )?;
    assert_eq!(config, serde_json::json!({"follows_feeds": false}));

    let other_feed = format!("{feed_server}/feed.xml");
    let response = http
        .get(format!("{reader}/reader/feed"))
        .query(&[("url", &other_feed)])
        .send()
        .await?;
    assert_eq!(response.status(), 200);
    let feed: Value = serde_json::from_str(&response.text().await?)?;
    assert_eq!(feed["feed_url"], other_feed.as_str());
    Ok(())
}
