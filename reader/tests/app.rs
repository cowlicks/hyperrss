//! The app: the reader with an aggregator in the same process, following a real writer over an
//! isolated DHT, used the way the page uses it.

#[path = "../../aggregator/tests/common/mod.rs"]
mod common;

use std::{net::SocketAddr, path::Path, sync::Arc, time::Duration};

use common::{Result, bootstrap_node, writer_with_an_episode};
use hyperrss::{DhtConfig, Swarm};
use hyperrss_aggregator::RssImports;
use hyperrss_aggregator::{Aggregator, AggregatorOptions};
use hyperrss_aggregator_http::ServeOptions;
use hyperrss_reader::{NetworkStatus, app_router, http_client};
use serde_json::Value;

/// Serve the app, kept in `storage_dir`, on a loopback port, and run its imports, as the binaries
/// do: storage opened and served first, the DHT bootstrapped alongside. Returns the page's origin.
async fn serve_app(bootstrap: SocketAddr, storage_dir: &Path) -> Result<String> {
    let swarm = Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap)).await?;
    let bootstrapping = swarm.bootstrap();
    let aggregator =
        Arc::new(Aggregator::open(storage_dir, swarm, AggregatorOptions::default()).await?);
    let (imports, imports_driver) = RssImports::open(aggregator.clone())?;
    let network = NetworkStatus::default();
    let app = app_router(
        aggregator,
        imports,
        ServeOptions::default(),
        http_client()?,
        network.clone(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::spawn(imports_driver.run());
    tokio::spawn(async move { network.follow_bootstrap(bootstrapping).await });
    Ok(origin)
}

fn test_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()?)
}

async fn post_json(http: &reqwest::Client, url: &str, body: Value) -> Result<(u16, String)> {
    let response = http
        .post(url)
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await?;
    Ok((response.status().as_u16(), response.text().await?))
}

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
    let origin = serve_app(bootstrap, storage.path()).await?;
    let http = test_client()?;

    // Served before the DHT is bootstrapped, so connecting, then connected.
    let config_url = format!("{origin}/reader/config");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let config = loop {
        let (_, config) = get_json(&http, &config_url).await?;
        assert_eq!(config["follows_feeds"], true, "{config}");
        if config["network"]["state"] != "connecting" {
            break config;
        }
        assert!(tokio::time::Instant::now() < deadline, "never connected");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        config,
        serde_json::json!({"follows_feeds": true, "network": {"state": "connected"}})
    );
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

    let (status, feed) = get_json(
        &http,
        &format!("{origin}/reader/feed?feed_id={}", writer.feed_id()),
    )
    .await?;
    assert_eq!(status, 200, "{feed}");
    assert_eq!(
        feed["feed_url"],
        format!("{origin}/feeds/{}/rss.xml", writer.feed_id())
    );
    assert_eq!(feed["title"], "A test podcast");
    assert_eq!(feed["items"][0]["title"], "Episode 1");
    let enclosure_url = feed["items"][0]["enclosures"][0]["url"].as_str().unwrap();
    assert!(
        enclosure_url.starts_with(&format!("{origin}/feeds/{}/blobs/", writer.feed_id())),
        "{enclosure_url}"
    );
    Ok(())
}

/// The import of `feed_id` as `GET /api/imports` lists it, once `done` holds for it, waiting
/// up to 30 seconds.
async fn wait_for_import(
    http: &reqwest::Client,
    imports_url: &str,
    feed_id: &str,
    done: impl Fn(&Value) -> bool,
) -> Result<Value> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let (_, imports) = get_json(http, imports_url).await?;
        let import = imports
            .as_array()
            .unwrap()
            .iter()
            .find(|import| import["feed_id"] == feed_id)
            .unwrap_or_else(|| panic!("no import of {feed_id}: {imports}"))
            .clone();
        if done(&import) {
            return Ok(import);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "never got there: {import}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn put_json(http: &reqwest::Client, url: &str, body: Value) -> Result<(u16, String)> {
    let response = http
        .put(url)
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await?;
    Ok((response.status().as_u16(), response.text().await?))
}

/// A source feed of three entries, served over HTTP; the same feed moved to `/moved.xml` with a
/// fourth entry; and a document that is not a feed.
async fn serve_source_feeds() -> Result<String> {
    const SOURCE_FEED: &str = r#"<?xml version="1.0"?>
<rss version="2.0"><channel>
  <title>A source blog</title><link>https://example.com/</link><description>Posts</description>
  <item><guid>post-3</guid><title>Post 3</title><pubDate>Wed, 03 Jan 2024 00:00:00 GMT</pubDate>
    <description>The third post</description></item>
  <item><guid>post-2</guid><title>Post 2</title><pubDate>Tue, 02 Jan 2024 00:00:00 GMT</pubDate>
    <description>The second post</description></item>
  <item><guid>post-1</guid><title>Post 1</title><pubDate>Mon, 01 Jan 2024 00:00:00 GMT</pubDate>
    <description>The first post</description></item>
</channel></rss>"#;
    // The same blog at a new address, with one post more.
    const MOVED_SOURCE_FEED: &str = r#"<?xml version="1.0"?>
<rss version="2.0"><channel>
  <title>A source blog</title><link>https://example.com/</link><description>Posts</description>
  <item><guid>post-4</guid><title>Post 4</title><pubDate>Thu, 04 Jan 2024 00:00:00 GMT</pubDate>
    <description>The fourth post</description></item>
  <item><guid>post-3</guid><title>Post 3</title><pubDate>Wed, 03 Jan 2024 00:00:00 GMT</pubDate>
    <description>The third post</description></item>
  <item><guid>post-2</guid><title>Post 2</title><pubDate>Tue, 02 Jan 2024 00:00:00 GMT</pubDate>
    <description>The second post</description></item>
</channel></rss>"#;
    let source = axum::Router::new()
        .route("/rss.xml", axum::routing::get(|| async { SOURCE_FEED }))
        .route(
            "/moved.xml",
            axum::routing::get(|| async { MOVED_SOURCE_FEED }),
        )
        .route("/not-a-feed", axum::routing::get(|| async { "just text" }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, source).await.unwrap() });
    Ok(origin)
}

/// The page's path through importing: a URL that is not a feed is refused with nothing created; a
/// feed's newest entries are imported, up to the number asked for, into a feed the app follows and
/// shows; importing it again is a no-op; and unfollowing it ends the import.
#[tokio::test(flavor = "multi_thread")]
async fn the_app_imports_an_rss_feed_into_a_feed_it_follows() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let source = serve_source_feeds().await?;
    let storage = tempfile::tempdir()?;
    let origin = serve_app(bootstrap, storage.path()).await?;
    let http = test_client()?;
    let imports_url = format!("{origin}/api/imports");

    let (status, error) = post_json(
        &http,
        &imports_url,
        serde_json::json!({"source_url": format!("{source}/not-a-feed"), "max_initial_items": 2}),
    )
    .await?;
    assert_eq!(status, 502, "{error}");
    assert!(error.contains("could not parse"), "{error}");
    let (status, error) = post_json(
        &http,
        &imports_url,
        serde_json::json!({"source_url": "ftp://example.com/rss.xml", "max_initial_items": 2}),
    )
    .await?;
    assert_eq!(status, 400, "{error}");
    let (status, error) = post_json(
        &http,
        &imports_url,
        serde_json::json!({"source_url": format!("{source}/rss.xml"), "max_initial_items": 0}),
    )
    .await?;
    assert_eq!(status, 400, "{error}");
    let (_, followed) = get_json(&http, &format!("{origin}/api/feeds")).await?;
    assert_eq!(
        followed,
        serde_json::json!([]),
        "a refused import creates nothing"
    );

    let new_import =
        serde_json::json!({"source_url": format!("{source}/rss.xml"), "max_initial_items": 2});
    let (status, body) = post_json(&http, &imports_url, new_import.clone()).await?;
    assert_eq!(status, 201, "{body}");
    let started: Value = serde_json::from_str(&body)?;
    assert_eq!(started["newly_imported"], true);
    let feed_id = started["feed_id"].as_str().unwrap().to_string();

    let import = wait_for_import(&http, &imports_url, &feed_id, |import| {
        import["state"] != "importing"
    })
    .await?;
    assert_eq!(import["state"], "imported", "{import}");
    assert_eq!(import["appended"], 2, "{import}");
    assert_eq!(import["source_url"], format!("{source}/rss.xml"));
    assert_eq!(import["max_initial_items"], 2);

    let (status, feed) =
        get_json(&http, &format!("{origin}/reader/feed?feed_id={feed_id}")).await?;
    assert_eq!(status, 200, "{feed}");
    assert_eq!(feed["title"], "A source blog");
    let mut titles: Vec<&str> = feed["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["title"].as_str().unwrap())
        .collect();
    titles.sort_unstable();
    assert_eq!(titles, ["Post 2", "Post 3"], "the newest two: {feed}");

    let (status, body) = post_json(&http, &imports_url, new_import).await?;
    assert_eq!(status, 200, "{body}");
    let again: Value = serde_json::from_str(&body)?;
    assert_eq!(
        again,
        serde_json::json!({"feed_id": feed_id, "newly_imported": false})
    );
    let (_, imports) = get_json(&http, &imports_url).await?;
    assert_eq!(imports.as_array().unwrap().len(), 1, "{imports}");

    // Check now: a check begins at once, and takes no new entries, as the source has none newer.
    assert!(import["next_check_at"].is_string(), "{import}");
    let check_url = format!("{imports_url}/{feed_id}/check");
    let (status, body) = post_json(&http, &check_url, serde_json::json!({})).await?;
    assert_eq!(status, 200, "{body}");
    let checking: Value = serde_json::from_str(&body)?;
    assert_eq!(checking["state"], "importing", "{checking}");
    assert_eq!(checking["next_check_at"], Value::Null, "{checking}");
    let checked = wait_for_import(&http, &imports_url, &feed_id, |checked| {
        checked["state"] == "imported" && checked["finished_at"] != import["finished_at"]
    })
    .await?;
    assert_eq!(
        checked["appended"], 0,
        "Post 1 is older, so not taken by a check: {checked}"
    );
    assert_eq!(checked["older_entries_not_imported"], 1, "{checked}");

    // Asked for, the older Post 1 is imported, in a check that begins at once.
    let older_url = format!("{imports_url}/{feed_id}/older");
    let (status, body) =
        post_json(&http, &older_url, serde_json::json!({"max_entries": 0})).await?;
    assert_eq!(status, 400, "{body}");
    let (status, body) =
        post_json(&http, &older_url, serde_json::json!({"max_entries": 5})).await?;
    assert_eq!(status, 200, "{body}");
    let backfilled = wait_for_import(&http, &imports_url, &feed_id, |backfilled| {
        backfilled["state"] == "imported" && backfilled["finished_at"] != checked["finished_at"]
    })
    .await?;
    assert_eq!(backfilled["older_imported"], 1, "{backfilled}");
    assert_eq!(backfilled["older_entries_not_imported"], 0, "{backfilled}");
    let (status, body) = post_json(
        &http,
        &format!("{imports_url}/{}/older", common::UNREACHABLE_FEED_ID),
        serde_json::json!({"max_entries": 5}),
    )
    .await?;
    assert_eq!(status, 404, "{body}");
    let (status, body) = post_json(
        &http,
        &format!("{imports_url}/{}/check", common::UNREACHABLE_FEED_ID),
        serde_json::json!({}),
    )
    .await?;
    assert_eq!(status, 404, "{body}");

    let unfollowed = http
        .delete(format!("{origin}/api/feeds/{feed_id}"))
        .send()
        .await?;
    assert!(unfollowed.status().is_success());
    let (_, imports) = get_json(&http, &imports_url).await?;
    assert_eq!(
        imports,
        serde_json::json!([]),
        "an unfollowed feed's import is not listed"
    );
    Ok(())
}

/// Changing an import's source URL keeps its feed, so followers keep it: the import reopens on the
/// new URL at once, recognises the entries it already has, and imports only the new one. Editing
/// an import that doesn't exist, or giving it another import's URL, is refused.
#[tokio::test(flavor = "multi_thread")]
async fn an_import_moves_to_a_new_source_url_and_keeps_its_feed() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let source = serve_source_feeds().await?;
    let storage = tempfile::tempdir()?;
    let origin = serve_app(bootstrap, storage.path()).await?;
    let http = test_client()?;
    let imports_url = format!("{origin}/api/imports");

    let original_url = format!("{source}/rss.xml");
    let (status, body) = post_json(
        &http,
        &imports_url,
        serde_json::json!({"source_url": original_url, "max_initial_items": 2}),
    )
    .await?;
    assert_eq!(status, 201, "{body}");
    let feed_id = serde_json::from_str::<Value>(&body)?["feed_id"]
        .as_str()
        .unwrap()
        .to_string();
    wait_for_import(&http, &imports_url, &feed_id, |import| {
        import["state"] == "imported"
    })
    .await?;

    let moved_url = format!("{source}/moved.xml");
    let (status, body) = put_json(
        &http,
        &format!("{imports_url}/{feed_id}"),
        serde_json::json!({"source_url": moved_url, "max_initial_items": 2}),
    )
    .await?;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        serde_json::from_str::<Value>(&body)?["source_url"],
        moved_url
    );
    let import = wait_for_import(&http, &imports_url, &feed_id, |import| {
        import["state"] == "imported" && import["appended"] == 1
    })
    .await?;
    assert_eq!(import["source_url"], moved_url, "{import}");

    let (status, feed) =
        get_json(&http, &format!("{origin}/reader/feed?feed_id={feed_id}")).await?;
    assert_eq!(status, 200, "{feed}");
    let mut titles: Vec<&str> = feed["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["title"].as_str().unwrap())
        .collect();
    titles.sort_unstable();
    assert_eq!(titles, ["Post 2", "Post 3", "Post 4"], "{feed}");
    let saved = std::fs::read_to_string(storage.path().join("rss_imports.json"))?;
    assert!(saved.contains(&moved_url), "{saved}");

    let (status, body) = put_json(
        &http,
        &format!("{imports_url}/{}", common::UNREACHABLE_FEED_ID),
        serde_json::json!({"source_url": moved_url, "max_initial_items": 2}),
    )
    .await?;
    assert_eq!(status, 404, "{body}");

    let (status, body) = post_json(
        &http,
        &imports_url,
        serde_json::json!({"source_url": original_url, "max_initial_items": 1}),
    )
    .await?;
    assert_eq!(status, 201, "a second import of the old URL: {body}");
    let other_feed_id = serde_json::from_str::<Value>(&body)?["feed_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(other_feed_id, feed_id, "each import gets its own feed");
    let (status, body) = put_json(
        &http,
        &format!("{imports_url}/{other_feed_id}"),
        serde_json::json!({"source_url": moved_url, "max_initial_items": 1}),
    )
    .await?;
    assert_eq!(status, 409, "{body}");
    Ok(())
}

/// The preview of an import: the source's title and entries, newest first, before anything is
/// created; then, once it is imported, which feed already imports it. Bad URLs are refused.
#[tokio::test(flavor = "multi_thread")]
async fn an_import_is_previewed_before_anything_is_created() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let source = serve_source_feeds().await?;
    let storage = tempfile::tempdir()?;
    let origin = serve_app(bootstrap, storage.path()).await?;
    let http = test_client()?;
    let imports_url = format!("{origin}/api/imports");
    let source_url = format!("{source}/rss.xml");
    let preview_url = |url: &str| format!("{imports_url}/preview?source_url={url}");

    let (status, preview) = get_json(&http, &preview_url(&source_url)).await?;
    assert_eq!(status, 200, "{preview}");
    assert_eq!(preview["source_url"], source_url.as_str());
    assert_eq!(preview["title"], "A source blog");
    assert_eq!(preview["already_imported_into"], Value::Null);
    let titles: Vec<&str> = preview["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["title"].as_str().unwrap())
        .collect();
    assert_eq!(
        titles,
        ["Post 3", "Post 2", "Post 1"],
        "newest first: {preview}"
    );
    let (_, followed) = get_json(&http, &format!("{origin}/api/feeds")).await?;
    assert_eq!(followed, serde_json::json!([]), "a preview creates nothing");

    let (status, body) = post_json(
        &http,
        &imports_url,
        serde_json::json!({"source_url": source_url, "max_initial_items": 1}),
    )
    .await?;
    assert_eq!(status, 201, "{body}");
    let feed_id = serde_json::from_str::<Value>(&body)?["feed_id"].clone();
    let (_, preview) = get_json(&http, &preview_url(&source_url)).await?;
    assert_eq!(preview["already_imported_into"], feed_id, "{preview}");

    let response = http
        .get(preview_url("ftp://example.com/rss.xml"))
        .send()
        .await?;
    assert_eq!(response.status(), 400);
    let response = http
        .get(preview_url(&format!("{source}/not-a-feed")))
        .send()
        .await?;
    assert_eq!(response.status(), 502);
    Ok(())
}
