//! [`RssImporter`] against a local HTTP server serving a fixture feed and its enclosures.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::get,
};
use corestore::Corestore;
use futures_lite::StreamExt;
use hyperrss::{BlobKey, FeedItem, Kind, Metadata, Peer};
use hyperrss_import::{
    ENCLOSURE_DOWNLOAD_ATTEMPTS, FILE_KIND, FILE_KIND_VERSION, FileMetadata, ImportError,
    ImportOptions, ImportProgress, ImportReport, RSS_FEED_KIND, RSS_FEED_KIND_VERSION,
    RSS_ITEM_KIND, RSS_ITEM_KIND_VERSION, RssFeedMetadata, RssImporter, RssItemData,
    RssItemMetadata,
};
use serde_json::json;

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// One `<item>` of the fixture feed.
#[derive(Clone)]
struct FixtureEntry {
    guid: &'static str,
    title: &'static str,
    /// `pubDate` day of January 2025, so later entries can be made newer.
    day: u32,
    /// File name of an enclosure served under `/files/`.
    enclosure: Option<&'static str>,
    /// File name of an `<itunes:image>` served under `/files/`.
    image: Option<&'static str>,
    /// Text of an `<itunes:duration>`.
    duration: Option<&'static str>,
    /// File name of a `<media:content type="image/png">` served under `/files/`.
    media_content_image: Option<&'static str>,
    /// HTML for `<description>`, in place of `about {title}`. `{base}` becomes the server's URL.
    description_html: Option<&'static str>,
    /// HTML for `<content:encoded>`. `{base}` becomes the server's URL.
    content_html: Option<&'static str>,
}

fn entry(guid: &'static str, day: u32, enclosure: Option<&'static str>) -> FixtureEntry {
    FixtureEntry {
        guid,
        title: guid,
        day,
        enclosure,
        image: None,
        duration: None,
        media_content_image: None,
        description_html: None,
        content_html: None,
    }
}

#[derive(Default)]
struct ServerState {
    entries: Vec<FixtureEntry>,
    files: HashMap<String, Vec<u8>>,
    /// Files answered with a 500 instead of their bytes.
    failing_files: HashSet<String>,
    /// Files whose download breaks off after half their bytes.
    truncated_files: HashSet<String>,
    /// How many times each file was requested.
    file_requests: HashMap<String, usize>,
    /// File name of the channel's `<itunes:image>`, served under `/files/`.
    feed_image: Option<&'static str>,
    /// File name of the channel's RSS `<image>`, served under `/files/`.
    feed_rss_image: Option<&'static str>,
    /// Whether `/feed.xml` sends an `ETag` and answers a matching `If-None-Match` with a 304.
    etags: bool,
    /// How many times `/feed.xml` was sent in full, not as a 304.
    full_feed_responses: usize,
}

/// A local HTTP server serving `/feed.xml` (RSS 2.0, newest entry first) and `/files/{name}`.
struct FixtureServer {
    base_url: String,
    state: Arc<Mutex<ServerState>>,
}

impl FixtureServer {
    async fn start() -> Self {
        let state = Arc::new(Mutex::new(ServerState::default()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .route("/feed.xml", get(serve_feed))
            .route("/files/{name}", get(serve_file))
            .with_state((state.clone(), base_url.clone()));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { base_url, state }
    }

    fn feed_url(&self) -> String {
        format!("{}/feed.xml", self.base_url)
    }

    fn set_entries(&self, entries: &[FixtureEntry]) {
        self.state.lock().unwrap().entries = entries.to_vec();
    }

    fn add_file(&self, name: &str, bytes: &[u8]) {
        let mut state = self.state.lock().unwrap();
        state.files.insert(name.to_string(), bytes.to_vec());
    }

    fn set_feed_image(&self, name: Option<&'static str>) {
        self.state.lock().unwrap().feed_image = name;
    }

    fn set_feed_rss_image(&self, name: Option<&'static str>) {
        self.state.lock().unwrap().feed_rss_image = name;
    }

    fn file_requests(&self, name: &str) -> usize {
        let state = self.state.lock().unwrap();
        state.file_requests.get(name).copied().unwrap_or(0)
    }

    fn send_etags(&self) {
        self.state.lock().unwrap().etags = true;
    }

    fn full_feed_responses(&self) -> usize {
        self.state.lock().unwrap().full_feed_responses
    }

    fn set_truncated(&self, name: &str, truncated: bool) {
        let mut state = self.state.lock().unwrap();
        if truncated {
            state.truncated_files.insert(name.to_string());
        } else {
            state.truncated_files.remove(name);
        }
    }

    fn set_failing(&self, name: &str, failing: bool) {
        let mut state = self.state.lock().unwrap();
        if failing {
            state.failing_files.insert(name.to_string());
        } else {
            state.failing_files.remove(name);
        }
    }
}

type AppState = (Arc<Mutex<ServerState>>, String);

async fn serve_feed(
    State((state, base_url)): State<AppState>,
    request_headers: HeaderMap,
) -> axum::response::Response {
    let mut state = state.lock().unwrap();
    let mut entries = state.entries.clone();
    entries.sort_by_key(|entry| std::cmp::Reverse(entry.day));
    let items: String = entries
        .iter()
        .map(|entry| {
            let enclosure = entry
                .enclosure
                .map(|name| {
                    let length = state.files.get(name).map_or(0, Vec::len);
                    format!(
                        r#"<enclosure url="{base_url}/files/{name}" length="{length}" type="audio/mpeg"/>"#
                    )
                })
                .unwrap_or_default();
            let image = entry
                .image
                .map(|name| format!(r#"<itunes:image href="{base_url}/files/{name}"/>"#))
                .unwrap_or_default();
            let media_content_image = entry
                .media_content_image
                .map(|name| {
                    format!(r#"<media:content url="{base_url}/files/{name}" medium="image" type="image/png"/>"#)
                })
                .unwrap_or_default();
            let duration = entry
                .duration
                .map(|duration| format!("<itunes:duration>{duration}</itunes:duration>"))
                .unwrap_or_default();
            let description = match entry.description_html {
                Some(html) => format!("<![CDATA[{}]]>", html.replace("{base}", &base_url)),
                None => format!("about {}", entry.title),
            };
            let content = entry
                .content_html
                .map(|html| {
                    let html = html.replace("{base}", &base_url);
                    format!("<content:encoded><![CDATA[{html}]]></content:encoded>")
                })
                .unwrap_or_default();
            format!(
                "<item><guid>{}</guid><title>{}</title><link>{base_url}/{}</link>\
                 <description>{description}</description>{content}\
                 <pubDate>{:02} Jan 2025 00:00:00 GMT</pubDate>{media_content_image}{enclosure}{image}{duration}</item>",
                entry.guid, entry.title, entry.guid, entry.day
            )
        })
        .collect();
    let feed_image = state
        .feed_image
        .map(|name| format!(r#"<itunes:image href="{base_url}/files/{name}"/>"#))
        .unwrap_or_default();
    let feed_rss_image = state
        .feed_rss_image
        .map(|name| {
            format!("<image><url>{base_url}/files/{name}</url><title>Fixture podcast</title><link>{base_url}</link></image>")
        })
        .unwrap_or_default();
    let xml = format!(
        r#"<?xml version="1.0"?><rss version="2.0"
        xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"
        xmlns:media="http://search.yahoo.com/mrss/"
        xmlns:content="http://purl.org/rss/1.0/modules/content/"><channel>
        <title>Fixture podcast</title><link>{base_url}</link><description>For tests</description>
        {feed_image}{feed_rss_image}{items}</channel></rss>"#
    );
    if !state.etags {
        state.full_feed_responses += 1;
        return ([("content-type", "application/rss+xml")], xml).into_response();
    }
    let etag = format!("\"{:x}\"", {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        xml.hash(&mut hasher);
        hasher.finish()
    });
    if request_headers
        .get("if-none-match")
        .is_some_and(|sent| sent.as_bytes() == etag.as_bytes())
    {
        return (StatusCode::NOT_MODIFIED, [("etag", etag)]).into_response();
    }
    state.full_feed_responses += 1;
    (
        [
            ("content-type", "application/rss+xml".to_string()),
            ("etag", etag),
        ],
        xml,
    )
        .into_response()
}

async fn serve_file(
    State((state, _)): State<AppState>,
    Path(name): Path<String>,
) -> axum::response::Response {
    let mut state = state.lock().unwrap();
    *state.file_requests.entry(name.clone()).or_default() += 1;
    let content_type = if name.ends_with(".png") {
        "image/png"
    } else if name.ends_with(".mp4") {
        "video/mp4"
    } else {
        "application/octet-stream"
    };
    let headers = [("content-type", content_type)];
    if state.failing_files.contains(&name) {
        return (StatusCode::INTERNAL_SERVER_ERROR, headers, Vec::new()).into_response();
    }
    match state.files.get(&name) {
        Some(bytes) if state.truncated_files.contains(&name) => {
            let half = bytes[..bytes.len() / 2].to_vec();
            let body = futures_lite::stream::iter([
                Ok(half),
                Err(std::io::Error::other("the connection dropped")),
            ]);
            (StatusCode::OK, headers, axum::body::Body::from_stream(body)).into_response()
        }
        Some(bytes) => (StatusCode::OK, headers, bytes.clone()).into_response(),
        None => (StatusCode::NOT_FOUND, headers, Vec::new()).into_response(),
    }
}

async fn writer_peer() -> Peer {
    Peer::writer(&Corestore::new_mem().await, "imported")
        .await
        .unwrap()
}

/// The feed's items as `(title, data)`, oldest first.
async fn imported_items(peer: &Peer) -> Vec<(String, RssItemData)> {
    let mut stream = Box::pin(peer.feed().oldest_first().await.unwrap());
    let mut items = vec![];
    while let Some(item) = stream.next().await {
        let item = item.unwrap();
        assert_eq!(item.metadata.kind.name, RSS_ITEM_KIND);
        let metadata: RssItemMetadata = serde_json::from_value(item.metadata.data).unwrap();
        let data: RssItemData = serde_json::from_value(item.data).unwrap();
        items.push((metadata.title.unwrap(), data));
    }
    items
}

/// The bytes stored under `blob_key`, and the content type they were stored with, as a
/// `hyperrss/file`.
async fn stored_file(peer: &Peer, blob_key: &BlobKey) -> (Vec<u8>, Option<String>) {
    let entry = peer
        .keyed_blobs()
        .get_entry(blob_key)
        .await
        .unwrap()
        .expect("the file was stored");
    let bytes = peer.keyed_blobs().get(blob_key).await.unwrap().unwrap();
    let metadata = entry
        .metadata
        .expect("the importer gives every file metadata");
    assert_eq!(metadata.kind, Kind::new(FILE_KIND, FILE_KIND_VERSION));
    let file: FileMetadata = serde_json::from_value(metadata.data).unwrap();
    (bytes, file.content_type)
}

async fn imported_titles(peer: &Peer) -> Vec<String> {
    imported_items(peer)
        .await
        .into_iter()
        .map(|(title, _)| title)
        .collect()
}

#[tokio::test]
async fn a_first_import_appends_entries_oldest_first_with_their_enclosures() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("one.mp3", b"episode one audio");
    server.set_entries(&[
        entry("one", 1, Some("one.mp3")),
        entry("two", 2, None),
        entry("three", 3, None),
    ]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    let report = importer.import_once().await?;

    assert_eq!(report.appended.len(), 3);
    assert!(report.metadata_updated);
    let items = imported_items(&peer).await;
    let titles: Vec<&str> = items.iter().map(|(title, _)| title.as_str()).collect();
    assert_eq!(titles, ["one", "two", "three"]);

    let (_, one) = &items[0];
    assert_eq!(one.source_id, "one");
    assert_eq!(one.summary.as_deref(), Some("about one"));
    assert_eq!(one.enclosures, [BlobKey::of_blob(b"episode one audio")]);
    // The type the feed declared, not the server's application/octet-stream.
    assert_eq!(
        stored_file(&peer, &one.enclosures[0]).await,
        (
            b"episode one audio".to_vec(),
            Some("audio/mpeg".to_string())
        )
    );

    let metadata = peer.feed().metadata().await?.expect("metadata was set");
    assert_eq!(metadata.kind.name, RSS_FEED_KIND);
    let metadata: RssFeedMetadata = serde_json::from_value(metadata.data)?;
    assert_eq!(metadata.title.as_deref(), Some("Fixture podcast"));
    Ok(())
}

/// The source feed's URL and the URLs files came from can be private (a paid podcast's carry a
/// subscriber's token), and the feed is replicated to everyone, so neither is stored.
#[tokio::test]
async fn neither_the_source_url_nor_file_urls_are_stored() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("one.mp3", b"episode one audio");
    server.add_file("art.png", b"artwork");
    server.set_feed_image(Some("art.png"));
    server.set_entries(&[FixtureEntry {
        image: Some("art.png"),
        description_html: Some(r#"<img src="{base}/files/art.png">"#),
        ..entry("one", 1, Some("one.mp3"))
    }]);
    let peer = writer_peer().await;
    RssImporter::open(&peer, server.feed_url(), ImportOptions::default())
        .await?
        .import_once()
        .await?;

    let metadata = peer.feed().metadata().await?.expect("metadata was set");
    let item = Box::pin(peer.feed().newest_first().await?)
        .next()
        .await
        .expect("one item")?;
    let reference = BlobKey::of_blob(b"artwork").to_reference();
    assert_eq!(metadata.data["image"], reference.as_str());
    assert_eq!(item.data["image"], reference.as_str());
    assert_eq!(
        item.data["enclosures"],
        json!([BlobKey::of_blob(b"episode one audio").to_reference()])
    );
    let stored = format!("{} {}", metadata.data, item.data);
    assert!(!stored.contains("/files/"), "{stored}");
    assert!(!stored.contains("feed.xml"), "{stored}");
    Ok(())
}

#[tokio::test]
async fn an_import_with_nothing_new_writes_nothing() -> TestResult {
    let server = FixtureServer::start().await;
    server.set_entries(&[entry("one", 1, None), entry("two", 2, None)]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;
    importer.import_once().await?;
    let version = peer.feed().version();

    let report = importer.import_once().await?;

    assert!(report.appended.is_empty());
    assert!(!report.metadata_updated);
    assert_eq!(peer.feed().version(), version, "nothing was written");
    Ok(())
}

#[tokio::test]
async fn only_new_entries_are_appended() -> TestResult {
    let server = FixtureServer::start().await;
    server.set_entries(&[entry("one", 1, None), entry("two", 2, None)]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;
    importer.import_once().await?;

    server.set_entries(&[
        entry("one", 1, None),
        entry("two", 2, None),
        entry("three", 3, None),
        entry("four", 4, None),
    ]);
    let report = importer.import_once().await?;

    assert_eq!(report.appended.len(), 2);
    assert_eq!(
        imported_titles(&peer).await,
        ["one", "two", "three", "four"]
    );
    Ok(())
}

/// The importer keeps no state: a new one learns what is imported from the feed.
#[tokio::test]
async fn a_reopened_importer_does_not_import_again() -> TestResult {
    let server = FixtureServer::start().await;
    server.set_entries(&[entry("one", 1, None), entry("two", 2, None)]);
    let peer = writer_peer().await;
    RssImporter::open(&peer, server.feed_url(), ImportOptions::default())
        .await?
        .import_once()
        .await?;

    server.set_entries(&[
        entry("one", 1, None),
        entry("two", 2, None),
        entry("three", 3, None),
    ]);
    let mut reopened =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;
    let report = reopened.import_once().await?;

    assert_eq!(report.appended.len(), 1);
    assert_eq!(imported_titles(&peer).await, ["one", "two", "three"]);
    Ok(())
}

/// A failed download stops the pass at its entry: the older entries are kept, the newer ones wait,
/// and the next import resumes from the failed one, so the feed stays in order.
#[tokio::test]
async fn a_failed_enclosure_download_stops_the_pass_and_is_retried() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("two.mp3", b"two");
    server.set_failing("two.mp3", true);
    server.set_entries(&[
        entry("one", 1, None),
        entry("two", 2, Some("two.mp3")),
        entry("three", 3, None),
    ]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    let failed = importer.import_once().await;

    assert!(
        matches!(&failed, Err(ImportError::Download { url, .. }) if url.ends_with("/two.mp3")),
        "{failed:?}"
    );
    assert_eq!(imported_titles(&peer).await, ["one"]);

    server.set_failing("two.mp3", false);
    let report = importer.import_once().await?;

    assert_eq!(report.appended.len(), 2);
    assert_eq!(imported_titles(&peer).await, ["one", "two", "three"]);
    Ok(())
}

/// An enclosure is downloaded to a file in `download_dir`, which is left empty, and stored from
/// there whole: here several blocks' worth, which must read back byte for byte.
#[tokio::test]
async fn an_enclosure_is_downloaded_to_a_file_and_stored_from_it() -> TestResult {
    let server = FixtureServer::start().await;
    let episode: Vec<u8> = (0..200_000).map(|index| (index % 251) as u8).collect();
    server.add_file("episode.mp3", &episode);
    server.set_entries(&[entry("one", 1, Some("episode.mp3"))]);
    let peer = writer_peer().await;
    let download_dir = tempfile::tempdir()?;
    let options = ImportOptions {
        download_dir: download_dir.path().to_path_buf(),
        ..ImportOptions::default()
    };
    let mut importer = RssImporter::open(&peer, server.feed_url(), options).await?;

    importer.import_once().await?;

    let (_, one) = &imported_items(&peer).await[0];
    assert_eq!(one.enclosures[0], BlobKey::of_blob(&episode));
    assert_eq!(stored_file(&peer, &one.enclosures[0]).await.0, episode);
    assert_eq!(std::fs::read_dir(download_dir.path())?.count(), 0);
    Ok(())
}

/// A download that breaks off part way is an error, as before, and stores nothing: the next pass
/// downloads it again from the start.
#[tokio::test]
async fn a_download_cut_off_part_way_stores_nothing_and_is_retried() -> TestResult {
    let server = FixtureServer::start().await;
    let episode: Vec<u8> = (0..200_000).map(|index| (index % 249) as u8).collect();
    server.add_file("episode.mp3", &episode);
    server.set_truncated("episode.mp3", true);
    server.set_entries(&[entry("one", 1, Some("episode.mp3"))]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    let failed = importer.import_once().await;
    assert!(
        matches!(&failed, Err(ImportError::Download { .. })),
        "{failed:?}"
    );
    assert!(peer.keyed_blobs().get_keys().await?.is_empty());

    server.set_truncated("episode.mp3", false);
    importer.import_once().await?;
    let (_, one) = &imported_items(&peer).await[0];
    assert_eq!(stored_file(&peer, &one.enclosures[0]).await.0, episode);
    Ok(())
}

/// A file the server says is gone (404 or 410) will not come back, so its entry is imported
/// without it at once, and the entries after it are not held back.
#[tokio::test]
async fn an_enclosure_that_is_gone_is_left_out_at_once() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("three.mp3", b"three");
    server.set_entries(&[
        entry("one", 1, None),
        entry("two", 2, Some("missing.mp3")),
        entry("three", 3, Some("three.mp3")),
    ]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    let report = importer.import_once().await?;

    assert_eq!(report.appended.len(), 3, "{report:?}");
    assert_eq!(report.enclosures_left_out, 1);
    let items = imported_items(&peer).await;
    assert_eq!(items[1].0, "two");
    assert!(items[1].1.enclosures.is_empty(), "{:?}", items[1].1);
    assert_eq!(items[2].1.enclosures.len(), 1);
    assert_eq!(importer.import_once().await?.enclosures_left_out, 0);
    Ok(())
}

/// A file that keeps failing in other ways (here a 500) is retried, then left out after
/// `ENCLOSURE_DOWNLOAD_ATTEMPTS` passes, so a dead host cannot hold back the import for ever.
#[tokio::test]
async fn an_enclosure_failing_in_every_pass_is_left_out_after_the_last_attempt() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("two.mp3", b"two");
    server.set_failing("two.mp3", true);
    server.set_entries(&[
        entry("one", 1, None),
        entry("two", 2, Some("two.mp3")),
        entry("three", 3, None),
    ]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    for _ in 1..ENCLOSURE_DOWNLOAD_ATTEMPTS {
        assert!(matches!(
            importer.import_once().await,
            Err(ImportError::Download { .. })
        ));
        assert_eq!(imported_titles(&peer).await, ["one"]);
    }
    let report = importer.import_once().await?;

    assert_eq!(report.enclosures_left_out, 1);
    assert_eq!(imported_titles(&peer).await, ["one", "two", "three"]);
    assert_eq!(
        server.file_requests("two.mp3"),
        ENCLOSURE_DOWNLOAD_ATTEMPTS as usize
    );
    Ok(())
}

/// A source sending an `ETag` is asked whether it changed: unchanged, it answers 304 and nothing is
/// done; changed, it is fetched and imported as usual.
#[tokio::test]
async fn an_unchanged_source_is_not_fetched_again() -> TestResult {
    let server = FixtureServer::start().await;
    server.send_etags();
    server.set_entries(&[entry("one", 1, None), entry("two", 2, None)]);
    let peer = writer_peer().await;
    let options = ImportOptions {
        max_initial_items: Some(1),
        ..ImportOptions::default()
    };
    let mut importer = RssImporter::open(&peer, server.feed_url(), options).await?;

    let first = importer.import_once().await?;
    assert!(!first.source_unchanged);
    let unchanged = importer.import_once().await?;
    assert!(unchanged.source_unchanged, "{unchanged:?}");
    assert!(unchanged.appended.is_empty());
    assert_eq!(
        unchanged.older_entries_not_imported, 1,
        "as of the last full fetch"
    );
    assert_eq!(server.full_feed_responses(), 1);

    server.set_entries(&[
        entry("one", 1, None),
        entry("two", 2, None),
        entry("three", 3, None),
    ]);
    let changed = importer.import_once().await?;
    assert!(!changed.source_unchanged);
    assert_eq!(changed.appended.len(), 1);
    assert_eq!(imported_titles(&peer).await, ["two", "three"]);
    assert_eq!(server.full_feed_responses(), 2);
    Ok(())
}

/// A pass that fails part way keeps no version, so the next one fetches the source in full and
/// carries on, rather than being told it is unchanged.
#[tokio::test]
async fn a_failed_pass_fetches_the_source_in_full_next_time() -> TestResult {
    let server = FixtureServer::start().await;
    server.send_etags();
    server.add_file("two.mp3", b"two");
    server.set_failing("two.mp3", true);
    server.set_entries(&[entry("one", 1, None), entry("two", 2, Some("two.mp3"))]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    assert!(importer.import_once().await.is_err());
    server.set_failing("two.mp3", false);
    let report = importer.import_once().await?;

    assert!(!report.source_unchanged);
    assert_eq!(imported_titles(&peer).await, ["one", "two"]);
    assert!(importer.import_once().await?.source_unchanged);
    Ok(())
}

/// The point of `max_initial_items`: a podcast with a long back catalogue imports only its latest
/// episodes, and the skipped ones are not backfilled by the next poll. After the first import the
/// limit no longer applies: more new entries than it arriving between polls are all imported.
#[tokio::test]
async fn max_initial_items_limits_only_the_first_import_and_never_backfills() -> TestResult {
    let server = FixtureServer::start().await;
    server.set_entries(&[
        entry("one", 1, None),
        entry("two", 2, None),
        entry("three", 3, None),
        entry("four", 4, None),
    ]);
    let peer = writer_peer().await;
    let options = ImportOptions {
        max_initial_items: Some(2),
        ..ImportOptions::default()
    };
    let mut importer = RssImporter::open(&peer, server.feed_url(), options).await?;

    importer.import_once().await?;
    assert_eq!(imported_titles(&peer).await, ["three", "four"]);

    let report = importer.import_once().await?;
    assert!(report.appended.is_empty(), "{report:?}");

    server.set_entries(&[
        entry("one", 1, None),
        entry("two", 2, None),
        entry("three", 3, None),
        entry("four", 4, None),
        entry("five", 5, None),
        entry("six", 6, None),
        entry("seven", 7, None),
    ]);
    importer.import_once().await?;
    assert_eq!(
        imported_titles(&peer).await,
        ["three", "four", "five", "six", "seven"]
    );

    // A restarted importer reads what the feed holds, so the limit stays off.
    server.set_entries(&[
        entry("five", 5, None),
        entry("six", 6, None),
        entry("seven", 7, None),
        entry("eight", 8, None),
        entry("nine", 9, None),
        entry("ten", 10, None),
    ]);
    let options = ImportOptions {
        max_initial_items: Some(2),
        ..ImportOptions::default()
    };
    let mut restarted = RssImporter::open(&peer, server.feed_url(), options).await?;
    let report = restarted.import_once().await?;
    assert_eq!(report.appended.len(), 3, "{report:?}");
    Ok(())
}

/// The entries `max_initial_items` skipped can be imported later on request, newest of them first,
/// each before the oldest item, so the feed still reads in the source's order.
#[tokio::test]
async fn older_entries_are_imported_on_request_before_the_oldest() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("two.mp3", b"two");
    server.set_entries(&[
        entry("one", 1, None),
        entry("two", 2, Some("two.mp3")),
        entry("three", 3, None),
        entry("four", 4, None),
        entry("five", 5, None),
    ]);
    let peer = writer_peer().await;
    let options = ImportOptions {
        max_initial_items: Some(2),
        ..ImportOptions::default()
    };
    let mut importer = RssImporter::open(&peer, server.feed_url(), options).await?;

    let report = importer.import_once().await?;
    assert_eq!(imported_titles(&peer).await, ["four", "five"]);
    assert_eq!(report.older_entries_not_imported, 3);

    let report = importer.import_older(2).await?;
    assert_eq!(report.prepended.len(), 2);
    assert_eq!(report.older_entries_not_imported, 1);
    assert_eq!(
        imported_titles(&peer).await,
        ["two", "three", "four", "five"]
    );
    let (_, two) = &imported_items(&peer).await[0];
    assert_eq!(stored_file(&peer, &two.enclosures[0]).await.0, b"two");

    let report = importer.import_older(10).await?;
    assert_eq!(report.prepended.len(), 1);
    assert_eq!(report.older_entries_not_imported, 0);
    assert_eq!(
        imported_titles(&peer).await,
        ["one", "two", "three", "four", "five"]
    );
    assert_eq!(importer.import_older(10).await?, ImportReport::default());
    assert_eq!(importer.import_once().await?.older_entries_not_imported, 0);
    Ok(())
}

/// Nothing is older than nothing: before the first import there is no history to fill in.
#[tokio::test]
async fn import_older_imports_nothing_into_a_feed_with_nothing_imported() -> TestResult {
    let server = FixtureServer::start().await;
    server.set_entries(&[entry("one", 1, None)]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;
    assert_eq!(importer.import_older(10).await?, ImportReport::default());
    assert!(imported_titles(&peer).await.is_empty());
    Ok(())
}

/// Progress is reported as the pass goes: the entry count once the source is fetched, each entry
/// as it starts, each enclosure's size as its download starts, and each entry once appended.
#[tokio::test]
async fn an_import_reports_its_progress() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("one.mp3", b"first episode");
    server.set_entries(&[entry("one", 1, Some("one.mp3")), entry("two", 2, None)]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;
    let reports = Arc::new(Mutex::new(Vec::new()));
    let reported = reports.clone();
    importer.report_progress_to(move |progress| reported.lock().unwrap().push(progress.clone()));

    importer.import_once().await?;

    let reports = reports.lock().unwrap().clone();
    let progress = |entries_imported, title: Option<&str>, file_bytes_expected| ImportProgress {
        entries_to_import: 2,
        entries_imported,
        current_entry_title: title.map(ToString::to_string),
        file_bytes_downloaded: 0,
        file_bytes_expected,
    };
    assert_eq!(
        reports,
        [
            progress(0, None, None),
            progress(0, Some("one"), None),
            progress(0, Some("one"), Some(13)),
            progress(1, None, None),
            progress(1, Some("two"), None),
            progress(2, None, None),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn the_same_enclosure_in_two_entries_is_stored_once() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("theme.mp3", b"theme tune");
    server.add_file("copy.mp3", b"theme tune");
    server.set_entries(&[
        entry("one", 1, Some("theme.mp3")),
        entry("two", 2, Some("copy.mp3")),
    ]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    importer.import_once().await?;

    let items = imported_items(&peer).await;
    assert_eq!(items[0].1.enclosures, items[1].1.enclosures);
    assert_eq!(peer.keyed_blobs().get_keys().await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn a_source_that_is_not_a_feed_is_a_parse_error() -> TestResult {
    let server = FixtureServer::start().await;
    let peer = writer_peer().await;
    let not_a_feed = format!("{}/files/missing", server.base_url);
    server.add_file("missing", b"<html>not a feed</html>");
    let mut importer = RssImporter::open(&peer, not_a_feed, ImportOptions::default()).await?;

    let result = importer.import_once().await;

    assert!(matches!(result, Err(ImportError::Parse(_))), "{result:?}");
    assert!(imported_titles(&peer).await.is_empty());
    Ok(())
}

/// RSS items only belong in a feed whose feed kind names them, so a feed that already has another
/// feed kind is refused, and left as it was.
#[tokio::test]
async fn a_feed_of_another_feed_kind_is_refused() -> TestResult {
    let server = FixtureServer::start().await;
    server.set_entries(&[entry("one", 1, None)]);
    let peer = writer_peer().await;
    let other = Metadata::new(Kind::new("example/notes", 1), json!({"title": "Notes"}));
    peer.feed().set_metadata(&other).await?;
    let version = peer.feed().version();

    let result = RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await;

    assert!(
        matches!(&result, Err(ImportError::WrongFeedKind { found }) if found.name == "example/notes"),
        "{result:?}"
    );
    assert_eq!(peer.feed().metadata().await?, Some(other));
    assert_eq!(peer.feed().version(), version, "nothing was written");
    Ok(())
}

#[tokio::test]
async fn a_newer_rss_feed_kind_is_refused() -> TestResult {
    let server = FixtureServer::start().await;
    let peer = writer_peer().await;
    let newer = Kind::new(RSS_FEED_KIND, RSS_FEED_KIND_VERSION + 1);
    peer.feed()
        .set_metadata(&Metadata::new(newer.clone(), json!({})))
        .await?;

    let result = RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await;

    assert!(
        matches!(&result, Err(ImportError::UnsupportedKindVersion { kind }) if *kind == newer),
        "{result:?}"
    );
    Ok(())
}

/// A newer importer's items cannot be read as this version's, and skipping them would import their
/// entries again, so the feed is refused.
#[tokio::test]
async fn a_newer_rss_item_kind_is_refused() -> TestResult {
    let server = FixtureServer::start().await;
    let peer = writer_peer().await;
    let newer = Kind::new(RSS_ITEM_KIND, RSS_ITEM_KIND_VERSION + 1);
    let item = FeedItem::new(
        Metadata::new(newer.clone(), json!({"title": "from the future"})),
        json!({"a_shape": "this version does not know"}),
    );
    peer.feed().append(&item).await?;

    let result = RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await;

    assert!(
        matches!(&result, Err(ImportError::UnsupportedKindVersion { kind }) if *kind == newer),
        "{result:?}"
    );
    Ok(())
}

/// A feed with no feed kind yet is the one case where the importer claims the feed for its own.
#[tokio::test]
async fn a_feed_with_no_metadata_becomes_an_rss_feed() -> TestResult {
    let server = FixtureServer::start().await;
    server.set_entries(&[entry("one", 1, None)]);
    let peer = writer_peer().await;
    assert_eq!(peer.feed().metadata().await?, None);

    RssImporter::open(&peer, server.feed_url(), ImportOptions::default())
        .await?
        .import_once()
        .await?;

    let metadata = peer.feed().metadata().await?.expect("metadata was set");
    assert_eq!(
        metadata.kind,
        Kind::new(RSS_FEED_KIND, RSS_FEED_KIND_VERSION)
    );
    Ok(())
}

async fn feed_metadata(peer: &Peer) -> RssFeedMetadata {
    let metadata = peer
        .feed()
        .metadata()
        .await
        .unwrap()
        .expect("metadata was set");
    serde_json::from_value(metadata.data).unwrap()
}

#[tokio::test]
async fn podcast_artwork_and_episode_images_and_durations_are_stored() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("artwork.png", b"podcast artwork");
    server.add_file("episode.png", b"episode artwork");
    server.set_feed_image(Some("artwork.png"));
    server.set_entries(&[
        FixtureEntry {
            image: Some("episode.png"),
            duration: Some("1:02:03"),
            ..entry("one", 1, None)
        },
        FixtureEntry {
            duration: Some("16:11"),
            ..entry("two", 2, None)
        },
    ]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    importer.import_once().await?;

    let artwork = feed_metadata(&peer)
        .await
        .image
        .expect("the artwork was stored");
    assert_eq!(
        stored_file(&peer, &artwork).await,
        (b"podcast artwork".to_vec(), Some("image/png".to_string()))
    );

    let items = imported_items(&peer).await;
    let (_, one) = &items[0];
    assert_eq!(one.duration_seconds, Some(3723));
    // MM:SS, as Skeptoid writes it, without an iTunes title: both needed the patched feed-rs.
    assert_eq!(items[1].1.duration_seconds, Some(16 * 60 + 11));
    let image = one.image.as_ref().expect("the episode image was stored");
    assert_eq!(
        stored_file(&peer, image).await,
        (b"episode artwork".to_vec(), Some("image/png".to_string()))
    );
    Ok(())
}

/// Without source URLs stored, the importer cannot tell that the artwork is unchanged, so it
/// downloads it on every pass. The feed changes only when the artwork's bytes do.
#[tokio::test]
async fn the_artwork_is_downloaded_each_pass_and_replaced_when_it_changes() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("artwork.png", b"podcast artwork");
    server.add_file("new-artwork.png", b"new podcast artwork");
    server.set_feed_image(Some("artwork.png"));
    server.set_entries(&[entry("one", 1, None)]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    importer.import_once().await?;
    let report = importer.import_once().await?;
    assert!(!report.metadata_updated);
    assert_eq!(server.file_requests("artwork.png"), 2);

    server.set_feed_image(Some("new-artwork.png"));
    let report = importer.import_once().await?;
    assert!(report.metadata_updated);
    let artwork = feed_metadata(&peer)
        .await
        .image
        .expect("the artwork was stored");
    assert_eq!(artwork, BlobKey::of_blob(b"new podcast artwork"));
    Ok(())
}

/// Many podcasts give every episode the feed's artwork as its image.
#[tokio::test]
async fn a_url_is_downloaded_once_per_pass() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("artwork.png", b"podcast artwork");
    server.set_feed_image(Some("artwork.png"));
    let with_artwork = |guid, day| FixtureEntry {
        image: Some("artwork.png"),
        description_html: Some(r#"<img src="files/artwork.png">"#),
        ..entry(guid, day, None)
    };
    server.set_entries(&[with_artwork("one", 1), with_artwork("two", 2)]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    importer.import_once().await?;

    assert_eq!(server.file_requests("artwork.png"), 1);
    let artwork = BlobKey::of_blob(b"podcast artwork");
    for (_, item) in imported_items(&peer).await {
        assert_eq!(item.image.as_ref(), Some(&artwork));
    }
    Ok(())
}

/// Unlike a failed enclosure, which stops the pass (see
/// `a_failed_enclosure_download_stops_the_pass_and_is_retried`).
#[tokio::test]
async fn a_failed_image_download_leaves_the_image_out() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("artwork.png", b"podcast artwork");
    server.add_file("episode.png", b"episode artwork");
    server.set_failing("artwork.png", true);
    server.set_failing("episode.png", true);
    server.set_feed_image(Some("artwork.png"));
    server.set_entries(&[FixtureEntry {
        image: Some("episode.png"),
        ..entry("one", 1, None)
    }]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    let report = importer.import_once().await?;

    assert_eq!(report.appended.len(), 1);
    assert_eq!(feed_metadata(&peer).await.image, None);
    assert_eq!(imported_items(&peer).await[0].1.image, None);

    // The feed's artwork is tried again on the next poll; the entry is already imported.
    server.set_failing("artwork.png", false);
    importer.import_once().await?;
    assert!(feed_metadata(&peer).await.image.is_some());
    Ok(())
}

/// RSS 2.0 caps `<image>` at 144x400 px; podcast apps want the square `<itunes:image>`.
#[tokio::test]
async fn the_itunes_artwork_is_stored_rather_than_a_small_rss_image() -> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("artwork.png", b"square podcast artwork");
    server.add_file("logo.png", b"small logo");
    server.set_feed_image(Some("artwork.png"));
    server.set_feed_rss_image(Some("logo.png"));
    server.set_entries(&[entry("one", 1, None)]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    importer.import_once().await?;

    let artwork = feed_metadata(&peer)
        .await
        .image
        .expect("the artwork was stored");
    assert_eq!(artwork, BlobKey::of_blob(b"square podcast artwork"));
    assert_eq!(server.file_requests("logo.png"), 0);
    Ok(())
}

/// A `<media:content>` image used to be taken as an enclosure, so its failed download stopped the
/// pass at its entry for good.
#[tokio::test]
async fn a_media_content_image_is_the_items_image_and_its_failure_does_not_block_the_item()
-> TestResult {
    let server = FixtureServer::start().await;
    server.add_file("one.mp3", b"episode one audio");
    server.add_file("featured.png", b"featured image");
    server.add_file("broken.png", b"never served");
    server.set_failing("broken.png", true);
    server.set_entries(&[
        FixtureEntry {
            media_content_image: Some("featured.png"),
            ..entry("one", 1, Some("one.mp3"))
        },
        FixtureEntry {
            media_content_image: Some("broken.png"),
            ..entry("two", 2, None)
        },
    ]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    let report = importer.import_once().await?;

    assert_eq!(report.appended.len(), 2);
    let items = imported_items(&peer).await;
    let (_, one) = &items[0];
    assert_eq!(one.enclosures, [BlobKey::of_blob(b"episode one audio")]);
    assert_eq!(one.image, Some(BlobKey::of_blob(b"featured image")));
    let (_, two) = &items[1];
    assert_eq!(two.image, None);
    assert!(two.enclosures.is_empty());
    Ok(())
}

#[tokio::test]
async fn media_embedded_in_an_items_html_is_stored_and_referred_to_by_blob_reference() -> TestResult
{
    let server = FixtureServer::start().await;
    server.add_file("photo.png", b"photo");
    server.add_file("photo-2x.png", b"photo at 2x");
    server.add_file("clip.mp4", b"video clip");
    server.add_file("poster.png", b"video poster");
    server.add_file("dead.png", b"never served");
    server.set_failing("dead.png", true);
    server.set_entries(&[FixtureEntry {
        // Relative and absolute URLs, an entity in a URL, a srcset, and things that are not media.
        description_html: Some(
            r#"<p>Look: <img src="files/photo.png?size=1&amp;crop=no" srcset="{base}/files/photo.png 1x, files/photo-2x.png 2x"></p>
<img src="{base}/files/dead.png"><a href="{base}/files/clip.mp4">clip</a>
<img src="data:image/png;base64,AAAA"><iframe src="https://example.com/embed"></iframe>"#,
        ),
        content_html: Some(r#"<video src="files/clip.mp4" poster="files/poster.png"></video>"#),
        ..entry("one", 1, None)
    }]);
    let peer = writer_peer().await;
    let mut importer =
        RssImporter::open(&peer, server.feed_url(), ImportOptions::default()).await?;

    let report = importer.import_once().await?;

    assert_eq!(report.appended.len(), 1);
    let reference = |bytes: &[u8]| BlobKey::of_blob(bytes).to_reference();
    let base = &server.base_url;
    let (_, one) = &imported_items(&peer).await[0];
    assert_eq!(
        one.summary.as_deref(),
        Some(
            format!(
                r#"<p>Look: <img src="{}" srcset="{} 1x, {} 2x"></p>
<img src="{base}/files/dead.png"><a href="{base}/files/clip.mp4">clip</a>
<img src="data:image/png;base64,AAAA"><iframe src="https://example.com/embed"></iframe>"#,
                reference(b"photo"),
                reference(b"photo"),
                reference(b"photo at 2x"),
            )
            .as_str()
        )
    );
    assert_eq!(
        one.content.as_deref(),
        Some(
            format!(
                r#"<video src="{}" poster="{}"></video>"#,
                reference(b"video clip"),
                reference(b"video poster"),
            )
            .as_str()
        )
    );
    assert_eq!(
        stored_file(&peer, &BlobKey::of_blob(b"video clip")).await,
        (b"video clip".to_vec(), Some("video/mp4".to_string()))
    );
    // The query string differs, but the server ignores it, and the bytes are the same.
    assert_eq!(server.file_requests("photo.png"), 2);
    Ok(())
}
