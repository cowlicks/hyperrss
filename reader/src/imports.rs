//! Importing RSS feeds in the app: the user gives a feed's URL, and the app mirrors it
//! (`hyperrss-import`) into a feed of its own, which its aggregator follows, announces and serves
//! like any other ([`Aggregator::create_feed`]). The source is polled again every
//! [`POLL_INTERVAL`] for as long as the app runs.
//!
//! - `GET /reader/imports`: every import of a followed feed and how it is going, as a list of
//!   [`ImportStatus`].
//! - `GET /reader/imports/preview?source_url=https://…`: what importing that URL would bring in,
//!   as an [`ImportPreview`], so the user can decide how many entries to take. Fetches the
//!   source; creates nothing. `400 Bad Request` for a URL that is not http or https, `502 Bad
//!   Gateway` for one that cannot be fetched or is not a feed.
//! - `POST /reader/imports` with `{"source_url": "https://…", "max_new_items": 5}`: checks that the
//!   URL is a feed, creates the feed it is imported into, and starts importing. `max_new_items` is
//!   how many of the newest entries each poll imports at most, so on the first poll it is how much
//!   of the source's history the feed gets (older entries are skipped for good, see
//!   `hyperrss-import`); `null` imports every entry. Answers `201 Created` with
//!   `{"feed_id": …, "newly_imported": true}`, or `200 OK` with `"newly_imported": false` if a
//!   followed feed already imports that URL. Errors are plain text.
//! - `PUT /reader/imports/{feed_id}` with the same body: changes an import's source URL or limit.
//!   A new URL is checked to be a feed first. The import reopens with the new settings and polls
//!   at once. Answers `200 OK` with its [`ImportStatus`]; `404 Not Found` if no followed feed has
//!   that id's import, `409 Conflict` if another import already has the URL.
//!
//! Each import writes a feed named in the store by a random id, not by its URL, so the URL can
//! change (a rotated subscriber token, a moved host) and the feed, its id and its followers stay.
//! Unfollowing an imported feed stops its import at its next poll, and forgets it.
//!
//! The imports are remembered in [`IMPORTS_FILE`] in the storage directory. It holds the source
//! URLs, which can be private (a paid podcast's URL often carries a subscriber's token), so it
//! stays on this machine: the feeds themselves never record them.
//!
//! Imports run in [`RssImportsDriver::run`], which the app polls alongside its server, so nothing
//! is spawned.
//!
//! This is the one place the reader reaches into the aggregator rather than going through its
//! routes: it writes feeds of the aggregator's own.

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path as UrlPath, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, put},
};
use futures::{StreamExt, stream::FuturesUnordered};
use hyperrss_aggregator::Aggregator;
use hyperrss_import::{ImportOptions, RssImporter};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};

use crate::{EnclosureDisplay, FeedView, ReaderError, fetch_feed, server::error_with_sources};

/// How often each imported source feed is fetched again for new entries.
pub const POLL_INTERVAL: Duration = Duration::from_secs(10 * 60);
/// File in the storage directory listing the imports, as a JSON array of [`SavedImport`]s.
pub const IMPORTS_FILE: &str = "rss_imports.json";

/// Errors opening [`RssImports`].
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum RssImportsError {
    /// Reading the imports file failed.
    #[error("could not read {path}: {source}")]
    Storage {
        /// The file.
        path: PathBuf,
        /// Why it failed.
        #[source]
        source: std::io::Error,
    },
    /// The imports file is not a list of imports.
    #[error("{path} is not a list of RSS imports: {source}")]
    ImportsFile {
        /// The file.
        path: PathBuf,
        /// Why it could not be read.
        #[source]
        source: serde_json::Error,
    },
}

/// What importing a source feed would bring in, as `GET /reader/imports/preview` describes it.
#[derive(Debug, Clone, Serialize)]
pub struct ImportPreview {
    /// The source feed's URL, as it would be saved.
    pub source_url: String,
    pub title: Option<String>,
    /// The source feed's description, as HTML. Untrusted: see the page's `renderItemHtml`.
    pub description_html: Option<String>,
    /// The source feed's website.
    pub link: Option<String>,
    /// The source feed's artwork, on its own host.
    pub artwork_url: Option<String>,
    /// The followed feed that already imports this URL, if one does.
    pub already_imported_into: Option<String>,
    /// Every entry, newest first, which is the order the newest `max_new_items` are taken in.
    pub entries: Vec<PreviewEntry>,
}

/// One entry of an [`ImportPreview`].
#[derive(Debug, Clone, Serialize)]
pub struct PreviewEntry {
    pub title: Option<String>,
    /// When it was published, as RFC 3339.
    pub published: Option<String>,
    /// How long its media plays, as `h:mm:ss` or `m:ss`.
    pub duration_text: Option<String>,
    /// How many media files (enclosures that are not images) importing it would download.
    pub media_files: usize,
    /// Their total size as the source declares it, or `None` if any size is undeclared. Declared
    /// sizes are often approximate.
    pub declared_media_bytes: Option<u64>,
}

impl ImportPreview {
    fn of(feed: FeedView, already_imported_into: Option<String>) -> Self {
        let entries = feed
            .items
            .into_iter()
            .map(|item| {
                let media: Vec<_> = item
                    .enclosures
                    .iter()
                    .filter(|enclosure| enclosure.display_as != EnclosureDisplay::Image)
                    .collect();
                PreviewEntry {
                    title: item.title,
                    published: item.published,
                    duration_text: item.duration_text,
                    media_files: media.len(),
                    declared_media_bytes: media.iter().map(|enclosure| enclosure.byte_length).sum(),
                }
            })
            .collect();
        Self {
            source_url: feed.feed_url,
            title: feed.title,
            description_html: feed.description_html,
            link: feed.link,
            artwork_url: feed.artwork_url,
            already_imported_into,
            entries,
        }
    }
}

/// One import as remembered in [`IMPORTS_FILE`]: which feed it writes, and its settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SavedImport {
    feed_id: String,
    source_url: String,
    max_new_items: Option<usize>,
}

/// How an import is going.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ImportState {
    /// Fetching the source and appending its new entries, media included. A first import of a
    /// podcast takes minutes.
    Importing,
    /// The last poll finished.
    Imported {
        /// How many entries it appended.
        appended: usize,
        /// When it finished, as an RFC 3339 timestamp.
        finished_at: String,
    },
    /// The last poll failed, or the import could not start. Entries appended before the failure
    /// stay; the next poll retries.
    Failed {
        /// Why.
        error: String,
    },
}

/// An import, as `GET /reader/imports` lists it.
#[derive(Debug, Clone, Serialize)]
pub struct ImportStatus {
    /// The id of the feed it is imported into.
    pub feed_id: String,
    /// The URL of the source feed.
    pub source_url: String,
    /// How many new entries a poll imports at most; `None` for all of them.
    pub max_new_items: Option<usize>,
    /// How it is going.
    #[serde(flatten)]
    pub state: ImportState,
}

impl ImportStatus {
    fn saved(&self) -> SavedImport {
        SavedImport {
            feed_id: self.feed_id.clone(),
            source_url: self.source_url.clone(),
            max_new_items: self.max_new_items,
        }
    }
}

#[derive(Debug)]
struct Shared {
    aggregator: Arc<Aggregator>,
    http_client: reqwest::Client,
    imports_file: PathBuf,
    /// Every import, in the order they were added. The source of truth for [`IMPORTS_FILE`].
    imports: Mutex<Vec<ImportStatus>>,
    /// To [`RssImportsDriver::run`], the feed id of each new import. Held here, so the driver
    /// never sees the channel close.
    start_import: mpsc::UnboundedSender<String>,
    /// Marked changed whenever an import's settings change, so its running import reopens with
    /// them at once rather than at its next poll.
    settings_changed: watch::Sender<()>,
}

/// The app's RSS imports: their routes and state. See the [module docs](self).
#[derive(Debug, Clone)]
pub struct RssImports {
    shared: Arc<Shared>,
}

/// Runs the imports of an [`RssImports`]. See [`RssImportsDriver::run`].
#[derive(Debug)]
pub struct RssImportsDriver {
    shared: Arc<Shared>,
    /// The feed ids of the remembered imports.
    saved: Vec<String>,
    new_imports: mpsc::UnboundedReceiver<String>,
}

impl RssImports {
    /// The imports remembered in `storage_dir`, importing into feeds of `aggregator`'s own, and
    /// the driver that runs them, which must be polled for anything to be imported. Give the
    /// aggregator's own storage directory: the imports belong with the feeds they write.
    pub fn open(
        storage_dir: &Path,
        aggregator: Arc<Aggregator>,
        http_client: reqwest::Client,
    ) -> Result<(Self, RssImportsDriver), RssImportsError> {
        let imports_file = storage_dir.join(IMPORTS_FILE);
        let saved = read_saved_imports(&imports_file)?;
        let imports = saved
            .iter()
            .map(|saved| ImportStatus {
                feed_id: saved.feed_id.clone(),
                source_url: saved.source_url.clone(),
                max_new_items: saved.max_new_items,
                state: ImportState::Importing,
            })
            .collect();
        let (start_import, new_imports) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            aggregator,
            http_client,
            imports_file,
            imports: Mutex::new(imports),
            start_import,
            settings_changed: watch::Sender::new(()),
        });
        let driver = RssImportsDriver {
            shared: shared.clone(),
            saved: saved.into_iter().map(|saved| saved.feed_id).collect(),
            new_imports,
        };
        Ok((Self { shared }, driver))
    }

    /// `GET` and `POST /reader/imports`.
    pub(crate) fn routes(self) -> Router {
        Router::new()
            .route("/reader/imports", get(list_imports).post(start_import))
            .route("/reader/imports/preview", get(preview_import))
            .route("/reader/imports/{feed_id}", put(update_import))
            .with_state(self)
    }
}

impl RssImportsDriver {
    /// Run every import, the remembered ones and those started from then on, each polling its
    /// source every [`POLL_INTERVAL`]. Never returns: drop it to stop importing.
    pub async fn run(self) {
        let Self {
            shared,
            saved,
            mut new_imports,
        } = self;
        let mut running: FuturesUnordered<_> = saved
            .into_iter()
            .map(|feed_id| run_import(shared.clone(), feed_id))
            .collect();
        loop {
            tokio::select! {
                Some(feed_id) = new_imports.recv() => running.push(run_import(shared.clone(), feed_id)),
                Some(()) = running.next(), if !running.is_empty() => {}
            }
        }
    }
}

impl Shared {
    fn set_state(&self, feed_id: &str, state: ImportState) {
        if let Some(import) = lock(&self.imports)
            .iter_mut()
            .find(|import| import.feed_id == feed_id)
        {
            import.state = state;
        }
    }

    /// The import writing `feed_id`, as it is now.
    fn saved_import(&self, feed_id: &str) -> Option<SavedImport> {
        lock(&self.imports)
            .iter()
            .find(|import| import.feed_id == feed_id)
            .map(ImportStatus::saved)
    }

    /// The followed feed whose import has this source URL, if any.
    fn followed_import_of(&self, source_url: &str) -> Option<String> {
        let followed = self.aggregator.followed_feed_ids();
        lock(&self.imports)
            .iter()
            .find(|import| import.source_url == source_url && followed.contains(&import.feed_id))
            .map(|import| import.feed_id.clone())
    }

    fn forget(&self, feed_id: &str) {
        let mut imports = lock(&self.imports);
        imports.retain(|import| import.feed_id != feed_id);
        if let Err(error) = write_saved_imports(&self.imports_file, &imports) {
            warn!(%feed_id, %error, "could not forget the import");
        }
    }
}

/// Import the source of the import writing `feed_id` into that feed every [`POLL_INTERVAL`],
/// until the feed is unfollowed. When the import's settings change, it reopens with them and
/// polls at once.
async fn run_import(shared: Arc<Shared>, feed_id: String) {
    let fail = |error: String| {
        warn!(%feed_id, %error, "could not start importing");
        shared.set_state(&feed_id, ImportState::Failed { error });
    };
    let peer = match shared.aggregator.feed(&feed_id).await {
        Ok(peer) => peer,
        Err(error) => return fail(error_with_sources(&error)),
    };
    let mut settings_changed = shared.settings_changed.subscribe();
    // The importer, and the settings it was opened with.
    let mut importer: Option<(SavedImport, RssImporter<'_>)> = None;
    let mut polls = tokio::time::interval(POLL_INTERVAL);
    polls.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let woken_by_a_settings_change = tokio::select! {
            _ = polls.tick() => false,
            Ok(()) = settings_changed.changed() => true,
        };
        if !shared.aggregator.followed_feed_ids().contains(&feed_id) {
            info!(%feed_id, "the feed was unfollowed, so its import stops");
            shared.forget(&feed_id);
            return;
        }
        let Some(settings) = shared.saved_import(&feed_id) else {
            return;
        };
        let settings_are_new = importer
            .as_ref()
            .is_none_or(|(opened_with, _)| *opened_with != settings);
        if !settings_are_new && woken_by_a_settings_change {
            // Another import's settings changed.
            continue;
        }
        if settings_are_new {
            if importer.is_some() {
                info!(%feed_id, "the import's settings changed, so it reopens");
            }
            let options = ImportOptions {
                max_new_items: settings.max_new_items,
                ..ImportOptions::default()
            };
            match RssImporter::open(&peer, settings.source_url.clone(), options).await {
                Ok(opened) => importer = Some((settings, opened)),
                Err(error) => {
                    importer = None;
                    fail(error_with_sources(&error));
                    continue;
                }
            }
            // The next poll comes a whole interval after this one.
            polls.reset();
        }
        let (_, importer) = importer.as_mut().expect("opened above when it was missing");
        shared.set_state(&feed_id, ImportState::Importing);
        let state = match importer.import_once().await {
            Ok(report) => {
                info!(%feed_id, appended = report.appended.len(), "imported");
                ImportState::Imported {
                    appended: report.appended.len(),
                    finished_at: jiff::Timestamp::now().to_string(),
                }
            }
            Err(error) => {
                let error = error_with_sources(&error);
                warn!(%feed_id, %error, "import failed, retrying next poll");
                ImportState::Failed { error }
            }
        };
        shared.set_state(&feed_id, state);
    }
}

/// The body of `POST /reader/imports`.
#[derive(Debug, Deserialize)]
struct NewImport {
    source_url: String,
    max_new_items: Option<usize>,
}

#[derive(Debug, Serialize)]
struct ImportStarted {
    feed_id: String,
    newly_imported: bool,
}

async fn list_imports(State(imports): State<RssImports>) -> Json<Vec<ImportStatus>> {
    let followed = imports.shared.aggregator.followed_feed_ids();
    Json(
        lock(&imports.shared.imports)
            .iter()
            .filter(|import| followed.contains(&import.feed_id))
            .cloned()
            .collect(),
    )
}

/// The trimmed source URL of `new_import`, or the `400 Bad Request` refusing it.
fn checked_import_settings(new_import: &NewImport) -> Result<String, (StatusCode, String)> {
    if new_import.max_new_items == Some(0) {
        return Err((
            StatusCode::BAD_REQUEST,
            "import at least one entry, or no limit to import every entry".to_string(),
        ));
    }
    checked_source_url(&new_import.source_url)
}

/// `source_url` trimmed, or the `400 Bad Request` refusing it if it is not http or https.
fn checked_source_url(source_url: &str) -> Result<String, (StatusCode, String)> {
    let source_url = source_url.trim();
    if !reqwest::Url::parse(source_url).is_ok_and(|url| matches!(url.scheme(), "http" | "https")) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("{source_url:?} is not an http or https URL"),
        ));
    }
    Ok(source_url.to_string())
}

/// The query of `GET /reader/imports/preview`.
#[derive(Debug, Deserialize)]
struct PreviewQuery {
    source_url: String,
}

/// `GET /reader/imports/preview`. See the [module docs](self).
async fn preview_import(
    State(imports): State<RssImports>,
    Query(query): Query<PreviewQuery>,
) -> Response {
    let shared = &imports.shared;
    let source_url = match checked_source_url(&query.source_url) {
        Ok(source_url) => source_url,
        Err(refusal) => return refusal.into_response(),
    };
    match fetch_feed(&shared.http_client, &source_url).await {
        Ok(feed) => {
            let already_imported_into = shared.followed_import_of(&source_url);
            Json(ImportPreview::of(feed, already_imported_into)).into_response()
        }
        Err(error) => feed_fetch_refusal(&error).into_response(),
    }
}

/// The status and plain-text body for a source feed that could not be fetched or parsed.
fn feed_fetch_refusal(error: &ReaderError) -> (StatusCode, String) {
    let status = match error {
        ReaderError::HttpClient(_) => StatusCode::INTERNAL_SERVER_ERROR,
        _ => StatusCode::BAD_GATEWAY,
    };
    (status, error_with_sources(error))
}

/// Fetch `source_url` to check that it is a feed, before anything is changed, so a mistyped URL
/// leaves nothing behind.
async fn check_is_a_feed(shared: &Shared, source_url: &str) -> Result<(), (StatusCode, String)> {
    fetch_feed(&shared.http_client, source_url)
        .await
        .map_err(|error| feed_fetch_refusal(&error))
        .map(|_feed| ())
}

async fn start_import(
    State(imports): State<RssImports>,
    Json(new_import): Json<NewImport>,
) -> Response {
    let shared = &imports.shared;
    let source_url = match checked_import_settings(&new_import) {
        Ok(source_url) => source_url,
        Err(refusal) => return refusal.into_response(),
    };
    if let Some(feed_id) = shared.followed_import_of(&source_url) {
        let body = ImportStarted {
            feed_id,
            newly_imported: false,
        };
        return (StatusCode::OK, Json(body)).into_response();
    }
    if let Err(refusal) = check_is_a_feed(shared, &source_url).await {
        return refusal.into_response();
    }
    // Named by a random id rather than the URL, so the URL can change and the feed stays.
    let feed_name = format!("rss-import {}", uuid::Uuid::new_v4());
    let (feed_id, _) = match shared.aggregator.create_feed(&feed_name).await {
        Ok(created) => created,
        Err(error) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("could not create the feed: {}", error_with_sources(&error)),
            )
                .into_response();
        }
    };
    let import = ImportStatus {
        feed_id: feed_id.clone(),
        source_url,
        max_new_items: new_import.max_new_items,
        state: ImportState::Importing,
    };
    {
        let mut statuses = lock(&shared.imports);
        statuses.push(import.clone());
        if let Err(error) = write_saved_imports(&shared.imports_file, &statuses) {
            statuses.pop();
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("could not save the import: {error}"),
            )
                .into_response();
        }
    }
    info!(%feed_id, max_new_items = ?import.max_new_items, "starting an RSS import");
    shared
        .start_import
        .send(feed_id.clone())
        .expect("the driver's receiver lives as long as the sender it shares");
    let body = ImportStarted {
        feed_id,
        newly_imported: true,
    };
    (StatusCode::CREATED, Json(body)).into_response()
}

/// `PUT /reader/imports/{feed_id}`: change an import's source URL or limit. See the
/// [module docs](self).
async fn update_import(
    State(imports): State<RssImports>,
    UrlPath(feed_id): UrlPath<String>,
    Json(new_settings): Json<NewImport>,
) -> Response {
    let shared = &imports.shared;
    let source_url = match checked_import_settings(&new_settings) {
        Ok(source_url) => source_url,
        Err(refusal) => return refusal.into_response(),
    };
    let not_found = || {
        (
            StatusCode::NOT_FOUND,
            format!("no followed feed {feed_id} is imported"),
        )
            .into_response()
    };
    if !shared.aggregator.followed_feed_ids().contains(&feed_id) {
        return not_found();
    }
    let Some(current) = shared.saved_import(&feed_id) else {
        return not_found();
    };
    if let Some(other_feed_id) = shared.followed_import_of(&source_url)
        && other_feed_id != feed_id
    {
        return (
            StatusCode::CONFLICT,
            format!("feed {other_feed_id} already imports {source_url}"),
        )
            .into_response();
    }
    if source_url != current.source_url
        && let Err(refusal) = check_is_a_feed(shared, &source_url).await
    {
        return refusal.into_response();
    }
    let updated = {
        let mut statuses = lock(&shared.imports);
        let Some(position) = statuses.iter().position(|import| import.feed_id == feed_id) else {
            return not_found();
        };
        let previous = statuses[position].clone();
        statuses[position].source_url = source_url;
        statuses[position].max_new_items = new_settings.max_new_items;
        if let Err(error) = write_saved_imports(&shared.imports_file, &statuses) {
            statuses[position] = previous;
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("could not save the import: {error}"),
            )
                .into_response();
        }
        statuses[position].clone()
    };
    info!(%feed_id, max_new_items = ?updated.max_new_items, "changed an RSS import's settings");
    shared.settings_changed.send_replace(());
    (StatusCode::OK, Json(updated)).into_response()
}

fn read_saved_imports(path: &Path) -> Result<Vec<SavedImport>, RssImportsError> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(RssImportsError::Storage {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    serde_json::from_slice(&bytes).map_err(|source| RssImportsError::ImportsFile {
        path: path.to_path_buf(),
        source,
    })
}

/// Write the imports to a temporary file and rename it over the old one, so a crash leaves either
/// the old list or the new one.
fn write_saved_imports(path: &Path, imports: &[ImportStatus]) -> std::io::Result<()> {
    let saved: Vec<SavedImport> = imports.iter().map(ImportStatus::saved).collect();
    let json = serde_json::to_vec_pretty(&saved).expect("a list of imports always serializes");
    let temporary = path.with_extension("json.tmp");
    std::fs::write(&temporary, json)?;
    std::fs::rename(&temporary, path)
}

/// Take a lock, ignoring poisoning: the data stays usable after a panic elsewhere.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse_feed;

    /// Images are not media files; a size the source leaves out makes the entry's total unknown.
    #[test]
    fn a_preview_counts_media_files_and_their_declared_sizes() {
        let rss = br#"<?xml version="1.0"?>
<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"><channel>
  <title>A podcast</title><link>https://example.com/</link><description>Episodes</description>
  <item><guid>3</guid><title>No sizes</title>
    <enclosure url="https://example.com/3.mp3" type="audio/mpeg"/></item>
  <item><guid>2</guid><title>Audio and a cover</title><itunes:duration>1:02:03</itunes:duration>
    <enclosure url="https://example.com/2.mp3" type="audio/mpeg" length="1000"/>
    <enclosure url="https://example.com/2.jpg" type="image/jpeg" length="50"/></item>
  <item><guid>1</guid><title>Text only</title></item>
</channel></rss>"#;
        let feed = parse_feed(rss, "https://example.com/feed.xml").unwrap();
        let preview = ImportPreview::of(feed, None);
        let summary: Vec<_> = preview
            .entries
            .iter()
            .map(|entry| {
                (
                    entry.title.as_deref().unwrap(),
                    entry.media_files,
                    entry.declared_media_bytes,
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                ("No sizes", 1, None),
                ("Audio and a cover", 1, Some(1000)),
                ("Text only", 0, Some(0)),
            ]
        );
        assert_eq!(preview.entries[1].duration_text.as_deref(), Some("1:02:03"));
    }
}
