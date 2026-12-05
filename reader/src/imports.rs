//! Importing RSS feeds in the app: the user gives a feed's URL, and the app mirrors it
//! (`hyperrss-import`) into a feed of its own, which its aggregator follows, announces and serves
//! like any other ([`Aggregator::create_feed`]). The source is polled again every
//! [`POLL_INTERVAL`] for as long as the app runs.
//!
//! - `GET /reader/imports`: every import of a followed feed and how it is going, as a list of
//!   [`ImportStatus`].
//! - `POST /reader/imports` with `{"source_url": "https://…", "max_new_items": 5}`: checks that the
//!   URL is a feed, creates the feed it is imported into, and starts importing. `max_new_items` is
//!   how many of the newest entries each poll imports at most, so on the first poll it is how much
//!   of the source's history the feed gets (older entries are skipped for good, see
//!   `hyperrss-import`); `null` imports every entry. Answers `201 Created` with
//!   `{"feed_id": …, "newly_imported": true}`, or `200 OK` with `"newly_imported": false` if that
//!   URL is already imported. Errors are plain text.
//!
//! Importing one URL always writes the same feed: its name in the store is derived from the URL.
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
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use futures::{StreamExt, stream::FuturesUnordered};
use hyperrss_aggregator::Aggregator;
use hyperrss_import::{ImportOptions, RssImporter};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::{ReaderError, fetch_feed, server::error_with_sources};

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

/// One import as remembered in [`IMPORTS_FILE`].
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// To [`RssImportsDriver::run`]. Held here, so the driver never sees the channel close.
    start_import: mpsc::UnboundedSender<SavedImport>,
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
    saved: Vec<SavedImport>,
    new_imports: mpsc::UnboundedReceiver<SavedImport>,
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
        });
        let driver = RssImportsDriver {
            shared: shared.clone(),
            saved,
            new_imports,
        };
        Ok((Self { shared }, driver))
    }

    /// `GET` and `POST /reader/imports`.
    pub(crate) fn routes(self) -> Router {
        Router::new()
            .route("/reader/imports", get(list_imports).post(start_import))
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
            .map(|import| run_import(shared.clone(), import))
            .collect();
        loop {
            tokio::select! {
                Some(import) = new_imports.recv() => running.push(run_import(shared.clone(), import)),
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

    fn forget(&self, feed_id: &str) {
        let mut imports = lock(&self.imports);
        imports.retain(|import| import.feed_id != feed_id);
        if let Err(error) = write_saved_imports(&self.imports_file, &imports) {
            warn!(%feed_id, %error, "could not forget the import");
        }
    }
}

/// Import `import`'s source into its feed every [`POLL_INTERVAL`], until the feed is unfollowed.
async fn run_import(shared: Arc<Shared>, import: SavedImport) {
    let SavedImport {
        feed_id,
        source_url,
        max_new_items,
    } = import;
    let fail = |error: String| {
        warn!(%feed_id, %error, "could not start importing");
        shared.set_state(&feed_id, ImportState::Failed { error });
    };
    let peer = match shared.aggregator.feed(&feed_id).await {
        Ok(peer) => peer,
        Err(error) => return fail(error_with_sources(&error)),
    };
    let options = ImportOptions {
        max_new_items,
        ..ImportOptions::default()
    };
    let mut importer = match RssImporter::open(&peer, source_url, options).await {
        Ok(importer) => importer,
        Err(error) => return fail(error_with_sources(&error)),
    };
    let mut polls = tokio::time::interval(POLL_INTERVAL);
    polls.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        polls.tick().await;
        if !shared.aggregator.followed_feed_ids().contains(&feed_id) {
            info!(%feed_id, "the feed was unfollowed, so its import stops");
            shared.forget(&feed_id);
            return;
        }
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

async fn start_import(
    State(imports): State<RssImports>,
    Json(new_import): Json<NewImport>,
) -> Response {
    let shared = &imports.shared;
    let source_url = new_import.source_url.trim();
    if new_import.max_new_items == Some(0) {
        return (
            StatusCode::BAD_REQUEST,
            "import at least one entry, or no limit to import every entry",
        )
            .into_response();
    }
    if !reqwest::Url::parse(source_url).is_ok_and(|url| matches!(url.scheme(), "http" | "https")) {
        return (
            StatusCode::BAD_REQUEST,
            format!("{source_url:?} is not an http or https URL"),
        )
            .into_response();
    }
    // Before anything is created, so a mistyped URL leaves nothing behind.
    if let Err(error) = fetch_feed(&shared.http_client, source_url).await {
        let status = match error {
            ReaderError::HttpClient(_) => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::BAD_GATEWAY,
        };
        return (status, error_with_sources(&error)).into_response();
    }
    let (feed_id, _) = match shared
        .aggregator
        .create_feed(&format!("rss-import {source_url}"))
        .await
    {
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
        source_url: source_url.to_string(),
        max_new_items: new_import.max_new_items,
        state: ImportState::Importing,
    };
    {
        let mut statuses = lock(&shared.imports);
        if statuses.iter().any(|status| status.feed_id == feed_id) {
            let body = ImportStarted {
                feed_id,
                newly_imported: false,
            };
            return (StatusCode::OK, Json(body)).into_response();
        }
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
        .send(import.saved())
        .expect("the driver's receiver lives as long as the sender it shares");
    let body = ImportStarted {
        feed_id,
        newly_imported: true,
    };
    (StatusCode::CREATED, Json(body)).into_response()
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
