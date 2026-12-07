//! RSS imports: see [`RssImports`].

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{StreamExt, stream::FuturesUnordered};
use hyperrss_import::{ImportError, ImportOptions, RssImporter, SourcePreview, preview_source};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};

use crate::{Aggregator, AggregatorError};

/// How often each imported source feed is fetched again for new entries.
pub const POLL_INTERVAL: Duration = Duration::from_secs(10 * 60);
/// File in the aggregator's storage directory listing the imports, as a JSON array of
/// [`ImportSettings`] with their feed ids.
pub const IMPORTS_FILE: &str = "rss_imports.json";

/// Errors from [`RssImports`].
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum RssImportError {
    /// The source URL is not an http or https URL.
    #[error("{source_url:?} is not an http or https URL")]
    NotAnHttpUrl {
        /// The URL given.
        source_url: String,
    },
    /// [`ImportSettings::max_new_items`] is zero, which would never import anything.
    #[error("import at least one entry, or no limit to import every entry")]
    NoEntriesToImport,
    /// The source could not be fetched, or is not a feed.
    #[error("{}", error_with_sources(error))]
    Source {
        /// The source feed's URL.
        source_url: String,
        /// Why.
        error: ImportError,
    },
    /// No followed feed with this id is imported.
    #[error("no followed feed {feed_id} is imported")]
    NotImported {
        /// The feed id given.
        feed_id: String,
    },
    /// Another followed feed already imports this source URL.
    #[error("feed {feed_id} already imports {source_url}")]
    AlreadyImported {
        /// The feed that imports it.
        feed_id: String,
        /// The source URL.
        source_url: String,
    },
    /// Creating the feed to import into failed.
    #[error("could not create the feed: {0}")]
    CreateFeed(#[source] AggregatorError),
    /// Reading or writing [`IMPORTS_FILE`] failed.
    #[error("could not read or write {path}: {source}")]
    Storage {
        /// The file.
        path: PathBuf,
        /// Why it failed.
        #[source]
        source: std::io::Error,
    },
    /// [`IMPORTS_FILE`] is not a list of imports.
    #[error("{path} is not a list of RSS imports: {source}")]
    ImportsFile {
        /// The file.
        path: PathBuf,
        /// Why it could not be read.
        #[source]
        source: serde_json::Error,
    },
}

/// What an import imports: its source, and how much of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportSettings {
    /// The URL of the source feed.
    pub source_url: String,
    /// How many of the newest new entries each poll imports at most, so on the first poll how
    /// much of the source's history the feed gets (older entries are skipped for good, see
    /// `hyperrss-import`); `None` imports every entry.
    pub max_new_items: Option<usize>,
}

/// One import as remembered in [`IMPORTS_FILE`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SavedImport {
    feed_id: String,
    #[serde(flatten)]
    settings: ImportSettings,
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

/// An import, as [`RssImports::statuses`] lists it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ImportStatus {
    /// The id of the feed it is imported into.
    pub feed_id: String,
    #[serde(flatten)]
    pub settings: ImportSettings,
    /// How it is going.
    #[serde(flatten)]
    pub state: ImportState,
}

/// What [`RssImports::start`] did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ImportStarted {
    /// The id of the feed the source is imported into.
    pub feed_id: String,
    /// Whether it was newly imported; `false` if a followed feed already imported that URL.
    pub newly_imported: bool,
}

/// What importing a source feed would bring in, as [`RssImports::preview`] describes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ImportPreview {
    #[serde(flatten)]
    pub source: SourcePreview,
    /// The followed feed that already imports this URL, if one does.
    pub already_imported_into: Option<String>,
}

#[derive(Debug)]
struct Shared {
    aggregator: Arc<Aggregator>,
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

/// An aggregator's RSS imports, into feeds of its own. Given a source feed's URL, it creates a
/// feed ([`Aggregator::create_feed`]), follows it, and mirrors the source into it with
/// `hyperrss-import`, polling the source again every [`POLL_INTERVAL`]. The feed is announced and
/// served like any other followed feed.
///
/// This starts, changes, lists and previews imports; [`RssImportsDriver::run`] runs them, and must
/// be polled for anything to be imported, so nothing is spawned.
///
/// Each import writes a feed named in the store by a random id, not by its URL, so the URL can
/// change (a rotated subscriber token, a moved host) and the feed, its id and its followers stay.
/// Unfollowing an imported feed stops its import at its next poll, and forgets it.
///
/// The imports are remembered in [`IMPORTS_FILE`] in the aggregator's storage directory. It holds
/// the source URLs, which can be private (a paid podcast's URL often carries a subscriber's
/// token), so it stays on this machine: the feeds themselves never record them.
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
    /// The imports remembered in `aggregator`'s storage directory, and the driver that runs them,
    /// which must be polled for anything to be imported.
    ///
    /// # Errors
    /// [`RssImportError::Storage`] or [`RssImportError::ImportsFile`] if [`IMPORTS_FILE`] cannot
    /// be read.
    pub fn open(aggregator: Arc<Aggregator>) -> Result<(Self, RssImportsDriver), RssImportError> {
        let imports_file = aggregator.storage_dir.join(IMPORTS_FILE);
        let saved = read_saved_imports(&imports_file)?;
        let imports = saved
            .iter()
            .map(|saved| ImportStatus {
                feed_id: saved.feed_id.clone(),
                settings: saved.settings.clone(),
                state: ImportState::Importing,
            })
            .collect();
        let (start_import, new_imports) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            aggregator,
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

    /// Every import of a followed feed, and how it is going, in the order they were started.
    pub fn statuses(&self) -> Vec<ImportStatus> {
        let followed = self.shared.aggregator.followed_feed_ids();
        lock(&self.shared.imports)
            .iter()
            .filter(|import| followed.contains(&import.feed_id))
            .cloned()
            .collect()
    }

    /// Fetch the source at `source_url` and describe what importing it would bring in. Creates
    /// nothing.
    ///
    /// # Errors
    /// [`RssImportError::NotAnHttpUrl`], and [`RssImportError::Source`] if it cannot be fetched or
    /// is not a feed.
    pub async fn preview(&self, source_url: &str) -> Result<ImportPreview, RssImportError> {
        let source_url = checked_source_url(source_url)?;
        let source = fetch_source(&source_url).await?;
        Ok(ImportPreview {
            already_imported_into: self.shared.followed_import_of(&source_url),
            source,
        })
    }

    /// Check that the source is a feed, create the feed it is imported into, and start importing.
    /// If a followed feed already imports that URL, does nothing and says which.
    ///
    /// # Errors
    /// [`RssImportError::NotAnHttpUrl`], [`RssImportError::NoEntriesToImport`] and
    /// [`RssImportError::Source`] before anything is created; [`RssImportError::CreateFeed`] and
    /// [`RssImportError::Storage`] after.
    pub async fn start(&self, settings: ImportSettings) -> Result<ImportStarted, RssImportError> {
        let shared = &self.shared;
        let settings = checked_settings(settings)?;
        if let Some(feed_id) = shared.followed_import_of(&settings.source_url) {
            return Ok(ImportStarted {
                feed_id,
                newly_imported: false,
            });
        }
        // So a mistyped URL leaves nothing behind.
        fetch_source(&settings.source_url).await?;
        // Named by a random id rather than the URL, so the URL can change and the feed stays.
        let feed_name = format!("rss-import {}", uuid::Uuid::new_v4());
        let (feed_id, _) = shared
            .aggregator
            .create_feed(&feed_name)
            .await
            .map_err(RssImportError::CreateFeed)?;
        {
            let mut imports = lock(&shared.imports);
            imports.push(ImportStatus {
                feed_id: feed_id.clone(),
                settings: settings.clone(),
                state: ImportState::Importing,
            });
            if let Err(error) = write_saved_imports(&shared.imports_file, &imports) {
                imports.pop();
                return Err(error);
            }
        }
        info!(%feed_id, max_new_items = ?settings.max_new_items, "starting an RSS import");
        shared
            .start_import
            .send(feed_id.clone())
            .expect("the driver's receiver lives as long as the sender it shares");
        Ok(ImportStarted {
            feed_id,
            newly_imported: true,
        })
    }

    /// Change the source URL or limit of the import writing `feed_id`. A new URL is checked to be
    /// a feed first. The import reopens with the new settings and polls at once.
    ///
    /// # Errors
    /// [`RssImportError::NotImported`] if no followed feed has that id's import, and
    /// [`RssImportError::AlreadyImported`] if another import already has the URL; otherwise as
    /// [`RssImports::start`]. Nothing changes on an error.
    pub async fn update(
        &self,
        feed_id: &str,
        settings: ImportSettings,
    ) -> Result<ImportStatus, RssImportError> {
        let shared = &self.shared;
        let settings = checked_settings(settings)?;
        let not_imported = || RssImportError::NotImported {
            feed_id: feed_id.to_string(),
        };
        if !shared
            .aggregator
            .followed_feed_ids()
            .iter()
            .any(|id| id == feed_id)
        {
            return Err(not_imported());
        }
        let current = shared.settings_of(feed_id).ok_or_else(not_imported)?;
        if let Some(other_feed_id) = shared.followed_import_of(&settings.source_url)
            && other_feed_id != feed_id
        {
            return Err(RssImportError::AlreadyImported {
                feed_id: other_feed_id,
                source_url: settings.source_url,
            });
        }
        if settings.source_url != current.source_url {
            fetch_source(&settings.source_url).await?;
        }
        let updated = {
            let mut imports = lock(&shared.imports);
            let import = imports
                .iter_mut()
                .find(|import| import.feed_id == feed_id)
                .ok_or_else(not_imported)?;
            let previous = std::mem::replace(&mut import.settings, settings);
            let updated = import.clone();
            if let Err(error) = write_saved_imports(&shared.imports_file, &imports) {
                if let Some(import) = imports.iter_mut().find(|import| import.feed_id == feed_id) {
                    import.settings = previous;
                }
                return Err(error);
            }
            updated
        };
        info!(%feed_id, max_new_items = ?updated.settings.max_new_items, "changed an RSS import's settings");
        shared.settings_changed.send_replace(());
        Ok(updated)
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

    /// The settings of the import writing `feed_id`, as they are now.
    fn settings_of(&self, feed_id: &str) -> Option<ImportSettings> {
        lock(&self.imports)
            .iter()
            .find(|import| import.feed_id == feed_id)
            .map(|import| import.settings.clone())
    }

    /// The followed feed whose import has this source URL, if any.
    fn followed_import_of(&self, source_url: &str) -> Option<String> {
        let followed = self.aggregator.followed_feed_ids();
        lock(&self.imports)
            .iter()
            .find(|import| {
                import.settings.source_url == source_url && followed.contains(&import.feed_id)
            })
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
    let mut importer: Option<(ImportSettings, RssImporter<'_>)> = None;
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
        let Some(settings) = shared.settings_of(&feed_id) else {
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
                    finished_at: chrono::Utc::now().to_rfc3339(),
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

/// The source feed at `source_url`, previewed: also the check that it is a feed.
async fn fetch_source(source_url: &str) -> Result<SourcePreview, RssImportError> {
    preview_source(source_url, &ImportOptions::default())
        .await
        .map_err(|error| RssImportError::Source {
            source_url: source_url.to_string(),
            error,
        })
}

/// `settings` with its source URL trimmed, if they would import something from an http or https
/// URL.
fn checked_settings(settings: ImportSettings) -> Result<ImportSettings, RssImportError> {
    if settings.max_new_items == Some(0) {
        return Err(RssImportError::NoEntriesToImport);
    }
    Ok(ImportSettings {
        source_url: checked_source_url(&settings.source_url)?,
        ..settings
    })
}

/// `source_url` trimmed, if it is an http or https URL.
fn checked_source_url(source_url: &str) -> Result<String, RssImportError> {
    let source_url = source_url.trim();
    if !url::Url::parse(source_url).is_ok_and(|url| matches!(url.scheme(), "http" | "https")) {
        return Err(RssImportError::NotAnHttpUrl {
            source_url: source_url.to_string(),
        });
    }
    Ok(source_url.to_string())
}

fn read_saved_imports(path: &Path) -> Result<Vec<SavedImport>, RssImportError> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(RssImportError::Storage {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    serde_json::from_slice(&bytes).map_err(|source| RssImportError::ImportsFile {
        path: path.to_path_buf(),
        source,
    })
}

/// Write the imports to a temporary file and rename it over the old one, so a crash leaves either
/// the old list or the new one.
fn write_saved_imports(path: &Path, imports: &[ImportStatus]) -> Result<(), RssImportError> {
    let saved: Vec<SavedImport> = imports
        .iter()
        .map(|import| SavedImport {
            feed_id: import.feed_id.clone(),
            settings: import.settings.clone(),
        })
        .collect();
    let json = serde_json::to_vec_pretty(&saved).expect("a list of imports always serializes");
    let temporary = path.with_extension("json.tmp");
    std::fs::write(&temporary, json)
        .and_then(|()| std::fs::rename(&temporary, path))
        .map_err(|source| RssImportError::Storage {
            path: path.to_path_buf(),
            source,
        })
}

/// `error`'s message followed by those of its sources, for a status a person reads.
fn error_with_sources(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

/// Take a lock, ignoring poisoning: the data stays usable after a panic elsewhere.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}
