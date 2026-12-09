//! RSS imports: see [`RssImports`].

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{StreamExt, stream::FuturesUnordered};
use hyperrss::Peer;
use hyperrss_import::{
    ImportError, ImportOptions, ImportProgress, RssImporter, SourcePreview, preview_source,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{Notify, mpsc};
use tracing::{info, warn};

use crate::{Aggregator, AggregatorError};

/// How long after each check of an imported source feed it is checked again for new entries.
pub const POLL_INTERVAL: Duration = Duration::from_secs(10 * 60);
/// File in the aggregator's storage directory listing the imports, as a JSON array of
/// [`ImportSettings`] with their feed ids.
pub const IMPORTS_FILE: &str = "rss_imports.json";
/// Directory in the aggregator's storage directory that imports download enclosures to before
/// storing them, on the same disk as the feeds. It holds only anonymous files, which the OS
/// deletes once closed, so it is empty whenever nothing is downloading.
pub const DOWNLOADS_DIR: &str = "downloads";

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
    /// [`ImportSettings::max_initial_items`] is zero, which would never import anything.
    #[error("import at least one entry, or no limit to import every entry")]
    NoEntriesToImport,
    /// [`RssImports::import_older`] was asked for no entries.
    #[error("import at least one older entry")]
    NoOlderEntriesToImport,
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
    /// How many of the source's newest entries the first import takes: how much of its history
    /// the feed gets. Older entries are left out until [`RssImports::import_older`] asks for them;
    /// later polls import every new entry (see `hyperrss-import`). `None` imports every entry.
    pub max_initial_items: Option<usize>,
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
    /// Checking the source and appending its new entries, media included. A first import of a
    /// podcast takes minutes.
    Importing {
        /// How far it has got; `None` until the source is fetched.
        progress: Option<ImportProgress>,
    },
    /// The last check finished.
    Imported {
        /// How many new entries it appended.
        appended: usize,
        /// How many older entries it imported, as [`RssImports::import_older`] asked.
        older_imported: usize,
        /// How many files it left out of those entries, as they could not be downloaded for good
        /// (see `hyperrss-import`).
        enclosures_left_out: usize,
        /// When it finished, as an RFC 3339 timestamp.
        finished_at: String,
    },
    /// The last check failed, or the import could not start. Entries appended before the failure
    /// stay; the next check retries.
    Failed {
        /// Why.
        error: String,
        /// When, as an RFC 3339 timestamp.
        failed_at: String,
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
    /// When it next checks the source, as an RFC 3339 timestamp; `None` while it checks.
    pub next_check_at: Option<String>,
    /// How many entries older than the oldest imported one the source had at the last check,
    /// which [`RssImports::import_older`] can import; `None` until a check finishes.
    pub older_entries_not_imported: Option<usize>,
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

/// One import: its status, and what wakes its [`run_import`] to check the source at once.
#[derive(Debug)]
struct Import {
    status: ImportStatus,
    /// How many older entries [`RssImports::import_older`] asked for, which the next check
    /// imports after the new ones. 0 when none are asked for.
    older_entries_requested: usize,
    /// Notified when its settings change or a check is asked for. A [`Notify`] keeps one wake
    /// for a run that is not waiting, so none is lost while a check is under way.
    wake: Arc<Notify>,
}

impl Import {
    fn new(feed_id: String, settings: ImportSettings) -> Self {
        Self {
            status: ImportStatus {
                feed_id,
                settings,
                state: ImportState::Importing { progress: None },
                next_check_at: None,
                older_entries_not_imported: None,
            },
            older_entries_requested: 0,
            wake: Arc::new(Notify::new()),
        }
    }
}

#[derive(Debug)]
struct Shared {
    aggregator: Arc<Aggregator>,
    imports_file: PathBuf,
    /// [`DOWNLOADS_DIR`], made by [`RssImports::open`].
    downloads_dir: PathBuf,
    /// Every import, in the order they were added. The source of truth for [`IMPORTS_FILE`].
    imports: Mutex<Vec<Import>>,
    /// To [`RssImportsDriver::run`], the feed id of each new import. Held here, so the driver
    /// never sees the channel close.
    start_import: mpsc::UnboundedSender<String>,
}

/// An aggregator's RSS imports, into feeds of its own. Given a source feed's URL, it creates a
/// feed ([`Aggregator::create_feed`]), follows it, and mirrors the source into it with
/// `hyperrss-import`, checking the source again [`POLL_INTERVAL`] after each check ends, or at
/// once on [`RssImports::check_now`]. The feed is announced and served like any other followed
/// feed.
///
/// This starts, changes, lists and previews imports; [`RssImportsDriver::run`] runs them, and must
/// be polled for anything to be imported, so nothing is spawned.
///
/// Each import writes a feed named in the store by a random id, not by its URL, so the URL can
/// change (a rotated subscriber token, a moved host) and the feed, its id and its followers stay.
/// Unfollowing an imported feed stops its import at its next check, and forgets it.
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
    /// be read, and [`RssImportError::Storage`] if [`DOWNLOADS_DIR`] cannot be made.
    pub fn open(aggregator: Arc<Aggregator>) -> Result<(Self, RssImportsDriver), RssImportError> {
        let imports_file = aggregator.storage_dir.join(IMPORTS_FILE);
        let saved = read_saved_imports(&imports_file)?;
        let downloads_dir = aggregator.storage_dir.join(DOWNLOADS_DIR);
        std::fs::create_dir_all(&downloads_dir).map_err(|source| RssImportError::Storage {
            path: downloads_dir.clone(),
            source,
        })?;
        let feed_ids = saved.iter().map(|saved| saved.feed_id.clone()).collect();
        let imports = saved
            .into_iter()
            .map(|saved| Import::new(saved.feed_id, saved.settings))
            .collect();
        let (start_import, new_imports) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            aggregator,
            imports_file,
            downloads_dir,
            imports: Mutex::new(imports),
            start_import,
        });
        let driver = RssImportsDriver {
            shared: shared.clone(),
            saved: feed_ids,
            new_imports,
        };
        Ok((Self { shared }, driver))
    }

    /// Every import of a followed feed, and how it is going, in the order they were started.
    pub fn statuses(&self) -> Vec<ImportStatus> {
        let followed = self.shared.aggregator.followed_feed_ids();
        lock(&self.shared.imports)
            .iter()
            .filter(|import| followed.contains(&import.status.feed_id))
            .map(|import| import.status.clone())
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
            imports.push(Import::new(feed_id.clone(), settings.clone()));
            if let Err(error) = write_saved_imports(&shared.imports_file, &imports) {
                imports.pop();
                return Err(error);
            }
        }
        info!(%feed_id, max_initial_items = ?settings.max_initial_items, "starting an RSS import");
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
    /// a feed first. The import reopens with the new settings and checks the source at once.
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
        let current = shared.followed_settings_of(feed_id)?;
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
            let import = find_import(&mut imports, feed_id)?;
            let previous = std::mem::replace(&mut import.status.settings, settings);
            let updated = import.status.clone();
            if let Err(error) = write_saved_imports(&shared.imports_file, &imports) {
                find_import(&mut imports, feed_id)?.status.settings = previous;
                return Err(error);
            }
            find_import(&mut imports, feed_id)?.wake.notify_one();
            updated
        };
        info!(%feed_id, max_initial_items = ?updated.settings.max_initial_items, "changed an RSS import's settings");
        Ok(updated)
    }

    /// Check the source of the import writing `feed_id` for new entries now, rather than at its
    /// next scheduled check. Does nothing if it is checking already.
    ///
    /// # Errors
    /// [`RssImportError::NotImported`] if no followed feed has that id's import.
    pub fn check_now(&self, feed_id: &str) -> Result<ImportStatus, RssImportError> {
        self.shared.followed_settings_of(feed_id)?;
        let mut imports = lock(&self.shared.imports);
        let import = find_import(&mut imports, feed_id)?;
        info!(%feed_id, "checking an RSS import's source now, as asked");
        wake_for_check(import);
        Ok(import.status.clone())
    }

    /// Import up to `max_entries` of the source's entries older than the oldest one imported, the
    /// newest of them first, at once: the check this starts imports them after any new entries.
    /// Replaces a request not yet acted on. See `hyperrss-import`'s `RssImporter::import_older`.
    ///
    /// # Errors
    /// [`RssImportError::NotImported`] if no followed feed has that id's import, and
    /// [`RssImportError::NoOlderEntriesToImport`] for `max_entries` of 0.
    pub fn import_older(
        &self,
        feed_id: &str,
        max_entries: usize,
    ) -> Result<ImportStatus, RssImportError> {
        if max_entries == 0 {
            return Err(RssImportError::NoOlderEntriesToImport);
        }
        self.shared.followed_settings_of(feed_id)?;
        let mut imports = lock(&self.shared.imports);
        let import = find_import(&mut imports, feed_id)?;
        info!(%feed_id, max_entries, "importing older entries, as asked");
        import.older_entries_requested = max_entries;
        wake_for_check(import);
        Ok(import.status.clone())
    }
}

/// Wake `import`'s run to check its source now. A run checking already checks again when done,
/// as the [`Notify`] keeps the wake.
fn wake_for_check(import: &mut Import) {
    import.wake.notify_one();
    if !matches!(import.status.state, ImportState::Importing { .. }) {
        // Shown at once, so a client sees the check it asked for begin.
        import.status.state = ImportState::Importing { progress: None };
        import.status.next_check_at = None;
    }
}

impl RssImportsDriver {
    /// Run every import, the remembered ones and those started from then on, each checking its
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

/// The import writing `feed_id` in `imports`.
fn find_import<'imports>(
    imports: &'imports mut [Import],
    feed_id: &str,
) -> Result<&'imports mut Import, RssImportError> {
    imports
        .iter_mut()
        .find(|import| import.status.feed_id == feed_id)
        .ok_or_else(|| RssImportError::NotImported {
            feed_id: feed_id.to_string(),
        })
}

impl Shared {
    /// Change the status of the import writing `feed_id`, if it is still there.
    fn update_status(&self, feed_id: &str, change: impl FnOnce(&mut ImportStatus)) {
        if let Ok(import) = find_import(&mut lock(&self.imports), feed_id) {
            change(&mut import.status);
        }
    }

    fn set_state(&self, feed_id: &str, state: ImportState) {
        self.update_status(feed_id, |status| status.state = state);
    }

    /// The settings of the import writing `feed_id`, as they are now, if its feed is followed.
    fn followed_settings_of(&self, feed_id: &str) -> Result<ImportSettings, RssImportError> {
        if !self
            .aggregator
            .followed_feed_ids()
            .iter()
            .any(|id| id == feed_id)
        {
            return Err(RssImportError::NotImported {
                feed_id: feed_id.to_string(),
            });
        }
        Ok(find_import(&mut lock(&self.imports), feed_id)?
            .status
            .settings
            .clone())
    }

    /// The followed feed whose import has this source URL, if any.
    fn followed_import_of(&self, source_url: &str) -> Option<String> {
        let followed = self.aggregator.followed_feed_ids();
        lock(&self.imports)
            .iter()
            .map(|import| &import.status)
            .find(|status| {
                status.settings.source_url == source_url && followed.contains(&status.feed_id)
            })
            .map(|status| status.feed_id.clone())
    }

    fn forget(&self, feed_id: &str) {
        let mut imports = lock(&self.imports);
        imports.retain(|import| import.status.feed_id != feed_id);
        if let Err(error) = write_saved_imports(&self.imports_file, &imports) {
            warn!(%feed_id, %error, "could not forget the import");
        }
    }
}

/// When an import checks its source: [`POLL_INTERVAL`] after its last check ended, or at once
/// when woken.
struct CheckSchedule<'run> {
    shared: &'run Shared,
    feed_id: &'run str,
    wake: Arc<Notify>,
    next_check: tokio::time::Instant,
}

impl CheckSchedule<'_> {
    /// Wait for the next check, recording when it is due in the import's status. Returns `false`,
    /// having forgotten the import, if its feed was unfollowed meanwhile.
    async fn wait(&mut self) -> bool {
        let due_in = self
            .next_check
            .saturating_duration_since(tokio::time::Instant::now());
        let next_check_at = chrono::Utc::now()
            + chrono::Duration::from_std(due_in).expect("a poll interval fits in chrono's range");
        self.shared.update_status(self.feed_id, |status| {
            status.next_check_at = Some(next_check_at.to_rfc3339());
        });
        tokio::select! {
            () = tokio::time::sleep_until(self.next_check) => {}
            () = self.wake.notified() => {}
        }
        self.shared
            .update_status(self.feed_id, |status| status.next_check_at = None);
        if !self
            .shared
            .aggregator
            .followed_feed_ids()
            .iter()
            .any(|id| id == self.feed_id)
        {
            info!(feed_id = %self.feed_id, "the feed was unfollowed, so its import stops");
            self.shared.forget(self.feed_id);
            return false;
        }
        true
    }

    /// Schedule the next check [`POLL_INTERVAL`] from now.
    fn check_ended(&mut self) {
        self.next_check = tokio::time::Instant::now() + POLL_INTERVAL;
    }
}

/// Import the source of the import writing `feed_id` into that feed, checking it at once and then
/// on its [`CheckSchedule`], until the feed is unfollowed. When the import's settings change, it
/// reopens with them.
async fn run_import(shared: Arc<Shared>, feed_id: String) {
    let Ok(wake) =
        find_import(&mut lock(&shared.imports), &feed_id).map(|import| import.wake.clone())
    else {
        return;
    };
    let mut schedule = CheckSchedule {
        shared: &shared,
        feed_id: &feed_id,
        wake,
        next_check: tokio::time::Instant::now(),
    };
    let fail = |error: String| {
        warn!(%feed_id, %error, "import failed, retrying at the next check");
        shared.set_state(
            &feed_id,
            ImportState::Failed {
                error,
                failed_at: chrono::Utc::now().to_rfc3339(),
            },
        );
    };
    let peer = loop {
        if !schedule.wait().await {
            return;
        }
        match shared.aggregator.feed(&feed_id).await {
            Ok(peer) => break peer,
            Err(error) => fail(error_with_sources(&error)),
        }
        schedule.check_ended();
    };
    // The importer, and the settings it was opened with.
    let mut importer: Option<(ImportSettings, RssImporter<'_>)> = None;
    loop {
        match check_source(&shared, &feed_id, &peer, &mut importer).await {
            Ok(checked) => {
                info!(
                    %feed_id,
                    appended = checked.appended,
                    older_imported = checked.older_imported,
                    enclosures_left_out = checked.enclosures_left_out,
                    older_left = checked.older_entries_not_imported,
                    "imported"
                );
                shared.update_status(&feed_id, |status| {
                    status.state = ImportState::Imported {
                        appended: checked.appended,
                        older_imported: checked.older_imported,
                        enclosures_left_out: checked.enclosures_left_out,
                        finished_at: chrono::Utc::now().to_rfc3339(),
                    };
                    status.older_entries_not_imported = Some(checked.older_entries_not_imported);
                });
            }
            Err(error) => fail(error),
        }
        schedule.check_ended();
        if !schedule.wait().await {
            return;
        }
    }
}

/// What one [`check_source`] did.
struct Checked {
    appended: usize,
    older_imported: usize,
    enclosures_left_out: usize,
    older_entries_not_imported: usize,
}

/// One check of the source of the import writing `feed_id`, reopening `importer` first if the
/// import's settings changed: its new entries, then any older ones [`RssImports::import_older`]
/// asked for. Returns what it did, or why it failed.
async fn check_source<'peer>(
    shared: &Arc<Shared>,
    feed_id: &str,
    peer: &'peer Peer,
    importer: &mut Option<(ImportSettings, RssImporter<'peer>)>,
) -> Result<Checked, String> {
    let settings = shared
        .followed_settings_of(feed_id)
        .map_err(|error| error.to_string())?;
    shared.set_state(feed_id, ImportState::Importing { progress: None });
    if importer
        .as_ref()
        .is_none_or(|(opened_with, _)| *opened_with != settings)
    {
        if importer.is_some() {
            info!(%feed_id, "the import's settings changed, so it reopens");
        }
        *importer = None;
        let options = ImportOptions {
            max_initial_items: settings.max_initial_items,
            download_dir: shared.downloads_dir.clone(),
            ..ImportOptions::default()
        };
        let mut opened = RssImporter::open(peer, settings.source_url.clone(), options)
            .await
            .map_err(|error| error_with_sources(&error))?;
        let reporting_shared = shared.clone();
        let reporting_feed_id = feed_id.to_string();
        opened.report_progress_to(move |progress| {
            reporting_shared.set_state(
                &reporting_feed_id,
                ImportState::Importing {
                    progress: Some(progress.clone()),
                },
            );
        });
        *importer = Some((settings, opened));
    }
    let (_, importer) = importer.as_mut().expect("opened above when it was missing");
    let report = importer
        .import_once()
        .await
        .map_err(|error| error_with_sources(&error))?;
    let mut checked = Checked {
        appended: report.appended.len(),
        older_imported: 0,
        enclosures_left_out: report.enclosures_left_out,
        older_entries_not_imported: report.older_entries_not_imported,
    };
    // Taken now, so a request made while these import waits for the next check.
    let older_entries_requested = find_import(&mut lock(&shared.imports), feed_id)
        .map(|import| std::mem::take(&mut import.older_entries_requested))
        .unwrap_or(0);
    if older_entries_requested > 0 {
        let report = importer
            .import_older(older_entries_requested)
            .await
            .map_err(|error| error_with_sources(&error))?;
        checked.older_imported = report.prepended.len();
        checked.enclosures_left_out += report.enclosures_left_out;
        checked.older_entries_not_imported = report.older_entries_not_imported;
    }
    Ok(checked)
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
    if settings.max_initial_items == Some(0) {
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
fn write_saved_imports(path: &Path, imports: &[Import]) -> Result<(), RssImportError> {
    let saved: Vec<SavedImport> = imports
        .iter()
        .map(|import| SavedImport {
            feed_id: import.status.feed_id.clone(),
            settings: import.status.settings.clone(),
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
        // Most of this workspace's errors end their message with their source's already.
        let cause_message = cause.to_string();
        if !message.ends_with(&cause_message) {
            message.push_str(": ");
            message.push_str(&cause_message);
        }
        source = cause.source();
    }
    message
}

/// Take a lock, ignoring poisoning: the data stays usable after a panic elsewhere.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Error)]
    #[error("could not download it: {0}")]
    struct Outer(#[source] Middle);

    #[derive(Debug, Error)]
    #[error("error sending request")]
    struct Middle(#[source] std::io::Error);

    /// A cause already ending the message is not repeated; one hidden by its parent is added.
    #[test]
    fn error_with_sources_names_each_cause_once() {
        let error = Outer(Middle(std::io::Error::other("connection refused")));
        assert_eq!(
            error_with_sources(&error),
            "could not download it: error sending request: connection refused"
        );
    }
}
