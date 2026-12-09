//! Follow hyperrss feeds: the library an application that subscribes to many feeds is built on.
//!
//! An [`Aggregator`] follows any number of feeds over one [`Corestore`] and one swarm. An
//! application [`follow`](Aggregator::follow)s and [`unfollow`](Aggregator::unfollow)s feeds, lists
//! them with [`feed_statuses`](Aggregator::feed_statuses), fetches their newest items with
//! [`refresh_all`](Aggregator::refresh_all), and reads each one through its [`Peer`]
//! ([`Aggregator::feed`]). [`rss_document`] renders a `hyperrss/rss-feed` feed as RSS 2.0 for
//! existing podcast and feed apps.
//!
//! [`RssImports`] mirrors RSS feeds into feeds of the aggregator's own, which it follows,
//! announces and serves like any other.
//!
//! This crate does no networking of its own beyond the swarm, and no HTTP. Serving feeds over HTTP
//! (RSS documents, files with Range support, a JSON API) is `hyperrss-aggregator-http`'s job,
//! which is also the standalone `hyperrss-aggregator` binary. An application may use that, or
//! serve feeds its own way.
//!
//! # What happens when
//!
//! Nothing happens on [`Aggregator::open`] beyond announcing the followed feeds on the DHT. A feed
//! is opened on first use ([`Aggregator::feed`], [`Aggregator::feed_statuses`] or
//! [`Aggregator::refresh_all`]), and once open it seeds the blocks this aggregator holds. It never
//! downloads blocks of its own accord: only what is read (a document rendered, a file read, a
//! refresh's newest items) is fetched.
//!
//! This is the Rust counterpart of JS hyper-rss's aggregator.

mod imports;
mod rss;
mod status;

use std::{
    collections::HashMap,
    fs::{File, TryLockError},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use corestore::Corestore;
use hyperrss::{
    JoinOpts, Peer, PeerError, Swarm, SwarmReplication, Topic, UpdateOptions, decode_public_key,
    topic_for_keys_core,
};
use thiserror::Error;
use tokio::{sync::OnceCell, task::JoinHandle};
use tracing::{debug, info, warn};

pub use imports::{
    DOWNLOADS_DIR, IMPORTS_FILE, ImportPreview, ImportSettings, ImportStarted, ImportState,
    ImportStatus, POLL_INTERVAL, RssImportError, RssImports, RssImportsDriver,
};
pub use rss::{RssDocumentError, rss_document};
pub use status::{FeedStatus, FeedSummary, ItemSummary, LastUpdate};

/// File in the storage directory listing the followed feeds, as a JSON array of feed ids.
const FOLLOWED_FEEDS_FILE: &str = "followed_feeds.json";
/// Directory in the storage directory holding the [`Corestore`].
const CORES_DIR: &str = "cores";
/// File in the storage directory that an open [`Aggregator`] holds an exclusive lock on, so no
/// second aggregator, in this process or another, writes to the same cores.
const LOCK_FILE: &str = "LOCK";

/// Errors produced by [`Aggregator`].
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum AggregatorError {
    /// Reading or writing a file in the storage directory failed.
    #[error("could not access {path}: {source}")]
    Storage {
        /// The file or directory.
        path: PathBuf,
        /// Why it failed.
        #[source]
        source: std::io::Error,
    },
    /// Another [`Aggregator`], in this process or another (such as a second copy of the app), has
    /// the storage directory open.
    #[error("{path} is in use by another hyperrss app or aggregator")]
    StorageInUse {
        /// The storage directory.
        path: PathBuf,
    },
    /// The followed-feeds file is not a JSON array of feed ids.
    #[error("{path} is not a list of feed ids: {source}")]
    FollowedFeedsFile {
        /// The file.
        path: PathBuf,
        /// Why it could not be read.
        #[source]
        source: serde_json::Error,
    },
    /// An error from the [`Corestore`].
    #[error("error from the corestore: {0}")]
    Corestore(#[from] corestore::Error),
    /// A feed id is not the `base64url` public key of a `keys` core.
    #[error("{feed_id:?} is not a feed id: {source}")]
    InvalidFeedId {
        /// The id.
        feed_id: String,
        /// Why it is not one.
        #[source]
        source: PeerError,
    },
    /// The feed is not followed by this aggregator.
    #[error("feed {0} is not followed")]
    NotFollowed(String),
    /// Creating a feed of this aggregator's own failed.
    #[error("could not create feed {name:?}: {source}")]
    CreateFeed {
        /// The feed's name in the store.
        name: String,
        /// Why it could not be created.
        #[source]
        source: PeerError,
    },
    /// Opening a followed feed failed, including not finding its writer in time
    /// ([`PeerError::DiscoveryTimeout`]).
    #[error("could not open feed {feed_id}: {source}")]
    OpenFeed {
        /// The feed.
        feed_id: String,
        /// Why it could not be opened.
        #[source]
        source: PeerError,
    },
}

/// Options for an [`Aggregator`].
#[derive(Debug, Clone)]
pub struct AggregatorOptions {
    /// How long opening a feed waits to find its writer and read its bootstrap entry. A feed not
    /// found in time is retried on the next request for it. Defaults to 30 seconds.
    pub open_timeout: Duration,
    /// How often the followed feeds' DHT lookups are re-issued, so a writer that announced after
    /// the last lookup is still found. Defaults to 15 seconds.
    pub lookup_interval: Duration,
    /// How long fetching a feed's newest state from its peers may take, before serving what the
    /// aggregator already has. Done by [`Aggregator::feed`] once per session, and by
    /// [`Aggregator::refresh_all`]. Defaults to 10 seconds.
    pub update_timeout: Duration,
    /// How long [`Aggregator::refresh_all`] waits to read each feed's metadata and newest items.
    /// Defaults to 60 seconds.
    pub refresh_read_timeout: Duration,
    /// How long [`Aggregator::feed_statuses`] waits to open and read each feed. It reads what the
    /// aggregator already holds, which is quick; a feed never fetched, or one whose newest blocks
    /// a peer has announced but not yet sent, is reported as a problem instead of holding up the
    /// list. Defaults to 2 seconds.
    pub feed_status_timeout: Duration,
    /// How many of each feed's newest items a [`FeedSummary`] lists. Defaults to 3.
    pub recent_item_count: usize,
}

impl Default for AggregatorOptions {
    fn default() -> Self {
        Self {
            open_timeout: Duration::from_secs(30),
            lookup_interval: Duration::from_secs(15),
            update_timeout: Duration::from_secs(10),
            refresh_read_timeout: Duration::from_secs(60),
            feed_status_timeout: Duration::from_secs(2),
            recent_item_count: 3,
        }
    }
}

/// A followed feed: its id and the DHT topic it is found under.
type FollowedFeed = (String, Topic);

/// Follows hyperrss feeds over one [`Corestore`] and one swarm. See the [crate docs](crate).
#[derive(Debug)]
pub struct Aggregator {
    store: Corestore,
    replication: SwarmReplication,
    storage_dir: PathBuf,
    options: AggregatorOptions,
    /// Shared with the task that re-issues lookups.
    followed: Arc<Mutex<Vec<FollowedFeed>>>,
    /// Each followed feed's reader, opened on first use. A cell per feed, so opening one slow
    /// feed does not hold up requests for the others.
    peers: Mutex<HashMap<String, Arc<OnceCell<Arc<Peer>>>>>,
    /// How each feed's most recent update went. A feed with no entry is
    /// [`LastUpdate::NotThisSession`].
    last_updates: Mutex<HashMap<String, LastUpdate>>,
    lookup_refresher: JoinHandle<()>,
    /// The locked [`LOCK_FILE`], unlocked when this is dropped or the process exits. Declared
    /// last, so it is dropped after the store.
    _storage_lock: File,
}

impl Drop for Aggregator {
    fn drop(&mut self) {
        self.lookup_refresher.abort();
    }
}

impl Aggregator {
    /// An aggregator keeping its data in `storage_dir`, discovering peers over `swarm`. Resumes
    /// following the feeds it followed before. Does not bootstrap the DHT: against the public
    /// network, call [`Swarm::bootstrap`] first.
    ///
    /// Only one aggregator at a time can have `storage_dir` open: while one does, opening it again,
    /// from this process or another, fails with [`AggregatorError::StorageInUse`].
    pub async fn open(
        storage_dir: impl Into<PathBuf>,
        swarm: Swarm,
        options: AggregatorOptions,
    ) -> Result<Self, AggregatorError> {
        let storage_dir = storage_dir.into();
        std::fs::create_dir_all(&storage_dir).map_err(|source| AggregatorError::Storage {
            path: storage_dir.clone(),
            source,
        })?;
        let storage_lock = lock_storage_dir(&storage_dir)?;
        let store = Corestore::new_disk(storage_dir.join(CORES_DIR)).await?;
        let replication = SwarmReplication::start(&store, swarm);

        let mut followed = Vec::new();
        for feed_id in read_followed_feed_ids(&storage_dir.join(FOLLOWED_FEEDS_FILE))? {
            let topic = topic_for_feed_id(&feed_id)?;
            replication.swarm().join(topic, JoinOpts::Both);
            followed.push((feed_id, topic));
        }
        info!(followed = followed.len(), "opened aggregator");
        let followed = Arc::new(Mutex::new(followed));
        let lookup_refresher = refresh_lookups(
            replication.swarm().clone(),
            followed.clone(),
            options.lookup_interval,
        );

        Ok(Self {
            store,
            replication,
            storage_dir,
            options,
            followed,
            peers: Mutex::new(HashMap::new()),
            last_updates: Mutex::new(HashMap::new()),
            lookup_refresher,
            _storage_lock: storage_lock,
        })
    }

    /// Follow the feed with this id (the `base64url` public key of its `keys` core), remembering
    /// it across restarts. Returns whether it was newly followed. The feed is opened on first
    /// use, not here.
    pub fn follow(&self, feed_id: &str) -> Result<bool, AggregatorError> {
        let topic = topic_for_feed_id(feed_id)?;
        let mut followed = lock(&self.followed);
        if followed.iter().any(|(id, _)| id == feed_id) {
            return Ok(false);
        }
        followed.push((feed_id.to_string(), topic));
        let feed_ids: Vec<&str> = followed.iter().map(|(id, _)| id.as_str()).collect();
        write_followed_feed_ids(&self.storage_dir.join(FOLLOWED_FEEDS_FILE), &feed_ids)?;
        // Both, not just as a client: an aggregator holding a feed should also serve it to others.
        self.replication.swarm().join(topic, JoinOpts::Both);
        info!(%feed_id, "following feed");
        Ok(true)
    }

    /// A feed of this aggregator's own, which it can write to: the feed named `name` in its
    /// store, created if it does not exist yet, then followed (see [`Aggregator::follow`]) so that
    /// it is listed, announced on the DHT and served to readers like any other. The same name
    /// always gives the same feed. Returns its id and its writer [`Peer`], which
    /// [`Aggregator::feed`] also returns from then on, across restarts too.
    pub async fn create_feed(&self, name: &str) -> Result<(String, Arc<Peer>), AggregatorError> {
        let peer = Peer::writer(&self.store, name).await.map_err(|source| {
            AggregatorError::CreateFeed {
                name: name.to_string(),
                source,
            }
        })?;
        let feed_id = peer.feed_id();
        let peer = Arc::new(peer);
        let cell = lock(&self.peers)
            .entry(feed_id.clone())
            .or_default()
            .clone();
        // Already set if the feed was opened before; it is the same cores either way.
        let _ = cell.set(peer.clone());
        self.follow(&feed_id)?;
        info!(%feed_id, %name, "created own feed");
        Ok((feed_id, peer))
    }

    /// Stop following the feed with this id, forgetting it across restarts. Returns whether it
    /// was followed.
    ///
    /// Known limits: the feed's blocks stay on disk; if it was opened, its cores keep replicating
    /// until the aggregator is dropped (a [`Corestore`] cannot close a core); and leaving its DHT
    /// topic stops looking it up but does not withdraw the announcement already made.
    pub fn unfollow(&self, feed_id: &str) -> Result<bool, AggregatorError> {
        let mut followed = lock(&self.followed);
        let Some(position) = followed.iter().position(|(id, _)| id == feed_id) else {
            return Ok(false);
        };
        let feed_ids: Vec<&str> = followed
            .iter()
            .filter(|(id, _)| id != feed_id)
            .map(|(id, _)| id.as_str())
            .collect();
        write_followed_feed_ids(&self.storage_dir.join(FOLLOWED_FEEDS_FILE), &feed_ids)?;
        let (_, topic) = followed.remove(position);
        drop(followed);
        self.replication.swarm().leave(&topic);
        lock(&self.peers).remove(feed_id);
        lock(&self.last_updates).remove(feed_id);
        info!(%feed_id, "unfollowed feed");
        Ok(true)
    }

    /// The ids of the followed feeds, in the order they were followed.
    pub fn followed_feed_ids(&self) -> Vec<String> {
        lock(&self.followed)
            .iter()
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// The options this aggregator was opened with.
    pub fn options(&self) -> &AggregatorOptions {
        &self.options
    }

    /// A reader for a followed feed, opening it first if this is its first use, and fetching its
    /// newest state once per session (see [`Aggregator::update_feed`]). Concurrent calls for one
    /// feed share one attempt; a failed attempt is retried by the next call.
    pub async fn feed(&self, feed_id: &str) -> Result<Arc<Peer>, AggregatorError> {
        let peer = self.open_feed(feed_id, self.options.open_timeout).await?;
        // A reader opened for the first time has empty cores until a peer tells it their length,
        // and reading an empty feed finds nothing rather than waiting.
        if self.last_update(feed_id) == LastUpdate::NotThisSession {
            self.update_feed(feed_id, &peer).await;
        }
        Ok(peer)
    }

    /// A reader for a followed feed, opened if this is its first use (see [`Aggregator::feed`]),
    /// without fetching anything newer: what it reads is what the aggregator holds. Quick for a
    /// feed fetched before; a feed never fetched waits up to [`AggregatorOptions::open_timeout`]
    /// for a peer that has it.
    pub async fn feed_without_updating(&self, feed_id: &str) -> Result<Arc<Peer>, AggregatorError> {
        self.open_feed(feed_id, self.options.open_timeout).await
    }

    /// The status of every followed feed, in the order they were followed, read from what the
    /// aggregator holds: no feed is updated. Opens each feed, which starts seeding the blocks it
    /// holds but downloads none of its own accord. Each feed is opened and read concurrently, for
    /// at most [`AggregatorOptions::feed_status_timeout`].
    pub async fn feed_statuses(&self) -> Vec<FeedStatus> {
        let timeout = self.options.feed_status_timeout;
        let statuses = self
            .followed_feed_ids()
            .into_iter()
            .map(|feed_id| async move {
                let opened = tokio::time::timeout(timeout, self.open_feed(&feed_id, timeout)).await;
                match opened {
                    Ok(Ok(peer)) => self.status_of_open_feed(feed_id, &peer, timeout).await,
                    Ok(Err(e)) => self.status_without_summary(feed_id, None, e.to_string()),
                    Err(_) => self.status_without_summary(
                        feed_id,
                        None,
                        format!("could not open the feed within {timeout:?}"),
                    ),
                }
            });
        futures::future::join_all(statuses).await
    }

    /// Fetch every followed feed's newest state from its peers and read its summary, which
    /// downloads its metadata and its newest
    /// [`AggregatorOptions::recent_item_count`] items, but no blobs. Feeds are refreshed
    /// concurrently; each one waits at most [`AggregatorOptions::open_timeout`] to open,
    /// [`AggregatorOptions::update_timeout`] to update and [`AggregatorOptions::refresh_read_timeout`]
    /// to read. Returns each feed's status afterwards, in the order they were followed.
    pub async fn refresh_all(&self) -> Vec<FeedStatus> {
        let statuses = self
            .followed_feed_ids()
            .into_iter()
            .map(|feed_id| async move {
                match self.open_feed(&feed_id, self.options.open_timeout).await {
                    Ok(peer) => {
                        self.update_feed(&feed_id, &peer).await;
                        self.status_of_open_feed(feed_id, &peer, self.options.refresh_read_timeout)
                            .await
                    }
                    Err(e) => self.status_without_summary(feed_id, None, e.to_string()),
                }
            });
        futures::future::join_all(statuses).await
    }

    async fn status_of_open_feed(
        &self,
        feed_id: String,
        peer: &Peer,
        read_timeout: Duration,
    ) -> FeedStatus {
        // An empty `feed` core has fetched nothing: every feed a writer has written to holds at
        // least the Hyperbee header. Reading it would find an empty feed rather than wait.
        if peer.feed().version() == 0 {
            return self.status_without_summary(
                feed_id,
                Some(peer),
                "nothing fetched yet: refresh to fetch the feed".to_string(),
            );
        }
        let read = tokio::time::timeout(
            read_timeout,
            status::read_feed_summary(peer, self.options.recent_item_count),
        )
        .await;
        let problem = match read {
            Ok(Ok(summary)) => {
                return FeedStatus {
                    connected_peer_count: peer.connected_peer_count(),
                    last_update: self.last_update(&feed_id),
                    feed_id,
                    summary: Some(summary),
                    problem: None,
                };
            }
            Ok(Err(e)) => format!("could not read the feed: {e}"),
            Err(_) => format!(
                "could not read the feed within {read_timeout:?}: its newest blocks are not held, \
                 and no peer sent them"
            ),
        };
        self.status_without_summary(feed_id, Some(peer), problem)
    }

    fn status_without_summary(
        &self,
        feed_id: String,
        peer: Option<&Peer>,
        problem: String,
    ) -> FeedStatus {
        FeedStatus {
            connected_peer_count: peer.map_or(0, Peer::connected_peer_count),
            last_update: self.last_update(&feed_id),
            feed_id,
            summary: None,
            problem: Some(problem),
        }
    }

    fn last_update(&self, feed_id: &str) -> LastUpdate {
        lock(&self.last_updates)
            .get(feed_id)
            .cloned()
            .unwrap_or(LastUpdate::NotThisSession)
    }

    /// A reader for a followed feed, opened from what is stored if it was fetched before, which
    /// is quick, or else by finding a peer that has it, for at most `open_timeout`. Does not
    /// update it. Concurrent calls for one feed share one attempt, and the first caller's
    /// `open_timeout`; a failed attempt is retried by the next call.
    async fn open_feed(
        &self,
        feed_id: &str,
        open_timeout: Duration,
    ) -> Result<Arc<Peer>, AggregatorError> {
        if !lock(&self.followed).iter().any(|(id, _)| id == feed_id) {
            return Err(AggregatorError::NotFollowed(feed_id.to_string()));
        }
        let keys_core_public_key = decode_feed_id(feed_id)?;
        let cell = lock(&self.peers)
            .entry(feed_id.to_string())
            .or_default()
            .clone();
        let peer = cell
            .get_or_try_init(|| async {
                debug!(%feed_id, "opening feed");
                let peer =
                    Peer::reader_on_store(&self.store, keys_core_public_key, Some(open_timeout))
                        .await
                        .map_err(|source| AggregatorError::OpenFeed {
                            feed_id: feed_id.to_string(),
                            source,
                        })?;
                Ok::<_, AggregatorError>(Arc::new(peer))
            })
            .await?;
        Ok(peer.clone())
    }

    /// Fetch `peer`'s newest state from its peers, for at most
    /// [`AggregatorOptions::update_timeout`], recording how it went as the feed's
    /// [`LastUpdate`]. A failure is logged, not returned: the aggregator then serves what it
    /// already has, so an offline writer does not stop it serving the episodes it holds.
    pub async fn update_feed(&self, feed_id: &str, peer: &Peer) {
        let options = UpdateOptions {
            timeout: Some(self.options.update_timeout),
            ..UpdateOptions::default()
        };
        let last_update = match peer.update(options).await {
            Ok(grew) => {
                debug!(%feed_id, grew, "updated feed");
                if grew {
                    LastUpdate::Grew
                } else {
                    LastUpdate::UpToDate
                }
            }
            Err(e) => {
                warn!(%feed_id, error = %e, "could not update feed, serving what is held");
                LastUpdate::Failed {
                    error: e.to_string(),
                }
            }
        };
        // Not if it was unfollowed meanwhile, which would leave a stale entry behind.
        if lock(&self.followed).iter().any(|(id, _)| id == feed_id) {
            lock(&self.last_updates).insert(feed_id.to_string(), last_update);
        }
    }
}

/// Take a lock, ignoring poisoning: the data stays usable after a panic elsewhere.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn decode_feed_id(feed_id: &str) -> Result<hyperrss::VerifyingKey, AggregatorError> {
    decode_public_key(feed_id).map_err(|source| AggregatorError::InvalidFeedId {
        feed_id: feed_id.to_string(),
        source,
    })
}

fn topic_for_feed_id(feed_id: &str) -> Result<Topic, AggregatorError> {
    Ok(topic_for_keys_core(&decode_feed_id(feed_id)?))
}

/// Re-join every followed topic every `interval`. Joining replaces a topic's lookup with a fresh
/// one, which is how a writer that announced after the last lookup gets found.
fn refresh_lookups(
    swarm: Swarm,
    followed: Arc<Mutex<Vec<FollowedFeed>>>,
    interval: Duration,
) -> JoinHandle<()> {
    // TODO(spawn): tracked in ../../TODO.md alongside the other spawn sites.
    tokio::spawn(async move {
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            let topics: Vec<Topic> = lock(&followed).iter().map(|(_, topic)| *topic).collect();
            debug!(topics = topics.len(), "re-issuing followed feeds' lookups");
            for topic in topics {
                swarm.join(topic, JoinOpts::Both);
            }
        }
    })
}

fn read_followed_feed_ids(path: &Path) -> Result<Vec<String>, AggregatorError> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(source) => {
            return Err(AggregatorError::Storage {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    serde_json::from_slice(&bytes).map_err(|source| AggregatorError::FollowedFeedsFile {
        path: path.to_path_buf(),
        source,
    })
}

/// Write the list to a temporary file and rename it over the old one, so a crash leaves either
/// the old list or the new one, never half of one.
fn write_followed_feed_ids(path: &Path, feed_ids: &[&str]) -> Result<(), AggregatorError> {
    let temporary = path.with_extension("json.tmp");
    let to_error = |path: &Path| {
        let path = path.to_path_buf();
        move |source| AggregatorError::Storage { path, source }
    };
    let json = serde_json::to_vec_pretty(feed_ids).expect("a list of strings always serializes");
    std::fs::write(&temporary, json).map_err(to_error(&temporary))?;
    std::fs::rename(&temporary, path).map_err(to_error(path))
}

/// Take the exclusive lock on `storage_dir`'s [`LOCK_FILE`], or fail with
/// [`AggregatorError::StorageInUse`] if another aggregator holds it.
fn lock_storage_dir(storage_dir: &Path) -> Result<File, AggregatorError> {
    let lock_path = storage_dir.join(LOCK_FILE);
    let storage_error = |source| AggregatorError::Storage {
        path: lock_path.clone(),
        source,
    };
    let lock_file = File::options()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(storage_error)?;
    match lock_file.try_lock() {
        Ok(()) => Ok(lock_file),
        Err(TryLockError::WouldBlock) => Err(AggregatorError::StorageInUse {
            path: storage_dir.to_path_buf(),
        }),
        Err(TryLockError::Error(source)) => Err(storage_error(source)),
    }
}
