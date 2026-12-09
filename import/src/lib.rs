//! Import RSS and Atom feeds into [`hyperrss`] feeds.
//!
//! An [`RssImporter`] polls one source feed and appends its new entries to a writer
//! [`Peer`]'s [`Feed`](hyperrss::Feed), downloading each entry's enclosures (podcast audio,
//! video), images, and the media embedded in its HTML into the peer's
//! [`KeyedBlobs`](hyperrss::KeyedBlobs), so readers get them over the peer-to-peer network rather
//! than from the original host.
//!
//! # What gets stored
//!
//! In the terms of the schema (`SCHEMA.md` in the hrss repository), the feed is of the feed kind
//! [`RSS_FEED_KIND`], with an [`RssFeedMetadata`] as its metadata's data, and holds items of the
//! item kind [`RSS_ITEM_KIND`]: their `metadata.data` is an [`RssItemMetadata`] and their `data` is
//! an [`RssItemData`]. Every file is stored under its [`BlobKey`], the SHA-256 of its bytes, with
//! metadata of the blob kind [`FILE_KIND`] (a [`FileMetadata`]), so the same file in two entries is
//! stored once, and the feed refers to it by its blob reference, `hyperrss-blob:<sha256>`.
//!
//! # No source URLs
//!
//! Where a file was downloaded from is not stored, nor is the URL of the source feed. Those can be
//! private: a paid podcast's feed and episode URLs often carry a token for one subscriber, and the
//! feed is replicated to everyone. The HTML of an entry keeps the URLs of anything it embeds only
//! when that could not be downloaded.
//!
//! [`RssImporter::open`] refuses a feed of another feed kind, and a feed or item of a newer version
//! of these kinds than this crate knows. A feed with no metadata yet is accepted and becomes an
//! [`RSS_FEED_KIND`] feed.
//!
//! # Which entries are new
//!
//! Entries are put newest first: by published date when every entry has one, otherwise in the
//! order the source lists them, which is newest first for almost every RSS and Atom feed. Entries
//! are then taken until the first one already imported, so a pass never imports an entry older than
//! the newest imported one, even if it was never seen. That is what keeps the entries
//! [`ImportOptions::max_initial_items`] skipped on the first import from coming back on every
//! pass. The new entries are appended oldest first, so the feed reads in the source's order.
//!
//! # Older entries
//!
//! [`RssImporter::import_older`] fills in history on request: the entries older than the oldest
//! one imported, newest of them first, each put before the feed's oldest item with
//! [`Feed::prepend`](hyperrss::Feed::prepend), so the feed still reads in the source's order. Each
//! [`ImportReport`] says how many older entries the source still has. An entry the source lists
//! between two imported ones is neither new nor older, and is not imported.
//!
//! The limit applies only while the feed holds no imported entry. After that, every new entry is
//! imported however many arrived since the last pass (an importer that was not running for a
//! week misses nothing), and a first import cut short by an error is completed by the next pass,
//! which takes the entries newer than those it got. A source whose entries share no ids with
//! what the feed holds (say, the import's URL changed to an unrelated feed) has every entry
//! imported, as none of them is older than an imported one.
//!
//! Each pass after the first that completed asks for the source only if it changed since
//! (`If-None-Match` and `If-Modified-Since`, from its `ETag` and `Last-Modified`), so a source
//! that has not changed costs a `304 Not Modified` and nothing more. A pass that fails part way
//! keeps none, so the next one fetches the source in full and carries on.
//!
//! The importer keeps no state of its own: each item records the source entry's id, and
//! [`RssImporter::open`] rebuilds the set of imported ids from the feed. A URL is downloaded at most
//! once per [`RssImporter::import_once`], so artwork every episode repeats is fetched once, but
//! the feed's image is downloaded again on every pass that fetches the source, so new artwork at
//! the same URL arrives with the source's next change.
//!
//! # Files
//!
//! An enclosure is downloaded to an anonymous temporary file in [`ImportOptions::download_dir`],
//! its key worked out as it arrives, and stored from there once complete, so an enclosure of any
//! size passes through memory a little at a time, and a download that fails part way, or a file
//! already stored, writes nothing to the feed's blobs.
//!
//! A failed enclosure download stops the pass at its entry, so the next pass retries it, unless the
//! failure looks permanent: an enclosure whose server answers `404 Not Found` or `410 Gone`, or
//! that failed in [`ENCLOSURE_DOWNLOAD_ATTEMPTS`] passes in a row, is left out of its entry, which
//! is imported without it, so one dead file cannot hold back every newer entry. The attempts are
//! counted in memory, so they start over when the importer is reopened. An entry imported without
//! an enclosure is not given it later.
//!
//! The feed's image (podcast artwork), each entry's own image (`<itunes:image>`) and the media
//! embedded in an entry's `summary` and `content` (see [`html_media`] for which URLs count) are
//! stored as blobs, as enclosures are. A failed download of any of these is logged and leaves the
//! image out, or the embedded URL as it was, where a failed enclosure download stops the pass.
//! Relative URLs in an entry's HTML are resolved against the source feed's URL, and only `http` and
//! `https` URLs are downloaded.
//!
//! An enclosure is stored with the content type the source feed declared, otherwise the one its
//! server sent; everything else with the one its server sent. A file already stored keeps its first
//! content type.
//!
//! The feed's image is its channel-level `<itunes:image>` when it has one, otherwise its RSS
//! `<image>` or Atom logo. An entry's image is its `<itunes:image>` or `<media:thumbnail>`,
//! otherwise its first image in `<media:content>`; images are never taken as enclosures. Atom
//! `rel="enclosure"` links and JSON Feed attachments are enclosures, as RSS `<enclosure>`s are.
//!
//! Not yet handled: changes to entries already imported.

pub mod html_media;

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    time::Duration,
};

use feed_rs::model::{Entry, Feed as SourceFeed, FeedType, Link, MediaContent, Text};
use futures_lite::StreamExt;
use hyperrss::{
    BlobHasher, BlobKey, FeedError, FeedItem, ItemKey, KeyedBlobsError, Kind, Metadata, Peer,
};
use lol_html::errors::RewritingError;
use quick_xml::{
    XmlVersion,
    events::Event,
    name::{Namespace, ResolveResult},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio_util::compat::TokioAsyncReadCompatExt;

use crate::html_media::{decode_html_attribute, media_urls_in_html, rewrite_media_urls_in_html};
use tracing::{debug, info, warn};

/// Name of the item kind of the items an [`RssImporter`] appends. See [`RSS_ITEM_KIND_VERSION`].
pub const RSS_ITEM_KIND: &str = "hyperrss/rss-item";
/// The version of [`RSS_ITEM_KIND`] this crate writes, and the newest it reads.
pub const RSS_ITEM_KIND_VERSION: u32 = 1;
/// Name of the feed kind an [`RssImporter`] gives its feed. Its feeds hold [`RSS_ITEM_KIND`] items
/// and [`FILE_KIND`] blobs. See [`RSS_FEED_KIND_VERSION`].
pub const RSS_FEED_KIND: &str = "hyperrss/rss-feed";
/// The version of [`RSS_FEED_KIND`] this crate writes, and the newest it reads.
pub const RSS_FEED_KIND_VERSION: u32 = 1;
/// Name of the blob kind of every file an [`RssImporter`] stores. See [`FILE_KIND_VERSION`].
pub const FILE_KIND: &str = "hyperrss/file";
/// The version of [`FILE_KIND`] this crate writes, and the newest it reads.
pub const FILE_KIND_VERSION: u32 = 1;

/// Errors produced by [`RssImporter`].
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum ImportError {
    /// The [`Peer`] given to [`RssImporter::open`] cannot append to its feed.
    #[error("the peer is a reader, so it cannot import into its feed")]
    NotWriter,
    /// Building the HTTP client failed.
    #[error("could not build the HTTP client: {0}")]
    HttpClient(#[source] reqwest::Error),
    /// Writing an enclosure being downloaded to a file in [`ImportOptions::download_dir`] failed,
    /// say because the disk is full.
    #[error("could not save the download of {url} in {}: {source}", download_dir.display())]
    SaveDownload {
        /// What was being downloaded.
        url: String,
        /// Where.
        download_dir: PathBuf,
        /// Why it failed.
        #[source]
        source: std::io::Error,
    },
    /// Fetching the source feed or an enclosure failed, including an HTTP error status.
    #[error("could not download {url}: {source}")]
    Download {
        /// What was being downloaded.
        url: String,
        /// Why it failed.
        #[source]
        source: reqwest::Error,
    },
    /// The source feed is not RSS, Atom or JSON Feed that could be parsed.
    #[error("could not parse the source feed: {0}")]
    Parse(#[from] feed_rs::parser::ParseFeedError),
    /// An error from the [`Feed`](hyperrss::Feed).
    #[error("error from the feed: {0}")]
    Feed(#[from] FeedError),
    /// An error from the [`KeyedBlobs`](hyperrss::KeyedBlobs).
    #[error("error from the keyed blobs: {0}")]
    KeyedBlobs(#[from] KeyedBlobsError),
    /// An entry's HTML could not be rewritten to point at its stored media.
    #[error("could not rewrite an entry's HTML: {0}")]
    HtmlRewriting(#[from] RewritingError),
    /// An item or the feed metadata could not be encoded or decoded.
    #[error("error encoding or decoding feed data: {0}")]
    Encoding(#[from] serde_json::Error),
    /// An item of kind [`RSS_ITEM_KIND`] already in the feed has data this version cannot read.
    #[error("item {key} is an RSS item, but its data could not be read: {source}")]
    InvalidStoredItem {
        /// The item.
        key: ItemKey,
        /// Why its data could not be read.
        #[source]
        source: serde_json::Error,
    },
    /// The feed already has a feed kind other than [`RSS_FEED_KIND`], so RSS items do not belong
    /// in it.
    #[error(
        "the feed is of feed kind {} version {}, not {RSS_FEED_KIND}",
        found.name,
        found.version
    )]
    WrongFeedKind {
        /// The feed's kind.
        found: Kind,
    },
    /// The feed's kind, or the kind of an item in it, is [`RSS_FEED_KIND`] or [`RSS_ITEM_KIND`] but
    /// a newer version than this crate knows, written by a newer importer.
    #[error(
        "the feed holds {} version {}, newer than this importer knows",
        kind.name,
        kind.version
    )]
    UnsupportedKindVersion {
        /// The kind, with its version.
        kind: Kind,
    },
}

/// Options for an [`RssImporter`].
#[derive(Debug, Clone)]
pub struct ImportOptions {
    /// On the first import into a feed (while it holds no imported entry), import at most this
    /// many entries, the newest ones. The older ones are skipped for good (see the
    /// [crate docs](crate)), so a podcast with hundreds of episodes starts with only the latest
    /// few. Later passes import every new entry.
    ///
    /// `None` (the default) imports every entry the first time too.
    pub max_initial_items: Option<usize>,
    /// Give up connecting to a server after this long. Defaults to 30 seconds.
    pub connect_timeout: Duration,
    /// Give up on a download when no data has arrived for this long. Bounds a stalled transfer
    /// without bounding a large one. Defaults to 60 seconds.
    pub read_timeout: Duration,
    /// Where enclosures are downloaded to before they are stored, as anonymous files the OS
    /// deletes once closed. It needs room for the largest enclosure. Defaults to the system's
    /// temporary directory, which on many Linux systems is held in memory (`tmpfs`): give a
    /// directory on the disk the feed is stored on.
    pub download_dir: PathBuf,
}

impl Default for ImportOptions {
    fn default() -> Self {
        Self {
            max_initial_items: None,
            connect_timeout: Duration::from_secs(30),
            read_timeout: Duration::from_secs(60),
            download_dir: std::env::temp_dir(),
        }
    }
}

/// The [`Metadata::data`] of the feed, for kind [`RSS_FEED_KIND`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RssFeedMetadata {
    /// The source feed's title. Follows the `metadata.data.title` convention.
    pub title: Option<String>,
    /// The source feed's description or subtitle.
    pub description: Option<String>,
    /// The source feed's website.
    pub link: Option<String>,
    /// The source feed's image (podcast artwork). `None` if it has none, or it could not be
    /// downloaded.
    #[serde(default)]
    pub image: Option<BlobKey>,
}

/// The [`Metadata::data`] of a blob, for kind [`FILE_KIND`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileMetadata {
    /// The file's MIME type: the type the source feed declared for an enclosure, otherwise the one
    /// its server sent. Follows the `metadata.data.content_type` convention.
    pub content_type: Option<String>,
}

impl FileMetadata {
    /// This as a blob's [`Metadata`], of kind [`FILE_KIND`].
    pub fn into_metadata(self) -> Metadata {
        Metadata::new(
            Kind::new(FILE_KIND, FILE_KIND_VERSION),
            serde_json::to_value(self).expect("a FileMetadata always serializes"),
        )
    }
}

/// The [`Metadata::data`] of an item, for kind [`RSS_ITEM_KIND`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RssItemMetadata {
    /// The entry's title. Follows the `metadata.data.title` convention.
    pub title: Option<String>,
    /// When the entry was published, as RFC 3339.
    pub published: Option<String>,
}

/// The [`FeedItem::data`] of an item, for kind [`RSS_ITEM_KIND`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RssItemData {
    /// Identifies the source entry: its `guid` or Atom `id`, otherwise derived from its link and
    /// title, otherwise from its content. Used to tell which entries are already imported.
    pub source_id: String,
    /// The entry's web page.
    pub link: Option<String>,
    /// The entry's summary or description, usually HTML, with the URLs of the media it embeds
    /// replaced by blob references.
    pub summary: Option<String>,
    /// The entry's full content, usually HTML, as [`RssItemData::summary`].
    pub content: Option<String>,
    /// The entry's enclosures, stored in the peer's [`KeyedBlobs`](hyperrss::KeyedBlobs).
    pub enclosures: Vec<BlobKey>,
    /// The entry's own image (a podcast episode's `<itunes:image>`). `None` if it has none, or it
    /// could not be downloaded.
    #[serde(default)]
    pub image: Option<BlobKey>,
    /// How long the entry's media plays, in whole seconds (a podcast episode's
    /// `<itunes:duration>`).
    #[serde(default)]
    pub duration_seconds: Option<u64>,
}

/// What one [`RssImporter::import_once`] or [`RssImporter::import_older`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImportReport {
    /// The items appended by [`RssImporter::import_once`], oldest first.
    pub appended: Vec<ItemKey>,
    /// The items prepended by [`RssImporter::import_older`], newest first.
    pub prepended: Vec<ItemKey>,
    /// Whether the feed's metadata changed.
    pub metadata_updated: bool,
    /// How many entries older than the oldest imported one the source still has, after this pass:
    /// what [`RssImporter::import_older`] could import.
    pub older_entries_not_imported: usize,
    /// How many enclosures this pass left out of the entries it imported, as their downloads
    /// failed for good. See the [crate docs](crate).
    pub enclosures_left_out: usize,
    /// Whether the source answered `304 Not Modified`: unchanged since the last pass that
    /// completed, so nothing was done.
    pub source_unchanged: bool,
}

/// What a source's server said identifies the version it sent, for asking whether it changed
/// since: its `ETag` and `Last-Modified` headers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct SourceVersion {
    etag: Option<String>,
    last_modified: Option<String>,
}

impl SourceVersion {
    fn of(response: &reqwest::Response) -> Self {
        let header = |name| {
            response
                .headers()
                .get(name)
                .and_then(|value: &reqwest::header::HeaderValue| value.to_str().ok())
                .map(ToString::to_string)
        };
        Self {
            etag: header(reqwest::header::ETAG),
            last_modified: header(reqwest::header::LAST_MODIFIED),
        }
    }
}

/// Where [`RssImporter::import_entries`] puts the items it makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Placement {
    /// After the newest item: [`RssImporter::import_once`].
    Append,
    /// Before the oldest item: [`RssImporter::import_older`].
    Prepend,
}

/// How far an [`RssImporter::import_once`] has got, as reported to
/// [`RssImporter::report_progress_to`]'s callback: once the source is fetched, as each entry starts
/// and is appended, and every [`PROGRESS_REPORT_BYTES`] of an enclosure's download.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ImportProgress {
    /// How many entries this pass imports.
    pub entries_to_import: usize,
    /// How many of those are appended so far.
    pub entries_imported: usize,
    /// The title of the entry being imported now.
    pub current_entry_title: Option<String>,
    /// How much of the enclosure being downloaded now has arrived; 0 between downloads.
    pub file_bytes_downloaded: u64,
    /// That enclosure's size, if the server sent one.
    pub file_bytes_expected: Option<u64>,
}

/// In how many passes in a row an enclosure download may fail before its entry is imported without
/// it. See the [crate docs](crate).
pub const ENCLOSURE_DOWNLOAD_ATTEMPTS: u32 = 3;

/// How many more bytes of an enclosure arrive between progress reports.
pub const PROGRESS_REPORT_BYTES: u64 = 256 * 1024;

/// What [`RssImporter::report_progress_to`] calls.
type ProgressReporter = Box<dyn Fn(&ImportProgress) + Send + Sync>;

/// What [`preview_source`] found in a source feed: what importing it would bring in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SourcePreview {
    /// The source feed's URL.
    pub source_url: String,
    pub title: Option<String>,
    /// The source feed's description, usually HTML. Untrusted.
    pub description: Option<String>,
    /// The source feed's website.
    pub link: Option<String>,
    /// The image an import would store as the feed's artwork, on the source's host.
    pub artwork_url: Option<String>,
    /// Every entry, newest first: the order in which [`ImportOptions::max_initial_items`] takes them.
    pub entries: Vec<SourceEntryPreview>,
}

/// One entry of a [`SourcePreview`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SourceEntryPreview {
    pub title: Option<String>,
    /// When it was published, as RFC 3339, as an import would record it.
    pub published: Option<String>,
    /// How long its media plays, in whole seconds (`<itunes:duration>`, Media RSS `duration`).
    pub duration_seconds: Option<u64>,
    /// How many files an import would download as its enclosures (podcast audio, video). Not
    /// counted: its image, and the media in its HTML.
    pub media_files: usize,
    /// Their total size as the source declares it, or `None` if any is undeclared. Declared
    /// sizes are often approximate.
    pub declared_media_bytes: Option<u64>,
}

/// Fetch the feed at `source_url` and describe what importing it would bring in, without importing
/// anything. Entries are ordered, and enclosures found, exactly as [`RssImporter`] does, so the
/// newest `max_initial_items` here are the ones an import would take. Also the check that a URL is a
/// feed before importing it.
///
/// # Errors
/// [`ImportError::Download`] if it cannot be fetched (including an HTTP error status), and
/// [`ImportError::Parse`] if it is not a feed.
pub async fn preview_source(
    source_url: &str,
    options: &ImportOptions,
) -> Result<SourcePreview, ImportError> {
    let body = download_with_content_type(&http_client(options)?, source_url)
        .await?
        .0;
    preview_of_source_body(&body, source_url)
}

/// [`preview_source`] of a source feed already fetched.
fn preview_of_source_body(body: &[u8], source_url: &str) -> Result<SourcePreview, ImportError> {
    let source = parse_source_feed(body, source_url)?;
    let entries = entries_newest_first(&source)
        .into_iter()
        .map(|entry| {
            let enclosures = enclosures(entry, &source.feed_type);
            SourceEntryPreview {
                title: entry.title.as_ref().map(|text| text.content.clone()),
                published: entry.published.as_ref().map(rfc3339_utc),
                duration_seconds: entry_duration(entry).map(|duration| duration.as_secs()),
                media_files: enclosures.len(),
                declared_media_bytes: enclosures
                    .iter()
                    .map(|enclosure| enclosure.declared_bytes)
                    .sum(),
            }
        })
        .collect();
    Ok(SourcePreview {
        source_url: source_url.to_string(),
        title: source.title.as_ref().map(|text| text.content.clone()),
        description: source.description.as_ref().map(|text| text.content.clone()),
        link: source.links.first().map(|link| link.href.clone()),
        artwork_url: feed_image_url(&source, body, source_url),
        entries,
    })
}

/// The HTTP client for downloads, with `options`' timeouts.
fn http_client(options: &ImportOptions) -> Result<reqwest::Client, ImportError> {
    reqwest::Client::builder()
        .connect_timeout(options.connect_timeout)
        .read_timeout(options.read_timeout)
        .build()
        .map_err(ImportError::HttpClient)
}

/// The body at `url`, and the `Content-Type` the server sent with it.
async fn download_with_content_type(
    http: &reqwest::Client,
    url: &str,
) -> Result<(Vec<u8>, Option<String>), ImportError> {
    let (response, content_type) = start_download(http, url).await?;
    let bytes = response
        .bytes()
        .await
        .map_err(|source| download_error(url, source))?
        .to_vec();
    Ok((bytes, content_type))
}

/// The response to a `GET` of `url`, its body not yet read, and its `Content-Type`.
async fn start_download(
    http: &reqwest::Client,
    url: &str,
) -> Result<(reqwest::Response, Option<String>), ImportError> {
    let response = http
        .get(url)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|source| download_error(url, source))?;
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|content_type| content_type.to_str().ok())
        .map(ToString::to_string);
    Ok((response, content_type))
}

fn download_error(url: &str, source: reqwest::Error) -> ImportError {
    ImportError::Download {
        url: url.to_string(),
        source,
    }
}

/// The source feed's image: its channel-level `<itunes:image>`, otherwise its RSS `<image>` or
/// Atom logo.
fn feed_image_url(source: &SourceFeed, source_body: &[u8], source_url: &str) -> Option<String> {
    channel_itunes_image_url(source_body, source_url)
        .or_else(|| source.logo.as_ref().map(|logo| logo.uri.clone()))
}

/// How long `entry`'s media plays: `<itunes:duration>` or Media RSS `duration`.
fn entry_duration(entry: &Entry) -> Option<Duration> {
    entry.media.iter().find_map(|media| {
        media
            .duration
            .or_else(|| media.content.iter().find_map(|content| content.duration))
    })
}

/// An enclosure downloaded by [`RssImporter::download_to_file`]: the file holding it, read from its
/// start, which the OS deletes once it is closed.
struct Download {
    file: tokio::fs::File,
    blob_key: BlobKey,
    byte_length: u64,
    /// The `Content-Type` its server sent.
    content_type: Option<String>,
}

/// Imports one source feed into a writer [`Peer`]'s feed. See the [crate docs](crate).
pub struct RssImporter<'peer> {
    peer: &'peer Peer,
    source_url: String,
    options: ImportOptions,
    http: reqwest::Client,
    /// [`RssItemData::source_id`] of every RSS item in the feed.
    imported_source_ids: HashSet<String>,
    /// The key of each file downloaded in this [`RssImporter::import_once`], by the URL it was
    /// downloaded from. Emptied at the start of each pass, since a URL can serve new bytes later.
    blob_keys_by_url_this_pass: HashMap<String, BlobKey>,
    /// How many passes in a row each enclosure that failed to download has failed in, by its URL.
    /// Cleared for a URL once it downloads or is left out.
    failed_enclosure_passes_by_url: HashMap<String, u32>,
    /// How many enclosures the current pass left out.
    enclosures_left_out_this_pass: usize,
    /// The source's version as of the last [`RssImporter::import_once`] that completed, and how
    /// many older entries it had then: what a `304 Not Modified` answer stands for. `None` until
    /// a pass completes, and after one fails.
    unchanged_source: Option<(SourceVersion, usize)>,
    /// How far the current [`RssImporter::import_once`] has got.
    progress: ImportProgress,
    report_progress: Option<ProgressReporter>,
}

impl std::fmt::Debug for RssImporter<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RssImporter")
            .field("source_url", &self.source_url)
            .field("options", &self.options)
            .field("imported_source_ids", &self.imported_source_ids.len())
            .field("progress", &self.progress)
            .finish_non_exhaustive()
    }
}

impl<'peer> RssImporter<'peer> {
    /// An importer of the feed at `source_url` into `peer`, which must be a writer. Reads the
    /// whole feed once, to learn which source entries are already imported.
    ///
    /// # Errors
    /// [`ImportError::WrongFeedKind`] if the feed already has a feed kind other than
    /// [`RSS_FEED_KIND`], and [`ImportError::UnsupportedKindVersion`] if the feed, or an RSS item
    /// in it, is of a newer version than this crate knows. Nothing is written in either case.
    pub async fn open(
        peer: &'peer Peer,
        source_url: impl Into<String>,
        options: ImportOptions,
    ) -> Result<Self, ImportError> {
        if !peer.is_writer() {
            return Err(ImportError::NotWriter);
        }
        let http = http_client(&options)?;
        check_feed_kind(peer).await?;
        let imported_source_ids = imported_source_ids(peer).await?;
        debug!(
            already_imported = imported_source_ids.len(),
            "opened RSS importer"
        );
        Ok(Self {
            peer,
            source_url: source_url.into(),
            options,
            http,
            imported_source_ids,
            blob_keys_by_url_this_pass: HashMap::new(),
            failed_enclosure_passes_by_url: HashMap::new(),
            enclosures_left_out_this_pass: 0,
            unchanged_source: None,
            progress: ImportProgress::default(),
            report_progress: None,
        })
    }

    /// Forget what the last pass downloaded and left out.
    fn start_pass(&mut self) {
        self.blob_keys_by_url_this_pass.clear();
        self.enclosures_left_out_this_pass = 0;
    }

    /// Call `report` with this importer's [`ImportProgress`] as each pass goes, replacing any
    /// callback given before. It is called from within [`RssImporter::import_once`], so it should
    /// return quickly.
    pub fn report_progress_to(&mut self, report: impl Fn(&ImportProgress) + Send + Sync + 'static) {
        self.report_progress = Some(Box::new(report));
    }

    fn report_progress(&self) {
        if let Some(report) = &self.report_progress {
            report(&self.progress);
        }
    }

    /// Fetch the source feed once, update the feed's metadata if it changed, and append the new
    /// entries with their enclosures.
    ///
    /// # Errors
    /// On an error the entries before it stay imported, oldest first. A failed enclosure
    /// download stops the pass at its entry, so the next call resumes from that entry.
    pub async fn import_once(&mut self) -> Result<ImportReport, ImportError> {
        self.start_pass();
        // Taken, so a pass that fails from here on leaves none, and the next fetches in full.
        let last_completed = self.unchanged_source.take();
        let Some((body, version)) = self
            .download_source_if_changed(last_completed.as_ref().map(|(version, _)| version))
            .await?
        else {
            let (version, older_entries_not_imported) =
                last_completed.expect("only a pass that sent a version is told it is unchanged");
            debug!(source_url = %self.source_url, "the source is unchanged");
            self.unchanged_source = Some((version, older_entries_not_imported));
            return Ok(ImportReport {
                source_unchanged: true,
                older_entries_not_imported,
                ..ImportReport::default()
            });
        };
        let source = parse_source_feed(&body, &self.source_url)?;
        let mut report = ImportReport {
            metadata_updated: self.update_metadata(&source, &body).await?,
            ..ImportReport::default()
        };

        let new_entries = self.new_entries_oldest_first(&source);
        info!(
            source_url = %self.source_url,
            entries = source.entries.len(),
            new = new_entries.len(),
            "fetched source feed"
        );
        report.appended = self
            .import_entries(new_entries, &source, Placement::Append)
            .await?;
        report.older_entries_not_imported = self.older_entries_newest_first(&source).len();
        report.enclosures_left_out = self.enclosures_left_out_this_pass;
        self.unchanged_source = Some((version, report.older_entries_not_imported));
        Ok(report)
    }

    /// The source feed's body and version, or `None` if it is unchanged since `since`: a
    /// conditional `GET` when there is a version to ask about.
    async fn download_source_if_changed(
        &self,
        since: Option<&SourceVersion>,
    ) -> Result<Option<(Vec<u8>, SourceVersion)>, ImportError> {
        let mut request = self.http.get(&self.source_url);
        if let Some(since) = since {
            if let Some(etag) = &since.etag {
                request = request.header(reqwest::header::IF_NONE_MATCH, etag);
            }
            if let Some(last_modified) = &since.last_modified {
                request = request.header(reqwest::header::IF_MODIFIED_SINCE, last_modified);
            }
        }
        let download_error = |source| download_error(&self.source_url, source);
        let response = request.send().await.map_err(download_error)?;
        if response.status() == reqwest::StatusCode::NOT_MODIFIED && since.is_some() {
            return Ok(None);
        }
        let response = response.error_for_status().map_err(download_error)?;
        let version = SourceVersion::of(&response);
        let body = response.bytes().await.map_err(download_error)?.to_vec();
        Ok(Some((body, version)))
    }

    /// Fetch the source feed once and import up to `max_entries` of the entries older than the
    /// oldest one imported, the newest of them first, each before the feed's oldest item. See the
    /// [crate docs](crate). Imports nothing into a feed with no imported entry: that is
    /// [`RssImporter::import_once`]'s first import.
    ///
    /// # Errors
    /// As [`RssImporter::import_once`]: the entries before the error stay imported, so the next
    /// call carries on from the one that failed. [`hyperrss::FeedError::NoPositionBeforeOldest`]
    /// (in [`ImportError::Feed`]) for a feed written before feeds took prepends.
    pub async fn import_older(&mut self, max_entries: usize) -> Result<ImportReport, ImportError> {
        self.start_pass();
        // What the source's version stood for changes here, so the next check fetches in full.
        self.unchanged_source = None;
        let body = self.download(&self.source_url).await?;
        let source = parse_source_feed(&body, &self.source_url)?;
        let mut older_entries = self.older_entries_newest_first(&source);
        let older_entry_count = older_entries.len();
        older_entries.truncate(max_entries);
        info!(
            source_url = %self.source_url,
            older = older_entry_count,
            importing = older_entries.len(),
            "importing older entries"
        );
        let prepended = self
            .import_entries(older_entries, &source, Placement::Prepend)
            .await?;
        Ok(ImportReport {
            older_entries_not_imported: older_entry_count - prepended.len(),
            enclosures_left_out: self.enclosures_left_out_this_pass,
            prepended,
            ..ImportReport::default()
        })
    }

    /// Make an item of each of `entries`, in turn, and put it in the feed by `placement`,
    /// reporting progress as it goes. Returns the items' keys, in the order put.
    async fn import_entries(
        &mut self,
        entries: Vec<(String, &Entry)>,
        source: &SourceFeed,
        placement: Placement,
    ) -> Result<Vec<ItemKey>, ImportError> {
        self.progress = ImportProgress {
            entries_to_import: entries.len(),
            ..ImportProgress::default()
        };
        self.report_progress();
        let mut keys = Vec::with_capacity(entries.len());
        for (source_id, entry) in entries {
            self.progress.current_entry_title =
                entry.title.as_ref().map(|text| text.content.clone());
            self.report_progress();
            let item = self
                .item_from_entry(source_id.clone(), entry, &source.feed_type)
                .await?;
            match placement {
                Placement::Append => self.peer.feed().append(&item).await?,
                Placement::Prepend => self.peer.feed().prepend(&item).await?,
            }
            self.imported_source_ids.insert(source_id);
            keys.push(item.key());
            self.progress.entries_imported += 1;
            self.progress.current_entry_title = None;
            self.report_progress();
        }
        Ok(keys)
    }

    async fn download(&self, url: &str) -> Result<Vec<u8>, ImportError> {
        Ok(self.download_with_content_type(url).await?.0)
    }

    /// The body at `url`, and the `Content-Type` the server sent with it.
    async fn download_with_content_type(
        &self,
        url: &str,
    ) -> Result<(Vec<u8>, Option<String>), ImportError> {
        download_with_content_type(&self.http, url).await
    }

    /// Set the feed's metadata from `source`, unless it is already that. Returns whether it
    /// changed.
    async fn update_metadata(
        &mut self,
        source: &SourceFeed,
        source_body: &[u8],
    ) -> Result<bool, ImportError> {
        let image = match feed_image_url(source, source_body, &self.source_url) {
            Some(url) => self.store_file_if_downloadable(&url).await?,
            None => None,
        };
        let data = RssFeedMetadata {
            title: source.title.as_ref().map(|text| text.content.clone()),
            description: source.description.as_ref().map(|text| text.content.clone()),
            link: source.links.first().map(|link| link.href.clone()),
            image,
        };
        let current_metadata = self.peer.feed().metadata().await?;
        let metadata = Metadata::new(
            Kind::new(RSS_FEED_KIND, RSS_FEED_KIND_VERSION),
            serde_json::to_value(&data)?,
        );
        if current_metadata.as_ref() == Some(&metadata) {
            return Ok(false);
        }
        self.peer.feed().set_metadata(&metadata).await?;
        Ok(true)
    }

    /// The entries to import, with their source ids, oldest first. See the [crate docs](crate).
    fn new_entries_oldest_first<'source>(
        &self,
        source: &'source SourceFeed,
    ) -> Vec<(String, &'source Entry)> {
        let mut new_entries: Vec<(String, &Entry)> = Vec::new();
        for entry in entries_newest_first(source) {
            let Some(source_id) = source_id(entry) else {
                warn!("skipping an entry with no guid, link, title or content to identify it by");
                continue;
            };
            if self.imported_source_ids.contains(&source_id) {
                break;
            }
            new_entries.push((source_id, entry));
        }
        if let Some(max_initial_items) = self.options.max_initial_items
            && self.imported_source_ids.is_empty()
        {
            new_entries.truncate(max_initial_items);
        }
        new_entries.reverse();
        new_entries
    }

    /// The entries older than the oldest one imported, with their source ids, newest first: those
    /// after the last imported one in [`entries_newest_first`] order. None while nothing is
    /// imported.
    fn older_entries_newest_first<'source>(
        &self,
        source: &'source SourceFeed,
    ) -> Vec<(String, &'source Entry)> {
        let identified: Vec<(String, &Entry)> = entries_newest_first(source)
            .into_iter()
            .filter_map(|entry| Some((source_id(entry)?, entry)))
            .collect();
        let Some(oldest_imported) = identified
            .iter()
            .rposition(|(source_id, _)| self.imported_source_ids.contains(source_id))
        else {
            return Vec::new();
        };
        identified.into_iter().skip(oldest_imported + 1).collect()
    }

    async fn item_from_entry(
        &mut self,
        source_id: String,
        entry: &Entry,
        source_feed_type: &FeedType,
    ) -> Result<FeedItem, ImportError> {
        let mut stored_enclosures = Vec::new();
        for enclosure in enclosures(entry, source_feed_type) {
            let url = enclosure.url.clone();
            match self
                .store_enclosure(enclosure.url, enclosure.declared_content_type)
                .await
            {
                Ok(blob_key) => {
                    self.failed_enclosure_passes_by_url.remove(&url);
                    stored_enclosures.push(blob_key);
                }
                Err(ImportError::Download { url, source }) => {
                    self.progress.file_bytes_downloaded = 0;
                    self.progress.file_bytes_expected = None;
                    let failed_passes = self
                        .failed_enclosure_passes_by_url
                        .entry(url.clone())
                        .or_insert(0);
                    *failed_passes += 1;
                    let gone = source.status().is_some_and(|status| {
                        matches!(
                            status,
                            reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::GONE
                        )
                    });
                    if !gone && *failed_passes < ENCLOSURE_DOWNLOAD_ATTEMPTS {
                        return Err(ImportError::Download { url, source });
                    }
                    warn!(
                        %url,
                        error = %source,
                        failed_passes = *failed_passes,
                        "leaving out an enclosure that cannot be downloaded"
                    );
                    self.failed_enclosure_passes_by_url.remove(&url);
                    self.enclosures_left_out_this_pass += 1;
                }
                Err(error) => return Err(error),
            }
        }
        let image = match entry_image_url(entry) {
            Some(url) => self.store_file_if_downloadable(&url).await?,
            None => None,
        };
        let summary = match &entry.summary {
            Some(text) => Some(self.store_media_in_html(&text.content).await?),
            None => None,
        };
        let content = match entry
            .content
            .as_ref()
            .and_then(|content| content.body.as_ref())
        {
            Some(body) => Some(self.store_media_in_html(body).await?),
            None => None,
        };
        let metadata = RssItemMetadata {
            title: entry.title.as_ref().map(|text| text.content.clone()),
            published: entry.published.as_ref().map(rfc3339_utc),
        };
        let data = RssItemData {
            source_id,
            link: entry.links.first().map(|link| link.href.clone()),
            summary,
            content,
            enclosures: stored_enclosures,
            image,
            duration_seconds: entry
                .media
                .iter()
                .find_map(|media| media.duration)
                .map(|duration| duration.as_secs()),
        };
        Ok(FeedItem::new(
            Metadata::new(
                Kind::new(RSS_ITEM_KIND, RSS_ITEM_KIND_VERSION),
                serde_json::to_value(&metadata)?,
            ),
            serde_json::to_value(&data)?,
        ))
    }

    /// Download the enclosure at `url` into the keyed blobs, unless the same bytes are already
    /// there, with `declared_content_type` if the source feed gave one.
    async fn store_enclosure(
        &mut self,
        url: String,
        declared_content_type: Option<String>,
    ) -> Result<BlobKey, ImportError> {
        if let Some(blob_key) = self.blob_keys_by_url_this_pass.get(&url) {
            return Ok(blob_key.clone());
        }
        let download = self.download_to_file(&url).await?;
        let outcome = self
            .peer
            .keyed_blobs()
            .put_reader(
                download.blob_key,
                download.file.compat(),
                Some(
                    FileMetadata {
                        content_type: declared_content_type.or(download.content_type),
                    }
                    .into_metadata(),
                ),
            )
            .await?;
        debug!(
            %url,
            blob_key = %outcome.blob_key,
            bytes = download.byte_length,
            newly_stored = outcome.newly_stored,
            "stored enclosure"
        );
        self.blob_keys_by_url_this_pass
            .insert(url, outcome.blob_key.clone());
        Ok(outcome.blob_key)
    }

    /// Download `url` to an anonymous file in [`ImportOptions::download_dir`], working out its key
    /// and reporting the bytes as they arrive. Returns it with the file read from its start.
    async fn download_to_file(&mut self, url: &str) -> Result<Download, ImportError> {
        let (mut response, content_type) = start_download(&self.http, url).await?;
        let save_error = |source| ImportError::SaveDownload {
            url: url.to_string(),
            download_dir: self.options.download_dir.clone(),
            source,
        };
        let mut file = tokio::fs::File::from_std(
            tempfile::tempfile_in(&self.options.download_dir).map_err(save_error)?,
        );
        self.progress.file_bytes_expected = response.content_length();
        self.progress.file_bytes_downloaded = 0;
        self.report_progress();
        let mut hasher = BlobHasher::default();
        let mut byte_length = 0;
        let mut reported_at_bytes = 0;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|source| download_error(url, source))?
        {
            hasher.update(&chunk);
            file.write_all(&chunk).await.map_err(save_error)?;
            byte_length += chunk.len() as u64;
            self.progress.file_bytes_downloaded = byte_length;
            if byte_length - reported_at_bytes >= PROGRESS_REPORT_BYTES {
                reported_at_bytes = byte_length;
                self.report_progress();
            }
        }
        file.flush().await.map_err(save_error)?;
        file.seek(std::io::SeekFrom::Start(0))
            .await
            .map_err(save_error)?;
        self.progress.file_bytes_downloaded = 0;
        self.progress.file_bytes_expected = None;
        Ok(Download {
            file,
            blob_key: hasher.finish(),
            byte_length,
            content_type,
        })
    }

    /// Download the file at `url` into the keyed blobs. A failed download is logged and gives
    /// `None`, unlike an enclosure's: an image is decoration, and one on a dead host should not
    /// hold back its entry forever.
    async fn store_file_if_downloadable(
        &mut self,
        url: &str,
    ) -> Result<Option<BlobKey>, ImportError> {
        if let Some(blob_key) = self.blob_keys_by_url_this_pass.get(url) {
            return Ok(Some(blob_key.clone()));
        }
        match self.download_with_content_type(url).await {
            Ok((bytes, content_type)) => Ok(Some(
                self.store_file(url.to_string(), content_type, &bytes)
                    .await?,
            )),
            Err(e) => {
                warn!(%url, error = %e, "could not download a file, leaving it out");
                Ok(None)
            }
        }
    }

    /// Store `bytes`, downloaded from `url`, unless they are already there.
    async fn store_file(
        &mut self,
        url: String,
        content_type: Option<String>,
        bytes: &[u8],
    ) -> Result<BlobKey, ImportError> {
        let outcome = self
            .peer
            .keyed_blobs()
            .put(bytes, Some(FileMetadata { content_type }.into_metadata()))
            .await?;
        debug!(
            %url,
            blob_key = %outcome.blob_key,
            bytes = bytes.len(),
            newly_stored = outcome.newly_stored,
            "stored file"
        );
        self.blob_keys_by_url_this_pass
            .insert(url, outcome.blob_key.clone());
        Ok(outcome.blob_key)
    }

    /// `html` with each media file it embeds stored, and its URL replaced by the file's blob
    /// reference. A URL that is not `http` or `https`, or that could not be downloaded, is left as
    /// it was.
    async fn store_media_in_html(&mut self, html: &str) -> Result<String, ImportError> {
        let mut references_by_written_url = HashMap::new();
        for written_url in media_urls_in_html(html)? {
            let Some(url) = self.http_url_in_entry_html(&written_url) else {
                continue;
            };
            if let Some(blob_key) = self.store_file_if_downloadable(&url).await? {
                references_by_written_url.insert(written_url, blob_key.to_reference());
            }
        }
        if references_by_written_url.is_empty() {
            return Ok(html.to_string());
        }
        Ok(rewrite_media_urls_in_html(html, |written_url| {
            references_by_written_url.get(written_url).cloned()
        })?)
    }

    /// The absolute URL a media URL written in an entry's HTML points at, if it is `http` or
    /// `https`. Relative URLs are resolved against the source feed's URL.
    fn http_url_in_entry_html(&self, written_url: &str) -> Option<String> {
        let url = reqwest::Url::parse(&self.source_url)
            .and_then(|base| base.join(&decode_html_attribute(written_url)))
            .ok()?;
        matches!(url.scheme(), "http" | "https").then(|| url.into())
    }
}

/// The URL of `entry`'s own image: the first thumbnail of its media, which is where `feed-rs` puts
/// `<itunes:image>` and `<media:thumbnail>`, otherwise its first image in `<media:content>` (how
/// WordPress and others give a post's featured image).
fn entry_image_url(entry: &Entry) -> Option<String> {
    let first_thumbnail = entry
        .media
        .iter()
        .flat_map(|media| &media.thumbnails)
        .map(|thumbnail| thumbnail.image.uri.clone())
        .next();
    first_thumbnail.or_else(|| {
        entry
            .media
            .iter()
            .flat_map(|media| &media.content)
            .filter(|content| is_image(content))
            .find_map(|content| content.url.as_ref().map(ToString::to_string))
    })
}

/// The namespace of `<itunes:...>` elements.
const ITUNES_NAMESPACE: &str = "http://www.itunes.com/dtds/podcast-1.0.dtd";

/// The `href` of the channel's own `<itunes:image>`, resolved against `source_url`, read from the
/// raw feed. `feed-rs` gives one feed image, and when a channel has both, the plain RSS `<image>`
/// wins: RSS 2.0 caps that at 144x400 px, while Apple requires `<itunes:image>` to be square
/// artwork of 1400 to 3000 px, which podcast apps want. Matched by namespace, not prefix. `None`
/// if there is none before the first item, or the feed cannot be read this way (such as a non-UTF-8
/// feed, which `feed-rs` decodes but this does not).
fn channel_itunes_image_url(source_body: &[u8], source_url: &str) -> Option<String> {
    let mut reader = quick_xml::NsReader::from_reader(source_body);
    loop {
        let (namespace, event) = match reader.read_resolved_event() {
            Ok(resolved) => resolved,
            Err(e) => {
                debug!(error = %e, "could not read the source feed for <itunes:image>");
                return None;
            }
        };
        let element = match &event {
            Event::Start(element) | Event::Empty(element) => element,
            Event::Eof => return None,
            _ => continue,
        };
        let local_name = element.local_name().into_inner();
        // Item elements come after the channel's own, and their <itunes:image> is the episode's.
        if matches!(local_name, "item" | "entry") {
            return None;
        }
        let is_itunes =
            matches!(namespace, ResolveResult::Bound(Namespace(uri)) if uri == ITUNES_NAMESPACE);
        if is_itunes && local_name == "image" {
            let href = element
                .try_get_attribute("href")
                .ok()??
                .normalized_value(XmlVersion::Implicit1_0)
                .ok()?;
            return reqwest::Url::parse(source_url)
                .and_then(|base| base.join(href.trim()))
                .map(String::from)
                .ok();
        }
    }
}

/// Check that `peer`'s feed is one this importer may write to: one with no feed kind yet, or of
/// [`RSS_FEED_KIND`] at a version this crate knows.
async fn check_feed_kind(peer: &Peer) -> Result<(), ImportError> {
    let Some(metadata) = peer.feed().metadata().await? else {
        return Ok(());
    };
    let kind = metadata.kind;
    if kind.name != RSS_FEED_KIND {
        return Err(ImportError::WrongFeedKind { found: kind });
    }
    if kind.version > RSS_FEED_KIND_VERSION {
        return Err(ImportError::UnsupportedKindVersion { kind });
    }
    Ok(())
}

/// The [`RssItemData::source_id`] of every RSS item in `peer`'s feed. Items of other kinds are
/// skipped: the schema leaves those to each reader, and this one only needs its own.
async fn imported_source_ids(peer: &Peer) -> Result<HashSet<String>, ImportError> {
    let mut source_ids = HashSet::new();
    let mut items = Box::pin(peer.feed().oldest_first().await?);
    while let Some(item) = items.next().await {
        let item = item?;
        if item.metadata.kind.name != RSS_ITEM_KIND {
            continue;
        }
        // A newer importer wrote it, in a shape this one cannot read. Reading it as this version
        // would misread it, and skipping it would import its entry again.
        if item.metadata.kind.version > RSS_ITEM_KIND_VERSION {
            return Err(ImportError::UnsupportedKindVersion {
                kind: item.metadata.kind,
            });
        }
        let data: RssItemData = serde_json::from_value(item.data.clone()).map_err(|source| {
            ImportError::InvalidStoredItem {
                key: item.key(),
                source,
            }
        })?;
        source_ids.insert(data.source_id);
    }
    Ok(source_ids)
}

/// Parse `body`, giving entries without an id one derived from their link and title, or from
/// `source_url` and their title. Entries with neither get an empty id, filled in from their
/// content by [`source_id`]. This replaces `feed-rs`'s own fallback, whose last resort is a random
/// id, which would make such an entry look new on every poll.
fn parse_source_feed(body: &[u8], source_url: &str) -> Result<SourceFeed, ImportError> {
    let parser = feed_rs::parser::Builder::new()
        .base_uri(Some(source_url))
        .id_generator(id_from_link_or_title)
        .build();
    Ok(parser.parse(body)?)
}

fn id_from_link_or_title(links: &[Link], title: &Option<Text>, source_url: Option<&str>) -> String {
    let title = title.as_ref().map(|text| text.content.as_str());
    match (links.first(), title, source_url) {
        (Some(link), _, _) => hash_of(&["link", &link.href, title.unwrap_or_default()]),
        (None, Some(title), Some(source_url)) => hash_of(&["title", source_url, title]),
        _ => String::new(),
    }
}

/// The entry's id, or for an entry [`parse_source_feed`] could not give one, a hash of its
/// content. `None` for an entry with nothing at all to identify it by.
fn source_id(entry: &Entry) -> Option<String> {
    if !entry.id.is_empty() {
        return Some(entry.id.clone());
    }
    let summary = entry.summary.as_ref().map(|text| text.content.as_str());
    let content = entry
        .content
        .as_ref()
        .and_then(|content| content.body.as_deref());
    let published = entry.published.as_ref().map(rfc3339_utc);
    let enclosures = media_content_urls_for_source_id(entry);
    let parts = [
        summary.unwrap_or_default(),
        content.unwrap_or_default(),
        published.as_deref().unwrap_or_default(),
        &enclosures.join("\n"),
    ];
    if parts.iter().all(|part| part.is_empty()) {
        return None;
    }
    Some(hash_of(&[&["content"], &parts[..]].concat()))
}

/// Lowercase hex SHA-256 of `parts`, each length-prefixed so that no two lists of parts collide.
fn hash_of(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    data_encoding::HEXLOWER.encode(&hasher.finalize())
}

/// `date` as RFC 3339 in UTC, exactly as chrono's `DateTime<Utc>::to_rfc3339` writes it
/// (`2025-01-02T03:04:05+00:00`, fractional seconds only when present). That is what `feed-rs` 2
/// gave and what stored items hold; it also goes into [`source_id`]'s hash for entries without an
/// id, so another format would make those entries look new and import them again.
fn rfc3339_utc(date: &jiff::ZonedDateTime) -> String {
    let timestamp = date.timestamp();
    // jiff gives a negative sub-second part for dates before 1970; chrono wants it in 0..1e9.
    let (mut seconds, mut nanoseconds) = (timestamp.as_second(), timestamp.subsec_nanosecond());
    if nanoseconds < 0 {
        seconds -= 1;
        nanoseconds += 1_000_000_000;
    }
    chrono::DateTime::<chrono::Utc>::from_timestamp(seconds, nanoseconds as u32)
        .expect("jiff's range of years, -9999 to 9999, is within chrono's")
        .to_rfc3339()
}

/// `source`'s entries, newest first: by published date when every entry has one, otherwise as the
/// source lists them.
fn entries_newest_first(source: &SourceFeed) -> Vec<&Entry> {
    let mut entries: Vec<&Entry> = source.entries.iter().collect();
    if entries.iter().all(|entry| entry.published.is_some()) {
        entries.sort_by_key(|entry| {
            std::cmp::Reverse(entry.published.as_ref().map(jiff::ZonedDateTime::timestamp))
        });
    }
    entries
}

/// One of an entry's enclosures, as [`enclosures`] found it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Enclosure {
    url: String,
    /// The MIME type the source declares, if any.
    declared_content_type: Option<String>,
    /// The size in bytes the source declares, if any.
    declared_bytes: Option<u64>,
}

/// Each of `entry`'s enclosures, each URL once: RSS
/// `<enclosure>`s and Media RSS content, which `feed-rs` puts in `entry.media`, then Atom
/// `rel="enclosure"` links and JSON Feed attachments, which it leaves in `entry.links`. `feed-rs`
/// gives an attachment no `rel`, only a type, which a JSON Feed item's other links lack; an Atom
/// link can have a type whatever its `rel`, hence `source_feed_type`. Many
/// podcast feeds list every episode both as an `<enclosure>` and as `<media:content>`. Images are
/// left out: they are the entry's image (see [`entry_image_url`]), not something to play.
fn enclosures(entry: &Entry, source_feed_type: &FeedType) -> Vec<Enclosure> {
    let from_media = entry
        .media
        .iter()
        .flat_map(|media| &media.content)
        .filter(|content| !is_image(content))
        .filter_map(|content| {
            Some(Enclosure {
                url: content.url.as_ref()?.to_string(),
                declared_content_type: content.content_type.as_ref().map(ToString::to_string),
                declared_bytes: content.size,
            })
        });
    let from_links = entry
        .links
        .iter()
        .filter(|link| match source_feed_type {
            FeedType::JSON => link.media_type.is_some(),
            _ => link.rel.as_deref() == Some("enclosure"),
        })
        .map(|link| Enclosure {
            url: link.href.clone(),
            declared_content_type: link.media_type.clone(),
            declared_bytes: link.length,
        });
    let mut seen_urls = HashSet::new();
    from_media
        .chain(from_links)
        .filter(|enclosure| seen_urls.insert(enclosure.url.clone()))
        .collect()
}

/// Whether `content` is an image: by its declared type, or for one without a type, by the URL's
/// file extension. `feed-rs` does not keep Media RSS's `medium="image"`.
fn is_image(content: &MediaContent) -> bool {
    if let Some(content_type) = &content.content_type {
        return content_type.to_string().starts_with("image/");
    }
    let Some(url) = &content.url else {
        return false;
    };
    let extension = url
        .path()
        .rsplit_once('.')
        .map(|(_, extension)| extension.to_ascii_lowercase());
    matches!(
        extension.as_deref(),
        Some("jpg" | "jpeg" | "png" | "gif" | "webp" | "avif" | "svg")
    )
}

/// Every URL in `entry.media`'s content, each once, as [`enclosures`] gave them before it left
/// out images and added links. Part of [`source_id`]'s hash for entries without an id, so it must
/// not change: a different list would make those entries look new and import them again.
fn media_content_urls_for_source_id(entry: &Entry) -> Vec<String> {
    let mut seen_urls = HashSet::new();
    entry
        .media
        .iter()
        .flat_map(|media| &media.content)
        .filter_map(|content| content.url.as_ref().map(ToString::to_string))
        .filter(|url| seen_urls.insert(url.clone()))
        .collect()
}

#[cfg(test)]
mod test {
    use super::*;

    fn parse(xml: &str) -> SourceFeed {
        parse_source_feed(xml.as_bytes(), "https://example.com/feed.xml").unwrap()
    }

    const NO_IDS: &str = r#"<?xml version="1.0"?><rss version="2.0"><channel><title>T</title>
        <item><title>no guid</title><link>https://example.com/2</link></item>
        <item><title>title only</title></item>
        <item><description>content only</description></item>
        <item></item>
        </channel></rss>"#;

    /// `feed-rs`'s own last resort is a random id, so an entry would look new on every poll.
    #[test]
    fn entries_without_a_guid_get_the_same_id_on_every_parse() {
        let ids = |feed: &SourceFeed| -> Vec<Option<String>> {
            feed.entries.iter().map(source_id).collect()
        };
        let (first, second) = (parse(NO_IDS), parse(NO_IDS));
        assert_eq!(ids(&first), ids(&second));
        let ids = ids(&first);
        assert!(ids[..3].iter().all(Option::is_some), "{ids:?}");
        assert_eq!(ids[3], None, "an empty entry has nothing to identify it by");
    }

    #[test]
    fn a_guid_is_used_as_the_source_id() {
        let feed = parse(
            r#"<rss version="2.0"><channel><title>T</title>
            <item><title>x</title><guid>abc-123</guid></item></channel></rss>"#,
        );
        assert_eq!(source_id(&feed.entries[0]).as_deref(), Some("abc-123"));
    }

    #[test]
    fn entries_with_dates_are_put_newest_first_whatever_the_document_order() {
        let feed = parse(
            r#"<rss version="2.0"><channel><title>T</title>
            <item><guid>old</guid><pubDate>Mon, 01 Jan 2024 00:00:00 GMT</pubDate></item>
            <item><guid>new</guid><pubDate>Wed, 01 Jan 2025 00:00:00 GMT</pubDate></item>
            </channel></rss>"#,
        );
        let ids: Vec<&str> = entries_newest_first(&feed)
            .iter()
            .map(|entry| entry.id.as_str())
            .collect();
        assert_eq!(ids, ["new", "old"]);
    }

    /// Stored dates, and the hash in [`source_id`] for entries without an id, depend on this
    /// exact format, which is what `feed-rs` 2 and chrono gave.
    #[test]
    fn published_dates_are_written_as_before_the_feed_rs_3_upgrade() {
        let feed = parse(
            r#"<rss version="2.0"><channel><title>T</title>
            <item><guid>a</guid><pubDate>Wed, 01 Jan 2025 00:00:00 GMT</pubDate></item>
            <item><guid>b</guid><pubDate>Wed, 01 Jan 2025 05:30:00 +0530</pubDate></item>
            </channel></rss>"#,
        );
        let published: Vec<String> = feed
            .entries
            .iter()
            .map(|entry| rfc3339_utc(entry.published.as_ref().unwrap()))
            .collect();
        assert_eq!(
            published,
            ["2025-01-01T00:00:00+00:00", "2025-01-01T00:00:00+00:00"]
        );

        let fractional: jiff::ZonedDateTime = "2025-01-01T00:00:00.25Z[UTC]".parse().unwrap();
        assert_eq!(rfc3339_utc(&fractional), "2025-01-01T00:00:00.250+00:00");
        let before_1970: jiff::ZonedDateTime = "1969-12-31T23:59:59.5Z[UTC]".parse().unwrap();
        assert_eq!(rfc3339_utc(&before_1970), "1969-12-31T23:59:59.500+00:00");
    }

    const PODCAST_ARTWORK_FEED: &str = r#"<?xml version="1.0"?>
        <rss version="2.0" xmlns:it="http://www.itunes.com/dtds/podcast-1.0.dtd"><channel>
        <title>T</title>
        <image><url>https://example.com/logo-144.png</url><title>T</title><link>https://e.com</link></image>
        <it:image href="artwork/square-3000.jpg"/>
        <item><guid>a</guid><it:image href="https://example.com/episode.jpg"/></item>
        </channel></rss>"#;

    /// Matched by namespace (this feed binds it to `it:`), and resolved against the feed's URL.
    #[test]
    fn the_channels_itunes_image_is_preferred_to_its_rss_image() {
        assert_eq!(
            parse(PODCAST_ARTWORK_FEED)
                .logo
                .map(|logo| logo.uri)
                .as_deref(),
            Some("https://example.com/logo-144.png"),
            "what feed-rs picks, which is why this lookup exists"
        );
        assert_eq!(
            channel_itunes_image_url(
                PODCAST_ARTWORK_FEED.as_bytes(),
                "https://example.com/feed.xml"
            )
            .as_deref(),
            Some("https://example.com/artwork/square-3000.jpg")
        );
    }

    #[test]
    fn an_episodes_itunes_image_is_not_the_channels() {
        let only_an_episode_image = r#"<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd">
            <channel><title>T</title>
            <item><guid>a</guid><itunes:image href="https://example.com/episode.jpg"/></item>
            </channel></rss>"#;
        assert_eq!(
            channel_itunes_image_url(
                only_an_episode_image.as_bytes(),
                "https://example.com/feed.xml"
            ),
            None
        );
        assert_eq!(
            channel_itunes_image_url(b"not xml <<<", "https://example.com/feed.xml"),
            None
        );
    }

    const MEDIA_CONTENT_IMAGE_FEED: &str = r#"<rss version="2.0" xmlns:media="http://search.yahoo.com/mrss/">
        <channel><title>T</title><item><guid>a</guid>
        <media:content url="https://example.com/featured.jpg" medium="image" type="image/jpeg"/>
        <media:content url="https://example.com/untyped.png"/>
        <enclosure url="https://example.com/a.mp3" length="3" type="audio/mpeg"/>
        </item></channel></rss>"#;

    /// WordPress gives a post's featured image as `<media:content medium="image">`.
    #[test]
    fn media_content_images_are_the_entrys_image_not_enclosures() {
        let feed = parse(MEDIA_CONTENT_IMAGE_FEED);
        let entry = &feed.entries[0];
        let enclosure_urls: Vec<String> = enclosures(entry, &feed.feed_type)
            .into_iter()
            .map(|enclosure| enclosure.url)
            .collect();
        assert_eq!(enclosure_urls, ["https://example.com/a.mp3"]);
        assert_eq!(
            entry_image_url(entry).as_deref(),
            Some("https://example.com/featured.jpg")
        );
    }

    /// Part of `source_id`'s hash for entries without an id: images stay in it, and links stay out.
    #[test]
    fn the_urls_hashed_into_a_source_id_are_unchanged() {
        let feed = parse(MEDIA_CONTENT_IMAGE_FEED);
        assert_eq!(
            media_content_urls_for_source_id(&feed.entries[0]),
            [
                "https://example.com/featured.jpg",
                "https://example.com/untyped.png",
                "https://example.com/a.mp3"
            ]
        );
    }

    #[test]
    fn atom_and_json_feed_enclosures_are_found() {
        let atom = parse(
            r#"<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom"><title>A</title><id>x</id>
            <updated>2025-01-01T00:00:00Z</updated><entry><id>e</id><title>E</title>
            <updated>2025-01-01T00:00:00Z</updated>
            <link rel="alternate" href="https://example.com/post"/>
            <link rel="enclosure" href="https://example.com/e.mp3" type="audio/mpeg" length="1"/>
            </entry></feed>"#,
        );
        assert_eq!(
            enclosures(&atom.entries[0], &atom.feed_type),
            [Enclosure {
                url: "https://example.com/e.mp3".to_string(),
                declared_content_type: Some("audio/mpeg".to_string()),
                declared_bytes: Some(1),
            }]
        );
        let json_feed = parse(
            r#"{"version": "https://jsonfeed.org/version/1.1", "title": "J", "items": [{"id": "1",
            "content_text": "x", "attachments": [{"url": "https://example.com/j.mp3", "mime_type": "audio/mpeg"}]}]}"#,
        );
        assert_eq!(
            enclosures(&json_feed.entries[0], &json_feed.feed_type),
            [Enclosure {
                url: "https://example.com/j.mp3".to_string(),
                declared_content_type: Some("audio/mpeg".to_string()),
                declared_bytes: None,
            }]
        );
    }

    /// Seen on a real podcast feed (Skeptoid): without this, every episode is downloaded twice.
    #[test]
    fn an_enclosure_also_listed_as_media_content_is_found_once() {
        let feed = parse(
            r#"<rss version="2.0" xmlns:media="http://search.yahoo.com/mrss/"><channel>
            <title>T</title><item><guid>a</guid>
            <enclosure url="https://example.com/a.mp3" length="3" type="audio/mpeg"/>
            <media:content url="https://example.com/a.mp3" fileSize="3" type="audio/mpeg"/>
            </item></channel></rss>"#,
        );
        let urls: Vec<String> = enclosures(&feed.entries[0], &feed.feed_type)
            .into_iter()
            .map(|enclosure| enclosure.url)
            .collect();
        assert_eq!(urls, ["https://example.com/a.mp3"]);
    }

    /// Images are not media files; a size the source leaves out makes the entry's total unknown.
    #[test]
    fn a_preview_counts_media_files_and_their_declared_sizes() {
        let rss = br#"<?xml version="1.0"?>
<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"><channel>
  <title>A podcast</title><link>https://example.com/</link><description>Episodes</description>
  <item><guid>3</guid><title>No sizes</title><pubDate>Wed, 03 Jan 2024 00:00:00 GMT</pubDate>
    <enclosure url="https://example.com/3.mp3" type="audio/mpeg"/></item>
  <item><guid>1</guid><title>Text only</title><pubDate>Mon, 01 Jan 2024 00:00:00 GMT</pubDate></item>
  <item><guid>2</guid><title>Audio and a cover</title><pubDate>Tue, 02 Jan 2024 00:00:00 GMT</pubDate>
    <itunes:duration>1:02:03</itunes:duration>
    <enclosure url="https://example.com/2.mp3" type="audio/mpeg" length="1000"/>
    <enclosure url="https://example.com/2.jpg" type="image/jpeg" length="50"/></item>
</channel></rss>"#;
        let preview = preview_of_source_body(rss, "https://example.com/feed.xml").unwrap();
        assert_eq!(preview.title.as_deref(), Some("A podcast"));
        let summary: Vec<_> = preview
            .entries
            .iter()
            .map(|entry| {
                (
                    entry.title.as_deref().unwrap(),
                    entry.media_files,
                    entry.declared_media_bytes,
                    entry.duration_seconds,
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                ("No sizes", 1, None, None),
                ("Audio and a cover", 1, Some(1000), Some(3723)),
                ("Text only", 0, Some(0), None),
            ],
            "newest first, as an import takes them"
        );
    }

    #[test]
    fn rss_enclosures_are_found() {
        let feed = parse(
            r#"<rss version="2.0"><channel><title>T</title><item><guid>a</guid>
            <enclosure url="https://example.com/a.mp3" length="3" type="audio/mpeg"/>
            </item></channel></rss>"#,
        );
        assert_eq!(
            enclosures(&feed.entries[0], &feed.feed_type),
            [Enclosure {
                url: "https://example.com/a.mp3".to_string(),
                declared_content_type: Some("audio/mpeg".to_string()),
                declared_bytes: Some(3),
            }]
        );
    }
}
