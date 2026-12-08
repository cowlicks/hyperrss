//! Serve an [`Aggregator`]'s feeds over HTTP: as plain RSS for existing podcast and feed apps, and
//! through a JSON API for an application managing the followed feeds. Built on
//! `hyperrss-aggregator`, which does the following and has no HTTP of its own. This crate's
//! binary is the standalone `hyperrss-aggregator`.
//!
//! Each `hyperrss/rss-feed` feed is served as an RSS 2.0 document whose file URLs (enclosures,
//! images, and media embedded in items' HTML) point back at this server, which streams them from
//! the peer-to-peer network with HTTP Range support, so players can seek:
//!
//! - `GET /`: the followed feeds and their RSS URLs, as plain text. Only in [`router`].
//! - `GET /feeds/{feed_id}/rss.xml`: a feed as RSS 2.0 ([`rss_document`]), with its own URL as
//!   `Content-Location`. Fetches the feed's newest state from its peers first, waiting up to the
//!   aggregator's update timeout; with `?update_from_peers=false` it serves only what is held,
//!   at once.
//! - `GET /feeds/{feed_id}/blobs/{blob_key}`: a file's bytes, by its blob key (its SHA-256). The
//!   feed stores blob references, `hyperrss-blob:<blob_key>`, which the RSS document turns into
//!   these URLs. What is at one of these URLs never changes.
//!
//! The JSON API:
//!
//! - `GET /api/feeds`: every followed feed's [`FeedStatus`] ([`Aggregator::feed_statuses`]), plus
//!   `rss_url` and `image_url`. Reads only what is held; updates nothing.
//! - `POST /api/feeds` with `{"feed_id": "..."}`: follow a feed ([`Aggregator::follow`]). `201` if
//!   newly followed, `200` if already, `400` if not a feed id. Body: `{"newly_followed": bool}`.
//! - `DELETE /api/feeds/{feed_id}`: unfollow a feed ([`Aggregator::unfollow`]). `204`, or `404` if
//!   not followed.
//! - `POST /api/refresh`: update every followed feed and read its newest items
//!   ([`Aggregator::refresh_all`]), then the same body as `GET /api/feeds`. Takes up to about the
//!   aggregator's open timeout plus its update and read timeouts.
//!
//! RSS imports, in [`import_routes`] only ([`RssImports`]). Errors are plain text:
//!
//! - `GET /api/imports`: every import of a followed feed and how it is going, as a list of
//!   [`ImportStatus`].
//! - `GET /api/imports/preview?source_url=https://…`: what importing that URL would bring in, as an
//!   [`ImportPreview`], so the user can decide how many entries to take. Fetches the source;
//!   creates nothing.
//! - `POST /api/imports` with [`ImportSettings`], `{"source_url": "https://…", "max_initial_items":
//!   5}`: checks that the URL is a feed, creates the feed it is imported into, and starts
//!   importing. `201` with an [`ImportStarted`], or `200` with `"newly_imported": false` if a
//!   followed feed already imports that URL.
//! - `PUT /api/imports/{feed_id}` with [`ImportSettings`]: changes an import's source URL or limit.
//!   `200` with its [`ImportStatus`]; `404` if no followed feed has that id's import, `409` if
//!   another import already has the URL.
//! - `POST /api/imports/{feed_id}/check`: check the import's source for new entries now
//!   ([`RssImports::check_now`]); nothing if it is checking already. `200` with its
//!   [`ImportStatus`], `404` if no followed feed has that id's import.
//! - `POST /api/imports/{feed_id}/older`: import older entries, those before the oldest imported
//!   one ([`RssImports::import_older`]), by a JSON body `{"max_entries": 10}`, the newest of them
//!   first, in a check that starts now. `200` with its [`ImportStatus`], `400` for 0 entries,
//!   `404` if no followed feed has that id's import.
//!
//! An [`ImportStatus`] says how the import is going (`"state"`: `importing` with its `progress`
//! once the source is fetched, `imported` with how many entries were `appended` and
//! `older_imported` and how many files were left out of them, `enclosures_left_out`, or `failed`
//! with the `error`), when it next checks (`next_check_at`), and
//! how many older entries the source has that are not imported (`older_entries_not_imported`).
//!
//! For all of them, `400` for a URL that is not http or https or a limit of 0, and `502` for a
//! source that cannot be fetched or is not a feed.
//!
//! The JSON API has no authentication: anyone who can reach the server can follow and unfollow.
//! Keep it on a loopback address (the binary's default) unless that is acceptable.
//!
//! URLs in RSS documents and the JSON API are built from the request's `Host`, so they point back
//! at whatever address the client used, unless [`ServeOptions::origin`] fixes the origin (for an
//! application serving these routes without HTTP, such as through a webview's custom scheme).
//!
//! # Embedding
//!
//! An application that serves its own pages merges [`feed_routes`] into its [`Router`]. Those
//! routes own the paths under `/feeds/` and `/api/` and nothing else, so the application keeps `/`
//! and everything outside those. [`router`] is the standalone binary's: [`feed_routes`] plus the
//! index. An application that runs [`RssImports`] (polling its driver) merges [`import_routes`]
//! too.

mod range;

use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post, put},
};
use hyperrss::{BlobKey, GetOptions, Peer};
use hyperrss_aggregator::{
    Aggregator, AggregatorError, FeedStatus, ImportPreview, ImportSettings, ImportStarted,
    ImportStatus, RssDocumentError, RssImportError, RssImports, rss_document,
};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::range::{RequestedRange, requested_range};

/// Options for serving an [`Aggregator`] over HTTP.
#[derive(Debug, Clone)]
pub struct ServeOptions {
    /// How long a request waits to read a feed's items, or to look up a file, before failing with
    /// `504 Gateway Timeout`. Defaults to 60 seconds.
    pub request_timeout: Duration,
    /// How long streaming a file waits for each block before ending the response. Defaults to 60
    /// seconds.
    pub block_timeout: Duration,
    /// The most items an RSS document holds, the newest ones. Defaults to 100.
    pub rss_item_limit: usize,
    /// The scheme and authority every URL in a response starts with, such as
    /// `hyperrss://localhost`, without a trailing slash. `None`, the default, uses
    /// `http://{Host}`, from the request.
    pub origin: Option<String>,
    /// What blob URLs start with in place of the origin, such as `http://127.0.0.1:8080/secret`,
    /// without a trailing slash: for an application that serves [`blob_routes`] somewhere of their
    /// own (under that prefix), as a desktop app does because a webview plays media only over HTTP.
    /// `None`, the default, uses the origin.
    pub blob_origin: Option<String>,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(60),
            block_timeout: Duration::from_secs(60),
            rss_item_limit: 100,
            origin: None,
            blob_origin: None,
        }
    }
}

/// What every handler gets.
#[derive(Clone)]
struct ServeState {
    aggregator: Arc<Aggregator>,
    options: Arc<ServeOptions>,
}

/// How much of a blob is read from the blob store per chunk of a response.
const BLOB_CHUNK_BYTES: u64 = 256 * 1024;

/// The standalone aggregator's routes: [`feed_routes`], plus a plain-text index at `GET /`.
/// Serve them with `axum::serve`.
pub fn router(aggregator: Arc<Aggregator>, options: ServeOptions) -> Router {
    let state = ServeState {
        aggregator,
        options: Arc::new(options),
    };
    feed_routes_with_state(state.clone())
        .merge(Router::new().route("/", get(index)).with_state(state))
}

/// Every route except the index, for an application that embeds an [`Aggregator`] and serves its
/// own pages alongside: merge it into the application's [`Router`]. It uses only paths under
/// `/feeds/` and `/api/`, which the application must leave to it. See the [crate docs](crate) for
/// each route.
pub fn feed_routes(aggregator: Arc<Aggregator>, options: ServeOptions) -> Router {
    feed_routes_with_state(ServeState {
        aggregator,
        options: Arc::new(options),
    })
}

/// Only `GET /feeds/{feed_id}/blobs/{blob_key}`, for an application that serves blobs apart from
/// the other routes (see [`ServeOptions::blob_origin`]). Also part of [`feed_routes`].
pub fn blob_routes(aggregator: Arc<Aggregator>, options: ServeOptions) -> Router {
    blob_routes_with_state(ServeState {
        aggregator,
        options: Arc::new(options),
    })
}

fn blob_routes_with_state(state: ServeState) -> Router {
    Router::new()
        .route("/feeds/{feed_id}/blobs/{blob_key}", get(blob))
        .with_state(state)
}

fn feed_routes_with_state(state: ServeState) -> Router {
    Router::new()
        .route("/feeds/{feed_id}/rss.xml", get(feed_rss))
        .route("/api/feeds", get(api_feed_statuses).post(api_follow))
        .route("/api/feeds/{feed_id}", delete(api_unfollow))
        .route("/api/refresh", post(api_refresh))
        .with_state(state.clone())
        .merge(blob_routes_with_state(state))
}

/// The RSS import routes under `/api/imports`, for an application that runs `imports`' driver.
/// See the [crate docs](crate).
pub fn import_routes(imports: RssImports) -> Router {
    Router::new()
        .route("/api/imports", get(api_imports).post(api_start_import))
        .route("/api/imports/preview", get(api_preview_import))
        .route("/api/imports/{feed_id}", put(api_update_import))
        .route("/api/imports/{feed_id}/check", post(api_check_import_now))
        .route("/api/imports/{feed_id}/older", post(api_import_older))
        .with_state(imports)
}

/// The URL of a feed's directory on this server: its RSS document and files are under it.
fn feed_base_url(options: &ServeOptions, headers: &HeaderMap, feed_id: &str) -> String {
    format!("{}/feeds/{feed_id}", origin(options, headers))
}

/// The URL a feed's blob is served at: under [`ServeOptions::blob_origin`] if set, otherwise
/// under [`feed_base_url`].
fn blob_url(
    options: &ServeOptions,
    headers: &HeaderMap,
    feed_id: &str,
    blob_key: &BlobKey,
) -> String {
    let blob_origin = match &options.blob_origin {
        Some(blob_origin) => blob_origin.clone(),
        None => origin(options, headers),
    };
    format!("{blob_origin}/feeds/{feed_id}/blobs/{blob_key}")
}

/// A failed request: a status and a plain-text explanation.
struct HttpError(StatusCode, String);

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        (self.0, self.1).into_response()
    }
}

impl From<RssDocumentError> for HttpError {
    fn from(error: RssDocumentError) -> Self {
        let status = match &error {
            RssDocumentError::NoMetadata => StatusCode::SERVICE_UNAVAILABLE,
            RssDocumentError::NotAnRssFeed(_) => StatusCode::NOT_FOUND,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self(status, error.to_string())
    }
}

impl From<RssImportError> for HttpError {
    fn from(error: RssImportError) -> Self {
        let status = match &error {
            RssImportError::NotAnHttpUrl { .. }
            | RssImportError::NoEntriesToImport
            | RssImportError::NoOlderEntriesToImport => StatusCode::BAD_REQUEST,
            RssImportError::Source {
                error: hyperrss_import::ImportError::HttpClient(_),
                ..
            } => StatusCode::INTERNAL_SERVER_ERROR,
            RssImportError::Source { .. } => StatusCode::BAD_GATEWAY,
            RssImportError::NotImported { .. } => StatusCode::NOT_FOUND,
            RssImportError::AlreadyImported { .. } => StatusCode::CONFLICT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self(status, error.to_string())
    }
}

impl From<AggregatorError> for HttpError {
    fn from(error: AggregatorError) -> Self {
        let status = match &error {
            AggregatorError::NotFollowed(_) => StatusCode::NOT_FOUND,
            AggregatorError::InvalidFeedId { .. } => StatusCode::BAD_REQUEST,
            AggregatorError::OpenFeed {
                source: hyperrss::PeerError::DiscoveryTimeout { .. },
                ..
            } => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self(status, error.to_string())
    }
}

fn internal(context: &str, error: impl std::fmt::Display) -> HttpError {
    HttpError(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("{context}: {error}"),
    )
}

/// Run `work`, failing with `504 Gateway Timeout` if it takes longer than `timeout`. Reads that
/// wait for blocks from peers would otherwise hang a request for as long as no peer has them.
async fn within<T>(
    timeout: Duration,
    what: &str,
    work: impl Future<Output = Result<T, HttpError>>,
) -> Result<T, HttpError> {
    tokio::time::timeout(timeout, work)
        .await
        .unwrap_or_else(|_| {
            Err(HttpError(
                StatusCode::GATEWAY_TIMEOUT,
                format!("timed out after {timeout:?} {what}"),
            ))
        })
}

/// [`ServeOptions::origin`], or else `http://{host}` from the request's `Host` header, so the URLs
/// in an RSS document point back at whatever address the client reached the aggregator on.
fn origin(options: &ServeOptions, headers: &HeaderMap) -> String {
    if let Some(origin) = &options.origin {
        return origin.clone();
    }
    let host = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .unwrap_or("localhost");
    format!("http://{host}")
}

async fn index(State(state): State<ServeState>, headers: HeaderMap) -> String {
    let mut text = String::from("Followed feeds, as RSS:\n\n");
    for feed_id in state.aggregator.followed_feed_ids() {
        text.push_str(&format!(
            "{}/rss.xml\n",
            feed_base_url(&state.options, &headers, &feed_id)
        ));
    }
    text
}

/// A [`FeedStatus`] in the JSON API, with the URLs a client needs.
#[derive(Serialize)]
struct FeedStatusResponse {
    #[serde(flatten)]
    status: FeedStatus,
    /// The feed as RSS, served by this aggregator.
    rss_url: String,
    /// The feed's image, if its summary has one.
    image_url: Option<String>,
}

fn feed_status_responses(
    options: &ServeOptions,
    headers: &HeaderMap,
    statuses: Vec<FeedStatus>,
) -> Vec<FeedStatusResponse> {
    statuses
        .into_iter()
        .map(|status| {
            let feed_base = feed_base_url(options, headers, &status.feed_id);
            let image_url = status
                .summary
                .as_ref()
                .and_then(|summary| summary.image.as_ref())
                .map(|image| blob_url(options, headers, &status.feed_id, image));
            FeedStatusResponse {
                rss_url: format!("{feed_base}/rss.xml"),
                image_url,
                status,
            }
        })
        .collect()
}

/// `GET /api/feeds`: every followed feed's [`FeedStatus`], from what is held.
async fn api_feed_statuses(
    State(state): State<ServeState>,
    headers: HeaderMap,
) -> Json<Vec<FeedStatusResponse>> {
    Json(feed_status_responses(
        &state.options,
        &headers,
        state.aggregator.feed_statuses().await,
    ))
}

/// `POST /api/refresh`: every followed feed updated, then its [`FeedStatus`].
async fn api_refresh(
    State(state): State<ServeState>,
    headers: HeaderMap,
) -> Json<Vec<FeedStatusResponse>> {
    Json(feed_status_responses(
        &state.options,
        &headers,
        state.aggregator.refresh_all().await,
    ))
}

/// The body of `POST /api/feeds`.
#[derive(Deserialize)]
struct FollowRequest {
    feed_id: String,
}

/// The response to `POST /api/feeds`.
#[derive(Serialize)]
struct FollowResponse {
    /// `false` if it was already followed.
    newly_followed: bool,
}

/// `POST /api/feeds` with `{"feed_id": ...}`: follow a feed. `201 Created` if newly followed,
/// `200 OK` if it already was, `400 Bad Request` if the id is not a feed id.
async fn api_follow(
    State(state): State<ServeState>,
    Json(request): Json<FollowRequest>,
) -> Result<Response, HttpError> {
    let newly_followed = state.aggregator.follow(request.feed_id.trim())?;
    let status = if newly_followed {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(FollowResponse { newly_followed })).into_response())
}

async fn api_imports(State(imports): State<RssImports>) -> Json<Vec<ImportStatus>> {
    Json(imports.statuses())
}

/// The query of `GET /api/imports/preview`.
#[derive(Debug, Deserialize)]
struct PreviewQuery {
    source_url: String,
}

async fn api_preview_import(
    State(imports): State<RssImports>,
    Query(query): Query<PreviewQuery>,
) -> Result<Json<ImportPreview>, HttpError> {
    Ok(Json(imports.preview(&query.source_url).await?))
}

async fn api_start_import(
    State(imports): State<RssImports>,
    Json(settings): Json<ImportSettings>,
) -> Result<(StatusCode, Json<ImportStarted>), HttpError> {
    let started = imports.start(settings).await?;
    let status = if started.newly_imported {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(started)))
}

async fn api_update_import(
    State(imports): State<RssImports>,
    Path(feed_id): Path<String>,
    Json(settings): Json<ImportSettings>,
) -> Result<Json<ImportStatus>, HttpError> {
    Ok(Json(imports.update(&feed_id, settings).await?))
}

async fn api_check_import_now(
    State(imports): State<RssImports>,
    Path(feed_id): Path<String>,
) -> Result<Json<ImportStatus>, HttpError> {
    Ok(Json(imports.check_now(&feed_id)?))
}

/// The body of `POST /api/imports/{feed_id}/older`.
#[derive(Debug, Deserialize)]
struct ImportOlderRequest {
    /// How many older entries to import at most.
    max_entries: usize,
}

async fn api_import_older(
    State(imports): State<RssImports>,
    Path(feed_id): Path<String>,
    Json(request): Json<ImportOlderRequest>,
) -> Result<Json<ImportStatus>, HttpError> {
    Ok(Json(imports.import_older(&feed_id, request.max_entries)?))
}

/// `DELETE /api/feeds/{feed_id}`: unfollow a feed. `204 No Content`, or `404 Not Found` if it was
/// not followed.
async fn api_unfollow(
    State(state): State<ServeState>,
    Path(feed_id): Path<String>,
) -> Result<StatusCode, HttpError> {
    if state.aggregator.unfollow(&feed_id)? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(AggregatorError::NotFollowed(feed_id).into())
    }
}

/// The query of `GET /feeds/{feed_id}/rss.xml`.
#[derive(Debug, Deserialize)]
struct FeedRssQuery {
    /// Fetch the feed's newest state from its peers before serving it. Defaults to `true`, so a
    /// podcast app polling the feed gets new episodes; `false` serves what is held without
    /// waiting on the network.
    #[serde(default = "update_from_peers_by_default")]
    update_from_peers: bool,
}

fn update_from_peers_by_default() -> bool {
    true
}

async fn feed_rss(
    State(state): State<ServeState>,
    Path(feed_id): Path<String>,
    Query(query): Query<FeedRssQuery>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let peer = state.aggregator.feed_without_updating(&feed_id).await?;
    if query.update_from_peers {
        // So episodes published since the last request show up.
        state.aggregator.update_feed(&feed_id, &peer).await;
    }
    let feed_base = feed_base_url(&state.options, &headers, &feed_id);
    let feed_url = format!("{feed_base}/rss.xml");
    let blob_url_for = |blob_key: &BlobKey| blob_url(&state.options, &headers, &feed_id, blob_key);
    let xml = within(state.options.request_timeout, "reading the feed", async {
        Ok(rss_document(&peer, &feed_url, state.options.rss_item_limit, blob_url_for).await?)
    })
    .await?;
    // Says the document's own URL, which a client that reached these routes without HTTP (see
    // `ServeOptions::origin`) has no other way to learn.
    Ok((
        [
            (header::CONTENT_TYPE, "application/rss+xml; charset=utf-8"),
            (header::CONTENT_LOCATION, feed_url.as_str()),
        ],
        xml,
    )
        .into_response())
}

/// A blob of the feed, by its key, honouring a `Range` request. The key is the same wherever the
/// blob is used, so each file has one URL, and what is at that URL never changes.
async fn blob(
    State(state): State<ServeState>,
    Path((feed_id, blob_key)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let blob_key: BlobKey = blob_key
        .parse()
        .map_err(|e| HttpError(StatusCode::BAD_REQUEST, format!("{e}")))?;
    let peer = state.aggregator.feed(&feed_id).await?;
    let options = &state.options;
    let entry = within(options.request_timeout, "looking up the blob", async {
        peer.keyed_blobs()
            .get_entry(&blob_key)
            .await
            .map_err(|e| internal("could not look up the blob", e))?
            .ok_or_else(|| {
                HttpError(
                    StatusCode::NOT_FOUND,
                    format!("blob {blob_key} is not in the store"),
                )
            })
    })
    .await?;

    let content_type = entry
        .content_type()
        .and_then(|content_type| HeaderValue::from_str(content_type).ok())
        .unwrap_or(HeaderValue::from_static("application/octet-stream"));
    let blob_id = entry.id;
    let length = blob_id.byte_length;
    let range_header = headers
        .get(header::RANGE)
        .and_then(|range| range.to_str().ok());
    let (status, start, end) = match requested_range(range_header, length) {
        RequestedRange::Unsatisfiable => {
            return Ok((
                StatusCode::RANGE_NOT_SATISFIABLE,
                [(header::CONTENT_RANGE, format!("bytes */{length}"))],
            )
                .into_response());
        }
        RequestedRange::Whole if length == 0 => {
            return Ok(([(header::CONTENT_TYPE, content_type)], Body::empty()).into_response());
        }
        RequestedRange::Whole => (StatusCode::OK, 0, length - 1),
        RequestedRange::Part { start, end } => (StatusCode::PARTIAL_CONTENT, start, end),
    };

    let body = Body::from_stream(blob_chunks(
        peer,
        blob_id,
        start,
        end,
        options.block_timeout,
    ));
    let mut response = (status, body).into_response();
    let response_headers = response.headers_mut();
    response_headers.insert(header::CONTENT_TYPE, content_type);
    response_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    response_headers.insert(header::CONTENT_LENGTH, HeaderValue::from(end - start + 1));
    if status == StatusCode::PARTIAL_CONTENT {
        let content_range = format!("bytes {start}-{end}/{length}");
        response_headers.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_str(&content_range).expect("digits and punctuation are valid"),
        );
    }
    Ok(response)
}

/// Bytes `start..=end` of a blob, read in chunks of [`BLOB_CHUNK_BYTES`] as the client
/// consumes them, each block waiting at most `block_timeout` for a peer. A failed read ends the
/// stream with an error, which aborts the response.
fn blob_chunks(
    peer: Arc<Peer>,
    blob_id: hyperrss::PutBlob,
    start: u64,
    end: u64,
    block_timeout: Duration,
) -> impl futures_lite::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    futures_lite::stream::unfold(Some(start), move |next| {
        let (peer, blob_id) = (peer.clone(), blob_id.clone());
        async move {
            let chunk_start = next?;
            let chunk_end = end.min(chunk_start + BLOB_CHUNK_BYTES - 1);
            let read = peer
                .keyed_blobs()
                .get_range(
                    &blob_id,
                    chunk_start,
                    Some(chunk_end),
                    GetOptions::with_timeout(block_timeout),
                )
                .await;
            match read {
                Ok(bytes) => {
                    let next = (chunk_end < end).then_some(chunk_end + 1);
                    Some((Ok(Bytes::from(bytes)), next))
                }
                Err(e) => {
                    warn!(error = %e, "blob read failed mid-response");
                    Some((Err(std::io::Error::other(e.to_string())), None))
                }
            }
        }
    })
}
