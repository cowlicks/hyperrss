//! The aggregator's HTTP routes. See the [crate docs](crate).

use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use futures_lite::StreamExt;
use hyperrss::{BlobKey, FeedItem, GetOptions, Peer};
use hyperrss_import::{
    RSS_FEED_KIND, RSS_FEED_KIND_VERSION, RSS_ITEM_KIND, RSS_ITEM_KIND_VERSION, RssFeedMetadata,
    RssItemData, RssItemMetadata,
};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::{
    Aggregator, AggregatorError, FeedStatus,
    range::{RequestedRange, requested_range},
    rss::{RenderEnclosure, RenderItem, render_rss},
};

/// How much of a blob is read from the blob store per chunk of a response.
const BLOB_CHUNK_BYTES: u64 = 256 * 1024;

/// The standalone aggregator's routes: [`feed_routes`], plus a plain-text index at `GET /`.
/// Serve them with `axum::serve`.
pub fn router(aggregator: Arc<Aggregator>) -> Router {
    feed_routes(aggregator.clone())
        .merge(Router::new().route("/", get(index)).with_state(aggregator))
}

/// Every route except the index, for an application that embeds an [`Aggregator`] and serves its
/// own pages alongside: merge it into the application's [`Router`]. It uses only paths under
/// `/feeds/` and `/api/`, which the application must leave to it. The URLs it hands out (in RSS
/// documents and in the JSON API) are built from the request's `Host`, so they point back at
/// whatever address the client used. See the [crate docs](crate) for each route.
pub fn feed_routes(aggregator: Arc<Aggregator>) -> Router {
    Router::new()
        .route("/feeds/{feed_id}/rss.xml", get(feed_rss))
        .route("/feeds/{feed_id}/blobs/{blob_key}", get(blob))
        .route("/api/feeds", get(api_feed_statuses).post(api_follow))
        .route("/api/feeds/{feed_id}", delete(api_unfollow))
        .route("/api/refresh", post(api_refresh))
        .with_state(aggregator)
}

/// A failed request: a status and a plain-text explanation.
struct HttpError(StatusCode, String);

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        (self.0, self.1).into_response()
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

/// `http://{host}`, from the request's `Host` header, so the URLs in an RSS document point back
/// at whatever address the client reached the aggregator on.
fn origin(headers: &HeaderMap) -> String {
    let host = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .unwrap_or("localhost");
    format!("http://{host}")
}

async fn index(State(aggregator): State<Arc<Aggregator>>, headers: HeaderMap) -> String {
    let origin = origin(&headers);
    let mut text = String::from("Followed feeds, as RSS:\n\n");
    for feed_id in aggregator.followed_feed_ids() {
        text.push_str(&format!("{origin}/feeds/{feed_id}/rss.xml\n"));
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
    headers: &HeaderMap,
    statuses: Vec<FeedStatus>,
) -> Vec<FeedStatusResponse> {
    let origin = origin(headers);
    statuses
        .into_iter()
        .map(|status| {
            let feed_base = format!("{origin}/feeds/{}", status.feed_id);
            let image_url = status
                .summary
                .as_ref()
                .and_then(|summary| summary.image.as_ref())
                .map(|image| crate::rss::blob_url(&feed_base, image));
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
    State(aggregator): State<Arc<Aggregator>>,
    headers: HeaderMap,
) -> Json<Vec<FeedStatusResponse>> {
    Json(feed_status_responses(
        &headers,
        aggregator.feed_statuses().await,
    ))
}

/// `POST /api/refresh`: every followed feed updated, then its [`FeedStatus`].
async fn api_refresh(
    State(aggregator): State<Arc<Aggregator>>,
    headers: HeaderMap,
) -> Json<Vec<FeedStatusResponse>> {
    Json(feed_status_responses(
        &headers,
        aggregator.refresh_all().await,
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
    State(aggregator): State<Arc<Aggregator>>,
    Json(request): Json<FollowRequest>,
) -> Result<Response, HttpError> {
    let newly_followed = aggregator.follow(request.feed_id.trim())?;
    let status = if newly_followed {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(FollowResponse { newly_followed })).into_response())
}

/// `DELETE /api/feeds/{feed_id}`: unfollow a feed. `204 No Content`, or `404 Not Found` if it was
/// not followed.
async fn api_unfollow(
    State(aggregator): State<Arc<Aggregator>>,
    Path(feed_id): Path<String>,
) -> Result<StatusCode, HttpError> {
    if aggregator.unfollow(&feed_id)? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(AggregatorError::NotFollowed(feed_id).into())
    }
}

async fn feed_rss(
    State(aggregator): State<Arc<Aggregator>>,
    Path(feed_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let peer = aggregator.feed(&feed_id).await?;
    // So episodes published since the last request show up.
    aggregator.update_feed(&feed_id, &peer).await;
    let feed_url = format!("{}/feeds/{feed_id}/rss.xml", origin(&headers));
    let options = aggregator.options();
    let xml = within(
        options.request_timeout,
        "reading the feed",
        rss_document(&peer, &feed_url, options.rss_item_limit),
    )
    .await?;
    Ok((
        [(header::CONTENT_TYPE, "application/rss+xml; charset=utf-8")],
        xml,
    )
        .into_response())
}

async fn rss_document(peer: &Peer, feed_url: &str, item_limit: usize) -> Result<String, HttpError> {
    let feed_metadata = rss_feed_metadata(peer).await?;
    let mut items = Vec::new();
    let mut stream = Box::pin(
        peer.feed()
            .newest_first()
            .await
            .map_err(|e| internal("could not read the feed", e))?,
    );
    while items.len() < item_limit {
        let Some(item) = stream.next().await else {
            break;
        };
        let item = item.map_err(|e| internal("could not read the feed", e))?;
        // Other item kinds are left out: the schema leaves them to each client.
        let Some((metadata, data)) = rss_item(item) else {
            continue;
        };
        let first_enclosure = match data.enclosures.first() {
            Some(blob_key) => render_enclosure(peer, blob_key).await?,
            None => None,
        };
        items.push(RenderItem {
            metadata,
            data,
            first_enclosure,
        });
    }
    render_rss(feed_url, &feed_metadata, &items)
        .map_err(|e| internal("could not rewrite an item's HTML", e))
}

/// The enclosure `blob_key` as RSS needs it, with its size and type from `blob_keys` (cached by
/// [`KeyedBlobs`](hyperrss::KeyedBlobs), so only a feed's first render looks each one up). `None`
/// if `blob_keys` does not have it, which a correct writer never causes.
async fn render_enclosure(
    peer: &Peer,
    blob_key: &BlobKey,
) -> Result<Option<RenderEnclosure>, HttpError> {
    let entry = peer
        .keyed_blobs()
        .get_entry(blob_key)
        .await
        .map_err(|e| internal("could not look up an enclosure", e))?;
    let Some(entry) = entry else {
        warn!(%blob_key, "leaving out an enclosure that is not in blob_keys");
        return Ok(None);
    };
    Ok(Some(RenderEnclosure {
        blob_key: blob_key.clone(),
        byte_length: entry.id.byte_length,
        content_type: entry.content_type,
    }))
}

/// The feed's metadata, if it is a feed kind this version serves as RSS.
async fn rss_feed_metadata(peer: &Peer) -> Result<RssFeedMetadata, HttpError> {
    let metadata = peer
        .feed()
        .metadata()
        .await
        .map_err(|e| internal("could not read the feed's metadata", e))?
        .ok_or_else(|| {
            HttpError(
                StatusCode::SERVICE_UNAVAILABLE,
                "the feed has no metadata yet".to_string(),
            )
        })?;
    let kind = &metadata.kind;
    if kind.name != RSS_FEED_KIND || kind.version > RSS_FEED_KIND_VERSION {
        return Err(HttpError(
            StatusCode::NOT_FOUND,
            format!(
                "the feed is of feed kind {} version {}, which is not served as RSS",
                kind.name, kind.version
            ),
        ));
    }
    let feed_metadata: RssFeedMetadata = serde_json::from_value(metadata.data)
        .map_err(|e| internal("could not read the feed's metadata", e))?;
    Ok(feed_metadata)
}

/// `item`'s RSS metadata and data, or `None` if it is not an RSS item this version can read.
fn rss_item(item: FeedItem) -> Option<(RssItemMetadata, RssItemData)> {
    let kind = &item.metadata.kind;
    if kind.name != RSS_ITEM_KIND || kind.version > RSS_ITEM_KIND_VERSION {
        return None;
    }
    let key = item.key();
    let decoded = serde_json::from_value::<RssItemMetadata>(item.metadata.data)
        .and_then(|metadata| Ok((metadata, serde_json::from_value::<RssItemData>(item.data)?)));
    match decoded {
        Ok(decoded) => Some(decoded),
        Err(e) => {
            warn!(%key, error = %e, "leaving out an RSS item whose data could not be read");
            None
        }
    }
}

/// A blob of the feed, by its key, honouring a `Range` request. The key is the same wherever the
/// blob is used, so each file has one URL, and what is at that URL never changes.
async fn blob(
    State(aggregator): State<Arc<Aggregator>>,
    Path((feed_id, blob_key)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let blob_key: BlobKey = blob_key
        .parse()
        .map_err(|e| HttpError(StatusCode::BAD_REQUEST, format!("{e}")))?;
    let peer = aggregator.feed(&feed_id).await?;
    let options = aggregator.options();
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

    let blob_id = entry.id;
    let length = blob_id.byte_length;
    let content_type = entry
        .content_type
        .as_deref()
        .and_then(|content_type| HeaderValue::from_str(content_type).ok())
        .unwrap_or(HeaderValue::from_static("application/octet-stream"));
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
