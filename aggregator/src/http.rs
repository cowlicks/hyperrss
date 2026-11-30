//! The aggregator's HTTP routes. See the [crate docs](crate).

use std::{sync::Arc, time::Duration};

use axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use futures_lite::StreamExt;
use hyperrss::{FeedItem, GetOptions, ItemKey, Peer};
use hyperrss_import::{
    RSS_FEED_KIND, RSS_FEED_KIND_VERSION, RSS_ITEM_KIND, RSS_ITEM_KIND_VERSION, RssFeedMetadata,
    RssItemData, RssItemMetadata, StoredFile,
};
use tracing::warn;

use crate::{
    Aggregator, AggregatorError,
    range::{RequestedRange, requested_range},
    rss::{RenderItem, render_rss},
};

/// How much of an enclosure is read from the blob store per chunk of a response.
const ENCLOSURE_CHUNK_BYTES: u64 = 256 * 1024;

/// The aggregator's routes. Serve them with `axum::serve`.
pub fn router(aggregator: Arc<Aggregator>) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/feeds/{feed_id}/rss.xml", get(feed_rss))
        .route(
            "/feeds/{feed_id}/items/{item_key}/enclosures/{index}",
            get(enclosure),
        )
        .route("/feeds/{feed_id}/image", get(feed_image))
        .route("/feeds/{feed_id}/items/{item_key}/image", get(item_image))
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
        if let Some(render_item) = rss_item(item) {
            items.push(render_item);
        }
    }
    Ok(render_rss(feed_url, &feed_metadata, &items))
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

/// `item` as an RSS item to render, or `None` if it is not one this version can read.
fn rss_item(item: FeedItem) -> Option<RenderItem> {
    let kind = &item.metadata.kind;
    if kind.name != RSS_ITEM_KIND || kind.version > RSS_ITEM_KIND_VERSION {
        return None;
    }
    let key = item.key();
    let decoded = serde_json::from_value::<RssItemMetadata>(item.metadata.data)
        .and_then(|metadata| Ok((metadata, serde_json::from_value::<RssItemData>(item.data)?)));
    match decoded {
        Ok((metadata, data)) => Some(RenderItem {
            key,
            metadata,
            data,
        }),
        Err(e) => {
            warn!(%key, error = %e, "leaving out an RSS item whose data could not be read");
            None
        }
    }
}

fn parse_item_key(item_key: &str) -> Result<ItemKey, HttpError> {
    item_key.parse().map_err(|e| {
        HttpError(
            StatusCode::BAD_REQUEST,
            format!("{item_key:?} is not an item key: {e}"),
        )
    })
}

/// The RSS item `item_key` of `peer`'s feed, or `404` if it has none.
async fn find_rss_item(peer: &Peer, item_key: ItemKey) -> Result<RenderItem, HttpError> {
    let not_found = || HttpError(StatusCode::NOT_FOUND, "no such item".to_string());
    let item = peer
        .feed()
        .get(item_key)
        .await
        .map_err(|e| internal("could not read the item", e))?
        .ok_or_else(not_found)?;
    rss_item(item).ok_or_else(not_found)
}

async fn enclosure(
    State(aggregator): State<Arc<Aggregator>>,
    Path((feed_id, item_key, index)): Path<(String, String, usize)>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let peer = aggregator.feed(&feed_id).await?;
    let item_key = parse_item_key(&item_key)?;
    let enclosure = within(
        aggregator.options().request_timeout,
        "finding the enclosure",
        async {
            find_rss_item(&peer, item_key)
                .await?
                .data
                .enclosures
                .into_iter()
                .nth(index)
                .ok_or_else(|| HttpError(StatusCode::NOT_FOUND, "no such enclosure".to_string()))
        },
    )
    .await?;
    serve_stored_file(&aggregator, peer, enclosure, &headers).await
}

async fn feed_image(
    State(aggregator): State<Arc<Aggregator>>,
    Path(feed_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let peer = aggregator.feed(&feed_id).await?;
    let image = within(
        aggregator.options().request_timeout,
        "finding the feed's image",
        async {
            rss_feed_metadata(&peer).await?.image.ok_or_else(|| {
                HttpError(StatusCode::NOT_FOUND, "the feed has no image".to_string())
            })
        },
    )
    .await?;
    serve_stored_file(&aggregator, peer, image, &headers).await
}

async fn item_image(
    State(aggregator): State<Arc<Aggregator>>,
    Path((feed_id, item_key)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, HttpError> {
    let peer = aggregator.feed(&feed_id).await?;
    let item_key = parse_item_key(&item_key)?;
    let image = within(
        aggregator.options().request_timeout,
        "finding the item's image",
        async {
            find_rss_item(&peer, item_key)
                .await?
                .data
                .image
                .ok_or_else(|| {
                    HttpError(StatusCode::NOT_FOUND, "the item has no image".to_string())
                })
        },
    )
    .await?;
    serve_stored_file(&aggregator, peer, image, &headers).await
}

/// Respond with `file` from `peer`'s keyed blobs, honouring a `Range` request.
async fn serve_stored_file(
    aggregator: &Aggregator,
    peer: Arc<Peer>,
    file: StoredFile,
    headers: &HeaderMap,
) -> Result<Response, HttpError> {
    let options = aggregator.options();
    let blob_id = within(options.request_timeout, "looking up the file", async {
        peer.keyed_blobs()
            .get_id(file.blob_key.as_bytes())
            .await
            .map_err(|e| internal("could not look up the file", e))?
            .ok_or_else(|| {
                HttpError(
                    StatusCode::NOT_FOUND,
                    format!("blob {} is not in the store", file.blob_key),
                )
            })
    })
    .await?;

    let length = blob_id.byte_length;
    let content_type = file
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

    let body = Body::from_stream(enclosure_chunks(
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

/// Bytes `start..=end` of a blob, read in chunks of [`ENCLOSURE_CHUNK_BYTES`] as the client
/// consumes them, each block waiting at most `block_timeout` for a peer. A failed read ends the
/// stream with an error, which aborts the response.
fn enclosure_chunks(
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
            let chunk_end = end.min(chunk_start + ENCLOSURE_CHUNK_BYTES - 1);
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
                    warn!(error = %e, "enclosure read failed mid-response");
                    Some((Err(std::io::Error::other(e.to_string())), None))
                }
            }
        }
    })
}
