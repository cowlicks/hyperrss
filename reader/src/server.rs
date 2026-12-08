//! The reader's local HTTP server: the static page, `GET /reader/feed` with a feed as JSON, and
//! `GET /reader/config` saying which mode the page is in.
//!
//! The reader has two modes:
//!
//! - **One feed** ([`router`]): shows the feed at a URL given on the command line, fetched over HTTP
//!   like any RSS client. Works on any feed, original or an aggregator's.
//! - **Followed feeds** ([`app_router`]): the app. Runs an [`Aggregator`] in the same process and
//!   opens to the list of followed feeds, which the user follows, unfollows and refreshes. A feed is
//!   shown by fetching the aggregator's RSS for it, so it looks exactly as a podcast app would show
//!   it.
//!
//! The reader owns `/`, `/app.js`, `/style.css` and everything under `/reader/`. In the app, the
//! aggregator's routes ([`feed_routes`]) own `/feeds/` and `/api/`; the reader only talks to them
//! over HTTP, the way any client would. The aggregator's RSS imports ([`import_routes`]) are under
//! `/api/imports`.
//!
//! In the app, `/reader/feed?feed_id=` reads the feed's RSS by calling the aggregator's routes
//! in-process, as a request that never touches the network, so the app works the same whether its
//! routes are served over HTTP or through a webview's custom scheme (`hyperrss-desktop`).

use std::sync::{Arc, Mutex, PoisonError};

use axum::{
    Json, Router,
    body::Body,
    extract::{Query, State},
    http::{HeaderMap, Request, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use hyperrss_aggregator::{Aggregator, RssImports};
use hyperrss_aggregator_http::{ServeOptions, feed_routes, import_routes};
use hyperrss_artwork::{ArtworkOptions, artwork_svg};
use serde::{Deserialize, Serialize};
use tower::ServiceExt;

use crate::{ReaderError, fetch_feed, parse_feed};

const INDEX_HTML: &str = include_str!("../static/index.html");
const APP_JS: &str = include_str!("../static/app.js");
const STYLE_CSS: &str = include_str!("../static/style.css");

/// Which feeds the reader shows. See the [module docs](self).
#[derive(Debug, Clone)]
pub enum ReaderMode {
    /// The feed at this URL, and nothing else.
    OneFeed {
        /// The feed's URL.
        feed_url: String,
    },
    /// The feeds an [`Aggregator`] in the same process follows, served by its routes.
    FollowedFeeds {
        /// The aggregator's [`feed_routes`], which `/reader/feed` reads feeds from.
        aggregator_routes: Router,
        /// Whether the app has reached the peer-to-peer network yet.
        network: NetworkStatus,
    },
}

/// Whether the app has reached the peer-to-peer network: its swarm's DHT bootstrap. The app
/// serves what it holds before then; the page says it is connecting, and fetches from peers once
/// connected. Shared: the app updates it, `/reader/config` reports it.
#[derive(Debug, Clone, Default)]
pub struct NetworkStatus(Arc<Mutex<NetworkState>>);

/// See [`NetworkStatus`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(tag = "state", content = "message", rename_all = "snake_case")]
pub enum NetworkState {
    /// Bootstrapping the DHT.
    #[default]
    Connecting,
    /// Bootstrapped.
    Connected,
    /// The bootstrap failed, for this reason. What is held is still shown.
    Failed(String),
}

impl NetworkStatus {
    /// Record how reaching the network went.
    pub fn set(&self, state: NetworkState) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = state;
    }

    /// Await the swarm's DHT bootstrap (`Swarm::bootstrap`), then record how it went. Returns
    /// that.
    pub async fn follow_bootstrap<T, E: std::error::Error>(
        &self,
        bootstrapping: impl Future<Output = Result<T, E>>,
    ) -> NetworkState {
        let state = match bootstrapping.await {
            Ok(_) => {
                tracing::info!("connected to the peer-to-peer network");
                NetworkState::Connected
            }
            Err(error) => {
                let error = error_with_sources(&error);
                tracing::warn!(%error, "could not connect to the peer-to-peer network");
                NetworkState::Failed(error)
            }
        };
        self.set(state.clone());
        state
    }

    /// How reaching the network is going.
    pub fn get(&self) -> NetworkState {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// What the reader's routes read.
#[derive(Debug, Clone)]
pub struct ReaderState {
    /// Which feeds it shows.
    pub mode: ReaderMode,
    /// The client feeds are fetched with.
    pub http_client: reqwest::Client,
}

/// The JSON body of a failed `GET /reader/feed`.
#[derive(Debug, Serialize)]
struct FeedErrorBody {
    feed_url: Option<String>,
    error: String,
}

/// The body of `GET /reader/config`.
#[derive(Debug, Serialize)]
struct ReaderConfig {
    /// `true` in the app, where the page opens to the list of followed feeds and manages them
    /// through the aggregator's JSON API; `false` when showing one feed.
    follows_feeds: bool,
    /// Present while the app cannot show its feeds yet ([`app_not_ready_router`]): the page shows
    /// why in their place, and while it is still starting, asks again until this is gone.
    #[serde(skip_serializing_if = "Option::is_none")]
    not_ready: Option<AppNotReady>,
    /// In the app, whether it has reached the peer-to-peer network ([`NetworkStatus`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    network: Option<NetworkState>,
}

/// Why the app cannot show its feeds yet. See [`app_not_ready_router`].
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "state", content = "message", rename_all = "snake_case")]
pub enum AppNotReady {
    /// Still starting, for this reason (such as connecting to the network); ready soon.
    Starting(String),
    /// Could not start, for this reason; it will not become ready.
    Failed(String),
}

/// The query of `GET /reader/feed`.
#[derive(Debug, Deserialize)]
struct FeedQuery {
    /// In the app, the id of the followed feed to show. Ignored when showing one feed.
    feed_id: Option<String>,
    /// In the app, whether to fetch the feed's newest state from its peers first, which can take
    /// the aggregator's whole update timeout when no peer is serving it. `false` reads only what
    /// the aggregator holds, at once. Defaults to `true`. Ignored when showing one feed.
    #[serde(default = "update_from_peers_by_default")]
    update_from_peers: bool,
}

fn update_from_peers_by_default() -> bool {
    true
}

/// The reader's own routes, for `state`. Serve them with `axum::serve`; for the app, use
/// [`app_router`].
pub fn router(state: ReaderState) -> Router {
    page_routes()
        .route("/reader/config", get(reader_config))
        .route("/reader/feed", get(reader_feed))
        .with_state(Arc::new(state))
}

/// The app's page before its [`Aggregator`] is ready: the page itself, and `/reader/config` saying
/// why it is not ready, which the page shows in place of the feeds. Every other path is
/// `503 Service Unavailable` with the same reason. An application swaps it for [`app_router`]
/// once the aggregator is open, and the page, which keeps asking while starting, moves on.
pub fn app_not_ready_router(not_ready: AppNotReady) -> Router {
    let reason = match &not_ready {
        AppNotReady::Starting(message) | AppNotReady::Failed(message) => message.clone(),
    };
    let config = ReaderConfig {
        follows_feeds: true,
        not_ready: Some(not_ready),
        network: None,
    };
    let config = Arc::new(serde_json::to_value(config).expect("a ReaderConfig always serializes"));
    page_routes()
        .route(
            "/reader/config",
            get(move || {
                let config = config.clone();
                async move { Json((*config).clone()) }
            }),
        )
        .fallback(move || {
            let reason = reason.clone();
            async move { (StatusCode::SERVICE_UNAVAILABLE, reason) }
        })
}

/// The page, its script and its styles, and [`generated_artwork`].
fn page_routes<S: Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new()
        .route(
            "/",
            get(|| static_file("text/html; charset=utf-8", INDEX_HTML)),
        )
        .route(
            "/app.js",
            get(|| static_file("text/javascript; charset=utf-8", APP_JS)),
        )
        .route(
            "/style.css",
            get(|| static_file("text/css; charset=utf-8", STYLE_CSS)),
        )
        .route("/reader/artwork.svg", get(generated_artwork))
}

/// What [`generated_artwork`] draws.
#[derive(Debug, Deserialize)]
struct ArtworkQuery {
    /// Picks the colours: the feed's id, or its URL in one-feed mode.
    seed: String,
    /// The feed's title, whose initials are drawn. Empty, or left out, for no letters.
    #[serde(default)]
    title: String,
}

/// `GET /reader/artwork.svg?seed=…&title=…`: the page's artwork for a feed without its own, from
/// [`hyperrss_artwork`]. The same query always draws the same SVG.
async fn generated_artwork(Query(query): Query<ArtworkQuery>) -> Response {
    // A coarse grid: the page shows these as thumbnails, where 16 by 16 squares turn to noise.
    let options = ArtworkOptions {
        columns: 5,
        rows: 5,
        ..ArtworkOptions::default()
    };
    let svg = artwork_svg(&query.title, query.seed.as_bytes(), &options);
    (
        [
            (header::CONTENT_TYPE, "image/svg+xml"),
            // Deterministic, but kept for a day only, so a change to how it is drawn shows.
            (header::CACHE_CONTROL, "max-age=86400"),
        ],
        svg,
    )
        .into_response()
}

/// The app: the reader's routes in [`ReaderMode::FollowedFeeds`], merged with `aggregator`'s
/// [`feed_routes`] and `imports`' [`import_routes`]. Serve them with `axum::serve`, and poll the
/// imports' `RssImportsDriver` alongside. Serve them as soon as the aggregator is open, before the
/// swarm is bootstrapped, and set `network` once it is: the page shows what is held meanwhile.
pub fn app_router(
    aggregator: Arc<Aggregator>,
    imports: RssImports,
    serve_options: ServeOptions,
    http_client: reqwest::Client,
    network: NetworkStatus,
) -> Router {
    let aggregator_routes = feed_routes(aggregator, serve_options);
    let reader = router(ReaderState {
        mode: ReaderMode::FollowedFeeds {
            aggregator_routes: aggregator_routes.clone(),
            network,
        },
        http_client,
    });
    reader
        .merge(aggregator_routes)
        .merge(import_routes(imports))
}

async fn static_file(content_type: &'static str, body: &'static str) -> Response {
    ([(header::CONTENT_TYPE, content_type)], body).into_response()
}

async fn reader_config(State(state): State<Arc<ReaderState>>) -> Json<ReaderConfig> {
    let network = match &state.mode {
        ReaderMode::OneFeed { .. } => None,
        ReaderMode::FollowedFeeds { network, .. } => Some(network.get()),
    };
    Json(ReaderConfig {
        follows_feeds: network.is_some(),
        not_ready: None,
        network,
    })
}

/// When showing one feed, that feed, fetched afresh on every request, so reloading the page shows
/// new items. In the app, the followed feed `?feed_id=`, read from the aggregator's RSS for it:
/// updated from its peers first, or with `&update_from_peers=false` only what the aggregator holds.
///
/// A feed that cannot be fetched or parsed is `502 Bad Gateway` with a [`FeedErrorBody`]; in the
/// app, an error from the aggregator keeps its status. No feed id in the app is `400 Bad Request`.
async fn reader_feed(
    State(state): State<Arc<ReaderState>>,
    Query(query): Query<FeedQuery>,
    headers: HeaderMap,
) -> Response {
    match &state.mode {
        ReaderMode::OneFeed { feed_url } => match fetch_feed(&state.http_client, feed_url).await {
            Ok(feed) => Json(feed).into_response(),
            Err(error) => {
                tracing::warn!(%feed_url, %error, "could not read the feed");
                let status = match error {
                    ReaderError::HttpClient(_) => StatusCode::INTERNAL_SERVER_ERROR,
                    _ => StatusCode::BAD_GATEWAY,
                };
                feed_error(status, Some(feed_url.clone()), error_with_sources(&error))
            }
        },
        ReaderMode::FollowedFeeds {
            aggregator_routes, ..
        } => match query.feed_id {
            Some(feed_id) => {
                read_followed_feed(
                    aggregator_routes,
                    &feed_id,
                    query.update_from_peers,
                    &headers,
                )
                .await
            }
            None => feed_error(
                StatusCode::BAD_REQUEST,
                None,
                "no feed: give its id as ?feed_id=".to_string(),
            ),
        },
    }
}

/// The followed feed `feed_id`, read by calling `aggregator_routes` for its RSS in-process. The
/// request carries the page's `Host`, so the feed's URLs point where the page's do.
async fn read_followed_feed(
    aggregator_routes: &Router,
    feed_id: &str,
    update_from_peers: bool,
    page_headers: &HeaderMap,
) -> Response {
    // A feed id is base64url, so it can't change the path it is put into.
    if feed_id.is_empty()
        || !feed_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return feed_error(
            StatusCode::BAD_REQUEST,
            None,
            format!("{feed_id:?} is not a feed id"),
        );
    }
    let mut request = Request::get(format!(
        "/feeds/{feed_id}/rss.xml?update_from_peers={update_from_peers}"
    ));
    if let Some(host) = page_headers.get(header::HOST) {
        request = request.header(header::HOST, host);
    }
    let request = request
        .body(Body::empty())
        .expect("a GET with a checked path is a valid request");
    let response = aggregator_routes
        .clone()
        .oneshot(request)
        .await
        .unwrap_or_else(|infallible| match infallible {});
    let status = response.status();
    let feed_url = response
        .headers()
        .get(header::CONTENT_LOCATION)
        .and_then(|location| location.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let body = match axum::body::to_bytes(response.into_body(), usize::MAX).await {
        Ok(body) => body,
        Err(error) => {
            return feed_error(
                StatusCode::BAD_GATEWAY,
                Some(feed_url),
                format!("could not read the feed's RSS: {error}"),
            );
        }
    };
    if !status.is_success() {
        let error = String::from_utf8_lossy(&body).into_owned();
        tracing::warn!(%feed_id, %status, %error, "the aggregator could not serve the feed");
        return feed_error(status, Some(feed_url), error);
    }
    match parse_feed(&body, &feed_url) {
        Ok(feed) => Json(feed).into_response(),
        Err(error) => feed_error(
            StatusCode::BAD_GATEWAY,
            Some(feed_url),
            error_with_sources(&error),
        ),
    }
}

fn feed_error(status: StatusCode, feed_url: Option<String>, error: String) -> Response {
    (status, Json(FeedErrorBody { feed_url, error })).into_response()
}

/// `error` and each of its sources, joined, since `reqwest`'s top-level message rarely says why.
pub(crate) fn error_with_sources(error: &dyn std::error::Error) -> String {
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
