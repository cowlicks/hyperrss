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
//! over HTTP, the way any client would, and never reaches into the aggregator.
//!
//! Kept thin on purpose. In a Tauri app the page stays as it is and `/reader/feed` becomes a
//! command returning the same [`FeedView`](crate::FeedView).

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use hyperrss_aggregator::Aggregator;
use hyperrss_aggregator_http::{ServeOptions, feed_routes};
use serde::{Deserialize, Serialize};

use crate::{ReaderError, fetch_feed};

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
    FollowedFeeds,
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
}

/// The query of `GET /reader/feed`.
#[derive(Debug, Deserialize)]
struct FeedQuery {
    /// The feed to fetch. Optional when showing one feed, which is the default.
    url: Option<String>,
}

/// The reader's own routes, for `state`. Serve them with `axum::serve`; for the app, use
/// [`app_router`].
pub fn router(state: ReaderState) -> Router {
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
        .route("/reader/config", get(reader_config))
        .route("/reader/feed", get(reader_feed))
        .with_state(Arc::new(state))
}

/// The app: the reader's routes in [`ReaderMode::FollowedFeeds`], merged with `aggregator`'s
/// [`feed_routes`]. Serve them with `axum::serve`.
pub fn app_router(
    aggregator: Arc<Aggregator>,
    serve_options: ServeOptions,
    http_client: reqwest::Client,
) -> Router {
    let reader = router(ReaderState {
        mode: ReaderMode::FollowedFeeds,
        http_client,
    });
    reader.merge(feed_routes(aggregator, serve_options))
}

async fn static_file(content_type: &'static str, body: &'static str) -> Response {
    ([(header::CONTENT_TYPE, content_type)], body).into_response()
}

async fn reader_config(State(state): State<Arc<ReaderState>>) -> Json<ReaderConfig> {
    Json(ReaderConfig {
        follows_feeds: matches!(state.mode, ReaderMode::FollowedFeeds),
    })
}

/// The feed at `?url=`, or when showing one feed and no `url` is given, that feed. Fetched afresh
/// on every request, so reloading the page shows new items. A feed that cannot be fetched or
/// parsed is `502 Bad Gateway` with a [`FeedErrorBody`]; no feed to fetch is `400 Bad Request`.
async fn reader_feed(
    State(state): State<Arc<ReaderState>>,
    Query(query): Query<FeedQuery>,
) -> Response {
    let feed_url = match (query.url, &state.mode) {
        (Some(url), _) => url,
        (None, ReaderMode::OneFeed { feed_url }) => feed_url.clone(),
        (None, ReaderMode::FollowedFeeds) => {
            let body = FeedErrorBody {
                feed_url: None,
                error: "no feed: give its URL as ?url=".to_string(),
            };
            return (StatusCode::BAD_REQUEST, Json(body)).into_response();
        }
    };
    match fetch_feed(&state.http_client, &feed_url).await {
        Ok(feed) => Json(feed).into_response(),
        Err(error) => {
            tracing::warn!(%feed_url, %error, "could not read the feed");
            let status = match error {
                ReaderError::HttpClient(_) => StatusCode::INTERNAL_SERVER_ERROR,
                _ => StatusCode::BAD_GATEWAY,
            };
            let body = FeedErrorBody {
                feed_url: Some(feed_url),
                error: error_with_sources(&error),
            };
            (status, Json(body)).into_response()
        }
    }
}

/// `error` and each of its sources, joined, since `reqwest`'s top-level message rarely says why.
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
