//! The reader's local HTTP server: the static page, and `GET /api/feed` with the feed as JSON.
//!
//! Kept thin on purpose. In a Tauri app the page stays as it is and `/api/feed` becomes a command
//! returning the same [`FeedView`](crate::FeedView).

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::State,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::Serialize;

use crate::{ReaderError, fetch_feed};

const INDEX_HTML: &str = include_str!("../static/index.html");
const APP_JS: &str = include_str!("../static/app.js");
const STYLE_CSS: &str = include_str!("../static/style.css");

/// What the server reads: one feed URL, and the client to fetch it with.
#[derive(Debug, Clone)]
pub struct ReaderState {
    pub feed_url: String,
    pub http_client: reqwest::Client,
}

/// The JSON body of a failed `GET /api/feed`.
#[derive(Debug, Serialize)]
struct FeedErrorBody {
    feed_url: String,
    error: String,
}

/// The reader's routes. Serve them with `axum::serve`.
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
        .route("/api/feed", get(api_feed))
        .with_state(Arc::new(state))
}

async fn static_file(content_type: &'static str, body: &'static str) -> Response {
    ([(header::CONTENT_TYPE, content_type)], body).into_response()
}

/// The feed, fetched afresh on every request so reloading the page shows new items. A feed that
/// cannot be fetched or parsed is `502 Bad Gateway` with a [`FeedErrorBody`].
async fn api_feed(State(state): State<Arc<ReaderState>>) -> Response {
    match fetch_feed(&state.http_client, &state.feed_url).await {
        Ok(feed) => Json(feed).into_response(),
        Err(error) => {
            tracing::warn!(feed_url = %state.feed_url, %error, "could not read the feed");
            let status = match error {
                ReaderError::HttpClient(_) => StatusCode::INTERNAL_SERVER_ERROR,
                _ => StatusCode::BAD_GATEWAY,
            };
            let body = FeedErrorBody {
                feed_url: state.feed_url.clone(),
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
