//! How the desktop app serves the reader app to its Tauri webview: the page and its API through a
//! custom URL scheme, and files over a guarded loopback port.
//!
//! The desktop app shows the reader's page (`hyperrss-reader`'s [`app_router`]) in a Tauri window,
//! loaded from `hyperrss://localhost/` (`http://hyperrss.localhost/` on Windows) instead of from a
//! loopback port. The webview hands every request on that scheme to Rust in the same process, and
//! [`serve_scheme_requests`] answers it by calling the router as a service, so no socket is opened
//! and no other program or web page can reach the aggregator's JSON API. Tauri's responder takes a
//! whole body, so each response is buffered: fine for pages, JSON and RSS.
//!
//! Files (episodes, images) cannot go that way: WebKitGTK plays `<audio>` and `<video>` only from
//! `http(s):` and `blob:` URLs, never from a custom scheme (WebKit bug 146351), and an episode should
//! stream rather than be buffered whole. So the aggregator's [`blob_routes`] alone are served on a
//! loopback port by [`blob_server_router`], under a random per-launch [`blob_server_token`] and only
//! for requests whose `Host` is that address, which keeps out web pages reaching it by DNS
//! rebinding. The files there are the followed feeds' public content, and the token keeps other
//! programs from listing which feeds are followed.
//!
//! [`app_router`]: hyperrss_reader::app_router
//! [`blob_routes`]: hyperrss_aggregator_http::blob_routes

use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    http::{Response, StatusCode, header},
    middleware::{self, Next},
    response::IntoResponse,
};
use futures::{Stream, StreamExt};
use tower::ServiceExt;

/// The custom URL scheme the page is served on.
pub const SCHEME: &str = "hyperrss";

/// The origin the page is served at: the scheme as Tauri maps it on this platform.
pub fn scheme_origin() -> &'static str {
    if cfg!(windows) {
        "http://hyperrss.localhost"
    } else {
        "hyperrss://localhost"
    }
}

/// One request from the webview, and how to answer it.
pub struct SchemeRequest {
    /// The request, with the body the webview sent.
    pub request: axum::http::Request<Vec<u8>>,
    /// Sends the response to the webview.
    pub respond: Box<dyn FnOnce(Response<Vec<u8>>) + Send>,
}

/// Answer every request from `requests` with `router`, concurrently, until `requests` ends.
pub async fn serve_scheme_requests(router: Router, requests: impl Stream<Item = SchemeRequest>) {
    requests
        .for_each_concurrent(None, |scheme_request| {
            let router = router.clone();
            async move {
                let response = respond_with_router(router, scheme_request.request).await;
                (scheme_request.respond)(response);
            }
        })
        .await;
}

/// Answer every request from `requests` with `503 Service Unavailable` and `reason`, for when the
/// app could not start. The page shows the reason in place of the app.
pub async fn refuse_scheme_requests(reason: String, requests: impl Stream<Item = SchemeRequest>) {
    requests
        .for_each(|scheme_request| {
            (scheme_request.respond)(text_response(StatusCode::SERVICE_UNAVAILABLE, &reason));
            async {}
        })
        .await;
}

/// `request`'s response from `router`, with its body read in full.
async fn respond_with_router(
    router: Router,
    request: axum::http::Request<Vec<u8>>,
) -> Response<Vec<u8>> {
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let response = router
        .oneshot(request.map(Body::from))
        .await
        .unwrap_or_else(|infallible| match infallible {});
    let (parts, body) = response.into_parts();
    match axum::body::to_bytes(body, usize::MAX).await {
        Ok(bytes) => {
            tracing::debug!(
                %method,
                path,
                status = parts.status.as_u16(),
                bytes = bytes.len(),
                "answered a request from the webview"
            );
            Response::from_parts(parts, bytes.to_vec())
        }
        Err(error) => {
            tracing::warn!(%error, "could not read a response body");
            text_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("could not read the response: {error}"),
            )
        }
    }
}

fn text_response(status: StatusCode, text: &str) -> Response<Vec<u8>> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(text.as_bytes().to_vec())
        .expect("a status and a content type make a valid response")
}

/// A new random token for the blob server's paths: 32 random bytes as hex.
pub fn blob_server_token() -> String {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("the operating system provides random bytes");
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `blob_routes` under `/{token}`, answering only requests whose `Host` is `blob_server_host`
/// (the server's own `127.0.0.1:<port>`); others get `403 Forbidden`, and paths without the
/// token `404 Not Found`. Serve it on a loopback address with `axum::serve`.
pub fn blob_server_router(blob_routes: Router, token: &str, blob_server_host: String) -> Router {
    Router::new()
        .nest(&format!("/{token}"), blob_routes)
        .layer(middleware::from_fn_with_state(
            blob_server_host,
            only_from_host,
        ))
}

async fn only_from_host(
    State(blob_server_host): State<String>,
    request: Request,
    next: Next,
) -> axum::response::Response {
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|host| host.to_str().ok());
    if host != Some(blob_server_host.as_str()) {
        tracing::warn!(?host, "refused a blob request for another host");
        return (StatusCode::FORBIDDEN, "wrong host").into_response();
    }
    next.run(request).await
}

#[cfg(test)]
mod test {
    use std::sync::{Arc, Mutex};

    use axum::routing::get;

    use super::*;

    type ResponseSlot = Arc<Mutex<Option<Response<Vec<u8>>>>>;

    /// `request` as the webview sends it, and where its response lands.
    fn from_the_webview(request: axum::http::Request<Vec<u8>>) -> (SchemeRequest, ResponseSlot) {
        let response = ResponseSlot::default();
        let response_slot = response.clone();
        let scheme_request = SchemeRequest {
            request,
            respond: Box::new(move |response| *response_slot.lock().unwrap() = Some(response)),
        };
        (scheme_request, response)
    }

    fn answer(response: &ResponseSlot) -> Response<Vec<u8>> {
        response
            .lock()
            .unwrap()
            .take()
            .expect("every request is answered")
    }

    fn get_request(uri: &str) -> axum::http::Request<Vec<u8>> {
        axum::http::Request::get(uri).body(Vec::new()).unwrap()
    }

    #[tokio::test]
    async fn a_request_is_answered_by_the_router() {
        let router = Router::new().route("/hello", get(|| async { "hello" }));
        let (scheme_request, response) =
            from_the_webview(get_request("hyperrss://localhost/hello"));
        serve_scheme_requests(router, futures::stream::iter([scheme_request])).await;
        let response = answer(&response);
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.body(), b"hello");
    }

    #[tokio::test]
    async fn requests_are_refused_with_the_reason() {
        let (scheme_request, response) = from_the_webview(get_request("hyperrss://localhost/"));
        refuse_scheme_requests(
            "no DHT".to_string(),
            futures::stream::iter([scheme_request]),
        )
        .await;
        let response = answer(&response);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.body(), b"no DHT");
    }

    #[test]
    fn tokens_are_long_and_differ() {
        let token = blob_server_token();
        assert_eq!(token.len(), 64);
        assert_ne!(token, blob_server_token());
    }

    async fn blob_server_status(path: &str, host: &str) -> StatusCode {
        let blob_routes = Router::new().route("/feeds/a/blobs/b", get(|| async { "bytes" }));
        let router = blob_server_router(blob_routes, "secret", "127.0.0.1:9".to_string());
        let request = Request::get(path)
            .header(header::HOST, host)
            .body(Body::empty())
            .unwrap();
        router.oneshot(request).await.unwrap().status()
    }

    #[tokio::test]
    async fn the_blob_server_needs_the_token_and_its_own_host() {
        let blob = "/secret/feeds/a/blobs/b";
        assert_eq!(
            blob_server_status(blob, "127.0.0.1:9").await,
            StatusCode::OK
        );
        assert_eq!(
            blob_server_status("/feeds/a/blobs/b", "127.0.0.1:9").await,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            blob_server_status("/wrong/feeds/a/blobs/b", "127.0.0.1:9").await,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            blob_server_status(blob, "attacker.example:9").await,
            StatusCode::FORBIDDEN
        );
    }
}
