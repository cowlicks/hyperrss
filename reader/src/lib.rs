//! An RSS reader in the browser, in two modes (see [`server`]):
//!
//! ```sh
//! cargo run -p hyperrss-reader -- <feed-url>          # one feed, for testing
//! cargo run -p hyperrss-reader -- --storage <dir>     # the app: follow many hyperrss feeds
//! ```
//!
//! It reads feeds the way any RSS client does, over HTTP, so it shows exactly what a podcast or
//! feed app would get, from an original feed or from an aggregator's RSS alike. The app runs a
//! `hyperrss-aggregator` in the same process, behind that aggregator's own HTTP routes; the
//! reader's code ([`FeedView`], [`fetch_feed`]) does not use Hypercores.
//!
//! Split for a later move into a native (Tauri) app: [`fetch_feed`] returns plain serializable
//! view structs ([`FeedView`]); the [`server`] only serves them as JSON next to a static page
//! (`static/`), which renders everything in the browser.

mod feed_view;
pub mod server;

pub use feed_view::{
    EnclosureDisplay, EnclosureView, FeedView, ItemView, ReaderError, fetch_feed, parse_feed,
};
pub use server::{ReaderMode, ReaderState, app_router, router};

/// The HTTP client the reader fetches feeds with.
///
/// # Errors
/// [`ReaderError::HttpClient`] if it cannot be built.
pub fn http_client() -> Result<reqwest::Client, ReaderError> {
    reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(30))
        .read_timeout(std::time::Duration::from_secs(60))
        .user_agent(concat!("hyperrss-reader/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(ReaderError::HttpClient)
}
