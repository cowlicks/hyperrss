//! A minimal RSS reader for testing: fetch one feed over HTTP and show it in the browser.
//!
//! ```sh
//! cargo run -p hyperrss-reader -- <feed-url>
//! ```
//!
//! It reads feeds the way any RSS client does, over HTTP, so it shows exactly what a podcast or
//! feed app would get, from an original feed or from `hyperrss-aggregator`'s RSS alike. It does not
//! use Hypercores.
//!
//! Split for a later move into a native (Tauri) app: [`fetch_feed`] returns plain serializable
//! view structs ([`FeedView`]); the [`server`] only serves them as JSON next to a static page
//! (`static/`), which renders everything in the browser.

mod feed_view;
pub mod server;

pub use feed_view::{
    EnclosureDisplay, EnclosureView, FeedView, ItemView, ReaderError, fetch_feed, parse_feed,
};
pub use server::{ReaderState, router};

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
