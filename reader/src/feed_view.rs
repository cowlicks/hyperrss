//! A parsed feed as plain, serializable view structs: what the page shows, and nothing it does
//! not. Kept free of HTTP and of the server so a future Tauri command can return the same structs.

use std::collections::HashSet;

use feed_rs::model::{Entry, Feed, FeedType, Link, Text};
use serde::Serialize;
use thiserror::Error;

/// Errors from fetching or parsing a feed.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum ReaderError {
    /// Building the HTTP client failed.
    #[error("could not build the HTTP client: {0}")]
    HttpClient(#[source] reqwest::Error),
    /// The feed could not be downloaded, including an HTTP error status.
    #[error("could not download {feed_url}: {source}")]
    Download {
        /// The feed's URL.
        feed_url: String,
        /// Why it failed.
        #[source]
        source: reqwest::Error,
    },
    /// The response was not an RSS, Atom or JSON Feed document that could be parsed.
    #[error("could not parse {feed_url} as a feed: {source}")]
    Parse {
        /// The feed's URL.
        feed_url: String,
        /// Why it failed.
        #[source]
        source: feed_rs::parser::ParseFeedError,
    },
}

/// A feed and its items, as the page shows them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FeedView {
    /// The URL the feed was fetched from.
    pub feed_url: String,
    pub title: Option<String>,
    /// The feed's description or subtitle, as HTML.
    pub description_html: Option<String>,
    /// The feed's website.
    pub link: Option<String>,
    /// The feed's image (podcast artwork): RSS `<image>`, else `<itunes:image>`, else Atom
    /// `<logo>`, else `<icon>`.
    pub artwork_url: Option<String>,
    /// Newest first: by date when every item has one, otherwise in the feed's own order.
    pub items: Vec<ItemView>,
}

/// One item of a [`FeedView`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ItemView {
    /// The item's id (RSS `guid`, Atom `id`), or one `feed-rs` derived.
    pub id: String,
    pub title: Option<String>,
    /// The item's web page.
    pub link: Option<String>,
    /// When it was published (or else last updated), as RFC 3339.
    pub published: Option<String>,
    /// How long its media plays, in whole seconds (`<itunes:duration>`, Media RSS `duration`).
    pub duration_seconds: Option<u64>,
    /// [`ItemView::duration_seconds`] as `h:mm:ss`, or `m:ss` under an hour.
    pub duration_text: Option<String>,
    /// The item's own image: its first `<itunes:image>` or `<media:thumbnail>`.
    pub image_url: Option<String>,
    /// The item's summary or description, as HTML. Untrusted: see the page's `renderItemHtml`.
    pub summary_html: Option<String>,
    /// The item's full content (`<content:encoded>`, Atom `<content>`), as HTML. Untrusted.
    pub content_html: Option<String>,
    /// Its enclosures and Media RSS content, each URL once, in the feed's order.
    pub enclosures: Vec<EnclosureView>,
}

/// An enclosure or Media RSS content of an [`ItemView`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EnclosureView {
    pub url: String,
    /// Its MIME type, as the feed declared it.
    pub content_type: Option<String>,
    /// Its size in bytes, as the feed declared it.
    pub byte_length: Option<u64>,
    /// How the page should show it.
    pub display_as: EnclosureDisplay,
}

/// How the page shows an [`EnclosureView`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EnclosureDisplay {
    /// An `<audio controls>` player.
    Audio,
    /// A `<video controls>` player.
    Video,
    /// An `<img>`. `feed-rs` does not parse Media RSS's `medium="image"`, so this is decided by the
    /// MIME type, or failing that the URL's extension.
    Image,
    /// Just a link.
    Link,
}

/// Fetch the feed at `feed_url` and parse it into a [`FeedView`].
///
/// # Errors
/// [`ReaderError::Download`] if it cannot be fetched (including an HTTP error status), and
/// [`ReaderError::Parse`] if it is not a feed.
pub async fn fetch_feed(
    http_client: &reqwest::Client,
    feed_url: &str,
) -> Result<FeedView, ReaderError> {
    let to_download_error = |source| ReaderError::Download {
        feed_url: feed_url.to_string(),
        source,
    };
    let response = http_client
        .get(feed_url)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(to_download_error)?;
    let body = response.bytes().await.map_err(to_download_error)?;
    parse_feed(&body, feed_url)
}

/// Parse `body`, fetched from `feed_url`, into a [`FeedView`]. Relative URLs in the feed resolve
/// against `feed_url`.
///
/// # Errors
/// [`ReaderError::Parse`] if `body` is not a feed.
pub fn parse_feed(body: &[u8], feed_url: &str) -> Result<FeedView, ReaderError> {
    let feed = feed_rs::parser::Builder::new()
        .base_uri(Some(feed_url))
        .build()
        .parse(body)
        .map_err(|source| ReaderError::Parse {
            feed_url: feed_url.to_string(),
            source,
        })?;
    Ok(feed_view(feed, feed_url))
}

fn feed_view(feed: Feed, feed_url: &str) -> FeedView {
    let artwork_url = feed
        .logo
        .as_ref()
        .or(feed.icon.as_ref())
        .map(|image| image.uri.clone());
    let mut entries: Vec<&Entry> = feed.entries.iter().collect();
    if entries.iter().all(|entry| entry_date(entry).is_some()) {
        entries.sort_by_key(|entry| std::cmp::Reverse(entry_date(entry)));
    }
    let text_format = TextFormat::of(&feed);
    FeedView {
        feed_url: feed_url.to_string(),
        title: feed.title.as_ref().map(|text| text.content.clone()),
        description_html: feed
            .description
            .as_ref()
            .map(|text| text_format.as_html(text)),
        link: web_page_link(&feed.links),
        artwork_url,
        items: entries
            .into_iter()
            .map(|entry| item_view(entry, text_format))
            .collect(),
    }
}

fn entry_date(entry: &Entry) -> Option<jiff::Timestamp> {
    entry
        .published
        .as_ref()
        .or(entry.updated.as_ref())
        .map(jiff::ZonedDateTime::timestamp)
}

/// How to read a feed's texts. `feed-rs` labels every RSS text `text/plain`, but RSS descriptions
/// are HTML by convention, and podcast and blog feeds put HTML in them. Atom says which it is
/// (`type="text"` or `"html"`), so only there is `text/plain` to be believed and escaped.
#[derive(Debug, Clone, Copy)]
struct TextFormat {
    plain_text_label_is_trustworthy: bool,
}

impl TextFormat {
    fn of(feed: &Feed) -> Self {
        Self {
            plain_text_label_is_trustworthy: feed.feed_type == FeedType::Atom,
        }
    }

    fn as_html(self, text: &Text) -> String {
        self.body_as_html(&text.content, &text.content_type.essence().to_string())
    }

    fn body_as_html(self, body: &str, content_type: &str) -> String {
        if self.plain_text_label_is_trustworthy && content_type == "text/plain" {
            escape_html(body)
        } else {
            body.to_string()
        }
    }
}

fn item_view(entry: &Entry, text_format: TextFormat) -> ItemView {
    let duration_seconds = entry
        .media
        .iter()
        .find_map(|media| {
            media
                .duration
                .or_else(|| media.content.iter().find_map(|content| content.duration))
        })
        .map(|duration| duration.as_secs());
    ItemView {
        id: entry.id.clone(),
        title: entry.title.as_ref().map(|text| text.content.clone()),
        link: web_page_link(&entry.links),
        published: entry_date(entry).map(|date| date.to_string()),
        duration_seconds,
        duration_text: duration_seconds.map(format_duration),
        image_url: entry
            .media
            .iter()
            .flat_map(|media| &media.thumbnails)
            .map(|thumbnail| thumbnail.image.uri.clone())
            .next(),
        summary_html: entry.summary.as_ref().map(|text| text_format.as_html(text)),
        content_html: entry.content.as_ref().and_then(|content| {
            let body = content.body.as_ref()?;
            Some(text_format.body_as_html(body, &content.content_type.essence().to_string()))
        }),
        enclosures: enclosures(entry),
    }
}

/// The link to a web page: the first that is not `rel="self"` or another non-page relation.
fn web_page_link(links: &[Link]) -> Option<String> {
    links
        .iter()
        .find(|link| matches!(link.rel.as_deref(), None | Some("alternate")))
        .or(links.first())
        .map(|link| link.href.clone())
}

fn escape_html(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            other => escaped.push(other),
        }
    }
    escaped
}

/// RSS `<enclosure>`s and Media RSS content (which `feed-rs` puts in `entry.media`), then Atom
/// `rel="enclosure"` links (which it leaves in `entry.links`). Each URL once: podcast feeds often
/// list an episode both as `<enclosure>` and `<media:content>`.
fn enclosures(entry: &Entry) -> Vec<EnclosureView> {
    let media_files = entry
        .media
        .iter()
        .flat_map(|media| &media.content)
        .filter_map(|content| {
            Some((
                content.url.as_ref()?.to_string(),
                content.content_type.as_ref().map(ToString::to_string),
                content.size,
            ))
        });
    let atom_enclosure_links = entry
        .links
        .iter()
        .filter(|link| link.rel.as_deref() == Some("enclosure"))
        .map(|link| (link.href.clone(), link.media_type.clone(), link.length));
    let mut seen_urls = HashSet::new();
    media_files
        .chain(atom_enclosure_links)
        .filter(|(url, _, _)| seen_urls.insert(url.clone()))
        .map(|(url, content_type, byte_length)| EnclosureView {
            display_as: display_as(content_type.as_deref(), &url),
            url,
            content_type,
            byte_length,
        })
        .collect()
}

fn display_as(content_type: Option<&str>, url: &str) -> EnclosureDisplay {
    match content_type.and_then(|content_type| content_type.split('/').next()) {
        Some("audio") => return EnclosureDisplay::Audio,
        Some("video") => return EnclosureDisplay::Video,
        Some("image") => return EnclosureDisplay::Image,
        _ => {}
    }
    let path = url.split(['?', '#']).next().unwrap_or(url);
    let extension = path
        .rsplit_once('.')
        .map(|(_, extension)| extension.to_ascii_lowercase());
    match extension.as_deref() {
        Some("mp3" | "m4a" | "aac" | "ogg" | "oga" | "opus" | "flac" | "wav") => {
            EnclosureDisplay::Audio
        }
        Some("mp4" | "m4v" | "webm" | "mov" | "ogv") => EnclosureDisplay::Video,
        Some("jpg" | "jpeg" | "png" | "gif" | "webp" | "avif" | "svg") => EnclosureDisplay::Image,
        _ => EnclosureDisplay::Link,
    }
}

/// `h:mm:ss`, or `m:ss` under an hour.
fn format_duration(total_seconds: u64) -> String {
    let (hours, minutes, seconds) = (
        total_seconds / 3600,
        total_seconds / 60 % 60,
        total_seconds % 60,
    );
    if hours > 0 {
        format!("{hours}:{minutes:02}:{seconds:02}")
    } else {
        format!("{minutes}:{seconds:02}")
    }
}

#[cfg(test)]
mod test {
    use super::*;

    const FEED_URL: &str = "https://example.com/feed.xml";

    fn parse(xml: &str) -> FeedView {
        parse_feed(xml.as_bytes(), FEED_URL).unwrap()
    }

    const PODCAST: &str = r#"<?xml version="1.0"?>
        <rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"
             xmlns:media="http://search.yahoo.com/mrss/"><channel>
        <title>A podcast</title><link>https://example.com/</link>
        <description>&lt;p&gt;Weekly&lt;/p&gt;</description>
        <itunes:image href="https://example.com/artwork.png"/>
        <item><guid>ep1</guid><title>Episode 1</title>
          <pubDate>Mon, 06 Jan 2025 00:00:00 GMT</pubDate>
          <enclosure url="https://example.com/1.mp3" length="1234" type="audio/mpeg"/>
          <media:content url="https://example.com/1.mp3" fileSize="1234" type="audio/mpeg"/>
          <itunes:image href="https://example.com/ep1.jpg"/>
          <itunes:duration>1:02:03</itunes:duration></item>
        <item><guid>ep2</guid><title>Episode 2</title>
          <pubDate>Mon, 13 Jan 2025 00:00:00 GMT</pubDate>
          <!-- feed-rs drops an item's iTunes tags when it has no enclosure. -->
          <enclosure url="https://example.com/2.mp3" length="99" type="audio/mpeg"/>
          <itunes:duration>0:03:41</itunes:duration></item>
        </channel></rss>"#;

    #[test]
    fn a_podcast_feed_has_artwork_episode_images_durations_and_one_player_per_file() {
        let feed = parse(PODCAST);
        assert_eq!(feed.title.as_deref(), Some("A podcast"));
        assert_eq!(feed.description_html.as_deref(), Some("<p>Weekly</p>"));
        assert_eq!(feed.link.as_deref(), Some("https://example.com/"));
        assert_eq!(
            feed.artwork_url.as_deref(),
            Some("https://example.com/artwork.png")
        );
        let ids: Vec<&str> = feed.items.iter().map(|item| item.id.as_str()).collect();
        assert_eq!(ids, ["ep2", "ep1"], "newest first");

        let episode = &feed.items[1];
        assert_eq!(episode.duration_seconds, Some(3723));
        assert_eq!(episode.duration_text.as_deref(), Some("1:02:03"));
        assert_eq!(
            episode.image_url.as_deref(),
            Some("https://example.com/ep1.jpg")
        );
        assert_eq!(episode.published.as_deref(), Some("2025-01-06T00:00:00Z"));
        assert_eq!(
            episode.enclosures,
            [EnclosureView {
                url: "https://example.com/1.mp3".to_string(),
                content_type: Some("audio/mpeg".to_string()),
                byte_length: Some(1234),
                display_as: EnclosureDisplay::Audio,
            }]
        );
        assert_eq!(feed.items[0].duration_text.as_deref(), Some("3:41"));
    }

    #[test]
    fn a_blog_feed_keeps_its_content_html_and_shows_media_images_as_images() {
        let feed = parse(
            r#"<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/"
                 xmlns:media="http://search.yahoo.com/mrss/"><channel><title>A blog</title>
            <item><guid>post</guid><title>A post</title><description>Short</description>
              <content:encoded><![CDATA[<p>Hi <img src="/a.png"> and <img src="b.jpg"></p>]]>
              </content:encoded>
              <media:content url="https://example.com/featured.jpg" medium="image"/>
            </item></channel></rss>"#,
        );
        let post = &feed.items[0];
        assert_eq!(post.summary_html.as_deref(), Some("Short"));
        assert_eq!(
            post.content_html.as_deref().map(str::trim),
            Some(r#"<p>Hi <img src="/a.png"> and <img src="b.jpg"></p>"#)
        );
        assert_eq!(post.enclosures.len(), 1);
        assert_eq!(post.enclosures[0].display_as, EnclosureDisplay::Image);
        assert_eq!(post.image_url, None);
    }

    #[test]
    fn an_atom_feed_escapes_plain_text_and_skips_self_links() {
        let feed = parse(
            r#"<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom">
            <title>An Atom feed</title><subtitle>a &lt; b</subtitle>
            <link rel="self" href="https://example.com/atom.xml"/>
            <link href="https://example.com/"/><logo>https://example.com/logo.png</logo>
            <id>urn:feed</id><updated>2025-01-02T00:00:00Z</updated>
            <entry><id>urn:entry</id><title>Entry</title><updated>2025-01-02T00:00:00Z</updated>
              <link rel="enclosure" type="video/mp4" href="https://example.com/v.mp4"/>
              <link href="https://example.com/entry"/>
              <summary type="text">1 &lt; 2</summary>
              <content type="html">&lt;b&gt;bold&lt;/b&gt;</content></entry>
            </feed>"#,
        );
        assert_eq!(feed.description_html.as_deref(), Some("a &lt; b"));
        assert_eq!(feed.link.as_deref(), Some("https://example.com/"));
        assert_eq!(
            feed.artwork_url.as_deref(),
            Some("https://example.com/logo.png")
        );
        let entry = &feed.items[0];
        assert_eq!(entry.link.as_deref(), Some("https://example.com/entry"));
        assert_eq!(entry.summary_html.as_deref(), Some("1 &lt; 2"));
        assert_eq!(entry.content_html.as_deref(), Some("<b>bold</b>"));
        assert_eq!(entry.enclosures[0].display_as, EnclosureDisplay::Video);
    }

    /// The shape `hyperrss-aggregator` writes (`aggregator/src/rss.rs`): every URL on the
    /// aggregator, iTunes tags for artwork, episode image and duration in seconds.
    #[test]
    fn an_aggregator_feed_is_read_like_any_other() {
        let feed = parse(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/"
                 xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd">
            <channel>
            <title>Skeptoid</title><link>https://skeptoid.com/</link>
            <description>&lt;p&gt;Science&lt;/p&gt;</description>
            <generator>hyperrss-aggregator</generator>
            <image><url>http://127.0.0.1:8080/feeds/F/image</url><title>Skeptoid</title>
              <link>https://skeptoid.com/</link></image>
            <itunes:image href="http://127.0.0.1:8080/feeds/F/image"/>
            <item><title>Episode</title><guid isPermaLink="false">guid-1</guid>
              <pubDate>Thu, 2 Jan 2025 03:04:05 +0000</pubDate>
              <enclosure url="http://127.0.0.1:8080/feeds/F/items/K/enclosures/0"
                         length="31700000" type="audio/mpeg"/>
              <itunes:image href="http://127.0.0.1:8080/feeds/F/items/K/image"/>
              <itunes:duration>971</itunes:duration></item>
            </channel></rss>"#,
        );
        assert_eq!(
            feed.artwork_url.as_deref(),
            Some("http://127.0.0.1:8080/feeds/F/image")
        );
        let episode = &feed.items[0];
        assert_eq!(episode.duration_text.as_deref(), Some("16:11"));
        assert_eq!(
            episode.image_url.as_deref(),
            Some("http://127.0.0.1:8080/feeds/F/items/K/image")
        );
        assert_eq!(episode.enclosures[0].byte_length, Some(31_700_000));
        assert_eq!(episode.enclosures[0].display_as, EnclosureDisplay::Audio);
    }

    /// Apple allows `MM:SS` and `M:SS`, and real feeds use them (Skeptoid: `16:11`). `feed-rs`
    /// 3.1 read `16:11` as 16 seconds, and dropped an episode's iTunes duration and image unless it
    /// also had an iTunes title or summary, as this one does not. Both are fixed in the patched
    /// `feed-rs` (workspace `Cargo.toml`).
    #[test]
    fn a_minutes_and_seconds_duration_without_an_itunes_title_is_read() {
        let feed = parse(
            r#"<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd">
            <channel><title>T</title><item><guid>a</guid>
            <enclosure url="https://example.com/a.mp3" length="1" type="audio/mpeg"/>
            <itunes:duration>16:11</itunes:duration></item></channel></rss>"#,
        );
        assert_eq!(feed.items[0].duration_seconds, Some(16 * 60 + 11));
    }

    #[test]
    fn not_a_feed_is_a_parse_error() {
        let error = parse_feed(b"<html>nope</html>", FEED_URL).unwrap_err();
        assert!(matches!(error, ReaderError::Parse { .. }), "{error:?}");
    }

    #[test]
    fn durations_format_as_hours_minutes_seconds() {
        assert_eq!(format_duration(0), "0:00");
        assert_eq!(format_duration(59), "0:59");
        assert_eq!(format_duration(3600), "1:00:00");
        assert_eq!(format_duration(36_061), "10:01:01");
    }
}
