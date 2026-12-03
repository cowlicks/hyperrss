//! Rendering a `hyperrss/rss-feed` feed as an RSS 2.0 document: [`rss_document`].

use futures_lite::StreamExt;
use hyperrss::{BlobKey, FeedError, FeedItem, KeyedBlobsError, Kind, Peer};
use hyperrss_import::{
    RSS_FEED_KIND, RSS_FEED_KIND_VERSION, RSS_ITEM_KIND, RSS_ITEM_KIND_VERSION, RssFeedMetadata,
    RssItemData, RssItemMetadata,
    html_media::{RewritingError, rewrite_media_urls_in_html},
};
use thiserror::Error;
use tracing::warn;

/// Why [`rss_document`] could not render a feed.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum RssDocumentError {
    /// The feed has no metadata yet, so it has no feed kind: not fetched, or not written yet.
    #[error("the feed has no metadata yet")]
    NoMetadata,
    /// The feed is not a `hyperrss/rss-feed` of a version this crate knows.
    #[error("the feed is of feed kind {} version {}, which is not rendered as RSS", .0.name, .0.version)]
    NotAnRssFeed(Kind),
    /// The feed's metadata is of the RSS feed kind but could not be read as it.
    #[error("could not read the feed's metadata: {0}")]
    InvalidMetadata(#[source] serde_json::Error),
    /// Reading the feed failed.
    #[error("could not read the feed: {0}")]
    Feed(#[from] FeedError),
    /// Looking up an enclosure failed.
    #[error("could not look up an enclosure: {0}")]
    KeyedBlobs(#[from] KeyedBlobsError),
    /// An item's HTML could not be rewritten.
    #[error("could not rewrite an item's HTML: {0}")]
    HtmlRewriting(#[from] RewritingError),
}

/// `peer`'s feed as an RSS 2.0 document of its newest `item_limit` items, for an application to
/// serve. Items of other kinds are left out.
///
/// The document refers to files by URL, and how files are served is up to the application:
/// `feed_url` is the URL the document will be served at, and `blob_url_for` gives the URL a blob
/// is served at. Blob references in items' HTML become those URLs too.
///
/// An item's first enclosure becomes its `<enclosure>`: RSS 2.0 allows one, and players use only
/// the first. Its size and type come from `blob_keys`, cached by
/// [`KeyedBlobs`](hyperrss::KeyedBlobs), so only a feed's first render looks each one up. The
/// item's `guid` is the source entry's id, so a client that followed the original feed sees the
/// same items.
///
/// Reads at the newest length `peer` knows, so blocks it does not hold are fetched from peers:
/// bound the wait with a timeout.
pub async fn rss_document(
    peer: &Peer,
    feed_url: &str,
    item_limit: usize,
    blob_url_for: impl Fn(&BlobKey) -> String,
) -> Result<String, RssDocumentError> {
    let feed_metadata = rss_feed_metadata(peer).await?;
    let mut items = Vec::new();
    let mut stream = Box::pin(peer.feed().newest_first().await?);
    while items.len() < item_limit {
        let Some(item) = stream.next().await else {
            break;
        };
        let Some((metadata, data)) = rss_item(item?) else {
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
    Ok(render_rss(feed_url, &blob_url_for, &feed_metadata, &items)?)
}

/// The enclosure `blob_key` as RSS needs it. `None` if `blob_keys` does not have it, which a
/// correct writer never causes.
async fn render_enclosure(
    peer: &Peer,
    blob_key: &BlobKey,
) -> Result<Option<RenderEnclosure>, KeyedBlobsError> {
    let Some(entry) = peer.keyed_blobs().get_entry(blob_key).await? else {
        warn!(%blob_key, "leaving out an enclosure that is not in blob_keys");
        return Ok(None);
    };
    Ok(Some(RenderEnclosure {
        blob_key: blob_key.clone(),
        byte_length: entry.id.byte_length,
        content_type: entry.content_type().map(ToString::to_string),
    }))
}

/// The feed's metadata, if it is a feed kind this version renders as RSS.
async fn rss_feed_metadata(peer: &Peer) -> Result<RssFeedMetadata, RssDocumentError> {
    let metadata = peer
        .feed()
        .metadata()
        .await?
        .ok_or(RssDocumentError::NoMetadata)?;
    let kind = &metadata.kind;
    if kind.name != RSS_FEED_KIND || kind.version > RSS_FEED_KIND_VERSION {
        return Err(RssDocumentError::NotAnRssFeed(metadata.kind));
    }
    serde_json::from_value(metadata.data).map_err(RssDocumentError::InvalidMetadata)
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

/// An item to render: its decoded RSS-item data, and what RSS needs to know about its first
/// enclosure, which the item itself does not hold.
struct RenderItem {
    metadata: RssItemMetadata,
    data: RssItemData,
    /// `None` if it has no enclosures, or its first could not be found.
    first_enclosure: Option<RenderEnclosure>,
}

/// An enclosure as RSS's `<enclosure>` needs it.
struct RenderEnclosure {
    blob_key: BlobKey,
    byte_length: u64,
    content_type: Option<String>,
}

/// Gives the URL a blob is served at.
type BlobUrlFor<'a> = &'a dyn Fn(&BlobKey) -> String;

/// The RSS 2.0 document for a feed, as [`rss_document`] describes.
fn render_rss(
    feed_url: &str,
    blob_url_for: BlobUrlFor<'_>,
    metadata: &RssFeedMetadata,
    items: &[RenderItem],
) -> Result<String, RewritingError> {
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <rss version=\"2.0\" xmlns:content=\"http://purl.org/rss/1.0/modules/content/\" \
         xmlns:itunes=\"http://www.itunes.com/dtds/podcast-1.0.dtd\">\n\
         <channel>\n",
    );
    // RSS 2.0 requires all three of these, so each has a fallback.
    element(
        &mut xml,
        "title",
        metadata.title.as_deref().unwrap_or(feed_url),
    );
    element(
        &mut xml,
        "link",
        metadata.link.as_deref().unwrap_or(feed_url),
    );
    element(
        &mut xml,
        "description",
        metadata.description.as_deref().unwrap_or_default(),
    );
    element(&mut xml, "generator", "hyperrss-aggregator");
    if let Some(image) = &metadata.image {
        let image_url = blob_url_for(image);
        // RSS 2.0's `<image>` requires a title and link, which must match the channel's.
        xml.push_str("<image>\n");
        element(&mut xml, "url", &image_url);
        element(
            &mut xml,
            "title",
            metadata.title.as_deref().unwrap_or(feed_url),
        );
        element(
            &mut xml,
            "link",
            metadata.link.as_deref().unwrap_or(feed_url),
        );
        xml.push_str("</image>\n");
        itunes_image(&mut xml, &image_url);
    }
    for item in items {
        render_item(&mut xml, blob_url_for, item)?;
    }
    xml.push_str("</channel>\n</rss>\n");
    Ok(xml)
}

/// `html` with each blob reference in a media URL replaced by the blob's URL.
fn html_with_blob_urls(blob_url_for: BlobUrlFor<'_>, html: &str) -> Result<String, RewritingError> {
    rewrite_media_urls_in_html(html, |url| {
        let blob_key = BlobKey::from_reference(url).ok()?;
        Some(blob_url_for(&blob_key))
    })
}

fn render_item(
    xml: &mut String,
    blob_url_for: BlobUrlFor<'_>,
    item: &RenderItem,
) -> Result<(), RewritingError> {
    xml.push_str("<item>\n");
    if let Some(title) = &item.metadata.title {
        element(xml, "title", title);
    }
    if let Some(link) = &item.data.link {
        element(xml, "link", link);
    }
    xml.push_str(&format!(
        "<guid isPermaLink=\"false\">{}</guid>\n",
        escape(&item.data.source_id)
    ));
    let published = item
        .metadata
        .published
        .as_deref()
        .and_then(rfc2822_from_rfc3339);
    if let Some(published) = published {
        element(xml, "pubDate", &published);
    }
    if let Some(summary) = &item.data.summary {
        element(
            xml,
            "description",
            &html_with_blob_urls(blob_url_for, summary)?,
        );
    }
    if let Some(content) = &item.data.content {
        element(
            xml,
            "content:encoded",
            &html_with_blob_urls(blob_url_for, content)?,
        );
    }
    if let Some(enclosure) = &item.first_enclosure {
        let url = blob_url_for(&enclosure.blob_key);
        let content_type = enclosure
            .content_type
            .as_deref()
            .unwrap_or("application/octet-stream");
        xml.push_str(&format!(
            "<enclosure url=\"{}\" length=\"{}\" type=\"{}\"/>\n",
            escape(&url),
            enclosure.byte_length,
            escape(content_type)
        ));
    }
    if let Some(image) = &item.data.image {
        itunes_image(xml, &blob_url_for(image));
    }
    if let Some(duration_seconds) = item.data.duration_seconds {
        element(xml, "itunes:duration", &duration_seconds.to_string());
    }
    xml.push_str("</item>\n");
    Ok(())
}

fn itunes_image(xml: &mut String, url: &str) {
    xml.push_str(&format!("<itunes:image href=\"{}\"/>\n", escape(url)));
}

fn element(xml: &mut String, name: &str, text: &str) {
    xml.push_str(&format!("<{name}>{}</{name}>\n", escape(text)));
}

/// Escape `text` for XML character data or a double-quoted attribute.
fn escape(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            c => escaped.push(c),
        }
    }
    escaped
}

/// RSS 2.0 dates are RFC 2822; the schema stores RFC 3339. `None` for a date that does not parse.
fn rfc2822_from_rfc3339(rfc3339: &str) -> Option<String> {
    chrono::DateTime::parse_from_rfc3339(rfc3339)
        .ok()
        .map(|date| date.to_rfc2822())
}

#[cfg(test)]
mod test {
    use super::*;

    fn item(title: &str, first_enclosure: Option<RenderEnclosure>) -> RenderItem {
        RenderItem {
            metadata: RssItemMetadata {
                title: Some(title.to_string()),
                published: Some("2025-01-02T03:04:05+00:00".to_string()),
            },
            data: RssItemData {
                source_id: "guid-1".to_string(),
                link: Some("https://example.com/1".to_string()),
                summary: Some("<p>a & b</p>".to_string()),
                content: None,
                enclosures: first_enclosure
                    .iter()
                    .map(|enclosure| enclosure.blob_key.clone())
                    .collect(),
                image: None,
                duration_seconds: None,
            },
            first_enclosure,
        }
    }

    fn feed_metadata() -> RssFeedMetadata {
        RssFeedMetadata {
            title: Some("A \"podcast\"".to_string()),
            description: None,
            link: Some("https://example.com".to_string()),
            image: None,
        }
    }

    /// Rendered with blobs served under `feed_url`'s directory, as `hyperrss-aggregator-http`
    /// serves them.
    fn render(feed_url: &str, metadata: &RssFeedMetadata, items: &[RenderItem]) -> String {
        let feed_base = feed_url.trim_end_matches("/rss.xml");
        let blob_url_for = |blob_key: &BlobKey| format!("{feed_base}/blobs/{blob_key}");
        render_rss(feed_url, &blob_url_for, metadata, items).unwrap()
    }

    #[test]
    fn artwork_episode_images_and_durations_are_rendered_as_itunes_tags_served_locally() {
        let artwork = BlobKey::of_blob(b"artwork");
        let episode_image = BlobKey::of_blob(b"episode");
        let mut metadata = feed_metadata();
        metadata.image = Some(artwork.clone());
        let mut episode = item("Episode 1", None);
        episode.data.image = Some(episode_image.clone());
        episode.data.duration_seconds = Some(3723);
        let xml = render("http://h/feeds/F/rss.xml", &metadata, &[episode]);

        assert!(
            xml.contains("xmlns:itunes=\"http://www.itunes.com/dtds/podcast-1.0.dtd\""),
            "{xml}"
        );
        assert!(
            xml.contains(&format!(
                "<image>\n<url>http://h/feeds/F/blobs/{artwork}</url>\n\
                 <title>A &quot;podcast&quot;</title>\n<link>https://example.com</link>\n</image>"
            )),
            "{xml}"
        );
        assert!(
            xml.contains(&format!(
                "<itunes:image href=\"http://h/feeds/F/blobs/{artwork}\"/>"
            )),
            "{xml}"
        );
        assert!(
            xml.contains(&format!(
                "<itunes:image href=\"http://h/feeds/F/blobs/{episode_image}\"/>"
            )),
            "{xml}"
        );
        assert!(
            xml.contains("<itunes:duration>3723</itunes:duration>"),
            "{xml}"
        );
    }

    #[test]
    fn a_feed_without_images_or_durations_has_no_image_tags() {
        let xml = render(
            "http://h/feeds/F/rss.xml",
            &feed_metadata(),
            &[item("E", None)],
        );
        assert!(!xml.contains("<image>"), "{xml}");
        assert!(!xml.contains("<itunes:image"), "{xml}");
        assert!(!xml.contains("<itunes:duration"), "{xml}");
    }

    #[test]
    fn a_feed_renders_as_rss_with_enclosures_served_locally() {
        let audio = BlobKey::of_blob(b"audio");
        let enclosure = RenderEnclosure {
            blob_key: audio.clone(),
            content_type: Some("audio/mpeg".to_string()),
            byte_length: 1234,
        };
        let xml = render(
            "http://localhost:8080/feeds/FEED/rss.xml",
            &feed_metadata(),
            &[item("Episode 1", Some(enclosure))],
        );

        assert!(
            xml.contains("<title>A &quot;podcast&quot;</title>"),
            "{xml}"
        );
        assert!(xml.contains("<description></description>"), "{xml}");
        assert!(xml.contains("<title>Episode 1</title>"), "{xml}");
        assert!(
            xml.contains("<guid isPermaLink=\"false\">guid-1</guid>"),
            "{xml}"
        );
        assert!(
            xml.contains("<pubDate>Thu, 2 Jan 2025 03:04:05 +0000</pubDate>"),
            "{xml}"
        );
        assert!(
            xml.contains("<description>&lt;p&gt;a &amp; b&lt;/p&gt;</description>"),
            "{xml}"
        );
        assert!(
            xml.contains(&format!(
                "<enclosure url=\"http://localhost:8080/feeds/FEED/blobs/{audio}\" \
                 length=\"1234\" type=\"audio/mpeg\"/>"
            )),
            "{xml}"
        );
    }

    #[test]
    fn blob_references_in_media_urls_become_blob_urls_and_nothing_else_changes() {
        let photo = BlobKey::of_blob(b"photo");
        let clip = BlobKey::of_blob(b"clip");
        let mut episode = item("E", None);
        episode.data.summary = Some(format!(
            r#"<img src="{}"> <p>{}</p>"#,
            photo.to_reference(),
            photo.to_reference()
        ));
        episode.data.content = Some(format!(
            r#"<video src="{}"></video><img src="https://example.com/kept.png">"#,
            clip.to_reference()
        ));
        let xml = render("http://h/feeds/F/rss.xml", &feed_metadata(), &[episode]);

        let escaped = |html: String| {
            html.replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;")
                .replace('"', "&quot;")
        };
        // Text that happens to look like a reference is left alone.
        let summary = format!(
            r#"<img src="http://h/feeds/F/blobs/{photo}"> <p>{}</p>"#,
            photo.to_reference()
        );
        assert!(
            xml.contains(&format!("<description>{}</description>", escaped(summary))),
            "{xml}"
        );
        let content = format!(
            r#"<video src="http://h/feeds/F/blobs/{clip}"></video><img src="https://example.com/kept.png">"#
        );
        assert!(
            xml.contains(&format!(
                "<content:encoded>{}</content:encoded>",
                escaped(content)
            )),
            "{xml}"
        );
    }

    /// Whatever a feed holds, the output must stay well-formed XML.
    #[test]
    fn markup_in_any_field_is_escaped() {
        let mut nasty = item("</title><script>", None);
        nasty.data.source_id = "a\"b'c".to_string();
        let xml = render("http://h/feeds/F/rss.xml", &feed_metadata(), &[nasty]);
        assert!(!xml.contains("<script>"), "{xml}");
        assert!(xml.contains("&lt;/title&gt;&lt;script&gt;"), "{xml}");
        assert!(xml.contains("a&quot;b&apos;c"), "{xml}");
    }
}
