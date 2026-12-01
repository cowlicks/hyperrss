//! Rendering a `hyperrss/rss-feed` feed as an RSS 2.0 document.

use hyperrss::BlobKey;
use hyperrss_import::{
    RssFeedMetadata, RssItemData, RssItemMetadata,
    html_media::{RewritingError, rewrite_media_urls_in_html},
};

/// An item to render: its decoded RSS-item data, and what RSS needs to know about its first
/// enclosure, which the item itself does not hold.
pub(crate) struct RenderItem {
    pub(crate) metadata: RssItemMetadata,
    pub(crate) data: RssItemData,
    /// `None` if it has no enclosures, or its first could not be found.
    pub(crate) first_enclosure: Option<RenderEnclosure>,
}

/// An enclosure as RSS's `<enclosure>` needs it.
pub(crate) struct RenderEnclosure {
    pub(crate) blob_key: BlobKey,
    pub(crate) byte_length: u64,
    pub(crate) content_type: Option<String>,
}

/// The RSS 2.0 document for a feed. `feed_url` is the absolute URL the feed is served at, under
/// which file URLs are built (see [`blob_url`]).
///
/// An item's first enclosure becomes its `<enclosure>`: RSS 2.0 allows one, and players use only
/// the first. The item's `guid` is the source entry's id, so a client that followed the original
/// feed sees the same items. Blob references in an item's HTML become file URLs too.
///
/// # Errors
/// Only if an item's HTML could not be rewritten.
pub(crate) fn render_rss(
    feed_url: &str,
    metadata: &RssFeedMetadata,
    items: &[RenderItem],
) -> Result<String, RewritingError> {
    let feed_base = feed_url.trim_end_matches("/rss.xml");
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
        let image_url = blob_url(feed_base, image);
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
        render_item(&mut xml, feed_base, item)?;
    }
    xml.push_str("</channel>\n</rss>\n");
    Ok(xml)
}

/// The URL, under a feed's base URL, that the blob `blob_key` is served at.
pub(crate) fn blob_url(feed_base: &str, blob_key: &BlobKey) -> String {
    format!("{feed_base}/blobs/{blob_key}")
}

/// `html` with each blob reference in a media URL replaced by the blob's URL.
fn html_with_blob_urls(feed_base: &str, html: &str) -> Result<String, RewritingError> {
    rewrite_media_urls_in_html(html, |url| {
        let blob_key = BlobKey::from_reference(url).ok()?;
        Some(blob_url(feed_base, &blob_key))
    })
}

fn render_item(xml: &mut String, feed_base: &str, item: &RenderItem) -> Result<(), RewritingError> {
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
            &html_with_blob_urls(feed_base, summary)?,
        );
    }
    if let Some(content) = &item.data.content {
        element(
            xml,
            "content:encoded",
            &html_with_blob_urls(feed_base, content)?,
        );
    }
    if let Some(enclosure) = &item.first_enclosure {
        let url = blob_url(feed_base, &enclosure.blob_key);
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
        itunes_image(xml, &blob_url(feed_base, image));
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

    fn render(feed_url: &str, metadata: &RssFeedMetadata, items: &[RenderItem]) -> String {
        render_rss(feed_url, metadata, items).unwrap()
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
