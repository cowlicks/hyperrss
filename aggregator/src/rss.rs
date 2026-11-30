//! Rendering a `hyperrss/rss-feed` feed as an RSS 2.0 document.

use hyperrss::ItemKey;
use hyperrss_import::{RssFeedMetadata, RssItemData, RssItemMetadata};

/// An item to render: its key, for building enclosure URLs, and its decoded RSS-item data.
pub(crate) struct RenderItem {
    pub(crate) key: ItemKey,
    pub(crate) metadata: RssItemMetadata,
    pub(crate) data: RssItemData,
}

/// The RSS 2.0 document for a feed. `feed_url` is the absolute URL the feed is served at, under
/// which enclosure URLs are built (see [`enclosure_path`]).
///
/// An item's first enclosure becomes its `<enclosure>`: RSS 2.0 allows one, and players use only
/// the first. The item's `guid` is the source entry's id, so a client that followed the original
/// feed sees the same items.
pub(crate) fn render_rss(
    feed_url: &str,
    metadata: &RssFeedMetadata,
    items: &[RenderItem],
) -> String {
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
    if metadata.image.is_some() {
        let image_url = format!("{feed_base}/{FEED_IMAGE_PATH}");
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
        render_item(&mut xml, feed_base, item);
    }
    xml.push_str("</channel>\n</rss>\n");
    xml
}

/// The path, relative to a feed's base URL, that the feed's image is served at.
pub(crate) const FEED_IMAGE_PATH: &str = "image";

/// The path, relative to a feed's base URL, that an item's own image is served at.
pub(crate) fn item_image_path(item: ItemKey) -> String {
    format!("items/{item}/image")
}

/// The path, relative to a feed's base URL, that an item's `index`th enclosure is served at.
pub(crate) fn enclosure_path(item: ItemKey, index: usize) -> String {
    format!("items/{item}/enclosures/{index}")
}

fn render_item(xml: &mut String, feed_base: &str, item: &RenderItem) {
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
        element(xml, "description", summary);
    }
    if let Some(content) = &item.data.content {
        element(xml, "content:encoded", content);
    }
    if let Some(enclosure) = item.data.enclosures.first() {
        let url = format!("{feed_base}/{}", enclosure_path(item.key, 0));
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
    if item.data.image.is_some() {
        itunes_image(xml, &format!("{feed_base}/{}", item_image_path(item.key)));
    }
    if let Some(duration_seconds) = item.data.duration_seconds {
        element(xml, "itunes:duration", &duration_seconds.to_string());
    }
    xml.push_str("</item>\n");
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
    use hyperrss_import::StoredFile;

    use super::*;

    fn item(title: &str, enclosure: Option<StoredFile>) -> RenderItem {
        RenderItem {
            key: "9b2d8f0e-5c1a-4e7b-a2f3-0c9d8e7f6a5b".parse().unwrap(),
            metadata: RssItemMetadata {
                title: Some(title.to_string()),
                published: Some("2025-01-02T03:04:05+00:00".to_string()),
            },
            data: RssItemData {
                source_id: "guid-1".to_string(),
                link: Some("https://example.com/1".to_string()),
                summary: Some("<p>a & b</p>".to_string()),
                content: None,
                enclosures: enclosure.into_iter().collect(),
                image: None,
                duration_seconds: None,
            },
        }
    }

    fn feed_metadata() -> RssFeedMetadata {
        RssFeedMetadata {
            title: Some("A \"podcast\"".to_string()),
            description: None,
            link: Some("https://example.com".to_string()),
            source_url: "https://example.com/feed.xml".to_string(),
            image: None,
        }
    }

    fn image(name: &str) -> StoredFile {
        StoredFile {
            blob_key: name.to_string(),
            content_type: Some("image/png".to_string()),
            byte_length: 5,
            original_url: format!("https://example.com/{name}.png"),
        }
    }

    #[test]
    fn artwork_episode_images_and_durations_are_rendered_as_itunes_tags_served_locally() {
        let mut metadata = feed_metadata();
        metadata.image = Some(image("artwork"));
        let mut episode = item("Episode 1", None);
        episode.data.image = Some(image("episode"));
        episode.data.duration_seconds = Some(3723);
        let xml = render_rss("http://h/feeds/F/rss.xml", &metadata, &[episode]);

        assert!(
            xml.contains("xmlns:itunes=\"http://www.itunes.com/dtds/podcast-1.0.dtd\""),
            "{xml}"
        );
        assert!(
            xml.contains(
                "<image>\n<url>http://h/feeds/F/image</url>\n\
                 <title>A &quot;podcast&quot;</title>\n<link>https://example.com</link>\n</image>"
            ),
            "{xml}"
        );
        assert!(
            xml.contains("<itunes:image href=\"http://h/feeds/F/image\"/>"),
            "{xml}"
        );
        assert!(
            xml.contains(
                "<itunes:image href=\"http://h/feeds/F/items/\
                 9b2d8f0e-5c1a-4e7b-a2f3-0c9d8e7f6a5b/image\"/>"
            ),
            "{xml}"
        );
        assert!(
            xml.contains("<itunes:duration>3723</itunes:duration>"),
            "{xml}"
        );
        assert!(
            !xml.contains("example.com/artwork.png"),
            "the original host is not used"
        );
    }

    #[test]
    fn a_feed_without_images_or_durations_has_no_image_tags() {
        let xml = render_rss(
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
        let enclosure = StoredFile {
            blob_key: "abc".to_string(),
            content_type: Some("audio/mpeg".to_string()),
            byte_length: 1234,
            original_url: "https://example.com/a.mp3".to_string(),
        };
        let xml = render_rss(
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
            xml.contains(
                "<enclosure url=\"http://localhost:8080/feeds/FEED/items/\
                 9b2d8f0e-5c1a-4e7b-a2f3-0c9d8e7f6a5b/enclosures/0\" length=\"1234\" \
                 type=\"audio/mpeg\"/>"
            ),
            "{xml}"
        );
        assert!(
            !xml.contains("example.com/a.mp3"),
            "the original host is not used"
        );
    }

    /// Whatever a feed holds, the output must stay well-formed XML.
    #[test]
    fn markup_in_any_field_is_escaped() {
        let mut nasty = item("</title><script>", None);
        nasty.data.source_id = "a\"b'c".to_string();
        let xml = render_rss("http://h/feeds/F/rss.xml", &feed_metadata(), &[nasty]);
        assert!(!xml.contains("<script>"), "{xml}");
        assert!(xml.contains("&lt;/title&gt;&lt;script&gt;"), "{xml}");
        assert!(xml.contains("a&quot;b&apos;c"), "{xml}");
    }
}
