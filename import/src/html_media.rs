//! Finding and replacing the URLs of media embedded in an item's HTML.
//!
//! The importer uses this to store each embedded file as a blob and point the HTML at its blob
//! reference, and the aggregator to point blob references at its own URLs. Both go through
//! [`rewrite_media_urls_in_html`], so they agree on which URLs count as media.
//!
//! Media URLs are the values of these attributes: `<img src srcset>`, `<source src srcset>` (in
//! `<picture>`, `<video>` and `<audio>`), `<video src poster>`, `<audio src>` and `<track src>`.
//! Each candidate URL of a `srcset` counts on its own. Left alone: links (`<a href>`), which a
//! reader may never follow; embedded pages (`<iframe>`, `<embed>`, `<object>`), which are not
//! files; and CSS `url()`s.
//!
//! URLs are passed around as written in the HTML, so they may hold entities such as `&amp;`. Use
//! [`decode_html_attribute`] for the URL they stand for.

use std::cell::RefCell;

use lol_html::{RewriteStrSettings, element, html_content::Element};
// Re-exported because the functions here return it.
pub use lol_html::errors::RewritingError;

/// Each element whose attributes may hold media URLs, with those attributes.
const MEDIA_URL_ATTRIBUTES: [(&str, &[&str]); 5] = [
    ("img", &["src", "srcset"]),
    ("source", &["src", "srcset"]),
    ("video", &["src", "poster"]),
    ("audio", &["src"]),
    ("track", &["src"]),
];

/// Every media URL in `html`, each once, in the order they appear, as written in the HTML.
pub fn media_urls_in_html(html: &str) -> Result<Vec<String>, RewritingError> {
    let found = RefCell::new(Vec::<String>::new());
    rewrite_media_urls_in_html(html, |url| {
        let mut found = found.borrow_mut();
        if !found.iter().any(|seen| seen == url) {
            found.push(url.to_string());
        }
        None
    })?;
    Ok(found.into_inner())
}

/// `html` with each media URL for which `replacement_for` returns `Some` replaced by that. The
/// rest of the HTML, including every attribute with no replaced URL, is left byte for byte as it
/// was. `replacement_for` gets each URL as written in the HTML, and its replacement is written as
/// given, so it must already be entity-encoded if it needs to be (only `"` is escaped for it).
pub fn rewrite_media_urls_in_html(
    html: &str,
    replacement_for: impl Fn(&str) -> Option<String>,
) -> Result<String, RewritingError> {
    let rewrite_element = |element: &mut Element<'_, '_>, attribute_names: &[&str]| {
        for &attribute_name in attribute_names {
            let Some(value) = element.get_attribute(attribute_name) else {
                continue;
            };
            let rewritten = if attribute_name == "srcset" {
                rewrite_srcset(&value, &replacement_for)
            } else {
                replacement_for(value.trim())
            };
            if let Some(rewritten) = rewritten {
                element
                    .set_attribute(attribute_name, &rewritten)
                    .expect("the attribute name was read from this element, so it is valid");
            }
        }
    };
    // Not strict: strict mode refuses the rare markup whose parse is ambiguous to a streaming
    // parser, and a feed's HTML is whatever its author wrote. At worst a URL there is missed.
    let mut settings = RewriteStrSettings::new().with_strict(false);
    for &(element_name, attribute_names) in &MEDIA_URL_ATTRIBUTES {
        settings =
            settings.append_element_content_handler(element!(element_name, move |element| {
                rewrite_element(element, attribute_names);
                Ok(())
            }));
    }
    lol_html::rewrite_str(html, settings)
}

/// `srcset` with each replaced candidate URL, or `None` if no URL was replaced.
fn rewrite_srcset(
    srcset: &str,
    replacement_for: &impl Fn(&str) -> Option<String>,
) -> Option<String> {
    let candidates = srcset_candidates(srcset);
    let mut any_replaced = false;
    let rewritten: Vec<String> = candidates
        .iter()
        .map(|&(url, descriptors)| {
            let url = match replacement_for(url) {
                Some(replacement) => {
                    any_replaced = true;
                    replacement
                }
                None => url.to_string(),
            };
            match descriptors {
                "" => url,
                descriptors => format!("{url} {descriptors}"),
            }
        })
        .collect();
    any_replaced.then(|| rewritten.join(", "))
}

/// The candidates of a `srcset`, each as its URL and its descriptors (such as `2x` or `640w`, or
/// empty), following the outline of the HTML spec's parser: a URL is a run of non-whitespace, a
/// URL ending in commas has no descriptors, and otherwise its descriptors run to the next comma.
/// (The spec also lets descriptors hold commas inside parentheses, which no browser uses.)
fn srcset_candidates(srcset: &str) -> Vec<(&str, &str)> {
    let mut candidates = Vec::new();
    let mut rest = srcset;
    loop {
        rest = rest.trim_start_matches(|character: char| {
            character.is_ascii_whitespace() || character == ','
        });
        if rest.is_empty() {
            return candidates;
        }
        let url_end = rest
            .find(|character: char| character.is_ascii_whitespace())
            .unwrap_or(rest.len());
        let (url, after_url) = rest.split_at(url_end);
        if url.ends_with(',') {
            candidates.push((url.trim_end_matches(','), ""));
            rest = after_url;
            continue;
        }
        let descriptors_end = after_url.find(',').unwrap_or(after_url.len());
        let (descriptors, after_descriptors) = after_url.split_at(descriptors_end);
        candidates.push((url, descriptors.trim()));
        rest = after_descriptors;
    }
}

/// The text an HTML attribute value stands for: `value` with its character references (`&amp;`,
/// `&#38;`, ...) decoded. Only XML's five named references are known, which are the ones that
/// turn up in URLs. A value that cannot be decoded is returned as it is.
pub fn decode_html_attribute(value: &str) -> String {
    quick_xml::escape::unescape(value)
        .map(|decoded| decoded.into_owned())
        .unwrap_or_else(|_| value.to_string())
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn every_kind_of_media_url_is_found_once_in_order() {
        let html = r#"<p><img src="a.png" srcset="a.png 1x, a2.png 2x">
            <picture><source srcset="p.webp"><img src="p.jpg"></picture>
            <video src="v.mp4" poster="v.jpg"><source src="v.webm"><track src="v.vtt"></video>
            <audio src="s.mp3"></audio></p>"#;
        assert_eq!(
            media_urls_in_html(html).unwrap(),
            [
                "a.png", "a2.png", "p.webp", "p.jpg", "v.mp4", "v.jpg", "v.webm", "v.vtt", "s.mp3"
            ]
        );
    }

    #[test]
    fn links_embedded_pages_and_css_are_not_media() {
        let html = r#"<a href="x.mp3">x</a><iframe src="https://youtube.com/embed/1"></iframe>
            <embed src="e.swf"><object data="o.pdf"></object><div style="background: url(b.png)">
            <script src="s.js"></script><link href="l.css">"#;
        assert!(media_urls_in_html(html).unwrap().is_empty());
    }

    #[test]
    fn only_replaced_urls_change() {
        let html = r#"<p class=x>Hi &amp; bye <IMG SRC='a.png' alt="A"> <img src="keep.png"></p>"#;
        let rewritten = rewrite_media_urls_in_html(html, |url| {
            (url == "a.png").then(|| "hyperrss-blob:abc".to_string())
        })
        .unwrap();
        assert_eq!(
            rewritten,
            r#"<p class=x>Hi &amp; bye <IMG SRC="hyperrss-blob:abc" alt="A"> <img src="keep.png"></p>"#
        );
    }

    #[test]
    fn html_with_nothing_replaced_is_unchanged() {
        let html = "<p>unclosed <b>tags <img src=a.png>& stray < brackets";
        assert_eq!(rewrite_media_urls_in_html(html, |_| None).unwrap(), html);
    }

    #[test]
    fn srcset_candidates_are_replaced_one_by_one() {
        let html = r#"<img srcset="a.png 1x,b.png 2x, c.png">"#;
        let rewritten =
            rewrite_media_urls_in_html(html, |url| (url != "b.png").then(|| format!("new-{url}")))
                .unwrap();
        assert_eq!(
            rewritten,
            r#"<img srcset="new-a.png 1x, b.png 2x, new-c.png">"#
        );
    }

    #[test]
    fn srcset_parsing_follows_the_spec_outline() {
        assert_eq!(
            srcset_candidates(" a.png 640w 2x ,b.png,c.png, https://x/d,e.png 3x "),
            [
                ("a.png", "640w 2x"),
                ("b.png,c.png", ""),
                ("https://x/d,e.png", "3x"),
            ]
        );
        assert_eq!(
            srcset_candidates("a.png, b.png"),
            [("a.png", ""), ("b.png", "")]
        );
        assert!(srcset_candidates(" , ").is_empty());
    }

    #[test]
    fn attribute_values_are_decoded_to_urls() {
        assert_eq!(
            decode_html_attribute("https://x/i.png?a=1&amp;b=2&#38;c=3"),
            "https://x/i.png?a=1&b=2&c=3"
        );
        assert_eq!(decode_html_attribute("a&nbsp;b"), "a&nbsp;b");
    }
}
