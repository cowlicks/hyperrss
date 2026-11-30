// Renders the feed served at /api/feed. Feed text is only ever inserted as text (textContent),
// never as HTML; item HTML goes into a sandboxed iframe (see renderItemHtml).
"use strict";

// The one place the page gets its data. In a Tauri app this becomes
// `window.__TAURI__.core.invoke("fetch_feed")`, returning the same FeedView.
async function loadFeed() {
  const response = await fetch("/api/feed", { cache: "no-store" });
  const body = await response.json();
  if (!response.ok) {
    throw new Error(body.error || `HTTP ${response.status}`);
  }
  return body;
}

function element(tag, properties = {}, children = []) {
  const node = document.createElement(tag);
  Object.assign(node, properties);
  for (const child of children) {
    if (child != null) node.append(child);
  }
  return node;
}

function formatDate(rfc3339) {
  const date = new Date(rfc3339);
  return Number.isNaN(date.getTime()) ? rfc3339 : date.toLocaleString();
}

function formatBytes(byteLength) {
  if (byteLength == null) return null;
  const units = ["B", "KB", "MB", "GB"];
  let value = byteLength;
  let unit = 0;
  while (value >= 1000 && unit < units.length - 1) {
    value /= 1000;
    unit += 1;
  }
  return `${value.toFixed(unit === 0 ? 0 : 1)} ${units[unit]}`;
}

function escapeAttribute(text) {
  return text.replace(/&/g, "&amp;").replace(/"/g, "&quot;").replace(/</g, "&lt;");
}

// Item HTML comes from the feed, so it is untrusted. It is shown in an iframe sandboxed without
// `allow-scripts`, so nothing in it can run, rather than sanitized, so that it renders exactly as
// published: this is a testing tool, and a sanitizer would hide what the feed really contains.
// `allow-same-origin` (safe without `allow-scripts`) lets this page size the frame to its content;
// links open in a new tab via <base target="_blank"> and `allow-popups`. The <base href> makes
// relative image URLs resolve against the item's page, as they would in a feed reader.
function renderItemHtml(html, baseUrl) {
  const frame = element("iframe", { className: "item-html", title: "item content" });
  frame.setAttribute("sandbox", "allow-same-origin allow-popups allow-popups-to-escape-sandbox");
  frame.setAttribute("referrerpolicy", "no-referrer");
  frame.srcdoc =
    `<!doctype html><meta charset="utf-8">` +
    `<base href="${escapeAttribute(baseUrl)}" target="_blank">` +
    `<style>html{color-scheme:light dark}body{margin:0;font:15px/1.5 system-ui,sans-serif;` +
    `overflow-wrap:anywhere}img,video,iframe{max-width:100%;height:auto}</style>` +
    html;
  frame.addEventListener("load", () => {
    const body = frame.contentDocument && frame.contentDocument.body;
    if (!body) return;
    const resize = () => {
      frame.style.height = `${frame.contentDocument.documentElement.scrollHeight}px`;
    };
    resize();
    // Images load after the frame does and change its height.
    new ResizeObserver(resize).observe(body);
  });
  return frame;
}

function renderEnclosure(enclosure) {
  const label = [enclosure.content_type, formatBytes(enclosure.byte_length)]
    .filter(Boolean)
    .join(", ");
  const link = element("a", { href: enclosure.url, textContent: enclosure.url.split("/").pop() || enclosure.url });
  link.target = "_blank";
  const caption = element("p", { className: "meta" }, [link, label ? element("span", { textContent: label }) : null]);
  let media = null;
  switch (enclosure.display_as) {
    case "audio":
      media = element("audio", { controls: true, preload: "none", src: enclosure.url });
      break;
    case "video":
      media = element("video", { controls: true, preload: "none", src: enclosure.url });
      break;
    case "image":
      media = element("img", { src: enclosure.url, alt: "", loading: "lazy" });
      break;
  }
  return element("div", { className: "enclosure" }, [media, caption]);
}

function renderItem(item, feedUrl) {
  const title = item.title || "(untitled)";
  const heading = element("h2", {}, [
    item.link ? element("a", { href: item.link, textContent: title, target: "_blank" }) : title,
  ]);
  const meta = element("p", { className: "meta" }, [
    item.published ? element("time", { dateTime: item.published, textContent: formatDate(item.published) }) : null,
    item.duration_text ? element("span", { textContent: item.duration_text }) : null,
  ]);
  const baseUrl = item.link || feedUrl;
  const children = [heading, meta];
  for (const enclosure of item.enclosures) children.push(renderEnclosure(enclosure));
  if (item.content_html) {
    if (item.summary_html && item.summary_html !== item.content_html) {
      children.push(renderItemHtml(item.summary_html, baseUrl));
      const details = element("details", {}, [element("summary", { textContent: "Full content" })]);
      // Rendered on first open: a hidden iframe would measure as zero height.
      details.addEventListener("toggle", () => {
        if (details.open && details.childElementCount === 1) {
          details.append(renderItemHtml(item.content_html, baseUrl));
        }
      });
      children.push(details);
    } else {
      children.push(renderItemHtml(item.content_html, baseUrl));
    }
  } else if (item.summary_html) {
    children.push(renderItemHtml(item.summary_html, baseUrl));
  }
  const image = item.image_url ? element("img", { className: "item-image", src: item.image_url, alt: "", loading: "lazy" }) : null;
  return element("article", { className: "item" }, [image, element("div", {}, children)]);
}

function renderFeed(feed) {
  document.title = feed.title || "hyperrss reader";
  document.getElementById("feed-title").textContent = feed.title || "(untitled feed)";
  const artwork = document.getElementById("feed-artwork");
  artwork.hidden = !feed.artwork_url;
  if (feed.artwork_url) artwork.src = feed.artwork_url;
  const link = document.getElementById("feed-link");
  link.hidden = !feed.link;
  if (feed.link) {
    link.href = feed.link;
    link.textContent = feed.link;
    link.target = "_blank";
  }
  document.getElementById("feed-url").textContent = `${feed.items.length} items from ${feed.feed_url}`;
  const description = document.getElementById("feed-description");
  description.replaceChildren(feed.description_html ? renderItemHtml(feed.description_html, feed.link || feed.feed_url) : "");
  document.getElementById("feed-items").replaceChildren(...feed.items.map((item) => renderItem(item, feed.feed_url)));
}

async function refresh() {
  const errorBox = document.getElementById("feed-error");
  try {
    renderFeed(await loadFeed());
    errorBox.hidden = true;
  } catch (error) {
    document.getElementById("feed-title").textContent = "Could not load the feed";
    errorBox.textContent = String(error.message || error);
    errorBox.hidden = false;
  }
}

document.getElementById("reload-button").addEventListener("click", refresh);
refresh();
