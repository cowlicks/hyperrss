// Two views, chosen by the URL's hash:
// - #/ : the list of followed feeds (the app), from the aggregator's JSON API (/api/...).
// - #/feed/<feed id> : one feed's items, from /reader/feed, which reads the aggregator's RSS for it.
// When the reader shows one feed (no aggregator), only the feed view exists.
//
// Feed text is only ever inserted as text (textContent), never as HTML; item HTML goes into a
// sandboxed iframe (see renderItemHtml).
"use strict";

// The one place the page gets a feed's items, as a FeedView. `feedId` is a followed feed's id in the
// app, or null for the reader's one feed.
async function loadFeed(feedId) {
  const query = feedId == null ? "" : `?feed_id=${encodeURIComponent(feedId)}`;
  const response = await fetch(`/reader/feed${query}`, { cache: "no-store" });
  const body = await response.json();
  if (!response.ok) {
    throw new Error(body.error || `HTTP ${response.status}`);
  }
  return body;
}

// The aggregator's JSON API (see hyperrss-aggregator-http). Returns the parsed body, or throws
// with the server's explanation.
async function callApi(method, path, body) {
  const options = { method, cache: "no-store", headers: {} };
  if (body !== undefined) {
    options.headers["content-type"] = "application/json";
    options.body = JSON.stringify(body);
  }
  const response = await fetch(path, options);
  const text = await response.text();
  if (!response.ok) {
    throw new Error(text || `HTTP ${response.status}`);
  }
  return text ? JSON.parse(text) : null;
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
    `<style>html{color-scheme:light dark}body{margin:0;display:flow-root;font:15px/1.5 system-ui,sans-serif;` +
    `overflow-wrap:anywhere}img,video,iframe{max-width:100%;height:auto}</style>` +
    html;
  frame.addEventListener("load", () => {
    const body = frame.contentDocument && frame.contentDocument.body;
    if (!body) return;
    // The body's own height: the document's is never less than the frame's, so it can't shrink
    // a frame to short content. flow-root keeps its children's margins inside it.
    const resize = () => {
      frame.style.height = `${Math.ceil(body.getBoundingClientRect().height)}px`;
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

// The feed view. `feedId` of null means the reader's one feed.
let shownFeedId = null;

async function showFeed(feedId) {
  shownFeedId = feedId;
  const errorBox = document.getElementById("feed-error");
  try {
    const feed = await loadFeed(feedId);
    if (feedId !== shownFeedId) return; // The user moved on while it loaded.
    renderFeed(feed);
    errorBox.hidden = true;
  } catch (error) {
    if (feedId !== shownFeedId) return;
    document.getElementById("feed-title").textContent = "Could not load the feed";
    errorBox.textContent = String(error.message || error);
    errorBox.hidden = false;
  }
}

function clearFeedView() {
  document.title = "hyperrss reader";
  document.getElementById("feed-title").textContent = "Loading…";
  document.getElementById("feed-artwork").hidden = true;
  document.getElementById("feed-link").hidden = true;
  document.getElementById("feed-url").textContent = "";
  document.getElementById("feed-description").replaceChildren();
  document.getElementById("feed-items").replaceChildren();
  document.getElementById("feed-error").hidden = true;
}

// --- The list of followed feeds -----------------------------------------------------------------

function showListMessage(text, isError) {
  const message = document.getElementById("feed-list-message");
  message.textContent = text;
  message.classList.toggle("error", Boolean(isError));
  message.hidden = !text;
}

// "online" when a peer is replicating the feed, and how the last update went this session.
function feedState(status) {
  const online = status.connected_peer_count > 0;
  const peers = online
    ? `online, ${status.connected_peer_count} peer${status.connected_peer_count === 1 ? "" : "s"}`
    : "offline";
  const update = {
    not_this_session: "not updated yet",
    up_to_date: "up to date",
    grew: "updated",
    failed: "update failed",
  }[status.last_update.state] || status.last_update.state;
  return { online, text: `${peers} · ${update}` };
}

function renderFeedRow(status) {
  const summary = status.summary;
  const title = (summary && summary.title) || status.feed_id;
  const titleLink = element("a", { href: `#/feed/${status.feed_id}`, textContent: title });
  const state = feedState(status);
  const badge = element("span", {
    className: `feed-state ${state.online ? "online" : "offline"}`,
    textContent: state.text,
  });
  const children = [element("h2", {}, [titleLink]), element("p", { className: "meta" }, [badge])];
  if (status.last_update.state === "failed") {
    children.push(element("p", { className: "meta problem", textContent: status.last_update.error }));
  }
  if (status.problem) {
    children.push(element("p", { className: "meta problem", textContent: status.problem }));
  }
  if (summary && summary.recent_items.length > 0) {
    const items = summary.recent_items.map((item) =>
      element("li", {}, [
        element("span", { textContent: item.title || "(untitled)" }),
        item.published
          ? element("time", { className: "meta", dateTime: item.published, textContent: ` ${formatDate(item.published)}` })
          : null,
      ]),
    );
    children.push(element("ul", { className: "recent-items" }, items));
  }
  if (summary && summary.title) {
    children.push(element("p", { className: "meta feed-id", textContent: status.feed_id }));
  }
  const unfollowButton = element("button", { type: "button", textContent: "Unfollow", className: "unfollow" });
  unfollowButton.addEventListener("click", () => unfollow(status.feed_id, title));
  const artwork = status.image_url
    ? element("img", { className: "feed-row-artwork", src: status.image_url, alt: "", loading: "lazy" })
    : element("div", { className: "feed-row-artwork placeholder" });
  return element("li", { className: "feed-row" }, [
    artwork,
    element("div", { className: "feed-row-details" }, children),
    unfollowButton,
  ]);
}

function renderFeedList(statuses) {
  document.getElementById("feed-list").replaceChildren(...statuses.map(renderFeedRow));
  document.getElementById("feed-list-empty").hidden = statuses.length > 0;
}

async function showFeedList() {
  document.title = "Feeds · hyperrss reader";
  try {
    renderFeedList(await callApi("GET", "/api/feeds"));
  } catch (error) {
    showListMessage(`Could not list the feeds: ${error.message || error}`, true);
  }
}

async function refreshAll() {
  const button = document.getElementById("refresh-all-button");
  button.disabled = true;
  button.textContent = "Refreshing…";
  showListMessage("Fetching every feed's newest items. A feed no one is serving takes a while.");
  try {
    const statuses = await callApi("POST", "/api/refresh");
    renderFeedList(statuses);
    const failed = statuses.filter((status) => status.problem || status.last_update.state === "failed").length;
    showListMessage(failed ? `Refreshed. ${failed} of ${statuses.length} could not be updated.` : "Refreshed.");
  } catch (error) {
    showListMessage(`Could not refresh: ${error.message || error}`, true);
  } finally {
    button.disabled = false;
    button.textContent = "Refresh";
  }
}

async function follow(event) {
  event.preventDefault();
  const input = document.getElementById("follow-feed-id");
  const feedId = input.value.trim();
  if (!feedId) return;
  try {
    const result = await callApi("POST", "/api/feeds", { feed_id: feedId });
    input.value = "";
    showListMessage(result.newly_followed ? "Followed. Refresh to fetch it." : "Already following that feed.");
    await showFeedList();
  } catch (error) {
    showListMessage(`Could not follow it: ${error.message || error}`, true);
  }
}

async function unfollow(feedId, title) {
  if (!window.confirm(`Unfollow ${title}?`)) return;
  try {
    await callApi("DELETE", `/api/feeds/${encodeURIComponent(feedId)}`);
    showListMessage(`Unfollowed ${title}.`);
    await showFeedList();
  } catch (error) {
    showListMessage(`Could not unfollow it: ${error.message || error}`, true);
  }
}

// --- Choosing a view ----------------------------------------------------------------------------

let followsFeeds = false;

function route() {
  const listView = document.getElementById("feed-list-view");
  const feedView = document.getElementById("feed-view");
  const feedMatch = window.location.hash.match(/^#\/feed\/([A-Za-z0-9_-]+)$/);
  if (!followsFeeds) {
    listView.hidden = true;
    feedView.hidden = false;
    showFeed(null);
    return;
  }
  document.getElementById("back-to-feeds").hidden = false;
  if (feedMatch) {
    listView.hidden = true;
    feedView.hidden = false;
    clearFeedView();
    showFeed(feedMatch[1]);
  } else {
    feedView.hidden = true;
    listView.hidden = false;
    shownFeedId = undefined;
    showFeedList();
  }
}

// The page's mode. `not_ready` is present while the app cannot show its feeds yet.
async function readConfig() {
  try {
    return await (await fetch("/reader/config", { cache: "no-store" })).json();
  } catch (error) {
    return { follows_feeds: false };
  }
}

// While the app is starting, show why and ask again; once it is ready, return its config. Returns
// null if it failed to start, leaving the reason shown.
async function waitUntilReady() {
  const startupView = document.getElementById("startup-view");
  const startupMessage = document.getElementById("startup-message");
  let config = await readConfig();
  while (config.not_ready) {
    startupView.hidden = false;
    startupMessage.textContent = config.not_ready.message;
    const failed = config.not_ready.state === "failed";
    startupMessage.classList.toggle("failed", failed);
    if (failed) return null;
    await new Promise((resolve) => setTimeout(resolve, 500));
    config = await readConfig();
  }
  startupView.hidden = true;
  return config;
}

async function start() {
  const config = await waitUntilReady();
  if (config == null) return;
  followsFeeds = config.follows_feeds;
  document.getElementById("reload-button").addEventListener("click", () => showFeed(shownFeedId));
  document.getElementById("refresh-all-button").addEventListener("click", refreshAll);
  document.getElementById("follow-form").addEventListener("submit", follow);
  window.addEventListener("hashchange", route);
  route();
}

start();
