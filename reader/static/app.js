// Two views, chosen by the URL's hash:
// - #/ : the list of followed feeds (the app), from the aggregator's JSON API (/api/...), with
//   the aggregator's RSS imports (/api/imports) shown on the feeds they import into.
// - #/feed/<feed id> : one feed's items, from /reader/feed, which reads the aggregator's RSS for it.
//   What the aggregator holds is shown at once, then replaced by the feed as updated from its
//   peers, with a placeholder item and a spinner at the top of its items while that is in flight.
// When the reader shows one feed (no aggregator), only the feed view exists.
//
// Feed text is only ever inserted as text (textContent), never as HTML; item HTML goes into a
// sandboxed iframe (see renderItemHtml).
"use strict";

// The one place the page gets a feed's items, as a FeedView. `feedId` is a followed feed's id in the
// app, or null for the reader's one feed. In the app, `updateFromPeers` false reads only what the
// aggregator holds, without waiting for the feed's peers.
async function loadFeed(feedId, updateFromPeers) {
  const query = feedId == null
    ? ""
    : `?feed_id=${encodeURIComponent(feedId)}&update_from_peers=${updateFromPeers}`;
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

// `h:mm:ss`, or `m:ss` under an hour, as the reader's FeedView writes `duration_text`.
function formatDuration(totalSeconds) {
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = String(totalSeconds % 60).padStart(2, "0");
  return hours > 0 ? `${hours}:${String(minutes).padStart(2, "0")}:${seconds}` : `${minutes}:${seconds}`;
}

// The day only, for lists where the time of day is noise.
function formatDay(rfc3339) {
  const date = new Date(rfc3339);
  return Number.isNaN(date.getTime()) ? rfc3339 : date.toLocaleDateString();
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

// The artwork drawn for a feed without its own: a colour grid picked by `seed` (the feed's id, so
// it looks the same wherever it is shown), with the initials of `title`.
function generatedArtworkUrl(seed, title) {
  return `/reader/artwork.svg?${new URLSearchParams({ seed, title: title || "" })}`;
}

function renderFeed(feed) {
  document.title = feed.title || "hyperrss reader";
  document.getElementById("feed-title").textContent = feed.title || "(untitled feed)";
  const artwork = document.getElementById("feed-artwork");
  artwork.src = feed.artwork_url || generatedArtworkUrl(shownFeedId ?? feed.feed_url, feed.title);
  artwork.hidden = false;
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

// Each call to showFeed gets a number, so a response arriving after the user moved on, or after
// a newer showFeed of the same feed, is dropped.
let latestShowFeedCall = 0;

// In the app: what the aggregator holds at once, then the feed as updated from its peers, which
// can take the aggregator's update timeout when no peer is serving it. A placeholder item shows
// while that update is in flight. The reader's one feed has no aggregator, so it is one fetch.
async function showFeed(feedId) {
  shownFeedId = feedId;
  const call = ++latestShowFeedCall;
  const isCurrent = () => call === latestShowFeedCall;
  const errorBox = document.getElementById("feed-error");
  showLoadingItem();
  let shownHeldFeed = false;
  if (feedId != null) {
    try {
      const heldFeed = await loadFeed(feedId, false);
      // A feed never fetched holds nothing: keep "Loading…" rather than show an empty feed.
      if (isCurrent() && (heldFeed.title || heldFeed.items.length > 0)) {
        renderFeed(heldFeed);
        showLoadingItem();
        errorBox.hidden = true;
        shownHeldFeed = true;
      }
    } catch {
      // The update below reports the error if there is still one.
    }
  }
  try {
    const feed = await loadFeed(feedId, true);
    if (!isCurrent()) return;
    renderFeed(feed);
    errorBox.hidden = true;
  } catch (error) {
    if (!isCurrent()) return;
    if (!shownHeldFeed) document.getElementById("feed-title").textContent = "Could not load the feed";
    errorBox.textContent = String(error.message || error);
    errorBox.hidden = false;
  } finally {
    if (isCurrent()) document.getElementById("feed-loading-item")?.remove();
  }
}

// The placeholder at the top of the feed's items while it is updated from its peers.
function showLoadingItem() {
  if (document.getElementById("feed-loading-item")) return;
  const placeholder = element(
    "article",
    { id: "feed-loading-item", className: "item loading-item" },
    [element("div", { className: "spinner" }), element("span", { textContent: "Checking for new items…" })],
  );
  placeholder.setAttribute("role", "status");
  document.getElementById("feed-items").prepend(placeholder);
}

function clearFeedView() {
  latestShowFeedCall++; // Drops any feed still loading.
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

// "online" when a peer is replicating the feed, and how the last update went this session. A feed
// this app imports into is its own, so it is never offline: its peers are its readers.
function feedState(status, isOwnFeed) {
  const count = status.connected_peer_count;
  const online = isOwnFeed || count > 0;
  const plural = count === 1 ? "" : "s";
  const peers = isOwnFeed
    ? `your feed, ${count} reader${plural} connected`
    : online ? `online, ${count} peer${plural}` : "offline";
  const update = {
    not_this_session: "not updated yet",
    up_to_date: "up to date",
    grew: "updated",
    failed: "update failed",
  }[status.last_update.state] || status.last_update.state;
  return { online, text: `${peers} · ${update}` };
}

// "N new entries", "1 new entry", "no new entries".
function entriesText(count) {
  return `${count} entr${count === 1 ? "y" : "ies"}`;
}

function newEntriesText(count) {
  return count === 0 ? "no new entries" : `${count} new entr${count === 1 ? "y" : "ies"}`;
}

// How a check under way is going: "Checking the source…", or "Importing 2 of 5: <title>" with the
// download of its file.
function renderImportProgress(progress) {
  if (!progress || progress.entries_to_import === 0) {
    return [element("p", { className: "meta", textContent: "Checking the source for new entries…" })];
  }
  const step = Math.min(progress.entries_imported + 1, progress.entries_to_import);
  const title = progress.current_entry_title ? `: ${progress.current_entry_title}` : "";
  const parts = [element("p", { className: "meta", textContent: `Importing ${step} of ${progress.entries_to_import}${title}` })];
  if (progress.file_bytes_downloaded > 0) {
    const expected = progress.file_bytes_expected;
    parts.push(element("div", { className: "import-download" }, [
      element("progress", expected ? { max: expected, value: progress.file_bytes_downloaded } : {}),
      element("span", {
        className: "meta",
        textContent: expected
          ? `${formatBytes(progress.file_bytes_downloaded)} of ${formatBytes(expected)}`
          : formatBytes(progress.file_bytes_downloaded),
      }),
    ]));
  }
  return parts;
}

// How an RSS import into this feed is going, for its row: where it imports from, the check under
// way or how the last one went, when the next one is, and buttons to check now or edit it.
function renderImportStatus(feedImport) {
  const children = [element("p", { className: "meta", textContent: `Imported from ${feedImport.source_url}` })];
  const nextCheck = feedImport.next_check_at
    ? ` Next check at ${new Date(feedImport.next_check_at).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" })}.`
    : "";
  switch (feedImport.state) {
    case "importing":
      children.push(...renderImportProgress(feedImport.progress));
      break;
    case "imported":
      children.push(element("p", {
        className: "meta",
        textContent: `Checked ${formatDate(feedImport.finished_at)}: ${newEntriesText(feedImport.appended)}`
          + (feedImport.older_imported > 0 ? `, ${feedImport.older_imported} older` : "")
          + `.${nextCheck}`,
      }));
      if (feedImport.enclosures_left_out > 0) {
        const files = feedImport.enclosures_left_out === 1 ? "1 file" : `${feedImport.enclosures_left_out} files`;
        children.push(element("p", {
          className: "meta problem",
          textContent: `${files} could not be downloaded, so ${feedImport.enclosures_left_out === 1 ? "its entry was" : "their entries were"} imported without ${feedImport.enclosures_left_out === 1 ? "it" : "them"}.`,
        }));
      }
      break;
    case "failed":
      children.push(element("p", {
        className: "meta problem",
        textContent: `The check at ${formatDate(feedImport.failed_at)} failed: ${feedImport.error}.${nextCheck}`,
      }));
      break;
  }
  const checkNowButton = element("button", {
    type: "button", className: "link-button", textContent: "Check now", disabled: feedImport.state === "importing",
  });
  checkNowButton.addEventListener("click", () => checkImportNow(feedImport.feed_id, checkNowButton));
  const editButton = element("button", { type: "button", className: "link-button", textContent: "Edit import" });
  editButton.addEventListener("click", () => openImportEditor(feedImport));
  children.push(element("div", { className: "import-actions" }, [checkNowButton, editButton]));
  if (feedImport.older_entries_not_imported > 0) {
    children.push(renderImportOlderForm(feedImport));
  }
  return element("div", { className: "import-status" }, children);
}

// "3 older entries in the source aren't imported. Import [3] older", for filling in a feed's
// history: the newest of those first, in a check that starts at once.
function renderImportOlderForm(feedImport) {
  const olderCount = feedImport.older_entries_not_imported;
  const countInput = element("input", {
    type: "number", min: 1, max: olderCount, value: Math.min(10, olderCount), required: true,
  });
  countInput.setAttribute("aria-label", "How many older entries to import");
  const importing = feedImport.state === "importing";
  const submitButton = element("button", { type: "submit", className: "link-button", textContent: "older", disabled: importing });
  const form = element("form", { className: "import-older" }, [
    element("span", { className: "meta", textContent: `${entriesText(olderCount)} older than these ${olderCount === 1 ? "isn't" : "aren't"} imported.` }),
    element("label", { className: "link-button" }, [element("span", { textContent: "Import" }), countInput]),
    submitButton,
  ]);
  countInput.disabled = importing;
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    importOlder(feedImport.feed_id, Number(countInput.value), submitButton);
  });
  return form;
}

async function importOlder(feedId, maxEntries, button) {
  button.disabled = true;
  try {
    await callApi("POST", `/api/imports/${encodeURIComponent(feedId)}/older`, { max_entries: maxEntries });
    await showFeedList();
  } catch (error) {
    showListMessage(`Could not import older entries: ${error.message || error}`, true);
    button.disabled = false;
  }
}

async function checkImportNow(feedId, button) {
  button.disabled = true;
  try {
    await callApi("POST", `/api/imports/${encodeURIComponent(feedId)}/check`);
    await showFeedList();
  } catch (error) {
    showListMessage(`Could not check it: ${error.message || error}`, true);
    button.disabled = false;
  }
}

function renderFeedRow(status, feedImport) {
  const summary = status.summary;
  const title = (summary && summary.title) || status.feed_id;
  const titleLink = element("a", { href: `#/feed/${status.feed_id}`, textContent: title });
  const state = feedState(status, Boolean(feedImport));
  const badge = element("span", {
    className: `feed-state ${state.online ? "online" : "offline"}`,
    textContent: state.text,
  });
  const children = [element("h2", {}, [titleLink]), element("p", { className: "meta" }, [badge])];
  if (feedImport) {
    children.push(importEditor?.feedId === status.feed_id ? importEditor.form : renderImportStatus(feedImport));
  }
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
  unfollowButton.addEventListener("click", () => unfollow(status.feed_id, title, Boolean(feedImport)));
  const artwork = element("img", {
    className: "feed-row-artwork",
    src: status.image_url || generatedArtworkUrl(status.feed_id, summary?.title),
    alt: "",
    loading: "lazy",
  });
  return element("li", { className: "feed-row" }, [
    artwork,
    element("div", { className: "feed-row-details" }, children),
    unfollowButton,
  ]);
}

// The app's RSS imports, by the id of the feed each imports into, as last fetched.
let importsByFeedId = new Map();

// The feed statuses last rendered, to render the list again without fetching.
let renderedFeedStatuses = [];

function renderFeedList(statuses) {
  renderedFeedStatuses = statuses;
  const rows = statuses.map((status) => renderFeedRow(status, importsByFeedId.get(status.feed_id)));
  document.getElementById("feed-list").replaceChildren(...rows);
  document.getElementById("feed-list-empty").hidden = statuses.length > 0;
}

// While an import is running, the list is fetched again every few seconds, so its new entries
// and its state show up without a refresh.
const IMPORT_POLL_MILLISECONDS = 3000;
let importPollTimer = null;

async function fetchImports() {
  const imports = await callApi("GET", "/api/imports");
  importsByFeedId = new Map(imports.map((feedImport) => [feedImport.feed_id, feedImport]));
}

async function showFeedList() {
  document.title = "Feeds · hyperrss reader";
  clearTimeout(importPollTimer);
  try {
    const [statuses] = await Promise.all([callApi("GET", "/api/feeds"), fetchImports()]);
    renderFeedList(statuses);
  } catch (error) {
    showListMessage(`Could not list the feeds: ${error.message || error}`, true);
  }
  const importing = [...importsByFeedId.values()].some((feedImport) => feedImport.state === "importing");
  if (importing && !document.getElementById("feed-list-view").hidden) {
    importPollTimer = setTimeout(showFeedList, IMPORT_POLL_MILLISECONDS);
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

// --- Importing: preview a source feed, choose how much of it to take, import ---------------------

// The import form's submit: fetch what importing the URL would bring in, and show it.
async function previewImport(event) {
  event.preventDefault();
  const sourceUrl = document.getElementById("import-source-url").value.trim();
  if (!sourceUrl) return;
  const button = event.target.querySelector("button[type=submit]");
  button.disabled = true;
  closeImportPreview();
  showListMessage(`Fetching ${sourceUrl}…`);
  try {
    const preview = await callApi("GET", `/api/imports/preview?source_url=${encodeURIComponent(sourceUrl)}`);
    showListMessage("");
    renderImportPreview(preview);
  } catch (error) {
    showListMessage(`Could not preview it: ${error.message || error}`, true);
  } finally {
    button.disabled = false;
  }
}

function closeImportPreview() {
  const section = document.getElementById("import-preview");
  section.hidden = true;
  section.replaceChildren();
}

// How many entries the preview starts with chosen, when the source has more.
const DEFAULT_PREVIEW_CHOICE = 5;
// How many entries the preview lists before "Show all".
const PREVIEW_ENTRIES_SHOWN = 20;

// "N entries · newest <date> · oldest <date>"
function previewSummary(entries) {
  const parts = [`${entries.length} entr${entries.length === 1 ? "y" : "ies"}`];
  const dates = entries.map((entry) => entry.published).filter(Boolean);
  if (dates.length > 0) {
    parts.push(`newest ${formatDay(dates[0])}`);
    if (dates.length > 1) parts.push(`oldest ${formatDay(dates[dates.length - 1])}`);
  }
  return parts.join(" · ");
}

// What the chosen entries download: "3 media files, about 210 MB", noting undeclared sizes.
function chosenMediaText(chosen) {
  const files = chosen.reduce((sum, entry) => sum + entry.media_files, 0);
  if (files === 0) return "no media files";
  const declared = chosen.filter((entry) => entry.declared_media_bytes != null);
  const bytes = declared.reduce((sum, entry) => sum + entry.declared_media_bytes, 0);
  const undeclared = chosen.filter((entry) => entry.media_files > 0 && entry.declared_media_bytes == null).length;
  let text = `${files} media file${files === 1 ? "" : "s"}`;
  if (bytes > 0) text += `, about ${formatBytes(bytes)}`;
  if (undeclared > 0) text += ` (${undeclared} entr${undeclared === 1 ? "y" : "ies"} of unknown size)`;
  return text;
}

function renderPreviewEntry(entry) {
  const details = [
    entry.published ? formatDay(entry.published) : null,
    entry.duration_seconds != null ? formatDuration(entry.duration_seconds) : null,
    entry.media_files > 0 && entry.declared_media_bytes ? formatBytes(entry.declared_media_bytes) : null,
  ].filter(Boolean);
  return element("li", {}, [
    element("span", { className: "preview-entry-title", textContent: entry.title || "(untitled)" }),
    details.length > 0 ? element("span", { className: "meta", textContent: details.join(" · ") }) : null,
  ]);
}

function renderImportPreview(preview) {
  const section = document.getElementById("import-preview");
  const entries = preview.entries;
  // Seeded by the source's URL: the feed it imports into has no id yet.
  const artwork = element("img", {
    className: "feed-row-artwork",
    src: preview.artwork_url || generatedArtworkUrl(preview.source_url, preview.title),
    alt: "",
  });
  const header = element("header", { className: "preview-header" }, [
    artwork,
    element("div", {}, [
      element("h2", { textContent: preview.title || "(untitled feed)" }),
      element("p", { className: "meta" }, [
        preview.link ? element("a", { href: preview.link, target: "_blank", textContent: preview.link }) : null,
        element("span", { textContent: previewSummary(entries) }),
      ]),
    ]),
  ]);
  const description = preview.description
    ? renderItemHtml(preview.description, preview.link || preview.source_url)
    : null;

  const countInput = element("input", {
    type: "number", min: 1, max: Math.max(entries.length, 1),
    value: Math.min(DEFAULT_PREVIEW_CHOICE, entries.length),
    title: "How many of the newest entries to import. Empty imports every entry.",
  });
  const mediaText = element("span", { className: "meta" });
  const importButton = element("button", { type: "submit", textContent: "Import" });
  const cancelButton = element("button", { type: "button", textContent: "Cancel" });
  const list = element("ol", { className: "preview-entries" });
  let showingAll = entries.length <= PREVIEW_ENTRIES_SHOWN;
  const showAllButton = element("button", {
    type: "button", className: "link-button", textContent: `Show all ${entries.length} entries`, hidden: showingAll,
  });

  // The newest `count` entries are the ones taken; empty means all of them.
  const chosenCount = () => (countInput.value === "" ? entries.length : Math.max(0, Number(countInput.value)));
  const update = () => {
    const count = chosenCount();
    mediaText.textContent = `Takes ${Math.min(count, entries.length)} of ${entries.length}: ${chosenMediaText(entries.slice(0, count))}`;
    const shown = showingAll ? entries : entries.slice(0, PREVIEW_ENTRIES_SHOWN);
    list.replaceChildren(...shown.map((entry, index) => {
      const row = renderPreviewEntry(entry);
      row.classList.toggle("chosen", index < count);
      return row;
    }));
  };
  countInput.addEventListener("input", update);
  showAllButton.addEventListener("click", () => {
    showingAll = true;
    showAllButton.hidden = true;
    update();
  });
  cancelButton.addEventListener("click", closeImportPreview);

  const alreadyImported = preview.already_imported_into
    ? element("p", { className: "meta problem" }, [
      "A feed you follow already imports this URL. ",
      element("a", { href: `#/feed/${preview.already_imported_into}`, textContent: "Open it" }),
    ])
    : null;
  importButton.disabled = Boolean(preview.already_imported_into) || entries.length === 0;
  const form = element("form", { className: "preview-choice" }, [
    element("div", { className: "follow-row" }, [
      element("label", {}, ["Import the newest ", countInput]),
      importButton,
      cancelButton,
    ]),
    mediaText,
    element("p", { className: "meta", textContent:
      "Older entries are skipped for good. After this, every new entry is imported: the app checks every 10 minutes while it is open." }),
  ]);
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    importButton.disabled = true;
    showListMessage(`Importing ${preview.title || preview.source_url}…`);
    try {
      await callApi("POST", "/api/imports", {
        source_url: preview.source_url,
        max_initial_items: countInput.value === "" ? null : Number(countInput.value),
      });
      document.getElementById("import-source-url").value = "";
      closeImportPreview();
      // Its row shows how the import is going.
      showListMessage("");
      await showFeedList();
    } catch (error) {
      showListMessage(`Could not import it: ${error.message || error}`, true);
      importButton.disabled = false;
    }
  });

  section.replaceChildren(...[header, description, alreadyImported, form, list, showAllButton].filter(Boolean));
  update();
  section.hidden = false;
}

// The import whose source URL is being edited: `{ feedId, form }`. The form is kept
// across the list's re-renders (it is re-rendered every few seconds while anything imports), so
// what has been typed survives them.
let importEditor = null;

function openImportEditor(feedImport) {
  const urlInput = element("input", {
    type: "url", required: true, value: feedImport.source_url, autocomplete: "off", spellcheck: false,
  });
  const saveButton = element("button", { type: "submit", textContent: "Save" });
  const cancelButton = element("button", { type: "button", textContent: "Cancel" });
  const form = element("form", { className: "import-editor" }, [
    element("label", {}, ["Source URL", urlInput]),
    element("div", { className: "follow-row" }, [saveButton, cancelButton]),
  ]);
  cancelButton.addEventListener("click", closeImportEditor);
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    saveButton.disabled = true;
    const sourceUrl = urlInput.value.trim();
    const urlChanged = sourceUrl !== feedImport.source_url;
    if (urlChanged) showListMessage(`Checking ${sourceUrl}…`);
    try {
      await callApi("PUT", `/api/imports/${encodeURIComponent(feedImport.feed_id)}`, {
        source_url: sourceUrl,
        // Only the first import uses it, so it is kept as it was.
        max_initial_items: feedImport.max_initial_items,
      });
      showListMessage(urlChanged ? "Saved. The feed keeps its id; checking the new source now." : "Saved.");
      importEditor = null;
      await showFeedList();
    } catch (error) {
      showListMessage(`Could not save it: ${error.message || error}`, true);
    } finally {
      saveButton.disabled = false;
    }
  });
  importEditor = { feedId: feedImport.feed_id, form };
  renderFeedList(renderedFeedStatuses);
  urlInput.focus();
}

function closeImportEditor() {
  importEditor = null;
  renderFeedList(renderedFeedStatuses);
}

async function unfollow(feedId, title, isImported) {
  const question = isImported ? `Unfollow ${title}, and stop importing it?` : `Unfollow ${title}?`;
  if (!window.confirm(question)) return;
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

// The app shows what it holds while it connects to the peer-to-peer network, saying so, and once
// connected fetches every feed's newest items from their peers.
async function refreshOnceConnected(network) {
  const status = document.getElementById("network-status");
  const text = document.getElementById("network-status-text");
  const refreshButton = document.getElementById("refresh-all-button");
  while (network?.state === "connecting") {
    status.hidden = false;
    text.textContent = "Connecting to the peer-to-peer network… Showing what is stored here meanwhile.";
    refreshButton.disabled = true;
    await new Promise((resolve) => setTimeout(resolve, 500));
    network = (await readConfig()).network;
  }
  refreshButton.disabled = false;
  if (network?.state === "failed") {
    status.hidden = false;
    status.classList.add("failed");
    text.textContent = `Could not connect to the peer-to-peer network: ${network.message}. Showing what is stored here.`;
    return;
  }
  status.hidden = true;
  refreshAll();
}

async function start() {
  const config = await waitUntilReady();
  if (config == null) return;
  followsFeeds = config.follows_feeds;
  document.getElementById("reload-button").addEventListener("click", () => showFeed(shownFeedId));
  document.getElementById("refresh-all-button").addEventListener("click", refreshAll);
  document.getElementById("follow-form").addEventListener("submit", follow);
  document.getElementById("import-form").addEventListener("submit", previewImport);
  window.addEventListener("hashchange", route);
  route();
  // The list first shows what is stored, then every feed's newest items once fetched.
  if (followsFeeds) refreshOnceConnected(config.network);
}

start();
