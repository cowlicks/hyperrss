# hrss features: direction and open questions

Where the app is headed, as decided by the project author (2026-12-05), and what has to be
designed to get there. Raw ideas live in [`ideas.md`](ideas.md); what is broken lives in
`../TODO.md`. This file is the starting point for planning features.

## What exists (2026-12-05)

- **Importing**: an RSS or Atom feed is mirrored into a hyperrss feed with its enclosures,
  artwork and the media in its item HTML (`hyperrss-import`). Source URLs are never stored in the
  feed. Polls take only entries newer than the newest imported one (see the crate docs, "Which
  entries are new"); older ones, such as those a first import's limit left out, are imported on
  request, before the oldest item, so the feed keeps the source's order.
- **Following**: an aggregator follows many feeds over one store and one swarm and serves each as
  RSS 2.0 with Range support, so podcast apps and VLC play from it (`hyperrss-aggregator`,
  `hyperrss-aggregator-http`).
- **The app** (`hyperrss-reader --storage`, and the Tauri desktop app `hyperrss-desktop`):
  follow a feed by id, unfollow, refresh, a feed list with each feed's peers and update state,
  a feed's items with audio and video playback and seeking. Item HTML renders in a sandboxed
  frame where scripts cannot run.
- **Importing from the app** (uncommitted as of 2026-12-05, `reader/src/imports.rs`): paste an
  RSS URL and how many of its newest entries to take (default 5); the app mirrors it into a feed
  of its own, follows, announces and serves it, and checks for new entries every 10 minutes
  while open.
- **Seeding**: a reader seeds only the blocks it has read, unless it downloads everything
  (`Peer::download_everything`). Listeners serve each other with the importer offline.
- **Network**: the public DHT works; peers on one LAN connect directly; holepunching is
  implemented but untested across real networks.

## Who it is for

Most users will not create feeds. They follow many feeds and need a good reader: see which feeds
have new items, search feeds, group feeds into folders. Not all at once, but the plan should be a
path toward a useful reader.

Users who do create feeds come second, and for them the first thing is a good import flow.

## Decisions and direction

- **Discovery**: first, feeds are shared by id, and by links of the form `hyperrss://<feed-id>`.
  Later, peer-to-peer search: maybe a curated, Hypercore-based search index, maybe search over
  the DHT. A global index would also stop people from mirroring a feed someone already mirrored;
  it would need a curator (the author, at first). Forking an index, so others can add to a shared
  one, is a possible use of something like JS hyper-rss's features.
- **Reader state**: track read/unread and media play position locally, so users pick up where
  they left off. Allow downloading for offline use.
- **Export**: a way to export the list of followed feeds, as OPML does for RSS.
- **Publishing**: at first, by making a regular RSS feed and importing it. Wanted: a way to check,
  audit and edit what is being imported. Eventually, perhaps authoring feeds in the app.
- **Trust**: no moderation. Importing and showing untrusted feeds must be safe.
- **Undecided**: whether the app should also subscribe to plain RSS feeds.
- **JS parity**: no specific JS hyper-rss feature is needed yet.

## Ideas from `ideas.md`

- Tags for categorizing and searching items.
- Math (LaTeX via KaTeX) should render. Arbitrary JavaScript in items is the open question.
- When importing, show how many entries the feed has, to decide how many to take (done: the
  preview); after an import, allow importing older entries that were skipped (done:
  `RssImporter::import_older`, and **Import N older** on the imported feed's row).

## Design questions these raise

- **Older entries** (from the import idea): settled. Feeds start their positions in the middle of
  the range and space them 2^32 apart, so older entries go before the oldest item with
  `Feed::prepend` and readers keep reading in position order.
- **Local reader state** (read/unread, play position, downloads, folders): the app has no
  per-user state beyond the followed-feeds list. Where it lives (a local file, a local
  Hypercore or Hyperbee) and whether it should ever sync between a user's devices.
- **Safe rendering**: item HTML already runs without scripts. Math could be rendered to HTML and
  CSS at import or display time, so no feed JavaScript ever runs. Is there any case for running a
  feed's scripts at all?
- **`hyperrss://` links**: the desktop app already answers a custom scheme for its own page, so
  handling links that open or follow a feed may be cheap. Registering the scheme with the OS is
  part of packaging.
- **Search**: local search of followed feeds first? Then the shape of a shared index: who writes
  it, how it is forked or merged, how a feed gets into it.
- **Auditing an import**: a preview before importing (entry count, titles, sizes), and a way to
  edit or drop items after, given the feed is append-only.
- **Seeding policy** (open in `../TODO.md`): download whole feeds, metadata only, or opt-in per
  feed; closing the window stops seeding today.
