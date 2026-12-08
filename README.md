# Layout

A Cargo workspace. Each crate is a directory at the top level:

- `hyperrss/`: the library. A feed is 4 Hypercores (`keys`, `feed`, `blob_keys`, `blobs`) in one
  `Corestore`, with `Peer` to read, write and replicate it, and DHT discovery through `hyperswarm`.
- `import/` (`hyperrss-import`): mirrors an RSS or Atom feed into a hyperrss feed, downloading
  enclosures (podcast audio, video), images and media embedded in entries' HTML into the feed's
  blobs, and re-polls for new entries. Source URLs are not stored, since they can be private.
- `aggregator/` (`hyperrss-aggregator`): the library for applications that follow many feeds:
  follow and unfollow, list feeds with their status, refresh them, render one as RSS. No HTTP.
- `aggregator-http/` (`hyperrss-aggregator-http`): serves an aggregator's feeds over HTTP, as plain
  RSS for existing podcast and feed apps (streaming files from the peer-to-peer network with HTTP
  Range support) and through a JSON API to follow, unfollow, list and refresh. Its binary is the
  standalone `hyperrss-aggregator`.
- `reader/` (`hyperrss-reader`): an RSS reader in the browser, and the app. Given a feed URL it
  shows that one feed, fetched over HTTP like any RSS client (works on any feed, including the
  aggregator's). Given `--storage` it is the app: it runs an aggregator in the same process and
  opens to the list of followed feeds.
- `artwork/` (`hyperrss-artwork`): artwork for feeds without their own, as SVG: a colour grid
  seeded by the feed's id, with the title's initials drawn in its inverse colours. No
  dependencies. See it for a phrase with
  `cargo run -p hyperrss-artwork --example artwork -- "Some Title" --show`.
- `desktop/` (`hyperrss-desktop`): the app in a desktop window (Tauri). Not a default workspace
  member, since it needs the system webview's libraries (WebKitGTK on Linux): build it with
  `-p hyperrss-desktop` or `--workspace`.

How a feed is laid out on its Hypercores, at the level another implementation needs, is in
[`SCHEMA.md`](./SCHEMA.md).

Every Hypercore crate comes from crates.io, so a clone builds on its own. The root `Cargo.toml`
patches in one fork, of `feed-rs`, for fixes not yet upstream; patches only take effect in the
workspace root, so every crate shares it.

# Usage

## Examples

A feed is addressed by one string, the `base64url` public key of its `keys` core. Give that
to a subscriber and it finds the publisher over the DHT.

Against the public DHT:

```sh
cargo run -p hyperrss --example publish   -- ./store-a myfeed    # prints the feed id, then keeps appending
cargo run -p hyperrss --example subscribe -- ./store-b <feed-id> # prints items as they arrive
```

The stores are on disk, so restarting `publish` against the same directory keeps the same
feed id.

To try it without the public network, run your own bootstrap node and point both at it:

```sh
cargo run -p hyperrss --example bootstrap                        # prints 127.0.0.1:PORT
cargo run -p hyperrss --example publish   -- ./store-a myfeed    --bootstrap 127.0.0.1:PORT
cargo run -p hyperrss --example subscribe -- ./store-b <feed-id> --bootstrap 127.0.0.1:PORT
```

To mirror a real RSS or Atom feed instead of `publish`'s generated items:

```sh
cargo run -p hyperrss-import --example import -- ./store-a mypodcast https://example.com/feed.xml
```

Its first import takes the newest 5 entries (`--max-initial-items`). It re-polls every 10 minutes
(`--interval-secs`), taking every new entry, and takes `--bootstrap` like the others.

To listen in an existing podcast or feed app, run the aggregator, following the feed id:

```sh
cargo run -p hyperrss-aggregator-http -- ./aggregator-store --follow <feed-id> --bootstrap 127.0.0.1:PORT
```

It prints an `http://127.0.0.1:8080/feeds/<feed-id>/rss.xml` URL to subscribe to (`--listen`
changes the address; followed feeds are remembered). This works with apps that fetch feeds on
the same machine or network, such as gPodder, VLC or AntennaPod, but not with apps that poll feeds
from their own servers, such as Apple Podcasts.

Set `RUST_LOG=hyperrss=debug,hyperswarm=debug` to watch discovery happen.

Two peers that are both behind NAT holepunch through to each other, as JS hyperdht's do, so
long as at most one of the NATs is random (gives a new port per destination, as symmetric and
most carrier-grade NATs do). Two random NATs cannot connect: that needs blind relays, which
`hyperdht` does not have yet. Holepunching is tested on simulated NATs (`tapnat`) and against JS,
not yet across real networks. Same-machine and one-public-peer work. Two peers behind the same
NAT have no LAN shortcut yet (JS connects to the private address directly), so they rely on the
NAT letting them reach each other's external address.

To see what a feed app gets, open any feed URL, original or the aggregator's, in the reader:

```sh
cargo run -p hyperrss-reader -- https://feed.skeptoid.com/
cargo run -p hyperrss-reader -- http://127.0.0.1:8080/feeds/<feed-id>/rss.xml
```

It serves a page on a free local port (`--listen` to choose) and opens it in the browser
(`--no-open` to only print the URL). The page shows the feed's artwork (or one drawn by
`hyperrss-artwork` if it has none, from `/reader/artwork.svg`), description and items with
their dates, durations, episode images, players for audio and video, and their HTML; reloading it
fetches the feed again. Item HTML is shown in a sandboxed frame where scripts cannot run.

To run the app, which follows many hyperrss feeds:

```sh
cargo run -p hyperrss-reader -- --storage ./app-store                        # public DHT
cargo run -p hyperrss-reader -- --storage ./app-store --bootstrap 127.0.0.1:PORT
```

It opens to the list of followed feeds. Paste a feed id to follow it, then **Refresh** to fetch
every feed's newest items; each feed shows whether a peer is serving it and how its last update
went, and opens to its items. On startup the list shows what is stored, then refreshes once.
Only one app or aggregator at a time can use a storage directory: a second one fails to start
and says the directory is in use.

It can also publish: give **Import an RSS feed** a feed's URL and **Preview** shows what it holds
(its entries, newest first, with their dates, durations and media sizes). Choose how many of the
newest entries to start with (default 5; an empty number takes every entry), and the preview marks them and adds up their download. **Import** and the app
mirrors it, media included, into a feed of its own that it follows, announces and serves,
so others can follow it by its id. It checks the source for new entries every 10 minutes while
open, importing every new entry however many arrived while it was closed, and keeps importing
across restarts until the feed is unfollowed. Each imported feed's row shows how its import is
going: the entry and file being downloaded, or when it last checked, what it found and when it
checks next, or why the last check failed. An episode whose file is gone (the server says 404 or
410) or fails in 3 checks in a row is imported without it, and the row says so, rather than
holding back every newer episode. **Check now** checks at once. When the source has
entries older than those imported (left out by the starting number), the row says how many, and
**Import N older** imports that many of them, the newest first, before the feed's oldest items. **Edit import** on the feed
changes its source URL;
the feed keeps its id, so followers keep it
when a source moves or a subscriber token changes. The source URLs stay in
`rss_imports.json` in the storage directory, never in the feed, since they can be private (a paid
podcast's carries a subscriber's token).

The app runs an aggregator in the same process and its RSS imports (`hyperrss_aggregator::RssImports`),
and reaches both only through `hyperrss-aggregator-http`'s routes (`/feeds/`, `/api/`, including
`/api/imports`), as any client would. Rust parses each
feed into plain structs served as JSON at `/reader/feed`, and a static page in `reader/static/`
renders them.

The same app in a desktop window:

```sh
cargo run --release -p hyperrss-desktop                                 # public DHT
cargo run --release -p hyperrss-desktop -- --bootstrap 127.0.0.1:PORT --storage ./desktop-store
```

It keeps its feeds in the platform's app data directory (`--storage` to choose) and logs to
`hyperrss-desktop.log` there. `--follow <feed-id>` (repeatable) follows a feed at startup. It
imports RSS feeds as above. The window loads the page from a custom URL scheme answered in the
same process, so the JSON API is on no port. Files are the exception: WebKitGTK plays audio and
video only over HTTP, so they are served on a loopback port, under a random per-launch path and
only to requests for that address. Closing the window stops seeding.

To try it on real feeds, see [Testing](#testing): `scripts/app.sh` opens it on the test feeds.

## Testing

`cargo test` runs the workspace's tests (`cargo test -p hyperrss-desktop` for the desktop app,
which needs WebKitGTK). Beyond that, the scripts in [`scripts/`](scripts/) run real feeds
through importers, aggregators and the desktop app; [`scripts/README.md`](scripts/README.md)
explains each, and how to run the app on them:

```sh
scripts/app.sh                                  # the desktop app on the test feeds, kept in ./data
BOOTSTRAP=88.99.3.86:49737 scripts/app.sh       # the same on the public DHT
```

The feeds we test with, each with a comment on what it exercises, are listed in
[`scripts/test_feeds.txt`](scripts/test_feeds.txt).

## formatting

To format source code, `rustfmt` needs to run with nightly ([more info](https://github.com/rust-lang/rustfmt?tab=readme-ov-file#on-the-nightly-toolchain)): `cargo +nightly fmt`.

## Releasing

* Releasing run `cargo release  ... `
