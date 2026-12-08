# Testing hrss

How to test hrss beyond `cargo test`: the scripts here run real feeds through importers,
aggregators and the desktop app. Keep this file up to date when a script, its options, or the
test feeds change.

## Automated tests

```sh
cargo test                        # the whole workspace except the desktop app
cargo test -p hyperrss-desktop    # the desktop app (needs WebKitGTK, so not a default member)
```

The tests run peers on loopback with a local bootstrap node; nothing touches the internet.

## The test feeds

[`test_feeds.txt`](test_feeds.txt) lists the real feeds we test with, one `<name> <url>` per line,
with a comment on what each one exercises. `import_feeds.sh` (and so `app.sh`) mirrors every feed
in it; comment a line out to leave a feed out, or point `FEEDS_FILE` at another list. Add a feed
there when it covers something the others don't, and say what in its comment.

## Scripts

Each takes an output directory for its stores and logs, and most take `release` as a second
argument (debug builds are slow: about 2 MB/s). Each script's header documents its options.

| Script | What it runs |
|---|---|
| `app.sh [data-dir]` | The importers below and the desktop app following them. Closing the window stops everything. |
| `import_feeds.sh <dir>` | A local bootstrap node and an importer per test feed, kept running and re-polling. Prints the feed ids and the `--bootstrap` address. |
| `serve.sh <dir>` | One mirrored podcast served as RSS by an aggregator, to try in a podcast app. |
| `live_check.sh <dir>` | An importer, then several aggregators joining one after another, each downloading the newest episode in full: sizes, times, SHA-256s, CPU, dropped connections. |
| `seeding_demo.sh <dir>` | Listener B gets the whole feed from listener A with the importer stopped: seeding between listeners. |
| `test_feed.py [--port 8765]` | A podcast feed served locally that gains an episode each time you press Enter. See below. |

## Running the desktop app on the test feeds

```sh
scripts/app.sh
```

builds the app, starts `import_feeds.sh` on `data/feeds`, and opens the app on `data/app`
following every test feed. `data/` is ignored by git and kept between runs: the importers keep
their feed ids and fetch only new entries, and the app keeps what it has downloaded. A first run
imports the newest two entries of each feed, which takes a few minutes for the podcasts. The app
logs to `data/app/hyperrss-desktop.log`, the importers to `data/feeds/<name>.log`.

Fresher instances:

```sh
rm -rf data/app && scripts/app.sh       # a new app store; the imported feeds are kept
scripts/app.sh /tmp/hrss-fresh          # everything new: re-imports, new feed ids
cargo run --release -p hyperrss-desktop -- --storage /tmp/hrss-app   # the app alone, public DHT, no feeds
```

Never run two instances on the same directory at once: they would share stores.

## Testing imports by hand with a local feed

```sh
scripts/test_feed.py              # serves http://127.0.0.1:8765/feed.xml
```

A podcast feed with artwork and three episodes, each a real 60-second WAV tone of its own pitch,
so a newly imported episode is easy to tell apart by ear. Files download at 1 MB/s (about 3
seconds each) so the app's download progress is visible. In its terminal, Enter adds an episode
dated now; `break` makes the feed answer 500 and `fix` undoes it; `list` and `quit`. The same is
available over HTTP for scripts: `/admin/add`, `/admin/break`, `/admin/fix`. Options:
`--port`, `--episodes`, `--seconds`, `--rate` (bytes per second, 0 for no limit).

To try an import: run the app (`cargo run -p hyperrss-reader -- --storage /tmp/hrss-manual`, or
the desktop app), paste the feed URL into **Import an RSS feed**, Preview, Import. Then press Enter
in the feed's terminal and click **Check now** on the feed's row: the new episode imports, and it
plays at the new pitch. The episode list is kept in `data/test_feed.json`, so a restarted feed
carries on where it was; `--reset` starts it over (for a fresh app store too, since an app that
imported before already knows the restarted episode ids).

### On the public DHT

By default the scripts start a local bootstrap node, so only processes on this machine see the
feeds. To use the public DHT instead, give `BOOTSTRAP` one of its bootstrap nodes:

```sh
BOOTSTRAP=88.99.3.86:49737 scripts/app.sh
```

`--bootstrap` takes an IP address, not a hostname. The public nodes are `node1.hyperdht.org`
(`88.99.3.86`), `node2` (`142.93.90.113`) and `node3` (`138.68.147.8`), all on port 49737
(addresses as of 2026-12-04). Giving one replaces the built-in list of all three, so if it is
down, startup fails. Peers on the same network connect over their private addresses (the LAN
shortcut); peers on other networks need holepunching, not yet tried across real networks.

## Watching a run

- A process that misbehaves can take the whole session down with it (a UDX busy loop once grew
  importers to 14 GB). For long or experimental runs, cap each process:
  `systemd-run --user --scope -q -p MemoryMax=3G -p MemorySwapMax=0 <command>` kills only that
  process if it goes over.
- More logging: `LIVE_RUST_LOG` (importers and aggregators) and `APP_RUST_LOG` (the app), e.g.
  `warn,udx=debug,hyperdht=debug,hypercore::replication=debug`.
- The desktop window can be driven and inspected through `tauri-driver` (WebDriver on port
  4444), so far by hand; an automated test is still to do.
