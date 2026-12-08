#!/usr/bin/env bash
# Run the desktop app on local feeds: start import_feeds.sh (a local bootstrap node and importers
# mirroring the test feeds in scripts/test_feeds.txt), wait for their feed ids, then open the
# desktop app following them. Closing the window, or Ctrl-C, stops everything. See
# scripts/README.md.
#
# Usage: scripts/app.sh [data-dir]
#   data-dir       where everything is kept between runs (default: hrss/data, ignored by git):
#                    <data-dir>/feeds  the importers' stores and logs, so feeds keep their ids and
#                                      are not imported again
#                    <data-dir>/app    the app's store (followed feeds, downloaded episodes) and
#                                      its log, hyperrss-desktop.log
#   MAX_INITIAL_ITEMS  entries to import per feed on the first run (default 2)
#   LIVE_RUST_LOG  RUST_LOG for the importers (default "warn")
#   APP_RUST_LOG   RUST_LOG for the app (default "info")
#   BOOTSTRAP      a DHT bootstrap node (ip:port), such as a public one, instead of a local one
set -u
HRSS=$(cd "$(dirname "$0")/.." && pwd)
DATA=$(mkdir -p "${1:-$HRSS/data}" && cd "${1:-$HRSS/data}" && pwd)
FEEDS_DIR=$DATA/feeds
APP_DIR=$DATA/app
mkdir -p "$FEEDS_DIR" "$APP_DIR"

(cd "$HRSS" && cargo build -q --release -p hyperrss-desktop) || exit 1

IMPORT_OUTPUT=$FEEDS_DIR/import_feeds.out
"$HRSS/scripts/import_feeds.sh" "$FEEDS_DIR" release > "$IMPORT_OUTPUT" 2>&1 &
IMPORT_FEEDS=$!
trap 'kill $IMPORT_FEEDS 2>/dev/null; wait 2>/dev/null' EXIT
trap 'exit 0' INT TERM

echo "starting the importers (first imports of podcast episodes can take a few minutes)..."
until grep -q "importers running" "$IMPORT_OUTPUT"; do
  kill -0 $IMPORT_FEEDS 2>/dev/null || { echo "import_feeds.sh stopped:"; cat "$IMPORT_OUTPUT"; exit 1; }
  sleep 0.5
done
BOOT=$(grep -oE 'bootstrap node: [0-9.]+:[0-9]+' "$IMPORT_OUTPUT" | cut -d' ' -f3)
FOLLOW=()
while read -r name feed_id; do
  echo "  $name  $feed_id"
  FOLLOW+=(--follow "$feed_id")
done < <(sed -n '/^feed ids:/,/^$/p' "$IMPORT_OUTPUT" | grep -E '^  \S+  [A-Za-z0-9_-]{40,}$')
[ ${#FOLLOW[@]} -gt 0 ] || { echo "no feed ids; see $IMPORT_OUTPUT"; exit 1; }

echo "opening the app (bootstrap node $BOOT; app log $APP_DIR/hyperrss-desktop.log)"
RUST_LOG=${APP_RUST_LOG:-info} "$HRSS/target/release/hyperrss-desktop" \
  --storage "$APP_DIR" --bootstrap "$BOOT" "${FOLLOW[@]}"
