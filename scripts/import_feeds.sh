#!/usr/bin/env bash
# Mirror the test feeds (scripts/test_feeds.txt) into hyperrss feeds and keep their importers
# running, the newest MAX_INITIAL_ITEMS entries of each. Prints each feed's id, and the command to
# follow them in the app, then keeps everything running (and re-polling) until Ctrl-C.
#
# Usage: scripts/import_feeds.sh <out-dir> [debug|release]
#   MAX_INITIAL_ITEMS  entries to import per feed on the first run (default 2)
#   BOOTSTRAP      an existing DHT bootstrap node (ip:port) to use instead of starting one here,
#                  such as a public one (see scripts/README.md)
#   FEEDS_FILE     the feeds to mirror (default scripts/test_feeds.txt)
#   LIVE_RUST_LOG  RUST_LOG for every process (default "warn")
#
# A local bootstrap node is started unless BOOTSTRAP is set. Then the app must use the printed
# --bootstrap address, and only processes on this machine can reach these feeds.
#
# Each importer keeps its store in <out-dir>/store-<name>, which is kept between runs: an importer
# resumes where it left off, under the same feed id. Logs go in <out-dir>/<name>.log.
set -u
OUT=${1:?usage: $0 <out-dir> [debug|release]}
case $OUT in *://*) echo "$0: '$OUT' looks like a URL; the first argument is the output directory" >&2; exit 2;; esac
PROFILE=${2:-debug}
HRSS=$(cd "$(dirname "$0")/.." && pwd)
MAX_INITIAL_ITEMS=${MAX_INITIAL_ITEMS:-2}
export RUST_LOG=${LIVE_RUST_LOG:-warn}
PROFILE_FLAG=$([ "$PROFILE" = release ] && echo --release)

# name and source URL of each feed to import, from FEEDS_FILE: "<name> <url>" lines, where '#'
# starts a comment and anything after the URL is ignored
FEEDS_FILE=${FEEDS_FILE:-$HRSS/scripts/test_feeds.txt}
FEEDS=()
while read -r name url _; do
  case $name in '' | '#'*) continue ;; esac
  FEEDS+=("$name $url")
done < "$FEEDS_FILE"
[ ${#FEEDS[@]} -gt 0 ] || { echo "no feeds in $FEEDS_FILE"; exit 1; }

(cd "$HRSS" && cargo build -q $PROFILE_FLAG --examples -p hyperrss -p hyperrss-import) || exit 1
EXAMPLES="$HRSS/target/$PROFILE/examples"

mkdir -p "$OUT"
PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null; wait 2>/dev/null; }
trap cleanup EXIT
trap 'exit 0' INT TERM

if [ -n "${BOOTSTRAP:-}" ]; then
  BOOT=$BOOTSTRAP
else
  "$EXAMPLES/bootstrap" > "$OUT/bootstrap.log" 2>&1 &
  PIDS+=($!)
  for _ in $(seq 50); do grep -q listening "$OUT/bootstrap.log" && break; sleep 0.1; done
  BOOT=$(grep -o '127.0.0.1:[0-9]*' "$OUT/bootstrap.log")
  [ -n "$BOOT" ] || { echo "the bootstrap node did not start; see $OUT/bootstrap.log"; exit 1; }
fi
echo "DHT bootstrap node: $BOOT"

for feed in "${FEEDS[@]}"; do
  read -r name url <<< "$feed"
  echo "importing the newest $MAX_INITIAL_ITEMS of $name ($url)..."
  "$EXAMPLES/import" "$OUT/store-$name" "$name" "$url" \
    --bootstrap "$BOOT" --max-initial-items "$MAX_INITIAL_ITEMS" > "$OUT/$name.log" 2>&1 &
  PIDS+=($!)
done

# Wait for each importer's first pass (podcast episodes can take a few minutes), then report.
declare -A FEED_IDS
for feed in "${FEEDS[@]}"; do
  read -r name _ <<< "$feed"
  log="$OUT/$name.log"
  for _ in $(seq 1200); do grep -q "imported\|import failed" "$log" && break; sleep 0.5; done
  FEED_IDS[$name]=$(grep -A2 "feed id" "$log" | grep -oE '[A-Za-z0-9_-]{40,}')
  echo "  $name: $(grep -m1 'imported\|import failed' "$log" || echo "no result yet, see $log")"
done

echo
echo "feed ids:"
for feed in "${FEEDS[@]}"; do
  read -r name _ <<< "$feed"
  echo "  $name  ${FEED_IDS[$name]:-(none: see $OUT/$name.log)}"
done
echo
echo "follow them in the app (paste each id, then Refresh):"
echo "  cargo run -p hyperrss-reader -- --storage <app-store> --bootstrap $BOOT"
echo
echo "importers running and re-polling; logs in $OUT; Ctrl-C to stop."
wait
