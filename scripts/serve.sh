#!/usr/bin/env bash
# Serve a mirrored podcast for trying in a podcast app: a local bootstrap node, an importer
# mirroring the newest episodes of a real feed, and one aggregator serving it as RSS. Prints the
# RSS URL and keeps everything running until Ctrl-C.
#
# Usage: scripts/serve.sh <out-dir> [debug|release]
#   FEED_URL       source feed (default https://feed.skeptoid.com/)
#   MAX_INITIAL_ITEMS  episodes to mirror on the first import (default 3)
#   LISTEN         the aggregator's address (default 127.0.0.1:8100). To reach it from a phone
#                  on the same network, use 0.0.0.0:8100 and subscribe to
#                  http://<this machine's LAN address>:8100/feeds/<feed>/rss.xml. Apps that fetch
#                  feeds from their own servers (Overcast, Pocket Casts) cannot reach it; apps that
#                  fetch on the device (AntennaPod, gPodder, VLC) can.
#   LIVE_RUST_LOG  RUST_LOG for every process (default "warn")
#
# Logs and stores go in <out-dir>, which is emptied first. Needs network access for the source
# feed.
set -u
OUT=${1:?usage: $0 <out-dir> (the source feed goes in FEED_URL)}
case $OUT in *://*) echo "$0: '$OUT' looks like a URL; the first argument is the output directory, set FEED_URL=<url> for the feed" >&2; exit 2;; esac
PROFILE=${2:-debug}
HRSS=$(cd "$(dirname "$0")/.." && pwd)
FEED_URL=${FEED_URL:-https://feed.skeptoid.com/}
MAX_INITIAL_ITEMS=${MAX_INITIAL_ITEMS:-3}
LISTEN=${LISTEN:-127.0.0.1:8100}
export RUST_LOG=${LIVE_RUST_LOG:-warn}
PROFILE_FLAG=$([ "$PROFILE" = release ] && echo --release)

(cd "$HRSS" && cargo build -q --examples -p hyperrss -p hyperrss-import \
  && cargo build -q $PROFILE_FLAG -p hyperrss-aggregator-http) || exit 1

rm -rf "$OUT"; mkdir -p "$OUT"
PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null; wait 2>/dev/null; }
trap cleanup EXIT
trap 'exit 0' INT TERM

"$HRSS/target/debug/examples/bootstrap" > "$OUT/bootstrap.log" 2>&1 &
PIDS+=($!)
for _ in $(seq 50); do grep -q listening "$OUT/bootstrap.log" && break; sleep 0.1; done
BOOT=$(grep -o '127.0.0.1:[0-9]*' "$OUT/bootstrap.log")

echo "importing up to $MAX_INITIAL_ITEMS episodes of $FEED_URL (log: $OUT/import.log)..."
"$HRSS/target/debug/examples/import" "$OUT/store-import" podcast "$FEED_URL" \
  --bootstrap "$BOOT" --max-initial-items "$MAX_INITIAL_ITEMS" > "$OUT/import.log" 2>&1 &
PIDS+=($!)
for _ in $(seq 1200); do grep -q "imported\|import failed" "$OUT/import.log" && break; sleep 0.5; done
FEED=$(grep -A2 "feed id" "$OUT/import.log" | grep -oE '[A-Za-z0-9_-]{40,}')
echo "import: $(grep -m1 'imported\|import failed' "$OUT/import.log")"
[ -n "$FEED" ] || { echo "no feed id in $OUT/import.log"; exit 1; }

AGGREGATOR="$HRSS/target/$PROFILE/hyperrss-aggregator"
"$AGGREGATOR" "$OUT/store-aggregator" --follow "$FEED" --bootstrap "$BOOT" --listen "$LISTEN" \
  > "$OUT/aggregator.log" 2>&1 &
PIDS+=($!)
for _ in $(seq 150); do curl -s -o /dev/null "http://${LISTEN/0.0.0.0/127.0.0.1}/" && break; sleep 0.2; done

echo
echo "serving. Subscribe to:"
echo "   http://${LISTEN/0.0.0.0/<this machine>}/feeds/$FEED/rss.xml"
echo "logs in $OUT; Ctrl-C to stop."
wait
