#!/usr/bin/env bash
# Seeding demo: listener B gets the whole feed from listener A with the writer offline.
#
# An importer mirrors the newest episode of a real podcast. Listener A (an aggregator) reads the
# RSS and streams the whole episode, so it holds what a listener reads. The importer is then
# stopped, and listener B starts fresh and does the same reads. Prints both listeners' results
# (B's SHA-256 should match A's) and every address B connected to, which should be only A's and
# its own.
#
# Usage: scripts/seeding_demo.sh <out-dir> [debug|release]
#   FEED_URL       source feed (default https://feed.skeptoid.com/)
#   LIVE_RUST_LOG  RUST_LOG for all processes; the connection report needs hyperdht=debug
#                  (default "warn,hypercore::replication=debug,hyperdht=debug")
#
# Everything runs on a local bootstrap node; logs and stores go in <out-dir>. Needs network
# access for the source feed.
set -u
OUT=${1:?usage: $0 <out-dir> (the source feed goes in FEED_URL)}
case $OUT in *://*) echo "$0: '$OUT' looks like a URL; the first argument is the output directory, set FEED_URL=<url> for the feed" >&2; exit 2;; esac
PROFILE=${2:-debug}
HRSS=$(cd "$(dirname "$0")/.." && pwd)
FEED_URL=${FEED_URL:-https://feed.skeptoid.com/}
PROFILE_FLAG=$([ "$PROFILE" = release ] && echo --release)

(cd "$HRSS" && cargo build -q --examples -p hyperrss -p hyperrss-import \
  && cargo build -q $PROFILE_FLAG -p hyperrss-aggregator-http) || exit 1
AGGREGATOR="$HRSS/target/$PROFILE/hyperrss-aggregator"

rm -rf "$OUT"; mkdir -p "$OUT"
PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null; wait 2>/dev/null; }
trap cleanup EXIT
export RUST_LOG="${LIVE_RUST_LOG:-warn,hypercore::replication=debug,hyperdht=debug}"
strip() { sed 's/\x1b\[[0-9;]*m//g' "$1"; }

"$HRSS/target/debug/examples/bootstrap" > "$OUT/bootstrap.log" 2>&1 &
PIDS+=($!)
for _ in $(seq 50); do grep -q listening "$OUT/bootstrap.log" && break; sleep 0.1; done
BOOT=$(grep -o '127.0.0.1:[0-9]*' "$OUT/bootstrap.log")
echo "bootstrap $BOOT"

"$HRSS/target/debug/examples/import" "$OUT/store-import" podcast "$FEED_URL" \
  --bootstrap "$BOOT" --max-initial-items 1 > "$OUT/import.log" 2>&1 &
IMPORT_PID=$!; PIDS+=($IMPORT_PID)
for _ in $(seq 600); do grep -q "imported\|import failed" "$OUT/import.log" && break; sleep 0.5; done
FEED=$(grep -A2 "feed id" "$OUT/import.log" | grep -oE '[A-Za-z0-9_-]{40,}')
echo "import: $(grep -m1 'imported\|import failed' "$OUT/import.log")  feed=$FEED"

start_aggregator() { # name port
  "$AGGREGATOR" "$OUT/store-$1" --follow "$FEED" --bootstrap "$BOOT" --listen "127.0.0.1:$2" \
    > "$OUT/$1.log" 2>&1 &
  PIDS+=($!)
  for _ in $(seq 150); do curl -s -o /dev/null "http://127.0.0.1:$2/" && break; sleep 0.2; done
}

read_everything() { # name port: the RSS, then the newest episode's enclosure in full
  local name=$1 port=$2 rss url title full="no enclosure in rss"
  rss=$(curl -s --max-time 70 -o "$OUT/$name.rss.xml" -w "%{http_code} %{time_total}s" \
    "http://127.0.0.1:$port/feeds/$FEED/rss.xml")
  url=$(grep -o 'enclosure url="[^"]*"' "$OUT/$name.rss.xml" 2>/dev/null | head -1 | cut -d'"' -f2)
  # The second <title> is the newest item's; the first is the channel's.
  title=$(grep -o '<title>[^<]*</title>' "$OUT/$name.rss.xml" 2>/dev/null | sed -n 2p \
    | sed 's/<[^>]*>//g')
  if [ -n "$url" ]; then
    full=$(curl -s --max-time 200 -o "$OUT/$name.mp3" \
      -w "%{http_code} %{size_download}B %{time_total}s" "$url")
    full="$full sha=$(sha256sum "$OUT/$name.mp3" | cut -c1-16)"
  fi
  echo "$name: rss $rss \"$title\" | enclosure $full"
}

start_aggregator listenerA 8201
read_everything listenerA 8201

kill "$IMPORT_PID"; wait "$IMPORT_PID" 2>/dev/null
if kill -0 "$IMPORT_PID" 2>/dev/null; then echo "importer still running"; exit 1; fi
echo "importer stopped"

start_aggregator listenerB 8202
read_everything listenerB 8202

# The importer saw listener A connect from A's DHT address.
A_ADDRESS=$(strip "$OUT/import.log" | grep -oE 'server: new connection.*destination=[0-9.:]+' \
  | grep -oE '[0-9.]+:[0-9]+$' | sort -u | head -1)
echo "listener A is at $A_ADDRESS; listener B connected to:"
strip "$OUT/listenerB.log" | grep -oE 'client: PEER_HANDSHAKE answered, connecting server_address=[0-9.:]+' \
  | grep -oE '[0-9.]+:[0-9]+$' | sort | uniq -c \
  | while read -r count address; do
      who="itself or another peer"
      [ "$address" = "$A_ADDRESS" ] && who="listener A"
      echo "   $address ($who), $count connection(s)"
    done
echo "listener B warnings and errors: $(strip "$OUT/listenerB.log" | grep -cE ' WARN | ERROR ')"
