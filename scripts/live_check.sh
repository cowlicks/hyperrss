#!/usr/bin/env bash
# Live check: an importer mirroring a real podcast, then several aggregators joining one after
# another, each reading the RSS and downloading the newest episode in full. Prints per
# aggregator the RSS status, the download's size, time and SHA-256, the CPU it used, and a
# running count of dropped connections in every log; then idle CPU.
#
# Usage: scripts/live_check.sh <out-dir>
#   FEED_URL       source feed (default https://feed.skeptoid.com/)
#   LIVE_RUST_LOG  RUST_LOG for the importer and aggregators, e.g.
#                  "warn,udx=debug,hyperdht=debug,hypercore::replication=debug"
#
# Everything runs on a local bootstrap node; logs and stores go in <out-dir>. Needs network
# access for the source feed.
set -u
OUT=${1:?usage: $0 <out-dir> (the source feed goes in FEED_URL)}
case $OUT in *://*) echo "$0: '$OUT' looks like a URL; the first argument is the output directory, set FEED_URL=<url> for the feed" >&2; exit 2;; esac
HRSS=$(cd "$(dirname "$0")/.." && pwd)
FEED_URL=${FEED_URL:-https://feed.skeptoid.com/}

(cd "$HRSS" && cargo build -q --examples -p hyperrss -p hyperrss-import \
  && cargo build -q -p hyperrss-aggregator-http \
  && cargo build -q --release -p hyperrss-aggregator-http) || exit 1

rm -rf "$OUT"; mkdir -p "$OUT"
PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null; wait 2>/dev/null; }
trap cleanup EXIT

strip() { sed 's/\x1b\[[0-9;]*m//g' "$1"; }
drops() { strip "$1" | grep -c 'receive failed (unexpected end of file)\|InSocketErr'; }
cpu_ticks() { awk '{print $14+$15}' "/proc/$1/stat"; }
TCK=$(getconf CLK_TCK)

"$HRSS/target/debug/examples/bootstrap" > "$OUT/bootstrap.log" 2>&1 &
PIDS+=($!)
for _ in $(seq 50); do grep -q listening "$OUT/bootstrap.log" && break; sleep 0.1; done
BOOT=$(grep -o '127.0.0.1:[0-9]*' "$OUT/bootstrap.log")
echo "bootstrap $BOOT"

RUST_LOG="${LIVE_RUST_LOG:-}" "$HRSS/target/debug/examples/import" "$OUT/store-import" podcast \
  "$FEED_URL" --bootstrap "$BOOT" --max-initial-items 1 > "$OUT/import.log" 2>&1 &
IMPORT_PID=$!; PIDS+=($IMPORT_PID)
for _ in $(seq 600); do grep -q "imported\|import failed" "$OUT/import.log" && break; sleep 0.5; done
FEED=$(grep -A2 "feed id" "$OUT/import.log" | grep -oE '[A-Za-z0-9_-]{40,}')
echo "import: $(grep -m1 'imported\|import failed' "$OUT/import.log")  feed=$FEED"

run_aggregator() { # name binary port
  local name=$1 bin=$2 port=$3
  RUST_LOG="${LIVE_RUST_LOG:-}" "$bin" "$OUT/store-$name" --follow "$FEED" --bootstrap "$BOOT" \
    --listen "127.0.0.1:$port" > "$OUT/$name.log" 2>&1 &
  local pid=$!; PIDS+=($pid)
  eval "PID_$name=$pid"
  for _ in $(seq 150); do curl -s -o /dev/null "http://127.0.0.1:$port/" && break; sleep 0.2; done
  local rss url full="no enclosure in rss" c0 c1
  rss=$(curl -s --max-time 70 -o "$OUT/$name.rss.xml" -w "%{http_code} %{time_total}s" \
    "http://127.0.0.1:$port/feeds/$FEED/rss.xml")
  url=$(grep -o 'enclosure url="[^"]*"' "$OUT/$name.rss.xml" 2>/dev/null | head -1 | cut -d'"' -f2)
  c0=$(cpu_ticks "$pid")
  if [ -n "$url" ]; then
    full=$(curl -s --max-time 200 -o "$OUT/$name.mp3" \
      -w "%{http_code} %{size_download}B %{time_total}s" "$url")
    full="$full sha=$(sha256sum "$OUT/$name.mp3" | cut -c1-12)"
  fi
  c1=$(cpu_ticks "$pid")
  echo "$name: rss $rss | full $full | cpu during download $(( (c1-c0)*100/TCK ))/100 s"
  local image_url
  for image_url in $(grep -o 'itunes:image href="[^"]*"' "$OUT/$name.rss.xml" 2>/dev/null \
      | cut -d'"' -f2 | sort -u); do
    echo "   image ${image_url#http://127.0.0.1:$port/feeds/$FEED/}: $(curl -s --max-time 70 \
      -o /dev/null -w "%{http_code} %{size_download}B %{content_type}" "$image_url")"
  done
  printf '   drops so far: import=%s ' "$(drops "$OUT/import.log")"
  for f in "$OUT"/agg*.log; do printf '%s=%s ' "$(basename "$f" .log)" "$(drops "$f")"; done
  echo
}

run_aggregator agg1 "$HRSS/target/debug/hyperrss-aggregator" 8101
run_aggregator agg2 "$HRSS/target/debug/hyperrss-aggregator" 8102
run_aggregator agg3 "$HRSS/target/debug/hyperrss-aggregator" 8103
run_aggregator agg4release "$HRSS/target/release/hyperrss-aggregator" 8104

echo "idle cpu over 5 s:"
for p in "$IMPORT_PID" "$PID_agg1" "$PID_agg4release"; do
  c0=$(cpu_ticks "$p"); sleep 5; c1=$(cpu_ticks "$p")
  echo "   $(tr '\0' ' ' < "/proc/$p/cmdline" | awk '{print $1}'): $(( (c1-c0)*100/TCK ))/100 s"
done
