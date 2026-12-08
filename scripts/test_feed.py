#!/usr/bin/env python3
"""A podcast feed served locally, for testing imports by hand. Episodes get added on command.

    scripts/test_feed.py [--port 8765] [--episodes 3] [--seconds 60] [--rate 1000000] [--reset]

Serves http://127.0.0.1:<port>/feed.xml, a podcast with channel artwork and `--episodes`
episodes. Each episode is a real WAV file you can play: a tone of its own pitch for `--seconds`
seconds, so a newly imported episode is easy to tell apart by ear. Files download at `--rate`
bytes per second (0 for no limit), so the app's download progress is visible.

Type in this terminal:

    Enter, or "add"    add an episode, dated now (the newest)
    "break"            make /feed.xml answer 500 Internal Server Error
    "fix"              undo "break"
    "list"             list the episodes
    "quit"             stop (or Ctrl-C)

The same over HTTP, for scripts: GET /admin/add, /admin/break, /admin/fix.

The episode list (numbers and dates) is kept in `data/test_feed.json`, so a restarted feed keeps
its episodes and the next one added is new to an app that imported the earlier ones. `--reset`
starts over with `--episodes` episodes, whose ids an app that imported before already knows.
The audio is made in memory on first request.

Standard library only.
"""

import argparse
import email.utils
import http.server
import json
import math
import struct
import sys
import threading
import time
import wave
import zlib
from datetime import datetime, timedelta, timezone
from io import BytesIO
from pathlib import Path

STATE_FILE = Path(__file__).resolve().parent.parent / "data" / "test_feed.json"
SAMPLE_RATE = 22050
CHUNK_BYTES = 64 * 1024
# A whole-tone scale from A3, so each episode sounds different from the one before.
BASE_FREQUENCY_HZ = 220.0


class TestFeed:
    """The feed's episodes and whether it is broken, shared by the server and the terminal."""

    def __init__(self, episode_count, seconds, reset):
        self.lock = threading.Lock()
        self.seconds = seconds
        self.broken = False
        self.audio_by_number = {}
        if STATE_FILE.exists() and not reset:
            saved = json.loads(STATE_FILE.read_text())
            self.published_by_number = {
                int(number): datetime.fromisoformat(published) for number, published in saved.items()
            }
            return
        now = datetime.now(timezone.utc).replace(microsecond=0)
        # Older episodes a day apart, the newest an hour ago.
        self.published_by_number = {
            number: now - timedelta(hours=1) - timedelta(days=episode_count - number)
            for number in range(1, episode_count + 1)
        }
        self.save()

    def save(self):
        STATE_FILE.parent.mkdir(exist_ok=True)
        STATE_FILE.write_text(json.dumps(
            {number: published.isoformat() for number, published in self.published_by_number.items()},
            indent=2))

    def add_episode(self):
        with self.lock:
            number = max(self.published_by_number, default=0) + 1
            self.published_by_number[number] = datetime.now(timezone.utc).replace(microsecond=0)
            self.save()
            return number

    def frequency_hz(self, number):
        return BASE_FREQUENCY_HZ * 2 ** (2 * ((number - 1) % 12) / 12)

    def audio(self, number):
        """Episode `number`'s WAV file, made on first use."""
        with self.lock:
            if number not in self.published_by_number:
                return None
            if number not in self.audio_by_number:
                self.audio_by_number[number] = tone_wav(self.frequency_hz(number), self.seconds)
            return self.audio_by_number[number]

    def wav_bytes(self):
        return 44 + self.seconds * SAMPLE_RATE * 2

    def feed_xml(self, origin):
        with self.lock:
            episodes = sorted(self.published_by_number.items(), reverse=True)
        items = "".join(
            f"""
    <item>
      <guid isPermaLink="false">test-episode-{number}</guid>
      <title>Episode {number}: {self.frequency_hz(number):.0f} Hz</title>
      <pubDate>{email.utils.format_datetime(published)}</pubDate>
      <description>A {self.seconds}-second tone at {self.frequency_hz(number):.0f} Hz, added {published:%H:%M:%S} UTC.</description>
      <itunes:duration>{self.seconds}</itunes:duration>
      <enclosure url="{origin}/episodes/{number}.wav" length="{self.wav_bytes()}" type="audio/wav"/>
    </item>"""
            for number, published in episodes
        )
        return f"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd">
  <channel>
    <title>hrss Test Podcast</title>
    <link>{origin}/</link>
    <description>A local podcast for testing imports. Each episode is a tone of its own pitch.</description>
    <itunes:image href="{origin}/artwork.png"/>{items}
  </channel>
</rss>
""".encode()

    def describe(self):
        with self.lock:
            episodes = sorted(self.published_by_number.items())
        return "\n".join(
            f"  episode {number}: {self.frequency_hz(number):.0f} Hz, published {published:%Y-%m-%d %H:%M:%S} UTC"
            for number, published in episodes
        )


def tone_wav(frequency_hz, seconds):
    """A mono 16-bit WAV of a sine tone, faded in and out so it does not click."""
    sample_count = seconds * SAMPLE_RATE
    fade_samples = SAMPLE_RATE // 10
    samples = bytearray()
    for index in range(sample_count):
        fade = min(1.0, index / fade_samples, (sample_count - index) / fade_samples)
        value = 0.3 * fade * math.sin(2 * math.pi * frequency_hz * index / SAMPLE_RATE)
        samples += struct.pack("<h", int(value * 32767))
    output = BytesIO()
    with wave.open(output, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(SAMPLE_RATE)
        wav.writeframes(bytes(samples))
    return output.getvalue()


def artwork_png(size=600):
    """A square PNG: a diagonal gradient, enough to see that artwork came through."""
    rows = b"".join(
        b"\x00" + b"".join(bytes((40 + x * 150 // size, 90, 160 + y * 80 // size)) for x in range(size))
        for y in range(size)
    )

    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    header = struct.pack(">IIBBBBB", size, size, 8, 2, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b"")


def make_handler(feed, origin, rate_bytes_per_second, artwork):
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            path = self.path.split("?")[0]
            if path == "/feed.xml":
                if feed.broken:
                    return self.reply(500, b"broken on purpose (type 'fix' in the terminal)", "text/plain")
                return self.reply(200, feed.feed_xml(origin), "application/rss+xml; charset=utf-8")
            if path == "/artwork.png":
                return self.reply(200, artwork, "image/png")
            if path.startswith("/episodes/") and path.endswith(".wav"):
                number = path[len("/episodes/"):-len(".wav")]
                audio = feed.audio(int(number)) if number.isdigit() else None
                if audio is None:
                    return self.reply(404, b"no such episode", "text/plain")
                return self.send_slowly(audio, "audio/wav")
            if path == "/admin/add":
                number = feed.add_episode()
                print(f"\nadded episode {number} (over HTTP)", flush=True)
                return self.reply(200, f"added episode {number}\n".encode(), "text/plain")
            if path in ("/admin/break", "/admin/fix"):
                feed.broken = path == "/admin/break"
                print(f"\nfeed {'broken' if feed.broken else 'fixed'} (over HTTP)", flush=True)
                return self.reply(200, f"{path[len('/admin/'):]}\n".encode(), "text/plain")
            self.reply(404, b"not found", "text/plain")

        def reply(self, status, body, content_type):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def send_slowly(self, body, content_type):
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                for start in range(0, len(body), CHUNK_BYTES):
                    chunk = body[start:start + CHUNK_BYTES]
                    self.wfile.write(chunk)
                    if rate_bytes_per_second:
                        time.sleep(len(chunk) / rate_bytes_per_second)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, format, *args):
            sys.stderr.write(f"{self.log_date_time_string()} {format % args}\n")

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--port", type=int, default=8765, help="port to serve on (default 8765)")
    parser.add_argument("--episodes", type=int, default=3,
                        help="episodes to start with, on the first run or with --reset (default 3)")
    parser.add_argument("--reset", action="store_true",
                        help=f"forget the episodes kept in {STATE_FILE} and start over")
    parser.add_argument("--seconds", type=int, default=60, help="length of each episode (default 60)")
    parser.add_argument("--rate", type=int, default=1_000_000,
                        help="download speed in bytes per second, 0 for no limit (default 1000000)")
    args = parser.parse_args()

    origin = f"http://127.0.0.1:{args.port}"
    feed = TestFeed(args.episodes, args.seconds, args.reset)
    server = http.server.ThreadingHTTPServer(
        ("127.0.0.1", args.port), make_handler(feed, origin, args.rate, artwork_png()))
    threading.Thread(target=server.serve_forever, daemon=True).start()

    print(f"serving {origin}/feed.xml (episodes kept in {STATE_FILE})")
    print(f"each episode is {feed.wav_bytes() / 1e6:.1f} MB"
          + (f", downloading at {args.rate / 1e6:g} MB/s" if args.rate else ""))
    print(feed.describe())
    print('Enter adds an episode; also "break", "fix", "list", "quit".')
    try:
        for line in sys.stdin:
            command = line.strip().lower()
            if command in ("", "add"):
                number = feed.add_episode()
                print(f"added episode {number} ({feed.frequency_hz(number):.0f} Hz)")
            elif command in ("break", "fix"):
                feed.broken = command == "break"
                print("/feed.xml now answers 500" if feed.broken else "/feed.xml works again")
            elif command == "list":
                print(feed.describe())
            elif command in ("quit", "exit", "q"):
                break
            else:
                print(f"unknown command {command!r}: Enter, add, break, fix, list or quit")
    except KeyboardInterrupt:
        pass
    server.shutdown()


if __name__ == "__main__":
    main()
