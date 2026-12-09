# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

- `FeedItem`, `ItemKey`, `Kind` and `Metadata`: a general schema where each feed, item and blob
  declares its `Kind`, which decides the shape of its data.
- `KeyedBlobs::get_range` and `range_stream`.
- `Peer::update`.
- `Peer::connected_peer_count`.
- `Feed::prepend`: add an item before the oldest, for history older than anything the feed holds.
- `KeyedBlobs::put_reader`: store a blob from any `AsyncRead` under a key worked out beforehand,
  holding only a few blocks in memory; skips reading if the key is stored, and checks the bytes
  hash to the key (`KeyedBlobsError::WrongKey`). `KeyedBlobs::put` is now `put_reader` of the
  slice. Needs `hyperblobs::Hyperblobs::put_reader` (unreleased).
- `BlobHasher`: works out a `BlobKey` from a blob's bytes as they arrive.
- `BlobKey`: a blob's key, the SHA-256 of its bytes, written in JSON as a blob reference
  (`hyperrss-blob:<sha256>`). `BlobEntry`, the value stored under it, with the blob's `Metadata`;
  `BlobEntry::content_type` reads its type by the `content_type` convention.

### Changed

- No longer depends on `hypercore_handshake` directly; `CipherTrait` comes from hypercore's
  re-export, `hypercore::hypercore_handshake`.
- `OrderedHyperbee` is now `Feed`, and stores `FeedItem`s. The stored format changed, so existing
  feeds can't be read, and it is no longer compatible with JS hyper-rss.
- Feed order no longer breaks at 1,000,000 items.
- Positions in a feed's `order` namespace are exactly 8 bytes (other lengths fail reads with
  `FeedError::InvalidOrderKey`). A feed's first item goes at 2^63, and appends and prepends go
  2^32 apart, leaving room to insert between items. Feeds written before start at 0 and take no
  prepends (`FeedError::NoPositionBeforeOldest`): re-create them to backfill.
- `Feed::append` writes the item before its order entry, so a crash can't leave a feed that fails
  to read.
- `KeyedBlobs` is content-addressed: `put(blob, metadata)` stores a blob under its `BlobKey`
  unless it is already there, and never rebinds a key. `get_entry` replaces `get_id`, and caches
  what it finds. The stored format changed, so existing feeds can't be read.

### Removed

- `RssItem`, `ParsedFeed` and `NewItem`, and the `Peer` methods built on them (`get_missing`,
  `add_new_items`, `update_metadata`, `update_feed`). Deciding what is new in a source belongs to
  importers.
- `KeyedBlobs::maybe_put` (`put` now behaves like it), `get_id` and `get_keys_and_blobs`.

<!-- next-url -->
[Unreleased]: https://github.com/cowlicks/hyperrss/compare/v0.1.0...HEAD
