# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

- `FeedItem`, `ItemKey`, `Kind` and `Metadata`: a general schema where each feed and item declares
  its `Kind`, which decides the shape of its data.
- `KeyedBlobs::get_range` and `range_stream`.
- `Peer::update`.

### Changed

- `OrderedHyperbee` is now `Feed`, and stores `FeedItem`s. The stored format changed, so existing
  feeds can't be read, and it is no longer compatible with JS hyper-rss.
- Feed order no longer breaks at 1,000,000 items.
- `Feed::append` writes the item before its order entry, so a crash can't leave a feed that fails
  to read.

### Removed

- `RssItem`, `ParsedFeed` and `NewItem`, and the `Peer` methods built on them (`get_missing`,
  `add_new_items`, `update_metadata`, `update_feed`). Deciding what is new in a source belongs to
  importers.

<!-- next-url -->
[Unreleased]: https://github.com/cowlicks/hyperrss/compare/v0.1.0...HEAD
