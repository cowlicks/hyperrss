# Search design notes

Notes from a design discussion on 2026-12-05 about a shared, Hypercore-based search index for
hyperrss feeds. Nothing here is built yet. See the "Discovery" and "Search" items in
`FEATURES.md` for where this fits.

Backends are being tried in the `../search` workspace: every one implements the traits in
`search-core`, and `search-eval` compares them on the same corpus.

## Goals

- Let users find p2p feeds without being handed an id or `hyperrss://` link.
- Stop people from mirroring an RSS feed that someone has already mirrored (dedupe by source URL).
- Readers should not have to download the whole index to run a query, once it gets large.
- Allow more than one curator, so the index is not a single point of control.

Local search over the feeds a user already follows is a separate problem. SQLite FTS or tantivy
over local data covers it, and none of the design below is needed for it.

## What Hypercore gives us, and what it doesn't

Gives: one signed writer, an append-only log, random access to any block by index, sparse
replication with a merkle proof per block, and `clear` to drop old blocks locally.

Doesn't give: content addressing, multiple writers (Autobase is not in the Rust stack), or cheap
rewrites. Truncating forks the core, so treat the log as strictly append-only.

## Logical layout

Whatever the physical structure, the index holds:

```
meta/schema                    -> { version, normalizer: "nfkc-lower-v1" }
feed/<doc-id>                  -> { feed_id, title, description, source_url, tags, language, item_count }
source/<normalized-rss-url>    -> <doc-id>          # dedupe: "already mirrored?"
term/<term>                    -> posting list of doc-ids, with field (title|desc|tag) and weight
tag/<tag>                      -> posting list of doc-ids
```

- Index at the feed level first (title, description, author, tags, categories). At 100k feeds
  with about 30 terms each that is around 3M postings. Indexing individual items is 10 to 100
  times bigger; leave it until someone needs it.
- Use dense integer doc ids (`u32`) with a feed table that maps them to 32-byte feed ids. With
  32-byte ids in every posting, 3M postings carry 96 MB of ids alone.
- Store posting lists as roaring bitmaps (`roaring` crate): small, and AND/OR are fast.
- The normalizer is part of the protocol. Clients must normalize query terms exactly as the
  writer did. Record its version in `meta/schema` and bump it when it changes.
- The importer checks `source/<url>` before importing and offers to follow the existing feed.

## Who writes it

1. **Curator only, at first.** The curator (the author, at first) runs an indexer that adds every
   feed they mirror, plus submissions they approve. The index key ships with the app as the
   default index.
2. **Submissions.** A user who wants a feed listed appends a request to their own small core, or
   announces it. The curator's indexer reads these and decides. Only the curator writes to the
   index, so it cannot be spammed.
3. **Forks and multiple curators.** Don't merge writers. The client follows a list of index keys,
   the same way it follows feeds, queries each one, and unions the results. Trust is "which
   indexes you follow". Forking means copying wanted entries into your own index, or starting a
   niche index. This works with any of the physical structures below.

## Physical structure options

| Option | Practical on Hypercore? | Notes |
|---|---|---|
| Whole-index snapshot (FST / SQLite FTS / tantivy file) | Yes, easiest | Append the file as blocks (or via the `blobs` crate), then a pointer block naming the current version. Readers download the range in full. Updates mean a new version, and the old one is `clear`ed. Almost no new code. Gives fuzzy and ranked search. |
| Hyperbee (`bee` crate) | Yes, exists today | Matches the log model. Slow sparse lookups at scale (see below). Depends on sparse `traverse` working. |
| Immutable segments (LSM / static B+tree) | Yes, but custom | Best read latency. A custom format plus a few hundred lines of code. Depends on sparse block-range fetches working. |
| Roaring bitmaps, integer doc ids | Yes | Encodings that go inside any of the above. |
| FST as the term dictionary | Yes, if downloaded whole | Fine as a few-MB piece of a snapshot or segment (`fst` crate). Walking it block by block over the network costs a round trip per hop. |
| Merkle search tree / prolly tree | No | Nodes point to each other by hash, so it needs another hash-to-block-number index. Structure sharing between forks never pays off: each fork is its own core with its own blocks, and replication is per core. Only makes sense with a content-addressed store next to Hypercore. |
| DHT keyword search (rsjukes style) | Not Hypercore-based | Uses DHT records. No curator, but open to Sybil attacks and spam, no ranking, and keywords live on different nodes, so AND queries need many lookups. Possible fallback for uncurated feeds. |

### Why Hyperbee is slow for this at scale

From the `bee` crate (`src/lib.rs`, `src/schema.proto`):

- `MAX_KEYS = 8`, so 3M entries makes a tree about 7 levels deep.
- Nodes store keys as block seq numbers; the key bytes are in other blocks. Binary-searching a
  node means fetching about 3 more key blocks (or all 8 in parallel).
- A sparse lookup costs roughly 7 sequential round trips and 20 to 60 block fetches.
- Each `put` appends a block that rewrites the path from the root, so bulk building or rebuilding
  millions of postings has heavy write amplification.

Hyperbee suits incremental single-key updates by one writer. A search index mostly gets bulk
rebuilds and many reads.

### Immutable segments in a Hypercore

```
hypercore blocks:
  [seg A: posting blocks ... | term index block] [seg B: ...] ... [manifest]
                                                                    ^ always the last block
manifest -> { schema, live segments: [(start, len, term_index_block)], feed table location }
```

- A segment holds postings sorted by term, packed into large blocks (around 64 KB), plus one
  sparse index block listing the first term of each posting block. Fanout is in the thousands,
  so depth is 1 to 2. An FST could replace the sparse index block.
- Lookup: the manifest is the head block (readers learn the length during the handshake), then
  the term index blocks (cached after the first query), then the posting block. About 2 round
  trips, and segments can be fetched in parallel.
- Updates are LSM-style: append a small delta segment (new feeds, tombstones) and a new manifest.
  Once there are enough deltas, write a merged segment and `clear` the old blocks. Readers search
  segments newest first.
- Every block is still verified by the Hypercore merkle tree.

### The snapshot backend as built (`search-snapshot`)

The snapshot holds the feed records only, not postings. Readers download all of it and build the
term index locally, so postings never travel and each reader indexes with its own normalizer
(`TERM_NORMALIZER_VERSION` then only matters for backends that store postings). The records are
cut into 64 KiB blocks with a manifest as the last block; an update appends a whole new snapshot
and manifest in one batch, then clears the previous snapshot. The writer refuses a batch with an
invalid source URL, or one that would give two feeds the same normalized source URL.

## Recommended path

1. **Now (hundreds to thousands of feeds):** a whole-index snapshot in a core. Simplest, and
   doesn't depend on the sparse-replication gaps. Good until the index reaches tens of MB.
2. **When it outgrows a quick download:** immutable segments with integer doc ids and roaring
   postings, once sparse block-range fetches work. Use Hyperbee instead only if incremental
   single-key updates matter more than lookup speed.
3. Skip Merkle search trees. Handle forks by following several indexes in the client.

## Open questions and dependencies

- Steps 2 and the Hyperbee option both depend on the sparse want/unwant gap in `../TODO.md`. If
  shared search becomes a priority, that item should move up.
- Does `bee`'s `traverse` wait for blocks on demand over a sparse replica?
- Round trips per query against real peers, not loopback.
- Ranking beyond field weights: popularity can't be known without trusting someone's numbers.
- How submissions are discovered: a submissions core per user, DHT announces, or both.
