# hyperrss storage schema

How a hyperrss feed is laid out on Hypercores, at the level another implementation would need to
read or write one. The Rust types in `hyperrss/` and `import/` follow this document; where they
disagree, that is a bug in one or the other.

Status: schema version 1, the format in use since 2026-11-07. Not frozen yet: changes are still
possible before the first release, and are recorded at the end of this file.

## The layers

The schema is built in five layers. Each one only uses the layer below it, so a reader can stop at
whichever layer it needs: generic Hypercore tools understand layers 1 and 2, a client that lists
titles needs layers 1 to 4, and a podcast player also needs the kinds it plays.

| Layer | Defines | Implemented in | Versioned by |
|---|---|---|---|
| 5. Kinds | specific feed, item and blob kinds, and which item and blob kinds each feed kind holds | `hyperrss-import`, and anyone else | each kind's own `kind.version` |
| 4. Feed model | feeds, items, `metadata: { kind, data }`, shared conventions | `hyperrss/src/item.rs` | the schema version |
| 3. Core contents | the `keys` entry, the feed's namespaces, key shapes and order, blob ids | `Feed`, `KeyedBlobs`, `Peer` | the schema version |
| 2. Core types | what each core is: a JSON-block Hypercore, two Hyperbees, Hyperblobs | the `hypercore`, `hyperbee` and `hyperblobs` crates | their own formats, not defined here |
| 1. Topology | four cores, the feed address, discovery, and `keys` pointing to the others | `Peer` | the schema version |

Layers 1 to 4 are the protocol: changing them affects every reader, so a breaking change to any of
them means a new schema version. Layer 5 is open: anyone can define a kind, and adding or changing
a kind does not change the schema version.

Conventions used below:

- "JSON" means UTF-8 encoded JSON. Readers must ignore object fields they do not know, and must
  treat a missing optional field and a `null` one the same.
- `0x00` is the NUL byte. `||` is byte concatenation.
- "base64url" means RFC 4648 base64url **without padding**.
- JSON field names are snake_case, in every layer, including the kinds of layer 5. The one
  exception is the blob id in layer 3, which is stored as hyperblobs serializes it, in camelCase.

## Layer 1: topology

A feed is four cores, all signed by the publisher:

| Core | Role |
|---|---|
| `keys` | names the other three cores |
| `feed` | the items, their order, and the feed's metadata |
| `blob_keys` | an index of the blobs |
| `blobs` | blob bytes (enclosures, images) |

**Feed address.** A feed is identified by the base64url public key of its `keys` core (43
characters). This is the only thing a publisher hands to subscribers: everything else is reached
from it.

**Discovery.** Publishers announce, and subscribers look up, the `keys` core's *discovery key* as
the DHT topic. The discovery key is the standard Hypercore one-way hash of the public key, so
watching the DHT does not reveal the address, and so does not grant read access.

**Bootstrap.** The `keys` core holds an entry naming the public keys of the other three cores
(its encoding is in layer 3). A subscriber opens `keys`, reads that entry, then opens the other
three.

**Replication.** All four cores replicate over one connection, multiplexed as Corestore does, so a
subscriber can open the other three after the connection is already running.

**Writer note: core names.** The Rust writer keeps its cores in a Corestore under the names
`{name}-keys`, `{name}` (the feed core), `{name}-blobKeys` and `{name}-blobs`, so their key pairs
are derived from the store's primary key and `name`. This only decides where a writer keeps its
keys. Readers never see names, and another writer may name its cores differently. (These names
are not JSON, so the snake_case convention does not apply; changing them would move existing
writer stores to new cores.)

## Layer 2: core types

Builds on layer 1. A reader that stops here can replicate and read a feed's raw blocks and B-tree
entries, without knowing what they mean.

| Core | Type |
|---|---|
| `keys` | a plain Hypercore whose blocks are JSON |
| `feed` | a Hyperbee |
| `blob_keys` | a Hyperbee |
| `blobs` | a Hyperblobs core |

These formats are defined by their own projects, not here:

- **Hyperbee**: an append-only B-tree on a Hypercore, in the format JS hyperbee uses: a header block
  with `protocol: "hyperbee"`, then protobuf-encoded nodes (`bee/src/schema.proto`). Keys and
  values are bytes, and iteration is in ascending byte order of keys.
- **Hyperblobs**: blobs stored back to back as plain blocks, each identified by a blob id (its
  offsets and lengths, encoded in layer 3). A blob is split into blocks of one size, chosen when it
  is written (64 KiB by default), with a shorter last block, so a reader seeking within a blob can
  find the block holding a byte offset from the blob's first block alone.

## Layer 3: core contents

Builds on layer 2. A reader that stops here can list a feed's items in order and fetch its blobs,
without understanding any item.

### The `keys` entry

Block 0 of the `keys` core is the JSON object:

```json
{ "keys": { "feed": "<base64url>", "blob_keys": "<base64url>", "blobs": "<base64url>" } }
```

Each value is the base64url public key of that core. The writer appends this block once, when the
`keys` core is empty. Readers read block 0 only. Blocks after 0 are reserved.

### The `feed` Hyperbee

Its keys are split into three namespaces, each key being `namespace || 0x00 || subkey`, which is how
Hyperbee's `sub()` works in both implementations:

| Namespace | Subkey | Value |
|---|---|---|
| `key` | an item key: 16 bytes | the item, as JSON (layer 4) |
| `order` | a position: 8 bytes, a big-endian unsigned 64-bit integer | the item key at that position: 16 bytes |
| `metadata` | the bytes `feed` | the feed's metadata, as JSON (layer 4) |

**Item keys** are random version 4 UUIDs, as their 16 raw bytes. A key is chosen when the item is
created and never changes. Two items with the same key are the same item.

**Order.** Iterating the `order` namespace in ascending byte order gives the feed's items from
oldest to newest. That is the feed's order. Reversed, it is newest first.

**Positions** are unsigned 64-bit integers, stored as exactly 8 big-endian bytes, so byte order is
numeric order. A reader may fail on an `order` key of any other length. Readers need not interpret
positions beyond ordering by them. Writers put a feed's first item at 2^63, the middle of the range;
append each new item 2^32 after the greatest position, and prepend an item older than any held
2^32 before the least. The gaps leave room to insert an item between two others, at a position
between theirs, without moving either. Feeds written before this rule have their first item at 0
and can take no prepends.

**Consistency.** Every `order` value must name an item present in the `key` namespace, and a
reader may fail on one that does not. An item in `key` with no `order` entry is not part of the
feed: writers write the item first and its `order` entry second, so a crash between the two leaves
an unlisted item rather than a dangling entry. An item key appears at most once in `order`.

**Metadata** is optional. A feed without it has no `metadata/feed` entry.

### The `blob_keys` Hyperbee

No namespaces. A key is a **blob key**: the lowercase hex SHA-256 of the blob's bytes, as its 64
ASCII characters. Its value says where the blob is in the `blobs` core and what it is, as JSON:

```json
{
  "id": { "byteOffset": 0, "blockOffset": 0, "blockLength": 3, "byteLength": 131072 },
  "metadata": { "kind": { "name": "hyperrss/file", "version": 1 }, "data": { "content_type": "audio/mpeg" } }
}
```

- `id`: the blob id. `blockOffset` and `blockLength` say which blocks of `blobs` hold the blob,
  `byteLength` is its size, and `byteOffset` is the number of `blobs` bytes before it.
- `metadata`: optional. A metadata object (layer 4) describing the blob, whose kind is a blob kind.
  It describes the bytes alone, such as their type, never how a feed uses them (below).

The blob id is the one place the schema's field names are not snake_case: it is stored exactly as
the hyperblobs crate serializes its `PutBlob`, which uses JS Hyperblobs' camelCase field names.

**A key is never rebound.** Writers only add a key that is not there yet, so the same bytes are
stored once, and whatever metadata they were first stored with is the one they keep. Readers can
therefore cache an entry for good once they have read it, and can check a blob's bytes against its
key. It is also why a blob's metadata holds only what is true of its bytes: two items using the same
file share one entry, so anything about a particular use of it (a caption, alt text, "this is the
episode's artwork") belongs in the item that refers to it.

## Layer 4: feed model

Builds on layer 3. A reader that stops here can show any feed's items and their titles, and knows
which kind each one is, without understanding any kind.

### Items

An item, the value in the `key` namespace:

```json
{
  "key": "9b2d8f0e-5c1a-4e7b-a2f3-0c9d8e7f6a5b",
  "metadata": { "kind": { "name": "hyperrss/rss-item", "version": 1 }, "data": { "title": "..." } },
  "data": { "...": "..." }
}
```

- `key`: the item key, as a lowercase hyphenated UUID string. Must equal the 16-byte key it is
  stored under.
- `metadata`: a metadata object (below), describing the item.
- `data`: any JSON value, the item's content. Its shape is decided by `metadata.kind`.

### Metadata

A metadata object, used for items, the feed (the `metadata/feed` value) and blobs (the `metadata`
in a `blob_keys` value):

```json
{ "kind": { "name": "hyperrss/rss-feed", "version": 1 }, "data": { "title": "..." } }
```

- `kind.name`: a string naming the kind. Prefix it with something that identifies whoever defines
  it (`hyperrss/...` for the kinds in layer 5), since two publishers could otherwise choose the same
  name.
- `kind.version`: an unsigned 32-bit integer. It may become a semantic version later, which would
  itself be a change to this schema.
- `data`: any JSON value, in the shape the kind defines.

### Kinds

A kind has one of three roles, and every kind is defined for exactly one of them:

- A **feed kind** is the kind in the feed's metadata (`metadata/feed`). It decides the shape of
  that metadata's `data`, and names the item kinds its feeds hold.
- An **item kind** is the kind in an item's `metadata`. It decides the shape of the item's
  `metadata.data` and `data`.
- A **blob kind** is the kind in a blob's `metadata`. It decides the shape of that `metadata.data`.

A kind is never used in another role than its own. A feed kind may name several item and blob kinds,
and several feed kinds may name the same item or blob kind. Writers store only blobs of the blob
kinds the feed's kind names; readers cope with others as they do with items.

**Which items a feed holds.** Writers append only items of the item kinds the feed's kind names.
Readers must still cope with other items, for example from a feed written by a newer version of its
feed kind: what a client does with an item kind it does not know, or one the feed's kind does not
name, is up to the client. A feed with no metadata has no feed kind, and its items may be of any
item kind.

**Mixed versions.** An item keeps the version of its kind it was written with, so once an item
kind's version goes up, a feed holds items of both versions. A feed kind therefore names item kinds
by name, not version, and readers handle each item by its own version.

Nothing in layers 1 to 4 depends on what kind something is.

**Versioning a kind.** A kind's version goes up for breaking changes to its data. Adding an
optional field is not breaking, since readers ignore fields they do not know. Removing a field,
renaming one, making one required, or changing a field's meaning or type is breaking. For a feed
kind, naming an additional item kind is not breaking either, but no longer naming one is, since
existing feeds still hold those items.

**Large or binary content** does not go in `data`. It goes in the blob store, and `data` refers to
it by its key in `blob_keys`.

### Conventions across kinds

A kind may define its data however it likes. Following these lets a client do something useful
with kinds it does not know:

- `metadata.data.title`: a string, the human readable title of the feed or item.
- `metadata.data.content_type`: a string, a blob's MIME type. A client serving a blob over HTTP
  uses it as the `Content-Type`, whatever the blob's kind.
- Field names in a kind's data are snake_case, as in the rest of this schema.

- A **blob reference** is the string `hyperrss-blob:` followed by a blob key (layer 3), such as
  `hyperrss-blob:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`. Kinds refer to
  blobs this way, both in fields and in place of URLs inside HTML, so a client can find every blob
  an item uses without knowing its kind, and can tell a blob from a URL. A client that shows the
  item over HTTP replaces each reference with a URL it serves the blob at.

New shared conventions are added here.

## Layer 5: kinds

Builds on layer 4. Each kind below is defined by whoever is named in its `kind.name` prefix, and is
versioned on its own. This section lists the kinds defined so far, feed kinds first; defining a new
one does not require changing anything above. A feed kind's entry says which item and blob kinds it
holds, and an item or blob kind's entry says which feed kinds use it.

### Feed kinds

#### `hyperrss/rss-feed`, version 1

A feed mirrored from an RSS or Atom feed by `hyperrss-import`.

**Item kinds:** `hyperrss/rss-item`. **Blob kinds:** `hyperrss/file`.

`metadata.data`:

| Field | Type | Meaning |
|---|---|---|
| `title` | string, optional | the source feed's title (the `title` convention) |
| `description` | string, optional | its description or subtitle |
| `link` | string, optional | its website |
| `image` | blob reference, optional | its image (podcast artwork): its channel `<itunes:image>`, otherwise its RSS `<image>` or Atom logo |

### Item kinds

#### `hyperrss/rss-item`, version 1

An entry imported from an RSS or Atom feed by `hyperrss-import`.

**Used by feed kinds:** `hyperrss/rss-feed`.

`metadata.data`:

| Field | Type | Meaning |
|---|---|---|
| `title` | string, optional | the entry's title (the `title` convention) |
| `published` | string, optional | when it was published, RFC 3339 |

`data`:

| Field | Type | Meaning |
|---|---|---|
| `source_id` | string | identifies the source entry (below) |
| `link` | string, optional | the entry's web page |
| `summary` | string, optional | its summary or description, usually HTML, with embedded media as blob references (below) |
| `content` | string, optional | its full content, usually HTML, likewise |
| `enclosures` | array of blob references | its enclosures, in the order the source lists them |
| `image` | blob reference, optional | its own image: a podcast episode's `<itunes:image>` or `<media:thumbnail>`, otherwise its first image in `<media:content>` |
| `duration_seconds` | integer, optional | how long its media plays, in whole seconds (`<itunes:duration>`) |

**Embedded media.** In `summary` and `content`, each URL of embedded media is replaced by a blob
reference to the stored file. Media URLs are the values of `<img src srcset>`, `<source src srcset>`,
`<video src poster>`, `<audio src>` and `<track src>`, each `srcset` candidate on its own. Links
(`<a href>`), embedded pages (`<iframe>`, `<embed>`, `<object>`) and CSS are left alone. So is a
media URL whose file could not be downloaded, or that is not `http` or `https`. A client must only
treat a blob reference as one in those same attributes: anywhere else it is text.

**No source URLs.** Neither the URL the feed was imported from nor the URLs its files were
downloaded from are stored. They can be private (a paid podcast's feed and file URLs often carry a
subscriber's token), and a feed is replicated to everyone. `link` and `source_id` are kept: an
entry's web page and id are what any reader of the source feed sees. For an entry without an id,
`source_id` hashes URLs, as below, but a hash does not reveal them.

`source_id` is the entry's RSS `guid` or Atom `id`. For an entry without one, it is the lowercase
hex SHA-256 of length-prefixed parts: of the entry's link and title, failing that of the feed URL
and the entry's title, failing that of its summary, content, published date and enclosure URLs.
Importers use it to tell which entries are already in the feed. Other readers can ignore it.

### Blob kinds

#### `hyperrss/file`, version 1

A file: any blob whose only description is its type. `hyperrss-import` stores every file this way:
enclosures, images, and media embedded in item HTML.

**Used by feed kinds:** `hyperrss/rss-feed`.

`metadata.data`:

| Field | Type | Meaning |
|---|---|---|
| `content_type` | string, optional | the file's MIME type (the `content_type` convention): for an enclosure, the type its source feed declared, otherwise the one its server sent |

## Differences from JS hyper-rss

Layers 1 and 2 match JS hyper-rss. Layer 3 does not. Its `blob_keys` values were JS's blob ids
until 2026-12-01, and now hold the blob id inside an object with the blob's metadata; JS keyed blobs
by `<sha256>.<extension>`, where the key is now the bare hash. The `keys` entry has JS's structure but a snake_case field name
(`blob_keys`, where JS writes `blobKeys`), chosen on 2026-11-27 to follow the schema's convention.
And the `feed` Hyperbee differs entirely: JS stored `rss-parser`'s item objects keyed by `guid`, with
zero-padded decimal order keys and one metadata entry per RSS field. That compatibility was dropped
on purpose on 2026-11-07, in favour of layers 4 and 5, which are not tied to RSS.

## Changes

Each entry names the layers it touches.

- 2026-12-03 (layers 3 to 5): a `blob_keys` value's `content_type` is replaced by an optional
  `metadata`, a layer 4 metadata object, so blobs are described by kind the way feeds and items
  are. Layer 4: a third kind role, blob kinds, and the `content_type` convention. Layer 5: the blob
  kind `hyperrss/file`, holding `content_type`, named by `hyperrss/rss-feed`. Kinds stay at version
  1; feeds written before this must be imported again.

- 2026-12-01 (layers 3 to 5): files are referred to by content. Layer 3: a blob key is the hex
  SHA-256 of the blob, never rebound, and its value is `{ id, content_type }` rather than the bare
  blob id. Layer 4: the blob reference convention, `hyperrss-blob:<blob key>`. Layer 5:
  `hyperrss/rss-feed` loses `source_url`, file objects are replaced by blob references (their
  `content_type` and `byte_length` move to layer 3, and `original_url` is dropped), and media in an
  item's HTML is stored and referred to by blob reference. Both kinds stay at version 1, since
  nothing is released, but feeds written before this cannot be read and must be imported again.

- 2026-11-30 (layer 5): `hyperrss/rss-feed` gains an optional `image`, and `hyperrss/rss-item`
  an optional `image` and `duration_seconds`. Both kinds stay at version 1: the fields are
  optional, and readers ignore fields they do not know. Enclosure objects are now called file
  objects, with the same fields.

- 2026-11-27 (layers 3 to 5): JSON field names are snake_case, except blob ids, which stay as
  hyperblobs serializes them (camelCase). Layer 3: the `keys` entry's `blobKeys` becomes
  `blob_keys`, so stores written before this cannot be read. The `blobKeys` core is called
  `blob_keys` throughout.
- 2026-11-26 (all layers, documentation only): written down, organised by layer. Layer 4: kinds
  have two roles, feed kinds and item kinds, and a feed kind names the item kinds its feeds hold.
  Layer 5: adds the `hyperrss/rss-feed` feed kind and the `hyperrss/rss-item` item kind.
- 2026-11-07 (layers 3 and 4): the current `feed` Hyperbee and feed model, replacing the
  JS-derived `feed` core. This is schema version 1.
