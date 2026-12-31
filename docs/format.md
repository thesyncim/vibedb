# Format 0 on disk

[Documentation](README.md) · [Compatibility](status.md) · [Recovery](durability.md)

This page specifies the Format 0 on-disk layout of the SQL catalog, the
table primary files, the redo journals, the cross-table decision log,
and the private rows that replicated state machines persist. Three files
cooperate to recover each table: the primary root identifies the pages
that form a checkpoint, the redo journal records the changes made since
that checkpoint, and the decision log resolves cross-table prepares, so
a transaction survives a crash that occurs before its rows reach the
primary file.

The reference is written for tooling authors, recovery debugging, and
codec review; [durability and crash recovery](durability.md) describes
the same machinery from the application's point of view. Leaf encodings,
index formats, and log framing have their own chapters in the
[internal format manual](formats/README.md), and each section below links
to the chapter that owns the detail.

| Section | Contents |
| --- | --- |
| [Recovery unit](#recovery-unit) | Files that must remain together for recovery and backup |
| [Find the root](#find-the-root) and [Python reader](#inspect-the-tutorial-database) | Root slots and header inspection |
| [Free-space records](#free-space-records) | Allocator state carried by the root and by free-log pages |
| [Decode a referenced page](#decode-a-referenced-page) and [Follow a key](#follow-a-key) | Page envelopes, overflow chains, and leaf layouts |
| [Online compaction manifest](#online-compaction-manifest) | Migration slots, phases, and retirement |
| [Recovery journal](#recovery-journal) | Redo records, proofs, checkpoints, and split archives |
| [Resolve a cross-table decision](#resolve-a-cross-table-decision) | Conditional prepares and decision log records |
| [Raft WAL and replicated hidden state](#raft-wal-and-replicated-hidden-state) | Node store, session pins, route gates, and request ledger |

**The format is not stable.** This specification describes the current
development build, and incompatible changes can retain version number
**0**. Always match codecs to the writer's revision and validate
against the [golden images](../pkg/storeio/testdata/format0/README.md)
before interpreting a file. The [corpus snapshot](https://github.com/thesyncim/vibedb-corpus/blob/main/persist.go)
uses a separate format.

Every decoder fails closed. A record whose checksum verifies but whose
version, flags, reserved bytes, or bounds are not recognized is
corruption rather than an older or newer dialect, and it stops the open
instead of being skipped. The only bytes recovery discards are those
that fail their checksum at a position where an interrupted write can
leave them: one of two alternating slots, or the tail of a journal.
Reserved ranges are verified by the
[`zerospan`](../pkg/storeio/zerospan/span.go) scanner, which tests
64-byte blocks with SIMD instructions when the build enables them and
32-byte blocks otherwise; both paths return the same answer for every
input ([tests](../pkg/storeio/zerospan/span_test.go)).

## Recovery unit

For `vibedb.Open("app.vdb")`, the [SQL catalog](../sql/driver/catalog.go)
lives at `app.vdb` and maps logical table names to storage identities
under `app.vdb.tables/`. Because schema replacement swaps files, a
table name alone cannot identify its current primary file.

**To copy a live database, follow the [backup guide](operations/embedded-backup.md).**
For offline inspection, stop the writer and copy the dedicated parent
directory—including the lock file and any job journal—because opening
the only copy can mutate it through replay and cleanup.

| File | Recovery role |
| --- | --- |
| `app.vdb` | SQL catalog and, when present, the job state committed alongside the schema |
| `app.vdb.jobs` | Active jobs and recent history; may hold a newer revision than the catalog |
| `app.vdb.sequences` | Sequence positions reserved since the catalog was written, in a checksummed envelope |
| `app.vdb.lock` | Writer coordination; leave the path intact while the database is open |
| `*.vjc` | Checkpoint pages and two generations of root slots |
| Matching `*.vjc.rjournal` | Redo since the checkpoint, including conditional writes; keep every required journal paired with its primary |
| `txn.vtm` | Decisions for cross-table transactions; keep alongside all participating files |
| `app.vdb.txstage` | Present only while a [large commit](transactions.md#large-transactions) is being copied into its tables; open finishes applying it and removes it. Once it exists, a copy that omits it is torn, so include it with the tables. Its layout is described under [staged commits](#staged-commits). |
| `app.vdb.txspill-*` | Private scratch for one open transaction's [pending rows](transactions.md#large-transactions); not needed for recovery and excluded from backups. Removed when the transaction ends or, after a crash, on the next open. |
| `.tin` | Optional full-text cache for a durable generation. CRC32C protects `vdbT` metadata and footer-indexed `tinF` streams; a missing, corrupt, truncated, or mismatched file falls back to a table scan. |
| `extensions.json`, `hnsw_indexes.json`, `hnsw_*.vhnsw`, `hnsw_*.vhnsw.map` | Enabled SQL extensions and [HNSW vector indexes](api/vectors.md) stored in the table directory. Keep them with the tables (layout not covered on this page). |
| `.tin.compact-*` | Private scratch for compacted `tinF` streams; exclude from backups. The engine unlinks these files after writing (or on last reader release if the platform requires it), and open/drop also remove leftovers. |

Replicated nodes additionally require their identity, keys, descriptor
catalog, log segments, manifests, and checkpoints, so preserve the
entire node directory. A
[WAL-backed checkpoint group](../store/durable/checkpoint_group.go)
can omit member redo journals and recover from the Raft log instead.

### SQL catalog and job journal

The [catalog envelope](../sql/driver/catalog_envelope.go) and the
[sequence state file](../sql/driver/sequence_state.go) share one framing:

| Offset | Size | Field |
| ---: | ---: | --- |
| 0 | 8 | Magic, which also selects the body grammar |
| 8 | 32 | SHA-256 over the domain string, the magic, and the body, in that order |
| 40 | variable | Body; an empty body is rejected |

Each escape sequence below denotes one byte. Both catalog forms are
current: the writer emits the second whenever a job frame accompanies the
schema and the first otherwise.

| File | Magic | Domain | Body |
| --- | --- | --- | --- |
| `app.vdb` | `VDBCAT\x00\x01` | `vibedb/sql/catalog/1\x00` | Canonical JSON catalog |
| `app.vdb` | `VDBCAT\x00\x02` | `vibedb/sql/catalog/2\x00` | Little-endian u64 revision, one redo put padded to 512-byte sectors, then the JSON catalog |
| `app.vdb.sequences` | `VDBSEQ\x00\x01` | `vibedb/sql/sequences/1\x00` | JSON object that maps each sequence name to its persisted value, called flag, and generation |

Catalog files are capped at 16 MiB and sequence files at 4 MiB. A
truncated envelope, an unknown magic, or a digest mismatch returns
`ErrCatalogCorrupt` or `ErrSequenceStateCorrupt`.

The embedded put uses key `sql/jobs`, and its sequence, generation,
and job directory revision must all match the leading revision so the
schema and job outcome share one checksum and one atomic rename.

Promotion of a standalone database to a cluster retires the source
catalog by prefixing the intact envelope with the ASCII string
`VIBEDB-PROMOTED-1 `, a 64-character job ID, and a newline. Open verifies
the envelope that follows and then fails with `ErrDirectWriteFenced`, so
a promoted source cannot accept direct writes. A nested prefix is
corruption.

The separate [job journal](../pkg/dbjob/file.go) alternates slots
at byte offsets 0 and 266,240. Each slot begins with the SHA-256 of
the directory bytes, followed by a little-endian u32 length and up to
256 KiB of directory data. The [directory codec](../pkg/dbjob/codec.go)
writes version byte 3, a u64 revision, u16 active count, and u16
history count. Active records precede history; each starts with four
u64s (ID, progress, pulse, attempt) followed by eight length-prefixed
strings (u32 byte length) in the order kind, table, operation, state,
owner, coordinator, checkpoint, and plan. The decoder still accepts
version 1, which has no pulse, and version 2, which has neither attempt
nor plan; the next write replaces either one with version 3.

On open, `readCatalogWithJobs` validates the catalog envelope and
passes its job frame to `RestoreCatalog`. The journal selects the
highest valid slot revision, while a newer catalog frame takes
precedence in memory: for instance, after a schema commit at revision
12, an older journal at revision 11 cannot undo that commit, whereas a
later journal at revision 13 preserves its newer progress. Both files
are therefore required in a closed copy (see the
[commit recovery tests](../sql/driver/job_commit_test.go)).

### Staged commits

A transaction too large for one publication commits through
`app.vdb.txstage`. Both formats begin with the eight bytes `VDBTXSTG` and
a little-endian u32 format number. In both, one durable step decides the
transaction. A crash before that step leaves no trace of the
transaction, and a crash after it obliges the next open to finish
applying the rows before the database serves a statement.

Format 0, written by the [record-stream codec](../sql/driver/staged_commit.go),
follows a 16-byte header (magic, format, and a reserved u32) with
self-checking records:

| Record field | Width | Contents |
| --- | ---: | --- |
| Length | 4 | Length of the kind and body together, from 1 byte to 1 GiB |
| Kind | 1 | 1 table, 2 put, 3 delete, 4 barrier, 5 commit |
| Body | variable | Kind-specific body; a commit holds a u64 record count and the u32 CRC32C of all preceding bytes |
| Checksum | 4 | CRC32C over length, kind, and body |

The durable commit record is the decision. A stream that ends in a torn
or checksum-invalid record before it is uncommitted, and because the
commit record covers every earlier byte, it cannot vouch for a page that
never reached the disk. Committed contents that do not decode are
corruption and fail the open.

Format 1, written by the [spill-stage codec](../sql/driver/tx_stage.go),
turns the transaction's existing spill file into the stage, so its rows
are not copied a second time:

| File range | Contents |
| --- | --- |
| 0–48 | Commit record: magic, u32 format 1, u32 reserved, u64 footer offset, u64 footer length, u32 footer CRC32C, u32 reserved, u32 CRC32C over bytes 0–40, u32 reserved |
| 4,096–4,136 | Fence slot A: u64 sequence, table, pass, and ordinal, then u32 CRC32C over the first 32 bytes and u32 reserved |
| 8,192–8,232 | Fence slot B, same layout |
| 65,536 onward | Row data logs, entry arrays, optional order regions, and the footer |

The footer is a sequence of unsigned varints that names each table, its
storage identity, its flags, and the offset and length of its regions.
Flag 1 marks a table with a unique index, whose deletes apply before its
puts. Flag 2 selects sorted ingest, and flag 4 adds an order region,
whose offset follows the flags, that holds the apply order as one
little-endian u64 entry ordinal per row.

The rename to `app.vdb.txstage` is the decision; a crash before it leaves
a private spill file, which open removes. The writer syncs the rows,
entries, and footer before it writes the commit record, syncs the commit
record before the rename, and syncs the directory after it. Checksums on the footer and on each entry detect
later damage. During apply, a fence slot records the first operation not
yet known to be durable in its table. Slots alternate, so a torn fence
leaves the previous one readable, and a region is released only after a
durable fence covers it. The file can therefore shrink while the copy
runs. Entries hold final row images, which makes replay from a fence
idempotent ([crash tests](../sql/driver/tx_stage_test.go)).

## Page envelope and table graph

All byte offsets below are decimal unless prefixed with `0x`, ranges
are half-open (`[start, end)`), and store integers are little-endian.
A checksum pair consists of a 32-bit CRC32C followed by its bitwise
complement, detecting accidental corruption rather than deliberate
modification.

### Find the root

The first 16 KiB of a primary file are reserved; at the fixed 4 KiB
base page size, the [layout](../pkg/storeio/free_log.go)
allocates four slots:

| File offset | Length | Contents |
| ---: | ---: | --- |
| 0 | 4,096 | Root A |
| 4,096 | 4,096 | Root B |
| 8,192 | 4,096 | Materialization undo capsule A |
| 12,288 | 4,096 | Materialization undo capsule B |
| 16,384 | variable | Allocator-managed extents |

Each [root](../pkg/storeio/inline_superblock.go) begins with
`SJINL000`. Recovery validates both slots, orders the valid ones by
generation, and takes the newest whose references also resolve; the slot
index alone does not indicate recency. A torn or invalid newest root
falls back to the preceding generation, and a file with no valid root
does not open.

| Slot bytes | Meaning |
| --- | --- |
| 0–8 | Magic `SJINL000` |
| 8–16 | u32 format 0, u32 slot size 4,096 |
| 16–24 | Four reserved bytes, u32 base page size |
| 24–40 | u64 generation (nonzero) and its u64 complement |
| 40–48 | u64 logical file end, a multiple of the page size |
| 48–72 | Reserved zeros |
| 72–88 | Store ID, 16 bytes, nonzero |
| 88–96 | Reserved zeros |
| 96–608 | [State root](#state-root) |
| 608–4088 | [Inline free-space changes](#free-space-records) and zero fill |
| 4088–4096 | Checksum pair over bytes 0–4088 |

The checksum is verified before any embedded offset is trusted, and a
mismatch, a nonzero reserved byte, or an out-of-range reference returns
`ErrSuperblockCorrupt` for that slot.

```mermaid
sequenceDiagram
    participant W as Checkpoint writer
    participant F as Primary file
    W->>F: Write changed pages to unreferenced extents
    W->>F: Data barrier
    W->>F: Write the alternate root slot
    W->>F: Sync
    Note over W,F: The new generation is durable here
    W->>W: Release extents only the older root references
```

If the root write or the final sync fails, the outcome is unknown until
the file is reopened, so reopen before deciding whether to retry. The
[undo capsules](formats/wal-and-durability.md#26-page-materialization-undo-capsule-sjmtrl00-retired)
protect bounded in-place patches independently of logical redo.

### State root

The 512-byte [state root](../pkg/storeio/state_root.go) embedded in
each slot holds everything a checkpoint publishes. Offsets are relative
to slot byte 96:

| Offset | Type | Field |
| ---: | --- | --- |
| 0 | u32 | Version 0 |
| 4 | u32 | Option bits, described below |
| 8 | u64 | Row count |
| 16 | u64 | Next logical page ID |
| 24 | u32 | Exact-index count |
| 28 | u32 | Maximum index path depth |
| 32 | u64 | Index catalog hash |
| 40 | u32 | Damage granule for in-place materialization |
| 44 | u32 | Maximum page size |
| 48 | 32 bytes | Store catalog head reference |
| 80 | 16 bytes | Store catalog digest |
| 96 | u32 | Store catalog length |
| 100 | u32 | Maximum key length |
| 104 | u32 | Inline value limit |
| 108 | u32 | Maximum document length |
| 112 | 32 bytes | Primary root reference |
| 144 | 16 bytes | Redo journal ID |
| 160 | 32 bytes | Exact-index root reference |
| 192 | u64 | Physical capacity limit; zero means the file grows on demand |
| 200 | u64 | Migration manifest offset; zero outside compaction |
| 208 | u64 | Generation that installed a migration |
| 216 | u64 | Staging region offset for an online index build |
| 224 | u64 | Staging region length |
| 232–512 | — | Reserved zeros |

| Option bit | Value | Meaning |
| ---: | ---: | --- |
| 0 | 1 | The catalog hash also binds an application-supplied schema, and reopening with a different one fails. |
| 1 | 2 | The catalog also binds the paths of min/max skip indexes. |
| 2 | 4 | The file may contain in-place page replacements protected by undo capsules. |
| 3 | 8 | Values are opaque bytes, with no document or index semantics. |
| 4 | 16 | The catalog also binds full-text index definitions. |
| 5 | 32 | The root is a non-final commit of a checkpoint that spans several. Rows in the journal may be missing from the leaves, so open replays the whole journal. |

An unknown bit fails closed with `ErrStateRootCorrupt`. Bits 4 and 5 are
the only ones that a later generation may set or clear; the others are
fixed when the table is created.

### Free-space records

The [allocator](../pkg/storeio/free_log.go) persists changes as
deltas so an ordinary commit never rewrites the full free list. The root
slot carries the newest changes inline:

| Slot bytes | Field |
| --- | --- |
| 608–612 | u32 version 0 |
| 612–614 | u16 record count, at most 106 |
| 614–616 | Reserved zeros |
| 616–648 | Reference to the previous delta page (kind 4), or zeros |
| 648–680 | Reference to the free-space segment index (kind 5), or zeros |
| 680 onward | Delta records in ascending offset order, then zeros to byte 4088 |

A delta record is 32 bytes: u8 operation (1 set, 2 delete), seven zero
bytes, and three u64s for extent offset, length, and retired generation.
An extent becomes reusable only after neither recovery root nor any open
reader can reach its retired generation. Changes that do not fit inline
go to delta pages chained through the previous-page reference. Once that
chain is long enough, the writer folds it: it rewrites the image pages
whose extents changed and the segment index that names them.

| Page kind | Payload header | Record |
| --- | ---: | --- |
| 3, free-space image | 64 bytes | 24 bytes: u64 offset, length, and retired generation, sorted and non-overlapping |
| 4, free-space delta | 96 bytes, with the previous-page reference at 16 and the index reference at 48 | The 32-byte delta record above |
| 5, free-space segment index | 64 bytes, with the previous-page reference at 16 | 56 bytes: image page reference, u64 first offset, u64 largest free extent, u32 extent count, and four reserved bytes |

All three headers begin with a u32 version, two zero bytes, and a u16
record count. Malformed records return `ErrFreeLogCorrupt`.

### Inspect the tutorial database

After completing the [embedded file catalog guide](getting-started.md),
close the program and inspect a copy of its directory. This read-only
Python 3 script reads 48 bytes from each root slot of every primary
file and prints the slot offset, generation, complement check, and
logical end of file:

```python
from pathlib import Path
from struct import unpack

for table in Path("rail.vdb.tables").glob("*.vjc"):
    with table.open("rb") as f:
        for slot in (0, 4096):
            f.seek(slot)
            header = f.read(48)
            if len(header) != 48 or header[:8] != b"SJINL000":
                print(table.name, slot, "no complete root header")
                continue
            generation, inverse, end = unpack("<QQQ", header[24:])
            print(slot, generation, generation ^ inverse == (1 << 64) - 1, end)
```

One run of the guide produced the following output (generations and
file size may differ):

```text
0 3 True 32768
4096 4 True 32768
```

Here the root at offset 4,096 holds generation 4, both generation
fields match their complements, and both slots agree on the logical
end of file. **This script performs only a header check**, skipping
checksums, page references, and journals; use the
[verification guide](operations/verification.md) to validate a
recovery copy, and never discard the older slot based on this output.

### Decode a referenced page

A 32-byte `PageRef` contains offset, logical ID, and generation (three
u64s), extent length (u32), kind (u8), and three zero bytes. Always
check the range against the root's file end before reading. Extents
span one or more 4 KiB units, with a default maximum of 64 KiB and a
codec ceiling of 64 MiB. Overflow, primary-leaf, exact-pack, and
exact-inventory extents may be any multiple of 4 KiB, while every other
kind uses a power-of-two length.

| Page bytes | Field |
| --- | --- |
| 0–8 | ASCII `SJPAGE00` |
| 8–12 | u16 version 0, u16 header size 64 |
| 12–16 | u8 kind, three zero bytes |
| 16–24 | u32 physical size N, u32 payload size P |
| 24–40 | u64 generation, u64 logical ID |
| 40–56 | Store ID, 16 bytes |
| 56–64 | Reserved zeros |
| 64 to 64 + P, end excluded | Payload selected by kind |
| 64 + P to N − 8, end excluded | Zero padding |
| Last eight bytes | Checksum pair over the entire preceding page, including padding |

For example, [posting_page.hex](../pkg/storeio/testdata/format0/posting_page.hex)
has kind 2, N = 4,096, P = 99, generation 7, and logical ID 4; bytes
64–163 contain the postings and the checksum starts at offset 4088, so
a decoder hashing only the first 163 bytes will reject this valid page.

The writer zeroes the padding and the checksum covers it, so opening a
page does not scan it again. A bad header, checksum, or reserved byte
returns `ErrPageCorrupt`.

Verify identity, generation, length, and kind against both the
incoming reference and the store, and dispatch strictly by
[page kind](../pkg/storeio/page.go) regardless of payload shape.

| Kind | Purpose |
| --- | --- |
| 1–2 | Overflow value and index postings |
| 3–5 | Free-space image, changes, and segment index |
| 6 | Store catalog segment |
| 7–11 | Primary catalog, locator, route, anchor, and leaf |
| 12–16 | Exact-index root, leaf, catalog, pack, and inventory |
| 17–20 | Migration sort run, staging chain, padding, and retirement list |

### Follow a key

The primary catalog routes keys in lexical order, and the tablet's
routing and locator pages identify the leaf. Inline values terminate
the lookup; larger values continue through
[overflow pages](../pkg/storeio/overflow_page.go), where each
piece begins with a 60-byte payload header:

| Payload bytes | Meaning |
| --- | --- |
| 0–8 | u32 version, u32 flags |
| 8–40 | Next page reference |
| 40–56 | u64 total value length, u64 piece offset |
| 56–60 | u32 uncompressed piece length |
| 60 onward | Raw bytes or an LZ4 block when flag bit 0 is set |

The writer compresses each piece independently. It keeps the LZ4 block
only when the piece is at least 32 bytes long and shrinks to at most
seven eighths of its original size. Before allocating, a reader must
confirm that a compressed piece is shorter than its uncompressed length
and that the uncompressed length does not exceed 255 times the stored
length plus 24, the most LZ4 can expand. Piece offsets index
decoded bytes, and one value spans at most 64 MiB. A violation, an
unknown flag, or a nonzero reserved byte returns
`ErrOverflowPageCorrupt`.

A compact class-6 `VCS1` leaf holds up to 4,096 rows within 64 KiB,
and arithmetic scalar sequences can encode runs of 64 or more values.
Exact or full-text indexes require 256-slot leaves, a geometry that
also applies to non-opaque checkpoint group members with
`OverlaySlotGeometry`.

### Read a compact leaf

A [compact stripe](../pkg/storeio/compact_primary_stripe.go)
factors repeated row structure out into a template (identified by a
shape) and stores a separate stream of values for each variable
position, so rows sharing a shape with two variable fields use two
streams regardless of row count.

When every row holds the same short value (up to six bytes), the
encoder emits a single-entry dictionary with no row IDs—for example,
512 copies of `null` occupy 18 bytes in the stream (including the
12-byte header and a two-byte dictionary offset). Longer values still
compete against numeric and other encodings.

| Payload bytes | Field |
| --- | --- |
| 0–8 | `VCS1`, u32 row count |
| 8–12 | u16 shape count, u8 shape code width in bits, u8 [flags](formats/storage-leaves.md) |
| 12–32 | Five u32 byte lengths for keys, shape codes, rank data, shape data, and slot map, in that order |
| 32–40 | u16 summary count, two reserved bytes, u32 summary length |

| Flag bit | Meaning |
| ---: | --- |
| 0 | An overflow bitmap and its page references are present. |
| 1 | A version-stamp section ends the payload. |
| 2 | At least one shape uses the union layout. |
| 3 | Streams may use the structural encoding. |
| 4 | Streams may refer to the table dictionary, which the caller must supply; opening the leaf without it fails. |
| 5 | Streams may use a cross-column encoding, in which one column is derived from an earlier one. |

A stream whose encoding requires a clear flag, or an unknown flag bit, is
corruption.

Because the header lengths appear in a different order than the body
sections, walk the payload starting at byte 40 in this sequence:

1. Read one u32 end offset per shape, relative to the shape data.
2. Read the key stream and optional slot map.
3. If flag bit 0 is set, read one bitmap bit per row (low bit first,
   rounded up to whole bytes); each set bit corresponds to a 32-byte
   overflow reference in row order.
4. Read the packed shape codes, followed by the rank data. Each rank
   entry records the count of earlier rows belonging to one shape at a
   restart boundary, locating a row's position within its shape.
5. Read the shape data, then the summaries. Each shape begins with a
   16-byte header containing u32 row count, u16 variable position
   count, two reserved bytes, u32 template length, and u32 combined
   stream length; the template precedes its streams.
6. If flag bit 1 is set, every row carries a version stamp, and a
   stamp section terminates the payload. It begins with a 16-byte
   header: i64 base wall time, i32 base logical counter, u8 wall
   width, u8 logical width, u8 mode, and u8 index width. Bits are
   packed low bit first, with each run rounded up to whole bytes.
   - Mode 0 (direct): one wall delta per row of wall width bits, then
     one logical delta per row of logical width bits; index width is
     zero.
   - Mode 1 (dictionary): a u16 entry count of at least 2, one wall
     delta and one logical delta per entry, then one entry index per
     row of index width bits (the bit length of the count minus one).
     Entries are the distinct stamps in ascending order.

   Each stamp equals the base plus its deltas. Writers evaluate both
   modes and keep the smaller (breaking ties toward direct). A leaf
   whose rows share one stamp stores only the header, while rows
   written hours apart by a few distinct entries take a few bits per
   row in dictionary mode instead of roughly 6 bytes per row in direct
   mode. Patching existing rows re-encodes only this section. No other
   leaf class stores stamps, and writers refuse to place stamped rows
   into other leaf classes.

Each variable position's stream selects its own encoding. The
[storage leaves chapter](formats/storage-leaves.md) specifies those
encodings and the rules for skipping rows that a predicate cannot match.

### Read a columnar leaf

A [columnar primary leaf](../pkg/storeio/columnar_primary_leaf.go)
stores sorted keys followed by a typed stripe in matching row order:

| Payload bytes | Field |
| --- | --- |
| 0–4 | `VCLF` |
| 4–8 | u16 flags, u16 column count |
| 8–20 | Three u32 values giving row count, key block bytes, and stripe bytes |
| 20–24 | u32 skip metadata length in bytes |

The [leaf flags](formats/storage-leaves.md#14-typed-columnar-primary-leaves-vclf)
identify wide leaves, external stripe and key references, and ordinal keys.
A clustered run stores an eight-byte big-endian base at byte 24. Add the
zero-based row index to recover a key. An inline or external `VCSD` stripe
uses the same directory.

An explicit inline key block starts with one little-endian u32 offset per
16 rows (rounded up). Each offset is relative to the start of the key
block and points to a full key encoded as an unsigned varint length
followed by that many bytes.

For each remaining key in a group, the high nibble of the first byte
gives the prefix length shared with the preceding key and the low
nibble gives the number of suffix bytes to read; a tag of `0xff`
indicates that both lengths follow as unsigned varints. Appending row
17 adds a second group offset (shifting the first offset from 4 to 8)
while leaving the encoded bytes of the first 16 keys unchanged.

Validate the page checksum, strict key order, offsets, and stripe
counts with `OpenColumnarPrimaryLeaf` before consuming the keys.

### Split a leaf

A single insert splits a full leaf at its median. For a batch, the
writer first publishes existing rows across enough ranges to admit the
batch, which can advance the generation even if the batch later fails;
existing rows are checkpointed first unless a table without an exact
index can fold that leaf's pending rows directly into the split.

Append-only batches fill each range before starting the next, whereas
mixed keys favor equal-weight cuts across old and new keys whenever
each range fits in a single span both before and after the batch. The
256-slot layout preserves maximal prefixes, and all cases use the same
leaf decoder.

## Online compaction manifest

Explicit `CompactOnline` writes a replacement at the end of the file.
Because the manifest alone cannot show whether a root installed that
replacement, restart recovery checks both the manifest and the
selected root.

[Online compaction](../store/durable/store_file_online_compact.go)
maintains two 4 KiB slots starting at `MigrationManifestOffset`. The
highest valid manifest sequence wins. Each step makes the current root
durable before updating the manifest, and syncs the manifest before
publishing a dependent root. The
[manifest codec](../pkg/storeio/generation_migration_manifest.go)
lays out each slot as follows:

| Slot bytes | Field |
| --- | --- |
| 0–8 | Magic `SGMIGR00` |
| 8–16 | u32 version 0, u8 phase, three zero bytes |
| 16–48 | Store ID and migration ID, 16 bytes each |
| 48–96 | Six u64s: source and target generation, captured and applied sequence, source and target file end |
| 96–128 | Reserved zeros |
| 128–320 | Six page references: source primary, exact-index, and catalog roots, then the target's in the same order |
| 320–332 | Three u32s: cursor key length, source catalog length, source index count |
| 332–336 | Reserved zeros |
| 336–344 | u64 manifest sequence |
| 344–368 | Three u64s: retirement ordinal, retirement-list entry count, and list start |
| 368–400 | Reference to the newest staging-chain page |
| 400–464 | Eight u64s: staging extents, allocated bytes, used bytes, pending offset, pending bytes, first pending logical ID, pending count, and chain sequence |
| 464–472 | u64 next logical page ID in the source |
| 472–512 | Reference to the newest retirement-list page and u64 list page count |
| 512–552 | Retirement cursor: page reference and u64 entry |
| 552–608 | Retirement intent: u64 generation, u64 ordinal, page reference, and u64 entry |
| 608–4088 | Cursor key, then zeros |
| 4088–4096 | Checksum pair over bytes 0–4088 |

```mermaid
stateDiagram-v2
    [*] --> Copying: 1, reserve the target region
    Copying --> Ready: 3, target complete and synced
    Copying --> Abandoned: 5, build failed or was interrupted
    Ready --> Published: 4, installation root is durable
    Ready --> Abandoned: 5, installation root did not survive
    Published --> [*]: old extents retired, manifest freed
    Abandoned --> [*]: staging extents retired, manifest freed
```

The codec also admits phase 2, `CatchingUp`, which no current writer
emits.

| Interruption | Recovery action on open |
| --- | --- |
| Reservation recorded, allocator root still at the original end | Mark the build abandoned (phase 5). |
| Allocator root reached the reserved end | Complete the backward chain link (kind 18) before allocating again; kind 19 identifies unused tails. |
| Manifest says Ready | Check `MigrationInstalledGeneration` (set by the installation root to its own generation). A surviving marker means Published; an absent marker means Abandoned. |
| Retirement intent survived | Check the selected root's generation and free set before advancing the cursor. |

Subsequent roots preserve the installation marker until they clear the
manifest locator, preventing a crash between installation and manifest
update from discarding live pages.

Before installation, the writer collects obsolete primary and overflow
pages, exact indexes, replaced catalog pages, sort runs, padding, and
staging links into kind-20 retirement-list pages holding up to
`floor((PageSize - 152) / 16)` sorted, merged offset/length pairs per
page. Each backward link carries a sequence number plus cumulative
entry and byte counts, while the manifest tracks the tail, counts,
start of the list's own extents, and a `(page, entry, ordinal)` cursor.

Retirement proceeds from the newest list page backward. Before freeing
a batch, the writer persists the target generation and cursor; once
the root is durable, it advances the cursor and clears the intent
under the same writer lock. Recovery resolves any outstanding intent
before journal replay:

- If the selected root is at or beyond the intended generation and
  every batch extent is free, the batch finished.
- If the selected root is older and none of those extents are free,
  discard the intent.
- Any other state halts recovery.

A small abandoned build can free its staging space and manifest in a
single root, while larger ones use their own retirement list. The
final root frees the list and manifest and clears both migration
fields.

## Recovery journal

The [redo journal](../pkg/storeio/recovery_journal.go) alternates
two 512-byte header sectors at offsets 0 and 512, with records starting
at byte 1024. Recycling writes the inactive header and syncs it, so a
torn header leaves the prior copy intact; a checksum-valid but
structurally invalid header must halt recovery.

| Header bytes | Meaning |
| --- | --- |
| 0–16 | `VJOURNAL`, u32 format 0, u32 size 512 |
| 16–48 | Store ID and journal ID, 16 bytes each |
| 48–56 | u32 page size and u32 sector size |
| 56–88 | Four u64s for base generation, base sequence, capacity, and recycle count |
| 88–92 | u32 capacity and publisher flags |
| 92–108 | Adaptive maximum and initial capacities, u64 each |
| 108–140 | Optional publisher proof when flag 8 is set, otherwise zeros |
| 140–504 | Reserved zeros |
| 504–512 | Checksum pair over bytes 0–504 |

Capacity flags also appear at offset 64 of `txn.vtm` and participate
in format compatibility checks:

| Value | Allocation |
| ---: | --- |
| 0 | Ordinary unsealed capacity |
| 1 | Sealed, strict private physical reservation |
| 3 | Sealed, portable allocation (portable requires the seal bit) |
| 4 | Adaptive redo journal only (cannot combine with sealed capacity) |

Flag 16 marks an adaptive restore journal whose record region exceeds
51,563 sectors; it is required above that threshold and invalid at or
below it. The complete file, including both header slots, must fit in
a signed 64-bit offset. The high bit of a WAL entry offset identifies
packed blocks, no entry may extend past the last complete sector, and
each record remains bounded by the ordinary journal limit. Restore
validates both copies of an extended growth header before resizing.
Header validation rejects every flag not listed here.

Flag 8 applies only to the redo journal and combines with the capacity
flags so a checkpointed publisher can carry a cryptographic proof
across journal recycles. The initial proof is the SHA-256 of the
checkpoint's encoded 512-byte header (including its checksum), the
acknowledged region offset, next sequence, and generation (three
little-endian u64s), and the 32-byte SHA-256 digest of the acknowledged
journal prefix (32 zero bytes if empty). A flagged proof must be
nonzero.

For each subsequent record through the new base sequence, extend the
chain as `SHA256(previous proof || record[0:16] || record[24:bodyEnd])`,
where `bodyEnd` is the checksum offset in the record, keeping sequence,
operation, conditional transaction identity, and payload inside the
hash. Source and replica validate physical generation, checksum, and
padding separately because a structural split can alter the
generation; an empty window leaves the previous proof unchanged.

Capacity changes preserve the proof, whereas recycling without a
verified chain clears it when the base advances. Recovery still
validates the root, journal, and decisions independently.

The local `.publisher-v1` checkpoint may also carry a 32-byte
`PrefixProof` per table, starting at the beginning of the journal
window (offset zero, sequence `BaseSequence + 1`, generation
`BaseGeneration`, and empty prefix digest) and applying the same
record hash through the acknowledged position. Database open computes
the matching chain through the last accepted atomic record, allowing
the publisher to verify
[reused journal space](design/live-snapshots.md#reconnect-after-a-source-crash)
by extending its saved chain to that point.

When recovery folds the full atomic window with one generation per
record, the first recycle writes the complete chain into the
flag 8 proof field even when no publisher is active. On a
subsequent open with a matching retention index and an empty current
window, the source reconstructs the chain from the previous header and
validates every record through the new base sequence, restoring the
opening proof only on an exact match. The publisher still verifies its
own checkpoint and WAL before consuming those records.

### Local publisher checkpoint

The [publisher checkpoint](../snapshot/publisher_resume.go) lives in a
file named `.publisher-v1` and uses the binary layout below. The reader
also accepts a checksummed JSON checkpoint, which no current writer
produces. A checkpoint is at most 4 MiB including the trailing SHA-256 of
all preceding bytes, which must be verified before decoding. All integers
are little-endian.

| Field | Encoding |
| --- | --- |
| Magic and flags | ASCII `VPC2`, then one byte: 1 for an explicit checkpoint and 0 otherwise |
| WAL position | u8 byte length followed by the canonical position string |
| Source state | u64 job revision and three 32-byte digests for catalog, procedures, and trigger functions |
| Decision marker | 32-byte prefix digest, u64 offset, u64 next sequence, and a compact marker header |
| Table count | u32 |
| Tables | Entries in strictly increasing journal filename order |
| Trailer | 32-byte SHA-256 |

Each table entry starts with a nonzero u8 filename length and the
filename, followed by the 32-byte digest of the physical journal
prefix, the 32-byte `PrefixProof`, and the source and replica
positions (each containing a compact journal header, u64 byte offset,
u64 next sequence, and u64 generation).

Compact headers separate the final eight checksum bytes from the
512-byte sector, strip trailing zeros from the preceding 504 bytes,
and encode the trimmed u16 length, trimmed bytes, and original
checksum pair. Readers restore the zero padding and validate the sector
with the standard marker or journal decoder; a zero length denotes an
absent marker or a replica position equal to the source, and is
invalid for a source position.

### Publisher retention index

An explicit local checkpoint writes the
[retention index](../sql/driver/journal_retention.go)
`.publisher-retention-v1` under the source tables directory. Its first 32
bytes are the SHA-256 of the
ASCII string `publisher-retention-v1`, a zero byte, and the 64
lowercase hex characters of the base snapshot ID, so every checkpoint of
one seed shares it. Startup retention accepts this key or the exact
checkpoint checksum, whereas a live handoff requires the checksum, and
neither key substitutes for verifying the journal.

Each 40-byte entry stores the 16-byte journal ID followed by three
little-endian u64 values for base generation, base sequence, and
earliest byte to copy; writers round the checkpoint offset down to a
64 KiB boundary whenever the sector size divides 64 KiB. Because that
lower bound can fall mid-record, decode only from the verified
checkpoint offset. Entries are sorted by journal ID, and a trailing
SHA-256 covers all preceding bytes.

A single-table file is 104 bytes, and readers reject files over 4 MiB.
A matching journal ID, base generation, and base sequence allow
recovery to keep an eligible standalone window live or copy records
before reuse; only verified journal records and publisher proofs can
authorize replay (see
[reconnecting after a crash](design/live-snapshots.md#reconnect-after-a-source-crash)).

### Split archive

While waiting for a publisher to reconnect, a local source may cache
pending journal records in the [split archive](../pkg/storeio/image_archive.go)
`<table>.vjc.vsplit`. Treat this file as
table data; it is optional, so its absence never blocks database
recovery.

The file consists of one or more frames, with offsets relative to the
start of each frame and unsigned little-endian integers:

| Offset | Contents |
| --- | --- |
| 0 | Four ASCII bytes `VSP1` |
| 4 | Window count, u32 |
| 8 | Retention key, 32 bytes |
| 40 | Store ID, 16 bytes |
| 56 | Journal ID, 16 bytes |
| 72 | Current base generation and sequence, two u64s |
| 88 | Current journal proof, 32 bytes |
| 120 | Window descriptors in replay order, 48 bytes each |

Each 48-byte descriptor holds six u64s: base generation and base
sequence, start and exclusive end offsets in the record area, and
ending generation and next sequence. Record ranges follow in
descriptor order (total payload length equals the sum of `end - start`
across descriptors), and each frame ends with a SHA-256 covering its
header, descriptors, and payload.

The first frame may contain multiple windows, while every appended
frame holds a single window starting at offset zero with the previous
frame's ending base generation and sequence and matching retention key,
store ID, and journal ID. Appending therefore adds 200 bytes plus the new
records: a 120-byte header, one 48-byte descriptor, and a 32-byte digest.

Total record payload across all frames is budgeted at 512 MiB per
table, and each descriptor references a range within a single
journal window of at most 51,563 sectors of 512 bytes. Archives larger
than 1 MiB plus the 152-byte envelope stream to scratch with at most
30,720 descriptors in a streamed chain and use the same on-disk fields.
Before narrowing physical offsets in memory, readers check journal
capacity and verify that the generation delta equals
`next_sequence - 1 - base_sequence`, while mirror offsets remain
64-bit.

A partial final frame cannot authorize replay: the publisher must
match the checkpoint, verify record sequences and generations, and
reconstruct the live journal proof. If the last complete frame matches
the preceding journal header,
[restart recovery](design/live-snapshots.md#reconnect-after-a-source-crash)
can repair a single missing rotation from intact records.

### Replay a record

Each sector-aligned record begins with `VRED`, a u16 kind, two zero
bytes, u64 sequence, u64 generation, and two u32 fields completing the
32-byte prefix whose meaning depends on kind:

| Kind | Two lengths or counts | Body |
| --- | --- | --- |
| 1 put, 2 delete | Key length and value length | Key then value (delete has no value) |
| 3 atomic batch | Entry count and body length | Ordered entries for one generation |
| 4 conditional batch | Entry count and body length | 32-byte prepare binding followed by entries |
| 5 delta batch | Entry count and body length | Entries for consecutive generations |
| 7 compressed batch | Entry count and body length | [`VJW1`](formats/wal-and-durability.md#23-vjw1-compressed-batch-body) encoding of a kind 3 body |
| 8 compressed delta batch | Entry count and body length | `VJW1` encoding of a kind 5 body |
| 9 field delta | Key length and value length | Key then one integer field change |

Each batch entry holds u16 kind, two reserved bytes, u32 key length,
u32 value length, key, and value. The entry kinds are:

| Entry kind | Value | Allowed in |
| ---: | --- | --- |
| 1 put | Row value | Kinds 3, 4, 5 |
| 2 delete | Empty | Kinds 3, 4, 5 |
| 6 stamped put | 12-byte row stamp (i64 wall time and i32 logical counter, both nonnegative and not both zero), then a nonempty row value | Kinds 3, 4, 5 |
| 9 field delta | u8 operation (0 add, 1 set), zigzag varint operand, u8 field-key length, and the quoted field key with its trailing colon | Kinds 3, 5 |

Kinds 3 and 4 require strictly ascending keys, because the batch is one
generation in which each key has one final value. Kind 5 keeps entries in
commit order and may repeat a key. Kind 6 never appears as a top-level
record.

A checksum pair follows the body and covers both prefix and body. The
remaining bytes to the next sector boundary are alignment padding. They
are not zeroed: when at least eight bytes remain, the writer stores a
[guard word](../pkg/storeio/recovery_journal_framing.go) derived from
the generation and checksum and leaves the rest untouched, and a shorter
remainder is cleared. Readers bound each record by its lengths and never
interpret padding. For example, a standalone put with a three-byte key
and five-byte value occupies 48 bytes including framing and pads to 512
bytes on a 512-byte journal.

Replay accepts the longest contiguous prefix of valid records and
applies the same validation whether it runs at open or during
replay:

| Condition at the append position | Result |
| --- | --- |
| The checksum pair fails, the declared length does not fit the region, or the sequence is not the next one | The valid prefix ends here. The bytes are a torn append or a stale record from before a recycle, and the next append overwrites them. |
| The checksum pair verifies, but the magic, kind, entry grammar, generation order, or conditional chain is invalid | Corruption, reported as `ErrRecoveryJournalRecord`; the open fails. |

A torn final append therefore contributes no partial batch. Never scan
ahead for a later magic string, and do not treat zero magic alone as proof
that a journal is empty.

### Resolve a cross-table decision

The [prepare binding](../pkg/storeio/recovery_journal_conditional.go)
contains a 16-byte marker ID, u64 epoch, and u64 transaction ID. The
[decision log](../pkg/storeio/txn_marker.go) alternates two
512-byte headers starting with `VTXNMRK\x00`, u32 format, u32 size,
16-byte marker ID, and u64 epoch, base sequence, capacity, and recycle
count, with flags at offset 64 and the checksum pair at offset 504. The
valid header with the greater recycle count wins.

A `VTMR` decision (kind 1) encodes its sequence, transaction ID, and
target count in a 32-byte prefix, followed by 40-byte targets holding
store ID, journal ID, and prepared generation. Kind 2 records the
retirement of one store and has no body. The
[transaction marker layout](formats/wal-and-durability.md#25-cross-table-transaction-decision-log-vtxnmrk-and-vtmr)
lists every field and the rules that separate a torn tail from
corruption.

When two table journals both carry a prepare for transaction 42, only
a matching decision commits both; two valid prepare checksums without
that decision authorize neither write, which is why an incomplete copy
of the directory cannot determine the transaction outcome.

## Raft WAL and replicated hidden state

Two Raft log formats are current. The
[node store](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/node_store.go) shares one
[segmented log](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog) and descriptor catalog
among all the groups on a node. The
[individual log](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/header.go) serves a single group
and uses preallocated, 4 KiB-aligned AES-256-GCM records with digest
chaining and alternating current slots. The
[durability chapter](formats/wal-and-durability.md) specifies both.
Replaying a Ready batch carrying the same node incarnation and Ready ID
is idempotent. VibeDB transfers snapshots as certified artifacts and
activates a new WAL base rather than sending `MsgSnap`.

Because the replicated state machine stores private rows alongside
user data and reopen rejects unknown rows, decode the
[state document](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/state_codec.go) before
checking snapshot counts. Each owner allocates row keys inside one
16-prefix [key block](https://github.com/thesyncim/vibekit/blob/v0.5.0/systemkey/prefix.go), and compile-time
checks keep the blocks adjacent and disjoint:

| First key byte | Owner |
| --- | --- |
| `0x10`–`0x1f` | Distributed transactions |
| `0x20`–`0x2f` | Route gates |
| `0x30`–`0x3f` | Backup |
| `0x40`–`0x4f` | Request ledger |
| `0x50`–`0x5f` | Execution pins |
| `0x60`–`0x6f` | Split-capture activation |
| `0x70`–`0x7f` | In-place relation manifest |
| `0x80`–`0xff` | Unallocated; any such row fails the open |

### Sessions and pins

An execution pin keeps the schema available while a request runs. The
[binding](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/executionpin/types.go) is 281 bytes: the first
89 bytes identify the request (scope, principal, request ID, tenant
digest, big-endian issuer epoch and sequence, and issuer lane), and
the remaining 192 bytes bind its digest, catalog generation, manifest
and authority digests, target count, contract digest, and ledger home.

An [execution command](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/executionpin/command.go) occupies
493 bytes and the [stored record](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/executionpin/record.go)
681 bytes. A session-held lease stores the holder's 32-byte digest and
little-endian epoch, whereas ledger acquisition zeroes both fields.
Schema-pin release deletes the record and active index entry together,
and reopen and snapshot install accept only active records.

| Row | Check on reopen |
| --- | --- |
| Authority binding, key `03` followed by identity digest | Exactly one per session with a fixed class; session deletion removes the binding and associated route-gate results. |
| Lapse, key `00 02` followed by big-endian deadline in commit-clock nanoseconds and session digest | Little-endian epoch must match an execution session with no pin. |
| Execution session without a lapse row | Exactly one pin names its digest and epoch; any pin naming an existing session at that epoch must reference a held session. |

A nonzero lapse count extends the state header to 680 bytes, storing
the count as a little-endian u64 at bytes 672–680. Execution-pin
commands require the execution-session class; class codes 3, 4, and 7
are permanently retired.

### Route gates and snapshot totals

A [route gate](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/routegate) allows topology changes to
drain a group exclusively: operations 1, 2, and 3 begin, release, and
compact the drain. A drain becomes active once transaction and pin
counts reach zero, and gate commands cannot create pins.

Status, outcome, and persisted head are each 132 bytes. Status and
outcome store `HeldTransactions` (prepared participants and unretired
coordinators) at offset 120, whereas the head stores zero there; when
only transactions block a drain, the head encodes active and open
reconstructs the count from transaction controls. Result rows are 232
bytes.

The state document counts lapse rows, while route-gate rows (prefix
`0x20`), the split-capture activation row, and the relation-manifest row
require a separate tally even when they sort ahead of ledger rows. The
verifier checks the
running total after each chunk and the exact combined total at the
system-table boundary and footer; bytes 440–448 of the resume cursor's
448-byte fixed prefix store this extra tally as a little-endian u64.

### Request ledger

The [storage key](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/requestledger/storage_key.go) selects
the record decoder. The sizes below distinguish fixed records from
headers followed by variable payloads:

| Kind | Record | Size in bytes |
| ---: | --- | --- |
| 1 | [Head](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/requestledger/head_page.go) | 872 header |
| 2 | Plan page | 208 header |
| 3 | Pending wave, without route-gate pin | 224 header |
| 4 | Terminal | 560 header |
| 5 | Acknowledgement (ACK) | 640 fixed |
| 6 | Continuation | 312 header |
| 7 | Payload chunk | 240 header |
| 8 | Payload build | 392 fixed |
| 9 | Prepared terminal | 528 header |
| 10 | Schema-pin release | 448 header |

The [open-request index](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/requestledger/open_request_index.go)
uses a 122-byte key (prefix `0x46`, 32-byte ledger home, canonical
request key) and a one-byte constant value, adding 123 resident bytes
on creation and removing them on completion or retirement. Scans emit
178 bytes per request in the following layout (with the three integers
in big-endian order):

```text
key[89] digest[32] phase[1] revision[8] next_step[8] lease_expiry[8] pin_digest[32]
```

Each [ledger command](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/requestledger/command.go) below
applies in a single log entry, conditional on the expected prior
state:

| Op | Input | Result |
| ---: | --- | --- |
| 26 RetireExpiredPlanning | Cleaned Expired head, no payload | Advance revision by two, delete head and open-request row, and keep a collected ACK with no terminal result and completed garbage collection. |
| 27 StageSinglePayload | Revision-1 Staging build followed by its only chunk | Begin, stage, and seal the previously absent build at revision 3. |
| 29 CreateAcquireExecutionPin | Sealed Create head followed by an Acquire command | Create at revision 1 and acquire for the proposing gateway as authority and controller in the ledger-home group. Refusal and exact duplicate create write nothing. |
| 30 PrepareReleaseComplete | Little-endian u32 length, prepared terminal, and schema-pin release proposal | Advance by three; prepare, install release proof, remove pin, and complete with the terminal derived from that proof. Prepared is transient. |

For byte-level comparisons, let `H` denote SHA-256 over a domain
string, a zero byte, and the listed inputs concatenated in order:

| Domain | Inputs to hash after the zero byte |
| --- | --- |
| `vibedb/request-ledger/not-executed` | `H(key digest)` (used for result, ACK-token, and release certificate digests) |
| `vibedb/request-ledger/create-acquire-execution-pin` | Terminal contract digest, `H(pin command)` |
| `vibedb/execution-pin/ledger-acquire` | Pin command |
| `vibedb/request-ledger/prepare-release-complete` | Prepared digest, release record digest |

For operation 29, the ledger records match separate create and
acquire operations, while the pin's acquire, lease, and last-applied
indexes share one entry. Its acquire and current authority digests use
the ledger-acquire domain, its last command digest is `H(pin command)`,
and it has no holder session—accounting for differences relative to
session-based acquisition.

## Related binary format specifications

- [Internal storage and index formats](formats/README.md) holds the master
  magic registry and the context rules for tags that share a name.
- [Format architecture](formats/ARCHITECTURE.md) maps each format family to
  the package that owns it.
- [Storage leaves and sidecar bundle](formats/storage-leaves.md) covers the
  `VCS1` and `VCLF` leaves, their column encodings, and the `VSB1` sidecar
  bundle.
- [Index formats](formats/indexes.md) covers learned, exact, full-text,
  vector, spatial, and columnar secondary indexes.
- [WAL and durability formats](formats/wal-and-durability.md) covers redo
  framing, `VJW1` batch compression, decision markers, undo capsules,
  checkpoint certificates, and both Raft logs.
- [Distributed and replication formats](formats/distributed-and-replication.md)
  covers replicated state, snapshot artifacts, backups, and exchange blocks.
- [Wire protocols](formats/wire-protocols.md) covers the client and
  inter-node transports.

## Source map

- [Store codecs and format fixtures](../pkg/storeio/) define the byte layouts.
- [Durable tables](../store/durable/) decide when to publish and recover them.
- [Raft storage](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore) preserves consensus state.
- [Replicated state](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate) validates private rows during recovery.
