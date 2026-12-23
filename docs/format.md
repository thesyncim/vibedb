# Format 0 on disk

[Documentation](README.md) · [Compatibility](status.md) · [Recovery](durability.md)

What do the bytes in a VibeDB directory mean? Three files answer for
each table. The root tells you which pages form a checkpoint. The journal
tells you what changed next. A decision in a third file can make those
changes atomic across tables. That is why a transaction can survive a
crash before its rows reach the table file.

This is a byte-level reference for people writing tools, debugging a
recovery or reviewing a codec change. To use the database you do not
need it. Start with [what survives a crash](durability.md).

| To find… | Read |
| --- | --- |
| Which files belong together | [Recovery unit](#recovery-unit) |
| The newest checkpoint of a table | [Find the root](#find-the-root), then try the [Python reader](#inspect-the-tutorial-database) |
| A page or a value | [Decode a referenced page](#decode-a-referenced-page) and [Follow a key](#follow-a-key) |
| What happened after the checkpoint | [Recovery journal](#recovery-journal) |
| Whether a cross-table transaction committed | [Resolve a cross-table decision](#resolve-a-cross-table-decision) |
| What a replicated node stores | [Raft WAL and replicated hidden state](#raft-wal-and-replicated-hidden-state) |

**The format is not stable.** This guide describes the current
development build, and incompatible changes can keep the version number
**0**. Use the codecs from the writer's revision and compare against the
[golden images](../internal/storeio/testdata/format0/README.md) before
interpreting a file. The [corpus snapshot](../corpus/persist.go) has its
own format.

## Recovery unit

For `vibedb.Open("app.vdb")`, the [SQL catalog](../sql/driver/catalog.go)
lives at `app.vdb`. It maps table names to storage identities under
`app.vdb.tables/`. A table name alone cannot identify its current file
after a schema replacement.

**To copy a live database, use the [backup guide](operations/embedded-backup.md).**
For offline inspection, close the writer and copy the dedicated parent
directory, including the lock file and any job journal. Opening the only copy can change it
through replay and cleanup.

| File | What recovery needs |
| --- | --- |
| `app.vdb` | SQL catalog and, when present, the job state committed alongside the schema |
| `app.vdb.jobs` | Active jobs and recent history. It can contain a newer revision than the catalog. |
| `app.vdb.lock` | Writer coordination. Leave the path intact while the database is open. |
| `*.vjc` | Checkpoint pages and two generations of root slots |
| Matching `*.vjc.rjournal` | Redo since the checkpoint, including conditional writes. Keep every required journal paired with its primary. |
| `txn.vtm` | Decisions for transactions spanning tables. Keep it with all participating files. |
| `app.vdb.txstage` | Present only while a [large commit](transactions.md#large-transactions) is being copied into its tables. Open finishes the copy, then removes it. Once it exists, a copy of the database without it is torn: copy it with the tables. Format 0 is a stream of checksummed records. Format 1 is a renamed spill file with a commit record, two fence slots, and a footer describing its regions. A table applied by sorted ingest has footer flag 2. Flag 4 adds an order region, whose offset follows the flags, holding the apply order as one little-endian u64 row position per row. Its size can shrink while the copy runs, because applied regions are deallocated. |
| `app.vdb.txspill-*` | Private scratch for one open transaction's [pending rows](transactions.md#large-transactions). Never needed for recovery; exclude from backups. Removed when the transaction ends and, after a crash, when the database is opened. |
| `.tin` | Optional full-text cache for a durable generation. CRC32C protects `vdbT` metadata and footer-indexed `tinF` streams. A missing, corrupt, truncated or mismatched file falls back to a table scan. |
| `extensions.json`, `hnsw_indexes.json`, `hnsw_*.vhnsw`, `hnsw_*.vhnsw.map` | Enabled SQL extensions and [HNSW vector indexes](api/vectors.md), stored in the table directory. Keep them with the tables. This page does not describe their layout. |
| `.tin.compact-*` | Private scratch for compacted `tinF` streams. Exclude from backups. The engine unlinks these files after writing, or on last reader release if the platform requires it. Open and drop also clean up leftovers. |

Replicated nodes also need their identity, keys, descriptor catalog,
log segments, manifests and checkpoints. Preserve the whole node directory.
A [WAL-backed checkpoint group](../store/durable/checkpoint_group.go)
can omit member redo journals and use the Raft log for recovery.

### SQL catalog and job journal

The [catalog envelope](../sql/driver/catalog_envelope.go) starts with
eight magic bytes and a 32-byte SHA-256 digest. Compute the digest over
the domain, magic and body in that order. The catalog file limit is
16 MiB. The following escape sequences each denote one byte.

| Magic | Domain | Body |
| --- | --- | --- |
| `VDBCAT\x00\x01` | `vibedb/sql/catalog/1\x00` | Canonical JSON catalog |
| `VDBCAT\x00\x02` | `vibedb/sql/catalog/2\x00` | Little-endian u64 revision, one redo put padded to 512-byte sectors, then the JSON catalog |

The put uses key `sql/jobs`. Its sequence, generation and job directory
revision must all match the leading revision. The schema and the job
outcome share one checksum and one atomic rename.

The separate [job journal](../internal/dbjob/file.go) alternates slots
at byte offsets 0 and 266,240. Each starts with SHA-256 of the directory
bytes, then a little-endian u32 length and up to 256 KiB of directory
data. The [directory codec](../internal/dbjob/codec.go) writes version
byte 3, a u64 revision, u16 active count and u16 history count. Active
records precede history. Each starts with four u64s for ID, progress,
pulse and attempt. Eight strings follow, each prefixed by a u32 byte
length, in order of kind, table, operation, state, owner, coordinator,
checkpoint and plan.

On open, `readCatalogWithJobs` validates the envelope and passes its
job frame to `RestoreCatalog`. The journal selects the highest valid
slot revision. A newer catalog frame takes precedence in memory. For
example, after a schema commit at revision 12, an older journal at 11
cannot undo that success. A later journal at 13 retains its new progress.
This is why a closed copy needs both files. See the
[commit recovery tests](../sql/driver/job_commit_test.go).

## Page envelope and table graph

All byte offsets below are decimal unless prefixed with `0x`. Ranges
include the start and exclude the end. Store integers use little-endian
encoding. A checksum pair consists of a 32-bit CRC32C followed by its
bitwise complement. It detects accidental corruption. Anyone who can
edit a page can recompute it.

### Find the root

The first 16 KiB are reserved. At the fixed 4 KiB base page size the
[layout](../internal/storeio/mutable_file_layout.go) reserves four slots.

| File offset | Length | Contents |
| ---: | ---: | --- |
| 0 | 4,096 | Root A |
| 4,096 | 4,096 | Root B |
| 8,192 | 4,096 | Materialization undo capsule A |
| 12,288 | 4,096 | Materialization undo capsule B |
| 16,384 | variable | Allocator-managed extents |

Each [root](../internal/storeio/inline_superblock.go) starts with
`SJINL000`. Validate both before selecting the newest usable generation.
The slot number alone tells you nothing about recency.

| Slot bytes | Meaning |
| --- | --- |
| 0–16 | Magic, u32 format, u32 slot size |
| 16–24 | Four reserved bytes, u32 base page size |
| 24–40 | u64 generation and its u64 complement |
| 40–48 | u64 logical file end |
| 48–96 | Reserved space with the 16-byte store ID at 72–88 |
| 96–608 | [State root](../internal/storeio/state_root.go), including row count, primary and exact-index references, journal identity, migration state and an online index build's staging region |
| 608–4088 | Inline free-space changes and zero fill |
| 4088–4096 | Checksum pair over bytes 0–4088 |

To publish a checkpoint, the writer writes changed pages, issues the
data barrier, writes the alternate root and syncs again. If the root
write or final sync fails, reopen before deciding whether to retry.
The [undo capsules](../internal/storeio/materialization_journal.go)
protect bounded in-place patches. They are separate from logical redo.

### Inspect the tutorial database

After completing the [reservation tutorial](getting-started.md), close
the program and work on a copy of its directory. This read-only Python 3
example prints both root headers for every primary file. It reads just
48 bytes per slot.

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

One run of the tutorial produced the following output. Your generations
and file size can differ.

```text
0 3 True 32768
4096 4 True 32768
```

The root at offset 4,096 claims generation 4. Both generation fields
agree with their complements, and both slots report the same logical
end of file. **This is only a header check.** It skips the checksum,
page references and journals. Use the [verification guide](operations/verification.md)
to check a recovery copy. Never discard the older slot based on this output.

### Decode a referenced page

A 32-byte `PageRef` holds offset, logical ID and generation (three u64s),
extent length (u32), kind (u8) and three zero bytes. Check the range
against the root's file end before reading. An extent can span several
4 KiB units. The default maximum is 64 KiB and the codec ceiling is 64 MiB.

| Page bytes | Field |
| --- | --- |
| 0–8 | ASCII `SJPAGE00` |
| 8–12 | u16 version 0, u16 header size 64 |
| 12–16 | u8 kind, three zero bytes |
| 16–24 | u32 physical size N, u32 payload size P |
| 24–40 | u64 generation, u64 logical ID |
| 40–56 | Store ID, 16 bytes |
| 56–64 | Reserved zeros |
| 64 through byte 64 + P − 1 | Payload selected by kind |
| 64 + P to N − 8, end excluded | Zero padding |
| Last eight bytes | Checksum pair over the entire preceding page, including padding |

For example, [posting_page.hex](../internal/storeio/testdata/format0/posting_page.hex)
starts with kind 2, N = 4,096, P = 99, generation 7 and logical ID 4.
Decode bytes 64–163 as postings. The checksum starts at 4088. A decoder
that hashes only the first 163 bytes will reject this valid page.

Check identity, generation, length and kind against the incoming
reference and store. Dispatch by [page kind](../internal/storeio/page.go)
even if the payload looks like another type.

| Kind | Purpose |
| --- | --- |
| 1–2 | Overflow value and index postings |
| 3–5 | Free-space image, changes and segment index |
| 6 | Store catalog segment |
| 7–11 | Primary catalog, locator, route, anchor and leaf |
| 12–16 | Exact-index root, leaf, catalog, pack and inventory |
| 17–20 | Migration sort run, staging chain, padding and retirement list |

### Follow a key

The primary catalog routes a key in lexical order. The tablet's routing
and locator pages locate the leaf. An inline value ends the lookup.
For a larger value, follow [overflow pages](../internal/storeio/overflow_page.go).
Each piece starts with a 60-byte payload header.

| Payload bytes | Meaning |
| --- | --- |
| 0–8 | u32 version, u32 flags |
| 8–40 | Next page reference |
| 40–56 | u64 total value length, u64 piece offset |
| 56–60 | u32 uncompressed piece length |
| 60 onward | Raw bytes or an LZ4 block when flag bit 0 is set |

Check the uncompressed length against the codec bound before allocating.
Offsets refer to decoded bytes. Compression is optional per piece.

A compact class-6 `VCS1` leaf fits up to 4,096 rows within 64 KiB.
Arithmetic scalar sequences can encode runs of at least 64 values.
Exact or full-text indexes require 256-slot leaves. That geometry also
applies to non-opaque checkpoint group members with `OverlaySlotGeometry`.

### Read a compact leaf

A [compact stripe](../internal/storeio/compact_primary_stripe.go) stores
the repeated parts of a row once as a template. A shape identifies the
template, and each variable position has its own stream of values. For
example, rows that share a shape with two variable fields need two
streams, regardless of how many rows use that shape.

When every row has the same short value (up to six bytes), the encoder
writes a one-entry dictionary. It needs no row IDs. For example, 512
copies of `null` occupy 18 bytes in the stream including the 12-byte
header and a two-byte dictionary offset. Longer values still compete
with numeric and other encodings.

| Payload bytes | Field |
| --- | --- |
| 0–8 | `VCS1`, u32 row count |
| 8–12 | u16 shape count, u8 shape code width in bits, u8 flags |
| 12–32 | Five u32 byte lengths for keys, shape codes, rank data, shape data and slot map, in that order |
| 32–40 | u16 summary count, two reserved bytes, u32 summary length |

The lengths in the header appear in a different order from the data.
To walk the payload, start at byte 40.

1. Read one u32 end offset per shape, relative to the shape data.
2. Read the key stream and optional slot map.
3. If flag bit 0 is set, read one bitmap bit per row, low bit first,
   rounded up to whole bytes. Each set bit contributes a 32-byte
   overflow reference in row order.
4. Read the packed shape codes, then the rank data. A rank entry gives
   the number of earlier rows of one shape at a restart boundary. This
   lets a reader find a row's position within its shape.
5. Read the shape data, then the summaries. Each shape starts with a
   16-byte header containing u32 row count, u16 variable position count,
   two reserved bytes, u32 template length and u32 combined stream
   length. The template precedes its streams.
6. If flag bit 1 is set, every row has a version stamp, and a stamp
   section ends the payload. It starts with a 16-byte header: i64 base
   wall time, i32 base logical counter, u8 wall width, u8 logical width,
   u8 mode and u8 index width. Bits are packed low bit first, and each
   run of values is rounded up to whole bytes.
   - Mode 0 (direct): one wall delta per row of wall width bits, then
     one logical delta per row of logical width bits. The index width
     is zero.
   - Mode 1 (dictionary): a u16 entry count of at least 2, then one wall
     delta and one logical delta per entry, then one entry index per row
     of index width bits (the bit length of the count minus one).
     Entries are the distinct stamps in ascending order.

   A stamp is the base plus its deltas. A writer computes both modes and
   keeps the smaller, choosing direct on a tie. A leaf whose rows were all
   written by one entry stores only the header. Rows written hours apart
   by a few entries cost a few bits each in dictionary mode, instead of
   about 6 bytes each in direct mode. A writer that patches existing rows
   re-encodes only this section. No other leaf class stores stamps, and
   a writer refuses to put a stamped row into one.

### Read a columnar leaf

A [columnar primary leaf](../internal/storeio/columnar_primary_leaf.go)
stores sorted keys followed by a typed stripe in the same row order.

| Payload bytes | Field |
| --- | --- |
| 0–4 | `VCSB` |
| 4–8 | u8 version 1, zero flags byte, u16 column count |
| 8–20 | Three u32 values giving row count, key block bytes and stripe bytes |
| 20–24 | Four reserved zero bytes |

The key block starts at byte 24. Read one little-endian u32 offset per
16 rows, rounding the number of groups up. Each offset points from the
start of the key block to a full key encoded as an unsigned varint
length followed by that many bytes.

For each remaining key in the group, the high nibble of the first byte
gives the prefix length shared with the previous key. The low nibble
gives the number of suffix bytes to read. A tag of `0xff` means the two
lengths follow as unsigned varints. Appending row 17 adds a second
offset, so the first offset changes from 4 to 8. The encoded bytes of
the first 16 keys stay unchanged.

Validate the page checksum, strict key order, offsets and stripe counts
with `OpenColumnarPrimaryLeaf` before using the keys.

### Split a leaf

A single insert splits a full leaf at its median. For a batch, the writer
first publishes the existing rows in enough ranges to admit the batch.
This can advance the generation even if the batch fails. Existing rows
are checkpointed first, except when a table without an exact index can
fold just that leaf's pending rows into the split.

Append-only batches fill each range before starting the next. Mixed keys
favor equal-weight cuts across old and new keys when each range fits one
span both before and after the batch. The 256-slot layout keeps the
maximal prefixes. All these cases use the same leaf decoder.

## Online compaction manifest

An explicit `CompactOnline` builds a replacement at the end of the
file. The critical question on restart is whether a root published the
replacement. The manifest alone cannot answer it.

[Online compaction](../store/durable/store_file_online_compact.go) uses
two 4 KiB slots starting at `MigrationManifestOffset`. Each has magic
`SGMIGR00`, a 608-byte header and a CRC32C trailer. The highest valid
sequence wins. Each step makes the current root durable before updating
the manifest, then syncs the manifest before publishing a dependent root.

| Interruption | What open does |
| --- | --- |
| Reservation recorded, allocator root still at the original end | Mark the build abandoned (phase 5). |
| Allocator root reached the reserved end | Complete the backward chain link (kind 18) before allocating again. Kind 19 identifies unused tails. |
| Manifest says Ready | Check `MigrationInstalledGeneration`. The installation root sets it to its own generation. A surviving marker means Published, an absent marker means Abandoned. |
| Retirement intent survived | Check the selected root's generation and free set before advancing the cursor. |

Later roots carry the installation marker until they clear the manifest
locator. This prevents a crash between installation and the manifest
update from discarding live pages.

Before installation, the writer collects obsolete primary and overflow
pages, exact indexes, replaced catalog pages, sort runs, padding and
staging links. Kind 20 pages hold this retirement list, with up to
`floor((PageSize - 152) / 16)` sorted, merged offset/length pairs per
page. Each backward link carries a sequence and cumulative entry and
byte counts. The manifest tracks the tail, counts, start of the list's
own extents and a cursor (page, entry, ordinal).

Retirement starts at the newest list page. Before freeing each batch,
the writer records the target generation and cursor. After the root is
durable it advances the cursor and clears the intent under the same
writer lock. Recovery resolves an outstanding intent before journal replay.

- A root at or beyond the intended generation with every batch extent
  free means the batch finished.
- An older root with none of those extents free means discard the intent.
- Any other combination stops recovery.

A small abandoned build can free staging and manifest together in one
root. A larger one uses its own retirement list. The last root frees the
list and manifest and clears both migration fields.

## Recovery journal

The [redo journal](../internal/storeio/recovery_journal.go) has two
512-byte header sectors at offsets 0 and 512. Records start at 1024.
Recycling writes the other header and syncs it. A torn header leaves
the previous copy available. A checksum-valid but invalid format must
stop recovery.

| Header bytes | Meaning |
| --- | --- |
| 0–16 | `VJOURNAL`, u32 format 0, u32 size 512 |
| 16–48 | Store ID and journal ID, 16 bytes each |
| 48–56 | u32 page size and u32 sector size |
| 56–88 | Four u64s for base generation, base sequence, capacity and recycle count |
| 88–92 | u32 capacity and publisher flags |
| 92–108 | Adaptive maximum and initial capacities, u64 each |
| 108–140 | Optional publisher proof when flag 8 is set, otherwise zeros |
| 140–504 | Reserved zeros |
| 504–512 | Checksum pair over bytes 0–504 |

Capacity flags also appear at offset 64 of `txn.vtm`. They participate
in format compatibility checks.

| Value | Allocation |
| ---: | --- |
| 0 | Ordinary unsealed capacity |
| 1 | Sealed, strict private physical reservation |
| 3 | Sealed, portable allocation. Portable requires the seal bit. |
| 4 | Adaptive redo journal only. Cannot combine with sealed capacity. |

Flag 16 marks an adaptive restore journal whose record region exceeds
51,563 sectors. It is required above that threshold and invalid below
or at it. The complete file, including both header slots, must fit a
signed 64-bit offset. The high bit of a WAL entry offset identifies packed
blocks. An entry cannot extend past the last complete sector. Each record
still fits the ordinary journal limit. Restore checks both copies of an
extended growth header before resizing. Readers without flag 16 support
reject extended journals.

Flag 8 is specific to the redo journal and combines with the capacity
flags. A checkpointed publisher can carry a proof across journal recycles.
The initial proof is SHA-256 over the checkpoint's encoded
512-byte header (including its checksum), the acknowledged region offset,
next sequence and generation (three little-endian u64s), and the 32-byte
SHA-256 digest of the acknowledged journal prefix. An empty prefix uses
32 zero bytes. A flagged proof must be nonzero.

For each subsequent record through the new base sequence, compute
`SHA256(previous proof || record[0:16] || record[24:bodyEnd])`.
Here `bodyEnd` is the offset of the checksum in the record. The sequence,
operation, conditional transaction identity and payload stay in the hash.
The source and replica validate the physical generation, checksum and
padding separately because a structural split can change the generation.
An empty window preserves the previous proof.

Capacity changes preserve the proof. Recycling without a verified chain
clears it when the base changes. Recovery still validates the root, journal
and decisions independently. Older readers reject flag 8, so upgrade all
readers before using a checkpointed publisher.

The local `.publisher-v1` checkpoint can also include a 32-byte
`PrefixProof` per table. This chain starts at the beginning of the
journal window with offset zero, sequence `BaseSequence + 1`, generation
`BaseGeneration` and an empty prefix digest. Apply the same record hash
through the acknowledged position. Database open computes the corresponding
chain through the last accepted atomic record. The publisher can verify
[reused journal space](design/live-snapshots.md#reconnect-after-a-source-crash)
by extending its saved chain to that point.

When recovery folds the complete atomic window with one generation per
record, the first recycle stores the full chain in the existing flag 8
proof field. This can happen even without an active publisher. Readers
must support flag 8 before opening a database recovered by this build.
On a later open with a matching retention index and an empty current
window, the source reconstructs the chain from the previous header and
checks every record through the new base sequence. Only an exact match
can restore the opening proof. The publisher still verifies its own
checkpoint and WAL before using those records.

### Local publisher checkpoint

The filename remains `.publisher-v1`. New writers use the binary layout
below. Readers also accept checksummed JSON checkpoints from earlier
builds. Older builds may need to seed again after downgrade. A checkpoint
is at most 4 MiB including the trailing SHA-256 of all preceding bytes.
Check the checksum before decoding. Integers are little-endian.

| Field | Encoding |
| --- | --- |
| Magic and flags | ASCII `VPC2`, then one byte, 1 for an explicit checkpoint and 0 otherwise |
| WAL position | u8 byte length followed by the canonical position string |
| Source state | u64 job revision and three 32-byte digests for catalog, procedures and trigger functions |
| Decision marker | 32-byte prefix digest, u64 offset, u64 next sequence and a compact marker header |
| Table count | u32 |
| Tables | Entries in strictly increasing journal filename order |
| Trailer | 32-byte SHA-256 |

A table entry starts with a nonzero u8 filename length and the filename.
The 32-byte digest of the physical journal prefix and the 32-byte
`PrefixProof` come next. Each entry ends with the source position and the
replica position. A position contains a compact journal header, u64 byte
offset, u64 next sequence and u64 generation.

For a compact header, separate the final eight checksum bytes from its
512-byte sector. Remove trailing zeros from the remaining 504 bytes. Write
the trimmed length as u16, the trimmed bytes and the original checksum
pair. On read, restore the zero padding and validate the sector with the
ordinary marker or journal decoder. A zero length alone denotes an absent
marker or a replica position identical to the source. It is invalid for a
source position.

### Publisher retention index

An explicit local checkpoint writes `.publisher-retention-v1` under the
source tables directory. The first 32 bytes are SHA-256 over the ASCII
string `publisher-retention-v1`, one zero byte and the 64 lowercase hex
characters of the base snapshot ID. Older indexes used the checksum of
the exact checkpoint. Recovery accepts either key for startup retention.

Each 40-byte entry contains the 16-byte journal ID and three little-endian
u64 values for the base generation, base sequence and earliest byte to
copy. Writers round the checkpoint offset down to a 64 KiB boundary when
the sector size divides 64 KiB. This lower bound can fall inside a record.
Decode only from the verified checkpoint offset. Entries are sorted by
journal ID. The last 32 bytes are SHA-256 over all preceding bytes.

A single table costs 104 bytes. The reader rejects files larger than
4 MiB. A matching journal ID, base generation and base sequence let recovery
keep an eligible standalone window live or copy records before reuse. Only verified
journal records and publisher proofs can authorize replay. See
[reconnecting after a crash](design/live-snapshots.md#reconnect-after-a-source-crash).

### Split archive

A local source can save pending journal records in `<table>.vjc.vsplit`
while waiting for a publisher to reconnect. Treat this file as table data.
It is an optional cache. A missing file never prevents database recovery.

The file contains one or more frames. Offsets are relative to the start
of each frame. Integers are unsigned and little-endian.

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

Each descriptor contains six u64s in order. The first pair gives the
window's base generation and base sequence. The second pair gives its
start and exclusive end offsets in the record area. The last pair gives
the generation and next sequence at the end of the window.

The record ranges follow in descriptor order. Sum the differences between
end and start offsets to get the payload length. Each frame ends with
SHA-256 over that frame’s header, descriptors and payload.

The first frame can contain several windows. Every appended frame contains
one window starting at offset zero, with the previous frame’s ending base
generation and sequence. Its retention key and store and journal IDs must
match the first frame. Appending adds 200 bytes plus the new records.
Older readers that expect a single frame may require a fresh seed.

Across all frames the record budget is 512 MiB per table. Each descriptor
still names a range within one journal window of at most 51,563 sectors
of 512 bytes. Older readers can require a new seed for larger archives.
Readers stream archives larger than 1 MiB plus the 152-byte envelope
to scratch, with at most 30,720 descriptors in a streamed chain.
The on-disk fields are unchanged. Before narrowing physical offsets
in memory, readers check the journal capacity and verify that the
generation difference equals the next sequence minus one minus the
base sequence. Mirror offsets are independent and remain 64-bit.

A partial final frame cannot authorize replay. The publisher must match
the checkpoint, validate record sequences and generations, and reconstruct
the live journal proof. If the last complete frame matches the preceding
journal header, [restart recovery](design/live-snapshots.md#reconnect-after-a-source-crash)
can repair one missing rotation from intact records.

### Replay a record

Each sector-aligned record begins with `VRED`, a u16 kind, two zero
bytes, u64 sequence and u64 generation. The last eight bytes of the
32-byte prefix are two u32s whose meaning depends on kind.

| Kind | Two lengths or counts | Body |
| --- | --- | --- |
| 1 put, 2 delete | Key length and value length | Key then value. Delete has no value. |
| 3 atomic batch | Entry count and body length | Ordered entries for one generation |
| 4 conditional batch | Entry count and body length | 32-byte prepare binding followed by entries |
| 5 delta batch | Entry count and body length | Entries for consecutive generations |

Each entry has u16 kind, two reserved bytes, u32 key length, u32 value
length and the key and value. An entry's kind is 1 put, 2 delete or 6
stamped put. A stamped put writes a versioned row, and kind 6 is valid
only inside a batch. Its value starts with the 12-byte row stamp (i64 wall
time and i32 logical counter, both non-negative and not both zero),
followed by the non-empty row value. A reader that does not carry stamps
rejects kind 6 as unknown. A single checksum pair follows the body.
It covers prefix and body. Alignment padding follows the checksum.
For example, a three-byte key and five-byte value in a standalone put
occupy 48 bytes including framing, or 512 bytes after sector alignment
on a 512-byte journal.

Replay only the contiguous valid prefix. A torn final append contributes
no partial batch. Do not skip ahead to a later magic string. A valid
checksum on an unknown record kind or invalid magic is a format error.
Opening the journal and replaying it use the same record validation.
Zero magic alone does not establish that the journal is empty.

### Resolve a cross-table decision

The [prepare binding](../internal/storeio/recovery_journal_conditional.go)
contains a 16-byte marker ID, u64 epoch and u64 transaction ID.
The [decision log](../internal/storeio/txn_marker.go) has two alternating
512-byte headers. Each begins with `VTXNMRK\x00`, u32 format and u32
size, then a 16-byte marker ID and u64 epoch, base sequence, capacity
and recycle count. Flags start at 64 and the checksum pair at 504.

A `VTMR` decision (kind 1) records its sequence, transaction ID and
target count in a 32-byte prefix. Each 40-byte target identifies a
store ID, journal ID and prepared generation. Kind 2 records retirement.

Suppose two table journals both contain a prepare for transaction 42.
The matching decision commits both. Without that decision, two valid
prepare checksums alone cannot authorize either write. An incomplete
copy of the directory cannot establish the outcome.

## Raft WAL and replicated hidden state

The [node store](../internal/raftstore/node_store.go) keeps a descriptor
catalog and a [segmented log](../internal/raftstore/seglog/). The separate
Raft WAL format uses preallocated, 4 KiB-aligned AES-256-GCM records,
digest chaining and alternating current slots. Replaying a Ready batch
with the same node incarnation and Ready ID is idempotent. VibeDB moves
snapshots as certified artifacts and activates a new WAL base instead
of sending `MsgSnap`.

The replicated state machine also stores private rows alongside user
data. Reopen rejects unknown rows. Decode the [state document](../internal/replicatedstate/state_codec.go)
before checking the counts in a snapshot.

### Sessions and pins

A pin keeps the schema available while a request executes.
The [binding](../internal/executionpin/types.go) occupies 281 bytes.

- The first 89 bytes identify the request by scope, principal, request
  ID, tenant digest, big-endian issuer epoch and sequence, and issuer lane.
- The remaining 192 bytes bind its digest, catalog generation, manifest
  and authority digests, target count, contract digest and ledger home.

An [execution command](../internal/executionpin/command.go) occupies 493
bytes and the [stored record](../internal/executionpin/record.go) 681.
A session-held lease records the holder's 32-byte digest and little-endian
epoch. Ledger acquisition leaves both fields zero. Schema-pin release
deletes the record and active index entry together. Reopen and snapshot
install accept only active records.

| Row | Check on reopen |
| --- | --- |
| Authority binding, key `03` followed by identity digest | Exactly one per session. Its class remains fixed. Session deletion removes the binding and associated route-gate results. |
| Lapse, key `00 02` followed by big-endian deadline in commit-clock nanoseconds and session digest | The little-endian epoch must match an execution session with no pin. |
| Execution session without a lapse row | Exactly one pin names its digest and epoch. A pin naming an existing session at that epoch must name a held session. |

A nonzero lapse count extends the state header to 680 bytes and occupies
bytes 672–680 as a little-endian u64. Execution-pin commands require the
execution-session class. Class codes 3, 4 and 7 are permanently retired.

### Route gates and snapshot totals

A [route gate](../internal/routegate/) lets topology changes drain one
group exclusively. Operations 1, 2 and 3 begin, release and compact the
drain. A drain becomes active when transaction and pin counts reach zero.
Gate commands cannot create pins.

Status, outcome and persisted head are each 132 bytes. Status and outcome
include `HeldTransactions` at offset 120, counting prepared participants
and unretired coordinators. The head stores zero there. When transactions
alone block the drain, the head encodes active and open reconstructs the
count from transaction controls. A result row occupies 232 bytes.

The state document counts lapse rows. Route-gate rows (prefix `0x20`)
and the split-capture activation row need a separate tally, even when
they sort before ledger rows. The verifier checks the counted total after
each chunk and the exact combined total at the system-table boundary
and footer. Bytes 440–448 of the resume cursor's 448-byte fixed prefix
preserve the extra tally as a little-endian u64.

### Request ledger

The [storage key](../internal/requestledger/storage_key.go) selects the
record decoder. Sizes below distinguish fixed records from headers
followed by variable data.

| Kind | Record | Size in bytes |
| ---: | --- | --- |
| 1 | [Head](../internal/requestledger/head_page.go) | 872 header |
| 2 | Plan page | 208 header |
| 3 | Pending wave, without route-gate pin | 224 header |
| 4 | Terminal | 560 header |
| 5 | Acknowledgement (ACK) | 640 fixed |
| 6 | Continuation | 312 header |
| 7 | Payload chunk | 240 header |
| 8 | Payload build | 392 fixed |
| 9 | Prepared terminal | 528 header |
| 10 | Schema-pin release | 448 header |

The [open-request index](../internal/requestledger/open_request_index.go)
has a 122-byte key (prefix `0x46`, 32-byte ledger home, canonical request
key) and a one-byte constant value. Creation adds 123 resident bytes.
Completion or retirement removes them. A scan emits 178 bytes per request
in this order, with the three integers in big-endian order.

```text
key[89] digest[32] phase[1] revision[8] next_step[8] lease_expiry[8] pin_digest[32]
```

The [ledger commands](../internal/requestledger/command.go) below each
apply in one log entry. Revision changes are conditional on the expected
prior state.

| Op | Input | Result |
| ---: | --- | --- |
| 26 RetireExpiredPlanning | Cleaned Expired head, no payload | Advance revision by two. Delete head and open-request row. Keep a collected ACK with no terminal result and completed garbage collection. |
| 27 StageSinglePayload | Revision-1 Staging build followed by its only chunk | Begin, stage and seal the previously absent build at revision 3. |
| 29 CreateAcquireExecutionPin | Sealed Create head followed by an Acquire command | Create at revision 1 and acquire for the proposing gateway as authority and controller in the ledger-home group. Refusal and exact duplicate create write nothing. |
| 30 PrepareReleaseComplete | Little-endian u32 length, prepared terminal and schema-pin release proposal | Advance by three. Prepare, install release proof, remove pin and complete with the terminal derived from that proof. Prepared is transient. |

For a byte-level comparison, let H mean SHA-256. Concatenate a domain
string, one zero byte, then the inputs in order.

| Domain | Inputs to hash after the zero byte |
| --- | --- |
| `vibedb/request-ledger/not-executed` | H(key digest). The result, ACK-token and release certificate digests all use this value. |
| `vibedb/request-ledger/create-acquire-execution-pin` | Terminal contract digest, H(pin command) |
| `vibedb/execution-pin/ledger-acquire` | Pin command |
| `vibedb/request-ledger/prepare-release-complete` | Prepared digest, release record digest |

For operation 29 the ledger records match separate create and acquire
operations. The pin's acquire, lease and last-applied indexes share one
entry. Its acquire and current authority digests use the ledger-acquire
domain, its last command digest is H(pin command), and it has no holder
session. These fields explain why a byte comparison with session-based
acquisition can differ.

## Related binary format specifications

- [Internal storage and index formats](formats/README.md) holds the master
  magic registry and context disambiguation table.
- [Storage leaves and sidecar bundle](formats/storage-leaves.md) covers
  `VPK1`/`VPT2`, `ALP1`, `BWV1`, `VPC2`, `FSST`, `VCC2`/`VCD1`/`VFD1`,
  `VRS1`/`VRT1`/`TVR1`, `DML1`, `VSB1` (`VZM1`, `TBI1`/`BSI1`, `TDI1`/`VBD1`,
  `TVC1`, `VCS1`), `VSK1`, and `HCS1`.
- [WAL and durability formats](formats/wal-and-durability.md) covers the `VJW`
  codec family (`VJW1` journal batches, `VJW2` standalone WAL frames) and
  `SMF1` checkpoint manifests.
- [Index formats](formats/indexes.md) covers `VLI2` PGM learned indexes,
  `VVR1` Vamana + RaBitQ-ex vector graphs, and `PGB1`/`BP1S` BP128 Block-Max
  WAND full-text indexes.

## Source map

- [Store codecs and format fixtures](../internal/storeio/) define the byte layouts.
- [Durable tables](../store/durable/) decide when to publish and recover them.
- [Raft storage](../internal/raftstore/) preserves consensus state.
- [Replicated state](../internal/replicatedstate/) validates private rows during recovery.
