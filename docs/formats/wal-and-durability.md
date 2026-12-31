# Chapter 2: Write-Ahead Logging, Recovery Journals, Raft Seglog, and Checkpoints

[Documentation](../README.md) / [Internals and Formats](README.md)

How do VibeDB mutations become durable across local tables, multi-table
transactions, replicated Raft groups, backups, and immutable corpora — and how
does recovery separate a torn trailing write from corruption? Every write path
appends checksummed, length-bounded frames to a dedicated durability file before
acknowledgement, advances metadata exclusively through alternating dual slots or
atomic rename-plus-dirsync fences, and fails closed whenever a
checksum-authenticated record violates framing or semantic invariants.

This chapter specifies the on-disk layouts, integrity rules, durability
barriers, recovery state machines, and hard limits verified at repository
revision `fbc9715d1`. For base Format 0 data pages and root slots, see
[Format 0 on disk](../format.md). For sibling subsystems, see
[Storage leaves](storage-leaves.md), [Indexes](indexes.md),
[Distributed and replication](distributed-and-replication.md), and
[Wire protocols](wire-protocols.md).

> **Note:** Earlier drafts documented `VJW2` (`vjw2_binary_wal.go`), `VGCB`
> (`group_commit_batcher.go`), and `SMF1` (`wal_vjw.go`). All three formats and
> their source files have been removed from the repository and do not exist in
> live code. See [Section 2.11](#211-removed-legacy-formats-and-source-map).

## Contents

- [2.1 Durability architecture and live format inventory](#21-durability-architecture-and-live-format-inventory)
- [2.2 Recovery journal (`VJOURNAL` and `VRED`)](#22-recovery-journal-vjournal-and-vred)
- [2.3 `VJW1` compressed batch body](#23-vjw1-compressed-batch-body)
- [2.4 Recovery state machine, group commit, and recycling](#24-recovery-state-machine-group-commit-and-recycling)
- [2.5 Cross-table transaction decision log (`VTXNMRK` and `VTMR`)](#25-cross-table-transaction-decision-log-vtxnmrk-and-vtmr)
- [2.6 Page materialization undo capsule (`SJMTRL00`, retired)](#26-page-materialization-undo-capsule-sjmtrl00-retired)
- [2.7 Node-wide segmented Raft log (`seglog`) and checkpoints](#27-node-wide-segmented-raft-log-seglog-and-checkpoints)
- [2.8 Replicated-state snapshots (`VDBRSM`, `VDBSNAP`, `UCT1`) and `snapshot` WAL](#28-replicated-state-snapshots-vdbrsm-vdbsnap-uct1-and-snapshot-wal)
- [2.9 Streaming backup (`BKI1`), cluster backups, and PITR (`VPIT`)](#29-streaming-backup-bki1-cluster-backups-and-pitr-vpit)
- [2.10 Corpus disk formats (`VDELTA01`, `VLXS0001`, `VREC0001`, manifest)](#210-corpus-disk-formats-vdelta01-vlxs0001-vrec0001-manifest)
- [2.11 Removed legacy formats and source map](#211-removed-legacy-formats-and-source-map)

---

## 2.1 Durability architecture and live format inventory

VibeDB separates acknowledgement latency from background checkpointing by
isolating each durability domain in its own file or directory. Calling
`fdatasync` or `F_FULLFSYNC` on a dedicated journal flushes only that journal's
dirty pages rather than dragging concurrently staged checkpoint pages into the
commit path.

```text
  Local table commit                 Cross-table commit
  +----------------------------+     +----------------------------+
  | walRing (64 slots, FIFO)   |     | Prepare: VRED kind 4       |
  | -> VJOURNAL / VRED (+VJW1) |     | Commit:  VTXNMRK / VTMR    |
  | -> dataSync / fdatasync    |     | Decide:  replay or discard |
  +----------------------------+     +----------------------------+
               |                                  |
               v                                  v
  In-place page update               Node-wide Raft replication
  +----------------------------+     +----------------------------+
  | SJMTRL00 dual 4 KiB slots  |     | seglog (VDBSMETA/VDBSCATA) |
  | before-image undo capsule  |     | -> VDBSEGH / RecordWave    |
  | -> alternate root publish  |     | -> VDBSIDX / VDBSEGF       |
  +----------------------------+     +----------------------------+
               |                                  |
               v                                  v
  Snapshots & continuous archive     Immutable corpus sidecars
  +----------------------------+     +----------------------------+
  | VDBSNAP / VDBSCHK (+UCT1)  |     | CURRENT / GEN_HWM / JSON   |
  | BKI1, VBCLUSBK, VPIT       |     | VDELTA01, VLXS0001, VREC   |
  +----------------------------+     +----------------------------+
```

All multi-byte integers are **little-endian** unless explicitly marked
**big-endian** (the `internal/clusterbackup` headers use big-endian encoding).
**CRC32C** always uses the Castagnoli polynomial via `internal/crc32c`
(`storeio.PageChecksum`).

| Subsystem | Magic (ASCII) | Hex bytes / LE integer | Endian | Integrity primitive |
| --- | --- | --- | --- | --- |
| Recovery journal header | `VJOURNAL` | `56 4a 4f 55 52 4e 41 4c` | LE | Trailing `[crc32c, ^crc32c]` over `[0, 504)` |
| Recovery journal record | `VRED` | `0x44455256` (`u32` LE) | LE | Trailing `[crc32c, ^crc32c]` over `[0, bodyEnd)` |
| Compressed batch body | `VJW1` | `0x31574a56` (`u32` LE) | LE | Protected by enclosing `VRED` CRC32C pair |
| Decision log header | `VTXNMRK\x00` | `56 54 58 4e 4d 52 4b 00` | LE | Trailing `[crc32c, ^crc32c]` over `[0, 504)` |
| Decision log record | `VTMR` | `0x524d5456` (`u32` LE) | LE | Trailing `[crc32c, ^crc32c]` over `[0, bodyEnd)` |
| Materialization capsule | `SJMTRL00` | `53 4a 4d 54 52 4c 30 30` | LE | `COMMIT00` (`0x303054494d4d4f43`) + `[crc32c, ^crc32c]` |
| Seglog metadata slot | `VDBSMETA` | `56 44 42 53 4d 45 54 41` | LE | HMAC-SHA256 `[4060, 4092)` + CRC32C `[4092, 4096)` |
| Seglog catalog record | `VDBSCATA` | `56 44 42 53 43 41 54 41` | LE | HMAC-SHA256 `[156, 188)` + CRC32C `[188, 192)` |
| Seglog catalog checkpoint | `VDBCATCP` | `56 44 42 43 41 54 43 50` | LE | HMAC-SHA256 (32 B) + CRC32C (4 B) trailer |
| Seglog reserve certificate | `VDBRESER` | `56 44 42 52 45 53 45 52` | LE | HMAC-SHA256 `[92, 124)` + CRC32C `[124, 128)` |
| Seglog segment header | `VDBSEGH\x00` | `56 44 42 53 45 47 48 00` | LE | CRC32C `[124, 128)` |
| Seglog segment footer | `VDBSEGF\x00` | `56 44 42 53 45 47 46 00` | LE | CRC32C `[156, 160)` + HMAC `Auth` + SHA-256 `Hash` |
| Seglog sealed index header | `VDBSIDX\x00` | `56 44 42 53 49 44 58 00` | LE | CRC32C `[60, 64)` + HMAC-SHA256 route/top tags |
| Node checkpoint file | `VDBCKP\x00\x00` | `56 44 42 43 4b 50 00 00` | LE | 96 B header + AEAD ciphertext with 56 B AAD |
| Per-group Raft WAL (legacy) | `VDBRWAL\x00` / `VDBRCUR\x00` / `VDBRREC\x00` | `56 44 42 52 ...` | LE | CRC32C + AES-256-GCM AEAD |
| Replicated state envelope | `VDBRSM\x00\x00` | `56 44 42 52 53 4d 00 00` | LE | Domain-separated SHA-256 (32 B) |
| Snapshot artifact frames | `VDBSNAP\x00`, `VDBSCHK\x00`, `VDBSREL\x00`, `VDBSEND\x00` | `56 44 42 53 ...` | LE | Chained domain-separated SHA-256 digests |
| Snapshot `UCT1` chunk | `UCT1` | `0x31544355` (`u32` LE) | LE | Dual CRC32C inside `UCT1` + outer `VDBSCHK\x00` SHA-256 |
| Streaming backup | `BKI1` | `42 4b 49 31` | LE | Header CRC32C, per-chunk CRC32C, EOF CRC32C |
| Cluster backup certificate | `VBCLUSBK` | `56 42 43 4c 55 53 42 4b` | BE | SHA-256 certificate digest |
| Cluster backup chunk blob | `VBCHKBLB` | `56 42 43 48 4b 42 4c 42` | BE | Header CRC32C `[20, 24)` + raw SHA-256 `[24, 56)` |
| Cluster backup recipe | `VBCHKMNF` | `56 42 43 48 4b 4d 4e 46` | BE | Trailing SHA-256 (32 B) |
| Cluster backup resume | `VBRESUME` | `56 42 52 45 53 55 4d 45` | BE | Trailing SHA-256 (32 B) |
| Cluster consistent sidecar | `VBCONSBK` | `56 42 43 4f 4e 53 42 4b` | BE | Trailing SHA-256 (32 B) |
| Restore staging permit | `VBRSTAGE` | `56 42 52 53 54 41 47 45` | BE | Trailing SHA-256 `[152, 184)` |
| PITR archived WAL segment | `VPIT` | `56 50 49 54` | LE | Chained `PrevSegmentSHA256` + trailing SHA-256 |
| Corpus delta segment | `VDELTA01` | `56 44 45 4c 54 41 30 31` | LE | `BodyXXH64` + `HeaderXXH64` |
| Corpus lexical statistics | `VLXS0001` | `56 4c 58 53 30 30 30 31` | LE | `BodyXXH64` + `HeaderXXH64` |
| Corpus fixed record file | `VREC0001` | `56 52 45 43 30 30 30 31` | LE | `BodyChecksum` (XXH64 over body + zeroed header) |

---

## 2.2 Recovery journal (`VJOURNAL` and `VRED`)

Authoritative sources:
[`internal/storeio/recovery_journal.go`](../../pkg/storeio/recovery_journal.go),
[`internal/storeio/recovery_journal_framing.go`](../../pkg/storeio/recovery_journal_framing.go),
[`internal/storeio/recovery_journal_batch.go`](../../pkg/storeio/recovery_journal_batch.go),
[`internal/storeio/recovery_journal_conditional.go`](../../pkg/storeio/recovery_journal_conditional.go).

A `RecoveryJournal` is a single-writer sibling file dedicated to one table's
durable mutations. Readers never inspect it; visibility stays in canonical
frames until a checkpoint materializes them and recycles the journal head.

### File layout

```text
+------------------+------------------+--------------------------------------+
| Header Slot 0    | Header Slot 1    | Record Region                        |
| 512 B [0, 512)   | 512 B [512,1024) | Capacity bytes [1024, 1024+Capacity) |
+------------------+------------------+--------------------------------------+
  alternating header sectors            sequential VRED records, sector-padded
```

- `RecoveryJournalHeaderSize = 512` bytes; `recoveryJournalHeaderSlots = 2`;
  `recoveryJournalRegionStart = 1024`.
- `RecoveryJournalFormat = 0` (the sole admitted grammar).
- `RecoveryJournalMinSectorSize = 512` bytes (aligned append/damage granule);
  `RecoveryJournalPackedAlignment = 8` bytes (packed journals allow sharing a
  sector because rewritten prefix bytes are identical).
- `RecoveryJournalMaxCapacityBytes = 51563 * 512` (`26,400,256` bytes, ~25.18 MiB)
  for ordinary record regions and individual records read by recovery.
- `ReplicaJournalMaxBytes = (1<<63) - 1024 - 512` bounds cumulative records in
  translated restore files.
- `RecoveryJournalAdaptiveInitialCapacityBytes = 65536` (64 KiB); adaptive
  growth multiplies capacity by `recoveryJournalAdaptiveGrowthFactor = 4`
  (64 KiB -> 256 KiB -> 1 MiB -> `MaxCapacity`).

### Header sector (`512` bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 8 | ASCII | Magic `"VJOURNAL"` |
| 8 | 4 | `u32` | `Format` (must be `0`) |
| 12 | 4 | `u32` | Header size (must be `512`) |
| 16 | 16 | `byte[16]` | `StoreID` (non-zero) |
| 32 | 16 | `byte[16]` | `JournalID` (non-zero) |
| 48 | 4 | `u32` | `PageSize` (valid physical page size) |
| 52 | 4 | `u32` | `SectorSize` (`512` or `8`, `<= PageSize`, divides `PageSize`) |
| 56 | 8 | `u64` | `BaseGeneration` (non-zero) |
| 64 | 8 | `u64` | `BaseSequence` (anchors next expected sequence = `BaseSequence + 1`) |
| 72 | 8 | `u64` | `Capacity` (non-zero, multiple of `SectorSize`) |
| 80 | 8 | `u64` | `RecycleCount` (non-zero, strictly monotonic across recycles/growth) |
| 88 | 4 | `u32` | `flags` (see flag table below) |
| 92 | 8 | `u64` | `MaxCapacity` (adaptive only; must be `0` otherwise) |
| 100 | 8 | `u64` | `InitialCapacity` (adaptive only; must be `0` otherwise) |
| 108 | 32 | `byte[32]` | `ImageProof` (non-zero when `flagImageProof` set; zero otherwise) |
| 140 | 364 | `byte[364]` | Reserved (must be all zero; `[108, 504)` when `flagImageProof` clear) |
| 504 | 4 | `u32` | `checksum`: Castagnoli CRC32C over `[0, 504)` |
| 508 | 4 | `u32` | `^checksum` (bitwise complement) |

Header flag bits at offset `88`:

| Bit | Constant | Meaning / constraint |
| ---: | --- | --- |
| `1 << 0` | `recoveryJournalFlagSealedCapacity` | Immutable exact-size geometry; disables growth |
| `1 << 1` | `recoveryJournalFlagPortableCapacity` | Portable allocation; valid only with bit 0 set |
| `1 << 2` | `recoveryJournalFlagAdaptiveCapacity` | Compact start + geometric growth; mutually exclusive with bits 0 and 1 |
| `1 << 3` | `recoveryJournalFlagImageProof` | Non-zero 32-byte `ImageProof` at `[108, 140)` binding recycled base to publisher checkpoint |
| `1 << 4` | `recoveryJournalFlagExtendedImage` | Must equal `(Capacity > RecoveryJournalMaxCapacityBytes)` |

Any other flag bit, or non-zero reserved bytes, fails decoding with
`ErrRecoveryJournalCorrupt`.

### `VRED` record envelope (`32 B` prefix + body + `8 B` trailer + padding)

```text
  0        4    6    8         16          24       28       32
  +--------+----+----+---------+-----------+--------+--------+--- ... ---+------+------+----------+
  | "VRED" |kind| 0  |sequence |generation | word24 | word28 |  payload  | crc  |^crc  | sentinel |
  +--------+----+----+---------+-----------+--------+--------+--- ... ---+------+------+----------+
  |<---------- 32-byte fixed prefix ---------->|                         |<-- 8 B -->|  padding
```

- `word24` / `word28` depend on `kind`:
  - Standalone (`1`, `2`, `9`): `word24 = keyLen`, `word28 = valueLen`; payload is `key || value`.
  - Batch / delta / compressed / conditional (`3`, `4`, `5`, `7`, `8`): `word24 = entryCount`, `word28 = bodyLen`.
- Trailer: 4-byte LE CRC32C over `[0, bodyEnd)` followed by its 4-byte LE bitwise complement `^checksum`.
- Padding sentinel (`sealRecoveryRecordTail`): when remaining sector padding has
  at least 8 bytes, the first 8 bytes after the trailer hold
  `^(generation ^ (uint64(checksum)<<32 | uint64(^checksum)))` (avoiding
  full-sector zeroing on small OLTP commits). Sub-8-byte remainders (such as
  packed 8-byte alignment) are zeroed.

### Record kinds

| Wire kind | Constant | Scope | Payload format |
| ---: | --- | --- | --- |
| 1 | `RecoveryRecordKindPut` | Top-level or batch entry | Raw `key` and `value` |
| 2 | `RecoveryRecordKindDelete` | Top-level or batch entry | Raw `key` (value may be empty) |
| 3 | `RecoveryRecordKindBatch` | Top-level | `entryCount` framed entries (12 B header each), single generation, strictly increasing unique keys |
| 4 | `RecoveryRecordKindConditionalBatch` | Top-level | 32 B `RecoveryConditionalHeader` + framed entries (only kinds 1, 2, 6 allowed) |
| 5 | `RecoveryRecordKindDeltaBatch` | Top-level | `entryCount` framed entries spanning consecutive generations ending at `generation` |
| 6 | `RecoveryRecordKindStampedPut` | Batch entry only | Value prefixed by 12 B `RowStamp` (`i64 Wall`, `i32 Logical` LE; nonzero, non-negative) + non-empty row |
| 7 | `recoveryRecordKindCompressedBatch` | Wire only -> kind 3 | `VJW1` front-coded LZ4 body ([Section 2.3](#23-vjw1-compressed-batch-body)) |
| 8 | `recoveryRecordKindCompressedDeltaBatch` | Wire only -> kind 5 | `VJW1` front-coded LZ4 body ([Section 2.3](#23-vjw1-compressed-batch-body)) |
| 9 | `RecoveryRecordKindFieldDelta` | Top-level or batch entry | `[op:1B][zigzag uvarint operand][fieldKeyLen:1B][fieldKey]` (`op`: `0=AddInt64`, `1=SetInt64`; `fieldKey` is `"col":`, 3..255 B) |

Batch entry header (`RecoveryBatchEntryHeaderSize = 12` bytes, LE):
`kind (u16)` + `reserved (u16, 0)` + `keyLen (u32)` + `valueLen (u32)`.

Conditional batch prefix (`RecoveryConditionalHeaderSize = 32` bytes, LE):
`MarkerID ([16]byte)` + `MarkerEpoch (u64)` + `TxnID (u64)`. All three fields
must be non-zero.

One unrecycled journal window is strictly homogeneous: either **atomic** (kinds
1, 2, 3, 4, 7, 9) or **delta** (kinds 5, 8), never mixed.

---

## 2.3 `VJW1` compressed batch body

Authoritative sources:
[`internal/storeio/vjw1_journal_codec.go`](../../pkg/storeio/vjw1_journal_codec.go)
(shared wire primitives in `github.com/thesyncim/vibecodec/vjw1`).

`VJW1` compresses batch bodies inside the standard `VRED` wire envelope (wire
kinds `7` and `8`). Decoding maps kind `7` back to logical
`RecoveryRecordKindBatch` (`3`) and kind `8` back to
`RecoveryRecordKindDeltaBatch` (`5`), so replay callers see identical semantics.
The shared Castagnoli helper `vjw1.Checksum` delegates to `PageChecksum`.

### `VJW1` header (`16` bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | `u32` | Magic `0x31574a56` (`"VJW1"`) |
| 4 | 4 | `u32` | `rawLen` (uncompressed front-coded stream length; `0 < rawLen <= RecoveryJournalMaxCapacityBytes`) |
| 8 | 4 | `u32` | `arenaLen` (key reconstruction arena length; `<= RecoveryJournalMaxCapacityBytes`) |
| 12 | 4 | `u32` | Reserved flags (must be `0`) |
| 16 | `bodyLen-16` | `byte[]` | Raw LZ4 block (`0 < len(compData) < rawLen` strictly enforced) |

### Front-coded entry stream

Each of `entryCount` entries encodes:

1. `entryKind`: `u8` (validated against the logical batch kind's allowed subset).
2. `shared`: unsigned LEB128 varint (prefix bytes shared with the previous key, computed via 8-byte-strided `vjw1.CommonPrefix`; must be `0` for entry 0).
3. `suffixLen`: unsigned LEB128 varint.
4. `valueLen`: unsigned LEB128 varint.
5. `suffix`: `suffixLen` bytes (if `shared == 0`, key aliases `rawBuf` directly with zero arena usage).
6. `value`: `valueLen` bytes.

### Compression admission rules and cache bounds

The zero-copy direct encoder `encodeVJWBatchRecordInto` emits a `VJW1` record
**only** when all hold:

- `len(entries) >= vjwBatchMinCompressEntries` (`1`),
- `uncompressedPadded > int(sectorSize)`,
- `uncompressedPadded >= vjwBatchMinCompressBytes` (`2048` bytes; skips LZ4
  probing on small OLTP batches and packed 8-byte-aligned journals),
- `lz4.Compressor.CompressBlock` produces `0 < n < rawLen`, and
- the sector-padded compressed record is strictly smaller than `uncompressedPadded`.

The `*lz4.Compressor` instance is lazily owned by `RecoveryJournal` so retained
memory stays bounded across GC cycles.

### Fail-closed validation

- `sequence == 0`, `generation == 0`, `entryCount == 0`, or non-zero `src[6:8]`
  on a checksum-valid record returns a hard semantic error.
- `entryCount > rawLen / 5` is rejected before decompression (every entry needs
  at least 1 B kind + 3 varint bytes + 1 B key).
- For kind `8` (delta batch), `generation < entryCount` is a hard semantic error.
- On a checksum mismatch, if `recoveryStandaloneLayoutAuthenticated(src)` holds,
  recovery fails closed rather than treating the sector as a truncatable tail.
- `lz4.UncompressBlock` must return exactly `rawLen` bytes, decode must consume
  every byte of `rawBuf`, and reconstructed shared-key bytes must equal
  `arenaLen`.

---

## 2.4 Recovery state machine, group commit, and recycling

Authoritative sources:
[`internal/storeio/recovery_journal_replay.go`](../../pkg/storeio/recovery_journal_replay.go),
[`internal/storeio/recovery_journal_sync.go`](../../pkg/storeio/recovery_journal_sync.go),
[`store/durable/store_file_wal_ring.go`](../../store/durable/store_file_wal_ring.go),
[`store/durable/store_file_group_commit.go`](../../store/durable/store_file_group_commit.go),
[`store/durable/store_file_journal_recycle.go`](../../store/durable/store_file_journal_recycle.go),
[`store/durable/store_file_recovery_floor.go`](../../store/durable/store_file_recovery_floor.go).

### Header selection and pairing

`OpenRecoveryJournal` reads both 512-byte header slots and selects the
semantically valid slot with the highest `RecycleCount`. A checksum-invalid torn
slot may be ignored so recovery falls back to the peer slot; however, a
checksum-authenticated slot (`recoveryJournalHeaderAuthenticated`) with bad
fields **fails closed** with `ErrRecoveryJournalCorrupt` so recovery never
resurrects an older header and hides acknowledged records. Pairing checks
`StoreID`, `JournalID`, `PageSize` (`ErrRecoveryJournalIdentity`,
`ErrRecoveryJournalGeometry`), and refuses journals whose `BaseGeneration`
exceeds the store root (`ErrRecoveryJournalEpoch`).

### Torn-tail vs corruption rules (`scanTail` / `Replay`)

`walkRecords` drives both `scanTail` (at open) and `Replay` so both agree on
every accepted record and the exact truncation boundary:

| Condition at `cursor` | Error class | Action |
| --- | --- | --- |
| `BaseSequence == ^uint64(0)` (exhausted) | Clean stop | Treat live window as empty; do not scan stale bytes |
| All 40 probe bytes at region start are `0` | Clean stop | Empty journal |
| Non-`VRED` magic and NOT checksum-authenticated current layout | `errRecoveryTailMagic` (truncatable) | Stop; set append cursor to `cursor` |
| Short record, overrun length, bad CRC/complement, or unexpected non-zero sequence | `errRecoveryJournalTruncatableTail` | Stop; set append cursor to `cursor` |
| Non-`VRED` magic or unknown kind WITH valid CRC+complement | Semantic (`ErrRecoveryJournalRecord`) | Fail closed; abort open/replay |
| Checksum-valid framing error, unsorted non-delta batch, invalid field-delta/stamp, mixed atomic/delta family, or invalid conditional chain | Semantic (`ErrRecoveryJournalRecord`) | Fail closed; abort open/replay |

### Buffering, group commit, and fsync barriers

- Each SQL connection owns one direct write request. Its key and operands
  remain valid through queueing, promotion and durable completion. The
  leader signals after its last access. The submitting connection consumes
  the result and clears the request before another statement can use it.
- The general SQL write queue borrows a VibeMem waiter only for followers.
  A cancellation can withdraw a queued turn. Once another writer has taken
  that turn, its owner waits for the completion signal before returning the
  waiter. Contended database locks share the same bounded idle list. Only
  cooperative cancellation flags need a polling timer.
- File UPDATE and DELETE borrow one database workspace under the writer
  lock. Nested writes get separate storage. RETURNING copies its rows to the
  connection before the workspace is cleared. Database close releases the
  idle lease.
- On unindexed compact leaves wider than 256 rows, batched integer updates
  publish a shared slot with the pending records. The low hash byte is only
  a hint. Reads and folds compare full keys, and updates to one key in a
  wave run in submission order. Indexed leaves keep stable posting slots.
  The journal records one final value per changed key. When a record no
  longer fits, the writer can grow or recycle the journal and resolve the
  request again before publishing. The direct batch API accepts more than
  256 requests on repeated keys. It checks larger batches before staging
  and declines the entire wave if it exceeds 256 distinct keys.
- Each checkpoint worker drops borrowed page, dictionary and row references
  after the last merged key lookup. Replacement-only merges can keep the
  key stream and decode one stored column at a time. The first two output
  images in a wave can borrow disjoint writer pages. The writer copies each
  image into its transaction in order, and detaches the pages before the
  next wave or on exit, including a failed checkpoint.
- `RecoveryJournal` optionally coalesces sequential appends in a 64 KiB buffer
  (`recoveryJournalWriteBufSize = 65536`). A flush error stays sticky until
  `Recycle` drops the affected window.
- In `store/durable`, `walRing` provides 64 preallocated lock-free-encoded slots
  (`walRingSize = 64`, inline `keyBuf` 64 B, `docBuf` 512 B, `typedBuf` 16 cols)
  drained in strict FIFO enqueue order by a single wave leader.
- `groupCommitMaxBatch = 256` bounds synchronous writers coalesced into one
  journal batch and sync fence. `syncDurationEWMA` packs `(WALSyncMethod, nanos)`
  into a single `atomic.Uint64` (alpha `1/4` on sharp upward steps, `1/8` in
  steady state) to tune hold/wait windows for both `F_FULLFSYNC` (`groupCommitBurstHold = 500 µs`,
  `groupCommitBurstWait = 450 µs`) and fast `fsync`/`fdatasync`
  (`25 µs` hold, `15 µs` wait, `3 µs` quiet gap).
- The journal group owns one condition variable. Waiters recheck their
  tickets under the group lock after a sync, recycle or failure. A ticket
  captured by a sync waits for that sync's outcome even if a later deposit
  fails. Close drains the registered writers before releasing the journal.
- `Sync(powerSafe)` uses `dataSync` (`F_FULLFSYNC`-class) when `powerSafe` is
  true and ordinary `fdatasync` otherwise.
- `GrowCapacity` reserves space (`pageio.PreallocateExact` on Linux), zeros
  newly allocated blocks once (`zeroNewSpace`) so subsequent record syncs do not
  commit unwritten-extent metadata, writes the alternate header slot, and syncs.
- `ShrinkCapacity` refuses non-empty or sealed journals, writes and syncs the
  smaller header **before** calling `Truncate`.
- `Recycle` updates `BaseGeneration` and `BaseSequence = nextSequence - 1` in
  the alternate header slot without zeroing stale record bytes (the new
  `BaseSequence` invalidates them). Variants: `RecycleResolved` (proves aborted
  conditionals via resolver before writing), `RecycleCertifiedPrefix` (for
  checkpoint-group certificates), `RecycleForClose` (compacts adaptive capacity
  down to `max(SectorSize, 4096)`), and `OrderRecycleBeforeBatch` (uses
  `F_BARRIERFSYNC` on Darwin when the root is already durable).
- `effectiveRecoveryFloor` clamps extent reclamation to
  `min(current, fallbackRoot, exactRootRecoveryFloor, readerFloor)` so
  `ftruncate` and extent reuse never outpace selectable recovery roots or active
  readers.

---

## 2.5 Cross-table transaction decision log (`VTXNMRK` and `VTMR`)

Authoritative sources:
[`internal/storeio/txn_marker.go`](../../pkg/storeio/txn_marker.go),
[`internal/storeio/txn_marker_framing.go`](../../pkg/storeio/txn_marker.go).

`txn.vtm` is a database-scoped sibling log recording commit decisions and
table retirements for cross-table transactions whose prepare records live in
per-table `VRED` kind-4 entries. Like `VJOURNAL`, it uses two alternating
512-byte header slots (`txnMarkerRegionStart = 1024`), a preallocated record
region (`txnMarkerDefaultCapacityBytes = 1 MiB`,
`TxnMarkerMaxCapacityBytes = 16 MiB`), 16 KiB optional write coalescing
(`txnMarkerWriteBufSize`), and parent-directory fsync fencing on creation.

The journal and transaction marker share capacity errors with
`vibekit/txnmarker`. If the host cannot prove physical allocation for a
strictly sealed file, callers can use `errors.Is` to detect both
`ErrSealedCapacityMismatch` and `ErrStrictAllocationUnsupported` in the
same error. No additional error wrapper is needed at the storage boundary.

### Header sector (`512` bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 8 | ASCII | Magic `"VTXNMRK\x00"` |
| 8 | 4 | `u32` | `Format` (must be `0`) |
| 12 | 4 | `u32` | Header size (must be `512`) |
| 16 | 16 | `byte[16]` | `MarkerID` (non-zero) |
| 32 | 8 | `u64` | `Epoch` (non-zero) |
| 40 | 8 | `u64` | `BaseSequence` |
| 48 | 8 | `u64` | `Capacity` (non-zero, `<= 16 MiB`, multiple of 512) |
| 56 | 8 | `u64` | `RecycleCount` (non-zero) |
| 64 | 4 | `u32` | `flags`: bit 0 = sealed capacity, bit 1 = portable capacity (requires bit 0) |
| 68 | 436 | `byte[436]` | Reserved (must be all zero) |
| 504 | 4 | `u32` | `checksum`: Castagnoli CRC32C over `[0, 504)` |
| 508 | 4 | `u32` | `^checksum` |

### `VTMR` record layout (`32 B` prefix + body + `8 B` trailer, 512 B padded)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | `u32` | Magic `0x524d5456` (`"VTMR"`) |
| 4 | 2 | `u16` | `Kind`: `1=TxnMarkerRecordKindDecision`, `2=TxnMarkerRecordKindRetirement` |
| 6 | 2 | `u16` | Reserved (must be `0`) |
| 8 | 8 | `u64` | `Sequence` (DCSN, strictly monotonic from `BaseSequence + 1`) |
| 16 | 8 | `u64` | Kind 1: `TxnID` (non-zero). Kind 2: `StoreID[0:8]` |
| 24 | 4 / 8 | `u32` / `byte[8]` | Kind 1: `targetCount` (`1..TxnMarkerMaxTables=64`). Kind 2: `StoreID[8:16]` |
| 28 | 4 | `u32` | Kind 1: reserved (`0`). Kind 2: part of `StoreID` |
| 32 | `targetCount*40` | `TxnTableRef[]` | Kind 1 only: `StoreID (16 B)` + `JournalID (16 B)` + `PreparedGeneration (u64 LE)` |
| `bodyEnd` | 8 | `[u32;2]` | `[crc32c, ^crc32c]` over `[0, bodyEnd)`; remaining sector padding zeroed |

Duplicate `StoreID` or `JournalID` entries within a single decision record are
rejected. If a checksum-invalid or unknown-kind record matches an authenticated
retirement or decision layout (`txnMarkerRecordHasAuthenticatedKnownLayout`),
open fails closed with `ErrTxnMarkerRecord` instead of truncating.

---

## 2.6 Page materialization undo capsule (`SJMTRL00`, retired)

Status: **Retired** (`internal/storeio/materialization_journal.go` and
`internal/storeio/materialization_recovery.go` deleted; writes use the
copy-on-write path unconditionally, and the two 4,096-byte prefix slots remain
reserved in [`pkg/storeio/free_log.go`](../../pkg/storeio/free_log.go)
to preserve format-0 `DataStart`).

The materialization journal protects in-place updates of canonical pages without
creating read-visible delta chains. It consists of two fixed **4096-byte**
capsules (`MaterializationJournalSize = 4096`).

### Writer protocol and recovery rules

1. Build checksum-valid after-images in memory and capture complete before-image
   damage-granule sectors (`SectorSize >= 512`). If changed spans exceed one
   capsule (`MaxTargets = 6`, `MaxPatches = 7`, `MaxData = 3584`), fall back to
   copy-on-write.
2. Write the older 4096-byte slot and sync it.
3. Positional-write only the captured after-image sectors, publish
   `TargetGeneration` as the alternate root, then sync both together.
4. Retain both capsules; clear a failed capsule only after full rollback and
   root invalidation cross separate durability fences.

On recovery, select the newest checksum-valid capsule:
- `root.Generation < TargetGeneration`: new root tore; restore before-image
  sectors after verifying `ContextChecksum` (bytes outside patches match).
- `root.Generation == TargetGeneration`: verify every target's 96-bit
  `AfterPatchDigest` before accepting the root.
- `root.Generation > TargetGeneration`: capsule is stale; do not touch extents.

### Capsule header (`112` bytes, little-endian)

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 8 | ASCII | Magic `"SJMTRL00"` |
| 8 | 4 | `u32` | Version (`DevelopmentFormatVersion`) |
| 12 | 4 | `u32` | Slot size (`4096`) |
| 16 | 8 | `u64` | Commit tag `0x303054494d4d4f43` (`"COMMIT00"`) |
| 24 | 8 | `u64` | `^commitTag` |
| 32 | 16 | `byte[16]` | `StoreID` |
| 48 | 8 | `u64` | `Sequence` (monotonic) |
| 56 | 8 | `u64` | `^Sequence` |
| 64 | 8 | `u64` | `TargetGeneration` |
| 72 | 8 | `u64` | `^TargetGeneration` |
| 80 | 4 | `u32` | `PageSize` |
| 84 | 2 | `u16` | `targetCount` (`1..6`) |
| 86 | 2 | `u16` | `patchCount` (`1..7`) |
| 88 | 4 | `u32` | `targetOffset` (`112`) |
| 92 | 4 | `u32` | `patchOffset` (`112 + targetCount*56`) |
| 96 | 4 | `u32` | `dataOffset` (`patchOffset + patchCount*16`) |
| 100 | 4 | `u32` | `dataLength` |
| 104 | 4 | `u32` | Flags (`0`) |
| 108 | 4 | `u32` | `SectorSize` (`>= 512`) |
| 4088 | 8 | `[u32;2]` | `[crc32c, ^crc32c]` trailer |

Each **target record** (56 B) stores `PageRef` (32 B), `BeforeChecksum` (4 B),
`ContextChecksum` (4 B), `AfterPatchDigest` (12 B, truncated SHA-256),
`firstPatch` (u16), and `patchCount` (u16). Each **patch record** (16 B) stores
`Target` (u16), `len(Data)` (u16), `Offset` (u32), `dataCursor` (u32), and
reserved bytes.

---

## 2.7 Node-wide segmented Raft log (`seglog`) and checkpoints

Authoritative sources:
[`internal/raftstore/seglog/format.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/format.go),
[`internal/raftstore/seglog/metadata.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/metadata.go),
[`internal/raftstore/seglog/catalog_checkpoint.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/catalog_checkpoint.go),
[`internal/raftstore/seglog/sealed_index.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/sealed_index.go),
[`internal/raftstore/seglog/reserve.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/reserve.go),
[`internal/raftstore/seglog/engine_append.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/engine_append.go),
[`internal/raftstore/seglog/engine_recovery.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/engine_recovery.go),
[`internal/raftstore/node_store.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/node_store.go),
[`internal/raftstore/node_store_checkpoint.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/node_store_checkpoint.go).

All Raft groups on a node share one authenticated segmented log under `log/`,
with per-group snapshot checkpoints under `checkpoints/` and node metadata in
`NODEMETA` (`VDBNODE\x00`). Every seglog control record carries both a
**CRC32C** and an **HMAC-SHA256** under the node's 32-byte auth key; every
header carries `canonicalFormatMarker = 1` at offset `[8, 10)` and its byte size
at `[10, 12)`.

### Metadata file (`VDBSMETA` dual slots + `VDBSCATA` ring)

```text
  0           4096        8192      16384                             1589248
  +-----------+-----------+---------+---------------------------------+
  | Slot 0    | Slot 1    | (gap)   | Circular Catalog Ring           |
  | 4096 B    | 4096 B    | 8192 B  | 8192 records x 192 B = 1.5 MiB  |
  +-----------+-----------+---------+---------------------------------+
```

- **Metadata slot (`4096` B, magic `"VDBSMETA"`):** `[0, 184)` envelope,
  `Generation`, `LogID`, `CatalogTail`/`CatalogHash`, `CheckpointID`/tail/hash,
  and anchor; `[184, 264)` active segment descriptor; `[264, 376)` optional
  pending descriptor (`flags & 1`); `[376, 440)` two 32 B reserve descriptors;
  `[440, 496)` previous checkpoint descriptor; `[496, 504)` reclaim phase,
  `RetiredCount`, and `RetiredReserveMask`; `[504, 3832)` up to 32 retired
  segment descriptors (104 B each); `[3832, 3868)` `RetiredCheckpointCount` and
  zeros; `[3868, 4060)` up to 4 retired checkpoint descriptors (48 B each);
  `[4060, 4092)` HMAC-SHA256; `[4092, 4096)` CRC32C.
- **Catalog record (`192` B, magic `"VDBSCATA"`):** `kind` (`1=catalogSeal`,
  `2=catalogAnchor`) at byte 10, `Generation`, `PreviousTail`, `PreviousHash`,
  segment or anchor fields, HMAC-SHA256 `[156, 188)`, CRC32C `[188, 192)`.
  Catalog checkpoints (`VDBCATCP`, 176 B header + 96 B/segment + group
  summaries + 36 B trailer of HMAC-SHA256 + CRC32C) trigger at
  `catalogCheckpointSoftRecords = 2048` and cap replay at
  `catalogCheckpointHardRecords = 4096`.

### Segment file (`segment-<hex32>.dat`)

```text
  +--------------------+--------------------+----------------+----------------+--------------------+
  | Identity Header    | Reserve Cert       | Wave Frames    | Sealed Index   | Segment Footer     |
  | VDBSEGH\x00 128 B  | VDBRESER 128 B     | RecordWave ... | VDBSIDX\x00    | VDBSEGF\x00 160 B  |
  +--------------------+--------------------+----------------+----------------+--------------------+
  |<---- segmentHeaderBytes = 256 B ------->|
```

- **Segment identity (`128` B, `"VDBSEGH\x00"`):** `ID`, `Generation`,
  `PreviousID`, `PreviousHash` (32 B), `LogID` (16 B), `FileID` (16 B),
  `Capacity` (`256 <= cap < 4 GiB`), CRC32C `[124, 128)`.
- **Reserve certificate (`128` B, `"VDBRESER"`):** `kind = 1` at `[12, 16)`,
  `LogID`, `FileID`, `Capacity`, HMAC-SHA256 `[92, 124)`, CRC32C `[124, 128)`.
  Preallocated with `KEEP_SIZE`; Linux warns never to `ftruncate` even to the
  same logical EOF because it drops reservation beyond EOF.
- **Wave frame (`40` B header + body, max `MaximumWaveBytes = 64 MiB`):**

| Offset | Length | Type | Field |
| ---: | ---: | --- | --- |
| 0 | 4 | `u32` | Total frame length (`72 <= total <= 64 MiB`) |
| 4 | 2 | `u16` | `RecordWave` (`3`) |
| 6 | 2 | `u16` | `canonicalFormatMarker` (`1`) |
| 8 | 8 | `u64` | Strictly monotonic wave `sequence` |
| 16 | 16 | `byte[16]` | Collision-resistant `WaveID` (idempotency key) |
| 32 | 4 | `u32` | Payload CRC32C over `frame[40:]` |
| 36 | 4 | `u32` | Header CRC32C over `frame[0:36]` |

  `PersistWave` writes one frame and calls `syncActiveData` (`unix.Fdatasync` on
  Linux) before returning; any write or sync error poisons the handle so recovery
  re-evaluates the wave by `WaveID` and payload digest (`ErrWaveConflict` if an
  ID is reused with different bytes).
- **Sealed index (`VDBSIDX\x00`, `64` B header, max `64 MiB`):** regions are
  header, retry-state table + compact group-run directory, optional summaries,
  fixed 40 B route descriptors (16 B HMAC tag, `sealedDefaultBlockEntries = 256`),
  and route payloads (max `16 KiB`/block).
- **Segment footer (`160` B, `"VDBSEGF\x00"`):** `ID`, `Generation`, `Records`,
  `DataBytes`, `Auth` (32 B HMAC), `Hash` (32 B chain SHA-256), `IndexOffset`,
  `IndexBytes`, `Events`, CRC32C `[156, 160)`.

### Active-segment torn-tail recovery

During `Engine.rebuild`, `inspectWaveHeader` checks length, `RecordWave`, format
marker, and header CRC32C. On header or payload failure, recovery truncates to
`off` **only** when `!pendingSeal`, `off >= sealMarker`, and `isTornActiveTail`
proves no valid wave frame with `seq > e.sequence` appears later within
`maxRecordBytes + 64 KiB` (`~64.06 MiB`). After truncation,
`restoreActiveAllocation` re-establishes physical reservation before calling
`syncData` to make the recovered prefix durable.

### Node defaults, checkpoint files, and legacy per-group WAL

- Defaults in `node_store.go`: `DefaultNodeSegmentBytes = 24 MiB`,
  `DefaultNodeMaxSegmentEvents = 65536`, `DefaultNodeReclaimMinSegments = 2`,
  `DefaultNodeRecentWaves = 4096`, `DefaultNodeReaderSlots = 32`,
  `DefaultNodeMaxGroups = 4096`, `MaxReadySeries = 16`.
- **Node checkpoints (`VDBCKP\x00\x00`):** 96-byte header (`magic`, version `1`,
  `group`, `index`, `term`, 32 B plaintext SHA-256 `digest`, 12 B `nonce`,
  `u32 ciphertextLen`) followed by AEAD ciphertext authenticated with 56 B AAD
  (`logID || group || index || term || id`). Published via `.tmp` write, file
  sync, `os.Rename`, and directory sync.
- **Node data extents:** 32 KiB target (`nodeDataExtentBytes`), optional LZ4
  prefixed by `nodeExtentMagic = {0x00, 'V', 'Z', '4'}` (`nodeExtentCodecRaw = 0`,
  `nodeExtentCodecLZ4 = 1`).
- **Legacy per-group Raft WAL:** `header.go`, `record.go`, `family_codec.go`,
  and `generation_codec.go` use `VDBRWAL\x00`, `VDBRCUR\x00`, `VDBRREC\x00`,
  `VDBRFAM\x00`, `VDBRGEN\x00`, and `VDBRKEEP`, ordered on Darwin via
  `F_BARRIERFSYNC` and on Linux via `unix.Fdatasync` before updating the
  alternate current slot and calling `File.Sync`.

---

## 2.8 Replicated-state snapshots (`VDBRSM`, `VDBSNAP`, `UCT1`) and `snapshot` WAL

Authoritative sources:
[`internal/replicatedstate/state_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/state_codec.go),
[`internal/replicatedstate/snapshot_artifact.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_artifact.go),
[`internal/replicatedstate/snapshot_artifact_writer.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_artifact_writer.go),
[`internal/replicatedstate/snapshot_artifact_reader.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_artifact_reader.go),
[`internal/replicatedstate/snapshot_uct1.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_uct1.go),
[`snapshot/wal.go`](../../snapshot/wal.go).

### Replicated state envelope (`VDBRSM\x00\x00`)

`state_codec.go` persists `State` under format version `2` with magic
`"VDBRSM\x00\x00"` and a trailing 32-byte domain-separated SHA-256
(`"vibedb/replicated-state/state-checksum\x00"`). Header sizes grow strictly by
feature suffix (`424`, `464`, `504`, `528`, `560`, `624`, `672`, `680`, `688`
bytes) to retain compatibility across transaction, request-ledger, execution-pin,
placement, fence, refusal, session, and reclaim-floor extensions.

### Streaming snapshot artifact (`VDBSNAP\x00` .. `VDBSEND\x00`)

A snapshot artifact is a hash-chained stream of four record types (all LE,
format version `1`, domain-separated SHA-256 trailers):

| Record | Magic | Fixed header | Trailing digest | Key fields |
| --- | --- | ---: | --- | --- |
| Header | `VDBSNAP\x00` | 64 B | 32 B (`headerDomain`) | `total`, `stateLen`, `userNameLen`, `bundleFlag`, `targetChunkBytes` (default `4 MiB`, min `4 KiB`), `chunkLimit`, optional relation manifest |
| Chunk | `VDBSCHK\x00` | 96 B | 32 B (`chunkDomain`) | `chunkSeq`, `collection` (`1=System`, `2=User`, `3=Capture`), `flags`, `relationID`, `rows`, `payloadBytes`, `uncompressedBytes`, `previousDigest` (32 B) |
| Relation cert | `VDBSREL\x00` | 128 B total | 32 B at `[96, 128)` | Multi-relation bundles only: `relationID`, `kind`, `rows`, `ImageDigest` (32 B), `previousDigest` (32 B) |
| Footer | `VDBSEND\x00` | 240 B total | 32 B at `[208, 240)` | `chunks`, `systemRows`, `userRows`, `captureRows`, `payloadBytes`, `totalBytes`, `lastChunkDigest`, `headerDigest`, `imageDigest`, `captureImageDigest` |

Chunk compression flags (byte 25): `0` = raw `(u32 keyLen, u32 valLen, key, val)`
rows, `1` = LZ4 block (`snapshotArtifactChunkFlagLZ4`), `2` = **`UCT1`**
2-column MDL-racing container (`snapshotArtifactChunkFlagUCT1`, racing `CTR1`,
`XCR1`, and raw with dual CRC32C).

### `snapshot` package WAL framing

[`snapshot/wal.go`](../../snapshot/wal.go) records incremental native
recovery-journal records against an immutable snapshot base (`Position` formatted
as `<base>` or `<base>.<hexEnd>.<hexDigest>`). Each frame carries a 50-byte
header (`walHeader = 8 + 32 + 8 + 2`): `size (u32 LE)`, `^size (u32 LE)`,
predecessor `Digest (32 B)`, target offset (`u64 LE`, `0` for grouped entries),
and entry count (`u16 LE`). Maximum frame size is
`walHeader + 255 + RecoveryJournalMaxCapacityBytes + 32`.

---

## 2.9 Streaming backup (`BKI1`), cluster backups, and PITR (`VPIT`)

Authoritative sources:
[`internal/backupimage/stream.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/backupimage/stream.go),
[`internal/clusterbackup/certificate.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/certificate.go),
[`internal/clusterbackup/chunks.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/chunks.go),
[`internal/clusterbackup/consistent.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/consistent.go),
[`internal/clusterbackup/staging_root.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/staging_root.go),
[`internal/pitr/codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pitr/codec.go).

### Streaming backup (`BKI1`, little-endian)

- **Stream header (`24` B):** `"BKI1"`, version `1`, reserved `0`, `chunkShift`
  (`u16`, `12..22`, i.e., `4 KiB..4 MiB`, default `16` = `64 KiB`), `rawTotal`
  (`u64`), reserved `0` (`u32`), CRC32C over `[0, 20)`.
- **Chunk frame:** `12` B header (`rawLen u32`, `storedLen u32`, `flags u8`
  where bit 0 = LZ4, 3 zero pad bytes) + payload + 4 B CRC32C over header +
  payload. Compression is auto-skipped unless strictly smaller.
- **EOF trailer (`36` B):** 12 zero bytes (sentinel chunk header) + `chunks u64`
  + `rawBytes u64` + `totalRawCRC u32` + CRC32C over first 32 B.

### Cluster backup repository (big-endian)

| Artifact | Magic | Header | Integrity | Key bounds / notes |
| --- | --- | ---: | --- | --- |
| Certificate | `VBCLUSBK` | 224 B fixed prefix | SHA-256 digest | Binds catalog cut, group cuts, and incremental `ChainProvenance` |
| Chunk blob (v2) | `VBCHKBLB` | 56 B | CRC32C `[20, 24)` over `[0,20) \|\| [24,)` + `rawSHA256 [24, 56)` | Default `64 KiB`, range `4 KiB..4 MiB`; bit 0 = LZ4 |
| Chunk recipe (v1) | `VBCHKMNF` | 96 B + 40 B/entry | Trailing SHA-256 (32 B) | Max `32 MiB`; flag bit 0 = flat parent reference |
| Resume checkpoint (v1) | `VBRESUME` | 136 B | Trailing SHA-256 (32 B) | Max `32 MiB`; records completed group recipes |
| Consistent sidecar | `VBCONSBK` | Header + cuts | Trailing SHA-256 (32 B) | Binds cluster-wide HLC `SnapshotTimestamp` |
| Restore staging permit | `VBRSTAGE` | 184 B fixed | SHA-256 `[152, 184)` | Non-serving staging fence; rejects source cluster reuse |

### PITR archived WAL segments (`VPIT`, little-endian)

`internal/pitr` writes hash-chained, LZ4-compressible delta-varint WAL segments
(`DefaultOutputSegmentBytes = 32 MiB`, `DefaultMaxDecompressedSize = 64 MiB`).

| Offset | Length | Type | Field / constraint |
| ---: | ---: | --- | --- |
| 0 | 4 | ASCII | Magic `"VPIT"` |
| 4 | 1 | `u8` | Version `1` |
| 5 | 1 | `u8` | Compression (`0=None`, `1=LZ4`; auto-falls back to `0` if not smaller) |
| 6 | 2 | `u16` | Reserved (`0`) |
| 8 | 8 | `u64` | `SegmentID` |
| 16 | 8 | `u64` | `FirstLSN` |
| 24 | 8 | `u64` | `LastLSN` |
| 32 | 8 | `i64` | `MinTimestamp` (Unix nanos) |
| 40 | 8 | `i64` | `MaxTimestamp` (Unix nanos) |
| 48 | 32 | `byte[32]` | `PrevSegmentSHA256` (chains continuity across archived segments) |
| 80 | 4 | `u32` | `RecordCount` |
| 84 | 4 | `u32` | `PayloadLen` |
| 88 | 4 | `u32` | `UncompressedLen` |
| 92 | `PayloadLen` | `byte[]` | Delta-varint records (`lsnDelta`, zigzag `tsDelta`, `kind`, `keyLen`, `valLen`, `key`, `val`) |
| `92+PayloadLen` | 32 | `byte[32]` | SHA-256 over `[0, 92+PayloadLen)` |

Record kinds: `1=RecordPut`, `2=RecordDelete`, `3=RecordGap` (marks Raft log
indexes evicted before archival). LSNs must be strictly contiguous within each
segment (`ErrLSNGap` on gaps).

---

## 2.10 Corpus disk formats (`VDELTA01`, `VLXS0001`, `VREC0001`, manifest)

Authoritative sources:
[`corpus/delta/format.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/delta/format.go),
[`corpus/lexstats/format.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/lexstats/format.go),
[`corpus/recfile/format.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/recfile/format.go),
[`corpus/manifest/schema.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/manifest/schema.go).

All three binary corpus sidecars use **little-endian** encoding and **XXH64**
(`github.com/cespare/xxhash/v2`) checksums.

### `VDELTA01` incremental delta segment (`256` B header, 64 B aligned)

Five optional sections indexed by `Sections[0..4]` (`Offset u64`, `Length u64`):
`0=ShadowBitmap` (bitset capped at `1<<20` u64 words = 8 MiB), `1=Docs` (40 B
`DeltaDocRecordSize`), `2=Postings` (24 B term dict entries), `3=Vectors`
(`QuantNone=0`, `QuantFloat32=1`, `QuantSQ8=2`), `4=ShadowedDF` (12 B entries).
Header carries `Version=1`, `Flags` (bits 0..4 for section presence), `BaseGen`,
`DeltaSeq`, `MinOrdinal`, `DocCount`, `TombstoneCount`, `VectorCount`,
`VectorDim`, `QuantKind`, `SourceTagLen` (`0..64`), `TotalTokens`, `FileSize`,
`BodyXXH64` `[72, 80)`, `HeaderXXH64` `[80, 88)` (zeroed while hashing),
64 B UTF-8 `SourceTag`, and 5 section descriptors at `[160, 240)`.

### `VLXS0001` lexical statistics sidecar (`256` B header, 64 KiB aligned)

Two optional sections (`0=TermStats`, 16 B records; `1=TermDict`, 16 B entries),
flags bits 0..2 (`HasTermStats`, `HasTermDict`, `DenseTermIDs`). Header stores
`BaseGen`, `DeltaSeq`, `LiveDocCount`, `LiveTotalDocLen`, `VocabSize`,
`BaseDocCount`, `ShadowedBaseDocCount`, `LiveDeltaDocCount`, `FileSize`,
`BodyXXH64` `[88, 96)`, `HeaderXXH64` `[96, 104)`, `AvgDocLenBits` (IEEE-754),
`MaxDF`, and section descriptors at `[128, 160)`.

### `VREC0001` fixed-width record sidecar (`64` B header)

Stores `RecordSize` (`1..65536`), `KeyOffset`/`KeyLen`, `Count`, `SchemaTag`,
`BodyChecksum` `[32, 40)` (XXH64 over body bytes followed by canonical header
with `[32, 40)` zeroed), and `Flags` (`KeyOrderBytes=0`, `KeyOrderUint32LE=1`,
`KeyOrderUint64LE=2`, `FlagAllowDuplicateKeys=1<<8`).

### Corpus manifest directory (`corpus/manifest`)

Immutable JSON generation files (`MANIFEST-<gen>.json`, `SchemaVersion = 1`,
`DefaultMaxManifestBytes = 16 MiB`, `MaxAllowedManifestBytes = 64 MiB`) pin
artifacts, deltas, and sidecars by lowercase SHA-256 hex digest and exact byte
length. Atomic publication updates `CURRENT` (canonical base-10 generation +
`"\n"`, max `128` B) and maintains `GEN_HWM` so generations never roll back.
Exclusive lock: `.manifest.lock`; staging: `staging/`; reader pins: `pins/`;
`.tmp-*` residue is swept on `Open`.

---

## 2.11 Removed legacy formats and source map

### Removed legacy formats

| Magic | Former file | Status |
| --- | --- | --- |
| `VJW2` | `internal/storeio/vjw2_binary_wal.go` | Removed; zero references in Go source |
| `VGCB` | `store/durable/group_commit_batcher.go` | Removed; zero references in Go source |
| `SMF1` | `store/durable/wal_vjw.go` | Removed; zero references in Go source |

### Source map

| Component | Repository path | Primary symbols |
| --- | --- | --- |
| `VJW1` shared primitives | `github.com/thesyncim/vibecodec/vjw1` | `BatchMagic`, `Checksum`, `CommonPrefix` |
| `VJW1` batch codec | [`internal/storeio/vjw1_journal_codec.go`](../../pkg/storeio/vjw1_journal_codec.go) | `encodeVJWBatchRecordInto`, `decodeRecoveryCompressedBatchRecord` |
| Recovery journal header & `VRED` | [`internal/storeio/recovery_journal_framing.go`](../../pkg/storeio/recovery_journal_framing.go) | `EncodeRecoveryJournalHeader`, `DecodeRecoveryJournalHeader`, `EncodeRecoveryRecord`, `DecodeRecoveryRecord`, `AppendRecoveryFieldDeltaValue` |
| Recovery journal lifecycle & scan | [`internal/storeio/recovery_journal.go`](../../pkg/storeio/recovery_journal.go), [`internal/storeio/recovery_journal_replay.go`](../../pkg/storeio/recovery_journal_replay.go), [`internal/storeio/recovery_journal_sync.go`](../../pkg/storeio/recovery_journal_sync.go) | `CreateRecoveryJournal`, `RecoveryJournal.Replay`, `RecoveryJournal.GrowCapacity`, `RecoveryJournal.ShrinkCapacity`, `RecoveryJournal.Recycle`, `RecoveryJournal.RecycleResolved`, `RecoveryJournal.RecycleCertifiedPrefix` |
| Batch & conditional records | [`internal/storeio/recovery_journal_batch.go`](../../pkg/storeio/recovery_journal_batch.go), [`internal/storeio/recovery_journal_conditional.go`](../../pkg/storeio/recovery_journal_conditional.go) | `RecoveryBatchPlan`, `RecoveryConditionalHeader` |
| Durable WAL ring & group commit | [`store/durable/store_file_wal_ring.go`](../../store/durable/store_file_wal_ring.go), [`store/durable/store_file_group_commit.go`](../../store/durable/store_file_group_commit.go), [`store/durable/store_file_journal_recycle.go`](../../store/durable/store_file_journal_recycle.go), [`store/durable/store_file_recovery_floor.go`](../../store/durable/store_file_recovery_floor.go) | `walRing`, `syncDurationEWMA`, `groupCommitMaxBatch`, `recycleRecoveryJournalLocked`, `effectiveRecoveryFloor` |
| Decision log (`VTXNMRK\x00`/`VTMR`) | [`internal/storeio/txn_marker.go`](../../pkg/storeio/txn_marker.go), [`internal/storeio/txn_marker_framing.go`](../../pkg/storeio/txn_marker.go) | `TxnMarker`, `TxnTableRef`, `EncodeTxnMarkerHeader`, `DecodeTxnMarkerHeader`, `decodeTxnMarkerInto` |
| Undo capsule (`SJMTRL00`) | `internal/storeio/materialization_journal.go` (deleted; slots reserved in [`free_log.go`](../../pkg/storeio/free_log.go)) | Retired; `MaterializationJournalSize` |
| Raft `seglog` | [`internal/raftstore/seglog/format.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/format.go), [`metadata.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/metadata.go), [`catalog_checkpoint.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/catalog_checkpoint.go), [`sealed_index.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/sealed_index.go), [`reserve.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/reserve.go), [`engine_append.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/engine_append.go), [`engine_recovery.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/seglog/engine_recovery.go) | `Engine.PersistWave`, `marshalSegmentHeaderInto`, `marshalSegmentFooterInto`, `marshalMetadataSlot`, `marshalCatalogRecord`, `marshalSealedIndexHeader`, `verifyPhysicalReserve`, `isTornActiveTail` |
| Node store & checkpoints | [`internal/raftstore/node_store.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/node_store.go), [`node_store_checkpoint.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/node_store_checkpoint.go), [`node_sequencer.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/node_sequencer.go), [`ready_sync_darwin.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/ready_sync_darwin.go), [`ready_sync_linux.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftstore/ready_sync_linux.go) | `NodeStore`, `Submission`, `publishCheckpointPinnedKey`, `syncReadyRecord` |
| Replicated snapshots & `UCT1` | [`internal/replicatedstate/state_codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/state_codec.go), [`snapshot_artifact.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_artifact.go), [`snapshot_artifact_writer.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_artifact_writer.go), [`snapshot_artifact_reader.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_artifact_reader.go), [`snapshot_uct1.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/snapshot_uct1.go) | `WriteSnapshotArtifact`, `EncodeSnapshotChunkUCT1`, `DecodeSnapshotChunkUCT1Into` |
| Snapshot WAL | [`snapshot/wal.go`](../../snapshot/wal.go) | `Position`, `ParsePosition`, `validWALTarget` |
| Streaming backup (`BKI1`) | [`internal/backupimage/stream.go`](https://github.com/thesyncim/vibecodec/blob/v0.3.0/backupimage/stream.go) | `Codec`, `EncodeChunkInto`, `DecodeChunkInto`, `EncodeAllInto` |
| Cluster backup | [`internal/clusterbackup/certificate.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/certificate.go), [`chunks.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/chunks.go), [`consistent.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/consistent.go), [`staging_root.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/clusterbackup/staging_root.go) | `Certificate`, `ChunkRecipe`, `ConsistentCertificate`, `RestoreStagingPermit` |
| PITR archive (`VPIT`) | [`internal/pitr/codec.go`](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/pitr/codec.go) | `SegmentEncoder`, `SegmentDecoder`, `WALRecord` |
| Corpus formats | [`corpus/delta/format.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/delta/format.go), [`corpus/lexstats/format.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/lexstats/format.go), [`corpus/recfile/format.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/recfile/format.go), [`corpus/manifest/schema.go`](https://github.com/thesyncim/vibedb-corpus/blob/main/manifest/schema.go) | `Header`, `GenerationManifest`, `ArtifactRef`, `DeltaRef`, `SidecarRef` |
