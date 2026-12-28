# Promotion downtime and throughput measurements

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

This note records measurements of client-visible downtime, catch-up latency,
replay memory, and split-retention overhead across
[online promotion](online-promotion.md), since a cluster acquires ownership
before its SQL listeners accept writes.

## Measure client downtime

Install `psql` and point `VIBEDB_PHYSICAL_TEST_SHARD_BINARY` at the matching
shard binary. In `BenchmarkPromotionContinuous`, `active-us` ends when
ownership transfers, whereas `first-write-us` extends through opening a new
connection and acknowledging an insert.

The medians below (milliseconds elapsed from the last acknowledged source
write) come from three paired runs of `BenchmarkPromotionContinuous` against
`e70eb23e9` on an Apple M4 Max (macOS, three processes, `GOMAXPROCS=6`),
reversing run order on the second pair and starting a fresh cluster per
sample; these local numbers do not establish a latency bound:

| Workload | Ownership active before | Active after | First RF3 write before | First RF3 write after |
| --- | ---: | ---: | ---: | ---: |
| One table | 62.1 | 62.0 | 105.5 | 106.5 |
| Two tables, one receiving updates | 65.2 | 62.0 | 117.6 | 123.7 |
| Atomic updates to both tables | 64.1 | 70.0 | 115.3 | 108.7 |

All 18 runs acknowledged the first client attempt. Faster mirror sync alone
did not consistently reduce client downtime: median time to first write fell
for atomic two-table updates and rose for the other two workloads.

Cold provisioning reuses verified catalog and directory data, writes manifests
via generated encoders, and reads bounded metadata directly on Linux and
macOS. One 10,000-row `BenchmarkPromotionOnline` iteration per build timed
with `/usr/bin/time -l` measured:

| Metric | Before | After |
| --- | ---: | ---: |
| Total time | 5.52 s | 4.55 s |
| Cutover without serving | 27.96 ms | 30.01 ms |
| Go allocations | 19,306 | 17,173 |
| Cumulative allocated bytes | 19,555,472 | 17,377,312 |
| Maximum resident set size | 61.45 MiB | 62.47 MiB |
| macOS peak memory footprint | 34.41 MiB | 34.83 MiB |

Allocation counts cover only the timed benchmark, while memory peaks include
fixture setup and the test runner (process totals, not cluster totals). Peak
RSS increased by 1.02 MiB; remaining overhead sits in certificate generation,
schema and manifest decoding, and page-cache metadata. The cold benchmark
finishes before the cluster serves traffic, whereas the continuous samples
include local disk syncs and launching a new `psql` process; neither captures
cross-host latency.

## Columnar writes

Running `BenchmarkPromotionContinuous/columnar` with `-benchtime=3x -benchmem`
on an Apple M4 Max (Go 1.27, `GOMAXPROCS=2`) with a 10 ms writer sleep between
commits caught up three fresh local clusters across 126, 131, and 130 commits
in two rounds each, all keeping the original seed:

| From last source acknowledgement to | Mean |
| --- | ---: |
| RF3 ownership activation | 64.795 ms |
| First acknowledged RF3 insert over a new connection | 123.360 ms |

Every first insert succeeded on its first attempt and read back the final
source value; client downtime ranged from 111.057 to 133.346 ms. Including the
writer and test harness, the full workload averaged 5.505 s, 36,173,538
allocated bytes, and 40,888 allocations (compare
[cold supervisor costs](../benchmarks/README.md#promotion-and-ownership-recovery)
separately).

## Mirror catch-up

With eight pending commits on an Apple M4 Max, five iterations of
`BenchmarkJournalCatchUp` measured 41.3 ms and 171 allocations per batch via
`Next`, versus 6.35 ms and 99 allocations via `CatchUp` (covering mirror
download and sync, excluding Raft apply).

## First insert into an empty row table

Opening a live cursor now materializes files for empty row tables prior to
copying the seed. Previously, the first insert replaced the seed on every run;
it now appends to the original seed on every run, while one-off snapshots
without a cursor still leave empty tables unmaterialized:

| Median per operation | Before (386db4e57) | With empty row stores in the seed |
| --- | ---: | ---: |
| Insert and mirror | 154.1 ms | 14.0 ms |
| Allocations | 2,271 | 122 |
| Heap bytes allocated | 5,400,602 | 57,904 |
| Insert and mirror including seed | 246.7 ms | 183.8 ms |
| Allocations including seed | 4,328 | 3,158 |
| Heap bytes allocated including seed | 5,719,690 | 5,414,261 |

`BenchmarkRowFirstInsertMirror` uses the same single-table primary-key setup
as the columnar benchmark below; totals include creating and copying files
even for tables that never subsequently receive an insert.

## First insert into an empty columnar table

Running `BenchmarkColumnarFirstInsertMirror` in `./snapshot` with
`-benchmem -benchtime=3x -count=3 -cpu=2` starts each iteration with a fresh
local table and loopback TLS mirror. The tail interval starts after both
cursors open, while the combined interval includes opening them and copying
the seed; both stop once the mirror reaches the publisher's position and
exclude RF3 downtime:

| Median of three runs on Apple M4 Max | Before (04bd8e946) | With empty stores in the seed |
| --- | ---: | ---: |
| Insert and mirror | 149.7 ms | 14.0 ms |
| Allocations for insert and mirror | 2,272 | 171 |
| Bytes allocated for insert and mirror | 8,203,450 | 118,469 |
| Including seed | 274.7 ms | 193.9 ms |
| Allocations including seed | 4,346 | 3,217 |
| Bytes allocated including seed | 8,568,880 | 8,022,869 |

The prior publisher replaced the seed on every first insert, whereas the
updated publisher kept it on every run; setup still dominates total
allocations, and tables that remain empty now pay extra startup cost.

### Memory during startup

Synchronous row and columnar tables preallocate capacity for eight pending
parent updates, growing the workspace on demand before publication up to the
configured limit and retaining that capacity for reuse. In a separate
comparison against `eb968cb5a` (medians of three interleaved five-iteration
runs, two Go processors), seed plus first insert allocated 6.34 MB instead of
8.04 MB with nearly unchanged allocation counts (3,210 vs. 3,212) and medians
of 195.7 ms vs. 193.1 ms (measuring cumulative temporary allocations, not peak
RSS).

### Journal replay memory

Each active replay borrows a 64 KiB read buffer plus space for 16 batch
entries (nested callbacks and concurrent scans borrow separate buffers),
reusing descriptors for the scan duration while allocating extra descriptors
for larger batches and optionally retaining one record buffer up to 4 MiB
(small replays leave no read buffer attached to the table). Those savings
apply to opening and replaying existing files; measure
[live-publisher recovery](live-snapshots.md#reconnect-after-a-source-crash)
separately from seed creation and steady-state writes.

On an Apple M4 Max (`-cpu=2`), the 16-commit retained-window benchmark
measured 1.44 MB and 312 allocations per catalog open, down from 2.23 MB and
434 allocations at `590ef0266`. Across two interleaved 20-open runs, latency
averaged 2.00–2.52 ms per open after the change versus 2.61–2.63 ms before
(cumulative heap allocation during recovery, excluding setup, SQL startup, and
teardown).

## Inserts that span journal batches

`BenchmarkColumnarMultiBatchMirror` inserts 129 new rows per statement into a
columnar table with a numeric primary key and short text value, timing SQL
execution and both cursor steps over loopback TLS (excluding statement
construction, cursor setup, and RF3 provisioning):

| Median per statement | Before (1894bc8c3) | Staged insert |
| --- | ---: | ---: |
| Time | 93.2 ms | 32.9 ms |
| Allocated bytes | 2,541,896 | 274,245 |
| Allocations | 1,723 | 454 |
| Replacement seeds | 1 | 0 |

Three interleaved runs used `-benchtime=3x -benchmem -cpu=2` on an Apple M4
Max; these short runs fit within one physical leaf, though a structural split
can still force a replacement seed.

## Journal frame processing

The publisher verifies row framing and key order while scanning the encoded
journal—retaining only the previous key—and the receiver decodes into spare
output-slice capacity (larger cuts may grow both buffers).
`BenchmarkJournalImageBatches` in `./internal/storeio` processes three records
per operation with warmed buffers; publishing reads the local journal while
receiving starts from memory, excluding network, SQL, and durability syncs:

| Rows per record | Operation | Before (e76cb3a0d) | After | Heap bytes before → after |
| ---: | --- | ---: | ---: | ---: |
| 1 | Publish | 652 ns | 489 ns | 0 → 0 |
| 1 | Decode | 186 ns | 155 ns | 0 → 0 |
| 64 | Publish | 4.03 µs | 1.62 µs | 12,288 → 0 |
| 64 | Decode | 3.22 µs | 1.56 µs | 12,288 → 0 |
| 256 | Publish | 14.19 µs | 5.15 µs | 49,152 → 0 |
| 256 | Decode | 12.37 µs | 6.12 µs | 49,152 → 0 |

Medians of three interleaved runs on an Apple M4 Max (`-cpu=2 -benchtime=300ms -benchmem`)
measured zero allocations after warmup across all six cases (the larger cases
previously allocated three times each); storage recovery tests ran
concurrently, adding host contention to timings.

## Replicating a single columnar update

The benchmarks below update one row and wait for the local publisher and
loopback TLS mirror to sync: `BenchmarkColumnarPreparedStream` prepares the
statement once and keeps one response open after warmup;
`BenchmarkColumnarPreparedPoll` uses the same prepared update and requests a
finite response per cut (isolating polling cost with SQL preparation fixed);
and `BenchmarkColumnarIncrementalMirror` submits SQL text and polls over HTTPS
per cut:

| Per update | Before (f98c5b5a1) | After |
| --- | ---: | ---: |
| Prepared stream, bytes allocated | 182,380 | 1,986 |
| Prepared stream, allocations | 25 | 10 |
| Prepared stream, time | 18.36 ms | 17.72 ms |
| Polling, bytes allocated | 197,322 | 20,295 |
| Polling, allocations | 168 | 153 |
| Polling, time | 18.58 ms | 18.65 ms |

Medians of three paired runs on an Apple M4 Max (`-cpu=2 -benchtime=50x -benchmem`,
storage tests running concurrently) overlapped in latency and wrote 714.4 WAL
bytes per update on both builds; short runs include first-use queue-slot
initialization amortized over longer runs (heap traffic, not RSS).

Cache-backed writes now start with at most eight page descriptors per queue
slot (growing on demand up to the page limit and retaining capacity), and
columnar leaf merges reuse key arrays and encoder buffers across tables
(larger writes or pool misses can still allocate). A longer pair of 500
prepared updates averaged 24,466 bytes and 22 allocations per update before
versus 1,072 bytes and 8 allocations after, both emitting 696.5 WAL bytes per
update on the same loopback TLS connection.

### Prepared columnar point updates

Simple primary-key updates read the current columnar row directly, reuse
connection assignment scratch, and borrow a 512-byte journal-encoding buffer
(larger rows may allocate and drop excess capacity after the batch):

| Per prepared update | Before (0186c1f2f) | With direct lookup |
| --- | ---: | ---: |
| Heap bytes | 1,068 | 349 |
| Reported allocations | 8 | 0 |
| Time | 12.24 ms | 12.20 ms |
| WAL bytes | 696.5 | 696.5 |

Medians of three paired runs of `BenchmarkColumnarPreparedStream` on an Apple
M4 Max (`-cpu=2 -benchtime=500x -benchmem`, overlapping latencies). Because Go
truncates fractional allocations per operation downward, the remaining 349 B
reflects occasional heap traffic.

### Reusing columnar publication state

Synchronous single-table columnar updates publish synced journal generations
into one of two reusable slots. Direct readers pin an epoch before reading the
slot while writers check active epochs and snapshot leases under the
publication gate, falling back to immutable slab allocations while readers are
active (physical checkpoints still publish their own roots via the durability
queue):

| Prepared TLS stream | Before (8e066b802) | With slot reuse and borrowed selections |
| --- | ---: | ---: |
| Heap per update | 312 B | 29 B |
| Time per update | 12.41 ms | 12.52 ms |
| WAL per update | 675.6 B | 675.6 B |

Medians of three runs per build on an Apple M4 Max (`BenchmarkColumnarPreparedStream -cpu=2 -benchtime=500x -benchmem`)
without concurrent snapshots overlapped in latency; pool misses and buffer
growth can still allocate despite zero rounded allocs/op.

### Cold columnar batches

`BenchmarkColdColumnarBatch` measures a pool miss before any schema or rows
load, dropping from 8,304 B and two allocations to 112 B and one allocation on
the same machine. Full scans and point lookups no longer preallocate 4,096
selection indices; filtering operators lend their own vector, clearing the
reference on reset or when decoding the next stripe.

### Cold columnar table creation

Opening a table defers allocating the 2,048-entry row overlay directory until
the first write needing it (sharing one mapping with overlay records and arena
on mapped-capable platforms), and small synchronous columnar tables start with
eight retired-page slots instead of 1,024 (expanding before publication when
readers pin older pages, leaving the retirement limit unchanged):

| Per table | Before (ed38ca6ee) | After |
| --- | ---: | ---: |
| Heap bytes allocated | 1,772,124 | 1,486,562 |
| Allocations | 162 | 162 |
| Initial retired-page slots | 1,024 | 8 |
| Create and close | 19.47 ms | 18.55 ms |

Medians of three runs of `BenchmarkColumnarColdCreate` on an Apple M4 Max
(`-cpu=2 -benchtime=10x -benchmem`): Go heap traffic fell 16%, excluding mapped
pages, RSS, and full RF3 bootstrap cost.

### Transferring a changed snapshot object

When a split cannot be expressed in the journal and forces a new base, a
publisher holding the mirror's prior object compares both versions in 64 KiB
blocks and ships separate changed spans (even within one sector) for the
mirror to apply privately and verify by digest:

| 1 MiB input | Wire bytes before | Wire bytes after | Encode before | Encode after |
| --- | ---: | ---: | ---: | ---: |
| Two edits per page | 134,156 | 6,668 | 70.1 µs | 72.4 µs |
| Two isolated edits | 38 | 38 | 65.9 µs | 65.7 µs |
| Entire file changed | 1,048,780 | 1,048,780 | 62.2 µs | 61.9 µs |
| Entire file appended | 1,048,780 | 1,048,780 | 35.2 µs | 34.4 µs |

Medians of three paired runs against `d2f09bd99` on an Apple M4 Max
(`BenchmarkSnapshotDelta -cpu=2 -benchtime=300ms -benchmem`); the first case
mutates bytes 0 and 511 of every 4 KiB page. Pooled headers reduced all four
cases from one reported allocation to zero (though the page case still
averaged 26 B/op). Measurements cover memory buffers only—excluding disk, TLS,
and replay—and two-span encodings may add one write on the receiver.

### Checking one multi-table decision during replay

Replay readers cache one decoded decision while traversing tables within a
verified WAL frame, still verifying store, journal, and prepared generation
for each participant, replacing the cache on a new decision, and invalidating
it at each frame boundary even when the buffer address repeats. Scratch holds
at most 64 participant tuples (2,560 bytes) regardless of frame count:

| Tables | Before | After | Heap bytes before → after | Allocations before → after |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 82.76 ns | 58.59 ns | 0 → 0 | 0 → 0 |
| 16 | 3.93 µs | 419 ns | 10,240 → 0 | 16 → 0 |
| 64 | 111.85 µs | 2.87 µs | 172,032 → 0 | 64 → 0 |

Medians of three paired runs of `BenchmarkImageDecision` against `fe77c949a`
on an Apple M4 Max (`-cpu=2 -benchtime=300ms -benchmem`); frames with
interleaved decisions may re-decode, and timings exclude row decoding, I/O,
and replication.

### Crossing a columnar leaf split

`BenchmarkColumnarSplitMirror` mirrors 4,096 compact rows and then times a
single-row insert forcing a split, publication, and loopback TLS mirror sync
(excluding setup and SQL construction):

| Per split | Before (3ab5c02bf) | With journal continuity |
| --- | ---: | ---: |
| New seeds | 1 | 0 |
| Time | 135.30 ms | 36.23 ms |
| Heap bytes | 6,438,762 | 3,763,701 |
| Allocations | 2,028 | 353 |

Medians of three paired runs on an Apple M4 Max (`-cpu=2`, three fixtures per
run) include the physical split and exclude RF3 cutover;
[retention limits](online-promotion.md#before-you-start) still apply.
Separate restore tests cover an 8,193-row stream and mirrors restarting after
2,048 or 4,096 synced rows.

### Catching up after several splits

`BenchmarkColumnarSplitBacklog` syncs 512 rows, inserts 8,192 rows across 16
unpolled statements, and times one publisher poll plus one loopback TLS mirror
poll (excluding the inserts and split-time range retention):

| Per catch-up | Before (afc626ae5) | With multiple retained ranges |
| --- | ---: | ---: |
| New seeds | 1 | 0 |
| Time | 128.74 ms | 10.77 ms |
| Heap bytes | 3,438,760 | 1,339,317 |
| Allocations | 1,970 | 128 |

Medians of three paired runs on an Apple M4 Max (`-cpu=2`, three fixtures per
run) cover mirror catch-up only; the [voter test](promotion-voters.md)
exercises activation and coordinator loss separately.

### Split backlog larger than the retention memory budget

`BenchmarkColumnarSplitSpill` inserts 8,704 rows (each with a 160-byte text
field) across 17 statements before polling once, timing SQL execution, split
retention, and loopback TLS mirror sync (excluding query construction, initial
seeding, and restore):

| Per backlog | Before (1d8e1ef44) | With disk spill |
| --- | ---: | ---: |
| New seeds | 1 | 0 |
| Time | 1,116 ms | 987 ms |
| Heap bytes allocated | 54,034,058 | 51,163,221 |
| Allocations | 5,806 | 3,685 |

Medians of three paired runs on an Apple M4 Max (`-cpu=2`, three fixtures per
run) count all heap allocation traffic during the timed window; the
[retention budget](online-promotion.md#before-you-start) covers only stored
journal ranges and their descriptors.

### Heap traffic during columnar splits

Batch splits copy unchanged cells directly from the decoded leaf and share
adjacent identical byte values of at least 16 bytes during encoding without
changing the durable format:

| Workload | Version | Median time | Heap bytes allocated | Allocations |
| --- | --- | ---: | ---: | ---: |
| Single split and sync | d48bb2e7b | 36.5 ms | 3,721,672 | 318 |
| Single split and sync | Typed splits | 33.9 ms | 2,384,480 | 198 |
| Wide backlog and sync | d48bb2e7b | 983 ms | 46,759,482 | 3,436 |
| Wide backlog and sync | Typed splits | 940 ms | 23,776,128 | 3,174 |

Three paired runs on the same machine (`-cpu=2`, three fixtures per run) kept
the seed on every run and lowered cumulative heap traffic by 36% and 49% (not
peak RAM); timings overlapped under concurrent tests, with the slowest typed
backlog taking 1.47 s:

```sh
GOEXPERIMENT=simd go test ./snapshot -cpu=2 -run '^$' \
  -bench '^BenchmarkColumnarSplit(Spill|Mirror)$' -benchmem -benchtime=3x -count=3
```

### Publisher frame memory

For payloads of 64 KiB or more, the publisher hashes and writes borrowed
journal bytes directly—writing header, payload, and digest in order and
syncing once prior to cursor acknowledgment (short tails discard on reopen;
complete frames with bad checksums halt recovery)—while mirrors stream
oversized frames straight into their WAL:

| Benchmark | Version | Time | Heap bytes allocated | Allocations |
| --- | --- | ---: | ---: | ---: |
| ColumnarSplitBacklog | 3a25d4c3b | 17.5 ms | 1,355,872 | 129 |
| ColumnarSplitBacklog | Direct write | 12.7 ms | 940,805 | 128 |
| ColumnarSplitSpill | 3a25d4c3b | 1,017 ms | 23,340,245 | 3,108 |
| ColumnarSplitSpill | Direct write | 991 ms | 22,345,184 | 3,171 |

Same paired setup filtered to `^BenchmarkColumnarSplit(Backlog|Spill)$`
(backlog times publication and mirror sync only; spill also times SQL writes).
No run replaced the seed; backlog heap traffic dropped 31%, while spill runs
varied heavily under concurrent tests without a consistent allocation-count or
latency win.

### Multi-table decisions after a split

`BenchmarkSplitBindings` verifies one original decision and updates the last
participant's generation and checksum in a private frame, measuring medians of
52 ns (two tables) and 1.55 µs (64 tables) across three runs on an Apple M4
Max (`-cpu=2`), both at 0 B/op and 0 allocs/op (excluding journal reads,
prepare translation, WAL sync, and transfer). `TestColumnarSplitTransactionMirror`
verifies restoration after one or both participants split.

## Oversized multi-table cuts

`TestPackedMultiJournalCut` writes 256 updates with repetitive 48 KiB values
to each of two journals (25,427,968 bytes total), packing them into one
134,201-byte WAL frame and verifying byte-identical restores and final values
per key; incompressible cuts instead use
[direct WAL streaming](live-snapshots.md#oversized-cuts). `BenchmarkImagePack`
copies, packs, and decodes a repetitive 1 MiB input in memory in 158 µs and
4,838 stored bytes per entry (median of three runs, Apple M4 Max, `-cpu=2`;
initial buffers/pooling contributed 307–400 B/op though rounded allocs/op hit
zero, excluding storage and network).

### Mixed journal contents

Pairing one pseudorandom journal with one repetitive journal,
`TestPackedMultiJournalCut` replayed the same 25,427,968 bytes in either table
order—producing a 12,781,161-byte frame random-first and 12,781,160 bytes
reversed—and matched both restored files and final change-reader values.
`BenchmarkJournalOverflowPack` read, verified, and packed 994,816 bytes of
mostly zero-filled records into a reusable buffer in 393 µs (5,316 output
bytes, 0 B/op, 0 allocs/op over three warm runs on Apple M4 Max, `-cpu=2`;
records over 64 KiB may need extra read scratch). In three paired runs,
`BenchmarkImagePack` held steady at 151 µs before and after.

### Packed replay across columnar splits

With roughly 128 KiB left in a reusable frame where incoming records would
previously have triggered a new seed, `BenchmarkPackedSplitReplay` checks,
translates, and packs records across split boundaries:

| Retention | Journal bytes | Frame bytes added | Median time | Warm heap traffic |
| --- | ---: | ---: | ---: | ---: |
| Memory | 597,504 | 3,255 | 106 µs | 0 B/op, 0 allocs/op |
| Disk spill | 1,789,440 | 9,434 | 318 µs | 0 B/op, 0 allocs/op |

Three runs on an Apple M4 Max (`-cpu=2`) used repeated 48 KiB values alongside
an already-packed sibling entry (excluding spill creation, scratch warmup, WAL
sync, and network transfer; larger records or cold pools may allocate).
`TestPackedSplitReplay` verifies decoded journals and decisions against
ordinary replay and rejects damaged retention.

### Committing to two columnar tables

`BenchmarkColumnarPairCommit` runs two parameterized inserts (one per table)
in a single durable local SQL transaction, timing execution and commit after
warmup (medians of three 25-transaction runs, Apple M4 Max, `-cpu=2`):

| Commit path | Time | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Separate table writes at 82054ced7 | 20.24 ms | 167,626 | 129 |
| Shared decision at bf5e6b989 (paired rerun) | 10.24 ms | 22,746 | 83 |
| Reused SQL scratch, batch handles and flush workers | 9.76 ms | 2,561 | 9 |

Isolating `Commit` alone with an untouched columnar table added to the catalog
measured **10.49 ms and 1,660 B/op** across three 300-transaction runs (0
rounded allocs/op, though immutable publication states and growing column
buffers still allocate heap; snapshots can pin replaced states):

```sh
go test ./sql/driver -run '^$' -bench '^BenchmarkColumnarPairCommit$' -benchmem -cpu 2 -benchtime 25x -count=3
go test ./sql/driver -run '^$' -bench '^BenchmarkColumnarCommitOnly$' -benchmem -cpu 2 -benchtime 300x -count=3
```

Extending fixed-width leaves directly for ordered inserts trimmed three
paired 300-commit medians from 1,691 to 1,476 B/op and 9.56 to 9.37 ms
(overlapping ranges; interior updates and variable-width columns still run
the general merge, and both rebuild and verify the encoded leaf). Unlike the
older separate-write path (which could expose partial transactions on
failure), the shared path syncs every prepare before writing the decision;
timings reflect storage latency and exclude replication.

### Publishing an oversized cut

`BenchmarkPublisherGroup` writes two prebuilt 12.5 MiB buffers to a local WAL
(including truncation, staging, hashing, and sync; excluding source capture,
packing, and lock acquisition). Medians of three five-iteration warm runs on
an Apple M4 Max (`-cpu=2`):

| Path | Time | B/op | Allocations/op | Temporary disk |
| --- | ---: | ---: | ---: | ---: |
| Stage then copy | 34.41 ms | 680 | 9 | 25 MiB |
| Direct | 24.85 ms | 0 | 0 | None |

Direct capture hashes entries under writer locks (writer latency and source
buffer rebuild costs are excluded). `TestJournalCursorSpool` checks both
encodings from durable tables, and `TestDirectGroupRecovery` interrupts frames
between entries and injects short and excess writes.

`BenchmarkDirectSplitCapture` runs both passes over two columnar tables with
4,608 inserts each followed by two shared transactions, averaging 224 µs,
0 B/op, and 0 allocs/op across 100 warm iterations on an Apple M4 Max
(`-cpu=2`), forcing the overflow path on a smaller cut and verifying parity
with ordinary encoding (excluding the initial pack attempt, WAL writes, sync,
and transfer).

### Receiving an oversized cut

`TestPackedMultiJournalCut/both-random` streams two incompressible journals
through a loopback TLS mirror, verifying both the change reader and byte-exact
restored files; `TestJournalCursorSpool` drives publisher capture from two
durable tables, and `TestOversizedWALRecovery` injects interrupted reads,
checksum corruption, and a torn tail write.

### Replaying alternating journals

Restore keeps up to four destination files open in its private directory,
syncing each before eviction or publication (failed restores discard the
directory; source commit sync cadence is unchanged).
`BenchmarkAlternatingJournalReplay` replays 32 synthetic 512-byte writes
alternating between two journals, including destination syncs and excluding
database open (medians of three paired five-iteration runs, Apple M4 Max,
`-cpu=2`):

| Physical replay | Time | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Reopen on every switch | 197.03 ms | 19,233 | 201 |
| Keep both journals open | 10.40 ms | 2,673 | 21 |

`TestAlternatingJournalReplay` also verifies patches across nine journals to
cover eviction and reopening.

### Replaying an oversized cut

`BenchmarkLargeJournalReplay` applies two synthetic 12.5 MiB raw appends to
existing files (including destination syncs, excluding database open and
logical recovery; medians of three five-iteration runs per build, Apple M4
Max, `-cpu=2`):

| Physical replay | Time | B/op | Allocations/op | Temporary frame |
| --- | ---: | ---: | ---: | ---: |
| 5f471c78c | 40.11 ms | 68,259 | 30 | 25 MiB |
| Private copy with inline verification | 27.74 ms | 15,817 | 24 | None |

`BenchmarkOversizedWALRead` times both verification passes across a 25 MiB
frame using reusable buffers (excluding row decoding and callbacks; checksum
list retains ~13 KiB), yielding a 63.99 ms median with 0 B/op and 0 allocs/op
across three runs of three warm iterations on the same machine (file-backed
pages excluded from heap counters).

### Resuming a change reader

Without a matching promotion checkpoint, a fresh reader verifies every byte
from the base snapshot to the requested cursor using one 64 KiB block, reading
marker headers and skipping row decoding for already-applied rows before
publishing marker and cursor together. `BenchmarkJournalHistoryCold` builds a
reader per iteration over an open file holding two synthetic journal entries
(medians of three alternating 10-iteration runs, Apple M4 Max, `-cpu=2`; open,
manifest lookup, and new-row delivery excluded):

| Applied history | Before (548eec309) | Single pass | B/op before → after | Allocations/op before → after |
| --- | ---: | ---: | ---: | ---: |
| 2 MiB | 1.67 ms | 1.19 ms | 2,106,057 → 7,368 | 3 → 1 |
| 26 MiB | 52.69 ms | 16.46 ms | 13,719,945 → 7,368 | 6 → 1 |

The single remaining allocation is the reader struct (B/op amortizes scratch
pool fill across ten iterations; concurrent load pushed the slowest single-pass
2 MiB run to 16.94 ms). With a saved
[promotion checkpoint](online-promotion.md#resume-an-interrupted-online-promotion),
`BenchmarkJournalCheckpoint` checks the position binding and reads one
32-byte trailer from an open file in 751 ns (2 MiB) and 731 ns (26 MiB) across
1,000 iterations at 0 B/op and 0 allocs/op (lookup only, excluding job
decoding, mirror open, and applying new rows).

`BenchmarkPromotionMirrorOpen` opens and closes a local mirror WAL with 26 MiB
applied plus one 4 KiB payload (including file and directory syncs, excluding
HTTPS negotiation and job loading; averages across 100 iterations):

| WAL open | Time | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Verify from the base | 23.41 ms | 66,808 | 12 |
| Verify from the applied checkpoint | 59.51 µs | 1,922 | 10 |

The checkpoint path borrows a 64 KiB block to verify the suffix, so latency
still scales with unapplied frame count and size.

### Direct mirror writes

`BenchmarkMirrorFrame` reads a 25 MiB frame from a local file with a reused
reader (the temporary-copy baseline was removed after `5f471c78c`). The first
two rows truncate, write, and sync the WAL; the third scans only. Medians of
three five-iteration warm runs on an Apple M4 Max (`-cpu=2`, excluding network
and TLS):

| Path | Time | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Temporary copy then WAL | 34.84 ms | 680 | 9 |
| Direct to WAL | 23.01 ms | 0 | 0 |
| Verify only | 10.78 ms | 0 | 0 |

`TestStreamedMirrorTail` interrupts transfers mid-body and mid-digest, flips
bytes inside named frames, and reopens a mirror stopped right after body
write; the previous complete position survives every fault.

## Commit cost with unrelated tables

`BenchmarkColumnarCommitWideCatalog` times `Commit` only while inserting one
row into each of two columnar tables alongside 0 or 12 populated bystander
tables (300 commits per case, Apple M4 Max, SIMD, `GOMAXPROCS=2`, baseline
`c98a4ef59`, identical decision-log syncs):

| Other populated tables | Before | Participants only | Before B/op | After B/op |
| --- | ---: | ---: | ---: | ---: |
| 0 | 20.65 ms | 18.75 ms | 1,478 | 1,465 |
| 12 | 22.98 ms | 23.39 ms | 2,572 | 1,463 |

Bystander tables no longer allocate commit batches; timings varied under host
load, and rounded zero allocs/op still hides immutable publication heap
allocations.

## Ordered columnar inserts during catch-up

For a single ascending key in a fixed-width columnar leaf, the writer copies
the admitted key block, extends the last group (or opens the next), encodes
typed values, and seals the new page, preserving the
[columnar format](../format.md#read-a-columnar-leaf) (verified byte-for-byte
including checksum against full rebuild). On an Apple M4 Max (SIMD,
`GOMAXPROCS=2`), two 1,000-iteration runs of `BenchmarkColumnarLeafAppend`
measured 72–73 µs to decode and rebuild 1,024 keys versus 45–46 µs to extend
the block (both zero heap allocs after warmup, excluding journal sync).

In a two-table durable comparison (two reversed-order runs of 272 iterations
against `14e073a84`):

| Interval | Before B/op | After B/op | Before ms | After ms |
| --- | ---: | ---: | ---: | ---: |
| Begin through commit | 1,648–1,675 | 1,413–1,414 | 9.52–11.09 | 11.25–12.47 |
| Commit only | 1,487–1,496 | 686–691 | 10.57–12.08 | 11.74–11.82 |

Compare memory on the full transaction interval: commit publishes a new leaf
and the next snapshot can publish its parent out of the same immutable-state
block, so packing 17 states instead of 16 into an allocator size class shifts
which phase allocates the next block. Full transactions still averaged three
allocations and ran slower in these samples, so the codec change alone does
not prove an end-to-end latency win.

### Reclaiming a spill after a publisher catches up

The writer releases its in-memory prefix when spilling starts; after fixing
the benchmark (which previously left a 64 KiB buffer attached, masking the
allocation), `BenchmarkImageSplitReclaim` drops that buffer before each
acknowledgment and times suffix read plus file close (excluding file creation
and writes). Medians of three 100-acknowledgment runs per size on an Apple M4
Max (`-cpu=2`, isolated benchmark process):

| Remaining bytes | Heap B/op at 87ae56cd5 | Heap B/op with reuse | Time before | Time with reuse |
| --- | ---: | ---: | ---: | ---: |
| 0 | 0 | 0 | 4.63 µs | 13.74 µs |
| 512 | 512 | 0 | 1.94 ms | 1.26 ms |
| 16,384 | 16,384 | 0 | 1.90 ms | 1.23 ms |
| 65,536 | 65,536 | 0 | 1.38 ms | 2.50 ms |

All nonempty cases dropped from one allocation per acknowledgment to zero
(cold pools or concurrent borrowers may still allocate), though timings varied
and both the empty (untouched path) and 64 KiB cases regressed; measurements
cover reclaim only, excluding commits and RF3 setup.

### Releasing temporary files on macOS

Because closing an unlinked scratch file dominated the 64 KiB case above,
macOS now truncates written disposable, unmapped scratch files before closing
(final owner only, after pinned replays release; falling back to close if
truncate fails; source journals, mirror WALs, and durable archives are
unchanged). Medians of three alternating 100-op runs per binary against
`191afbfd4` on an Apple M4 Max (`-cpu=2`; all 12 new samples reported 0 B/op
and 0 allocs/op):

| Remaining bytes | Previous acknowledgement | After change |
| --- | ---: | ---: |
| 0 | 11.75 µs | 16.80 µs |
| 512 | 928.09 µs | 151.52 µs |
| 16,384 | 954.19 µs | 76.06 µs |
| 65,536 | 971.85 µs | 112.55 µs |

Every nonempty size improved in every pair (the empty fixture skips truncation
and overlapped across runs). In a separate 64 KiB fixture,
`BenchmarkSplitReleasePhases` dropped from 24.50 to 18.57 µs under the split
mutex and from 859.77 to 87.78 µs releasing the detached file after unlock
(publisher acknowledgments only, not promotion or commit latency).

### Split boundaries after catch-up

After 20,480 structural rotations without intervening records, a table at
`16e57e6f2` kept 983,040 bytes of boundary capacity post-catch-up, leaving
only 64 KiB of its 1 MiB budget for records and spilling the next 128 KiB
burst. `BenchmarkSplitBacklogCatchup` measures backing capacity post-ack: the
tracker now shrinks to 96 bytes (two slots, keeping the final boundary so an
unconfirmed rotation can verify its sequence) and also shrinks on partial
trims leaving at most two boundaries (both deferred under replay pins).
Capacity excludes journal bytes, pool memory, and backlog construction. At
that revision the cap was 20,480 simultaneous boundaries; the regression test
disables temporary storage and checks that the next 128 KiB burst stays in
memory.

### More boundaries in the same budget

Shrinking live tracker entries from 48 to 32 bytes—because physical journal
offsets fit in 32 bits, validated on read alongside sequence/generation
lockstep so archive writes reconstruct the base sequence—raises the per-table
boundary limit (with 64 KiB reserved for records inside 1 MiB) from 20,480 to
30,720 while durable descriptors stay 48 bytes. A full restart test streams
descriptors and payload through a 257-byte buffer, verifies the proof and
byte-exact replayed records, and rejects a missing checksum byte. On the M4
Max, 100 iterations of `BenchmarkSplitBacklogCatchup` retained 64 bytes per
table post-catch-up at 0 B/op and 0 allocs/op (reusing the backlog), while
`BenchmarkImageSplitArchive` encoded at 0 B/op and restored a fresh tracker in
384 B and one allocation.

### Restarting with 30,720 archived boundaries

Recovery and restore previously copied all 48-byte descriptors before checking
the starting position and converting to compact form; both now hash blocks
inline as they stream, with the position check retaining only the first
boundary and latest verified header and restore decoding straight into the
compact tracker (advancing the visible count only after frame checksum
validation). Medians of three 20-op runs on an Apple M4 Max (`-cpu=2`;
`BenchmarkSplitBacklogArchive` uses one full frame plus three journal records,
excluding fixture build):

| Operation | Time at 33c9e4513 → now | Heap B/op before → after | Allocations before → after |
| --- | ---: | ---: | ---: |
| Check starting position | 2.43 → 2.26 ms | 1,482,763 → 0 | 1 → 0 |
| Restore a fresh tracker | 3.81 → 3.14 ms | 2,466,336 → 983,589 | 5 → 4 |

The full tracker owns 983,040 bytes of boundary capacity (chained frames may
allocate during growth), and profiling 5,000 small restores attributed the
remaining 384-byte allocation to the tracker struct itself (which cannot be
recycled on publisher close because writers may still reference it).

### Restarting after many small extensions

File recovery reads ahead in 64 KiB blocks, borrowing a second 64 KiB block
on small-payload chains to coalesce writes into private scratch (only
complete, checksum-verified frames count, and failed final writes reject the
restore). Medians of three paired 40-op runs per build against `ac6399792` on
an Apple M4 Max (`-cpu=2`; `BenchmarkSmallFrameArchive` uses 2,048 512-byte
frames and `BenchmarkSplitBacklogArchive` uses one 30,720-descriptor frame):

| Archive and operation | Before | After | Median heap B/op before → after |
| --- | ---: | ---: | ---: |
| Many frames, position check | 3.437 ms | 0.585 ms | 0 → 0 |
| Many frames, restore | 7.645 ms | 0.944 ms | 131,621 → 133,259 |
| One frame, position check | 0.857 ms | 0.929 ms | 0 → 0 |
| One frame, restore | 1.177 ms | 1.182 ms | 983,584 → 983,584 |

The extra output block adds ~1,638 B/op amortized across 40 restores (many-
frame restore averaged 13 allocations/op, and single-frame position check
regressed slightly); timings exclude journal replay and RF3 startup.
