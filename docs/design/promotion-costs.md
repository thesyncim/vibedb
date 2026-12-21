# Measure promotion downtime

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

For [online promotion](online-promotion.md), measure the interval a client
experiences. A cluster can acquire ownership before it accepts a write.

## Measure client downtime

Install `psql` and point `VIBEDB_PHYSICAL_TEST_SHARD_BINARY` to the matching
shard binary. In `BenchmarkPromotionContinuous`, `active-us` ends at
ownership transfer. `first-write-us` includes a new connection and an
acknowledged insert.

The table reports median milliseconds from the last acknowledged source
write in three paired runs of `BenchmarkPromotionContinuous` against
`e70eb23e9` on an Apple M4 Max (macOS, three processes, `GOMAXPROCS=6`).
The order was reversed in the second pair. Each sample starts a new cluster.
These local measurements do not establish a latency bound.

| Workload | Ownership active before | Active after | First RF3 write before | First RF3 write after |
| --- | ---: | ---: | ---: | ---: |
| One table | 62.1 | 62.0 | 105.5 | 106.5 |
| Two tables, one receiving updates | 65.2 | 62.0 | 117.6 | 123.7 |
| Atomic updates to both tables | 64.1 | 70.0 | 115.3 | 108.7 |

All 18 runs acknowledged the first client attempt. The median time to the
first write fell for atomic updates and rose for the other two workloads.
Faster mirror sync alone did not consistently reduce client downtime.

Cold provisioning reuses verified catalog and directory data, writes
manifests with generated encoders and reads bounded metadata directly on
Linux and macOS. One 10,000-row `BenchmarkPromotionOnline` iteration per
build with `/usr/bin/time -l` measured the following costs.

| Metric | Before | After |
| --- | ---: | ---: |
| Total time | 5.52 s | 4.55 s |
| Cutover without serving | 27.96 ms | 30.01 ms |
| Go allocations | 19,306 | 17,173 |
| Cumulative allocated bytes | 19,555,472 | 17,377,312 |
| Maximum resident set size | 61.45 MiB | 62.47 MiB |
| macOS peak memory footprint | 34.41 MiB | 34.83 MiB |

Allocation counts cover the timed benchmark only. Memory peaks include
fixture setup and the test runner. These are process measurements, not
cluster totals. Peak RSS rose by 1.02 MiB. Remaining costs include
certificate creation, schema and manifest decoding, and page cache
metadata. The cold benchmark ends before the cluster serves traffic.
The continuous samples include local disk syncs and a new `psql` process.
Neither benchmark includes cross-host latency.

## Columnar writes

Run `BenchmarkPromotionContinuous/columnar` with `-benchtime=3x -benchmem`.
On an Apple M4 Max with Go 1.27 and `GOMAXPROCS=2`, the writer waited
10 ms between commits. The three fresh local clusters caught up with
126, 131 and 130 commits in two rounds each. All used the original seed.

| From last source acknowledgement to | Mean |
| --- | ---: |
| RF3 ownership activation | 64.795 ms |
| First acknowledged RF3 insert over a new connection | 123.360 ms |

The first insert succeeded on its first attempt in every run. The test
also read back the final source value. Client downtime ranged from
111.057 to 133.346 ms. The full workload averaged 5.505 s, 36,173,538
allocated bytes and 40,888 allocations including the writer and test
harness. Compare [cold supervisor costs](../benchmarks/README.md#promotion-and-ownership-recovery)
separately.

## Mirror catch-up

For eight pending commits, five iterations of `BenchmarkJournalCatchUp`
on an Apple M4 Max took 41.3 ms and 171 allocations per batch using
`Next`, versus 6.35 ms and 99 allocations using `CatchUp`. These numbers
cover downloading and syncing the mirror. They exclude Raft apply.

## First insert into an empty row table

Opening a live cursor now creates the files for empty row tables before
copying the seed. A first insert used to replace the seed in every run.
It now appends to the original seed in every run. One-off snapshots
without a cursor still leave empty tables unmaterialized.

| Median per operation | Before (386db4e57) | With empty row stores in the seed |
| --- | ---: | ---: |
| Insert and mirror | 154.1 ms | 14.0 ms |
| Allocations | 2,271 | 122 |
| Heap bytes allocated | 5,400,602 | 57,904 |
| Insert and mirror including seed | 246.7 ms | 183.8 ms |
| Allocations including seed | 4,328 | 3,158 |
| Heap bytes allocated including seed | 5,719,690 | 5,414,261 |

Run `BenchmarkRowFirstInsertMirror` with the same setup as the columnar
benchmark below. The row benchmark uses a single table with a primary key.
The total includes creating and copying the files, even though a table
that never receives an insert would previously have needed neither.

## First insert into an empty columnar table

Run `BenchmarkColumnarFirstInsertMirror` in `./snapshot` with
`-benchmem -benchtime=3x -count=3 -cpu=2`. Each iteration starts with
a new local table and a loopback TLS mirror. The tail measurement starts
after both cursors open. The second measurement includes opening them
and copying the seed. Both stop when the mirror reaches the publisher's
position. Neither measures RF3 downtime.

| Median of three runs on Apple M4 Max | Before (04bd8e946) | With empty stores in the seed |
| --- | ---: | ---: |
| Insert and mirror | 149.7 ms | 14.0 ms |
| Allocations for insert and mirror | 2,272 | 171 |
| Bytes allocated for insert and mirror | 8,203,450 | 118,469 |
| Including seed | 274.7 ms | 193.9 ms |
| Allocations including seed | 4,346 | 3,217 |
| Bytes allocated including seed | 8,568,880 | 8,022,869 |

The old publisher replaced the seed on every first insert. The updated
publisher kept it in every run. Setup still accounts for most allocations.
A table that stays empty now costs more at startup.

### Memory during startup

Synchronous row and columnar tables start with room for up to eight pending
parent updates. A writer that touches more leaves grows the workspace
before publication, up to the same configured limit. Growth can allocate
on a larger batch. The table keeps that capacity for reuse.

In a separate comparison against `eb968cb5a`, the seed and first insert
allocated 6.34 MB instead of 8.04 MB. Allocation counts barely changed
(3,210 vs 3,212). Median time was 195.7 ms vs 193.1 ms. These are medians
of three interleaved five-iteration runs on the same machine with two
Go processors. Allocated bytes include temporary buffers and do not
measure peak RSS.

### Journal replay memory

Each active replay borrows a 64 KiB read buffer and space for 16 batch
entries. Nested callbacks and concurrent scans use separate buffers. The
decoder reuses descriptors until the scan finishes. Larger batches can
allocate additional descriptors. A journal can retain one larger record
buffer up to 4 MiB. Small replays leave no read buffer on the table.

These savings apply to opening and replaying existing files. Measure
[recovery with a live publisher](live-snapshots.md#reconnect-after-a-source-crash)
separately from seed creation and steady-state writes.

The 16-commit retained-window benchmark on an Apple M4 Max with two Go
processors measured 1.44 MB and 312 allocations per catalog open, down
from 2.23 MB and 434 allocations at `590ef0266`. Two interleaved runs of
20 opens took 2.00–2.52 ms per open after the change and 2.61–2.63 ms
before. This measures cumulative heap allocation during recovery. It
excludes setup, SQL startup and teardown.

## Inserts that span journal batches

`BenchmarkColumnarMultiBatchMirror` inserts 129 new rows per statement
into a columnar table with a numeric primary key and a short text value.
It times SQL execution and both cursor steps over loopback TLS. It
excludes statement construction, cursor setup and RF3 provisioning.

| Median per statement | Before (1894bc8c3) | Staged insert |
| --- | ---: | ---: |
| Time | 93.2 ms | 32.9 ms |
| Allocated bytes | 2,541,896 | 274,245 |
| Allocations | 1,723 | 454 |
| Replacement seeds | 1 | 0 |

Three interleaved runs used `-benchtime=3x -benchmem -cpu=2` on an
Apple M4 Max. These short runs fit in one physical leaf. A structural
split can still replace the seed.

## Journal frame processing

The publisher checks row framing and key order as it scans the encoded
journal. It retains only the previous key for ordering. The receiver
decodes into spare space in its output slice. A larger cut can grow the
output and the publisher's frame buffer.

`BenchmarkJournalImageBatches` in `./internal/storeio` processes three
records per operation with warmed buffers. Publishing includes a local
journal read. Receiving starts with the frame in memory. Neither includes
network transfer, SQL execution or durability barriers.

| Rows per record | Operation | Before (e76cb3a0d) | After | Heap bytes before → after |
| ---: | --- | ---: | ---: | ---: |
| 1 | Publish | 652 ns | 489 ns | 0 → 0 |
| 1 | Decode | 186 ns | 155 ns | 0 → 0 |
| 64 | Publish | 4.03 µs | 1.62 µs | 12,288 → 0 |
| 64 | Decode | 3.22 µs | 1.56 µs | 12,288 → 0 |
| 256 | Publish | 14.19 µs | 5.15 µs | 49,152 → 0 |
| 256 | Decode | 12.37 µs | 6.12 µs | 49,152 → 0 |

Medians of three interleaved runs on an Apple M4 Max with
`-cpu=2 -benchtime=300ms -benchmem`. All six cases measured zero
allocations after warmup. The larger cases previously allocated three
times each. Recovery tests ran concurrently, so timings include host
contention.

## Replicating a single columnar update

These benchmarks update one row and wait for the local publisher and
loopback TLS mirror to sync. `BenchmarkColumnarPreparedStream` prepares
the statement once and keeps one response open after a warmup write.
`BenchmarkColumnarPreparedPoll` uses the same prepared update and warmup,
then requests a finite response for each cut. Compare these two to measure
the cost of polling with SQL preparation held constant.
`BenchmarkColumnarIncrementalMirror` submits SQL text and polls the
publisher over HTTPS for each cut.

| Per update | Before (f98c5b5a1) | After |
| --- | ---: | ---: |
| Prepared stream, bytes allocated | 182,380 | 1,986 |
| Prepared stream, allocations | 25 | 10 |
| Prepared stream, time | 18.36 ms | 17.72 ms |
| Polling, bytes allocated | 197,322 | 20,295 |
| Polling, allocations | 168 | 153 |
| Polling, time | 18.58 ms | 18.65 ms |

Medians of three paired runs on an Apple M4 Max using
`-cpu=2 -benchtime=50x -benchmem`. Storage tests ran concurrently.
The timing ranges overlap. Both builds wrote 714.4 WAL bytes per
update. These short runs include queue slots being used for the first
time. Longer runs amortize that expense. Allocated bytes are cumulative
heap traffic per operation, not resident memory.

Cache-backed writes now start with at most eight page descriptors per
queue slot. The descriptor array grows to the configured page limit as
needed. The slot keeps that capacity for reuse. Columnar leaf merges
also reuse key arrays and encoder buffers across tables. A larger write
or a pool miss can still allocate.

One longer pair of 500 prepared updates averaged 24,466 bytes and 22
allocations per update before the change, then 1,072 bytes and 8
allocations after it. Both wrote 696.5 WAL bytes per update. This run
used the same two Go processors and loopback TLS connection.

### Prepared columnar point updates

Simple primary-key updates now read the current columnar row directly
and reuse the connection's assignment scratch. Journal encoding borrows
a 512-byte buffer. Larger rows can allocate, and the pool discards the
extra capacity after the batch.

| Per prepared update | Before (0186c1f2f) | With direct lookup |
| --- | ---: | ---: |
| Heap bytes | 1,068 | 349 |
| Reported allocations | 8 | 0 |
| Time | 12.24 ms | 12.20 ms |
| WAL bytes | 696.5 | 696.5 |

Medians of three paired runs of `BenchmarkColumnarPreparedStream` on
an Apple M4 Max with loopback TLS and `-cpu=2 -benchtime=500x -benchmem`.
The benchmark updates one small row and syncs both copies. Go rounds
allocations per operation down to an integer. The remaining bytes show
that some updates still incur heap traffic. The timing ranges overlap.

### Reusing columnar publication state

A synchronous single-table columnar update can publish the synced journal
generation in one of two reusable slots. Direct readers pin an epoch before
reading the slot. The writer checks for active epochs and snapshot leases
under the publication gate. While readers are active it allocates immutable
states from the usual slab. Physical checkpoints still publish their own
roots through the durability queue.

| Prepared TLS stream | Before (8e066b802) | With slot reuse and borrowed selections |
| --- | ---: | ---: |
| Heap per update | 312 B | 29 B |
| Time per update | 12.41 ms | 12.52 ms |
| WAL per update | 675.6 B | 675.6 B |

Medians of three runs per build on an Apple M4 Max with
`BenchmarkColumnarPreparedStream -cpu=2 -benchtime=500x -benchmem`.
Each run updates one row on an established loopback TLS stream without
a concurrent snapshot. Times overlapped across runs. Pool misses and
buffer growth can still allocate even when Go reports zero allocs/op.

### Cold columnar batches

`BenchmarkColdColumnarBatch` measures a pool miss before a schema or any
rows are loaded. On the same machine it fell from 8,304 B and two
allocations to 112 B and one allocation. A full scan or point lookup
no longer reserves 4,096 selection indices. Operators that select rows
lend the batch their own vector. Clearing the selection, resetting the
batch or decoding another stripe releases that reference.

### Cold columnar table creation

Opening a table no longer allocates the 2,048-entry row overlay directory
up front. The first write that needs it initializes the directory with
the overlay records and arena. On systems with mapped backing, they share
one mapping. Small synchronous columnar tables also start with eight
retired-page slots. Writers reserve more before publication when readers
pin older pages. The configured retirement limit is unchanged.

| Per table | Before (ed38ca6ee) | After |
| --- | ---: | ---: |
| Heap bytes allocated | 1,772,124 | 1,486,562 |
| Allocations | 162 | 162 |
| Initial retired-page slots | 1,024 | 8 |
| Create and close | 19.47 ms | 18.55 ms |

Medians of three runs of `BenchmarkColumnarColdCreate` on an Apple M4
Max with `-cpu=2 -benchtime=10x -benchmem`. Each iteration creates a
fresh file, initializes an empty synchronous table and closes both.
The 16% saving measures Go heap traffic. It excludes mapped pages and
does not estimate process RSS or the cost of a full RF3 bootstrap.

### Transferring a changed snapshot object

When the journal cannot represent a split, the source still creates
a new base. If the publisher has the mirror's previous object, it
compares the two versions in 64 KiB blocks. Two small edits at opposite
ends of a changed sector can now travel as separate spans. The mirror
applies them to a private copy and checks the final object digest.

| 1 MiB input | Wire bytes before | Wire bytes after | Encode before | Encode after |
| --- | ---: | ---: | ---: | ---: |
| Two edits per page | 134,156 | 6,668 | 70.1 µs | 72.4 µs |
| Two isolated edits | 38 | 38 | 65.9 µs | 65.7 µs |
| Entire file changed | 1,048,780 | 1,048,780 | 62.2 µs | 61.9 µs |
| Entire file appended | 1,048,780 | 1,048,780 | 35.2 µs | 34.4 µs |

Medians of three paired runs against d2f09bd99 on an Apple M4 Max
with `BenchmarkSnapshotDelta -cpu=2 -benchtime=300ms -benchmem`.
The first case changes bytes 0 and 511 of every 4 KiB page. All four
cases went from one reported allocation to zero with pooled headers.
The page case still averaged 26 heap bytes per operation. These synthetic
measurements use memory buffers and exclude disk, TLS and replay time.
The two-span encoding can require an extra write on the receiver.

### Checking one multi-table decision during replay

The replay reader keeps one decoded decision while it visits the tables
in a verified WAL frame. Each participant still has to match its store,
journal and prepared generation. Moving to a different decision replaces
the cached record. Starting a new frame invalidates it even if the input
buffer has the same address. Scratch holds at most 64 participant tuples
(2,560 bytes) regardless of the number of frames.

| Tables | Before | After | Heap bytes before → after | Allocations before → after |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 82.76 ns | 58.59 ns | 0 → 0 | 0 → 0 |
| 16 | 3.93 µs | 419 ns | 10,240 → 0 | 16 → 0 |
| 64 | 111.85 µs | 2.87 µs | 172,032 → 0 | 64 → 0 |

Medians of three paired runs of `BenchmarkImageDecision` against
fe77c949a on an Apple M4 Max with `-cpu=2 -benchtime=300ms -benchmem`.
Each iteration checks every participant against one decision. Frames
with interleaved decisions may need repeated decoding. The benchmark
excludes row decoding, I/O and replication.

### Crossing a columnar leaf split

`BenchmarkColumnarSplitMirror` starts with 4,096 compact rows already
mirrored. It times the next single-row insert, source publication and
loopback TLS mirror sync. The insert forces a split. Setup and SQL string
generation run outside the timer.

| Per split | Before (3ab5c02bf) | With journal continuity |
| --- | ---: | ---: |
| New seeds | 1 | 0 |
| Time | 135.30 ms | 36.23 ms |
| Heap bytes | 6,438,762 | 3,763,701 |
| Allocations | 2,028 | 353 |

Medians of three paired runs on an Apple M4 Max using two Go processors
and three independent fixtures per run. These figures include the
physical split and exclude RF3 cutover. The [retention limits](online-promotion.md#before-you-start)
still apply. Separate restore tests cover an 8,193-row stream and
mirrors restarting with 2,048 or 4,096 rows already synced.

### Catching up after several splits

`BenchmarkColumnarSplitBacklog` syncs 512 rows, then inserts another
8,192 rows in 16 statements without polling. The timer covers one
publisher poll and one loopback TLS mirror poll. It excludes the inserts,
including the work to retain journal ranges at each split.

| Per catch-up | Before (afc626ae5) | With multiple retained ranges |
| --- | ---: | ---: |
| New seeds | 1 | 0 |
| Time | 128.74 ms | 10.77 ms |
| Heap bytes | 3,438,760 | 1,339,317 |
| Allocations | 1,970 | 128 |

Medians of three paired runs on an Apple M4 Max using two Go processors
and three independent fixtures per run. These figures measure mirror
catch-up. The [voter test](promotion-voters.md) separately checks
activation and coordinator loss.

### Split backlog larger than the retention memory budget

`BenchmarkColumnarSplitSpill` inserts 8,704 rows in 17 statements.
Each row has an additional 160-byte text field. The publisher polls
once at the end. Timing includes SQL execution, split retention and
one sync to a loopback TLS mirror. Query construction, initial seeding
and restore are outside the timer.

| Per backlog | Before (1d8e1ef44) | With disk spill |
| --- | ---: | ---: |
| New seeds | 1 | 0 |
| Time | 1,116 ms | 987 ms |
| Heap bytes allocated | 54,034,058 | 51,163,221 |
| Allocations | 5,806 | 3,685 |

Medians of three paired runs on an Apple M4 Max with two Go processors
and three independent fixtures per run. Heap bytes count all allocation
traffic during the timed work. The [retention budget](online-promotion.md#before-you-start)
covers only the stored journal ranges and their descriptors.

### Heap traffic during columnar splits

Batch splits now copy unchanged cells directly from the decoded leaf.
Adjacent identical byte values of at least 16 bytes share a copy while
the encoder reads them. This leaves the durable format unchanged.

| Workload | Version | Median time | Heap bytes allocated | Allocations |
| --- | --- | ---: | ---: | ---: |
| Single split and sync | d48bb2e7b | 36.5 ms | 3,721,672 | 318 |
| Single split and sync | Typed splits | 33.9 ms | 2,384,480 | 198 |
| Wide backlog and sync | d48bb2e7b | 983 ms | 46,759,482 | 3,436 |
| Wide backlog and sync | Typed splits | 940 ms | 23,776,128 | 3,174 |

Three paired runs on the same machine with two Go processors and
three fixtures per run. Both versions reused the seed every time.
Heap traffic fell 36% and 49% respectively. These figures measure
cumulative allocations, not peak RAM. Timing ranges overlapped and
other tests ran concurrently. The slowest typed backlog took 1.47 s.

```sh
GOEXPERIMENT=simd go test ./snapshot -cpu=2 -run '^$' \
  -bench '^BenchmarkColumnarSplit(Spill|Mirror)$' -benchmem -benchtime=3x -count=3
```

### Publisher frame memory

For payloads of 64 KiB or more the publisher hashes and writes the borrowed
journal bytes directly. It writes the header, payload and digest in order
and syncs once before acknowledging the cursor. A short final frame is
discarded on reopen. A complete frame with a bad checksum stops recovery.
The physical journal limit still applies. The mirror streams oversized
frames into its WAL.

| Benchmark | Version | Time | Heap bytes allocated | Allocations |
| --- | --- | ---: | ---: | ---: |
| ColumnarSplitBacklog | 3a25d4c3b | 17.5 ms | 1,355,872 | 129 |
| ColumnarSplitBacklog | Direct write | 12.7 ms | 940,805 | 128 |
| ColumnarSplitSpill | 3a25d4c3b | 1,017 ms | 23,340,245 | 3,108 |
| ColumnarSplitSpill | Direct write | 991 ms | 22,345,184 | 3,171 |

Same paired setup as above with the benchmark filter changed to
`^BenchmarkColumnarSplit(Backlog|Spill)$`. Backlog times only publication
and mirror sync. Spill also times the SQL writes. No run replaced the seed.
Backlog heap traffic dropped 31%. Spill results varied substantially
with concurrent tests and showed no consistent allocation count or latency win.

### Multi-table decisions after a split

`BenchmarkSplitBindings` verifies one original decision and updates the
last participant's generation and the checksum in a private frame. On an
Apple M4 Max with two Go processors, the median of three runs was 52 ns
for a two-table decision and 1.55 µs for 64 tables. Both measured 0 B/op
and 0 allocs/op. These numbers exclude journal reads, prepare translation,
WAL sync and transfer. The integration test `TestColumnarSplitTransactionMirror`
covers restoration after one or both participants split.

## Oversized multi-table cuts

`TestPackedMultiJournalCut` writes 256 updates to each of two journals
with highly repetitive 48 KiB values. The 25,427,968 bytes of journal
records fit in one 134,201-byte WAL frame. The test compares both restored
files byte for byte and checks the final write per key. A group this large
previously exceeded the frame budget. Incompressible groups can now
use [direct WAL streaming](live-snapshots.md#oversized-cuts).

`BenchmarkImagePack` copies, packs and decodes a repetitive 1 MiB input
in memory. The median of three runs on an Apple M4 Max with two Go
processors was 158 µs and 4,838 stored bytes per entry. Initial buffers
and pool use contributed 307–400 B/op even though the reported allocation
count rounded to zero. This excludes storage and network time.

### Mixed journal contents

With one journal of pseudorandom values and one of repeated values,
`TestPackedMultiJournalCut` replayed the same 25,427,968 bytes in either
table order. Random values first produced a 12,781,161-byte frame.
Reversing the order produced 12,781,160 bytes. Both cases verify the
restored files and the final values returned by the change reader.

`BenchmarkJournalOverflowPack` reads, verifies and packs 994,816 bytes
of mostly zero-filled journal records into a reusable buffer. The median
of three warm runs was 393 µs, 5,316 output bytes, 0 B/op and 0 allocs/op
on an Apple M4 Max with two Go processors. This excludes the initial
allocation, WAL sync and network transfer. Records above 64 KiB may
require additional read scratch. In three paired runs the separate
in-memory `BenchmarkImagePack` median was 151 µs before and 151 µs after
rounding to whole microseconds.

### Packed replay across columnar splits

`BenchmarkPackedSplitReplay` leaves about 128 KiB free in a reusable
frame. The incoming records would have required a new seed before
streaming translation. The publisher now checks and translates one
record at a time and packs the result across split boundaries.

| Retention | Journal bytes | Frame bytes added | Median time | Warm heap traffic |
| --- | ---: | ---: | ---: | ---: |
| Memory | 597,504 | 3,255 | 106 µs | 0 B/op, 0 allocs/op |
| Disk spill | 1,789,440 | 9,434 | 318 µs | 0 B/op, 0 allocs/op |

Three runs on an Apple M4 Max with two Go processors. The fixture uses
repeated 48 KiB values and an already packed sibling entry to simulate
frame pressure. Timings include reading the suffix, checking records,
translating generations and packing. They exclude creating the spill,
warming scratch, syncing the WAL and network transfer. Larger records or
a cold pool may allocate. `TestPackedSplitReplay` compares the decoded
journal and decision to ordinary replay and rejects damaged retention.

### Committing to two columnar tables

`BenchmarkColumnarPairCommit` runs two parameterized inserts in one
durable local SQL transaction, one per table. It includes statement
execution and commit after warming both tables. These are medians of
three runs of 25 transactions on an Apple M4 Max with two Go processors.

| Commit path | Time | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Separate table writes at 82054ced7 | 20.24 ms | 167,626 | 129 |
| Shared decision at bf5e6b989 (paired rerun) | 10.24 ms | 22,746 | 83 |
| Reused SQL scratch, batch handles and flush workers | 9.76 ms | 2,561 | 9 |

To isolate the commit, run the second benchmark with staging outside the
timer. It adds an untouched columnar table to the catalog. Across three
runs of 300 growing transactions the median was **10.49 ms and 1,660
B/op**. Go reported 0 allocs/op because it truncates fractional counts.
The heap cost remains real. Immutable publication states and growing
column buffers account for most of it. Snapshots can retain old states
after later writes replace their pages.

```sh
go test ./sql/driver -run '^$' -bench '^BenchmarkColumnarPairCommit$' -benchmem -cpu 2 -benchtime 25x -count 3
go test ./sql/driver -run '^$' -bench '^BenchmarkColumnarCommitOnly$' -benchmem -cpu 2 -benchtime 300x -count 3
```

Ordered inserts into a leaf of fixed-width columns now extend the decoded
batch directly. Over three paired runs of 300 commits, the median fell
from 1,691 to 1,476 B/op and from 9.56 to 9.37 ms. The timing ranges
overlap. Updates within the leaf and variable-width columns still use
the general merge. Both paths rebuild the encoded leaf and run the same
durability checks.

The earlier separate-write path could expose a partial transaction after a failure.
The shared path waits for every prepare sync before writing the decision.
The timing depends on storage latency and excludes replication.

### Publishing an oversized cut

`BenchmarkPublisherGroup` writes two prebuilt 12.5 MiB buffers to a
local WAL. The timer includes truncation between iterations, staging,
hashing and sync. It excludes source capture, packing and lock acquisition.
Medians of three runs of five warm iterations on an Apple M4 Max with
two Go processors were as follows.

| Path | Time | B/op | Allocations/op | Temporary disk |
| --- | ---: | ---: | ---: | ---: |
| Stage then copy | 34.41 ms | 680 | 9 | 25 MiB |
| Direct | 24.85 ms | 0 | 0 | None |

Direct capture hashes entries while holding the writer locks. The table
does not measure writer latency or the cost of rebuilding the source
buffer. `TestJournalCursorSpool`
compares both encodings from durable tables. `TestDirectGroupRecovery`
interrupts a frame between entries and exercises short and excess writes.

`BenchmarkDirectSplitCapture` exercises both passes on two columnar
tables with 4,608 inserts each followed by two shared transactions.
On an Apple M4 Max with two Go processors, 100 warm iterations averaged
224 µs, 0 B/op and 0 allocations/op. The benchmark forces the overflow
path on a smaller cut, reuses source scratch and compares each entry
with the ordinary encoding. It excludes the first packing attempt,
WAL writes, sync and transfer.

### Receiving an oversized cut

`TestPackedMultiJournalCut/both-random` transfers two incompressible
journals through a loopback TLS mirror, checks the change reader and
compares both restored files with the originals. `TestJournalCursorSpool`
exercises publisher capture from two durable tables. `TestOversizedWALRecovery`
covers interrupted reads, checksum corruption and a torn final write.

### Replaying alternating journals

Restore patches a private directory. It keeps up to four destination
files open and syncs each one before eviction or before the restore can
publish. Failed replay discards the private directory. This optimization
does not change how often the source syncs a commit.

`BenchmarkAlternatingJournalReplay` replays 32 synthetic 512-byte writes
alternating between two journals. These are medians of three paired runs
of five iterations on an Apple M4 Max with two Go processors. The timer
includes destination syncs and excludes opening the database.

| Physical replay | Time | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Reopen on every switch | 197.03 ms | 19,233 | 201 |
| Keep both journals open | 10.40 ms | 2,673 | 21 |

`TestAlternatingJournalReplay` also checks every patch across nine
journals to exercise eviction and reopening.

### Replaying an oversized cut

`BenchmarkLargeJournalReplay` applies two synthetic 12.5 MiB raw
appends to existing files. Times include destination syncs and exclude
database open and logical recovery. These are medians of three runs of
five iterations per build on an Apple M4 Max with two Go processors.

| Physical replay | Time | B/op | Allocations/op | Temporary frame |
| --- | ---: | ---: | ---: | ---: |
| 5f471c78c | 40.11 ms | 68,259 | 30 | 25 MiB |
| Private copy with inline verification | 27.74 ms | 15,817 | 24 | None |

`BenchmarkOversizedWALRead` measures both verification passes over a
25 MiB frame with reusable buffers, excluding row decoding and callbacks.
Three runs of three warm iterations on the same machine took 63.99 ms
at the median with 0 B/op and 0 allocations/op. The checksum list retains
about 13 KiB for this frame. Heap counters exclude file-backed pages.

### Resuming a change reader

Without a matching promotion checkpoint, a fresh reader verifies every byte between the base snapshot and the
requested cursor. It borrows one 64 KiB block, reads transaction marker
headers and skips decoding rows that the consumer already applied. It
publishes the recovered marker and cursor together after verifying the
chain. Resume time still grows with WAL history.

`BenchmarkJournalHistoryCold` creates a reader per iteration on an open
file containing two synthetic journal entries. The table shows medians
of three alternating runs of ten iterations on an Apple M4 Max with two
Go processors. File open, manifest lookup and delivery of new rows are
outside the timer.

| Applied history | Before (548eec309) | Single pass | B/op before → after | Allocations/op before → after |
| --- | ---: | ---: | ---: | ---: |
| 2 MiB | 1.67 ms | 1.19 ms | 2,106,057 → 7,368 | 3 → 1 |
| 26 MiB | 52.69 ms | 16.46 ms | 13,719,945 → 7,368 | 6 → 1 |

The remaining allocation is the fresh reader. Bytes per operation include
the cost of filling the scratch pools spread over ten iterations. Timings
varied under concurrent load. The slowest single-pass 2 MiB run took
16.94 ms per iteration.

With a saved [promotion checkpoint](online-promotion.md#resume-an-interrupted-online-promotion),
`BenchmarkJournalCheckpoint` verifies the position binding and reads one
32-byte trailer from an open file. A run of 1,000 iterations took 751 ns per lookup for 2 MiB of history
and 731 ns for 26 MiB. Both reported 0 B/op and 0 allocations/op. This excludes job decoding, opening the
mirror, and applying new rows. It measures only the checkpoint lookup.

`BenchmarkPromotionMirrorOpen` opens and closes the local mirror WAL
with 26 MiB already applied and one more 4 KiB payload. This includes
file and directory syncs. It excludes HTTPS negotiation and job loading.
On the same machine, 100 iterations per path gave these averages.

| WAL open | Time | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Verify from the base | 23.41 ms | 66,808 | 12 |
| Verify from the applied checkpoint | 59.51 µs | 1,922 | 10 |

The checkpoint path borrows a 64 KiB block while verifying the suffix.
Its time still grows with the number and size of unapplied frames.

### Direct mirror writes

`BenchmarkMirrorFrame` reads a 25 MiB frame from a local file with a
reused reader. The temporary copy baseline was removed after 5f471c78c.
The first two cases truncate the destination, write the
frame and sync the WAL. The verification case scans the source only.
Medians of three runs of five warm iterations on an Apple M4 Max with
two Go processors exclude network and TLS costs.

| Path | Time | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Temporary copy then WAL | 34.84 ms | 680 | 9 |
| Direct to WAL | 23.01 ms | 0 | 0 |
| Verify only | 10.78 ms | 0 | 0 |

`TestStreamedMirrorTail` interrupts a transfer during the body and
digest, flips bytes in a named frame, and reopens a mirror that stopped
after writing the body. The last complete position survives each case.

## Commit cost with unrelated tables

`BenchmarkColumnarCommitWideCatalog` inserts one row into each of two
columnar tables per transaction. Twelve other tables already contain
data. Only `Commit` is timed. The comparison uses 300 commits per case
on an Apple M4 Max with SIMD and `GOMAXPROCS=2`, starting from
`c98a4ef59`. Both versions sync the same decision log.

| Other populated tables | Before | Participants only | Before B/op | After B/op |
| --- | ---: | ---: | ---: | ---: |
| 0 | 20.65 ms | 18.75 ms | 1,478 | 1,465 |
| 12 | 22.98 ms | 23.39 ms | 2,572 | 1,463 |

The extra tables no longer require batches at commit. Timing varied under
host load. Both new runs reported zero allocations per operation after
rounding, but immutable storage publications still consume heap.

## Ordered columnar inserts during catch-up

For one increasing key in a fixed-width columnar leaf, the writer copies
the admitted key block, extends the last group or starts the next one,
then encodes the typed values and seals the new page. This preserves the
[columnar format](../format.md#read-a-columnar-leaf). The encoder test
compares the whole page with a full rebuild, including the checksum.

On an M4 Max with SIMD and `GOMAXPROCS=2`, two 1,000-iteration runs of
`BenchmarkColumnarLeafAppend` took 72–73 µs to decode and rebuild 1,024
existing keys and 45–46 µs to extend the block. Both paths started with
decoded column values, included stripe encoding and reported zero heap
allocations after warmup. This test excludes journal sync.

For the durable comparison, each iteration inserts into two tables.
The table shows two runs of 272 iterations in opposite order against
`14e073a84`. The two benchmarks measure different intervals.

| Interval | Before B/op | After B/op | Before ms | After ms |
| --- | ---: | ---: | ---: | ---: |
| Begin through commit | 1,648–1,675 | 1,413–1,414 | 9.52–11.09 | 11.25–12.47 |
| Commit only | 1,487–1,496 | 686–691 | 10.57–12.08 | 11.74–11.82 |

Use the full transaction for memory comparisons. Commit publishes a
new leaf and taking the next snapshot can publish its parent. Both draw
from one block of immutable states. Packing 17 states instead of 16
into the same allocator size class changes which phase pays for a new
block. The full transaction still averaged three allocations and ran
slower in these samples. The codec improvement alone does not establish
an end-to-end latency gain.

### Reclaiming a spill after a publisher catches up

The writer releases its in-memory prefix when it starts spilling.
The old benchmark kept a 64 KiB buffer attached, which hid the next
allocation. The corrected `BenchmarkImageSplitReclaim` drops that buffer
before each acknowledgement. It times the suffix read and file close,
excluding file creation and writes.

On an M4 Max with two Go processors, these are medians of three runs of
100 acknowledgements per size. Both builds used the corrected fixture
and ran without other tests in the benchmark process.

| Remaining bytes | Heap B/op at 87ae56cd5 | Heap B/op with reuse | Time before | Time with reuse |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 0 | 4.63 µs | 13.74 µs |
| 512 | 512 | 0 | 1.94 ms | 1.26 ms |
| 16,384 | 16,384 | 0 | 1.90 ms | 1.23 ms |
| 65,536 | 65,536 | 0 | 1.38 ms | 2.50 ms |

Every nonempty case went from one allocation per acknowledgement to
zero in the repeated runs. A cold pool or concurrent borrowers can still
allocate. Acknowledgement times varied, and both the empty and largest cases
were slower. The empty case bypasses the changed code. The measurement
covers reclaim only, excluding transaction commits and RF3 setup.

### Releasing temporary files on macOS

Closing an unlinked scratch file accounted for most of the time in the
64 KiB case above. On macOS, the final owner now truncates a written
scratch file before closing it. A pinned replay keeps ownership until
release. If truncation fails, close still runs. This applies only to
disposable, unmapped scratch files. The source journal, mirror WAL and
durable archives keep their existing sync and close paths.

These medians compare three alternating runs per binary on an M4 Max,
100 operations per size and two Go processors. The baseline is
`191afbfd4`. All 12 new acknowledgement samples reported 0 B/op and
0 allocs/op.

| Remaining bytes | Previous acknowledgement | After change |
| ---: | ---: | ---: |
| 0 | 11.75 µs | 16.80 µs |
| 512 | 928.09 µs | 151.52 µs |
| 16,384 | 954.19 µs | 76.06 µs |
| 65,536 | 971.85 µs | 112.55 µs |

The empty fixture writes no data and skips truncation. Its median rose,
with overlapping samples. Each nonempty size improved in every pair.
In a separate 64 KiB fixture, `BenchmarkSplitReleasePhases` measured
24.50 → 18.57 µs under the split mutex and 859.77 → 87.78 µs releasing
the detached file after unlocking. These timings describe publisher
acknowledgements, not end-to-end promotion or transaction commit times.

### Split boundaries after catch-up

After 20,480 structural rotations with no intervening records, a table
at `16e57e6f2` retained 983,040 bytes of boundary capacity after the
publisher caught up. That left 64 KiB of its 1 MiB budget for records.
The next 128 KiB burst required a temporary file.

`BenchmarkSplitBacklogCatchup` measures the backing array capacity
after acknowledgement. The tracker now retains 96 bytes for two slots.
It keeps the final boundary so a rotation awaiting confirmation can
still check its sequence. Partial trimming also shrinks a large array
when at most two boundaries survive. A replay pin defers both operations.

These figures describe reachable boundary storage per table. They exclude
journal bytes, pool capacity, and the cost of building the backlog.
At that revision the limit was 20,480 simultaneous boundaries. The regression
test disables temporary storage and checks that the next 128 KiB burst
stays in memory.

### More boundaries in the same budget

The live tracker now uses 32 bytes per boundary, down from 48. A physical
journal offset fits in 32 bits. The reader validates both offsets before
conversion and checks that sequence and generation advanced together.
That lets the tracker reconstruct the base sequence when writing an
archive. The durable descriptor still occupies 48 bytes.

With 64 KiB reserved for records, 1 MiB now holds 30,720 boundaries per
table, up from 20,480. A larger pending chain can still require a new
seed. A full restart test streams the descriptors and journal payload
through a 257-byte write buffer, restores the chain, checks the proof
and compares the replayed records byte for byte. It also checks that a
missing checksum byte prevents acceptance.

On the M4 Max, 100 iterations of `BenchmarkSplitBacklogCatchup` retained
64 bytes per table after catch-up and reported 0 B/op and 0 allocs/op.
That benchmark reuses the full backlog. In the separate small
`BenchmarkImageSplitArchive` fixture, encoding into a reusable buffer
reported 0 B/op. Restoring a fresh tracker took 384 B and one allocation.

### Restarting with 30,720 archived boundaries

Recovery used to copy all 48-byte descriptors before it could check
the starting position. Restore made that copy again before building
the compact tracker. Both operations now hash each block as it arrives.
The starting-position check keeps the first boundary and latest verified
header. Restore records each boundary in its final compact form and
advances the visible count only after the frame checksum matches.

These are medians from three runs of 20 operations per case on an M4 Max
with two Go processors. `BenchmarkSplitBacklogArchive` uses one full
frame with three journal records. It excludes fixture construction.
The two rows are separate operations. Timing varied under host load.

| Operation | Time at 33c9e4513 → now | Heap B/op before → after | Allocations before → after |
| --- | ---: | ---: | ---: |
| Check starting position | 2.43 → 2.26 ms | 1,482,763 → 0 | 1 → 0 |
| Restore a fresh tracker | 3.81 → 3.14 ms | 2,466,336 → 983,589 | 5 → 4 |

The full tracker owns 983,040 bytes of boundary capacity. Chained frames
can require additional allocations as this array grows. A separate
allocation profile of 5,000 small restores attributed the remaining
384-byte allocation to the fresh tracker itself. A writer can hold a
reference after close, so its identity cannot safely be recycled merely
because the publisher released it.

### Restarting after many small extensions

File recovery reads ahead in 64 KiB blocks. When a chain contains
small payloads, restore borrows a second 64 KiB block to combine writes
to private scratch. Only complete, checksum-verified frames count toward
the recovered length. A failed final write rejects the restore.

The table reports median times from three paired runs of 40 operations
per build on an M4 Max with two Go processors. The baseline was
`ac6399792`. `BenchmarkSmallFrameArchive` uses 2,048 frames with
one 512-byte sector each. `BenchmarkSplitBacklogArchive` uses one
frame containing 30,720 descriptors.

| Archive and operation | Before | After | Median heap B/op before → after |
| --- | ---: | ---: | ---: |
| Many frames, position check | 3.437 ms | 0.585 ms | 0 → 0 |
| Many frames, restore | 7.645 ms | 0.944 ms | 131,621 → 133,259 |
| One frame, position check | 0.857 ms | 0.929 ms | 0 → 0 |
| One frame, restore | 1.177 ms | 1.182 ms | 983,584 → 983,584 |

The extra output block costs about 1,638 bytes per operation when its
first allocation is spread across 40 restores. The many-frame restore
still averaged 13 allocations per operation. The single-frame position
check was slower in this sample. These timings exclude journal replay
and RF3 startup.
