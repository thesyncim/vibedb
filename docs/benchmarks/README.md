# Benchmark methods

[Documentation](../README.md) / Benchmarks

Use the SQL comparison to compare engines, the physical-node comparison
to isolate a revision change and the scaling test to look for disruption
while replicas move. Each method defines its workload and pass criteria.

Record the exact binaries, configuration and raw results with the run.
See [performance evidence](../performance.md) for publication rules.

## Embedded SQL allocations

Measure retained memory and bulk insert costs separately from point lookups.

```sh
GOEXPERIMENT=simd go test -run '^$' -bench '^BenchmarkMemoryBatchInsert$' -benchmem -cpu=1 -benchtime=1x -count=3 .
GOEXPERIMENT=simd go test ./sql/driver -run '^$' -bench '^BenchmarkMemory(Column|TextKey)Sweep$' -benchmem -cpu=1 -benchtime=10x -count=3
```

Each operation loads 16,384 rows in batches of 64. The three key shapes
use consecutive integers, sparse integers and text. The benchmark excludes
fixture generation and truncation from timing. Compare `ns/row` for throughput,
`heap-B/row` for retained Go heap and `scan-B/row` for the part the GC scans.
Both memory figures subtract the empty table after GC. The ordinary `B/op`
and `allocs/op` columns count all allocations for a complete load. Use one
iteration per process sample to include the first allocation of row storage.

`MemoryColumnSweep` measures a complete cycle after warmup. It truncates the
table, loads 8,192 rows in batches of 64, then updates and reads every row.
Each read checks both the integer and the text value. The benchmark uses
prepared statements, a reusable cursor and four short labels. Each operation
covers the entire cycle so an occasional allocation stays visible.

`MemoryTextKeySweep` uses 4,096 shuffled text keys containing Unicode and
escaped characters. It truncates the table, inserts each row, updates it and
reads the key and value back through prepared statements.

The in-memory engine can store increasing integer keys, text keys, integer
fields and short repeated text in typed pages. It keeps consecutive integer
keys implicit and stores offsets after a gap. Text keys share prefixes within
each page and use a hash index with no pointers per key. New pages, wider
integers, index growth, new dictionary entries and writes to snapshot-shared
pages can allocate. Out-of-order integer inserts,
a full text dictionary and general mutations can convert a table to ordinary
rows. That conversion costs time and memory proportional to table size.
An explicit `TRUNCATE` outside a transaction can reuse one set of private
buffers per session within a 256 KiB budget. Larger sets are released.

Run the direct-session and adapter benchmarks from the repository root.

```sh
go test . ./sql/driver -run '^$' -bench '^Benchmark(Memory|EmbeddedRead|EmbeddedJSON)' -benchmem -benchtime=10000x -count=3
```

`EmbeddedJSON` reads an integer and a nested JSON field in one lookup.
In `EmbeddedRead`, compare `Prepared` with repeated `QueryInto` calls using
the same caller-owned cursor. `Query` allocates a new cursor. `AlternatingSQL`
alternates two statements. `AlternatingPrepared` runs the same pair with both
plans compiled before timing. `DistinctSQL` cycles through 10,000 different
numeric predicates. `AlternatingSQL` and `DistinctSQL` include parsing, validation, planning, execution,
typed cell access and close. SQL string generation happens before timing.

`MemorySearch` ranks one term. `MemorySearchChangingTerm` alternates
equal-length terms to check that the cached parse follows the current
argument. `MemorySearchTop10` checks the top ten rows among 2,048 matches
on a 4,096-row table. All three use a warm, unchanged in-memory text index.
Cold index construction, writes, complex TINQL and larger inputs can allocate.

`MemoryPoint/Pool` includes
Go’s `database/sql` adapter. `MemoryView` measures repeated queries over a
small, unchanged input. A write invalidates the retained scan snapshot.
`MemoryConflict` inserts an existing key and keeps the original row.
`MemoryMutationCTE` updates a row and returns its new value.
`MemoryMaterializedRefresh` replaces a view’s stored rows.

Run `go test . ./sql/driver -run 'Test(Memory|SessionQueryInto|EmbeddedJSON|EmbeddedRecompile).*ZeroAlloc'` without the race
detector to check the warm allocation guarantees independently of timing.

## Distributed scans and procedure results

```sh
GOEXPERIMENT=simd go test ./gateway -run '^$' -bench '^Benchmark(DistributedStream(Select|Aggregate|Join|Outer|Multi|Mixed|Window.*|Order)|ParticipantPageHistory.*|DistributedProcedureExportedFetch|DistributedNativeProcedureResults|JoinReplay)$' -benchmem -benchtime=1000x -count=3
GOEXPERIMENT=simd go test . ./sql/driver -run '^$' -bench '^Benchmark(RemoteProcedureResultSets|ProcedureMultipleResults|ProcedureSpillSeek|ProcedurePaged.*)$' -benchmem -benchtime=1000x -count=3
GOEXPERIMENT=simd go test . ./sql/driver ./query -run '^$' -bench '^Benchmark(RemoteProcedureResultSetsCold|ProcedureMultipleResultsCold|ProcedurePortalOpen|PortalSpoolFreshFiles)$' -benchmem -benchtime=100x -count=3
GOEXPERIMENT=simd go test ./query -run '^$' -bench '^BenchmarkAggregatePagesStream$' -benchmem -benchtime=100x -count=3
GOEXPERIMENT=simd go test ./gateway -run '^$' -bench '^BenchmarkDistributedStreamGroup$' -benchmem -benchtime=100x -count=3
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkRemoteProcedureResultSetsCold$' -benchmem -benchtime=1x -count=1
GOEXPERIMENT=simd go test ./sql/driver -run '^$' -bench '^BenchmarkProcedurePortalOpen$/spill$' -benchmem -benchtime=1x -count=1
```

The scan fixtures use staged writes and in-process participants. Compare
the materialized and paged runs of the same prepared query. The first-row
case closes early. The full-drain cases include all output rows. These
fixtures exclude network latency, durable commits and RF3 replication.
Cold buffers can contribute bytes even when average allocations round
down to zero. Run `TestDistributedStreamWorkspaceReuse` and
`TestDistributedStreamJoinWarm` without the race detector to check reuse.

The history benchmark seeks a 32-key page near the end of 1,024 and
65,536 tracked keys. It excludes the shard RPC. The prepared fetch test
reads the first row of an already open cursor. The multiple-result tests
include the transaction, opening three cursors, consuming all four results
including the initial output row, and rollback. The remote version includes
loopback TCP. Its three small cursors fit in the `CALL` reply, so the
transaction uses three round trips including `BEGIN` and `ROLLBACK`.
The distributed native case uses a different fixture. It opens two cursors, drains them and
runs `CLOSE ALL` inside one existing transaction.

`JoinReplay` reads four previously saved 32-row pages from memory or a
temporary file. `ProcedureSpillSeek` fetches one row by absolute position
from a 100,000-row disk cursor. Both exclude file creation and initial
writes. Run `TestProcedurePortalSpill` to exercise a projection larger
than the former 64 MiB storage limit.

`ProcedurePagedOpen` opens and closes a 1,024-row SQL cursor in an
existing transaction. `ProcedurePortalOpen` builds a new snapshot from
generated integer rows and includes writes and cleanup in the spill case.
Byte blocks and up to 16 empty anonymous files can be reused between
iterations. `PortalSpoolFreshFiles` forces a new pair of files every
iteration and closes them without writing any rows.
`RemoteProcedureResultSetsCold` times the first transaction on each fresh
connection after setup, DDL and preparation.

### Cursor and join measurements

Apple M4 Max, darwin/arm64, SIMD enabled, `GOMAXPROCS=5`. These are
medians of three 1,000-iteration runs. Times cover the fixtures above.
The last two columns report allocation traffic per operation, including
amortized startup costs. The Go benchmark rounds allocation counts down.
These figures do not measure peak RSS or disk usage.

| Workload | Materialized | Paged | Paged B/op | Paged allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Two-way cross, 65 × 65 | 1,170 µs | 878 µs | 37 | 0 |
| Full outer, 65 × 65 | 226 µs | 179 µs | 37 | 0 |
| Three-way cross, 13³ | 920 µs | 727 µs | 3 | 0 |
| Full then left self-join, 13 rows per input | 48.0 µs | 27.4 µs | 25 | 0 |
| Short lookahead, 97 rows | 245 µs | 63.1 µs | 7 | 0 |
| 80-row lookahead, 97 rows | 248 µs | 66.4 µs | 7 | 0 |
| Aggregate | 160 µs | 14.4 µs | 7 | 0 |
| Ordered scan | 582 µs | 116 µs | 66 | 0 |

The mixed join shares a single input page across aliases. Materializing it
used 54,757 B and 264 allocations per query. The short lookahead combines
`LEAD(n,3,-1)` with a running sum ending two rows ahead. The distant case
uses 80 for both.

| Prepared operation | Time | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| Three cursors in memory, including transaction | 1.73 µs | 0 | 0 |
| Same transaction over loopback TCP | 64.5 µs | 0 | 0 |
| Two distributed cursors in an open transaction | 3.70 µs | 141 | 0 |
| Absolute fetch from a spilled cursor | 0.90 µs | 4 | 0 |
| Open and close 1,024 rows in memory | 72.1 µs | 1 | 0 |
| Open and close 1,024 durable rows | 298 µs | 267 | 0 |
| Durable columnar, 1,024 rows | 295 µs | 89 | 0 |
| Same scan with one pending update | 279 µs | 180 | 0 |
| Partial ownership, 256 physical rows | 61.6 µs | 71 | 0 |
| In-memory LEFT self-join, 128 rows | 143 µs | 189 | 0 |
| Durable LEFT self-join, 128 rows | 164 µs | 407 | 0 |
| In-memory LEAD by 80, 1,024 rows | 523 µs | 619 | 0 |
| In-memory ROW_NUMBER, 69 rows after offset | 31.7 µs | 52 | 0 |
| In-memory count and sum, 1,024 rows | 151 µs | 76 | 0 |

The ownership benchmark pins a split read cut and opens the cursor
directly on the prepared source. It excludes routing and replication.
The other local OPEN benchmarks include the procedure call and CLOSE.
Setup and transaction creation are outside those timers.

### Cold cursors and spill costs

Seven paired runs against `3c9f0d77` used 1,000 warm TCP transactions,
150 first transactions on new connections and 100 spills per run.
Connection setup, DDL and preparation finish before timing starts.

| Operation | Main | Updated | Updated B/op | Updated allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Warm TCP transaction | 89.4 µs | 72.0 µs | 0 | 0 |
| First transaction per connection | 92.7 µs | 80.7 µs | 0 | 0 |
| Spill 20,000 integers and close | 5.08 ms | 1.71 ms | 0 | 0 |

For process startup effects, run each of the two single-iteration commands
above nine times in separate processes. The medians below include the first
use of the buffers. The first TCP transaction is sensitive to scheduling.
These historical measurements used a timer that restarted after
connection teardown. One of nine TCP samples included a 16-byte event.
The current benchmark times only the transaction, from `BEGIN` through
`ROLLBACK`, including `CALL` and draining all result sets. Independent
counters around that interval reported zero bytes across 120 fresh
processes. With the corrected timer, all 300 subsequent single-iteration
runs reported zero bytes and zero allocations. Their median was 182 µs.
Connection setup, preparation and teardown can allocate.

| First use | Main time | Updated time | Main bytes / allocations | Updated bytes / allocations |
| --- | ---: | ---: | ---: | ---: |
| Prepared TCP transaction | 231 µs | 227 µs | 13,408 / 21 | 0 / 0 |
| Spill 20,000 integers | 13.5 ms | 2.73 ms | 614,488 / 66 | 0 / 0 |

File creation times varied with disk load. An earlier five-process
comparison measured 1.56 ms and 1.18 ms for the same spill. The
first TCP transaction measured 246 µs and 270 µs in that comparison.
The single-call samples do not establish a TCP latency improvement.

The fixed-width example writes 160,000 bytes including row checksums.
The process reserves 144 KiB of pointer-free block storage, a small
cursor slot and a 256-cell prefix with 4 KiB of payload. The small TCP
result path reserves about 10 KiB across the client and server. These
buffers have one owner at a time. Additional owners can borrow
[bounded shared scratch](../reference/limits.md#query-sql-and-pgwire).
Growing buffers, exhausting idle capacity or using the portable file path
can allocate.

### Multiway joins and grouped results

The local cursor joins the same input three times with a full join followed
by a left join. The 35-row case fits in a single page per input. The
67-row case enumerates combinations of smaller pages. All four cases
reported zero allocations per operation over 1,000 iterations.

| Rows per input | In memory | Durable |
| --- | ---: | ---: |
| 35 | 64.3 µs | 59.8 µs |
| 67 | 1.63 ms | 1.51 ms |

The reducer processes 1,024 rows in 16 pages. The gateway fixture uses
257 distinct keys, a `HAVING` predicate and in-process participants.
The spill case sets a 16 KiB intermediate budget. The table shows medians
of three runs of 100 iterations. Bytes include arena
growth and temporary file handling across the operation.

| Workload | Time | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| Reducer, 8 groups | 124 µs | 528 | 0 |
| Reducer, 1,024 groups | 4.24 ms | 812 | 0 |
| Gateway, 257 groups in memory | 208 µs | 791 | 0 |
| Gateway, 257 groups with forced spill | 1.23 ms | 981 | 0 |

Before packing sorted runs into shared files, the forced gateway spill
took 18.3 ms and 1,023 allocations per operation. The 1,024-group
reducer took 1.80 ms and 168 allocations. The latter was slower in
the repeat run. Disk load varied between these measurements. Use
`TestDistributedStreamGroupReuse` to check warmed allocations on Linux
and macOS. The next section covers the separate costs of overlapping
queries and merges that exceed a single level.

### Overlapping readers and multi-pass spills

```sh
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./query -run '^$' -bench '^Benchmark(GroupOverlapWarm|AggregatePagesStreamWarm|PortalSpoolWideWarm)$' -benchtime=100x -count=3 -benchmem
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./sql/driver -run '^$' -bench '^Benchmark(ProcedureWideSpillWarm|ProcedureReportsOverlapping|ProcedureDetachedWideHeaders)$' -benchtime=100x -count=3 -benchmem
GOEXPERIMENT=simd GOMAXPROCS=5 go test . ./sql/driver -run '^$' -bench '^Benchmark(RemoteReportsConcurrent|ProcedureScratchConcurrent)$' -benchtime=1000x -count=3 -benchmem
```

`GroupOverlapWarm` holds all readers open before draining any one of
them. Each reader groups 257 distinct keys and checks the key and sum.
The spill cases use a 16 KiB intermediate budget. The 4,096-group
fixture checks that more than 64 runs were written. Both sorts can
merge through multiple levels.

For the memory comparison, each binary ran the same fixture in a
separate process. The table shows medians of three alternating runs
against `b1e1a0fd`, using 20 iterations for overlapping readers and
five for the larger group count. Peak RSS from `/usr/bin/time -l`
includes the test binary, Go runtime and fixture. Each operation in
the first two rows processes all eight readers.

| Workload | Previous allocs/op | Updated allocs/op | Previous peak RSS | Updated peak RSS |
| --- | ---: | ---: | ---: | ---: |
| 8 readers, in memory | 252 | 0 | 24.25 MiB | 21.14 MiB |
| 8 readers, forced spill | 2,296 | 0 | 23.52 MiB | 19.91 MiB |
| 4,096 groups, multi-pass spill | 14,138 | 0 | 24.72 MiB | 19.73 MiB |

One updated in-memory RSS run recorded a single 16-byte allocation
across 20 iterations. All six updated spill runs reported zero total
allocated bytes. Disk load varied substantially. The three multi-pass
runs ranged from 112 ms to 2.25 s per operation before the change and
18.5 to 160 ms after it. A separate three-run test with 100 iterations
and `GOMAXPROCS=3` measured 9.97 ms per operation after the change.

All 42 batches of 100 warmed query operations reported zero total heap
bytes and allocations. This includes four overlapping text snapshots,
a 128-column integer projection and a 64-column projection containing
20 KiB of text. A separate 32-column procedure opens 640 rows, fetches
row 319 and closes the spilled cursor. Its median was 1.57 ms in memory
and 1.80 ms on durable storage. All six 100-operation batches reported
zero total bytes and allocations.

The concurrent benchmarks run eight goroutines. Each completes five
warmup operations before the timed batch begins. Across three batches
of 1,000 iterations each, the median time per eight operations was
6.84 µs for registry and snapshot acquisition, use and release, and
151 µs for eight independent prepared loopback transactions. All three
local batches and two TCP batches measured zero total heap allocations.
The other TCP batch included 18 allocations totaling 15,960 bytes,
consistent with three Go runtime thread starts. These process-wide
counters include scheduler activity. They give no guarantee of zero
allocations at arbitrary concurrency.

### Cursor reuse under contention

The following measurements compare the same fixtures against `f4357181`
on an Apple M4 Max. One overlap operation holds every listed session
open before releasing any buffers. The scratch benchmark exercises
client memory only. TCP transactions are measured separately.

| Warm operation | Previous B/op | Previous allocs/op | Updated B/op | Updated allocs/op |
| --- | ---: | ---: | ---: | ---: |
| 8 overlapping client leases | 0 | 0 | 0 | 0 |
| 16 overlapping client leases | 12,096 | 14 | 0 | 0 |
| 32 overlapping client leases | 39,744 | 46 | 0 | 0 |
| 64 overlapping client leases | 95,040 | 110 | 0 | 0 |
| Snapshot of eight rows with 1,025 integers each | 65,680 | 2 | 0 | 0 |
| Snapshot with one 128 KiB value | 139,264 | 1 | 0 | 0 |
| Eight 1,025-column rows with 96 KiB of text each | 738,432 | 37 | 0 | 0 |

Both 10,000-round client runs reported zero total heap bytes at each
size with overlapping leases and with concurrent workers. The oversized
snapshots also reported zero bytes across two 100-operation batches,
including forced spills. These fixtures fit the [shared idle budgets](../reference/limits.md#query-sql-and-pgwire).
Cold growth, larger values and changes in the mix of row widths can
still allocate. No query waits for another session to return a buffer.

A 512-column procedure returning 48 rows through an exported cursor
also ran without heap allocations across 100 prepared executions.
The 512-column, 16-row detached header benchmark fell from 92,864 bytes
and nine allocations per operation to zero. The 32-session procedure
scratch benchmark fell from 697,732 bytes and 69 allocations to zero.

For grouped reads, each reader holds 257 groups. A forced spill sets
the intermediate budget to 16 KiB. Readers stay open together until
every reader has produced a page. Each cell below reports a median
from three fresh processes per build with `GOMAXPROCS=5`. Peak RSS
includes the Go runtime and fixtures. Times include concurrent compiler
load and varied substantially across runs.

| Readers | Allocs/op before → after | Peak RSS before → after | Time per round before → after |
| --- | ---: | ---: | ---: |
| 32 in memory | 864 → 0 | 43.02 → 33.11 MiB | 25.8 → 28.7 ms |
| 32 spilling | 6,936 → 0 | 33.25 → 27.05 MiB | 157 → 135 ms |
| 64 spilling | 16,163 → 0 | 44.89 → 34.97 MiB | 363 → 243 ms |

The 32-reader runs used eight rounds each and the 64-reader runs used
five. All nine updated batches reported zero total heap bytes.

For prepared loopback transactions, the server can now read the header
and a short body together. It preserves any pipelined bytes for the
next request. Run the following to measure both TCP and local reuse.

```sh
GOEXPERIMENT=simd GOMAXPROCS=5 go test . -run '^$' -bench '^BenchmarkRemoteReportsConcurrent$' -benchmem -benchtime=1000x -count=3
GOEXPERIMENT=simd GOMAXPROCS=3 go test . -run '^$' -bench '^BenchmarkRemoteScratch' -benchmem -benchtime=10000x -count=2
GOEXPERIMENT=simd GOMAXPROCS=3 go test ./query ./sql/driver -run '^$' -bench '^Benchmark(PortalSpoolOversizedWarm|ProcedureDetachedWideHeaders|ProcedureScratchOverlapping|ProcedureWideSpillWarm|ProcedureReportsOverlap32)$' -benchmem -benchtime=100x
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./query -run '^$' -bench '^BenchmarkGroupOverlapWarm$' -benchmem -benchtime=8x
```

Check `net-threads/batch` alongside `bytes/batch` and `allocs/batch`.
A run of 1,000 rounds with eight TCP sessions reproduced 15,960 bytes
and 18 allocations while the Go runtime added three threads. The
allocation profile attributed 5,320 bytes per thread to runtime thread
creation on this machine. A rounded zero in `allocs/op` can hide this
cost. The process totals include it.

Across three consecutive 1,000-round batches in one process, the
updated TCP benchmark reported the following totals. Each session
executes one transaction per round.

| Sessions | Bytes in batches 1 / 2 / 3 | New threads in batches 1 / 2 / 3 |
| --- | ---: | ---: |
| 8 | 5,320 / 5,320 / 0 | 1 / 1 / 0 |
| 16 | 0 / 5,320 / 0 | 0 / 1 / 0 |
| 32 | 0 / 0 / 10,640 | 0 / 0 / 2 |

In a separate comparison across three fresh processes per build,
median times for 8, 16 and 32 transactions per round went from
1.63, 3.42 and 4.94 ms to 1.78, 3.08 and 5.05 ms respectively.
Concurrent builds made these results too variable to establish a
latency improvement.

### Checking for occasional allocations

```sh
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./query . ./gateway ./sql/driver -run '^$' -bench '^Benchmark(AggregatePagesStream|DistributedStreamGroup|ProcedurePagedMultiJoin|RemoteProcedureResultSets)Warm$' -benchmem -benchtime=500x -count=3
```

The warm benchmarks prime each fixture five times and measure the
change in process-wide Go heap counters across the entire batch.
`allocs/batch` and `bytes/batch` expose occasional allocations that
round down to zero per operation. They include runtime and concurrent
goroutine activity. They exclude the memory already held by the fixture.

After reusing the write window across the two sort orders and binding
participant and result capabilities during setup, all 27 batches of
500 operations reported 0 bytes and 0 allocations per batch on the M4
Max. The table shows median operation times for these warm batches.

| Workload | Warm time per operation |
| --- | ---: |
| Prepared TCP transaction | 67.2 µs |
| In-memory mixed join, 35 / 67 rows | 71.1 µs / 2.29 ms |
| Durable mixed join, 35 / 67 rows | 55.2 µs / 1.41 ms |
| Reducer, 8 / 1,024 groups | 76.3 µs / 2.06 ms |
| Gateway, 257 groups in memory / forced spill | 94.1 µs / 829 µs |

## Native SQL storage and point operations

```sh
GOEXPERIMENT=simd go test -run '^$' -bench '^BenchmarkNativeSQLRows$' -cpu=1 -count=1 -benchmem -benchtime=250ms .
```

The benchmark loads 16,384 and 65,536 rows with scores and four repeating
team names. The `primary` case uses integer keys. Both `team` and `mutate`
add an index on the team. The `text` case uses keys such as `item-123`.
Prepared point operations rotate through keys. Updates change the score
except in `mutate`, which changes the indexed team on every visit. The benchmark
builds the lookup keys after measuring storage and before timing the reads.
File runs reopen before timing.
Each update commits separately. Compare the total file sizes of `team` and
`primary` to estimate the cost of adding that index, including any change in
the primary leaf layout. Free space retained for reuse also counts.

To compare prepared integer primary-key reads with the native SQLite C API,
run the following commands on the same idle host. The SQLite program needs
a POSIX system with SQLite headers and a C compiler.

```sh
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkNativeSQLRows$/(memory|file)/(primary|team)/^65536$/^read$' -benchmem -cpu=1 -count=3 -benchtime=300ms
tmp=$(mktemp -d)
cc -O3 scripts/bench/sqlite-point.c -lsqlite3 -o "$tmp/point"
"$tmp/point"
```

Both programs load 64 rows per insert, reopen file databases and verify
the score on every read. SQLite uses WAL with full synchronization and
warms up for one traversal. Go calibrates its timed loop after one lookup.
The `team` case measures the effect of an extra index on the same ID query.
It does not time a lookup by team. SQLite reports the change in page-cache
usage during the load. Compare file sizes directly, and interpret the memory
counters separately because they cover different parts of each process.

### High-cardinality secondary index and process memory

For the durable comparison, use a fresh directory per sample. On macOS,
`/usr/bin/time -l` reports peak resident bytes for each process. On Linux,
use GNU time with `-v` and convert maximum RSS from KiB.

```sh
tmp=$(mktemp -d)
export GOMAXPROCS=6
GOEXPERIMENT=simd go build -o "$tmp/vdb" ./scripts/bench/dense
cc -O3 scripts/bench/sqlite-point.c -lsqlite3 -o "$tmp/sqlite"
for order in 0 1 random; do
  export DENSE_SHUFFLE=$order
  for engine in vdb sqlite; do
    path="$tmp/$engine-$order"
    /usr/bin/time -l "$tmp/$engine" "$path" idle
    /usr/bin/time -l "$tmp/$engine" "$path-base.db" base
    /usr/bin/time -l "$tmp/$engine" "$path-indexed.db" indexed
    /usr/bin/time -l "$tmp/$engine" "$path-indexed.db" read
    /usr/bin/time -l "$tmp/$engine" "$path-indexed.db" queries
    /usr/bin/time -l "$tmp/$engine" "$path-grouped.db" grouped
  done
done
```

Both programs load 16,384 rows in 64-row autocommit statements. Team keys
are distinct four-digit hex strings. Order `0` uses increasing keys,
`1` uses a fixed modular permutation with repeating gaps, and `random`
uses a deterministic Fisher–Yates shuffle with xorshift32 seeded at 42.
The same key set appears in each run. Report all three separately.
The optional `grouped` stage uses four 16-row statements per explicit
transaction on an indexed table. Both load styles commit 256 times.
SQLite uses WAL, synchronous FULL and requests fullfsync on macOS.
Load timing excludes schema setup, prepare and close. A separate process
reopens the indexed database, warms each query for one traversal and checks
every score in a second timed traversal. Go allocation counts cover only
the timed traversals. Peak RSS includes runtime, buffers and key generation.
The `idle` stage exits before opening a database and provides a separate
process baseline. Report absolute RSS for each stage.

The `queries` stage checks the result count and sum of returned scores for
a 128-row primary range, an inner self-join on that key over the same range,
and SUM over all scores. Each prepared statement runs twice to warm up
and 32 times for timing. The printed Go allocation totals cover all 32
iterations. Compare these numbers only with the corresponding SQL shape.
A primary-key self-join does not measure join fan-out or arbitrary joins.

Sum logical lengths after close for the database and VibeDB table files
including recovery journals. Record any remaining SQLite WAL and shared
memory files separately. Subtract the unindexed total from the indexed
total for each order. This includes reusable space and layout changes.
Report medians over at least three fresh runs. For sparse files, also
sum allocated blocks across the same files (on macOS, multiply the
`stat -f %b` count by 512 bytes). Sample after closing the read processes.
A smaller encoded posting list can leave the file length unchanged when
the allocator retains reusable extents.

To separate device latency from the amount of sync work, run
`go test -count=1 -v -run '^TestPrimaryBatchTopologyIndexedSplitSyncs$' ./store/durable`.
The test records data barriers, durable root writes, journal record syncs
and journal header syncs for 16 indexed batches of 64 rows. Each batch
must retain its own journal record sync.

### Interpreting Go memory counters

Run in isolation. `heap-B/row` and `scan-B/row` measure changes in live Go heap
and scannable heap after GC between the empty schema and the loaded table.
They exclude the empty session's fixed cost and memory outside the Go heap.
`stack-B` measures Go stack space reserved across the process. `stack-delta-B`
measures its change from the empty table. `stack-scan-B` is the runtime's
estimate of stack bytes scanned at the last GC. All three are process totals.
`file-B/row` sums file lengths after a clean close, including indexes, catalog
and journal. Repeated values compress well. Test your own data before sizing
a deployment.

Use a fixed update count to include occasional checkpoint work. For example,
the following command changes an indexed value on each commit.

```sh
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkNativeSQLRows$/^file$/^mutate$/^16384$/^update$' -cpu=1 -count=1 -benchmem -benchtime=8192x
```

`total-mallocs` and `total-alloc-B` count heap allocations and allocated bytes
across the update loop after one warm-up write. `mallocs/update` shows the
fractional average that `allocs/op` rounds down. These counters cover the whole
Go process. Run `go test . -run '^TestDurablePointCommit'` to check a
warmed block of 32 synchronous replacements and journal replay after process
exit. Setup, scratch growth, checkpoints and queries that need a full snapshot
can allocate. The write buffer reserves address space on demand and releases
it at table close. Include process RSS when comparing total memory.

File length and allocated space can differ. To measure allocated space on
macOS, sum `st_blocks * 512` for the same files after close. APFS can reserve
blocks beyond the end of a growing file. On a clean close, VibeDB releases
large excess reservations on eligible elastic tables. This work runs once
while the writer still holds the file lock. To measure its cost separately,
run `go test ./store/durable -run '^$' -bench '^BenchmarkFileCloseReservation$' -benchmem -benchtime=128x` on APFS.

## Comparison methods

| Method | Covers |
| --- | --- |
| [RF3 SQL comparison](crdb-sql-method.md) | Matched-durability RF3 SQL comparison against CockroachDB |
| [Physical-node SQL comparison](fused-node-sql-method.md) | Multi-group physical-node SQL comparison protocol |
| [Online scale-in/out qualification](seamless-scale-in-out-method.md) | 3 → 4 → 3 scaling under open-loop traffic (`seamless-scale-in-out.yml`) |

## Harnesses

- **Allocation gate (`bench/gate`):** `go run ./bench/gate` rejects `allocs/op`
  regressions and `>5%` `B/op` regressions against base.
- **Competitive suite (`bench/competitive`):** See
  [bench/competitive/README.md](../../bench/competitive/README.md),
  [COVERAGE.md](../../bench/competitive/COVERAGE.md), and
  [RESULTS.md](../../bench/competitive/RESULTS.md).
- **RF3 chaos (`bench/rf3chaos`):** External-process fault injection harness
  ([bench/rf3chaos/README.md](../../bench/rf3chaos/README.md)).

## CI fixtures

`format-research-2026-09-05/rank-affine/checksum-alignment-control/` is a small
control fixture consumed by `.github/workflows/fused-node-rf3.yml` when the
optional primary-format comparison job is triggered manually.

## SQL graph distance and typed inserts

```sh
go test ./gateway -run '^$' -bench '^Benchmark(UnifiedSQLSession|NamedSQLGraph)$' -benchmem -benchtime=10000x
go test . -run '^$' -bench '^Benchmark(RailGraph|MemoryForeignKey|MemoryUpdatePoint)$' -benchmem -benchtime=10000x -count=3
go test ./gateway -run '^$' -bench '^BenchmarkLiveRF3Graph$' -benchmem -benchtime=250x
go test ./sql/driver ./shardservice -run '^$' -bench '^Benchmark(DescribeSessionGraph|ReplicatedGraphProbe|GraphProbeWire)$' -benchmem
GOEXPERIMENT=simd go test ./internal/graphwalk ./graph -run 'TestPacked|TestExpansionTails' -bench '^Benchmark(GraphPacked|ShardExpand)$' -benchmem
go test ./graph/sqlgraph -run '^$' -bench '^BenchmarkExportRange$' -benchmem -benchtime=10x
go test . -run '^$' -bench '^BenchmarkEmbeddedGraph$' -benchmem -benchtime=10000x
go test . -run '^$' -bench '^Benchmark(PreparedInsert|RemoteTCP)$' -benchmem -benchtime=2000x -count=3
VIBEDB_CLUSTER_NODES=20480 GRAPH_MEMORY=128m bash scripts/bench/run-graph-cluster.sh
```

`RailGraph` measures a two-hop prepared query over current table rows.
`MemoryForeignKey` separates storage growth on insert from moving an
existing child between two populated parents. `MemoryUpdatePoint` changes
two equal-width values in alternation on a plain table.

`LiveRF3Graph` measures a prepared two-hop query across a vertex group
and two edge groups. All nine members, their WALs, TLS, quorum reads and
background Raft activity share the benchmark process. Setup and writes
are outside the timer. `DescribeSessionGraph` measures taking ownership of
the names and paths in a parsed declaration. `ReplicatedGraphProbe` isolates
indexed expansion at an already acquired read cut. Compare `1` and `paged`
for the same 64 targets in one reply and four replies respectively.
`GraphProbeWire` measures request encoding and decoding plus packed response
framing. `GraphPacked` compares
scalar and CPU-dispatched target checks on the same unaligned buffers.
Only the end-to-end benchmark includes consensus.

`UnifiedSQLSession` and `NamedSQLGraph` use the same two-hop query in memory,
on disk, at the gateway and through the gateway to three exported graph
shards over in-process pipes. The network case adds a native protocol hop
over another pipe. Both benchmarks exclude export. `ExportRange` measures
the one-time build and close of a mapped 4,096-vertex chain. It reports
the calculated file size per vertex separately from heap allocations.

`RemoteTCP` uses loopback TCP with an in-process server, so the counters
include both ends. It excludes connection setup, TLS and preparation.
`PreparedInsert` compares a changing boxed integer with a stable pointer
in the `-bound` cases. The benchmark includes growth of row storage,
indexes and journal buffers. Go truncates allocations per operation to
an integer. Check bytes and allocation profiles before interpreting a zero.

The embedded graph test compares the native reader with SQL on the same
four-hop path. The remote case uses two in-process pipes. The insert test
includes storage and commit work for each new row. It excludes preparation.

The Docker command creates four shard processes and one client with swap
disabled. Each process has a 128 MiB memory limit. The directed graph has
20,480 nodes and 20,971,520 edges, about 640 MiB of shard files. Each shard
file exceeds the memory available to its process. The SQL case checks the
40-hop result and verifies that all four shards received requests. The
client uses a file-backed queue and bitmap with scan pages enabled. Timing
starts after preparing the statement, touching each stream and reserving
page buffers. Memory peaks include setup. Containers share a host.

For a separate allocation run, set `DENSE_ALLOCS=1` on the Go load
command. It samples process-wide allocator counters around each prepared
Exec, excluding argument setup and explicit Begin and Commit calls. The
first call, splits and state slab refills are included. Run timings
separately because reading the counters pauses the runtime.

On macOS, set `DENSE_EXTRA_FULLSYNC=1` on the SQLite load command to
measure the cost of adding an explicit `F_FULLFSYNC` on the WAL after
each transaction. This preserves SQLite's own syncs and may duplicate
work. Report the control separately from stock SQLite. Neither timing
alone establishes power-loss equivalence.
