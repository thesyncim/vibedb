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
GOEXPERIMENT=simd go test ./gateway -run '^$' -bench '^Benchmark(DistributedStream.*|ParticipantPageHistory.*|DistributedProcedureExportedFetch|DistributedNativeProcedureResults|JoinReplay)$' -benchmem -benchtime=1000x -count=3
GOEXPERIMENT=simd go test . ./sql/driver -run '^$' -bench '^Benchmark(RemoteProcedureResultSets|ProcedureMultipleResults|ProcedureSpillSeek|ProcedurePaged.*)$' -benchmem -benchtime=1000x -count=3
GOEXPERIMENT=simd go test . ./sql/driver ./query -run '^$' -bench '^Benchmark(RemoteProcedureResultSetsCold|ProcedureMultipleResultsCold|ProcedurePortalOpen|PortalSpoolFreshFiles)$' -benchmem -benchtime=100x -count=3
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
Byte blocks and up to two empty anonymous files can be reused between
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
| Two-way cross, 65 × 65 | 1,064 µs | 833 µs | 37 | 0 |
| Full outer, 65 × 65 | 230 µs | 162 µs | 37 | 0 |
| Three-way cross, 13³ | 705 µs | 616 µs | 27 | 0 |
| Full then left self-join, 13 rows per input | 37.84 µs | 22.18 µs | 25 | 0 |
| Short lookahead, 97 rows | 221 µs | 59.4 µs | 7 | 0 |
| 80-row lookahead, 97 rows | 219 µs | 60.0 µs | 7 | 0 |
| Aggregate | 146 µs | 13.4 µs | 7 | 0 |
| Ordered scan | 569 µs | 127 µs | 65 | 0 |

The mixed join shares a single input page across aliases. Materializing it
used 54,739 B and 264 allocations per query. The short lookahead combines
`LEAD(n,3,-1)` with a running sum ending two rows ahead. The distant case
uses 80 for both.

| Prepared operation | Time | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| Three cursors in memory, including transaction | 1.50 µs | 3 | 0 |
| Same transaction over loopback TCP | 66.8 µs | 28 | 0 |
| Two distributed cursors in an open transaction | 3.39 µs | 141 | 0 |
| Absolute fetch from a spilled cursor | 1.39 µs | 4 | 0 |
| Open and close 1,024 rows in memory | 71.7 µs | 97 | 0 |
| Open and close 1,024 durable rows | 272 µs | 359 | 0 |
| Durable columnar, 1,024 rows | 234 µs | 182 | 0 |
| Same scan with one pending update | 243 µs | 275 | 0 |
| Partial ownership, 256 physical rows | 64.2 µs | 92 | 0 |
| In-memory LEFT self-join, 128 rows | 142 µs | 247 | 0 |
| Durable LEFT self-join, 128 rows | 164 µs | 466 | 0 |
| In-memory LEAD by 80, 1,024 rows | 479 µs | 646 | 0 |
| In-memory ROW_NUMBER, 69 rows after offset | 29.6 µs | 78 | 0 |
| In-memory count and sum, 1,024 rows | 128 µs | 102 | 0 |

The ownership benchmark pins a split read cut and opens the cursor
directly on the prepared source. It excludes routing and replication.
The other local OPEN benchmarks include the procedure call and CLOSE.
Setup and transaction creation are outside those timers.

Three alternating runs against `7cff70629` put the warm loopback median
at 135.8 µs before and 66.8 µs after. The first transaction on each new
connection includes both client and server work. Its median dropped from
174.7 µs and 63,994 B/op to 82.2 µs and 363 B/op. All three new runs
reported 0 allocations per operation. Startup, pool misses and concurrent
users can still allocate.

For ordinary point reads, seven paired runs of 5,000 iterations each
gave the following loopback medians. All four cases reported 0 allocs/op.

| RemoteTCP operation | Before | After |
| --- | ---: | ---: |
| In-memory QueryInto | 20.75 µs | 20.82 µs |
| In-memory prepared | 21.14 µs | 20.62 µs |
| Durable QueryInto | 23.67 µs | 23.17 µs |
| Durable prepared | 23.20 µs | 22.75 µs |

The following creation costs use three 100-iteration runs. Reusable
buffers and empty file handles can survive between iterations. Allocation
traffic understates memory occupied by a live snapshot.

| Operation | Time | B/op | Previous allocs/op | Current allocs/op |
| --- | ---: | ---: | ---: | ---: |
| First TCP transaction | 82.2 µs | 363 | 116 | 0 |
| First in-memory transaction | 4.63 µs | 227 | 92 | 0 |
| Snapshot of 2 rows | 0.39 µs | 13 | 3 | 0 |
| Snapshot of 1,000 rows | 44.4 µs | 714 | 4 | 0 |
| Spill 20,000 rows and close | 1.03 ms | 5,829 | 18 | 0 |

In paired runs, the 1,024-row in-memory scan fell from 223 to 71.7 µs.
The durable scan went from 275 to 272 µs. The 20,000-row spill fell from
1.48 to 1.03 ms. Creating and closing two fresh files without writing
rows still took 186 µs and 14 allocations.

To measure first use without reuse across iterations, run each benchmark
in its own process with `-benchtime=1x -count=1`. A single fresh-process
TCP transaction took 21 allocations and 13,408 bytes, down from 123 and
68,912. A first 20,000-row spill used 67 allocations and 614,504 bytes,
up from 66 and 613,624. That includes the blocks used to stage rows before
the spill threshold. These single observations illustrate startup costs
and should not be used to estimate steady-state throughput.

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
