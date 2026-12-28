# Cursor and spill measurements

[Documentation](../README.md) / [Benchmark recipes](README.md#distributed-scans-and-procedure-results) · [Performance guide](../performance.md)

The experiments below isolate different measurement boundaries. For example,
64 concurrent sessions can reuse client buffers with zero heap allocations
while a loopback TCP run still allocates when the Go runtime spawns new OS
threads. Check what each timer and counter includes before comparing rows, and
note that `0` in `allocs/op` is a rounded average rather than proof of zero
allocations.

| Focus | Experiment |
| --- | --- |
| Overlapping sessions, wide rows, and TCP thread growth | [Cursor reuse under contention](#cursor-reuse-under-contention) |
| Multi-pass sort merges and peak RSS | [Overlapping readers and multi-pass spills](#overlapping-readers-and-multi-pass-spills) |
| Single allocations hidden by per-operation rounding | [Checking for occasional allocations](#checking-for-occasional-allocations) |
| Work avoided by paging versus materialization | [Cursor and join measurements](#cursor-and-join-measurements) |
| First-use cost on new connections and spill files | [Cold cursors and spill costs](#cold-cursors-and-spill-costs) |
| Spill behavior during local and gateway aggregation | [Multiway joins and grouped results](#multiway-joins-and-grouped-results) |

Each comparison is paired with the baseline revision noted in its section.
Several older runs omit a target revision or machine specification; treat them
as historical observations and rerun the relevant command before making
capacity decisions.

## How to read the tables

| Column or term | Meaning |
| --- | --- |
| `B/op`, `allocs/op` | Go `-benchmem` averages across iterations in a single run. Because `allocs/op` is truncated to an integer, one allocation across 500 operations reports as 0. |
| `bytes/batch`, `allocs/batch` | Process-wide `TotalAlloc` and `Mallocs` deltas over the full timed batch after five untimed warmups, capturing every goroutine including the runtime scheduler. |
| `net-threads/batch` | Operating-system threads created by the Go runtime during the batch. |
| Previous, Main, before | The baseline commit named in that section (`f4357181`, `b1e1a0fd`, or `3c9f0d77`). |
| Updated, after | The build compared against the baseline. This page does not record the candidate revision hash. |
| Peak RSS | Maximum resident set size of the entire test process reported by `/usr/bin/time -l`, including the Go runtime and test fixture. |

The three batch counters are collected by
[`internal/benchalloc`](../../internal/benchalloc/measure.go). Each section
links to its reproduction command, which measures the current checkout on your
hardware; compare matched before-and-after runs locally rather than expecting
identical numbers.

## Cursor reuse under contention

These measurements compare identical fixtures against `f4357181` on an Apple
M4 Max. Each overlap iteration keeps every listed session open simultaneously
before releasing buffers. The scratch benchmark exercises client memory only,
while TCP transactions are timed separately.

| Warm operation | Previous B/op | Previous allocs/op | Updated B/op | Updated allocs/op |
| --- | ---: | ---: | ---: | ---: |
| 8 overlapping client leases | 0 | 0 | 0 | 0 |
| 16 overlapping client leases | 12,096 | 14 | 0 | 0 |
| 32 overlapping client leases | 39,744 | 46 | 0 | 0 |
| 64 overlapping client leases | 95,040 | 110 | 0 | 0 |
| Snapshot of eight rows with 1,025 integers each | 65,680 | 2 | 0 | 0 |
| Snapshot with one 128 KiB value | 139,264 | 1 | 0 | 0 |
| Eight 1,025-column rows with 96 KiB of text each | 738,432 | 37 | 0 | 0 |

At every session count, both 10,000-round client runs reported zero total heap
bytes for overlapping leases as well as concurrent workers. Both 100-operation
batches of oversized snapshots also reported zero bytes, including forced
spills. These fixtures fit within the [shared idle budgets](../reference/limits.md#query-sql-and-pgwire)
without blocking on another session to return a buffer, though cold growth,
larger values, or shifting row widths can still allocate.

A 512-column procedure returning 48 rows via an exported cursor likewise ran
with zero heap allocations across 100 prepared executions. The 512-column,
16-row detached header benchmark dropped from 92,864 bytes and nine allocations
per operation to zero, and the 32-session procedure scratch benchmark dropped
from 697,732 bytes and 69 allocations to zero.

In the grouped-read fixture, each reader tracks 257 groups, forced spills cap
the intermediate budget at 16 KiB, and all readers remain open until every
reader has emitted a page. Each cell reports the median of three fresh
processes per build with `GOMAXPROCS=5`. Peak RSS covers the Go runtime and
fixtures, and elapsed times reflect concurrent compiler load on the host.

| Readers | Allocs/op before → after | Peak RSS before → after | Time per round before → after |
| --- | ---: | ---: | ---: |
| 32 in memory | 864 → 0 | 43.02 → 33.11 MiB | 25.8 → 28.7 ms |
| 32 spilling | 6,936 → 0 | 33.25 → 27.05 MiB | 157 → 135 ms |
| 64 spilling | 16,163 → 0 | 44.89 → 34.97 MiB | 363 → 243 ms |

The 32-reader cases ran eight rounds each and the 64-reader case ran five; all
nine updated batches recorded zero total heap bytes.

For prepared loopback transactions, the server now reads the request header
together with a short body while preserving any pipelined bytes for the next
request. The [reproduction commands](README.md#cursor-reuse-under-contention)
isolate these paths.

Always inspect `net-threads/batch` alongside `bytes/batch` and
`allocs/batch`. One 1,000-round run with eight TCP sessions recorded 15,960
bytes and 18 allocations while the Go runtime created three OS threads, and
allocation profiling attributed 5,320 bytes per thread to runtime thread
creation on this machine. A rounded `0` in `allocs/op` hides that cost,
whereas process-wide batch totals capture it.

Across three consecutive 1,000-round batches in a single process, where each
session runs one transaction per round, the updated TCP benchmark reported:

| Sessions | Bytes in batches 1 / 2 / 3 | New threads in batches 1 / 2 / 3 |
| --- | ---: | ---: |
| 8 | 5,320 / 5,320 / 0 | 1 / 1 / 0 |
| 16 | 0 / 5,320 / 0 | 0 / 1 / 0 |
| 32 | 0 / 0 / 10,640 | 0 / 0 / 2 |

In a separate comparison across three fresh processes per build, median times
for 8, 16, and 32 transactions per round shifted from 1.63, 3.42, and 4.94 ms
to 1.78, 3.08, and 5.05 ms respectively. Because concurrent builds were active
during sampling, these variations do not establish a latency improvement.

## Overlapping readers and multi-pass spills

Rerun these workloads with the [overlap commands](README.md#overlapping-readers-and-multi-pass-spills).

`GroupOverlapWarm` keeps every reader open until all of them have started,
with each reader grouping 257 distinct keys and verifying both key and sum.
The spill configuration caps the intermediate budget at 16 KiB, and the
4,096-group fixture verifies that more than 64 runs were written so merges can
span multiple levels.

To compare memory footprints, each binary executed the same fixture in its own
process across three alternating runs against `b1e1a0fd` (20 iterations for
overlapping readers, five for the 4,096-group case). Peak RSS from
`/usr/bin/time -l` includes the test binary, Go runtime, and fixture, and each
operation in the first two rows drives all eight readers together.

| Workload | Previous allocs/op | Updated allocs/op | Previous peak RSS | Updated peak RSS |
| --- | ---: | ---: | ---: | ---: |
| 8 readers, in memory | 252 | 0 | 24.25 MiB | 21.14 MiB |
| 8 readers, forced spill | 2,296 | 0 | 23.52 MiB | 19.91 MiB |
| 4,096 groups, multi-pass spill | 14,138 | 0 | 24.72 MiB | 19.73 MiB |

One updated in-memory RSS run recorded a single 16-byte allocation across 20
iterations, while all six updated spill runs reported zero total allocated
bytes. Disk contention varied widely: the three multi-pass runs spanned 112 ms
to 2.25 s per operation before the change and 18.5 to 160 ms afterward. A
separate three-run measurement with 100 iterations and `GOMAXPROCS=3` measured
9.97 ms per operation after the change.

All 42 batches of 100 warmed query operations—covering four overlapping text
snapshots, a 128-column integer projection, and a 64-column projection with
20 KiB of text—reported zero total heap bytes and zero allocations. A separate
32-column procedure that opens 640 rows, fetches row 319, and closes the
spilled cursor ran at a median of 1.57 ms in memory and 1.80 ms on durable
storage, with zero total bytes and zero allocations across all six
100-operation batches.

The concurrent benchmarks launch eight goroutines, each completing five warmup
operations before timing starts. Across three batches of 1,000 iterations,
median latency per eight operations was 6.84 µs for registry and snapshot
acquisition, use, and release, and 151 µs for eight independent prepared
loopback transactions. All three local batches and two of the three TCP
batches recorded zero total heap allocations; the remaining TCP batch saw 18
allocations totaling 15,960 bytes, matching three Go runtime thread starts.
Because process-wide counters include scheduler activity, these results do not
guarantee zero allocations at arbitrary concurrency.

## Checking for occasional allocations

Rerun this suite with the [warm batch command](README.md#checking-for-occasional-allocations).

Each warm benchmark runs five priming iterations and then measures process-wide
Go heap counter deltas across the entire batch. Reporting `allocs/batch` and
`bytes/batch` exposes rare allocations that would round down to zero per
operation; the deltas include runtime and concurrent goroutine activity while
excluding memory already retained by the fixture.

After reusing the write window across both sort orders and binding participant
and result capabilities during setup, all 27 batches of 500 operations on the
M4 Max reported 0 bytes and 0 allocations per batch, with the median operation
times below.

| Workload | Warm time per operation |
| --- | ---: |
| Prepared TCP transaction | 67.2 µs |
| In-memory mixed join, 35 / 67 rows | 71.1 µs / 2.29 ms |
| Durable mixed join, 35 / 67 rows | 55.2 µs / 1.41 ms |
| Reducer, 8 / 1,024 groups | 76.3 µs / 2.06 ms |
| Gateway, 257 groups in memory / forced spill | 94.1 µs / 829 µs |

## Cursor and join measurements

These medians summarize three 1,000-iteration runs on an Apple M4 Max
(darwin/arm64, SIMD enabled, `GOMAXPROCS=5`); see the
[scan fixtures](README.md#distributed-scans-and-procedure-results) for timing
boundaries. The final two columns report per-operation allocation traffic
including amortized startup costs, with allocation counts truncated by Go
benchmark reporting. Peak RSS and disk usage are not measured here.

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

The mixed join shares a single input page across aliases; materializing it
cost 54,757 B and 264 allocations per query. The short lookahead combines
`LEAD(n,3,-1)` with a running sum ending two rows ahead, while the distant case
uses 80 for both offsets.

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

The ownership benchmark pins a split read cut and opens the cursor directly on
the prepared source, excluding routing and replication. The other local OPEN
benchmarks include the procedure call and `CLOSE`, with setup and transaction
creation outside the timer.

## Cold cursors and spill costs

Rerun these measurements with the [cold and first-use commands](README.md#cold-cursors-and-spill-costs).

Seven paired runs against `3c9f0d77` executed 1,000 warm TCP transactions,
150 first transactions on new connections, and 100 spills per run, with
connection setup, DDL, and statement preparation completed before timing.

| Operation | Main | Updated | Updated B/op | Updated allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Warm TCP transaction | 89.4 µs | 72.0 µs | 0 | 0 |
| First transaction per connection | 92.7 µs | 80.7 µs | 0 | 0 |
| Spill 20,000 integers and close | 5.08 ms | 1.71 ms | 0 | 0 |

The first-use comparison ran each workload across nine separate processes so
that medians include initial buffer use, although the first TCP transaction
remains sensitive to OS scheduling. Those historical measurements used a timer
that restarted after connection teardown, and one of the nine TCP samples saw
a 16-byte event. The current benchmark times only the transaction from `BEGIN`
through `ROLLBACK`—including `CALL` and draining all result sets—and
independent counters around that window recorded zero bytes across 120 fresh
processes. With the corrected timer, all 300 subsequent single-iteration runs
reported zero bytes and zero allocations with a median of 182 µs, while
connection setup, preparation, and teardown remain free to allocate.

| First use | Main time | Updated time | Main bytes / allocations | Updated bytes / allocations |
| --- | ---: | ---: | ---: | ---: |
| Prepared TCP transaction | 231 µs | 227 µs | 13,408 / 21 | 0 / 0 |
| Spill 20,000 integers | 13.5 ms | 2.73 ms | 614,488 / 66 | 0 / 0 |

File creation time depends heavily on disk load. An earlier five-process run
measured 1.56 ms and 1.18 ms for the same spill and 246 µs and 270 µs for the
first TCP transaction, so these single-call samples do not establish a TCP
latency improvement.

The fixed-width workload writes 160,000 bytes including row checksums. The
process reserves 144 KiB of pointer-free block storage, a small cursor slot,
and a 256-cell prefix with 4 KiB of payload, while the small TCP result path
reserves about 10 KiB across client and server. Each buffer has a single owner
at a time, and additional owners can borrow
[bounded shared scratch](../reference/limits.md#query-sql-and-pgwire). Growing
buffers, exhausting idle capacity, or falling back to the portable file path
can still allocate.

## Multiway joins and grouped results

Rerun these workloads with the [reducer and gateway commands](README.md#multiway-joins-and-grouped-results).

The local cursor joins the same input three times with a full join followed by
a left join. At 35 rows each input fits in a single page, whereas at 67 rows
the operator enumerates combinations of smaller pages; all four cases
reported zero allocations per operation over 1,000 iterations.

| Rows per input | In memory | Durable |
| --- | ---: | ---: |
| 35 | 64.3 µs | 59.8 µs |
| 67 | 1.63 ms | 1.51 ms |

The reducer aggregates 1,024 rows across 16 pages, while the gateway fixture
processes 257 distinct keys with a `HAVING` predicate and in-process
participants (with forced spills setting a 16 KiB intermediate budget). The
table reports medians of three 100-iteration runs, where byte counts include
arena growth and temporary file handling across the operation.

| Workload | Time | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| Reducer, 8 groups | 124 µs | 528 | 0 |
| Reducer, 1,024 groups | 4.24 ms | 812 | 0 |
| Gateway, 257 groups in memory | 208 µs | 791 | 0 |
| Gateway, 257 groups with forced spill | 1.23 ms | 981 | 0 |

Before sorted runs were packed into shared files, the forced gateway spill
took 18.3 ms and 1,023 allocations per operation, while the 1,024-group
reducer ran in 1.80 ms with 168 allocations—faster than in the repeat run,
reflecting disk load variation between measurements. Use
`TestDistributedStreamGroupReuse` to check warmed allocations on Linux and
macOS, and see [overlap measurements](#overlapping-readers-and-multi-pass-spills)
for larger merges.
