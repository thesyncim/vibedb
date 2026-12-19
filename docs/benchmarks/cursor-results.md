# Cursor and spill measurements

[Documentation](../README.md) / [Benchmark recipes](README.md#distributed-scans-and-procedure-results) · [Performance guide](../performance.md)

These experiments answer different questions. For example, 64 sessions
can reuse their client buffers without allocating, yet a TCP run can
still allocate as Go adds threads. Check the measurement boundary before
comparing two rows. A zero in `allocs/op` is a rounded average.

| Question | Experiment |
| --- | --- |
| What happens when many sessions overlap? | [Wide rows, memory use and TCP](#cursor-reuse-under-contention) |
| What if a sort needs several merge passes? | [Peak RSS and spill costs](#overlapping-readers-and-multi-pass-spills) |
| Can a batch hide one allocation? | [Process totals](#checking-for-occasional-allocations) |
| How much work does paging avoid? | [Paged and materialized queries](#cursor-and-join-measurements) |
| How much does first use cost? | [New connections and files](#cold-cursors-and-spill-costs) |
| What changes when groups spill? | [Local and gateway aggregation](#multiway-joins-and-grouped-results) |

Each comparison uses the baseline identified in its section. Some older
results lack a revision or a machine description. Use these as historical
observations and rerun the workload before making a capacity decision.

## How to read the tables

| Column or term | Meaning |
| --- | --- |
| `B/op`, `allocs/op` | Go's `-benchmem` averages over the iterations in one run. `allocs/op` is an integer, so one allocation in 500 operations prints as 0. |
| `bytes/batch`, `allocs/batch` | The change in the process totals `TotalAlloc` and `Mallocs` across the whole timed batch, after five untimed warmups. They count every goroutine in the process, including the scheduler. |
| `net-threads/batch` | Operating-system threads the Go runtime created during the batch. |
| Previous, Main, before | The baseline commit named in that section: `f4357181`, `b1e1a0fd` or `3c9f0d77`. |
| Updated, after | The build that was measured against it. The page does not record that build's revision. |
| Peak RSS | Maximum resident set size of the whole test process from `/usr/bin/time -l`, including the Go runtime and the fixture. |

The three batch counters come from
[`internal/benchalloc`](../../internal/benchalloc/measure.go). Every
section below links to the command that reruns its workload. A rerun
measures the current checkout on your machine, so compare your own
before and after and do not expect these figures.

## Cursor reuse under contention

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
next request. The [reproduction commands](README.md#cursor-reuse-under-contention) isolate these paths.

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

## Overlapping readers and multi-pass spills

Rerun with the [overlap commands](README.md#overlapping-readers-and-multi-pass-spills).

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

## Checking for occasional allocations

Rerun with the [warm batch command](README.md#checking-for-occasional-allocations).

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

## Cursor and join measurements

Apple M4 Max, darwin/arm64, SIMD enabled, `GOMAXPROCS=5`. These are
medians of three 1,000-iteration runs. See the [scan fixtures](README.md#distributed-scans-and-procedure-results) for timing boundaries.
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

## Cold cursors and spill costs

Rerun with the [cold and first-use commands](README.md#cold-cursors-and-spill-costs).

Seven paired runs against `3c9f0d77` used 1,000 warm TCP transactions,
150 first transactions on new connections and 100 spills per run.
Connection setup, DDL and preparation finish before timing starts.

| Operation | Main | Updated | Updated B/op | Updated allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Warm TCP transaction | 89.4 µs | 72.0 µs | 0 | 0 |
| First transaction per connection | 92.7 µs | 80.7 µs | 0 | 0 |
| Spill 20,000 integers and close | 5.08 ms | 1.71 ms | 0 | 0 |

The first-use comparison ran each workload in nine separate processes. The medians below include the first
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

## Multiway joins and grouped results

Rerun with the [reducer and gateway commands](README.md#multiway-joins-and-grouped-results).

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
and macOS. See [overlap measurements](#overlapping-readers-and-multi-pass-spills) for larger merges.
