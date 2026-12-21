# Benchmark recipes

[Documentation](../README.md) · [How to compare builds](../performance.md) · [Recorded cursor results](cursor-results.md)

Run these commands from the repository root with Go 1.27. Start with
one question and keep the data, CPU count and durability settings
constant between builds.

| I want to measure… | Start here |
| --- | --- |
| The cost of compiling a query on every call | [Embedded SQL](#embedded-sql-allocations) |
| Time to first row, full scans or procedure calls | [Scans and results](#distributed-scans-and-procedure-results) |
| Memory pressure with many readers | [Group spills](#overlapping-readers-and-multi-pass-spills) or [TCP contention](#cursor-reuse-under-contention) |
| File size, RAM and commit cost against SQLite | [Storage](#native-sql-storage-and-point-operations) |
| Traversal across shards larger than RAM | [Graph workloads](#sql-graph-distance-and-typed-inserts) |
| Replication, scaling and failure recovery | [Cluster comparisons](#comparison-methods) and [fault tests](#harnesses) |

## Embedded SQL allocations

### Reproduce the README numbers

On revision `259a02d2d` with Go 1.27.0 on an Apple M4 Max (macOS arm64),
a prepared lookup by integer key took 117.6 ns in memory and 1,548 ns
in a file catalog. Both reported 0 B/op and 0 allocs/op. The table had
one row. The timer includes parameter binding, reading the integer and
closing the cursor. The file cache was warm.

A separate load inserted 16,384 rows in batches of 64. Each row held
a key, a score modulo 997 and one of four team names. The median
increase in Go heap after GC was 2.52 bytes per row for consecutive
integer keys, 6.53 for sparse integers and 17.53 for text. Consecutive
keys can be implicit. The four names share a dictionary. Measure process
RSS separately to include memory outside the Go heap.

```sh
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkMemoryBatchInsert$' -benchmem -cpu=1 -benchtime=1x -count=5
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkEmbeddedRead$/.*$/^Prepared$' -benchmem -cpu=1 -benchtime=100000x -count=5
```

Take the median of the five `ns/op` or `heap-B/row` samples for each case.
See [the lookup](../../vibedb_test.go) and [the load](../../memory_layout_bench_test.go)
for the exact fixtures.

### Should I prepare a statement?

Run the same point lookup with a caller-owned cursor, a prepared plan
and a newly allocated cursor. Include the adapter only if the application
uses `database/sql`.

```sh
go test . ./sql/driver -run '^$' -bench '^Benchmark(EmbeddedRead|EmbeddedJSON|MemoryPoint|MemoryCursor)$' -benchmem -benchtime=10000x -count=3
```

| Case | What the timer includes |
| --- | --- |
| `Prepared` and `QueryInto` | Reuse the cursor. Only the prepared case guarantees the plan was compiled in advance. |
| `Query` | Obtain a new cursor on each call. |
| `AlternatingSQL` and `AlternatingPrepared` | Switch between two statements. Preparing both isolates the cost of switching plans. |
| `DistinctSQL` | Cycle through 10,000 numeric predicates. As in `AlternatingSQL`, the timer includes parsing, validation, planning, execution, typed cell access and close. SQL generation happens earlier. |
| `EmbeddedJSON` | Read an integer and a nested JSON field in one lookup. |
| `MemoryPoint/Pool` | Include Go’s `database/sql` adapter. |

### How much memory stays live after a load?

```sh
GOEXPERIMENT=simd go test -run '^$' -bench '^BenchmarkMemoryBatchInsert$' -benchmem -cpu=1 -benchtime=1x -count=3 .
GOEXPERIMENT=simd go test ./sql/driver -run '^$' -bench '^BenchmarkMemory(Column|TextKey)Sweep$' -benchmem -cpu=1 -benchtime=10x -count=3
```

| Benchmark | One operation | What to inspect |
| --- | --- | --- |
| `MemoryBatchInsert` | Load 16,384 rows in batches of 64 using dense integer, sparse integer or text keys. Excludes fixture generation and truncation. | `ns/row`, retained `heap-B/row` and scannable `scan-B/row` after GC relative to an empty table. `B/op` and `allocs/op` cover the full load. Use one iteration to capture first storage allocation. |
| `MemoryColumnSweep` | Truncate, insert 8,192 rows in batches of 64, then update and read every row. | The warm cycle checks integers and four short labels using prepared statements and one cursor. |
| `MemoryTextKeySweep` | Truncate and insert 4,096 shuffled text keys with Unicode and escapes, then update and read the data back. | Check the cost of prepared access to nonsequential keys. |

Growing a table can allocate even when steady reads cost zero. Typed
pages keep consecutive integer keys implicit, store offsets after a gap
and compress common text key prefixes. The text hash index needs no
pointer per key. A wider integer, a new page or dictionary entry, a
growing index or a write to a shared snapshot can request storage.
Out-of-order integer inserts, dictionary exhaustion and general mutations
can convert the table to ordinary rows, with work proportional to its size.
Outside a transaction, `TRUNCATE` can keep one private buffer set up to
256 KiB per session and releases larger sets.

### Search, views and writes

```sh
go test ./sql/driver . -run '^$' -bench '^BenchmarkMemory(Search.*|View|Conflict|MutationCTE|MaterializedRefresh)$' -benchmem -benchtime=10000x -count=3
go test . ./sql/driver -run 'Test(Memory|SessionQueryInto|EmbeddedJSON|EmbeddedRecompile).*ZeroAlloc'
```

Compare `MemorySearch` with `MemorySearchChangingTerm` to catch stale
parsed arguments when two terms have equal length. `MemorySearchTop10`
ranks 2,048 matches among 4,096 rows. All three reuse a warm text index.
Measure cold construction, writes, larger corpora and complex TINQL
separately.

`MemoryView` reuses a scan snapshot until a write invalidates it.
`MemoryConflict` keeps an existing row, `MemoryMutationCTE` returns an
updated value and `MemoryMaterializedRefresh` replaces stored view rows.
Run allocation assertions without the race detector.

## Distributed scans and procedure results

### Transaction workspace and recovery

Begin an interactive transaction, stage writes and roll it back. The
key benchmark varies distinct keys within one group. The wide benchmark
writes one key per group. Neither includes SQL, RPC or durable commit.

```sh
GOEXPERIMENT=simd GOMAXPROCS=2 go test ./internal/distributedtxn -run '^$' -bench '^Benchmark(InteractiveKeyTracking|WideWorkspace)$' -benchmem -benchtime=1s
GOEXPERIMENT=simd go test ./internal/distributedtxn -run '^$' -bench '^BenchmarkInteractiveKeyTrackingWarm$' -benchmem -benchtime=10x -cpu=1
```

The first table compares `bd014fca5` with bounded workspace reuse on
macOS arm64, Apple M4 Max, Go 1.27. Each cell is the median of three
separate process runs per build. Small cases were flat or slower on this
busy host. The 65,537-key case had only five to eight iterations per run.

| Staged writes | Time before → after | B/op before → after | Allocations/op before → after |
| --- | ---: | ---: | ---: |
| 8 groups | 810 → 884 ns | 0 → 0 | 0 → 0 |
| 256 groups | 24.3 → 26.0 µs | 5 → 4 | 0 → 0 |
| 1,024 groups | 297 → 124 µs | 1,474,249 → 113 | 1,068 → 0 |
| 64 keys | 5.88 → 5.88 µs | 0 → 0 | 0 → 0 |
| 256 keys | 21.1 → 22.4 µs | 1 → 0 | 0 → 0 |
| 4,096 keys | 533 → 317 µs | 1,862,743 → 217 | 41 → 0 |
| 65,537 keys | 230 → 137 ms | 21,131,867 → 1,032,636 | 129 → 6 |

B/op counts heap allocation, excluding mapped files. Zero allocations
with positive bytes means the average rounded down. To measure a first
transaction, select one size in a new process with `-benchtime=1x`.
A single cold run used 761,160 bytes and 45 allocations at 4,096 keys,
and 9,020,592 bytes and 80 allocations at 65,537 keys.

The second command warms the buffers with three rollbacks. These are
ten-iteration averages for a single writer. Concurrent transactions
can require separate buffers. Linux ran inside Docker on the same Mac.

| Platform | Keys | Time/op | B/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: |
| macOS arm64 | 4,096 | 275 µs | 0 | 0 |
| macOS arm64 | 65,537 | 121 ms | 160 | 2 |
| Linux arm64 | 4,096 | 539 µs | 0 | 0 |
| Linux arm64 | 65,537 | 112 ms | 0 | 0 |

Linux uses an unnamed inode where the filesystem supports `O_TMPFILE`.
The fallback creates and immediately unlinks a file. On macOS those
two path conversions still allocate. Both paths close the descriptor
on rollback. No scratch file stays open to serve the next benchmark.

### Promotion and ownership recovery

Set `VIBEDB_PHYSICAL_TEST_SHARD_BINARY` to the matching shard executable.
Run `BenchmarkPromotionOnlineColumnar` in `./cmd/vibedb` with
`-benchtime=1x -benchmem` in a fresh process for each sample. These are
medians of three paired runs on an Apple M4 Max with Go 1.27,
`GOEXPERIMENT=simd`, `GOMAXPROCS=2`, TLS, 10,000 rows, three local shard
processes and no concurrent writes.

| Columnar promotion | Total | Release to activation | Supervisor B/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: |
| `9ee209f57` | 3.146 s | 29.104 ms | 17,388,576 | 16,068 |
| Incremental promotion | 3.057 s | 32.301 ms | 11,892,264 | 14,090 |

Allocated bytes fell 32% and allocation count fell 12%. The supervisor
still issues fresh certificates and decodes metadata. These figures
exclude child heaps and do not measure peak RSS. Release to activation
grew by 3.2 ms and excludes source fencing and client reconnects. See
[client downtime under writes](../design/promotion-costs.md#columnar-writes).

The 64 MiB page cache allocated 427,264 bytes for open, one read and
close, down from 1,843,904. Allocations rose from two to three as the
directory began growing in blocks of 256 frames. Warm pins used 0 B/op.

| Isolated benchmark | Time/op | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| `BenchmarkArchivedAbortAfterParentRemoval` (simulated remote reply) | 2,318 ns | 0 | 0 |
| `BenchmarkSplitAbortReceipt` (in-memory receipt) | 167 ns | 0 | 0 |
| `BenchmarkScanFenceValidation` (excludes ReadIndex) | 6.27 ns | 0 | 0 |
| `BenchmarkVoterSeedStream` (1 MiB sender to `io.Discard`) | 710 µs | 10,818 | 134 |

The voter sender measured 134 allocations per seed, down from 198 with
separate path checks and Go file objects. Three 100-iteration runs ranged
from 661 to 782 µs. The previous 699 µs sample falls inside that range.
The benchmark excludes network transfer and receiver disk syncs.

For [interrupted RF3 transfers](../design/promotion-voters.md#recover-an-interrupted-transfer),
`BenchmarkVoterResumeSender` counts outbound bytes including metadata and
checksums for a 1 MiB member. Medians of three 100-iteration runs on the
same Mac include a counting writer and exclude receiver I/O and network
round trips. The sender reads and hashes the entire file in every case.

| Retained prefix | Bytes sent | Sender time | Allocations/op |
| --- | ---: | ---: | ---: |
| None | 1,063,456 | 917 µs | 135 |
| 512 KiB | 539,168 | 901 µs | 137 |
| 1 MiB | 14,880 | 979 µs | 137 |

`BenchmarkVoterResumeReceiver` measures extraction, checksum verification
and sync for a seed with an 8 MiB member already on disk. Median results
from three ten-iteration runs on the same Mac exclude setup, staging
directory reconciliation and network latency.

| Retained file | Directory sync strategy | Time | B/op | Allocations/op |
| --- | --- | ---: | ---: | ---: |
| Shared, copied | Final tree walk (`6996d45b8`) | 107.24 ms | 46,213 | 438 |
| Shared, copied | During extraction | 72.68 ms | 32,804 | 291 |
| Private, moved | Final tree walk (`6996d45b8`) | 107.92 ms | 46,621 | 435 |
| Private, moved | During extraction | 71.04 ms | 26,922 | 290 |

The updated receiver also writes new files directly from its transfer
buffer on Linux and macOS. Timings include disk flushes and vary with
device load. The private baseline ranged from 89.79 to 119.03 ms.

The private path reused the original file and avoided writing the 8 MiB
prefix a second time. Small metadata files still require writes and syncs.

`BenchmarkSnapshotPeer/Cold` fetched a 1 MiB seed in one GET instead of
three. Allocations fell from 394 to 224 and allocated bytes from 50,055
to 23,861 per seed. `BenchmarkColumnarIncrementalMirror` averaged 804
WAL bytes per update. Ad hoc SQL and an HTTP poll for each update still
cost 207,500 B/op and 186 allocations/op (medians of three ten-update runs).

`BenchmarkVerifiedClaimPoll` measures remote voter registration against
an in-memory ledger. Run with `-benchtime=1000x -count=3 -benchmem`.
Each advance registers a new ticket, so the three consecutive samples
cover 1,000, 2,000 and 3,000 cumulative advances on the same ledger.
These Linux arm64 Docker runs exclude transport and Raft.

| Advance sample | Before primary-key lookup | With lookup | Allocations before | Allocations after |
| --- | ---: | ---: | ---: | ---: |
| 1 | 315 µs | 50.3 µs | 693 | 116 |
| 2 | 739 µs | 48.2 µs | 1,697 | 116 |
| 3 | 1,316 µs | 49.5 µs | 2,696 | 116 |

Both builds recorded each verified position. The baseline scanned the
ticket table for a conditional UPDATE. The current in-memory path looks
up the key and checks the full predicate. With lookup alone,
an advance allocated about 45 kB. An unchanged position took a median
of 519 ns with 0 B/op and 0 allocations/op.

On an Apple M4 Max (macOS arm64, two Go processors, SIMD enabled),
the same advance benchmark measured these medians over three runs.

| In-memory ledger | Time per advance | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Primary-key lookup alone (`637ebef94`) | 83.634 µs | 44,891 | 116 |
| Reused plans, cursors and encoding buffers | 16.223 µs | 246 | 0 (rounded) |

The poll still reads the previous ticket and conditionally updates the
owner’s position. Each new ticket adds a row. Row storage and index
growth account for most remaining bytes in the allocation profile.
Call `ClaimPoll.Close` after the last poll to release prepared statements.
These timings exclude voter startup, TLS and replication.

### Retiring old RF3 tickets

Run both policies on the same machine to isolate the cost of cleanup.

```sh
go test ./snapshot -run '^$' -bench 'Benchmark(Retire|Verified)ClaimPoll$/advance' -benchmem -benchtime=10000x -count=3
```

On the M4 Max, each policy advanced one in-memory ledger 30,000 times.
Times are medians. The three byte counts include first-use setup.

| Ticket policy | Time per advance | B/op by sample | Allocs/op |
| --- | ---: | ---: | ---: |
| Keep history | 7.489 µs | 249, 231, 279 | 0 (rounded) |
| Retire previous ready ticket | 7.752 µs | 14, 0, 0 | 0 (rounded) |

The remote supervisor uses the second policy. In a continuous single-candidate
run this leaves the owner position and one current ticket. Cleanup replaces
a read with a conditional delete. The measured 3.5% overhead excludes network
and durable write costs. A late competing candidate can still leave a stale
ready row. See [voter recovery](../design/promotion-voters.md).

`BenchmarkRestartClaimPoll` closes the poll after each advance while
keeping the in-memory ledger session open. This isolates rebuilding
registration state and write plans from dialing and TLS. The table shows medians
from three interleaved runs per build on an M4 Max with two Go processors
and 3,000 advances per run.

| Restarted poll | Time per advance | Bytes allocated | Allocations |
| --- | ---: | ---: | ---: |
| 4134439f3 | 39.770 µs | 77,380 | 189 |
| Shared point filter buffers | 33.527 µs | 44,523 | 183 |

A query workspace now reuses a segment across single-row mutations up to
1 KiB. Larger rows and batches keep their own statement buffers. The byte
counts measure allocation traffic, not resident memory. Keep the poll open
for the lifetime of a candidate. In three separate 1,000-advance runs,
`BenchmarkRetireClaimPoll/advance` measured a median of 6.295 µs, 0 B/op
and 0 allocations/op with the poll open.

Short one-off writes can also reuse parser storage. We repeated the
restart benchmark against 91b5537b6 on the same machine. Each row gives
the median of three interleaved runs per build.

| Advances per run | Before | With parser reuse | Bytes/op before → after | Allocations/op before → after |
| --- | ---: | ---: | ---: | ---: |
| 3,000 | 31.843 µs | 32.162 µs | 44,523 → 28,144 | 183 → 166 |
| 10,000 | 38.791 µs | 37.672 µs | 44,513 → 28,129 | 183 → 166 |

Allocation traffic fell about 37%. Timing varied in both directions.
These runs reuse a session across poll restarts. A new process starts
with empty parser storage.

`BenchmarkVoterJournal` in `./cmd/vibedb` measures a 72-byte slot
write and file sync on each standby advance. Three runs of 100 advances
on an M4 Max (macOS arm64, two Go processors) measured a median of
4.006 ms, 0 B/op and 0 allocations/op. The two-slot file uses 4,168
logical bytes per standby. The benchmark excludes creating the file
and opening the shard.

### SQL after losing the promotion supervisor

After 32 columnar updates, the Linux arm64 Docker test removed the
supervisor and restarted both receivers from their private disks. The
separate TLS ledger stayed available. Voter 2 checked the final row and
committed a new write. Voter 3 then read that write.

| Shard build | Voter 2 SQL check, runs 1–3 | Additional time for voter 3, runs 1–3 |
| --- | --- | --- |
| a53669090 | 10.92 s, timeout, timeout | <0.01 s, skipped, skipped |
| Bounded startup probes | 8.12 s, 8.26 s, 7.72 s | <0.01 s, 9.78 s, <0.01 s |

Both baseline failures logged readiness timeouts. Some runs overlapped
builds on the same machine. These are sequential test durations on one
Docker host. Measuring client downtime across physical hosts requires a
continuous client workload. The restart quarantine is unchanged.
See [standby restart](../design/promotion-voters.md#restart-both-standbys-without-the-supervisor).

### Waiting for a promotion decision

`BenchmarkVoterLedgerProbe` polls a ready ticket over loopback TCP
with TLS 1.3 and server authentication. Both ends run in one process
on an M4 Max with two Go processors. The ledger uses one memory session.
Medians over three runs of 100 probes include the first connection.

| Connection policy | Dials per run | Time per probe | Bytes per probe | Allocations per probe |
| --- | ---: | ---: | ---: | ---: |
| Redial every time | 100 | 1,374.161 µs | 122,402 | 846 |
| Reuse after a clean pending response | 1 | 105.906 µs | 2,163 | 24 |

A second comparison against 6edfcd5bf isolates reusable claim lookups
and socket deadlines. Both builds dialed once per 100 probes. The median
of three runs fell from 2,181 B and 24 allocations per probe to 1,290 B
and 9 allocations. The first TLS handshake contributes to those averages.

For steady state, we opened the connection and completed one pending
check before starting the timer. These are medians of three runs of
5,000 checks each with the same loopback fixture.

| Pending position | Time per probe | Bytes per probe | Allocations per probe |
| --- | ---: | ---: | ---: |
| Seed | 39.898 µs | 0 | 0 |
| Synced checkpoint | 58.621 µs | 0 | 0 |

Each probe reads the registration and holder. These measurements exclude
changing checkpoints, claiming a release, redialing and disk sync.

The Docker partition test uses mutual TLS. In one Linux arm64 run,
the first survivor SQL check took 1.86 s after reconnecting the ledger
network. This excludes the five seconds spent disconnected.

`BenchmarkVoterPipeFrame` writes one 44-byte checkpoint through an OS
pipe and reads the length and payload. On macOS arm64 (M4 Max, two Go
processors), three runs of 10,000 frames measured a median of 1.233 µs
with plain input and 1.543 µs with buffered standby polling. Both used
0 B/op and 0 allocations/op. This excludes the journal sync and the
TLS ledger checks triggered by an idle stream.

In Linux arm64 Docker, the first survivor SQL check took 1.54 s with
the launcher pipe held open and 7.67 s after restarting both receivers.
An earlier run before buffering measured 1.44 s and 17.68 s respectively.
These individual restart samples show substantial variability.

`BenchmarkVoterCheckpoints` decodes 1,024 consecutive 44-byte frames
from memory and saves the last complete position on EOF. Three runs of
1,000 streams on the M4 Max took a median 15.436 µs per stream, 192 B
and two allocations per stream. This excludes pipe writes, network
transport, Raft replication and ledger recovery.

`BenchmarkClaimedPosition` measured a median of 7.43 µs, 656 B/op and
nine allocations in three Linux arm64 Docker runs. This reads the
position and verifies the winner against an in-memory ledger. It excludes
TLS, network latency and elections. The reused claim poll measured
1.00 µs and zero allocations on the same setup.

`BenchmarkVoterDecisionDispatch` reads and validates one active job
and passes its bytes to two simulated receiver workers. Three runs of
1,000 iterations on Linux arm64 in Docker measured a median of 53.6 µs,
701 B/op and 5 allocations/op. The range was 43.8–69.6 µs. This excludes
transport and remote syncs. The [activation failure test](../design/promotion-voters.md#verify-placement)
uses real receivers.

`BenchmarkStandbyProbe` in `./internal/dbimage` measured a median of
452 ns, 0 B/op and 0 allocations across three runs on the same Mac. It
measures one unsuccessful kernel lock attempt on an open descriptor.
The standby reuses a timer at a 25 ms interval. This excludes timer wakeup,
lock acquisition, member startup and client reconnection.

`BenchmarkPromotionClaimPoll` in `./snapshot` measured 543 ns and
0 B/op with a reused local poll, down from 1,948 ns and 224 B/op.
`BenchmarkAbortReleaseWitness` in `./gateway` measured 730 ns and
0 B/op for a catalog lookup and verification of a simulated ReadIndex
response. Neither includes a network round trip.

For individual recovery steps, run the following command.

```sh
GOEXPERIMENT=simd go test ./gateway ./sql/driver ./internal/clusterbackup ./internal/clusterversion ./cmd/vibedb -run '^$' -bench '^Benchmark(DurableRequestRecoveryLivePage|TxSpillInsertUndo|PublishedDigest|UpgradeChecks|BackupCreateReply)$' -benchmem
```

Two passes over 64 live planning leases dropped from 15 allocations to
zero. This uses a synthetic ledger page and excludes RPCs and transaction
settlement. File spill insertion and undo dropped from three allocations
to zero. Certificate lookup, backup reply validation and upgrade window
checks each measured 0 B/op. Upgrade finalization still allocated 1,412
bytes in 12 allocations.

### Cursor and join measurements

```sh
GOEXPERIMENT=simd go test ./gateway -run '^$' -bench '^Benchmark(DistributedStream(Select|Aggregate|Join|Outer|Multi|Mixed|Window.*|Order)|ParticipantPageHistory.*|DistributedProcedureExportedFetch|DistributedNativeProcedureResults|JoinReplay)$' -benchmem -benchtime=1000x -count=3
GOEXPERIMENT=simd go test . ./sql/driver -run '^$' -bench '^Benchmark(RemoteProcedureResultSets|ProcedureMultipleResults|ProcedureSpillSeek|ProcedurePaged.*)$' -benchmem -benchtime=1000x -count=3
```

Compare paged and materialized execution of the same prepared query.
First-row runs close early. Full drains include every row. The scan
fixture uses staged writes and in-process participants, so it excludes
network latency, durable commits and RF3 replication. Check
`TestDistributedStreamWorkspaceReuse` and `TestDistributedStreamJoinWarm`
without the race detector when investigating reuse.

| Fixture | Timing boundary |
| --- | --- |
| Participant history | Seek 32 keys near the end of 1,024 or 65,536 keys. Excludes RPC. |
| Prepared exported fetch | Read one row from an open cursor. |
| Three result cursors | Begin, call, consume the output row and three result sets, roll back. Loopback TCP needs three round trips because the cursors fit in the `CALL` reply. |
| Distributed native results | Open and drain two cursors, then `CLOSE ALL` in an existing transaction. |
| `JoinReplay` | Read four saved pages of 32 rows from memory or disk. |
| `ProcedureSpillSeek` | Seek one absolute row in a 100,000-row file. As with replay, excludes file creation and initial writes. |
| `ProcedurePagedOpen` | Open and close 1,024 rows inside a transaction. |

[Compare paging and materialization](cursor-results.md#cursor-and-join-measurements).

### Cold cursors and spill costs

```sh
GOEXPERIMENT=simd go test . ./sql/driver ./query -run '^$' -bench '^Benchmark(RemoteProcedureResultSetsCold|ProcedureMultipleResultsCold|ProcedurePortalOpen|PortalSpoolFreshFiles)$' -benchmem -benchtime=100x -count=3
```

`ProcedurePortalOpen` snapshots generated integers, including spill
writes and cleanup. Iterations may reuse blocks and up to 16 empty
anonymous files. `PortalSpoolFreshFiles` opens and closes a fresh pair
without writing. `TestProcedurePortalSpill` exercises a projection over
64 MiB.

For first use, run each command in a fresh process. The TCP timer starts
after connection setup, DDL and preparation.

```sh
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkRemoteProcedureResultSetsCold$' -benchmem -benchtime=1x -count=1
GOEXPERIMENT=simd go test ./sql/driver -run '^$' -bench '^BenchmarkProcedurePortalOpen$/spill$' -benchmem -benchtime=1x -count=1
```

[See the first-use results and timing correction](cursor-results.md#cold-cursors-and-spill-costs).

### Multiway joins and grouped results

```sh
GOEXPERIMENT=simd go test ./query -run '^$' -bench '^BenchmarkAggregatePagesStream$' -benchmem -benchtime=100x -count=3
GOEXPERIMENT=simd go test ./gateway -run '^$' -bench '^BenchmarkDistributedStreamGroup$' -benchmem -benchtime=100x -count=3
```

Use the local reducer to isolate grouping, then include gateway
participants. Check `TestDistributedStreamGroupReuse` for warmed
allocations on Linux and macOS. [Compare cardinalities and spills](cursor-results.md#multiway-joins-and-grouped-results).

### Overlapping readers and multi-pass spills

```sh
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./query -run '^$' -bench '^Benchmark(GroupOverlapWarm|AggregatePagesStreamWarm|PortalSpoolWideWarm)$' -benchtime=100x -count=3 -benchmem
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./sql/driver -run '^$' -bench '^Benchmark(ProcedureWideSpillWarm|ProcedureReportsOverlapping|ProcedureDetachedWideHeaders)$' -benchtime=100x -count=3 -benchmem
GOEXPERIMENT=simd GOMAXPROCS=5 go test . ./sql/driver -run '^$' -bench '^Benchmark(RemoteReportsConcurrent|ProcedureScratchConcurrent)$' -benchtime=1000x -count=3 -benchmem
```

The overlap fixture keeps all readers open until each produces a page.
It verifies keys and sums for 257 groups per reader. A 16 KiB budget
forces spills. The 4,096-group test checks that it wrote more than 64
runs, so merges can cross levels. [Compare peak RSS](cursor-results.md#overlapping-readers-and-multi-pass-spills).

### Cursor reuse under contention

```sh
GOEXPERIMENT=simd GOMAXPROCS=5 go test . -run '^$' -bench '^BenchmarkRemoteReportsConcurrent$' -benchmem -benchtime=1000x -count=3
GOEXPERIMENT=simd GOMAXPROCS=3 go test . -run '^$' -bench '^BenchmarkRemoteScratch' -benchmem -benchtime=10000x -count=2
GOEXPERIMENT=simd GOMAXPROCS=3 go test ./query ./sql/driver -run '^$' -bench '^Benchmark(PortalSpoolOversizedWarm|ProcedureDetached.*Headers|ProcedureOversizedExport|ProcedureScratchOverlap.*|ProcedureWideSpillWarm|ProcedureReportsOverlap32)$' -benchmem -benchtime=100x
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./query -run '^$' -bench '^BenchmarkGroupOverlapWarm$' -benchmem -benchtime=8x
```

A scratch lease measures client memory. A loopback transaction includes
both ends of a connection and any scheduler activity. Compare
`net-threads/batch` with allocation totals when TCP reports occasional
bytes. [See the measured costs](cursor-results.md#cursor-reuse-under-contention).

### Checking for occasional allocations

```sh
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./query . ./gateway ./sql/driver -run '^$' -bench '^Benchmark(AggregatePagesStream|DistributedStreamGroup|ProcedurePagedMultiJoin|RemoteProcedureResultSets)Warm$' -benchmem -benchtime=500x -count=3
```

Look at `allocs/batch` and `bytes/batch` after five warmups. One
allocation across 500 operations rounds down to zero in `allocs/op`.
Process counters also include other goroutines. [See an example](cursor-results.md#checking-for-occasional-allocations).

CI measures a block of 32 prepared updates on a reopened file with a
secondary index. It warms five blocks, then counts every byte allocated
during the next block. At least two of three independent samples must
report zero bytes and zero allocations. This checks journaled point
updates. It does not cover splits, checkpointing or replicated writes.

```sh
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkDurablePointCommitBlock$' -benchtime=1x -count=3 -cpu=1 -benchmem
```

## Native SQL storage and point operations

```sh
GOEXPERIMENT=simd go test -run '^$' -bench '^BenchmarkNativeSQLRows$' -cpu=1 -count=1 -benchmem -benchtime=250ms .
```

Run each case at 16,384 and 65,536 rows. Scores vary, while team
names repeat across four values. The benchmark measures storage before
building lookup keys. File runs reopen the database before timing.
Prepared operations rotate through keys, committing each update.

| Case | Key and index | What changes on update |
| --- | --- | --- |
| `primary` | Integer primary key | Score |
| `team` | Integer key plus a team index | Score |
| `mutate` | Integer key plus a team index | Indexed team on every visit |
| `text` | Text key such as `item-123` | Score |

Subtract the total file size of `primary` from `team` to estimate index
cost. That difference includes changes to primary leaves and space
reserved for reuse.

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

Both programs use the same 16,384 distinct four-digit hex team keys.
Report each order separately. `0` increases monotonically, `1` applies a
fixed modular permutation with repeating gaps and `random` uses
Fisher–Yates with xorshift32 seeded at 42. SQLite uses WAL and
`synchronous=FULL` and requests fullfsync on macOS.

| Stage | What the process does |
| --- | --- |
| `idle` | Exit before opening the database. Keep absolute RSS for each stage alongside this baseline. |
| `base` and `indexed` | Insert 64 rows per autocommit. The timer excludes schema creation, preparation and close. |
| `grouped` | Insert four batches of 16 rows per transaction with the index. Both load styles commit 256 times. |
| `read` | Reopen the indexed database, warm each query with a full traversal and verify each score during a second, timed traversal. |
| `queries` | Check counts and score sums for a 128-row primary range, an inner self-join on that key over the same range and a full-table sum. Run each prepared statement twice before timing 32 iterations. |

Go allocation totals cover only the timed traversals or all 32 timed
iterations. Peak RSS includes runtime, buffers and key generation.
The self-join matches one primary key per row. Use a separate fixture
to study joins with multiple matches.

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

### Interpreting Go memory counters

Run in isolation. Keep peak RSS alongside the Go metrics because
memory outside the Go heap contributes to the process footprint.

| Counter | Meaning |
| --- | --- |
| `heap-B/row`, `scan-B/row` | Changes in live and scannable Go heap after GC relative to the empty schema. Excludes fixed session cost. |
| `stack-B`, `stack-delta-B` | Reserved stack space for the process and its change since the table was empty. |
| `stack-scan-B` | Runtime estimate of stack bytes scanned at the last GC across the process. |
| `file-B/row` | File lengths after clean close, including indexes, catalog and journal. Repeat with realistic values before sizing storage because repeated values compress well. |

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
| [RF3 SQL comparison](crdb-sql-method.md) | Compare three-replica SQL and verify durability settings |
| [Physical-node SQL comparison](fused-node-sql-method.md) | Multi-group physical-node SQL comparison protocol |
| [Online scale-in/out qualification](seamless-scale-in-out-method.md) | 3 → 4 → 3 scaling under open-loop traffic (`seamless-scale-in-out.yml`) |
| [Recorded cursor results](cursor-results.md) | The measured tables for the scan, cursor and spill recipes above, with how to read their columns |

## Harnesses

- Run the [allocation gate](../../bench/gate/README.md) to compare a patch against its Git base.
- Use the [competitive suite](../../bench/competitive/README.md) for cross-engine runs. Check [coverage](../../bench/competitive/COVERAGE.md) and [published results](../../bench/competitive/RESULTS.md) separately.
- Exercise faults across real processes with [RF3 chaos](../../bench/rf3chaos/README.md).
- Run the [LexSimplex workload](../../bench/lexsimplex/README.md) for temporal ranges, text indexes and joins over generated legal text, or against a PostgreSQL 16 database holding the same data.

## CI fixtures

The optional primary-format job in [fused-node RF3](../../.github/workflows/fused-node-rf3.yml)
uses a [checksum alignment control](format-research-2026-09-05/rank-affine/checksum-alignment-control/README.md)
to test whether loop placement affects measurements.

## SQL graph distance and typed inserts

### Compare the same path across interfaces

```sh
go test ./gateway -run '^$' -bench '^Benchmark(UnifiedSQLSession|NamedSQLGraph)$' -benchmem -benchtime=10000x
go test . -run '^$' -bench '^Benchmark(RailGraph|MemoryForeignKey|MemoryUpdatePoint)$' -benchmem -benchtime=10000x -count=3
go test . -run '^$' -bench '^BenchmarkEmbeddedGraph$' -benchmem -benchtime=10000x
```

`RailGraph` follows two live edges. `UnifiedSQLSession` and `NamedSQLGraph`
compare two-hop queries in memory, on disk, at a gateway and through a
gateway to three exported shards. The network variant adds a native hop.
All transports here are in-process pipes. Export happens before timing.
`EmbeddedGraph` compares native and SQL readers on a four-hop path, with
two pipes for remote access.

Use `MemoryForeignKey` to separate an insert that grows storage from
moving a child between two parents. `MemoryUpdatePoint` alternates
equal-width values on a plain table.

### Compare the airport trip

The [airport example](../../examples/graph/airport.sql) has a direct ferry
and a three-leg metro route. These benchmarks prepare one query for the
path and its cost, bind both filter values and check the returned IDs
and total on every iteration.

```sh
GOEXPERIMENT=simd go test -p 1 . ./gateway -run '^$' -bench '^Benchmark(AirportRoute|GraphEdgePredicates|LiveRF3Route.*)$' -benchmem -benchtime=5000x
```

`AirportRoute` covers memory, file and native TCP sessions. `LiveRF3Route`
places metro legs on two different owners. All three replicated groups
run on one host. Its allocation counts include quorum work, unlike the
isolated shard benchmark. Both exclude database creation and preparation.

The repeated case asks for the same route. `Changing` alternates ferry
and metro. Once both paths are known it can reuse either answer after
fresh group barriers. `Search` alternates the same arguments but discards
older answers before each call. This forces an edge walk while retaining
the previous endpoint proof and checking every group again.
The authority variants enable quorum grants with a single-process test
clock. The other variants force ReadIndex. Both include background
Raft activity. A reported zero allocations with positive bytes means
the allocation count rounded down. For Linux failover coverage see
[three-VM partition tests](../operations/node-failure.md).
`GraphEdgePredicates` uses a separate rail fixture with a range predicate
and returns service IDs and cost.

Separate 5,000-iteration runs on an Apple M4 Max with Go 1.27.0 and
`GOEXPERIMENT=simd` measured these warm queries. RF3 timing varies widely
with host load. These measurements cannot predict cross-host latency.

| Query | Time per query | Bytes per query | Allocations per query |
| --- | ---: | ---: | ---: |
| Memory | 3.80 µs | 0 | 0 |
| File | 7.90 µs | 0 | 0 |
| Native TCP to memory | 27.86 µs | 0 | 0 |
| Native TCP to file | 37.82 µs | 0 | 0 |
| Rail predicate and edge IDs, memory | 13.12 µs | 0 | 0 |
| Rail predicate and edge IDs, file | 68.19 µs | 0 | 0 |

For RF3, run the following command separately from other tests.
Each case checks 10,000 results. Compare the same Go version, machine
and scheduler settings.

```sh
GOEXPERIMENT=simd go test ./gateway -run '^$' -bench '^BenchmarkLiveRF3Route.*$' -benchmem -benchtime=10000x
```

These runs compare `4ba93ffe2` and `8c787e36c` on the same M4 Max.
Both binaries checked 10,000 results per case. The new search combines
the first page with each edge leader's strong read and queries owners
in parallel for later stops. The direct ferry takes one round. The
three-leg metro takes three. The old search needed three and seven rounds
respectively because it waited for both owners in sequence after the
initial barriers.

| Local RF3 query | Before | After | Before B/op | After B/op |
| --- | ---: | ---: | ---: | ---: |
| Repeated, ReadIndex | 177 µs | 234 µs | 14 | 14 |
| Changing, ReadIndex | 203 µs | 205 µs | 8 | 8 |
| Search, ReadIndex | 444 µs | 279 µs | 20 | 18 |
| Repeated, authority | 55.6 µs | 54.4 µs | 3 | 3 |
| Changing, authority | 56.2 µs | 56.1 µs | 4 | 7 |
| Search, authority | 216 µs | 151 µs | 12 | 12 |

Repeated ReadIndex was slower in this sample. Three further runs per
revision, alternating binaries, gave medians of 186 µs before and 183 µs
after. The ranges overlapped (174–194 and 169–226 µs). Neither reached
the historical 136 µs median.

All six cases rounded to 0 allocs/op. Warm allocation profiles still
showed heap activity in Raft and RPC channel waits, TLS and timers.
A one-off query can also allocate the per-owner page buffers.

To isolate a renewal, run
`go test ./internal/raftauthority -run '^$' -bench '^BenchmarkAuthorityRenewal$' -benchmem`.
A warm holder and two voters using a manual clock took 1.17 µs with
zero bytes and zero allocations. This excludes scheduling, TLS and
network delivery. End-to-end counters include those costs.

#### Across three Linux guests

Run the [clock fault matrix](../../.github/workflows/clock-fault-matrix.yml)
and open the six `guest-graph` logs. Each job checks 1,000 routes and
costs, either repeating metro or alternating ferry and metro. Each guest
hosts a voter for each of three groups. The fixture checks that each
guest leads one group before the benchmark starts. The guests have
separate kernels and disks on one physical runner. Only the gateway
process and its local voters contribute to the Go allocation counters.
The other two heaps are excluded.

| Workload | ReadIndex | Authority |
| --- | ---: | ---: |
| [Previous changing](https://github.com/thesyncim/vibedb/actions/runs/50344578730) | 8.08 ms, 45 B | 3.87 ms, 33 B |
| [Previous search](https://github.com/thesyncim/vibedb/actions/runs/50344578730) | 15.31 ms, 39 B | 13.00 ms, 39 B |
| [Repeated](https://github.com/thesyncim/vibedb/actions/runs/50347439609) | 11.89 ms, 50 B | 2.97 ms, 42 B |
| [Changing](https://github.com/thesyncim/vibedb/actions/runs/50347439609) | 6.18 ms, 47 B | 1.93 ms, 46 B |
| [Search](https://github.com/thesyncim/vibedb/actions/runs/50347439609) | 14.24 ms, 56 B | 7.25 ms, 53 B |

The new searches took less time but used more bytes per query.
All six current counters averaged less than one allocation per query.
The jobs use different runners. Compare the allocation counts separately
from wall time. The authority job also checks for actual grant-backed
reads. The [partition jobs](../operations/node-failure.md) test leader
isolation and failover separately.

#### Decode a response

To isolate ReadIndex acknowledgement decoding, run
`go test ./internal/rafttransport -run '^$' -bench '^BenchmarkReadIndexResponse$' -benchmem`.
On the same machine, decoding a detached reply used 352 bytes and one
allocation. Recycling it after Raft consumed the response used zero bytes
and zero allocations. This excludes the outbound message and Raft itself.

#### Compare SIMD and scalar kernels

For a CPU comparison, run the next command with `simd` and `nosimd`.
The target is the last of 1,024 neighbors. This measures a unit-cost
route over one packed page, excluding transport and index reads.
The weighted benchmark measures the best case for pruning, with all
1,024 weights above an established bound.

```sh
GOEXPERIMENT=simd go test ./internal/graphwalk -bench '^Benchmark(RoutePage|WeightPruning)$' -benchmem -count=4
```

### Separate consensus, encoding and traversal

```sh
go test ./gateway -run '^$' -bench '^BenchmarkLiveRF3Graph$' -benchmem -benchtime=250x
go test ./sql/driver ./shardservice -run '^$' -bench '^Benchmark(DescribeSessionGraph|ReplicatedGraphProbe|GraphProbeWire)$' -benchmem
GOEXPERIMENT=simd go test ./internal/graphwalk ./graph -run 'TestPacked|TestExpansionTails' -bench '^Benchmark(GraphPacked|ShardExpand)$' -benchmem
go test ./graph/sqlgraph -run '^$' -bench '^BenchmarkExportRange$' -benchmem -benchtime=10x
```

| Benchmark | Scope |
| --- | --- |
| `LiveRF3Graph` | Two prepared hops through one vertex and two edge groups. All nine members, WALs, TLS, quorum reads and background Raft work share a process. Excludes setup and writes. |
| `DescribeSessionGraph` | Copy names and paths from a parsed graph declaration. |
| `ReplicatedGraphProbe` | Expand an indexed vertex at an established read cut. Compare 64 targets in one reply (`1`) with four replies (`paged`) or 64 ID and weight pairs (`weighted`). |
| `GraphProbeWire` | Encode and decode requests and frame packed responses. |
| `GraphPacked` | Compare scalar and CPU-selected membership checks on the same unaligned buffers. |
| `ExportRange` | Build and close a mapped chain of 4,096 vertices. Reports calculated file bytes per vertex separately from Go allocations. |

### Measure prepared writes

```sh
go test . -run '^$' -bench '^Benchmark(PreparedInsert|RemoteTCP)$' -benchmem -benchtime=2000x -count=3
```

`RemoteTCP` counts client and server activity over loopback after setup,
TLS and preparation. `PreparedInsert` compares a changing boxed integer
with a stable pointer in the `-bound` cases. Each new row includes
storage growth, index and journal buffers and commit work. Check bytes
and profiles when `allocs/op` rounds down to zero.

### Run a graph larger than each shard’s RAM

Use a Linux Docker engine on amd64 or arm64. The script starts four
shard containers and a client on one host. Each has 128 MiB of memory
and swap disabled.

```sh
VIBEDB_CLUSTER_NODES=20480 GRAPH_MEMORY=128m bash scripts/bench/run-graph-cluster.sh
```

The directed graph contains 20,480 nodes and 20,971,520 edges in about
640 MiB of shard files. Each file exceeds its process's memory limit.
Verify the SQL result is 40 hops and all four shards received requests.
The client uses a file-backed queue and bitmap with scan pages enabled.
The timer starts after preparation, initial stream access and page
buffer reservation. Peak memory includes setup.

## Read authority overhead

Run `go test ./internal/raftauthority ./internal/raftservice -run '^$' -bench 'BenchmarkAuthorityRenewal|BenchmarkLinearizablePointReadCutAuthorityFastInto4KiB' -benchmem -count=3`.
On an M4 Max with two Go processors, median local renewal took 1.27 µs
and a 4 KiB read under an existing authority token took 188 ns. Both
reported 0 B/op and 0 allocs/op. The renewal fixture grants two votes
in process. The read fixture copies from a fixed buffer and checks the
fence without retaining per-read history. Neither measures network or
storage latency.

The leader can start renewal after three quarters of its usable window.
Under continuous demand that threshold falls from about 3.07 s to 306 ms
with [policy 2](../design/reads-and-time.md#read-authority). Budget for
more renewal traffic when comparing healthy reads with failover speed.

## Election during discovery

`BenchmarkDiscoveryDuringElection` in `./gateway` holds one probe open
until cancellation. Two followers initially name that voter. The next
probe sees voter 2 as leader in a higher term. The regression test
exhausted a one-second deadline before follower refresh. Both builds below refresh
followers. These are medians of three ten-iteration runs on an M4 Max
with two Go processors and concurrent builds.

| Discovery during election | Time | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Per-probe deadlines (`b3f4b248c`) | 127.86 ms | 13,392 | 74 |
| Shared deadline and reused scratch | 131.54 ms | 3,460 | 16 |

The benchmark includes a 25 ms hedge and a 100 ms refresh timer. It uses
a simulated transport that allocates responses. Pool misses, worker
launches and deadline setup still allocate. The measured improvement
is in allocation volume. The timing includes scheduler delays.
The [Docker checks](../design/promotion-voters.md#timing-survivor-checks)
exercise real elections and SQL.


## Abort recovery after a split

These local checks ran on an M4 Max with two Go processors. Each value
is the median of three runs of 100,000 operations.

| Benchmark | Time per operation | Bytes allocated | Allocations |
| --- | ---: | ---: | ---: |
| `BenchmarkPagedAbortReleaseWitness` | 167.3 ns | 0 | 0 |
| `BenchmarkArchivedAbortAfterParentRemoval` | 1.582 µs | 0 | 0 |
| `BenchmarkSplitAbortReceipt` | 157.1 ns | 0 | 0 |

The first benchmark verifies a synthetic summary with one million
released pages. The second uses a test catalog and a simulated archive
lookup. The third checks a receipt in memory. None measures staging,
network round trips, Raft consensus or disk access.

`BenchmarkResumePagedAbortRelease` starts with 32 of 64 pages already
released. It times the gateway loop with a simulated participant that
updates the counters on each proposal. The median of three runs of
100,000 recoveries on the same machine was 746.5 ns per recovery at
0 B/op and 0 allocations/op. This excludes command encoding, network
traffic and durable apply. The live RF3 test exercises an interrupted
700-row abort and checks that a fresh gateway rejects the opposite
decision after either commit or abort.

### Live RF3 staging and abort

`BenchmarkLiveRF3PagedStageAbort` stages 700 puts on one shard in three
pages, then aborts them. Each cycle uses a fresh transaction ID and the
same keys. One warmup cycle and cluster setup are excluded. The client
and three replicas run on one Mac with TLS, Raft and durable apply.
Allocation counts include all goroutines in the process.

| Version | Median ms/cycle | Range (ms) | B/cycle | Allocations/cycle |
| --- | ---: | ---: | ---: | ---: |
| 7ae90b0f8 | 49.60 | 30.88–57.99 | 5,731,178 | 27,314 |
| Packed intents and reused key parsing | 35.16 | 31.55–40.70 | 4,173,202 | 9,615 |

Medians of three interleaved runs per build on an M4 Max with SIMD
enabled. Allocation traffic fell 27% and allocation count fell 65%.
The timing ranges overlap. These measurements do not establish a
latency improvement across hosts or measure peak resident memory.

```sh
GOEXPERIMENT=simd go test ./gateway -run '^$' -cpu=2 -bench '^BenchmarkLiveRF3PagedStageAbort$' -benchtime=100x -count=3 -benchmem
```

A follow-up run compared the same benchmark with a single gateway copy
of staged writes and a page index that stores row offsets. The baseline
was rebuilt from `c6478d167`. Compare within this run because the same
baseline's timing changed between runs.

| Version | Median ms/cycle | Range (ms) | B/cycle | Allocations/cycle |
| --- | ---: | ---: | ---: | ---: |
| c6478d167 | 39.38 | 31.20–86.35 | 4,181,690 | 9,641 |
| Shared staged bytes and row offsets | 46.67 | 38.88–58.54 | 3,540,080 | 1,889 |

The median cycle took 19% longer in this sample. Allocations fell 80%
and allocated bytes fell 15%. Timing varied substantially across runs.

### Finding receipts after successive splits

The gateway can now look for an archived receipt on intermediate voters.
These medians cover three runs of 100,000 iterations on an Apple M4 Max
with two Go processors. All measured 0 B/op and 0 allocations/op.

| Gateway operation | Before | After |
| --- | ---: | ---: |
| Verify eight split links | 4.42 µs | 3.08 µs |
| Verify eight links and locate a voter in the fifth generation | unavailable | 2.82 µs |
| Recover an abort with a simulated child lookup | 1.09 µs | 1.23 µs |

The operations ran separately. Timing varies between samples, and the
abort path now rechecks the catalog during lookup. These benchmarks
exclude network latency and disk reads.

```sh
GOEXPERIMENT=simd go test ./gateway -cpu=2 -run '^$' -bench 'Benchmark(SplitReceiptPath|IntermediateReceiptHolder|ArchivedAbortAfterParentRemoval)$' -benchtime=100000x -benchmem -count=3
```

### Large split receipt transfers

The same 131.25 MiB stream crosses the old 128 MiB limit in two
benchmarks. Medians of three runs on an M4 Max with two Go processors
use decimal MB/s. Allocation traffic includes both endpoints.

| Path | Time | MB/s | B/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: |
| Reused loopback TCP, no disk | 71.9 ms | 1,914 | 0 | 0 |
| New mutual TLS connection and durable archive replacement | 234.7 ms | 586 | 403,960 | 1,192 |

The TCP benchmark checks framing and chunk digests and discards the
output. The archive benchmark generates 2,457,600 ordered synthetic
records from one reusable batch, validates their structure, syncs the
file and directory, then checks the published length and final batch
outside the timer. Neither measures source database export, physical
cross-host traffic or peak RSS.

For the existing 56 KiB cold archive benchmark, median time changed
from 11.53 to 10.75 ms and allocations from 1,166 to 1,164 in three
20-iteration runs. This small sample does not establish a speedup.

```sh
GOEXPERIMENT=simd go test ./internal/splitartifact -cpu=2 -run '^$' -bench '^BenchmarkLargeReceiptStream$' -benchmem -benchtime=5x -count=3
GOEXPERIMENT=simd go test ./cmd/vibedb-shard -cpu=2 -run '^$' -bench '^BenchmarkRF3LargeReceiptArchive$' -benchmem -benchtime=3x -count=3
```

### Inherited receipt archives

The [two-hop recovery test](../../cmd/vibedb-shard/rf3_receipt_history_test.go)
uses loopback sockets and three separate inventory directories. After
each transfer it closes the previous inventory and reopens the next one.
It checks the same receipt without a running source. The transport uses
test peer identities. This does not exercise a live cluster cutover.

Medians of three runs of 10,000 operations on an Apple M4 Max with two
Go processors compare commit `77e5b86b6` with reusable archive handles.

| Local operation | Before | After | B/op before → after | Allocations before → after |
| --- | ---: | ---: | ---: | ---: |
| Verify a receipt in a one-record inherited file | 511 ns | 591 ns | 0 → 0 | 0 → 0 |
| Export a 56 KiB ancestor file | 15.67 µs | 1.64 µs | 894 → 0 | 11 → 0 |

Warm export reused an open file and was about 9.5× faster. Single-record
lookup was 16% slower in this sample. Both benchmarks use warm OS file
caches. Export uses a pooled 64 KiB buffer and discards output. These
numbers exclude cold opens, cache eviction, network time, the source
seal check and destination sync.

```sh
GOEXPERIMENT=simd go test ./cmd/vibedb-shard -cpu=2 -run '^$' -bench '^BenchmarkRF3(InheritedReceiptLookup|AncestorExport)$' -benchtime=10000x -benchmem -count=3
```

### Searching receipt archives

The [lookup benchmarks](../../cmd/vibedb-shard/rf3_receipt_lookup_test.go)
compare `70de7091e` with bounded per-file search caches. Medians of three
interleaved runs on an M4 Max used two Go processors and 30,000 warm
local lookups or 5,000 loopback requests per run.

| Lookup | Before | With search cache |
| --- | ---: | ---: |
| Repeated inherited receipt | 1,018 ns | 245 ns |
| Changing lanes, 31 records | 3,261 ns | 286 ns |
| Changing lanes, 65,536 records | 12.37 µs | 5.10 µs |
| Repeated receipt over reused mutual TLS | 31.93 µs | 31.01 µs |

Local runs measured 0 B/op and 0 allocations/op. Both loopback builds
reported 1 B/op and 0 whole allocations/op. The changing-lane workloads
use the same pseudorandom sequence of successful reads on both builds.
They exclude archive creation, first open and cache initialization.
The loopback result does not establish a cross-host speedup.

```sh
GOEXPERIMENT=simd go test ./cmd/vibedb-shard -cpu=2 -run '^$' -bench '^BenchmarkRF3(ChangingReceiptLookup|InheritedReceiptLookup)$' -benchtime=30000x -benchmem -count=3
GOEXPERIMENT=simd go test ./cmd/vibedb-shard -cpu=2 -run '^$' -bench '^BenchmarkRemoteSplitReceipt$/^stream$' -benchtime=5000x -benchmem -count=3
```

### Retrying an archive publication

The [rewrite benchmark](../../cmd/vibedb-shard/rf3_split_receipts_test.go)
starts with a published 896 KiB archive of 16,384 records. It compares
`d41541cb6` with streaming comparison on the same Apple M4 Max. Medians
cover three interleaved runs of 30 replacements with two Go processors.

| Incoming archive | Before | After | Allocations before → after |
| --- | ---: | ---: | ---: |
| Identical | 9.70 ms | 0.157 ms | 26 → 14 |
| First record changed | 10.23 ms | 9.30 ms | 26 → 25 |
| Last record changed | 10.10 ms | 10.53 ms | 26 → 25 |

The identical retry preserves the inode and needs no extra archive
space. It still validates all incoming records and syncs the directory.
The last-record case rereads the matching prefix. Both changed cases
still write and sync a complete new file. These measurements exclude
network transfer. The cold TLS benchmarks vary the first record to
force a replacement on every iteration.

```sh
GOEXPERIMENT=simd go test ./cmd/vibedb-shard -cpu=2 -run '^$' -bench '^BenchmarkRF3ArchiveRewrite$' -benchtime=30x -benchmem -count=3
```

## Synchronous columnar tablet rewrites

Run `go test ./store/durable -run '^$' -bench '^BenchmarkColumnarTabletRewrite$' -benchtime=50x -count=3 -benchmem`.
Each commit replaces a sorted set of existing keys with one of two
alternating six-column batches. Setup, input generation and the first
two writes are outside the timer. The benchmark includes synchronous
storage and excludes SQL compilation, replication and network transfer.

| Rows per commit | Before workspace reuse | First pass | Current | Allocations/op across the three versions |
| ---: | ---: | ---: | ---: | ---: |
| 50 | 265,504 B/op | 3,994 B/op | 318 B/op | 73 → 17 → 0 |
| 1,024 | 629,721 B/op | 9,501 B/op | 291 B/op | 102 → 19 → 0 |

These are medians of three runs on an M4 Max with two Go processors.
The first two columns of measurements come from alternating runs of
`3764be819` and `66e506b0c`. The current runs measured 45.7 and 68.5 ms
per commit respectively. Concurrent disk activity varied across runs,
so these timings cannot establish a speedup.

On Linux arm64 with tmpfs, three runs of 500 commits measured 67.8 µs
and 519 µs respectively. Both used 282 B/op. This measures the CPU and
memory path without physical disk latency. Go rounds down allocations
per operation, so a displayed zero still allows periodic heap growth.

Updates and deletes share a workspace. Each retains one 64 KiB encode
buffer, up to 64 KiB of staged images and three batches capped at
512 KiB of payload each. Release clears borrowed names and keys and
drops decoded key arenas above 128 KiB. At most eight idle workspaces
survive across tables.

The measurements above used the original eight-leaf router optimization.
The writer now supports tablets up to 4,096 leaves. Inserts and deletes
share one staging loop that writes only the encoded replacements. When
every replacement matches its retired page, local ID and boundary, the
writer validates the span between the first and last edit. It checks for
readers again under the publication fence before changing references.
A pinned snapshot keeps the original router while the writer publishes
a copy. Layout changes and larger staging buffers can still allocate.

### Resident tablet routing

Run `go test ./internal/storeio -run '^$' -bench '^BenchmarkResidentTablet(Updates|SparseRange)$' -benchmem -count 3 -benchtime=200ms`.
Each iteration changes one reference in the middle of a tablet. Both
benchmarks validate the routing information and publish the update.
The full check starts with a complete tablet. The sparse check also
knows which position changed. Medians on an M4 Max with two Go
processors follow.

| Leaves | Full check | Sparse check | Heap per update, both |
| ---: | ---: | ---: | ---: |
| 1 | 287 ns | 382 ns | 0 B |
| 8 | 553 ns | 473 ns | 0 B |
| 129 | 7.34 µs | 552 ns | 0 B |
| 4,096 | 305 µs | 811 ns | 0 B |

Single-leaf tablets use the full check. Widely separated edits still
require validating the intervening positions. These timings exclude
building the leaf list, planning anchors, encoding pages, storage and
snapshot acquisition. A full commit still traverses tablet metadata.

With sparse routing enabled, repeating the Linux tmpfs rewrite benchmark
above gave 78.7 µs for 50 rows and 586 µs for 1,024 rows. Both medians
were 282 B/op. These small rewrites were slower in this run than the
earlier 67.8 µs and 519 µs measurements. The router microbenchmark
does not establish an end-to-end speedup.

For a closer comparison, four alternating pairs of 1,000 commits on
the same Linux arm64 tmpfs gave the following medians. Each pair used
the opposite order from the previous pair.

| Rows | Baseline `daa9f03a3` | Sparse routing |
| ---: | ---: | ---: |
| 50 | 34.5 µs | 36.7 µs |
| 1,024 | 259 µs | 250 µs |

The 50-row median rose by 6.3% and the 1,024-row median fell by 3.5%.
The samples overlap for both sizes. All runs used 282–288 B/op.

### Planning and encoding tablet pages

Run `go test ./internal/storeio -run '^$' -bench '^BenchmarkTabletLayoutCommit$' -benchmem -count 3 -benchtime=300ms`.
A columnar commit needs the number of anchor pages before it reserves
space. It can reuse those page boundaries when staging and encoding
because assigning physical references leaves the keys and local IDs
unchanged. The encoder checks the final references before publication.

The benchmark varies the number of planning passes and uses the same
encoder in both cases. It includes the root, locator and anchor pages,
with no disk I/O. Medians on an M4 Max with two Go processors follow.

| Leaves | Three passes | One pass | Heap per operation, both |
| ---: | ---: | ---: | ---: |
| 1 | 2.89 µs | 2.93 µs | 0 B |
| 256 | 124 µs | 70.4 µs | 0 B |
| 4,096 | 2.82 ms | 1.58 ms | 0 B |

The single-leaf samples overlap. For larger tablets the median time
fell by about 44%. Each rewrite still encodes all anchor pages.

Four alternating pairs of 1,000 full rewrites on Linux arm64 tmpfs
compared this change against `603fff1a7`. The 50-row median went from
26.7 to 25.9 µs and the 1,024-row median from 196 to 191 µs. The samples
overlap. Full operations used 282–288 B/op. A separate macOS heap
profile traced recurring allocations to the immutable state records
created by `nextFileState` for publication.

### Reusing physical columnar publication records

The earlier measurements used a new immutable record for every physical
commit. The first reuse implementation alternated between two records
when the previous one is safe to overwrite. This includes direct
`PutColumnarBatch` calls on a table created without a column schema.
The durability barriers and on-disk format are unchanged.

Run `BenchmarkColumnarTabletRewrite` as above with three repetitions.
The Linux arm64 tmpfs runs used 500 commits each. The macOS M4 Max
runs used 100 commits each on disk. Both used two Go processors.

| Platform | Rows | Earlier heap | New median | New range | Median time |
| --- | ---: | ---: | ---: | ---: | ---: |
| Linux | 50 | 282 B/op | 0 B/op | 0 B/op | 34.9 µs |
| Linux | 1,024 | 282 B/op | 0 B/op | 0–10 B/op | 240 µs |
| macOS | 50 | 318 B/op | 1 B/op | 1 B/op | 42.1 ms |
| macOS | 1,024 | 291 B/op | 0 B/op | 0–15 B/op | 50.7 ms |

The earlier macOS measurements used 50 commits per run. These are
separate runs under varying load. Use them to identify recurring heap
costs, not to infer a change in disk latency. A separate Linux run with
heap profiling enabled averaged 1 B/op across 3,000 commits of 1,024
rows. The repeated allocation of blocks of 17 state records disappeared.
The benchmark still rounds byte counts and does not prove zero heap.

### Rewrites with a pinned snapshot

The writer now keeps three publication records per active columnar
table. One can remain pinned while the other two alternate. The extra
record holds 280 bytes of state on 64-bit Go. A lease protects its exact
physical generation. The writer also checks the live portion of the
durability queue and the current, visible, durable and checkpoint roots.
An active direct read or three occupied records still require an immutable
fallback. Asynchronous writes and checkpoint groups keep their existing
physical publication paths.

On a synchronous journal-backed table, the first edit after a snapshot
detaches the affected tablet's routing entries. Later edits can update those
entries while every snapshot predates that copy. The writer checks again
under the publication fence. Shared entries in other tablets and the
rules for retiring disk pages remain unchanged.

Run `go test ./store/durable -run '^$' -bench '^BenchmarkColumnarPinnedRewrite$' -benchmem -benchtime=512x`.
The benchmark replaces 50 rows per synchronous commit and refreshes the
snapshot through `SnapshotInto` every 32 commits. The timer includes
snapshot acquisition and any routing copies needed after each refresh.

Four alternating pairs on Linux arm64 tmpfs with two Go processors
compared the same benchmark against `021129d0d`. Each run used 512
commits. The table shows medians.

| Rows and readers | Earlier heap | New heap | Earlier time | New time |
| --- | ---: | ---: | ---: | ---: |
| 50, snapshot refreshed every 32 commits | 3,409 B/op | 190 B/op | 66.7 µs | 54.7 µs |
| 50, no reader | 0 B/op | 5 B/op | 64.9 µs | 62.2 µs |
| 1,024, no reader | 0 B/op | 0 B/op | 531 µs | 523 µs |

Pinned writes used 94.4% less heap. Their reported allocation count
fell from 9 to 0 per operation after rounding. That version copied routing entries
after each snapshot refresh. Without readers, individual runs measured
0–10 B/op across both versions. Timing varied widely across pairs.

### Reusing the previous router

The writer keeps one previous routing image when a snapshot forces
a copy of a tablet with unchanged boundaries. Other tablets share
their routing entries. After older snapshots release the previous
image, the writer can reuse it for the same tablet. It checks every
reference because the image may have missed several sparse edits.
A direct reader, an older snapshot or a changed layout can still force
a copy. The disk page retirement rules are unchanged.

Four alternating pairs of 512 commits on Linux arm64 tmpfs compared
the same workloads against `96db15b87`. Times and bytes are medians.

| Rows and readers | Earlier heap | New heap | Earlier time | New time |
| --- | ---: | ---: | ---: | ---: |
| 50, snapshot refreshed every 32 commits | 190 B/op | 102 B/op | 35.2 µs | 33.7 µs |
| 50, no reader | 0 B/op | 0 B/op | 38.5 µs | 37.0 µs |
| 1,024, no reader | 0 B/op | 0 B/op | 274 µs | 270 µs |

The latency samples overlap. A separate 4,096-commit pinned run used
98 B/op. Its heap profile attributed 384 KiB to page-cache frame blocks.
The directory grows on demand, so the cost depends on cache occupancy
and how long readers retain old pages.

### Reclaiming cache frames during pinned rewrites

A snapshot keeps the physical pages for its generation alive. It does
not need every intermediate version in RAM. After publishing a synchronous
journal-backed columnar rewrite, the writer releases its own page leases
and asks the cache to evict superseded, durable versions. Dirty pages and
pages still in use stay resident. Reading an evicted version through an
old snapshot can now require disk I/O. Disk reclamation still waits for
the reader and recovery fences.

Four alternating pairs of 512 commits on Linux arm64 tmpfs compared
the same benchmarks against `5dcb62d03`. Results are medians.

| Rows and readers | Earlier heap | New heap | Earlier time | New time |
| --- | ---: | ---: | ---: | ---: |
| 50, snapshot refreshed every 32 commits | 101.5 B/op | 6 B/op | 57.2 µs | 58.0 µs |
| 50, no reader | 5 B/op | 5 B/op | 68.7 µs | 62.1 µs |
| 1,024, no reader | 0 B/op | 0 B/op | 432 µs | 417 µs |

The pinned samples ranged from 5 to 16 B/op. Timings overlapped.
Repeating the 4,096-commit pinned profile reduced the measured heap
from 98 to 2 B/op. The earlier 384 KiB of frame block growth disappeared.
`TestColumnarPinnedCleanFrameReuse` verifies that the cache stays
bounded during 24 replacements and the old row reloads from disk.

### Snapshot readback during rewrites

`BenchmarkColumnarSnapshotReadback` reads the first row after each
50-row rewrite and checks its value against the snapshot taken at the
start of each block of 32 commits. The counter measures cache page
loads across the entire block. It does not measure physical device I/O.

When a snapshot holds the outgoing root, the writer skips immediate
eviction for up to eight replaced pages. They still compete for ordinary
cache space. The next such replacement retires the previous hints.
`TestColumnarPinnedCleanFrameReuse` keeps both snapshots open and checks
that the newer row stays warm and the older row reloads correctly.

Four alternating pairs of 512 commits on Linux arm64 tmpfs against
`6d53e4c8e` gave these medians. Every readback run went from one page
load per snapshot to zero. Readback time increased 6.2% on this setup.
The timing ranges overlap, so a latency win remains unproven.

| Workload | Earlier time | New time | Earlier B/op | New B/op |
| --- | ---: | ---: | ---: | ---: |
| Snapshot readback | 58.7 µs | 62.4 µs | 11 | 5.5 |
| Pinned rewrite | 63.2 µs | 63.1 µs | 6 | 5 |
| 50 rows, no reader | 63.9 µs | 68.6 µs | 0 | 0 |
| 1,024 rows, no reader | 499.2 µs | 505.8 µs | 0 | 0 |

### Snapshot lease scans

Writers now scan through the highest lease slot ever probed on a table.
The bound grows before a reservation becomes visible and never shrinks.
A table that has used every slot still pays for a full scan. An untouched
table skips the slot array entirely.

Two alternating pairs against `3872b7e4c` on macOS arm64 with two Go
processors measured `BenchmarkSnapshotLeaseTable/minimum` on an untouched
table at 775–3,697 ns before and 12–17 ns after. Opening the default
table took 16,416 bytes and two allocations in both builds. Serial and
parallel acquire/release both reported 0 B/op and 0 allocs/op. Host
load varied too much to draw conclusions about acquisition speed.

Four alternating pairs on Linux arm64 tmpfs with 4,096 commits per run
gave these medians against the same revision.

| Workload | Earlier | New | Median B/op before and after |
| --- | ---: | ---: | ---: |
| Pinned rewrite | 59.51 µs | 44.83 µs | 2 |
| Snapshot readback | 56.63 µs | 52.19 µs | 0 |

All samples reported 0 allocs/op and readback recorded no page reloads.
Individual samples ranged from 0 to 2 B/op, so these runs cannot establish
zero heap usage on every commit.

### First snapshot copy on a one-bucket table

A one-bucket router stores its bucket directly. A split can keep direct
lookup when the new IDs match their lexical ranks. A merge back to one
bucket releases the larger index. Existing snapshots keep their original image. Local ID zero shares an immutable membership
bitmap. Other local IDs need a private 512-byte bitmap.

Two alternating pairs of `BenchmarkResidentBucketSingleReplace` on macOS
arm64 compared local ID zero with `0a02d8ba5`.

| Per index replacement | Earlier | Direct |
| --- | ---: | ---: |
| Retained index bytes | 2,344 | 80 |
| Heap bytes | 2,400 | 80 |
| Allocations | 3 | 1 |
| Time | 396–779 ns | 20–23 ns |

The index numbers exclude the route cell and fence owned by the tree.
On Linux arm64, allocation profiles with sampling rate 1 isolated the
timed loop of `BenchmarkColumnarPinnedRewrite` from table setup. Total
allocations attributed to router replacement across 4,096 commits fell
from 2.98 KiB to 0.71 KiB. The first detached router still allocates,
even when the benchmark rounds down to zero allocations per operation.

### Replacing a sparse tablet

`BenchmarkResidentTabletDetach` replaces a single leaf while the previous
router remains readable. The replacement walks set bits in the membership
bitmap and stores the tree, index and router together. The page handle has
its own lifetime so a later split can share it. On macOS arm64 the first
replacement went from 720 B and seven allocations at `3edf9fbf8` to 688 B
and two allocations. This benchmark forces a new image each time. It
measures a different cost from repeated writes that rotate two images.

### SQLite comparison on a busy M4 Max

[All 36 samples](sqlite-dense.csv) use the [dense workload](#high-cardinality-secondary-index-and-process-memory)
at `aa4802d8c` with Go 1.27.0, SIMD enabled, six Go processors and
SQLite 3.51.0 through its native C API on macOS. Two passes alternated
engine order across three runs per key order. Each load inserted 16,384
rows in 256 durable transactions. No extra SQLite sync was added.

Other builds ran during sampling. Indexed loads took 1.58–5.97 s for
VibeDB and 0.28–2.34 s for SQLite. Treat timings as observations under
contention. Small differences need an idle-host rerun. These SQL
measurements do not exercise distributed consensus or isolate the effect
of the columnar router changes.

Median indexed file sizes in KiB after close include all files in each
fresh database directory. Logical size counts sparse regions. Allocated
size sums filesystem blocks.

| Secondary key order | VibeDB logical | SQLite logical | VibeDB allocated | SQLite allocated |
| --- | ---: | ---: | ---: | ---: |
| Ordered | 449.91 | 504 | 428 | 504 |
| Permuted | 457.91 | 504 | 424 | 504 |
| Random | 505.91 | 500 | 416 | 500 |

With random keys, the secondary index added 252.05 KiB of logical length
in VibeDB and 220 KiB in SQLite. Grouping four inserts per transaction
raised the random-key VibeDB file to 579.91 KiB versus SQLite's 500 KiB.
Both used a median of 508 KiB of allocated blocks for that grouped case.

Medians below pool all 18 samples per engine. RSS includes process startup.

| Operation | VibeDB | SQLite |
| --- | ---: | ---: |
| Unindexed load | 3.212 s | 0.455 s |
| Indexed load | 2.453 s | 0.673 s |
| Grouped indexed load | 6.525 s | 0.611 s |
| Primary lookup | 5.39 µs | 4.80 µs |
| Team lookup | 6.63 µs | 7.85 µs |
| 128-row range | 39.62 µs | 15.30 µs |
| 128-row self-join | 32.47 µs | 20.14 µs |
| Full sum | 2.305 ms | 0.844 ms |
| Idle peak RSS | 16.20 MiB | 1.31 MiB |
| Indexed load peak RSS | 32.91 MiB | 2.69 MiB |
| Point read peak RSS | 24.09 MiB | 2.42 MiB |

The CSV sums process-wide Go allocation deltas across the timed read and
query loops. One sum loop recorded one 48-byte allocation. All other
loops recorded zero. SQLite has no matching Go counters. Load allocations
were outside this measurement.

### Longer integer scans against SQLite

Set `DENSE_LONG=1` for the `queries` stage of both dense programs. This
runs 40,000 ranges, 40,000 joins and 500 sums per sample. The default
remains 32 of each. Both modes check the row count and total on every
execution.

These are six-run medians in microseconds on the M4 Max. The three
binaries ran in all six orders with two Go processors. The Go programs
reopened the same ordered 16,384-row indexed database. SQLite 3.51.0
reopened an equivalent WAL database. The baseline at `92aa43fc2` used
the same extended iteration counts. This comparison covers read execution
only. Other builds ran on the host.

| Prepared query | Earlier VibeDB | VibeDB | SQLite |
| --- | ---: | ---: | ---: |
| 128-row primary range | 46.16 | 24.62 | 16.88 |
| 128-row primary self-join | 47.14 | 24.55 | 25.30 |
| Full sum | 2,844.94 | 166.61 | 890.06 |

The range and join share the projected reader for this query shape.
The reader reuses key validation while a cache frame stays immutable and
writes a single projected integer directly into the result. The sum uses
a batched decoder when a linear sequence has no affixes or zero padding.
Arbitrary values, wider results and joins with multiple matches may have
different costs. The join timings overlap. Each VibeDB range sample
recorded one 48-byte allocation across 40,000 calls. The new join and sum
loops recorded none.

### Seeking front-compressed primary keys

Point lookup and both range boundaries now search the first key of each
candidate block, then walk at most 63 suffixes in one block. The search
tracks how many bytes matched the previous key. When the next key copies
the first mismatching byte, it can skip the suffix comparison. This needs
no additional index, reconstructed keys or change to the disk format.

On the M4 Max, three alternating pairs of `BenchmarkFrontSeekBounds`
measured both ends of a 128-row range within 256 front-compressed keys.
The median fell from 5,115 ns at `53b415dd7` to 428 ns. Both reported
0 B/op and 0 allocs/op.

[SQL samples in execution order](compact-seek.csv) use the longer dense
workload above with eight runs per binary. Each engine reopened its
ordered database. The experimental version added a separate loop for
linear projections. It showed no consistent gain and was dropped.

| Median per query | Baseline | Shared seek | SQLite 3.51.0 |
| --- | ---: | ---: | ---: |
| 128-row primary range | 20.43 µs | 11.48 µs | 12.49 µs |
| Primary self-join | 18.52 µs | 11.70 µs | 17.41 µs |
| Full sum | 126.98 µs | 104.74 µs | 603.49 µs |

Host load varied substantially. Shared-seek ranges spanned 10.15–39.50 µs
and SQLite ranges spanned 5.84–39.07 µs. The full sum has no range
boundary and illustrates the timing variation. The Go range loop recorded
one 48-byte allocation per 40,000 queries in both versions.

### Tracking the 48-byte range allocation

A Go allocation profile with sampling rate 1 traced the single 48-byte
allocation in the longer range loop to the SQL driver's cancellation
interface assertion. The driver now checks its cooperative wrapper by
concrete type, including the pointer form used by reusable statements.
Other contexts still use their Done channel.

On macOS arm64 with Go 1.27.0, SIMD and two Go processors, the unprofiled
`eb6a52283` binary reproduced one 48-byte allocation in 40,000 ranges.
Three fresh processes with the change reopened the same ordered database.
Each reported zero mallocs and zero allocated bytes across the timed
40,000 ranges, 40,000 joins and 500 sums with `DENSE_LONG=1`. The counters
exclude preparation and warm-up. These measurements cover reads only.

### Reusing exact-index buffers between checkpoints

A snapshot keeps the in-memory index it captured. Recovery rebuilds its
index from disk. Retired buffers can therefore return to the two-slot pool
once readers have passed their generation, even while the old recovery
root still protects its pages. This also reduces how often the batch writer
falls back to a physical split because the pool is exhausted.

On an M4 Max with GOMAXPROCS=2, the dense grouped load inserted 16,384
rows in 256 transactions. Each run used a fresh database. The harness
sampled runtime.ReadMemStats around the whole insert loop, including
argument preparation and transaction control. RSS covers the process.

| Run order | Load | Heap bytes allocated | Allocations | Peak RSS | Table file length |
| --- | ---: | ---: | ---: | ---: | ---: |
| 9e984a49f | 9.54 s | 36,011,328 | 85,290 | 34.0 MiB | 472 KiB |
| Reader floor | 5.08 s | 9,671,768 | 82,713 | 31.6 MiB | 496 KiB |
| Reader floor | 4.32 s | 10,847,904 | 82,746 | 32.0 MiB | 496 KiB |
| 9e984a49f | 9.59 s | 38,625,008 | 85,167 | 33.8 MiB | 472 KiB |

The host was busy. These two pairs show a reduction in allocation volume
and a 24 KiB increase in table length for this workload. Each journal was
5 KiB. The table length excludes the catalog and any sparse-file savings.

### Prepared inserts inside a transaction

Run the dense Go benchmark with `DENSE_ALLOCS=1` and `grouped` on a
fresh database. It samples process heap counters around 1,024 calls to
`Exec`, each inserting 16 rows. Four calls share one transaction. Argument
boxing, begin and commit are outside these counters. Work triggered by
statement snapshot refresh, including checkpoints, is inside them.

| Build | Allocations in Exec | Calls with zero allocations |
| --- | ---: | ---: |
| 39158bf23 | 36,694 and 36,621 | 0 and 0 |
| Reused rows and duplicate checks | 988 and 922 | 850 and 863 |

Both pairs used the allocation profiler on an M4 Max. In the first pair,
allocations for staged mutation objects fell from 16,384 to 64 and row
buffer allocations fell from 16,384 to 73. Split checkpoints and batch
descriptor storage still allocated. These counts do not measure latency.

The connection can reuse up to 256 mutation entries per retained table
and up to 64 KiB of row buffers in that pool. A buffer over 2 KiB skips
the pool. Duplicate checks reuse a cleared map for 9–128 input rows.

### Heap allocations during grouped commits

With `DENSE_ALLOCS=1`, the dense grouped benchmark also samples the
process heap immediately before and after each explicit commit. A fresh
database starts each run. The counters include other runtime activity
during those calls. They exclude argument preparation, begin and execution.

| M4 Max run order | Commit calls | Allocations | Heap bytes allocated | Calls with zero allocations |
| --- | ---: | ---: | ---: | ---: |
| 623ffa739 | 256 | 1,542 | 3,130,824 | 0 |
| Private batch | 256 | 1,284 | 3,128,816 | 190 |
| Private batch | 256 | 1,288 | 3,129,040 | 189 |
| 623ffa739 | 256 | 1,540 | 3,130,696 | 0 |

SQL streams puts and deletes into a private batch. A public
`Table.Update` callback can retain a handle, so it still receives a
fresh one that expires when the callback returns. Avoiding that small
object leaves almost all of the allocated bytes to address.

### Sizing commit and checkpoint buffers

The commit worker starts with room for up to 64 write descriptors and
grows storage for larger groups. The configured buffer count still limits
automatic grouping. Manual checkpoints still drain the complete authorized
cut, including when it exceeds that limit. The materialization path reserves
space for both patches and full writes before merging them.

A two-way tail split uses local replacement and retirement descriptors.
The writer encodes the router root in the table's existing 4 KiB buffer.
The checkpoint copies those bytes into the transaction page before the
writer can reuse them. Larger partitions can allocate more descriptors.

One profiled grouped load per build on the M4 Max gave these totals.
The profiler sampled every allocation. The commit counters include cold
table setup, and the checkpoint column covers the entire load, including
checkpoints triggered during statement execution.

| Build | Bytes allocated across 256 commits | Commits with no allocations | Allocations in tail checkpoint staging |
| --- | ---: | ---: | ---: |
| c09a88e60 | 3,123,480 | 190 | 248 |
| Both changes | 2,606,736 | 189 | 0 |

Split preparation still allocated 126 objects in each profile. The page
cache directory and exact-index buffers remain major cold costs. These
measurements describe cumulative heap allocation, not resident memory.

### Indexed split fence storage

The indexed tail writer now reserves 512 bytes for fence keys on its
first split. Each new split writes beyond the published keys. A failed
attempt leaves that boundary unchanged. Long keys can use separate storage.
Checkpointing releases the full buffer for reuse. Reader snapshots continue
to own their routing data independently.

Two profiled pairs of the dense grouped load on the M4 Max gave these
counts. Each run used a fresh database and 256 commits.

| Build | Allocations during commit | Heap bytes allocated during commit |
| --- | ---: | ---: |
| dba16f91d | 1,273 and 1,275 | 2,601,688 and 2,602,552 |
| Reused fence keys | 1,155 and 1,154 | 2,591,904 and 2,591,856 |

In the first pair, the split preparation function itself went from 126
allocations to two. Both grew the leaf image buffer. The immutable router
and bucket index still allocate when a split publishes new routes.

### Bucket lookup in a single route block

When a block holds 2–128 leaves with bucket IDs starting at zero in
lexical order, the ID is the rank. The router uses the block itself for
lookup and keeps a bitmap of occupied IDs. Each published router retains
its original mapping. A sparse edit or a split beyond the block expands
the mapping into a radix tree in the same private batch as the edit.

`BenchmarkResidentRouterAppendSplit` measures a rightmost split from a
fixed starting image. The 128-leaf case pays for conversion on every
iteration. An ascending load crosses that boundary once.

| Starting leaves | CPU ns/split before → after | Heap B/split before → after | Allocations before → after |
| ---: | ---: | ---: | ---: |
| 8 | 1,288 → 743 | 3,688 → 1,928 | 8 → 6 |
| 64 | 2,892 → 1,647 | 9,000 → 4,840 | 11 → 6 |
| 127 | 3,028 → 2,656 | 9,160 → 7,400 | 8 → 6 |
| 128 | 5,504 → 8,480 | 16,528 → 19,848 | 23 → 31 |
| 4,095 | 5,496 → 5,487 | 10,216 → 10,216 | 24 → 24 |

The baseline was `386b20344`. On an M4 Max with GOMAXPROCS=1, each
sample ran 100,000 splits in a separate process. CPU time is the median
of three runs per binary, using child user plus system time divided by
the iteration count. It includes process startup and fixture setup.
Wall-clock measurements varied too widely under load to estimate latency.

Two fresh dense SQL loads recorded 1,006 and 1,007 allocations across
256 commits, down from 1,150 and 1,159. Heap allocation fell from
2.59 MB to 2.47 MB. All four runs had 190 allocation-free commits.

### Growing past one route block

A split now copies the prefix, replacement rows and suffix directly into
their destination blocks. Each half owns its search keys, so a later
edit can replace either half without keeping its sibling alive. Nodes
also shed two construction-only slice headers and an unused packed key.

These paired measurements compare `0f83ee747` with that change using
`BenchmarkResidentRouterAppendSplit` on an M4 Max. CPU figures include
process setup and are medians of three runs of 50,000 splits per size
with GOMAXPROCS=1. Compare within each row. Host load differed from the
earlier runs. Each starting tree is built independently, so the rows
describe individual splits, not elapsed time for one growing database.

| Starting leaves | CPU ns/split before → after | Heap B/split before → after | Allocations before → after |
| ---: | ---: | ---: | ---: |
| 8 | 1,640 → 1,587 | 1,928 → 1,800 | 6 → 6 |
| 64 | 3,270 → 3,064 | 4,840 → 4,584 | 6 → 6 |
| 127 | 5,086 → 5,222 | 7,400 → 7,144 | 6 → 6 |
| 128 | 14,446 → 10,056 | 19,848 → 14,912 | 31 → 21 |
| 129 | 2,531 → 2,503 | 3,416 → 3,328 | 16 → 12 |
| 130 | 2,595 → 2,621 | 3,456 → 3,368 | 16 → 12 |
| 191 | 4,508 → 4,100 | 6,152 → 6,144 | 16 → 10 |
| 192 | 5,676 → 5,105 | 8,616 → 8,544 | 19 → 13 |
| 193 | 4,197 → 3,777 | 6,216 → 6,128 | 16 → 12 |
| 4,095 | 7,893 → 7,732 | 10,216 → 10,104 | 24 → 22 |

The conversion at 128 leaves still costs more than an ordinary split.
At 127 and 130 leaves the CPU medians increased slightly and individual
sample ranges overlapped. All ten sizes used less heap per split.

### Packed integer ranges

For a single projected delta-packed integer on a uniform leaf without
overflow or a residual filter, the primary cursor now checks the packed
extent once per 64-row restart block. It still checks each addition for
overflow and calls the visitor for each returned value. Other layouts use
the general decoder. No persistent index or batch buffer is required.

Four runs per binary on an M4 Max used the ordered indexed dense workload
with `DENSE_LONG=1`, two Go processors and the same database for both
VibeDB builds. Every execution checked the row count and sum. Median
microseconds per query follow.

| Query | 6d48e934a | Block decoder | SQLite |
| --- | ---: | ---: | ---: |
| 128-row range | 23.04 | 16.62 | 12.24 |
| Primary self-join | 21.21 | 18.49 | 19.26 |
| Full sum | 176.21 | 199.69 | 778.15 |

The host was busy. Ranges spanned 14.07–29.56 µs before, 12.50–43.34 µs
after and 10.56–13.51 µs on SQLite. The new build was faster in three
of four adjacent range pairs. The last sample also took 337 µs per join
and 2.39 ms per sum. All samples are included. The sum uses a separate
path and its variation illustrates the noise in this run. Both Go builds
recorded zero heap bytes across their timed query loops.

### Delivering integer blocks to SQL

The primary range reader can now send up to 64 packed integers to SQL
per call. With space already available in the result column, SQL charges
the block's exact decimal payload once and fills the cells in place.
A block that exceeds the budget goes through scalar admission to report
the first failing row. Cold growth, shared intermediate budgets and node
reservations also keep scalar admission.

The first four mixed-query runs were noisy. Range times reached 41 ms
per thousand queries on the baseline and 70 ms on the new build. To
isolate the range, we ran the dense programs with only the first entry
in the queries loop and 200,000 timed repetitions instead of 40,000.
Each process reopened an ordered indexed database with 16,384 rows,
warmed the statement twice and verified every count and sum.

| Median per 128-row range | 815f9dbbc | Block delivery | SQLite |
| --- | ---: | ---: | ---: |
| Wall time | 7.78 µs | 6.68 µs | 5.96 µs |
| Process CPU | 7.80 µs | 6.69 µs | 5.93 µs |

Each engine ran six times on the M4 Max in all six orders with two Go
processors. CPU includes process startup and shutdown. Wall time measures
the query loop alone. Both VibeDB builds recorded zero heap bytes across
1.2 million timed ranges each. Block delivery won five of six pairs
against the previous build. Its slowest sample took 32.61 µs per range.
SQLite was faster in all six rounds. This comparison covers a single
integer column with no remaining predicate after primary key selection.

### Linear integer projections and cursor offsets

A trace of the ordered 128-row range showed 96 delta-packed scores and
32 scores encoded as a linear sequence in the next leaf. Both leaves now
deliver integer blocks. The linear decoder checks the endpoint arithmetic
and requires empty affixes and canonical decimal widths. Padded values
and strings with affixes still use the ordinary projection path.

For already materialized rows without a HAVING filter, the cursor now
skips OFFSET in one step. Exhausting a cursor-applied LIMIT clears the
current row. On an M4 Max, `BenchmarkCursorOffset` skipped one million
rows and read the next row index in 19 ns in one run, down from a median
of 3.05 ms in three runs at `6514231aa`. Both recorded zero heap bytes.
This measures cursor advancement only. It excludes the cost of finding
and materializing the result.

Repeating the six-order, 200,000-query comparison above on the M4 Max
gave these medians for the same 128-row range.

| Per range | 6514231aa | Linear blocks and cursor changes | SQLite |
| --- | ---: | ---: | ---: |
| Wall time | 11.27 µs | 9.40 µs | 10.27 µs |
| Process CPU | 10.46 µs | 8.62 µs | 9.37 µs |

The new build used less CPU than its predecessor in all six rounds and
less than SQLite in five. Each Go build recorded zero allocated bytes
in 1.2 million timed queries. Host scheduling varied substantially.
SQLite wall times ranged from 8.07 to 109.55 µs and the new build ranged
from 7.92 to 12.37 µs. Compare within this run. The result does not
establish a lead for other projections or key distributions.
