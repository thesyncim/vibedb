# Benchmark recipes

[Documentation](../README.md) · [How to compare builds](../performance.md) · [Recorded cursor results](cursor-results.md)

Run the commands below from the repository root with Go 1.27, holding the
dataset, CPU count, and durability settings constant when comparing two builds.

| Measurement goal | Section |
| --- | --- |
| Sustained prepared reads and writes over TCP | [Mixed PostgreSQL workload](#mixed-postgresql-workload) |
| Overhead of compiling a query on every call | [Embedded SQL](#embedded-sql-allocations) |
| Time to first row, full scans, and procedure results | [Scans and results](#distributed-scans-and-procedure-results) |
| Memory pressure across concurrent readers | [Group spills](#overlapping-readers-and-multi-pass-spills) or [TCP contention](#cursor-reuse-under-contention) |
| File size, memory use, and commit cost relative to SQLite | [Storage](#native-sql-storage-and-point-operations) |
| Traversals over shards larger than RAM | [Graph workloads](#sql-graph-distance-and-typed-inserts) |
| Replication, scaling, and failure recovery | [Cluster comparisons](#comparison-methods) and [fault tests](#harnesses) |

## Mixed PostgreSQL workload

[BenchmarkMixedPGWireTCP](../../pgwire/mixed_tcp_test.go) opens a temporary
file database with the default SQL durability settings. Each of 1, 4, 32 or 128
loopback TCP clients prepares an UPDATE and a point SELECT, then warms up
with 500 statements. The clients divide all 1,000 seeded rows into disjoint
ranges, including the remainder when the client count does not divide 1,000.
A cycle updates a changing key, reads it back and reads three other keys.
Each timed operation includes one binary-parameter Bind/Execute/Sync round
trip and checks the result, command tag and idle transaction status.

```sh
go test ./pgwire -run '^$' -bench '^BenchmarkMixedPGWireTCP$' -cpu=4 -benchmem -benchtime=30s -count=3
```

For a fixed count across all clients, use `-benchtime=1000000x`. Select one
level with `-bench '^BenchmarkMixedPGWireTCP$/^Clients128$'`. Run each level
in a fresh process to include first checkpoint growth in its own sample.
Alternate the order of baseline and candidate binaries on the same host.

For 100 million statements **at each concurrency**, compile once per
revision and run each point in its own process. The fixture has a one-hour
socket deadline. Leave Go collection enabled.

```sh
dir=$(mktemp -d)
go test -c -o "$dir/mixed.test" ./pgwire
for n in 32 128; do
  GOMAXPROCS=4 "$dir/mixed.test" -test.run '^$' \
    -test.bench "^BenchmarkMixedPGWireTCP$/^Clients${n}$" \
    -test.benchtime=100000000x -test.benchmem -test.timeout=65m
done
```

The process totals
`heap-allocs`, `heap-B` and `gc-cycles` cover the timed interval across clients,
server, database, dependencies and Go runtime. Divide the totals by the
iteration count before comparing runs of different lengths. Integer
`allocs/op` and `B/op` can round down to zero. These counters exclude mapped
storage and native allocations. The separate `tracked-allocs`, `tracked-frees`
and `tracked-live-B-delta` metrics cover VibeMem's tagged resources. The
fixture drains idle storage arenas and spill mappings and checks store,
I/O arena, spill and scratch lease counters against the pre-open snapshot after shutdown.

Capture full-rate Go heap profiles in a separate process. The fixture
keeps the connections open across two equal windows and forces a
collection at each boundary. By default each window covers 10,000
statements after the usual 500 per client. The example adds 6 million
warm-up statements in total, then profiles statements 6–9 million and
9–12 million. Omit `VIBEDB_PGWIRE_PROFILE_WARMUP` to include first
checkpoint growth. Inspect both object counts and bytes. The example
filters out profile serialization. Runtime, harness and library costs
still appear in the report.

```sh
dir=$(mktemp -d)
go test -c -o "$dir/pgwire.test" ./pgwire
for n in 32 128; do
  base="$dir/mixed.Clients$n"
  VIBEDB_PGWIRE_PROFILE="$dir/mixed" VIBEDB_PGWIRE_PROFILE_WARMUP=6000000 \
    VIBEDB_PGWIRE_PROFILE_STATEMENTS=3000000 \
    "$dir/pgwire.test" -test.run "^TestMixedPGWireProfile$/^Clients${n}$" \
    -test.cpu=4 -test.memprofilerate=1 -test.timeout=15m
  start=start
  for end in middle end; do
    for metric in alloc_objects alloc_space; do
      go tool pprof -top "-$metric" -ignore='runtime/pprof' \
        -base "$base.$start" "$dir/pgwire.test" "$base.$end"
    done
    start=$end
  done
done
```

To diagnose GC cycles, add `GODEBUG=gctrace=1` to the fixed-count
benchmark and capture standard error separately. Go 1.27 prints
`GC forced` before a time-triggered collection after roughly two minutes
without GC. The `(forced)` suffix on a collection instead marks an
explicit request such as benchmark calibration. Exclude setup and
calibration when matching the trace against the timed `gc-cycles` total.
Keep GC enabled. Even a workload with no further heap growth can run
long enough for a time-triggered cycle.

Use `-traces` in place of `-top` in the profile command to see the callers
of `sync.(*Pool).pinSlow` and `sync.(*poolChain).pushHead`. Count these
objects separately from goroutines parking on a mutex or wait group.
The VibeMem page cache keeps pin slots in the cache across collections.
`TestContendedPinAfterGC` checks the first pin after two collections
with eight live leases. Run the dependency test with
`go test -count=1 -run '^TestContendedPinAfterGC$' github.com/thesyncim/vibemem/pagecache`.

To compare contended page pins and queued integer updates across GC
boundaries, run the following benchmarks separately from the TCP workload.
The post-GC cases include two collections per iteration to clear both
generations of Go pool storage. Compare allocation counts with the warm
case. The timing includes the collections.

```sh
go test -cpu=1 -count=8 -run '^$' -benchmem -benchtime=100x \
  -bench '^(BenchmarkQueuedFieldDelta|BenchmarkContendedPinAfterGC)$' \
  ./store/durable github.com/thesyncim/vibemem/pagecache
```

To separate the first use of statement and checkpoint storage from warm
reuse, run the focused benchmarks alongside the TCP workload.

```sh
go test ./sql/driver ./pkg/stmt ./pkg/storeio ./store/durable -cpu=1 -benchmem -count=5 -run '^$' \
  -bench '^(BenchmarkFirstWriteTurn|BenchmarkFilePointUpdate|BenchmarkTargetRows|BenchmarkTargetWrite|BenchmarkCompactMergeCheckpoint|BenchmarkFoldCrewImages)$'
```

`BenchmarkPackedJournalWindow` includes the journal manager, direct scratch
and an increasing burst of eight writes to a counting sink.
`BenchmarkSyncCheckpointPublications` measures a changing row and flush
per iteration after eight warm-up folds. Use `-benchtime=240x` to cross
several 58-record boundaries. The `slabs` counter is a total for that run.

A fresh connection can reuse an idle database waiter. The file update test
measures statement scratch with an open database. A fresh checkpoint crew
still needs worker and planner storage, and a wider wave can grow its
buffers. The warm cases check reuse after those costs have been paid.

## Embedded SQL allocations

### Reproduce the README numbers

On revision `259a02d2d` with Go 1.27.0 on an Apple M4 Max (macOS arm64), a
prepared lookup by integer key took 117.6 ns in memory and 1,548 ns in a file
catalog, with both reporting 0 B/op and 0 allocs/op. The single-row table was
queried with a warm file cache, and the timer covers parameter binding, reading
the integer, and closing the cursor.

A separate load inserted 16,384 rows in batches of 64, each containing a key,
a score modulo 997, and one of four team names sharing a dictionary. The median
post-GC Go heap increase was 2.52 bytes per row for consecutive integer keys
(which can be stored implicitly), 6.53 for sparse integers, and 17.53 for text.
Measure process RSS separately to account for memory outside the Go heap.

```sh
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkMemoryBatchInsert$' -benchmem -cpu=1 -benchtime=1x -count=5
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkEmbeddedRead$/.*$/^Prepared$' -benchmem -cpu=1 -benchtime=100000x -count=5
```

Report the median of the five `ns/op` or `heap-B/row` samples for each case;
see [the lookup](../../vibedb_test.go) and [the load](../../memory_layout_bench_test.go)
for exact fixture definitions.

### Prepared versus ad hoc point lookups

Compare a caller-owned cursor, a prepared plan, and a freshly allocated cursor
against the same point lookup, including the `database/sql` adapter only when
evaluating applications that go through `database/sql`.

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

### Retained memory after batch loads

```sh
GOEXPERIMENT=simd go test -run '^$' -bench '^BenchmarkMemoryBatchInsert$' -benchmem -cpu=1 -benchtime=1x -count=3 .
GOEXPERIMENT=simd go test ./sql/driver -run '^$' -bench '^BenchmarkMemory(Column|TextKey)Sweep$' -benchmem -cpu=1 -benchtime=10x -count=3
```

| Benchmark | One operation | What to inspect |
| --- | --- | --- |
| `MemoryBatchInsert` | Load 16,384 rows in batches of 64 using dense integer, sparse integer or text keys. Excludes fixture generation and truncation. | `ns/row`, retained `heap-B/row` and scannable `scan-B/row` after GC relative to an empty table. `B/op` and `allocs/op` cover the full load. Use one iteration to capture first storage allocation. |
| `MemoryColumnSweep` | Truncate, insert 8,192 rows in batches of 64, then update and read every row. | The warm cycle checks integers and four short labels using prepared statements and one cursor. |
| `MemoryTextKeySweep` | Truncate and insert 4,096 shuffled text keys with Unicode and escapes, then update and read the data back. | Check the cost of prepared access to nonsequential keys. |

Tables can still allocate while growing even when steady-state reads allocate
nothing. Typed pages keep consecutive integer keys implicit, store offsets
after gaps, and compress shared text key prefixes, while the text hash index
avoids per-key pointers. Widening an integer, adding a page or dictionary
entry, expanding an index, or writing into a shared snapshot can request new
storage. Out-of-order integer inserts, dictionary exhaustion, and general
mutations can convert a table to ordinary row storage with work proportional
to table size. Outside a transaction, `TRUNCATE` retains one private buffer
set up to 256 KiB per session and releases larger sets.

### Search, views and writes

```sh
go test ./sql/driver . -run '^$' -bench '^BenchmarkMemory(Search.*|View|Conflict|MutationCTE|MaterializedRefresh)$' -benchmem -benchtime=10000x -count=3
go test . ./sql/driver -run 'Test(Memory|SessionQueryInto|EmbeddedJSON|EmbeddedRecompile).*ZeroAlloc'
```

Comparing `MemorySearch` with `MemorySearchChangingTerm` catches stale parsed
arguments when two terms share the same length, while `MemorySearchTop10` ranks
2,048 matches among 4,096 rows; all three reuse a warm text index, so cold
construction, writes, larger corpora, and complex TINQL must be benchmarked
separately. `MemoryView` reuses a scan snapshot until a write invalidates it,
`MemoryConflict` preserves an existing row, `MemoryMutationCTE` returns an
updated value, and `MemoryMaterializedRefresh` replaces stored view rows. Run
allocation assertions without the race detector.

## Distributed scans and procedure results

### Transaction workspace and recovery

These benchmarks open an interactive transaction, stage writes, and roll back,
with the key benchmark varying distinct keys inside one group and the wide
benchmark writing one key per group; neither covers SQL, RPC, or durable
commit.

```sh
GOEXPERIMENT=simd GOMAXPROCS=2 go test ./internal/distributedtxn -run '^$' -bench '^Benchmark(InteractiveKeyTracking|WideWorkspace)$' -benchmem -benchtime=1s
GOEXPERIMENT=simd go test ./internal/distributedtxn -run '^$' -bench '^BenchmarkInteractiveKeyTrackingWarm$' -benchmem -benchtime=10x -cpu=1
```

The table below compares `bd014fca5` against bounded workspace reuse on macOS
arm64 (Apple M4 Max, Go 1.27), reporting medians across three separate process
runs per build. Small cases remained flat or slightly slower on a busy host,
and the 65,537-key case executed only five to eight iterations per run.

| Staged writes | Time before → after | B/op before → after | Allocations/op before → after |
| --- | ---: | ---: | ---: |
| 8 groups | 810 → 884 ns | 0 → 0 | 0 → 0 |
| 256 groups | 24.3 → 26.0 µs | 5 → 4 | 0 → 0 |
| 1,024 groups | 297 → 124 µs | 1,474,249 → 113 | 1,068 → 0 |
| 64 keys | 5.88 → 5.88 µs | 0 → 0 | 0 → 0 |
| 256 keys | 21.1 → 22.4 µs | 1 → 0 | 0 → 0 |
| 4,096 keys | 533 → 317 µs | 1,862,743 → 217 | 41 → 0 |
| 65,537 keys | 230 → 137 ms | 21,131,867 → 1,032,636 | 129 → 6 |

`B/op` tracks heap allocation excluding mapped files, so zero allocations
paired with positive bytes indicates an average truncated toward zero. To
measure a first transaction, run a single size in a fresh process with
`-benchtime=1x`; a single cold run allocated 761,160 bytes in 45 allocations
at 4,096 keys and 9,020,592 bytes in 80 allocations at 65,537 keys.

The second command warms buffers with three rollbacks and reports ten-iteration
averages for a single writer (concurrent transactions may require separate
buffers). Linux results ran inside Docker on the same Mac.

| Platform | Keys | Time/op | B/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: |
| macOS arm64 | 4,096 | 275 µs | 0 | 0 |
| macOS arm64 | 65,537 | 121 ms | 160 | 2 |
| Linux arm64 | 4,096 | 539 µs | 0 | 0 |
| Linux arm64 | 65,537 | 112 ms | 0 | 0 |

On Linux, filesystems supporting `O_TMPFILE` use an unnamed inode, falling back
to creating and immediately unlinking a file; on macOS, those two path
conversions still allocate. Both implementations close the descriptor on
rollback rather than keeping a scratch file open across benchmark iterations.

### Promotion and ownership recovery

Point `VIBEDB_PHYSICAL_TEST_SHARD_BINARY` at the matching shard executable and
run `BenchmarkPromotionOnlineColumnar` in `./cmd/vibedb` with
`-benchtime=1x -benchmem` in a fresh process for each sample. The figures
below are medians of three paired runs on an Apple M4 Max (Go 1.27,
`GOEXPERIMENT=simd`, `GOMAXPROCS=2`, TLS) with 10,000 rows, three local shard
processes, and no concurrent writes.

| Columnar promotion | Total | Release to activation | Supervisor B/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: |
| `9ee209f57` | 3.146 s | 29.104 ms | 17,388,576 | 16,068 |
| Incremental promotion | 3.057 s | 32.301 ms | 11,892,264 | 14,090 |

Allocated bytes fell 32% and allocation count fell 12%, though the supervisor
still issues fresh certificates and decodes metadata; child heaps and peak RSS
are excluded. Release-to-activation latency grew by 3.2 ms and excludes source
fencing and client reconnects (see [client downtime under writes](../design/promotion-costs.md#columnar-writes)).

The 64 MiB page cache allocated 427,264 bytes for open, one read, and close,
down from 1,843,904 bytes; allocations rose from two to three once the
directory began growing in 256-frame blocks, while warm pins remained at
0 B/op.

| Isolated benchmark | Time/op | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| `BenchmarkArchivedAbortAfterParentRemoval` (simulated remote reply) | 2,318 ns | 0 | 0 |
| `BenchmarkSplitAbortReceipt` (in-memory receipt) | 167 ns | 0 | 0 |
| `BenchmarkScanFenceValidation` (excludes ReadIndex) | 6.27 ns | 0 | 0 |
| `BenchmarkVoterSeedStream` (1 MiB sender to `io.Discard`) | 710 µs | 10,818 | 134 |

The voter sender dropped from 198 allocations to 134 per seed after removing
separate path checks and Go file objects. Three 100-iteration runs spanned
661 to 782 µs, bracketing the earlier 699 µs sample; network transfer and
receiver disk syncs are excluded.

For [interrupted RF3 transfers](../design/promotion-voters.md#recover-an-interrupted-transfer),
`BenchmarkVoterResumeSender` counts outbound bytes including metadata and
checksums for a 1 MiB member. Medians of three 100-iteration runs on the same
Mac use a counting writer and exclude receiver I/O and network round trips,
with the sender reading and hashing the full file in every case.

| Retained prefix | Bytes sent | Sender time | Allocations/op |
| --- | ---: | ---: | ---: |
| None | 1,063,456 | 917 µs | 135 |
| 512 KiB | 539,168 | 901 µs | 137 |
| 1 MiB | 14,880 | 979 µs | 137 |

`BenchmarkVoterResumeReceiver` times extraction, checksum verification, and
sync for a seed that already has an 8 MiB member on disk. Medians of three
ten-iteration runs on the same Mac exclude setup, staging-directory
reconciliation, and network latency.

| Retained file | Directory sync strategy | Time | B/op | Allocations/op |
| --- | --- | ---: | ---: | ---: |
| Shared, copied | Final tree walk (`6996d45b8`) | 107.24 ms | 46,213 | 438 |
| Shared, copied | During extraction | 72.68 ms | 32,804 | 291 |
| Private, moved | Final tree walk (`6996d45b8`) | 107.92 ms | 46,621 | 435 |
| Private, moved | During extraction | 71.04 ms | 26,922 | 290 |

On both Linux and macOS, the updated receiver writes new files directly from
its transfer buffer; timings include disk flushes and fluctuate with device
load (the private baseline ranged from 89.79 to 119.03 ms). The private path
reused the original file instead of rewriting the 8 MiB prefix, though small
metadata files still require writes and syncs.

`BenchmarkSnapshotPeer/Cold` fetched a 1 MiB seed in one GET instead of
three, reducing allocations from 394 to 224 and allocated bytes from 50,055 to
23,861 per seed. `BenchmarkColumnarIncrementalMirror` averaged 804 WAL bytes
per update, though ad hoc SQL plus an HTTP poll per update still allocated
207,500 B/op across 186 allocations/op (medians of three ten-update runs).

`BenchmarkVerifiedClaimPoll` measures remote voter registration against an
in-memory ledger using `-benchtime=1000x -count=3 -benchmem`. Because each
advance inserts a new ticket, the three consecutive samples reflect 1,000,
2,000, and 3,000 cumulative advances on the same ledger. These Linux arm64
Docker measurements exclude transport and Raft.

| Advance sample | Before primary-key lookup | With lookup | Allocations before | Allocations after |
| --- | ---: | ---: | ---: | ---: |
| 1 | 315 µs | 50.3 µs | 693 | 116 |
| 2 | 739 µs | 48.2 µs | 1,697 | 116 |
| 3 | 1,316 µs | 49.5 µs | 2,696 | 116 |

Both builds recorded every verified position; the baseline scanned the ticket
table for the conditional `UPDATE`, whereas the current in-memory path performs
a primary-key lookup followed by a full predicate check. Lookup alone still
allocated about 45 kB per advance, while an unchanged position took a median of
519 ns with 0 B/op and 0 allocations/op.

On an Apple M4 Max (macOS arm64, two Go processors, SIMD enabled), the same
advance benchmark produced the following three-run medians:

| In-memory ledger | Time per advance | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Primary-key lookup alone (`637ebef94`) | 83.634 µs | 44,891 | 116 |
| Reused plans, cursors and encoding buffers | 16.223 µs | 246 | 0 (rounded) |

Each poll still reads the previous ticket, conditionally updates the owner's
position, and appends a new ticket row, so row storage and index growth
account for most remaining allocations. Call `ClaimPoll.Close` after the final
poll to release prepared statements; voter startup, TLS, and replication are
excluded from these timings.

### Retiring old RF3 tickets

Run both ticket policies on the same machine to isolate cleanup overhead:

```sh
go test ./snapshot -run '^$' -bench 'Benchmark(Retire|Verified)ClaimPoll$/advance' -benchmem -benchtime=10000x -count=3
```

On the M4 Max, each policy advanced an in-memory ledger 30,000 times. Times
below are medians, and the three byte counts include first-use setup.

| Ticket policy | Time per advance | B/op by sample | Allocs/op |
| --- | ---: | ---: | ---: |
| Keep history | 7.489 µs | 249, 231, 279 | 0 (rounded) |
| Retire previous ready ticket | 7.752 µs | 14, 0, 0 | 0 (rounded) |

The remote supervisor uses the second policy, retaining only the owner
position and one current ticket during continuous single-candidate runs by
replacing a read with a conditional delete. The measured 3.5% overhead excludes
network and durable write costs, and a late competing candidate can still
leave a stale ready row (see [voter recovery](../design/promotion-voters.md)).

`BenchmarkRestartClaimPoll` closes the poll after every advance while keeping
the in-memory ledger session open, isolating registration-state rebuild and
write-plan compilation from dialing and TLS. Values below are medians of three
interleaved runs per build on an M4 Max with two Go processors and 3,000
advances per run.

| Restarted poll | Time per advance | Bytes allocated | Allocations |
| --- | ---: | ---: | ---: |
| 4134439f3 | 39.770 µs | 77,380 | 189 |
| Shared point filter buffers | 33.527 µs | 44,523 | 183 |

A query workspace now reuses one segment across single-row mutations up to
1 KiB, while larger rows and batches keep dedicated statement buffers. Byte
counts track allocation traffic rather than resident memory, so callers should
keep a poll open for the candidate's lifetime; across three separate
1,000-advance runs with an open poll, `BenchmarkRetireClaimPoll/advance`
measured a median of 6.295 µs, 0 B/op, and 0 allocations/op.

Short one-off writes can also reuse parser storage. Repeating the restart
benchmark against `91b5537b6` on the same machine yielded the following
medians across three interleaved runs per build:

| Advances per run | Before | With parser reuse | Bytes/op before → after | Allocations/op before → after |
| --- | ---: | ---: | ---: | ---: |
| 3,000 | 31.843 µs | 32.162 µs | 44,523 → 28,144 | 183 → 166 |
| 10,000 | 38.791 µs | 37.672 µs | 44,513 → 28,129 | 183 → 166 |

Allocation traffic dropped roughly 37%, whereas latency moved in both
directions. Because these runs keep the session open across poll restarts, a
fresh process begins with empty parser storage.

`BenchmarkVoterJournal` in `./cmd/vibedb` measures one 72-byte slot write and
file sync per standby advance. Three runs of 100 advances on an M4 Max (macOS
arm64, two Go processors) produced a median of 4.006 ms, 0 B/op, and
0 allocations/op; the two-slot file occupies 4,168 logical bytes per standby,
excluding file creation and shard open.

### SQL after losing the promotion supervisor

After 32 columnar updates, the Linux arm64 Docker test terminated the
supervisor and restarted both receivers from their private disks while the
separate TLS ledger remained available. Voter 2 verified the final row and
committed a new write, which voter 3 then read back.

| Shard build | Voter 2 SQL check, runs 1–3 | Additional time for voter 3, runs 1–3 |
| --- | --- | --- |
| a53669090 | 10.92 s, timeout, timeout | <0.01 s, skipped, skipped |
| Bounded startup probes | 8.12 s, 8.26 s, 7.72 s | <0.01 s, 9.78 s, <0.01 s |

Both baseline failures logged readiness timeouts, and several runs overlapped
builds on the same host. Because these are sequential test durations on a
single Docker host, measuring client downtime across physical hosts requires a
continuous client workload; restart quarantine behavior is unchanged (see
[standby restart](../design/promotion-voters.md#restart-both-standbys-without-the-supervisor)).

### Waiting for a promotion decision

`BenchmarkVoterLedgerProbe` polls a ready ticket over loopback TCP with
TLS 1.3 and server authentication, running both endpoints in one process on an
M4 Max (two Go processors) backed by a single in-memory ledger session.
Medians over three 100-probe runs include the initial connection.

| Connection policy | Dials per run | Time per probe | Bytes per probe | Allocations per probe |
| --- | ---: | ---: | ---: | ---: |
| Redial every time | 100 | 1,374.161 µs | 122,402 | 846 |
| Reuse after a clean pending response | 1 | 105.906 µs | 2,163 | 24 |

A follow-up comparison against `6edfcd5bf` isolated reusable claim lookups and
socket deadlines with one dial per 100 probes, lowering three-run medians from
2,181 B and 24 allocations per probe to 1,290 B and 9 allocations (both
averages still include the initial TLS handshake).

For steady-state measurements, the connection was opened and one pending check
completed before starting the timer, yielding the following medians across
three runs of 5,000 checks on the same loopback fixture:

| Pending position | Time per probe | Bytes per probe | Allocations per probe |
| --- | ---: | ---: | ---: |
| Seed | 39.898 µs | 0 | 0 |
| Synced checkpoint | 58.621 µs | 0 | 0 |

Each probe reads the registration and holder, excluding checkpoint changes,
release claims, redials, and disk syncs. In the mutual-TLS Docker partition
test on Linux arm64, one run completed the first survivor SQL check in 1.86 s
after reconnecting the ledger network (excluding the five seconds spent
disconnected).

`BenchmarkVoterPipeFrame` writes a 44-byte checkpoint over an OS pipe and
reads back both length and payload. On macOS arm64 (M4 Max, two Go
processors), three runs of 10,000 frames produced medians of 1.233 µs with
plain input and 1.543 µs with buffered standby polling, both at 0 B/op and
0 allocations/op, excluding journal syncs and idle-stream TLS ledger checks.

In Linux arm64 Docker, the first survivor SQL check took 1.54 s with the
launcher pipe held open and 7.67 s after restarting both receivers, compared
with 1.44 s and 17.68 s respectively in an earlier unbuffered run; single
restart samples like these exhibit wide variance.

`BenchmarkVoterCheckpoints` decodes 1,024 consecutive 44-byte frames from
memory and saves the final complete position on EOF. Three runs of 1,000
streams on the M4 Max yielded a median of 15.436 µs, 192 B, and two
allocations per stream, excluding pipe writes, network transport, Raft
replication, and ledger recovery.

`BenchmarkClaimedPosition` reads the current position and verifies the winner
against an in-memory ledger (excluding TLS, network latency, and elections),
producing a median of 7.43 µs, 656 B/op, and nine allocations across three
Linux arm64 Docker runs; reusing the claim poll reduced this to 1.00 µs and
zero allocations on the same setup.

`BenchmarkVoterDecisionDispatch` reads and validates one active job and passes
its bytes to two simulated receiver workers. Three runs of 1,000 iterations on
Linux arm64 in Docker produced a median of 53.6 µs (ranging from 43.8 to
69.6 µs), 701 B/op, and 5 allocations/op, excluding transport and remote syncs
(the [activation failure test](../design/promotion-voters.md#verify-placement)
uses real receivers).

`BenchmarkStandbyProbe` in `./internal/dbimage` measures one unsuccessful
kernel lock attempt on an open descriptor, returning a median of 452 ns,
0 B/op, and 0 allocations across three runs on the same Mac. The standby
reuses a 25 ms timer, and the benchmark excludes timer wakeup, lock
acquisition, member startup, and client reconnection.

`BenchmarkPromotionClaimPoll` in `./snapshot` fell from 1,948 ns and 224 B/op
to 543 ns and 0 B/op with a reused local poll, while
`BenchmarkAbortReleaseWitness` in `./gateway` measured 730 ns and 0 B/op for a
catalog lookup and verification of a simulated ReadIndex response; neither
includes a network round trip.

Individual recovery steps can be benchmarked together with:

```sh
GOEXPERIMENT=simd go test ./gateway ./sql/driver ./internal/clusterbackup ./internal/clusterversion ./cmd/vibedb -run '^$' -bench '^Benchmark(DurableRequestRecoveryLivePage|TxSpillInsertUndo|PublishedDigest|UpgradeChecks|BackupCreateReply)$' -benchmem
```

Two passes over 64 live planning leases on a synthetic ledger page (excluding
RPCs and transaction settlement) dropped from 15 allocations to zero, and file
spill insertion and undo dropped from three allocations to zero. Certificate
lookup, backup reply validation, and upgrade window checks each reported
0 B/op, while upgrade finalization still allocated 1,412 bytes across 12
allocations.

### Cursor and join measurements

```sh
GOEXPERIMENT=simd go test ./gateway -run '^$' -bench '^Benchmark(DistributedStream(Select|Aggregate|Join|Outer|Multi|Mixed|Window.*|Order)|ParticipantPageHistory.*|DistributedProcedureExportedFetch|DistributedNativeProcedureResults|JoinReplay)$' -benchmem -benchtime=1000x -count=3
GOEXPERIMENT=simd go test . ./sql/driver -run '^$' -bench '^Benchmark(RemoteProcedureResultSets|ProcedureMultipleResults|ProcedureSpillSeek|ProcedurePaged.*)$' -benchmem -benchtime=1000x -count=3
```

These commands compare paged and materialized execution of the same prepared
query, closing early for first-row runs and draining completely for full-scan
runs. Because the scan fixture uses staged writes and in-process participants,
it excludes network latency, durable commits, and RF3 replication. Run
`TestDistributedStreamWorkspaceReuse` and `TestDistributedStreamJoinWarm`
without the race detector when inspecting buffer reuse.

| Fixture | Timing boundary |
| --- | --- |
| Participant history | Seek 32 keys near the end of 1,024 or 65,536 keys. Excludes RPC. |
| Prepared exported fetch | Read one row from an open cursor. |
| Three result cursors | Begin, call, consume the output row and three result sets, roll back. Loopback TCP needs three round trips because the cursors fit in the `CALL` reply. |
| Distributed native results | Open and drain two cursors, then `CLOSE ALL` in an existing transaction. |
| `JoinReplay` | Read four saved pages of 32 rows from memory or disk. |
| `ProcedureSpillSeek` | Seek one absolute row in a 100,000-row file. As with replay, excludes file creation and initial writes. |
| `ProcedurePagedOpen` | Open and close 1,024 rows inside a transaction. |

Recorded results appear in [cursor-results.md](cursor-results.md#cursor-and-join-measurements).

### Cold cursors and spill costs

```sh
GOEXPERIMENT=simd go test . ./sql/driver ./query -run '^$' -bench '^Benchmark(RemoteProcedureResultSetsCold|ProcedureMultipleResultsCold|ProcedurePortalOpen|PortalSpoolFreshFiles)$' -benchmem -benchtime=100x -count=3
```

`ProcedurePortalOpen` snapshots generated integers including spill writes and
cleanup, and iterations may reuse blocks along with up to 16 empty anonymous
files; `PortalSpoolFreshFiles` opens and closes a fresh pair without writing,
and `TestProcedurePortalSpill` exercises a projection exceeding 64 MiB.

For first-use measurements, run each command below in its own fresh process;
the TCP timer begins after connection setup, DDL, and preparation finish.

```sh
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkRemoteProcedureResultSetsCold$' -benchmem -benchtime=1x -count=1
GOEXPERIMENT=simd go test ./sql/driver -run '^$' -bench '^BenchmarkProcedurePortalOpen$/spill$' -benchmem -benchtime=1x -count=1
```

See [first-use results and the timing correction](cursor-results.md#cold-cursors-and-spill-costs).

### Multiway joins and grouped results

```sh
GOEXPERIMENT=simd go test ./query -run '^$' -bench '^BenchmarkAggregatePagesStream$' -benchmem -benchtime=100x -count=3
GOEXPERIMENT=simd go test ./gateway -run '^$' -bench '^BenchmarkDistributedStreamGroup$' -benchmem -benchtime=100x -count=3
```

Run the local reducer first to isolate grouping overhead before adding gateway
participants. `TestDistributedStreamGroupReuse` verifies warmed allocations on
Linux and macOS, and [recorded cardinality and spill measurements](cursor-results.md#multiway-joins-and-grouped-results)
are collected separately.

### Overlapping readers and multi-pass spills

```sh
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./query -run '^$' -bench '^Benchmark(GroupOverlapWarm|AggregatePagesStreamWarm|PortalSpoolWideWarm)$' -benchtime=100x -count=3 -benchmem
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./sql/driver -run '^$' -bench '^Benchmark(ProcedureWideSpillWarm|ProcedureReportsOverlapping|ProcedureDetachedWideHeaders)$' -benchtime=100x -count=3 -benchmem
GOEXPERIMENT=simd GOMAXPROCS=5 go test . ./sql/driver -run '^$' -bench '^Benchmark(RemoteReportsConcurrent|ProcedureScratchConcurrent)$' -benchtime=1000x -count=3 -benchmem
```

The overlap fixture keeps every reader open until each has emitted a page,
checking keys and sums across 257 groups per reader under a 16 KiB budget that
forces spills; the 4,096-group test verifies that more than 64 runs were
written so merges can span multiple levels. See [peak RSS comparisons](cursor-results.md#overlapping-readers-and-multi-pass-spills).

### Cursor reuse under contention

```sh
GOEXPERIMENT=simd GOMAXPROCS=5 go test . -run '^$' -bench '^BenchmarkRemoteReportsConcurrent$' -benchmem -benchtime=1000x -count=3
GOEXPERIMENT=simd GOMAXPROCS=3 go test . -run '^$' -bench '^BenchmarkRemoteScratch' -benchmem -benchtime=10000x -count=2
GOEXPERIMENT=simd GOMAXPROCS=3 go test ./query ./sql/driver -run '^$' -bench '^Benchmark(PortalSpoolOversizedWarm|ProcedureDetached.*Headers|ProcedureOversizedExport|ProcedureScratchOverlap.*|ProcedureWideSpillWarm|ProcedureReportsOverlap32)$' -benchmem -benchtime=100x
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./query -run '^$' -bench '^BenchmarkGroupOverlapWarm$' -benchmem -benchtime=8x
```

Scratch leases capture client memory alone, whereas loopback transactions
include both connection endpoints plus runtime scheduler activity. Inspect
`net-threads/batch` alongside allocation totals whenever TCP runs report
occasional bytes (see [measured contention costs](cursor-results.md#cursor-reuse-under-contention)).

### Checking for occasional allocations

```sh
GOEXPERIMENT=simd GOMAXPROCS=5 go test ./query . ./gateway ./sql/driver -run '^$' -bench '^Benchmark(AggregatePagesStream|DistributedStreamGroup|ProcedurePagedMultiJoin|RemoteProcedureResultSets)Warm$' -benchmem -benchtime=500x -count=3
```

Inspect `allocs/batch` and `bytes/batch` after the five warmup iterations,
since a single allocation across 500 operations truncates to zero in
`allocs/op`; note that process-wide counters also capture other goroutines
(see [an example](cursor-results.md#checking-for-occasional-allocations)).

CI also runs a block of 32 prepared updates against a reopened file with a
secondary index, warming five blocks before counting every byte allocated
during the next block. At least two of three independent samples must report
zero bytes and zero allocations. This check covers journaled point updates and
excludes splits, checkpointing, and replicated writes.

```sh
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkDurablePointCommitBlock$' -benchtime=1x -count=3 -cpu=1 -benchmem
```

## Clustered keys and overflow projections

Run the [storage benchmarks](../../store/durable/store_file_columnar_layout_bench_test.go)
on an idle host. For comparisons, use the same benchmark source in both
trees and alternate the two binaries across samples.

```sh
go test ./store/durable -run '^$' -bench '^(BenchmarkClusteredLayout|BenchmarkOverflowProjection|BenchmarkOverflowChainRebuild|BenchmarkColumnarOverflowSelectivePoint|BenchmarkWideLeafPointLookupHit|BenchmarkWideLeafPrefixRange10Rows)$' -cpu=1 -count=8 -benchmem -benchtime=150ms
```

`ClusteredLayout` prepares 4,096 event rows. `Prepare` uses input ordered
by ID. `ClusterByService` sorts the same rows by service and ID. Both time
preparation with an existing worker and output arena. `PrepareFirstUse`
includes creating their storage. The point and ten-row range cases read the published
block. The [leaf layout](../formats/storage-leaves.md#14-typed-columnar-primary-leaves-vclf)
determines the following size metrics.

| Metric | Measurement |
| --- | --- |
| `key-B`, `stripe-B` | Physical keys and encoded columns in the ordered block |
| `payload-B` | Keys, stripe and skip metadata combined |
| `leaf-B` | Published primary leaf extent bytes after page rounding |
| `file-B` | Logical length of the fresh synchronous table file, including catalog and roots |

`OverflowProjection` reads one, four or all 64 columns over 4,096 rows.
Its `file-B` reports the store's logical file end. The `Cold` cases discard
the checked directory on every iteration and reread the entire prefix.
The page cache, overflow page map, scratch and destination remain warm.
The `All` case decodes every column from the encoded spans on every scan.
`OverflowChainRebuild` evicts both the overflow page map and the checked
directory before every scan. The timer includes releasing the old entry,
walking the chain and validating the new prefix. These tests use admitted
pages and an already sized destination. File lengths exclude filesystem
allocation overhead.

[Directory admission tests](../../store/durable/store_file_columnar_directory_test.go)
count all allocations across twelve complete misses per projection.
They also race eviction against active scans. A separate raw scan test
checks that the scratch releases its page view on return, error and panic.

### Garbage collection and overflow leases

Run the [read benchmarks](../../store/durable/store_file_columnar_cycles_test.go)
in an isolated process with the Go collector enabled. Give both builds the
same fixed iteration count when comparing process totals.

```sh
go test ./store/durable -run '^$' -bench '^BenchmarkOverflowReadCycles$' -cpu=1 -count=1 -benchtime=10000x -benchmem
go test ./store/durable -run '^$' -bench '^BenchmarkOverflowMultiChunk$' -cpu=1 -count=8 -benchtime=150ms -benchmem
```

`KeyMiss` removes the key directory before every lookup and checks that
the new immutable key block was admitted. A 2 MiB FIFO forces eviction.
`Mixed` also projects the last column of all 4,096 rows, reading all 64
columns every 128th iteration. The timer starts after setup, first use
and sixteen warm-up iterations. `OverflowMultiChunk` reads every column
of 8,192 or 16,384 rows in batches of 4,096.

| Metric | Scope |
| --- | --- |
| `gc-cycles`, `heap-allocs`, `heap-B` | Process-wide changes in Go runtime counters across the measured loop |
| `lease-acquires`, `lease-frees` | Total operations on the fixture's overflow allocator during the loop |
| `leased-B`, `mapped-B` | Live payload and mapped extent bytes for that allocator before closing the table |

The [lifetime tests](../../store/durable/store_file_columnar_memory_test.go)
also check the allocator after close. A zero cycle count applies to the
measured interval. Startup, larger inputs, additional concurrent readers,
owned results and unrelated goroutines can all change that count.

## Native SQL storage and point operations

```sh
GOEXPERIMENT=simd go test -run '^$' -bench '^BenchmarkNativeSQLRows$' -cpu=1 -count=1 -benchmem -benchtime=250ms .
```

Run each case at 16,384 and 65,536 rows with varying scores and four repeating
team names. The benchmark reports storage footprint prior to building lookup
keys, reopens file databases before timing, and cycles prepared operations
across keys while committing every update.

| Case | Key and index | What changes on update |
| --- | --- | --- |
| `primary` | Integer primary key | Score |
| `team` | Integer key plus a team index | Score |
| `mutate` | Integer key plus a team index | Indexed team on every visit |
| `text` | Text key such as `item-123` | Score |

Subtracting the total file size of `primary` from `team` estimates index
overhead, including primary-leaf layout changes and space reserved for reuse.

To compare prepared integer primary-key lookups against the native SQLite C
API, run the commands below on the same idle POSIX host (requires SQLite
headers and a C compiler):

```sh
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkNativeSQLRows$/(memory|file)/(primary|team)/^65536$/^read$' -benchmem -cpu=1 -count=3 -benchtime=300ms
tmp=$(mktemp -d)
cc -O3 scripts/bench/sqlite-point.c -lsqlite3 -o "$tmp/point"
"$tmp/point"
```

Both programs load 64 rows per insert, reopen file databases, and verify the
score on every read. SQLite runs in WAL mode with full synchronization and
warms up with one full traversal, while Go calibrates its timed loop after a
single lookup. The `team` case measures the impact of maintaining an extra
index on the same ID lookup rather than timing lookups by team. SQLite reports
the change in page-cache usage during loading; compare file sizes directly,
and interpret memory counters separately because they cover different regions
of each process.

### High-cardinality secondary index and process memory

For durable comparisons, give each sample a fresh directory. Use
`/usr/bin/time -l` on macOS to capture peak resident bytes per process, or GNU
time with `-v` on Linux (converting maximum RSS from KiB).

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

Both programs populate the same 16,384 distinct four-digit hex team keys;
report each key order separately. Order `0` is monotonically increasing, `1`
applies a fixed modular permutation with repeating gaps, and `random` uses
Fisher–Yates with xorshift32 seeded at 42. SQLite runs in WAL mode with
`synchronous=FULL` and requests fullfsync on macOS.

| Stage | What the process does |
| --- | --- |
| `idle` | Exit before opening the database. Keep absolute RSS for each stage alongside this baseline. |
| `base` and `indexed` | Insert 64 rows per autocommit. The timer excludes schema creation, preparation and close. |
| `grouped` | Insert four batches of 16 rows per transaction with the index. Both load styles commit 256 times. |
| `read` | Reopen the indexed database, warm each query with a full traversal and verify each score during a second, timed traversal. |
| `queries` | Check counts and score sums for a 128-row primary range, an inner self-join on that key over the same range and a full-table sum. Run each prepared statement twice before timing 32 iterations. |

Go allocation totals cover only the timed traversals or the 32 timed query
iterations, whereas peak RSS includes the runtime, buffers, and key
generation. Because the self-join matches exactly one primary key per row,
multi-match joins require a separate fixture.

After closing the processes, sum the logical lengths of the database and
VibeDB table files including recovery journals, recording any remaining SQLite
WAL and shared-memory files separately. Subtracting the unindexed total from
the indexed total for each order yields index overhead, including reusable
space and layout changes; report medians over at least three fresh runs. On
sparse files, also sum allocated filesystem blocks after closing the read
processes (on macOS, multiply `stat -f %b` by 512 bytes), since a more
compact posting list can leave logical file length unchanged when the
allocator keeps reusable extents.

To separate device latency from sync count, run
`go test -count=1 -v -run '^TestPrimaryBatchTopologyIndexedSplitSyncs$' ./store/durable`,
which records data barriers, durable root writes, journal record syncs, and
journal header syncs across 16 indexed batches of 64 rows (each batch must
keep its own journal record sync).

For a dedicated allocation profile, set `DENSE_ALLOCS=1` on the Go load
command to sample process-wide allocator counters around each prepared `Exec`
(excluding argument setup and explicit `Begin`/`Commit` calls, while
including first calls, splits, and state-slab refills). Keep timing runs
separate because reading runtime allocator counters pauses execution.

On macOS, setting `DENSE_EXTRA_FULLSYNC=1` on the SQLite load command adds an
explicit `F_FULLFSYNC` on the WAL after every transaction on top of SQLite's
own syncs. This may duplicate work, so report it separately from stock SQLite;
neither timing by itself establishes power-loss equivalence.

### Interpreting Go memory counters

Collect Go memory counters in isolation and report peak RSS alongside them,
since memory outside the Go heap contributes to total process footprint.

| Counter | Meaning |
| --- | --- |
| `heap-B/row`, `scan-B/row` | Changes in live and scannable Go heap after GC relative to the empty schema. Excludes fixed session cost. |
| `stack-B`, `stack-delta-B` | Reserved stack space for the process and its change since the table was empty. |
| `stack-scan-B` | Runtime estimate of stack bytes scanned at the last GC across the process. |
| `file-B/row` | File lengths after clean close, including indexes, catalog and journal. Repeat with realistic values before sizing storage because repeated values compress well. |

Use a fixed update count so occasional checkpoints are captured; for example,
this command modifies an indexed value on every commit:

```sh
GOEXPERIMENT=simd go test . -run '^$' -bench '^BenchmarkNativeSQLRows$/^file$/^mutate$/^16384$/^update$' -cpu=1 -count=1 -benchmem -benchtime=8192x
```

`total-mallocs` and `total-alloc-B` sum heap allocations and allocated bytes
across the update loop after one warmup write, while `mallocs/update` reports
the fractional average that `allocs/op` truncates (all counters are
process-wide). Run `go test . -run '^TestDurablePointCommit'` to verify a
warmed block of 32 synchronous replacements and journal replay after process
exit. Setup, scratch growth, checkpoints, and queries needing a full snapshot
can allocate, and the write buffer reserves address space on demand and
releases it on table close.

File length and allocated space can diverge: on macOS, sum `st_blocks * 512`
after close because APFS can reserve blocks past the end of a growing file.
On clean close, VibeDB releases large excess reservations on eligible elastic
tables once while the writer still holds the file lock; measure that cost
separately on APFS with
`go test ./store/durable -run '^$' -bench '^BenchmarkFileCloseReservation$' -benchmem -benchtime=128x`.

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
- Exercise faults across real processes with RF3 chaos.
- Run the [LexSimplex workload](../../bench/lexsimplex/README.md) for temporal ranges, text indexes and joins over generated legal text, or against a PostgreSQL 16 database holding the same data.

## CI fixtures

The optional primary-format job in fused-node RF3
uses a [checksum alignment control](format-research-2026-09-05/rank-affine/checksum-alignment-control/README.md)
to test whether loop placement affects measurements.

## SQL graph distance and typed inserts

### Compare the same path across interfaces

```sh
go test ./gateway -run '^$' -bench '^Benchmark(UnifiedSQLSession|NamedSQLGraph)$' -benchmem -benchtime=10000x
go test . -run '^$' -bench '^Benchmark(RailGraph|MemoryForeignKey|MemoryUpdatePoint)$' -benchmem -benchtime=10000x -count=3
go test . -run '^$' -bench '^BenchmarkEmbeddedGraph$' -benchmem -benchtime=10000x
```

`RailGraph` traverses two live edges, while `UnifiedSQLSession` and
`NamedSQLGraph` compare two-hop queries in memory, on disk, at a gateway, and
through a gateway to three exported shards (the network variant adds one
native hop, with all transports using in-process pipes and export completed
before timing). `EmbeddedGraph` compares native and SQL readers on a four-hop
path over two pipes for remote access. `MemoryForeignKey` separates inserts
that grow storage from moving a child between two parents, and
`MemoryUpdatePoint` alternates equal-width values on a plain table.

### Compare the airport trip

The [airport example](../../examples/graph/airport.sql) models a direct ferry
and a three-leg metro route. These benchmarks prepare a single query for the
path and its cost, bind both filter values, and verify the returned IDs and
total on every iteration.

```sh
GOEXPERIMENT=simd go test -p 1 . ./gateway -run '^$' -bench '^Benchmark(AirportRoute|GraphEdgePredicates|LiveRF3Route.*)$' -benchmem -benchtime=5000x
```

`AirportRoute` spans memory, file, and native TCP sessions, whereas
`LiveRF3Route` places metro legs on two separate owners with all three
replicated groups on one host (so its allocation counts include quorum work,
unlike the isolated shard benchmark); both exclude database creation and
preparation.

The repeated case requests the same route on every call, while `Changing`
alternates ferry and metro and can reuse either answer after fresh group
barriers once both paths are known. `Search` alternates the same arguments
but discards older answers beforehand, forcing an edge walk while keeping the
previous endpoint proof and rechecking every group. The authority variants
enable quorum grants using a single-process test clock, while the remaining
variants force ReadIndex; both include background Raft activity, and zero
allocations with positive bytes indicates truncation toward zero. See
[three-VM partition tests](../operations/node-failure.md) for Linux failover
coverage. `GraphEdgePredicates` uses a separate rail fixture with a range
predicate and returns service IDs and cost.

Separate 5,000-iteration runs on an Apple M4 Max (Go 1.27.0,
`GOEXPERIMENT=simd`) produced the warm query latencies below. Because RF3
timing fluctuates heavily with host load, these numbers do not predict
cross-host latency.

| Query | Time per query | Bytes per query | Allocations per query |
| --- | ---: | ---: | ---: |
| Memory | 3.80 µs | 0 | 0 |
| File | 7.90 µs | 0 | 0 |
| Native TCP to memory | 27.86 µs | 0 | 0 |
| Native TCP to file | 37.82 µs | 0 | 0 |
| Rail predicate and edge IDs, memory | 13.12 µs | 0 | 0 |
| Rail predicate and edge IDs, file | 68.19 µs | 0 | 0 |

For RF3 comparisons, run the command below without competing tests; each case
verifies 10,000 results under the same Go version, machine, and scheduler
settings.

```sh
GOEXPERIMENT=simd go test ./gateway -run '^$' -bench '^BenchmarkLiveRF3Route.*$' -benchmem -benchtime=10000x
```

The table below compares `4ba93ffe2` and `8c787e36c` on the same M4 Max across
10,000 verified results per case. The updated search coalesces the first page
with each edge leader's strong read and queries subsequent owners in parallel,
completing the direct ferry in one round and the three-leg metro in three,
versus three and seven rounds respectively when waiting on both owners
sequentially after the initial barriers.

| Local RF3 query | Before | After | Before B/op | After B/op |
| --- | ---: | ---: | ---: | ---: |
| Repeated, ReadIndex | 177 µs | 234 µs | 14 | 14 |
| Changing, ReadIndex | 203 µs | 205 µs | 8 | 8 |
| Search, ReadIndex | 444 µs | 279 µs | 20 | 18 |
| Repeated, authority | 55.6 µs | 54.4 µs | 3 | 3 |
| Changing, authority | 56.2 µs | 56.1 µs | 4 | 7 |
| Search, authority | 216 µs | 151 µs | 12 | 12 |

Repeated ReadIndex ran slower in this initial sample, so three alternating
follow-up runs per revision were collected, producing medians of 186 µs before
and 183 µs after with overlapping ranges (174–194 and 169–226 µs); neither
matched the historical 136 µs median. All six cases rounded to 0 allocs/op,
though warm allocation profiles still showed heap activity in Raft, RPC
channel waits, TLS, and timers, and one-off queries can also allocate
per-owner page buffers.

Renewal overhead can be isolated with
`go test ./internal/raftauthority -run '^$' -bench '^BenchmarkAuthorityRenewal$' -benchmem`.
A warm holder and two voters using a manual clock completed in 1.17 µs with
zero bytes and zero allocations, excluding scheduling, TLS, and network
delivery (end-to-end counters include those costs).

#### Across three Linux guests

Run the clock fault matrix
and inspect the six `guest-graph` logs. Each job verifies 1,000 routes and
costs—either repeating metro or alternating ferry and metro—with each guest
hosting one voter per group and confirming that it leads one group before
timing starts. All three guests have separate kernels and disks on a single
physical runner, and Go allocation counters reflect only the gateway process
and its local voters (excluding the other two heaps).

| Workload | ReadIndex | Authority |
| --- | ---: | ---: |
| [Previous changing](https://github.com/thesyncim/vibedb/actions/runs/50344578730) | 8.08 ms, 45 B | 3.87 ms, 33 B |
| [Previous search](https://github.com/thesyncim/vibedb/actions/runs/50344578730) | 15.31 ms, 39 B | 13.00 ms, 39 B |
| [Repeated](https://github.com/thesyncim/vibedb/actions/runs/50347439609) | 11.89 ms, 50 B | 2.97 ms, 42 B |
| [Changing](https://github.com/thesyncim/vibedb/actions/runs/50347439609) | 6.18 ms, 47 B | 1.93 ms, 46 B |
| [Search](https://github.com/thesyncim/vibedb/actions/runs/50347439609) | 14.24 ms, 56 B | 7.25 ms, 53 B |

The updated searches ran faster but allocated more bytes per query, with all
six current counters averaging fewer than one allocation per query. Because
these jobs executed on different runners, compare allocation counts separately
from wall time; the authority job additionally verifies that reads actually
used grants, while [partition jobs](../operations/node-failure.md) test
leader isolation and failover separately.

#### Decode a response

Isolate ReadIndex acknowledgement decoding with
`go test ./internal/rafttransport -run '^$' -bench '^BenchmarkReadIndexResponse$' -benchmem`.
On the same machine, decoding a detached reply allocated 352 bytes in one
allocation, whereas recycling it after Raft consumed the response allocated
zero bytes and zero allocations (excluding the outbound message and Raft
processing itself).

#### Compare SIMD and scalar kernels

To compare CPU paths, run the command below with `simd` and `nosimd`. The
target sits at the end of 1,024 neighbors to measure a unit-cost route over
one packed page without transport or index reads, while the weighted benchmark
captures best-case pruning when all 1,024 weights exceed an established bound.

```sh
GOEXPERIMENT=simd go test github.com/thesyncim/vibegraph/graphwalk -bench '^Benchmark(RoutePage|WeightPruning)$' -benchmem -count=4
```

### Separate consensus, encoding and traversal

```sh
go test ./gateway -run '^$' -bench '^BenchmarkLiveRF3Graph$' -benchmem -benchtime=250x
go test ./sql/driver ./shardservice -run '^$' -bench '^Benchmark(DescribeSessionGraph|ReplicatedGraphProbe|GraphProbeWire)$' -benchmem
GOEXPERIMENT=simd go test github.com/thesyncim/vibegraph/graphwalk ./graph -run 'TestPacked|TestExpansionTails' -bench '^Benchmark(GraphPacked|ShardExpand)$' -benchmem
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

`RemoteTCP` measures client and server work over loopback after setup, TLS,
and preparation, while `PreparedInsert` contrasts a changing boxed integer
with a stable pointer in the `-bound` cases. Because every new row incurs
storage growth, index and journal buffering, and commit work, inspect bytes
and allocation profiles whenever `allocs/op` truncates to zero.

### Run a graph larger than each shard’s RAM

On a Linux Docker engine (amd64 or arm64), the script below launches four
shard containers and a client on a single host, each capped at 128 MiB of RAM
with swap disabled:

```sh
VIBEDB_CLUSTER_NODES=20480 GRAPH_MEMORY=128m bash scripts/bench/run-graph-cluster.sh
```

The directed graph contains 20,480 nodes and 20,971,520 edges occupying roughly
640 MiB of shard files, so each shard file exceeds its process memory limit.
Verify that the SQL query returns 40 hops and that all four shards served
requests. The client uses a file-backed queue and bitmap with scan pages
enabled; timing begins after preparation, initial stream access, and page
buffer reservation, while peak memory includes setup.

## Read authority overhead

Run `go test ./internal/raftauthority ./internal/raftservice -run '^$' -bench 'BenchmarkAuthorityRenewal|BenchmarkLinearizablePointReadCutAuthorityFastInto4KiB' -benchmem -count=3`.
On an M4 Max with two Go processors, median local renewal took 1.27 µs and a
4 KiB read under an active authority token took 188 ns, both reporting 0 B/op
and 0 allocs/op. Renewal grants two votes in process and the read copies from
a fixed buffer while checking the fence without retaining per-read history, so
neither includes network or storage latency.

A leader can initiate renewal after three quarters of its usable window. Under
continuous load with [policy 2](../design/reads-and-time.md#read-authority),
that threshold drops from roughly 3.07 s to 306 ms, so account for the added
renewal traffic when trading healthy-path read overhead against failover
speed.

## Election during discovery

`BenchmarkDiscoveryDuringElection` in `./gateway` keeps one probe open until
cancellation while two followers initially point to that voter; the subsequent
probe observes voter 2 as leader in a higher term. The original regression
test exhausted its one-second deadline before refreshing followers, whereas
both builds below refresh them. Figures are medians of three ten-iteration
runs on an M4 Max with two Go processors and concurrent builds.

| Discovery during election | Time | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Per-probe deadlines (`b3f4b248c`) | 127.86 ms | 13,392 | 74 |
| Shared deadline and reused scratch | 131.54 ms | 3,460 | 16 |

The fixture includes a 25 ms hedge, a 100 ms refresh timer, and a simulated
transport that allocates responses, so pool misses, worker launches, and
deadline setup still allocate. The observed improvement is in allocation
volume, while timings reflect scheduler delays (see
[Docker checks](../design/promotion-voters.md#timing-survivor-checks) for real
elections and SQL).

## Abort recovery after a split

These local microbenchmarks ran on an M4 Max with two Go processors and report
medians across three runs of 100,000 operations each:

| Benchmark | Time per operation | Bytes allocated | Allocations |
| --- | ---: | ---: | ---: |
| `BenchmarkPagedAbortReleaseWitness` | 167.3 ns | 0 | 0 |
| `BenchmarkArchivedAbortAfterParentRemoval` | 1.582 µs | 0 | 0 |
| `BenchmarkSplitAbortReceipt` | 157.1 ns | 0 | 0 |

The first benchmark validates a synthetic summary covering one million
released pages, the second queries a test catalog with a simulated archive
lookup, and the third checks an in-memory receipt; none includes staging,
network round trips, Raft consensus, or disk access.

`BenchmarkResumePagedAbortRelease` begins with 32 of 64 pages already released
and times the gateway loop against a simulated participant that updates
counters on each proposal, reaching a three-run median (100,000 recoveries per
run) of 746.5 ns at 0 B/op and 0 allocations/op, excluding command encoding,
network traffic, and durable apply. The live RF3 test exercises an interrupted
700-row abort and verifies that a fresh gateway rejects the opposite decision
after either commit or abort.

### Live RF3 staging and abort

`BenchmarkLiveRF3PagedStageAbort` stages 700 puts on one shard across three
pages and aborts them using the same keys and a fresh transaction ID per
cycle, excluding cluster setup and one warmup cycle. The client and all three
replicas run on one Mac with TLS, Raft, and durable apply, so allocation
counts span every goroutine in the process.

| Version | Median ms/cycle | Range (ms) | B/cycle | Allocations/cycle |
| --- | ---: | ---: | ---: | ---: |
| 7ae90b0f8 | 49.60 | 30.88–57.99 | 5,731,178 | 27,314 |
| Packed intents and reused key parsing | 35.16 | 31.55–40.70 | 4,173,202 | 9,615 |

These medians come from three interleaved runs per build on an M4 Max with
SIMD enabled. Allocation traffic dropped 27% and allocation count dropped 65%,
while timing ranges overlapped; the results neither predict cross-host latency
nor measure peak RSS.

```sh
GOEXPERIMENT=simd go test ./gateway -run '^$' -cpu=2 -bench '^BenchmarkLiveRF3PagedStageAbort$' -benchtime=100x -count=3 -benchmem
```

A follow-up comparison rebuilt `c6478d167` as its baseline to test keeping a
single gateway copy of staged writes with a row-offset page index. Compare
only within this table because baseline timing shifted between sessions.

| Version | Median ms/cycle | Range (ms) | B/cycle | Allocations/cycle |
| --- | ---: | ---: | ---: | ---: |
| c6478d167 | 39.38 | 31.20–86.35 | 4,181,690 | 9,641 |
| Shared staged bytes and row offsets | 46.67 | 38.88–58.54 | 3,540,080 | 1,889 |

In this sample, allocations fell 80% and allocated bytes fell 15%, while
median cycle time rose 19% amid wide run-to-run variance.

### Finding receipts after successive splits

The gateway can look up archived receipts on intermediate voters. The medians
below cover three runs of 100,000 iterations on an Apple M4 Max with two Go
processors, all reporting 0 B/op and 0 allocations/op.

| Gateway operation | Before | After |
| --- | ---: | ---: |
| Verify eight split links | 4.42 µs | 3.08 µs |
| Verify eight links and locate a voter in the fifth generation | unavailable | 2.82 µs |
| Recover an abort with a simulated child lookup | 1.09 µs | 1.23 µs |

Each operation ran independently without network latency or disk reads, and
the abort path now rechecks the catalog during lookup.

```sh
GOEXPERIMENT=simd go test ./gateway -cpu=2 -run '^$' -bench 'Benchmark(SplitReceiptPath|IntermediateReceiptHolder|ArchivedAbortAfterParentRemoval)$' -benchtime=100000x -benchmem -count=3
```

### Large split receipt transfers

Two benchmarks stream the same 131.25 MiB payload past the previous 128 MiB
limit, reporting medians of three runs on an M4 Max with two Go processors in
decimal MB/s (with allocation traffic covering both endpoints).

| Path | Time | MB/s | B/op | Allocations/op |
| --- | ---: | ---: | ---: | ---: |
| Reused loopback TCP, no disk | 71.9 ms | 1,914 | 0 | 0 |
| New mutual TLS connection and durable archive replacement | 234.7 ms | 586 | 403,960 | 1,192 |

The TCP path validates framing and chunk digests before discarding output,
whereas the archive path generates 2,457,600 ordered synthetic records from a
reusable batch, validates their structure, syncs the file and directory, and
verifies the published length and final batch outside the timer; neither
measures source database export, cross-host transfers, or peak RSS. On the
existing 56 KiB cold archive benchmark, three 20-iteration runs moved from
11.53 to 10.75 ms and from 1,166 to 1,164 allocations, which is too small a
sample to claim a speedup.

```sh
GOEXPERIMENT=simd go test ./internal/splitartifact -cpu=2 -run '^$' -bench '^BenchmarkLargeReceiptStream$' -benchmem -benchtime=5x -count=3
GOEXPERIMENT=simd go test ./cmd/vibedb-shard -cpu=2 -run '^$' -bench '^BenchmarkRF3LargeReceiptArchive$' -benchmem -benchtime=3x -count=3
```

### Inherited receipt archives

The [two-hop recovery test](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_receipt_history_test.go)
transfers data over loopback sockets across three separate inventory
directories, closing each inventory before reopening the next and verifying
the same receipt without a running source. Because the transport uses test
peer identities, it does not cover live cluster cutovers.

Medians of three 10,000-operation runs on an Apple M4 Max with two Go
processors compare commit `77e5b86b6` against reusable archive handles:

| Local operation | Before | After | B/op before → after | Allocations before → after |
| --- | ---: | ---: | ---: | ---: |
| Verify a receipt in a one-record inherited file | 511 ns | 591 ns | 0 → 0 | 0 → 0 |
| Export a 56 KiB ancestor file | 15.67 µs | 1.64 µs | 894 → 0 | 11 → 0 |

Warm export reused an open descriptor with a pooled 64 KiB buffer (discarding
output) and ran roughly 9.5× faster, while single-record lookup was 16% slower
in this sample. Both benchmarks operate on warm OS file caches and exclude
cold opens, cache eviction, network transfer, the source seal check, and
destination sync.

```sh
GOEXPERIMENT=simd go test ./cmd/vibedb-shard -cpu=2 -run '^$' -bench '^BenchmarkRF3(InheritedReceiptLookup|AncestorExport)$' -benchtime=10000x -benchmem -count=3
```

### Searching receipt archives

The [lookup benchmarks](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_receipt_lookup_test.go)
compare `70de7091e` against bounded per-file search caches using medians of
three interleaved runs on an M4 Max (two Go processors, 30,000 warm local
lookups or 5,000 loopback requests per run).

| Lookup | Before | With search cache |
| --- | ---: | ---: |
| Repeated inherited receipt | 1,018 ns | 245 ns |
| Changing lanes, 31 records | 3,261 ns | 286 ns |
| Changing lanes, 65,536 records | 12.37 µs | 5.10 µs |
| Repeated receipt over reused mutual TLS | 31.93 µs | 31.01 µs |

Local runs measured 0 B/op and 0 allocations/op, while both loopback builds
reported 1 B/op and 0 whole allocations/op. Both builds replay the same
pseudorandom sequence of successful reads for changing lanes, excluding
archive creation, initial open, and cache initialization; the loopback delta
does not establish a cross-host speedup.

```sh
GOEXPERIMENT=simd go test ./cmd/vibedb-shard -cpu=2 -run '^$' -bench '^BenchmarkRF3(ChangingReceiptLookup|InheritedReceiptLookup)$' -benchtime=30000x -benchmem -count=3
GOEXPERIMENT=simd go test ./cmd/vibedb-shard -cpu=2 -run '^$' -bench '^BenchmarkRemoteSplitReceipt$/^stream$' -benchtime=5000x -benchmem -count=3
```

### Retrying an archive publication

The [rewrite benchmark](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_split_receipts_test.go)
starts with a published 896 KiB archive containing 16,384 records and compares
`d41541cb6` with streaming comparison across medians of three interleaved
30-replacement runs on the same Apple M4 Max (two Go processors).

| Incoming archive | Before | After | Allocations before → after |
| --- | ---: | ---: | ---: |
| Identical | 9.70 ms | 0.157 ms | 26 → 14 |
| First record changed | 10.23 ms | 9.30 ms | 26 → 25 |
| Last record changed | 10.10 ms | 10.53 ms | 26 → 25 |

An identical retry preserves the inode and consumes no extra archive space,
though it still validates every incoming record and syncs the directory. The
last-record case rereads the matching prefix, and both modified cases still
write and sync a full replacement file; network transfer is excluded, and cold
TLS benchmarks vary the first record to force a replacement on every iteration.

```sh
GOEXPERIMENT=simd go test ./cmd/vibedb-shard -cpu=2 -run '^$' -bench '^BenchmarkRF3ArchiveRewrite$' -benchtime=30x -benchmem -count=3
```

## Synchronous columnar tablet rewrites

Run `go test ./store/durable -run '^$' -bench '^BenchmarkColumnarTabletRewrite$' -benchtime=50x -count=3 -benchmem`.
Each commit replaces a sorted set of existing keys with one of two alternating
six-column batches, excluding setup, input generation, and the first two
writes from the timer; synchronous storage is included, while SQL
compilation, replication, and network transfer are excluded.

| Rows per commit | Before workspace reuse | First pass | Current | Allocations/op across the three versions |
| --- | ---: | ---: | ---: | ---: |
| 50 | 265,504 B/op | 3,994 B/op | 318 B/op | 73 → 17 → 0 |
| 1,024 | 629,721 B/op | 9,501 B/op | 291 B/op | 102 → 19 → 0 |

These medians come from three runs on an M4 Max with two Go processors, with
the first two versions running interleaved against `3764be819` and `66e506b0c`.
The current build measured 45.7 and 68.5 ms per commit, though varying disk
load prevents establishing a speedup. On Linux arm64 with tmpfs, three runs of
500 commits measured 67.8 µs and 519 µs respectively—both at 282 B/op—isolating
CPU and memory cost without physical disk latency (truncated `allocs/op` zeros
still permit occasional heap growth).

Updates and deletes share a workspace holding one 64 KiB encode buffer, up to
64 KiB of staged images, and three batches capped at 512 KiB of payload each.
Release clears borrowed names and keys and drops decoded key arenas above
128 KiB, retaining at most eight idle workspaces across tables.

The measurements above reflect the original eight-leaf router optimization,
whereas the writer now handles tablets up to 4,096 leaves. Inserts and deletes
share a single staging loop that writes only encoded replacements. Whenever
every replacement retains its retired page, local ID, and boundary, the writer
validates only the span between the first and last edit and rechecks readers
under the publication fence before updating references. A pinned snapshot
retains the original router while the writer publishes a copy; layout changes
and larger staging buffers can still allocate.

### Resident tablet routing

Run `go test ./internal/storeio -run '^$' -bench '^BenchmarkResidentTablet(Updates|SparseRange)$' -benchmem -count 3 -benchtime=200ms`.
Each iteration mutates one middle reference in a tablet, validates routing
metadata, and publishes the update; the full check starts from a complete
tablet while the sparse check also knows which slot changed. Medians on an M4
Max with two Go processors are:

| Leaves | Full check | Sparse check | Heap per update, both |
| --- | ---: | ---: | ---: |
| 1 | 287 ns | 382 ns | 0 B |
| 8 | 553 ns | 473 ns | 0 B |
| 129 | 7.34 µs | 552 ns | 0 B |
| 4,096 | 305 µs | 811 ns | 0 B |

Single-leaf tablets always use the full check, and widely separated edits
still require validating intervening positions. These microbenchmarks exclude
leaf-list construction, anchor planning, page encoding, storage, and snapshot
acquisition, so a full commit still traverses tablet metadata.

When repeating the Linux tmpfs rewrite benchmark with sparse routing enabled,
medians reached 78.7 µs for 50 rows and 586 µs for 1,024 rows (both at
282 B/op)—slower than the earlier 67.8 µs and 519 µs samples. Four
alternating pairs of 1,000 commits on the same Linux arm64 tmpfs, flipping run
order between pairs, narrowed that comparison:

| Rows | Baseline `daa9f03a3` | Sparse routing |
| --- | ---: | ---: |
| 50 | 34.5 µs | 36.7 µs |
| 1,024 | 259 µs | 250 µs |

The 50-row median rose 6.3% and the 1,024-row median fell 3.5%, with
overlapping ranges for both sizes and 282–288 B/op across all runs, so the
router microbenchmark does not establish an end-to-end speedup.

### Planning and encoding tablet pages

Run `go test ./internal/storeio -run '^$' -bench '^BenchmarkTabletLayoutCommit$' -benchmem -count 3 -benchtime=300ms`.
Because a columnar commit needs the anchor-page count before reserving space,
it reuses those page boundaries during staging and encoding (assigning
physical references leaves keys and local IDs unchanged, and the encoder
verifies final references prior to publication). The benchmark varies planning
passes using the same encoder across root, locator, and anchor pages without
disk I/O, giving these medians on an M4 Max with two Go processors:

| Leaves | Three passes | One pass | Heap per operation, both |
| --- | ---: | ---: | ---: |
| 1 | 2.89 µs | 2.93 µs | 0 B |
| 256 | 124 µs | 70.4 µs | 0 B |
| 4,096 | 2.82 ms | 1.58 ms | 0 B |

Single-leaf samples overlapped, while larger tablets dropped roughly 44% in
median time even though every rewrite still encodes all anchor pages.

Across four alternating pairs of 1,000 full rewrites on Linux arm64 tmpfs
against `603fff1a7`, the 50-row median shifted from 26.7 to 25.9 µs and the
1,024-row median from 196 to 191 µs with overlapping samples and 282–288 B/op.
A separate macOS heap profile traced the remaining recurring allocations to
immutable state records created by `nextFileState` during publication.

### Reusing physical columnar publication records

Earlier measurements allocated a fresh immutable record for every physical
commit. The first reuse implementation alternates between two records whenever
the previous one is safe to overwrite—including direct `PutColumnarBatch`
calls on tables without a column schema—leaving durability barriers and the
on-disk format unchanged.

Repeating `BenchmarkColumnarTabletRewrite` three times (500 commits per run
on Linux arm64 tmpfs; 100 commits per run on disk on macOS M4 Max, both with
two Go processors) yielded:

| Platform | Rows | Earlier heap | New median | New range | Median time |
| --- | ---: | ---: | ---: | ---: | ---: |
| Linux | 50 | 282 B/op | 0 B/op | 0 B/op | 34.9 µs |
| Linux | 1,024 | 282 B/op | 0 B/op | 0–10 B/op | 240 µs |
| macOS | 50 | 318 B/op | 1 B/op | 1 B/op | 42.1 ms |
| macOS | 1,024 | 291 B/op | 0 B/op | 0–15 B/op | 50.7 ms |

The earlier macOS runs used 50 commits per run under different host load, so
these figures track recurring heap costs rather than disk latency changes. A
separate Linux run with heap profiling enabled averaged 1 B/op across 3,000
commits of 1,024 rows, eliminating the repeated 17-record state-block
allocations; because byte counts are still rounded, this does not prove zero
heap usage.

### Rewrites with a pinned snapshot

Each synchronous table reserves three publication records so one can stay
pinned while the other two alternate. The same records serve full packed row
checkpoints and columnar writes. Leases and direct readers protect the
record's physical generation. The writer checks the live durability queue
alongside the current, visible, durable and checkpoint roots. If every
record is protected, publication falls back to immutable storage. See
[snapshot leases](../durability.md#snapshot-leases) for the lifetime rules.

On synchronous journal-backed tables, the first edit after a snapshot
detaches the affected tablet's routing entries so subsequent edits can mutate
them in place while every snapshot predates that copy, rechecking under the
publication fence. Shared entries in other tablets and disk-page retirement
rules remain unchanged.

Run `go test ./store/durable -run '^$' -bench '^BenchmarkColumnarPinnedRewrite$' -benchmem -benchtime=512x`,
which replaces 50 rows per synchronous commit and refreshes the snapshot via
`SnapshotInto` every 32 commits (including snapshot acquisition and any
post-refresh routing copies inside the timer). Four alternating pairs of
512-commit runs on Linux arm64 tmpfs with two Go processors compared against
`021129d0d`:

| Rows and readers | Earlier heap | New heap | Earlier time | New time |
| --- | ---: | ---: | ---: | ---: |
| 50, snapshot refreshed every 32 commits | 3,409 B/op | 190 B/op | 66.7 µs | 54.7 µs |
| 50, no reader | 0 B/op | 5 B/op | 64.9 µs | 62.2 µs |
| 1,024, no reader | 0 B/op | 0 B/op | 531 µs | 523 µs |

Pinned writes reduced heap allocation by 94.4% and dropped rounded allocation
counts from 9 to 0 per operation, though routing entries were still copied
after each snapshot refresh. Without readers, both versions measured
0–10 B/op across individual runs, with wide timing variance across pairs.

### Reusing the previous router

When a snapshot forces a copy of a tablet whose boundaries have not changed,
the writer keeps one previous routing image (other tablets continue sharing
their entries). Once older snapshots release that image, the writer can reuse
it for the same tablet, verifying every reference because intervening sparse
edits may have bypassed it. Direct readers, older snapshots, or layout changes
can still force a copy, and disk-page retirement rules are unchanged.

Four alternating pairs of 512 commits on Linux arm64 tmpfs compared against
`96db15b87` produced these medians:

| Rows and readers | Earlier heap | New heap | Earlier time | New time |
| --- | ---: | ---: | ---: | ---: |
| 50, snapshot refreshed every 32 commits | 190 B/op | 102 B/op | 35.2 µs | 33.7 µs |
| 50, no reader | 0 B/op | 0 B/op | 38.5 µs | 37.0 µs |
| 1,024, no reader | 0 B/op | 0 B/op | 274 µs | 270 µs |

Latency samples overlapped. A separate 4,096-commit pinned run allocated
98 B/op, with heap profiling attributing 384 KiB to page-cache frame blocks;
because the directory grows on demand, that cost depends on cache occupancy
and reader retention time.

### Reclaiming cache frames during pinned rewrites

A snapshot keeps its generation's physical pages alive without requiring every
intermediate version to remain in RAM. After publishing a synchronous
journal-backed columnar rewrite, the writer releases its own page leases and
asks the cache to evict superseded durable versions while keeping dirty and
in-use pages resident. Reading an evicted version through an older snapshot
may now require disk I/O, while disk reclamation still waits on reader and
recovery fences.

Four alternating pairs of 512 commits on Linux arm64 tmpfs compared against
`5dcb62d03`:

| Rows and readers | Earlier heap | New heap | Earlier time | New time |
| --- | ---: | ---: | ---: | ---: |
| 50, snapshot refreshed every 32 commits | 101.5 B/op | 6 B/op | 57.2 µs | 58.0 µs |
| 50, no reader | 5 B/op | 5 B/op | 68.7 µs | 62.1 µs |
| 1,024, no reader | 0 B/op | 0 B/op | 432 µs | 417 µs |

Pinned samples ranged from 5 to 16 B/op with overlapping timings. Repeating the
4,096-commit pinned profile lowered measured heap from 98 to 2 B/op and
eliminated the earlier 384 KiB frame-block growth;
`TestColumnarPinnedCleanFrameReuse` verifies that the cache stays bounded
across 24 replacements and that older rows reload from disk.

### Snapshot readback during rewrites

`BenchmarkColumnarSnapshotReadback` reads the first row after each 50-row
rewrite and verifies it against the snapshot captured at the start of each
32-commit block, counting cache page loads across the block (not physical
device I/O). When a snapshot retains the outgoing root, the writer defers
immediate eviction for up to eight replaced pages, leaving them to compete
for normal cache capacity until the next such replacement retires those hints.
`TestColumnarPinnedCleanFrameReuse` holds both snapshots open to verify that
the newer row stays warm while the older row reloads from disk.

Four alternating pairs of 512 commits on Linux arm64 tmpfs against `6d53e4c8e`
reduced page loads per snapshot from one to zero on every readback run;
median readback time rose 6.2% with overlapping ranges, leaving any latency
impact unproven.

| Workload | Earlier time | New time | Earlier B/op | New B/op |
| --- | ---: | ---: | ---: | ---: |
| Snapshot readback | 58.7 µs | 62.4 µs | 11 | 5.5 |
| Pinned rewrite | 63.2 µs | 63.1 µs | 6 | 5 |
| 50 rows, no reader | 63.9 µs | 68.6 µs | 0 | 0 |
| 1,024 rows, no reader | 499.2 µs | 505.8 µs | 0 | 0 |

### Snapshot lease scans

Writers scan through the highest lease slot ever probed on a table, growing
that bound before a reservation becomes visible and never shrinking it. A
table that has touched every slot still incurs a full scan, whereas an
untouched table skips the slot array altogether.

Two alternating pairs against `3872b7e4c` on macOS arm64 (two Go processors)
measured `BenchmarkSnapshotLeaseTable/minimum` on an untouched table at
775–3,697 ns before and 12–17 ns after; opening the default table allocated
16,416 bytes in two allocations on both builds, and serial and parallel
acquire/release both reported 0 B/op and 0 allocs/op (host load varied too
widely to infer acquisition-speed changes).

Four alternating pairs on Linux arm64 tmpfs with 4,096 commits per run against
the same revision gave:

| Workload | Earlier | New | Median B/op before and after |
| --- | ---: | ---: | ---: |
| Pinned rewrite | 59.51 µs | 44.83 µs | 2 |
| Snapshot readback | 56.63 µs | 52.19 µs | 0 |

Every sample reported 0 allocs/op and no page reloads during readback, with
individual values ranging from 0 to 2 B/op—meaning these runs do not prove
zero heap usage on every commit.

### First snapshot copy on a one-bucket table

A one-bucket router stores its bucket directly, allowing splits to retain
direct lookup when new IDs match lexical rank and releasing the larger index
if a merge collapses back to one bucket while existing snapshots keep their
original images. Local ID zero shares an immutable membership bitmap, while
other local IDs require a private 512-byte bitmap.

Two alternating pairs of `BenchmarkResidentBucketSingleReplace` on macOS arm64
compared local ID zero against `0a02d8ba5`:

| Per index replacement | Earlier | Direct |
| --- | ---: | ---: |
| Retained index bytes | 2,344 | 80 |
| Heap bytes | 2,400 | 80 |
| Allocations | 3 | 1 |
| Time | 396–779 ns | 20–23 ns |

These figures exclude the route cell and fence owned by the tree. On Linux
arm64, allocation profiles at sampling rate 1 isolated the timed loop of
`BenchmarkColumnarPinnedRewrite` from setup, showing total router-replacement
allocations over 4,096 commits dropping from 2.98 KiB to 0.71 KiB; the first
detached router still allocates even when per-operation counts round to zero.

### Replacing a sparse tablet

`BenchmarkResidentTabletDetach` forces a fresh router image while replacing a
single leaf with the previous router still readable, walking set bits in the
membership bitmap and storing the tree, index, and router together (keeping
the page handle lifetime separate so future splits can share it). On macOS
arm64, the first replacement dropped from 720 B and seven allocations at
`3edf9fbf8` to 688 B and two allocations; unlike repeated writes rotating two
images, this benchmark measures forced allocation on every replacement.

### SQLite comparison on a busy M4 Max

[All 36 samples](sqlite-dense.csv) run the [dense workload](#high-cardinality-secondary-index-and-process-memory)
at `aa4802d8c` with Go 1.27.0, SIMD enabled, six Go processors, and SQLite
3.51.0 via its native C API on macOS. Two passes alternated engine order across
three runs per key order, inserting 16,384 rows across 256 durable
transactions with no extra SQLite sync.

Because other builds ran concurrently, indexed loads ranged from 1.58–5.97 s
for VibeDB and 0.28–2.34 s for SQLite; treat timings as observations under
contention and rerun on an idle host for fine comparisons. These SQL
measurements neither exercise distributed consensus nor isolate the columnar
router changes.

Median indexed file sizes in KiB after close include every file in each fresh
database directory, with logical size counting sparse regions and allocated
size summing filesystem blocks:

| Secondary key order | VibeDB logical | SQLite logical | VibeDB allocated | SQLite allocated |
| --- | ---: | ---: | ---: | ---: |
| Ordered | 449.91 | 504 | 428 | 504 |
| Permuted | 457.91 | 504 | 424 | 504 |
| Random | 505.91 | 500 | 416 | 500 |

For random keys, the secondary index added 252.05 KiB of logical length in
VibeDB versus 220 KiB in SQLite; grouping four inserts per transaction grew
the random-key VibeDB file to 579.91 KiB against SQLite's 500 KiB, though
both engines consumed a median of 508 KiB in allocated blocks.

The medians below pool all 18 samples per engine, with RSS including process
startup:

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

The CSV sums process-wide Go allocation deltas across the timed read and query
loops: one sum loop saw a single 48-byte allocation and all other loops saw
zero (SQLite has no equivalent Go counters, and load allocations were not
captured here).

### Longer integer scans against SQLite

Setting `DENSE_LONG=1` on the `queries` stage of both dense programs runs
40,000 ranges, 40,000 joins, and 500 sums per sample instead of the default 32
each, verifying row count and total on every execution.

These six-run medians in microseconds come from an M4 Max running all six
binary orderings with two Go processors: both Go builds reopened the same
ordered 16,384-row indexed database, SQLite 3.51.0 reopened an equivalent WAL
database, and baseline `92aa43fc2` used the same extended counts. Other builds
were active on the host, and this comparison covers read execution only.

| Prepared query | Earlier VibeDB | VibeDB | SQLite |
| --- | ---: | ---: | ---: |
| 128-row primary range | 46.16 | 24.62 | 16.88 |
| 128-row primary self-join | 47.14 | 24.55 | 25.30 |
| Full sum | 2,844.94 | 166.61 | 890.06 |

For this query shape, the range and join share a projected reader that reuses
key validation while a cache frame remains immutable and writes a single
projected integer straight into the result, while the sum uses a batched
decoder when a linear sequence has no affixes or zero padding. Arbitrary
values, wider projections, and multi-match joins may behave differently. Join
timings overlapped, each VibeDB range sample recorded one 48-byte allocation
across 40,000 calls, and the new join and sum loops recorded none.

### Seeking front-compressed primary keys

Point lookups and both range boundaries search the first key of each candidate
block before scanning at most 63 suffixes inside that block, tracking how many
bytes matched the previous key so a subsequent key copying the first
mismatching byte can skip the suffix comparison—requiring no extra index,
reconstructed keys, or disk-format change.

On the M4 Max, three alternating pairs of `BenchmarkFrontSeekBounds` lowered
the median for both ends of a 128-row range within 256 front-compressed keys
from 5,115 ns at `53b415dd7` to 428 ns, both reporting 0 B/op and 0 allocs/op.

[SQL samples in execution order](compact-seek.csv) execute the extended dense
workload across eight runs per binary, each reopening its ordered database
(an experimental loop for linear projections showed no consistent gain and was
dropped).

| Median per query | Baseline | Shared seek | SQLite 3.51.0 |
| --- | ---: | ---: | ---: |
| 128-row primary range | 20.43 µs | 11.48 µs | 12.49 µs |
| Primary self-join | 18.52 µs | 11.70 µs | 17.41 µs |
| Full sum | 126.98 µs | 104.74 µs | 603.49 µs |

Host load fluctuated widely: shared-seek ranges spanned 10.15–39.50 µs and
SQLite ranges spanned 5.84–39.07 µs, while the full sum—which has no range
boundary—similarly reflected that variance. Both VibeDB versions recorded one
48-byte allocation per 40,000 range queries.

### Tracking the 48-byte range allocation

An allocation profile at sampling rate 1 attributed the single 48-byte
allocation in the longer range loop to the SQL driver's cancellation interface
assertion. The driver now checks its cooperative wrapper by concrete type,
including the pointer form used by reusable statements, while other contexts
keep using their `Done` channel.

On macOS arm64 (Go 1.27.0, SIMD, two Go processors), the unprofiled
`eb6a52283` binary reproduced one 48-byte allocation in 40,000 ranges,
whereas three fresh processes with the fix reopened the same ordered database
and reported zero mallocs and zero allocated bytes across the timed 40,000
ranges, 40,000 joins, and 500 sums with `DENSE_LONG=1` (excluding preparation
and warmup). These measurements cover reads only.

### Reusing exact-index buffers between checkpoints

Snapshots retain the in-memory index captured at acquisition and recovery
rebuilds the index from disk, so retired buffers can return to the two-slot
pool once readers advance past their generation even if an older recovery root
still pins its pages; this also reduces how often the batch writer falls back
to physical splits due to pool exhaustion.

On an M4 Max with `GOMAXPROCS=2`, the dense grouped load inserted 16,384 rows
across 256 transactions into a fresh database per run, sampling
`runtime.ReadMemStats` around the full insert loop (including argument
preparation and transaction control) with RSS covering the whole process:

| Run order | Load | Heap bytes allocated | Allocations | Peak RSS | Table file length |
| --- | ---: | ---: | ---: | ---: | ---: |
| 9e984a49f | 9.54 s | 36,011,328 | 85,290 | 34.0 MiB | 472 KiB |
| Reader floor | 5.08 s | 9,671,768 | 82,713 | 31.6 MiB | 496 KiB |
| Reader floor | 4.32 s | 10,847,904 | 82,746 | 32.0 MiB | 496 KiB |
| 9e984a49f | 9.59 s | 38,625,008 | 85,167 | 33.8 MiB | 472 KiB |

Although the host was busy, these two pairs show substantially lower
allocation volume alongside a 24 KiB table-length increase (excluding the
catalog and sparse-file savings; each journal occupied 5 KiB).

### Prepared inserts inside a transaction

Running the dense Go benchmark with `DENSE_ALLOCS=1` and `grouped` on a fresh
database samples process heap counters around 1,024 `Exec` calls (16 rows per
call, four calls per transaction), excluding argument boxing, begin, and
commit while including statement snapshot refreshes and any checkpoints they
trigger.

| Build | Allocations in Exec | Calls with zero allocations |
| --- | ---: | ---: |
| 39158bf23 | 36,694 and 36,621 | 0 and 0 |
| Reused rows and duplicate checks | 988 and 922 | 850 and 863 |

Both pairs used the allocation profiler on an M4 Max. In the first pair,
allocations for staged mutation objects fell from 16,384 to 64 and row-buffer
allocations fell from 16,384 to 73, while split checkpoints and
batch-descriptor storage continued to allocate; latency was not measured. The
connection reuses up to 256 mutation entries and up to 64 KiB of row buffers
per retained table (skipping buffers above 2 KiB), while duplicate checks reuse
a cleared map for 9–128 input rows.

### Heap allocations during grouped commits

With `DENSE_ALLOCS=1`, the dense grouped benchmark also samples process heap
counters immediately before and after each explicit commit on a fresh
database, capturing any concurrent runtime activity during those calls while
excluding argument preparation, begin, and execution.

| M4 Max run order | Commit calls | Allocations | Heap bytes allocated | Calls with zero allocations |
| --- | ---: | ---: | ---: | ---: |
| 623ffa739 | 256 | 1,542 | 3,130,824 | 0 |
| Private batch | 256 | 1,284 | 3,128,816 | 190 |
| Private batch | 256 | 1,288 | 3,129,040 | 189 |
| 623ffa739 | 256 | 1,540 | 3,130,696 | 0 |

SQL streams puts and deletes into a private batch, whereas a public
`Table.Update` callback receives a fresh handle that expires on return because
callbacks may retain it; eliminating that small object leaves nearly all of
the allocated bytes still to address.

### Sizing commit and checkpoint buffers

The commit worker starts with capacity for up to 64 write descriptors and
grows as needed for larger groups. Configured buffer counts still bound
automatic grouping, while manual checkpoints drain the entire authorized cut
even past that limit, reserving space for both patches and full writes before
merging them.

A two-way tail split uses local replacement and retirement descriptors,
encoding the router root in the table's existing 4 KiB buffer before the
checkpoint copies those bytes into the transaction page so the writer can
reuse them; larger partitions can still allocate additional descriptors.

One profiled grouped load per build on the M4 Max sampled every allocation,
with commit counters including cold table setup and the checkpoint column
spanning the entire load (including checkpoints triggered during execution):

| Build | Bytes allocated across 256 commits | Commits with no allocations | Allocations in tail checkpoint staging |
| --- | ---: | ---: | ---: |
| c09a88e60 | 3,123,480 | 190 | 248 |
| Both changes | 2,606,736 | 189 | 0 |

Split preparation still allocated 126 objects in each profile, and the
page-cache directory and exact-index buffers remained major cold costs; these
totals track cumulative heap allocation rather than resident memory.

### Indexed split fence storage

On its first split, the indexed tail writer reserves 512 bytes for fence keys
and appends each new split past published keys, leaving that boundary intact
if an attempt fails. Long keys may use separate storage, checkpointing
releases the full buffer for reuse, and reader snapshots continue owning
independent routing data.

Two profiled pairs of the dense grouped load on the M4 Max (fresh database,
256 commits per run) recorded:

| Build | Allocations during commit | Heap bytes allocated during commit |
| --- | ---: | ---: |
| dba16f91d | 1,273 and 1,275 | 2,601,688 and 2,602,552 |
| Reused fence keys | 1,155 and 1,154 | 2,591,904 and 2,591,856 |

In the first pair, split preparation itself dropped from 126 allocations to
two, with both builds growing the leaf-image buffer; the immutable router and
bucket index still allocate when a split publishes new routes.

### Bucket lookup in a single route block

When a block holds 2–128 leaves with bucket IDs starting at zero in lexical
order, the ID equals the rank, so the router uses the block itself for
lookup alongside an occupied-ID bitmap. Each published router retains its
original mapping, and a sparse edit or split beyond the block expands the
mapping into a radix tree within the same private batch as the edit.

`BenchmarkResidentRouterAppendSplit` times a rightmost split from a fixed
starting image, meaning the 128-leaf case incurs conversion on every iteration
whereas an ascending load crosses that boundary once.

| Starting leaves | CPU ns/split before → after | Heap B/split before → after | Allocations before → after |
| --- | ---: | ---: | ---: |
| 8 | 1,288 → 743 | 3,688 → 1,928 | 8 → 6 |
| 64 | 2,892 → 1,647 | 9,000 → 4,840 | 11 → 6 |
| 127 | 3,028 → 2,656 | 9,160 → 7,400 | 8 → 6 |
| 128 | 5,504 → 8,480 | 16,528 → 19,848 | 23 → 31 |
| 4,095 | 5,496 → 5,487 | 10,216 → 10,216 | 24 → 24 |

The baseline was `386b20344`, and each sample executed 100,000 splits in its
own process on an M4 Max with `GOMAXPROCS=1`. CPU time reports the median of
three runs per binary as child user plus system time divided by iteration
count (including process startup and fixture setup), since wall-clock timing
varied too widely under host load. Two fresh dense SQL loads saw allocations
over 256 commits drop from 1,150 and 1,159 to 1,006 and 1,007 and heap
allocation fall from 2.59 MB to 2.47 MB, with all four runs keeping 190
allocation-free commits.

### Growing past one route block

Splitting now copies the prefix, replacement rows, and suffix directly into
their destination blocks so each half owns its search keys and subsequent
edits can replace either half without retaining its sibling; nodes also drop
two construction-only slice headers and an unused packed key.

These paired measurements compare `0f83ee747` against that change using
`BenchmarkResidentRouterAppendSplit` on an M4 Max (`GOMAXPROCS=1`, medians of
three 50,000-split runs per size, including process setup). Because host load
differed from earlier runs and each starting tree is built independently,
compare only within each row rather than treating the table as elapsed time
for one growing database.

| Starting leaves | CPU ns/split before → after | Heap B/split before → after | Allocations before → after |
| --- | ---: | ---: | ---: |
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

Conversion at 128 leaves remains more expensive than an ordinary split, and
CPU medians rose slightly at 127 and 130 leaves with overlapping sample ranges,
though every tested size allocated less heap per split.

### Packed integer ranges

For a single projected delta-packed integer on a uniform leaf with no overflow
or residual filter, the primary cursor validates the packed extent once per
64-row restart block while still checking each addition for overflow and
invoking the visitor per returned value; other layouts fall back to the
general decoder, requiring no persistent index or batch buffer.

Four runs per binary on an M4 Max exercised the ordered indexed dense workload
with `DENSE_LONG=1`, two Go processors, and the same database for both VibeDB
builds, verifying row count and sum on every execution (medians in
microseconds per query):

| Query | 6d48e934a | Block decoder | SQLite |
| --- | ---: | ---: | ---: |
| 128-row range | 23.04 | 16.62 | 12.24 |
| Primary self-join | 21.21 | 18.49 | 19.26 |
| Full sum | 176.21 | 199.69 | 778.15 |

On this busy host, ranges spanned 14.07–29.56 µs before, 12.50–43.34 µs after,
and 10.56–13.51 µs on SQLite; the new build won three of four adjacent range
pairs, while the final sample (included above) spiked to 337 µs per join and
2.39 ms per sum. The sum uses a separate code path, illustrating overall host
noise, and both Go builds recorded zero heap bytes across their timed query
loops.

### Delivering integer blocks to SQL

The primary range reader can deliver up to 64 packed integers to SQL per call:
when space is already available in the result column, SQL charges the block's
exact decimal payload once and populates cells in place, falling back to
scalar admission if a block exceeds the budget so the first failing row is
reported accurately. Cold growth, shared intermediate budgets, and node
reservations also stay on scalar admission.

Because the initial four mixed-query runs were noisy (reaching 41 ms per
thousand range queries on the baseline and 70 ms on the new build), the range
case was isolated by running the dense programs with only the first queries
entry and 200,000 timed repetitions instead of 40,000. Each process reopened
an ordered 16,384-row indexed database, warmed the statement twice, and
verified every count and sum.

| Median per 128-row range | 815f9dbbc | Block delivery | SQLite |
| --- | ---: | ---: | ---: |
| Wall time | 7.78 µs | 6.68 µs | 5.96 µs |
| Process CPU | 7.80 µs | 6.69 µs | 5.93 µs |

Each engine ran six times on the M4 Max in all six orders with two Go
processors; CPU time includes process startup and shutdown, whereas wall time
covers the query loop alone. Both VibeDB builds reported zero heap bytes
across 1.2 million timed ranges each, with block delivery beating its
predecessor in five of six pairs (slowest sample: 32.61 µs per range) while
SQLite led in all six rounds. This comparison covers a single integer column
with no residual predicate beyond primary-key selection.

### Linear integer projections and cursor offsets

Tracing the ordered 128-row range showed 96 delta-packed scores and 32 scores
encoded as a linear sequence in the next leaf, so both leaves now deliver
integer blocks; the linear decoder checks endpoint arithmetic and requires
empty affixes and canonical decimal widths, leaving padded values and
affixed strings on the standard projection path.

When rows are already materialized without a `HAVING` filter, the cursor skips
`OFFSET` in a single step, and exhausting a cursor-applied `LIMIT` clears the
current row. On an M4 Max, `BenchmarkCursorOffset` skipped one million rows
and read the next row index in 19 ns in a single run, down from a three-run
median of 3.05 ms at `6514231aa` (both reporting zero heap bytes, excluding
result discovery and materialization).

Repeating the six-order, 200,000-query comparison on the M4 Max produced
these medians for the same 128-row range:

| Per range | 6514231aa | Linear blocks and cursor changes | SQLite |
| --- | ---: | ---: | ---: |
| Wall time | 11.27 µs | 9.40 µs | 10.27 µs |
| Process CPU | 10.46 µs | 8.62 µs | 9.37 µs |

The updated build consumed less CPU than its predecessor in all six rounds and
less than SQLite in five, with both Go builds recording zero allocated bytes
across 1.2 million timed queries. Host scheduling varied markedly (SQLite wall
times ranged from 8.07 to 109.55 µs; the new build ranged from 7.92 to
12.37 µs), so compare only within this run and avoid extrapolating to other
projections or key distributions.
