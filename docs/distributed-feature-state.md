# Distributed feature ledger

> [!CAUTION]
> Use this page with the [compatibility guide](status.md) for the same commit. Check the
> qualification row before relying on a feature.

> [!NOTE]
> Generated from `internal/featurestate.Distributed`. Change the manifest, not this file.

## How to read this ledger

Read each stage independently. Follow the evidence links to the implementation and tests for
that stage.

- **Yes** — Evidence covers the stated scope.
- **Partial** — Read the listed gaps before using the feature.
- **No** — The project makes no claim at this stage.

| Stage | Question answered |
| --- | --- |
| Primitive | Does the underlying code, codec, or protocol exist? |
| Integrated | Does a repository path compose and use it? |
| Development command | Does a checked-in command or CLI construct the path? |
| Qualification | Has the stated contract passed the cited fault or performance gate? |

A qualification **Yes** requires the fault or benchmark gate named by its contract; ordinary
correctness tests remain **Partial**. A development-command **Yes** means a checked-in command
constructs the path, not that the feature is released.

## Features

<details>
<summary><strong>Static shard routing and scatter reads</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

The catalog, planner, router, merge path, and bounded fanout exist.

_Evidence:_ [E1](#evidence-1), [E2](#evidence-2)

**Integrated — Yes**

The gateway executor sends SQL to leader-only shard services and merges complete results.

_Evidence:_ [E3](#evidence-3), [E4](#evidence-4)

**Development command — Yes**

vibedb-gateway serve and vibedb-shard serve expose this static-ownership path.

_Evidence:_ [E5](#evidence-5), [E6](#evidence-6)

**Qualification — Partial**

Correctness, stale-catalog, admission, and merge tests exist. There is no external kill or
scaling benchmark gate for this command path.

_Evidence:_ [E3](#evidence-3), [E7](#evidence-7)


</details>

<details>
<summary><strong>Authenticated and authorized service transport</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

TLS 1.3 profiles bind node identity, traffic class, trust roots, and limits. Canonical vibejson
policies bind exact principals and generations to fixed capabilities.

_Evidence:_ [E8](#evidence-8), [E9](#evidence-9)

**Integrated — Yes**

The gateway authorizes complete request semantics and forwards the exact client authority.
Shards independently check it while requiring a delegate-capable gateway.

_Evidence:_ [E10](#evidence-10), [E11](#evidence-11)

**Development command — Yes**

The gateway and static shard commands require TLS plus an authorization policy unless the
operator selects explicit loopback development plaintext. The RF3 shard command is always
authenticated. On SIGHUP, serve-rf3, serve-node, and a gateway whose TLS comes from files reload
certificate, key, and roots all-or-nothing for an unchanged leaf key (vibedb cluster rotate-cert
--reuse-key) without closing connections; a refused reload keeps the running credentials.
Gateway and serve-node /metrics export vibedb_tls_cert_not_after_seconds.

_Evidence:_ [E5](#evidence-5), [E6](#evidence-6), [E12](#evidence-12), [E13](#evidence-13), [E14](#evidence-14), [E15](#evidence-15)

**Qualification — Partial**

Tests cover complete parsed SQL semantics, identity, generation rotation, confused-deputy
refusal, connection bounds, and allocation contracts. Real TCP TLS gates cover client-to-gateway
handshake churn and gateway-to-shard independent delegate and forwarded-principal checks. An
external shard process gate sustains requests across a directional partition and healing,
rotates its certificate generation while revoking the old stream, and rejects both a rogue
gateway certificate and a confused-deputy request. TestGatewayDurableRF3ExternalProcessRecovery
adds the checked-in development gateway command with distinct gateway principals and native
mutual TLS across client, gateway, catalog, request-ledger, and two data RF3 groups. Hot
authorization is allocation-free; the steady-stream benchmark keeps the standard crypto/tls
per-record read allocation floor separate and visible. This remains Partial because the complete
process gate does not combine certificate-rotation and confused-deputy faults across the whole
gateway command path.

_Evidence:_ [E16](#evidence-16), [E17](#evidence-17), [E18](#evidence-18), [E19](#evidence-19), [E20](#evidence-20), [E21](#evidence-21), [E22](#evidence-22), [E23](#evidence-23), [E24](#evidence-24), [E25](#evidence-25), [E26](#evidence-26)


</details>

<details>
<summary><strong>Coherent multi-shard reads</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

Bounded static read fences establish one scoped vector cut. RF3 exact-key batch reads return an
explicit sorted observation vector. General SQL SELECT plans use independent leader ReadIndex
cuts but expose no public observation vector; none of these contracts claims one global MVCC
timestamp.

_Evidence:_ [E27](#evidence-27), [E28](#evidence-28), [E29](#evidence-29)

**Integrated — Yes**

The static gateway acquires all fences before fanout. In replicated-catalog mode the ordinary
SQL planner resolves each pinned physical target through ReplicatedSQLTransport, follows its RF3
leader, executes after ReadIndex, and reuses bounded target/scatter merge. The narrower RF3
reader folds exact-key statements by group, bounds parallel reads and response bytes, and
refuses every partial result.

_Evidence:_ [E27](#evidence-27), [E29](#evidence-29), [E28](#evidence-28)

**Development command — Yes**

The query operation is mode-dependent: explicit development/static catalog mode uses the static
shard transport, while replicated-catalog mode sends supported general SELECT plans through RF3.
RF3 supports bounded targeted/scatter reads, projection, global order/limit, and mergeable
aggregates; global-index read and repartition-exchange plans are refused, and the public query
response exposes no observation vector. read_batch separately serves ordered multi-table and
multi-group exact-primary-key reads with an explicit vector.

_Evidence:_ [E30](#evidence-30), [E31](#evidence-31), [E32](#evidence-32)

**Qualification — Partial**

Static lease, cleanup, stale-refusal, and pinned-snapshot tests exist. RF3 general-SQL tests
exercise targeted/scatter SELECTs, global order, aggregate merge, leader routing, internal cut
accounting, and all-or-nothing failure. RF3 read_batch tests prove same-group multi-relation
cuts, cross-group vectors, all-or-nothing byte admission, and bounded execution across 65
groups. Mandatory external process gates cover the exact-key lane across a bidirectional Raft
peer-network partition with the isolated process live, a killed leader, delayed response,
gateway replacement, and rolling recovery while bounding failover, p99, RSS, storage, WAL, and
exact public wire bytes; they do not qualify general RF3 SQL, so the row remains Partial.

_Evidence:_ [E33](#evidence-33), [E34](#evidence-34), [E35](#evidence-35), [E36](#evidence-36), [E37](#evidence-37)


</details>

<details>
<summary><strong>Snapshot reads at one timestamp across groups</strong> — Primitive:Yes · Integrated:Yes · Command:Partial · Qualification:Partial</summary>

**Primitive — Yes**

An as-of cut pins applied data and the history needed to undo later changes. A replica refuses a
timestamp below its history floor.

_Evidence:_ [E38](#evidence-38)

**Integrated — Yes**

The gateway resolves AS OF SYSTEM TIME once per query. Supported read-only SQL requests use that
timestamp across groups. Ordinary read_batch still takes independent cuts.

_Evidence:_ [E39](#evidence-39), [E40](#evidence-40)

**Development command — Partial**

The replicated gateway uses the SQL executor. Availability depends on each replica retaining
enough history. The model's StrictOrder mode remains a simulation.

_Evidence:_ [E30](#evidence-30), [E2](#evidence-2)

**Qualification — Partial**

Tests check a shared timestamp on a join and historical reads on a follower separately. The
model tests explore timing faults. A separate history test demonstrates a fractured ordinary
read_batch. These tests do not establish end-to-end snapshot isolation under faults.

_Evidence:_ [E41](#evidence-41), [E42](#evidence-42), [E43](#evidence-43), [E44](#evidence-44), [E45](#evidence-45), [E46](#evidence-46), [E47](#evidence-47), [E48](#evidence-48)


</details>

<details>
<summary><strong>Bounded distributed metrics</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

Fixed-width counters and gauges observe proposal commands and bytes, authoritative commit-index
advancements and committed entries, applied entries, persisted Ready steps, snapshot apply,
ReadIndex completion, Raft faults, checkpoints, WAL, backup, snapshot transfer, replica actions,
split control, and target bootstrap. Group and node cuts use no unbounded labels.

_Evidence:_ [E49](#evidence-49), [E50](#evidence-50)

**Integrated — Yes**

The authenticated shard-control service returns one exact group/member cut or one node-stage
aggregate. The gateway fixes the complete catalog directory, refreshes it with bounded workers
and deadlines, publishes through seqlocks, and computes saturating lock-free aggregates without
request-path sample storage. Split and move controller loops update fixed atomics from their
actual pass results.

_Evidence:_ [E51](#evidence-51), [E52](#evidence-52), [E53](#evidence-53), [E54](#evidence-54)

**Development command — Yes**

serve-rf3 and the cold target bootstrap mux install the fixed 80-byte request and 408-byte
topology-authorized response. A replicated vibedb-gateway metrics response directly encodes
process routing counters, cluster aggregate, overflow, bounded member and node cuts, and
configured split/move controller progress with vibejson. Telemetry never authorizes routing,
membership, split, move, cleanup, or acknowledgement.

_Evidence:_ [E55](#evidence-55), [E56](#evidence-56), [E57](#evidence-57), [E58](#evidence-58)

**Qualification — Partial**

Known defect: a nonzero-group request can panic when Service was constructed with a Provider
that does not also implement GroupProvider. Group-serving configurations must supply
GroupProvider. Tests otherwise cover exact group identity, node-stage framing, authentication
before read, corruption, duplicate and wrong-member refusal, saturating aggregation, actual
controller-pass observation, and canonical direct encoding. testing.AllocsPerRun tests assert
zero allocations for the counter hot path, response codec, cached snapshot, controller snapshot,
and gateway metrics encoding. There is no mandatory external slow-scrape, member-churn,
very-wide-directory, or long-running telemetry-overhead gate. ready_persisted is not a quorum
counter. The authoritative commit counters do not measure quorum latency or bytes. Leadership,
exact split and move phase, latency histograms, total network, and physical device writes are
not exported.

_Evidence:_ [E59](#evidence-59), [E60](#evidence-60), [E61](#evidence-61), [E62](#evidence-62), [E63](#evidence-63), [E64](#evidence-64), [E65](#evidence-65), [E66](#evidence-66), [E67](#evidence-67), [E68](#evidence-68)


</details>

<details>
<summary><strong>Distributed clock model and skew resilience</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

RF3 order and reads use Raft term, index, applied index, and ReadOnlySafe. Transaction recovery
advances bounded replicated pulses. Hot-shard cooldown uses replicated progress fences instead
of elapsed time. Execution-pin leases expire on the ledger-home group's replicated commit clock,
which apply computes identically on every replica; no local clock decides a lease.

_Evidence:_ [E69](#evidence-69), [E70](#evidence-70), [E71](#evidence-71)

**Integrated — Yes**

Static and RF3 transaction recovery require an ordered pulse sequence before abort. The durable
request lifecycle binds one controller epoch and a commit-clock lease to the complete program:
unrelated writes never end the lease, a per-gateway driver renews the lease at half its term for
as long as the request holds it, whichever wave is in flight, a takeover applies only once the
commit clock reaches the expiry and bumps the epoch, and every pin-guarded command carries the
epoch. Pressure evidence uses catalog generations and authority revisions.

_Evidence:_ [E72](#evidence-72), [E73](#evidence-73), [E74](#evidence-74)

**Development command — Yes**

The RF3 command path uses quorum order, applied-index reads, vector cuts, logical recovery
pulses, and the checked-in durable request service's commit-clock execution pins. Local time
controls only TLS validity, network/context deadlines, retry scheduling, catalog-session
deadline construction, the separate static read-fence lane, the opt-in controller lease (a
standby takes over once its wall clock passes the holder's recorded wall-clock expiry), and the
Hybrid Logical Clock behind Raft entry stamps, interactive-transaction commit timestamps, and
ReadStale cuts. Each group folds its entry stamps into a replicated commit clock that strictly
increases per applied entry, closes timestamps from that clock and its prepared targets, and
measures execution-pin lease expiry on it. Explicit as-of queries also check retained history. A
gateway's local clock picks a requested pin expiry and decides when proposing a takeover of a
quiet group's pin is worth a round trip; apply decides both on the commit clock.

_Evidence:_ [E75](#evidence-75), [E55](#evidence-55), [E76](#evidence-76), [E77](#evidence-77), [E78](#evidence-78), [E79](#evidence-79)

**Qualification — Partial**

A bounded Linux command matrix composes independently injected peer UTC steps and TLS validity,
logical-pulse restart recovery, two-group leader isolation and exact transaction retry, real
process suspend/resume, former-leader refusal, foreground failover latency, and the checked-in
serve-rf3 kill/partition pressure gate. Skips fail the matrix and evidence bytes are bounded. An
in-process RF3 test elects replacement leaders whose wall clocks run an hour behind, commits
old-term entries in the new term, truncates an unreplicated tail, and restarts a replica, and
every replica's commit clock still strictly increases and agrees at every index. Live
database-process UTC is not changed, and arbitrary static read-fence suspension/overrun remains
unqualified, so this is not a global timestamp or unrestricted clock-fault claim.

_Evidence:_ [E80](#evidence-80), [E81](#evidence-81), [E82](#evidence-82), [E83](#evidence-83), [E84](#evidence-84), [E85](#evidence-85)


</details>

<details>
<summary><strong>Byte-bounded distributed transactions</strong> — Primitive:Yes · Integrated:Yes · Command:Partial · Qualification:Partial</summary>

**Primitive — Yes**

Compact inline and root-bound paged coordinator manifests implement prepare, decision, apply,
release, retry, and bounded recovery without a participant-count contract.

_Evidence:_ [E86](#evidence-86), [E87](#evidence-87)

**Integrated — Yes**

ExecBatch and global-index writes select the inline fast path or stream segmented manifests
through the authenticated shard protocol and paged recovery.

_Evidence:_ [E88](#evidence-88), [E89](#evidence-89)

**Development command — Partial**

Static vibedb-gateway serve can invoke the transaction engine behind one single-base-owner exec
when independently placed index maintenance adds participants. It does not expose general
multi-statement or cross-base-shard static exec_batch; public exec_batch is reserved for
authenticated durable RF3 and refuses every unsequenced fallback.

_Evidence:_ [E75](#evidence-75), [E90](#evidence-90), [E91](#evidence-91)

**Qualification — Partial**

Known defect: journal compaction omits coordinator recovery-pulse records, so reopen after
compaction can reset pulse state. Do not rely on that path for recovery authority. Library-level
tests prove a real 65-shard segmented transaction, readback, outcome-unknown handling,
multi-page restart, malformed-page refusal, idempotency, recovery, and failure atomicity. A
public static-listener test proves exec_batch cannot reach that engine through an unsequenced
fallback. No checked-in static command path exists to qualify under external kill, partition, or
scaling gates.

_Evidence:_ [E92](#evidence-92), [E93](#evidence-93), [E94](#evidence-94), [E95](#evidence-95), [E91](#evidence-91)


</details>

<details>
<summary><strong>Fused multi-shard RF3 transaction orchestration</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

Fresh replicated operations atomically combine coordinator begin with its local prepare, remote
stage with prepare, and participant apply or abort with release. Inline and greedily packed
manifests remain byte-bounded without a participant-count contract.

_Evidence:_ [E96](#evidence-96), [E97](#evidence-97)

**Integrated — Yes**

The SQL lowerer can read one exact-key old row, evaluate supported computed UPDATE assignments
once, and seal the canonical postimage plus exact old-value CAS into the participant program.
The durable request runner streams that owned program, builds exact fused commands, stages their
bytes before proposal, and recovers from replicated ReadIndex witnesses without re-evaluating
SQL. Aggregate execution-pin epochs fence takeover locally at every participant while one
home-group proof admits each persisted wave.

_Evidence:_ [E98](#evidence-98), [E99](#evidence-99), [E100](#evidence-100), [E101](#evidence-101)

**Development command — Yes**

vibedb-gateway accepts only authenticated structured issuer identities for RF3 exec_batch,
lowers complete-document or canonical column-list INSERT rows plus supported exact-key
UPDATE/DELETE across one or more tables and global-index relations, including computed top-level
declared-column UPDATE assignments, performs fused durable admission, and returns the terminal
result with an authenticated ACK capability. One multi-row INSERT may span RF3 groups. There is
no process-local request registry or legacy RF3 fallback.

_Evidence:_ [E102](#evidence-102), [E103](#evidence-103), [E30](#evidence-30)

**Qualification — Partial**

State-machine, SQL lowering, schedule, durable lifecycle, and exact-retry gates cover canonical
flat INSERT encoding, cross-shard multi-row INSERT, retained computed-update postimages and
old-value CAS, planner-error replay of an authenticated retained program, atomic transitions,
bounded reclamation, concurrent gateways, and the fused 2P+1 decision/apply schedule without a
participant-count contract. Real in-process RF3 gates prove two independently led data groups, a
dedicated request-ledger group, isolation, exact hidden-command retry, replacement-gateway
terminal replay, ACK recovery, replica convergence, and former-leader refusal.
TestGatewayDurableRF3ExternalProcessRecovery adds three shard processes that each host catalog,
request-ledger, and two data RF3 groups, native mutual TLS, distinct replacement-gateway
principals and route seeds, a stopped voter, killed leaders, lost terminal and ACK responses,
exact replay, and rolling voter restarts. Its workload does not exercise computed UPDATE
expressions and its byte bounds omit total Raft and network traffic, so the row remains Partial.

_Evidence:_ [E104](#evidence-104), [E105](#evidence-105), [E106](#evidence-106), [E107](#evidence-107), [E108](#evidence-108), [E109](#evidence-109), [E83](#evidence-83), [E110](#evidence-110), [E111](#evidence-111), [E24](#evidence-24)


</details>

<details>
<summary><strong>RF3 transaction recovery reads</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

A closed hidden-state reader provides exact coordinator and participant lookup, paged manifest
access, and bounded resumable active-coordinator scans without a participant-count contract. A
separate bounded resumable scan pages a ledger-home group's active execution pins; each pin
binding carries its request's full canonical key. A third pages a ledger group's request heads
that are not yet Terminal (Planning, Expired, Sealed) from an index written by Create and
deleted by Complete or RetireExpiredPlanning in the same apply batch as the head. Each entry
also carries the request's execution-pin binding digest. RetireExpiredPlanning settles a cleaned
Expired head as not executed: in one apply it deletes the head and its index row, installs the
request's ACK tombstone already collected with a not-executed witness, and releases its
reservation; reopen and snapshot admission refuse a not-executed tombstone beside any other row
of its request.

_Evidence:_ [E112](#evidence-112), [E113](#evidence-113), [E114](#evidence-114), [E115](#evidence-115)

**Integrated — Yes**

The dedicated transaction-recovery capability, leader-only ReadIndex path, native shard
protocol, and leader-aware gateway executor share exact byte, row, applied-index, and
serving-fence bounds. The durable distributed runner consumes those reads while replaying its
sealed participant stream. The active execution-pin and open-request scans use the same
capability and leader-only path. The gateway recovery driver pages the open-request scan,
point-reads each candidate's execution pin, and calls Replay or the planning expiry, cleanup and
retire transitions; the active-pin scan has no consumer.

_Evidence:_ [E116](#evidence-116), [E117](#evidence-117), [E118](#evidence-118), [E119](#evidence-119), [E120](#evidence-120), [E121](#evidence-121)

**Development command — Yes**

vibedb-shard serve-rf3 installs the authenticated recovery reader. vibedb-gateway retries
structured requests from replicated ledger state, reuses the sealed program after admission, and
exposes terminal ACK plus bounded collection. Recovery authority is replicated. The gateway also
runs a background recovery driver on the controller interval, while it holds the controller
lease, plus an immediate pass on a ledger range whose Create was refused for capacity, and a
pass over every ledger range when a split or replica-move controller pass waits on
source_transactions_active: it drives requests no client is retrying to their terminal, and
settles Planning requests whose planning lease expired as not executed; the production lease is
2^20 ledger applies and page appends do not renew it, so a quiet ledger does not reclaim an
abandoned Planning request. The PostgreSQL outbox reports such a statement as retryable SQLSTATE
40001 and moves its lane to the next issuer sequence. Its per-page observation map is pacing
state, not authority; every step it takes is a ledger CAS.

_Evidence:_ [E55](#evidence-55), [E122](#evidence-122), [E123](#evidence-123), [E124](#evidence-124)

**Qualification — Partial**

Real RF3 tests prove leader-only recovery, replacement-leader continuity, isolated-former-leader
refusal, hidden-commit recovery across two groups, terminal replay through a replacement
gateway, and lost committed ACK recovery through a new ledger leader. Durable fault tests cover
bounded state, duplicate convergence, ACK tombstones, and restart at every lifecycle cut.
TestGatewayDurableRF3ExternalProcessRecovery now exercises the checked-in child-process gateway
replacement against real catalog, request-ledger, and two-data-group RF3, including terminal and
ACK response loss, ledger-leader kill, exact replay, collection, and every voter restart.
In-process recovery-driver tests abandon a request at every fault boundary, crash the driver
inside each runner step, race it against a live client, expire an abandoned Planning request,
and settle a capacity-refused ledger range; no process test runs the driver. Its byte evidence
is limited to exact public client request/response wire bytes and snapshot payload bytes, not
total network traffic, so the row remains Partial.

_Evidence:_ [E125](#evidence-125), [E126](#evidence-126), [E127](#evidence-127), [E83](#evidence-83), [E110](#evidence-110), [E128](#evidence-128), [E24](#evidence-24), [E129](#evidence-129), [E130](#evidence-130), [E131](#evidence-131), [E132](#evidence-132), [E133](#evidence-133)


</details>

<details>
<summary><strong>Durable RF3 request ledger</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

A replicated request grammar owns paged plans, pending waves, terminal results,
acknowledgements, bounded collection, issuer lanes, contiguous issuer high-water, and logical
execution pins. Catalog metadata stores adjacent immutable ledger-home ranges with exact RF3
route authority.

_Evidence:_ [E134](#evidence-134), [E135](#evidence-135), [E70](#evidence-70)

**Integrated — Yes**

The typed service selects the catalog-persisted ledger home, seals and streams a logical
transaction recipe, recovers lifecycle CAS operations from RF3 state, fences every transaction
wave with one execution-pin epoch, derives stable ACK authority, and collects only contiguous
GC-complete issuer sequences. The ledger system recovery record region retains a 16 MiB plus
119-sector (16,838,144-byte) compatibility floor, which covers the current 514-entry
maximum-key-width conditional record; its owner seals the greater of that floor and the region
derived from its actual frozen limits. The 18,360,832-byte hard parser ceiling bounds every
owner but is not the ledger's configured allocation. User-relation journals retain their
separate 16 MiB plus 34-sector contract. Before its Create a request reserves its own execution
memory, sized from its sealed contract and charged to the node memory plan's query share; one
that waits past its deadline, or finds 1024 requests already waiting, is refused with SQLSTATE
53200 and nothing is written. After admission a leaderless group or an unknown proposal outcome
is waited out from the replicated head within the caller's deadline.

_Evidence:_ [E136](#evidence-136), [E137](#evidence-137), [E138](#evidence-138), [E139](#evidence-139), [E140](#evidence-140), [E141](#evidence-141), [E142](#evidence-142), [E143](#evidence-143), [E144](#evidence-144)

**Development command — Yes**

vibedb cluster dev provisions a dedicated request-ledger group and shared ACK authority.
runServe constructs the RF3 ledger client, catalog-bound topology, execution-pin sessions,
distributed runner, replicated issuer authority, strict structured exec_batch service, and ACK
collector. Missing durable authority fails startup; no legacy fallback is installed.

_Evidence:_ [E145](#evidence-145), [E146](#evidence-146), [E147](#evidence-147)

**Qualification — Partial**

Internal tests prove catalog topology round trips, bounded wide-plan replay, logical-pin
fencing, concurrent-gateway convergence, ACK and GC recovery, issuer high-water restart, and
strict public wire identity. Real in-process gates add a three-voter ledger, two data groups,
full SQL execution, terminal response loss, replacement-gateway replay, authenticated ACK
refusal, lost committed ACK recovery, and write-free completed retry.
TestGatewayDurableRF3ExternalProcessRecovery now supplies the checked-in child-process gate:
three shard processes each host catalog, request-ledger, and two data RF3 groups; distinct
gateway principals and route seeds recover lost terminal and ACK responses across a stopped
voter, killed leaders, and rolling voter restarts over native mutual TLS. It bounds p99, RSS,
allocated storage, WAL allocation, exact public client request/response wire bytes, and snapshot
payload bytes, not total Raft or total network bytes, so the row remains Partial. Gateway tests
cover the execution-memory budget (arrival order, a deadline refused as 53200 before anything
reaches the ledger, the bounded queue, the node-share charge, an allocation-free fast path), a
leaderless group waited out, and an execution pin recovered after more lost Recover rounds than
the old four-round bound; a real in-process gate pins the round trips of one fault-free
two-group write.

_Evidence:_ [E148](#evidence-148), [E149](#evidence-149), [E150](#evidence-150), [E151](#evidence-151), [E152](#evidence-152), [E153](#evidence-153), [E154](#evidence-154), [E155](#evidence-155), [E110](#evidence-110), [E24](#evidence-24)


</details>

<details>
<summary><strong>Global exact index routing and maintenance</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

Catalog metadata, independent index placement, exact lookup, lifecycle fencing, write expansion,
and canonical key/before/after mutation-image capture exist.

_Evidence:_ [E156](#evidence-156), [E157](#evidence-157), [E158](#evidence-158)

**Integrated — Yes**

Static planning can select a global index. Static UPDATE and DELETE, including computed UPDATE
assignments, capture canonical images on the base shard, bind old and postimage digests around
the original SQL, and order all index deletes before puts. Static and RF3 writes add
independently placed index participants without forcing the base row onto the index shard. RF3
exact-key direct and computed updates retain a canonical postimage plus exact old-value CAS;
global indexes are derived from that postimage, and a same-key locator refresh uses one
digest-compare replacement.

_Evidence:_ [E159](#evidence-159), [E160](#evidence-160), [E161](#evidence-161), [E98](#evidence-98)

**Development command — Yes**

The static gateway command consumes ready global-index metadata, exposes exact lookup, and
maintains computed-update indexes through one single-base-owner exec whose index writes may add
transaction participants. The durable RF3 exec_batch lane and gateway pgwire autocommit lane
lower ready unique and non-unique index maintenance for exact-key whole-document, direct-column,
and supported computed declared-column updates into relation-aware transaction participants. RF3
RETURNING remains fenced.

_Evidence:_ [E5](#evidence-5), [E159](#evidence-159), [E98](#evidence-98), [E162](#evidence-162)

**Qualification — Partial**

Local tests cover static capture without publication, computed simultaneous updates,
malformed-image refusal, base/postimage digest guards, unique swaps, cross-statement
delete-before-put ordering, RF3 retained computed postimages, index derivation, same-key locator
replacement, routing, lifecycle, and rollback. A mandatory external process gate churns
cross-hosted unique and non-unique RF3 indexes with two base tables across partition, leader
kill, gateway replacement, exact retry, ACK/GC, and all-voter reopen, but it uses whole-document
updates rather than computed expressions. The static computed path also lacks an external fault
gate, and required Ubuntu RF3 evidence is not yet recorded, so this remains Partial.

_Evidence:_ [E163](#evidence-163), [E164](#evidence-164), [E165](#evidence-165), [E166](#evidence-166), [E167](#evidence-167), [E168](#evidence-168), [E107](#evidence-107), [E169](#evidence-169), [E170](#evidence-170)


</details>

<details>
<summary><strong>Atomic multi-relation replicated apply</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

One replicated command can bind and atomically apply dense JSON and global-index relation
batches with one result.

_Evidence:_ [E171](#evidence-171), [E172](#evidence-172)

**Integrated — Yes**

The replicated state machine validates the relation manifest and commits all relation targets
with its system state.

_Evidence:_ [E173](#evidence-173), [E174](#evidence-174)

**Development command — Yes**

vibedb-shard prepare-rf3 creates and serve-rf3 opens an exact replicated SQL/apply bundle.
vibedb-gateway can lower exact-key mutations for multiple RF3 base-table relations into the same
participant without table or SQL strings entering Raft.

_Evidence:_ [E175](#evidence-175), [E55](#evidence-55), [E98](#evidence-98)

**Qualification — Partial**

Deterministic apply, replay, malformed-command, failure-atomic, multi-table lowering, RF3
global-index lowering, exact same-key locator replacement, and deterministic transaction-refusal
normalization tests exist. A mandatory external process gate issues 60 insert, update, and
delete mutations over two tables, two data groups, and four cross-hosted index relations while
injecting a bidirectional Raft peer-network partition with the isolated process live, leader
kill, gateway replacement, exact outcome-unknown retry, ACK/GC, and every-voter reopen. Exact
final base cardinality and stale/new index visibility are checked, but the updates are
whole-document rather than computed. Qualification remains Partial until Ubuntu records three
unskipped runs.

_Evidence:_ [E176](#evidence-176), [E169](#evidence-169), [E177](#evidence-177), [E178](#evidence-178), [E170](#evidence-170)


</details>

<details>
<summary><strong>RF3 proposal serving and exact retry</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

Bounded proposal admission, Raft quorum, durable committed apply, settlement waiters, and
request identity exist.

_Evidence:_ [E179](#evidence-179), [E180](#evidence-180)

**Integrated — Yes**

Authenticated peer runtime, replicated shard service, and native gateway executor form a
complete internal RF3 path.

_Evidence:_ [E181](#evidence-181), [E182](#evidence-182)

**Development command — Yes**

vibedb-shard prepare-rf3 atomically creates one stable three-voter member root. serve-rf3 opens
either that singleton manifest or 1..4,096 retained group bundles, routes each group through one
of 1..64 deterministic execution lanes (default 8), shares one authenticated per-peer transport
across all lanes, and serves the authenticated native endpoint. With -reload-prepared-groups,
SIGHUP may append already prepared groups from the same manifest while preserving retained
bundles, process configuration, and roster; removal, replacement, enrolled targets,
identity/path reuse, drift, and more than 4,096 groups are refused. SIGHUP also renews the
process TLS credentials in place from their original files when the leaf key is unchanged,
independently of the group reload. Group-scoped snapshot and replica-control services support
multi-group enrolled targets over shared physical listeners. The manifest bound is per process,
not a transaction participant or cluster-wide shard limit.

_Evidence:_ [E175](#evidence-175), [E12](#evidence-12), [E183](#evidence-183), [E184](#evidence-184)

**Qualification — Partial**

Preparation and manifest gates prove restartable artifact publication, overwrite refusal,
canonical multi-group parsing, group-scaled serving bounds, explicit power-of-two lane counts,
and append-only reload validation. A checked-in composition gate with three processes proves
retained-state opening, mutual TLS, natural election, authenticated reads, and clean process
shutdown. Internal gates additionally enumerate all eight three-voter reachability masks, prove
majority commit and minority fail-closed behavior, benchmark execution-lane scaling and
hot-group isolation, and cover follower catch-up, response loss, exact retry, and
acknowledged-result survival. TestGatewayDurableRF3ExternalProcessRecovery adds a checked-in
multi-group process gate: each of three shard processes hosts four independent RF3 groups while
stopped and killed voters, exact terminal and ACK retries, gateway replacement, rolling
restarts, and hard p99, RSS, allocation, public-client-wire, and snapshot-payload bounds are
exercised. It does not measure total network bytes. Qualification remains Partial because
external live-SIGHUP reload, exhaustive quorum/apply cuts, and 64-group process scaling remain
absent.

_Evidence:_ [E185](#evidence-185), [E186](#evidence-186), [E187](#evidence-187), [E188](#evidence-188), [E189](#evidence-189), [E190](#evidence-190), [E84](#evidence-84), [E191](#evidence-191), [E192](#evidence-192), [E193](#evidence-193), [E194](#evidence-194), [E195](#evidence-195), [E24](#evidence-24)


</details>

<details>
<summary><strong>Development cluster and Kubernetes test tooling</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

A local RF1 development/no-HA or RF3 process orchestrator, deterministic Helm-free Kubernetes
manifest renderer, and secure disposable-cluster authority generator exist.

_Evidence:_ [E196](#evidence-196), [E197](#evidence-197), [E198](#evidence-198)

**Integrated — Yes**

The local command generates credentials, policy, WAL and shared ACK material, portable schema
witnesses, distinct retained catalog, request-ledger, and data roots, a strict canonical
replica-control inventory, and a private mutable route-seed path for the gateway. Every serving
process has one unambiguous authenticated NodeID/control listener. RF3 supervises three voters
per role plus one gateway and enables catalog-authorized hot-shard split admission. It publishes
no replica-move candidates because the dev topology has no certified cold target host. RF1
supervises one no-HA member per role without a gateway. Catalog genesis stores one immutable
proof atomically with the first head and witness; the route seed advances independently of
immutable genesis and only from authenticated certified heads. The Kubernetes lane composes
stable DNS, PVCs, disruption budgets, shard and gateway StatefulSets, and a scale-zero learner
bootstrap template.

_Evidence:_ [E145](#evidence-145), [E197](#evidence-197)

**Development command — Yes**

vibedb cluster dev --replicas 1&#124;3 starts or resumes the same three-role topology. RF1 has
three single-voter role processes and no gateway. RF3 has nine retained members with distinct
NodeIDs across independent catalog, request-ledger, and data groups plus one gateway; it passes
generated authenticated split-only replica-control and hot-shard capacity manifests plus a
private route-seed path derived by appending `.route-seed` to the catalog path. vibedb-operator
bootstrap, render, and prepare provide crash-resumable test authority, deterministic Kubernetes
manifests, and idempotent ordinal preparation. The renderer is not a reconciliation watch-loop,
and Kubernetes DNS is discovery rather than leader or topology authority.

_Evidence:_ [E199](#evidence-199), [E200](#evidence-200), [E201](#evidence-201), [E202](#evidence-202)

**Qualification — Partial**

Tests prove canonical local-cluster resume, three independent apply roles and NodeIDs, canonical
replica-control generation, portable replica schema witnesses, ledger-only capacity, data-only
table publication, explicit RF1/RF3 validation, production-policy compatibility, child reaping,
distinct loopback endpoints, deterministic Kubernetes output, secure bootstrap recovery, and
injection rejection. One mandatory Linux gate drives authenticated durable pressure through the
zero-config process topology and requires a serving child split under hard resource bounds. A
separate no-skip three-worker Kind gate now requires stable DNS, ten retained PVC identities,
one acknowledged write, every RF3 and gateway ordinal rolling restart, exact terminal retry, row
visibility, and hard p99, maximum-latency, RSS, apparent-storage, and WAL bounds. The claim
remains Partial until these new gates pass CI. There is no retained prior-binary fixture or
negotiated mixed-format protocol, so no honest rolling-format compatibility gate can be
constructed yet; the Kubernetes lane also does not prove gateway HA, involuntary partitions,
cloud volumes, or production PKI lifecycle.

_Evidence:_ [E203](#evidence-203), [E204](#evidence-204), [E205](#evidence-205), [E206](#evidence-206), [E207](#evidence-207), [E208](#evidence-208), [E209](#evidence-209), [E210](#evidence-210), [E211](#evidence-211)


</details>

<details>
<summary><strong>Automatic Raft WAL retention</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

Checkpoint-bound WAL generation preparation, authenticated selection, publication, settlement,
and old-generation replacement exist.

_Evidence:_ [E212](#evidence-212), [E213](#evidence-213)

**Integrated — Yes**

Each RF3 runtime only schedules maintenance and takes its state transitions on its owner lane. A
worker runs the capture (the retention seal and the artifact scan), the candidate build, and the
publish, adopt, and settle sequence. While the seal or the settlement holds the SQL apply owner,
the lane does not enter apply: committed entries wait, proposals stay queued, and ticks, message
steps, and heartbeats continue. While the settlement owns the WAL store, Raft reads a frozen
view of the stable log and new persistence waits. A completion is accepted only if the lane's
term, leader, and applied cut still match the capture; otherwise the candidate is discarded and
the next cadence retries.

_Evidence:_ [E214](#evidence-214), [E215](#evidence-215), [E216](#evidence-216), [E217](#evidence-217)

**Development command — Yes**

serve-rf3 enables checkpoint-driven WAL generation maintenance on a fixed logical cadence and
settles an authenticated selecting generation before runtime adoption after restart.

_Evidence:_ [E218](#evidence-218), [E214](#evidence-214)

**Qualification — Partial**

Repeated generation, idle, restart, selected-generation recovery, and blocked-build progress
tests exist. In-process three-member tests hold the seal in its durability barrier and the
settlement inside the WAL store's activation fence for ten election timeouts and require no term
change; another transfers leadership during a held seal and requires the stale candidate to be
discarded and exactly one generation committed. Crash tests cover a settlement made durable but
not yet observed by the lane and a durable selection whose settlement failed; a worker panic is
a sticky Runtime failure. A mandatory external RF3 crash loop restarts every replica across
three cycles and enforces retained-WAL growth, retained/live ratio, waiter, RSS, descriptor,
p99, and maximum-latency bounds, and requires that the Raft term never advances outside the
injected kills. Qualification remains Partial because the external gate covers one fixed
three-voter crash-loop profile rather than exhaustive WAL or device fault cuts or mixed-build
upgrades.

_Evidence:_ [E219](#evidence-219), [E220](#evidence-220), [E221](#evidence-221), [E222](#evidence-222)


</details>

<details>
<summary><strong>Bounded online storage compaction</strong> — Primitive:Yes · Integrated:Yes · Command:No · Qualification:Partial</summary>

**Primitive — Yes**

The durable engine migrates one immutable generation through authenticated adaptive staging
extents, rebuilds exact indexes, and conditionally swaps the serving root without a separate
destination collection file. Before the swap it writes a durable retirement list naming every
extent the swap makes free (source graph with overflow chains, source exact index, replaced
catalog, sort runs, padding, chain links); retirement reads only that list, in batches the
pending retired-extent table can take, and frees the list and manifest in the root that clears
the manifest locator.

_Evidence:_ [E223](#evidence-223), [E224](#evidence-224)

**Integrated — Yes**

Collection lifecycle owns explicit crash resume, exact-root reopen, and source retirement. Each
retirement batch records an intent in the manifest before its root; open resolves it against the
selected root and its free set before journal replay, and a failure to record, publish, or adopt
a batch leaves a sticky failure until that reopen. Compaction is single-flight and rejects
checkpoint-group ownership. Checkpoint-group seeding cannot attach during an active compaction,
and reservation, growth, and retirement recheck ownership.

_Evidence:_ [E223](#evidence-223)

**Development command — No**

The public low-level durable API exposes explicit online compaction. The RF3 preparation and
serving commands do not select whole-file compaction as an automatic maintenance policy.

**Qualification — Partial**

Crash/reopen, opaque and overflow values, exact-index rebuild, multi-batch retirement (batches
capped small by a test-only knob) with writes between batches, a crash at every device commit of
compaction and retirement, retirement-intent failures and torn manifest slots, retirement that
waits out a pinning snapshot and resumes, stores of up to 9,000 rows compacted with 1,024- and
2,048-entry retired-extent tables, offline space accounting, hard
apparent/allocated/accounted-payload amplification, and foreground-write p99 gates exist. The
accounted device payload omits direct 4 KiB manifest-slot rewrites and is not exact physical
device write amplification. There is no checked-in RF3 compaction-under-load gate.

_Evidence:_ [E225](#evidence-225), [E226](#evidence-226), [E227](#evidence-227), [E228](#evidence-228), [E229](#evidence-229), [E230](#evidence-230), [E231](#evidence-231), [E232](#evidence-232), [E233](#evidence-233), [E234](#evidence-234)


</details>

<details>
<summary><strong>Live RF3 backup export</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

A canonical certificate binds the complete catalog inventory to exact per-group Raft cuts and
verified snapshot artifacts. The bounded repository streams operation-scoped drafts and
publishes the certificate last without a second artifact copy.

_Evidence:_ [E235](#evidence-235), [E236](#evidence-236), [E237](#evidence-237)

**Integrated — Yes**

The backup controller reads one immutable catalog inventory, resolves and rechecks each
authenticated group leader, obtains target-free linearizable exports, requires each cut's
ownership epoch, owned range, and schema generation to equal its catalog route and the catalog
generation and digest to be unchanged after collection (retrying a drifted collection from a
fresh inventory up to three times), persists the complete vector, and conditionally advances one
catalog-RF3 operation. Backup capability is independent of data, topology, membership, and
serving authority.

_Evidence:_ [E238](#evidence-238), [E239](#evidence-239), [E240](#evidence-240), [E241](#evidence-241)

**Development command — Yes**

vibedb cluster backup create --consistent requests one HLC timestamp. The shard refuses the cut
if it cannot prove the exported state matches that timestamp. vibedb-gateway serve can open a
bounded server-local repository and accepts exact canonical backup, backup_status, backup_list,
and backup_release requests under the backup capability; backup-repository list and release run
the same repository operations offline. Release renames the certificate to a deletion marker
before unlinking artifacts, and recovery completes an interrupted release. It rejects static
catalog, plaintext, relative paths, incomplete replica control, and missing backup authority.

_Evidence:_ [E55](#evidence-55), [E5](#evidence-5), [E242](#evidence-242), [E243](#evidence-243), [E244](#evidence-244), [E245](#evidence-245), [E246](#evidence-246)

**Qualification — Partial**

Canonical grammar, capability isolation, exact inventory, corruption, wrong-size/hash, partition
deadline, repository crash boundaries, partial-draft cleanup, external exit before certificate
publication, and no-second-copy collection tests exist. The deterministic exporter reports
logical artifact bytes separately from its two scans. Catalog-drift tests commit an ownership
transition during an export and prove the drifted collection is discarded and retried, a
persistent drift exhausts the bound by name with nothing published, and live exports from a real
two-group cluster match their catalog routes at rest; they use an in-process catalog fake rather
than a real split. Command-level tests drive backup_list and backup_release over a real
repository, including authority refusal, durability across reopen, and release while a restore
reads an opened artifact and holds its staging copy, plus the offline command and its
writer-lock refusal. By default, group cuts are taken one after another, so a multi-group
transaction committed during collection can be certified in some groups and not others; restore
refuses that only when it breaks a global index. There is no mandatory checked-in multi-process
foreground-load, leader-loss, retention-release, or restore-readback gate, so qualification
remains Partial.

_Evidence:_ [E247](#evidence-247), [E248](#evidence-248), [E249](#evidence-249), [E250](#evidence-250), [E251](#evidence-251), [E252](#evidence-252), [E253](#evidence-253), [E254](#evidence-254), [E255](#evidence-255), [E256](#evidence-256)


</details>

<details>
<summary><strong>Fresh-identity RF3 restore activation</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

Canonical restore operations bind complete certified backup inventories to fresh cryptographic
RF3 group, member, node, and store identities. Authority-free imports support exact singleton
and base-plus-global-index relation bundles. The sealed schema set binds every group schema,
fresh generation-one catalog, and exact policy. Catalog import discards all source rows and
installs only fresh head, witness, genesis, and restore-policy rows. Root witnesses and
activation permits bind the complete target set without copying source serving authority.

_Evidence:_ [E257](#evidence-257), [E258](#evidence-258), [E259](#evidence-259), [E260](#evidence-260), [E261](#evidence-261)

**Integrated — Yes**

Restore validates the source artifact against the source machine schema and independently
derives the fresh target machine manifest, rather than reusing the logical SQL digest. A bounded
source-verifying rehash computes unchanged row images under fresh validation profiles. The
catalog uses its fresh projection instead. Before it installs a group, opens a target-catalog
session, or publishes the witness, the gateway proves every ready global index of the sealed
target catalog equals the entries its base rows imply across all certified artifacts, refusing a
disagreement or an undeclared global-index relation by name; local exact indexes are rebuilt by
restored-row writes. The gateway then installs every exact group, publishes a one-time
target-catalog RF3 CAS witness through a narrowly fenced activation-only path, separately
observes it with ReadIndex, and installs the complete transient per-replica grant vector.
Dedicated restore_activate authority, authenticated current-incarnation binding, and immutable
restored-root fencing remain required after restart.

_Evidence:_ [E262](#evidence-262), [E263](#evidence-263), [E264](#evidence-264), [E265](#evidence-265), [E266](#evidence-266), [E267](#evidence-267), [E268](#evidence-268), [E269](#evidence-269), [E270](#evidence-270)

**Development command — Yes**

vibedb-operator restore-group constructs three exact non-serving roots from a supplied
authenticated operation, artifact, and canonical target-schema set. adopt-restore invokes
certified staged-WAL adoption and publishes the manifest last. serve-rf3 enforces immutable
restored-root fencing and authenticates transient grants. vibedb-gateway restore-activate
consumes one bounded canonical manifest, requires the sealed fresh target catalog, resumes the
complete root set, uses real target-catalog RF3 sessions, and installs every serving grant.
Operation assembly still uses explicit builder APIs, and production PKI provisioning is not
included.

_Evidence:_ [E271](#evidence-271), [E272](#evidence-272), [E55](#evidence-55), [E273](#evidence-273), [E274](#evidence-274)

**Qualification — Partial**

Tests cover fresh identity, canonical corruption refusal, complete-root certification, every
catalog and serving publication cut, exact schema and relation-manifest binding, source-catalog
sanitation, staged-WAL adoption, dedicated authorization, response-loss settlement, and
process-local grant fencing, cross-group global-index audit refusal of missing, orphan,
stale-locator, foreign-marker, and undeclared index state, and local exact-index rebuild. A
mandatory external process gate boots six real serve-rf3 processes for independent catalog and
base/global-index data groups, invokes the actual restore-activate command, proves pre-grant,
missing-marker, and inconsistent-global-index refusal, observes real target-catalog RF3
activation with ReadIndex, verifies fresh catalog and restored base/index data, preserves an
acknowledged write across leader SIGKILL, and requires re-observation and regrant after restart
under aggregate latency, RSS, storage, and WAL bounds. Certificates record the writing build's
wire and disk grammar identities, and restore refuses another build's backup by naming both
before reading any artifact; the process gate covers that refusal through the shipped CLI.
Qualification remains Partial because cross-build schema migration and production certificate
provisioning remain unsupported.

_Evidence:_ [E275](#evidence-275), [E276](#evidence-276), [E277](#evidence-277), [E278](#evidence-278), [E279](#evidence-279), [E280](#evidence-280), [E281](#evidence-281), [E282](#evidence-282), [E283](#evidence-283), [E284](#evidence-284), [E285](#evidence-285), [E286](#evidence-286)


</details>

<details>
<summary><strong>Raft linearizable and follower point reads</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

Leader reads use ReadIndex. Follower reads require explicit applied-position and serving fences.
Serving probes read a fixed-width durable authorization fence without acquiring collection
snapshots or scanning hidden rows. Successful reads preserve the admitted request fence at the
returned applied cut instead of taking a post-read probe.

_Evidence:_ [E287](#evidence-287), [E288](#evidence-288), [E289](#evidence-289), [E290](#evidence-290)

**Integrated — Yes**

Replicated table profiles bind a public table and one scalar string/number ordered placement key
to exact routes. The gateway follows leaders, refreshes a definitely stale catalog route once,
and can select a sufficiently applied follower for the explicit follower contract. Composite and
tenant-path placement keys remain absent.

_Evidence:_ [E291](#evidence-291), [E292](#evidence-292)

**Development command — Yes**

vibedb-gateway serves canonical point get requests through the authenticated RF3 native pool
when it consumes the replicated catalog. Linearizable reads use ReadIndex. Monotonic follower
reads require the exact RouteID and applied index. The point API never falls back to SQL;
replicated-catalog query uses a separate RF3 SELECT transport.

_Evidence:_ [E293](#evidence-293), [E294](#evidence-294)

**Qualification — Partial**

Command-boundary tests cover canonical decoding, typed results, authorization, no SQL fallback,
coalesced catalog refresh, follower selection, route mismatch, serving fences, successful-read
no-post-probe behavior, duplicate-release-safe aggregate response reservations, direct
zero-allocation response streaming, and blocked-client write timeout.
TestGatewayDurableRF3ExternalProcessRecovery issues public-gateway linearizable point reads
while one shard process is SIGSTOP-partitioned, requires two-voter leaders for all four groups,
verifies post-commit readback, and includes the reads in bounded failover and foreground p99
evidence. Qualification remains Partial because external follower-staleness latency and
exhaustive partition cuts remain absent.

_Evidence:_ [E295](#evidence-295), [E296](#evidence-296), [E297](#evidence-297), [E298](#evidence-298), [E24](#evidence-24)


</details>

<details>
<summary><strong>RF3 follower SQL reads and closed timestamps</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

ReadFollower takes a data-free leader barrier whose applied floor is at least the commit index
at invocation; any replica serves once it has applied that floor, with no clock assumption. A
group's closed timestamp is replicated state: each applied index publishes min(commit clock, the
smallest prepare timestamp of a prepared target, minus one logical tick), so every replica
closes the same timestamp at the same index and every write the group will publish at or below
it is already applied there. A ReadStale cut is admitted against the closure the serving replica
published at its applied index. An idle group's closure moves only when a stale read demands it:
the leader appends one clock tick, an entry carrying only its stamp. A replica whose group was
read as of a timestamp also keeps an in-memory before-image window and answers point reads
exactly at any T between the window floor and its closure. The as-of SQL path uses this window.

_Evidence:_ [E299](#evidence-299), [E38](#evidence-38), [E300](#evidence-300), [E301](#evidence-301), [E302](#evidence-302), [E303](#evidence-303), [E304](#evidence-304)

**Integrated — Yes**

gateway.Profile.ReadPolicy selects ReadFollower or ReadStale for read-only SQL. A ReadStale
execution mints one cut, now minus Profile.Staleness (default 3 s, minimum 700 ms: a 200 ms
apply allowance plus the 500 ms maximum HLC offset), shared by every target; a replica that has
not closed the cut, or a lagging follower, makes that target fall back to a leader-barrier read
that also has the leader append one clock tick. Writes, their internal reads, and transaction,
ledger, and recovery reads stay on the leader. Stale reads and the follower leg select a replica
by probes ordered by observed health (EWMA round trip, consecutive misses) and hedged after a
multiple of the member's EWMA; the selected replica still enforces the cut or applied floor.
Ordinary stale reads may include newer changes. Explicit AS OF SYSTEM TIME queries pin a
timestamp.

_Evidence:_ [E305](#evidence-305), [E306](#evidence-306), [E307](#evidence-307), [E308](#evidence-308), [E309](#evidence-309), [E310](#evidence-310)

**Development command — Yes**

serve-rf3 and serve-node close timestamps from each group's replicated state with no per-process
closed-timestamp clock or tracker, and bind one HLC per process to the native server, which the
embedded frontend mints ReadStale cuts from. PostgreSQL sessions select vibedb.read_policy =
'strong', 'follower', or 'stale' and vibedb.read_staleness for read-only statements outside
transaction blocks; backends without RF3 replicas refuse 'follower' and 'stale'.

_Evidence:_ [E311](#evidence-311), [E312](#evidence-312), [E313](#evidence-313), [E314](#evidence-314)

**Qualification — Partial**

In-process tests cover the barrier and applied floor, leader fallback, term-change retry, a
closure held below every prepared target and rebuilt on reopen, one closure per index on every
replica across a leader change, truncation and restart, clock ticks on demand, a partitioned old
leader that closes nothing newer, the step-1 history checker over reads at the closure (and its
catch of a closure without the prepared hold), the same checker over as-of reads through a
release committed below a later one and over random schedules with eviction and reopen (and its
catch of each injected window defect), allocation-free owner paths, the shipped read-clock
binding, and pgwire session settings. TestStaleReadRF3ProcessQualification runs both policies
through the shipped cluster dev binary over PostgreSQL wire with concurrent writers: every stale
result satisfies a client-side freshness oracle (rows acknowledged before send minus staleness
minus maximum offset are visible, no row not yet invoked is), follower-policy reads see their
own acknowledged writes, the frontend's /metrics counters prove follower serving, and the node
leading the table's group is SIGSTOPped and SIGCONTed before an exact final verification. While
it is frozen, replica selection (health-ordered probes hedged after a multiple of each member's
observed round trip) keeps reads that need no leader under 2 s (the attempt timeout is 5 s), and
stale reads whose cut no remaining replica closed take the leader-barrier fallback, which waits
for the election; no stale or follower read runs more than 3 s past the remaining replicas'
agreement on a new leader (the attempt timeout it would otherwise wait out is 5 s), because
leader reads whose hint names the frozen leader hedge to it; proposals are never aborted by that
watch, which the stale-read, hot-shard and scale gates assert from each gateway's /metrics.
Qualification remains Partial because no gate measures staleness, follower offload, or
clock-offset faults.

_Evidence:_ [E315](#evidence-315), [E316](#evidence-316), [E317](#evidence-317), [E318](#evidence-318), [E319](#evidence-319), [E320](#evidence-320), [E321](#evidence-321), [E322](#evidence-322), [E323](#evidence-323), [E81](#evidence-81), [E324](#evidence-324), [E325](#evidence-325), [E326](#evidence-326), [E327](#evidence-327), [E328](#evidence-328), [E329](#evidence-329), [E330](#evidence-330), [E331](#evidence-331), [E332](#evidence-332)


</details>

<details>
<summary><strong>Learner promotion, removal, and leader transfer</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

ConfChange, learner roles, durable promotion evidence, removal, and leader transfer exist in the
Raft runtime.

_Evidence:_ [E333](#evidence-333), [E334](#evidence-334)

**Integrated — Yes**

The durable move controller owns learner add, snapshot/catch-up waits, promotion, conditional
leader transfer, ownership publication, two catalog-drain fences, source removal, retirement,
grant finalization, and restart resume. Certified failures across independent groups are
admitted as one atomic catalog operation set before any learner action begins.

_Evidence:_ [E335](#evidence-335), [E336](#evidence-336), [E337](#evidence-337)

**Development command — Yes**

serve-rf3 exposes authenticated membership, observation, snapshot-source, ownership, and
retirement control. vibedb-gateway starts the resumable move controller when a strict
replica-control manifest is present.

_Evidence:_ [E55](#evidence-55), [E338](#evidence-338), [E5](#evidence-5)

**Qualification — Partial**

Deterministic action tests cover the complete ordered lifecycle and real hosts cover
authenticated transfer with continued apply. A mandatory Linux CI gate runs three physical
voters, one shared-listener cold target, and one checked-in gateway command across two
independent groups; it requires atomic move-set discovery, snapshot bootstrap, catch-up,
promotion, catalog publication, source removal, controller SIGKILL/restart, certified cleanup,
non-rejoin, and hard admission, p50/p99/max, network, storage, WAL, RSS, and cleanup bounds. The
claim remains Partial until that new gate passes CI; failure replacement correctly retains the
already-elected live leader, while planned live-source moves exercise conditional leader
transfer separately.

_Evidence:_ [E339](#evidence-339), [E340](#evidence-340), [E341](#evidence-341)


</details>

<details>
<summary><strong>Online snapshot artifact transfer</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

A bounded authenticated repository, resumable chunk protocol, descriptor identity, and artifact
verification exist.

_Evidence:_ [E342](#evidence-342), [E343](#evidence-343)

**Integrated — Yes**

Artifact production, authenticated transport, crash-safe empty-learner activation,
exact-incarnation adoption, Multi-Raft host addition, catch-up observation, and later promotion
are composed by the durable move controller.

_Evidence:_ [E344](#evidence-344), [E335](#evidence-335)

**Development command — Yes**

serve-rf3 exposes authenticated bounded, group-scoped source-control and snapshot-data
listeners. bootstrap-rf3 receives, verifies, installs, and resumes one or more cold learners
through one physical NodeID/control listener before reopening every installed group through the
ordinary serving command.

_Evidence:_ [E55](#evidence-55), [E345](#evidence-345), [E346](#evidence-346)

**Qualification — Partial**

Resume, disconnect, corruption, bounds, TLS rotation, activation-seam fault settlement,
post-Host-add rejection reopen, exact-incarnation retry, and chunk benchmarks exist. Target
artifacts use a crash-safe authenticated publish-to-delete transition after learner
certification. Completed source exports are released only after the durable target-install
witness. Abandoned stages require a canonical catalog-RF3 cancellation witness with the exact
operation, step, artifact, source owner epoch, expired lease revision, target incarnation, and
schema/replica generations. A bounded gateway scheduler routes that witness to the exact source,
and repository tests cover staged and published crash cuts, reopen, idempotent replay,
slow-transfer protection, byte ceilings, and retained-byte failure. A Linux-only external
multi-process gate now spans two group-scoped learner transfers over shared physical listeners,
atomic catalog admission, real catalog cancellation, authenticated source routing, repository
rename and unlink crash cuts, target/source/gateway restart, exact cleanup convergence, and hard
latency, RSS, network, WAL, and storage bounds. CI requires three unskipped passes;
qualification remains Partial until that gate passes there.

_Evidence:_ [E347](#evidence-347), [E348](#evidence-348), [E349](#evidence-349), [E350](#evidence-350), [E341](#evidence-341), [E351](#evidence-351), [E352](#evidence-352)


</details>

<details>
<summary><strong>Automatic split and replica-move execution</strong> — Primitive:Yes · Integrated:Yes · Command:Partial · Qualification:Partial</summary>

**Primitive — Yes**

Durable split intent, source capture, immutable artifact construction, tail translation,
ownership seal, child staging, RF3 readiness, catalog publication, retained pruning, move plans,
failure authorization, and replica-move execution exist. Child image and global-index placement
accumulators provide constant-size cut proofs without rescanning relations at cutover.

_Evidence:_ [E353](#evidence-353), [E354](#evidence-354), [E355](#evidence-355), [E356](#evidence-356), [E357](#evidence-357), [E335](#evidence-335)

**Integrated — Yes**

For the base-relation split path, the catalog RF3 journal and shard-local durable runtime
reconstruct source and child observations, exact action grants, plan admission, capture,
artifact, stage, tail, seal, activation, publication, and retained pruning. Pure planning
precedes catalog admission; the serving controller persists a pending preparation step before
remote child preparation and settles exact receipts before runtime admission. Restart reuses
committed intent and receipts without preparing activated or terminal operations again.
Global-index relations stored in the source shard follow the base relation through placement cut
validation, a split recipe bound to every relation that each replica rebuilds identically from
the plan intent, capture, artifacts, tail translation, child staging and seeded bundle
activation, and retained pruning; a plan, capture, or child stage whose recipe routes fewer
relations than the shard store owns is refused before any state moves. The replica-move path
composes failure evidence, candidate selection, membership grants, snapshot bootstrap, catch-up,
promotion, catalog drains, removal, and cleanup.

_Evidence:_ [E358](#evidence-358), [E359](#evidence-359), [E360](#evidence-360), [E361](#evidence-361), [E362](#evidence-362), [E363](#evidence-363), [E364](#evidence-364), [E365](#evidence-365), [E366](#evidence-366)

**Development command — Partial**

With a strict replica-control manifest, vibedb-gateway reconciles split operations and durable
replica moves, and the development path provides hot-split intake. serve-rf3 uses exact
per-group child registries and a durable process-wide admission bound. Child SQL preparation
supports authenticated base/local/global bundles and partial-schema restart; gateway
split_sources carries actual source SQL, local-index definitions, immutable placement, and exact
per-source templates with no fallback. A non-retained child of a root registered with
descendant_roots nested becomes a split source by derivation from its committed
split_origin.creation checkpoint, refused before admission when its creating operation is still
journaled, its schema generation advanced, a replica moved off its creation replicas, or its
lineage is deeper than eight; vibedb cluster dev sets the option on node-log clusters and
vibedb-shard registers an adopted child as a split source at adoption, so a table with local and
global indexes is launcher-qualified for a split, a split of its non-retained child, and a
restart. A finished split retires its capture on every replica with a replicated command and
closes its own sessions on the source, so the default table is launcher-qualified for a child
split, a restart, a second split of the retained root, and a split two levels down. A split's
catalog cursor carries a phase high-water mark the catalog never lets decrease; each pass
decides from the source member holding the split's progress before it writes, and a pass that
cannot act records only a barrier reason. The first artifact action pins the source evidence
owner; every later source observation and action uses it, and every pass asks the source leader
to hand leadership back to it. A split waits while its owner is down and cannot finish if the
owner is lost. Retained-source ownership fencing remains enforced. There is no general operator
split CLI.

_Evidence:_ [E367](#evidence-367), [E368](#evidence-368), [E369](#evidence-369), [E5](#evidence-5), [E370](#evidence-370), [E371](#evidence-371), [E372](#evidence-372), [E55](#evidence-55), [E373](#evidence-373), [E338](#evidence-338), [E374](#evidence-374)

**Qualification — Partial**

Internal crash matrices cover replicated-journal recovery, durable source capture and seal,
child stage and tail retry, publication-before-prune, and post-cutover ownership fencing. Tests
cover exact group registry selection and shared operation admission, quorum readiness, O(1)
child seal/activation, and constant-size global-index ownership proof. Committed-preparation
tests cover lost receipts, forged cursors, and restart after receipts before settlement. A
successor controller resumes at every step boundary of the real proof flow with no, an
outcome-unknown, or a settled wave and with the source read from the evidence holder, an
evidence-less leader, or the holder as follower, without regressing the cursor or journaling an
unroutable wave. Mandatory Linux process gates define split-under-load leader-kill, partition,
reopen, p99, RSS, storage, WAL, exact public-wire, and snapshot-payload requirements; current
failing or pending runs do not qualify the first serving split or repeated descendants. The
initial partition is one bounded scan, and crash recovery may audit the sealed image.
Qualification remains Partial until required unskipped Ubuntu runs pass. Range-scan routing
proof remains absent.

_Evidence:_ [E375](#evidence-375), [E376](#evidence-376), [E377](#evidence-377), [E378](#evidence-378), [E379](#evidence-379), [E380](#evidence-380), [E381](#evidence-381), [E382](#evidence-382), [E383](#evidence-383), [E384](#evidence-384), [E385](#evidence-385), [E386](#evidence-386), [E387](#evidence-387), [E388](#evidence-388), [E389](#evidence-389), [E390](#evidence-390), [E391](#evidence-391), [E392](#evidence-392), [E393](#evidence-393), [E394](#evidence-394), [E205](#evidence-205)


</details>

<details>
<summary><strong>Replicated catalog and distributed DDL</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

A dedicated RF3 catalog authority provides linearizable catalog heads, an atomic immutable
generation-one proof, sealed authenticated head receipts, crash-safe mutable route-seed staging
and promotion, and bounded resumable operation records. Exact schema rollout primitives prepare
immutable shard bundles, bind per-group receipts, authorize one catalog cut, activate it, drain
the prior generation, and support pre-activation abort.

_Evidence:_ [E395](#evidence-395), [E396](#evidence-396), [E397](#evidence-397), [E398](#evidence-398), [E399](#evidence-399)

**Integrated — Yes**

Route-seed control installation performs one attested catch-up read before serving. After
installation, every subsequent authenticated catalog read and publication crosses one
certified-head observer before holder exposure. Byte-identical heads avoid disk I/O; newer
exact-self-route heads and address-only catalog moves promote live. A changed catalog command
binding durably stages the candidate, opens a successor catalog session journal, completes the
durable predecessor-session handoff, and then promotes the seed live. Only local seed corruption
or durability uncertainty seals authority and requires quiescence plus old-session Retire,
Release, journal destruction, and candidate promotion before restart. Catalog publication,
topology journals, schema rollout records, shard installers, and authenticated control services
retain exact catalog, group, relation-manifest, and contract digests.

_Evidence:_ [E400](#evidence-400), [E401](#evidence-401), [E30](#evidence-30), [E402](#evidence-402), [E403](#evidence-403), [E55](#evidence-55), [E404](#evidence-404)

**Development command — Yes**

Replicated gateway mode requires an immutable -catalog genesis and a distinct private
-catalog-route-seed. A certified catalog self-route change, including a catalog replica move
during scaling, rolls the route seed and catalog session live without a restart. If the local
seed is corrupt or its durability is uncertain, runServe drains public and control users,
settles the old native session, and exits with the typed restart-required error for supervisor
restart; startup resumes every pending/journal crash cut. vibedb cluster dev automatically
derives the private route-seed path by appending `.route-seed` to the catalog path. serve-rf3
installs the authenticated schema control service. Startup authenticates an exact committed
source N+1 transition, opens only a fenced recovery handle, settles local catalog publication,
closes the source, and opens the target before runtime adoption. The experimental schema-rollout
command conditionally publishes one exact catalog successor; it is not a general SQL DDL
endpoint or a completed repeated-rollout lifecycle.

_Evidence:_ [E405](#evidence-405), [E406](#evidence-406), [E5](#evidence-5), [E407](#evidence-407), [E145](#evidence-145), [E55](#evidence-55), [E408](#evidence-408), [E404](#evidence-404)

**Qualification — Partial**

Catalog tests cover quorum publication, leader loss, sealed-receipt rejection, same-route live
promotion, self-route-change staging, live binding handoff, address-only advance,
preauthorized-mutator refusal, path aliasing, near-maximum heads, and startup recovery. The
external durable RF3 gate adds distinct gateway route seeds and catalog-voter failure. Initial
route helpers distinguish logical SQL and exact machine manifests. Schema tests cover
activation, restart, pre-activation abort, mixed-old/new refusal, authenticated control,
installer reopen, command-plan validation, and leader-loss recovery. Directory publication and
retry sync fixes are implemented; local normal and race tests cover exact committed-source
recovery and settlement before runtime adoption, while the physical Linux startup gate remains
unqualified. The schema digest caller audit, post-drain replacement of write-once rollout
artifacts, and trusted retained-identity rollover for repeated DDL remain incomplete. The
seamless scale-in/out process gate moves catalog voters onto newly joined nodes while surviving
frontends keep serving, then cold-restarts every catalog voter. No rolling mixed-build or SQL
DDL rollback gate exists.

_Evidence:_ [E409](#evidence-409), [E410](#evidence-410), [E411](#evidence-411), [E412](#evidence-412), [E413](#evidence-413), [E414](#evidence-414), [E415](#evidence-415), [E416](#evidence-416), [E417](#evidence-417), [E418](#evidence-418), [E419](#evidence-419), [E24](#evidence-24), [E420](#evidence-420), [E421](#evidence-421), [E422](#evidence-422), [E423](#evidence-423), [E424](#evidence-424)


</details>

<details>
<summary><strong>Hot-shard detection and rebalancing</strong> — Primitive:Yes · Integrated:Yes · Command:Partial · Qualification:Partial</summary>

**Primitive — Yes**

Bounded pressure selection, failure-domain placement, split planning, and replica-move selection
exist.

_Evidence:_ [E425](#evidence-425), [E426](#evidence-426)

**Integrated — Yes**

Routed requests feed bounded per-allocation recorders. A collector publishes canonical pressure
cuts through catalog RF3. A clockless controller qualifies sustained pressure and admits one
split or replica move per pressure cut to the existing operation journals; a hot source that was
not selected keeps its evidence for a later cut. A source whose load sits in one bucket is
reported unsplittable, no action is admitted for it, and its move nomination backs off to
power-of-two streak lengths.

_Evidence:_ [E427](#evidence-427), [E74](#evidence-74), [E428](#evidence-428)

**Development command — Partial**

With -hot-shard-capacity and an authenticated replica-control manifest, vibedb-gateway records
routed pressure, publishes canonical catalog-RF3 cuts, and submits idempotent split or certified
replica-move work. Exact source SQL, local indexes, immutable placement, and separate
logical/machine schema digests support schema-bundle preparation. Serving startup restores
certified adopted groups from a bounded live inventory. Catalog admission precedes remote
preparation and local tests cover exact source/catalog fences; repeated descendant and
global-index splits run only in-process, and catalog-derived split-child sources have no process
gate. The gateway /metrics exports vibedb_hot_shard_unsplittable_sources and
vibedb_hot_shard_unsplittable_windows_total. External split and restart qualification is still
required.

_Evidence:_ [E429](#evidence-429), [E430](#evidence-430), [E431](#evidence-431), [E5](#evidence-5), [E145](#evidence-145)

**Qualification — Partial**

Deterministic tests cover sustained-hotness qualification, logical cooldown, clock-skew refusal,
failure domains, capacity and retained-memory bounds, zero-allocation foreground intake, and
byte-identical outcome-unknown retry. Mandatory Linux external-process gates drive real
multi-table and global-index mutations through the checked-in gateway command into catalog-RF3
pressure, one automatic certified replica move across leader loss, response partition, and
process reopen, and one zero-config terminal split. They enforce hard p99, RSS,
allocated-storage, WAL-allocation, request-count, exact public client request/response
wire-byte, and snapshot-payload-byte ceilings; they do not measure total network traffic.
Qualification remains Partial until the mandatory unskipped Ubuntu evidence is recorded.

_Evidence:_ [E432](#evidence-432), [E433](#evidence-433), [E434](#evidence-434), [E435](#evidence-435), [E436](#evidence-436), [E437](#evidence-437), [E394](#evidence-394), [E205](#evidence-205)


</details>

<details>
<summary><strong>Shared node log persistence</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

One node store owns device-level Raft persistence for every group on a physical node. A bounded
submission sequencer admits immutable per-group Ready submissions and persists them in
authenticated waves with one data sync per wave; each group keeps its own log identity,
incarnation, commit position, and applied state.

_Evidence:_ [E438](#evidence-438), [E439](#evidence-439), [E440](#evidence-440)

**Integrated — Yes**

The pipelined Raft runtime persists through a node-log group view. A sync error poisons the
handle and reopen recovers it; an exact wave retry is a no-op. One node-wide checkpoint
coordinator captures application checkpoints and reclaims retired segments.

_Evidence:_ [E441](#evidence-441), [E442](#evidence-442)

**Development command — Yes**

serve-node and serve-rf3 open the shared node log when the manifest has a node_log section; the
physical-node development topology always uses it.

_Evidence:_ [E443](#evidence-443), [E145](#evidence-145)

**Qualification — Partial**

Library tests cover wave fusion and ordering, durable commit hints, entry caches,
descriptor-catalog checkpoints, crash cuts, and snapshot registration. The fused-node RF3
process gate runs three and six physical nodes with SIGKILL and reopen. Physical WAL tears,
exhaustive device fault cuts, and mixed-build upgrades are not qualified.

_Evidence:_ [E444](#evidence-444), [E445](#evidence-445), [E446](#evidence-446)


</details>

<details>
<summary><strong>Seamless physical-node scale-out and scale-in</strong> — Primitive:Yes · Integrated:Yes · Command:Partial · Qualification:Partial</summary>

**Primitive — Yes**

Catalog node records carry a joining, active, draining, and decommissioned lifecycle. Scaling
intents, group enrollment intents, and node directory cuts advance by compare-and-swap with
deterministic operation IDs and durable blockers.

_Evidence:_ [E447](#evidence-447), [E448](#evidence-448), [E449](#evidence-449)

**Integrated — Yes**

The designated controller frontend enrolls empty nodes, plans replica moves over the complete
route inventory including catalog, request-ledger, internal, and application groups, drains
retiring nodes, and records safe-to-stop only after a fresh, complete reference scan. A join or
rebalance completes when the only remaining moves would put two replicas of a group on one node
or in one failure domain, and its status counts the replicas left in place; a decommission in
that topology stays blocked.

_Evidence:_ [E450](#evidence-450), [E451](#evidence-451), [E452](#evidence-452), [E453](#evidence-453)

**Development command — Partial**

vibedb cluster nodes, join, rebalance, decommission, and status drive durable operations through
an authenticated frontend. No shipped command creates the operator credential, the empty-node
preparation manifest, or the public node descriptor.

_Evidence:_ [E454](#evidence-454)

**Qualification — Partial**

A Linux process gate runs three physical 3-to-4-to-3 waves with open-loop SQL and native
traffic, controller and target restarts, exact acknowledgement conservation, forced migration
pacing, and a cold restart of every catalog voter. It uses a named shared-runner performance
profile. It covers one fixture topology; larger clusters and other device classes are not
qualified.

_Evidence:_ [E455](#evidence-455)


</details>

<details>
<summary><strong>Frontend drain on node retirement</strong> — Primitive:Yes · Integrated:Yes · Command:Yes · Qualification:Partial</summary>

**Primitive — Yes**

Frontend drain records move through prepared, enforcing, and retired states bound to the node
record, service fence, and session revision. Prepared acknowledgement cuts bind the receiver
roster, source identity, and digest.

_Evidence:_ [E456](#evidence-456), [E457](#evidence-457)

**Integrated — Yes**

Decommission closes public native and PostgreSQL admission while control listeners and accepted
sessions keep running. The catalog publishes a continuation grant for sockets accepted before
the fence, and each receiver installs it only after the complete committed service cut. The
drain record and node directory advance together.

_Evidence:_ [E458](#evidence-458), [E459](#evidence-459), [E460](#evidence-460)

**Development command — Yes**

vibedb cluster decommission drains the retiring node's embedded frontend. There is no timeout or
forced close: safe_to_stop stays false while a client connection to that frontend remains open.

_Evidence:_ [E454](#evidence-454), [E461](#evidence-461)

**Qualification — Partial**

Tests keep accepted native and PostgreSQL sessions across the drain, close admission before
listener accept after restart, and reject stale rosters and catalogs. The seamless scale process
gate keeps a retiring-frontend session open, requires safe_to_stop to stay false until it
disconnects, and verifies surviving sessions. No external gate covers a client that never
disconnects.

_Evidence:_ [E462](#evidence-462), [E463](#evidence-463), [E455](#evidence-455)


</details>

<details>
<summary><strong>Node migration budget and pressure feedback</strong> — Primitive:Yes · Integrated:Yes · Command:Partial · Qualification:Partial</summary>

**Primitive — Yes**

One per-process budget bounds concurrent heavyweight phases, transient chunk workspace, and CPU,
disk, and network rates. A pressure controller halves rates on backpressure, pauses new
heavyweight phases under sustained severe pressure, and restores rates additively. Go scheduler
latency is a separate CPU-contention signal that downshifts but never pauses.

_Evidence:_ [E464](#evidence-464), [E465](#evidence-465), [E466](#evidence-466)

**Integrated — Yes**

Every snapshot source and target transfer on a physical node draws from the same budget. On the
node-log lane, a sampler reads submission backpressure, queue depth, and ready-queue wait every
250 ms.

_Evidence:_ [E467](#evidence-467)

**Development command — Partial**

Physical nodes that use the shared node log apply pressure feedback. Per-group WAL processes use
static budget rates.

_Evidence:_ [E467](#evidence-467)

**Qualification — Partial**

Tests cover shared permits, bounded bursts, cancellation, directional buffer credits,
hysteresis, pause and recovery, and scheduler-latency downshift. The seamless scale process gate
requires observed pacing during migration. The default rates are not tuned for a particular
device class.

_Evidence:_ [E468](#evidence-468), [E469](#evidence-469), [E455](#evidence-455)


</details>

## Evidence index

Evidence is deduplicated across features. Links point to source or executable tests in this
repository.

<details>
<summary>469 unique source and test references</summary>

1. <a id="evidence-1"></a>[gateway/catalog.go](../gateway/catalog.go) — `Snapshot`
2. <a id="evidence-2"></a>[gateway/executor.go](../gateway/executor.go) — `Executor`
3. <a id="evidence-3"></a>[gateway/e2e_test.go](../gateway/e2e_test.go) — `TestE2EFanoutShapes`
4. <a id="evidence-4"></a>[shardservice/server.go](../shardservice/server.go) — `Server`
5. <a id="evidence-5"></a>[internal/gatewayruntime/standalone_flags.go](../internal/gatewayruntime/standalone_flags.go) — `runServe`
6. <a id="evidence-6"></a>[cmd/vibedb-shard/main.go](../cmd/vibedb-shard/main.go) — `runServe`
7. <a id="evidence-7"></a>[gateway/executor_test.go](../gateway/executor_test.go) — `TestExecutorFailClosedOnShardError`
8. <a id="evidence-8"></a>[internal/servicetls/server.go](../internal/servicetls/server.go) — `Server`
9. <a id="evidence-9"></a>[internal/serviceauthz/policy.go](../internal/serviceauthz/policy.go) — `Policy`
10. <a id="evidence-10"></a>[gateway/client_tls.go](../gateway/client_tls.go) — `ServeAuthorizedClients`
11. <a id="evidence-11"></a>[shardservice/server.go](../shardservice/server.go) — `ServeAuthorizedConn`
12. <a id="evidence-12"></a>[cmd/vibedb-shard/serve_rf3.go](../cmd/vibedb-shard/serve_rf3.go) — `runServeRF3`
13. <a id="evidence-13"></a>[internal/servicetls/reload.go](../internal/servicetls/reload.go) — `NewCredentialReloader`
14. <a id="evidence-14"></a>[cmd/vibedb-shard/serve_rf3.go](../cmd/vibedb-shard/serve_rf3.go) — `newRF3CredentialReloader`
15. <a id="evidence-15"></a>[internal/gatewayruntime/runtime_open.go](../internal/gatewayruntime/runtime_open.go) — `newGatewayCredentialReloader`
16. <a id="evidence-16"></a>[internal/serviceauthz/sql_test.go](../internal/serviceauthz/sql_test.go) — `TestSQLCapabilityRequiresCompleteParsedSemantics`
17. <a id="evidence-17"></a>[gateway/client_tls_test.go](../gateway/client_tls_test.go) — `TestClientTLSAuthenticatesAuthorizesRotatesAndSeparatesALPN`
18. <a id="evidence-18"></a>[gateway/client_tls_qualification_test.go](../gateway/client_tls_qualification_test.go) — `TestAuthorizedClientTLSNetworkChaosAndThroughputGate`
19. <a id="evidence-19"></a>[gateway/client_tls_qualification_test.go](../gateway/client_tls_qualification_test.go) — `BenchmarkAuthorizedClientTLSRequest`
20. <a id="evidence-20"></a>[gateway/shard_tls_qualification_test.go](../gateway/shard_tls_qualification_test.go) — `TestAuthenticatedShardBoundaryRotationAndConfusedDeputyFault`
21. <a id="evidence-21"></a>[gateway/shard_tls_qualification_test.go](../gateway/shard_tls_qualification_test.go) — `TestAuthenticatedGatewayShardHotAuthorizationAllocationFree`
22. <a id="evidence-22"></a>[gateway/shard_tls_qualification_test.go](../gateway/shard_tls_qualification_test.go) — `BenchmarkAuthenticatedGatewayShardStream`
23. <a id="evidence-23"></a>[gateway/shard_tls_process_qualification_test.go](../gateway/shard_tls_process_qualification_test.go) — `TestAuthenticatedGatewayShardProcessPartitionRotationAndDeputyFaults`
24. <a id="evidence-24"></a>[internal/gatewayruntime/durable_rf3_external_process_test.go](../internal/gatewayruntime/durable_rf3_external_process_test.go) — `TestGatewayDurableRF3ExternalProcessRecovery`
25. <a id="evidence-25"></a>[shardservice/authorization_test.go](../shardservice/authorization_test.go) — `TestShardAuthorizationRejectsConfusedDeputyAndSeparatesRoles`
26. <a id="evidence-26"></a>[internal/servicetls/reload_test.go](../internal/servicetls/reload_test.go) — `TestCredentialReloaderRenewsLiveEndpointsAllOrNothing`
27. <a id="evidence-27"></a>[gateway/read_snapshot.go](../gateway/read_snapshot.go) — `snapshotFanout`
28. <a id="evidence-28"></a>[gateway/replicated_sql_read.go](../gateway/replicated_sql_read.go) — `ReadSQLBatch`
29. <a id="evidence-29"></a>[gateway/replicated_query.go](../gateway/replicated_query.go) — `ReplicatedSQLTransport`
30. <a id="evidence-30"></a>[internal/gatewayruntime/serve.go](../internal/gatewayruntime/serve.go) — `newReplicatedCatalogGateway`
31. <a id="evidence-31"></a>[gateway/replicated_query.go](../gateway/replicated_query.go) — `QuerySQL`
32. <a id="evidence-32"></a>[internal/gatewayruntime/data_sql_batch.go](../internal/gatewayruntime/data_sql_batch.go) — `buildNativeSQLBatchReadRequest`
33. <a id="evidence-33"></a>[shardservice/read_fence_test.go](../shardservice/read_fence_test.go) — `TestReadFenceLeaseExpiresAndWakesWriter`
34. <a id="evidence-34"></a>[gateway/replicated_query_test.go](../gateway/replicated_query_test.go) — `TestRF3SQLReusesTargetingScatterGlobalOrderAndAggregate`
35. <a id="evidence-35"></a>[internal/gatewayruntime/data_sql_batch_test.go](../internal/gatewayruntime/data_sql_batch_test.go) — `TestReadBatchWireSixtyFiveGroupsIsBoundedAndUncapped`
36. <a id="evidence-36"></a>[internal/gatewayruntime/data_sql_batch_test.go](../internal/gatewayruntime/data_sql_batch_test.go) — `TestReadBatchWireExactByteBoundAndIntentNeverReturnPartialValues`
37. <a id="evidence-37"></a>[internal/gatewayruntime/read_batch_rf3_external_process_test.go](../internal/gatewayruntime/read_batch_rf3_external_process_test.go) — `TestGatewayReadBatchRF3ExternalProcessChaos`
38. <a id="evidence-38"></a>[internal/replicatedstate/as_of_read.go](../internal/replicatedstate/as_of_read.go) — `DataReadCutAsOfInto`
39. <a id="evidence-39"></a>[gateway/as_of.go](../gateway/as_of.go) — `applyAsOfSystemTime`
40. <a id="evidence-40"></a>[shardservice/replicated_query_as_of.go](../shardservice/replicated_query_as_of.go) — `executeFencedSQLBudgetAsOf`
41. <a id="evidence-41"></a>[gateway/as_of_test.go](../gateway/as_of_test.go) — `TestAsOfSystemTimePropagatesSingleReadCutAcrossMultiGroupJoin`
42. <a id="evidence-42"></a>[shardservice/replicated_as_of_test.go](../shardservice/replicated_as_of_test.go) — `TestReplicatedServerRF3FollowerAsOfHistoricalSnapshot`
43. <a id="evidence-43"></a>[internal/snapshotmodel/model.go](../internal/snapshotmodel/model.go) — `Run`
44. <a id="evidence-44"></a>[internal/histcheck/check.go](../internal/histcheck/check.go) — `CheckHistory`
45. <a id="evidence-45"></a>[internal/snapshotmodel/model_test.go](../internal/snapshotmodel/model_test.go) — `TestModelSweepPassesChecker`
46. <a id="evidence-46"></a>[internal/snapshotmodel/strict_test.go](../internal/snapshotmodel/strict_test.go) — `TestStrictOrderIsExactUnderChaos`
47. <a id="evidence-47"></a>[internal/snapshotmodel/model_test.go](../internal/snapshotmodel/model_test.go) — `TestMutationsAreCaught`
48. <a id="evidence-48"></a>[internal/raftservice/snapshot_history_rf3_test.go](../internal/raftservice/snapshot_history_rf3_test.go) — `TestRF3CrossGroupReadBatchFracturesADurableWrite`
49. <a id="evidence-49"></a>[internal/raftservice/progress_metrics.go](../internal/raftservice/progress_metrics.go) — `ProgressMetrics`
50. <a id="evidence-50"></a>[internal/servicemetrics/service.go](../internal/servicemetrics/service.go) — `StageMetricsSnapshot`
51. <a id="evidence-51"></a>[internal/servicemetrics/service.go](../internal/servicemetrics/service.go) — `Service`
52. <a id="evidence-52"></a>[gateway/distributed_metrics.go](../gateway/distributed_metrics.go) — `DistributedMetrics`
53. <a id="evidence-53"></a>[gateway/distributed_metrics.go](../gateway/distributed_metrics.go) — `DistributedMetricsAggregate`
54. <a id="evidence-54"></a>[internal/gatewayruntime/controller_metrics.go](../internal/gatewayruntime/controller_metrics.go) — `gatewayControllerMetrics`
55. <a id="evidence-55"></a>[cmd/vibedb-shard/serve_rf3.go](../cmd/vibedb-shard/serve_rf3.go) — `servePreparedRF3`
56. <a id="evidence-56"></a>[cmd/vibedb-shard/rf3_metrics.go](../cmd/vibedb-shard/rf3_metrics.go) — `rf3MetricsProvider`
57. <a id="evidence-57"></a>[internal/gatewayruntime/serve_metrics.go](../internal/gatewayruntime/serve_metrics.go) — `writeGatewayDistributedMetrics`
58. <a id="evidence-58"></a>[internal/gatewayruntime/serve_metrics.go](../internal/gatewayruntime/serve_metrics.go) — `writeGatewayControllerMetrics`
59. <a id="evidence-59"></a>[internal/servicemetrics/service.go](../internal/servicemetrics/service.go) — `Serve`
60. <a id="evidence-60"></a>[internal/raftservice/progress_metrics_test.go](../internal/raftservice/progress_metrics_test.go) — `TestProgressMetricsCountsExistingOwnerSeamsExactly`
61. <a id="evidence-61"></a>[internal/servicemetrics/service_test.go](../internal/servicemetrics/service_test.go) — `TestMetricsNodeStageSnapshotIsAuthenticatedAndCanonical`
62. <a id="evidence-62"></a>[gateway/distributed_metrics_test.go](../gateway/distributed_metrics_test.go) — `TestDistributedMetricsAuthenticatedExactGroupRefresh`
63. <a id="evidence-63"></a>[gateway/distributed_metrics_test.go](../gateway/distributed_metrics_test.go) — `TestDistributedMetricsSnapshotIntoDoesNotAllocate`
64. <a id="evidence-64"></a>[internal/gatewayruntime/controller_metrics_test.go](../internal/gatewayruntime/controller_metrics_test.go) — `TestGatewayControllerMetricsObserveActualPasses`
65. <a id="evidence-65"></a>[internal/raftservice/progress_metrics_test.go](../internal/raftservice/progress_metrics_test.go) — `TestProgressMetricsObserveDoesNotAllocate`
66. <a id="evidence-66"></a>[internal/servicemetrics/service_test.go](../internal/servicemetrics/service_test.go) — `TestMetricsResponseCodecDoesNotAllocate`
67. <a id="evidence-67"></a>[internal/gatewayruntime/controller_metrics_test.go](../internal/gatewayruntime/controller_metrics_test.go) — `TestGatewayControllerMetricsSnapshotDoesNotAllocate`
68. <a id="evidence-68"></a>[internal/gatewayruntime/serve_metrics_test.go](../internal/gatewayruntime/serve_metrics_test.go) — `TestWriteGatewayMetricsDoesNotAllocate`
69. <a id="evidence-69"></a>[internal/raftmodel/config.go](../internal/raftmodel/config.go) — `NewConfig`
70. <a id="evidence-70"></a>[internal/executionpin/command.go](../internal/executionpin/command.go) — `Command`
71. <a id="evidence-71"></a>[internal/distributedtxn/journal.go](../internal/distributedtxn/journal.go) — `Journal`
72. <a id="evidence-72"></a>[gateway/recovery.go](../gateway/recovery.go) — `recoverCoordinator`
73. <a id="evidence-73"></a>[gateway/replicated_request_execution_context.go](../gateway/replicated_request_execution_context.go) — `BuildDurableRequestExecutionPinBinding`
74. <a id="evidence-74"></a>[internal/hotshard/controller.go](../internal/hotshard/controller.go) — `Controller`
75. <a id="evidence-75"></a>[internal/gatewayruntime/serve.go](../internal/gatewayruntime/serve.go) — `execRequest`
76. <a id="evidence-76"></a>[internal/rafttransport/identity.go](../internal/rafttransport/identity.go) — `PeerTLS`
77. <a id="evidence-77"></a>[internal/controllerlease/lease.go](../internal/controllerlease/lease.go) — `IsExpired`
78. <a id="evidence-78"></a>[internal/raftmodel/entry_stamp.go](../internal/raftmodel/entry_stamp.go) — `NextCommitClock`
79. <a id="evidence-79"></a>[cmd/vibedb-shard/entry_clock.go](../cmd/vibedb-shard/entry_clock.go) — `newRF3EntryClock`
80. <a id="evidence-80"></a>[internal/rafttransport/clock_fault_matrix_test.go](../internal/rafttransport/clock_fault_matrix_test.go) — `TestPeerTLSIndependentUTCStepMatrix`
81. <a id="evidence-81"></a>[internal/multiraft/host_commit_clock_real_test.go](../internal/multiraft/host_commit_clock_real_test.go) — `TestThreeRealHostsCommitClockAcrossLeaderChangeSkewTruncationAndRestart`
82. <a id="evidence-82"></a>[gateway/recovery_test.go](../gateway/recovery_test.go) — `TestRecoveryManifestMissingPageRequiresLogicalPulsesAcrossRestart`
83. <a id="evidence-83"></a>[internal/raftservice/owner_rf3_multigroup_transaction_test.go](../internal/raftservice/owner_rf3_multigroup_transaction_test.go) — `TestTwoRealRF3GroupsExecuteFusedTwoTargetTransactionAcrossLeaderIsolation`
84. <a id="evidence-84"></a>[internal/raftservice/process_rf3_test.go](../internal/raftservice/process_rf3_test.go) — `TestRF3NativeServingThreeProcessRecoveryEvidence`
85. <a id="evidence-85"></a>[cmd/vibedb-shard/serve_rf3_fault_process_test.go](../cmd/vibedb-shard/serve_rf3_fault_process_test.go) — `TestServeRF3ShippedFaultHarness`
86. <a id="evidence-86"></a>[internal/distributedtxn/manifest.go](../internal/distributedtxn/manifest.go) — `ManifestBuilder`
87. <a id="evidence-87"></a>[gateway/transaction.go](../gateway/transaction.go) — `executeTransaction`
88. <a id="evidence-88"></a>[gateway/transaction_manifest.go](../gateway/transaction_manifest.go) — `stageTransactionCoordinator`
89. <a id="evidence-89"></a>[gateway/recovery.go](../gateway/recovery.go) — `recoverManifestCoordinator`
90. <a id="evidence-90"></a>[gateway/executor.go](../gateway/executor.go) — `Exec`
91. <a id="evidence-91"></a>[internal/gatewayruntime/serve_test.go](../internal/gatewayruntime/serve_test.go) — `TestServeGatewayStaticWriteSurface`
92. <a id="evidence-92"></a>[internal/distributedtxn/journal.go](../internal/distributedtxn/journal.go) — `PulseCoordinator`
93. <a id="evidence-93"></a>[internal/distributedtxn/journal_compact.go](../internal/distributedtxn/journal_compact.go) — `compactedBytesLocked`
94. <a id="evidence-94"></a>[gateway/segmented_e2e_test.go](../gateway/segmented_e2e_test.go) — `TestSegmentedExecBatchAcross65RealShardServers`
95. <a id="evidence-95"></a>[gateway/segmented_e2e_test.go](../gateway/segmented_e2e_test.go) — `TestSegmentedCoordinatorResponseLossAndRestartBoundaries`
96. <a id="evidence-96"></a>[internal/distributedtxn/replicated_codec.go](../internal/distributedtxn/replicated_codec.go) — `ReplicatedOperation`
97. <a id="evidence-97"></a>[internal/replicatedstate/transaction_apply.go](../internal/replicatedstate/transaction_apply.go) — `planCoordinatorBeginPrepare`
98. <a id="evidence-98"></a>[gateway/replicated_sql_transaction.go](../gateway/replicated_sql_transaction.go) — `planReplicatedSQLTransaction`
99. <a id="evidence-99"></a>[gateway/replicated_request_transaction_runner.go](../gateway/replicated_request_transaction_runner.go) — `DurableRequestDistributedRunner`
100. <a id="evidence-100"></a>[gateway/replicated_request_lifecycle_runner.go](../gateway/replicated_request_lifecycle_runner.go) — `RunWave`
101. <a id="evidence-101"></a>[gateway/replicated_transaction_protocol.go](../gateway/replicated_transaction_protocol.go) — `replicatedTransactionCommandEncoder`
102. <a id="evidence-102"></a>[gateway/durable_sql_request_executor.go](../gateway/durable_sql_request_executor.go) — `Execute`
103. <a id="evidence-103"></a>[internal/gatewayruntime/durable_request_adapter.go](../internal/gatewayruntime/durable_request_adapter.go) — `ExecBatch`
104. <a id="evidence-104"></a>[gateway/replicated_sql_transaction_test.go](../gateway/replicated_sql_transaction_test.go) — `TestReplicatedSQLFlatInsertUsesCanonicalRuntimeDocuments`
105. <a id="evidence-105"></a>[gateway/replicated_sql_transaction_test.go](../gateway/replicated_sql_transaction_test.go) — `TestReplicatedSQLFlatInsertRoutesAcrossDataShards`
106. <a id="evidence-106"></a>[gateway/replicated_sql_transaction_test.go](../gateway/replicated_sql_transaction_test.go) — `TestReplicatedSQLComputedUpdateRetainsCanonicalExactCAS`
107. <a id="evidence-107"></a>[gateway/replicated_sql_transaction_test.go](../gateway/replicated_sql_transaction_test.go) — `TestReplicatedSQLComputedPostimageIsOwnedByDurableLogicalProgram`
108. <a id="evidence-108"></a>[gateway/durable_sql_request_executor_test.go](../gateway/durable_sql_request_executor_test.go) — `TestDurableSQLComputedUpdateRetryRecoversRetainedProgramAfterReevaluationError`
109. <a id="evidence-109"></a>[internal/replication/transaction_perf_contract_test.go](../internal/replication/transaction_perf_contract_test.go) — `TestReplicatedTransactionEncodedSchedulePerformanceTargets`
110. <a id="evidence-110"></a>[internal/raftservice/owner_rf3_request_ledger_test.go](../internal/raftservice/owner_rf3_request_ledger_test.go) — `TestTwoGatewayDurableSQLRF3RecoversTerminalAndAckAcrossLeaderPartitions`
111. <a id="evidence-111"></a>[gateway/replicated_request_ledger_fault_test.go](../gateway/replicated_request_ledger_fault_test.go) — `TestDurableRequestReplacementRecoversEveryReplicatedBoundary`
112. <a id="evidence-112"></a>[internal/replicatedstate/transaction_recovery_read.go](../internal/replicatedstate/transaction_recovery_read.go) — `TransactionRecoveryReadInto`
113. <a id="evidence-113"></a>[internal/replicatedstate/transaction_recovery_read.go](../internal/replicatedstate/transaction_recovery_read.go) — `TransactionRecoveryReadRequest`
114. <a id="evidence-114"></a>[internal/replicatedstate/execution_pin_read.go](../internal/replicatedstate/execution_pin_read.go) — `ScanActiveExecutionPins`
115. <a id="evidence-115"></a>[internal/replicatedstate/request_ledger_open_scan.go](../internal/replicatedstate/request_ledger_open_scan.go) — `ScanOpenRequestHeads`
116. <a id="evidence-116"></a>[gateway/replicated_transaction_recovery.go](../gateway/replicated_transaction_recovery.go) — `ReadTransactionRecovery`
117. <a id="evidence-117"></a>[gateway/replicated_request_transaction_runner.go](../gateway/replicated_request_transaction_runner.go) — `recoverManifestDescriptor`
118. <a id="evidence-118"></a>[gateway/replicated_native.go](../gateway/replicated_native.go) — `ScanExecutionPins`
119. <a id="evidence-119"></a>[gateway/replicated_native.go](../gateway/replicated_native.go) — `ScanOpenRequests`
120. <a id="evidence-120"></a>[gateway/replicated_request_recovery.go](../gateway/replicated_request_recovery.go) — `NewDurableRequestRecovery`
121. <a id="evidence-121"></a>[gateway/replicated_request_recovery_service.go](../gateway/replicated_request_recovery_service.go) — `SettleUnplanned`
122. <a id="evidence-122"></a>[gateway/durable_sql_request_executor.go](../gateway/durable_sql_request_executor.go) — `Replay`
123. <a id="evidence-123"></a>[gateway/replicated_request_service.go](../gateway/replicated_request_service.go) — `Acknowledge`
124. <a id="evidence-124"></a>[internal/gatewayruntime/durable_request_recovery_runtime.go](../internal/gatewayruntime/durable_request_recovery_runtime.go) — `runDurableRequestRecovery`
125. <a id="evidence-125"></a>[internal/raftservice/owner_rf3_transaction_test.go](../internal/raftservice/owner_rf3_transaction_test.go) — `TestRF3TransactionRecoveryReadIsLeaderOnlyAndSurvivesGatewayReplacement`
126. <a id="evidence-126"></a>[internal/raftservice/execution_pin_scan_test.go](../internal/raftservice/execution_pin_scan_test.go) — `TestRF3ExecutionPinScanIsLeaderOnlyAndRecoveryAuthorized`
127. <a id="evidence-127"></a>[internal/raftservice/open_request_scan_rf3_test.go](../internal/raftservice/open_request_scan_rf3_test.go) — `TestRF3OpenRequestScanIsLeaderOnlyAndRecoveryAuthorized`
128. <a id="evidence-128"></a>[gateway/replicated_request_ledger_fault_test.go](../gateway/replicated_request_ledger_fault_test.go) — `TestDurableRequestLostResponseConvergesWhenAnotherGatewayAdvancesAhead`
129. <a id="evidence-129"></a>[gateway/replicated_request_recovery_test.go](../gateway/replicated_request_recovery_test.go) — `TestDurableRequestRecoveryDrivesEveryAbandonedBoundary`
130. <a id="evidence-130"></a>[gateway/replicated_request_recovery_test.go](../gateway/replicated_request_recovery_test.go) — `TestDurableRequestRecoveryExpiresAbandonedPlanning`
131. <a id="evidence-131"></a>[internal/replicatedstate/request_ledger_retire_expired_test.go](../internal/replicatedstate/request_ledger_retire_expired_test.go) — `TestRetireExpiredPlanningLeavesNothingToReclaim`
132. <a id="evidence-132"></a>[gateway/replicated_request_recovery_test.go](../gateway/replicated_request_recovery_test.go) — `TestDurableRequestRecoveryUnplannedStepFailuresConverge`
133. <a id="evidence-133"></a>[internal/gatewayruntime/pgwire_write_test.go](../internal/gatewayruntime/pgwire_write_test.go) — `TestPostgreSQLWriteExpiredRequestAdvancesLane`
134. <a id="evidence-134"></a>[internal/requestledger/command.go](../internal/requestledger/command.go) — `Command`
135. <a id="evidence-135"></a>[gateway/replicated_request_ledger.go](../gateway/replicated_request_ledger.go) — `DurableRequestLedgerTopology`
136. <a id="evidence-136"></a>[gateway/replicated_request_service.go](../gateway/replicated_request_service.go) — `NewDurableRequestService`
137. <a id="evidence-137"></a>[gateway/replicated_request_stream_budget.go](../gateway/replicated_request_stream_budget.go) — `acquireDurableRequestStreamBytes`
138. <a id="evidence-138"></a>[gateway/replicated_request_service.go](../gateway/replicated_request_service.go) — `awaitHead`
139. <a id="evidence-139"></a>[gateway/replicated_request_lifecycle_runner.go](../gateway/replicated_request_lifecycle_runner.go) — `NewDurableRequestLifecycleRunner`
140. <a id="evidence-140"></a>[gateway/replicated_request_issuer_collector.go](../gateway/replicated_request_issuer_collector.go) — `NewDurableIssuerHighwaterCollector`
141. <a id="evidence-141"></a>[sql/driver/replicated_sidecars.go](../sql/driver/replicated_sidecars.go) — `canonicalReplicatedApplySidecarsForLimits`
142. <a id="evidence-142"></a>[sql/driver/replicated_sidecars.go](../sql/driver/replicated_sidecars.go) — `ReplicatedUserRecoveryJournalBytes`
143. <a id="evidence-143"></a>[internal/storeio/recovery_journal.go](../internal/storeio/recovery_journal.go) — `RecoveryJournalMaxCapacityBytes`
144. <a id="evidence-144"></a>[internal/storeio/recovery_journal_conditional_test.go](../internal/storeio/recovery_journal_conditional_test.go) — `TestRecoveryJournalReplicatedLedgerConditionalCeiling`
145. <a id="evidence-145"></a>[cmd/vibedb/cluster_dev.go](../cmd/vibedb/cluster_dev.go) — `ensureDevCluster`
146. <a id="evidence-146"></a>[internal/gatewayruntime/durable_request_runtime.go](../internal/gatewayruntime/durable_request_runtime.go) — `newReplicatedDurableRuntime`
147. <a id="evidence-147"></a>[internal/gatewayruntime/serve.go](../internal/gatewayruntime/serve.go) — `handleConnPolicyDurable`
148. <a id="evidence-148"></a>[gateway/replicated_request_ledger_catalog_test.go](../gateway/replicated_request_ledger_catalog_test.go) — `TestRequestLedgerTopologyCatalogRoundTripAndExactRouteBinding`
149. <a id="evidence-149"></a>[gateway/replicated_request_stream_budget_test.go](../gateway/replicated_request_stream_budget_test.go) — `TestDurableSQLBudgetRefusalWritesNothing`
150. <a id="evidence-150"></a>[gateway/replicated_request_service_test.go](../gateway/replicated_request_service_test.go) — `TestDurableRequestServiceWaitsOutALeaderlessGroup`
151. <a id="evidence-151"></a>[gateway/replicated_request_execution_pin_authority_test.go](../gateway/replicated_request_execution_pin_authority_test.go) — `TestDurableRequestPinRecoverOutlastsLostRounds`
152. <a id="evidence-152"></a>[internal/raftservice/owner_rf3_durable_sql_cost_test.go](../internal/raftservice/owner_rf3_durable_sql_cost_test.go) — `TestDurableSQLRF3TwoGroupWriteRoundTrips`
153. <a id="evidence-153"></a>[gateway/replicated_request_ledger_fault_test.go](../gateway/replicated_request_ledger_fault_test.go) — `TestDurableRequestConcurrentGatewaysConvergeOnOneOutcome`
154. <a id="evidence-154"></a>[gateway/replicated_request_issuer_collector_test.go](../gateway/replicated_request_issuer_collector_test.go) — `TestDurableIssuerHighwaterCollectorResolvesOutcomeUnknownAndRestart`
155. <a id="evidence-155"></a>[internal/raftservice/owner_rf3_request_ledger_test.go](../internal/raftservice/owner_rf3_request_ledger_test.go) — `TestTwoGatewayRequestLedgerRF3RecoversUnknownCreateAcrossLeaderPartition`
156. <a id="evidence-156"></a>[gateway/index_metadata.go](../gateway/index_metadata.go) — `IndexMetadata`
157. <a id="evidence-157"></a>[gateway/global_index.go](../gateway/global_index.go) — `GlobalIndexProgram`
158. <a id="evidence-158"></a>[sql/driver/mutation_capture.go](../sql/driver/mutation_capture.go) — `CaptureMutationImagesInto`
159. <a id="evidence-159"></a>[gateway/executor.go](../gateway/executor.go) — `captureIndexedMutation`
160. <a id="evidence-160"></a>[gateway/writer.go](../gateway/writer.go) — `bindGlobalIndexCapture`
161. <a id="evidence-161"></a>[gateway/transaction.go](../gateway/transaction.go) — `sortTransactionTargets`
162. <a id="evidence-162"></a>[gateway/upsert_conflict_test.go](../gateway/upsert_conflict_test.go) — `TestPostgreSQLRF3PreparesComputedUpdateAndKeepsReturningFenced`
163. <a id="evidence-163"></a>[sql/driver/mutation_capture_images_test.go](../sql/driver/mutation_capture_images_test.go) — `TestMutationImageCaptureEvaluatesComputedUpdateOnceAndPublishesNothing`
164. <a id="evidence-164"></a>[shardservice/mutation_capture_images_test.go](../shardservice/mutation_capture_images_test.go) — `TestMutationCaptureWireReturnsExactImagesWithoutPublication`
165. <a id="evidence-165"></a>[gateway/global_index_test.go](../gateway/global_index_test.go) — `TestComputedUpdateGlobalIndexCaptureUsesShardPostimage`
166. <a id="evidence-166"></a>[gateway/global_index_test.go](../gateway/global_index_test.go) — `TestComputedUpdateGlobalIndexCaptureOrdersUniqueSwapDeletesBeforePuts`
167. <a id="evidence-167"></a>[gateway/global_index_test.go](../gateway/global_index_test.go) — `TestStaticTransactionOrdersGlobalIndexDeletesAcrossStatements`
168. <a id="evidence-168"></a>[gateway/replicated_sql_transaction_test.go](../gateway/replicated_sql_transaction_test.go) — `TestReplicatedSQLComputedUpdateDerivesGlobalIndexFromRetainedPostimage`
169. <a id="evidence-169"></a>[internal/replicatedstate/relation_bundle_test.go](../internal/replicatedstate/relation_bundle_test.go) — `TestGlobalDigestCompareProvesSameLocatorAndReplacesExactOldLocator`
170. <a id="evidence-170"></a>[internal/gatewayruntime/durable_rf3_multirelation_chaos_process_test.go](../internal/gatewayruntime/durable_rf3_multirelation_chaos_process_test.go) — `TestGatewayDurableRF3MultiRelationChaosProcess`
171. <a id="evidence-171"></a>[internal/replicatedstate/relation_bundle.go](../internal/replicatedstate/relation_bundle.go) — `RelationCollection`
172. <a id="evidence-172"></a>[internal/replication/command.go](../internal/replication/command.go) — `RelationBatchView`
173. <a id="evidence-173"></a>[internal/replicatedstate/machine.go](../internal/replicatedstate/machine.go) — `Machine`
174. <a id="evidence-174"></a>[internal/replicatedstate/relation_bundle_test.go](../internal/replicatedstate/relation_bundle_test.go) — `TestRelationBundleAtomicBaseLocalAndGlobalIndexApply`
175. <a id="evidence-175"></a>[cmd/vibedb-shard/prepare_rf3.go](../cmd/vibedb-shard/prepare_rf3.go) — `runPrepareRF3`
176. <a id="evidence-176"></a>[internal/replicatedstate/relation_bundle_test.go](../internal/replicatedstate/relation_bundle_test.go) — `TestRelationBundleCheckpointCrashPhasesNeverRecoverSkew`
177. <a id="evidence-177"></a>[internal/replicatedstate/transaction_apply_integration_test.go](../internal/replicatedstate/transaction_apply_integration_test.go) — `TestTransactionPrepareNormalizesMutationRefusalsToExactConflictVote`
178. <a id="evidence-178"></a>[gateway/replicated_sql_transaction_test.go](../gateway/replicated_sql_transaction_test.go) — `TestReplicatedSQLTransactionRoutesReadyGlobalIndexAsIndependentRF3Target`
179. <a id="evidence-179"></a>[internal/raftservice/owner.go](../internal/raftservice/owner.go) — `Owner`
180. <a id="evidence-180"></a>[internal/raftserve/registry.go](../internal/raftserve/registry.go) — `Waiter`
181. <a id="evidence-181"></a>[internal/raftservice/peer.go](../internal/raftservice/peer.go) — `AuthenticatedPeerRuntime`
182. <a id="evidence-182"></a>[gateway/replicated_native.go](../gateway/replicated_native.go) — `ReplicatedExecutor`
183. <a id="evidence-183"></a>[cmd/vibedb-shard/rf3_reload_groups.go](../cmd/vibedb-shard/rf3_reload_groups.go) — `reloadPreparedRF3Groups`
184. <a id="evidence-184"></a>[internal/servicetls/reload.go](../internal/servicetls/reload.go) — `CredentialReloader`
185. <a id="evidence-185"></a>[cmd/vibedb-shard/prepare_rf3_test.go](../cmd/vibedb-shard/prepare_rf3_test.go) — `TestPrepareRF3PublishesCompleteRestartableMemberAndReopensExactly`
186. <a id="evidence-186"></a>[cmd/vibedb-shard/rf3_manifest_test.go](../cmd/vibedb-shard/rf3_manifest_test.go) — `TestParseRF3ManifestCanonicalMultiGroupBundles`
187. <a id="evidence-187"></a>[cmd/vibedb-shard/serve_rf3_test.go](../cmd/vibedb-shard/serve_rf3_test.go) — `TestRF3ExecutionLaneCountIsExplicitPowerOfTwo`
188. <a id="evidence-188"></a>[cmd/vibedb-shard/serve_rf3_test.go](../cmd/vibedb-shard/serve_rf3_test.go) — `TestRF3MultiGroupServingLimitsCoverManifestBound`
189. <a id="evidence-189"></a>[cmd/vibedb-shard/rf3_reload_groups_test.go](../cmd/vibedb-shard/rf3_reload_groups_test.go) — `TestRF3ReloadOnlyAppendsIndependentPreparedGroups`
190. <a id="evidence-190"></a>[cmd/vibedb-shard/serve_rf3_process_test.go](../cmd/vibedb-shard/serve_rf3_process_test.go) — `TestServeRF3ShippedCompositionThreeProcesses`
191. <a id="evidence-191"></a>[internal/raftservice/owner_rf3_test.go](../internal/raftservice/owner_rf3_test.go) — `TestAuthenticatedThreeVoterServingPutSurvivesLeaderLossAndExactRetry`
192. <a id="evidence-192"></a>[internal/raftservice/owner_rf3_multigroup_transaction_test.go](../internal/raftservice/owner_rf3_multigroup_transaction_test.go) — `TestRF3AllThreeVoterQuorumCutsFailClosedOrCommit`
193. <a id="evidence-193"></a>[internal/multiraft/lanes_test.go](../internal/multiraft/lanes_test.go) — `BenchmarkExecutionLanesScaling`
194. <a id="evidence-194"></a>[internal/multiraft/lanes_test.go](../internal/multiraft/lanes_test.go) — `BenchmarkExecutionLanesSixtyFourGroups`
195. <a id="evidence-195"></a>[internal/multiraft/lanes_test.go](../internal/multiraft/lanes_test.go) — `BenchmarkExecutionLanesHotShardIsolation`
196. <a id="evidence-196"></a>[cmd/vibedb/cluster_dev.go](../cmd/vibedb/cluster_dev.go) — `runClusterDev`
197. <a id="evidence-197"></a>[internal/kubeoperator/render.go](../internal/kubeoperator/render.go) — `Render`
198. <a id="evidence-198"></a>[internal/kubeoperator/bootstrap.go](../internal/kubeoperator/bootstrap.go) — `Bootstrap`
199. <a id="evidence-199"></a>[cmd/vibedb/main.go](../cmd/vibedb/main.go) — `run`
200. <a id="evidence-200"></a>[cmd/vibedb-operator/main.go](../cmd/vibedb-operator/main.go) — `bootstrap`
201. <a id="evidence-201"></a>[cmd/vibedb-operator/main.go](../cmd/vibedb-operator/main.go) — `render`
202. <a id="evidence-202"></a>[cmd/vibedb-operator/main.go](../cmd/vibedb-operator/main.go) — `prepare`
203. <a id="evidence-203"></a>[cmd/vibedb/cluster_dev_test.go](../cmd/vibedb/cluster_dev_test.go) — `TestDevClusterManifestResumeIsCanonicalAndDoesNotReprovision`
204. <a id="evidence-204"></a>[cmd/vibedb/cluster_dev_test.go](../cmd/vibedb/cluster_dev_test.go) — `TestInitializeDevClusterEmitsThreeIndependentApplyRoles`
205. <a id="evidence-205"></a>[internal/gatewayruntime/hot_shard_dev_process_test.go](../internal/gatewayruntime/hot_shard_dev_process_test.go) — `TestGatewayZeroConfigDevPressureCompletesReplicatedSplit`
206. <a id="evidence-206"></a>[cmd/vibedb/cluster_dev_test.go](../cmd/vibedb/cluster_dev_test.go) — `TestDevRequestLedgerPrepareProfileMatchesCatalogHomeAndKeepsCatalogDisabled`
207. <a id="evidence-207"></a>[cmd/vibedb/cluster_dev_test.go](../cmd/vibedb/cluster_dev_test.go) — `TestDevReplicatedTableProfileUsesPortableSchemaAcrossReplicaLocalStores`
208. <a id="evidence-208"></a>[cmd/vibedb/cluster_dev_test.go](../cmd/vibedb/cluster_dev_test.go) — `TestDevCatalogPublishesOnlyThePortableDataTableProfile`
209. <a id="evidence-209"></a>[internal/kubeoperator/bootstrap_test.go](../internal/kubeoperator/bootstrap_test.go) — `TestBootstrapRecoversEveryPublicationCut`
210. <a id="evidence-210"></a>[internal/kubeoperator/render_test.go](../internal/kubeoperator/render_test.go) — `TestRenderRF3GoldenAndSafetyContract`
211. <a id="evidence-211"></a>[cmd/vibedb-kube-qualify/main.go](../cmd/vibedb-kube-qualify/main.go) — `runClient`
212. <a id="evidence-212"></a>[internal/raftstore/generation_activate.go](../internal/raftstore/generation_activate.go) — `GenerationActivation`
213. <a id="evidence-213"></a>[internal/raftmember/generation_driver.go](../internal/raftmember/generation_driver.go) — `WALGenerationDriverOptions`
214. <a id="evidence-214"></a>[internal/raftmember/generation_driver.go](../internal/raftmember/generation_driver.go) — `ConfigureWALGeneration`
215. <a id="evidence-215"></a>[internal/raftmember/generation_driver_test.go](../internal/raftmember/generation_driver_test.go) — `TestRuntimeWALGenerationBuildDoesNotBlockRaftProgress`
216. <a id="evidence-216"></a>[internal/raftmember/generation_liveness_test.go](../internal/raftmember/generation_liveness_test.go) — `TestWALMaintenanceSealOffLaneKeepsLeadership`
217. <a id="evidence-217"></a>[internal/raftmember/generation_liveness_test.go](../internal/raftmember/generation_liveness_test.go) — `TestWALMaintenanceSettleOffLaneKeepsLeadership`
218. <a id="evidence-218"></a>[cmd/vibedb-shard/serve_rf3.go](../cmd/vibedb-shard/serve_rf3.go) — `rf3WALGenerationIntervalTicks`
219. <a id="evidence-219"></a>[internal/raftmember/generation_driver_test.go](../internal/raftmember/generation_driver_test.go) — `TestRuntimeWALGenerationDriverRepeatedCompactionAndRestart`
220. <a id="evidence-220"></a>[cmd/vibedb-shard/wal_retention_process_qualification_test.go](../cmd/vibedb-shard/wal_retention_process_qualification_test.go) — `TestServeRF3WALRetentionCrashQualification`
221. <a id="evidence-221"></a>[internal/raftmember/generation_liveness_test.go](../internal/raftmember/generation_liveness_test.go) — `TestWALMaintenanceDiscardsCandidateWhenAuthorityMoves`
222. <a id="evidence-222"></a>[internal/raftmember/generation_liveness_test.go](../internal/raftmember/generation_liveness_test.go) — `TestWALMaintenanceCrashWithDurableUnsettledSelection`
223. <a id="evidence-223"></a>[store/durable/store_file_online_compact.go](../store/durable/store_file_online_compact.go) — `CompactOnline`
224. <a id="evidence-224"></a>[internal/storeio/generation_migration_manifest.go](../internal/storeio/generation_migration_manifest.go) — `GenerationMigrationManifest`
225. <a id="evidence-225"></a>[store/durable/store_file_online_compact_test.go](../store/durable/store_file_online_compact_test.go) — `TestOnlineCompactionManifestAndChainedExtentSurviveReopen`
226. <a id="evidence-226"></a>[store/durable/store_file_online_compact_owner_test.go](../store/durable/store_file_online_compact_owner_test.go) — `TestCompactOnlineSingleFlight`
227. <a id="evidence-227"></a>[store/durable/store_file_online_compact_owner_test.go](../store/durable/store_file_online_compact_owner_test.go) — `TestCheckpointGroupSeedRejectsActiveOnlineCompaction`
228. <a id="evidence-228"></a>[store/durable/store_file_online_compact_owner_test.go](../store/durable/store_file_online_compact_owner_test.go) — `TestOnlineCompactionPublicationHelpersRejectCheckpointGroupOwner`
229. <a id="evidence-229"></a>[store/durable/store_file_online_compact_amplification_unix_test.go](../store/durable/store_file_online_compact_amplification_unix_test.go) — `TestCompactOnlineHardAmplificationGates`
230. <a id="evidence-230"></a>[store/durable/store_file_online_compact_amplification_unix_test.go](../store/durable/store_file_online_compact_amplification_unix_test.go) — `TestCompactOnlineForegroundWriteP99Bound`
231. <a id="evidence-231"></a>[store/durable/store_file_online_compact_retire_test.go](../store/durable/store_file_online_compact_retire_test.go) — `TestCompactOnlineRetiresPrimaryAcrossBatches`
232. <a id="evidence-232"></a>[store/durable/store_file_online_compact_retire_test.go](../store/durable/store_file_online_compact_retire_test.go) — `TestCompactOnlineRetirementCrashAtEveryCommit`
233. <a id="evidence-233"></a>[store/durable/store_file_online_compact_retire_test.go](../store/durable/store_file_online_compact_retire_test.go) — `TestCompactOnlineRetirementIntentFailures`
234. <a id="evidence-234"></a>[store/durable/store_file_online_compact_retire_test.go](../store/durable/store_file_online_compact_retire_test.go) — `TestCompactOnlineRetirementFitsSmallRetiredExtentTables`
235. <a id="evidence-235"></a>[internal/clusterbackup/certificate.go](../internal/clusterbackup/certificate.go) — `Certificate`
236. <a id="evidence-236"></a>[internal/clusterbackup/repository.go](../internal/clusterbackup/repository.go) — `BackupRepository`
237. <a id="evidence-237"></a>[internal/clusterbackup/live_collect.go](../internal/clusterbackup/live_collect.go) — `CollectLive`
238. <a id="evidence-238"></a>[gateway/backup_operation.go](../gateway/backup_operation.go) — `BackupCatalogCut`
239. <a id="evidence-239"></a>[internal/clusterbackup/source_export.go](../internal/clusterbackup/source_export.go) — `ExportLinearizableGroupCut`
240. <a id="evidence-240"></a>[internal/gatewayruntime/backup_operator.go](../internal/gatewayruntime/backup_operator.go) — `gatewayBackupOperatorRuntime`
241. <a id="evidence-241"></a>[gateway/backup_repository_coordinator.go](../gateway/backup_repository_coordinator.go) — `CheckBackupCutFences`
242. <a id="evidence-242"></a>[cmd/vibedb/cluster_backup.go](../cmd/vibedb/cluster_backup.go) — `parseClusterBackupFlags`
243. <a id="evidence-243"></a>[cmd/vibedb-shard/rf3_backup_consistent.go](../cmd/vibedb-shard/rf3_backup_consistent.go) — `rf3BackupAsOfSnapshotReader`
244. <a id="evidence-244"></a>[internal/gatewayruntime/serve_backup.go](../internal/gatewayruntime/serve_backup.go) — `gatewayBackupWireRequest`
245. <a id="evidence-245"></a>[internal/gatewayruntime/backup_repository_command.go](../internal/gatewayruntime/backup_repository_command.go) — `runBackupRepository`
246. <a id="evidence-246"></a>[internal/clusterbackup/repository.go](../internal/clusterbackup/repository.go) — `ReleaseOperation`
247. <a id="evidence-247"></a>[internal/gatewayruntime/serve_backup_test.go](../internal/gatewayruntime/serve_backup_test.go) — `TestGatewayBackupRequestUsesDedicatedAuthorityAndCanonicalResponse`
248. <a id="evidence-248"></a>[internal/clusterbackup/certificate_test.go](../internal/clusterbackup/certificate_test.go) — `TestCertificateCanonicalRoundTripAndCompleteCatalogInventory`
249. <a id="evidence-249"></a>[internal/clusterbackup/repository_test.go](../internal/clusterbackup/repository_test.go) — `TestRepositoryCrashBoundariesNeverExposePartialPublicationOrReleasedBackup`
250. <a id="evidence-250"></a>[internal/clusterbackup/live_service_test.go](../internal/clusterbackup/live_service_test.go) — `TestLiveClientPartitionFailsWithinConfiguredDeadline`
251. <a id="evidence-251"></a>[internal/clusterbackup/live_collect_test.go](../internal/clusterbackup/live_collect_test.go) — `TestCollectLiveExternalExitBeforeCertificateRecoversNoBackup`
252. <a id="evidence-252"></a>[internal/gatewayruntime/backup_repository_command_test.go](../internal/gatewayruntime/backup_repository_command_test.go) — `TestGatewayBackupListAndReleaseAreGatedCrashSafeAndRestoreSafe`
253. <a id="evidence-253"></a>[internal/gatewayruntime/backup_repository_command_test.go](../internal/gatewayruntime/backup_repository_command_test.go) — `TestBackupRepositoryCommandListsAndReleasesOffline`
254. <a id="evidence-254"></a>[internal/gatewayruntime/backup_drift_test.go](../internal/gatewayruntime/backup_drift_test.go) — `TestBackupCatalogDriftRetriesFromFreshInventoryBeforeCertifying`
255. <a id="evidence-255"></a>[internal/gatewayruntime/backup_drift_test.go](../internal/gatewayruntime/backup_drift_test.go) — `TestBackupCatalogDriftExhaustsBudgetWithNamedError`
256. <a id="evidence-256"></a>[gateway/backup_cut_fence_live_test.go](../gateway/backup_cut_fence_live_test.go) — `TestBackupCutFencesMatchLiveCatalogRoutes`
257. <a id="evidence-257"></a>[internal/clusterrestore/operation.go](../internal/clusterrestore/operation.go) — `Operation`
258. <a id="evidence-258"></a>[internal/clusterrestore/seal.go](../internal/clusterrestore/seal.go) — `SealFreshOperation`
259. <a id="evidence-259"></a>[internal/restoreservice/installer.go](../internal/restoreservice/installer.go) — `GroupInstaller`
260. <a id="evidence-260"></a>[internal/kubeoperator/restore.go](../internal/kubeoperator/restore.go) — `RestoreGroup`
261. <a id="evidence-261"></a>[gateway/restore_catalog_projection.go](../gateway/restore_catalog_projection.go) — `RestoreCatalogProjection`
262. <a id="evidence-262"></a>[gateway/restore_activation.go](../gateway/restore_activation.go) — `ActivateRestore`
263. <a id="evidence-263"></a>[gateway/restore_index_audit.go](../gateway/restore_index_audit.go) — `AuditRestoreGlobalIndexes`
264. <a id="evidence-264"></a>[gateway/replicated_restore_catalog.go](../gateway/replicated_restore_catalog.go) — `ReplicatedRestoreCatalog`
265. <a id="evidence-265"></a>[internal/clusterrestore/serving_grant.go](../internal/clusterrestore/serving_grant.go) — `ServingGrant`
266. <a id="evidence-266"></a>[shardservice/restore_serving_control.go](../shardservice/restore_serving_control.go) — `RestoreServingGate`
267. <a id="evidence-267"></a>[internal/kubeoperator/restore_bootstrap.go](../internal/kubeoperator/restore_bootstrap.go) — `RestoreBootstrapOperation`
268. <a id="evidence-268"></a>[cmd/vibedb-shard/restore_serving_rf3.go](../cmd/vibedb-shard/restore_serving_rf3.go) — `rf3RestoreCatalogPreparingAuthority`
269. <a id="evidence-269"></a>[sql/driver/replicated_restore_manifest.go](../sql/driver/replicated_restore_manifest.go) — `ReplicatedRelationManifestForBinding`
270. <a id="evidence-270"></a>[internal/replicatedstate/restore_manifest.go](../internal/replicatedstate/restore_manifest.go) — `RehashSnapshotArtifact`
271. <a id="evidence-271"></a>[cmd/vibedb-operator/restore.go](../cmd/vibedb-operator/restore.go) — `restoreGroup`
272. <a id="evidence-272"></a>[cmd/vibedb-shard/adopt_restored_rf3.go](../cmd/vibedb-shard/adopt_restored_rf3.go) — `adoptRestoredRF3Member`
273. <a id="evidence-273"></a>[internal/gatewayruntime/restore_activate.go](../internal/gatewayruntime/restore_activate.go) — `runRestoreActivate`
274. <a id="evidence-274"></a>[internal/gatewayruntime/restore_activate_manifest.go](../internal/gatewayruntime/restore_activate_manifest.go) — `parseGatewayRestoreManifest`
275. <a id="evidence-275"></a>[internal/clusterrestore/controller_process_linux_test.go](../internal/clusterrestore/controller_process_linux_test.go) — `TestActivationExternalProcessRecoversEveryPublicationCutWithinBounds`
276. <a id="evidence-276"></a>[internal/restoreservice/installer_linux_test.go](../internal/restoreservice/installer_linux_test.go) — `TestGroupInstallerBuildsAndRecoversThreeAuthorityFreeRoots`
277. <a id="evidence-277"></a>[internal/kubeoperator/restore_bundle_linux_test.go](../internal/kubeoperator/restore_bundle_linux_test.go) — `TestRestoreReplicaFactoryBindsExactBundle`
278. <a id="evidence-278"></a>[internal/kubeoperator/restore_catalog_projection_test.go](../internal/kubeoperator/restore_catalog_projection_test.go) — `TestRestoreCatalogProjectionIsOperationBoundAndExcludesSourceAuthority`
279. <a id="evidence-279"></a>[sql/driver/replicated_restore_projection_test.go](../sql/driver/replicated_restore_projection_test.go) — `TestReplicatedRestoreProjectionDropsSourceRowsAndResumes`
280. <a id="evidence-280"></a>[cmd/vibedb-shard/adopt_restored_rf3_test.go](../cmd/vibedb-shard/adopt_restored_rf3_test.go) — `TestRestoredRosterMatchesOnlyAuthenticatedTargets`
281. <a id="evidence-281"></a>[gateway/replicated_restore_catalog_test.go](../gateway/replicated_restore_catalog_test.go) — `TestReplicatedRestoreCatalogSettlesResponseLossByLinearizableRead`
282. <a id="evidence-282"></a>[cmd/vibedb-shard/restore_rf3_process_test.go](../cmd/vibedb-shard/restore_rf3_process_test.go) — `TestRestoredRF3ExternalProcessServingAndFailover`
283. <a id="evidence-283"></a>[gateway/restore_index_audit_test.go](../gateway/restore_index_audit_test.go) — `TestRestoreIndexAuditProvesGlobalIndexesAcrossGroups`
284. <a id="evidence-284"></a>[sql/driver/replicated_restore_local_index_test.go](../sql/driver/replicated_restore_local_index_test.go) — `TestReplicatedRestoreRebuildsLocalExactIndexes`
285. <a id="evidence-285"></a>[internal/clusterbackup/build_identity_test.go](../internal/clusterbackup/build_identity_test.go) — `TestRestoreRefusesBackupFromAnotherBuildBeforeReadingArtifacts`
286. <a id="evidence-286"></a>[internal/clusterrestore/operation_build_test.go](../internal/clusterrestore/operation_build_test.go) — `TestOperationRefusesCertificateFromAnotherBuild`
287. <a id="evidence-287"></a>[internal/raftservice/owner.go](../internal/raftservice/owner.go) — `ReadPoint`
288. <a id="evidence-288"></a>[internal/raftservice/owner.go](../internal/raftservice/owner.go) — `syncCommandFenceFromSnapshot`
289. <a id="evidence-289"></a>[internal/multiraft/host.go](../internal/multiraft/host.go) — `ReadIndex`
290. <a id="evidence-290"></a>[shardservice/replicated_server.go](../shardservice/replicated_server.go) — `replicatedReadState`
291. <a id="evidence-291"></a>[gateway/replicated_data_read.go](../gateway/replicated_data_read.go) — `ReplicatedDataReader`
292. <a id="evidence-292"></a>[gateway/replicated_table.go](../gateway/replicated_table.go) — `ResolveReplicatedTableKey`
293. <a id="evidence-293"></a>[internal/gatewayruntime/serve.go](../internal/gatewayruntime/serve.go) — `handleConnPolicy`
294. <a id="evidence-294"></a>[gateway/replicated_data_read.go](../gateway/replicated_data_read.go) — `Read`
295. <a id="evidence-295"></a>[internal/gatewayruntime/data_handler_test.go](../internal/gatewayruntime/data_handler_test.go) — `TestHandleConnDataDispatchesRF3ReadWithoutSQLFallback`
296. <a id="evidence-296"></a>[gateway/replicated_data_read_test.go](../gateway/replicated_data_read_test.go) — `TestReplicatedDataReaderLinearizableRefreshesNotLeader`
297. <a id="evidence-297"></a>[internal/raftservice/owner_rf3_query_probe_test.go](../internal/raftservice/owner_rf3_query_probe_test.go) — `TestRF3SQLReadUsesAcceptedFenceWithoutPostProbe`
298. <a id="evidence-298"></a>[internal/gatewayruntime/data_response_test.go](../internal/gatewayruntime/data_response_test.go) — `TestWriteNativeDataResponseWarmAllocationFree`
299. <a id="evidence-299"></a>[internal/replicatedstate/before_images.go](../internal/replicatedstate/before_images.go) — `beforeImageWindow`
300. <a id="evidence-300"></a>[internal/raftservice/read_barrier.go](../internal/raftservice/read_barrier.go) — `ReadLinearizableBarrier`
301. <a id="evidence-301"></a>[shardservice/replicated_read_barrier_server.go](../shardservice/replicated_read_barrier_server.go) — `readLinearizableBarrier`
302. <a id="evidence-302"></a>[internal/replicatedstate/closed_timestamp.go](../internal/replicatedstate/closed_timestamp.go) — `ClosedTimestampAt`
303. <a id="evidence-303"></a>[internal/raftservice/closed_timestamp.go](../internal/raftservice/closed_timestamp.go) — `noteStaleReadDemand`
304. <a id="evidence-304"></a>[internal/raftmodel/entry_stamp.go](../internal/raftmodel/entry_stamp.go) — `ProposeClockTick`
305. <a id="evidence-305"></a>[gateway/replicated_follower_read.go](../gateway/replicated_follower_read.go) — `queryFollowerSQLDirect`
306. <a id="evidence-306"></a>[gateway/replicated_follower_read.go](../gateway/replicated_follower_read.go) — `queryStaleThroughLeader`
307. <a id="evidence-307"></a>[gateway/profile.go](../gateway/profile.go) — `staleReadCut`
308. <a id="evidence-308"></a>[gateway/profile.go](../gateway/profile.go) — `MinReadStaleness`
309. <a id="evidence-309"></a>[gateway/replicated_replica_hedge.go](../gateway/replicated_replica_hedge.go) — `probeHedged`
310. <a id="evidence-310"></a>[gateway/replicated_leader_hedge.go](../gateway/replicated_leader_hedge.go) — `watchLeaderCall`
311. <a id="evidence-311"></a>[cmd/vibedb-shard/read_clock.go](../cmd/vibedb-shard/read_clock.go) — `bindRF3ReadClock`
312. <a id="evidence-312"></a>[cmd/vibedb-shard/serve_node.go](../cmd/vibedb-shard/serve_node.go) — `prepareRF3EmbeddedGateway`
313. <a id="evidence-313"></a>[gateway/pgwire.go](../gateway/pgwire.go) — `SetReadPolicy`
314. <a id="evidence-314"></a>[pgwire/command.go](../pgwire/command.go) — `parseReadPolicy`
315. <a id="evidence-315"></a>[gateway/replicated_replica_hedge_test.go](../gateway/replicated_replica_hedge_test.go) — `TestReplicaReadHedgesAHangingFirstMemberAndThenAvoidsIt`
316. <a id="evidence-316"></a>[gateway/replicated_replica_hedge_test.go](../gateway/replicated_replica_hedge_test.go) — `TestReplicaReadHedgeKeepsAdmission`
317. <a id="evidence-317"></a>[gateway/replicated_leader_hedge_test.go](../gateway/replicated_leader_hedge_test.go) — `TestLeaderProposalIsNeverAbortedByTheWatch`
318. <a id="evidence-318"></a>[internal/gatewayruntime/stale_read_rf3_process_test.go](../internal/gatewayruntime/stale_read_rf3_process_test.go) — `TestStaleReadRF3ProcessQualification`
319. <a id="evidence-319"></a>[gateway/replicated_follower_read_test.go](../gateway/replicated_follower_read_test.go) — `TestReplicatedReadServingCounters`
320. <a id="evidence-320"></a>[shardservice/rf3_follower_read_test.go](../shardservice/rf3_follower_read_test.go) — `TestReplicatedServerRF3ReadFollowerBarrierAndAppliedFloor`
321. <a id="evidence-321"></a>[gateway/replicated_follower_read_test.go](../gateway/replicated_follower_read_test.go) — `TestReplicatedFollowerReadFallsBackToLeader`
322. <a id="evidence-322"></a>[internal/replicatedstate/closed_timestamp_test.go](../internal/replicatedstate/closed_timestamp_test.go) — `TestClosedTimestampIsHeldBelowEveryPreparedTarget`
323. <a id="evidence-323"></a>[internal/replicatedstate/closed_timestamp_history_test.go](../internal/replicatedstate/closed_timestamp_history_test.go) — `TestClosedTimestampReadsPassTheHistoryChecker`
324. <a id="evidence-324"></a>[internal/raftservice/follower_read_rf3_test.go](../internal/raftservice/follower_read_rf3_test.go) — `TestRF3ReplicatedClosedTimestampAcrossTickAndLeaderChange`
325. <a id="evidence-325"></a>[internal/raftservice/closed_timestamp_owner_test.go](../internal/raftservice/closed_timestamp_owner_test.go) — `TestStaleReadDemandProposesOneClockTickAtATime`
326. <a id="evidence-326"></a>[internal/raftservice/closed_timestamp_owner_test.go](../internal/raftservice/closed_timestamp_owner_test.go) — `TestClosedTimestampOwnerPathsAllocateNothing`
327. <a id="evidence-327"></a>[cmd/vibedb-shard/read_clock_test.go](../cmd/vibedb-shard/read_clock_test.go) — `TestServeRF3ConstructionBindsReadClockOnce`
328. <a id="evidence-328"></a>[gateway/pgwire_read_policy_test.go](../gateway/pgwire_read_policy_test.go) — `TestPostgreSQLReadPolicyStaleMintsTheSessionCut`
329. <a id="evidence-329"></a>[pgwire/read_policy_test.go](../pgwire/read_policy_test.go) — `TestReadStalenessParameterRefusals`
330. <a id="evidence-330"></a>[internal/replicatedstate/closed_timestamp_history_test.go](../internal/replicatedstate/closed_timestamp_history_test.go) — `TestAsOfReadsPassTheHistoryChecker`
331. <a id="evidence-331"></a>[internal/replicatedstate/closed_timestamp_history_test.go](../internal/replicatedstate/closed_timestamp_history_test.go) — `TestAsOfRandomSchedulesPassTheHistoryChecker`
332. <a id="evidence-332"></a>[internal/replicatedstate/closed_timestamp_history_test.go](../internal/replicatedstate/closed_timestamp_history_test.go) — `TestAsOfMutationsAreCaught`
333. <a id="evidence-333"></a>[internal/multiraft/host.go](../internal/multiraft/host.go) — `ProposeConfChange`
334. <a id="evidence-334"></a>[internal/multiraft/host.go](../internal/multiraft/host.go) — `TransferLeader`
335. <a id="evidence-335"></a>[internal/rebalanceexec/executor.go](../internal/rebalanceexec/executor.go) — `ExecuteReplicaMove`
336. <a id="evidence-336"></a>[internal/rebalanceexec/controller.go](../internal/rebalanceexec/controller.go) — `SubmitSet`
337. <a id="evidence-337"></a>[internal/rebalanceexec/controller.go](../internal/rebalanceexec/controller.go) — `RunPass`
338. <a id="evidence-338"></a>[internal/gatewayruntime/replica_health_controller.go](../internal/gatewayruntime/replica_health_controller.go) — `startGatewayReplicaControllers`
339. <a id="evidence-339"></a>[internal/rebalanceexec/executor_test.go](../internal/rebalanceexec/executor_test.go) — `TestExecutorMapsExactMembershipSnapshotWaitAndDrainActions`
340. <a id="evidence-340"></a>[internal/multiraft/host_leader_transfer_real_test.go](../internal/multiraft/host_leader_transfer_real_test.go) — `TestThreeRealHostsTransferLeaderThroughAuthenticatedTransportAndContinueApply`
341. <a id="evidence-341"></a>[internal/gatewayruntime/replica_replacement_process_test.go](../internal/gatewayruntime/replica_replacement_process_test.go) — `TestGatewayAutomaticReplicaReplacementProcesses`
342. <a id="evidence-342"></a>[internal/snapshottransfer/repository.go](../internal/snapshottransfer/repository.go) — `Repository`
343. <a id="evidence-343"></a>[internal/snapshottransfer/service.go](../internal/snapshottransfer/service.go) — `Receiver`
344. <a id="evidence-344"></a>[internal/snapshottransfer/learner_install.go](../internal/snapshottransfer/learner_install.go) — `InstallPublishedLearner`
345. <a id="evidence-345"></a>[cmd/vibedb-shard/bootstrap_rf3.go](../cmd/vibedb-shard/bootstrap_rf3.go) — `bootstrapPreparedRF3`
346. <a id="evidence-346"></a>[cmd/vibedb-shard/bootstrap_rf3_groups.go](../cmd/vibedb-shard/bootstrap_rf3_groups.go) — `bootstrapPreparedRF3Groups`
347. <a id="evidence-347"></a>[internal/snapshottransfer/source_provider_test.go](../internal/snapshottransfer/source_provider_test.go) — `TestRetainedSourceProviderExportsAndObservesAfterReopen`
348. <a id="evidence-348"></a>[internal/snapshottransfer/source_control_test.go](../internal/snapshottransfer/source_control_test.go) — `TestSourceControlClientRoutesExactReplicatedAbandonment`
349. <a id="evidence-349"></a>[internal/snapshottransfer/abandonment_test.go](../internal/snapshottransfer/abandonment_test.go) — `TestRepositoryRecoversEveryAbandonmentNamespacePhase`
350. <a id="evidence-350"></a>[internal/rebalanceexec/abandonment_test.go](../internal/rebalanceexec/abandonment_test.go) — `TestAbandonmentSchedulerCrashRestartAndByteGateDoNotSkipWitness`
351. <a id="evidence-351"></a>[internal/snapshottransfer/learner_install_test.go](../internal/snapshottransfer/learner_install_test.go) — `TestInstallPublishedLearnerRetriesExactIncarnationAfterHostBoundary`
352. <a id="evidence-352"></a>[internal/snapshottransfer/transfer_test.go](../internal/snapshottransfer/transfer_test.go) — `BenchmarkSnapshotServiceChunk`
353. <a id="evidence-353"></a>[internal/splitcontroller/replicated_executor.go](../internal/splitcontroller/replicated_executor.go) — `AdmitReplicatedPlan`
354. <a id="evidence-354"></a>[internal/splitcontroller/local_source_actions.go](../internal/splitcontroller/local_source_actions.go) — `LocalSourceActions`
355. <a id="evidence-355"></a>[internal/splitcontroller/local_child_actions.go](../internal/splitcontroller/local_child_actions.go) — `LocalChildActions`
356. <a id="evidence-356"></a>[internal/rangesplit/stage_image.go](../internal/rangesplit/stage_image.go) — `childStageImageAccumulator`
357. <a id="evidence-357"></a>[internal/replicatedstate/relation_placement_accumulator.go](../internal/replicatedstate/relation_placement_accumulator.go) — `GlobalIndexPlacementProof`
358. <a id="evidence-358"></a>[internal/splitcontroller/committed_preparation.go](../internal/splitcontroller/committed_preparation.go) — `CommittedPlanPreparer`
359. <a id="evidence-359"></a>[internal/splitcontroller/committed_preparation_test.go](../internal/splitcontroller/committed_preparation_test.go) — `TestServingPreparationRequiresCommittedIntentAndResumesLostReceipt`
360. <a id="evidence-360"></a>[internal/splitcontroller/relation_bundle.go](../internal/splitcontroller/relation_bundle.go) — `bindRelationBundle`
361. <a id="evidence-361"></a>[sql/driver/replicated_child_stage.go](../sql/driver/replicated_child_stage.go) — `OpenReplicatedChildStage`
362. <a id="evidence-362"></a>[sql/driver/replicated_child_stage_bundle_test.go](../sql/driver/replicated_child_stage_bundle_test.go) — `TestReplicatedChildStageBundleMovesIndexRelationRows`
363. <a id="evidence-363"></a>[internal/splitcontroller/local_observation_provider.go](../internal/splitcontroller/local_observation_provider.go) — `LocalPlanObservationProvider`
364. <a id="evidence-364"></a>[internal/splitcontroller/composite_shard_executor.go](../internal/splitcontroller/composite_shard_executor.go) — `CompositeShardActionExecutor`
365. <a id="evidence-365"></a>[internal/splitcontroller/controller_service.go](../internal/splitcontroller/controller_service.go) — `NewServingControllerService`
366. <a id="evidence-366"></a>[internal/rebalanceexec/controller.go](../internal/rebalanceexec/controller.go) — `Controller`
367. <a id="evidence-367"></a>[internal/rangesplit/artifact.go](../internal/rangesplit/artifact.go) — `WriteChildArtifacts`
368. <a id="evidence-368"></a>[internal/rangesplit/tail.go](../internal/rangesplit/tail.go) — `TranslateTailEntry`
369. <a id="evidence-369"></a>[internal/splitcontroller/retained_prune_proposer.go](../internal/splitcontroller/retained_prune_proposer.go) — `NewRF3RetainedPruneProposerForPlan`
370. <a id="evidence-370"></a>[internal/gatewayruntime/split_controller_runtime.go](../internal/gatewayruntime/split_controller_runtime.go) — `gatewayServingSplitRuntime`
371. <a id="evidence-371"></a>[internal/gatewayruntime/hot_split_factory.go](../internal/gatewayruntime/hot_split_factory.go) — `gatewayHotSplitFactory`
372. <a id="evidence-372"></a>[internal/gatewayruntime/hot_split_descendants.go](../internal/gatewayruntime/hot_split_descendants.go) — `deriveGatewayHotSplitChildSource`
373. <a id="evidence-373"></a>[cmd/vibedb-shard/rf3_split_serving.go](../cmd/vibedb-shard/rf3_split_serving.go) — `rf3SplitServingRuntime`
374. <a id="evidence-374"></a>[internal/replicatedstate/relation_bundle.go](../internal/replicatedstate/relation_bundle.go) — `GlobalIndexProfile`
375. <a id="evidence-375"></a>[internal/splitcontroller/committed_preparation_test.go](../internal/splitcontroller/committed_preparation_test.go) — `TestCommittedPreparationRejectsForgedReservedCursorBeforeEffects`
376. <a id="evidence-376"></a>[internal/splitcontroller/controller_successor_test.go](../internal/splitcontroller/controller_successor_test.go) — `TestSuccessorResumesAtEveryStepBoundary`
377. <a id="evidence-377"></a>[internal/splitcontroller/controller_successor_test.go](../internal/splitcontroller/controller_successor_test.go) — `TestUnroutableWaveIsNotJournaled`
378. <a id="evidence-378"></a>[internal/splitcontroller/controller_owner_test.go](../internal/splitcontroller/controller_owner_test.go) — `TestOwnerNotLeaderRestoresLeadership`
379. <a id="evidence-379"></a>[internal/splitcontroller/controller_owner_test.go](../internal/splitcontroller/controller_owner_test.go) — `TestOwnerUnreachableWaitsAndResumes`
380. <a id="evidence-380"></a>[gateway/replicated_split_cursor_test.go](../gateway/replicated_split_cursor_test.go) — `TestPublishOperationRejectsSplitPhaseRegression`
381. <a id="evidence-381"></a>[internal/splitcontroller/committed_preparation_test.go](../internal/splitcontroller/committed_preparation_test.go) — `TestCommittedPreparationCrashAfterReceiptsBeforeCompletionRecord`
382. <a id="evidence-382"></a>[cmd/vibedb-shard/rf3_group_child_preparer_test.go](../cmd/vibedb-shard/rf3_group_child_preparer_test.go) — `TestRF3GroupChildRegistrySelectionBindsExactGroupProfileAndPaths`
383. <a id="evidence-383"></a>[cmd/vibedb-shard/rf3_group_child_preparer_test.go](../cmd/vibedb-shard/rf3_group_child_preparer_test.go) — `TestRF3GroupChildPreparationHasOneGlobalOperationBound`
384. <a id="evidence-384"></a>[internal/splitcontroller/local_source_actions_test.go](../internal/splitcontroller/local_source_actions_test.go) — `TestLocalSourceActionsRecoverCaptureAndPublishImmutableArtifacts`
385. <a id="evidence-385"></a>[internal/splitcontroller/local_source_seal_test.go](../internal/splitcontroller/local_source_seal_test.go) — `TestLocalSourceSealAndCutoverCertificateSurviveRestart`
386. <a id="evidence-386"></a>[internal/splitcontroller/reconcile_test.go](../internal/splitcontroller/reconcile_test.go) — `TestChildActionsRequireMonotonicExactEvidence`
387. <a id="evidence-387"></a>[internal/rangesplit/stage_image_incremental_test.go](../internal/rangesplit/stage_image_incremental_test.go) — `TestChildStageSealDoesNotScanRows`
388. <a id="evidence-388"></a>[internal/splitcontroller/global_index_cut_test.go](../internal/splitcontroller/global_index_cut_test.go) — `TestGlobalIndexCutUsesCanonicalUniqueAndNonUniquePlacementAtBoundary`
389. <a id="evidence-389"></a>[internal/splitcontroller/execute_test.go](../internal/splitcontroller/execute_test.go) — `TestPublishBeforePruneCrashMatrixNeverLosesOrDoubleRoutesRows`
390. <a id="evidence-390"></a>[internal/splitcontroller/descendant_global_index_e2e_test.go](../internal/splitcontroller/descendant_global_index_e2e_test.go) — `TestControllerRepeatedDescendantSplitsEndToEnd`
391. <a id="evidence-391"></a>[internal/splitcontroller/descendant_global_index_e2e_test.go](../internal/splitcontroller/descendant_global_index_e2e_test.go) — `TestControllerUniqueGlobalIndexSplitAndConcurrentRetire`
392. <a id="evidence-392"></a>[internal/gatewayruntime/hot_split_descendants_test.go](../internal/gatewayruntime/hot_split_descendants_test.go) — `TestGatewayHotSplitDerivesAcrossRepeatedSplits`
393. <a id="evidence-393"></a>[internal/gatewayruntime/hot_split_descendants_test.go](../internal/gatewayruntime/hot_split_descendants_test.go) — `TestGatewayHotSplitRefusesUnprovableDescendantSources`
394. <a id="evidence-394"></a>[internal/gatewayruntime/hot_shard_mutation_process_test.go](../internal/gatewayruntime/hot_shard_mutation_process_test.go) — `TestGatewayHotShardMutationProcesses`
395. <a id="evidence-395"></a>[gateway/replicated_catalog_authority.go](../gateway/replicated_catalog_authority.go) — `ReplicatedCatalogAuthority`
396. <a id="evidence-396"></a>[gateway/replicated_catalog_route_seed.go](../gateway/replicated_catalog_route_seed.go) — `ReplicatedCatalogRouteSeedState`
397. <a id="evidence-397"></a>[gateway/replicated_catalog_route_seed.go](../gateway/replicated_catalog_route_seed.go) — `StageReplicatedCatalogRouteSeedAfter`
398. <a id="evidence-398"></a>[gateway/schema_rollout.go](../gateway/schema_rollout.go) — `PrepareSchemaRollout`
399. <a id="evidence-399"></a>[internal/schemainstall/installer.go](../internal/schemainstall/installer.go) — `Installer`
400. <a id="evidence-400"></a>[gateway/replicated_catalog_route_seed.go](../gateway/replicated_catalog_route_seed.go) — `InstallReplicatedCatalogRouteSeed`
401. <a id="evidence-401"></a>[gateway/replicated_catalog_route_seed.go](../gateway/replicated_catalog_route_seed.go) — `CompleteQuiescedHandoff`
402. <a id="evidence-402"></a>[gateway/schema_rollout_controller.go](../gateway/schema_rollout_controller.go) — `NewSchemaRolloutController`
403. <a id="evidence-403"></a>[internal/schemainstall/control.go](../internal/schemainstall/control.go) — `NewControlService`
404. <a id="evidence-404"></a>[internal/gatewayruntime/schema_rollout_admin.go](../internal/gatewayruntime/schema_rollout_admin.go) — `executeGatewaySchemaRollout`
405. <a id="evidence-405"></a>[cmd/vibedb-shard/schema_startup_recovery.go](../cmd/vibedb-shard/schema_startup_recovery.go) — `openRF3RetainedApply`
406. <a id="evidence-406"></a>[sql/driver/schema_catalog_source_recovery.go](../sql/driver/schema_catalog_source_recovery.go) — `OpenReplicatedShardStoreWithSchemaSourceTransition`
407. <a id="evidence-407"></a>[internal/gatewayruntime/serve.go](../internal/gatewayruntime/serve.go) — `recoverReplicatedCatalogRouteSeedStartup`
408. <a id="evidence-408"></a>[internal/gatewayruntime/command.go](../internal/gatewayruntime/command.go) — `run`
409. <a id="evidence-409"></a>[internal/replicatedstate/schema_source_recovery_test.go](../internal/replicatedstate/schema_source_recovery_test.go) — `TestSchemaSourceRecoveryAuthenticatesCommittedCheckpoint`
410. <a id="evidence-410"></a>[internal/replicatedstate/schema_source_recovery_test.go](../internal/replicatedstate/schema_source_recovery_test.go) — `TestSchemaRetiredSourceRejectsServingOperations`
411. <a id="evidence-411"></a>[cmd/vibedb-shard/schema_startup_recovery_test.go](../cmd/vibedb-shard/schema_startup_recovery_test.go) — `TestRF3SchemaStartupSettlementFailsClosedAtEveryBoundary`
412. <a id="evidence-412"></a>[cmd/vibedb-shard/schema_startup_recovery_linux_test.go](../cmd/vibedb-shard/schema_startup_recovery_linux_test.go) — `TestRF3SchemaStartupSettlesCommittedSourceBeforeRuntimeAdoption`
413. <a id="evidence-413"></a>[sql/driver/replicated_manifest_test.go](../sql/driver/replicated_manifest_test.go) — `TestInitialReplicatedRelationManifestMatchesServingIdentity`
414. <a id="evidence-414"></a>[internal/replicatedstate/initial_manifest_test.go](../internal/replicatedstate/initial_manifest_test.go) — `TestInitialJSONRelationManifestMatchesPreparedCollection`
415. <a id="evidence-415"></a>[gateway/replicated_catalog_authority_test.go](../gateway/replicated_catalog_authority_test.go) — `TestReplicatedCatalogRouteSeedTrackerPersistsSameRouteBeforeHolderPublish`
416. <a id="evidence-416"></a>[gateway/replicated_catalog_authority_test.go](../gateway/replicated_catalog_authority_test.go) — `TestReplicatedCatalogRouteSeedTrackerCompletesLiveBindingHandoff`
417. <a id="evidence-417"></a>[gateway/replicated_catalog_authority_test.go](../gateway/replicated_catalog_authority_test.go) — `TestReplicatedCatalogRouteSeedAddressOnlyAdvancePrecedesLiveHandoff`
418. <a id="evidence-418"></a>[gateway/replicated_catalog_authority_test.go](../gateway/replicated_catalog_authority_test.go) — `TestReplicatedCatalogRouteSeedLockedCheckRejectsPreauthorizedWaiter`
419. <a id="evidence-419"></a>[internal/gatewayruntime/catalog_route_seed_test.go](../internal/gatewayruntime/catalog_route_seed_test.go) — `TestRecoverReplicatedCatalogRouteSeedStartupSettlesExactOldBinding`
420. <a id="evidence-420"></a>[gateway/schema_rollout_test.go](../gateway/schema_rollout_test.go) — `TestSchemaRolloutPrepareActivateExactCatalog`
421. <a id="evidence-421"></a>[gateway/schema_rollout_process_test.go](../gateway/schema_rollout_process_test.go) — `TestSchemaRolloutExternalProcessLeaderLossAndMixedGenerationRecovery`
422. <a id="evidence-422"></a>[internal/schemainstall/installer_test.go](../internal/schemainstall/installer_test.go) — `TestInstallerCrashReopenAuthorizationActivationAndDrain`
423. <a id="evidence-423"></a>[internal/gatewayruntime/schema_rollout_admin_test.go](../internal/gatewayruntime/schema_rollout_admin_test.go) — `TestGatewaySchemaRolloutManifestRequiresCanonicalVibeJSON`
424. <a id="evidence-424"></a>[internal/raftservice/controlplane_catalog_rf3_test.go](../internal/raftservice/controlplane_catalog_rf3_test.go) — `TestReplicatedCatalogAuthorityRF3QuorumReplayAndControllerRestart`
425. <a id="evidence-425"></a>[internal/topologyscheduler/admission.go](../internal/topologyscheduler/admission.go) — `SelectSplits`
426. <a id="evidence-426"></a>[internal/topologyscheduler/replica_move.go](../internal/topologyscheduler/replica_move.go) — `SelectReplicaMoves`
427. <a id="evidence-427"></a>[internal/hotshard/collector.go](../internal/hotshard/collector.go) — `Collector`
428. <a id="evidence-428"></a>[internal/hotshard/operation_sink.go](../internal/hotshard/operation_sink.go) — `OperationSink`
429. <a id="evidence-429"></a>[internal/gatewayruntime/hot_shard_runtime.go](../internal/gatewayruntime/hot_shard_runtime.go) — `gatewayHotShardRuntime`
430. <a id="evidence-430"></a>[internal/gatewayruntime/hot_shard_runtime.go](../internal/gatewayruntime/hot_shard_runtime.go) — `runPressurePass`
431. <a id="evidence-431"></a>[internal/gatewayruntime/controller_metrics.go](../internal/gatewayruntime/controller_metrics.go) — `observeHotShardUnsplittable`
432. <a id="evidence-432"></a>[internal/hotshard/controller_test.go](../internal/hotshard/controller_test.go) — `TestControllerQualifiesHotShardAndRetriesByteIdenticalAdmission`
433. <a id="evidence-433"></a>[internal/hotshard/controller_test.go](../internal/hotshard/controller_test.go) — `TestControllerClockSkewCannotAdvanceReplicatedEvidence`
434. <a id="evidence-434"></a>[internal/hotshard/serial_admission_test.go](../internal/hotshard/serial_admission_test.go) — `TestOperationSinkPolicyAdmitsOneOfTwoHotSourcesPerCut`
435. <a id="evidence-435"></a>[internal/hotshard/serial_admission_test.go](../internal/hotshard/serial_admission_test.go) — `TestControllerBacksOffUnsplittableMoveNominations`
436. <a id="evidence-436"></a>[internal/gatewayruntime/hot_shard_runtime_test.go](../internal/gatewayruntime/hot_shard_runtime_test.go) — `TestGatewayHotShardPressurePassCreatesExactEnrolledReplicaMove`
437. <a id="evidence-437"></a>[internal/gatewayruntime/hot_shard_shipped_e2e_test.go](../internal/gatewayruntime/hot_shard_shipped_e2e_test.go) — `TestGatewayHotShardForegroundP99Overhead`
438. <a id="evidence-438"></a>[internal/raftstore/node_store.go](../internal/raftstore/node_store.go) — `NodeStore`
439. <a id="evidence-439"></a>[internal/raftstore/node_sequencer.go](../internal/raftstore/node_sequencer.go) — `NodeSubmissionSequencer`
440. <a id="evidence-440"></a>[internal/raftstore/seglog/engine.go](../internal/raftstore/seglog/engine.go) — `PersistWave`
441. <a id="evidence-441"></a>[internal/raftstore/node_store.go](../internal/raftstore/node_store.go) — `GroupView`
442. <a id="evidence-442"></a>[internal/raftstore/node_sequencer_test.go](../internal/raftstore/node_sequencer_test.go) — `TestNodeSubmissionSequencerFusesFIFOAndCompletesInTicketOrder`
443. <a id="evidence-443"></a>[internal/raftstore/node_store.go](../internal/raftstore/node_store.go) — `OpenNodeStore`
444. <a id="evidence-444"></a>[internal/raftstore/node_group_bootstrap_test.go](../internal/raftstore/node_group_bootstrap_test.go) — `TestNodeStoreSnapshotRegistrationCrashCutsLeaveNoPartialGroup`
445. <a id="evidence-445"></a>[internal/raftstore/node_commit_hint_test.go](../internal/raftstore/node_commit_hint_test.go) — `TestNodeCommitHintDoesNotPublishMixedWaveOnSyncFailure`
446. <a id="evidence-446"></a>[internal/gatewayruntime/fused_node_process_test.go](../internal/gatewayruntime/fused_node_process_test.go) — `TestFusedRF3NodeProcessQualification`
447. <a id="evidence-447"></a>[gateway/scaling_metadata.go](../gateway/scaling_metadata.go) — `NodeRecord`
448. <a id="evidence-448"></a>[gateway/scaling_metadata.go](../gateway/scaling_metadata.go) — `NodeLifecycle`
449. <a id="evidence-449"></a>[internal/nodecontrol/control.go](../internal/nodecontrol/control.go) — `Record`
450. <a id="evidence-450"></a>[internal/gatewayruntime/scaling_controller.go](../internal/gatewayruntime/scaling_controller.go) — `ScalingController`
451. <a id="evidence-451"></a>[gateway/replicated_scaling_test.go](../gateway/replicated_scaling_test.go) — `TestReplicatedScalingReferenceScanBlocksRetirement`
452. <a id="evidence-452"></a>[internal/gatewayruntime/scaling_constraint_completion_test.go](../internal/gatewayruntime/scaling_constraint_completion_test.go) — `TestScalingRunPassCompletesScaleOutIntoSharedFailureDomain`
453. <a id="evidence-453"></a>[internal/gatewayruntime/scaling_constraint_completion_test.go](../internal/gatewayruntime/scaling_constraint_completion_test.go) — `TestScalingRunPassDecommissionWithoutAdmissibleTargetStaysBlocked`
454. <a id="evidence-454"></a>[cmd/vibedb/cluster_control.go](../cmd/vibedb/cluster_control.go) — `runClusterControl`
455. <a id="evidence-455"></a>[internal/gatewayruntime/seamless_scale_process_test.go](../internal/gatewayruntime/seamless_scale_process_test.go) — `TestSeamlessScaleInOutProcessQualification`
456. <a id="evidence-456"></a>[gateway/frontend_drain.go](../gateway/frontend_drain.go) — `FrontendDrainRecord`
457. <a id="evidence-457"></a>[internal/frontenddrain/prepared_ack.go](../internal/frontenddrain/prepared_ack.go) — `PreparedAckCut`
458. <a id="evidence-458"></a>[internal/gatewayruntime/frontend_drain.go](../internal/gatewayruntime/frontend_drain.go) — `BeginFrontendDrain`
459. <a id="evidence-459"></a>[internal/gatewayruntime/frontend_drain.go](../internal/gatewayruntime/frontend_drain.go) — `InstallFrontendContinuationGrant`
460. <a id="evidence-460"></a>[gateway/frontend_drain_storage_test.go](../gateway/frontend_drain_storage_test.go) — `TestReplicatedFrontendDrainAtomicEnforceAndRetire`
461. <a id="evidence-461"></a>[internal/gatewayruntime/scaling_frontend_drain_lifecycle_test.go](../internal/gatewayruntime/scaling_frontend_drain_lifecycle_test.go) — `TestScalingRetirementRequiresTerminalFrontendAckBeforeSafeToStop`
462. <a id="evidence-462"></a>[internal/gatewayruntime/frontend_drain_test.go](../internal/gatewayruntime/frontend_drain_test.go) — `TestFrontendDrainKeepsAcceptedNativeConnection`
463. <a id="evidence-463"></a>[internal/gatewayruntime/frontend_drain_test.go](../internal/gatewayruntime/frontend_drain_test.go) — `TestPreparedFrontendDrainRestartClosesAdmissionBeforeListenerAccept`
464. <a id="evidence-464"></a>[internal/migrationbudget/budget.go](../internal/migrationbudget/budget.go) — `Budget`
465. <a id="evidence-465"></a>[internal/migrationbudget/budget.go](../internal/migrationbudget/budget.go) — `DefaultConfig`
466. <a id="evidence-466"></a>[internal/migrationbudget/scheduling.go](../internal/migrationbudget/scheduling.go) — `SchedulingLatencyProbe`
467. <a id="evidence-467"></a>[cmd/vibedb-shard/rf3_migration_pressure.go](../cmd/vibedb-shard/rf3_migration_pressure.go) — `startMigrationPressureSampler`
468. <a id="evidence-468"></a>[internal/migrationbudget/pressure_test.go](../internal/migrationbudget/pressure_test.go) — `TestPressureDownshiftsPausesAndRecoversWithHysteresis`
469. <a id="evidence-469"></a>[internal/migrationbudget/scheduling_test.go](../internal/migrationbudget/scheduling_test.go) — `TestSchedulingPressureDownshiftsWithoutPausing`

</details>

## Regenerate

1. Change `internal/featurestate/manifest.go` and cite production code or an executable test.
2. Run `go generate ./internal/featurestate`.
3. Run `go test ./internal/featurestate`. The test rejects stale output, invalid state
   transitions, duplicate rows, and missing evidence files.

See the [embedded capability matrix](capabilities.md) for local entry points and [distributed
operations](operations/distributed.md) for runtime behavior.
