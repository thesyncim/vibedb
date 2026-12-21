# Exactly-once writes

[Documentation](../README.md) / [Design](README.md) / Exactly-once writes

Your counter shows 41. You send an increment and lose the connection
before the reply. A read of 42 cannot tell you whether your increment
succeeded if other clients can also increment the counter.

**Identify the attempt before sending it.** A retry needs evidence
about that specific write.

**Invariant.** One request identity has at most one outcome, and sending
the same identity and bytes again never applies the write a second time,
whichever gateway receives it and however many leaders changed in
between. While the record is retained the retry resolves to the recorded
commit or abort. After it is acknowledged and collected, the issuer's
high-water mark rejects the retired sequence. The same identity with
different bytes is refused.

| Interface | What to keep | How to resolve a lost reply |
| --- | --- | --- |
| Replicated `exec_batch` | Request identity and canonical bytes | Resend both unchanged. |
| [PostgreSQL autocommit](#postgresql-autocommit-writes) | Application operation key stored atomically with the change | Reconcile by key before submitting another statement. A reconnect creates a new attempt. |
| [Interactive transaction](distributed-transactions.md) | Application operation key and transaction result | Check the outcome of the whole transaction. The request ledger cannot replay a conversation. |

The examples here concern replicated writes. The [Go session protocol](../reference/native-wire.md) has its own request framing.

## Retry contract

| Outcome | Meaning | Required action |
| --- | --- | --- |
| Final commit or abort | The result is retained. | Record it, then acknowledge coordinated work to allow collection. |
| `ErrDurableSQLNotAdmitted` | This attempt never entered Raft. | Replan against the current catalog. |
| `ErrDurableSQLAdmissionBackpressure` (`53000`) | The ledger refused creation for lack of space. | Retry later. |
| Lost reply, timeout or leader change | The write might have committed. | Resolve the original attempt. Keep the same identity and bytes. |
| Guard or intent conflict with confirmed abort | The state machine rejected the attempt. | Recheck the condition. Give any new attempt a new identity. |
| Data refusal (`23505`, `23502`, `23514`) | Duplicate key, unique index conflict, missing value or type error. | Correct the input. |
| `ErrDurableRequestExpired` (SQL `ErrDurableSQLExpired`, `40001`) | Recovery retired an unsealed plan without executing it. | Advance the issuer sequence. The PostgreSQL outbox handles this case automatically. |

## Direct vs coordinated lanes

```mermaid
flowchart LR
    W[Durable write] --> Single{"Touches 1 Raft group<br/>& direct eligible?"}
    Single -- yes --> D["Direct lane<br/>1 proposal to data group"]
    Single -- no --> C["Coordinated lane<br/>request ledger + txn waves"]
```

Each path owns its own sequence counter. A retry stays on the path
that admitted the original write.

**Direct.** `DirectMutate` needs one consensus entry. Transaction
control on the data group stores the result. There is no request
ledger, route gate or intent. For eligible primary-key updates, the
leader read supplies the old row. The gateway computes the new row
once and checks the old length and SHA-256 at apply. A
[split receipt](#direct-write-retries-after-a-split) can establish
the result even after the original group retires.

**Coordinated.** Multi-group writes, global index updates and
`exec_batch` use `DurableRequestService`. An authorized frontend can
read the replicated plan and continue another frontend's work.

## Request identity and ledger lifecycle

`requestledger.RequestKey` binds authenticated principal, 128-bit request ID,
tenant digest, and contiguous `(issuer epoch, lane, sequence)`. Sequence
admission fuses with request-head creation; an issuer high-water mark rejects
retired sequences so GC'd requests can never resurrect.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Planning: Create + issuer seq
    Planning --> Sealed: immutable recipe pages (≤1 GiB)
    Planning --> Expired: planning lease passed (applied index)
    Expired --> Acked: retired as not executed
    Sealed --> Terminal: result, ACK capability and pin release w/ cert, one entry
    Terminal --> Acked: caller proves ACK capability
    Acked --> [*]: bounded GC (256 rows/step)
```

Sealing freezes the plan. Recovery can continue the recorded steps even
when a new planner would choose different participants. Each batch of steps
is called a wave. The ledger records a pending wave before sending it and
advances only after it has evidence of the outcome.

### What happens if ownership changes mid-write?

1. Each participant checks schema, routing, ownership and membership before
   accepting work. A stale command cannot mutate a new owner.
2. If a reply was lost, recovery first has to account for the original
   command. A route update alone cannot prove that the command failed.
3. Recovery can refresh a covered route within the same group and allocation.
   It cannot redirect a sealed write to an unrelated group. If a split moved
   the keys away, the request can abort. See [remaining stalls](#limitations).

### How controllers share work

An execution pin identifies the controller currently driving a request.
The replicated commit clock determines when another controller can take
over. Local time merely helps a gateway decide when to try. See
[entry timestamps](reads-and-time.md#entry-timestamps-and-the-commit-clock).

Two indexes answer different recovery questions. A scan of active pins
finds current holders. The open-request index also finds unfinished work
without a live pin. The ledger creates that index entry with the request
head and removes it when the request becomes terminal or retires after
expiry. A retry of a completed wave uses the recorded continuation.

The [ledger implementation](../../internal/requestledger/) defines the
batch limits and transitions. [Topology changes](topology-changes.md)
explains why unresolved transactions can delay a split.

### Ledger byte accounting

The ledger keeps part of its capacity available for cleanup. Before
creating a request it reserves space for three things.

1. The request head and its open-request index entry.
2. The plan and one active wave, including abort and conflict branches.
   A multi-step plan reserves the largest individual target and command
   size times the wave width (two to four), up to 512 KiB. A serial plan
   reserves that size once.
3. The records needed to finish, acknowledge and retire the request.

Every gateway can derive the same bound from the plan. A command over
16 MiB fails at admission. A staged payload larger than its reservation
fails with `ErrDurableRequestPayloadOverReservation`. The terminal transition
releases the reservation.

For example, the two-target test reserves 11,325 bytes. With a 64 MiB
capacity, an 8 MiB cleanup reserve and a 545-byte issuer record, that gives
room for 5,184 requests of this size. Recalculate for your workload using
the [ledger budget](../operations/capacity-planning.md#request-ledger-budget).

### Stalled requests

When the gateway cannot advance, it returns
`ErrDurableRequestUnresolved` joined with a more specific cause.
It rereads the head and continues only from verified progress.
Use [stall metrics](../operations/observability.md#durable-request-stall-reasons)
to distinguish these cases.

| Ledger result | Error | Meaning |
| --- | --- | --- |
| 13 | `ErrDurableRequestConflict` | Identity, revision or expected bytes differ. |
| 14 | `ErrDurableRequestCapacity` | The request cannot fit. |
| 15 | `ErrDurableRequestLedgerNotFound` | The ledger could not be found. |
| 16 | `ErrDurableRequestStaleHome` | The request's ledger location changed. |

Other causes include a changed manifest, payload or route, participant
refusal, unavailable pin session, competing controller and a payload
that exceeds its reservation.

A negative prepare vote takes the abort path immediately. The coordinator
aborts, fences and releases participants. An intent conflict reports
`ResultIndexConflict` and leaves the original owner untouched. A data
refusal follows the same path. The continuation saves the first data
error for SQL, but the terminal record retains only the abort. Replaying
that terminal or resuming after the last wave can therefore return
`40001` even when the first caller saw a constraint error.

### Abandoned requests

Suppose a gateway dies halfway through uploading a plan. Can another
gateway execute it? **Only a sealed plan can run.** Before sealing, the
client can resume the upload while the planning lease holds. After
expiry, recovery can retire the attempt as never executed.

#### Find work

A controller scans one bounded page of each range's open-request index.
It compares two consecutive observations of that page. A changed head
revision, next step, pin controller epoch or pin lease revision indicates
progress. A live pin prevents takeover. A quiet group's clock hint can
trigger an attempt, but replicated apply checks expiry against the
commit clock. Losing the observations costs another scan.

Scheduled passes run under the controller lease. A capacity refusal
also signals an immediate pass on the affected range. Passes for one
range run serially and coalesce an extra signal. Each pass limits its
attempts, defers previously waiting requests behind other candidates
and keeps its cursor at the first unattempted request. Even consecutive
demand passes need both observations.

#### Resume or retire

| Head state | Action |
| --- | --- |
| Sealed | Call `DurableRequestService.Replay` with the pin identity from the scan. Use revision checks on every step. Leave acknowledgment to the client. |
| Planning, lease expired | Apply `ExpirePlanning`. No pin or participant command can precede sealing. |
| Expired | Run `CleanupPlanning` in chunks of at most 16 pages. Then call `RetireExpiredPlanning`. |

The production planning span is 1,048,576 applied entries on the
ledger group. A packed page append that leaves the head in planning
[renews the lease](../../internal/requestledger/head_page.go) from
the applying index. The ledger also supports an optional commit-clock
duration. An index-only lease can remain open on a quiet group even
after many recovery scans. See the [apply tests](../../internal/replicatedstate/request_ledger_planning_lease_test.go).

An expired head stays indexed through cleanup. Retirement removes the
head and open-request entry, releases the reservation and marks the
sequence collected in one atomic step. A prepaid tombstone proves that
this identity never executed. Its result, acknowledgment and release
digests use a separate domain. Reopen and snapshot checks require a
collected revision two past the terminal revision and no other request
rows. The issuer can advance past this sequence.

Further attempts to create, restart, expire, acknowledge or collect the
retired identity conflict at the ledger. Service calls to `Begin`,
`Execute`, `Replay` and `Acknowledge` return
`ErrDurableRequestExpired`, even if the caller changed the bytes.

#### A client returns during takeover

A gateway skips requests its own `Begin`, `ExecuteBegun` or `Replay`
is driving. It counts skips in `vibedb_txn_recovery_skipped_local_total`.
Direct writes bypass this check. A new call can race the scan, and a
different gateway cannot see this local set.

If another controller advances the head, the caller follows the new
revision. If it loses the pin before the head advances, it rereads the
head with pauses from 5 to 250 ms until it sees the terminal result or
acknowledgment. Both controllers converge on the same revision, result
digest and acknowledgment token. A caller whose context ends first gets
`ErrDurableRequestUnresolved`. Recovery passes and calls without a
cancellable context report the lost pin immediately.

The driver classifies each attempt as resolved, advanced, live, waiting
or stuck. It tries to abort deterministic pre-commit stalls unless
automatic abort is disabled. A stuck request is logged once and waits
for a new head revision or catalog generation.

After a confirmed abort, recovery releases reachable participants even
if a split or partition hides another participant. The coordinator and
execution pin stay in place until every required release is confirmed.
A temporary route lookup failure or a missing ledger head during cleanup
schedules a fresh scan. This retry needs no catalog change. A persistent
route mismatch with no proof of non-admission can still block retirement.

The driver reuses one page of observation metadata per active ledger range.
It drops that storage on an empty scan and avoids starting an attempt timer
when every planning lease on a page is still live. To measure this part of
the driver without Raft or network traffic, run
`go test ./gateway -run '^$' -bench '^BenchmarkDurableRequestRecoveryLivePage$' -benchmem`.
Each iteration checks 64 live plans twice.

Check [recovery metrics](../operations/observability.md#transaction-recovery)
and the [reason table](#limitations).

## PostgreSQL autocommit writes

The gateway writes an autocommit request to a local journal before driving
it. This lets the gateway recover the same attempt across a leader change.
PostgreSQL provides no request ID that a reconnecting client can reuse.

| Gateway outcome | What happens to the journal |
| --- | --- |
| Every invocation refused before admission | The gateway drops the recipe before returning `40001` for this case. |
| Any invocation may have been admitted | The gateway retains the recipe and returns `40003`. It settles the attempt before the next statement. |

A refusal on the last invocation cannot rule out an earlier commit. The
[statement error handler](../../internal/gatewayruntime/pgwire_write.go)
also retains recipes recovered from disk.

## Moving a request-ledger range

A ledger split moves the records that let clients resolve retries.
The parent keeps serving during the initial copy. **After the permanent
freeze, finish the transfer even if the original controller dies.**
Releasing the old gate could let two owners decide one request.

### Prepare the transfer

1. Upgrade every voter to support permanent freeze, terminal
   acknowledgment reservations and split receipts.
2. Enroll two private RF3 groups. Keep the file-to-voter mapping stable.
3. Supply the source machine and a durable topology session. Choose how
   to provision all six successor voters before starting.

On Unix, give [`RequestLedgerSplitController.Run`](../../gateway/replicated_request_ledger_split_controller.go)
a [`Workspace`](../../gateway/replicated_request_ledger_split_workspace.go)
with a private directory per split and a secret 32-byte key stored outside
that directory. Provide `Plan` on the first run. The controller locks the
directory, creates both staging tables and the transfer journal, and saves
an authenticated plan before freezing the source. It checks group bindings,
range identities and voter order against the current catalog on reopen.
The same workspace cannot run two transfers concurrently.

To schedule splits automatically, register the prepared controllers in
`gatewayruntime.Config.LedgerSplits`. The [scheduler](../../gateway/replicated_request_ledger_split_schedule.go)
checks each enrolled source at startup and on the controller interval.
It starts a transfer when resident and reserved bytes reach 80% of
capacity after subtracting the cleanup reserve. A saved plan or permanent
freeze triggers recovery even below that threshold. Each pass runs at
most one transfer and rotates through the enrolled ranges.

With a controller lease, the current holder rechecks its epoch before
freezing the source, starting successors and publishing ownership. A
replacement needs access to the matching plan, stores and keys. The lease
does not move the files to another host. The source remains fenced during
final verification and any retries after freeze.

For local provisioning, enroll fresh members at incarnation 1. Configure
[`Voters`](../../gateway/replicated_request_ledger_split_voters.go) with a
capacity budget, six persistent WAL keys in catalog order and an
`Attach` callback. Leave `Successors` and `StartSuccessors` empty. The
controller creates a WAL and SQL store per voter inside the workspace,
authenticates their identities on reopen and checks the pairs before
freeze. A missing voter directory after freeze requires repair. Recreating
a member could lose a durable vote. Keep these directories while the
groups serve traffic. The authenticated host must accept all six runtimes
together, own them after success and restore serving groups on normal
startup. Retain the same `Voters` instance across live publication retries.
A restart can reclaim an incarnation only while its WAL is pristine.
After a voter persists Raft activity, a process failure before publication
requires host recovery with a new certified incarnation.
For externally managed storage, supply the six `Successors` and an
idempotent `StartSuccessors` callback instead.

### Restart after interruption

Call `Run` with the same workspace and voter keys or reopened machines.
Leave `Plan` empty to load the authenticated plan. A verified permanent
freeze permits recovery without the original topology session. With
that session, the controller settles any matching pending freeze command.
If you manage storage without a workspace, retain the plan and pass
`Stages` and `Journal` directly.

### Check the handoff

1. The controller checks identities and capacity before fencing the source.
   It copies both halves from a pinned cut while the parent serves traffic.
   The authenticated journal records the source fence and image digests.
2. Private imports use bounded WAL transactions. One half may span many
   batches. Each individual row and the control metadata must fit the
   destination limits. A partially installed root refuses normal open.
   Use `Options.ResumeLedgerBootstrap` only for private recovery. The worker
   verifies the stored prefix before resuming.
3. The topology authority freezes the parent. Open requests, active
   transactions and execution pins block this step. Terminal requests
   awaiting acknowledgment move with their reserved space. Their ACK
   tokens remain valid after the successor restarts. After a
   successful freeze the parent cannot accept new ledger writes. Never
   release its gate. An intervening ledger write invalidates reuse of
   the earlier source cut.
4. The controller verifies all six child roots, starts the private voters
   and checks linearizable reads of the frozen parent and both child gate
   records. A witnessed catalog compare-and-swap transfers ownership.
   If a reply is lost, resume the same plan. A pending command from
   another operation cannot be used to authorize the transfer.

An RF3 gateway can retry an explicitly refused Create or issuer open after
it observes the new certified range. It preserves the request identity and
rebuilds the pin for the successor. A lost response still requires outcome
resolution. An unrelated catalog change cannot authorize a second Create.

Local provisioning does not place files on remote hosts. The affected
range can wait between freeze and publication.
Cancellation after the permanent fence requires resuming the transfer.

## Direct write retries after a split

Suppose a direct write on A succeeded, the reply was lost and the
catalog now lists only A's children. Retry with the original identity.
The gateway looks for a **receipt** proving success. It never submits
another mutation to a child. This also applies when a child takes the
parent’s shard name. The group identity and certified lineage determine
which receipts can settle the request.

A local voter or archived record must match the authorization, tenant,
source, schema, issuer lane, sequence and command digest.

Before adopting a child, each voter archives the latest successful direct
result per lane and eligible abort receipts from the sealed parent.
Each 56-byte record contains a 16-byte lane ID, an eight-byte
little-endian result and a 32-byte seal. The receiver checks that IDs
are nonzero and strictly increasing, results are nonnegative and seals
are present. A partial record or invalid ordering prevents replacement.
Lookup verifies the seal against the exact request.

A remote transfer uses the authenticated split snapshot channel and binds
the operation, partition plan, admitted plan digest and child. After an
interruption the voter discards the partial file and restarts from another
source. It syncs the completed archive before publishing it.

Each inventory writes at most one `split-receipts.tmp` file. After a
crash the next exclusive owner removes that file and syncs the directory
before opening the inventory. This requires no scan of archive history.
Temporary files from older builds with per-archive names are outside
this cleanup.

A retry compares the incoming records with the published file in 32 KiB
blocks. An exact match keeps the file and any hard links, then syncs the
directory to finish a possibly interrupted rename. On the first difference
the writer copies the matched prefix into a new staging file and writes
the remaining data there. A change near the end costs a second read of
most of the old file.

RF3 uses 64 KiB chunks regardless of archive size. For receipt requests
only, the artifact length field retains the historical value 134217728
as a wire marker. The offset in the terminal receipt frame gives the
actual length. Both ends must support large streams to transfer more
than 128 MiB. File offsets must fit a signed 64-bit integer. Allow disk
space for both the current archive and its replacement until rename.
Ordinary split artifacts still require the exact declared length.

Suppose A splits into B, then B splits into C. Even after A and B leave
the catalog, C can establish continuity back to A. For each earlier split,
the catalog stores a 169-byte binary link with a parent identity digest, the
split operation, cutover digest, child ordinal and three voter identities.
The gateway recomputes the range, lineage and forwarding digests through
every link and checks that schema and security fences still match.
The [verification benchmark](../../gateway/split_receipt_path_test.go)
measured 0.98 µs for one split, 3.52 µs for four and 6.49 µs for eight on
an Apple M4 Max. All three ran without heap allocations. These times cover
the proof calculation alone, excluding catalog traversal, disk and network.

If the local archive is missing, the gateway can ask surviving archive
holders and current descendant voters over mutual TLS. It resolves saved
voter identities for every intermediate child from the requested parent
to the leaf. A bounded list skips repeated directory lookups for the same
node and incarnation along that path. A restarted node has a new
incarnation and requires a separate lookup. The gateway only contacts
nodes with a matching incarnation in the
active catalog. If the catalog changes during a lookup, recovery discards
the result and can retry against the new generation.

### Keeping receipts through later splits

When B splits again, each new C voter with a source route and an adoption
inventory preserves the earlier archives on B’s certified path before
recording adoption. A local parent file gets a hard link. Otherwise the
voter requests each missing file from B’s replicas over the authenticated
snapshot channel. The request binds the child and admitted plan to the
ancestor’s group and relation manifest digest. The source must be sealed.
A schema or security fence change stops inheritance across that boundary.

The voter stores each inherited file under `split-history-<digest>`.
A lookup checks the direct file first. If that file is torn or lacks
the exact receipt, the voter checks its inherited file against the same
challenge. Failure of both checks leaves the outcome unknown.

Each voter caches up to four pairs of direct and inherited files.
It keeps the last verified record for each open file and verifies the
full challenge again on every retry. For larger files it also keeps up
to 63 lane IDs and one block of up to 32 records. This search data uses
less than 3 KiB per file before allocator rounding, regardless of archive
size. File replacement drops the corresponding cached search data.
A transfer keeps its original file open while the receiver reads. A
replacement can publish immediately. The old file releases its disk
space once its last open handle and hard link are gone.

Completed files survive a restart and can supply the next split without
the earlier groups. The receiver uses one transfer buffer and one
temporary file at a time. Budget local disk for the inherited archives
and transfer time for each missing file. The number of files grows with
the number of distinct ancestors. Published archives are never deleted based on age.

If an expected file is missing from every source voter, adoption stops.
Restore a verified copy on a source voter and retry. An older catalog
that never saved a needed link cannot reconstruct it. If no reachable
holder has a matching receipt, the outcome remains unknown.

The [loopback receipt benchmark](../../cmd/vibedb-shard/rf3_receipt_lookup_test.go)
measures a single proof read including the archive read. It excludes
challenge construction and pool checkout. On an Apple M4 Max, a reused
mutual TLS stream allocated zero bytes after warmup. Pool contention can
still allocate cancellation hooks.

Fresh connections reuse the parsed local leaf and omit a trailing
self-signed CA from the wire. Each handshake still verifies the peer chain
against the current roots. With a leaf and self-signed CA on both sides,
a fresh dial and proof read dropped from about 1,273 to 1,139 allocations
(165 kB to 150 kB). The [56 KiB archive benchmark](../../cmd/vibedb-shard/rf3_split_receipts_test.go)
dropped from about 1,300 to 1,164 allocations. It includes a new mutual TLS
connection and syncs both the file and directory. It excludes source export.

## Limitations

- Interactive SQL transactions can prepare, validate and resolve up to
  four groups concurrently. Eligible sealed SQL requests submit up to four
  [prepare or commit proposals](distributed-transactions.md#fused-commit-protocol)
  at once. Larger commands keep single-step waves. After a confirmed abort, recovery can fence and
  release up to four independent targets at once.
- Recovery refreshes certified ledger ranges each pass and restarts scans
  when boundaries change. A transfer worker can checkpoint both
  private successor tables from one pinned Raft cut while writes continue.
  It reconciles changed rows and deletions, verifies both images and
  flushes them before recording their digests and successor identities in
  an authenticated journal. Recovery verifies the images against that
  record. A stale cut, open request or active execution pin prevents
  handoff. Only a [certified ownership change](#moving-a-request-ledger-range)
  enables traffic on the children.
- Recovery retains prepared state when it cannot prove the outcome.
  Check `vibedb_txn_recovery_stuck{reason}` and preserve the request digest,
  phase and wave from the logs.

| Reason | What recovery can do |
| --- | --- |
| `route_mismatch` | After a confirmed coordinator abort, the ledger can prove that a missing target never received a prepare wave. For an admitted target, recovery needs a matching release from the original group or a certified split archive. |
| `descriptor_mismatch` | If routing changes during a multi-command manifest, recovery can abort a staging coordinator. It cannot replace the recorded descriptor. |
| `payload_mismatch` | With a durable first chunk, recovery can restore older serving fences and verify the full payload against its original digest. A missing first chunk or a changed body can still prevent reconstruction. |

If A began the transaction before B was dropped, recovery checks the
coordinator decision and the ledger's prepare order. It may skip B only
when B could never have received a prepare. A conflicting cancellation
and release are insufficient proof. Recovery reads B through ReadIndex and
checks the transaction ID, coordinator identity and allocation, mutation
digest, release revision and, for a cancellation fence, target ordinal.

If a split changed the ownership fences but preserved the original group
and shard incarnation, recovery can still read a prior release or retired
abort there. It sends no mutation through the changed route.

If the original group has left the catalog, a certified descendant can
identify a surviving split archive. The gateway checks the split lineage,
schema and security fences before it reads that archive. The receipt must
match the transaction, execution pin and mutation digest.

A remote receipt probe gets at most one second and half the remaining
request time. This leaves time to try another voter if the first one
stops responding. A timeout never counts as proof. For the same abort
challenge the gateway remembers up to twelve locations per lookup,
including local storage. It identifies a remote voter by node and
incarnation, so a restarted voter gets a fresh probe. Sibling ranges
can share an abort challenge only while the protection epoch and
active policy generation agree. Once the list fills, the search
continues without remembering additional voters.

- A participant receipt also binds the coordinator group, incarnation and
  allocation. A cancellation fence must match the target ordinal. Recovery
  uses this evidence only after a durable coordinator abort.
- A coordinator receipt requires both its released local target and a
  retired abort at the same cut. It binds the original target count.
  A staging or committed coordinator cannot supply this proof.

For a [paged target](paged-transaction-targets.md), recovery checks that
the target is released, every staged page has been removed and the revision
matches the stage and release counts. A refusal on the first page leaves a
vote with no staged pages. The archive exporter also checks the final
operation and verifies that no mutation or intent bytes remain. It emits
one receipt per target regardless of page count.

If a durable abort leaves pages on the original writable route, the
gateway checks the transaction, coordinator allocation and page-chain
root. It resumes at the first unreleased page and removes one page per
proposal. After the last page it reads the target again to confirm the
terminal revision and counts. A lost reply leaves the request open for
the next pass. A changed route can supply evidence only.

An interactive gateway reconnecting after a decision checks the recorded
outcome in both directions. A committed target cannot satisfy an abort
retry, even if the commit changed zero rows.

The gateway keeps the request open if it cannot establish a required
release. Examples include missing or torn archives, receipts omitted by
older exporters and records reclaimed before the split. The expected
mutation digest must match the page-chain root. Recovery cannot substitute
a digest of an unpaged batch or finish a partial release from a receipt.
A split certificate alone cannot establish an outcome.

Recovery continues releasing reachable participants after a durable abort.
A committed decision cannot be converted to an abort. A new request ID cannot release the old state.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A split exports a released abort and rejects a prepared or unretired record. | [TestSplitAbortReceipt](../../internal/replicatedstate/split_abort_receipt_test.go) |
| After a checkpoint and reopen at each page, a paged release produces evidence only after cleanup. A local coordinator must also retire its abort. | [TestPagedSplitAbortReceipt](../../internal/replicatedstate/split_abort_receipt_test.go) |
| The original group has left the catalog and a child voter holds the receipt. | [TestArchivedAbortAfterParentRemoval](../../gateway/replicated_split_abort_test.go) |
| A terminal outcome is replayed from replicated state alone, by a gateway that never saw the request. | `TestDurableRequestServiceReplaysTerminalFromReplicatedStateOnly` in [replicated_request_service_test.go](../../gateway/replicated_request_service_test.go) |
| The ledger admits exactly the number of requests its byte arithmetic predicts (11,325 bytes each, 5,184 in the development budget). | `TestDurableRequestLedgerBudgetAdmitsExactlyItsArithmetic` in [replicated_request_ledger_budget_test.go](../../gateway/replicated_request_ledger_budget_test.go) |
| Recovery replays a request abandoned before its execution pin. | `TestDurableRequestRecoveryReplaysRequestAbandonedBeforePin` in [replicated_request_recovery_wire_test.go](../../gateway/replicated_request_recovery_wire_test.go) |
| Recovery never attempts a request a local call is driving. | `TestDurableRequestRecoveryNeverAttemptsALocallyDrivenRequest` in [replicated_request_recovery_live_test.go](../../gateway/replicated_request_recovery_live_test.go) |
| Recovery aborts a stall that can never clear before commit, and never turns a committed coordinator into an abort. | `TestDurableRequestRecoveryAutoAbortsDeterministicStuckStalls` and `TestDurableRequestRecoveryAbortStuckPreservesCommittedCoordinator` in [replicated_request_recovery_abort_test.go](../../gateway/replicated_request_recovery_abort_test.go) |
| A direct write's result is found through a split receipt. | `TestSplitReceiptPath` in [split_receipt_path_test.go](../../gateway/split_receipt_path_test.go) |

## Source map

- Ledger & apply: [internal/requestledger/types.go](../../internal/requestledger/types.go), [internal/requestledger/accounting.go](../../internal/requestledger/accounting.go), [internal/replicatedstate/request_ledger_apply.go](../../internal/replicatedstate/request_ledger_apply.go)
- Live-payload bound: [gateway/replicated_request_payload_bound.go](../../gateway/replicated_request_payload_bound.go)
- Recovery driver: [gateway/replicated_request_recovery.go](../../gateway/replicated_request_recovery.go), [gateway/replicated_request_recovery_service.go](../../gateway/replicated_request_recovery_service.go), [internal/requestledger/not_executed.go](../../internal/requestledger/not_executed.go)
- Service, gates & pins: [gateway/replicated_request_service.go](../../gateway/replicated_request_service.go), [gateway/replicated_request_stall.go](../../gateway/replicated_request_stall.go), [internal/routegate/machine.go](../../internal/routegate/machine.go), [internal/executionpin/transition.go](../../internal/executionpin/transition.go)
- Active-pin scan: [internal/replicatedstate/execution_pin_read.go](../../internal/replicatedstate/execution_pin_read.go), [shardservice/replicated_execution_pin_scan.go](../../shardservice/replicated_execution_pin_scan.go), [gateway/replicated_native.go](../../gateway/replicated_native.go)
- Open-request scan: [internal/requestledger/open_request_index.go](../../internal/requestledger/open_request_index.go), [internal/replicatedstate/request_ledger_open_scan.go](../../internal/replicatedstate/request_ledger_open_scan.go), [shardservice/replicated_open_request_scan.go](../../shardservice/replicated_open_request_scan.go)
- Direct lane & pgwire outbox: [gateway/replicated_direct_mutation.go](../../gateway/replicated_direct_mutation.go), [internal/gatewayruntime/pgwire_write.go](../../internal/gatewayruntime/pgwire_write.go)
- Chaos gates: [`durable-rf3-external.yml`](../../.github/workflows/durable-rf3-external.yml), [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml)
