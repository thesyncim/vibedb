# Exactly-once writes

[Documentation](../README.md) / [Design](README.md) / Exactly-once writes

When a client loses its connection before receiving the reply to a write,
subsequent reads cannot distinguish a committed write from an aborted one if
concurrent clients also modify the same key. Idempotent retry therefore
requires binding each logical attempt to a durable request identity before
dispatching it.

**Invariant.** Each request identity resolves to at most one outcome, and
replaying the same identity and canonical bytes never applies the write a
second time regardless of which gateway handles the retry or how many leaders
changed in the interim. While the record remains retained, retries return the
recorded commit or abort; once acknowledged and garbage-collected, the
issuer's high-water mark rejects the retired sequence. Reusing an identity
with different bytes is rejected.

| Interface | Retained state | Lost-reply resolution |
| --- | --- | --- |
| Replicated `exec_batch` | Request identity and canonical bytes | Resend both unchanged. |
| [PostgreSQL autocommit](#postgresql-autocommit-writes) | Application operation key stored atomically with the change | Reconcile by key before issuing another statement; reconnecting creates a new attempt. |
| [Interactive transaction](distributed-transactions.md) | Application operation key and transaction result | Check the outcome of the whole transaction; the request ledger cannot replay an interactive session. |

The mechanisms below govern replicated writes; the
[Go session protocol](../reference/native-wire.md) specifies its own request
framing.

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

Each lane maintains an independent sequence counter, and retries remain on the
lane that admitted the original write.

**Direct.** `DirectMutate` commits in a single Raft entry, storing the outcome
inside the data group's transaction control without touching the request
ledger, route gate, or intent table. For eligible primary-key updates, the
leader read fetches the prior row, the gateway computes the new row once, and
apply verifies the prior row's length and SHA-256. A
[split receipt](#direct-write-retries-after-a-split) can prove the outcome
even after the original group retires.

**Coordinated.** Multi-group writes, global-index updates, and `exec_batch`
route through `DurableRequestService`, allowing any authorized frontend to
read the replicated plan and finish another frontend's work.

## Request identity and ledger lifecycle

`requestledger.RequestKey` binds the authenticated principal, 128-bit request
ID, tenant digest, and contiguous `(issuer epoch, lane, sequence)`. Sequence
admission fuses with request-head creation, and an issuer high-water mark
rejects retired sequences so garbage-collected requests can never resurrect.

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

Sealing freezes the plan so recovery can replay the exact recorded steps even
when a fresh planner would pick different participants. Each batch of steps
forms a wave; the ledger persists each pending wave before dispatch and
advances only after observing evidence of its outcome.

### Ownership changes mid-write

1. Every participant validates schema, routing, ownership, and membership
   before admitting work, preventing stale commands from mutating a new owner.
2. When a reply is lost, recovery must account for the original command first;
   a route change alone cannot prove the command never applied.
3. Recovery may refresh a covered route within the same group and allocation,
   but cannot redirect a sealed write to an unrelated group. If a split moved
   the target keys away, the request may abort (see
   [remaining stalls](#limitations)).

### How controllers share work

An execution pin records which controller currently drives a request, and the
replicated commit clock governs when another controller may take over (local
clocks only schedule retry attempts; see
[entry timestamps](reads-and-time.md#entry-timestamps-and-the-commit-clock)).
Two indexes divide recovery work: the active-pin index locates current
holders, while the open-request index locates unfinished work even without a
live pin (inserted alongside the request head and deleted when the request
becomes terminal or retires on expiry). Retrying a completed wave returns the
recorded continuation. Batch limits and state transitions are defined in
[internal/requestledger](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/requestledger), and
[topology changes](topology-changes.md) details why unresolved transactions
delay splits.

### Ledger byte accounting

The ledger reserves a cleanup buffer out of total capacity and charges each
created request for three components:

1. The request head and its open-request index entry.
2. The plan and one active wave, including abort and conflict branches.
   Multi-step plans reserve the largest single target-and-command size times
   the wave width (2 to 4), capped at 512 KiB; serial plans reserve it once.
3. Records required to finish, acknowledge, and retire the request.

Every gateway derives the identical bound from the plan. Commands above 16 MiB
fail admission, staged payloads exceeding their reservation fail with
`ErrDurableRequestPayloadOverReservation`, and the terminal transition frees
the reservation.

In the two-target test, each request reserves 11,325 bytes; inside a 64 MiB
ledger with an 8 MiB cleanup reserve and a 545-byte issuer record, that fits
5,184 concurrent requests. Compute workload-specific headroom using the
[ledger budget](../operations/capacity-planning.md#request-ledger-budget).

### Stalled requests

When progress stalls, the gateway returns `ErrDurableRequestUnresolved`
wrapped with a specific cause, re-reads the head, and resumes strictly from
verified state. Track causes with
[stall metrics](../operations/observability.md#durable-request-stall-reasons):

| Ledger result | Error | Meaning |
| --- | --- | --- |
| 13 | `ErrDurableRequestConflict` | Identity, revision or expected bytes differ. |
| 14 | `ErrDurableRequestCapacity` | The request cannot fit. |
| 15 | `ErrDurableRequestLedgerNotFound` | The ledger could not be found. |
| 16 | `ErrDurableRequestStaleHome` | The request's ledger location changed. |

Additional causes include changed manifests, payloads, or routes, participant
refusals, unavailable pin sessions, competing controllers, and payloads
exceeding reservations.

A negative prepare vote enters the abort path immediately, fencing and
releasing participants. Intent conflicts report `ResultIndexConflict` without
disturbing the existing owner, and data refusals follow the same path; the
continuation records the initial SQL data error, though the terminal record
retains only the abort, so replaying that terminal or resuming after the final
wave can return `40001` even when the first caller observed a constraint error.

### Abandoned requests

**Only a sealed plan may execute.** If a gateway dies while uploading a plan,
the client can resume the upload until the planning lease expires, after which
recovery retires the attempt as never executed.

#### Find work

Controllers scan one bounded page of each range's open-request index and
compare two consecutive observations of that page; changes in head revision,
next step, pin controller epoch, or pin lease revision signify forward
progress. Live pins block takeover, and while a quiet group's clock hint may
trigger an attempt, replicated apply enforces expiry strictly against the
commit clock (losing cached observations costs one extra scan).

Scheduled passes execute under the controller lease, and capacity refusals
trigger an immediate pass on the affected range. Passes per range serialize
and coalesce duplicate signals, capping attempts per pass, deferring previously
waiting requests behind other candidates, and anchoring the cursor at the
first unattempted request; even consecutive demand passes require both
observations.

#### Resume or retire

| Head state | Action |
| --- | --- |
| Sealed | Call `DurableRequestService.Replay` with the pin identity from the scan. Use revision checks on every step. Leave acknowledgment to the client. |
| Planning, lease expired | Apply `ExpirePlanning`. No pin or participant command can precede sealing. |
| Expired | Run `CleanupPlanning` in chunks of at most 16 pages. Then call `RetireExpiredPlanning`. |

The production planning lease spans 1,048,576 applied entries on the ledger
group; packed page appends leaving the head in planning
[renew the lease](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/requestledger/head_page.go) from the applying
index (an optional commit-clock duration is also supported). On a quiet group,
an index-only lease can stay open across many recovery scans; see the
[apply tests](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/request_ledger_planning_lease_test.go).

Expired heads stay indexed throughout cleanup. Retirement atomically deletes
the head and open-request entry, releases the reservation, and marks the
sequence collected behind a prepaid tombstone proving the identity never
executed (its result, acknowledgment, and release digests use a separate
domain). Reopen and snapshot checks enforce a collected revision two past the
terminal revision with no leftover request rows, allowing the issuer to advance
past the retired sequence. Any later `Create`, restart, expire, acknowledge,
or collect conflicts at the ledger, and `Begin`, `Execute`, `Replay`, and
`Acknowledge` return `ErrDurableRequestExpired` even if the caller altered
the bytes.

#### A client returns during takeover

Gateways skip requests currently driven by their own `Begin`, `ExecuteBegun`,
or `Replay` calls, counting skips in `vibedb_txn_recovery_skipped_local_total`
(direct writes bypass this filter, new calls can race the scan, and remote
gateways cannot inspect another gateway's local set).

If another controller advances the head, the original caller follows the new
revision; if it loses the pin before the head advances, it polls the head with
5 to 250 ms backoff until reaching the terminal result or acknowledgment,
converging on the identical revision, result digest, and acknowledgment token.
Expired caller contexts return `ErrDurableRequestUnresolved`, while recovery
passes and non-cancellable calls report the lost pin immediately.

The driver classifies each attempt as resolved, advanced, live, waiting, or
stuck, automatically aborting deterministic pre-commit stalls unless disabled
and logging stuck requests once until a new head revision or catalog
generation appears. After a confirmed abort, recovery releases reachable
participants even when a split or partition hides another participant, keeping
the coordinator and execution pin in place until every required release is
confirmed. Temporary route-lookup failures or missing ledger heads during
cleanup schedule a fresh scan without requiring a catalog change, though
persistent route mismatches lacking proof of non-admission can still block
retirement.

The driver reuses one page of observation metadata per active ledger range,
releasing it on empty scans and skipping attempt timers when every planning
lease on a page remains live. To benchmark this loop without Raft or network
I/O (64 live plans checked twice per iteration), run
`go test ./gateway -run '^$' -bench '^BenchmarkDurableRequestRecoveryLivePage$' -benchmem`.
See [recovery metrics](../operations/observability.md#transaction-recovery) and
the [reason table](#limitations).

## PostgreSQL autocommit writes

Because PostgreSQL provides no client-supplied request identity across
reconnects, the gateway journals each autocommit request locally prior to
driving it so it can resolve the original attempt across leader changes:

| Gateway outcome | Journal handling |
| --- | --- |
| Every invocation refused before admission | The gateway drops the recipe before returning `40001`. |
| Any invocation may have been admitted | The gateway retains the recipe, returns `40003`, and settles the attempt before the next statement. |

A refusal on the last invocation cannot rule out an earlier commit; the
[statement error handler](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/pgwire_write.go)
likewise retains recipes recovered from disk.

## Moving a request-ledger range

Splitting a ledger range relocates the records clients rely on to resolve
retries. The parent continues serving during the initial copy, but **after the
permanent freeze the transfer must be completed even if the original
controller dies**—releasing the old gate could allow two owners to decide one
request.

### Prepare the transfer

1. Upgrade all voters to support permanent freeze, terminal acknowledgment
   reservations, and split receipts.
2. Enroll two private RF3 groups with stable file-to-voter mappings.
3. Supply the source machine, a durable topology session, and provisioning for
   all six successor voters before starting.

On Unix, pass [`RequestLedgerSplitController.Run`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_ledger_split_controller.go)
a [`Workspace`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_ledger_split_workspace.go)
holding a private per-split directory and an external 32-byte secret key,
supplying `Plan` on the first run. The controller locks the directory, creates
both staging tables and the transfer journal, persists an authenticated plan
before freezing the source, and checks group bindings, range identities, and
voter order against the current catalog on reopen (concurrent transfers cannot
share a workspace).

To automate splits, register controllers in `gatewayruntime.Config.LedgerSplits`.
The [scheduler](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_ledger_split_schedule.go)
inspects enrolled sources at startup and on each controller tick, starting a
transfer once resident plus reserved bytes reach 80% of usable capacity (after
subtracting the cleanup reserve), or recovering an existing plan or permanent
freeze even below that threshold; each pass executes at most one transfer,
rotating across enrolled ranges. Under a controller lease, the holder rechecks
its epoch before freezing the source, launching successors, and publishing
ownership (replacements need access to the matching plan, stores, and keys
because leases do not migrate files across hosts).

For local provisioning, enroll fresh members at incarnation 1 and configure
[`Voters`](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_ledger_split_voters.go) with a
capacity budget, six persistent WAL keys in catalog order, and an `Attach`
callback (leaving `Successors` and `StartSuccessors` empty). The controller
creates one WAL and SQL store per voter inside the workspace, validates their
identities on reopen, and verifies the pairs before freeze; losing a voter
directory after freeze requires repair rather than recreation (recreating a
member could drop a durable vote). The authenticated host must accept all six
runtimes together, own them on success, and restore serving groups on restart;
keep the same `Voters` instance across live publication retries. Restarts may
reclaim an incarnation only while its WAL remains pristine, and failures after
Raft activity persists require host recovery under a new certified incarnation.
Externally managed storage supplies the six `Successors` and an idempotent
`StartSuccessors` callback instead.

### Restart after interruption

Invoke `Run` against the same workspace and voter keys (or reopened machines)
with `Plan` empty to reload the authenticated plan. A verified permanent
freeze allows recovery without the original topology session; when supplied,
the controller also settles any matching pending freeze command. Workspaces
managed externally retain the plan and pass `Stages` and `Journal` directly.

### Check the handoff

1. Validate identities and capacity before fencing the source. Copy both
   halves from a pinned cut while the parent keeps serving, recording the
   source fence and image digests in the authenticated journal.
2. Import privately in bounded WAL transactions (a single half may span many
   batches, though each row and control metadata must fit destination limits).
   Partially installed roots refuse normal opens; only private recovery passes
   `Options.ResumeLedgerBootstrap`, verifying the stored prefix before
   resuming.
3. Freeze the parent via the topology authority (blocked by open requests,
   active transactions, and execution pins). Terminal requests awaiting
   acknowledgment migrate along with their reserved space, keeping their ACK
   tokens valid across successor restarts. Once frozen, the parent rejects all
   new ledger writes and its gate must never be released; any intervening write
   invalidates reuse of the earlier source cut.
4. Verify all six child roots, start the private voters, confirm linearizable
   reads of the frozen parent and both child gate records, and transfer
   ownership via a witnessed catalog CAS. On a lost reply, resume the same
   plan; pending commands from unrelated operations cannot authorize the
   transfer.

An RF3 gateway may retry an explicitly refused `Create` or issuer open after
observing the new certified range, preserving request identity and rebuilding
the pin for the successor; lost responses still require outcome resolution,
and unrelated catalog updates never authorize a second `Create`. Because
local provisioning cannot move files across hosts, affected ranges may pause
between freeze and publication, and cancellation after the permanent fence
always requires completing the transfer.

## Direct write retries after a split

If a direct write on group A succeeded, its reply was lost, and the catalog
now lists only A's children, retrying with the original identity searches for
a **receipt** proving the outcome rather than submitting another mutation to a
child (even if a child reused A's shard name). Group identity and certified
lineage govern which receipts may settle the request; local voters and
archived records must match authorization, tenant, source, schema, issuer
lane, sequence, and command digest.

Before adopting a child, each voter archives the latest successful direct
result per lane and eligible abort receipts from the sealed parent. Each
56-byte record stores a 16-byte lane ID, an 8-byte little-endian result, and a
32-byte seal; receivers require nonzero strictly increasing lane IDs,
nonnegative results, and present seals, rejecting partial records or invalid
ordering and verifying the seal against the exact request on lookup.

Remote transfers run over the authenticated split snapshot channel bound to
the operation, partition plan, admitted plan digest, and child. Interrupted
transfers discard the partial file and restart from another source, syncing
the completed archive before publication. Each inventory writes at most one
`split-receipts.tmp` file, which the next exclusive owner deletes (syncing the
directory) before opening the inventory without scanning history; legacy
per-archive temporary files lie outside this cleanup.

Retries compare incoming records against the published file in 32 KiB blocks:
exact matches keep the existing file and hard links (syncing the directory to
complete any interrupted rename), while the first difference copies the
matching prefix into a staging file and appends the remainder (so a late edit
costs a second read of most of the file). RF3 transfers 64 KiB chunks
regardless of archive size; for receipt requests only, the artifact-length
field keeps the legacy marker `134217728` while the terminal frame offset
carries the actual length (both ends must support large streams above 128 MiB,
offsets must fit `int64`, and disk must hold both old and replacement archives
until rename). Ordinary split artifacts continue enforcing exact declared
lengths.

Across chained splits (`A -> B -> C`), even after `A` and `B` leave the
catalog, `C` establishes continuity through 169-byte binary catalog links
recording each parent identity digest, split operation, cutover digest, child
ordinal, and three voter identities. The gateway recomputes range, lineage,
and forwarding digests across every link while checking matching schema and
security fences. The [verification benchmark](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/split_receipt_path_test.go)
measured 0.98 µs for one split, 3.52 µs for four, and 6.49 µs for eight on an
Apple M4 Max with zero heap allocations (covering proof calculation alone,
excluding catalog traversal, disk, and network).

When the local archive is absent, the gateway queries surviving archive
holders and current descendant voters over mutual TLS, resolving saved voter
identities for every intermediate child along the path (deduplicating repeated
node-and-incarnation lookups via a bounded list; restarted nodes receive a new
incarnation and a separate lookup). The gateway contacts only nodes matching
the active catalog's incarnation, discarding and retrying if the catalog
advances mid-lookup.

### Keeping receipts through later splits

When `B` splits into `C`, each `C` voter with a source route and adoption
inventory preserves prior archives along `B`'s certified path before recording
adoption—hard-linking a local parent file, or pulling missing files from `B`'s
replicas over the authenticated snapshot channel bound to the child, admitted
plan, ancestor group, and ancestor relation manifest digest (requiring a sealed
source and halting inheritance across schema or security fence changes).

Inherited files are stored as `split-history-<digest>`. Lookups check the
direct file first and fall back to the inherited file under the same
challenge; failure leaves the outcome unknown. Each voter caches up to four
pairs of direct and inherited files, retaining each open file's last verified
record (while re-verifying the full challenge on every retry) plus up to 63
lane IDs and one 32-record block for larger files—under 3 KiB per file before
allocator rounding regardless of archive size. Replacing a file drops its
cached index while letting concurrent readers finish on the old descriptor
before disk space reclaims. Completed archives persist across restarts, serve
subsequent splits without earlier groups, use one transfer buffer and one temp
file at a time, and are never evicted by age (budget disk proportional to
distinct ancestors).

If an expected archive is absent from every source voter, adoption halts until
a verified copy is restored on a source voter; older catalogs lacking a needed
link cannot reconstruct it, and if no reachable holder has a matching receipt
the outcome remains unknown.

The [loopback receipt benchmark](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_receipt_lookup_test.go)
measures a single proof read including archive I/O (excluding challenge
construction and pool checkout); on an Apple M4 Max, reused mutual TLS streams
allocated zero bytes after warmup (pool contention can still allocate
cancellation hooks). Fresh connections reuse the parsed local leaf and omit
trailing self-signed CAs while still verifying peer chains against current
roots, cutting fresh dial plus proof read from roughly 1,273 to 1,139
allocations (165 kB to 150 kB) and the
[56 KiB archive benchmark](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_split_receipts_test.go)
(including dial and file/directory syncs, excluding export) from roughly 1,300
to 1,164 allocations.

## Limitations

- Interactive SQL transactions prepare, validate, and resolve up to four
  groups concurrently, and eligible sealed SQL requests issue up to four
  [prepare or commit proposals](distributed-transactions.md#fused-commit-protocol)
  at once (larger commands use single-step waves). After a confirmed abort,
  recovery can fence and release up to four independent targets concurrently.
- Recovery refreshes certified ledger ranges each pass and restarts scans on
  boundary changes. Transfer workers checkpoint both private successor tables
  from a single pinned Raft cut while writes continue, reconciling mutations
  and deletions, verifying both images, and flushing them before recording
  digests and successor identities in the authenticated journal; stale cuts,
  open requests, or active execution pins block handoff, and only a
  [certified ownership change](#moving-a-request-ledger-range) enables child
  traffic.
- Recovery preserves prepared state whenever it cannot prove the outcome;
  inspect `vibedb_txn_recovery_stuck{reason}` and save the request digest,
  phase, and wave from the logs.

| Reason | What recovery can do |
| --- | --- |
| `route_mismatch` | After a confirmed coordinator abort, the ledger can prove that a missing target never received a prepare wave. For an admitted target, recovery needs a matching release from the original group or a certified split archive. |
| `descriptor_mismatch` | If routing changes during a multi-command manifest, recovery can abort a staging coordinator. It cannot replace the recorded descriptor. |
| `payload_mismatch` | With a durable first chunk, recovery can restore older serving fences and verify the full payload against its original digest. A missing first chunk or a changed body can still prevent reconstruction. |

If group `A` began a transaction before `B` was dropped, recovery checks the
coordinator decision and ledger prepare order, skipping `B` only when `B`
could never have received a prepare (conflicting cancellations and releases
do not suffice). Recovery reads `B` via `ReadIndex`, validating transaction
ID, coordinator identity and allocation, mutation digest, release revision,
and (for a cancellation fence) target ordinal. If a split changed ownership
fences while keeping the original group and shard incarnation, recovery may
still read a prior release or retired abort there without sending mutations
over the changed route. If the original group left the catalog, certified
descendants locate surviving split archives after verifying split lineage,
schema, and security fences; receipts must match transaction, execution pin,
and mutation digest.

Remote receipt probes are capped at `min(1s, remaining_time / 2)` so another
voter can still be tried if the first hangs (timeouts never count as proof).
For each abort challenge, the gateway remembers up to twelve visited locations
(including local storage), keyed by node and incarnation so restarted voters
get fresh probes; sibling ranges share an abort challenge only when protection
epoch and active policy generation agree, and once the list fills probing
continues without deduplicating further voters.

- Participant receipts also bind coordinator group, incarnation, and
  allocation (plus target ordinal for cancellation fences) and apply only
  after a durable coordinator abort.
- Coordinator receipts require both a released local target and a retired
  abort at the same cut binding the original target count; staging or
  committed coordinators cannot supply this proof.

For [paged targets](paged-transaction-targets.md), recovery verifies that the
target is released, every staged page is removed, and the revision matches
stage and release counts (first-page refusals leave a vote with zero staged
pages); archive exporters also check the final operation and zero remaining
mutation or intent bytes, emitting one receipt per target regardless of page
count. If a durable abort leaves pages on the original writable route, the
gateway verifies transaction, coordinator allocation, and page-chain root,
resumes at the first unreleased page removing one page per proposal, and
re-reads the target afterward to verify terminal revision and counts (lost
replies leave the request open for the next pass; changed routes provide
evidence only). Reconnecting interactive gateways check recorded outcomes
bidirectionally so committed targets never satisfy abort retries even with
zero rows changed.

Requests remain open whenever required releases cannot be proven—including
missing or torn archives, receipts omitted by older exporters, records
reclaimed pre-split, or mutation digests that do not match the page-chain
root (split certificates alone never prove an outcome, and recovery cannot
substitute unpaged batch digests or finish partial releases from receipts).
Reachable participants continue releasing after durable aborts, committed
decisions never revert to aborts, and new request IDs cannot release old
state.

## Tests that pin this design

| Claim | Test |
| --- | --- |
| A split exports a released abort and rejects a prepared or unretired record. | [TestSplitAbortReceipt](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/split_abort_receipt_test.go) |
| After a checkpoint and reopen at each page, a paged release produces evidence only after cleanup. A local coordinator must also retire its abort. | [TestPagedSplitAbortReceipt](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/split_abort_receipt_test.go) |
| The original group has left the catalog and a child voter holds the receipt. | [TestArchivedAbortAfterParentRemoval](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_split_abort_test.go) |
| A terminal outcome is replayed from replicated state alone, by a gateway that never saw the request. | `TestDurableRequestServiceReplaysTerminalFromReplicatedStateOnly` in [replicated_request_service_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_service_test.go) |
| The ledger admits exactly the number of requests its byte arithmetic predicts (11,325 bytes each, 5,184 in the development budget). | `TestDurableRequestLedgerBudgetAdmitsExactlyItsArithmetic` in [replicated_request_ledger_budget_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_ledger_budget_test.go) |
| Recovery replays a request abandoned before its execution pin. | `TestDurableRequestRecoveryReplaysRequestAbandonedBeforePin` in [replicated_request_recovery_wire_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_recovery_wire_test.go) |
| Recovery never attempts a request a local call is driving. | `TestDurableRequestRecoveryNeverAttemptsALocallyDrivenRequest` in [replicated_request_recovery_live_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_recovery_live_test.go) |
| Recovery aborts a stall that can never clear before commit, and never turns a committed coordinator into an abort. | `TestDurableRequestRecoveryAutoAbortsDeterministicStuckStalls` and `TestDurableRequestRecoveryAbortStuckPreservesCommittedCoordinator` in [replicated_request_recovery_abort_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_recovery_abort_test.go) |
| A direct write's result is found through a split receipt. | `TestSplitReceiptPath` in [split_receipt_path_test.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/split_receipt_path_test.go) |

## Source map

- Ledger & apply: [internal/requestledger/types.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/requestledger/types.go), [internal/requestledger/accounting.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/requestledger/accounting.go), [internal/replicatedstate/request_ledger_apply.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/request_ledger_apply.go)
- Live-payload bound: [gateway/replicated_request_payload_bound.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_payload_bound.go)
- Recovery driver: [gateway/replicated_request_recovery.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_recovery.go), [gateway/replicated_request_recovery_service.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_recovery_service.go), [internal/requestledger/not_executed.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/requestledger/not_executed.go)
- Service, gates & pins: [gateway/replicated_request_service.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_service.go), [gateway/replicated_request_stall.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_request_stall.go), [internal/routegate/machine.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/routegate/machine.go), [internal/executionpin/transition.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/executionpin/transition.go)
- Active-pin scan: [internal/replicatedstate/execution_pin_read.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/execution_pin_read.go), [shardservice/replicated_execution_pin_scan.go](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_execution_pin_scan.go), [gateway/replicated_native.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_native.go)
- Open-request scan: [internal/requestledger/open_request_index.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/requestledger/open_request_index.go), [internal/replicatedstate/request_ledger_open_scan.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/replicatedstate/request_ledger_open_scan.go), [shardservice/replicated_open_request_scan.go](https://github.com/thesyncim/vibedb-cluster/blob/main/shardservice/replicated_open_request_scan.go)
- Direct lane & pgwire outbox: [gateway/replicated_direct_mutation.go](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/replicated_direct_mutation.go), [internal/gatewayruntime/pgwire_write.go](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/gatewayruntime/pgwire_write.go)
- Chaos gates: `durable-rf3-external.yml`, `durable-rf3-multirelation.yml`
