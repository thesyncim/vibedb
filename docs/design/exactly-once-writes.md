# Exactly-once writes

[Documentation](../README.md) / [Design](README.md) / Exactly-once writes

A client sends “increment the counter” and loses its connection. The
leader might already have committed. Sending another increment with a new
identity can count twice.

- With native `exec_batch`, save the request ID and canonical bytes before
  sending. Replay those bytes under the same identity until the outcome is known.
- With [PostgreSQL](#postgresql-autocommit-writes), a new connection starts
  a new attempt. Use an application key to check whether the first write took
  effect before deciding to retry.
- For an interactive transaction see [distributed transactions](distributed-transactions.md).
  The request ledger handles individual write programs.

## Retry contract

| Outcome | Meaning | Required action |
| --- | --- | --- |
| Terminal committed / aborted | Final outcome retained under request ID | Use result; ACK (coordinated lane) to allow GC |
| Pre-admission refusal (`ErrDurableSQLNotAdmitted`) | Never reached a Raft log | Safe to re-plan under a newer catalog / new ID |
| Ledger capacity refusal (`ErrDurableSQLAdmissionBackpressure`, SQLSTATE `53000`) | Create was refused by the ledger byte budget; no request head exists | Retry later; nothing was admitted |
| Outcome unknown (disconnect, timeout, leader change) | May have committed | Re-drive the **exact same** identity and bytes |
| Deterministic abort (guard/intent conflict) | Durably rejected by state machine | Start a new attempt with a new identity if retrying |
| Data refusal (`ResultKeyExists`, `ResultUniqueIndexViolation`, `ResultNotNullViolation`, `ResultTypeViolation`; SQLSTATE `23505`/`23502`/`23514`) | Durably rejected by state machine for the written data; the same write fails the same way on every retry | Do not retry; correct the data |
| Expired before execution (`ErrDurableRequestExpired`; SQL lane `ErrDurableSQLExpired`, SQLSTATE `40001`) | The planning lease passed before the plan was sealed and recovery settled the identity as not executed; nothing was applied | Retry the statement under the next issuer sequence; the PostgreSQL outbox does this itself |

## Direct vs coordinated lanes

```mermaid
flowchart LR
    W[Durable write] --> Single{"Touches 1 Raft group<br/>& direct eligible?"}
    Single -- yes --> D["Direct lane<br/>1 proposal to data group"]
    Single -- no --> C["Coordinated lane<br/>request ledger + txn waves"]
```

The lanes have independent issuer sequence counters and never silently fall
through across each other:

- **Direct lane (`DirectMutate`):** Single consensus entry on the data group
  (no ledger, route gate, or intents); target transaction control retains the
  terminal result. Eligible exact-PK `UPDATE`s compute the canonical postimage
  once from a leader read and guard apply with the old row's length + SHA-256
  CAS. A [split receipt](#direct-write-retries-after-a-split) can settle a retry after parent retirement.
- **Coordinated lane (`DurableRequestService`):** Used for multi-group writes,
  global-index maintenance, and `exec_batch`. Stateless across frontends—any
  authorized frontend can recover a request from the RF3 request ledger.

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

For example, the two-target test reserves 11,317 bytes. With a 64 MiB
capacity, an 8 MiB cleanup reserve and a 545-byte issuer record, that gives
room for 5,188 requests of this size. Recalculate for your workload using
the [ledger budget](../operations/capacity-planning.md#request-ledger-budget).

### Stalled requests

A request whose drive cannot advance returns `ErrDurableRequestUnresolved` joined with
the sentinel that names why. Only a retained identity, revision, or byte-CAS
conflict (ledger result 13) is `ErrDurableRequestConflict`; ledger results 14,
15, and 16 are `ErrDurableRequestCapacity`, `ErrDurableRequestLedgerNotFound`,
and `ErrDurableRequestStaleHome`, and a mismatched manifest descriptor, staged
payload, or target route, a participant refusal, an unavailable pin session, a
pin held by another controller, or a wave payload above its sealed reservation
each have their own sentinel. Every one of
them makes the drive re-read the head and resume only proven progress; a loss
to another controller is followed to the terminal
([abandoned requests](#abandoned-requests)). The
reasons are counted in `vibedb_durable_request_stalls_total`
([observability](../operations/observability.md#durable-request-stall-reasons)).

A conflicting prepare is not a stall. When a participant's fused prepare, or
the coordinator's begin, meets another transaction's intent, apply records a
rejected vote (`ResultIndexConflict`) exactly as for a failed condition. The
runner takes the abort branch in the same drive: the coordinator aborts,
every participant is fenced and released, and the request reaches the aborted
terminal, which the SQL lane reports as `ErrDurableSQLAborted`. The loser
keeps no intent and leaves the open-request index, so the recovery driver has
nothing to do for it; the intent holder is untouched. A prepare refused for
its data (a data-refusal vote) takes the same branch to the same terminal;
the runner keeps the first refusal in its progress cursor and the SQL lane
reports it with its SQLSTATE instead of `40001`. The fixed terminal record
does not carry the reason, so a replay of the settled request, or a drive
resumed after the final wave, reports the bare abort (`40001`).

### Abandoned requests

A request whose client never retries would hold its ledger reservation, and
a sealed request its prepared intents, forever. Each gateway runs a recovery
driver that pages every ledger range's open-request index, one bounded page
per range per pass, and acts on a request only when two consecutive reads of
the same page show its head revision and next step unchanged and, if it holds
an active execution pin, the pin's controller epoch and lease revision
unchanged with the lease expired on the pin read's commit clock, or by the
gateway's clock hint on a quiet group (`durableRequestPinRecoverable`, the
takeover predicate; the Recover's apply decides on the replicated clock). The
observation map is bounded by the page and is not authority; losing it
delays one pass.

- **Sealed:** `DurableRequestService.Replay`, the recovery a
  client retry runs. Every step is a revision CAS that resumes, so the driver
  racing a live client or another driver converges on the one terminal the
  sealed program dictates. The driver never acknowledges a request. The pin
  identity comes from the pin digest the scan entry carries, so finding the
  pin reads no head.
- **Planning, lease expired by applied index:** `ExpirePlanning`, then
  `CleanupPlanning` chunks (at most 16 plan pages each) until no appended
  page remains, then `RetireExpiredPlanning`. A Planning head has dispatched
  nothing: the execution pin and every participant command come only after
  `Sealed`, and `Expired` has no edge to `Sealed`. The retire requires a
  cleaned Expired head and, in one apply batch, deletes the head row and the
  open-request row, releases every reserved byte, marks a sequenced
  request's issuer sequence GC-complete, and installs the request's prepaid
  ACK tombstone already collected, marked not executed (its result,
  ACK-token and release digests are a domain-separated witness of the key
  that no executed request can carry). Nothing is left to reclaim afterwards,
  and until the retire the head stays Expired and indexed, so a driver that
  fails at any step finds it again on a later pass. From the retire on,
  every command for the identity meets the tombstone: `Create`,
  `RestartPlanning`, `ExpirePlanning`, a client ACK and collection are
  conflicts, and `Begin`, `Replay`, `Execute` and `Acknowledge` of the
  identity, with the same or different bytes, return the definite
  `ErrDurableRequestExpired` (nothing was applied). The tombstone's issuer
  sequence lets the lane's high-water advance over it, and the next sequence
  of the lane is admitted.
- **Expired:** the cleanup chunks and the retire, as above.

A recoverer never turns a live request's definite outcome into an unknown
one. Two rules hold this without a wall clock:

- **Local exclusion.** `DurableRequestService` records the request keys its
  own `Begin`, `ExecuteBegun` and `Replay` calls are driving (an in-process
  set, entered after validation and left on return; one entry per call in
  flight). The driver in that gateway skips every candidate in the set and
  counts it in `vibedb_txn_recovery_skipped_local_total`. The direct
  single-shard SQL lane never builds a ledger request and does not touch the
  set. The check and the call are not atomic, so a client that starts just
  after the check races the driver; the next rule covers that race and every
  race with another gateway.
- **Follow, don't fail.** A lifecycle CAS lost to another controller already
  continues from the newer head the re-read shows. When a client's drive
  instead finds the execution pin held under another controller's live lease,
  or the lease it held taken over, and a re-read of the head shows no
  progress yet, the drive keeps re-driving from the replicated head
  until it reaches the request's terminal or ACK, and returns that outcome:
  the same terminal revision, result digest and ACK token the other
  controller produced. Every re-drive starts from a head read and every step
  is a revision CAS, so following neither skips nor repeats a step; the pause
  between reads (5 ms doubling to 250 ms) is pacing only. Only the caller's
  context ends it, with `ErrDurableRequestUnresolved`; a call whose context
  can never end, and the driver's own attempts, report the loss at once
  instead of following.

A Sealed request with no execution pin is attempted after two unchanged
reads, which a client that was slow between its Create and its pin
acquisition can also produce. Under the two rules that takeover costs
duplicate work, not an outcome: the client either is excluded locally or
follows the driver to the terminal. A longer quiet window would be a clock
in disguise and is not used.

Reopen and snapshot admission enforce the tombstone's invariant: a
not-executed tombstone is collected at its terminal revision plus two, and
its request has no other row and no open-request row.

Each attempt is classified once as resolved (committed, aborted, expired),
advanced, live (including a pin held by a live controller), waiting, or
stuck. For deterministic pre-commit stalls, recovery first attempts an
abort unless automatic abort is disabled. A temporary outage during
cleanup schedules another attempt. A stuck request carries a stall reason, is logged once, and is not
attempted again until its head revision or the catalog generation changes.
A Create refused for capacity signals its ledger range without blocking, and
the driver runs a pass on that range at once, on its own goroutine, under
the same two-read rule; two demanded passes back to back can supply both
reads, so for a sealed request only the pin fence protects a live client.
Passes over one ledger range never overlap: a demand that finds its range
held by another pass is remembered (one per range) and that pass runs it as
soon as it releases the range. A pass spends at most a bounded attempt budget
on one range; requests whose last attempt was left waiting are attempted
after the others, and the cursor never passes a request the pass did not
attempt, so every request of a page is attempted within a bounded number of
passes. Background passes run on the controller interval while the
gateway holds the controller lease; the lease only avoids duplicate work.

The production planning lease is `requestledger.MaxPlanningLeaseSpan`
(2^20 applied indexes on the ledger group), and appending plan pages does
not renew it. So an abandoned Planning request on a quiet ledger group is not
reclaimed, by a background or a capacity-demanded pass, until about a
million other commands have applied there; and a live, slow upload of a large
plan on a very busy ledger group can be expired before it seals (safe:
nothing was executed, and its client gets `ErrDurableRequestExpired`).
A capacity refusal therefore frees capacity only through abandoned Sealed
requests and Planning requests whose lease has already passed.
Metrics are listed under
[observability](../operations/observability.md#transaction-recovery).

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

Upgrade all voters before starting a split. Every voter must understand
the permanent freeze, terminal ACK reservations and split receipts.
Enroll two private RF3 groups in the catalog. Supply a durable topology
session and the source machine. Keep the mapping from system files to
voter slots stable across restarts.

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

To resume private staging, call `Run` with the same workspace and voter
keys or reopened machines.
Leave `Plan` empty to recover the saved plan. A verified permanent freeze
allows a replacement controller to resume without the original topology
session. If using the original session, the controller settles any matching
pending freeze command. Without a workspace, retain the plan and supply
`Stages` and `Journal` directly.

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

If a direct write loses its reply, retry with the same request identity.
An embedded RF3 gateway can return the committed result from a local voter
or a matching archived receipt. It never submits the original write to a
child. The gateway checks authorization, tenant, source identity, schema,
issuer lane, sequence and command digest.

Before adopting a child, each voter archives the latest successful direct
result per lane from the sealed parent. Each record costs 56 bytes. A
remote transfer uses the authenticated split snapshot channel and binds
the operation, partition plan, admitted plan digest and child. After an
interruption the voter discards the partial file and restarts from another
source. It syncs the completed archive before publishing it.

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
voter identities against the active catalog, including node incarnation.
Later splits carry the proof path without copying all earlier archives.
If no reachable voter has the receipt, or an older catalog lacks a needed
link, the outcome remains unknown.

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
| `route_mismatch` | After a confirmed coordinator abort, the ledger can prove that a missing target never received a prepare wave. A pending or previously admitted target still requires resolution. |
| `descriptor_mismatch` | If routing changes during a multi-command manifest, recovery can abort a staging coordinator. It cannot replace the recorded descriptor. |
| `payload_mismatch` | With a durable first chunk, recovery can restore older serving fences and verify the full payload against its original digest. A missing first chunk or a changed body can still prevent reconstruction. |

If A began the transaction before B was dropped, recovery checks the
coordinator decision and the ledger's prepare order. It may skip B only
when B could never have received a prepare. Otherwise it retains the
request until it can confirm cleanup. A committed decision cannot be
converted to an abort. A new request ID cannot release the old state.

## Source map

- Ledger & apply: [internal/requestledger/types.go](../../internal/requestledger/types.go), [internal/requestledger/accounting.go](../../internal/requestledger/accounting.go), [internal/replicatedstate/request_ledger_apply.go](../../internal/replicatedstate/request_ledger_apply.go)
- Live-payload bound: [gateway/replicated_request_payload_bound.go](../../gateway/replicated_request_payload_bound.go)
- Recovery driver: [gateway/replicated_request_recovery.go](../../gateway/replicated_request_recovery.go), [gateway/replicated_request_recovery_service.go](../../gateway/replicated_request_recovery_service.go), [internal/requestledger/not_executed.go](../../internal/requestledger/not_executed.go)
- Service, gates & pins: [gateway/replicated_request_service.go](../../gateway/replicated_request_service.go), [gateway/replicated_request_stall.go](../../gateway/replicated_request_stall.go), [internal/routegate/machine.go](../../internal/routegate/machine.go), [internal/executionpin/transition.go](../../internal/executionpin/transition.go)
- Active-pin scan: [internal/replicatedstate/execution_pin_read.go](../../internal/replicatedstate/execution_pin_read.go), [shardservice/replicated_execution_pin_scan.go](../../shardservice/replicated_execution_pin_scan.go), [gateway/replicated_native.go](../../gateway/replicated_native.go)
- Open-request scan: [internal/requestledger/open_request_index.go](../../internal/requestledger/open_request_index.go), [internal/replicatedstate/request_ledger_open_scan.go](../../internal/replicatedstate/request_ledger_open_scan.go), [shardservice/replicated_open_request_scan.go](../../shardservice/replicated_open_request_scan.go)
- Direct lane & pgwire outbox: [gateway/replicated_direct_mutation.go](../../gateway/replicated_direct_mutation.go), [internal/gatewayruntime/pgwire_write.go](../../internal/gatewayruntime/pgwire_write.go)
- Chaos gates: [`durable-rf3-external.yml`](../../.github/workflows/durable-rf3-external.yml), [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml)
