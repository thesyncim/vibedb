# Exactly-once writes

[Documentation](../README.md) / [Design](README.md) / Exactly-once writes

Because a leader can commit a write and lose the connection before replying,
every durable RF3 write carries an authenticated **request identity**. The
first committed outcome is retained, and recovery re-drives the exact same
identity and canonical bytes until settled.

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
  CAS. Cannot recover across a shard split of the key's group.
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

Once **Sealed**, recovery replays immutable plan pages without re-planning SQL.
Work executes in **waves** (≤256 steps/wave) fenced by:
- **Participant fences:** a wave is PutPending,
  the participant command, then Advance; it takes no route-gate pin. A
  fault-free coordinated write of one row into each of two groups takes 32
  proposals and 53 round trips, and a write of one row into one group 22
  and 39 (`owner_rf3_durable_sql_cost_test.go`). Every
  participant command carries its group's schema, ownership, routing and
  membership fences, so a command routed before a schema change, split or
  ownership step is refused as stale at admission and applies nothing.
  Before admission the same step can meet a statement's planning reads: a
  replica that applied the step answers with its applied command, which
  covers the command in the gateway's catalog. The gateway then waits for
  the catalog publication whose route for
  that shard covers the replica's command (waking on the catalog holder's
  publications and asking the catalog authority again on a backoff from
  25 ms to 250 ms, since nothing else may feed the holder for a whole
  controller interval; it sends nothing to any data group,
  `TestRouteConvergenceWaiterKeepsAskingTheAuthority`), and
  plans the statement again under the same identity. A refusal from a
  replica behind the catalog is not a reason to wait; leader discovery
  moves on to a member that serves the catalog's command. If the gateway's request
  deadline passes first, the statement fails `40001`
  (`ErrReplicatedRouteNotConverged`, never admitted). After admission a
  stale route is the request's own recovery and is never re-planned.
- **Overtaken waves:** a topology step can apply on a group after a wave
  for it was staged and before the wave applies. A split's seal or cutover
  moves the retained group's fences, and a replica move's ownership step
  does the same. Ownership and schema steps are refused while the group
  holds an active transaction control, so only some waves can be
  overtaken: a group's first wave (the coordinator begin, a participant's
  stage-prepare, or the abort fence of a participant that never prepared),
  and a wave sent after the group's control stopped being active (a
  rejected vote, a participant release, or the coordinator retirement).
  Every fence only moves forward, so the group refuses the staged bytes
  forever. The request does not change them. The next attempt, a client
  retry or the recovery driver, sends the staged wave with its envelope
  carrying the fences of the gateway's current route
  (`durableRequestWaveProposal`). It does so only when those fences cover
  the staged ones and the group, shard and allocation are the staged ones
  (`TestDurableRequestWaveProposalRefencesOnlyACoveredRouteOfTheSameGroup`).
  The transaction body, controller epoch and mutations stay the staged
  ones. A rebuilt wave that differs from the staged one only in what the
  route contributed loses to the staged bytes. Those differences are the
  fences, or for a coordinator begin the manifest's route references; a
  rebuild that differs in a mutation, the participant stage or the
  transaction step is a payload mismatch (`sameDurableRequestWaveIdentity`).
  A wave's fingerprint leaves the fences out
  (`durableRequestWaveFingerprint`); two waves that differ in a key, value,
  transaction, operation, revision or retry home never share it or the
  group's command digest
  (`TestDurableRequestWaveFingerprintSeparatesEveryLogicalWave`). The group's transaction control
  records the logical digest of the command that wrote it, and that digest
  includes the fingerprint. A delivery under newer fences is therefore the
  same command:
  - If the staged bytes had applied before the step and the reply was lost,
    the group answers the new delivery with the result it retained, and the
    wave does not apply twice.
  - If they had not applied, they never can, and the new delivery applies
    the wave once.

  Any number of gateways can race this way with any fences. Whichever
  delivery applies first writes the control, and each of the others is
  either refused as stale or answered as that control's duplicate. A
  stale-fence result at apply (the step applied between the wave's
  admission and its entry) is a route mismatch, and the next attempt
  re-fences the wave. The group's completion is checked against the bytes
  the runner proposed, never against the attempt's rebuild, which lost to
  them (`DurableRequestWaveSettlement`); a single-group write's fused
  coordinator begin differs from its rebuild in its own manifest route
  reference. A settled wave read back from the ledger accepts a completion
  of the staged wave under fences that cover the sealed ones
  (`durableRequestWaveCompletionMatches`). A coordinator checks its own
  target's entry in the manifest against the begin's envelope; an entry
  whose ownership and routing generations the envelope covers is the same
  target, and one with a newer generation, another shard, allocation,
  mutation digest or state, or another authority witness under unchanged
  generations is not
  (`TestTargetRefCoveredByAcceptsOnlyTheSameTargetMovedForward`). When the
  step also moved the wave's keys out of the group (a split's cutover hands
  them to the child while the retained group keeps the shard), the
  re-fenced first wave is admitted and applies as a `ResultWrongShard`
  vote: the group keeps only the vote witness. Admission used to refuse it
  before Raft as an admission bound, which left the wave with no answer
  (`TestTransactionWrongShardFirstWaveIsAdmittedAsAVote`). The vote takes
  the abort branch like a rejected vote
  (`TestDurableRequestPrepareWrongShardAbortsTheRequest`), and the request
  reaches the aborted terminal, `ErrDurableSQLAborted`, the bare `40001`
  abort (`TestRF3OvertakenWaveWhoseKeysMovedAborts`). The fault-free
  write is unchanged in proposals and round trips. The end-to-end tests are
  `TestRF3OvertakenFirstWaveCompletesOnRetry`,
  `TestRF3AppliedWaveWithLostReplyIsAnsweredAfterOwnershipStep`,
  `TestRF3RacingDriversSettleAnOvertakenWaveOnce` and, with no client
  retry, `TestRF3RecoverySettlesAnAbandonedOvertakenRequest`.
  Schema DDL and table retirement drain each group with the exclusive gate
  (`BeginExclusive`/`ReleaseExclusive`). Every active transaction control
  on the group holds that drain pending (`HeldTransactions` is the group's
  `ActiveTransactionCount`): a prepared participant until its apply-release
  or abort-release, and a coordinator, whatever its decision, until its
  retirement. Each of them still has waves to apply on the group, sealed
  with its current coordinates; a schema transition under one would refuse
  those waves as stale fences and leave the control active forever, so the
  group's state machine also refuses a schema transition while any control
  is active, the rule an ownership step already follows
  (`TestCommittedUnretiredCoordinatorHoldsSchemaDrain`,
  `TestCoordinatorStagedDuringDrainHoldsItUntilRetired`; the count is
  rebuilt from the controls on every open,
  `TestCoordinatorHoldOnDrainSurvivesReopen`). A stage-prepare, coordinator
  begin or single-target direct apply that arrives while the drain is
  pending or active votes no (SQLSTATE 40001 to the client), so no new
  participant prepares under a drain and a new prepare holds nothing. A
  coordinator begun that way is still an active control until its gateway
  aborts and retires it, two more entries, and holds the drain until they
  apply: a drain the DDL already observed active goes back to pending, and
  a schema transition proposed in that window is refused
  (`TestTransactionCoordinatorBegunUnderActiveDrainReturnsItToPendingUntilRetired`).
  New coordinated writes on a drained group can therefore keep delaying the
  DDL, each for its own abort and retirement. A drain never
  refuses a release-direction command (a decision, abort, apply-release,
  abort-release or retirement), so the controls that hold it always end;
  only a stale fence refuses one, and no schema transition can apply while
  one is pending. If a coordinating gateway dies, the recovery driver of
  any gateway re-drives its open ledger request through the remaining
  waves (the abandoned-write cases in the testing strategy), which ends its
  coordinator's hold on the drain once the request's remaining waves
  resolve; a request stuck on `route_mismatch`, `descriptor_mismatch` or
  `payload_mismatch` after its coordinator began holds that group's drain
  until an operator intervenes ([limitations](#limitations)). `ADD COLUMN` meets a prepared transaction before its
  drain: the shadow copy it builds on every replica ahead of
  `BeginExclusive` is refused while the group holds a transaction intent
  and is retried until none remains
  (`TestPostgreSQLDevAddColumnWaitsForAbandonedPreparedWrite` abandons a
  prepared two-group write through `VIBEDB_QUALIFICATION_ABANDON_DECISION`;
  the `ALTER TABLE` waits while it is prepared and completes once the
  recovery driver has settled it). `DROP TABLE` copies nothing, so the
  prepared transaction holds its drain itself:
  `TestPostgreSQLDevDropTableDrainWaitsForAbandonedPreparedWrite` sees the
  gate pending with the held transaction, writes to the group refused with
  `40001`, and the `DROP TABLE` return only after recovery settles the
  write. An `ALTER TABLE ... ADD COLUMN` issued while writes to the same
  table are running can fail with `XX000` (`schemainstall: request
  conflicts with durable state`) and succeeds when retried: the target is
  built and staged at the exact log index at which the drain became
  active, and its activation accepts after that index only empty entries
  and the operation's own gate session, so a write's refused prepare, or
  any other entry the group applies in that window, ends the attempt. A
  committed table retirement keeps its drains active until the group is
  reclaimed. A DDL that ends before its operation is Running (cancelled,
  timed out, or failed while its drain waits) releases every drain it began,
  including one it never got back from `BeginExclusive`, on a context its
  cancellation does not end; a drain still held by transactions is released
  too, since nothing relied on it yet
  (`TestSchemaDDLCancelledDuringPendingDrainReleasesIt`). Every
  `BeginExclusive` is preceded by the operation's local journal directory
  and a gate-session file named after the group, so a gateway that crashed
  (or whose release failed) before the operation record existed releases
  those drains in its startup recovery
  (`TestSchemaDDLRecoverReleasesDrainOrphanedBeforeItsOperationRecord`).
  Splits and replica moves take no route gate: a
  split waits at its seal while the source holds exactly-once sessions
  (`sessions_held`), and both a split's seal and a move's ownership step
  wait while the group holds an open transaction
  (`source_transactions_active`). Pending and continuation rows in the
  ledger make every step resumable.
- **Execution pins:** A lease is a controller epoch and an expiry on the
  ledger-home group's replicated commit clock
  ([commit clock](reads-and-time.md#entry-timestamps-and-the-commit-clock)).
  Unrelated writes never end it. The pin a request acquires at Begin, inside
  its Create or through its pin session, has a 5 s initial term, so a request
  abandoned right after Begin is taken over 5 s later on the commit clock.
  The holder renews that initial lease, keeping its epoch, once 2.5 s or less
  remains, and the renewal asks for the full 20 s term; a renewed or
  recovered lease asks for 20 s and is renewed once 10 s or less remains,
  which leaves a renewal under load time to land. A per-gateway renewal
  driver (one scheduler and sixteen workers, running only while some pin is
  held, one entry per request in flight) renews each lease on the request's
  own schedule, whichever wave is in flight, and a wave fence that finds the
  lease due renews it too. A request that finishes within 2.5 s proposes no
  renewal; a longer one renews once at 2.5 s and then every 10 s. The request stops its renewals at its terminal stage,
  waiting out a renewal in flight so its Release matches the current lease,
  and on return or cancellation; a renewal that finds the lease lapsed or
  taken over stops, and the request's next acquisition recovers it. An
  applied Acquire, Renew or Recover returns its lease from its own
  completion proof, with no read after it, and a wave whose held lease is
  not yet due skips the pin re-read before admission; the side-effect fence
  still reads the pin before every side effect. When the renewal driver
  renews while a wave is being built, the wave's fence finds only the lease
  revision moved and adopts the renewed lease from that same read, provided
  the read holds exactly the lease the renewal's completion proof installed
  for the same acquisition, controller and epoch. A transition that follows
  the sessionless check of a Create-acquired lease reuses that check's read.
  A different
  controller takes over only with a Recover that applies once the commit
  clock has reached the expiry; the Recover bumps the epoch, and every
  pin-guarded command carries the epoch and is refused on a mismatch. The
  proposer names the expiry in the command, so every proof stays a function
  of the command; apply admits it only strictly after the applying entry's
  commit clock and at most 60 s past it. A local clock only picks the
  requested expiry and decides when a takeover on a quiet group, whose commit
  clock advances only when an entry applies, is worth proposing; it never
  decides liveness. A pin's binding carries its request's full 89-byte
  canonical `RequestKey` (replication admission rejects a key that does not
  decode), so an active pin is enough to rebuild the ledger key and read the
  request's head. The ledger-home group keeps an index of active pins; a
  leader-only, ReadIndex-fenced scan under the transaction-recovery capability
  pages it by PinID (at most 256 records per call, resumable from the last
  PinID). No gateway component consumes the scan yet; the recovery driver
  point-reads the pin of each request it considers.
- **Open-request index:** Active pins do not find every unfinished request:
  Create can precede pin acquisition, and a Planning or Expired head has no pin.
  The ledger group therefore indexes every head that is not yet Terminal
  (Planning, Expired, Sealed), since each still holds ledger
  reservation; an Expired head keeps its wave, terminal and payload
  reservation until it is retired. Create inserts the row; Complete, the
  only transition into Terminal (alone or as the last step of
  PrepareReleaseComplete), and RetireExpiredPlanning delete it, each in
  the same apply batch as the head. Each row is 123 resident bytes charged to the ledger's ordinary
  capacity; reopen and snapshot admission prove the rows equal the open
  heads. A leader-only, ReadIndex-fenced scan under the
  transaction-recovery capability pages it in (ledger home, request key)
  order, at most 256 entries per call, each carrying the request key, request
  digest, phase, revision, next step ordinal and planning-lease expiry index,
  enough to call `Replay` directly. The gateway's recovery driver consumes
  it ([abandoned requests](#abandoned-requests)).
- **Fused ledger steps:** two sequences a fault-free wave always proposes
  back to back are one command each. A payload of one chunk is begun,
  staged and sealed by StageSinglePayload; a payload of more chunks keeps
  the three-step path. Apply runs each replaced
  command's own transition, in order, against the rows the previous one
  left, so the durable records and byte accounting equal the sequence's; a
  step that does not apply leaves nothing. An exact replay after a lost
  reply returns the applied result, and a stale or different command is a
  conflict that writes nothing.
- **Ledger-home steps in the ledger's own entries:** the execution pin lives
  in the ledger-home group, so a request whose plan is inline (Sealed at
  Create) acquires its pin in its Create entry
  (CreateAcquireExecutionPin), and every request prepares its result,
  releases its pin and publishes its terminal in one entry
  (PrepareReleaseComplete). Ledger commands need no session: each is a
  revision CAS with its own replay witness. A request whose pin was acquired
  this way therefore has no pin session; while it holds a live lease that is
  not due, its gateway reads the pin and uses that lease, and only a renewal
  or a takeover opens the session, which the terminal entry then reclaims
  (see the next item). The
  Create-and-Acquire's ledger records equal those of Create followed by the
  pin Acquire; its pin record differs from the session Acquire's only in
  naming one ledger entry (its applied index, and an authority digest and
  last command digest over the pin command instead of the session
  envelope). An Acquire apply refuses, such as an expiry the commit clock
  does not admit, writes nothing and returns no head, and the gateway then
  proposes Create alone and acquires through the session. A retry of the
  same request (a lost reply, or any later Begin) carries a newer expiry and
  finds the head it would create: apply answers it as Create's exact
  duplicate and writes nothing, so the retry costs one entry, and the gateway
  finds the pin the first acquisition left. The terminal command applies PrepareTerminal,
  ReleaseSchemaPin and Complete as P1's fused steps do, with Complete's
  terminal record derived at apply from the release proof the same entry
  installs; it leaves the same records, pin record included, as the three
  commands when it applies at the release's index. No gateway proposes the
  three separately, so a head never rests in Prepared and there is no
  partial terminal to resume: the terminal is prepared, released and
  published by that one entry or not at all.
- **Settled waves answer from the continuation:** a wave retried after its
  Advance applied proposes nothing; the continuation row holds the settled
  completion, which the wave's own command authenticates, so the answer
  needs neither the payload rows (cleanup may already have removed them)
  nor another participant proposal.
- **Pin-session lifetime is replicated state:** a pin session (one per
  request and controller gateway, class `ExecutionSession`) exists only to
  answer an exact retry of the pin Acquire, Renew or Recover its gateway
  proposed. The ledger-home group ends it without that gateway. An applied
  Acquire, Renew or Recover names its session and epoch in the pin record as
  the lease's holder. An Acquire or Recover must install the pin command's
  authority node as controller and a Renew must renew a lease whose
  recorded controller is that node; any other is refused as an index
  conflict and moves neither the lease nor its holder. The shard service
  admits a pin command only when its authority node and generation equal
  the request's authority, and that authority must hold the execution-pin
  capability under the service's authorization policy; the request's
  authenticated peer is either that authority itself or holds the delegate
  capability. The session rows bind no principal of their own, so this
  check, against a node the shard service authorized for the request, is
  what ties a holder session to its controller. An execution session holds at most one pin: a session that
  already holds one is refused as an index conflict when it commands any pin
  that does not name it as holder, so it never becomes the holder of a
  second. The entry that installs a lease through another session (a
  takeover), and the terminal entry that releases the pin, delete the
  previous holder's session: header, retry slots, authority binding and
  their fence references, in that same entry, with no extra proposal or
  scan. A pin session never ends its pin (see the next item), so a holder
  session ends by such a takeover, by that terminal entry, or by its own
  gateway retiring and releasing it. A pin transition that changes nothing applies
  only as a replay of the command that last wrote the record; an Acquire
  that merely matches a lease another command installed (a sessionless
  Create-and-Acquire's) is refused as an index conflict, so every applied
  slot's proof is one the record rebuilds. A session that never holds a pin
  (its gateway died after opening it, or its Recover lost) gets a lapse deadline 120 s after its Open on the
  commit clock, kept in a deadline-ordered lapse row. Nothing deletes it at
  its deadline: the next accepted session Open does, lazily. Every accepted
  Open first deletes the sessions whose deadline its own entry's clock has
  reached, up to two and as many as fit the minimum hidden-collection
  profile for the group's retry window after the Open's own rows (always at
  least one full-ring session). That budget depends on the retry window
  alone, which the apply contract binds, so every replica reclaims the same
  sessions whatever its local limits. A refused Open (stale fences, a
  deadline past the clock's range, or the session bound) deletes nothing and
  changes only the clock. At the session bound the leader proposes an Open
  only when the earliest lapse deadline is not later than its estimate of the
  clock the entry will apply at (its next stamp: the later of its physical
  clock and the commit clock's successor); otherwise the Open is refused
  before Raft with the session-bound refusal and commits nothing, so a group
  whose sessions are all live or not yet lapsed refuses new pin sessions
  until a deadline passes. Apply still decides on the entry's own clock. A
  session that becomes a holder drops its deadline and lapse row.
  Reclaim never replays an outcome, but it does destroy the retained ones:
  the deleted retry slots held the session's outcomes, so a retry of a
  command that applied through it is answered retry-retired, never with its
  result. Nothing applies twice: the group's session-epoch high-water
  already covers the deleted epoch, so every later command of it, the
  gateway's exact pending retry included, is refused as retry-retired and
  applies nothing, and a pin transition of a lapsed or fenced holder is
  refused by the pin record's controller-epoch compare-and-set anyway. A gateway that gets that refusal
  for its pin session deletes the local journal and opens a fresh session,
  and its terminal cleanup, refused the same way, deletes only the journal.
  Reopen and snapshot
  install check every lapse row against its session header, and that every
  held session is named, at its epoch, by exactly one pin record and every
  pin record's holder that exists at the named epoch is held: an applied
  pin slot's completion is rebuilt from that record.
- **Pin-record lifetime is the request's:** a pin record exists from its
  request's acquisition to the terminal entry that releases the pin. That
  entry keeps the release proof in the schema-pin release row (Complete's
  terminal and the ACK bind it) and deletes the pin record and its active
  row; nothing reads a released pin afterwards. A pin is acquired only for
  a request that is Sealed on the ledger-home group: an Acquire through a
  pin session of a pin that has no record applies only when the group holds
  a Sealed head whose request and pin digests are the binding's, and a
  Create-and-Acquire creates its head in the same entry. A request never
  returns to Sealed after its terminal, and after ACK collection its issuer
  high-water refuses its Create, so a late or replayed Acquire of a deleted
  pin, or one that reuses a request key with another binding, is refused
  and writes nothing; a Renew or Recover finds no record and is refused. A
  pin session never releases or expires a pin: those commands are refused.
  The fault-free write is unchanged in proposals and round trips. The
  shard refuses an Acquire, Renew or Recover its pin's state refuses at
  admission with its own refusal, `ExecutionPinRefused`, which nothing
  else answers; apply refuses the same transition as an index conflict
  when the terminal entry lands between admission and apply. A gateway
  whose transition is refused either way reads the pin again. A pin still
  present means it lost a compare-and-set, and it continues from that read;
  an absent pin means the request ended (its terminal entry deleted the
  pin) or never sealed this binding, so the drive stops with a conflict
  and the caller reads the request head again, returning the outcome the
  terminal retained. A client call that races another controller's
  terminal therefore gets the request's committed or aborted outcome, not
  an error. A full proposal queue or apply profile is an admission bound,
  a different refusal: nothing was proposed and it says nothing about the
  pin, so the gateway retries the transition within the caller's deadline
  (a call without one, or a recovery attempt, reports the bound at once)
  and never reads it as an ended request. A transition retried from the
  session journal after a lost reply cannot be settled by a refusal before
  Raft, since the first attempt may still apply: it stays unknown, and the
  caller's read of the request head shows the outcome of a request that
  ended meanwhile.
  The group holds at most 1,048,576 pins at once (a bound on requests in
  flight); an Acquire over it is refused before Raft as an admission bound
  and handled like any other until requests finish.
- **Session identities end with their sessions:** a session's authority
  binding records the class its identity is bound to and is deleted in the
  entry that releases or reclaims the session, so a client that churns
  identities leaves nothing behind. Every session epoch is its Open's applied
  index and the group's session-epoch high-water covers every epoch it ever
  issued, so a command of a released session is refused as retry-retired
  whether or not its identity was bound again, and a later Open of the
  identity gets a later epoch. While a session lives its identity cannot
  open a session of another class.
- **Replies that name the next head:** every ledger completion already
  carries a state digest of the record its operation wrote. After an
  Advance or a payload-cleanup chunk the gateway derives the next head with
  the same transition the replicas ran and accepts it only when its bytes
  hash to that digest; the next wave then starts from that head and from the
  build row the final cleanup chunk deleted, without reading either. A head
  that does not match is read, as before. This adds no bytes to any reply:
  carrying the head itself would have added its full encoding, kilobytes
  with an inline plan, to every completion or Propose reply, while the
  32-byte digest is already there.

### Ledger byte accounting

Create admits a request only if the ledger group's ordinary budget
(capacity minus cleanup reserve) covers the head row plus every future row the
request may write; Terminal returns the reservation. A request's admission is
its head and open-request index row, its plan (which carries every target's
mutations), the live-wave payload, and fixed-size future rows (pending wave,
continuation, terminal records, ACK, issuer sequence). The live-wave payload
(`MaxActivePayloadBytes`) is one wave's 16-byte target group ID plus its exact
replicated command. The gateway derives
it at Begin from the sealed program as the largest command any wave can stage
on the commit, abort, or conflict branch: manifest begin (coordinator scopes,
manifest record, first 15 manifest pages, coordinator mutations), each further
15-page manifest append, each participant prepare (scopes and mutations), and
the fixed-size decide, fence, release, and retire commands. Every route fence
and epoch in the command is fixed width, so the size is exact and identical on
every gateway; the replay validator re-derives it from the plan pages and the
protocol and terminal contract digests bind it. A program with a wave above
`replication.MaxCommandBytes` (16 MiB) is refused at Begin. A staged payload
above the reservation is refused before any ledger write with
`ErrDurableRequestPayloadOverReservation`; apply also refuses it.

For the two-target test write, one request admits 11,301 bytes: its 1,670-byte
inline plan, an 880-byte live payload, and 8,751 bytes of head, open-request
and fixed-size rows. The development budget (64 MiB capacity, 8 MiB cleanup reserve) admits
⌊(58,720,256 − 545) / 11,301⌋ = 5,195 concurrent requests; 545 bytes is the
issuer lane's one-time high-water row. Under a 16 MiB live-payload reservation
the same request admitted 16,798,853 bytes, so three fit.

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
stuck. A stuck request carries a stall reason, is logged once, and is not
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

Because the PostgreSQL wire protocol has no client idempotency key, the
frontend maintains a local fsynced outbox (per-table serialized for coordinated
writes, bounded pool for direct writes) so its own attempt is exactly-once
across leader/membership transitions. An application retry on a new PostgreSQL
connection creates a new identity; use native `exec_batch` for end-to-end
client idempotency. A failed statement leaves the outbox in one of two
states, and its SQLSTATE says which. If every execution of its identity
reported `ErrDurableSQLNotAdmitted` (a refusal before the ledger Create,
such as the route-convergence barrier's deadline), the outbox durably drops
the recipe before answering, so `40001` leaves nothing that could apply the
statement a second time. Otherwise the recipe is retained and the answer is
`40003`; the outbox settles that identity through the ledger before the next
statement. `ErrDurableSQLNotAdmitted` speaks only for the invocation that
returned it, so one execution that may have been admitted keeps the recipe,
as does a recipe reopened from the journal. Both rules are applied at the
writer's single statement exit (`statementError` in
[pgwire_write.go](../../internal/gatewayruntime/pgwire_write.go)).

## Limitations

- Direct-lane retries cannot recover across a split of their target group.
- A split or replica move that overtakes a coordinated request's wave no
  longer stalls it ([overtaken waves](#request-identity-and-ledger-lifecycle)),
  and one that also moved the wave's keys away aborts it. No operation
  changes a live shard's group or allocation: a split's retained group keeps
  its group, shard, allocation, range identity, lineage and forwarding rule
  ([catalog_replicated_projection.go](../../internal/splitcontroller/catalog_replicated_projection.go)),
  and a replica move steps only the fences. A route that names another
  group or allocation is never re-fenced
  (`TestDurableRequestWaveProposalRefencesOnlyACoveredRouteOfTheSameGroup`).
  Some requests still cannot advance. The recovery driver leaves each one
  stuck and exports its stall reason in `vibedb_txn_recovery_stuck{reason}`,
  logging its key digest, phase and wave once. Nothing aborts them:
  - `route_mismatch`: the sealed target no longer resolves. Either a schema
    change applied on the group before the request's first wave there, or
    the table was dropped. The logical target pins the schema generation
    and relation manifest, so no catalog resolves it again.
  - `descriptor_mismatch`: the coordinator manifest spans more than one
    command (more than 15 manifest segments of up to 64 KiB each), and a
    participant's group stepped between those commands. The later segment
    commands are rebuilt with that participant's new route reference and no
    longer seal to the descriptor the begin recorded. The coordinator would
    accept an abort with an incomplete manifest, but the request's wave
    sequence has no path that skips the remaining manifest commands.
  - `payload_mismatch`: a wave's multi-chunk payload staging was cut off
    before it sealed, and the retry rebuilt the wave with different bytes
    under newer fences. A pending wave requires a sealed build, so the
    partial build was never proposed. The ledger has no operation that
    replaces an unsealed build, though.

  A stuck request holds its ledger reservation and stays in the open-request
  index. Each group where it holds an active transaction control keeps that
  control: its coordinator from the begin on, and each participant that
  prepared. That group's schema DDL and table retirement then wait on the
  held drain, and its split's seal or replica move's ownership step waits on
  `source_transactions_active`. The driver tries the request again only when
  its head or the catalog generation changes, and neither makes it resolve.

  One reachable sequence: a write to two tables begins its coordinator on
  table A's group, and its gateway is lost before the request's waves for
  table B's group. A schema change or `DROP TABLE` on table B then
  completes; its drain on B's group is not held, because nothing of the
  request was prepared there. The request's remaining waves for B no longer
  resolve (`route_mismatch`), so it never retires, and group A's schema
  changes, table retirement, split seal and replica moves wait until an
  operator intervenes. No automatic abort exists for this yet.

  Interactive `BEGIN` transactions are not ledger-bound and the driver does
  not recover them. The planning lease limits above apply.
- Coordinated waves run sequentially per target; ledger-home ranges do not
  split online.
- RF3 writes support `INSERT VALUES`, branch-aware `ON CONFLICT DO NOTHING/UPDATE`
  (including global indexes), `DELETE`, and exact-PK `UPDATE`; `RETURNING`,
  `ORDER BY`/`LIMIT`, and nested targets remain fenced.

## Source map

- Ledger & apply: [internal/requestledger/types.go](../../internal/requestledger/types.go), [internal/requestledger/accounting.go](../../internal/requestledger/accounting.go), [internal/replicatedstate/request_ledger_apply.go](../../internal/replicatedstate/request_ledger_apply.go)
- Live-payload bound: [gateway/replicated_request_payload_bound.go](../../gateway/replicated_request_payload_bound.go)
- Recovery driver: [gateway/replicated_request_recovery.go](../../gateway/replicated_request_recovery.go), [gateway/replicated_request_recovery_service.go](../../gateway/replicated_request_recovery_service.go), [internal/requestledger/not_executed.go](../../internal/requestledger/not_executed.go)
- Service, gates & pins: [gateway/replicated_request_service.go](../../gateway/replicated_request_service.go), [gateway/replicated_request_stall.go](../../gateway/replicated_request_stall.go), [internal/routegate/machine.go](../../internal/routegate/machine.go), [internal/executionpin/transition.go](../../internal/executionpin/transition.go)
- Active-pin scan: [internal/replicatedstate/execution_pin_read.go](../../internal/replicatedstate/execution_pin_read.go), [shardservice/replicated_execution_pin_scan.go](../../shardservice/replicated_execution_pin_scan.go), [gateway/replicated_native.go](../../gateway/replicated_native.go)
- Open-request scan: [internal/requestledger/open_request_index.go](../../internal/requestledger/open_request_index.go), [internal/replicatedstate/request_ledger_open_scan.go](../../internal/replicatedstate/request_ledger_open_scan.go), [shardservice/replicated_open_request_scan.go](../../shardservice/replicated_open_request_scan.go)
- Direct lane & pgwire outbox: [gateway/replicated_direct_mutation.go](../../gateway/replicated_direct_mutation.go), [internal/gatewayruntime/pgwire_write.go](../../internal/gatewayruntime/pgwire_write.go)
- Chaos gates: [`durable-rf3-external.yml`](../../.github/workflows/durable-rf3-external.yml), [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml)
