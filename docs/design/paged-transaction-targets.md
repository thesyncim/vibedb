# Paged transaction targets

[Documentation](../README.md) / [Design](README.md) / Paged transaction targets

Status: proposed. Today one RF3 transaction can change at most 256 rows
per table per shard group (`replicatedstate.MaxDistinctMutations`). A
`COPY` of 257 rows into one group fails with `54000`. This design
removes that limit without raising the per-command bound, which feeds
the apply batch, the command digest and the frozen capacity profile.

## Where the limit bites

The gateway profiles already allow 50,000 to 10 million mutations per
transaction (`gateway/profile.go`). The binding cap is per command: the
SQL target builder refuses a 257th mutation for one relation in one
group (`appendReplicatedSQLMutation` in
`gateway/replicated_sql_transaction.go`), and the participant store
moves read checks to fallback at the same bound. Both the request
ledger path (autocommit, `COPY`) and the interactive coordinator build
targets through these builders, and both send the same participant
commands.

## Why one command cannot grow

A target's whole write set travels in one `StagePrepareTarget` and is
published by one `ApplyReleaseTarget`. Each becomes one durable apply
batch on every replica, and an apply batch must fit the page cache in
one atomic publication. The bound is structural, so the write set has
to cross the log as several commands.

## Shape

A target with more than one page of mutations runs these commands, all
under the transaction's client identity with consecutive sequences:

1. `StagePrepareTargetPage` × (n−1). Each page carries at most
   `MaxDistinctMutations` mutations per relation and records them as
   payload rows keyed `(txn, relation, page)` with their intents. The
   control stays `TargetStaged` and counts `PagesStaged`. A page that
   meets a foreign intent or a failed condition records the refusal
   code; every later page and the final prepare then vote no.
2. `StagePrepareTarget` for the last page. It checks
   `PagesStaged == page`, takes the prepare timestamp and the closure
   hold, and votes exactly as today. A single-page target sends only
   this command, so the existing protocol is the n = 1 case.
3. After a commit decision, `ApplyReleaseTargetPage` × (n−1), then
   `ApplyReleaseTarget`. Each publishes one page's mutations at the
   same commit timestamp and deletes that page's payload row and
   intents. The control moves to `TargetReleasing` with
   `PagesReleased`. The final command releases the closure hold,
   decrements the active count and moves to `TargetReleased`.
4. Abort releases pages the same way with deletes only.

## Why readers see all or nothing

- Range and scan reads refuse while `TransactionIntentRows != 0` in
  the group (`data_read.go`). Unreleased pages keep their intents, so
  no current-time scan observes a half-released target.
- Point reads refuse a key that still holds an intent. A key in an
  already-released page returns its committed value, which is what a
  read after the commit decision must see. This is the same visibility
  a read has today after group A released and group B has not.
- `AS OF` reads need the closed timestamp to reach their time. A target
  holds closure at its prepare timestamp while prepared
  (`targetHoldsClosure`), and `TargetReleasing` must hold it too, until
  the final release. So no `AS OF` read at or after the commit time runs
  between pages.

## Pages are key-disjoint

The builders keep one mutation per `(relation, key)` and skip a read
check for any written key, so splitting a relation's mutation list
cannot put one key in two pages. The machine verifies it: a page whose
intent key is already held by the same transaction is corrupt caller
data. A unique global-index swap is one net mutation on the entry key,
so it never spans pages either. Conditions are checked at stage time
against current state; the intents then hold every page's keys until
release, so a page's release re-plan sees exactly what its stage saw.

## Refusal, abort and fences

- A refused page keeps the intents of earlier pages. The control
  records the refusal, stays active, and only paged
  `AbortReleaseTarget` commands remove those intents, one page each.
  The gateway that saw the refusal drives them; recovery does the same
  from the recorded counters.
- An abort fence or cancellation witness for a target that already has
  `PagesStaged = k > 0` becomes a paged abort: the fence records the
  decision, and abort releases clear the k pages.
- A staging target with at least one page is an active control. It
  holds the route-gate drain (`syncRouteGateHolds`) like a prepared
  target, so no split moves its payload rows. A drain that is already
  under way makes the first page vote no, as a prepare does today.

## Recovery

All progress is in the replicated control row. A gateway resuming a
transaction reads `PagesStaged` or `PagesReleased` and sends the next
page. A command whose page index does not equal the recorded counter is
a no-op conflict, so a replayed or reordered command changes nothing.
The sealed request program (`BuildDurableRequestLogicalProgram`) must
record the page count and boundaries per target, so replay rebuilds
identical commands without evaluating SQL again. The interactive
coordinator stores the same split in its decision record.

## Bounds

- Resident transaction state per group stays capped at 128 MiB. That cap,
  not a row count, becomes the limit on one target.
- A page is planned against `MaxBatchBytes` as well as the row count.
- The gateway's wave planner treats each page as one command. Pages of
  different targets can share a wave; pages of one target are ordered.

## Cost while pages are in flight

Current-time scans of the group refuse with
`ErrReplicatedReadIntentActive` while any intent row exists. A
100,000-row target in one relation is 391 stage pages and 391 release
pages, so scans of that group stay refused for about 782 committed Raft
entries instead of 2. The per-entry latency on a loaded host is not yet
measured. The first implementation step benchmarks it and states the
number here. Point reads of other keys, and `AS OF` reads before the
prepare timestamp, keep working.

## Compatibility

New operations get new `ReplicatedOperation` codes (retired codes are
never reused), the target state machine gains `TargetReleasing`
(`distributedtxn/codec.go` state range and `journal.go` revision ranges
move with it), and the control gains `PagesStaged` and `PagesReleased`.
The paged semantics are named in `deterministicBundleApplySemantics`,
so the apply contract digest changes. A replica whose binary predates
the change cannot open a group sealed with the new contract, so an
entry it cannot apply never reaches it. Moving an existing cluster
across that digest is the rolling-upgrade gap tracked separately; until
it closes, the change needs a full restart on one binary.
