# Paged transaction targets

[Documentation](../README.md) / [Design](README.md) / Paged transaction targets

Status: proposed. Today one RF3 transaction can change at most 256 rows
per table per shard group (`replicatedstate.MaxDistinctMutations`). A
`COPY` of 257 rows into one group fails with `54000`. This design
removes that limit without raising the per-command bound, which feeds
the apply batch, the command digest and the frozen capacity profile.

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

## Recovery

All progress is in the replicated control row. A gateway resuming a
transaction reads `PagesStaged` or `PagesReleased` and sends the next
page. A command whose page index does not equal the recorded counter is
a no-op conflict, so a replayed or reordered command changes nothing.
The sealed request contract records the page count per target, so
replay rebuilds identical pages without evaluating SQL again.

## Bounds

- Resident transaction state per group stays capped at 128 MiB. That cap,
  not a row count, becomes the limit on one target.
- A page is planned against `MaxBatchBytes` as well as the row count.
- The gateway's wave planner treats each page as one command. Pages of
  different targets can share a wave; pages of one target are ordered.

## Compatibility

New operations get new `ReplicatedOperation` values, and the control
gains two counters in a new codec revision. A replica that does not know
the operation refuses it at admission, so nothing reaches the log in a
mixed cluster. The gateway sends paged commands only when every member's
advertised profile includes them. Until then, oversized targets fail as
they do today.
