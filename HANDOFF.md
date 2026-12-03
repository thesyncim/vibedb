# Handoff: fix/prepared-txn-drain-holds-5

## State

Branch `fix/prepared-txn-drain-holds-5`, from `9730d1e58`
(`fix/prepared-txn-drain-holds-4`). Not pushed.

## Defect

`TestGatewayHotShardMutationProcesses` failed about 1 run in 3 with
`durable request staged payload mismatch`: a topology step overtook an
admitted request's sealed wave. `299076fbc` re-fences the staged wave under
the group's current fences (design in
`docs/design/exactly-once-writes.md`, "Overtaken waves").

## Done on this branch

1. Single-group coordinator begin overtaken. The settlement decoded the
   group's completion against the attempt's rebuild, whose fingerprint
   differs from the staged begin's in the begin's own manifest route
   reference. `DurableRequestWaveSettlement` now receives the proposed
   bytes. A settled wave read back from the ledger accepts a completion
   of the staged wave under covering fences
   (`durableRequestWaveCompletionMatches`).
   Tests: `TestRF3OvertakenFirstWaveCompletesOnRetry` (1- and 2-group).
2. Recovery driver settles an abandoned overtaken request:
   `TestRF3RecoverySettlesAnAbandonedOvertakenRequest`. The driver's gateway
   gets the new catalog with `fixture.publish`; no member is partitioned.
3. Keys moved by the step: admission refused the wrong-shard plan as an
   admission bound (`internal/replicatedstate/apply.go`, transaction
   branch of `AdmitCommandAt`). It is now admitted and applies as a vote,
   so the request aborts. Tests:
   `TestTransactionWrongShardFirstWaveIsAdmittedAsAVote`,
   `TestRF3OvertakenWaveWhoseKeysMovedAborts`.
4. Still-stuck cases are documented with what an operator sees
   (`docs/design/exactly-once-writes.md#limitations`).
5. Tests that attack the relaxations: `gateway/replicated_request_refence_test.go`,
   `internal/distributedtxn/target_ref_covered_test.go`.
   `sameDurableRequestWaveIdentity` now also requires the same mutations.

## Open

- `route_mismatch` (schema change before the first wave, dropped table),
  `descriptor_mismatch` (a participant stepped between the commands of a
  manifest larger than 15 segments) and `payload_mismatch` (an unsealed
  multi-chunk staging rebuilt differently) still stick. For the last one,
  PutPending needs a sealed build, so the partial build was never proposed.
  A ledger operation that replaces an unsealed build would close it.
- Lab: the baseline `cf03693d5` did not reproduce the payload mismatch in
  24 runs, 12 serial and 12 in three parallel containers, all at
  `--cpus=2` with a parallel replicatedstate test. Under the same
  conditions the tip passed 22 of 24 runs with no payload mismatch and no
  abort. The 2 failures were the known `shard-control replicas
  unavailable … invalid control frame` error. The custom-table and
  multi-relation lab tests were not run: the host disk filled up (3 GiB
  free) and Docker Desktop stopped.
- The full verify suite failed only for environmental reasons (`no space
  left on device`, a build killed, one pipe i/o timeout under load).
  Rerun it once the disk has room. Stale test temp directories under
  `$TMPDIR` (several of 2.3 GiB) were not deleted.
