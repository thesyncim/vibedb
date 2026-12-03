# Handoff: fix/prepared-txn-drain-holds-3

## State

Branch `fix/prepared-txn-drain-holds-3`, from `38ebacc94`, with origin/main
(#561, #562) merged. Not pushed. Every phase is committed.

## Done

- Phase 0: merged origin/main. Authority classes 3, 4 and 7 are retired, and
  4 and 7 are now tested at decode too.
- Phase 1: `statementError` in `internal/gatewayruntime/pgwire_write.go` is the
  single exit of a failed statement. The direct-to-coordinated fallback runs
  inside the retry loop.
- Phase 3: the gate's held count is `ActiveTransactionCount`, and a schema
  transition is refused while that count is nonzero.
- Phase 4: `acquireGate` releases its own drain on failure. A drain held by
  transactions can be released. `Recover` walks orphaned journal directories.
- Phase 2: the convergence waiter refreshes the catalog on a backoff from
  25 ms to 250 ms.
- Phase 5: SQLSTATE mapping for topology races.
- Phase 6: the cost test asserts zero probes.

## Open

1. **Hot-shard lab failure, likely triggered by Phase 2.**
   `TestGatewayHotShardMutationProcesses` failed 2 of 6 runs at HEAD with
   `durable request staged payload mismatch`. That mode appeared 0 times in 7
   runs before Phase 2: 2 runs after Phase 1, and 5 runs at `23f624352`. The 1
   baseline failure there was the known split-controller stall.

   The sequence is:
   - An admitted native request's staged wave is stale-fenced by a split.
   - The exact retry re-plans (`matching plan=false`).
   - Replay re-stages the wave from the new catalog in
     `gateway/replicated_request_lifecycle_runner.go:226-238`.
   - The re-staged wave no longer equals the sealed wave.

   The faster catalog convergence only exposes this; the bug is the
   documented "target superseded by a split" limitation of admitted requests.
   Fix the replay path, not the barrier.
2. **Not done:** removing the dead routegate pin counters and records. That
   change is not contained: it touches the 132-byte status, outcome and head
   formats across routegate, replicatedstate storage, snapshot verification,
   the shard-native wire, the gateway decoder, the manifest and the goldens.
   The DDL drain proof still hashes the zero `ReleasedPins` field.
3. **Phase 3 caveat:** a coordinator begun during a drain (its local vote is
   no) is active until it is aborted and retired. A schema transition proposed
   in that window is refused, and the DDL fails and can be retried. This
   matches the documented XX000 `ADD COLUMN` limitation.

## Verify

- `go build ./... && go vet ./...`
- `go test -count=1 -timeout 40m ./gateway/... ./internal/gatewayruntime/... ./internal/replicatedstate/... ./internal/raftservice/... ./shardservice/... ./pgwire/... ./internal/buildgate/... ./internal/replication/... ./internal/requestledger/... ./internal/routegate/...`
- `go generate ./internal/featurestate ./internal/conformance`, then check that
  `git status` shows no changes.
- Lab recipe: see the user's memory note `linux-lab-for-process-tests`.
