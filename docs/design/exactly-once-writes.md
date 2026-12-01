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
    Sealed --> Prepared: result + ACK capability durable
    Prepared --> Terminal: execution pin released w/ cert
    Terminal --> Acked: caller proves ACK capability
    Acked --> [*]: bounded GC (256 rows/step)
```

Once **Sealed**, recovery replays immutable plan pages without re-planning SQL.
Work executes in **waves** (≤256 steps/wave) fenced by:
- **Route-gate sessions (`AcquireShared`/`ReleaseShared` vs `BeginExclusive`/
  `ReleaseExclusive`):** Order request waves against splits, moves, and schema
  drains; route-pin rows in the ledger make every step resumable.
- **Execution pins:** Logical leases measured in catalog applied indexes (no
  wall-clock dependency); takeover requires catalog progress strictly past the
  prior lease fence. A pin's binding carries its request's full 89-byte
  canonical `RequestKey` (replication admission rejects a key that does not
  decode), so an active pin is enough to rebuild the ledger key and read the
  request's head. The ledger-home group keeps an index of active pins; a
  leader-only, ReadIndex-fenced scan under the transaction-recovery capability
  pages it by PinID (at most 256 records per call, resumable from the last
  PinID). No gateway component consumes the scan yet.
- **Open-request index:** Active pins do not find every unfinished request:
  Create precedes pin acquisition, and a Planning or Expired head has no pin.
  The ledger group therefore indexes every head that is not yet Terminal
  (Planning, Expired, Sealed, Prepared), since each still holds ledger
  reservation; an Expired head keeps its wave, terminal and payload
  reservation until RestartPlanning. Create inserts the row and Complete, the
  only transition into Terminal, deletes it, each in the same apply batch as
  the head. Each row is 123 resident bytes charged to the ledger's ordinary
  capacity; reopen and snapshot admission prove the rows equal the open
  heads. A leader-only, ReadIndex-fenced scan under the
  transaction-recovery capability pages it in (ledger home, request key)
  order, at most 256 entries per call, each carrying the request key, request
  digest, phase, revision, next step ordinal and planning-lease expiry index,
  enough to call `Replay` directly. No gateway component consumes the scan
  yet.

### Stalled requests

A request whose drive cannot advance returns `ErrDurableRequestUnresolved` joined with
the sentinel that names why. Only a retained identity, revision, or byte-CAS
conflict (ledger result 13) is `ErrDurableRequestConflict`; ledger results 14,
15, and 16 are `ErrDurableRequestCapacity`, `ErrDurableRequestLedgerNotFound`,
and `ErrDurableRequestStaleHome`, and a mismatched manifest descriptor, staged
payload, or target route, a participant refusal, an unavailable pin session, or
a pin held by another controller each have their own sentinel. Every one of
them makes the drive re-read the head and resume only proven progress. The
reasons are counted in `vibedb_durable_request_stalls_total`
([observability](../operations/observability.md#durable-request-stall-reasons)).

## PostgreSQL autocommit writes

Because the PostgreSQL wire protocol has no client idempotency key, the
frontend maintains a local fsynced outbox (per-table serialized for coordinated
writes, bounded pool for direct writes) so its own attempt is exactly-once
across leader/membership transitions. An application retry on a new PostgreSQL
connection creates a new identity; use native `exec_batch` for end-to-end
client idempotency.

## Limitations

- Direct-lane retries cannot recover across a split of their target group.
- Coordinated waves run sequentially per target; ledger-home ranges do not
  split online.
- RF3 writes support `INSERT VALUES`, branch-aware `ON CONFLICT DO NOTHING/UPDATE`
  (including global indexes), `DELETE`, and exact-PK `UPDATE`; `RETURNING`,
  `ORDER BY`/`LIMIT`, and nested targets remain fenced.

## Source map

- Ledger & apply: [internal/requestledger/types.go](../../internal/requestledger/types.go), [internal/replicatedstate/request_ledger_apply.go](../../internal/replicatedstate/request_ledger_apply.go)
- Service, gates & pins: [gateway/replicated_request_service.go](../../gateway/replicated_request_service.go), [gateway/replicated_request_stall.go](../../gateway/replicated_request_stall.go), [internal/routegate/machine.go](../../internal/routegate/machine.go), [internal/executionpin/transition.go](../../internal/executionpin/transition.go)
- Active-pin scan: [internal/replicatedstate/execution_pin_read.go](../../internal/replicatedstate/execution_pin_read.go), [shardservice/replicated_execution_pin_scan.go](../../shardservice/replicated_execution_pin_scan.go), [gateway/replicated_native.go](../../gateway/replicated_native.go)
- Open-request scan: [internal/requestledger/open_request_index.go](../../internal/requestledger/open_request_index.go), [internal/replicatedstate/request_ledger_open_scan.go](../../internal/replicatedstate/request_ledger_open_scan.go), [shardservice/replicated_open_request_scan.go](../../shardservice/replicated_open_request_scan.go)
- Direct lane & pgwire outbox: [gateway/replicated_direct_mutation.go](../../gateway/replicated_direct_mutation.go), [internal/gatewayruntime/pgwire_write.go](../../internal/gatewayruntime/pgwire_write.go)
- Chaos gates: [`durable-rf3-external.yml`](../../.github/workflows/durable-rf3-external.yml), [`durable-rf3-multirelation.yml`](../../.github/workflows/durable-rf3-multirelation.yml)
