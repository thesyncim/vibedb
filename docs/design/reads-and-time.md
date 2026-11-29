# Reads, leases, and time

[Documentation](../README.md) / [Design](README.md) / Reads and time

Every single-group RF3 read observes a cut of one Raft group. Default
non-transactional multi-group reads return independent per-group cuts, while
interactive multi-shard transactions (`internal/distributedtxn`) coordinate a
global MVCC `ReadCut` using a lock-free Hybrid Logical Clock and closed-timestamp
tracker (`internal/hlc`).

## Read modes

| Mode | Admission | Guarantee |
| --- | --- | --- |
| Leader `ReadIndex` | Serving fence + current leader + quorum `ReadIndex` applied locally | Linearizable per group |
| Leader read authority | Serving fence + valid quorum-granted elapsed-clock token | Linearizable per group (under clock-rate bound) |
| Catalog / ledger / recovery reads | Leader quorum `ReadIndex` only (never lease or follower) | Linearizable authority observation |
| Follower read | Serving fence + local applied index ≥ caller floor | Caller floor only (**not linearizable**, no staleness bound) |
| Follower read with leader barrier (`ReadFollower`) | Leader `ReplicatedReadBarrier` returns an applied floor ≥ the commit index at invocation; any replica serves once its applied index reaches it | Linearizable per group, no clock assumption |
| `read_batch` / SQL `SELECT` | Per-group leader cuts (`read_batch` returns explicit sorted cut vector) | Independent per-group cuts |

Leadership or incarnation loss before apply fails the read closed. Active
transaction intents fail reads closed rather than blocking.

## Linearizable follower reads

`gateway.Profile.ReadPolicy = shardservice.ReadFollower` moves the data read
off the leader in two legs:

1. **Barrier.** `ReplicatedReadBarrier` runs the leader's ordinary
   linearizable path (shared `ReadIndex` round, or a validated read authority)
   and returns only the applied floor `I` of that cut. No data moves and no
   pin outlives the reply.
2. **Read.** The request carries `I` (`ReadAppliedFloor`) to a follower, which
   serves from its own state once it has applied `I`.

A committed index names exactly one log entry, so a replica with applied ≥ `I`
holds every write acknowledged before the read began; neither a clock nor the
leader's identity is consulted on the follower. `I` is valid only for the read
that requested it.

- **Lag.** A follower behind `I` parks the read instead of refusing it. Parked
  reads hold no serving pin, share the `MaxPendingReadItems` bound with
  `ReadIndex` reads, and are bounded in time by the request deadline.
- **Failure.** A term change returns `NotLeader` and the gateway retries with
  the same `I`; a serving-fence edge or owner stop fails the read closed. The
  follower leg gets `min(attempt timeout, remaining/2)`; on lag, timeout, or an
  unreachable follower the gateway serves the read from the leader, so
  follower lag is never surfaced while a leader answers.
- **Scope.** Read-only statements. Writes and their internal reads always use
  the leader. Only the data source is consulted on the follower: request
  ledger, execution pin, route gate, and transaction-recovery reads stay
  leader-only. Multi-group reads take one barrier per group and remain
  independent per-group cuts.
- **Cost.** One barrier RPC, one or two follower probes, and the read, against
  one RPC for a hinted leader read. The follower leg picks the first
  non-leader in route order and does not spread load across followers.

A PostgreSQL session selects it with `SET vibedb.read_policy = 'follower'`
(default `strong`), applied only to the per-execute profile of that session's
read-only statements outside explicit transaction blocks; the Go API sets it
per profile. See [PostgreSQL wire adapter](../api/pgwire.md). Peers exchanging
these frames must run the same wire grammar.

## Read authority

Replaces per-read `ReadIndex` round trips with a quorum-granted lease bound to
a monotonic elapsed clock (`CLOCK_BOOTTIME` on Linux, which counts suspend
time):

```mermaid
sequenceDiagram
    participant H as Leader
    participant V as Voters
    H->>H: StartAt = elapsed clock
    H->>V: AuthorityRequest (term, config & policy digest)
    V-->>H: grant (block elections for D on voter clock)
    H->>H: serve locally until StartAt + D·(1-ρ)/(1+ρ) - margin
```

- **Default policy (Linux fresh RF3 clusters):** `D = 5 s`, drift bound
  `ρ = 10%`, margin `1 ms` → ~4.09 s usable window and ~6.11 s restart
  quarantine (preventing pre-crash promises from overlapping a new leader).
- **Fail-closed:** Clock rollback permanently disables authority for that owner;
  macOS/non-Linux platforms stay on `ReadIndex`.
- **Tradeoff:** Leader crash failover waits up to `D` for voter promises to
  expire before electing a replacement.

## Time domains

| Domain | Source | Used for |
| --- | --- | --- |
| Raft & logical ticks | Term/index + 50 ms owner ticker | Commit order, elections, WAL cadence, checkpoints |
| Catalog / execution pins | Monotone generations & applied-index intervals | Routing, route gates, cooldowns, request takeover |
| Read authority | `CLOCK_BOOTTIME` elapsed clock | Leader read leases only |
| Wall clock (UTC) | System clock | TLS cert validity, RPC deadlines, retry backoff |

No consensus or ordering decision derives from UTC. CI runs
[`clock-fault-matrix.yml`](../../.github/workflows/clock-fault-matrix.yml) on
Linux to qualify UTC steps (TLS fail-closed), logical pulses, leader isolation,
and process `SIGSTOP`/resume.

## Limitations

- Default non-transactional multi-group reads still use independent per-group
  cuts (global MVCC `ReadCut` is provided by `internal/hlc` +
  `internal/distributedtxn` for interactive multi-shard transactions).
- Read authority is Linux-only and adds up to `D` to crash failover latency.
- Live process UTC stepping is not injected by the clock-fault matrix.

## Source map

- Data reads: [internal/raftservice/data_read.go](../../internal/raftservice/data_read.go), [gateway/replicated_sql_read.go](../../gateway/replicated_sql_read.go)
- Read authority: [internal/raftauthority/authority.go](../../internal/raftauthority/authority.go), [clock_linux.go](../../internal/raftauthority/clock_linux.go), [internal/raftmember/read_authority.go](../../internal/raftmember/read_authority.go)
- HLC global MVCC & interactive 2PC: [internal/hlc/clock.go](../../internal/hlc/clock.go), [internal/hlc/mvcc_cut.go](../../internal/hlc/mvcc_cut.go), [internal/distributedtxn/interactive_mvcc.go](../../internal/distributedtxn/interactive_mvcc.go)
- Conflict clock: [internal/txnclock/clock.go](../../internal/txnclock/clock.go)
