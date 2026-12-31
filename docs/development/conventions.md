# Coding conventions

[Documentation](../README.md) / [Developer guide](README.md)

Every exported operation should document who owns its returned values, what
state changes may already have occurred on failure, and when a caller may
safely retry.

## Errors and identity

Export sentinel errors as `Err...` values prefixed with the owning package's
namespace: storage and SQL packages use `"vibedb: ..."`, while service
packages use their own prefixes such as `"raftservice: ..."`. Wrap errors
with `%w`, and implement `Unwrap()` on typed errors that carry additional
metadata so callers can inspect them with `errors.Is` and `errors.As`
without parsing error strings:

```go
var ErrTooLarge = errors.New("vibedb: table chunk address space exhausted")

return fmt.Errorf("%w: need=%d", ErrTooLarge, need)
```

Follow these rules at failure boundaries:

| Failure condition | Required behavior |
| --- | --- |
| Refusal before admission | Return the specific refusal sentinel, such as `ErrDurableSQLNotAdmitted`, `ErrServingFence`, or `ErrIngressFull`. |
| Lost reply after possible admission | Preserve `ErrOutcomeUnknown`. Because the write may have committed, retrying with a new request ID can apply it twice. |
| Service shutdown | Use `github.com/thesyncim/vibekit/serviceerrors` so cleanup preserves the underlying error. |

Generate the request ID before transmitting a request, and keep that ID
paired with the canonical encoded bytes for every
[retry after possible admission](../design/exactly-once-writes.md#retry-contract).
Whenever a new routing or visibility coordinate is introduced, include it in
the command fence and add a test confirming that a stale coordinate causes
command rejection.

## Resource bounds and concurrency

- Bound all queues, caches, histories, and wire decoders by both item count
  and byte size, validating lengths before allocating. Constructors must
  reject zero, negative, and over-limit bounds with the corresponding
  `ErrInvalid*` error.
- Allow the number of groups, nodes, and sessions to grow after startup by
  sizing storage from the declared maximum or expanding it under an explicit
  cap. Budget client traffic and Raft peer traffic separately so one cannot
  starve the other.
- Wait for observable state transitions with a deadline, and use
  [virtual time](testing-strategy.md#core-testing-rules) for timers and
  retry schedules in tests.

## Allocations, platform code, and `unsafe`

Every operation in the library and its dependencies has an owner and a
last use. Document which arguments are borrowed, what backs the result and
who releases retained state. Callbacks and asynchronous handoffs need an
explicit end to the borrow. On failure, cancellation, eviction and shutdown,
detach views and wait for outstanding users before recycling their storage.

Use caller-owned destinations, worker scratch and bounded memory-library
leases to avoid internal per-operation allocation. Measure setup, growth and
owned results separately. For a strict allocation check, put the entire
measured sequence in one `testing.AllocsPerRun(1, fn)` call. This catches
an occasional allocation that an integer average can hide. Run concurrency
and teardown tests under the race detector separately.

Keep the Go collector enabled when measuring GC behavior. Record total
heap allocations and collections over a fixed workload, including rare
misses. For leased storage, also report acquisitions, releases and retained
bytes, then verify release after shutdown. The [overflow read benchmarks](../benchmarks/README.md#garbage-collection-and-overflow-leases)
show how to separate these measurements.

`make allocation-contracts` checks representative operations in the library
and all ten pinned companion modules. A skipped or missing test fails the
[contract check](../../scripts/ci/allocation_contracts.py).
The [benchmark gate](../../bench/gate/README.md) also checks for changes
in allocation counts and increases in bytes per operation above 5%.

Place platform-specific code in files suffixed with `_linux.go`,
`_darwin.go`, or `_windows.go`, paired with a build-tagged `_other.go`
fallback that safely rejects unsupported operations. Because CI cross-compiles
for 32-bit Linux and Windows targets, avoid assumptions that only hold on
64-bit hosts, and verify every [SIMD kernel](../simd.md) against its
portable fallback.

Before introducing `unsafe`, review the rules in [UNSAFE.md](../../UNSAFE.md).
Whenever the set of files using `unsafe` changes,
[regenerate the inventory](../STYLE.md#generated-documents).

## Source map

- [Request ownership](https://github.com/thesyncim/vibedb-cluster/blob/main/internal/raftservice/owner.go)
- [Gateway admission and execution](https://github.com/thesyncim/vibedb-cluster/blob/main/gateway/durable_sql_request_executor.go)
- Build compatibility tests
