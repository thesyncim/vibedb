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

Encoders should append into caller-owned destination buffers (for example,
`AppendRecord(dst []byte, ...)`) rather than allocating fresh slices. Enforce
allocation bounds with `testing.AllocsPerRun`; the
[benchmark gate](../../bench/gate/README.md) rejects any regression in gated
`allocs/op` and any `B/op` increase above 5%.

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
