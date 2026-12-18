# Coding conventions

[Documentation](../README.md) / [Developer guide](README.md)

Document three things for each exported operation. Who owns the result?
What can change if the call fails? Which failures allow a retry?
For example, consider a write that commits just as the connection closes.

## Errors and identity

Return an exported `Err...` value whose text starts with a prefix. The
storage and SQL packages use `"vibedb: ..."`, and service packages use
their own name, such as `"raftservice: ..."`. Follow the package you are
in. Wrap with `%w`. A typed error that adds metadata should implement
`Unwrap()` so callers can use `errors.Is` and `errors.As` without parsing
text.

```go
var ErrTooLarge = errors.New("vibedb: table chunk address space exhausted")

return fmt.Errorf("%w: need=%d", ErrTooLarge, need)
```

| What happened | What to preserve |
| --- | --- |
| Rejected before admission | Return the specific refusal, such as `ErrDurableSQLNotAdmitted`, `ErrServingFence` or `ErrIngressFull`. |
| Possibly admitted, reply missing | Preserve `ErrOutcomeUnknown`. A new ID could apply the write twice. |
| Service shutting down | Use `internal/serviceerrors` so cleanup preserves the underlying error. |

Create the request ID before sending anything. Keep the ID and canonical
bytes together for every [retry after possible admission](../design/exactly-once-writes.md#retry-contract).
When adding a coordinate that affects routing or visibility, include it
in the command fence. Test rejection of a command with the previous value.

## Resource bounds and concurrency

1. Limit both item count and bytes for queues, caches, histories and wire
   decoders. Check lengths before allocation. Reject zero, negative and
   over-limit bounds in constructors with an appropriate `ErrInvalid*` error.
2. Allow groups, nodes and sessions to grow after startup. Size storage
   from the declared maximum or grow it under a cap. Keep client traffic
   and Raft peers on independent budgets.
3. Wait for an observable condition with a deadline. Use
   [virtual time](testing-strategy.md#core-testing-rules) for timers and retries.

## Allocations, platform code, and `unsafe`

Let the caller reuse memory with an encoder such as `AppendRecord(dst []byte, ...)`.
Use `testing.AllocsPerRun` to check a tight allocation bound. The
[benchmark gate](../../bench/gate/README.md) rejects increases in
`allocs/op` and increases above 5% in `B/op`.

Use platform suffixes such as `_linux.go`, `_darwin.go` and `_windows.go`.
Provide a build-tagged `_other.go` implementation that refuses unsupported
operations safely. CI includes 32-bit Linux and Windows builds.
Compare every [SIMD kernel](../simd.md) against its portable fallback.

Check [unsafe memory rules](../../UNSAFE.md) before using `unsafe`.
[Regenerate the inventory](../STYLE.md#generated-documents) whenever the
set of files changes.

## Source map

- [Request ownership](../../internal/raftservice/owner.go)
- [Gateway admission and execution](../../gateway/durable_sql_request_executor.go)
- [Build compatibility tests](../../internal/buildgate/buildgate_test.go)
