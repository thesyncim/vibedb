# Coding conventions

[Documentation](../README.md) / [Developer guide](README.md)

Document result ownership, possible state changes on failure and retry
conditions for every exported operation.

## Errors and identity

Return an exported `Err...` value with the package's error prefix.
Storage and SQL use `"vibedb: ..."`. Service packages use their own
names, such as `"raftservice: ..."`.

Wrap errors with `%w`. Typed errors that add metadata should implement
`Unwrap()`. Callers must be able to use `errors.Is` and `errors.As`
without parsing messages.

```go
var ErrTooLarge = errors.New("vibedb: table chunk address space exhausted")

return fmt.Errorf("%w: need=%d", ErrTooLarge, need)
```

| Failure | Required behavior |
| --- | --- |
| Refusal before admission | Return the specific refusal, such as `ErrDurableSQLNotAdmitted`, `ErrServingFence` or `ErrIngressFull`. |
| Lost reply after possible admission | Preserve `ErrOutcomeUnknown`. The write may have committed. A new request ID could apply it twice. |
| Service shutdown | Use `internal/serviceerrors` to preserve the underlying error during cleanup. |

Create the request ID before sending the request. Keep the ID and
canonical bytes together for every [retry after possible admission](../design/exactly-once-writes.md#retry-contract).
Include each new routing or visibility coordinate in the command fence.
Test that the previous value causes command rejection.

## Resource bounds and concurrency

- Bound queues, caches, histories and wire decoders by item count and
  bytes. Validate lengths before allocation. Constructors must reject
  zero, negative and over-limit bounds with the appropriate `ErrInvalid*`
  error.
- Support growth in the number of groups, nodes and sessions after
  startup. Size storage from the declared maximum or grow it under a cap.
  Budget client traffic and Raft peer traffic independently.
- Wait for an observable condition with a deadline. Use
  [virtual time](testing-strategy.md#core-testing-rules) for timers and retries.

## Allocations, platform code, and `unsafe`

Accept caller-owned buffers in encoders such as `AppendRecord(dst []byte, ...)`.
Check allocation bounds with `testing.AllocsPerRun`. The
[benchmark gate](../../bench/gate/README.md) rejects increases in gated
`allocs/op` and increases above 5% in `B/op`.

Use platform suffixes such as `_linux.go`, `_darwin.go` and `_windows.go`.
Provide a build-tagged `_other.go` implementation that safely rejects
unsupported operations. CI includes 32-bit Linux and Windows builds.
Compare every [SIMD kernel](../simd.md) against its portable fallback.

Review the [unsafe memory rules](../../UNSAFE.md) before using `unsafe`.
[Regenerate the inventory](../STYLE.md#generated-documents) whenever the
set of files using `unsafe` changes.

## Source map

- [Request ownership](../../internal/raftservice/owner.go)
- [Gateway admission and execution](../../gateway/durable_sql_request_executor.go)
- [Build compatibility tests](../../internal/buildgate/buildgate_test.go)
