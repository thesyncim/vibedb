// Package wasmext implements a pure-Go, zero-CGO, zero-unsafe, batched columnar
// WebAssembly 1.0 runtime engineered for sandboxed, crash-isolated, fuel-metered
// VibeDB extensions (including TinyGo -target=wasip1 / -target=wasi modules).
//
// Design overview:
//   - Binary decoder (decode.go): hardened WebAssembly 1.0 + bulk-memory +
//     sign-extension + non-trapping float-to-int binary parser with strict
//     allocation caps against malformed/hostile inputs.
//   - Single-pass validator & flat-IR compiler (compile.go, ir.go, optimize.go):
//     validates stack typing, control flow, and memory/table/global invariants,
//     emitting a compact 16-byte/instruction pointer-free instruction tape with
//     pre-resolved branch targets and peephole superinstruction fusion for hot
//     TinyGo loops.
//   - Survivability-hardened VM & pool (vm.go, pool.go, wasi.go):
//     pre-allocated pooled instances with zero heap allocations on warm scalar
//     and batched invocations, deterministic basic-block/back-edge fuel metering,
//     strict linear-memory page caps, full trap isolation with automatic poison
//     quarantine, instant unload/memory reclamation, and a minimal sandboxed
//     wasi_snapshot_preview1 host environment.
//   - Columnar Batch ABI (batch_abi.go):
//     transfers contiguous int64, float64, binary int64, and Arrow-style packed
//     byte columns into an instance's reusable scratch window and evaluates
//     1,024–16,384 rows per WASM boundary crossing at 0 B/op, 0 allocs/op.
package wasmext
