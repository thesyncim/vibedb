// Package wasmext implements VibeDB's pure-Go, zero-CGO, zero-unsafe,
// crash-isolated, batched columnar WebAssembly 2.0 + 128-bit SIMD runtime
// powered by wazero's native machine-code JIT compiler (arm64 NEON / amd64
// SSE-AVX2, with automatic interpreter fallback on 386/unsupported targets).
//
// Design overview:
//   - Native JIT + WASM 128-bit SIMD (runtime.go):
//     Compiles WebAssembly 2.0 + Fixed-Width 128-bit SIMD (v128) modules once
//     into native machine code via wazero (api.CoreFeaturesV2) with hard
//     linear-memory page caps (WithMemoryLimitPages) and deterministic context
//     cancellation / infinite-loop termination (WithCloseOnContextDone).
//   - Sandboxed WASI & Native archsimd Host Intrinsics (wasi.go, host_simd*.go):
//     Provides a minimal zero-alloc, zero-filesystem-escape wasi_snapshot_preview1
//     environment plus zero-copy hardware SIMD vector intrinsics on module
//     "vibedb" (vibedb_simd_dot_f32, vibedb_simd_cosine_f32, vibedb_simd_l2_f32)
//     backed by Go 1.27 simd/archsimd (arm64 NEON / amd64 AVX2) with zero unsafe.
//   - Zero-Alloc Pooled Columnar Execution (pool.go, batch_abi.go):
//     Pre-warmed InstancePool with automatic trap quarantine and instant unload,
//     using fn.CallWithStack and zero-copy api.Memory.Read views so warm scalar
//     and columnar batch evaluations (i64, f64, f32, i64_binary, bytes, f32_dot,
//     f32_cosine) execute at 0 B/op, 0 allocs/op by default.
package wasmext
