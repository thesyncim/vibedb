// Package wasmext runs scalar and columnar WebAssembly extensions in Go
// using wazero. It requires neither cgo nor unsafe imports.
//
// [Compile] validates a WebAssembly 2.0 module with 128-bit SIMD support.
// Reuse the compiled [Module] across instances. Wazero uses native code
// on supported amd64 and arm64 hosts and an interpreter on targets such
// as 386. Set Config.ForceInterpreter to request the interpreter explicitly.
//
// Set Config.MaxMemoryPages to bound linear memory. Enable
// Config.EnableCancellation when a cancelled context must stop a guest
// loop. The restricted wasi_snapshot_preview1 environment gives guests no
// general host filesystem access. The vibedb module provides f32 dot
// product, cosine and L2 operations over guest memory, with NEON or AVX2
// implementations on supported builds.
//
// An [InstancePool] reuses warmed instances and quarantines trapped ones.
// Scalar and batch calls reuse the argument stack and borrow guest memory
// through api.Memory.Read. These paths can run without heap allocation for
// i64, f64, f32, i64_binary, bytes, f32_dot and f32_cosine evaluations.
package wasmext
