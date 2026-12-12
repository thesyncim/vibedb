# VibeDB TinyGo WASM Extension SDK (`sdk/wasmext`)

`sdk/wasmext` provides a zero-allocation, zero-`unsafe` Go guest library for
writing sandboxed, batched columnar WebAssembly 2.0 + 128-bit SIMD extensions
executed by VibeDB's `internal/wasmext` runtime (powered by `wazero`'s native
`arm64` NEON / `amd64` SSE-AVX2 machine-code JIT compiler + Go 1.27
`simd/archsimd` host vector intrinsics).

## Canonical Columnar Batch ABI

VibeDB transfers contiguous columnar buffers directly into a guest-owned static
scratch window via zero-copy linear memory slices and invokes one batch kernel
per 1,024–16,384 rows at `0 B/op, 0 allocs/op`.

### Scratch Handshake Exports (provided automatically by importing `sdk/wasmext`)

| Export | Signature | Purpose |
|---|---|---|
| `vibedb_scratch_ptr` | `() -> i32` | Linear memory address of the static scratch buffer |
| `vibedb_scratch_cap` | `() -> i32` | Byte capacity of the static scratch buffer (default 256 KiB) |
| `vibedb_set_scratch_base` | `(base i32) -> ()` | Optional handshake so zero-`unsafe` TinyGo guests resolve scratch offsets |

### Batch Kernel Exports (implement any subset)

| Export | Signature | Layout |
|---|---|---|
| `vibedb_eval_i64_batch` | `(inPtr, count, outPtr i32) -> i32` | Contiguous little-endian `int64` arrays (`count * 8` bytes) |
| `vibedb_eval_f64_batch` | `(inPtr, count, outPtr i32) -> i32` | Contiguous little-endian IEEE-754 `float64` arrays (`count * 8` bytes) |
| `vibedb_eval_f32_batch` | `(inPtr, count, outPtr i32) -> i32` | Contiguous little-endian IEEE-754 `float32` arrays (`count * 4` bytes, 16-byte aligned for `f32x4` SIMD) |
| `vibedb_eval_i64_binary_batch` | `(aPtr, bPtr, count, outPtr i32) -> i32` | Two equal-length `int64` input columns + one `int64` output column |
| `vibedb_eval_bytes_batch` | `(dataPtr, offsetsPtr, count, outDataPtr, outOffsetsPtr, outCap i32) -> i32` | Arrow-style packed byte payload + `(count + 1)` monotonic `uint32` offsets |
| `vibedb_eval_f32_dot` | `(aPtr, bPtr, count i32) -> f32` | Float32 vector dot product |
| `vibedb_eval_f32_cosine` | `(aPtr, bPtr, count i32) -> f32` | Float32 cosine similarity |
| `vibedb_eval_f32_l2` | `(aPtr, bPtr, count i32) -> f32` | Float32 squared L2 distance |

### Native Host SIMD Intrinsics (`vibedb` host module)

Guests can either use standard WebAssembly 128-bit SIMD (`v128`, JIT-compiled
to native NEON/AVX2 by `wazero`) OR call VibeDB's zero-copy host vector
intrinsics directly over linear memory via `sdk/wasmext`:
- `wasmext.HostSIMDDotF32(aPtr, bPtr, count)`
- `wasmext.HostSIMDCosineF32(aPtr, bPtr, count)`
- `wasmext.HostSIMDL2F32(aPtr, bPtr, count)`

## Building with TinyGo

```sh
tinygo build \
  -target=wasip1 \
  -scheduler=none \
  -gc=leaking \
  -no-debug \
  -opt=2 \
  -buildmode=c-shared \
  -o myext.wasm \
  ./sdk/wasmext/examples/math_batch
```

Because `sdk/wasmext` keeps all batch buffers inside a fixed static byte array
with zero heap escapes, `-gc=leaking` runs indefinitely in constant RAM with
zero GC pauses and produces compact (~12–15 KiB) sandboxed `.wasm` modules.
