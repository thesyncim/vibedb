# Write a TinyGo WebAssembly function

[Embedded SQL](../../docs/api/sql.md#extending-sql) · [Host runtime](../../internal/wasmext/)

Import `sdk/wasmext` in the guest and export a batch kernel. The host
passes columns through a scratch area in the guest’s linear memory.
The kernel processes a batch in one call. Use the offsets and lengths
below to locate the input values and write the output.

## Columnar batch layout

The SDK supplies the scratch exports. Your module supplies the kernel
for the input and result types it accepts.

### Scratch space

| Export | Signature | Purpose |
|---|---|---|
| `vibedb_scratch_ptr` | `() -> i32` | Linear memory address of the static scratch buffer |
| `vibedb_scratch_cap` | `() -> i32` | Byte capacity of the static scratch buffer (default 256 KiB) |
| `vibedb_set_scratch_base` | `(base i32) -> ()` | Optional handshake so zero-`unsafe` TinyGo guests resolve scratch offsets |

### Kernel exports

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
