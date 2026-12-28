# Write a TinyGo WebAssembly function

[Documentation](../../docs/README.md) · [Embedded SQL](../../docs/api/sql.md#extending-sql) · [Host runtime](https://github.com/thesyncim/vibedb-wasm)

Start with [math_batch](examples/math_batch/). Its integer kernel turns
`[1, 2, 3]` into `[10, 13, 16]` with one call across the WebAssembly boundary.
To change the arithmetic, edit the callback. Keep the export name and
argument types so the host can find the function.

```go
//export vibedb_eval_i64_batch
func vibedbEvalI64Batch(inPtr, count, outPtr int32) int32 {
    return wasmext.RunI64Batch(inPtr, count, outPtr, func(v int64) int64 {
        return v*3 + 7
    })
}
```

## Building with TinyGo

Run from the repository root. The first command checks the SDK helpers
on the host. The second builds the example guest.

```sh
GOEXPERIMENT=simd go test -count=1 ./sdk/wasmext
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

The TinyGo release must support the Go version in the repository's
`go.mod`, which is 1.27. TinyGo 0.41.1 stops with `requires go version
1.19 through 1.26, got go1.27`, and pointing it at Go 1.26 fails with
`go.mod requires go >= 1.27`. The host tests in `internal/wasmext` do not
need TinyGo: they load the prebuilt guest
`internal/wasmext/testdata/tinygo_math_batch.wasm`.

With `-gc=leaking`, TinyGo never reclaims guest heap allocations.
The [SDK helpers](abi.go) reuse a fixed buffer. Keep callbacks free of
per-row heap allocations and test repeated batches before deploying.

## Columnar batch layout

The host asks the module where its scratch space begins and how much
space it has. It writes columns into that memory and passes byte
addresses to the kernel. Count is the number of elements. For a unary
integer batch, allow eight bytes each for input and output per element.
The default 256 KiB buffer fits at most 16,384 such pairs.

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

Numeric batch helpers return the number of rows written. The byte
helper returns the number of payload bytes. For example, the strings
`["ab", "", "c"]` use the payload `abc` and offsets `[0, 2, 2, 3]`.
The second value has length zero. The output must fit in `outCap`.

Negative batch results signal invalid arguments (`-1`), insufficient
output space (`-2`) or a guest fault (`-3`). The three vector reductions
return a scalar directly. See the [bounds and allocation tests](abi_test.go).

### Native Host SIMD Intrinsics (`vibedb` host module)

For vector reductions, pass the two input addresses and element count
to `wasmext.HostSIMDDotF32`, `wasmext.HostSIMDCosineF32` or
`wasmext.HostSIMDL2F32`. The [imports](exports_tinygo.go) let the host
read the vectors directly from linear memory. L2 returns the **squared**
distance. A guest can also implement its own kernel using WebAssembly
`v128` instructions. The host runs the module through wazero.
