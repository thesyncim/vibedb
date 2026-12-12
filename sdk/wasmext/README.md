# VibeDB TinyGo WASM Extension SDK (`sdk/wasmext`)

`sdk/wasmext` provides a zero-allocation, zero-`unsafe` Go guest library for
writing sandboxed, batched columnar WebAssembly extensions executed by VibeDB's
pure-Go `internal/wasmext` runtime.

## Canonical Columnar Batch ABI

Instead of crossing the host/WASM boundary once per row, VibeDB transfers
contiguous columnar buffers into a guest-owned static scratch region and invokes
one batch kernel per 1,024–16,384 rows at `0 B/op, 0 allocs/op`.

### Required Exports (provided automatically by importing `sdk/wasmext`)

| Export | Signature | Purpose |
|---|---|---|
| `vibedb_scratch_ptr` | `() -> i32` | Linear memory address of the static scratch buffer |
| `vibedb_scratch_cap` | `() -> i32` | Byte capacity of the static scratch buffer (default 256 KiB) |
| `vibedb_set_scratch_base` | `(base i32) -> ()` | Optional handshake so zero-`unsafe` TinyGo guests resolve scratch offsets |

### Batch Kernel Exports (implement any subset)

| Export | Signature | Layout |
|---|---|---|
| `vibedb_eval_i64_batch` | `(inPtr, count, outPtr i32) -> i32` | Contiguous little-endian `int64` arrays (`count * 8` bytes); returns rows written or negative error |
| `vibedb_eval_f64_batch` | `(inPtr, count, outPtr i32) -> i32` | Contiguous little-endian IEEE-754 `float64` arrays (`count * 8` bytes) |
| `vibedb_eval_i64_binary_batch` | `(aPtr, bPtr, count, outPtr i32) -> i32` | Two equal-length `int64` input columns + one `int64` output column |
| `vibedb_eval_bytes_batch` | `(dataPtr, offsetsPtr, count, outDataPtr, outOffsetsPtr, outCap i32) -> i32` | Arrow-style packed byte payload + `(count + 1)` monotonic `uint32` offsets; returns total output bytes written or `-2` (`ErrOutputTooSmall`) |

## Minimal Example

```go
package main

import "github.com/thesyncim/vibedb/sdk/wasmext"

//export vibedb_eval_i64_batch
func evalI64(inPtr, count, outPtr int32) int32 {
	return wasmext.RunI64Batch(inPtr, count, outPtr, func(v int64) int64 {
		return v*3 + 7
	})
}

func main() {}
```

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
zero GC pauses and produces compact (~10–15 KiB) sandboxed `.wasm` modules.
