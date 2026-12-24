//go:build !nowasm

package wasmext

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// FuzzCompileAndValidate verifies that arbitrary/corrupt WebAssembly binaries
// never panic or OOM the host during validation, JIT compilation, or bounded
// instantiation.
func FuzzCompileAndValidate(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00})
	f.Add([]byte{0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F})
	f.Add(buildSIMDBatchKernelModule())
	if raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm")); err == nil {
		f.Add(raw)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		mod, err := Compile(ctx, data, Config{
			MaxMemoryPages:     4,
			EnableCancellation: true,
		})
		if err != nil {
			return
		}
		defer func() { _ = mod.Close(context.Background()) }()

		inst, err := mod.NewInstance(ctx)
		if err != nil {
			return
		}
		defer inst.Close(context.Background())
	})
}
