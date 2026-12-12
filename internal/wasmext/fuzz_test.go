package wasmext

import (
	"os"
	"path/filepath"
	"testing"
)

// FuzzDecodeAndValidate verifies that arbitrary/corrupt WebAssembly binaries
// never panic or OOM the host during decoding, validation, compilation, or
// bounded fuel-metered instantiation.
func FuzzDecodeAndValidate(f *testing.F) {
	// Seed with valid programmatic and real TinyGo WASM modules plus edge cases.
	f.Add([]byte{})
	f.Add([]byte{0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00})
	f.Add([]byte{0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F})
	f.Add(buildBatchKernelModule())
	if raw, err := os.ReadFile(filepath.Join("testdata", "tinygo_math_batch.wasm")); err == nil {
		f.Add(raw)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		mod, err := Compile(data, Config{
			MaxMemoryPages: 4,
			FuelLimit:      5_000,
			MaxCallDepth:   32,
			StackSlots:     512,
		})
		if err != nil {
			return
		}
		defer mod.Close()

		inst, err := mod.NewInstance()
		if err != nil {
			return
		}
		defer inst.Close()

		// Invoke any zero-arg exported functions under tight fuel cap to verify
		// validated bytecode never panics the VM.
		var res [16]uint64
		for _, exp := range mod.Exports() {
			if exp.Kind != ExternFunc {
				continue
			}
			h, err := mod.ResolveFunc(exp.Name)
			if err != nil || h.NumParams() != 0 || h.NumResults() > len(res) {
				continue
			}
			_ = inst.Call(h, nil, res[:h.NumResults()])
			if inst.Poisoned() {
				_ = inst.Reset()
			}
		}
	})
}
