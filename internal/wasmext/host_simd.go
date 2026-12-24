//go:build !nowasm

package wasmext

import (
	"context"
	"encoding/binary"
	"math"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// VibeDBHostModuleName is the module name providing native hardware SIMD vector
// intrinsics directly over WASM linear memory with zero copies and zero allocs.
const VibeDBHostModuleName = "vibedb"

func registerHostSIMDModule(ctx context.Context, rt wazero.Runtime) error {
	i32 := api.ValueTypeI32
	f32 := api.ValueTypeF32

	b := rt.NewHostModuleBuilder(VibeDBHostModuleName)

	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(hostSimdDotF32), []api.ValueType{i32, i32, i32}, []api.ValueType{f32}).
		Export("vibedb_simd_dot_f32")

	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(hostSimdCosineF32), []api.ValueType{i32, i32, i32}, []api.ValueType{f32}).
		Export("vibedb_simd_cosine_f32")

	b.NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(hostSimdL2F32), []api.ValueType{i32, i32, i32}, []api.ValueType{f32}).
		Export("vibedb_simd_l2_f32")

	_, err := b.Instantiate(ctx)
	return err
}

func hostReadPairF32Bytes(mod api.Module, aPtr, bPtr, count uint32) ([]byte, []byte, bool) {
	if count == 0 {
		return nil, nil, true
	}
	byteLen := uint64(count) * 4
	if byteLen > math.MaxUint32 {
		return nil, nil, false
	}
	mem := mod.Memory()
	if mem == nil {
		return nil, nil, false
	}
	aBuf, ok := mem.Read(aPtr, uint32(byteLen))
	if !ok {
		return nil, nil, false
	}
	bBuf, ok := mem.Read(bPtr, uint32(byteLen))
	if !ok {
		return nil, nil, false
	}
	return aBuf, bBuf, true
}

func hostSimdDotF32(_ context.Context, mod api.Module, stack []uint64) {
	aBuf, bBuf, ok := hostReadPairF32Bytes(mod, uint32(stack[0]), uint32(stack[1]), uint32(stack[2]))
	if !ok {
		stack[0] = uint64(math.Float32bits(float32(math.NaN())))
		return
	}
	stack[0] = uint64(math.Float32bits(dotF32Bytes(aBuf, bBuf)))
}

func hostSimdCosineF32(_ context.Context, mod api.Module, stack []uint64) {
	aBuf, bBuf, ok := hostReadPairF32Bytes(mod, uint32(stack[0]), uint32(stack[1]), uint32(stack[2]))
	if !ok {
		stack[0] = uint64(math.Float32bits(float32(math.NaN())))
		return
	}
	stack[0] = uint64(math.Float32bits(cosineF32Bytes(aBuf, bBuf)))
}

func hostSimdL2F32(_ context.Context, mod api.Module, stack []uint64) {
	aBuf, bBuf, ok := hostReadPairF32Bytes(mod, uint32(stack[0]), uint32(stack[1]), uint32(stack[2]))
	if !ok {
		stack[0] = uint64(math.Float32bits(float32(math.NaN())))
		return
	}
	stack[0] = uint64(math.Float32bits(l2F32Bytes(aBuf, bBuf)))
}

func dotF32BytesScalar(a, b []byte) float32 {
	var sum float32
	for i := 0; i+4 <= len(a); i += 4 {
		af := math.Float32frombits(binary.LittleEndian.Uint32(a[i : i+4]))
		bf := math.Float32frombits(binary.LittleEndian.Uint32(b[i : i+4]))
		sum += af * bf
	}
	return sum
}

func cosineF32BytesScalar(a, b []byte) float32 {
	var dot, na, nb float32
	for i := 0; i+4 <= len(a); i += 4 {
		af := math.Float32frombits(binary.LittleEndian.Uint32(a[i : i+4]))
		bf := math.Float32frombits(binary.LittleEndian.Uint32(b[i : i+4]))
		dot += af * bf
		na += af * af
		nb += bf * bf
	}
	denom := float32(math.Sqrt(float64(na) * float64(nb)))
	if denom == 0 {
		return 0
	}
	return dot / denom
}

func l2F32BytesScalar(a, b []byte) float32 {
	var sum float32
	for i := 0; i+4 <= len(a); i += 4 {
		d := math.Float32frombits(binary.LittleEndian.Uint32(a[i:i+4])) -
			math.Float32frombits(binary.LittleEndian.Uint32(b[i:i+4]))
		sum += d * d
	}
	return sum
}

func packI64ToLEScalar(dst []byte, src []int64) {
	for i, v := range src {
		binary.LittleEndian.PutUint64(dst[i*8:i*8+8], uint64(v))
	}
}

func unpackLEToI64Scalar(dst []int64, src []byte) {
	for i := range dst {
		dst[i] = int64(binary.LittleEndian.Uint64(src[i*8 : i*8+8]))
	}
}

func packF64ToLEScalar(dst []byte, src []float64) {
	for i, v := range src {
		binary.LittleEndian.PutUint64(dst[i*8:i*8+8], math.Float64bits(v))
	}
}

func unpackLEToF64Scalar(dst []float64, src []byte) {
	for i := range dst {
		dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(src[i*8 : i*8+8]))
	}
}

func packF32ToLEScalar(dst []byte, src []float32) {
	for i, v := range src {
		binary.LittleEndian.PutUint32(dst[i*4:i*4+4], math.Float32bits(v))
	}
}

func unpackLEToF32Scalar(dst []float32, src []byte) {
	for i := range dst {
		dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[i*4 : i*4+4]))
	}
}
