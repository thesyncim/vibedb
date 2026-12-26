//go:build !tinygo.wasm

package wasmext

import (
	"encoding/binary"
	"math"
)

func simdPairOffsets(aPtr, bPtr, count int32) (aOff, bOff, byteLen int, ok bool) {
	aOff, okA := Offset(aPtr)
	bOff, okB := Offset(bPtr)
	if !okA || !okB || int(count) > len(scratch)/4 {
		return 0, 0, 0, false
	}
	byteLen = int(count) * 4
	if aOff+byteLen > len(scratch) || bOff+byteLen > len(scratch) {
		return 0, 0, 0, false
	}
	return aOff, bOff, byteLen, true
}

func hostSimdDotF32(aPtr, bPtr, count int32) float32 {
	if count <= 0 {
		return 0
	}
	aOff, bOff, byteLen, ok := simdPairOffsets(aPtr, bPtr, count)
	if !ok {
		return float32(math.NaN())
	}
	var sum float32
	for i := 0; i < byteLen; i += 4 {
		af := math.Float32frombits(binary.LittleEndian.Uint32(scratch[aOff+i : aOff+i+4]))
		bf := math.Float32frombits(binary.LittleEndian.Uint32(scratch[bOff+i : bOff+i+4]))
		sum += af * bf
	}
	return sum
}

func hostSimdCosineF32(aPtr, bPtr, count int32) float32 {
	if count <= 0 {
		return 0
	}
	aOff, bOff, byteLen, ok := simdPairOffsets(aPtr, bPtr, count)
	if !ok {
		return float32(math.NaN())
	}
	var dot, na, nb float32
	for i := 0; i < byteLen; i += 4 {
		af := math.Float32frombits(binary.LittleEndian.Uint32(scratch[aOff+i : aOff+i+4]))
		bf := math.Float32frombits(binary.LittleEndian.Uint32(scratch[bOff+i : bOff+i+4]))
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

func hostSimdL2F32(aPtr, bPtr, count int32) float32 {
	if count <= 0 {
		return 0
	}
	aOff, bOff, byteLen, ok := simdPairOffsets(aPtr, bPtr, count)
	if !ok {
		return float32(math.NaN())
	}
	var sum float32
	for i := 0; i < byteLen; i += 4 {
		d := math.Float32frombits(binary.LittleEndian.Uint32(scratch[aOff+i:aOff+i+4])) -
			math.Float32frombits(binary.LittleEndian.Uint32(scratch[bOff+i:bOff+i+4]))
		sum += d * d
	}
	return sum
}
