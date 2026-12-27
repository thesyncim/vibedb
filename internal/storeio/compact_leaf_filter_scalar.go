package storeio

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// sumMinMaxPacked8Scalar computes exact unsigned sum, min, max over count 8-bit values.
func sumMinMaxPacked8Scalar(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count <= 0 || len(data) < count {
		return 0, 0, 0
	}
	mn = uint64(data[0])
	mx = mn
	for i := range count {
		v := uint64(data[i])
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

// sumMinMaxPacked16Scalar computes exact unsigned sum, min, max over count LE uint16 values.
func sumMinMaxPacked16Scalar(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count <= 0 || count > math.MaxInt/2 || len(data) < count*2 {
		return 0, 0, 0
	}
	mn = uint64(binary.LittleEndian.Uint16(data[0:2]))
	mx = mn
	for i := range count {
		v := uint64(binary.LittleEndian.Uint16(data[i*2 : i*2+2]))
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

func popcountBytesScalar(data []byte) uint64 {
	var total uint64
	i := 0
	for ; i+8 <= len(data); i += 8 {
		total += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i : i+8])))
	}
	for ; i < len(data); i++ {
		total += uint64(bits.OnesCount8(data[i]))
	}
	return total
}
