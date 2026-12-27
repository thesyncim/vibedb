package store

import (
	"math/bits"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

type inMemIntStripe struct {
	base         int64 // minimum non-null value
	maxVal       int64
	sumVal       int64
	nonNullCount uint16
	bitWidth     uint8 // 0..64
	allValid     bool
	// Bit-packed FOR-delta words (empty when bitWidth == 0).
	// For fast branchless unpack, bitWidth == 8/16/32/64 use aligned word reads.
	packed   []uint64
	vals8    []uint8
	vals16   []uint16
	vals32   []uint32
	vals64   []uint64
	validity [inMemBitWords]uint64
}

func inMemValid(all bool, words *[inMemBitWords]uint64, row int) bool {
	return all || words[row>>6]&(uint64(1)<<uint(row&63)) != 0
}

func (st *inMemIntStripe) get(row int) (int64, bool) {
	if !inMemValid(st.allValid, &st.validity, row) {
		return 0, false
	}
	switch st.bitWidth {
	case 0:
		return st.base, true
	case 8:
		return st.base + int64(st.vals8[row]), true
	case 16:
		return st.base + int64(st.vals16[row]), true
	case 32:
		return st.base + int64(st.vals32[row]), true
	case 64:
		return st.base + int64(st.vals64[row]), true
	default:
		w := uint64(st.bitWidth)
		bitPos := uint64(row) * w
		wordIdx := bitPos >> 6
		bitOff := bitPos & 63
		mask := (uint64(1) << w) - 1
		v := st.packed[wordIdx] >> bitOff
		if bitOff+w > 64 {
			v |= st.packed[wordIdx+1] << (64 - bitOff)
		}
		return st.base + int64(v&mask), true
	}
}

func (st *inMemIntStripe) byteSize() int {
	n := len(st.packed)*8 + len(st.vals8) + len(st.vals16)*2 + len(st.vals32)*4 + len(st.vals64)*8
	if !st.allValid {
		n += inMemBitWords * 8
	}
	return n
}

type inMemFloatStripe struct {
	vals     []float64
	allValid bool
	validity [inMemBitWords]uint64
}

type inMemBoolStripe struct {
	bits     [inMemBitWords]uint64
	validity [inMemBitWords]uint64
	allValid bool
}

type inMemDictStripe struct {
	codes8    []uint8  // used when dictCount <= 256 (1 B/row!)
	codes     []uint16 // used when dictCount > 256
	dictOff   []uint32 // len == dictCount+1
	dictBytes []byte   // contiguous pointer-free UTF-8 dictionary arena
	allValid  bool
	validity  [inMemBitWords]uint64
}

func (st *inMemDictStripe) getBytes(row int) ([]byte, bool) {
	if !inMemValid(st.allValid, &st.validity, row) {
		return nil, false
	}
	var code uint16
	if st.codes8 != nil {
		code = uint16(st.codes8[row])
	} else {
		code = st.codes[row]
	}
	return st.dictBytes[st.dictOff[code]:st.dictOff[code+1]], true
}

func (st *inMemDictStripe) byteSize() int {
	n := len(st.codes8) + len(st.codes)*2 + len(st.dictOff)*4 + len(st.dictBytes)
	if !st.allValid {
		n += inMemBitWords * 8
	}
	return n
}

type inMemStripe struct {
	rows   uint16
	allLiv bool
	live   [inMemBitWords]uint64
	ints   []inMemIntStripe
	floats []inMemFloatStripe
	bools  []inMemBoolStripe
	dicts  []inMemDictStripe
}

func (s *inMemStripe) isLive(row int) bool {
	return inMemValid(s.allLiv, &s.live, row)
}

func encodeInMemIntStripe(vals []int64, valid [inMemBitWords]uint64, n int) inMemIntStripe {
	var (
		minV, maxV int64
		sumV       int64
		nonNull    int
	)
	for r := range n {
		if valid[r>>6]&(uint64(1)<<uint(r&63)) == 0 {
			continue
		}
		v := vals[r]
		if nonNull == 0 {
			minV, maxV = v, v
		} else {
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
		sumV += v
		nonNull++
	}
	st := inMemIntStripe{
		base:         minV,
		maxVal:       maxV,
		sumVal:       sumV,
		nonNullCount: uint16(nonNull),
		allValid:     nonNull == n,
		validity:     valid,
	}
	if nonNull == 0 {
		return st
	}
	span := uint64(maxV) - uint64(minV)
	bw := bits.Len64(span)
	// Promote irregular widths slightly to aligned 8/16/32/64-bit lanes for
	// branchless >1B rows/s/core vectorized scan throughput when delta is tiny.
	switch {
	case bw == 0:
		st.bitWidth = 0
	case bw <= 8:
		st.bitWidth = 8
		out := make([]uint8, n)
		for r := range n {
			out[r] = uint8(uint64(vals[r]) - uint64(minV))
		}
		st.vals8 = out
	case bw <= 16:
		st.bitWidth = 16
		out := make([]uint16, n)
		for r := range n {
			out[r] = uint16(uint64(vals[r]) - uint64(minV))
		}
		st.vals16 = out
	case bw <= 32:
		st.bitWidth = 32
		out := make([]uint32, n)
		for r := range n {
			out[r] = uint32(uint64(vals[r]) - uint64(minV))
		}
		st.vals32 = out
	default:
		st.bitWidth = 64
		out := make([]uint64, n)
		for r := range n {
			out[r] = uint64(vals[r]) - uint64(minV)
		}
		st.vals64 = out
	}
	return st
}

// Only integer scans need zone maps and sums. For other types the fast
// path just needs to know whether any row in the stripe is null.
func inMemAllValid(words *[inMemBitWords]uint64, n int) bool {
	for i := 0; i < n/64; i++ {
		if words[i] != ^uint64(0) {
			return false
		}
	}
	tail := uint(n & 63)
	return tail == 0 || words[n/64]&((1<<tail)-1) == (1<<tail)-1
}

func encodeInMemFloatStripe(vals []float64, valid [inMemBitWords]uint64) inMemFloatStripe {
	out := make([]float64, len(vals))
	copy(out, vals)
	return inMemFloatStripe{vals: out, validity: valid, allValid: inMemAllValid(&valid, len(vals))}
}

func encodeInMemBoolStripe(bitsArr, valid [inMemBitWords]uint64, n int) inMemBoolStripe {
	return inMemBoolStripe{bits: bitsArr, validity: valid, allValid: inMemAllValid(&valid, n)}
}

func encodeInMemDictStripe(arena []byte, offs, lens *[InMemStripeSize]uint32, valid [inMemBitWords]uint64, n int, dictMap *bytemap.Table[uint16]) inMemDictStripe {
	dictMap.Reset()
	dictOff := make([]uint32, 1, 33)
	var dictBytes []byte
	codes := make([]uint16, n)
	nonNull := 0
	for r := range n {
		if valid[r>>6]&(uint64(1)<<uint(r&63)) == 0 {
			continue
		}
		nonNull++
		off := offs[r]
		v := arena[off : off+lens[r]]
		code, ok := dictMap.Get(v)
		if !ok {
			code = uint16(len(dictOff) - 1)
			dictMap.Put(v, code)
			dictBytes = append(dictBytes, v...)
			dictOff = append(dictOff, uint32(len(dictBytes)))
		}
		codes[r] = code
	}
	st := inMemDictStripe{
		dictOff:   dictOff,
		dictBytes: dictBytes,
		allValid:  nonNull == n,
		validity:  valid,
	}
	if len(dictOff)-1 <= 256 {
		st.codes8 = make([]uint8, n)
		for i, c := range codes {
			st.codes8[i] = uint8(c)
		}
	} else {
		st.codes = codes
	}
	return st
}
