package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
)

const (
	// vli1MinKeys skips the predictor on tiny nodes where full binary search
	// already fits in 3-4 comparisons.
	vli1MinKeys = 16

	// vli1MaxError bounds the local verification window to at most
	// 2*vli1MaxError + 2 entries around the predicted slot. Nodes whose exact
	// max error exceeds this threshold fail closed to binary search.
	vli1MaxError = 8

	// vli1MaxDecimalDigits is the longest fixed-width ASCII-decimal suffix
	// that maps bijectively into uint64 (10^19 - 1 < math.MaxUint64).
	vli1MaxDecimalDigits = 19

	vli1ModeRaw          uint8 = 0
	vli1ModeASCIIDecimal uint8 = 1
)

// vli1Model is a 24-byte pointer-free (noscan) fixed-point linear predictor
// over a sorted []uint64 key window:
//
//	pred(k) = start + floor((k - base) * slope / 2^64)
//
// using a single bits.Mul64 (UMULH on arm64, MULQ on amd64) with zero floating
// point and zero extra heap allocations. When active == 1 and maxErr == 0 and
// slope == 0, keys are strictly unit-step consecutive (keys[i] == base + i -
// start) and prediction needs only a single subtraction.
//
// In vli1ModeASCIIDecimal, searchKeys[start:] store exact parsed uint64 values
// for fixed-width ASCII-decimal suffixes of length digitLen after searchSkip.
//
// Soundness for any probe key (key, window) against the true lexical floor
// index idx in [0, count):
//   - If window < base, idx < start (typically 0 when index 0 is the empty floor
//     sentinel).
//   - Otherwise, because pred is monotone non-decreasing,
//     pred(window) - maxErr - 1 <= idx <= pred(window) + maxErr.
type vli1Model struct {
	base     uint64
	slope    uint64
	maxErr   uint8
	start    uint8
	active   uint8
	mode     uint8
	digitLen uint8
	_        [3]byte
}

// parseASCIIDecimal8SWAR parses 8 little-endian bytes iff every byte is in
// '0'..'9'. The high-nibble mask proves all bytes are in 0x30..0x3f so adding
// 0x06 to each low nibble cannot carry across byte boundaries.
func parseASCIIDecimal8SWAR(v uint64) (uint64, bool) {
	if (v&0xf0f0f0f0f0f0f0f0) != 0x3030303030303030 ||
		(((v&0x0f0f0f0f0f0f0f0f)+0x0606060606060606)&0x1010101010101010) != 0 {
		return 0, false
	}
	v &= 0x0f0f0f0f0f0f0f0f
	v = (v*10 + (v >> 8)) & 0x00ff00ff00ff00ff
	v = (v*100 + (v >> 16)) & 0x0000ffff0000ffff
	v = (v*10000 + (v >> 32)) & 0x00000000ffffffff
	return v, true
}

// parseASCIIDecimal parses 1..19 ASCII digits into uint64 with zero heap
// allocations and strict validation that every byte is in '0'..'9'.
// The 1..8-byte path stays small enough to inline into router lookups.
func parseASCIIDecimal(s []byte) (uint64, bool) {
	n := len(s)
	if n == 8 {
		return parseASCIIDecimal8SWAR(binary.LittleEndian.Uint64(s))
	}
	if n == 0 || n > 8 {
		return parseASCIIDecimalLong(s)
	}
	var acc uint64
	for _, c := range s {
		d := c - '0'
		if d > 9 {
			return 0, false
		}
		acc = acc*10 + uint64(d)
	}
	return acc, true
}

func parseASCIIDecimalLong(s []byte) (uint64, bool) {
	n := len(s)
	if n == 0 || n > vli1MaxDecimalDigits {
		return 0, false
	}
	var acc uint64
	i := 0
	for i+8 <= n {
		chunk, ok := parseASCIIDecimal8SWAR(binary.LittleEndian.Uint64(s[i : i+8]))
		if !ok {
			return 0, false
		}
		acc = acc*100_000_000 + chunk
		i += 8
	}
	for ; i < n; i++ {
		d := s[i] - '0'
		if d > 9 {
			return 0, false
		}
		acc = acc*10 + uint64(d)
	}
	return acc, true
}

func (m *vli1Model) build(keys []uint64, start int) {
	*m = vli1Model{}
	count := len(keys)
	n := count - start
	if n < vli1MinKeys || start < 0 || start > 255 || count > 256 {
		return
	}
	base := keys[start]
	top := keys[count-1]
	if top <= base {
		return
	}
	span := top - base
	if span == uint64(n-1) {
		for i := start; i < count; i++ {
			if keys[i] != base+uint64(i-start) {
				return
			}
		}
		m.base = base
		m.slope = 0
		m.maxErr = 0
		m.start = uint8(start)
		m.active = 1
		return
	}
	// Require uint64(n-1) < span so bits.Div64(uint64(n-1), 0, span) cannot
	// overflow. When span < n-1, keys contain duplicates in the window and
	// binary search handles full-fence ties directly.
	if span < uint64(n-1) {
		return
	}
	slope, rem := bits.Div64(uint64(n-1), 0, span)
	if slope == 0 {
		return
	}
	if rem != 0 && slope < math.MaxUint64 {
		slope++
	}
	maxErr := 0
	for i := start; i < count; i++ {
		k := keys[i]
		if i > start && k < keys[i-1] {
			// Unsorted guard: fail closed to binary search.
			return
		}
		p, _ := bits.Mul64(k-base, slope)
		pred := count - 1
		if p < uint64(count-start) {
			pred = start + int(p)
		}
		d := i - pred
		if d < 0 {
			d = -d
		}
		if d > vli1MaxError {
			return
		}
		if d > maxErr {
			maxErr = d
		}
	}
	m.base = base
	m.slope = slope
	m.maxErr = uint8(maxErr)
	m.start = uint8(start)
	m.active = 1
}

// buildASCIIDecimal attempts to build a vli1ModeASCIIDecimal model directly
// into searchKeys from fixed-width ASCII-decimal suffixes of length 1..19.
// When it returns false, the caller must populate searchKeys with raw lexical
// windows.
func (m *vli1Model) buildASCIIDecimal(searchKeys []uint64, count, first, skip int, prefix []byte, keyAt func(int) []byte) bool {
	*m = vli1Model{}
	if count-first < vli1MinKeys || first < 0 || first > 255 || count > 256 || len(searchKeys) < count {
		return false
	}
	firstKey := keyAt(first)
	digitLen := len(firstKey) - skip
	if digitLen < 1 || digitLen > vli1MaxDecimalDigits {
		return false
	}
	lastKey := keyAt(count - 1)
	if len(lastKey) != len(firstKey) {
		return false
	}
	if _, ok := parseASCIIDecimal(lastKey[skip:]); !ok {
		return false
	}
	midKey := keyAt((first + count) >> 1)
	if len(midKey) != len(firstKey) {
		return false
	}
	if _, ok := parseASCIIDecimal(midKey[skip:]); !ok {
		return false
	}
	for i := range first {
		searchKeys[i] = 0
	}
	fullLen := skip + digitLen
	for i := first; i < count; i++ {
		f := keyAt(i)
		if len(f) != fullLen || (skip != 0 && !bytes.Equal(f[:skip], prefix)) {
			return false
		}
		val, ok := parseASCIIDecimal(f[skip:])
		if !ok {
			return false
		}
		searchKeys[i] = val
	}
	m.build(searchKeys, first)
	if m.active == 0 {
		return false
	}
	m.mode = vli1ModeASCIIDecimal
	m.digitLen = uint8(digitLen)
	return true
}

// bounds returns an inclusive [lo, hi] range guaranteed to contain the true
// lexical floor index for window (with window >= m.base). Caller must handle
// window < m.base separately.
func (m *vli1Model) bounds(count int, window uint64) (lo, hi int) {
	start := int(m.start)
	var p uint64
	if m.slope == 0 {
		p = window - m.base
	} else {
		p, _ = bits.Mul64(window-m.base, m.slope)
	}
	pred := count - 1
	if p < uint64(count-start) {
		pred = start + int(p)
	}
	errB := int(m.maxErr)
	lo = pred - errB - 1
	if lo < 0 {
		lo = 0
	}
	hi = pred + errB
	if hi >= count {
		hi = count - 1
	}
	return lo, hi
}

// vli1UpperBoundScalar returns the first index in [lo, hi] with keys[i] > window,
// or hi+1 if all entries in [lo, hi] are <= window. Uses a branchless binary
// search (CSEL on arm64 / CMOV on amd64) to eliminate unpredictable branch
// mispredictions inside bounded VLI1 verification windows.
func vli1UpperBoundScalar(keys []uint64, lo, hi int, window uint64) int {
	if lo > hi {
		return lo
	}
	base := lo
	size := hi - lo + 1
	for size > 1 {
		half := size >> 1
		if keys[base+half] <= window {
			base += half
		}
		size -= half
	}
	if keys[base] <= window {
		return base + 1
	}
	return base
}

// vli1SearchFloor locates the largest index in [0, count) whose packed uint64
// key is < window, or == window with full fence <= key. It uses the embedded
// vli1Model when active and fails closed to a pure-uint64 binary search
// (dereferencing fence bytes only on exact 8-byte window ties).
func vli1SearchFloor(keys []uint64, m *vli1Model, window uint64) (int, bool) {
	count := len(keys)
	if count == 0 {
		return 0, false
	}
	var lo, hi int
	if m != nil && m.active != 0 {
		if window < m.base {
			if m.start == 0 {
				return 0, false
			}
			hi = int(m.start) - 1
		} else if m.maxErr == 0 {
			// Exact linear predictor fast path (sequential keys, timestamps,
			// ASCII-decimal IDs): at most 3 key checks, zero loop.
			start := int(m.start)
			if m.slope == 0 {
				d := window - m.base
				if d >= uint64(count-start) {
					return count - 1, keys[count-1] == window
				}
				idx := start + int(d)
				return idx, keys[idx] == window
			}
			p, _ := bits.Mul64(window-m.base, m.slope)
			pred := count - 1
			if p < uint64(count-start) {
				pred = start + int(p)
			}
			if keys[pred] > window {
				if pred > 0 && keys[pred-1] > window {
					// Impossible for valid monotone model; fall through to exact search.
					lo, hi = 0, count-1
				} else {
					idx := pred - 1
					if idx < 0 {
						return 0, false
					}
					return idx, keys[idx] == window
				}
			} else if pred+1 < count && keys[pred+1] <= window {
				idx := pred + 1
				if idx+1 < count && keys[idx+1] <= window {
					lo, hi = m.bounds(count, window)
				} else {
					return idx, keys[idx] == window
				}
			} else {
				return pred, keys[pred] == window
			}
		} else {
			lo, hi = m.bounds(count, window)
		}
	} else {
		lo, hi = 0, count-1
	}
	pos := vli1UpperBound(keys, lo, hi, window)
	idx := pos - 1
	if idx < 0 {
		return 0, false
	}
	return idx, keys[idx] == window
}
