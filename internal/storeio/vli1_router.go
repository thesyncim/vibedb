package storeio

import (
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
)

// vli1Model is a 24-byte pointer-free (noscan) fixed-point linear predictor
// over a sorted []uint64 key window:
//
//	pred(k) = start + floor((k - base) * slope / 2^64)
//
// using a single bits.Mul64 (UMULH on arm64, MULQ on amd64) with zero floating
// point and zero extra heap allocations. active == 1 guarantees that for every
// sorted index i in [start, count), |pred(keys[i]) - i| <= maxErr.
//
// Soundness for any probe key (key, window) against the true lexical floor
// index idx in [0, count):
//   - If window < base, idx < start (typically 0 when index 0 is the empty floor
//     sentinel).
//   - Otherwise, because pred is monotone non-decreasing,
//     pred(window) - maxErr - 1 <= idx <= pred(window) + maxErr.
type vli1Model struct {
	base   uint64
	slope  uint64
	maxErr uint8
	start  uint8
	active uint8
	_      [5]byte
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
	// Require uint64(n-1) < span so bits.Div64(uint64(n-1), 0, span) cannot
	// overflow. When span <= n-1, keys are almost all duplicates in the top
	// 8-byte window and binary search handles full-fence ties directly.
	if span <= uint64(n-1) {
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
		pred := start + int(p)
		if pred >= count {
			pred = count - 1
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

// bounds returns an inclusive [lo, hi] range guaranteed to contain the true
// lexical floor index for window (with window >= m.base). Caller must handle
// window < m.base separately.
func (m *vli1Model) bounds(count int, window uint64) (lo, hi int) {
	start := int(m.start)
	p, _ := bits.Mul64(window-m.base, m.slope)
	pred := start + int(p)
	if pred >= count {
		pred = count - 1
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
// or hi+1 if all entries in [lo, hi] are <= window.
func vli1UpperBoundScalar(keys []uint64, lo, hi int, window uint64) int {
	for lo <= hi {
		m := int(uint(lo+hi) >> 1)
		if keys[m] <= window {
			lo = m + 1
		} else {
			hi = m - 1
		}
	}
	return lo
}

// vli1FloorIndex locates the largest index in [0, count) whose packed uint64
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
			// Exact linear predictor fast path (sequential keys, timestamps):
			// at most 3 key checks, zero loop.
			start := int(m.start)
			p, _ := bits.Mul64(window-m.base, m.slope)
			pred := start + int(p)
			if pred >= count {
				pred = count - 1
			}
			if keys[pred] > window {
				if pred > 0 && keys[pred-1] > window {
					// Impossible for valid monotone model; fall through to exact search.
					lo, hi = 0, count-1
				} else {
					idx := pred - 1
					if idx < 0 {
						return 0, true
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
