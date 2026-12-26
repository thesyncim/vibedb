package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
)

const (
	// VLI2Magic identifies a serialized multi-level PGM-Index ("VLI2").
	VLI2Magic = "VLI2"

	// VLI2Version is the current binary format version.
	VLI2Version uint8 = 1

	// VLI2DefaultEpsilon is the default bounded prediction error (±ε rows).
	VLI2DefaultEpsilon uint32 = 16

	// VLI2MaxEpsilon bounds epsilon so decoded search windows stay sane.
	VLI2MaxEpsilon uint32 = 1 << 20

	vli2MaxLevels  = 64
	vli2HeaderLen  = 40
	vli2TrailerLen = 4
	vli2SegmentLen = 24

	vli2KeyKindUint64 uint8 = 0
	vli2KeyKindInt64  uint8 = 1

	vli2TopLinearThreshold = 16
)

var (
	// ErrVLI2Corrupt reports a truncated, malformed, or CRC-mismatched VLI2 buffer.
	ErrVLI2Corrupt = errors.New("storeio: corrupt VLI2 PGM index")
	// ErrVLI2Unsorted reports non-monotonic input keys passed to a VLI2 builder.
	ErrVLI2Unsorted = errors.New("storeio: VLI2 input keys must be sorted non-decreasing")
	// ErrVLI2InvalidEpsilon reports an epsilon outside [1, VLI2MaxEpsilon].
	ErrVLI2InvalidEpsilon = errors.New("storeio: VLI2 epsilon out of range")

	vli2CRCTable = crc32c.Table
)

// vli2Segment is a fixed 24-byte piecewise linear segment:
//
//	pred(k) = intercept + round(float64(k - key) * slope)
//
// encoded on disk as [key:8][slopeBits:8][intercept:8] little-endian.
type vli2Segment struct {
	key       uint64
	slope     float64
	intercept int64
}

func (s vli2Segment) predict(k uint64) int64 {
	if k <= s.key || s.slope == 0 {
		return s.intercept
	}
	dx := float64(k - s.key)
	delta := dx * s.slope
	if !(delta < float64(math.MaxInt64/2)) {
		return math.MaxInt64 / 2
	}
	d := int64(delta + 0.5)
	if s.intercept > 0 && d > math.MaxInt64-s.intercept {
		return math.MaxInt64
	}
	return s.intercept + d
}

// vli2SubClamp returns clamp(pred - delta, loLimit, hiLimit) without signed overflow.
func vli2SubClamp(pred, delta, loLimit, hiLimit int64) int64 {
	if pred <= loLimit+delta {
		return loLimit
	}
	v := pred - delta
	if v > hiLimit {
		return hiLimit
	}
	return v
}

// vli2AddClamp returns clamp(pred + delta, loLimit, hiLimit) without signed overflow.
func vli2AddClamp(pred, delta, loLimit, hiLimit int64) int64 {
	if pred >= hiLimit-delta {
		return hiLimit
	}
	v := pred + delta
	if v < loLimit {
		return loLimit
	}
	return v
}

func vli2SegKey(segBuf []byte, idx int) uint64 {
	off := idx * vli2SegmentLen
	return binary.LittleEndian.Uint64(segBuf[off : off+8])
}

func vli2SegAt(segBuf []byte, idx int) vli2Segment {
	off := idx * vli2SegmentLen
	b := segBuf[off : off+vli2SegmentLen]
	return vli2Segment{
		key:       binary.LittleEndian.Uint64(b[0:8]),
		slope:     math.Float64frombits(binary.LittleEndian.Uint64(b[8:16])),
		intercept: int64(binary.LittleEndian.Uint64(b[16:24])),
	}
}

// VLI2View is a zero-copy, mmap-friendly, 0-unsafe read view over an immutable
// VLI2 binary buffer. All reads are strictly bounds-checked.
type VLI2View struct {
	raw          []byte
	levelOffsOff int
	segOff       int
	numLevels    int
	epsilon      uint32
	totalSegs    uint32
	numKeys      uint64
	minKey       uint64
	maxKey       uint64
	keyKind      uint8
}

// Len returns the number of indexed keys.
func (v *VLI2View) Len() uint64 { return v.numKeys }

// Epsilon returns the bounded prediction error ε.
func (v *VLI2View) Epsilon() uint32 { return v.epsilon }

// Levels returns the number of PGM levels (0 when empty).
func (v *VLI2View) Levels() int { return v.numLevels }

// Segments returns the total number of linear segments across all levels.
func (v *VLI2View) Segments() uint32 { return v.totalSegs }

// ByteSize returns the exact serialized size in bytes.
func (v *VLI2View) ByteSize() int { return len(v.raw) }

// BytesPerKey returns the serialized index footprint in bytes per indexed key.
func (v *VLI2View) BytesPerKey() float64 {
	if v.numKeys == 0 {
		return 0
	}
	return float64(len(v.raw)) / float64(v.numKeys)
}

// Bytes returns the underlying read-only VLI2 binary slice.
func (v *VLI2View) Bytes() []byte { return v.raw }

func (v *VLI2View) levelBounds(level int) (start, end uint32) {
	off := v.levelOffsOff + level*4
	b := v.raw[off : off+8]
	return binary.LittleEndian.Uint32(b[0:4]), binary.LittleEndian.Uint32(b[4:8])
}

func (v *VLI2View) segAt(idx uint32) vli2Segment {
	return vli2SegAt(v.raw[v.segOff:], int(idx))
}

func (v *VLI2View) segKeyAt(idx uint32) uint64 {
	return vli2SegKey(v.raw[v.segOff:], int(idx))
}

// int64ToOrderedUint64 bijectively maps signed int64 onto uint64 preserving
// total numeric order (MinInt64 -> 0, 0 -> 1<<63, MaxInt64 -> MaxUint64).
func int64ToOrderedUint64(k int64) uint64 {
	return uint64(k) ^ (uint64(1) << 63)
}

// OpenVLI2View validates and opens a zero-copy VLI2View over raw.
func OpenVLI2View(raw []byte) (VLI2View, error) {
	var v VLI2View
	if err := OpenVLI2ViewInto(raw, &v); err != nil {
		return VLI2View{}, err
	}
	return v, nil
}

// OpenVLI2ViewInto strictly validates header, CRC32C, level offsets, and
// segment invariants into dst with zero heap allocations and zero unsafe.
func OpenVLI2ViewInto(raw []byte, dst *VLI2View) error {
	if dst == nil {
		return ErrVLI2Corrupt
	}
	if len(raw) < vli2HeaderLen+vli2TrailerLen {
		return ErrVLI2Corrupt
	}
	if string(raw[0:4]) != VLI2Magic || raw[4] != VLI2Version {
		return ErrVLI2Corrupt
	}
	keyKind := raw[5]
	if keyKind != vli2KeyKindUint64 && keyKind != vli2KeyKindInt64 {
		return ErrVLI2Corrupt
	}
	if raw[6] != 0 {
		return ErrVLI2Corrupt
	}
	numLevels := int(raw[7])
	epsilon := binary.LittleEndian.Uint32(raw[8:12])
	totalSegs := binary.LittleEndian.Uint32(raw[12:16])
	numKeys := binary.LittleEndian.Uint64(raw[16:24])
	minKey := binary.LittleEndian.Uint64(raw[24:32])
	maxKey := binary.LittleEndian.Uint64(raw[32:40])

	if epsilon == 0 || epsilon > VLI2MaxEpsilon {
		return ErrVLI2Corrupt
	}
	if numKeys == 0 {
		if numLevels != 0 || totalSegs != 0 {
			return ErrVLI2Corrupt
		}
	} else {
		if numLevels == 0 || numLevels > vli2MaxLevels || totalSegs == 0 || minKey > maxKey {
			return ErrVLI2Corrupt
		}
	}

	// Overflow-safe exact length check.
	levelOffsBytes := uint64(numLevels+1) * 4
	segBytes := uint64(totalSegs) * vli2SegmentLen
	wantLen := uint64(vli2HeaderLen) + levelOffsBytes + segBytes + uint64(vli2TrailerLen)
	if uint64(len(raw)) != wantLen {
		return ErrVLI2Corrupt
	}

	// Verify full Castagnoli CRC32C before trusting any offset or segment.
	crcAt := len(raw) - vli2TrailerLen
	wantCRC := binary.LittleEndian.Uint32(raw[crcAt:])
	if crc32.Checksum(raw[:crcAt], vli2CRCTable) != wantCRC {
		return ErrVLI2Corrupt
	}

	levelOffsOff := vli2HeaderLen
	segOff := vli2HeaderLen + int(levelOffsBytes)
	if numKeys > 0 {
		offsBuf := raw[levelOffsOff:segOff]
		// Validate strictly ascending level offset table.
		prevOff := binary.LittleEndian.Uint32(offsBuf[0:4])
		if prevOff != 0 {
			return ErrVLI2Corrupt
		}
		for lvl := 1; lvl <= numLevels; lvl++ {
			at := lvl * 4
			curOff := binary.LittleEndian.Uint32(offsBuf[at : at+4])
			if curOff <= prevOff || curOff > totalSegs {
				return ErrVLI2Corrupt
			}
			prevOff = curOff
		}
		if prevOff != totalSegs {
			return ErrVLI2Corrupt
		}

		// Validate every segment: strictly ascending keys within each level,
		// finite non-negative slope, and bounded intercept.
		minIntercept := -int64(epsilon) - 4
		maxIntercept := int64(numKeys)
		if numKeys > uint64(math.MaxInt64)-uint64(epsilon)-4 {
			maxIntercept = math.MaxInt64
		} else {
			maxIntercept += int64(epsilon) + 4
		}
		segBuf := raw[segOff:crcAt]
		for lvl := range numLevels {
			s0 := binary.LittleEndian.Uint32(offsBuf[lvl*4 : lvl*4+4])
			s1 := binary.LittleEndian.Uint32(offsBuf[(lvl+1)*4 : (lvl+1)*4+4])
			var prevKey uint64
			for si := s0; si < s1; si++ {
				off := int(si) * vli2SegmentLen
				b := segBuf[off : off+vli2SegmentLen]
				k := binary.LittleEndian.Uint64(b[0:8])
				sl := math.Float64frombits(binary.LittleEndian.Uint64(b[8:16]))
				ic := int64(binary.LittleEndian.Uint64(b[16:24]))
				if si > s0 && k <= prevKey {
					return ErrVLI2Corrupt
				}
				if math.IsNaN(sl) || math.IsInf(sl, 0) || sl < 0 {
					return ErrVLI2Corrupt
				}
				if ic < minIntercept || ic > maxIntercept {
					return ErrVLI2Corrupt
				}
				prevKey = k
			}
		}
	}

	*dst = VLI2View{
		raw:          raw,
		levelOffsOff: levelOffsOff,
		segOff:       segOff,
		numLevels:    numLevels,
		epsilon:      epsilon,
		totalSegs:    totalSegs,
		numKeys:      numKeys,
		minKey:       minKey,
		maxKey:       maxKey,
		keyKind:      keyKind,
	}
	return nil
}

// findSegInSlice returns the last segment index in [0, n) with seg.key <= key
// using a bounded branchless binary search inside [lo, hi).
func findSegInSlice(segBuf []byte, n, lo, hi int, key uint64) int {
	if n <= 1 {
		return 0
	}
	if lo >= n {
		return n - 1
	}
	if lo < 0 {
		lo = 0
	}
	if hi > n {
		hi = n
	}
	if hi <= lo {
		if lo > 0 {
			return lo - 1
		}
		return 0
	}
	base := lo
	size := hi - lo
	for size > 1 {
		half := size >> 1
		if vli2SegKey(segBuf, base+half) <= key {
			base += half
		}
		size -= half
	}
	if base > 0 && vli2SegKey(segBuf, base) > key {
		base--
	}
	return base
}

// findSegAround locates the last segment index in [0, n) with seg.key <= key
// within [lo, hi) by probing hint first and galloping outward before falling
// back to branchless binary search. Worst-case cost stays O(log(hi-lo)).
func findSegAround(segBuf []byte, n, lo, hi, hint int, key uint64) int {
	if n <= 1 {
		return 0
	}
	if lo >= n {
		return n - 1
	}
	if lo < 0 {
		lo = 0
	}
	if hi > n {
		hi = n
	}
	if hi <= lo {
		if lo > 0 {
			return lo - 1
		}
		return 0
	}
	if hint < lo {
		hint = lo
	} else if hint >= hi {
		hint = hi - 1
	}
	if vli2SegKey(segBuf, hint) <= key {
		if hint+1 >= hi || vli2SegKey(segBuf, hint+1) > key {
			return hint
		}
		lo = hint + 1
		for step := 2; ; step <<= 1 {
			next := lo + step
			if next >= hi {
				break
			}
			if vli2SegKey(segBuf, next) > key {
				hi = next
				break
			}
			lo = next
		}
	} else {
		if hint <= lo {
			if hint > 0 {
				return hint - 1
			}
			return 0
		}
		if vli2SegKey(segBuf, hint-1) <= key {
			return hint - 1
		}
		hi = hint - 1
		for step := 2; ; step <<= 1 {
			next := hi - step
			if next <= lo {
				break
			}
			if vli2SegKey(segBuf, next) <= key {
				lo = next
				break
			}
			hi = next
		}
	}
	return findSegInSlice(segBuf, n, lo, hi, key)
}

// findSegInRange returns the last segment index in [start, end) with seg.key <= key
// using a bounded binary search around [lo, hi). Always returns a valid index in
// [start, end) when end > start.
func (v *VLI2View) findSegInRange(start, end uint32, lo, hi int, key uint64) uint32 {
	if end <= start {
		return start
	}
	segStart := v.segOff + int(start)*vli2SegmentLen
	segEnd := v.segOff + int(end)*vli2SegmentLen
	return start + uint32(findSegInSlice(v.raw[segStart:segEnd], int(end-start), lo, hi, key))
}

// PredictUint64 returns guaranteed inclusive-lo, exclusive-hi bounds [lo, hi)
// within [0, numKeys] such that lower_bound(keys, key) ∈ [lo, hi].
// Executes with 0 B/op, 0 allocs/op.
func (v *VLI2View) PredictUint64(key uint64) (lo, hi int) {
	if v.numKeys == 0 {
		return 0, 0
	}
	n := int(v.numKeys)
	if uint64(n) != v.numKeys {
		n = math.MaxInt
	}
	if key <= v.minKey {
		return 0, 0
	}
	if key > v.maxKey {
		return n, n
	}
	eps := int64(v.epsilon)
	offsBuf := v.raw[v.levelOffsOff:v.segOff]
	segBase := v.raw[v.segOff : len(v.raw)-vli2TrailerLen]

	// Top level: tiny bounded binary search.
	topLvl := v.numLevels - 1
	topOff := topLvl * 4
	s0 := binary.LittleEndian.Uint32(offsBuf[topOff : topOff+4])
	s1 := binary.LittleEndian.Uint32(offsBuf[topOff+4 : topOff+8])
	topBuf := segBase[int(s0)*vli2SegmentLen : int(s1)*vli2SegmentLen]
	topLen := int(s1 - s0)
	seg := vli2SegAt(topBuf, findSegInSlice(topBuf, topLen, 0, topLen, key))

	// Descend levels top-1 .. 0 (each segment predicts the next level's segment index).
	for lvl := topLvl - 1; lvl >= 0; lvl-- {
		pred := seg.predict(key)
		off := lvl * 4
		l0 := binary.LittleEndian.Uint32(offsBuf[off : off+4])
		l1 := binary.LittleEndian.Uint32(offsBuf[off+4 : off+8])
		lvlLen := int(l1 - l0)
		lvlBuf := segBase[int(l0)*vli2SegmentLen : int(l1)*vli2SegmentLen]
		if lvlLen <= 1 {
			seg = vli2SegAt(lvlBuf, 0)
			continue
		}
		lvlLen64 := int64(lvlLen)
		searchLo := int(vli2SubClamp(pred, eps+2, 0, lvlLen64))
		searchHi := int(vli2AddClamp(pred, eps+2, 0, lvlLen64))
		hint := pred
		if hint < 0 {
			hint = 0
		} else if hint >= lvlLen64 {
			hint = lvlLen64 - 1
		}
		idx := findSegAround(lvlBuf, lvlLen, searchLo, searchHi, int(hint), key)
		seg = vli2SegAt(lvlBuf, idx)
	}

	// If numLevels == 1, seg is already from level 0.
	// Level 0 segment predicts the data row rank within ±(ε + 1).
	pred := seg.predict(key)
	n64 := int64(n)
	lo64 := vli2SubClamp(pred, eps+1, 0, n64)
	hi64 := vli2AddClamp(pred, eps+2, lo64, n64)
	return int(lo64), int(hi64)
}

// PredictInt64 returns guaranteed bounds [lo, hi) for a signed int64 key.
func (v *VLI2View) PredictInt64(key int64) (lo, hi int) {
	return v.PredictUint64(int64ToOrderedUint64(key))
}

// LowerBoundUint64 returns the exact first index i in [0, len(keys)] with
// keys[i] >= key by binary-searching inside PredictUint64's bounded window.
// Executes with 0 B/op, 0 allocs/op.
func (v *VLI2View) LowerBoundUint64(keys []uint64, key uint64) int {
	lo, hi := v.PredictUint64(key)
	if hi > len(keys) {
		hi = len(keys)
	}
	if lo >= hi {
		return hi
	}
	sub := keys[lo:hi]
	base := 0
	for size := len(sub); size > 1; {
		half := size >> 1
		if sub[base+half] < key {
			base += half
		}
		size -= half
	}
	if sub[base] < key {
		base++
	}
	return lo + base
}

// SearchUint64 searches for key in keys using the VLI2 index, returning the
// first matching index and true, or (lowerBound, false) if absent.
func (v *VLI2View) SearchUint64(keys []uint64, key uint64) (int, bool) {
	idx := v.LowerBoundUint64(keys, key)
	if idx < len(keys) && keys[idx] == key {
		return idx, true
	}
	return idx, false
}

// LowerBoundInt64 returns the exact first index i in [0, len(keys)] with
// keys[i] >= key. Executes with 0 B/op, 0 allocs/op.
func (v *VLI2View) LowerBoundInt64(keys []int64, key int64) int {
	lo, hi := v.PredictInt64(key)
	if hi > len(keys) {
		hi = len(keys)
	}
	if lo >= hi {
		return hi
	}
	sub := keys[lo:hi]
	base := 0
	for size := len(sub); size > 1; {
		half := size >> 1
		if sub[base+half] < key {
			base += half
		}
		size -= half
	}
	if sub[base] < key {
		base++
	}
	return lo + base
}

// SearchInt64 searches for key in keys using the VLI2 index, returning the
// first matching index and true, or (lowerBound, false) if absent.
func (v *VLI2View) SearchInt64(keys []int64, key int64) (int, bool) {
	idx := v.LowerBoundInt64(keys, key)
	if idx < len(keys) && keys[idx] == key {
		return idx, true
	}
	return idx, false
}
