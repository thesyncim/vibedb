package storeio

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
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
	off := v.segOff + int(idx)*vli2SegmentLen
	b := v.raw[off : off+24]
	return vli2Segment{
		key:       binary.LittleEndian.Uint64(b[0:8]),
		slope:     math.Float64frombits(binary.LittleEndian.Uint64(b[8:16])),
		intercept: int64(binary.LittleEndian.Uint64(b[16:24])),
	}
}

func (v *VLI2View) segKeyAt(idx uint32) uint64 {
	off := v.segOff + int(idx)*vli2SegmentLen
	return binary.LittleEndian.Uint64(v.raw[off : off+8])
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
		// Validate strictly ascending level offset table.
		prevOff := binary.LittleEndian.Uint32(raw[levelOffsOff : levelOffsOff+4])
		if prevOff != 0 {
			return ErrVLI2Corrupt
		}
		for lvl := 1; lvl <= numLevels; lvl++ {
			at := levelOffsOff + lvl*4
			curOff := binary.LittleEndian.Uint32(raw[at : at+4])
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
		for lvl := range numLevels {
			s0 := binary.LittleEndian.Uint32(raw[levelOffsOff+lvl*4 : levelOffsOff+lvl*4+4])
			s1 := binary.LittleEndian.Uint32(raw[levelOffsOff+(lvl+1)*4 : levelOffsOff+(lvl+1)*4+4])
			var prevKey uint64
			for si := s0; si < s1; si++ {
				off := segOff + int(si)*vli2SegmentLen
				k := binary.LittleEndian.Uint64(raw[off : off+8])
				sl := math.Float64frombits(binary.LittleEndian.Uint64(raw[off+8 : off+16]))
				ic := int64(binary.LittleEndian.Uint64(raw[off+16 : off+24]))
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

// findSegInRange returns the last segment index in [start, end) with seg.key <= key
// using a bounded binary search around [lo, hi). Always returns a valid index in
// [start, end) when end > start.
func (v *VLI2View) findSegInRange(start, end uint32, lo, hi int, key uint64) uint32 {
	n := int(end - start)
	if n <= 0 {
		return start
	}
	if lo < 0 {
		lo = 0
	}
	if lo >= n {
		lo = n - 1
	}
	if hi > n {
		hi = n
	}
	if hi < lo {
		hi = lo
	}
	// Branchless binary search (compiles to CSEL on arm64 / CMOV on amd64):
	// finds the largest index i in [lo, hi) with segKeyAt(start+i) <= key.
	base := lo
	size := hi - lo
	if size <= 0 {
		idx := lo - 1
		if idx < 0 {
			idx = 0
		}
		return start + uint32(idx)
	}
	for size > 1 {
		half := size >> 1
		if v.segKeyAt(start+uint32(base+half)) <= key {
			base += half
		}
		size -= half
	}
	if base > 0 && v.segKeyAt(start+uint32(base)) > key {
		base--
	}
	return start + uint32(base)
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

	// Top level: tiny bounded binary search.
	topLvl := v.numLevels - 1
	s0, s1 := v.levelBounds(topLvl)
	segIdx := v.findSegInRange(s0, s1, 0, int(s1-s0), key)
	seg := v.segAt(segIdx)

	// Descend levels top-1 .. 0 (each segment predicts the next level's segment index).
	for lvl := topLvl - 1; lvl >= 0; lvl-- {
		pred := seg.predict(key)
		l0, l1 := v.levelBounds(lvl)
		lvlLen := int(l1 - l0)
		searchLo := 0
		if pred-eps-2 > 0 {
			searchLo = int(pred - eps - 2)
		}
		searchHi := lvlLen
		if pred+eps+2 < int64(lvlLen) {
			searchHi = int(pred + eps + 2)
		}
		segIdx = v.findSegInRange(l0, l1, searchLo, searchHi, key)
		seg = v.segAt(segIdx)
	}

	// If numLevels == 1, seg is already from level 0.
	// Level 0 segment predicts the data row rank within ±(ε + 1).
	pred := seg.predict(key)
	lo64 := max(0, pred-eps-1)
	hi64 := min(int64(n), pred+eps+2)
	if hi64 < lo64 {
		hi64 = lo64
	}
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

// --- Optimal O(N) Streaming Convex-Hull PLA Builder (128-bit exact math) -----

// vli2Point is one integer coordinate in the optimal PLA builder.
type vli2Point struct {
	x uint64
	y int64
}

// vli2Slope is an exact rational dy/dx with dx > 0.
type vli2Slope struct {
	dx uint64
	dy int64
}

// compareVLI2Slope returns -1, 0, or +1 comparing a and b using exact 128-bit
// signed multiplication (zero float error, zero overflow across uint64/int64).
func compareVLI2Slope(a, b vli2Slope) int {
	aNeg := a.dy < 0
	bNeg := b.dy < 0
	if aNeg != bNeg {
		if aNeg {
			return -1
		}
		return 1
	}
	var aAbs, bAbs uint64
	if aNeg {
		aAbs = uint64(-a.dy)
	} else {
		aAbs = uint64(a.dy)
	}
	if bNeg {
		bAbs = uint64(-b.dy)
	} else {
		bAbs = uint64(b.dy)
	}
	lHi, lLo := bits.Mul64(aAbs, b.dx)
	rHi, rLo := bits.Mul64(bAbs, a.dx)
	var cmp int
	if lHi < rHi {
		cmp = -1
	} else if lHi > rHi {
		cmp = 1
	} else if lLo < rLo {
		cmp = -1
	} else if lLo > rLo {
		cmp = 1
	}
	if aNeg {
		return -cmp
	}
	return cmp
}

func vli2SubPoint(a, b vli2Point) vli2Slope {
	// Callers always guarantee a.x >= b.x.
	return vli2Slope{dx: a.x - b.x, dy: a.y - b.y}
}

func vli2CrossPositiveOrZero(o, a, b vli2Point) bool {
	return compareVLI2Slope(vli2SubPoint(a, o), vli2SubPoint(b, o)) <= 0
}

func vli2CrossNegativeOrZero(o, a, b vli2Point) bool {
	return compareVLI2Slope(vli2SubPoint(a, o), vli2SubPoint(b, o)) >= 0
}

func vli2SlopeFloat(s vli2Slope) float64 {
	if s.dx == 0 {
		return 0
	}
	return float64(s.dy) / float64(s.dx)
}

// vli2PLABuilder implements Ferragina & Vinciguerra's O(N) streaming optimal
// piecewise linear approximation using exact 128-bit integer cross products.
type vli2PLABuilder struct {
	eps         int64
	rect        [4]vli2Point
	upper       []vli2Point
	lower       []vli2Point
	upperStart  int
	lowerStart  int
	firstX      uint64
	firstY      int64
	lastX       uint64
	pointsAdded int
}

func (b *vli2PLABuilder) reset(eps int64) {
	b.eps = eps
	b.upper = b.upper[:0]
	b.lower = b.lower[:0]
	b.upperStart = 0
	b.lowerStart = 0
	b.pointsAdded = 0
}

// addPoint feeds strictly increasing (x, y) with non-decreasing y.
// Returns true if the point fits in the current segment, or false when the
// caller must emit the current segment and retry addPoint on a fresh segment.
func (b *vli2PLABuilder) addPoint(x uint64, y int64) bool {
	p1 := vli2Point{x: x, y: y + b.eps}
	p2 := vli2Point{x: x, y: y - b.eps}
	if b.pointsAdded == 0 {
		b.firstX = x
		b.firstY = y
		b.lastX = x
		b.rect[0] = p1
		b.rect[1] = p2
		b.upper = append(b.upper[:0], p1)
		b.lower = append(b.lower[:0], p2)
		b.upperStart = 0
		b.lowerStart = 0
		b.pointsAdded = 1
		return true
	}
	if x == b.lastX {
		// Same x: already covered if y fits inside current [y-eps, y+eps].
		return true
	}
	if b.pointsAdded == 1 {
		b.lastX = x
		b.rect[2] = p2
		b.rect[3] = p1
		b.upper = append(b.upper, p1)
		b.lower = append(b.lower, p2)
		b.pointsAdded = 2
		return true
	}

	// Outside lower envelope: p1 falls strictly below current minimum slope line.
	minSlope := vli2SubPoint(b.rect[2], b.rect[0])
	maxSlope := vli2SubPoint(b.rect[3], b.rect[1])
	outsideLower := compareVLI2Slope(vli2SubPoint(p1, b.rect[0]), minSlope) < 0
	outsideUpper := compareVLI2Slope(vli2SubPoint(p2, b.rect[1]), maxSlope) > 0
	if outsideLower || outsideUpper {
		return false
	}

	// Update upper convex hull & minSlope.
	if compareVLI2Slope(vli2SubPoint(p2, b.rect[0]), minSlope) > 0 {
		// Update min slope using lower points in upper hull.
		idx := b.upperStart
		for idx+1 < len(b.upper) && compareVLI2Slope(vli2SubPoint(p2, b.upper[idx+1]), vli2SubPoint(p2, b.upper[idx])) >= 0 {
			idx++
		}
		b.upperStart = idx
		b.rect[0] = b.upper[idx]
		b.rect[2] = p2
		for len(b.lower)-b.lowerStart >= 2 && vli2CrossPositiveOrZero(b.lower[len(b.lower)-2], b.lower[len(b.lower)-1], p2) {
			b.lower = b.lower[:len(b.lower)-1]
		}
		b.lower = append(b.lower, p2)
	}
	// Update upper-bound (ceiling) lower convex hull & maxSlope.
	if compareVLI2Slope(vli2SubPoint(p1, b.rect[1]), maxSlope) < 0 {
		idx := b.lowerStart
		for idx+1 < len(b.lower) && compareVLI2Slope(vli2SubPoint(p1, b.lower[idx+1]), vli2SubPoint(p1, b.lower[idx])) <= 0 {
			idx++
		}
		b.lowerStart = idx
		b.rect[1] = b.lower[idx]
		b.rect[3] = p1
		for len(b.upper)-b.upperStart >= 2 && vli2CrossNegativeOrZero(b.upper[len(b.upper)-2], b.upper[len(b.upper)-1], p1) {
			b.upper = b.upper[:len(b.upper)-1]
		}
		b.upper = append(b.upper, p1)
	}
	b.lastX = x
	b.pointsAdded++
	return true
}

func (b *vli2PLABuilder) seal() vli2Segment {
	if b.pointsAdded <= 1 {
		return vli2Segment{key: b.firstX, slope: 0, intercept: b.firstY}
	}
	minS := vli2SubPoint(b.rect[2], b.rect[0])
	maxS := vli2SubPoint(b.rect[3], b.rect[1])
	lo := vli2SlopeFloat(minS)
	hi := vli2SlopeFloat(maxS)
	slope := 0.5 * (lo + hi)
	if math.IsNaN(slope) || math.IsInf(slope, 0) || slope < 0 {
		slope = 0
	}
	// Compute exact anchor intercept at b.firstX by averaging the feasible
	// lower/upper envelope bounds at b.firstX.
	yLo := float64(b.rect[0].y) + lo*float64(b.firstX-b.rect[0].x)
	yHi := float64(b.rect[1].y) + hi*float64(b.firstX-b.rect[1].x)
	if b.firstX < b.rect[0].x {
		yLo = float64(b.rect[0].y) - lo*float64(b.rect[0].x-b.firstX)
	}
	if b.firstX < b.rect[1].x {
		yHi = float64(b.rect[1].y) - hi*float64(b.rect[1].x-b.firstX)
	}
	// Use intersection-projected midpoint so both endpoints stay centered inside ±ε.
	var intercept float64
	if b.rect[2].x > b.rect[0].x && b.rect[3].x > b.rect[1].x {
		// Find the two-line intersection in shifted coordinates relative to b.firstX.
		x0 := float64(b.rect[0].x - b.firstX)
		y0 := float64(b.rect[0].y)
		x1 := float64(b.rect[1].x - b.firstX)
		y1 := float64(b.rect[1].y)
		denom := hi - lo
		if denom > 1e-30 {
			ix := (y0 - lo*x0 - (y1 - hi*x1)) / denom
			iy := y0 + lo*(ix-x0)
			intercept = iy - slope*ix
		} else {
			intercept = 0.5 * (yLo + yHi)
		}
	} else {
		intercept = float64(b.firstY)
	}
	if math.IsNaN(intercept) || math.IsInf(intercept, 0) {
		intercept = float64(b.firstY)
	}
	return vli2Segment{
		key:       b.firstX,
		slope:     slope,
		intercept: int64(math.Round(intercept)),
	}
}

// buildVLI2Level builds one PGM level over a strictly increasing point stream
// emitted by next(i) -> (key, pos). Every finalized segment is verified to keep
// all its points within ±ε; on any float64-rounding edge case it automatically
// splits at the offending point (fail-closed guarantee).
func buildVLI2Level(
	eps uint32,
	emitPoints func(yield func(x uint64, y int64) bool),
) []vli2Segment {
	var pla vli2PLABuilder
	var segs []vli2Segment
	// Keep one-unit headroom for float64 rounding when eps >= 2.
	buildEps := int64(eps)
	if buildEps >= 2 {
		buildEps--
	}
	pla.reset(buildEps)
	emitPoints(func(x uint64, y int64) bool {
		if !pla.addPoint(x, y) {
			segs = append(segs, pla.seal())
			pla.reset(buildEps)
			pla.addPoint(x, y)
		}
		return true
	})
	if pla.pointsAdded > 0 {
		segs = append(segs, pla.seal())
	}
	return segs
}

// BuildVLI2Uint64Into encodes an immutable, CRC32C-verified multi-level
// PGM-Index over sorted non-decreasing keys into dst and returns the populated
// zero-copy VLI2View.
func BuildVLI2Uint64Into(dst []byte, keys []uint64, epsilon uint32) ([]byte, VLI2View, error) {
	return buildVLI2Into(dst, keys, vli2KeyKindUint64, epsilon)
}

// BuildVLI2Int64Into encodes an immutable, CRC32C-verified multi-level
// PGM-Index over sorted non-decreasing signed int64 keys into dst.
func BuildVLI2Int64Into(dst []byte, keys []int64, epsilon uint32) ([]byte, VLI2View, error) {
	if epsilon == 0 {
		epsilon = VLI2DefaultEpsilon
	}
	if epsilon > VLI2MaxEpsilon {
		return dst, VLI2View{}, ErrVLI2InvalidEpsilon
	}
	for i := 1; i < len(keys); i++ {
		if keys[i] < keys[i-1] {
			return dst, VLI2View{}, ErrVLI2Unsorted
		}
	}
	ordered := make([]uint64, len(keys))
	for i, k := range keys {
		ordered[i] = int64ToOrderedUint64(k)
	}
	return buildVLI2Into(dst, ordered, vli2KeyKindInt64, epsilon)
}

func buildVLI2Into(dst []byte, keys []uint64, keyKind uint8, epsilon uint32) ([]byte, VLI2View, error) {
	if epsilon == 0 {
		epsilon = VLI2DefaultEpsilon
	}
	if epsilon > VLI2MaxEpsilon {
		return dst, VLI2View{}, ErrVLI2InvalidEpsilon
	}
	n := len(keys)
	for i := 1; i < n; i++ {
		if keys[i] < keys[i-1] {
			return dst, VLI2View{}, ErrVLI2Unsorted
		}
	}

	if n == 0 {
		totalLen := vli2HeaderLen + 4 + vli2TrailerLen
		start := len(dst)
		dst = slices.Grow(dst, totalLen)[:start+totalLen]
		out := dst[start : start+totalLen]
		copy(out[0:4], VLI2Magic)
		out[4] = VLI2Version
		out[5] = keyKind
		out[6] = 0
		out[7] = 0
		binary.LittleEndian.PutUint32(out[8:12], epsilon)
		binary.LittleEndian.PutUint32(out[12:16], 0)
		binary.LittleEndian.PutUint64(out[16:24], 0)
		binary.LittleEndian.PutUint64(out[24:32], 0)
		binary.LittleEndian.PutUint64(out[32:40], 0)
		binary.LittleEndian.PutUint32(out[40:44], 0)
		crc := crc32.Checksum(out[:totalLen-vli2TrailerLen], vli2CRCTable)
		binary.LittleEndian.PutUint32(out[totalLen-vli2TrailerLen:], crc)
		view, err := OpenVLI2View(out)
		return dst, view, err
	}

	// Build level 0 from exact lower-bound corners (handles arbitrary duplicate
	// runs, including runs longer than 2*ε, and huge gaps up to MaxUint64).
	lvl0 := buildVLI2Level0Verified(keys, epsilon)

	maxKey := keys[n-1]
	levels := [][]vli2Segment{lvl0}
	for len(levels[len(levels)-1]) > vli2TopLinearThreshold && len(levels) < vli2MaxLevels {
		prev := levels[len(levels)-1]
		next := buildVLI2Level(epsilon, func(yield func(x uint64, y int64) bool) {
			for i, seg := range prev {
				if !yield(seg.key, int64(i)) {
					return
				}
			}
		})
		next = verifyAndRepairUpperLevel(prev, next, maxKey, epsilon)
		// Guarantee strict progress.
		if len(next) >= len(prev) {
			break
		}
		levels = append(levels, next)
	}

	totalSegs := 0
	for _, lv := range levels {
		totalSegs += len(lv)
	}
	numLevels := len(levels)
	levelOffsBytes := (numLevels + 1) * 4
	segBytes := totalSegs * vli2SegmentLen
	totalLen := vli2HeaderLen + levelOffsBytes + segBytes + vli2TrailerLen

	start := len(dst)
	dst = slices.Grow(dst, totalLen)[:start+totalLen]
	out := dst[start : start+totalLen]
	copy(out[0:4], VLI2Magic)
	out[4] = VLI2Version
	out[5] = keyKind
	out[6] = 0
	out[7] = uint8(numLevels)
	binary.LittleEndian.PutUint32(out[8:12], epsilon)
	binary.LittleEndian.PutUint32(out[12:16], uint32(totalSegs))
	binary.LittleEndian.PutUint64(out[16:24], uint64(n))
	binary.LittleEndian.PutUint64(out[24:32], keys[0])
	binary.LittleEndian.PutUint64(out[32:40], keys[n-1])

	offPos := vli2HeaderLen
	segIdx := uint32(0)
	segPos := vli2HeaderLen + levelOffsBytes
	for _, lv := range levels {
		binary.LittleEndian.PutUint32(out[offPos:offPos+4], segIdx)
		offPos += 4
		for _, seg := range lv {
			binary.LittleEndian.PutUint64(out[segPos:segPos+8], seg.key)
			binary.LittleEndian.PutUint64(out[segPos+8:segPos+16], math.Float64bits(seg.slope))
			binary.LittleEndian.PutUint64(out[segPos+16:segPos+24], uint64(seg.intercept))
			segPos += vli2SegmentLen
			segIdx++
		}
	}
	binary.LittleEndian.PutUint32(out[offPos:offPos+4], segIdx)
	crc := crc32.Checksum(out[:totalLen-vli2TrailerLen], vli2CRCTable)
	binary.LittleEndian.PutUint32(out[totalLen-vli2TrailerLen:], crc)

	view, err := OpenVLI2View(out)
	return dst, view, err
}

// buildVLI2Level0Verified builds level 0 from exact lower-bound corners and
// guarantees every key i ∈ [0, len(keys)) falls strictly within ±ε of its
// segment's finalized float64 prediction (splitting conservatively if needed).
func buildVLI2Level0Verified(keys []uint64, epsilon uint32) []vli2Segment {
	eps := int64(epsilon)
	n := len(keys)
	raw := buildVLI2Level(epsilon, func(yield func(x uint64, y int64) bool) {
		i := 0
		for i < n {
			k := keys[i]
			first := i
			for i < n && keys[i] == k {
				i++
			}
			last := i - 1
			if !yield(k, int64(first)) {
				return
			}
			// If a duplicate run spans beyond 2*ε, emit the jump corner at k+1
			// so absent gap keys k' ∈ (k, nextKey) always predict last+1 accurately.
			if last > first && i < n && k < math.MaxUint64 {
				nextKey := keys[i]
				if k+1 < nextKey {
					if !yield(k+1, int64(i)) {
						return
					}
				}
			}
		}
	})

	// Fail-closed exact verification pass: verify every key AND every absent
	// gap boundary in [seg.key, nextSeg.key-1] maps within [lower_bound-ε,
	// lower_bound+ε] under the exact serialized float64 slope & int64 intercept.
	var verified []vli2Segment
	segStart := 0
	for sIdx := range raw {
		seg := raw[sIdx]
		var nextKey uint64 = math.MaxUint64
		hasNext := sIdx+1 < len(raw)
		if hasNext {
			nextKey = raw[sIdx+1].key
		}
		// Advance segStart to first index >= seg.key.
		for segStart < n && keys[segStart] < seg.key {
			segStart++
		}
		segEnd := segStart
		if hasNext {
			for segEnd < n && keys[segEnd] < nextKey {
				segEnd++
			}
		} else {
			segEnd = n
		}
		if segStart >= segEnd {
			// Gap-jump segment covering absent keys in [seg.key, nextKey-1],
			// whose true lower_bound is segStart.
			gapOK := true
			pLo := seg.predict(seg.key)
			if pLo < int64(segStart)-eps || pLo > int64(segStart)+eps {
				gapOK = false
			}
			if gapOK && hasNext && nextKey > seg.key+1 {
				pHi := seg.predict(nextKey - 1)
				if pHi < int64(segStart)-eps || pHi > int64(segStart)+eps {
					gapOK = false
				}
			}
			if gapOK {
				verified = append(verified, seg)
			} else {
				verified = append(verified, vli2Segment{key: seg.key, slope: 0, intercept: int64(segStart)})
			}
			continue
		}
		// Verify every distinct run in [segStart, segEnd) plus any trailing gap
		// between duplicate runs and the next key.
		curSeg := seg
		curOK := true
		needGapGuard := false
		var gapGuardKey uint64
		var gapGuardPos int64
		i := segStart
		for i < segEnd {
			k := keys[i]
			first := i
			for i < segEnd && keys[i] == k {
				i++
			}
			pred := curSeg.predict(k)
			if pred < int64(first)-eps || pred > int64(first)+eps {
				curOK = false
				break
			}
			// If this is a duplicate run with an absent gap before the next key,
			// lower_bound jumps to i at k+1 and stays i through nextKey-1.
			if i-1 > first && i < n && k < math.MaxUint64 {
				nextActual := keys[i]
				gapHi := nextActual - 1
				if hasNext && nextKey-1 < gapHi {
					gapHi = nextKey - 1
				}
				if k+1 <= gapHi {
					pJump := curSeg.predict(k + 1)
					pEnd := curSeg.predict(gapHi)
					if pJump < int64(i)-eps || pJump > int64(i)+eps ||
						pEnd < int64(i)-eps || pEnd > int64(i)+eps {
						if i == segEnd && k+1 > seg.key {
							needGapGuard = true
							gapGuardKey = k + 1
							gapGuardPos = int64(i)
						} else {
							curOK = false
							break
						}
					}
				}
			}
		}
		// Also verify the trailing domain boundary for unique last keys when
		// nextSeg.key > lastKey+1 so absent keys in (lastKey, nextKey) stay safe.
		if curOK && !needGapGuard && hasNext && segEnd < n {
			lastKey := keys[segEnd-1]
			if lastKey < math.MaxUint64 && lastKey+1 < nextKey {
				pJump := curSeg.predict(lastKey + 1)
				pEnd := curSeg.predict(nextKey - 1)
				if pJump < int64(segEnd)-eps || pJump > int64(segEnd)+eps ||
					pEnd < int64(segEnd)-eps || pEnd > int64(segEnd)+eps {
					if lastKey+1 > seg.key {
						needGapGuard = true
						gapGuardKey = lastKey + 1
						gapGuardPos = int64(segEnd)
					} else {
						curOK = false
					}
				}
			}
		}
		if curOK {
			if needGapGuard && keys[segEnd-1] == curSeg.key {
				// Single-key segment with runaway slope into trailing gap: flatten slope.
				curSeg.slope = 0
			}
			verified = append(verified, curSeg)
			if needGapGuard {
				verified = append(verified, vli2Segment{key: gapGuardKey, slope: 0, intercept: gapGuardPos})
			}
			segStart = segEnd
			continue
		}
		// Conservative fallback split for the rare float64-precision corner:
		// emit exact zero-error anchor segment(s) per offending point.
		i = segStart
		for i < segEnd {
			k := keys[i]
			first := i
			for i < segEnd && keys[i] == k {
				i++
			}
			if len(verified) == 0 || verified[len(verified)-1].key != k {
				verified = append(verified, vli2Segment{key: k, slope: 0, intercept: int64(first)})
			}
			if i-1 > first && i < n && k < math.MaxUint64 && k+1 < keys[i] {
				if !hasNext || k+1 < nextKey {
					verified = append(verified, vli2Segment{key: k + 1, slope: 0, intercept: int64(i)})
				}
			}
		}
		segStart = segEnd
	}
	return verified
}

func verifyAndRepairUpperLevel(prev, cur []vli2Segment, maxKey uint64, epsilon uint32) []vli2Segment {
	eps := int64(epsilon)
	var out []vli2Segment
	pStart := 0
	for sIdx := range cur {
		seg := cur[sIdx]
		hasNext := sIdx+1 < len(cur)
		var nextKey uint64
		if hasNext {
			nextKey = cur[sIdx+1].key
		}
		for pStart < len(prev) && prev[pStart].key < seg.key {
			pStart++
		}
		pEnd := pStart
		if hasNext {
			for pEnd < len(prev) && prev[pEnd].key < nextKey {
				pEnd++
			}
		} else {
			pEnd = len(prev)
		}
		ok := true
		for i := pStart; i < pEnd; i++ {
			pred := seg.predict(prev[i].key)
			if pred < int64(i)-eps || pred > int64(i)+eps {
				ok = false
				break
			}
		}
		// Verify the upper edge of the segment's key domain [seg.key, domainHi]
		// so absent keys between levels never overshoot the ±ε window.
		needGuard := false
		var guardKey uint64
		var guardPos int64
		if ok && pEnd > pStart {
			lastPos := pEnd - 1
			lastKey := prev[lastPos].key
			domainHi := maxKey
			if hasNext {
				domainHi = nextKey - 1
			}
			if domainHi > lastKey {
				pHi := seg.predict(domainHi)
				if pHi < int64(lastPos)-eps || pHi > int64(lastPos)+eps {
					if lastKey < math.MaxUint64 && lastKey+1 <= domainHi && lastKey+1 > seg.key {
						needGuard = true
						guardKey = lastKey + 1
						guardPos = int64(lastPos)
					} else {
						ok = false
					}
				}
			}
		}
		if ok {
			if needGuard && prev[pEnd-1].key == seg.key {
				seg.slope = 0
			}
			out = append(out, seg)
			if needGuard {
				out = append(out, vli2Segment{key: guardKey, slope: 0, intercept: guardPos})
			}
		} else {
			for i := pStart; i < pEnd; i++ {
				out = append(out, vli2Segment{key: prev[i].key, slope: 0, intercept: int64(i)})
			}
		}
		pStart = pEnd
	}
	return out
}
