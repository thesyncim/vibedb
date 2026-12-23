package query

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

const (
	rsMagic0 = 'R'
	rsMagic1 = 'S'
	rsMagic2 = '0'
	rsMagic3 = '1'
	rsVer    = 1

	rsHeaderLen  = 40
	rsTrailerLen = 4
	rsKnotBytes  = 16 // key(u64) + pos(u64)

	rsKeyKindUint64 uint8 = 0
	rsKeyKindInt64  uint8 = 1

	// RadixSplineDefaultEpsilon is the default maximum prediction error bound.
	RadixSplineDefaultEpsilon uint32 = 32
	// RadixSplineDefaultBits is the default 16-bit radix table width (65,536 entries = 256 KiB).
	RadixSplineDefaultBits uint8 = 16
	// RadixSplineMaxBits caps the radix table at 16 bits.
	RadixSplineMaxBits uint8 = 16
	// RadixSplineMaxEpsilon bounds epsilon to a safe sane maximum.
	RadixSplineMaxEpsilon uint32 = 1 << 20
)

var (
	rsCRCTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrRadixSplineCorrupt reports any magic, version, CRC32C, bounds, or monotonicity failure.
	ErrRadixSplineCorrupt = errors.New("query: corrupt RS1 RadixSpline index")
	// ErrRadixSplineUnsorted reports non-monotonic input keys during build.
	ErrRadixSplineUnsorted = errors.New("query: RadixSpline input keys must be sorted non-decreasing")
	// ErrRadixSplineInvalid reports invalid epsilon or radixBits parameters.
	ErrRadixSplineInvalid = errors.New("query: invalid RadixSpline build parameters")
)

type rsKnot struct {
	key uint64
	pos uint64
}

// RadixSplineView is a zero-copy, zero-unsafe, pointer-free (except the single
// borrowed raw slice) reader over an authenticated RS1 RadixSpline binary buffer.
type RadixSplineView struct {
	raw          []byte
	radixOff     int
	radixBuckets int
	splineOff    int
	splineCount  int
	numKeys      uint64
	minKey       uint64
	maxKey       uint64
	epsilon      uint32
	radixBits    uint8
	radixShift   uint8
	keyKind      uint8
}

// Len returns the number of indexed keys.
func (v *RadixSplineView) Len() uint64 { return v.numKeys }

// Epsilon returns the bounded spline error parameter.
func (v *RadixSplineView) Epsilon() uint32 { return v.epsilon }

// RadixBits returns the radix prefix width (1..16).
func (v *RadixSplineView) RadixBits() uint8 { return v.radixBits }

// SplineCount returns the number of stored spline knots.
func (v *RadixSplineView) SplineCount() int { return v.splineCount }

// ByteSize returns the exact serialized index byte length.
func (v *RadixSplineView) ByteSize() int { return len(v.raw) }

// BytesPerKey returns the serialized index size in bytes per indexed key.
func (v *RadixSplineView) BytesPerKey() float64 {
	if v.numKeys == 0 {
		return 0
	}
	return float64(len(v.raw)) / float64(v.numKeys)
}

// MarshalAppend appends the self-contained, CRC32C-authenticated RS1 bytes into dst.
func (v *RadixSplineView) MarshalAppend(dst []byte) []byte {
	if v == nil || len(v.raw) == 0 {
		return dst
	}
	return append(dst, v.raw...)
}

func (v *RadixSplineView) radixAt(i int) int {
	off := v.radixOff + i*4
	return int(binary.LittleEndian.Uint32(v.raw[off : off+4]))
}

func (v *RadixSplineView) knotKeyAt(i int) uint64 {
	off := v.splineOff + i*rsKnotBytes
	return binary.LittleEndian.Uint64(v.raw[off : off+8])
}

func (v *RadixSplineView) knotPosAt(i int) uint64 {
	off := v.splineOff + i*rsKnotBytes + 8
	return binary.LittleEndian.Uint64(v.raw[off : off+8])
}

func rsOrderInt64(k int64) uint64 {
	return uint64(k) ^ (uint64(1) << 63)
}

// rsSlopeLE reports whether (dy1 / dx1) <= (dy2 / dx2) using exact 128-bit
// unsigned arithmetic (zero float error, zero overflow across full uint64).
func rsSlopeLE(dx1, dy1, dx2, dy2 uint64) bool {
	lHi, lLo := bits.Mul64(dy1, dx2)
	rHi, rLo := bits.Mul64(dy2, dx1)
	if lHi != rHi {
		return lHi < rHi
	}
	return lLo <= rLo
}

// rsSlopeLT reports whether (dy1 / dx1) < (dy2 / dx2) using exact 128-bit arithmetic.
func rsSlopeLT(dx1, dy1, dx2, dy2 uint64) bool {
	lHi, lLo := bits.Mul64(dy1, dx2)
	rHi, rLo := bits.Mul64(dy2, dx1)
	if lHi != rHi {
		return lHi < rHi
	}
	return lLo < rLo
}

// rsInterpolate computes exact 128-bit integer linear interpolation between two
// knots k0 <= key <= k1 with p0 <= p1. Never overflows because key-k0 <= k1-k0.
func rsInterpolate(k0, p0, k1, p1, key uint64) uint64 {
	if key <= k0 || p1 <= p0 {
		return p0
	}
	if key >= k1 {
		return p1
	}
	dx := key - k0
	spanX := k1 - k0
	spanY := p1 - p0
	hi, lo := bits.Mul64(dx, spanY)
	q, rem := bits.Div64(hi, lo, spanX)
	// Round to nearest integer without overflowing spanX.
	if rem >= spanX-rem {
		q++
	}
	return p0 + q
}

// rsCorridorBuilder implements the single-pass O(N) streaming greedy spline
// corridor with exact 128-bit integer orientation tests.
type rsCorridorBuilder struct {
	eps       uint64
	knots     []rsKnot
	anchor    rsKnot
	prev      rsKnot
	upX, upY  uint64
	loX, loY  uint64
	havePrev  bool
	haveBound bool
}

func (b *rsCorridorBuilder) reset(eps uint64) {
	b.eps = eps
	b.knots = b.knots[:0]
	b.havePrev = false
	b.haveBound = false
}

// add feeds strictly increasing key x with non-decreasing position y.
func (b *rsCorridorBuilder) add(x, y uint64) {
	if !b.havePrev {
		b.anchor = rsKnot{key: x, pos: y}
		b.prev = b.anchor
		b.knots = append(b.knots, b.anchor)
		b.havePrev = true
		b.haveBound = false
		return
	}
	if x <= b.prev.key {
		return
	}
	pt := rsKnot{key: x, pos: y}
	if !b.haveBound {
		b.upX = x
		if y <= math.MaxUint64-b.eps {
			b.upY = y + b.eps
		} else {
			b.upY = math.MaxUint64
		}
		b.loX = x
		if y >= b.eps {
			b.loY = y - b.eps
		} else {
			b.loY = 0
		}
		b.prev = pt
		b.haveBound = true
		return
	}

	dx := x - b.anchor.key
	dy := y - b.anchor.pos
	upDX := b.upX - b.anchor.key
	upDY := b.upY - b.anchor.pos
	loDX := b.loX - b.anchor.key
	var loDY uint64
	if b.loY > b.anchor.pos {
		loDY = b.loY - b.anchor.pos
	}

	// Check whether (x, y) remains inside the corridor [loRay, upRay].
	insideUp := rsSlopeLE(dx, dy, upDX, upDY)
	insideLo := rsSlopeLE(loDX, loDY, dx, dy)
	if !insideUp || !insideLo {
		// Emit previous point as the new spline knot and restart corridor from it.
		b.knots = append(b.knots, b.prev)
		b.anchor = b.prev
		b.upX = x
		if y <= math.MaxUint64-b.eps {
			b.upY = y + b.eps
		} else {
			b.upY = math.MaxUint64
		}
		b.loX = x
		if y >= b.eps {
			b.loY = y - b.eps
		} else {
			b.loY = 0
		}
		b.prev = pt
		b.haveBound = true
		return
	}

	// Tighten upper and lower rays with the new point's ±ε vertical bar.
	var candUpY uint64
	if y <= math.MaxUint64-b.eps {
		candUpY = y + b.eps
	} else {
		candUpY = math.MaxUint64
	}
	if rsSlopeLT(dx, candUpY-b.anchor.pos, upDX, upDY) {
		b.upX = x
		b.upY = candUpY
	}
	var candLoY uint64
	if y >= b.eps {
		candLoY = y - b.eps
	}
	var loBase uint64
	if candLoY > b.anchor.pos {
		loBase = candLoY - b.anchor.pos
	}
	if candLoY >= b.anchor.pos && rsSlopeLT(loDX, loDY, dx, loBase) {
		b.loX = x
		b.loY = candLoY
	}
	b.prev = pt
}

func (b *rsCorridorBuilder) finish() []rsKnot {
	if b.havePrev {
		last := b.knots[len(b.knots)-1]
		if last.key != b.prev.key {
			b.knots = append(b.knots, b.prev)
		}
	}
	return b.knots
}

// BuildRadixSplineUint64Into builds an immutable, CRC32C-authenticated RS1
// RadixSpline learned index over sorted non-decreasing uint64 keys in a single
// O(N) pass, appending the binary image to dst and populating a zero-copy view.
// Pass epsilon=0 for RadixSplineDefaultEpsilon and radixBits=0 for auto (16-bit
// for >= 4096 keys, scaled down on tiny arrays).
func BuildRadixSplineUint64Into(dst []byte, keys []uint64, epsilon uint32, radixBits uint8) ([]byte, RadixSplineView, error) {
	return buildRadixSplineInto(dst, keys, rsKeyKindUint64, epsilon, radixBits)
}

// BuildRadixSplineInt64Into builds an RS1 RadixSpline over sorted non-decreasing
// signed int64 keys using order-preserving uint64 mapping.
func BuildRadixSplineInt64Into(dst []byte, keys []int64, epsilon uint32, radixBits uint8) ([]byte, RadixSplineView, error) {
	for i := 1; i < len(keys); i++ {
		if keys[i] < keys[i-1] {
			return dst, RadixSplineView{}, ErrRadixSplineUnsorted
		}
	}
	u := make([]uint64, len(keys))
	for i, k := range keys {
		u[i] = rsOrderInt64(k)
	}
	return buildRadixSplineInto(dst, u, rsKeyKindInt64, epsilon, radixBits)
}

func buildRadixSplineInto(dst []byte, keys []uint64, keyKind uint8, epsilon uint32, radixBits uint8) ([]byte, RadixSplineView, error) {
	if epsilon == 0 {
		epsilon = RadixSplineDefaultEpsilon
	}
	if epsilon > RadixSplineMaxEpsilon {
		return dst, RadixSplineView{}, ErrRadixSplineInvalid
	}
	if radixBits > RadixSplineMaxBits {
		return dst, RadixSplineView{}, ErrRadixSplineInvalid
	}
	n := len(keys)
	for i := 1; i < n; i++ {
		if keys[i] < keys[i-1] {
			return dst, RadixSplineView{}, ErrRadixSplineUnsorted
		}
	}
	if radixBits == 0 {
		if n >= 4096 {
			radixBits = RadixSplineDefaultBits
		} else if n <= 2 {
			radixBits = 1
		} else {
			b := bits.Len(uint(n))
			if b > int(RadixSplineDefaultBits) {
				b = int(RadixSplineDefaultBits)
			}
			radixBits = uint8(b)
		}
	}
	radixBuckets := 1 << radixBits

	if n == 0 {
		totalLen := rsHeaderLen + (radixBuckets+1)*4 + rsTrailerLen
		start := len(dst)
		dst = slices.Grow(dst, totalLen)[:start+totalLen]
		out := dst[start : start+totalLen]
		clear(out)
		out[0], out[1], out[2], out[3] = rsMagic0, rsMagic1, rsMagic2, rsMagic3
		out[4] = rsVer
		out[5] = keyKind
		out[6] = radixBits
		out[7] = 0
		binary.LittleEndian.PutUint32(out[8:12], epsilon)
		binary.LittleEndian.PutUint32(out[12:16], 0)
		binary.LittleEndian.PutUint64(out[16:24], 0)
		crc := crc32.Checksum(out[:totalLen-rsTrailerLen], rsCRCTable)
		binary.LittleEndian.PutUint32(out[totalLen-rsTrailerLen:], crc)
		var v RadixSplineView
		if err := OpenRadixSplineInto(out, &v); err != nil {
			return dst, RadixSplineView{}, err
		}
		return dst, v, nil
	}

	minKey := keys[0]
	maxKey := keys[n-1]
	span := maxKey - minKey
	var radixShift uint8
	if spanBits := bits.Len64(span); spanBits > int(radixBits) {
		radixShift = uint8(spanBits - int(radixBits))
	}

	// Single-pass O(N) streaming spline corridor construction.
	// Feed exact lower-bound staircase points so BOTH present and absent gap keys
	// stay strictly inside ±ε under exact 128-bit linear interpolation.
	var cb rsCorridorBuilder
	cb.reset(uint64(epsilon))
	var prevKey uint64
	var prevRunLen int
	havePrevKey := false
	i := 0
	for i < n {
		k := keys[i]
		first := uint64(i)
		runStart := i
		for i < n && keys[i] == k {
			i++
		}
		if havePrevKey && prevRunLen > 1 && k > prevKey+1 {
			// After a duplicate run, anchor the absent-key plateau [prevKey+1, k].
			cb.add(prevKey+1, first)
		}
		cb.add(k, first)
		prevKey = k
		prevRunLen = i - runStart
		havePrevKey = true
	}
	knots := cb.finish()
	splineCount := len(knots)

	// Build compact radix lookup table mapping prefix p -> first spline knot with prefix >= p.
	radixBytes := (radixBuckets + 1) * 4
	splineBytes := splineCount * rsKnotBytes
	totalLen := rsHeaderLen + radixBytes + splineBytes + rsTrailerLen
	start := len(dst)
	dst = slices.Grow(dst, totalLen)[:start+totalLen]
	out := dst[start : start+totalLen]

	out[0], out[1], out[2], out[3] = rsMagic0, rsMagic1, rsMagic2, rsMagic3
	out[4] = rsVer
	out[5] = keyKind
	out[6] = radixBits
	out[7] = radixShift
	binary.LittleEndian.PutUint32(out[8:12], epsilon)
	binary.LittleEndian.PutUint32(out[12:16], uint32(splineCount))
	binary.LittleEndian.PutUint64(out[16:24], uint64(n))
	binary.LittleEndian.PutUint64(out[24:32], minKey)
	binary.LittleEndian.PutUint64(out[32:40], maxKey)

	radixOff := rsHeaderLen
	maxKnotIdx := uint32(splineCount - 1)
	var prevPrefix uint64
	binary.LittleEndian.PutUint32(out[radixOff:radixOff+4], 0)
	for si, kn := range knots {
		curPrefix := (kn.key - minKey) >> radixShift
		if curPrefix > uint64(radixBuckets) {
			curPrefix = uint64(radixBuckets)
		}
		for p := prevPrefix + 1; p <= curPrefix; p++ {
			off := radixOff + int(p)*4
			binary.LittleEndian.PutUint32(out[off:off+4], uint32(si))
		}
		prevPrefix = curPrefix
	}
	for p := prevPrefix + 1; p <= uint64(radixBuckets); p++ {
		off := radixOff + int(p)*4
		binary.LittleEndian.PutUint32(out[off:off+4], maxKnotIdx)
	}

	splineOff := rsHeaderLen + radixBytes
	for si, kn := range knots {
		off := splineOff + si*rsKnotBytes
		binary.LittleEndian.PutUint64(out[off:off+8], kn.key)
		binary.LittleEndian.PutUint64(out[off+8:off+16], kn.pos)
	}
	crc := crc32.Checksum(out[:totalLen-rsTrailerLen], rsCRCTable)
	binary.LittleEndian.PutUint32(out[totalLen-rsTrailerLen:], crc)

	var v RadixSplineView
	if err := OpenRadixSplineInto(out, &v); err != nil {
		return dst, RadixSplineView{}, err
	}
	return dst, v, nil
}

// OpenRadixSpline validates and opens a zero-copy RadixSplineView over raw.
func OpenRadixSpline(raw []byte) (*RadixSplineView, error) {
	v := &RadixSplineView{}
	if err := OpenRadixSplineInto(raw, v); err != nil {
		return nil, err
	}
	return v, nil
}

// OpenRadixSplineInto strictly validates magic, version, header invariants,
// exact byte length, Castagnoli CRC32C, non-decreasing radix table entries, and
// strictly ascending spline knot keys / non-decreasing positions with 0 allocs.
func OpenRadixSplineInto(raw []byte, dst *RadixSplineView) error {
	if dst == nil || len(raw) < rsHeaderLen+rsTrailerLen {
		return ErrRadixSplineCorrupt
	}
	if raw[0] != rsMagic0 || raw[1] != rsMagic1 || raw[2] != rsMagic2 || raw[3] != rsMagic3 || raw[4] != rsVer {
		return ErrRadixSplineCorrupt
	}
	keyKind := raw[5]
	if keyKind != rsKeyKindUint64 && keyKind != rsKeyKindInt64 {
		return ErrRadixSplineCorrupt
	}
	radixBits := raw[6]
	radixShift := raw[7]
	if radixBits == 0 || radixBits > RadixSplineMaxBits || radixShift > 64 {
		return ErrRadixSplineCorrupt
	}
	epsilon := binary.LittleEndian.Uint32(raw[8:12])
	splineCount := binary.LittleEndian.Uint32(raw[12:16])
	numKeys := binary.LittleEndian.Uint64(raw[16:24])
	minKey := binary.LittleEndian.Uint64(raw[24:32])
	maxKey := binary.LittleEndian.Uint64(raw[32:40])
	if epsilon == 0 || epsilon > RadixSplineMaxEpsilon {
		return ErrRadixSplineCorrupt
	}
	radixBuckets := 1 << radixBits
	radixBytes := uint64(radixBuckets+1) * 4
	splineBytes := uint64(splineCount) * rsKnotBytes
	wantLen := uint64(rsHeaderLen) + radixBytes + splineBytes + uint64(rsTrailerLen)
	if uint64(len(raw)) != wantLen {
		return ErrRadixSplineCorrupt
	}
	crcAt := len(raw) - rsTrailerLen
	if crc32.Checksum(raw[:crcAt], rsCRCTable) != binary.LittleEndian.Uint32(raw[crcAt:]) {
		return ErrRadixSplineCorrupt
	}

	radixOff := rsHeaderLen
	splineOff := rsHeaderLen + int(radixBytes)
	if numKeys == 0 {
		if splineCount != 0 || minKey != 0 || maxKey != 0 {
			return ErrRadixSplineCorrupt
		}
	} else {
		if splineCount == 0 || minKey > maxKey {
			return ErrRadixSplineCorrupt
		}
		// Validate non-decreasing radix table bounded by splineCount-1.
		var prevR uint32
		for p := range radixBuckets + 1 {
			curR := binary.LittleEndian.Uint32(raw[radixOff+p*4:])
			if (p == 0 && curR != 0) || curR < prevR || curR >= splineCount {
				return ErrRadixSplineCorrupt
			}
			prevR = curR
		}
		if prevR != splineCount-1 {
			return ErrRadixSplineCorrupt
		}
		// Validate spline knots: strictly ascending keys, non-decreasing positions <= numKeys.
		var prevK, prevP uint64
		for si := range int(splineCount) {
			off := splineOff + si*rsKnotBytes
			k := binary.LittleEndian.Uint64(raw[off : off+8])
			p := binary.LittleEndian.Uint64(raw[off+8 : off+16])
			if p > numKeys {
				return ErrRadixSplineCorrupt
			}
			if si > 0 && (k <= prevK || p < prevP) {
				return ErrRadixSplineCorrupt
			}
			prevK, prevP = k, p
		}
		if prevK != maxKey {
			return ErrRadixSplineCorrupt
		}
		if binary.LittleEndian.Uint64(raw[splineOff:splineOff+8]) != minKey {
			return ErrRadixSplineCorrupt
		}
	}

	*dst = RadixSplineView{
		raw:          raw,
		radixOff:     radixOff,
		radixBuckets: radixBuckets,
		splineOff:    splineOff,
		splineCount:  int(splineCount),
		numKeys:      numKeys,
		minKey:       minKey,
		maxKey:       maxKey,
		epsilon:      epsilon,
		radixBits:    radixBits,
		radixShift:   radixShift,
		keyKind:      keyKind,
	}
	return nil
}

// PredictUint64 returns guaranteed inclusive bounds [lo, hi] within [0, numKeys]
// such that lower_bound(keys, key) ∈ [lo, hi]. Zero heap allocations warm.
func (v *RadixSplineView) PredictUint64(key uint64) (lo, hi int) {
	if v.numKeys == 0 {
		return 0, 0
	}
	n := int(v.numKeys)
	if key <= v.minKey {
		return 0, 0
	}
	if key > v.maxKey {
		return n, n
	}
	if v.splineCount == 1 {
		return 0, n
	}

	// 1) O(1) radix table lookup narrows spline knot search to ~1-3 knots.
	prefix := int((key - v.minKey) >> v.radixShift)
	if prefix >= v.radixBuckets {
		prefix = v.radixBuckets - 1
	}
	sLo := v.radixAt(prefix)
	sHi := v.radixAt(prefix + 1)
	if sHi < v.splineCount-1 {
		sHi++
	}
	// Ensure sLo covers the knot strictly <= key.
	for sLo > 0 && v.knotKeyAt(sLo) > key {
		sLo--
	}
	// Tiny linear/binary search inside [sLo, sHi] for the last knot with knot.key <= key.
	l, r := sLo, sHi
	for l < r {
		mid := int(uint(l+r+1) >> 1)
		if v.knotKeyAt(mid) <= key {
			l = mid
		} else {
			r = mid - 1
		}
	}
	if l >= v.splineCount-1 {
		l = v.splineCount - 2
	}

	// 2) Exact 128-bit integer linear interpolation between knots l and l+1.
	k0 := v.knotKeyAt(l)
	p0 := v.knotPosAt(l)
	k1 := v.knotKeyAt(l + 1)
	p1 := v.knotPosAt(l + 1)
	pred := rsInterpolate(k0, p0, k1, p1, key)

	eps := uint64(v.epsilon) + 2
	loU := uint64(0)
	if pred > eps {
		loU = pred - eps
	}
	hiU := pred + eps
	if hiU > v.numKeys || hiU < pred {
		hiU = v.numKeys
	}
	return int(loU), int(hiU)
}

// PredictInt64 returns guaranteed bounds [lo, hi] for a signed int64 key.
func (v *RadixSplineView) PredictInt64(key int64) (lo, hi int) {
	return v.PredictUint64(rsOrderInt64(key))
}

// LowerBoundUint64 returns exact first index i in [0, len(keys)] with keys[i] >= key
// (exact parity with sort.Search). Zero heap allocations warm.
func (v *RadixSplineView) LowerBoundUint64(keys []uint64, key uint64) int {
	lo, hi := v.PredictUint64(key)
	if hi > len(keys) {
		hi = len(keys)
	}
	if lo > hi {
		lo = hi
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if keys[mid] < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// LowerBoundInt64 returns exact lower_bound for signed int64 keys.
func (v *RadixSplineView) LowerBoundInt64(keys []int64, key int64) int {
	lo, hi := v.PredictInt64(key)
	if hi > len(keys) {
		hi = len(keys)
	}
	if lo > hi {
		lo = hi
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if keys[mid] < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// LookupUint64 returns (firstMatchingIdx, true) if key exists in keys, else (lowerBound, false).
func (v *RadixSplineView) LookupUint64(keys []uint64, key uint64) (int, bool) {
	idx := v.LowerBoundUint64(keys, key)
	if idx < len(keys) && keys[idx] == key {
		return idx, true
	}
	return idx, false
}

// LookupInt64 returns (firstMatchingIdx, true) if key exists in keys, else (lowerBound, false).
func (v *RadixSplineView) LookupInt64(keys []int64, key int64) (int, bool) {
	idx := v.LowerBoundInt64(keys, key)
	if idx < len(keys) && keys[idx] == key {
		return idx, true
	}
	return idx, false
}

// RangeBoundsUint64 returns half-open [start, end) covering all elements in [loKey, hiKey].
func (v *RadixSplineView) RangeBoundsUint64(keys []uint64, loKey, hiKey uint64) (start, end int) {
	if loKey > hiKey || len(keys) == 0 {
		return 0, 0
	}
	start = v.LowerBoundUint64(keys, loKey)
	if hiKey == math.MaxUint64 {
		return start, len(keys)
	}
	end = v.LowerBoundUint64(keys, hiKey+1)
	if end < start {
		end = start
	}
	return start, end
}

// RangeBoundsInt64 returns half-open [start, end) covering all elements in [loKey, hiKey].
func (v *RadixSplineView) RangeBoundsInt64(keys []int64, loKey, hiKey int64) (start, end int) {
	if loKey > hiKey || len(keys) == 0 {
		return 0, 0
	}
	start = v.LowerBoundInt64(keys, loKey)
	if hiKey == math.MaxInt64 {
		return start, len(keys)
	}
	end = v.LowerBoundInt64(keys, hiKey+1)
	if end < start {
		end = start
	}
	return start, end
}

// LookupBatchUint64Into resolves each query in queries against keys, writing the
// first matching index or -1 into dst[:0]. Zero heap allocations warm.
func (v *RadixSplineView) LookupBatchUint64Into(keys []uint64, queries []uint64, dst []int) []int {
	if cap(dst) < len(queries) {
		dst = make([]int, len(queries))
	} else {
		dst = dst[:len(queries)]
	}
	for i, q := range queries {
		if idx, ok := v.LookupUint64(keys, q); ok {
			dst[i] = idx
		} else {
			dst[i] = -1
		}
	}
	return dst
}

// LookupBatchInt64Into resolves each signed int64 query against keys, writing
// the first matching index or -1 into dst[:0]. Zero heap allocations warm.
func (v *RadixSplineView) LookupBatchInt64Into(keys []int64, queries []int64, dst []int) []int {
	if cap(dst) < len(queries) {
		dst = make([]int, len(queries))
	} else {
		dst = dst[:len(queries)]
	}
	for i, q := range queries {
		if idx, ok := v.LookupInt64(keys, q); ok {
			dst[i] = idx
		} else {
			dst[i] = -1
		}
	}
	return dst
}
