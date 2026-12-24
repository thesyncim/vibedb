// Package index provides compact, pointer-free index structures optimized
// for predictable sub-25ns lookups and minimal memory footprint.
package index

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
)

const (
	lciMagic0 = 'L'
	lciMagic1 = 'C'
	lciMagic2 = 'I'
	lciMagic3 = '1'

	lciVersion   = 1
	lciHdrLen    = 48
	lciSegLen    = 24
	lciDeltaLen  = 12
	lciCRCLen    = 4
	lciMaxDelta  = 64
	lciMinEps    = 1
	lciMaxEps    = 64
	lciDefEps    = 4
	lciMaxRadix  = 4096
	lciSlopeMarg = 0.25 // safety margin below integer epsilon for float64 rounding
)

var (
	// ErrInvalidArg reports invalid build arguments (unsorted keys, bad epsilon).
	ErrInvalidArg = errors.New("index: lci1 invalid argument")
	// ErrCorrupt reports any magic, version, CRC32C, bounds, or monotonicity failure.
	ErrCorrupt = errors.New("index: lci1 corrupt serialized index")
	// ErrDeltaFull reports that the bounded sorted delta buffer reached 64 entries.
	ErrDeltaFull = errors.New("index: lci1 delta buffer full; rebuild required")
	// ErrDuplicate reports an attempt to insert a fence key already in delta.
	ErrDuplicate = errors.New("index: lci1 duplicate delta fence key")

	lciCRCTable = crc32c.Table
)

// Int64ToOrderKey maps signed int64 to uint64 preserving exact numeric order.
func Int64ToOrderKey(k int64) uint64 { return uint64(k) ^ (uint64(1) << 63) }

// OrderKeyToInt64 reverses Int64ToOrderKey.
func OrderKeyToInt64(k uint64) int64 { return int64(k ^ (uint64(1) << 63)) }

type lciSegment struct {
	firstKey uint64
	slope    float64
	firstPos uint32
	_        uint32 // explicit alignment; kept zero on wire
}

type lciDelta struct {
	key    uint64
	leafID uint32
}

// LearnedCDF (LCI1) is a single-pass O(L) piecewise-linear CDF index with a
// guaranteed error bound epsilon and a small radix directory over sorted
// monotone leaf fence keys. Zero goroutines, zero unsafe, 0 B/op warm lookups.
//
// Not safe for concurrent mutation without external synchronization; read-only
// lookups (Predict, PredictRange, FindLeaf, FindWithDelta) are safe concurrently.
type LearnedCDF struct {
	eps        int
	numKeys    uint64
	minKey     uint64
	maxKey     uint64
	radixShift uint8
	segs       []lciSegment
	radix      []uint32
	delta      []lciDelta
}

// BuildLearnedCDF constructs an optimal single-pass ShrinkingCone LCI1 index
// over strictly increasing uint64 leaf fence keys with error bound epsilon.
// Passing epsilon <= 0 selects the default epsilon = 4.
func BuildLearnedCDF(keys []uint64, epsilon int) (*LearnedCDF, error) {
	if epsilon <= 0 {
		epsilon = lciDefEps
	}
	if epsilon < lciMinEps || epsilon > lciMaxEps {
		return nil, ErrInvalidArg
	}
	idx := &LearnedCDF{eps: epsilon}
	if err := idx.Rebuild(keys); err != nil {
		return nil, err
	}
	return idx, nil
}

// BuildLearnedCDFInt64 builds an LCI1 index over strictly increasing int64 keys.
func BuildLearnedCDFInt64(keys []int64, epsilon int) (*LearnedCDF, error) {
	if epsilon <= 0 {
		epsilon = lciDefEps
	}
	if epsilon < lciMinEps || epsilon > lciMaxEps {
		return nil, ErrInvalidArg
	}
	u := make([]uint64, len(keys))
	for i, k := range keys {
		u[i] = Int64ToOrderKey(k)
	}
	return BuildLearnedCDF(u, epsilon)
}

// Rebuild synchronously replaces the learned model and clears any delta entries
// in a single O(L) pass reusing internal slice capacity. Zero goroutines.
func (idx *LearnedCDF) Rebuild(keys []uint64) error {
	n := len(keys)
	if n == 0 {
		idx.numKeys, idx.minKey, idx.maxKey, idx.radixShift = 0, 0, 0, 0
		idx.segs = idx.segs[:0]
		idx.radix = idx.radix[:0]
		idx.delta = idx.delta[:0]
		return nil
	}
	for i := 1; i < n; i++ {
		if keys[i] <= keys[i-1] {
			return ErrInvalidArg
		}
	}

	idx.numKeys = uint64(n)
	idx.minKey = keys[0]
	idx.maxKey = keys[n-1]
	idx.segs = idx.segs[:0]
	idx.delta = idx.delta[:0]

	effEps := float64(idx.eps) - lciSlopeMarg
	if effEps < 0.5 {
		effEps = 0.5
	}
	maxErr := float64(idx.eps)

	start := 0
	for start < n {
		origin := keys[start]
		coneLo := 0.0
		coneHi := math.Inf(1)
		end := start + 1

		for end < n {
			dx := float64(keys[end] - origin)
			dy := float64(end - start)
			lo := max(0.0, (dy-effEps)/dx)
			hi := (dy + effEps) / dx
			newLo := max(coneLo, lo)
			newHi := min(coneHi, hi)
			if newLo > newHi {
				break
			}
			coneLo, coneHi = newLo, newHi
			end++
		}

		slope := 0.0
		if end-start > 1 {
			if math.IsInf(coneHi, 1) {
				slope = coneLo
			} else {
				slope = 0.5 * (coneLo + coneHi)
			}
			if slope < 0 || math.IsNaN(slope) || math.IsInf(slope, 0) {
				slope = 0
			}
			// Guard against float64 rounding on extreme 64-bit key spans.
			for j := start + 1; j < end; j++ {
				pred := float64(j-start) - float64(keys[j]-origin)*slope
				if math.Abs(pred) > maxErr {
					end = j
					if end-start <= 1 {
						slope = 0
					} else {
						dx := float64(keys[end-1] - origin)
						if dx > 0 {
							slope = float64(end-1-start) / dx
						}
					}
					break
				}
			}
		}

		idx.segs = append(idx.segs, lciSegment{
			firstKey: origin,
			slope:    slope,
			firstPos: uint32(start),
		})
		start = end
	}

	idx.buildRadix()
	return nil
}

func (idx *LearnedCDF) buildRadix() {
	s := len(idx.segs)
	if s <= 1 {
		idx.radix = idx.radix[:0]
		idx.radixShift = 0
		return
	}
	span := idx.maxKey - idx.minKey
	if span == 0 {
		idx.radix = idx.radix[:0]
		idx.radixShift = 0
		return
	}
	r := 16
	for r < s*2 && r < lciMaxRadix {
		r <<= 1
	}
	rbits := bits.Len(uint(r - 1))
	keyBits := bits.Len64(span)
	shift := 0
	if keyBits > rbits {
		shift = keyBits - rbits
	}
	buckets := int(span>>shift) + 1
	if buckets > r {
		shift++
		buckets = int(span>>shift) + 1
	}
	need := buckets + 1
	if cap(idx.radix) < need {
		idx.radix = make([]uint32, need)
	} else {
		idx.radix = idx.radix[:need]
	}
	idx.radixShift = uint8(shift)

	segIdx := 0
	for b := range buckets {
		bucketKey := idx.minKey + (uint64(b) << shift)
		for segIdx+1 < s && idx.segs[segIdx+1].firstKey <= bucketKey {
			segIdx++
		}
		idx.radix[b] = uint32(segIdx)
	}
	idx.radix[buckets] = uint32(s)
}

// Epsilon returns the guaranteed prediction error bound in leaf slots.
func (idx *LearnedCDF) Epsilon() int { return idx.eps }

// NumKeys returns the number of indexed base leaf fences.
func (idx *LearnedCDF) NumKeys() uint64 { return idx.numKeys }

// SegmentCount returns the number of piecewise-linear segments in the model.
func (idx *LearnedCDF) SegmentCount() int { return len(idx.segs) }

// DeltaLen returns the number of buffered dynamic fence entries.
func (idx *LearnedCDF) DeltaLen() int { return len(idx.delta) }

// IndexBytes returns the serialized LCI1 directory footprint in bytes
// (header + segments + radix + delta + CRC32C), excluding the caller's fence keys.
func (idx *LearnedCDF) IndexBytes() int {
	return lciHdrLen + len(idx.segs)*lciSegLen + len(idx.radix)*4 + len(idx.delta)*lciDeltaLen + lciCRCLen
}

// Predict returns the approximate leaf fence index for key in [0, numKeys-1].
// Performs 1 radix probe + 1 multiply-add, zero pointer chasing, 0 B/op.
func (idx *LearnedCDF) Predict(key uint64) int {
	if idx.numKeys == 0 || len(idx.segs) == 0 {
		return 0
	}
	if key <= idx.minKey {
		return 0
	}
	if key >= idx.maxKey {
		return int(idx.numKeys - 1)
	}
	seg := idx.findSegment(key)
	pos := float64(seg.firstPos) + float64(key-seg.firstKey)*seg.slope
	if pos <= 0 {
		return 0
	}
	maxPos := float64(idx.numKeys - 1)
	if pos >= maxPos {
		return int(idx.numKeys - 1)
	}
	return int(pos)
}

// PredictRange returns the exact inclusive search window [lo, hi] guaranteed
// to contain FindLeaf(key) whenever key >= minKey.
func (idx *LearnedCDF) PredictRange(key uint64) (lo, hi int) {
	if idx.numKeys == 0 {
		return 0, 0
	}
	pos := idx.Predict(key)
	lo = pos - idx.eps
	if lo < 0 {
		lo = 0
	}
	hi = pos + idx.eps
	maxPos := int(idx.numKeys - 1)
	if hi > maxPos {
		hi = maxPos
	}
	return lo, hi
}

func (idx *LearnedCDF) findSegment(key uint64) *lciSegment {
	s := len(idx.segs)
	if s == 1 {
		return &idx.segs[0]
	}
	lo, hi := 0, s
	if len(idx.radix) >= 2 {
		b := int((key - idx.minKey) >> idx.radixShift)
		if last := len(idx.radix) - 2; b > last {
			b = last
		}
		lo = int(idx.radix[b])
		hi = int(idx.radix[b+1])
		// Single candidate segment when bucket bounds agree (common hot path).
		if lo == hi {
			return &idx.segs[lo]
		}
		if hi < s {
			hi++
		}
	}
	if hi-lo <= 8 {
		i := lo
		for i+1 < hi && idx.segs[i+1].firstKey <= key {
			i++
		}
		return &idx.segs[i]
	}
	size := hi - lo
	for size > 1 {
		half := size >> 1
		mid := lo + half
		if idx.segs[mid].firstKey <= key {
			lo = mid
		}
		size -= half
	}
	return &idx.segs[lo]
}

// FindLeaf returns the exact leaf index i such that fences[i] <= key < fences[i+1],
// or -1 if fences is empty or key < fences[0]. Zero allocations warm.
func (idx *LearnedCDF) FindLeaf(key uint64, fences []uint64) int {
	n := len(fences)
	if n == 0 || key < fences[0] {
		return -1
	}
	if key >= fences[n-1] {
		return n - 1
	}
	pos := idx.Predict(key)
	if pos >= n {
		pos = n - 1
	}
	// Fast path: check predicted slot and immediate neighbor on the same cache line.
	if fences[pos] <= key {
		if pos+1 < n && fences[pos+1] > key {
			return pos
		}
		lo := pos
		hi := min(n-1, pos+idx.eps)
		for hi+1 < n && fences[hi+1] <= key {
			hi = min(n-1, hi+idx.eps)
		}
		return searchUpperLE(fences, key, lo, hi)
	}
	hi := pos - 1
	lo := max(0, pos-idx.eps)
	for lo > 0 && fences[lo] > key {
		lo = max(0, lo-idx.eps)
	}
	return searchUpperLE(fences, key, lo, hi)
}

func searchUpperLE(fences []uint64, key uint64, lo, hi int) int {
	size := hi - lo + 1
	for size > 1 {
		half := size >> 1
		mid := lo + half
		if fences[mid] <= key {
			lo = mid
		}
		size -= half
	}
	return lo
}

// FindLeafInt64 is the signed int64 wrapper for FindLeaf against order-mapped fences.
func (idx *LearnedCDF) FindLeafInt64(key int64, orderFences []uint64) int {
	return idx.FindLeaf(Int64ToOrderKey(key), orderFences)
}

// InsertFence inserts a dynamic leaf-split fence into the bounded sorted delta
// buffer (<= 64 entries). Returns ErrDeltaFull when a synchronous Rebuild is due.
func (idx *LearnedCDF) InsertFence(key uint64, leafID uint32) error {
	if len(idx.delta) >= lciMaxDelta {
		return ErrDeltaFull
	}
	pos := 0
	for pos < len(idx.delta) && idx.delta[pos].key < key {
		pos++
	}
	if pos < len(idx.delta) && idx.delta[pos].key == key {
		return ErrDuplicate
	}
	if idx.delta == nil {
		idx.delta = make([]lciDelta, 0, lciMaxDelta)
	}
	idx.delta = append(idx.delta, lciDelta{})
	copy(idx.delta[pos+1:], idx.delta[pos:])
	idx.delta[pos] = lciDelta{key: key, leafID: leafID}
	return nil
}

// FindWithDelta resolves key across both baseFences (accelerated by LCI1) and
// the bounded inline delta buffer, returning the largest fence key <= key.
func (idx *LearnedCDF) FindWithDelta(key uint64, baseFences []uint64) (leafID uint32, fromDelta bool, ok bool) {
	basePos := idx.FindLeaf(key, baseFences)
	if basePos >= 0 {
		leafID = uint32(basePos)
		ok = true
	}
	var baseKey uint64
	if ok {
		baseKey = baseFences[basePos]
	}
	if len(idx.delta) == 0 {
		return leafID, false, ok
	}
	// Check sorted delta entries for any fence <= key exceeding baseKey.
	dIdx := -1
	for i := range idx.delta {
		if idx.delta[i].key <= key {
			dIdx = i
		} else {
			break
		}
	}
	if dIdx >= 0 && (!ok || idx.delta[dIdx].key >= baseKey) {
		return idx.delta[dIdx].leafID, true, true
	}
	return leafID, false, ok
}

// MarshalInto encodes the LCI1 index into dst (reusing capacity when large
// enough) with a trailing Castagnoli CRC32C checksum.
func (idx *LearnedCDF) MarshalInto(dst []byte) []byte {
	need := idx.IndexBytes()
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}
	clear(dst[:lciHdrLen])
	dst[0], dst[1], dst[2], dst[3] = lciMagic0, lciMagic1, lciMagic2, lciMagic3
	dst[4] = lciVersion
	dst[5] = uint8(idx.eps)
	dst[6] = idx.radixShift
	binary.LittleEndian.PutUint64(dst[8:16], idx.numKeys)
	binary.LittleEndian.PutUint64(dst[16:24], idx.minKey)
	binary.LittleEndian.PutUint64(dst[24:32], idx.maxKey)
	binary.LittleEndian.PutUint32(dst[32:36], uint32(len(idx.segs)))
	binary.LittleEndian.PutUint32(dst[36:40], uint32(len(idx.radix)))
	binary.LittleEndian.PutUint32(dst[40:44], uint32(len(idx.delta)))

	p := lciHdrLen
	for _, s := range idx.segs {
		binary.LittleEndian.PutUint64(dst[p:p+8], s.firstKey)
		binary.LittleEndian.PutUint64(dst[p+8:p+16], math.Float64bits(s.slope))
		binary.LittleEndian.PutUint32(dst[p+16:p+20], s.firstPos)
		binary.LittleEndian.PutUint32(dst[p+20:p+24], 0)
		p += lciSegLen
	}
	for _, r := range idx.radix {
		binary.LittleEndian.PutUint32(dst[p:p+4], r)
		p += 4
	}
	for _, d := range idx.delta {
		binary.LittleEndian.PutUint64(dst[p:p+8], d.key)
		binary.LittleEndian.PutUint32(dst[p+8:p+12], d.leafID)
		p += lciDeltaLen
	}
	binary.LittleEndian.PutUint32(dst[p:p+4], crc32.Checksum(dst[:p], lciCRCTable))
	return dst
}

// OpenLCI1 decodes and strictly validates an LCI1 serialized byte slice,
// failing closed on any magic, version, CRC32C, length, NaN/Inf, bounds, or
// monotonicity violation.
func OpenLCI1(raw []byte) (*LearnedCDF, error) {
	if len(raw) < lciHdrLen+lciCRCLen {
		return nil, ErrCorrupt
	}
	if raw[0] != lciMagic0 || raw[1] != lciMagic1 || raw[2] != lciMagic2 || raw[3] != lciMagic3 {
		return nil, ErrCorrupt
	}
	if raw[4] != lciVersion || raw[7] != 0 || binary.LittleEndian.Uint32(raw[44:48]) != 0 {
		return nil, ErrCorrupt
	}
	bodyEnd := len(raw) - lciCRCLen
	if crc32.Checksum(raw[:bodyEnd], lciCRCTable) != binary.LittleEndian.Uint32(raw[bodyEnd:]) {
		return nil, ErrCorrupt
	}

	eps := int(raw[5])
	shift := raw[6]
	if eps < lciMinEps || eps > lciMaxEps || shift >= 64 {
		return nil, ErrCorrupt
	}
	numKeys := binary.LittleEndian.Uint64(raw[8:16])
	minKey := binary.LittleEndian.Uint64(raw[16:24])
	maxKey := binary.LittleEndian.Uint64(raw[24:32])
	numSegs := int(binary.LittleEndian.Uint32(raw[32:36]))
	numRadix := int(binary.LittleEndian.Uint32(raw[36:40]))
	numDelta := int(binary.LittleEndian.Uint32(raw[40:44]))
	if numSegs < 0 || numRadix < 0 || numRadix > lciMaxRadix+2 || numDelta < 0 || numDelta > lciMaxDelta {
		return nil, ErrCorrupt
	}
	wantLen := uint64(lciHdrLen) + uint64(numSegs)*lciSegLen + uint64(numRadix)*4 + uint64(numDelta)*lciDeltaLen
	if wantLen != uint64(bodyEnd) {
		return nil, ErrCorrupt
	}
	if numKeys == 0 {
		if numSegs != 0 || numRadix != 0 {
			return nil, ErrCorrupt
		}
	} else if numSegs == 0 || minKey > maxKey {
		return nil, ErrCorrupt
	}

	segs := make([]lciSegment, numSegs)
	p := lciHdrLen
	for i := range numSegs {
		fk := binary.LittleEndian.Uint64(raw[p : p+8])
		slope := math.Float64frombits(binary.LittleEndian.Uint64(raw[p+8 : p+16]))
		fp := binary.LittleEndian.Uint32(raw[p+16 : p+20])
		res := binary.LittleEndian.Uint32(raw[p+20 : p+24])
		p += lciSegLen
		if res != 0 || math.IsNaN(slope) || math.IsInf(slope, 0) || slope < 0 {
			return nil, ErrCorrupt
		}
		if uint64(fp) >= numKeys || fk < minKey || fk > maxKey {
			return nil, ErrCorrupt
		}
		if i > 0 && (fk <= segs[i-1].firstKey || fp <= segs[i-1].firstPos) {
			return nil, ErrCorrupt
		}
		segs[i] = lciSegment{firstKey: fk, slope: slope, firstPos: fp}
	}

	radix := make([]uint32, numRadix)
	for i := range numRadix {
		r := binary.LittleEndian.Uint32(raw[p : p+4])
		p += 4
		if int(r) > numSegs || (i > 0 && r < radix[i-1]) {
			return nil, ErrCorrupt
		}
		radix[i] = r
	}
	if numRadix > 0 && int(radix[numRadix-1]) != numSegs {
		return nil, ErrCorrupt
	}

	var delta []lciDelta
	if numDelta > 0 {
		delta = make([]lciDelta, numDelta)
		for i := range numDelta {
			dk := binary.LittleEndian.Uint64(raw[p : p+8])
			lid := binary.LittleEndian.Uint32(raw[p+8 : p+12])
			p += lciDeltaLen
			if i > 0 && dk <= delta[i-1].key {
				return nil, ErrCorrupt
			}
			delta[i] = lciDelta{key: dk, leafID: lid}
		}
	}

	return &LearnedCDF{
		eps:        eps,
		numKeys:    numKeys,
		minKey:     minKey,
		maxKey:     maxKey,
		radixShift: shift,
		segs:       segs,
		radix:      radix,
		delta:      delta,
	}, nil
}
