package query

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
)

// Streaming, pointer-free, mergeable OLAP sketches with fail-closed
// Castagnoli CRC32C serialization and 0 B/op, 0 allocs/op warm execution:
//   - HLL16K: HyperLogLog++ (p=14, 16,384 registers = 16 KiB) with
//     LinearCounting small-cardinality regime and associative Merge.
//   - DDSketch: collapsing logarithmic relative-error quantile sketch
//     (alpha=0.01, <= 2 KiB payload, exact zero and negative support,
//     associative Merge).
//
// Zero background goroutines, zero unsafe, and zero CGO are used.
// Neither sketch is safe for concurrent mutation; merge per-shard sketches
// after local aggregation.
const (
	// HLL16K geometry (p = 14 => m = 16,384 registers = 16 KiB).
	hllPrecision = 14
	hllRegCount  = 1 << hllPrecision
	hllAlphaM    = 0.7213 / (1.0 + 1.079/float64(hllRegCount))
	hllMagic0    = 'H'
	hllMagic1    = 'L'
	hllMagic2    = 'L'
	hllMagic3    = '1'
	hllVersion   = uint8(1)
	hllHeaderLen = 8
	hllTrailLen  = 4
	hllWireLen   = hllHeaderLen + hllRegCount + hllTrailLen

	// HLL++ LinearCounting switch threshold for p=14 (Heule et al., 2013).
	hllLCThreshold = 11500.0

	// DDSketch geometry (alpha = 0.01 => gamma = 1.01/0.99, <= 2 KiB body).
	ddAlpha      = 0.01
	ddGamma      = (1.0 + ddAlpha) / (1.0 - ddAlpha)
	ddPosBuckets = 432
	ddNegBuckets = 64
	ddMinMag     = 1e-9
	ddMaxMag     = 1e12
	ddMagic0     = 'D'
	ddMagic1     = 'D'
	ddMagic2     = 'S'
	ddMagic3     = '1'
	ddVersion    = uint8(1)
	ddHeaderLen  = 64
	ddBodyLen    = ddPosBuckets*4 + ddNegBuckets*4
	ddTrailLen   = 4
	ddWireLen    = ddHeaderLen + ddBodyLen + ddTrailLen
	ddTotalBytes = ddHeaderLen + ddBodyLen // exactly 2,048 bytes (2 KiB)
)

var (
	sketchCRCTable = crc32c.Table
	ddLogGamma     = math.Log(ddGamma)
	ddInvLogGamma  = 1.0 / ddLogGamma
	ddGammaMid     = 2.0 / (ddGamma + 1.0)

	// ErrSketchCorrupt reports a sketch wire frame failing magic, version,
	// length, range, or Castagnoli CRC32C validation.
	ErrSketchCorrupt = errors.New("query: corrupt streaming sketch frame")
)

// HLL16K is a fixed 16 KiB pointer-free HyperLogLog++ sketch (p=14).
type HLL16K struct {
	regs [hllRegCount]uint8
}

// Reset zeroes all 16,384 registers.
func (h *HLL16K) Reset() {
	clear(h.regs[:])
}

// SizeBytes returns the fixed register memory footprint (16,384 bytes).
func (h *HLL16K) SizeBytes() int { return hllRegCount }

// AddUint64 hashes v with SplitMix64 and updates the matching register.
func (h *HLL16K) AddUint64(v uint64) {
	x := sketchMix64(v)
	idx := x >> (64 - hllPrecision)
	rem := (x << hllPrecision) | (uint64(1) << (hllPrecision - 1))
	rho := uint8(bits.LeadingZeros64(rem) + 1)
	if rho > h.regs[idx] {
		h.regs[idx] = rho
	}
}

// AddBytes hashes b with FNV-1a finalized via SplitMix64 and updates the sketch.
func (h *HLL16K) AddBytes(b []byte) {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	hv := uint64(offset64)
	for _, c := range b {
		hv ^= uint64(c)
		hv *= prime64
	}
	h.AddUint64(hv)
}

// Merge folds other into h (associative, commutative, idempotent).
func (h *HLL16K) Merge(other *HLL16K) {
	if other == nil {
		return
	}
	for i := range hllRegCount {
		if other.regs[i] > h.regs[i] {
			h.regs[i] = other.regs[i]
		}
	}
}

// Estimate returns the bias-corrected HyperLogLog++ distinct count estimate
// (using LinearCounting in the small-cardinality regime).
func (h *HLL16K) Estimate() uint64 {
	var invPow [65]float64
	var sum float64
	zeros := 0
	for i := range hllRegCount {
		r := h.regs[i]
		if r == 0 {
			zeros++
			sum += 1.0
			continue
		}
		if invPow[r] == 0 {
			invPow[r] = math.Ldexp(1.0, -int(r))
		}
		sum += invPow[r]
	}
	est := hllAlphaM * float64(hllRegCount*hllRegCount) / sum
	if zeros > 0 {
		lc := float64(hllRegCount) * math.Log(float64(hllRegCount)/float64(zeros))
		if lc <= hllLCThreshold {
			return uint64(math.Round(lc))
		}
		if est <= 2.5*float64(hllRegCount) {
			return uint64(math.Round(lc))
		}
	}
	return uint64(math.Round(est))
}

// MarshalInto appends a fail-closed Castagnoli CRC32C HLL1 frame to dst.
func (h *HLL16K) MarshalInto(dst []byte) []byte {
	start := len(dst)
	if cap(dst)-start < hllWireLen {
		grown := make([]byte, start+hllWireLen)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+hllWireLen]
	}
	out := dst[start : start+hllWireLen]
	out[0], out[1], out[2], out[3] = hllMagic0, hllMagic1, hllMagic2, hllMagic3
	out[4] = hllVersion
	out[5] = hllPrecision
	out[6], out[7] = 0, 0
	copy(out[hllHeaderLen:], h.regs[:])
	crc := crc32.Checksum(out[:hllHeaderLen+hllRegCount], sketchCRCTable)
	binary.LittleEndian.PutUint32(out[hllHeaderLen+hllRegCount:], crc)
	return dst
}

// UnmarshalFrom validates and loads an HLL1 frame into h.
func (h *HLL16K) UnmarshalFrom(src []byte) error {
	if len(src) != hllWireLen {
		return ErrSketchCorrupt
	}
	if src[0] != hllMagic0 || src[1] != hllMagic1 || src[2] != hllMagic2 || src[3] != hllMagic3 {
		return ErrSketchCorrupt
	}
	if src[4] != hllVersion || src[5] != hllPrecision || src[6] != 0 || src[7] != 0 {
		return ErrSketchCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[hllHeaderLen+hllRegCount:])
	if crc32.Checksum(src[:hllHeaderLen+hllRegCount], sketchCRCTable) != wantCRC {
		return ErrSketchCorrupt
	}
	for i := range hllRegCount {
		if src[hllHeaderLen+i] > 64 {
			return ErrSketchCorrupt
		}
	}
	copy(h.regs[:], src[hllHeaderLen:hllHeaderLen+hllRegCount])
	return nil
}

// DDSketch is a fixed 2 KiB (header + buckets) collapsing logarithmic
// relative-error quantile sketch (alpha=0.01) supporting positive values in
// [1e-9, 1e12], exact zero, and negative values via a symmetric bucket slab.
type DDSketch struct {
	count     uint64
	zeroCount uint64
	posCount  uint64
	negCount  uint64
	minVal    float64
	maxVal    float64
	posMinIdx int32
	negMinIdx int32
	posInit   bool
	negInit   bool
	pos       [ddPosBuckets]uint32
	neg       [ddNegBuckets]uint32
}

// SizeBytes returns the fixed sketch body footprint (2,048 bytes = 2 KiB).
func (d *DDSketch) SizeBytes() int { return ddTotalBytes }

// Count returns the total number of finite observations added to d.
func (d *DDSketch) Count() uint64 { return d.count }

// Reset clears all counts and buckets.
func (d *DDSketch) Reset() {
	*d = DDSketch{}
}

func ddBucketIndex(absVal float64) int32 {
	if absVal < ddMinMag {
		absVal = ddMinMag
	} else if absVal > ddMaxMag {
		absVal = ddMaxMag
	}
	return int32(math.Ceil(math.Log(absVal) * ddInvLogGamma))
}

func ddBucketValue(idx int32) float64 {
	// Midpoint representation yields worst-case relative error <= ddAlpha.
	return ddGammaMid * math.Exp(float64(idx)*ddLogGamma)
}

func ddAddToStore(buckets []uint32, minIdx *int32, init *bool, idx int32, delta uint32) {
	n := int32(len(buckets))
	if !*init {
		*minIdx = idx
		*init = true
		buckets[0] += delta
		return
	}
	if idx < *minIdx {
		// If the active high end still fits inside [idx, idx+n-1], shift down
		// losslessly; otherwise collapse the underflowing value into slot 0.
		hi, ok := ddHighestUsedIdx(buckets, *minIdx)
		if ok && hi-idx < n {
			shift := *minIdx - idx
			copy(buckets[shift:], buckets[:n-shift])
			clear(buckets[:shift])
			*minIdx = idx
			buckets[0] += delta
			return
		}
		buckets[0] += delta
		return
	}
	rel := idx - *minIdx
	if rel < n {
		buckets[rel] += delta
		return
	}
	// Try lowering wasted top slots before collapsing low buckets.
	shift := rel - (n - 1)
	if shift >= n {
		var total uint32
		for i := range buckets {
			total += buckets[i]
			buckets[i] = 0
		}
		buckets[0] = total
		*minIdx = idx - (n - 1)
		buckets[n-1] += delta
		return
	}
	var collapsed uint32
	for i := int32(0); i <= shift; i++ {
		collapsed += buckets[i]
	}
	buckets[0] = collapsed
	copy(buckets[1:], buckets[shift+1:])
	clear(buckets[n-shift:])
	*minIdx += shift
	buckets[n-1] += delta
}

func ddHighestUsedIdx(buckets []uint32, minIdx int32) (int32, bool) {
	for i := len(buckets) - 1; i >= 0; i-- {
		if buckets[i] != 0 {
			return minIdx + int32(i), true
		}
	}
	return 0, false
}

func ddLowestUsedIdx(buckets []uint32, minIdx int32) (int32, bool) {
	for i := range buckets {
		if buckets[i] != 0 {
			return minIdx + int32(i), true
		}
	}
	return 0, false
}

// Add records one finite observation v (NaN and +/-Inf are ignored).
func (d *DDSketch) Add(v float64) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return
	}
	if d.count == 0 {
		d.minVal, d.maxVal = v, v
	} else {
		if v < d.minVal {
			d.minVal = v
		}
		if v > d.maxVal {
			d.maxVal = v
		}
	}
	d.count++
	if v == 0 {
		d.zeroCount++
		return
	}
	if v > 0 {
		d.posCount++
		ddAddToStore(d.pos[:], &d.posMinIdx, &d.posInit, ddBucketIndex(v), 1)
		return
	}
	d.negCount++
	ddAddToStore(d.neg[:], &d.negMinIdx, &d.negInit, ddBucketIndex(-v), 1)
}

func ddMergeStore(dst []uint32, dstMin *int32, dstInit *bool, src []uint32, srcMin int32, srcInit bool) {
	if !srcInit {
		return
	}
	if !*dstInit {
		copy(dst, src)
		*dstMin = srcMin
		*dstInit = true
		return
	}
	n := int32(len(dst))
	// Align merged window strictly to actual occupied [min, max] bucket range
	// so empty high slots from initial observations never collapse valid lows.
	hiDst, okDstHi := ddHighestUsedIdx(dst, *dstMin)
	hiSrc, okSrcHi := ddHighestUsedIdx(src, srcMin)
	if !okSrcHi {
		return
	}
	if !okDstHi {
		copy(dst, src)
		*dstMin = srcMin
		return
	}
	loDst, _ := ddLowestUsedIdx(dst, *dstMin)
	loSrc, _ := ddLowestUsedIdx(src, srcMin)
	maxIdx := max(hiDst, hiSrc)
	minIdx := min(loDst, loSrc)
	newMin := max(minIdx, maxIdx-(n-1))
	var tmp [ddPosBuckets]uint32
	// Fast path when dst already covers src's high end.
	if newMin == *dstMin {
		for i := range n {
			c := src[i]
			if c == 0 {
				continue
			}
			idx := srcMin + i
			if idx <= newMin {
				dst[0] += c
			} else {
				dst[idx-newMin] += c
			}
		}
		return
	}
	for i := range n {
		if c := dst[i]; c != 0 {
			idx := *dstMin + i
			if idx <= newMin {
				tmp[0] += c
			} else {
				tmp[idx-newMin] += c
			}
		}
	}
	for i := range n {
		if c := src[i]; c != 0 {
			idx := srcMin + i
			if idx <= newMin {
				tmp[0] += c
			} else {
				tmp[idx-newMin] += c
			}
		}
	}
	copy(dst, tmp[:n])
	*dstMin = newMin
}

// Merge folds other into d (exact for uncollapsed buckets; lowest tail folds
// deterministically into bucket 0 when dynamic ranges exceed the 2 KiB cap).
func (d *DDSketch) Merge(other *DDSketch) {
	if other == nil || other.count == 0 {
		return
	}
	if d.count == 0 {
		*d = *other
		return
	}
	if other.minVal < d.minVal {
		d.minVal = other.minVal
	}
	if other.maxVal > d.maxVal {
		d.maxVal = other.maxVal
	}
	d.count += other.count
	d.zeroCount += other.zeroCount
	d.posCount += other.posCount
	d.negCount += other.negCount
	ddMergeStore(d.pos[:], &d.posMinIdx, &d.posInit, other.pos[:], other.posMinIdx, other.posInit)
	ddMergeStore(d.neg[:], &d.negMinIdx, &d.negInit, other.neg[:], other.negMinIdx, other.negInit)
}

// Quantile returns the estimated value at quantile q in [0, 1] and ok=true,
// or (0, false) if the sketch is empty or q is out of range.
func (d *DDSketch) Quantile(q float64) (float64, bool) {
	if d.count == 0 || math.IsNaN(q) || q < 0 || q > 1 {
		return 0, false
	}
	if q == 0 {
		return d.minVal, true
	}
	if q == 1 {
		return d.maxVal, true
	}
	rank := uint64(math.Ceil(q * float64(d.count)))
	if rank == 0 {
		rank = 1
	}
	var seen uint64
	// Negative magnitudes run from largest |v| (most negative) to smallest |v|.
	if d.negInit {
		for i := ddNegBuckets - 1; i >= 0; i-- {
			c := uint64(d.neg[i])
			if c == 0 {
				continue
			}
			seen += c
			if seen >= rank {
				v := -ddBucketValue(d.negMinIdx + int32(i))
				return clampFloat(v, d.minVal, d.maxVal), true
			}
		}
	}
	if d.zeroCount > 0 {
		seen += d.zeroCount
		if seen >= rank {
			return 0, true
		}
	}
	if d.posInit {
		for i := range ddPosBuckets {
			c := uint64(d.pos[i])
			if c == 0 {
				continue
			}
			seen += c
			if seen >= rank {
				v := ddBucketValue(d.posMinIdx + int32(i))
				return clampFloat(v, d.minVal, d.maxVal), true
			}
		}
	}
	return d.maxVal, true
}

func clampFloat(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// MarshalInto appends a fail-closed Castagnoli CRC32C DDS1 frame to dst.
func (d *DDSketch) MarshalInto(dst []byte) []byte {
	start := len(dst)
	if cap(dst)-start < ddWireLen {
		grown := make([]byte, start+ddWireLen)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+ddWireLen]
	}
	out := dst[start : start+ddWireLen]
	out[0], out[1], out[2], out[3] = ddMagic0, ddMagic1, ddMagic2, ddMagic3
	out[4] = ddVersion
	var flags uint8
	if d.posInit {
		flags |= 1 << 0
	}
	if d.negInit {
		flags |= 1 << 1
	}
	out[5] = flags
	out[6], out[7] = 0, 0
	binary.LittleEndian.PutUint64(out[8:], d.count)
	binary.LittleEndian.PutUint64(out[16:], d.zeroCount)
	binary.LittleEndian.PutUint64(out[24:], d.posCount)
	binary.LittleEndian.PutUint64(out[32:], d.negCount)
	binary.LittleEndian.PutUint64(out[40:], math.Float64bits(d.minVal))
	binary.LittleEndian.PutUint64(out[48:], math.Float64bits(d.maxVal))
	binary.LittleEndian.PutUint32(out[56:], uint32(d.posMinIdx))
	binary.LittleEndian.PutUint32(out[60:], uint32(d.negMinIdx))
	off := ddHeaderLen
	for i := range ddPosBuckets {
		binary.LittleEndian.PutUint32(out[off:], d.pos[i])
		off += 4
	}
	for i := range ddNegBuckets {
		binary.LittleEndian.PutUint32(out[off:], d.neg[i])
		off += 4
	}
	crc := crc32.Checksum(out[:off], sketchCRCTable)
	binary.LittleEndian.PutUint32(out[off:], crc)
	return dst
}

// UnmarshalFrom validates and loads a DDS1 frame into d.
func (d *DDSketch) UnmarshalFrom(src []byte) error {
	if len(src) != ddWireLen {
		return ErrSketchCorrupt
	}
	if src[0] != ddMagic0 || src[1] != ddMagic1 || src[2] != ddMagic2 || src[3] != ddMagic3 {
		return ErrSketchCorrupt
	}
	if src[4] != ddVersion || src[5]&^0x03 != 0 || src[6] != 0 || src[7] != 0 {
		return ErrSketchCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[ddHeaderLen+ddBodyLen:])
	if crc32.Checksum(src[:ddHeaderLen+ddBodyLen], sketchCRCTable) != wantCRC {
		return ErrSketchCorrupt
	}
	count := binary.LittleEndian.Uint64(src[8:])
	zeroCount := binary.LittleEndian.Uint64(src[16:])
	posCount := binary.LittleEndian.Uint64(src[24:])
	negCount := binary.LittleEndian.Uint64(src[32:])
	if zeroCount+posCount+negCount != count {
		return ErrSketchCorrupt
	}
	minVal := math.Float64frombits(binary.LittleEndian.Uint64(src[40:]))
	maxVal := math.Float64frombits(binary.LittleEndian.Uint64(src[48:]))
	if count > 0 && (math.IsNaN(minVal) || math.IsNaN(maxVal) || minVal > maxVal) {
		return ErrSketchCorrupt
	}
	posMin := int32(binary.LittleEndian.Uint32(src[56:]))
	negMin := int32(binary.LittleEndian.Uint32(src[60:]))
	off := ddHeaderLen
	var posSum, negSum uint64
	for i := range ddPosBuckets {
		c := binary.LittleEndian.Uint32(src[off:])
		d.pos[i] = c
		posSum += uint64(c)
		off += 4
	}
	for i := range ddNegBuckets {
		c := binary.LittleEndian.Uint32(src[off:])
		d.neg[i] = c
		negSum += uint64(c)
		off += 4
	}
	if posSum != posCount || negSum != negCount {
		return ErrSketchCorrupt
	}
	d.count = count
	d.zeroCount = zeroCount
	d.posCount = posCount
	d.negCount = negCount
	d.minVal = minVal
	d.maxVal = maxVal
	d.posMinIdx = posMin
	d.negMinIdx = negMin
	d.posInit = src[5]&(1<<0) != 0
	d.negInit = src[5]&(1<<1) != 0
	return nil
}

func sketchMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
