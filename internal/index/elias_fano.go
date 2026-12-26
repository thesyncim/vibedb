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
	efMagic0 = 'E'
	efMagic1 = 'F'
	efMagic2 = '0'
	efMagic3 = '1'

	efVersion = 1
	efHdrLen  = 64

	efSelStep       = 256
	efSelLongFlag   = uint32(1 << 31)
	efSelLongMask   = efSelLongFlag - 1
	efSelLongThresh = 1 << 14

	efLinearBucketLimit = 16
	efCRC32CLen         = 4
)

var (
	efCRC32CTable = crc32c.Table

	errEFUnsorted   = errors.New("index: elias-fano input must be non-decreasing")
	errEFTooLarge   = errors.New("index: elias-fano upper bitmap exceeds 31-bit directory limit")
	errEFTruncated  = errors.New("index: elias-fano data truncated")
	errEFMagic      = errors.New("index: elias-fano bad magic")
	errEFVersion    = errors.New("index: elias-fano unsupported version")
	errEFFlags      = errors.New("index: elias-fano invalid header flags")
	errEFChecksum   = errors.New("index: elias-fano crc32c mismatch")
	errEFCorrupt    = errors.New("index: elias-fano corrupt payload")
	errEFBufferFull = errors.New("index: elias-fano buffer too small")
)

// EliasFano stores a non-decreasing sequence of uint64 values in near
// information-theoretic space (~2 + floor(log2(universe/n)) bits/item) with
// O(1) random access (At) and O(1) predecessor/successor lookup (NextGEQ).
//
// All backing slices are flat and pointer-free for minimal GC overhead. Once
// built or unmarshaled, an EliasFano value is immutable and safe for concurrent
// read-only queries with zero allocations.
type EliasFano struct {
	n         uint64
	base      uint64
	last      uint64
	maxHi     uint64
	upperBits uint64
	lowMask   uint64
	lowBits   uint8

	lower     []uint64
	upper     []uint64
	sel1Super []uint32
	sel1Long  []uint64
	sel0Super []uint32
	sel0Long  []uint64
}

// BuildEliasFano constructs a succinct Elias-Fano sequence from a
// non-decreasing slice of uint64 values.
func BuildEliasFano(vals []uint64) (*EliasFano, error) {
	ef := &EliasFano{}
	if err := ef.BuildInto(vals); err != nil {
		return nil, err
	}
	return ef, nil
}

// BuildInto rebuilds ef in place from a non-decreasing slice of uint64 values,
// reusing ef's backing slices when capacity permits.
func (ef *EliasFano) BuildInto(vals []uint64) error {
	n := uint64(len(vals))
	if n == 0 {
		ef.reset()
		return nil
	}
	base := vals[0]
	prev := base
	for i := 1; i < len(vals); i++ {
		v := vals[i]
		if v < prev {
			return errEFUnsorted
		}
		prev = v
	}
	last := prev
	universe := last - base
	lowBits := efOptimalLowBits(universe, n)
	maxHi := universe >> lowBits

	// Check upperBits = n + maxHi + 1 (trailing sentinel 0) fits in 31-bit directory.
	if maxHi >= uint64(efSelLongFlag) || n >= uint64(efSelLongFlag) || n+maxHi+1 >= uint64(efSelLongFlag) {
		return errEFTooLarge
	}
	upperBits := n + maxHi + 1

	lowWords := efLowWordCount(n, lowBits)
	upperWords := (upperBits + 63) >> 6

	ef.n = n
	ef.base = base
	ef.last = last
	ef.maxHi = maxHi
	ef.upperBits = upperBits
	ef.lowBits = lowBits
	if lowBits == 0 {
		ef.lowMask = 0
	} else {
		ef.lowMask = (uint64(1) << lowBits) - 1
	}

	ef.lower = reuseClearU64(ef.lower, int(lowWords))
	ef.upper = reuseClearU64(ef.upper, int(upperWords))

	mask := ef.lowMask
	lb := uint64(lowBits)
	if lb == 0 {
		for i := uint64(0); i < n; i++ {
			hi := vals[i] - base
			pos := hi + i
			ef.upper[pos>>6] |= uint64(1) << (pos & 63)
		}
	} else {
		lower := ef.lower
		upper := ef.upper
		var bitPos uint64
		for i := uint64(0); i < n; i++ {
			d := vals[i] - base
			lo := d & mask
			hi := d >> lb
			wIdx := bitPos >> 6
			wOff := bitPos & 63
			lower[wIdx] |= lo << wOff
			if wOff+lb > 64 {
				lower[wIdx+1] |= lo >> (64 - wOff)
			}
			bitPos += lb

			pos := hi + i
			upper[pos>>6] |= uint64(1) << (pos & 63)
		}
	}

	ef.buildSelectDirectories()
	return nil
}

func (ef *EliasFano) reset() {
	ef.n = 0
	ef.base = 0
	ef.last = 0
	ef.maxHi = 0
	ef.upperBits = 0
	ef.lowMask = 0
	ef.lowBits = 0
	ef.lower = ef.lower[:0]
	ef.upper = ef.upper[:0]
	ef.sel1Super = ef.sel1Super[:0]
	ef.sel1Long = ef.sel1Long[:0]
	ef.sel0Super = ef.sel0Super[:0]
	ef.sel0Long = ef.sel0Long[:0]
}

// efOptimalLowBits returns floor(log2(universe/n)), clamped to [0, 63].
func efOptimalLowBits(universe, n uint64) uint8 {
	if n == 0 || universe < n {
		return 0
	}
	q := universe / n
	lb := bits.Len64(q) - 1
	if lb > 63 {
		lb = 63
	}
	return uint8(lb)
}

func efLowWordCount(n uint64, lowBits uint8) uint64 {
	if n == 0 || lowBits == 0 {
		return 0
	}
	// Overflow-safe ceil(n * lowBits / 64).
	lb := uint64(lowBits)
	hi, lo := bits.Mul64(n, lb)
	if hi != 0 {
		return math.MaxUint64
	}
	if lo > math.MaxUint64-63 {
		return math.MaxUint64
	}
	return (lo + 63) >> 6
}

func reuseSlice[T any](buf []T, n int) []T {
	if cap(buf) < n {
		return make([]T, n)
	}
	return buf[:n]
}

func reuseClearU64(buf []uint64, n int) []uint64 {
	if cap(buf) < n {
		return make([]uint64, n)
	}
	buf = buf[:n]
	clear(buf)
	return buf
}

func reuseClearU32(buf []uint32, n int) []uint32 {
	if cap(buf) < n {
		return make([]uint32, n)
	}
	buf = buf[:n]
	clear(buf)
	return buf
}

func (ef *EliasFano) buildSelectDirectories() {
	numZeros := ef.maxHi + 1 // includes trailing sentinel 0 at upperBits-1
	nSel1 := int((ef.n + efSelStep - 1) / efSelStep)
	nSel0 := int((numZeros + efSelStep - 1) / efSelStep)

	ef.sel1Super = reuseClearU32(ef.sel1Super, nSel1)
	ef.sel1Long = ef.sel1Long[:0]
	ef.sel0Super = reuseClearU32(ef.sel0Super, nSel0)
	ef.sel0Long = ef.sel0Long[:0]

	ef.sel1Super, ef.sel1Long = buildSelectDir(ef.upper, ef.upperBits, ef.n, false, ef.sel1Super, ef.sel1Long)
	ef.sel0Super, ef.sel0Long = buildSelectDir(ef.upper, ef.upperBits, numZeros, true, ef.sel0Super, ef.sel0Long)
}

func buildSelectDir(upper []uint64, upperBits, totalTargets uint64, zeros bool, super []uint32, longTab []uint64) ([]uint32, []uint64) {
	if totalTargets == 0 {
		return super[:0], longTab[:0]
	}
	// First pass: record start position of each superblock of efSelStep targets.
	var seen uint64
	var superIdx int
	for wi, raw := range upper {
		w := raw
		if zeros {
			w = ^raw
			if uint64(wi+1)*64 > upperBits {
				rem := upperBits & 63
				w &= (uint64(1) << rem) - 1
			}
		}
		if w == 0 {
			continue
		}
		basePos := uint64(wi) << 6
		cnt := uint64(bits.OnesCount64(w))
		for seen+cnt > uint64(superIdx)*efSelStep {
			target := uint64(superIdx) * efSelStep
			bit := select64(w, int(target-seen))
			super[superIdx] = uint32(basePos + uint64(bit))
			superIdx++
			if superIdx >= len(super) {
				goto donePass1
			}
		}
		seen += cnt
	}
donePass1:

	// Second pass: for any superblock spanning > efSelLongThresh bits,
	// materialize exact bit positions for O(1) worst-case lookups.
	for s := 0; s < len(super); s++ {
		startPos := uint64(super[s])
		var endPos uint64
		if s+1 < len(super) {
			nextRaw := super[s+1]
			if nextRaw&efSelLongFlag != 0 {
				endPos = longTab[nextRaw&efSelLongMask]
			} else {
				endPos = uint64(nextRaw)
			}
		} else {
			endPos = upperBits
		}
		if endPos-startPos <= efSelLongThresh {
			continue
		}
		longCount := uint64(efSelStep)
		if s == len(super)-1 {
			longCount = totalTargets - uint64(s)*efSelStep
		}
		longBase := len(longTab)
		if uint64(longBase) >= uint64(efSelLongFlag) {
			break
		}
		longTab = appendExactPositions(upper, upperBits, startPos, longCount, zeros, longTab)
		super[s] = efSelLongFlag | uint32(longBase)
	}
	return super, longTab
}

func appendExactPositions(upper []uint64, upperBits, startPos, count uint64, zeros bool, dst []uint64) []uint64 {
	if count == 0 {
		return dst
	}
	wi := int(startPos >> 6)
	off := startPos & 63
	var rem uint64
	for rem < count && wi < len(upper) {
		w := upper[wi]
		if zeros {
			w = ^w
			if uint64(wi+1)*64 > upperBits {
				valid := upperBits & 63
				w &= (uint64(1) << valid) - 1
			}
		}
		if off != 0 {
			w &^= (uint64(1) << off) - 1
			off = 0
		}
		basePos := uint64(wi) << 6
		for w != 0 && rem < count {
			tz := bits.TrailingZeros64(w)
			dst = append(dst, basePos+uint64(tz))
			w &= w - 1
			rem++
		}
		wi++
	}
	return dst
}

// Len returns the number of elements stored in ef.
func (ef *EliasFano) Len() int {
	return int(ef.n)
}

// Min returns the smallest element (index 0) and true, or (0, false) if empty.
func (ef *EliasFano) Min() (uint64, bool) {
	if ef.n == 0 {
		return 0, false
	}
	return ef.base, true
}

// Max returns the largest element (index n-1) and true, or (0, false) if empty.
func (ef *EliasFano) Max() (uint64, bool) {
	if ef.n == 0 {
		return 0, false
	}
	return ef.last, true
}

// SizeBytes returns the in-memory footprint of ef's packed data and select
// directories in bytes.
func (ef *EliasFano) SizeBytes() int {
	return (len(ef.lower)+len(ef.upper)+len(ef.sel1Long)+len(ef.sel0Long))*8 +
		(len(ef.sel1Super)+len(ef.sel0Super))*4
}

// BitsPerItem returns the average in-memory storage cost per element in bits,
// including select directories.
func (ef *EliasFano) BitsPerItem() float64 {
	if ef.n == 0 {
		return 0
	}
	return float64(ef.SizeBytes()*8) / float64(ef.n)
}

// SerializedSize returns the exact byte length produced by MarshalInto.
func (ef *EliasFano) SerializedSize() int {
	return efHdrLen + ef.SizeBytes() + efCRC32CLen
}

// At returns the i-th element (0-indexed) in O(1) time with zero allocations.
// It panics if i is out of range [0, ef.Len()).
func (ef *EliasFano) At(i int) uint64 {
	idx := uint64(i)
	if idx >= ef.n {
		panic("index: elias-fano index out of range")
	}
	pos := ef.select1(idx)
	hi := pos - idx
	return ef.base + (hi << ef.lowBits) + ef.getLow(idx)
}

// NextGEQ returns the smallest index i such that At(i) >= x, together with
// At(i) and ok=true. If all elements are < x (or ef is empty), it returns
// (ef.Len(), 0, false). Runs in O(1) expected time with zero allocations.
func (ef *EliasFano) NextGEQ(x uint64) (idx int, val uint64, ok bool) {
	n := ef.n
	if n == 0 || x > ef.last {
		return int(n), 0, false
	}
	if x <= ef.base {
		return 0, ef.base, true
	}

	delta := x - ef.base
	targetHi := delta >> ef.lowBits
	targetLo := delta & ef.lowMask

	var pos uint64
	var i uint64
	if targetHi == 0 {
		pos = 0
		i = 0
	} else {
		// Position of the (targetHi-1)-th zero bit finishes bucket targetHi-1.
		zPos := ef.select0(targetHi - 1)
		// Number of 1-bits strictly before zPos equals zPos - (targetHi - 1).
		i = zPos - (targetHi - 1)
		pos = zPos + 1
	}

	// Find the first 1-bit at or after pos.
	wi := int(pos >> 6)
	off := pos & 63
	w := ef.upper[wi] >> off
	if w != 0 {
		pos += uint64(bits.TrailingZeros64(w))
	} else {
		wi++
		for ef.upper[wi] == 0 {
			wi++
		}
		pos = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
	}

	curHi := pos - i
	if curHi > targetHi {
		v := ef.base + (curHi << ef.lowBits) + ef.getLow(i)
		return int(i), v, true
	}

	// curHi == targetHi: advance through bucket targetHi until lo >= targetLo.
	if ef.lowBits == 0 {
		return int(i), ef.base + (curHi << ef.lowBits), true
	}
	lo := ef.getLow(i)
	if lo >= targetLo {
		return int(i), ef.base + (curHi << ef.lowBits) + lo, true
	}

	// Fast linear scan for small buckets before falling back to binary search.
	step := 0
	curPos := pos + 1
	curIdx := i + 1
	wi = int(curPos >> 6)
	off = curPos & 63
	w = ef.upper[wi] >> off
	remBits := 64 - off
	for curIdx < n && step < efLinearBucketLimit {
		if remBits == 0 {
			wi++
			w = ef.upper[wi]
			remBits = 64
		}
		if w&1 == 0 {
			// End of bucket targetHi; next 1-bit has curHi > targetHi.
			nextPos := curPos
			if w != 0 {
				nextPos += uint64(bits.TrailingZeros64(w))
			} else {
				wi++
				for ef.upper[wi] == 0 {
					wi++
				}
				nextPos = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
			}
			nextHi := nextPos - curIdx
			return int(curIdx), ef.base + (nextHi << ef.lowBits) + ef.getLow(curIdx), true
		}
		lo = ef.getLow(curIdx)
		if lo >= targetLo {
			return int(curIdx), ef.base + (targetHi << ef.lowBits) + lo, true
		}
		w >>= 1
		remBits--
		curPos++
		curIdx++
		step++
	}

	// Large bucket: jump directly to bucket end via select0(targetHi) and binary search.
	endPos := ef.select0(targetHi)
	bucketEnd := endPos - targetHi
	l := curIdx
	r := bucketEnd
	for l < r {
		m := l + ((r - l) >> 1)
		if ef.getLow(m) < targetLo {
			l = m + 1
		} else {
			r = m
		}
	}
	if l < bucketEnd {
		return int(l), ef.base + (targetHi << ef.lowBits) + ef.getLow(l), true
	}
	if bucketEnd >= n {
		return int(n), 0, false
	}
	// First element in the next non-empty bucket after endPos.
	nextPos := endPos + 1
	wi = int(nextPos >> 6)
	off = nextPos & 63
	w = ef.upper[wi] >> off
	if w != 0 {
		nextPos += uint64(bits.TrailingZeros64(w))
	} else {
		wi++
		for ef.upper[wi] == 0 {
			wi++
		}
		nextPos = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
	}
	nextHi := nextPos - bucketEnd
	return int(bucketEnd), ef.base + (nextHi << ef.lowBits) + ef.getLow(bucketEnd), true
}

func (ef *EliasFano) getLow(i uint64) uint64 {
	lb := uint64(ef.lowBits)
	if lb == 0 {
		return 0
	}
	bitPos := i * lb
	wIdx := bitPos >> 6
	wOff := bitPos & 63
	v := ef.lower[wIdx] >> wOff
	if wOff+lb > 64 {
		v |= ef.lower[wIdx+1] << (64 - wOff)
	}
	return v & ef.lowMask
}

func (ef *EliasFano) select1(rank uint64) uint64 {
	s := int(rank / efSelStep)
	rem := int(rank % efSelStep)
	raw := ef.sel1Super[s]
	if raw&efSelLongFlag != 0 {
		return ef.sel1Long[int(raw&efSelLongMask)+rem]
	}
	if rem == 0 {
		return uint64(raw)
	}

	// Bidirectional scan inside the 256-bit superblock cuts average word scans in half.
	if rem >= efSelStep/2 && s+1 < len(ef.sel1Super) {
		var endPos uint64
		nextRaw := ef.sel1Super[s+1]
		if nextRaw&efSelLongFlag != 0 {
			endPos = ef.sel1Long[nextRaw&efSelLongMask]
		} else {
			endPos = uint64(nextRaw)
		}
		needBack := efSelStep - rem // >= 1
		return selectBack1(ef.upper, endPos, needBack)
	}

	return selectFwd1(ef.upper, uint64(raw), rem)
}

func (ef *EliasFano) select0(rank uint64) uint64 {
	s := int(rank / efSelStep)
	rem := int(rank % efSelStep)
	raw := ef.sel0Super[s]
	if raw&efSelLongFlag != 0 {
		return ef.sel0Long[int(raw&efSelLongMask)+rem]
	}
	if rem == 0 {
		return uint64(raw)
	}

	if rem >= efSelStep/2 && s+1 < len(ef.sel0Super) {
		var endPos uint64
		nextRaw := ef.sel0Super[s+1]
		if nextRaw&efSelLongFlag != 0 {
			endPos = ef.sel0Long[nextRaw&efSelLongMask]
		} else {
			endPos = uint64(nextRaw)
		}
		needBack := efSelStep - rem
		return selectBack0(ef.upper, endPos, needBack)
	}

	return selectFwd0(ef.upper, uint64(raw), rem)
}

func selectFwd1(upper []uint64, startPos uint64, rem int) uint64 {
	wi := int(startPos >> 6)
	off := startPos & 63
	w := upper[wi] &^ ((uint64(1) << off) - 1)
	for {
		c := bits.OnesCount64(w)
		if rem < c {
			return (uint64(wi) << 6) + uint64(select64(w, rem))
		}
		rem -= c
		wi++
		w = upper[wi]
	}
}

func selectBack1(upper []uint64, endPos uint64, needBack int) uint64 {
	// Strictly before endPos.
	p := endPos - 1
	wi := int(p >> 6)
	off := p & 63
	var w uint64
	if off == 63 {
		w = upper[wi]
	} else {
		w = upper[wi] & ((uint64(1) << (off + 1)) - 1)
	}
	for {
		c := bits.OnesCount64(w)
		if needBack <= c {
			return (uint64(wi) << 6) + uint64(select64(w, c-needBack))
		}
		needBack -= c
		wi--
		w = upper[wi]
	}
}

func selectFwd0(upper []uint64, startPos uint64, rem int) uint64 {
	wi := int(startPos >> 6)
	off := startPos & 63
	w := (^upper[wi]) &^ ((uint64(1) << off) - 1)
	for {
		c := bits.OnesCount64(w)
		if rem < c {
			return (uint64(wi) << 6) + uint64(select64(w, rem))
		}
		rem -= c
		wi++
		w = ^upper[wi]
	}
}

func selectBack0(upper []uint64, endPos uint64, needBack int) uint64 {
	p := endPos - 1
	wi := int(p >> 6)
	off := p & 63
	var w uint64
	if off == 63 {
		w = ^upper[wi]
	} else {
		w = (^upper[wi]) & ((uint64(1) << (off + 1)) - 1)
	}
	for {
		c := bits.OnesCount64(w)
		if needBack <= c {
			return (uint64(wi) << 6) + uint64(select64(w, c-needBack))
		}
		needBack -= c
		wi--
		w = ^upper[wi]
	}
}

// select64 returns the 0-indexed position of the k-th set bit in x
// (0 <= k < bits.OnesCount64(x)) using branchless SWAR byte prefix sums.
func select64(x uint64, k int) int {
	const (
		onesStep8 = 0x0101010101010101
		msbsStep8 = 0x8080808080808080
	)
	s := x - ((x >> 1) & 0x5555555555555555)
	s = (s & 0x3333333333333333) + ((s >> 2) & 0x3333333333333333)
	s = (s + (s >> 4)) & 0x0f0f0f0f0f0f0f0f
	s *= onesStep8

	// Each byte of s is in [0..64]; k+1 is in [1..64].
	// (s_j | 0x80) - (k+1) has bit 7 set iff s_j > k, with no cross-byte borrow.
	b := uint64(k+1) * onesStep8
	place := bits.TrailingZeros64(((s|msbsStep8)-b)&msbsStep8) &^ 7
	if place != 0 {
		k -= int((s >> (place - 8)) & 0xff)
	}

	b8 := byte(x >> place)
	shift := 0
	lc := bits.OnesCount8(b8 & 0x0f)
	if k >= lc {
		k -= lc
		b8 >>= 4
		shift = 4
	}
	c2 := bits.OnesCount8(b8 & 0x03)
	if k >= c2 {
		k -= c2
		b8 >>= 2
		shift += 2
	}
	if k >= int(b8&1) {
		shift++
	}
	return place + shift
}

// IntersectInto computes the sorted unique intersection of lists, appending
// matching values to dst[:0] and returning the result. Zero allocations occur
// when dst has sufficient capacity and len(lists) <= 8.
func IntersectInto(dst []uint64, lists []*EliasFano) []uint64 {
	out := dst[:0]
	k := len(lists)
	if k == 0 {
		return out
	}
	for _, ef := range lists {
		if ef == nil || ef.n == 0 {
			return out
		}
	}
	if k == 1 {
		return lists[0].appendAll(out)
	}

	// Copy and sort lists by length ascending without heap allocation for k <= 8.
	var stackOrder [8]*EliasFano
	var order []*EliasFano
	if k <= len(stackOrder) {
		order = stackOrder[:k]
	} else {
		order = make([]*EliasFano, k)
	}
	copy(order, lists)
	for i := 1; i < k; i++ {
		cur := order[i]
		j := i - 1
		for j >= 0 && order[j].n > cur.n {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = cur
	}

	// Compute tight common value range [loBound, hiBound].
	loBound := order[0].base
	hiBound := order[0].last
	for i := 1; i < k; i++ {
		if order[i].base > loBound {
			loBound = order[i].base
		}
		if order[i].last < hiBound {
			hiBound = order[i].last
		}
	}
	if loBound > hiBound {
		return out
	}

	if k == 2 {
		return intersect2(out, order[0], order[1], loBound, hiBound)
	}
	if k == 3 {
		return intersect3(out, order[0], order[1], order[2], loBound, hiBound)
	}
	return intersectN(out, order, loBound, hiBound)
}

func (ef *EliasFano) appendAll(dst []uint64) []uint64 {
	if ef.n == 0 {
		return dst
	}
	var i uint64
	base := ef.base
	lb := ef.lowBits
	for wi, raw := range ef.upper {
		w := raw
		basePos := uint64(wi) << 6
		for w != 0 && i < ef.n {
			tz := bits.TrailingZeros64(w)
			hi := basePos + uint64(tz) - i
			dst = append(dst, base+(hi<<lb)+ef.getLow(i))
			w &= w - 1
			i++
		}
		if i >= ef.n {
			break
		}
	}
	return dst
}

// efCursor tracks position inside an EliasFano sequence on the stack so
// sequential driver steps and monotone nearby seeks stay within the current
// upper-bitmap word instead of re-querying the select0 directory.
type efCursor struct {
	ef  *EliasFano
	idx uint64
	pos uint64
	hi  uint64
	val uint64
	ok  bool
}

func newEFCursor(ef *EliasFano) efCursor {
	c := efCursor{ef: ef}
	if ef.n == 0 {
		return c
	}
	wi := 0
	for ef.upper[wi] == 0 {
		wi++
	}
	pos := (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
	c.idx = 0
	c.pos = pos
	c.hi = pos
	c.val = ef.base + (pos << ef.lowBits) + ef.getLow(0)
	c.ok = true
	return c
}

// next advances the cursor by exactly one element using the upper bitmap.
func (c *efCursor) next() {
	ef := c.ef
	ni := c.idx + 1
	if ni >= ef.n {
		c.idx = ef.n
		c.ok = false
		return
	}
	np := c.pos + 1
	wi := int(np >> 6)
	off := np & 63
	w := ef.upper[wi] >> off
	if w != 0 {
		np += uint64(bits.TrailingZeros64(w))
	} else {
		wi++
		for ef.upper[wi] == 0 {
			wi++
		}
		np = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
	}
	hi := np - ni
	c.idx = ni
	c.pos = np
	c.hi = hi
	c.val = ef.base + (hi << ef.lowBits) + ef.getLow(ni)
}

// seekGEQ advances the cursor to the first element >= target. When target is
// within a few upper-bitmap words of the current position, it scans directly
// in-word without touching sel0Super; otherwise it jumps via O(1) NextGEQ.
func (c *efCursor) seekGEQ(target uint64) bool {
	if !c.ok {
		return false
	}
	if target <= c.val {
		return true
	}
	ef := c.ef
	if target > ef.last {
		c.idx = ef.n
		c.ok = false
		return false
	}

	delta := target - ef.base
	targetHi := delta >> ef.lowBits
	// Fast path: advance within the same or next few upper-bitmap words
	// (avoids sel0Super lookup and select64 during monotone intersections).
	if targetHi >= c.hi && targetHi-c.hi <= 32 {
		// Still in the current bucket?
		if targetHi == c.hi {
			targetLo := delta & ef.lowMask
			ni := c.idx
			np := c.pos
			for {
				ni++
				if ni >= ef.n {
					c.idx = ef.n
					c.ok = false
					return false
				}
				np++
				if (ef.upper[np>>6] & (uint64(1) << (np & 63))) == 0 {
					// Bucket ended; find next 1-bit.
					wi := int(np >> 6)
					off := np & 63
					w := ef.upper[wi] >> off
					if w != 0 {
						np += uint64(bits.TrailingZeros64(w))
					} else {
						wi++
						for ef.upper[wi] == 0 {
							wi++
						}
						np = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
					}
					hi := np - ni
					c.idx = ni
					c.pos = np
					c.hi = hi
					c.val = ef.base + (hi << ef.lowBits) + ef.getLow(ni)
					return true
				}
				lo := ef.getLow(ni)
				if lo >= targetLo {
					c.idx = ni
					c.pos = np
					c.val = ef.base + (targetHi << ef.lowBits) + lo
					return true
				}
			}
		}

		// Target bucket is 1..32 zeros ahead: step word-by-word counting 0s and 1s.
		needZeros := targetHi - c.hi
		wi := int((c.pos + 1) >> 6)
		off := (c.pos + 1) & 63
		// Invert bits to locate 0-bits (bucket boundaries).
		w0 := (^ef.upper[wi]) &^ ((uint64(1) << off) - 1)
		idx := c.idx + 1
		pos := c.pos + 1
		for {
			zc := uint64(bits.OnesCount64(w0))
			if needZeros <= zc {
				zBit := select64(w0, int(needZeros-1))
				zPos := (uint64(wi) << 6) + uint64(zBit)
				// Count 1-bits strictly between pos and zPos.
				consumed := zPos - pos // total bits strictly between pos and zPos
				onesBefore := consumed - (needZeros - 1)
				idx += onesBefore
				pos = zPos + 1
				break
			}
			// Consume rest of word.
			needZeros -= zc
			bitsInWord := uint64(64) - (pos & 63)
			idx += bitsInWord - zc
			wi++
			pos = uint64(wi) << 6
			w0 = ^ef.upper[wi]
		}
		// Find first 1-bit at or after pos.
		wi = int(pos >> 6)
		off = pos & 63
		w1 := ef.upper[wi] >> off
		if w1 != 0 {
			pos += uint64(bits.TrailingZeros64(w1))
		} else {
			wi++
			for ef.upper[wi] == 0 {
				wi++
			}
			pos = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
		}
		hi := pos - idx
		c.idx = idx
		c.pos = pos
		c.hi = hi
		c.val = ef.base + (hi << ef.lowBits) + ef.getLow(idx)
		if c.val >= target {
			return true
		}
		// Landed in targetHi with lo < targetLo: scan forward in the same bucket.
		targetLo := delta & ef.lowMask
		for {
			idx++
			if idx >= ef.n {
				c.idx = ef.n
				c.ok = false
				return false
			}
			pos++
			if (ef.upper[pos>>6] & (uint64(1) << (pos & 63))) == 0 {
				wi = int(pos >> 6)
				off = pos & 63
				w1 = ef.upper[wi] >> off
				if w1 != 0 {
					pos += uint64(bits.TrailingZeros64(w1))
				} else {
					wi++
					for ef.upper[wi] == 0 {
						wi++
					}
					pos = (uint64(wi) << 6) + uint64(bits.TrailingZeros64(ef.upper[wi]))
				}
				hi = pos - idx
				c.idx = idx
				c.pos = pos
				c.hi = hi
				c.val = ef.base + (hi << ef.lowBits) + ef.getLow(idx)
				return true
			}
			lo := ef.getLow(idx)
			if lo >= targetLo {
				c.idx = idx
				c.pos = pos
				c.val = ef.base + (targetHi << ef.lowBits) + lo
				return true
			}
		}
	}

	idx, v, ok := ef.NextGEQ(target)
	if !ok {
		c.idx = ef.n
		c.ok = false
		return false
	}
	c.idx = uint64(idx)
	c.hi = (v - ef.base) >> ef.lowBits
	c.pos = c.hi + c.idx
	c.val = v
	return true
}

func intersect2(dst []uint64, a, b *EliasFano, loBound, hiBound uint64) []uint64 {
	ca := newEFCursor(a)
	cb := newEFCursor(b)
	if !ca.seekGEQ(loBound) {
		return dst
	}
	for ca.ok && ca.val <= hiBound {
		cand := ca.val
		if !cb.seekGEQ(cand) || cb.val > hiBound {
			break
		}
		if cb.val == cand {
			dst = append(dst, cand)
			if cand == hiBound {
				break
			}
			ca.next()
			for ca.ok && ca.val == cand {
				ca.next()
			}
		} else {
			ca.seekGEQ(cb.val)
		}
	}
	return dst
}

func intersect3(dst []uint64, a, b, c *EliasFano, loBound, hiBound uint64) []uint64 {
	ca := newEFCursor(a)
	cb := newEFCursor(b)
	cc := newEFCursor(c)
	if !ca.seekGEQ(loBound) {
		return dst
	}
	for ca.ok && ca.val <= hiBound {
		cand := ca.val
		if !cb.seekGEQ(cand) || cb.val > hiBound {
			break
		}
		if cb.val != cand {
			ca.seekGEQ(cb.val)
			continue
		}
		if !cc.seekGEQ(cand) || cc.val > hiBound {
			break
		}
		if cc.val != cand {
			ca.seekGEQ(cc.val)
			continue
		}
		dst = append(dst, cand)
		if cand == hiBound {
			break
		}
		ca.next()
		for ca.ok && ca.val == cand {
			ca.next()
		}
	}
	return dst
}

func intersectN(dst []uint64, order []*EliasFano, loBound, hiBound uint64) []uint64 {
	var stackCur [8]efCursor
	var curs []efCursor
	if len(order) <= len(stackCur) {
		curs = stackCur[:len(order)]
	} else {
		curs = make([]efCursor, len(order))
	}
	for i, ef := range order {
		curs[i] = newEFCursor(ef)
	}
	if !curs[0].seekGEQ(loBound) {
		return dst
	}
	for curs[0].ok && curs[0].val <= hiBound {
		cand := curs[0].val
		matched := true
		for i := 1; i < len(curs); i++ {
			if !curs[i].seekGEQ(cand) || curs[i].val > hiBound {
				return dst
			}
			if curs[i].val != cand {
				curs[0].seekGEQ(curs[i].val)
				matched = false
				break
			}
		}
		if matched {
			dst = append(dst, cand)
			if cand == hiBound {
				break
			}
			curs[0].next()
			for curs[0].ok && curs[0].val == cand {
				curs[0].next()
			}
		}
	}
	return dst
}

// MarshalInto encodes ef into the fail-closed Castagnoli CRC32C-verified EF01
// wire format, appending to dst[:0].
func (ef *EliasFano) MarshalInto(dst []byte) ([]byte, error) {
	need := ef.SerializedSize()
	if cap(dst) < need {
		dst = make([]byte, need)
	} else {
		dst = dst[:need]
	}

	dst[0] = efMagic0
	dst[1] = efMagic1
	dst[2] = efMagic2
	dst[3] = efMagic3
	dst[4] = efVersion
	dst[5] = 0
	dst[6] = ef.lowBits
	dst[7] = 0
	binary.LittleEndian.PutUint64(dst[8:16], ef.n)
	binary.LittleEndian.PutUint64(dst[16:24], ef.base)
	binary.LittleEndian.PutUint64(dst[24:32], ef.last)
	binary.LittleEndian.PutUint32(dst[32:36], uint32(len(ef.lower)))
	binary.LittleEndian.PutUint32(dst[36:40], uint32(len(ef.upper)))
	binary.LittleEndian.PutUint32(dst[40:44], uint32(len(ef.sel1Super)))
	binary.LittleEndian.PutUint32(dst[44:48], uint32(len(ef.sel1Long)))
	binary.LittleEndian.PutUint32(dst[48:52], uint32(len(ef.sel0Super)))
	binary.LittleEndian.PutUint32(dst[52:56], uint32(len(ef.sel0Long)))
	binary.LittleEndian.PutUint64(dst[56:64], ef.upperBits)

	off := efHdrLen
	for _, v := range ef.lower {
		binary.LittleEndian.PutUint64(dst[off:off+8], v)
		off += 8
	}
	for _, v := range ef.upper {
		binary.LittleEndian.PutUint64(dst[off:off+8], v)
		off += 8
	}
	for _, v := range ef.sel1Super {
		binary.LittleEndian.PutUint32(dst[off:off+4], v)
		off += 4
	}
	for _, v := range ef.sel1Long {
		binary.LittleEndian.PutUint64(dst[off:off+8], v)
		off += 8
	}
	for _, v := range ef.sel0Super {
		binary.LittleEndian.PutUint32(dst[off:off+4], v)
		off += 4
	}
	for _, v := range ef.sel0Long {
		binary.LittleEndian.PutUint64(dst[off:off+8], v)
		off += 8
	}

	crc := crc32.Checksum(dst[:off], efCRC32CTable)
	binary.LittleEndian.PutUint32(dst[off:off+4], crc)
	return dst, nil
}

// UnmarshalEliasFano validates and decodes an EF01 wire buffer into a new
// EliasFano value. Every header field, length, padding bit, directory entry,
// bitmap popcount, and Castagnoli CRC32C checksum is checked fail-closed.
func UnmarshalEliasFano(src []byte) (*EliasFano, error) {
	ef := &EliasFano{}
	if err := ef.UnmarshalInto(src); err != nil {
		return nil, err
	}
	return ef, nil
}

// UnmarshalInto validates and decodes src into ef, reusing ef's backing slices
// when capacity permits. On error, ef is reset to empty.
func (ef *EliasFano) UnmarshalInto(src []byte) error {
	if len(src) < efHdrLen+efCRC32CLen {
		return errEFTruncated
	}
	if src[0] != efMagic0 || src[1] != efMagic1 || src[2] != efMagic2 || src[3] != efMagic3 {
		return errEFMagic
	}
	if src[4] != efVersion {
		return errEFVersion
	}
	if src[5] != 0 || src[7] != 0 {
		return errEFFlags
	}

	payloadEnd := len(src) - efCRC32CLen
	wantCRC := binary.LittleEndian.Uint32(src[payloadEnd:])
	gotCRC := crc32.Checksum(src[:payloadEnd], efCRC32CTable)
	if gotCRC != wantCRC {
		return errEFChecksum
	}

	lowBits := src[6]
	n := binary.LittleEndian.Uint64(src[8:16])
	base := binary.LittleEndian.Uint64(src[16:24])
	last := binary.LittleEndian.Uint64(src[24:32])
	lowWords := uint64(binary.LittleEndian.Uint32(src[32:36]))
	upperWords := uint64(binary.LittleEndian.Uint32(src[36:40]))
	sel1SuperLen := uint64(binary.LittleEndian.Uint32(src[40:44]))
	sel1LongLen := uint64(binary.LittleEndian.Uint32(src[44:48]))
	sel0SuperLen := uint64(binary.LittleEndian.Uint32(src[48:52]))
	sel0LongLen := uint64(binary.LittleEndian.Uint32(src[52:56]))
	upperBits := binary.LittleEndian.Uint64(src[56:64])

	if n == 0 {
		if base != 0 || last != 0 || lowBits != 0 || upperBits != 0 ||
			lowWords != 0 || upperWords != 0 ||
			sel1SuperLen != 0 || sel1LongLen != 0 ||
			sel0SuperLen != 0 || sel0LongLen != 0 ||
			payloadEnd != efHdrLen {
			return errEFCorrupt
		}
		ef.reset()
		return nil
	}

	if last < base || lowBits > 63 || n >= uint64(efSelLongFlag) {
		return errEFCorrupt
	}
	universe := last - base
	maxHi := universe >> lowBits
	if maxHi >= uint64(efSelLongFlag) || n+maxHi+1 >= uint64(efSelLongFlag) {
		return errEFCorrupt
	}
	wantUpperBits := n + maxHi + 1
	if upperBits != wantUpperBits {
		return errEFCorrupt
	}
	if lowWords != efLowWordCount(n, lowBits) {
		return errEFCorrupt
	}
	if upperWords != (upperBits+63)>>6 {
		return errEFCorrupt
	}
	if sel1SuperLen != (n+efSelStep-1)/efSelStep {
		return errEFCorrupt
	}
	numZeros := maxHi + 1
	if sel0SuperLen != (numZeros+efSelStep-1)/efSelStep {
		return errEFCorrupt
	}

	exactPayload := (lowWords+upperWords+sel1LongLen+sel0LongLen)*8 + (sel1SuperLen+sel0SuperLen)*4
	if uint64(payloadEnd-efHdrLen) != exactPayload {
		return errEFCorrupt
	}

	ef.n = n
	ef.base = base
	ef.last = last
	ef.maxHi = maxHi
	ef.upperBits = upperBits
	ef.lowBits = lowBits
	if lowBits == 0 {
		ef.lowMask = 0
	} else {
		ef.lowMask = (uint64(1) << lowBits) - 1
	}

	ef.lower = reuseSlice(ef.lower, int(lowWords))
	ef.upper = reuseSlice(ef.upper, int(upperWords))
	ef.sel1Super = reuseSlice(ef.sel1Super, int(sel1SuperLen))
	ef.sel1Long = reuseSlice(ef.sel1Long, int(sel1LongLen))
	ef.sel0Super = reuseSlice(ef.sel0Super, int(sel0SuperLen))
	ef.sel0Long = reuseSlice(ef.sel0Long, int(sel0LongLen))

	off := efHdrLen
	for i := range ef.lower {
		ef.lower[i] = binary.LittleEndian.Uint64(src[off : off+8])
		off += 8
	}
	for i := range ef.upper {
		ef.upper[i] = binary.LittleEndian.Uint64(src[off : off+8])
		off += 8
	}
	for i := range ef.sel1Super {
		ef.sel1Super[i] = binary.LittleEndian.Uint32(src[off : off+4])
		off += 4
	}
	for i := range ef.sel1Long {
		ef.sel1Long[i] = binary.LittleEndian.Uint64(src[off : off+8])
		off += 8
	}
	for i := range ef.sel0Super {
		ef.sel0Super[i] = binary.LittleEndian.Uint32(src[off : off+4])
		off += 4
	}
	for i := range ef.sel0Long {
		ef.sel0Long[i] = binary.LittleEndian.Uint64(src[off : off+8])
		off += 8
	}

	if err := ef.validateLoaded(); err != nil {
		ef.reset()
		return err
	}
	return nil
}

func (ef *EliasFano) validateLoaded() error {
	// Check lower unused tail bits are zero.
	if ef.lowBits > 0 && len(ef.lower) > 0 {
		usedTail := (ef.n * uint64(ef.lowBits)) & 63
		if usedTail != 0 && (ef.lower[len(ef.lower)-1]>>usedTail) != 0 {
			return errEFCorrupt
		}
	}

	// Check upper unused tail bits are zero and popcount matches n.
	if rem := ef.upperBits & 63; rem != 0 {
		if (ef.upper[len(ef.upper)-1] >> rem) != 0 {
			return errEFCorrupt
		}
	}
	// Sentinel bit at upperBits-1 must be 0.
	sentPos := ef.upperBits - 1
	if (ef.upper[sentPos>>6] & (uint64(1) << (sentPos & 63))) != 0 {
		return errEFCorrupt
	}
	var ones uint64
	for _, w := range ef.upper {
		ones += uint64(bits.OnesCount64(w))
	}
	if ones != ef.n {
		return errEFCorrupt
	}

	if err := validateSelectDir(ef.upper, ef.upperBits, ef.n, false, ef.sel1Super, ef.sel1Long); err != nil {
		return err
	}
	if err := validateSelectDir(ef.upper, ef.upperBits, ef.maxHi+1, true, ef.sel0Super, ef.sel0Long); err != nil {
		return err
	}
	return nil
}

func validateSelectDir(upper []uint64, upperBits, totalTargets uint64, zeros bool, super []uint32, longTab []uint64) error {
	var prevPos uint64
	var longUsed uint64
	for s, raw := range super {
		var count uint64 = efSelStep
		if s == len(super)-1 {
			count = totalTargets - uint64(s)*efSelStep
		}
		var pos uint64
		if raw&efSelLongFlag != 0 {
			longBase := uint64(raw & efSelLongMask)
			if longBase != longUsed || longBase+count > uint64(len(longTab)) {
				return errEFCorrupt
			}
			for j := uint64(0); j < count; j++ {
				lp := longTab[longBase+j]
				if lp >= upperBits || !bitMatches(upper, lp, zeros) {
					return errEFCorrupt
				}
				if (s > 0 || j > 0) && lp <= prevPos {
					return errEFCorrupt
				}
				prevPos = lp
			}
			longUsed += count
			continue
		}
		pos = uint64(raw)
		if pos >= upperBits || !bitMatches(upper, pos, zeros) {
			return errEFCorrupt
		}
		if s > 0 && pos <= prevPos {
			return errEFCorrupt
		}
		prevPos = pos
	}
	if longUsed != uint64(len(longTab)) {
		return errEFCorrupt
	}
	return nil
}

func bitMatches(upper []uint64, pos uint64, zeros bool) bool {
	set := (upper[pos>>6] & (uint64(1) << (pos & 63))) != 0
	if zeros {
		return !set
	}
	return set
}
