package index

import (
	"errors"
	"math"
	"math/bits"
)

const (
	efSelStep       = 256
	efSelLongFlag   = uint32(1 << 31)
	efSelLongMask   = efSelLongFlag - 1
	efSelLongThresh = 1 << 14

	efLinearBucketLimit = 16
)

var (
	errEFUnsorted = errors.New("index: elias-fano input must be non-decreasing")
	errEFTooLarge = errors.New("index: elias-fano upper bitmap exceeds 31-bit directory limit")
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

	ef.lower = reuseClearSlice(ef.lower, int(lowWords))
	ef.upper = reuseClearSlice(ef.upper, int(upperWords))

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

func reuseClearSlice[T any](buf []T, n int) []T {
	if cap(buf) < n {
		return make([]T, n)
	}
	buf = buf[:n]
	clear(buf)
	return buf
}

func (ef *EliasFano) buildSelectDirectories() {
	numZeros := ef.maxHi + 1 // includes trailing sentinel 0 at upperBits-1
	nSel1 := int((ef.n + efSelStep - 1) / efSelStep)
	nSel0 := int((numZeros + efSelStep - 1) / efSelStep)

	ef.sel1Super = reuseClearSlice(ef.sel1Super, nSel1)
	ef.sel1Long = ef.sel1Long[:0]
	ef.sel0Super = reuseClearSlice(ef.sel0Super, nSel0)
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
