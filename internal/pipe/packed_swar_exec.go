package pipe

import (
	"errors"
	"math/bits"
)

const (
	// MinPackedBitWidth and MaxPackedBitWidth bound supported lane widths.
	// Each lane occupies (bitWidth + 1) bits inside a uint64 word so its MSB
	// acts as a carry-free guard bit.
	MinPackedBitWidth = 1
	MaxPackedBitWidth = 15
)

var (
	// ErrInvalidBitWidth is returned when bitWidth is outside [1, 15].
	ErrInvalidBitWidth = errors.New("pipe: packed SWAR bitWidth must be in [1, 15]")
	// ErrValueOutOfRange is returned when a value exceeds (1<<bitWidth)-1.
	ErrValueOutOfRange = errors.New("pipe: value exceeds packed lane bitWidth")
)

type packedLayout struct {
	bitWidth  uint8
	laneWidth uint8 // bitWidth + 1 (includes guard bit)
	lanes     int   // floor(64 / laneWidth)
	laneMask  uint64
	loOnes    uint64 // bit 0 set in every active lane
	guardMask uint64 // bit bitWidth set in every active lane
}

var packedLayouts [MaxPackedBitWidth + 1]packedLayout

func init() {
	for b := MinPackedBitWidth; b <= MaxPackedBitWidth; b++ {
		lw := b + 1
		lanes := 64 / lw
		var loOnes, guardMask uint64
		for i := range lanes {
			shift := uint(i * lw)
			loOnes |= uint64(1) << shift
			guardMask |= uint64(1) << (shift + uint(b))
		}
		packedLayouts[b] = packedLayout{
			bitWidth:  uint8(b),
			laneWidth: uint8(lw),
			lanes:     lanes,
			laneMask:  (uint64(1) << uint(b)) - 1,
			loOnes:    loOnes,
			guardMask: guardMask,
		}
	}
}

func (l packedLayout) broadcast(v uint32) uint64 {
	return uint64(v) * l.loOnes
}

func (l packedLayout) tailGuardMask(rem int) uint64 {
	var m uint64
	for i := range rem {
		m |= uint64(1) << (uint(i)*uint(l.laneWidth) + uint(l.bitWidth))
	}
	return m
}

// PackedSWARColumn stores fixed-width b-bit unsigned values (b in [1, 15])
// packed k = floor(64/(b+1)) values per uint64 word with one MSB guard bit
// per lane. Predicate evaluation runs directly on packed words without
// unpacking, zero unsafe, and zero heap allocations on warm calls.
type PackedSWARColumn struct {
	bitWidth uint8
	rows     int
	words    []uint64
}

// NewPackedSWARColumn packs vals into a PackedSWARColumn of width bitWidth.
func NewPackedSWARColumn(bitWidth int, vals []uint32) (*PackedSWARColumn, error) {
	col := &PackedSWARColumn{}
	if err := col.PackInto(bitWidth, vals); err != nil {
		return nil, err
	}
	return col, nil
}

// PackInto packs vals into c reusing c.words capacity when available.
func (c *PackedSWARColumn) PackInto(bitWidth int, vals []uint32) error {
	if bitWidth < MinPackedBitWidth || bitWidth > MaxPackedBitWidth {
		return ErrInvalidBitWidth
	}
	lay := packedLayouts[bitWidth]
	n := len(vals)
	maxVal := uint32(lay.laneMask)
	for _, v := range vals {
		if v > maxVal {
			return ErrValueOutOfRange
		}
	}
	nw := (n + lay.lanes - 1) / lay.lanes
	if cap(c.words) < nw {
		c.words = make([]uint64, nw)
	} else {
		c.words = c.words[:nw]
	}
	lw := uint(lay.laneWidth)
	idx := 0
	for w := range nw {
		var word uint64
		limit := min(lay.lanes, n-idx)
		for lane := range limit {
			word |= uint64(vals[idx]) << (uint(lane) * lw)
			idx++
		}
		c.words[w] = word
	}
	c.bitWidth = uint8(bitWidth)
	c.rows = n
	return nil
}

// Len returns the number of logical rows in c.
func (c *PackedSWARColumn) Len() int { return c.rows }

// BitWidth returns the payload bit width (excluding the 1-bit guard).
func (c *PackedSWARColumn) BitWidth() int { return int(c.bitWidth) }

// LanesPerWord returns how many values fit inside each uint64 word.
func (c *PackedSWARColumn) LanesPerWord() int {
	if c.bitWidth < MinPackedBitWidth || c.bitWidth > MaxPackedBitWidth {
		return 0
	}
	return packedLayouts[c.bitWidth].lanes
}

// Bytes returns the backing slice footprint in bytes.
func (c *PackedSWARColumn) Bytes() int { return len(c.words) * 8 }

// ValueAt unpacks a single row value (used by tests and gather fallbacks).
func (c *PackedSWARColumn) ValueAt(row int) uint32 {
	lay := packedLayouts[c.bitWidth]
	w := row / lay.lanes
	lane := row - w*lay.lanes
	return uint32((c.words[w] >> (uint(lane) * uint(lay.laneWidth))) & lay.laneMask)
}

func (l packedLayout) sumLaneAcc(acc uint64) int {
	lw := uint(l.laneWidth)
	lm := (uint64(1) << lw) - 1
	var s int
	for range l.lanes {
		s += int(acc & lm)
		acc >>= lw
	}
	return s
}

// CountEqPacked counts rows equal to target directly on packed words (0 unpack).
func (c *PackedSWARColumn) CountEqPacked(target uint32) int {
	if c.rows == 0 {
		return 0
	}
	lay := packedLayouts[c.bitWidth]
	if uint64(target) > lay.laneMask {
		return 0
	}
	gm := lay.guardMask
	lo := lay.loOnes
	bw := uint(lay.bitWidth)
	batch := (1 << uint(lay.laneWidth)) - 1
	tMask := lay.broadcast(target)
	words := c.words
	full := len(words)
	rem := c.rows % lay.lanes
	if rem != 0 {
		full--
	}
	var total int
	i := 0
	for i < full {
		var acc uint64
		end := min(full, i+batch)
		for ; i+3 < end; i += 4 {
			z0 := words[i] ^ tMask
			z1 := words[i+1] ^ tMask
			z2 := words[i+2] ^ tMask
			z3 := words[i+3] ^ tMask
			acc += ((^((z0 | gm) - lo) & gm) >> bw) +
				((^((z1 | gm) - lo) & gm) >> bw) +
				((^((z2 | gm) - lo) & gm) >> bw) +
				((^((z3 | gm) - lo) & gm) >> bw)
		}
		for ; i < end; i++ {
			z := words[i] ^ tMask
			acc += (^((z | gm) - lo) & gm) >> bw
		}
		total += lay.sumLaneAcc(acc)
	}
	if rem != 0 {
		z := words[full] ^ tMask
		total += bits.OnesCount64(^((z | gm) - lo) & lay.tailGuardMask(rem))
	}
	return total
}

// CountLtPacked counts rows strictly less than bound directly on packed words.
func (c *PackedSWARColumn) CountLtPacked(bound uint32) int {
	if c.rows == 0 || bound == 0 {
		return 0
	}
	lay := packedLayouts[c.bitWidth]
	if uint64(bound) > lay.laneMask {
		return c.rows
	}
	gm := lay.guardMask
	bw := uint(lay.bitWidth)
	batch := (1 << uint(lay.laneWidth)) - 1
	bMask := lay.broadcast(bound)
	words := c.words
	full := len(words)
	rem := c.rows % lay.lanes
	if rem != 0 {
		full--
	}
	var total int
	i := 0
	for i < full {
		var acc uint64
		end := min(full, i+batch)
		for ; i+3 < end; i += 4 {
			acc += ((^((words[i] | gm) - bMask) & gm) >> bw) +
				((^((words[i+1] | gm) - bMask) & gm) >> bw) +
				((^((words[i+2] | gm) - bMask) & gm) >> bw) +
				((^((words[i+3] | gm) - bMask) & gm) >> bw)
		}
		for ; i < end; i++ {
			acc += (^((words[i] | gm) - bMask) & gm) >> bw
		}
		total += lay.sumLaneAcc(acc)
	}
	if rem != 0 {
		total += bits.OnesCount64(^((words[full] | gm) - bMask) & lay.tailGuardMask(rem))
	}
	return total
}

// CountBetweenPacked counts rows in the inclusive range [lo, hi] directly on
// packed words using 5 word ops + pure-GPR lane accumulation (zero unpacking).
func (c *PackedSWARColumn) CountBetweenPacked(lo, hi uint32) int {
	if c.rows == 0 || lo > hi {
		return 0
	}
	lay := packedLayouts[c.bitWidth]
	if uint64(lo) > lay.laneMask {
		return 0
	}
	if uint64(hi) > lay.laneMask {
		hi = uint32(lay.laneMask)
	}
	if lo == 0 && uint64(hi) == lay.laneMask {
		return c.rows
	}
	gm := lay.guardMask
	bw := uint(lay.bitWidth)
	batch := (1 << uint(lay.laneWidth)) - 1
	loMask := lay.broadcast(lo)
	hiGuard := lay.broadcast(hi) | gm
	words := c.words
	full := len(words)
	rem := c.rows % lay.lanes
	if rem != 0 {
		full--
	}
	var total int
	i := 0
	for i < full {
		var acc uint64
		end := min(full, i+batch)
		for ; i+3 < end; i += 4 {
			w := words[i : i+4]
			x0, x1, x2, x3 := w[0], w[1], w[2], w[3]
			acc += (((((x0 | gm) - loMask) & (hiGuard - x0)) & gm) >> bw) +
				(((((x1 | gm) - loMask) & (hiGuard - x1)) & gm) >> bw) +
				(((((x2 | gm) - loMask) & (hiGuard - x2)) & gm) >> bw) +
				(((((x3 | gm) - loMask) & (hiGuard - x3)) & gm) >> bw)
		}
		for ; i < end; i++ {
			x := words[i]
			acc += ((((x | gm) - loMask) & (hiGuard - x)) & gm) >> bw
		}
		total += lay.sumLaneAcc(acc)
	}
	if rem != 0 {
		x := words[full]
		total += bits.OnesCount64((((x | gm) - loMask) & (hiGuard - x)) & lay.tailGuardMask(rem))
	}
	return total
}

// FilterMaskBetweenPacked writes one guard-bit match mask per packed word into
// dst (reusing dst capacity when available) and returns the total match count.
func (c *PackedSWARColumn) FilterMaskBetweenPacked(lo, hi uint32, dst []uint64) ([]uint64, int) {
	nw := len(c.words)
	if cap(dst) < nw {
		dst = make([]uint64, nw)
	} else {
		dst = dst[:nw]
	}
	if c.rows == 0 || lo > hi {
		clear(dst)
		return dst, 0
	}
	lay := packedLayouts[c.bitWidth]
	if uint64(lo) > lay.laneMask {
		clear(dst)
		return dst, 0
	}
	if uint64(hi) > lay.laneMask {
		hi = uint32(lay.laneMask)
	}
	gm := lay.guardMask
	loMask := lay.broadcast(lo)
	hiGuard := lay.broadcast(hi) | gm
	full := nw
	rem := c.rows % lay.lanes
	if rem != 0 {
		full--
	}
	var total int
	for i := range full {
		x := c.words[i]
		m := (((x | gm) - loMask) & (hiGuard - x)) & gm
		dst[i] = m
		total += bits.OnesCount64(m)
	}
	if rem != 0 {
		x := c.words[full]
		m := (((x | gm) - loMask) & (hiGuard - x)) & lay.tailGuardMask(rem)
		dst[full] = m
		total += bits.OnesCount64(m)
	}
	return dst, total
}

// OrderPreservingDictTopKInto computes ORDER BY dict_col [ASC|DESC] LIMIT k
// directly from packed order-preserving dictionary codes (0..dictSize-1) via a
// counting cutoff scan without touching a single string byte or calling sort.
// Caller supplies reusable counts (len >= dictSize) and dstRowIDs (cap >= k)
// for 0 B/op, 0 allocs/op warm.
func (c *PackedSWARColumn) OrderPreservingDictTopKInto(
	dictSize int,
	k int,
	desc bool,
	counts []int,
	dstRowIDs []uint32,
) ([]int, []uint32) {
	dstRowIDs = dstRowIDs[:0]
	if c.rows == 0 || k <= 0 || dictSize <= 0 {
		return counts, dstRowIDs
	}
	if k > c.rows {
		k = c.rows
	}
	if cap(counts) < dictSize {
		counts = make([]int, dictSize)
	} else {
		counts = counts[:dictSize]
		clear(counts)
	}
	if cap(dstRowIDs) < k {
		dstRowIDs = make([]uint32, 0, k)
	}

	lay := packedLayouts[c.bitWidth]
	lanes := lay.lanes
	lw := uint(lay.laneWidth)
	lm := lay.laneMask
	words := c.words
	full := len(words)
	rem := c.rows % lanes
	if rem != 0 {
		full--
	}

	// Pass 1: histogram over packed codes (zero string reads).
	for i := range full {
		w := words[i]
		for range lanes {
			counts[w&lm]++
			w >>= lw
		}
	}
	if rem != 0 {
		w := words[full]
		for range rem {
			counts[w&lm]++
			w >>= lw
		}
	}

	// Pass 2: find exact cutoff code containing the K-th element.
	var cutCode int
	need := k
	if !desc {
		for code := range dictSize {
			cnt := counts[code]
			if cnt >= need {
				cutCode = code
				break
			}
			need -= cnt
		}
	} else {
		for code := dictSize - 1; code >= 0; code-- {
			cnt := counts[code]
			if cnt >= need {
				cutCode = code
				break
			}
			need -= cnt
		}
	}

	// Pass 3: compute prefix write offsets for codes strictly better than cutCode
	// (plus up to need ties at cutCode) and scatter row IDs in final sorted order.
	offset := 0
	if !desc {
		for code := range cutCode {
			cnt := counts[code]
			counts[code] = offset
			offset += cnt
		}
		counts[cutCode] = offset
		for code := cutCode + 1; code < dictSize; code++ {
			counts[code] = -1
		}
	} else {
		for code := dictSize - 1; code > cutCode; code-- {
			cnt := counts[code]
			counts[code] = offset
			offset += cnt
		}
		counts[cutCode] = offset
		for code := cutCode - 1; code >= 0; code-- {
			counts[code] = -1
		}
	}

	dstRowIDs = dstRowIDs[:k]
	tieLeft := need
	written := 0
	row := uint32(0)
	emit := func(code uint32, r uint32) {
		ci := int(code)
		if !desc {
			if ci > cutCode {
				return
			}
		} else {
			if ci < cutCode {
				return
			}
		}
		pos := counts[ci]
		if ci == cutCode {
			if tieLeft == 0 {
				return
			}
			tieLeft--
		}
		dstRowIDs[pos] = r
		counts[ci] = pos + 1
		written++
	}

	gm := lay.guardMask
	cutMask := lay.broadcast(uint32(cutCode))
	cutGuard := cutMask | gm
	// For ASC, test x <= cutCode in 1 SWAR op per word and skip entire non-matching words!
	// For DESC, test x >= cutCode in 1 SWAR op per word and skip entire non-matching words!
	for i := range full {
		if written == k {
			return counts, dstRowIDs
		}
		x := words[i]
		var hit uint64
		if !desc {
			hit = (cutGuard - x) & gm
		} else {
			hit = ((x | gm) - cutMask) & gm
		}
		if hit == 0 {
			row += uint32(lanes)
			continue
		}
		for hit != 0 {
			tz := bits.TrailingZeros64(hit)
			lane := (tz - int(lay.bitWidth)) / int(lw)
			code := uint32((x >> (uint(lane) * lw)) & lm)
			emit(code, row+uint32(lane))
			hit &= hit - 1
		}
		row += uint32(lanes)
	}
	if rem != 0 && written < k {
		w := words[full]
		for range rem {
			if written == k {
				break
			}
			emit(uint32(w&lm), row)
			w >>= lw
			row++
		}
	}
	return counts, dstRowIDs
}
