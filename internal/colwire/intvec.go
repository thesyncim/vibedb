package colwire

import (
	"encoding/binary"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

// Integer vector modes. Every integer stream in a batch (values, lengths,
// kinds, dictionary codes, decimal scales, template digits) is one vector of
// a count the surrounding structure already fixes.
const (
	// Mode bytes 0 to 64 are frame of reference at that width: varint base,
	// values-base packed.
	vecDelta = 65 // varint first, varint minimum step, u8 width, steps-minimum packed
	vecRLE   = 66 // uvarint runs, vector of run values, vector of run lengths-1
	// varint base, varint slope in 1/2^slopeShift, u8 width, packed residuals:
	// value i is base + slope*i>>slopeShift + residual i.
	vecLinear = 67
	// varint minimum, u8 bits of a length, packed bit lengths of
	// values-minimum, uvarint bytes, and each of those values without its
	// leading one in that many bits less one. For values mostly far below the
	// largest.
	vecSkewed = 68
)

func varintLen(v int64) int {
	u := uint64(v<<1) ^ uint64(v>>63)
	return uvarintLen(u)
}

func uvarintLen(u uint64) int {
	return (bits.Len64(u|1) + 6) / 7
}

// vecStats summarizes one pass over a vector for mode selection.
type vecStats struct {
	min, max       int64
	minStep        int64
	maxStep        int64
	runs           int
	forBits        int
	stepBits       int
	forSize        int
	deltaSize      int
	deltaUsable    bool
	runsWorthwhile bool
	skewed         bool // the mean is in the lowest quarter of the range
}

func statVec(vals []int64) vecStats {
	n := len(vals)
	first := vals[0]
	lo, hi := first, first
	var stepLo, stepHi int64
	if n > 1 {
		stepLo = int64(uint64(vals[1]) - uint64(first))
		stepHi = stepLo
	}
	prev := first
	same := 0
	sum := first
	for _, v := range vals[1:] {
		sum += v
		lo = min(lo, v)
		hi = max(hi, v)
		step := int64(uint64(v) - uint64(prev))
		stepLo = min(stepLo, step)
		stepHi = max(stepHi, step)
		if v == prev {
			same++
		}
		prev = v
	}
	s := vecStats{min: lo, max: hi, minStep: stepLo, maxStep: stepHi, runs: n - same}
	s.forBits = bits.Len64(uint64(s.max) - uint64(s.min))
	s.forSize = 1 + varintLen(s.min) + columnbatch.PackedByteLen(n, s.forBits)
	if n > 1 {
		s.stepBits = bits.Len64(uint64(s.maxStep) - uint64(s.minStep))
		s.deltaSize = 2 + varintLen(first) + varintLen(s.minStep) + columnbatch.PackedByteLen(n-1, s.stepBits)
		s.deltaUsable = s.deltaSize < s.forSize
	}
	if s.forBits >= 4 && s.forBits <= maxSkewedBits && n >= 64 {
		// The sums wrap alike, and their difference does not.
		s.skewed = uint64(sum-lo*int64(n)) < uint64(hi-lo)/4*uint64(n)
	}
	s.runsWorthwhile = s.runs*4 <= n && s.runs < n
	return s
}

// vecPlan is the chosen layout of one vector and its exact size.
type vecPlan struct {
	stats  vecStats
	rle    bool
	rv, rl vecStats
	linear bool
	line   vecLine
	skewed bool
	extra  int // bytes after the lengths
	size   int
}

func (e *Encoder) planVec(vals []int64) vecPlan {
	p := vecPlan{stats: statVec(vals)}
	p.size = p.stats.plainSize()
	// Steps much smaller than the range mean a trend. Steps around it carry
	// the noise of two values, residuals from a line that of one.
	if p.stats.deltaUsable && p.stats.stepBits > 0 {
		if l, ok := fitLine(vals); ok {
			if size := l.size(len(vals)); size < p.size {
				p.linear, p.line, p.size = true, l, size
			}
		}
	}
	if p.stats.skewed && !p.linear {
		if size, extra := skewedSize(vals, &p.stats); size < p.size {
			p.skewed, p.extra, p.size = true, extra, size
		}
	}
	if p.stats.runsWorthwhile {
		runVals, runLens := e.runScratch(vals, p.stats.runs)
		rv, rl := statVec(runVals), statVec(runLens)
		if size := 1 + uvarintLen(uint64(p.stats.runs)) + rv.plainSize() + rl.plainSize(); size < p.size {
			p.linear, p.skewed, p.rle, p.rv, p.rl, p.size = false, false, true, rv, rl, size
		}
	}
	return p
}

// appendVec appends vals in its smallest mode.
func (e *Encoder) appendVec(dst []byte, vals []int64) []byte {
	if len(vals) == 1 {
		return binary.AppendVarint(append(dst, 0), vals[0]) // zero-width frame of reference
	}
	p := e.planVec(vals)
	return e.appendPlanned(dst, vals, &p)
}

// appendPlanned appends vals as planned by planVec on the same values.
func (e *Encoder) appendPlanned(dst []byte, vals []int64, p *vecPlan) []byte {
	if p.rle {
		runVals, runLens := e.runScratch(vals, p.stats.runs)
		dst = append(dst, vecRLE)
		dst = binary.AppendUvarint(dst, uint64(p.stats.runs))
		dst = appendPlainVec(dst, runVals, &p.rv)
		return appendPlainVec(dst, runLens, &p.rl)
	}
	if p.skewed {
		return e.appendSkewed(dst, vals, p)
	}
	if p.linear {
		return e.appendLine(dst, vals, &p.line)
	}
	return appendPlainVec(dst, vals, &p.stats)
}

// maxSkewedBits lets a reader take any value from one unaligned word.
const maxSkewedBits = 40

func skewedSize(vals []int64, s *vecStats) (size, extra int) {
	total := 0
	for _, v := range vals {
		n := bits.Len64(uint64(v - s.min))
		total += max(n, 1) - 1
	}
	extra = (total + 7) / 8
	lengths := columnbatch.PackedByteLen(len(vals), bits.Len(uint(s.forBits)))
	return 2 + varintLen(s.min) + lengths + uvarintLen(uint64(extra)) + extra, extra
}

func (e *Encoder) appendSkewed(dst []byte, vals []int64, p *vecPlan) []byte {
	lens := e.residualScratch(len(vals))
	for i, v := range vals {
		lens[i] = int64(bits.Len64(uint64(v - p.stats.min)))
	}
	dst = append(dst, vecSkewed)
	dst = binary.AppendVarint(dst, p.stats.min)
	width := bits.Len(uint(p.stats.forBits))
	dst = append(dst, byte(width))
	dst = columnbatch.PackFORInt64(dst, lens, 0, width)
	dst = binary.AppendUvarint(dst, uint64(p.extra))
	word, held := uint64(0), uint(0)
	for i, v := range vals {
		n := uint(max(lens[i], 1) - 1)
		word |= (uint64(v-p.stats.min) & (1<<n - 1)) << held
		held += n
		for held >= 24 {
			dst = append(dst, byte(word), byte(word>>8), byte(word>>16))
			word >>= 24
			held -= 24
		}
	}
	for ; held > 0; held -= min(held, 8) {
		dst = append(dst, byte(word))
		word >>= 8
	}
	return dst
}

func (d *Decoder) readSkewed(r *reader, n int) []int64 {
	base := r.varint()
	width := int(r.u8())
	if r.bad || width > bits.Len(maxSkewedBits) {
		r.bad = true
		return nil
	}
	packed := r.bytes(columnbatch.PackedByteLen(n, width))
	extra := r.uvarint()
	if r.bad || extra > uint64(len(r.b)-r.off) {
		r.bad = true
		return nil
	}
	data := r.bytes(int(extra))
	out := d.takeInts(r, n)
	if r.bad {
		return nil
	}
	columnbatch.UnpackFORInt64(out, packed, 0, width)
	at := uint(0)
	i := 0
	// A word holds the seven bits before a value and its 39 at most.
	for ; i < n && at>>3+8 <= uint(len(data)); i++ {
		length := uint(out[i])
		if length > maxSkewedBits {
			r.bad = true
			return nil
		}
		// Zero has no leading one, and no bits like one.
		one := uint64(1) << (length & 63) >> 1
		rest := max(length, 1) - 1
		x := binary.LittleEndian.Uint64(data[at>>3:]) >> (at & 7)
		out[i] = int64(uint64(base) + (x&(1<<(rest&63)-1) | one))
		at += rest
	}
	for ; i < n; i++ {
		length := uint(out[i])
		if length > maxSkewedBits {
			r.bad = true
			return nil
		}
		v := uint64(0)
		if length > 0 {
			one := uint64(1) << (length - 1)
			v = load(data, int(min(at>>3, uint(len(data)))))>>(at&7)&(one-1) | one
			at += length - 1
		}
		out[i] = int64(uint64(base) + v)
	}
	if (at+7)>>3 != uint(len(data)) {
		r.bad = true
		return nil
	}
	return out
}

func (e *Encoder) residualScratch(n int) []int64 {
	if cap(e.residuals) < n {
		e.residuals = make([]int64, n)
	}
	return e.residuals[:n]
}

// slopeShift is the fraction bits of a line's slope.
const slopeShift = 16

// vecLine is a line under a vector's values.
type vecLine struct {
	base, slope int64
	bits        int
}

func (l *vecLine) size(n int) int {
	return 2 + varintLen(l.base) + varintLen(l.slope) + columnbatch.PackedByteLen(n, l.bits)
}

// fitLine returns the better of two lines from the first value to the last:
// one with a whole slope, for ids and evenly spaced clocks, and one as exact
// as the fraction bits allow. It declines ranges the fixed point cannot hold.
func fitLine(vals []int64) (vecLine, bool) {
	n := int64(len(vals))
	first, last := vals[0], vals[n-1]
	const most = 1 << (62 - slopeShift)
	if first < -most || first > most || last < -most || last > most {
		return vecLine{}, false
	}
	rise := last - first
	exact := (rise << slopeShift) / (n - 1)
	whole := (exact + 1<<(slopeShift-1)) >> slopeShift << slopeShift
	l := underLine(vals, whole)
	if exact != whole {
		if f := underLine(vals, exact); f.bits < l.bits {
			l = f
		}
	}
	return l, l.bits < 64
}

func underLine(vals []int64, slope int64) vecLine {
	lo, hi := vals[0], vals[0]
	at := int64(0)
	for _, v := range vals {
		r := v - at>>slopeShift
		lo, hi = min(lo, r), max(hi, r)
		at += slope
	}
	return vecLine{base: lo, slope: slope, bits: bits.Len64(uint64(hi) - uint64(lo))}
}

func (e *Encoder) appendLine(dst []byte, vals []int64, l *vecLine) []byte {
	res := e.residualScratch(len(vals))
	at := int64(0)
	for i, v := range vals {
		res[i] = v - at>>slopeShift
		at += l.slope
	}
	dst = append(dst, vecLinear)
	dst = binary.AppendVarint(dst, l.base)
	dst = binary.AppendVarint(dst, l.slope)
	dst = append(dst, byte(l.bits))
	return columnbatch.PackFORInt64(dst, res, l.base, l.bits)
}

func (s *vecStats) plainSize() int {
	if s.deltaUsable {
		return s.deltaSize
	}
	return s.forSize
}

func appendPlainVec(dst []byte, vals []int64, s *vecStats) []byte {
	if s.deltaUsable {
		dst = append(dst, vecDelta)
		dst = binary.AppendVarint(dst, vals[0])
		dst = binary.AppendVarint(dst, s.minStep)
		dst = append(dst, byte(s.stepBits))
		return columnbatch.PackDeltaInt64(dst, vals, s.minStep, s.stepBits)
	}
	dst = append(dst, byte(s.forBits))
	dst = binary.AppendVarint(dst, s.min)
	return columnbatch.PackFORInt64(dst, vals, s.min, s.forBits)
}

// runScratch splits vals into run values and run lengths minus one.
func (e *Encoder) runScratch(vals []int64, runs int) ([]int64, []int64) {
	if cap(e.runVals) < runs {
		e.runVals = make([]int64, runs)
		e.runLens = make([]int64, runs)
	}
	rv := e.runVals[:runs]
	rl := e.runLens[:runs]
	r := 0
	prev := vals[0]
	rv[0] = prev
	length := int64(0)
	for _, v := range vals[1:] {
		if v != prev {
			rl[r] = length
			r++
			rv[r] = v
			prev = v
			length = 0
			continue
		}
		length++
	}
	rl[r] = length
	return rv, rl
}

// readVec decodes a vector of n values (n >= 1) into storage from d.ints.
func (d *Decoder) readVec(r *reader, n int) []int64 {
	if r.bad || n <= 0 {
		r.bad = true
		return nil
	}
	mode := r.u8()
	if n == 1 && mode == 0 {
		out := d.takeInts(r, 1)
		v := r.varint()
		if r.bad {
			return nil
		}
		out[0] = v
		return out
	}
	if mode == vecRLE {
		runs := int(r.uvarint())
		if r.bad || runs <= 0 || runs > n {
			r.bad = true
			return nil
		}
		runVals := d.readPlainVec(r, runs)
		runLens := d.readPlainVec(r, runs)
		if r.bad {
			return nil
		}
		out := d.takeInts(r, n)
		if r.bad {
			return nil
		}
		at := 0
		for i, v := range runVals {
			length := runLens[i]
			if length < 0 || length >= int64(n-at) {
				r.bad = true
				return nil
			}
			end := at + int(length) + 1
			fill := out[at:end]
			for j := range fill {
				fill[j] = v
			}
			at = end
		}
		if at != n {
			r.bad = true
			return nil
		}
		return out
	}
	return d.readModeVec(r, mode, n)
}

func (d *Decoder) readPlainVec(r *reader, n int) []int64 {
	return d.readModeVec(r, r.u8(), n)
}

func (d *Decoder) readModeVec(r *reader, mode byte, n int) []int64 {
	if r.bad {
		return nil
	}
	switch {
	case mode <= 64:
		base := r.varint()
		bw := int(mode)
		if r.bad {
			r.bad = true
			return nil
		}
		packed := r.bytes(columnbatch.PackedByteLen(n, bw))
		if r.bad {
			return nil
		}
		out := d.takeInts(r, n)
		if r.bad {
			return nil
		}
		columnbatch.UnpackFORInt64(out, packed, base, bw)
		return out
	case mode == vecDelta:
		first := r.varint()
		minStep := r.varint()
		bw := int(r.u8())
		if r.bad || bw > 64 || n < 2 {
			r.bad = true
			return nil
		}
		packed := r.bytes(columnbatch.PackedByteLen(n-1, bw))
		if r.bad {
			return nil
		}
		out := d.takeInts(r, n)
		if r.bad {
			return nil
		}
		columnbatch.UnpackDeltaInt64(out, packed, first, minStep, bw)
		return out
	case mode == vecSkewed:
		return d.readSkewed(r, n)
	case mode == vecLinear:
		base, slope := r.varint(), r.varint()
		bw := int(r.u8())
		if r.bad || bw > 64 {
			r.bad = true
			return nil
		}
		packed := r.bytes(columnbatch.PackedByteLen(n, bw))
		if r.bad {
			return nil
		}
		out := d.takeInts(r, n)
		if r.bad {
			return nil
		}
		columnbatch.UnpackFORInt64(out, packed, base, bw)
		at := int64(0)
		for i := range out {
			out[i] += at >> slopeShift
			at += slope
		}
		return out
	default:
		r.bad = true
		return nil
	}
}
