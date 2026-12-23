package colwire

import (
	"encoding/binary"
	"math/bits"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

// Integer vector modes. Every integer stream in a batch (values, lengths,
// kinds, dictionary codes, decimal scales, template digits) is one vector of
// a count the surrounding structure already fixes.
const (
	// Mode bytes 0 to 64 are frame of reference at that width: varint base,
	// values-base packed.
	vecDelta    = 65 // varint first, varint minimum step, u8 width, steps-minimum packed
	vecRLE      = 66 // uvarint runs, vector of run values, vector of run lengths-1
	vecFORDelta = 67 // u64 LE base, u8 width, packed zigzag delta-1 residuals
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
	forDeltaBits   uint8
	forSize        int
	deltaSize      int
	forDeltaSize   int
	deltaUsable    bool
	forDeltaUsable bool
	runsWorthwhile bool
}

func statVec(vals []int64) vecStats {
	n := len(vals)
	first := vals[0]
	if n == 1 {
		return vecStats{
			min:     first,
			max:     first,
			runs:    1,
			forSize: 1 + varintLen(first),
		}
	}
	lo, hi := first, first
	stepLo := int64(uint64(vals[1]) - uint64(first))
	stepHi := stepLo
	var orZigzag uint64
	prev := first
	same := 0
	for _, v := range vals[1:] {
		lo = min(lo, v)
		hi = max(hi, v)
		step := int64(uint64(v) - uint64(prev))
		stepLo = min(stepLo, step)
		stepHi = max(stepHi, step)
		orZigzag |= uint64((step << 1) ^ (step >> 63))
		if step == 0 {
			same++
		}
		prev = v
	}
	s := vecStats{min: lo, max: hi, minStep: stepLo, maxStep: stepHi, runs: n - same}
	s.forBits = bits.Len64(uint64(s.max) - uint64(s.min))
	s.forSize = 1 + varintLen(s.min) + columnbatch.PackedByteLen(n, s.forBits)
	s.stepBits = bits.Len64(uint64(s.maxStep) - uint64(s.minStep))
	s.deltaSize = 2 + varintLen(first) + varintLen(s.minStep) + columnbatch.PackedByteLen(n-1, s.stepBits)
	s.deltaUsable = s.deltaSize < s.forSize
	s.forDeltaBits = uint8(bits.Len64(orZigzag))
	if s.forDeltaBits < 64 {
		if packedLen, ok := BitpackByteLen(n-1, s.forDeltaBits); ok {
			s.forDeltaSize = 10 + packedLen
			best := s.forSize
			if s.deltaUsable {
				best = s.deltaSize
			}
			if s.forDeltaSize < best {
				s.forDeltaUsable = true
				s.deltaUsable = false
			}
		}
	}
	s.runsWorthwhile = s.runs*4 <= n && s.runs < n
	return s
}

// vecPlan is the chosen layout of one vector and its exact size.
type vecPlan struct {
	stats  vecStats
	rle    bool
	rv, rl vecStats
	size   int
}

func (e *Encoder) planVec(vals []int64) vecPlan {
	p := vecPlan{stats: statVec(vals)}
	p.size = p.stats.plainSize()
	if p.stats.runsWorthwhile {
		runVals, runLens := e.runScratch(vals, p.stats.runs)
		rv, rl := statVec(runVals), statVec(runLens)
		if size := 1 + uvarintLen(uint64(p.stats.runs)) + rv.plainSize() + rl.plainSize(); size < p.size {
			p.rle, p.rv, p.rl, p.size = true, rv, rl, size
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
		dst = e.appendPlainVec(dst, runVals, &p.rv)
		return e.appendPlainVec(dst, runLens, &p.rl)
	}
	return e.appendPlainVec(dst, vals, &p.stats)
}

func (s *vecStats) plainSize() int {
	if s.forDeltaUsable {
		return s.forDeltaSize
	}
	if s.deltaUsable {
		return s.deltaSize
	}
	return s.forSize
}

func (e *Encoder) appendPlainVec(dst []byte, vals []int64, s *vecStats) []byte {
	if s.forDeltaUsable {
		dst = append(dst, vecFORDelta)
		uvals := unsafe.Slice((*uint64)(unsafe.Pointer(unsafe.SliceData(vals))), len(vals))
		var ok bool
		dst, e.forDeltaScratch, _, ok = FORDeltaEncodeU64Into(dst, uvals, e.forDeltaScratch)
		if ok {
			return dst
		}
		dst = dst[:len(dst)-1]
	}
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
	case mode == vecFORDelta:
		if n < 2 || len(r.b)-r.off < 9 {
			r.bad = true
			return nil
		}
		bw := r.b[r.off+8]
		need, ok := BitpackByteLen(n-1, bw)
		if !ok || need > len(r.b)-r.off-9 {
			r.bad = true
			return nil
		}
		raw := r.bytes(9 + need)
		if r.bad {
			return nil
		}
		out := d.takeInts(r, n)
		if r.bad {
			return nil
		}
		uout := unsafe.Slice((*uint64)(unsafe.Pointer(unsafe.SliceData(out))), n)
		if _, ok := FORDeltaDecodeU64Into(uout[:0], raw, n); !ok {
			r.bad = true
			return nil
		}
		return out
	default:
		r.bad = true
		return nil
	}
}
