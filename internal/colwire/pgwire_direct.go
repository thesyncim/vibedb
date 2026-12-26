package colwire

import (
	"slices"
)

// Exported value kind constants matching the wire encoding's kind tags.
const (
	KindBool    uint8 = kindBool
	KindInt     uint8 = kindInt
	KindDecimal uint8 = kindDecimal
	KindString  uint8 = kindString
	KindSpelled uint8 = kindSpelled
	KindJSON    uint8 = kindJSON
)

// KindMask returns the bitmask of non-null value kinds present in v.
func (v *View) KindMask() uint8 { return v.mask }

// Count returns the number of non-null values of kind present in v.
func (v *View) Count(kind uint8) int {
	if int(kind) >= len(v.counts) {
		return 0
	}
	return v.counts[kind]
}

// IsUniform reports whether every row of v is non-null and holds the same kind.
func (v *View) IsUniform() (kind uint8, ok bool) {
	if v.allNull || v.bitmap != nil || v.kinds != nil || v.mask == 0 || v.mask&(v.mask-1) != 0 {
		return 0, false
	}
	for k := range uint8(kindCount) {
		if v.mask == 1<<k {
			return k, true
		}
	}
	return 0, false
}

// QuotedAt returns JSON string i including its surrounding double quotes,
// borrowed directly from the batch bytes without copying. It reports false if
// the string vector is not stored in a quoted layout.
func (s *Strings) QuotedAt(i int) ([]byte, bool) {
	if s.stride != 0 {
		start := i * s.stride
		end := start + s.stride + 1
		if end > len(s.data) {
			return nil, false
		}
		return s.data[start:end], true
	}
	if s.gap != 1 {
		return nil, false
	}
	if s.codes != nil {
		i = int(s.codes[i])
	}
	start := 0
	if i > 0 {
		start = int(s.ends[i-1])
	}
	end := int(s.ends[i]) + 1
	if end > len(s.data) {
		return nil, false
	}
	return s.data[start:end], true
}

// DecimalFloat64 converts mantissa * 10^-scale to IEEE-754 float64 using the
// same table as Decoder.Column so direct binary float8 output matches exactly.
func DecimalFloat64(mantissa int64, scale int) float64 {
	if scale >= 0 && scale < len(pow10) {
		return float64(mantissa) / pow10[scale]
	}
	return float64(mantissa)
}

// RewindJSON resets v's JSON and child column cursors for sequential streaming
// via AppendNextJSON.
func (v *View) RewindJSON() { v.rewind() }

// AppendNextJSON renders the next JSON value of v directly into dst without
// materializing a query.Cell, stopping once len(dst) > limit.
func (v *View) AppendNextJSON(dst []byte, limit int) []byte {
	if v.json == nil {
		return dst
	}
	return v.json.appendNext(dst, limit)
}

// AppendDecimal renders mantissa * 10^-scale directly into dst using the same
// fast paths as single-shape JSON rendering. Caller ensures cap(dst)-len(dst) >= 48
// or AppendDecimal grows dst.
func AppendDecimal(dst []byte, mantissa int64, scale int) []byte {
	dst = slices.Grow(dst, 48)
	n := putDecimal(dst[len(dst):cap(dst)], mantissa, scale)
	return dst[:len(dst)+n]
}

// FlatJSONPlan is a precompiled single-shape (including nested single-shape)
// JSON renderer that writes directly into a caller's destination buffer (for
// example a PostgreSQL DataRow send buffer) without allocating an intermediate
// JSON byte slice or query.Cell slice.
type FlatJSONPlan struct {
	steps   [16]flatStep
	nsteps  int
	tail    [32]byte
	tailLen int
	maxRow  int
	rows    int
}

// MaxRowBytes returns a safe upper bound on any single rendered row.
func (p *FlatJSONPlan) MaxRowBytes() int { return p.maxRow }

// InitFlatJSONPlan prepares p to render column col directly row-by-row.
// It returns false if col is not a single-shape flat/nested JSON column.
func (d *Decoder) InitFlatJSONPlan(col int, p *FlatJSONPlan) bool {
	if col < 0 || col >= len(d.cols) {
		return false
	}
	v := &d.cols[col]
	if v.allNull || v.bitmap != nil || v.kinds != nil || v.mask != 1<<kindJSON || v.json == nil {
		return false
	}
	j := v.json
	n := d.rows
	if n == 0 || j.n != n || j.text.n != 0 || len(j.used) != 1 {
		return false
	}
	v.rewind()
	*p = FlatJSONPlan{rows: n}
	var pendingBuf [64]byte
	pending := pendingBuf[:0]
	var staticBytes int64
	var maxVarBytes int64

	emitStep := func(mode uint8, cv *View, maxVar int64) bool {
		if len(pending) > 32 || p.nsteps >= len(p.steps) {
			return false
		}
		st := &p.steps[p.nsteps]
		st.mode = mode
		st.fragLen = uint8(len(pending))
		copy(st.frag[:], pending)
		st.view = cv
		st.prevEnd = 0
		p.nsteps++
		staticBytes += int64(len(pending))
		pending = pending[:0]
		maxVarBytes += maxVar
		return true
	}

	var flatten func(jc *JSONColumn, depth int) bool
	flatten = func(jc *JSONColumn, depth int) bool {
		if depth >= maxShredDepth || jc.n != n || jc.text.n != 0 || len(jc.used) != 1 {
			return false
		}
		for _, id := range jc.ids[:n] {
			if id != 2 {
				return false
			}
		}
		s := &jc.shapes[jc.used[0]]
		if len(s.keys) == 0 {
			pending = append(pending, '{', '}')
			return true
		}
		at := int32(0)
		for i, end := range s.ends {
			frag := s.frags[at:end]
			at = end
			cv := &jc.cols[s.cols[i]]
			if cv.rows != n {
				return false
			}
			pending = append(pending, frag...)
			switch cv.render {
			case renderJSON:
				if !flatten(cv.json, depth+1) {
					return false
				}
			case renderBool:
				if !emitStep(renderBool, cv, 5) {
					return false
				}
			case renderInt:
				if !emitStep(renderInt, cv, 20) {
					return false
				}
			case renderDecimal:
				if !emitStep(renderDecimal, cv, 42) {
					return false
				}
			case renderFixed:
				if !emitStep(renderFixed, cv, int64(cv.strs.stride+1)) {
					return false
				}
			case renderDict:
				maxLen := int64(0)
				prev := int64(0)
				for _, e := range cv.strs.ends {
					if l := e + 1 - prev; l > maxLen {
						maxLen = l
					}
					prev = e
				}
				if !emitStep(renderDict, cv, maxLen) {
					return false
				}
			case renderPlain:
				maxLen := int64(0)
				prev := int64(0)
				for _, e := range cv.strs.ends {
					if l := e + 1 - prev; l > maxLen {
						maxLen = l
					}
					prev = e
				}
				if !emitStep(renderPlain, cv, maxLen) {
					return false
				}
			default:
				return false
			}
		}
		pending = append(pending, '}')
		return true
	}

	if !flatten(j, 0) || p.nsteps == 0 || len(pending) > 32 {
		return false
	}
	p.tailLen = len(pending)
	copy(p.tail[:], pending)
	staticBytes += int64(p.tailLen)
	total := staticBytes + maxVarBytes
	if total < 0 || total > int64(maxInt-64) {
		return false
	}
	p.maxRow = int(total)
	return true
}

// AppendRow renders row i of the compiled flat/nested JSON column directly into
// dst, growing dst once if needed so inline word copies stay in bounds. Rows
// must be rendered sequentially (0..n-1) when any leaf field uses renderPlain.
func (p *FlatJSONPlan) AppendRow(dst []byte, i int) []byte {
	need := p.maxRow + 64
	if cap(dst)-len(dst) < need {
		dst = slices.Grow(dst, need)
	}
	base := len(dst)
	buf := dst[base : base+need]
	pos := 0
	for k := range p.nsteps {
		st := &p.steps[k]
		*(*[32]byte)(buf[pos : pos+32]) = st.frag
		pos += int(st.fragLen)
		v := st.view
		switch st.mode {
		case renderBool:
			if v.bools[i] != 0 {
				*(*[4]byte)(buf[pos : pos+4]) = [4]byte{'t', 'r', 'u', 'e'}
				pos += 4
			} else {
				*(*[5]byte)(buf[pos : pos+5]) = [5]byte{'f', 'a', 'l', 's', 'e'}
				pos += 5
			}
		case renderInt:
			pos += putInt(buf[pos:], v.ints[i])
		case renderDecimal:
			pos += putDecimal(buf[pos:], v.mantissas[i], int(v.scales[i]))
		case renderFixed:
			stride := v.strs.stride
			s := i * stride
			w := stride + 1
			if w <= 32 && s+32 <= len(v.strs.data) {
				*(*[32]byte)(buf[pos : pos+32]) = *(*[32]byte)(v.strs.data[s:])
			} else if w <= 64 && s+64 <= len(v.strs.data) {
				*(*[64]byte)(buf[pos : pos+64]) = *(*[64]byte)(v.strs.data[s:])
			} else {
				copy(buf[pos:], v.strs.data[s:s+w])
			}
			pos += w
		case renderDict:
			code := int(v.strs.codes[i])
			s := 0
			if code > 0 {
				s = int(v.strs.ends[code-1])
			}
			e := int(v.strs.ends[code]) + 1
			pos += copySrcFast(buf[pos:], v.strs.data, s, e)
		case renderPlain:
			e := int(v.strs.ends[i])
			pos += copySrcFast(buf[pos:], v.strs.data, st.prevEnd, e+1)
			st.prevEnd = e
		}
	}
	*(*[32]byte)(buf[pos : pos+32]) = p.tail
	pos += p.tailLen
	return dst[:base+pos]
}

type multiFlatStep struct {
	mode    uint8
	fragLen uint8
	frag    [32]byte
	view    *View
	colIdx  int32
}

type multiFlatShape struct {
	steps   [16]multiFlatStep
	nsteps  int
	tail    [32]byte
	tailLen int
	maxRow  int
}

// MultiJSONPlan is a precompiled multi-shape flat JSON object renderer that
// reuses caller-owned shape metadata and per-field cursors across batches so
// multi-shape JSON columns stream directly into a PostgreSQL DataRow buffer
// with zero warm allocations.
type MultiJSONPlan struct {
	shapes []multiFlatShape
	colPos []int
	ids    []int64
	rows   int
}

// Release drops references to the last decoded batch while retaining capacity.
func (p *MultiJSONPlan) Release() {
	for i := range p.shapes {
		for k := range p.shapes[i].nsteps {
			p.shapes[i].steps[k].view = nil
		}
		p.shapes[i].nsteps = 0
	}
	p.ids = nil
	p.rows = 0
}

// InitMultiJSONPlan prepares p to render a multi-shape flat JSON object column
// directly row-by-row. It returns false if col is not a uniform column of flat
// objects (for example if it contains arrays, nested objects, nulls, mixed
// kinds, or unshredded JSON text).
func (d *Decoder) InitMultiJSONPlan(col int, p *MultiJSONPlan) bool {
	if col < 0 || col >= len(d.cols) {
		return false
	}
	v := &d.cols[col]
	if v.allNull || v.bitmap != nil || v.kinds != nil || v.mask != 1<<kindJSON || v.json == nil {
		return false
	}
	j := v.json
	n := d.rows
	if n == 0 || j.n != n || j.text.n != 0 || len(j.used) < 2 || len(j.used) > 256 {
		return false
	}
	for _, id := range j.ids[:n] {
		if id < 2 || int(id-2) >= len(j.used) {
			return false
		}
	}
	v.rewind()
	p.shapes = slices.Grow(p.shapes[:0], len(j.used))[:len(j.used)]
	p.colPos = slices.Grow(p.colPos[:0], len(j.cols))[:len(j.cols)]
	clear(p.colPos)
	ok := false
	defer func() {
		if !ok {
			p.Release()
		}
	}()

	var pendingBuf [64]byte
	for si, shapeIdx := range j.used {
		s := &j.shapes[shapeIdx]
		sp := &p.shapes[si]
		sp.nsteps = 0
		sp.tailLen = 0
		sp.maxRow = 0
		if len(s.keys) == 0 {
			sp.tail[0], sp.tail[1] = '{', '}'
			sp.tailLen = 2
			sp.maxRow = 2
			continue
		}
		if len(s.ends) > len(sp.steps) {
			return false
		}
		pending := pendingBuf[:0]
		var staticBytes, maxVarBytes int64
		at := int32(0)
		for i, end := range s.ends {
			frag := s.frags[at:end]
			at = end
			if len(frag) > 32 {
				return false
			}
			ci := s.cols[i]
			cv := &j.cols[ci]
			pending = append(pending, frag...)
			if len(pending) > 32 {
				return false
			}
			var maxVar int64
			switch cv.render {
			case renderBool:
				maxVar = 5
			case renderInt:
				maxVar = 20
			case renderDecimal:
				maxVar = 42
			case renderFixed:
				maxVar = int64(cv.strs.stride + 1)
			case renderDict, renderPlain:
				prev := int64(0)
				for _, e := range cv.strs.ends {
					if l := e + 1 - prev; l > maxVar {
						maxVar = l
					}
					prev = e
				}
			default:
				return false
			}
			st := &sp.steps[sp.nsteps]
			st.mode = cv.render
			st.fragLen = uint8(len(pending))
			copy(st.frag[:], pending)
			st.view = cv
			st.colIdx = ci
			sp.nsteps++
			staticBytes += int64(len(pending))
			pending = pending[:0]
			maxVarBytes += maxVar
		}
		pending = append(pending, '}')
		if len(pending) > 32 {
			return false
		}
		sp.tailLen = len(pending)
		copy(sp.tail[:], pending)
		staticBytes += int64(sp.tailLen)
		total := staticBytes + maxVarBytes
		if total < 0 || total > int64(maxInt-64) {
			return false
		}
		sp.maxRow = int(total)
	}
	p.ids = j.ids[:n]
	p.rows = n
	ok = true
	return true
}

// AppendRow renders row i of the compiled multi-shape flat JSON column directly
// into dst. Rows must be rendered sequentially (0..n-1) so shared per-field
// cursors advance in lockstep with the column vectors.
func (p *MultiJSONPlan) AppendRow(dst []byte, i int) []byte {
	sp := &p.shapes[p.ids[i]-2]
	need := sp.maxRow + 64
	if cap(dst)-len(dst) < need {
		dst = slices.Grow(dst, need)
	}
	base := len(dst)
	buf := dst[base : base+need]
	pos := 0
	colPos := p.colPos
	steps := sp.steps[:sp.nsteps]
	for k := range steps {
		st := &steps[k]
		*(*[32]byte)(buf[pos : pos+32]) = st.frag
		pos += int(st.fragLen)
		v := st.view
		ci := st.colIdx
		idx := colPos[ci]
		colPos[ci] = idx + 1
		switch st.mode {
		case renderBool:
			if v.bools[idx] != 0 {
				*(*[4]byte)(buf[pos : pos+4]) = [4]byte{'t', 'r', 'u', 'e'}
				pos += 4
			} else {
				*(*[5]byte)(buf[pos : pos+5]) = [5]byte{'f', 'a', 'l', 's', 'e'}
				pos += 5
			}
		case renderInt:
			pos += putInt(buf[pos:], v.ints[idx])
		case renderDecimal:
			pos += putDecimal(buf[pos:], v.mantissas[idx], int(v.scales[idx]))
		case renderFixed:
			stride := v.strs.stride
			s := idx * stride
			w := stride + 1
			if w <= 32 && s+32 <= len(v.strs.data) {
				*(*[32]byte)(buf[pos : pos+32]) = *(*[32]byte)(v.strs.data[s:])
			} else if w <= 64 && s+64 <= len(v.strs.data) {
				*(*[64]byte)(buf[pos : pos+64]) = *(*[64]byte)(v.strs.data[s:])
			} else {
				copy(buf[pos:], v.strs.data[s:s+w])
			}
			pos += w
		case renderDict:
			code := int(v.strs.codes[idx])
			s := 0
			if code > 0 {
				s = int(v.strs.ends[code-1])
			}
			e := int(v.strs.ends[code]) + 1
			pos += copySrcFast(buf[pos:], v.strs.data, s, e)
		case renderPlain:
			s := 0
			if idx > 0 {
				s = int(v.strs.ends[idx-1])
			}
			e := int(v.strs.ends[idx]) + 1
			pos += copySrcFast(buf[pos:], v.strs.data, s, e)
		}
	}
	*(*[32]byte)(buf[pos : pos+32]) = sp.tail
	pos += sp.tailLen
	return dst[:base+pos]
}
