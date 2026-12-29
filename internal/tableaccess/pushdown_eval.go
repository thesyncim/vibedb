package tableaccess

import (
	"bytes"
	"cmp"
	"fmt"
	"math/bits"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/internal/filterterm"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// pushChunk is the most rows one selection pass covers: selection vectors
// address rows with uint16 indices over at most MaxBatchRows rows, which
// also keeps a pass's scratch in L1/L2.
const pushChunk = columnbatch.MaxBatchRows

// PushEval evaluates a Pushdown over row batches. It owns the scratch a pass
// needs, so a warmed evaluator allocates nothing. One evaluator serves one
// scan at a time; the Pushdown it applies may be shared.
//
// Evaluation is column-at-a-time: each term extracts its column for the rows
// still selected and narrows the selection in one fused pass. Cells whose
// spelling is not a canonical <=18-digit integer (decimals, overflow, other
// JSON kinds) are compared exactly inline in row order.
type PushEval struct {
	sel, out []uint16 // alternating selection buffers
	text     []byte   // decoded string cells
	proj     []byte   // projected documents of lent rows
	projEnds []int
}

func (e *PushEval) grow() {
	if cap(e.sel) < pushChunk {
		e.sel = make([]uint16, 0, pushChunk)
		e.out = make([]uint16, 0, pushChunk)
	}
}

// Apply filters rows [from, b.Len()) of b by p, keeping survivors in order,
// and projects them. Rows before from are left alone, so a backend can
// filter each run of rows as it appends them. A nil p keeps every row.
func (e *PushEval) Apply(p *Pushdown, b *RowBatch, from int) error {
	if p == nil || from >= b.Len() {
		return nil
	}
	if len(p.terms) != 0 {
		e.grow()
		w := from
		for lo := from; lo < b.Len(); lo += pushChunk {
			hi := min(lo+pushChunk, b.Len())
			sel, err := e.selectChunk(p, b, lo, hi)
			if err != nil {
				return err
			}
			for _, r := range sel {
				b.moveRow(w, lo+int(r))
				w++
			}
		}
		b.truncate(w)
	}
	if p.project != nil {
		return e.project(p, b, from)
	}
	return nil
}

// selectChunk returns the chunk-relative rows of [lo, hi) every term keeps.
// Terms alternate between two selection buffers, reading one and writing
// the other.
func (e *PushEval) selectChunk(p *Pushdown, b *RowBatch, lo, hi int) ([]uint16, error) {
	var sel []uint16 // nil: every row of the chunk
	for ti := range p.terms {
		t := &p.terms[ti]
		dst := e.sel[:0]
		if ti&1 == 1 {
			dst = e.out[:0]
		}
		var err error
		sel, err = e.selectTerm(p, t, b, lo, hi, sel, dst)
		if err != nil || len(sel) == 0 {
			return sel, err
		}
	}
	return sel, nil
}

// parseFastInt64 parses canonical JSON integers up to 18 digits without
// invoking vibejson.RawValue.Int64. It rejects leading zeros (except "0"),
// "-0", floats, exponents, and >=19-digit numbers so the caller falls back.
func parseFastInt64(b []byte) (int64, bool) {
	n := len(b)
	if n == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if n == 1 {
			return 0, false
		}
	}
	c := b[i]
	if c == '0' {
		return 0, !neg && n == 1
	}
	if c < '1' || c > '9' || n-i > 18 {
		return 0, false
	}
	v := int64(c - '0')
	for i++; i < n; i++ {
		d := b[i] - '0'
		if d > 9 {
			return 0, false
		}
		v = v*10 + int64(d)
	}
	if neg {
		return -v, true
	}
	return v, true
}

// flushBatch applies p to b and delivers any surviving rows to sink.
func (e *PushEval) flushBatch(p *Pushdown, b *RowBatch, sink Sink) error {
	if err := e.Apply(p, b, 0); err != nil {
		return err
	}
	if b.Len() == 0 {
		return nil
	}
	return sink(b)
}

func selCount(lo, hi int, sel []uint16) int {
	if sel == nil {
		return hi - lo
	}
	return len(sel)
}

func selRow(lo, idx int, sel []uint16) (uint16, int) {
	if sel == nil {
		rs := uint16(idx)
		return rs, lo + idx
	}
	rs := sel[idx]
	return rs, lo + int(rs)
}

// selectTerm narrows sel by t. Canonical <=18-digit integer comparisons are
// parsed and compared in registers without materializing a column buffer; all
// other cells and predicates evaluate inline.
func (e *PushEval) selectTerm(p *Pushdown, t *pushTerm, b *RowBatch, lo, hi int, sel, dst []uint16) ([]uint16, error) {
	col := &p.columns[t.col]
	colName := col.name
	op := t.op
	ival := t.ival
	intFast := t.isInt && op <= OpGE
	out := dst
	isViews := len(b.views) != 0
	count := selCount(lo, hi, sel)
	for idx := 0; idx < count; idx++ {
		rs, row := selRow(lo, idx, sel)
		var doc []byte
		if isViews {
			doc = b.views[2*row+1]
		} else {
			doc = b.data[b.off[3*row+1]:b.off[3*row+2]]
		}
		var raw vibejson.RawValue
		if val, found, ok := topField(doc, colName); ok {
			if found {
				if intFast {
					if v, fastOK := parseFastInt64(val); fastOK {
						if acceptSign(op, cmp.Compare(v, ival)) {
							out = append(out, rs)
						}
						continue
					}
				}
				raw.Src = val
			} else if op != OpIsNull {
				continue
			}
		} else {
			var has bool
			var err error
			raw, has, err = col.pointer.GetRaw(doc)
			if err != nil {
				return nil, fmt.Errorf("tableaccess: row %q: %w", b.Key(row), err)
			}
			if !has {
				raw = vibejson.RawValue{}
			}
		}
		var keep bool
		switch op {
		case OpIsNull:
			k := raw.Kind()
			keep = k == document.Invalid || k == document.Null
		case OpNotNull:
			k := raw.Kind()
			keep = k != document.Invalid && k != document.Null
		default:
			keep = e.compare(t, raw)
		}
		if keep {
			out = append(out, rs)
		}
	}
	return out, nil
}

// kindRank orders JSON kinds as the query engine does.
func kindRank(k document.Kind) int {
	switch k {
	case document.Null:
		return 0
	case document.Bool:
		return 1
	case document.Number:
		return 2
	case document.String:
		return 3
	default:
		return 4
	}
}

func litRank(k LitKind) int {
	switch k {
	case LitNull:
		return 0
	case LitBool:
		return 1
	case LitNumber:
		return 2
	default:
		return 3
	}
}

// compare decides one cell against a comparison term exactly as the query
// engine's scalar comparison does. An absent or null cell satisfies nothing.
func (e *PushEval) compare(t *pushTerm, raw vibejson.RawValue) bool {
	k := raw.Kind()
	if k == document.Invalid || k == document.Null {
		return false
	}
	sign := 0
	cr, lr := kindRank(k), litRank(t.kind)
	switch {
	case cr < lr:
		sign = -1
	case cr > lr:
		sign = 1
	case t.kind == LitBool:
		v, _ := raw.Bool()
		switch {
		case v == t.bval:
		case !v:
			sign = -1
		default:
			sign = 1
		}
	case t.kind == LitNumber:
		if v, ok := raw.Int64(); ok && t.isInt {
			sign = cmp.Compare(v, t.ival)
		} else {
			sign = filterterm.CompareValidatedJSONNumbers(raw.Src, t.lit)
		}
	default: // LitString
		s, clean := raw.StringBytes()
		if !clean {
			text, ok, err := raw.AppendText(e.text[:0])
			if !ok || err != nil {
				text = raw.Src
			}
			e.text, s = text, text
		}
		if t.op == OpEQ {
			return bytes.Equal(s, t.lit)
		}
		if t.op == OpNE {
			return !bytes.Equal(s, t.lit)
		}
		sign = bytes.Compare(s, t.lit)
	}
	return acceptSign(t.op, sign)
}

func acceptSign(op Op, sign int) bool {
	switch op {
	case OpEQ:
		return sign == 0
	case OpNE:
		return sign != 0
	case OpLT:
		return sign < 0
	case OpLE:
		return sign <= 0
	case OpGT:
		return sign > 0
	default: // OpGE
		return sign >= 0
	}
}

// appendProjected appends doc's projection: the projected columns present in
// doc, in projection order, each with its original value bytes.
func (p *Pushdown) appendProjected(dst, doc []byte) ([]byte, error) {
	dst = append(dst, '{')
	first := true
	if pf := p.projFast; pf != nil {
		var starts, ends [maxMultiProject]int
		if present, ok := pf.topFieldsInto(doc, &starts, &ends); ok {
			for mask := present; mask != 0; mask &= mask - 1 {
				k := bits.TrailingZeros16(mask)
				if !first {
					dst = append(dst, ',')
				}
				first = false
				dst = append(dst, pf.quoted[k]...)
				dst = append(dst, doc[starts[k]:ends[k]]...)
			}
			return append(dst, '}'), nil
		}
	}
	for _, c := range p.project {
		col := &p.columns[c]
		val, found, ok := topField(doc, col.name)
		if !ok {
			raw, has, err := col.pointer.GetRaw(doc)
			if err != nil {
				return dst, err
			}
			val, found = raw.Src, has
		}
		if !found {
			continue
		}
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = append(dst, col.quoted...)
		dst = append(dst, val...)
	}
	return append(dst, '}'), nil
}

// project rewrites rows [from, b.Len()) to their projections. An owned row
// is rewritten in place: a projection keeps a subset of the members with
// their original value bytes and minimal key spellings, so it never
// outgrows the document. A lent row is pointed at the evaluator's arena.
func (e *PushEval) project(p *Pushdown, b *RowBatch, from int) error {
	n := b.Len()
	if len(b.views) != 0 {
		e.proj, e.projEnds = e.proj[:0], e.projEnds[:0]
		for i := from; i < n; i++ {
			var err error
			if e.proj, err = p.appendProjected(e.proj, b.views[2*i+1]); err != nil {
				return fmt.Errorf("tableaccess: row %q: %w", b.Key(i), err)
			}
			e.projEnds = append(e.projEnds, len(e.proj))
		}
		start := 0
		for i := from; i < n; i++ {
			end := e.projEnds[i-from]
			b.views[2*i+1] = e.proj[start:end:end]
			start = end
		}
		return nil
	}
	for i := from; i < n; i++ {
		docStart, docEnd := b.off[3*i+1], b.off[3*i+2]
		var err error
		if e.proj, err = p.appendProjected(e.proj[:0], b.data[docStart:docEnd]); err != nil {
			return fmt.Errorf("tableaccess: row %q: %w", b.Key(i), err)
		}
		if uint32(len(e.proj)) > docEnd-docStart {
			continue // not reachable for a valid document; keep it whole
		}
		b.off[3*i+2] = docStart + uint32(copy(b.data[docStart:docEnd], e.proj))
	}
	return nil
}
