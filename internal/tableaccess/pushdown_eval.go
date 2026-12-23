package tableaccess

import (
	"bytes"
	"fmt"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/filterterm"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// pushChunk is the most rows one selection pass covers: the columnbatch
// kernels address rows with uint16 selection vectors over at most
// MaxBatchRows rows, which also keeps a pass's columns in L1/L2.
const pushChunk = columnbatch.MaxBatchRows

// PushEval evaluates a Pushdown over row batches. It owns the scratch a pass
// needs, so a warmed evaluator allocates nothing. One evaluator serves one
// scan at a time; the Pushdown it applies may be shared.
//
// Evaluation is column-at-a-time: each term extracts its column for the rows
// still selected, then narrows the selection in one pass. An integer
// comparison runs the columnbatch int64 kernel over the extracted column
// (SIMD over a dense first column); cells the kernel cannot decide (a decimal
// spelling, another JSON kind) are compared exactly beside it and merged in.
type PushEval struct {
	sel, out, exc, tmp []uint16 // two selection buffers, kernel exceptions, merge
	vals               []int64
	nulls              []uint64
	col                columnbatch.Column
	text               []byte // decoded string cells
	proj               []byte // projected documents of lent rows
	projEnds           []int
}

func (e *PushEval) grow() {
	if cap(e.sel) < pushChunk {
		e.sel = make([]uint16, 0, pushChunk)
		e.out = make([]uint16, 0, pushChunk)
		e.exc = make([]uint16, 0, pushChunk)
		e.tmp = make([]uint16, 0, pushChunk)
		e.vals = make([]int64, pushChunk)
		e.nulls = make([]uint64, columnbatch.NullWords(pushChunk))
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
		if t.isInt && t.op <= OpGE {
			sel, err = e.selectInt(p, t, b, lo, hi, sel, dst)
		} else {
			sel, err = e.selectScalar(p, t, b, lo, hi, sel, dst)
		}
		if err != nil || len(sel) == 0 {
			return sel, err
		}
	}
	return sel, nil
}

// cell extracts row's value of term t's column.
func (e *PushEval) cell(p *Pushdown, t *pushTerm, b *RowBatch, row int) (vibejson.RawValue, error) {
	col := &p.columns[t.col]
	doc := b.Doc(row)
	if val, _, ok := topField(doc, col.name); ok {
		return vibejson.RawValue{Src: val}, nil // absent: an invalid RawValue
	}
	raw, ok, err := col.pointer.GetRaw(doc)
	if err != nil {
		return vibejson.RawValue{}, fmt.Errorf("tableaccess: row %q: %w", b.Key(row), err)
	}
	if !ok {
		return vibejson.RawValue{}, nil
	}
	return raw, nil
}

// parseFastInt64 parses canonical JSON integers up to 18 digits without
// invoking vibejson.RawValue.Int64. It rejects leading zeros (except "0"),
// "-0", floats, exponents, and >=19-digit numbers so the caller falls back.
func parseFastInt64(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if i >= len(b) {
			return 0, false
		}
	}
	c := b[i]
	if c == '0' {
		if !neg && len(b) == 1 {
			return 0, true
		}
		return 0, false
	}
	if c < '1' || c > '9' || len(b)-i > 18 {
		return 0, false
	}
	v := int64(c - '0')
	for i++; i < len(b); i++ {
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

// selectInt narrows sel by an integer comparison through the int64 kernel.
func (e *PushEval) selectInt(p *Pushdown, t *pushTerm, b *RowBatch, lo, hi int, sel, dst []uint16) ([]uint16, error) {
	n := hi - lo
	vals, nulls := e.vals[:n], e.nulls[:columnbatch.NullWords(n)]
	clear(nulls)
	exc := e.exc[:0]
	hasNulls := false
	col := &p.columns[t.col]
	colName := col.name
	isViews := len(b.views) != 0
	if sel == nil {
		for r := 0; r < n; r++ {
			row := lo + r
			var doc []byte
			if isViews {
				doc = b.views[2*row+1]
			} else {
				doc = b.data[b.off[3*row+1]:b.off[3*row+2]]
			}
			val, _, ok := topField(doc, colName)
			if ok {
				if v, fastOK := parseFastInt64(val); fastOK {
					vals[r] = v
					continue
				}
				raw := vibejson.RawValue{Src: val}
				if v, intOK := raw.Int64(); intOK {
					vals[r] = v
					continue
				}
				nulls[r>>6] |= 1 << (uint(r) & 63)
				hasNulls = true
				if k := raw.Kind(); k != document.Invalid && k != document.Null {
					exc = append(exc, uint16(r))
				}
				continue
			}
			raw, has, err := col.pointer.GetRaw(doc)
			if err != nil {
				return nil, fmt.Errorf("tableaccess: row %q: %w", b.Key(row), err)
			}
			if has {
				if v, intOK := raw.Int64(); intOK {
					vals[r] = v
					continue
				}
			}
			nulls[r>>6] |= 1 << (uint(r) & 63)
			hasNulls = true
			if has {
				if k := raw.Kind(); k != document.Invalid && k != document.Null {
					exc = append(exc, uint16(r))
				}
			}
		}
	} else {
		for _, rs := range sel {
			r := int(rs)
			row := lo + r
			var doc []byte
			if isViews {
				doc = b.views[2*row+1]
			} else {
				doc = b.data[b.off[3*row+1]:b.off[3*row+2]]
			}
			val, _, ok := topField(doc, colName)
			if ok {
				if v, fastOK := parseFastInt64(val); fastOK {
					vals[r] = v
					continue
				}
				raw := vibejson.RawValue{Src: val}
				if v, intOK := raw.Int64(); intOK {
					vals[r] = v
					continue
				}
				nulls[r>>6] |= 1 << (uint(r) & 63)
				hasNulls = true
				if k := raw.Kind(); k != document.Invalid && k != document.Null {
					exc = append(exc, rs)
				}
				continue
			}
			raw, has, err := col.pointer.GetRaw(doc)
			if err != nil {
				return nil, fmt.Errorf("tableaccess: row %q: %w", b.Key(row), err)
			}
			if has {
				if v, intOK := raw.Int64(); intOK {
					vals[r] = v
					continue
				}
			}
			nulls[r>>6] |= 1 << (uint(r) & 63)
			hasNulls = true
			if has {
				if k := raw.Kind(); k != document.Invalid && k != document.Null {
					exc = append(exc, rs)
				}
			}
		}
	}
	e.col.ViewInt64(vals, nulls, hasNulls)
	out := columnbatch.FilterInt64(kernelOp(t.op), &e.col, t.ival, sel, dst)
	if len(exc) == 0 {
		e.exc = exc
		return out, nil
	}
	kept := exc[:0]
	for _, r := range exc {
		raw, err := e.cell(p, t, b, lo+int(r))
		if err != nil {
			return nil, err
		}
		if e.compare(t, raw) {
			kept = append(kept, r)
		}
	}
	e.exc = exc
	if len(kept) == 0 {
		return out, nil
	}
	// Merge the two ascending runs.
	merged := e.tmp[:0]
	i, j := 0, 0
	for i < len(out) && j < len(kept) {
		if out[i] < kept[j] {
			merged = append(merged, out[i])
			i++
		} else {
			merged = append(merged, kept[j])
			j++
		}
	}
	merged = append(merged, out[i:]...)
	merged = append(merged, kept[j:]...)
	e.tmp = merged[:0]
	return dst[:copy(dst[:len(merged)], merged)], nil
}

// selectScalar narrows sel by a null test or a non-integer comparison.
func (e *PushEval) selectScalar(p *Pushdown, t *pushTerm, b *RowBatch, lo, hi int, sel, dst []uint16) ([]uint16, error) {
	out := dst
	test := func(r int) error {
		raw, err := e.cell(p, t, b, lo+r)
		if err != nil {
			return err
		}
		var keep bool
		switch t.op {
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
			out = append(out, uint16(r))
		}
		return nil
	}
	if sel == nil {
		for r := 0; r < hi-lo; r++ {
			if err := test(r); err != nil {
				return nil, err
			}
		}
	} else {
		for _, r := range sel {
			if err := test(int(r)); err != nil {
				return nil, err
			}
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
			switch {
			case v < t.ival:
				sign = -1
			case v > t.ival:
				sign = 1
			}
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

func kernelOp(op Op) columnbatch.CompareOp {
	switch op {
	case OpEQ:
		return columnbatch.OpEQ
	case OpNE:
		return columnbatch.OpNE
	case OpLT:
		return columnbatch.OpLT
	case OpLE:
		return columnbatch.OpLE
	case OpGT:
		return columnbatch.OpGT
	default:
		return columnbatch.OpGE
	}
}

// appendProjected appends doc's projection: the projected columns present in
// doc, in projection order, each with its original value bytes.
func (p *Pushdown) appendProjected(dst, doc []byte) ([]byte, error) {
	dst = append(dst, '{')
	first := true
	if len(p.project) > 1 && len(p.project) <= maxMultiProject {
		var starts, ends [maxMultiProject]int
		if present, ok := topFieldsInto(doc, p, &starts, &ends); ok {
			for k, c := range p.project {
				if present&(1<<uint(k)) == 0 {
					continue
				}
				if !first {
					dst = append(dst, ',')
				}
				first = false
				dst = append(dst, p.columns[c].quoted...)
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
