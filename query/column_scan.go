package query

import (
	"bytes"
	"hash/maphash"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// colInterner numbers the distinct strings of a run's keys, so joining,
// grouping and testing equality compare integers.
type colInterner struct {
	seed   maphash.Seed
	table  []int32 // 1 + index into dict
	hashes []uint32
	dict   []colString
	arena  byteSlabArena

	// digits finds the strings of a stored digit pattern by their number.
	digits   []colDigits
	patterns int
	spelled  []byte
}

// colDigits numbers strings spelled prefix, a number in width digits, suffix.
type colDigits struct {
	prefix, suffix []byte
	width          int
	ids            []int32 // 1 + the id of the string with that number
}

func (t *colInterner) reset() {
	for i := range t.digits[:t.patterns] {
		clear(t.digits[i].ids)
	}
	t.patterns = 0
	if len(t.dict) != 0 {
		clear(t.table)
		clear(t.dict)
	}
	t.hashes, t.dict = t.hashes[:0], t.dict[:0]
	t.arena.reset()
}

func (t *colInterner) id(s colString) int64 {
	if 2*len(t.dict) >= len(t.table) {
		t.grow()
	}
	h := uint32(maphash.Bytes(t.seed, s.text))
	mask := uint32(len(t.table) - 1)
	for at := h & mask; ; at = (at + 1) & mask {
		i := t.table[at]
		if i == 0 {
			t.dict = append(t.dict, colCopyString(&t.arena, s))
			t.hashes = append(t.hashes, h)
			t.table[at] = int32(len(t.dict))
			return int64(len(t.dict) - 1)
		}
		if t.hashes[i-1] == h && string(t.dict[i-1].text) == string(s.text) {
			return int64(i - 1)
		}
	}
}

func (t *colInterner) grow() {
	if t.table == nil {
		t.seed = maphash.MakeSeed()
	}
	t.table = make([]int32, max(256, 2*len(t.table)))
	mask := uint32(len(t.table) - 1)
	for i, h := range t.hashes {
		at := h & mask
		for t.table[at] != 0 {
			at = (at + 1) & mask
		}
		t.table[at] = int32(i + 1)
	}
}

func (t *colInterner) bytes() int64 {
	size := int64(4*cap(t.table)+4*cap(t.hashes)+48*cap(t.dict)) + int64(t.arena.cap())
	for i := range t.digits {
		size += 4 * int64(cap(t.digits[i].ids))
	}
	return size
}

// numbered writes the ids of b's strings to out without spelling those it knows.
// It reports false for a pattern that needs unescaping or lacks its quotes.
func (t *colInterner) numbered(b *storeio.ColumnBlock, out []int64) bool {
	var d *colDigits
	for i := range t.digits[:t.patterns] {
		p := &t.digits[i]
		if p.width == b.Width && bytes.Equal(p.prefix, b.Prefix) && bytes.Equal(p.suffix, b.Suffix) {
			d = p
			break
		}
	}
	if d == nil {
		if len(b.Prefix) == 0 || b.Prefix[0] != '"' || len(b.Suffix) == 0 ||
			bytes.IndexByte(b.Prefix, '\\') >= 0 || bytes.IndexByte(b.Suffix, '\\') >= 0 {
			return false
		}
		if t.patterns == len(t.digits) {
			t.digits = append(t.digits, colDigits{})
		}
		d = &t.digits[t.patterns]
		t.patterns++
		d.prefix, d.suffix = append(d.prefix[:0], b.Prefix...), append(d.suffix[:0], b.Suffix...)
		d.width = b.Width
	}
	for i, v := range b.Ints[:b.Count] {
		if uint64(v) < uint64(len(d.ids)) && d.ids[v] != 0 {
			out[i] = int64(d.ids[v] - 1)
			continue
		}
		t.spelled = appendColDigits(t.spelled[:0], b, v)
		id := t.id(colString{raw: t.spelled, text: t.spelled[1 : len(t.spelled)-1]})
		// The table stays within a few entries for each string that was seen.
		if uint64(v) >= uint64(len(d.ids)) && uint64(v) < uint64(4*len(t.dict)+4096) {
			d.ids = append(d.ids, make([]int32, int(v)+1-len(d.ids)/2)...)
		}
		if uint64(v) < uint64(len(d.ids)) {
			d.ids[v] = int32(id + 1)
		}
		out[i] = id
	}
	return true
}

// appendColDigits spells the value v of a digit block.
func appendColDigits(dst []byte, b *storeio.ColumnBlock, v int64) []byte {
	dst = append(dst, b.Prefix...)
	var digits [20]byte
	text := strconv.AppendUint(digits[:0], uint64(v), 10)
	for range b.Width - len(text) {
		dst = append(dst, '0')
	}
	return append(append(dst, text...), b.Suffix...)
}

// intern rewrites v's codes to the interner's. ids and ints are v's to reuse.
func (t *colInterner) intern(v *colVec, n int, ids, ints *[]int64) {
	if v.interned {
		return
	}
	if v.constant {
		n = 1
	}
	out := colGrow(*ints, n)
	*ints = out
	if len(v.dict) > 2*n {
		for r, code := range v.ints[:n] {
			out[r] = 0
			if v.nulls == nil || !v.nulls[r] {
				out[r] = t.id(v.dict[code])
			}
		}
	} else {
		known := colGrow(*ids, len(v.dict))
		*ids = known
		for i := range known {
			known[i] = -1
		}
		for r, code := range v.ints[:n] {
			out[r] = 0
			if v.nulls != nil && v.nulls[r] {
				continue
			}
			if known[code] < 0 {
				known[code] = t.id(v.dict[code])
			}
			out[r] = known[code]
		}
	}
	v.ints, v.dict, v.interned, v.lines = out, t.dict, true, nil
}

func colCopyString(arena *byteSlabArena, s colString) colString {
	if s.raw == nil {
		return colString{text: arena.appendBytes(s.text)}
	}
	raw := arena.appendBytes(s.raw)
	if s.text == nil {
		return colString{raw: raw}
	}
	if len(raw) == len(s.text)+2 {
		return colString{raw: raw, text: raw[1 : len(raw)-1]}
	}
	return colString{raw: raw, text: arena.appendBytes(s.text)}
}

// colReader turns the column blocks of one projected column into vectors.
type colReader struct {
	typ colType
	key bool // read as interned ids where that is cheaper

	unlisted bool // needs no dictionary if the strings are colLines

	// eqExpr, when non-nil, is the sole constant colText expression that
	// s.filter.preds compares this slot against (OpEq / OpNe), allowing
	// ColumnBlockDigits blocks to match by integer without formatting strings.
	eqExpr *colExpr

	ints  []int64
	dense []int64 // a value or code per value, before the rows without one
	nulls []bool
	holes []bool // per value or dictionary entry: a stored null
	dict  []colString
	ids   []int64
	data  []byte
	lines colLines
}

// read decodes b, whose storage it borrows.
func (c *colReader) read(texts *colInterner, b *storeio.ColumnBlock, rows int) (colVec, error) {
	c.data, c.dict, c.lines = c.data[:0], c.dict[:0], colLines{}
	if b.Kind == storeio.ColumnBlockMissing {
		c.ints, c.nulls = colGrow(c.ints, rows), colGrow(c.nulls, rows)
		clear(c.ints)
		for r := range c.nulls {
			c.nulls[r] = true
		}
		return colVec{ints: c.ints, nulls: c.nulls}, nil
	}
	var values []int64
	holes, err := false, error(nil)
	interned := false
	digitEq := false
	if c.key && c.typ.kind == colText && b.Kind == storeio.ColumnBlockDigits {
		c.dense = colGrow(c.dense, b.Count)
		interned = texts.numbered(b, c.dense)
	} else if c.eqExpr != nil && b.Kind == storeio.ColumnBlockDigits &&
		!c.eqExpr.konstN && c.eqExpr.out.nulls == nil && len(c.eqExpr.out.dict) > 0 {
		digitEq = c.readDigitEq(b, c.eqExpr.out.dict[c.eqExpr.out.ints[0]].text)
	}
	if interned || digitEq {
		values = c.dense
	} else if c.typ.dictionary() {
		values, holes, err = c.strings(b)
	} else {
		values, holes, err = c.numbers(b)
	}
	if err != nil {
		return colVec{}, err
	}
	out := colVec{ints: values, dict: c.dict}
	if len(c.lines.spans) != 0 {
		out.lines = &c.lines
	}
	if interned {
		out.dict, out.interned = texts.dict, true
	}
	switch {
	case b.Nulls != nil:
		c.ints, c.nulls = colGrow(c.ints, rows), colGrow(c.nulls, rows)
		at := 0
		for r := range c.ints {
			c.ints[r], c.nulls[r] = 0, true
			if b.Nulls[r>>6]&(1<<(r&63)) == 0 {
				c.ints[r], c.nulls[r] = values[at], holes && c.holes[at]
				at++
			}
		}
		out.ints, out.nulls = c.ints, c.nulls
	case holes:
		out.nulls = c.holes[:rows]
	}
	return out, nil
}

// numbers decodes b as integers or booleans. holes reports a stored null.
func (c *colReader) numbers(b *storeio.ColumnBlock) (values []int64, holes bool, err error) {
	parse := func(raw []byte) (int64, bool, bool) {
		if c.typ.kind == colBool {
			switch string(raw) {
			case "true":
				return 1, false, true
			case "false":
				return 0, false, true
			}
		} else if v, ok := parseSimpleCanonicalJSONInt64(raw); ok {
			return v, false, true
		}
		return 0, true, string(raw) == "null"
	}
	switch b.Kind {
	case storeio.ColumnBlockInts:
		if c.typ.kind != colInt {
			return nil, false, errColumnPlan
		}
		return b.Ints[:b.Count], false, nil
	case storeio.ColumnBlockNullInts:
		if c.typ.kind != colInt {
			return nil, false, errColumnPlan
		}
		c.holes = b.IsNull
		return b.Ints[:b.Count], true, nil
	case storeio.ColumnBlockDict:
		c.ids = colGrow(c.ids, len(b.Entries))
		c.nulls = colGrow(c.nulls, len(b.Entries))
		for i, raw := range b.Entries {
			v, null, ok := parse(raw)
			if !ok {
				return nil, false, errColumnPlan
			}
			c.ids[i], c.nulls[i], holes = v, null, holes || null
		}
		c.dense = colGrow(c.dense, b.Count)
		for i, code := range b.Codes[:b.Count] {
			c.dense[i] = c.ids[code]
		}
		if holes {
			c.holes = colGrow(c.holes, b.Count)
			for i, code := range b.Codes[:b.Count] {
				c.holes[i] = c.nulls[code]
			}
		}
		return c.dense, holes, nil
	case storeio.ColumnBlockJSON:
		c.dense, c.holes = colGrow(c.dense, b.Count), colGrow(c.holes, b.Count)
		for i, span := range b.Spans[:b.Count] {
			v, null, ok := parse(b.Data[span.Start:span.End])
			if !ok {
				return nil, false, errColumnPlan
			}
			c.dense[i], c.holes[i], holes = v, null, holes || null
		}
		return c.dense, holes, nil
	}
	return nil, false, errColumnPlan
}

// readLines makes a dictionary of b's values if they are strings in one piece
// and none has an escape.
func (c *colReader) readLines(b *storeio.ColumnBlock) bool {
	spans := b.Spans[:b.Count]
	first, last := spans[0].Start, spans[len(spans)-1].End
	if last < first || bytes.IndexByte(b.Data[first:last], '\\') >= 0 {
		return false
	}
	end := first
	for _, span := range spans {
		if span.Start != end || span.End < span.Start+2 || b.Data[span.Start] != '"' {
			return false
		}
		end = span.End
	}
	if !c.unlisted {
		c.dict = colGrow(c.dict, len(spans))
		for i, span := range spans {
			raw := b.Data[span.Start:span.End]
			c.dict[i] = colString{raw: raw, text: raw[1 : len(raw)-1]}
		}
	}
	c.lines = colLines{b.Data, spans}
	return true
}

// matchDigitBlockLiteral returns the unique int64 value whose formatted
// ColumnBlockDigits text equals target, verified by exact round-trip.
func matchDigitBlockLiteral(b *storeio.ColumnBlock, target []byte) (int64, bool) {
	if len(b.Prefix) == 0 || b.Prefix[0] != '"' || len(b.Suffix) == 0 || b.Suffix[len(b.Suffix)-1] != '"' ||
		bytes.IndexByte(b.Prefix, '\\') >= 0 || bytes.IndexByte(b.Suffix, '\\') >= 0 {
		return 0, false
	}
	pfx := b.Prefix[1:]
	sfx := b.Suffix[:len(b.Suffix)-1]
	if len(target) < len(pfx)+len(sfx)+1 ||
		!bytes.HasPrefix(target, pfx) || !bytes.HasSuffix(target, sfx) {
		return 0, false
	}
	mid := target[len(pfx) : len(target)-len(sfx)]
	v, err := strconv.ParseUint(byteview.String(mid), 10, 63)
	if err != nil {
		return 0, false
	}
	var chk [64]byte
	if len(b.Prefix)+len(b.Suffix)+max(b.Width, 20) > len(chk) {
		return 0, false
	}
	got := appendColDigits(chk[:0], b, int64(v))
	if len(got) < 2 || !bytes.Equal(got[1:len(got)-1], target) {
		return 0, false
	}
	return int64(v), true
}

var colDigitMismatchText = []byte{0}

// readDigitEq compares a ColumnBlockDigits column against a single constant
// text literal directly in integer space, filling a 2-entry dictionary.
func (c *colReader) readDigitEq(b *storeio.ColumnBlock, target []byte) bool {
	if len(b.Prefix) == 0 || b.Prefix[0] != '"' || len(b.Suffix) == 0 || b.Suffix[len(b.Suffix)-1] != '"' ||
		bytes.IndexByte(b.Prefix, '\\') >= 0 || bytes.IndexByte(b.Suffix, '\\') >= 0 {
		return false
	}
	miss := colDigitMismatchText
	if bytes.Equal(target, miss) {
		miss = []byte{1}
	}
	c.dict = colGrow(c.dict, 2)
	c.dict[0] = colString{text: target}
	c.dict[1] = colString{text: miss}
	c.dense = colGrow(c.dense, b.Count)
	val, possible := matchDigitBlockLiteral(b, target)
	if !possible {
		for i := range c.dense {
			c.dense[i] = 1
		}
		return true
	}
	for i, v := range b.Ints[:b.Count] {
		if v == val {
			c.dense[i] = 0
		} else {
			c.dense[i] = 1
		}
	}
	return true
}

// strings decodes b into dictionary codes.
func (c *colReader) strings(b *storeio.ColumnBlock) (codes []int64, holes bool, err error) {
	n := b.Count
	entries := n
	digitsNoEscape := false
	switch b.Kind {
	case storeio.ColumnBlockDict:
		entries, codes = len(b.Entries), b.Codes[:n]
	case storeio.ColumnBlockInts, storeio.ColumnBlockNullInts:
		if c.typ.kind == colText {
			return nil, false, errColumnPlan
		}
		c.data = colGrow(c.data, 20*n)[:0]
	case storeio.ColumnBlockDigits:
		c.data = colGrow(c.data, n*(len(b.Prefix)+b.Width+len(b.Suffix)))[:0]
		digitsNoEscape = len(b.Prefix) > 0 && b.Prefix[0] == '"' &&
			len(b.Suffix) > 0 && b.Suffix[len(b.Suffix)-1] == '"' &&
			bytes.IndexByte(b.Prefix, '\\') < 0 && bytes.IndexByte(b.Suffix, '\\') < 0
	case storeio.ColumnBlockJSON:
		if c.typ.kind == colText && n != 0 && c.readLines(b) {
			c.dense = colGrow(c.dense, n)
			for i := range c.dense {
				c.dense[i] = int64(i)
			}
			return c.dense, false, nil
		}
	default:
		return nil, false, errColumnPlan
	}
	c.dict, c.nulls = colGrow(c.dict, entries), colGrow(c.nulls, entries)
	var decoded []byte
	for i := range c.dict {
		var raw []byte
		start := len(c.data)
		switch b.Kind {
		case storeio.ColumnBlockDict:
			raw = b.Entries[i]
		case storeio.ColumnBlockJSON:
			raw = b.Data[b.Spans[i].Start:b.Spans[i].End]
		case storeio.ColumnBlockInts, storeio.ColumnBlockNullInts:
			if b.IsNull != nil && b.IsNull[i] {
				raw = nullBytes
				break
			}
			c.data = strconv.AppendInt(c.data, b.Ints[i], 10)
			raw = c.data[start:]
		case storeio.ColumnBlockDigits:
			c.data = appendColDigits(c.data, b, b.Ints[i])
			raw = c.data[start:]
		}
		c.dict[i], c.nulls[i] = colString{}, false
		if digitsNoEscape {
			c.dict[i] = colString{raw: raw, text: raw[1 : len(raw)-1]}
			continue
		}
		switch {
		case string(raw) == "null":
			c.nulls[i], holes = true, true
		case c.typ.kind == colSpell:
			c.dict[i].raw = raw
		case len(raw) < 2 || raw[0] != '"':
			return nil, false, errColumnPlan
		case bytes.IndexByte(raw, '\\') < 0:
			c.dict[i] = colString{raw: raw, text: raw[1 : len(raw)-1]}
		default:
			cell, err := ParseJSONCellInto(raw, &decoded)
			if err != nil {
				return nil, false, err
			}
			c.dict[i] = colString{raw: raw, text: byteview.Bytes(cell.text)}
		}
	}
	if codes == nil {
		c.dense = colGrow(c.dense, n)
		for i := range c.dense {
			c.dense[i] = int64(i)
		}
		if holes {
			c.holes = append(c.holes[:0], c.nulls...)
		}
		return c.dense, holes, nil
	}
	if holes {
		c.holes = colGrow(c.holes, n)
		for i, code := range codes {
			c.holes[i] = c.nulls[code]
		}
	}
	return codes, holes, nil
}

func (c *colReader) bytes() int64 {
	return int64(8*(cap(c.ints)+cap(c.dense)+cap(c.ids)) + cap(c.nulls) + cap(c.holes) + 48*cap(c.dict) + cap(c.data))
}

// colGather holds one slot of a batch an operator produced.
type colGather struct {
	ints  []int64
	aux   []int64
	nulls []bool
}

// pick returns the rows sel of v. A negative row is NULL; outer says there may
// be some.
func (g *colGather) pick(v *colVec, sel []int32, outer bool) colVec {
	if v.constant {
		if !outer {
			return *v
		}
		return g.pickConstant(v, sel)
	}
	out := *v
	n := len(sel)
	g.ints = colGrow(g.ints, n)
	out.ints = g.ints
	if outer {
		g.nulls = colGrow(g.nulls, n)
		out.nulls = g.nulls
		if v.aux != nil {
			g.aux = colGrow(g.aux, n)
			out.aux = g.aux
		}
		for i, r := range sel {
			g.ints[i], g.nulls[i] = 0, true
			if r < 0 {
				if v.aux != nil {
					g.aux[i] = 1
				}
				continue
			}
			g.ints[i], g.nulls[i] = v.ints[r], v.nulls != nil && v.nulls[r]
			if v.aux != nil {
				g.aux[i] = v.aux[r]
			}
		}
		return out
	}
	ints := v.ints
	for i, r := range sel {
		g.ints[i] = ints[r]
	}
	if v.nulls != nil {
		g.nulls = colGrow(g.nulls, n)
		for i, r := range sel {
			g.nulls[i] = v.nulls[r]
		}
		out.nulls = g.nulls
	}
	if v.aux != nil {
		g.aux = colGrow(g.aux, n)
		for i, r := range sel {
			g.aux[i] = v.aux[r]
		}
		out.aux = g.aux
	}
	return out
}

func (g *colGather) pickConstant(v *colVec, sel []int32) colVec {
	out := *v
	out.constant = false
	g.ints, g.nulls = colGrow(g.ints, len(sel)), colGrow(g.nulls, len(sel))
	for i, r := range sel {
		g.ints[i], g.nulls[i] = v.ints[0], r < 0 || v.null(0)
	}
	out.ints, out.nulls = g.ints, g.nulls
	if v.aux != nil {
		g.aux = colGrow(g.aux, len(sel))
		for i := range g.aux {
			g.aux[i] = v.aux[0]
		}
		out.aux = g.aux
	}
	return out
}

// colFilter keeps the rows of a batch that satisfy every predicate and every
// subquery membership.
type colFilter struct {
	preds []*colExpr
	semis []*colSemi
	carry []int // the slots needed after it

	sel  []int32
	keep []int64
	out  colBatch
	cols []colGather
}

// apply returns b when no row fails, and otherwise the rest of it.
func (f *colFilter) apply(run *colRun, b *colBatch) (*colBatch, error) {
	if len(f.preds) == 0 && len(f.semis) == 0 || b.n == 0 {
		return b, nil
	}
	f.keep = colGrow(f.keep, b.n)
	keep := f.keep
	for r := range keep {
		keep[r] = 1
	}
	for _, pred := range f.preds {
		v, err := pred.eval(b)
		if err != nil {
			return nil, err
		}
		if v.constant {
			if v.ints[0] == 0 || v.null(0) {
				clear(keep)
			}
			continue
		}
		if v.nulls == nil {
			for r, t := range v.ints[:b.n] {
				keep[r] &= t
			}
			continue
		}
		for r, t := range v.ints[:b.n] {
			keep[r] &= t & colBit(!v.nulls[r])
		}
	}
	for _, semi := range f.semis {
		if err := semi.apply(run, b, keep); err != nil {
			return nil, err
		}
	}
	v := colVec{ints: keep}
	f.sel = v.selectTrue(b.n, f.sel[:0])
	if len(f.sel) == b.n {
		return b, nil
	}
	return f.gather(b, f.sel), nil
}

func (f *colFilter) gather(b *colBatch, sel []int32) *colBatch {
	f.out.cols, f.cols = colGrow(f.out.cols, len(b.cols)), colGrow(f.cols, len(b.cols))
	f.out.n = len(sel)
	if len(sel) != 0 {
		for _, slot := range f.carry {
			f.out.cols[slot] = f.cols[slot].pick(&b.cols[slot], sel, false)
		}
	}
	return &f.out
}

// colScan reads the needed columns of a table a leaf at a time.
type colScan struct {
	offset   int // rows to pass over
	limit    int // rows to read, or negative
	chunk    int // rows to read at a time, or zero for whole leaves
	filter   *durable.ProjectionFilter
	pointers []vibejson.CompiledPointer
	scratch  durable.ColumnBlockScratch
	readers  []colReader
	slots    []int
	place    int     // the slot of the rows' places, or negative
	places   []int64 // of a block
	placed   int64   // bytes kept for places
	batch    colBatch
	single   []storeio.ColumnBlock // of a row stored without columns
	visit    func(rows int, blocks []storeio.ColumnBlock) error
	row      func(raw []byte) error

	run     *colRun
	charged int64
	emit    func(*colBatch) error
}

func (s *colScan) each(run *colRun, snap *durable.Snapshot, lower, upper []byte, slots int, emit func(*colBatch) error) error {
	s.run, s.emit = run, emit
	s.batch.cols = colGrow(s.batch.cols, slots)
	if s.visit == nil {
		s.visit, s.row = s.visitBlocks, s.visitRow
	}
	s.scratch.Offset = s.offset
	s.scratch.NullInts(true)
	_, err := snap.VisitColumnBlocks(s.filter, lower, upper, false, s.limit, s.chunk, nil, &s.scratch, s.visit, s.row)
	clear(s.batch.cols)
	s.run, s.emit = nil, nil
	return err
}

func (s *colScan) visitBlocks(rows int, blocks []storeio.ColumnBlock) error {
	if err := s.run.canceled(); err != nil {
		return err
	}
	s.batch.n = rows
	stats := &s.run.stats
	stats.Batches++
	stats.RowsScanned += uint64(rows)
	for i := range s.readers {
		v, err := s.readers[i].read(&s.run.texts, &blocks[i], rows)
		if err != nil {
			return err
		}
		s.batch.cols[s.slots[i]] = v
	}
	if s.place >= 0 {
		block, ok := s.run.places().add(&s.scratch)
		if !ok || rows > 1<<colPlaceBits {
			return errColumnPlan
		}
		s.places = colGrow(s.places, rows)
		for r := range s.places {
			s.places[r] = int64(block)<<colPlaceBits | int64(r)
		}
		s.batch.cols[s.place] = colVec{ints: s.places}
		s.placed += 64
	}
	size := s.scratch.Bytes() + s.placed + int64(8*cap(s.places))
	for i := range s.readers {
		size += s.readers[i].bytes()
	}
	if err := s.run.charge(&s.charged, size); err != nil {
		return err
	}
	return s.emit(&s.batch)
}

func (s *colScan) visitRow(raw []byte) error {
	var err error
	if s.single, err = colBlocksOf(&s.run.tape, raw, s.pointers, s.single); err != nil {
		return err
	}
	return s.visitBlocks(1, s.single)
}

// colBlocksOf returns one document's values at pointers as blocks of one row.
func colBlocksOf(
	tape *evalScratch, raw []byte, pointers []vibejson.CompiledPointer, blocks []storeio.ColumnBlock,
) ([]storeio.ColumnBlock, error) {
	document, err := tape.containsTapeFrom(raw, 16)
	if err != nil {
		return blocks, err
	}
	blocks = colGrow(blocks, len(pointers))
	for i, pointer := range pointers {
		b := &blocks[i]
		*b = storeio.ColumnBlock{Spans: b.Spans[:0]}
		node, found, err := document.PointerCompiled(pointer)
		if err != nil {
			return blocks, err
		}
		if !found {
			b.Kind = storeio.ColumnBlockMissing
			continue
		}
		value := node.Raw()
		b.Kind, b.Count, b.Data = storeio.ColumnBlockJSON, 1, value.Bytes()
		b.Spans = append(b.Spans, storeio.ColumnSpan{End: uint32(len(b.Data))})
	}
	return blocks, nil
}
