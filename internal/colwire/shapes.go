package colwire

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Stored leaves keep documents of one shape as a text all of them share and a
// typed column per value in it. A shape is parsed once, into the columns its
// values belong to; the rows then go from the stored columns to those without
// being spelled or parsed.

// shapePlan is a stored shape's place in a column's nodes.
type shapePlan struct {
	static []byte
	holes  []uint32
	text   []byte // static with a 0 in every hole
	steps  []shapeStep
	ok     bool // false when rendering the columns would not give the text back
}

const (
	stepObject = iota
	stepArray
	stepHole
	stepNull
	stepBool
	stepNumber
	stepString
)

// shapeStep adds the same place of every document to one column: col of
// node, node's elements when col is negative, or the top level column when
// there is no node.
type shapeStep struct {
	op    uint8
	style uint8
	inner bool // the column takes several values per document
	moved int32
	node  *jsonNode
	col   int32
	arg   int32 // object: shape; array: length; hole: its number
	raw   []byte
}

func (s *shapeStep) column(top *colBuilder) *colBuilder {
	switch {
	case s.node == nil:
		return top
	case s.col < 0:
		return s.node.elem
	}
	return &s.node.cols[s.col]
}

// How a hole's values reach their column.
const (
	holeSpelled = iota // one at a time from their spelling
	holeInts
	holeCodes  // dictionary codes
	holeDigits // digits of the column's template
	holeBools
)

type holeState struct {
	mode uint8
	size int     // most bytes a value takes
	vals []int64 // borrowed from the block or from shapeWork.codes
}

// shapeWork is an encoder's scratch for one ColumnBlockShape column.
type shapeWork struct {
	holes []holeState
	codes []int64
	text  []byte
}

// textFollows reports whether a column whose documents the batch holds by shape
// gets a block that spells them.
func (e *Encoder) textFollows(blocks []storeio.ColumnBlock, outputs []int) bool {
	for col, field := range outputs {
		if kind := blocks[field].Kind; e.cols[col].typed && kind != storeio.ColumnBlockShape && kind != storeio.ColumnBlockMissing {
			return true
		}
	}
	return false
}

// textSpelled is textFollows for one row of spellings.
func (e *Encoder) textSpelled(values [][]byte, outputs []int) bool {
	for col, field := range outputs {
		if raw := values[field]; e.cols[col].typed && len(raw) != 0 && (raw[0] == '{' || raw[0] == '[') {
			return true
		}
	}
	return false
}

// holdsText reports whether the batch holds the text of a document.
func (e *Encoder) holdsText() bool {
	for i := range e.cols {
		if t := e.cols[i].text; t != nil && len(t.lens) != 0 {
			return true
		}
	}
	return false
}

// appendShapeBlock adds a column of objects or arrays of one shape.
func (e *Encoder) appendShapeBlock(b *colBuilder, rows int, block *storeio.ColumnBlock) {
	shape, n := &block.Shape, block.Count
	var plan *shapePlan
	if b.typed || b.text == nil || len(b.text.lens) == 0 {
		plan = e.planShape(b, shape)
		if plan != nil && !b.typed && !shapeWorthSplitting(plan, shape) {
			plan = nil
		}
	}
	if plan != nil {
		b.typed = true
		e.bound += len(shape.Static) * n
		e.appendParts(b, plan, shape, n)
	}
	// The documents themselves go in row order, between the rows without one.
	value := 0
	for r := 0; r < rows; {
		run := rows - r
		if block.Present != nil {
			has := block.Present[r>>6]>>(r&63)&1 != 0
			for run = 1; r+run < rows && block.Present[(r+run)>>6]>>((r+run)&63)&1 != 0 == has; run++ {
			}
			if !has {
				for range run {
					e.addNull(b)
				}
				r += run
				continue
			}
		}
		if plan != nil {
			e.appendStep(&plan.steps[0], b, shape, value, run)
		} else {
			for i := range run {
				e.addSpelling(b, e.shapeSpelling(shape, value+i))
			}
		}
		value += run
		r += run
	}
}

// shapeSpelling returns the JSON text of document i, valid until the next call.
func (e *Encoder) shapeSpelling(shape *storeio.ColumnShape, i int) []byte {
	dst, at := e.shapes.text[:0], uint32(0)
	for h, end := range shape.Holes {
		dst = append(dst, shape.Static[at:end]...)
		dst = append(dst, e.blockSpelling(&shape.Columns[h], i)...)
		at = end
	}
	e.shapes.text = append(dst, shape.Static[at:]...)
	return e.shapes.text
}

// planShape finds or makes the shape's plan. It returns nil when the columns
// would not give the shape's text back.
func (e *Encoder) planShape(b *colBuilder, shape *storeio.ColumnShape) *shapePlan {
	if b.node == nil {
		b.node = newJSONNode()
	}
	n, found := b.node, -1
	for i := range n.plans {
		if p := &n.plans[i]; bytes.Equal(p.static, shape.Static) && slices.Equal(p.holes, shape.Holes) {
			found = i
			break
		}
	}
	if found < 0 {
		if len(n.plans) == maxShapePlans {
			clear(n.plans)
			n.plans = n.plans[:0]
		}
		found = len(n.plans)
		n.plans = append(n.plans, shapePlan{static: bytes.Clone(shape.Static), holes: slices.Clone(shape.Holes)})
	}
	p := &n.plans[found]
	if len(p.steps) == 0 || p.stale() {
		e.plan(b, p)
	}
	if !p.ok {
		return nil
	}
	return p
}

// shapeWorthSplitting reports whether shape is a flat object whose variable
// holes are all integer, dictionary, or missing columns. Nested objects, digit
// templates, and spelled columns (such as decimal numbers) cost more CPU to
// parse and re-render as text than they save on the wire when callers read
// JSON text.
func shapeWorthSplitting(plan *shapePlan, shape *storeio.ColumnShape) bool {
	for i := range plan.steps[1:] {
		st := &plan.steps[1+i]
		if st.op == stepObject || st.op == stepArray {
			return false
		}
		if st.op == stepHole {
			switch shape.Columns[st.arg].Kind {
			case storeio.ColumnBlockInts, storeio.ColumnBlockDict, storeio.ColumnBlockMissing:
			default:
				return false
			}
		}
	}
	return true
}

// maxShapePlans is the plans a column keeps for later leaves and results.
const maxShapePlans = 64

// stale reports whether a node moved the columns p names.
func (p *shapePlan) stale() bool {
	for i := range p.steps {
		if n := p.steps[i].node; n != nil && n.moved != p.steps[i].moved {
			return true
		}
	}
	return false
}

// plan parses the shape's text with a number in every hole.
func (e *Encoder) plan(b *colBuilder, p *shapePlan) {
	p.steps, p.text, p.ok = p.steps[:0], p.text[:0], false
	at := uint32(0)
	for _, end := range p.holes {
		p.text = append(append(p.text, p.static[at:end]...), '0')
		at = end
	}
	p.text = append(p.text, p.static[at:]...)
	s := &e.shredder
	s.src, s.tape, s.stack = p.text, s.tape[:0], s.stack[:0]
	end := s.value(0, b, 0)
	s.src = nil
	if end != len(p.text) {
		return
	}
	hole := 0
	p.ok = p.add(b, s.tape, 0, shapeStep{}, &hole) && hole == len(p.holes)
}

// add appends the steps of the value at tape index t, which belongs to the
// column st names.
func (p *shapePlan) add(top *colBuilder, tape []tapeEntry, t int32, st shapeStep, hole *int) bool {
	en := &tape[t]
	if h := *hole; h < len(p.holes) && int(en.start) == int(p.holes[h])+h {
		st.op, st.arg = stepHole, int32(h)
		p.steps = append(p.steps, st)
		*hole++
		return en.kind == tapeNumber && en.end == en.start+1
	}
	st.raw = p.text[en.start:en.end]
	switch en.kind {
	case tapeNull:
		st.op = stepNull
	case tapeBool:
		st.op = stepBool
	case tapeNumber:
		st.op = stepNumber
	case tapeString:
		st.op = stepString
	case tapeArray, tapeObject:
		n := st.column(top).node
		st.op, st.style, st.arg = stepArray, en.style, en.count
		if en.kind == tapeObject {
			st.op, st.arg = stepObject, en.shape
		}
		p.steps = append(p.steps, st)
		at := t + 1
		for i := 0; at < en.next; i++ {
			child := shapeStep{node: n, moved: n.moved, col: -1, inner: st.inner || en.count > 1}
			if en.kind == tapeObject {
				child.inner, child.col = st.inner, n.shapes[en.shape].cols[i]
			}
			if !p.add(top, tape, at, child, hole) {
				return false
			}
			at = tape[at].next
		}
		return true
	default:
		return false
	}
	p.steps = append(p.steps, st)
	return true
}

// appendParts adds the n values of every column below the documents. A column
// that takes one per document gets them at once.
func (e *Encoder) appendParts(b *colBuilder, p *shapePlan, shape *storeio.ColumnShape, n int) {
	w, codes := &e.shapes, 0
	for h := range shape.Columns {
		if shape.Columns[h].Kind == storeio.ColumnBlockDict {
			codes += n
		}
	}
	w.holes = slices.Grow(w.holes[:0], len(shape.Holes))[:len(shape.Holes)]
	w.codes = slices.Grow(w.codes[:0], codes)
	inner := false
	for i := range p.steps[1:] {
		st := &p.steps[1+i]
		if st.op == stepHole {
			w.holes[st.arg] = e.prepareHole(st.column(b), &shape.Columns[st.arg])
		}
		if inner = inner || st.inner; !st.inner {
			e.appendStep(st, st.column(b), shape, 0, n)
		}
	}
	for r := 0; inner && r < n; r++ {
		for i := range p.steps[1:] {
			if st := &p.steps[1+i]; st.inner {
				e.appendStep(st, st.column(b), shape, r, 1)
			}
		}
	}
}

func (e *Encoder) prepareHole(b *colBuilder, c *storeio.ColumnBlock) holeState {
	w := &e.shapes
	switch c.Kind {
	case storeio.ColumnBlockInts:
		return holeState{mode: holeInts, size: 20, vals: c.Ints}
	case storeio.ColumnBlockDigits:
		if e.holdDigits(b, c) {
			return holeState{mode: holeDigits, size: len(b.tmpl.text) + 10, vals: c.Ints}
		}
	case storeio.ColumnBlockDict:
		at := len(w.codes)
		mode, size := uint8(holeCodes), 0
		remap, longest, ok := e.mapDict(b, c)
		if ok {
			size = longest + 10
		} else if remap, ok = e.mapBools(c); ok {
			mode, size = holeBools, 5
		} else {
			break
		}
		for _, code := range c.Codes[:c.Count] {
			w.codes = append(w.codes, remap[code])
		}
		return holeState{mode: mode, size: size, vals: w.codes[at:]}
	}
	return holeState{}
}

// mapBools returns 0 or 1 for every entry of a dictionary of booleans.
func (e *Encoder) mapBools(c *storeio.ColumnBlock) ([]int64, bool) {
	if len(c.Entries) > 2 {
		return nil, false
	}
	e.remap = slices.Grow(e.remap[:0], 2)[:len(c.Entries)]
	for i, entry := range c.Entries {
		switch string(entry) {
		case "true":
			e.remap[i] = 1
		case "false":
			e.remap[i] = 0
		default:
			return nil, false
		}
	}
	return e.remap, true
}

// appendStep adds the step's values of documents [from, from+n).
func (e *Encoder) appendStep(st *shapeStep, b *colBuilder, shape *storeio.ColumnShape, from, n int) {
	switch st.op {
	case stepObject:
		b.noteMany(kindJSON, n)
		node := b.node
		sh := &node.shapes[st.arg]
		e.bound += 8 * n
		if sh.uses == 0 {
			node.usedShapes = append(node.usedShapes, st.arg)
			e.bound += 8 + 5*len(sh.cols)
		}
		sh.uses += int32(n)
		for _, c := range sh.cols {
			k := &node.keys[c]
			if k.uses == 0 {
				e.bound += len(k.text) + columnOverhead
			}
			k.uses += int32(n)
		}
		node.ids = appendRepeated(node.ids, int64(st.arg)+2, n)
	case stepArray:
		b.noteMany(kindJSON, n)
		b.node.ids = appendRepeated(b.node.ids, int64(st.style), n)
		b.node.lens = appendRepeated(b.node.lens, int64(st.arg), n)
		e.bound += 16 * n
	case stepHole:
		e.appendHole(b, &shape.Columns[st.arg], &e.shapes.holes[st.arg], from, n)
	case stepNull:
		for range n {
			e.addNull(b)
		}
	case stepBool:
		for range n {
			e.addBool(b, st.raw[0] == 't')
		}
	case stepNumber:
		for range n {
			e.addNumber(b, st.raw)
		}
	case stepString:
		for range n {
			e.addString(b, st.raw)
		}
	}
}

func (e *Encoder) appendHole(b *colBuilder, c *storeio.ColumnBlock, h *holeState, from, n int) {
	switch {
	case h.mode == holeInts:
		b.noteMany(kindInt, n)
		b.ints = append(b.ints, h.vals[from:from+n]...)
	case h.mode == holeBools:
		b.noteMany(kindBool, n)
		b.bools = append(b.bools, h.vals[from:from+n]...)
	// A value spelled out in between may have ended the coded form.
	case h.mode == holeCodes && b.strHeld == strHeldCodes, h.mode == holeDigits && b.strHeld == strHeldDigits:
		b.noteMany(kindString, n)
		b.strCodes = append(b.strCodes, h.vals[from:from+n]...)
	default:
		for i := from; i < from+n; i++ {
			raw := e.blockSpelling(c, i)
			if raw[0] == '{' || raw[0] == '[' {
				e.addSpelled(b, raw)
			} else {
				e.addSpelling(b, raw)
			}
		}
		return
	}
	e.bound += h.size * n
}

func appendRepeated(dst []int64, v int64, n int) []int64 {
	at := len(dst)
	dst = slices.Grow(dst, n)[:at+n]
	for i := range dst[at:] {
		dst[at+i] = v
	}
	return dst
}
