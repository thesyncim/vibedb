package storeio

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

// ColumnBlockKind names how a ColumnBlock carries its values.
type ColumnBlockKind uint8

const (
	// ColumnBlockMissing has no value in any row.
	ColumnBlockMissing ColumnBlockKind = iota
	// ColumnBlockInts carries integers whose JSON spelling is canonical.
	ColumnBlockInts
	// ColumnBlockDict carries codes into Entries, each an exact JSON spelling.
	ColumnBlockDict
	// ColumnBlockDigits carries JSON strings spelled Prefix, the value in
	// Ints zero-padded to Width digits, Suffix. The affixes hold the quotes.
	ColumnBlockDigits
	// ColumnBlockJSON carries exact JSON spellings; value i is
	// Data[Spans[i].Start:Spans[i].End].
	ColumnBlockJSON
	// ColumnBlockShape carries objects or arrays of one shape by column: value
	// i is row i of Shape. Only a workspace with SplitShapes set produces it.
	ColumnBlockShape
	// ColumnBlockNullInts carries integers like ColumnBlockInts, or a stored
	// null where IsNull is set. Only a workspace with NullInts set produces it.
	ColumnBlockNullInts
)

// ColumnShape is the values of a ColumnBlockShape column. A value's exact JSON
// spelling is Static with hole h's value inserted at Holes[h].
type ColumnShape struct {
	// Static is stable for the shape: equal bytes and Holes name equal shapes
	// in any leaf.
	Static []byte
	Holes  []uint32
	// Columns holds one column per hole, each with every value's part.
	Columns []ColumnBlock
}

// ColumnSpan is one value's position in ColumnBlock.Data.
type ColumnSpan struct{ Start, End uint32 }

// ColumnBlock is one projected column over the selected rows of one leaf.
// Values are dense over the rows that have one, in row order. Everything is
// borrowed until the visitor returns.
type ColumnBlock struct {
	Kind ColumnBlockKind
	// Nulls has bit r set when row r has no value, because its document has no
	// such member; nil when every row has one or, for ColumnBlockMissing, when
	// none does. A stored null is a value, spelled null: whoever reads the
	// column decides whether that is SQL NULL or the JSON value.
	Nulls []uint64
	// Count is the number of values.
	Count   int
	Ints    []int64
	IsNull  []bool
	Codes   []int64
	Entries [][]byte
	Prefix  []byte
	Suffix  []byte
	Width   int
	Data    []byte
	Spans   []ColumnSpan
	Shape   ColumnShape
}

// ColumnBlockWorkspace is the reusable state of VisitColumnBlocks. It
// allocates nothing once its buffers fit the leaves it reads.
type ColumnBlockWorkspace struct {
	// SplitShapes delivers a column as ColumnBlockShape instead of rendering
	// its text, where a leaf's selected rows have at least splitMinRows objects
	// or arrays there, all of one shape that repeats enough text.
	SplitShapes bool
	// NullInts delivers integers among stored nulls as ColumnBlockNullInts
	// instead of rendering their text, where a leaf keeps them as packed digits.
	NullInts bool

	holes     []uint32
	holeCols  []ColumnBlock
	holeData  []columnBlockScratch // one per hole column of the current blocks
	holesUsed int

	filter   *UnifiedProjectionFilter
	resolved []columnShapePaths  // per shape ordinal, kept across leaves
	sources  []columnSource      // per shape and column
	views    []compactStreamView // every shape's streams up to its last used hole
	blocks   []ColumnBlock
	pieces   columnBlockScratch // a container's rendered scalars
	bounds   []columnPiece
	columns  []columnBlockScratch
	rowShape []uint16           // each selected row's index in counts
	counts   []columnShapeRange // the shapes the selected rows use
	shapeRun []uint16           // selected rows grouped by shape
	local    []uint16           // leaf shape to 1 + index in counts
	keys     [256]byte
	unpacked []int64
	codes    []int64
	dictInts []int64

	// The rows being delivered: visited rows from first of leaf.
	leaf           *CompactPrimaryStripeView
	first, visited int
	symbols        fsstCachedDecoder // of the text column being expanded
}

type columnBlockScratch struct {
	nulls   []uint64
	isNull  []bool
	ints    []int64
	entries [][]byte
	data    []byte
	spans   []ColumnSpan
	parts   []int // next value of each shape's run
}

// columnPath locates one projected path in a shape's template: absent, one
// scalar hole, or a container covering static bytes [from, to) and holes
// [hole, hole+holes).
type columnPath struct {
	kind        uint8
	hole, holes int
	from, to    int
}

const (
	columnPathAbsent = iota
	columnPathScalar
	columnPathContainer
)

// columnShapePaths is a template's resolution, reused while the next leaf's
// shape has the same template.
type columnShapePaths struct {
	ends, static []byte
	paths        []columnPath
	ok           bool
	views        int // streams to open
}

// columnSource is one shape's stored form of one column.
type columnSource struct {
	columnPath
	view         int // index of the first stream in views
	ends, static []byte
}

// columnPiece is one rendered hole of a container column.
type columnPiece struct {
	spans []ColumnSpan
	from  int // static bytes [from, to) precede the hole
	to    int
}

// columnShapeRange is one leaf shape's part of the selected rows: values
// [first, first+count) of its streams, at rows shapeRun[at:at+count].
type columnShapeRange struct{ shape, first, count, at int }

// Bytes reports the workspace's retained buffer bytes.
func (w *ColumnBlockWorkspace) Bytes() int64 {
	n := int64(cap(w.sources))*112 + int64(cap(w.views))*104 + 2*int64(cap(w.rowShape)+cap(w.shapeRun)+cap(w.local)) +
		int64(cap(w.counts))*32 + int64(cap(w.unpacked)+cap(w.codes)+cap(w.dictInts))*8
	for i := range w.resolved {
		p := &w.resolved[i]
		n += int64(cap(p.ends)+cap(p.static)) + int64(cap(p.paths))*40
	}
	n += int64(cap(w.pieces.spans))*8 + int64(cap(w.pieces.data)) + int64(cap(w.bounds))*40
	n += int64(cap(w.holes))*4 + int64(cap(w.holeCols))*288
	for _, columns := range [][]columnBlockScratch{w.columns[:cap(w.columns)], w.holeData[:cap(w.holeData)]} {
		for i := range columns {
			c := &columns[i]
			n += int64(cap(c.nulls)+cap(c.ints)+cap(c.spans)+cap(c.parts))*8 +
				int64(cap(c.entries))*24 + int64(cap(c.data)+cap(c.isNull))
		}
	}
	return n
}

// AppendKey appends the primary key of row i of the rows being delivered. It
// works only inside VisitColumnBlocks' callbacks, and reports false elsewhere.
func (w *ColumnBlockWorkspace) AppendKey(dst []byte, i int) ([]byte, bool) {
	if i < 0 || i >= w.visited {
		return dst, false
	}
	return w.leaf.AppendKey(dst, w.first+i)
}

// Release drops every page reference the workspace holds.
func (w *ColumnBlockWorkspace) Release() {
	w.leaf, w.visited = nil, 0
	clear(w.sources[:cap(w.sources)])
	clear(w.views[:cap(w.views)])
	clear(w.blocks[:cap(w.blocks)])
	clear(w.holeCols[:cap(w.holeCols)])
	for _, columns := range [][]columnBlockScratch{w.columns[:cap(w.columns)], w.holeData[:cap(w.holeData)]} {
		for i := range columns {
			clear(columns[i].entries[:cap(columns[i].entries)])
		}
	}
}

// Scrub releases the workspace and clears the stored values its buffers hold.
// The shape templates stay: they hold member names, not values.
func (w *ColumnBlockWorkspace) Scrub() {
	w.symbols = fsstCachedDecoder{}
	w.Release()
	clear(w.keys[:])
	clear(w.unpacked[:cap(w.unpacked)])
	clear(w.codes[:cap(w.codes)])
	clear(w.dictInts[:cap(w.dictInts)])
	w.pieces.scrub()
	for _, columns := range [][]columnBlockScratch{w.columns[:cap(w.columns)], w.holeData[:cap(w.holeData)]} {
		for i := range columns {
			columns[i].scrub()
		}
	}
}

func (c *columnBlockScratch) scrub() {
	clear(c.nulls[:cap(c.nulls)])
	clear(c.ints[:cap(c.ints)])
	clear(c.entries[:cap(c.entries)])
	clear(c.data[:cap(c.data)])
	clear(c.spans[:cap(c.spans)])
	clear(c.parts[:cap(c.parts)])
}

func columnGrow[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n, n+n/4)
	}
	return s[:n]
}

// LeafSkipper says which leaves hold no row a scan wants. rows is how many of
// the leaf's rows the scan would read.
type LeafSkipper interface {
	SkipLeaf(leaf *CompactPrimaryStripeView, rows int) (bool, error)
}

// VisitColumnBlocks reads the cursor's remaining rows a leaf at a time as
// typed columns. It passes over the first offset rows, then reads at most limit
// rows when limit is not negative, and at most chunk rows a call when chunk is
// positive. Out-of-line
// rows, and rows of a template too large to resolve, go to row instead, in
// their place, so the caller sees every row exactly once and in order. row
// receives an inline document, or a reference to an out-of-line one. A leaf that
// skip, unless nil, passes over is not read at all.
func (c *PrimaryGraphCursor) VisitColumnBlocks(
	f *UnifiedProjectionFilter,
	w *ColumnBlockWorkspace,
	offset, limit, chunk int,
	skip LeafSkipper,
	visit func(rows int, columns []ColumnBlock) error,
	row func(raw []byte, overflow PageRef) error,
) (scanned, native int, err error) {
	defer w.Release()
	if w.filter != f {
		w.filter = f
		w.resolved = w.resolved[:0]
	}
	for !c.done && limit != 0 {
		end := c.leaf.Len()
		if len(c.upper) != 0 {
			if end, err = c.upperRankFromCurrent(c.upper); err != nil {
				c.Close()
				return scanned, native, err
			}
		}
		if end < c.row || end > c.leaf.Len() {
			c.Close()
			return scanned, native, ErrCommonPrimaryLeafCorrupt
		}
		last := end < c.leaf.Len()
		if skip != nil && end > c.row {
			pass, err := skip.SkipLeaf(&c.leaf, end-c.row)
			if err != nil {
				c.Close()
				return scanned, native, err
			}
			if pass {
				c.row = end
			}
		}
		if offset > 0 {
			n := min(offset, end-c.row)
			c.row += n
			offset -= n
		}
		if limit > 0 && end-c.row >= limit {
			end, last = c.row+limit, true
		}
		if limit > 0 {
			limit -= end - c.row
		}
		for c.row < end {
			// An out-of-line row splits the leaf's columns around it.
			stop := end
			if len(c.leaf.overflow) != 0 {
				for stop = c.row; stop < end && !c.leaf.IsOverflow(stop); {
					stop++
				}
			}
			if chunk > 0 {
				stop = min(stop, c.row+chunk)
			}
			if n := stop - c.row; n > 0 && w.load(&c.leaf, f.resolvers, c.row, stop) {
				w.leaf, w.first, w.visited = &c.leaf, c.row, n
				if err = visit(n, w.blocks); err != nil {
					w.leaf, w.visited = nil, 0
					return scanned, native, err
				}
				w.leaf, w.visited = nil, 0
				native += n
				scanned += n
				c.row = stop
				continue
			}
			for stop = max(stop, c.row+1); c.row < stop; c.row++ {
				w.leaf, w.first, w.visited = &c.leaf, c.row, 1
				if ref, overflow := c.leaf.OverflowRef(c.row); overflow {
					err = row(nil, ref)
				} else {
					var ok bool
					if c.spliceScratch, ok = c.leaf.AppendValue(c.spliceScratch[:0], c.row); !ok {
						w.leaf, w.visited = nil, 0
						c.Close()
						return scanned, native, ErrCommonPrimaryLeafCorrupt
					}
					err = row(c.spliceScratch, PageRef{})
				}
				w.leaf, w.visited = nil, 0
				if err != nil {
					return scanned, native, err
				}
				scanned++
			}
		}
		if last {
			c.Close()
			break
		}
		if err = c.advanceLeaf(); err != nil {
			c.Close()
			return scanned, native, err
		}
	}
	return scanned, native, nil
}

// StepTo moves to the leaf that begins with key if it is one of the next steps
// leaves. When it reports false the cursor is of no more use.
func (c *PrimaryGraphCursor) StepTo(key []byte, steps int) (bool, error) {
	for range steps {
		if c.done {
			return false, nil
		}
		if err := c.advanceLeaf(); err != nil {
			return false, err
		}
		if c.done || c.leaf.Len() == 0 {
			return false, nil
		}
		var ok bool
		if c.spliceScratch, ok = c.leaf.AppendKey(c.spliceScratch[:0], 0); !ok {
			return false, ErrCommonPrimaryLeafCorrupt
		}
		if order := bytes.Compare(c.spliceScratch, key); order >= 0 {
			return order == 0 && c.row == 0, nil
		}
	}
	return false, nil
}

// VisitLeafRows passes on the documents of rows of the current leaf, which
// offsets count from the current row on.
func (c *PrimaryGraphCursor) VisitLeafRows(offsets []int, row func(raw []byte, overflow PageRef) error) error {
	for _, offset := range offsets {
		at := c.row + offset
		if c.done || offset < 0 || at >= c.leaf.Len() {
			return ErrCommonPrimaryLeafCorrupt
		}
		ref, overflow := c.leaf.OverflowRef(at)
		if !overflow {
			var ok bool
			if c.spliceScratch, ok = c.leaf.AppendValue(c.spliceScratch[:0], at); !ok {
				return ErrCommonPrimaryLeafCorrupt
			}
		}
		if err := row(c.spliceScratch, ref); err != nil {
			return err
		}
	}
	return nil
}

// VisitLeafColumns reads f's paths from rows of the current leaf, which offsets
// count, in ascending order, from the current row on. It calls visit once: with
// columns of those rows alone if picked, otherwise of all rows from the first to
// the last of them. When the leaf cannot answer in columns it passes each
// row on to row instead, as a document.
func (c *PrimaryGraphCursor) VisitLeafColumns(
	f *UnifiedProjectionFilter, w *ColumnBlockWorkspace, offsets []int,
	visit func(picked bool, columns []ColumnBlock) error, row func(raw []byte, overflow PageRef) error,
) error {
	defer w.Release()
	if w.filter != f {
		w.filter = f
		w.resolved = w.resolved[:0]
	}
	if len(offsets) == 0 {
		return nil
	}
	first, end := c.row+offsets[0], c.row+offsets[len(offsets)-1]+1
	if c.done || offsets[0] < 0 || end <= first || end > c.leaf.Len() {
		return ErrCommonPrimaryLeafCorrupt
	}
	if len(c.leaf.overflow) == 0 {
		if end-first <= columnPickShare*len(offsets) && w.load(&c.leaf, f.resolvers, first, end) {
			return visit(false, w.blocks)
		}
		if w.pick(&c.leaf, f.resolvers, c.row, offsets) {
			return visit(true, w.blocks)
		}
	}
	return c.VisitLeafRows(offsets, row)
}

// columnPickShare is how many values a block decodes in the time that a single
// value takes.
const columnPickShare = 8

// pick fills w.blocks with single rows of leaf, or reports false if they have
// more than one shape or a column is more than a scalar.
func (w *ColumnBlockWorkspace) pick(
	leaf *CompactPrimaryStripeView, resolvers []UnifiedHoleResolver, first int, offsets []int,
) bool {
	if leaf.hasUnion || leaf.shapeCount != 1 {
		return false
	}
	fields := len(resolvers)
	w.counts = append(w.counts[:0], columnShapeRange{count: 1})
	w.sources = columnGrow(w.sources, fields)
	w.views = w.views[:0]
	if !w.openShape(leaf, &w.counts[0], resolvers, w.sources) {
		return false
	}
	w.growColumns(fields)
	for col := range w.blocks {
		source, scratch, b := &w.sources[col], &w.columns[col], &w.blocks[col]
		*b = ColumnBlock{}
		switch source.kind {
		case columnPathAbsent:
			continue
		case columnPathContainer:
			return false
		}
		view := &w.views[source.view]
		linked := view.kind == compactStreamCrossDelta || view.kind == compactStreamCrossFD
		scratch.spans = columnGrow(scratch.spans, len(offsets))
		scratch.data = scratch.data[:0]
		for i, offset := range offsets {
			at := first + offset
			if linked {
				w.counts[0].first = at
				if !w.loadSpans(scratch, view, w.views[source.view-source.hole:], source.hole, 0, at, scratch.spans[i:i+1]) {
					return false
				}
				continue
			}
			begin := len(scratch.data)
			var ok bool
			if scratch.data, ok = view.appendValue(scratch.data, at); !ok {
				return false
			}
			scratch.spans[i] = ColumnSpan{uint32(begin), uint32(len(scratch.data))}
		}
		b.Kind, b.Count = ColumnBlockJSON, len(offsets)
		b.lend(scratch)
	}
	return true
}

func (w *ColumnBlockWorkspace) growColumns(fields int) {
	w.blocks = columnGrow(w.blocks, fields)
	if cap(w.columns) < fields {
		next := make([]columnBlockScratch, fields)
		copy(next, w.columns[:cap(w.columns)])
		w.columns = next
	}
	w.columns = w.columns[:fields]
	w.holes, w.holeCols, w.holesUsed = w.holes[:0], w.holeCols[:0], 0
}

// load fills w.blocks with the inline rows [start, end) of leaf and reports whether
// every projected path of every shape in the range is a typed column.
func (w *ColumnBlockWorkspace) load(
	leaf *CompactPrimaryStripeView, resolvers []UnifiedHoleResolver, start, end int,
) bool {
	fields, shapes, rows := len(resolvers), leaf.shapeCount, end-start
	if shapes == 0 {
		return false
	}
	if leaf.hasUnion {
		if shapes == 1 && len(leaf.overflow) == 0 {
			return w.loadUnion(leaf, resolvers, start, end)
		}
		return false
	}
	if shapes == 1 {
		w.counts = append(w.counts[:0], columnShapeRange{first: leaf.shapeOrdinal(start, 0), count: rows})
	} else if !w.groupShapes(leaf, start, rows) {
		return false
	}
	w.sources = columnGrow(w.sources, len(w.counts)*fields)
	w.views = w.views[:0]
	for s := range w.counts {
		if !w.openShape(leaf, &w.counts[s], resolvers, w.sources[s*fields:(s+1)*fields]) {
			return false
		}
	}
	w.growColumns(fields)
	for i := range w.blocks {
		if !w.loadColumn(i, start, rows) {
			return false
		}
	}
	return true
}

// groupShapes finds the shapes of rows [start, start+rows) in order of
// appearance. Its cost follows the rows selected, not the leaf's shapes.
func (w *ColumnBlockWorkspace) groupShapes(leaf *CompactPrimaryStripeView, start, rows int) bool {
	w.local = columnGrow(w.local, leaf.shapeCount)
	clear(w.local)
	w.rowShape = columnGrow(w.rowShape, rows)
	w.counts = w.counts[:0]
	block := start / compactStreamRestart
	for r := range w.rowShape {
		shape := leaf.rowShape(start + r)
		if shape < 0 || shape >= leaf.shapeCount {
			return false
		}
		if w.local[shape] == 0 {
			first := binary.LittleEndian.Uint16(leaf.rankTable[(block*leaf.shapeCount+shape)*2:])
			w.counts = append(w.counts, columnShapeRange{shape: shape, first: int(first)})
			w.local[shape] = uint16(len(w.counts))
		}
		s := w.local[shape] - 1
		w.rowShape[r] = s
		w.counts[s].count++
	}
	for row := block * compactStreamRestart; row < start; row++ {
		// An out-of-line row has the code past every shape.
		if shape := leaf.rowShape(row); shape >= 0 && shape < leaf.shapeCount && w.local[shape] != 0 {
			w.counts[w.local[shape]-1].first++
		}
	}
	at := 0
	for s := range w.counts {
		w.counts[s].at = at
		at += w.counts[s].count
	}
	w.shapeRun = columnGrow(w.shapeRun, rows)
	for r, s := range w.rowShape {
		w.shapeRun[w.counts[s].at] = uint16(r)
		w.counts[s].at++
	}
	for s := range w.counts {
		w.counts[s].at -= w.counts[s].count
	}
	return true
}

// openShape resolves the projected paths in one shape's template and opens
// the streams they read.
func (w *ColumnBlockWorkspace) openShape(
	leaf *CompactPrimaryStripeView, run *columnShapeRange, resolvers []UnifiedHoleResolver, sources []columnSource,
) bool {
	shape := run.shape
	entry, ok := leaf.shapeEntry(shape)
	if !ok || run.first+run.count > entry.rows {
		return false
	}
	for len(w.resolved) <= shape {
		if n := len(w.resolved); n < cap(w.resolved) {
			w.resolved = w.resolved[:n+1]
			w.resolved[n].paths = w.resolved[n].paths[:0]
		} else {
			w.resolved = append(w.resolved, columnShapePaths{})
		}
	}
	p := &w.resolved[shape]
	if len(p.paths) != len(resolvers) || string(p.static) != string(entry.template.static) ||
		string(p.ends) != string(entry.template.ends) {
		p.static = append(p.static[:0], entry.template.static...)
		p.ends = append(p.ends[:0], entry.template.ends...)
		p.paths = columnGrow(p.paths, len(resolvers))
		p.ok = resolveColumnPaths(entry.template, resolvers, p.paths, w.keys[:0])
		p.views = 0
		for _, path := range p.paths {
			p.views = max(p.views, path.hole+path.holes)
		}
	}
	if !p.ok {
		return false
	}
	base := len(w.views)
	raw := entry.streamRaw
	for range p.views {
		view, ok := admittedCompactStreamWithDict(raw, leaf.dict)
		if !ok || !view.matchesShapeRows(entry.rows, leaf.rows) {
			return false
		}
		w.views = append(w.views, view)
		raw = raw[view.encoded:]
	}
	for i, path := range p.paths {
		sources[i] = columnSource{
			columnPath: path, view: base + path.hole,
			ends: entry.template.ends, static: entry.template.static,
		}
	}
	return true
}

// resolveColumnPaths finds each path in the template. The last of duplicate
// members wins, as it does for the generic reader.
func resolveColumnPaths(
	template compactPrimaryTemplateView, resolvers []UnifiedHoleResolver, paths []columnPath, keyScratch []byte,
) bool {
	var skeleton [4096]byte
	var tape [512]vibejson.IndexEntry
	src, index, ok := compactProjectionTemplateIndex(template, skeleton[:], tape[:])
	if !ok || len(index.Entries) == 0 {
		return false
	}
	entries := index.Entries
	clear(paths)
	if entries[0].Kind() != document.Object {
		for i := range resolvers {
			if paths[i], ok = columnPathAt(&resolvers[i], src, entries, 0, 0, 0, len(template.static), keyScratch); !ok {
				return false
			}
		}
		return true
	}
	// One pass over the members serves every path.
	child, hole := 1, 0
	for range int(entries[0].Count()) {
		value := child + 1
		if value >= len(entries) || entries[child].Flags()&document.TapeFlagKey == 0 {
			return false
		}
		key, ok := compactProjectionKeyBytes(src, &entries[child], keyScratch)
		if !ok {
			return false
		}
		for i := range resolvers {
			if !bytes.Equal(key, resolvers[i].segment(0)) {
				continue
			}
			var free []byte
			if entries[child].Flags()&document.TapeFlagEscaped == 0 {
				free = keyScratch // key does not occupy it
			}
			if paths[i], ok = columnPathAt(&resolvers[i], src, entries, value, 1, hole, len(template.static), free); !ok {
				return false
			}
		}
		holes, ok := compactProjectionSubtreeHoles(entries, value)
		if !ok {
			return false
		}
		hole += holes
		step := int(entries[value].Next)
		if step <= 0 || step > len(entries)-value {
			return false
		}
		child = value + step
	}
	return true
}

// columnPathAt resolves r's segments from seg on within the value at
// entries[at], whose first hole is hole. A later duplicate member replaces an
// earlier one, as in reading the document. It fails, leaving the shape's rows
// to the document reader, where that would report an error.
func columnPathAt(
	r *UnifiedHoleResolver, src []byte, entries []vibejson.IndexEntry, at, seg, hole, static int, keyScratch []byte,
) (path columnPath, ok bool) {
	e := &entries[at]
	kind := e.Kind()
	if seg == len(r.segments) {
		if kind != document.Array && kind != document.Object {
			return columnPath{kind: columnPathScalar, hole: hole, holes: 1}, e.Next == 1
		}
		holes, ok := compactProjectionSubtreeHoles(entries, at)
		// The skeleton spells every hole null, four bytes the static template
		// does not have.
		path = columnPath{
			kind: columnPathContainer, hole: hole, holes: holes,
			from: int(e.Start) - 4*hole, to: int(e.End) - 4*(hole+holes),
		}
		return path, ok && path.from >= 0 && path.to >= path.from && path.to <= static
	}
	index := -1
	switch kind {
	case document.Object:
	case document.Array:
		if index = r.segmentIndex(seg); index < 0 {
			return path, false
		}
	default:
		return path, true // nothing below a scalar
	}
	value := at + 1
	for member := range int(e.Count()) {
		match := member == index
		if kind == document.Object {
			if value >= len(entries) || entries[value].Flags()&document.TapeFlagKey == 0 {
				return path, false
			}
			key, ok := compactProjectionKeyBytes(src, &entries[value], keyScratch)
			if !ok {
				return path, false
			}
			match = bytes.Equal(key, r.segment(seg))
			value++
		}
		if value >= len(entries) {
			return path, false
		}
		if match {
			if path, ok = columnPathAt(r, src, entries, value, seg+1, hole, static, keyScratch); !ok {
				return path, false
			}
		}
		holes, ok := compactProjectionSubtreeHoles(entries, value)
		step := int(entries[value].Next)
		if !ok || step <= 0 || step > len(entries)-value {
			return path, false
		}
		hole += holes
		value += step
	}
	return path, true
}

// columnBlockClass is the most specific kind that carries every row of v.
func columnBlockClass(v *compactStreamView) ColumnBlockKind {
	switch v.kind {
	case compactStreamFOR:
		if v.width < 64 && len(v.data) >= 8 {
			return ColumnBlockInts
		}
	case compactStreamDelta, compactStreamDeltaPack:
		return ColumnBlockInts
	case compactStreamPrefixInt, compactStreamRankAffine:
		prefix, ok := v.dictionaryEntry(0)
		suffix, suffixOK := v.dictionaryEntry(1)
		if !ok || !suffixOK || len(v.data) < 2 {
			return ColumnBlockJSON
		}
		if len(prefix)+len(suffix) == 0 {
			// Stored documents are valid JSON, so a bare number has no padding.
			return ColumnBlockInts
		}
		if v.data[0]&1 != 0 && len(prefix) != 0 && len(suffix) != 0 && prefix[0] == '"' {
			return ColumnBlockDigits
		}
	case compactStreamDictionary, compactStreamCrossFD:
		if v.dictCount == 0 {
			return ColumnBlockJSON
		}
		for id := range v.dictCount {
			entry, ok := v.dictionaryEntry(id)
			if !ok {
				return ColumnBlockJSON
			}
			if _, ok = CanonicalIntValue(entry); !ok {
				return ColumnBlockDict
			}
		}
		return ColumnBlockInts
	case compactStreamCrossDelta:
		if len(v.data) >= vccCrossDeltaHdrBytes && v.data[3]&vccStreamFlagDate == 0 {
			return ColumnBlockInts
		}
	}
	return ColumnBlockJSON
}

// classify is columnBlockClass for rows [first, first+count) of v. Fewer rows
// than a dictionary has entries are judged by the entries they use.
func (w *ColumnBlockWorkspace) classify(v *compactStreamView, first, count int) ColumnBlockKind {
	if v.kind != compactStreamDictionary || count >= v.dictCount {
		return columnBlockClass(v)
	}
	w.dictInts = columnGrow(w.dictInts, count)
	if !w.dictionaryCodes(w.dictInts, v, first) {
		return ColumnBlockJSON
	}
	for _, code := range w.dictInts {
		entry, ok := v.dictionaryEntry(int(code))
		if !ok {
			return ColumnBlockJSON
		}
		if _, ok = CanonicalIntValue(entry); !ok {
			return ColumnBlockDict
		}
	}
	return ColumnBlockInts
}

func sameDigitAffixes(a, b *compactStreamView) bool {
	ap, _ := a.dictionaryEntry(0)
	bp, _ := b.dictionaryEntry(0)
	as, _ := a.dictionaryEntry(1)
	bs, _ := b.dictionaryEntry(1)
	return string(ap) == string(bp) && string(as) == string(bs) && a.data[1] == b.data[1]
}

func (w *ColumnBlockWorkspace) loadColumn(col, start, rows int) bool {
	fields, shapes := len(w.blocks), len(w.counts)
	b := &w.blocks[col]
	*b = ColumnBlock{}
	var lead *compactStreamView
	carriers, carrier := 0, 0
	for s := range shapes {
		source := &w.sources[s*fields+col]
		if source.kind == columnPathAbsent {
			continue
		}
		carrier = s
		kind := ColumnBlockJSON
		var view *compactStreamView
		if source.kind == columnPathScalar {
			view = &w.views[source.view]
			kind = w.classify(view, w.counts[s].first, w.counts[s].count)
		}
		if carriers == 0 {
			b.Kind, lead = kind, view
		} else if kind != b.Kind || kind == ColumnBlockDigits && !sameDigitAffixes(lead, view) {
			b.Kind = ColumnBlockJSON
		}
		b.Count += w.counts[s].count
		carriers++
	}
	if carriers == 0 {
		return true
	}
	scratch := &w.columns[col]
	if b.Count != rows {
		scratch.nulls = columnGrow(scratch.nulls, (rows+63)/64)
		clear(scratch.nulls)
		for r, s := range w.rowShape {
			if w.sources[int(s)*fields+col].kind == columnPathAbsent {
				scratch.nulls[r>>6] |= 1 << (r & 63)
			}
		}
		b.Nulls = scratch.nulls
	}
	if w.SplitShapes && carriers == 1 && b.Count >= splitMinRows && w.splits(&w.sources[carrier*fields+col]) {
		return w.loadShape(b, &w.sources[carrier*fields+col], carrier, start)
	}
	if b.Kind == ColumnBlockDigits {
		b.setAffixes(lead)
	}
	if w.NullInts && b.Kind == ColumnBlockJSON && carriers == 1 && lead != nil {
		if digits, ok := alphabetDigits(lead); ok {
			scratch.ints, scratch.isNull = columnGrow(scratch.ints, b.Count), columnGrow(scratch.isNull, b.Count)
			if anyNull, ok := alphabetInts(lead, &digits, w.counts[carrier].first, scratch.ints, scratch.isNull); ok {
				if b.Kind, b.Ints = ColumnBlockInts, scratch.ints; anyNull {
					b.Kind, b.IsNull = ColumnBlockNullInts, scratch.isNull
				}
				return true
			}
		}
	}

	// Each shape's values decode into one run. A column one shape carries is
	// then already in row order; any other is merged by the rows' shapes.
	size, at := b.Count, 0
	if carriers > 1 {
		size, at = 2*b.Count, b.Count
	}
	if b.Kind == ColumnBlockJSON {
		scratch.spans = columnGrow(scratch.spans, size)
	} else {
		scratch.ints = columnGrow(scratch.ints, size)
	}
	scratch.entries, scratch.data = scratch.entries[:0], scratch.data[:0]
	scratch.parts = columnGrow(scratch.parts, shapes)
	for s := range shapes {
		source := &w.sources[s*fields+col]
		n := w.counts[s].count
		if source.kind == columnPathAbsent {
			scratch.parts[s] = -1
			continue
		}
		scratch.parts[s] = at
		ok := false
		switch {
		case source.kind == columnPathContainer:
			ok = w.loadContainer(scratch, source, s, start, scratch.spans[at:at+n])
		case b.Kind == ColumnBlockJSON:
			ok = w.loadSpans(scratch, &w.views[source.view], w.views[source.view-source.hole:], source.hole, s, start, scratch.spans[at:at+n])
		default:
			ok = w.loadInts(scratch, b.Kind, &w.views[source.view], w.views[source.view-source.hole:], source.hole, s, start, scratch.ints[at:at+n])
		}
		if !ok {
			return false
		}
		at += n
	}
	if carriers > 1 {
		if b.Kind == ColumnBlockJSON {
			mergeShapeRuns(scratch.spans, w.rowShape, scratch.parts)
		} else {
			mergeShapeRuns(scratch.ints, w.rowShape, scratch.parts)
		}
	}
	b.lend(scratch)
	return true
}

func (b *ColumnBlock) setAffixes(v *compactStreamView) {
	b.Prefix, _ = v.dictionaryEntry(0)
	b.Suffix, _ = v.dictionaryEntry(1)
	b.Width = int(v.data[1])
}

// lend points b at the values loaded into scratch for its kind.
func (b *ColumnBlock) lend(scratch *columnBlockScratch) {
	switch b.Kind {
	case ColumnBlockJSON:
		b.Spans, b.Data = scratch.spans[:b.Count], scratch.data
	case ColumnBlockDict:
		b.Codes, b.Entries = scratch.ints[:b.Count], scratch.entries
	default:
		b.Ints = scratch.ints[:b.Count]
	}
}

// splitMinRows is the values from which columns save more than they cost: a
// reader has to put the texts together again, and each key and column header
// is paid for once.
const splitMinRows = 128

// splits reports whether the values of a source are containers that repeat
// more text than their columns store. Columns of long or random strings would
// save a reader little and cost it more.
func (w *ColumnBlockWorkspace) splits(source *columnSource) bool {
	if source.kind != columnPathContainer {
		return false
	}
	stored := 0
	for h := range source.holes {
		v := &w.views[source.view+h]
		stored += v.encoded / max(v.count, 1)
	}
	return source.to-source.from > stored
}

// loadShape fills b with the containers of the only shape that has the column.
func (w *ColumnBlockWorkspace) loadShape(b *ColumnBlock, source *columnSource, shape, start int) bool {
	b.Kind = ColumnBlockShape
	b.Shape.Static = source.static[source.from:source.to]
	holes, columns := len(w.holes), len(w.holeCols)
	last := 0
	shapeBase := source.view - source.hole
	for h := range source.holes {
		at := int(readUint32(source.ends[(source.hole+h)*4:])) - source.from
		if at < last || at > len(b.Shape.Static) {
			return false
		}
		last = at
		w.holes = append(w.holes, uint32(at))
		if !w.loadHole(&w.views[source.view+h], w.views[shapeBase:], source.hole+h, shape, start) {
			return false
		}
	}
	b.Shape.Holes, b.Shape.Columns = w.holes[holes:], w.holeCols[columns:]
	return true
}

// loadHole appends one stream's values for shape's rows to w.holeCols.
func (w *ColumnBlockWorkspace) loadHole(view *compactStreamView, shapeViews []compactStreamView, hole, shape, start int) bool {
	if w.holesUsed == len(w.holeData) {
		w.holeData = append(w.holeData, columnBlockScratch{})
	}
	scratch := &w.holeData[w.holesUsed]
	w.holesUsed++
	scratch.entries, scratch.data = scratch.entries[:0], scratch.data[:0]
	n := w.counts[shape].count
	b := ColumnBlock{Kind: columnBlockClass(view), Count: n}
	ok := false
	if b.Kind == ColumnBlockJSON {
		scratch.spans = columnGrow(scratch.spans, n)
		ok = w.loadSpans(scratch, view, shapeViews, hole, shape, start, scratch.spans)
	} else {
		if b.Kind == ColumnBlockDigits {
			b.setAffixes(view)
		}
		scratch.ints = columnGrow(scratch.ints, n)
		ok = w.loadInts(scratch, b.Kind, view, shapeViews, hole, shape, start, scratch.ints)
	}
	b.lend(scratch)
	w.holeCols = append(w.holeCols, b)
	return ok
}

// mergeShapeRuns moves each shape's run, starting at next[shape], to the
// front of vals in row order. A shape without the column has next < 0.
func mergeShapeRuns[T any](vals []T, rowShape []uint16, next []int) {
	k := 0
	for _, s := range rowShape {
		at := next[s]
		if at < 0 {
			continue
		}
		next[s] = at + 1
		vals[k] = vals[at]
		k++
	}
}

// loadInts decodes one shape's integers, digit values, or dictionary codes.
func (w *ColumnBlockWorkspace) loadInts(
	scratch *columnBlockScratch, kind ColumnBlockKind, v *compactStreamView, shapeViews []compactStreamView, hole, shape, start int, out []int64,
) bool {
	first := w.counts[shape].first
	switch v.kind {
	case compactStreamCrossDelta:
		if len(v.data) < vccCrossDeltaHdrBytes {
			return false
		}
		refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
		if refHole >= hole || refHole >= len(shapeViews) || !v.validateCrossDeltaRef(hole, &shapeViews[refHole]) {
			return false
		}
		ref := &shapeViews[refHole]
		for i := range out {
			refVal, ok := ref.vccIntAt(first + i)
			if !ok {
				return false
			}
			val, _, ok := v.decodeCrossDeltaAt(first+i, refVal)
			if !ok {
				return false
			}
			out[i] = val
		}
		return true
	case compactStreamCrossFD:
		if len(v.data) < vccCrossFDHdrBytes {
			return false
		}
		refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
		if refHole >= hole || refHole >= len(shapeViews) || !v.validateCrossFDRef(hole, &shapeViews[refHole]) {
			return false
		}
		ref := &shapeViews[refHole]
		if !w.dictionaryCodes(out, ref, first) {
			return false
		}
		for i, refID := range out {
			bID, ok := v.crossFDIDAt(first+i, uint32(refID))
			if !ok {
				return false
			}
			out[i] = int64(bID)
		}
		return finishDictionaryLoad(w, scratch, kind, v, out)
	case compactStreamDictionary:
		if !w.dictionaryCodes(out, v, first) {
			return false
		}
		return finishDictionaryLoad(w, scratch, kind, v, out)
	case compactStreamFOR:
		base := int64(binary.LittleEndian.Uint64(v.data))
		if base > 0 && uint64(1)<<v.width-1 > uint64(1<<63-1)-uint64(base) {
			return false
		}
		return w.unpack(out, v.data[8:], first, base, int(v.width))
	case compactStreamDelta:
		return varintDeltaInts(out, v.data, v.count, first, 0)
	case compactStreamDeltaPack:
		return packedDeltaInts(out, v.data, v.count, first, 0)
	case compactStreamRankAffine:
		if len(v.data) != 18 {
			return false
		}
		base := int64(binary.LittleEndian.Uint64(v.data[2:]))
		step := int64(binary.LittleEndian.Uint64(v.data[10:]))
		if len(w.counts) == 1 {
			for i := range out {
				out[i] = base + step*int64(start+i)
			}
			return start+len(out) <= v.count
		}
		for i, r := range w.shapeRun[w.counts[shape].at:][:len(out)] {
			out[i] = base + step*int64(start+int(r))
		}
		return start+len(w.rowShape) <= v.count
	case compactStreamPrefixInt:
		switch {
		case v.data[0]&2 != 0:
			if len(v.data) != 18 {
				return false
			}
			base := int64(binary.LittleEndian.Uint64(v.data[2:]))
			step := int64(binary.LittleEndian.Uint64(v.data[10:]))
			for i := range out {
				out[i] = base + step*int64(first+i)
			}
			return true
		case v.data[0]&4 != 0:
			return packedDeltaInts(out, v.data, v.count, first, 2)
		default:
			return varintDeltaInts(out, v.data, v.count, first, 2)
		}
	}
	return false
}

func finishDictionaryLoad(w *ColumnBlockWorkspace, scratch *columnBlockScratch, kind ColumnBlockKind, v *compactStreamView, out []int64) bool {
	if kind == ColumnBlockInts && len(out) < v.dictCount {
		for i, code := range out {
			entry, _ := v.dictionaryEntry(int(code))
			out[i], _ = CanonicalIntValue(entry)
		}
		return true
	}
	if kind == ColumnBlockInts {
		w.dictInts = columnGrow(w.dictInts, v.dictCount)
		for id := range w.dictInts {
			entry, _ := v.dictionaryEntry(id)
			w.dictInts[id], _ = CanonicalIntValue(entry)
		}
		for i, code := range out {
			out[i] = w.dictInts[code]
		}
		return true
	}
	if shift := int64(len(scratch.entries)); shift != 0 {
		for i := range out {
			out[i] += shift
		}
	}
	for id := range v.dictCount {
		entry, _ := v.dictionaryEntry(id)
		scratch.entries = append(scratch.entries, entry)
	}
	return true
}

func (w *ColumnBlockWorkspace) dictionaryCodes(out []int64, v *compactStreamView, first int) bool {
	if !w.unpack(out, v.data, first, 0, int(v.width)) {
		return false
	}
	top := uint64(0)
	for _, code := range out {
		top = max(top, uint64(code))
	}
	return top < uint64(v.dictCount)
}

// unpack reads len(out) offsets of width bits starting at ordinal first.
func (w *ColumnBlockWorkspace) unpack(out []int64, packed []byte, first int, base int64, width int) bool {
	skip := first & 7
	at := first / 8 * width
	n := columnbatch.PackedByteLen(skip+len(out), width)
	if width > 64 || at+n > len(packed) {
		return false
	}
	if skip == 0 {
		columnbatch.UnpackFORInt64(out, packed[at:at+n], base, width)
		return true
	}
	w.unpacked = columnGrow(w.unpacked, skip+len(out))
	columnbatch.UnpackFORInt64(w.unpacked, packed[at:at+n], base, width)
	copy(out, w.unpacked[skip:])
	return true
}

// columnRestart opens the restart block at block of a delta-coded stream.
func columnRestart(data []byte, count, block, prefix int) (value int64, cursor int, ok bool) {
	at := prefix + block*4
	if at+4 > len(data) || block*compactStreamRestart >= count {
		return 0, 0, false
	}
	offset := binary.LittleEndian.Uint32(data[at:])
	if uint64(offset)+8 > uint64(len(data)) {
		return 0, 0, false
	}
	return int64(binary.LittleEndian.Uint64(data[offset:])), int(offset) + 8, true
}

// allBytes reports whether b, at least 8 bytes long, repeats word's byte.
func allBytes(b []byte, word uint64) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:]) != word {
			return false
		}
	}
	return binary.LittleEndian.Uint64(b[len(b)-8:]) == word
}

func varintDeltaInts(out []int64, data []byte, count, first, prefix int) bool {
	for done := 0; done < len(out); {
		row := first + done
		value, cursor, ok := columnRestart(data, count, row/compactStreamRestart, prefix)
		if !ok {
			return false
		}
		skip := row % compactStreamRestart
		stop := min(compactStreamRestart, skip+len(out)-done)
		if skip == 0 && stop == compactStreamRestart && cursor+stop <= len(data) {
			deltas := data[cursor : cursor+stop-1]
			if step := uint64(deltas[0]) * 0x0101010101010101; step>>63 == 0 && allBytes(deltas, step) {
				delta := int64(step>>1&0x7f) ^ -int64(step&1)
				for i := range out[done : done+stop] {
					out[done+i] = value + int64(i)*delta
				}
				done += stop
				continue
			}
		}
		for i := range stop {
			if i != 0 {
				u, n, ok := readCompactUvarint(data[cursor:])
				if !ok {
					return false
				}
				cursor += n
				value += int64(u>>1) ^ -int64(u&1)
			}
			if i >= skip {
				out[done] = value
				done++
			}
		}
	}
	return true
}

func packedDeltaInts(out []int64, data []byte, count, first, prefix int) bool {
	var steps [compactStreamRestart]int64
	for done := 0; done < len(out); {
		row := first + done
		value, cursor, ok := columnRestart(data, count, row/compactStreamRestart, prefix)
		if !ok || cursor >= len(data) {
			return false
		}
		width := int(data[cursor])
		cursor++
		skip := row % compactStreamRestart
		stop := min(compactStreamRestart, skip+len(out)-done)
		n := columnbatch.PackedByteLen(stop-1, width)
		if width > 64 || n > len(data)-cursor {
			return false
		}
		// steps[0] stays zero, so the first value is the restart's own.
		columnbatch.UnpackFORInt64(steps[1:stop], data[cursor:cursor+n], 0, width)
		for i, step := range steps[:stop] {
			value += int64(uint64(step)>>1) ^ -(step & 1)
			if i >= skip {
				out[done] = value
				done++
			}
		}
	}
	return true
}

// loadSpans renders one shape's exact spellings into scratch.data.
func (w *ColumnBlockWorkspace) loadSpans(
	scratch *columnBlockScratch, v *compactStreamView, shapeViews []compactStreamView, hole, shape, start int, spans []ColumnSpan,
) bool {
	first := w.counts[shape].first
	data := scratch.data
	switch v.kind {
	case compactStreamCrossDelta:
		if len(v.data) < vccCrossDeltaHdrBytes {
			return false
		}
		refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
		if refHole >= hole || refHole >= len(shapeViews) || !v.validateCrossDeltaRef(hole, &shapeViews[refHole]) {
			return false
		}
		ref := &shapeViews[refHole]
		for i := range spans {
			refVal, ok := ref.vccIntAt(first + i)
			if !ok {
				return false
			}
			begin := len(data)
			if data, ok = v.appendCrossDeltaAt(data, first+i, refVal); !ok {
				return false
			}
			spans[i] = ColumnSpan{uint32(begin), uint32(len(data))}
		}
	case compactStreamCrossFD:
		if len(v.data) < vccCrossFDHdrBytes {
			return false
		}
		refHole := int(binary.LittleEndian.Uint16(v.data[0:]))
		if refHole >= hole || refHole >= len(shapeViews) || !v.validateCrossFDRef(hole, &shapeViews[refHole]) {
			return false
		}
		ref := &shapeViews[refHole]
		w.codes = columnGrow(w.codes, len(spans))
		if !w.dictionaryCodes(w.codes, ref, first) {
			return false
		}
		base := uint32(len(data))
		scratch.data = append(data, v.dictData...)
		for i, refID := range w.codes {
			code, ok := v.crossFDIDAt(first+i, uint32(refID))
			if !ok {
				return false
			}
			begin := uint32(0)
			if code != 0 {
				begin = uint32(binary.LittleEndian.Uint16(v.dictDir[(code-1)*2:]))
			}
			end := uint32(binary.LittleEndian.Uint16(v.dictDir[code*2:]))
			if end < begin || int(end) > len(v.dictData) {
				return false
			}
			spans[i] = ColumnSpan{base + begin, base + end}
		}
		return true
	case compactStreamDictionary:
		w.codes = columnGrow(w.codes, len(spans))
		if !w.dictionaryCodes(w.codes, v, first) {
			return false
		}
		base := uint32(len(data))
		scratch.data = append(data, v.dictData...)
		for i, code := range w.codes {
			begin := uint32(0)
			if code != 0 {
				begin = uint32(binary.LittleEndian.Uint16(v.dictDir[(code-1)*2:]))
			}
			end := uint32(binary.LittleEndian.Uint16(v.dictDir[code*2:]))
			if end < begin || int(end) > len(v.dictData) {
				return false
			}
			spans[i] = ColumnSpan{base + begin, base + end}
		}
		return true
	case compactStreamFront:
		return frontSpans(scratch, v, first, spans)
	case compactStreamStructural:
		return w.structuralSpans(scratch, v, first, spans)
	case compactStreamDictFSST:
		return tableDictSpans(scratch, v, first, spans)
	case compactStreamRankAffine:
		for i := range spans {
			r := i
			if len(w.counts) != 1 {
				r = int(w.shapeRun[w.counts[shape].at+i])
			}
			begin := len(data)
			var ok bool
			if data, ok = v.appendValue(data, start+r); !ok {
				return false
			}
			spans[i] = ColumnSpan{uint32(begin), uint32(len(data))}
		}
	default:
		var state compactStreamSequentialState
		if first != 0 {
			state.next = -1
			state.seek(v, first)
		}
		for i := range spans {
			begin := len(data)
			var ok bool
			if data, ok = state.appendValue(data, v, first+i); !ok {
				return false
			}
			spans[i] = ColumnSpan{uint32(begin), uint32(len(data))}
		}
	}
	scratch.data = data
	return true
}

// loadContainer renders one shape's objects or arrays: the template's bytes
// with each row's scalars between them.
func (w *ColumnBlockWorkspace) loadContainer(
	scratch *columnBlockScratch, source *columnSource, shape, start int, spans []ColumnSpan,
) bool {
	rows := len(spans)
	pieces := &w.pieces
	pieces.data = pieces.data[:0]
	pieces.spans = columnGrow(pieces.spans, rows*source.holes)
	w.bounds = columnGrow(w.bounds, source.holes)
	from := source.from
	shapeBase := source.view - source.hole
	for i := range w.bounds {
		to := int(readUint32(source.ends[(source.hole+i)*4:]))
		if to < from || to > source.to {
			return false
		}
		rendered := pieces.spans[i*rows : (i+1)*rows]
		if !w.loadSpans(pieces, &w.views[source.view+i], w.views[shapeBase:], source.hole+i, shape, start, rendered) {
			return false
		}
		w.bounds[i] = columnPiece{spans: rendered, from: from, to: to}
		from = to
	}
	data, static := scratch.data, source.static
	for r := range spans {
		begin := len(data)
		for i := range w.bounds {
			piece := &w.bounds[i]
			data = append(data, static[piece.from:piece.to]...)
			span := piece.spans[r]
			data = append(data, pieces.data[span.Start:span.End]...)
		}
		data = append(data, static[from:source.to]...)
		spans[r] = ColumnSpan{uint32(begin), uint32(len(data))}
	}
	scratch.data = data
	return true
}

// frontSpans expands a front-coded stream, each value from its predecessor.
func frontSpans(scratch *columnBlockScratch, v *compactStreamView, first int, spans []ColumnSpan) bool {
	data := scratch.data
	cursor, previous := 0, 0
	k := 0
	for row := first &^ (compactStreamRestart - 1); k < len(spans); row++ {
		begin := len(data)
		prefix, suffix := uint64(0), uint64(0)
		if row%compactStreamRestart == 0 {
			at := row / compactStreamRestart * 4
			if at+4 > len(v.data) {
				return false
			}
			offset := binary.LittleEndian.Uint32(v.data[at:])
			if uint64(offset) > uint64(len(v.data)) {
				return false
			}
			cursor = int(offset)
			length, n, ok := readCompactUvarint(v.data[cursor:])
			if !ok {
				return false
			}
			cursor += n
			suffix = length
		} else {
			if cursor >= len(v.data) {
				return false
			}
			packed := v.data[cursor]
			cursor++
			prefix, suffix = uint64(packed>>4), uint64(packed&15)
			if packed == 0xff {
				var n int
				var ok bool
				if prefix, n, ok = readCompactUvarint(v.data[cursor:]); !ok {
					return false
				}
				cursor += n
				if suffix, n, ok = readCompactUvarint(v.data[cursor:]); !ok {
					return false
				}
				cursor += n
			}
		}
		if prefix > uint64(begin-previous) || suffix > uint64(len(v.data)-cursor) {
			return false
		}
		data = append(data, data[previous:previous+int(prefix)]...)
		data = append(data, v.data[cursor:cursor+int(suffix)]...)
		cursor += int(suffix)
		previous = begin
		if row >= first {
			spans[k] = ColumnSpan{uint32(begin), uint32(len(data))}
			k++
		}
	}
	scratch.data = data
	return true
}
