package storeio

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/templatepage"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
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

	// Encoded-page literal matching state (PR 8).
	wants       []ColumnWant
	wantBackoff int
	wantKeep    []uint64
	wantShape   []uint64
	wantTmpBits []uint64
	wantDict    []bool
	wantRows    []int
	wantTmp     []byte
	wantTplBits []uint64
	tplPage     *templatepage.Page
	tplFilter   *templatepage.FilterScratch
	tplScratch  templatepage.Template
	tplArena    []byte
	tplRows     [][]byte
	tplPreds    []templatepage.Predicate
	lastExact   bool
	lastKeep    []uint64
	lastOffsets []int
}

type columnBlockScratch struct {
	nulls      []uint64
	isNull     []bool
	ints       []int64
	entries    [][]byte
	data       []byte
	spans      []ColumnSpan
	unionSpans []compactprimary.ColumnSpan
	parts      []int // next value of each shape's run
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
	n += int64(cap(w.wantKeep)+cap(w.wantShape)+cap(w.wantTmpBits)+cap(w.wantTplBits)+cap(w.wantRows))*8 + int64(cap(w.wantDict)+cap(w.wantTmp)+cap(w.tplArena))
	for _, columns := range [][]columnBlockScratch{w.columns[:cap(w.columns)], w.holeData[:cap(w.holeData)]} {
		for i := range columns {
			c := &columns[i]
			n += int64(cap(c.nulls)+cap(c.ints)+cap(c.spans)+cap(c.unionSpans)+cap(c.parts))*8 +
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
	w.clearMatchState()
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
	clear(w.tplArena[:cap(w.tplArena)])
	clear(w.tplRows[:cap(w.tplRows)])
	if w.tplPage != nil {
		*w.tplPage = templatepage.Page{}
	}
	clear(w.tplScratch.Literals[:cap(w.tplScratch.Literals)])
	w.tplScratch.Literals = w.tplScratch.Literals[:0]
	w.tplScratch.Parts = w.tplScratch.Parts[:0]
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
	clear(c.unionSpans[:cap(c.unionSpans)])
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
			if n := stop - c.row; n > 0 {
				if len(w.wants) != 0 && offset == 0 && limit < 0 && !c.leaf.hasUnion && c.leaf.shapeCount > 0 {
					if kept, exact, matched := w.matchLeafWants(&c.leaf, f.resolvers, c.row, stop); matched {
						if kept == 0 {
							scanned += n
							c.row = stop
							continue
						}
						if kept < n && kept*columnPickShare <= n && w.pickMatched(&c.leaf, f.resolvers, c.row, exact) {
							w.leaf, w.first, w.visited = &c.leaf, c.row, n
							err = visit(kept, w.blocks)
							w.leaf, w.visited = nil, 0
							w.clearMatchState()
							if err != nil {
								return scanned, native, err
							}
							native += kept
							scanned += n
							c.row = stop
							continue
						}
						if w.loadMatched(&c.leaf, f.resolvers, c.row, stop, kept, exact) {
							w.leaf, w.first, w.visited = &c.leaf, c.row, n
							err = visit(n, w.blocks)
							w.leaf, w.visited = nil, 0
							w.clearMatchState()
							if err != nil {
								return scanned, native, err
							}
							native += n
							scanned += n
							c.row = stop
							continue
						}
						w.clearMatchState()
					}
				}
				if w.load(&c.leaf, f.resolvers, c.row, stop) {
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
			if !bytes.Equal(key, resolvers[i].Segment(0)) {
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
	r *UnifiedHoleResolver,
	src []byte, entries []vibejson.IndexEntry, at, seg, hole, static int, keyScratch []byte,
) (path columnPath, ok bool) {
	e := &entries[at]
	kind := e.Kind()
	if seg == r.SegmentCount() {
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
		if index = r.SegmentIndex(seg); index < 0 {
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
			match = bytes.Equal(key, r.Segment(seg))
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
