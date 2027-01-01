package durable

import (
	"bytes"
	"fmt"
	"sync/atomic"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// ColumnBlockScratch is the reusable state of VisitColumnBlocks.
type ColumnBlockScratch struct {
	storage  storeio.ColumnBlockWorkspace
	lower    []byte
	fallback []byte
	overflow []byte
	document []byte // a typed row as JSON

	// Offset is how many rows the next visit passes over.
	Offset int

	// The scan in progress.
	cursor storeio.PrimaryGraphCursor
	table  *Table
	rows   *Snapshot         // between calls of VisitRowsAt
	typed  *TypedTupleSchema // of the table's typed rows, or nil
	bounds storeio.CommonPrimaryLeafBounds
	row    func(raw []byte) error
	inline func(raw []byte, overflow storeio.PageRef) error // readRow
}

// SplitShapes makes VisitColumnBlocks deliver objects and arrays split by
// document shape; see [storeio.ColumnBlockShape].
func (s *ColumnBlockScratch) SplitShapes(split bool) { s.storage.SplitShapes = split }

// NullInts makes VisitColumnBlocks deliver integers among nulls as numbers; see
// [storeio.ColumnBlockNullInts].
func (s *ColumnBlockScratch) NullInts(ints bool) { s.storage.NullInts = ints }

// SetWants configures sound encoded-page literal predicates evaluated before
// decoding projected columns; see [storeio.ColumnWant].
func (s *ColumnBlockScratch) SetWants(wants []storeio.ColumnWant) { s.storage.SetWants(wants) }

// LastExact reports whether the current VisitColumnBlocks callback received
// only rows guaranteed to satisfy every configured ColumnWant.
func (s *ColumnBlockScratch) LastExact() bool { return s.storage.LastExact() }

// LastKeep returns the surviving-row bitset for the current VisitColumnBlocks
// callback when encoded matching eliminated rows from a dense block.
func (s *ColumnBlockScratch) LastKeep() []uint64 { return s.storage.LastKeep() }

// LastOffsets returns the leaf-relative row offsets of the current
// VisitColumnBlocks callback when sparse picked rows were delivered.
func (s *ColumnBlockScratch) LastOffsets() []int { return s.storage.LastOffsets() }

// AppendKey appends the primary key of row i of the block being delivered, or
// of the single row when i is 0 and a row is. It reports false outside
// VisitColumnBlocks' callbacks.
func (s *ColumnBlockScratch) AppendKey(dst []byte, i int) ([]byte, bool) {
	return s.storage.AppendKey(dst, i)
}

// Scrub clears every stored value the scratch still holds, keeping its buffers.
func (s *ColumnBlockScratch) Scrub() {
	clear(s.lower[:cap(s.lower)])
	clear(s.fallback[:cap(s.fallback)])
	clear(s.overflow[:cap(s.overflow)])
	clear(s.document[:cap(s.document)])
	s.storage.Scrub()
}

// Bytes reports the scratch's retained bytes.
func (s *ColumnBlockScratch) Bytes() int64 {
	return s.storage.Bytes() + int64(cap(s.lower)+cap(s.fallback)+cap(s.overflow)+cap(s.document))
}

// ColumnBlockResult counts the rows VisitColumnBlocks delivered; Native of
// them arrived in column blocks.
type ColumnBlockResult struct{ Rows, Native int }

// HasDocumentLeaves reports whether VisitColumnBlocks can read the snapshot: a
// columnar table stores no documents.
func (s *Snapshot) HasDocumentLeaves() bool {
	return s != nil && s.collection != nil && s.live == nil && !s.collection.isColumnar()
}

// HasDocuments reports whether the snapshot's rows are documents, so that
// VisitMasksProjectedBounds can read them.
func (s *Snapshot) HasDocuments() bool {
	return s != nil && s.collection != nil && !s.collection.isColumnar()
}

// VisitColumnBlocks reads the primary range [lower, upper) of the snapshot in
// key order as typed columns, with column i holding f's path i. A call gets
// rows of one stored leaf, at most chunk of them when chunk is positive. An
// empty bound is open. It passes over the first scratch.Offset rows, and reads
// at most limit rows when limit is not negative. Rows of a leaf the projection cannot answer as typed
// scalars go to row as whole documents, in their place in key order. Rows of
// leaves that skip, unless nil, rules out are not read; concurrent calls may
// share skip.
func (s *Snapshot) VisitColumnBlocks(
	f *ProjectionFilter,
	lower, upper []byte,
	lowerExclusive bool,
	limit, chunk int,
	skip *DataSkippingFilter,
	scratch *ColumnBlockScratch,
	visit func(rows int, columns []storeio.ColumnBlock) error,
	row func(raw []byte) error,
) (ColumnBlockResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return ColumnBlockResult{}, ErrClosed
	}
	if s.live != nil {
		return ColumnBlockResult{}, ErrLiveSnapshot
	}
	if f == nil || f.inner == nil {
		return ColumnBlockResult{}, fmt.Errorf("vibedb: invalid primary projection filter")
	}
	if s.collection.isColumnar() {
		return ColumnBlockResult{}, fmt.Errorf("vibedb: a columnar table has no document leaves to read as blocks")
	}
	if lowerExclusive && len(lower) != 0 {
		scratch.lower = append(append(scratch.lower[:0], lower...), 0)
		lower = scratch.lower
	}
	if limit == 0 || len(lower) != 0 && len(upper) != 0 && string(lower) >= string(upper) {
		return ColumnBlockResult{}, nil
	}
	leafBounds := s.leafBounds()
	cursor := &scratch.cursor
	if err := s.initPrimaryCursor(cursor, lower, upper); err != nil {
		return ColumnBlockResult{}, err
	}
	cursor.AdoptSpliceScratch(scratch.fallback)
	if scratch.inline == nil {
		scratch.inline = scratch.readRow
	}
	scratch.table, scratch.bounds, scratch.row = s.collection, leafBounds, row
	scratch.typed = s.collection.TypedTupleSchema()
	defer scratch.finish()
	var skipper storeio.LeafSkipper
	if skip != nil && skip.count != 0 {
		skipper = (*leafSkipper)(skip)
	}
	rows, native, err := cursor.VisitColumnBlocks(
		f.inner, &scratch.storage, scratch.Offset, limit, chunk, skipper, visit, scratch.inline,
	)
	return ColumnBlockResult{Rows: rows, Native: native}, err
}

// VisitRowsAt passes on single rows: those that offsets, in ascending order,
// count from the row at key on. They must lie in the leaf of key, as the rows of
// a block that VisitColumnBlocks delivered from this snapshot do. With f they
// come as columns, as [storeio.PrimaryGraphCursor.VisitLeafColumns] says, and
// otherwise, or if the leaf has no such columns, as documents. Call EndRows after
// the last call with a scratch.
func (s *Snapshot) VisitRowsAt(
	f *ProjectionFilter, key []byte, offsets []int, scratch *ColumnBlockScratch,
	visit func(picked bool, columns []storeio.ColumnBlock) error, row func(raw []byte) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if s.live != nil {
		return ErrLiveSnapshot
	}
	cursor := &scratch.cursor
	if scratch.rows == s {
		// Rows wanted in key order are often in neighboring leaves.
		if ok, err := cursor.StepTo(key, 2); !ok || err != nil {
			scratch.EndRows()
			if err != nil {
				return err
			}
		}
	}
	if scratch.rows != s {
		scratch.EndRows()
		leafBounds := s.leafBounds()
		if err := s.initPrimaryCursor(cursor, key, nil); err != nil {
			return err
		}
		cursor.AdoptSpliceScratch(scratch.fallback)
		if scratch.inline == nil {
			scratch.inline = scratch.readRow
		}
		scratch.rows, scratch.table, scratch.bounds = s, s.collection, leafBounds
		scratch.typed = s.collection.TypedTupleSchema()
	}
	scratch.row = row
	if f == nil {
		return cursor.VisitLeafRows(offsets, scratch.inline)
	}
	return cursor.VisitLeafColumns(f.inner, &scratch.storage, offsets, visit, scratch.inline)
}

// readRow passes on a row that has no columns as a JSON document, whether it
// is stored out of line or as a typed tuple.
func (s *ColumnBlockScratch) readRow(raw []byte, overflow storeio.PageRef) error {
	if overflow != (storeio.PageRef{}) {
		value, err := s.table.appendPrimaryOverflowValue(s.overflow[:0], overflow, s.bounds)
		if err != nil {
			return err
		}
		s.overflow, raw = value, value
	}
	if s.typed != nil && IsTypedTuple(raw) {
		document, err := AppendVRT1AsCanonicalJSON(s.document[:0], s.typed, raw)
		if err != nil {
			return err
		}
		s.document, raw = document, document
	}
	return s.row(raw)
}

// EndRows releases the leaf that VisitRowsAt keeps for the next call.
func (s *ColumnBlockScratch) EndRows() {
	if s.rows != nil {
		s.finish()
	}
}

func (s *ColumnBlockScratch) finish() {
	s.fallback = s.cursor.ReleaseSpliceScratch()
	s.cursor.Close()
	s.cursor = storeio.PrimaryGraphCursor{}
	s.table, s.typed, s.row, s.rows, s.Offset = nil, nil, nil, nil, 0
}

func (s *Snapshot) catalogBounds() storeio.GlobalTabletCatalogBounds {
	root := &s.state.root
	return storeio.GlobalTabletCatalogBounds{
		StoreID:                root.StoreID,
		SelectedRootGeneration: root.Generation,
		FileEnd:                s.state.fileEnd,
		NextLogicalID:          root.NextLogicalID,
	}
}

func (s *Snapshot) leafBounds() storeio.CommonPrimaryLeafBounds {
	root := &s.state.root
	return storeio.CommonPrimaryLeafBounds{
		FileEnd:           s.state.fileEnd,
		NextLogicalID:     root.NextLogicalID,
		AllocationQuantum: root.PageSize,
	}
}

func (s *Snapshot) initPrimaryCursor(cursor *storeio.PrimaryGraphCursor, lower, upper []byte) error {
	return storeio.InitPrimaryGraphCursor(
		cursor, s.collection.cache, s.state.root.PrimaryRoot,
		s.catalogBounds(), s.leafBounds(), lower, upper,
	)
}

type leafSkipper DataSkippingFilter

func (f *leafSkipper) SkipLeaf(leaf *storeio.CompactPrimaryStripeView, rows int) (bool, error) {
	keep, err := (*DataSkippingFilter)(f).mayContain(leaf)
	if keep || err != nil {
		return false, err
	}
	atomic.AddUint64(&f.skippedRows, uint64(rows))
	atomic.AddUint64(&f.skippedStripes, 1)
	return true, nil
}

// SpanCursor cuts a key range of a snapshot into spans of a few whole leaves,
// for scans that share the work. It reads one leaf, whatever the range.
type SpanCursor struct {
	cursor storeio.PrimaryGraphCursor
	upper  []byte
	last   []byte
	leaves int
}

// Spans starts cutting [lower, upper) into spans of about rows rows, and at
// most maxBytes bytes of leaves unless one leaf is larger. An empty bound is
// open. The bounds must stay unchanged until Close.
func (s *Snapshot) Spans(c *SpanCursor, lower, upper []byte, rows, maxBytes int) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if s.live != nil {
		return ErrLiveSnapshot
	}
	c.upper, c.last = upper, append(c.last[:0], lower...)
	if err := s.initPrimaryCursor(&c.cursor, lower, upper); err != nil {
		return err
	}
	c.leaves = 1
	if _, page, ok := c.cursor.CurrentUnifiedLeafPage(); ok {
		_, leaf, _ := c.cursor.CurrentUnifiedLeaf()
		c.leaves = max(1, min(rows/max(leaf.Len(), 1), maxBytes/max(len(page), 1)))
	}
	return nil
}

// Next returns, in dst's storage, the key that ends the next span and begins
// the one after it. It returns false for the last span, which ends where the
// range does.
func (c *SpanCursor) Next(dst []byte) ([]byte, bool, error) {
	dst, ok, err := c.cursor.SkipLeaves(c.leaves, dst)
	if !ok || err != nil || len(c.upper) != 0 && bytes.Compare(dst, c.upper) >= 0 {
		c.Close()
		return dst[:0], false, err
	}
	if bytes.Compare(dst, c.last) <= 0 {
		c.Close()
		return dst[:0], false, fmt.Errorf("%w: leaf fences out of order", storeio.ErrCommonPrimaryLeafCorrupt)
	}
	c.last = append(c.last[:0], dst...)
	return dst, true, nil
}

// Close releases the cursor's pages. It is idempotent.
func (c *SpanCursor) Close() {
	c.cursor.Close()
	c.cursor = storeio.PrimaryGraphCursor{}
}
