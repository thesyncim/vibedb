package durable

import (
	"bytes"
	"fmt"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// ColumnBlockScratch is the reusable state of VisitColumnBlocks.
type ColumnBlockScratch struct {
	storage  storeio.ColumnBlockWorkspace
	lower    []byte
	fallback []byte
	overflow []byte
	document []byte // a typed row as JSON

	// The scan in progress.
	cursor storeio.PrimaryGraphCursor
	table  *Table
	typed  *TypedTupleSchema // of the table's typed rows, or nil
	bounds storeio.CommonPrimaryLeafBounds
	row    func(raw []byte) error
	inline func(raw []byte, overflow storeio.PageRef) error // readRow
}

// SplitShapes makes VisitColumnBlocks deliver objects and arrays split by
// document shape; see [storeio.ColumnBlockShape].
func (s *ColumnBlockScratch) SplitShapes(split bool) { s.storage.SplitShapes = split }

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

// VisitColumnBlocks reads the primary range [lower, upper) of the snapshot in
// key order as typed columns, with column i holding f's path i. A call gets
// rows of one stored leaf, at most chunk of them when chunk is positive. An
// empty bound is open. At most limit rows are read when limit is not negative. Rows of a leaf the projection cannot answer as typed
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
	root := &s.state.root
	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           s.state.fileEnd,
		NextLogicalID:     root.NextLogicalID,
		AllocationQuantum: root.PageSize,
	}
	cursor := &scratch.cursor
	if err := storeio.InitPrimaryGraphCursor(
		cursor, s.collection.cache, root.PrimaryRoot, s.catalogBounds(), leafBounds, lower, upper,
	); err != nil {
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
		f.inner, &scratch.storage, limit, chunk, skipper, visit, scratch.inline,
	)
	return ColumnBlockResult{Rows: rows, Native: native}, err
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

func (s *ColumnBlockScratch) finish() {
	s.fallback = s.cursor.ReleaseSpliceScratch()
	s.cursor.Close()
	s.cursor = storeio.PrimaryGraphCursor{}
	s.table, s.typed, s.row = nil, nil, nil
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

// VRT1PlaneStreamScratch holds reusable cursor and byte-plane buffers for
// zero-allocation streaming of fixed int64 columns from StructuralVRT1 leaves.
type VRT1PlaneStreamScratch struct {
	cursor storeio.PrimaryGraphCursor
	planes storeio.VRT1PlaneStreamScratch
	specs  []storeio.VRT1FixedInt64PlaneSpec
}

// VisitVRT1FixedInt64Columns streams requested fixed 8-byte int64/timestamp
// columns directly from compressed StructuralVRT1 leaves via byte-plane
// decoding with zero row reconstruction, zero FSST text decompression, and
// zero warm allocations. Returns handled=false if any leaf is not a pure
// StructuralVRT1 leaf so callers fall back cleanly.
func (s *Snapshot) VisitVRT1FixedInt64Columns(
	schema *TypedTupleSchema,
	colIdxs []int,
	scratch *VRT1PlaneStreamScratch,
	visit func(rows int, cols [][]int64, nulls [][]bool) error,
) (rows int, handled bool, err error) {
	if s == nil || s.collection == nil || s.state == nil || schema == nil || scratch == nil || len(colIdxs) == 0 {
		return 0, false, nil
	}
	if s.live != nil {
		return 0, false, nil
	}
	if s.collection.isColumnar() {
		return 0, false, nil
	}
	if cap(scratch.specs) < len(colIdxs) {
		scratch.specs = make([]storeio.VRT1FixedInt64PlaneSpec, len(colIdxs))
	}
	specs := scratch.specs[:len(colIdxs)]
	for i, ci := range colIdxs {
		sp, ok := schema.FixedInt64PlaneSpec(ci)
		if !ok {
			return 0, false, nil
		}
		specs[i] = sp
	}
	root := &s.state.root
	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           s.state.fileEnd,
		NextLogicalID:     root.NextLogicalID,
		AllocationQuantum: root.PageSize,
	}
	cursor := &scratch.cursor
	if err := storeio.InitPrimaryGraphCursor(
		cursor, s.collection.cache, root.PrimaryRoot, s.catalogBounds(), leafBounds, nil, nil,
	); err != nil {
		return 0, false, err
	}
	defer func() {
		cursor.Close()
		*cursor = storeio.PrimaryGraphCursor{}
	}()
	return cursor.VisitVRT1FixedInt64Planes(specs, &scratch.planes, visit)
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
	root := &s.state.root
	c.upper, c.last = upper, append(c.last[:0], lower...)
	if err := storeio.InitPrimaryGraphCursor(
		&c.cursor, s.collection.cache, root.PrimaryRoot, s.catalogBounds(),
		storeio.CommonPrimaryLeafBounds{
			FileEnd: s.state.fileEnd, NextLogicalID: root.NextLogicalID, AllocationQuantum: root.PageSize,
		}, lower, upper,
	); err != nil {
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
