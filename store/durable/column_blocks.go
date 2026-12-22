package durable

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// ColumnBlockScratch is the reusable state of VisitColumnBlocks.
type ColumnBlockScratch struct {
	storage  storeio.ColumnBlockWorkspace
	lower    []byte
	fallback []byte
	overflow []byte
}

// SplitShapes makes VisitColumnBlocks deliver objects and arrays split by
// document shape; see [storeio.ColumnBlockShapes].
func (s *ColumnBlockScratch) SplitShapes(split bool) { s.storage.SplitShapes = split }

// Scrub clears every stored value the scratch still holds, keeping its buffers.
func (s *ColumnBlockScratch) Scrub() {
	clear(s.lower[:cap(s.lower)])
	clear(s.fallback[:cap(s.fallback)])
	clear(s.overflow[:cap(s.overflow)])
	s.storage.Scrub()
}

// Bytes reports the scratch's retained bytes.
func (s *ColumnBlockScratch) Bytes() int64 {
	return s.storage.Bytes() + int64(cap(s.lower)+cap(s.fallback)+cap(s.overflow))
}

// ColumnBlockResult counts the rows VisitColumnBlocks delivered; Native of
// them arrived in column blocks.
type ColumnBlockResult struct{ Rows, Native int }

// VisitColumnBlocks reads the primary range [lower, upper) of the snapshot in
// key order as typed columns, one call per stored leaf, with column i holding
// f's path i. An empty bound is open. At most limit rows are read when limit
// is not negative. Rows of a leaf the projection cannot answer as typed
// scalars go to row as whole documents, in their place in key order.
func (s *Snapshot) VisitColumnBlocks(
	f *ProjectionFilter,
	lower, upper []byte,
	lowerExclusive bool,
	limit int,
	scratch *ColumnBlockScratch,
	visit func(rows int, columns []storeio.ColumnBlock) error,
	row func(raw []byte) error,
) (ColumnBlockResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return ColumnBlockResult{}, ErrClosed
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
	var cursor storeio.PrimaryGraphCursor
	if err := storeio.InitPrimaryGraphCursor(
		&cursor, s.collection.cache, root.PrimaryRoot,
		storeio.GlobalTabletCatalogBounds{
			StoreID:                root.StoreID,
			SelectedRootGeneration: root.Generation,
			FileEnd:                s.state.fileEnd,
			NextLogicalID:          root.NextLogicalID,
		}, leafBounds, lower, upper,
	); err != nil {
		return ColumnBlockResult{}, err
	}
	cursor.AdoptSpliceScratch(scratch.fallback)
	defer func() {
		scratch.fallback = cursor.ReleaseSpliceScratch()
		cursor.Close()
	}()
	rows, native, err := cursor.VisitColumnBlocks(
		f.inner, &scratch.storage, limit, visit,
		func(raw []byte, overflow storeio.PageRef) error {
			if overflow != (storeio.PageRef{}) {
				value, err := s.collection.appendPrimaryOverflowValue(
					scratch.overflow[:0], overflow, leafBounds,
				)
				if err != nil {
					return err
				}
				scratch.overflow, raw = value, value
			}
			return row(raw)
		},
	)
	return ColumnBlockResult{Rows: rows, Native: native}, err
}
