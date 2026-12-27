package store

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/paxblock"
)

// Len returns the total row count in s.
func (s *PAXSnapshot) Len() int {
	if s == nil {
		return 0
	}
	return s.totalRows
}

// SealedBlockCount returns the number of sealed blocks in s.
func (s *PAXSnapshot) SealedBlockCount() int {
	if s == nil {
		return 0
	}
	return len(s.sealed)
}

// HotRowCount returns the number of hot tail rows in s.
func (s *PAXSnapshot) HotRowCount() int {
	if s == nil || s.hot == nil {
		return 0
	}
	return s.hot.RowCount()
}

// Stats returns the snapshot's footprint and compression stats.
func (s *PAXSnapshot) Stats() PAXTableStats {
	if s == nil {
		return PAXTableStats{}
	}
	return s.stats
}

// LookupPK finds pk across s's hot tail clone (first) and immutable sealed blocks.
func (s *PAXSnapshot) LookupPK(pk int64, q *paxblock.QueryScratch) (uint32, bool, error) {
	if s == nil || s.pkCol < 0 {
		return 0, false, nil
	}
	return lookupPKMulti(s.sealed, s.sealedOffs, s.hot, pk, q)
}

// ScanRange appends global rowIDs matching lo <= col <= hi into dst[:0],
// returning (rows, skippedBlocks, err).
func (s *PAXSnapshot) ScanRange(col int, lo, hi int64, dst []uint32, tmp []uint16, q *paxblock.QueryScratch) ([]uint32, []uint16, int, error) {
	if s == nil {
		return dst[:0], tmp, 0, nil
	}
	return scanRangeMulti(s.sealed, s.sealedOffs, s.hot, col, lo, hi, dst, tmp, q)
}

// SumColI64 computes exact non-null SUM and COUNT over int64 column col.
func (s *PAXSnapshot) SumColI64(col int, q *paxblock.QueryScratch) (int64, uint64, error) {
	if s == nil {
		return 0, 0, nil
	}
	return sumColI64Multi(s.sealed, s.hot, col, q)
}

// CountNonNull returns the number of non-NULL rows in col, skipping full
// null-free or all-NULL blocks via zone maps.
func (s *PAXSnapshot) CountNonNull(col int, q *paxblock.QueryScratch) (uint64, error) {
	if s == nil || col < 0 || col >= len(s.schema) {
		return 0, paxblock.ErrOutOfRange
	}
	return countNonNullMulti(s.sealed, s.hot, col, q)
}

// HotColView returns a zero-copy colview.TableView over s's immutable cloned hot
// tail block without copying typed int64/float64/bool/null slices.
func (s *PAXSnapshot) HotColView(dst []colview.ColView) colview.TableView {
	if s == nil {
		return colview.NewTableView(dst[:0], 0)
	}
	return buildHotColView(s.hot, s.schema, dst)
}

// ReadCellI64 reads (col, row) as int64 from s.
func (s *PAXSnapshot) ReadCellI64(col, row int, q *paxblock.QueryScratch) (int64, bool, error) {
	blk, local, ok := s.resolve(row)
	if !ok {
		return 0, false, paxblock.ErrOutOfRange
	}
	return blk.ReadCellI64(col, local, q)
}

// ReadCellF64 reads (col, row) as float64 from s.
func (s *PAXSnapshot) ReadCellF64(col, row int, q *paxblock.QueryScratch) (float64, bool, error) {
	blk, local, ok := s.resolve(row)
	if !ok {
		return 0, false, paxblock.ErrOutOfRange
	}
	return blk.ReadCellF64(col, local, q)
}

// ReadCellBool reads (col, row) as bool from s.
func (s *PAXSnapshot) ReadCellBool(col, row int, q *paxblock.QueryScratch) (bool, bool, error) {
	blk, local, ok := s.resolve(row)
	if !ok {
		return false, false, paxblock.ErrOutOfRange
	}
	return blk.ReadCellBool(col, local, q)
}

// ReadCellBytesInto appends (col, row)'s bytes into dst[:0] from s.
func (s *PAXSnapshot) ReadCellBytesInto(col, row int, dst []byte, q *paxblock.QueryScratch) ([]byte, bool, error) {
	blk, local, ok := s.resolve(row)
	if !ok {
		return dst[:0], false, paxblock.ErrOutOfRange
	}
	return blk.ReadCellBytesInto(col, local, dst, q)
}

func (s *PAXSnapshot) resolve(row int) (*paxblock.Block, int, bool) {
	if s == nil || uint(row) >= uint(s.totalRows) {
		return nil, 0, false
	}
	if row >= s.sealedRows {
		return s.hot, row - s.sealedRows, true
	}
	// The first block end greater than row identifies its sealed block.
	i, _ := slices.BinarySearch(s.sealedOffs[1:], row+1)
	return s.sealed[i], row - s.sealedOffs[i], true
}

func (s *PAXSnapshot) hasKind(col int, kind paxblock.ColKind) bool {
	return s != nil && uint(col) < uint(len(s.schema)) && s.schema[col].Kind == kind
}

func (s *PAXSnapshot) borrowScratch() *paxblock.QueryScratch {
	if v := s.scratchP.Get(); v != nil {
		return v.(*paxblock.QueryScratch)
	}
	return new(paxblock.QueryScratch)
}

func (s *PAXSnapshot) returnScratch(q *paxblock.QueryScratch) {
	s.scratchP.Put(q)
}

var _ colview.TableReader = (*PAXSnapshot)(nil)

// AsColView exposes s through the shared colview.TableReader contract.
func (s *PAXSnapshot) AsColView() colview.TableReader {
	if s == nil {
		return nil
	}
	return s
}

// NewCursor returns a non-thread-safe, caller-owned colview.TableReader bound
// to a reusable QueryScratch and byte buffer for zero-allocation warm iteration.
func (s *PAXSnapshot) NewCursor() *PAXSnapshotCursor {
	return &PAXSnapshotCursor{snap: s}
}

// NumCols returns the number of columns in s.
func (s *PAXSnapshot) NumCols() int {
	if s == nil {
		return 0
	}
	return len(s.schema)
}

// Kind returns the colview.ColKind for col, or colview.ColInvalid if out of bounds.
func (s *PAXSnapshot) Kind(col int) colview.ColKind {
	if s == nil || col < 0 || col >= len(s.schema) {
		return colview.ColInvalid
	}
	return paxKindToColView(s.schema[col].Kind)
}

// ColName returns the name of column col, or "" if out of bounds.
func (s *PAXSnapshot) ColName(col int) string {
	if s == nil || col < 0 || col >= len(s.schema) {
		return ""
	}
	return s.schema[col].Name
}

// IsNull reports whether (col, row) is NULL or out of bounds.
func (s *PAXSnapshot) IsNull(col, row int) bool {
	if s == nil || col < 0 || col >= len(s.schema) {
		return true
	}
	blk, local, ok := s.resolve(row)
	if !ok {
		return true
	}
	if !blk.IsSealed() {
		return paxHotNull(blk, col, local)
	}
	q := s.borrowScratch()
	defer s.returnScratch(q)
	switch s.schema[col].Kind {
	case paxblock.ColInt64:
		_, isNull, err := blk.ReadCellI64(col, local, q)
		return err != nil || isNull
	case paxblock.ColFloat64:
		_, isNull, err := blk.ReadCellF64(col, local, q)
		return err != nil || isNull
	case paxblock.ColBool:
		_, isNull, err := blk.ReadCellBool(col, local, q)
		return err != nil || isNull
	case paxblock.ColBytes:
		var buf [64]byte
		_, isNull, err := blk.ReadCellBytesInto(col, local, buf[:0], q)
		return err != nil || isNull
	default:
		return true
	}
}

// Int64 reads one non-NULL int64 cell from s.
func (s *PAXSnapshot) Int64(col, row int) (int64, bool) {
	if !s.hasKind(col, paxblock.ColInt64) {
		return 0, false
	}
	blk, local, ok := s.resolve(row)
	if !ok {
		return 0, false
	}
	q := s.borrowScratch()
	defer s.returnScratch(q)
	v, isNull, err := blk.ReadCellI64(col, local, q)
	if err != nil || isNull {
		return 0, false
	}
	return v, true
}

// Float64 reads one non-NULL float64 cell from s.
func (s *PAXSnapshot) Float64(col, row int) (float64, bool) {
	if !s.hasKind(col, paxblock.ColFloat64) {
		return 0, false
	}
	blk, local, ok := s.resolve(row)
	if !ok {
		return 0, false
	}
	q := s.borrowScratch()
	defer s.returnScratch(q)
	v, isNull, err := blk.ReadCellF64(col, local, q)
	if err != nil || isNull {
		return 0, false
	}
	return v, true
}

// Bool reads one non-NULL bool cell from s.
func (s *PAXSnapshot) Bool(col, row int) (bool, bool) {
	if !s.hasKind(col, paxblock.ColBool) {
		return false, false
	}
	blk, local, ok := s.resolve(row)
	if !ok {
		return false, false
	}
	q := s.borrowScratch()
	defer s.returnScratch(q)
	v, isNull, err := blk.ReadCellBool(col, local, q)
	if err != nil || isNull {
		return false, false
	}
	return v, true
}

// DictBytes reads one non-NULL byte/text cell from s. Returns a freshly copied
// slice safe for concurrent callers; use NewCursor for zero-alloc warm reads.
func (s *PAXSnapshot) DictBytes(col, row int) ([]byte, bool) {
	if !s.hasKind(col, paxblock.ColBytes) {
		return nil, false
	}
	blk, local, ok := s.resolve(row)
	if !ok {
		return nil, false
	}
	q := s.borrowScratch()
	defer s.returnScratch(q)
	v, isNull, err := blk.ReadCellBytesInto(col, local, nil, q)
	if err != nil || isNull {
		return nil, false
	}
	return v, true
}

// PAXSnapshotCursor is a single-goroutine colview.TableReader holding reusable
// QueryScratch and byte-slice buffers for zero-allocation warm scans over a
// PAXSnapshot. Slices returned by DictBytes remain valid until the next call
// to DictBytes or IsNull on the same cursor.
type PAXSnapshotCursor struct {
	snap    *PAXSnapshot
	qs      paxblock.QueryScratch
	byteBuf []byte
}

var _ colview.TableReader = (*PAXSnapshotCursor)(nil)

func (c *PAXSnapshotCursor) Len() int                     { return c.snap.Len() }
func (c *PAXSnapshotCursor) NumCols() int                 { return c.snap.NumCols() }
func (c *PAXSnapshotCursor) Kind(col int) colview.ColKind { return c.snap.Kind(col) }
func (c *PAXSnapshotCursor) ColName(col int) string       { return c.snap.ColName(col) }

// IsNull reports whether (col, row) is NULL or out of bounds.
func (c *PAXSnapshotCursor) IsNull(col, row int) bool {
	s := c.snap
	if s == nil || col < 0 || col >= len(s.schema) {
		return true
	}
	blk, local, ok := s.resolve(row)
	if !ok {
		return true
	}
	if !blk.IsSealed() {
		return paxHotNull(blk, col, local)
	}
	switch s.schema[col].Kind {
	case paxblock.ColInt64:
		_, isNull, err := blk.ReadCellI64(col, local, &c.qs)
		return err != nil || isNull
	case paxblock.ColFloat64:
		_, isNull, err := blk.ReadCellF64(col, local, &c.qs)
		return err != nil || isNull
	case paxblock.ColBool:
		_, isNull, err := blk.ReadCellBool(col, local, &c.qs)
		return err != nil || isNull
	case paxblock.ColBytes:
		var isNull bool
		var err error
		c.byteBuf, isNull, err = blk.ReadCellBytesInto(col, local, c.byteBuf[:0], &c.qs)
		return err != nil || isNull
	default:
		return true
	}
}

// Int64 reads one non-NULL int64 cell without allocating.
func (c *PAXSnapshotCursor) Int64(col, row int) (int64, bool) {
	s := c.snap
	if !s.hasKind(col, paxblock.ColInt64) {
		return 0, false
	}
	blk, local, ok := s.resolve(row)
	if !ok {
		return 0, false
	}
	v, isNull, err := blk.ReadCellI64(col, local, &c.qs)
	if err != nil || isNull {
		return 0, false
	}
	return v, true
}

// Float64 reads one non-NULL float64 cell without allocating.
func (c *PAXSnapshotCursor) Float64(col, row int) (float64, bool) {
	s := c.snap
	if !s.hasKind(col, paxblock.ColFloat64) {
		return 0, false
	}
	blk, local, ok := s.resolve(row)
	if !ok {
		return 0, false
	}
	v, isNull, err := blk.ReadCellF64(col, local, &c.qs)
	if err != nil || isNull {
		return 0, false
	}
	return v, true
}

// Bool reads one non-NULL bool cell without allocating.
func (c *PAXSnapshotCursor) Bool(col, row int) (bool, bool) {
	s := c.snap
	if !s.hasKind(col, paxblock.ColBool) {
		return false, false
	}
	blk, local, ok := s.resolve(row)
	if !ok {
		return false, false
	}
	v, isNull, err := blk.ReadCellBool(col, local, &c.qs)
	if err != nil || isNull {
		return false, false
	}
	return v, true
}

// DictBytes reads one non-NULL byte/text cell into c's reusable buffer with
// zero heap allocations once warmed.
func (c *PAXSnapshotCursor) DictBytes(col, row int) ([]byte, bool) {
	s := c.snap
	if !s.hasKind(col, paxblock.ColBytes) {
		return nil, false
	}
	blk, local, ok := s.resolve(row)
	if !ok {
		return nil, false
	}
	var isNull bool
	var err error
	c.byteBuf, isNull, err = blk.ReadCellBytesInto(col, local, c.byteBuf[:0], &c.qs)
	if err != nil || isNull {
		return nil, false
	}
	return c.byteBuf, true
}
