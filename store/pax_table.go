package store

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/paxblock"
)

var (
	// ErrPAXSchemaMismatch reports an insert or read whose column count or
	// type does not match the PAXTable schema.
	ErrPAXSchemaMismatch = errors.New("store: PAX table schema mismatch")
	// ErrPAXNullNotAllowed reports a NULL value inserted into a non-nullable column.
	ErrPAXNullNotAllowed = errors.New("store: NULL value not allowed in non-nullable PAX column")
)

// PAXColSpec describes one column of a PAXTable.
type PAXColSpec struct {
	Name     string
	Kind     paxblock.ColKind
	Nullable bool
}

// PAXTableSchema defines the columns, optional int64 primary key column, and
// hot micro-block row capacity for a PAXTable.
type PAXTableSchema struct {
	Cols      []PAXColSpec
	PKCol     int // -1 if no int64 primary key index
	BlockRows int // <= 0 uses paxblock.DefaultMaxRows
}

// PAXCell is a zero-allocation, non-boxing typed cell value used by InsertRow.
type PAXCell struct {
	Kind  paxblock.ColKind
	Null  bool
	I64   int64
	F64   float64
	Bool  bool
	Bytes []byte
}

// PAXInt64 returns a non-NULL int64 cell.
func PAXInt64(v int64) PAXCell { return PAXCell{Kind: paxblock.ColInt64, I64: v} }

// PAXFloat64 returns a non-NULL float64 cell.
func PAXFloat64(v float64) PAXCell { return PAXCell{Kind: paxblock.ColFloat64, F64: v} }

// PAXBool returns a non-NULL bool cell.
func PAXBool(v bool) PAXCell { return PAXCell{Kind: paxblock.ColBool, Bool: v} }

// PAXBytes returns a non-NULL byte/string cell.
func PAXBytes(v []byte) PAXCell { return PAXCell{Kind: paxblock.ColBytes, Bytes: v} }

// PAXNull returns a SQL NULL cell for column kind k.
func PAXNull(k paxblock.ColKind) PAXCell { return PAXCell{Kind: k, Null: true} }

// PAXTableStats reports live footprint and compression statistics across sealed
// compressed PAX1 blocks and the mutable hot tail block.
type PAXTableStats struct {
	Rows             int
	SealedBlocks     int
	SealedRows       int
	HotRows          int
	SealedRawBytes   int64
	SealedBytes      int64
	HotRawBytes      int64
	UCTBytes         int64
	PKFilterBytes    int64
	PostingsBytes    int64
	SealedRatio      float64
	CompressionRatio float64
}

// PAXSnapshot is an immutable point-in-time view over a PAXTable's sealed
// compressed blocks and an optional cloned hot tail block.
//
// Sealed blocks are shared zero-copy across snapshots and safe for concurrent
// read-only access when callers supply independent QueryScratch instances.
type PAXSnapshot struct {
	schema     []PAXColSpec
	pkCol      int
	sealed     []*paxblock.Block // immutable compressed PAX1 blocks
	sealedOffs []int             // prefix sums: len == len(sealed)+1
	hot        *paxblock.Block   // cloned hot tail snapshot, or nil
	sealedRows int
	totalRows  int
	stats      PAXTableStats
	scratchP   sync.Pool // *paxblock.QueryScratch for Thread-safe TableReader calls
}

// PAXTable is a self-morphing multi-block HTAP table backed by internal/paxblock.
//
// Writes append to the L1-resident hot tail micro-block (~15 ns PK lookups).
// When the hot tail fills to BlockRows (or Flush is called), it is
// synchronously sealed inline (zero background goroutines) into an immutable
// UCT1/CTR1 + BinaryFuse8 + zone-map PAX1 frame via LoadRawSealedBlock, and the
// hot tail is Reset in place to retain capacity and release uncompressed sealed
// arrays immediately.
type PAXTable struct {
	schema    []PAXColSpec
	paxSchema []paxblock.ColSchema
	pkCol     int
	blockRows int

	mu             sync.RWMutex
	sealed         []*paxblock.Block
	sealedOffs     []int
	hot            *paxblock.Block
	sealScratch    paxblock.SealScratch
	dupScratch     paxblock.QueryScratch
	cloneScratch   paxblock.QueryScratch
	cloneByteBuf   []byte
	sealedRows     int
	sealedRawBytes int64
	sealedBytes    int64
	uctBytes       int64
	pkFilterBytes  int64
	postingsBytes  int64

	snapCache atomic.Pointer[PAXSnapshot]
}

func inMemKindToPAX(k InMemColKind) (paxblock.ColKind, bool) {
	switch k {
	case InMemColInt64:
		return paxblock.ColInt64, true
	case InMemColFloat64:
		return paxblock.ColFloat64, true
	case InMemColBool:
		return paxblock.ColBool, true
	case InMemColDictString:
		return paxblock.ColBytes, true
	default:
		return 0, false
	}
}

func paxKindToInMem(k paxblock.ColKind) InMemColKind {
	switch k {
	case paxblock.ColInt64:
		return InMemColInt64
	case paxblock.ColFloat64:
		return InMemColFloat64
	case paxblock.ColBool:
		return InMemColBool
	case paxblock.ColBytes:
		return InMemColDictString
	default:
		return 0
	}
}

func paxKindToColView(k paxblock.ColKind) colview.ColKind {
	switch k {
	case paxblock.ColInt64:
		return colview.ColInt64
	case paxblock.ColFloat64:
		return colview.ColFloat64
	case paxblock.ColBool:
		return colview.ColBool
	case paxblock.ColBytes:
		return colview.ColDictText
	default:
		return colview.ColInvalid
	}
}

// NewPAXTable validates schema and allocates a live PAXTable with an empty hot
// tail block.
func NewPAXTable(schema PAXTableSchema) (*PAXTable, error) {
	if len(schema.Cols) == 0 || len(schema.Cols) > paxblock.MaxCols {
		return nil, paxblock.ErrInvalidSchema
	}
	blockRows := schema.BlockRows
	if blockRows <= 0 {
		blockRows = paxblock.DefaultMaxRows
	}
	if blockRows > paxblock.MaxRows {
		return nil, paxblock.ErrInvalidSchema
	}
	if schema.PKCol < -1 || schema.PKCol >= len(schema.Cols) {
		return nil, paxblock.ErrInvalidSchema
	}
	if schema.PKCol >= 0 && schema.Cols[schema.PKCol].Kind != paxblock.ColInt64 {
		return nil, paxblock.ErrInvalidSchema
	}
	if schema.PKCol >= 0 && schema.Cols[schema.PKCol].Nullable {
		return nil, paxblock.ErrInvalidSchema
	}

	cols := make([]PAXColSpec, len(schema.Cols))
	paxCols := make([]paxblock.ColSchema, len(schema.Cols))
	for i, c := range schema.Cols {
		cols[i] = c
		paxCols[i] = paxblock.ColSchema{Kind: c.Kind, Nullable: c.Nullable}
	}
	hot, err := paxblock.NewBlock(paxCols, schema.PKCol, blockRows)
	if err != nil {
		return nil, err
	}
	return &PAXTable{
		schema:     cols,
		paxSchema:  paxCols,
		pkCol:      schema.PKCol,
		blockRows:  blockRows,
		sealedOffs: []int{0},
		hot:        hot,
	}, nil
}

// NewPAXTableFromInMem creates a PAXTable matching an InMemSchema (marking
// non-PK columns nullable to match InMemColumnarTable semantics).
func NewPAXTableFromInMem(schema InMemSchema, blockRows int) (*PAXTable, error) {
	if len(schema.Cols) == 0 || len(schema.Cols) > paxblock.MaxCols {
		return nil, paxblock.ErrInvalidSchema
	}
	cols := make([]PAXColSpec, len(schema.Cols))
	for i, c := range schema.Cols {
		pk, ok := inMemKindToPAX(c.Kind)
		if !ok {
			return nil, paxblock.ErrInvalidSchema
		}
		cols[i] = PAXColSpec{
			Name:     c.Name,
			Kind:     pk,
			Nullable: i != schema.PKCol,
		}
	}
	return NewPAXTable(PAXTableSchema{
		Cols:      cols,
		PKCol:     schema.PKCol,
		BlockRows: blockRows,
	})
}

// ToInMemSchema returns the equivalent InMemSchema descriptor for t.
func (t *PAXTable) ToInMemSchema() InMemSchema {
	cols := make([]InMemColSpec, len(t.schema))
	for i, c := range t.schema {
		cols[i] = InMemColSpec{
			Name: c.Name,
			Kind: paxKindToInMem(c.Kind),
		}
	}
	return InMemSchema{Cols: cols, PKCol: t.pkCol}
}

// Schema returns a copy of t's schema configuration.
func (t *PAXTable) Schema() PAXTableSchema {
	cols := make([]PAXColSpec, len(t.schema))
	copy(cols, t.schema)
	return PAXTableSchema{
		Cols:      cols,
		PKCol:     t.pkCol,
		BlockRows: t.blockRows,
	}
}

// RowCount returns the total number of rows across sealed and hot blocks.
func (t *PAXTable) RowCount() int {
	t.mu.RLock()
	n := t.sealedRows + t.hot.RowCount()
	t.mu.RUnlock()
	return n
}

// SealedBlockCount returns the number of sealed immutable PAX1 blocks.
func (t *PAXTable) SealedBlockCount() int {
	t.mu.RLock()
	n := len(t.sealed)
	t.mu.RUnlock()
	return n
}

// HotRowCount returns the number of rows currently buffered in the hot tail.
func (t *PAXTable) HotRowCount() int {
	t.mu.RLock()
	n := t.hot.RowCount()
	t.mu.RUnlock()
	return n
}

// Stats returns exact footprint and compression stats for t.
func (t *PAXTable) Stats() PAXTableStats {
	t.mu.RLock()
	st := t.statsLocked()
	t.mu.RUnlock()
	return st
}

func (t *PAXTable) statsLocked() PAXTableStats {
	hotRows := t.hot.RowCount()
	hotRaw := int64(t.hot.HotRawBytes())
	sealedRatio := 0.0
	if t.sealedBytes > 0 {
		sealedRatio = float64(t.sealedRawBytes) / float64(t.sealedBytes)
	}
	totalRaw := t.sealedRawBytes + hotRaw
	totalMem := t.sealedBytes + hotRaw
	compRatio := 0.0
	if totalMem > 0 {
		compRatio = float64(totalRaw) / float64(totalMem)
	}
	return PAXTableStats{
		Rows:             t.sealedRows + hotRows,
		SealedBlocks:     len(t.sealed),
		SealedRows:       t.sealedRows,
		HotRows:          hotRows,
		SealedRawBytes:   t.sealedRawBytes,
		SealedBytes:      t.sealedBytes,
		HotRawBytes:      hotRaw,
		UCTBytes:         t.uctBytes,
		PKFilterBytes:    t.pkFilterBytes,
		PostingsBytes:    t.postingsBytes,
		SealedRatio:      sealedRatio,
		CompressionRatio: compRatio,
	}
}

// InsertRow validates cells, rejects duplicate primary keys across both hot and
// sealed blocks without mutating table state, appends the row to the hot tail,
// and synchronously seals the tail inline when it reaches BlockRows.
func (t *PAXTable) InsertRow(cells []PAXCell) error {
	if len(cells) != len(t.schema) {
		return ErrPAXSchemaMismatch
	}
	for c, cs := range t.schema {
		cell := cells[c]
		if cell.Kind != cs.Kind {
			return ErrPAXSchemaMismatch
		}
		if cell.Null && !cs.Nullable {
			return ErrPAXNullNotAllowed
		}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.pkCol >= 0 {
		pk := cells[t.pkCol].I64
		if _, found, err := t.lookupPKLocked(pk, &t.dupScratch); err != nil {
			return err
		} else if found {
			return paxblock.ErrDuplicatePK
		}
	}

	row, err := t.hot.ReserveRow()
	if err != nil {
		return err
	}
	for c, cs := range t.schema {
		cell := cells[c]
		if cell.Null {
			if err := t.hot.SetNull(c, row); err != nil {
				return err
			}
			continue
		}
		switch cs.Kind {
		case paxblock.ColInt64:
			if err := t.hot.SetInt64(c, row, cell.I64); err != nil {
				return err
			}
		case paxblock.ColFloat64:
			if err := t.hot.SetFloat64(c, row, cell.F64); err != nil {
				return err
			}
		case paxblock.ColBool:
			if err := t.hot.SetBool(c, row, cell.Bool); err != nil {
				return err
			}
		case paxblock.ColBytes:
			if err := t.hot.SetBytes(c, row, cell.Bytes); err != nil {
				return err
			}
		}
	}

	t.snapCache.Store(nil)
	if t.hot.RowCount() >= t.blockRows {
		return t.sealHotLocked()
	}
	return nil
}

// Flush synchronously seals any non-empty hot tail block inline (zero
// background goroutines). Calling Flush on an empty hot tail is a no-op.
func (t *PAXTable) Flush() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.hot.RowCount() == 0 {
		return nil
	}
	t.snapCache.Store(nil)
	return t.sealHotLocked()
}

func (t *PAXTable) sealHotLocked() error {
	rows := t.hot.RowCount()
	if rows == 0 {
		return nil
	}
	raw, st, err := t.hot.Seal(&t.sealScratch)
	if err != nil {
		return err
	}
	// Load ONLY the compressed PAX1 frame into the immutable sealed block so
	// uncompressed hot arrays are reclaimed immediately when t.hot.Reset runs.
	sealedBlk := new(paxblock.Block)
	if err := paxblock.LoadRawSealedBlock(raw, sealedBlk); err != nil {
		return err
	}

	nextSealed := make([]*paxblock.Block, len(t.sealed)+1)
	copy(nextSealed, t.sealed)
	nextSealed[len(t.sealed)] = sealedBlk

	nextOffs := make([]int, len(t.sealedOffs)+1)
	copy(nextOffs, t.sealedOffs)
	nextOffs[len(t.sealedOffs)] = t.sealedRows + rows

	t.sealed = nextSealed
	t.sealedOffs = nextOffs
	t.sealedRows += rows
	t.sealedRawBytes += int64(st.RawBytes)
	t.sealedBytes += int64(st.SealedBytes)
	t.uctBytes += int64(st.UCTBytes)
	t.pkFilterBytes += int64(st.PKFilterBytes)
	t.postingsBytes += int64(st.PostingsBytes)

	t.hot.Reset()
	t.snapCache.Store(nil)
	return nil
}

// Snapshot returns an immutable point-in-time snapshot of t. Repeated calls
// with no intervening writes return the cached snapshot via a single atomic
// load (0 B/op, 0 allocs/op, wait-free).
func (t *PAXTable) Snapshot() *PAXSnapshot {
	if snap := t.snapCache.Load(); snap != nil {
		return snap
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if snap := t.snapCache.Load(); snap != nil {
		return snap
	}
	var hotClone *paxblock.Block
	hotRows := t.hot.RowCount()
	if hotRows > 0 {
		var err error
		hotClone, err = t.cloneHotLocked()
		if err != nil {
			panic("store: PAXTable.Snapshot failed to clone live hot block: " + err.Error())
		}
	}
	snap := &PAXSnapshot{
		schema:     t.schema,
		pkCol:      t.pkCol,
		sealed:     t.sealed,
		sealedOffs: t.sealedOffs,
		hot:        hotClone,
		sealedRows: t.sealedRows,
		totalRows:  t.sealedRows + hotRows,
		stats:      t.statsLocked(),
	}
	t.snapCache.Store(snap)
	return snap
}

func (t *PAXTable) cloneHotLocked() (*paxblock.Block, error) {
	rows := t.hot.RowCount()
	dst, err := paxblock.NewBlock(t.paxSchema, t.pkCol, t.blockRows)
	if err != nil {
		return nil, err
	}
	for r := range rows {
		if _, err := dst.ReserveRow(); err != nil {
			return nil, err
		}
		for c, cs := range t.schema {
			switch cs.Kind {
			case paxblock.ColInt64:
				v, isNull, err := t.hot.ReadCellI64(c, r, &t.cloneScratch)
				if err != nil {
					return nil, err
				}
				if isNull {
					err = dst.SetNull(c, r)
				} else {
					err = dst.SetInt64(c, r, v)
				}
				if err != nil {
					return nil, err
				}
			case paxblock.ColFloat64:
				v, isNull, err := t.hot.ReadCellF64(c, r, &t.cloneScratch)
				if err != nil {
					return nil, err
				}
				if isNull {
					err = dst.SetNull(c, r)
				} else {
					err = dst.SetFloat64(c, r, v)
				}
				if err != nil {
					return nil, err
				}
			case paxblock.ColBool:
				v, isNull, err := t.hot.ReadCellBool(c, r, &t.cloneScratch)
				if err != nil {
					return nil, err
				}
				if isNull {
					err = dst.SetNull(c, r)
				} else {
					err = dst.SetBool(c, r, v)
				}
				if err != nil {
					return nil, err
				}
			case paxblock.ColBytes:
				v, isNull, err := t.hot.ReadCellBytesInto(c, r, t.cloneByteBuf[:0], &t.cloneScratch)
				if err != nil {
					return nil, err
				}
				t.cloneByteBuf = v
				if isNull {
					err = dst.SetNull(c, r)
				} else {
					err = dst.SetBytes(c, r, v)
				}
				if err != nil {
					return nil, err
				}
			}
		}
	}
	return dst, nil
}

func (t *PAXTable) lookupPKLocked(pk int64, q *paxblock.QueryScratch) (uint32, bool, error) {
	return lookupPKMulti(t.sealed, t.sealedOffs, t.sealedRows, t.hot, pk, q)
}

func lookupPKMulti(sealed []*paxblock.Block, offs []int, sealedRows int, hot *paxblock.Block, pk int64, q *paxblock.QueryScratch) (uint32, bool, error) {
	if hot != nil && hot.RowCount() > 0 {
		if r, found, err := hot.LookupPK(pk, q); err != nil || found {
			if err != nil {
				return 0, false, err
			}
			return uint32(sealedRows + r), true, nil
		}
	}
	for i := len(sealed) - 1; i >= 0; i-- {
		if r, found, err := sealed[i].LookupPK(pk, q); err != nil || found {
			if err != nil {
				return 0, false, err
			}
			return uint32(offs[i] + r), true, nil
		}
	}
	return 0, false, nil
}

func scanRangeMulti(sealed []*paxblock.Block, offs []int, sealedRows int, hot *paxblock.Block, col int, lo, hi int64, dst []uint32, tmp []uint16, q *paxblock.QueryScratch) ([]uint32, []uint16, int, error) {
	dst = dst[:0]
	if lo > hi {
		skipped := len(sealed)
		if hot != nil && hot.RowCount() > 0 {
			skipped++
		}
		return dst, tmp, skipped, nil
	}
	skipped := 0
	for i, blk := range sealed {
		var wasSkipped bool
		var err error
		tmp, wasSkipped, err = blk.ScanRange(col, lo, hi, tmp[:0], q)
		if err != nil {
			return dst, tmp, skipped, err
		}
		if wasSkipped {
			skipped++
			continue
		}
		base := uint32(offs[i])
		for _, r := range tmp {
			dst = append(dst, base+uint32(r))
		}
	}
	if hot != nil && hot.RowCount() > 0 {
		var wasSkipped bool
		var err error
		tmp, wasSkipped, err = hot.ScanRange(col, lo, hi, tmp[:0], q)
		if err != nil {
			return dst, tmp, skipped, err
		}
		if wasSkipped {
			skipped++
		} else {
			base := uint32(sealedRows)
			for _, r := range tmp {
				dst = append(dst, base+uint32(r))
			}
		}
	}
	return dst, tmp, skipped, nil
}

func sumColI64Multi(sealed []*paxblock.Block, hot *paxblock.Block, col int, q *paxblock.QueryScratch) (int64, uint64, error) {
	var totalSum int64
	var totalCnt uint64
	for _, blk := range sealed {
		s, c, err := blk.SumColI64(col, q)
		if err != nil {
			return 0, 0, err
		}
		totalSum += s
		totalCnt += c
	}
	if hot != nil && hot.RowCount() > 0 {
		s, c, err := hot.SumColI64(col, q)
		if err != nil {
			return 0, 0, err
		}
		totalSum += s
		totalCnt += c
	}
	return totalSum, totalCnt, nil
}

func countNonNullMulti(sealed []*paxblock.Block, hot *paxblock.Block, col int, q *paxblock.QueryScratch) (uint64, error) {
	var total uint64
	for _, blk := range sealed {
		zm := blk.ZoneMap(col)
		if zm.AllNull {
			continue
		}
		if !zm.HasNull {
			total += uint64(blk.RowCount())
			continue
		}
		c, err := countNonNullBlock(blk, col, q)
		if err != nil {
			return 0, err
		}
		total += c
	}
	if hot != nil && hot.RowCount() > 0 {
		zm := hot.ZoneMap(col)
		if !zm.AllNull {
			if !zm.HasNull {
				total += uint64(hot.RowCount())
			} else {
				c, err := countNonNullBlock(hot, col, q)
				if err != nil {
					return 0, err
				}
				total += c
			}
		}
	}
	return total, nil
}

func countNonNullBlock(blk *paxblock.Block, col int, q *paxblock.QueryScratch) (uint64, error) {
	kind := blk.Schema()[col].Kind
	rows := blk.RowCount()
	var cnt uint64
	switch kind {
	case paxblock.ColInt64:
		for r := range rows {
			_, isNull, err := blk.ReadCellI64(col, r, q)
			if err != nil {
				return 0, err
			}
			if !isNull {
				cnt++
			}
		}
	case paxblock.ColFloat64:
		for r := range rows {
			_, isNull, err := blk.ReadCellF64(col, r, q)
			if err != nil {
				return 0, err
			}
			if !isNull {
				cnt++
			}
		}
	case paxblock.ColBool:
		for r := range rows {
			_, isNull, err := blk.ReadCellBool(col, r, q)
			if err != nil {
				return 0, err
			}
			if !isNull {
				cnt++
			}
		}
	case paxblock.ColBytes:
		var buf []byte
		for r := range rows {
			var isNull bool
			var err error
			buf, isNull, err = blk.ReadCellBytesInto(col, r, buf[:0], q)
			if err != nil {
				return 0, err
			}
			if !isNull {
				cnt++
			}
		}
	}
	return cnt, nil
}

func locateRow(offs []int, sealedRows int, hot *paxblock.Block, row int) (*paxblock.Block, int, bool) {
	if row < 0 {
		return nil, 0, false
	}
	if row < sealedRows {
		// Find largest i with offs[i] <= row.
		i := sort.Search(len(offs)-1, func(i int) bool { return offs[i+1] > row })
		if i < len(offs)-1 {
			return nil, i, true
		}
		return nil, 0, false
	}
	local := row - sealedRows
	if hot != nil && local < hot.RowCount() {
		return hot, local, true
	}
	return nil, 0, false
}

// LookupPK finds the global rowID for pk across the hot tail (first) and sealed
// blocks (zone-map + BinaryFuse8 short-circuit). Zero allocations warm.
func (t *PAXTable) LookupPK(pk int64, q *paxblock.QueryScratch) (uint32, bool, error) {
	t.mu.RLock()
	rowID, found, err := t.lookupPKLocked(pk, q)
	t.mu.RUnlock()
	return rowID, found, err
}

// ScanRange appends global rowIDs matching lo <= col <= hi into dst[:0],
// returning (rows, skippedBlocks, err). tmp is an optional caller-owned
// block-local scratch buffer for zero-alloc warm scans.
func (t *PAXTable) ScanRange(col int, lo, hi int64, dst []uint32, tmp []uint16, q *paxblock.QueryScratch) ([]uint32, []uint16, int, error) {
	t.mu.RLock()
	dst, tmp, skipped, err := scanRangeMulti(t.sealed, t.sealedOffs, t.sealedRows, t.hot, col, lo, hi, dst, tmp, q)
	t.mu.RUnlock()
	return dst, tmp, skipped, err
}

// SumColI64 computes non-null SUM and COUNT over int64 column col across all
// sealed and hot blocks.
func (t *PAXTable) SumColI64(col int, q *paxblock.QueryScratch) (int64, uint64, error) {
	t.mu.RLock()
	s, c, err := sumColI64Multi(t.sealed, t.hot, col, q)
	t.mu.RUnlock()
	return s, c, err
}

// CountNonNull returns the number of non-NULL rows in col, using zone maps to
// skip decoding null-free or all-NULL blocks.
func (t *PAXTable) CountNonNull(col int, q *paxblock.QueryScratch) (uint64, error) {
	if col < 0 || col >= len(t.schema) {
		return 0, paxblock.ErrOutOfRange
	}
	t.mu.RLock()
	c, err := countNonNullMulti(t.sealed, t.hot, col, q)
	t.mu.RUnlock()
	return c, err
}

// HotColView exposes zero-copy colview.TableView slices over the hot tail's
// typed int64/float64/bool/null stripes without copying data. Callers must hold
// no concurrent writes to t while reading the returned view.
//
// Dictionary bytes in hot mode are unexported by paxblock.Block and therefore
// omitted from the direct slice view; read them via ReadCellBytesInto or
// PAXSnapshot.
func (t *PAXTable) HotColView(dst []colview.ColView) colview.TableView {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return buildHotColView(t.hot, t.schema, dst)
}

func buildHotColView(hot *paxblock.Block, schema []PAXColSpec, dst []colview.ColView) colview.TableView {
	if hot == nil {
		return colview.NewTableView(dst[:0], 0)
	}
	rows := hot.RowCount()
	if cap(dst) < len(schema) {
		dst = make([]colview.ColView, len(schema))
	} else {
		dst = dst[:len(schema)]
	}
	for c, cs := range schema {
		cv := colview.ColView{
			Name:     cs.Name,
			Kind:     paxKindToColView(cs.Kind),
			RowCount: rows,
			Nulls:    hot.NullsCol(c),
		}
		switch cs.Kind {
		case paxblock.ColInt64:
			cv.Ints = hot.Int64Col(c)
		case paxblock.ColFloat64:
			cv.Floats = hot.Float64Col(c)
		case paxblock.ColBool:
			cv.Bools = hot.BoolCol(c)
		}
		dst[c] = cv
	}
	return colview.NewTableView(dst, rows)
}

// --- PAXSnapshot query & colview.TableReader methods -------------------------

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
	return lookupPKMulti(s.sealed, s.sealedOffs, s.sealedRows, s.hot, pk, q)
}

// ScanRange appends global rowIDs matching lo <= col <= hi into dst[:0],
// returning (rows, skippedBlocks, err).
func (s *PAXSnapshot) ScanRange(col int, lo, hi int64, dst []uint32, tmp []uint16, q *paxblock.QueryScratch) ([]uint32, []uint16, int, error) {
	if s == nil {
		return dst[:0], tmp, 0, nil
	}
	return scanRangeMulti(s.sealed, s.sealedOffs, s.sealedRows, s.hot, col, lo, hi, dst, tmp, q)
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
	if s == nil {
		return nil, 0, false
	}
	blk, idx, ok := locateRow(s.sealedOffs, s.sealedRows, s.hot, row)
	if !ok {
		return nil, 0, false
	}
	if blk != nil {
		return blk, idx, true
	}
	return s.sealed[idx], row - s.sealedOffs[idx], true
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
	if s == nil || col < 0 || col >= len(s.schema) || s.schema[col].Kind != paxblock.ColInt64 {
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
	if s == nil || col < 0 || col >= len(s.schema) || s.schema[col].Kind != paxblock.ColFloat64 {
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
	if s == nil || col < 0 || col >= len(s.schema) || s.schema[col].Kind != paxblock.ColBool {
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
	if s == nil || col < 0 || col >= len(s.schema) || s.schema[col].Kind != paxblock.ColBytes {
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
	if s == nil || col < 0 || col >= len(s.schema) || s.schema[col].Kind != paxblock.ColInt64 {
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
	if s == nil || col < 0 || col >= len(s.schema) || s.schema[col].Kind != paxblock.ColFloat64 {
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
	if s == nil || col < 0 || col >= len(s.schema) || s.schema[col].Kind != paxblock.ColBool {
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
	if s == nil || col < 0 || col >= len(s.schema) || s.schema[col].Kind != paxblock.ColBytes {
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
