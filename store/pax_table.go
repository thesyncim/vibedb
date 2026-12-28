package store

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/memlife"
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
	// Decoding is bounded by paxblock.MaxRows and MaxCols. A scratch
	// belongs to this snapshot, which also owns every sealed input.
	scratchP memlife.Pool[paxblock.QueryScratch]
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
		scratchP: memlife.NewPool(nil, func(q *paxblock.QueryScratch) bool {
			q.Reset()
			return true
		}),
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
			if paxHotNull(t.hot, c, r) {
				err = dst.SetNull(c, r)
			} else {
				// The lock keeps the hot stripes stable through the copy.
				// Only dictionary values need a decoding buffer.
				switch cs.Kind {
				case paxblock.ColInt64:
					err = dst.SetInt64(c, r, t.hot.Int64Col(c)[r])
				case paxblock.ColFloat64:
					err = dst.SetFloat64(c, r, t.hot.Float64Col(c)[r])
				case paxblock.ColBool:
					err = dst.SetBool(c, r, t.hot.BoolCol(c)[r])
				case paxblock.ColBytes:
					t.cloneByteBuf, _, err = t.hot.ReadCellBytesInto(c, r, t.cloneByteBuf[:0], nil)
					if err == nil {
						err = dst.SetBytes(c, r, t.cloneByteBuf)
					}
				}
			}
			if err != nil {
				return nil, err
			}
		}
	}
	return dst, nil
}

func paxHotNull(blk *paxblock.Block, col, row int) bool {
	nulls := blk.NullsCol(col)
	return len(nulls) != 0 && nulls[row>>6]&(uint64(1)<<uint(row&63)) != 0
}
