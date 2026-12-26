package driver

import (
	"github.com/thesyncim/vibedb/internal/colview"
	"github.com/thesyncim/vibedb/internal/paxblock"
	"github.com/thesyncim/vibedb/store"
)

// paxExecCache holds the cached immutable store.PAXSnapshot and reusable
// scratch buffers owned by a MemoryFastExecutor. Zero background goroutines
// and zero unsafe are used; warm queries allocate 0 B/op, 0 allocs/op.
type paxExecCache struct {
	tbl    *tempTable
	cols   *memoryColumns
	schema *schemaMeta
	inMem  *store.InMemSnapshot
	first  int64
	gap    int
	count  int
	gen    uint64

	paxTbl *store.PAXTable
	snap   *store.PAXSnapshot

	qs      paxblock.QueryScratch
	tmpRows []uint16

	// Reusable rebuild scratch (retained across invalidations).
	colSpecs []store.PAXColSpec
	rowBuf   []store.PAXCell
	colBufs  [][]int64
	dictBuf  [][][]byte
	codeBuf  [][]uint32
}

func (c *paxExecCache) matchesTemp(tbl *tempTable, d *memoryColumns, gen uint64) bool {
	return c.snap != nil && c.inMem == nil &&
		c.tbl == tbl && c.cols == d && c.schema == d.schema &&
		c.first == tbl.rows.first && c.gap == d.gap && c.count == tbl.rows.count &&
		c.gen == gen
}

func (c *paxExecCache) matchesInMem(snap *store.InMemSnapshot, gen uint64) bool {
	return c.snap != nil && c.inMem == snap && c.gen == gen
}

func (c *paxExecCache) invalidate() {
	c.tbl = nil
	c.cols = nil
	c.schema = nil
	c.inMem = nil
	c.first = 0
	c.gap = 0
	c.count = 0
	c.gen = 0
	c.paxTbl = nil
	c.snap = nil
	c.qs.Reset()
}

func (c *paxExecCache) reset() {
	c.invalidate()
	c.tmpRows = nil
	c.colSpecs = nil
	c.rowBuf = nil
	c.colBufs = nil
	c.dictBuf = nil
	c.codeBuf = nil
}

func isMemoryPAXEligible(tbl *tempTable) (*memoryColumns, bool) {
	if tbl == nil || tbl.rows.columns == nil {
		return nil, false
	}
	d := tbl.rows.columns
	if d.keys != nil || d.primary < 0 || d.primary >= len(d.fields) {
		return nil, false
	}
	if len(d.fields) == 0 || len(d.fields) > paxblock.MaxCols {
		return nil, false
	}
	return d, true
}

func (c *paxExecCache) buildFromMemoryColumns(tbl *tempTable, d *memoryColumns) (*store.PAXTable, *store.PAXSnapshot, error) {
	nCols := len(d.fields)
	count := tbl.rows.count
	first := tbl.rows.first

	if cap(c.colSpecs) < nCols {
		c.colSpecs = make([]store.PAXColSpec, nCols)
	} else {
		c.colSpecs = c.colSpecs[:nCols]
	}
	cols := c.colSpecs
	for i := range nCols {
		f := &d.fields[i]
		kind := paxblock.ColInt64
		if f.text != nil {
			kind = paxblock.ColBytes
		}
		cols[i] = store.PAXColSpec{
			Name:     f.name,
			Kind:     kind,
			Nullable: false,
		}
	}
	paxTbl, err := store.NewPAXTable(store.PAXTableSchema{
		Cols:      cols,
		PKCol:     d.primary,
		BlockRows: paxblock.DefaultMaxRows,
	})
	if err != nil {
		return nil, nil, err
	}
	if count == 0 {
		return paxTbl, paxTbl.Snapshot(), nil
	}

	if cap(c.colBufs) < nCols {
		c.colBufs = make([][]int64, nCols)
		c.dictBuf = make([][][]byte, nCols)
		c.codeBuf = make([][]uint32, nCols)
	} else {
		c.colBufs = c.colBufs[:nCols]
		c.dictBuf = c.dictBuf[:nCols]
		c.codeBuf = c.codeBuf[:nCols]
	}
	if cap(c.rowBuf) < nCols {
		c.rowBuf = make([]store.PAXCell, nCols)
	} else {
		c.rowBuf = c.rowBuf[:nCols]
	}

	for i := range nCols {
		f := &d.fields[i]
		if f.text != nil {
			var ok bool
			c.dictBuf[i], c.codeBuf[i], ok = decodeMemoryDictInto(d, i, count, c.dictBuf[i], c.codeBuf[i])
			if !ok {
				return nil, nil, ErrMemoryFastUnsupported
			}
			continue
		}
		var ok bool
		c.colBufs[i], ok = decodeMemoryColumnInt64Into(d, i, first, count, c.colBufs[i])
		if !ok {
			return nil, nil, ErrMemoryFastUnsupported
		}
	}

	row := c.rowBuf
	for r := range count {
		for i := range nCols {
			if d.fields[i].text != nil {
				code := c.codeBuf[i][r]
				row[i] = store.PAXBytes(c.dictBuf[i][code])
			} else {
				row[i] = store.PAXInt64(c.colBufs[i][r])
			}
		}
		if err := paxTbl.InsertRow(row); err != nil {
			return nil, nil, err
		}
	}
	return paxTbl, paxTbl.Snapshot(), nil
}

// EnsurePAXSnapshot returns a cached immutable store.PAXSnapshot for an eligible
// columnar tempTable (int64 primary key, <= paxblock.MaxCols columns),
// rebuilding synchronously inline whenever table identity, layout, row count,
// or caller mutation generation gen changes.
//
// Callers must bump gen after in-place UPDATE statements that do not change row
// count or call InvalidatePAX directly. Returns ErrMemoryFastUnsupported for
// non-columnar, nullable JSON-backed, or text-PK tables.
func (e *MemoryFastExecutor) EnsurePAXSnapshot(tbl *tempTable, gen uint64) (*store.PAXSnapshot, error) {
	if e == nil {
		return nil, ErrMemoryFastUnsupported
	}
	d, ok := isMemoryPAXEligible(tbl)
	if !ok {
		if e.pax.tbl == tbl {
			e.pax.invalidate()
		}
		return nil, ErrMemoryFastUnsupported
	}
	if e.pax.matchesTemp(tbl, d, gen) {
		return e.pax.snap, nil
	}
	paxTbl, snap, err := e.pax.buildFromMemoryColumns(tbl, d)
	if err != nil {
		e.pax.invalidate()
		return nil, err
	}
	e.pax.tbl = tbl
	e.pax.cols = d
	e.pax.schema = d.schema
	e.pax.inMem = nil
	e.pax.first = tbl.rows.first
	e.pax.gap = d.gap
	e.pax.count = tbl.rows.count
	e.pax.gen = gen
	e.pax.paxTbl = paxTbl
	e.pax.snap = snap
	e.pax.qs.Reset()
	return snap, nil
}

// EnsurePAXSnapshotFromInMem builds and caches a store.PAXSnapshot over an
// immutable store.InMemSnapshot (preserving NULLs, floats, bools, and dict
// strings), invalidating whenever snap pointer or gen changes.
func (e *MemoryFastExecutor) EnsurePAXSnapshotFromInMem(snap *store.InMemSnapshot, gen uint64, blockRows int) (*store.PAXSnapshot, error) {
	if e == nil || snap == nil {
		return nil, ErrMemoryFastUnsupported
	}
	if e.pax.matchesInMem(snap, gen) {
		return e.pax.snap, nil
	}
	paxTbl, err := snap.ToPAXTable(blockRows)
	if err != nil {
		e.pax.invalidate()
		return nil, err
	}
	paxSnap := paxTbl.Snapshot()
	e.pax.invalidate()
	e.pax.inMem = snap
	e.pax.gen = gen
	e.pax.paxTbl = paxTbl
	e.pax.snap = paxSnap
	return paxSnap, nil
}

// InvalidatePAX drops the cached PAXSnapshot while retaining scratch capacities.
func (e *MemoryFastExecutor) InvalidatePAX() {
	if e == nil {
		return
	}
	e.pax.invalidate()
}

// PAXSnapshot returns the currently cached immutable snapshot, or nil.
func (e *MemoryFastExecutor) PAXSnapshot() *store.PAXSnapshot {
	if e == nil {
		return nil
	}
	return e.pax.snap
}

// PAXStats returns footprint and compression statistics for the cached snapshot.
func (e *MemoryFastExecutor) PAXStats() store.PAXTableStats {
	if e == nil || e.pax.snap == nil {
		return store.PAXTableStats{}
	}
	return e.pax.snap.Stats()
}

// PAXLookupPK routes an exact int64 primary-key lookup through the cached
// PAXSnapshot (hot tail first, then zone-map + BinaryFuse8 short-circuit across
// sealed blocks). Allocates 0 B/op, 0 allocs/op warm.
func (e *MemoryFastExecutor) PAXLookupPK(tbl *tempTable, gen uint64, pk int64) (uint32, bool, error) {
	snap, err := e.EnsurePAXSnapshot(tbl, gen)
	if err != nil {
		return 0, false, err
	}
	return snap.LookupPK(pk, &e.pax.qs)
}

// PAXScanRangeInto appends rowIDs where lo <= col <= hi into dst[:0], skipping
// non-overlapping blocks via exact paxblock zone maps. Allocates 0 B/op warm
// when dst has sufficient capacity.
func (e *MemoryFastExecutor) PAXScanRangeInto(tbl *tempTable, gen uint64, col int, lo, hi int64, dst []uint32) ([]uint32, int, error) {
	snap, err := e.EnsurePAXSnapshot(tbl, gen)
	if err != nil {
		return dst[:0], 0, err
	}
	var skipped int
	dst, e.pax.tmpRows, skipped, err = snap.ScanRange(col, lo, hi, dst[:0], e.pax.tmpRows[:0], &e.pax.qs)
	return dst, skipped, err
}

// PAXSumColI64 computes exact non-null SUM(col) and COUNT(col) across sealed
// and hot blocks of the cached PAXSnapshot. Allocates 0 B/op warm.
func (e *MemoryFastExecutor) PAXSumColI64(tbl *tempTable, gen uint64, col int) (int64, uint64, error) {
	snap, err := e.EnsurePAXSnapshot(tbl, gen)
	if err != nil {
		return 0, 0, err
	}
	return snap.SumColI64(col, &e.pax.qs)
}

// PAXCount returns O(1) COUNT(*) from the cached PAXSnapshot.
func (e *MemoryFastExecutor) PAXCount(tbl *tempTable, gen uint64) (uint64, error) {
	snap, err := e.EnsurePAXSnapshot(tbl, gen)
	if err != nil {
		return 0, err
	}
	return uint64(snap.Len()), nil
}

// PAXCountNonNull returns exact COUNT(col), skipping null-free and all-NULL
// blocks via zone maps without decoding.
func (e *MemoryFastExecutor) PAXCountNonNull(tbl *tempTable, gen uint64, col int) (uint64, error) {
	snap, err := e.EnsurePAXSnapshot(tbl, gen)
	if err != nil {
		return 0, err
	}
	return snap.CountNonNull(col, &e.pax.qs)
}

// PAXReadInt64 reads one int64 cell at rowID from the cached PAXSnapshot.
func (e *MemoryFastExecutor) PAXReadInt64(tbl *tempTable, gen uint64, col int, rowID uint32) (int64, bool, error) {
	snap, err := e.EnsurePAXSnapshot(tbl, gen)
	if err != nil {
		return 0, false, err
	}
	v, isNull, err := snap.ReadCellI64(col, int(rowID), &e.pax.qs)
	if err != nil || isNull {
		return 0, false, err
	}
	return v, true, nil
}

// PAXReadBytesInto appends one byte/text cell at rowID into dst[:0].
// For *tempTable dictionary columns, bytes match decodeMemoryDictInto verbatim
// (raw JSON-encoded payload bytes).
func (e *MemoryFastExecutor) PAXReadBytesInto(tbl *tempTable, gen uint64, col int, rowID uint32, dst []byte) ([]byte, bool, error) {
	snap, err := e.EnsurePAXSnapshot(tbl, gen)
	if err != nil {
		return dst[:0], false, err
	}
	var isNull bool
	dst, isNull, err = snap.ReadCellBytesInto(col, int(rowID), dst[:0], &e.pax.qs)
	if err != nil || isNull {
		return dst[:0], false, err
	}
	return dst, true, nil
}

// PAXHotColView exposes zero-copy colview.TableView slices over the cached
// PAXSnapshot's hot tail block.
func (e *MemoryFastExecutor) PAXHotColView(dst []colview.ColView) colview.TableView {
	if e == nil || e.pax.snap == nil {
		return colview.NewTableView(dst[:0], 0)
	}
	return e.pax.snap.HotColView(dst)
}
