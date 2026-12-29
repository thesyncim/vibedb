package store

import (
	"github.com/thesyncim/vibecodec/colview"
	"github.com/thesyncim/vibedb/internal/paxblock"
)

func (t *PAXTable) blockSet() paxBlockSet {
	return paxBlockSet{sealed: t.sealed, sealedOffs: t.sealedOffs, hot: t.hot}
}

func (t *PAXTable) lookupPKLocked(pk int64, q *paxblock.QueryScratch) (uint32, bool, error) {
	return t.blockSet().lookupPK(pk, q)
}

// Every scan shares the same block order. The hot block, if populated,
// follows the sealed blocks at the final prefix sum in sealedOffs.
func (bs paxBlockSet) count() int {
	if bs.hot != nil && bs.hot.RowCount() > 0 {
		return len(bs.sealed) + 1
	}
	return len(bs.sealed)
}

func (bs paxBlockSet) at(i int) *paxblock.Block {
	if i == len(bs.sealed) {
		return bs.hot
	}
	return &bs.sealed[i]
}

func (bs paxBlockSet) lookupPK(pk int64, q *paxblock.QueryScratch) (uint32, bool, error) {
	for i := bs.count() - 1; i >= 0; i-- {
		r, found, err := bs.at(i).LookupPK(pk, q)
		if err != nil {
			return 0, false, err
		}
		if found {
			return uint32(bs.sealedOffs[i] + r), true, nil
		}
	}
	return 0, false, nil
}

func (bs paxBlockSet) scanRange(col int, lo, hi int64, dst []uint32, tmp []uint16, q *paxblock.QueryScratch) ([]uint32, []uint16, int, error) {
	dst = dst[:0]
	n := bs.count()
	if lo > hi {
		return dst, tmp, n, nil
	}
	skipped := 0
	for i := range n {
		var wasSkipped bool
		var err error
		tmp, wasSkipped, err = bs.at(i).ScanRange(col, lo, hi, tmp[:0], q)
		if err != nil {
			return dst, tmp, skipped, err
		}
		if wasSkipped {
			skipped++
			continue
		}
		base := uint32(bs.sealedOffs[i])
		for _, r := range tmp {
			dst = append(dst, base+uint32(r))
		}
	}
	return dst, tmp, skipped, nil
}

func (bs paxBlockSet) sumColI64(col int, q *paxblock.QueryScratch) (int64, uint64, error) {
	var totalSum int64
	var totalCnt uint64
	for i := range bs.count() {
		s, c, err := bs.at(i).SumColI64(col, q)
		if err != nil {
			return 0, 0, err
		}
		totalSum += s
		totalCnt += c
	}
	return totalSum, totalCnt, nil
}

func (bs paxBlockSet) countNonNull(col int, q *paxblock.QueryScratch) (uint64, error) {
	var total uint64
	for i := range bs.count() {
		blk := bs.at(i)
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
	return total, nil
}

func countNonNullBlock(blk *paxblock.Block, col int, q *paxblock.QueryScratch) (uint64, error) {
	kind := blk.Schema()[col].Kind
	rows := blk.RowCount()
	var cnt uint64
	var buf []byte
	for r := range rows {
		var isNull bool
		var err error
		switch kind {
		case paxblock.ColInt64:
			_, isNull, err = blk.ReadCellI64(col, r, q)
		case paxblock.ColFloat64:
			_, isNull, err = blk.ReadCellF64(col, r, q)
		case paxblock.ColBool:
			_, isNull, err = blk.ReadCellBool(col, r, q)
		case paxblock.ColBytes:
			buf, isNull, err = blk.ReadCellBytesInto(col, r, buf[:0], q)
		default:
			continue
		}
		if err != nil {
			return 0, err
		}
		if !isNull {
			cnt++
		}
	}
	return cnt, nil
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
// returning (rows, tmp, skippedBlocks, err). tmp is an optional caller-owned
// block-local scratch buffer for zero-alloc warm scans.
func (t *PAXTable) ScanRange(col int, lo, hi int64, dst []uint32, tmp []uint16, q *paxblock.QueryScratch) ([]uint32, []uint16, int, error) {
	t.mu.RLock()
	dst, tmp, skipped, err := t.blockSet().scanRange(col, lo, hi, dst, tmp, q)
	t.mu.RUnlock()
	return dst, tmp, skipped, err
}

// SumColI64 computes non-null SUM and COUNT over int64 column col across all
// sealed and hot blocks.
func (t *PAXTable) SumColI64(col int, q *paxblock.QueryScratch) (int64, uint64, error) {
	t.mu.RLock()
	s, c, err := t.blockSet().sumColI64(col, q)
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
	c, err := t.blockSet().countNonNull(col, q)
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
