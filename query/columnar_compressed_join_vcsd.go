package query

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
)

type vcsdBytesDimSlot struct {
	print  uint32
	off    uint32
	length uint32
	count  uint32
}

type vcsdBytesDimTable struct {
	slots  []vcsdBytesDimSlot
	occ    []uint64
	arena  []byte
	nonNil uint64
}

func (t *vcsdBytesDimTable) reset() {
	t.arena = t.arena[:0]
	t.nonNil = 0
	if len(t.occ) > 0 {
		clear(t.occ)
	}
}

func (t *vcsdBytesDimTable) init(estRows int) bool {
	if estRows < 0 || estRows > (1<<28) {
		return false
	}
	capSz := 16
	for capSz < estRows*2 {
		capSz <<= 1
	}
	t.slots = resize(t.slots, capSz)
	t.occ = resize(t.occ, (capSz+63)>>6)
	clear(t.occ)
	t.arena = t.arena[:0]
	t.nonNil = 0
	return true
}

func (t *vcsdBytesDimTable) insert(key []byte) bool {
	h := vcsdStrPrint(key)
	mask := uint32(len(t.slots) - 1)
	s := h & mask
	for (t.occ[s>>6]>>(s&63))&1 != 0 {
		sl := &t.slots[s]
		if sl.print == h && int(sl.length) == len(key) &&
			bytes.Equal(t.arena[sl.off:sl.off+sl.length], key) {
			sl.count++
			return true
		}
		s = (s + 1) & mask
	}
	if uint64(len(t.arena))+uint64(len(key)) > (1 << 32) {
		return false
	}
	off := uint32(len(t.arena))
	t.arena = append(t.arena, key...)
	t.slots[s] = vcsdBytesDimSlot{
		print:  h,
		off:    off,
		length: uint32(len(key)),
		count:  1,
	}
	t.occ[s>>6] |= uint64(1) << (s & 63)
	t.nonNil++
	return true
}

func (j *compressedJoin) vcsdCountStarEligible() bool {
	spec := j.spec
	if len(spec.FactSnaps) != 1 || len(spec.FactPreds) != 0 || spec.Grouped || len(spec.Outputs) == 0 {
		return false
	}
	if j.needsDimPayload() {
		return false
	}
	switch spec.JoinMode {
	case columnbatch.JoinInner, columnbatch.JoinSemi, columnbatch.JoinAnti:
	default:
		return false
	}
	snap := spec.FactSnaps[0]
	if snap == nil || snap.Len() < 1024 || snap.Len() > vcsdStrViewCacheMaxRows {
		return false
	}
	for _, out := range spec.Outputs {
		if out.Kind != JoinOutputCountStar {
			return false
		}
	}
	return true
}

func (j *compressedJoin) publishVCSDCountStar(
	e *Exec, sc *fileColumnarScratch, totalCount, rowsTotal uint64, workers int,
) (Cursor, bool, error) {
	spec := j.spec
	r := &e.Result
	nOut := len(spec.Outputs)
	r.Columns = resize(r.Columns, nOut)
	outRows := 1
	if spec.Offset > 0 || (spec.HasLimit && spec.Limit == 0) {
		outRows = 0
	}
	for ci := range nOut {
		r.Columns[ci].Header = spec.Outputs[ci].Header
		r.Columns[ci].Cells = resizeFileProjection(r.Columns[ci].Cells, outRows)
		if outRows == 1 {
			r.Columns[ci].Cells[0] = Cell{kind: TypeNumber, flag: cellInteger, word: totalCount}
		}
	}
	r.RowCount = outRows
	sc.compressedStats = CompressedExecStats{
		RowsTotal:        rowsTotal,
		RowsScanned:      rowsTotal,
		JoinPairsEmitted: totalCount,
		OutputGroups:     1,
	}
	e.Stats = ExecStats{
		Workers:      workers,
		RowsTotal:    rowsTotal,
		RowsScanned:  rowsTotal,
		ColumnarScan: true,
		JoinBuilds:   len(j.coord.dimBlocks),
		JoinProbes:   rowsTotal,
		JoinPairs:    totalCount,
	}
	cur, err := NewResultCursor(r)
	return cur, true, err
}

func evalVCSDI64JoinBitsetRange(t *vcsdParTask, start, end int) uint64 {
	col := t.i64Col
	vals := col.vals
	hasNulls := col.hasNulls
	nulls := col.nulls
	dimMinU := uint64(t.dimMin)
	span := uint64(t.dimMax) - dimMinU
	bs := t.bitset
	isAnti := t.joinMode == columnbatch.JoinAnti
	var cnt uint64
	if !hasNulls {
		for r := start; r < end; r++ {
			off := uint64(vals[r]) - dimMinU
			hit := off <= span && ((bs[off>>6]>>(off&63))&1) != 0
			if isAnti != hit {
				cnt++
			}
		}
		return cnt
	}
	for r := start; r < end; r++ {
		if (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 {
			if isAnti {
				cnt++
			}
			continue
		}
		off := uint64(vals[r]) - dimMinU
		hit := off <= span && ((bs[off>>6]>>(off&63))&1) != 0
		if isAnti != hit {
			cnt++
		}
	}
	return cnt
}

func i64SlotMultiplicity(t *vcsdParTask, slot uint64) uint64 {
	var m uint64
	for ei := t.slotFirst[slot]; ei >= 0; ei = t.entries[ei].next {
		m++
	}
	return m
}

func evalVCSDI64JoinHashRange(t *vcsdParTask, start, end int) uint64 {
	col := t.i64Col
	vals := col.vals
	hasNulls := col.hasNulls
	nulls := col.nulls
	slotKeys := t.slotKeys
	slotOcc := t.slotOcc
	slotMask := uint64(len(slotKeys) - 1)
	bloom := t.bloom
	bloomMask := t.bloomMask
	useBloom := len(slotKeys) > 1024 && len(bloom) > 0
	isInner := t.joinMode == columnbatch.JoinInner
	isAnti := t.joinMode == columnbatch.JoinAnti
	useMult := isInner && !t.dimUnique
	var cnt uint64

	for r := start; r < end; r++ {
		if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
			if isAnti {
				cnt++
			}
			continue
		}
		k := vals[r]
		h := exprjit.HashMix64(uint64(k))
		if useBloom {
			base := uint64(uint32(h)&bloomMask) << 3
			h2 := uint32(h >> 32)
			miss := false
			for p := range uint(4) {
				w := uint64((h2 >> (p * 3)) & 7)
				bit := (h2 >> (12 + p*5)) & 31
				if (bloom[base+w] & (uint32(1) << bit)) == 0 {
					miss = true
					break
				}
			}
			if miss {
				if isAnti {
					cnt++
				}
				continue
			}
		}
		s := h & slotMask
		matched := false
		for (slotOcc[s>>6]>>(s&63))&1 != 0 {
			if slotKeys[s] == k {
				matched = true
				break
			}
			s = (s + 1) & slotMask
		}
		if matched {
			if isAnti {
				continue
			}
			if useMult {
				cnt += i64SlotMultiplicity(t, s)
			} else {
				cnt++
			}
		} else if isAnti {
			cnt++
		}
	}
	return cnt
}

func (j *compressedJoin) tryRunInt64HashJoinVCSD(e *Exec, sc *fileColumnarScratch) (Cursor, bool, error) {
	if !j.vcsdCountStarEligible() {
		return Cursor{}, false, nil
	}
	coord := j.coord
	if coord.i64DimNonNull == 0 {
		if j.spec.JoinMode == columnbatch.JoinAnti {
			return j.publishVCSDCountStar(e, sc, j.spec.FactSnaps[0].Len(), j.spec.FactSnaps[0].Len(), 1)
		}
		return e.finalizeEmptyJoinResult(sc, *j.spec, j.aggregate)
	}
	if !coord.i64UseBitset && len(coord.i64SlotKeys) == 0 {
		return Cursor{}, false, nil
	}
	if coord.i64UseBitset && !coord.i64DimUnique && j.spec.JoinMode == columnbatch.JoinInner {
		return Cursor{}, false, nil
	}
	if !coord.i64UseBitset && !coord.i64DimUnique && j.spec.JoinMode == columnbatch.JoinInner &&
		(len(coord.i64SlotFirst) != len(coord.i64SlotKeys) || len(coord.i64Entries) == 0) {
		return Cursor{}, false, nil
	}
	if err := j.cancel.err(); err != nil {
		return Cursor{}, true, err
	}
	snap := j.spec.FactSnaps[0]
	fCol, _, _, _, hit := lookupVCSDStrCols(snap, j.spec.FactCol, -1)
	if !hit {
		return Cursor{}, false, nil
	}
	defer fCol.release()
	n := int(snap.Len())
	if fCol.colType != columnbatch.TypeInt64 || len(fCol.vals) != n {
		return Cursor{}, false, nil
	}

	nw := vcsdTopNJoinWorkers(n, j.spec.Workers)
	pool := sc.topN.ensureVCSDPool(sc)
	t := &pool.task
	if coord.i64UseBitset {
		t.mode = vcsdParJoinI64Bitset
		t.dimMin = coord.i64DimMin
		t.dimMax = coord.i64DimMax
		t.bitset = coord.i64Bitset
	} else {
		t.mode = vcsdParJoinI64Hash
		t.slotKeys = coord.i64SlotKeys
		t.slotOcc = coord.i64SlotOcc
		t.slotFirst = coord.i64SlotFirst
		t.entries = coord.i64Entries
		t.bloom = coord.i64Bloom
		t.bloomMask = coord.i64BloomMask
		t.dimUnique = coord.i64DimUnique
	}
	t.nRows = n
	t.joinMode = j.spec.JoinMode
	t.i64Col = fCol

	var total uint64
	if nw <= 1 {
		if t.mode == vcsdParJoinI64Bitset {
			total = evalVCSDI64JoinBitsetRange(t, 0, n)
		} else {
			total = evalVCSDI64JoinHashRange(t, 0, n)
		}
	} else {
		pool.dispatch(nw)
		for wi := range nw {
			total += pool.counts[wi]
		}
	}
	t.clearRefs()
	return j.publishVCSDCountStar(e, sc, total, uint64(n), nw)
}

func vcsdBytesJoinViewMatch(sv exprjit.StringView16, arena, target []byte, inlineBuf *[exprjit.StringView16MaxInline]byte) bool {
	n := len(target)
	if int(sv.Len) != n {
		return false
	}
	if n == 0 {
		return true
	}
	if n <= exprjit.StringView16MaxInline {
		binary.BigEndian.PutUint32(inlineBuf[0:4], sv.Prefix)
		binary.BigEndian.PutUint64(inlineBuf[4:12], sv.Tail)
		return bytes.Equal(inlineBuf[:n], target)
	}
	if sv.Prefix != binary.BigEndian.Uint32(target[0:4]) {
		return false
	}
	off := sv.Tail
	arenaLen := uint64(len(arena))
	if off > arenaLen || uint64(n) > arenaLen-off {
		return false
	}
	return bytes.Equal(arena[off:off+uint64(n)], target)
}

func evalVCSDBytesJoinRange(t *vcsdParTask, start, end int) uint64 {
	col := t.bytesCol
	prints := col.strPrints
	views := col.strViews
	arena := col.strArena
	hasNulls := col.hasNulls
	nulls := col.nulls
	tab := t.bytesTab
	slots := tab.slots
	occ := tab.occ
	dimArena := tab.arena
	mask := uint32(len(slots) - 1)
	isInner := t.joinMode == columnbatch.JoinInner
	isAnti := t.joinMode == columnbatch.JoinAnti
	var inlineBuf [exprjit.StringView16MaxInline]byte
	var cnt uint64

	for r := start; r < end; r++ {
		if hasNulls && (nulls[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
			if isAnti {
				cnt++
			}
			continue
		}
		h := prints[r]
		s := h & mask
		var mult uint32
		for (occ[s>>6]>>(s&63))&1 != 0 {
			sl := &slots[s]
			if sl.print == h && vcsdBytesJoinViewMatch(views[r], arena, dimArena[sl.off:sl.off+sl.length], &inlineBuf) {
				mult = sl.count
				break
			}
			s = (s + 1) & mask
		}
		if mult > 0 {
			if isAnti {
				continue
			}
			if isInner {
				cnt += uint64(mult)
			} else {
				cnt++
			}
		} else if isAnti {
			cnt++
		}
	}
	return cnt
}

func (j *compressedJoin) tryRunBytesHashJoinVCSD(e *Exec, sc *fileColumnarScratch) (Cursor, bool, error) {
	if !j.vcsdCountStarEligible() {
		return Cursor{}, false, nil
	}
	if err := j.cancel.err(); err != nil {
		return Cursor{}, true, err
	}
	coord := j.coord
	totalDimRows := 0
	for bi := range coord.dimBlocks {
		totalDimRows += coord.dimBlocks[bi].rows
	}
	tab := &coord.vcsdDimTab
	if !tab.init(totalDimRows) {
		return Cursor{}, false, nil
	}
	keyBatch := sc.cSc.ensureDecodeBatch()
	singleCol := [1]int{j.spec.DimCol}
	for bi := range coord.dimBlocks {
		db := &coord.dimBlocks[bi]
		dimVS := &coord.dimVerified[bi]
		for start := 0; start < db.rows; start += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, db.rows-start)
			var b *columnbatch.Batch
			var colIdx int
			if j.dimJoinSlot >= 0 {
				b = coord.dimDecoded[db.decodedOff+start/columnbatch.MaxBatchRows]
				colIdx = j.dimJoinSlot
			} else {
				if err := dimVS.DecodeWideChunkWithScratchInto(keyBatch, start, n, singleCol[:], &sc.cSc.opScratch); err != nil {
					return Cursor{}, false, nil
				}
				b = keyBatch
				colIdx = 0
			}
			col := &b.Cols[colIdx]
			if col.Type != columnbatch.TypeBytes {
				return Cursor{}, false, nil
			}
			for local := range n {
				row := start + local
				if db.selOff >= 0 && !coord.dimSelMap[db.selOff+row] {
					continue
				}
				if col.IsNull(local) {
					continue
				}
				if !tab.insert(col.Bytes(local)) {
					return Cursor{}, false, nil
				}
			}
		}
	}

	snap := j.spec.FactSnaps[0]
	n := int(snap.Len())
	if tab.nonNil == 0 {
		if j.spec.JoinMode == columnbatch.JoinAnti {
			return j.publishVCSDCountStar(e, sc, uint64(n), uint64(n), 1)
		}
		return e.finalizeEmptyJoinResult(sc, *j.spec, j.aggregate)
	}
	fCol, _, _, _, hit := lookupVCSDStrCols(snap, j.spec.FactCol, -1)
	if !hit {
		return Cursor{}, false, nil
	}
	defer fCol.release()
	if fCol.colType != columnbatch.TypeBytes || len(fCol.strViews) != n || len(fCol.strPrints) != n {
		return Cursor{}, false, nil
	}

	nw := vcsdTopNJoinWorkers(n, j.spec.Workers)
	pool := sc.topN.ensureVCSDPool(sc)
	t := &pool.task
	t.mode = vcsdParJoinBytes
	t.nRows = n
	t.joinMode = j.spec.JoinMode
	t.bytesCol = fCol
	t.bytesTab = tab

	var total uint64
	if nw <= 1 {
		total = evalVCSDBytesJoinRange(t, 0, n)
	} else {
		pool.dispatch(nw)
		for wi := range nw {
			total += pool.counts[wi]
		}
	}
	t.clearRefs()
	return j.publishVCSDCountStar(e, sc, total, uint64(n), nw)
}

func (j *compressedJoin) tryRunBytesHashJoinVCSDPreFreq(e *Exec, sc *fileColumnarScratch) (Cursor, bool, error) {
	if !j.vcsdCountStarEligible() || len(j.spec.DimPreds) != 0 {
		return Cursor{}, false, nil
	}
	snap := j.spec.FactSnaps[0]
	if snap.Len() < vcsdStrParMinRows {
		return Cursor{}, false, nil
	}
	fCol, _, _, _, hit := lookupVCSDStrCols(snap, j.spec.FactCol, -1)
	if !hit {
		return Cursor{}, false, nil
	}
	isBytes := fCol.colType == columnbatch.TypeBytes &&
		len(fCol.strViews) == int(snap.Len()) && len(fCol.strPrints) == int(snap.Len())
	fCol.release()
	if !isBytes {
		return Cursor{}, false, nil
	}
	if err := j.buildDimensions(&sc.cSc); err != nil {
		j.coord.releaseDimensions()
		return Cursor{}, false, nil
	}
	if len(j.coord.dimBlocks) == 0 {
		j.coord.releaseDimensions()
		if j.spec.JoinMode == columnbatch.JoinAnti {
			return j.publishVCSDCountStar(e, sc, snap.Len(), snap.Len(), 1)
		}
		return e.finalizeEmptyJoinResult(sc, *j.spec, j.aggregate)
	}
	cur, handled, err := j.tryRunBytesHashJoinVCSD(e, sc)
	if handled || err != nil {
		return cur, handled, err
	}
	j.coord.releaseDimensions()
	return Cursor{}, false, nil
}
