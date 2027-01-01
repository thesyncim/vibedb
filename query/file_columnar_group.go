package query

import (
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
)

// --- Vectorized GROUP BY over "VCSD" ---

type columnarGroupKeyVal struct {
	isNull bool
	typ    columnbatch.ColType
	scale  int8
	bval   bool
	i64    int64
	f64    float64
	strOff int
	strLen int
}

type columnarGroupEntry struct {
	hash     uint64
	keyStart int
	aggStart int
}

type columnarGroupTable struct {
	buckets []int32 // 1-based index into entries, 0 = empty
	entries []columnarGroupEntry
	keys    []columnarGroupKeyVal
	keyStrs []germanString // parallel to keys; inline <=12B strings never touch arena
	aggs    []columnarAggState
	arena   []byte
}

func (g *columnarGroupTable) reset() {
	clear(g.buckets)
	g.entries = g.entries[:0]
	g.keys = g.keys[:0]
	g.keyStrs = g.keyStrs[:0]
	g.aggs = g.aggs[:0]
	g.arena = g.arena[:0]
}

func (g *columnarGroupTable) release() {
	g.buckets = nil
	g.entries = nil
	g.keys = nil
	g.keyStrs = nil
	g.aggs = nil
	g.arena = nil
}

func (g *columnarGroupTable) ensureCapacity(minBuckets int) {
	if len(g.buckets) >= minBuckets {
		return
	}
	size := 64
	for size < minBuckets {
		size <<= 1
	}
	g.buckets = make([]int32, size)
	mask := uint64(size - 1)
	for i := range g.entries {
		slot := g.entries[i].hash & mask
		for g.buckets[slot] != 0 {
			slot = (slot + 1) & mask
		}
		g.buckets[slot] = int32(i + 1)
	}
}

func (g *columnarGroupTable) matchRow(entry *columnarGroupEntry, b *columnbatch.Batch, groupCols []int, valToBatch []int, row int) bool {
	for k, vc := range groupCols {
		kv := &g.keys[entry.keyStart+k]
		slot := valToBatch[vc]
		if slot < 0 {
			if !kv.isNull {
				return false
			}
			continue
		}
		col := &b.Cols[slot]
		if col.IsNull(row) {
			if !kv.isNull {
				return false
			}
			continue
		}
		if kv.isNull || kv.typ != col.Type {
			return false
		}
		switch col.Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			if kv.i64 != col.I64[row] {
				return false
			}
		case columnbatch.TypeFloat64:
			a, bVal := kv.f64, col.F64[row]
			if math.IsNaN(a) && math.IsNaN(bVal) {
				continue
			}
			if math.Float64bits(a) != math.Float64bits(bVal) && !(a == 0 && bVal == 0) {
				return false
			}
		case columnbatch.TypeBool:
			if kv.bval != col.Bool(row) {
				return false
			}
		case columnbatch.TypeBytes:
			if !g.keyStrs[entry.keyStart+k].EqualBytes(col.Bytes(row), g.arena) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (g *columnarGroupTable) probeBucket(hash uint64, match func(e *columnarGroupEntry) bool) (slot uint64, existing int) {
	if len(g.buckets) == 0 {
		g.ensureCapacity(64)
	} else if (len(g.entries)+1)*2 > len(g.buckets) {
		g.ensureCapacity(len(g.buckets) * 2)
	}
	mask := uint64(len(g.buckets) - 1)
	slot = hash & mask
	for {
		idx := g.buckets[slot]
		if idx == 0 {
			return slot, -1
		}
		if e := &g.entries[idx-1]; e.hash == hash && match(e) {
			return slot, int(idx - 1)
		}
		slot = (slot + 1) & mask
	}
}

func (g *columnarGroupTable) initAggStates(planCols []planColumn) int {
	aggStart := len(g.aggs)
	for _, pc := range planCols {
		g.aggs = append(g.aggs, columnarAggState{kind: pc.agg})
	}
	return aggStart
}

func (g *columnarGroupTable) insertEntry(slot, hash uint64, keyStart, aggStart int) int {
	entryIdx := len(g.entries)
	g.entries = append(g.entries, columnarGroupEntry{
		hash:     hash,
		keyStart: keyStart,
		aggStart: aggStart,
	})
	g.buckets[slot] = int32(entryIdx + 1)
	return entryIdx
}

func (g *columnarGroupTable) findOrInsert(
	hash uint64,
	b *columnbatch.Batch,
	groupCols []int,
	valToBatch []int,
	planCols []planColumn,
	row int,
) (int, bool) {
	slot, existing := g.probeBucket(hash, func(e *columnarGroupEntry) bool {
		return g.matchRow(e, b, groupCols, valToBatch, row)
	})
	if existing >= 0 {
		return existing, true
	}

	keyStart := len(g.keys)
	arenaStart := len(g.arena)
	for _, vc := range groupCols {
		colSlot := valToBatch[vc]
		if colSlot < 0 {
			g.keys = append(g.keys, columnarGroupKeyVal{isNull: true})
			g.keyStrs = append(g.keyStrs, germanString{})
			continue
		}
		col := &b.Cols[colSlot]
		if col.IsNull(row) {
			g.keys = append(g.keys, columnarGroupKeyVal{isNull: true, typ: col.Type})
			g.keyStrs = append(g.keyStrs, germanString{})
			continue
		}
		kv := columnarGroupKeyVal{typ: col.Type, scale: col.Scale}
		var gs germanString
		switch col.Type {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			kv.i64 = col.I64[row]
		case columnbatch.TypeFloat64:
			kv.f64 = col.F64[row]
		case columnbatch.TypeBool:
			kv.bval = col.Bool(row)
		case columnbatch.TypeBytes:
			raw := col.Bytes(row)
			var ok bool
			gs, ok = makeGermanString(raw, &g.arena, 0)
			if !ok {
				g.keys = g.keys[:keyStart]
				g.keyStrs = g.keyStrs[:keyStart]
				g.arena = g.arena[:arenaStart]
				return -1, false
			}
			kv.strLen = len(raw)
			if !gs.IsInline() {
				kv.strOff = int(gs.Offset())
			}
		}
		g.keys = append(g.keys, kv)
		g.keyStrs = append(g.keyStrs, gs)
	}

	return g.insertEntry(slot, hash, keyStart, g.initAggStates(planCols)), true
}

func (g *columnarGroupTable) findOrInsertBytes(
	hash uint64,
	col *columnbatch.Column,
	colType columnbatch.ColType,
	scale int8,
	planCols []planColumn,
	row int,
) (int, bool) {
	if len(g.buckets) == 0 {
		g.ensureCapacity(64)
	} else if (len(g.entries)+1)*2 > len(g.buckets) {
		g.ensureCapacity(len(g.buckets) * 2)
	}
	mask := uint64(len(g.buckets) - 1)
	slot := hash & mask
	isNull := col.IsNull(row)
	var raw []byte
	if !isNull {
		raw = col.Bytes(row)
	}
	for {
		idx := g.buckets[slot]
		if idx == 0 {
			break
		}
		ei := idx - 1
		e := &g.entries[ei]
		if e.hash == hash {
			kv := &g.keys[e.keyStart]
			if isNull {
				if kv.isNull {
					return int(ei), true
				}
			} else if !kv.isNull && kv.typ == colType && g.keyStrs[e.keyStart].EqualBytes(raw, g.arena) {
				return int(ei), true
			}
		}
		slot = (slot + 1) & mask
	}
	keyStart := len(g.keys)
	arenaStart := len(g.arena)
	if isNull {
		g.keys = append(g.keys, columnarGroupKeyVal{isNull: true, typ: colType})
		g.keyStrs = append(g.keyStrs, germanString{})
	} else {
		gs, ok := makeGermanString(raw, &g.arena, 0)
		if !ok {
			g.arena = g.arena[:arenaStart]
			return -1, false
		}
		kv := columnarGroupKeyVal{typ: colType, scale: scale, strLen: len(raw)}
		if !gs.IsInline() {
			kv.strOff = int(gs.Offset())
		}
		g.keys = append(g.keys, kv)
		g.keyStrs = append(g.keyStrs, gs)
	}
	return g.insertEntry(slot, hash, keyStart, g.initAggStates(planCols)), true
}

type columnarAggOpCode uint8

const (
	aggOpCountStar columnarAggOpCode = iota + 1
	aggOpCountCol
	aggOpSumI64
	aggOpSumF64
	aggOpMinMaxI64
	aggOpMinMaxF64
)

type columnarAggOp struct {
	code    columnarAggOpCode
	aggIdx  int
	colSlot int
	colType columnbatch.ColType
	scale   int8
}

func buildColumnarAggOps(dst []columnarAggOp, planCols []planColumn, valToBatch, numToBatch []int, b *columnbatch.Batch) ([]columnarAggOp, bool) {
	dst = dst[:0]
	for ci, pc := range planCols {
		if pc.agg == aggNone {
			continue
		}
		switch pc.agg {
		case aggCount:
			if pc.value < 0 {
				dst = append(dst, columnarAggOp{code: aggOpCountStar, aggIdx: ci, colSlot: -1})
			} else {
				slot := valToBatch[pc.value]
				if slot >= 0 {
					dst = append(dst, columnarAggOp{code: aggOpCountCol, aggIdx: ci, colSlot: slot})
				}
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 {
				return dst, false
			}
			slot := numToBatch[pc.num]
			if slot < 0 {
				continue
			}
			col := &b.Cols[slot]
			switch col.Type {
			case columnbatch.TypeInt64, columnbatch.TypeDecimal:
				code := aggOpSumI64
				if pc.agg == aggMin || pc.agg == aggMax {
					code = aggOpMinMaxI64
				}
				dst = append(dst, columnarAggOp{code: code, aggIdx: ci, colSlot: slot, colType: col.Type, scale: col.Scale})
			case columnbatch.TypeFloat64:
				code := aggOpSumF64
				if pc.agg == aggMin || pc.agg == aggMax {
					code = aggOpMinMaxF64
				}
				dst = append(dst, columnarAggOp{code: code, aggIdx: ci, colSlot: slot, colType: col.Type})
			case columnbatch.TypeDynamic:
				return dst, false
			}
		}
	}
	return dst, true
}

func (g *columnarGroupTable) findInt64(v int64) int {
	if len(g.buckets) == 0 {
		return -1
	}
	h := columnbatch.MixHash64(0, uint64(v))
	mask := uint64(len(g.buckets) - 1)
	slot := h & mask
	for {
		idx := g.buckets[slot]
		if idx == 0 {
			return -1
		}
		e := &g.entries[idx-1]
		if e.hash == h && !g.keys[e.keyStart].isNull && g.keys[e.keyStart].i64 == v {
			return int(idx - 1)
		}
		slot = (slot + 1) & mask
	}
}

func (g *columnarGroupTable) findOrInsertInt64(v int64, colType columnbatch.ColType, scale int8, planCols []planColumn) int {
	h := columnbatch.MixHash64(0, uint64(v))
	slot, existing := g.probeBucket(h, func(e *columnarGroupEntry) bool {
		kv := &g.keys[e.keyStart]
		return !kv.isNull && kv.i64 == v
	})
	if existing >= 0 {
		return existing
	}
	keyStart := len(g.keys)
	g.keys = append(g.keys, columnarGroupKeyVal{typ: colType, scale: scale, i64: v})
	g.keyStrs = append(g.keyStrs, germanString{})
	return g.insertEntry(slot, h, keyStart, g.initAggStates(planCols))
}

const columnarHashNull uint64 = 0x243f6a8885a308d3

func hashEncodedKeyVal(seed uint64, kv columnarGroupKeyVal, raw []byte) (uint64, bool) {
	if kv.isNull {
		return columnbatch.MixHash64(seed, columnarHashNull), true
	}
	switch kv.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return columnbatch.MixHash64(seed, uint64(kv.i64)), true
	case columnbatch.TypeFloat64:
		return columnbatch.MixHash64(seed, canonicalJoinFloat64Bits(kv.f64)), true
	case columnbatch.TypeBool:
		if kv.bval {
			return columnbatch.MixHash64(seed, 2), true
		}
		return columnbatch.MixHash64(seed, 1), true
	case columnbatch.TypeBytes:
		return columnbatch.MixHash64(seed, columnbatch.CanonicalHash64(raw)), true
	default:
		return 0, false
	}
}

func (g *columnarGroupTable) matchEncodedKeyAt(pos int, kv columnarGroupKeyVal, raw []byte) bool {
	ek := &g.keys[pos]
	if ek.isNull != kv.isNull {
		return false
	}
	if kv.isNull {
		return true
	}
	if ek.typ != kv.typ {
		return false
	}
	if kv.typ == columnbatch.TypeBytes {
		return g.keyStrs[pos].EqualBytes(raw, g.arena)
	}
	return ek.equalScalar(&kv, false)
}

func (g *columnarGroupTable) appendEncodedKey(kv columnarGroupKeyVal, raw []byte) bool {
	arenaStart := len(g.arena)
	var gs germanString
	if !kv.isNull && kv.typ == columnbatch.TypeBytes {
		var ok bool
		gs, ok = makeGermanString(raw, &g.arena, 0)
		if !ok {
			g.arena = g.arena[:arenaStart]
			return false
		}
		kv.strLen = len(raw)
		if !gs.IsInline() {
			kv.strOff = int(gs.Offset())
		}
	}
	g.keys = append(g.keys, kv)
	g.keyStrs = append(g.keyStrs, gs)
	return true
}

// findOrInsertEncodedKey inserts or locates a single-column encoded group key
// using the exact same hash and equality semantics as HashColumn64/findOrInsert.
func (g *columnarGroupTable) findOrInsertEncodedKey(
	kv columnarGroupKeyVal,
	raw []byte,
	planCols []planColumn,
) (int, bool) {
	h, ok := hashEncodedKeyVal(0, kv, raw)
	if !ok {
		return -1, false
	}
	slot, existing := g.probeBucket(h, func(e *columnarGroupEntry) bool {
		return g.matchEncodedKeyAt(e.keyStart, kv, raw)
	})
	if existing >= 0 {
		return existing, true
	}
	keyStart := len(g.keys)
	if !g.appendEncodedKey(kv, raw) {
		return -1, false
	}
	return g.insertEntry(slot, h, keyStart, g.initAggStates(planCols)), true
}

// findOrInsertEncodedKey2 inserts or locates a two-column encoded group key
// using the exact same MixHash64 hash chain and equality semantics as
// findOrInsertColumnarGroup so multi-worker/cross-stripe merges stay exact.
func (g *columnarGroupTable) findOrInsertEncodedKey2(
	kv0, kv1 columnarGroupKeyVal,
	raw0, raw1 []byte,
	planCols []planColumn,
) (int, bool) {
	h, ok := hashEncodedKeyVal(0, kv0, raw0)
	if !ok {
		return -1, false
	}
	h, ok = hashEncodedKeyVal(h, kv1, raw1)
	if !ok {
		return -1, false
	}
	slot, existing := g.probeBucket(h, func(e *columnarGroupEntry) bool {
		return g.matchEncodedKeyAt(e.keyStart, kv0, raw0) && g.matchEncodedKeyAt(e.keyStart+1, kv1, raw1)
	})
	if existing >= 0 {
		return existing, true
	}
	keyStart := len(g.keys)
	arenaStart := len(g.arena)
	if !g.appendEncodedKey(kv0, raw0) {
		return -1, false
	}
	if !g.appendEncodedKey(kv1, raw1) {
		g.keys = g.keys[:keyStart]
		g.keyStrs = g.keyStrs[:keyStart]
		g.arena = g.arena[:arenaStart]
		return -1, false
	}
	return g.insertEntry(slot, h, keyStart, g.initAggStates(planCols)), true
}

func (a *columnarGroupKeyVal) equalScalar(b *columnarGroupKeyVal, checkScale bool) bool {
	switch a.typ {
	case columnbatch.TypeInt64, columnbatch.TypeDecimal:
		return a.i64 == b.i64 && (!checkScale || a.scale == b.scale)
	case columnbatch.TypeFloat64:
		return (math.IsNaN(a.f64) && math.IsNaN(b.f64)) || a.f64 == b.f64
	case columnbatch.TypeBool:
		return a.bval == b.bval
	default:
		return false
	}
}

func (g *columnarGroupTable) matchKeyVals(entry *columnarGroupEntry, srcKeys []columnarGroupKeyVal, srcKeyStrs []germanString, srcArena []byte) bool {
	for k := range srcKeys {
		a := &g.keys[entry.keyStart+k]
		b := &srcKeys[k]
		if a.isNull != b.isNull {
			return false
		}
		if a.isNull {
			continue
		}
		if a.typ != b.typ {
			return false
		}
		if a.typ == columnbatch.TypeBytes {
			if !g.keyStrs[entry.keyStart+k].Equal(srcKeyStrs[k], g.arena, srcArena) {
				return false
			}
		} else if !a.equalScalar(b, false) {
			return false
		}
	}
	return true
}

func (g *columnarGroupTable) mergeEntry(src *columnarGroupTable, se *columnarGroupEntry, numGroupCols int, planCols []planColumn) bool {
	numAggs := len(planCols)
	srcKeys := src.keys[se.keyStart : se.keyStart+numGroupCols]
	srcKeyStrs := src.keyStrs[se.keyStart : se.keyStart+numGroupCols]
	slot, foundIdx := g.probeBucket(se.hash, func(de *columnarGroupEntry) bool {
		return g.matchKeyVals(de, srcKeys, srcKeyStrs, src.arena)
	})
	if foundIdx >= 0 {
		dstAggs := g.aggs[g.entries[foundIdx].aggStart:]
		srcAggs := src.aggs[se.aggStart:]
		for ci := 0; ci < numAggs; ci++ {
			if planCols[ci].agg == aggNone {
				continue
			}
			if !dstAggs[ci].merge(&srcAggs[ci]) {
				return false
			}
		}
		return true
	}
	keyStart := len(g.keys)
	arenaStart := len(g.arena)
	for k := range srcKeys {
		kv := srcKeys[k]
		gs := srcKeyStrs[k]
		if !kv.isNull && kv.typ == columnbatch.TypeBytes && !gs.IsInline() {
			var ok bool
			gs, ok = makeGermanString(gs.ArenaBytes(src.arena), &g.arena, 0)
			if !ok {
				g.keys = g.keys[:keyStart]
				g.keyStrs = g.keyStrs[:keyStart]
				g.arena = g.arena[:arenaStart]
				return false
			}
			kv.strOff = int(gs.Offset())
		}
		g.keys = append(g.keys, kv)
		g.keyStrs = append(g.keyStrs, gs)
	}
	aggStart := len(g.aggs)
	g.aggs = append(g.aggs, src.aggs[se.aggStart:se.aggStart+numAggs]...)
	g.insertEntry(slot, se.hash, keyStart, aggStart)
	return true
}

func (g *columnarGroupTable) mergeFrom(src *columnarGroupTable, numGroupCols int, planCols []planColumn) bool {
	for ei := range src.entries {
		if !g.mergeEntry(src, &src.entries[ei], numGroupCols, planCols) {
			return false
		}
	}
	return true
}

func applyColumnarAggOps(aggs []columnarAggState, ops []columnarAggOp, b *columnbatch.Batch, row int) bool {
	for i := range ops {
		op := &ops[i]
		st := &aggs[op.aggIdx]
		switch op.code {
		case aggOpCountStar:
			st.count++
		case aggOpCountCol:
			if !b.Cols[op.colSlot].IsNull(row) {
				st.count++
			}
		case aggOpSumI64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = op.colType
			st.scale = op.scale
			if !st.addI64(col.I64[row]) {
				return false
			}
		case aggOpSumF64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = columnbatch.TypeFloat64
			if !st.addF64(col.F64[row]) {
				return false
			}
		case aggOpMinMaxI64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = op.colType
			st.scale = op.scale
			st.updateExtremeI64(col.I64[row])
		case aggOpMinMaxF64:
			col := &b.Cols[op.colSlot]
			if col.IsNull(row) {
				continue
			}
			st.colType = columnbatch.TypeFloat64
			st.updateExtremeF64(col.F64[row])
		}
	}
	return true
}

func (g *columnarGroupTable) mergeFromPartition(
	src *columnarGroupTable,
	numGroupCols int,
	planCols []planColumn,
	part int,
	partShift uint,
) bool {
	for ei := range src.entries {
		se := &src.entries[ei]
		if int(se.hash>>partShift) != part {
			continue
		}
		if !g.mergeEntry(src, se, numGroupCols, planCols) {
			return false
		}
	}
	return true
}
