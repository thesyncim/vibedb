package driver

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math"
	"slices"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

type vrs1AggAcc struct {
	count  int64
	sumI64 int64
	sumF64 float64
	minI64 int64
	maxI64 int64
	minF64 float64
	maxF64 float64
	minBol bool
	maxBol bool
	minOff uint32
	minLen uint32
	maxOff uint32
	maxLen uint32
	hasVal bool
}

type vrs1GroupKey struct {
	i64    int64
	f64    float64
	bol    bool
	tOff   uint32
	tLen   uint32
	isNull bool
}

type vrs1GroupSlot struct {
	hash     uint64
	groupIdx int32 // -1 empty
}

func vrs1HashInt64(v int64) uint64 {
	h := uint64(v) ^ 0x9e3779b97f4a7c15
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 30
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	if h == 0 {
		return 1
	}
	return h
}

func vrs1HashBytes(b []byte) uint64 {
	const prime uint64 = 0x9e3779b97f4a7c15
	h := uint64(len(b)) ^ 14695981039346656037
	for len(b) >= 8 {
		h ^= binary.LittleEndian.Uint64(b)
		h *= prime
		h ^= h >> 27
		b = b[8:]
	}
	if len(b) >= 4 {
		h ^= uint64(binary.LittleEndian.Uint32(b))
		h *= prime
		b = b[4:]
	}
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	h ^= h >> 31
	if h == 0 {
		return 1
	}
	return h
}

const vrs1DirectGroupCap = 1024

func vrs1GroupHash(key vrs1GroupKey, keyKind durable.TypedColumnKind, rawText []byte) uint64 {
	switch keyKind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		return vrs1HashInt64(key.i64)
	case durable.TypedColFloat64:
		return vrs1HashInt64(int64(math.Float64bits(key.f64)))
	case durable.TypedColText:
		return vrs1HashBytes(rawText)
	default:
		return 1
	}
}

func vrs1GroupKeyEqual(existing *vrs1GroupKey, key vrs1GroupKey, keyKind durable.TypedColumnKind, arena, rawText []byte) bool {
	switch keyKind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		return existing.i64 == key.i64
	case durable.TypedColFloat64:
		return existing.f64 == key.f64
	case durable.TypedColText:
		return int(existing.tLen) == len(rawText) && bytes.Equal(arena[existing.tOff:existing.tOff+existing.tLen], rawText)
	default:
		return false
	}
}

func vrs1ResetGroupSlots(slots []vrs1GroupSlot) uint64 {
	for i := range slots {
		slots[i].hash = 0
		slots[i].groupIdx = -1
	}
	return uint64(len(slots) - 1)
}

func vrs1RehashGroupSlots(slots []vrs1GroupSlot, keys []vrs1GroupKey, arena []byte, keyKind durable.TypedColumnKind) uint64 {
	mask := vrs1ResetGroupSlots(slots)
	for gi := range keys {
		k := &keys[gi]
		if k.isNull {
			continue
		}
		var raw []byte
		if keyKind == durable.TypedColText {
			raw = arena[k.tOff : k.tOff+k.tLen]
		}
		h := vrs1GroupHash(*k, keyKind, raw)
		pos := h & mask
		for slots[pos].hash != 0 {
			pos = (pos + 1) & mask
		}
		slots[pos] = vrs1GroupSlot{hash: h, groupIdx: int32(gi)}
	}
	return mask
}

func vrs1CanonicalFloat64(v float64) (float64, bool) {
	if math.IsNaN(v) {
		return 0, false
	}
	if v == 0 {
		return 0, true // canonicalize -0.0 -> +0.0
	}
	return v, true
}

func (r *vrs1Rows) resetGroupTable(needHash bool) {
	r.numGroups = 0
	r.hasNullGroup = false
	r.nullGroupIdx = -1
	r.boolGroupIdx = [2]int{-1, -1}
	r.groupKeys = r.groupKeys[:0]
	r.groupTextArena = r.groupTextArena[:0]
	r.groupAggs = r.groupAggs[:0]
	r.groupOrder = r.groupOrder[:0]
	if !needHash {
		return
	}
	if len(r.groupSlots) == 0 {
		r.groupSlots = make([]vrs1GroupSlot, vrs1MaxGroupInitSlots)
	}
	r.groupMask = vrs1ResetGroupSlots(r.groupSlots)
}

func (r *vrs1Rows) prepareDirectGroupTable() ([]int32, []uint32, []int64, []int64, uint32) {
	if len(r.groupDirectIdx) < vrs1DirectGroupCap {
		r.groupDirectIdx = make([]int32, vrs1DirectGroupCap)
		r.groupDirectGen = make([]uint32, vrs1DirectGroupCap)
		r.groupDirectSum = make([]int64, vrs1DirectGroupCap)
		r.groupDirectCnt = make([]int64, vrs1DirectGroupCap)
		r.groupDirectCur = 0
	}
	r.groupDirectCur++
	if r.groupDirectCur == 0 {
		clear(r.groupDirectGen)
		r.groupDirectCur = 1
	}
	return r.groupDirectIdx, r.groupDirectGen, r.groupDirectSum, r.groupDirectCnt, r.groupDirectCur
}

// backfillGroupSlots populates r.groupSlots from r.groupKeys so the generic
// hash-table loop can seamlessly continue after a direct-array key misses
// [0, vrs1DirectGroupCap).
func (r *vrs1Rows) backfillGroupSlots(keyKind durable.TypedColumnKind) {
	need := max(vrs1MaxGroupInitSlots, 1)
	for need < (r.numGroups+1)*2 {
		need *= 2
	}
	if len(r.groupSlots) < need {
		r.groupSlots = make([]vrs1GroupSlot, need)
	}
	r.groupMask = vrs1RehashGroupSlots(r.groupSlots, r.groupKeys, r.groupTextArena, keyKind)
}

// execAggInt64GroupFast evaluates unfiltered non-null int64/timestamp GROUP BY
// with non-null int64 COUNT/SUM/AVG aggregates using a generation-stamped
// direct-index table for keys in [0, vrs1DirectGroupCap).
// Returns (resumeRow, handled, err). If handled is false, the caller resumes
// the generic loop starting at resumeRow with r.groupSlots already backfilled.
func (r *vrs1Rows) execAggInt64GroupFast(plan vrs1QueryPlan, lo, hi int) (int, bool, error) {
	gCol := &r.workCols[r.aggGroupCol]
	if len(gCol.nulls) != 0 {
		return lo, false, nil
	}
	nAgg := len(plan.aggOutputs)
	singleValSlot := -1
	sameValCol := true
	for i, ao := range plan.aggOutputs {
		if ao.agg == sqlast.AggNone {
			continue
		}
		if ao.agg == sqlast.AggCount && ao.col < 0 {
			continue
		}
		if ao.agg != sqlast.AggCount && ao.agg != sqlast.AggSum && ao.agg != sqlast.AggAvg {
			return lo, false, nil
		}
		if ao.colKind != durable.TypedColInt64 && ao.colKind != durable.TypedColTimestamp {
			return lo, false, nil
		}
		slot := r.aggWorkIdx[i]
		if len(r.workCols[slot].nulls) != 0 {
			return lo, false, nil
		}
		if ao.agg == sqlast.AggSum || ao.agg == sqlast.AggAvg {
			if singleValSlot < 0 {
				singleValSlot = slot
			} else if singleValSlot != slot {
				sameValCol = false
			}
		}
	}

	gInts := gCol.ints
	directIdx, directGen, directSum, directCnt, gen := r.prepareDirectGroupTable()

	// Ultra-fast single-value-column path: 1 direct sum + 1 direct count per row,
	// flushing into r.groupAggs once per distinct group at loop exit (or backfill).
	if sameValCol && singleValSlot >= 0 {
		vInts := r.workCols[singleValSlot].ints
		if len(gInts) < hi || len(vInts) < hi {
			return lo, false, nil
		}
		for row := lo; row < hi; row++ {
			k := gInts[row]
			if uint64(k) >= vrs1DirectGroupCap {
				r.flushDirectGroups(plan.aggOutputs, nAgg, directSum, directCnt)
				r.backfillGroupSlots(plan.groupKind)
				return row, false, nil
			}
			if directGen[k] != gen {
				gi := r.allocGroup(vrs1GroupKey{i64: k})
				directIdx[k] = int32(gi)
				directGen[k] = gen
				directSum[k] = 0
				directCnt[k] = 0
			}
			next, ok := vrs1SafeAddI64(directSum[k], vInts[row])
			if !ok {
				return row, true, durable.ErrTableVRS1Schema
			}
			directSum[k] = next
			directCnt[k]++
		}
		r.flushDirectGroups(plan.aggOutputs, nAgg, directSum, directCnt)
		return hi, true, nil
	}

	for row := lo; row < hi; row++ {
		k := gInts[row]
		if uint64(k) >= vrs1DirectGroupCap {
			r.backfillGroupSlots(plan.groupKind)
			return row, false, nil
		}
		var gi int
		if directGen[k] == gen {
			gi = int(directIdx[k])
		} else {
			gi = r.allocGroup(vrs1GroupKey{i64: k})
			directIdx[k] = int32(gi)
			directGen[k] = gen
		}
		base := gi * nAgg
		aggs := r.groupAggs[base : base+nAgg]
		for ai := range nAgg {
			ao := plan.aggOutputs[ai]
			if ao.agg == sqlast.AggNone {
				continue
			}
			acc := &aggs[ai]
			acc.count++
			if ao.agg == sqlast.AggCount {
				continue
			}
			next, ok := vrs1SafeAddI64(acc.sumI64, r.workCols[r.aggWorkIdx[ai]].ints[row])
			if !ok {
				return row, true, durable.ErrTableVRS1Schema
			}
			acc.sumI64 = next
			acc.hasVal = true
		}
	}
	return hi, true, nil
}

func (r *vrs1Rows) flushDirectGroups(outputs []vrs1AggOutput, nAgg int, directSum, directCnt []int64) {
	for gi := range r.numGroups {
		k := r.groupKeys[gi].i64
		s, c := directSum[k], directCnt[k]
		base := gi * nAgg
		for ai := range nAgg {
			agg := outputs[ai].agg
			if agg == sqlast.AggNone {
				continue
			}
			acc := &r.groupAggs[base+ai]
			acc.count = c
			if agg == sqlast.AggSum || agg == sqlast.AggAvg {
				acc.sumI64 = s
				acc.hasVal = true
			}
		}
	}
}

func (r *vrs1Rows) growGroupTable(keyKind durable.TypedColumnKind) {
	newCap := max(len(r.groupSlots)*2, vrs1MaxGroupInitSlots)
	r.groupSlots = make([]vrs1GroupSlot, newCap)
	r.groupMask = vrs1RehashGroupSlots(r.groupSlots, r.groupKeys, r.groupTextArena, keyKind)
}

func (r *vrs1Rows) ensureGroup(key vrs1GroupKey, keyKind durable.TypedColumnKind, rawText []byte) int {
	if key.isNull {
		if r.hasNullGroup {
			return r.nullGroupIdx
		}
		gi := r.allocGroup(key)
		r.hasNullGroup, r.nullGroupIdx = true, gi
		return gi
	}
	if keyKind == durable.TypedColBool {
		idx := 0
		if key.bol {
			idx = 1
		}
		if r.boolGroupIdx[idx] >= 0 {
			return r.boolGroupIdx[idx]
		}
		gi := r.allocGroup(key)
		r.boolGroupIdx[idx] = gi
		return gi
	}
	if (r.numGroups+1)*2 > len(r.groupSlots) {
		r.growGroupTable(keyKind)
	}
	h := vrs1GroupHash(key, keyKind, rawText)
	pos := h & r.groupMask
	for {
		slot := r.groupSlots[pos]
		if slot.hash == 0 {
			if keyKind == durable.TypedColText {
				key.tOff = uint32(len(r.groupTextArena))
				key.tLen = uint32(len(rawText))
				r.groupTextArena = append(r.groupTextArena, rawText...)
			}
			gi := r.allocGroup(key)
			r.groupSlots[pos] = vrs1GroupSlot{hash: h, groupIdx: int32(gi)}
			return gi
		}
		if slot.hash == h && vrs1GroupKeyEqual(&r.groupKeys[slot.groupIdx], key, keyKind, r.groupTextArena, rawText) {
			return int(slot.groupIdx)
		}
		pos = (pos + 1) & r.groupMask
	}
}

func (r *vrs1Rows) allocGroup(key vrs1GroupKey) int {
	gi := r.numGroups
	r.numGroups++
	r.groupKeys = append(r.groupKeys, key)
	start := len(r.groupAggs)
	need := start + r.numAggOutputs
	if cap(r.groupAggs) < need {
		next := make([]vrs1AggAcc, need, max(need*2, 64))
		copy(next, r.groupAggs)
		r.groupAggs = next
	} else {
		r.groupAggs = r.groupAggs[:need]
		clear(r.groupAggs[start:need])
	}
	return gi
}

func (r *vrs1Rows) execAgg(vc *stmtVRS1Cache, idx *durable.TableVRS1Index, delta *durable.VRS1DeltaOverlay, plan vrs1QueryPlan, preds []vrs1BoundPred, alwaysNone bool, limit int64) error {
	r.isAgg = true
	r.numAggOutputs = len(plan.aggOutputs)
	r.resetGroupTable(plan.hasGroupBy && plan.groupKind != durable.TypedColBool)

	if alwaysNone || (plan.hasLimit && limit == 0) {
		if !plan.hasGroupBy && !(plan.hasLimit && limit == 0) {
			r.allocGroup(vrs1GroupKey{})
			r.groupOrder = append(r.groupOrder, 0)
			r.cur, r.end = 0, 1
			return nil
		}
		r.cur, r.end = 0, 0
		return nil
	}

	lo, hi, err := narrowPKRange(idx, preds)
	if err != nil {
		return err
	}
	activePreds := 0
	for i := range preds {
		if preds[i].skip {
			continue
		}
		activePreds++
	}

	// Fast native exprjit path for ungrouped aggregates and single-column int64
	// GROUP BY SUM/COUNT/AVG (handles bounded delta overlays in O(D)).
	if handled, jErr := r.tryExecVRS1AggJIT(vc, idx, delta, plan, preds, activePreds, lo, hi, limit); jErr != nil {
		return jErr
	} else if handled {
		return nil
	}

	for i := range preds {
		if preds[i].skip {
			continue
		}
		slot, err := r.loadCachedOrWorkCol(vc, idx, preds[i].col, preds[i].kind)
		if err != nil {
			return err
		}
		preds[i].bufIdx = slot
	}

	// Load needed aggregate / group columns from immutable fact cache.
	if cap(r.aggWorkIdx) < len(plan.aggOutputs) {
		r.aggWorkIdx = make([]int, len(plan.aggOutputs))
	} else {
		r.aggWorkIdx = r.aggWorkIdx[:len(plan.aggOutputs)]
	}
	r.aggGroupCol = -1
	if plan.hasGroupBy {
		slot, err := r.loadCachedOrWorkCol(vc, idx, plan.groupCol, plan.groupKind)
		if err != nil {
			return err
		}
		r.aggGroupCol = slot
	}
	for i, ao := range plan.aggOutputs {
		if ao.agg == sqlast.AggNone || ao.col < 0 {
			r.aggWorkIdx[i] = -1
			continue
		}
		slot, err := r.loadCachedOrWorkCol(vc, idx, ao.col, ao.colKind)
		if err != nil {
			return err
		}
		r.aggWorkIdx[i] = slot
	}

	// Ungrouped aggregate initializes exactly 1 group even if 0 rows match.
	if !plan.hasGroupBy {
		r.allocGroup(vrs1GroupKey{})
	}

	startRow := lo
	if delta == nil && activePreds == 0 && plan.hasGroupBy && (plan.groupKind == durable.TypedColInt64 || plan.groupKind == durable.TypedColTimestamp) {
		nextRow, handled, ferr := r.execAggInt64GroupFast(plan, lo, hi)
		if ferr != nil {
			return ferr
		}
		if handled {
			startRow = hi
		} else {
			startRow = nextRow
		}
	}

	for row := startRow; row < hi; row++ {
		if delta.BaseDead(row) {
			continue
		}
		if activePreds > 0 && !r.rowMatches(preds, row) {
			continue
		}
		gi := 0
		if plan.hasGroupBy {
			cb := &r.workCols[r.aggGroupCol]
			isNull := len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0
			var key vrs1GroupKey
			var rawGroupText []byte
			if isNull {
				key.isNull = true
			} else {
				switch plan.groupKind {
				case durable.TypedColInt64, durable.TypedColTimestamp:
					key.i64 = cb.ints[row]
				case durable.TypedColFloat64:
					v, ok := vrs1CanonicalFloat64(cb.floats[row])
					if !ok {
						return durable.ErrTableVRS1Schema
					}
					key.f64 = v
				case durable.TypedColBool:
					key.bol = cb.bools[row]
				case durable.TypedColText:
					rawGroupText = cb.tSpans[row]
				}
			}
			gi = r.ensureGroup(key, plan.groupKind, rawGroupText)
		}

		base := gi * r.numAggOutputs
		for ai, ao := range plan.aggOutputs {
			if ao.agg == sqlast.AggNone {
				continue
			}
			acc := &r.groupAggs[base+ai]
			if ao.agg == sqlast.AggCount && ao.col < 0 {
				acc.count++
				continue
			}
			cb := &r.workCols[r.aggWorkIdx[ai]]
			if !foldVRS1AggRow(acc, ao.agg, ao.colKind, cb, row, &r.groupTextArena) {
				return durable.ErrTableVRS1Schema // overflow -> exact JSON fallback
			}
		}
	}

	// Fold any live delta-overlay rows (updates + inserts).
	if delta != nil {
		if err := r.foldDeltaAggRows(idx, delta, plan, preds, activePreds, lo, hi); err != nil {
			return err
		}
	}

	r.finishAggOrder(plan, limit)
	return nil
}

func (r *vrs1Rows) finishAggOrder(plan vrs1QueryPlan, limit int64) {
	// Build output group order.
	ord := r.groupOrder[:0]
	for g := range r.numGroups {
		ord = append(ord, g)
	}
	if plan.hasOrder && len(ord) > 1 {
		outOrd := plan.orderOutputOrd
		ao := plan.aggOutputs[outOrd]
		slices.SortFunc(ord, func(ga, gb int) int {
			c := r.compareGroupOutput(ga, gb, outOrd, ao, plan.groupKind)
			if c == 0 {
				return cmp.Compare(ga, gb)
			}
			return c
		})
	}
	if plan.hasLimit && limit >= 0 && int64(len(ord)) > limit {
		ord = ord[:int(limit)]
	}
	r.groupOrder = ord
	r.cur, r.end = 0, len(ord)
}

func (r *vrs1Rows) compareGroupOutput(ga, gb, outOrd int, ao vrs1AggOutput, groupKind durable.TypedColumnKind) int {
	return compareVRS1AggEntry(
		ga, gb, outOrd, ao.agg, ao.colKind, groupKind,
		r.groupKeys, r.groupTextArena, r.groupAggs, r.groupTextArena,
		r.numAggOutputs, r.plan.orderDesc, r.plan.orderNullsFirst,
	)
}
