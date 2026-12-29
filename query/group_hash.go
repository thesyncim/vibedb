package query

import (
	"cmp"
	"hash/maphash"
	"math/bits"
	"slices"
)

// heapIntGroupSlot is one probe entry in the single-column int64 GROUP BY hash
// table. Pointer-free (16 bytes) so its backing slice lives in GC noscan spans
// and resets in O(1) via generation bump.
type heapIntGroupSlot struct {
	key int64
	gid int32
	gen uint32
}

// heapHashGroupSlot is one probe entry in the single-column string and
// multi-column int64 GROUP BY hash tables. Pointer-free (16 bytes), O(1)
// generation-stamped reset, verifying equality directly against gs.scalars
// without encoding keys into canonical decimal ASCII or copying into KeyInterner.
type heapHashGroupSlot struct {
	hash uint64
	gid  int32
	gen  uint32
}

func (gs *groupedScratch) ensureSeed() {
	if !gs.seeded {
		gs.seed = maphash.MakeSeed()
		gs.intSeed = maphash.Comparable(gs.seed, uint64(0x9e3779b97f4a7c15))
		gs.seeded = true
	}
}

func mixGroupInt64(seed uint64, v int64) uint64 {
	hi, lo := bits.Mul64(uint64(v)^seed, 0xe7037ed1a0b428db)
	return hi ^ lo
}

func mixMultiInt64(seed uint64, nullMask uint8, vals []int64) uint64 {
	h := seed ^ (uint64(nullMask) * 0x9e3779b97f4a7c15)
	for _, v := range vals {
		hi, lo := bits.Mul64(uint64(v)^h, 0x9ddfea08eb382d69)
		h = hi ^ lo
	}
	return h
}

func nextGroupTableCap(hint int) int {
	n := 64
	for n < hint {
		n <<= 1
	}
	return n
}

func (gs *groupedScratch) resetIntTable(hint int) {
	gs.ensureSeed()
	if len(gs.intSlots) == 0 {
		gs.intSlots = make([]heapIntGroupSlot, nextGroupTableCap(hint))
		gs.intGen = 1
		return
	}
	gs.intGen++
	if gs.intGen == 0 {
		clear(gs.intSlots)
		gs.intGen = 1
	}
}

func (gs *groupedScratch) growIntTable() {
	newCap := len(gs.intSlots) * 2
	if newCap < 64 {
		newCap = 64
	}
	oldSlots := gs.intSlots
	oldGen := gs.intGen
	newSlots := make([]heapIntGroupSlot, newCap)
	const newGen = uint32(1)
	mask := uint64(newCap - 1)
	seed := gs.intSeed
	for _, s := range oldSlots {
		if s.gen != oldGen {
			continue
		}
		pos := mixGroupInt64(seed, s.key) & mask
		for newSlots[pos].gen == newGen {
			pos = (pos + 1) & mask
		}
		newSlots[pos] = heapIntGroupSlot{key: s.key, gid: s.gid, gen: newGen}
	}
	gs.intSlots = newSlots
	gs.intGen = newGen
}

func (gs *groupedScratch) resetHashTable(hint int) {
	gs.ensureSeed()
	if len(gs.hashSlots) == 0 {
		gs.hashSlots = make([]heapHashGroupSlot, nextGroupTableCap(hint))
		gs.hashGen = 1
		return
	}
	gs.hashGen++
	if gs.hashGen == 0 {
		clear(gs.hashSlots)
		gs.hashGen = 1
	}
}

func (gs *groupedScratch) growHashTable() {
	newCap := len(gs.hashSlots) * 2
	if newCap < 64 {
		newCap = 64
	}
	oldSlots := gs.hashSlots
	oldGen := gs.hashGen
	newSlots := make([]heapHashGroupSlot, newCap)
	const newGen = uint32(1)
	mask := uint64(newCap - 1)
	for _, s := range oldSlots {
		if s.gen != oldGen {
			continue
		}
		pos := s.hash & mask
		for newSlots[pos].gen == newGen {
			pos = (pos + 1) & mask
		}
		newSlots[pos] = heapHashGroupSlot{hash: s.hash, gid: s.gid, gen: newGen}
	}
	gs.hashSlots = newSlots
	gs.hashGen = newGen
}

func (p *plan) runGroupedMode(
	dst *Result,
	ctx *execCtx,
	selected []int,
	dense bool,
	w *Workspace,
) error {
	rowCount := len(selected)
	if dense {
		rowCount = ctx.rows
	}
	if err := w.activeHeapWorkBudget().admitGroups(p, rowCount); err != nil {
		return err
	}
	gs := w.groupedScratch()
	scalarStride := len(p.groupCols)
	accStride := len(p.columns)
	prevScalars := len(gs.scalars)
	prevAccs := len(gs.accs)

	if rowCount == 0 {
		gs.clearTail(0, prevScalars, 0, prevAccs)
		w.groups = w.groups[:0]
		return dst.prepare(p, 0)
	}

	if cap(gs.scalars) == 0 {
		initGroups := min(rowCount, 128)
		gs.scalars = make([]scalar, 0, initGroups*scalarStride)
		gs.accs = make([]aggAcc, 0, initGroups*accStride)
	}
	groupCount := 0
	var err error
	switch {
	case scalarStride == 1:
		groupCount, err = p.groupSingleColumn(ctx, selected, dense, rowCount, gs, accStride, w)
	case scalarStride >= 2 && scalarStride <= 4:
		groupCount, err = p.groupMultiInt64OrGeneral(ctx, selected, dense, rowCount, gs, scalarStride, accStride, w)
	default:
		groupCount, err = p.groupGeneralFrom(ctx, selected, dense, rowCount, 0, 0, gs, scalarStride, accStride, w)
	}
	if err != nil {
		gs.clearTail(groupCount*scalarStride, prevScalars, groupCount*accStride, prevAccs)
		w.groups = resize(w.groups, groupCount)
		return err
	}

	// Groups beyond this run's count keep their scalars from the previous run,
	// and those scalars carry raw bytes and strings borrowed from that run's
	// documents. Clearing the tail releases those references while preserving
	// the warmed flat slabs.
	gs.clearTail(groupCount*scalarStride, prevScalars, groupCount*accStride, prevAccs)
	w.groups = resize(w.groups, groupCount)
	w.groupOrder = resize(w.groupOrder[:0], groupCount)
	for i := range w.groupOrder {
		w.groupOrder[i] = i
	}
	if len(p.order) != 0 {
		if p.hasLimit && p.limit < groupCount {
			var topErr error
			w.groupOrder, topErr = topNFuncCancelable(w.groupOrder, p.limit, w.cancel, func(a, b int) int {
				if c := p.compareGroups(
					gs.scalars[a*scalarStride:(a+1)*scalarStride],
					gs.scalars[b*scalarStride:(b+1)*scalarStride],
				); c != 0 {
					return c
				}
				return cmp.Compare(a, b)
			})
			if topErr != nil {
				return topErr
			}
		} else {
			if err := w.cancel.err(); err != nil {
				return err
			}
			slices.SortStableFunc(w.groupOrder, func(a, b int) int {
				return p.compareGroups(
					gs.scalars[a*scalarStride:(a+1)*scalarStride],
					gs.scalars[b*scalarStride:(b+1)*scalarStride],
				)
			})
			if err := w.cancel.err(); err != nil {
				return err
			}
		}
	}
	if p.hasLimit && len(w.groupOrder) > p.limit {
		w.groupOrder = w.groupOrder[:p.limit]
	}
	if err := dst.prepare(p, len(w.groupOrder)); err != nil {
		return err
	}
	for row, id := range w.groupOrder {
		if err := w.cancel.checkpoint(row); err != nil {
			return err
		}
		accs := gs.accs[id*accStride : (id+1)*accStride]
		scalars := gs.scalars[id*scalarStride : (id+1)*scalarStride]
		if err := p.fillAggregateCells(dst, row, accs, scalars, w); err != nil {
			return err
		}
	}
	return nil
}

// seedInternerFromGroups registers groups [0, groupCount) collected by a
// specialized fast lane into w.interner so heterogeneous columns can bail out
// seamlessly to the general canonical-key path without duplicating groups.
func (p *plan) seedInternerFromGroups(
	gs *groupedScratch,
	groupCount, scalarStride int,
	admitKeys bool,
	w *Workspace,
) error {
	budget := w.activeHeapWorkBudget()
	for gid := 0; gid < groupCount; gid++ {
		if err := w.cancel.checkpoint(gid); err != nil {
			return err
		}
		scalars := gs.scalars[gid*scalarStride : (gid+1)*scalarStride]
		var upper int64
		for i := range scalars {
			if p.groupOrder(i) != semanticDefault {
				upper = saturatedBytes(upper, semanticGroupKeyBytes(p.groupOrder(i), scalars[i]))
			} else {
				upper = saturatedBytes(upper, scalarGroupKeyUpperBound(scalars[i]))
			}
		}
		if budget.canAdmitGroupKeyScratch(upper) {
			kb := w.groupKey[:0]
			for i := range scalars {
				if sem := p.groupOrder(i); sem != semanticDefault {
					kb = appendSemanticGroupKey(kb, sem, scalars[i])
				} else {
					kb = appendGroupKey(kb, scalars[i])
				}
			}
			w.groupKey = kb
			if err := budget.admitGroupKeyScratch(int64(len(kb))); err != nil {
				return err
			}
		} else {
			var exact int64
			for i := range scalars {
				if sem := p.groupOrder(i); sem != semanticDefault {
					exact = saturatedBytes(exact, semanticGroupKeyBytes(sem, scalars[i]))
				} else {
					exact = saturatedBytes(exact, scalarGroupKeyBytes(scalars[i]))
				}
			}
			if err := budget.admitGroupKeyScratch(exact); err != nil {
				return err
			}
			kb := w.groupKey[:0]
			for i := range scalars {
				if sem := p.groupOrder(i); sem != semanticDefault {
					kb = appendSemanticGroupKey(kb, sem, scalars[i])
				} else {
					kb = appendGroupKey(kb, scalars[i])
				}
			}
			w.groupKey = kb
		}
		if admitKeys {
			if err := budget.admitGroupKey(len(w.groupKey)); err != nil {
				return err
			}
		}
		w.interner.Intern(w.groupKey)
	}
	return nil
}

func (gs *groupedScratch) allocGroup(groupCount, scalarStride, accStride int) int {
	nextCount := groupCount + 1
	gs.scalars = resize(gs.scalars, nextCount*scalarStride)
	gs.accs = resize(gs.accs, nextCount*accStride)
	resetAggs(gs.accs[groupCount*accStride : nextCount*accStride])
	return nextCount
}

func (gs *groupedScratch) ensureNullGroup(val scalar, groupCount, accStride int, nullGID *int32) (int, int) {
	if *nullGID >= 0 {
		return int(*nullGID), groupCount
	}
	gid := groupCount
	*nullGID = int32(gid)
	nextCount := gs.allocGroup(groupCount, 1, accStride)
	gs.scalars[gid] = val
	return gid, nextCount
}

func (gs *groupedScratch) insertHashSlot(h uint64, gid int) ([]heapHashGroupSlot, uint64, uint32, int) {
	gs.growHashTable()
	slots := gs.hashSlots
	mask := uint64(len(slots) - 1)
	gen := gs.hashGen
	pos := h & mask
	for slots[pos].gen == gen {
		pos = (pos + 1) & mask
	}
	slots[pos] = heapHashGroupSlot{hash: h, gid: int32(gid), gen: gen}
	return slots, mask, gen, len(slots) * 7 / 10
}

func (p *plan) groupSingleColumn(
	ctx *execCtx,
	selected []int,
	dense bool,
	rowCount int,
	gs *groupedScratch,
	accStride int,
	w *Workspace,
) (int, error) {
	col := ctx.values[p.groupCols[0]]
	groupCount := 0
	nullGID := int32(-1)
	cancel := w.cancel
	budget := &w.aggregateBudget

	// Consume leading NULLs before dispatching to the specialized non-null lane.
	start := 0
	for start < rowCount {
		if err := cancel.checkpoint(start); err != nil {
			return groupCount, err
		}
		row := start
		if !dense {
			row = selected[start]
		}
		val := &col[row]
		if val.kind != kindNull {
			break
		}
		var gid int
		gid, groupCount = gs.ensureNullGroup(*val, groupCount, accStride, &nullGID)
		if err := p.accumulate(gs.accs[gid*accStride:(gid+1)*accStride], ctx, row, budget); err != nil {
			return groupCount, err
		}
		start++
	}
	if start == rowCount {
		return groupCount, nil
	}

	firstRow := start
	if !dense {
		firstRow = selected[start]
	}
	firstVal := col[firstRow]
	if len(p.groupOrders) == 0 {
		if firstVal.kind == kindNumber && firstVal.isInt {
			return p.groupSingleInt64(ctx, col, selected, dense, rowCount, start, groupCount, nullGID, gs, accStride, w)
		}
		if firstVal.kind == kindString {
			return p.groupSingleString(ctx, col, selected, dense, rowCount, start, groupCount, nullGID, gs, accStride, w)
		}
	}
	if groupCount > 0 {
		if err := p.seedInternerFromGroups(gs, groupCount, 1, true, w); err != nil {
			return groupCount, err
		}
	}
	return p.groupGeneralFrom(ctx, selected, dense, rowCount, start, groupCount, gs, 1, accStride, w)
}

func (p *plan) groupSingleInt64(
	ctx *execCtx,
	col []scalar,
	selected []int,
	dense bool,
	rowCount, start, groupCount int,
	nullGID int32,
	gs *groupedScratch,
	accStride int,
	w *Workspace,
) (int, error) {
	gs.resetIntTable(min(rowCount, 256))
	slots := gs.intSlots
	mask := uint64(len(slots) - 1)
	gen := gs.intGen
	seed := gs.intSeed
	limit := len(slots) * 7 / 10
	cancel := w.cancel
	aggBudget := &w.aggregateBudget

	for at := start; at < rowCount; at++ {
		if cancel != nil {
			if err := cancel.checkpoint(at); err != nil {
				return groupCount, err
			}
		}
		row := at
		if !dense {
			row = selected[at]
		}
		val := &col[row]
		var gid int
		if val.kind == kindNull {
			gid, groupCount = gs.ensureNullGroup(*val, groupCount, accStride, &nullGID)
		} else if val.kind == kindNumber && val.isInt {
			key := val.ival
			pos := mixGroupInt64(seed, key) & mask
			for {
				s := &slots[pos]
				if s.gen != gen {
					if groupCount >= limit {
						gs.growIntTable()
						slots = gs.intSlots
						mask = uint64(len(slots) - 1)
						gen = gs.intGen
						limit = len(slots) * 7 / 10
						pos = mixGroupInt64(seed, key) & mask
						for slots[pos].gen == gen {
							pos = (pos + 1) & mask
						}
						s = &slots[pos]
					}
					gid = groupCount
					*s = heapIntGroupSlot{key: key, gid: int32(gid), gen: gen}
					groupCount = gs.allocGroup(groupCount, 1, accStride)
					gs.scalars[gid] = *val
					break
				}
				if s.key == key {
					gid = int(s.gid)
					break
				}
				pos = (pos + 1) & mask
			}
		} else {
			if err := p.seedInternerFromGroups(gs, groupCount, 1, true, w); err != nil {
				return groupCount, err
			}
			return p.groupGeneralFrom(ctx, selected, dense, rowCount, at, groupCount, gs, 1, accStride, w)
		}
		accs := gs.accs[gid*accStride : (gid+1)*accStride]
		if err := p.accumulate(accs, ctx, row, aggBudget); err != nil {
			return groupCount, err
		}
	}
	return groupCount, nil
}

func (p *plan) groupSingleString(
	ctx *execCtx,
	col []scalar,
	selected []int,
	dense bool,
	rowCount, start, groupCount int,
	nullGID int32,
	gs *groupedScratch,
	accStride int,
	w *Workspace,
) (int, error) {
	gs.resetHashTable(min(rowCount, 256))
	slots := gs.hashSlots
	mask := uint64(len(slots) - 1)
	gen := gs.hashGen
	seed := gs.seed
	limit := len(slots) * 7 / 10
	cancel := w.cancel
	workBudget := w.activeHeapWorkBudget()
	aggBudget := &w.aggregateBudget

	for at := start; at < rowCount; at++ {
		if cancel != nil {
			if err := cancel.checkpoint(at); err != nil {
				return groupCount, err
			}
		}
		row := at
		if !dense {
			row = selected[at]
		}
		val := &col[row]
		var gid int
		if val.kind == kindNull {
			gid, groupCount = gs.ensureNullGroup(*val, groupCount, accStride, &nullGID)
		} else if val.kind == kindString {
			sval := val.sval
			h := maphash.String(seed, sval)
			pos := h & mask
			for {
				s := &slots[pos]
				if s.gen != gen {
					if err := workBudget.admitGroupKey(len(sval)); err != nil {
						return groupCount, err
					}
					gid = groupCount
					if groupCount >= limit {
						slots, mask, gen, limit = gs.insertHashSlot(h, gid)
					} else {
						*s = heapHashGroupSlot{hash: h, gid: int32(gid), gen: gen}
					}
					groupCount = gs.allocGroup(groupCount, 1, accStride)
					gs.scalars[gid] = *val
					break
				}
				if s.hash == h && gs.scalars[s.gid].sval == sval {
					gid = int(s.gid)
					break
				}
				pos = (pos + 1) & mask
			}
		} else {
			if err := p.seedInternerFromGroups(gs, groupCount, 1, false, w); err != nil {
				return groupCount, err
			}
			return p.groupGeneralFrom(ctx, selected, dense, rowCount, at, groupCount, gs, 1, accStride, w)
		}
		accs := gs.accs[gid*accStride : (gid+1)*accStride]
		if err := p.accumulate(accs, ctx, row, aggBudget); err != nil {
			return groupCount, err
		}
	}
	return groupCount, nil
}

func (p *plan) groupMultiInt64OrGeneral(
	ctx *execCtx,
	selected []int,
	dense bool,
	rowCount int,
	gs *groupedScratch,
	scalarStride, accStride int,
	w *Workspace,
) (int, error) {
	if len(p.groupOrders) != 0 {
		return p.groupGeneralFrom(ctx, selected, dense, rowCount, 0, 0, gs, scalarStride, accStride, w)
	}
	var cols [4][]scalar
	for j := 0; j < scalarStride; j++ {
		cols[j] = ctx.values[p.groupCols[j]]
	}
	firstRow := 0
	if !dense {
		firstRow = selected[0]
	}
	for j := 0; j < scalarStride; j++ {
		v := cols[j][firstRow]
		if v.kind != kindNull && !(v.kind == kindNumber && v.isInt) {
			return p.groupGeneralFrom(ctx, selected, dense, rowCount, 0, 0, gs, scalarStride, accStride, w)
		}
	}

	gs.resetHashTable(min(rowCount, 256))
	slots := gs.hashSlots
	mask := uint64(len(slots) - 1)
	gen := gs.hashGen
	seed := gs.intSeed
	limit := len(slots) * 7 / 10
	cancel := w.cancel
	aggBudget := &w.aggregateBudget
	groupCount := 0

	var vals [4]int64
	for at := 0; at < rowCount; at++ {
		if cancel != nil {
			if err := cancel.checkpoint(at); err != nil {
				return groupCount, err
			}
		}
		row := at
		if !dense {
			row = selected[at]
		}
		var nullMask uint8
		okInt := true
		for j := 0; j < scalarStride; j++ {
			v := &cols[j][row]
			if v.kind == kindNumber && v.isInt {
				vals[j] = v.ival
			} else if v.kind == kindNull {
				vals[j] = 0
				nullMask |= 1 << uint(j)
			} else {
				okInt = false
				break
			}
		}
		if !okInt {
			if err := p.seedInternerFromGroups(gs, groupCount, scalarStride, true, w); err != nil {
				return groupCount, err
			}
			return p.groupGeneralFrom(ctx, selected, dense, rowCount, at, groupCount, gs, scalarStride, accStride, w)
		}

		h := mixMultiInt64(seed, nullMask, vals[:scalarStride])
		pos := h & mask
		var gid int
		for {
			s := &slots[pos]
			if s.gen != gen {
				gid = groupCount
				if groupCount >= limit {
					slots, mask, gen, limit = gs.insertHashSlot(h, gid)
				} else {
					*s = heapHashGroupSlot{hash: h, gid: int32(gid), gen: gen}
				}
				groupCount = gs.allocGroup(groupCount, scalarStride, accStride)
				dstScalars := gs.scalars[gid*scalarStride : (gid+1)*scalarStride]
				for j := 0; j < scalarStride; j++ {
					dstScalars[j] = cols[j][row]
				}
				break
			}
			if s.hash == h {
				candGID := int(s.gid)
				candBase := candGID * scalarStride
				matched := true
				for j := 0; j < scalarStride; j++ {
					cv := &gs.scalars[candBase+j]
					if (nullMask>>uint(j))&1 != 0 {
						if cv.kind != kindNull {
							matched = false
							break
						}
					} else if cv.kind != kindNumber || cv.ival != vals[j] {
						matched = false
						break
					}
				}
				if matched {
					gid = candGID
					break
				}
			}
			pos = (pos + 1) & mask
		}
		accs := gs.accs[gid*accStride : (gid+1)*accStride]
		if err := p.accumulate(accs, ctx, row, aggBudget); err != nil {
			return groupCount, err
		}
	}
	return groupCount, nil
}

func (p *plan) groupGeneralFrom(
	ctx *execCtx,
	selected []int,
	dense bool,
	rowCount, start, groupCount int,
	gs *groupedScratch,
	scalarStride, accStride int,
	w *Workspace,
) (int, error) {
	cancel := w.cancel
	budget := w.activeHeapWorkBudget()
	aggBudget := &w.aggregateBudget
	for at := start; at < rowCount; at++ {
		if cancel != nil {
			if err := cancel.checkpoint(at); err != nil {
				return groupCount, err
			}
		}
		row := at
		if !dense {
			row = selected[at]
		}
		if budget.canAdmitGroupKeyScratch(p.groupKeyUpperBound(ctx, row)) {
			w.groupKey = p.groupKey(w.groupKey[:0], ctx, row)
			if err := budget.admitGroupKeyScratch(int64(len(w.groupKey))); err != nil {
				return groupCount, err
			}
		} else {
			keyBytes := p.groupKeyBytes(ctx, row)
			if err := budget.admitGroupKeyScratch(keyBytes); err != nil {
				return groupCount, err
			}
			w.groupKey = p.groupKey(w.groupKey[:0], ctx, row)
		}
		id, exists := w.interner.Lookup(w.groupKey)
		if !exists {
			if err := budget.admitGroupKey(len(w.groupKey)); err != nil {
				return groupCount, err
			}
			id = w.interner.Intern(w.groupKey)
		}
		gid := int(id)
		if !exists {
			nextCount := groupCount + 1
			gs.scalars = resize(gs.scalars, nextCount*scalarStride)
			gs.accs = resize(gs.accs, nextCount*accStride)
			scalars := gs.scalars[gid*scalarStride : (gid+1)*scalarStride]
			accs := gs.accs[gid*accStride : (gid+1)*accStride]
			resetAggs(accs)
			for i, gc := range p.groupCols {
				scalars[i] = ctx.values[gc][row]
			}
			groupCount = nextCount
		}
		accs := gs.accs[gid*accStride : (gid+1)*accStride]
		if err := p.accumulate(accs, ctx, row, aggBudget); err != nil {
			return groupCount, err
		}
	}
	return groupCount, nil
}
