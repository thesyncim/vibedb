package query

import (
	"cmp"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Snapshot-only execution lanes live here. Each lane recognizes one complete
// plan shape, produces the final Result, and otherwise declines without
// changing query semantics. The generic executor remains the sole fallback.

// runDirectSnapshotAggregate answers the one exact aggregate a table
// cardinality alone certifies: unfiltered COUNT(*). Numeric covering summaries
// are float64 and therefore deliberately ineligible for SQL's exact-decimal
// SUM/AVG/MIN/MAX semantics.
func (p *plan) runDirectSnapshotAggregate(dst *Result, snapshot store.Snapshot, w *Workspace) (bool, error) {
	if err := w.checkCanceled(); err != nil {
		return true, err
	}
	if p.where != nil || p.grouped || !p.singleRow {
		return false, nil
	}
	if p.hasLimit && p.limit == 0 {
		return true, prepareResult(dst, p, 0)
	}
	for _, col := range p.columns {
		if col.agg != aggCount || col.value >= 0 {
			return false, nil
		}
	}

	w.accs = resize(w.accs, len(p.columns))
	resetAggs(w.accs)
	for c := range p.columns {
		w.accs[c].count = snapshot.Len()
	}

	rows := 1
	if p.hasLimit && p.limit == 0 {
		rows = 0
	}
	if err := prepareResult(dst, p, rows); err != nil {
		return true, err
	}
	if rows != 0 {
		if err := p.fillAggregateCells(dst, 0, w.accs, nil, w); err != nil {
			return true, err
		}
	}
	return true, nil
}

func (p *plan) runDirectSnapshotIndexedCountWithStats(dst *Result, snapshot store.Snapshot, w *Workspace, tableStats planner.TableStatistic) (bool, error) {
	if err := w.checkCanceled(); err != nil {
		return true, err
	}
	if p.where == nil || p.grouped || !p.singleRow {
		return false, nil
	}
	for _, col := range p.columns {
		if col.agg != aggCount || col.value >= 0 {
			return false, nil
		}
	}
	masks, exact, err := p.storeCandidateMasksModeWithStats(snapshot, w, true, tableStats)
	if err != nil {
		return true, err
	}
	if masks == nil || !exact {
		return false, nil
	}
	count := 0
	for i, mask := range masks {
		if err := cancellationCheckpoint(w.cancel, i); err != nil {
			return true, err
		}
		count += bits.OnesCount64(mask.Bits)
	}
	w.accs = resize(w.accs, len(p.columns))
	resetAggs(w.accs)
	for i := range w.accs {
		w.accs[i].count = count
	}
	rows := 1
	if p.hasLimit && p.limit == 0 {
		rows = 0
	}
	if err := prepareResult(dst, p, rows); err != nil {
		return true, err
	}
	if rows != 0 {
		if err := p.fillAggregateCells(dst, 0, w.accs, nil, w); err != nil {
			return true, err
		}
	}
	return true, nil
}

// runDirectSnapshotScalarCount answers the common unindexed COUNT(*) equality
// without materialising scalar columns. AppendField already has the shape-
// routed field extractor; comparing its raw cells directly avoids the second
// full-row classification pass and the predicate evaluator.
func (p *plan) runDirectSnapshotScalarCount(dst *Result, snapshot store.Snapshot, w *Workspace) (bool, error) {
	if err := w.checkCanceled(); err != nil {
		return true, err
	}
	path, lit, ok := p.scalarCountPath()
	if !ok {
		return false, nil
	}
	if p.hasLimit && p.limit == 0 {
		return true, prepareResult(dst, p, 0)
	}
	if err := w.activeHeapWorkBudget().admitRows(
		p, snapshot.Len(), heapWorkSnapshot, 1,
	); err != nil {
		return true, err
	}
	w.raws = resize(w.raws, 1)
	w.raws[0] = snapshot.AppendField(
		w.raws[0][:0], path.name, &w.ctx.cache,
	)
	if err := w.checkCanceled(); err != nil {
		return true, err
	}
	w.text = w.text[:0]
	count := 0
	for row, raw := range w.raws[0] {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return true, err
		}
		if rawEqualsScalar(raw, lit, &w.text) {
			count++
		}
	}
	w.accs = resize(w.accs, len(p.columns))
	resetAggs(w.accs)
	for i := range w.accs {
		w.accs[i].count = count
	}
	if err := prepareResult(dst, p, 1); err != nil {
		return true, err
	}
	if err := p.fillAggregateCells(dst, 0, w.accs, nil, w); err != nil {
		return true, err
	}
	return true, nil
}

// runDirectSegmentScalarCount is the in-memory Segment counterpart of the
// snapshot lane. It is only called when candidateRows found no persistent
// posting bound; an available posting remains the cheaper path and preserves
// the existing sparse execution strategy.
func (p *plan) runDirectSegmentScalarCount(dst *Result, segment *store.Segment, w *Workspace) (bool, error) {
	if err := w.checkCanceled(); err != nil {
		return true, err
	}
	path, lit, ok := p.scalarCountPath()
	if !ok {
		return false, nil
	}
	if p.hasLimit && p.limit == 0 {
		return true, prepareResult(dst, p, 0)
	}
	if err := w.activeHeapWorkBudget().admitRows(
		p, segment.Len(), heapWorkSegment, 1,
	); err != nil {
		return true, err
	}
	w.raws = resize(w.raws, 1)
	w.raws[0] = w.ctx.cache.AppendField(w.raws[0][:0], segment, path.name)
	if err := w.checkCanceled(); err != nil {
		return true, err
	}
	w.text = w.text[:0]
	count := 0
	for row, raw := range w.raws[0] {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return true, err
		}
		if rawEqualsScalar(raw, lit, &w.text) {
			count++
		}
	}
	w.accs = resize(w.accs, len(p.columns))
	resetAggs(w.accs)
	for i := range w.accs {
		w.accs[i].count = count
	}
	if err := prepareResult(dst, p, 1); err != nil {
		return true, err
	}
	if err := p.fillAggregateCells(dst, 0, w.accs, nil, w); err != nil {
		return true, err
	}
	return true, nil
}

// runDirectSnapshotStringCountGroups lowers a categorical COUNT GROUP BY to
// one borrowed field gather and one pointer-free dense-ID table. Missing and
// null form one group. Other value kinds decline to the generic executor.
func (p *plan) runDirectSnapshotStringCountGroups(dst *Result, snapshot store.Snapshot, w *Workspace) (bool, error) {
	if err := w.checkCanceled(); err != nil {
		return true, err
	}
	if p.where != nil || !p.grouped || len(p.groupCols) != 1 || len(p.columns) != 2 {
		return false, nil
	}
	projected, countColumn := false, -1
	for i, col := range p.columns {
		switch {
		case col.agg == aggNone && col.slot == 0:
			projected = true
		case col.agg == aggCount && col.value < 0:
			countColumn = i
		default:
			return false, nil
		}
	}
	path := p.valuePaths[p.groupCols[0]]
	if !projected || countColumn < 0 || !path.single {
		return false, nil
	}
	if err := w.activeHeapWorkBudget().admitRows(
		p, snapshot.Len(), heapWorkSnapshot, 1,
	); err != nil {
		return true, err
	}
	if err := w.activeHeapWorkBudget().admitGroups(p, snapshot.Len()); err != nil {
		return true, err
	}

	// The fused field gather, not the general pointer walk: path.single is
	// already required above, and the two disagree on a document whose root is
	// an array, where a named pointer token is an error and an absent member is
	// simply absent. Every other extraction of a single top-level field —
	// Segment scans, snapshot scans, and narrowed snapshot gathers — routes
	// through the field primitive, so this lane must too or a GROUP BY over a
	// table holding one array-rooted document fails where the identical
	// query over the same documents in a Segment succeeds.
	w.raws = resize(w.raws, 1)
	raws := snapshot.AppendField(w.raws[0][:0], path.name, &w.ctx.cache)
	if err := w.checkCanceled(); err != nil {
		return true, err
	}
	w.raws[0] = raws
	gs := w.groupedScratch()
	w.resetStringGroups()
	accStride := len(p.columns)
	prevScalars := len(gs.scalars)
	prevAccs := len(gs.accs)
	groupCount := 0
	for at, raw := range raws {
		if err := cancellationCheckpoint(w.cancel, at); err != nil {
			clearGroupedTail(gs, groupCount, prevScalars, groupCount*accStride, prevAccs)
			w.groups = w.groups[:groupCount]
			return true, err
		}
		var value scalar
		var hash uint32
		if content, clean := raw.StringBytes(); clean {
			value = scalar{kind: kindString, sval: byteview.String(content), raw: raw.Bytes()}
			hash = stringGroupHash(value.sval)
		} else if len(raw.Bytes()) == 0 || raw.IsNull() {
			value = scalar{kind: kindNull, raw: raw.Bytes()}
			hash = 0x9e3779b9
		} else {
			clearGroupedTail(gs, 0, max(prevScalars, groupCount), 0, max(prevAccs, groupCount*accStride))
			w.groups = w.groups[:0]
			return false, nil
		}

		id, fresh := w.internCategoricalGroup(value, hash, groupCount)
		if fresh {
			nextCount := groupCount + 1
			w.groups = resize(w.groups, nextCount)
			gs.scalars = resize(gs.scalars, nextCount)
			gs.scalars[id] = value
			gs.accs = resize(gs.accs, nextCount*accStride)
			resetAggs(gs.accs[id*accStride : (id+1)*accStride])
			groupCount = nextCount
		}
		gs.accs[id*accStride+countColumn].count++
	}

	clearGroupedTail(gs, groupCount, prevScalars, groupCount*accStride, prevAccs)
	w.groups = w.groups[:groupCount]
	w.groupOrder = resize(w.groupOrder[:0], groupCount)
	for i := range w.groupOrder {
		w.groupOrder[i] = i
	}
	if len(p.order) != 0 {
		if p.hasLimit && p.limit < groupCount {
			var topErr error
			w.groupOrder, topErr = topNFuncCancelable(w.groupOrder, p.limit, w.cancel, func(a, b int) int {
				if c := p.compareGroups(gs.scalars[a:a+1], gs.scalars[b:b+1]); c != 0 {
					return c
				}
				return cmp.Compare(a, b)
			})
			if topErr != nil {
				return true, topErr
			}
		} else {
			if err := w.checkCanceled(); err != nil {
				return true, err
			}
			slices.SortStableFunc(w.groupOrder, func(a, b int) int {
				return p.compareGroups(gs.scalars[a:a+1], gs.scalars[b:b+1])
			})
			if err := w.checkCanceled(); err != nil {
				return true, err
			}
		}
	}
	if p.hasLimit && len(w.groupOrder) > p.limit {
		w.groupOrder = w.groupOrder[:p.limit]
	}
	if err := prepareResult(dst, p, len(w.groupOrder)); err != nil {
		return true, err
	}
	for row, id := range w.groupOrder {
		if err := cancellationCheckpoint(w.cancel, row); err != nil {
			return true, err
		}
		accs := gs.accs[id*accStride : (id+1)*accStride]
		if err := p.fillAggregateCells(dst, row, accs, gs.scalars[id:id+1], w); err != nil {
			return true, err
		}
	}
	return true, nil
}

func (w *Workspace) resetStringGroups() {
	gs := w.groupedScratch()
	if len(gs.stringSlot) == 0 {
		gs.stringSlot = make([]uint32, 64)
	} else {
		clear(gs.stringSlot)
	}
	gs.stringHash = gs.stringHash[:0]
}

func (w *Workspace) internCategoricalGroup(value scalar, hash uint32, count int) (int, bool) {
	gs := w.grouped
	for {
		mask := uint32(len(gs.stringSlot) - 1)
		for slot := hash & mask; ; slot = (slot + 1) & mask {
			stored := gs.stringSlot[slot]
			if stored == 0 {
				if (count+1)*4 >= len(gs.stringSlot)*3 {
					w.growStringGroups()
					break
				}
				gs.stringSlot[slot] = uint32(count) + 1
				gs.stringHash = append(gs.stringHash, hash)
				return count, true
			}
			id := int(stored - 1)
			storedValue := gs.scalars[id]
			if gs.stringHash[id] == hash && storedValue.kind == value.kind && storedValue.sval == value.sval {
				return id, false
			}
		}
	}
}

func (w *Workspace) growStringGroups() {
	gs := w.grouped
	table := make([]uint32, len(gs.stringSlot)*2)
	mask := uint32(len(table) - 1)
	for id, hash := range gs.stringHash {
		slot := hash & mask
		for table[slot] != 0 {
			slot = (slot + 1) & mask
		}
		table[slot] = uint32(id) + 1
	}
	gs.stringSlot = table
}

func stringGroupHash(text string) uint32 {
	n := len(text)
	h := uint64(0x9e3779b97f4a7c15) ^ uint64(n)*0xbf58476d1ce4e5b9
	i := 0
	for i+8 <= n {
		k := uint64(text[i]) |
			uint64(text[i+1])<<8 |
			uint64(text[i+2])<<16 |
			uint64(text[i+3])<<24 |
			uint64(text[i+4])<<32 |
			uint64(text[i+5])<<40 |
			uint64(text[i+6])<<48 |
			uint64(text[i+7])<<56
		h = (h ^ k) * 0x94d049bb133111eb
		h ^= h >> 27
		i += 8
	}
	if i+4 <= n {
		k := uint64(text[i]) |
			uint64(text[i+1])<<8 |
			uint64(text[i+2])<<16 |
			uint64(text[i+3])<<24
		h = (h ^ k) * 0x94d049bb133111eb
		i += 4
	}
	var tail uint64
	switch n - i {
	case 3:
		tail = uint64(text[i]) | uint64(text[i+1])<<8 | uint64(text[i+2])<<16
	case 2:
		tail = uint64(text[i]) | uint64(text[i+1])<<8
	case 1:
		tail = uint64(text[i])
	}
	if tail != 0 {
		h = (h ^ tail) * 0xbf58476d1ce4e5b9
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return uint32(h ^ (h >> 32))
}
