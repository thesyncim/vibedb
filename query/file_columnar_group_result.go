package query

import (
	"cmp"
	"math"
	"math/bits"
	"runtime"
	"slices"
	"sync"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

type columnarDenseGroupScratch struct {
	present [vcsdDenseGroupCap]uint32
	cnt     [vcsdDenseGroupCap]int64
	sum     [vcsdDenseGroupCap]int64
	seen    []int32
	gen     uint32
}

var columnarDenseGroupPool = memlife.NewPool(
	func() *columnarDenseGroupScratch {
		return &columnarDenseGroupScratch{seen: make([]int32, 0, 64)}
	},
	func(d *columnarDenseGroupScratch) bool {
		d.seen = memlife.ReuseCap(d.seen, vcsdDenseGroupCap)
		return true
	},
)

func (d *columnarDenseGroupScratch) reset() {
	d.gen++
	if d.gen == 0 {
		clear(d.present[:])
		d.gen = 1
	}
	d.seen = d.seen[:0]
}

var vcsdRadixGroupPool = exprjit.NewRadixGroupAggPool(exprjit.RadixGroupAggConfig{})

type columnarDenseInt64GroupSpec struct {
	groupValPath int
	sumNumPath   int
	hasSum       bool
	hasMinMax    bool
	hasAvg       bool
	orderByGroup bool
	orderDesc    bool
}

func (p *plan) matchColumnarDenseInt64Group() (columnarDenseInt64GroupSpec, bool) {
	if p == nil || !p.grouped || len(p.groupCols) != 1 ||
		len(p.groupPostOrder) != 0 || len(p.columns) == 0 {
		return columnarDenseInt64GroupSpec{}, false
	}
	spec := columnarDenseInt64GroupSpec{
		groupValPath: p.groupCols[0],
		sumNumPath:   -1,
	}
	if len(p.order) > 1 {
		return columnarDenseInt64GroupSpec{}, false
	}
	if len(p.order) == 1 {
		if p.order[0].slot != 0 {
			return columnarDenseInt64GroupSpec{}, false
		}
		spec.orderByGroup = true
		spec.orderDesc = p.order[0].dir.descending()
	}
	for _, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if pc.slot != 0 {
				return columnarDenseInt64GroupSpec{}, false
			}
		case aggCount:
			if pc.value >= 0 {
				return columnarDenseInt64GroupSpec{}, false
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return columnarDenseInt64GroupSpec{}, false
			}
			if !spec.hasSum && !spec.hasMinMax {
				spec.sumNumPath = pc.num
			} else if spec.sumNumPath != pc.num {
				return columnarDenseInt64GroupSpec{}, false
			}
			if pc.agg == aggSum || pc.agg == aggAvg {
				spec.hasSum = true
			}
			if pc.agg == aggAvg {
				spec.hasAvg = true
			}
			if pc.agg == aggMin || pc.agg == aggMax {
				spec.hasMinMax = true
			}
		default:
			return columnarDenseInt64GroupSpec{}, false
		}
	}
	return spec, true
}

func (d *columnarDenseGroupScratch) accumulateSafe(keys, vals []int64, hasSum bool) bool {
	gen := d.gen
	present := &d.present
	cnt := &d.cnt
	sum := &d.sum
	seen := d.seen
	if hasSum {
		if len(vals) < len(keys) {
			return false
		}
		_ = vals[len(keys)-1]
		for i, k := range keys {
			if uint64(k) >= vcsdDenseGroupCap {
				d.seen = seen
				return false
			}
			idx := int(k)
			if present[idx] != gen {
				present[idx] = gen
				cnt[idx] = 1
				sum[idx] = vals[i]
				seen = append(seen, int32(idx))
			} else {
				cnt[idx]++
				sum[idx] += vals[i]
			}
		}
	} else {
		for _, k := range keys {
			if uint64(k) >= vcsdDenseGroupCap {
				d.seen = seen
				return false
			}
			idx := int(k)
			if present[idx] != gen {
				present[idx] = gen
				cnt[idx] = 1
				sum[idx] = 0
				seen = append(seen, int32(idx))
			} else {
				cnt[idx]++
			}
		}
	}
	d.seen = seen
	return true
}

func (d *columnarDenseGroupScratch) accumulateChecked(keys, vals []int64, hasSum bool) bool {
	gen := d.gen
	present := &d.present
	cnt := &d.cnt
	sum := &d.sum
	seen := d.seen
	if hasSum {
		if len(vals) < len(keys) {
			return false
		}
		_ = vals[len(keys)-1]
		for i, k := range keys {
			if uint64(k) >= vcsdDenseGroupCap {
				d.seen = seen
				return false
			}
			idx := int(k)
			v := vals[i]
			if present[idx] != gen {
				present[idx] = gen
				cnt[idx] = 1
				sum[idx] = v
				seen = append(seen, int32(idx))
			} else {
				s := sum[idx] + v
				if ((sum[idx] ^ s) & (v ^ s)) < 0 {
					d.seen = seen
					return false
				}
				cnt[idx]++
				sum[idx] = s
			}
		}
	} else {
		return d.accumulateSafe(keys, nil, false)
	}
	d.seen = seen
	return true
}

func (p *plan) emitColumnarDenseGroups(e *Exec, d *columnarDenseGroupScratch, spec columnarDenseInt64GroupSpec) error {
	seen := d.seen
	if spec.orderByGroup && len(seen) > 1 {
		if spec.orderDesc {
			slices.SortFunc(seen, func(a, b int32) int { return cmp.Compare(b, a) })
		} else {
			slices.SortFunc(seen, func(a, b int32) int { return cmp.Compare(a, b) })
		}
	}
	outRows := len(seen)
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return err
	}
	cnt := &d.cnt
	sum := &d.sum
	for ci, pc := range p.columns {
		cells := r.Columns[ci].Cells
		switch pc.agg {
		case aggNone:
			for row := 0; row < outRows; row++ {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(int64(seen[row]))}
			}
		case aggCount:
			for row := 0; row < outRows; row++ {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(cnt[seen[row]])}
			}
		case aggSum:
			for row := 0; row < outRows; row++ {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(sum[seen[row]])}
			}
		}
	}
	r.RowCount = outRows
	return nil
}

func (p *plan) tryRunFileColumnarDenseInt64Group(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	spec, ok := p.matchColumnarDenseInt64Group()
	if !ok {
		return false, nil
	}
	gSlot := sc.valToBatch[spec.groupValPath]
	if gSlot < 0 || gSlot >= len(projCols) {
		return false, nil
	}
	gPhys := projCols[gSlot]
	vPhys := -1
	needVal := spec.hasSum || spec.hasMinMax
	if needVal {
		vSlot := sc.numToBatch[spec.sumNumPath]
		if vSlot < 0 || vSlot >= len(projCols) {
			return false, nil
		}
		vPhys = projCols[vSlot]
	}

	gCol, vCol, batches, peakRows, hit := lookupVCSDCachedCols(snapshot, gPhys, vPhys)
	if !hit {
		return false, nil
	}
	defer gCol.release()
	if vCol != gCol {
		defer vCol.release()
	}
	if gCol.colType != columnbatch.TypeInt64 || gCol.hasNulls ||
		(needVal && (vCol.colType != columnbatch.TypeInt64 || vCol.hasNulls)) {
		return false, nil
	}
	keys, vals := gCol.vals, gCol.vals
	if needVal {
		vals = vCol.vals
	}
	if p.where != nil {
		cnt, ok := evalVCSDCachedWhereIndices(p, snapshot, projCols, sc, len(gCol.vals))
		if !ok {
			return false, nil
		}
		if cnt == 0 {
			if err := e.Result.prepare(p, 0); err != nil {
				return true, err
			}
			e.finishFileColumnarStats(stats, 1, len(projCols), uint64(len(gCol.vals)), batches, peakRows)
			return true, nil
		}
		idxs := sc.strSelIdx[:cnt]
		sc.gatherKeys = growKeepCap(sc.gatherKeys, cnt)
		gk := sc.gatherKeys[:cnt]
		if needVal {
			sc.gatherVals = growKeepCap(sc.gatherVals, cnt)
			gv := sc.gatherVals[:cnt]
			for i, r := range idxs {
				gk[i], gv[i] = gCol.vals[r], vCol.vals[r]
			}
			keys, vals = gk, gv
		} else {
			for i, r := range idxs {
				gk[i] = gCol.vals[r]
			}
			keys, vals = gk, gk
		}
	}

	if !spec.hasMinMax && !spec.hasAvg {
		d := columnarDenseGroupPool.Get()
		d.reset()
		var okAcc bool
		if !spec.hasSum || vCol.safeSum {
			okAcc = d.accumulateSafe(keys, vals, spec.hasSum)
		} else {
			okAcc = d.accumulateChecked(keys, vals, spec.hasSum)
		}
		if okAcc {
			err := p.emitColumnarDenseGroups(e, d, spec)
			columnarDenseGroupPool.Put(d)
			if err != nil {
				return true, err
			}
			e.finishFileColumnarStats(stats, 1, len(projCols), uint64(len(gCol.vals)), batches, peakRows)
			return true, nil
		}
		columnarDenseGroupPool.Put(d)
	}
	if needVal && !vCol.safeSum {
		return false, nil
	}
	rx := vcsdRadixGroupPool.Get()
	defer vcsdRadixGroupPool.Put(rx)
	res, err := rx.Execute(keys, vals, nil, nil)
	if err != nil {
		return false, nil
	}
	if err := p.emitColumnarRadixGroups(e, res, spec); err != nil {
		return true, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(len(gCol.vals)), batches, peakRows)
	return true, nil
}

func (p *plan) emitColumnarRadixGroups(e *Exec, res exprjit.RadixGroupAggResult, spec columnarDenseInt64GroupSpec) error {
	nGroups := len(res.Keys)
	// Unordered results stream directly from the radix output. Ordered
	// results reuse the executor's row indexes until the cells are copied.
	var order []int
	if spec.orderByGroup && nGroups > 1 {
		sc := e.file.ensureColumnar()
		sc.groupOrder = resetSliceCap(sc.groupOrder, nGroups)
		order = sc.groupOrder
		for i := range order {
			order[i] = i
		}
		if spec.orderDesc {
			slices.SortFunc(order, func(a, b int) int { return cmp.Compare(res.Keys[b], res.Keys[a]) })
		} else {
			slices.SortFunc(order, func(a, b int) int { return cmp.Compare(res.Keys[a], res.Keys[b]) })
		}
	}
	outRows := nGroups
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return err
	}
	for ci, pc := range p.columns {
		cells := r.Columns[ci].Cells
		for row := range outRows {
			idx := row
			if order != nil {
				idx = order[row]
			}
			switch pc.agg {
			case aggNone:
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(res.Keys[idx])}
			case aggCount:
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: res.Counts[idx]}
			case aggSum:
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(res.Sums[idx])}
			case aggMin:
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(res.Mins[idx])}
			case aggMax:
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(res.Maxs[idx])}
			case aggAvg:
				acc := aggAcc{smallCoeff: res.Sums[idx], numN: int(res.Counts[idx])}
				cell, err := e.Workspace.exactAverageCell(&acc)
				if err != nil {
					return err
				}
				cells[row] = r.ownFileCell(cell)
			}
		}
	}
	r.RowCount = outRows
	return nil
}

func tryProcessColumnarDenseBatchInto(
	p *plan, sc *fileColumnarScratch, b *columnbatch.Batch,
	spec columnarDenseInt64GroupSpec, groups *columnarGroupTable,
) bool {
	if b.Rows == 0 {
		return true
	}
	if spec.hasMinMax || spec.hasAvg {
		return false
	}
	gSlot := sc.valToBatch[spec.groupValPath]
	if gSlot < 0 || gSlot >= len(b.Cols) {
		return false
	}
	gCol := &b.Cols[gSlot]
	if gCol.Type != columnbatch.TypeInt64 || gCol.HasNulls() {
		return false
	}
	var vals []int64
	if spec.hasSum {
		vSlot := sc.numToBatch[spec.sumNumPath]
		if vSlot < 0 || vSlot >= len(b.Cols) {
			return false
		}
		vCol := &b.Cols[vSlot]
		if vCol.Type != columnbatch.TypeInt64 || vCol.HasNulls() {
			return false
		}
		vals = vCol.I64[:b.Rows]
	}
	d := columnarDenseGroupPool.Get()
	d.reset()
	if !d.accumulateChecked(gCol.I64[:b.Rows], vals, spec.hasSum) {
		columnarDenseGroupPool.Put(d)
		return false
	}
	// Verify no cross-batch int64 overflow before mutating groups.
	if spec.hasSum && len(groups.entries) > 0 {
		for _, keyIdx := range d.seen {
			gi := groups.findInt64(int64(keyIdx))
			if gi < 0 {
				continue
			}
			aggs := groups.aggs[groups.entries[gi].aggStart:]
			s := d.sum[keyIdx]
			for ci, pc := range p.columns {
				if pc.agg == aggSum {
					if _, ok := checkedAddInt64(aggs[ci].sumI64, s); !ok {
						columnarDenseGroupPool.Put(d)
						return false
					}
				}
			}
		}
	}
	// Merge compact dense results (usually 5..100 entries) into groups table.
	for _, keyIdx := range d.seen {
		k := int64(keyIdx)
		gIdx := groups.findOrInsertInt64(k, columnbatch.TypeInt64, 0, p.columns)
		aggs := groups.aggs[groups.entries[gIdx].aggStart:]
		c := d.cnt[keyIdx]
		s := d.sum[keyIdx]
		for ci, pc := range p.columns {
			switch pc.agg {
			case aggCount:
				aggs[ci].count += c
			case aggSum:
				aggs[ci].colType = columnbatch.TypeInt64
				aggs[ci].sumI64 += s
				aggs[ci].count += c
			}
		}
	}
	columnarDenseGroupPool.Put(d)
	return true
}

func (p *plan) emitColumnarGroupRow(e *Exec, r *Result, pt *columnarGroupTable, ei, rowOut int) error {
	entry := &pt.entries[ei]
	for ci, pc := range p.columns {
		if pc.agg == aggNone && pc.slot >= 0 {
			r.Columns[ci].Cells[rowOut] = pt.keyCell(entry.keyStart+pc.slot, r)
			continue
		}
		cell, err := pt.aggs[entry.aggStart+ci].finalizeCell(&e.Workspace, r)
		if err != nil {
			return err
		}
		r.Columns[ci].Cells[rowOut] = cell
	}
	return nil
}

func collectGroupPartOrder(dst []uint64, parts []columnarGroupTable, totalGroups int) []uint64 {
	order := dst[:0]
	if cap(order) < totalGroups {
		order = make([]uint64, 0, totalGroups)
	}
	for pi := range parts {
		pHigh := uint64(pi) << 32
		for ei := range parts[pi].entries {
			order = append(order, pHigh|uint64(ei))
		}
	}
	return order
}

func (p *plan) materializeGroupParts(
	e *Exec,
	sc *fileColumnarScratch,
	parts []columnarGroupTable,
) error {
	if len(p.groupPostOrder) > 0 {
		if handled, err := p.materializeGroupPartsPostOrder(e, sc, parts); err != nil {
			return err
		} else if handled {
			return nil
		}
	}
	totalGroups := 0
	for pi := range parts {
		totalGroups += len(parts[pi].entries)
	}
	outRows := totalGroups
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return err
	}
	if outRows == 0 {
		r.RowCount = 0
		return nil
	}

	if len(p.order) == 0 {
		rowOut := 0
		for pi := range parts {
			pt := &parts[pi]
			for ei := range pt.entries {
				if rowOut >= outRows {
					break
				}
				if err := p.emitColumnarGroupRow(e, r, pt, ei, rowOut); err != nil {
					return err
				}
				rowOut++
			}
		}
		r.RowCount = rowOut
		return nil
	}

	order := collectGroupPartOrder(sc.partOrder, parts, totalGroups)
	sc.partOrder = order

	if len(order) > 1 {
		cmpGroup := func(a, b uint64) int {
			pa, eaIdx := &parts[int(a>>32)], int(uint32(a))
			pb, ebIdx := &parts[int(b>>32)], int(uint32(b))
			ea := &pa.entries[eaIdx]
			eb := &pb.entries[ebIdx]
			for _, o := range p.order {
				idxA := ea.keyStart + o.slot
				idxB := eb.keyStart + o.slot
				ka := &pa.keys[idxA]
				kb := &pb.keys[idxB]
				var c int
				if !ka.isNull && !kb.isNull && ka.typ == columnbatch.TypeBytes {
					if pa == pb {
						c = applyOrderDir(pa.keyStrs[idxA].CompareSameArena(pa.keyStrs[idxB], pa.arena), o.dir)
					} else {
						c = applyOrderDir(pa.keyStrs[idxA].Compare(pb.keyStrs[idxB], pa.arena, pb.arena), o.dir)
					}
				} else {
					c = ka.compare(kb, pa.arena, pb.arena, o.dir)
				}
				if c != 0 {
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if p.hasLimit && p.limit < len(order) {
			sc.partOrder = topNFunc(order, p.limit, cmpGroup)
			order = sc.partOrder
		} else {
			slices.SortFunc(order, cmpGroup)
		}
	}

	for rowOut := 0; rowOut < outRows; rowOut++ {
		ref := order[rowOut]
		if err := p.emitColumnarGroupRow(e, r, &parts[int(ref>>32)], int(uint32(ref)), rowOut); err != nil {
			return err
		}
	}
	r.RowCount = outRows
	return nil
}

func (p *plan) processColumnarGroupBatch(
	sc *fileColumnarScratch, b *columnbatch.Batch, groups *columnarGroupTable,
	where *compiledPredicate, pred *columnarPredScratch, sel []uint16,
	hashes *[]uint64, aggOps *[]columnarAggOp,
) error {
	if where == nil && sel == nil {
		if spec, ok := p.matchColumnarDenseInt64Group(); ok && tryProcessColumnarDenseBatchInto(p, sc, b, spec, groups) {
			return nil
		}
	}
	sel, active, err := where.filterColumnar(b, sc.valToBatch, sel, pred)
	if err != nil || active == 0 {
		return err
	}
	ops, opsOK := buildColumnarAggOps(*aggOps, p.columns, sc.valToBatch, sc.numToBatch, b)
	*aggOps = ops
	if !opsOK {
		return errColumnarNeedFallback
	}
	if len(p.groupCols) == 1 {
		gSlot := sc.valToBatch[p.groupCols[0]]
		if gSlot >= 0 {
			gCol := &b.Cols[gSlot]
			if (gCol.Type == columnbatch.TypeInt64 || gCol.Type == columnbatch.TypeDecimal) && !gCol.HasNulls() {
				i64 := gCol.I64
				colType := gCol.Type
				scale := gCol.Scale
				for idx := 0; idx < active; idx++ {
					row := idx
					if sel != nil {
						row = int(sel[idx])
					}
					gIdx := groups.findOrInsertInt64(i64[row], colType, scale, p.columns)
					aggs := groups.aggs[groups.entries[gIdx].aggStart:]
					if !applyColumnarAggOps(aggs, ops, b, row) {
						return errColumnarNeedFallback
					}
				}
				return nil
			}
		}
	}
	h := resetSliceCap(*hashes, active)
	clear(h)
	for _, vc := range p.groupCols {
		slot := sc.valToBatch[vc]
		if slot < 0 {
			continue
		}
		col := &b.Cols[slot]
		if col.Type == columnbatch.TypeDynamic {
			return errColumnarNeedFallback
		}
		h = columnbatch.HashColumn64(col, sel, h)
	}
	*hashes = h
	for idx := 0; idx < active; idx++ {
		row := idx
		if sel != nil {
			row = int(sel[idx])
		}
		gIdx, ok := groups.findOrInsert(h[idx], b, p.groupCols, sc.valToBatch, p.columns, row)
		if !ok {
			return errColumnarNeedFallback
		}
		aggs := groups.aggs[groups.entries[gIdx].aggStart:]
		if !applyColumnarAggOps(aggs, ops, b, row) {
			return errColumnarNeedFallback
		}
	}
	return nil
}

func (p *plan) materializeColumnarGroups(e *Exec, sc *fileColumnarScratch) (bool, error) {
	singlePart := [1]columnarGroupTable{sc.groups}
	if err := p.materializeGroupParts(e, sc, singlePart[:]); err != nil {
		return true, err
	}
	return true, nil
}

type groupMergeDispatch struct {
	parts        []columnarGroupTable
	ws           []fileColumnarWorker
	workers      int
	numGroupCols int
	cols         []planColumn
	partShift    uint
	oks          *[64]bool
}

func (d *groupMergeDispatch) clearRefs() {
	d.parts = nil
	d.ws = nil
	d.cols = nil
	d.oks = nil
	d.workers = 0
	d.numGroupCols = 0
	d.partShift = 0
}

func (d *groupMergeDispatch) runPart(pi int) bool {
	dst := &d.parts[pi]
	for w := 0; w < d.workers; w++ {
		if len(d.ws[w].groups.entries) == 0 {
			continue
		}
		if !dst.mergeFromPartition(&d.ws[w].groups, d.numGroupCols, d.cols, pi, d.partShift) {
			return false
		}
	}
	return true
}

type groupMergePool struct {
	d      groupMergeDispatch
	wake   []chan struct{}
	runWG  sync.WaitGroup
	exitWG sync.WaitGroup
}

func (p *groupMergePool) ensureWorkers(n int) {
	for len(p.wake) < n {
		idx := len(p.wake) + 1
		wake := make(chan struct{}, 1)
		p.wake = append(p.wake, wake)
		p.exitWG.Add(1)
		go p.serve(idx, wake)
	}
}

func (p *groupMergePool) serve(pi int, wake chan struct{}) {
	defer p.exitWG.Done()
	for range wake {
		p.d.oks[pi] = p.d.runPart(pi)
		p.runWG.Done()
	}
}

func (p *groupMergePool) stop() {
	for _, ch := range p.wake {
		close(ch)
	}
	p.exitWG.Wait()
	p.wake = nil
	p.d.clearRefs()
}

func (sc *fileColumnarScratch) ensureGroupMergePool() *groupMergePool {
	if sc.mergePool == nil {
		p := new(groupMergePool)
		sc.mergePool = p
		sc.mergePoolCleanup = runtime.AddCleanup(sc, (*groupMergePool).stop, p)
		sc.mergePoolHasCleanup = true
	}
	return sc.mergePool
}

func (p *plan) mergeAndMaterializeColumnarGroups(
	e *Exec,
	sc *fileColumnarScratch,
	ws []fileColumnarWorker,
	workers int,
) (bool, error) {
	numGroupCols := len(p.groupCols)
	if workers == 1 {
		sc.groups, ws[0].groups = ws[0].groups, sc.groups
	} else {
		totalEntries := 0
		for w := 0; w < workers; w++ {
			totalEntries += len(ws[w].groups.entries)
		}
		if totalEntries >= columnarPartMergeMinRows {
			numParts := nextPow2AtMost(workers, 16)
			partShift := uint(64 - bits.TrailingZeros(uint(numParts)))
			parts := sc.ensureMergeParts(numParts)
			for pi := 0; pi < numParts; pi++ {
				parts[pi].reset()
			}
			oks := &sc.mergeOKs
			mp := sc.ensureGroupMergePool()
			mp.d = groupMergeDispatch{
				parts:        parts,
				ws:           ws,
				workers:      workers,
				numGroupCols: numGroupCols,
				cols:         p.columns,
				partShift:    partShift,
				oks:          oks,
			}
			if numParts > 1 {
				mp.ensureWorkers(numParts - 1)
				mp.runWG.Add(numParts - 1)
				for pi := 1; pi < numParts; pi++ {
					mp.wake[pi-1] <- struct{}{}
				}
			}
			oks[0] = mp.d.runPart(0)
			if numParts > 1 {
				mp.runWG.Wait()
			}
			mp.d.clearRefs()
			for pi := 0; pi < numParts; pi++ {
				if !oks[pi] {
					return false, nil
				}
			}
			if err := p.materializeGroupParts(e, sc, parts); err != nil {
				return true, err
			}
			return true, nil
		}
		for w := 0; w < workers; w++ {
			if len(ws[w].groups.entries) == 0 {
				continue
			}
			if !sc.groups.mergeFrom(&ws[w].groups, numGroupCols, p.columns) {
				return false, nil
			}
		}
	}

	return p.materializeColumnarGroups(e, sc)
}

func (e *Exec) finishFileColumnarStats(stats ExecStats, workers, projCols int, rowsScanned, batches uint64, peakRows int) {
	stats.Workers = workers
	stats.RowsScanned = rowsScanned
	stats.Batches = batches
	stats.PeakBatchRows = peakRows
	stats.ColumnarScan = true
	stats.ColumnarProjectedCols = projCols
	e.Stats = stats
}

type groupParallelScanCtx struct {
	p  *plan
	e  *Exec
	sc *fileColumnarScratch
	ws []fileColumnarWorker
}

func runGroupParallelBatch(rawCtx any, w int, b *columnbatch.Batch) error {
	ctx := rawCtx.(*groupParallelScanCtx)
	ww := &ctx.ws[w]
	if ok, err := ctx.e.Workspace.acceptColumnarBatch(b.Rows, &ww.rowsScanned, &ww.batches, &ww.peakRows); !ok {
		return err
	}
	return ctx.p.processColumnarGroupBatch(ctx.sc, b, &ww.groups, ctx.p.where, &ww.pred, nil, &ww.hashes, &ww.aggOps)
}

func (p *plan) runFileColumnarGroupedAgg(
	e *Exec,
	snapshot *durable.Snapshot,
	projCols []int,
	sc *fileColumnarScratch,
	stats ExecStats,
) (bool, error) {
	if handled, err := p.tryRunFileColumnarDenseInt64Group(e, snapshot, projCols, sc, stats); handled || err != nil {
		return handled, err
	}
	if handled, err := p.tryRunFileColumnarGroupMultiAggJIT(e, snapshot, projCols, sc, stats); handled || err != nil {
		return handled, err
	}

	sc.groups.reset()

	var rowsScanned uint64
	var batches uint64
	var peakRows int
	workers := columnarScanWorkerCount(stats.Workers, snapshot.Len())

	var scanErr error
	var ws []fileColumnarWorker
	if workers == 1 {
		scanErr = snapshot.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
			if ok, err := e.Workspace.acceptColumnarBatch(b.Rows, &rowsScanned, &batches, &peakRows); !ok {
				return err
			}
			return p.processColumnarGroupBatch(sc, b, &sc.groups, p.where, &sc.pred, nil, &sc.hashes, &sc.aggOps)
		})
		if scanErr != nil {
			return columnarScanErr(scanErr)
		}
		handled, err := p.materializeColumnarGroups(e, sc)
		if !handled || err != nil {
			return handled, err
		}
	} else {
		ws = sc.ensureWorkers(workers)
		resetColumnarWorkerStats(ws)
		for w := 0; w < workers; w++ {
			ws[w].groups.reset()
		}
		ctx := &sc.groupParCtx
		*ctx = groupParallelScanCtx{p: p, e: e, sc: sc, ws: ws}
		scanErr = snapshot.ScanColumnarParallelCtxInto(&sc.colParScan, workers, projCols, ctx, runGroupParallelBatch)
		*ctx = groupParallelScanCtx{}
		if scanErr != nil {
			return columnarScanErr(scanErr)
		}
		rowsScanned, batches, peakRows = sumColumnarWorkerStats(ws)
		handled, err := p.mergeAndMaterializeColumnarGroups(e, sc, ws, workers)
		if !handled || err != nil {
			return handled, err
		}
	}
	e.finishFileColumnarStats(stats, workers, len(projCols), rowsScanned, batches, peakRows)
	return true, nil
}

func (g *columnarGroupTable) keyCell(idx int, r *Result) Cell {
	kv := &g.keys[idx]
	if !kv.isNull && kv.typ == columnbatch.TypeBytes {
		gs := g.keyStrs[idx]
		if gs.IsInline() {
			var buf [germanInlineLimit]byte
			copied := r.fileData.appendBytes(gs.AppendTo(buf[:0], nil))
			return Cell{kind: TypeString, text: byteview.String(copied)}
		}
		copied := r.fileData.appendBytes(gs.ArenaBytes(g.arena))
		return Cell{kind: TypeString, text: byteview.String(copied)}
	}
	return kv.cell(g.arena, r)
}

func (kv *columnarGroupKeyVal) cell(arena []byte, r *Result) Cell {
	if kv.isNull {
		return nullCell()
	}
	switch kv.typ {
	case columnbatch.TypeInt64:
		return Cell{kind: TypeNumber, flag: cellInteger, word: uint64(kv.i64)}
	case columnbatch.TypeFloat64:
		return Cell{kind: TypeNumber, word: math.Float64bits(kv.f64)}
	case columnbatch.TypeBool:
		return columnarBoolCell(kv.bval)
	case columnbatch.TypeDecimal:
		return columnarDecimalCell(kv.i64, kv.scale, r)
	case columnbatch.TypeBytes:
		copied := r.fileData.appendBytes(arena[kv.strOff : kv.strOff+kv.strLen])
		return Cell{kind: TypeString, text: byteview.String(copied)}
	default:
		return nullCell()
	}
}
