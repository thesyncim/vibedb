package query

import (
	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
)

func (j *compressedJoin) prepareWorkers(sc *fileColumnarScratch) {
	n := j.spec.Workers
	if n < 1 || len(j.spec.FactSnaps) == 0 {
		n = 1
	} else if len(j.spec.FactSnaps) > 1 {
		n = min(n, len(j.spec.FactSnaps))
	}
	j.workers = sc.ensureCompressedWorkers(n)
	for _, worker := range j.workers {
		w := &worker.join
		w.pairs = 0
		w.arena = w.arena[:0]
		w.projVals = w.projVals[:0]
		w.groups = w.groups[:0]
		w.groupAggs = w.groupAggs[:0]
		clear(w.groupTab)
		if j.aggregate && !j.spec.Grouped {
			w.single = resize(w.single, len(j.spec.Outputs))
			for i := range j.spec.Outputs {
				w.single[i].reset(joinAggKindToQuery(j.spec.Outputs[i].Kind))
			}
		}
	}
}

func (j *compressedJoin) probe(worker int, rows int, stripe []byte, sel []uint32, hasSel bool, residual []CompressedPredicate) error {
	if err := j.cancel.err(); err != nil {
		return err
	}
	sc := j.workers[worker]
	w := &sc.join
	w.matched = w.matched[:0]
	offHeap := acquireJoinScratchShard(worker)
	defer releaseJoinScratch(offHeap)
	countOnly := j.countOnly && len(residual) == 0
	for i := range j.coord.dimBlocks {
		db := &j.coord.dimBlocks[i]
		end := db.stripeOff + db.stripeLen
		build := j.coord.dimArena[db.stripeOff:end:end]
		encoded, err := columnbatch.BuildEncodedDictCodeMap(build, j.spec.DimCol, stripe, j.spec.FactCol, &sc.codeMap, &sc.opScratch)
		if err != nil {
			return err
		}
		var pairs []columnbatch.JoinPair
		var ok bool
		switch {
		case !encoded:
			pairs, ok, err = j.probeSmall(sc, db, stripe, rows, sel, hasSel)
		case hasSel:
			// Intersect encoded runs directly with the selection.
			pairs, ok, err = columnbatch.ProbeEncodedDictSelected(build, j.spec.DimCol, stripe, j.spec.FactCol, sel, &sc.codeMap, sc.joinPairs, &sc.opScratch)
		default:
			pairs, ok, err = columnbatch.JoinEncodedDictStripes(build, j.spec.DimCol, stripe, j.spec.FactCol, columnbatch.JoinInner, &sc.codeMap, sc.joinPairs, &sc.opScratch)
		}
		if err != nil {
			return err
		}
		if !ok {
			return errColumnarNeedFallback
		}
		sc.joinPairs = pairs
		// The small-dimension probe already filtered the build rows.
		if encoded && db.selOff >= 0 {
			n := 0
			for _, pair := range pairs {
				if pair.BuildRow < uint32(db.rows) && j.coord.dimSelMap[db.selOff+int(pair.BuildRow)] {
					pairs[n] = pair
					n++
				}
			}
			pairs = pairs[:n]
		}
		if len(residual) == 0 {
			w.pairs += uint64(len(pairs))
		}
		if countOnly {
			for k := range w.single {
				w.single[k].count += int64(len(pairs))
			}
			continue
		}
		w.matched = append(w.matched, pairs...)
		offHeap.appendDimIndex(len(pairs), uint32(i))
	}
	if len(w.matched) == 0 {
		return nil
	}
	return j.consume(sc, offHeap, stripe, rows, residual)
}

// probeSmall builds the allowed plain keys once and probes the encoded fact
// block in one pass. Borrowed keys must be cleared before returning the batches.
func (j *compressedJoin) probeSmall(sc *CompressedExecScratch, db *joinDimBlock, stripe []byte, factRows int, sel []uint32, hasSel bool) ([]columnbatch.JoinPair, bool, error) {
	if db.rows > smallJoinDimensionRows || j.dimJoinSlot < 0 && db.joinOff < 0 {
		return nil, false, nil
	}
	batches, off, slot := j.coord.dimDecoded, db.decodedOff, j.dimJoinSlot
	if slot < 0 {
		batches, off, slot = j.coord.dimJoinCols, db.joinOff, 0
	}
	w := &sc.join
	w.dimBuildRows = w.dimBuildRows[:0]
	w.dimKeysI64 = w.dimKeysI64[:0]
	defer func() {
		clear(w.dimKeysBytes)
		w.dimKeysBytes = w.dimKeysBytes[:0]
	}()
	for row := 0; row < db.rows; row++ {
		if db.selOff >= 0 && !j.coord.dimSelMap[db.selOff+row] {
			continue
		}
		col := &batches[off+row/columnbatch.MaxBatchRows].Cols[slot]
		local := row % columnbatch.MaxBatchRows
		if col.IsNull(local) {
			continue
		}
		switch col.Type {
		case columnbatch.TypeBytes:
			w.dimKeysBytes = append(w.dimKeysBytes, col.Bytes(local))
		case columnbatch.TypeInt64, columnbatch.TypeDecimal:
			w.dimKeysI64 = append(w.dimKeysI64, col.I64[local])
		default:
			return nil, false, nil
		}
		w.dimBuildRows = append(w.dimBuildRows, uint32(row))
	}
	if len(w.dimBuildRows) == 0 {
		return sc.joinPairs[:0], true, nil
	}
	if len(w.dimKeysBytes) != 0 {
		return columnbatch.JoinSmallDimBytesToEncodedFact(stripe, j.spec.FactCol, w.dimKeysBytes, w.dimBuildRows, sel, hasSel, sc.joinPairs, &sc.opScratch)
	}
	if pairs, ok, err := columnbatch.JoinSmallDimInt64ToEncodedFact(stripe, j.spec.FactCol, w.dimKeysI64, w.dimBuildRows, sel, hasSel, sc.joinPairs, &sc.opScratch); err != nil || ok {
		return pairs, ok, err
	}
	return j.probeSmallInt64BloomFusion(sc, stripe, factRows, sel, hasSel)
}

func (j *compressedJoin) probeSmallInt64BloomFusion(sc *CompressedExecScratch, stripe []byte, factRows int, sel []uint32, hasSel bool) ([]columnbatch.JoinPair, bool, error) {
	w := &sc.join
	n := len(w.dimKeysI64)
	if n == 0 || factRows <= 0 {
		return sc.joinPairs[:0], true, nil
	}
	// Require unique build keys so OpHashProbeSlotI64 maps each FK to its exact BuildRow.
	seen := make(map[int64]struct{}, n)
	vals := make([]int64, n)
	for i, k := range w.dimKeysI64 {
		if _, dup := seen[k]; dup {
			return nil, false, nil
		}
		seen[k] = struct{}{}
		vals[i] = int64(w.dimBuildRows[i])
	}
	plan, ok := BuildStarJoinPlan([]StarJoinDimSpec{{Keys: w.dimKeysI64, Vals: vals}}, 0)
	if !ok {
		return nil, false, nil
	}
	j.coord.singleColIdx[0] = j.spec.FactCol
	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)

	out := sc.joinPairs[:0]
	for start := 0; start < factRows; start += columnbatch.MaxBatchRows {
		chunkRows := min(columnbatch.MaxBatchRows, factRows-start)
		if err := columnbatch.DecodeWideStripeChunkWithScratchInto(batch, stripe, start, chunkRows, j.coord.singleColIdx[:], &sc.opScratch); err != nil {
			return nil, false, nil
		}
		if batch.Rows == 0 || len(batch.Cols) == 0 || (batch.Cols[0].Type != columnbatch.TypeInt64 && batch.Cols[0].Type != columnbatch.TypeDecimal) {
			return nil, false, nil
		}
		fCol := &batch.Cols[0]
		var nulls []uint64
		if fCol.HasNulls() {
			nulls = fCol.Nulls
		}
		matched, err := plan.Filter([][]int64{fCol.I64[:batch.Rows]}, [][]uint64{nulls}, w.starScratch)
		if err != nil {
			return nil, false, nil
		}
		w.starScratch = matched
		for _, localPR := range matched {
			pr := uint32(start) + localPR
			if hasSel && !sortedContainsU32(sel, pr) {
				continue
			}
			if br, hit := plan.LookupPayload(0, fCol.I64[localPR]); hit {
				out = append(out, columnbatch.JoinPair{BuildRow: uint32(br), ProbeRow: pr})
			}
		}
	}
	return out, true, nil
}

func sortedContainsU32(s []uint32, x uint32) bool {
	lo, hi := 0, len(s)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s[mid] < x {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(s) && s[lo] == x
}

// StarJoinDimSpec describes one dimension build table for multi-table star-join
// fusion (up to exprjit.MaxProbeTables = 4 dimension tables).
type StarJoinDimSpec struct {
	Keys []int64
	Vals []int64 // optional; enables OpHashProbeSlotI64 payload lookup
}

// StarJoinPlan holds cache-line blocked Bloom filters (exprjit.BuildBlockedBloom)
// and open-addressed hash-probe tables (exprjit.BuildHashProbeTable) paired with
// fused IR programs using OpBloomProbe + OpHashProbeSlotExists/I64.
type StarJoinPlan struct {
	bloomBlocks   [exprjit.MaxProbeTables][]uint32
	bloomMask     [exprjit.MaxProbeTables]uint32
	probeKeys     [exprjit.MaxProbeTables][]int64
	probeVals     [exprjit.MaxProbeTables][]int64
	probeOccupied [exprjit.MaxProbeTables][]uint64
	numDims       int
	payloadSlot   int
	filterProg    *exprjit.Program
	countProg     *exprjit.Program
	sumProg       *exprjit.Program
}

// BuildStarJoinPlan builds a fused multi-table star-join plan for 1..4
// dimension tables. payloadSlot >= 0 enables OpHashProbeSlotI64 payload sums.
func BuildStarJoinPlan(dims []StarJoinDimSpec, payloadSlot int) (*StarJoinPlan, bool) {
	if len(dims) == 0 || len(dims) > exprjit.MaxProbeTables || payloadSlot >= len(dims) {
		return nil, false
	}
	p := &StarJoinPlan{numDims: len(dims), payloadSlot: payloadSlot}
	nodes := make([]exprjit.Node, 0, len(dims)*5+2)
	filterRoot := int32(-1)
	for slot, d := range dims {
		if len(d.Keys) == 0 {
			return nil, false
		}
		blocks, mask := exprjit.BuildBlockedBloom(d.Keys)
		pk, pv, occ := exprjit.BuildHashProbeTable(d.Keys, d.Vals)
		p.bloomBlocks[slot] = blocks
		p.bloomMask[slot] = mask
		p.probeKeys[slot] = pk
		p.probeVals[slot] = pv
		p.probeOccupied[slot] = occ

		fk := int32(len(nodes))
		nodes = append(nodes, exprjit.ColRef(uint8(slot)))
		bl := int32(len(nodes))
		nodes = append(nodes, exprjit.BloomProbe(uint8(slot), fk))
		hp := int32(len(nodes))
		nodes = append(nodes, exprjit.HashProbeSlotExists(uint8(slot), fk))
		andNode := int32(len(nodes))
		nodes = append(nodes, exprjit.Binary(exprjit.OpAnd, bl, hp))
		if filterRoot < 0 {
			filterRoot = andNode
		} else {
			next := int32(len(nodes))
			nodes = append(nodes, exprjit.Binary(exprjit.OpAnd, filterRoot, andNode))
			filterRoot = next
		}
	}
	p.filterProg = &exprjit.Program{
		Nodes:      nodes,
		NumCols:    len(dims),
		FilterNode: int(filterRoot),
		ValueNode:  -1,
		GroupCol:   -1,
		GroupCol2:  -1,
		Sink:       exprjit.SinkFilterIndices,
	}
	cp := *p.filterProg
	cp.Sink = exprjit.SinkCount
	p.countProg = &cp

	if payloadSlot >= 0 && p.probeVals[payloadSlot] != nil {
		sn := append([]exprjit.Node(nil), nodes...)
		valFK := int32(len(sn))
		sn = append(sn, exprjit.ColRef(uint8(payloadSlot)))
		valNode := len(sn)
		sn = append(sn, exprjit.HashProbeSlotI64(uint8(payloadSlot), valFK))
		p.sumProg = &exprjit.Program{
			Nodes:      sn,
			NumCols:    len(dims),
			FilterNode: int(filterRoot),
			ValueNode:  valNode,
			GroupCol:   -1,
			GroupCol2:  -1,
			Sink:       exprjit.SinkSumI64,
		}
	}
	return p, true
}

func (p *StarJoinPlan) bindInput(fkCols [][]int64, fkNulls [][]uint64, out []uint32) (exprjit.EvalInput, bool) {
	if p == nil || len(fkCols) < p.numDims {
		return exprjit.EvalInput{}, false
	}
	in := exprjit.EvalInput{
		RowCount:          len(fkCols[0]),
		ProbeSlotKeys:     p.probeKeys,
		ProbeSlotVals:     p.probeVals,
		ProbeSlotOccupied: p.probeOccupied,
		BloomBlocks:       p.bloomBlocks,
		BloomBlockMask:    p.bloomMask,
		OutIndices:        out,
	}
	for s := range p.numDims {
		in.Cols[s] = fkCols[s]
		if s < len(fkNulls) && len(fkNulls[s]) > 0 {
			in.ColNulls[s] = fkNulls[s]
		}
	}
	return in, true
}

// Filter returns fact row indices matching ALL dimension tables simultaneously
// via fused OpBloomProbe + OpHashProbeSlotExists execution.
func (p *StarJoinPlan) Filter(fkCols [][]int64, fkNulls [][]uint64, out []uint32) ([]uint32, error) {
	if len(fkCols) == 0 || len(fkCols[0]) == 0 {
		return out[:0], nil
	}
	out = resize(out, len(fkCols[0]))
	in, ok := p.bindInput(fkCols, fkNulls, out)
	if !ok {
		return out[:0], exprjit.ErrBounds
	}
	var res exprjit.EvalResult
	if err := sotaJITCache.Eval(p.filterProg, &in, &res); err != nil {
		return out[:0], err
	}
	return out[:res.Count], nil
}

// Count returns the exact number of fact rows matching ALL dimension tables.
func (p *StarJoinPlan) Count(fkCols [][]int64, fkNulls [][]uint64) (uint64, error) {
	if len(fkCols) == 0 || len(fkCols[0]) == 0 {
		return 0, nil
	}
	in, ok := p.bindInput(fkCols, fkNulls, nil)
	if !ok {
		return 0, exprjit.ErrBounds
	}
	var res exprjit.EvalResult
	if err := sotaJITCache.Eval(p.countProg, &in, &res); err != nil {
		return 0, err
	}
	return res.Count, nil
}

// SumPayload computes the fused star-join count and OpHashProbeSlotI64 payload
// sum in a single pass over the fact batch.
func (p *StarJoinPlan) SumPayload(fkCols [][]int64, fkNulls [][]uint64) (uint64, int64, error) {
	if p == nil || p.sumProg == nil {
		return 0, 0, exprjit.ErrInvalidIR
	}
	if len(fkCols) == 0 || len(fkCols[0]) == 0 {
		return 0, 0, nil
	}
	in, ok := p.bindInput(fkCols, fkNulls, nil)
	if !ok {
		return 0, 0, exprjit.ErrBounds
	}
	var res exprjit.EvalResult
	if err := sotaJITCache.Eval(p.sumProg, &in, &res); err != nil {
		return 0, 0, err
	}
	return res.Count, res.Sum, nil
}

// LookupPayload probes dimension slot for key's payload in O(1).
func (p *StarJoinPlan) LookupPayload(slot int, key int64) (int64, bool) {
	if p == nil || slot < 0 || slot >= p.numDims || p.probeVals[slot] == nil {
		return 0, false
	}
	keys := p.probeKeys[slot]
	occ := p.probeOccupied[slot]
	if len(keys) == 0 {
		return 0, false
	}
	mask := uint64(len(keys) - 1)
	idx := exprjit.HashMix64(uint64(key)) & mask
	for {
		if (occ[idx>>6] & (uint64(1) << (idx & 63))) == 0 {
			return 0, false
		}
		if keys[idx] == key {
			return p.probeVals[slot][idx], true
		}
		idx = (idx + 1) & mask
	}
}

// factDecoder follows ordered matches, decoding either a sparse selection or
// one chunk at a time. Consecutive pairs may refer to the same probe row.
type factDecoder struct {
	sc         *CompressedExecScratch
	stripe     []byte
	cols       []int
	rows       int
	batch      *columnbatch.Batch
	chunkStart int
	sparse     []uint32
	index      int
}

func (f *factDecoder) decodeSparse() error {
	w := &f.sc.join
	sel := w.probeSel[:0]
	for _, pair := range w.matched {
		if len(sel) == 0 || sel[len(sel)-1] != pair.ProbeRow {
			sel = append(sel, pair.ProbeRow)
		}
	}
	w.probeSel, f.sparse = sel, sel
	f.batch = f.sc.ensureDecodeBatch()
	return columnbatch.DecodeSelectedRowsInto(f.batch, f.stripe, sel, f.cols, &f.sc.opScratch)
}

func (f *factDecoder) row(probe uint32) (int, error) {
	if f.sparse != nil {
		for f.sparse[f.index] < probe {
			f.index++
		}
		return f.index, nil
	}
	start := int(probe) / columnbatch.MaxBatchRows * columnbatch.MaxBatchRows
	if start != f.chunkStart {
		n := min(columnbatch.MaxBatchRows, f.rows-start)
		f.batch = f.sc.ensureDecodeBatch()
		if err := columnbatch.DecodeWideStripeChunkWithScratchInto(f.batch, f.stripe, start, n, f.cols, &f.sc.opScratch); err != nil {
			return 0, err
		}
		f.chunkStart = start
	}
	return int(probe) - start, nil
}

func (j *compressedJoin) consume(sc *CompressedExecScratch, offHeap *joinOffHeapScratch, stripe []byte, rows int, residual []CompressedPredicate) error {
	w := &sc.join
	f := factDecoder{sc: sc, stripe: stripe, cols: j.factOutCols, rows: rows, chunkStart: -1}
	if len(residual) > 0 {
		f.cols = j.coord.factCols
	}
	if len(f.cols) > 0 {
		offHeap.sortMatches(w.matched)
		if len(residual) == 0 && len(w.matched) <= rows/4 {
			if err := f.decodeSparse(); err != nil {
				return err
			}
		}
	}
	for i, pair := range w.matched {
		var local int
		if len(f.cols) > 0 {
			var err error
			local, err = f.row(pair.ProbeRow)
			if err != nil {
				return err
			}
		}
		if len(residual) > 0 {
			if !evalResidualRow(f.batch, local, f.cols, residual) {
				continue
			}
			w.pairs++
		}
		db := &j.coord.dimBlocks[offHeap.dimIndexAt(i)]
		row := joinInputRow{join: j, fact: &f, factRow: local, buildRow: int(pair.BuildRow), block: db}
		if !row.emit(w) {
			return errColumnarNeedFallback
		}
	}
	return nil
}

type joinInputRow struct {
	join              *compressedJoin
	fact              *factDecoder
	block             *joinDimBlock
	factRow, buildRow int
}

func (r *joinInputRow) columnSlot(side uint8, slot int) (*columnbatch.Column, int) {
	if side == 1 {
		dim := r.join.coord
		b := dim.dimDecoded[r.block.decodedOff+r.buildRow/columnbatch.MaxBatchRows]
		return &b.Cols[slot], r.buildRow % columnbatch.MaxBatchRows
	}
	return &r.fact.batch.Cols[slot], r.factRow
}

func (r *joinInputRow) emit(w *joinExecScratch) bool {
	spec := r.join.spec
	outSlots := r.join.outSlots
	if !r.join.aggregate {
		for i, out := range spec.Outputs {
			col, local := r.columnSlot(out.Side, outSlots[i])
			kv, ok := cloneJoinKeyVal(col, local, &w.arena)
			if !ok {
				return false
			}
			w.projVals = append(w.projVals, kv)
		}
		return true
	}

	aggs := w.single
	if spec.Grouped {
		col, local := r.columnSlot(spec.GroupSide, r.join.groupSlot)
		kv, ok := cloneJoinKeyVal(col, local, &w.arena)
		if !ok {
			return false
		}
		h := hashJoinKeyVal(kv, w.arena)
		idx, _ := joinFindOrInsertGroup(&w.groups, &w.groupAggs, &w.groupTab, w.arena, nil, w.arena, kv, h, spec.Outputs)
		aggs = w.groupAggs[w.groups[idx].aggStart:]
	}
	for i, out := range spec.Outputs {
		switch out.Kind {
		case JoinOutputGroupKey:
		case JoinOutputCountStar:
			aggs[i].count++
		default:
			col, local := r.columnSlot(out.Side, outSlots[i])
			if !aggs[i].accumulateJoinRow(out.Kind, col, local) {
				return false
			}
		}
	}
	return true
}
