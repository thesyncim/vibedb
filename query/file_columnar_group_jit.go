package query

import (
	"cmp"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	vcsbGroupInitHashCap  = 1024
	vcsbGroupMaxHashCap   = 1 << 19 // 524,288 (>= 2x vcsbCacheMaxRows)
	vcsbGroupMaxRetainCap = 1 << 18 // 262,144 max retained hash capacity in pool
)

type vcsbGroupMultiAggScratch struct {
	hashKeys       []int64
	hashKeys2      []int64
	hashCounts     []uint64
	hashTouched    []uint32
	hashAggVals    [exprjit.MaxAggs][]int64
	hashAggCounts  [exprjit.MaxAggs][]uint64
	hashAggArgRows [exprjit.MaxAggs][]int64
	order          []int32
}

func isArgAgg(op exprjit.AggOp) bool {
	return op == exprjit.AggArgMaxI64 || op == exprjit.AggArgMinI64
}

var vcsbGroupMultiAggPool = memlife.NewPool(
	func() *vcsbGroupMultiAggScratch { return &vcsbGroupMultiAggScratch{} },
	func(gs *vcsbGroupMultiAggScratch) bool {
		return cap(gs.hashKeys) <= vcsbGroupMaxRetainCap && cap(gs.hashAggCounts[0]) <= vcsbGroupMaxRetainCap
	},
)

func (gs *vcsbGroupMultiAggScratch) ensureAggBufs(size, nAggs int, aggOps []exprjit.AggOp) {
	for ai := range nAggs {
		if cap(gs.hashAggCounts[ai]) < size {
			gs.hashAggCounts[ai] = make([]uint64, size)
		} else {
			gs.hashAggCounts[ai] = gs.hashAggCounts[ai][:size]
		}
		if aggOps[ai] != exprjit.AggCount {
			if cap(gs.hashAggVals[ai]) < size {
				gs.hashAggVals[ai] = make([]int64, size)
			} else {
				gs.hashAggVals[ai] = gs.hashAggVals[ai][:size]
			}
		}
		if isArgAgg(aggOps[ai]) {
			if cap(gs.hashAggArgRows[ai]) < size {
				gs.hashAggArgRows[ai] = make([]int64, size)
			} else {
				gs.hashAggArgRows[ai] = gs.hashAggArgRows[ai][:size]
			}
		}
	}
}

func (gs *vcsbGroupMultiAggScratch) ensureHashBufs(hCap, nAggs int, needKey2 bool, aggOps []exprjit.AggOp) {
	if cap(gs.hashKeys) < hCap {
		gs.hashKeys = make([]int64, hCap)
	} else {
		gs.hashKeys = gs.hashKeys[:hCap]
	}
	if needKey2 {
		if cap(gs.hashKeys2) < hCap {
			gs.hashKeys2 = make([]int64, hCap)
		} else {
			gs.hashKeys2 = gs.hashKeys2[:hCap]
		}
	}
	if cap(gs.hashCounts) < hCap {
		gs.hashCounts = make([]uint64, hCap)
	} else {
		gs.hashCounts = gs.hashCounts[:hCap]
	}
	if cap(gs.hashTouched) < hCap {
		gs.hashTouched = make([]uint32, hCap)
	} else {
		gs.hashTouched = gs.hashTouched[:hCap]
	}
	gs.ensureAggBufs(hCap, nAggs, aggOps)
}

func (gs *vcsbGroupMultiAggScratch) clearFull(n, nAggs int, aggOps []exprjit.AggOp, clearHashCounts bool) {
	if clearHashCounts {
		clear(gs.hashCounts[:n])
	}
	for ai := range nAggs {
		clear(gs.hashAggCounts[ai][:n])
		if aggOps[ai] != exprjit.AggCount {
			clear(gs.hashAggVals[ai][:n])
		}
		if isArgAgg(aggOps[ai]) {
			clear(gs.hashAggArgRows[ai][:n])
		}
	}
}

func (gs *vcsbGroupMultiAggScratch) clearTouched(touched []uint32, nAggs int, aggOps []exprjit.AggOp) {
	for _, slot := range touched {
		gs.hashCounts[slot] = 0
		for ai := range nAggs {
			gs.hashAggCounts[ai][slot] = 0
			if aggOps[ai] != exprjit.AggCount {
				gs.hashAggVals[ai][slot] = 0
			}
			if isArgAgg(aggOps[ai]) {
				gs.hashAggArgRows[ai][slot] = 0
			}
		}
	}
}

type vcsbGroupMultiAggSpec struct {
	nGroupCols     int
	groupColIdx    [2]int
	groupTypes     [2]columnbatch.ColType
	groupScales    [2]int8
	groupDictViews [2][]exprjit.StringView16
	groupDictArena [2][]byte
	uuidGroup      bool
	uuidLoColIdx   int
	colAggSlot     [exprjit.MaxAggs]int
	colValIdx      [exprjit.MaxAggs]int
	aggOps         [exprjit.MaxAggs]exprjit.AggOp
	nAggs          int
	presenceSlot   int
	hasSumF64      bool
	nonGroupMask   uint32
}

func (spec *vcsbGroupMultiAggSpec) compareGroupKey(slot int, a, b int64) int {
	if views := spec.groupDictViews[slot]; views != nil {
		return vcsbStrViewCompare(views[a], views[b], spec.groupDictArena[slot])
	}
	return cmp.Compare(a, b)
}

func (spec *vcsbGroupMultiAggSpec) compareGroupKeyPair(slot int, a1, a2, b1, b2 int64) int {
	if spec.uuidGroup && slot == 0 {
		if c := cmp.Compare(a1, b1); c != 0 {
			return c
		}
		return cmp.Compare(a2, b2)
	}
	return spec.compareGroupKey(slot, a1, b1)
}

func (p *plan) matchColumnarGroupMultiAgg() bool {
	if p == nil || !p.grouped ||
		len(p.columns) == 0 || len(p.columns) > exprjit.MaxAggs {
		return false
	}
	nGrp := len(p.groupCols)
	if nGrp != 1 && nGrp != 2 {
		return false
	}
	if len(p.groupPostOrder) > 0 {
		for _, ord := range p.groupPostOrder {
			if ord.colIdx < 0 || ord.colIdx >= len(p.columns) {
				return false
			}
		}
	} else {
		for _, o := range p.order {
			if o.slot < 0 || o.slot >= nGrp {
				return false
			}
		}
	}
	for _, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if pc.slot < 0 || pc.slot >= nGrp {
				return false
			}
		case aggCount:
			if pc.value >= 0 && pc.value >= len(p.valuePaths) {
				return false
			}
		case aggSum, aggAvg, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func collectVCSBGroupMultiAggCols(
	p *plan, sc *fileColumnarScratch, projCols []int,
	s *vcsbJITScratch, nCols *int, nWhereCols int, spec *vcsbGroupMultiAggSpec,
) bool {
	spec.nonGroupMask = 0
	for i := range nWhereCols {
		spec.nonGroupMask |= uint32(1) << uint(i)
	}
	spec.nGroupCols = len(p.groupCols)
	for gi, vp := range p.groupCols {
		if vp < 0 || vp >= len(sc.valToBatch) {
			return false
		}
		gSlot := sc.valToBatch[vp]
		if gSlot < 0 || gSlot >= len(projCols) {
			return false
		}
		idx, ok := internVCSBValSlot(s, nCols, gSlot)
		if !ok {
			return false
		}
		spec.groupColIdx[gi] = idx
	}
	spec.nAggs = 0
	spec.presenceSlot = -1
	for ci, pc := range p.columns {
		spec.colAggSlot[ci] = -1
		spec.colValIdx[ci] = -1
		switch pc.agg {
		case aggNone:
			continue
		case aggCount:
			if pc.value < 0 {
				if spec.presenceSlot < 0 {
					spec.presenceSlot = spec.nAggs
				}
				spec.colAggSlot[ci] = spec.nAggs
				spec.nAggs++
				continue
			}
			vSlot := sc.valToBatch[pc.value]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false
			}
			idx, ok := internVCSBValSlot(s, nCols, vSlot)
			if !ok {
				return false
			}
			spec.nonGroupMask |= uint32(1) << uint(idx)
			spec.colValIdx[ci] = idx
			spec.colAggSlot[ci] = spec.nAggs
			spec.nAggs++
		case aggSum, aggAvg, aggMin, aggMax:
			vSlot := sc.numToBatch[pc.num]
			if vSlot < 0 || vSlot >= len(projCols) {
				return false
			}
			idx, ok := internVCSBValSlot(s, nCols, vSlot)
			if !ok {
				return false
			}
			spec.nonGroupMask |= uint32(1) << uint(idx)
			spec.colValIdx[ci] = idx
			spec.colAggSlot[ci] = spec.nAggs
			spec.nAggs++
		default:
			return false
		}
	}
	return spec.nAggs > 0
}

func bindVCSBCachedGroupCols(
	p *plan, s *vcsbJITScratch, cols []*vcsbCachedCol, spec *vcsbGroupMultiAggSpec,
) bool {
	var groupMask uint32
	for gi := range spec.nGroupCols {
		groupMask |= uint32(1) << uint(spec.groupColIdx[gi])
	}
	nStr := 0
	s.strAllASCII = 0
	for i, c := range cols {
		bit := uint32(1) << uint(i)
		s.strColSlot[i] = -1
		s.scales[i] = 0
		switch c.colType {
		case columnbatch.TypeInt64, columnbatch.TypeDecimal, columnbatch.TypeBool:
			s.types[i] = c.colType
			s.scales[i] = c.scale
			s.in.Cols[i] = c.vals
			if c.hasNulls {
				s.in.ColNulls[i] = c.nulls
			} else {
				s.in.ColNoNullMask |= bit
			}
			for gi := range spec.nGroupCols {
				if spec.groupColIdx[gi] == i {
					spec.groupTypes[gi] = c.colType
					spec.groupScales[gi] = c.scale
				}
			}
		case columnbatch.TypeFloat64:
			if c.hasNaN {
				return false
			}
			s.types[i] = columnbatch.TypeFloat64
			s.in.F64Cols[i] = c.f64
			if c.hasNulls {
				s.in.ColNulls[i] = c.nulls
			} else {
				s.in.ColNoNullMask |= bit
			}
		case columnbatch.TypeBytes:
			isGroup := groupMask&bit != 0
			isNonGroup := spec.nonGroupMask&bit != 0
			if !isGroup && !isNonGroup {
				return false
			}
			if isGroup {
				if c.hasNulls || len(p.groupOrders) != 0 {
					return false
				}
				usedUUID := false
				if spec.nGroupCols == 1 && len(cols) < exprjit.MaxCols && len(c.strViews) > 0 && c.strViews[0].Len == 36 {
					var buf [exprjit.StringView16MaxInline]byte
					if _, _, ok := parseVCSBCanonicalUUID(vcsbStrViewBytes(c.strViews[0], c.strArena, &buf)); ok {
						if hi, lo, uok := c.ensureUUID(); uok {
							loIdx := len(cols)
							if s.nColsUsed > loIdx {
								loIdx = s.nColsUsed
							}
							if loIdx < exprjit.MaxCols {
								s.types[i] = columnbatch.TypeBytes
								s.in.Cols[i] = hi
								s.in.Cols[loIdx] = lo
								s.in.ColNoNullMask |= (uint32(1) << uint(i)) | (uint32(1) << uint(loIdx))
								s.bytesMode[i] = vcsbBytesUUID
								s.uuidLoIdx[i] = int8(loIdx)
								s.nColsUsed = loIdx + 1
								spec.groupTypes[0] = columnbatch.TypeBytes
								spec.uuidGroup = true
								spec.uuidLoColIdx = loIdx
								usedUUID = true
							}
						}
					}
				}
				if !usedUUID {
					codes, views, ok := c.ensureGroupDict()
					if !ok {
						return false
					}
					s.types[i] = columnbatch.TypeInt64
					s.in.Cols[i] = codes
					s.in.ColNoNullMask |= bit
					s.bytesMode[i] = vcsbBytesDict
					for gi := range spec.nGroupCols {
						if spec.groupColIdx[gi] == i {
							spec.groupTypes[gi] = columnbatch.TypeBytes
							spec.groupDictViews[gi] = views
							spec.groupDictArena[gi] = c.strArena
						}
					}
				}
			}
			if isNonGroup {
				if nStr >= exprjit.MaxStrViewCols {
					return false
				}
				s.types[i] = columnbatch.TypeBytes
				s.strColSlot[i] = int8(nStr)
				s.in.StrViewCols[nStr] = c.strViews
				s.in.StrViewArenas[nStr] = c.strArena
				if c.hasNulls {
					s.in.StrViewNulls[nStr] = c.nulls
				}
				if c.allASCII {
					s.strAllASCII |= uint8(1) << uint(nStr)
				}
				nStr++
			}
		default:
			return false
		}
	}
	return true
}

func validateVCSBGroupMultiAggCols(
	p *plan, spec *vcsbGroupMultiAggSpec, types []columnbatch.ColType, cols []*vcsbCachedCol,
) (anyAggNulls bool, ok bool) {
	for gi := range spec.nGroupCols {
		c := cols[spec.groupColIdx[gi]]
		if (!isVCSBInt64Like(c.colType) && c.colType != columnbatch.TypeBytes) || c.hasNulls {
			return false, false
		}
	}
	for ci, pc := range p.columns {
		idx := spec.colValIdx[ci]
		if idx < 0 {
			continue
		}
		c := cols[idx]
		t := types[idx]
		if c.hasNulls {
			anyAggNulls = true
		}
		switch pc.agg {
		case aggSum, aggAvg:
			if t != columnbatch.TypeInt64 && t != columnbatch.TypeDecimal && t != columnbatch.TypeFloat64 {
				return false, false
			}
			if (t == columnbatch.TypeInt64 || t == columnbatch.TypeDecimal) && !c.safeSum {
				return false, false
			}
			if t == columnbatch.TypeFloat64 && (c.hasNaN || c.hasInf) {
				return false, false
			}
		case aggMin, aggMax:
			if t != columnbatch.TypeInt64 && t != columnbatch.TypeDecimal && t != columnbatch.TypeFloat64 {
				return false, false
			}
			if t == columnbatch.TypeFloat64 && (c.hasNaN || c.hasInf) {
				return false, false
			}
		}
	}
	return anyAggNulls, true
}

func buildVCSBGroupAggSpecs(
	p *plan, b *vcsbExprBuilder, spec *vcsbGroupMultiAggSpec,
	types []columnbatch.ColType, dst []exprjit.AggSpec,
) bool {
	for ci, pc := range p.columns {
		ai := spec.colAggSlot[ci]
		if ai < 0 {
			continue
		}
		if pc.agg == aggCount && pc.value < 0 {
			dst[ai] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
			spec.aggOps[ai] = exprjit.AggCount
			continue
		}
		idx := spec.colValIdx[ci]
		t := types[idx]
		op, ok := aggSpecOp(pc.agg, t)
		if !ok {
			return false
		}
		vn, ok := b.emitColRefCached(idx, t)
		if !ok {
			return false
		}
		dst[ai] = exprjit.AggSpec{Op: op, ValueNode: vn}
		spec.aggOps[ai] = op
		if op == exprjit.AggSumF64 {
			spec.hasSumF64 = true
		}
	}
	return true
}

func scanDenseGroupBound(keys []int64, denseCap int) (maxKey int, dense bool) {
	capU := uint64(denseCap)
	for _, k := range keys {
		if uint64(k) >= capU {
			return 0, false
		}
		if int(k) > maxKey {
			maxKey = int(k)
		}
	}
	return maxKey, true
}

func compareVCSBGroupPostAgg(
	kind aggKind, t columnbatch.ColType,
	cntA, cntB uint64, valA, valB int64, dir Direction,
) int {
	switch kind {
	case aggCount:
		return compareOrderedInt64(int64(cntA), int64(cntB), dir)
	case aggSum, aggMin, aggMax:
		if cntA == 0 || cntB == 0 {
			return compareOrderedNulls(cntA == 0, cntB == 0, dir)
		}
		if t == columnbatch.TypeFloat64 {
			return compareOrderedFloat64(math.Float64frombits(uint64(valA)), math.Float64frombits(uint64(valB)), dir)
		}
		return compareOrderedInt64(valA, valB, dir)
	case aggAvg:
		if cntA == 0 || cntB == 0 {
			return compareOrderedNulls(cntA == 0, cntB == 0, dir)
		}
		if t == columnbatch.TypeFloat64 {
			return compareOrderedFloat64(
				math.Float64frombits(uint64(valA))/float64(cntA),
				math.Float64frombits(uint64(valB))/float64(cntB),
				dir,
			)
		}
		return compareOrderedRatioI64(valA, int64(cntA), valB, int64(cntB), dir)
	default:
		return 0
	}
}

func (p *plan) hasVCSBSumF64Overflow(
	gs *vcsbGroupMultiAggScratch, spec *vcsbGroupMultiAggSpec,
	types []columnbatch.ColType, order []int32, checkRows int,
) bool {
	if !spec.hasSumF64 {
		return false
	}
	for ci, pc := range p.columns {
		if (pc.agg != aggSum && pc.agg != aggAvg) || types[spec.colValIdx[ci]] != columnbatch.TypeFloat64 {
			continue
		}
		ai := spec.colAggSlot[ci]
		counts := gs.hashAggCounts[ai]
		vals := gs.hashAggVals[ai]
		for row := range checkRows {
			sl := order[row]
			if counts[sl] > 0 && math.IsInf(math.Float64frombits(uint64(vals[sl])), 0) {
				return true
			}
		}
	}
	return false
}

func (p *plan) emitVCSBGroupMultiAgg(
	e *Exec, gs *vcsbGroupMultiAggScratch, spec *vcsbGroupMultiAggSpec,
	types []columnbatch.ColType, scales []int8, isDense bool,
) (bool, error) {
	order := gs.order
	postOrdered := len(p.groupPostOrder) > 0
	keys1 := gs.hashKeys
	keys2 := gs.hashKeys2
	keyOf := func(sl int32, slot int) int64 {
		if isDense {
			return int64(sl)
		}
		if slot == 0 {
			return keys1[sl]
		}
		return keys2[sl]
	}

	if postOrdered && p.hasVCSBSumF64Overflow(gs, spec, types, order, len(order)) {
		return false, nil
	}

	start := 0
	outRows := len(order)
	if postOrdered {
		cmpPost := func(a, b int32) int {
			for _, ord := range p.groupPostOrder {
				pc := p.columns[ord.colIdx]
				var c int
				if pc.agg == aggNone {
					if spec.uuidGroup && pc.slot == 0 {
						c = applyOrderDir(spec.compareGroupKeyPair(0, keys1[a], keys2[a], keys1[b], keys2[b]), ord.dir)
					} else {
						c = applyOrderDir(spec.compareGroupKey(pc.slot, keyOf(a, pc.slot), keyOf(b, pc.slot)), ord.dir)
					}
				} else {
					ai := spec.colAggSlot[ord.colIdx]
					var t columnbatch.ColType
					var va, vb int64
					if pc.agg != aggCount {
						t = types[spec.colValIdx[ord.colIdx]]
						vals := gs.hashAggVals[ai]
						va, vb = vals[a], vals[b]
					}
					counts := gs.hashAggCounts[ai]
					c = compareVCSBGroupPostAgg(pc.agg, t, counts[a], counts[b], va, vb, ord.dir)
				}
				if c != 0 {
					return c
				}
			}
			return cmp.Compare(a, b)
		}
		if p.groupPostHasLimit && p.groupPostOffset <= columnarMaxTopNLimit && p.groupPostLimit <= columnarMaxTopNLimit-p.groupPostOffset {
			if k := p.groupPostOffset + p.groupPostLimit; k > 0 && k < len(order) {
				order = topNFunc(order, k, cmpPost)
				gs.order = order
			}
		}
		if len(order) > 1 {
			slices.SortFunc(order, cmpPost)
		}
		start = min(p.groupPostOffset, len(order))
		end := len(order)
		if p.groupPostHasLimit && p.groupPostLimit < end-start {
			end = start + p.groupPostLimit
		}
		outRows = end - start
	} else {
		if (!isDense || spec.groupDictViews[0] != nil || spec.uuidGroup) && len(p.order) > 0 && len(order) > 1 {
			slices.SortFunc(order, func(a, b int32) int {
				for _, o := range p.order {
					var c int
					if spec.uuidGroup && o.slot == 0 {
						c = spec.compareGroupKeyPair(0, keys1[a], keys2[a], keys1[b], keys2[b])
					} else {
						c = spec.compareGroupKey(o.slot, keyOf(a, o.slot), keyOf(b, o.slot))
					}
					if c != 0 {
						return applyOrderDir(c, o.dir)
					}
				}
				return cmp.Compare(a, b)
			})
		}
		if p.hasLimit && p.limit < outRows {
			outRows = p.limit
		}
		if p.hasVCSBSumF64Overflow(gs, spec, types, order, outRows) {
			return false, nil
		}
	}

	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return true, err
	}
	if postOrdered {
		r.applyGroupPostHeaders(p.groupPostHeaders)
	}
	var inlineBuf [exprjit.StringView16MaxInline]byte
	for ci, pc := range p.columns {
		cells := r.Columns[ci].Cells
		if pc.agg == aggNone {
			slot := pc.slot
			if spec.uuidGroup && slot == 0 {
				var ubuf [36]byte
				for row := range outRows {
					sl := order[start+row]
					formatVCSBUUID(&ubuf, keys1[sl], keys2[sl])
					copied := r.fileData.appendBytes(ubuf[:])
					cells[row] = Cell{kind: TypeString, text: byteview.String(copied)}
				}
			} else if views := spec.groupDictViews[slot]; views != nil {
				arena := spec.groupDictArena[slot]
				for row := range outRows {
					k := keyOf(order[start+row], slot)
					copied := r.fileData.appendBytes(vcsbStrViewBytes(views[k], arena, &inlineBuf))
					cells[row] = Cell{kind: TypeString, text: byteview.String(copied)}
				}
			} else if spec.groupTypes[slot] == columnbatch.TypeBool {
				for row := range outRows {
					k := keyOf(order[start+row], slot)
					cells[row] = columnarBoolCell(k != 0)
				}
			} else if spec.groupTypes[slot] == columnbatch.TypeDecimal {
				gScale := spec.groupScales[slot]
				for row := range outRows {
					k := keyOf(order[start+row], slot)
					cells[row] = columnarDecimalCell(k, gScale, r)
				}
			} else {
				for row := range outRows {
					k := keyOf(order[start+row], slot)
					cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(k)}
				}
			}
			continue
		}
		ai := spec.colAggSlot[ci]
		counts := gs.hashAggCounts[ai]
		if pc.agg == aggCount {
			for row := range outRows {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: counts[order[start+row]]}
			}
			continue
		}
		vals := gs.hashAggVals[ai]
		valIdx := spec.colValIdx[ci]
		t := types[valIdx]
		scale := scales[valIdx]
		for row := range outRows {
			sl := order[start+row]
			cnt := counts[sl]
			if cnt == 0 {
				cells[row] = nullCell()
				continue
			}
			if t == columnbatch.TypeFloat64 {
				fv := math.Float64frombits(uint64(vals[sl]))
				if pc.agg == aggAvg {
					cells[row] = columnarFloatAvgCell(fv, int64(cnt))
				} else {
					cells[row] = Cell{kind: TypeNumber, word: uint64(vals[sl])}
				}
			} else if t == columnbatch.TypeDecimal {
				if pc.agg == aggAvg {
					acc := aggAcc{
						smallCoeff: vals[sl],
						smallScale: -int64(scale),
						dscale:     int32(max(int64(scale), 0)),
						numN:       int(cnt),
					}
					cell, err := e.Workspace.exactAverageCell(&acc)
					if err != nil {
						return true, err
					}
					cells[row] = r.ownFileCell(cell)
				} else {
					cells[row] = columnarDecimalCell(vals[sl], scale, r)
				}
			} else if pc.agg == aggAvg {
				acc := aggAcc{smallCoeff: vals[sl], numN: int(cnt)}
				cell, err := e.Workspace.exactAverageCell(&acc)
				if err != nil {
					return true, err
				}
				cells[row] = r.ownFileCell(cell)
			} else {
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(vals[sl])}
			}
		}
	}
	r.RowCount = outRows
	if postOrdered {
		e.Workspace.setColumnarGroupOrdered(p)
	}
	return true, nil
}

func (p *plan) runVCSBDenseGroupMultiAgg(
	e *Exec, s *vcsbJITScratch, gs *vcsbGroupMultiAggScratch,
	spec *vcsbGroupMultiAggSpec, nodes []exprjit.Node, nCols, filtNode int,
	aggSpecs []exprjit.AggSpec, denseLimit int,
) (bool, error) {
	nAggs := spec.nAggs
	gs.ensureAggBufs(vcsbDenseGroupCap, nAggs, spec.aggOps[:nAggs])
	defer gs.clearFull(denseLimit, nAggs, spec.aggOps[:nAggs], false)

	for ai := range nAggs {
		s.in.HashAggCounts[ai] = gs.hashAggCounts[ai][:vcsbDenseGroupCap]
		if spec.aggOps[ai] != exprjit.AggCount {
			s.in.HashAggVals[ai] = gs.hashAggVals[ai][:vcsbDenseGroupCap]
		}
		if isArgAgg(spec.aggOps[ai]) {
			s.in.HashAggArgRows[ai] = gs.hashAggArgRows[ai][:vcsbDenseGroupCap]
		}
	}
	prog := exprjit.Program{
		Nodes:      nodes,
		NumCols:    nCols,
		FilterNode: filtNode,
		ValueNode:  -1,
		GroupCol:   spec.groupColIdx[0],
		MaxGroups:  vcsbDenseGroupCap,
		Sink:       exprjit.SinkGroupMultiAgg,
		FloatMode:  exprjit.FloatStrict,
		Aggs:       aggSpecs[:nAggs],
	}
	s.res = exprjit.EvalResult{}
	if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
		return false, nil
	}

	order := gs.order[:0]
	desc := len(p.groupPostOrder) == 0 && len(p.order) == 1 && p.order[0].dir.descending() && spec.groupDictViews[0] == nil
	checkAll := spec.presenceSlot < 0
	var pres []uint64
	if !checkAll {
		pres = gs.hashAggCounts[spec.presenceSlot]
	}
	collect := func(g int) {
		present := false
		if !checkAll {
			present = pres[g] > 0
		} else {
			for ai := range nAggs {
				if gs.hashAggCounts[ai][g] > 0 {
					present = true
					break
				}
			}
		}
		if present {
			order = append(order, int32(g))
		}
	}
	if desc {
		for g := denseLimit - 1; g >= 0; g-- {
			collect(g)
		}
	} else {
		for g := range denseLimit {
			collect(g)
		}
	}
	gs.order = order
	return p.emitVCSBGroupMultiAgg(e, gs, spec, s.types[:nCols], s.scales[:nCols], true)
}

func (p *plan) runVCSBHashGroupMultiAgg(
	e *Exec, s *vcsbJITScratch, gs *vcsbGroupMultiAggScratch,
	spec *vcsbGroupMultiAggSpec, nodes []exprjit.Node, nCols, filtNode int,
	aggSpecs []exprjit.AggSpec,
) (bool, error) {
	nAggs := spec.nAggs
	needKey2 := spec.nGroupCols == 2 || spec.uuidGroup
	groupCol2 := spec.groupColIdx[1]
	if spec.uuidGroup {
		groupCol2 = spec.uuidLoColIdx
	}
	hCap := vcsbGroupInitHashCap
	if cap(gs.hashKeys) >= vcsbGroupInitHashCap {
		hCap = cap(gs.hashKeys)
		if hCap&(hCap-1) != 0 {
			hCap = vcsbGroupInitHashCap
		}
	}
	for {
		gs.ensureHashBufs(hCap, nAggs, needKey2, spec.aggOps[:nAggs])
		s.in.HashKeys = gs.hashKeys[:hCap]
		if needKey2 {
			s.in.HashKeys2 = gs.hashKeys2[:hCap]
		} else {
			s.in.HashKeys2 = nil
		}
		s.in.HashCounts = gs.hashCounts[:hCap]
		s.in.HashTouched = gs.hashTouched[:hCap]
		for ai := range nAggs {
			s.in.HashAggCounts[ai] = gs.hashAggCounts[ai][:hCap]
			if spec.aggOps[ai] != exprjit.AggCount {
				s.in.HashAggVals[ai] = gs.hashAggVals[ai][:hCap]
			}
			if isArgAgg(spec.aggOps[ai]) {
				s.in.HashAggArgRows[ai] = gs.hashAggArgRows[ai][:hCap]
			}
		}
		prog := exprjit.Program{
			Nodes:        nodes,
			NumCols:      nCols,
			FilterNode:   filtNode,
			ValueNode:    -1,
			GroupCol:     spec.groupColIdx[0],
			HasGroupCol2: needKey2,
			Sink:         exprjit.SinkHashGroupMultiAgg,
			FloatMode:    exprjit.FloatStrict,
			Aggs:         aggSpecs[:nAggs],
		}
		if needKey2 {
			prog.GroupCol2 = groupCol2
		}
		s.res = exprjit.EvalResult{}
		if err := getVCSBInstantJIT().Eval(&prog, &s.in, &s.res); err != nil {
			gs.clearFull(hCap, nAggs, spec.aggOps[:nAggs], true)
			return false, nil
		}
		if !s.res.HashOverflow {
			break
		}
		gs.clearFull(hCap, nAggs, spec.aggOps[:nAggs], true)
		if hCap >= vcsbGroupMaxHashCap {
			return false, nil
		}
		hCap <<= 1
	}

	touchedValid := int(s.res.HashTouchedLen) <= len(gs.hashTouched)
	if touchedValid {
		defer gs.clearTouched(gs.hashTouched[:s.res.HashTouchedLen], nAggs, spec.aggOps[:nAggs])
	} else {
		defer gs.clearFull(hCap, nAggs, spec.aggOps[:nAggs], true)
	}
	order := gs.order[:0]
	if touchedValid {
		for _, sl := range gs.hashTouched[:s.res.HashTouchedLen] {
			order = append(order, int32(sl))
		}
	} else {
		for sl := range hCap {
			if gs.hashCounts[sl] > 0 {
				order = append(order, int32(sl))
			}
		}
	}
	gs.order = order
	return p.emitVCSBGroupMultiAgg(e, gs, spec, s.types[:nCols], s.scales[:nCols], false)
}

func (p *plan) tryRunFileColumnarGroupMultiAggJIT(
	e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats,
) (bool, error) {
	if !p.matchColumnarGroupMultiAgg() {
		return false, nil
	}
	if len(p.groupPostOrder) > 0 && p.groupPostHasLimit && p.groupPostLimit == 0 {
		r := &e.Result
		if err := r.prepare(p, 0); err != nil {
			return true, err
		}
		r.applyGroupPostHeaders(p.groupPostHeaders)
		r.RowCount = 0
		e.Workspace.setColumnarGroupOrdered(p)
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}
	if len(p.groupPostOrder) == 0 && p.hasLimit && p.limit == 0 {
		if err := e.Result.prepare(p, 0); err != nil {
			return true, err
		}
		e.finishFileColumnarStats(stats, 1, len(projCols), 0, 0, 0)
		return true, nil
	}
	s := vcsbJITPool.Get()
	defer vcsbJITPool.Put(s)

	var spec vcsbGroupMultiAggSpec
	var physBuf [exprjit.MaxCols]int
	var aggSpecs [exprjit.MaxAggs]exprjit.AggSpec

	nCols := 0
	if p.where != nil && !collectVCSBWhereSlots(p.where, sc.valToBatch, s.slots[:], &nCols) {
		return false, nil
	}
	nWhereCols := nCols
	if !collectVCSBGroupMultiAggCols(p, sc, projCols, s, &nCols, nWhereCols, &spec) {
		return false, nil
	}
	if !resolveVCSBPhysCols(s.slots[:nCols], projCols, physBuf[:nCols]) {
		return false, nil
	}
	cols := s.cols[:nCols]
	batches, peakRows, hit := lookupVCSBCachedColsN(snapshot, physBuf[:nCols], cols)
	if !hit {
		return false, nil
	}
	defer releaseVCSBCols(cols)
	if !bindVCSBCachedGroupCols(p, s, cols, &spec) {
		return false, nil
	}
	anyAggNulls, ok := validateVCSBGroupMultiAggCols(p, &spec, s.types[:nCols], cols)
	if !ok {
		return false, nil
	}
	switch s.types[0] {
	case columnbatch.TypeFloat64:
		s.in.RowCount = len(s.in.F64Cols[0])
	case columnbatch.TypeBytes:
		s.in.RowCount = len(cols[0].strViews)
	default:
		s.in.RowCount = len(s.in.Cols[0])
	}
	if s.in.RowCount == 0 {
		return false, nil
	}

	b := newVCSBExprBuilder(sc.valToBatch, s.slots[:nCols], s.types[:nCols], nCols, s.nodesBuf[:], &s.in)
	b.attachVCSBScratch(s, cols)
	filtNode := -1
	if p.where != nil {
		fn, ok := b.lower(p.where)
		if !ok {
			return false, nil
		}
		filtNode = int(fn)
	}
	if !buildVCSBGroupAggSpecs(p, &b, &spec, s.types[:nCols], aggSpecs[:]) {
		return false, nil
	}
	if len(b.nodes) == 0 {
		// vibeexpr.Verify requires at least one IR node even for unfiltered
		// COUNT(*)-only GROUP BY queries; emit one unreferenced ColRef(0).
		if _, ok := b.push(exprjit.ColRef(0)); !ok {
			return false, nil
		}
	}

	useDense := false
	denseLimit := 0
	if spec.nGroupCols == 1 && !spec.uuidGroup {
		var maxKey int
		var denseOK bool
		if views := spec.groupDictViews[0]; views != nil {
			if len(views) > 0 && len(views) <= vcsbDenseGroupCap {
				maxKey, denseOK = len(views)-1, true
			}
		} else if spec.groupTypes[0] == columnbatch.TypeBool {
			maxKey, denseOK = 1, true
		} else {
			maxKey, denseOK = scanDenseGroupBound(cols[spec.groupColIdx[0]].vals, vcsbDenseGroupCap)
		}
		if denseOK {
			if !anyAggNulls || spec.presenceSlot >= 0 {
				useDense, denseLimit = true, maxKey+1
			} else if spec.nAggs < exprjit.MaxAggs {
				spec.presenceSlot = spec.nAggs
				aggSpecs[spec.nAggs] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
				spec.aggOps[spec.nAggs] = exprjit.AggCount
				spec.nAggs++
				useDense, denseLimit = true, maxKey+1
			}
		}
	}

	gs := vcsbGroupMultiAggPool.Get()
	defer vcsbGroupMultiAggPool.Put(gs)

	var handled bool
	var err error
	if useDense {
		handled, err = p.runVCSBDenseGroupMultiAgg(e, s, gs, &spec, b.nodes, b.effectiveNumCols(), filtNode, aggSpecs[:], denseLimit)
	} else {
		handled, err = p.runVCSBHashGroupMultiAgg(e, s, gs, &spec, b.nodes, b.effectiveNumCols(), filtNode, aggSpecs[:])
	}
	if !handled || err != nil {
		return handled, err
	}
	e.finishFileColumnarStats(stats, 1, len(projCols), uint64(s.in.RowCount), batches, peakRows)
	return true, nil
}

// --- Partitioned Top-1 / DISTINCT ON via vibeexpr AggArgMaxI64 / AggArgMinI64 ---

// vcsbGroupTop1Row holds the winning row for one partition key under
// AggArgMaxI64 (DESC) or AggArgMinI64 (ASC). Ties break to the lowest rowID.
type vcsbGroupTop1Row struct {
	key   int64
	key2  int64
	score int64
	rowID int64
}

// vcsbGroupTop1Input configures a grouped Top-1 reduction over columnar slices.
type vcsbGroupTop1Input struct {
	groupKeys   []int64
	groupKeys2  []int64 // optional composite second key
	scores      []int64
	scoreNulls  []uint64 // optional LSB-first null bitmap (1 = NULL, skipped)
	desc        bool     // true = AggArgMaxI64 (DESC), false = AggArgMinI64 (ASC)
	denseCap    int      // 0 uses vcsbDenseGroupCap; < 0 disables dense path
	rowBase     int      // global row index offset for tie-breaking across batches
	filterNodes []exprjit.Node
	filterNode  int // -1 = no filter
	numCols     int
	groupCol    int
	groupCol2   int
	scoreCol    int
	cols        [exprjit.MaxCols][]int64
	colNulls    [exprjit.MaxCols][]uint64
}

// evalVCSBGroupTop1Simple runs a single-key grouped Top-1 (DISTINCT ON (k) ...
// ORDER BY k, sort_col [ASC|DESC]) using vibeexpr v0.8.0 AggArgMaxI64 /
// AggArgMinI64 with exact lowest-rowID tie-breaking and NULL-score skipping.
// Falls back to Go cleanly when native JIT is disabled or unavailable.
func evalVCSBGroupTop1Simple(
	dst []vcsbGroupTop1Row,
	groupKeys, scores []int64,
	scoreNulls []uint64,
	desc bool,
	rowBase int,
) ([]vcsbGroupTop1Row, bool, error) {
	in := vcsbGroupTop1Input{
		groupKeys:  groupKeys,
		scores:     scores,
		scoreNulls: scoreNulls,
		desc:       desc,
		rowBase:    rowBase,
		filterNode: -1,
		numCols:    2,
		groupCol:   0,
		scoreCol:   1,
	}
	return evalVCSBGroupTop1(dst, &in)
}

// evalVCSBGroupTop1 runs a 1- or 2-column partitioned Top-1 reduction over
// in using SinkGroupMultiAgg (dense non-negative keys) or
// SinkHashGroupMultiAgg (general/composite keys) with AggArgMaxI64 or
// AggArgMinI64. Reuses vcsbGroupMultiAggPool for zero warm allocations.
func evalVCSBGroupTop1(
	dst []vcsbGroupTop1Row,
	in *vcsbGroupTop1Input,
) ([]vcsbGroupTop1Row, bool, error) {
	dst = dst[:0]
	nRows := len(in.groupKeys)
	if nRows == 0 || len(in.scores) < nRows {
		return dst, nRows == 0, nil
	}
	hasKey2 := len(in.groupKeys2) >= nRows
	if !exprjit.NativeJITSupported() {
		return evalVCSBGroupTop1GoFallback(dst, in), false, nil
	}
	aggOp := exprjit.AggArgMinI64
	if in.desc {
		aggOp = exprjit.AggArgMaxI64
	}
	groupCol := in.groupCol
	scoreCol := in.scoreCol
	groupCol2 := in.groupCol2
	numCols := in.numCols
	if numCols == 0 {
		groupCol = 0
		scoreCol = 1
		numCols = 2
		if hasKey2 {
			groupCol2 = 2
			numCols = 3
		}
	}
	var ei exprjit.EvalInput
	ei.RowCount = nRows
	ei.RowBase = in.rowBase
	for c := range numCols {
		ei.Cols[c] = in.cols[c]
		ei.ColNulls[c] = in.colNulls[c]
		if len(in.colNulls[c]) == 0 {
			ei.ColNoNullMask |= uint32(1) << uint(c)
		}
	}
	ei.Cols[groupCol] = in.groupKeys[:nRows]
	ei.ColNulls[groupCol] = nil
	ei.ColNoNullMask |= uint32(1) << uint(groupCol)
	ei.Cols[scoreCol] = in.scores[:nRows]
	if len(in.scoreNulls) > 0 {
		ei.ColNulls[scoreCol] = in.scoreNulls
		ei.ColNoNullMask &^= uint32(1) << uint(scoreCol)
	} else {
		ei.ColNulls[scoreCol] = nil
		ei.ColNoNullMask |= uint32(1) << uint(scoreCol)
	}
	if hasKey2 {
		ei.Cols[groupCol2] = in.groupKeys2[:nRows]
		ei.ColNulls[groupCol2] = nil
		ei.ColNoNullMask |= uint32(1) << uint(groupCol2)
	}

	var nodesBuf [exprjit.MaxOps]exprjit.Node
	nNodes := copy(nodesBuf[:], in.filterNodes)
	scoreNode := int32(nNodes)
	nodesBuf[nNodes] = exprjit.ColRef(uint8(scoreCol))
	nNodes++
	aggSpecs := [1]exprjit.AggSpec{{Op: aggOp, ValueNode: scoreNode}}
	aggOps := [1]exprjit.AggOp{aggOp}
	filtNode := in.filterNode
	if len(in.filterNodes) == 0 {
		filtNode = -1
	}

	gs := vcsbGroupMultiAggPool.Get()
	defer vcsbGroupMultiAggPool.Put(gs)

	denseCap := in.denseCap
	if denseCap == 0 {
		denseCap = vcsbDenseGroupCap
	}
	if !hasKey2 && denseCap > 0 {
		if maxKey, ok := scanDenseGroupBound(in.groupKeys[:nRows], denseCap); ok {
			limit := maxKey + 1
			gs.ensureAggBufs(denseCap, 1, aggOps[:])
			defer gs.clearFull(limit, 1, aggOps[:], false)
			ei.HashAggCounts[0] = gs.hashAggCounts[0][:denseCap]
			ei.HashAggVals[0] = gs.hashAggVals[0][:denseCap]
			ei.HashAggArgRows[0] = gs.hashAggArgRows[0][:denseCap]
			prog := exprjit.Program{
				Nodes:      nodesBuf[:nNodes],
				NumCols:    numCols,
				FilterNode: filtNode,
				ValueNode:  -1,
				GroupCol:   groupCol,
				MaxGroups:  denseCap,
				Sink:       exprjit.SinkGroupMultiAgg,
				FloatMode:  exprjit.FloatStrict,
				Aggs:       aggSpecs[:],
			}
			var res exprjit.EvalResult
			if err := getVCSBInstantJIT().Eval(&prog, &ei, &res); err == nil {
				counts := gs.hashAggCounts[0]
				vals := gs.hashAggVals[0]
				argRows := gs.hashAggArgRows[0]
				for g := range limit {
					if counts[g] == 0 {
						continue
					}
					dst = append(dst, vcsbGroupTop1Row{
						key:   int64(g),
						score: vals[g],
						rowID: argRows[g],
					})
				}
				return dst, true, nil
			}
		}
	}

	hCap := vcsbGroupInitHashCap
	if cap(gs.hashKeys) >= vcsbGroupInitHashCap && cap(gs.hashKeys)&(cap(gs.hashKeys)-1) == 0 {
		hCap = cap(gs.hashKeys)
	}
	var res exprjit.EvalResult
	for {
		gs.ensureHashBufs(hCap, 1, hasKey2, aggOps[:])
		ei.HashKeys = gs.hashKeys[:hCap]
		if hasKey2 {
			ei.HashKeys2 = gs.hashKeys2[:hCap]
		} else {
			ei.HashKeys2 = nil
		}
		ei.HashCounts = gs.hashCounts[:hCap]
		ei.HashTouched = gs.hashTouched[:hCap]
		ei.HashAggCounts[0] = gs.hashAggCounts[0][:hCap]
		ei.HashAggVals[0] = gs.hashAggVals[0][:hCap]
		ei.HashAggArgRows[0] = gs.hashAggArgRows[0][:hCap]
		prog := exprjit.Program{
			Nodes:        nodesBuf[:nNodes],
			NumCols:      numCols,
			FilterNode:   filtNode,
			ValueNode:    -1,
			GroupCol:     groupCol,
			HasGroupCol2: hasKey2,
			Sink:         exprjit.SinkHashGroupMultiAgg,
			FloatMode:    exprjit.FloatStrict,
			Aggs:         aggSpecs[:],
		}
		if hasKey2 {
			prog.GroupCol2 = groupCol2
		}
		res = exprjit.EvalResult{}
		if err := getVCSBInstantJIT().Eval(&prog, &ei, &res); err != nil {
			gs.clearFull(hCap, 1, aggOps[:], true)
			return evalVCSBGroupTop1GoFallback(dst, in), false, nil
		}
		if !res.HashOverflow {
			break
		}
		gs.clearFull(hCap, 1, aggOps[:], true)
		if hCap >= vcsbGroupMaxHashCap {
			return evalVCSBGroupTop1GoFallback(dst, in), false, nil
		}
		hCap <<= 1
	}

	touchedValid := int(res.HashTouchedLen) <= len(gs.hashTouched)
	if touchedValid {
		defer gs.clearTouched(gs.hashTouched[:res.HashTouchedLen], 1, aggOps[:])
	} else {
		defer gs.clearFull(hCap, 1, aggOps[:], true)
	}
	counts := gs.hashAggCounts[0]
	vals := gs.hashAggVals[0]
	argRows := gs.hashAggArgRows[0]
	if touchedValid {
		for _, sl := range gs.hashTouched[:res.HashTouchedLen] {
			if counts[sl] == 0 {
				continue
			}
			row := vcsbGroupTop1Row{key: gs.hashKeys[sl], score: vals[sl], rowID: argRows[sl]}
			if hasKey2 {
				row.key2 = gs.hashKeys2[sl]
			}
			dst = append(dst, row)
		}
		return dst, true, nil
	}
	for sl := range hCap {
		if counts[sl] == 0 {
			continue
		}
		row := vcsbGroupTop1Row{key: gs.hashKeys[sl], score: vals[sl], rowID: argRows[sl]}
		if hasKey2 {
			row.key2 = gs.hashKeys2[sl]
		}
		dst = append(dst, row)
	}
	return dst, true, nil
}

// evalVCSBGroupTop1GoFallback is the portable Go reference implementation for
// grouped Top-1 matching AggArgMaxI64 / AggArgMinI64 semantics (NULL scores
// skipped, ties broken by lowest global rowID).
func evalVCSBGroupTop1GoFallback(dst []vcsbGroupTop1Row, in *vcsbGroupTop1Input) []vcsbGroupTop1Row {
	dst = dst[:0]
	nRows := len(in.groupKeys)
	hasKey2 := len(in.groupKeys2) >= nRows
	hasNulls := len(in.scoreNulls) > 0
	type keyPair struct{ k1, k2 int64 }
	idxByKey := make(map[keyPair]int, min(nRows, 256))
	for r := range nRows {
		if hasNulls && (in.scoreNulls[r>>6]>>(uint(r)&63))&1 != 0 {
			continue
		}
		kp := keyPair{k1: in.groupKeys[r]}
		if hasKey2 {
			kp.k2 = in.groupKeys2[r]
		}
		score := in.scores[r]
		rowID := int64(in.rowBase + r)
		if pos, ok := idxByKey[kp]; ok {
			cur := &dst[pos]
			better := (!in.desc && score < cur.score) || (in.desc && score > cur.score)
			tie := score == cur.score && rowID < cur.rowID
			if better || tie {
				cur.score = score
				cur.rowID = rowID
			}
			continue
		}
		idxByKey[kp] = len(dst)
		dst = append(dst, vcsbGroupTop1Row{key: kp.k1, key2: kp.k2, score: score, rowID: rowID})
	}
	return dst
}
