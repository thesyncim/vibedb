package query

import (
	"bytes"
	"encoding/binary"
	"math/bits"
)

// UVecAggState holds exact per-group aggregates for COUNT, SUM, MIN, MAX, AVG,
// and exact COUNT(DISTINCT). 100% pointer-free (noscan).
type UVecAggState struct {
	Count         uint64
	ValCount      uint64
	DistinctCount uint64
	SumInt        int64
	MinInt        int64
	MaxInt        int64
	SumF64        float64
	MinF64        float64
	MaxF64        float64
}

// Avg returns the exact arithmetic mean for the group (0 when ValCount == 0).
func (a UVecAggState) Avg() float64 {
	if a.ValCount == 0 {
		return 0
	}
	return a.SumF64 / float64(a.ValCount)
}

func uvecMatchTag8(ctrl uint64, tag uint8) uint64 {
	x := ctrl ^ (uvecSWAROnes * uint64(tag))
	return ^(((x & uvecSWARLows) + uvecSWARLows) | x) & uvecCtrlEmpty
}

func uvecNextGroupCount(distinctEst int) int {
	distinctEst = max(distinctEst, 1)
	needSlots := (uint64(distinctEst)*uvecMaxLoadDen + uvecMaxLoadNum - 1) / uvecMaxLoadNum
	needGroups := (needSlots + uvecGroupWidth - 1) / uvecGroupWidth
	groups := 1
	for uint64(groups) < needGroups {
		groups <<= 1
	}
	return groups
}

func uvecFillCtrlEmpty(ctrls []uint64) {
	for i := range ctrls {
		ctrls[i] = uvecCtrlEmpty
	}
}

func uvecPlaceSlot(ctrls []uint64, slots []uint32, groupMask, h uint64, entryID uint32) {
	tag := uint8((h >> 32) & 0x7f)
	g := h & groupMask
	for {
		cw := ctrls[g]
		if emp := cw & uvecCtrlEmpty; emp != 0 {
			lane := bits.TrailingZeros64(emp) >> 3
			shift := uint(lane * 8)
			ctrls[g] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
			slots[int(g*uvecGroupWidth)+lane] = entryID
			return
		}
		g = (g + 1) & groupMask
	}
}

func uvecAllocTable(groups int) (ctrls []uint64, slots []uint32, mask uint64, limit int) {
	totalSlots := groups * uvecGroupWidth
	ctrls = make([]uint64, groups)
	uvecFillCtrlEmpty(ctrls)
	slots = make([]uint32, totalSlots)
	return ctrls, slots, uint64(groups - 1), (totalSlots * uvecMaxLoadNum) / uvecMaxLoadDen
}

// uvecDistinctTable tracks unique (groupID, valKeyBytes) entries in a flat
// 100% noscan 8-way SWAR hash table for exact COUNT(DISTINCT).
type uvecDistinctTable struct {
	ctrls     []uint64
	slots     []uint32 // 1-based entry index
	groupMask uint64
	count     int
	limit     int

	entGroup []uint32
	entOff   []uint32
	entLen   []uint32
	entHash  []uint64
	arena    []byte
}

func (d *uvecDistinctTable) reset(est int) {
	groups := uvecNextGroupCount(max(est, 16))
	totalSlots := groups * uvecGroupWidth
	if cap(d.ctrls) < groups {
		d.ctrls = make([]uint64, groups)
	} else {
		d.ctrls = d.ctrls[:groups]
	}
	uvecFillCtrlEmpty(d.ctrls)
	if cap(d.slots) < totalSlots {
		d.slots = make([]uint32, totalSlots)
	} else {
		d.slots = d.slots[:totalSlots]
		clear(d.slots)
	}
	d.groupMask = uint64(groups - 1)
	d.count = 0
	d.limit = (totalSlots * uvecMaxLoadNum) / uvecMaxLoadDen
	d.entGroup = d.entGroup[:0]
	d.entOff = d.entOff[:0]
	d.entLen = d.entLen[:0]
	d.entHash = d.entHash[:0]
	d.arena = d.arena[:0]
}

func (d *uvecDistinctTable) grow() {
	d.ctrls, d.slots, d.groupMask, d.limit = uvecAllocTable(max(len(d.ctrls)*2, 1))
	for i := range d.count {
		uvecPlaceSlot(d.ctrls, d.slots, d.groupMask, d.entHash[i], uint32(i+1))
	}
}

func (d *uvecDistinctTable) add(groupID uint32, valBytes []byte) bool {
	h := uvecHashBytes(valBytes, uvecHashSeed^uint64(groupID)*uvecHashK2)
	tag := uint8((h >> 32) & 0x7f)
	g := h & d.groupMask
	for {
		cw := d.ctrls[g]
		m := uvecMatchTag8(cw, tag)
		for m != 0 {
			lane := bits.TrailingZeros64(m) >> 3
			m &= m - 1
			eid := d.slots[int(g*uvecGroupWidth)+lane] - 1
			if d.entGroup[eid] == groupID &&
				d.entHash[eid] == h &&
				int(d.entLen[eid]) == len(valBytes) &&
				bytes.Equal(d.arena[d.entOff[eid]:d.entOff[eid]+d.entLen[eid]], valBytes) {
				return false
			}
		}
		if emp := cw & uvecCtrlEmpty; emp != 0 {
			if d.count >= d.limit {
				d.grow()
				g = h & d.groupMask
				continue
			}
			lane := bits.TrailingZeros64(emp) >> 3
			shift := uint(lane * 8)
			d.ctrls[g] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
			off := uint32(len(d.arena))
			d.arena = append(d.arena, valBytes...)
			d.entGroup = append(d.entGroup, groupID)
			d.entOff = append(d.entOff, off)
			d.entLen = append(d.entLen, uint32(len(valBytes)))
			d.entHash = append(d.entHash, h)
			d.count++
			d.slots[int(g*uvecGroupWidth)+lane] = uint32(d.count)
			return true
		}
		g = (g + 1) & d.groupMask
	}
}

// UniversalGroupBy is a 100% pointer-free (noscan) 8-way SWAR composite
// multi-key hash aggregation table supporting arbitrary combinations of
// int64, float64, GermanString, date, timestamp, and nullable keys.
// Not safe for concurrent use by multiple goroutines.
type UniversalGroupBy struct {
	ctrls     []uint64
	slots     []uint32 // 1-based group index
	groupMask uint64
	limit     int

	KeyOff   []uint32
	KeyLen   []uint32
	KeyHash  []uint64
	KeyArena []byte
	Aggs     []UVecAggState

	trackDistinct bool
	distinct      uvecDistinctTable

	keyScratch [256]byte
	keyBuf     []byte
	valScratch [16]byte
	strBuf     [UVecShortMax]byte
}

// NewUniversalGroupBy constructs a reusable composite GROUP BY table sized for
// capHint distinct groups.
func NewUniversalGroupBy(capHint int, trackDistinct bool) *UniversalGroupBy {
	g := &UniversalGroupBy{trackDistinct: trackDistinct}
	g.Reset(capHint)
	return g
}

// Len returns the number of distinct composite groups.
func (g *UniversalGroupBy) Len() int { return len(g.Aggs) }

// Reset clears all groups while retaining all flat slabs for 0 B/0 warm reuse.
func (g *UniversalGroupBy) Reset(capHint int) {
	capHint = max(capHint, 16)
	if len(g.ctrls) == 0 || capHint > g.limit {
		groups := uvecNextGroupCount(capHint)
		totalSlots := groups * uvecGroupWidth
		if cap(g.ctrls) < groups {
			g.ctrls = make([]uint64, groups)
		} else {
			g.ctrls = g.ctrls[:groups]
		}
		if cap(g.slots) < totalSlots {
			g.slots = make([]uint32, totalSlots)
		} else {
			g.slots = g.slots[:totalSlots]
		}
		g.groupMask = uint64(groups - 1)
		g.limit = (totalSlots * uvecMaxLoadNum) / uvecMaxLoadDen
	}
	uvecFillCtrlEmpty(g.ctrls)
	clear(g.slots)
	g.KeyOff = g.KeyOff[:0]
	g.KeyLen = g.KeyLen[:0]
	g.KeyHash = g.KeyHash[:0]
	g.KeyArena = g.KeyArena[:0]
	g.Aggs = g.Aggs[:0]
	if g.trackDistinct {
		g.distinct.reset(capHint)
	}
}

func (g *UniversalGroupBy) grow() {
	g.ctrls, g.slots, g.groupMask, g.limit = uvecAllocTable(max(len(g.ctrls)*2, 1))
	for i := range len(g.Aggs) {
		uvecPlaceSlot(g.ctrls, g.slots, g.groupMask, g.KeyHash[i], uint32(i+1))
	}
}

// encodeRowKey writes canonical composite key bytes into g.keyBuf (NULL=0x00,
// non-NULL=0x01 + canonical payload) so NULL==NULL, -0.0==+0.0, and NaN==NaN.
func (g *UniversalGroupBy) encodeRowKey(keyCols []UVecReg, row int, strArena []byte) []byte {
	dst := g.keyScratch[:0]
	if len(g.keyBuf) > 0 {
		dst = g.keyBuf[:0]
	}
	for i := range keyCols {
		c := &keyCols[i]
		if c.Null.IsNull(row) {
			dst = append(dst, 0x00)
			continue
		}
		switch c.Kind {
		case UVecTypeFloat64:
			dst = binary.LittleEndian.AppendUint64(append(dst, 0x01), uvecCanonicalFloat64Bits(c.F64[row]))
		case UVecTypeString:
			sb := c.Str[row].Bytes(strArena, &g.strBuf)
			dst = binary.LittleEndian.AppendUint32(append(dst, 0x01), uint32(len(sb)))
			dst = append(dst, sb...)
		default:
			dst = binary.LittleEndian.AppendUint64(append(dst, 0x01), uint64(c.I64[row]))
		}
	}
	if len(dst) > len(g.keyScratch) {
		g.keyBuf = dst
	}
	return dst
}

func (g *UniversalGroupBy) findOrInsertGroup(keyBytes []byte) uint32 {
	h := uvecHashBytes(keyBytes, uvecHashSeed)
	tag := uint8((h >> 32) & 0x7f)
	grp := h & g.groupMask
	for {
		cw := g.ctrls[grp]
		m := uvecMatchTag8(cw, tag)
		for m != 0 {
			lane := bits.TrailingZeros64(m) >> 3
			m &= m - 1
			gid := g.slots[int(grp*uvecGroupWidth)+lane] - 1
			if g.KeyHash[gid] == h &&
				int(g.KeyLen[gid]) == len(keyBytes) &&
				bytes.Equal(g.KeyArena[g.KeyOff[gid]:g.KeyOff[gid]+g.KeyLen[gid]], keyBytes) {
				return gid
			}
		}
		if emp := cw & uvecCtrlEmpty; emp != 0 {
			if len(g.Aggs) >= g.limit {
				g.grow()
				grp = h & g.groupMask
				continue
			}
			lane := bits.TrailingZeros64(emp) >> 3
			shift := uint(lane * 8)
			g.ctrls[grp] = (cw &^ (uint64(0xff) << shift)) | (uint64(tag) << shift)
			off := uint32(len(g.KeyArena))
			g.KeyArena = append(g.KeyArena, keyBytes...)
			g.KeyOff = append(g.KeyOff, off)
			g.KeyLen = append(g.KeyLen, uint32(len(keyBytes)))
			g.KeyHash = append(g.KeyHash, h)
			g.Aggs = append(g.Aggs, UVecAggState{})
			gid := uint32(len(g.Aggs) - 1)
			g.slots[int(grp*uvecGroupWidth)+lane] = gid + 1
			return gid
		}
		grp = (grp + 1) & g.groupMask
	}
}

// AddBatch aggregates up to 1,024 rows across arbitrary composite keyCols,
// optional valCol (nil for COUNT(*)), and optional selection vector sel.
// Warm calls execute with 0 B/op, 0 allocs/op.
func (g *UniversalGroupBy) AddBatch(keyCols []UVecReg, valCol *UVecReg, rows int, sel []uint16, strArena []byte) {
	if valCol == nil {
		if sel != nil {
			for _, r := range sel {
				gid := g.findOrInsertGroup(g.encodeRowKey(keyCols, int(r), strArena))
				g.Aggs[gid].Count++
			}
			return
		}
		for r := range rows {
			gid := g.findOrInsertGroup(g.encodeRowKey(keyCols, r, strArena))
			g.Aggs[gid].Count++
		}
		return
	}
	if sel != nil {
		for _, r := range sel {
			g.applyBatchValueRow(keyCols, valCol, int(r), strArena)
		}
		return
	}
	for r := range rows {
		g.applyBatchValueRow(keyCols, valCol, r, strArena)
	}
}

func (g *UniversalGroupBy) applyBatchValueRow(keyCols []UVecReg, valCol *UVecReg, r int, strArena []byte) {
	gid := g.findOrInsertGroup(g.encodeRowKey(keyCols, r, strArena))
	ag := &g.Aggs[gid]
	ag.Count++
	if valCol.Null.IsNull(r) {
		return
	}
	switch valCol.Kind {
	case UVecTypeFloat64:
		fv := valCol.F64[r]
		if ag.ValCount == 0 {
			ag.SumF64, ag.MinF64, ag.MaxF64 = fv, fv, fv
		} else {
			ag.SumF64 += fv
			ag.MinF64 = min(ag.MinF64, fv)
			ag.MaxF64 = max(ag.MaxF64, fv)
		}
		ag.ValCount++
		if g.trackDistinct {
			binary.LittleEndian.PutUint64(g.valScratch[:8], uvecCanonicalFloat64Bits(fv))
			if g.distinct.add(gid, g.valScratch[:8]) {
				ag.DistinctCount++
			}
		}
	case UVecTypeString:
		sb := valCol.Str[r].Bytes(strArena, &g.strBuf)
		ag.ValCount++
		if g.trackDistinct && g.distinct.add(gid, sb) {
			ag.DistinctCount++
		}
	default:
		iv := valCol.I64[r]
		fv := float64(iv)
		if ag.ValCount == 0 {
			ag.SumInt, ag.MinInt, ag.MaxInt = iv, iv, iv
			ag.SumF64, ag.MinF64, ag.MaxF64 = fv, fv, fv
		} else {
			ag.SumInt += iv
			ag.MinInt = min(ag.MinInt, iv)
			ag.MaxInt = max(ag.MaxInt, iv)
			ag.SumF64 += fv
			ag.MinF64 = min(ag.MinF64, fv)
			ag.MaxF64 = max(ag.MaxF64, fv)
		}
		ag.ValCount++
		if g.trackDistinct {
			binary.LittleEndian.PutUint64(g.valScratch[:8], uint64(iv))
			if g.distinct.add(gid, g.valScratch[:8]) {
				ag.DistinctCount++
			}
		}
	}
}

// Lookup returns the aggregate state for the composite key encoded by keyCols[row].
func (g *UniversalGroupBy) Lookup(keyCols []UVecReg, row int, strArena []byte) (UVecAggState, bool) {
	kb := g.encodeRowKey(keyCols, row, strArena)
	h := uvecHashBytes(kb, uvecHashSeed)
	tag := uint8((h >> 32) & 0x7f)
	grp := h & g.groupMask
	for {
		cw := g.ctrls[grp]
		m := uvecMatchTag8(cw, tag)
		for m != 0 {
			lane := bits.TrailingZeros64(m) >> 3
			m &= m - 1
			gid := g.slots[int(grp*uvecGroupWidth)+lane] - 1
			if g.KeyHash[gid] == h &&
				int(g.KeyLen[gid]) == len(kb) &&
				bytes.Equal(g.KeyArena[g.KeyOff[gid]:g.KeyOff[gid]+g.KeyLen[gid]], kb) {
				return g.Aggs[gid], true
			}
		}
		if cw&uvecCtrlEmpty != 0 {
			return UVecAggState{}, false
		}
		grp = (grp + 1) & g.groupMask
	}
}

func vecDictEqAndGroupSumU32(
	dcol, gcol []uint32,
	vcol []int64,
	dnulls, gnulls, vnulls []uint64,
	offset int,
	target uint32,
	noFilter bool,
	groupSums []int64,
	groupCounts []uint64,
	maxUsed int,
) (int, error) {
	n := len(gcol)
	gcap := uint32(min(len(groupSums), len(groupCounts)))
	if gcap > 0 {
		groupSums = groupSums[:gcap]
		groupCounts = groupCounts[:gcap]
	}
	var maxCode uint32
	if maxUsed > 0 {
		maxCode = uint32(maxUsed - 1)
	}
	if noFilter && gnulls == nil && vnulls == nil {
		if n > 0 {
			_ = gcol[n-1]
			_ = vcol[n-1]
		}
		i := 0
		for ; i+4 <= n; i += 4 {
			g0, g1, g2, g3 := gcol[i], gcol[i+1], gcol[i+2], gcol[i+3]
			if (g0 | g1 | g2 | g3) >= gcap {
				return maxUsed, ErrVecVMGroupDomainExceeded
			}
			maxCode = max(maxCode, g0, g1, g2, g3)
			groupSums[g0] += vcol[i]
			groupCounts[g0]++
			groupSums[g1] += vcol[i+1]
			groupCounts[g1]++
			groupSums[g2] += vcol[i+2]
			groupCounts[g2]++
			groupSums[g3] += vcol[i+3]
			groupCounts[g3]++
		}
		for ; i < n; i++ {
			g := gcol[i]
			if g >= gcap {
				return maxUsed, ErrVecVMGroupDomainExceeded
			}
			maxCode = max(maxCode, g)
			groupSums[g] += vcol[i]
			groupCounts[g]++
		}
		if n > 0 && int(maxCode)+1 > maxUsed {
			maxUsed = int(maxCode) + 1
		}
		return maxUsed, nil
	}
	if !noFilter && dnulls == nil && gnulls == nil && vnulls == nil {
		if n > 0 {
			_ = dcol[n-1]
			_ = gcol[n-1]
			_ = vcol[n-1]
		}
		hasAny := maxUsed > 0
		i := 0
		for ; i+8 <= n; i += 8 {
			d := dcol[i : i+8]
			m := vecBoolU64(d[0] == target) | (vecBoolU64(d[1] == target) << 1) |
				(vecBoolU64(d[2] == target) << 2) | (vecBoolU64(d[3] == target) << 3) |
				(vecBoolU64(d[4] == target) << 4) | (vecBoolU64(d[5] == target) << 5) |
				(vecBoolU64(d[6] == target) << 6) | (vecBoolU64(d[7] == target) << 7)
			if m == 0 {
				continue
			}
			for m != 0 {
				lane := bits.TrailingZeros64(m)
				m &= m - 1
				ri := i + lane
				g := gcol[ri]
				if g >= gcap {
					return maxUsed, ErrVecVMGroupDomainExceeded
				}
				maxCode = max(maxCode, g)
				hasAny = true
				groupSums[g] += vcol[ri]
				groupCounts[g]++
			}
		}
		for ; i < n; i++ {
			if dcol[i] != target {
				continue
			}
			g := gcol[i]
			if g >= gcap {
				return maxUsed, ErrVecVMGroupDomainExceeded
			}
			maxCode = max(maxCode, g)
			hasAny = true
			groupSums[g] += vcol[i]
			groupCounts[g]++
		}
		if hasAny && int(maxCode)+1 > maxUsed {
			maxUsed = int(maxCode) + 1
		}
		return maxUsed, nil
	}
	for i := range n {
		if !noFilter && ((dnulls != nil && vecIsNull(dnulls, offset+i)) || dcol[i] != target) {
			continue
		}
		if (gnulls != nil && vecIsNull(gnulls, offset+i)) || (vnulls != nil && vecIsNull(vnulls, offset+i)) {
			continue
		}
		g := gcol[i]
		if g >= gcap {
			return maxUsed, ErrVecVMGroupDomainExceeded
		}
		maxUsed = max(maxUsed, int(g)+1)
		groupSums[g] += vcol[i]
		groupCounts[g]++
	}
	return maxUsed, nil
}

func (vm *VecVM) execFilterAndTopKI64(op VecCmpOp, fcol, vcol []int64, fnulls, vnulls []uint64, offset int, target int64, k int, isMin bool) {
	n := min(len(fcol), len(vcol))
	if fnulls == nil && vnulls == nil {
		fcol, vcol = fcol[:n], vcol[:n]
		h := vm.topKHeap
		full := len(h) == k
		var cutVal int64
		if full {
			cutVal = h[0].Val
		}
		// Since rows arrive in strictly ascending RowID order (offset+i) and
		// ties break by ascending RowID, any candidate equal to the current
		// worst root value is strictly worse and can be rejected in registers.
		i := 0
		if !full {
			for ; i < n && len(h) < k; i++ {
				if vecCmpI64(op, fcol[i], target) {
					e := VecTopKEntry{Val: vcol[i], RowID: int64(offset + i)}
					h = append(h, e)
					j := len(h) - 1
					for j > 0 {
						p := (j - 1) >> 1
						if !vecTopKWorse(h[j], h[p], isMin) {
							break
						}
						h[j], h[p] = h[p], h[j]
						j = p
					}
				}
			}
			vm.topKHeap = h
			if len(h) == k {
				full = true
				cutVal = h[0].Val
			}
		}
		if !full || i >= n {
			return
		}
		replaceRoot := func(val, rowID int64) {
			e := VecTopKEntry{Val: val, RowID: rowID}
			h[0] = e
			j := 0
			for {
				l := (j << 1) + 1
				if l >= k {
					break
				}
				worst := l
				if r := l + 1; r < k && vecTopKWorse(h[r], h[l], isMin) {
					worst = r
				}
				if !vecTopKWorse(h[worst], e, isMin) {
					break
				}
				h[j] = h[worst]
				j = worst
			}
			h[j] = e
			cutVal = h[0].Val
		}
		if !isMin {
			switch op {
			case VecCmpGT:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] > target {
						replaceRoot(v, int64(offset+i))
					}
				}
			case VecCmpGE:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] >= target {
						replaceRoot(v, int64(offset+i))
					}
				}
			case VecCmpLT:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] < target {
						replaceRoot(v, int64(offset+i))
					}
				}
			case VecCmpLE:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] <= target {
						replaceRoot(v, int64(offset+i))
					}
				}
			case VecCmpEQ:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] == target {
						replaceRoot(v, int64(offset+i))
					}
				}
			case VecCmpNE:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] != target {
						replaceRoot(v, int64(offset+i))
					}
				}
			}
			return
		}
		switch op {
		case VecCmpGT:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] > target {
					replaceRoot(v, int64(offset+i))
				}
			}
		case VecCmpGE:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] >= target {
					replaceRoot(v, int64(offset+i))
				}
			}
		case VecCmpLT:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] < target {
					replaceRoot(v, int64(offset+i))
				}
			}
		case VecCmpLE:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] <= target {
					replaceRoot(v, int64(offset+i))
				}
			}
		case VecCmpEQ:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] == target {
					replaceRoot(v, int64(offset+i))
				}
			}
		case VecCmpNE:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] != target {
					replaceRoot(v, int64(offset+i))
				}
			}
		}
		return
	}
	for i := range n {
		if (fnulls != nil && vecIsNull(fnulls, offset+i)) || (vnulls != nil && vecIsNull(vnulls, offset+i)) {
			continue
		}
		if vecCmpI64(op, fcol[i], target) {
			vm.topKPush(vcol[i], int64(offset+i), k, isMin)
		}
	}
}
