package storeio

import "math"

// --- Compound multi-column SIMD leaf pruner ---

// LeafZoneOp identifies a predicate node in a LeafZoneExpr tree.
type LeafZoneOp uint8

const (
	LeafZoneOpAnd LeafZoneOp = iota + 1
	LeafZoneOpOr
	LeafZoneOpIntEq
	LeafZoneOpIntRange
	LeafZoneOpIntLt
	LeafZoneOpIntLe
	LeafZoneOpIntGt
	LeafZoneOpIntGe
	LeafZoneOpIntIn
	LeafZoneOpBytesEq
	LeafZoneOpBytesRange
	LeafZoneOpBytesIn
	LeafZoneOpIsNull
	LeafZoneOpNotNull
)

// LeafZoneExpr represents a single leaf predicate or compound AND/OR tree.
// Zero-alloc when callers keep slices/children in reusable storage.
type LeafZoneExpr struct {
	Op       LeafZoneOp
	Col      int
	Lo       int64
	Hi       int64
	LoIncl   bool
	HiIncl   bool
	IntVals  []int64
	ByteVal  []byte
	ByteLo   []byte
	ByteHi   []byte
	ByteVals [][]byte
	Children []LeafZoneExpr
}

// Helper constructors for concise predicate building.
func ZoneAnd(children ...LeafZoneExpr) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpAnd, Children: children}
}
func ZoneOr(children ...LeafZoneExpr) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpOr, Children: children}
}
func ZoneIntEq(col int, v int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntEq, Col: col, Lo: v, Hi: v, LoIncl: true, HiIncl: true}
}
func ZoneIntBetween(col int, lo, hi int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntRange, Col: col, Lo: lo, Hi: hi, LoIncl: true, HiIncl: true}
}
func ZoneIntRange(col int, lo, hi int64, loIncl, hiIncl bool) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntRange, Col: col, Lo: lo, Hi: hi, LoIncl: loIncl, HiIncl: hiIncl}
}
func ZoneIntLt(col int, v int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntLt, Col: col, Hi: v}
}
func ZoneIntLe(col int, v int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntLe, Col: col, Hi: v}
}
func ZoneIntGt(col int, v int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntGt, Col: col, Lo: v}
}
func ZoneIntGe(col int, v int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntGe, Col: col, Lo: v}
}
func ZoneIntIn(col int, vals []int64) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIntIn, Col: col, IntVals: vals}
}
func ZoneBytesEq(col int, v []byte) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpBytesEq, Col: col, ByteVal: v}
}
func ZoneBytesRange(col int, lo, hi []byte) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpBytesRange, Col: col, ByteLo: lo, ByteHi: hi}
}
func ZoneBytesIn(col int, vals [][]byte) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpBytesIn, Col: col, ByteVals: vals}
}
func ZoneIsNull(col int) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpIsNull, Col: col}
}
func ZoneNotNull(col int) LeafZoneExpr {
	return LeafZoneExpr{Op: LeafZoneOpNotNull, Col: col}
}

// LeafZonePruner holds reusable scratch buffers for zero-alloc compound OR/IN
// leaf pruning across concurrent readers.
type LeafZonePruner struct {
	intMasks  []uint64
	bytePfx   []uint64
	byteMasks []uint64
	orScratch []uint32
	orSeen    []uint64
}

// PruneLeavesInto evaluates expr against t and writes surviving candidate leaf
// IDs (sorted ascending, deduplicated) into dst[:n]. Safe with a fresh local
// LeafZonePruner or reuse via Pruner.PruneLeavesInto for 0 allocs/op on OR/IN.
func (t *LeafZoneTable) PruneLeavesInto(dst []uint32, expr LeafZoneExpr) []uint32 {
	var p LeafZonePruner
	return p.PruneLeavesInto(t, dst, expr)
}

// PruneLeavesInto evaluates expr against t using p's reusable buffers and
// returns surviving candidate leaf IDs (sorted ascending, deduplicated).
// Zero allocations warm for all operators including AND, OR, IN, BETWEEN, IS NULL.
func (p *LeafZonePruner) PruneLeavesInto(t *LeafZoneTable, dst []uint32, expr LeafZoneExpr) []uint32 {
	if t == nil || t.leaves == 0 {
		return dst[:0]
	}
	return p.evalAll(t, dst[:0], expr)
}

func (p *LeafZonePruner) evalAll(t *LeafZoneTable, dst []uint32, expr LeafZoneExpr) []uint32 {
	switch expr.Op {
	case LeafZoneOpAnd:
		if len(expr.Children) == 0 {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		dst = p.evalAll(t, dst[:0], expr.Children[0])
		for i := 1; i < len(expr.Children) && len(dst) > 0; i++ {
			dst = p.filterCands(t, dst, expr.Children[i])
		}
		return dst
	case LeafZoneOpOr:
		if len(expr.Children) == 0 {
			return dst[:0]
		}
		if len(expr.Children) == 1 {
			return p.evalAll(t, dst[:0], expr.Children[0])
		}
		words := (t.leaves + 63) >> 6
		p.orSeen = growSlice(p.orSeen[:0], words)[:words]
		clear(p.orSeen)
		for i := range expr.Children {
			cands := p.evalAll(t, p.orScratch[:0], expr.Children[i])
			p.orScratch = cands
			for _, id := range cands {
				p.orSeen[id>>6] |= uint64(1) << (id & 63)
			}
		}
		dst = dst[:0]
		for wi, w := range p.orSeen {
			for w != 0 {
				bit := w & -w
				id := wi*64 + bitsCountTrailingZeros64(w)
				if id < t.leaves {
					dst = append(dst, uint32(id))
				}
				w ^= bit
			}
		}
		return dst
	case LeafZoneOpIntEq:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		mask := zoneBloomMask(zoneHashUint64(uint64(expr.Lo)))
		return vzmFilterIntEqImpl(c.mins[:t.leaves], c.maxs[:t.leaves], c.blooms[:t.leaves], expr.Lo, mask, dst[:0])
	case LeafZoneOpIntRange:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		lo, hi, valid := normalizeClosedIntRange(expr.Lo, expr.Hi, expr.LoIncl, expr.HiIncl)
		if !valid {
			return dst[:0]
		}
		return vzmFilterIntRangeImpl(c.mins[:t.leaves], c.maxs[:t.leaves], lo, hi, dst[:0])
	case LeafZoneOpIntLt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		if expr.Hi == math.MinInt64 {
			return dst[:0]
		}
		return vzmFilterIntRangeImpl(c.mins[:t.leaves], c.maxs[:t.leaves], math.MinInt64, expr.Hi-1, dst[:0])
	case LeafZoneOpIntLe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		return vzmFilterIntRangeImpl(c.mins[:t.leaves], c.maxs[:t.leaves], math.MinInt64, expr.Hi, dst[:0])
	case LeafZoneOpIntGt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		if expr.Lo == math.MaxInt64 {
			return dst[:0]
		}
		return vzmFilterIntRangeImpl(c.mins[:t.leaves], c.maxs[:t.leaves], expr.Lo+1, math.MaxInt64, dst[:0])
	case LeafZoneOpIntGe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		return vzmFilterIntRangeImpl(c.mins[:t.leaves], c.maxs[:t.leaves], expr.Lo, math.MaxInt64, dst[:0])
	case LeafZoneOpIntIn:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		if len(expr.IntVals) == 0 {
			return dst[:0]
		}
		if len(expr.IntVals) == 1 {
			mask := zoneBloomMask(zoneHashUint64(uint64(expr.IntVals[0])))
			return vzmFilterIntEqImpl(c.mins[:t.leaves], c.maxs[:t.leaves], c.blooms[:t.leaves], expr.IntVals[0], mask, dst[:0])
		}
		envMin, envMax, masks := p.prepareIntIn(expr.IntVals)
		return vzmFilterIntInImpl(c.mins[:t.leaves], c.maxs[:t.leaves], c.blooms[:t.leaves], envMin, envMax, expr.IntVals, masks, dst[:0])
	case LeafZoneOpBytesEq:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		pfx := zoneBytesPrefix8(expr.ByteVal)
		mask := zoneBloomMask(zoneHashBytes(expr.ByteVal))
		return vzmFilterBytesEqImpl(c.min8s[:t.leaves], c.max8s[:t.leaves], c.blooms[:t.leaves], pfx, mask, dst[:0])
	case LeafZoneOpBytesRange:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		lo8 := uint64(0)
		if len(expr.ByteLo) > 0 {
			lo8 = zoneBytesPrefix8(expr.ByteLo)
		}
		hi8 := uint64(math.MaxUint64)
		if len(expr.ByteHi) > 0 {
			hi8 = zoneBytesPrefix8(expr.ByteHi)
		}
		if lo8 > hi8 {
			return dst[:0]
		}
		return vzmFilterBytesRangeImpl(c.min8s[:t.leaves], c.max8s[:t.leaves], lo8, hi8, dst[:0])
	case LeafZoneOpBytesIn:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		if len(expr.ByteVals) == 0 {
			return dst[:0]
		}
		if len(expr.ByteVals) == 1 {
			pfx := zoneBytesPrefix8(expr.ByteVals[0])
			mask := zoneBloomMask(zoneHashBytes(expr.ByteVals[0]))
			return vzmFilterBytesEqImpl(c.min8s[:t.leaves], c.max8s[:t.leaves], c.blooms[:t.leaves], pfx, mask, dst[:0])
		}
		envMin, envMax, pfxs, masks := p.prepareBytesIn(expr.ByteVals)
		return vzmFilterBytesInImpl(c.min8s[:t.leaves], c.max8s[:t.leaves], c.blooms[:t.leaves], envMin, envMax, pfxs, masks, dst[:0])
	case LeafZoneOpIsNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		return vzmFilterIsNullImpl(nulls, t.leaves, dst[:0])
	case LeafZoneOpNotNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return appendAllLeaves(dst[:0], t.leaves)
		}
		return vzmFilterNotNullImpl(nulls, t.leaves, dst[:0])
	default:
		// Unknown op fails safe (no false negatives).
		return appendAllLeaves(dst[:0], t.leaves)
	}
}

func (p *LeafZonePruner) filterCands(t *LeafZoneTable, cands []uint32, expr LeafZoneExpr) []uint32 {
	if len(cands) == 0 {
		return cands
	}
	switch expr.Op {
	case LeafZoneOpAnd:
		for _, ch := range expr.Children {
			cands = p.filterCands(t, cands, ch)
			if len(cands) == 0 {
				break
			}
		}
		return cands
	case LeafZoneOpOr:
		if len(expr.Children) == 0 {
			return cands[:0]
		}
		if len(expr.Children) == 1 {
			return p.filterCands(t, cands, expr.Children[0])
		}
		// Evaluate OR only over surviving candidates!
		write := 0
		for _, id := range cands {
			matched := false
			for i := range expr.Children {
				if p.leafMayMatch(t, id, expr.Children[i]) {
					matched = true
					break
				}
			}
			if matched {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntEq:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		mask := zoneBloomMask(zoneHashUint64(uint64(expr.Lo)))
		write := 0
		for _, id := range cands {
			if c.mins[id] <= expr.Lo && c.maxs[id] >= expr.Lo && c.blooms[id]&mask == mask {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntRange:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		lo, hi, valid := normalizeClosedIntRange(expr.Lo, expr.Hi, expr.LoIncl, expr.HiIncl)
		if !valid {
			return cands[:0]
		}
		write := 0
		for _, id := range cands {
			if c.maxs[id] >= lo && c.mins[id] <= hi {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntLt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		if expr.Hi == math.MinInt64 {
			return cands[:0]
		}
		hi := expr.Hi - 1
		write := 0
		for _, id := range cands {
			if c.mins[id] <= hi {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntLe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		write := 0
		for _, id := range cands {
			if c.mins[id] <= expr.Hi {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntGt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		if expr.Lo == math.MaxInt64 {
			return cands[:0]
		}
		lo := expr.Lo + 1
		write := 0
		for _, id := range cands {
			if c.maxs[id] >= lo {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntGe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		write := 0
		for _, id := range cands {
			if c.maxs[id] >= expr.Lo {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpIntIn:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return cands
		}
		if len(expr.IntVals) == 0 {
			return cands[:0]
		}
		envMin, envMax, masks := p.prepareIntIn(expr.IntVals)
		write := 0
		for _, id := range cands {
			mn, mx, bl := c.mins[id], c.maxs[id], c.blooms[id]
			if mx < envMin || mn > envMax {
				continue
			}
			for j, v := range expr.IntVals {
				if v >= mn && v <= mx && bl&masks[j] == masks[j] {
					cands[write] = id
					write++
					break
				}
			}
		}
		return cands[:write]
	case LeafZoneOpBytesEq:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return cands
		}
		pfx := zoneBytesPrefix8(expr.ByteVal)
		mask := zoneBloomMask(zoneHashBytes(expr.ByteVal))
		write := 0
		for _, id := range cands {
			if c.min8s[id] <= pfx && c.max8s[id] >= pfx && c.blooms[id]&mask == mask {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpBytesRange:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return cands
		}
		lo8 := uint64(0)
		if len(expr.ByteLo) > 0 {
			lo8 = zoneBytesPrefix8(expr.ByteLo)
		}
		hi8 := uint64(math.MaxUint64)
		if len(expr.ByteHi) > 0 {
			hi8 = zoneBytesPrefix8(expr.ByteHi)
		}
		if lo8 > hi8 {
			return cands[:0]
		}
		write := 0
		for _, id := range cands {
			if c.max8s[id] >= lo8 && c.min8s[id] <= hi8 {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpBytesIn:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return cands
		}
		if len(expr.ByteVals) == 0 {
			return cands[:0]
		}
		envMin, envMax, pfxs, masks := p.prepareBytesIn(expr.ByteVals)
		write := 0
		for _, id := range cands {
			mn, mx, bl := c.min8s[id], c.max8s[id], c.blooms[id]
			if mx < envMin || mn > envMax {
				continue
			}
			for j, pfx := range pfxs {
				if pfx >= mn && pfx <= mx && bl&masks[j] == masks[j] {
					cands[write] = id
					write++
					break
				}
			}
		}
		return cands[:write]
	case LeafZoneOpIsNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return cands
		}
		write := 0
		for _, id := range cands {
			if vzmGetNullFlag(nulls, int(id))&(vzmNullHas|vzmNullAll) != 0 {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	case LeafZoneOpNotNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return cands
		}
		write := 0
		for _, id := range cands {
			if vzmGetNullFlag(nulls, int(id))&vzmNullAll == 0 {
				cands[write] = id
				write++
			}
		}
		return cands[:write]
	default:
		return cands
	}
}

func (p *LeafZonePruner) leafMayMatch(t *LeafZoneTable, id uint32, expr LeafZoneExpr) bool {
	switch expr.Op {
	case LeafZoneOpAnd:
		for i := range expr.Children {
			if !p.leafMayMatch(t, id, expr.Children[i]) {
				return false
			}
		}
		return true
	case LeafZoneOpOr:
		for i := range expr.Children {
			if p.leafMayMatch(t, id, expr.Children[i]) {
				return true
			}
		}
		return false
	case LeafZoneOpIntEq:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		mask := zoneBloomMask(zoneHashUint64(uint64(expr.Lo)))
		return c.mins[id] <= expr.Lo && c.maxs[id] >= expr.Lo && c.blooms[id]&mask == mask
	case LeafZoneOpIntRange:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		lo, hi, valid := normalizeClosedIntRange(expr.Lo, expr.Hi, expr.LoIncl, expr.HiIncl)
		if !valid {
			return false
		}
		return c.maxs[id] >= lo && c.mins[id] <= hi
	case LeafZoneOpIntLt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		return expr.Hi != math.MinInt64 && c.mins[id] < expr.Hi
	case LeafZoneOpIntLe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		return c.mins[id] <= expr.Hi
	case LeafZoneOpIntGt:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		return expr.Lo != math.MaxInt64 && c.maxs[id] > expr.Lo
	case LeafZoneOpIntGe:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		return c.maxs[id] >= expr.Lo
	case LeafZoneOpIntIn:
		c, ok := t.intCol(expr.Col)
		if !ok {
			return true
		}
		mn, mx, bl := c.mins[id], c.maxs[id], c.blooms[id]
		for _, v := range expr.IntVals {
			if v >= mn && v <= mx {
				m := zoneBloomMask(zoneHashUint64(uint64(v)))
				if bl&m == m {
					return true
				}
			}
		}
		return false
	case LeafZoneOpBytesEq:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return true
		}
		pfx := zoneBytesPrefix8(expr.ByteVal)
		mask := zoneBloomMask(zoneHashBytes(expr.ByteVal))
		return c.min8s[id] <= pfx && c.max8s[id] >= pfx && c.blooms[id]&mask == mask
	case LeafZoneOpBytesRange:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return true
		}
		lo8 := uint64(0)
		if len(expr.ByteLo) > 0 {
			lo8 = zoneBytesPrefix8(expr.ByteLo)
		}
		hi8 := uint64(math.MaxUint64)
		if len(expr.ByteHi) > 0 {
			hi8 = zoneBytesPrefix8(expr.ByteHi)
		}
		return lo8 <= hi8 && c.max8s[id] >= lo8 && c.min8s[id] <= hi8
	case LeafZoneOpBytesIn:
		c, ok := t.byteCol(expr.Col)
		if !ok {
			return true
		}
		mn, mx, bl := c.min8s[id], c.max8s[id], c.blooms[id]
		for _, v := range expr.ByteVals {
			pfx := zoneBytesPrefix8(v)
			if pfx >= mn && pfx <= mx {
				m := zoneBloomMask(zoneHashBytes(v))
				if bl&m == m {
					return true
				}
			}
		}
		return false
	case LeafZoneOpIsNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return true
		}
		return vzmGetNullFlag(nulls, int(id))&(vzmNullHas|vzmNullAll) != 0
	case LeafZoneOpNotNull:
		nulls, ok := t.colNulls(expr.Col)
		if !ok {
			return true
		}
		return vzmGetNullFlag(nulls, int(id))&vzmNullAll == 0
	default:
		return true
	}
}

func (p *LeafZonePruner) prepareIntIn(vals []int64) (envMin, envMax int64, masks []uint64) {
	p.intMasks = growSlice(p.intMasks[:0], len(vals))[:len(vals)]
	masks = p.intMasks
	envMin, envMax = vals[0], vals[0]
	for i, v := range vals {
		if v < envMin {
			envMin = v
		}
		if v > envMax {
			envMax = v
		}
		masks[i] = zoneBloomMask(zoneHashUint64(uint64(v)))
	}
	return envMin, envMax, masks
}

func (p *LeafZonePruner) prepareBytesIn(vals [][]byte) (envMin, envMax uint64, pfxs, masks []uint64) {
	p.bytePfx = growSlice(p.bytePfx[:0], len(vals))[:len(vals)]
	p.byteMasks = growSlice(p.byteMasks[:0], len(vals))[:len(vals)]
	pfxs, masks = p.bytePfx, p.byteMasks
	for i, v := range vals {
		pfx := zoneBytesPrefix8(v)
		pfxs[i] = pfx
		masks[i] = zoneBloomMask(zoneHashBytes(v))
		if i == 0 {
			envMin, envMax = pfx, pfx
		} else {
			if pfx < envMin {
				envMin = pfx
			}
			if pfx > envMax {
				envMax = pfx
			}
		}
	}
	return envMin, envMax, pfxs, masks
}

func (t *LeafZoneTable) intCol(col int) (*vzmIntCol, bool) {
	if col < 0 || col >= len(t.colKinds) || t.colKinds[col] != LeafZoneInt {
		return nil, false
	}
	return &t.intCols[t.colSlot[col]], true
}

func (t *LeafZoneTable) byteCol(col int) (*vzmBytesCol, bool) {
	if col < 0 || col >= len(t.colKinds) || t.colKinds[col] != LeafZoneBytes {
		return nil, false
	}
	return &t.byteCols[t.colSlot[col]], true
}

func (t *LeafZoneTable) colNulls(col int) ([]byte, bool) {
	if col < 0 || col >= len(t.colKinds) {
		return nil, false
	}
	if t.colKinds[col] == LeafZoneInt {
		return t.intCols[t.colSlot[col]].nulls[:vzmNullBytes(t.leaves)], true
	}
	return t.byteCols[t.colSlot[col]].nulls[:vzmNullBytes(t.leaves)], true
}

func normalizeClosedIntRange(lo, hi int64, loIncl, hiIncl bool) (int64, int64, bool) {
	if !loIncl {
		if lo == math.MaxInt64 {
			return 0, 0, false
		}
		lo++
	}
	if !hiIncl {
		if hi == math.MinInt64 {
			return 0, 0, false
		}
		hi--
	}
	if lo > hi {
		return 0, 0, false
	}
	return lo, hi, true
}

func appendAllLeaves(dst []uint32, n int) []uint32 {
	dst = growSlice(dst[:0], n)[:n]
	for i := range n {
		dst[i] = uint32(i)
	}
	return dst
}
