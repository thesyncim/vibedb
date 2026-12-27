package storeio

import (
	"bytes"
	"math/bits"
)

// leafSelMask holds up to 256 rows in 4 uint64 registers (typical 128-row leaf
// touches only words[0..1]).
type leafSelMask struct {
	words [4]uint64
	rows  int
}

func (m *leafSelMask) activeWords() int {
	return (m.rows + 63) >> 6
}

func (m *leafSelMask) clear(rows int) {
	m.rows = rows
	m.words = [4]uint64{}
}

func (m *leafSelMask) setAll(rows int) {
	m.rows = rows
	m.words = [4]uint64{}
	full := rows >> 6
	for i := range full {
		m.words[i] = ^uint64(0)
	}
	if rem := rows & 63; rem != 0 {
		m.words[full] = (uint64(1) << uint(rem)) - 1
	}
}

func (m *leafSelMask) setBit(row int) {
	m.words[row>>6] |= uint64(1) << uint(row&63)
}

func (m *leafSelMask) clearBit(row int) {
	m.words[row>>6] &^= uint64(1) << uint(row&63)
}

func (m *leafSelMask) hasBit(row int) bool {
	return m.words[row>>6]&(uint64(1)<<uint(row&63)) != 0
}

func (m *leafSelMask) isZero() bool {
	return m.words[0]|m.words[1]|m.words[2]|m.words[3] == 0
}

func (m *leafSelMask) andWith(o *leafSelMask) {
	m.words[0] &= o.words[0]
	m.words[1] &= o.words[1]
	m.words[2] &= o.words[2]
	m.words[3] &= o.words[3]
}

func (m *leafSelMask) orWith(o *leafSelMask) {
	m.words[0] |= o.words[0]
	m.words[1] |= o.words[1]
	m.words[2] |= o.words[2]
	m.words[3] |= o.words[3]
}

func (m *leafSelMask) count() int {
	return bits.OnesCount64(m.words[0]) +
		bits.OnesCount64(m.words[1]) +
		bits.OnesCount64(m.words[2]) +
		bits.OnesCount64(m.words[3])
}

func leafStaticMayHaveKey(v *CompactPrimaryStripeView, key []byte) bool {
	if v == nil || len(key) == 0 || v.shapeCount == 0 {
		return true
	}
	if v.hasTableDict && v.dict != nil {
		return v.LeafMayHaveKey(key)
	}
	if bytes.IndexByte(key, '"') >= 0 || bytes.IndexByte(key, '\\') >= 0 {
		return true
	}
	for s := range v.shapeCount {
		if v.isUnionShape(s) {
			u, ok := v.unionShapeEntry(s)
			if !ok || u.hasKV || bytes.IndexByte(u.keyData, '\\') >= 0 || bytes.Index(u.keyData, key) >= 0 {
				return true
			}
			continue
		}
		entry, ok := v.shapeEntry(s)
		if !ok || len(entry.template.static) == 0 ||
			bytes.IndexByte(entry.template.static, '\\') >= 0 ||
			bytes.Index(entry.template.static, key) >= 0 {
			return true
		}
	}
	return false
}

func costOrderPreds(preds []LeafPredicate, order []int) {
	n := len(preds)
	for i := range n {
		order[i] = i
	}
	// Small insertion sort (n <= 32, zero allocs).
	for i := 1; i < n; i++ {
		cur := order[i]
		curCost := preds[cur].Op.costRank()
		j := i - 1
		for j >= 0 && preds[order[j]].Op.costRank() > curCost {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = cur
	}
}

// Projection and union leaves bind columns eagerly. Standard aggregation
// caches hole numbers across leaves and opens each stream on first use.
type leafPredicateColumns struct {
	index    [32]int // stream index, -1 if absent, -2 for a constant
	always   [32]bool
	varIdx   [32]int
	stream   [32]compactStreamView
	aggHoles [32]int
}

type leafConstants struct {
	buf    []byte
	off    [128]int32
	length [128]int32
}

// Projection and aggregate slots precede the two predicate groups.
const (
	leafPredSlot = 64
	leafOrSlot   = leafPredSlot + 32
)

func (c *leafConstants) value(slot int) []byte {
	off := c.off[slot]
	return c.buf[off : off+c.length[slot]]
}

func (sc *LateMatScratch) begin(query *LeafQuery) bool {
	sc.SkippedByTemplate = false
	sc.ShortCircuited = false
	sc.vccRefValid = false
	sc.vccRefCount = 0
	return query == nil || len(query.Preds) <= len(sc.pred.index) && len(query.OrPreds) <= len(sc.or.index)
}

// Only reject a leaf when a required AND key is missing or every OR
// alternative requires a missing key. Escaped keys are checked at execution.
func (v *CompactPrimaryStripeView) templateMayMatch(preds, orPreds []LeafPredicate) bool {
	for i := range preds {
		p := &preds[i]
		if !p.Negate && p.Op.RequiresPresence() && !leafStaticMayHaveKey(v, p.Key) {
			return false
		}
	}
	for i := range orPreds {
		p := &orPreds[i]
		if p.Negate || !p.Op.RequiresPresence() || leafStaticMayHaveKey(v, p.Key) {
			return true
		}
	}
	return len(orPreds) == 0
}

func (sc *LateMatScratch) orderPredicates(preds []LeafPredicate, cols *[32]int) bool {
	for i := range preds {
		p := &preds[i]
		if cols[i] == -1 && !p.Negate && p.Op.RequiresPresence() {
			sc.SkippedByTemplate = true
			return false
		}
	}
	costOrderPreds(preds, sc.order[:len(preds)])
	return true
}

func (v *CompactPrimaryStripeView) standardFilterShape(sc *LateMatScratch) (compactPrimaryShapeView, bool) {
	entry, ok := v.shapeEntry(0)
	if !ok {
		return compactPrimaryShapeView{}, false
	}
	if vcc1HasFlag(v) {
		if !loadVCC1RefStreams(entry, v.rows, &sc.vccRefs, &sc.vccRefCount) {
			return compactPrimaryShapeView{}, false
		}
		sc.vccRefValid = true
	}
	return entry, true
}

func (c *leafPredicateColumns) resolveUnion(u *compactPrimaryUnionView, dict *TableDict, preds []LeafPredicate, unq []byte) (inKV, ok bool) {
	for i := range preds {
		col, always, varIdx, st, kv, ok := resolveUnionKey(u, dict, preds[i].Key, unq)
		if !ok || kv {
			return kv, ok
		}
		c.index[i], c.always[i], c.varIdx[i], c.stream[i] = col, always, varIdx, st
	}
	return false, true
}

func (sc *LateMatScratch) resolveUnionPredicates(u *compactPrimaryUnionView, dict *TableDict, preds, orPreds []LeafPredicate) (inKV, ok bool) {
	if kv, ok := sc.pred.resolveUnion(u, dict, preds, sc.unqBuf[:0]); !ok || kv {
		return kv, ok
	}
	return sc.or.resolveUnion(u, dict, orPreds, sc.unqBuf[:0])
}

// leafSelection lives for one leaf. Open bits never survive a change of
// leaf, even when the template and its cached aggregate holes are reused.
type leafSelection struct {
	view                 *CompactPrimaryStripeView
	sc                   *LateMatScratch
	union                *compactPrimaryUnionView
	lazy                 *compactPrimaryShapeView
	predOpened, orOpened uint32
}

// selectChunk returns false for an unsupported stream. An empty mask
// indicates a supported chunk with no matches.
func (s *leafSelection) selectChunk(preds, orPreds []LeafPredicate, base, rows int, mask *leafSelMask) bool {
	mask.setAll(rows)
	for _, i := range s.sc.order[:len(preds)] {
		if !s.apply(&s.sc.pred, &s.predOpened, &preds[i], i, leafPredSlot, base, mask) {
			return false
		}
		if mask.isZero() {
			s.sc.ShortCircuited = true
			return true
		}
	}
	if len(orPreds) == 0 {
		return true
	}

	// A later OR term only needs to check rows earlier terms missed.
	var hits leafSelMask
	for i := range orPreds {
		rem := *mask
		rem.words[0] &^= hits.words[0]
		rem.words[1] &^= hits.words[1]
		rem.words[2] &^= hits.words[2]
		rem.words[3] &^= hits.words[3]
		if rem.isZero() {
			break
		}
		if !s.apply(&s.sc.or, &s.orOpened, &orPreds[i], i, leafOrSlot, base, &rem) {
			return false
		}
		hits.orWith(&rem)
	}
	mask.andWith(&hits)
	if mask.isZero() {
		s.sc.ShortCircuited = true
	}
	return true
}

func (s *leafSelection) apply(cols *leafPredicateColumns, opened *uint32, p *LeafPredicate, i, slotBase, base int, mask *leafSelMask) bool {
	hole := cols.index[i]
	if s.lazy != nil {
		hole = cols.aggHoles[i]
	}
	switch hole {
	case -1:
		if !p.matchesMissing() {
			mask.clear(mask.rows)
		}
	case -2:
		constants := &s.sc.constants
		if s.lazy != nil {
			constants = &s.sc.tplConstants
		}
		if !evalPredicateOnValue(p, constants.value(slotBase+i), true) {
			mask.clear(mask.rows)
		}
	default:
		if s.lazy != nil {
			bit := uint32(1) << uint(i)
			if *opened&bit == 0 {
				st, ok := compactProjectionStreamAt(*s.lazy, hole, s.lazy.rows)
				if !ok {
					return false
				}
				cols.stream[i] = st
				*opened |= bit
			}
		}
		if s.union != nil {
			s.view.evalUnionStreamPredicateOnChunk(s.union, &cols.stream[i], cols.always[i], cols.varIdx[i], p, base, mask.rows, mask, s.sc)
		} else {
			s.view.evalStreamPredicateOnChunk(&cols.stream[i], p, base, mask.rows, mask, s.sc)
		}
	}
	return true
}

// Multi-shape leaves and rare union keys use the same predicate order
// while resolving fields one row at a time.
func (v *CompactPrimaryStripeView) matchesLeafRow(row int, preds, orPreds []LeafPredicate, sc *LateMatScratch) (match, supported bool) {
	for _, i := range sc.order[:len(preds)] {
		val, present, ok := v.readRowField(row, preds[i].Key, sc)
		if !ok || !evalPredicateOnValue(&preds[i], val, present) {
			return false, ok
		}
	}
	for i := range orPreds {
		val, present, ok := v.readRowField(row, orPreds[i].Key, sc)
		if !ok {
			return false, false
		}
		if evalPredicateOnValue(&orPreds[i], val, present) {
			return true, true
		}
	}
	return len(orPreds) == 0, true
}
