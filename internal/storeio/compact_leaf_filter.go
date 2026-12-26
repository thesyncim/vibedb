package storeio

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// LeafPredicateOp identifies a compressed-domain scalar predicate evaluated
// directly against CompactPrimaryStripeView columns.
type LeafPredicateOp uint8

const (
	LeafPredEqInt LeafPredicateOp = iota
	LeafPredRangeInt
	LeafPredEqDecimal
	LeafPredRangeDecimal
	LeafPredEqString
	LeafPredPrefixString
	LeafPredInStrings
	LeafPredEqTimestamp
	LeafPredRangeTimestamp
	LeafPredEqUUID
	LeafPredEqIPv4
	LeafPredIsNull
	LeafPredIsMissing
	LeafPredIsNotNull
)

// RequiresPresence reports whether op cannot match when the column key is
// absent from a leaf template or row.
func (op LeafPredicateOp) RequiresPresence() bool {
	return op.requiresPresence()
}

func (op LeafPredicateOp) requiresPresence() bool {
	switch op {
	case LeafPredIsNull, LeafPredIsMissing:
		return false
	default:
		return true
	}
}

func (op LeafPredicateOp) costRank() uint8 {
	switch op {
	case LeafPredIsNull, LeafPredIsMissing, LeafPredIsNotNull:
		return 0
	case LeafPredEqInt, LeafPredRangeInt:
		return 1
	case LeafPredEqTimestamp, LeafPredRangeTimestamp, LeafPredEqIPv4, LeafPredEqUUID:
		return 2
	case LeafPredEqDecimal, LeafPredRangeDecimal:
		return 3
	case LeafPredEqString:
		return 4
	case LeafPredInStrings:
		return 5
	case LeafPredPrefixString:
		return 6
	default:
		return 7
	}
}

// LeafPredicate describes one scalar filter predicate over a top-level JSON key.
// String operands (Str, Strs) are unquoted UTF-8 bytes.
type LeafPredicate struct {
	Key    []byte
	Op     LeafPredicateOp
	IntLo  int64
	IntHi  int64
	LoIncl bool
	HiIncl bool
	DecLo  ALPDecimal
	DecHi  ALPDecimal
	Str    []byte
	Strs   [][]byte
	TSLo   int64
	TSHi   int64
	UUID   [16]byte
	IPv4   [4]byte
	Negate bool
}

// LeafQuery describes a filter + late-materialization projection over one
// CompactPrimaryStripeView:
//   - Preds are combined with AND (automatically cost-ordered).
//   - When OrPreds is non-empty, the query evaluates (Preds) AND (OR of OrPreds).
//   - Project names the top-level JSON keys to decode ONLY for surviving rows.
//   - When Limit > 0, evaluation stops immediately after Limit matching rows.
type LeafQuery struct {
	Preds   []LeafPredicate
	OrPreds []LeafPredicate
	Project [][]byte
	Limit   int
}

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

func (m *leafSelMask) invert() {
	n := m.rows
	full := n >> 6
	for i := range full {
		m.words[i] = ^m.words[i]
	}
	if rem := n & 63; rem != 0 {
		m.words[full] = (^m.words[full]) & ((uint64(1) << uint(rem)) - 1)
	}
	for i := full + 1; i < 4; i++ {
		m.words[i] = 0
	}
}

func (m *leafSelMask) count() int {
	return bits.OnesCount64(m.words[0]) +
		bits.OnesCount64(m.words[1]) +
		bits.OnesCount64(m.words[2]) +
		bits.OnesCount64(m.words[3])
}

// LateMatScratch holds reusable caller-owned buffers so ExecuteLateMat performs
// zero heap allocations when warm.
type LateMatScratch struct {
	fsst         FSSTFilterScratch
	rowIdx       []uint32
	valBuf       []byte
	vals         [][]byte
	rawBuf       []byte
	keyBuf       [256]byte
	unqBuf       [256]byte
	dictMatch    [4]uint64
	vccDictMatch [4]uint64
	vccRefs      [vccMaxRefHoles]compactStreamView
	vccRefCount  int
	vccRefValid  bool
	// Cached shape-0 / union column bindings to keep repeated evaluations allocation-free.
	stdStreams [64]compactStreamView
	stdFound   [64]bool
	stdValid   bool
	stdRows    int
	stdCols    int
	constBuf   []byte
	constOff   [128]int32
	constLen   [128]int32
	projCols   [64]int // >=0: hole/union col, -1: absent, -2: constant (constSlot c)
	projAlways [64]bool
	projVarIdx [64]int
	projStream [64]compactStreamView
	predCols   [32]int // >=0: hole/union col, -1: absent, -2: constant (constSlot 64+i)
	predAlways [32]bool
	predVarIdx [32]int
	predStream [32]compactStreamView
	orCols     [32]int // >=0: hole/union col, -1: absent, -2: constant (constSlot 96+i)
	orAlways   [32]bool
	orVarIdx   [32]int
	orStream   [32]compactStreamView
	order      [32]int
	colCache   StructuralColumn
	dictCol    TableDictFSSTColumn
	// Cross-leaf template hole cache for identical shape templates (zero allocs).
	tplStatic    []byte
	tplEnds      []byte
	tplPredHoles [32]int
	tplOrHoles   [32]int
	tplAggHoles  [32]int
	tplConstBuf  []byte
	tplConstOff  [128]int32
	tplConstLen  [128]int32
	tplPredSig   uint64
	tplOrSig     uint64
	tplAggSig    uint64
	tplHasCache  bool
	tplHasNested bool
	// Stats recorded on the most recent ExecuteLateMat call.
	SkippedByTemplate bool
	ShortCircuited    bool
}

// ExecuteLateMat runs query directly over v in compressed space using a
// 3-step pipeline:
//  1. O(1) LeafMayHaveKey template-presence short-circuit.
//  2. Cost-ordered compressed-domain predicate evaluation into inline
//     register-width selection bitmasks (short-circuiting immediately when 0).
//  3. Late materialization of ONLY query.Project columns ONLY for surviving
//     rows, calling visit(row, vals, missingMask) with zero heap allocations.
//
// missingMask has bit c set when query.Project[c] is absent from row (vals[c]
// is nil), distinct from an explicit JSON null (vals[c] == "null").
// Returns (matched, supported, err). If supported is false (e.g., overflow rows
// or >32 predicates / >64 projections), callers must fall back to full decode.
func (v *CompactPrimaryStripeView) ExecuteLateMat(
	query *LeafQuery,
	sc *LateMatScratch,
	visit func(row int, vals [][]byte, missingMask uint64) error,
) (matched int, supported bool, err error) {
	if v == nil || query == nil || sc == nil {
		return 0, false, nil
	}
	sc.SkippedByTemplate = false
	sc.ShortCircuited = false
	sc.vccRefValid = false
	sc.vccRefCount = 0
	if len(query.Preds) > len(sc.predCols) || len(query.OrPreds) > len(sc.orCols) || len(query.Project) > len(sc.projCols) {
		return 0, false, nil
	}
	if v.rows == 0 {
		return 0, true, nil
	}
	if len(v.overflow) != 0 {
		return 0, false, nil
	}

	// Step 1: O(1) template-presence short-circuit (zero leaf work on absent required AND-keys).
	// Uses TableDict O(1) lookup when attached, and raw static-skeleton / union-key
	// byte scan otherwise (zero JSON parsing, mathematically zero false negatives).
	for i := range query.Preds {
		p := &query.Preds[i]
		if !p.Negate && p.Op.requiresPresence() && !leafStaticMayHaveKey(v, p.Key) {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}
	orActive := len(query.OrPreds) > 0
	if orActive {
		anyPossible := false
		for i := range query.OrPreds {
			p := &query.OrPreds[i]
			if p.Negate || !p.Op.requiresPresence() || leafStaticMayHaveKey(v, p.Key) {
				anyPossible = true
				break
			}
		}
		if !anyPossible {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}

	// Ensure reusable vals slice has capacity for query.Project.
	if cap(sc.vals) < len(query.Project) {
		sc.vals = make([][]byte, len(query.Project))
	} else {
		sc.vals = sc.vals[:len(query.Project)]
	}

	// Fast single-shape standard leaf path.
	if !v.hasUnion && v.shapeCount == 1 {
		return v.execLateMatStandard(query, sc, visit)
	}
	// Fast single-shape union leaf path.
	if v.hasUnion && v.shapeCount == 1 {
		return v.execLateMatUnion(query, sc, visit)
	}
	// Multi-shape leaf fallback (still skips absent keys & late-materializes per surviving row).
	return v.execLateMatMultiShape(query, sc, visit)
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

func (v *CompactPrimaryStripeView) execLateMatStandard(
	query *LeafQuery,
	sc *LateMatScratch,
	visit func(row int, vals [][]byte, missingMask uint64) error,
) (int, bool, error) {
	entry, ok := v.shapeEntry(0)
	if !ok {
		return 0, false, nil
	}
	if vcc1HasFlag(v) {
		if !loadVCC1RefStreams(entry, v.rows, &sc.vccRefs, &sc.vccRefCount) {
			return 0, false, nil
		}
		sc.vccRefValid = true
	}
	// Resolve all referenced keys in one template pass.
	if !resolveStandardLeafQuery(entry, v.dict, query, sc) {
		return 0, false, nil
	}
	for i := range query.Preds {
		p := &query.Preds[i]
		if !p.Negate && p.Op.requiresPresence() && sc.predCols[i] == -1 {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}
	costOrderPreds(query.Preds, sc.order[:len(query.Preds)])

	matched := 0
	for base := 0; base < v.rows; base += 256 {
		chunkRows := min(256, v.rows-base)
		var mask leafSelMask
		mask.setAll(chunkRows)

		// Step 2: Cost-ordered AND predicates with immediate short-circuit.
		for _, pi := range sc.order[:len(query.Preds)] {
			p := &query.Preds[pi]
			hole := sc.predCols[pi]
			if hole == -1 {
				var pm leafSelMask
				evalMissingPredicate(p, chunkRows, &pm)
				mask.andWith(&pm)
			} else if hole == -2 {
				off, ln := sc.constOff[64+pi], sc.constLen[64+pi]
				if !evalPredicateOnValue(p, sc.constBuf[off:off+ln], true) {
					mask.clear(chunkRows)
				}
			} else {
				v.evalStreamPredicateOnChunk(&sc.predStream[pi], p, base, chunkRows, &mask, sc)
			}
			if mask.isZero() {
				sc.ShortCircuited = true
				break
			}
		}
		if mask.isZero() {
			continue
		}

		// Optional OR group: (Preds) AND (OrPreds[0] OR OrPreds[1] ...).
		if len(query.OrPreds) > 0 {
			var orMask leafSelMask
			orMask.clear(chunkRows)
			for oi := range query.OrPreds {
				p := &query.OrPreds[oi]
				// Only check rows still set in mask that aren't already true in orMask.
				rem := mask
				rem.words[0] &^= orMask.words[0]
				rem.words[1] &^= orMask.words[1]
				rem.words[2] &^= orMask.words[2]
				rem.words[3] &^= orMask.words[3]
				if rem.isZero() {
					break
				}
				hole := sc.orCols[oi]
				if hole == -1 {
					var pm leafSelMask
					evalMissingPredicate(p, chunkRows, &pm)
					rem.andWith(&pm)
				} else if hole == -2 {
					off, ln := sc.constOff[96+oi], sc.constLen[96+oi]
					if !evalPredicateOnValue(p, sc.constBuf[off:off+ln], true) {
						rem.clear(chunkRows)
					}
				} else {
					v.evalStreamPredicateOnChunk(&sc.orStream[oi], p, base, chunkRows, &rem, sc)
				}
				orMask.orWith(&rem)
			}
			mask.andWith(&orMask)
			if mask.isZero() {
				sc.ShortCircuited = true
				continue
			}
		}

		// Step 3: Late materialize ONLY requested projection columns ONLY for set bits.
		aw := mask.activeWords()
		for wi := range aw {
			w := mask.words[wi]
			for w != 0 {
				bit := bits.TrailingZeros64(w)
				w &= w - 1
				row := base + wi*64 + bit
				matched++
				if visit != nil {
					sc.valBuf = sc.valBuf[:0]
					var missing uint64
					for c := range query.Project {
						if sc.projCols[c] == -1 {
							sc.vals[c] = nil
							missing |= uint64(1) << uint(c)
							continue
						}
						if sc.projCols[c] == -2 {
							off, ln := sc.constOff[c], sc.constLen[c]
							sc.vals[c] = sc.constBuf[off : off+ln]
							continue
						}
						start := len(sc.valBuf)
						var ok bool
						sc.valBuf, ok = appendStreamValueVCC1(sc.valBuf, &sc.projStream[c], row, sc)
						if !ok {
							return 0, false, nil
						}
						sc.vals[c] = sc.valBuf[start:]
					}
					if err := visit(row, sc.vals, missing); err != nil {
						return matched, true, err
					}
				}
				if query.Limit > 0 && matched >= query.Limit {
					return matched, true, nil
				}
			}
		}
	}
	return matched, true, nil
}

func (v *CompactPrimaryStripeView) execLateMatUnion(
	query *LeafQuery,
	sc *LateMatScratch,
	visit func(row int, vals [][]byte, missingMask uint64) error,
) (int, bool, error) {
	u, ok := v.unionShapeEntry(0)
	if !ok {
		return 0, false, nil
	}
	// Resolve keys directly from u.keyData (zero JSON parsing!).
	for i := range query.Preds {
		col, always, varIdx, st, kv, ok := resolveUnionKey(&u, v.dict, query.Preds[i].Key, sc.unqBuf[:0])
		if !ok {
			return 0, false, nil
		}
		if kv {
			// Rare key lives in KV bag: fall back to multi-shape row path for safety.
			return v.execLateMatMultiShape(query, sc, visit)
		}
		sc.predCols[i] = col
		sc.predAlways[i] = always
		sc.predVarIdx[i] = varIdx
		sc.predStream[i] = st
	}
	for i := range query.OrPreds {
		col, always, varIdx, st, kv, ok := resolveUnionKey(&u, v.dict, query.OrPreds[i].Key, sc.unqBuf[:0])
		if !ok {
			return 0, false, nil
		}
		if kv {
			return v.execLateMatMultiShape(query, sc, visit)
		}
		sc.orCols[i] = col
		sc.orAlways[i] = always
		sc.orVarIdx[i] = varIdx
		sc.orStream[i] = st
	}
	for i := range query.Project {
		col, always, varIdx, st, kv, ok := resolveUnionKey(&u, v.dict, query.Project[i], sc.unqBuf[:0])
		if !ok {
			return 0, false, nil
		}
		if kv {
			return v.execLateMatMultiShape(query, sc, visit)
		}
		sc.projCols[i] = col
		sc.projAlways[i] = always
		sc.projVarIdx[i] = varIdx
		sc.projStream[i] = st
	}
	for i := range query.Preds {
		p := &query.Preds[i]
		if !p.Negate && p.Op.requiresPresence() && sc.predCols[i] == -1 {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}
	costOrderPreds(query.Preds, sc.order[:len(query.Preds)])

	matched := 0
	for base := 0; base < u.rows; base += 256 {
		chunkRows := min(256, u.rows-base)
		var mask leafSelMask
		mask.setAll(chunkRows)

		for _, pi := range sc.order[:len(query.Preds)] {
			p := &query.Preds[pi]
			if sc.predCols[pi] < 0 {
				var pm leafSelMask
				evalMissingPredicate(p, chunkRows, &pm)
				mask.andWith(&pm)
			} else {
				v.evalUnionStreamPredicateOnChunk(&u, &sc.predStream[pi], sc.predAlways[pi], sc.predVarIdx[pi], p, base, chunkRows, &mask, sc)
			}
			if mask.isZero() {
				sc.ShortCircuited = true
				break
			}
		}
		if mask.isZero() {
			continue
		}

		if len(query.OrPreds) > 0 {
			var orMask leafSelMask
			orMask.clear(chunkRows)
			for oi := range query.OrPreds {
				p := &query.OrPreds[oi]
				rem := mask
				rem.words[0] &^= orMask.words[0]
				rem.words[1] &^= orMask.words[1]
				rem.words[2] &^= orMask.words[2]
				rem.words[3] &^= orMask.words[3]
				if rem.isZero() {
					break
				}
				if sc.orCols[oi] < 0 {
					var pm leafSelMask
					evalMissingPredicate(p, chunkRows, &pm)
					rem.andWith(&pm)
				} else {
					v.evalUnionStreamPredicateOnChunk(&u, &sc.orStream[oi], sc.orAlways[oi], sc.orVarIdx[oi], p, base, chunkRows, &rem, sc)
				}
				orMask.orWith(&rem)
			}
			mask.andWith(&orMask)
			if mask.isZero() {
				sc.ShortCircuited = true
				continue
			}
		}

		aw := mask.activeWords()
		for wi := range aw {
			w := mask.words[wi]
			for w != 0 {
				bit := bits.TrailingZeros64(w)
				w &= w - 1
				row := base + wi*64 + bit
				matched++
				if visit != nil {
					sc.valBuf = sc.valBuf[:0]
					var missing uint64
					rm := u.rowMask(row)
					for c := range query.Project {
						if sc.projCols[c] < 0 {
							sc.vals[c] = nil
							missing |= uint64(1) << uint(c)
							continue
						}
						ord := row
						if !sc.projAlways[c] {
							if !u.bitAt(rm, sc.projVarIdx[c]) {
								sc.vals[c] = nil
								missing |= uint64(1) << uint(c)
								continue
							}
							ord = u.denseOrdinal(row, sc.projVarIdx[c])
						}
						start := len(sc.valBuf)
						var ok bool
						sc.valBuf, ok = sc.projStream[c].appendValue(sc.valBuf, ord)
						if !ok {
							return 0, false, nil
						}
						sc.vals[c] = sc.valBuf[start:]
					}
					if err := visit(row, sc.vals, missing); err != nil {
						return matched, true, err
					}
				}
				if query.Limit > 0 && matched >= query.Limit {
					return matched, true, nil
				}
			}
		}
	}
	return matched, true, nil
}

// execLateMatMultiShape handles multi-shape leaves and union leaves with KV bags
// by evaluating row predicates directly from the admitted stripe streams.
func (v *CompactPrimaryStripeView) execLateMatMultiShape(
	query *LeafQuery,
	sc *LateMatScratch,
	visit func(row int, vals [][]byte, missingMask uint64) error,
) (int, bool, error) {
	costOrderPreds(query.Preds, sc.order[:len(query.Preds)])
	matched := 0
	for row := range v.rows {
		okRow := true
		for _, pi := range sc.order[:len(query.Preds)] {
			val, present, supported := v.readRowField(row, query.Preds[pi].Key, sc)
			if !supported {
				return 0, false, nil
			}
			if !evalPredicateOnValue(&query.Preds[pi], val, present) {
				okRow = false
				break
			}
		}
		if !okRow {
			continue
		}
		if len(query.OrPreds) > 0 {
			orHit := false
			for oi := range query.OrPreds {
				val, present, supported := v.readRowField(row, query.OrPreds[oi].Key, sc)
				if !supported {
					return 0, false, nil
				}
				if evalPredicateOnValue(&query.OrPreds[oi], val, present) {
					orHit = true
					break
				}
			}
			if !orHit {
				continue
			}
		}
		matched++
		if visit != nil {
			sc.valBuf = sc.valBuf[:0]
			var missing uint64
			for c := range query.Project {
				val, present, supported := v.readRowField(row, query.Project[c], sc)
				if !supported {
					return 0, false, nil
				}
				if !present {
					sc.vals[c] = nil
					missing |= uint64(1) << uint(c)
					continue
				}
				start := len(sc.valBuf)
				sc.valBuf = append(sc.valBuf, val...)
				sc.vals[c] = sc.valBuf[start:]
			}
			if err := visit(row, sc.vals, missing); err != nil {
				return matched, true, err
			}
		}
		if query.Limit > 0 && matched >= query.Limit {
			return matched, true, nil
		}
	}
	return matched, true, nil
}

// --- Resolution helpers (zero allocs warm) ---

func resolveStandardLeafQuery(entry compactPrimaryShapeView, dict *TableDict, query *LeafQuery, sc *LateMatScratch) bool {
	var skel [4096]byte
	var tape [512]vibejson.IndexEntry
	src, index, ok := compactProjectionTemplateIndex(entry.template, skel[:], tape[:])
	if !ok || len(index.Entries) == 0 || index.Entries[0].Kind() != document.Object {
		return false
	}
	sc.constBuf = sc.constBuf[:0]
	for i := range query.Preds {
		sc.predCols[i] = -1
	}
	for i := range query.OrPreds {
		sc.orCols[i] = -1
	}
	for i := range query.Project {
		sc.projCols[i] = -1
	}
	entries := index.Entries
	child, hole := 1, 0
	for range int(entries[0].Count()) {
		value := child + 1
		if value >= len(entries) || entries[child].Flags()&document.TapeFlagKey == 0 {
			return false
		}
		key, ok := compactProjectionKeyBytes(src, &entries[child], sc.unqBuf[:0])
		if !ok {
			return false
		}
		holes, ok := compactProjectionSubtreeHoles(entries, value)
		if !ok {
			return false
		}
		switch {
		case holes == 0:
			rawConst := src[entries[value].Start:entries[value].End]
			var off int32
			copied := false
			copyConst := func() int32 {
				if !copied {
					off = int32(len(sc.constBuf))
					sc.constBuf = append(sc.constBuf, rawConst...)
					copied = true
				}
				return off
			}
			for i := range query.Preds {
				if bytes.Equal(key, query.Preds[i].Key) {
					sc.predCols[i] = -2
					sc.constOff[64+i] = copyConst()
					sc.constLen[64+i] = int32(len(rawConst))
				}
			}
			for i := range query.OrPreds {
				if bytes.Equal(key, query.OrPreds[i].Key) {
					sc.orCols[i] = -2
					sc.constOff[96+i] = copyConst()
					sc.constLen[96+i] = int32(len(rawConst))
				}
			}
			for i := range query.Project {
				if bytes.Equal(key, query.Project[i]) {
					sc.projCols[i] = -2
					sc.constOff[i] = copyConst()
					sc.constLen[i] = int32(len(rawConst))
				}
			}
		case holes == 1:
			var st compactStreamView
			loaded := false
			ensureStream := func() bool {
				if loaded {
					return true
				}
				s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
				if !ok {
					return false
				}
				st = s
				loaded = true
				return true
			}
			for i := range query.Preds {
				if bytes.Equal(key, query.Preds[i].Key) {
					if !ensureStream() {
						return false
					}
					sc.predCols[i] = hole
					sc.predStream[i] = st
				}
			}
			for i := range query.OrPreds {
				if bytes.Equal(key, query.OrPreds[i].Key) {
					if !ensureStream() {
						return false
					}
					sc.orCols[i] = hole
					sc.orStream[i] = st
				}
			}
			for i := range query.Project {
				if bytes.Equal(key, query.Project[i]) {
					if !ensureStream() {
						return false
					}
					sc.projCols[i] = hole
					sc.projStream[i] = st
				}
			}
		default:
			// Referenced nested object/array with multiple holes: fall back safely.
			for i := range query.Preds {
				if bytes.Equal(key, query.Preds[i].Key) {
					return false
				}
			}
			for i := range query.OrPreds {
				if bytes.Equal(key, query.OrPreds[i].Key) {
					return false
				}
			}
			for i := range query.Project {
				if bytes.Equal(key, query.Project[i]) {
					return false
				}
			}
		}
		hole += holes
		step := int(entries[value].Next)
		if step <= 0 || step > len(entries)-value {
			return false
		}
		child = value + step
	}
	_ = dict
	return true
}

func resolveUnionKey(u *compactPrimaryUnionView, dict *TableDict, key []byte, unq []byte) (col int, always bool, varIdx int, st compactStreamView, inKV bool, ok bool) {
	keyCursor := 0
	streamRaw := u.streamRaw
	vIdx := 0
	for c := range u.cols {
		quoted, nextKey, valid := u.nextKey(keyCursor)
		if !valid {
			return -1, false, 0, compactStreamView{}, false, false
		}
		keyCursor = nextKey
		isAlways := u.colAlways(c)
		stream, admitted := admittedCompactStreamWithDict(streamRaw, dict)
		if !admitted {
			return -1, false, 0, compactStreamView{}, false, false
		}
		streamRaw = streamRaw[stream.encoded:]
		name, valid := unquoteUnionKey(quoted, unq[:0])
		if !valid {
			return -1, false, 0, compactStreamView{}, false, false
		}
		if bytes.Equal(name, key) {
			return c, isAlways, vIdx, stream, false, true
		}
		if !isAlways {
			vIdx++
		}
	}
	if u.hasKV {
		return -2, false, 0, compactStreamView{}, true, true
	}
	return -1, false, 0, compactStreamView{}, false, true
}

// --- Compressed-domain chunk evaluators (respect existing mask!) ---

func evalMissingPredicate(p *LeafPredicate, chunkRows int, out *leafSelMask) {
	match := p.Op == LeafPredIsMissing || p.Op == LeafPredIsNull
	if p.Negate {
		match = !match
	}
	if match {
		out.setAll(chunkRows)
	} else {
		out.clear(chunkRows)
	}
}

func (v *CompactPrimaryStripeView) evalStreamPredicateOnChunk(
	st *compactStreamView,
	p *LeafPredicate,
	base, chunkRows int,
	mask *leafSelMask,
	sc *LateMatScratch,
) {
	// Fast path for non-negated compressed-domain full-column filters when mask is dense.
	if !p.Negate && base == 0 && chunkRows == st.count && mask.count() > 16 {
		if v.tryCompressedFullColumn(st, p, chunkRows, mask, sc) {
			return
		}
	}

	// Sparse / masked path: ONLY evaluate rows whose bit is STILL 1 in mask!
	if st.kind == compactStreamCrossFD {
		evalCrossFDPredicateOnChunk(st, p, base, chunkRows, mask, sc)
		return
	}
	if st.kind == compactStreamCrossDelta {
		evalCrossDeltaPredicateOnChunk(st, p, base, chunkRows, mask, sc)
		return
	}
	aw := mask.activeWords()
	// Precompute dictionary ID bitmap once per chunk for dictionary streams.
	if st.kind == compactStreamDictionary && st.dictCount <= 256 {
		switch p.Op {
		case LeafPredEqInt, LeafPredRangeInt, LeafPredEqString, LeafPredPrefixString, LeafPredInStrings,
			LeafPredEqDecimal, LeafPredRangeDecimal, LeafPredIsNull, LeafPredIsNotNull, LeafPredIsMissing:
			clear(sc.dictMatch[:])
			for id := range st.dictCount {
				entry, ok := st.dictionaryEntry(id)
				if ok && evalPredicateOnValue(p, entry, true) {
					sc.dictMatch[id>>6] |= uint64(1) << uint(id&63)
				}
			}
			for wi := range aw {
				w := mask.words[wi]
				for w != 0 {
					bit := bits.TrailingZeros64(w)
					w &= w - 1
					local := wi*64 + bit
					id := int(compactReadBits(st.data, (base+local)*int(st.width), int(st.width)))
					if sc.dictMatch[id>>6]&(uint64(1)<<uint(id&63)) == 0 {
						mask.clearBit(local)
					}
				}
			}
			return
		}
	}

	// Fast integer FOR masked scan without per-row framing overhead.
	if (p.Op == LeafPredEqInt || p.Op == LeafPredRangeInt) && st.kind == compactStreamFOR && len(st.data) >= 8 {
		fBase := int64(binary.LittleEndian.Uint64(st.data))
		width := int(st.width)
		packed := st.data[8:]
		for wi := range aw {
			w := mask.words[wi]
			for w != 0 {
				bit := bits.TrailingZeros64(w)
				w &= w - 1
				local := wi*64 + bit
				var iv int64
				if width == 0 {
					iv = fBase
				} else {
					iv = int64(uint64(fBase) + compactReadBits(packed, (base+local)*width, width))
				}
				var hit bool
				if p.Op == LeafPredEqInt {
					hit = iv == p.IntLo
				} else {
					hit = (iv > p.IntLo || (p.LoIncl && iv == p.IntLo)) &&
						(iv < p.IntHi || (p.HiIncl && iv == p.IntHi))
				}
				if p.Negate {
					hit = !hit
				}
				if !hit {
					mask.clearBit(local)
				}
			}
		}
		return
	}

	// Pre-open structural column once per chunk instead of per surviving row.
	if st.kind == compactStreamStructural && openStructuralColumnInto(&sc.colCache, st.data, false) == nil {
		col := &sc.colCache
		switch col.kind {
		case StructuralTimestamp:
			if p.Op == LeafPredEqTimestamp || p.Op == LeafPredRangeTimestamp {
				lo, hi, loIncl, hiIncl := p.TSLo, p.TSHi, p.LoIncl, p.HiIncl
				if p.Op == LeafPredEqTimestamp {
					hi, loIncl, hiIncl = lo, true, true
				}
				loUnit, hiUnit, ok := col.clampTimestampUnitBounds(lo, hi, loIncl, hiIncl)
				for wi := range aw {
					w := mask.words[wi]
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						local := wi*64 + bit
						var hit bool
						if ok {
							delta := unpackBitsAt(col.tsData, base+local, col.tsWidth)
							hit = delta >= loUnit && delta <= hiUnit
						}
						if p.Negate {
							hit = !hit
						}
						if !hit {
							mask.clearBit(local)
						}
					}
				}
				return
			}
		case StructuralUUID:
			if p.Op == LeafPredEqUUID {
				for wi := range aw {
					w := mask.words[wi]
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						local := wi*64 + bit
						off := (base + local) * 16
						hit := bytes.Equal(col.uuidData[off:off+16], p.UUID[:])
						if p.Negate {
							hit = !hit
						}
						if !hit {
							mask.clearBit(local)
						}
					}
				}
				return
			}
		case StructuralIP:
			if p.Op == LeafPredEqIPv4 && col.ipSize == 4 {
				for wi := range aw {
					w := mask.words[wi]
					for w != 0 {
						bit := bits.TrailingZeros64(w)
						w &= w - 1
						local := wi*64 + bit
						off := (base + local) * 4
						hit := col.ipData[off] == p.IPv4[0] &&
							col.ipData[off+1] == p.IPv4[1] &&
							col.ipData[off+2] == p.IPv4[2] &&
							col.ipData[off+3] == p.IPv4[3]
						if p.Negate {
							hit = !hit
						}
						if !hit {
							mask.clearBit(local)
						}
					}
				}
				return
			}
		}
	}

	for wi := range aw {
		w := mask.words[wi]
		for w != 0 {
			bit := bits.TrailingZeros64(w)
			w &= w - 1
			local := wi*64 + bit
			row := base + local
			if !evalPredicateOnStreamRow(st, p, row, sc) {
				mask.clearBit(local)
			}
		}
	}
}

func (v *CompactPrimaryStripeView) tryCompressedFullColumn(
	st *compactStreamView,
	p *LeafPredicate,
	chunkRows int,
	mask *leafSelMask,
	sc *LateMatScratch,
) bool {
	var pm leafSelMask
	pm.clear(chunkRows)

	switch st.kind {
	case compactStreamPrefixInt:
		if p.Op != LeafPredEqInt && p.Op != LeafPredRangeInt {
			return false
		}
		first, step, ok := st.barePrefixIntegerArithmetic()
		if !ok || chunkRows <= 0 {
			return false
		}
		last := first + step*int64(chunkRows-1)
		mn, mx := first, last
		if step < 0 {
			mn, mx = last, first
		}
		if p.Op == LeafPredEqInt {
			target := p.IntLo
			if target < mn || target > mx {
				mask.clear(chunkRows)
				return true
			}
			if step == 0 {
				return true
			}
			diff := target - first
			if diff%step != 0 {
				mask.clear(chunkRows)
				return true
			}
			row := int(diff / step)
			if row >= 0 && row < chunkRows {
				pm.setBit(row)
			}
			mask.andWith(&pm)
			return true
		}
		lo, hi := p.IntLo, p.IntHi
		if !p.LoIncl {
			if lo == math.MaxInt64 {
				mask.clear(chunkRows)
				return true
			}
			lo++
		}
		if !p.HiIncl {
			if hi == math.MinInt64 {
				mask.clear(chunkRows)
				return true
			}
			hi--
		}
		if lo > hi || hi < mn || lo > mx {
			mask.clear(chunkRows)
			return true
		}
		if lo <= mn && hi >= mx {
			return true
		}
		if step == 0 {
			return true
		}
		var rLo, rHi int
		if step > 0 {
			if lo <= first {
				rLo = 0
			} else {
				uDiff := uint64(lo - first)
				uStep := uint64(step)
				rLo = int((uDiff + uStep - 1) / uStep)
			}
			if hi >= last {
				rHi = chunkRows - 1
			} else {
				rHi = int(uint64(hi-first) / uint64(step))
			}
		} else {
			absStep := uint64(-step)
			if hi >= first {
				rLo = 0
			} else {
				uDiff := uint64(first - hi)
				rLo = int((uDiff + absStep - 1) / absStep)
			}
			if lo <= last {
				rHi = chunkRows - 1
			} else {
				rHi = int(uint64(first-lo) / absStep)
			}
		}
		if rLo < 0 {
			rLo = 0
		}
		if rHi >= chunkRows {
			rHi = chunkRows - 1
		}
		if rLo > rHi {
			mask.clear(chunkRows)
			return true
		}
		for r := rLo; r <= rHi; r++ {
			pm.setBit(r)
		}
		mask.andWith(&pm)
		return true

	case compactStreamDictFSST:
		if st.dict == nil || !st.dict.openFSSTColumnAdmitted(st.data, &sc.dictCol) {
			return false
		}
		var err error
		switch p.Op {
		case LeafPredEqString:
			sc.rowIdx, err = sc.dictCol.FilterEqualInto(sc.rowIdx[:0], p.Str, st.dict, &sc.fsst)
		case LeafPredPrefixString:
			sc.rowIdx, err = sc.dictCol.FilterPrefixInto(sc.rowIdx[:0], p.Str, &sc.fsst)
		case LeafPredInStrings:
			sc.rowIdx, err = sc.dictCol.FilterInInto(sc.rowIdx[:0], p.Strs, st.dict, &sc.fsst)
		default:
			return false
		}
		if err != nil {
			return false
		}
		for _, r := range sc.rowIdx {
			if int(r) < chunkRows {
				pm.setBit(int(r))
			}
		}
		mask.andWith(&pm)
		return true

	case compactStreamStructural:
		if err := openStructuralColumnInto(&sc.colCache, st.data, false); err != nil {
			return false
		}
		switch sc.colCache.kind {
		case StructuralALP:
			if p.Op == LeafPredEqDecimal || p.Op == LeafPredRangeDecimal {
				lo, hi, loIncl, hiIncl := p.DecLo, p.DecHi, p.LoIncl, p.HiIncl
				if p.Op == LeafPredEqDecimal {
					hi, loIncl, hiIncl = lo, true, true
				}
				var err error
				sc.rowIdx, err = sc.colCache.alp.FilterALPDecimalRangeInto(sc.rowIdx[:0], lo, hi, loIncl, hiIncl)
				if err != nil {
					return false
				}
				for _, r := range sc.rowIdx {
					if int(r) < chunkRows {
						pm.setBit(int(r))
					}
				}
				mask.andWith(&pm)
				return true
			}
		case StructuralIP:
			if p.Op == LeafPredEqIPv4 && sc.colCache.ipSize == 4 {
				for r := range chunkRows {
					off := r * 4
					if sc.colCache.ipData[off] == p.IPv4[0] &&
						sc.colCache.ipData[off+1] == p.IPv4[1] &&
						sc.colCache.ipData[off+2] == p.IPv4[2] &&
						sc.colCache.ipData[off+3] == p.IPv4[3] {
						pm.setBit(r)
					}
				}
				mask.andWith(&pm)
				return true
			}
		case StructuralUUID:
			if p.Op == LeafPredEqUUID {
				for r := range chunkRows {
					off := r * 16
					if bytes.Equal(sc.colCache.uuidData[off:off+16], p.UUID[:]) {
						pm.setBit(r)
					}
				}
				mask.andWith(&pm)
				return true
			}
		case StructuralTimestamp:
			if p.Op == LeafPredEqTimestamp || p.Op == LeafPredRangeTimestamp {
				lo, hi, loIncl, hiIncl := p.TSLo, p.TSHi, p.LoIncl, p.HiIncl
				if p.Op == LeafPredEqTimestamp {
					hi, loIncl, hiIncl = lo, true, true
				}
				loUnit, hiUnit, ok := sc.colCache.clampTimestampUnitBounds(lo, hi, loIncl, hiIncl)
				if ok {
					for r := range chunkRows {
						delta := unpackBitsAt(sc.colCache.tsData, r, sc.colCache.tsWidth)
						if delta >= loUnit && delta <= hiUnit {
							pm.setBit(r)
						}
					}
				}
				mask.andWith(&pm)
				return true
			}
		}
	}
	return false
}

func (v *CompactPrimaryStripeView) evalUnionStreamPredicateOnChunk(
	u *compactPrimaryUnionView,
	st *compactStreamView,
	always bool,
	varIdx int,
	p *LeafPredicate,
	base, chunkRows int,
	mask *leafSelMask,
	sc *LateMatScratch,
) {
	if always {
		// Always-present union columns are dense over [0..u.rows), so they reuse
		// every full-column compressed-domain fast path (VFC1/ALP1/Dict/IP/UUID/TS).
		v.evalStreamPredicateOnChunk(st, p, base, chunkRows, mask, sc)
		return
	}
	aw := mask.activeWords()
	for wi := range aw {
		w := mask.words[wi]
		for w != 0 {
			bit := bits.TrailingZeros64(w)
			w &= w - 1
			local := wi*64 + bit
			row := base + local
			rm := u.rowMask(row)
			if !u.bitAt(rm, varIdx) {
				if !evalPredicateOnValue(p, nil, false) {
					mask.clearBit(local)
				}
				continue
			}
			ord := u.denseOrdinal(row, varIdx)
			if !evalPredicateOnStreamRow(st, p, ord, sc) {
				mask.clearBit(local)
			}
		}
	}
}

func compactStreamIntegerValue(st *compactStreamView, row int) (int64, bool) {
	if row < 0 || row >= st.count {
		return 0, false
	}
	switch st.kind {
	case compactStreamFOR:
		if len(st.data) < 8 {
			return 0, false
		}
		base := int64(binary.LittleEndian.Uint64(st.data))
		if st.width == 0 {
			return base, true
		}
		delta := compactReadBits(st.data[8:], row*int(st.width), int(st.width))
		return int64(uint64(base) + delta), true
	case compactStreamDelta:
		return st.restartInteger(row, 0)
	case compactStreamDeltaPack:
		return st.packedDeltaInteger(row)
	case compactStreamPrefixInt, compactStreamRankAffine:
		// Bare, unpadded nonnegative integer spelling only.
		if len(st.data) < 2 || st.data[0]&1 != 0 ||
			st.dictCount != 2 || len(st.dictDir) != 4 ||
			binary.LittleEndian.Uint32(st.dictDir) != 0 ||
			len(st.dictData) != 0 {
			return 0, false
		}
		return st.prefixInteger(row)
	default:
		return 0, false
	}
}

func evalPredicateOnStreamRow(st *compactStreamView, p *LeafPredicate, row int, sc *LateMatScratch) bool {
	// Fast integer paths (zero ASCII formatting!).
	if p.Op == LeafPredEqInt || p.Op == LeafPredRangeInt {
		if iv, ok := compactStreamIntegerValue(st, row); ok {
			var hit bool
			if p.Op == LeafPredEqInt {
				hit = iv == p.IntLo
			} else {
				hit = (iv > p.IntLo || (p.LoIncl && iv == p.IntLo)) &&
					(iv < p.IntHi || (p.HiIncl && iv == p.IntHi))
			}
			if p.Negate {
				return !hit
			}
			return hit
		}
	}

	// Fast structural binary comparisons without string formatting!
	if st.kind == compactStreamStructural {
		if err := openStructuralColumnInto(&sc.colCache, st.data, false); err == nil {
			switch sc.colCache.kind {
			case StructuralTimestamp:
				if p.Op == LeafPredEqTimestamp || p.Op == LeafPredRangeTimestamp {
					delta := unpackBitsAt(sc.colCache.tsData, row, sc.colCache.tsWidth)
					nanos := sc.colCache.tsBase + int64(delta)*sc.colCache.tsScale
					var hit bool
					if p.Op == LeafPredEqTimestamp {
						hit = nanos == p.TSLo
					} else {
						hit = (nanos > p.TSLo || (p.LoIncl && nanos == p.TSLo)) &&
							(nanos < p.TSHi || (p.HiIncl && nanos == p.TSHi))
					}
					if p.Negate {
						return !hit
					}
					return hit
				}
			case StructuralUUID:
				if p.Op == LeafPredEqUUID {
					off := row * 16
					hit := bytes.Equal(sc.colCache.uuidData[off:off+16], p.UUID[:])
					if p.Negate {
						return !hit
					}
					return hit
				}
			case StructuralIP:
				if p.Op == LeafPredEqIPv4 && sc.colCache.ipSize == 4 {
					off := row * 4
					hit := sc.colCache.ipData[off] == p.IPv4[0] &&
						sc.colCache.ipData[off+1] == p.IPv4[1] &&
						sc.colCache.ipData[off+2] == p.IPv4[2] &&
						sc.colCache.ipData[off+3] == p.IPv4[3]
					if p.Negate {
						return !hit
					}
					return hit
				}
			}
		}
	}

	raw, ok := appendStreamValueVCC1(sc.rawBuf[:0], st, row, sc)
	if !ok {
		return false
	}
	sc.rawBuf = raw
	return evalPredicateOnValue(p, raw, true)
}

func isNumberSpelling(raw []byte) bool {
	return len(raw) != 0 && (raw[0] == '-' || raw[0] >= '0' && raw[0] <= '9')
}

// numberInIntRange is LeafPredRangeInt for a number that is not spelled as an
// int64. The ends of the int64 range stand for no bound.
func numberInIntRange(p *LeafPredicate, raw []byte) bool {
	if p.IntLo != math.MinInt64 || !p.LoIncl {
		if c := compareNumberToInt(raw, p.IntLo); c < 0 || c == 0 && !p.LoIncl {
			return false
		}
	}
	if p.IntHi != math.MaxInt64 || !p.HiIncl {
		if c := compareNumberToInt(raw, p.IntHi); c > 0 || c == 0 && !p.HiIncl {
			return false
		}
	}
	return true
}

// compareNumberToInt compares a JSON number with v exactly.
func compareNumberToInt(raw []byte, v int64) int {
	digits, negative := raw, raw[0] == '-'
	if negative {
		digits = raw[1:]
	}
	// The exponent moves the point. One past a million is beyond any int64
	// however far the digits themselves reach.
	point := 0
	if at := bytes.IndexAny(digits, "eE"); at >= 0 {
		exponent := digits[at+1:]
		digits = digits[:at]
		if len(exponent) == 0 {
			return -1
		}
		down := exponent[0] == '-'
		if down || exponent[0] == '+' {
			exponent = exponent[1:]
		}
		for _, c := range exponent {
			point = min(point*10+int(c-'0'), 1<<20)
		}
		if down {
			point = -point
		}
	}
	if at := bytes.IndexByte(digits, '.'); at >= 0 {
		point += at
	} else {
		point += len(digits)
	}
	// whole takes the digits before the point; rest is whether any other is
	// not zero.
	var whole uint64
	rest, huge, at := false, false, 0
	for _, c := range digits {
		if c == '.' {
			continue
		}
		if at >= point {
			rest = rest || c != '0'
		} else if huge = huge || whole >= 1e18; !huge {
			whole = whole*10 + uint64(c-'0')
		}
		at++
	}
	for ; at < point && whole != 0 && !huge; at++ {
		if huge = whole >= 1e18; !huge {
			whole *= 10
		}
	}
	// whole is now under 1e19, which is over any int64.
	order := 0
	switch magnitude := uint64(v); {
	case !huge && !rest && whole == 0:
		return cmp.Compare(0, v)
	case negative != (v < 0):
		order = 1 // a number that is not zero, against zero or the other sign
	case huge:
		order = 1
	default:
		if negative {
			magnitude = -magnitude
		}
		if order = cmp.Compare(whole, magnitude); order == 0 && rest {
			order = 1
		}
	}
	if negative {
		return -order
	}
	return order
}

func evalPredicateOnValue(p *LeafPredicate, raw []byte, present bool) bool {
	if !present {
		hit := p.Op == LeafPredIsMissing || p.Op == LeafPredIsNull
		if p.Negate {
			return !hit
		}
		return hit
	}
	isNull := bytes.Equal(raw, []byte("null"))
	var hit bool
	switch p.Op {
	case LeafPredIsMissing:
		hit = false
	case LeafPredIsNull:
		hit = isNull
	case LeafPredIsNotNull:
		hit = !isNull
	case LeafPredEqInt:
		if v, ok := CanonicalIntValue(raw); ok {
			hit = v == p.IntLo
		} else if isNumberSpelling(raw) {
			hit = compareNumberToInt(raw, p.IntLo) == 0
		}
	case LeafPredRangeInt:
		if v, ok := CanonicalIntValue(raw); ok {
			hit = (v > p.IntLo || (p.LoIncl && v == p.IntLo)) &&
				(v < p.IntHi || (p.HiIncl && v == p.IntHi))
		} else if isNumberSpelling(raw) {
			hit = numberInIntRange(p, raw)
		}
	case LeafPredEqDecimal:
		if !isNull && len(raw) > 0 && raw[0] != '"' {
			hit = decimalSpellingInRange(raw, p.DecLo, p.DecLo, true, true)
		}
	case LeafPredRangeDecimal:
		if !isNull && len(raw) > 0 && raw[0] != '"' {
			hit = decimalSpellingInRange(raw, p.DecLo, p.DecHi, p.LoIncl, p.HiIncl)
		}
	case LeafPredEqString:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			hit = bytes.Equal(raw[1:len(raw)-1], p.Str)
		}
	case LeafPredPrefixString:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			hit = bytes.HasPrefix(raw[1:len(raw)-1], p.Str)
		}
	case LeafPredInStrings:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			inner := raw[1 : len(raw)-1]
			for _, nd := range p.Strs {
				if bytes.Equal(inner, nd) {
					hit = true
					break
				}
			}
		}
	case LeafPredEqTimestamp:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			if nanos, _, _, _, ok := parseTimestampStrict(raw[1 : len(raw)-1]); ok {
				hit = nanos == p.TSLo
			}
		}
	case LeafPredRangeTimestamp:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			if nanos, _, _, _, ok := parseTimestampStrict(raw[1 : len(raw)-1]); ok {
				hit = (nanos > p.TSLo || (p.LoIncl && nanos == p.TSLo)) &&
					(nanos < p.TSHi || (p.HiIncl && nanos == p.TSHi))
			}
		}
	case LeafPredEqUUID:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			var b [16]byte
			if _, ok := parseUUIDStrict(b[:], raw[1:len(raw)-1]); ok {
				hit = b == p.UUID
			}
		}
	case LeafPredEqIPv4:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			if b, ok := parseIPv4Strict(raw[1 : len(raw)-1]); ok {
				hit = b == p.IPv4
			}
		}
	}
	if p.Negate {
		return !hit
	}
	return hit
}

// readRowField extracts a single top-level field from any row (standard, union,
// or KV bag) for multi-shape / rare-KV fallback.
func (v *CompactPrimaryStripeView) readRowField(row int, key []byte, sc *LateMatScratch) (val []byte, present, supported bool) {
	shape := v.rowShape(row)
	if shape < 0 || shape >= v.shapeCount {
		return nil, false, false
	}
	ord := v.shapeOrdinal(row, shape)
	if v.isUnionShape(shape) {
		u, ok := v.unionShapeEntry(shape)
		if !ok {
			return nil, false, false
		}
		col, always, varIdx, st, kv, ok := resolveUnionKey(&u, v.dict, key, sc.unqBuf[:0])
		if !ok {
			return nil, false, false
		}
		if col == -1 {
			return nil, false, true
		}
		if !kv {
			if !always {
				rm := u.rowMask(ord)
				if !u.bitAt(rm, varIdx) {
					return nil, false, true
				}
				ord = u.denseOrdinal(ord, varIdx)
			}
			out, ok := st.appendValue(sc.rawBuf[:0], ord)
			if !ok {
				return nil, false, false
			}
			sc.rawBuf = out
			return out, true, true
		}
		// Scan KV bag trailer for rare singleton key.
		kvRaw := u.streamRaw
		for range u.cols {
			s, ok := admittedCompactStreamWithDict(kvRaw, v.dict)
			if !ok {
				return nil, false, false
			}
			kvRaw = kvRaw[s.encoded:]
		}
		kvView, ok := openUnionKVWithDict(kvRaw, u.rows, v.dict)
		if !ok {
			return nil, false, false
		}
		ks, kc, ok := kvView.rowRange(ord)
		if !ok {
			return nil, false, false
		}
		for i := range kc {
			quoted, ok := kvView.keys.appendValue(sc.keyBuf[:0], ks+i)
			if !ok {
				return nil, false, false
			}
			name, ok := unquoteUnionKey(quoted, sc.unqBuf[:0])
			if !ok {
				return nil, false, false
			}
			if bytes.Equal(name, key) {
				out, ok := kvView.vals.appendValue(sc.rawBuf[:0], ks+i)
				if !ok {
					return nil, false, false
				}
				sc.rawBuf = out
				return out, true, true
			}
		}
		return nil, false, true
	}

	entry, ok := v.shapeEntry(shape)
	if !ok {
		return nil, false, false
	}
	var skel [4096]byte
	var tape [512]vibejson.IndexEntry
	src, index, ok := compactProjectionTemplateIndex(entry.template, skel[:], tape[:])
	if !ok || len(index.Entries) == 0 || index.Entries[0].Kind() != document.Object {
		return nil, false, false
	}
	entries := index.Entries
	child, hole := 1, 0
	for range int(entries[0].Count()) {
		value := child + 1
		if value >= len(entries) || entries[child].Flags()&document.TapeFlagKey == 0 {
			return nil, false, false
		}
		k, ok := compactProjectionKeyBytes(src, &entries[child], sc.unqBuf[:0])
		if !ok {
			return nil, false, false
		}
		holes, ok := compactProjectionSubtreeHoles(entries, value)
		if !ok {
			return nil, false, false
		}
		if holes == 0 && bytes.Equal(k, key) {
			rawConst := src[entries[value].Start:entries[value].End]
			sc.rawBuf = append(sc.rawBuf[:0], rawConst...)
			return sc.rawBuf, true, true
		}
		if holes > 1 && bytes.Equal(k, key) {
			return nil, false, false
		}
		if holes == 1 && bytes.Equal(k, key) {
			if vcc1HasFlag(v) {
				if !loadVCC1RefStreams(entry, v.rows, &sc.vccRefs, &sc.vccRefCount) {
					return nil, false, false
				}
				sc.vccRefValid = true
			} else {
				sc.vccRefValid = false
			}
			st, ok := compactProjectionStreamAt(entry, hole, entry.rows)
			if !ok {
				return nil, false, false
			}
			out, ok := appendStreamValueVCC1(sc.rawBuf[:0], &st, ord, sc)
			if !ok {
				return nil, false, false
			}
			sc.rawBuf = out
			return out, true, true
		}
		hole += holes
		step := int(entries[value].Next)
		if step <= 0 || step > len(entries)-value {
			return nil, false, false
		}
		child = value + step
	}
	return nil, false, true
}
