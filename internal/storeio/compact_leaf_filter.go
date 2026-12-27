package storeio

import (
	"bytes"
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
	return op != LeafPredIsNull && op != LeafPredIsMissing
}

func (p *LeafPredicate) matchesMissing() bool {
	match := !p.Op.RequiresPresence()
	return match != p.Negate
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
	constants    leafConstants
	projCols     [64]int // >=0: hole/union col, -1: absent, -2: constant (constSlot c)
	projAlways   [64]bool
	projVarIdx   [64]int
	projStream   [64]compactStreamView
	pred, or     leafPredicateColumns
	order        [32]int
	colCache     StructuralColumn
	dictCol      TableDictFSSTColumn
	// Cross-leaf template hole cache for identical shape templates (zero allocs).
	tplStatic    []byte
	tplEnds      []byte
	tplAggHoles  [32]int
	tplConstants leafConstants
	tplPredSig   uint64
	tplOrSig     uint64
	tplAggSig    uint64
	tplHasCache  bool
	tplSupported bool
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
	if !sc.begin(query) || len(query.Project) > len(sc.projCols) {
		return 0, false, nil
	}
	if v.rows == 0 {
		return 0, true, nil
	}
	if len(v.overflow) != 0 {
		return 0, false, nil
	}

	if !v.templateMayMatch(query.Preds, query.OrPreds) {
		sc.SkippedByTemplate = true
		return 0, true, nil
	}

	// Ensure reusable vals slice has capacity for query.Project.
	if cap(sc.vals) < len(query.Project) {
		sc.vals = make([][]byte, len(query.Project))
	} else {
		sc.vals = sc.vals[:len(query.Project)]
	}

	switch {
	case v.shapeCount != 1:
		return v.execLateMatMultiShape(query, sc, visit)
	case v.hasUnion:
		return v.execLateMatUnion(query, sc, visit)
	default:
		return v.execLateMatStandard(query, sc, visit)
	}
}

func (v *CompactPrimaryStripeView) execLateMatStandard(
	query *LeafQuery,
	sc *LateMatScratch,
	visit func(row int, vals [][]byte, missingMask uint64) error,
) (int, bool, error) {
	entry, ok := v.standardFilterShape(sc)
	if !ok {
		return 0, false, nil
	}
	// Resolve all referenced keys in one template pass.
	if !sc.resolveStandardColumns(entry, query.Preds, query.OrPreds, query.Project, nil) {
		return 0, false, nil
	}
	if !sc.orderPredicates(query.Preds, &sc.pred.index) {
		return 0, true, nil
	}

	matched := 0
	selection := leafSelection{view: v, sc: sc}
	for base := 0; base < v.rows; base += 256 {
		chunkRows := min(256, v.rows-base)
		var mask leafSelMask
		if !selection.selectChunk(query.Preds, query.OrPreds, base, chunkRows, &mask) {
			return 0, false, nil
		}
		if mask.isZero() {
			continue
		}

		// Materialize projected columns for surviving rows.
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
							sc.vals[c] = sc.constants.value(c)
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
	kv, ok := sc.resolveUnionPredicates(&u, v.dict, query.Preds, query.OrPreds)
	if !ok {
		return 0, false, nil
	}
	if kv {
		return v.execLateMatMultiShape(query, sc, visit)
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
	if !sc.orderPredicates(query.Preds, &sc.pred.index) {
		return 0, true, nil
	}

	matched := 0
	selection := leafSelection{view: v, sc: sc, union: &u}
	for base := 0; base < u.rows; base += 256 {
		chunkRows := min(256, u.rows-base)
		var mask leafSelMask
		if !selection.selectChunk(query.Preds, query.OrPreds, base, chunkRows, &mask) {
			return 0, false, nil
		}
		if mask.isZero() {
			continue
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
		match, supported := v.matchesLeafRow(row, query.Preds, query.OrPreds, sc)
		if !supported {
			return 0, false, nil
		}
		if !match {
			continue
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

// resolveStandardColumns walks the template once. Projection binds streams
// immediately. Aggregates cache hole numbers and open streams only for
// surviving rows, so a projection must leave that cache intact.
func (sc *LateMatScratch) resolveStandardColumns(
	entry compactPrimaryShapeView, preds, orPreds []LeafPredicate,
	project [][]byte, specs []LeafAggSpec,
) bool {
	var skel [4096]byte
	var tape [512]vibejson.IndexEntry
	src, index, ok := compactProjectionTemplateIndex(entry.template, skel[:], tape[:])
	if !ok || len(index.Entries) == 0 || index.Entries[0].Kind() != document.Object {
		return false
	}

	predCols, orCols := &sc.pred.index, &sc.or.index
	constants := &sc.constants
	if len(specs) != 0 {
		predCols, orCols = &sc.pred.aggHoles, &sc.or.aggHoles
		constants = &sc.tplConstants
	}
	constants.buf = constants.buf[:0]
	for i := range preds {
		predCols[i] = -1
	}
	for i := range orPreds {
		orCols[i] = -1
	}
	for i := range project {
		sc.projCols[i] = -1
	}
	for i := range specs {
		sc.tplAggHoles[i] = -1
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

		// Multiple predicates and outputs can reference the same member.
		// Copy its literal or open its stream at most once.
		var stream *compactStreamView
		constOff := -1
		bind := func(col *int, slot int, dst *compactStreamView) bool {
			switch holes {
			case 0:
				raw := src[entries[value].Start:entries[value].End]
				if constOff < 0 {
					constOff = len(constants.buf)
					constants.buf = append(constants.buf, raw...)
				}
				*col = -2
				constants.off[slot] = int32(constOff)
				constants.length[slot] = int32(len(raw))
			case 1:
				*col = hole
				if len(specs) != 0 {
					return true
				}
				if stream != nil {
					*dst = *stream
					return true
				}
				st, ok := compactProjectionStreamAt(entry, hole, entry.rows)
				if !ok {
					return false
				}
				*dst = st
				stream = dst
			default:
				// Referenced nested values with multiple holes need full decode.
				return false
			}
			return true
		}
		for i := range preds {
			if bytes.Equal(key, preds[i].Key) && !bind(&predCols[i], leafPredSlot+i, &sc.pred.stream[i]) {
				return false
			}
		}
		for i := range orPreds {
			if bytes.Equal(key, orPreds[i].Key) && !bind(&orCols[i], leafOrSlot+i, &sc.or.stream[i]) {
				return false
			}
		}
		for i := range project {
			if bytes.Equal(key, project[i]) && !bind(&sc.projCols[i], i, &sc.projStream[i]) {
				return false
			}
		}
		for i := range specs {
			if specs[i].Op != LeafAggCountStar && bytes.Equal(key, specs[i].Key) && !bind(&sc.tplAggHoles[i], i, nil) {
				return false
			}
		}

		hole += holes
		step := int(entries[value].Next)
		if step <= 0 || step > len(entries)-value {
			return false
		}
		child = value + step
	}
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
