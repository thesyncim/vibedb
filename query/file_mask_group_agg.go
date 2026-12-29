package query

import (
	"hash/maphash"
	"sort"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	maskGroupMaxKeys = 4
	maskGroupMaxIn   = 64
	maskGroupMaxRows = 8192
)

type maskGroupInSet struct {
	col   int
	isStr bool
	n     int
	ivals [maskGroupMaxIn]int64
	svals [maskGroupMaxIn]string
}

type maskGroupInSets struct {
	n    int
	sets [2]maskGroupInSet
}

type maskGroupAggPlan struct {
	in maskGroupInSets
	maskAggPlan
	keyCount int
	keyCols  [maskGroupMaxKeys]int // index into MaskProjectScratch columns
}

type maskGroupKeyKind uint8

const (
	maskGroupKeyMissing maskGroupKeyKind = iota
	maskGroupKeyNull
	maskGroupKeyBool
	maskGroupKeyInt64
	maskGroupKeyStr
)

type maskGroupKeyVal struct {
	kind maskGroupKeyKind
	bval bool
	ival int64
	soff int
	slen int
}

type maskGroupEntry struct {
	hash  uint64
	first int
	keys  [maskGroupMaxKeys]maskGroupKeyVal
	maskAggTotals
}

type maskGroupAggState struct {
	plan    maskGroupAggPlan
	seed    maphash.Seed
	buckets []int32
	entries []maskGroupEntry
	text    []byte
	order   []int
}

func (g *maskGroupAggState) reset() {
	if len(g.buckets) == 0 {
		g.buckets = make([]int32, 64)
		g.seed = maphash.MakeSeed()
	}
	for i := range g.buckets {
		g.buckets[i] = -1
	}
	g.entries = g.entries[:0]
	g.text = g.text[:0]
	g.order = g.order[:0]
}

func (g *maskGroupAggState) growBuckets() {
	newSize := len(g.buckets) * 2
	if newSize < 64 {
		newSize = 64
	}
	g.buckets = make([]int32, newSize)
	for i := range g.buckets {
		g.buckets[i] = -1
	}
	mask := uint64(newSize - 1)
	for ei := range g.entries {
		slot := g.entries[ei].hash & mask
		for g.buckets[slot] >= 0 {
			slot = (slot + 1) & mask
		}
		g.buckets[slot] = int32(ei)
	}
}

func (p *plan) compileMaskGroupAgg(
	valMap []int,
	numMap []int,
	coveredEq []string,
) (maskGroupAggPlan, bool) {
	var out maskGroupAggPlan
	if !p.grouped || p.singleRow || len(p.groupOrders) != 0 ||
		len(p.groupCols) == 0 || len(p.groupCols) > maskGroupMaxKeys {
		return out, false
	}
	for k, gc := range p.groupCols {
		if gc < 0 || gc >= len(valMap) {
			return out, false
		}
		out.keyCols[k] = valMap[gc]
	}
	out.keyCount = len(p.groupCols)
	if !out.compileColumns(p.columns, p.groupCols, valMap, numMap) {
		return out, false
	}
	// Require ORDER BY terms to reference output columns directly (slot in [0, colCount)).
	for _, o := range p.order {
		if o.slot < 0 || o.slot >= out.colCount {
			return out, false
		}
	}
	ok := out.appendPredicates(p.where, p.valuePaths, valMap, coveredEq, &out.in)
	return out, ok
}

func (root *compiledPredicate) onlySafeEqOnCol(vpIdx int) bool {
	if root == nil {
		return false
	}
	var walk func(n *compiledPredicate, topAnd bool) (sawEq, ok bool)
	walk = func(n *compiledPredicate, topAnd bool) (bool, bool) {
		if n == nil {
			return false, true
		}
		if topAnd && n.kind == predAnd {
			saw := false
			for _, kid := range n.kids {
				ks, ko := walk(kid, true)
				if !ko {
					return false, false
				}
				saw = saw || ks
			}
			return saw, true
		}
		if n.kind == predCmp && n.col == vpIdx {
			if topAnd && n.op == Eq && isSafeCoveredLiteral(n.lit) {
				return true, true
			}
			return false, false
		}
		if n.col == vpIdx && (n.kind == predIsNull || n.kind == predIn || n.kind == predContains ||
			n.kind == predLike || n.kind == predMatch || n.kind == predCmpBound || n.kind == predCmpPath) {
			return false, false
		}
		for _, kid := range n.kids {
			ks, ko := walk(kid, false)
			if !ko {
				return false, false
			}
			if ks {
				return false, false
			}
		}
		return false, true
	}
	saw, ok := walk(root, true)
	return saw && ok
}

func isSafeCoveredLiteral(lit scalar) bool {
	switch lit.kind {
	case kindNumber:
		return lit.isInt
	case kindBool:
		return true
	case kindString:
		return len(lit.sval) <= 64
	default:
		return false
	}
}

func (in *maskGroupInSets) add(col int, lits []scalar) bool {
	if in.n >= len(in.sets) || len(lits) == 0 || len(lits) > maskGroupMaxIn {
		return false
	}
	set := &in.sets[in.n]
	set.col = col
	set.n = len(lits)
	set.isStr = lits[0].kind == kindString
	for i, lit := range lits {
		if set.isStr {
			if lit.kind != kindString {
				return false
			}
			set.svals[i] = lit.sval
		} else {
			if lit.kind != kindNumber || !lit.isInt {
				return false
			}
			set.ivals[i] = lit.ival
		}
	}
	in.n++
	return true
}

func (set *maskGroupInSet) eval(cv storeio.CompactPointValue) (bool, bool) {
	if set.isStr {
		if cv.Kind != storeio.CompactPointString {
			if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
				cv.Kind == storeio.CompactPointInt64 || cv.Kind == storeio.CompactPointBool {
				return false, true
			}
			return false, false
		}
		s := byteview.String(cv.Text)
		// set.svals is sorted (from compiledPredicate.lits).
		lo, hi := 0, set.n
		for lo < hi {
			mid := (lo + hi) >> 1
			if set.svals[mid] < s {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo < set.n && set.svals[lo] == s, true
	}
	if cv.Kind != storeio.CompactPointInt64 {
		if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
			cv.Kind == storeio.CompactPointString || cv.Kind == storeio.CompactPointBool {
			return false, true
		}
		return false, false
	}
	v := cv.IntVal
	lo, hi := 0, set.n
	for lo < hi {
		mid := (lo + hi) >> 1
		if set.ivals[mid] < v {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < set.n && set.ivals[lo] == v, true
}

func hashMixU64(h, x uint64) uint64 {
	h ^= x
	h *= 1099511628211
	return h
}

func hashMaskGroupKeys(seed uint64, sc *storeio.MaskProjectScratch, plan *maskGroupAggPlan, ri int) (uint64, bool) {
	h := seed ^ 14695981039346656037
	for k := range plan.keyCount {
		cv := sc.Col(plan.keyCols[k], ri)
		h = hashMixU64(h, uint64(cv.Kind))
		switch cv.Kind {
		case storeio.CompactPointMissing, storeio.CompactPointNull:
		case storeio.CompactPointBool:
			if cv.BoolVal {
				h = hashMixU64(h, 1)
			}
		case storeio.CompactPointInt64:
			h = hashMixU64(h, uint64(cv.IntVal))
		case storeio.CompactPointString:
			for _, b := range cv.Text {
				h = hashMixU64(h, uint64(b))
			}
		default:
			return 0, false
		}
	}
	return h, true
}

func (entry *maskGroupEntry) matches(text []byte, sc *storeio.MaskProjectScratch, plan *maskGroupAggPlan, ri int) bool {
	for k := range plan.keyCount {
		cv := sc.Col(plan.keyCols[k], ri)
		ek := &entry.keys[k]
		switch cv.Kind {
		case storeio.CompactPointMissing:
			if ek.kind != maskGroupKeyMissing && ek.kind != maskGroupKeyNull {
				return false
			}
		case storeio.CompactPointNull:
			if ek.kind != maskGroupKeyNull && ek.kind != maskGroupKeyMissing {
				return false
			}
		case storeio.CompactPointBool:
			if ek.kind != maskGroupKeyBool || ek.bval != cv.BoolVal {
				return false
			}
		case storeio.CompactPointInt64:
			if ek.kind != maskGroupKeyInt64 || ek.ival != cv.IntVal {
				return false
			}
		case storeio.CompactPointString:
			if ek.kind != maskGroupKeyStr || byteview.String(text[ek.soff:ek.soff+ek.slen]) != byteview.String(cv.Text) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (s *fileSmallScan) onMaskProjectedGroupAggBatch(sc *storeio.MaskProjectScratch) error {
	if err := s.work.cancel.err(); err != nil {
		return err
	}
	nRows := sc.RowCount()
	if nRows == 0 {
		return nil
	}
	g := s.maskGroup
	plan := &g.plan
	filterKeys := s.span != nil && s.span.keep.filter != nil
	baseRow := s.maskRows
	s.maskRows += nRows
	seedVal := maphash.Bytes(g.seed, nil)

	for ri := range nRows {
		if filterKeys && !s.span.kept(sc.Key(ri)) {
			continue
		}
		matched := true
		for pi := range plan.predCount {
			m, ok := plan.preds[pi].eval(sc.Col(plan.preds[pi].col, ri))
			if !ok {
				s.maskFellBack = true
				return errFileSmallDeclined
			}
			if !m {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}
		for ii := range plan.in.n {
			m, ok := plan.in.sets[ii].eval(sc.Col(plan.in.sets[ii].col, ri))
			if !ok {
				s.maskFellBack = true
				return errFileSmallDeclined
			}
			if !m {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}

		h, hok := hashMaskGroupKeys(seedVal, sc, plan, ri)
		if !hok {
			s.maskFellBack = true
			return errFileSmallDeclined
		}
		mask := uint64(len(g.buckets) - 1)
		slot := h & mask
		ei := -1
		for {
			cand := g.buckets[slot]
			if cand < 0 {
				break
			}
			if g.entries[cand].hash == h && g.entries[cand].matches(g.text, sc, plan, ri) {
				ei = int(cand)
				break
			}
			slot = (slot + 1) & mask
		}
		if ei < 0 {
			if len(g.entries) >= maskGroupMaxRows {
				s.maskFellBack = true
				return errFileSmallDeclined
			}
			if (len(g.entries)+1)*4 >= len(g.buckets)*3 {
				g.growBuckets()
				mask = uint64(len(g.buckets) - 1)
				slot = h & mask
				for g.buckets[slot] >= 0 {
					slot = (slot + 1) & mask
				}
			}
			ei = len(g.entries)
			g.entries = append(g.entries, maskGroupEntry{hash: h, first: baseRow + ri})
			entry := &g.entries[ei]
			for k := range plan.keyCount {
				cv := sc.Col(plan.keyCols[k], ri)
				switch cv.Kind {
				case storeio.CompactPointMissing:
					entry.keys[k] = maskGroupKeyVal{kind: maskGroupKeyMissing}
				case storeio.CompactPointNull:
					entry.keys[k] = maskGroupKeyVal{kind: maskGroupKeyNull}
				case storeio.CompactPointBool:
					entry.keys[k] = maskGroupKeyVal{kind: maskGroupKeyBool, bval: cv.BoolVal}
				case storeio.CompactPointInt64:
					entry.keys[k] = maskGroupKeyVal{kind: maskGroupKeyInt64, ival: cv.IntVal}
				case storeio.CompactPointString:
					off := len(g.text)
					g.text = append(g.text, cv.Text...)
					entry.keys[k] = maskGroupKeyVal{kind: maskGroupKeyStr, soff: off, slen: len(cv.Text)}
				}
			}
			g.buckets[slot] = int32(ei)
		}

		entry := &g.entries[ei]
		for c := range plan.colCount {
			switch plan.aggKind[c] {
			case aggNone:
			case aggCount:
				colIdx := plan.aggCol[c]
				if colIdx < 0 {
					entry.counts[c]++
				} else {
					k := sc.Col(colIdx, ri).Kind
					if k != storeio.CompactPointNull && k != storeio.CompactPointMissing {
						entry.counts[c]++
					}
				}
			case aggSum:
				cv := sc.Col(plan.aggCol[c], ri)
				if cv.Kind == storeio.CompactPointNull || cv.Kind == storeio.CompactPointMissing ||
					cv.Kind == storeio.CompactPointString || cv.Kind == storeio.CompactPointBool {
					continue
				}
				if cv.Kind != storeio.CompactPointInt64 || !entry.addInt(c, cv.IntVal) {
					s.maskFellBack = true
					return errFileSmallDeclined
				}
			}
		}
	}
	return nil
}

func (g *maskGroupAggState) entryScalar(ei, col int) scalar {
	entry := &g.entries[ei]
	switch g.plan.aggKind[col] {
	case aggNone:
		kv := &entry.keys[g.plan.aggCol[col]]
		switch kv.kind {
		case maskGroupKeyMissing:
			return scalar{}
		case maskGroupKeyNull:
			return scalar{kind: kindNull, raw: nullBytes}
		case maskGroupKeyBool:
			if kv.bval {
				return scalar{kind: kindBool, bval: true, raw: trueBytes}
			}
			return scalar{kind: kindBool, bval: false, raw: falseBytes}
		case maskGroupKeyInt64:
			return scalar{kind: kindNumber, isInt: true, ival: kv.ival}
		case maskGroupKeyStr:
			s := byteview.String(g.text[kv.soff : kv.soff+kv.slen])
			return scalar{kind: kindString, sval: s}
		default:
			return scalar{}
		}
	case aggCount:
		return scalar{kind: kindNumber, isInt: true, ival: int64(entry.counts[col])}
	case aggSum:
		if entry.counts[col] == 0 {
			return scalar{kind: kindNull, raw: nullBytes}
		}
		return scalar{kind: kindNumber, isInt: true, ival: entry.sums[col]}
	default:
		return scalar{}
	}
}

func (p *plan) fillMaskGroupResult(dst *Result, g *maskGroupAggState, cancel *CancelFlag) error {
	n := len(g.entries)
	g.order = resize(g.order, n)
	for i := range n {
		g.order[i] = i
	}
	if len(p.order) > 0 && n > 1 {
		sort.Slice(g.order, func(i, j int) bool {
			ai, bi := g.order[i], g.order[j]
			for _, o := range p.order {
				sa := g.entryScalar(ai, o.slot)
				sb := g.entryScalar(bi, o.slot)
				if c := compareOrderedScalar(sa, sb, o.dir); c != 0 {
					return c < 0
				}
			}
			return g.entries[ai].first < g.entries[bi].first
		})
	}
	limit := n
	if p.hasLimit && p.limit < limit {
		limit = p.limit
	}
	if err := dst.prepare(p, limit); err != nil {
		return err
	}
	for row := range limit {
		if err := cancel.checkpoint(row); err != nil {
			return err
		}
		ei := g.order[row]
		for col := range g.plan.colCount {
			sc := g.entryScalar(ei, col)
			cell := cellFromScalar(sc)
			if err := dst.admitResultCell(cell); err != nil {
				return err
			}
			dst.Columns[col].Cells[row] = dst.ownFileCell(cell)
		}
	}
	return nil
}
