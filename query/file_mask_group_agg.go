package query

import (
	"hash/maphash"
	"sort"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	maskGroupMaxKeys  = 4
	maskGroupMaxCols  = 8
	maskGroupMaxPreds = 8
	maskGroupMaxIn    = 64
	maskGroupMaxRows  = 8192
)

type maskGroupInSet struct {
	col   int
	isStr bool
	n     int
	ivals [maskGroupMaxIn]int64
	svals [maskGroupMaxIn]string
}

type maskGroupAggPlan struct {
	predCount int
	preds     [maskGroupMaxPreds]maskAggPred
	inCount   int
	inSets    [2]maskGroupInSet

	keyCount int
	keyCols  [maskGroupMaxKeys]int // index into MaskProjectScratch columns

	colCount int
	aggKind  [maskGroupMaxCols]aggKind
	aggCol   [maskGroupMaxCols]int // projected col idx for SUM/COUNT(col), group key idx for aggNone, -1 for COUNT(*)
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
	hash   uint64
	first  int
	keys   [maskGroupMaxKeys]maskGroupKeyVal
	counts [maskGroupMaxCols]int
	sums   [maskGroupMaxCols]int64
	numN   [maskGroupMaxCols]int
}

type maskGroupAggState struct {
	plan    maskGroupAggPlan
	seed    maphash.Seed
	buckets []int32
	entries []maskGroupEntry
	text    []byte
	order   []int
	curKeys [maskGroupMaxKeys]maskGroupKeyVal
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

func compileMaskGroupAgg(
	p *plan,
	valMap []int,
	numMap []int,
	coveredEq []string,
) (maskGroupAggPlan, bool) {
	var out maskGroupAggPlan
	if !p.grouped || p.singleRow ||
		len(p.groupCols) == 0 || len(p.groupCols) > maskGroupMaxKeys ||
		len(p.columns) == 0 || len(p.columns) > maskGroupMaxCols {
		return out, false
	}
	for k, gc := range p.groupCols {
		if gc < 0 || gc >= len(valMap) {
			return out, false
		}
		out.keyCols[k] = valMap[gc]
	}
	out.keyCount = len(p.groupCols)
	for c, col := range p.columns {
		switch col.agg {
		case aggNone:
			// Must match one of p.groupCols directly.
			matched := -1
			for k, gc := range p.groupCols {
				if col.value == gc {
					matched = k
					break
				}
			}
			if matched < 0 {
				return out, false
			}
			out.aggKind[c] = aggNone
			out.aggCol[c] = matched
		case aggCount:
			if col.value >= 0 {
				if col.value >= len(valMap) {
					return out, false
				}
				out.aggCol[c] = valMap[col.value]
			} else {
				out.aggCol[c] = -1
			}
			out.aggKind[c] = aggCount
		case aggSum:
			if col.argType.IsFloat() || col.num < 0 || col.num >= len(numMap) {
				return out, false
			}
			out.aggKind[c] = aggSum
			out.aggCol[c] = numMap[col.num]
		default:
			return out, false
		}
	}
	out.colCount = len(p.columns)
	// Require ORDER BY terms to reference output columns directly (slot in [0, colCount)).
	for _, o := range p.order {
		if o.slot < 0 || o.slot >= out.colCount {
			return out, false
		}
	}
	if p.where != nil {
		if !appendMaskGroupPreds(&out, p.where, p.valuePaths, valMap, coveredEq) {
			return out, false
		}
	}
	return out, true
}

func isCoveredEqCol(path string, coveredEq []string) bool {
	for _, c := range coveredEq {
		if c == path {
			return true
		}
	}
	return false
}

func predOnlySafeEqOnCol(root *compiledPredicate, vpIdx int) bool {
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

func appendMaskGroupPreds(
	out *maskGroupAggPlan,
	node *compiledPredicate,
	valuePaths []compiledPath,
	valMap []int,
	coveredEq []string,
) bool {
	if node == nil {
		return true
	}
	switch node.kind {
	case predAnd:
		for _, kid := range node.kids {
			if !appendMaskGroupPreds(out, kid, valuePaths, valMap, coveredEq) {
				return false
			}
		}
		return true
	case predCmp:
		if node.col < 0 || node.col >= len(valMap) {
			return false
		}
		if node.op == Eq && isSafeCoveredLiteral(node.lit) &&
			isCoveredEqCol(valuePaths[node.col].indexPath(), coveredEq) {
			return true
		}
		if out.predCount >= len(out.preds) {
			return false
		}
		col := valMap[node.col]
		switch node.lit.kind {
		case kindNumber:
			if !node.lit.isInt {
				return false
			}
			out.preds[out.predCount] = maskAggPred{col: col, kind: maskAggPredInt, op: node.op, ival: node.lit.ival}
		case kindString:
			out.preds[out.predCount] = maskAggPred{col: col, kind: maskAggPredStr, op: node.op, sval: node.lit.sval}
		case kindBool:
			out.preds[out.predCount] = maskAggPred{col: col, kind: maskAggPredBool, op: node.op, bval: node.lit.bval}
		default:
			return false
		}
		out.predCount++
		return true
	case predIn:
		if out.inCount >= len(out.inSets) || node.col < 0 || node.col >= len(valMap) ||
			len(node.lits) == 0 || len(node.lits) > maskGroupMaxIn {
			return false
		}
		set := &out.inSets[out.inCount]
		set.col = valMap[node.col]
		set.n = len(node.lits)
		switch node.lits[0].kind {
		case kindString:
			set.isStr = true
			for i, l := range node.lits {
				if l.kind != kindString {
					return false
				}
				set.svals[i] = l.sval
			}
		case kindNumber:
			if !node.lits[0].isInt {
				return false
			}
			set.isStr = false
			for i, l := range node.lits {
				if l.kind != kindNumber || !l.isInt {
					return false
				}
				set.ivals[i] = l.ival
			}
		default:
			return false
		}
		out.inCount++
		return true
	case predIsNull:
		if out.predCount >= len(out.preds) || node.col < 0 || node.col >= len(valMap) {
			return false
		}
		out.preds[out.predCount] = maskAggPred{col: valMap[node.col], kind: maskAggPredIsNull}
		out.predCount++
		return true
	case predNot:
		if len(node.kids) == 1 && node.kids[0] != nil && node.kids[0].kind == predIsNull {
			k := node.kids[0]
			if out.predCount >= len(out.preds) || k.col < 0 || k.col >= len(valMap) {
				return false
			}
			out.preds[out.predCount] = maskAggPred{col: valMap[k.col], kind: maskAggPredIsNotNull}
			out.predCount++
			return true
		}
		return false
	default:
		return false
	}
}

func evalMaskGroupInSet(set *maskGroupInSet, cv storeio.CompactPointValue) (bool, bool) {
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

func maskGroupEntryMatches(entry *maskGroupEntry, text []byte, sc *storeio.MaskProjectScratch, plan *maskGroupAggPlan, ri int) bool {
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
	if err := s.work.checkCanceled(); err != nil {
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
			m, ok := evalMaskAggPred(&plan.preds[pi], sc.Col(plan.preds[pi].col, ri))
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
		for ii := range plan.inCount {
			m, ok := evalMaskGroupInSet(&plan.inSets[ii], sc.Col(plan.inSets[ii].col, ri))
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
			if g.entries[cand].hash == h && maskGroupEntryMatches(&g.entries[cand], g.text, sc, plan, ri) {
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
				if cv.Kind != storeio.CompactPointInt64 {
					s.maskFellBack = true
					return errFileSmallDeclined
				}
				if entry.numN[c] == 0 {
					entry.sums[c] = cv.IntVal
					entry.numN[c] = 1
				} else {
					sum, ok := checkedAddInt64(entry.sums[c], cv.IntVal)
					if !ok {
						s.maskFellBack = true
						return errFileSmallDeclined
					}
					entry.sums[c] = sum
					entry.numN[c]++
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
		if entry.numN[col] == 0 {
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
	if err := prepareResult(dst, p, limit); err != nil {
		return err
	}
	for row := range limit {
		if err := cancellationCheckpoint(cancel, row); err != nil {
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
