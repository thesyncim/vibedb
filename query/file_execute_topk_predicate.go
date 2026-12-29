package query

import (
	"cmp"
	"strconv"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (pred *compiledPredicate) topKPathHasStringCmp(paths []compiledPath, indexPath string) bool {
	if pred == nil {
		return false
	}
	switch pred.kind {
	case predCmp:
		return pred.lit.kind == kindString && pred.col >= 0 && pred.col < len(paths) &&
			paths[pred.col].indexPath() == indexPath
	case predAnd, predOr:
		for _, k := range pred.kids {
			if k.topKPathHasStringCmp(paths, indexPath) {
				return true
			}
		}
	}
	return false
}

const maxRangeBoundNoAllocDepth = 16

type rangeBoundVal struct {
	lower    *compiledPredicate
	lowerVal scalar
	lowerInc bool
	upper    *compiledPredicate
	upperVal scalar
	upperInc bool
}

func (rb *rangeBoundVal) mergeLower(cand *compiledPredicate, val scalar, inc bool) {
	if rb.lower == nil {
		rb.lower, rb.lowerVal, rb.lowerInc = cand, val, inc
		return
	}
	if val.kind != rb.lowerVal.kind {
		return
	}
	c := compareScalar(val, rb.lowerVal)
	if c > 0 || (c == 0 && !inc && rb.lowerInc) {
		rb.lower, rb.lowerVal, rb.lowerInc = cand, val, inc
	}
}

func (rb *rangeBoundVal) mergeUpper(cand *compiledPredicate, val scalar, inc bool) {
	if rb.upper == nil {
		rb.upper, rb.upperVal, rb.upperInc = cand, val, inc
		return
	}
	if val.kind != rb.upperVal.kind {
		return
	}
	c := compareScalar(val, rb.upperVal)
	if c < 0 || (c == 0 && !inc && rb.upperInc) {
		rb.upper, rb.upperVal, rb.upperInc = cand, val, inc
	}
}

func (rb rangeBoundVal) toIndexRange(w *Workspace) (store.IndexRange, bool) {
	if rb.lower == nil && rb.upper == nil {
		return store.IndexRange{}, false
	}
	var span store.IndexRange
	if rb.lower != nil {
		needle, present, bindable := rb.lower.comparisonNeedle(w)
		if !bindable || !present {
			return store.IndexRange{}, false
		}
		span.Lower, span.HasLower, span.LowerInclusive = needle, true, rb.lowerInc
	}
	if rb.upper != nil {
		needle, present, bindable := rb.upper.comparisonNeedle(w)
		if !bindable || !present {
			return store.IndexRange{}, false
		}
		span.Upper, span.HasUpper, span.UpperInclusive = needle, true, rb.upperInc
	}
	return span, span.HasLower || span.HasUpper
}

func (p *compiledPredicate) collectRangeBoundsVal(
	path string,
	paths []compiledPath,
	w *Workspace,
	allowEq bool,
	depth, maxDepth int,
) (rangeBoundVal, bool) {
	var rb rangeBoundVal
	if p == nil {
		return rb, true
	}
	if maxDepth > 0 && depth >= maxDepth {
		return rb, false
	}
	switch p.kind {
	case predAnd:
		for _, kid := range p.kids {
			krb, ok := kid.collectRangeBoundsVal(path, paths, w, allowEq, depth+1, maxDepth)
			if !ok {
				return rangeBoundVal{}, false
			}
			if krb.lower != nil {
				rb.mergeLower(krb.lower, krb.lowerVal, krb.lowerInc)
			}
			if krb.upper != nil {
				rb.mergeUpper(krb.upper, krb.upperVal, krb.upperInc)
			}
		}
		return rb, true
	case predOr:
		if len(p.kids) < 2 {
			if len(p.kids) == 1 {
				return p.kids[0].collectRangeBoundsVal(path, paths, w, allowEq, depth+1, maxDepth)
			}
			return rb, true
		}
		var (
			orLo, orHi       *compiledPredicate
			orLoVal, orHiVal scalar
			orLoInc, orHiInc bool
			hasLo, hasHi     = true, true
		)
		for _, kid := range p.kids {
			krb, ok := kid.collectRangeBoundsVal(path, paths, w, true, depth+1, maxDepth)
			if !ok {
				return rangeBoundVal{}, false
			}
			if hasLo {
				if krb.lower == nil {
					hasLo = false
				} else if orLo == nil {
					orLo, orLoVal, orLoInc = krb.lower, krb.lowerVal, krb.lowerInc
				} else if krb.lowerVal.kind != orLoVal.kind {
					hasLo = false
				} else {
					c := compareScalar(krb.lowerVal, orLoVal)
					if c < 0 || (c == 0 && krb.lowerInc && !orLoInc) {
						orLo, orLoVal, orLoInc = krb.lower, krb.lowerVal, krb.lowerInc
					}
				}
			}
			if hasHi {
				if krb.upper == nil {
					hasHi = false
				} else if orHi == nil {
					orHi, orHiVal, orHiInc = krb.upper, krb.upperVal, krb.upperInc
				} else if krb.upperVal.kind != orHiVal.kind {
					hasHi = false
				} else {
					c := compareScalar(krb.upperVal, orHiVal)
					if c > 0 || (c == 0 && krb.upperInc && !orHiInc) {
						orHi, orHiVal, orHiInc = krb.upper, krb.upperVal, krb.upperInc
					}
				}
			}
			if !hasLo && !hasHi {
				return rb, true
			}
		}
		if hasLo && orLo != nil {
			rb.mergeLower(orLo, orLoVal, orLoInc)
		}
		if hasHi && orHi != nil {
			rb.mergeUpper(orHi, orHiVal, orHiInc)
		}
		return rb, true
	case predCmp, predCmpBound:
		if p.indexPath(paths) != path {
			return rb, true
		}
		if !orderedRangeOp(p.op) && !(allowEq && p.op == Eq) {
			return rb, true
		}
		if _, present, bindable := p.comparisonNeedle(w); !bindable || !present {
			return rb, true
		}
		value, present, bindable := p.comparisonScalar(w)
		if !bindable || !present {
			return rb, true
		}
		switch p.op {
		case Gt, Ge:
			rb.mergeLower(p, value, p.op == Ge)
		case Lt, Le:
			rb.mergeUpper(p, value, p.op == Le)
		case Eq:
			rb.mergeLower(p, value, true)
			rb.mergeUpper(p, value, true)
		}
		return rb, true
	default:
		return rb, true
	}
}

func (p *compiledPredicate) findRangeBoundsNoAlloc(
	path string,
	paths []compiledPath,
	w *Workspace,
) (store.IndexRange, bool) {
	rb, ok := p.collectRangeBoundsVal(path, paths, w, false, 0, maxRangeBoundNoAllocDepth)
	if !ok {
		return p.findRangeBounds(path, paths, w)
	}
	return rb.toIndexRange(w)
}

func (s *fileSmallScan) compileTopKPred(pred *compiledPredicate) int {
	if pred == nil {
		return -2 // always true
	}
	switch pred.kind {
	case predAnd:
		return s.appendTopKBool(topKPredAnd, pred.kids)
	case predOr:
		return s.appendTopKBool(topKPredOr, pred.kids)
	case predIsNull:
		if pred.col < 0 || pred.col >= len(s.maskValColMap) || s.topKIsConst[pred.col] {
			return -1
		}
		idx := len(s.topKPredNodes)
		s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
			op:     topKPredIsNull,
			colIdx: s.maskValColMap[pred.col],
		})
		return idx
	case predCmp:
		if pred.sem != semanticDefault || pred.col < 0 || pred.col >= len(s.maskValColMap) {
			return -1
		}
		if s.topKIsConst[pred.col] {
			if pred.op == Eq && pred.lit.kind != kindNull && compareScalar(s.topKConst[pred.col], pred.lit) == 0 {
				return -2
			}
			return -1
		}
		colIdx := s.maskValColMap[pred.col]
		idx := len(s.topKPredNodes)
		switch {
		case pred.lit.kind == kindNumber && pred.lit.isInt:
			s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
				op: topKPredCmpInt, cmpOp: pred.op, colIdx: colIdx, ival: pred.lit.ival,
			})
			return idx
		case pred.lit.kind == kindString:
			s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
				op: topKPredCmpStr, cmpOp: pred.op, colIdx: colIdx, sval: pred.lit.sval,
			})
			return idx
		case pred.lit.kind == kindBool:
			if pred.op != Eq && pred.op != Ne {
				return -1
			}
			s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
				op: topKPredCmpBool, cmpOp: pred.op, colIdx: colIdx, bval: pred.lit.bval,
			})
			return idx
		}
		return -1
	case predContains:
		if pred.col < 0 || pred.col >= len(s.maskValColMap) || s.topKIsConst[pred.col] {
			return -1
		}
		idx := len(s.topKPredNodes)
		fk, fv, fStr, fOK := extractTopKFlatSinglePair(pred.needle)
		s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
			op: topKPredContains, colIdx: s.maskValColMap[pred.col], needle: pred.needle,
			flatKey: fk, flatVal: fv, hasFlat: fOK, flatStr: fStr,
		})
		return idx
	default:
		return -1
	}
}

func (s *fileSmallScan) appendTopKBool(op topKPredOp, kids []*compiledPredicate) int {
	// Reserve contiguous slot headers for direct children first; then fill nested
	// children beneath each slot's own index.
	var childIdx [16]int
	if len(kids) == 0 || len(kids) > len(childIdx) {
		return -1
	}
	base := len(s.topKPredNodes)
	for range len(kids) {
		s.topKPredNodes = append(s.topKPredNodes, topKPredNode{})
	}
	n := 0
	for _, k := range kids {
		idx := s.compileTopKPred(k)
		if idx == -1 {
			return -1
		}
		if op == topKPredAnd && idx == -2 {
			continue
		}
		if op == topKPredOr && idx == -2 {
			return -2
		}
		childIdx[n] = idx
		n++
	}
	if n == 0 {
		if op == topKPredAnd {
			return -2
		}
		return -1
	}
	if n == 1 {
		return childIdx[0]
	}
	// Copy resolved child headers into the contiguous [base..base+n) slice.
	for i := range n {
		s.topKPredNodes[base+i] = s.topKPredNodes[childIdx[i]]
	}
	idx := len(s.topKPredNodes)
	s.topKPredNodes = append(s.topKPredNodes, topKPredNode{
		op:       op,
		firstKid: base,
		kidCount: n,
	})
	return idx
}

func (s *fileSmallScan) evalTopKNode(idx int, vals []storeio.CompactPointValue) bool {
	nd := &s.topKPredNodes[idx]
	switch nd.op {
	case topKPredAnd:
		for i := range nd.kidCount {
			if !s.evalTopKNode(nd.firstKid+i, vals) {
				return false
			}
		}
		return true
	case topKPredOr:
		for i := range nd.kidCount {
			if s.evalTopKNode(nd.firstKid+i, vals) {
				return true
			}
		}
		return false
	case topKPredIsNull:
		k := vals[nd.colIdx].Kind
		return k == storeio.CompactPointMissing || k == storeio.CompactPointNull
	case topKPredCmpInt:
		cv := vals[nd.colIdx]
		if cv.Kind != storeio.CompactPointInt64 {
			return false
		}
		switch nd.cmpOp {
		case Eq:
			return cv.IntVal == nd.ival
		case Ne:
			return cv.IntVal != nd.ival
		case Lt:
			return cv.IntVal < nd.ival
		case Le:
			return cv.IntVal <= nd.ival
		case Gt:
			return cv.IntVal > nd.ival
		case Ge:
			return cv.IntVal >= nd.ival
		}
	case topKPredCmpStr:
		cv := vals[nd.colIdx]
		if cv.Kind != storeio.CompactPointString {
			return false
		}
		c := cmp.Compare(byteview.String(cv.Text), nd.sval)
		switch nd.cmpOp {
		case Eq:
			return c == 0
		case Ne:
			return c != 0
		case Lt:
			return c < 0
		case Le:
			return c <= 0
		case Gt:
			return c > 0
		case Ge:
			return c >= 0
		}
	case topKPredCmpBool:
		cv := vals[nd.colIdx]
		if cv.Kind != storeio.CompactPointBool {
			return false
		}
		if nd.cmpOp == Eq {
			return cv.BoolVal == nd.bval
		}
		return cv.BoolVal != nd.bval
	case topKPredContains:
		cv := vals[nd.colIdx]
		if nd.hasFlat {
			switch cv.Kind {
			case storeio.CompactPointString:
				return nd.flatStr && byteview.String(cv.Text) == nd.flatVal
			case storeio.CompactPointBool:
				return !nd.flatStr && ((nd.flatVal == "true" && cv.BoolVal) || (nd.flatVal == "false" && !cv.BoolVal))
			case storeio.CompactPointNull:
				return !nd.flatStr && nd.flatVal == "null"
			case storeio.CompactPointMissing, storeio.CompactPointInt64:
				return false
			case storeio.CompactPointRaw:
				if len(cv.Raw) == 0 {
					return false
				}
				if m, ok := matchTopKFlatSinglePair(cv.Raw, nd.flatKey, nd.flatVal, nd.flatStr); ok {
					return m
				}
			default:
				return false
			}
		} else if cv.Kind != storeio.CompactPointRaw || len(cv.Raw) == 0 {
			return false
		}
		haystack, err := s.work.eval.containsTape(cv.Raw)
		return err == nil && haystack.Root().Contains(nd.needle.Root())
	}
	return false
}

func (s *fileSmallScan) evalOrderedTopKRow(p *plan, vals []storeio.CompactPointValue) bool {
	if s.topKPredRoot == -2 {
		return true
	}
	if s.topKPredRoot >= 0 {
		return s.evalTopKNode(s.topKPredRoot, vals)
	}
	s.maskText = s.maskText[:0]
	for ci := range p.valuePaths {
		if ci < len(s.topKIsConst) && s.topKIsConst[ci] {
			s.topKRowSlots[ci] = s.topKConst[ci]
			continue
		}
		cv := vals[s.maskValColMap[ci]]
		switch cv.Kind {
		case storeio.CompactPointInt64:
			if !s.maskValNeedsRaw[ci] {
				s.topKRowSlots[ci] = scalar{kind: kindNumber, isInt: true, ival: cv.IntVal}
			} else {
				start := len(s.maskText)
				s.maskText = strconv.AppendInt(s.maskText, cv.IntVal, 10)
				raw := s.maskText[start:len(s.maskText):len(s.maskText)]
				s.topKRowSlots[ci] = scalar{kind: kindNumber, isInt: true, ival: cv.IntVal, num: raw, raw: raw}
			}
		case storeio.CompactPointString:
			s.topKRowSlots[ci] = scalar{
				kind: kindString,
				sval: byteview.String(cv.Text),
				raw:  cv.Raw,
			}
		case storeio.CompactPointRaw:
			s.topKRowSlots[ci] = classifyRawInto(vibejson.RawValue{Src: cv.Raw}, &s.maskText)
		case storeio.CompactPointNull:
			s.topKRowSlots[ci] = scalar{kind: kindNull, raw: nullBytes}
		case storeio.CompactPointBool:
			if cv.BoolVal {
				s.topKRowSlots[ci] = scalar{kind: kindBool, bval: true, raw: trueBytes}
			} else {
				s.topKRowSlots[ci] = scalar{kind: kindBool, bval: false, raw: falseBytes}
			}
		default:
			s.topKRowSlots[ci] = scalar{}
		}
	}
	return p.where.eval(s.topKRowVals, 0, &s.work.eval)
}

func (s *fileSmallScan) onOrderedTopKRow(key []byte, vals []storeio.CompactPointValue) (bool, error) {
	if err := s.work.cancel.err(); err != nil {
		return false, err
	}
	if s.span != nil && !s.span.kept(key) {
		return false, nil
	}
	p := s.p
	if !s.evalOrderedTopKRow(p, vals) {
		return false, s.work.eval.firstError()
	}
	if err := s.work.eval.firstError(); err != nil {
		return false, err
	}
	// Copy only accepted output columns into s.topKOutCells/s.topKOutText.
	row := s.topKOutRows
	s.topKOutRows++
	numCols := s.topKOutCols
	for col := range numCols {
		vc := p.columns[col].value
		if vc < 0 {
			s.topKOutCells = append(s.topKOutCells, scalar{kind: kindNull})
			continue
		}
		if vc < len(s.topKIsConst) && s.topKIsConst[vc] {
			s.topKOutCells = append(s.topKOutCells, s.topKConst[vc])
			continue
		}
		cv := vals[s.maskValColMap[vc]]
		switch cv.Kind {
		case storeio.CompactPointInt64:
			s.topKOutCells = append(s.topKOutCells, scalar{kind: kindNumber, isInt: true, ival: cv.IntVal})
		case storeio.CompactPointString:
			start := len(s.topKOutText)
			s.topKOutText = append(s.topKOutText, cv.Raw...)
			s.topKOutSpans = append(s.topKOutSpans, maskProjectedSpan{
				col: col, row: row, start: start, end: len(s.topKOutText), isStr: true,
			})
			s.topKOutCells = append(s.topKOutCells, scalar{})
		case storeio.CompactPointRaw:
			start := len(s.topKOutText)
			s.topKOutText = append(s.topKOutText, cv.Raw...)
			s.topKOutSpans = append(s.topKOutSpans, maskProjectedSpan{
				col: col, row: row, start: start, end: len(s.topKOutText),
			})
			s.topKOutCells = append(s.topKOutCells, scalar{})
		case storeio.CompactPointNull:
			s.topKOutCells = append(s.topKOutCells, scalar{kind: kindNull, raw: nullBytes})
		case storeio.CompactPointBool:
			if cv.BoolVal {
				s.topKOutCells = append(s.topKOutCells, scalar{kind: kindBool, bval: true, raw: trueBytes})
			} else {
				s.topKOutCells = append(s.topKOutCells, scalar{kind: kindBool, bval: false, raw: falseBytes})
			}
		default:
			s.topKOutCells = append(s.topKOutCells, scalar{})
		}
	}
	return true, nil
}
