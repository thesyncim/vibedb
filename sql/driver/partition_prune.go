package driver

import (
	"math"
	"sort"
	"strconv"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// --- Predicate Range Extraction & O(log P) Pruning --------------------------

type partitionPoint struct {
	num   int64
	str   string
	isNum bool
}

type partitionRange struct {
	lowerStr       string
	upperStr       string
	points         []partitionPoint
	singlePoint    partitionPoint
	lowerNum       int64
	upperNum       int64
	hasLower       bool
	lowerExclusive bool
	hasUpper       bool
	upperExclusive bool
	isNum          bool
	empty          bool
	hasPoints      bool
	hasSinglePoint bool
}

func (r *partitionRange) applyBound(num int64, str string, isNum, exclusive, isLower bool) {
	if r.empty {
		return
	}
	r.isNum = r.isNum || isNum
	has := &r.hasUpper
	bNum, bStr, bExcl := &r.upperNum, &r.upperStr, &r.upperExclusive
	wantSign := -1
	if isLower {
		has = &r.hasLower
		bNum, bStr, bExcl = &r.lowerNum, &r.lowerStr, &r.lowerExclusive
		wantSign = 1
	}
	if !*has {
		*has, *bNum, *bStr, *bExcl = true, num, str, exclusive
	} else {
		cmp := comparePartitionKey(num, str, *bNum, *bStr, r.isNum)
		if cmp == wantSign {
			*bNum, *bStr, *bExcl = num, str, exclusive
		} else if cmp == 0 && exclusive {
			*bExcl = true
		}
	}
	r.checkEmpty()
}

func (r *partitionRange) applyLower(num int64, str string, isNum, exclusive bool) {
	r.applyBound(num, str, isNum, exclusive, true)
}

func (r *partitionRange) applyUpper(num int64, str string, isNum, exclusive bool) {
	r.applyBound(num, str, isNum, exclusive, false)
}

func partitionPointsEqual(a, b partitionPoint) bool {
	return a.isNum == b.isNum && comparePartitionKey(a.num, a.str, b.num, b.str, a.isNum) == 0
}

func (r *partitionRange) applySinglePoint(pt partitionPoint) {
	if r.empty {
		return
	}
	if !r.hasPoints {
		r.hasPoints = true
		r.hasSinglePoint = true
		r.singlePoint = pt
		return
	}
	if r.hasSinglePoint {
		if !partitionPointsEqual(r.singlePoint, pt) {
			r.empty = true
		}
		return
	}
	for _, a := range r.points {
		if partitionPointsEqual(a, pt) {
			r.hasSinglePoint = true
			r.singlePoint = pt
			r.points = nil
			return
		}
	}
	r.empty = true
}

func (r *partitionRange) applyPoints(pts []partitionPoint) {
	if r.empty {
		return
	}
	if !r.hasPoints {
		r.hasPoints = true
		if len(pts) == 0 {
			r.empty = true
			return
		}
		if len(pts) == 1 {
			r.hasSinglePoint = true
			r.singlePoint = pts[0]
			return
		}
		r.points = pts
		return
	}
	if r.hasSinglePoint {
		for _, b := range pts {
			if partitionPointsEqual(r.singlePoint, b) {
				return
			}
		}
		r.empty = true
		return
	}
	var inter []partitionPoint
	for _, a := range r.points {
		for _, b := range pts {
			if partitionPointsEqual(a, b) {
				inter = append(inter, a)
				break
			}
		}
	}
	r.points = inter
	if len(inter) == 0 {
		r.empty = true
	}
}

func (r *partitionRange) pointInBounds(pt partitionPoint) bool {
	if r.hasLower {
		cmp := comparePartitionKey(pt.num, pt.str, r.lowerNum, r.lowerStr, pt.isNum || r.isNum)
		if cmp < 0 || (cmp == 0 && r.lowerExclusive) {
			return false
		}
	}
	if r.hasUpper {
		cmp := comparePartitionKey(pt.num, pt.str, r.upperNum, r.upperStr, pt.isNum || r.isNum)
		if cmp > 0 || (cmp == 0 && r.upperExclusive) {
			return false
		}
	}
	return true
}

func (r *partitionRange) checkEmpty() {
	if r.hasLower && r.hasUpper {
		cmp := comparePartitionKey(r.lowerNum, r.lowerStr, r.upperNum, r.upperStr, r.isNum)
		if cmp > 0 || (cmp == 0 && (r.lowerExclusive || r.upperExclusive)) {
			r.empty = true
		}
	}
}

func operandToPartitionPoint(op sqlast.Operand, keyType string, args []any) (partitionPoint, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		num, str, isNum, err := parsePartitionBoundKey(keyType, op.Text, true)
		if err != nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: num, str: str, isNum: isNum}, true
	case sqlast.OperandString:
		num, str, isNum, err := parsePartitionBoundKey(keyType, op.Text, false)
		if err != nil {
			return partitionPoint{}, false
		}
		return partitionPoint{num: num, str: str, isNum: isNum}, true
	case sqlast.OperandParam:
		if op.Ordinal < 0 || op.Ordinal >= len(args) || args[op.Ordinal] == nil {
			return partitionPoint{}, false
		}
		return anyToPartitionPoint(args[op.Ordinal], keyType)
	default:
		return partitionPoint{}, false
	}
}

func wholeFloatPartitionPoint(f float64) (partitionPoint, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
		return partitionPoint{}, false
	}
	n := int64(f)
	return partitionPoint{num: n, str: strconv.FormatInt(n, 10), isNum: true}, true
}

func parsePartitionPointText(keyType, raw string, isNumLit bool) (partitionPoint, bool) {
	num, str, isNum, err := parsePartitionBoundKey(keyType, raw, isNumLit)
	if err != nil {
		return partitionPoint{}, false
	}
	return partitionPoint{num: num, str: str, isNum: isNum}, true
}

func intPartitionPoint(n int64) (partitionPoint, bool) {
	return partitionPoint{num: n, str: strconv.FormatInt(n, 10), isNum: true}, true
}

func timePartitionPoint(t time.Time) (partitionPoint, bool) {
	utc := t.UTC()
	return partitionPoint{num: utc.UnixNano(), str: utc.Format(time.RFC3339Nano), isNum: true}, true
}

func anyToPartitionPoint(val any, keyType string) (partitionPoint, bool) {
	switch v := val.(type) {
	case int64:
		return intPartitionPoint(v)
	case *int64:
		if v == nil {
			return partitionPoint{}, false
		}
		return intPartitionPoint(*v)
	case int:
		return intPartitionPoint(int64(v))
	case *int:
		if v == nil {
			return partitionPoint{}, false
		}
		return intPartitionPoint(int64(*v))
	case int32:
		return intPartitionPoint(int64(v))
	case *int32:
		if v == nil {
			return partitionPoint{}, false
		}
		return intPartitionPoint(int64(*v))
	case uint32:
		return intPartitionPoint(int64(v))
	case *uint32:
		if v == nil {
			return partitionPoint{}, false
		}
		return intPartitionPoint(int64(*v))
	case uint64:
		if v > math.MaxInt64 {
			return partitionPoint{}, false
		}
		return intPartitionPoint(int64(v))
	case *uint64:
		if v == nil || *v > math.MaxInt64 {
			return partitionPoint{}, false
		}
		return intPartitionPoint(int64(*v))
	case float64:
		return wholeFloatPartitionPoint(v)
	case *float64:
		if v == nil {
			return partitionPoint{}, false
		}
		return wholeFloatPartitionPoint(*v)
	case float32:
		return wholeFloatPartitionPoint(float64(v))
	case *float32:
		if v == nil {
			return partitionPoint{}, false
		}
		return wholeFloatPartitionPoint(float64(*v))
	case time.Time:
		return timePartitionPoint(v)
	case *time.Time:
		if v == nil {
			return partitionPoint{}, false
		}
		return timePartitionPoint(*v)
	case query.Number:
		return parsePartitionPointText(keyType, string(v), true)
	case *query.Number:
		if v == nil {
			return partitionPoint{}, false
		}
		return parsePartitionPointText(keyType, string(*v), true)
	case string:
		return parsePartitionPointText(keyType, v, false)
	case *string:
		if v == nil {
			return partitionPoint{}, false
		}
		return parsePartitionPointText(keyType, *v, false)
	case []byte:
		return parsePartitionPointText(keyType, string(v), false)
	case *[]byte:
		if v == nil {
			return partitionPoint{}, false
		}
		return parsePartitionPointText(keyType, string(*v), false)
	default:
		return partitionPoint{}, false
	}
}

func pathMatchesPointer(p *sqlast.PathExpr, keyPtr string) bool {
	if p == nil || len(p.Segments) == 0 {
		return false
	}
	var buf [128]byte
	return byteview.String(p.AppendPointer(buf[:0])) == keyPtr
}

func extractPartitionRange(where *sqlast.Expr, keyPtr, keyType string, args []any) partitionRange {
	var rng partitionRange
	if where == nil || keyPtr == "" {
		return rng
	}
	collectPartitionConjuncts(where, -1, keyPtr, keyType, args, &rng)
	if rng.hasPoints && !rng.empty {
		if rng.hasSinglePoint {
			if !rng.pointInBounds(rng.singlePoint) {
				rng.empty = true
			}
		} else {
			var kept []partitionPoint
			for _, pt := range rng.points {
				if rng.pointInBounds(pt) {
					kept = append(kept, pt)
				}
			}
			rng.points = kept
			if len(kept) == 0 {
				rng.empty = true
			}
		}
	}
	return rng
}

func extractPartitionRangeForSource(where *sqlast.Expr, srcIdx int, keyPtr, keyType string, args []any) partitionRange {
	var rng partitionRange
	if where == nil || keyPtr == "" {
		return rng
	}
	collectPartitionConjuncts(where, srcIdx, keyPtr, keyType, args, &rng)
	return rng
}

func collectPartitionConjuncts(expr *sqlast.Expr, srcIdx int, keyPtr, keyType string, args []any, rng *partitionRange) {
	if expr == nil || rng.empty {
		return
	}
	if expr.Kind == sqlast.ExprAnd {
		for _, kid := range expr.Kids {
			collectPartitionConjuncts(kid, srcIdx, keyPtr, keyType, args, rng)
		}
		return
	}
	if expr.Negated || expr.RightPath != nil || expr.Subquery != nil || expr.Path == nil {
		return
	}
	if (srcIdx >= 0 && expr.Path.Source != srcIdx) || !pathMatchesPointer(expr.Path, keyPtr) {
		return
	}
	switch expr.Kind {
	case sqlast.ExprCompare:
		pt, ok := operandToPartitionPoint(expr.Value, keyType, args)
		if !ok {
			return
		}
		switch expr.Op {
		case sqlast.OpEq:
			rng.applyLower(pt.num, pt.str, pt.isNum, false)
			rng.applyUpper(pt.num, pt.str, pt.isNum, false)
			rng.applySinglePoint(pt)
		case sqlast.OpLt:
			rng.applyUpper(pt.num, pt.str, pt.isNum, true)
		case sqlast.OpLe:
			rng.applyUpper(pt.num, pt.str, pt.isNum, false)
		case sqlast.OpGt:
			rng.applyLower(pt.num, pt.str, pt.isNum, true)
		case sqlast.OpGe:
			rng.applyLower(pt.num, pt.str, pt.isNum, false)
		}
	case sqlast.ExprBetween:
		if len(expr.List) != 2 {
			return
		}
		lo, okLo := operandToPartitionPoint(expr.List[0], keyType, args)
		hi, okHi := operandToPartitionPoint(expr.List[1], keyType, args)
		if okLo {
			rng.applyLower(lo.num, lo.str, lo.isNum, false)
		}
		if okHi {
			rng.applyUpper(hi.num, hi.str, hi.isNum, false)
		}
	case sqlast.ExprIn:
		if len(expr.List) == 0 {
			rng.empty = true
			return
		}
		pts := make([]partitionPoint, 0, len(expr.List))
		for _, item := range expr.List {
			pt, ok := operandToPartitionPoint(item, keyType, args)
			if !ok {
				// Any non-constant item prevents sound pruning.
				return
			}
			pts = append(pts, pt)
		}
		rng.applyPoints(pts)
	}
}

// prune selects only the child partitions that can overlap rng in
// O(log P + K) time. Returns matched child names, pruned count, and total count.
func (p *tablePartitionMeta) prune(rng partitionRange) (matched []string, pruned int, total int) {
	if p == nil {
		return nil, 0, 0
	}
	total = len(p.Children)
	if p.DefaultChild != "" {
		total++
	}
	if total == 0 || rng.empty {
		return nil, total, total
	}
	if rng.hasPoints {
		if rng.hasSinglePoint {
			pt := rng.singlePoint
			if name, ok := findRangePartitionForKey(p.Children, pt.num, pt.str, pt.isNum); ok {
				return []string{name}, total - 1, total
			}
			if p.DefaultChild != "" {
				return []string{p.DefaultChild}, total - 1, total
			}
			return nil, total, total
		}
		var seen bytemap.Set
		seen.Reserve(len(rng.points))
		needDefault := false
		for _, pt := range rng.points {
			if name, ok := findRangePartitionForKey(p.Children, pt.num, pt.str, pt.isNum); ok {
				if seen.AddString(name) {
					matched = append(matched, name)
				}
			} else if p.DefaultChild != "" {
				needDefault = true
			}
		}
		if needDefault {
			matched = append(matched, p.DefaultChild)
		}
		return matched, total - len(matched), total
	}

	n := len(p.Children)
	start := 0
	if rng.hasLower && n > 0 {
		start = sort.Search(n, func(i int) bool {
			ch := &p.Children[i]
			if !ch.HasUpper {
				return true
			}
			cmp := comparePartitionKey(ch.UpperNum, ch.Upper, rng.lowerNum, rng.lowerStr, ch.IsNumeric && rng.isNum)
			return cmp > 0
		})
	}
	for i := start; i < n; i++ {
		ch := &p.Children[i]
		if rng.hasUpper && ch.HasLower {
			cmp := comparePartitionKey(ch.LowerNum, ch.Lower, rng.upperNum, rng.upperStr, ch.IsNumeric && rng.isNum)
			if cmp > 0 || (cmp == 0 && rng.upperExclusive) {
				break
			}
		}
		matched = append(matched, ch.Name)
	}
	if p.DefaultChild != "" {
		matched = append(matched, p.DefaultChild)
	}
	return matched, total - len(matched), total
}
