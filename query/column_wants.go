package query

import (
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

// colWantBinding ties one storeio.ColumnWant to the dynamic expression (if any)
// whose bound value supplies want.Value at execution time.
type colWantBinding struct {
	expr *colExpr
	kids []colWantBinding
}

func colScanSlotIndex(slots []int, slot int) int {
	for i, sl := range slots {
		if sl == slot {
			return i
		}
	}
	return -1
}

// buildWantExpr compiles one predicate expression into a storeio.ColumnWant on
// a single projected text column. Returns (want, bind, exact, ok).
// exact is true when the want is semantically equivalent to pred (assuming the
// underlying page encoding evaluates it with exact == true).
func buildWantExpr(slots []int, expr *colExpr, valuesBuf *[][]byte) (want storeio.ColumnWant, bind colWantBinding, exact, ok bool) {
	if expr == nil {
		return want, bind, false, false
	}
	switch expr.op {
	case colOpCompare:
		if len(expr.kids) != 2 {
			return want, bind, false, false
		}
		lhs, rhs := expr.kids[0], expr.kids[1]
		if lhs.op != colOpSlot || lhs.typ.kind != colText || rhs.op != colOpConst || rhs.konstN {
			return want, bind, false, false
		}
		col := colScanSlotIndex(slots, lhs.slot)
		if col < 0 {
			return want, bind, false, false
		}
		var op storeio.ColumnWantOp
		switch expr.cmp {
		case sqlast.OpEq:
			op = storeio.ColumnWantEq
		case sqlast.OpLt:
			op = storeio.ColumnWantLT
		case sqlast.OpLe:
			op = storeio.ColumnWantLE
		case sqlast.OpGt:
			op = storeio.ColumnWantGT
		case sqlast.OpGe:
			op = storeio.ColumnWantGE
		default:
			return want, bind, false, false
		}
		return storeio.ColumnWant{Col: col, Op: op}, colWantBinding{expr: rhs}, true, true

	case colOpIn:
		if expr.negated || len(expr.kids) != 1 || len(expr.list) == 0 || len(expr.list) > 32 {
			return want, bind, false, false
		}
		lhs := expr.kids[0]
		if lhs.op != colOpSlot || lhs.typ.kind != colText {
			return want, bind, false, false
		}
		col := colScanSlotIndex(slots, lhs.slot)
		if col < 0 {
			return want, bind, false, false
		}
		start := len(*valuesBuf)
		for i := range expr.list {
			item := &expr.list[i]
			if item.op != colOpConst || item.konstN || item.out.nulls != nil || len(item.out.dict) == 0 {
				*valuesBuf = (*valuesBuf)[:start]
				return want, bind, false, false
			}
			*valuesBuf = append(*valuesBuf, item.out.dict[item.out.ints[0]].text)
		}
		return storeio.ColumnWant{
			Col:    col,
			Op:     storeio.ColumnWantIn,
			Values: (*valuesBuf)[start:],
		}, colWantBinding{}, true, true

	case colOpLike:
		if expr.negated || len(expr.kids) != 1 {
			return want, bind, false, false
		}
		lhs := expr.kids[0]
		if lhs.op != colOpSlot || lhs.typ.kind != colText {
			return want, bind, false, false
		}
		col := colScanSlotIndex(slots, lhs.slot)
		if col < 0 {
			return want, bind, false, false
		}
		if expr.like.pattern != "" {
			if strings.ContainsRune(expr.like.pattern, '\\') {
				return want, bind, false, false
			}
			return storeio.ColumnWant{
				Col:     col,
				Op:      storeio.ColumnWantLike,
				Pattern: expr.like.pattern,
			}, colWantBinding{}, true, true
		}
		parts := expr.like.parts
		if len(parts) == 1 {
			return storeio.ColumnWant{
				Col:   col,
				Op:    storeio.ColumnWantEq,
				Value: parts[0],
			}, colWantBinding{}, true, true
		}
		if len(parts) == 2 && len(parts[1]) == 0 && len(parts[0]) > 0 {
			return storeio.ColumnWant{
				Col:   col,
				Op:    storeio.ColumnWantPrefix,
				Value: parts[0],
			}, colWantBinding{}, true, true
		}
		if len(parts) > 0 {
			var sb strings.Builder
			for i, part := range parts {
				if i > 0 {
					sb.WriteByte('%')
				}
				sb.Write(part)
			}
			return storeio.ColumnWant{
				Col:     col,
				Op:      storeio.ColumnWantLike,
				Pattern: sb.String(),
			}, colWantBinding{}, true, true
		}

	case colOpAnd, colOpOr:
		if len(expr.kids) == 0 {
			return want, bind, false, false
		}
		op := storeio.ColumnWantAnd
		if expr.op == colOpOr {
			op = storeio.ColumnWantOr
		}
		kids := make([]storeio.ColumnWant, 0, len(expr.kids))
		kBinds := make([]colWantBinding, 0, len(expr.kids))
		col := -1
		allExact := true
		for _, kid := range expr.kids {
			kw, kb, kex, kok := buildWantExpr(slots, kid, valuesBuf)
			if !kok {
				return want, bind, false, false
			}
			if col < 0 {
				col = kw.Col
			} else if col != kw.Col {
				return want, bind, false, false
			}
			kids = append(kids, kw)
			kBinds = append(kBinds, kb)
			allExact = allExact && kex
		}
		return storeio.ColumnWant{
			Col:      col,
			Op:       op,
			Children: kids,
		}, colWantBinding{kids: kBinds}, allExact, true
	}
	return want, bind, false, false
}

// buildWants extracts sound encoded-page literal and part-level predicates from
// s.filter.preds onto s.scan.
func (s *colSource) buildWants() {
	sc := &s.scan
	sc.wants = sc.wants[:0]
	sc.wantValues = sc.wantValues[:0]
	sc.wantBinds = sc.wantBinds[:0]
	sc.wantsAll = false
	if len(s.filter.preds) == 0 || len(sc.slots) == 0 {
		return
	}
	covered := 0
	for _, pred := range s.filter.preds {
		w, b, exact, ok := buildWantExpr(sc.slots, pred, &sc.wantValues)
		if !ok {
			continue
		}
		sc.wants = append(sc.wants, w)
		sc.wantBinds = append(sc.wantBinds, b)
		if exact {
			covered++
		}
	}
	sc.wantsAll = covered == len(s.filter.preds) && len(s.filter.semis) == 0 && len(sc.wants) > 0
}

func bindWantNode(w *storeio.ColumnWant, b *colWantBinding) bool {
	if b.expr != nil {
		if b.expr.konstN || b.expr.out.nulls != nil || len(b.expr.out.dict) == 0 {
			return false
		}
		w.Value = b.expr.out.dict[b.expr.out.ints[0]].text
	}
	for i := range w.Children {
		if !bindWantNode(&w.Children[i], &b.kids[i]) {
			return false
		}
	}
	return true
}

// bindWants refreshes dynamic constant/param literals right before scanning.
// Returns nil if any dynamic equality expression is NULL (making encoded matching
// inapplicable for this execution).
func (s *colScan) bindWants() []storeio.ColumnWant {
	if len(s.wants) == 0 {
		return nil
	}
	for i := range s.wants {
		if !bindWantNode(&s.wants[i], &s.wantBinds[i]) {
			return nil
		}
	}
	return s.wants
}
