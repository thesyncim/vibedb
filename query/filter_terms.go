package query

import (
	"strconv"

	"github.com/thesyncim/vibedb/internal/filterterm"
)

// FilterTerms binds args and reports the statement's WHERE as a conjunction
// of filter terms, appended to dst. complete is true only when the terms are
// the whole condition and their evaluation is exactly the engine's: every
// leaf is a scalar comparison against a literal or a null test on a
// top-level field, joined by AND, and nothing in the condition can raise an
// error at run time (a SQL path comparison whose operand domains are checked
// per row can). When complete is false a caller pushes nothing: a partial
// conjunction could skip a row whose remaining conjunct would have raised an
// error, which the full predicate would not.
//
// A statement with no WHERE reports zero terms and complete true. Literals
// alias the statement's binding and stay valid until it is bound again.
func (d *DMLStatement) FilterTerms(args []any, dst []filterterm.Term) (terms []filterterm.Term, complete bool, err error) {
	switch d.RowSelection() {
	case SelectsEveryRow:
		return dst, true, nil
	case SelectsByRowFilter:
	default:
		return dst, false, nil
	}
	if d.filter.nested != nil && d.filter.nested.scalar != nil {
		return dst, false, nil
	}
	if err := d.filter.bind(args); err != nil {
		return dst, false, err
	}
	p, err := d.filter.q.compiled()
	if err != nil {
		return dst, false, err
	}
	if len(p.joins) != 0 || len(p.marks) != 0 || p.requiresSQLDomainScan() || p.where == nil {
		return dst, false, nil
	}
	start := len(dst)
	dst, ok := appendFilterTerms(dst, p, p.where)
	if !ok || len(dst) == start {
		// Zero terms mean "every row", which a WHERE never means.
		return dst[:start], false, nil
	}
	return dst, true, nil
}

func appendFilterTerms(dst []filterterm.Term, p *plan, pred *compiledPredicate) ([]filterterm.Term, bool) {
	switch pred.kind {
	case predAnd:
		for _, kid := range pred.kids {
			var ok bool
			if dst, ok = appendFilterTerms(dst, p, kid); !ok {
				return dst, false
			}
		}
		return dst, true
	case predIsNull, predNot:
		notNull := pred.kind == predNot
		if notNull {
			if len(pred.kids) != 1 || pred.kids[0].kind != predIsNull {
				return dst, false
			}
			pred = pred.kids[0]
		}
		field, ok := filterField(p, pred.col)
		if !ok {
			return dst, false
		}
		return append(dst, filterterm.Term{Field: field, IsNull: !notNull, NotNull: notNull}), true
	case predCmp:
		if pred.insensitive || pred.boundPath != "" || pred.op > Ge {
			return dst, false
		}
		field, ok := filterField(p, pred.col)
		if !ok {
			return dst, false
		}
		t := filterterm.Term{Field: field, Op: pred.op}
		switch lit := pred.lit; lit.kind {
		case kindNull:
			t.Kind = filterterm.LitNull
		case kindBool:
			t.Kind, t.Bool = filterterm.LitBool, lit.bval
		case kindNumber:
			t.Kind, t.Text = filterterm.LitNumber, lit.num
			if len(t.Text) == 0 {
				if !lit.isInt {
					return dst, false
				}
				t.Text = strconv.AppendInt(nil, lit.ival, 10)
			}
		case kindString:
			t.Kind, t.Text = filterterm.LitString, []byte(lit.sval)
		default:
			return dst, false
		}
		return append(dst, t), true
	default:
		return dst, false
	}
}

// filterField names a driving-table column that is one top-level field.
func filterField(p *plan, col int) (string, bool) {
	if col < 0 || col >= len(p.valuePaths) {
		return "", false
	}
	path := &p.valuePaths[col]
	if path.join != joinPathOuter || !path.topLevel {
		return "", false
	}
	return path.name, true
}
