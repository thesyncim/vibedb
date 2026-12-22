package query

import "strconv"

// FilterLitKind is the JSON kind of a FilterTerm literal.
type FilterLitKind uint8

const (
	FilterLitNull FilterLitKind = iota + 1
	FilterLitBool
	FilterLitNumber
	FilterLitString
)

// FilterTerm is one conjunct of a mutation's WHERE in the shape a storage
// layer evaluates at its source: a top-level field compared with a literal,
// or a null test.
type FilterTerm struct {
	Field   string
	IsNull  bool // the field is absent or JSON null
	NotNull bool // the field is present and not JSON null
	Op      Op   // the comparison, when neither null test is set
	Kind    FilterLitKind
	Bool    bool
	Text    []byte // number spelling or decoded string content
}

// FilterTerms binds args and reports the statement's WHERE as a conjunction
// of FilterTerms, appended to dst. complete is true only when the terms are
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
func (d *DMLStatement) FilterTerms(args []any, dst []FilterTerm) (terms []FilterTerm, complete bool, err error) {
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

func appendFilterTerms(dst []FilterTerm, p *plan, pred *compiledPredicate) ([]FilterTerm, bool) {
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
		return append(dst, FilterTerm{Field: field, IsNull: !notNull, NotNull: notNull}), true
	case predCmp:
		if pred.insensitive || pred.boundPath != "" || pred.op > Ge {
			return dst, false
		}
		field, ok := filterField(p, pred.col)
		if !ok {
			return dst, false
		}
		t := FilterTerm{Field: field, Op: pred.op}
		switch lit := pred.lit; lit.kind {
		case kindNull:
			t.Kind = FilterLitNull
		case kindBool:
			t.Kind, t.Bool = FilterLitBool, lit.bval
		case kindNumber:
			t.Kind, t.Text = FilterLitNumber, lit.num
			if len(t.Text) == 0 {
				if !lit.isInt {
					return dst, false
				}
				t.Text = strconv.AppendInt(nil, lit.ival, 10)
			}
		case kindString:
			t.Kind, t.Text = FilterLitString, []byte(lit.sval)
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
