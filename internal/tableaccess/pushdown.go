package tableaccess

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

// Pushdown is what a scan evaluates before rows reach its sink: a
// conjunction of column predicates and an optional projection. The memory
// and file engines apply it to the batch they read. The cluster router
// applies it to each page a shard returns, on the gateway: shard requests
// do not carry the spec yet, so it does not reduce bytes on the wire.
//
// Columns name top-level document fields. Terms and Project refer to them by
// ordinal, so a spec serializes each name once and a columnar batch resolves
// each name to a column once. A Pushdown is immutable after NewPushdown and
// safe to share between concurrent scans.
//
// A term has exactly the semantics of the query engine's scalar comparison:
// an absent or null cell satisfies no comparison, and values compare under
// the engine's total order over JSON values (null < bool < number < string <
// container; numbers by exact decimal value, strings by decoded bytes). A
// scan that pushes a WHERE down therefore keeps exactly the rows the query
// would.
type Pushdown struct {
	columns []pushColumn
	terms   []pushTerm
	project []int                     // nil keeps the whole document
	blocks  *durable.ProjectionFilter // set by NewColumnScan
}

// NewColumnScan asks a scan for typed columns, named by JSON pointers, instead
// of documents. It filters nothing. A backend may still deliver any batch as
// whole documents, for rows it can't read by column or because it never reads
// by column: [RowBatch.Columns] tells which. Batches stay in order.
func NewColumnScan(pointers []string) (*Pushdown, error) {
	blocks, err := durable.NewProjectionFilter(pointers)
	if err != nil {
		return nil, err
	}
	return &Pushdown{blocks: blocks}, nil
}

// Op is a pushed-down comparison.
type Op uint8

const (
	OpEQ Op = iota + 1
	OpNE
	OpLT
	OpLE
	OpGT
	OpGE
	OpIsNull  // absent or JSON null
	OpNotNull // present and not JSON null
)

// LitKind is the JSON kind of a term's literal.
type LitKind uint8

const (
	LitNull LitKind = iota + 1
	LitBool
	LitNumber // Lit holds a JSON number spelling
	LitString // Lit holds the decoded string bytes
)

// Term is one predicate of a pushed-down conjunction.
type Term struct {
	Column int // ordinal into the spec's columns
	Op     Op
	Kind   LitKind // unused for OpIsNull and OpNotNull
	Lit    []byte
}

type pushColumn struct {
	name    string
	purpose Purpose
	pointer vibejson.CompiledPointer
	quoted  []byte // "name": as a projection writes it
}

// pushTerm is a compiled Term. Number literals that fit int64 run the
// columnbatch int64 kernel; every other comparison runs its own typed loop.
type pushTerm struct {
	col   int
	op    Op
	kind  LitKind
	lit   []byte
	isInt bool
	ival  int64
	bval  bool
}

// ErrPushdown reports a malformed pushdown spec.
var ErrPushdown = errors.New("tableaccess: invalid pushdown")

// Purpose says what a scan's consumer does with a column, so the source
// can pick the cheapest form for it: filter columns are evaluated where the
// rows live and need not travel, key columns can travel as normalized-key
// codes, aggregate inputs can be reduced to partials, and output columns can
// travel in the client's format. Purposes combine.
type Purpose uint8

const (
	PurposeFilter       Purpose = 1 << iota // read by a pushed term
	PurposeKey                              // a group or join key
	PurposeAggregate                        // an aggregate input
	PurposeOutputText                       // returned to the client as text
	PurposeOutputBinary                     // returned to the client in binary
)

// purposeMask is every defined purpose bit.
const purposeMask = PurposeFilter | PurposeKey | PurposeAggregate | PurposeOutputText | PurposeOutputBinary

// Column names one top-level field of a pushdown and what it is for.
type Column struct {
	Name    string
	Purpose Purpose
}

// NewPushdown compiles a spec over named columns whose purposes follow from
// the spec: a column a term reads is a filter column, a projected one is
// text output. project lists the column ordinals a row keeps, in output
// order; nil keeps whole documents.
func NewPushdown(names []string, terms []Term, project []int) (*Pushdown, error) {
	columns := make([]Column, len(names))
	for i, name := range names {
		columns[i].Name = name
	}
	for _, t := range terms {
		if t.Column >= 0 && t.Column < len(columns) {
			columns[t.Column].Purpose |= PurposeFilter
		}
	}
	for _, c := range project {
		if c >= 0 && c < len(columns) {
			columns[c].Purpose |= PurposeOutputText
		}
	}
	return NewPushdownColumns(columns, terms, project)
}

// NewPushdownColumns compiles a spec whose columns carry their purposes.
// Names, terms and literals are copied.
func NewPushdownColumns(columns []Column, terms []Term, project []int) (*Pushdown, error) {
	p := &Pushdown{columns: make([]pushColumn, len(columns))}
	for i, c := range columns {
		if c.Purpose&^purposeMask != 0 {
			return nil, fmt.Errorf("%w: column %q: purpose %#x", ErrPushdown, c.Name, c.Purpose)
		}
		ptr, err := vibejson.CompilePointer(pointerFor(c.Name))
		if err != nil {
			return nil, fmt.Errorf("%w: column %q: %v", ErrPushdown, c.Name, err)
		}
		quoted := vibejson.AppendString(nil, c.Name)
		p.columns[i] = pushColumn{name: c.Name, purpose: c.Purpose, pointer: ptr, quoted: append(quoted, ':')}
	}
	p.terms = make([]pushTerm, len(terms))
	for i, t := range terms {
		if t.Column < 0 || t.Column >= len(columns) {
			return nil, fmt.Errorf("%w: term %d names column %d of %d", ErrPushdown, i, t.Column, len(columns))
		}
		if p.columns[t.Column].purpose&PurposeFilter == 0 {
			return nil, fmt.Errorf("%w: term %d reads column %q, which is not a filter column", ErrPushdown, i, columns[t.Column].Name)
		}
		pt := pushTerm{col: t.Column, op: t.Op, kind: t.Kind}
		switch t.Op {
		case OpIsNull, OpNotNull:
			pt.kind = 0
		case OpEQ, OpNE, OpLT, OpLE, OpGT, OpGE:
			switch t.Kind {
			case LitNull:
			case LitBool:
				switch string(t.Lit) {
				case "true":
					pt.bval = true
				case "false":
				default:
					return nil, fmt.Errorf("%w: term %d: bool literal %q", ErrPushdown, i, t.Lit)
				}
			case LitNumber:
				raw := vibejson.RawValue{Src: t.Lit}
				if _, ok := raw.NumberBytes(); !ok {
					return nil, fmt.Errorf("%w: term %d: number literal %q", ErrPushdown, i, t.Lit)
				}
				pt.lit = append([]byte(nil), t.Lit...)
				pt.ival, pt.isInt = raw.Int64()
			case LitString:
				pt.lit = append([]byte{}, t.Lit...)
			default:
				return nil, fmt.Errorf("%w: term %d: literal kind %d", ErrPushdown, i, t.Kind)
			}
		default:
			return nil, fmt.Errorf("%w: term %d: op %d", ErrPushdown, i, t.Op)
		}
		p.terms[i] = pt
	}
	if project != nil {
		p.project = make([]int, len(project))
		for i, c := range project {
			if c < 0 || c >= len(columns) {
				return nil, fmt.Errorf("%w: projection names column %d of %d", ErrPushdown, c, len(columns))
			}
			p.project[i] = c
		}
	}
	return p, nil
}

// pointerFor spells a top-level field name as a JSON Pointer.
func pointerFor(name string) string {
	buf := make([]byte, 0, len(name)+1)
	buf = append(buf, '/')
	for i := 0; i < len(name); i++ {
		switch name[i] {
		case '~':
			buf = append(buf, '~', '0')
		case '/':
			buf = append(buf, '~', '1')
		default:
			buf = append(buf, name[i])
		}
	}
	return string(buf)
}

// Filters reports whether the spec drops any row.
func (p *Pushdown) Filters() bool { return p != nil && len(p.terms) != 0 }

// Projects reports whether the spec rewrites documents.
func (p *Pushdown) Projects() bool { return p != nil && p.project != nil }

// Columns returns the columns with their purposes, in ordinal order.
func (p *Pushdown) Columns() []Column {
	out := make([]Column, len(p.columns))
	for i, c := range p.columns {
		out[i] = Column{Name: c.name, Purpose: c.purpose}
	}
	return out
}

// String renders the spec for plans and test failures.
func (p *Pushdown) String() string {
	if p == nil {
		return "<none>"
	}
	var b []byte
	for i, t := range p.terms {
		if i > 0 {
			b = append(b, " AND "...)
		}
		b = append(b, p.columns[t.col].name...)
		switch t.op {
		case OpIsNull:
			b = append(b, " IS NULL"...)
			continue
		case OpNotNull:
			b = append(b, " IS NOT NULL"...)
			continue
		}
		b = append(b, ' ')
		b = append(b, [...]string{"", "=", "<>", "<", "<=", ">", ">="}[t.op]...)
		b = append(b, ' ')
		switch t.kind {
		case LitNull:
			b = append(b, "null"...)
		case LitBool:
			b = strconv.AppendBool(b, t.bval)
		case LitNumber:
			b = append(b, t.lit...)
		case LitString:
			b = strconv.AppendQuote(b, string(t.lit))
		}
	}
	if p.project != nil {
		b = append(b, " PROJECT"...)
		for i, c := range p.project {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, ' ')
			b = append(b, p.columns[c].name...)
		}
	}
	return string(b)
}

// PushdownFromFilter compiles the conjunction a query statement reports
// through FilterTerms. Each distinct field becomes one column.
func PushdownFromFilter(terms []filterterm.Term, project []string) (*Pushdown, error) {
	var columns []string
	column := func(name string) int {
		for i, c := range columns {
			if c == name {
				return i
			}
		}
		columns = append(columns, name)
		return len(columns) - 1
	}
	// Purposes follow from the terms and the projection (NewPushdown).
	out := make([]Term, len(terms))
	for i, ft := range terms {
		t := Term{Column: column(ft.Field)}
		switch {
		case ft.IsNull:
			t.Op = OpIsNull
		case ft.NotNull:
			t.Op = OpNotNull
		default:
			t.Op = Op(ft.Op) + OpEQ
			switch ft.Kind {
			case filterterm.LitNull:
				t.Kind = LitNull
			case filterterm.LitBool:
				t.Kind, t.Lit = LitBool, []byte(strconv.FormatBool(ft.Bool))
			case filterterm.LitNumber:
				t.Kind, t.Lit = LitNumber, ft.Text
			case filterterm.LitString:
				t.Kind, t.Lit = LitString, ft.Text
			default:
				return nil, fmt.Errorf("%w: literal kind %d", ErrPushdown, ft.Kind)
			}
		}
		out[i] = t
	}
	var proj []int
	if project != nil {
		proj = make([]int, len(project))
		for i, name := range project {
			proj[i] = column(name)
		}
	}
	return NewPushdown(columns, out, proj)
}
