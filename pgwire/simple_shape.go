package pgwire

import (
	"hash/maphash"
	"math"
	"slices"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// A simple Query carries its values in its text, so that an application which
// builds each statement anew would have each one planned anew. The session
// plans the second statement that differs from an earlier one only in values
// also with parameters in their place, and runs the later ones with that plan.
//
// The shape of a statement is its text with a byte for each value that tells
// its type. Prepared shapes live in the simple-query cache under it.
type simpleShape struct {
	text   []byte
	values []shapeValue
	raws   [][]byte // the values as Bind would receive them
	owned  []byte   // the values whose spelling differs from the text
	msg    frontendMessage

	seen, refused shapeSet
}

type shapeValue struct {
	at, end int // in the statement
	kind    byte
	number  int64
}

// The kinds take bytes that a shape's statement cannot have.
const (
	shapeInt4 byte = 1 + iota
	shapeInt8
	shapeString
	shapeKinds
)

const (
	shapeMaxValues = 64
	shapeMaxBytes  = 8 << 10
)

// shapeSet remembers the last shapes put into it by their hash.
type shapeSet struct {
	hashes [32]uint64
	next   uint8
}

func (s *shapeSet) has(h uint64) bool {
	for _, have := range s.hashes {
		if have == h {
			return true
		}
	}
	return false
}

func (s *shapeSet) add(h uint64) {
	s.hashes[s.next%uint8(len(s.hashes))] = h
	s.next++
}

var shapeSeed = maphash.MakeSeed()

// scan splits text into its shape and its values. It reports false for a
// statement without values and for one that it does not read far enough to be
// sure of.
func (p *simpleShape) scan(text string) bool {
	p.text, p.values, p.owned = p.text[:0], p.values[:0], p.owned[:0]
	if len(text) > shapeMaxBytes || !startsShape(text) {
		return false
	}
	copied := 0       // text up to here is in the shape
	before := byte(0) // the last byte that is not a space
	for i := 0; i < len(text); {
		c := text[i]
		switch {
		case c < shapeKinds, c == '$', c == '?', c == '/' && i+1 < len(text) && text[i+1] == '*',
			c == '-' && i+1 < len(text) && text[i+1] == '-':
			return false
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
			continue
		case c == ';':
			if strings.TrimRight(text[i+1:], " \t\r\n") != "" {
				return false
			}
			p.text = append(p.text, text[copied:i]...)
			return len(p.values) != 0
		case c == '"':
			end := strings.IndexByte(text[i+1:], '"')
			if end < 0 {
				return false
			}
			i += end + 2
		case c == '\'':
			// A letter before it makes it an escape, bit or Unicode string.
			if i > 0 && shapeWordByte(text[i-1]) {
				return false
			}
			end := i + 1
			for ; ; end++ {
				n := strings.IndexByte(text[end:], '\'')
				if n < 0 {
					return false
				}
				if end += n; end+1 == len(text) || text[end+1] != '\'' {
					break
				}
				end++
			}
			if !p.value(text, copied, shapeValue{at: i, end: end + 1, kind: shapeString}) {
				return false
			}
			i, copied = end+1, end+1
		case c >= '0' && c <= '9':
			end := i + 1
			for end < len(text) && text[end] >= '0' && text[end] <= '9' {
				end++
			}
			if end < len(text) && (shapeWordByte(text[end]) || text[end] == '.') || before == '.' {
				// Not an integer: it stays in the shape.
				for end < len(text) && (shapeWordByte(text[end]) || text[end] == '.') {
					end++
				}
				i = end
				break
			}
			at := i
			if before == '-' && p.negates(text[copied:i]) {
				at = strings.LastIndexByte(text[:i], '-')
			}
			n, err := strconv.ParseInt(text[i:end], 10, 64)
			if err != nil {
				i = end
				break
			}
			if at != i {
				n = -n
			}
			v := shapeValue{at: at, end: end, kind: shapeInt8, number: n}
			if n >= math.MinInt32 && n <= math.MaxInt32 {
				v.kind = shapeInt4
			}
			if !p.value(text, copied, v) {
				return false
			}
			i, copied = end, end
		case shapeWordByte(c):
			for i++; i < len(text) && shapeWordByte(text[i]); i++ {
			}
		default:
			i++
		}
		before = text[i-1]
	}
	p.text = append(p.text, text[copied:]...)
	return len(p.values) != 0
}

// negates reports whether the minus that ends gap belongs to the number after
// it: it follows an operator or opens a list. gap is what the shape does not
// have yet.
func (p *simpleShape) negates(gap string) bool {
	gap = strings.TrimRight(gap, " \t\r\n")
	gap = strings.TrimRight(gap[:len(gap)-1], " \t\r\n")
	return gap != "" && strings.IndexByte("=<>(,", gap[len(gap)-1]) >= 0
}

func (p *simpleShape) value(text string, copied int, v shapeValue) bool {
	if len(p.values) == shapeMaxValues {
		return false
	}
	p.text = append(append(p.text, text[copied:v.at]...), v.kind)
	p.values = append(p.values, v)
	return true
}

func startsShape(text string) bool {
	for _, word := range [...]string{"SELECT", "UPDATE", "INSERT", "DELETE"} {
		if len(text) > len(word) && !shapeWordByte(text[len(word)]) && strings.EqualFold(text[:len(word)], word) {
			return true
		}
	}
	return false
}

func shapeWordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c >= 0x80
}

// bind returns the values as text parameters. They are valid until the next
// scan or the end of text.
func (p *simpleShape) bind(text string) [][]byte {
	p.raws = p.raws[:0]
	for _, v := range p.values {
		raw := text[v.at:v.end]
		switch {
		case v.kind != shapeString:
			if raw[0] == '-' { // spaces may follow the sign
				at := len(p.owned)
				p.owned = strconv.AppendInt(p.owned, v.number, 10)
				raw = byteview.String(p.owned[at:])
			}
		default:
			raw = raw[1 : len(raw)-1]
			if strings.IndexByte(raw, '\'') < 0 {
				break
			}
			at := len(p.owned)
			for {
				q := strings.IndexByte(raw, '\'')
				if q < 0 {
					break
				}
				p.owned = append(p.owned, raw[:q+1]...)
				raw = raw[q+2:]
			}
			p.owned = append(p.owned, raw...)
			raw = byteview.String(p.owned[at:])
		}
		p.raws = append(p.raws, byteview.Bytes(raw))
	}
	return p.raws
}

// position returns where a byte of the statement with parameters is in text.
func (p *simpleShape) position(at int) int {
	shift := 0
	for i, v := range p.values {
		param := v.at + shift
		if at <= param {
			break
		}
		n := 1 + len(strconv.Itoa(i+1))
		if at < param+n {
			return v.at
		}
		shift += n - (v.end - v.at)
	}
	return at - shift
}

// parameterized returns the shape's statement with one parameter for each
// value.
func (p *simpleShape) parameterized() string {
	out := make([]byte, 0, len(p.text)+3*len(p.values))
	n := 0
	for _, c := range p.text {
		if c == 0 || c >= shapeKinds {
			out = append(out, c)
		} else {
			n++
			out = strconv.AppendInt(append(out, '$'), int64(n), 10)
		}
	}
	return byteview.String(out)
}

// shaped returns the plan of the statements that differ from text only in
// values, or nil, and leaves the values of text in s.shape.
func (s *session) shaped(text string) *prepared {
	if len(s.simpleCache) != 0 && len(text) != 0 && text[0]|0x20 == 's' && s.cachedSimple(text, false) != nil {
		return nil
	}
	if !s.shape.scan(text) {
		return nil
	}
	return s.cachedSimple(byteview.String(s.shape.text), true)
}

// planShape prepares the shape of text, which has just been prepared as stmt,
// if the session saw another statement of that shape.
func (s *session) planShape(text string, stmt *prepared) {
	p := &s.shape
	if !p.scan(text) {
		return
	}
	h := maphash.Bytes(shapeSeed, p.text)
	switch {
	case p.refused.has(h):
	case !p.seen.has(h):
		p.seen.add(h)
	default:
		if s.cachedSimple(byteview.String(p.text), true) != nil {
			return
		}
		if shape := s.prepareShape(); shape == nil {
			p.refused.add(h)
		} else if !slices.EqualFunc(shape.cols, stmt.cols, sameColumn) || !s.storeSimple(string(p.text), shape) {
			p.refused.add(h)
			shape.release()
		}
	}
}

func sameColumn(a, b column) bool { return a == b }

func (s *session) prepareShape() *prepared {
	p := &s.shape
	oids := make([]int32, len(p.values))
	for i, v := range p.values {
		switch v.kind {
		case shapeInt4:
			oids[i] = oidInt4
		case shapeInt8:
			oids[i] = oidInt8
		}
	}
	stmt, err := s.prepare("", p.parameterized(), oids)
	if err != nil {
		return nil
	}
	reuser, ok := stmt.runtime.(BackendStatementParseReuser)
	parsed, hasTree := stmt.runtime.(interface{ Tree() *sqlast.Statement })
	if !ok || !hasTree || !reuser.ReusableForParse() || !p.covers(parsed.Tree()) || stmt.wireParams != len(p.values) {
		stmt.release()
		return nil
	}
	for i, v := range p.values {
		// A string is one unless its column has another type.
		if v.kind == shapeString && stmt.parameterOID(i) == 0 {
			stmt.paramOIDs = oids
			oids[i] = oidText
		}
	}
	return stmt
}

// covers reports whether every value of the shape, whose tree has parameters
// for them, stands where a parameter means what the value does.
func (p *simpleShape) covers(tree *sqlast.Statement) bool {
	if tree == nil || tree.Explain {
		return false
	}
	n := 0
	value := func(v *sqlast.Operand) {
		if v != nil && v.Kind == sqlast.OperandParam {
			n++
		}
	}
	count := func(v *sqlast.Operand) {
		if v != nil && v.Kind == sqlast.OperandParam && p.values[v.Ordinal].kind != shapeString {
			n++
		}
	}
	var predicate func(e *sqlast.Expr)
	var scalar func(e *sqlast.ScalarExpr)
	scalar = func(e *sqlast.ScalarExpr) {
		switch {
		case e == nil:
		case e.Kind == sqlast.ScalarLiteral:
			value(&e.Value)
		case e.Kind == sqlast.ScalarBinary && e.Op <= sqlast.ScalarModulo:
			scalar(e.Left)
			scalar(e.Right)
		}
	}
	predicate = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		switch e.Kind {
		case sqlast.ExprCompare, sqlast.ExprBetween, sqlast.ExprIn:
			value(&e.Value)
			for i := range e.List {
				value(&e.List[i])
			}
		case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
			for _, kid := range e.Kids {
				predicate(kid)
			}
		}
	}
	assign := func(set []sqlast.UpdateAssignment) {
		for i := range set {
			if set[i].Expr != nil {
				scalar(set[i].Expr)
			} else {
				value(&set[i].Value)
			}
		}
	}
	block := func(q *sqlast.SelectStmt) {
		if q != nil && q.Set == nil {
			predicate(q.Where)
			count(q.Limit)
			count(q.Offset)
		}
	}
	switch tree.Kind {
	case sqlast.KindSelect:
		block(tree.Select)
	case sqlast.KindInsert:
		if in := tree.Insert; in.Source == nil && len(in.Columns) != 0 {
			for i := range in.Rows {
				if len(in.Rows[i].Exprs) != 0 {
					return false
				}
				for j := range in.Rows[i].Values {
					value(&in.Rows[i].Values[j])
				}
			}
		}
	case sqlast.KindUpdate:
		assign(tree.Update.Assignments)
		block(tree.Update.Filter)
	case sqlast.KindDelete:
		block(tree.Delete.Filter)
	}
	return n == len(p.values)
}

// bindShape makes p the portal of stmt with the values of text.
func (s *session) bindShape(p *portal, stmt *prepared, text string) error {
	m := &s.shape.msg
	m.params = s.shape.bind(text)
	p.resetForBind("", stmt)
	p.session = s
	return s.bindInto(p, m, stmt)
}

// appendShaped answers the simple Query text into dst when it reads rows by
// their key with a plan that the session has.
func (s *session) appendShaped(text string, dst []byte) ([]byte, bool) {
	if len(s.simpleCache) == 0 || s.rate != nil || s.failed || len(s.directPending) != 0 ||
		s.implicitExtended || s.extendedStandalone || s.extendedSessionChange || s.notifyPending.Load() ||
		s.sql == nil || s.sql.State() != sqldriver.SessionIdle || len(text) < 6 || text[0]|0x20 != 's' ||
		!s.shape.scan(text) || len(s.shape.values) > 2 {
		return dst, false
	}
	stmt := s.cachedSimple(byteview.String(s.shape.text), true)
	if stmt == nil {
		return dst, false
	}
	var params [2]int64
	for i, v := range s.shape.values {
		if v.kind == shapeString {
			return dst, false
		}
		params[i] = v.number
	}
	out, ok := s.appendDirectRows(dst, stmt, params, len(s.shape.values), nil, true)
	if !ok {
		return dst, false
	}
	s.destroyUnnamed()
	return out, true
}
