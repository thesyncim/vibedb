package pgwire

import (
	"hash/maphash"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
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
	hashes [128]uint64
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
	// A number that is an item of ORDER BY or GROUP BY is a column of the
	// output. by is one more than how deep in parentheses such a list is.
	depth, by, item := 0, 0, false
	lastWord := ""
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
			// A typed-string constant (e.g. bool 't', date '2026-01-01') cannot
			// be rewritten to a positional parameter (`bool $1`).
			if shapeWordByte(before) && isShapeTypedStringHead(lastWord) {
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
			if before == '>' && jsonKey(text[copied:i]) {
				i = end + 1
				break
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
			if item || before == '>' && jsonKey(text[copied:i]) {
				i = end
				break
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
			start := i
			for i++; i < len(text) && shapeWordByte(text[i]); i++ {
			}
			lastWord = text[start:i]
			if i == start+2 && text[start]|0x20 == 'b' && text[start+1]|0x20 == 'y' {
				before, by, item = 'y', depth+1, true
				continue
			}
		default:
			switch c {
			case '(':
				depth++
			case ')':
				depth--
			}
			i++
		}
		before = text[i-1]
		item = before == ',' && by == depth+1
	}
	p.text = append(p.text, text[copied:]...)
	return len(p.values) != 0
}

// jsonKey reports whether gap ends in -> or ->>, after which a constant is
// part of the path.
func jsonKey(gap string) bool {
	gap = strings.TrimRight(gap, " \t\r\n")
	return strings.HasSuffix(gap, "->") || strings.HasSuffix(gap, "->>") ||
		strings.HasSuffix(gap, "#>") || strings.HasSuffix(gap, "#>>")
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
	for _, word := range [...]string{"SELECT", "UPDATE", "INSERT", "DELETE", "WITH"} {
		if len(text) > len(word) && !shapeWordByte(text[len(word)]) && strings.EqualFold(text[:len(word)], word) {
			return true
		}
	}
	return false
}

func isShapeTypedStringHead(w string) bool {
	var buf [12]byte
	if len(w) < 3 || len(w) > len(buf) {
		return false
	}
	switch string(appendASCIIUpper(buf[:0], w)) {
	case "INT", "BOOL", "TEXT", "DATE", "TIME", "CHAR", "INT2", "INT4", "INT8", "JSON",
		"JSONB", "BIGINT", "TIMETZ", "BPCHAR", "BOOLEAN", "INTEGER", "NUMERIC",
		"DECIMAL", "VARCHAR", "SMALLINT", "INTERVAL", "TIMESTAMP", "CHARACTER", "TIMESTAMPTZ":
		return true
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

// placeholders is parameterized as the parser reads it.
func (p *simpleShape) placeholders() string {
	out := slices.Clone(p.text)
	for i, c := range out {
		if c != 0 && c < shapeKinds {
			out[i] = '?'
		}
	}
	return byteview.String(out)
}

// shaped returns the plan of the statements that differ from text only in
// values, or nil, and leaves the values of text in s.shape.
func (s *session) shaped(text string) *prepared {
	// A write is rarely sent twice with the same values.
	if s.simpleCacheLen() != 0 && len(text) != 0 && (text[0]|0x20 == 's' || text[0]|0x20 == 'w') && s.cachedSimple(text, false) != nil {
		return nil
	}
	if !s.shape.scan(text) {
		return nil
	}
	return s.cachedSimpleBytes(s.shape.text, true)
}

// planShape prepares the shape of text, which has just been prepared as stmt,
// if the session saw another statement of that shape.
func (s *session) planShape(text string, stmt *prepared) {
	if s.sql != nil && s.sql.State() != sqldriver.SessionIdle &&
		(s.clock.block != 0 || s.sql.State() == sqldriver.SessionFailedTransaction) {
		return
	}
	if stmt.runtime != nil {
		if reuser, ok := stmt.runtime.(BackendStatementParseReuser); !ok || !reuser.ReusableForParse() {
			return
		}
	}
	p := &s.shape
	if !p.scan(text) {
		return
	}
	h := maphash.Bytes(shapeSeed, p.text)
	seen := false
	if s.server != nil {
		seen = s.server.shapeFreq.seenOrMark(h)
	} else if p.seen.has(h) {
		seen = true
	} else {
		p.seen.add(h)
	}
	switch {
	case p.refused.has(h):
	case !seen:
	default:
		pubEpoch := s.publishedCatalogEpoch()
		if s.cachedSimpleBytes(p.text, true) != nil {
			return
		}
		// A string has the type of what it is compared with, or is text.
		for _, strings := range [...]int32{0, oidText} {
			shape, failed := s.prepareShape(strings)
			if shape == nil {
				if !failed {
					break
				}
				continue
			}
			if slices.EqualFunc(shape.cols, stmt.cols, sameColumn) {
				shapeKey := string(p.text)
				if pubEpoch != 0 && s.publishedCatalogEpoch() == pubEpoch && len(p.values) <= sqldriver.DirectWireMaxParams {
					kinds := make([]byte, len(p.values))
					for i, v := range p.values {
						kinds[i] = v.kind
					}
					meta := newSharedWireMeta(shape, pubEpoch, true, kinds)
					shape.sharedMeta = meta
					shape.sharedPoint = meta.sharedPoint
					s.server.wireMeta.put(s.database, pubEpoch, s.typedResults, true, shapeKey, nil, meta)
				}
				if s.storeSimple(shapeKey, shape) {
					return
				}
			}
			shape.release()
		}
		p.refused.add(h)
	}
}

func sameColumn(a, b column) bool { return a == b }

// prepareShape prepares the shape with strings as the type of its strings.
// failed reports whether compilation itself failed, as opposed to succeeding
// with a plan that cannot be cached as this shape.
func (s *session) prepareShape(strings int32) (*prepared, bool) {
	p := &s.shape
	parser := rowDescParserPool.Get()
	defer rowDescParserPool.Put(parser)
	var tree sqlast.Statement
	// Preparing changes the tree, so the check has its own. A row that names no
	// columns parses only beside its table: there the prepared tree serves.
	parsed := parser.ParseStatement(&tree, p.placeholders()) == nil
	if parsed && !p.covers(&tree) {
		return nil, false
	}
	oids := make([]int32, len(p.values))
	for i, v := range p.values {
		switch v.kind {
		case shapeInt4:
			oids[i] = oidInt4
		case shapeInt8:
			oids[i] = oidInt8
		case shapeString:
			oids[i] = strings
		}
	}
	stmt, err := s.prepare("", p.parameterized(), oids)
	if err != nil {
		return nil, true
	}
	reuser, ok := stmt.runtime.(BackendStatementParseReuser)
	if !ok || !reuser.ReusableForParse() || stmt.wireParams != len(p.values) ||
		!parsed && !p.coversPrepared(stmt) {
		stmt.release()
		return nil, false
	}
	for i, v := range p.values {
		// A string is one unless its column has another type.
		if v.kind == shapeString && stmt.parameterOID(i) == 0 {
			stmt.paramOIDs = oids
			oids[i] = oidText
		}
	}
	return stmt, false
}

func (p *simpleShape) coversPrepared(stmt *prepared) bool {
	runtime, ok := stmt.runtime.(interface{ Tree() *sqlast.Statement })
	return ok && runtime.Tree() != nil && p.covers(runtime.Tree())
}

// covers reports whether every value of the shape, whose tree has parameters
// for them, stands where a parameter means what the value does.
func (p *simpleShape) covers(tree *sqlast.Statement) bool {
	if tree.Explain {
		return false
	}
	n := 0
	var found [shapeMaxValues]int // where each one is
	value := func(v *sqlast.Operand) {
		if v != nil && v.Kind == sqlast.OperandParam && n < len(found) && !slices.Contains(found[:n], v.Pos) {
			found[n] = v.Pos
			n++
		}
	}
	strings := slices.ContainsFunc(p.values, func(v shapeValue) bool { return v.kind == shapeString })
	count := func(q *sqlast.SelectStmt, v *sqlast.Operand) {
		// The ordinals of a subquery are its own.
		if v != nil && (!strings || q == tree.Select && v.Kind == sqlast.OperandParam && p.values[v.Ordinal].kind != shapeString) {
			value(v)
		}
	}
	var predicate func(e *sqlast.Expr)
	var scalar func(e *sqlast.ScalarExpr)
	scalar = func(e *sqlast.ScalarExpr) {
		if e == nil {
			return
		}
		if e.Kind == sqlast.ScalarLiteral {
			value(&e.Value)
		}
		scalar(e.Left)
		scalar(e.Right)
		scalar(e.Else)
		for i := range e.Whens {
			predicate(e.Whens[i].Predicate)
			scalar(e.Whens[i].Match)
			scalar(e.Whens[i].Result)
		}
	}
	predicate = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		switch e.Kind {
		case sqlast.ExprCompare, sqlast.ExprBetween, sqlast.ExprIn, sqlast.ExprLike:
			value(&e.Value)
			for i := range e.List {
				value(&e.List[i])
			}
		}
		scalar(e.ScalarLeft)
		scalar(e.ScalarRight)
		for _, kid := range e.Kids {
			predicate(kid)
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
	block := func(q *sqlast.SelectStmt) error {
		if q.Set == nil {
			for i := range q.Columns {
				scalar(q.Columns[i].Scalar)
				predicate(q.Columns[i].AggFilter)
			}
			for i := range q.From {
				if on := q.From[i].On; on != nil {
					predicate(on.Expr)
				}
			}
			predicate(q.Where)
			predicate(q.Having)
			count(q, q.Limit)
			count(q, q.Offset)
		}
		return nil
	}
	if sqlast.WalkStatementSelects(tree, block) != nil {
		return false
	}
	switch tree.Kind {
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
			if up := in.OnConflictUpdate; up != nil {
				assign(up.Assignments)
				predicate(up.Where)
			}
		}
	case sqlast.KindUpdate:
		assign(tree.Update.Assignments)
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

// bindShapeFast populates p.args directly from the scanned shape values for
// plain scalar integer and text parameters (including composite-PK UPDATE/DELETE
// with arbitrary parameter counts), avoiding integer re-parsing and byte
// copies into p.argStore. Returns false when any parameter requires bindInto.
func (s *session) bindShapeFast(p *portal, stmt *prepared, text string) bool {
	values := s.shape.values
	nWire := len(values)
	if nWire != stmt.wireParams || nWire == 0 {
		return false
	}
	for i := range nWire {
		if stmt.paramKind(i) != sqldriver.ParamScalar {
			return false
		}
		if t := stmt.paramType(i); t != sqldriver.ParamTypeUnspecified && !t.Unlike() {
			return false
		}
		oid := stmt.parameterOID(i)
		v := values[i]
		switch v.kind {
		case shapeInt4, shapeInt8:
			switch oid {
			case 0, oidInt8:
			case oidInt4:
				if v.number < math.MinInt32 || v.number > math.MaxInt32 {
					return false
				}
			case oidInt2:
				if v.number < math.MinInt16 || v.number > math.MaxInt16 {
					return false
				}
			default:
				return false
			}
		case shapeString:
			if oid != 0 && oid != oidText {
				return false
			}
		default:
			return false
		}
	}
	raws := s.shape.bind(text)
	p.resetForBind("", stmt)
	p.session = s
	if cap(p.valueSlots) < nWire {
		p.valueSlots = make([]boundValueSlot, nWire)
	} else {
		p.valueSlots = p.valueSlots[:nWire]
	}
	if cap(p.wireArgs) < nWire {
		p.wireArgs = make([]any, nWire)
	} else {
		p.wireArgs = p.wireArgs[:nWire]
	}
	for i := range nWire {
		v := values[i]
		slot := &p.valueSlots[i]
		if v.kind == shapeString {
			if !utf8.Valid(raws[i]) {
				return false
			}
			slot.text = byteview.String(raws[i])
			p.wireArgs[i] = &slot.text
		} else {
			slot.integer = v.number
			p.wireArgs[i] = &slot.integer
		}
	}
	nArgs := stmt.directArgs()
	if cap(p.args) < nArgs {
		p.args = make([]any, nArgs)
	} else {
		p.args = p.args[:nArgs]
	}
	for i := range nArgs {
		p.args[i] = p.wireArgs[stmt.directParam(i)]
	}
	return true
}

// appendShaped answers the simple Query text into dst when it reads rows by
// their key with a plan in L1 simpleCache or L2 Server.wireMeta (including
// multi-parameter composite PKs and UUID/text literals).
func (s *session) appendShaped(text string, dst []byte) ([]byte, bool) {
	if s.rate != nil || s.failed || len(s.directPending) != 0 ||
		s.implicitExtended || s.extendedStandalone || s.extendedSessionChange || s.notifyPending.Load() ||
		s.sql == nil || s.sql.State() != sqldriver.SessionIdle || len(text) < 6 || text[0]|0x20 != 's' {
		return dst, false
	}
	hasL1 := s.simpleCacheLen() != 0
	pubEpoch := s.publishedCatalogEpoch()
	var (
		exec  BackendSharedPointExecutor
		hasL2 bool
	)
	if pubEpoch != 0 {
		exec, hasL2 = s.sql.(BackendSharedPointExecutor)
	}
	if !hasL1 && !hasL2 {
		return dst, false
	}
	scanned := s.shape.scan(text)
	// Fast L1 path for exact int64 shapes already in this session.
	if hasL1 && scanned && len(s.shape.values) <= 2 {
		if stmt := s.cachedSimpleBytes(s.shape.text, true); stmt != nil {
			allInt := true
			var params [2]int64
			for i, v := range s.shape.values {
				if v.kind == shapeString {
					allInt = false
					break
				}
				params[i] = v.number
			}
			if allInt {
				if out, ok := s.appendDirectRows(dst, stmt, params, len(s.shape.values), nil, true); ok {
					s.destroyUnnamed()
					return out, true
				}
			}
		}
	}
	// L2 server-wide wireMetaCache path (handles thousands of distinct shapes
	// and exact queries, including composite (int, uuid, uuid) PKs).
	if !hasL2 {
		return dst, false
	}
	if scanned && len(s.shape.values) <= sqldriver.DirectWireMaxParams {
		meta := s.server.wireMeta.get(s.database, pubEpoch, s.typedResults, true, byteview.String(s.shape.text), nil)
		if meta != nil && meta.sharedPoint != nil && len(meta.cols) > 0 {
			if out, ok := s.execSharedShapeMeta(dst, exec, meta, text); ok {
				s.destroyUnnamed()
				return out, true
			}
		}
	}
	// Exact SQL with zero parameters (e.g. SELECT ... WHERE id = 42 before promotion).
	if meta := s.server.wireMeta.get(s.database, pubEpoch, s.typedResults, false, text, nil); meta != nil &&
		meta.sharedPoint != nil && meta.wireParams == 0 && len(meta.cols) > 0 {
		desc, derr := meta.rowDescription(nil)
		if derr != nil {
			return dst, false
		}
		s.beginCancelable()
		defer s.endCancelable()
		if s.takeCancel() {
			return dst, false
		}
		out := append(dst, desc...)
		out, rows, handled, err := exec.ExecSharedPointPGv3Int64(
			s.operationContext(), meta.sharedPoint, out, meta.directColOIDs, nil, [2]int64{}, 0,
		)
		_ = s.takeCancel()
		if !handled || err != nil {
			return dst, false
		}
		s.destroyUnnamed()
		out = appendFusedCommandCompleteSelect(out, rows)
		return appendReadyForQuery(out, s.transactionStatus()), true
	}
	return dst, false
}

func (s *session) execSharedShapeMeta(dst []byte, exec BackendSharedPointExecutor, meta *sharedWireMeta, text string) ([]byte, bool) {
	vals := s.shape.values
	nWire := len(vals)
	if nWire != meta.wireParams || nWire > sqldriver.DirectWireMaxParams || len(meta.shapeArgKinds) != nWire {
		return dst, false
	}
	allInt := nWire <= 2 && meta.directSeqParamCount != 0
	for i := range nWire {
		if vals[i].kind != meta.shapeArgKinds[i] {
			return dst, false
		}
		if vals[i].kind == shapeString {
			allInt = false
		}
	}
	desc, derr := meta.rowDescription(nil)
	if derr != nil {
		return dst, false
	}
	s.beginCancelable()
	defer s.endCancelable()
	if s.takeCancel() {
		return dst, false
	}
	out := append(dst, desc...)
	var (
		rows    int64
		handled bool
		err     error
	)
	if allInt && (meta.directSeqParamCount == -1 || int(meta.directSeqParamCount) == nWire) {
		var ip [2]int64
		for i := range nWire {
			ip[i] = vals[i].number
		}
		out, rows, handled, err = exec.ExecSharedPointPGv3Int64(
			s.operationContext(), meta.sharedPoint, out, meta.directColOIDs, nil, ip, nWire,
		)
	} else {
		raws := s.shape.bind(text)
		wireParams := &s.fusedFlusher.wireParams
		nArgs := nWire
		if meta.paramOrder != nil {
			nArgs = len(meta.paramOrder)
			if nArgs > sqldriver.DirectWireMaxParams {
				_ = s.takeCancel()
				return dst, false
			}
		}
		for a := range nArgs {
			wi := a
			if meta.paramOrder != nil {
				wi = meta.paramOrder[a] - 1
				if wi < 0 || wi >= nWire {
					clear(wireParams[:a])
					_ = s.takeCancel()
					return dst, false
				}
			}
			v := vals[wi]
			if v.kind == shapeString {
				if !utf8.Valid(raws[wi]) {
					clear(wireParams[:a])
					_ = s.takeCancel()
					return dst, false
				}
				wireParams[a] = sqldriver.DirectWireParam{OID: oidText, Format: formatText, Raw: raws[wi]}
			} else {
				var oid int32 = oidInt8
				if v.kind == shapeInt4 {
					oid = oidInt4
				}
				wireParams[a] = sqldriver.DirectWireParam{OID: oid, Format: formatText, Raw: raws[wi]}
			}
		}
		out, rows, handled, err = exec.ExecSharedPointPGv3Params(
			s.operationContext(), meta.sharedPoint, out, meta.directColOIDs, nil, wireParams, nArgs,
		)
		clear(wireParams[:nArgs])
	}
	_ = s.takeCancel()
	if !handled || err != nil {
		return dst, false
	}
	out = appendFusedCommandCompleteSelect(out, rows)
	return appendReadyForQuery(out, s.transactionStatus()), true
}
