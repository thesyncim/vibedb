package sql

import (
	"errors"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/pginput"
)

// InputError is a quoted literal or untyped parameter that is not valid input
// for the type its context gives it, with PostgreSQL's SQLSTATE: 22P02,
// 22003 for a number out of range, or the 220xx date and time codes.
type InputError struct {
	Code string
	Type SQLType
	// Pos is the literal's byte offset in the statement, or -1 for a bound
	// parameter.
	Pos int
}

func (e *InputError) Error() string {
	switch e.Code {
	case "22003":
		return "value is out of range for type " + e.Type.String()
	case "22008":
		return "date/time field value out of range for type " + e.Type.String()
	}
	return "invalid input syntax for type " + e.Type.String()
}

// SQLState is the input function's SQLSTATE.
func (e *InputError) SQLState() string { return e.Code }

// SQLPosition is the literal's byte offset, unless it was a parameter.
func (e *InputError) SQLPosition() (int, bool) { return e.Pos, e.Pos >= 0 }

// CoerceUnknown reads text as type t's PostgreSQL input function does and
// returns the operand the engine compares stored values of t with: a number,
// a boolean, or the type's stored spelling. A type without an input function
// here (text, unknown) returns the string unchanged.
func CoerceUnknown(t SQLType, text string, now time.Time) (Operand, error) {
	fail := func(code string) (Operand, error) { return Operand{}, &InputError{Code: code, Type: t, Pos: -1} }
	str := func(s string) (Operand, error) { return Operand{Kind: OperandString, Text: s}, nil }
	// Input already in the stored spelling is returned without a copy.
	var buf [64]byte
	stored := func(b []byte) (Operand, error) {
		if string(b) == text {
			return str(text)
		}
		return str(string(b))
	}
	datetime := func(err error) (Operand, error) {
		var coded *pginput.Error
		if errors.As(err, &coded) {
			return fail(coded.SQLState())
		}
		return fail("22007")
	}
	switch t {
	case SQLTypeBool:
		v, ok := pginput.Boolean(text)
		if !ok {
			return fail("22P02")
		}
		return Operand{Kind: OperandBool, Bool: v}, nil
	case SQLTypeInt2, SQLTypeInt4, SQLTypeInt8:
		bits := 64
		if t == SQLTypeInt2 {
			bits = 16
		} else if t == SQLTypeInt4 {
			bits = 32
		}
		v, err := pginput.Integer(text, bits, nil)
		if errors.Is(err, pginput.ErrIntegerRange) {
			return fail("22003")
		} else if err != nil {
			return fail("22P02")
		}
		number, _ := stored(strconv.AppendInt(buf[:0], v, 10))
		number.Kind = OperandNumber
		return number, nil
	case SQLTypeNumeric:
		if ok, err := pginput.Numeric(text, 0, 0, nil); err != nil || !ok {
			if err == nil && looksDecimal(text) {
				return fail("22003")
			}
			return fail("22P02")
		}
		if number, ok := decimalSpelling(text); ok {
			return Operand{Kind: OperandNumber, Text: number}, nil
		}
		return nonFinite(text, t)
	case SQLTypeFloat4, SQLTypeFloat8:
		bits := 64
		if t == SQLTypeFloat4 {
			bits = 32
		}
		if ok, err := pginput.Float(text, bits, nil); err != nil || !ok {
			if err == nil && looksDecimal(text) {
				return fail("22003")
			}
			return fail("22P02")
		}
		s := strings.TrimSpace(text)
		if strings.ContainsAny(s, "xX") && !strings.ContainsAny(s, "pP") {
			s += "p0"
		}
		v, err := strconv.ParseFloat(s, bits)
		if err != nil {
			return fail("22003")
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nonFinite(text, t)
		}
		return Operand{Kind: OperandNumber, Text: strconv.FormatFloat(v, 'g', -1, bits)}, nil
	case SQLTypeTimestamp, SQLTypeTimestampTZ:
		kind := TimestampTypeNoTZ
		if t == SQLTypeTimestampTZ {
			kind = TimestampTypeWithTZ
		}
		if canonical, ok := CanonicalizeTimestampForKind(text, kind); ok {
			return str(canonical)
		}
		at, special, err := pginput.ParseTimestamp(text, t == SQLTypeTimestampTZ, now)
		switch {
		case err != nil:
			return datetime(err)
		case special == pginput.DateInfinity:
			return str("infinity")
		case special == pginput.DateNegInfinity:
			return str("-infinity")
		}
		return str(FormatCanonicalTimestamptzUTC(at))
	case SQLTypeDate:
		d, err := pginput.ParseDate(text, now)
		if err != nil {
			return datetime(err)
		}
		return stored(pginput.AppendDate(buf[:0], d))
	case SQLTypeTime, SQLTypeTimeTZ:
		withZone := t == SQLTypeTimeTZ
		micros, zone, err := pginput.ParseTime(text, withZone, now)
		if err != nil {
			return datetime(err)
		}
		return stored(pginput.AppendTime(buf[:0], micros, zone, withZone))
	case SQLTypeInterval:
		iv, err := pginput.ParseInterval(text)
		if err != nil {
			return datetime(err)
		}
		return stored(pginput.AppendInterval(buf[:0], iv))
	case SQLTypeUUID:
		var u [16]byte
		if !pginput.UUID(text, &u) {
			return fail("22P02")
		}
		return stored(pginput.AppendUUID(buf[:0], &u))
	case SQLTypeBytea:
		hex, err := pginput.AppendByteaHex(buf[:0], text)
		if err != nil {
			return datetime(err)
		}
		return stored(hex)
	}
	return str(text)
}

func containsFoldASCIILower(s, lowerSub string) bool {
	n := len(lowerSub)
	if n == 0 {
		return true
	}
	for i := 0; i+n <= len(s); i++ {
		j := 0
		for ; j < n; j++ {
			c := s[i+j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != lowerSub[j] {
				break
			}
		}
		if j == n {
			return true
		}
	}
	return false
}

func eqFoldASCIILowerSQL(s, lower string) bool {
	if len(s) != len(lower) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}

// namesRelativeTime reports date or time input that depends on the clock.
func namesRelativeTime(t SQLType, text string) bool {
	if !t.IsDateTime() {
		return false
	}
	return containsFoldASCIILower(text, "now") ||
		containsFoldASCIILower(text, "today") ||
		containsFoldASCIILower(text, "tomorrow") ||
		containsFoldASCIILower(text, "yesterday")
}

// nonFinite is NaN or an infinity. Columns store numbers as JSON, so none is
// ever stored; NaN and Infinity stay strings, which sort after every number
// as PostgreSQL sorts them, and -Infinity has no spelling below all numbers.
func nonFinite(text string, t SQLType) (Operand, error) {
	switch s := strings.TrimSpace(text); {
	case eqFoldASCIILowerSQL(s, "nan"):
		return Operand{Kind: OperandString, Text: "NaN"}, nil
	case s[0] == '-':
		return Operand{}, NewFeatureNotSupportedError("", 0, "comparing "+t.String()+" with -Infinity is not supported")
	}
	return Operand{Kind: OperandString, Text: "Infinity"}, nil
}

// looksDecimal tells a well-formed number out of range from malformed text.
func looksDecimal(text string) bool {
	s := strings.TrimSpace(text)
	if _, _, err := big.ParseFloat(s, 10, 64, big.ToNearestEven); err == nil {
		return s[len(s)-1] != 'f' && s[len(s)-1] != 'F'
	} else {
		return errors.Is(err, strconv.ErrRange)
	}
}

// decimalSpelling rewrites valid numeric input as a JSON number, or reports
// false for NaN and the infinities.
func decimalSpelling(text string) (string, bool) {
	s := strings.TrimSpace(text)
	if strings.IndexByte(s, '_') >= 0 {
		s = strings.ReplaceAll(s, "_", "")
	}
	sign := ""
	switch {
	case strings.HasPrefix(s, "-"):
		sign, s = "-", s[1:]
	case strings.HasPrefix(s, "+"):
		s = s[1:]
	}
	if len(s) > 2 && s[0] == '0' && strings.ContainsRune("xXoObB", rune(s[1])) {
		n, ok := new(big.Int).SetString(s, 0)
		if !ok {
			return "", false
		}
		if n.Sign() == 0 {
			sign = ""
		}
		return sign + n.String(), true
	}
	if c := s[0]; c != '.' && (c < '0' || c > '9') {
		return "", false
	}
	mantissa, exponent := s, ""
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		mantissa, exponent = s[:i], s[i:]
	}
	whole, fraction, _ := strings.Cut(mantissa, ".")
	whole = strings.TrimLeft(whole, "0")
	if whole == "" {
		whole = "0"
	}
	if whole == "0" && strings.Trim(fraction, "0") == "" {
		return "0", true
	}
	point := ""
	if fraction != "" {
		point = "."
	}
	if len(sign)+len(whole)+len(point)+len(fraction)+len(exponent) == len(text) {
		return text, true // nothing above added or removed a byte
	}
	return sign + whole + point + fraction + exponent, true
}

// CoerceUnknownLiterals gives every quoted literal and untyped parameter that
// is compared or combined with a typed operand that operand's type, as
// PostgreSQL's operator resolution does, so n < '5' compares numbers. It
// runs once per prepare after the statement's paths are bound
// ([BindColumnTypes]), before routing, pushdown and index bounds read the
// literals. A literal that is not valid input for its type is an
// [InputError], and a comparison of two typed operands without a common
// operator is an [UndefinedOperatorError].
//
// params has one entry per placeholder: a declared type, or SQLTypeUnknown,
// which receives the type the first typed use infers. The caller coerces a
// string bound to an inferred slot with [CoerceUnknown] at execution.
func CoerceUnknownLiterals(tree *Statement, params []SQLType, now time.Time) error {
	if tree == nil {
		return nil
	}
	b := literalBinder{params: params, now: now}
	switch tree.Kind {
	case KindSelect:
		b.selectStmt(tree.Select, 0)
	case KindInsert:
		if ins := tree.Insert; ins != nil {
			for i := range ins.Rows {
				for _, e := range ins.Rows[i].Exprs {
					b.scalar(e, 0)
				}
			}
			b.selectStmt(ins.Source, 0)
			if u := ins.OnConflictUpdate; u != nil {
				for i := range u.Assignments {
					b.scalar(u.Assignments[i].Expr, 0)
				}
				b.predicate(nil, u.Where, 0)
			}
			b.selectStmt(ins.Returning, 0)
		}
	case KindUpdate:
		if u := tree.Update; u != nil {
			for i := range u.Assignments {
				b.scalar(u.Assignments[i].Expr, 0)
			}
			b.selectStmt(u.Filter, 0)
			b.selectStmt(u.Returning, 0)
		}
	case KindDelete:
		if d := tree.Delete; d != nil {
			b.selectStmt(d.Filter, 0)
			b.selectStmt(d.Returning, 0)
		}
	}
	tree.ClockBound = tree.ClockBound || b.clockBound
	return b.err
}

type literalBinder struct {
	params      []SQLType
	now         time.Time
	err         error
	clockBound  bool
	first       *SelectStmt
	inlineSeen  [8]*SelectStmt
	inlineSeenN uint8
	seen        map[*SelectStmt]bool
}

func (b *literalBinder) markSeen(s *SelectStmt) bool {
	if s == b.first {
		return false
	}
	if b.first == nil {
		b.first = s
		return true
	}
	if b.seen != nil {
		if b.seen[s] {
			return false
		}
		b.seen[s] = true
		return true
	}
	for i := uint8(0); i < b.inlineSeenN; i++ {
		if b.inlineSeen[i] == s {
			return false
		}
	}
	if int(b.inlineSeenN) < len(b.inlineSeen) {
		b.inlineSeen[b.inlineSeenN] = s
		b.inlineSeenN++
		return true
	}
	b.seen = make(map[*SelectStmt]bool, len(b.inlineSeen)*2)
	for i := uint8(0); i < b.inlineSeenN; i++ {
		b.seen[b.inlineSeen[i]] = true
	}
	b.seen[s] = true
	return true
}

func (b *literalBinder) selectStmt(s *SelectStmt, base int) {
	if s == nil || b.err != nil || !b.markSeen(s) {
		return
	}
	base += s.ParamBase
	if s.With != nil {
		for i := range s.With.CTEs {
			b.selectStmt(s.With.CTEs[i].Query, base)
		}
	}
	if s.Set != nil {
		b.setExpr(s.Set.Root, base)
		return
	}
	for i := range s.From {
		ref := &s.From[i]
		if ref.Kind == RelationDerived {
			b.selectStmt(ref.Query, base)
		}
		if ref.Function != nil {
			for _, arg := range ref.Function.Args {
				b.scalar(arg, base)
			}
		}
		if ref.On != nil {
			b.predicate(s, ref.On.Expr, base)
			for _, key := range ref.On.Keys {
				if ref.On.Using && key.Left != nil && key.Right != nil {
					b.comparablePaths(key.Left.Type, "=", key.Right.Type)
				}
			}
		}
	}
	b.predicate(s, s.Where, base)
	b.predicate(s, s.Having, base)
	for _, e := range s.DistinctOnExprs() {
		b.scalar(e, base)
	}
	for _, e := range s.GroupByScalarExprs() {
		b.scalar(e, base)
	}
	for i := range s.Columns {
		col := &s.Columns[i]
		b.predicate(s, col.AggFilter, base)
		b.scalar(col.Scalar, base)
		if w := col.Window; w != nil {
			b.scalar(w.ArgumentScalar, base)
			for _, e := range w.Spec.PartitionScalars {
				b.scalar(e, base)
			}
			for j := range w.Spec.OrderBy {
				b.scalar(w.Spec.OrderBy[j].Scalar, base)
			}
		}
	}
	for i := range s.OrderBy {
		b.scalar(s.OrderBy[i].Scalar, base)
	}
}

func (b *literalBinder) setExpr(e *SetExpr, base int) {
	if e == nil {
		return
	}
	if e.Kind == SetSelectExpr {
		b.selectStmt(e.Select, base)
	}
	b.setExpr(e.Left, base)
	b.setExpr(e.Right, base)
	b.setExpr(e.Child, base)
}

func (b *literalBinder) predicate(owner *SelectStmt, e *Expr, base int) {
	if e == nil || b.err != nil {
		return
	}
	if e.Subquery != nil {
		b.selectStmt(e.Subquery, base)
	}
	b.scalar(e.ScalarLeft, base)
	b.scalar(e.ScalarRight, base)
	switch e.Kind {
	case ExprCompare:
		if e.Op < OpEq || e.Op > OpGe {
			break
		}
		left := leafType(owner, e)
		switch {
		case e.RightPath != nil:
			b.comparablePaths(left, e.Op.String(), e.RightPath.Type)
		case e.Subquery != nil:
			b.comparable(left, e.Op.String(), b.singleColumnType(e.Subquery, base))
		default:
			b.compareOperand(left, e.Op.String(), &e.Value, base)
		}
	case ExprIn, ExprBetween:
		left := leafType(owner, e)
		if e.ScalarLeft != nil {
			left = b.scalarType(e.ScalarLeft, base)
		}
		if e.Subquery != nil {
			column := b.singleColumnType(e.Subquery, base)
			if left == SQLTypeUnknown {
				b.literal(e.ScalarLeft, column, base)
				break
			}
			b.comparable(left, "=", column)
			break
		}
		for i := range e.List {
			op := "="
			if e.Kind == ExprBetween {
				op = [2]string{">=", "<="}[i&1]
			}
			b.compareOperand(left, op, &e.List[i], base)
		}
	case ExprScalarCompare:
		if e.Op >= OpEq && e.Op <= OpGe {
			b.compareScalars(e.ScalarLeft, e.Op.String(), e.ScalarRight, base)
		}
	}
	for _, kid := range e.Kids {
		b.predicate(owner, kid, base)
	}
}

// leafType is the static type of a path-led leaf's left side, which in
// HAVING is a reduction or a SELECT-list column.
func leafType(owner *SelectStmt, e *Expr) SQLType {
	arg := SQLTypeUnknown
	if e.Path != nil {
		arg = e.Path.Type
	}
	if e.Agg != AggNone {
		return AggregateType(e.Agg, arg)
	}
	if e.Path == nil && owner != nil && e.Kind == ExprCompare && e.Column >= 0 && e.Column < len(owner.Columns) {
		return ResultColumnType(&owner.Columns[e.Column])
	}
	return arg
}

// singleColumnType is the type of a one-column subquery. A bare literal or
// parameter takes the type of the set operation's other branches, and is text
// when none has one.
func (b *literalBinder) singleColumnType(q *SelectStmt, base int) SQLType {
	if q == nil {
		return SQLTypeUnknown
	}
	base += q.ParamBase
	if q.Set == nil {
		t, literal := b.columnType(q, base)
		if literal && t == SQLTypeUnknown {
			return SQLTypeText
		}
		return t
	}
	t, known := b.setColumnType(q.Set.Root, base)
	switch {
	case !known:
		return SQLTypeUnknown
	case t == SQLTypeUnknown:
		return SQLTypeText
	}
	b.setLiterals(q.Set.Root, t, base)
	return t
}

// columnType is the type of q's only column, and whether that column is a
// bare literal or parameter.
func (b *literalBinder) columnType(q *SelectStmt, base int) (t SQLType, literal bool) {
	if len(q.Columns) != 1 {
		return SQLTypeUnknown, false
	}
	if e := q.Columns[0].Scalar; isUnknownLiteral(e) {
		return b.operandType(&e.Value, base), true
	}
	return ResultColumnType(&q.Columns[0]), false
}

// setColumnType resolves the only column of a set operation. It reports
// false when a branch's type is not known, and an unknown type when every
// branch is a bare literal.
func (b *literalBinder) setColumnType(e *SetExpr, base int) (t SQLType, known bool) {
	switch {
	case e == nil:
		return SQLTypeUnknown, true
	case e.Select != nil:
		if e.Select.Set != nil {
			return b.setColumnType(e.Select.Set.Root, base+e.Select.ParamBase)
		}
		t, literal := b.columnType(e.Select, base+e.Select.ParamBase)
		return t, literal || t != SQLTypeUnknown
	case e.Values != nil:
		t = valuesType(e.Values.Rows, 0)
		return t, t != SQLTypeUnknown
	case e.Table != nil:
		return SQLTypeUnknown, false
	}
	for _, kid := range [...]*SetExpr{e.Left, e.Right, e.Child} {
		k, ok := b.setColumnType(kid, base)
		if !ok {
			return SQLTypeUnknown, false
		}
		both := t != SQLTypeUnknown && k != SQLTypeUnknown
		if t = resolvedType(t, k); both && t == SQLTypeUnknown {
			return SQLTypeUnknown, false
		}
	}
	return t, true
}

// setLiterals gives t to the branches that are a bare literal or parameter.
func (b *literalBinder) setLiterals(e *SetExpr, t SQLType, base int) {
	if e == nil {
		return
	}
	if q := e.Select; q != nil {
		if q.Set != nil {
			b.setLiterals(q.Set.Root, t, base+q.ParamBase)
		} else if len(q.Columns) == 1 {
			b.literal(q.Columns[0].Scalar, t, base+q.ParamBase)
		}
	}
	b.setLiterals(e.Left, t, base)
	b.setLiterals(e.Right, t, base)
	b.setLiterals(e.Child, t, base)
}

func (b *literalBinder) scalar(e *ScalarExpr, base int) {
	if e == nil || b.err != nil {
		return
	}
	switch e.Kind {
	case ScalarSubquery:
		b.selectStmt(e.Subquery(), base)
		return
	case ScalarPredicate:
		b.predicate(nil, e.Predicate(), base)
		return
	}
	b.scalar(e.Left, base)
	b.scalar(e.Right, base)
	b.scalar(e.Else, base)
	for i := range e.Whens {
		b.predicate(nil, e.Whens[i].Predicate, base)
		b.scalar(e.Whens[i].Match, base)
		b.scalar(e.Whens[i].Result, base)
	}
	switch e.Kind {
	case ScalarBinary:
		left, right := b.scalarType(e.Left, base), b.scalarType(e.Right, base)
		switch e.Op {
		case ScalarAdd, ScalarSubtract, ScalarMultiply, ScalarDivide, ScalarModulo:
			if left.IsNumeric() && right == SQLTypeUnknown {
				b.literal(e.Right, left, base)
			} else if right.IsNumeric() && left == SQLTypeUnknown {
				b.literal(e.Left, right, base)
			}
		case ScalarNullIf, ScalarDistinct, ScalarNotDistinct:
			b.compareScalars(e.Left, "=", e.Right, base)
		case ScalarCoalesce, ScalarGreatest, ScalarLeast:
			if e.Op != ScalarCoalesce {
				b.refused(left, "<", right)
			}
			if left == SQLTypeUnknown {
				b.arms(e.Left, e.Op, right, base)
			} else if right == SQLTypeUnknown {
				b.arms(e.Right, e.Op, left, base)
			}
		}
	case ScalarCase:
		if e.Left != nil {
			for i := range e.Whens {
				b.compareScalars(e.Left, "=", e.Whens[i].Match, base)
			}
		}
		result := SQLTypeUnknown
		for i := range e.Whens {
			if t := b.scalarType(e.Whens[i].Result, base); result == SQLTypeUnknown {
				result = t
			}
		}
		if result == SQLTypeUnknown {
			result = b.scalarType(e.Else, base)
		}
		for i := range e.Whens {
			b.literal(e.Whens[i].Result, result, base)
		}
		b.literal(e.Else, result, base)
	}
}

// arms gives t to the unknown literals of a variadic call, which the parser
// nests as binary nodes of one operator.
func (b *literalBinder) arms(e *ScalarExpr, op ScalarOp, t SQLType, base int) {
	if e != nil && e.Kind == ScalarBinary && e.Op == op {
		b.arms(e.Left, op, t, base)
		b.arms(e.Right, op, t, base)
		return
	}
	b.literal(e, t, base)
}

func (b *literalBinder) compareScalars(l *ScalarExpr, op string, r *ScalarExpr, base int) {
	left, right := b.scalarType(l, base), b.scalarType(r, base)
	switch {
	case isNullLiteral(l) || isNullLiteral(r) || b.refused(left, op, right):
	case left == SQLTypeUnknown:
		b.literal(l, right, base)
	case right == SQLTypeUnknown:
		b.literal(r, left, base)
	case l.Kind == ScalarPath && r.Kind == ScalarPath:
		b.comparablePaths(left, op, right)
	default:
		b.comparable(left, op, right)
		var missing *UndefinedOperatorError
		if !errors.As(b.err, &missing) || !missing.Unpositioned {
			return
		}
		for _, side := range [...]*ScalarExpr{r, l} {
			if side.Kind == ScalarLiteral && side.Value.Kind == OperandParam {
				missing.Pos = side.Value.Pos
				missing.Unpositioned = false
				return
			}
		}
	}
}

func (b *literalBinder) compareOperand(left SQLType, op string, v *Operand, base int) {
	right := b.operandType(v, base)
	if v.Kind == OperandNull || b.refused(left, op, right) || left == SQLTypeUnknown {
		return
	}
	if right != SQLTypeUnknown {
		b.comparable(left, op, right)
		return
	}
	b.operand(v, left, base)
}

func (b *literalBinder) literal(e *ScalarExpr, t SQLType, base int) {
	if e != nil && e.Kind == ScalarLiteral {
		b.operand(&e.Value, t, base)
	}
}

// operand gives an unknown literal or parameter type t.
func (b *literalBinder) operand(v *Operand, t SQLType, base int) {
	if b.err != nil || t == SQLTypeUnknown || t == SQLTypeJSON || t == SQLTypeJSONB {
		return
	}
	switch v.Kind {
	case OperandString:
		typed, err := CoerceUnknown(t, v.Text, b.now)
		if err != nil {
			var input *InputError
			if errors.As(err, &input) {
				input.Pos = v.Pos
			}
			b.err = err
			return
		}
		b.clockBound = b.clockBound || typed.Text != v.Text && namesRelativeTime(t, v.Text)
		typed.Pos = v.Pos
		*v = typed
	case OperandParam:
		// A text use infers nothing, as a string argument is already text.
		if slot := base + v.Ordinal; t != SQLTypeText && slot >= 0 && slot < len(b.params) && b.params[slot] == SQLTypeUnknown {
			b.params[slot] = t
		}
	}
}

func (b *literalBinder) operandType(v *Operand, base int) SQLType {
	if v.Kind == OperandParam {
		if slot := base + v.Ordinal; slot >= 0 && slot < len(b.params) {
			return b.params[slot]
		}
		return SQLTypeUnknown
	}
	return OperandType(*v)
}

// scalarType is [ScalarType] with parameter and subquery types and the
// function results that operator resolution needs and ScalarType leaves
// unknown.
func (b *literalBinder) scalarType(e *ScalarExpr, base int) SQLType {
	if e == nil {
		return SQLTypeUnknown
	}
	switch e.Kind {
	case ScalarCast:
		if e.CastHint == ScalarCastHintOther {
			return SQLTypeUnknown
		}
	case ScalarLiteral:
		return b.operandType(&e.Value, base)
	case ScalarSubquery:
		return b.singleColumnType(e.Subquery(), base)
	case ScalarUnary:
		return NegateType(b.scalarType(e.Left, base))
	case ScalarCase:
		t := b.scalarType(e.Else, base)
		for i := range e.Whens {
			t = resolvedType(t, b.scalarType(e.Whens[i].Result, base))
		}
		return t
	case ScalarFunc:
		return b.funcType(e, base)
	case ScalarBinary:
		left, right := b.scalarType(e.Left, base), b.scalarType(e.Right, base)
		switch e.Op {
		case ScalarCoalesce, ScalarGreatest, ScalarLeast:
			return resolvedType(left, right)
		case ScalarNullIf:
			return left
		case ScalarAdd, ScalarSubtract, ScalarMultiply, ScalarDivide, ScalarModulo:
			offset := func(t SQLType) bool { return t == SQLTypeUnknown || t == SQLTypeInterval }
			switch {
			case left.IsNumeric() && right.IsNumeric():
				return ArithmeticType(left, right)
			case e.Op != ScalarAdd && e.Op != ScalarSubtract:
			case (left == SQLTypeTimestamp || left == SQLTypeTimestampTZ) && offset(right):
				return left
			case e.Op == ScalarAdd && (right == SQLTypeTimestamp || right == SQLTypeTimestampTZ) && offset(left):
				return right
			}
		}
	}
	return ScalarType(e)
}

// resolvedType is the type two arms of a CASE or COALESCE resolve to, where
// an arm of unknown type adopts the other's.
func resolvedType(a, b SQLType) SQLType {
	switch {
	case a == SQLTypeUnknown:
		return b
	case b == SQLTypeUnknown:
		return a
	}
	return CommonType(a, b)
}

// funcType is the result type of a built-in function, or unknown for a JSON,
// array, range or user-defined one.
func (b *literalBinder) funcType(e *ScalarExpr, base int) SQLType {
	arg := func(i int) SQLType {
		if i < len(e.Whens) {
			return b.scalarType(e.Whens[i].Result, base)
		}
		return SQLTypeUnknown
	}
	switch e.Value.Text {
	case "now", "current_timestamp", "transaction_timestamp", "statement_timestamp",
		"clock_timestamp", "to_timestamp", "make_timestamptz":
		return SQLTypeTimestampTZ
	case "make_timestamp", "localtimestamp":
		return SQLTypeTimestamp
	case "current_date":
		return SQLTypeDate
	case "current_time":
		return SQLTypeTimeTZ
	case "localtime":
		return SQLTypeTime
	case "date_trunc":
		if t := arg(1); t == SQLTypeTimestamp || t == SQLTypeTimestampTZ {
			return t
		}
		return SQLTypeTimestampTZ
	case "abs":
		if t := arg(0); t.IsNumeric() {
			return t
		}
	case "mod":
		if t := ArithmeticType(arg(0), arg(1)); t != SQLTypeUnknown {
			return t
		}
		return SQLTypeNumeric
	case "ceil", "ceiling", "exp", "floor", "ln", "log", "log10", "pow", "power", "round", "sign", "sqrt", "trunc":
		// Each has a numeric and a double precision form, and an integer
		// argument selects the second.
		if arg(0) == SQLTypeNumeric || arg(0) == SQLTypeUnknown || arg(1) == SQLTypeNumeric {
			return SQLTypeNumeric
		}
		return SQLTypeFloat8
	case "extract":
		return SQLTypeNumeric
	case "pi", "cosine_distance", "inner_product", "l1_distance", "l2_distance", "vector_norm",
		"similarity", "word_similarity":
		return SQLTypeFloat8
	case "array_length", "array_lower", "array_ndims", "array_upper", "ascii", "cardinality",
		"char_length", "character_length", "json_array_length", "jsonb_array_length", "length",
		"levenshtein", "levenshtein_less_equal", "octet_length", "regexp_count", "strpos", "vector_dims":
		return SQLTypeInt4
	case "currval", "lastval", "nextval", "setval":
		return SQLTypeInt8
	case "isempty", "lower_inf", "pg_input_is_valid", "pg_table_is_visible", "regexp_like",
		"starts_with", "upper_inf":
		return SQLTypeBool
	case "gen_random_uuid":
		return SQLTypeUUID
	}
	return ScalarType(e)
}

// comparable records the first comparison of two typed operands PostgreSQL
// has no operator for.
func (b *literalBinder) comparable(left SQLType, op string, right SQLType) {
	if !b.refused(left, op, right) && left != SQLTypeUnknown && right != SQLTypeUnknown && comparisonFamily(left) != comparisonFamily(right) {
		b.err = NewUnpositionedUndefinedComparisonOperatorError(left.String(), op, right.String())
	}
}

// comparablePaths checks two columns. Path domain validation, which knows the
// operator's position, reports columns stored as different JSON kinds.
func (b *literalBinder) comparablePaths(left SQLType, op string, right SQLType) {
	kind := func(t SQLType) SQLType {
		if t == SQLTypeBool || t.IsNumeric() {
			return comparisonFamily(t)
		}
		return SQLTypeText
	}
	if kind(left) == kind(right) {
		b.comparable(left, op, right)
	}
}

// refused reports whether the pass has failed, after recording a comparison
// whose stored spellings do not order or equate as PostgreSQL's values do:
// '1 day' equals '24:00:00', and a jsonb object equals one with its keys
// reordered. json has no comparison operators at all.
func (b *literalBinder) refused(left SQLType, op string, right SQLType) bool {
	if b.err != nil {
		return true
	}
	if left != SQLTypeUnknown && right != SQLTypeUnknown && comparisonFamily(left) != comparisonFamily(right) {
		return false // no such operator, which comparable reports
	}
	for _, t := range [...]SQLType{left, right} {
		why := ""
		switch {
		case t == SQLTypeJSON:
			b.err = NewUnpositionedUndefinedComparisonOperatorError(left.String(), op, right.String())
			return true
		case t == SQLTypeJSONB:
			why = "equal documents can be stored with different spellings; compare one field with ->> or test containment with @>"
		case t == SQLTypeInterval:
			why = "equal intervals such as '1 day' and '24:00:00' are stored with different spellings"
		case t == SQLTypeTimeTZ && op != "=" && op != "<>":
			why = "stored values do not sort by the instant they name"
		default:
			continue
		}
		b.err = NewFeatureNotSupportedError("", 0, "comparing "+t.String()+" values with "+op+" is not supported: "+why)
		return true
	}
	return false
}

func isNullLiteral(e *ScalarExpr) bool {
	return e != nil && e.Kind == ScalarLiteral && e.Value.Kind == OperandNull
}

// comparisonFamily groups the types PostgreSQL compares with one another.
func comparisonFamily(t SQLType) SQLType {
	switch t {
	case SQLTypeInt2, SQLTypeInt4, SQLTypeInt8, SQLTypeNumeric, SQLTypeFloat4, SQLTypeFloat8:
		return SQLTypeNumeric
	case SQLTypeDate, SQLTypeTimestamp, SQLTypeTimestampTZ:
		return SQLTypeTimestamp
	case SQLTypeTime, SQLTypeTimeTZ:
		return SQLTypeTime
	}
	return t
}
