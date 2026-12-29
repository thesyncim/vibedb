package sql

// ScalarExprKind identifies one node in a computed SQL scalar expression.
type ScalarExprKind uint8

const (
	ScalarPath ScalarExprKind = iota
	ScalarLiteral
	ScalarNull
	ScalarUnary
	ScalarBinary
	ScalarAggregate
	ScalarCast
	ScalarCase
	// ScalarScore is SQL's SCORE() full-text relevance function: the BM25
	// score of the row against the statement's single ==> query, or zero
	// when the row does not match. It is appended last so existing kind
	// numbering never shifts. The query package binds it after ==> slots
	// are numbered; a statement with no (or more than one) ==> predicate
	// fails at prepare with a positioned error, never a silent zero.
	ScalarScore
	// ScalarFunc is a built-in PostgreSQL scalar function call (LOWER, UPPER,
	// LENGTH, ABS, ROUND, NOW, GEN_RANDOM_UUID, JSONB_TYPEOF, etc.).
	ScalarFunc
	// ScalarPredicate evaluates a SQL three-valued boolean predicate (*Expr) as
	// a scalar value (true, false, or NULL for UNKNOWN). Its predicate is stored
	// in Whens[0].Predicate so ScalarExpr keeps its 136-byte footprint and
	// zero-alloc arena storage.
	ScalarPredicate
	// ScalarSubquery evaluates a scalar SELECT subquery (returning 0 or 1 row
	// and exactly 1 column) as a scalar expression. Its *SelectStmt is stored in
	// Whens[0].Predicate.Subquery so ScalarExpr keeps its 136-byte footprint and
	// all existing AST walkers and position shifters traverse it automatically.
	ScalarSubquery
)

// ScalarOp is an arithmetic, sign, concatenation, or conditional operation.
type ScalarOp uint8

const (
	ScalarAdd ScalarOp = iota
	ScalarSubtract
	ScalarMultiply
	ScalarDivide
	ScalarModulo
	ScalarConcat
	ScalarPositive
	ScalarNegative
	ScalarCoalesce
	ScalarGreatest
	ScalarLeast
	ScalarNullIf
	ScalarDistinct
	ScalarNotDistinct
	// ScalarVecCosineDist is pgvector's <=> cosine distance operator.
	ScalarVecCosineDist
	// ScalarVecL2Dist is pgvector's <-> Euclidean (L2) distance operator.
	ScalarVecL2Dist
	// ScalarVecInnerProduct is pgvector's <#> negative inner product operator.
	ScalarVecInnerProduct
	// ScalarOverlaps is PostgreSQL's && range/array overlaps operator.
	ScalarOverlaps
	// ScalarSubscript is PostgreSQL's 1-based array subscript operator expr[idx].
	ScalarSubscript
	// ScalarTSMatch is PostgreSQL's @@ tsvector/tsquery full-text match operator.
	ScalarTSMatch
	// ScalarShiftLeft and ScalarShiftRight are PostgreSQL's integer << and >> operators.
	ScalarShiftLeft
	ScalarShiftRight
	// ScalarBitAnd, ScalarBitOr, ScalarBitXor, and ScalarBitNot are PostgreSQL's
	// integer bitwise &, |, #, and ~ operators.
	ScalarBitAnd
	ScalarBitOr
	ScalarBitXor
	ScalarBitNot
)

// Conditional reports whether op selects among its operands. Variadic SQL
// conditional expressions are represented by balanced binary trees, retaining
// argument order and evaluating each argument at most once.
func (op ScalarOp) Conditional() bool { return op >= ScalarCoalesce && op <= ScalarNotDistinct }

// BitShift reports whether op is an integer bitwise shift (<< or >>).
func (op ScalarOp) BitShift() bool { return op == ScalarShiftLeft || op == ScalarShiftRight }

// Bitwise reports whether op is an integer bitwise operator (&, |, #, ~, <<, >>).
func (op ScalarOp) Bitwise() bool { return op >= ScalarShiftLeft && op <= ScalarBitNot }

// NullSafeComparison reports a total equality predicate: NULL compares equal
// to NULL and different from a live scalar value.
func (op ScalarOp) NullSafeComparison() bool { return op == ScalarDistinct || op == ScalarNotDistinct }

// VectorDistance reports whether op is a pgvector distance operator (<=>, <->, <#>).
func (op ScalarOp) VectorDistance() bool {
	return op >= ScalarVecCosineDist && op <= ScalarVecInnerProduct
}

// RangePredicate reports whether op is a PostgreSQL range/array boolean operator (&&).
func (op ScalarOp) RangePredicate() bool { return op == ScalarOverlaps }

// ScalarCastTarget is one closed, executable SQL conversion domain. JSON is
// deliberately the textual json type, not jsonb: the engine preserves exact
// number spellings, string escapes, object order, and duplicate keys and must
// not advertise jsonb normalization it did not perform.
type ScalarCastTarget uint8

const (
	ScalarCastText ScalarCastTarget = iota
	ScalarCastBoolean
	ScalarCastNumeric
	ScalarCastJSON
	ScalarCastArray
	ScalarCastVector
)

// ScalarCastHint distinguishes temporal values stored as text and preserves
// the PostgreSQL column label for integer constants stored as numbers.
type ScalarCastHint uint8

const (
	ScalarCastHintNone ScalarCastHint = iota
	ScalarCastHintInterval
	ScalarCastHintTimestamp
	ScalarCastHintTimestamptz
	ScalarCastHintInt2
	ScalarCastHintInt4
	ScalarCastHintInt8
	// ScalarCastHintFloat4 and ScalarCastHintFloat8 name a floating-point
	// numeric cast target (REAL, DOUBLE PRECISION, FLOAT). A numeric cast with
	// no hint targets NUMERIC.
	ScalarCastHintFloat4
	ScalarCastHintFloat8
	// ScalarCastHintOther marks a cast to a text-stored type that is not a
	// string type, such as DATE or UUID. Its result is described as text, but
	// it does not make a comparison with a typed column a text comparison.
	ScalarCastHintOther
	// ScalarCastHintBPChar marks a cast to CHAR(n)/CHARACTER(n)/BPCHAR(n),
	// whose trailing spaces are insignificant in comparisons and length(),
	// while octet_length() reports the blank-padded byte length.
	ScalarCastHintBPChar
	// ScalarCastHintQChar marks a cast to PostgreSQL's quoted 1-byte "char"
	// type (pg_catalog."char", OID 18), which interprets \NNN octal escapes.
	ScalarCastHintQChar
	// ScalarCastHintName marks a cast or typed constant for PostgreSQL's
	// internal NAME type (OID 19), which truncates to NAMEDATALEN-1 (63) bytes.
	ScalarCastHintName
	// ScalarCastHintJSONB marks a cast to JSONB (canonical sorted-key,
	// whitespace-free JSON), distinct from text-preserving JSON.
	ScalarCastHintJSONB
	// ScalarCastHintOID marks a cast to PostgreSQL's 32-bit unsigned OID type.
	ScalarCastHintOID
)

// IsTimestamp reports whether h tags a TIMESTAMP or TIMESTAMPTZ cast.
func (h ScalarCastHint) IsTimestamp() bool {
	return h == ScalarCastHintTimestamp || h == ScalarCastHintTimestamptz
}

// TimestampTypeKind maps a timestamp cast hint to TimestampTypeNoTZ or
// TimestampTypeWithTZ, returning TimestampTypeNone for non-timestamp hints.
func (h ScalarCastHint) TimestampTypeKind() TimestampTypeKind {
	switch h {
	case ScalarCastHintTimestamp:
		return TimestampTypeNoTZ
	case ScalarCastHintTimestamptz:
		return TimestampTypeWithTZ
	default:
		return TimestampTypeNone
	}
}

// ScalarExpr is a lossless, parser-owned scalar expression tree. Path and
// Aggregate nodes identify values the prepared query must materialize;
// Literal and Null are source-independent; Unary and Binary retain authored
// grouping through their exact child shape; Case retains ordered lazy arms.
type ScalarExpr struct {
	Kind           ScalarExprKind
	Op             ScalarOp
	FunctionalCast bool
	Path           *PathExpr
	Value          Operand
	Agg            AggKind
	Cast           ScalarCastTarget
	// TypedConstant marks PostgreSQL's type 'string' spelling. It is set only
	// on the ScalarCast introduced by that grammar production, allowing the
	// compiler to perform typinput once at prepare and the output-name resolver
	// to mirror PostgreSQL without confusing an ordinary CAST over a path.
	TypedConstant bool
	CastHint      ScalarCastHint
	// TypeMod holds an optional positive length modifier on a cast target
	// (e.g. n in ::char(n) / ::bpchar(n) / ::character(n)).
	TypeMod int32
	Left    *ScalarExpr
	Right   *ScalarExpr
	Pos     int
	// TargetPos is the source byte position of a CAST target. Keeping it
	// distinct from Pos lets unsupported target diagnostics point at the type
	// while runtime conversion failures point at the authored CAST.
	TargetPos int
	// For CASE, Left is the optional selector and each arm owns either
	// Predicate (searched) or Match (simple). Other kinds reuse Whens for
	// function arguments, aggregate ordering and predicate/subquery holders.
	Whens []ScalarWhen
	Else  *ScalarExpr
}

// Predicate returns the wrapped boolean predicate for a ScalarPredicate node,
// or nil for any other kind.
func (e *ScalarExpr) Predicate() *Expr {
	if e == nil || e.Kind != ScalarPredicate || len(e.Whens) == 0 {
		return nil
	}
	return e.Whens[0].Predicate
}

// Subquery returns the wrapped scalar SELECT subquery for a ScalarSubquery node,
// or nil for any other kind.
func (e *ScalarExpr) Subquery() *SelectStmt {
	if e == nil || e.Kind != ScalarSubquery || len(e.Whens) == 0 || e.Whens[0].Predicate == nil {
		return nil
	}
	return e.Whens[0].Predicate.Subquery
}

// ScalarWhen is one ordered CASE arm. Predicate retains SQL three-valued
// boolean structure for searched CASE; Match is a scalar compared with the
// selector for simple CASE. Result is evaluated only when that arm is chosen.
type ScalarWhen struct {
	Predicate *Expr
	Match     *ScalarExpr
	Result    *ScalarExpr
	Pos       int
}
