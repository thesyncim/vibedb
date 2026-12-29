package sql

import (
	"strconv"

	"github.com/thesyncim/vibeexpr/pginput"
)

type scalarTypeSpec struct {
	name            string
	target          ScalarCastTarget
	hint            ScalarCastHint
	castSupported   bool
	headKnown       bool
	headSupported   bool
	quotedSupported bool
}

var scalarTypeSpecs = [...]scalarTypeSpec{
	{"text", ScalarCastText, ScalarCastHintNone, true, true, true, true},
	{"varchar", ScalarCastText, ScalarCastHintNone, true, true, false, false},
	{"char", ScalarCastText, ScalarCastHintBPChar, true, true, true, false},
	{"character", ScalarCastText, ScalarCastHintBPChar, true, true, false, false},
	{"bpchar", ScalarCastText, ScalarCastHintBPChar, true, false, false, false},
	{"name", ScalarCastText, ScalarCastHintName, true, true, true, false},
	{"regconfig", ScalarCastText, ScalarCastHintOther, true, false, false, false},
	{"regclass", ScalarCastText, ScalarCastHintOther, true, false, false, false},
	{"uuid", ScalarCastText, ScalarCastHintOther, true, false, false, false},
	{"date", ScalarCastText, ScalarCastHintOther, true, true, true, false},
	{"time", ScalarCastText, ScalarCastHintOther, true, false, false, false},
	{"daterange", ScalarCastText, ScalarCastHintOther, true, false, false, false},
	{"tsvector", ScalarCastText, ScalarCastHintOther, true, false, false, false},
	{"tsquery", ScalarCastText, ScalarCastHintOther, true, false, false, false},
	{"interval", ScalarCastText, ScalarCastHintInterval, true, true, true, false},
	{"timestamp", ScalarCastText, ScalarCastHintTimestamp, true, true, true, false},
	{"timestamptz", ScalarCastText, ScalarCastHintTimestamptz, true, true, true, false},
	{"bool", ScalarCastBoolean, ScalarCastHintNone, true, true, true, true},
	{"boolean", ScalarCastBoolean, ScalarCastHintNone, true, true, true, false},
	{"numeric", ScalarCastNumeric, ScalarCastHintNone, true, true, false, false},
	{"decimal", ScalarCastNumeric, ScalarCastHintNone, true, true, false, false},
	{"oid", ScalarCastNumeric, ScalarCastHintOID, true, false, false, false},
	{"int", ScalarCastNumeric, ScalarCastHintInt4, true, true, true, false},
	{"int2", ScalarCastNumeric, ScalarCastHintInt2, true, true, true, true},
	{"int4", ScalarCastNumeric, ScalarCastHintInt4, true, true, true, true},
	{"int8", ScalarCastNumeric, ScalarCastHintInt8, true, true, true, true},
	{"smallint", ScalarCastNumeric, ScalarCastHintInt2, true, true, true, false},
	{"integer", ScalarCastNumeric, ScalarCastHintInt4, true, true, true, false},
	{"bigint", ScalarCastNumeric, ScalarCastHintInt8, true, true, true, false},
	{"float4", ScalarCastNumeric, ScalarCastHintFloat4, true, true, true, false},
	{"real", ScalarCastNumeric, ScalarCastHintFloat4, true, true, true, false},
	{"float", ScalarCastNumeric, ScalarCastHintFloat8, true, true, true, false},
	{"float8", ScalarCastNumeric, ScalarCastHintFloat8, true, true, true, false},
	{"double", ScalarCastNumeric, ScalarCastHintFloat8, true, false, false, false},
	{"json", ScalarCastJSON, ScalarCastHintNone, true, true, false, false},
	{"jsonb", ScalarCastJSON, ScalarCastHintJSONB, true, true, false, false},
	{"vector", ScalarCastVector, ScalarCastHintNone, true, false, false, false},
	{"sparsevec", ScalarCastVector, ScalarCastHintNone, true, false, false, false},
	{"pg_catalog", 0, ScalarCastHintNone, false, true, false, false},
}

var scalarTypeHash [128]uint8

func init() {
	for idx, spec := range scalarTypeSpecs {
		for i := foldHash(spec.name) & 127; ; i = (i + 1) & 127 {
			if scalarTypeHash[i] == 0 {
				scalarTypeHash[i] = uint8(idx + 1)
				break
			}
		}
	}
}

func lookupScalarTypeSpec(text string) (scalarTypeSpec, bool) {
	if len(text) < 3 || len(text) > 11 {
		return scalarTypeSpec{}, false
	}
	for i := foldHash(text) & 127; ; i = (i + 1) & 127 {
		idx := scalarTypeHash[i]
		if idx == 0 {
			return scalarTypeSpec{}, false
		}
		if spec := scalarTypeSpecs[idx-1]; equalFoldASCII(text, spec.name) {
			return spec, true
		}
	}
}

func scalarTypedStringHead(tok token) (ScalarCastTarget, bool, bool) {
	if tok.kind == tokQuotedIdent && !tok.esc {
		spec, ok := lookupScalarTypeSpec(tok.text)
		if !ok || tok.text != spec.name {
			return 0, false, false
		}
		if spec.quotedSupported {
			return spec.target, true, true
		}
		if tok.text == "boolean" {
			return 0, false, true
		}
		return 0, false, false
	}
	if tok.kind != tokIdent {
		return 0, false, false
	}
	spec, ok := lookupScalarTypeSpec(tok.text)
	if !ok || !spec.headKnown {
		return 0, false, false
	}
	if !spec.headSupported {
		return 0, false, true
	}
	return spec.target, true, true
}

// rejectUnsupportedTypedStringSuffix catches PostgreSQL typed-constant forms
// that begin with one of the fixed heads above but are outside the bounded
// grammar. The checks inspect a fixed-size suffix and run only after such a
// head, so an ordinary identifier/path never pays for speculative tokenization.
func (p *Parser) rejectUnsupportedTypedStringSuffix(head token) error {
	switch p.tok.kind {
	case tokLParen:
		return newFeatureNotSupportedError(
			p.lx.src, head.pos,
			"PostgreSQL typed-string constants with type modifiers are not supported; use unmodified BOOL, BOOLEAN, or TEXT",
		)
	case tokLBracket:
		// A field named bool may legitimately be subscripted. Refuse only the
		// fixed empty [] type suffix when a string literal follows it; otherwise
		// the ordinary path parser retains ownership.
		end := p.lx.pos
		if end >= len(p.lx.src) || p.lx.src[end] != ']' {
			return nil
		}
		end++
		limit := len(p.lx.src)
		if limit-end > 64 {
			limit = end + 64
		}
		for end < limit {
			switch p.lx.src[end] {
			case ' ', '\t', '\n', '\r', '\v', '\f':
				end++
			default:
				goto arraySuffix
			}
		}
	arraySuffix:
		if end == limit && end < len(p.lx.src) {
			return nil
		}
		if end < len(p.lx.src) && (p.lx.src[end] == '\'' ||
			(end+1 < len(p.lx.src) && (p.lx.src[end] == 'e' || p.lx.src[end] == 'E') &&
				p.lx.src[end+1] == '\'')) {
			return newFeatureNotSupportedError(
				p.lx.src, head.pos,
				"PostgreSQL array typed-string constants are not supported; use scalar BOOL, BOOLEAN, or TEXT",
			)
		}
		return nil
	case tokIdent:
		end := p.lx.pos
		if equalFoldASCII(p.tok.text, "e") && end < len(p.lx.src) && p.lx.src[end] == '\'' {
			return newFeatureNotSupportedError(
				p.lx.src, head.pos,
				"escape-string typed constants are not supported; use a standard quoted BOOL, BOOLEAN, or TEXT constant",
			)
		}
		if equalFoldASCII(p.tok.text, "u") && end+1 < len(p.lx.src) &&
			p.lx.src[end] == '&' && p.lx.src[end+1] == '\'' {
			return newFeatureNotSupportedError(
				p.lx.src, head.pos,
				"Unicode-escape typed constants are not supported; use a standard quoted BOOL, BOOLEAN, or TEXT constant",
			)
		}
	}
	return nil
}

func isPGCatalogTypedStringPath(head token, path *PathExpr) bool {
	if head.kind != tokIdent || !equalFoldASCII(head.text, "pg_catalog") ||
		path == nil || len(path.Segments) != 2 {
		return false
	}
	target := path.Segments[1]
	if target.IsIndex {
		return false
	}
	return equalFoldASCII(target.Key, "bool") ||
		equalFoldASCII(target.Key, "boolean") ||
		equalFoldASCII(target.Key, "text")
}

func (p *Parser) rejectQualifiedTypedStringPath(head token, path *PathExpr) error {
	if !isPGCatalogTypedStringPath(head, path) {
		return nil
	}
	if err := p.rejectUnsupportedTypedStringSuffix(head); err != nil {
		return err
	}
	if p.tok.kind != tokString {
		return nil
	}
	return newFeatureNotSupportedError(
		p.lx.src, head.pos,
		"qualified PostgreSQL typed-string constants are not supported; use unqualified BOOL, BOOLEAN, or TEXT",
	)
}

// consumeTypedHeadTimestampQualifier consumes an optional "WITH TIME ZONE" or
// "WITHOUT TIME ZONE" qualifier between a TIMESTAMP typed-constant head and its
// string literal, updating head.text to "timestamptz" when WITH TIME ZONE was
// specified so typedStringOperand and newTypedStringCast record
// ScalarCastHintTimestamptz.
func (p *Parser) consumeTypedHeadTimestampQualifier(head *token) {
	if head == nil || head.kind != tokIdent || !equalFoldASCII(head.text, "timestamp") {
		return
	}
	if p.tok.kind != tokIdent || !(equalFoldASCII(p.tok.text, "with") || equalFoldASCII(p.tok.text, "without")) {
		return
	}
	withTZ := equalFoldASCII(p.tok.text, "with")
	peek := p.lx
	t := peek.next()
	if t.kind != tokIdent || !equalFoldASCII(t.text, "time") {
		return
	}
	z := peek.next()
	if z.kind != tokIdent || !equalFoldASCII(z.text, "zone") {
		return
	}
	if peek.next().kind != tokString {
		return
	}
	p.advance()
	p.advance()
	p.advance()
	if withTZ {
		head.text = "timestamptz"
	}
}

// parseTypedStringAfterHead consumes the string token after an already
// consumed type head. Each token is lexed once, so large literals retain the
// parser's bounded cancellation behavior.
func (p *Parser) parseTypedStringAfterHead(
	head token, target ScalarCastTarget, supported bool,
) (
	Operand, error,
) {
	if p.tok.kind != tokString {
		if err := p.rejectUnsupportedTypedStringSuffix(head); err != nil {
			return Operand{}, err
		}
		return Operand{}, p.errHere("expected a string after the PostgreSQL type name")
	}
	value, err := p.typedStringOperand(head, p.tok, target, supported)
	if err != nil {
		return Operand{}, err
	}
	p.advance()
	return value, nil
}

func (p *Parser) typedStringOperand(
	head, literal token, target ScalarCastTarget, supported bool,
) (Operand, error) {
	if !supported {
		return Operand{}, newFeatureNotSupportedError(
			p.lx.src, head.pos,
			"this PostgreSQL typed-string constant is not supported",
		)
	}
	if target == ScalarCastNumeric {
		if spec, ok := lookupScalarTypeSpec(head.text); ok &&
			(spec.hint == ScalarCastHintFloat4 || spec.hint == ScalarCastHintFloat8) {
			return Operand{Kind: OperandString, Text: p.internToken(literal), Pos: literal.pos}, nil
		}
		return p.integerConstant(head, literal)
	}
	literalPos := literal.pos
	text := p.internToken(literal)
	if target == ScalarCastText {
		switch scalarCastHintOf(head.text) {
		case ScalarCastHintTimestamptz:
			if canonical, ok := CanonicalizeTimestamptzUTC(text); ok {
				text = canonical
			}
		case ScalarCastHintTimestamp:
			if canonical, ok := CanonicalizeTimestampNoTZ(text); ok {
				text = canonical
			}
		}
		return Operand{Kind: OperandString, Text: text, Pos: literalPos}, nil
	}
	value, ok := pginput.Boolean(text)
	if !ok {
		return Operand{}, newInvalidTextRepresentationError(
			p.lx.src, literalPos, "boolean",
			"invalid input syntax for type boolean: \""+text+"\"",
		)
	}
	return Operand{Kind: OperandBool, Bool: value, Pos: literalPos}, nil
}

// parseScalarTypecasts implements PostgreSQL's highest-precedence TYPECAST
// production. PostgreSQL 18.6 gram.y places TYPECAST above UMINUS and defines
// it as `a_expr TYPECAST Typename`, so casts chain left-to-right and bind before
// unary signs and every arithmetic operator. Keeping the wrappers in the
// parser-owned scalar arena adds no per-parse or execution allocation.
func (p *Parser) parseScalarTypecasts(left *ScalarExpr, ctx scalarExprContext) (*ScalarExpr, error) {
	for depth := 0; p.tok.kind == tokDoubleColon || p.tok.kind == tokLBracket; depth++ {
		if depth >= maxExprDepth {
			return nil, p.errHere("a scalar expression may nest at most 64 levels")
		}
		if p.tok.kind == tokLBracket {
			bracketPos := p.tok.pos
			p.advance() // '['
			idxExpr, err := p.parseScalarExpression(ctx)
			if err != nil {
				return nil, err
			}
			if err := p.expect(tokRBracket, "']' after array subscript"); err != nil {
				return nil, err
			}
			node := p.newScalar(ScalarBinary, bracketPos)
			node.Op, node.Left, node.Right = ScalarSubscript, left, idxExpr
			left = node
			continue
		}
		pos := p.tok.pos
		p.advance()
		node, err := p.finishScalarCast(left, pos, true)
		if err != nil {
			return nil, err
		}
		left = node
	}
	return left, nil
}

// validateTypedConstantCast mirrors PostgreSQL's explicit-cast graph for the
// bounded BOOL/TEXT/NUMERIC/JSON domains. CoerceViaIO admits an edge when the
// source or target is TEXT; identity edges are always valid. Every other edge
// lacks a pg_cast entry and is rejected during analysis, including inside a
// dead CASE arm. Crucially, this checks only the type graph: valid conversions
// such as TEXT 'bad'::BOOL remain lazy and are not evaluated here.
func (p *Parser) validateTypedConstantCast(
	left *ScalarExpr, target ScalarCastTarget, targetPos int,
) error {
	source, known := left.typedConstantCastType()
	if !known || source == target || source == ScalarCastText || target == ScalarCastText {
		return nil
	}
	return newCannotCoerceError(
		p.lx.src, targetPos, scalarCastTypeName(source), scalarCastTypeName(target),
	)
}

// typedConstantCastType follows a cast chain or a resolved CASE rooted in
// PostgreSQL's type 'string' production. A nested CASE is its own analysis
// scope, but its selected BOOL/TEXT domain is concrete to the expression that
// contains it. Ordinary expressions retain their existing lazy runtime
// behavior; the parser does not speculate about row values or types.
func (e *ScalarExpr) typedConstantCastType() (ScalarCastTarget, bool) {
	target, known, typed := e.caseResolution()
	return target, known && typed
}

func scalarCastTypeName(target ScalarCastTarget) string {
	switch target {
	case ScalarCastText:
		return "text"
	case ScalarCastBoolean:
		return "boolean"
	case ScalarCastNumeric:
		return "numeric"
	case ScalarCastJSON:
		return "json"
	case ScalarCastArray:
		return "array"
	case ScalarCastVector:
		return "vector"
	default:
		return "unknown"
	}
}

func (p *Parser) parseScalarCast(ctx scalarExprContext) (*ScalarExpr, error) {
	pos := p.tok.pos
	p.advance() // CAST
	if err := p.expect(tokLParen, "'(' after CAST"); err != nil {
		return nil, err
	}
	child, err := p.parseScalarExpression(ctx)
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword(kwAs, "AS in CAST"); err != nil {
		return nil, err
	}
	return p.finishScalarCast(child, pos, false)
}

// Both cast syntaxes share the target grammar. The postfix form also
// accepts PostgreSQL's quoted "char" and public vector types.
func (p *Parser) consumeCastQualifier(postfix bool) error {
	if p.tok.kind != tokIdent {
		if postfix && p.tok.kind == tokQuotedIdent && p.tok.text == "char" {
			return nil
		}
		msg := "CAST requires one supported unquoted target: TEXT, BOOLEAN, NUMERIC, DECIMAL, or JSON"
		if postfix {
			msg = ":: requires one supported unquoted target: TEXT, BOOLEAN, NUMERIC, DECIMAL, or JSON"
		}
		return newFeatureNotSupportedError(p.lx.src, p.tok.pos, msg)
	}
	if equalFoldASCII(p.tok.text, "pg_catalog") {
		peek := p.lx
		if peek.next().kind != tokDot {
			return nil
		}
		p.advance() // pg_catalog
		p.advance() // '.'
		if p.tok.kind != tokIdent {
			msg := "CAST requires one supported unquoted target after pg_catalog."
			if postfix {
				msg = "::pg_catalog. requires one supported unquoted target: TEXT, BOOLEAN, NUMERIC, DECIMAL, JSON, REGCLASS, OID, or NAME"
			}
			return newFeatureNotSupportedError(p.lx.src, p.tok.pos, msg)
		}
	} else if postfix && equalFoldASCII(p.tok.text, "public") {
		peek := p.lx
		if peek.next().kind == tokDot {
			name := peek.next()
			if name.kind == tokIdent && (equalFoldASCII(name.text, "vector") || equalFoldASCII(name.text, "sparsevec")) {
				p.advance() // public
				p.advance() // '.'
			}
		}
	}
	return nil
}

// finishScalarCast starts at the target after AS or ::. Only CAST(...)
// consumes a closing parenthesis here, since another :: may follow.
func (p *Parser) finishScalarCast(child *ScalarExpr, pos int, postfix bool) (*ScalarExpr, error) {
	if err := p.consumeCastQualifier(postfix); err != nil {
		return nil, err
	}
	name, targetPos, quoted := p.tok.text, p.tok.pos, p.tok.kind == tokQuotedIdent
	target, ok := scalarCastTargetOf(name)
	if !ok {
		label := "CAST"
		if postfix {
			label = "cast"
		}
		return nil, newFeatureNotSupportedError(p.lx.src, targetPos,
			label+" target "+name+" is not supported; use TEXT, BOOLEAN, NUMERIC, DECIMAL, or JSON")
	}
	withTZ := p.advanceCastTargetName()
	var typeMod int32
	if target == ScalarCastVector && p.tok.kind == tokLParen {
		p.advance()
		if p.tok.kind != tokNumber {
			if postfix {
				return nil, p.errHere("expected positive integer vector dimension in cast")
			}
			return nil, p.errHere("expected positive integer vector dimension in CAST")
		}
		if _, ok := parsePositiveSparseOrVectorDim(p.tok.text); !ok {
			return nil, p.errHere("VECTOR/SPARSEVEC dimension must be a positive integer between 1 and 1000000")
		}
		p.advance()
		if err := p.expect(tokRParen, "')' after VECTOR dimension"); err != nil {
			return nil, err
		}
	} else if target == ScalarCastText && castTargetHint(target, name) == ScalarCastHintBPChar && p.tok.kind == tokLParen {
		p.advance()
		if p.tok.kind != tokNumber {
			return nil, p.errHere("expected positive integer length modifier in cast")
		}
		n, ok := parsePositiveBoundedDim(p.tok.text, maxCharLength)
		if !ok {
			return nil, p.invalidTypeModifier(p.tok.pos, name, p.tok.text, maxCharLength)
		}
		typeMod = int32(n)
		p.advance()
		if err := p.expect(tokRParen, "')' after character length modifier"); err != nil {
			return nil, err
		}
	}
	if p.tok.kind == tokLBracket {
		bracketPos := p.tok.pos
		p.advance()
		if p.tok.kind != tokRBracket {
			msg := "CAST array bounds and modifiers are not supported; use [] for array casts"
			if postfix {
				msg = "cast array bounds and modifiers are not supported; use [] for array casts"
			}
			return nil, newFeatureNotSupportedError(p.lx.src, bracketPos, msg)
		}
		p.advance()
		target = ScalarCastArray
	}
	if postfix {
		if p.tok.kind == tokLParen || p.tok.kind == tokLBracket || p.tok.kind == tokDot {
			return nil, newFeatureNotSupportedError(p.lx.src, p.tok.pos,
				"cast type modifiers, multi-dimensional arrays, collations, and qualified targets are not supported")
		}
	} else {
		if p.tok.kind != tokRParen {
			return nil, newFeatureNotSupportedError(p.lx.src, p.tok.pos,
				"CAST type modifiers, multi-dimensional arrays, collations, and multi-word targets are not supported")
		}
		p.advance()
	}
	if err := p.validateTypedConstantCast(child, target, targetPos); err != nil {
		return nil, err
	}
	node := p.newScalar(ScalarCast, pos)
	node.Cast, node.Left, node.TargetPos = target, child, targetPos
	node.CastHint = castTargetHint(target, name)
	if quoted && name == "char" && target == ScalarCastText {
		node.CastHint = ScalarCastHintQChar
	}
	if target == ScalarCastArray && equalFoldASCII(name, "name") {
		node.CastHint = ScalarCastHintName
	}
	node.TypeMod = typeMod
	if withTZ && node.CastHint == ScalarCastHintTimestamp {
		node.CastHint = ScalarCastHintTimestamptz
	}
	return node, nil
}

// advanceCastTargetName consumes a recognized cast target name, including the
// SQL-standard multi-word spellings pg_dump emits: DOUBLE PRECISION,
// CHARACTER VARYING, and TIME/TIMESTAMP WITH[OUT] TIME ZONE. It reports true
// when "WITH TIME ZONE" was consumed so TIMESTAMP WITH TIME ZONE acquires
// ScalarCastHintTimestamptz.
func (p *Parser) advanceCastTargetName() bool {
	first := p.tok.text
	p.advance()
	next := func(word string) bool {
		if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, word) {
			p.advance()
			return true
		}
		return false
	}
	switch {
	case equalFoldASCII(first, "double"):
		next("precision")
	case equalFoldASCII(first, "character"):
		next("varying")
	case equalFoldASCII(first, "time"), equalFoldASCII(first, "timestamp"):
		if p.tok.kind != tokIdent || !(equalFoldASCII(p.tok.text, "with") || equalFoldASCII(p.tok.text, "without")) {
			return false
		}
		withTZ := equalFoldASCII(p.tok.text, "with")
		// Commit only when the full "WITH[OUT] TIME ZONE" tail is present, so
		// a following WITH that belongs to the statement is left alone.
		peek := p.lx
		if t := peek.next(); t.kind != tokIdent || !equalFoldASCII(t.text, "time") {
			return false
		}
		if z := peek.next(); z.kind != tokIdent || !equalFoldASCII(z.text, "zone") {
			return false
		}
		p.advance()
		p.advance()
		p.advance()
		return withTZ
	}
	return false
}

func scalarCastTargetOf(text string) (ScalarCastTarget, bool) {
	spec, ok := lookupScalarTypeSpec(text)
	if !ok || !spec.castSupported {
		return 0, false
	}
	return spec.target, true
}

func (p *Parser) newTypedStringCast(head token, target ScalarCastTarget, value Operand) *ScalarExpr {
	literal := p.newScalar(ScalarLiteral, value.Pos)
	literal.Value = value
	node := p.newScalar(ScalarCast, value.Pos)
	node.Cast, node.Left, node.TargetPos = target, literal, head.pos
	node.TypedConstant = true
	node.CastHint = castTargetHint(target, head.text)
	if node.CastHint == ScalarCastHintBPChar {
		node.TypeMod = 1
	}
	return node
}

func castTargetHint(target ScalarCastTarget, name string) ScalarCastHint {
	if target != ScalarCastText && target != ScalarCastNumeric && target != ScalarCastJSON {
		return ScalarCastHintNone
	}
	spec, ok := lookupScalarTypeSpec(name)
	if !ok || spec.target != target {
		return ScalarCastHintNone
	}
	return spec.hint
}

func scalarCastHintOf(text string) ScalarCastHint {
	spec, ok := lookupScalarTypeSpec(text)
	if !ok || spec.target != ScalarCastText {
		return ScalarCastHintNone
	}
	return spec.hint
}

func integerType(head string) (int, string, ScalarCastHint) {
	switch {
	case equalFoldASCII(head, "int2"), equalFoldASCII(head, "smallint"):
		return 16, "smallint", ScalarCastHintInt2
	case equalFoldASCII(head, "int8"), equalFoldASCII(head, "bigint"):
		return 64, "bigint", ScalarCastHintInt8
	default:
		return 32, "integer", ScalarCastHintInt4
	}
}

// integerConstant normalizes PostgreSQL integer input once, before planning.
func (p *Parser) integerConstant(head, literal token) (Operand, error) {
	bits, name, _ := integerType(head.text)
	var check func() error
	if p.cancel != nil {
		check = p.checkCancellation
	}
	n, err := pginput.Integer(literal.text, bits, check)
	switch err {
	case pginput.ErrIntegerSyntax:
		return Operand{}, newInvalidTextRepresentationError(p.lx.src, literal.pos, name, "invalid input syntax for type "+name+": \""+literal.text+"\"")
	case pginput.ErrIntegerRange:
		return Operand{}, &IntegerRangeError{parseErrorAt(p.lx.src, literal.pos, "value \""+literal.text+"\" is out of range for type "+name)}
	case nil:
	default:
		return Operand{}, err
	}
	var buf [20]byte
	return Operand{Kind: OperandNumber, Text: p.intern(strconv.AppendInt(buf[:0], n, 10)), Pos: literal.pos}, nil
}
