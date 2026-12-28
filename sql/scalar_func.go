package sql

import (
	"github.com/thesyncim/vibedb/internal/textscan"
)

// builtinScalarFuncName recognizes standard PostgreSQL scalar function names
// with zero allocations. A match is only parsed as a function call when
// immediately followed by '(', so bare field names like "length", "left",
// "right", "trim", or "lower" remain ordinary JSON paths.
func builtinScalarFuncName(tok token) (string, bool) {
	// LEFT and RIGHT are keywords in PostgreSQL's grammar, so pg_dump always
	// emits the functions as "left"(...) and "right"(...). A quoted name is
	// case-exact; only those two lower-case spellings name the built-ins.
	if tok.kind == tokQuotedIdent && (tok.text == "left" || tok.text == "right") {
		return tok.text, true
	}
	if tok.kind != tokIdent || len(tok.text) < 2 || len(tok.text) > 25 {
		return "", false
	}
	s := tok.text
	switch s[0] | 0x20 {
	case 'a':
		switch {
		case equalFoldASCII(s, "abs"):
			return "abs", true
		case equalFoldASCII(s, "array_dims"):
			return "array_dims", true
		case equalFoldASCII(s, "array_length"):
			return "array_length", true
		case equalFoldASCII(s, "array_lower"):
			return "array_lower", true
		case equalFoldASCII(s, "array_ndims"):
			return "array_ndims", true
		case equalFoldASCII(s, "array_to_string"):
			return "array_to_string", true
		case equalFoldASCII(s, "array_upper"):
			return "array_upper", true
		case equalFoldASCII(s, "ascii"):
			return "ascii", true
		}
	case 'b':
		if equalFoldASCII(s, "btrim") {
			return "btrim", true
		}
	case 'c':
		switch {
		case equalFoldASCII(s, "cardinality"):
			return "cardinality", true
		case equalFoldASCII(s, "ceil"):
			return "ceil", true
		case equalFoldASCII(s, "ceiling"):
			return "ceiling", true
		case equalFoldASCII(s, "char_length"):
			return "char_length", true
		case equalFoldASCII(s, "character_length"):
			return "character_length", true
		case equalFoldASCII(s, "chr"):
			return "chr", true
		case equalFoldASCII(s, "clock_timestamp"):
			return "clock_timestamp", true
		case equalFoldASCII(s, "col_description"):
			return "col_description", true
		case equalFoldASCII(s, "concat"):
			return "concat", true
		case equalFoldASCII(s, "concat_ws"):
			return "concat_ws", true
		case equalFoldASCII(s, "cosine_distance"):
			return "cosine_distance", true
		case equalFoldASCII(s, "current_catalog"):
			return "current_catalog", true
		case equalFoldASCII(s, "current_database"):
			return "current_database", true
		case equalFoldASCII(s, "current_date"):
			return "current_date", true
		case equalFoldASCII(s, "current_role"):
			return "current_role", true
		case equalFoldASCII(s, "current_schema"):
			return "current_schema", true
		case equalFoldASCII(s, "current_schemas"):
			return "current_schemas", true
		case equalFoldASCII(s, "current_time"):
			return "current_time", true
		case equalFoldASCII(s, "current_timestamp"):
			return "current_timestamp", true
		case equalFoldASCII(s, "current_user"):
			return "current_user", true
		case equalFoldASCII(s, "currval"):
			return "currval", true
		}
	case 'd':
		switch {
		case equalFoldASCII(s, "date_trunc"):
			return "date_trunc", true
		case equalFoldASCII(s, "daterange"):
			return "daterange", true
		case equalFoldASCII(s, "daterange_contains_date"):
			return "daterange_contains_date", true
		case equalFoldASCII(s, "daterange_contains_range"):
			return "daterange_contains_range", true
		case equalFoldASCII(s, "daterange_overlaps"):
			return "daterange_overlaps", true
		case equalFoldASCII(s, "dmetaphone"):
			return "dmetaphone", true
		case equalFoldASCII(s, "dmetaphone_alt"):
			return "dmetaphone_alt", true
		}
	case 'e':
		switch {
		case equalFoldASCII(s, "exp"):
			return "exp", true
		case equalFoldASCII(s, "extract"):
			return "extract", true
		}
	case 'f':
		switch {
		case equalFoldASCII(s, "floor"):
			return "floor", true
		case equalFoldASCII(s, "format_type"):
			return "format_type", true
		}
	case 'g':
		if equalFoldASCII(s, "graph_edges") {
			return "graph_edges", true
		}
		if equalFoldASCII(s, "graph_path") {
			return "graph_path", true
		}
		if equalFoldASCII(s, "graph_cost") {
			return "graph_cost", true
		}
		if equalFoldASCII(s, "graph_distance") {
			return "graph_distance", true
		}
		if equalFoldASCII(s, "graph_node_count") {
			return "graph_node_count", true
		}
		if equalFoldASCII(s, "graph_reachable") {
			return "graph_reachable", true
		}

		if equalFoldASCII(s, "gen_random_uuid") {
			return "gen_random_uuid", true
		}
	case 'i':
		switch {
		case equalFoldASCII(s, "initcap"):
			return "initcap", true
		case equalFoldASCII(s, "inner_product"):
			return "inner_product", true
		case equalFoldASCII(s, "isempty"):
			return "isempty", true
		}
	case 'j':
		switch {
		case equalFoldASCII(s, "json_typeof"):
			return "json_typeof", true
		case equalFoldASCII(s, "jsonb_typeof"):
			return "jsonb_typeof", true
		case equalFoldASCII(s, "json_array_length"):
			return "json_array_length", true
		case equalFoldASCII(s, "jsonb_array_length"):
			return "jsonb_array_length", true
		case equalFoldASCII(s, "json_build_object"):
			return "json_build_object", true
		case equalFoldASCII(s, "jsonb_build_object"):
			return "jsonb_build_object", true
		case equalFoldASCII(s, "json_build_array"):
			return "json_build_array", true
		case equalFoldASCII(s, "jsonb_build_array"):
			return "jsonb_build_array", true
		case equalFoldASCII(s, "json_extract_path"):
			return "json_extract_path", true
		case equalFoldASCII(s, "jsonb_extract_path"):
			return "jsonb_extract_path", true
		case equalFoldASCII(s, "json_extract_path_text"):
			return "json_extract_path_text", true
		case equalFoldASCII(s, "jsonb_extract_path_text"):
			return "jsonb_extract_path_text", true
		case equalFoldASCII(s, "json_strip_nulls"):
			return "json_strip_nulls", true
		case equalFoldASCII(s, "jsonb_strip_nulls"):
			return "jsonb_strip_nulls", true
		case equalFoldASCII(s, "jsonb_pretty"):
			return "jsonb_pretty", true
		case equalFoldASCII(s, "jsonb_set"):
			return "jsonb_set", true
		case equalFoldASCII(s, "json_set"):
			return "json_set", true
		}
	case 'l':
		switch {
		case equalFoldASCII(s, "l1_distance"):
			return "l1_distance", true
		case equalFoldASCII(s, "l2_distance"):
			return "l2_distance", true
		case equalFoldASCII(s, "lastval"):
			return "lastval", true
		case equalFoldASCII(s, "left"):
			return "left", true
		case equalFoldASCII(s, "length"):
			return "length", true
		case equalFoldASCII(s, "localtime"):
			return "localtime", true
		case equalFoldASCII(s, "localtimestamp"):
			return "localtimestamp", true
		case equalFoldASCII(s, "levenshtein"):
			return "levenshtein", true
		case equalFoldASCII(s, "levenshtein_less_equal"):
			return "levenshtein_less_equal", true
		case equalFoldASCII(s, "ln"):
			return "ln", true
		case equalFoldASCII(s, "log"):
			return "log", true
		case equalFoldASCII(s, "log10"):
			return "log10", true
		case equalFoldASCII(s, "lower"):
			return "lower", true
		case equalFoldASCII(s, "lower_inf"):
			return "lower_inf", true
		case equalFoldASCII(s, "lpad"):
			return "lpad", true
		case equalFoldASCII(s, "ltrim"):
			return "ltrim", true
		}
	case 'm':
		switch {
		case equalFoldASCII(s, "md5"):
			return "md5", true
		case equalFoldASCII(s, "mod"):
			return "mod", true
		}
	case 'n':
		switch {
		case equalFoldASCII(s, "nextval"):
			return "nextval", true
		case equalFoldASCII(s, "now"):
			return "now", true
		}
	case 'o':
		switch {
		case equalFoldASCII(s, "obj_description"):
			return "obj_description", true
		case equalFoldASCII(s, "octet_length"):
			return "octet_length", true
		}
	case 'p':
		switch {
		case equalFoldASCII(s, "pg_get_constraintdef"):
			return "pg_get_constraintdef", true
		case equalFoldASCII(s, "pg_get_expr"):
			return "pg_get_expr", true
		case equalFoldASCII(s, "pg_get_indexdef"):
			return "pg_get_indexdef", true
		case equalFoldASCII(s, "pg_get_serial_sequence"):
			return "pg_get_serial_sequence", true
		case equalFoldASCII(s, "pg_input_is_valid"):
			return "pg_input_is_valid", true
		case equalFoldASCII(s, "pg_table_is_visible"):
			return "pg_table_is_visible", true
		case equalFoldASCII(s, "pi"):
			return "pi", true
		case equalFoldASCII(s, "position"):
			return "position", true
		case equalFoldASCII(s, "pow"):
			return "pow", true
		case equalFoldASCII(s, "power"):
			return "power", true
		}
	case 'r':
		switch {
		case equalFoldASCII(s, "regexp_count"):
			return "regexp_count", true
		case equalFoldASCII(s, "regexp_like"):
			return "regexp_like", true
		case equalFoldASCII(s, "regexp_replace"):
			return "regexp_replace", true
		case equalFoldASCII(s, "regexp_substr"):
			return "regexp_substr", true
		case equalFoldASCII(s, "repeat"):
			return "repeat", true
		case equalFoldASCII(s, "replace"):
			return "replace", true
		case equalFoldASCII(s, "reverse"):
			return "reverse", true
		case equalFoldASCII(s, "right"):
			return "right", true
		case equalFoldASCII(s, "round"):
			return "round", true
		case equalFoldASCII(s, "rpad"):
			return "rpad", true
		case equalFoldASCII(s, "rtrim"):
			return "rtrim", true
		}
	case 's':
		switch {
		case equalFoldASCII(s, "similar_to_escape"):
			return "similar_to_escape", true
		case equalFoldASCII(s, "session_user"):
			return "session_user", true
		case equalFoldASCII(s, "set_config"):
			return "set_config", true
		case equalFoldASCII(s, "setval"):
			return "setval", true
		case equalFoldASCII(s, "show_trgm"):
			return "show_trgm", true
		case equalFoldASCII(s, "sign"):
			return "sign", true
		case equalFoldASCII(s, "similarity"):
			return "similarity", true
		case equalFoldASCII(s, "soundex"):
			return "soundex", true
		case equalFoldASCII(s, "split_part"):
			return "split_part", true
		case equalFoldASCII(s, "sqrt"):
			return "sqrt", true
		case equalFoldASCII(s, "starts_with"):
			return "starts_with", true
		case equalFoldASCII(s, "statement_timestamp"):
			return "statement_timestamp", true
		case equalFoldASCII(s, "string_to_array"):
			return "string_to_array", true
		case equalFoldASCII(s, "strpos"):
			return "strpos", true
		case equalFoldASCII(s, "substr"):
			return "substr", true
		case equalFoldASCII(s, "substring"):
			return "substring", true
		}
	case 't':
		switch {
		case equalFoldASCII(s, "to_char"):
			return "to_char", true
		case equalFoldASCII(s, "to_json"):
			return "to_json", true
		case equalFoldASCII(s, "to_jsonb"):
			return "to_jsonb", true
		case equalFoldASCII(s, "to_timestamp"):
			return "to_timestamp", true
		case equalFoldASCII(s, "transaction_timestamp"):
			return "transaction_timestamp", true
		case equalFoldASCII(s, "translate"):
			return "translate", true
		case equalFoldASCII(s, "trim"):
			return "trim", true
		case equalFoldASCII(s, "trunc"):
			return "trunc", true
		}
	case 'u':
		switch {
		case equalFoldASCII(s, "unaccent"):
			return "unaccent", true
		case equalFoldASCII(s, "upper"):
			return "upper", true
		case equalFoldASCII(s, "upper_inf"):
			return "upper_inf", true
		}
	case 'v':
		switch {
		case equalFoldASCII(s, "vector_dims"):
			return "vector_dims", true
		case equalFoldASCII(s, "vector_norm"):
			return "vector_norm", true
		case equalFoldASCII(s, "version"):
			return "version", true
		}
	case 'w':
		if equalFoldASCII(s, "word_similarity") {
			return "word_similarity", true
		}
	}
	return extScalarFuncName(s)
}

// isNiladicBuiltinScalarFunc reports whether name is one of PostgreSQL's
// SQL-standard value functions (gram.y's SQLValueFunction productions), which
// are reserved keywords written without parentheses: SELECT current_date,
// WHERE owner = session_user. current_schema is both a value function and an
// ordinary function, so current_schema() stays valid too.
func isNiladicBuiltinScalarFunc(name string) bool {
	switch name {
	case "current_date", "current_time", "current_timestamp", "localtime", "localtimestamp",
		"current_role", "current_user", "session_user", "current_catalog", "current_schema":
		return true
	default:
		return false
	}
}

// sqlValueFuncParens classifies what may follow a SQL value function keyword.
// CURRENT_TIME, CURRENT_TIMESTAMP, LOCALTIME and LOCALTIMESTAMP take an
// optional "(precision)" integer constant; the other keywords take no
// parentheses at all, exactly as PostgreSQL's grammar has them.
type sqlValueFuncParens uint8

const (
	sqlValueFuncNotKeyword sqlValueFuncParens = iota
	sqlValueFuncNoParens
	sqlValueFuncPrecision
)

func sqlValueFuncParenRule(name string) sqlValueFuncParens {
	switch name {
	case "current_time", "current_timestamp", "localtime", "localtimestamp":
		return sqlValueFuncPrecision
	case "current_date", "current_role", "current_user", "session_user", "current_catalog":
		return sqlValueFuncNoParens
	default:
		return sqlValueFuncNotKeyword
	}
}

// atBuiltinScalarFuncCall peeks ahead without mutating parser state to report
// whether the current token begins a built-in scalar function call (either
// name(...) or a bare niladic session function like current_user).
func (p *Parser) atBuiltinScalarFuncCall() bool {
	fnName, ok := p.resolveScalarFuncName(p.tok)
	if !ok {
		return false
	}
	peek := p.lx
	next := peek.next()
	if next.kind == tokLParen {
		return true
	}
	return isNiladicBuiltinScalarFunc(fnName) && next.kind != tokDot && next.kind != tokLBracket
}

// atPGCatalogScalarFunc peeks ahead without mutating parser state to report
// whether the current token begins a pg_catalog.<builtin>(...) or
// public.<func>(...) call.
func (p *Parser) atPGCatalogScalarFunc() bool {
	isPGCatalog := p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "pg_catalog")
	isPublic := isPublicSchemaToken(p.tok)
	if !isPGCatalog && !isPublic {
		return false
	}
	peek := p.lx
	dot := peek.next()
	if dot.kind != tokDot {
		return false
	}
	fnTok := peek.next()
	if isPGCatalog {
		if _, ok := builtinScalarFuncName(fnTok); !ok {
			return false
		}
	} else {
		if _, ok := p.lookupScalarFuncName(fnTok); !ok {
			return false
		}
	}
	return peek.next().kind == tokLParen
}

// tryPGCatalogScalarFunc recognizes a pg_catalog.<builtin>(...) or
// public.<func>(...) call after the caller has already consumed head and
// positioned p.tok on '.'. When matched, it consumes the qualified call and
// returns ok == true.
func (p *Parser) tryPGCatalogScalarFunc(head token, ctx scalarExprContext) (*ScalarExpr, bool, error) {
	if p.tok.kind != tokDot {
		return nil, false, nil
	}
	isPGCatalog := head.kind == tokIdent && equalFoldASCII(head.text, "pg_catalog")
	isPublic := isPublicSchemaToken(head)
	if !isPGCatalog && !isPublic {
		return nil, false, nil
	}
	peek := p.lx
	fnTok := peek.next()
	var fnName string
	var ok bool
	if isPGCatalog {
		fnName, ok = builtinScalarFuncName(fnTok)
	} else {
		fnName, ok = p.lookupScalarFuncName(fnTok)
	}
	if !ok || peek.next().kind != tokLParen {
		return nil, false, nil
	}
	p.advance() // '.'
	node, err := p.parseBuiltinScalarFunc(fnName, ctx)
	if err != nil {
		return nil, true, err
	}
	node.Pos = head.pos
	return node, true, nil
}

func (p *Parser) parseBuiltinScalarFunc(name string, ctx scalarExprContext) (*ScalarExpr, error) {
	head := p.tok
	p.advance()
	if p.tok.kind != tokLParen {
		if isNiladicBuiltinScalarFunc(name) && p.tok.kind != tokDot && p.tok.kind != tokLBracket {
			node := p.newScalar(ScalarFunc, head.pos)
			node.Value = Operand{Kind: OperandString, Text: name, Pos: head.pos}
			return node, nil
		}
		path, err := p.continuePath(head, ctx == scalarSelect)
		if err != nil {
			return nil, err
		}
		node := p.newScalar(ScalarPath, head.pos)
		node.Path = path
		return node, nil
	}
	switch sqlValueFuncParenRule(name) {
	case sqlValueFuncNoParens:
		return nil, p.errHere(`syntax error at or near "("`)
	case sqlValueFuncPrecision:
		return p.parseSQLValueFuncPrecision(name, head)
	}
	p.advance() // '('
	// Nested calls share a stack of pointers. Copy each finished argument
	// list into the parser arena before restoring the parent frame.
	state := p.scalarState()
	if name == "position" {
		if p.tok.kind == tokRParen {
			return nil, p.errHere("POSITION requires arguments: POSITION(substring IN string)")
		}
		sub, err := p.parseScalarExpression(ctx)
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword(kwIn, "IN in POSITION"); err != nil {
			return nil, err
		}
		haystack, err := p.parseScalarExpression(ctx)
		if err != nil {
			return nil, err
		}
		if err := p.expect(tokRParen, "')' after function arguments"); err != nil {
			return nil, err
		}
		node := p.newScalar(ScalarFunc, head.pos)
		node.Value = Operand{Kind: OperandString, Text: "strpos", Pos: head.pos}
		node.Whens = state.whenRuns.allocDirty(2)
		node.Whens[0] = ScalarWhen{Result: haystack, Pos: haystack.Pos}
		node.Whens[1] = ScalarWhen{Result: sub, Pos: sub.Pos}
		return node, nil
	}
	start := len(state.arguments)
	defer func() {
		clear(state.arguments[start:])
		state.arguments = state.arguments[:start]
	}()
	if p.tok.kind != tokRParen {
		for {
			if len(state.arguments)-start == 1024 {
				return nil, p.errHere("a scalar function accepts at most 1024 arguments")
			}
			// Support PostgreSQL EXTRACT(field FROM expr) syntax.
			if name == "md5" && len(state.arguments) == start {
				if arg, ok, err := p.tryParseMD5ByteaArg(); err != nil {
					return nil, err
				} else if ok {
					state.arguments = append(state.arguments, arg)
					break
				}
			}
			if name == "extract" && len(state.arguments) == start && p.tok.kind == tokIdent {
				fieldTok := p.tok
				p.advance()
				if p.atKeyword(kwFrom) {
					p.advance()
					lit := p.newScalar(ScalarLiteral, fieldTok.pos)
					lit.Value = Operand{Kind: OperandString, Text: fieldTok.text, Pos: fieldTok.pos}
					state.arguments = append(state.arguments, lit)
					arg, err := p.parseScalarExpression(ctx)
					if err != nil {
						return nil, err
					}
					state.arguments = append(state.arguments, arg)
					break
				}
				path, err := p.continuePath(fieldTok, ctx == scalarSelect)
				if err != nil {
					return nil, err
				}
				arg := p.newScalar(ScalarPath, fieldTok.pos)
				arg.Path = path
				state.arguments = append(state.arguments, arg)
			} else {
				arg, err := p.parseScalarExpression(ctx)
				if err != nil {
					return nil, err
				}
				state.arguments = append(state.arguments, arg)
			}
			// Support SQL-standard SUBSTRING(str FROM start [FOR length]) and
			// SUBSTRING(str FOR length) syntax.
			if name == "substring" && len(state.arguments) == start+1 {
				if p.acceptKeyword(kwFrom) {
					startExpr, err := p.parseScalarExpression(ctx)
					if err != nil {
						return nil, err
					}
					state.arguments = append(state.arguments, startExpr)
					if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "FOR") {
						p.advance()
						forExpr, err := p.parseScalarExpression(ctx)
						if err != nil {
							return nil, err
						}
						state.arguments = append(state.arguments, forExpr)
					}
					break
				}
				if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "FOR") {
					p.advance()
					one := p.newScalar(ScalarLiteral, p.tok.pos)
					one.Value = Operand{Kind: OperandNumber, Text: "1", Pos: p.tok.pos}
					state.arguments = append(state.arguments, one)
					forExpr, err := p.parseScalarExpression(ctx)
					if err != nil {
						return nil, err
					}
					state.arguments = append(state.arguments, forExpr)
					break
				}
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
	}
	if err := p.expect(tokRParen, "')' after function arguments"); err != nil {
		return nil, err
	}
	node := p.newScalar(ScalarFunc, head.pos)
	node.Value = Operand{Kind: OperandString, Text: name, Pos: head.pos}
	args := state.arguments[start:]
	if name == "pg_input_is_valid" && len(args) != 2 {
		return nil, p.errAt(head.pos, "pg_input_is_valid requires 2 arguments")
	}
	node.Whens = state.whenRuns.allocDirty(len(args))
	for i, arg := range args {
		node.Whens[i] = ScalarWhen{Result: arg, Pos: arg.Pos}
	}
	return node, nil
}

// parseSQLValueFuncPrecision parses the "(n)" precision of CURRENT_TIME,
// CURRENT_TIMESTAMP, LOCALTIME or LOCALTIMESTAMP. PostgreSQL's grammar takes an
// integer constant only; the value is range-checked at evaluation, where
// PostgreSQL also checks it.
func (p *Parser) parseSQLValueFuncPrecision(name string, head token) (*ScalarExpr, error) {
	p.advance() // '('
	if p.tok.kind != tokNumber || !isDecimalDigits(p.tok.text) {
		return nil, p.errHere("expected an integer precision after " + name + "(")
	}
	lit := p.newScalar(ScalarLiteral, p.tok.pos)
	lit.Value = Operand{Kind: OperandNumber, Text: p.tok.text, Pos: p.tok.pos}
	p.advance()
	if err := p.expect(tokRParen, "')' after the precision"); err != nil {
		return nil, err
	}
	node := p.newScalar(ScalarFunc, head.pos)
	node.Value = Operand{Kind: OperandString, Text: name, Pos: head.pos}
	node.Whens = p.scalarState().whenRuns.allocDirty(1)
	node.Whens[0] = ScalarWhen{Result: lit, Pos: lit.Pos}
	return node, nil
}

// tryParseMD5ByteaArg accepts md5('<literal>'::bytea) and
// md5(CAST('<literal>' AS bytea)) by decoding the PostgreSQL bytea literal
// directly to raw bytes for md5(). All other ::bytea casts remain rejected
// outside md5() until full bytea expression typing is wired through query/.
func (p *Parser) tryParseMD5ByteaArg() (*ScalarExpr, bool, error) {
	if p.tok.kind != tokString {
		return nil, false, nil
	}
	saveTok, saveLx := p.tok, p.lx
	lit := p.tok
	peek := p.lx
	t1 := peek.next()
	if t1.kind != tokDoubleColon {
		return nil, false, nil
	}
	t2 := peek.next()
	if t2.kind == tokIdent && equalFoldASCII(t2.text, "pg_catalog") {
		if peek.next().kind != tokDot {
			return nil, false, nil
		}
		t2 = peek.next()
	}
	if t2.kind != tokIdent || !equalFoldASCII(t2.text, "bytea") {
		return nil, false, nil
	}
	t3 := peek.next()
	if t3.kind != tokRParen {
		p.tok, p.lx = saveTok, saveLx
		return nil, false, nil
	}
	raw := p.internToken(lit)
	decoded, ok := decodePGByteaLiteral(raw)
	if !ok {
		return nil, false, newInvalidTextRepresentationError(
			p.lx.src, lit.pos, "bytea",
			"invalid input syntax for type bytea",
		)
	}
	// Advance past literal, ::, [pg_catalog.], bytea.
	p.advance() // literal
	p.advance() // ::
	if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "pg_catalog") {
		p.advance()
		p.advance()
	}
	p.advance() // bytea
	node := p.newScalar(ScalarLiteral, lit.pos)
	node.Value = Operand{Kind: OperandString, Text: decoded, Pos: lit.pos}
	return node, true, nil
}

// decodePGByteaLiteral decodes PostgreSQL hex (\x...) or escape-format bytea
// literal text to raw bytes, matching PG byteain semantics.
func decodePGByteaLiteral(s string) (string, bool) {
	if len(s) >= 2 && s[0] == '\\' && s[1] == 'x' {
		src := s[2:]
		buf := make([]byte, 0, len(src)/2)
		for i := 0; i < len(src); {
			c := src[i]
			if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
				i++
				continue
			}
			hi := textscan.HexDigit(c)
			if hi > 15 || i+1 >= len(src) {
				return "", false
			}
			lo := textscan.HexDigit(src[i+1])
			if lo > 15 {
				return "", false
			}
			buf = append(buf, (hi<<4)|lo)
			i += 2
		}
		return string(buf), true
	}
	var buf []byte
	for i := 0; i < len(s); {
		if s[i] != '\\' {
			if buf != nil {
				buf = append(buf, s[i])
			}
			i++
			continue
		}
		if buf == nil {
			buf = make([]byte, i, len(s))
			copy(buf, s[:i])
		}
		i++
		if i >= len(s) {
			return "", false
		}
		if s[i] == '\\' {
			buf = append(buf, '\\')
			i++
			continue
		}
		if len(s)-i < 3 || s[i]-'0' > 3 || s[i+1]-'0' > 7 || s[i+2]-'0' > 7 {
			return "", false
		}
		b := (s[i]-'0')<<6 | (s[i+1]-'0')<<3 | (s[i+2] - '0')
		buf = append(buf, b)
		i += 3
	}
	if buf == nil {
		return s, true
	}
	return string(buf), true
}

func isDecimalDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
