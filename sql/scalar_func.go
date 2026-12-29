package sql

import (
	"github.com/thesyncim/vibekit/textscan"
)

// builtinScalarFuncName recognizes standard PostgreSQL scalar function names
// with zero allocations. A match is only parsed as a function call when
// immediately followed by '(', so bare field names like "length", "left",
// "right", "trim", or "lower" remain ordinary JSON paths.
var scalarFuncNames = [...]string{
	"abs", "acosd", "acosh", "array_dims", "array_length", "array_lower", "array_ndims",
	"array_to_string", "array_upper", "ascii", "asind", "asinh", "atan2d", "atand", "atanh",
	"btrim", "cardinality",
	"ceil", "ceiling", "char_length", "character_length", "chr",
	"citext_cmp", "citext_eq", "citext_hash", "citext_ne", "clock_timestamp",
	"col_description", "colbert_maxsim", "concat", "concat_ws", "cosd", "cosh", "cosine_distance",
	"crypt", "current_catalog", "current_database", "current_date", "current_role",
	"current_schema", "current_schemas", "current_setting", "current_time", "current_timestamp", "current_user",
	"currval", "date_trunc", "daterange", "daterange_contains_date", "daterange_contains_range",
	"daterange_overlaps", "digest", "dmetaphone", "dmetaphone_alt", "erf", "erfc", "exp",
	"extract", "floor", "format_type", "gamma", "gen_random_bytes", "gen_random_uuid",
	"gen_salt", "gcd", "graph_cost", "graph_distance", "graph_edges", "graph_node_count",
	"graph_path", "graph_reachable", "hmac", "immutable_unaccent", "initcap",
	"inner_product", "isempty", "json_array_length", "json_build_array", "json_build_object",
	"json_extract_path", "json_extract_path_text", "json_set", "json_strip_nulls", "json_typeof",
	"jsonb_array_length", "jsonb_build_array", "jsonb_build_object", "jsonb_extract_path", "jsonb_extract_path_text",
	"jsonb_pretty", "jsonb_set", "jsonb_strip_nulls", "jsonb_typeof", "l1_distance",
	"l2_distance", "lastval", "lcm", "left", "length", "levenshtein",
	"levenshtein_less_equal", "lgamma", "ln", "localtime", "localtimestamp", "log",
	"log10", "lower", "lower_inf", "lpad", "ltrim",
	"md5", "mod", "nextval", "now", "obj_description",
	"octet_length", "parse_ident", "pg_get_constraintdef", "pg_get_expr", "pg_get_indexdef", "pg_get_serial_sequence",
	"pg_input_is_valid", "pg_stat_statements_reset", "pg_table_is_visible", "phraseto_tsquery", "pi",
	"plainto_tsquery", "position", "pow", "power", "random", "regexp_count",
	"regexp_like", "regexp_replace", "regexp_substr", "repeat", "replace",
	"reverse", "right", "round", "rpad", "rrf_score",
	"rtrim", "session_user", "set_config", "setval", "setweight",
	"show_trgm", "sign", "similar_to_escape", "similarity", "sind", "sinh", "soundex",
	"split_part", "sqrt", "starts_with", "statement_timestamp", "string_to_array",
	"strip", "strpos", "substr", "substring", "tand", "tanh", "to_char",
	"to_json", "to_jsonb", "to_timestamp", "to_tsquery", "to_tsvector",
	"transaction_timestamp", "translate", "trim", "trunc", "ts_headline",
	"ts_rank", "ts_rank_cd", "tsvector_to_array", "unaccent", "upper",
	"upper_inf", "uuid_generate_v4", "uuid_generate_v5", "uuid_nil", "uuid_ns_dns",
	"uuid_ns_oid", "uuid_ns_url", "uuid_ns_x500", "vector_dims", "vector_norm",
	"version", "websearch_to_tsquery", "word_similarity",
}

var scalarFuncHash [512]uint8

func init() {
	for idx, name := range scalarFuncNames {
		for i := foldHash(name) & 511; ; i = (i + 1) & 511 {
			if scalarFuncHash[i] == 0 {
				scalarFuncHash[i] = uint8(idx + 1)
				break
			}
		}
	}
}

func builtinScalarFuncName(tok token) (string, bool) {
	// LEFT and RIGHT are keywords in PostgreSQL's grammar, so pg_dump always
	// emits the functions as "left"(...) and "right"(...). A quoted name is
	// case-exact; only those two lower-case spellings name the built-ins.
	if tok.kind == tokQuotedIdent && (tok.text == "left" || tok.text == "right") {
		return tok.text, true
	}
	if tok.kind != tokIdent || len(tok.text) < 2 || len(tok.text) > 24 {
		return "", false
	}
	s := tok.text
	for i := foldHash(s) & 511; ; i = (i + 1) & 511 {
		idx := scalarFuncHash[i]
		if idx == 0 {
			return "", false
		}
		name := scalarFuncNames[idx-1]
		if equalFoldASCII(s, name) {
			return name, true
		}
	}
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
	// Support SQL-standard TRIM([BOTH|LEADING|TRAILING] [chars] FROM str).
	if name == "trim" && p.tok.kind != tokRParen {
		trimName := "btrim"
		hasDir := false
		if p.tok.kind == tokIdent {
			switch {
			case equalFoldASCII(p.tok.text, "both"):
				trimName, hasDir = "btrim", true
				p.advance()
			case equalFoldASCII(p.tok.text, "leading"):
				trimName, hasDir = "ltrim", true
				p.advance()
			case equalFoldASCII(p.tok.text, "trailing"):
				trimName, hasDir = "rtrim", true
				p.advance()
			}
		}
		if hasDir && p.acceptKeyword(kwFrom) {
			strExpr, err := p.parseScalarExpression(ctx)
			if err != nil {
				return nil, err
			}
			if err := p.expect(tokRParen, "')' after function arguments"); err != nil {
				return nil, err
			}
			node := p.newScalar(ScalarFunc, head.pos)
			node.Value = Operand{Kind: OperandString, Text: trimName, Pos: head.pos}
			node.Whens = state.whenRuns.allocDirty(1)
			node.Whens[0] = ScalarWhen{Result: strExpr, Pos: strExpr.Pos}
			return node, nil
		}
		if !hasDir && p.acceptKeyword(kwFrom) {
			strExpr, err := p.parseScalarExpression(ctx)
			if err != nil {
				return nil, err
			}
			if err := p.expect(tokRParen, "')' after function arguments"); err != nil {
				return nil, err
			}
			node := p.newScalar(ScalarFunc, head.pos)
			node.Value = Operand{Kind: OperandString, Text: "btrim", Pos: head.pos}
			node.Whens = state.whenRuns.allocDirty(1)
			node.Whens[0] = ScalarWhen{Result: strExpr, Pos: strExpr.Pos}
			return node, nil
		}
		if hasDir || p.tok.kind != tokComma {
			first, err := p.parseScalarExpression(ctx)
			if err != nil {
				return nil, err
			}
			if p.acceptKeyword(kwFrom) {
				strExpr, err := p.parseScalarExpression(ctx)
				if err != nil {
					return nil, err
				}
				if err := p.expect(tokRParen, "')' after function arguments"); err != nil {
					return nil, err
				}
				node := p.newScalar(ScalarFunc, head.pos)
				node.Value = Operand{Kind: OperandString, Text: trimName, Pos: head.pos}
				node.Whens = state.whenRuns.allocDirty(2)
				node.Whens[0] = ScalarWhen{Result: strExpr, Pos: strExpr.Pos}
				node.Whens[1] = ScalarWhen{Result: first, Pos: first.Pos}
				return node, nil
			}
			if !hasDir {
				// Ordinary trim(str) or trim(str, chars) call.
				args := [2]*ScalarExpr{first}
				nargs := 1
				if p.tok.kind == tokComma {
					p.advance()
					second, err := p.parseScalarExpression(ctx)
					if err != nil {
						return nil, err
					}
					args[1] = second
					nargs = 2
				}
				if err := p.expect(tokRParen, "')' after function arguments"); err != nil {
					return nil, err
				}
				node := p.newScalar(ScalarFunc, head.pos)
				node.Value = Operand{Kind: OperandString, Text: name, Pos: head.pos}
				node.Whens = state.whenRuns.allocDirty(nargs)
				for i := range nargs {
					node.Whens[i] = ScalarWhen{Result: args[i], Pos: args[i].Pos}
				}
				return node, nil
			}
			return nil, p.errHere("expected FROM in TRIM expression")
		}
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
			} else if name == "parse_ident" && len(state.arguments) == start+1 &&
				p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "strict") {
				peek := p.lx
				t1 := peek.next()
				t2 := peek.next()
				if t1.kind == tokEq && t2.kind == tokGt {
					p.advance() // strict
					p.advance() // =
					p.advance() // >
					arg, err := p.parseScalarExpression(ctx)
					if err != nil {
						return nil, err
					}
					state.arguments = append(state.arguments, arg)
				} else {
					arg, err := p.parseScalarExpression(ctx)
					if err != nil {
						return nil, err
					}
					state.arguments = append(state.arguments, arg)
				}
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

// Keep the SQL spelling and default output label together. The printer and
// wire protocol need both without allocating a name for every result column.
type functionName struct {
	sql   string
	label string
}

var aggregateNames = [...]functionName{
	AggCount:     {"COUNT", "count"},
	AggSum:       {"SUM", "sum"},
	AggAvg:       {"AVG", "avg"},
	AggMin:       {"MIN", "min"},
	AggMax:       {"MAX", "max"},
	AggStringAgg: {"STRING_AGG", "string_agg"},
	AggArrayAgg:  {"ARRAY_AGG", "array_agg"},
	AggJsonAgg:   {"JSON_AGG", "json_agg"},
	AggBoolAnd:   {"BOOL_AND", "bool_and"},
	AggBoolOr:    {"BOOL_OR", "bool_or"},
}

// String answers the aggregate's SQL spelling, or "" for AggNone.
func (k AggKind) String() string {
	if int(k) >= len(aggregateNames) {
		return ""
	}
	return aggregateNames[k].sql
}

// OutputName returns the default PostgreSQL result column name.
func (k AggKind) OutputName() string {
	if int(k) >= len(aggregateNames) {
		return ""
	}
	return aggregateNames[k].label
}

var windowNames = [...]functionName{
	WindowRowNumber:   {"ROW_NUMBER", "row_number"},
	WindowRank:        {"RANK", "rank"},
	WindowDenseRank:   {"DENSE_RANK", "dense_rank"},
	WindowLag:         {"LAG", "lag"},
	WindowLead:        {"LEAD", "lead"},
	WindowCount:       {"COUNT", "count"},
	WindowSum:         {"SUM", "sum"},
	WindowAvg:         {"AVG", "avg"},
	WindowMin:         {"MIN", "min"},
	WindowMax:         {"MAX", "max"},
	WindowNTile:       {"NTILE", "ntile"},
	WindowPercentRank: {"PERCENT_RANK", "percent_rank"},
	WindowCumeDist:    {"CUME_DIST", "cume_dist"},
	WindowFirstValue:  {"FIRST_VALUE", "first_value"},
	WindowLastValue:   {"LAST_VALUE", "last_value"},
	WindowNthValue:    {"NTH_VALUE", "nth_value"},
}

// String answers the canonical SQL spelling of k.
func (k WindowFunctionKind) String() string {
	if int(k) >= len(windowNames) {
		return ""
	}
	return windowNames[k].sql
}

// OutputName returns the default PostgreSQL result column name.
func (k WindowFunctionKind) OutputName() string {
	if int(k) >= len(windowNames) {
		return ""
	}
	return windowNames[k].label
}
