package sql

import (
	"strings"

	"github.com/thesyncim/vibejson/x/byteview"
)

// FunctionParam describes one formal argument of CREATE FUNCTION.
type FunctionParam struct {
	Mode string // Empty for IN, otherwise OUT or INOUT for procedures.
	Name string
	Type string
}

// CreateFunctionStmt is one parsed CREATE [OR REPLACE] FUNCTION statement
// supporting LANGUAGE wasm, LANGUAGE sql, and LANGUAGE plpgsql.
type CreateFunctionStmt struct {
	Schema     string
	Name       string
	OrReplace  bool
	Params     []FunctionParam
	ReturnType string
	Language   string
	Source     string
	Symbol     string
	Strict     bool
	RawDDL     string
	Pos        int
}

// DropFunctionStmt is one parsed DROP FUNCTION [IF EXISTS] [schema.]name [(argtypes...)] [CASCADE | RESTRICT].
type DropFunctionStmt struct {
	Schema   string
	Name     string
	HasArity bool
	Arity    int
	Types    []string
	IfExists bool
	Cascade  bool
	Restrict bool
	Pos      int
}

// SetConfigStmt is one parsed SET [LOCAL | SESSION] <name> (= | TO) <value> or RESET <name>.
// Currently supports HNSW runtime parameters (hnsw.ef_search).
type SetConfigStmt struct {
	Name  string
	Value string
	Local bool
	Reset bool
	Pos   int
}

// SetFuncResolver installs an optional case-insensitive resolver for dynamically
// registered scalar functions (such as runtime WASM UDFs created via
// CREATE FUNCTION ... LANGUAGE wasm). When nil, only built-in SQL and extension
// functions are recognized as function calls.
func (p *Parser) SetFuncResolver(fn func(name string) bool) {
	p.funcResolver = fn
}

// resolveScalarFuncName resolves built-in SQL functions, built-in ext/ extension
// functions, and (when followed by '(') dynamically registered UDFs via funcResolver.
func (p *Parser) resolveScalarFuncName(tok token) (string, bool) {
	if name, ok := builtinScalarFuncName(tok); ok {
		return name, true
	}
	if p.funcResolver == nil || tok.kind != tokIdent || len(tok.text) == 0 {
		return "", false
	}
	if !p.funcResolver(tok.text) {
		return "", false
	}
	// Only treat a dynamic UDF identifier as a function call when immediately
	// followed by '(' so column names that match a UDF remain ordinary paths.
	peek := p.lx
	if peek.next().kind != tokLParen {
		return "", false
	}
	return p.internLowerASCII(tok.text), true
}

func (p *Parser) internLowerASCII(s string) string {
	dst := p.text.allocDirty(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst[i] = c
	}
	return byteview.String(dst)
}

func (p *Parser) scalarStarts(tok token) bool {
	if scalarStarts(tok) {
		return true
	}
	// Unquoted built-ins were checked above. A quoted function name or
	// a dynamically registered function still needs name resolution.
	if tok.kind != tokQuotedIdent && p.funcResolver == nil {
		return false
	}
	_, ok := p.resolveScalarFuncName(tok)
	return ok
}

// extScalarFuncName recognizes VibeDB's built-in ext/ extension scalar functions
// with zero allocations. Enabling or disabling the providing extension is
// enforced at query execution time via ExecOptions.Extensions.
func extScalarFuncName(s string) (string, bool) {
	if len(s) < 4 || len(s) > 25 {
		return "", false
	}
	switch s[0] | 0x20 {
	case 'c':
		switch {
		case equalFoldASCII(s, "citext_cmp"):
			return "citext_cmp", true
		case equalFoldASCII(s, "citext_eq"):
			return "citext_eq", true
		case equalFoldASCII(s, "citext_hash"):
			return "citext_hash", true
		case equalFoldASCII(s, "citext_ne"):
			return "citext_ne", true
		case equalFoldASCII(s, "colbert_maxsim"):
			return "colbert_maxsim", true
		case equalFoldASCII(s, "cosine_distance"):
			return "cosine_distance", true
		case equalFoldASCII(s, "crypt"):
			return "crypt", true
		}
	case 'd':
		if equalFoldASCII(s, "digest") {
			return "digest", true
		}
	case 'g':
		switch {
		case equalFoldASCII(s, "gen_random_bytes"):
			return "gen_random_bytes", true
		case equalFoldASCII(s, "gen_salt"):
			return "gen_salt", true
		}
	case 'h':
		if equalFoldASCII(s, "hmac") {
			return "hmac", true
		}
	case 'i':
		switch {
		case equalFoldASCII(s, "immutable_unaccent"):
			return "immutable_unaccent", true
		case equalFoldASCII(s, "inner_product"):
			return "inner_product", true
		}
	case 'l':
		switch {
		case equalFoldASCII(s, "l1_distance"):
			return "l1_distance", true
		case equalFoldASCII(s, "l2_distance"):
			return "l2_distance", true
		}
	case 'p':
		switch {
		case equalFoldASCII(s, "pg_stat_statements_reset"):
			return "pg_stat_statements_reset", true
		case equalFoldASCII(s, "phraseto_tsquery"):
			return "phraseto_tsquery", true
		case equalFoldASCII(s, "plainto_tsquery"):
			return "plainto_tsquery", true
		}
	case 'r':
		if equalFoldASCII(s, "rrf_score") {
			return "rrf_score", true
		}
	case 's':
		switch {
		case equalFoldASCII(s, "setweight"):
			return "setweight", true
		case equalFoldASCII(s, "show_trgm"):
			return "show_trgm", true
		case equalFoldASCII(s, "similarity"):
			return "similarity", true
		case equalFoldASCII(s, "strip"):
			return "strip", true
		}
	case 't':
		switch {
		case equalFoldASCII(s, "to_tsquery"):
			return "to_tsquery", true
		case equalFoldASCII(s, "to_tsvector"):
			return "to_tsvector", true
		case equalFoldASCII(s, "ts_headline"):
			return "ts_headline", true
		case equalFoldASCII(s, "ts_rank"):
			return "ts_rank", true
		case equalFoldASCII(s, "ts_rank_cd"):
			return "ts_rank_cd", true
		case equalFoldASCII(s, "tsvector_to_array"):
			return "tsvector_to_array", true
		}
	case 'u':
		switch {
		case equalFoldASCII(s, "uuid_generate_v4"):
			return "uuid_generate_v4", true
		case equalFoldASCII(s, "uuid_generate_v5"):
			return "uuid_generate_v5", true
		case equalFoldASCII(s, "uuid_nil"):
			return "uuid_nil", true
		case equalFoldASCII(s, "uuid_ns_dns"):
			return "uuid_ns_dns", true
		case equalFoldASCII(s, "uuid_ns_oid"):
			return "uuid_ns_oid", true
		case equalFoldASCII(s, "uuid_ns_url"):
			return "uuid_ns_url", true
		case equalFoldASCII(s, "uuid_ns_x500"):
			return "uuid_ns_x500", true
		}
	case 'v':
		switch {
		case equalFoldASCII(s, "vector_dims"):
			return "vector_dims", true
		case equalFoldASCII(s, "vector_norm"):
			return "vector_norm", true
		}
	case 'w':
		switch {
		case equalFoldASCII(s, "websearch_to_tsquery"):
			return "websearch_to_tsquery", true
		case equalFoldASCII(s, "word_similarity"):
			return "word_similarity", true
		}
	}
	return "", false
}

func normalizeFunctionSQLType(raw string) (string, bool) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "BIGINT", "INT8":
		return "BIGINT", true
	case "INT", "INTEGER", "INT4", "SMALLINT", "INT2":
		return "INTEGER", true
	case "DOUBLE", "DOUBLE PRECISION", "FLOAT8", "FLOAT", "NUMBER", "NUMERIC", "DECIMAL":
		return "DOUBLE", true
	case "REAL", "FLOAT4":
		return "REAL", true
	case "TEXT", "STRING", "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER",
		"DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ", "UUID", "CITEXT", "REGDICTIONARY", "REGCONFIG":
		return "TEXT", true
	case "BYTEA":
		return "BYTEA", true
	case "BOOL", "BOOLEAN":
		return "BOOLEAN", true
	case "JSON", "JSONB":
		return "JSONB", true
	case "VECTOR":
		return "VECTOR", true
	case "SPARSEVEC":
		return "SPARSEVEC", true
	case "DATERANGE":
		return "DATERANGE", true
	case "TSVECTOR":
		return "TSVECTOR", true
	case "TSQUERY":
		return "TSQUERY", true
	case "VOID":
		return "VOID", true
	default:
		return "", false
	}
}

func (p *Parser) lookupScalarFuncName(tok token) (string, bool) {
	if name, ok := builtinScalarFuncName(tok); ok {
		return name, true
	}
	if p.funcResolver == nil || tok.kind != tokIdent || len(tok.text) == 0 {
		return "", false
	}
	if !p.funcResolver(tok.text) {
		return "", false
	}
	return p.internLowerASCII(tok.text), true
}

func (p *Parser) parseFunctionTypeName() (string, error) {
	return p.parseRoutineTypeName(false)
}

func (p *Parser) parseRoutineTypeName(procedure bool) (string, error) {
	if p.tok.kind != tokIdent {
		return "", p.errHere("expected a SQL type name")
	}
	if equalFoldASCII(p.tok.text, "public") || equalFoldASCII(p.tok.text, "pg_catalog") {
		peek := p.lx
		if peek.next().kind == tokDot {
			p.advance() // schema
			p.advance() // '.'
			if p.tok.kind != tokIdent {
				return "", p.errHere("expected a SQL type name after '.'")
			}
		}
	}
	base := p.tok.text
	p.advance()
	if procedure && equalFoldASCII(base, "REFCURSOR") {
		return "REFCURSOR", nil
	}
	if equalFoldASCII(base, "DOUBLE") && tokenTextEqual(p.tok, "PRECISION") {
		p.advance()
		base = "DOUBLE PRECISION"
	} else if equalFoldASCII(base, "CHARACTER") && tokenTextEqual(p.tok, "VARYING") {
		p.advance()
		base = "CHARACTER VARYING"
	} else if equalFoldASCII(base, "TIMESTAMP") && (tokenTextEqual(p.tok, "WITH") || tokenTextEqual(p.tok, "WITHOUT")) {
		p.advance()
		if tokenTextEqual(p.tok, "TIME") {
			p.advance()
		}
		if tokenTextEqual(p.tok, "ZONE") {
			p.advance()
		}
		base = "TIMESTAMPTZ"
	}
	// Accept optional type modifier like VARCHAR(255) or VECTOR(128) or SPARSEVEC(250002).
	if p.tok.kind == tokLParen {
		p.advance()
		if p.tok.kind != tokNumber {
			return "", p.errHere("expected positive integer type modifier")
		}
		p.advance()
		if p.tok.kind == tokComma {
			p.advance()
			if p.tok.kind != tokNumber {
				return "", p.errHere("expected scale integer in type modifier")
			}
			p.advance()
		}
		if err := p.expect(tokRParen, "')' after type modifier"); err != nil {
			return "", err
		}
	}
	isArray := false
	if p.tok.kind == tokLBracket {
		p.advance()
		if err := p.expect(tokRBracket, "']' after '[' in array type"); err != nil {
			return "", err
		}
		isArray = true
	}
	norm, ok := normalizeFunctionSQLType(base)
	if !ok {
		return "", p.errfHere("unsupported function type %q", base)
	}
	if isArray {
		return norm + "[]", nil
	}
	return norm, nil
}

func (p *Parser) parseCreateFunction(orReplace bool) error {
	procedure := tokenTextEqual(p.tok, "PROCEDURE")
	p.createFunc = CreateFunctionStmt{
		OrReplace: orReplace,
		Strict:    true,
		RawDDL:    p.lx.src,
	}
	p.advance() // FUNCTION

	name, pos, err := p.parseExtensionName("a function name")
	if err != nil {
		return err
	}
	if p.tok.kind == tokDot {
		p.createFunc.Schema = name
		p.advance()
		name, pos, err = p.parseExtensionName("a function name after '.'")
		if err != nil {
			return err
		}
	}
	p.createFunc.Name, p.createFunc.Pos = name, pos

	if err := p.expect(tokLParen, "'(' after function name"); err != nil {
		return err
	}
	var params []FunctionParam
	if p.tok.kind != tokRParen {
		for {
			if len(params) >= 8 {
				return p.errHere("CREATE FUNCTION supports at most 8 arguments")
			}
			if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
				return p.errHere("expected a parameter name or type")
			}
			var param FunctionParam
			if procedure && p.tok.kind == tokIdent {
				switch {
				case tokenTextEqual(p.tok, "OUT"):
					param.Mode = "OUT"
					p.advance()
				case tokenTextEqual(p.tok, "INOUT"):
					param.Mode = "INOUT"
					p.advance()
				case tokenTextEqual(p.tok, "IN"):
					p.advance()
				case tokenTextEqual(p.tok, "VARIADIC"):
					return p.featureNotSupportedHere("variadic procedure arguments")
				}
				if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
					return p.errHere("expected procedure parameter after mode")
				}
			} else if p.tok.kind == tokIdent && (tokenTextEqual(p.tok, "IN") || tokenTextEqual(p.tok, "VARIADIC")) {
				peek := p.lx
				if next := peek.next(); next.kind == tokIdent || next.kind == tokQuotedIdent {
					p.advance()
				}
			}
			// Decide whether this item is "<name> <type>" or just "<type>".
			firstTok := p.tok
			peek := p.lx
			nextTok := peek.next()

			isNamed := nextTok.kind == tokIdent &&
				!tokenTextEqual(nextTok, "PRECISION") &&
				!tokenTextEqual(nextTok, "VARYING") &&
				!tokenTextEqual(nextTok, "WITH") &&
				!tokenTextEqual(nextTok, "WITHOUT") &&
				!tokenTextEqual(nextTok, "DEFAULT")
			if isNamed {
				param.Name = p.internToken(firstTok)
				p.advance()
			}
			typ, err := p.parseRoutineTypeName(procedure)
			if err != nil {
				return err
			}
			if typ == "REFCURSOR" && param.Mode == "" {
				return p.featureNotSupportedHere("REFCURSOR requires OUT or INOUT")
			}
			param.Type = typ
			// Skip optional DEFAULT <expr> / = <expr> (parsed verbatim by internal/sqlfunc).
			if p.tok.kind == tokEq || tokenTextEqual(p.tok, "DEFAULT") {
				if procedure {
					return p.featureNotSupportedHere("procedure argument defaults")
				}
				p.advance()
				if _, err := p.parseScalarExpression(scalarSelect); err != nil {
					return err
				}
			}
			params = append(params, param)
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
	}
	if err := p.expect(tokRParen, "')' after function parameter list"); err != nil {
		return err
	}
	p.createFunc.Params = params

	if !procedure {
		if !tokenTextEqual(p.tok, "RETURNS") {
			return p.errHere("expected RETURNS after function parameter list")
		}
		p.advance() // RETURNS
		if tokenTextEqual(p.tok, "TRIGGER") {
			if len(params) != 0 {
				return p.featureNotSupportedHere("trigger functions take no declared arguments")
			}
			p.createFunc.ReturnType = "TRIGGER"
			p.advance()
		} else {
			retType, err := p.parseFunctionTypeName()
			if err != nil {
				return err
			}
			p.createFunc.ReturnType = retType
		}
	}

	var hasLang, hasAs, hasSymbol, explicitStrict bool
	for p.tok.kind != tokEOF && p.tok.kind != tokSemicolon {
		if p.createFunc.ReturnType == "TRIGGER" && !tokenTextEqual(p.tok, "LANGUAGE") && !p.atKeyword(kwAs) {
			return p.featureNotSupportedHere("unsupported trigger function attribute")
		}
		if procedure && !tokenTextEqual(p.tok, "LANGUAGE") && !p.atKeyword(kwAs) {
			return p.featureNotSupportedHere("unsupported procedure attribute")
		}
		switch {
		case tokenTextEqual(p.tok, "LANGUAGE"):
			if hasLang {
				return p.errHere("duplicate LANGUAGE clause in CREATE FUNCTION")
			}
			p.advance()
			if p.tok.kind != tokIdent && p.tok.kind != tokString {
				return p.errHere("expected language name after LANGUAGE")
			}
			lang := strings.ToLower(p.internToken(p.tok))
			langPos := p.tok.pos
			p.advance()
			if p.createFunc.ReturnType == "TRIGGER" && lang != "plpgsql" {
				return newFeatureNotSupportedError(p.lx.src, langPos, "trigger functions require LANGUAGE plpgsql")
			}
			if lang != "wasm" && lang != "sql" && lang != "plpgsql" {
				return newFeatureNotSupportedError(p.lx.src, langPos, "CREATE FUNCTION only supports LANGUAGE wasm, sql, or plpgsql")
			}
			p.createFunc.Language = lang
			hasLang = true

		case p.atKeyword(kwAs):
			if hasAs {
				return p.errHere("duplicate AS clause in CREATE FUNCTION")
			}
			p.advance()
			if p.tok.kind != tokString {
				return p.errHere("expected string literal after AS in CREATE FUNCTION")
			}
			p.createFunc.Source = p.internToken(p.tok)
			p.advance()
			hasAs = true

		case tokenTextEqual(p.tok, "SYMBOL"):
			if hasSymbol {
				return p.errHere("duplicate SYMBOL clause in CREATE FUNCTION")
			}
			p.advance()
			if p.tok.kind != tokString && p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
				return p.errHere("expected export symbol string or identifier after SYMBOL")
			}
			p.createFunc.Symbol = p.internToken(p.tok)
			p.advance()
			hasSymbol = true

		case tokenTextEqual(p.tok, "STRICT"):
			p.createFunc.Strict = true
			explicitStrict = true
			p.advance()

		case tokenTextEqual(p.tok, "IMMUTABLE"), tokenTextEqual(p.tok, "STABLE"), tokenTextEqual(p.tok, "VOLATILE"):
			p.advance()

		case tokenTextEqual(p.tok, "PARALLEL"):
			p.advance()
			if !tokenTextEqual(p.tok, "SAFE") && !tokenTextEqual(p.tok, "RESTRICTED") && !tokenTextEqual(p.tok, "UNSAFE") {
				return p.errHere("expected SAFE, RESTRICTED, or UNSAFE after PARALLEL")
			}
			p.advance()

		case tokenTextEqual(p.tok, "SECURITY"):
			p.advance()
			if !tokenTextEqual(p.tok, "DEFINER") && !tokenTextEqual(p.tok, "INVOKER") {
				return p.errHere("expected DEFINER or INVOKER after SECURITY")
			}
			p.advance()

		case tokenTextEqual(p.tok, "COST"), tokenTextEqual(p.tok, "ROWS"):
			p.advance()
			if p.tok.kind != tokNumber {
				return p.errHere("expected numeric literal after COST/ROWS")
			}
			p.advance()

		case tokenTextEqual(p.tok, "RETURNS"):
			p.advance()
			if err := p.expectKeyword(kwNull, "NULL after RETURNS"); err != nil {
				return err
			}
			if err := p.expectKeyword(kwOn, "ON after RETURNS NULL"); err != nil {
				return err
			}
			if err := p.expectKeyword(kwNull, "NULL after ON"); err != nil {
				return err
			}
			if !tokenTextEqual(p.tok, "INPUT") {
				return p.errHere("expected INPUT after RETURNS NULL ON NULL")
			}
			p.advance()
			p.createFunc.Strict = true
			explicitStrict = true

		case tokenTextEqual(p.tok, "CALLED"):
			p.advance()
			if err := p.expectKeyword(kwOn, "ON after CALLED"); err != nil {
				return err
			}
			if err := p.expectKeyword(kwNull, "NULL after ON"); err != nil {
				return err
			}
			if !tokenTextEqual(p.tok, "INPUT") {
				return p.errHere("expected INPUT after CALLED ON NULL")
			}
			p.advance()
			p.createFunc.Strict = false
			explicitStrict = true

		case p.atKeyword(kwSet):
			// Accept optional PostgreSQL function configuration attribute:
			// SET <param> { TO | = } <value> | SET <param> FROM CURRENT
			p.advance() // SET
			if p.tok.kind != tokIdent {
				return p.errHere("expected parameter name after SET in CREATE FUNCTION")
			}
			p.advance()
			if p.tok.kind == tokDot {
				p.advance()
				if p.tok.kind != tokIdent {
					return p.errHere("expected parameter name after '.' in CREATE FUNCTION SET")
				}
				p.advance()
			}
			if p.atKeyword(kwFrom) {
				p.advance()
				if !tokenTextEqual(p.tok, "CURRENT") {
					return p.errHere("expected CURRENT after FROM in CREATE FUNCTION SET")
				}
				p.advance()
			} else if p.tok.kind == tokEq || p.atKeyword(kwTo) {
				p.advance()
				for {
					if p.tok.kind != tokIdent && p.tok.kind != tokString && p.tok.kind != tokNumber && p.tok.kind != tokQuotedIdent {
						return p.errHere("expected value in CREATE FUNCTION SET")
					}
					p.advance()
					if p.tok.kind != tokComma {
						break
					}
					p.advance()
				}
			} else {
				return p.errHere("expected '=', TO, or FROM CURRENT after parameter name in CREATE FUNCTION SET")
			}

		default:
			return p.errHere("unexpected token in CREATE FUNCTION")
		}
	}

	if !hasLang {
		return p.errHere("CREATE FUNCTION requires LANGUAGE wasm, sql, or plpgsql")
	}
	if procedure && p.createFunc.Language != "plpgsql" {
		for _, param := range params {
			if param.Mode != "" {
				return p.featureNotSupportedHere("output parameters require LANGUAGE plpgsql")
			}
		}
	}
	if !explicitStrict && (p.createFunc.Language == "sql" || p.createFunc.Language == "plpgsql") {
		// PostgreSQL defaults LANGUAGE sql/plpgsql functions to CALLED ON NULL INPUT.
		p.createFunc.Strict = false
	}
	if !hasAs || strings.TrimSpace(p.createFunc.Source) == "" {
		return p.errHere("CREATE FUNCTION requires AS '<source>'")
	}
	return p.expectEnd()
}

func (p *Parser) parseDropFunction() error {
	procedure := tokenTextEqual(p.tok, "PROCEDURE")
	p.dropFunc = DropFunctionStmt{}
	p.advance() // FUNCTION

	if p.acceptKeyword(kwIf) {
		if err := p.expectKeyword(kwExists, "EXISTS after IF"); err != nil {
			return err
		}
		p.dropFunc.IfExists = true
	}

	name, pos, err := p.parseExtensionName("a function name")
	if err != nil {
		return err
	}
	if p.tok.kind == tokDot {
		p.dropFunc.Schema = name
		p.advance() // optional schema qualifier (e.g. public.f)
		name, pos, err = p.parseExtensionName("a function name after '.'")
		if err != nil {
			return err
		}
	}
	p.dropFunc.Name, p.dropFunc.Pos = name, pos

	// Optional PostgreSQL argument-type signature: DROP FUNCTION [public.]my_scale(BIGINT, TEXT)
	if p.tok.kind == tokLParen {
		p.dropFunc.HasArity = true
		p.advance() // '('
		arity := 0
		if p.tok.kind != tokRParen {
			for {
				if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
					return p.errHere("expected a parameter type in DROP FUNCTION signature")
				}
				// OUT-only arguments do not participate in procedure identity.
				outputOnly := procedure && p.tok.kind == tokIdent && tokenTextEqual(p.tok, "OUT")
				if procedure && p.tok.kind == tokIdent && (tokenTextEqual(p.tok, "IN") || tokenTextEqual(p.tok, "INOUT") || tokenTextEqual(p.tok, "OUT")) {
					p.advance()
				}
				firstTok := p.tok
				peek := p.lx
				nextTok := peek.next()
				if nextTok.kind == tokIdent &&
					!tokenTextEqual(nextTok, "PRECISION") &&
					!tokenTextEqual(nextTok, "VARYING") &&
					!tokenTextEqual(firstTok, "DOUBLE") &&
					!tokenTextEqual(firstTok, "CHARACTER") {
					p.advance()
				}
				typ, err := p.parseRoutineTypeName(procedure)
				if err != nil {
					return err
				}
				if procedure && !outputOnly {
					p.dropFunc.Types = append(p.dropFunc.Types, typ)
				}
				if !outputOnly {
					arity++
				}
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
		}
		p.dropFunc.Arity = arity
		if err := p.expect(tokRParen, "')' after DROP FUNCTION signature"); err != nil {
			return err
		}
	}

	switch p.acceptDropBehavior() {
	case dropCascade:
		p.dropFunc.Cascade = true
	case dropRestrict:
		p.dropFunc.Restrict = true
	}
	return p.expectEnd()
}

func isSupportedConfigNamespace(s string) bool {
	return equalFoldASCII(s, "hnsw") ||
		equalFoldASCII(s, "pg_trgm") ||
		equalFoldASCII(s, "ivfflat") ||
		equalFoldASCII(s, "sparsevec") ||
		equalFoldASCII(s, "vibedb")
}

// parseSet dispatches SET ROLE, SET [LOCAL | SESSION] <ns>.<param> = <val>,
// and SET [LOCAL | SESSION] <pg_guc> (= | TO) <val>.
func (p *Parser) parseSet(dst *Statement) error {
	setPos := p.tok.pos
	p.advance() // SET
	if tokenTextEqual(p.tok, "ROLE") {
		dst.Kind, dst.SetRole = KindSetRole, &p.setRole
		return p.parseSetRoleAfterKeyword(setPos)
	}
	local := false
	if tokenTextEqual(p.tok, "LOCAL") {
		local = true
		p.advance()
	} else if tokenTextEqual(p.tok, "SESSION") {
		p.advance()
	}
	if tokenTextEqual(p.tok, "ROLE") {
		dst.Kind, dst.SetRole = KindSetRole, &p.setRole
		return p.parseSetRoleAfterKeyword(setPos)
	}
	// Accept SET [LOCAL | SESSION] <ns>.<param> (= | TO) <value>.
	if p.tok.kind == tokIdent && isSupportedConfigNamespace(p.tok.text) {
		peek := p.lx
		if peek.next().kind == tokDot {
			dst.Kind, dst.SetConfig = KindSetConfig, &p.setConfig
			return p.parseSetHNSWConfig(setPos, local)
		}
	}
	// Accept standard PostgreSQL session GUCs (e.g. pg_dump preamble SET statements).
	if p.tok.kind == tokIdent && isSupportedSessionGUC(p.tok.text) {
		dst.Kind, dst.SetConfig = KindSetConfig, &p.setConfig
		return p.parseSetSessionGUC(setPos, local)
	}
	return p.featureNotSupportedHere("SET is only supported for ROLE")
}

func (p *Parser) parseSetSessionGUC(setPos int, local bool) error {
	p.setConfig = SetConfigStmt{Local: local, Pos: setPos}
	p.setConfig.Name = p.internLowerASCII(p.tok.text)
	p.advance()
	if p.tok.kind == tokEq || p.atKeyword(kwTo) {
		p.advance()
	} else {
		return p.errHere("expected '=' or TO after configuration parameter name")
	}
	return p.parseSetConfigValue()
}

func (p *Parser) parseSetConfigValue() error {
	if p.atKeyword(kwDefault) {
		p.setConfig.Reset = true
		p.advance()
		return p.expectEnd()
	}
	var sb strings.Builder
	count := 0
	for {
		var part string
		switch p.tok.kind {
		case tokNumber, tokString, tokIdent, tokQuotedIdent:
			part = p.internToken(p.tok)
			p.advance()
		case tokMinus:
			p.advance()
			if p.tok.kind != tokNumber {
				return p.errHere("expected numeric configuration value after '-'")
			}
			part = "-" + p.internToken(p.tok)
			p.advance()
		default:
			return p.errHere("expected configuration value")
		}
		if count == 0 {
			p.setConfig.Value = part
		} else {
			if count == 1 {
				sb.WriteString(p.setConfig.Value)
			}
			sb.WriteString(", ")
			sb.WriteString(part)
		}
		count++
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if count > 1 {
		p.setConfig.Value = p.internString(sb.String())
	}
	return p.expectEnd()
}

func (p *Parser) parseSetHNSWConfig(setPos int, local bool) error {
	p.setConfig = SetConfigStmt{Local: local, Pos: setPos}
	ns := strings.ToLower(p.internToken(p.tok))
	p.advance() // ns
	p.advance() // '.'
	if p.tok.kind != tokIdent {
		return p.errfHere("expected parameter name after '%s.'", ns)
	}
	param := strings.ToLower(p.internToken(p.tok))
	p.advance()
	p.setConfig.Name = ns + "." + param
	if p.tok.kind == tokEq || p.atKeyword(kwTo) {
		p.advance()
	} else {
		return p.errHere("expected '=' or TO after configuration parameter name")
	}
	return p.parseSetConfigValue()
}

func (p *Parser) parseReset(dst *Statement) error {
	resetPos := p.tok.pos
	p.advance() // RESET
	if tokenTextEqual(p.tok, "ROLE") {
		dst.Kind, dst.ResetRole = KindResetRole, &p.resetRole
		p.resetRole = ResetRoleStmt{Pos: resetPos}
		p.advance() // ROLE
		return p.expectEnd()
	}
	if tokenTextEqual(p.tok, "ALL") {
		p.advance()
		p.setConfig = SetConfigStmt{
			Name:  "all",
			Reset: true,
			Pos:   resetPos,
		}
		dst.Kind, dst.SetConfig = KindSetConfig, &p.setConfig
		return p.expectEnd()
	}
	if p.tok.kind == tokIdent && isSupportedConfigNamespace(p.tok.text) {
		peek := p.lx
		if peek.next().kind == tokDot {
			ns := strings.ToLower(p.internToken(p.tok))
			p.advance() // ns
			p.advance() // '.'
			if p.tok.kind != tokIdent {
				return p.errfHere("expected parameter name after '%s.'", ns)
			}
			param := strings.ToLower(p.internToken(p.tok))
			p.advance()
			p.setConfig = SetConfigStmt{
				Name:  ns + "." + param,
				Reset: true,
				Pos:   resetPos,
			}
			dst.Kind, dst.SetConfig = KindSetConfig, &p.setConfig
			return p.expectEnd()
		}
	}
	if p.tok.kind == tokIdent && isSupportedSessionGUC(p.tok.text) {
		p.setConfig = SetConfigStmt{
			Name:  p.internLowerASCII(p.tok.text),
			Reset: true,
			Pos:   resetPos,
		}
		p.advance()
		dst.Kind, dst.SetConfig = KindSetConfig, &p.setConfig
		return p.expectEnd()
	}
	return p.featureNotSupportedHere("RESET is only supported for ROLE")
}
