package sql

import "strings"

// FunctionParam describes one formal argument of CREATE FUNCTION.
type FunctionParam struct {
	Name string
	Type string
}

// CreateFunctionStmt is one parsed CREATE [OR REPLACE] FUNCTION ... LANGUAGE wasm statement:
//
//	CREATE [OR REPLACE] FUNCTION name ( [ [argname] argtype [, ...] ] )
//	    RETURNS rettype
//	    LANGUAGE wasm
//	    AS '<base64_or_file_uri>'
//	    [SYMBOL '<export_name>']
//	    [STRICT | IMMUTABLE | STABLE | VOLATILE]
type CreateFunctionStmt struct {
	Name       string
	OrReplace  bool
	Params     []FunctionParam
	ReturnType string
	Language   string
	Source     string
	Symbol     string
	Strict     bool
	Pos        int
}

// DropFunctionStmt is one parsed DROP FUNCTION [IF EXISTS] name [(argtypes...)] [CASCADE | RESTRICT].
type DropFunctionStmt struct {
	Name     string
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
	hasUpper := false
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			hasUpper = true
			break
		}
	}
	dst := p.text.allocDirty(len(s))
	if !hasUpper {
		copy(dst, s)
		return string(dst)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst[i] = c
	}
	return string(dst)
}

func (p *Parser) scalarStarts(tok token) bool {
	if scalarStarts(tok) {
		return true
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
		if equalFoldASCII(s, "inner_product") {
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
		if equalFoldASCII(s, "pg_stat_statements_reset") {
			return "pg_stat_statements_reset", true
		}
	case 's':
		switch {
		case equalFoldASCII(s, "show_trgm"):
			return "show_trgm", true
		case equalFoldASCII(s, "similarity"):
			return "similarity", true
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
		if equalFoldASCII(s, "word_similarity") {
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
	case "TEXT", "STRING", "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER":
		return "TEXT", true
	case "BYTEA":
		return "BYTEA", true
	case "BOOL", "BOOLEAN":
		return "BOOLEAN", true
	case "VECTOR":
		return "VECTOR", true
	default:
		return "", false
	}
}

func (p *Parser) parseFunctionTypeName() (string, error) {
	if p.tok.kind != tokIdent {
		return "", p.errHere("expected a SQL type name")
	}
	base := p.tok.text
	p.advance()
	if equalFoldASCII(base, "DOUBLE") && tokenTextEqual(p.tok, "PRECISION") {
		p.advance()
		base = "DOUBLE PRECISION"
	} else if equalFoldASCII(base, "CHARACTER") && tokenTextEqual(p.tok, "VARYING") {
		p.advance()
		base = "CHARACTER VARYING"
	}
	// Accept optional type modifier like VARCHAR(255) or VECTOR(128).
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
	norm, ok := normalizeFunctionSQLType(base)
	if !ok {
		return "", p.errfHere("unsupported function type %q", base)
	}
	return norm, nil
}

func (p *Parser) parseCreateFunction(orReplace bool) error {
	p.createFunc = CreateFunctionStmt{
		OrReplace: orReplace,
		Strict:    true,
	}
	p.advance() // FUNCTION

	name, pos, err := p.parseExtensionName("a function name")
	if err != nil {
		return err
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
			// Decide whether this item is "<name> <type>" or just "<type>".
			firstTok := p.tok
			peek := p.lx
			nextTok := peek.next()
			var param FunctionParam
			isNamed := nextTok.kind == tokIdent &&
				!tokenTextEqual(nextTok, "PRECISION") &&
				!tokenTextEqual(nextTok, "VARYING")
			if isNamed {
				param.Name = p.internToken(firstTok)
				p.advance()
				typ, err := p.parseFunctionTypeName()
				if err != nil {
					return err
				}
				param.Type = typ
			} else {
				typ, err := p.parseFunctionTypeName()
				if err != nil {
					return err
				}
				param.Type = typ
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

	if !tokenTextEqual(p.tok, "RETURNS") {
		return p.errHere("expected RETURNS after function parameter list")
	}
	p.advance() // RETURNS
	retType, err := p.parseFunctionTypeName()
	if err != nil {
		return err
	}
	p.createFunc.ReturnType = retType

	var hasLang, hasAs, hasSymbol bool
	for p.tok.kind != tokEOF && p.tok.kind != tokSemicolon {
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
			if lang != "wasm" {
				return newFeatureNotSupportedError(p.lx.src, langPos, "CREATE FUNCTION only supports LANGUAGE wasm")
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
			p.advance()

		case tokenTextEqual(p.tok, "IMMUTABLE"), tokenTextEqual(p.tok, "STABLE"), tokenTextEqual(p.tok, "VOLATILE"):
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

		default:
			return p.errHere("unexpected token in CREATE FUNCTION")
		}
	}

	if !hasLang {
		return p.errHere("CREATE FUNCTION requires LANGUAGE wasm")
	}
	if !hasAs || strings.TrimSpace(p.createFunc.Source) == "" {
		return p.errHere("CREATE FUNCTION requires AS '<wasm_source>'")
	}
	return p.expectEnd()
}

func (p *Parser) parseDropFunction() error {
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
	p.dropFunc.Name, p.dropFunc.Pos = name, pos

	// Optional PostgreSQL argument-type signature: DROP FUNCTION my_scale(BIGINT)
	if p.tok.kind == tokLParen {
		if err := p.consumeUnsupportedParenthesized(); err != nil {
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

// parseSet dispatches SET ROLE and SET [LOCAL | SESSION] hnsw.<param> = <val>.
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
	// Accept SET [LOCAL | SESSION] hnsw.ef_search (= | TO) <value>.
	if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "hnsw") {
		peek := p.lx
		if peek.next().kind == tokDot {
			dst.Kind, dst.SetConfig = KindSetConfig, &p.setConfig
			return p.parseSetHNSWConfig(setPos, local)
		}
	}
	return p.featureNotSupportedHere("SET is only supported for ROLE")
}

func (p *Parser) parseSetHNSWConfig(setPos int, local bool) error {
	p.setConfig = SetConfigStmt{Local: local, Pos: setPos}
	p.advance() // hnsw
	p.advance() // '.'
	if p.tok.kind != tokIdent {
		return p.errHere("expected HNSW parameter name after 'hnsw.'")
	}
	param := strings.ToLower(p.internToken(p.tok))
	p.advance()
	p.setConfig.Name = "hnsw." + param
	if p.tok.kind == tokEq || p.atKeyword(kwTo) {
		p.advance()
	} else {
		return p.errHere("expected '=' or TO after configuration parameter name")
	}
	switch {
	case p.atKeyword(kwDefault):
		p.setConfig.Reset = true
		p.advance()
	case p.tok.kind == tokNumber, p.tok.kind == tokString, p.tok.kind == tokIdent:
		p.setConfig.Value = p.internToken(p.tok)
		p.advance()
	default:
		return p.errHere("expected configuration value")
	}
	return p.expectEnd()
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
	if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "hnsw") {
		peek := p.lx
		if peek.next().kind == tokDot {
			p.advance() // hnsw
			p.advance() // '.'
			if p.tok.kind != tokIdent {
				return p.errHere("expected HNSW parameter name after 'hnsw.'")
			}
			param := strings.ToLower(p.internToken(p.tok))
			p.advance()
			p.setConfig = SetConfigStmt{
				Name:  "hnsw." + param,
				Reset: true,
				Pos:   resetPos,
			}
			dst.Kind, dst.SetConfig = KindSetConfig, &p.setConfig
			return p.expectEnd()
		}
	}
	return p.featureNotSupportedHere("RESET is only supported for ROLE")
}
