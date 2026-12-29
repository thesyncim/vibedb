package sql

import "strings"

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
	return p.resolveScalarFuncNameMode(tok, true)
}

func (p *Parser) resolveScalarFuncNameMode(tok token, requireParen bool) (string, bool) {
	if name, ok := builtinScalarFuncName(tok); ok {
		return name, true
	}
	if p.funcResolver == nil || tok.kind != tokIdent || len(tok.text) == 0 || !p.funcResolver(tok.text) {
		return "", false
	}
	if requireParen {
		// Only treat a dynamic UDF identifier as a function call when immediately
		// followed by '(' so column names that match a UDF remain ordinary paths.
		peek := p.lx
		if peek.next().kind != tokLParen {
			return "", false
		}
	}
	return p.internLowerASCII(tok.text), true
}

func (p *Parser) scalarStarts(tok token) bool {
	if scalarStarts(tok) {
		return true
	}
	if tok.kind == tokIdent && tokenTextEqual(tok, "GROUPING") {
		peek := p.lx
		if peek.next().kind == tokLParen {
			return true
		}
	}
	// Unquoted built-ins were checked above. A quoted function name or
	// a dynamically registered function still needs name resolution.
	if tok.kind != tokQuotedIdent && p.funcResolver == nil {
		return false
	}
	_, ok := p.resolveScalarFuncName(tok)
	return ok
}

var functionSQLTypes = map[string]string{
	"BIGINT": "BIGINT", "INT8": "BIGINT",
	"INT": "INTEGER", "INTEGER": "INTEGER", "INT4": "INTEGER", "SMALLINT": "INTEGER", "INT2": "INTEGER",
	"DOUBLE": "DOUBLE", "DOUBLE PRECISION": "DOUBLE", "FLOAT8": "DOUBLE", "FLOAT": "DOUBLE", "NUMBER": "DOUBLE", "NUMERIC": "DOUBLE", "DECIMAL": "DOUBLE",
	"REAL": "REAL", "FLOAT4": "REAL",
	"TEXT": "TEXT", "STRING": "TEXT", "VARCHAR": "TEXT", "CHARACTER VARYING": "TEXT", "CHAR": "TEXT", "CHARACTER": "TEXT",
	"DATE": "TEXT", "TIME": "TEXT", "TIMESTAMP": "TEXT", "TIMESTAMPTZ": "TEXT", "UUID": "TEXT", "CITEXT": "TEXT", "REGDICTIONARY": "TEXT", "REGCONFIG": "TEXT",
	"BYTEA": "BYTEA", "BOOL": "BOOLEAN", "BOOLEAN": "BOOLEAN", "JSON": "JSONB", "JSONB": "JSONB",
	"VECTOR": "VECTOR", "SPARSEVEC": "SPARSEVEC", "DATERANGE": "DATERANGE", "TSVECTOR": "TSVECTOR", "TSQUERY": "TSQUERY", "VOID": "VOID",
}

func normalizeFunctionSQLType(raw string) (string, bool) {
	var buf [maxTypeNameLen]byte
	t, ok := functionSQLTypes[string(foldASCII(&buf, strings.TrimSpace(raw)))]
	return t, ok
}

func (p *Parser) lookupScalarFuncName(tok token) (string, bool) {
	return p.resolveScalarFuncNameMode(tok, false)
}

func (p *Parser) parseFunctionTypeName() (string, error) {
	return p.parseRoutineTypeName(false)
}

func (p *Parser) consumeRoutineTypeTail(base string, keepCanonical bool) string {
	switch {
	case equalFoldASCII(base, "DOUBLE") && tokenTextEqual(p.tok, "PRECISION"):
		p.advance()
		if keepCanonical {
			return "DOUBLE PRECISION"
		}
	case equalFoldASCII(base, "CHARACTER") && tokenTextEqual(p.tok, "VARYING"):
		p.advance()
		if keepCanonical {
			return "CHARACTER VARYING"
		}
		return "varchar"
	case (equalFoldASCII(base, "TIMESTAMP") || (!keepCanonical && equalFoldASCII(base, "TIME"))) &&
		p.tok.kind == tokIdent && (equalFoldASCII(p.tok.text, "WITH") || equalFoldASCII(p.tok.text, "WITHOUT")):
		p.advance()
		if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "TIME") {
			p.advance()
		}
		if p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "ZONE") {
			p.advance()
		}
		if keepCanonical {
			return "TIMESTAMPTZ"
		}
	}
	return base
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
	base = p.consumeRoutineTypeTail(base, true)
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

func (p *Parser) parseQualifiedRoutineName(what string) (schema, name string, pos int, err error) {
	name, pos, err = p.parseExtensionName(what)
	if err != nil {
		return "", "", pos, err
	}
	if p.tok.kind == tokDot {
		schema = name
		p.advance()
		name, pos, err = p.parseExtensionName(what + " after '.'")
		if err != nil {
			return "", "", pos, err
		}
	}
	return schema, name, pos, nil
}

// MaxProcedureParams matches PostgreSQL's 100-argument limit for procedures.
const MaxProcedureParams = 100

func (p *Parser) skipOptionalParamName(allowKeywordLead bool) {
	firstTok := p.tok
	peek := p.lx
	nextTok := peek.next()
	isNamed := (allowKeywordLead || firstTok.kind == tokIdent || firstTok.kind == tokQuotedIdent) &&
		nextTok.kind == tokIdent &&
		!tokenTextEqual(nextTok, "PRECISION") &&
		!tokenTextEqual(nextTok, "VARYING") &&
		!tokenTextEqual(nextTok, "WITH") &&
		!tokenTextEqual(nextTok, "WITHOUT") &&
		!tokenTextEqual(nextTok, "DEFAULT") &&
		(allowKeywordLead || (!tokenTextEqual(firstTok, "DOUBLE") && !tokenTextEqual(firstTok, "CHARACTER")))
	if isNamed {
		p.advance()
	}
}

func (p *Parser) parseRoutineParamList(procedure bool) ([]FunctionParam, error) {
	var params []FunctionParam
	if p.tok.kind != tokRParen {
		for {
			if procedure && len(params) >= MaxProcedureParams {
				return nil, p.errHere("CREATE PROCEDURE supports at most 100 arguments")
			}
			if !procedure && len(params) >= 8 {
				return nil, p.errHere("CREATE FUNCTION supports at most 8 arguments")
			}
			if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
				return nil, p.errHere("expected a parameter name or type")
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
					return nil, p.featureNotSupportedHere("variadic procedure arguments")
				}
				if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
					return nil, p.errHere("expected procedure parameter after mode")
				}
			} else if p.tok.kind == tokIdent && (tokenTextEqual(p.tok, "IN") || tokenTextEqual(p.tok, "VARIADIC")) {
				peek := p.lx
				if next := peek.next(); next.kind == tokIdent || next.kind == tokQuotedIdent {
					p.advance()
				}
			}
			firstTok := p.tok
			p.skipOptionalParamName(true)
			if p.tok.pos != firstTok.pos {
				param.Name = p.internToken(firstTok)
			}
			typ, err := p.parseRoutineTypeName(procedure)
			if err != nil {
				return nil, err
			}
			if typ == "REFCURSOR" && param.Mode == "" {
				return nil, p.featureNotSupportedHere("REFCURSOR requires OUT or INOUT")
			}
			param.Type = typ
			if p.tok.kind == tokEq || tokenTextEqual(p.tok, "DEFAULT") {
				if procedure {
					return nil, p.featureNotSupportedHere("procedure argument defaults")
				}
				p.advance()
				if _, err := p.parseScalarExpression(scalarSelect); err != nil {
					return nil, err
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
		return nil, err
	}
	return params, nil
}

func (p *Parser) parseCreateFunction(orReplace bool) error {
	procedure := tokenTextEqual(p.tok, "PROCEDURE")
	p.createFunc = CreateFunctionStmt{
		OrReplace: orReplace,
		Strict:    true,
		RawDDL:    p.lx.src,
	}
	p.advance() // FUNCTION

	schema, name, pos, err := p.parseQualifiedRoutineName("a function name")
	if err != nil {
		return err
	}
	p.createFunc.Schema, p.createFunc.Name, p.createFunc.Pos = schema, name, pos

	if err := p.expect(tokLParen, "'(' after function name"); err != nil {
		return err
	}
	params, err := p.parseRoutineParamList(procedure)
	if err != nil {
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
			lang := p.internLowerToken(p.tok)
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

		case tokenTextEqual(p.tok, "RETURNS"), tokenTextEqual(p.tok, "CALLED"):
			strict := tokenTextEqual(p.tok, "RETURNS")
			p.advance()
			if strict {
				if err := p.expectKeyword(kwNull, "NULL after RETURNS"); err != nil {
					return err
				}
			}
			if err := p.expectKeyword(kwOn, "ON after RETURNS NULL / CALLED"); err != nil {
				return err
			}
			if err := p.expectKeyword(kwNull, "NULL after ON"); err != nil {
				return err
			}
			if !tokenTextEqual(p.tok, "INPUT") {
				return p.errHere("expected INPUT after ON NULL")
			}
			p.advance()
			p.createFunc.Strict = strict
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

	exists, err := p.parseIfExists()
	if err != nil {
		return err
	}
	p.dropFunc.IfExists = exists

	schema, name, pos, err := p.parseQualifiedRoutineName("a function name")
	if err != nil {
		return err
	}
	p.dropFunc.Schema, p.dropFunc.Name, p.dropFunc.Pos = schema, name, pos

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
				p.skipOptionalParamName(false)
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

func (p *Parser) parseSetConfigStmt(name string, setPos int, local bool) error {
	p.setConfig = SetConfigStmt{Name: name, Local: local, Pos: setPos}
	if p.tok.kind == tokEq || p.atKeyword(kwTo) {
		p.advance()
	} else {
		return p.errHere("expected '=' or TO after configuration parameter name")
	}
	return p.parseSetConfigValue()
}

func (p *Parser) parseSetSessionGUC(setPos int, local bool) error {
	name := p.internLowerASCII(p.tok.text)
	p.advance()
	return p.parseSetConfigStmt(name, setPos, local)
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

func (p *Parser) parseConfigNamespaceParam() (string, error) {
	ns := p.internLowerToken(p.tok)
	p.advance() // ns
	p.advance() // '.'
	if p.tok.kind != tokIdent {
		return "", p.errfHere("expected parameter name after '%s.'", ns)
	}
	param := p.internLowerToken(p.tok)
	p.advance()
	return p.qualifiedName(ns, param, false), nil
}

func (p *Parser) parseSetHNSWConfig(setPos int, local bool) error {
	name, err := p.parseConfigNamespaceParam()
	if err != nil {
		return err
	}
	return p.parseSetConfigStmt(name, setPos, local)
}

func (p *Parser) setResetConfig(dst *Statement, name string, pos int) error {
	p.setConfig = SetConfigStmt{Name: name, Reset: true, Pos: pos}
	dst.Kind, dst.SetConfig = KindSetConfig, &p.setConfig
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
	if tokenTextEqual(p.tok, "ALL") {
		p.advance()
		return p.setResetConfig(dst, "all", resetPos)
	}
	if p.tok.kind == tokIdent && isSupportedConfigNamespace(p.tok.text) {
		peek := p.lx
		if peek.next().kind == tokDot {
			name, err := p.parseConfigNamespaceParam()
			if err != nil {
				return err
			}
			return p.setResetConfig(dst, name, resetPos)
		}
	}
	if p.tok.kind == tokIdent && isSupportedSessionGUC(p.tok.text) {
		name := p.internLowerASCII(p.tok.text)
		p.advance()
		return p.setResetConfig(dst, name, resetPos)
	}
	return p.featureNotSupportedHere("RESET is only supported for ROLE")
}

// CallStmt is a procedure invocation with positional input arguments.
type CallStmt struct {
	Schema, Name string
	Args         []Operand
	Params       int
}

func (p *Parser) parseCall(dst *Statement) error {
	p.advance()
	name, _, err := p.parseExtensionName("procedure name")
	if err != nil {
		return err
	}
	c := &CallStmt{Name: name}
	if p.tok.kind == tokDot {
		p.advance()
		c.Schema = c.Name
		c.Name, _, err = p.parseExtensionName("procedure name")
		if err != nil {
			return err
		}
	}
	if err = p.expect(tokLParen, "'(' after procedure name"); err != nil {
		return err
	}
	if p.tok.kind != tokRParen {
		for {
			if len(c.Args) >= MaxProcedureParams {
				return p.featureNotSupportedHere("procedures support at most 100 arguments")
			}
			var arg Operand
			if p.atKeyword(kwNull) {
				arg = Operand{Kind: OperandNull, Pos: p.tok.pos}
				p.advance()
			} else {
				negative := p.tok.kind == tokMinus
				if negative {
					p.advance()
					if p.tok.kind != tokNumber {
						return p.errHere("expected numeric literal")
					}
				}
				arg, err = p.parseOperand()
				if err != nil {
					return err
				}
				if negative {
					arg.Text = "-" + arg.Text
				}
			}
			c.Args = append(c.Args, arg)
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
	}
	if err = p.expect(tokRParen, "')' after CALL arguments"); err != nil {
		return err
	}
	c.Params = p.params
	dst.Kind, dst.Call = KindCall, c
	return p.expectEnd()
}
