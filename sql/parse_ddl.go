package sql

import "strings"

// Parsing CREATE TABLE, CREATE INDEX, and bounded ALTER TABLE.
//
// The grammar:
//
//	create-table = "CREATE" "TABLE" [ "IF" "NOT" "EXISTS" ] name
//	               [ "(" table-item { "," table-item } ")" ] ;
//	table-item   = column-def | "PRIMARY" "KEY" "(" path { "," path } ")" ;
//	column-def   = path type-name { column-constraint } ;
//	column-constraint = "NOT" "NULL" | "NULL" | "PRIMARY" "KEY" ;
//
//	create-index = "CREATE" [ "UNIQUE" ] "INDEX"
//	               [ "IF" "NOT" "EXISTS" ] [ name ]
//	               "ON" name "(" path { "," path } ")" ;
//
// Type names are matched case-insensitively against a table of spellings rather
// than through the keyword enum. Type names are not clause keywords: they appear
// in exactly one position, they are numerous, and reserving twenty-five more
// words would take twenty-five plausible JSON field names away from every
// SELECT in the dialect to buy nothing. Folding the identifier text at the one
// place a type is expected costs a compare and reserves nothing.

// parseCreate parses a CREATE statement of either kind. The current token is
// CREATE.
func (p *Parser) parseCreate(dst *Statement) error {
	p.advance() // CREATE
	switch {
	case p.acceptKeyword(kwTable):
		dst.Kind, dst.CreateTable = KindCreateTable, &p.tbl
		return p.parseCreateTable()
	case tokenTextEqual(p.tok, "TEMP"), tokenTextEqual(p.tok, "TEMPORARY"),
		tokenTextEqual(p.tok, "LOCAL"), tokenTextEqual(p.tok, "GLOBAL"):
		return p.parseCreateTemporary(dst)
	case p.atKeyword(kwIndex):
		p.advance()
		dst.Kind, dst.CreateIndex = KindCreateIndex, &p.idx
		return p.parseCreateIndex(false)
	case p.atKeyword(kwUnique):
		p.advance()
		if err := p.expectKeyword(kwIndex, "INDEX after UNIQUE"); err != nil {
			return err
		}
		dst.Kind, dst.CreateIndex = KindCreateIndex, &p.idx
		return p.parseCreateIndex(true)
	case p.atKeyword(kwView):
		p.advance()
		dst.Kind, dst.CreateView = KindCreateView, &p.view
		return p.parseCreateView(-1, false)
	case tokenTextEqual(p.tok, "SEQUENCE"):
		dst.Kind, dst.CreateSequence = KindCreateSequence, &p.createSeq
		return p.parseCreateSequence()
	case tokenTextEqual(p.tok, "ROLE"):
		dst.Kind, dst.CreateRole = KindCreateRole, &p.createRole
		return p.parseCreateRole(false)
	case tokenTextEqual(p.tok, "USER"):
		dst.Kind, dst.CreateRole = KindCreateRole, &p.createRole
		return p.parseCreateRole(true)
	case tokenTextEqual(p.tok, "EXTENSION"):
		dst.Kind, dst.CreateExtension = KindCreateExtension, &p.createExt
		return p.parseCreateExtension()
	case tokenTextEqual(p.tok, "PROCEDURE"):
		dst.Kind, dst.CreateFunction = KindCreateProcedure, &p.createFunc
		return p.parseCreateFunction(false)
	case tokenTextEqual(p.tok, "TRIGGER"):
		return p.parseCreateTrigger(dst, false)
	case tokenTextEqual(p.tok, "FUNCTION"):
		dst.Kind, dst.CreateFunction = KindCreateFunction, &p.createFunc
		return p.parseCreateFunction(false)
	case tokenTextEqual(p.tok, "PROPERTY"):
		dst.Kind, dst.CreatePropertyGraph = KindCreatePropertyGraph, &p.createGraph
		return p.parseCreatePropertyGraph()
	case p.atKeyword(kwMaterialized):
		position := p.tok.pos
		p.advance()
		if err := p.expectKeyword(kwView, "VIEW after MATERIALIZED"); err != nil {
			return err
		}
		dst.Kind, dst.CreateView = KindCreateView, &p.view
		return p.parseCreateView(position, false)
	case p.atKeyword(kwOr):
		p.advance() // OR
		if !tokenTextEqual(p.tok, "REPLACE") {
			return p.errHere("expected REPLACE after OR")
		}
		p.advance() // REPLACE
		if p.atKeyword(kwView) {
			p.advance() // VIEW
			dst.Kind, dst.CreateView = KindCreateView, &p.view
			return p.parseCreateView(-1, true)
		}
		if tokenTextEqual(p.tok, "PROCEDURE") {
			dst.Kind, dst.CreateFunction = KindCreateProcedure, &p.createFunc
			return p.parseCreateFunction(true)
		}
		if tokenTextEqual(p.tok, "TRIGGER") {
			return p.parseCreateTrigger(dst, true)
		}
		if tokenTextEqual(p.tok, "FUNCTION") {
			dst.Kind, dst.CreateFunction = KindCreateFunction, &p.createFunc
			return p.parseCreateFunction(true)
		}
		return p.featureNotSupportedHere(
			"CREATE OR REPLACE supports VIEW, FUNCTION, PROCEDURE and TRIGGER",
		)
	case tokenTextEqual(p.tok, "CONSTRAINT"), tokenTextEqual(p.tok, "EVENT"):
		p.advance()
		if !tokenTextEqual(p.tok, "TRIGGER") {
			return p.errHere("expected TRIGGER")
		}
		return p.featureNotSupportedHere("constraint and event triggers are unsupported")
	case p.tok.kind == tokIdent && isUnsupportedCreateObject(p.tok.text):
		return p.featureNotSupportedHere(
			"CREATE " + asciiUpper(p.tok.text) + " is not supported",
		)
	}
	return p.errHere("expected TABLE, INDEX, VIEW, or MATERIALIZED VIEW after CREATE")
}

func isUnsupportedCreateObject(name string) bool {
	switch asciiUpper(name) {
	case "SCHEMA", "TYPE", "DOMAIN", "PROCEDURE",
		"POLICY", "DATABASE",
		"PUBLICATION", "SUBSCRIPTION", "TABLESPACE", "COLLATION",
		"AGGREGATE", "OPERATOR", "RULE", "SERVER", "FOREIGN", "UNLOGGED":
		return true
	}
	return false
}

func (p *Parser) parseCreateTemporary(dst *Statement) error {
	if tokenTextEqual(p.tok, "LOCAL") || tokenTextEqual(p.tok, "GLOBAL") {
		p.advance()
		if !tokenTextEqual(p.tok, "TEMP") && !tokenTextEqual(p.tok, "TEMPORARY") {
			return p.errHere("expected TEMP or TEMPORARY after LOCAL or GLOBAL")
		}
	}
	p.advance() // TEMP or TEMPORARY
	if tokenTextEqual(p.tok, "PROPERTY") {
		dst.Kind, dst.CreatePropertyGraph = KindCreatePropertyGraph, &p.createGraph
		if err := p.parseCreatePropertyGraph(); err != nil {
			return err
		}
		p.createGraph.Temporary = true
		return nil
	}
	if p.acceptKeyword(kwTable) {
		dst.Kind, dst.CreateTable = KindCreateTable, &p.tbl
		return p.parseCreateTableWithTemporary(true)
	}
	if p.atKeyword(kwView) || tokenTextEqual(p.tok, "SEQUENCE") {
		return p.featureNotSupportedHere("CREATE TEMPORARY " + asciiUpper(p.tok.text) + " is not supported")
	}
	return p.errHere("expected TABLE after TEMPORARY")
}

func qualifySchemaTable(schema, table string) string {
	if equalFoldASCII(schema, "pg_catalog") {
		return "pg_catalog." + strings.ToLower(table)
	}
	if equalFoldASCII(schema, "information_schema") {
		return "information_schema." + strings.ToLower(table)
	}
	return "pg_temp." + table
}

func asciiUpper(s string) string {
	hasLower := false
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'a' && c <= 'z' {
			hasLower = true
			break
		}
	}
	if !hasLower {
		return s
	}
	var buf [64]byte
	var b []byte
	if len(s) <= len(buf) {
		b = buf[:len(s)]
	} else {
		b = make([]byte, len(s))
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		b[i] = c
	}
	return string(b)
}

// parseAlterTable accepts the additive PostgreSQL spelling
//
//	ALTER TABLE name ADD [COLUMN] [IF NOT EXISTS] column type [NULL|NOT NULL]
//
// Other ALTER actions are refused precisely. Adding one field is enough to use
// the ordinary replicated shadow-copy pipeline: existing documents are checked
// against the target schema before its catalog generation is activated.
func (p *Parser) parseAlter(dst *Statement) error {
	pos := p.tok.pos
	p.advance() // ALTER
	switch {
	case tokenTextEqual(p.tok, "SYSTEM"):
		return p.parseAlterSystem(dst, pos)
	case tokenTextEqual(p.tok, "DATABASE"):
		return p.parseAlterDatabase(dst, pos)
	case p.acceptKeyword(kwTable):
		dst.Kind, dst.AlterTable = KindAlterTable, &p.alter
		return p.parseAlterTableBody()
	case tokenTextEqual(p.tok, "SEQUENCE"):
		dst.Kind, dst.AlterSequence = KindAlterSequence, &p.alterSeq
		return p.parseAlterSequence()
	case tokenTextEqual(p.tok, "ROLE"), tokenTextEqual(p.tok, "USER"):
		peek := p.lx
		if name := peek.next(); name.kind == tokIdent && name.kw == kwAll {
			p.advance() // ROLE
			p.advance() // ALL
			return p.parseAlterRoleSetting(dst, "", pos)
		} else if after := peek.next(); after.kind == tokIdent &&
			(strings.EqualFold(after.text, "IN") || strings.EqualFold(after.text, "SET") || strings.EqualFold(after.text, "RESET")) {
			p.advance() // ROLE
			role, _, err := p.parseRoleName("a role name", false)
			if err != nil {
				return err
			}
			return p.parseAlterRoleSetting(dst, role, pos)
		}
		dst.Kind, dst.AlterRole = KindAlterRole, &p.alterRole
		return p.parseAlterRole()
	case tokenTextEqual(p.tok, "FUNCTION"):
		p.advance()
		return p.parseAlterOwner(dst, "FUNCTION")
	case p.atKeyword(kwView):
		p.advance()
		return p.parseAlterOwner(dst, "VIEW")
	case p.atKeyword(kwMaterialized):
		p.advance()
		if err := p.expectKeyword(kwView, "VIEW after MATERIALIZED"); err != nil {
			return err
		}
		return p.parseAlterOwner(dst, "MATERIALIZED VIEW")
	default:
		return p.featureNotSupportedHere("ALTER supports TABLE, SEQUENCE, ROLE, FUNCTION, and VIEW in the bounded catalog subset")
	}
}

// --- shared ------------------------------------------------------------------

// maxIndexColumns bounds a compound index's and a primary key's path count. It
// is the engine's own store.MaxIndexColumns, restated here rather than imported
// so this package keeps depending on nothing outside the standard library, and
// so the rejection carries a position; store.CompileExactIndex enforces the
// same bound without one.
const maxIndexColumns = 8

func (p *Parser) parseIfExists() (bool, error) {
	if !p.acceptKeyword(kwIf) {
		return false, nil
	}
	if err := p.expectKeyword(kwExists, "EXISTS after IF"); err != nil {
		return false, err
	}
	return true, nil
}

func (p *Parser) trimmedSlice(start, end int) string {
	if start >= 0 && end >= start && end <= len(p.lx.src) {
		return strings.TrimSpace(p.lx.src[start:end])
	}
	return ""
}

func (p *Parser) parseParenthesizedWhereExpr(openMsg, closeMsg string) (*Expr, string, error) {
	if err := p.expect(tokLParen, openMsg); err != nil {
		return nil, "", err
	}
	start := p.tok.pos
	expr, err := p.parseExpr(ctxWhere)
	if err != nil {
		return nil, "", err
	}
	end := p.tok.pos
	if err := p.expect(tokRParen, closeMsg); err != nil {
		return nil, "", err
	}
	return expr, p.trimmedSlice(start, end), nil
}

func (p *Parser) parseDefaultExpr(col *ColumnDef) error {
	defStart := p.tok.pos
	defExpr, err := p.parseScalarExpression(scalarSelect)
	if err != nil {
		return err
	}
	col.HasDefault = true
	col.DefaultExpr = defExpr
	col.DefaultSQL = p.trimmedSlice(defStart, p.tok.pos)
	return nil
}

func (p *Parser) parseIfNotExists() (bool, error) {
	if !p.acceptKeyword(kwIf) {
		return false, nil
	}
	if err := p.expectKeyword(kwNot, "NOT after IF"); err != nil {
		return false, err
	}
	if err := p.expectKeyword(kwExists, "EXISTS after IF NOT"); err != nil {
		return false, err
	}
	return true, nil
}

// foldASCII upper-cases an ASCII identifier into buf for type-name matching,
// and answers the folded bytes.
//
// It is deliberately not strings.ToUpper, and the result is deliberately []byte
// rather than string: both of those allocate one string per token, and every
// caller here feeds the result straight into a switch, where `switch
// string(b)` is recognized by the compiler and copies nothing. A spelling
// longer than any type name is returned unfolded, because no fold could make it
// match one, and a fold that overran the buffer would be a bug rather than a
// slow path.
func foldASCII(buf *[maxTypeNameLen]byte, s string) []byte {
	if len(s) > len(buf) {
		return nil
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		buf[i] = c
	}
	return buf[:len(s)]
}

// maxTypeNameLen bounds foldASCII's stack buffer. It is the longest spelling
// jsonTypeOf, refusedTypeReason, or rejectTableConstraint can match.
const maxTypeNameLen = 12 // TIMESTAMPTZ, VARBINARY, CHARACTER, REFERENCES
