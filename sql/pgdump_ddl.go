package sql

import "strings"

// CommentStmt is one parsed PostgreSQL COMMENT ON <object> IS <text|NULL> statement.
type CommentStmt struct {
	ObjectKind string // EXTENSION, TABLE, COLUMN, INDEX, FUNCTION, SEQUENCE, VIEW, MATERIALIZED VIEW, CONSTRAINT, SCHEMA, DATABASE, TYPE
	ObjectName string
	TableName  string // set for COLUMN (schema-stripped table) and CONSTRAINT ... ON <table>
	Text       string
	IsNull     bool
	Pos        int
}

// AlterOwnerStmt is one parsed ALTER FUNCTION|VIEW|MATERIALIZED VIEW ... OWNER TO <role> statement.
type AlterOwnerStmt struct {
	ObjectKind string // FUNCTION, VIEW, MATERIALIZED VIEW
	ObjectName string
	Owner      string
	IfExists   bool
	Pos        int
}

// isPublicSchemaToken reports whether tok names the default PostgreSQL "public"
// schema (unquoted case-insensitively or double-quoted as exact lowercase "public").
func isPublicSchemaToken(tok token) bool {
	if tok.kind == tokIdent {
		return equalFoldASCII(tok.text, "public")
	}
	return tok.kind == tokQuotedIdent && tok.text == "public"
}

// isSupportedSessionGUC reports whether name is a standard PostgreSQL session
// GUC accepted by SET / RESET in embedded SQL (including all standard pg_dump
// preamble settings).
func isSupportedSessionGUC(name string) bool {
	if len(name) < 4 || len(name) > 40 {
		return false
	}
	switch name[0] | 0x20 {
	case 'a':
		return equalFoldASCII(name, "application_name")
	case 'b':
		return equalFoldASCII(name, "bytea_output")
	case 'c':
		return equalFoldASCII(name, "client_encoding") ||
			equalFoldASCII(name, "check_function_bodies") ||
			equalFoldASCII(name, "client_min_messages")
	case 'd':
		return equalFoldASCII(name, "default_tablespace") ||
			equalFoldASCII(name, "default_table_access_method") ||
			equalFoldASCII(name, "default_transaction_isolation") ||
			equalFoldASCII(name, "default_transaction_read_only") ||
			equalFoldASCII(name, "datestyle")
	case 'e':
		return equalFoldASCII(name, "extra_float_digits")
	case 'i':
		return equalFoldASCII(name, "idle_in_transaction_session_timeout") ||
			equalFoldASCII(name, "idle_session_timeout") ||
			equalFoldASCII(name, "intervalstyle")
	case 'l':
		return equalFoldASCII(name, "lock_timeout")
	case 'r':
		return equalFoldASCII(name, "row_security")
	case 's':
		return equalFoldASCII(name, "statement_timeout") ||
			equalFoldASCII(name, "standard_conforming_strings") ||
			equalFoldASCII(name, "search_path") ||
			equalFoldASCII(name, "synchronous_commit")
	case 't':
		return equalFoldASCII(name, "timezone") ||
			equalFoldASCII(name, "transaction_timeout")
	case 'x':
		return equalFoldASCII(name, "xmloption")
	}
	return false
}

// parseComment parses:
//
//	COMMENT ON EXTENSION|TABLE|COLUMN|INDEX|FUNCTION|SEQUENCE|VIEW|MATERIALIZED VIEW|SCHEMA|DATABASE|TYPE|CONSTRAINT ... IS ('...' | NULL)
func (p *Parser) parseComment(dst *Statement) error {
	p.comment = CommentStmt{Pos: p.tok.pos}
	dst.Kind, dst.Comment = KindComment, &p.comment
	p.advance() // COMMENT
	if err := p.expectKeyword(kwOn, "ON after COMMENT"); err != nil {
		return err
	}

	var objKind string
	switch {
	case tokenTextEqual(p.tok, "EXTENSION"):
		objKind = "EXTENSION"
		p.advance()
	case p.atKeyword(kwTable):
		objKind = "TABLE"
		p.advance()
	case tokenTextEqual(p.tok, "COLUMN"):
		objKind = "COLUMN"
		p.advance()
	case p.atKeyword(kwIndex):
		objKind = "INDEX"
		p.advance()
	case tokenTextEqual(p.tok, "FUNCTION"):
		objKind = "FUNCTION"
		p.advance()
	case tokenTextEqual(p.tok, "SEQUENCE"):
		objKind = "SEQUENCE"
		p.advance()
	case p.atKeyword(kwView):
		objKind = "VIEW"
		p.advance()
	case p.atKeyword(kwMaterialized):
		p.advance()
		if err := p.expectKeyword(kwView, "VIEW after MATERIALIZED"); err != nil {
			return err
		}
		objKind = "MATERIALIZED VIEW"
	case tokenTextEqual(p.tok, "CONSTRAINT"):
		objKind = "CONSTRAINT"
		p.advance()
	case tokenTextEqual(p.tok, "SCHEMA"):
		objKind = "SCHEMA"
		p.advance()
	case tokenTextEqual(p.tok, "DATABASE"):
		objKind = "DATABASE"
		p.advance()
	case tokenTextEqual(p.tok, "TYPE"):
		objKind = "TYPE"
		p.advance()
	default:
		return p.errHere("expected object kind (EXTENSION, TABLE, COLUMN, INDEX, FUNCTION, SEQUENCE, VIEW, CONSTRAINT, SCHEMA, DATABASE, or TYPE) after COMMENT ON")
	}
	p.comment.ObjectKind = objKind

	switch objKind {
	case "COLUMN":
		// [schema.]table.column
		parts, err := p.parseDottedObjectName(2, 3, "a column target ([schema.]table.column)")
		if err != nil {
			return err
		}
		if len(parts) == 3 {
			p.comment.TableName = parts[1]
			p.comment.ObjectName = parts[2]
		} else {
			p.comment.TableName = parts[0]
			p.comment.ObjectName = parts[1]
		}
	case "CONSTRAINT":
		cname, err := p.parseAliasName("a constraint name")
		if err != nil {
			return err
		}
		p.comment.ObjectName = cname
		if err := p.expectKeyword(kwOn, "ON after constraint name"); err != nil {
			return err
		}
		tbl, _, err := p.parseCollectionName()
		if err != nil {
			return err
		}
		p.comment.TableName = tbl
	case "FUNCTION":
		parts, err := p.parseDottedObjectName(1, 2, "a function name")
		if err != nil {
			return err
		}
		p.comment.ObjectName = parts[len(parts)-1]
		if p.tok.kind == tokLParen {
			if err := p.skipFunctionSignatureParens(); err != nil {
				return err
			}
		}
	default:
		parts, err := p.parseDottedObjectName(1, 2, "an object name")
		if err != nil {
			return err
		}
		p.comment.ObjectName = parts[len(parts)-1]
	}

	if err := p.expectKeyword(kwIs, "IS in COMMENT ON"); err != nil {
		return err
	}
	switch {
	case p.atKeyword(kwNull):
		p.comment.IsNull = true
		p.advance()
	case p.tok.kind == tokString:
		p.comment.Text = p.internToken(p.tok)
		p.advance()
	default:
		return p.errHere("expected string literal or NULL after IS in COMMENT ON")
	}
	return p.expectEnd()
}

func (p *Parser) parseDottedObjectName(minParts, maxParts int, what string) ([]string, error) {
	var parts [3]string
	n := 0
	for {
		name, _, err := p.parseExtensionName(what)
		if err != nil {
			return nil, err
		}
		if n >= maxParts {
			return nil, p.errfHere("too many qualifiers for %s", what)
		}
		parts[n] = name
		n++
		if p.tok.kind != tokDot {
			break
		}
		p.advance()
	}
	if n < minParts {
		return nil, p.errfHere("expected %s", what)
	}
	out := p.names.allocDirty(n)
	copy(out, parts[:n])
	return out, nil
}

// skipFunctionSignatureParens parses and validates an optional PostgreSQL
// function argument-type signature `( [IN|OUT|INOUT|VARIADIC] [name] type, ... )`
// used in ALTER FUNCTION ... OWNER TO and COMMENT ON FUNCTION ... IS.
func (p *Parser) skipFunctionSignatureParens() error {
	if err := p.expect(tokLParen, "'(' for function signature"); err != nil {
		return err
	}
	if p.tok.kind != tokRParen {
		for {
			if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
				return p.errHere("expected a parameter name or type in function signature")
			}
			// Optional parameter mode.
			if p.tok.kind == tokIdent && (tokenTextEqual(p.tok, "IN") || tokenTextEqual(p.tok, "OUT") || tokenTextEqual(p.tok, "INOUT") || tokenTextEqual(p.tok, "VARIADIC")) {
				peek := p.lx
				next := peek.next()
				if next.kind == tokIdent || next.kind == tokQuotedIdent {
					p.advance()
				}
			}
			// Optional parameter name before type (e.g. `input_text text` or `raw_kind public.citext`).
			firstTok := p.tok
			peek := p.lx
			nextTok := peek.next()
			isNamed := (firstTok.kind == tokIdent || firstTok.kind == tokQuotedIdent) &&
				nextTok.kind == tokIdent &&
				!tokenTextEqual(nextTok, "PRECISION") &&
				!tokenTextEqual(nextTok, "VARYING") &&
				!tokenTextEqual(nextTok, "WITH") &&
				!tokenTextEqual(nextTok, "WITHOUT") &&
				!tokenTextEqual(firstTok, "DOUBLE") &&
				!tokenTextEqual(firstTok, "CHARACTER")
			if isNamed {
				p.advance()
			}
			if _, err := p.parseFunctionTypeName(); err != nil {
				return err
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
	}
	return p.expect(tokRParen, "')' after function signature")
}

// parseAlterOwner parses:
//
//	ALTER FUNCTION [schema.]name([argtypes...]) OWNER TO <role>
//	ALTER VIEW [IF EXISTS] [schema.]name OWNER TO <role>
//	ALTER MATERIALIZED VIEW [IF EXISTS] [schema.]name OWNER TO <role>
func (p *Parser) parseAlterOwner(dst *Statement, objectKind string) error {
	p.alterOwner = AlterOwnerStmt{
		ObjectKind: objectKind,
		Pos:        p.tok.pos,
	}
	dst.Kind, dst.AlterOwner = KindAlterOwner, &p.alterOwner

	if objectKind != "FUNCTION" && p.acceptKeyword(kwIf) {
		if err := p.expectKeyword(kwExists, "EXISTS after IF"); err != nil {
			return err
		}
		p.alterOwner.IfExists = true
	}

	parts, err := p.parseDottedObjectName(1, 2, "an object name")
	if err != nil {
		return err
	}
	if len(parts) == 2 && !strings.EqualFold(parts[0], "public") {
		return p.errHere("qualified names outside public are not supported")
	}
	p.alterOwner.ObjectName = parts[len(parts)-1]

	if objectKind == "FUNCTION" && p.tok.kind == tokLParen {
		if err := p.skipFunctionSignatureParens(); err != nil {
			return err
		}
	}

	if !tokenTextEqual(p.tok, "OWNER") {
		return p.featureNotSupportedHere("ALTER " + objectKind + " only supports OWNER TO")
	}
	p.advance() // OWNER
	if err := p.expectKeyword(kwTo, "TO after OWNER"); err != nil {
		return err
	}
	owner, err := p.parseOwnerRoleTarget()
	if err != nil {
		return err
	}
	p.alterOwner.Owner = owner
	return p.expectEnd()
}

func (p *Parser) parseOwnerRoleTarget() (string, error) {
	if tokenTextEqual(p.tok, "CURRENT_USER") || tokenTextEqual(p.tok, "CURRENT_ROLE") || tokenTextEqual(p.tok, "SESSION_USER") {
		name := p.internString(strings.ToLower(p.tok.text))
		p.advance()
		return name, nil
	}
	role, _, err := p.parseRoleName("a role name", false)
	return role, err
}
