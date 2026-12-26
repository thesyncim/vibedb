package sql

import (
	"strconv"
	"strings"
)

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

func (p *Parser) parseAlterTableBody() error {
	p.alter = AlterTableStmt{}
	p.ddlPaths.rewind()
	p.ddlAlterOps = p.ddlAlterOps[:0]
	if p.acceptKeyword(kwIf) {
		if err := p.expectKeyword(kwExists, "EXISTS after IF"); err != nil {
			return err
		}
		p.alter.TableIfExists = true
		p.alter.IfExists = true
	}
	if tokenTextEqual(p.tok, "ONLY") {
		p.alter.Only = true
		p.advance()
	}
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.alter.Table, p.alter.Pos = name, pos
	p.out = &p.sel
	*p.out = SelectStmt{}
	p.beginFilter(name, pos)

	if tokenTextEqual(p.tok, "RENAME") {
		op, err := p.parseAlterRenameOp()
		if err != nil {
			return err
		}
		p.alter.inlineAction[0] = op
		p.alter.Actions = p.alter.inlineAction[:1]
		p.mirrorPrimaryAlterOp(op)
		if err := p.expectEnd(); err != nil {
			return err
		}
		return p.resolveDefinitionPaths()
	}

	var actions []AlterTableOp
	for {
		if tokenTextEqual(p.tok, "RENAME") {
			return p.errHere("ALTER TABLE RENAME cannot be combined with other actions")
		}
		op, err := p.parseAlterTableOp()
		if err != nil {
			return err
		}
		if len(actions) == 0 {
			p.alter.inlineAction[0] = op
			actions = p.alter.inlineAction[:1]
		} else {
			if len(actions) == 1 {
				// Detach from inlineAction[0] before growing in the reusable slab.
				grown := append(p.ddlAlterOps[:0], actions[0])
				actions = grown
			}
			actions = append(actions, op)
			p.ddlAlterOps = actions
			if len(actions) > maxClauseItems {
				return p.errfAt(op.Pos, "ALTER TABLE may contain at most %d actions", maxClauseItems)
			}
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	p.alter.Actions = actions
	p.mirrorPrimaryAlterOp(actions[0])
	if err := p.expectEnd(); err != nil {
		return err
	}
	return p.resolveDefinitionPaths()
}

func (p *Parser) mirrorPrimaryAlterOp(op AlterTableOp) {
	p.alter.Action = op.Action
	p.alter.Column = op.Column
	p.alter.ForeignKey = op.ForeignKey
	p.alter.Exclude = op.Exclude
	p.alter.PrimaryKey = op.PrimaryKey
	p.alter.UniqueColumns = op.UniqueColumns
	p.alter.OldName = op.OldName
	p.alter.NewName = op.NewName
	p.alter.UsingExpr = op.UsingExpr
	p.alter.UsingSQL = op.UsingSQL
	p.alter.PartitionChild = op.PartitionChild
	p.alter.PartitionBound = op.PartitionBound
	p.alter.ExpireBefore = op.ExpireBefore
	p.alter.IfNotExists = op.IfNotExists
	p.alter.IfExists = p.alter.TableIfExists || op.IfExists
}

func (p *Parser) parseAlterRenameOp() (AlterTableOp, error) {
	op := AlterTableOp{Pos: p.tok.pos}
	p.advance() // RENAME
	if tokenTextEqual(p.tok, "TO") {
		p.advance()
		newTable, _, err := p.parseTableName()
		if err != nil {
			return op, err
		}
		op.Action = AlterRenameTable
		op.NewName = newTable
		return op, nil
	}
	if tokenTextEqual(p.tok, "CONSTRAINT") {
		p.advance()
		oldName, err := p.parseAliasName("a constraint name")
		if err != nil {
			return op, err
		}
		if !tokenTextEqual(p.tok, "TO") {
			return op, p.errHere("expected TO in RENAME CONSTRAINT")
		}
		p.advance()
		newName, err := p.parseAliasName("a new constraint name")
		if err != nil {
			return op, err
		}
		op.Action = AlterRenameConstraint
		op.OldName = oldName
		op.NewName = newName
		return op, nil
	}
	if tokenTextEqual(p.tok, "COLUMN") {
		p.advance()
	}
	colPos := p.tok.pos
	path, err := p.parsePath(false)
	if err != nil {
		return op, err
	}
	if !tokenTextEqual(p.tok, "TO") {
		return op, p.errHere("expected TO in RENAME COLUMN")
	}
	p.advance()
	newCol, err := p.parseAliasName("a new column name")
	if err != nil {
		return op, err
	}
	op.Action = AlterRenameColumn
	op.Column = ColumnDef{Path: path, Pos: colPos}
	op.NewName = newCol
	return op, nil
}

func (p *Parser) parseAlterTableOp() (AlterTableOp, error) {
	op := AlterTableOp{Pos: p.tok.pos}
	switch {
	case tokenTextEqual(p.tok, "ADD"):
		p.advance()
		if tokenTextEqual(p.tok, "CONSTRAINT") {
			p.advance()
			cname, err := p.parseAliasName("a constraint name")
			if err != nil {
				return op, err
			}
			return p.parseAlterAddConstraintOp(op.Pos, cname)
		}
		if p.atKeyword(kwPrimary) || p.atKeyword(kwUnique) || tokenTextEqual(p.tok, "CHECK") || tokenTextEqual(p.tok, "FOREIGN") || tokenTextEqual(p.tok, "EXCLUDE") {
			return p.parseAlterAddConstraintOp(op.Pos, "")
		}
		if tokenTextEqual(p.tok, "COLUMN") {
			p.advance()
		}
		exists, err := p.parseIfNotExists()
		if err != nil {
			return op, err
		}
		op.Action = AlterAddColumn
		op.IfNotExists = exists
		column, err := p.parseColumnDef()
		if err != nil {
			return op, err
		}
		if column.PrimaryKey {
			return op, p.errAt(column.Pos, "ALTER TABLE cannot add a PRIMARY KEY: changing document identity requires a separately coordinated table migration")
		}
		op.Column = column
		return op, nil

	case p.atKeyword(kwDrop):
		p.advance()
		if tokenTextEqual(p.tok, "CONSTRAINT") {
			p.advance()
			if p.acceptKeyword(kwIf) {
				if err := p.expectKeyword(kwExists, "EXISTS after IF"); err != nil {
					return op, err
				}
				op.IfExists = true
			}
			cname, err := p.parseAliasName("a constraint name")
			if err != nil {
				return op, err
			}
			op.Action = AlterDropConstraint
			op.NewName = cname
			_ = p.acceptDropBehavior()
			return op, nil
		}
		if tokenTextEqual(p.tok, "COLUMN") {
			p.advance()
		}
		if p.acceptKeyword(kwIf) {
			if err := p.expectKeyword(kwExists, "EXISTS after IF"); err != nil {
				return op, err
			}
			op.IfExists = true
		}
		colPos := p.tok.pos
		path, err := p.parsePath(false)
		if err != nil {
			return op, err
		}
		if p.acceptDropBehavior() == dropCascade {
			return op, p.featureNotSupportedHere("ALTER TABLE DROP COLUMN CASCADE is not supported")
		}
		op.Action = AlterDropColumn
		op.Column = ColumnDef{Path: path, Pos: colPos}
		return op, nil

	case tokenTextEqual(p.tok, "ALTER"):
		p.advance()
		if tokenTextEqual(p.tok, "COLUMN") {
			p.advance()
		}
		colPos := p.tok.pos
		path, err := p.parsePath(false)
		if err != nil {
			return op, err
		}
		op.Column = ColumnDef{Path: path, Pos: colPos}
		switch {
		case p.atKeyword(kwSet):
			p.advance()
			if p.atKeyword(kwNot) {
				p.advance()
				if err := p.expectKeyword(kwNull, "NULL after SET NOT"); err != nil {
					return op, err
				}
				op.Action = AlterSetNotNull
			} else if p.atKeyword(kwDefault) {
				p.advance()
				defStart := p.tok.pos
				defExpr, err := p.parseScalarExpression(scalarSelect)
				if err != nil {
					return op, err
				}
				defEnd := p.tok.pos
				op.Action = AlterSetDefault
				op.Column.HasDefault = true
				op.Column.DefaultExpr = defExpr
				if defStart >= 0 && defEnd >= defStart && defEnd <= len(p.lx.src) {
					op.Column.DefaultSQL = strings.TrimSpace(p.lx.src[defStart:defEnd])
				}
			} else if tokenTextEqual(p.tok, "DATA") {
				p.advance()
				if !tokenTextEqual(p.tok, "TYPE") {
					return op, p.errHere("expected TYPE after SET DATA")
				}
				p.advance()
				kind, _, exactNumeric, sqlType, vectorDim, err := p.parseColumnTypeWithSerial()
				if err != nil {
					return op, err
				}
				op.Action = AlterSetType
				op.Column.Type = kind
				op.Column.ExactNumeric = exactNumeric
				op.Column.SQLType = sqlType
				op.Column.VectorDim = vectorDim
				if err := p.parseAlterTypeUsingClause(&op); err != nil {
					return op, err
				}
			} else {
				return op, p.errHere("expected NOT NULL, DEFAULT, or DATA TYPE after SET")
			}
		case p.atKeyword(kwDrop):
			p.advance()
			if p.atKeyword(kwNot) {
				p.advance()
				if err := p.expectKeyword(kwNull, "NULL after DROP NOT"); err != nil {
					return op, err
				}
				op.Action = AlterDropNotNull
			} else if p.atKeyword(kwDefault) {
				p.advance()
				op.Action = AlterDropDefault
			} else {
				return op, p.errHere("expected NOT NULL or DEFAULT after DROP")
			}
		case tokenTextEqual(p.tok, "TYPE"):
			p.advance()
			kind, _, exactNumeric, sqlType, vectorDim, err := p.parseColumnTypeWithSerial()
			if err != nil {
				return op, err
			}
			op.Action = AlterSetType
			op.Column.Type = kind
			op.Column.ExactNumeric = exactNumeric
			op.Column.SQLType = sqlType
			op.Column.VectorDim = vectorDim
			if err := p.parseAlterTypeUsingClause(&op); err != nil {
				return op, err
			}
		default:
			return op, p.errHere("expected SET, DROP, or TYPE after ALTER COLUMN")
		}
		return op, nil

	case tokenTextEqual(p.tok, "OWNER"):
		p.advance() // OWNER
		if err := p.expectKeyword(kwTo, "TO after OWNER"); err != nil {
			return op, err
		}
		owner, err := p.parseOwnerRoleTarget()
		if err != nil {
			return op, err
		}
		op.Action = AlterOwnerTo
		op.NewName = owner
		return op, nil

	case tokenTextEqual(p.tok, "ATTACH"):
		p.advance() // ATTACH
		if !tokenTextEqual(p.tok, "PARTITION") {
			return op, p.errHere("expected PARTITION after ATTACH")
		}
		p.advance() // PARTITION
		child, _, err := p.parseTableName()
		if err != nil {
			return op, err
		}
		spec, err := p.parseForValuesClause(p.alter.Table)
		if err != nil {
			return op, err
		}
		op.Action = AlterAttachPartition
		op.PartitionChild = child
		op.PartitionBound = spec
		return op, nil

	case tokenTextEqual(p.tok, "DETACH"):
		p.advance() // DETACH
		if !tokenTextEqual(p.tok, "PARTITION") {
			return op, p.errHere("expected PARTITION after DETACH")
		}
		p.advance() // PARTITION
		child, _, err := p.parseTableName()
		if err != nil {
			return op, err
		}
		if tokenTextEqual(p.tok, "CONCURRENTLY") {
			p.advance()
		}
		op.Action = AlterDetachPartition
		op.PartitionChild = child
		return op, nil

	case tokenTextEqual(p.tok, "EXPIRE"):
		p.advance() // EXPIRE
		if !tokenTextEqual(p.tok, "PARTITIONS") && !tokenTextEqual(p.tok, "PARTITION") {
			return op, p.errHere("expected PARTITIONS after EXPIRE")
		}
		p.advance() // PARTITIONS
		op.Action = AlterExpirePartitions
		if tokenTextEqual(p.tok, "BEFORE") {
			p.advance() // BEFORE
			cutoff, err := p.parsePartitionCutoffExpr()
			if err != nil {
				return op, err
			}
			op.ExpireBefore = cutoff
		}
		return op, nil

	case tokenTextEqual(p.tok, "SEAL"):
		p.advance() // SEAL
		op.Action = AlterSeal
		return op, nil

	case tokenTextEqual(p.tok, "ENABLE"), tokenTextEqual(p.tok, "DISABLE"):
		p.advance() // ENABLE / DISABLE
		if tokenTextEqual(p.tok, "REPLICA") || tokenTextEqual(p.tok, "ALWAYS") {
			p.advance()
		}
		if !tokenTextEqual(p.tok, "TRIGGER") {
			return op, p.featureNotSupportedHere("ALTER TABLE ENABLE/DISABLE is not supported")
		}
		p.advance() // TRIGGER
		if p.atKeyword(kwAll) || tokenTextEqual(p.tok, "USER") {
			p.advance()
		} else {
			if _, err := p.parseAliasName("trigger name"); err != nil {
				return op, err
			}
		}
		// An accepted directive would claim enforcement that no mutation
		// path implements. Reject the entire ALTER before catalog execution.
		return op, p.featureNotSupportedHere("ALTER TABLE ENABLE/DISABLE TRIGGER is not supported")

	default:
		return op, p.featureNotSupportedHere("ALTER TABLE supports ADD, DROP, ALTER COLUMN, RENAME, OWNER TO, ATTACH/DETACH PARTITION, EXPIRE PARTITIONS, and SEAL")
	}
}

func (p *Parser) parseAlterTypeUsingClause(op *AlterTableOp) error {
	if !p.atKeyword(kwUsing) {
		return nil
	}
	p.advance()
	usingStart := p.tok.pos
	usingExpr, err := p.parseScalarExpression(scalarSelect)
	if err != nil {
		return err
	}
	usingEnd := p.tok.pos
	op.UsingExpr = usingExpr
	if usingStart >= 0 && usingEnd >= usingStart && usingEnd <= len(p.lx.src) {
		op.UsingSQL = strings.TrimSpace(p.lx.src[usingStart:usingEnd])
	}
	return nil
}

func (p *Parser) parseAlterAddConstraintOp(pos int, constraintName string) (AlterTableOp, error) {
	op := AlterTableOp{
		Action:  AlterAddConstraint,
		NewName: constraintName,
		Pos:     pos,
	}
	switch {
	case p.atKeyword(kwPrimary):
		pkPaths, err := p.parsePrimaryKeyList(nil)
		if err != nil {
			return op, err
		}
		op.PrimaryKey = pkPaths
	case p.atKeyword(kwUnique):
		uPaths, err := p.parseColumnPathList("UNIQUE")
		if err != nil {
			return op, err
		}
		op.UniqueColumns = uPaths
	case tokenTextEqual(p.tok, "CHECK"):
		chk, chkSQL, err := p.parseCheckConstraint()
		if err != nil {
			return op, err
		}
		op.Column.CheckExpr = chk
		op.Column.CheckSQL = chkSQL
	case tokenTextEqual(p.tok, "FOREIGN"):
		fk, err := p.parseForeignKeyConstraint(constraintName)
		if err != nil {
			return op, err
		}
		op.ForeignKey = &fk
	case tokenTextEqual(p.tok, "EXCLUDE"):
		ex, err := p.parseExcludeConstraint(constraintName)
		if err != nil {
			return op, err
		}
		op.Exclude = &ex
	default:
		return op, p.errHere("expected PRIMARY KEY, UNIQUE, CHECK, FOREIGN KEY, or EXCLUDE in ADD CONSTRAINT")
	}
	return op, nil
}

// --- CREATE TABLE ------------------------------------------------------------

func (p *Parser) parseCreateTable() error {
	return p.parseCreateTableWithTemporary(false)
}

func (p *Parser) parseCreateTableWithTemporary(temporary bool) error {
	p.tbl = CreateTableStmt{}
	p.ddlPaths.rewind()
	p.ddlOptions = p.ddlOptions[:0]
	p.out = &p.sel
	*p.out = SelectStmt{}
	// The synthetic single range variable is what lets a column path be parsed
	// and resolved by the same code every other path in the dialect goes
	// through: "profile.tier" in a column list must mean the same thing it
	// means in a WHERE, and the only way to guarantee that is for it to be the
	// same resolution.
	exists, err := p.parseIfNotExists()
	if err != nil {
		return err
	}
	p.tbl.IfNotExists = exists
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	if strings.HasPrefix(name, "pg_temp.") {
		temporary = true
		name = strings.TrimPrefix(name, "pg_temp.")
	}
	p.tbl.Table, p.tbl.Pos, p.tbl.Temporary = name, pos, temporary
	hasOnCommit := false
	if p.atKeyword(kwOn) {
		action, onPos, err := p.parseOnCommitClause()
		if err != nil {
			return err
		}
		if !p.tbl.Temporary {
			return p.errAt(onPos, "ON COMMIT can only be used on temporary tables")
		}
		p.tbl.OnCommit = action
		hasOnCommit = true
	}
	if p.atKeyword(kwAs) {
		p.advance() // AS
		qPos := p.tok.pos
		p.out = &p.sel
		*p.out = SelectStmt{}
		if err := p.parseStatement(); err != nil {
			return err
		}
		p.tbl.AsQuery = &p.sel
		p.tbl.AsQuerySQL = p.internString(normalizedViewQuery(p.lx.src[qPos:]))
		return nil
	}
	if err := p.rejectAlias(); err != nil {
		return err
	}
	p.beginFilter(name, pos)
	if tokenTextEqual(p.tok, "PARTITION") {
		peek := p.lx
		if tokenTextEqual(peek.next(), "OF") {
			p.advance() // PARTITION
			p.advance() // OF
			parent, _, err := p.parseTableName()
			if err != nil {
				return err
			}
			spec, err := p.parseForValuesClause(parent)
			if err != nil {
				return err
			}
			p.tbl.PartitionOf = spec
		}
	}
	if p.tbl.PartitionOf == nil && !hasOnCommit && p.tok.kind == tokLParen {
		if err := p.parseTableItems(); err != nil {
			return err
		}
	}
	for {
		switch {
		case p.atKeyword(kwUsing):
			if p.tbl.AccessMethod != "" {
				return p.errHere("duplicate USING clause in CREATE TABLE")
			}
			p.advance() // USING
			method, err := p.parseAliasName("a table access method")
			if err != nil {
				return err
			}
			p.tbl.AccessMethod = p.internLowerASCII(method)
		case tokenTextEqual(p.tok, "PARTITION"):
			if p.tbl.PartitionOf != nil {
				return p.errHere("child partition cannot also declare PARTITION BY")
			}
			if p.tbl.PartitionBy != nil {
				return p.errHere("duplicate PARTITION BY clause in CREATE TABLE")
			}
			spec, err := p.parsePartitionByClause()
			if err != nil {
				return err
			}
			p.tbl.PartitionBy = spec
		case p.atKeyword(kwWith):
			if len(p.tbl.StorageOptions) != 0 {
				return p.errHere("duplicate WITH clause in CREATE TABLE")
			}
			params, err := p.parseWithParams()
			if err != nil {
				return err
			}
			opts := p.ddlOptions[:0]
			if cap(opts) < len(params) {
				opts = make([]TableOption, len(params))
			} else {
				opts = opts[:len(params)]
			}
			for i := range params {
				opts[i] = TableOption{
					Name:  params[i].Name,
					Value: params[i].Value,
					Pos:   params[i].Pos,
				}
			}
			p.ddlOptions = opts
			p.tbl.StorageOptions = opts
		case p.atKeyword(kwOn):
			if hasOnCommit {
				return p.errHere("ON COMMIT specified more than once in CREATE TABLE")
			}
			action, onPos, err := p.parseOnCommitClause()
			if err != nil {
				return err
			}
			if !p.tbl.Temporary {
				return p.errAt(onPos, "ON COMMIT can only be used on temporary tables")
			}
			p.tbl.OnCommit = action
			hasOnCommit = true
		default:
			goto tableDone
		}
	}
tableDone:
	if err := p.expectEnd(); err != nil {
		return err
	}
	if err := p.resolveDefinitionPaths(); err != nil {
		return err
	}
	return p.validateTable()
}

func (p *Parser) parsePartitionByClause() (*PartitionSpec, error) {
	pos := p.tok.pos
	p.advance() // PARTITION
	if err := p.expectKeyword(kwBy, "BY after PARTITION"); err != nil {
		return nil, err
	}
	if !tokenTextEqual(p.tok, "RANGE") {
		return nil, p.featureNotSupportedHere("only PARTITION BY RANGE is supported")
	}
	strategy := "RANGE"
	p.advance() // RANGE
	if err := p.expect(tokLParen, "'(' after PARTITION BY RANGE"); err != nil {
		return nil, err
	}
	col, err := p.parsePath(false)
	if err != nil {
		return nil, err
	}
	if len(col.Segments) == 0 {
		return nil, p.errAt(col.Pos, "PARTITION BY RANGE requires a column name")
	}
	if p.tok.kind == tokComma {
		return nil, p.featureNotSupportedHere("multi-column PARTITION BY RANGE is not supported")
	}
	if err := p.expect(tokRParen, "')' after partition key column"); err != nil {
		return nil, err
	}
	return &PartitionSpec{
		Strategy: strategy,
		Column:   col,
		Pos:      pos,
	}, nil
}

func (p *Parser) parseForValuesClause(parent string) (*PartitionOfSpec, error) {
	pos := p.tok.pos
	if !tokenTextEqual(p.tok, "FOR") {
		return nil, p.errHere("expected FOR VALUES after partition table name")
	}
	p.advance() // FOR
	if !p.atKeyword(kwValues) {
		return nil, p.errHere("expected VALUES after FOR")
	}
	p.advance() // VALUES
	spec := &PartitionOfSpec{
		Parent: parent,
		Pos:    pos,
	}
	if p.acceptKeyword(kwDefault) {
		spec.Default = true
		return spec, nil
	}
	if !p.acceptKeyword(kwFrom) {
		return nil, p.errHere("expected FROM (...) TO (...) or DEFAULT after FOR VALUES")
	}
	if err := p.expect(tokLParen, "'(' after FROM"); err != nil {
		return nil, err
	}
	fromBound, err := p.parsePartitionBound(true)
	if err != nil {
		return nil, err
	}
	if err := p.expect(tokRParen, "')' after FROM bound"); err != nil {
		return nil, err
	}
	if err := p.expectKeyword(kwTo, "TO after FROM (...)"); err != nil {
		return nil, err
	}
	if err := p.expect(tokLParen, "'(' after TO"); err != nil {
		return nil, err
	}
	toBound, err := p.parsePartitionBound(false)
	if err != nil {
		return nil, err
	}
	if err := p.expect(tokRParen, "')' after TO bound"); err != nil {
		return nil, err
	}
	spec.From = fromBound
	spec.To = toBound
	return spec, nil
}

func (p *Parser) parsePartitionBound(allowMin bool) (PartitionBound, error) {
	b := PartitionBound{Pos: p.tok.pos}
	if allowMin && tokenTextEqual(p.tok, "MINVALUE") {
		b.Kind = PartitionBoundMinValue
		p.advance()
		return b, nil
	}
	if !allowMin && tokenTextEqual(p.tok, "MAXVALUE") {
		b.Kind = PartitionBoundMaxValue
		p.advance()
		return b, nil
	}
	if tokenTextEqual(p.tok, "MINVALUE") || tokenTextEqual(p.tok, "MAXVALUE") {
		return b, p.errHere("MINVALUE is valid only in FROM and MAXVALUE is valid only in TO")
	}
	op, err := p.parsePartitionLiteralOperand()
	if err != nil {
		return b, err
	}
	b.Kind = PartitionBoundValue
	b.Value = op
	return b, nil
}

func (p *Parser) parsePartitionLiteralOperand() (Operand, error) {
	// Accept optional typed literal prefix: TIMESTAMP '...', TIMESTAMPTZ '...', DATE '...'.
	if p.tok.kind == tokIdent && (tokenTextEqual(p.tok, "TIMESTAMP") || tokenTextEqual(p.tok, "TIMESTAMPTZ") || tokenTextEqual(p.tok, "DATE")) {
		peek := p.lx
		if peek.next().kind == tokString {
			p.advance()
		}
	}
	var op Operand
	op.Pos = p.tok.pos
	switch p.tok.kind {
	case tokNumber:
		op.Kind = OperandNumber
		op.Text = p.internString(p.tok.text)
		p.advance()
	case tokMinus:
		p.advance()
		if p.tok.kind != tokNumber {
			return op, p.errHere("expected number after '-' in partition bound")
		}
		op.Kind = OperandNumber
		op.Text = p.internString("-" + p.tok.text)
		p.advance()
	case tokString:
		op.Kind = OperandString
		op.Text = p.internToken(p.tok)
		p.advance()
	default:
		return op, p.errHere("expected literal value (number or string) for partition bound")
	}
	// Accept optional PostgreSQL cast suffix (e.g. '2026-01-01'::timestamptz).
	if p.tok.kind == tokDoubleColon {
		p.advance()
		if _, _, _, _, _, err := p.parseColumnTypeWithSerial(); err != nil {
			return op, err
		}
	}
	return op, nil
}

func (p *Parser) parsePartitionCutoffExpr() (*Operand, error) {
	startPos := p.tok.pos
	// Accept NOW() [- INTERVAL '<dur>' | - '<dur>'] or CURRENT_TIMESTAMP [- ...]
	if tokenTextEqual(p.tok, "NOW") || tokenTextEqual(p.tok, "CURRENT_TIMESTAMP") {
		p.advance()
		if p.tok.kind == tokLParen {
			p.advance()
			if err := p.expect(tokRParen, "')' after NOW()"); err != nil {
				return nil, err
			}
		}
		if p.tok.kind == tokMinus || p.tok.kind == tokPlus {
			sign := "-"
			if p.tok.kind == tokPlus {
				sign = "+"
			}
			p.advance()
			if tokenTextEqual(p.tok, "INTERVAL") {
				p.advance()
			}
			if p.tok.kind != tokString && p.tok.kind != tokNumber {
				return nil, p.errHere("expected duration literal after NOW() +/-")
			}
			dur := p.internToken(p.tok)
			if p.tok.kind == tokNumber {
				dur = p.internString(p.tok.text)
			}
			p.advance()
			return &Operand{
				Kind: OperandString,
				Text: p.internString("NOW()" + sign + dur),
				Pos:  startPos,
			}, nil
		}
		return &Operand{
			Kind: OperandString,
			Text: "NOW()",
			Pos:  startPos,
		}, nil
	}
	op, err := p.parsePartitionLiteralOperand()
	if err != nil {
		return nil, err
	}
	return &op, nil
}

func (p *Parser) parseOnCommitClause() (TempTableOnCommit, int, error) {
	pos := p.tok.pos
	p.advance() // ON
	if !tokenTextEqual(p.tok, "COMMIT") {
		return OnCommitPreserveRows, pos, p.errHere("expected COMMIT after ON in CREATE TABLE")
	}
	p.advance() // COMMIT
	switch {
	case tokenTextEqual(p.tok, "PRESERVE"):
		p.advance()
		if err := p.expectKeyword(kwRows, "ROWS after ON COMMIT PRESERVE"); err != nil {
			return OnCommitPreserveRows, pos, err
		}
		return OnCommitPreserveRows, pos, nil
	case p.atKeyword(kwDelete):
		p.advance()
		if err := p.expectKeyword(kwRows, "ROWS after ON COMMIT DELETE"); err != nil {
			return OnCommitPreserveRows, pos, err
		}
		return OnCommitDeleteRows, pos, nil
	case p.atKeyword(kwDrop):
		p.advance()
		return OnCommitDrop, pos, nil
	default:
		return OnCommitPreserveRows, pos, p.errHere("expected PRESERVE ROWS, DELETE ROWS, or DROP after ON COMMIT")
	}
}

func (p *Parser) parseTableItems() error {
	p.advance() // '('
	if p.tok.kind == tokRParen {
		return p.errHere("a column list may not be empty; write CREATE TABLE without one to declare a table with no schema")
	}
	columns := p.cols[:0]
	keys := p.keyPaths[:0]
	for {
		var constraintName string
		if tokenTextEqual(p.tok, "CONSTRAINT") {
			p.advance()
			cname, err := p.parseAliasName("a constraint name")
			if err != nil {
				return err
			}
			constraintName = cname
		}
		if p.atKeyword(kwPrimary) {
			pos := p.tok.pos
			if len(keys) != 0 {
				return p.errAt(pos, "PRIMARY KEY is declared twice")
			}
			p.tbl.PrimaryKeyPos = pos
			var err error
			keys, err = p.parsePrimaryKeyList(keys)
			if err != nil {
				return err
			}
		} else if p.atKeyword(kwUnique) {
			uPaths, err := p.parseColumnPathList("UNIQUE")
			if err != nil {
				return err
			}
			p.tbl.UniqueConstraints = append(p.tbl.UniqueConstraints, uPaths)
		} else if tokenTextEqual(p.tok, "CHECK") {
			chk, chkSQL, err := p.parseCheckConstraint()
			if err != nil {
				return err
			}
			p.tbl.CheckConstraints = append(p.tbl.CheckConstraints, chk)
			p.tbl.CheckSQLs = append(p.tbl.CheckSQLs, chkSQL)
			p.tbl.CheckNames = append(p.tbl.CheckNames, constraintName)
		} else if tokenTextEqual(p.tok, "FOREIGN") {
			fk, err := p.parseForeignKeyConstraint(constraintName)
			if err != nil {
				return err
			}
			p.tbl.ForeignKeys = append(p.tbl.ForeignKeys, fk)
		} else if tokenTextEqual(p.tok, "EXCLUDE") {
			ex, err := p.parseExcludeConstraint(constraintName)
			if err != nil {
				return err
			}
			p.tbl.Excludes = append(p.tbl.Excludes, ex)
		} else {
			column, err := p.parseColumnDef()
			if err != nil {
				return err
			}
			columns = append(columns, column)
			if len(columns) > maxClauseItems {
				return p.errfAt(column.Pos, "a table may declare at most %d columns", maxClauseItems)
			}
			if column.PrimaryKey {
				if len(keys) != 0 {
					return p.errAt(column.Pos, "PRIMARY KEY is declared twice")
				}
				p.tbl.PrimaryKeyPos = column.Pos
				keys = append(keys, column.Path)
			}
			if column.ForeignKey != nil {
				fk := *column.ForeignKey
				p.tbl.ForeignKeys = append(p.tbl.ForeignKeys, fk)
			}
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	p.cols, p.keyPaths = columns, keys
	p.tbl.Columns = columns
	if len(keys) != 0 {
		p.tbl.PrimaryKey = keys
	}
	return p.expect(tokRParen, "')'")
}

// parseExcludeConstraint parses PostgreSQL EXCLUDE [USING <method>]
// (elem1 WITH <op1>, ...) [WHERE (<expr>)].
func (p *Parser) parseExcludeConstraint(constraintName string) (ExcludeConstraintDef, error) {
	ex := ExcludeConstraintDef{
		Name:   constraintName,
		Method: "gist",
		Pos:    p.tok.pos,
	}
	p.advance() // EXCLUDE
	if p.acceptKeyword(kwUsing) {
		method, err := p.parseIndexMethod()
		if err != nil {
			return ExcludeConstraintDef{}, err
		}
		if method == "" {
			method = "btree"
		}
		ex.Method = method
	}
	if err := p.expect(tokLParen, "'(' after EXCLUDE"); err != nil {
		return ExcludeConstraintDef{}, err
	}
	for {
		elemPos := p.tok.pos
		path, err := p.parsePath(false)
		if err != nil {
			return ExcludeConstraintDef{}, err
		}
		var opClass string
		if p.tok.kind == tokIdent && !p.atKeyword(kwWith) && p.tok.kw == kwNone {
			if isPublicSchemaToken(p.tok) {
				peek := p.lx
				if peek.next().kind == tokDot {
					p.advance() // public
					p.advance() // '.'
				}
			}
			if p.tok.kind == tokIdent && !p.atKeyword(kwWith) && p.tok.kw == kwNone {
				opClass = p.internString(p.tok.text)
				p.advance()
			}
		}
		if !p.acceptKeyword(kwWith) {
			return ExcludeConstraintDef{}, p.errHere("expected WITH <operator> in EXCLUDE element")
		}
		var op string
		switch p.tok.kind {
		case tokEq:
			op = "="
		case tokOverlaps:
			op = "&&"
		case tokNe:
			op = "<>"
		case tokContains:
			op = "@>"
		case tokContainedBy:
			op = "<@"
		case tokLt:
			op = "<"
		case tokLe:
			op = "<="
		case tokGt:
			op = ">"
		case tokGe:
			op = ">="
		default:
			return ExcludeConstraintDef{}, p.errHere("expected comparison or range operator after WITH in EXCLUDE")
		}
		p.advance()
		ex.Elements = append(ex.Elements, ExcludeElement{
			Path:     path,
			OpClass:  opClass,
			Operator: op,
			Pos:      elemPos,
		})
		if len(ex.Elements) > maxIndexColumns {
			return ExcludeConstraintDef{}, p.errfAt(elemPos, "EXCLUDE constraint may name at most %d elements", maxIndexColumns)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after EXCLUDE element list"); err != nil {
		return ExcludeConstraintDef{}, err
	}
	if p.acceptKeyword(kwWhere) {
		if err := p.expect(tokLParen, "'(' after WHERE in EXCLUDE"); err != nil {
			return ExcludeConstraintDef{}, err
		}
		start := p.tok.pos
		whereExpr, err := p.parseExpr(ctxWhere)
		if err != nil {
			return ExcludeConstraintDef{}, err
		}
		end := p.tok.pos
		if err := p.expect(tokRParen, "')' after EXCLUDE WHERE expression"); err != nil {
			return ExcludeConstraintDef{}, err
		}
		ex.Where = whereExpr
		if start >= 0 && end >= start && end <= len(p.lx.src) {
			ex.WhereSQL = strings.TrimSpace(p.lx.src[start:end])
		}
	}
	return ex, nil
}

func (p *Parser) parseColumnPathList(clause string) ([]*PathExpr, error) {
	p.advance() // keyword
	if err := p.expect(tokLParen, "'(' after "+clause); err != nil {
		return nil, err
	}
	var buf [8]*PathExpr
	paths := buf[:0]
	for {
		path, err := p.parsePath(false)
		if err != nil {
			return nil, err
		}
		paths = append(paths, path)
		if len(paths) > maxIndexColumns {
			return nil, p.errfAt(path.Pos, "%s may name at most %d paths", clause, maxIndexColumns)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return nil, err
	}
	out := p.ddlPaths.allocDirty(len(paths))
	copy(out, paths)
	return out, nil
}

func (p *Parser) parseCheckConstraint() (*Expr, string, error) {
	p.advance() // CHECK
	if err := p.expect(tokLParen, "'(' after CHECK"); err != nil {
		return nil, "", err
	}
	start := p.tok.pos
	expr, err := p.parseExpr(ctxWhere)
	if err != nil {
		return nil, "", err
	}
	end := p.tok.pos
	if err := p.expect(tokRParen, "')' after CHECK expression"); err != nil {
		return nil, "", err
	}
	var sqlText string
	if start >= 0 && end >= start && end <= len(p.lx.src) {
		sqlText = strings.TrimSpace(p.lx.src[start:end])
	}
	return expr, sqlText, nil
}

func (p *Parser) parseForeignKeyConstraint(constraintName string) (ForeignKeyDef, error) {
	fk := ForeignKeyDef{
		Name: constraintName,
		Pos:  p.tok.pos,
	}
	p.advance() // FOREIGN
	if err := p.expectKeyword(kwKey, "KEY after FOREIGN"); err != nil {
		return ForeignKeyDef{}, err
	}
	if err := p.expect(tokLParen, "'(' after FOREIGN KEY"); err != nil {
		return ForeignKeyDef{}, err
	}
	var colBuf [8]*PathExpr
	cols := colBuf[:0]
	for {
		colPath, err := p.parsePath(false)
		if err != nil {
			return ForeignKeyDef{}, err
		}
		cols = append(cols, colPath)
		if len(cols) > maxIndexColumns {
			return ForeignKeyDef{}, p.errfAt(colPath.Pos, "FOREIGN KEY may name at most %d columns", maxIndexColumns)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return ForeignKeyDef{}, err
	}
	fkCols := p.ddlPaths.allocDirty(len(cols))
	copy(fkCols, cols)
	fk.Columns = fkCols
	if !tokenTextEqual(p.tok, "REFERENCES") {
		return ForeignKeyDef{}, p.errHere("expected REFERENCES after FOREIGN KEY (...)")
	}
	refTable, refCols, onDelete, onUpdate, err := p.parseReferencesClause()
	if err != nil {
		return ForeignKeyDef{}, err
	}
	fk.RefTable = refTable
	fk.RefColumns = refCols
	fk.OnDelete = onDelete
	fk.OnUpdate = onUpdate
	return fk, nil
}

func (p *Parser) parseReferencesClause() (string, []*PathExpr, ReferentialAction, ReferentialAction, error) {
	p.advance() // REFERENCES
	refTable, _, err := p.parseTableName()
	if err != nil {
		return "", nil, ReferentialNoAction, ReferentialNoAction, err
	}
	var refCols []*PathExpr
	if p.tok.kind == tokLParen {
		p.advance()
		var buf [8]*PathExpr
		cols := buf[:0]
		for {
			colPath, err := p.parsePath(false)
			if err != nil {
				return "", nil, ReferentialNoAction, ReferentialNoAction, err
			}
			cols = append(cols, colPath)
			if len(cols) > maxIndexColumns {
				return "", nil, ReferentialNoAction, ReferentialNoAction, p.errfAt(colPath.Pos, "REFERENCES may name at most %d columns", maxIndexColumns)
			}
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		if err := p.expect(tokRParen, "')'"); err != nil {
			return "", nil, ReferentialNoAction, ReferentialNoAction, err
		}
		refCols = p.ddlPaths.allocDirty(len(cols))
		copy(refCols, cols)
	}
	var onDelete, onUpdate ReferentialAction
	seenDelete, seenUpdate := false, false
	for p.atKeyword(kwOn) {
		p.advance() // ON
		isDelete := false
		if p.atKeyword(kwDelete) {
			if seenDelete {
				return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("ON DELETE specified more than once in REFERENCES")
			}
			seenDelete = true
			isDelete = true
			p.advance()
		} else if p.atKeyword(kwUpdate) {
			if seenUpdate {
				return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("ON UPDATE specified more than once in REFERENCES")
			}
			seenUpdate = true
			p.advance()
		} else {
			return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("expected DELETE or UPDATE after ON in REFERENCES")
		}
		var action ReferentialAction
		switch {
		case tokenTextEqual(p.tok, "CASCADE"):
			action = ReferentialCascade
			p.advance()
		case tokenTextEqual(p.tok, "RESTRICT"):
			action = ReferentialRestrict
			p.advance()
		case tokenTextEqual(p.tok, "NO"):
			p.advance()
			if !tokenTextEqual(p.tok, "ACTION") {
				return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("expected ACTION after NO")
			}
			action = ReferentialNoAction
			p.advance()
		case p.atKeyword(kwSet):
			p.advance()
			if p.atKeyword(kwNull) {
				action = ReferentialSetNull
				p.advance()
			} else if p.atKeyword(kwDefault) {
				action = ReferentialSetDefault
				p.advance()
			} else {
				return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("expected NULL or DEFAULT after SET")
			}
		default:
			return "", nil, ReferentialNoAction, ReferentialNoAction, p.errHere("expected referential action (CASCADE, RESTRICT, NO ACTION, SET NULL, SET DEFAULT)")
		}
		if isDelete {
			onDelete = action
		} else {
			onUpdate = action
		}
	}
	return refTable, refCols, onDelete, onUpdate, nil
}

func (p *Parser) parsePrimaryKeyList(dst []*PathExpr) ([]*PathExpr, error) {
	p.advance() // PRIMARY
	if err := p.expectKeyword(kwKey, "KEY after PRIMARY"); err != nil {
		return dst, err
	}
	if p.tok.kind != tokLParen {
		return dst, p.errHere("expected '(' after PRIMARY KEY: a table-level primary key names the paths it is derived from")
	}
	p.advance()
	intoArena := dst == nil
	var buf [8]*PathExpr
	if intoArena {
		dst = buf[:0]
	}
	for {
		path, err := p.parsePath(false)
		if err != nil {
			return dst, err
		}
		if len(path.Segments) == 0 {
			return dst, p.errAt(path.Pos, "a primary key names a path inside the document, not the whole document")
		}
		dst = append(dst, path)
		if len(dst) > maxIndexColumns {
			return dst, p.errfAt(path.Pos, "a primary key may name at most %d paths", maxIndexColumns)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return nil, err
	}
	if intoArena {
		out := p.ddlPaths.allocDirty(len(dst))
		copy(out, dst)
		return out, nil
	}
	return dst, nil
}

func (p *Parser) parseColumnDef() (ColumnDef, error) {
	column := ColumnDef{Pos: p.tok.pos}
	path, err := p.parsePath(false)
	if err != nil {
		return column, err
	}
	if len(path.Segments) == 0 {
		return column, p.errAt(path.Pos, "a column names a path inside the document; \"$doc\" denotes the whole replacement document")
	}
	column.Path = path
	kind, serial, exactNumeric, sqlType, vectorDim, err := p.parseColumnTypeWithSerial()
	if err != nil {
		return column, err
	}
	column.Serial = serial
	column.ExactNumeric = exactNumeric
	column.SQLType = sqlType
	column.VectorDim = vectorDim
	// SQL columns are nullable unless constrained otherwise. Carry null in the
	// type set itself so the AST and the lowered store schema say the same
	// thing: absence is allowed by Required=false, while an explicit JSON null
	// is allowed by TypeNull.
	if serial != SerialNone {
		column.Required = true
		column.Type = kind
	} else {
		column.Type = kind | TypeNull
	}
	var nullability uint8
	var colConstraintName string
	for {
		switch {
		case p.atKeyword(kwNot):
			if nullability != 0 {
				return column, p.errHere("NULL and NOT NULL are contradictory column constraints")
			}
			p.advance()
			if err := p.expectKeyword(kwNull, "NULL after NOT"); err != nil {
				return column, err
			}
			nullability = 2
			column.Required = true
			column.Type &^= TypeNull
			if column.Type == 0 {
				return column, p.errAt(column.Pos, "a column whose type is NULL cannot also be NOT NULL")
			}
			colConstraintName = ""
		case p.atKeyword(kwNull):
			if nullability != 0 {
				return column, p.errHere("NULL and NOT NULL are contradictory column constraints")
			}
			if column.PrimaryKey {
				return column, p.errHere("PRIMARY KEY and NULL are contradictory column constraints")
			}
			if column.Serial != SerialNone {
				return column, p.errHere("SERIAL and NULL are contradictory column constraints")
			}
			if column.Identity != IdentityNone {
				return column, p.errHere("GENERATED AS IDENTITY and NULL are contradictory column constraints")
			}
			p.advance()
			nullability = 1
			column.Required = false
			column.Type |= TypeNull
			column.explicitNull = true
			colConstraintName = ""
		case p.atKeyword(kwPrimary):
			p.advance()
			if err := p.expectKeyword(kwKey, "KEY after PRIMARY"); err != nil {
				return column, err
			}
			if column.PrimaryKey {
				return column, p.errHere("PRIMARY KEY is declared twice")
			}
			if column.explicitNull {
				return column, p.errHere("PRIMARY KEY and NULL are contradictory column constraints")
			}
			column.PrimaryKey = true
			column.Required = true
			column.Type &^= TypeNull
			if column.Type == 0 {
				return column, p.errAt(column.Pos, "a PRIMARY KEY cannot have the type NULL")
			}
			colConstraintName = ""
		case p.atKeyword(kwDefault):
			if column.Identity != IdentityNone {
				return column, p.errHere("multiple default values specified for column: cannot combine DEFAULT and GENERATED AS IDENTITY")
			}
			if column.HasGenerated {
				return column, p.errHere("multiple default values specified for column: cannot combine DEFAULT and GENERATED ALWAYS AS (...) STORED")
			}
			if column.Serial != SerialNone {
				return column, p.errHere("multiple default values specified for column: cannot combine DEFAULT and SERIAL")
			}
			p.advance()
			defStart := p.tok.pos
			defExpr, err := p.parseScalarExpression(scalarSelect)
			if err != nil {
				return column, err
			}
			defEnd := p.tok.pos
			column.HasDefault = true
			column.DefaultExpr = defExpr
			if defStart >= 0 && defEnd >= defStart && defEnd <= len(p.lx.src) {
				column.DefaultSQL = strings.TrimSpace(p.lx.src[defStart:defEnd])
			}
			colConstraintName = ""
		case tokenTextEqual(p.tok, "GENERATED"):
			if column.Identity != IdentityNone || column.HasGenerated {
				return column, p.errHere("multiple generated or identity specifications for column")
			}
			if column.HasDefault || column.Serial != SerialNone {
				return column, p.errHere("cannot combine GENERATED with DEFAULT or SERIAL")
			}
			p.advance() // GENERATED
			var idKind IdentityKind
			switch {
			case tokenTextEqual(p.tok, "ALWAYS"):
				p.advance()
				idKind = IdentityAlways
			case p.atKeyword(kwBy):
				p.advance()
				if err := p.expectKeyword(kwDefault, "DEFAULT after BY"); err != nil {
					return column, err
				}
				idKind = IdentityByDefault
			default:
				return column, p.errHere("expected ALWAYS or BY DEFAULT after GENERATED")
			}
			if err := p.expectKeyword(kwAs, "AS after GENERATED ALWAYS/BY DEFAULT"); err != nil {
				return column, err
			}
			if p.tok.kind == tokLParen {
				if idKind != IdentityAlways {
					return column, p.errHere("GENERATED BY DEFAULT AS (...) is not supported; use GENERATED ALWAYS AS (...) STORED")
				}
				p.advance() // '('
				genStart := p.tok.pos
				genExpr, err := p.parseScalarExpression(scalarSelect)
				if err != nil {
					return column, err
				}
				genEnd := p.tok.pos
				if err := p.expect(tokRParen, "')' after generated column expression"); err != nil {
					return column, err
				}
				if !tokenTextEqual(p.tok, "STORED") {
					return column, p.errHere("expected STORED after GENERATED ALWAYS AS (...)")
				}
				p.advance() // STORED
				column.HasGenerated = true
				column.GeneratedExpr = genExpr
				if genStart >= 0 && genEnd >= genStart && genEnd <= len(p.lx.src) {
					column.GeneratedSQL = strings.TrimSpace(p.lx.src[genStart:genEnd])
				}
				colConstraintName = ""
				continue
			}
			if !tokenTextEqual(p.tok, "IDENTITY") {
				return column, p.errHere("expected IDENTITY or (expr) STORED after GENERATED ... AS")
			}
			if column.explicitNull {
				return column, p.errHere("GENERATED AS IDENTITY and NULL are contradictory column constraints")
			}
			if column.Type&TypeInteger == 0 {
				return column, p.errHere("identity column type must be an integer type")
			}
			p.advance()
			var idOpts *SequenceOptions
			if p.tok.kind == tokLParen {
				p.advance()
				opts, err := p.parseSequenceOptions(false, true)
				if err != nil {
					return column, err
				}
				if err := p.expect(tokRParen, "')' after identity sequence options"); err != nil {
					return column, err
				}
				idOpts = &opts
			}
			column.Identity = idKind
			column.IdentityOptions = idOpts
			column.Required = true
			column.Type &^= TypeNull
			colConstraintName = ""
		case p.atKeyword(kwUnique):
			p.advance()
			column.Unique = true
			colConstraintName = ""
		case tokenTextEqual(p.tok, "CHECK"):
			chk, chkSQL, err := p.parseCheckConstraint()
			if err != nil {
				return column, err
			}
			column.CheckExpr = chk
			column.CheckSQL = chkSQL
			column.CheckName = colConstraintName
			colConstraintName = ""
		case tokenTextEqual(p.tok, "REFERENCES"):
			refPos := p.tok.pos
			ref, refCols, onDelete, onUpdate, err := p.parseReferencesClause()
			if err != nil {
				return column, err
			}
			column.References = ref
			fkCols := p.ddlPaths.allocDirty(1)
			fkCols[0] = column.Path
			column.ForeignKey = &ForeignKeyDef{
				Name:       colConstraintName,
				Columns:    fkCols,
				RefTable:   ref,
				RefColumns: refCols,
				OnDelete:   onDelete,
				OnUpdate:   onUpdate,
				Pos:        refPos,
			}
			colConstraintName = ""
		case tokenTextEqual(p.tok, "CONSTRAINT"):
			p.advance()
			cname, err := p.parseAliasName("a constraint name")
			if err != nil {
				return column, err
			}
			colConstraintName = cname
		case p.atKeyword(kwCollate):
			return column, p.errHere("COLLATE is not supported: strings compare by decoded content")
		default:
			return column, nil
		}
	}
}

// parseColumnType reads one type name and answers the JSON types it admits.
func (p *Parser) parseColumnType() (JSONType, error) {
	kind, _, _, _, _, err := p.parseColumnTypeWithSerial()
	return kind, err
}

func (p *Parser) parseColumnTypeWithSerial() (JSONType, SerialKind, bool, string, int, error) {
	if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
		return 0, SerialNone, false, "", 0, p.errHere("expected a column type: one of NULL, BOOL, NUMBER, INTEGER, STRING, ARRAY, OBJECT, or ANY")
	}
	// Strip optional pg_catalog. or public. schema prefix emitted by pg_dump
	// (e.g. public.vector(1024), public.sparsevec(250002), pg_catalog.text).
	if isPublicSchemaToken(p.tok) || (p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "pg_catalog")) {
		peek := p.lx
		if peek.next().kind == tokDot {
			p.advance() // schema
			p.advance() // '.'
			if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
				return 0, SerialNone, false, "", 0, p.errHere("expected a column type after '.'")
			}
		}
	}
	var fold [maxTypeNameLen]byte
	name := foldASCII(&fold, p.tok.text)
	pos := p.tok.pos
	kind, ok := jsonTypeOf(name)
	if !ok {
		reason, refused := refusedTypeReason(name)
		if refused && string(name) == "POINT" {
			// PostgreSQL defines point; this engine deliberately does not.
			return 0, SerialNone, false, "", 0, newFeatureNotSupportedError(p.lx.src, pos, "the type point has no JSON equivalent: "+reason)
		}
		// PostgreSQL folds an unquoted type name to lower case and keeps a
		// quoted one verbatim; either way the name is not in the catalog.
		spelled := p.tok.text
		if p.tok.kind == tokIdent {
			spelled = strings.ToLower(spelled)
		}
		return 0, SerialNone, false, "", 0, p.undefinedTypeError(pos, spelled, reason)
	}
	var serial SerialKind
	switch string(name) {
	case "SMALLSERIAL", "SERIAL2":
		serial = SerialSmall
	case "SERIAL", "SERIAL4":
		serial = SerialInt
	case "BIGSERIAL", "SERIAL8":
		serial = SerialBig
	}
	exactNumeric := string(name) == "NUMERIC" || string(name) == "DECIMAL" || string(name) == "MONEY"
	var sqlType string
	switch string(name) {
	case "DATE":
		sqlType = "DATE"
	case "TIME":
		sqlType = "TIME"
	case "TIMETZ":
		sqlType = "TIMETZ"
	case "INTERVAL":
		sqlType = "INTERVAL"
	case "TIMESTAMP", "DATETIME":
		sqlType = "TIMESTAMP"
	case "TIMESTAMPTZ":
		sqlType = "TIMESTAMPTZ"
	case "UUID":
		sqlType = "UUID"
	case "BYTEA":
		sqlType = "BYTEA"
	case "NUMERIC", "DECIMAL", "MONEY":
		sqlType = "NUMERIC"
	case "DOUBLE", "FLOAT", "FLOAT8", "REAL", "FLOAT4":
		sqlType = "DOUBLE PRECISION"
	case "SMALLINT", "INT2", "SMALLSERIAL", "SERIAL2", "TINYINT":
		sqlType = "SMALLINT"
	case "INTEGER", "INT", "INT4", "SERIAL", "SERIAL4":
		sqlType = "INTEGER"
	case "BIGINT", "INT8", "BIGSERIAL", "SERIAL8", "OID":
		sqlType = "BIGINT"
	case "JSON":
		sqlType = "JSON"
	case "JSONB":
		sqlType = "JSONB"
	case "DATERANGE":
		sqlType = "DATERANGE"
	case "TSVECTOR":
		sqlType = "TSVECTOR"
	case "TSQUERY":
		sqlType = "TSQUERY"
	case "VECTOR":
		sqlType = "VECTOR"
	case "SPARSEVEC":
		sqlType = "SPARSEVEC"
	}
	isDouble := string(name) == "DOUBLE"
	isCharacter := string(name) == "CHARACTER"
	isTimestampOrTime := string(name) == "TIMESTAMP" || string(name) == "TIME"
	isTimestamp := string(name) == "TIMESTAMP"
	isVector := string(name) == "VECTOR"
	isSparseVec := string(name) == "SPARSEVEC"
	// modified is the type whose length or precision the column keeps:
	// VARCHAR(n), BPCHAR(n) or NUMERIC(p,s), as they are recorded.
	var modified string
	switch string(name) {
	case "VARCHAR":
		modified = "VARCHAR"
	case "CHAR", "CHARACTER", "NCHAR":
		modified = "BPCHAR"
		sqlType = "BPCHAR(1)" // the length PostgreSQL gives a bare CHAR
	case "BPCHAR":
		modified = "BPCHAR"
	case "NUMERIC", "DECIMAL":
		modified = "NUMERIC"
	}
	var vectorDim int
	p.advance()
	// Handle standard PostgreSQL multi-word type spellings:
	// DOUBLE PRECISION, CHARACTER VARYING, BIT VARYING,
	// TIMESTAMP/TIME [WITH|WITHOUT TIME ZONE].
	if isDouble {
		if tokenTextEqual(p.tok, "PRECISION") {
			p.advance()
		}
	} else if isCharacter {
		if tokenTextEqual(p.tok, "VARYING") {
			p.advance()
			modified, sqlType = "VARCHAR", ""
		}
	}
	// Accept standard PostgreSQL type modifiers: VARCHAR(255), NUMERIC(10, 2), TIMESTAMP(6), VECTOR(1024).
	if p.tok.kind == tokLParen {
		p.advance()
		if p.tok.kind != tokNumber {
			return 0, SerialNone, false, "", 0, p.errHere("expected positive integer type modifier")
		}
		modTok := p.tok
		p.advance()
		if isVector {
			dim, valid := parsePositiveVectorDim(modTok.text)
			if !valid {
				return 0, SerialNone, false, "", 0, p.errAt(modTok.pos, "VECTOR dimension must be a positive integer between 1 and 65536")
			}
			if p.tok.kind == tokComma {
				return 0, SerialNone, false, "", 0, p.errHere("VECTOR accepts a single positive integer dimension")
			}
			vectorDim = dim
		} else if isSparseVec {
			dim, valid := parsePositiveSparseOrVectorDim(modTok.text)
			if !valid {
				return 0, SerialNone, false, "", 0, p.errAt(modTok.pos, "SPARSEVEC dimension must be a positive integer between 1 and 1000000")
			}
			if p.tok.kind == tokComma {
				return 0, SerialNone, false, "", 0, p.errHere("SPARSEVEC accepts a single positive integer dimension")
			}
			vectorDim = dim
		} else if modified != "" {
			var err error
			if sqlType, err = p.typeModifier(modified, modTok); err != nil {
				return 0, SerialNone, false, "", 0, err
			}
		} else if p.tok.kind == tokComma {
			p.advance()
			if p.tok.kind != tokNumber {
				return 0, SerialNone, false, "", 0, p.errHere("expected scale integer in type modifier")
			}
			p.advance()
		}
		if err := p.expect(tokRParen, "')' after type modifier"); err != nil {
			return 0, SerialNone, false, "", 0, err
		}
	}
	if isTimestampOrTime {
		if tokenTextEqual(p.tok, "WITH") || tokenTextEqual(p.tok, "WITHOUT") {
			withTZ := tokenTextEqual(p.tok, "WITH")
			p.advance()
			if !tokenTextEqual(p.tok, "TIME") {
				return 0, SerialNone, false, "", 0, p.errHere("expected TIME ZONE")
			}
			p.advance()
			if !tokenTextEqual(p.tok, "ZONE") {
				return 0, SerialNone, false, "", 0, p.errHere("expected ZONE after TIME")
			}
			p.advance()
			if withTZ {
				if isTimestamp {
					sqlType = "TIMESTAMPTZ"
				} else {
					sqlType = "TIMETZ"
				}
			}
		}
	}
	// Accept PostgreSQL array type suffix: TEXT[], INTEGER[], UUID[], etc.
	if p.tok.kind == tokLBracket {
		p.advance()
		if err := p.expect(tokRBracket, "']' for array type"); err != nil {
			return 0, SerialNone, false, "", 0, err
		}
		kind = TypeArray
		serial = SerialNone
		exactNumeric = false
		sqlType = ""
		vectorDim = 0
	}
	if isVector && vectorDim > 0 {
		// Keep the dimension with the type, as format_type spells it, so
		// every catalog copy of the column carries it.
		var buf [32]byte
		b := append(buf[:0], "VECTOR("...)
		b = strconv.AppendInt(b, int64(vectorDim), 10)
		b = append(b, ')')
		sqlType = p.intern(b)
	}
	return kind, serial, exactNumeric, sqlType, vectorDim, nil
}

// typeModifier reads the rest of the modifier of a VARCHAR, BPCHAR or NUMERIC
// column, whose first number is already read, and returns the recorded type.
func (p *Parser) typeModifier(name string, first token) (string, error) {
	n, ok := parsePositiveBoundedDim(first.text, maxCharLength)
	if name != "NUMERIC" {
		display := "varchar"
		if name == "BPCHAR" {
			display = "char"
		}
		if !ok {
			return "", p.invalidTypeModifier(first.pos, display, first.text, maxCharLength)
		}
		if p.tok.kind == tokComma {
			return "", newInvalidParameterError(p.lx.src, p.tok.pos, "invalid type modifier")
		}
		var buf [32]byte
		b := append(buf[:0], name...)
		b = append(b, '(')
		b = strconv.AppendInt(b, int64(n), 10)
		b = append(b, ')')
		return p.intern(b), nil
	}
	if !ok || n > maxNumericPrecision {
		return "", newInvalidParameterError(p.lx.src, first.pos,
			"NUMERIC precision "+first.text+" must be between 1 and 1000")
	}
	scale := 0
	if p.tok.kind == tokComma {
		p.advance()
		sign := ""
		if p.tok.kind == tokMinus {
			sign = "-"
			p.advance()
		}
		if p.tok.kind != tokNumber {
			return "", p.errHere("expected scale integer in type modifier")
		}
		text := sign + p.tok.text
		var err error
		if scale, err = strconv.Atoi(text); err != nil || scale < -1000 || scale > 1000 {
			return "", newInvalidParameterError(p.lx.src, p.tok.pos,
				"NUMERIC scale "+text+" must be between -1000 and 1000")
		}
		p.advance()
	}
	var buf [32]byte
	b := append(buf[:0], "NUMERIC("...)
	b = strconv.AppendInt(b, int64(n), 10)
	b = append(b, ',')
	b = strconv.AppendInt(b, int64(scale), 10)
	b = append(b, ')')
	return p.intern(b), nil
}

func (p *Parser) invalidTypeModifier(pos int, name, text string, limit int) error {
	if parsed, err := strconv.Atoi(text); err == nil && parsed > 0 {
		return newInvalidParameterError(p.lx.src, pos,
			"length for type "+name+" cannot exceed "+strconv.Itoa(limit))
	}
	return newInvalidParameterError(p.lx.src, pos, "length for type "+name+" must be at least 1")
}

const (
	maxCharLength       = 10485760 // PostgreSQL's MaxAttrSize
	maxNumericPrecision = 1000
)

const maxVectorDim = 65536
const maxSparseVecDim = 1000000

func parsePositiveVectorDim(text string) (int, bool) {
	return parsePositiveBoundedDim(text, maxVectorDim)
}

func parsePositiveSparseOrVectorDim(text string) (int, bool) {
	return parsePositiveBoundedDim(text, maxSparseVecDim)
}

func parsePositiveBoundedDim(text string, maxDim int) (int, bool) {
	if len(text) == 0 || text[0] == '-' {
		return 0, false
	}
	n := 0
	for i := 0; i < len(text); i++ {
		c := text[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
		if n > maxDim {
			return 0, false
		}
	}
	return n, n > 0
}

// jsonTypeOf maps a folded type spelling to its JSON type set.
func jsonTypeOf(name []byte) (JSONType, bool) {
	switch string(name) {
	case "NULL":
		return TypeNull, true
	case "BOOL", "BOOLEAN":
		return TypeBool, true
	case "NUMBER", "FLOAT", "FLOAT4", "FLOAT8", "REAL", "DOUBLE", "DECIMAL", "NUMERIC", "MONEY":
		return TypeNumber, true
	case "INTEGER", "INT", "INT2", "INT4", "INT8", "BIGINT", "SMALLINT", "TINYINT",
		"SERIAL", "SMALLSERIAL", "BIGSERIAL", "SERIAL2", "SERIAL4", "SERIAL8", "OID":
		return TypeInteger, true
	case "STRING", "TEXT", "VARCHAR", "CLOB", "CHAR", "CHARACTER", "NCHAR", "BPCHAR", "NAME",
		"DATE", "TIME", "TIMETZ", "DATETIME", "TIMESTAMP", "TIMESTAMPTZ", "INTERVAL",
		"DATERANGE", "TSVECTOR", "TSQUERY", "SPARSEVEC",
		"UUID", "BYTEA", "INET", "CIDR", "MACADDR", "XML":
		return TypeString, true
	case "ARRAY", "VECTOR":
		return TypeArray, true
	case "OBJECT":
		return TypeObject, true
	case "ANY", "JSON", "JSONB":
		return TypeAny, true
	}
	return 0, false
}

// refusedTypeReason names the types that exist in other dialects, have no JSON
// counterpart, and are therefore refused rather than mapped. Refusing by name
// with a reason is the difference between "unknown type" — which reads as a
// typo — and an answer. It is consulted only for names jsonTypeOf does not
// map; the date/time, UUID, BYTEA, network, MONEY, CHAR, XML, and JSONB names
// are accepted there as string or ANY aliases.
func refusedTypeReason(name []byte) (string, bool) {
	switch string(name) {
	case "BLOB", "BINARY", "VARBINARY":
		return "JSON has no byte string; store it as STRING with an encoding your application chooses", true
	case "ENUM":
		return "the schema constrains types rather than value sets, so an enumeration would be accepted and never checked", true
	case "NVARCHAR":
		return "its omitted-length semantics vary by SQL dialect and are not part of this PostgreSQL-oriented subset; use STRING or VARCHAR", true
	case "RECORD", "STRUCT":
		return "a composite type promises a declared field shape, while OBJECT constrains only the JSON kind; use OBJECT", true
	case "GEOMETRY", "GEOGRAPHY", "POINT":
		return "this engine stores JSON and has no such value", true
	}
	return "", false
}

// validateTable enforces the rules a declared schema has to satisfy before it
// can be lowered, with a position.
func (p *Parser) validateTable() error {
	for i := range p.tbl.Columns {
		column := &p.tbl.Columns[i]
		for j := 0; j < i; j++ {
			if sameSpec(p.tbl.Columns[j].Path, column.Path) {
				return p.errfAt(column.Pos, "column %q is declared twice", column.Path.Spec())
			}
		}
	}
	for i, key := range p.tbl.PrimaryKey {
		for j := 0; j < i; j++ {
			if sameSpec(p.tbl.PrimaryKey[j], key) {
				return p.errfAt(p.tbl.PrimaryKeyPos, "PRIMARY KEY names %q twice", key.Spec())
			}
		}
		// A key path declared as a column must be a scalar, because a key is
		// derived from a value and a container has no derivation. Checking it
		// here, against the declaration, is what keeps the failure at the byte
		// the author wrote rather than at the first document that violated it.
		for j := range p.tbl.Columns {
			column := &p.tbl.Columns[j]
			if !sameSpec(column.Path, key) {
				continue
			}
			if column.explicitNull {
				return p.errfAt(column.Pos,
					"PRIMARY KEY names %q, which has an explicit NULL constraint: a key must be present in every document", key.Spec())
			}
			// PRIMARY KEY implies NOT NULL even when it is table-level. The
			// parser initially includes TypeNull because SQL columns are
			// nullable by default; remove that implicit bit before validating
			// the key's scalar domain.
			column.Required = true
			column.Type &^= TypeNull
			if column.Type == 0 {
				return p.errfAt(column.Pos,
					"PRIMARY KEY names %q, whose NULL type has no non-null key value: a key must be present in every document", key.Spec())
			}
			if column.Type&(TypeArray|TypeObject) != 0 {
				return p.errfAt(column.Pos,
					"PRIMARY KEY names %q, which is declared %s: a key is derived from a scalar value, and a container has no ordering to derive one from",
					key.Spec(), column.Type)
			}
		}
	}
	if p.tbl.PartitionBy != nil && p.tbl.PartitionBy.Column != nil && len(p.tbl.Columns) > 0 {
		partCol := p.tbl.PartitionBy.Column
		found := false
		for j := range p.tbl.Columns {
			column := &p.tbl.Columns[j]
			if !sameSpec(column.Path, partCol) {
				continue
			}
			found = true
			if column.Type&(TypeArray|TypeObject) != 0 {
				return p.errfAt(partCol.Pos,
					"PARTITION BY RANGE column %q cannot have type %s", partCol.Spec(), column.Type)
			}
			break
		}
		if !found {
			return p.errfAt(partCol.Pos, "PARTITION BY RANGE column %q does not exist in table definition", partCol.Spec())
		}
	}
	return nil
}

// --- CREATE INDEX ------------------------------------------------------------

func (p *Parser) parseIndexName(expected string) (string, error) {
	head := p.tok
	name, err := p.parseAliasName(expected)
	if err != nil || p.tok.kind != tokDot {
		return name, err
	}
	if !isPublicSchemaToken(head) {
		return "", p.errHere("qualified index names outside public are not supported")
	}
	p.advance()
	return p.parseAliasName("an index name after public.")
}

func (p *Parser) parseCreateIndex(unique bool) error {
	p.idx = CreateIndexStmt{Unique: unique}
	p.out = &p.sel
	*p.out = SelectStmt{}
	if tokenTextEqual(p.tok, "CONCURRENTLY") {
		p.advance()
	}
	exists, err := p.parseIfNotExists()
	if err != nil {
		return err
	}
	p.idx.IfNotExists = exists
	if !p.atKeyword(kwOn) {
		name, err := p.parseIndexName("an index name or ON")
		if err != nil {
			return err
		}
		p.idx.Name, p.idx.HasName = name, true
	}
	if err := p.expectKeyword(kwOn, "ON"); err != nil {
		return err
	}
	if tokenTextEqual(p.tok, "ONLY") {
		p.advance()
	}
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.idx.Table, p.idx.Pos = name, pos
	p.beginFilter(name, pos)
	if err := p.rejectAlias(); err != nil {
		return err
	}
	hasUsing := false
	if p.atKeyword(kwUsing) {
		p.advance() // USING
		method, err := p.parseIndexMethod()
		if err != nil {
			return err
		}
		p.idx.Method = method
		hasUsing = true
	}
	if p.tok.kind != tokLParen {
		return p.errHere("expected '(' after the table name: an index names the paths it indexes")
	}
	p.advance()
	paths := p.idxPaths[:0]
	var opClasses []string
	for {
		path, opClass, err := p.parseIndexPath()
		if err != nil {
			return err
		}
		paths = append(paths, path)
		if opClass != "" || len(opClasses) != 0 {
			for len(opClasses) < len(paths)-1 {
				opClasses = append(opClasses, "")
			}
			opClasses = append(opClasses, opClass)
		}
		if len(paths) > maxIndexColumns {
			return p.errfAt(path.Pos, "an index may name at most %d paths", maxIndexColumns)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	p.idxPaths = paths
	p.idx.Paths = paths
	if len(opClasses) != 0 {
		p.idx.OpClasses = opClasses
	}
	if err := p.expect(tokRParen, "')'"); err != nil {
		return err
	}
	for {
		switch {
		case p.tok.kind == tokIdent && tokenTextEqual(p.tok, "INCLUDE"):
			p.advance() // INCLUDE
			if err := p.expect(tokLParen, "'(' after INCLUDE"); err != nil {
				return err
			}
			for {
				incPath, err := p.parsePath(false)
				if err != nil {
					return err
				}
				p.idx.Include = append(p.idx.Include, incPath)
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
			if err := p.expect(tokRParen, "')' after INCLUDE (...)"); err != nil {
				return err
			}
		case p.atKeyword(kwNulls):
			p.advance() // NULLS
			if p.atKeyword(kwNot) {
				return p.featureNotSupportedHere("NULLS NOT DISTINCT is not supported: a unique index accepts any number of nulls")
			}
			if err := p.expectKeyword(kwDistinct, "DISTINCT"); err != nil {
				return err
			}
		case p.atKeyword(kwWith):
			if err := p.parseIndexWithParams(); err != nil {
				return err
			}
		case p.atKeyword(kwWhere):
			p.advance() // WHERE
			where, err := p.parseExpr(ctxWhere)
			if err != nil {
				return err
			}
			p.idx.Where = where
		case p.atKeyword(kwUsing):
			if hasUsing {
				return p.errHere("duplicate USING clause in CREATE INDEX")
			}
			p.advance() // USING
			method, err := p.parseIndexMethod()
			if err != nil {
				return err
			}
			p.idx.Method = method
			hasUsing = true
		default:
			goto indexDone
		}
	}
indexDone:
	if p.idx.Method == "tin" && len(p.idx.Paths) != 1 {
		return p.errHere("USING tin indexes one text path; compound full-text indexes are not supported")
	}
	if p.idx.Method == "hnsw" || p.idx.Method == "sparse" {
		if len(p.idx.Paths) != 1 {
			return p.errfHere("USING %s indexes one vector path; compound indexes are not supported", p.idx.Method)
		}
		if p.idx.Unique {
			return p.featureNotSupportedHere("access method " + p.idx.Method + " does not support unique indexes")
		}
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	if err := p.resolveDefinitionPaths(); err != nil {
		return err
	}
	for i, path := range p.idx.Paths {
		for j := 0; j < i; j++ {
			if sameSpec(p.idx.Paths[j], path) {
				return p.errfAt(path.Pos, "index path %q is named twice", path.Spec())
			}
		}
	}
	return nil
}

// parseIndexWithParams parses optional CREATE INDEX ... WITH (k = v, ...) storage
// parameters such as WITH (m = 16, ef_construction = 64) for HNSW indexes.
func (p *Parser) parseIndexWithParams() error {
	if len(p.idx.WithParams) != 0 {
		return p.errHere("duplicate WITH clause in CREATE INDEX")
	}
	params, err := p.parseWithParams()
	if err != nil {
		return err
	}
	p.idx.WithParams = params
	return nil
}

// parseWithParams parses WITH (k = v, ...) into parameters in source order,
// with names lowercased and a bare k meaning k = on. CREATE INDEX storage
// parameters and CREATE PROPERTY GRAPH options share it. The current token is
// WITH.
func (p *Parser) parseWithParams() ([]IndexStorageParam, error) {
	p.advance() // WITH
	if err := p.expect(tokLParen, "'(' after WITH"); err != nil {
		return nil, err
	}
	if p.tok.kind == tokRParen {
		return nil, p.errHere("WITH (...) storage parameter list may not be empty")
	}
	var params []IndexStorageParam
	for {
		paramPos := p.tok.pos
		rawName, err := p.parseAliasName("a storage parameter name")
		if err != nil {
			return nil, err
		}
		p.tmp = p.tmp[:0]
		for i := 0; i < len(rawName); i++ {
			c := rawName[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			p.tmp = append(p.tmp, c)
		}
		paramName := p.internString(string(p.tmp))
		paramValue := "on"
		if p.tok.kind == tokEq {
			p.advance()
			switch p.tok.kind {
			case tokNumber:
				paramValue = p.internString(p.tok.text)
				p.advance()
			case tokString:
				paramValue = p.internToken(p.tok)
				p.advance()
			case tokIdent:
				paramValue = p.internString(p.tok.text)
				p.advance()
			default:
				return nil, p.errHere("expected a storage parameter value after '='")
			}
		}
		params = append(params, IndexStorageParam{
			Name:  paramName,
			Value: paramValue,
			Pos:   paramPos,
		})
		if len(params) > maxClauseItems {
			return nil, p.errfAt(paramPos, "WITH clause may declare at most %d parameters", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expect(tokRParen, "')' after WITH (...)"); err != nil {
		return nil, err
	}
	return params, nil
}

// parseIndexMethod reads the access method after USING. USING btree is accepted
// as an alias for the default exact scalar posting index (Method == ""); tin,
// hnsw, gin, and gist preserve their canonical lowercase method names.
func (p *Parser) parseIndexMethod() (string, error) {
	name, err := p.parseAliasName("an index method after USING")
	if err != nil {
		return "", err
	}
	switch {
	case equalFoldASCII(name, "btree"):
		return "", nil
	case equalFoldASCII(name, "tin"):
		return "tin", nil
	case equalFoldASCII(name, "hnsw"):
		return "hnsw", nil
	case equalFoldASCII(name, "gin"):
		return "gin", nil
	case equalFoldASCII(name, "gist"):
		return "gist", nil
	case equalFoldASCII(name, "sparse"):
		return "sparse", nil
	case equalFoldASCII(name, "ivfflat"):
		return "ivfflat", nil
	default:
		return "", p.errHere("INDEX ... USING names an unknown method: supported methods are btree, tin, hnsw, gin, gist, sparse, and ivfflat")
	}
}

// parseIndexPath reads one indexed path or scalar expression, accepting
// optional PostgreSQL operator classes (e.g. vector_cosine_ops, gin_trgm_ops)
// and per-key ASC/DESC and NULLS FIRST/LAST modifiers.
func (p *Parser) parseIndexPath() (*PathExpr, string, error) {
	var path *PathExpr
	if p.startsComputedGroupKey() {
		pos := p.tok.pos
		expr, err := p.parseScalarExpression(scalarSelect)
		if err != nil {
			return nil, "", err
		}
		if expr.Kind != ScalarPath {
			p.indexExpr(pos)
		}
		path = firstScalarPath(expr)
		if path == nil {
			return nil, "", p.errAt(expr.Pos, "expression index must reference at least one document path")
		}
	} else {
		var err error
		path, err = p.parsePath(false)
		if err != nil {
			return nil, "", err
		}
		if scalarContinues(p.tok) {
			p.indexExpr(path.Pos)
			left := p.scalarFromColumn(ResultColumn{Path: path, Pos: path.Pos})
			if _, err := p.continueScalarExpression(left, scalarSelect); err != nil {
				return nil, "", err
			}
		}
	}
	if len(path.Segments) == 0 {
		return nil, "", p.errAt(path.Pos, "an index names a path inside the document; \"$doc\" denotes the whole replacement document")
	}
	if p.atKeyword(kwCollate) {
		return nil, "", p.featureNotSupportedHere("COLLATE is not supported: strings compare by decoded content")
	}
	var opClass string
	if p.tok.kind == tokIdent && p.tok.kw == kwNone {
		if isPublicSchemaToken(p.tok) {
			peek := p.lx
			if peek.next().kind == tokDot {
				p.advance() // public
				p.advance() // '.'
			}
		}
		if p.tok.kind == tokIdent && p.tok.kw == kwNone {
			opClass = p.internString(p.tok.text)
			p.advance()
		}
	}
	if p.atKeyword(kwAsc) || p.atKeyword(kwDesc) {
		p.advance()
	}
	if p.atKeyword(kwNulls) {
		p.advance()
		if tokenTextEqual(p.tok, "FIRST") || tokenTextEqual(p.tok, "LAST") {
			p.advance()
		} else {
			return nil, "", p.errHere("expected FIRST or LAST after NULLS")
		}
	}
	return path, opClass, nil
}

func (p *Parser) indexExpr(pos int) {
	if !p.idx.HasExpr {
		p.idx.HasExpr, p.idx.ExprPos = true, pos
	}
}

func firstScalarPath(expr *ScalarExpr) *PathExpr {
	if expr == nil {
		return nil
	}
	if expr.Kind == ScalarPath && expr.Path != nil {
		return expr.Path
	}
	if p := firstScalarPath(expr.Left); p != nil {
		return p
	}
	if p := firstScalarPath(expr.Right); p != nil {
		return p
	}
	for i := range expr.Whens {
		if p := firstScalarPath(expr.Whens[i].Match); p != nil {
			return p
		}
		if p := firstScalarPath(expr.Whens[i].Result); p != nil {
			return p
		}
	}
	return firstScalarPath(expr.Else)
}

// --- shared ------------------------------------------------------------------

// maxIndexColumns bounds a compound index's and a primary key's path count. It
// is the engine's own store.MaxIndexColumns, restated here rather than imported
// so this package keeps depending on nothing outside the standard library, and
// so the rejection carries a position; store.CompileExactIndex enforces the
// same bound without one.
const maxIndexColumns = 8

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
