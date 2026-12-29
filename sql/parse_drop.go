package sql

// Parsing catalog-removal statements. Physical removal is deliberately not
// part of the SQL parser: an adapter owns catalog publication, durable object
// lifecycle, and any deferred cleanup.

func (p *Parser) parseDrop(dst *Statement) error {
	p.advance() // DROP
	switch {
	case p.atKeyword(kwTable):
		dst.Kind, dst.DropTable = KindDropTable, &p.drop
		return p.parseDropTable()
	case p.atKeyword(kwIndex):
		dst.Kind, dst.DropIndex = KindDropIndex, &p.dropIndex
		return p.parseDropIndex()
	case p.atKeyword(kwView):
		p.advance()
		dst.Kind, dst.DropView = KindDropView, &p.dropView
		return p.parseDropView(false)
	case tokenTextEqual(p.tok, "EVENT"):
		p.advance()
		if !tokenTextEqual(p.tok, "TRIGGER") {
			return p.errHere("expected TRIGGER")
		}
		return p.featureNotSupportedHere("event triggers are not supported")
	case tokenTextEqual(p.tok, "SEQUENCE"):
		dst.Kind, dst.DropSequence = KindDropSequence, &p.dropSeq
		return p.parseDropSequence()
	case tokenTextEqual(p.tok, "ROLE"), tokenTextEqual(p.tok, "USER"):
		dst.Kind, dst.DropRole = KindDropRole, &p.dropRole
		return p.parseDropRole()
	case tokenTextEqual(p.tok, "EXTENSION"):
		dst.Kind, dst.DropExtension = KindDropExtension, &p.dropExt
		return p.parseDropExtension()
	case tokenTextEqual(p.tok, "PROCEDURE"), tokenTextEqual(p.tok, "FUNCTION"):
		dst.Kind, dst.DropFunction = KindDropFunction, &p.dropFunc
		if tokenTextEqual(p.tok, "PROCEDURE") {
			dst.Kind = KindDropProcedure
		}
		return p.parseDropFunction()
	case tokenTextEqual(p.tok, "TRIGGER"):
		return p.parseDropTrigger(dst)
	case tokenTextEqual(p.tok, "PROPERTY"):
		dst.Kind, dst.DropPropertyGraph = KindDropPropertyGraph, &p.dropGraph
		return p.parseDropPropertyGraph()
	case p.atKeyword(kwMaterialized):
		p.advance()
		if err := p.expectKeyword(kwView, "VIEW after MATERIALIZED"); err != nil {
			return err
		}
		dst.Kind, dst.DropView = KindDropView, &p.dropView
		return p.parseDropView(true)
	default:
		if p.tok.kind == tokIdent {
			if kind := matchASCII(p.tok.text, "VIEW", "TYPE", "SCHEMA", "DOMAIN", "POLICY", "DATABASE", "PROCEDURE", "COLLATION", "MATERIALIZED"); kind != "" {
				return p.parseUnsupportedDrop(kind)
			}
		}
		return p.errHere("expected TABLE, INDEX, VIEW, or MATERIALIZED VIEW after DROP")
	}
}

func (p *Parser) parseDropTable() error {
	p.drop = DropTableStmt{}
	p.advance() // TABLE
	exists, err := p.parseIfExists()
	if err != nil {
		return err
	}
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.drop.IfExists, p.drop.Table, p.drop.Pos = exists, name, pos
	multiple, err := p.consumeExtraCommaNames(true)
	if err != nil {
		return err
	}
	behavior := p.acceptDropBehavior()
	if multiple {
		if err := p.expectEnd(); err != nil {
			return err
		}
		return p.featureNotSupportedHere("DROP TABLE of multiple tables is not supported")
	}
	p.drop.Cascade = behavior == dropCascade
	if err := p.rejectAlias(); err != nil {
		return err
	}
	return p.expectEnd()
}

func (p *Parser) consumeExtraCommaNames(isTable bool) (bool, error) {
	multiple := false
	for p.tok.kind == tokComma {
		multiple = true
		p.advance()
		var err error
		if isTable {
			_, _, err = p.parseTableName()
		} else {
			_, err = p.parseIndexName("an index name")
		}
		if err != nil {
			return false, err
		}
	}
	return multiple, nil
}

func (p *Parser) parseDropIndex() error {
	p.dropIndex = DropIndexStmt{}
	p.advance() // INDEX
	exists, err := p.parseIfExists()
	if err != nil {
		return err
	}
	p.dropIndex.IfExists, p.dropIndex.Pos = exists, p.tok.pos
	name, err := p.parseIndexName("an index name")
	if err != nil {
		return err
	}
	p.dropIndex.Name = name
	multiple, err := p.consumeExtraCommaNames(false)
	if err != nil {
		return err
	}
	if err := p.rejectUnsupportedDrop(multiple, p.acceptDropBehavior(),
		"DROP INDEX of multiple indexes is not supported",
		"DROP INDEX CASCADE is not supported"); err != nil {
		return err
	}
	if p.acceptKeyword(kwOn) {
		table, pos, err := p.parseTableName()
		if err != nil {
			return err
		}
		p.dropIndex.Table, p.dropIndex.HasTable, p.dropIndex.TablePos = table, true, pos
		if p.acceptDropBehavior() == dropCascade {
			if err := p.expectEnd(); err != nil {
				return err
			}
			return p.featureNotSupportedHere("DROP INDEX CASCADE is not supported")
		}
		if err := p.rejectAlias(); err != nil {
			return err
		}
	}
	return p.expectEnd()
}

func (p *Parser) parseTruncate() error {
	p.truncate = TruncateStmt{}
	p.truncateTables = p.truncateTables[:0]
	p.truncatePositions = p.truncatePositions[:0]
	p.advance() // TRUNCATE
	p.acceptKeyword(kwTable)
	name, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	p.truncate.Table, p.truncate.Pos = name, pos
	p.truncateTables = append(p.truncateTables, name)
	p.truncatePositions = append(p.truncatePositions, pos)
	for p.tok.kind == tokComma {
		p.advance()
		nextName, nextPos, err := p.parseTableName()
		if err != nil {
			return err
		}
		p.truncateTables = append(p.truncateTables, nextName)
		p.truncatePositions = append(p.truncatePositions, nextPos)
	}
	p.truncate.Tables = p.truncateTables
	p.truncate.Positions = p.truncatePositions
	if tokenTextEqual(p.tok, "RESTART") || tokenTextEqual(p.tok, "CONTINUE") {
		isRestart := tokenTextEqual(p.tok, "RESTART")
		option := "CONTINUE"
		if isRestart {
			option = "RESTART"
		}
		p.advance()
		if !tokenTextEqual(p.tok, "IDENTITY") {
			return p.errfHere("expected IDENTITY after %s", option)
		}
		p.advance()
		if isRestart {
			p.truncate.RestartIdentity = true
		} else {
			p.truncate.ContinueIdentity = true
		}
	}
	behavior := p.acceptDropBehavior()
	p.truncate.Cascade = behavior == dropCascade
	if err := p.rejectAlias(); err != nil {
		return err
	}
	return p.expectEnd()
}

type dropBehavior uint8

const (
	dropBehaviorNone dropBehavior = iota
	dropRestrict
	dropCascade
)

func (p *Parser) acceptDropBehavior() dropBehavior {
	if tokenTextEqual(p.tok, "CASCADE") {
		p.advance()
		return dropCascade
	}
	if tokenTextEqual(p.tok, "RESTRICT") {
		p.advance()
		return dropRestrict
	}
	return dropBehaviorNone
}

func (p *Parser) rejectUnsupportedDrop(multiple bool, behavior dropBehavior, multiMsg, cascadeMsg string) error {
	if !multiple && behavior != dropCascade {
		return nil
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	if multiple {
		return p.featureNotSupportedHere(multiMsg)
	}
	return p.featureNotSupportedHere(cascadeMsg)
}

// parseUnsupportedDrop validates the complete structural grammar before
// returning FeatureNotSupported. This distinction is observable over pgwire:
// a valid unsupported DROP is 0A000, while a prefix missing its required name,
// ON target, signature delimiter, or closing token remains 42601.
func (p *Parser) parseUnsupportedDrop(kind string) error {
	pos := p.tok.pos
	p.advance()
	if kind == "MATERIALIZED" {
		if !tokenTextEqual(p.tok, "VIEW") {
			return p.errHere("expected VIEW after MATERIALIZED")
		}
		p.advance()
		kind = "MATERIALIZED VIEW"
	}
	if _, err := p.parseIfExists(); err != nil {
		return err
	}

	switch kind {
	case "POLICY":
		if err := p.consumeUnsupportedQualifiedName("an object name"); err != nil {
			return err
		}
		if !p.acceptKeyword(kwOn) {
			return p.errfHere("expected ON after DROP %s name", kind)
		}
		if err := p.consumeUnsupportedQualifiedName("a table name"); err != nil {
			return err
		}
	case "FUNCTION", "PROCEDURE":
		if err := p.consumeUnsupportedDropNameList(true, true); err != nil {
			return err
		}
	default:
		allowMultiple := kind != "DATABASE" && kind != "EXTENSION" &&
			kind != "COLLATION"
		if err := p.consumeUnsupportedDropNameList(false, allowMultiple); err != nil {
			return err
		}
	}
	if kind == "DATABASE" && tokenTextEqual(p.tok, "WITH") {
		p.advance()
		if err := p.expect(tokLParen, "'(' after WITH"); err != nil {
			return err
		}
		if !tokenTextEqual(p.tok, "FORCE") {
			return p.errHere("expected FORCE in DROP DATABASE WITH option")
		}
		p.advance()
		if err := p.expect(tokRParen, "')' after FORCE"); err != nil {
			return err
		}
	}
	if kind != "DATABASE" && kind != "ROLE" && kind != "USER" {
		p.acceptDropBehavior()
	}
	if err := p.expectEnd(); err != nil {
		return err
	}
	return newFeatureNotSupportedError(
		p.lx.src, pos, "DROP "+kind+" is not supported",
	)
}

func (p *Parser) consumeUnsupportedDropNameList(
	signature bool,
	allowMultiple bool,
) error {
	for {
		if err := p.consumeUnsupportedQualifiedName("an object name"); err != nil {
			return err
		}
		if signature && p.tok.kind == tokLParen {
			if err := p.consumeUnsupportedParenthesized(); err != nil {
				return err
			}
		}
		if p.tok.kind != tokComma || !allowMultiple {
			return nil
		}
		p.advance()
	}
}

func (p *Parser) consumeUnsupportedQualifiedName(what string) error {
	for {
		if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
			return p.errfHere("expected %s", what)
		}
		if p.tok.text == "" {
			return p.errfHere("%s may not be empty", what)
		}
		p.advance()
		if p.tok.kind != tokDot {
			return nil
		}
		p.advance()
	}
}

func (p *Parser) consumeUnsupportedParenthesized() error {
	depth := 0
	argumentHasToken := false
	sawArgumentComma := false
	for {
		switch p.tok.kind {
		case tokEOF:
			return p.errHere("unterminated routine signature")
		case tokError:
			return p.errHere(p.tok.text)
		case tokLParen:
			if depth == 1 {
				argumentHasToken = true
			}
			depth++
			if depth > maxExprDepth {
				return p.errfHere(
					"routine signature nests deeper than %d levels", maxExprDepth,
				)
			}
		case tokRParen:
			if depth == 1 && sawArgumentComma && !argumentHasToken {
				return p.errHere("expected an argument type after ','")
			}
			depth--
			p.advance()
			if depth == 0 {
				return nil
			}
			continue
		case tokComma:
			if depth == 1 {
				if !argumentHasToken {
					return p.errHere("expected an argument type before ','")
				}
				argumentHasToken = false
				sawArgumentComma = true
				p.advance()
				continue
			}
		default:
			if depth == 1 {
				argumentHasToken = true
			}
		}
		p.advance()
	}
}

func tokenTextEqual(tok token, value string) bool {
	return tok.kind == tokIdent && equalFoldASCII(tok.text, value)
}

// A DropTableStmt is one parsed DROP TABLE.
type DropTableStmt struct {
	// Table is the table removed from the SQL catalog.
	Table string
	// IfExists makes dropping an absent table a successful no-op.
	IfExists bool
	// Cascade drops dependent foreign key constraints referencing Table.
	Cascade bool
	// Pos is the byte offset of the table name.
	Pos int
}

// A TruncateStmt is one parsed TRUNCATE [TABLE] table [, ...]
// [RESTART IDENTITY | CONTINUE IDENTITY] [CASCADE | RESTRICT] statement.
type TruncateStmt struct {
	// Table is the first table whose documents are to be removed.
	Table string
	// Pos is the byte offset of the first table name.
	Pos int
	// Tables lists all target tables in source order (always len >= 1,
	// with Tables[0] == Table).
	Tables []string
	// Positions lists the byte offset of each target in Tables.
	Positions []int
	// RestartIdentity resets owned sequences when RESTART IDENTITY is specified.
	RestartIdentity bool
	// ContinueIdentity records explicit CONTINUE IDENTITY.
	ContinueIdentity bool
	// Cascade truncates tables referencing any target via foreign keys.
	Cascade bool
}

// A DropIndexStmt is one parsed DROP INDEX statement.
type DropIndexStmt struct {
	// Name is the index removed from the catalog.
	Name string
	// IfExists makes an absent index a successful no-op.
	IfExists bool
	// Table is the optional table named by ON.
	Table string
	// HasTable records whether ON table was present.
	HasTable bool
	// Pos is the byte offset of the index name.
	Pos int
	// TablePos is the byte offset of Table when HasTable is true.
	TablePos int
}
