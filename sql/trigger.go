package sql

// TriggerEvent identifies the row writes covered by a trigger.
type TriggerEvent uint8

const (
	TriggerInsert TriggerEvent = 1 << iota
	TriggerUpdate
	TriggerDelete
)

// CreateTriggerStmt describes a BEFORE or AFTER row or statement trigger.
type CreateTriggerStmt struct {
	Name, Table, Function     string
	OldTable, NewTable        string
	Events                    TriggerEvent
	Replace, After, Statement bool
}

// DropTriggerStmt removes one trigger from its owning table.
type DropTriggerStmt struct {
	Name, Table string
	IfExists    bool
}

func (p *Parser) parseCreateTrigger(dst *Statement, replace bool) error {
	p.advance() // TRIGGER
	name, _, err := p.parseExtensionName("a trigger name")
	if err != nil {
		return err
	}
	after := tokenTextEqual(p.tok, "AFTER")
	if !after && !tokenTextEqual(p.tok, "BEFORE") {
		return p.featureNotSupportedHere("expected BEFORE or AFTER")
	}
	p.advance()
	var events TriggerEvent
	for {
		var event TriggerEvent
		switch {
		case p.atKeyword(kwInsert):
			event = TriggerInsert
		case p.atKeyword(kwUpdate):
			event = TriggerUpdate
		case p.atKeyword(kwDelete):
			event = TriggerDelete
		case p.atKeyword(kwTruncate):
			return p.featureNotSupportedHere("TRUNCATE triggers are unsupported")
		default:
			return p.errHere("expected trigger event")
		}
		if events&event != 0 {
			return p.errHere("duplicate trigger event")
		}
		events |= event
		p.advance()
		if tokenTextEqual(p.tok, "OF") {
			return p.featureNotSupportedHere("column-specific triggers are unsupported")
		}
		if !p.acceptKeyword(kwOr) {
			break
		}
	}
	if err := p.expectKeyword(kwOn, "ON after trigger events"); err != nil {
		return err
	}
	table, _, err := p.parseTableName()
	if err != nil {
		return err
	}
	var oldTable, newTable string
	if tokenTextEqual(p.tok, "REFERENCING") {
		if !after || events&(events-1) != 0 {
			return p.featureNotSupportedHere("transition tables require a single AFTER event")
		}
		p.advance()
		for {
			old := tokenTextEqual(p.tok, "OLD")
			if !old && !tokenTextEqual(p.tok, "NEW") {
				break
			}
			p.advance()
			if err := p.expectKeyword(kwTable, "TABLE after OLD or NEW"); err != nil {
				return err
			}
			p.acceptKeyword(kwAs)
			alias, _, err := p.parseExtensionName("a transition table name")
			if err != nil {
				return err
			}
			if old {
				if oldTable != "" || events == TriggerInsert || alias == newTable {
					return p.errHere("invalid OLD TABLE binding")
				}
				oldTable = alias
			} else {
				if newTable != "" || events == TriggerDelete || alias == oldTable {
					return p.errHere("invalid NEW TABLE binding")
				}
				newTable = alias
			}
		}
		if oldTable == "" && newTable == "" {
			return p.errHere("expected OLD TABLE or NEW TABLE")
		}
	}
	// PostgreSQL defaults to FOR EACH STATEMENT when FOR is omitted.
	statement := true
	if tokenTextEqual(p.tok, "FOR") {
		p.advance()
		if tokenTextEqual(p.tok, "EACH") {
			p.advance()
		}
		switch {
		case tokenTextEqual(p.tok, "ROW"):
			statement = false
		case tokenTextEqual(p.tok, "STATEMENT"):
		default:
			return p.errHere("expected ROW or STATEMENT")
		}
		p.advance()
	}
	if !statement && (oldTable != "" || newTable != "") {
		return p.featureNotSupportedHere("transition tables require statement scope")
	}
	if tokenTextEqual(p.tok, "WHEN") {
		return p.featureNotSupportedHere("trigger WHEN conditions are unsupported")
	}
	if !tokenTextEqual(p.tok, "EXECUTE") {
		return p.errHere("expected EXECUTE FUNCTION")
	}
	p.advance()
	if !tokenTextEqual(p.tok, "FUNCTION") && !tokenTextEqual(p.tok, "PROCEDURE") {
		return p.errHere("expected FUNCTION or PROCEDURE after EXECUTE")
	}
	p.advance()
	head := p.tok
	function, _, err := p.parseExtensionName("a trigger function name")
	if err != nil {
		return err
	}
	if p.tok.kind == tokDot {
		if !isPublicSchemaToken(head) {
			return p.featureNotSupportedHere("trigger functions require the public schema")
		}
		p.advance()
		if function, _, err = p.parseExtensionName("a trigger function name"); err != nil {
			return err
		}
	}
	if err := p.expect(tokLParen, "'(' after trigger function"); err != nil {
		return err
	}
	if p.tok.kind != tokRParen {
		return p.featureNotSupportedHere("trigger arguments are unsupported")
	}
	p.advance()
	p.createTrigger = CreateTriggerStmt{OldTable: oldTable, NewTable: newTable, Name: name, Table: table, Function: function, Events: events, After: after, Statement: statement, Replace: replace}
	dst.Kind, dst.CreateTrigger = KindCreateTrigger, &p.createTrigger
	return p.expectEnd()
}

func (p *Parser) parseDropTrigger(dst *Statement) error {
	p.advance() // TRIGGER
	ifExists := p.acceptKeyword(kwIf)
	if ifExists {
		if err := p.expectKeyword(kwExists, "EXISTS after IF"); err != nil {
			return err
		}
	}
	name, _, err := p.parseExtensionName("a trigger name")
	if err != nil {
		return err
	}
	if err := p.expectKeyword(kwOn, "ON after trigger name"); err != nil {
		return err
	}
	table, _, err := p.parseTableName()
	if err != nil {
		return err
	}
	if p.acceptDropBehavior() == dropCascade {
		return p.featureNotSupportedHere("DROP TRIGGER CASCADE is unsupported")
	}
	p.dropTrigger = DropTriggerStmt{Name: name, Table: table, IfExists: ifExists}
	dst.Kind, dst.DropTrigger = KindDropTrigger, &p.dropTrigger
	return p.expectEnd()
}
