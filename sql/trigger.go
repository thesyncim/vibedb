package sql

// TriggerEvent identifies the row writes covered by a trigger.
type TriggerEvent uint8

const (
	TriggerInsert TriggerEvent = 1 << iota
	TriggerUpdate
)

// CreateTriggerStmt describes a BEFORE INSERT OR UPDATE row trigger.
type CreateTriggerStmt struct {
	Name, Table, Function string
	Events                TriggerEvent
	Replace               bool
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
	if !tokenTextEqual(p.tok, "BEFORE") {
		return p.featureNotSupportedHere("only BEFORE row triggers are supported")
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
		case p.atKeyword(kwDelete), p.atKeyword(kwTruncate):
			return p.featureNotSupportedHere("triggers support only INSERT OR UPDATE")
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
	if events != TriggerInsert|TriggerUpdate {
		return p.featureNotSupportedHere("row validation requires both INSERT and UPDATE")
	}
	if err := p.expectKeyword(kwOn, "ON after trigger events"); err != nil {
		return err
	}
	table, _, err := p.parseTableName()
	if err != nil {
		return err
	}
	if !tokenTextEqual(p.tok, "FOR") {
		return p.featureNotSupportedHere("a trigger must specify FOR EACH ROW")
	}
	p.advance()
	if tokenTextEqual(p.tok, "EACH") {
		p.advance()
	}
	if !tokenTextEqual(p.tok, "ROW") {
		return p.featureNotSupportedHere("statement triggers are unsupported")
	}
	p.advance()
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
	p.createTrigger = CreateTriggerStmt{Name: name, Table: table, Function: function, Events: events, Replace: replace}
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
