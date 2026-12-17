package sqlfunc

import (
	"fmt"
	"strings"
)

type diagnosticTarget struct {
	name    string
	message bool
}
type stackedDiagnostics []diagnosticTarget

func (*stackedDiagnostics) stmtTag() {}

func (p *parser) parseDiagnostics() (stmtNode, error) {
	_, _ = p.l.next()
	t, err := p.l.next()
	if err != nil || !t.isKeyword("STACKED") {
		return nil, fmt.Errorf("%w: expected GET STACKED DIAGNOSTICS", ErrUnsupportedBlock)
	}
	t, err = p.l.next()
	if err != nil || !t.isKeyword("DIAGNOSTICS") {
		return nil, fmt.Errorf("%w: expected DIAGNOSTICS", ErrCompile)
	}
	var targets stackedDiagnostics
	for {
		name, err := p.l.next()
		if err != nil || name.kind != tokIdent {
			return nil, fmt.Errorf("%w: expected diagnostics target", ErrCompile)
		}
		eq, err := p.l.next()
		if err != nil || eq.kind != tokEq && eq.kind != tokAssign {
			return nil, fmt.Errorf("%w: expected diagnostics assignment", ErrCompile)
		}
		item, err := p.l.next()
		if err != nil || !item.isKeyword("RETURNED_SQLSTATE") && !item.isKeyword("MESSAGE_TEXT") {
			return nil, fmt.Errorf("%w: diagnostics item %q", ErrUnsupportedBlock, item.raw)
		}
		targets = append(targets, diagnosticTarget{strings.ToLower(name.lit), item.isKeyword("MESSAGE_TEXT")})
		sep, err := p.l.next()
		if err != nil {
			return nil, err
		}
		if sep.kind == tokSemi {
			return &targets, nil
		}
		if sep.kind != tokComma {
			return nil, fmt.Errorf("%w: expected comma or semicolon after diagnostic item", ErrCompile)
		}
	}
}

// Read the actual handler frame, even when a nested declaration shadows
// SQLSTATE or SQLERRM. Ordinary store instructions enforce assignment casts.
func (c *compiler) emitDiagnostics(targets stackedDiagnostics) error {
	for _, target := range targets {
		b, ok := c.lookupLocal(target.name)
		if !ok || b.isConst {
			return fmt.Errorf("%w: diagnostics requires writable target %q", ErrCompile, target.name)
		}
		if c.handler == 0 {
			continue
		}
		r := &c.fn.regions[c.handler-1]
		slot := r.stateSlot
		if target.message {
			slot = r.messageSlot
		}
		c.emit(opLoadLocal, slot, 0)
		c.storeBinding(b)
	}
	if c.handler == 0 {
		c.emit(opRaiseCode, c.addBytesConst("0Z002GET STACKED DIAGNOSTICS cannot be used outside an exception handler"), 0)
	}
	return nil
}

// An ERRCODE literal may name a condition or provide the five-byte SQLSTATE.
func (p *parser) parseRaiseCode() (string, error) {
	_, _ = p.l.next()
	field, err := p.l.next()
	if err != nil || !field.isKeyword("ERRCODE") {
		return "", fmt.Errorf("%w: expected USING ERRCODE", ErrUnsupportedBlock)
	}
	eq, err := p.l.next()
	if err != nil || eq.kind != tokEq && eq.kind != tokAssign {
		return "", fmt.Errorf("%w: expected ERRCODE assignment", ErrCompile)
	}
	code, err := p.l.next()
	if err != nil || code.kind != tokString {
		return "", fmt.Errorf("%w: expected ERRCODE string literal", ErrUnsupportedBlock)
	}
	if len(code.lit) == 5 && strings.Trim(code.lit, "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ") == "" {
		return code.lit, nil
	}
	if state := conditionState(code.lit); len(state) == 5 {
		return state, nil
	}
	return "", &blockError{"42704", fmt.Errorf("%w: unknown ERRCODE %q", ErrCompile, code.lit)}
}
func (p *parser) isStackedDiagnostics() bool {
	next, err := p.l.peek2()
	return err == nil && next.isKeyword("STACKED")
}
