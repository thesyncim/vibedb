package sql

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
			if len(c.Args) >= 8 {
				return p.featureNotSupportedHere("procedures support at most eight arguments")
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
