package sql

// DoStmt carries a quoted anonymous PL/pgSQL block. The driver compiles the
// source during preparation. Anonymous blocks take no parameters.
type DoStmt struct {
	Source string
	Pos    int
}

type unknownDoLanguage struct{ *ParseError }

func (*unknownDoLanguage) SQLState() string { return "42704" }
func (e *unknownDoLanguage) Unwrap() error  { return e.ParseError }

func (p *Parser) parseDo(dst *Statement) error {
	p.advance() // DO
	var body, language bool
	for {
		switch {
		case tokenTextEqual(p.tok, "LANGUAGE"):
			if language {
				return p.errHere("duplicate LANGUAGE clause in DO")
			}
			p.advance()
			if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent && p.tok.kind != tokString {
				return p.errHere("expected language name after LANGUAGE")
			}
			// Only bare identifiers fold case.
			languageIs := func(name string) bool { return p.tok.text == name || tokenTextEqual(p.tok, name) }
			switch {
			case languageIs("plpgsql"):
			case languageIs("sql"), languageIs("c"), languageIs("internal"), languageIs("wasm"):
				return p.featureNotSupportedHere("DO supports only LANGUAGE plpgsql")
			default:
				return &unknownDoLanguage{newParseError(p.lx.src, p.tok.pos, "unknown DO language "+p.tok.text)}
			}
			language = true
			p.advance()
		case p.tok.kind == tokString:
			if body {
				return p.errHere("duplicate code block in DO")
			}
			p.doStmt = DoStmt{Source: p.internToken(p.tok), Pos: p.tok.pos}
			body = true
			p.advance()
		default:
			if !body {
				return p.errHere("DO requires a quoted code block")
			}
			dst.Kind, dst.Do = KindDo, &p.doStmt
			return p.expectEnd()
		}
	}
}
