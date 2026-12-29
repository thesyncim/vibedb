package sql

// CreateExtensionStmt is one parsed CREATE EXTENSION statement:
//
//	CREATE EXTENSION [IF NOT EXISTS] extension_name
//	    [WITH] [SCHEMA schema_name] [VERSION version] [CASCADE]
type CreateExtensionStmt struct {
	Name        string
	IfNotExists bool
	Schema      string
	Version     string
	Cascade     bool
	Pos         int
}

// DropExtensionStmt is one parsed DROP EXTENSION statement:
//
//	DROP EXTENSION [IF EXISTS] extension_name [CASCADE | RESTRICT]
type DropExtensionStmt struct {
	Name     string
	IfExists bool
	Cascade  bool
	Restrict bool
	Pos      int
}

func (p *Parser) parseExtensionName(what string) (string, int, error) {
	pos := p.tok.pos
	switch p.tok.kind {
	case tokIdent:
		if err := p.checkNameable(what); err != nil {
			return "", pos, err
		}
	case tokQuotedIdent:
		// Quoted identifiers such as "uuid-ossp" are valid extension names.
	default:
		return "", pos, p.errfHere("expected %s", what)
	}
	if p.tok.text == "" {
		return "", pos, p.errfHere("%s may not be empty", what)
	}
	name := p.internToken(p.tok)
	p.advance()
	return name, pos, nil
}

func (p *Parser) parseExtensionVersionValue() (string, error) {
	switch p.tok.kind {
	case tokString, tokIdent, tokQuotedIdent:
		if p.tok.text == "" {
			return "", p.errHere("extension version may not be empty")
		}
		v := p.internToken(p.tok)
		p.advance()
		return v, nil
	default:
		return "", p.errHere("expected a version string or identifier after VERSION")
	}
}

func (p *Parser) parseCreateExtension() error {
	p.createExt = CreateExtensionStmt{}
	p.advance() // EXTENSION

	exists, err := p.parseIfNotExists()
	if err != nil {
		return err
	}
	p.createExt.IfNotExists = exists

	name, pos, err := p.parseExtensionName("an extension name")
	if err != nil {
		return err
	}
	p.createExt.Name, p.createExt.Pos = name, pos

	if p.atKeyword(kwWith) {
		p.advance()
		if p.tok.kind == tokEOF || p.tok.kind == tokSemicolon {
			return p.errHere("expected extension option after WITH")
		}
	}
	var hasSchema, hasVersion, hasCascade bool
	for p.tok.kind != tokEOF && p.tok.kind != tokSemicolon {
		switch {
		case tokenTextEqual(p.tok, "SCHEMA"):
			if hasSchema {
				return p.errHere("conflicting or redundant SCHEMA option in CREATE EXTENSION")
			}
			p.advance()
			if p.createExt.Schema, _, err = p.parseExtensionName("a schema name"); err != nil {
				return err
			}
			hasSchema = true
		case tokenTextEqual(p.tok, "VERSION"):
			if hasVersion {
				return p.errHere("conflicting or redundant VERSION option in CREATE EXTENSION")
			}
			p.advance()
			if p.createExt.Version, err = p.parseExtensionVersionValue(); err != nil {
				return err
			}
			hasVersion = true
		case tokenTextEqual(p.tok, "CASCADE"):
			if hasCascade {
				return p.errHere("conflicting or redundant CASCADE option in CREATE EXTENSION")
			}
			p.advance()
			p.createExt.Cascade, hasCascade = true, true
		default:
			return p.errHere("unexpected token in CREATE EXTENSION options")
		}
	}
	return p.expectEnd()
}

func (p *Parser) parseDropExtension() error {
	p.dropExt = DropExtensionStmt{}
	p.advance() // EXTENSION
	exists, err := p.parseIfExists()
	if err != nil {
		return err
	}
	name, pos, err := p.parseExtensionName("an extension name")
	if err != nil {
		return err
	}
	p.dropExt.IfExists, p.dropExt.Name, p.dropExt.Pos = exists, name, pos
	multiple := false
	for p.tok.kind == tokComma {
		multiple = true
		p.advance()
		if _, _, err := p.parseExtensionName("an extension name"); err != nil {
			return err
		}
	}
	behavior := p.acceptDropBehavior()
	p.dropExt.Cascade, p.dropExt.Restrict = behavior == dropCascade, behavior == dropRestrict
	if err := p.expectEnd(); err != nil {
		return err
	}
	if multiple {
		return p.featureNotSupportedHere("DROP EXTENSION of multiple extensions is not supported")
	}
	return nil
}
