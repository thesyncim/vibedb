package sql

import "strings"

// AlterSettingScope is the catalog scope an ALTER ... SET writes.
type AlterSettingScope uint8

const (
	// AlterSettingSystem is ALTER SYSTEM.
	AlterSettingSystem AlterSettingScope = iota + 1
	// AlterSettingDatabase is ALTER DATABASE name.
	AlterSettingDatabase
	// AlterSettingRole is ALTER ROLE name|ALL [IN DATABASE db].
	AlterSettingRole
)

// AlterSettingStmt is ALTER SYSTEM SET|RESET, ALTER DATABASE name SET|RESET and
// ALTER ROLE name|ALL [IN DATABASE db] SET|RESET: a persisted default for a
// run-time setting.
type AlterSettingStmt struct {
	Scope AlterSettingScope
	// Role is the role name, empty for ALTER ROLE ALL.
	Role string
	// Database is the database name of ALTER DATABASE or IN DATABASE.
	Database string
	// Name is the parameter name, lower-cased unless quoted; empty with
	// ResetAll.
	Name string
	// Value is the value text of SET; empty for RESET.
	Value string
	// Reset marks RESET name and SET name TO DEFAULT.
	Reset bool
	// ResetAll marks RESET ALL.
	ResetAll bool
	Pos      int
}

// Tag returns the command tag PostgreSQL reports.
func (s *AlterSettingStmt) Tag() string {
	switch s.Scope {
	case AlterSettingSystem:
		return "ALTER SYSTEM"
	case AlterSettingDatabase:
		return "ALTER DATABASE"
	}
	return "ALTER ROLE"
}

// parseAlterSystem parses ALTER SYSTEM SET name { TO | = } value | DEFAULT and
// ALTER SYSTEM RESET name | ALL. The current token is SYSTEM.
func (p *Parser) parseAlterSystem(dst *Statement, pos int) error {
	p.advance() // SYSTEM
	p.alterSetting = AlterSettingStmt{Scope: AlterSettingSystem, Pos: pos}
	dst.Kind, dst.AlterSetting = KindAlterSetting, &p.alterSetting
	return p.parseAlterSettingAction()
}

// parseAlterDatabase parses ALTER DATABASE name SET ... | RESET .... The
// current token is DATABASE.
func (p *Parser) parseAlterDatabase(dst *Statement, pos int) error {
	p.advance() // DATABASE
	name, err := p.parseSettingIdent("a database name")
	if err != nil {
		return err
	}
	if !tokenTextEqual(p.tok, "SET") && !tokenTextEqual(p.tok, "RESET") {
		return p.featureNotSupportedHere("ALTER DATABASE supports SET and RESET of run-time parameters")
	}
	p.alterSetting = AlterSettingStmt{Scope: AlterSettingDatabase, Database: name, Pos: pos}
	dst.Kind, dst.AlterSetting = KindAlterSetting, &p.alterSetting
	return p.parseAlterSettingAction()
}

// parseAlterRoleSetting parses the tail of ALTER ROLE name|ALL after the role:
// [IN DATABASE db] SET ... | RESET .... role is empty for ALL.
func (p *Parser) parseAlterRoleSetting(dst *Statement, role string, pos int) error {
	p.alterSetting = AlterSettingStmt{Scope: AlterSettingRole, Role: role, Pos: pos}
	if p.acceptKeyword(kwIn) {
		if !tokenTextEqual(p.tok, "DATABASE") {
			return p.errHere("expected DATABASE after IN")
		}
		p.advance()
		db, err := p.parseSettingIdent("a database name")
		if err != nil {
			return err
		}
		p.alterSetting.Database = db
	}
	dst.Kind, dst.AlterSetting = KindAlterSetting, &p.alterSetting
	return p.parseAlterSettingAction()
}

// atAlterRoleSetting reports whether the token after an ALTER ROLE name starts
// a setting clause rather than role options.
func (p *Parser) atAlterRoleSetting() bool {
	return p.atKeyword(kwIn) || tokenTextEqual(p.tok, "SET") || tokenTextEqual(p.tok, "RESET")
}

func (p *Parser) parseSettingIdent(what string) (string, error) {
	switch p.tok.kind {
	case tokIdent:
		name := p.internLowerASCII(p.tok.text)
		p.advance()
		return name, nil
	case tokQuotedIdent:
		if p.tok.text == "" {
			return "", p.errfHere("%s may not be empty", what)
		}
		name := p.internToken(p.tok)
		p.advance()
		return name, nil
	}
	return "", p.errfHere("expected %s", what)
}

// parseSettingName reads a possibly dotted parameter name.
func (p *Parser) parseSettingName() (string, error) {
	name, err := p.parseSettingIdent("a configuration parameter name")
	if err != nil {
		return "", err
	}
	for p.tok.kind == tokDot {
		p.advance()
		part, err := p.parseSettingIdent("a configuration parameter name")
		if err != nil {
			return "", err
		}
		name += "." + part
	}
	return p.internString(name), nil
}

func (p *Parser) parseAlterSettingAction() error {
	switch {
	case tokenTextEqual(p.tok, "SET"):
		p.advance()
		name, err := p.parseSettingName()
		if err != nil {
			return err
		}
		p.alterSetting.Name = name
		if tokenTextEqual(p.tok, "FROM") {
			return p.featureNotSupportedHere("SET ... FROM CURRENT is not supported; name the value")
		}
		if p.tok.kind != tokEq && !p.atKeyword(kwTo) {
			return p.errHere("expected '=' or TO after configuration parameter name")
		}
		p.advance()
		// Reuse the SET value grammar, which fills p.setConfig.
		p.setConfig = SetConfigStmt{}
		if err := p.parseSetConfigValue(); err != nil {
			return err
		}
		p.alterSetting.Value, p.alterSetting.Reset = p.setConfig.Value, p.setConfig.Reset
		return nil
	case tokenTextEqual(p.tok, "RESET"):
		p.advance()
		if p.atKeyword(kwAll) {
			p.advance()
			p.alterSetting.ResetAll, p.alterSetting.Reset = true, true
			return p.expectEnd()
		}
		name, err := p.parseSettingName()
		if err != nil {
			return err
		}
		p.alterSetting.Name, p.alterSetting.Reset = name, true
		return p.expectEnd()
	}
	return p.errfHere("expected SET or RESET after %s", strings.ToUpper(p.alterSetting.Tag()))
}
