package sql

import (
	"strconv"
	"strings"
)

// parseRoleName parses a role identifier (unquoted or quoted).
// When allowPublic is true, unquoted PUBLIC is canonicalized to PublicRole.
func (p *Parser) parseRoleName(what string, allowPublic bool) (string, int, error) {
	pos := p.tok.pos
	switch p.tok.kind {
	case tokIdent:
		if tokenTextEqual(p.tok, "PUBLIC") {
			if !allowPublic {
				return "", pos, p.errHere("role name cannot be PUBLIC")
			}
			p.advance()
			return PublicRole, pos, nil
		}
		if err := p.checkNameable(what); err != nil {
			return "", pos, err
		}
	case tokQuotedIdent:
		if !allowPublic && strings.EqualFold(p.tok.text, PublicRole) {
			return "", pos, p.errHere("role name cannot be PUBLIC")
		}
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

func (p *Parser) parseRoleConnLimit() (int32, error) {
	p.advance() // CONNECTION
	if !tokenTextEqual(p.tok, "LIMIT") {
		return 0, p.errHere("expected LIMIT after CONNECTION")
	}
	p.advance() // LIMIT
	neg := false
	if p.tok.kind == tokMinus {
		neg = true
		p.advance()
	}
	if p.tok.kind != tokNumber {
		return 0, p.errHere("expected integer after CONNECTION LIMIT")
	}
	raw := p.tok.text
	if neg {
		raw = "-" + raw
	}
	v, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || v < -1 {
		return 0, p.errHere("CONNECTION LIMIT must be -1 or a non-negative 32-bit integer")
	}
	p.advance()
	return int32(v), nil
}

type roleOptions struct {
	hasSuperuser, superuser     bool
	hasLogin, login             bool
	hasCreateDB, createDB       bool
	hasCreateRole, createRole   bool
	hasInherit, inherit         bool
	hasBypassRLS, bypassRLS     bool
	hasReplication, replication bool
	hasConnLimit                bool
	connLimit                   int32
	hasPassword, passwordNull   bool
	password                    string
	hasValidUntil, validNull    bool
	validUntil                  string
	inRoles                     []string
}

func (p *Parser) parseRoleBoolOpt(has, dst *bool, val bool, name string) error {
	if *has {
		return p.errfHere("conflicting or redundant %s option", name)
	}
	*has = true
	*dst = val
	p.advance()
	return nil
}

func (p *Parser) parseRoleOptions(opts *roleOptions, allowInRole bool, errMsg string) error {
	if p.atKeyword(kwWith) {
		p.advance()
		if p.tok.kind == tokEOF || p.tok.kind == tokSemicolon {
			return p.errHere("expected role option after WITH")
		}
	}
	for p.tok.kind != tokEOF && p.tok.kind != tokSemicolon {
		var err error
		switch {
		case tokenTextEqual(p.tok, "SUPERUSER"):
			err = p.parseRoleBoolOpt(&opts.hasSuperuser, &opts.superuser, true, "SUPERUSER")
		case tokenTextEqual(p.tok, "NOSUPERUSER"):
			err = p.parseRoleBoolOpt(&opts.hasSuperuser, &opts.superuser, false, "NOSUPERUSER")
		case tokenTextEqual(p.tok, "LOGIN"):
			err = p.parseRoleBoolOpt(&opts.hasLogin, &opts.login, true, "LOGIN")
		case tokenTextEqual(p.tok, "NOLOGIN"):
			err = p.parseRoleBoolOpt(&opts.hasLogin, &opts.login, false, "NOLOGIN")
		case tokenTextEqual(p.tok, "CREATEDB"):
			err = p.parseRoleBoolOpt(&opts.hasCreateDB, &opts.createDB, true, "CREATEDB")
		case tokenTextEqual(p.tok, "NOCREATEDB"):
			err = p.parseRoleBoolOpt(&opts.hasCreateDB, &opts.createDB, false, "NOCREATEDB")
		case tokenTextEqual(p.tok, "CREATEROLE"):
			err = p.parseRoleBoolOpt(&opts.hasCreateRole, &opts.createRole, true, "CREATEROLE")
		case tokenTextEqual(p.tok, "NOCREATEROLE"):
			err = p.parseRoleBoolOpt(&opts.hasCreateRole, &opts.createRole, false, "NOCREATEROLE")
		case tokenTextEqual(p.tok, "INHERIT"):
			err = p.parseRoleBoolOpt(&opts.hasInherit, &opts.inherit, true, "INHERIT")
		case tokenTextEqual(p.tok, "NOINHERIT"):
			err = p.parseRoleBoolOpt(&opts.hasInherit, &opts.inherit, false, "NOINHERIT")
		case tokenTextEqual(p.tok, "BYPASSRLS"):
			err = p.parseRoleBoolOpt(&opts.hasBypassRLS, &opts.bypassRLS, true, "BYPASSRLS")
		case tokenTextEqual(p.tok, "NOBYPASSRLS"):
			err = p.parseRoleBoolOpt(&opts.hasBypassRLS, &opts.bypassRLS, false, "NOBYPASSRLS")
		case tokenTextEqual(p.tok, "REPLICATION"):
			err = p.parseRoleBoolOpt(&opts.hasReplication, &opts.replication, true, "REPLICATION")
		case tokenTextEqual(p.tok, "NOREPLICATION"):
			err = p.parseRoleBoolOpt(&opts.hasReplication, &opts.replication, false, "NOREPLICATION")
		case tokenTextEqual(p.tok, "CONNECTION"):
			if opts.hasConnLimit {
				return p.errHere("conflicting or redundant CONNECTION LIMIT option")
			}
			opts.connLimit, err = p.parseRoleConnLimit()
			opts.hasConnLimit = true
		case tokenTextEqual(p.tok, "PASSWORD"),
			tokenTextEqual(p.tok, "ENCRYPTED"),
			tokenTextEqual(p.tok, "UNENCRYPTED"):
			if opts.hasPassword {
				return p.errHere("conflicting or redundant PASSWORD option")
			}
			opts.password, opts.passwordNull, err = p.parseRolePassword()
			opts.hasPassword = true
		case tokenTextEqual(p.tok, "VALID"):
			if opts.hasValidUntil {
				return p.errHere("conflicting or redundant VALID UNTIL option")
			}
			opts.validUntil, opts.validNull, err = p.parseRoleValidUntil()
			opts.hasValidUntil = true
		case allowInRole && p.atKeyword(kwIn):
			p.advance() // IN
			if !tokenTextEqual(p.tok, "ROLE") && !tokenTextEqual(p.tok, "GROUP") {
				return p.errHere("expected ROLE after IN")
			}
			p.advance() // ROLE / GROUP
			var parents []string
			parents, err = p.parseRoleList(false)
			opts.inRoles = append(opts.inRoles, parents...)
		default:
			return p.errHere(errMsg)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) parseStringOrNull(what string) (val string, isNull bool, err error) {
	if tokenTextEqual(p.tok, "NULL") {
		p.advance()
		return "", true, nil
	}
	if p.tok.kind != tokString {
		return "", false, p.errfHere("expected %s or NULL", what)
	}
	val = p.internToken(p.tok)
	p.advance()
	return val, false, nil
}

func (p *Parser) parseRolePassword() (password string, isNull bool, err error) {
	if tokenTextEqual(p.tok, "ENCRYPTED") || tokenTextEqual(p.tok, "UNENCRYPTED") {
		p.advance()
		if !tokenTextEqual(p.tok, "PASSWORD") {
			return "", false, p.errHere("expected PASSWORD")
		}
	}
	p.advance() // PASSWORD
	return p.parseStringOrNull("string literal")
}

func (p *Parser) parseRoleValidUntil() (until string, isNull bool, err error) {
	p.advance() // VALID
	if !tokenTextEqual(p.tok, "UNTIL") {
		return "", false, p.errHere("expected UNTIL after VALID")
	}
	p.advance() // UNTIL
	return p.parseStringOrNull("timestamp string literal")
}

func (p *Parser) parseCreateRole(defaultLogin bool) error {
	p.createRole = CreateRoleStmt{
		Login:     defaultLogin,
		Inherit:   true,
		ConnLimit: -1,
	}
	p.advance() // ROLE or USER
	exists, err := p.parseIfNotExists()
	if err != nil {
		return err
	}
	p.createRole.IfNotExists = exists
	name, pos, err := p.parseRoleName("a role name", false)
	if err != nil {
		return err
	}
	p.createRole.Name, p.createRole.Pos = name, pos

	opts := roleOptions{login: defaultLogin, inherit: true, connLimit: -1}
	if err := p.parseRoleOptions(&opts, true, "unexpected option in CREATE ROLE"); err != nil {
		return err
	}
	p.createRole.Superuser = opts.superuser
	p.createRole.Login = opts.login
	p.createRole.CreateDB = opts.createDB
	p.createRole.CreateRole = opts.createRole
	p.createRole.HasInherit = opts.hasInherit
	p.createRole.Inherit = opts.inherit
	p.createRole.BypassRLS = opts.bypassRLS
	p.createRole.Replication = opts.replication
	p.createRole.HasConnLimit = opts.hasConnLimit
	p.createRole.ConnLimit = opts.connLimit
	p.createRole.HasPassword = opts.hasPassword
	p.createRole.Password = opts.password
	p.createRole.PasswordNull = opts.passwordNull
	p.createRole.HasValidUntil = opts.hasValidUntil && !opts.validNull
	p.createRole.ValidUntil = opts.validUntil
	if len(opts.inRoles) > 0 {
		p.createRole.InRoles = p.copyNames(opts.inRoles)
	}
	return p.expectEnd()
}

func (p *Parser) parseAlterRole() error {
	p.alterRole = AlterRoleStmt{}
	p.advance() // ROLE or USER
	name, pos, err := p.parseRoleName("a role name", false)
	if err != nil {
		return err
	}
	p.alterRole.Name, p.alterRole.Pos = name, pos

	var opts roleOptions
	if err := p.parseRoleOptions(&opts, false, "unexpected option in ALTER ROLE"); err != nil {
		return err
	}
	p.alterRole.HasSuperuser = opts.hasSuperuser
	p.alterRole.Superuser = opts.superuser
	p.alterRole.HasLogin = opts.hasLogin
	p.alterRole.Login = opts.login
	p.alterRole.HasCreateDB = opts.hasCreateDB
	p.alterRole.CreateDB = opts.createDB
	p.alterRole.HasCreateRole = opts.hasCreateRole
	p.alterRole.CreateRole = opts.createRole
	p.alterRole.HasInherit = opts.hasInherit
	p.alterRole.Inherit = opts.inherit
	p.alterRole.HasBypassRLS = opts.hasBypassRLS
	p.alterRole.BypassRLS = opts.bypassRLS
	p.alterRole.HasReplication = opts.hasReplication
	p.alterRole.Replication = opts.replication
	p.alterRole.HasConnLimit = opts.hasConnLimit
	p.alterRole.ConnLimit = opts.connLimit
	p.alterRole.HasPassword = opts.hasPassword
	p.alterRole.Password = opts.password
	p.alterRole.PasswordNull = opts.passwordNull
	p.alterRole.HasValidUntil = opts.hasValidUntil
	p.alterRole.ValidUntil = opts.validUntil
	p.alterRole.ValidUntilNull = opts.validNull
	return p.expectEnd()
}

func (p *Parser) parseDropRole() error {
	p.dropRole = DropRoleStmt{}
	p.advance() // ROLE or USER
	exists, err := p.parseIfExists()
	if err != nil {
		return err
	}
	p.dropRole.IfExists = exists
	name, pos, err := p.parseRoleName("a role name", false)
	if err != nil {
		return err
	}
	p.dropRole.Name, p.dropRole.Pos = name, pos
	return p.expectEnd()
}

func privilegeFromToken(tok token) (priv TablePrivilege, isAll bool, ok bool) {
	if tok.kind != tokIdent {
		return 0, false, false
	}
	switch tok.kw {
	case kwSelect:
		return PrivSelect, false, true
	case kwInsert:
		return PrivInsert, false, true
	case kwUpdate:
		return PrivUpdate, false, true
	case kwDelete:
		return PrivDelete, false, true
	case kwTruncate:
		return PrivTruncate, false, true
	case kwCreate:
		return PrivCreate, false, true
	case kwAll:
		return PrivAll, true, true
	}
	if tokenTextEqual(tok, "REFERENCES") {
		return PrivReferences, false, true
	}
	if tokenTextEqual(tok, "USAGE") {
		return PrivUsage, false, true
	}
	return 0, false, false
}

// isPrivilegeStatementStart distinguishes privilege GRANT/REVOKE statements
// from role membership statements when a non-reserved privilege name (such as
// USAGE or REFERENCES) could also be a role identifier (e.g. GRANT usage TO bob).
func (p *Parser) isPrivilegeStatementStart() bool {
	priv, _, ok := privilegeFromToken(p.tok)
	if !ok {
		return false
	}
	if priv != PrivUsage && priv != PrivReferences {
		return true
	}
	savedLx, savedTok := p.lx, p.tok
	p.advance()
	next := p.tok
	p.lx, p.tok = savedLx, savedTok
	// In a role membership grant/revoke, a bare role name is followed by TO/FROM
	// (or comma + more role names + TO/FROM). If followed immediately by TO/FROM,
	// treat it as a role name.
	if next.kind == tokIdent && (tokenTextEqual(next, "TO") || next.kw == kwFrom) {
		return false
	}
	return true
}

func (p *Parser) parsePrivilegeList() (TablePrivilege, bool, error) {
	var mask TablePrivilege
	var sawAll bool
	for {
		priv, isAll, ok := privilegeFromToken(p.tok)
		if !ok {
			return 0, false, p.errHere("expected a privilege (SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, CREATE, USAGE, or ALL)")
		}
		p.advance()
		if isAll {
			sawAll = true
			if tokenTextEqual(p.tok, "PRIVILEGES") {
				p.advance()
			}
		} else {
			mask |= priv
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	return mask, sawAll, nil
}

func (p *Parser) copyNames(src []string) []string {
	dst := p.names.allocDirty(len(src))
	copy(dst, src)
	return dst
}

func (p *Parser) parseRoleList(allowPublic bool) ([]string, error) {
	var roles []string
	for {
		role, _, err := p.parseRoleName("a role name", allowPublic)
		if err != nil {
			return nil, err
		}
		roles = append(roles, role)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	return roles, nil
}

func (p *Parser) parseGrantTarget() (GrantObjectType, []string, error) {
	objType := GrantObjectTable
	switch {
	case p.atKeyword(kwTable):
		p.advance()
	case tokenTextEqual(p.tok, "SCHEMA"):
		objType = GrantObjectSchema
		p.advance()
	case tokenTextEqual(p.tok, "SEQUENCE"):
		objType = GrantObjectSequence
		p.advance()
	case tokenTextEqual(p.tok, "DATABASE"):
		objType = GrantObjectDatabase
		p.advance()
	}
	var objs []string
	for {
		var obj string
		var err error
		if objType == GrantObjectTable || objType == GrantObjectSequence {
			obj, _, err = p.parseTableName()
		} else {
			obj, _, err = p.parseExtensionName("an object name")
		}
		if err != nil {
			return objType, nil, err
		}
		objs = append(objs, obj)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	return objType, objs, nil
}

func resolveAllPrivilegeMask(objType GrantObjectType, mask TablePrivilege, sawAll bool) TablePrivilege {
	if !sawAll {
		return mask
	}
	switch objType {
	case GrantObjectSchema:
		return mask | PrivAllSchema
	case GrantObjectSequence:
		return mask | PrivAllSequence
	case GrantObjectDatabase:
		return mask | PrivAllDatabase
	default:
		return mask | PrivAll
	}
}

func (p *Parser) parseACLStmt(isGrant bool) (GrantStmt, error) {
	stmt := GrantStmt{Pos: p.tok.pos}
	p.advance() // GRANT or REVOKE
	verb := "REVOKE"
	if isGrant {
		verb = "GRANT"
	}
	expectDir := func() error {
		if isGrant {
			if !tokenTextEqual(p.tok, "TO") {
				return p.errHere("expected TO in GRANT")
			}
			p.advance()
			return nil
		}
		return p.expectKeyword(kwFrom, "FROM in REVOKE")
	}

	if p.isPrivilegeStatementStart() {
		privs, sawAll, err := p.parsePrivilegeList()
		if err != nil {
			return stmt, err
		}
		if err := p.expectKeyword(kwOn, "ON after privileges in "+verb); err != nil {
			return stmt, err
		}
		objType, objs, err := p.parseGrantTarget()
		if err != nil {
			return stmt, err
		}
		if err := expectDir(); err != nil {
			return stmt, err
		}
		grantees, err := p.parseRoleList(true)
		if err != nil {
			return stmt, err
		}
		stmt.ObjectType = objType
		stmt.Privileges = resolveAllPrivilegeMask(objType, privs, sawAll)
		stmt.Objects = p.copyNames(objs)
		stmt.Grantees = p.copyNames(grantees)
		return stmt, p.expectEnd()
	}

	// Role membership grant/revoke: GRANT|REVOKE role1 [, ...] TO|FROM role2 [, ...]
	stmt.IsRoleGrant = true
	roles, err := p.parseRoleList(false)
	if err != nil {
		return stmt, err
	}
	if err := expectDir(); err != nil {
		return stmt, err
	}
	grantees, err := p.parseRoleList(false)
	if err != nil {
		return stmt, err
	}
	stmt.Roles = p.copyNames(roles)
	stmt.Grantees = p.copyNames(grantees)
	return stmt, p.expectEnd()
}

func (p *Parser) parseGrant() error {
	var err error
	p.grant, err = p.parseACLStmt(true)
	return err
}

func (p *Parser) parseRevoke() error {
	g, err := p.parseACLStmt(false)
	if err != nil {
		return err
	}
	p.revoke = RevokeStmt{
		IsRoleRevoke: g.IsRoleGrant,
		ObjectType:   g.ObjectType,
		Privileges:   g.Privileges,
		Objects:      g.Objects,
		Roles:        g.Roles,
		Grantees:     g.Grantees,
		Pos:          g.Pos,
	}
	return nil
}

func (p *Parser) parseSetRoleAfterKeyword(setPos int) error {
	p.setRole = SetRoleStmt{Pos: setPos}
	p.advance() // ROLE
	if tokenTextEqual(p.tok, "NONE") || p.atKeyword(kwDefault) {
		p.setRole.None = true
		p.advance()
		return p.expectEnd()
	}
	if p.tok.kind == tokString {
		if p.tok.text == "" {
			return p.errHere("role name may not be empty")
		}
		name := p.internToken(p.tok)
		if strings.EqualFold(name, PublicRole) {
			return p.errHere("cannot SET ROLE to PUBLIC")
		}
		p.setRole.Role = name
		p.advance()
		return p.expectEnd()
	}
	name, _, err := p.parseRoleName("a role name or NONE", false)
	if err != nil {
		return err
	}
	p.setRole.Role = name
	return p.expectEnd()
}
