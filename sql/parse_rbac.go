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

func (p *Parser) parseRolePassword() (password string, isNull bool, err error) {
	if tokenTextEqual(p.tok, "ENCRYPTED") || tokenTextEqual(p.tok, "UNENCRYPTED") {
		p.advance()
		if !tokenTextEqual(p.tok, "PASSWORD") {
			return "", false, p.errHere("expected PASSWORD")
		}
	}
	p.advance() // PASSWORD
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "NULL") {
		p.advance()
		return "", true, nil
	}
	if p.tok.kind != tokString {
		return "", false, p.errHere("expected string literal or NULL after PASSWORD")
	}
	pw := p.internToken(p.tok)
	p.advance()
	return pw, false, nil
}

func (p *Parser) parseRoleValidUntil() (until string, isNull bool, err error) {
	p.advance() // VALID
	if !tokenTextEqual(p.tok, "UNTIL") {
		return "", false, p.errHere("expected UNTIL after VALID")
	}
	p.advance() // UNTIL
	if p.tok.kind == tokIdent && tokenTextEqual(p.tok, "NULL") {
		p.advance()
		return "", true, nil
	}
	if p.tok.kind != tokString {
		return "", false, p.errHere("expected timestamp string literal or NULL after VALID UNTIL")
	}
	val := p.internToken(p.tok)
	p.advance()
	return val, false, nil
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

	if p.atKeyword(kwWith) {
		p.advance()
		if p.tok.kind == tokEOF || p.tok.kind == tokSemicolon {
			return p.errHere("expected role option after WITH")
		}
	}

	var (
		hasSuperuser, hasLogin, hasCreateDB, hasCreateRole bool
		hasInherit, hasBypassRLS, hasReplication           bool
		hasConnLimit, hasPassword, hasValidUntil           bool
	)
	var inRoles []string
	for p.tok.kind != tokEOF && p.tok.kind != tokSemicolon {
		switch {
		case tokenTextEqual(p.tok, "SUPERUSER"):
			if hasSuperuser {
				return p.errHere("conflicting or redundant SUPERUSER option")
			}
			hasSuperuser = true
			p.createRole.Superuser = true
			p.advance()
		case tokenTextEqual(p.tok, "NOSUPERUSER"):
			if hasSuperuser {
				return p.errHere("conflicting or redundant NOSUPERUSER option")
			}
			hasSuperuser = true
			p.createRole.Superuser = false
			p.advance()
		case tokenTextEqual(p.tok, "LOGIN"):
			if hasLogin {
				return p.errHere("conflicting or redundant LOGIN option")
			}
			hasLogin = true
			p.createRole.Login = true
			p.advance()
		case tokenTextEqual(p.tok, "NOLOGIN"):
			if hasLogin {
				return p.errHere("conflicting or redundant NOLOGIN option")
			}
			hasLogin = true
			p.createRole.Login = false
			p.advance()
		case tokenTextEqual(p.tok, "CREATEDB"):
			if hasCreateDB {
				return p.errHere("conflicting or redundant CREATEDB option")
			}
			hasCreateDB = true
			p.createRole.CreateDB = true
			p.advance()
		case tokenTextEqual(p.tok, "NOCREATEDB"):
			if hasCreateDB {
				return p.errHere("conflicting or redundant NOCREATEDB option")
			}
			hasCreateDB = true
			p.createRole.CreateDB = false
			p.advance()
		case tokenTextEqual(p.tok, "CREATEROLE"):
			if hasCreateRole {
				return p.errHere("conflicting or redundant CREATEROLE option")
			}
			hasCreateRole = true
			p.createRole.CreateRole = true
			p.advance()
		case tokenTextEqual(p.tok, "NOCREATEROLE"):
			if hasCreateRole {
				return p.errHere("conflicting or redundant NOCREATEROLE option")
			}
			hasCreateRole = true
			p.createRole.CreateRole = false
			p.advance()
		case tokenTextEqual(p.tok, "INHERIT"):
			if hasInherit {
				return p.errHere("conflicting or redundant INHERIT option")
			}
			hasInherit = true
			p.createRole.HasInherit = true
			p.createRole.Inherit = true
			p.advance()
		case tokenTextEqual(p.tok, "NOINHERIT"):
			if hasInherit {
				return p.errHere("conflicting or redundant NOINHERIT option")
			}
			hasInherit = true
			p.createRole.HasInherit = true
			p.createRole.Inherit = false
			p.advance()
		case tokenTextEqual(p.tok, "BYPASSRLS"):
			if hasBypassRLS {
				return p.errHere("conflicting or redundant BYPASSRLS option")
			}
			hasBypassRLS = true
			p.createRole.BypassRLS = true
			p.advance()
		case tokenTextEqual(p.tok, "NOBYPASSRLS"):
			if hasBypassRLS {
				return p.errHere("conflicting or redundant NOBYPASSRLS option")
			}
			hasBypassRLS = true
			p.createRole.BypassRLS = false
			p.advance()
		case tokenTextEqual(p.tok, "REPLICATION"):
			if hasReplication {
				return p.errHere("conflicting or redundant REPLICATION option")
			}
			hasReplication = true
			p.createRole.Replication = true
			p.advance()
		case tokenTextEqual(p.tok, "NOREPLICATION"):
			if hasReplication {
				return p.errHere("conflicting or redundant NOREPLICATION option")
			}
			hasReplication = true
			p.createRole.Replication = false
			p.advance()
		case tokenTextEqual(p.tok, "CONNECTION"):
			if hasConnLimit {
				return p.errHere("conflicting or redundant CONNECTION LIMIT option")
			}
			limit, err := p.parseRoleConnLimit()
			if err != nil {
				return err
			}
			hasConnLimit = true
			p.createRole.HasConnLimit = true
			p.createRole.ConnLimit = limit
		case tokenTextEqual(p.tok, "PASSWORD"),
			tokenTextEqual(p.tok, "ENCRYPTED"),
			tokenTextEqual(p.tok, "UNENCRYPTED"):
			if hasPassword {
				return p.errHere("conflicting or redundant PASSWORD option")
			}
			pw, isNull, err := p.parseRolePassword()
			if err != nil {
				return err
			}
			hasPassword = true
			p.createRole.HasPassword = true
			p.createRole.Password = pw
			p.createRole.PasswordNull = isNull
		case tokenTextEqual(p.tok, "VALID"):
			if hasValidUntil {
				return p.errHere("conflicting or redundant VALID UNTIL option")
			}
			until, isNull, err := p.parseRoleValidUntil()
			if err != nil {
				return err
			}
			hasValidUntil = true
			p.createRole.HasValidUntil = !isNull
			p.createRole.ValidUntil = until
		case p.atKeyword(kwIn):
			p.advance() // IN
			if !tokenTextEqual(p.tok, "ROLE") && !tokenTextEqual(p.tok, "GROUP") {
				return p.errHere("expected ROLE after IN")
			}
			p.advance() // ROLE / GROUP
			for {
				parent, _, err := p.parseRoleName("a parent role name", false)
				if err != nil {
					return err
				}
				inRoles = append(inRoles, parent)
				if p.tok.kind != tokComma {
					break
				}
				p.advance()
			}
		default:
			return p.errHere("unexpected option in CREATE ROLE")
		}
	}
	if len(inRoles) > 0 {
		dst := p.names.allocDirty(len(inRoles))
		copy(dst, inRoles)
		p.createRole.InRoles = dst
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

	if p.atKeyword(kwWith) {
		p.advance()
		if p.tok.kind == tokEOF || p.tok.kind == tokSemicolon {
			return p.errHere("expected role option after WITH")
		}
	}

	for p.tok.kind != tokEOF && p.tok.kind != tokSemicolon {
		switch {
		case tokenTextEqual(p.tok, "SUPERUSER"):
			if p.alterRole.HasSuperuser {
				return p.errHere("conflicting or redundant SUPERUSER option")
			}
			p.alterRole.HasSuperuser = true
			p.alterRole.Superuser = true
			p.advance()
		case tokenTextEqual(p.tok, "NOSUPERUSER"):
			if p.alterRole.HasSuperuser {
				return p.errHere("conflicting or redundant NOSUPERUSER option")
			}
			p.alterRole.HasSuperuser = true
			p.alterRole.Superuser = false
			p.advance()
		case tokenTextEqual(p.tok, "LOGIN"):
			if p.alterRole.HasLogin {
				return p.errHere("conflicting or redundant LOGIN option")
			}
			p.alterRole.HasLogin = true
			p.alterRole.Login = true
			p.advance()
		case tokenTextEqual(p.tok, "NOLOGIN"):
			if p.alterRole.HasLogin {
				return p.errHere("conflicting or redundant NOLOGIN option")
			}
			p.alterRole.HasLogin = true
			p.alterRole.Login = false
			p.advance()
		case tokenTextEqual(p.tok, "CREATEDB"):
			if p.alterRole.HasCreateDB {
				return p.errHere("conflicting or redundant CREATEDB option")
			}
			p.alterRole.HasCreateDB = true
			p.alterRole.CreateDB = true
			p.advance()
		case tokenTextEqual(p.tok, "NOCREATEDB"):
			if p.alterRole.HasCreateDB {
				return p.errHere("conflicting or redundant NOCREATEDB option")
			}
			p.alterRole.HasCreateDB = true
			p.alterRole.CreateDB = false
			p.advance()
		case tokenTextEqual(p.tok, "CREATEROLE"):
			if p.alterRole.HasCreateRole {
				return p.errHere("conflicting or redundant CREATEROLE option")
			}
			p.alterRole.HasCreateRole = true
			p.alterRole.CreateRole = true
			p.advance()
		case tokenTextEqual(p.tok, "NOCREATEROLE"):
			if p.alterRole.HasCreateRole {
				return p.errHere("conflicting or redundant NOCREATEROLE option")
			}
			p.alterRole.HasCreateRole = true
			p.alterRole.CreateRole = false
			p.advance()
		case tokenTextEqual(p.tok, "INHERIT"):
			if p.alterRole.HasInherit {
				return p.errHere("conflicting or redundant INHERIT option")
			}
			p.alterRole.HasInherit = true
			p.alterRole.Inherit = true
			p.advance()
		case tokenTextEqual(p.tok, "NOINHERIT"):
			if p.alterRole.HasInherit {
				return p.errHere("conflicting or redundant NOINHERIT option")
			}
			p.alterRole.HasInherit = true
			p.alterRole.Inherit = false
			p.advance()
		case tokenTextEqual(p.tok, "BYPASSRLS"):
			if p.alterRole.HasBypassRLS {
				return p.errHere("conflicting or redundant BYPASSRLS option")
			}
			p.alterRole.HasBypassRLS = true
			p.alterRole.BypassRLS = true
			p.advance()
		case tokenTextEqual(p.tok, "NOBYPASSRLS"):
			if p.alterRole.HasBypassRLS {
				return p.errHere("conflicting or redundant NOBYPASSRLS option")
			}
			p.alterRole.HasBypassRLS = true
			p.alterRole.BypassRLS = false
			p.advance()
		case tokenTextEqual(p.tok, "REPLICATION"):
			if p.alterRole.HasReplication {
				return p.errHere("conflicting or redundant REPLICATION option")
			}
			p.alterRole.HasReplication = true
			p.alterRole.Replication = true
			p.advance()
		case tokenTextEqual(p.tok, "NOREPLICATION"):
			if p.alterRole.HasReplication {
				return p.errHere("conflicting or redundant NOREPLICATION option")
			}
			p.alterRole.HasReplication = true
			p.alterRole.Replication = false
			p.advance()
		case tokenTextEqual(p.tok, "CONNECTION"):
			if p.alterRole.HasConnLimit {
				return p.errHere("conflicting or redundant CONNECTION LIMIT option")
			}
			limit, err := p.parseRoleConnLimit()
			if err != nil {
				return err
			}
			p.alterRole.HasConnLimit = true
			p.alterRole.ConnLimit = limit
		case tokenTextEqual(p.tok, "PASSWORD"),
			tokenTextEqual(p.tok, "ENCRYPTED"),
			tokenTextEqual(p.tok, "UNENCRYPTED"):
			if p.alterRole.HasPassword {
				return p.errHere("conflicting or redundant PASSWORD option")
			}
			pw, isNull, err := p.parseRolePassword()
			if err != nil {
				return err
			}
			p.alterRole.HasPassword = true
			p.alterRole.Password = pw
			p.alterRole.PasswordNull = isNull
		case tokenTextEqual(p.tok, "VALID"):
			if p.alterRole.HasValidUntil {
				return p.errHere("conflicting or redundant VALID UNTIL option")
			}
			until, isNull, err := p.parseRoleValidUntil()
			if err != nil {
				return err
			}
			p.alterRole.HasValidUntil = true
			p.alterRole.ValidUntil = until
			p.alterRole.ValidUntilNull = isNull
		default:
			return p.errHere("unexpected option in ALTER ROLE")
		}
	}
	return p.expectEnd()
}

func (p *Parser) parseDropRole() error {
	p.dropRole = DropRoleStmt{}
	p.advance() // ROLE or USER
	if p.acceptKeyword(kwIf) {
		if err := p.expectKeyword(kwExists, "EXISTS after IF"); err != nil {
			return err
		}
		p.dropRole.IfExists = true
	}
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

func (p *Parser) parseGrantObjectName(what string) (string, int, error) {
	pos := p.tok.pos
	switch p.tok.kind {
	case tokIdent:
		if err := p.checkNameable(what); err != nil {
			return "", pos, err
		}
	case tokQuotedIdent:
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
			obj, _, err = p.parseCollectionName()
		} else {
			obj, _, err = p.parseGrantObjectName("an object name")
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

func (p *Parser) parseGrant() error {
	p.grant = GrantStmt{Pos: p.tok.pos}
	p.advance() // GRANT

	if p.isPrivilegeStatementStart() {
		privs, sawAll, err := p.parsePrivilegeList()
		if err != nil {
			return err
		}
		if err := p.expectKeyword(kwOn, "ON after privileges in GRANT"); err != nil {
			return err
		}
		objType, objs, err := p.parseGrantTarget()
		if err != nil {
			return err
		}
		p.grant.ObjectType = objType
		p.grant.Privileges = resolveAllPrivilegeMask(objType, privs, sawAll)
		if !tokenTextEqual(p.tok, "TO") {
			return p.errHere("expected TO in GRANT")
		}
		p.advance() // TO
		var grantees []string
		for {
			grantee, _, err := p.parseRoleName("a role name", true)
			if err != nil {
				return err
			}
			grantees = append(grantees, grantee)
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		objRun := p.names.allocDirty(len(objs))
		copy(objRun, objs)
		p.grant.Objects = objRun
		granteeRun := p.names.allocDirty(len(grantees))
		copy(granteeRun, grantees)
		p.grant.Grantees = granteeRun
		return p.expectEnd()
	}

	// Role membership grant: GRANT role1 [, ...] TO role2 [, ...]
	p.grant.IsRoleGrant = true
	var roles []string
	for {
		role, _, err := p.parseRoleName("a role name", false)
		if err != nil {
			return err
		}
		roles = append(roles, role)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if !tokenTextEqual(p.tok, "TO") {
		return p.errHere("expected TO in GRANT")
	}
	p.advance() // TO
	var grantees []string
	for {
		grantee, _, err := p.parseRoleName("a role name", false)
		if err != nil {
			return err
		}
		grantees = append(grantees, grantee)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	roleRun := p.names.allocDirty(len(roles))
	copy(roleRun, roles)
	p.grant.Roles = roleRun
	granteeRun := p.names.allocDirty(len(grantees))
	copy(granteeRun, grantees)
	p.grant.Grantees = granteeRun
	return p.expectEnd()
}

func (p *Parser) parseRevoke() error {
	p.revoke = RevokeStmt{Pos: p.tok.pos}
	p.advance() // REVOKE

	if p.isPrivilegeStatementStart() {
		privs, sawAll, err := p.parsePrivilegeList()
		if err != nil {
			return err
		}
		if err := p.expectKeyword(kwOn, "ON after privileges in REVOKE"); err != nil {
			return err
		}
		objType, objs, err := p.parseGrantTarget()
		if err != nil {
			return err
		}
		p.revoke.ObjectType = objType
		p.revoke.Privileges = resolveAllPrivilegeMask(objType, privs, sawAll)
		if err := p.expectKeyword(kwFrom, "FROM in REVOKE"); err != nil {
			return err
		}
		var grantees []string
		for {
			grantee, _, err := p.parseRoleName("a role name", true)
			if err != nil {
				return err
			}
			grantees = append(grantees, grantee)
			if p.tok.kind != tokComma {
				break
			}
			p.advance()
		}
		objRun := p.names.allocDirty(len(objs))
		copy(objRun, objs)
		p.revoke.Objects = objRun
		granteeRun := p.names.allocDirty(len(grantees))
		copy(granteeRun, grantees)
		p.revoke.Grantees = granteeRun
		return p.expectEnd()
	}

	// Role membership revoke: REVOKE role1 [, ...] FROM role2 [, ...]
	p.revoke.IsRoleRevoke = true
	var roles []string
	for {
		role, _, err := p.parseRoleName("a role name", false)
		if err != nil {
			return err
		}
		roles = append(roles, role)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if err := p.expectKeyword(kwFrom, "FROM in REVOKE"); err != nil {
		return err
	}
	var grantees []string
	for {
		grantee, _, err := p.parseRoleName("a role name", false)
		if err != nil {
			return err
		}
		grantees = append(grantees, grantee)
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	roleRun := p.names.allocDirty(len(roles))
	copy(roleRun, roles)
	p.revoke.Roles = roleRun
	granteeRun := p.names.allocDirty(len(grantees))
	copy(granteeRun, grantees)
	p.revoke.Grantees = granteeRun
	return p.expectEnd()
}

func (p *Parser) parseSetRole() error {
	setPos := p.tok.pos
	p.advance() // SET
	if !tokenTextEqual(p.tok, "ROLE") {
		return p.featureNotSupportedHere("SET is only supported for ROLE")
	}
	return p.parseSetRoleAfterKeyword(setPos)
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

func (p *Parser) parseResetRole() error {
	p.resetRole = ResetRoleStmt{Pos: p.tok.pos}
	p.advance() // RESET
	if !tokenTextEqual(p.tok, "ROLE") {
		return p.featureNotSupportedHere("RESET is only supported for ROLE")
	}
	p.advance() // ROLE
	return p.expectEnd()
}
