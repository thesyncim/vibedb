package sql

import "strings"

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

func (p *Parser) parseCreateRole(defaultLogin bool) error {
	p.createRole = CreateRoleStmt{Login: defaultLogin}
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

	var hasSuperuser, hasLogin, hasCreateDB bool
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
		case p.atKeyword(kwIn):
			p.advance() // IN
			if !tokenTextEqual(p.tok, "ROLE") {
				return p.errHere("expected ROLE after IN")
			}
			p.advance() // ROLE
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

func privilegeFromToken(tok token) (TablePrivilege, bool) {
	if tok.kind != tokIdent {
		return 0, false
	}
	switch tok.kw {
	case kwSelect:
		return PrivSelect, true
	case kwInsert:
		return PrivInsert, true
	case kwUpdate:
		return PrivUpdate, true
	case kwDelete:
		return PrivDelete, true
	case kwTruncate:
		return PrivTruncate, true
	case kwAll:
		return PrivAll, true
	}
	return 0, false
}

func (p *Parser) parsePrivilegeList() (TablePrivilege, error) {
	var mask TablePrivilege
	for {
		priv, ok := privilegeFromToken(p.tok)
		if !ok {
			return 0, p.errHere("expected a privilege (SELECT, INSERT, UPDATE, DELETE, TRUNCATE, or ALL)")
		}
		p.advance()
		if priv == PrivAll && tokenTextEqual(p.tok, "PRIVILEGES") {
			p.advance()
		}
		mask |= priv
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	return mask, nil
}

func (p *Parser) parseGrant() error {
	p.grant = GrantStmt{Pos: p.tok.pos}
	p.advance() // GRANT

	if _, isPriv := privilegeFromToken(p.tok); isPriv {
		privs, err := p.parsePrivilegeList()
		if err != nil {
			return err
		}
		p.grant.Privileges = privs
		if err := p.expectKeyword(kwOn, "ON after privileges in GRANT"); err != nil {
			return err
		}
		if p.atKeyword(kwTable) {
			p.advance()
		}
		var objs []string
		for {
			obj, _, err := p.parseCollectionName()
			if err != nil {
				return err
			}
			objs = append(objs, obj)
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

	if _, isPriv := privilegeFromToken(p.tok); isPriv {
		privs, err := p.parsePrivilegeList()
		if err != nil {
			return err
		}
		p.revoke.Privileges = privs
		if err := p.expectKeyword(kwOn, "ON after privileges in REVOKE"); err != nil {
			return err
		}
		if p.atKeyword(kwTable) {
			p.advance()
		}
		var objs []string
		for {
			obj, _, err := p.parseCollectionName()
			if err != nil {
				return err
			}
			objs = append(objs, obj)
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
	p.setRole = SetRoleStmt{Pos: p.tok.pos}
	p.advance() // SET
	if !tokenTextEqual(p.tok, "ROLE") {
		return p.featureNotSupportedHere("SET is only supported for ROLE")
	}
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
