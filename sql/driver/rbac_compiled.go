package driver

import (
	"fmt"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (k RBACObjectKind) byteTag() byte {
	switch k {
	case RBACObjectTable:
		return 1
	case RBACObjectSchema:
		return 2
	case RBACObjectSequence:
		return 3
	case RBACObjectDatabase:
		return 4
	default:
		return 0
	}
}

func encodeRBACObjKey(buf []byte, kind RBACObjectKind, name string) []byte {
	n := 1 + len(name)
	var out []byte
	if n <= len(buf) {
		out = buf[:n]
	} else {
		out = make([]byte, n)
	}
	out[0] = kind.byteTag()
	copy(out[1:], name)
	return out
}

type compiledRoleEntry struct {
	role        RBACRole
	tablePrivs  bytemap.Table[uint8]
	objectPrivs bytemap.Table[uint8]
	memberOf    bytemap.Set
}

// CompiledRBAC is an immutable, pre-flattened privilege evaluation index built
// from an RBACCatalogSnapshot. Readers evaluate checks lock-free in O(1).
type CompiledRBAC struct {
	snapshot    RBACCatalogSnapshot
	roles       bytemap.Table[compiledRoleEntry]
	publicTable bytemap.Table[uint8]
	publicObj   bytemap.Table[uint8]
}

// CompileRBAC compiles snap into an immutable CompiledRBAC index.
func CompileRBAC(snap RBACCatalogSnapshot) *CompiledRBAC {
	cp := snap.Clone()
	cp.Normalize()
	c := &CompiledRBAC{
		snapshot: cp,
	}
	c.roles.Reserve(len(cp.Roles))
	// Index direct grants by grantee.
	var directTable bytemap.Table[*bytemap.Table[uint8]]
	var directObj bytemap.Table[*bytemap.Table[uint8]]
	directTable.Reserve(len(cp.Roles) + 1)
	directObj.Reserve(len(cp.Roles) + 1)
	var objKeyBuf [64]byte
	for _, g := range cp.Grants {
		if g.Privileges == 0 {
			continue
		}
		granteeBytes := byteview.Bytes(g.Grantee)
		if g.ObjectKind == RBACObjectTable {
			m, _ := directTable.Get(granteeBytes)
			if m == nil {
				m = &bytemap.Table[uint8]{}
				directTable.Put(granteeBytes, m)
			}
			objNameBytes := byteview.Bytes(g.ObjectName)
			if ptr, ok := m.GetPtr(objNameBytes); ok {
				*ptr |= g.Privileges
			} else {
				m.Put(objNameBytes, g.Privileges)
			}
		}
		om, _ := directObj.Get(granteeBytes)
		if om == nil {
			om = &bytemap.Table[uint8]{}
			directObj.Put(granteeBytes, om)
		}
		okBytes := encodeRBACObjKey(objKeyBuf[:], g.ObjectKind, g.ObjectName)
		if ptr, ok := om.GetPtr(okBytes); ok {
			*ptr |= g.Privileges
		} else {
			om.Put(okBytes, g.Privileges)
		}
	}
	pubTblPtr, _ := directTable.Get(byteview.Bytes(sqlast.PublicRole))
	if pubTblPtr != nil {
		c.publicTable = *pubTblPtr
	}
	pubObjPtr, _ := directObj.Get(byteview.Bytes(sqlast.PublicRole))
	if pubObjPtr != nil {
		c.publicObj = *pubObjPtr
	}

	var roleByName bytemap.Table[*RBACRole]
	roleByName.Reserve(len(cp.Roles))
	for i := range cp.Roles {
		roleByName.Put(byteview.Bytes(cp.Roles[i].Name), &cp.Roles[i])
	}

	var inheritedFrom bytemap.Set
	var stack []string
	for i := range cp.Roles {
		r := cp.Roles[i]
		entry := compiledRoleEntry{role: r}
		// Full transitive membership closure for SET ROLE authorization.
		if len(r.MemberOf) != 0 {
			entry.memberOf.Reserve(len(r.MemberOf))
			stack = stack[:0]
			for _, p := range r.MemberOf {
				if entry.memberOf.Add(byteview.Bytes(p)) {
					stack = append(stack, p)
				}
			}
			for len(stack) > 0 {
				cur := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if pm, _ := roleByName.Get(byteview.Bytes(cur)); pm != nil {
					for _, gp := range pm.MemberOf {
						if entry.memberOf.Add(byteview.Bytes(gp)) {
							stack = append(stack, gp)
						}
					}
				}
			}
		}

		// Inheritable ancestor closure (follows edges only through roles with Inherit == true).
		inheritedFrom.Reset()
		if r.Inherit && len(r.MemberOf) != 0 {
			stack = stack[:0]
			for _, p := range r.MemberOf {
				if inheritedFrom.Add(byteview.Bytes(p)) {
					stack = append(stack, p)
				}
			}
			for len(stack) > 0 {
				cur := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if pm, _ := roleByName.Get(byteview.Bytes(cur)); pm != nil && pm.Inherit {
					for _, gp := range pm.MemberOf {
						if inheritedFrom.Add(byteview.Bytes(gp)) {
							stack = append(stack, gp)
						}
					}
				}
			}
		}

		if !r.Superuser {
			roleBytes := byteview.Bytes(r.Name)
			tblTotal := c.publicTable.Len()
			dtSelf, _ := directTable.Get(roleBytes)
			if dtSelf != nil {
				tblTotal += dtSelf.Len()
			}
			inheritedFrom.Iterate(func(parent []byte) bool {
				if dt, _ := directTable.Get(parent); dt != nil {
					tblTotal += dt.Len()
				}
				return true
			})
			if tblTotal > 0 {
				entry.tablePrivs.Reserve(tblTotal)
				mergeByteTbl := func(src *bytemap.Table[uint8]) {
					if src == nil || src.Len() == 0 {
						return
					}
					src.Iterate(func(k []byte, v uint8) bool {
						if ptr, ok := entry.tablePrivs.GetPtr(k); ok {
							*ptr |= v
						} else {
							entry.tablePrivs.Put(k, v)
						}
						return true
					})
				}
				mergeByteTbl(pubTblPtr)
				mergeByteTbl(dtSelf)
				inheritedFrom.Iterate(func(parent []byte) bool {
					if dt, _ := directTable.Get(parent); dt != nil {
						mergeByteTbl(dt)
					}
					return true
				})
			}

			objTotal := c.publicObj.Len()
			dobSelf, _ := directObj.Get(roleBytes)
			if dobSelf != nil {
				objTotal += dobSelf.Len()
			}
			inheritedFrom.Iterate(func(parent []byte) bool {
				if dob, _ := directObj.Get(parent); dob != nil {
					objTotal += dob.Len()
				}
				return true
			})
			if objTotal > 0 {
				entry.objectPrivs.Reserve(objTotal)
				mergeObjTbl := func(src *bytemap.Table[uint8]) {
					if src == nil || src.Len() == 0 {
						return
					}
					src.Iterate(func(k []byte, v uint8) bool {
						if ptr, ok := entry.objectPrivs.GetPtr(k); ok {
							*ptr |= v
						} else {
							entry.objectPrivs.Put(k, v)
						}
						return true
					})
				}
				mergeObjTbl(pubObjPtr)
				mergeObjTbl(dobSelf)
				inheritedFrom.Iterate(func(parent []byte) bool {
					if dob, _ := directObj.Get(parent); dob != nil {
						mergeObjTbl(dob)
					}
					return true
				})
			}
		}
		c.roles.Put(byteview.Bytes(r.Name), entry)
	}
	return c
}

// Generation returns the CAS generation of this compiled snapshot.
func (c *CompiledRBAC) Generation() uint64 {
	if c == nil {
		return 0
	}
	return c.snapshot.Generation
}

// HasRoles reports whether at least one role is defined in this snapshot.
func (c *CompiledRBAC) HasRoles() bool {
	return c != nil && c.roles.Len() > 0
}

// Snapshot returns a deep copy of the underlying RBACCatalogSnapshot.
func (c *CompiledRBAC) Snapshot() RBACCatalogSnapshot {
	if c == nil {
		return RBACCatalogSnapshot{}
	}
	return c.snapshot.Clone()
}

// Role looks up a role definition by exact name.
func (c *CompiledRBAC) Role(name string) (RBACRole, bool) {
	if c == nil {
		return RBACRole{}, false
	}
	e, ok := c.roles.GetPtr(byteview.Bytes(name))
	if !ok {
		return RBACRole{}, false
	}
	return e.role.Clone(), true
}

// CanAuthenticate reports whether name is an active LOGIN role with a stored
// SCRAM-SHA-256 verifier that has not expired as of now.
func (c *CompiledRBAC) CanAuthenticate(name string, now time.Time) (string, bool) {
	if c == nil || name == "" {
		return "", false
	}
	e, ok := c.roles.GetPtr(byteview.Bytes(name))
	if !ok || !e.role.CanLogin || e.role.PasswordHash == "" {
		return "", false
	}
	if e.role.ValidUntil != nil && now.After(*e.role.ValidUntil) {
		return "", false
	}
	return e.role.PasswordHash, true
}

// CheckTablePrivilege verifies that role holds all privilege bits in need on table.
func (c *CompiledRBAC) CheckTablePrivilege(role, table string, need uint8) error {
	if role == "" || need == 0 {
		return nil
	}
	if need == uint8(sqlast.PrivSelect) && IsVirtualPGCatalogTable(table) {
		return nil
	}
	if c == nil {
		return permissionDeniedError(role, table, need)
	}
	entry, ok := c.roles.GetPtr(byteview.Bytes(role))
	if !ok {
		return permissionDeniedError(role, table, need)
	}
	if entry.role.Superuser {
		return nil
	}
	if privs, ok := entry.tablePrivs.Get(byteview.Bytes(table)); ok && privs&need == need {
		return nil
	}
	return permissionDeniedError(role, table, need)
}

// CheckObjectPrivilege verifies that role holds need on (kind, name).
func (c *CompiledRBAC) CheckObjectPrivilege(role string, kind RBACObjectKind, name string, need uint8) error {
	if role == "" || need == 0 {
		return nil
	}
	if kind == RBACObjectTable {
		return c.CheckTablePrivilege(role, name, need)
	}
	if c == nil {
		return permissionDeniedError(role, name, need)
	}
	entry, ok := c.roles.GetPtr(byteview.Bytes(role))
	if !ok {
		return permissionDeniedError(role, name, need)
	}
	if entry.role.Superuser {
		return nil
	}
	var keyBuf [64]byte
	if privs, ok := entry.objectPrivs.Get(encodeRBACObjKey(keyBuf[:], kind, name)); ok && privs&need == need {
		return nil
	}
	return permissionDeniedError(role, name, need)
}

// CheckSuperuser verifies that role is "" (default admin) or a SUPERUSER role.
func (c *CompiledRBAC) CheckSuperuser(role, action string) error {
	if role == "" {
		return nil
	}
	if c == nil {
		return superuserDeniedError(role, action)
	}
	entry, ok := c.roles.GetPtr(byteview.Bytes(role))
	if !ok || !entry.role.Superuser {
		return superuserDeniedError(role, action)
	}
	return nil
}

// CheckRoleAdmin verifies whether role may manage SQL roles (CREATE/ALTER/DROP ROLE).
// Superusers may manage any role; CREATEROLE roles may manage non-superuser roles.
func (c *CompiledRBAC) CheckRoleAdmin(role string, touchesSuperuser bool, action string) error {
	if role == "" {
		return nil
	}
	if c == nil {
		return superuserDeniedError(role, action)
	}
	entry, ok := c.roles.GetPtr(byteview.Bytes(role))
	if !ok {
		return superuserDeniedError(role, action)
	}
	if entry.role.Superuser {
		return nil
	}
	if entry.role.CreateRole && !touchesSuperuser {
		return nil
	}
	return superuserDeniedError(role, action)
}

// CanSetRole checks whether a session with (activeRole, loginRole) may execute
// SET ROLE target.
func (c *CompiledRBAC) CanSetRole(activeRole, loginRole, target string) error {
	if c == nil {
		return fmt.Errorf("%w: %q", ErrRoleNotFound, target)
	}
	if !c.roles.Has(byteview.Bytes(target)) {
		return fmt.Errorf("%w: %q", ErrRoleNotFound, target)
	}
	if activeRole == "" || activeRole == target {
		return nil
	}
	if loginRole != "" && target == loginRole {
		return nil
	}
	curEntry, ok := c.roles.GetPtr(byteview.Bytes(activeRole))
	if !ok {
		return &PermissionDeniedError{
			Detail: fmt.Sprintf("active role %q no longer exists", activeRole),
		}
	}
	if curEntry.role.Superuser {
		return nil
	}
	if curEntry.memberOf.Has(byteview.Bytes(target)) {
		return nil
	}
	return &PermissionDeniedError{
		Detail: fmt.Sprintf("role %q is not a member of role %q", activeRole, target),
	}
}

// RoleInfos returns sorted RoleInfo entries suitable for pg_catalog.pg_roles
// and psql \du.
func (c *CompiledRBAC) RoleInfos() []RoleInfo {
	if c == nil || len(c.snapshot.Roles) == 0 {
		return nil
	}
	oids := newPGCatalogOIDAllocator()
	out := make([]RoleInfo, 0, len(c.snapshot.Roles))
	for _, r := range c.snapshot.Roles {
		validUntil := ""
		if r.ValidUntil != nil {
			validUntil = r.ValidUntil.UTC().Format(time.RFC3339)
		}
		out = append(out, RoleInfo{
			OID:         oids.oidFor("role:" + r.Name),
			Name:        r.Name,
			Superuser:   r.Superuser,
			Inherit:     r.Inherit,
			CreateRole:  r.CreateRole,
			CreateDB:    r.CreateDB,
			CanLogin:    r.CanLogin,
			Replication: r.Replication,
			BypassRLS:   r.BypassRLS,
			ConnLimit:   r.ConnLimit,
			HasPassword: r.PasswordHash != "",
			ValidUntil:  validUntil,
			MemberOf:    slices.Clone(r.MemberOf),
		})
	}
	return out
}

// RBACRequirement is one coalesced (relation, privilege bitmask) check
// extracted from a parsed SQL statement.
type RBACRequirement struct {
	Table string
	Priv  uint8
}

// StatementRBACPlan summarizes the privilege requirements of a parsed SQL statement.
type StatementRBACPlan struct {
	Checks        []RBACRequirement
	Superuser     bool
	RoleAdmin     bool
	TouchSuper    bool
	Action        string
	IsRBACControl bool
	// WritesInWith is set when a WITH clause holds an INSERT, UPDATE or DELETE.
	WritesInWith bool
}

// ExtractStatementRBAC computes the RBAC privilege requirements of tree from
// the authored AST (before view expansion so GRANT SELECT ON view works).
func ExtractStatementRBAC(tree *sqlast.Statement) StatementRBACPlan {
	var plan StatementRBACPlan
	if tree == nil {
		return plan
	}
	if isRBACStatementKind(tree.Kind) {
		plan.IsRBACControl = true
	}
	var s stmt
	s.populateRBAC(tree)
	_ = sqlast.WalkStatementSelects(tree, func(q *sqlast.SelectStmt) error {
		if q.With == nil {
			return nil
		}
		for i := range q.With.CTEs {
			text := q.With.CTEs[i].MutationSQL
			if text == "" {
				continue
			}
			plan.WritesInWith = true
			sub, err := sqlast.ParseStatement(text)
			if err != nil {
				s.rbacSuperuser, s.rbacAction = true, "WITH"
				continue
			}
			s.populateRBAC(sub)
		}
		return nil
	})
	if len(s.rbacChecks) > 0 {
		plan.Checks = make([]RBACRequirement, len(s.rbacChecks))
		for i, c := range s.rbacChecks {
			plan.Checks[i] = RBACRequirement{Table: c.table, Priv: c.priv}
		}
	}
	plan.Superuser = s.rbacSuperuser
	plan.Action = s.rbacAction
	switch tree.Kind {
	case sqlast.KindCreateRole:
		plan.RoleAdmin = true
		if tree.CreateRole != nil && tree.CreateRole.Superuser {
			plan.TouchSuper = true
		}
	case sqlast.KindAlterRole:
		plan.RoleAdmin = true
		if tree.AlterRole != nil && tree.AlterRole.HasSuperuser {
			plan.TouchSuper = true
		}
	case sqlast.KindDropRole:
		plan.RoleAdmin = true
	}
	return plan
}
