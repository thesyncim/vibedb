package driver

import (
	"fmt"
	"sync"

	"github.com/thesyncim/vibedb-ext/rbac"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/settings"
)

// roleMeta is the durable catalog definition of one SQL role.
type roleMeta = rbac.RoleMeta

// rbacRoleEntry is the pre-flattened, immutable per-role privilege record stored
// inside an rbacSnapshot. It is never mutated after publication, so concurrent
// readers perform O(1) lock-free, 0-alloc lookups.
type rbacRoleEntry struct {
	superuser bool
	// privs maps relation name -> transitive uint8 privilege bitmask
	// (direct grants | all inherited role grants | PUBLIC grants).
	privs bytemap.Table[uint8]
	// memberOf holds all transitively inherited parent role names for O(1)
	// SET ROLE authorization checks.
	memberOf bytemap.Set
}

func (e *rbacRoleEntry) hasPrivilege(table string, need uint8) bool {
	if e.superuser {
		return true
	}
	mask, ok := e.privs.GetString(table)
	return ok && mask&need == need
}

func (e *rbacRoleEntry) isMemberOf(role string) bool {
	return e.memberOf.HasString(role)
}

// rbacSnapshot is an immutable copy-on-write snapshot of the entire RBAC
// catalog, published atomically via database.rbac (atomic.Pointer[rbacSnapshot]).
type rbacSnapshot struct {
	roleIndex   bytemap.Table[uint32]
	roles       []rbacRoleEntry
	publicPrivs bytemap.Table[uint8]
	// settingDefaults are the catalog defaults a new connection applies.
	settingDefaults []settings.Applied
}

func (s *rbacSnapshot) lookupRole(name string) (*rbacRoleEntry, bool) {
	if s == nil {
		return nil, false
	}
	idx, ok := s.roleIndex.GetString(name)
	if !ok || int(idx) >= len(s.roles) {
		return nil, false
	}
	return &s.roles[idx], true
}

// rbacRequirement is one coalesced (relation, privilege bitmask) check
// attached to a prepared stmt at prepare time and evaluated lock-free at
// execution time.
type rbacRequirement struct {
	table string
	priv  uint8
}

func permissionDeniedError(role, table string, need uint8) error {
	return &PermissionDeniedError{
		Detail: fmt.Sprintf("role %q lacks %s privilege on %q", role, formatPrivilegeMask(need), table),
	}
}

func superuserDeniedError(role, action string) error {
	return &PermissionDeniedError{
		Detail: fmt.Sprintf("role %q must be superuser to execute %s", role, action),
	}
}

func formatPrivilegeMask(mask uint8) string {
	return rbac.FormatPrivilegeMask(mask)
}

func isVirtualRBACTable(table string) bool {
	return isVirtualCatalogTable(table) || canonicalVirtualStatTable(table) != ""
}

// checkRolePrivilege checks whether role has all bits in need on table using the
// lock-free immutable COW snapshot. Zero allocations, zero locks, O(1).
func (d *database) checkRolePrivilege(role, table string, need uint8) error {
	if role == "" {
		return nil
	}
	snap := d.rbac.Load()
	if snap == nil {
		return permissionDeniedError(role, table, need)
	}
	entry, ok := snap.lookupRole(role)
	if !ok {
		return permissionDeniedError(role, table, need)
	}
	if entry.hasPrivilege(table, need) {
		return nil
	}
	return permissionDeniedError(role, table, need)
}

// checkRBAC enforces all privileges required by s for the connection's active
// role. When no role is active (default embedded superuser mode), this is a
// single empty-string check (0 ns, 0 allocs).
func (s *stmt) checkRBAC() error {
	role := s.conn.activeRole
	if role == "" {
		return nil
	}
	return s.checkRBACSlow(role)
}

func (s *stmt) checkRBACSlow(role string) error {
	snap := s.conn.db.rbac.Load()
	if snap == nil {
		if s.rbacSuperuser {
			return superuserDeniedError(role, s.rbacAction)
		}
		if len(s.rbacChecks) > 0 {
			return permissionDeniedError(role, s.rbacChecks[0].table, s.rbacChecks[0].priv)
		}
		return nil
	}
	entry, ok := snap.lookupRole(role)
	if !ok {
		if s.rbacSuperuser {
			return superuserDeniedError(role, s.rbacAction)
		}
		if len(s.rbacChecks) > 0 {
			return permissionDeniedError(role, s.rbacChecks[0].table, s.rbacChecks[0].priv)
		}
		return &PermissionDeniedError{Detail: fmt.Sprintf("active role %q no longer exists", role)}
	}
	if entry.superuser {
		return nil
	}
	if s.rbacSuperuser {
		return superuserDeniedError(role, s.rbacAction)
	}
	for i := range s.rbacChecks {
		req := s.rbacChecks[i]
		if !entry.hasPrivilege(req.table, req.priv) {
			return permissionDeniedError(role, req.table, req.priv)
		}
	}
	return nil
}

func isRBACStatementKind(kind sqlast.Kind) bool {
	return rbac.IsRBACStatementKind(kind)
}

func addRBACRequirement(reqs []rbacRequirement, table string, priv sqlast.TablePrivilege) []rbacRequirement {
	if table == "" || priv == 0 {
		return reqs
	}
	if priv == sqlast.PrivSelect && isVirtualRBACTable(table) {
		return reqs
	}
	mask := uint8(priv)
	for i := range reqs {
		if reqs[i].table == table {
			reqs[i].priv |= mask
			return reqs
		}
	}
	return append(reqs, rbacRequirement{table: table, priv: mask})
}

var rbacPlanPool = sync.Pool{New: func() any { return new(rbac.StatementRBACPlan) }}

// populateRBAC computes the statement's privilege requirements from the
// authored AST (before view expansion so GRANT SELECT ON view works).
func (s *stmt) populateRBAC(tree *sqlast.Statement) {
	if tree == nil {
		return
	}
	plan := rbacPlanPool.Get().(*rbac.StatementRBACPlan)
	rbac.PopulateStatementRBACInto(plan, tree, isVirtualRBACTable)
	for _, c := range plan.Checks {
		s.rbacChecks = addRBACRequirement(s.rbacChecks, c.Table, sqlast.TablePrivilege(c.Priv))
	}
	if plan.Superuser {
		s.rbacSuperuser = true
		s.rbacAction = plan.Action
	}
	clear(plan.Checks)
	plan.Checks = plan.Checks[:0]
	rbacPlanPool.Put(plan)
}
