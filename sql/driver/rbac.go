package driver

import (
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/settings"
	"github.com/thesyncim/vibemem/memlife"
)

// roleMeta is the durable catalog definition of one SQL role.
type roleMeta struct {
	Superuser    bool     `json:"superuser,omitempty"`
	Login        bool     `json:"login,omitempty"`
	CreateDB     bool     `json:"createdb,omitempty"`
	CreateRole   bool     `json:"createrole,omitempty"`
	NoInherit    bool     `json:"no_inherit,omitempty"`
	BypassRLS    bool     `json:"bypassrls,omitempty"`
	Replication  bool     `json:"replication,omitempty"`
	HasConnLimit bool     `json:"-"`
	ConnLimit    int32    `json:"connlimit,omitempty"`
	PasswordHash string   `json:"password_hash,omitempty"`
	ValidUntil   string   `json:"valid_until,omitempty"`
	InRoles      []string `json:"in_roles,omitempty"`
}

func (m *roleMeta) effectiveConnLimit() int32 {
	if m == nil {
		return -1
	}
	if !m.HasConnLimit && m.ConnLimit == 0 {
		return -1
	}
	return m.ConnLimit
}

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
	var parts []string
	if mask&uint8(sqlast.PrivSelect) != 0 {
		parts = append(parts, "SELECT")
	}
	if mask&uint8(sqlast.PrivInsert) != 0 {
		parts = append(parts, "INSERT")
	}
	if mask&uint8(sqlast.PrivUpdate) != 0 {
		parts = append(parts, "UPDATE")
	}
	if mask&uint8(sqlast.PrivDelete) != 0 {
		parts = append(parts, "DELETE")
	}
	if mask&uint8(sqlast.PrivTruncate) != 0 {
		parts = append(parts, "TRUNCATE")
	}
	if mask&uint8(sqlast.PrivReferences) != 0 {
		parts = append(parts, "REFERENCES")
	}
	if mask&uint8(sqlast.PrivCreate) != 0 {
		parts = append(parts, "CREATE")
	}
	if mask&uint8(sqlast.PrivUsage) != 0 {
		parts = append(parts, "USAGE")
	}
	if len(parts) == 0 {
		return "NONE"
	}
	return strings.Join(parts, ", ")
}

// checkPrivilege checks whether role has all bits in need on table using the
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
	switch kind {
	case sqlast.KindCreateRole, sqlast.KindAlterRole, sqlast.KindDropRole,
		sqlast.KindGrant, sqlast.KindRevoke,
		sqlast.KindSetRole, sqlast.KindResetRole, sqlast.KindAlterSetting:
		return true
	default:
		return false
	}
}

func addRBACRequirement(reqs []rbacRequirement, table string, priv sqlast.TablePrivilege) []rbacRequirement {
	if table == "" || priv == 0 {
		return reqs
	}
	if priv == sqlast.PrivSelect && (isVirtualCatalogTable(table) || canonicalVirtualStatTable(table) != "") {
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

type rbacSelectVisitor struct {
	s      *stmt
	target string
	own    [2]*sqlast.SelectStmt
	fn     func(*sqlast.SelectStmt) error
}

var rbacSelectVisitorPool = memlife.NewPool[rbacSelectVisitor](func() *rbacSelectVisitor {
	v := &rbacSelectVisitor{}
	v.fn = v.visit
	return v
}, func(v *rbacSelectVisitor) bool {
	v.s, v.target, v.own = nil, "", [2]*sqlast.SelectStmt{}
	return true
})

func (v *rbacSelectVisitor) visit(q *sqlast.SelectStmt) error {
	covered := q == v.own[0] || q == v.own[1]
	for i := range q.From {
		ref := &q.From[i]
		if ref.Kind != sqlast.RelationTable {
			continue
		}
		if covered && ref.Name == v.target {
			covered = false
			continue
		}
		v.s.rbacChecks = addRBACRequirement(v.s.rbacChecks, ref.Name, sqlast.PrivSelect)
	}
	return nil
}

// populateRBAC computes the statement's privilege requirements from
// the authored AST (before view expansion so GRANT SELECT ON view works).
//
// Every table that a query of the statement reads, in any clause, needs
// SELECT. The one exception is the reference by which the statement's own
// WHERE and RETURNING name the target: it needs SELECT only when the
// statement reads a column of it, as in PostgreSQL.
func (s *stmt) populateRBAC(tree *sqlast.Statement) {
	if tree == nil {
		return
	}
	var target string
	var own [2]*sqlast.SelectStmt
	switch tree.Kind {
	case sqlast.KindSelect:
	case sqlast.KindInsert:
		if ins := tree.Insert; ins != nil {
			priv := sqlast.PrivInsert
			if ins.OnConflictUpdate != nil {
				priv |= sqlast.PrivUpdate
			}
			s.rbacChecks = addRBACRequirement(s.rbacChecks, ins.Table, priv)
			target, own[0] = ins.Table, ins.Returning
		}
	case sqlast.KindUpdate:
		if up := tree.Update; up != nil {
			s.rbacChecks = addRBACRequirement(s.rbacChecks, up.Table, sqlast.PrivUpdate)
			target, own = up.Table, [2]*sqlast.SelectStmt{up.Filter, up.Returning}
		}
	case sqlast.KindDelete:
		if del := tree.Delete; del != nil {
			s.rbacChecks = addRBACRequirement(s.rbacChecks, del.Table, sqlast.PrivDelete)
			target, own = del.Table, [2]*sqlast.SelectStmt{del.Filter, del.Returning}
		}
	case sqlast.KindMerge:
		if m := tree.Merge; m != nil {
			var priv sqlast.TablePrivilege
			for i := range m.Clauses {
				switch m.Clauses[i].Action {
				case sqlast.MergeActionInsert:
					priv |= sqlast.PrivInsert
				case sqlast.MergeActionUpdate:
					priv |= sqlast.PrivUpdate
				case sqlast.MergeActionDelete:
					priv |= sqlast.PrivDelete
				default:
					// PostgreSQL asks for SELECT when a clause does nothing.
					priv |= sqlast.PrivSelect
				}
			}
			s.rbacChecks = addRBACRequirement(s.rbacChecks, m.TargetTable, priv)
			s.rbacChecks = addRBACRequirement(s.rbacChecks, m.SourceTable, sqlast.PrivSelect)
			target, own[0] = m.TargetTable, m.Returning
		}
	case sqlast.KindTruncate:
		if tree.Truncate != nil {
			if len(tree.Truncate.Tables) > 0 {
				for _, tbl := range tree.Truncate.Tables {
					s.rbacChecks = addRBACRequirement(s.rbacChecks, tbl, sqlast.PrivTruncate)
				}
			} else if tree.Truncate.Table != "" {
				s.rbacChecks = addRBACRequirement(s.rbacChecks, tree.Truncate.Table, sqlast.PrivTruncate)
			}
		}
	case sqlast.KindAlterTable:
		if tree.AlterTable != nil && tree.AlterTable.Action == sqlast.AlterOwnerTo {
			return
		}
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
	case sqlast.KindAlterSequence:
		if tree.AlterSequence != nil && tree.AlterSequence.HasOwnerTo {
			return
		}
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
	case sqlast.KindSavepoint, sqlast.KindReleaseSavepoint, sqlast.KindRollbackToSavepoint,
		sqlast.KindSetRole, sqlast.KindResetRole, sqlast.KindSetConfig, sqlast.KindAlterSetting,
		sqlast.KindComment, sqlast.KindAlterOwner,
		sqlast.KindCall, sqlast.KindDo, sqlast.KindFetch, sqlast.KindCloseCursor,
		sqlast.KindDeclareCursor, sqlast.KindMove, sqlast.KindPrepare, sqlast.KindExecute, sqlast.KindDeallocate:
		// These read no table themselves, or their execution checks the role.
	default:
		// Schema and role changes, and any kind this check does not know.
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
	}
	if target != "" && sqlast.ReadsTarget(tree) {
		s.rbacChecks = addRBACRequirement(s.rbacChecks, target, sqlast.PrivSelect)
	}
	v := rbacSelectVisitorPool.Get()
	v.s, v.target, v.own = s, target, own
	err := sqlast.WalkStatementSelects(tree, v.fn)
	rbacSelectVisitorPool.Put(v)
	if err != nil {
		// The statement may read a table that was not found.
		s.rbacSuperuser = true
		s.rbacAction = "an expression without a privilege check"
	}
}
