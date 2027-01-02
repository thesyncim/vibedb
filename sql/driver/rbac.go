package driver

import (
	"fmt"
	"time"

	"github.com/thesyncim/vibedb-ext/rbac"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/settings"
	"github.com/thesyncim/vibemem/scratchlease"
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
	return checkRBACRequirements(s.conn, s.rbacChecks, s.rbacSuperuser, s.rbacAction)
}

func checkRBACRequirements(c *conn, checks []rbacRequirement, superuser bool, action string) error {
	role := c.activeRole
	if role == "" {
		return nil
	}
	return checkRBACRequirementsSlow(c.db, role, checks, superuser, action)
}

func checkRBACRequirementsSlow(db *database, role string, checks []rbacRequirement, superuser bool, action string) error {
	snap := db.rbac.Load()
	if snap == nil {
		if superuser {
			return superuserDeniedError(role, action)
		}
		if len(checks) > 0 {
			return permissionDeniedError(role, checks[0].table, checks[0].priv)
		}
		return nil
	}
	entry, ok := snap.lookupRole(role)
	if !ok {
		if superuser {
			return superuserDeniedError(role, action)
		}
		if len(checks) > 0 {
			return permissionDeniedError(role, checks[0].table, checks[0].priv)
		}
		return &PermissionDeniedError{Detail: fmt.Sprintf("active role %q no longer exists", role)}
	}
	if entry.superuser {
		return nil
	}
	if superuser {
		return superuserDeniedError(role, action)
	}
	for i := range checks {
		req := checks[i]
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

var rbacPlanPool scratchlease.Pool[rbac.StatementRBACPlan]

// populateRBAC computes the statement's privilege requirements from the
// authored AST (before view expansion so GRANT SELECT ON view works).
func (s *stmt) populateRBAC(tree *sqlast.Statement) {
	if tree == nil {
		return
	}
	plan := rbacPlanPool.Get()
	if plan == nil {
		plan = new(rbac.StatementRBACPlan)
	}
	rbac.PopulateStatementRBACInto(plan, tree, isVirtualRBACTable)
	for _, c := range plan.Checks {
		s.rbacChecks = addRBACRequirement(s.rbacChecks, c.Table, sqlast.TablePrivilege(c.Priv))
	}
	if plan.Superuser {
		s.rbacSuperuser = true
		s.rbacAction = plan.Action
	}
	clear(plan.Checks)
	if cap(plan.Checks) > 64 {
		plan.Checks = nil
	} else {
		plan.Checks = plan.Checks[:0]
	}
	plan.Superuser = false
	plan.RoleAdmin = false
	plan.TouchSuper = false
	plan.Action = ""
	plan.IsRBACControl = false
	plan.WritesInWith = false
	rbacPlanPool.Put(plan)
}

const (
	scramDefaultIterations = rbac.SCRAMDefaultIterations
	scramMinSaltBytes      = rbac.SCRAMMinSaltBytes
	maxRBACSnapshotBytes   = rbac.MaxRBACSnapshotBytes
)

var (
	// ErrRBACCASConflict reports a SaveCAS generation mismatch. Callers should
	// reload the latest RBACCatalogSnapshot and retry their mutation.
	ErrRBACCASConflict = rbac.ErrRBACCASConflict
	// ErrCorruptRBACState reports a persisted RBAC snapshot that failed
	// checksum, JSON, or invariant validation.
	ErrCorruptRBACState = rbac.ErrCorruptRBACState
	// ErrInvalidRBACConfig reports an invalid RBAC store configuration.
	ErrInvalidRBACConfig = rbac.ErrInvalidRBACConfig
)

// RBACStore provides linearizable CAS-versioned persistence for
// RBACCatalogSnapshot across restarts and across multiple cluster gateways.
type RBACStore = rbac.RBACStore

// MemoryRBACStore is a thread-safe in-memory CAS RBACStore for unit tests and
// ephemeral clusters.
type MemoryRBACStore = rbac.MemoryRBACStore

// NewMemoryRBACStore constructs an empty Generation-0 MemoryRBACStore.
func NewMemoryRBACStore() *MemoryRBACStore {
	return rbac.NewMemoryRBACStore()
}

// FileRBACStore is a crash-safe, cross-process durable RBACStore.
type FileRBACStore = rbac.FileRBACStore

// NewFileRBACStore opens or prepares a durable CAS RBAC store at path.
func NewFileRBACStore(path string) (*FileRBACStore, error) {
	return rbac.NewFileRBACStore(path)
}

// HashSCRAMSHA256 derives a PostgreSQL-format SCRAM-SHA-256 verifier string.
func HashSCRAMSHA256(password string) (string, error) {
	return rbac.HashSCRAMSHA256(password)
}

// FormatSCRAMSHA256 formats raw SCRAM-SHA-256 verifier components in the
// canonical PostgreSQL verifier syntax.
func FormatSCRAMSHA256(salt []byte, iterations int, storedKey, serverKey []byte) string {
	return rbac.FormatSCRAMSHA256(salt, iterations, storedKey, serverKey)
}

// ParseSCRAMSHA256 parses and validates a PostgreSQL SCRAM-SHA-256 verifier string.
func ParseSCRAMSHA256(encoded string) (salt []byte, iterations int, storedKey, serverKey []byte, err error) {
	return rbac.ParseSCRAMSHA256(encoded)
}

// NormalizeSCRAMPassword keeps an already valid SCRAM-SHA-256 verifier string
// unchanged, or hashes a cleartext password with HashSCRAMSHA256.
func NormalizeSCRAMPassword(raw string) (string, error) {
	return rbac.NormalizeSCRAMPassword(raw)
}

// ParseValidUntil parses a PostgreSQL VALID UNTIL timestamp literal into UTC.
func ParseValidUntil(raw string) (*time.Time, error) {
	return rbac.ParseValidUntil(raw)
}

// RBACObjectValidator checks object existence during GRANT / REVOKE.
type RBACObjectValidator = rbac.RBACObjectValidator

// ApplyCreateRole applies CREATE ROLE / CREATE USER to a copy of cur.
func ApplyCreateRole(cur RBACCatalogSnapshot, s *sqlast.CreateRoleStmt) (RBACCatalogSnapshot, bool, error) {
	return rbac.ApplyCreateRole(cur, s)
}

// ApplyAlterRole applies ALTER ROLE / ALTER USER to a copy of cur.
func ApplyAlterRole(cur RBACCatalogSnapshot, s *sqlast.AlterRoleStmt) (RBACCatalogSnapshot, bool, error) {
	return rbac.ApplyAlterRole(cur, s)
}

// ApplyDropRole applies DROP ROLE / DROP USER to a copy of cur.
func ApplyDropRole(cur RBACCatalogSnapshot, s *sqlast.DropRoleStmt, activeRole string) (RBACCatalogSnapshot, bool, error) {
	return rbac.ApplyDropRole(cur, s, activeRole)
}

// ApplyGrant applies either role membership GRANT or object privilege GRANT to cur.
func ApplyGrant(cur RBACCatalogSnapshot, s *sqlast.GrantStmt, v RBACObjectValidator) (RBACCatalogSnapshot, bool, error) {
	return rbac.ApplyGrant(cur, s, v)
}

// ApplyRevoke applies either role membership REVOKE or object privilege REVOKE to cur.
func ApplyRevoke(cur RBACCatalogSnapshot, s *sqlast.RevokeStmt, v RBACObjectValidator) (RBACCatalogSnapshot, bool, error) {
	return rbac.ApplyRevoke(cur, s, v)
}

// ApplyRemoveObjectGrants strips all grants referencing (kind, name).
func ApplyRemoveObjectGrants(cur RBACCatalogSnapshot, kind RBACObjectKind, name string) (RBACCatalogSnapshot, bool) {
	return rbac.ApplyRemoveObjectGrants(cur, kind, name)
}

// ApplyRenameObjectGrants migrates grants on (kind, oldName) to (kind, newName).
func ApplyRenameObjectGrants(cur RBACCatalogSnapshot, kind RBACObjectKind, oldName, newName string) (RBACCatalogSnapshot, bool) {
	return rbac.ApplyRenameObjectGrants(cur, kind, oldName, newName)
}
