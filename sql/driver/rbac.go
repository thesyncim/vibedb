package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/settings"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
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
	privs map[string]uint8
	// memberOf holds all transitively inherited parent role names for O(1)
	// SET ROLE authorization checks.
	memberOf map[string]struct{}
}

// rbacSnapshot is an immutable copy-on-write snapshot of the entire RBAC
// catalog, published atomically via database.rbac (atomic.Pointer[rbacSnapshot]).
type rbacSnapshot struct {
	roles       map[string]rbacRoleEntry
	publicPrivs map[string]uint8
	// settingDefaults are the catalog defaults a new connection applies.
	settingDefaults []settings.Applied
}

// rbacRequirement is one coalesced (relation, privilege bitmask) check
// attached to a prepared stmt at prepare time and evaluated lock-free at
// execution time.
type rbacRequirement struct {
	table string
	priv  uint8
}

// --- vibejson catalog encoding & decoding ------------------------------------

func appendCatalogRoles(w vibejson.TrustedAppender, roles map[string]*roleMeta) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	names := make([]string, 0, len(roles))
	for name := range roles {
		names = append(names, name)
	}
	slices.Sort(names)
	for i, name := range names {
		if i != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(name).RawByteUnchecked(':')
		meta := roles[name]
		if meta == nil {
			w = w.RawUnchecked("null")
			continue
		}
		w = appendRoleMeta(w, meta)
	}
	return w.RawByteUnchecked('}')
}

func appendRoleMeta(w vibejson.TrustedAppender, meta *roleMeta) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	first := true
	comma := func() {
		if !first {
			w = w.RawByteUnchecked(',')
		}
		first = false
	}
	if meta.Superuser {
		comma()
		w = w.RawUnchecked(`"superuser":true`)
	}
	if meta.Login {
		comma()
		w = w.RawUnchecked(`"login":true`)
	}
	if meta.CreateDB {
		comma()
		w = w.RawUnchecked(`"createdb":true`)
	}
	if meta.CreateRole {
		comma()
		w = w.RawUnchecked(`"createrole":true`)
	}
	if meta.NoInherit {
		comma()
		w = w.RawUnchecked(`"no_inherit":true`)
	}
	if meta.BypassRLS {
		comma()
		w = w.RawUnchecked(`"bypassrls":true`)
	}
	if meta.Replication {
		comma()
		w = w.RawUnchecked(`"replication":true`)
	}
	if meta.HasConnLimit || meta.ConnLimit != 0 {
		comma()
		w = w.RawUnchecked(`"connlimit":`).Int(int64(meta.ConnLimit))
	}
	if meta.PasswordHash != "" {
		comma()
		w = w.RawUnchecked(`"password_hash":`).String(meta.PasswordHash)
	}
	if meta.ValidUntil != "" {
		comma()
		w = w.RawUnchecked(`"valid_until":`).String(meta.ValidUntil)
	}
	if len(meta.InRoles) != 0 {
		comma()
		w = w.RawUnchecked(`"in_roles":`)
		w = appendStringArray(w, meta.InRoles)
	}
	return w.RawByteUnchecked('}')
}

func appendCatalogGrants(w vibejson.TrustedAppender, grants map[string]map[string]uint8) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	roleNames := make([]string, 0, len(grants))
	for role, tablePrivs := range grants {
		if len(tablePrivs) != 0 {
			roleNames = append(roleNames, role)
		}
	}
	slices.Sort(roleNames)
	for i, role := range roleNames {
		if i != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(role).RawUnchecked(":{")
		tablePrivs := grants[role]
		tables := make([]string, 0, len(tablePrivs))
		for tbl, mask := range tablePrivs {
			if mask != 0 {
				tables = append(tables, tbl)
			}
		}
		slices.Sort(tables)
		for j, tbl := range tables {
			if j != 0 {
				w = w.RawByteUnchecked(',')
			}
			w = w.String(tbl).RawByteUnchecked(':').Uint(uint64(tablePrivs[tbl]))
		}
		w = w.RawByteUnchecked('}')
	}
	return w.RawByteUnchecked('}')
}

func decodeCatalogRoles(c *vibejson.DecodeCursor, dst *map[string]*roleMeta) error {
	if err := c.BeginObject("SQL catalog roles"); err != nil {
		return errors.New("vibedb: SQL catalog roles must be a JSON object")
	}
	decoded := make(map[string]*roleMeta)
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if _, duplicate := decoded[name]; duplicate {
			return duplicateCatalogMember("roles", name)
		}
		if len(name) == 0 || len(name) > maxCatalogTableNameBytes {
			return errors.New("vibedb: SQL catalog role name is invalid")
		}
		if strings.EqualFold(name, sqlast.PublicRole) {
			return errors.New("vibedb: SQL catalog role cannot be named PUBLIC")
		}
		if err := checkCatalogRoleCount(len(decoded) + 1); err != nil {
			return err
		}
		null, err := c.Null()
		if err != nil {
			return err
		}
		if null {
			decoded[strings.Clone(name)] = nil
			continue
		}
		meta := new(roleMeta)
		if err := decodeRoleMetaVibe(c, meta); err != nil {
			return fmt.Errorf("role %q: %w", name, err)
		}
		decoded[strings.Clone(name)] = meta
	}
	*dst = decoded
	return nil
}

func decodeRoleMetaVibe(c *vibejson.DecodeCursor, dst *roleMeta) error {
	if err := c.BeginObject("SQL catalog role metadata"); err != nil {
		return errors.New("vibedb: SQL catalog role metadata must be a JSON object")
	}
	var decoded roleMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := roleMetaFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("role metadata", name)
		}
		if err := markCatalogField(&seen, index, "role metadata", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = c.Bool(&decoded.Superuser)
		case 1:
			err = c.Bool(&decoded.Login)
		case 2:
			err = c.Bool(&decoded.CreateDB)
		case 3:
			err = decodeStringListVibe(c, &decoded.InRoles, maxCatalogRoles, "role in_roles")
		case 4:
			err = c.Bool(&decoded.CreateRole)
		case 5:
			err = c.Bool(&decoded.NoInherit)
		case 6:
			err = c.Bool(&decoded.BypassRLS)
		case 7:
			err = c.Bool(&decoded.Replication)
		case 8:
			var limit int64
			err = c.Int(&limit)
			if err == nil {
				if limit < -1 || limit > (1<<31)-1 {
					return fmt.Errorf("vibedb: invalid role connlimit %d", limit)
				}
				decoded.HasConnLimit = true
				decoded.ConnLimit = int32(limit)
			}
		case 9:
			err = c.String(&decoded.PasswordHash)
			if err == nil {
				decoded.PasswordHash = strings.Clone(decoded.PasswordHash)
			}
		case 10:
			err = c.String(&decoded.ValidUntil)
			if err == nil {
				decoded.ValidUntil = strings.Clone(decoded.ValidUntil)
			}
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeCatalogGrants(c *vibejson.DecodeCursor, dst *map[string]map[string]uint8) error {
	if err := c.BeginObject("SQL catalog grants"); err != nil {
		return errors.New("vibedb: SQL catalog grants must be a JSON object")
	}
	decoded := make(map[string]map[string]uint8)
	for first := true; ; first = false {
		roleName, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if _, duplicate := decoded[roleName]; duplicate {
			return duplicateCatalogMember("grants", roleName)
		}
		if len(roleName) == 0 || len(roleName) > maxCatalogTableNameBytes {
			return errors.New("vibedb: SQL catalog grant role name is invalid")
		}
		// Allow at most maxCatalogRoles + 1 (for PUBLIC).
		if len(decoded)+1 > maxCatalogRoles+1 {
			return ErrTooManyRoles
		}
		if err := c.BeginObject("SQL catalog role grants"); err != nil {
			return fmt.Errorf("vibedb: SQL catalog grants for role %q must be a JSON object", roleName)
		}
		tablePrivs := make(map[string]uint8)
		for tFirst := true; ; tFirst = false {
			tblName, tOk, tErr := c.NextField(tFirst)
			if tErr != nil {
				return tErr
			}
			if !tOk {
				break
			}
			if _, dup := tablePrivs[tblName]; dup {
				return duplicateCatalogMember("grants."+roleName, tblName)
			}
			if len(tblName) == 0 || len(tblName) > maxCatalogTableNameBytes {
				return errors.New("vibedb: SQL catalog grant object name is invalid")
			}
			var mask uint64
			if err := c.Uint(&mask); err != nil {
				return fmt.Errorf("grant %q on %q: %w", roleName, tblName, err)
			}
			if mask == 0 || mask > uint64(sqlast.PrivAllAny) {
				return fmt.Errorf("vibedb: SQL catalog grant bitmask %d for role %q on %q is invalid", mask, roleName, tblName)
			}
			tablePrivs[strings.Clone(tblName)] = uint8(mask)
		}
		if len(tablePrivs) != 0 {
			decoded[strings.Clone(roleName)] = tablePrivs
		}
	}
	*dst = decoded
	return nil
}

// --- Catalog validation & COW snapshot builder -------------------------------

func (d *database) loadRBACCatalogLocked() error {
	if err := validateRBACCatalog(d.catalog.Roles, d.catalog.Grants); err != nil {
		return err
	}
	d.publishRBACSnapshotLocked()
	return nil
}

func validateRBACCatalog(roles map[string]*roleMeta, grants map[string]map[string]uint8) error {
	if err := checkCatalogRoleCount(len(roles)); err != nil {
		return err
	}
	for name, meta := range roles {
		if name == "" || strings.EqualFold(name, sqlast.PublicRole) {
			return fmt.Errorf("vibedb: invalid SQL role name %q", name)
		}
		if meta == nil {
			return fmt.Errorf("vibedb: SQL role %q metadata is null", name)
		}
		for _, parent := range meta.InRoles {
			if _, ok := roles[parent]; !ok {
				return fmt.Errorf("vibedb: SQL role %q references unknown parent role %q", name, parent)
			}
		}
	}
	// Verify acyclicity across all roles.
	for name := range roles {
		if roleHasAncestor(roles, name, name) {
			return fmt.Errorf("%w: role %q is in a membership cycle", ErrRoleCycle, name)
		}
	}
	for grantee, tablePrivs := range grants {
		if grantee != sqlast.PublicRole {
			if _, ok := roles[grantee]; !ok {
				return fmt.Errorf("vibedb: SQL catalog grant references unknown role %q", grantee)
			}
		}
		for tbl, mask := range tablePrivs {
			if tbl == "" || mask == 0 || mask & ^uint8(sqlast.PrivAllAny) != 0 {
				return fmt.Errorf("vibedb: invalid SQL privilege bitmask %d for role %q on %q", mask, grantee, tbl)
			}
		}
	}
	return nil
}

// roleHasAncestor reports whether start transitively inherits from target
// (following InRoles edges). Used both for cycle detection on GRANT roleA TO roleB
// (check if roleA already has ancestor roleB) and for catalog validation.
func roleHasAncestor(roles map[string]*roleMeta, start, target string) bool {
	visited := make(map[string]struct{})
	stack := []string{start}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		meta := roles[cur]
		if meta == nil {
			continue
		}
		for _, parent := range meta.InRoles {
			if parent == target {
				return true
			}
			if _, seen := visited[parent]; !seen {
				visited[parent] = struct{}{}
				stack = append(stack, parent)
			}
		}
	}
	return false
}

// buildRBACSnapshot constructs an immutable, pre-flattened rbacSnapshot from
// the current catalog roles and grants. Every role's privs map contains the
// bitwise OR of its direct grants, all transitively inherited parent role
// grants, and PUBLIC grants, enabling O(1), 0-alloc, lock-free checks.
func buildRBACSnapshot(roles map[string]*roleMeta, grants map[string]map[string]uint8) *rbacSnapshot {
	snap := &rbacSnapshot{}
	if pub := grants[sqlast.PublicRole]; len(pub) != 0 {
		snap.publicPrivs = make(map[string]uint8, len(pub))
		for tbl, mask := range pub {
			if mask != 0 {
				snap.publicPrivs[tbl] = mask
			}
		}
	}
	if len(roles) == 0 {
		return snap
	}
	snap.roles = make(map[string]rbacRoleEntry, len(roles))
	for name, meta := range roles {
		entry := rbacRoleEntry{
			superuser: meta.Superuser,
		}
		// Compute transitive parent closure (BFS/DFS).
		var memberOf map[string]struct{}
		if len(meta.InRoles) != 0 {
			memberOf = make(map[string]struct{}, len(meta.InRoles))
			stack := make([]string, 0, len(meta.InRoles))
			for _, p := range meta.InRoles {
				if _, seen := memberOf[p]; !seen {
					memberOf[p] = struct{}{}
					stack = append(stack, p)
				}
			}
			for len(stack) > 0 {
				cur := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if pMeta := roles[cur]; pMeta != nil {
					for _, gp := range pMeta.InRoles {
						if _, seen := memberOf[gp]; !seen {
							memberOf[gp] = struct{}{}
							stack = append(stack, gp)
						}
					}
				}
			}
			entry.memberOf = memberOf
		}

		// Pre-flatten all effective table privileges for this role:
		// PUBLIC | direct(name) | union(direct(parent) for inherited parents).
		if !meta.Superuser {
			var inherited map[string]struct{}
			if !meta.NoInherit && len(meta.InRoles) != 0 {
				inherited = make(map[string]struct{}, len(meta.InRoles))
				stack := make([]string, 0, len(meta.InRoles))
				for _, p := range meta.InRoles {
					if _, seen := inherited[p]; !seen {
						inherited[p] = struct{}{}
						stack = append(stack, p)
					}
				}
				for len(stack) > 0 {
					cur := stack[len(stack)-1]
					stack = stack[:len(stack)-1]
					if pMeta := roles[cur]; pMeta != nil && !pMeta.NoInherit {
						for _, gp := range pMeta.InRoles {
							if _, seen := inherited[gp]; !seen {
								inherited[gp] = struct{}{}
								stack = append(stack, gp)
							}
						}
					}
				}
			}
			var merged map[string]uint8
			mergeFrom := func(src map[string]uint8) {
				if len(src) == 0 {
					return
				}
				if merged == nil {
					merged = make(map[string]uint8, len(src))
				}
				for tbl, mask := range src {
					if mask != 0 {
						merged[tbl] |= mask
					}
				}
			}
			mergeFrom(snap.publicPrivs)
			mergeFrom(grants[name])
			for parent := range inherited {
				mergeFrom(grants[parent])
			}
			entry.privs = merged
		}
		snap.roles[name] = entry
	}
	return snap
}

func (d *database) publishRBACSnapshotLocked() {
	snap := buildRBACSnapshot(d.catalog.Roles, d.catalog.Grants)
	// An embedded connection runs as the built-in administrator, so only
	// ALTER SYSTEM and ALTER ROLE ALL defaults apply to it.
	snap.settingDefaults = d.catalog.Settings.Resolve("", "", nil)
	d.rbac.Store(snap)
}

// --- Lock-free hot-path enforcement ------------------------------------------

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
	entry, ok := snap.roles[role]
	if !ok {
		return permissionDeniedError(role, table, need)
	}
	if entry.superuser {
		return nil
	}
	if entry.privs[table]&need == need {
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
	entry, ok := snap.roles[role]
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
		if entry.privs[req.table]&req.priv != req.priv {
			return permissionDeniedError(role, req.table, req.priv)
		}
	}
	return nil
}

// --- Prepare-time privilege requirement extraction ---------------------------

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
	if priv == sqlast.PrivSelect && isVirtualCatalogTable(table) {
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

// appendSelectRBACRequirements walks every physical relation reachable from
// sel — including FROM/JOIN, WITH CTEs, set operations, WHERE/HAVING, ON,
// scalar CASE subqueries in SELECT/ORDER BY/predicates, and aggregate
// FILTER (WHERE ...) predicates — and records PrivSelect for each relation
// (optionally skipping skipTable for UPDATE/DELETE self-filter tables).
func appendSelectRBACRequirements(
	reqs []rbacRequirement,
	sel *sqlast.SelectStmt,
	skipTable string,
) []rbacRequirement {
	if sel == nil {
		return reqs
	}
	var walkExpr func(e *sqlast.Expr)
	var walkScalar func(e *sqlast.ScalarExpr)
	walkSelect := func(root *sqlast.SelectStmt) {
		if root == nil {
			return
		}
		_ = sqlast.WalkSelectStatements(root, func(st *sqlast.SelectStmt) error {
			for i := range st.From {
				rel := &st.From[i]
				if rel.Kind == sqlast.RelationTable && rel.Name != "" && rel.Name != skipTable {
					reqs = addRBACRequirement(reqs, rel.Name, sqlast.PrivSelect)
				}
			}
			for i := range st.Columns {
				if st.Columns[i].AggFilter != nil {
					walkExpr(st.Columns[i].AggFilter)
				}
				for _, term := range st.Columns[i].AggOrder {
					walkScalar(term.Scalar)
				}
			}
			return nil
		})
	}
	walkScalar = func(e *sqlast.ScalarExpr) {
		if e == nil {
			return
		}
		walkScalar(e.Left)
		walkScalar(e.Right)
		walkScalar(e.Else)
		for i := range e.Whens {
			walkExpr(e.Whens[i].Predicate)
			walkScalar(e.Whens[i].Match)
			walkScalar(e.Whens[i].Result)
		}
	}
	walkExpr = func(e *sqlast.Expr) {
		if e == nil {
			return
		}
		if e.Subquery != nil {
			walkSelect(e.Subquery)
		}
		walkScalar(e.ScalarLeft)
		walkScalar(e.ScalarRight)
		for _, kid := range e.Kids {
			walkExpr(kid)
		}
	}
	walkSelect(sel)
	return reqs
}

func appendExprRBACRequirements(
	reqs []rbacRequirement,
	e *sqlast.Expr,
	skipTable string,
) []rbacRequirement {
	if e == nil {
		return reqs
	}
	var walkExpr func(ex *sqlast.Expr)
	var walkScalar func(sc *sqlast.ScalarExpr)
	walkScalar = func(sc *sqlast.ScalarExpr) {
		if sc == nil {
			return
		}
		walkScalar(sc.Left)
		walkScalar(sc.Right)
		walkScalar(sc.Else)
		for i := range sc.Whens {
			walkExpr(sc.Whens[i].Predicate)
			walkScalar(sc.Whens[i].Match)
			walkScalar(sc.Whens[i].Result)
		}
	}
	walkExpr = func(ex *sqlast.Expr) {
		if ex == nil {
			return
		}
		if ex.Subquery != nil {
			reqs = appendSelectRBACRequirements(reqs, ex.Subquery, skipTable)
		}
		walkScalar(ex.ScalarLeft)
		walkScalar(ex.ScalarRight)
		for _, kid := range ex.Kids {
			walkExpr(kid)
		}
	}
	walkExpr(e)
	return reqs
}

func appendScalarRBACRequirements(
	reqs []rbacRequirement,
	sc *sqlast.ScalarExpr,
	skipTable string,
) []rbacRequirement {
	if sc == nil {
		return reqs
	}
	reqs = appendScalarRBACRequirements(reqs, sc.Left, skipTable)
	reqs = appendScalarRBACRequirements(reqs, sc.Right, skipTable)
	reqs = appendScalarRBACRequirements(reqs, sc.Else, skipTable)
	for i := range sc.Whens {
		reqs = appendExprRBACRequirements(reqs, sc.Whens[i].Predicate, skipTable)
		reqs = appendScalarRBACRequirements(reqs, sc.Whens[i].Match, skipTable)
		reqs = appendScalarRBACRequirements(reqs, sc.Whens[i].Result, skipTable)
	}
	return reqs
}

// populateStatementRBAC computes the statement's privilege requirements from
// the authored AST (before view expansion so GRANT SELECT ON view works).
func populateStatementRBAC(s *stmt, tree *sqlast.Statement) {
	if tree == nil {
		return
	}
	switch tree.Kind {
	case sqlast.KindSelect:
		if tree.Select != nil {
			s.rbacChecks = appendSelectRBACRequirements(s.rbacChecks, tree.Select, "")
		}
	case sqlast.KindInsert:
		if tree.Insert != nil {
			priv := sqlast.PrivInsert
			if tree.Insert.OnConflictUpdate != nil {
				priv |= sqlast.PrivUpdate
			}
			s.rbacChecks = addRBACRequirement(s.rbacChecks, tree.Insert.Table, priv)
			if tree.Insert.Source != nil {
				s.rbacChecks = appendSelectRBACRequirements(s.rbacChecks, tree.Insert.Source, "")
			}
			for i := range tree.Insert.Rows {
				for _, sc := range tree.Insert.Rows[i].Exprs {
					s.rbacChecks = appendScalarRBACRequirements(s.rbacChecks, sc, "")
				}
			}
			if up := tree.Insert.OnConflictUpdate; up != nil {
				s.rbacChecks = appendExprRBACRequirements(s.rbacChecks, up.Where, tree.Insert.Table)
				for i := range up.Assignments {
					s.rbacChecks = appendScalarRBACRequirements(s.rbacChecks, up.Assignments[i].Expr, tree.Insert.Table)
				}
			}
		}
	case sqlast.KindUpdate:
		if tree.Update != nil {
			s.rbacChecks = addRBACRequirement(s.rbacChecks, tree.Update.Table, sqlast.PrivUpdate)
			if tree.Update.Filter != nil {
				s.rbacChecks = appendSelectRBACRequirements(s.rbacChecks, tree.Update.Filter, tree.Update.Table)
			}
			for i := range tree.Update.Assignments {
				s.rbacChecks = appendScalarRBACRequirements(s.rbacChecks, tree.Update.Assignments[i].Expr, tree.Update.Table)
			}
		}
	case sqlast.KindDelete:
		if tree.Delete != nil {
			s.rbacChecks = addRBACRequirement(s.rbacChecks, tree.Delete.Table, sqlast.PrivDelete)
			if tree.Delete.Filter != nil {
				s.rbacChecks = appendSelectRBACRequirements(s.rbacChecks, tree.Delete.Filter, tree.Delete.Table)
			}
		}
	case sqlast.KindMerge:
		if m := tree.Merge; m != nil {
			var targetPriv sqlast.TablePrivilege
			for i := range m.Clauses {
				switch m.Clauses[i].Action {
				case sqlast.MergeActionInsert:
					targetPriv |= sqlast.PrivInsert
				case sqlast.MergeActionUpdate:
					targetPriv |= sqlast.PrivUpdate
				case sqlast.MergeActionDelete:
					targetPriv |= sqlast.PrivDelete
				}
				s.rbacChecks = appendExprRBACRequirements(s.rbacChecks, m.Clauses[i].Condition, m.TargetTable)
			}
			if targetPriv == 0 {
				// MERGE with only DO NOTHING clauses still scans the target
				// table to evaluate ON (and RETURNING if present).
				targetPriv = sqlast.PrivSelect
			}
			s.rbacChecks = addRBACRequirement(s.rbacChecks, m.TargetTable, targetPriv)
			s.rbacChecks = appendExprRBACRequirements(s.rbacChecks, m.OnCond, m.TargetTable)
			if m.SourceTable != "" {
				s.rbacChecks = addRBACRequirement(s.rbacChecks, m.SourceTable, sqlast.PrivSelect)
			}
			if m.SourceQuery != nil {
				s.rbacChecks = appendSelectRBACRequirements(s.rbacChecks, m.SourceQuery, "")
			}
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
	case sqlast.KindCreateTable, sqlast.KindDropTable,
		sqlast.KindCreateIndex, sqlast.KindDropIndex,
		sqlast.KindCreatePropertyGraph, sqlast.KindDropPropertyGraph,
		sqlast.KindCreateView, sqlast.KindDropView, sqlast.KindRefreshMaterializedView,
		sqlast.KindCreateSequence, sqlast.KindDropSequence,
		sqlast.KindAnalyze,
		sqlast.KindCreateRole, sqlast.KindAlterRole, sqlast.KindDropRole,
		sqlast.KindGrant, sqlast.KindRevoke:
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
	}
}

// --- Execution of RBAC statements --------------------------------------------

func (c *conn) execRBACStatement(ctx context.Context, tree *sqlast.Statement) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	switch tree.Kind {
	case sqlast.KindSetRole:
		return result{}, c.execSetRole(tree.SetRole)
	case sqlast.KindResetRole:
		c.activeRole = ""
		return result{}, nil
	}
	if c.tx != nil {
		return nil, ErrDDLInTransaction
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	switch tree.Kind {
	case sqlast.KindCreateRole:
		return result{}, c.execCreateRole(ctx, tree.CreateRole)
	case sqlast.KindAlterRole:
		return result{}, c.execAlterRole(ctx, tree.AlterRole)
	case sqlast.KindDropRole:
		return result{}, c.execDropRole(ctx, tree.DropRole)
	case sqlast.KindGrant:
		return result{}, c.execGrant(ctx, tree.Grant)
	case sqlast.KindRevoke:
		return result{}, c.execRevoke(ctx, tree.Revoke)
	case sqlast.KindAlterSetting:
		return result{}, c.execAlterSetting(ctx, tree.AlterSetting)
	default:
		return nil, fmt.Errorf("vibedb: unsupported RBAC statement %s", tree.Kind)
	}
}

func (c *conn) execSetRole(s *sqlast.SetRoleStmt) error {
	if s == nil {
		return errors.New("vibedb: internal SET ROLE statement is nil")
	}
	if s.None {
		c.activeRole = ""
		return nil
	}
	target := s.Role
	snap := c.db.rbac.Load()
	if snap == nil {
		return fmt.Errorf("%w: %q", ErrRoleNotFound, target)
	}
	if _, exists := snap.roles[target]; !exists {
		return fmt.Errorf("%w: %q", ErrRoleNotFound, target)
	}
	// Default embedded superuser (activeRole == "") or any SUPERUSER role can
	// SET ROLE to any existing role. Non-superuser roles can only SET ROLE to
	// themselves or a role they are (transitively) a member of.
	if c.activeRole != "" && c.activeRole != target {
		curEntry, ok := snap.roles[c.activeRole]
		if !ok {
			return &PermissionDeniedError{
				Detail: fmt.Sprintf("active role %q no longer exists", c.activeRole),
			}
		}
		if !curEntry.superuser {
			if _, isMember := curEntry.memberOf[target]; !isMember {
				return &PermissionDeniedError{
					Detail: fmt.Sprintf("role %q is not a member of role %q", c.activeRole, target),
				}
			}
		}
	}
	c.activeRole = target
	return nil
}

func (c *conn) execCreateRole(ctx context.Context, s *sqlast.CreateRoleStmt) error {
	if s == nil {
		return errors.New("vibedb: internal CREATE ROLE statement is nil")
	}
	if strings.EqualFold(s.Name, sqlast.PublicRole) {
		return errors.New("vibedb: role name cannot be PUBLIC")
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()

	if c.db.closed {
		return sqldriver.ErrBadConn
	}
	if _, exists := c.db.catalog.Roles[s.Name]; exists {
		if s.IfNotExists {
			return nil
		}
		return fmt.Errorf("%w: %q", ErrRoleExists, s.Name)
	}
	if err := checkCatalogRoleCount(len(c.db.catalog.Roles) + 1); err != nil {
		return err
	}
	var inRoles []string
	if len(s.InRoles) != 0 {
		seen := make(map[string]struct{}, len(s.InRoles))
		inRoles = make([]string, 0, len(s.InRoles))
		for _, parent := range s.InRoles {
			if parent == s.Name {
				return fmt.Errorf("%w: role %q cannot be a member of itself", ErrRoleCycle, s.Name)
			}
			if _, ok := c.db.catalog.Roles[parent]; !ok {
				return fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
			}
			if _, dup := seen[parent]; !dup {
				seen[parent] = struct{}{}
				inRoles = append(inRoles, strings.Clone(parent))
			}
		}
		slices.Sort(inRoles)
	}
	var passwordHash string
	if s.HasPassword && !s.PasswordNull {
		var err error
		passwordHash, err = NormalizeSCRAMPassword(s.Password)
		if err != nil {
			return err
		}
	}
	var validUntil string
	if s.HasValidUntil {
		ts, err := ParseValidUntil(s.ValidUntil)
		if err != nil {
			return err
		}
		if ts != nil {
			validUntil = ts.UTC().Format(time.RFC3339)
		}
	}
	if c.db.catalog.Roles == nil {
		c.db.catalog.Roles = make(map[string]*roleMeta)
	}
	roleName := strings.Clone(s.Name)
	connLimit := int32(-1)
	if s.HasConnLimit {
		connLimit = s.ConnLimit
	}
	c.db.catalog.Roles[roleName] = &roleMeta{
		Superuser:    s.Superuser,
		Login:        s.Login,
		CreateDB:     s.CreateDB,
		CreateRole:   s.CreateRole,
		NoInherit:    s.HasInherit && !s.Inherit,
		BypassRLS:    s.BypassRLS,
		Replication:  s.Replication,
		HasConnLimit: true,
		ConnLimit:    connLimit,
		PasswordHash: passwordHash,
		ValidUntil:   validUntil,
		InRoles:      inRoles,
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			delete(c.db.catalog.Roles, roleName)
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execAlterRole(ctx context.Context, s *sqlast.AlterRoleStmt) error {
	if s == nil {
		return errors.New("vibedb: internal ALTER ROLE statement is nil")
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()

	if c.db.closed {
		return sqldriver.ErrBadConn
	}
	meta, exists := c.db.catalog.Roles[s.Name]
	if !exists || meta == nil {
		return fmt.Errorf("%w: %q", ErrRoleNotFound, s.Name)
	}
	prev := *meta
	if s.HasSuperuser {
		meta.Superuser = s.Superuser
	}
	if s.HasLogin {
		meta.Login = s.Login
	}
	if s.HasCreateDB {
		meta.CreateDB = s.CreateDB
	}
	if s.HasCreateRole {
		meta.CreateRole = s.CreateRole
	}
	if s.HasInherit {
		meta.NoInherit = !s.Inherit
	}
	if s.HasBypassRLS {
		meta.BypassRLS = s.BypassRLS
	}
	if s.HasReplication {
		meta.Replication = s.Replication
	}
	if s.HasConnLimit {
		meta.HasConnLimit = true
		meta.ConnLimit = s.ConnLimit
	}
	if s.HasPassword {
		if s.PasswordNull {
			meta.PasswordHash = ""
		} else {
			hash, err := NormalizeSCRAMPassword(s.Password)
			if err != nil {
				*meta = prev
				return err
			}
			meta.PasswordHash = hash
		}
	}
	if s.HasValidUntil {
		if s.ValidUntilNull {
			meta.ValidUntil = ""
		} else {
			ts, err := ParseValidUntil(s.ValidUntil)
			if err != nil {
				*meta = prev
				return err
			}
			if ts == nil {
				meta.ValidUntil = ""
			} else {
				meta.ValidUntil = ts.UTC().Format(time.RFC3339)
			}
		}
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			*meta = prev
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execDropRole(ctx context.Context, s *sqlast.DropRoleStmt) error {
	if s == nil {
		return errors.New("vibedb: internal DROP ROLE statement is nil")
	}
	if c.activeRole == s.Name {
		return &PermissionDeniedError{
			Detail: fmt.Sprintf("current active role %q cannot be dropped", s.Name),
		}
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()

	if c.db.closed {
		return sqldriver.ErrBadConn
	}
	oldMeta, exists := c.db.catalog.Roles[s.Name]
	if !exists {
		if s.IfExists {
			return nil
		}
		return fmt.Errorf("%w: %q", ErrRoleNotFound, s.Name)
	}
	// Refuse DROP ROLE if the role still holds object privileges (matching PostgreSQL).
	if roleGrants := c.db.catalog.Grants[s.Name]; len(roleGrants) != 0 {
		for tbl, mask := range roleGrants {
			if mask != 0 {
				return fmt.Errorf(
					"%w: role %q cannot be dropped because privileges on %q depend on it",
					ErrDependentObjects, s.Name, tbl,
				)
			}
		}
	}
	// Clean up membership references in other roles (matching PostgreSQL).
	type savedMembership struct {
		role    string
		inRoles []string
	}
	var modified []savedMembership
	for otherName, otherMeta := range c.db.catalog.Roles {
		if otherName == s.Name || otherMeta == nil || len(otherMeta.InRoles) == 0 {
			continue
		}
		idx := slices.Index(otherMeta.InRoles, s.Name)
		if idx < 0 {
			continue
		}
		modified = append(modified, savedMembership{
			role:    otherName,
			inRoles: slices.Clone(otherMeta.InRoles),
		})
		otherMeta.InRoles = slices.Delete(otherMeta.InRoles, idx, idx+1)
	}
	delete(c.db.catalog.Roles, s.Name)
	delete(c.db.catalog.Grants, s.Name)
	oldSettings := c.db.catalog.Settings.Clone()
	c.db.catalog.Settings.DropRole(s.Name)

	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			c.db.catalog.Settings = oldSettings
			c.db.catalog.Roles[s.Name] = oldMeta
			for _, m := range modified {
				c.db.catalog.Roles[m.role].InRoles = m.inRoles
			}
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execGrant(ctx context.Context, s *sqlast.GrantStmt) error {
	if s == nil {
		return errors.New("vibedb: internal GRANT statement is nil")
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()

	if c.db.closed {
		return sqldriver.ErrBadConn
	}
	if s.IsRoleGrant {
		return c.execGrantRolesLocked(s)
	}
	return c.execGrantPrivilegesLocked(s)
}

func (c *conn) execGrantRolesLocked(s *sqlast.GrantStmt) error {
	for _, parent := range s.Roles {
		if _, ok := c.db.catalog.Roles[parent]; !ok {
			return fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
		}
	}
	for _, grantee := range s.Grantees {
		if _, ok := c.db.catalog.Roles[grantee]; !ok {
			return fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
		}
	}
	// Check cycles before mutating.
	// GRANT parent TO grantee adds edge grantee -> parent.
	// This forms a cycle iff parent == grantee OR parent already has ancestor grantee.
	for _, parent := range s.Roles {
		for _, grantee := range s.Grantees {
			if parent == grantee {
				return fmt.Errorf("%w: role %q cannot be a member of itself", ErrRoleCycle, grantee)
			}
			if roleHasAncestor(c.db.catalog.Roles, parent, grantee) {
				return fmt.Errorf("%w: role %q is already a member of %q", ErrRoleCycle, parent, grantee)
			}
		}
	}
	// Snapshot previous InRoles for rollback on persist failure.
	saved := make(map[string][]string, len(s.Grantees))
	changed := false
	for _, grantee := range s.Grantees {
		meta := c.db.catalog.Roles[grantee]
		if _, alreadySaved := saved[grantee]; !alreadySaved {
			saved[grantee] = slices.Clone(meta.InRoles)
		}
		for _, parent := range s.Roles {
			if !slices.Contains(meta.InRoles, parent) {
				meta.InRoles = append(meta.InRoles, strings.Clone(parent))
				changed = true
			}
		}
		slices.Sort(meta.InRoles)
	}
	if !changed {
		return nil
	}
	// Verify no multi-edge cycle was introduced within a single multi-role GRANT statement.
	for _, grantee := range s.Grantees {
		if roleHasAncestor(c.db.catalog.Roles, grantee, grantee) {
			for g, orig := range saved {
				c.db.catalog.Roles[g].InRoles = orig
			}
			return fmt.Errorf("%w: role membership cycle detected for %q", ErrRoleCycle, grantee)
		}
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			for g, orig := range saved {
				c.db.catalog.Roles[g].InRoles = orig
			}
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execGrantPrivilegesLocked(s *sqlast.GrantStmt) error {
	for _, obj := range s.Objects {
		if !c.db.relationExistsLocked(obj) {
			return fmt.Errorf("%w: %q", ErrTableNotFound, obj)
		}
	}
	for _, grantee := range s.Grantees {
		if grantee != sqlast.PublicRole {
			if _, ok := c.db.catalog.Roles[grantee]; !ok {
				return fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
	}
	savedGrants := cloneCatalogGrants(c.db.catalog.Grants)
	if c.db.catalog.Grants == nil {
		c.db.catalog.Grants = make(map[string]map[string]uint8)
	}
	changed := false
	addMask := uint8(s.Privileges)
	for _, grantee := range s.Grantees {
		gKey := strings.Clone(grantee)
		tablePrivs := c.db.catalog.Grants[gKey]
		if tablePrivs == nil {
			tablePrivs = make(map[string]uint8)
			c.db.catalog.Grants[gKey] = tablePrivs
		}
		for _, obj := range s.Objects {
			oKey := strings.Clone(obj)
			prev := tablePrivs[oKey]
			next := prev | addMask
			if next != prev {
				tablePrivs[oKey] = next
				changed = true
			}
		}
	}
	if !changed {
		return nil
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			c.db.catalog.Grants = savedGrants
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execRevoke(ctx context.Context, s *sqlast.RevokeStmt) error {
	if s == nil {
		return errors.New("vibedb: internal REVOKE statement is nil")
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()

	if c.db.closed {
		return sqldriver.ErrBadConn
	}
	if s.IsRoleRevoke {
		return c.execRevokeRolesLocked(s)
	}
	return c.execRevokePrivilegesLocked(s)
}

func (c *conn) execRevokeRolesLocked(s *sqlast.RevokeStmt) error {
	for _, parent := range s.Roles {
		if _, ok := c.db.catalog.Roles[parent]; !ok {
			return fmt.Errorf("%w: %q", ErrRoleNotFound, parent)
		}
	}
	for _, grantee := range s.Grantees {
		if _, ok := c.db.catalog.Roles[grantee]; !ok {
			return fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
		}
	}
	saved := make(map[string][]string, len(s.Grantees))
	changed := false
	for _, grantee := range s.Grantees {
		meta := c.db.catalog.Roles[grantee]
		if _, alreadySaved := saved[grantee]; !alreadySaved {
			saved[grantee] = slices.Clone(meta.InRoles)
		}
		for _, parent := range s.Roles {
			if idx := slices.Index(meta.InRoles, parent); idx >= 0 {
				meta.InRoles = slices.Delete(meta.InRoles, idx, idx+1)
				changed = true
			}
		}
	}
	if !changed {
		return nil
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			for g, orig := range saved {
				c.db.catalog.Roles[g].InRoles = orig
			}
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (c *conn) execRevokePrivilegesLocked(s *sqlast.RevokeStmt) error {
	for _, obj := range s.Objects {
		if !c.db.relationExistsLocked(obj) {
			return fmt.Errorf("%w: %q", ErrTableNotFound, obj)
		}
	}
	for _, grantee := range s.Grantees {
		if grantee != sqlast.PublicRole {
			if _, ok := c.db.catalog.Roles[grantee]; !ok {
				return fmt.Errorf("%w: %q", ErrRoleNotFound, grantee)
			}
		}
	}
	savedGrants := cloneCatalogGrants(c.db.catalog.Grants)
	changed := false
	clearMask := uint8(s.Privileges)
	for _, grantee := range s.Grantees {
		tablePrivs := c.db.catalog.Grants[grantee]
		if len(tablePrivs) == 0 {
			continue
		}
		for _, obj := range s.Objects {
			prev, ok := tablePrivs[obj]
			if !ok {
				continue
			}
			next := prev &^ clearMask
			if next != prev {
				changed = true
				if next == 0 {
					delete(tablePrivs, obj)
				} else {
					tablePrivs[obj] = next
				}
			}
		}
		if len(tablePrivs) == 0 {
			delete(c.db.catalog.Grants, grantee)
		}
	}
	if !changed {
		return nil
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			c.db.catalog.Grants = savedGrants
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

func (d *database) relationExistsLocked(name string) bool {
	if _, ok := d.tables[name]; ok {
		return true
	}
	if _, ok := d.catalog.Views[name]; ok {
		return true
	}
	return false
}

// --- Automatic privilege cleanup on DROP TABLE / VIEW / MATVIEW --------------

func cloneCatalogGrants(src map[string]map[string]uint8) map[string]map[string]uint8 {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]map[string]uint8, len(src))
	for role, tbls := range src {
		if len(tbls) == 0 {
			continue
		}
		cp := make(map[string]uint8, len(tbls))
		for tbl, mask := range tbls {
			cp[tbl] = mask
		}
		dst[role] = cp
	}
	return dst
}

// removeObjectGrantsLocked strips all table/view/matview grants for name from
// d.catalog.Grants. Returns true if any grants were removed. Caller must hold
// d.mu.Lock() and call d.publishRBACSnapshotLocked() once persisted.
func (d *database) removeObjectGrantsLocked(name string) bool {
	if len(d.catalog.Grants) == 0 {
		return false
	}
	changed := false
	for role, tbls := range d.catalog.Grants {
		if _, ok := tbls[name]; ok {
			delete(tbls, name)
			changed = true
			if len(tbls) == 0 {
				delete(d.catalog.Grants, role)
			}
		}
	}
	return changed
}

// renameObjectGrantsLocked migrates all grants for oldName to newName on
// ALTER TABLE RENAME TO. Caller must hold d.mu.Lock() and call
// d.publishRBACSnapshotLocked() once persisted.
func (d *database) renameObjectGrantsLocked(oldName, newName string) bool {
	if len(d.catalog.Grants) == 0 || oldName == newName {
		return false
	}
	changed := false
	for _, tbls := range d.catalog.Grants {
		if mask, ok := tbls[oldName]; ok {
			delete(tbls, oldName)
			tbls[newName] = mask
			changed = true
		}
	}
	return changed
}
