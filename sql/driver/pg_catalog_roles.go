package driver

import (
	"context"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

// RoleInfo describes one SQL role exposed through pg_catalog.pg_roles,
// pg_catalog.pg_auth_members, and psql \du on both embedded and cluster sessions.
type RoleInfo struct {
	OID         int64
	Name        string
	Superuser   bool
	Inherit     bool
	CreateRole  bool
	CreateDB    bool
	CanLogin    bool
	Replication bool
	BypassRLS   bool
	ConnLimit   int32
	HasPassword bool
	ValidUntil  string
	MemberOf    []string
}

// pgRolesColumns defines the standard PostgreSQL pg_catalog.pg_roles projection
// order used when expanding `SELECT * FROM pg_catalog.pg_roles`.
var pgRolesColumns = []string{
	"oid",
	"rolname",
	"rolsuper",
	"rolinherit",
	"rolcreaterole",
	"rolcreatedb",
	"rolcanlogin",
	"rolreplication",
	"rolbypassrls",
	"rolconnlimit",
	"rolpassword",
	"rolvaliduntil",
}

// pgAuthMembersColumns defines the standard PostgreSQL pg_catalog.pg_auth_members
// projection order used when expanding `SELECT * FROM pg_catalog.pg_auth_members`.
var pgAuthMembersColumns = []string{
	"oid",
	"roleid",
	"member",
	"grantor",
	"admin_option",
	"inherit_option",
	"set_option",
}

// snapshotEmbeddedRolesLocked collects sorted RoleInfo entries from the
// embedded database catalog. Caller must hold d.mu.RLock or d.mu.Lock.
func (d *database) snapshotEmbeddedRolesLocked(oids *pgCatalogOIDAllocator) []RoleInfo {
	if d.catalog.Roles.len() == 0 {
		return nil
	}
	var stackNames [linearNameLimit]string
	names := d.catalog.Roles.sortedNames(stackNames[:0])
	if oids == nil {
		oids = newPGCatalogOIDAllocator()
	}
	out := make([]RoleInfo, 0, len(names))
	for _, name := range names {
		meta := d.catalog.Roles.get(name)
		if meta == nil {
			continue
		}
		out = append(out, RoleInfo{
			OID:         oids.oidFor("role:" + name),
			Name:        name,
			Superuser:   meta.Superuser,
			Inherit:     !meta.NoInherit,
			CreateRole:  meta.CreateRole,
			CreateDB:    meta.CreateDB,
			CanLogin:    meta.Login,
			Replication: meta.Replication,
			BypassRLS:   meta.BypassRLS,
			ConnLimit:   meta.effectiveConnLimit(),
			HasPassword: meta.PasswordHash != "",
			ValidUntil:  meta.ValidUntil,
			MemberOf:    slices.Clone(meta.InRoles),
		})
	}
	return out
}

// Roles returns all SQL roles defined in the embedded catalog, sorted by name.
func (s *Session) Roles(ctx context.Context) ([]RoleInfo, error) {
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	if s.conn.db == nil {
		return nil, nil
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return nil, err
	}
	defer s.conn.db.mu.RUnlock()
	return s.conn.db.snapshotEmbeddedRolesLocked(nil), nil
}

// ActiveRole returns the embedded session's current active SQL role, or ""
// when running in default superuser mode.
func (s *Session) ActiveRole() string {
	if s == nil || s.conn == nil {
		return ""
	}
	return s.conn.activeRole
}

// CheckTablePrivilege verifies that the embedded session's active role holds
// priv on table. Used by pgwire COPY preflight checks.
func (s *Session) CheckTablePrivilege(ctx context.Context, table string, priv sqlast.TablePrivilege) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	return s.conn.db.checkRolePrivilege(s.conn.activeRole, table, uint8(priv))
}

func roleInfoOID(r RoleInfo, oids *pgCatalogOIDAllocator) int64 {
	if r.OID != 0 {
		return r.OID
	}
	return oids.oidFor("role:" + r.Name)
}

func cmpRoleInfoName(a, b RoleInfo) int {
	return strings.Compare(a.Name, b.Name)
}

func cmpRoleInfoToName(r RoleInfo, target string) int {
	return strings.Compare(r.Name, target)
}

func populatePGRoles(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	for i, r := range snap.roles {
		oid := roleInfoOID(r, snap.oids)
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(oid).
			RawUnchecked(`,"rolname":`).String(r.Name).
			RawUnchecked(`,"rolsuper":`).Bool(r.Superuser).
			RawUnchecked(`,"rolinherit":`).Bool(r.Inherit).
			RawUnchecked(`,"rolcreaterole":`).Bool(r.CreateRole).
			RawUnchecked(`,"rolcreatedb":`).Bool(r.CreateDB).
			RawUnchecked(`,"rolcanlogin":`).Bool(r.CanLogin).
			RawUnchecked(`,"rolreplication":`).Bool(r.Replication).
			RawUnchecked(`,"rolbypassrls":`).Bool(r.BypassRLS).
			RawUnchecked(`,"rolconnlimit":`).Int(int64(r.ConnLimit)).
			RawUnchecked(`,"rolpassword":"********","rolvaliduntil":`)
		w = appendOptionalStringJSON(w, r.ValidUntil, r.ValidUntil != "")
		w = w.RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGAuthMembers(col *store.Table, snap *pgCatalogSnapshot) error {
	if len(snap.roles) == 0 {
		return nil
	}
	sorted := slices.IsSortedFunc(snap.roles, cmpRoleInfoName)
	var oidByName bytemap.Table[int64]
	if !sorted {
		oidByName.Reserve(len(snap.roles))
		for _, r := range snap.roles {
			oidByName.PutString(r.Name, roleInfoOID(r, snap.oids))
		}
	}
	var buf []byte
	seq := 0
	for _, member := range snap.roles {
		memberOID := roleInfoOID(member, snap.oids)
		parents := slices.Clone(member.MemberOf)
		slices.Sort(parents)
		for _, parent := range parents {
			var parentOID int64
			var ok bool
			if sorted {
				if idx, found := slices.BinarySearchFunc(snap.roles, parent, cmpRoleInfoToName); found {
					parentOID = roleInfoOID(snap.roles[idx], snap.oids)
					ok = true
				}
			} else {
				parentOID, ok = oidByName.GetString(parent)
			}
			if !ok {
				continue
			}
			seq++
			entryOID := snap.oids.oidFor("authmember:" + parent + ":" + member.Name)
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"oid":`).Int(entryOID).
				RawUnchecked(`,"roleid":`).Int(parentOID).
				RawUnchecked(`,"member":`).Int(memberOID).
				RawUnchecked(`,"grantor":`).Int(pgSuperuserOID).
				RawUnchecked(`,"admin_option":false,"inherit_option":`).Bool(member.Inherit).
				RawUnchecked(`,"set_option":true}`)
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	return nil
}

// BuildVirtualPGCatalogDBWithCatalog constructs an ephemeral in-memory
// store.Database populated with the requested virtual pg_catalog and
// information_schema.sequences tables derived from tables, views,
// sequences, and live SQL roles.
func BuildVirtualPGCatalogDBWithCatalog(
	tables []TableInfo,
	views []ViewInfo,
	sequences []SequenceInfo,
	roles []RoleInfo,
	depNames []string,
) (*store.Database, error) {
	snap := snapshotPGCatalogFromInfoWithSequences(tables, views, sequences)
	snap.roles = assignSortedRoleOIDs(roles, snap.oids)
	return snap.populateVirtualCatalogDB(depNames)
}

func assignSortedRoleOIDs(roles []RoleInfo, oids *pgCatalogOIDAllocator) []RoleInfo {
	if len(roles) == 0 {
		return nil
	}
	sorted := slices.Clone(roles)
	slices.SortFunc(sorted, cmpRoleInfoName)
	for i := range sorted {
		if sorted[i].OID == 0 {
			sorted[i].OID = oids.oidFor("role:" + sorted[i].Name)
		}
	}
	return sorted
}

func (snap *pgCatalogSnapshot) populateVirtualCatalogDB(depNames []string) (*store.Database, error) {
	var db store.Database
	var seen bytemap.Set
	useSet := len(depNames) > 16
	if useSet {
		seen.Reserve(len(depNames))
	}
	for i, depName := range depNames {
		if useSet {
			if !seen.AddString(depName) {
				continue
			}
		} else if slices.Contains(depNames[:i], depName) {
			continue
		}
		canonical := canonicalVirtualCatalogTable(depName)
		if canonical == "" {
			continue
		}
		col, err := db.CreateTable(depName, store.Options{})
		if err != nil {
			return nil, err
		}
		if err := populateVirtualCatalogTable(col, canonical, snap); err != nil {
			return nil, err
		}
	}
	return &db, nil
}

// ExpandVirtualPGRolesStar expands `SELECT * FROM [pg_catalog.]pg_roles` and
// `SELECT * FROM [pg_catalog.]pg_auth_members` (including `alias.*`) into the
// canonical PostgreSQL column projection so clients receive typed SQL columns
// instead of a single raw JSON document column.
func singleFromRelationName(tree *sqlast.SelectStmt) (string, bool) {
	if tree == nil || tree.With != nil || tree.Set != nil ||
		len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable {
		return "", false
	}
	return tree.From[0].Name, true
}

func ExpandVirtualPGRolesStar(text string, tree *sqlast.SelectStmt) (string, bool) {
	fromName, ok := singleFromRelationName(tree)
	if !ok {
		return text, false
	}
	var cols []string
	var fold foldBuffer
	switch fold.lower(fromName) {
	case "pg_roles", "pg_catalog.pg_roles":
		cols = pgRolesColumns
	case "pg_auth_members", "pg_catalog.pg_auth_members":
		cols = pgAuthMembersColumns
	default:
		return text, false
	}
	return expandVirtualPGStar(text, tree, cols)
}

func expandVirtualPGStar(text string, tree *sqlast.SelectStmt, cols []string) (string, bool) {
	type textEdit struct {
		start, end  int
		replacement string
	}
	var edits []textEdit
	for i := range tree.Columns {
		col := &tree.Columns[i]
		isWildcard := col.Agg == sqlast.AggNone && col.Window == nil &&
			col.Scalar == nil && col.Path != nil && len(col.Path.Segments) == 0
		if !isWildcard || col.Alias != "" {
			continue
		}
		wStart, wEnd, ok := findRolesWildcardSpan(text, col.Pos)
		if !ok {
			return text, false
		}
		qualifier := ""
		if dot := strings.LastIndexByte(text[wStart:wEnd], '.'); dot >= 0 {
			qualifier = strings.TrimSpace(text[wStart:wStart+dot]) + "."
		}
		var proj strings.Builder
		for ci, name := range cols {
			if ci > 0 {
				proj.WriteString(", ")
			}
			proj.WriteString(qualifier)
			proj.WriteString(name)
		}
		edits = append(edits, textEdit{start: wStart, end: wEnd, replacement: proj.String()})
	}
	if len(edits) == 0 {
		return text, false
	}
	var out strings.Builder
	cursor := 0
	for _, e := range edits {
		if e.start < cursor || e.end > len(text) {
			return text, false
		}
		out.WriteString(text[cursor:e.start])
		out.WriteString(e.replacement)
		cursor = e.end
	}
	out.WriteString(text[cursor:])
	return out.String(), true
}

func findRolesWildcardSpan(text string, pos int) (int, int, bool) {
	if pos < 0 || pos >= len(text) {
		return 0, 0, false
	}
	i := pos
	for i < len(text) && (text[i] == ' ' || text[i] == '\t' || text[i] == '\n' || text[i] == '\r') {
		i++
	}
	if i >= len(text) {
		return 0, 0, false
	}
	if text[i] == '*' {
		return i, i + 1, true
	}
	start := i
	for i < len(text) {
		if text[i] == '*' {
			return start, i + 1, true
		}
		if text[i] == ',' || text[i] == ';' || text[i] == ')' {
			return 0, 0, false
		}
		i++
	}
	return 0, 0, false
}
