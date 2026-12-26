package driver

import (
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// pgExtensionColumns defines the canonical PostgreSQL pg_catalog.pg_extension
// projection order used when expanding `SELECT * FROM pg_catalog.pg_extension`.
var pgExtensionColumns = []string{
	"oid",
	"extname",
	"extowner",
	"extnamespace",
	"extrelocatable",
	"extversion",
}

// pgAvailableExtensionsColumns defines the canonical PostgreSQL
// pg_catalog.pg_available_extensions projection order.
var pgAvailableExtensionsColumns = []string{
	"name",
	"default_version",
	"installed_version",
	"comment",
}

func (d *database) snapshotEmbeddedExtensionsLocked(snap *pgCatalogSnapshot) {
	if snap == nil {
		return
	}
	snap.extensions = ext.PGExtensionRows(d.extensions)
	snap.availableExtensions = ext.PGAvailableExtensionRows(d.extensions)
}

func populatePGExtension(col *store.Table, snap *pgCatalogSnapshot) error {
	if snap == nil || len(snap.extensions) == 0 {
		return nil
	}
	var buf []byte
	for i, row := range snap.extensions {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(row.OID).
			RawUnchecked(`,"extname":`).String(row.ExtName).
			RawUnchecked(`,"extowner":`).Int(row.ExtOwner).
			RawUnchecked(`,"extnamespace":`).Int(row.ExtNamespace).
			RawUnchecked(`,"extrelocatable":`).Bool(row.ExtRelocatable).
			RawUnchecked(`,"extversion":`).String(row.ExtVersion).
			RawUnchecked(`,"extconfig":null,"extcondition":null}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGAvailableExtensions(col *store.Table, snap *pgCatalogSnapshot) error {
	var rows []ext.PGAvailableExtensionRow
	if snap != nil && snap.availableExtensions != nil {
		rows = snap.availableExtensions
	} else {
		rows = ext.PGAvailableExtensionRows(nil)
	}
	var buf []byte
	for i, row := range rows {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"name":`).String(row.Name).
			RawUnchecked(`,"default_version":`).String(row.DefaultVersion).
			RawUnchecked(`,"installed_version":`)
		if row.Installed {
			w = w.String(row.InstalledVersion)
		} else {
			w = w.RawUnchecked("null")
		}
		w = w.RawUnchecked(`,"comment":`).String(row.Comment).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

// ExpandVirtualPGExtensionStar expands `SELECT * FROM [pg_catalog.]pg_extension`
// and `SELECT * FROM [pg_catalog.]pg_available_extensions` (including `alias.*`)
// into their canonical PostgreSQL typed column lists.
func ExpandVirtualPGExtensionStar(text string, tree *sqlast.SelectStmt) (string, bool) {
	if tree == nil || tree.With != nil || tree.Set != nil ||
		len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable {
		return text, false
	}
	var cols []string
	switch strings.ToLower(tree.From[0].Name) {
	case "pg_extension", "pg_catalog.pg_extension":
		cols = pgExtensionColumns
	case "pg_available_extensions", "pg_catalog.pg_available_extensions":
		cols = pgAvailableExtensionsColumns
	default:
		return text, false
	}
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

// BuildVirtualPGCatalogWithExtensions constructs an ephemeral in-memory virtual
// catalog database populated with tables, views, sequences, roles, AND live
// extension state (pg_catalog.pg_extension & pg_catalog.pg_available_extensions)
// for cluster gateway sessions.
func BuildVirtualPGCatalogWithExtensions(
	tables []TableInfo,
	views []ViewInfo,
	sequences []SequenceInfo,
	roles []RoleInfo,
	extMgr *ext.Manager,
	depNames []string,
	dbName string,
	user string,
) (*store.Database, query.CatalogFuncProvider, error) {
	return BuildVirtualPGCatalogWithExtensionsAndGraphs(tables, views, sequences, roles, nil, extMgr, depNames, dbName, user)
}

// BuildVirtualPGCatalogWithExtensionsAndGraphs extends BuildVirtualPGCatalogWithExtensions
// with persistent property graphs exposed in pg_catalog.pg_class (relkind = 'g').
func BuildVirtualPGCatalogWithExtensionsAndGraphs(
	tables []TableInfo,
	views []ViewInfo,
	sequences []SequenceInfo,
	roles []RoleInfo,
	propertyGraphs []PropertyGraphInfo,
	extMgr *ext.Manager,
	depNames []string,
	dbName string,
	user string,
) (*store.Database, query.CatalogFuncProvider, error) {
	snap := snapshotPGCatalogFromInfoWithSequences(tables, views, sequences)
	if len(propertyGraphs) != 0 {
		sorted := slices.Clone(propertyGraphs)
		slices.SortFunc(sorted, func(a, b PropertyGraphInfo) int { return strings.Compare(a.Name, b.Name) })
		snap.propertyGraphs = make([]pgPropertyGraphRow, len(sorted))
		for i, pg := range sorted {
			snap.propertyGraphs[i] = pgPropertyGraphRow{
				name: pg.Name,
				oid:  snap.oids.oidFor("propgraph:" + pg.Name),
			}
		}
	}
	if dbName != "" {
		snap.dbName = dbName
	}
	if len(roles) != 0 {
		sortedRoles := slices.Clone(roles)
		slices.SortFunc(sortedRoles, func(a, b RoleInfo) int { return strings.Compare(a.Name, b.Name) })
		for i := range sortedRoles {
			if sortedRoles[i].OID == 0 {
				sortedRoles[i].OID = snap.oids.oidFor("role:" + sortedRoles[i].Name)
			}
		}
		snap.roles = sortedRoles
	}
	snap.extensions = ext.PGExtensionRows(extMgr)
	snap.availableExtensions = ext.PGAvailableExtensionRows(extMgr)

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
			return nil, nil, err
		}
		if err := populateVirtualCatalogTable(col, canonical, snap); err != nil {
			return nil, nil, err
		}
	}
	return &db, newPGCatalogFuncProvider(snap, snap.catalogName(), user), nil
}
