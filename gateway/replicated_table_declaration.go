package gateway

import (
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
)

// ReplicatedTableDeclaration is cold discovery metadata, supplied by the
// authenticated schema provisioner. It is never retained in the hot routing
// directory or resolved on a data request. Empty declarations need no sidecar.
type ReplicatedTableDeclaration struct {
	Table       string
	CreateTable string
}

type replicatedTableDeclaration struct {
	declaration       ReplicatedTableDeclaration
	info              driver.TableInfo
	constraints       *driver.ClusterTableConstraints
	schema            *store.Schema
	uniqueConstraints [][]string
}

func (s *Snapshot) attachReplicatedTableDeclarations(inputs []ReplicatedTableDeclaration) error {
	if len(inputs) > len(s.replicatedTables) {
		return &CatalogError{Reason: "too many replicated table declarations"}
	}
	for _, input := range inputs {
		if len(input.CreateTable) == 0 || len(input.CreateTable) > driver.ReplicatedChildSchemaMaxBytes {
			return &CatalogError{Reason: "replicated table declaration exceeds bound"}
		}
		tree, err := sqlast.ParseStatement(input.CreateTable)
		if err != nil || tree.CreateTable == nil || tree.CreateTable.Table != input.Table || tree.CreateTable.IfNotExists {
			return &CatalogError{Reason: "invalid replicated table declaration"}
		}
		prepared, err := query.PrepareParsedDML(input.CreateTable, tree)
		if err != nil {
			return err
		}
		tableDef, err := prepared.LowerTable()
		prepared.Release()
		if err != nil {
			return err
		}
		var profile ReplicatedTableProfile
		found := false
		for _, candidate := range s.replicatedTables {
			p, ok := s.replicatedTableProfileAt(candidate)
			if ok && p.Table == input.Table {
				profile, found = p, true
				break
			}
		}
		if !found || len(tree.CreateTable.PrimaryKey) != len(profile.PrimaryKeys) {
			return &CatalogError{Reason: "replicated table declaration has no matching routing profile"}
		}
		for pkIdx, pkPath := range tree.CreateTable.PrimaryKey {
			if pkPath == nil || string(pkPath.AppendPointer(nil)) != profile.PrimaryKeys[pkIdx] {
				return &CatalogError{Reason: "replicated table declaration has no matching routing profile"}
			}
		}
		constraints, err := driver.CompileClusterTableConstraints(input.CreateTable)
		if err != nil {
			return err
		}
		info := driver.TableInfo{
			Name:        strings.Clone(input.Table),
			Columnar:    strings.EqualFold(tree.CreateTable.AccessMethod, "columnar"),
			PrimaryKey:  profile.PrimaryKeys[0],
			PrimaryKeys: slices.Clone(profile.PrimaryKeys),
		}
		var checkNames []string
		addCheck := func(name, sqlText string) {
			trimmed := strings.TrimSpace(sqlText)
			if trimmed == "" {
				return
			}
			info.Checks = append(info.Checks, trimmed)
			checkNames = append(checkNames, name)
		}
		var uniqueConstraints [][]string
		for _, column := range tree.CreateTable.Columns {
			ptr := string(column.Path.AppendPointer(nil))
			colName := strings.TrimPrefix(ptr, "/")
			colInfo := driver.ColumnInfo{
				Path:          ptr,
				Types:         column.Type,
				Required:      column.Required,
				SQLType:       sqlast.ClusterColumnSQLType(&column),
				DefaultSQL:    column.DefaultSQL,
				GeneratedExpr: column.GeneratedSQL,
			}
			if column.Serial != sqlast.SerialNone {
				seqName := input.Table + "_" + colName + "_seq"
				colInfo.Serial = true
				colInfo.IdentitySequence = seqName
				if colInfo.DefaultSQL == "" {
					colInfo.DefaultSQL = "nextval('" + strings.ReplaceAll(seqName, "'", "''") + "')"
				}
			} else if column.Identity == sqlast.IdentityAlways {
				colInfo.Identity = "always"
				colInfo.IdentitySequence = input.Table + "_" + colName + "_seq"
			} else if column.Identity == sqlast.IdentityByDefault {
				colInfo.Identity = "by_default"
				colInfo.IdentitySequence = input.Table + "_" + colName + "_seq"
			}
			info.Columns = append(info.Columns, colInfo)
			if column.Unique && !(len(profile.PrimaryKeys) == 1 && ptr == profile.PrimaryKeys[0]) {
				uniqueConstraints = append(uniqueConstraints, []string{ptr})
			}
			if strings.TrimSpace(column.CheckSQL) != "" {
				chkName := column.CheckName
				if chkName == "" {
					base := input.Table + "_" + colName + "_check"
					chkName = base
					for suffix := 1; slices.Contains(checkNames, chkName); suffix++ {
						chkName = base + strconv.Itoa(suffix)
					}
				}
				addCheck(chkName, column.CheckSQL)
			}
		}
		for _, uc := range tree.CreateTable.UniqueConstraints {
			if len(uc) == 0 {
				continue
			}
			ptrs := make([]string, 0, len(uc))
			for _, p := range uc {
				if p != nil {
					ptrs = append(ptrs, string(p.AppendPointer(nil)))
				}
			}
			if slices.Equal(ptrs, profile.PrimaryKeys) {
				continue
			}
			if len(ptrs) > 0 {
				uniqueConstraints = append(uniqueConstraints, ptrs)
			}
		}
		if err := collectTableValidators(&info, tree.CreateTable, addCheck); err != nil {
			return err
		}
		for _, cn := range checkNames {
			if cn != "" {
				info.CheckNames = checkNames
				break
			}
		}
		if constraints != nil {
			for _, fk := range constraints.ForeignKeys() {
				var refCols []string
				if len(fk.RefColumns) > 0 {
					refCols = make([]string, len(fk.RefColumns))
					for j, rc := range fk.RefColumns {
						refCols[j] = columnToJSONPointer(rc)
					}
				}
				info.ForeignKeys = append(info.ForeignKeys, driver.ForeignKeyInfo{
					Name:       fk.Name,
					Columns:    slices.Clone(fk.Pointers),
					RefTable:   fk.RefTable,
					RefColumns: refCols,
					OnDelete:   fk.OnDelete.String(),
					OnUpdate:   fk.OnUpdate.String(),
				})
			}
		}
		s.replicatedTableDeclarations = append(s.replicatedTableDeclarations, replicatedTableDeclaration{
			declaration:       ReplicatedTableDeclaration{Table: info.Name, CreateTable: strings.Clone(input.CreateTable)},
			info:              info,
			constraints:       constraints,
			schema:            tableDef.Schema,
			uniqueConstraints: uniqueConstraints,
		})
	}
	slices.SortFunc(s.replicatedTableDeclarations, func(a, b replicatedTableDeclaration) int {
		return strings.Compare(a.declaration.Table, b.declaration.Table)
	})
	for i := 1; i < len(s.replicatedTableDeclarations); i++ {
		if s.replicatedTableDeclarations[i-1].declaration.Table == s.replicatedTableDeclarations[i].declaration.Table {
			return &CatalogError{Reason: "duplicate replicated table declaration"}
		}
	}
	return nil
}

func (s *Snapshot) ReplicatedTableDeclarations() []ReplicatedTableDeclaration {
	if s == nil || len(s.replicatedTableDeclarations) == 0 {
		return nil
	}
	result := make([]ReplicatedTableDeclaration, len(s.replicatedTableDeclarations))
	for i := range result {
		result[i] = s.replicatedTableDeclarations[i].declaration
	}
	return result
}

// Keep CHECK names aligned with the visible checks and compare triggers in
// the same name order in the catalog, shadow schema and shard descriptor.
func collectTableValidators(info *driver.TableInfo, ct *sqlast.CreateTableStmt, addCheck func(string, string)) error {
	for i, check := range ct.CheckSQLs {
		name := ""
		if i < len(ct.CheckNames) {
			name = ct.CheckNames[i]
		}
		if tr, ok, err := driver.ParseReplicatedTriggerCheck(name, check); err != nil {
			return err
		} else if ok {
			info.Triggers = append(info.Triggers, tr)
			continue
		}
		addCheck(name, check)
	}
	slices.SortFunc(info.Triggers, func(a, b driver.TriggerInfo) int { return strings.Compare(a.Name, b.Name) })
	return nil
}

// lookupDeclaration borrows immutable metadata for the lifetime of s.
func (s *Snapshot) lookupDeclaration(table string) (driver.TableInfo, bool) {
	i, found := slices.BinarySearchFunc(s.replicatedTableDeclarations, table, func(a replicatedTableDeclaration, b string) int { return strings.Compare(a.declaration.Table, b) })
	if !found {
		return driver.TableInfo{}, false
	}
	return s.replicatedTableDeclarations[i].info, true
}

func (s *Snapshot) declaredTableInfo(table string) (driver.TableInfo, bool) {
	info, ok := s.lookupDeclaration(table)
	if !ok {
		return driver.TableInfo{}, false
	}
	info.PrimaryKeys = slices.Clone(info.PrimaryKeys)
	info.Columns = slices.Clone(info.Columns)
	info.Checks = slices.Clone(info.Checks)
	info.Triggers = slices.Clone(info.Triggers)
	info.CheckNames = slices.Clone(info.CheckNames)
	info.ForeignKeys = slices.Clone(info.ForeignKeys)
	return info, true
}

func (s *Snapshot) declaredTableConstraints(table string) *driver.ClusterTableConstraints {
	if s == nil || len(s.replicatedTableDeclarations) == 0 {
		return nil
	}
	i, found := slices.BinarySearchFunc(s.replicatedTableDeclarations, table, func(a replicatedTableDeclaration, b string) int { return strings.Compare(a.declaration.Table, b) })
	if !found {
		return nil
	}
	return s.replicatedTableDeclarations[i].constraints
}

func (s *Snapshot) declaredTableSchema(table string) *store.Schema {
	if s == nil || len(s.replicatedTableDeclarations) == 0 {
		return nil
	}
	i, found := slices.BinarySearchFunc(s.replicatedTableDeclarations, table, func(a replicatedTableDeclaration, b string) int { return strings.Compare(a.declaration.Table, b) })
	if !found {
		return nil
	}
	return s.replicatedTableDeclarations[i].schema
}

func (s *Snapshot) declaredTableUniqueConstraints(table string) [][]string {
	if s == nil || len(s.replicatedTableDeclarations) == 0 {
		return nil
	}
	i, found := slices.BinarySearchFunc(s.replicatedTableDeclarations, table, func(a replicatedTableDeclaration, b string) int { return strings.Compare(a.declaration.Table, b) })
	if !found {
		return nil
	}
	return s.replicatedTableDeclarations[i].uniqueConstraints
}

type referencingClusterFK struct {
	childTable string
	childPKs   []string
	fk         driver.ClusterForeignKey
}

func (s *Snapshot) referencingForeignKeys(parentTable string) []referencingClusterFK {
	if s == nil || len(s.replicatedTableDeclarations) == 0 {
		return nil
	}
	var refs []referencingClusterFK
	for i := range s.replicatedTableDeclarations {
		decl := &s.replicatedTableDeclarations[i]
		if decl.constraints == nil {
			continue
		}
		for _, fk := range decl.constraints.ForeignKeys() {
			if strings.EqualFold(fk.RefTable, parentTable) {
				childPKs := decl.info.PrimaryKeys
				if len(childPKs) == 0 && decl.info.PrimaryKey != "" {
					childPKs = []string{decl.info.PrimaryKey}
				}
				refs = append(refs, referencingClusterFK{
					childTable: decl.declaration.Table,
					childPKs:   slices.Clone(childPKs),
					fk:         fk,
				})
			}
		}
	}
	return refs
}

func (s *Snapshot) hasReferentialDeleteCascadeOrSetNull(parentTable string) bool {
	for _, ref := range s.referencingForeignKeys(parentTable) {
		if ref.fk.OnDelete == sqlast.ReferentialCascade || ref.fk.OnDelete == sqlast.ReferentialSetNull {
			return true
		}
	}
	return false
}

func (s *Snapshot) hasReferentialUpdateCascadeOrSetNull(parentTable string) bool {
	for _, ref := range s.referencingForeignKeys(parentTable) {
		if ref.fk.OnUpdate == sqlast.ReferentialCascade || ref.fk.OnUpdate == sqlast.ReferentialSetNull {
			return true
		}
	}
	return false
}

func (s *Snapshot) tableHasGlobalIndex(table string) bool {
	if s == nil || table == "" {
		return false
	}
	indexes := s.Indexes(table)
	for ordinal := range indexes.Len() {
		if idxMeta, ok := indexes.At(ordinal); ok && idxMeta.Global() {
			return true
		}
	}
	return false
}

func (s *Snapshot) hasCascadeOrSetNullGlobalIndex(parentTable string, forDelete bool) bool {
	if s == nil || parentTable == "" {
		return false
	}
	visited := make(map[string]struct{}, 4)
	var walk func(table string, checkDelete bool) bool
	walk = func(table string, checkDelete bool) bool {
		if _, seen := visited[table]; seen {
			return false
		}
		visited[table] = struct{}{}
		if s.tableHasGlobalIndex(table) {
			return true
		}
		for _, ref := range s.referencingForeignKeys(table) {
			action := ref.fk.OnUpdate
			if checkDelete {
				action = ref.fk.OnDelete
			}
			switch action {
			case sqlast.ReferentialCascade:
				if walk(ref.childTable, checkDelete) {
					return true
				}
			case sqlast.ReferentialSetNull:
				if walk(ref.childTable, false) {
					return true
				}
			}
		}
		return false
	}
	return walk(parentTable, forDelete)
}
