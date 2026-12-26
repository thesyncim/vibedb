package gateway

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func rewriteCreateTableForeignKeyRefTable(ct *sqlast.CreateTableStmt, oldTable, newTable string) bool {
	if ct == nil || oldTable == "" || newTable == "" || oldTable == newTable {
		return false
	}
	changed := false
	for i := range ct.ForeignKeys {
		if ct.ForeignKeys[i].RefTable == oldTable {
			ct.ForeignKeys[i].RefTable = newTable
			changed = true
		}
	}
	for i := range ct.Columns {
		if ct.Columns[i].References == oldTable {
			ct.Columns[i].References = newTable
			changed = true
		}
		if ct.Columns[i].ForeignKey != nil && ct.Columns[i].ForeignKey.RefTable == oldTable {
			ct.Columns[i].ForeignKey.RefTable = newTable
			changed = true
		}
	}
	return changed
}

func replicatedDeclarationChangedOnlyByTableRename(oldDDL, newDDL, renameOld, renameNew string) bool {
	if oldDDL == "" || newDDL == "" || renameOld == "" || renameNew == "" || renameOld == renameNew {
		return false
	}
	oldStmt, err := sqlast.ParseStatement(oldDDL)
	if err != nil || oldStmt == nil || oldStmt.CreateTable == nil {
		return false
	}
	newStmt, err := sqlast.ParseStatement(newDDL)
	if err != nil || newStmt == nil || newStmt.CreateTable == nil {
		return false
	}
	if oldStmt.CreateTable.Table != newStmt.CreateTable.Table {
		return false
	}
	if !rewriteCreateTableForeignKeyRefTable(oldStmt.CreateTable, renameOld, renameNew) {
		return false
	}
	return renderReplicatedCreateTable(oldStmt.CreateTable) == renderReplicatedCreateTable(newStmt.CreateTable)
}

func declaredTableInfoFromDeclarations(declarations []ReplicatedTableDeclaration, table string, primaryKeys []string) (sqldriver.TableInfo, bool) {
	for _, declaration := range declarations {
		if declaration.Table != table {
			continue
		}
		tree, err := sqlast.ParseStatement(declaration.CreateTable)
		if err != nil || tree.CreateTable == nil {
			return sqldriver.TableInfo{}, false
		}
		pk := ""
		if len(primaryKeys) > 0 {
			pk = primaryKeys[0]
		}
		info := sqldriver.TableInfo{Name: table, PrimaryKey: pk, PrimaryKeys: slices.Clone(primaryKeys)}
		for _, column := range tree.CreateTable.Columns {
			identity := ""
			switch column.Identity {
			case sqlast.IdentityAlways:
				identity = "always"
			case sqlast.IdentityByDefault:
				identity = "by_default"
			}
			info.Columns = append(info.Columns, sqldriver.ColumnInfo{
				Serial:        column.Serial != sqlast.SerialNone,
				Identity:      identity,
				Path:          string(column.Path.AppendPointer(nil)),
				Types:         column.Type,
				Required:      column.Required,
				SQLType:       column.SQLType,
				DefaultSQL:    strings.TrimSpace(column.DefaultSQL),
				GeneratedExpr: strings.TrimSpace(column.GeneratedSQL),
			})
			if chk := strings.TrimSpace(column.CheckSQL); chk != "" {
				info.Checks = append(info.Checks, chk)
			}
		}
		if err := collectTableValidators(&info, tree.CreateTable, func(_, chk string) {
			if trimmed := strings.TrimSpace(chk); trimmed != "" {
				info.Checks = append(info.Checks, trimmed)
			}
		}); err != nil {
			return sqldriver.TableInfo{}, false
		}
		return info, true
	}
	return sqldriver.TableInfo{}, false
}

func schemaDDLPlanDeclarations(current *Snapshot, table, text string) ([]ReplicatedTableDeclaration, bool, error) {
	statement, err := sqlast.ParseStatement(text)
	if err != nil {
		return nil, false, err
	}
	return schemaDDLPlanDeclarationsParsed(current, table, text, statement)
}

func schemaDDLPlanDeclarationsParsed(current *Snapshot, table, text string, statement *sqlast.Statement) ([]ReplicatedTableDeclaration, bool, error) {
	declarations := current.ReplicatedTableDeclarations()
	if statement.Kind != sqlast.KindAlterTable {
		return declarations, false, nil
	}
	if err := ValidateClusterDDL(text, statement); err != nil {
		return nil, false, err
	}
	alt := statement.AlterTable
	if alt == nil {
		return nil, false, ErrSchemaRollout
	}
	for i := range declarations {
		if declarations[i].Table != table {
			continue
		}
		created, err := sqlast.ParseStatement(declarations[i].CreateTable)
		if err != nil || created.CreateTable == nil {
			return nil, false, errors.Join(err, ErrSchemaRollout)
		}
		ct := created.CreateTable
		if info, ok := current.lookupDeclaration(table); ok && len(info.Triggers) > 0 {
			if (alt.Action != sqlast.AlterAddConstraint && alt.Action != sqlast.AlterDropConstraint) ||
				!strings.HasPrefix(alt.NewName, sqldriver.ReplicatedTriggerPrefix) {
				return nil, false, errClusterTriggerDependency
			}
		}
		var pkPaths []string
		for _, p := range ct.PrimaryKey {
			if p != nil {
				pkPaths = append(pkPaths, string(p.AppendPointer(nil)))
			}
		}
		findCol := func(ptr string) int {
			for j := range ct.Columns {
				if ct.Columns[j].Path != nil && string(ct.Columns[j].Path.AppendPointer(nil)) == ptr {
					return j
				}
			}
			return -1
		}
		var noOp bool
		switch alt.Action {
		case sqlast.AlterAddColumn:
			ptr := string(alt.Column.Path.AppendPointer(nil))
			if findCol(ptr) >= 0 {
				if alt.IfNotExists {
					return declarations, true, nil
				}
				return nil, false, fmt.Errorf("%w: %q", sqldriver.ErrColumnExists, ptr)
			}
			ct.Columns = append(ct.Columns, alt.Column)
		case sqlast.AlterRenameTable:
			return alterDDLDeclarationRenameTable(current, declarations, i, table, text, alt, ct)
		case sqlast.AlterDropColumn:
			noOp, err = alterDDLDeclarationDropColumn(current, declarations, table, alt, ct, pkPaths, findCol)
		case sqlast.AlterRenameColumn:
			err = alterDDLDeclarationRenameColumn(current, declarations, table, text, alt, ct, pkPaths, findCol)
		case sqlast.AlterSetNotNull:
			noOp, err = alterDDLDeclarationNullability(alt, ct, pkPaths, findCol, true)
		case sqlast.AlterDropNotNull:
			noOp, err = alterDDLDeclarationNullability(alt, ct, pkPaths, findCol, false)
		case sqlast.AlterSetType:
			err = alterDDLDeclarationSetType(current, declarations, table, text, alt, ct, pkPaths, findCol)
		case sqlast.AlterSetDefault:
			err = alterDDLDeclarationSetDefault(alt, ct, findCol)
		case sqlast.AlterDropDefault:
			err = alterDDLDeclarationDropDefault(alt, ct, findCol)
		case sqlast.AlterAddConstraint:
			chkSQL := strings.TrimSpace(alt.Column.CheckSQL)
			if chkSQL == "" {
				return nil, false, ErrSchemaRollout
			}
			for len(ct.CheckNames) < len(ct.CheckSQLs) {
				ct.CheckNames = append(ct.CheckNames, "")
			}
			ct.CheckConstraints = append(ct.CheckConstraints, alt.Column.CheckExpr)
			ct.CheckSQLs = append(ct.CheckSQLs, chkSQL)
			ct.CheckNames = append(ct.CheckNames, alt.NewName)
		case sqlast.AlterDropConstraint:
			noOp, err = alterDDLDeclarationDropConstraint(table, alt, ct)
		case sqlast.AlterRenameConstraint:
			err = alterDDLDeclarationRenameConstraint(table, alt, ct)
		case sqlast.AlterSeal:
			return declarations, false, nil
		case sqlast.AlterExpirePartitions:
			if ct.PartitionBy == nil || ct.PartitionBy.Strategy != "RANGE" {
				return nil, false, fmt.Errorf("vibedb: table %q is not a partitioned table", table)
			}
			return declarations, false, nil
		default:
			return nil, false, ErrSchemaRollout
		}
		if err != nil {
			return nil, false, err
		}
		if noOp {
			return declarations, true, nil
		}
		declarations[i].CreateTable = renderReplicatedCreateTable(ct)
		if current.HasPropertyGraphs() {
			switch alt.Action {
			case sqlast.AlterDropColumn, sqlast.AlterRenameColumn, sqlast.AlterSetType, sqlast.AlterDropNotNull, sqlast.AlterDropConstraint:
				if err := checkClusterPropertyGraphsForAlter(current, table, alt, ct, declarations); err != nil {
					return nil, false, err
				}
			}
		}
		return declarations, false, nil
	}
	return nil, false, ErrSchemaRollout
}

func checkDDLColumnFKDependency(
	table, colName, ptr, verb string,
	declarations []ReplicatedTableDeclaration,
	ct *sqlast.CreateTableStmt,
	col *sqlast.ColumnDef,
) error {
	for _, fk := range ct.ForeignKeys {
		for _, p := range fk.Columns {
			if p != nil && string(p.AppendPointer(nil)) == ptr {
				return fmt.Errorf("%w: cannot %s column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, verb, colName, table)
			}
		}
		if fk.RefTable == table {
			for _, p := range fk.RefColumns {
				if p != nil && string(p.AppendPointer(nil)) == ptr {
					return fmt.Errorf("%w: cannot %s column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, verb, colName, table)
				}
			}
		}
	}
	if col.ForeignKey != nil || col.References != "" {
		return fmt.Errorf("%w: cannot %s column %q of table %q because a foreign key depends on it", sqldriver.ErrDependentObjects, verb, colName, table)
	}
	for _, other := range declarations {
		if other.Table == table {
			continue
		}
		otherParsed, pErr := sqlast.ParseStatement(other.CreateTable)
		if pErr != nil || otherParsed == nil || otherParsed.CreateTable == nil {
			continue
		}
		for _, fk := range otherParsed.CreateTable.ForeignKeys {
			if fk.RefTable == table {
				for _, p := range fk.RefColumns {
					if p != nil && string(p.AppendPointer(nil)) == ptr {
						return fmt.Errorf("%w: cannot %s column %q of table %q because table %q references it", sqldriver.ErrDependentObjects, verb, colName, table, other.Table)
					}
				}
			}
		}
		for _, c := range otherParsed.CreateTable.Columns {
			if c.ForeignKey != nil && c.ForeignKey.RefTable == table {
				for _, p := range c.ForeignKey.RefColumns {
					if p != nil && string(p.AppendPointer(nil)) == ptr {
						return fmt.Errorf("%w: cannot %s column %q of table %q because table %q references it", sqldriver.ErrDependentObjects, verb, colName, table, other.Table)
					}
				}
			}
		}
	}
	return nil
}

func alterDDLDeclarationRenameTable(
	current *Snapshot,
	declarations []ReplicatedTableDeclaration,
	declIdx int,
	table, text string,
	alt *sqlast.AlterTableStmt,
	ct *sqlast.CreateTableStmt,
) ([]ReplicatedTableDeclaration, bool, error) {
	newName := alt.NewName
	if table == ReplicatedCatalogTable {
		return nil, false, sqlast.NewFeatureNotSupportedError(text, alt.Pos,
			"ALTER TABLE RENAME TO cannot rename internal controlplane table")
	}
	if err := sqldriver.ValidateReplicatedUserTableName(newName); err != nil {
		return nil, false, err
	}
	if newName == table {
		return nil, false, fmt.Errorf("%w: %q", sqldriver.ErrTableExists, newName)
	}
	if _, exists := current.Placement(newName); exists {
		return nil, false, fmt.Errorf("%w: %q", sqldriver.ErrTableExists, newName)
	}
	if _, exists := current.PropertyGraph(newName); exists {
		return nil, false, fmt.Errorf("%w: relation %q is a property graph", sqldriver.ErrTableExists, newName)
	}
	if dep := current.DependentPropertyGraph(table); dep != "" {
		return nil, false, fmt.Errorf("%w: cannot rename table %q because property graph %q depends on it", sqldriver.ErrDependentObjects, table, dep)
	}
	for _, other := range declarations {
		if other.Table == newName {
			return nil, false, fmt.Errorf("%w: %q", sqldriver.ErrTableExists, newName)
		}
	}
	ct.Table = newName
	rewriteCreateTableForeignKeyRefTable(ct, table, newName)
	declarations[declIdx].Table = newName
	declarations[declIdx].CreateTable = renderReplicatedCreateTable(ct)
	for k := range declarations {
		if k == declIdx {
			continue
		}
		otherParsed, pErr := sqlast.ParseStatement(declarations[k].CreateTable)
		if pErr != nil || otherParsed == nil || otherParsed.CreateTable == nil {
			continue
		}
		if rewriteCreateTableForeignKeyRefTable(otherParsed.CreateTable, table, newName) {
			declarations[k].CreateTable = renderReplicatedCreateTable(otherParsed.CreateTable)
		}
	}
	return declarations, false, nil
}

func alterDDLDeclarationDropColumn(
	current *Snapshot,
	declarations []ReplicatedTableDeclaration,
	table string,
	alt *sqlast.AlterTableStmt,
	ct *sqlast.CreateTableStmt,
	pkPaths []string,
	findCol func(string) int,
) (bool, error) {
	ptr := string(alt.Column.Path.AppendPointer(nil))
	colName := strings.TrimPrefix(ptr, "/")
	if slices.Contains(pkPaths, ptr) {
		return false, fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", sqldriver.ErrDependentObjects, ptr)
	}
	idx := findCol(ptr)
	if idx < 0 {
		if alt.IfExists {
			return true, nil
		}
		return false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
	}
	for _, index := range current.indexDescriptors() {
		if index.Table == table && slices.Contains(index.Paths, ptr) {
			return false, fmt.Errorf("%w: cannot drop indexed column %q of table %q", sqldriver.ErrDependentObjects, colName, table)
		}
	}
	if genCol := sqldriver.ColumnReferencedByGeneratedSQL(ct.Columns, ptr); genCol != "" {
		return false, fmt.Errorf("%w: cannot drop column %q of table %q because generated column %q depends on it", sqldriver.ErrDependentObjects, colName, table, genCol)
	}
	if err := checkDDLColumnFKDependency(table, colName, ptr, "drop", declarations, ct, &ct.Columns[idx]); err != nil {
		return false, err
	}
	// Enforce CHECK constraint dependencies symmetrically with the shard:
	// checks referencing only colName are dropped with the column; checks
	// referencing colName alongside other columns fail with 2BP01.
	allCols := make([]string, 0, len(ct.Columns))
	for j := range ct.Columns {
		if ct.Columns[j].Path != nil {
			allCols = append(allCols, strings.TrimPrefix(string(ct.Columns[j].Path.AppendPointer(nil)), "/"))
		}
	}
	if chk := strings.TrimSpace(ct.Columns[idx].CheckSQL); chk != "" {
		if refsDrop, refsOther := sqldriver.ClassifyCheckColumnDependencies(chk, colName, allCols); refsDrop && refsOther {
			return false, fmt.Errorf("%w: cannot drop column %q of table %q because a CHECK constraint depends on it", sqldriver.ErrDependentObjects, colName, table)
		}
	}
	var singleOtherColChecks []int
	for j := range ct.Columns {
		if j == idx {
			continue
		}
		chk := strings.TrimSpace(ct.Columns[j].CheckSQL)
		if chk == "" {
			continue
		}
		refsDrop, refsOther := sqldriver.ClassifyCheckColumnDependencies(chk, colName, allCols)
		if refsDrop && refsOther {
			return false, fmt.Errorf("%w: cannot drop column %q of table %q because a CHECK constraint depends on it", sqldriver.ErrDependentObjects, colName, table)
		}
		if refsDrop {
			singleOtherColChecks = append(singleOtherColChecks, j)
		}
	}
	var singleTableChecks []int
	for k, chk := range ct.CheckSQLs {
		refsDrop, refsOther := sqldriver.ClassifyCheckColumnDependencies(strings.TrimSpace(chk), colName, allCols)
		if refsDrop && refsOther {
			return false, fmt.Errorf("%w: cannot drop column %q of table %q because a CHECK constraint depends on it", sqldriver.ErrDependentObjects, colName, table)
		}
		if refsDrop {
			singleTableChecks = append(singleTableChecks, k)
		}
	}
	for _, j := range singleOtherColChecks {
		ct.Columns[j].CheckName = ""
		ct.Columns[j].CheckSQL = ""
		ct.Columns[j].CheckExpr = nil
	}
	if len(singleTableChecks) > 0 {
		nextSQLs := make([]string, 0, len(ct.CheckSQLs)-len(singleTableChecks))
		nextNames := make([]string, 0, len(ct.CheckNames))
		nextExprs := make([]*sqlast.Expr, 0, len(ct.CheckConstraints))
		for k := range ct.CheckSQLs {
			if slices.Contains(singleTableChecks, k) {
				continue
			}
			nextSQLs = append(nextSQLs, ct.CheckSQLs[k])
			if k < len(ct.CheckNames) {
				nextNames = append(nextNames, ct.CheckNames[k])
			}
			if k < len(ct.CheckConstraints) {
				nextExprs = append(nextExprs, ct.CheckConstraints[k])
			}
		}
		ct.CheckSQLs = nextSQLs
		if len(ct.CheckNames) > 0 {
			ct.CheckNames = nextNames
		}
		if len(ct.CheckConstraints) > 0 {
			ct.CheckConstraints = nextExprs
		}
	}
	ct.Columns = append(ct.Columns[:idx], ct.Columns[idx+1:]...)
	return false, nil
}

func alterDDLDeclarationRenameColumn(
	current *Snapshot,
	declarations []ReplicatedTableDeclaration,
	table, text string,
	alt *sqlast.AlterTableStmt,
	ct *sqlast.CreateTableStmt,
	pkPaths []string,
	findCol func(string) int,
) error {
	oldPtr := string(alt.Column.Path.AppendPointer(nil))
	oldCol := strings.TrimPrefix(oldPtr, "/")
	newCol := alt.NewName
	newPtr := "/" + newCol
	if slices.Contains(pkPaths, oldPtr) {
		return sqlast.NewFeatureNotSupportedError(text, alt.Pos,
			fmt.Sprintf("ALTER TABLE cannot rename primary key column %q on a cluster table", oldCol))
	}
	idx := findCol(oldPtr)
	if idx < 0 {
		return fmt.Errorf("%w: %q", query.ErrUndefinedColumn, oldPtr)
	}
	if findCol(newPtr) >= 0 {
		return fmt.Errorf("%w: %q", sqldriver.ErrColumnExists, newPtr)
	}
	if ct.Columns[idx].HasGenerated {
		return sqlast.NewFeatureNotSupportedError(text, alt.Pos,
			fmt.Sprintf("ALTER TABLE RENAME COLUMN on generated column %q is not supported on the cluster endpoint", oldCol))
	}
	for _, index := range current.indexDescriptors() {
		if index.Table == table && slices.Contains(index.Paths, oldPtr) {
			return fmt.Errorf("%w: cannot rename indexed column %q of table %q", sqldriver.ErrDependentObjects, oldCol, table)
		}
	}
	if genCol := sqldriver.ColumnReferencedByGeneratedSQL(ct.Columns, oldPtr); genCol != "" {
		return fmt.Errorf("%w: cannot rename column %q of table %q because generated column %q depends on it", sqldriver.ErrDependentObjects, oldCol, table, genCol)
	}
	if err := checkDDLColumnFKDependency(table, oldCol, oldPtr, "rename", declarations, ct, &ct.Columns[idx]); err != nil {
		return err
	}
	ct.Columns[idx].Path = &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: newCol}}}
	for j := range ct.Columns {
		if strings.TrimSpace(ct.Columns[j].CheckSQL) != "" {
			ct.Columns[j].CheckSQL = sqldriver.RewriteCheckColumnName(ct.Columns[j].CheckSQL, oldCol, newCol)
		}
	}
	for j := range ct.CheckSQLs {
		if strings.TrimSpace(ct.CheckSQLs[j]) != "" {
			ct.CheckSQLs[j] = sqldriver.RewriteCheckColumnName(ct.CheckSQLs[j], oldCol, newCol)
		}
	}
	return nil
}

func alterDDLDeclarationNullability(
	alt *sqlast.AlterTableStmt,
	ct *sqlast.CreateTableStmt,
	pkPaths []string,
	findCol func(string) int,
	setNotNull bool,
) (bool, error) {
	ptr := string(alt.Column.Path.AppendPointer(nil))
	if !setNotNull && slices.Contains(pkPaths, ptr) {
		return false, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", sqldriver.ErrInvalidTableDefinition, ptr)
	}
	idx := findCol(ptr)
	if idx < 0 {
		return false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
	}
	col := &ct.Columns[idx]
	if setNotNull {
		if col.Required && col.Type&sqlast.TypeNull == 0 {
			return true, nil
		}
		col.Required = true
		col.Type &^= sqlast.TypeNull
		return false, nil
	}
	if !col.Required && col.Type&sqlast.TypeNull != 0 {
		return true, nil
	}
	col.Required = false
	col.Type |= sqlast.TypeNull
	return false, nil
}

func alterDDLDeclarationSetType(
	current *Snapshot,
	declarations []ReplicatedTableDeclaration,
	table, text string,
	alt *sqlast.AlterTableStmt,
	ct *sqlast.CreateTableStmt,
	pkPaths []string,
	findCol func(string) int,
) error {
	ptr := string(alt.Column.Path.AppendPointer(nil))
	colName := strings.TrimPrefix(ptr, "/")
	idx := findCol(ptr)
	if idx < 0 {
		return fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
	}
	col := &ct.Columns[idx]
	oldKind := col.Type &^ sqlast.TypeNull
	newKind := alt.Column.Type &^ sqlast.TypeNull
	usingSQL := strings.TrimSpace(alt.UsingSQL)
	if slices.Contains(pkPaths, ptr) && (oldKind != newKind || usingSQL != "") {
		return sqlast.NewFeatureNotSupportedError(text, alt.Pos,
			fmt.Sprintf("ALTER TABLE cannot change data type of primary key column %q on a cluster table", colName))
	}
	if col.HasGenerated {
		return sqlast.NewFeatureNotSupportedError(text, alt.Pos,
			fmt.Sprintf("ALTER TABLE ALTER COLUMN TYPE on generated column %q is not supported on the cluster endpoint", colName))
	}
	if genCol := sqldriver.ColumnReferencedByGeneratedSQL(ct.Columns, ptr); genCol != "" {
		return fmt.Errorf("%w: cannot alter type of column %q of table %q because generated column %q depends on it", sqldriver.ErrDependentObjects, colName, table, genCol)
	}
	if oldKind != newKind || usingSQL != "" {
		// Integers and numbers share the same canonical ordered key.
		// Widening without USING leaves existing entries and routes intact.
		if oldKind != sqlast.TypeInteger || newKind != sqlast.TypeNumber || usingSQL != "" {
			for _, index := range current.indexDescriptors() {
				if index.Table == table && index.Flags&IndexGlobal != 0 && slices.Contains(index.Paths, ptr) {
					return fmt.Errorf("%w: cannot alter type of globally indexed column %q of table %q", sqldriver.ErrDependentObjects, colName, table)
				}
			}
		}
		if err := checkDDLColumnFKDependency(table, colName, ptr, "alter type of", declarations, ct, col); err != nil {
			return err
		}
	}
	if err := sqldriver.ValidateAlterTypeCompatibility(col.Type, alt.Column.Type, usingSQL != ""); err != nil {
		return err
	}
	if (col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone) && newKind != sqlast.TypeInteger {
		return fmt.Errorf("%w: cannot alter type of identity/serial column %q to non-integer type", query.ErrScalarType, colName)
	}
	if col.HasDefault && strings.TrimSpace(col.DefaultSQL) != "" {
		if err := sqldriver.ValidateAlterTypeDefaultCompatibility(col.DefaultSQL, alt.Column.Type); err != nil {
			return err
		}
	}
	nextType := newKind
	if !col.Required {
		nextType |= sqlast.TypeNull
	}
	col.Type = nextType
	col.ExactNumeric = alt.Column.ExactNumeric
	col.SQLType = alt.Column.SQLType
	if col.Serial != sqlast.SerialNone {
		if strings.EqualFold(alt.Column.SQLType, "BIGINT") {
			col.Serial = sqlast.SerialBig
		} else if strings.EqualFold(alt.Column.SQLType, "SMALLINT") {
			col.Serial = sqlast.SerialSmall
		}
	}
	return nil
}

func alterDDLDeclarationSetDefault(alt *sqlast.AlterTableStmt, ct *sqlast.CreateTableStmt, findCol func(string) int) error {
	ptr := string(alt.Column.Path.AppendPointer(nil))
	idx := findCol(ptr)
	if idx < 0 {
		return fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
	}
	if ct.Columns[idx].HasGenerated {
		return fmt.Errorf("%w: column %q is a generated column and cannot have a DEFAULT", sqldriver.ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
	}
	if ct.Columns[idx].Identity != sqlast.IdentityNone || ct.Columns[idx].Serial != sqlast.SerialNone {
		return fmt.Errorf("%w: column %q is an identity column and cannot have a DEFAULT", sqldriver.ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
	}
	defSQL := strings.TrimSpace(alt.Column.DefaultSQL)
	if err := sqldriver.ValidateAlterTypeDefaultCompatibility(defSQL, ct.Columns[idx].Type); err != nil {
		return err
	}
	ct.Columns[idx].HasDefault = true
	ct.Columns[idx].DefaultExpr = alt.Column.DefaultExpr
	ct.Columns[idx].DefaultSQL = defSQL
	return nil
}

func alterDDLDeclarationDropDefault(alt *sqlast.AlterTableStmt, ct *sqlast.CreateTableStmt, findCol func(string) int) error {
	ptr := string(alt.Column.Path.AppendPointer(nil))
	idx := findCol(ptr)
	if idx < 0 {
		return fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
	}
	if ct.Columns[idx].HasGenerated {
		return fmt.Errorf("%w: column %q is a generated column and cannot drop DEFAULT", sqldriver.ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
	}
	if ct.Columns[idx].Identity != sqlast.IdentityNone {
		return fmt.Errorf("%w: column %q is an identity column and cannot drop DEFAULT", sqldriver.ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
	}
	ct.Columns[idx].HasDefault = false
	ct.Columns[idx].DefaultExpr = nil
	ct.Columns[idx].DefaultSQL = ""
	return nil
}

func alterDDLDeclarationDropConstraint(table string, alt *sqlast.AlterTableStmt, ct *sqlast.CreateTableStmt) (bool, error) {
	cname := alt.NewName
	removed := false
	if len(ct.ForeignKeys) > 0 {
		kept := ct.ForeignKeys[:0]
		usedNames := make([]string, 0, len(ct.ForeignKeys))
		for _, fk := range ct.ForeignKeys {
			fkName := effectiveDDLForeignKeyName(table, &fk, usedNames)
			usedNames = append(usedNames, fkName)
			if !removed && fkName == cname {
				removed = true
				continue
			}
			kept = append(kept, fk)
		}
		ct.ForeignKeys = kept
	}
	for j := range ct.Columns {
		col := &ct.Columns[j]
		if col.ForeignKey != nil {
			fkCopy := *col.ForeignKey
			if len(fkCopy.Columns) == 0 && col.Path != nil {
				fkCopy.Columns = []*sqlast.PathExpr{col.Path}
			}
			if effectiveDDLForeignKeyName(table, &fkCopy, nil) == cname {
				col.ForeignKey = nil
				col.References = ""
				removed = true
			}
		} else if col.References != "" && col.Path != nil {
			colName := strings.TrimPrefix(string(col.Path.AppendPointer(nil)), "/")
			if table+"_"+colName+"_fkey" == cname {
				col.References = ""
				removed = true
			}
		}
	}
	if !removed {
		for j := range ct.CheckSQLs {
			if j < len(ct.CheckNames) && ct.CheckNames[j] == cname {
				ct.CheckSQLs = append(ct.CheckSQLs[:j], ct.CheckSQLs[j+1:]...)
				ct.CheckNames = append(ct.CheckNames[:j], ct.CheckNames[j+1:]...)
				if j < len(ct.CheckConstraints) {
					ct.CheckConstraints = append(ct.CheckConstraints[:j], ct.CheckConstraints[j+1:]...)
				}
				removed = true
				break
			}
		}
	}
	if !removed {
		for j := range ct.Columns {
			if ct.Columns[j].CheckSQL != "" && ct.Columns[j].CheckName == cname {
				ct.Columns[j].CheckName = ""
				ct.Columns[j].CheckSQL = ""
				ct.Columns[j].CheckExpr = nil
				removed = true
				break
			}
		}
	}
	if !removed {
		if alt.IfExists {
			return true, nil
		}
		return false, fmt.Errorf("%w: constraint %q of relation %q does not exist", sqldriver.ErrConstraintNotFound, cname, table)
	}
	return false, nil
}

func alterDDLDeclarationRenameConstraint(table string, alt *sqlast.AlterTableStmt, ct *sqlast.CreateTableStmt) error {
	oldName, newName := alt.OldName, alt.NewName
	existing := collectDDLConstraintNames(table, ct)
	if slices.Contains(existing, newName) {
		return fmt.Errorf("%w: constraint %q for relation %q already exists", sqldriver.ErrConstraintExists, newName, table)
	}
	renamed := false
	if len(ct.ForeignKeys) > 0 {
		usedNames := make([]string, 0, len(ct.ForeignKeys))
		for j := range ct.ForeignKeys {
			fkName := effectiveDDLForeignKeyName(table, &ct.ForeignKeys[j], usedNames)
			usedNames = append(usedNames, fkName)
			if !renamed && fkName == oldName {
				beforeFK := ct.ForeignKeys[j]
				ct.ForeignKeys[j].Name = newName
				for k := range ct.Columns {
					col := &ct.Columns[k]
					if col.ForeignKey != nil && tableHasMatchingForeignKey([]sqlast.ForeignKeyDef{beforeFK}, col.Path, col.ForeignKey) {
						col.ForeignKey.Name = newName
					}
				}
				renamed = true
			}
		}
	}
	if !renamed {
		for j := range ct.Columns {
			col := &ct.Columns[j]
			if col.ForeignKey != nil {
				if tableHasMatchingForeignKey(ct.ForeignKeys, col.Path, col.ForeignKey) {
					continue
				}
				fkCopy := *col.ForeignKey
				if len(fkCopy.Columns) == 0 && col.Path != nil {
					fkCopy.Columns = []*sqlast.PathExpr{col.Path}
				}
				if effectiveDDLForeignKeyName(table, &fkCopy, nil) == oldName {
					col.ForeignKey.Name = newName
					renamed = true
					break
				}
			} else if col.References != "" && col.Path != nil {
				colName := strings.TrimPrefix(string(col.Path.AppendPointer(nil)), "/")
				if table+"_"+colName+"_fkey" == oldName {
					col.ForeignKey = &sqlast.ForeignKeyDef{
						Name:     newName,
						Columns:  []*sqlast.PathExpr{col.Path},
						RefTable: col.References,
					}
					renamed = true
					break
				}
			}
		}
	}
	if !renamed {
		for j := range ct.CheckSQLs {
			if j < len(ct.CheckNames) && ct.CheckNames[j] == oldName {
				ct.CheckNames[j] = newName
				renamed = true
				break
			}
		}
	}
	if !renamed {
		for j := range ct.Columns {
			if ct.Columns[j].CheckSQL != "" && ct.Columns[j].CheckName == oldName {
				ct.Columns[j].CheckName = newName
				renamed = true
				break
			}
		}
	}
	if !renamed {
		return fmt.Errorf("%w: constraint %q of relation %q does not exist", sqldriver.ErrConstraintNotFound, oldName, table)
	}
	return nil
}

func collectDDLConstraintNames(table string, ct *sqlast.CreateTableStmt) []string {
	if ct == nil {
		return nil
	}
	var names []string
	usedFK := make([]string, 0, len(ct.ForeignKeys))
	for i := range ct.ForeignKeys {
		fkName := effectiveDDLForeignKeyName(table, &ct.ForeignKeys[i], usedFK)
		usedFK = append(usedFK, fkName)
		names = append(names, fkName)
	}
	for i := range ct.Columns {
		col := &ct.Columns[i]
		if col.CheckSQL != "" && col.CheckName != "" {
			names = append(names, col.CheckName)
		}
		if col.ForeignKey != nil {
			if tableHasMatchingForeignKey(ct.ForeignKeys, col.Path, col.ForeignKey) {
				continue
			}
			fkCopy := *col.ForeignKey
			if len(fkCopy.Columns) == 0 && col.Path != nil {
				fkCopy.Columns = []*sqlast.PathExpr{col.Path}
			}
			names = append(names, effectiveDDLForeignKeyName(table, &fkCopy, usedFK))
		} else if col.References != "" && col.Path != nil {
			if tableHasMatchingForeignKey(ct.ForeignKeys, col.Path, &sqlast.ForeignKeyDef{RefTable: col.References}) {
				continue
			}
			colName := strings.TrimPrefix(string(col.Path.AppendPointer(nil)), "/")
			names = append(names, table+"_"+colName+"_fkey")
		}
	}
	for i := range ct.CheckSQLs {
		if i < len(ct.CheckNames) && ct.CheckNames[i] != "" {
			names = append(names, ct.CheckNames[i])
		}
	}
	return names
}

// RenderReplicatedCreateTable renders a canonical single-statement CREATE TABLE
// declaration for cluster catalog and shard provisioning, omitting inline UNIQUE
// clauses (which are lowered to global unique index relations).
func RenderReplicatedCreateTable(table *sqlast.CreateTableStmt) string {
	return renderReplicatedCreateTable(table)
}

func renderReplicatedCreateTable(table *sqlast.CreateTableStmt) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	appendDDLIdentifier(&b, table.Table)
	b.WriteString(" (")
	for i, column := range table.Columns {
		if i != 0 {
			b.WriteString(", ")
		}
		appendDDLPath(&b, column.Path)
		b.WriteByte(' ')
		// Cluster SERIAL and IDENTITY integers are bigint
		// (sqlast.ClusterColumnSQLType).
		if column.Serial != sqlast.SerialNone {
			b.WriteString("BIGSERIAL")
		} else if sqlType := sqlast.ClusterColumnSQLType(&column); sqlType != "" {
			b.WriteString(sqlType)
		} else if column.Type|sqlast.TypeNull == sqlast.TypeAny {
			b.WriteString("ANY")
		} else if column.ExactNumeric && column.Type&^sqlast.TypeNull == sqlast.TypeNumber {
			b.WriteString("NUMERIC")
		} else {
			b.WriteString((column.Type &^ sqlast.TypeNull).String())
		}
		if column.Required && column.Serial == sqlast.SerialNone {
			b.WriteString(" NOT NULL")
		}
		if column.Identity == sqlast.IdentityAlways {
			b.WriteString(" GENERATED ALWAYS AS IDENTITY")
		} else if column.Identity == sqlast.IdentityByDefault {
			b.WriteString(" GENERATED BY DEFAULT AS IDENTITY")
		}
		if column.HasDefault && strings.TrimSpace(column.DefaultSQL) != "" {
			b.WriteString(" DEFAULT ")
			b.WriteString(strings.TrimSpace(column.DefaultSQL))
		}
		if column.HasGenerated && strings.TrimSpace(column.GeneratedSQL) != "" {
			b.WriteString(" GENERATED ALWAYS AS (")
			b.WriteString(strings.TrimSpace(column.GeneratedSQL))
			b.WriteString(") STORED")
		}
		if strings.TrimSpace(column.CheckSQL) != "" {
			if column.CheckName != "" {
				b.WriteString(" CONSTRAINT ")
				appendDDLIdentifier(&b, column.CheckName)
			}
			b.WriteString(" CHECK (")
			b.WriteString(strings.TrimSpace(column.CheckSQL))
			b.WriteByte(')')
		}
		if column.ForeignKey != nil {
			if !tableHasMatchingForeignKey(table.ForeignKeys, column.Path, column.ForeignKey) {
				if column.ForeignKey.Name != "" {
					b.WriteString(" CONSTRAINT ")
					appendDDLIdentifier(&b, column.ForeignKey.Name)
				}
				appendRenderedForeignKeyInline(&b, column.ForeignKey)
			}
		} else if column.References != "" {
			if !tableHasMatchingForeignKey(table.ForeignKeys, column.Path, &sqlast.ForeignKeyDef{RefTable: column.References}) {
				b.WriteString(" REFERENCES ")
				appendDDLIdentifier(&b, column.References)
			}
		}
	}
	if len(table.PrimaryKey) != 0 {
		if len(table.Columns) != 0 {
			b.WriteString(", ")
		}
		b.WriteString("PRIMARY KEY (")
		for i, path := range table.PrimaryKey {
			if i != 0 {
				b.WriteString(", ")
			}
			appendDDLPath(&b, path)
		}
		b.WriteByte(')')
	}
	for i, chkSQL := range table.CheckSQLs {
		if trimmed := strings.TrimSpace(chkSQL); trimmed != "" {
			b.WriteString(", ")
			if i < len(table.CheckNames) && table.CheckNames[i] != "" {
				b.WriteString("CONSTRAINT ")
				appendDDLIdentifier(&b, table.CheckNames[i])
				b.WriteByte(' ')
			}
			b.WriteString("CHECK (")
			b.WriteString(trimmed)
			b.WriteByte(')')
		}
	}
	for i := range table.ForeignKeys {
		fk := &table.ForeignKeys[i]
		b.WriteString(", ")
		if fk.Name != "" {
			b.WriteString("CONSTRAINT ")
			appendDDLIdentifier(&b, fk.Name)
			b.WriteByte(' ')
		}
		b.WriteString("FOREIGN KEY (")
		for j, p := range fk.Columns {
			if j != 0 {
				b.WriteString(", ")
			}
			appendDDLPath(&b, p)
		}
		b.WriteString(")")
		appendRenderedForeignKeyInline(&b, fk)
	}
	b.WriteByte(')')
	if strings.EqualFold(table.AccessMethod, "columnar") {
		b.WriteString(" USING columnar")
	}
	if table.PartitionBy != nil && table.PartitionBy.Column != nil {
		b.WriteString(" PARTITION BY ")
		b.WriteString(table.PartitionBy.Strategy)
		b.WriteString(" (")
		appendDDLPath(&b, table.PartitionBy.Column)
		b.WriteByte(')')
	}
	if len(table.StorageOptions) > 0 {
		b.WriteString(" WITH (")
		for i, opt := range table.StorageOptions {
			if i != 0 {
				b.WriteString(", ")
			}
			b.WriteString(opt.Name)
			b.WriteString(" = '")
			b.WriteString(strings.ReplaceAll(opt.Value, "'", "''"))
			b.WriteByte('\'')
		}
		b.WriteByte(')')
	}
	return b.String()
}

func appendRenderedForeignKeyInline(b *strings.Builder, fk *sqlast.ForeignKeyDef) {
	b.WriteString(" REFERENCES ")
	appendDDLIdentifier(b, fk.RefTable)
	if len(fk.RefColumns) != 0 {
		b.WriteString(" (")
		for i, p := range fk.RefColumns {
			if i != 0 {
				b.WriteString(", ")
			}
			appendDDLPath(b, p)
		}
		b.WriteByte(')')
	}
	if fk.OnDelete != sqlast.ReferentialNoAction {
		b.WriteString(" ON DELETE ")
		b.WriteString(fk.OnDelete.String())
	}
	if fk.OnUpdate != sqlast.ReferentialNoAction {
		b.WriteString(" ON UPDATE ")
		b.WriteString(fk.OnUpdate.String())
	}
}

func effectiveDDLForeignKeyName(table string, fk *sqlast.ForeignKeyDef, existing []string) string {
	if fk == nil {
		return ""
	}
	if fk.Name != "" {
		return fk.Name
	}
	parts := make([]string, 0, len(fk.Columns))
	for _, p := range fk.Columns {
		if p != nil {
			parts = append(parts, strings.TrimPrefix(string(p.AppendPointer(nil)), "/"))
		}
	}
	base := fmt.Sprintf("%s_%s_fkey", table, strings.Join(parts, "_"))
	if !slices.Contains(existing, base) {
		return base
	}
	for suffix := 1; ; suffix++ {
		candidate := fmt.Sprintf("%s_%d", base, suffix)
		if !slices.Contains(existing, candidate) {
			return candidate
		}
	}
}

func tableHasMatchingForeignKey(tableFKs []sqlast.ForeignKeyDef, colPath *sqlast.PathExpr, inlineFK *sqlast.ForeignKeyDef) bool {
	if colPath == nil || inlineFK == nil {
		return false
	}
	colPtr := string(colPath.AppendPointer(nil))
	for i := range tableFKs {
		fk := &tableFKs[i]
		if len(fk.Columns) != 1 || fk.Columns[0] == nil || string(fk.Columns[0].AppendPointer(nil)) != colPtr {
			continue
		}
		if fk.Name != inlineFK.Name || fk.RefTable != inlineFK.RefTable ||
			fk.OnDelete != inlineFK.OnDelete || fk.OnUpdate != inlineFK.OnUpdate ||
			len(fk.RefColumns) != len(inlineFK.RefColumns) {
			continue
		}
		match := true
		for j := range fk.RefColumns {
			if fk.RefColumns[j] == nil || inlineFK.RefColumns[j] == nil ||
				string(fk.RefColumns[j].AppendPointer(nil)) != string(inlineFK.RefColumns[j].AppendPointer(nil)) {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func appendDDLIdentifier(b *strings.Builder, identifier string) {
	b.WriteByte('"')
	if strings.IndexByte(identifier, '"') < 0 {
		b.WriteString(identifier)
	} else {
		b.WriteString(strings.ReplaceAll(identifier, "\"", "\"\""))
	}
	b.WriteByte('"')
}

func appendDDLPath(b *strings.Builder, path *sqlast.PathExpr) {
	for i, segment := range path.Segments {
		if segment.IsIndex {
			fmt.Fprintf(b, "[%d]", segment.Index)
			continue
		}
		if i != 0 {
			b.WriteByte('.')
		}
		appendDDLIdentifier(b, segment.Key)
	}
}
