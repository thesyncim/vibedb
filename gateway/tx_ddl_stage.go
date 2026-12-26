package gateway

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// execTransactionalDDL validates and stages a DDL statement inside an explicit
// cluster transaction. Validation failures leave s.txDDL untouched and transition
// the session to SessionFailedTransaction (SQLSTATE 25P02 for subsequent commands).
func (s *postgresSession) execTransactionalDDL(
	ctx context.Context,
	p *postgresDDLStatement,
) (driver.Result, error) {
	if s.txReadOnly {
		s.MarkFailed()
		return driver.Result{}, driver.ErrReadOnlyTransaction
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, p.text); err != nil {
		s.MarkFailed()
		return driver.Result{}, err
	}
	if err := ValidateClusterDDL(p.text, &parsed); err != nil {
		s.MarkFailed()
		return driver.Result{}, err
	}
	if err := rejectReplicatedUniqueIndex(p.text, &parsed); err != nil {
		s.MarkFailed()
		return driver.Result{}, err
	}

	// Clone or lazily initialize shadow state on a candidate copy so ANY
	// validation failure leaves s.txDDL 100% unmodified!
	var work *sessionDDLState
	if s.txDDL == nil {
		work = s.ensureTxDDLState().clone()
		// ensureTxDDLState attached an empty snapshot; reset s.txDDL if validation fails.
		s.txDDL = nil
	} else {
		work = s.txDDL.clone()
	}

	if len(work.ops) >= maxClusterTxDDLStatements {
		s.MarkFailed()
		return driver.Result{}, fmt.Errorf("%w: transaction exceeds %d staged DDL statements", driver.ErrTransactionTooLarge, maxClusterTxDDLStatements)
	}

	res, err := s.applyStagedDDLToWork(ctx, work, p.text, &parsed)
	if err == nil {
		err = s.followTableDDL(ctx, work, &parsed)
	}
	if err != nil {
		s.MarkFailed()
		return driver.Result{}, err
	}
	work.epoch++
	s.txDDL = work
	return res, nil
}

func (s *postgresSession) applyStagedDDLToWork(
	ctx context.Context,
	work *sessionDDLState,
	text string,
	parsed *sqlast.Statement,
) (driver.Result, error) {
	switch parsed.Kind {
	case sqlast.KindCreateTable:
		return s.stageClusterCreateTable(ctx, work, text, parsed.CreateTable)
	case sqlast.KindDropTable:
		return s.stageClusterDropTable(work, text, parsed.DropTable)
	case sqlast.KindAlterTable:
		return s.stageClusterAlterTable(work, text, parsed.AlterTable)
	case sqlast.KindCreateIndex:
		return s.stageClusterCreateIndex(work, text, parsed.CreateIndex)
	case sqlast.KindDropIndex:
		return s.stageClusterDropIndex(work, text, parsed.DropIndex)
	case sqlast.KindTruncate:
		return s.stageClusterTruncate(work, text, parsed.Truncate)
	case sqlast.KindCreateView:
		return s.stageClusterCreateView(work, text, parsed.CreateView)
	case sqlast.KindDropView:
		return s.stageClusterDropView(work, parsed.DropView)
	case sqlast.KindCreateSequence, sqlast.KindAlterSequence, sqlast.KindDropSequence:
		if err := s.executeSequenceDDL(ctx, work, parsed); err != nil {
			return driver.Result{}, err
		}
		work.ops = append(work.ops, stagedClusterDDL{kind: parsed.Kind, sql: strings.Clone(text)})
		return driver.Result{}, nil
	default:
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, 0, "statement is not supported inside a cluster DDL transaction")
	}
}

func (s *postgresSession) stageClusterCreateTable(
	ctx context.Context,
	work *sessionDDLState,
	text string,
	ct *sqlast.CreateTableStmt,
) (driver.Result, error) {
	if ct == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	if ct.AsQuery != nil {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, 0, "CREATE TABLE AS SELECT inside a transaction is not yet supported on the cluster endpoint")
	}
	name := ct.Table
	if err := driver.ValidateReplicatedUserTableName(name); err != nil {
		return driver.Result{}, err
	}
	if _, exists := work.shadowTable(name); exists {
		if ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	if _, exists := work.shadowView(name); exists {
		if ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	if s.sequenceExists(work, name) {
		if ct.IfNotExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	// Validate FKs against the shadow catalog (including tables created earlier in this tx).
	if err := validateShadowCreateTableForeignKeys(work, ct); err != nil {
		return driver.Result{}, err
	}
	e := work.ensureTableEntry(name)
	if e.flags&ddlTblBaseRecorded == 0 {
		e.flags |= ddlTblBaseRecorded
	}
	canonicalCT := *ct
	canonicalCT.IfNotExists = false
	info, constraints, uniqueConstraints, err := buildShadowTableInfoAndConstraints(text, &canonicalCT)
	if err != nil {
		return driver.Result{}, err
	}
	canonicalSQL := renderReplicatedCreateTable(&canonicalCT)
	e.shadowInfo = info
	e.shadowDecl = canonicalSQL
	e.constraints = constraints
	e.indexes = nil
	e.flags &^= ddlTblDropped
	e.flags |= ddlTblShadow | ddlTblCreated
	e.newTable = &ephemeralClusterTable{
		name:              name,
		primaryKeys:       tableInfoPrimaryKeys(info),
		createSQL:         canonicalSQL,
		info:              cloneTableInfo(info),
		constraints:       constraints,
		uniqueConstraints: uniqueConstraints,
	}
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindCreateTable,
		sql:          strings.Clone(text),
		table:        name,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func tableInfoPrimaryKeys(info driver.TableInfo) []string {
	if len(info.PrimaryKeys) > 0 {
		return slices.Clone(info.PrimaryKeys)
	}
	if info.PrimaryKey != "" {
		return []string{info.PrimaryKey}
	}
	return nil
}

func validateShadowCreateTableForeignKeys(work *sessionDDLState, create *sqlast.CreateTableStmt) error {
	if create == nil {
		return nil
	}
	var colSet bytemap.Set
	var ptrBuf [128]byte
	if len(create.Columns) > 0 {
		colSet.Reserve(len(create.Columns))
		for i := range create.Columns {
			if create.Columns[i].Path != nil {
				colSet.Add(create.Columns[i].Path.AppendPointer(ptrBuf[:0]))
			}
		}
	}
	selfUniqueSets := make([][]string, 0, 1+len(create.UniqueConstraints))
	var selfPKPtrs []string
	if len(create.PrimaryKey) > 0 {
		selfPKPtrs = make([]string, 0, len(create.PrimaryKey))
		for _, p := range create.PrimaryKey {
			if p != nil {
				selfPKPtrs = append(selfPKPtrs, string(p.AppendPointer(nil)))
			}
		}
		if len(selfPKPtrs) == len(create.PrimaryKey) {
			selfUniqueSets = append(selfUniqueSets, selfPKPtrs)
		} else {
			selfPKPtrs = nil
		}
	}
	for i := range create.Columns {
		if create.Columns[i].Unique && create.Columns[i].Path != nil {
			selfUniqueSets = append(selfUniqueSets, []string{string(create.Columns[i].Path.AppendPointer(nil))})
		}
	}
	for _, uq := range create.UniqueConstraints {
		ptrs := make([]string, 0, len(uq))
		for _, p := range uq {
			if p != nil {
				ptrs = append(ptrs, string(p.AppendPointer(nil)))
			}
		}
		if len(ptrs) == len(uq) && len(ptrs) > 0 {
			selfUniqueSets = append(selfUniqueSets, ptrs)
		}
	}

	validateOne := func(childPtrs []string, refTable string, refPtrs []string) error {
		if len(childPtrs) < 1 || len(childPtrs) > 4 {
			return fmt.Errorf("%w: foreign key must specify between 1 and 4 columns", driver.ErrInvalidForeignKey)
		}
		if colSet.Len() > 0 {
			for _, cp := range childPtrs {
				if !colSet.Has(appendStringKey(ptrBuf[:0], cp)) {
					return fmt.Errorf("%w: column %q referenced in foreign key constraint does not exist",
						query.ErrUndefinedColumn, unescapePointerColumn(cp))
				}
			}
		}
		if len(refPtrs) > 0 && len(refPtrs) != len(childPtrs) {
			return fmt.Errorf("%w: number of referencing (%d) and referenced (%d) columns do not match",
				driver.ErrInvalidForeignKey, len(childPtrs), len(refPtrs))
		}
		if strings.EqualFold(refTable, create.Table) {
			targetPtrs := refPtrs
			if len(targetPtrs) == 0 {
				if len(selfPKPtrs) == 0 || len(childPtrs) != len(selfPKPtrs) {
					return fmt.Errorf("%w: referenced table %q has no matching primary key", driver.ErrInvalidForeignKey, refTable)
				}
				targetPtrs = selfPKPtrs
			}
			for _, uq := range selfUniqueSets {
				if matchPointerSets(uq, targetPtrs) {
					return nil
				}
			}
			return fmt.Errorf("%w: there is no unique constraint matching given keys for referenced table %q",
				driver.ErrInvalidForeignKey, refTable)
		}
		parentEntry, hasParent := work.tableEntry(refTable)
		if !hasParent || parentEntry.flags&ddlTblShadow == 0 {
			return nil
		}
		parentPKs := tableInfoPrimaryKeys(parentEntry.shadowInfo)
		targetPtrs := refPtrs
		if len(targetPtrs) == 0 {
			if len(parentPKs) == 0 || len(childPtrs) != len(parentPKs) {
				return fmt.Errorf("%w: number of referencing (%d) and referenced (%d) columns do not match for table %q",
					driver.ErrInvalidForeignKey, len(childPtrs), len(parentPKs), refTable)
			}
			targetPtrs = parentPKs
		}
		if len(parentPKs) > 0 && matchPointerSets(parentPKs, targetPtrs) {
			return nil
		}
		for _, idx := range parentEntry.indexes {
			if idx.Unique && matchPointerSets(idx.Paths, targetPtrs) {
				return nil
			}
		}
		if nt := parentEntry.newTable; nt != nil {
			for _, uq := range nt.uniqueConstraints {
				if matchPointerSets(uq, targetPtrs) {
					return nil
				}
			}
		}
		return fmt.Errorf("%w: there is no unique constraint matching given keys for referenced table %q",
			driver.ErrInvalidForeignKey, refTable)
	}

	for _, col := range create.Columns {
		if col.ForeignKey != nil && col.Path != nil {
			refPtrs := make([]string, 0, len(col.ForeignKey.RefColumns))
			for _, p := range col.ForeignKey.RefColumns {
				if p != nil {
					refPtrs = append(refPtrs, string(p.AppendPointer(nil)))
				}
			}
			if err := validateOne([]string{string(col.Path.AppendPointer(nil))}, col.ForeignKey.RefTable, refPtrs); err != nil {
				return err
			}
		}
	}
	for _, fk := range create.ForeignKeys {
		childPtrs := make([]string, 0, len(fk.Columns))
		for _, p := range fk.Columns {
			if p != nil {
				childPtrs = append(childPtrs, string(p.AppendPointer(nil)))
			}
		}
		refPtrs := make([]string, 0, len(fk.RefColumns))
		for _, p := range fk.RefColumns {
			if p != nil {
				refPtrs = append(refPtrs, string(p.AppendPointer(nil)))
			}
		}
		if err := validateOne(childPtrs, fk.RefTable, refPtrs); err != nil {
			return err
		}
	}
	return nil
}

// checkReferencedTable is checkReferencedTable over the transaction's tables.
func (work *sessionDDLState) checkReferencedTable(table string, drop bool) error {
	for i := range work.tableEntries {
		e := &work.tableEntries[i]
		if e.flags&ddlTblShadow == 0 || e.name == table {
			continue
		}
		for _, fk := range e.shadowInfo.ForeignKeys {
			if fk.RefTable == table {
				return &driver.ReferencedTableError{Table: table, Child: e.name, Constraint: fk.Name, Drop: drop}
			}
		}
	}
	return nil
}

func (s *postgresSession) stageClusterDropTable(
	work *sessionDDLState,
	text string,
	drop *sqlast.DropTableStmt,
) (driver.Result, error) {
	if drop == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	name := drop.Table
	if info, isView := work.shadowView(name); isView {
		if info.Materialized {
			return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a table", driver.ErrWrongObjectType, name)
		}
		return driver.Result{}, fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, name)
	}
	tblEntry, exists := work.tableEntry(name)
	if !exists || tblEntry.flags&ddlTblShadow == 0 {
		if drop.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, name)
	}
	if err := work.checkReferencedTable(name, true); err != nil {
		return driver.Result{}, err
	}
	if drop.Cascade {
		deps, mat := work.dependentOrdinaryShadowViews(name)
		if mat != "" {
			return driver.Result{}, fmt.Errorf("%w: table %q is required by materialized view %q; DROP dependent views first", driver.ErrDependentObjects, name, mat)
		}
		if len(deps) != 0 {
			for _, dep := range deps {
				ve := work.ensureViewEntry(dep)
				ve.flags &^= ddlViewShadow | ddlViewCreated
				ve.flags |= ddlViewDropped
				ve.info = driver.ViewInfo{}
			}
			work.viewsTouched = true
		}
	} else if dep, isMat := work.firstDependentShadowView(name); dep != "" {
		kind := "view"
		if isMat {
			kind = "materialized view"
		}
		return driver.Result{}, fmt.Errorf("%w: table %q is required by %s %q; DROP dependent views first", driver.ErrDependentObjects, name, kind, dep)
	}
	tblEntry.flags &^= ddlTblShadow | ddlTblCreated | ddlTblAltered | ddlTblTruncated
	tblEntry.flags |= ddlTblDropped
	tblEntry.shadowInfo = driver.TableInfo{}
	tblEntry.shadowDecl = ""
	tblEntry.constraints = nil
	tblEntry.indexes = nil
	tblEntry.newTable = nil
	tblEntry.alteredOverlay = nil
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindDropTable,
		sql:          strings.Clone(text),
		table:        name,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterAlterTable(
	work *sessionDDLState,
	text string,
	alt *sqlast.AlterTableStmt,
) (driver.Result, error) {
	if alt == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	table := alt.Table
	if info, isView := work.shadowView(table); isView {
		if info.Materialized {
			return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a table", driver.ErrWrongObjectType, table)
		}
		return driver.Result{}, fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, table)
	}
	tblEntry, exists := work.tableEntry(table)
	if !exists || tblEntry.flags&ddlTblShadow == 0 {
		if alt.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
	}
	tblInfo := tblEntry.shadowInfo
	if len(tblInfo.Triggers) != 0 {
		return driver.Result{}, errClusterTriggerDependency
	}

	// Build a parsed CREATE TABLE AST from shadowDecl (synthesizing one if
	// an existing test fixture table had no explicit CreateTable declaration).
	declSQL := tblEntry.shadowDecl
	if declSQL == "" {
		declSQL = synthesizeCreateTableSQLFromInfo(tblInfo)
	}
	var p sqlast.Parser
	var createdStmt sqlast.Statement
	if err := p.ParseStatement(&createdStmt, declSQL); err != nil || createdStmt.CreateTable == nil {
		return driver.Result{}, fmt.Errorf("gateway: parse shadow declaration for %q: %w", table, err)
	}
	ct := createdStmt.CreateTable
	pkPaths := tableInfoPrimaryKeys(tblInfo)
	if len(pkPaths) == 0 && len(ct.PrimaryKey) > 0 {
		for _, p := range ct.PrimaryKey {
			if p != nil {
				pkPaths = append(pkPaths, string(p.AppendPointer(nil)))
			}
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

	switch alt.Action {
	case sqlast.AlterAddColumn:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		if findCol(ptr) >= 0 {
			if alt.IfNotExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrColumnExists, alt.Column.Path.Spec())
		}
		ct.Columns = append(ct.Columns, alt.Column)

	case sqlast.AlterDropColumn:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		colName := strings.TrimPrefix(ptr, "/")
		if slices.Contains(pkPaths, ptr) {
			return driver.Result{}, fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", driver.ErrDependentObjects, ptr)
		}
		idx := findCol(ptr)
		if idx < 0 {
			if alt.IfExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		for _, index := range tblEntry.indexes {
			if slices.Contains(index.Paths, ptr) {
				return driver.Result{}, fmt.Errorf("%w: cannot drop indexed column %q of table %q", driver.ErrDependentObjects, colName, table)
			}
		}
		if genCol := driver.ColumnReferencedByGeneratedSQL(ct.Columns, ptr); genCol != "" {
			return driver.Result{}, fmt.Errorf("%w: cannot drop column %q of table %q because generated column %q depends on it", driver.ErrDependentObjects, colName, table, genCol)
		}
		ct.Columns = append(ct.Columns[:idx], ct.Columns[idx+1:]...)

	case sqlast.AlterSetNotNull:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		idx := findCol(ptr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		ct.Columns[idx].Required = true
		ct.Columns[idx].Type &^= sqlast.TypeNull

	case sqlast.AlterDropNotNull:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		if slices.Contains(pkPaths, ptr) {
			return driver.Result{}, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", driver.ErrInvalidTableDefinition, ptr)
		}
		idx := findCol(ptr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		ct.Columns[idx].Required = false
		ct.Columns[idx].Type |= sqlast.TypeNull

	case sqlast.AlterSetType:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		colName := strings.TrimPrefix(ptr, "/")
		idx := findCol(ptr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		col := &ct.Columns[idx]
		oldKind := col.Type &^ sqlast.TypeNull
		newKind := alt.Column.Type &^ sqlast.TypeNull
		usingSQL := strings.TrimSpace(alt.UsingSQL)
		if slices.Contains(pkPaths, ptr) && (oldKind != newKind || usingSQL != "") {
			return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, alt.Pos,
				fmt.Sprintf("ALTER TABLE cannot change data type of primary key column %q on a cluster table", colName))
		}
		if err := driver.ValidateAlterTypeCompatibility(col.Type, alt.Column.Type, usingSQL != ""); err != nil {
			return driver.Result{}, err
		}
		nextType := newKind
		if !col.Required {
			nextType |= sqlast.TypeNull
		}
		col.Type = nextType
		col.ExactNumeric = alt.Column.ExactNumeric
		col.SQLType = alt.Column.SQLType

	case sqlast.AlterSetDefault:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		idx := findCol(ptr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		defSQL := strings.TrimSpace(alt.Column.DefaultSQL)
		if err := driver.ValidateAlterTypeDefaultCompatibility(defSQL, ct.Columns[idx].Type); err != nil {
			return driver.Result{}, err
		}
		ct.Columns[idx].HasDefault = true
		ct.Columns[idx].DefaultExpr = alt.Column.DefaultExpr
		ct.Columns[idx].DefaultSQL = defSQL

	case sqlast.AlterDropDefault:
		ptr := string(alt.Column.Path.AppendPointer(nil))
		idx := findCol(ptr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
		}
		ct.Columns[idx].HasDefault = false
		ct.Columns[idx].DefaultExpr = nil
		ct.Columns[idx].DefaultSQL = ""

	case sqlast.AlterAddConstraint:
		chkSQL := strings.TrimSpace(alt.Column.CheckSQL)
		if chkSQL == "" {
			return driver.Result{}, ErrSchemaRollout
		}
		if alt.NewName != "" && slices.Contains(collectDDLConstraintNames(table, ct), alt.NewName) {
			return driver.Result{}, fmt.Errorf("%w: constraint %q for relation %q already exists", driver.ErrConstraintExists, alt.NewName, table)
		}
		for len(ct.CheckNames) < len(ct.CheckSQLs) {
			ct.CheckNames = append(ct.CheckNames, "")
		}
		ct.CheckConstraints = append(ct.CheckConstraints, alt.Column.CheckExpr)
		ct.CheckSQLs = append(ct.CheckSQLs, chkSQL)
		ct.CheckNames = append(ct.CheckNames, alt.NewName)

	case sqlast.AlterDropConstraint:
		cname := alt.NewName
		removed := false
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
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: constraint %q of relation %q does not exist", driver.ErrConstraintNotFound, cname, table)
		}

	case sqlast.AlterRenameConstraint:
		oldName, newName := alt.OldName, alt.NewName
		existing := collectDDLConstraintNames(table, ct)
		if slices.Contains(existing, newName) {
			return driver.Result{}, fmt.Errorf("%w: constraint %q for relation %q already exists", driver.ErrConstraintExists, newName, table)
		}
		renamed := false
		for j := range ct.CheckNames {
			if ct.CheckNames[j] == oldName {
				ct.CheckNames[j] = newName
				renamed = true
				break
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
			return driver.Result{}, fmt.Errorf("%w: constraint %q of relation %q does not exist", driver.ErrConstraintNotFound, oldName, table)
		}

	case sqlast.AlterRenameColumn:
		oldPtr := string(alt.Column.Path.AppendPointer(nil))
		oldCol := strings.TrimPrefix(oldPtr, "/")
		newCol := alt.NewName
		newPtr := "/" + newCol
		if slices.Contains(pkPaths, oldPtr) {
			return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, alt.Pos,
				fmt.Sprintf("ALTER TABLE cannot rename primary key column %q on a cluster table", oldCol))
		}
		idx := findCol(oldPtr)
		if idx < 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, oldPtr)
		}
		if findCol(newPtr) >= 0 {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrColumnExists, newPtr)
		}
		for _, index := range tblEntry.indexes {
			if slices.Contains(index.Paths, oldPtr) {
				return driver.Result{}, fmt.Errorf("%w: cannot rename indexed column %q of table %q", driver.ErrDependentObjects, oldCol, table)
			}
		}
		ct.Columns[idx].Path = &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: newCol}}}

	case sqlast.AlterRenameTable:
		newName := alt.NewName
		if err := driver.ValidateReplicatedUserTableName(newName); err != nil {
			return driver.Result{}, err
		}
		if newName == table || work.hasRelation(newName) {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, newName)
		}
		if s.sequenceExists(work, newName) {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, newName)
		}
		ct.Table = newName
		info, constraints, uqs, err := buildShadowTableInfoAndConstraints(text, ct)
		if err != nil {
			return driver.Result{}, err
		}
		oldEntry := work.ensureTableEntry(table)
		oldIdx := oldEntry.indexes
		oldFlags := oldEntry.flags
		oldRenamed := oldEntry.renamedFrom
		oldNT := oldEntry.newTable
		oldOV := oldEntry.alteredOverlay
		info.Indexes = slices.Clone(oldIdx)
		oldEntry.flags &^= ddlTblShadow | ddlTblCreated | ddlTblAltered | ddlTblTruncated
		oldEntry.flags |= ddlTblDropped
		oldEntry.shadowInfo = driver.TableInfo{}
		oldEntry.shadowDecl = ""
		oldEntry.constraints = nil
		oldEntry.indexes = nil
		oldEntry.renamedFrom = ""
		oldEntry.newTable = nil
		oldEntry.alteredOverlay = nil

		newEntry := work.ensureTableEntry(newName)
		newEntry.shadowInfo = info
		newEntry.shadowDecl = renderReplicatedCreateTable(ct)
		newEntry.constraints = constraints
		newEntry.indexes = oldIdx
		newEntry.flags &^= ddlTblDropped
		newEntry.flags |= ddlTblShadow
		if oldFlags&ddlTblCreated != 0 {
			newEntry.flags |= ddlTblCreated
			if oldNT != nil {
				oldNT.name = newName
				oldNT.info = cloneTableInfo(info)
				oldNT.constraints = constraints
				oldNT.uniqueConstraints = uqs
				newEntry.newTable = oldNT
			}
		} else {
			orig := table
			if oldRenamed != "" {
				orig = oldRenamed
			}
			newEntry.renamedFrom = orig
			newEntry.flags |= ddlTblAltered
			if oldOV != nil {
				oldOV.name = newName
				newEntry.alteredOverlay = oldOV
			}
		}
		work.ops = append(work.ops, stagedClusterDDL{
			kind:         sqlast.KindAlterTable,
			sql:          strings.Clone(text),
			table:        newName,
			isCatalogDDL: true,
		})
		return driver.Result{}, nil

	default:
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, 0, "unsupported ALTER TABLE action in transaction")
	}

	info, constraints, uqs, err := buildShadowTableInfoAndConstraints(text, ct)
	if err != nil {
		return driver.Result{}, err
	}
	info.Indexes = slices.Clone(tblEntry.indexes)

	// If table was created inside this tx, validate existing ephemeral rows against new constraints.
	if nt := tblEntry.newTable; nt != nil {
		backfillDefault := alt.Action == sqlast.AlterAddColumn && alt.Column.HasDefault && constraints.HasDefaults()
		for _, idx := range nt.order {
			doc := nt.docAtEntry(idx)
			if backfillDefault {
				updated, err := constraints.ApplyDefaultsWithIdentity(doc, defaultClusterEphemeralDocBytes, sqlast.InsertOverridingNone, driver.ExprEnv{Clock: s.clock.current})
				if err != nil {
					return driver.Result{}, err
				}
				doc = updated
				nt.setDocAtEntry(idx, doc)
			}
			if constraints.HasSchema() {
				if err := constraints.ValidateSchema(doc, defaultClusterEphemeralDocBytes); err != nil {
					return driver.Result{}, err
				}
			}
			if constraints.HasChecks() {
				if err := constraints.ValidateCheck(doc, s.clock.current); err != nil {
					return driver.Result{}, err
				}
			}
		}
		nt.createSQL = renderReplicatedCreateTable(ct)
		nt.info = cloneTableInfo(info)
		nt.constraints = constraints
		nt.uniqueConstraints = uqs
	} else {
		tblEntry.flags |= ddlTblAltered
	}

	tblEntry.shadowInfo = info
	tblEntry.shadowDecl = renderReplicatedCreateTable(ct)
	tblEntry.constraints = constraints
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindAlterTable,
		sql:          strings.Clone(text),
		table:        table,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func synthesizeCreateTableSQLFromInfo(info driver.TableInfo) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	b.WriteString(quoteSQLIdentifier(info.Name))
	b.WriteString(" (")
	pkPaths := tableInfoPrimaryKeys(info)
	if len(info.Columns) == 0 {
		if len(pkPaths) == 0 {
			pkPaths = []string{"/id"}
		}
		for i, p := range pkPaths {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(quoteSQLIdentifier(strings.TrimPrefix(p, "/")))
			b.WriteString(" TEXT")
			if len(pkPaths) == 1 {
				b.WriteString(" PRIMARY KEY")
			} else {
				b.WriteString(" NOT NULL")
			}
		}
		if len(pkPaths) > 1 {
			b.WriteString(", PRIMARY KEY (")
			for i, p := range pkPaths {
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteString(quoteSQLIdentifier(strings.TrimPrefix(p, "/")))
			}
			b.WriteByte(')')
		}
	} else {
		for i, col := range info.Columns {
			if i > 0 {
				b.WriteString(", ")
			}
			colName := strings.TrimPrefix(col.Path, "/")
			b.WriteString(quoteSQLIdentifier(colName))
			b.WriteByte(' ')
			b.WriteString(columnSQLTypeFromInfo(col))
			if len(pkPaths) == 1 && col.Path == pkPaths[0] {
				b.WriteString(" PRIMARY KEY")
			} else if col.Required || slices.Contains(pkPaths, col.Path) {
				b.WriteString(" NOT NULL")
			}
		}
		if len(pkPaths) > 1 {
			b.WriteString(", PRIMARY KEY (")
			for i, p := range pkPaths {
				if i > 0 {
					b.WriteString(", ")
				}
				b.WriteString(quoteSQLIdentifier(strings.TrimPrefix(p, "/")))
			}
			b.WriteByte(')')
		}
	}
	b.WriteByte(')')
	return b.String()
}

func columnSQLTypeFromInfo(col driver.ColumnInfo) string {
	if col.SQLType != "" {
		return col.SQLType
	}
	nonNull := col.Types &^ sqlast.TypeNull
	switch nonNull {
	case sqlast.TypeInteger:
		return "INTEGER"
	case sqlast.TypeNumber, sqlast.TypeNumber | sqlast.TypeInteger:
		return "DOUBLE PRECISION"
	case sqlast.TypeBool:
		return "BOOLEAN"
	case sqlast.TypeString:
		return "TEXT"
	default:
		return "JSONB"
	}
}

func (s *postgresSession) stageClusterCreateIndex(
	work *sessionDDLState,
	text string,
	ci *sqlast.CreateIndexStmt,
) (driver.Result, error) {
	if ci == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	table := ci.Table
	if info, isView := work.shadowView(table); isView && !info.Materialized {
		return driver.Result{}, fmt.Errorf("%w: cannot create index on view %q", driver.ErrWrongObjectType, table)
	}
	tblEntry, exists := work.tableEntry(table)
	if !exists || tblEntry.flags&ddlTblShadow == 0 {
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, table)
	}
	for _, existing := range tblEntry.indexes {
		if existing.Name == ci.Name {
			if ci.IfNotExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrIndexExists, ci.Name)
		}
	}
	paths := make([]string, len(ci.Paths))
	for i, p := range ci.Paths {
		if p != nil {
			paths[i] = string(p.AppendPointer(nil))
		}
	}
	// If UNIQUE index on newly created ephemeral table, verify existing ephemeral rows don't violate it!
	if ci.Unique {
		if nt := tblEntry.newTable; nt != nil {
			if err := nt.checkUniqueConstraint(ci.Name, paths); err != nil {
				return driver.Result{}, err
			}
			nt.uniqueConstraints = append(nt.uniqueConstraints, slices.Clone(paths))
		}
	}
	idxInfo := driver.IndexInfo{
		Name:   ci.Name,
		Unique: ci.Unique,
		Paths:  paths,
	}
	tblEntry.indexes = append(tblEntry.indexes, idxInfo)
	tblEntry.shadowInfo.Indexes = slices.Clone(tblEntry.indexes)
	if tblEntry.flags&ddlTblCreated == 0 {
		tblEntry.flags |= ddlTblAltered
	}
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindCreateIndex,
		sql:          strings.Clone(text),
		table:        table,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterDropIndex(
	work *sessionDDLState,
	text string,
	di *sqlast.DropIndexStmt,
) (driver.Result, error) {
	if di == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	var targetEntry *ddlTableEntry
	found := false
	if di.HasTable {
		if info, isView := work.shadowView(di.Table); isView && !info.Materialized {
			return driver.Result{}, fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, di.Table)
		}
		e, exists := work.tableEntry(di.Table)
		if !exists || e.flags&ddlTblShadow == 0 {
			if di.IfExists {
				return driver.Result{}, nil
			}
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, di.Table)
		}
		targetEntry = e
		for _, idx := range e.indexes {
			if idx.Name == di.Name {
				found = true
				break
			}
		}
	} else {
		for i := range work.tableEntries {
			e := &work.tableEntries[i]
			if e.flags&ddlTblShadow == 0 {
				continue
			}
			for _, idx := range e.indexes {
				if idx.Name == di.Name {
					if found {
						return driver.Result{}, fmt.Errorf("%w: %q exists on multiple tables; specify ON table", driver.ErrIndexAmbiguous, di.Name)
					}
					found = true
					targetEntry = e
				}
			}
		}
	}
	if !found {
		if di.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrIndexNotFound, di.Name)
	}
	nextIdxs := make([]driver.IndexInfo, 0, len(targetEntry.indexes)-1)
	for _, idx := range targetEntry.indexes {
		if idx.Name != di.Name {
			nextIdxs = append(nextIdxs, idx)
		}
	}
	targetEntry.indexes = nextIdxs
	targetEntry.shadowInfo.Indexes = slices.Clone(nextIdxs)
	if targetEntry.flags&ddlTblCreated == 0 {
		targetEntry.flags |= ddlTblAltered
	}
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindDropIndex,
		sql:          strings.Clone(text),
		table:        targetEntry.name,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterTruncate(
	work *sessionDDLState,
	text string,
	tr *sqlast.TruncateStmt,
) (driver.Result, error) {
	if tr == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	tables := tr.Tables
	if len(tables) == 0 && tr.Table != "" {
		tables = []string{tr.Table}
	}
	if err := checkSingleTruncateTarget(text, tr); err != nil {
		return driver.Result{}, err
	}
	for _, tbl := range tables {
		if info, isView := work.shadowView(tbl); isView {
			if info.Materialized {
				return driver.Result{}, fmt.Errorf("%w: cannot TRUNCATE materialized view %q", driver.ErrWrongObjectType, tbl)
			}
			return driver.Result{}, fmt.Errorf("%w: cannot TRUNCATE view %q", driver.ErrWrongObjectType, tbl)
		}
		if _, exists := work.shadowTable(tbl); !exists {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableNotFound, tbl)
		}
		if err := work.checkReferencedTable(tbl, false); err != nil {
			return driver.Result{}, err
		}
	}
	for _, tbl := range tables {
		e := work.ensureTableEntry(tbl)
		if nt := e.newTable; nt != nil {
			nt.resetRows()
		} else {
			e.flags |= ddlTblTruncated | ddlTblAltered
			e.alteredOverlay = &ephemeralClusterTable{
				name:        tbl,
				primaryKeys: tableInfoPrimaryKeys(e.shadowInfo),
				info:        cloneTableInfo(e.shadowInfo),
				constraints: e.constraints,
				truncated:   true,
			}
		}
	}
	target := ""
	if len(tables) == 1 {
		target = tables[0]
	}
	work.ops = append(work.ops, stagedClusterDDL{
		kind:         sqlast.KindTruncate,
		sql:          strings.Clone(text),
		table:        target,
		isCatalogDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterCreateView(
	work *sessionDDLState,
	text string,
	cv *sqlast.CreateViewStmt,
) (driver.Result, error) {
	if cv == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	if cv.Materialized {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(text, 0, "CREATE MATERIALIZED VIEW inside a cluster transaction is not supported")
	}
	name := cv.Name
	if strings.HasPrefix(name, clusterMatViewBackingPrefix) {
		return driver.Result{}, fmt.Errorf("gateway: view name %q uses reserved internal prefix", name)
	}
	if _, isTbl := work.shadowTable(name); isTbl {
		if cv.OrReplace {
			return driver.Result{}, fmt.Errorf("%w: %q is a table, not a view", driver.ErrWrongObjectType, name)
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrTableExists, name)
	}
	prev, exists := work.shadowView(name)
	if exists {
		if prev.Materialized {
			if cv.OrReplace {
				return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a view", driver.ErrWrongObjectType, name)
			}
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrViewExists, name)
		}
		if cv.IfNotExists {
			return driver.Result{}, nil
		}
		if !cv.OrReplace {
			return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrViewExists, name)
		}
	}
	if cv.QuerySQL == "" {
		return driver.Result{}, ErrMalformedRequest
	}
	newOutputs := selectOutputNames(cv.QuerySQL, cv.Columns)
	if exists && cv.OrReplace && !prev.Materialized {
		if oldOutputs := viewOutputNames(prev); len(oldOutputs) != 0 && len(newOutputs) != 0 {
			if err := driver.CheckViewReplaceColumns(name, oldOutputs, newOutputs); err != nil {
				return driver.Result{}, err
			}
		}
	}
	ve := work.ensureViewEntry(name)
	ve.info = driver.ViewInfo{
		Name:    name,
		Query:   cv.QuerySQL,
		Columns: slices.Clone(cv.Columns),
		Outputs: slices.Clone(newOutputs),
	}
	ve.flags &^= ddlViewDropped
	ve.flags |= ddlViewShadow | ddlViewCreated
	work.viewsTouched = true
	work.ops = append(work.ops, stagedClusterDDL{
		kind:      sqlast.KindCreateView,
		sql:       strings.Clone(text),
		table:     name,
		isViewDDL: true,
	})
	return driver.Result{}, nil
}

func (s *postgresSession) stageClusterDropView(
	work *sessionDDLState,
	dv *sqlast.DropViewStmt,
) (driver.Result, error) {
	if dv == nil {
		return driver.Result{}, ErrMalformedRequest
	}
	if dv.Materialized {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError("", 0, "DROP MATERIALIZED VIEW inside a cluster transaction is not supported")
	}
	name := dv.Name
	ve, veExists := work.viewEntry(name)
	exists := veExists && ve.flags&ddlViewShadow != 0
	if exists && ve.info.Materialized {
		return driver.Result{}, fmt.Errorf("%w: %q is a materialized view, not a view", driver.ErrWrongObjectType, name)
	}
	if !exists {
		if _, isTbl := work.shadowTable(name); isTbl {
			return driver.Result{}, fmt.Errorf("%w: %q is a table, not a view", driver.ErrWrongObjectType, name)
		}
		if dv.IfExists {
			return driver.Result{}, nil
		}
		return driver.Result{}, fmt.Errorf("%w: %q", driver.ErrViewNotFound, name)
	}
	if dep, isMat := work.firstDependentShadowView(name); dep != "" {
		kind := "view"
		if isMat {
			kind = "materialized view"
		}
		return driver.Result{}, fmt.Errorf("%w: view %q is required by %s %q; DROP dependent views first", driver.ErrDependentObjects, name, kind, dep)
	}
	ve.flags &^= ddlViewShadow | ddlViewCreated
	ve.flags |= ddlViewDropped
	ve.info = driver.ViewInfo{}
	work.viewsTouched = true
	work.ops = append(work.ops, stagedClusterDDL{
		kind:      sqlast.KindDropView,
		table:     name,
		isViewDDL: true,
	})
	return driver.Result{}, nil
}
