package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

func postgresDDLKind(kind sqlast.Kind) bool {
	switch kind {
	case sqlast.KindCreateTable, sqlast.KindDropTable, sqlast.KindCreateIndex, sqlast.KindAlterTable,
		sqlast.KindDropIndex, sqlast.KindTruncate, sqlast.KindCreateView, sqlast.KindDropView,
		sqlast.KindRefreshMaterializedView,
		sqlast.KindCreateSequence, sqlast.KindAlterSequence, sqlast.KindDropSequence,
		sqlast.KindCreateExtension, sqlast.KindDropExtension,
		sqlast.KindCreateProcedure, sqlast.KindDropProcedure, sqlast.KindCreateFunction, sqlast.KindDropFunction,
		sqlast.KindCreateTrigger, sqlast.KindDropTrigger,
		sqlast.KindCreatePropertyGraph, sqlast.KindDropPropertyGraph:
		return true
	}
	return false
}

// SealSchemaJob must succeed before a DDL callback starts irreversible work.
// It excludes subsequent job cancellation even when the caller can still
// cancel its context or lose the connection.
func SealSchemaJob(ctx context.Context) error { return dbjob.Seal(ctx) }

// ValidateClusterDDL refuses, by name, every schema statement the cluster
// cannot carry out and then enforce when issued through a gateway's
// PostgreSQL endpoint. Provisioning paths use the same validator with
// driver.ClusterSchemaProvisioning.
func ValidateClusterDDL(text string, statement *sqlast.Statement) error {
	return driver.ValidateClusterSchemaStatement(text, statement, driver.ClusterSchemaOnline)
}

// rejectExistingColumn answers ADD COLUMN of a declared column with 42701
// before the schema rollout, which would otherwise fail it as an internal
// rollout conflict. IF NOT EXISTS stays a no-op handled by the rollout.
func (s *postgresSession) rejectExistingColumn(statement *sqlast.Statement) error {
	if statement == nil || statement.Kind != sqlast.KindAlterTable || statement.AlterTable == nil ||
		statement.AlterTable.Action != sqlast.AlterAddColumn || statement.AlterTable.IfNotExists ||
		statement.AlterTable.Column.Path == nil {
		return nil
	}
	path := string(statement.AlterTable.Column.Path.AppendPointer(nil))
	if s.txDDL != nil {
		info, ok := s.txDDL.shadowTables[statement.AlterTable.Table]
		if !ok {
			return nil
		}
		for _, column := range info.Columns {
			if column.Path == path {
				return fmt.Errorf("%w: %q", driver.ErrColumnExists, statement.AlterTable.Column.Path.Spec())
			}
		}
		return nil
	}
	if s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil
	}
	snapshot := s.backend.Executor.catalog.Current()
	if snapshot == nil {
		return nil
	}
	info, ok := snapshot.declaredTableInfo(statement.AlterTable.Table)
	if !ok {
		return nil
	}
	for _, column := range info.Columns {
		if column.Path == path {
			return fmt.Errorf("%w: %q", driver.ErrColumnExists, statement.AlterTable.Column.Path.Spec())
		}
	}
	return nil
}

type postgresDDLStatement struct {
	postgresWriteStatement
	jobTable string
}

func (s *postgresSession) prepareDDL(text string, parsed *sqlast.Statement) (pgwire.BackendStatement, error) {
	if err := s.requireCapability(serviceauthz.CapabilitySchema); err != nil {
		return nil, err
	}
	if driver.HasInternalReplicatedDDLDirective(text) || referencesPhysicalTrigger(parsed) {
		return nil, sqlast.NewFeatureNotSupportedError(text, 0, "internal schema DDL directives are reserved")
	}
	if err := rejectReplicatedUniqueIndex(text, parsed); err != nil {
		return nil, err
	}
	if err := ValidateClusterDDL(text, parsed); err != nil {
		return nil, err
	}
	if parsed.Kind == sqlast.KindCreateTable && parsed.CreateTable != nil {
		if s.txDDL != nil {
			if err := validateShadowCreateTableForeignKeys(s.txDDL, parsed.CreateTable); err != nil {
				return nil, err
			}
		} else {
			var snap *Snapshot
			if s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
				snap = s.backend.Executor.catalog.Current()
			}
			if err := ValidateClusterCreateTableForeignKeys(snap, parsed.CreateTable); err != nil {
				return nil, err
			}
		}
	}
	if err := s.rejectExistingColumn(parsed); err != nil {
		return nil, err
	}
	if err := s.validateDDLViewObjectType(parsed); err != nil {
		return nil, err
	}
	if err := s.validateDDLPropertyGraphObjectType(parsed); err != nil {
		return nil, err
	}
	isOrdinaryViewDDL := (parsed.Kind == sqlast.KindCreateView && parsed.CreateView != nil && !parsed.CreateView.Materialized) ||
		(parsed.Kind == sqlast.KindDropView && parsed.DropView != nil && !parsed.DropView.Materialized)
	isSequenceDDL := parsed.Kind == sqlast.KindCreateSequence ||
		parsed.Kind == sqlast.KindAlterSequence ||
		parsed.Kind == sqlast.KindDropSequence
	isExtensionDDL := parsed.Kind == sqlast.KindCreateExtension ||
		parsed.Kind == sqlast.KindDropExtension
	isPropertyGraphDDL := parsed.Kind == sqlast.KindCreatePropertyGraph ||
		parsed.Kind == sqlast.KindDropPropertyGraph
	isRoutine := routineDDL(parsed.Kind)
	if isRoutine && s.backend.ProcedureStore == nil {
		return nil, sqlast.NewFeatureNotSupportedError(text, 0, "distributed routine catalog is not configured")
	}
	if !isRoutine && !isOrdinaryViewDDL && !isSequenceDDL && !isExtensionDDL && !(isPropertyGraphDDL && s.backend.propertyGraphCatalog != nil) && s.backend.DDL == nil && s.backend.DDLBatch == nil {
		return nil, sqlast.NewFeatureNotSupportedError(text, 0, "coordinated SQL DDL is not configured for this endpoint")
	}
	table, _ := driver.SchemaJobTarget(parsed)
	if triggerDDL(parsed.Kind) && (s.backend.ProcedureStore == nil || strings.HasPrefix(table, triggerJobPrefix)) {
		return nil, sqlast.NewFeatureNotSupportedError(text, 0, "trigger requires a distributed routine catalog and a user table")
	}
	if isRoutine {
		var err error
		table, err = routineJobTarget(parsed)
		if err != nil {
			return nil, err
		}
	}
	p := &postgresDDLStatement{jobTable: strings.Clone(table), postgresWriteStatement: postgresWriteStatement{
		session: s, text: strings.Clone(text), kind: parsed.Kind,
	}}
	s.statements[p] = struct{}{}
	return p, nil
}

func (p *postgresDDLStatement) Close() error {
	delete(p.session.statements, p)
	return p.postgresWriteStatement.Close()
}

func (p *postgresDDLStatement) Exec(ctx context.Context, args []any) (res driver.Result, resultErr error) {
	s := p.session
	if p.closed || s.state == driver.SessionClosed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.Result{}, driver.ErrTransactionFailed
	}
	if s.state == driver.SessionInTransaction {
		if len(args) != 0 {
			return driver.Result{}, ErrPlanParameters
		}
		if err := ctx.Err(); err != nil {
			return driver.Result{}, err
		}
		if s.flag.Canceled() {
			return driver.Result{}, query.ErrCanceled
		}
		if p.kind == sqlast.KindCreateExtension || p.kind == sqlast.KindDropExtension || p.kind == sqlast.KindCreatePropertyGraph || p.kind == sqlast.KindDropPropertyGraph || routineDDL(p.kind) || triggerDDL(p.kind) {
			if s.txReadOnly || (s.distTx != nil && s.distTx.ReadOnly()) {
				return driver.Result{}, fmt.Errorf("%w: cannot execute %s in a read-only transaction", driver.ErrReadOnlyTransaction, p.kind.String())
			}
			return driver.Result{}, driver.ErrDDLInTransaction
		}
		return s.execTransactionalDDL(ctx, p)
	}
	if s.state != driver.SessionIdle {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(p.text, 0, "distributed schema changes require auto-commit mode")
	}
	if len(args) != 0 {
		return driver.Result{}, ErrPlanParameters
	}
	if err := ctx.Err(); err != nil {
		return driver.Result{}, err
	}
	if s.flag.Canceled() {
		return driver.Result{}, query.ErrCanceled
	}
	ctx, cancel := context.WithCancel(ctx)
	s.cancelMu.Lock()
	s.cancel = cancel
	if s.flag.Canceled() {
		cancel()
	}
	s.cancelMu.Unlock()
	defer func() { s.cancelMu.Lock(); s.cancel = nil; s.cancelMu.Unlock(); cancel() }()
	ctx, err := serviceauthz.WithAuthority(ctx, s.authority)
	if err != nil {
		return driver.Result{}, err
	}
	if routineDDL(p.kind) || triggerDDL(p.kind) || p.kind == sqlast.KindCreatePropertyGraph || p.kind == sqlast.KindDropPropertyGraph {
		if err := s.checkPlanRBAC(ctx, driver.StatementRBACPlan{Superuser: true, Action: p.kind.String()}); err != nil {
			return driver.Result{}, err
		}
	}
	ctx, j, err := s.backend.jobs.Begin(ctx, s.sessionUser, p.jobTable, p.kind.String())
	if err != nil {
		return driver.Result{}, err
	}
	defer func() { resultErr = j.Complete(ctx, resultErr) }()
	switch p.kind {
	case sqlast.KindCreateTrigger, sqlast.KindDropTrigger:
		return driver.Result{}, p.execTrigger(ctx)
	case sqlast.KindCreateProcedure, sqlast.KindDropProcedure, sqlast.KindCreateFunction, sqlast.KindDropFunction:
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, p.text); err != nil {
			return driver.Result{}, err
		}
		if p.kind == sqlast.KindCreateFunction || p.kind == sqlast.KindDropFunction {
			return driver.Result{}, s.backend.changeTriggerFunction(ctx, &parsed)
		}
		return driver.Result{}, s.backend.changeProcedure(ctx, strings.TrimPrefix(p.jobTable, "procedure/"), &parsed)
	case sqlast.KindCreateTable, sqlast.KindDropTable, sqlast.KindAlterTable, sqlast.KindCreateIndex, sqlast.KindDropIndex, sqlast.KindTruncate, sqlast.KindRefreshMaterializedView:
	default:
		if err := SealSchemaJob(ctx); err != nil {
			return driver.Result{}, err
		}
	}
	if p.kind == sqlast.KindCreateView || p.kind == sqlast.KindDropView || p.kind == sqlast.KindRefreshMaterializedView {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, p.text); err != nil {
			return driver.Result{}, err
		}
		if p.kind == sqlast.KindRefreshMaterializedView {
			return s.retryAfterViewMiss(ctx, func() (driver.Result, error) {
				return p.execRefreshMaterializedView(ctx, parsed.RefreshMaterializedView)
			})
		}
		if p.kind == sqlast.KindCreateView && parsed.CreateView != nil && parsed.CreateView.Materialized {
			return p.execCreateMaterializedView(ctx, parsed.CreateView)
		}
		if p.kind == sqlast.KindDropView && parsed.DropView != nil && parsed.DropView.Materialized {
			result, err := s.retryAfterViewMiss(ctx, func() (driver.Result, error) {
				return p.execDropMaterializedView(ctx, parsed.DropView)
			})
			if err == nil {
				s.endOldLeases()
			}
			return result, err
		}
		hasTable := s.hasUserClusterTable
		if p.kind == sqlast.KindCreateView {
			// Freeze the declared projection now. A view expanded as a CTE
			// must expose the same columns as its inlined form.
			reg := s.backend.viewRegistry()
			if nameSingleRelationStar(reg, s.backend.Executor.catalog.Current(), parsed.CreateView.Query) {
				named, err := sqlast.AppendSelect(nil, parsed.CreateView.Query)
				if err != nil {
					return driver.Result{}, err
				}
				parsed.CreateView.QuerySQL = string(named)
			}
			replaces := parsed.CreateView.OrReplace && reg.hasRelation(parsed.CreateView.Name)
			err := reg.createView(parsed.CreateView, hasTable)
			if catalogObjectConflict(err) {
				// Another gateway changed the view first: decide again
				// against the newer catalog, as PostgreSQL would after
				// waiting for that transaction.
				s.backend.refreshCatalogObjects(ctx)
				replaces = parsed.CreateView.OrReplace
				err = reg.createView(parsed.CreateView, hasTable)
			}
			if err != nil {
				return driver.Result{}, err
			}
			if replaces {
				s.endOldLeases()
			}
		} else {
			reg := s.backend.viewRegistry()
			err := reg.dropView(parsed.DropView, hasTable)
			if catalogObjectConflict(err) || errors.Is(err, driver.ErrViewNotFound) && s.backend.catalogObjectsFollowed() {
				// A view another gateway created or dropped first: decide
				// against the newer catalog before refusing.
				s.backend.refreshCatalogObjects(ctx)
				err = reg.dropView(parsed.DropView, hasTable)
			}
			if err != nil {
				return driver.Result{}, err
			}
			s.endOldLeases()
		}
		return driver.Result{}, nil
	}
	if p.kind == sqlast.KindCreateSequence || p.kind == sqlast.KindAlterSequence || p.kind == sqlast.KindDropSequence {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, p.text); err != nil {
			return driver.Result{}, err
		}
		if err := s.executeSequenceDDL(ctx, nil, &parsed); err != nil {
			return driver.Result{}, err
		}
		return driver.Result{}, nil
	}
	if p.kind == sqlast.KindCreateExtension || p.kind == sqlast.KindDropExtension {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, p.text); err != nil {
			return driver.Result{}, err
		}
		if err := s.executeExtensionDDL(ctx, p.text, &parsed); err != nil {
			return driver.Result{}, err
		}
		return driver.Result{}, nil
	}
	if p.kind == sqlast.KindCreatePropertyGraph || p.kind == sqlast.KindDropPropertyGraph {
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, p.text); err != nil {
			return driver.Result{}, err
		}
		if err := s.executePropertyGraphDDL(ctx, p.text, &parsed); err != nil {
			return driver.Result{}, err
		}
		return driver.Result{}, nil
	}
	ddlText := p.text
	var ddlParser sqlast.Parser
	var ddlParsed sqlast.Statement
	if err := ddlParser.ParseStatement(&ddlParsed, ddlText); err == nil {
		if err := s.validateDDLViewObjectType(&ddlParsed); err != nil {
			return driver.Result{}, err
		}
		switch ddlParsed.Kind {
		case sqlast.KindCreateTable:
			if ddlParsed.CreateTable != nil {
				if ddlParsed.CreateTable.IfNotExists && s.backend != nil && s.backend.viewRegistry().hasRelation(ddlParsed.CreateTable.Table) {
					return driver.Result{}, nil
				}
				if ddlParsed.CreateTable.AsQuery != nil {
					return p.execCreateTableAsSelect(ctx, ddlParsed.CreateTable)
				}
			}
		case sqlast.KindCreateIndex:
			if ddlParsed.CreateIndex != nil && s.backend != nil {
				if info, ok := s.backend.viewRegistry().lookupRelation(ddlParsed.CreateIndex.Table); ok && info.Materialized {
					rewritten, err := rewriteMatViewIndexDDL(ddlText, &ddlParsed, info.BackingTable)
					if err != nil {
						return driver.Result{}, err
					}
					ddlText = rewritten
				}
			}
		case sqlast.KindDropIndex:
			if ddlParsed.DropIndex != nil && ddlParsed.DropIndex.HasTable && s.backend != nil {
				if info, ok := s.backend.viewRegistry().lookupRelation(ddlParsed.DropIndex.Table); ok && info.Materialized {
					rewritten, err := rewriteMatViewIndexDDL(ddlText, &ddlParsed, info.BackingTable)
					if err != nil {
						return driver.Result{}, err
					}
					ddlText = rewritten
				}
			}
		case sqlast.KindAlterTable:
			if ddlParsed.AlterTable != nil && ddlParsed.AlterTable.Action == sqlast.AlterRenameTable && s.backend != nil {
				srcExists := true
				if ddlParsed.AlterTable.IfExists && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
					if snap := s.backend.Executor.catalog.Current(); snap != nil {
						_, srcExists = snap.Placement(ddlParsed.AlterTable.Table)
					}
				}
				if srcExists {
					newName := ddlParsed.AlterTable.NewName
					if s.backend.viewRegistry().hasRelation(newName) {
						return driver.Result{}, fmt.Errorf("%w: relation %q already exists", driver.ErrTableExists, newName)
					}
					if s.sequenceExists(nil, newName) {
						return driver.Result{}, fmt.Errorf("%w: relation %q already exists", driver.ErrTableExists, newName)
					}
				}
			}
		}
	}
	if err := s.backend.DDL(ctx, s.authority, ddlText); err != nil {
		return driver.Result{}, err
	}
	if ddlParsed.Kind == sqlast.KindDropTable && ddlParsed.DropTable != nil && ddlParsed.DropTable.Cascade && s.backend != nil {
		dropped, err := s.backend.viewRegistry().dropDependentOrdinaryViews(ctx, ddlParsed.DropTable.Table)
		if err != nil {
			return driver.Result{}, err
		}
		if dropped {
			s.endOldLeases()
		}
	}
	return driver.Result{}, s.followTableDDL(ctx, nil, &ddlParsed)
}

func (s *postgresSession) validateDDLViewObjectType(parsed *sqlast.Statement) error {
	if parsed == nil || s == nil || s.backend == nil {
		return nil
	}
	lookupView := func(name string) (driver.ViewInfo, bool) {
		if s.txDDL != nil {
			info, ok := s.txDDL.shadowViews[name]
			return info, ok
		}
		return s.backend.viewRegistry().lookupRelation(name)
	}
	if s.txDDL == nil && !s.backend.viewRegistry().hasAny() {
		return nil
	}
	switch parsed.Kind {
	case sqlast.KindDropTable:
		if parsed.DropTable != nil {
			if info, ok := lookupView(parsed.DropTable.Table); ok {
				if info.Materialized {
					return fmt.Errorf("%w: %q is a materialized view, not a table", driver.ErrWrongObjectType, info.Name)
				}
				return fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, info.Name)
			}
			if s.txDDL == nil {
				if parsed.DropTable.Cascade {
					if mat := s.backend.viewRegistry().firstDependentMatView(parsed.DropTable.Table); mat != "" {
						return fmt.Errorf("%w: table %q is required by materialized view %q; DROP dependent views first", driver.ErrDependentObjects, parsed.DropTable.Table, mat)
					}
				} else if dep, isMat := s.backend.viewRegistry().firstDependentView(parsed.DropTable.Table); dep != "" {
					kind := "view"
					if isMat {
						kind = "materialized view"
					}
					return fmt.Errorf("%w: table %q is required by %s %q; DROP dependent views first", driver.ErrDependentObjects, parsed.DropTable.Table, kind, dep)
				}
			}
		}
	case sqlast.KindTruncate:
		if parsed.Truncate != nil {
			tables := parsed.Truncate.Tables
			if len(tables) == 0 && parsed.Truncate.Table != "" {
				tables = []string{parsed.Truncate.Table}
			}
			for _, tbl := range tables {
				if info, ok := lookupView(tbl); ok {
					if info.Materialized {
						return fmt.Errorf("%w: cannot TRUNCATE materialized view %q", driver.ErrWrongObjectType, info.Name)
					}
					return fmt.Errorf("%w: cannot TRUNCATE view %q", driver.ErrWrongObjectType, info.Name)
				}
			}
		}
	case sqlast.KindAlterTable:
		if parsed.AlterTable != nil {
			if info, ok := lookupView(parsed.AlterTable.Table); ok {
				if info.Materialized {
					return fmt.Errorf("%w: %q is a materialized view, not a table", driver.ErrWrongObjectType, info.Name)
				}
				return fmt.Errorf("%w: %q is a view, not a table", driver.ErrWrongObjectType, info.Name)
			}
		}
	case sqlast.KindCreateIndex:
		if parsed.CreateIndex != nil {
			if info, ok := lookupView(parsed.CreateIndex.Table); ok && !info.Materialized {
				return fmt.Errorf("%w: cannot create index on view %q", driver.ErrWrongObjectType, info.Name)
			}
		}
	case sqlast.KindDropIndex:
		if parsed.DropIndex != nil && parsed.DropIndex.HasTable {
			if info, ok := lookupView(parsed.DropIndex.Table); ok && !info.Materialized {
				return fmt.Errorf("%w: %q is a view, not a table or materialized view", driver.ErrWrongObjectType, info.Name)
			}
		}
	case sqlast.KindCreateTable:
		if parsed.CreateTable != nil && !parsed.CreateTable.IfNotExists {
			if _, ok := lookupView(parsed.CreateTable.Table); ok {
				return fmt.Errorf("%w: %q", driver.ErrTableExists, parsed.CreateTable.Table)
			}
		}
	}
	return nil
}

func (p *postgresDDLStatement) execCreateTableAsSelect(
	ctx context.Context,
	ct *sqlast.CreateTableStmt,
) (driver.Result, error) {
	s := p.session
	if s.backend.Executor == nil || s.backend.DDL == nil || s.backend.Write == nil {
		return driver.Result{}, sqlast.NewFeatureNotSupportedError(p.text, 0, "distributed CREATE TABLE AS SELECT requires executor, DDL, and write backends")
	}
	asQuerySQL := ct.AsQuerySQL
	expanded, viewed, err := s.backend.expandViews(ctx, asQuerySQL, ct.AsQuery)
	if err != nil {
		return driver.Result{}, err
	}
	if viewed {
		asQuerySQL = expanded
	}
	sourceRes, err := s.backend.Executor.queryForMutation(ctx, Query{
		SQL: asQuerySQL, Class: ClassBatch,
	})
	if err != nil {
		return driver.Result{}, err
	}
	if len(sourceRes.Columns) == 0 {
		return driver.Result{}, ErrMalformedRequest
	}
	pkIdx := 0
	for i, col := range sourceRes.Columns {
		if strings.EqualFold(col.Name, "id") {
			pkIdx = i
			break
		}
	}
	pkType := "TEXT"
	var pkCells []query.Cell
	if pkIdx < sourceRes.Rows.Columns() {
		pkCells = sourceRes.Rows.Column(pkIdx)
	}
	for i := range pkCells {
		if b := pkCells[i].JSON(); !pkCells[i].IsNull() && len(b) > 0 {
			if b[0] == '"' {
				pkType = "TEXT"
			} else if string(b) == "true" || string(b) == "false" {
				pkType = "BOOLEAN"
			} else {
				pkType = "DOUBLE PRECISION"
				if !bytes.ContainsAny(b, ".eE") {
					pkType = "INTEGER"
				}
			}
			break
		}
	}
	var createSQL strings.Builder
	createSQL.WriteString("CREATE TABLE ")
	if ct.IfNotExists {
		createSQL.WriteString("IF NOT EXISTS ")
	}
	createSQL.WriteString(quoteSQLIdentifier(ct.Table))
	createSQL.WriteString(" (")
	for i, col := range sourceRes.Columns {
		if i > 0 {
			createSQL.WriteString(", ")
		}
		createSQL.WriteString(quoteSQLIdentifier(col.Name))
		if i == pkIdx {
			createSQL.WriteString(" ")
			createSQL.WriteString(pkType)
			createSQL.WriteString(" PRIMARY KEY")
		} else {
			createSQL.WriteString(" ANY")
		}
	}
	createSQL.WriteByte(')')
	if err := s.backend.DDL(ctx, s.authority, createSQL.String()); err != nil {
		return driver.Result{}, err
	}
	if sourceRes.Rows.Len() == 0 {
		return driver.Result{}, nil
	}
	var insSQL strings.Builder
	insSQL.WriteString("INSERT INTO ")
	insSQL.WriteString(quoteSQLIdentifier(ct.Table))
	insSQL.WriteString(" VALUES ")
	names := make([]string, len(sourceRes.Columns))
	for i, col := range sourceRes.Columns {
		names[i] = col.Name
	}
	keys, err := jsonKeys(names)
	if err != nil {
		return driver.Result{}, err
	}
	docParams := make([]shardservice.Param, sourceRes.Rows.Len())
	for i, doc := range rowObjects(keys, &sourceRes.Rows) {
		if i > 0 {
			insSQL.WriteString(", ")
		}
		insSQL.WriteString("(?)")
		docParams[i] = shardservice.DocumentBytesParam(doc)
	}
	res, err := s.backend.Write(ctx, s.authority, Query{
		SQL: insSQL.String(), Params: docParams, Class: ClassBatch,
	})
	if err != nil {
		return driver.Result{}, err
	}
	var affected int64
	if res != nil {
		affected = res.RowsAffected
	}
	return driver.Result{RowsAffected: affected}, nil
}

// retryAfterViewMiss runs a materialized view statement once more against
// the newest catalog when it named a view another gateway created after
// this gateway last read the catalog.
func (s *postgresSession) retryAfterViewMiss(ctx context.Context, run func() (driver.Result, error)) (driver.Result, error) {
	result, err := run()
	if err == nil || !s.backend.catalogObjectsFollowed() ||
		!errors.Is(err, driver.ErrMaterializedViewNotFound) && !errors.Is(err, driver.ErrViewNotFound) {
		return result, err
	}
	before := s.backend.viewRegistry().currentGeneration()
	s.backend.refreshCatalogObjects(ctx)
	if s.backend.viewRegistry().currentGeneration() == before {
		return result, err
	}
	return run()
}
