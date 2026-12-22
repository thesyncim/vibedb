package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// preparedMergePlan is a MERGE compiled for the cluster: how to read its
// source, and the plan every engine shares.
type preparedMergePlan struct {
	merge                   *sqlast.MergeStmt
	sourceAlias             string
	sourceTree              *sqlast.SelectStmt
	sourceCompiled          *query.Statement
	sourceColumns           []string // a source table's, when the alias renames them
	sourceLocal             bool
	sourceIsView            bool
	usesViews               bool
	shared                  *driver.MergePlan
	paramTypes              []driver.ParamType
	paramTypeTargetDefaults []bool
	columnTypes             []sqlast.SQLType // as in postgresStatement
}

func (p *preparedMergePlan) release() {
	if p.sourceCompiled != nil {
		p.sourceCompiled.Release()
		p.sourceCompiled = nil
	}
	p.shared.Release()
	p.shared = nil
}

// returning projects RETURNING over the written rows, or is nil.
func (p *preparedMergePlan) returning() *query.Statement {
	if p == nil {
		return nil
	}
	return p.shared.Returning()
}

type postgresMergeStatement struct {
	session           *postgresSession
	text              string
	explain           bool
	analyze           bool
	plan              *preparedMergePlan
	params            int
	catalogGeneration uint64
	closed            bool
}

func (s *postgresSession) prepareMerge(
	ctx context.Context,
	text string,
	parsed *sqlast.Statement,
	parameterTypes []query.ParameterType,
) (pgwire.BackendStatement, error) {
	if parsed == nil || parsed.Merge == nil {
		return nil, ErrPlanParameters
	}
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return nil, err
	}
	if !parsed.Explain || parsed.Analyze {
		if err := s.requireCapability(serviceauthz.CapabilityDataWrite); err != nil {
			return nil, err
		}
		if s.backend.DistributedTxn == nil {
			if s.backend.Write == nil {
				return nil, driver.ErrReadOnlyTransaction
			}
			return nil, sqlast.NewFeatureNotSupportedError(text, 0, "MERGE requires distributed transactions")
		}
	}

	m := parsed.Merge
	if s.backend != nil {
		if info, ok := s.backend.viewRegistry().lookupRelation(m.TargetTable); ok {
			if info.Materialized {
				return nil, fmt.Errorf("%w: cannot MERGE into materialized view %q", driver.ErrWrongObjectType, m.TargetTable)
			}
			return nil, fmt.Errorf("%w: cannot MERGE into view %q", driver.ErrWrongObjectType, m.TargetTable)
		}
	}

	// Validate target table in catalog (with authenticated catalog refresh on miss).
	targetProbeSQL := "SELECT 1 FROM " + quoteSQLIdentifier(m.TargetTable)
	generation, err := s.backend.Executor.validateCatalogPrepare(ctx, targetProbeSQL)
	if err != nil {
		return nil, err
	}
	snap := s.backend.Executor.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}

	var views *distributedViewRegistry
	if s.backend != nil {
		views = s.backend.viewRegistry()
	}

	plan, err := compileClusterMergePlan(ctx, s.backend.Executor, snap, views, m, parameterTypes)
	if err != nil {
		return nil, err
	}

	s.usedViews = s.usedViews || plan.usesViews
	// Refresh catalog generation if source validation triggered a catalog refresh.
	if cur := s.backend.Executor.catalog.Current(); cur != nil && cur.Generation() > generation {
		generation = cur.Generation()
	}

	stmt := &postgresMergeStatement{
		session:           s,
		text:              strings.Clone(text),
		explain:           parsed.Explain,
		analyze:           parsed.Explain && parsed.Analyze,
		plan:              plan,
		params:            m.Params,
		catalogGeneration: generation,
	}
	s.statements[stmt] = struct{}{}
	return stmt, nil
}

func compileClusterMergePlan(
	ctx context.Context,
	executor *Executor,
	snap *Snapshot,
	views *distributedViewRegistry,
	m *sqlast.MergeStmt,
	parameterTypes []query.ParameterType,
) (*preparedMergePlan, error) {
	if m == nil {
		return nil, errors.New("vibedb: MERGE statement is nil")
	}
	columns := gatewayColumnResolver{snapshot: snap}
	columnTypes := parameterColumnTypes(m.Params, parameterTypes)
	now := transactionTime(ctx)
	targetAlias := m.TargetAlias
	if targetAlias == "" {
		targetAlias = m.TargetTable
	}
	sourceAlias := m.SourceAlias
	if sourceAlias == "" {
		sourceAlias = m.SourceTable
	}
	if targetAlias == sourceAlias {
		return nil, fmt.Errorf("vibedb: MERGE target and source cannot share the same name or alias %q", targetAlias)
	}

	plan := &preparedMergePlan{merge: m, sourceAlias: sourceAlias}
	ok := false
	defer func() {
		if !ok {
			plan.release()
		}
	}()

	// Validate and prepare source relation or subquery.
	var sourceSQL string
	if m.SourceTable != "" {
		if views != nil {
			if _, isRel := views.lookupRelation(m.SourceTable); isRel {
				plan.sourceIsView, plan.usesViews = true, true
				read, parseErr := sqlast.Parse("SELECT * FROM " + quoteSQLIdentifier(m.SourceTable))
				if parseErr != nil {
					return nil, parseErr
				}
				expanded, _, expErr := views.expandViews(read)
				if expErr != nil {
					return nil, expErr
				}
				sourceSQL = expanded
			}
		}
		if !plan.sourceIsView {
			if m.SourceTable != m.TargetTable && executor != nil {
				if _, err := executor.validateCatalogPrepare(ctx, "SELECT 1 FROM "+quoteSQLIdentifier(m.SourceTable)); err != nil {
					return nil, err
				}
			}
			if len(m.SourceColumns) != 0 {
				for _, column := range mergeTable(snap, m.SourceTable).Columns {
					plan.sourceColumns = append(plan.sourceColumns, column.Name)
				}
				if len(plan.sourceColumns) != len(m.SourceColumns) {
					return nil, fmt.Errorf("vibedb: MERGE USING source table %q has %d declared columns but alias lists %d columns", m.SourceTable, len(plan.sourceColumns), len(m.SourceColumns))
				}
			}
		}
	}
	if m.SourceQuery != nil {
		srcSQL := m.SourceSQL
		if views != nil {
			expanded, changed, expErr := views.expandViews(m.SourceQuery)
			if expErr != nil {
				return nil, expErr
			}
			if changed {
				plan.usesViews = true
				srcSQL = expanded
			}
		}
		sourceSQL = srcSQL
	}

	if sourceSQL != "" {
		var srcParser sqlast.Parser
		var srcParsed sqlast.Statement
		if err := snap.parseSQL(ctx, &srcParser, &srcParsed, sourceSQL); err != nil {
			return nil, fmt.Errorf("vibedb: prepare MERGE USING source: %w", err)
		}
		if err := columns.bindTypes(ctx, &srcParsed, columnTypes[m.SourceParamBase:m.SourceParamBase+m.SourceParamCount]); err != nil {
			return nil, fmt.Errorf("vibedb: prepare MERGE USING source: %w", err)
		}
		if srcParsed.Kind != sqlast.KindSelect || srcParsed.Select == nil {
			return nil, errors.New("vibedb: MERGE USING source must be a query")
		}
		plan.sourceTree = srcParsed.Select
		plan.sourceLocal = !coordinatorHasPhysicalReferences(plan.sourceTree)
		srcHints := sliceQueryParamTypes(parameterTypes, m.SourceParamBase, m.SourceParamCount)
		isValuesSource := plan.sourceTree.Set != nil && plan.sourceTree.Set.Root != nil &&
			plan.sourceTree.Set.Root.Kind == sqlast.SetValuesExpr
		// Standalone VALUES (...) with non-text/non-bool declared OIDs (e.g. INT4/INT8,
		// mapped to ParameterTypeOther) stays polymorphic when prepared without
		// set-expression common-type hints, while pgwire still decodes each bound
		// parameter using the client's declared OID.
		if isValuesSource && hasQueryParamTypeOther(srcHints) {
			srcHints = nil
		}
		var srcCompiled *query.Statement
		var err error
		if len(srcHints) == 0 {
			srcCompiled, err = query.PrepareParsedStatement(sourceSQL, plan.sourceTree)
		} else {
			srcCompiled, err = query.PrepareParsedStatementWithParameterTypes(sourceSQL, plan.sourceTree, srcHints)
		}
		if err != nil {
			return nil, fmt.Errorf("vibedb: prepare MERGE USING source: %w", err)
		}
		plan.sourceCompiled = srcCompiled
		if !plan.sourceLocal && executor != nil {
			if _, err := executor.validateCatalogPrepare(ctx, sourceSQL); err != nil {
				return nil, err
			}
		}
		if len(m.SourceColumns) > 0 {
			cols := srcCompiled.Columns()
			if len(cols) > 0 && !(len(cols) == 1 && (cols[0] == "*" || cols[0] == sqlast.DocumentColumn)) && len(cols) != len(m.SourceColumns) {
				return nil, fmt.Errorf("vibedb: MERGE USING source has %d columns but alias lists %d columns", len(cols), len(m.SourceColumns))
			}
		}
	}

	source := driver.RelationType{Name: sourceAlias, Table: m.SourceTable, Columns: columns}
	if plan.sourceTree != nil {
		source = driver.RelationType{Name: sourceAlias, Query: plan.sourceTree, QueryColumns: m.SourceColumns}
	}
	types := driver.RelationTypes{{Name: targetAlias, Table: m.TargetTable, Columns: columns}, source}

	var err error
	if plan.shared, err = driver.CompileMerge(m, mergeTable(snap, m.TargetTable), types, columnTypes, parameterTypes, now); err != nil {
		return nil, err
	}

	// Collect inferred parameter types across all compiled sub-statements.
	if m.Params > 0 {
		isValuesSource := plan.sourceTree != nil && plan.sourceTree.Set != nil &&
			plan.sourceTree.Set.Root != nil && plan.sourceTree.Set.Root.Kind == sqlast.SetValuesExpr
		plan.paramTypes = make([]driver.ParamType, m.Params)
		plan.paramTypeTargetDefaults = make([]bool, m.Params)
		hasAnyType := false
		recordType := func(st *query.Statement, i, at int) {
			pt := postgresParameterType(st.ParameterType(i))
			if pt == driver.ParamTypeUnspecified {
				return
			}
			// Do not let a VALUES/target-list default (text) conflict with a
			// client-declared non-text OID (such as INT4/INT8/FLOAT8).
			if (st.ParameterTypeTargetDefault(i) || (st == plan.sourceCompiled && isValuesSource)) &&
				at < len(parameterTypes) && parameterTypes[at] == query.ParameterTypeOther {
				return
			}
			plan.paramTypes[at] = pt
			plan.paramTypeTargetDefaults[at] = st.ParameterTypeTargetDefault(i)
			hasAnyType = true
		}
		if source := plan.sourceCompiled; source != nil {
			for i := range min(source.NumParams(), m.SourceParamCount) {
				recordType(source, i, m.SourceParamBase+i)
			}
		}
		plan.shared.Parameters(recordType)
		if !hasAnyType {
			plan.paramTypes = nil
			plan.paramTypeTargetDefaults = nil
		}
	}

	plan.columnTypes = inferredParameterTypes(columnTypes)
	ok = true
	return plan, nil
}

func (p *postgresMergeStatement) Kind() sqlast.Kind {
	if p != nil && p.explain {
		return sqlast.KindSelect
	}
	return sqlast.KindMerge
}

func (p *postgresMergeStatement) ReturnsRows() bool {
	return p != nil && (p.explain || p.plan.returning() != nil)
}

func (p *postgresMergeStatement) NumParams() int {
	if p == nil {
		return 0
	}
	return p.params
}

func (p *postgresMergeStatement) ParamKind(i int) driver.ParamKind {
	if p == nil || i < 0 || i >= p.params {
		return driver.ParamInvalid
	}
	return driver.ParamScalar
}

func (p *postgresMergeStatement) ParamPosition(int) int { return 0 }

func (p *postgresMergeStatement) ParamType(i int) driver.ParamType {
	if p == nil || i < 0 || i >= p.params {
		return driver.ParamTypeInvalid
	}
	if p.plan == nil || i >= len(p.plan.paramTypes) {
		return driver.ParamTypeUnspecified
	}
	return p.plan.paramTypes[i]
}

func (p *postgresMergeStatement) ParamTypePosition(int) int { return -1 }

func (p *postgresMergeStatement) ParamTypeTargetDefault(i int) bool {
	return p != nil && p.plan != nil && i >= 0 && i < len(p.plan.paramTypeTargetDefaults) && p.plan.paramTypeTargetDefaults[i]
}

func (p *postgresMergeStatement) ReusableForParse() bool {
	if p == nil || p.closed || p.session == nil ||
		p.session.state == driver.SessionClosed ||
		p.session.state == driver.SessionFailedTransaction {
		return false
	}
	snapshot := p.session.backend.Executor.catalog.Current()
	return snapshot != nil && snapshot.Generation() == p.catalogGeneration
}

func (p *postgresMergeStatement) Columns() []string {
	if p == nil {
		return nil
	}
	if p.explain {
		return []string{"QUERY PLAN"}
	}
	if p.plan.returning() != nil {
		return p.plan.returning().Columns()
	}
	return nil
}

func (p *postgresMergeStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p == nil {
		return dst
	}
	if p.explain {
		return append(dst, query.OutputColumn{
			Header:         "QUERY PLAN",
			Type:           query.TypeString,
			Representation: query.OutputSQLText,
		})
	}
	if p.plan.returning() != nil {
		return p.plan.returning().AppendSchema(dst)
	}
	return dst
}

func (p *postgresMergeStatement) Close() error {
	if p == nil {
		return nil
	}
	p.closed = true
	p.text = ""
	if p.plan != nil {
		p.plan.release()
		p.plan = nil
	}
	if p.session != nil {
		delete(p.session.statements, p)
	}
	return nil
}

func (p *postgresMergeStatement) Exec(ctx context.Context, args []any) (driver.Result, error) {
	if p == nil || p.closed {
		return driver.Result{}, driver.ErrSessionClosed
	}
	if p.explain {
		return driver.Result{}, errors.New("vibedb: EXPLAIN returns rows; use Query")
	}
	res, err := p.execMerge(ctx, args)
	if err != nil {
		return driver.Result{}, err
	}
	return driver.Result{RowsAffected: res.affected}, nil
}

func (p *postgresMergeStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	if p == nil || p.closed {
		return driver.ErrSessionClosed
	}
	s := p.session
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.ErrTransactionFailed
	}
	if p.explain {
		return p.queryExplainInto(ctx, args, rows)
	}
	if p.plan.returning() == nil {
		return errors.New("gateway: MERGE returns no rows")
	}
	res, err := p.execMerge(ctx, args)
	if err != nil {
		return err
	}
	var db store.Database
	table := p.plan.merge.TargetTable
	col, err := db.CreateTable(table, store.Options{})
	if err != nil {
		return err
	}
	for i, doc := range res.returningDocs {
		if _, err := col.Put(formatReturningDocID(i), doc); err != nil {
			return err
		}
	}
	exec := &query.Exec{Options: query.ExecOptions{
		Clock:             p.session.clock.current,
		Cancel:            s.flag,
		Memory:            s.statementMemory(),
		ResultRows:        s.rows,
		ResultBytes:       s.bytes,
		IntermediateBytes: s.intermediate,
		SpillBytes:        s.tempFileLimit,
		Extensions:        s.queryExtensions(),
	}}
	if args, err = coerceStatementArgs(ctx, args, p.plan.columnTypes); err != nil {
		return err
	}
	retArgs := sliceMergeArgs(args, p.plan.merge.ReturningParamBase, p.plan.merge.ReturningParamCount)
	cursor, err := p.plan.returning().RunInto(exec, query.FromDatabase(db.Snapshot(), table), retArgs)
	if err != nil {
		exec.Release()
		return err
	}
	if err := rows.SetMaterialized(cursor, func() error { exec.Release(); return nil }); err != nil {
		exec.Release()
		return err
	}
	return nil
}

func (p *postgresMergeStatement) queryExplainInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	s := p.session
	if len(args) != p.params {
		return ErrPlanParameters
	}
	if s.flag.Canceled() {
		return query.ErrCanceled
	}
	snap := s.backend.Executor.catalog.Current()
	if snap == nil {
		return ErrNoCatalog
	}
	m := p.plan.merge
	targetShards := 0
	if _, _, manifest, ok := snap.plannerTableFor(m.TargetTable); ok && manifest != nil {
		targetShards = manifest.ShardCount()
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "Merge on %s", m.TargetTable)
	if m.TargetAlias != "" {
		fmt.Fprintf(&sb, " AS %s", m.TargetAlias)
	}
	fmt.Fprintf(&sb, " (shards=%d, path=distributed-tx)", targetShards)

	switch {
	case m.SourceTable != "" && !p.plan.sourceIsView:
		srcShards := 0
		if _, _, manifest, ok := snap.plannerTableFor(m.SourceTable); ok && manifest != nil {
			srcShards = manifest.ShardCount()
		}
		fmt.Fprintf(&sb, "\n  Source: table %s AS %s (shards=%d)", m.SourceTable, p.plan.sourceAlias, srcShards)
	case p.plan.sourceIsView:
		fmt.Fprintf(&sb, "\n  Source: view %s AS %s", m.SourceTable, p.plan.sourceAlias)
	case p.plan.sourceLocal:
		fmt.Fprintf(&sb, "\n  Source: local query AS %s", p.plan.sourceAlias)
	default:
		fmt.Fprintf(&sb, "\n  Source: distributed subquery AS %s", p.plan.sourceAlias)
	}
	fmt.Fprintf(&sb, "\n  Join Cond: %s", m.OnCondSQL)
	for i := range m.Clauses {
		cl := &m.Clauses[i]
		kind := "WHEN MATCHED"
		if !cl.Matched {
			kind = "WHEN NOT MATCHED"
		}
		cond := ""
		if cl.ConditionSQL != "" {
			cond = " AND (" + cl.ConditionSQL + ")"
		}
		act := "DO NOTHING"
		switch cl.Action {
		case sqlast.MergeActionUpdate:
			act = "UPDATE"
		case sqlast.MergeActionDelete:
			act = "DELETE"
		case sqlast.MergeActionInsert:
			act = "INSERT"
		}
		fmt.Fprintf(&sb, "\n  Clause %d: %s%s THEN %s", i+1, kind, cond, act)
	}
	if m.Returning != nil {
		fmt.Fprintf(&sb, "\n  Returning: %s", m.ReturningSQL)
	}
	if p.analyze {
		started := time.Now()
		res, err := p.execMerge(ctx, args)
		if err != nil {
			return err
		}
		fmt.Fprintf(&sb, "\n  Actual: rows=%d (inserted=%d, updated=%d, deleted=%d) elapsed=%s",
			res.affected, res.inserted, res.updated, res.deleted, time.Since(started))
	}
	return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", sb.String()), nil)
}

type mergeExecStats struct {
	affected      int64
	inserted      int64
	updated       int64
	deleted       int64
	returningDocs [][]byte
}

func (p *postgresMergeStatement) execMerge(ctx context.Context, args []any) (mergeExecStats, error) {
	s := p.session
	if p.closed || s.state == driver.SessionClosed {
		return mergeExecStats{}, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return mergeExecStats{}, driver.ErrTransactionFailed
	}
	if len(args) != p.params {
		return mergeExecStats{}, ErrPlanParameters
	}
	if s.flag.Canceled() {
		return mergeExecStats{}, query.ErrCanceled
	}
	ctx, err := s.beginStatement(ctx)
	if err != nil {
		return mergeExecStats{}, err
	}
	defer s.endStatement()
	if args, err = coerceStatementArgs(ctx, args, p.plan.columnTypes); err != nil {
		return mergeExecStats{}, err
	}

	execOpts := query.ExecOptions{
		Clock:             p.session.clock.current,
		Cancel:            s.flag,
		Memory:            s.statementMemory(),
		ResultRows:        s.rows,
		ResultBytes:       s.bytes,
		IntermediateBytes: s.intermediate,
		SpillBytes:        s.tempFileLimit,
		Extensions:        s.queryExtensions(),
	}

	// 1. Inside an active interactive distributed transaction: stage directly into s.distTx.
	if s.state == driver.SessionInTransaction {
		if s.distTx == nil {
			return mergeExecStats{}, sqlast.NewFeatureNotSupportedError(
				p.text, 0, "MERGE inside an explicit transaction requires distributed transactions",
			)
		}
		res, err := s.distTx.execPreparedMerge(ctx, p.plan, args, execOpts)
		return res, s.statementError(postgresReadFailure(ctx, err))
	}
	if s.state != driver.SessionIdle {
		return mergeExecStats{}, driver.ErrNoTransaction
	}

	// 2. Standalone MERGE runs in its own distributed transaction: it decides
	// from the rows it read, so the commit must fail if any of them changed,
	// and its row actions must commit together.
	var res mergeExecStats
	err = s.runStandaloneTx(ctx, func(dtx *DistributedTxSession) error {
		var err error
		res, err = dtx.execPreparedMerge(ctx, p.plan, args, execOpts)
		return err
	})
	if err != nil {
		return mergeExecStats{}, s.statementError(err)
	}
	return res, nil
}

// execMergeSQL compiles and executes a MERGE INTO statement inside an active
// DistributedTxSession (used when called directly through DistributedTxSession.ExecSQL).
func (s *DistributedTxSession) execMergeSQL(
	ctx context.Context,
	snap *Snapshot,
	parsed *sqlast.Statement,
	_ string,
	args []any,
) (driver.Result, [][]byte, error) {
	plan, err := compileClusterMergePlan(ctx, s.executor, snap, nil, parsed.Merge, nil)
	if err != nil {
		return driver.Result{}, nil, err
	}
	defer plan.release()
	if args, err = coerceStatementArgs(ctx, args, plan.columnTypes); err != nil {
		return driver.Result{}, nil, err
	}
	stats, err := s.runMerge(ctx, snap, plan, args, query.ExecOptions{Clock: sqlClockFrom(ctx)})
	if err != nil {
		return driver.Result{}, nil, err
	}
	return driver.Result{RowsAffected: stats.affected}, stats.returningDocs, nil
}

// execPreparedMerge executes a pre-compiled cluster MERGE INTO statement
// atomically inside s (protected by an internal statement savepoint).
func (s *DistributedTxSession) execPreparedMerge(
	ctx context.Context,
	plan *preparedMergePlan,
	args []any,
	execOpts query.ExecOptions,
) (mergeExecStats, error) {
	if s == nil || s.txn == nil {
		return mergeExecStats{}, driver.ErrNoTransaction
	}
	defer endDistributedStatement(ctx, s.txn, s.txn.EnterStatement())
	if s.readOnly {
		return mergeExecStats{}, driver.ErrReadOnlyTransaction
	}
	if err := ctx.Err(); err != nil {
		return mergeExecStats{}, err
	}
	snap := s.executor.catalog.Current()
	if snap == nil {
		return mergeExecStats{}, ErrNoCatalog
	}
	if err := s.txn.Savepoint(ctx, distributedStmtSavepointName); err != nil {
		return mergeExecStats{}, wrapDistributedTxError(err)
	}
	stats, err := s.runMerge(ctx, snap, plan, args, execOpts)
	if err != nil {
		_ = s.txn.RollbackTo(ctx, distributedStmtSavepointName)
		_ = s.txn.ReleaseSavepoint(ctx, distributedStmtSavepointName)
		return mergeExecStats{}, err
	}
	_ = s.txn.ReleaseSavepoint(ctx, distributedStmtSavepointName)
	return stats, nil
}

// mergeTable describes a declared table's columns to the shared plan.
func mergeTable(snap *Snapshot, table string) (t driver.MergeTable) {
	info, _ := snap.declaredTableInfo(table)
	for i := range info.Columns {
		if name := strings.TrimPrefix(info.Columns[i].Path, "/"); name != "" && !strings.Contains(name, "/") {
			t.Columns = append(t.Columns, driver.MergeColumn{Name: name, Generated: info.Columns[i].GeneratedExpr != ""})
		}
	}
	return t
}

func tableMetaFromSnapshot(snap *Snapshot, table string) (pkPointers []string, pkColumns []string, maxDocBytes int) {
	pkPointers = []string{"/id"}
	maxDocBytes = defaultDistributedMaxDocBytes
	if snap != nil {
		if entry, ok := snap.replicatedTableAtBytes(byteview.Bytes(table)); ok {
			if profile, ok := snap.replicatedTableProfileAt(entry); ok {
				if len(profile.PrimaryKeys) > 0 {
					pkPointers = profile.PrimaryKeys
				}
				if profile.MaxDocumentBytes > 0 {
					maxDocBytes = int(profile.MaxDocumentBytes)
				}
			}
		}
	}
	pkColumns = make([]string, len(pkPointers))
	for i, ptr := range pkPointers {
		pkColumns[i] = unescapePointerColumn(ptr)
	}
	return pkPointers, pkColumns, maxDocBytes
}

func sliceMergeArgs(args []any, base, count int) []any {
	if count <= 0 || base < 0 || base >= len(args) {
		return nil
	}
	end := base + count
	if end > len(args) {
		end = len(args)
	}
	return args[base:end]
}

func hasQueryParamTypeOther(types []query.ParameterType) bool {
	for _, pt := range types {
		if pt == query.ParameterTypeOther {
			return true
		}
	}
	return false
}

func sliceQueryParamTypes(types []query.ParameterType, base, count int) []query.ParameterType {
	if count <= 0 || len(types) == 0 || base < 0 || base >= len(types) {
		return nil
	}
	end := base + count
	if end > len(types) {
		end = len(types)
	}
	sub := types[base:end]
	hasType := false
	for _, pt := range sub {
		if pt != query.ParameterTypeUnspecified {
			hasType = true
			break
		}
	}
	if !hasType {
		return nil
	}
	return sub
}
