package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

type preparedMergeClause struct {
	condStmt      *query.Statement
	projStmt      *query.Statement
	nonDef        int
	synthUpdates  []sqlast.UpdateAssignment
	insertCols    []string
	hasValueQuery bool
}

type preparedMergePlan struct {
	merge                   *sqlast.MergeStmt
	targetAlias             string
	sourceAlias             string
	sourceSQL               string
	sourceTree              *sqlast.SelectStmt
	sourceCompiled          *query.Statement
	sourceLocal             bool
	sourceIsView            bool
	sourceParamTypes        []driver.ParamType
	onStmt                  *query.Statement
	clauses                 []preparedMergeClause
	returningStmt           *query.Statement
	paramTypes              []driver.ParamType
	paramTypeTargetDefaults []bool
	columnTypes             []sqlast.SQLType // as in postgresStatement
}

func (p *preparedMergePlan) release() {
	if p == nil {
		return
	}
	if p.sourceCompiled != nil {
		p.sourceCompiled.Release()
		p.sourceCompiled = nil
	}
	if p.onStmt != nil {
		p.onStmt.Release()
		p.onStmt = nil
	}
	for i := range p.clauses {
		if p.clauses[i].condStmt != nil {
			p.clauses[i].condStmt.Release()
			p.clauses[i].condStmt = nil
		}
		if p.clauses[i].projStmt != nil {
			p.clauses[i].projStmt.Release()
			p.clauses[i].projStmt = nil
		}
	}
	if p.returningStmt != nil {
		p.returningStmt.Release()
		p.returningStmt = nil
	}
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
		if s.backend.Write == nil && s.backend.DistributedTxn == nil {
			return nil, driver.ErrReadOnlyTransaction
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

	targetInfo, hasDecl := snap.declaredTableInfo(m.TargetTable)
	declaredCols := make(map[string]driver.ColumnInfo, len(targetInfo.Columns))
	orderedTopCols := make([]string, 0, len(targetInfo.Columns))
	for _, col := range targetInfo.Columns {
		name := strings.TrimPrefix(col.Path, "/")
		if name != "" && !strings.Contains(name, "/") {
			declaredCols[name] = col
			orderedTopCols = append(orderedTopCols, name)
		}
	}

	plan := &preparedMergePlan{
		merge:       m,
		targetAlias: targetAlias,
		sourceAlias: sourceAlias,
		clauses:     make([]preparedMergeClause, len(m.Clauses)),
	}
	ok := false
	defer func() {
		if !ok {
			plan.release()
		}
	}()

	// Validate and prepare source relation or subquery.
	if m.SourceTable != "" {
		if views != nil {
			if _, isRel := views.lookupRelation(m.SourceTable); isRel {
				plan.sourceIsView = true
				baseSQL := "SELECT * FROM " + quoteSQLIdentifier(m.SourceTable)
				expanded, _, expErr := views.expandViewAndMatViewSQL(baseSQL, nil)
				if expErr != nil {
					return nil, expErr
				}
				plan.sourceSQL = expanded
			}
		}
		if !plan.sourceIsView {
			if m.SourceTable != m.TargetTable && executor != nil {
				if _, err := executor.validateCatalogPrepare(ctx, "SELECT 1 FROM "+quoteSQLIdentifier(m.SourceTable)); err != nil {
					return nil, err
				}
			}
		}
	}
	if m.SourceQuery != nil {
		srcSQL := m.SourceSQL
		if views != nil {
			expanded, changed, expErr := views.expandViewAndMatViewSQL(srcSQL, m.SourceQuery)
			if expErr != nil {
				return nil, expErr
			}
			if changed {
				srcSQL = expanded
			}
		}
		plan.sourceSQL = srcSQL
	}

	if plan.sourceSQL != "" {
		var srcParser sqlast.Parser
		var srcParsed sqlast.Statement
		if err := snap.parseSQL(ctx, &srcParser, &srcParsed, plan.sourceSQL); err != nil {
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
			srcCompiled, err = query.PrepareParsedStatement(plan.sourceSQL, plan.sourceTree)
		} else {
			srcCompiled, err = query.PrepareParsedStatementWithParameterTypes(plan.sourceSQL, plan.sourceTree, srcHints)
		}
		if err != nil {
			return nil, fmt.Errorf("vibedb: prepare MERGE USING source: %w", err)
		}
		plan.sourceCompiled = srcCompiled
		plan.sourceParamTypes = postgresSelectParameterTypes(srcCompiled)
		if !plan.sourceLocal && executor != nil {
			if _, err := executor.validateCatalogPrepare(ctx, plan.sourceSQL); err != nil {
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

	qTargetAlias := quoteSQLIdentifier(targetAlias)
	qSourceAlias := quoteSQLIdentifier(sourceAlias)

	// Pre-compile ON join condition.
	onSQL := fmt.Sprintf("SELECT %s.* FROM %s CROSS JOIN %s WHERE %s", qTargetAlias, qTargetAlias, qSourceAlias, m.OnCondSQL)
	onHints := sliceQueryParamTypes(parameterTypes, m.OnParamBase, m.OnParamCount)
	var err error
	plan.onStmt, err = prepareMergeSubStatement(onSQL, onHints, types, columnTypes[m.OnParamBase:m.OnParamBase+m.OnParamCount], now)
	if err != nil {
		return nil, fmt.Errorf("vibedb: compile MERGE ON condition: %w", err)
	}

	// Validate and pre-compile WHEN clauses.
	for i := range m.Clauses {
		cl := &m.Clauses[i]
		pc := &plan.clauses[i]

		if cl.ConditionSQL != "" {
			var condSQL string
			if cl.Matched {
				condSQL = fmt.Sprintf("SELECT 1 FROM %s CROSS JOIN %s WHERE %s", qTargetAlias, qSourceAlias, cl.ConditionSQL)
			} else {
				condSQL = fmt.Sprintf("SELECT 1 FROM %s WHERE %s", qSourceAlias, cl.ConditionSQL)
			}
			condHints := sliceQueryParamTypes(parameterTypes, cl.CondParamBase, cl.CondParamCount)
			condStmt, cErr := prepareMergeSubStatement(condSQL, condHints, types, columnTypes[cl.CondParamBase:cl.CondParamBase+cl.CondParamCount], now)
			if cErr != nil {
				return nil, fmt.Errorf("vibedb: compile MERGE WHEN condition: %w", cErr)
			}
			pc.condStmt = condStmt
		}

		switch cl.Action {
		case sqlast.MergeActionUpdate:
			var sb strings.Builder
			sb.WriteString("SELECT ")
			nonDef := 0
			synth := make([]sqlast.UpdateAssignment, len(cl.Assignments))
			for j := range cl.Assignments {
				a := &cl.Assignments[j]
				if hasDecl && len(declaredCols) > 0 {
					colInfo, exists := declaredCols[a.Column]
					if !exists {
						return nil, &query.RelationColumnError{
							Relation: m.TargetTable,
							Column:   a.Column,
							Pos:      a.Pos,
						}
					}
					if colInfo.GeneratedExpr != "" && !a.IsDefault {
						return nil, fmt.Errorf(
							"%w: column %q can only be updated to DEFAULT",
							driver.ErrGeneratedColumnWrite, a.Column,
						)
					}
				}
				if a.IsDefault {
					synth[j] = sqlast.UpdateAssignment{
						Column: a.Column,
						Value:  sqlast.Operand{Kind: sqlast.OperandDefault},
						Pos:    a.Pos,
					}
					continue
				}
				if nonDef > 0 {
					sb.WriteString(", ")
				}
				sb.WriteByte('(')
				sb.WriteString(a.ExprSQL)
				sb.WriteByte(')')
				synth[j] = sqlast.UpdateAssignment{
					Column: a.Column,
					Value:  sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: nonDef},
					Pos:    a.Pos,
				}
				nonDef++
			}
			pc.nonDef = nonDef
			pc.synthUpdates = synth
			if nonDef > 0 {
				sb.WriteString(" FROM ")
				sb.WriteString(qTargetAlias)
				sb.WriteString(" CROSS JOIN ")
				sb.WriteString(qSourceAlias)
				actHints := sliceQueryParamTypes(parameterTypes, cl.ActionParamBase, cl.ActionParamCount)
				projStmt, pErr := prepareMergeSubStatement(sb.String(), actHints, types, columnTypes[cl.ActionParamBase:cl.ActionParamBase+cl.ActionParamCount], now)
				if pErr != nil {
					return nil, fmt.Errorf("vibedb: compile MERGE UPDATE expressions: %w", pErr)
				}
				pc.projStmt = projStmt
			}

		case sqlast.MergeActionInsert:
			if !cl.DefaultValues {
				insertCols := cl.Columns
				if len(insertCols) == 0 {
					if !hasDecl || len(orderedTopCols) == 0 {
						return nil, errors.New("vibedb: MERGE INSERT without column list requires a declared table schema")
					}
					if len(orderedTopCols) != len(cl.ValueSQLs) {
						return nil, fmt.Errorf("vibedb: MERGE INSERT has %d target columns but %d values", len(orderedTopCols), len(cl.ValueSQLs))
					}
					insertCols = orderedTopCols
				}
				for j, colName := range insertCols {
					if hasDecl && len(declaredCols) > 0 {
						colInfo, exists := declaredCols[colName]
						if !exists {
							return nil, &query.RelationColumnError{
								Relation: m.TargetTable,
								Column:   colName,
								Pos:      cl.Pos,
							}
						}
						if colInfo.GeneratedExpr != "" && (j >= len(cl.ValueIsDefault) || !cl.ValueIsDefault[j]) {
							return nil, fmt.Errorf(
								"%w: column %q can only be inserted as DEFAULT",
								driver.ErrGeneratedColumnWrite, colName,
							)
						}
					}
				}
				pc.insertCols = append([]string(nil), insertCols...)
				var sb strings.Builder
				sb.WriteString("SELECT ")
				nonDef := 0
				for j := range cl.ValueSQLs {
					if j < len(cl.ValueIsDefault) && cl.ValueIsDefault[j] {
						continue
					}
					if nonDef > 0 {
						sb.WriteString(", ")
					}
					sb.WriteByte('(')
					sb.WriteString(cl.ValueSQLs[j])
					sb.WriteByte(')')
					nonDef++
				}
				pc.nonDef = nonDef
				if nonDef > 0 {
					sb.WriteString(" FROM ")
					sb.WriteString(qSourceAlias)
					actHints := sliceQueryParamTypes(parameterTypes, cl.ActionParamBase, cl.ActionParamCount)
					projStmt, pErr := prepareMergeSubStatement(sb.String(), actHints, types, columnTypes[cl.ActionParamBase:cl.ActionParamBase+cl.ActionParamCount], now)
					if pErr != nil {
						return nil, fmt.Errorf("vibedb: compile MERGE INSERT expressions: %w", pErr)
					}
					pc.projStmt = projStmt
					pc.hasValueQuery = true
				}
			}
		}
	}

	// Pre-compile RETURNING projection if present.
	if m.Returning != nil {
		fromClause := quoteSQLIdentifier(m.TargetTable)
		if m.TargetAlias != "" {
			fromClause += " AS " + quoteSQLIdentifier(m.TargetAlias)
		}
		retSQL := fmt.Sprintf("SELECT %s FROM %s", m.ReturningSQL, fromClause)
		retHints := sliceQueryParamTypes(parameterTypes, m.ReturningParamBase, m.ReturningParamCount)
		plan.returningStmt, err = prepareMergeSubStatement(retSQL, retHints, columns, columnTypes[m.ReturningParamBase:m.ReturningParamBase+m.ReturningParamCount], now)
		if err != nil {
			return nil, fmt.Errorf("vibedb: compile MERGE RETURNING: %w", err)
		}
	}

	// Collect inferred parameter types across all compiled sub-statements.
	if m.Params > 0 {
		isValuesSource := plan.sourceTree != nil && plan.sourceTree.Set != nil &&
			plan.sourceTree.Set.Root != nil && plan.sourceTree.Set.Root.Kind == sqlast.SetValuesExpr
		plan.paramTypes = make([]driver.ParamType, m.Params)
		plan.paramTypeTargetDefaults = make([]bool, m.Params)
		hasAnyType := false
		recordTypes := func(st *query.Statement, base, count int) {
			if st == nil || count <= 0 {
				return
			}
			for j := 0; j < st.NumParams() && j < count && base+j < m.Params; j++ {
				pt := postgresParameterType(st.ParameterType(j))
				if pt == driver.ParamTypeUnspecified {
					continue
				}
				// Do not let a VALUES/target-list default (text) conflict with a
				// client-declared non-text OID (such as INT4/INT8/FLOAT8).
				if (st.ParameterTypeTargetDefault(j) || (st == plan.sourceCompiled && isValuesSource)) &&
					base+j < len(parameterTypes) && parameterTypes[base+j] == query.ParameterTypeOther {
					continue
				}
				plan.paramTypes[base+j] = pt
				plan.paramTypeTargetDefaults[base+j] = st.ParameterTypeTargetDefault(j)
				hasAnyType = true
			}
		}
		recordTypes(plan.sourceCompiled, m.SourceParamBase, m.SourceParamCount)
		recordTypes(plan.onStmt, m.OnParamBase, m.OnParamCount)
		for i := range m.Clauses {
			recordTypes(plan.clauses[i].condStmt, m.Clauses[i].CondParamBase, m.Clauses[i].CondParamCount)
			recordTypes(plan.clauses[i].projStmt, m.Clauses[i].ActionParamBase, m.Clauses[i].ActionParamCount)
		}
		recordTypes(plan.returningStmt, m.ReturningParamBase, m.ReturningParamCount)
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
	return p != nil && (p.explain || (p.plan != nil && p.plan.returningStmt != nil))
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
	if p.plan != nil && p.plan.returningStmt != nil {
		return p.plan.returningStmt.Columns()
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
	if p.plan != nil && p.plan.returningStmt != nil {
		return p.plan.returningStmt.AppendSchema(dst)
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
	if p.plan == nil || p.plan.returningStmt == nil {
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
	cursor, err := p.plan.returningStmt.RunInto(exec, query.FromDatabase(db.Snapshot(), table), retArgs)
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
	execPath := "distributed-tx"
	if s.distTx == nil && (s.backend.DistributedTxn == nil || (s.backend.Write != nil && snap.tableHasGlobalIndex(m.TargetTable))) {
		execPath = "replicated-write"
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "Merge on %s", m.TargetTable)
	if m.TargetAlias != "" {
		fmt.Fprintf(&sb, " AS %s", m.TargetAlias)
	}
	fmt.Fprintf(&sb, " (shards=%d, path=%s)", targetShards, execPath)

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
		return res, s.statementError(err)
	}
	if s.state != driver.SessionIdle {
		return mergeExecStats{}, driver.ErrNoTransaction
	}

	snap := s.backend.Executor.catalog.Current()
	if snap == nil {
		return mergeExecStats{}, ErrNoCatalog
	}

	// 2. Standalone MERGE: prefer an ephemeral DistributedTxSession for atomic
	//    multi-shard 1PC/2PC commits unless the target table has a global index
	//    (or DistributedTxn is not configured) and Write is configured.
	// Trigger actions run as interactive DML, so a target with triggers
	// always merges in a distributed transaction.
	triggered := snap.declaredTableConstraints(p.plan.merge.TargetTable).HasRowActions()
	useStandaloneWrite := s.backend.DistributedTxn == nil ||
		(!triggered && s.backend.Write != nil && snap.tableHasGlobalIndex(p.plan.merge.TargetTable))
	if !useStandaloneWrite {
		dtx, err := s.beginStandaloneTx(ctx, driver.TxOptions{})
		if err != nil {
			return mergeExecStats{}, s.statementError(err)
		}
		res, err := dtx.execPreparedMerge(ctx, p.plan, args, execOpts)
		if err != nil {
			_ = dtx.Rollback(ctx)
			return mergeExecStats{}, s.statementError(err)
		}
		if _, err := dtx.Commit(ctx); err != nil {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
			return mergeExecStats{}, s.statementError(err)
		}
		return res, nil
	}

	res, err := p.execMergeStandaloneWrite(ctx, snap, args, execOpts)
	return res, s.statementError(err)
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
	stats, err := s.execPreparedMergeLocked(ctx, snap, plan, args, query.ExecOptions{Clock: sqlClockFrom(ctx)})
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
	stats, err := s.execPreparedMergeLocked(ctx, snap, plan, args, execOpts)
	if err != nil {
		_ = s.txn.RollbackTo(ctx, distributedStmtSavepointName)
		_ = s.txn.ReleaseSavepoint(ctx, distributedStmtSavepointName)
		return mergeExecStats{}, err
	}
	_ = s.txn.ReleaseSavepoint(ctx, distributedStmtSavepointName)
	return stats, nil
}

func (s *DistributedTxSession) execPreparedMergeLocked(
	ctx context.Context,
	snap *Snapshot,
	plan *preparedMergePlan,
	args []any,
	execOpts query.ExecOptions,
) (mergeExecStats, error) {
	m := plan.merge
	table := m.TargetTable

	// MERGE is one statement. As in PostgreSQL its BEFORE statement
	// triggers fire before the source is read, once for each action type a
	// WHEN clause names, in INSERT, UPDATE, DELETE order; each action type
	// collects its own transition rows, and the AFTER statement triggers
	// fire in the reverse order.
	triggers := snap.declaredTableConstraints(table)
	base := s.batch
	defer func() {
		for s.batch != base {
			popTransitionBatch(&s.batch)
		}
	}()
	var events [3]sqlast.TriggerEvent
	var frames [3]*driver.TransitionAggregates
	defer func() {
		for _, f := range frames {
			if f != nil {
				releaseTransitionAggregates(f)
			}
		}
	}()
	named := 0
	if triggers.HasRowActions() {
		named = mergeTriggerEvents(m, &events)
		for i, event := range events[:named] {
			if !triggers.HasStatementTriggers(event) {
				continue
			}
			if err := s.runStatementTriggers(ctx, snap, triggers, event, false, nil); err != nil {
				return mergeExecStats{}, err
			}
			if triggers.HasTransitionAggregates(event) {
				frames[i] = borrowTransitionAggregates()
			}
		}
	}
	stats, actions, err := s.applyPreparedMergeLocked(ctx, snap, plan, args, execOpts)
	if err != nil {
		return mergeExecStats{}, err
	}
	if named == 0 {
		return stats, nil
	}
	frame := func(event sqlast.TriggerEvent) *driver.TransitionAggregates {
		for i := range events[:named] {
			if events[i] == event {
				return frames[i]
			}
		}
		return nil
	}
	for i := range actions {
		a := &actions[i]
		var event sqlast.TriggerEvent
		var doc, old []byte
		switch a.op {
		case mergeRowDelete:
			event, old = sqlast.TriggerDelete, a.oldDoc
		case mergeRowUpdate:
			event, doc, old = sqlast.TriggerUpdate, a.newDoc, a.oldDoc
		case mergeRowInsert:
			event, doc = sqlast.TriggerInsert, a.newDoc
		}
		if err := s.observeAfterTriggerImages(ctx, snap, triggers, doc, old, event, frame(event)); err != nil {
			return mergeExecStats{}, err
		}
	}
	for i := named - 1; i >= 0; i-- {
		if !triggers.HasStatementTriggers(events[i]) {
			continue
		}
		if err := s.runStatementTriggers(ctx, snap, triggers, events[i], true, frames[i]); err != nil {
			return mergeExecStats{}, err
		}
	}
	return stats, nil
}

// mergeTriggerEvents stores the events MERGE's WHEN clauses name, in INSERT,
// UPDATE, DELETE order, and returns how many there are. DO NOTHING names
// none.
func mergeTriggerEvents(m *sqlast.MergeStmt, events *[3]sqlast.TriggerEvent) int {
	var named sqlast.TriggerEvent
	for i := range m.Clauses {
		switch m.Clauses[i].Action {
		case sqlast.MergeActionInsert:
			named |= sqlast.TriggerInsert
		case sqlast.MergeActionUpdate:
			named |= sqlast.TriggerUpdate
		case sqlast.MergeActionDelete:
			named |= sqlast.TriggerDelete
		}
	}
	n := 0
	for _, event := range [...]sqlast.TriggerEvent{sqlast.TriggerInsert, sqlast.TriggerUpdate, sqlast.TriggerDelete} {
		if named&event != 0 {
			events[n] = event
			n++
		}
	}
	return n
}

// applyPreparedMergeLocked evaluates MERGE over the transaction's view and
// stages its row actions, returning them in source order.
func (s *DistributedTxSession) applyPreparedMergeLocked(
	ctx context.Context,
	snap *Snapshot,
	plan *preparedMergePlan,
	args []any,
	execOpts query.ExecOptions,
) (mergeExecStats, []mergeRowAction, error) {
	m := plan.merge
	table := m.TargetTable

	// 1. Materialize target snapshot as of the start of MERGE (seeing uncommitted tx writes).
	targetRows, err := s.collectTableRows(ctx, snap, table)
	if err != nil {
		return mergeExecStats{}, nil, err
	}

	// 2. Materialize source rows BEFORE mutating target (so self-merge sees pre-MERGE snapshot).
	sourceDocs, err := s.materializeMergeSourceInteractive(ctx, snap, plan, targetRows, args, execOpts)
	if err != nil {
		return mergeExecStats{}, nil, err
	}
	if len(sourceDocs) == 0 {
		return mergeExecStats{}, nil, nil
	}

	// 3. Evaluate MERGE plan in memory against snapshot.
	eval, err := evaluateClusterMerge(ctx, snap, sqlExprEnv(ctx, s.executor.clusterIDGen()), plan, targetRows, sourceDocs, args, execOpts)
	if err != nil {
		return mergeExecStats{}, nil, err
	}

	// 4. Stage all mutations (and global index entries, if any) into s.txn.
	gidxPrograms, err := compileTableGlobalIndexes(snap, table)
	if err != nil {
		return mergeExecStats{}, nil, err
	}
	var gidxWS GlobalIndexWorkspace
	var stagedUpdates []stagedRowUpdate
	var insertedForGidx [][]byte
	constraints := snap.declaredTableConstraints(table)
	for _, act := range eval.actions {
		switch act.op {
		case mergeRowDelete:
			if err := s.txn.Delete(ctx, act.groupID, act.key); err != nil {
				return mergeExecStats{}, nil, wrapDistributedTxError(err)
			}
			if len(gidxPrograms) > 0 {
				if err := s.stageGlobalIndexDelete(ctx, table, gidxPrograms, act.oldDoc, &gidxWS); err != nil {
					return mergeExecStats{}, nil, err
				}
			}
		case mergeRowUpdate:
			if err := s.putRow(ctx, constraints, act.groupID, act.key, act.newDoc); err != nil {
				return mergeExecStats{}, nil, wrapDistributedTxError(err)
			}
			if len(gidxPrograms) > 0 {
				stagedUpdates = append(stagedUpdates, stagedRowUpdate{
					row:    distributedCandidateRow{groupID: act.groupID, key: act.key, pk: act.pk, doc: act.oldDoc},
					newDoc: act.newDoc,
				})
			}
		case mergeRowInsert:
			groupID, _, routeErr := s.routeTableKey(snap, table, act.pkOrderedKey)
			if routeErr != nil {
				return mergeExecStats{}, nil, routeErr
			}
			key, _, keyErr := encodeTableDistributedKey(table, act.pkOrderedKey)
			if keyErr != nil {
				return mergeExecStats{}, nil, keyErr
			}
			if err := s.putRow(ctx, constraints, groupID, key, act.newDoc); err != nil {
				return mergeExecStats{}, nil, wrapDistributedTxError(err)
			}
			if len(gidxPrograms) > 0 {
				insertedForGidx = append(insertedForGidx, act.newDoc)
			}
		}
	}
	if len(stagedUpdates) > 0 {
		if err := s.stageGlobalIndexUpdates(ctx, table, gidxPrograms, stagedUpdates); err != nil {
			return mergeExecStats{}, nil, err
		}
	}
	for _, doc := range insertedForGidx {
		if err := s.stageGlobalIndexInsert(ctx, table, gidxPrograms, doc, &gidxWS); err != nil {
			return mergeExecStats{}, nil, err
		}
	}

	// 5. Enforce outgoing and incoming FOREIGN KEY constraints inside s.txn.
	if len(constraints.ForeignKeys()) != 0 && len(eval.writtenDocs) > 0 {
		if err := s.validateClusterForeignKeysInteractive(ctx, snap, table, eval.writtenDocs); err != nil {
			return mergeExecStats{}, nil, err
		}
	}
	if len(snap.referencingForeignKeys(table)) != 0 {
		if len(eval.deletedDocs) > 0 {
			if err := s.enforceClusterForeignKeysOnDeleteInteractive(ctx, snap, table, eval.deletedDocs, 0); err != nil {
				return mergeExecStats{}, nil, err
			}
		}
		if len(eval.parentUpdates) > 0 {
			if err := s.enforceClusterForeignKeysOnUpdateInteractive(ctx, snap, table, eval.parentUpdates, 0); err != nil {
				return mergeExecStats{}, nil, err
			}
		}
	}

	return eval.stats, eval.actions, nil
}

func (s *DistributedTxSession) materializeMergeSourceInteractive(
	ctx context.Context,
	snap *Snapshot,
	plan *preparedMergePlan,
	targetRows []distributedCandidateRow,
	args []any,
	execOpts query.ExecOptions,
) ([][]byte, error) {
	m := plan.merge
	if m.SourceTable != "" && !plan.sourceIsView {
		rows := targetRows
		if m.SourceTable != m.TargetTable {
			var err error
			if rows, err = s.collectTableRows(ctx, snap, m.SourceTable); err != nil {
				return nil, err
			}
		}
		docs := make([][]byte, 0, len(rows))
		for _, r := range rows {
			doc := r.doc
			if len(m.SourceColumns) > 0 {
				var err error
				if doc, err = remapSourceTableDocColumns(snap, m.SourceTable, doc, m.SourceColumns); err != nil {
					return nil, err
				}
			}
			docs = append(docs, doc)
		}
		return docs, nil
	}

	srcArgs := sliceMergeArgs(args, m.SourceParamBase, m.SourceParamCount)
	if vals := isDirectMergeValues(plan.sourceTree); vals != nil {
		return materializeMergeValuesSource(vals, srcArgs, m.SourceColumns)
	}
	var (
		cursor  query.Cursor
		release func() error
		err     error
	)
	if plan.sourceLocal {
		exec := &query.Exec{Options: execOpts}
		cursor, err = plan.sourceCompiled.RunInto(exec, query.Source{}, srcArgs)
		if err != nil {
			exec.Release()
			return nil, err
		}
		release = func() error { exec.Release(); return nil }
	} else {
		cursor, release, err = s.QueryPrepared(ctx, plan.sourceCompiled, plan.sourceTree, srcArgs, execOpts)
		if err != nil {
			return nil, err
		}
	}
	if release != nil {
		defer func() { _ = release() }()
	}
	return materializeMergeSourceCursor(cursor, plan.sourceCompiled.Columns(), m.SourceColumns)
}

func (p *postgresMergeStatement) execMergeStandaloneWrite(
	ctx context.Context,
	snap *Snapshot,
	args []any,
	execOpts query.ExecOptions,
) (mergeExecStats, error) {
	s := p.session
	m := p.plan.merge
	table := m.TargetTable
	if snap.declaredTableConstraints(table).HasRowActions() {
		return mergeExecStats{}, errTriggerNeedsInteractive
	}
	pkPointers, _, _ := tableMetaFromSnapshot(snap, table)

	// 1. Read full target table snapshot.
	targetRes, err := s.backend.Executor.queryForMutation(ctx, Query{
		SQL:   `SELECT "$doc" FROM ` + quoteSQLIdentifier(table),
		Class: ClassBatch,
	})
	if err != nil {
		return mergeExecStats{}, err
	}
	targetRows := make([]distributedCandidateRow, 0, len(targetRes.Rows))
	for _, row := range targetRes.Rows {
		if len(row) != 1 || row[0].Null {
			return mergeExecStats{}, ErrMalformedRequest
		}
		_, pkKey, pkErr := extractDistributedPrimaryKey(row[0].Bytes, pkPointers)
		if pkErr != nil {
			return mergeExecStats{}, pkErr
		}
		cp := append([]byte(nil), row[0].Bytes...)
		targetRows = append(targetRows, distributedCandidateRow{
			pk:  pkKey,
			doc: cp,
		})
	}

	// 2. Materialize source rows.
	sourceDocs, err := p.materializeMergeSourceStandalone(ctx, snap, targetRows, args, execOpts)
	if err != nil {
		return mergeExecStats{}, err
	}
	if len(sourceDocs) == 0 {
		return mergeExecStats{}, nil
	}

	// 3. Evaluate MERGE plan in memory (cardinality, defaults, generated, schema/NOT NULL, CHECK, PK, UNIQUE).
	eval, err := evaluateClusterMerge(ctx, snap, driver.ExprEnv{Sequences: s.backend.Executor.clusterIDGen(), Clock: p.session.clock.current}, p.plan, targetRows, sourceDocs, args, execOpts)
	if err != nil {
		return mergeExecStats{}, err
	}
	if len(eval.actions) == 0 {
		return eval.stats, nil
	}

	// 4. Validate foreign keys before dispatching any writes.
	if err := p.validateStandaloneMergeForeignKeys(ctx, snap, table, eval); err != nil {
		return mergeExecStats{}, err
	}

	// 5. Build exact-PK mutation queries.
	pkPaths := make([]string, len(pkPointers))
	for i, ptr := range pkPointers {
		pkPath, err := pointerToSQLPath(ptr)
		if err != nil {
			return mergeExecStats{}, err
		}
		pkPaths[i] = pkPath
	}
	var wherePK strings.Builder
	for i, pkPath := range pkPaths {
		if i > 0 {
			wherePK.WriteString(" AND ")
		}
		wherePK.WriteString(pkPath)
		wherePK.WriteString(" = ?")
	}
	wherePKSQL := wherePK.String()
	qTable := quoteSQLIdentifier(table)
	batch := make([]Query, 0, len(eval.actions))
	for _, act := range eval.actions {
		switch act.op {
		case mergeRowDelete:
			pkScalars, err := decodePrimaryKeyScalars(act.pkOrderedKey)
			if err != nil {
				return mergeExecStats{}, err
			}
			pkParams := make([]shardservice.Param, len(pkScalars))
			for i, sc := range pkScalars {
				p, ok := scalarToShardParam(sc)
				if !ok {
					return mergeExecStats{}, ErrMalformedRequest
				}
				pkParams[i] = p
			}
			batch = append(batch, Query{
				SQL:    "DELETE FROM " + qTable + " WHERE " + wherePKSQL,
				Params: pkParams,
				Class:  ClassBatch,
			})
		case mergeRowUpdate:
			pkScalars, err := decodePrimaryKeyScalars(act.pkOrderedKey)
			if err != nil {
				return mergeExecStats{}, err
			}
			params := make([]shardservice.Param, 1+len(pkScalars))
			params[0] = shardservice.DocumentBytesParam(act.newDoc)
			for i, sc := range pkScalars {
				p, ok := scalarToShardParam(sc)
				if !ok {
					return mergeExecStats{}, ErrMalformedRequest
				}
				params[1+i] = p
			}
			batch = append(batch, Query{
				SQL:    `UPDATE ` + qTable + ` SET "$doc" = ? WHERE ` + wherePKSQL,
				Params: params,
				Class:  ClassBatch,
			})
		case mergeRowInsert:
			batch = append(batch, Query{
				SQL:    "INSERT INTO " + qTable + " VALUES (?)",
				Params: []shardservice.Param{shardservice.DocumentBytesParam(act.newDoc)},
				Class:  ClassBatch,
			})
		}
	}

	// 6. Dispatch atomically via WriteBatch when available, else Write.
	var writeErr error
	if s.backend.WriteBatch != nil && len(batch) > 1 {
		_, writeErr = s.backend.WriteBatch(ctx, s.authority, batch)
	} else {
		for _, q := range batch {
			if _, writeErr = s.backend.Write(ctx, s.authority, q); writeErr != nil {
				break
			}
		}
	}
	if writeErr != nil {
		if errors.Is(writeErr, durable.ErrCommitOutcomeUnknown) {
			return mergeExecStats{}, writeErr
		}
		if errors.Is(writeErr, ErrDurableSQLAborted) {
			if refusal := replicatedDataRefusal(writeErr, snap, table); refusal != nil {
				return mergeExecStats{}, refusal
			}
			return mergeExecStats{}, errors.Join(driver.ErrTransactionConflict, writeErr)
		}
		return mergeExecStats{}, postgresWriteFailure(ctx, writeErr, len(batch) == 1)
	}

	if s.backend != nil && s.backend.DistributedTxn != nil {
		if s.backend.DistributedTxn.ActiveTxnCount() == 0 {
			if inv, ok := s.backend.DistributedTxn.Participants().(interface{ InvalidateTable(string) }); ok {
				inv.InvalidateTable(table)
			}
		}
	}
	return eval.stats, nil
}

func (p *postgresMergeStatement) materializeMergeSourceStandalone(
	ctx context.Context,
	snap *Snapshot,
	targetRows []distributedCandidateRow,
	args []any,
	execOpts query.ExecOptions,
) ([][]byte, error) {
	s := p.session
	m := p.plan.merge
	if m.SourceTable != "" && !p.plan.sourceIsView {
		if m.SourceTable == m.TargetTable {
			docs := make([][]byte, 0, len(targetRows))
			for _, r := range targetRows {
				doc := r.doc
				if len(m.SourceColumns) > 0 {
					var err error
					doc, err = remapSourceTableDocColumns(snap, m.SourceTable, doc, m.SourceColumns)
					if err != nil {
						return nil, err
					}
				}
				docs = append(docs, doc)
			}
			return docs, nil
		}
		srcRes, err := s.backend.Executor.queryForMutation(ctx, Query{
			SQL:   `SELECT "$doc" FROM ` + quoteSQLIdentifier(m.SourceTable),
			Class: ClassBatch,
		})
		if err != nil {
			return nil, err
		}
		docs := make([][]byte, 0, len(srcRes.Rows))
		for _, row := range srcRes.Rows {
			if len(row) != 1 || row[0].Null {
				return nil, ErrMalformedRequest
			}
			doc := append([]byte(nil), row[0].Bytes...)
			if len(m.SourceColumns) > 0 {
				doc, err = remapSourceTableDocColumns(snap, m.SourceTable, doc, m.SourceColumns)
				if err != nil {
					return nil, err
				}
			}
			docs = append(docs, doc)
		}
		return docs, nil
	}

	srcArgs := sliceMergeArgs(args, m.SourceParamBase, m.SourceParamCount)
	if vals := isDirectMergeValues(p.plan.sourceTree); vals != nil {
		return materializeMergeValuesSource(vals, srcArgs, m.SourceColumns)
	}
	if p.plan.sourceLocal {
		exec := &query.Exec{Options: execOpts}
		defer exec.Release()
		cursor, err := p.plan.sourceCompiled.RunInto(exec, query.Source{}, srcArgs)
		if err != nil {
			return nil, err
		}
		return materializeMergeSourceCursor(cursor, p.plan.sourceCompiled.Columns(), m.SourceColumns)
	}

	var buf []byte
	shardParams := make([]shardservice.Param, len(srcArgs))
	for i, val := range srcArgs {
		var err error
		shardParams[i], err = postgresWriteParamInto(val, false, &buf)
		if err != nil {
			return nil, err
		}
	}
	res, err := s.backend.Executor.queryForMutation(ctx, Query{
		SQL:        p.plan.sourceSQL,
		Params:     shardParams,
		ParamTypes: p.plan.sourceParamTypes,
		Class:      ClassBatch,
	})
	if err != nil {
		return nil, err
	}
	cols := make([]string, len(res.Columns))
	for i, c := range res.Columns {
		cols[i] = c.Name
	}
	if len(m.SourceColumns) > 0 {
		if len(cols) != len(m.SourceColumns) {
			return nil, fmt.Errorf("vibedb: MERGE USING source has %d columns but alias lists %d columns", len(cols), len(m.SourceColumns))
		}
		cols = m.SourceColumns
	}
	unwrapDoc := len(m.SourceColumns) == 0 && len(cols) == 1 && (cols[0] == "*" || cols[0] == sqlast.DocumentColumn)
	docs := make([][]byte, 0, len(res.Rows))
	for _, row := range res.Rows {
		if unwrapDoc && len(row) == 1 && !row[0].Null && len(row[0].Bytes) > 0 && row[0].Bytes[0] == '{' {
			docs = append(docs, append([]byte(nil), row[0].Bytes...))
			continue
		}
		out := make([]byte, 0, 128)
		out = append(out, '{')
		for i, col := range cols {
			if i > 0 {
				out = append(out, ',')
			}
			out = appendMergeJSONString(out, col)
			out = append(out, ':')
			if i >= len(row) || row[i].Null {
				out = append(out, "null"...)
			} else {
				out = append(out, row[i].Bytes...)
			}
		}
		out = append(out, '}')
		docs = append(docs, out)
	}
	return docs, nil
}

func (p *postgresMergeStatement) validateStandaloneMergeForeignKeys(
	ctx context.Context,
	snap *Snapshot,
	table string,
	eval *mergeEvalResult,
) error {
	exec := p.session.backend.Executor
	constraints := snap.declaredTableConstraints(table)
	// Outgoing foreign keys for inserted and updated docs (SQL MATCH SIMPLE).
	if fks := constraints.ForeignKeys(); len(fks) != 0 && len(eval.writtenDocs) > 0 {
		for _, fk := range fks {
			_, refCols := resolveParentRefColumns(snap, fk.RefTable, fk.RefColumns)
			if len(fk.Pointers) == 0 || len(fk.Pointers) != len(refCols) {
				return fmt.Errorf("%w: invalid foreign key column mapping on constraint %q of table %q",
					driver.ErrForeignKeyViolation, fk.Name, table)
			}
			ptrs, err := compileFKPointers(fk.Pointers)
			if err != nil {
				return fmt.Errorf("%w: invalid foreign key pointer on constraint %q: %v",
					driver.ErrForeignKeyViolation, fk.Name, err)
			}
			distinct, tuples, err := extractDistinctFKTuples(eval.writtenDocs, ptrs)
			if err != nil {
				return fmt.Errorf("%w: constraint %q on table %q: %v", driver.ErrForeignKeyViolation, fk.Name, table, err)
			}
			if len(distinct) == 0 {
				continue
			}
			found := make(map[string]struct{}, len(distinct))
			batchSize := fkCompositeBatchLimit(len(refCols))
			if batchSize == 0 || batchSize > len(tuples) {
				batchSize = len(tuples)
			}
			for start := 0; start < len(tuples); start += batchSize {
				end := min(start+batchSize, len(tuples))
				chunk := tuples[start:end]
				var sb strings.Builder
				sb.WriteString("SELECT ")
				for i, col := range refCols {
					if i > 0 {
						sb.WriteString(", ")
					}
					sb.WriteString(quoteSQLIdentifier(col))
				}
				sb.WriteString(" FROM ")
				sb.WriteString(quoteSQLIdentifier(fk.RefTable))
				sb.WriteString(" WHERE ")
				params, predErr := appendFKTuplePredicate(&sb, refCols, chunk)
				if predErr != nil {
					return fmt.Errorf("%w: constraint %q on table %q: %v", driver.ErrForeignKeyViolation, fk.Name, table, predErr)
				}
				res, queryErr := exec.queryForMutation(ctx, Query{SQL: sb.String(), Params: params, Class: ClassBatch})
				if queryErr != nil {
					if isCatalogTableNotFound(queryErr) {
						return fmt.Errorf("%w: referenced table %q does not exist", driver.ErrForeignKeyViolation, fk.RefTable)
					}
					return queryErr
				}
				for _, row := range res.Rows {
					if key, ok := rowToCanonicalTupleKey(row, len(refCols)); ok {
						found[key] = struct{}{}
					}
				}
			}
			for _, key := range distinct {
				if _, ok := found[key]; !ok {
					return fmt.Errorf("%w: insert or update on table %q violates foreign key constraint %q referencing %q",
						driver.ErrForeignKeyViolation, table, fk.Name, fk.RefTable)
				}
			}
		}
	}

	// Incoming foreign keys on deleted or updated parent rows.
	refs := snap.referencingForeignKeys(table)
	if len(refs) == 0 {
		return nil
	}
	if len(eval.deletedDocs) > 0 {
		for _, ref := range refs {
			_, refCols := resolveParentRefColumns(snap, table, ref.fk.RefColumns)
			refPtrs, err := compileFKColumnPointers(refCols)
			if err != nil {
				return err
			}
			_, tuples, err := extractDistinctFKTuples(eval.deletedDocs, refPtrs)
			if err != nil {
				return err
			}
			if len(tuples) == 0 {
				continue
			}
			if err := checkStandaloneReferencingChildren(ctx, exec, table, ref, tuples, true); err != nil {
				return err
			}
		}
	}
	if len(eval.parentUpdates) > 0 {
		for _, ref := range refs {
			_, refCols := resolveParentRefColumns(snap, table, ref.fk.RefColumns)
			refPtrs, err := compileFKColumnPointers(refCols)
			if err != nil {
				return err
			}
			seenOld := make(map[string]struct{}, len(eval.parentUpdates))
			tuples := make([][]distribution.Scalar, 0, len(eval.parentUpdates))
			for _, u := range eval.parentUpdates {
				oldTuple, oldFound, err := extractScalarTuple(u.oldDoc, refPtrs)
				if err != nil {
					return err
				}
				if !oldFound {
					continue
				}
				oldKey, err := canonicalScalarTupleKey(oldTuple)
				if err != nil {
					return err
				}
				newTuple, newFound, err := extractScalarTuple(u.newDoc, refPtrs)
				if err != nil {
					return err
				}
				if newFound {
					newKey, err := canonicalScalarTupleKey(newTuple)
					if err != nil {
						return err
					}
					if newKey == oldKey {
						continue
					}
				}
				if _, dup := seenOld[oldKey]; dup {
					continue
				}
				seenOld[oldKey] = struct{}{}
				tuples = append(tuples, oldTuple)
			}
			if len(tuples) == 0 {
				continue
			}
			if err := checkStandaloneReferencingChildren(ctx, exec, table, ref, tuples, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkStandaloneReferencingChildren(
	ctx context.Context,
	exec *Executor,
	parentTable string,
	ref referencingClusterFK,
	tuples [][]distribution.Scalar,
	isDelete bool,
) error {
	batchSize := fkCompositeBatchLimit(len(ref.fk.Columns))
	if batchSize == 0 || batchSize > len(tuples) {
		batchSize = len(tuples)
	}
	for start := 0; start < len(tuples); start += batchSize {
		end := min(start+batchSize, len(tuples))
		chunk := tuples[start:end]
		childCol := "id"
		if len(ref.childPKs) > 0 {
			childCol = unescapePointerColumn(ref.childPKs[0])
		}
		var sb strings.Builder
		sb.WriteString("SELECT ")
		sb.WriteString(quoteSQLIdentifier(childCol))
		sb.WriteString(" FROM ")
		sb.WriteString(quoteSQLIdentifier(ref.childTable))
		sb.WriteString(" WHERE ")
		params, predErr := appendFKTuplePredicate(&sb, ref.fk.Columns, chunk)
		if predErr != nil {
			return predErr
		}
		sb.WriteString(" LIMIT 1")
		res, err := exec.queryForMutation(ctx, Query{SQL: sb.String(), Params: params, Class: ClassBatch})
		if err != nil {
			return err
		}
		if len(res.Rows) == 0 {
			continue
		}
		action := ref.fk.OnUpdate
		if isDelete {
			action = ref.fk.OnDelete
		}
		if action == sqlast.ReferentialCascade || action == sqlast.ReferentialSetNull {
			return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q (cross-table %s requires distributed transactions)",
				driver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable, action.String())
		}
		return fmt.Errorf("%w: update or delete on table %q violates foreign key constraint %q on table %q",
			driver.ErrForeignKeyViolation, parentTable, ref.fk.Name, ref.childTable)
	}
	return nil
}

type mergeRowOp uint8

const (
	mergeRowInsert mergeRowOp = iota
	mergeRowUpdate
	mergeRowDelete
)

type mergeRowAction struct {
	op           mergeRowOp
	groupID      uint64
	key          []byte
	pk           string
	pkOrderedKey []byte
	oldDoc       []byte
	newDoc       []byte
}

type mergeEvalResult struct {
	actions       []mergeRowAction
	writtenDocs   [][]byte
	deletedDocs   [][]byte
	parentUpdates []parentUpdateDocs
	stats         mergeExecStats
}

func evaluateClusterMerge(
	ctx context.Context,
	snap *Snapshot,
	env driver.ExprEnv,
	plan *preparedMergePlan,
	targetRows []distributedCandidateRow,
	sourceDocs [][]byte,
	args []any,
	execOpts query.ExecOptions,
) (*mergeEvalResult, error) {
	m := plan.merge
	table := m.TargetTable
	pkPointers, _, maxDocBytes := tableMetaFromSnapshot(snap, table)
	constraints := snap.declaredTableConstraints(table)
	rowActions := constraints.HasRowActions()
	schema := snap.declaredTableSchema(table)
	hasOutgoingFKs := len(constraints.ForeignKeys()) != 0
	hasReferencingFKs := len(snap.referencingForeignKeys(table)) != 0
	wantReturning := plan.returningStmt != nil

	// Build in-memory store.Database for ON join_cond matching against the
	// immutable pre-MERGE target snapshot.
	var memDB store.Database
	targetCol, err := memDB.CreateTable(plan.targetAlias, store.Options{})
	if err != nil {
		return nil, err
	}
	sourceCol, err := memDB.CreateTable(plan.sourceAlias, store.Options{})
	if err != nil {
		return nil, err
	}
	targetByPK := make(map[string]distributedCandidateRow, len(targetRows))
	liveDocsByPK := make(map[string][]byte, len(targetRows))
	for i, row := range targetRows {
		if _, err := targetCol.Put(strconv.Itoa(i), row.doc); err != nil {
			return nil, err
		}
		_, pkKey, pkErr := extractDistributedPrimaryKey(row.doc, pkPointers)
		if pkErr != nil {
			return nil, pkErr
		}
		canonPK := pkKey[1:]
		targetByPK[canonPK] = row
		liveDocsByPK[canonPK] = row.doc
	}

	var exec query.Exec
	exec.Options = execOpts
	exec.Options.Sequences = env.Sequences
	exec.Options.Clock = env.Clock
	defer exec.Release()

	affectedTargetKeys := make(map[string]struct{})
	out := &mergeEvalResult{}
	onArgs := sliceMergeArgs(args, m.OnParamBase, m.OnParamCount)

	for _, srcDoc := range sourceDocs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if execOpts.Cancel != nil && execOpts.Cancel.Canceled() {
			return nil, query.ErrCanceled
		}
		if _, err := sourceCol.Put("0", srcDoc); err != nil {
			return nil, err
		}
		memSnap := memDB.Snapshot()
		onSrc := query.FromDatabase(memSnap, plan.targetAlias)
		cur, err := plan.onStmt.RunInto(&exec, onSrc, onArgs)
		if err != nil {
			return nil, err
		}
		type matchedTarget struct {
			row     distributedCandidateRow
			canonPK string
		}
		var matchedTargets []matchedTarget
		for cur.Next() {
			raw := cur.Cell(0).JSON()
			_, pkKey, pkErr := extractDistributedPrimaryKey(raw, pkPointers)
			if pkErr != nil {
				return nil, pkErr
			}
			canonPK := pkKey[1:]
			row, found := targetByPK[canonPK]
			if !found {
				cp := make([]byte, len(raw))
				copy(cp, raw)
				row = distributedCandidateRow{pk: pkKey, doc: cp}
			}
			matchedTargets = append(matchedTargets, matchedTarget{row: row, canonPK: canonPK})
		}

		if len(matchedTargets) > 0 {
			for _, mt := range matchedTargets {
				targetRow := mt.row
				targetCanonPK := mt.canonPK
				var pairDB store.Database
				pTarget, err := pairDB.CreateTable(plan.targetAlias, store.Options{})
				if err != nil {
					return nil, err
				}
				pSource, err := pairDB.CreateTable(plan.sourceAlias, store.Options{})
				if err != nil {
					return nil, err
				}
				if _, err := pTarget.Put("0", targetRow.doc); err != nil {
					return nil, err
				}
				if _, err := pSource.Put("0", srcDoc); err != nil {
					return nil, err
				}
				pairSrc := query.FromDatabase(pairDB.Snapshot(), plan.targetAlias)

				for ci := range m.Clauses {
					cl := &m.Clauses[ci]
					pc := &plan.clauses[ci]
					if !cl.Matched {
						continue
					}
					if pc.condStmt != nil {
						condArgs := sliceMergeArgs(args, cl.CondParamBase, cl.CondParamCount)
						ccur, cerr := pc.condStmt.RunInto(&exec, pairSrc, condArgs)
						if cerr != nil {
							return nil, cerr
						}
						if !ccur.Next() {
							continue
						}
					}

					// First matching WHEN MATCHED clause wins.
					switch cl.Action {
					case sqlast.MergeActionDoNothing:
						// No-op: does not affect row count or cardinality.

					case sqlast.MergeActionDelete:
						if _, dup := affectedTargetKeys[targetCanonPK]; dup {
							return nil, driver.ErrMergeCardinality
						}
						affectedTargetKeys[targetCanonPK] = struct{}{}
						pkOrderedKey, _, pkErr := extractDistributedPrimaryKey(targetRow.doc, pkPointers)
						if pkErr != nil {
							return nil, pkErr
						}
						if rowActions {
							if _, err := constraints.BeforeImages(nil, targetRow.doc, sqlast.TriggerDelete, maxDocBytes); err != nil {
								return nil, err
							}
						}
						delete(liveDocsByPK, targetCanonPK)
						out.actions = append(out.actions, mergeRowAction{
							op:           mergeRowDelete,
							groupID:      targetRow.groupID,
							key:          targetRow.key,
							pk:           targetRow.pk,
							pkOrderedKey: pkOrderedKey,
							oldDoc:       targetRow.doc,
						})
						if hasReferencingFKs {
							out.deletedDocs = append(out.deletedDocs, targetRow.doc)
						}
						if wantReturning {
							out.stats.returningDocs = append(out.stats.returningDocs, targetRow.doc)
						}
						out.stats.affected++
						out.stats.deleted++

					case sqlast.MergeActionUpdate:
						if _, dup := affectedTargetKeys[targetCanonPK]; dup {
							return nil, driver.ErrMergeCardinality
						}
						affectedTargetKeys[targetCanonPK] = struct{}{}
						newDoc, updErr := materializeClusterMergeUpdateDoc(
							&exec, pairSrc, targetRow.doc, cl, pc, args, maxDocBytes, constraints, env,
						)
						if updErr != nil {
							return nil, updErr
						}
						if rowActions {
							if newDoc, updErr = constraints.BeforeImages(newDoc, targetRow.doc, sqlast.TriggerUpdate, maxDocBytes); updErr != nil {
								return nil, updErr
							}
						}
						if constraints.HasGenerated() {
							newDoc, updErr = constraints.ApplyGenerated(newDoc, maxDocBytes)
							if updErr != nil {
								return nil, updErr
							}
						}
						newDoc, updErr = vibejson.AppendCanonicalize(nil, newDoc)
						if updErr != nil {
							return nil, updErr
						}
						if err := validateClusterDocumentSchema(schema, newDoc); err != nil {
							return nil, err
						}
						if constraints.HasChecks() {
							if err := constraints.ValidateCheck(newDoc, sqlClockFrom(ctx)); err != nil {
								return nil, err
							}
						}
						newOrderedKey, _, pkErr := extractDistributedPrimaryKey(newDoc, pkPointers)
						if pkErr != nil {
							return nil, pkErr
						}
						newCanonPK := byteview.String(newOrderedKey)
						if newCanonPK != targetCanonPK {
							return nil, driver.ErrUpdatePrimaryKey
						}
						liveDocsByPK[targetCanonPK] = newDoc
						out.actions = append(out.actions, mergeRowAction{
							op:           mergeRowUpdate,
							groupID:      targetRow.groupID,
							key:          targetRow.key,
							pk:           targetRow.pk,
							pkOrderedKey: newOrderedKey,
							oldDoc:       targetRow.doc,
							newDoc:       newDoc,
						})
						if hasOutgoingFKs {
							out.writtenDocs = append(out.writtenDocs, newDoc)
						}
						if hasReferencingFKs {
							out.parentUpdates = append(out.parentUpdates, parentUpdateDocs{
								oldDoc: targetRow.doc,
								newDoc: newDoc,
							})
						}
						if wantReturning {
							out.stats.returningDocs = append(out.stats.returningDocs, newDoc)
						}
						out.stats.affected++
						out.stats.updated++
					}
					break
				}
			}
			continue
		}

		// WHEN NOT MATCHED: sourceCol already holds {"0": srcDoc} in memSnap.
		srcOnly := query.FromDatabase(memSnap, plan.sourceAlias)
		for ci := range m.Clauses {
			cl := &m.Clauses[ci]
			pc := &plan.clauses[ci]
			if cl.Matched {
				continue
			}
			if pc.condStmt != nil {
				condArgs := sliceMergeArgs(args, cl.CondParamBase, cl.CondParamCount)
				ccur, cerr := pc.condStmt.RunInto(&exec, srcOnly, condArgs)
				if cerr != nil {
					return nil, cerr
				}
				if !ccur.Next() {
					continue
				}
			}

			// First matching WHEN NOT MATCHED clause wins.
			switch cl.Action {
			case sqlast.MergeActionDoNothing:
				// No-op: does not affect row count.

			case sqlast.MergeActionInsert:
				doc, insErr := materializeClusterMergeInsertDoc(
					&exec, srcOnly, cl, pc, args, maxDocBytes,
				)
				if insErr != nil {
					return nil, insErr
				}
				if constraints.HasDefaults() {
					doc, insErr = constraints.ApplyDefaultsWithIdentity(doc, maxDocBytes, sqlast.InsertOverridingNone, env)
					if insErr != nil {
						return nil, insErr
					}
				}
				if rowActions {
					if doc, insErr = constraints.BeforeRow(doc, sqlast.TriggerInsert, maxDocBytes); insErr != nil {
						return nil, insErr
					}
				}
				doc, insErr = vibejson.AppendCanonicalize(nil, doc)
				if insErr != nil {
					return nil, insErr
				}
				if len(doc) > maxDocBytes {
					return nil, durable.ErrDocumentTooLarge
				}
				if err := validateClusterDocumentSchema(schema, doc); err != nil {
					return nil, err
				}
				if constraints.HasChecks() {
					if err := constraints.ValidateCheck(doc, sqlClockFrom(ctx)); err != nil {
						return nil, err
					}
				}
				pkOrderedKey, pkKey, pkErr := extractDistributedPrimaryKey(doc, pkPointers)
				if pkErr != nil {
					return nil, pkErr
				}
				canonPK := pkKey[1:]
				if _, exists := liveDocsByPK[canonPK]; exists {
					return nil, driver.ErrDuplicatePrimaryKey
				}
				liveDocsByPK[canonPK] = doc
				out.actions = append(out.actions, mergeRowAction{
					op:           mergeRowInsert,
					pk:           pkKey,
					pkOrderedKey: pkOrderedKey,
					newDoc:       doc,
				})
				if hasOutgoingFKs {
					out.writtenDocs = append(out.writtenDocs, doc)
				}
				if wantReturning {
					out.stats.returningDocs = append(out.stats.returningDocs, doc)
				}
				out.stats.affected++
				out.stats.inserted++
			}
			break
		}
	}

	// Enforce declared UNIQUE constraints and ready UNIQUE indexes over final live rows.
	if err := validateMergeUniqueConstraints(snap, table, liveDocsByPK); err != nil {
		return nil, err
	}

	return out, nil
}

func materializeClusterMergeUpdateDoc(
	exec *query.Exec,
	pairSrc query.Source,
	targetDoc []byte,
	cl *sqlast.MergeWhenClause,
	pc *preparedMergeClause,
	args []any,
	maxDocBytes int,
	constraints *driver.ClusterTableConstraints,
	env driver.ExprEnv,
) ([]byte, error) {
	if pc.projStmt == nil {
		return driver.ApplyColumnAssignmentsWithDefaults(targetDoc, pc.synthUpdates, nil, maxDocBytes, constraints, env)
	}
	actArgs := sliceMergeArgs(args, cl.ActionParamBase, cl.ActionParamCount)
	pcur, perr := pc.projStmt.RunInto(exec, pairSrc, actArgs)
	if perr != nil {
		return nil, perr
	}
	if !pcur.Next() {
		return nil, errors.New("vibedb: MERGE UPDATE projection returned no row")
	}
	evalArgs := make([]any, pc.nonDef)
	var jsonPatchCols []string
	var jsonPatchVals [][]byte
	hasComplex := false
	for vi := 0; vi < pc.nonDef; vi++ {
		cell := pcur.Cell(vi)
		if isMergeContainerCell(cell) {
			hasComplex = true
		}
		evalArgs[vi] = mergeCellToGoValue(cell, maxDocBytes)
	}
	if !hasComplex {
		return driver.ApplyColumnAssignmentsWithDefaults(targetDoc, pc.synthUpdates, evalArgs, maxDocBytes, constraints, env)
	}

	// Apply DEFAULT and scalar assignments first, then patch JSON object/array fields.
	var scalarAssigns []sqlast.UpdateAssignment
	var scalarArgs []any
	vi := 0
	for j := range cl.Assignments {
		a := &cl.Assignments[j]
		if a.IsDefault {
			scalarAssigns = append(scalarAssigns, sqlast.UpdateAssignment{
				Column: a.Column,
				Value:  sqlast.Operand{Kind: sqlast.OperandDefault},
				Pos:    a.Pos,
			})
			continue
		}
		cell := pcur.Cell(vi)
		vi++
		if isMergeContainerCell(cell) {
			jsonPatchCols = append(jsonPatchCols, a.Column)
			jsonPatchVals = append(jsonPatchVals, append([]byte(nil), cell.JSON()...))
		} else {
			scalarAssigns = append(scalarAssigns, sqlast.UpdateAssignment{
				Column: a.Column,
				Value:  sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: len(scalarArgs)},
				Pos:    a.Pos,
			})
			scalarArgs = append(scalarArgs, mergeCellToGoValue(cell, maxDocBytes))
		}
	}
	doc := targetDoc
	var err error
	if len(scalarAssigns) > 0 {
		doc, err = driver.ApplyColumnAssignmentsWithDefaults(doc, scalarAssigns, scalarArgs, maxDocBytes, constraints, env)
		if err != nil {
			return nil, err
		}
	}
	return patchMergeJSONMembers(doc, jsonPatchCols, jsonPatchVals, maxDocBytes)
}

func materializeClusterMergeInsertDoc(
	exec *query.Exec,
	srcOnly query.Source,
	cl *sqlast.MergeWhenClause,
	pc *preparedMergeClause,
	args []any,
	maxDocBytes int,
) ([]byte, error) {
	if cl.DefaultValues {
		return []byte("{}"), nil
	}
	var rawVals [][]byte
	if pc.projStmt != nil {
		actArgs := sliceMergeArgs(args, cl.ActionParamBase, cl.ActionParamCount)
		pcur, perr := pc.projStmt.RunInto(exec, srcOnly, actArgs)
		if perr != nil {
			return nil, perr
		}
		if !pcur.Next() {
			return nil, errors.New("vibedb: MERGE INSERT projection returned no row")
		}
		rawVals = make([][]byte, pc.nonDef)
		for vi := 0; vi < pc.nonDef; vi++ {
			rawVals[vi] = canonicalMergeCellJSON(pcur.Cell(vi), maxDocBytes)
		}
	}

	out := make([]byte, 0, 128)
	out = append(out, '{')
	wrote := 0
	vi := 0
	for j, colName := range pc.insertCols {
		if j < len(cl.ValueIsDefault) && cl.ValueIsDefault[j] {
			continue
		}
		if wrote > 0 {
			out = append(out, ',')
		}
		out = appendMergeJSONString(out, colName)
		out = append(out, ':')
		if vi < len(rawVals) {
			out = append(out, rawVals[vi]...)
		} else {
			out = append(out, "null"...)
		}
		vi++
		wrote++
	}
	out = append(out, '}')
	if len(out) > maxDocBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

func validateClusterDocumentSchema(schema *store.Schema, doc []byte) error {
	if schema == nil {
		return nil
	}
	entries := make([]vibejson.IndexEntry, 64)
	idx, err := vibejson.BuildIndex(doc, entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(doc)
		if reqErr != nil {
			return reqErr
		}
		entries = make([]vibejson.IndexEntry, needed)
		idx, err = vibejson.BuildIndex(doc, entries)
	}
	if err != nil {
		return err
	}
	return schema.ValidateIndex(idx)
}

func validateMergeUniqueConstraints(snap *Snapshot, table string, liveDocsByPK map[string][]byte) error {
	if snap == nil || len(liveDocsByPK) <= 1 {
		return nil
	}
	var uniqueSpecs [][]string
	seenSpec := make(map[string]struct{})
	addSpec := func(paths []string) {
		if len(paths) == 0 {
			return
		}
		sig := strings.Join(paths, "\x00")
		if _, dup := seenSpec[sig]; dup {
			return
		}
		seenSpec[sig] = struct{}{}
		uniqueSpecs = append(uniqueSpecs, paths)
	}
	for _, uc := range snap.declaredTableUniqueConstraints(table) {
		addSpec(uc)
	}
	indexes := snap.Indexes(table)
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		idx, ok := indexes.At(ordinal)
		if !ok || !idx.Ready() || idx.Flags&IndexUnique == 0 {
			continue
		}
		paths := make([]string, int(idx.PathCount))
		copy(paths, idx.Paths[:idx.PathCount])
		addSpec(paths)
	}
	if len(uniqueSpecs) == 0 {
		return nil
	}

	var keyBuf []byte
	for _, paths := range uniqueSpecs {
		ptrs := make([]vibejson.CompiledPointer, len(paths))
		for i, p := range paths {
			cp, err := vibejson.CompilePointer(p)
			if err != nil {
				return err
			}
			ptrs[i] = cp
		}
		seen := make(map[string]struct{}, len(liveDocsByPK))
		for _, doc := range liveDocsByPK {
			keyBuf = keyBuf[:0]
			hasNull := false
			for _, ptr := range ptrs {
				val, found, err := extractUniqueComponentKey(doc, ptr)
				if err != nil {
					return err
				}
				if !found {
					hasNull = true
					break
				}
				var lenHdr [4]byte
				binary.BigEndian.PutUint32(lenHdr[:], uint32(len(val)))
				keyBuf = append(keyBuf, lenHdr[:]...)
				keyBuf = append(keyBuf, val...)
			}
			if hasNull {
				continue
			}
			k := string(keyBuf)
			if _, dup := seen[k]; dup {
				return fmt.Errorf("%w: duplicate key value violates unique constraint on table %q", driver.ErrUniqueConstraint, table)
			}
			seen[k] = struct{}{}
		}
	}
	return nil
}

func extractUniqueComponentKey(doc []byte, ptr vibejson.CompiledPointer) (string, bool, error) {
	entries := make([]vibejson.IndexEntry, 64)
	idx, err := vibejson.BuildIndex(doc, entries)
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(doc)
		if reqErr != nil {
			return "", false, reqErr
		}
		entries = make([]vibejson.IndexEntry, needed)
		idx, err = vibejson.BuildIndex(doc, entries)
	}
	if err != nil {
		return "", false, err
	}
	node, found, err := idx.Root().PointerCompiled(ptr)
	if err != nil || !found {
		return "", false, err
	}
	raw := node.Raw()
	switch raw.Kind() {
	case jsondoc.Null:
		return "", false, nil
	case jsondoc.Bool:
		b, ok := raw.Bool()
		if !ok {
			return "", false, nil
		}
		if b {
			return "b:1", true, nil
		}
		return "b:0", true, nil
	case jsondoc.String:
		if text, ok := raw.StringBytes(); ok {
			return "s:" + string(text), true, nil
		}
		if decoded, ok, decErr := raw.AppendText(nil); decErr == nil && ok {
			return "s:" + string(decoded), true, nil
		}
		return "s:" + string(raw.Src), true, nil
	case jsondoc.Number:
		if numText, ok := raw.NumberText(); ok {
			if sc, nErr := distribution.NewNumber(numText); nErr == nil {
				return canonicalScalarKey(sc), true, nil
			}
			return "n:" + numText, true, nil
		}
		return "n:" + string(raw.Src), true, nil
	default:
		return "j:" + string(raw.Src), true, nil
	}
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

func isDirectMergeValues(tree *sqlast.SelectStmt) *sqlast.SetValuesOperand {
	if tree == nil || tree.Set == nil || tree.Set.Root == nil ||
		tree.Set.Root.Kind != sqlast.SetValuesExpr || tree.Set.Root.Values == nil ||
		tree.Set.Root.Tail != nil || len(tree.OrderBy) != 0 || tree.Limit != nil || tree.Offset != nil {
		return nil
	}
	return tree.Set.Root.Values
}

func materializeMergeValuesSource(
	values *sqlast.SetValuesOperand,
	srcArgs []any,
	overrideCols []string,
) ([][]byte, error) {
	if values == nil || len(values.Rows) == 0 {
		return nil, nil
	}
	width := len(values.Rows[0].Values)
	var cols []string
	if len(overrideCols) > 0 {
		if len(overrideCols) != width {
			return nil, fmt.Errorf("vibedb: MERGE USING source has %d columns but alias lists %d columns", width, len(overrideCols))
		}
		cols = overrideCols
	} else {
		cols = make([]string, width)
		for i := range width {
			cols[i] = "column" + strconv.Itoa(i+1)
		}
	}
	docs := make([][]byte, 0, len(values.Rows))
	for _, row := range values.Rows {
		out := make([]byte, 0, 128)
		out = append(out, '{')
		for i, v := range row.Values {
			if i > 0 {
				out = append(out, ',')
			}
			out = appendMergeJSONString(out, cols[i])
			out = append(out, ':')
			if v.Null {
				out = append(out, "null"...)
				continue
			}
			switch v.Operand.Kind {
			case sqlast.OperandBool:
				if v.Operand.Bool {
					out = append(out, "true"...)
				} else {
					out = append(out, "false"...)
				}
			case sqlast.OperandNumber:
				out = append(out, v.Operand.Text...)
			case sqlast.OperandString:
				out = appendMergeJSONString(out, v.Operand.Text)
			case sqlast.OperandParam:
				if v.Operand.Ordinal < 0 || v.Operand.Ordinal >= len(srcArgs) {
					return nil, ErrPlanParameters
				}
				var err error
				out, err = appendMergeGoArgJSON(out, srcArgs[v.Operand.Ordinal])
				if err != nil {
					return nil, err
				}
			default:
				out = append(out, "null"...)
			}
		}
		out = append(out, '}')
		docs = append(docs, out)
	}
	return docs, nil
}

func appendMergeGoArgJSON(dst []byte, value any) ([]byte, error) {
	switch v := value.(type) {
	case *string:
		if v == nil {
			value = nil
		} else {
			value = *v
		}
	case *[]byte:
		if v == nil {
			value = nil
		} else {
			value = *v
		}
	case *bool:
		if v == nil {
			value = nil
		} else {
			value = *v
		}
	case *int64:
		if v == nil {
			value = nil
		} else {
			value = *v
		}
	case *float64:
		if v == nil {
			value = nil
		} else {
			value = *v
		}
	case *query.Number:
		if v == nil {
			value = nil
		} else {
			value = *v
		}
	}
	switch v := value.(type) {
	case nil:
		return append(dst, "null"...), nil
	case bool:
		if v {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	case int:
		return strconv.AppendInt(dst, int64(v), 10), nil
	case int32:
		return strconv.AppendInt(dst, int64(v), 10), nil
	case int64:
		return strconv.AppendInt(dst, v, 10), nil
	case uint64:
		return strconv.AppendUint(dst, v, 10), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("gateway: non-finite numeric parameter %v", v)
		}
		return strconv.AppendFloat(dst, v, 'g', -1, 64), nil
	case query.Number:
		return append(dst, v...), nil
	case string:
		return appendMergeJSONString(dst, v), nil
	case []byte:
		return appendMergeJSONString(dst, string(v)), nil
	default:
		return nil, fmt.Errorf("gateway: unsupported MERGE VALUES parameter %T", value)
	}
}

func materializeMergeSourceCursor(
	cursor query.Cursor,
	cols []string,
	overrideCols []string,
) ([][]byte, error) {
	if len(overrideCols) > 0 {
		if len(cols) != len(overrideCols) {
			return nil, fmt.Errorf("vibedb: MERGE USING source has %d columns but alias lists %d columns", len(cols), len(overrideCols))
		}
		cols = overrideCols
	}
	unwrapDoc := len(overrideCols) == 0 && len(cols) == 1 && (cols[0] == "*" || cols[0] == sqlast.DocumentColumn)
	var docs [][]byte
	for cursor.Next() {
		if unwrapDoc {
			cell := cursor.Cell(0)
			if !cell.IsNull() {
				raw := cell.JSON()
				if len(raw) > 0 && raw[0] == '{' {
					cp := make([]byte, len(raw))
					copy(cp, raw)
					docs = append(docs, cp)
					continue
				}
			}
		}
		out := make([]byte, 0, 128)
		out = append(out, '{')
		for i, col := range cols {
			if i > 0 {
				out = append(out, ',')
			}
			out = appendMergeJSONString(out, col)
			out = append(out, ':')
			cell := cursor.Cell(i)
			if cell.IsNull() {
				out = append(out, "null"...)
			} else {
				out = append(out, cell.JSON()...)
			}
		}
		out = append(out, '}')
		docs = append(docs, out)
	}
	return docs, nil
}

func remapSourceTableDocColumns(snap *Snapshot, table string, doc []byte, aliasCols []string) ([]byte, error) {
	info, ok := snap.declaredTableInfo(table)
	if !ok || len(info.Columns) == 0 {
		return nil, fmt.Errorf("vibedb: MERGE USING column alias list on table %q requires a declared schema", table)
	}
	var srcCols []string
	for _, col := range info.Columns {
		name := strings.TrimPrefix(col.Path, "/")
		if name != "" && !strings.Contains(name, "/") {
			srcCols = append(srcCols, name)
		}
	}
	if len(srcCols) != len(aliasCols) {
		return nil, fmt.Errorf("vibedb: MERGE USING source table %q has %d columns but alias lists %d columns", table, len(srcCols), len(aliasCols))
	}
	parsed, err := vibejson.ParseOptions(doc, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, err
	}
	root := parsed.Node()
	out := make([]byte, 0, len(doc)+32)
	out = append(out, '{')
	for i, srcCol := range srcCols {
		if i > 0 {
			out = append(out, ',')
		}
		out = appendMergeJSONString(out, aliasCols[i])
		out = append(out, ':')
		if node, exists := root.Get(srcCol); exists {
			out = append(out, node.Raw().Src...)
		} else {
			out = append(out, "null"...)
		}
	}
	out = append(out, '}')
	return out, nil
}

func patchMergeJSONMembers(doc []byte, cols []string, vals [][]byte, maxBytes int) ([]byte, error) {
	parsed, err := vibejson.ParseOptions(doc, vibejson.Options{ZeroCopy: true})
	if err != nil {
		return nil, err
	}
	iter, ok := parsed.Node().ObjectIter()
	if !ok {
		return nil, errors.New("vibedb: target row is not a JSON object")
	}
	replaceIdx := make(map[string]int, len(cols))
	for i, c := range cols {
		replaceIdx[c] = i
	}
	written := make([]bool, len(cols))
	out := make([]byte, 0, len(doc)+64)
	out = append(out, '{')
	wrote := 0
	for {
		k, v, more := iter.NextRaw()
		if !more {
			break
		}
		if wrote > 0 {
			out = append(out, ',')
		}
		var keyName string
		if raw, clean := k.StringBytes(); clean {
			keyName = string(raw)
		} else if dec, ok, _ := k.AppendText(nil); ok {
			keyName = string(dec)
		}
		out = k.AppendJSON(out)
		out = append(out, ':')
		if idx, hit := replaceIdx[keyName]; hit {
			out = append(out, vals[idx]...)
			written[idx] = true
		} else {
			out = v.AppendJSON(out)
		}
		wrote++
	}
	for i, c := range cols {
		if written[i] {
			continue
		}
		if wrote > 0 {
			out = append(out, ',')
		}
		out = appendMergeJSONString(out, c)
		out = append(out, ':')
		out = append(out, vals[i]...)
		wrote++
	}
	out = append(out, '}')
	if len(out) > maxBytes {
		return nil, durable.ErrDocumentTooLarge
	}
	return out, nil
}

func isMergeContainerCell(cell query.Cell) bool {
	if cell.IsNull() {
		return false
	}
	switch cell.Kind() {
	case query.TypeBool, query.TypeNumber, query.TypeString:
		return false
	default:
		return true
	}
}

func mergeCellToGoValue(cell query.Cell, maxDocBytes int) any {
	if cell.IsNull() {
		return nil
	}
	switch cell.Kind() {
	case query.TypeBool:
		b, _ := cell.Bool()
		return b
	case query.TypeString:
		if s, ok := cell.Text(); ok {
			return s
		}
		return cell.String()
	case query.TypeNumber:
		raw := cell.JSON()
		if integer, ok := canonicalMergeInteger(raw, maxDocBytes); ok {
			if v, err := strconv.ParseInt(string(integer), 10, 64); err == nil {
				return v
			}
			return query.Number(string(integer))
		}
		return query.Number(string(raw))
	default:
		return string(cell.JSON())
	}
}

func canonicalMergeCellJSON(cell query.Cell, maxDocBytes int) []byte {
	if cell.IsNull() {
		return []byte("null")
	}
	raw := cell.JSON()
	if cell.Kind() == query.TypeNumber {
		if integer, ok := canonicalMergeInteger(raw, maxDocBytes); ok {
			return integer
		}
	}
	cp := make([]byte, len(raw))
	copy(cp, raw)
	return cp
}

// canonicalMergeInteger converts an exact JSON number whose mathematical value
// is integral (e.g., "1.2e1" from the scalar engine) into exponent-free integer
// digits ("12") required by INTEGER schema validation.
func canonicalMergeInteger(value []byte, maxBytes int) ([]byte, bool) {
	if len(value) == 0 || maxBytes <= 0 {
		return nil, false
	}
	index := 0
	negative := false
	if value[index] == '-' {
		negative = true
		index++
		if index == len(value) {
			return nil, false
		}
	}
	integerStart := index
	for index < len(value) && value[index] >= '0' && value[index] <= '9' {
		index++
	}
	integerEnd := index
	if integerEnd == integerStart {
		return nil, false
	}
	fractionStart, fractionEnd := index, index
	if index < len(value) && value[index] == '.' {
		index++
		fractionStart = index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		fractionEnd = index
		if fractionEnd == fractionStart {
			return nil, false
		}
	}
	var exponent int64
	if index < len(value) && (value[index] == 'e' || value[index] == 'E') {
		index++
		start := index
		if index < len(value) && (value[index] == '+' || value[index] == '-') {
			index++
		}
		digits := index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		if index == digits {
			return nil, false
		}
		parsed, err := strconv.ParseInt(string(value[start:index]), 10, 64)
		if err != nil {
			return nil, false
		}
		exponent = parsed
	}
	if index != len(value) {
		return nil, false
	}
	fractionDigits := fractionEnd - fractionStart
	if exponent < math.MinInt64+int64(fractionDigits) {
		return nil, false
	}
	scale := exponent - int64(fractionDigits)
	totalDigits := integerEnd - integerStart + fractionDigits
	digitAt := func(ordinal int) byte {
		integerDigits := integerEnd - integerStart
		if ordinal < integerDigits {
			return value[integerStart+ordinal]
		}
		return value[fractionStart+ordinal-integerDigits]
	}
	nonzero := false
	for ordinal := 0; ordinal < totalDigits; ordinal++ {
		if digitAt(ordinal) != '0' {
			nonzero = true
			break
		}
	}
	if !nonzero {
		return []byte{'0'}, true
	}
	outputDigits := totalDigits
	zeros := int64(0)
	if scale < 0 {
		if scale == math.MinInt64 {
			return nil, false
		}
		remove := -scale
		if remove >= int64(totalDigits) {
			return nil, false
		}
		outputDigits -= int(remove)
		for ordinal := outputDigits; ordinal < totalDigits; ordinal++ {
			if digitAt(ordinal) != '0' {
				return nil, false
			}
		}
	} else {
		zeros = scale
	}
	first := 0
	for first < outputDigits && digitAt(first) == '0' {
		first++
	}
	if first == outputDigits {
		return []byte{'0'}, true
	}
	width := int64(outputDigits-first) + zeros
	if negative {
		width++
	}
	if width <= 0 || width > int64(maxBytes) || width > int64(^uint(0)>>1) {
		return nil, false
	}
	integer := make([]byte, 0, int(width))
	if negative {
		integer = append(integer, '-')
	}
	for ordinal := first; ordinal < outputDigits; ordinal++ {
		integer = append(integer, digitAt(ordinal))
	}
	for ; zeros > 0; zeros-- {
		integer = append(integer, '0')
	}
	return integer, true
}

func appendMergeJSONString(dst []byte, s string) []byte {
	raw, err := vibejson.Marshal(&s)
	if err != nil {
		return strconv.AppendQuote(dst, s)
	}
	return append(dst, raw...)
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

func prepareMergeSubStatement(sqlText string, hints []query.ParameterType, columns sqlast.ColumnTypeResolver, params []sqlast.SQLType, now time.Time) (*query.Statement, error) {
	tree, err := driver.ParseTypedSelect(sqlText, columns, params, now, nil)
	if err != nil {
		return nil, err
	}
	if len(hints) == 0 {
		return query.PrepareParsedStatement(sqlText, tree)
	}
	return query.PrepareParsedStatementWithParameterTypes(sqlText, tree, hints)
}
