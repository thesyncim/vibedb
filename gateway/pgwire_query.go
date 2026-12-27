package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

func (s *postgresSession) Prepare(ctx context.Context, text string) (pgwire.BackendStatement, error) {
	return s.prepare(ctx, text, nil)
}

// prepareFollowingCatalog prepares against the views and statistics the
// current catalog head lists. A relation another gateway just created as a
// view is a catalog miss: refresh once and prepare again.
func (s *postgresSession) prepareFollowingCatalog(ctx context.Context, text string, parameterTypes []driver.ParamType) (pgwire.BackendStatement, error) {
	b := s.backend
	b.syncCatalogObjects()
	stmt, err := s.prepareCurrentViews(ctx, text, parameterTypes)
	if err == nil || !b.catalogObjectsFollowed() || !undefinedRelation(err) {
		return stmt, err
	}
	before := b.viewRegistry().currentGeneration()
	b.refreshCatalogObjects(ctx)
	if b.viewRegistry().currentGeneration() == before {
		return stmt, err
	}
	return s.prepareCurrentViews(ctx, text, parameterTypes)
}

func undefinedRelation(err error) bool {
	if errors.Is(err, ErrTableNotPlaced) {
		return true
	}
	var coded interface{ SQLState() string }
	return errors.As(err, &coded) && coded.SQLState() == "42P01"
}

func (s *postgresSession) PrepareWithParameterTypes(
	ctx context.Context,
	text string,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	return s.prepare(ctx, text, parameterTypes)
}

func (s *postgresSession) prepare(
	ctx context.Context,
	text string,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	return s.prepareFollowingCatalog(ctx, text, parameterTypes)
}

func reprepareVirtualSelect(expanded string, queryParameterTypes []query.ParameterType) (*query.Statement, *sqlast.SelectStmt, bool) {
	var p sqlast.Parser
	var parsed sqlast.Statement
	if err := p.ParseStatement(&parsed, expanded); err != nil || parsed.Kind != sqlast.KindSelect || parsed.Select == nil {
		return nil, nil, false
	}
	var (
		compiled *query.Statement
		err      error
	)
	if len(queryParameterTypes) == 0 {
		compiled, err = query.PrepareParsedStatement(expanded, parsed.Select)
	} else {
		compiled, err = query.PrepareParsedStatementWithParameterTypes(expanded, parsed.Select, queryParameterTypes)
	}
	if err != nil {
		return nil, nil, false
	}
	return compiled, parsed.Select, true
}

func (s *postgresSession) prepareStatement(
	ctx context.Context,
	text string,
	parameterTypes []driver.ParamType,
) (pgwire.BackendStatement, error) {
	if s.state == driver.SessionClosed {
		return nil, driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return nil, driver.ErrTransactionFailed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !s.hasActiveTempTables() {
		if cached := s.takeCachedRead(text, parameterTypes); cached != nil {
			s.usedViews = cached.usedViews
			return cached, nil
		}
		if !s.backend.rbacEnabled() {
			if cached := s.takeCachedWrite(text, parameterTypes); cached != nil {
				return cached, nil
			}
		}
	}
	// Wire request storage may be reused after this call. The compiled tree and
	// retained routing must share an owned, immutable SQL identity. Cache hits
	// above already own their text and need no additional copy.
	text = strings.Clone(text)
	if cmd, ok, err := driver.ParsePortalCommand(text); err != nil {
		return nil, err
	} else if ok {
		return s.preparePortal(cmd)
	}
	cacheText := text
	if rewritten, ok := rewriteInfoSchemaSequencesSQL(text); ok {
		text = rewritten
	}
	var parser sqlast.Parser
	var parsed sqlast.Statement
	var snapshot *Snapshot
	if s.txDDL == nil && !s.hasActiveTempTables() && s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		snapshot = s.backend.Executor.catalog.Current()
	}
	snapshot, err := s.parseStatement(ctx, &parser, &parsed, text, snapshot)
	if err != nil {
		return nil, err
	}
	queryParameterTypes, err := postgresQueryParameterTypes(parameterTypes, parsed.Params())
	if err != nil {
		return nil, err
	}
	if parsed.Kind == sqlast.KindCall {
		return s.prepareProcedureCall(ctx, parsed.Call)
	}
	if isClusterRBACStatementKind(parsed.Kind) {
		return s.prepareRBAC(ctx, text, &parsed)
	}
	if s.liveGraphDDL(&parsed) {
		return &liveGraphStatement{s: s, tree: &parsed}, nil
	}
	rbacPlan := driver.ExtractStatementRBAC(&parsed)
	refusal := joinedReturningRefusal(&parsed, text)
	if rbacPlan.WritesInWith {
		refusal = sqlast.NewFeatureNotSupportedError(text, 0, sqlast.WriteInWithReason)
	}
	if refusal != nil {
		if err := s.checkPlanRBAC(ctx, rbacPlan); err != nil {
			return nil, err
		}
		return nil, refusal
	}
	columns := gatewayColumnResolver{snapshot: snapshot, session: s}
	if snapshot == nil && s.txDDL == nil && s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		columns.snapshot = s.backend.Executor.catalog.Current()
	}
	columnTypes := parameterColumnTypes(parsed.Params(), queryParameterTypes)
	if err := columns.bindTypes(ctx, &parsed, columnTypes); err != nil {
		return nil, err
	}
	boundText := text
	if tempStmt, handled, tempErr := s.tryPrepareTemp(ctx, text, &parsed, parameterTypes, queryParameterTypes, columnTypes); handled {
		return tempStmt, tempErr
	}
	if parsed.Kind == sqlast.KindAnalyze {
		stmt, analyzeErr := s.prepareAnalyze(ctx, text, parsed.AnalyzeStmt)
		if analyzeErr != nil {
			return nil, analyzeErr
		}
		return s.wrapRBACStatement(stmt, &parsed, rbacPlan), nil
	}
	if parsed.Kind != sqlast.KindSelect {
		stmt, writeErr := s.prepareWrite(ctx, text, &parsed, queryParameterTypes)
		if writeErr != nil {
			return nil, writeErr
		}
		return s.wrapRBACStatement(stmt, &parsed, rbacPlan), nil
	}
	if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
		return nil, err
	}
	var viewGeneration uint64
	if s.txDDL == nil && s.backend != nil {
		viewGeneration = s.backend.viewRegistry().currentGeneration()
	}
	explain := explainPrefix(&parsed)
	expanded, viewed, err := s.expandViews(parsed.Select)
	if err != nil {
		return nil, err
	}
	if viewed {
		text = explain + expanded
		var expandedParser sqlast.Parser
		if err := snapshot.parseSQL(ctx, &expandedParser, &parsed, text); err != nil {
			return nil, err
		}
	}
	if projected, ok := snapshot.documentProjection(text, &parsed); ok {
		var projectedParser sqlast.Parser
		if err := snapshot.parseSQL(ctx, &projectedParser, &parsed, projected); err != nil {
			return nil, err
		}
		text = projected
	}
	if text != boundText {
		// View and document expansion replaced the tree.
		if err := columns.bindTypes(ctx, &parsed, columnTypes); err != nil {
			return nil, err
		}
	}
	columnTypes = inferredParameterTypes(columnTypes)
	tree := parsed.Select
	var compiled *query.Statement
	if len(queryParameterTypes) == 0 {
		compiled, err = query.PrepareParsedStatement(text, tree)
	} else {
		compiled, err = query.PrepareParsedStatementWithParameterTypes(
			text, tree, queryParameterTypes,
		)
	}
	if err != nil {
		return nil, err
	}
	local := !coordinatorHasPhysicalReferences(tree)
	if !local && s.txDDL != nil {
		if _, localNeeded, ddlErr := s.txDDLQueryTables(tree); ddlErr != nil {
			compiled.Release()
			return nil, ddlErr
		} else if localNeeded {
			statement := &postgresStatement{
				session:     s,
				compiled:    compiled,
				tree:        tree,
				txDDLLocal:  true,
				explain:     parsed.Explain,
				analyze:     parsed.Analyze,
				paramTypes:  postgresSelectParameterTypes(compiled),
				columnTypes: columnTypes,
			}
			s.statements[statement] = struct{}{}
			return statement, nil
		}
	}
	var catalogGeneration uint64
	var statsEpoch uint64
	var execution preparedQueryExecution
	if !local {
		// Snapshot.Prepare is the catalog-pinned physical routing compiler. It
		// parses placement, constraints, ordering, and aggregate shape but never
		// performs scalar/common-type analysis; compiled above is therefore the
		// sole semantic prepare and already consumed the declared type hints.
		generation, routing, prepareErr := s.backend.Executor.prepareCatalogWithRefresh(ctx, text)
		if prepareErr != nil {
			if virtualDeps, ok := virtualPGCatalogDeps(tree); ok {
				if expandedMat, changedMat := expandVirtualPGMatviewsStar(text, tree); changedMat {
					if matCompiled, matTree, ok := reprepareVirtualSelect(expandedMat, queryParameterTypes); ok {
						compiled.Release()
						compiled, tree = matCompiled, matTree
					}
				} else if expandedRoles, changedRoles := driver.ExpandVirtualPGRolesStar(text, tree); changedRoles {
					if roleCompiled, roleTree, ok := reprepareVirtualSelect(expandedRoles, queryParameterTypes); ok {
						compiled.Release()
						compiled, tree = roleCompiled, roleTree
					}
				}
				statement := &postgresStatement{
					session:            s,
					compiled:           compiled,
					tree:               tree,
					virtualCatalogDeps: virtualDeps,
					explain:            parsed.Explain,
					analyze:            parsed.Analyze,
					paramTypes:         postgresSelectParameterTypes(compiled),
					columnTypes:        columnTypes,
					viewGeneration:     viewGeneration,
					rbacChecks:         selectRBACRequirements(rbacPlan),
					tempEpoch:          s.tempCatalogEpoch(),
				}
				s.statements[statement] = struct{}{}
				return statement, nil
			}
			compiled.Release()
			return nil, prepareErr
		}
		catalogGeneration = generation
		if curSnap := s.backend.Executor.catalog.Current(); curSnap != nil {
			statsEpoch = curSnap.StatsEpoch()
		}
		execution = preparedQueryExecution{
			generation: catalogGeneration, statsEpoch: statsEpoch, prepared: routing,
		}
	}
	var referencesGraph bool
	var singleGraphName string
	if local {
		referencesGraph, singleGraphName = extractStatementGraphRef(compiled)
	}
	statement := &postgresStatement{
		session: s, compiled: compiled, tree: tree, local: local, cacheText: cacheText,
		columnTypes: columnTypes, clockBound: parsed.ClockBound,
		referencesGraph:   referencesGraph,
		singleGraphName:   singleGraphName,
		explain:           parsed.Explain,
		analyze:           parsed.Analyze,
		paramTypes:        postgresSelectParameterTypes(compiled),
		catalogGeneration: catalogGeneration,
		statsEpoch:        statsEpoch,
		viewGeneration:    viewGeneration,
		usedViews:         s.usedViews,
		rbacChecks:        selectRBACRequirements(rbacPlan),
		tempEpoch:         s.tempCatalogEpoch(),
		execution:         execution,
	}
	if !local && len(text) <= maxPostgresReadCacheSQLBytes &&
		len(parameterTypes) <= maxPostgresReadCacheParameters {
		statement.cacheParameterTypes = slices.Clone(parameterTypes)
	}
	s.statements[statement] = struct{}{}
	return statement, nil
}

func postgresQueryParameterTypes(
	parameterTypes []driver.ParamType,
	params int,
) ([]query.ParameterType, error) {
	if len(parameterTypes) == 0 {
		return nil, nil
	}
	if len(parameterTypes) > params {
		return nil, fmt.Errorf(
			"gateway: %d parameter type hints exceed %d placeholders",
			len(parameterTypes), params,
		)
	}
	hasType := false
	for _, parameterType := range parameterTypes {
		if parameterType >= driver.ParamTypeInvalid {
			return nil, fmt.Errorf(
				"gateway: invalid parameter type hint %d", parameterType,
			)
		}
		hasType = hasType || parameterType != driver.ParamTypeUnspecified
	}
	if !hasType {
		return nil, nil
	}
	resolved := make([]query.ParameterType, len(parameterTypes))
	for index, parameterType := range parameterTypes {
		resolved[index] = query.ParameterType(parameterType)
	}
	return resolved, nil
}

func postgresParameterType(parameterType query.ParameterType) driver.ParamType {
	return min(driver.ParamType(parameterType), driver.ParamTypeInvalid)
}

func postgresSelectParameterTypes(statement *query.Statement) []driver.ParamType {
	if statement == nil {
		return nil
	}
	var parameterTypes []driver.ParamType
	for index := 0; index < statement.NumParams(); index++ {
		parameterType := postgresParameterType(statement.ParameterType(index))
		if parameterType == driver.ParamTypeUnspecified {
			continue
		}
		if parameterTypes == nil {
			parameterTypes = make([]driver.ParamType, statement.NumParams())
		}
		parameterTypes[index] = parameterType
	}
	return parameterTypes
}

type postgresStatement struct {
	// Cache under the client's SQL even when a view or document read rewrites the dispatched text.
	cacheText          string
	session            *postgresSession
	compiled           *query.Statement
	tree               *sqlast.SelectStmt
	local              bool
	referencesGraph    bool
	singleGraphName    string
	txDDLLocal         bool
	virtualCatalogDeps []string
	explain            bool
	analyze            bool
	// paramTypes is absent on the ordinary schemaless path. Distributed
	// execution forwards a present vector so the shard's independent prepare
	// observes the same analyzed input domains as this gateway prepare.
	paramTypes []driver.ParamType
	// columnTypes reads each untyped parameter's text as the type its use in
	// the statement gives it; nil when none needs it.
	columnTypes []sqlast.SQLType
	// clockBound keeps a plan holding a literal such as 'today' out of the
	// session cache.
	clockBound bool
	// cacheParameterTypes is the exact input-hint vector for an eligible
	// distributed SELECT. It moves with compiled into the session's one-entry
	// cache and is reused without allocating on an exact hit.
	cacheParameterTypes []driver.ParamType
	catalogGeneration   uint64
	statsEpoch          uint64
	viewGeneration      uint64
	usedViews           bool
	rbacChecks          []driver.RBACRequirement
	tempEpoch           uint64
	execution           preparedQueryExecution
}

func (p *postgresStatement) Kind() sqlast.Kind { return sqlast.KindSelect }
func (p *postgresStatement) ReturnsRows() bool { return true }
func (p *postgresStatement) NumParams() int    { return p.compiled.NumParams() }
func (p *postgresStatement) ParamKind(i int) driver.ParamKind {
	if i < 0 || i >= p.NumParams() {
		return driver.ParamInvalid
	}
	return driver.ParamScalar
}
func (p *postgresStatement) ParamPosition(int) int { return 0 }
func (p *postgresStatement) ParamType(i int) driver.ParamType {
	if p == nil || p.compiled == nil || i < 0 || i >= p.NumParams() {
		return driver.ParamTypeInvalid
	}
	if i >= len(p.paramTypes) {
		return driver.ParamTypeUnspecified
	}
	return p.paramTypes[i]
}
func (p *postgresStatement) ParamTypePosition(i int) int {
	if p == nil || p.compiled == nil {
		return -1
	}
	return p.compiled.ParameterTypePosition(i)
}
func (p *postgresStatement) ParamTypeTargetDefault(i int) bool {
	return p != nil && p.compiled != nil &&
		p.compiled.ParameterTypeTargetDefault(i)
}
func (p *postgresStatement) ReusableForParse() bool {
	if p == nil || p.session == nil || p.compiled == nil || p.local || p.clockBound || p.txDDLLocal ||
		p.session.txDDL != nil ||
		p.session.state == driver.SessionClosed ||
		p.session.state == driver.SessionFailedTransaction {
		return false
	}
	snapshot := p.session.backend.Executor.catalog.Current()
	return snapshot != nil && snapshot.Generation() == p.catalogGeneration &&
		snapshot.StatsEpoch() == p.statsEpoch &&
		p.session.backend.viewRegistry().currentGeneration() == p.viewGeneration &&
		p.session.tempCatalogEpoch() == p.tempEpoch
}
func (p *postgresStatement) Columns() []string {
	if p.explain {
		return []string{"QUERY PLAN"}
	}
	return p.compiled.Columns()
}
func (p *postgresStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	if p.explain {
		return append(dst, query.OutputColumn{
			Header:         "QUERY PLAN",
			Type:           query.TypeString,
			Representation: query.OutputSQLText,
		})
	}
	base := len(dst)
	out := p.compiled.AppendSchema(dst)
	if len(p.virtualCatalogDeps) != 0 {
		driver.ApplyVirtualPGCatalogOutputSchema(p.tree, out[base:])
	}
	return out
}
func (p *postgresStatement) Close() error {
	if idle := p.session.idleStream; idle != nil && idle.stmt == p {
		idle.exec.Release()
		p.session.idleStream = nil
	}
	for i, idle := range p.session.otherStreams {
		if idle != nil && idle.stmt == p {
			idle.exec.Release()
			p.session.otherStreams[i] = nil
		}
	}
	if p.compiled != nil && !p.session.retainRead(p) {
		p.compiled.Release()
		p.compiled = nil
	}
	p.paramTypes = nil
	p.cacheParameterTypes = nil
	p.cacheText = ""
	if p == &p.session.inlineStmt {
		p.session.inlineStmtUsed = false
	} else {
		delete(p.session.statements, p)
	}
	return nil
}

func (s *postgresSession) graphBinding(ctx context.Context) *query.GraphBinding {
	if s.graph == nil {
		return nil
	}
	return &query.GraphBinding{Reader: s.graph, Context: ctx}
}

func (s *postgresSession) execOptions(withLimits bool, graph *query.GraphBinding) query.ExecOptions {
	opts := query.ExecOptions{
		Clock:             s.clock.current,
		Cancel:            s.flag,
		Memory:            s.statementMemory(),
		IntermediateBytes: s.intermediate,
		SpillBytes:        s.tempFileLimit,
		Graph:             graph,
		Sequences:         s.sequenceSession(),
		Extensions:        s.queryExtensions(),
	}
	if withLimits {
		opts.ResultRows = s.rows
		opts.ResultBytes = s.bytes
	}
	return opts
}

func (p *postgresStatement) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) (err error) {
	s := p.session
	if s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return distributedtxn.ErrTransactionExpired
	}
	if s.flag.Canceled() {
		return query.ErrCanceled
	}
	if err := s.checkSelectRBAC(ctx, p.rbacChecks); err != nil {
		return err
	}
	if args, err = coerceStatementArgs(ctx, args, p.columnTypes); err != nil {
		return err
	}
	statementCtx := ctx
	extensionCatalog, _ := s.backend.extensionCatalogSnapshot()
	var beforeGraphGen uint64
	if p.local && p.referencesGraph && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		if snap := s.backend.Executor.catalog.Current(); snap != nil {
			beforeGraphGen = snap.Generation()
		}
	}
	ctx, err = s.beginStatement(ctx)
	if err != nil {
		return err
	}
	streaming := false
	retried := false
	defer func() {
		if streaming || retried {
			return
		}
		if extensionCatalog != nil && undefinedExtensionFunction(err) &&
			s.backend.refreshExtensionCatalog(statementCtx, extensionCatalog.Generation()) {
			// Another gateway enabled the extension in a newer catalog
			// generation: a catalog miss, as an unknown table is. The failed
			// attempt returned no rows and applied nothing; run the
			// statement once against the newer generation.
			s.endStatement()
			retried = true
			err = p.QueryInto(statementCtx, args, rows)
			return
		}
		if beforeGraphGen > 0 && errors.Is(err, query.ErrUnknownGraph) &&
			s.backend.refreshPropertyGraphCatalog(statementCtx, beforeGraphGen) {
			s.endStatement()
			retried = true
			err = p.QueryInto(statementCtx, args, rows)
			return
		}
		err = s.statementError(err)
		s.endStatement()
	}()
	if p.txDDLLocal {
		if s.txDDL == nil {
			return driver.ErrTransactionFailed
		}
		return s.queryTxDDLLocalInto(ctx, p, args, rows)
	}
	if len(p.virtualCatalogDeps) != 0 {
		return s.queryVirtualCatalogInto(ctx, p, args, rows)
	}
	if p.local {
		return s.queryLocalInto(ctx, p, args, rows)
	}
	isLocking := p.tree != nil && p.tree.LockMode != sqlast.RowLockNone
	if (!p.explain || p.analyze) && (s.distTx != nil || (s.backend != nil && s.backend.DistributedTxn != nil && (s.backend.Write == nil || isLocking))) {
		streaming, err = s.queryDistributedTxInto(ctx, p, args, rows, isLocking)
		return err
	}
	streaming, err = s.queryDirectInto(ctx, p, args, rows, isLocking)
	return err
}

func (s *postgresSession) queryVirtualCatalogInto(ctx context.Context, p *postgresStatement, args []any, rows *pgwire.BackendRows) error {
	tables, tErr := s.Tables(ctx)
	if tErr != nil {
		return tErr
	}
	views, _ := s.Views(ctx)
	sequences, seqErr := s.Sequences(ctx)
	if seqErr != nil {
		return seqErr
	}
	roles, roleErr := s.Roles(ctx)
	if roleErr != nil {
		return roleErr
	}
	virtualDB, catalogFuncs, dbErr := driver.BuildVirtualPGCatalogWithExtensionsAndGraphs(tables, views, sequences, roles, s.PropertyGraphs(ctx), s.queryExtensions(), p.virtualCatalogDeps, "", "")
	if dbErr != nil {
		return dbErr
	}
	driving := p.compiled.Table()
	if driving == "" {
		driving = p.virtualCatalogDeps[0]
	}
	if p.explain && !p.analyze {
		plan, planErr := p.compiled.ExplainBoundWith(args, query.ExplainOptions{})
		if planErr != nil {
			return planErr
		}
		return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
	}
	started := time.Now()
	opts := s.execOptions(true, s.graphBinding(ctx))
	opts.CatalogFuncs = catalogFuncs
	exec := &query.Exec{Options: opts}
	cursor, runErr := p.compiled.RunInto(exec, query.FromDatabase(virtualDB.Snapshot(), driving), args)
	if runErr != nil {
		exec.Release()
		return runErr
	}
	if p.explain && p.analyze {
		returned := 0
		for cursor.Next() {
			returned++
		}
		stats := exec.Stats
		exec.Release()
		plan, planErr := p.compiled.ExplainAnalyze(query.ExplainOptions{}, query.ExplainAnalysis{
			ElapsedNanoseconds: time.Since(started).Nanoseconds(),
			Rows:               returned,
			ActualAccessPath:   "virtual-catalog",
			Stats:              stats,
		})
		if planErr != nil {
			return planErr
		}
		return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
	}
	if setErr := rows.SetMaterialized(cursor, func() error { exec.Release(); return nil }); setErr != nil {
		exec.Release()
		return setErr
	}
	return nil
}

func (s *postgresSession) queryLocalInto(ctx context.Context, p *postgresStatement, args []any, rows *pgwire.BackendRows) error {
	if p.referencesGraph && s.liveGraphs == nil {
		s.ensureLiveGraphs()
	}
	if p.explain && !p.analyze {
		plan, err := p.compiled.ExplainBoundWith(args, query.ExplainOptions{})
		if err != nil {
			return err
		}
		return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
	}
	if s.exclusive && !p.explain {
		if s.scalarExec == nil {
			s.scalarExec = new(query.Exec)
		}
		exec := s.scalarExec
		var graph *query.GraphBinding
		if s.graph != nil || s.liveGraphs != nil {
			s.scalarGraph = query.GraphBinding{Reader: s.graph, Context: ctx, Catalog: s.liveGraphs}
			graph = &s.scalarGraph
		}
		exec.Options = s.execOptions(true, graph)
		defer func() { exec.Options = query.ExecOptions{}; s.scalarGraph = query.GraphBinding{} }()
		cursor, err := p.runScalar(ctx, exec, args)
		if err != nil {
			return err
		}
		return rows.SetMaterialized(cursor, nil)
	}
	started := time.Now()
	var graph *query.GraphBinding
	if s.liveGraphs != nil {
		graph = &query.GraphBinding{Reader: s.graph, Catalog: s.liveGraphs, Context: ctx}
	} else {
		graph = s.graphBinding(ctx)
	}
	opts := s.execOptions(true, graph)
	exec := &query.Exec{Options: opts}
	cursor, err := p.runScalar(ctx, exec, args)
	if err != nil {
		exec.Release()
		return err
	}
	if p.explain && p.analyze {
		returned := 0
		for cursor.Next() {
			returned++
		}
		stats := exec.Stats
		exec.Release()
		plan, err := p.compiled.ExplainAnalyze(query.ExplainOptions{}, query.ExplainAnalysis{
			ElapsedNanoseconds: time.Since(started).Nanoseconds(),
			Rows:               returned,
			ActualAccessPath:   "local-scalar",
			Stats:              stats,
		})
		if err != nil {
			return err
		}
		return rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
	}
	if err := rows.SetMaterialized(cursor, func() error { exec.Release(); return nil }); err != nil {
		exec.Release()
		return err
	}
	return nil
}

func (s *postgresSession) queryDistributedTxInto(ctx context.Context, p *postgresStatement, args []any, rows *pgwire.BackendRows, isLocking bool) (bool, error) {
	dtx := s.distTx
	ephemeral := false
	if dtx == nil {
		var beginErr error
		dtx, beginErr = s.beginStandaloneTx(ctx, driver.TxOptions{ReadOnly: !isLocking})
		if beginErr != nil {
			return false, beginErr
		}
		dtx.SetLockTimeout(s.lockTimeout)
		ephemeral = true
	}
	execOpts := s.execOptions(true, s.graphBinding(ctx))
	if p.explain && p.analyze {
		analyzed, execStats, pointLookup, queryErr := dtx.ExplainAnalyzePrepared(ctx, p.compiled, p.tree, args, execOpts)
		if ephemeral {
			_ = dtx.Rollback(ctx)
		}
		if queryErr != nil {
			return false, queryErr
		}
		params, paramErr := s.encodeQueryParams(args)
		if paramErr != nil {
			return false, paramErr
		}
		defer clear(s.params)
		var (
			snap       *Snapshot
			exp        *Explanation
			explainErr error
		)
		if s.backend != nil && s.backend.Executor != nil {
			if s.backend.Executor.catalog != nil {
				snap = s.backend.Executor.catalog.Current()
			}
			exp, explainErr = s.backend.Executor.Explain(ctx, Query{
				SQL:        p.compiled.SQL(),
				Params:     params,
				ParamTypes: p.paramTypes,
				Class:      ClassBatch,
			})
		}
		if explainErr == nil && exp != nil && snap != nil {
			return false, s.materializeGatewayResult(formatExplainResult(snap, exp, &analyzed), rows)
		}
		accessPath := "distributed-tx-scan"
		if pointLookup {
			accessPath = "distributed-tx-point"
		}
		plan, planErr := p.compiled.ExplainAnalyze(query.ExplainOptions{}, query.ExplainAnalysis{
			ElapsedNanoseconds: analyzed.Elapsed.Nanoseconds(),
			Rows:               analyzed.Rows,
			ActualAccessPath:   accessPath,
			Stats:              execStats,
		})
		if planErr != nil {
			return false, planErr
		}
		return false, rows.SetMaterialized(query.NewTextCursor("QUERY PLAN", plan), nil)
	}
	if handled, err := dtx.tryPointRows(ctx, p.compiled, p.tree, args, execOpts, rows); handled {
		if ephemeral {
			_ = dtx.Rollback(context.WithoutCancel(ctx))
		}
		return false, err
	}
	if rows.StreamingAllowed() && dtx.txn.SupportsKeyPages() && streamSelectEligible(p.tree, p.compiled) {
		stream, openErr := p.newRowStream(ctx, dtx, ephemeral, args, execOpts)
		if openErr == nil {
			openErr = rows.SetStream(stream)
		}
		if openErr != nil {
			if ephemeral {
				_ = dtx.Rollback(context.WithoutCancel(ctx))
			}
			return false, openErr
		}
		return true, nil
	}
	cursor, release, queryErr := dtx.QueryPrepared(ctx, p.compiled, p.tree, args, execOpts)
	if ephemeral {
		_ = dtx.Rollback(context.WithoutCancel(ctx))
	}
	if queryErr != nil {
		return false, queryErr
	}
	if err := rows.SetMaterialized(cursor, release); err != nil {
		if release != nil {
			_ = release()
		}
		return false, err
	}
	return false, nil
}

func (s *postgresSession) queryDirectInto(ctx context.Context, p *postgresStatement, args []any, rows *pgwire.BackendRows, isLocking bool) (bool, error) {
	params, paramErr := s.encodeQueryParams(args)
	if paramErr != nil {
		return false, paramErr
	}
	defer clear(s.params)
	profile := s.backend.Executor.profileFor(ClassBatch)
	if s.readPolicy != shardservice.ReadStrong && !isLocking {
		// profileFor returned this execution's copy; the shared profile and
		// every other session on the Executor are untouched. A locking SELECT
		// always routes ReadStrong to the shard leader even when the session
		// uses follower or stale reads.
		profile.ReadPolicy, profile.Staleness = s.readPolicy, s.staleness
	}
	if s.mutationReads {
		profile.ReadPolicy = profile.mutationReadPolicy()
	}
	profile.MaxConcurrency = min(profile.MaxConcurrency, 16)
	profile.WorkMemBytes, profile.TempFileLimitBytes = max(s.intermediate, -1), max(s.tempFileLimit, -1)
	profile.GlobalDeadline, profile.PerShardDeadline = statementDeadline(ctx)
	if s.rows > 0 {
		profile.MaxAggregateRows = min(profile.MaxAggregateRows, uint64(s.rows))
		profile.PerShardRows = min(profile.PerShardRows, profile.MaxAggregateRows)
	}
	if s.bytes > 0 {
		profile.MaxAggregateBytes = min(profile.MaxAggregateBytes, uint64(s.bytes))
		profile.PerShardBytes = min(profile.PerShardBytes, profile.MaxAggregateBytes)
	}
	s.rawColwire.Populated = false
	s.rawColwire.IsCWPT = false
	s.rawColwire.Buf = s.rawColwire.Buf[:0]
	var rawTarget *shardservice.RawColwireTarget
	if rows.WireDirectAllowed() {
		rawTarget = &s.rawColwire
	}
	s.directTarget = shardservice.DirectSQLTarget{
		Result:     &s.materialized,
		Arena:      &s.materializedArena,
		RawColwire: rawTarget,
	}
	queryCtx := ctx
	if rows.StreamingAllowed() && !p.explain {
		// An eligible routed read streams its merged shard cursor pages
		// to the client instead of materializing under the result caps.
		queryCtx = withSQLStreamRequest(ctx)
	}
	result, err := s.backend.Executor.queryPreparedWithProfileInto(queryCtx, Query{
		SQL: p.compiled.SQL(), Params: params, ParamTypes: p.paramTypes, Class: ClassBatch,
	}, profile, p.compiled.NumParams(), &p.execution, &s.directTarget)
	if err != nil {
		// A failed read exposes no rows or effects.
		if s.rawColwire.Populated {
			_ = s.releaseRawColwire()
		}
		if s.directTarget.Populated {
			_ = s.releaseMaterialized()
		}
		if materializedReadBound(err) {
			if handled, streamErr := s.streamAfterBound(ctx, p, args, rows); handled {
				return streamErr == nil, streamErr
			}
		}
		s.backend.Executor.noteSchemaRefusal(err)
		return false, postgresReadFailure(ctx, err)
	}
	if result != nil && result.stream != nil {
		if s.directTarget.Populated {
			_ = s.releaseMaterialized()
		}
		if err := rows.SetStream(result.stream); err != nil {
			_ = result.stream.Close()
			return false, err
		}
		result.stream.session = s
		return true, nil
	}
	if s.rawColwire.Populated {
		return s.handleRawColwireInto(ctx, p, args, result, rows)
	}
	materialized := &s.materialized
	installed := false
	defer func() {
		if !installed {
			_ = s.releaseMaterialized()
		}
	}()
	if s.directTarget.Populated {
		if s.rows > 0 && s.directTarget.RowCount > s.rows ||
			s.bytes > 0 && retainedResultBytes(s.directTarget.RowCount, len(materialized.Columns),
				s.directTarget.PayloadBytes) > s.bytes {
			_ = s.releaseMaterialized()
			installed = true
			if handled, streamErr := s.streamAfterBound(ctx, p, args, rows); handled {
				return streamErr == nil, streamErr
			}
			return false, ErrResultLimit
		}
		cursor, err := query.NewResultCursor(materialized)
		if err != nil {
			return false, err
		}
		if err := rows.SetMaterialized(cursor, s.materializedRelease); err != nil {
			return false, err
		}
		installed = true
		return false, nil
	}
	if err := s.materializeGatewayResult(result, rows); err != nil {
		if materializedReadBound(err) {
			_ = s.releaseMaterialized()
			installed = true
			if handled, streamErr := s.streamAfterBound(ctx, p, args, rows); handled {
				return streamErr == nil, streamErr
			}
		}
		return false, err
	}
	installed = true
	return false, nil
}

func (s *postgresSession) handleRawColwireInto(ctx context.Context, p *postgresStatement, args []any, result *Result, rows *pgwire.BackendRows) (bool, error) {
	if s.directTarget.Populated {
		_ = s.releaseMaterialized()
	}
	raw := &s.rawColwire
	if s.rows > 0 && raw.RowCount > s.rows ||
		s.bytes > 0 && retainedResultBytes(raw.RowCount, raw.Columns, raw.WireBytes) > s.bytes {
		_ = s.releaseRawColwire()
		if handled, streamErr := s.streamAfterBound(ctx, p, args, rows); handled {
			return streamErr == nil, streamErr
		}
		return false, ErrResultLimit
	}
	if raw.RowCount == 0 {
		_ = s.releaseRawColwire()
		return false, rows.SetMaterialized(query.Cursor{}, nil)
	}
	if raw.IsCWPT {
		if err := rows.SetCWPTStream(raw.Buf, s.releaseRawColwire); err != nil {
			_ = s.releaseRawColwire()
			return false, err
		}
		return false, nil
	}
	s.colwireDec.MaxRows = raw.Limits.Rows
	s.colwireDec.MaxBytes = raw.Limits.Bytes
	rest, decErr := s.colwireDec.Decode(raw.Buf)
	if decErr != nil {
		_ = s.releaseRawColwire()
		return false, decErr
	}
	if len(rest) == 0 {
		if err := rows.SetColwireBatch(&s.colwireDec, s.releaseRawColwire); err != nil {
			_ = s.releaseRawColwire()
			return false, err
		}
		return false, nil
	}
	if rows.StreamingAllowed() {
		s.colwireStream = gatewayColwireStream{
			dec:     &s.colwireDec,
			rest:    rest,
			first:   true,
			release: s.releaseRawColwire,
			session: s,
		}
		if err := rows.SetColwireStream(&s.colwireStream); err != nil {
			_ = s.releaseRawColwire()
			return false, err
		}
		return true, nil
	}
	// Multi-batch reply when caller disallowed streaming: fall back to materialized.
	var cwRows colwire.Rows
	if _, err := s.colwireDec.ReadRows(&cwRows, raw.Buf, raw.Limits); err != nil {
		_ = s.releaseRawColwire()
		return false, err
	}
	s.materializedShared = true
	materialized := &s.materialized
	if cap(materialized.Columns) < raw.Columns {
		materialized.Columns = make([]query.ResultColumn, raw.Columns)
	}
	clear(materialized.Columns[:cap(materialized.Columns)])
	materialized.Columns = materialized.Columns[:raw.Columns]
	materialized.RowCount = cwRows.Len()
	for i := range raw.Columns {
		name := ""
		if i < len(result.Columns) {
			name = result.Columns[i].Name
		}
		materialized.Columns[i] = query.ResultColumn{Header: name, Cells: cwRows.Column(i)}
	}
	cursor, err := query.NewResultCursor(materialized)
	if err != nil {
		_ = s.releaseRawColwire()
		_ = s.releaseMaterialized()
		return false, err
	}
	if err := rows.SetMaterialized(cursor, func() error {
		_ = s.releaseRawColwire()
		return s.materializedRelease()
	}); err != nil {
		_ = s.releaseRawColwire()
		_ = s.releaseMaterialized()
		return false, err
	}
	return false, nil
}

// materializedReadBound reports that the pushed-down plan refused to
// materialize its result or intermediate state within a fixed reply or
// session bound (54000). No row has reached the client at that point.
func materializedReadBound(err error) bool {
	if errors.Is(err, ErrResultLimit) || errors.Is(err, query.ErrResultBudget) ||
		errors.Is(err, query.ErrIntermediateBudget) {
		return true
	}
	var coded interface{ SQLState() string }
	return errors.As(err, &coded) && coded.SQLState() == "54000"
}

// streamAfterBound continues an autocommit SELECT whose pushed-down plan
// could not materialize its result on the snapshot stream: a read-only
// transaction at one cluster-wide read cut that pages rows from every shard,
// spills sorts, groups and join replays, and retains only the current page.
// handled is false when the statement has no streaming form; the caller
// then reports the original bound.
func (s *postgresSession) streamAfterBound(ctx context.Context, p *postgresStatement, args []any, rows *pgwire.BackendRows) (bool, error) {
	if s.backend == nil || s.backend.DistributedTxn == nil || s.distTx != nil || p.explain ||
		!rows.StreamingAllowed() || !streamSelectEligible(p.tree, p.compiled) {
		return false, nil
	}
	dtx, err := s.beginStandaloneTx(ctx, driver.TxOptions{ReadOnly: true})
	if err != nil {
		return true, err
	}
	if !dtx.txn.SupportsKeyPages() {
		_ = dtx.Rollback(context.WithoutCancel(ctx))
		return false, nil
	}
	dtx.SetLockTimeout(s.lockTimeout)
	stream, err := p.newRowStream(ctx, dtx, true, args, s.execOptions(false, s.graphBinding(ctx)))
	if err == nil {
		err = rows.SetStream(stream)
		if err != nil {
			_ = stream.Close()
			return true, err
		}
		return true, nil
	}
	_ = dtx.Rollback(context.WithoutCancel(ctx))
	return true, err
}

func (s *postgresSession) encodeQueryParams(args []any) ([]shardservice.Param, error) {
	params := slices.Grow(s.params[:0], len(args))[:len(args)]
	clear(params)
	s.params = params
	s.paramTextBuf = s.paramTextBuf[:0]
	for i, value := range args {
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
		case *bool:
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
			params[i] = shardservice.NullParam()
		case bool:
			params[i] = shardservice.BoolParam(v)
		case string:
			params[i] = shardservice.StringParam(v)
		case []byte:
			params[i] = shardservice.StringBytesParam(v)
		case int:
			start := len(s.paramTextBuf)
			s.paramTextBuf = strconv.AppendInt(s.paramTextBuf, int64(v), 10)
			params[i] = shardservice.NumberBytesParam(s.paramTextBuf[start:])
		case int64:
			start := len(s.paramTextBuf)
			s.paramTextBuf = strconv.AppendInt(s.paramTextBuf, v, 10)
			params[i] = shardservice.NumberBytesParam(s.paramTextBuf[start:])
		case float64:
			start := len(s.paramTextBuf)
			s.paramTextBuf = strconv.AppendFloat(s.paramTextBuf, v, 'g', -1, 64)
			params[i] = shardservice.NumberBytesParam(s.paramTextBuf[start:])
		case query.Number:
			params[i] = shardservice.NumberParam(string(v))
		default:
			return nil, fmt.Errorf("gateway: unsupported PostgreSQL parameter %T", v)
		}
	}
	return params, nil
}

func (s *postgresSession) materializeGatewayResult(result *Result, rows *pgwire.BackendRows) error {
	materialized := &s.materialized
	installed := false
	defer func() {
		if !installed {
			_ = s.releaseMaterialized()
		}
	}()
	if s.rows > 0 && result.Rows.Len() > s.rows {
		return ErrResultLimit
	}
	if s.bytes > 0 {
		if retainedResultBytes(result.Rows.Len(), len(result.Columns), result.Rows.PayloadBytes()) > s.bytes {
			return ErrResultLimit
		}
	}
	if result.Rows.Len() != 0 && result.Rows.Columns() != len(result.Columns) {
		return ErrMergeSchema
	}
	// The result's own columns serve the client: no cell is copied.
	s.materializedShared = true
	if cap(materialized.Columns) < len(result.Columns) {
		materialized.Columns = make([]query.ResultColumn, len(result.Columns))
	}
	clear(materialized.Columns[:cap(materialized.Columns)])
	materialized.Columns = materialized.Columns[:len(result.Columns)]
	materialized.RowCount = result.Rows.Len()
	for i, column := range result.Columns {
		materialized.Columns[i] = query.ResultColumn{Header: column.Name, Cells: result.Rows.Column(i)}
	}
	cursor, err := query.NewResultCursor(materialized)
	if err != nil {
		return err
	}
	if err := rows.SetMaterialized(cursor, s.materializedRelease); err != nil {
		return err
	}
	installed = true
	return nil
}

// retainedResultBytes is the session's estimate of a materialized result it
// will hold until the client has read it: a fixed cost per cell plus twice
// the cells' wire payload. Both delivery paths (a socket reply's decoded
// cells, an in-process reply materialized straight into the session) measure
// the same payload, so one statement gets one verdict whichever replica
// served it.
func retainedResultBytes(rows, columns int, payload uint64) int64 {
	return int64(rows)*int64(columns)*64 + 2*int64(min(payload, uint64(math.MaxInt64/4)))
}

type gatewayColwireStream struct {
	dec     *colwire.Decoder
	rest    []byte
	first   bool
	release func() error
	session *postgresSession
	err     error
}

func (s *gatewayColwireStream) NextColwireBatch() (*colwire.Decoder, bool, error) {
	if s.err != nil {
		return nil, false, s.err
	}
	if s.first {
		s.first = false
		return s.dec, true, nil
	}
	if len(s.rest) == 0 {
		return nil, false, nil
	}
	rest, err := s.dec.Decode(s.rest)
	if err != nil {
		s.err = err
		return nil, false, err
	}
	s.rest = rest
	return s.dec, true, nil
}

func (s *gatewayColwireStream) Close() error {
	s.rest = nil
	s.first = false
	var err error
	if s.release != nil {
		rel := s.release
		s.release = nil
		err = rel()
	}
	if s.session != nil {
		sess := s.session
		s.session = nil
		sess.endStatement()
	}
	return err
}
