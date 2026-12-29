package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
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
	if err := s.checkNotFailed(); err != nil {
		return nil, err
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
	if parsed.Kind == sqlast.KindDo {
		return s.prepareDo(ctx, text, parsed.Do)
	}
	if isClusterRBACStatementKind(parsed.Kind) {
		return s.prepareRBAC(ctx, text, &parsed)
	}
	if s.liveGraphDDL(&parsed) {
		return &liveGraphStatement{s: s, tree: &parsed}, nil
	}
	rbacPlan := driver.ExtractStatementRBAC(&parsed)
	var refusal error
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
		stmt, analyzeErr := s.prepareAnalyze(ctx, parsed.AnalyzeStmt)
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
		hasSettingFunc:    parsed.ClockBound && containsSettingFunc(text),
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
	// hasSettingFunc marks a statement calling current_setting() or
	// set_config() so distributed execution keeps it on the gateway session
	// where the GUC registry lives.
	hasSettingFunc bool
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
		Settings:          s.settings,
	}
	if withLimits {
		opts.ResultRows = s.rows
		opts.ResultBytes = s.bytes
	}
	return opts
}
