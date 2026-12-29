package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

var (
	_ pgwire.BackendSessionSettingsSetter = (*postgresSession)(nil)
	_ pgwire.BackendVirtualStatsPreparer  = (*postgresSession)(nil)
)

var (
	gatewayPGStatActivityColumns = []string{
		"pid",
		"datname",
		"usename",
		"application_name",
		"client_addr",
		"backend_start",
		"state",
		"query",
	}
	gatewayPGStatStatementsColumns = []string{
		"queryid",
		"datname",
		"usename",
		"calls",
		"total_exec_time",
		"min_exec_time",
		"max_exec_time",
		"mean_exec_time",
		"rows",
		"query",
	}
)

// SetSettingProvider implements pgwire.BackendSessionSettingsSetter so
// current_setting() and set_config() inside arbitrary SQL expressions resolve
// against pgwire's per-session parameter registry.
func (s *postgresSession) SetSettingProvider(p query.SessionSettingProvider) {
	if s == nil {
		return
	}
	s.settings = p
	if s.tempSession != nil {
		s.tempSession.SetSettingProvider(p)
	}
}

// SetVirtualStatsHook implements pgwire.BackendVirtualStatsPreparer so
// pg_stat_activity and pg_stat_statements can be materialized as virtual
// catalog tables for arbitrary SQL queries on RF3 cluster endpoints.
func (s *postgresSession) SetVirtualStatsHook(fn func(canonical string, col *store.Table) error) {
	if s == nil {
		return
	}
	s.virtualStats = fn
}

// PrepareVirtualStats implements pgwire.BackendVirtualStatsPreparer by
// compiling arbitrary SQL over pg_stat_activity and pg_stat_statements
// (including joins with pg_catalog virtual tables and cluster tables) into a
// driver.Prepared backed by this session.
func (s *postgresSession) PrepareVirtualStats(
	ctx context.Context,
	text string,
	parameterTypes []driver.ParamType,
) (*driver.Prepared, error) {
	if s == nil || s.state == driver.SessionClosed || s.virtualStats == nil {
		return nil, driver.ErrSessionClosed
	}
	if err := s.checkNotFailed(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	text = strings.Clone(text)
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		if _, err := s.parseStatement(ctx, &parser, &parsed, text, s.backend.Executor.catalog.Current()); err != nil {
			return nil, err
		}
	} else if err := parser.ParseStatement(&parsed, text); err != nil {
		return nil, err
	}
	if parsed.Kind != sqlast.KindSelect || parsed.Select == nil {
		return nil, driver.ErrSessionClosed
	}
	queryParameterTypes, err := postgresQueryParameterTypes(parameterTypes, parsed.Params())
	if err != nil {
		return nil, err
	}
	statDeps, catalogDeps, physicalDeps := classifyVirtualStatsDeps(parsed.Select)
	if len(statDeps) == 0 {
		return nil, errors.New("gateway: query references no virtual stat views")
	}
	rbacPlan := driver.ExtractStatementRBAC(&parsed)
	if len(physicalDeps) > 0 {
		if err := s.requireCapability(serviceauthz.CapabilityDataRead); err != nil {
			return nil, err
		}
		if err := s.checkPlanRBAC(ctx, rbacPlan); err != nil {
			return nil, err
		}
	}
	tree := parsed.Select
	if expanded, changed := expandGatewayVirtualStatStar(text, tree); changed {
		var reparsed sqlast.Statement
		var reparser sqlast.Parser
		if err := reparser.ParseStatement(&reparsed, expanded); err == nil &&
			reparsed.Kind == sqlast.KindSelect && reparsed.Select != nil {
			text = expanded
			parsed = reparsed
			tree = reparsed.Select
		}
	}
	var compiled *query.Statement
	if len(queryParameterTypes) == 0 {
		compiled, err = query.PrepareParsedStatement(text, tree)
	} else {
		compiled, err = query.PrepareParsedStatementWithParameterTypes(text, tree, queryParameterTypes)
	}
	if err != nil {
		return nil, err
	}
	columnTypes := parameterColumnTypes(parsed.Params(), queryParameterTypes)
	if len(physicalDeps) > 0 && s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		columns := gatewayColumnResolver{snapshot: s.backend.Executor.catalog.Current(), session: s}
		if bindErr := columns.bindTypes(ctx, &parsed, columnTypes); bindErr != nil {
			compiled.Release()
			return nil, bindErr
		}
	}
	columnTypes = inferredParameterTypes(columnTypes)
	plan := &virtualStatsStatement{
		session:      s,
		compiled:     compiled,
		tree:         tree,
		statDeps:     statDeps,
		catalogDeps:  catalogDeps,
		physicalDeps: physicalDeps,
		paramTypes:   postgresSelectParameterTypes(compiled),
		columnTypes:  columnTypes,
		rbacChecks:   selectRBACRequirements(rbacPlan),
	}
	return driver.NewBackendPrepared(plan), nil
}

type virtualStatDep struct {
	name      string
	canonical string
}

func canonicalGatewayVirtualStat(name string) string {
	rest := name
	if len(name) >= len("pg_catalog.") && eqFoldASCII(name[:len("pg_catalog.")], "pg_catalog.") {
		rest = name[len("pg_catalog."):]
	}
	switch {
	case eqFoldASCII(rest, "pg_stat_activity"):
		return "pg_stat_activity"
	case eqFoldASCII(rest, "pg_stat_statements"):
		return "pg_stat_statements"
	default:
		return ""
	}
}

func classifyVirtualStatsDeps(tree *sqlast.SelectStmt) (statDeps []virtualStatDep, catalogDeps, physicalDeps []string) {
	if tree == nil {
		return nil, nil, nil
	}
	var seenStat, seenCat, seenPhys bytemap.Set
	var cteSet bytemap.Set
	var lowerBuf [128]byte
	collectCTEs := func(s *sqlast.SelectStmt) {
		if s == nil || s.With == nil {
			return
		}
		for _, cte := range s.With.CTEs {
			cteSet.Add(appendLowerIdent(lowerBuf[:0], cte.Name))
		}
	}
	isCTE := func(name string) bool {
		return cteSet.Len() > 0 && cteSet.Has(appendLowerIdent(lowerBuf[:0], name))
	}
	_ = sqlast.WalkStatementSelects(&sqlast.Statement{Kind: sqlast.KindSelect, Select: tree}, func(sel *sqlast.SelectStmt) error {
		collectCTEs(sel)
		return nil
	})
	_ = sqlast.WalkStatementSelects(&sqlast.Statement{Kind: sqlast.KindSelect, Select: tree}, func(sel *sqlast.SelectStmt) error {
		for i := range sel.From {
			rel := &sel.From[i]
			if rel.Kind != sqlast.RelationTable || isCTE(rel.Name) {
				continue
			}
			if canonical := canonicalGatewayVirtualStat(rel.Name); canonical != "" {
				if seenStat.AddString(rel.Name) {
					statDeps = append(statDeps, virtualStatDep{name: rel.Name, canonical: canonical})
				}
				continue
			}
			if driver.IsVirtualPGCatalogTable(rel.Name) {
				if seenCat.AddString(rel.Name) {
					catalogDeps = append(catalogDeps, rel.Name)
				}
				continue
			}
			if seenPhys.AddString(rel.Name) {
				physicalDeps = append(physicalDeps, rel.Name)
			}
		}
		return nil
	})
	return statDeps, catalogDeps, physicalDeps
}

func expandGatewayVirtualStatStar(text string, tree *sqlast.SelectStmt) (string, bool) {
	if tree == nil || tree.With != nil || tree.Set != nil ||
		len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable {
		return text, false
	}
	var cols []string
	switch canonicalGatewayVirtualStat(tree.From[0].Name) {
	case "pg_stat_activity":
		cols = gatewayPGStatActivityColumns
	case "pg_stat_statements":
		cols = gatewayPGStatStatementsColumns
	default:
		return text, false
	}
	if !slices.ContainsFunc(tree.Columns, func(c sqlast.ResultColumn) bool { return isStarColumn(&c) }) {
		return text, false
	}
	nameStars(tree, cols)
	named, err := sqlast.AppendSelect(nil, tree)
	return string(named), err == nil
}

// containsSettingFunc reports whether text contains a case-insensitive
// reference to current_setting or set_config. Callers gate this behind
// parsed.ClockBound so normal queries never scan SQL text.
func containsSettingFunc(text string) bool {
	return containsFoldASCII(text, "current_setting") || containsFoldASCII(text, "set_config")
}

type virtualStatsStatement struct {
	session      *postgresSession
	compiled     *query.Statement
	tree         *sqlast.SelectStmt
	statDeps     []virtualStatDep
	catalogDeps  []string
	physicalDeps []string
	paramTypes   []driver.ParamType
	columnTypes  []sqlast.SQLType
	rbacChecks   []driver.RBACRequirement
	activeExec   *query.Exec
}

func (p *virtualStatsStatement) Kind() sqlast.Kind { return sqlast.KindSelect }
func (p *virtualStatsStatement) ReturnsRows() bool { return true }
func (p *virtualStatsStatement) NumParams() int    { return p.compiled.NumParams() }
func (p *virtualStatsStatement) ParamKind(i int) driver.ParamKind {
	if i < 0 || i >= p.NumParams() {
		return driver.ParamInvalid
	}
	return driver.ParamScalar
}
func (p *virtualStatsStatement) ParamPosition(int) int { return 0 }
func (p *virtualStatsStatement) ParamType(i int) driver.ParamType {
	if p == nil || p.compiled == nil || i < 0 || i >= p.NumParams() {
		return driver.ParamTypeInvalid
	}
	if i >= len(p.paramTypes) {
		return driver.ParamTypeUnspecified
	}
	return p.paramTypes[i]
}
func (p *virtualStatsStatement) ParamTypePosition(i int) int {
	if p == nil || p.compiled == nil {
		return -1
	}
	return p.compiled.ParameterTypePosition(i)
}
func (p *virtualStatsStatement) ParamTypeTargetDefault(i int) bool {
	return p != nil && p.compiled != nil && p.compiled.ParameterTypeTargetDefault(i)
}
func (p *virtualStatsStatement) Columns() []string { return p.compiled.Columns() }
func (p *virtualStatsStatement) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	base := len(dst)
	out := p.compiled.AppendSchema(dst)
	if len(p.catalogDeps) != 0 {
		driver.ApplyVirtualPGCatalogOutputSchema(p.tree, out[base:])
	}
	return out
}
func (p *virtualStatsStatement) Exec(context.Context, []any) (driver.Result, error) {
	return driver.Result{}, errors.New("gateway: virtual stats statement is read-only")
}

func (p *virtualStatsStatement) QuerySnapshot(ctx context.Context, args []any) (query.Cursor, error) {
	s := p.session
	if err := s.checkReady(ctx); err != nil {
		return query.Cursor{}, err
	}
	if s.virtualStats == nil {
		return query.Cursor{}, driver.ErrSessionClosed
	}
	if s.flag.Canceled() {
		return query.Cursor{}, query.ErrCanceled
	}
	if len(p.physicalDeps) > 0 {
		if err := s.checkSelectRBAC(ctx, p.rbacChecks); err != nil {
			return query.Cursor{}, err
		}
	}
	if len(p.columnTypes) > 0 {
		var err error
		if args, err = coerceStatementArgs(ctx, args, p.columnTypes); err != nil {
			return query.Cursor{}, err
		}
	}
	stmtCtx, err := s.beginStatement(ctx)
	if err != nil {
		return query.Cursor{}, err
	}
	defer s.endStatement()

	var (
		virtualDB    *store.Database
		catalogFuncs query.CatalogFuncProvider
	)
	if len(p.catalogDeps) != 0 {
		var (
			tables    []driver.TableInfo
			views     []driver.ViewInfo
			sequences []driver.SequenceInfo
			roles     []driver.RoleInfo
			graphs    []driver.PropertyGraphInfo
		)
		if s.backend != nil && s.backend.Executor != nil && s.backend.Executor.catalog != nil {
			if t, tErr := s.Tables(stmtCtx); tErr == nil {
				tables = t
			}
			views, _ = s.Views(stmtCtx)
			if seq, seqErr := s.Sequences(stmtCtx); seqErr == nil {
				sequences = seq
			}
			graphs = s.PropertyGraphs(stmtCtx)
		}
		roles, _ = s.Roles(stmtCtx)
		var dbErr error
		virtualDB, catalogFuncs, dbErr = driver.BuildVirtualPGCatalogWithExtensionsAndGraphs(
			tables, views, sequences, roles, graphs, s.queryExtensions(), p.catalogDeps, s.database, s.activeRole,
		)
		if dbErr != nil {
			return query.Cursor{}, dbErr
		}
	} else {
		virtualDB = &store.Database{}
	}
	for _, dep := range p.statDeps {
		col, err := virtualDB.CreateTable(dep.name, store.Options{})
		if err != nil {
			return query.Cursor{}, err
		}
		if err := s.virtualStats(dep.canonical, col); err != nil {
			return query.Cursor{}, err
		}
	}
	if len(p.physicalDeps) > 0 {
		var keyBuf [8]byte
		for _, table := range p.physicalDeps {
			docs, fetchErr := s.fetchTableDocsForShadowQuery(stmtCtx, table)
			if fetchErr != nil {
				return query.Cursor{}, fetchErr
			}
			col, err := virtualDB.CreateTable(table, store.Options{})
			if err != nil {
				return query.Cursor{}, err
			}
			for i, doc := range docs {
				binary.BigEndian.PutUint64(keyBuf[:], uint64(i+1))
				if _, err := col.Put(keyBuf[:], doc); err != nil {
					return query.Cursor{}, err
				}
			}
		}
	}
	driving := p.compiled.Table()
	if driving == "" {
		driving = p.statDeps[0].name
	}
	opts := s.execOptions(true, s.graphBinding(stmtCtx))
	opts.CatalogFuncs = catalogFuncs
	exec := &query.Exec{Options: opts}
	cursor, runErr := p.compiled.RunInto(exec, query.FromDatabase(virtualDB.Snapshot(), driving), args)
	if runErr != nil {
		exec.Release()
		return query.Cursor{}, s.statementError(runErr)
	}
	p.activeExec = exec
	return cursor, nil
}

func (p *virtualStatsStatement) ReleaseRows() error {
	if p.activeExec != nil {
		p.activeExec.Release()
		p.activeExec = nil
	}
	return nil
}

func (p *virtualStatsStatement) Close() error {
	_ = p.ReleaseRows()
	if p.compiled != nil {
		p.compiled.Release()
		p.compiled = nil
	}
	return nil
}
