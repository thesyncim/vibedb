package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

func (c *conn) Prepare(src string) (sqldriver.Stmt, error) {
	return c.PrepareContext(context.Background(), src)
}

func (c *conn) PrepareContext(ctx context.Context, src string) (sqldriver.Stmt, error) {
	statement, err := c.prepareContext(ctx, src)
	if err != nil {
		return nil, err
	}
	return statement, nil
}

// prepareContext is the parse-once preparation primitive shared by
// database/sql and the typed runtime. The returned statement owns the parsed
// tree and both possible lowerings; adapters must not parse src independently.
func (c *conn) prepareContext(ctx context.Context, src string) (*stmt, error) {
	return c.prepareContextMode(ctx, src, false, nil)
}

func queryParameterTypes(
	parameterTypes []ParamType,
	paramKinds []ParamKind,
) ([]query.ParameterType, error) {
	if len(parameterTypes) == 0 {
		return nil, nil
	}
	if len(parameterTypes) > len(paramKinds) {
		return nil, fmt.Errorf(
			"vibedb: %d parameter type hints exceed %d placeholders",
			len(parameterTypes), len(paramKinds),
		)
	}
	hasType := false
	for index, parameterType := range parameterTypes {
		if parameterType >= ParamTypeInvalid {
			return nil, fmt.Errorf(
				"vibedb: invalid parameter type hint %d", parameterType,
			)
		}
		// A document parameter's declared wire type belongs to the document
		// decoder, not SQL scalar analysis. In particular json/jsonb/bytea are
		// represented as ParamTypeOther; forwarding that marker into a mutation's
		// synthetic filter would make an unrelated document assignment look like
		// a scalar use. Skipping every document occurrence also preserves the
		// established text-declared whole-document path.
		if paramKinds[index] != ParamDocument &&
			parameterType != ParamTypeUnspecified {
			hasType = true
		}
	}
	if !hasType {
		return nil, nil
	}
	resolved := make([]query.ParameterType, len(parameterTypes))
	for index, parameterType := range parameterTypes {
		if paramKinds[index] == ParamDocument {
			continue
		}
		resolved[index] = query.ParameterType(parameterType)
	}
	return resolved, nil
}

func (c *conn) prepareContextMode(
	ctx context.Context,
	origSrc string,
	partialAggregate bool,
	parameterTypes []ParamType,
) (*stmt, error) {
	return c.prepareWithParser(ctx, origSrc, partialAggregate, parameterTypes, nil)
}

func (c *conn) prepareWithParser(ctx context.Context, origSrc string, partialAggregate bool, parameterTypes []ParamType, reusable *readScratch) (*stmt, error) {
	if err := c.usable(ctx); err != nil {
		return nil, err
	}
	origParamTypes := parameterTypes
	var poolEpoch *catalogLayoutEpoch
	poolEligible := reusable == nil && c.db != nil && !c.db.closedAtomic.Load() &&
		c.memory == nil && c.tempEpoch() == 0 &&
		(c.db.routines == nil || c.db.routines.Count() == 0) &&
		len(origSrc) > 0 && len(origSrc) <= sharedPlanMaxSQLBytes
	if poolEligible {
		if curEpoch := c.db.layoutEpoch.Load(); curEpoch != nil && (c.tx == nil || c.pinnedLayoutToken() == curEpoch.identity) {
			poolEpoch = curEpoch
			if cached := c.db.ensurePlanCache().checkout(curEpoch, origSrc, partialAggregate, origParamTypes); cached != nil {
				cached.conn = c
				cached.closed = false
				return cached, nil
			}
			// Own the source string once on miss so pooled statements never retain
			// caller-owned wire buffers.
			origSrc = strings.Clone(origSrc)
		} else {
			poolEligible = false
		}
	}
	if s, handled, err := c.preparePortalStmt(origSrc); handled {
		return s, err
	}
	if s, handled, err := c.prepareSQLPrepareStmt(ctx, origSrc); handled {
		return s, err
	}
	if s, handled, err := c.prepareSQLCursorStmt(ctx, origSrc); handled {
		return s, err
	}
	src, paramOrder, paramInputs, rewriteErr := rewriteDriverNumberedParameters(origSrc)
	if rewriteErr != nil {
		return nil, rewriteErr
	}
	if len(paramOrder) > 0 && len(parameterTypes) > 0 {
		mapped := make([]ParamType, len(paramOrder))
		for i, paramNum := range paramOrder {
			if paramNum >= 1 && paramNum <= len(parameterTypes) {
				mapped[i] = parameterTypes[paramNum-1]
			}
		}
		parameterTypes = mapped
	}
	var origText string
	if len(paramOrder) > 0 {
		origText = strings.Clone(origSrc)
	}
	hasCustomFuncs := c.functionRegistry().Count() > 0 || c.exec.Options.Extensions.Generation() != 0
	tree, parser, ownedText, err := c.parsePrepareStatement(ctx, src, hasCustomFuncs, reusable)
	if err != nil {
		return nil, err
	}
	if ownedText != "" {
		// The query keeps its source text, which must not be the caller's.
		src = ownedText
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if tree.Kind == sqlast.KindCreatePropertyGraph {
		if _, err := DescribePropertyGraph(tree.CreatePropertyGraph, src); err != nil {
			return nil, err
		}
	}
	if c.memory != nil {
		if err := prepareMemoryStatement(src, tree); err != nil {
			return nil, err
		}
	}
	if partialAggregate {
		if tree.Kind != sqlast.KindSelect || tree.Select == nil ||
			len(tree.Select.GroupBy) == 0 ||
			tree.Select.Having != nil || len(tree.Select.Windows) != 0 {
			return nil, errors.New("vibedb: partial aggregate fragment requires a grouped SELECT without HAVING or windows")
		}
		// The parser owns this tree and the prepared statement owns the parser's
		// arena. Mutating these final-only fields is therefore isolated to this
		// preparation and preserves placeholder ordinals and source diagnostics.
		tree.Select.OrderBy = nil
		tree.Select.Limit = nil
		tree.Select.Offset = nil
	}
	isMutationCTE := tree.Kind == sqlast.KindSelect && hasMutationCTE(tree.Select)
	totalParams := tree.Params()
	var mutCTESubTrees []*sqlast.Statement
	if isMutationCTE {
		var subParams int
		mutCTESubTrees, subParams, err = c.parseMutationCTESubTrees(ctx, tree, hasCustomFuncs)
		if err != nil {
			return nil, err
		}
		totalParams += subParams
	}
	if len(paramOrder) > 0 && len(paramOrder) != totalParams {
		return nil, fmt.Errorf(
			"vibedb: numbered parameter count %d does not match parsed placeholder count %d",
			len(paramOrder), totalParams,
		)
	}
	var paramKinds []ParamKind
	var paramPositions []int
	if isMutationCTE {
		paramKinds, paramPositions = mutationCTEParamKindsAndPositions(tree, mutCTESubTrees, totalParams)
	} else {
		if reusable != nil {
			paramKinds = reusable.kinds
		}
		paramKinds = statementParamKindsInto(paramKinds, tree)
		paramPositions = statementDocumentParamPositions(tree, paramKinds)
	}
	var s *stmt
	if reusable != nil {
		s = reusable.stmt
	}
	if s == nil {
		s = new(stmt)
	}
	*s = stmt{
		conn:           c,
		text:           ownedText,
		origText:       origText,
		parser:         parser,
		tree:           tree,
		params:         totalParams,
		paramOrder:     paramOrder,
		paramInputs:    paramInputs,
		paramKinds:     paramKinds,
		paramPositions: paramPositions,
	}
	if reusable != nil {
		s.rbacChecks, s.paramColumnTypes = reusable.checks, reusable.types[:0]
	}
	s.populateRBAC(tree)
	queryParameterTypes, err := queryParameterTypes(parameterTypes, s.paramKinds)
	if err != nil {
		return nil, err
	}
	if handled, err := c.prepareUtilityStmt(ctx, src, tree, s); handled {
		if err != nil {
			_ = s.Close()
			return nil, err
		}
		return s, nil
	}
	if c.memory != nil {
		s.tempOp = tree.Kind != sqlast.KindSelect
		s.hasTempDep = true
		if c.temps.propertyGraphs.len() != 0 {
			if err := wrongMemoryPropertyGraphTableTarget(tree, c.temps.propertyGraphs); err != nil {
				return nil, err
			}
		}
		if c.temps.views.len() != 0 {
			if err := s.expandMemoryViews(ctx, src); err != nil {
				return nil, err
			}
		}
	} else {
		s.tempOp, s.hasTempDep = c.classifyTempStatement(tree)
	}
	if c.db != nil && !s.tempOp {
		if err := c.validateViewStatementContext(ctx, src, tree); err != nil {
			return nil, err
		}
		viewQuery := tree.Select
		if tree.Kind == sqlast.KindInsert && tree.Insert.Source != nil {
			viewQuery = tree.Insert.Source
		}
		if viewQuery != nil && !s.hasTempDep {
			dependencies, err := c.expandPreparedViews(ctx, src, viewQuery)
			if err != nil {
				return nil, err
			}
			if len(dependencies) != 0 {
				s.views = &preparedViewState{dependencies: dependencies}
			}
		}
	}
	if err := c.validateSurfaceContext(ctx, src, tree); err != nil {
		return nil, err
	}
	if tree.Kind.IsQuery() {
		foldDegenerateConstHaving(tree.Select)
		err = c.prepareQueryStmt(ctx, src, tree, s, queryParameterTypes, reusable)
	} else {
		err = c.prepareMutationStmt(ctx, src, tree, s, queryParameterTypes, reusable)
	}
	if err == nil {
		if tree.Kind.IsQuery() {
			err = s.applyPreparedParamTypes(s.query, 0)
		} else {
			err = s.applyPreparedParamTypes(s.mutation, 0)
		}
	}
	if err == nil {
		err = s.buildInputParamMetadata()
	}
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	if err := s.validatePreparedViewDependencies(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	if s.query != nil && !s.explain {
		tsCols, tsErr := c.resolveStatementTimestampCols(ctx, s.query, tree.Select)
		if tsErr != nil {
			_ = s.Close()
			return nil, tsErr
		}
		s.timestampCols = tsCols
	}
	s.directIdleEligible = !s.mutationCTE && s.mutation == nil && !s.explain &&
		!s.referencesGraph && !s.tempOp && !s.hasTempDep && s.portal == nil &&
		s.views == nil && s.tree != nil && s.tree.Kind == sqlast.KindSelect &&
		s.tree.Select != nil && len(s.tree.Select.From) == 1 &&
		s.tree.Select.From[0].Kind == sqlast.RelationTable
	if poolEligible && poolEpoch != nil {
		s.poolKeySQL = origSrc
		s.poolPartialAgg = partialAggregate
		if len(origParamTypes) > 0 {
			s.poolParamTypes = slices.Clone(origParamTypes)
		}
	}
	return s, nil
}

func (c *conn) preparePortalStmt(origSrc string) (*stmt, bool, error) {
	parsed, ok, err := ParsePortalCommand(origSrc)
	if !ok {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	kind := sqlast.KindFetch
	switch {
	case parsed.IsClose:
		kind = sqlast.KindCloseCursor
	case parsed.IsMove:
		kind = sqlast.KindMove
	default:
		if _, err := parsed.Columns(&c.portals); err != nil {
			return nil, true, err
		}
	}
	portalCopy := parsed
	return &stmt{conn: c, text: strings.Clone(origSrc), tree: &sqlast.Statement{Kind: kind}, portal: &portalCopy}, true, nil
}

func (c *conn) parsePrepareStatement(
	ctx context.Context,
	src string,
	hasCustomFuncs bool,
	reusable *readScratch,
) (tree *sqlast.Statement, parser *sqlast.Parser, ownedText string, err error) {
	cancel := c.exec.Options.Cancel
	if reusable != nil {
		parser = reusable.parser
		if hasCustomFuncs {
			parser.SetFuncResolver(c.customFunction)
			defer parser.SetFuncResolver(nil)
		}
		ownedText = src
		if hook := reusable.hook; hook != nil {
			hook.ctx, hook.flag = ctx, cancel
			parser.SetCancellationCheck(hook.check)
		}
		tree = reusable.tree
		err = parser.ParseStatementWithCatalog(ctx, tree, src, c)
		if hook := reusable.hook; hook != nil {
			parser.SetCancellationCheck(nil)
			hook.ctx, hook.flag = nil, nil
		}
	} else if c.retainReadPreparation {
		// Parser tokens and query metadata borrow src. Own it before parsing.
		src = strings.Clone(src)
		ownedText = src
		parser = new(sqlast.Parser)
		if hasCustomFuncs {
			parser.SetFuncResolver(c.customFunction)
		}
		setReadPreparationCancellation(parser, ctx, cancel)
		tree = new(sqlast.Statement)
		err = parser.ParseStatementWithCatalog(ctx, tree, src, c)
		parser.SetCancellationCheck(nil)
	} else {
		// The tree and its names live in the parser's memory. Row locks, tables in
		// memory and views keep names after the statement closes, so this parser
		// is not for a second statement.
		var transient sqlast.Parser
		if hasCustomFuncs {
			transient.SetFuncResolver(c.customFunction)
		}
		setReadPreparationCancellation(&transient, ctx, cancel)
		tree = new(sqlast.Statement)
		err = transient.ParseStatementWithCatalog(ctx, tree, src, c)
	}
	if err != nil {
		var parseErr *sqlast.ParseError
		if errors.As(err, &parseErr) && parseErr.Msg == "statement is not valid UTF-8" {
			return nil, nil, "", errors.New("vibedb: SQL text must be valid UTF-8")
		}
		return nil, nil, "", err
	}
	if err := c.expandStatementDeclaredStars(ctx, tree, src); err != nil {
		return nil, nil, "", err
	}
	return tree, parser, ownedText, nil
}

func (c *conn) parseMutationCTESubTrees(
	ctx context.Context,
	tree *sqlast.Statement,
	hasCustomFuncs bool,
) ([]*sqlast.Statement, int, error) {
	if tree.Select == nil || tree.Select.With == nil {
		return nil, 0, nil
	}
	cancel := c.exec.Options.Cancel
	subTrees := make([]*sqlast.Statement, len(tree.Select.With.CTEs))
	subParams := 0
	for i := range tree.Select.With.CTEs {
		cte := &tree.Select.With.CTEs[i]
		if cte.MutationSQL == "" {
			continue
		}
		var subParser sqlast.Parser
		if hasCustomFuncs {
			subParser.SetFuncResolver(c.customFunction)
		}
		setReadPreparationCancellation(&subParser, ctx, cancel)
		subTree := new(sqlast.Statement)
		if err := subParser.ParseStatement(subTree, cte.MutationSQL); err != nil {
			return nil, 0, err
		}
		subTrees[i] = subTree
		subParams += subTree.Params()
	}
	return subTrees, subParams, nil
}

func (c *conn) prepareUtilityStmt(ctx context.Context, src string, tree *sqlast.Statement, s *stmt) (bool, error) {
	if isRBACStatementKind(tree.Kind) || isSavepointKind(tree.Kind) ||
		tree.Kind == sqlast.KindCreatePropertyGraph || tree.Kind == sqlast.KindDropPropertyGraph ||
		tree.Kind == sqlast.KindSetConfig || tree.Kind == sqlast.KindComment || tree.Kind == sqlast.KindAlterOwner {
		return true, nil
	}
	switch tree.Kind {
	case sqlast.KindCreateView, sqlast.KindDropView, sqlast.KindRefreshMaterializedView, sqlast.KindAnalyze:
		if c.memory != nil {
			s.tempOp = true
			s.views = &preparedViewState{ddl: &preparedViewDDL{create: tree.CreateView, drop: tree.DropView, refresh: tree.RefreshMaterializedView, analyze: tree.AnalyzeStmt}}
			return true, nil
		}
		ddl, err := c.prepareViewDDL(ctx, src, tree)
		if err != nil {
			return true, err
		}
		s.views = &preparedViewState{ddl: ddl}
		return true, nil
	case sqlast.KindCreateSequence, sqlast.KindAlterSequence, sqlast.KindDropSequence:
		ddl, err := prepareSequenceDDL(tree)
		if err != nil {
			return true, err
		}
		s.tempOp = c.memory != nil
		s.seqDDL = ddl
		return true, nil
	case sqlast.KindCreateExtension, sqlast.KindDropExtension:
		ddl, err := c.prepareExtensionDDL(src, tree)
		if err != nil {
			return true, err
		}
		s.tempOp = c.memory != nil
		s.extDDL = ddl
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
		return true, nil
	case sqlast.KindCreateTrigger, sqlast.KindDropTrigger:
		s.funcDDL = &preparedFunctionDDL{}
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
		return true, nil
	case sqlast.KindDo:
		block, err := c.prepareDo(ctx, src, tree.Do)
		if err != nil {
			return true, err
		}
		s.funcDDL = &preparedFunctionDDL{doBlock: block}
		return true, nil
	case sqlast.KindCreateProcedure, sqlast.KindDropProcedure, sqlast.KindCall:
		s.funcDDL = &preparedFunctionDDL{}
		if tree.Kind == sqlast.KindCall {
			return true, s.prepareCall(ctx)
		}
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
		return true, nil
	case sqlast.KindCreateFunction, sqlast.KindDropFunction:
		ddl, err := c.prepareFunctionDDL(src, tree)
		if err != nil {
			return true, err
		}
		s.funcDDL = ddl
		s.rbacSuperuser = true
		s.rbacAction = tree.Kind.String()
		return true, nil
	case sqlast.KindCreateIndex:
		if c.memory == nil && tree.CreateIndex != nil {
			if scKind, isSidecar := c.classifySidecarCreateIndex(ctx, tree.CreateIndex); isSidecar {
				ddl, err := c.prepareSidecarIndexDDL(scKind, tree)
				if err != nil {
					return true, err
				}
				s.sidecar = &stmtSidecarState{ddl: ddl}
				return true, nil
			}
			if tree.CreateIndex.Method == "hnsw" {
				ddl, err := c.prepareHNSWIndexDDL(tree)
				if err != nil {
					return true, err
				}
				s.hnswDDL = ddl
				return true, nil
			}
		}
	case sqlast.KindSelect:
		if hasMutationCTE(tree.Select) {
			if err := s.buildInputParamMetadata(); err != nil {
				return true, err
			}
			s.text = strings.Clone(src)
			s.mutationCTE = true
			return true, c.populateMutationCTEPreparedSchema(ctx, s)
		}
	}
	return false, nil
}

func (c *conn) prepareQueryStmt(
	ctx context.Context,
	src string,
	tree *sqlast.Statement,
	s *stmt,
	queryParameterTypes []query.ParameterType,
	reusable *readScratch,
) error {
	if tree.Kind == sqlast.KindSelect && tree.Select != nil {
		if expanded, ok := expandVirtualCatalogStar(ctx, c, src, tree.Select); ok {
			if parsed, parseErr := sqlast.ParseStatement(expanded); parseErr == nil && parsed != nil && parsed.Kind == sqlast.KindSelect && parsed.Select != nil {
				src = expanded
				*tree = *parsed
			}
		}
	}
	if err := c.bindStatementColumnTypes(ctx, tree, s, queryParameterTypes); err != nil {
		return err
	}
	if err := s.bindComputedOperands(src, tree, queryParameterTypes); err != nil {
		return err
	}
	var err error
	if reusable != nil && len(queryParameterTypes) == 0 {
		s.query, err = reusable.compiler.Prepare(src, tree.Select)
	} else {
		s.query, err = query.PrepareParsedStatementWithParameterTypes(src, tree.Select, queryParameterTypes)
	}
	if err != nil {
		return err
	}
	s.referencesGraph = s.query.ReferencesGraph(anyGraphName)
	if err := c.proveSQLPathComparisonDomains(ctx, src, tree.Select, s.query); err != nil {
		return err
	}
	if s.query.RequiresCatalog() {
		if c.db != nil && !s.hasTempDep {
			err = c.optimizePreparedJoins(ctx, s.query)
		} else if len(tree.Select.From) > 1 {
			err = s.query.OptimizeJoins(c.tempJoinStats)
		}
		if err != nil {
			return err
		}
	}
	s.explain = tree.Explain
	s.analyze = tree.Explain && tree.Analyze
	// Source requirements are properties of the prepared SELECT, not
	// of the wrapper that will consume it. EXPLAIN ANALYZE re-enters the
	// ordinary execution path, so it must retain the same join catalog or
	// primary-point fact as SELECT.
	if s.query.RequiresCatalog() || tree.Select.With != nil || s.hasTempDep {
		if reusable != nil && plainTableRead(tree.Select) {
			ref := tree.Select.From[0]
			s.dependencies = append(reusable.deps, physicalDependency{name: ref.Name, pos: ref.Pos})
		} else {
			s.dependencies = selectExecutablePhysicalDependencies(tree.Select)
		}
		s.catalogJoin = selectContainsJoin(tree.Select)
	}
	// A full-text residual needs the table postings even on a primary-key lookup.
	if c.memory != nil && !s.explain && !strings.Contains(src, "==>") && !s.query.RequiresCatalog() && serializableDirectRelationSelect(tree.Select, s.query.Table()) {
		if tbl, _, _ := c.temps.lookup(s.query.Table()); tbl != nil && !tbl.syntheticPK && len(tbl.primaries) <= 1 {
			s.pointPredicate = compilePrimaryPointPredicate(s.query.DrivingPredicate(), tbl.meta.PrimaryKey)
			if s.pointPredicate != nil {
				s.pointPath, s.pointCandidate = tbl.meta.PrimaryKey, true
			}
		}
	}
	if c.db == nil {
		return nil
	}
	if err := c.classifyQueryCatalogFacts(ctx, src, tree, s); err != nil {
		return err
	}
	if s.catalogJoin && !s.virtualCatalog && !s.hasTempDep && !s.explain && s.views == nil && len(s.dependencies) == 1 &&
		len(tree.Select.From) == 2 && s.query.Table() == tree.Select.From[0].Name && s.dependencies[0].name == s.query.Table() {
		s.joinScan = compilePrimarySelfScan(src, tree.Select, queryParameterTypes)
	}
	return nil
}

// classifyQueryCatalogFacts detects virtual pg_catalog/information_schema
// references and compiles primary-key/range/sidecar plans under db.mu.RLock.
func (c *conn) classifyQueryCatalogFacts(ctx context.Context, src string, tree *sqlast.Statement, s *stmt) error {
	if lockErr := rlockContext(ctx, &c.db.mu); lockErr != nil {
		return lockErr
	}
	defer c.db.mu.RUnlock()

	checkVirtual := func(name string) bool {
		if c.isTempName(name) {
			return false
		}
		isStat := c.virtualStatsMode && canonicalVirtualStatTable(name) != ""
		if !isVirtualCatalogTable(name) && !isStat {
			return false
		}
		if strings.HasPrefix(name, "pg_catalog.") || strings.HasPrefix(name, "information_schema.") {
			return true
		}
		if c.tx != nil && c.tx.ddl != nil {
			_, shadowed := c.tx.shadowTableLocked(name)
			return !shadowed
		}
		_, shadowed := c.db.tables.find(name)
		return !shadowed
	}
	hasVirtual := checkVirtual(s.query.Table())
	if !hasVirtual {
		for _, dep := range s.dependencies {
			if checkVirtual(dep.name) {
				hasVirtual = true
				break
			}
		}
	}
	if hasVirtual && !s.hasTempDep {
		s.virtualCatalog = true
		if len(s.dependencies) == 0 {
			s.dependencies = selectExecutablePhysicalDependencies(tree.Select)
		}
	}
	if s.query.RequiresCatalog() || s.virtualCatalog || s.hasTempDep {
		return nil
	}
	var t *table
	if c.tx != nil {
		if c.tx.ddl != nil {
			t, _ = c.tx.shadowTableLocked(s.query.Table())
		} else if layout, exists := c.tx.tableLayoutAtBegin(s.query.Table()); exists {
			t = layout.incarnation
		} else {
			t = c.db.tables.get(s.query.Table())
		}
	} else {
		t = c.db.tables.get(s.query.Table())
	}
	if t != nil {
		allowPrimaryPlan := true
		if tree.Kind == sqlast.KindSelect && tree.Select != nil && len(tree.Select.From) > 0 {
			from0 := &tree.Select.From[0]
			if from0.Kind != sqlast.RelationTable || from0.Query != nil || from0.Lateral != nil {
				allowPrimaryPlan = from0.Kind == sqlast.RelationCTE && s.query.CanFuseCTE()
			}
		}
		drivingPredicate := s.query.DrivingPredicate()
		if !allowPrimaryPlan {
			drivingPredicate = nil
		}
		s.rowQuery = !aggregates(tree.Select) && !s.query.UsesFullText() &&
			serializableDirectRelationSelect(tree.Select, s.query.Table())
		s.indexLookup = allowPrimaryPlan && s.rowQuery && readsIndexKey(drivingPredicate, t.meta)
		if allowPrimaryPlan {
			if len(t.primaries) <= 1 {
				s.primaryRange = compilePrimaryRangeProgram(drivingPredicate, t.meta.PrimaryKey)
				s.pointPredicate = compilePrimaryPointPredicate(drivingPredicate, t.meta.PrimaryKey)
				if s.pointPredicate != nil {
					s.pointPath, s.pointCandidate = t.meta.PrimaryKey, true
				}
				s.serialPointSafe = s.pointCandidate && serializableDirectRelationSelect(tree.Select, s.query.Table())
				s.primaryPoint = s.pointCandidate && s.pointPath == t.meta.PrimaryKey
			} else {
				s.primaryRange = compileCompositePrimaryRangeProgram(drivingPredicate, t.meta.primaryKeyPaths())
				if s.primaryRange != nil && s.primaryRange.exactPoint {
					s.compositePointCandidate = true
				}
			}
		}
	}
	if tree.Kind == sqlast.KindSelect && tree.Select != nil {
		s.hnswPlan = compileHNSWQueryPlan(src, tree.Select)
		s.sidecar = compileSidecarQueryPlans(src, tree.Select)
	}
	return nil
}

func (c *conn) prepareMutationStmt(
	ctx context.Context,
	src string,
	tree *sqlast.Statement,
	s *stmt,
	queryParameterTypes []query.ParameterType,
	reusable *readScratch,
) error {
	var domainTree *sqlast.SelectStmt
	switch tree.Kind {
	case sqlast.KindInsert:
		domainTree = tree.Insert.Source
	case sqlast.KindUpdate:
		domainTree = tree.Update.Filter
	case sqlast.KindDelete:
		domainTree = tree.Delete.Filter
	}
	if domainTree != nil {
		if err := c.validateSQLPathComparisonDomains(ctx, src, domainTree); err != nil {
			return err
		}
	}
	if err := c.bindStatementColumnTypes(ctx, tree, s, queryParameterTypes); err != nil {
		return err
	}
	if err := s.bindComputedOperands(src, tree, queryParameterTypes); err != nil {
		return err
	}
	var scratch *query.DMLScratch
	if reusable != nil {
		scratch = reusable.dml
	}
	var err error
	s.mutation, err = scratch.Prepare(src, tree, queryParameterTypes)
	if err != nil {
		return err
	}
	s.dependencies = dmlExecutablePhysicalDependencies(tree)
	if err := c.optimizeMutationJoins(ctx, s.mutation); err != nil {
		return err
	}
	if tree.Kind == sqlast.KindInsert && tree.Insert.Source != nil {
		s.applyInsertSourceDocumentParams()
		s.insertSource = &insertSelectPlan{
			statement:    s.mutation.InsertSource(),
			tree:         tree.Insert.Source,
			dependencies: selectExecutablePhysicalDependencies(tree.Insert.Source),
			catalogJoin:  selectContainsJoin(tree.Insert.Source),
		}
		if len(tree.Insert.Columns) != 0 {
			if err := c.prepareInsertSelectFields(ctx, s.insertSource, tree.Insert.Table, tree.Insert.Columns); err != nil {
				return err
			}
		}
	}
	switch tree.Kind {
	case sqlast.KindInsert:
		if tree.Insert.Returning != nil {
			s.query, err = query.PrepareParsedStatement(src, tree.Insert.Returning)
		}
	case sqlast.KindUpdate:
		if tree.Update.Returning != nil {
			s.query, err = query.PrepareParsedStatement(src, tree.Update.Returning)
		}
	case sqlast.KindDelete:
		if tree.Delete.Returning != nil {
			s.query, err = query.PrepareParsedStatement(src, tree.Delete.Returning)
		}
	case sqlast.KindMerge:
		if tree.Merge != nil {
			s.explain = tree.Explain
			s.analyze = tree.Explain && tree.Analyze
			if !tree.Explain && tree.Merge.Returning != nil {
				s.query, err = prepareMergeReturningQuery(tree.Merge)
			}
		}
	}
	if err != nil {
		return err
	}
	s.serialMutationSafe = serializableDirectMutationShape(tree) &&
		(s.query == nil || !s.query.RequiresCatalog())
	if s.serialMutationSafe {
		var where *sqlast.Expr
		switch tree.Kind {
		case sqlast.KindUpdate:
			where = tree.Update.Filter.Where
		case sqlast.KindDelete:
			where = tree.Delete.Filter.Where
		}
		if where != nil {
			s.pointPath, s.pointCandidate = primaryPredicateIdentity(where)
		}
	}
	return nil
}

func expandVirtualCatalogStar(ctx context.Context, c *conn, src string, sel *sqlast.SelectStmt) (string, bool) {
	expanded, ok := ExpandVirtualPGRolesStar(src, sel)
	if !ok {
		expanded, ok = ExpandVirtualPGExtensionStar(src, sel)
	}
	if !ok && c.virtualStatsMode {
		expanded, ok = expandVirtualStatStar(src, sel)
	}
	if !ok {
		return "", false
	}
	relName := sel.From[0].Name
	if !hasPrefixFoldASCII(relName, "pg_catalog.") {
		if c.db == nil {
			if tbl, _, _ := c.temps.lookup(relName); tbl != nil {
				return "", false
			}
		} else if lockErr := rlockContext(ctx, &c.db.mu); lockErr == nil {
			_, shadowed := c.db.tables.find(relName)
			c.db.mu.RUnlock()
			if shadowed {
				return "", false
			}
		}
	}
	return expanded, true
}
