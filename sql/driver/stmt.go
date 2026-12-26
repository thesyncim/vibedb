package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

type stmt struct {
	portal          *PortalCommand
	transitionChild *tableMeta
	triggerPlan     *localTriggerPlan
	conn            *conn
	text            string
	// origText retains the caller's pre-rewrite SQL whenever $n numbered
	// parameters were translated into positional '?' placeholders so original
	// SQL identity is never collapsed to rewritten '?' text.
	origText string
	// parser owns the arenas backing tree. Keeping it beside the AST makes the
	// retained preparation lifetime explicit; the reuse lane can account every
	// parser chunk before parking a statement.
	parser             *sqlast.Parser
	tree               *sqlast.Statement
	query              *query.Statement
	joinScan           *primarySelfScan
	mutation           *query.DMLStatement
	insertSource       *insertSelectPlan
	views              *preparedViewState
	seqDDL             *preparedSequenceDDL
	extDDL             *preparedExtensionDDL
	funcDDL            *preparedWASMFuncDDL
	hnswDDL            *preparedHNSWIndexDDL
	hnswPlan           *hnswQueryPlan
	sidecar            *stmtSidecarState
	pointPredicate     *sqlast.Expr
	projection         *columnProjection
	pointPath          string
	pointCandidate     bool
	rowKeys            rowKeys
	pointProjSc        *durable.PointFieldScratch
	pointProjVals      [8]durable.PointFieldValue
	vrs1Cache          *stmtVRS1Cache
	direct             *directRead
	vrs1JoinCache      *stmtVRS1JoinCache
	complexPlan        *complexRouterPlan
	primaryRange       *primaryRangeProgram
	primaryPoint       bool
	serialPointSafe    bool
	indexLookup        bool // reads the rows of one index key
	rowQuery           bool // reads one table and aggregates nothing
	serialMutationSafe bool
	catalogJoin        bool
	virtualCatalog     bool
	mutationCTE        bool
	returningCTE       *stmt
	returningEpoch     uint64
	tempOp             bool
	hasTempDep         bool
	referencesGraph    bool
	params             int
	paramOrder         []int
	paramInputs        int
	paramKinds         []ParamKind
	// inputParam* slices store per-$n-input metadata mapped through paramOrder
	// for Prepared inspection APIs; they remain nil for positional '?' queries.
	inputParamKinds              []ParamKind
	inputParamTypes              []ParamType
	inputParamTypePositions      []int
	inputParamTypeTargetDefaults []bool
	inputParamPositions          []int
	// paramTypes is absent for the ordinary schemaless path. It is allocated
	// only when statement analysis constrains at least one scalar parameter to
	// an exact SQL input domain.
	paramTypes []ParamType
	// paramTypePositions stores the first authored byte position plus one for
	// inferred typed parameters. It is absent with paramTypes and is consumed by
	// protocol adapters only when reporting a Parse-time type conflict.
	paramTypePositions []int
	// paramTypeTargetDefaults is absent unless PostgreSQL's unresolved target-list
	// rule supplied a parameter's text type. It is cold metadata only; execution
	// never reads it.
	paramTypeTargetDefaults []bool
	// paramPositions stores authored byte positions plus one for document
	// placeholders only. It remains nil for the scalar-only path.
	paramPositions        []int
	paramColumnTypes      []sqlast.SQLType
	computed              *computedArgs
	timestampCols         []sqlast.TimestampTypeKind
	mutCTECols            []string
	mutCTESchema          []query.OutputColumn
	dependencies          []physicalDependency
	rbacChecks            []rbacRequirement
	rbacSuperuser         bool
	rbacAction            string
	explain               bool
	analyze               bool
	closed                bool
	primaryRangePathOwned bool
	// reuseRetainedBytes is populated when the binding-specific query state is
	// detached. It lets the cache account the query helper once without
	// rebuilding or mutating it a second time while measuring the slot.
	reuseRetainedBytes int64
}

var (
	_ sqldriver.Stmt             = (*stmt)(nil)
	_ sqldriver.StmtExecContext  = (*stmt)(nil)
	_ sqldriver.StmtQueryContext = (*stmt)(nil)
)

func (s *stmt) NumInput() int {
	if s.paramInputs > 0 {
		return s.paramInputs
	}
	return s.params
}

type preparedParameterTyper interface {
	NumParams() int
	ParameterType(int) query.ParameterType
}

type preparedParameterTypePositioner interface {
	ParameterTypePosition(int) int
}

type preparedParameterTypeTargetDefaulter interface {
	ParameterTypeTargetDefault(int) bool
}

func (s *stmt) applyPreparedParamTypes(statement preparedParameterTyper, base int) error {
	if s == nil || statement == nil || statement.NumParams() == 0 {
		return nil
	}
	own := statement.NumParams()
	if s.computed != nil && own > s.params {
		own = s.params // the statement's computed parameters have no caller
	}
	if base < 0 || base > s.params || own > s.params-base {
		return fmt.Errorf(
			"vibedb: query parameter range [%d,%d) exceeds statement parameter count %d",
			base, base+own, s.params,
		)
	}
	positioner, hasPositions := statement.(preparedParameterTypePositioner)
	defaulter, hasTargetDefaults := statement.(preparedParameterTypeTargetDefaulter)
	for local := range own {
		var inferred ParamType
		switch statement.ParameterType(local) {
		case query.ParameterTypeUnspecified:
			continue
		case query.ParameterTypeBool:
			inferred = ParamTypeBool
		case query.ParameterTypeText:
			inferred = ParamTypeText
		case query.ParameterTypeVarchar:
			inferred = ParamTypeVarchar
		case query.ParameterTypeName:
			inferred = ParamTypeName
		case query.ParameterTypeBPChar:
			inferred = ParamTypeBPChar
		case query.ParameterTypeOther:
			inferred = ParamTypeOther
		default:
			return fmt.Errorf(
				"vibedb: query returned invalid type metadata for parameter %d", local+1,
			)
		}
		ordinal := base + local
		if ordinal >= len(s.paramKinds) || s.paramKinds[ordinal] != ParamScalar {
			return fmt.Errorf(
				"vibedb: parameter %d cannot be both a JSON document and %s",
				ordinal+1, inferred,
			)
		}
		if s.paramTypes == nil {
			s.paramTypes = make([]ParamType, s.params)
		}
		if existing := s.paramTypes[ordinal]; existing != ParamTypeUnspecified && existing != inferred {
			return fmt.Errorf(
				"vibedb: parameter %d cannot be both %s and %s",
				ordinal+1, existing, inferred,
			)
		}
		s.paramTypes[ordinal] = inferred
		if hasTargetDefaults && defaulter.ParameterTypeTargetDefault(local) {
			if s.paramTypeTargetDefaults == nil {
				s.paramTypeTargetDefaults = make([]bool, s.params)
			}
			s.paramTypeTargetDefaults[ordinal] = true
		} else if ordinal < len(s.paramTypeTargetDefaults) {
			s.paramTypeTargetDefaults[ordinal] = false
		}
		if hasPositions {
			position := positioner.ParameterTypePosition(local)
			if position >= 0 {
				if s.paramTypePositions == nil {
					s.paramTypePositions = make([]int, s.params)
				}
				encoded := position + 1
				if s.paramTypePositions[ordinal] == 0 ||
					encoded < s.paramTypePositions[ordinal] {
					s.paramTypePositions[ordinal] = encoded
				}
			}
		}
	}
	return nil
}

func (s *stmt) checkArgumentCount(got int) error {
	want := s.NumInput()
	if got == want {
		return nil
	}
	return fmt.Errorf(
		"vibedb: statement expects %d arguments, got %d",
		want, got,
	)
}

func (s *stmt) checkPositionalArgumentCount(got int) error {
	want := s.params
	if got == want {
		return nil
	}
	return fmt.Errorf(
		"vibedb: statement expects %d arguments, got %d",
		want, got,
	)
}

func (s *stmt) preflightExec(got int) error {
	if s.closed {
		return errors.New("vibedb: statement is closed")
	}
	if s.portal != nil && s.portal.IsClose {
		return s.checkArgumentCount(got)
	}
	if s.tree != nil && (isSavepointKind(s.tree.Kind) || isRBACStatementKind(s.tree.Kind) || s.tree.Kind == sqlast.KindSetConfig || s.tree.Kind == sqlast.KindComment || s.tree.Kind == sqlast.KindAlterOwner || s.tree.Kind == sqlast.KindCreatePropertyGraph || s.tree.Kind == sqlast.KindDropPropertyGraph) {
		return s.checkArgumentCount(got)
	}
	if s.mutation == nil && (s.views == nil || s.views.ddl == nil) && s.seqDDL == nil && s.extDDL == nil && s.funcDDL == nil && s.hnswDDL == nil && (s.sidecar == nil || s.sidecar.ddl == nil) {
		return errors.New("vibedb: SELECT returns rows; use Query")
	}
	if s.query != nil || s.explain || (s.tree != nil && s.tree.Kind == sqlast.KindMerge && s.tree.Merge != nil && s.tree.Merge.Returning != nil) {
		if s.explain {
			return errors.New("vibedb: EXPLAIN returns rows; use Query")
		}
		return fmt.Errorf("vibedb: %s RETURNING returns rows; use Query", s.tree.Kind)
	}
	return s.checkArgumentCount(got)
}

func (s *stmt) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	if s.triggerPlan != nil {
		for _, child := range s.triggerPlan.children {
			child.step.Close()
		}
		for _, step := range s.triggerPlan.steps {
			step.Close()
		}
		s.triggerPlan = nil
	}
	if s.joinScan != nil {
		s.joinScan.query.Release()
		s.joinScan = nil
	}
	if s.query != nil {
		s.query.Release()
	}
	if s.mutation != nil {
		s.mutation.Release()
	}
	if s.computed != nil {
		s.computed.close()
		s.computed = nil
	}
	if s.parser != nil {
		s.parser.Release()
	}
	// Both prepared forms borrow the parsed tree, whose arenas can be as large
	// as the bounded SQL input. Keep only the scalar parameter count needed by
	// NumInput after Close; a caller retaining a closed Stmt must not retain the
	// parser and compiler high-water storage with it.
	s.tree = nil
	s.parser = nil
	s.query = nil
	s.mutation = nil
	s.insertSource = nil
	if s.views != nil && s.views.ddl != nil && s.views.ddl.refreshPlan != nil {
		_ = s.views.ddl.refreshPlan.Close()
	}
	s.views = nil
	if s.returningCTE != nil {
		_ = s.returningCTE.Close()
		s.returningCTE = nil
	}
	if s.hnswPlan != nil {
		s.hnswPlan.release()
	}
	if s.sidecar != nil {
		s.sidecar.release()
	}
	s.seqDDL = nil
	s.extDDL = nil
	if s.funcDDL != nil && s.funcDDL.call != nil {
		_ = s.funcDDL.call.Close()
	}
	s.funcDDL = nil
	s.hnswDDL = nil
	s.hnswPlan = nil
	s.sidecar = nil
	s.pointPredicate = nil
	s.vrs1JoinCache = nil
	if p := s.projection; p != nil && s.conn != nil && s.conn.temps != nil {
		p.schema = nil
		clear(p.cells)
		clear(p.result.Columns)
		s.conn.temps.spareProjection = p
	}
	s.projection = nil
	s.pointPath, s.rowKeys = "", rowKeys{}
	s.pointCandidate = false
	s.primaryRange = nil
	s.primaryPoint = false
	s.serialPointSafe = false
	s.indexLookup, s.rowQuery = false, false
	s.serialMutationSafe = false
	s.catalogJoin = false
	s.virtualCatalog = false
	s.tempOp = false
	s.hasTempDep = false
	if s.paramInputs > 0 {
		s.params = s.paramInputs
		s.paramInputs = 0
	}
	s.paramOrder = nil
	s.paramKinds = nil
	s.inputParamKinds = nil
	s.inputParamTypes = nil
	s.inputParamTypePositions = nil
	s.inputParamTypeTargetDefaults = nil
	s.inputParamPositions = nil
	s.paramTypes = nil
	s.paramTypePositions = nil
	s.paramTypeTargetDefaults = nil
	s.paramPositions = nil
	s.paramColumnTypes = nil
	s.timestampCols = nil
	s.mutCTECols = nil
	s.mutCTESchema = nil
	s.dependencies = nil
	s.rbacChecks = nil
	s.rbacSuperuser = false
	s.rbacAction = ""
	s.explain = false
	s.analyze = false
	s.primaryRangePathOwned = false
	s.conn = nil
	s.text = ""
	s.origText = ""
	s.reuseRetainedBytes = 0
	return nil
}

func (s *stmt) Query(values []sqldriver.Value) (sqldriver.Rows, error) {
	if s.closed {
		return nil, errors.New("vibedb: statement is closed")
	}
	if s.mutationCTE {
		if err := s.checkRBAC(); err != nil {
			return nil, err
		}
		if err := s.checkArgumentCount(len(values)); err != nil {
			return nil, err
		}
		if err := checkSQLValues(values); err != nil {
			return nil, err
		}
		args, err := s.conn.bindPositionalValues(values, s.paramOrder, s.NumInput())
		if err != nil {
			return nil, err
		}
		return s.queryMutationCTEArgs(backgroundContext, args)
	}
	if s.query == nil && !s.explain && s.outputProcedure() == nil && (s.portal == nil || s.portal.IsClose) {
		return nil, fmt.Errorf("vibedb: %s returns no rows; use Exec", s.tree.Kind)
	}
	if err := s.checkArgumentCount(len(values)); err != nil {
		return nil, err
	}
	if err := checkSQLValues(values); err != nil {
		return nil, err
	}
	args, err := s.conn.bindPositionalValues(values, s.paramOrder, s.NumInput())
	if err != nil {
		return nil, err
	}
	return s.queryRows(backgroundContext, args)
}

// QueryContext bridges ctx into the executor only for the duration of this
// materializing query. The watcher exists only for a cancellable context; the
// background path retains the same nil CancelFlag used by Query.
func (s *stmt) QueryContext(
	ctx context.Context,
	values []sqldriver.NamedValue,
) (rowset sqldriver.Rows, err error) {
	if s.closed {
		return nil, errors.New("vibedb: statement is closed")
	}
	if s.mutationCTE {
		if err := s.checkRBAC(); err != nil {
			return nil, err
		}
		if err := s.checkArgumentCount(len(values)); err != nil {
			return nil, err
		}
		if err := checkSQLNamedValues(values); err != nil {
			return nil, err
		}
		args, err := s.conn.bindNamedValues(values, s.paramOrder, s.NumInput())
		if err != nil {
			return nil, err
		}
		return s.queryMutationCTEArgs(ctx, args)
	}
	if s.query == nil && !s.explain && s.outputProcedure() == nil && (s.portal == nil || s.portal.IsClose) {
		return nil, fmt.Errorf("vibedb: %s returns no rows; use Exec", s.tree.Kind)
	}
	if err := s.checkArgumentCount(len(values)); err != nil {
		return nil, err
	}
	if err := checkSQLNamedValues(values); err != nil {
		return nil, err
	}
	args, err := s.conn.bindNamedValues(values, s.paramOrder, s.NumInput())
	if err != nil {
		return nil, err
	}
	scope, err := s.conn.beginContextCancellation(ctx)
	if err != nil {
		clear(args)
		return nil, err
	}
	if scope != nil {
		defer func() { err = scope.finish(err) }()
	}
	if r, ok, err := s.tryExecVRS1Query(ctx, args); ok {
		return r, err
	}
	if r, ok, err := s.tryExecVRS1JoinQuery(ctx, args); ok {
		return r, err
	}
	if r, ok, err := s.tryExecPGFTSCount(ctx, args); ok {
		return r, err
	}
	if r, ok, err := s.tryExecComplexRouterQuery(ctx, args); ok {
		return r, err
	}
	return s.queryRows(ctx, args)
}

// queryRows is the typed query primitive shared by database/sql and the public
// runtime. args must be connection-owned storage: it is cleared on return so an
// idle session never pins caller values. Runtime callers copy interface headers
// into conn.args before arriving here.
func (s *stmt) tryFastDirectPointQuery(ctx context.Context, args []any) (*rows, bool, error) {
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		return nil, true, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		return nil, true, err
	}
	if err := s.conn.usable(ctx); err != nil {
		return nil, true, err
	}
	if s.conn.open {
		return nil, true, errors.New("vibedb: close the current rows before querying again on this connection")
	}
	if err := s.checkRBAC(); err != nil {
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	c := s.conn
	c.db.mu.RLock()
	t, ok := c.db.tables[s.query.Table()]
	if !ok || t == nil || t.meta.Partitioning != nil || t.meta.isUnpopulatedMatView() || t.collection == nil || s.pointPath != t.rowKeyPath() {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	limits, limitErr := tableMutationLimits(t)
	if limitErr != nil {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	keys, keyErr := c.bindPointPredicateKeys(s.pointPredicate, args, limits.MaxKeyBytes)
	if keyErr != nil || len(keys) != 1 {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	memLimit, memErr := driverQueryMemory(c.exec.Options)
	if memErr != nil {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	if !t.isColumnar() {
		if whereKey, _, projKeys, specOK := s.query.DirectPointSpec(); specOK && len(projKeys) <= len(s.pointProjVals) {
			if s.pointProjSc == nil {
				s.pointProjSc = new(durable.PointFieldScratch)
			}
			whereVal, pFound, pSupported, pErr := t.collection.ProjectPointFields(
				byteview.Bytes(keys[0]), whereKey, projKeys, s.pointProjVals[:len(projKeys)], s.pointProjSc,
			)
			c.db.mu.RUnlock()
			if pErr == nil && pSupported && pFound {
				cur, filled, fillErr := s.query.FillDirectPointValues(&c.exec, whereVal, s.pointProjVals[:len(projKeys)], args)
				if filled {
					if fillErr != nil {
						return nil, true, fillErr
					}
					if err := contextCheckpoint(ctx); err != nil {
						return nil, true, err
					}
					c.open = true
					return c.resetRows(s, cur, nil), true, nil
				}
			}
			// Re-acquire RLock for fallback path only when direct projection declined.
			c.db.mu.RLock()
			t, ok = c.db.tables[s.query.Table()]
			if !ok || t == nil || t.meta.isUnpopulatedMatView() || t.collection == nil || s.pointPath != t.rowKeyPath() {
				c.db.mu.RUnlock()
				return nil, false, nil
			}
		}
	}
	document := c.pointRaw[:0]
	var found bool
	var readErr error
	if t.isColumnar() {
		document, found, readErr = getColumnarRowJSONFromTable(document, t.collection, byteview.Bytes(keys[0]))
	} else {
		document, found, readErr = t.collection.AppendDocument(document, byteview.Bytes(keys[0]))
	}
	c.pointRaw = document
	c.db.mu.RUnlock()
	if readErr != nil || !found {
		return nil, false, nil
	}
	if memLimit >= 0 && int64(len(keys[0]))+int64(len(document)) > memLimit {
		return nil, false, nil
	}
	c.pointSource.Bind(document)
	cur, handled, runErr := s.query.RunDirectPointRaw(&c.exec, document, args, query.FromValidatedRaw(&c.pointSource))
	if !handled {
		return nil, false, nil
	}
	if runErr != nil {
		return nil, true, runErr
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, true, err
	}
	c.open = true
	return c.resetRows(s, cur, nil), true, nil
}

func (s *stmt) queryRows(ctx context.Context, args []any) (*rows, error) {
	return s.queryRowsCandidates(ctx, args, nil, nil, nil)
}

func (s *stmt) queryRowsCandidates(
	ctx context.Context,
	args []any,
	primaryPaths [][]byte,
	candidateKeys [][]byte,
	open pagedReader,
) (*rows, error) {
	defer clear(args)
	candidateRead := candidateKeys != nil
	if s.closed {
		return nil, errors.New("vibedb: statement is closed")
	}
	if !candidateRead && s.query != nil && s.query.IsDirectPoint() &&
		s.conn.pointRead == nil && s.conn.tx == nil && !s.conn.inExplicitTransaction() &&
		s.conn.clock.depth == 0 && !s.mutationCTE && s.mutation == nil && !s.explain &&
		!s.referencesGraph && !s.tempOp && !s.hasTempDep && s.portal == nil &&
		s.outputProcedure() == nil && s.views == nil && s.conn.exec.Options.Graph == nil &&
		s.pointCandidate && len(s.dependencies) <= 1 && s.conn.db != nil &&
		(s.conn.db.wasmFuncs == nil || s.conn.db.wasmFuncs.Count() == 0) {
		if r, ok, err := s.tryFastDirectPointQuery(ctx, args); ok {
			return r, err
		}
	}
	s.conn.enterStatement(ctx)
	defer s.conn.leaveStatement()
	s.conn.applyTrgmExecOptions()
	isScalarGraphCandidate := s.query != nil && s.query.Table() == "" && len(s.dependencies) == 0 && !s.mutationCTE && !s.explain
	if s.referencesGraph && isScalarGraphCandidate && (s.conn.exec.Options.Graph == nil || s.conn.exec.Options.Graph.Catalog == nil) &&
		s.conn.hasPersistentPropertyGraphs() {
		s.conn.attachSessionGraphsIfNeeded()
	}
	if g := s.conn.exec.Options.Graph; g != nil {
		previous := g.Context
		g.Context = ctx
		if catalog, ok := g.Catalog.(*sessionGraphs); ok {
			catalog.scalar = isScalarGraphCandidate
		}
		defer func() {
			if catalog, ok := g.Catalog.(*sessionGraphs); ok {
				catalog.finish()
			}
			g.Context = previous
		}()
	}
	if (s.mutationCTE || s.mutation != nil) && s.conn.memory != nil {
		s.conn.temps.beforeWrite()
	}
	if s.mutationCTE {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys do not support data-modifying CTEs")
		}
		if err := s.checkPositionalArgumentCount(len(args)); err != nil {
			return nil, err
		}
		if err := s.conn.usable(ctx); err != nil {
			return nil, err
		}
		if s.conn.open {
			return nil, errors.New("vibedb: close the current rows before querying again on this connection")
		}
		if err := s.checkRBAC(); err != nil {
			return nil, err
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		return s.queryMutationCTEArgs(ctx, args)
	}
	if s.query == nil && !s.explain && s.outputProcedure() == nil && (s.portal == nil || s.portal.IsClose) {
		return nil, fmt.Errorf("vibedb: %s returns no rows; use Exec", s.tree.Kind)
	}
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		return nil, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		return nil, err
	}
	if err := s.conn.usable(ctx); err != nil {
		return nil, err
	}
	if s.conn.open {
		return nil, errors.New("vibedb: close the current rows before querying again on this connection")
	}
	if err := s.checkRBAC(); err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if s.portal != nil {
		cur, err := s.portal.Fetch(&s.conn.portals, &s.conn.exec)
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cur, nil), nil
	}
	if s.outputProcedure() != nil {
		if candidateRead || s.conn.pointRead != nil {
			return nil, errors.New("CALL does not accept candidate reads")
		}
		firstPortal := len(s.conn.portals.entries)
		if _, err := s.execCall(ctx, args, &s.conn.exec); err != nil {
			return nil, err
		}
		cur, err := query.NewResultCursor(&s.conn.exec.Result)
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		r := s.conn.resetRows(s, cur, nil)
		// CALL appends exports in declaration order. The connection
		// cannot modify the registry until the result is closed.
		if len(s.conn.portals.entries) > firstPortal {
			r.pendingPortals = s.conn.portals.entries[firstPortal:]
		}
		return r, nil
	}
	if s.conn.pointRead != nil {
		return s.queryPointExecution(ctx, args, primaryPaths, candidateKeys)
	}
	if s.tempOp || s.hasTempDep {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys do not support temporary tables")
		}
		return s.queryTempRows(ctx, args, open)
	}
	if s.explain {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys cannot execute EXPLAIN")
		}
		if s.tree != nil && s.tree.Kind == sqlast.KindMerge && s.tree.Merge != nil {
			m := s.tree.Merge
			plan := fmt.Sprintf("Merge on %s (clauses=%d)", m.TargetTable, len(m.Clauses))
			if s.analyze {
				if err := s.conn.requireDirectWriteAllowed(); err != nil {
					return nil, err
				}
				started := time.Now()
				affected, _, _, err := s.conn.runMergeInternal(ctx, m, args, false)
				if err != nil {
					return nil, err
				}
				plan = fmt.Sprintf("%s (actual rows=%d time=%s)", plan, affected, time.Since(started))
			}
			s.conn.open = true
			return s.conn.resetRows(s, query.NewTextCursor("QUERY PLAN", plan), nil), nil
		}
		if s.analyze {
			return s.analyzeRows(ctx, args)
		}
		if s.conn.tx != nil {
			var views []viewDependency
			if s.views != nil {
				views = s.views.dependencies
			}
			if err := s.conn.tx.refreshStatementCut(
				ctx, s.query.Table(), s.dependencies, views,
			); err != nil {
				return nil, err
			}
		}
		plan, err := s.explainPlan(ctx, args)
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(
			s, query.NewTextCursor("QUERY PLAN", plan), nil,
		), nil
	}
	if s.tree != nil && s.tree.Kind == sqlast.KindMerge && s.tree.Merge != nil && s.tree.Merge.Returning != nil {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys require a read-only SELECT")
		}
		if err := s.conn.requireDirectWriteAllowed(); err != nil {
			return nil, err
		}
		cursor, err := s.conn.queryMergeReturningCursor(ctx, s.tree.Merge, args, s.query.Columns())
		if err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}
	if s.mutation != nil {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys require a read-only SELECT")
		}
		if err := s.conn.requireDirectWriteAllowed(); err != nil {
			return nil, err
		}
		var cursor query.Cursor
		if s.conn.tx != nil {
			if handled, cur, txErr := s.conn.tx.tryExecExtendedMutationReturningContext(ctx, s, args); handled {
				cursor, err = cur, txErr
			} else {
				cursor, err = s.conn.tx.execPreparedMutationReturningContext(
					ctx, s, args,
				)
			}
		} else {
			cursor, err = s.conn.preparedMutationReturningContext(
				ctx, s, args,
			)
			if err != nil && errors.Is(err, durable.ErrBatchTooLarge) && s.stagedAutocommitEligible(0) {
				cursor, err = s.queryStagedAutocommit(ctx, args)
			}
		}
		if err != nil {
			s.conn.dropReturningStream()
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}
	// A source-independent SELECT or compound (including bare/all-VALUES) uses the
	// complete prepared set runtime and its ordinary result/intermediate
	// accounts. The parser and dependency walk prove that a statement reaching
	// this branch has no physical relation, so it cannot divert a stored-row
	// query or its transaction snapshot.
	if sourceIndependentStatement(s.query) {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys require one physical table")
		}
		if s.conn.tx != nil && s.views != nil && len(s.views.dependencies) != 0 {
			if err := s.conn.tx.refreshStatementCut(
				ctx, "", nil, s.views.dependencies,
			); err != nil {
				return nil, err
			}
		}
		if err := s.validatePreparedViewDependencies(ctx); err != nil {
			return nil, err
		}
		cursor, runErr := s.query.RunInto(&s.conn.exec, query.Source{}, args)
		if runErr != nil {
			return nil, runErr
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}
	if s.virtualCatalog {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys do not support virtual catalog queries")
		}
		return s.queryVirtualCatalogRows(ctx, args)
	}
	if s.tree != nil && s.tree.Kind == sqlast.KindSelect && s.tree.Select != nil &&
		s.tree.Select.LockMode != sqlast.RowLockNone {
		if candidateRead {
			return nil, errors.New("vibedb: candidate keys do not support row-locking SELECT")
		}
		return s.queryLockedRows(ctx, args)
	}
	if s.conn.tx != nil {
		if err := s.conn.tx.beginQueryStatement(ctx, s); err != nil {
			return nil, err
		}
		if err := s.validateTransactionViewDependencies(); err != nil {
			return nil, err
		}
		if s.transactionRequiresCatalogSource() {
			if candidateRead {
				return nil, errors.New("vibedb: candidate keys do not support catalog joins")
			}
			for _, dependency := range s.dependencies {
				if st := s.conn.tx.tables[dependency.name]; st != nil && st.incarnation != nil &&
					st.incarnation.meta.isUnpopulatedMatView() {
					return nil, fmt.Errorf(
						"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
						ErrMaterializedViewNotPopulated, dependency.name,
					)
				}
			}
			if open != nil && s.pageJoinEligible(false) {
				return nil, open.openPaged(ctx, s, args, nil, nil)
			}
			if cursor, handled, err := s.tryRunTxCleanDurableCatalog(ctx, args); handled {
				if err != nil {
					return nil, err
				}
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
				s.conn.open = true
				return s.conn.resetRows(s, cursor, nil), nil
			}
			if s.txDirectJoinEligible() {
				txJoinSrc := s.conn.bindTransactionJoinIndexSource(s.conn.tx, s.dependencies)
				txJoinRows := maxTransactionDependencyRows(s.conn.tx, s.dependencies)
				prevWorkers := s.conn.exec.Options.Workers
				if w := driverDynamicWorkers(prevWorkers, txJoinRows, false); w != prevWorkers {
					s.conn.exec.Options.Workers = w
				}
				s.conn.exec.Options.JoinIndexSource = txJoinSrc
				cursor, err := s.query.RunInto(&s.conn.exec, query.Source{}, args)
				s.conn.exec.Options.JoinIndexSource = nil
				s.conn.exec.Options.Workers = prevWorkers
				s.conn.unbindJoinIndexSource()
				if err != nil {
					return nil, err
				}
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
				s.conn.open = true
				return s.conn.resetRows(s, cursor, nil), nil
			}
			if len(s.dependencies) == 0 && s.query.Table() == "" {
				cursor, err := s.query.RunInto(&s.conn.exec, query.Source{}, args)
				if err != nil {
					return nil, err
				}
				if err := contextCheckpoint(ctx); err != nil {
					return nil, err
				}
				s.conn.open = true
				return s.conn.resetRows(s, cursor, nil), nil
			}
			source, err := s.conn.materializeTransactionJoinSource(
				ctx, s.conn.tx, s.query.Table(), s.dependencies)
			if err != nil {
				return nil, err
			}
			txJoinRows := maxTransactionDependencyRows(s.conn.tx, s.dependencies)
			prevWorkers := s.conn.exec.Options.Workers
			if w := driverDynamicWorkers(prevWorkers, txJoinRows, false); w != prevWorkers {
				s.conn.exec.Options.Workers = w
				defer func() { s.conn.exec.Options.Workers = prevWorkers }()
			}
			cursor, err := s.query.RunInto(&s.conn.exec, source, args)
			if err != nil {
				return nil, err
			}
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			s.conn.open = true
			return s.conn.resetRows(s, cursor, nil), nil
		}
		state, ok := s.conn.tx.tables[s.query.Table()]
		if !ok {
			return nil, s.missingDependency(s.query.Table(), true)
		}
		if state.incarnation != nil && state.incarnation.meta.isUnpopulatedMatView() {
			return nil, fmt.Errorf(
				"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
				ErrMaterializedViewNotPopulated, s.query.Table(),
			)
		}
		if candidateRead && !primaryPathsMatchTable(primaryPaths, state.primaryKey, state.primaryKeys) {
			return nil, errors.New("vibedb: candidate primary path does not match the live table")
		}
		if open != nil && state.snapshot != nil && s.pageCursorEligible() {
			return nil, open.openPaged(ctx, s, args, nil, state)
		}
		var source query.Source
		var txNeedVectorExt bool
		pointPredicate := s.pointPredicate
		pointRead := candidateRead || s.pointCandidate && s.pointPath == state.rowKeyPath()
		if pointRead && s.conn.tx.isolation == IsolationSerializable {
			if !candidateRead {
				_, pointRead = s.conn.tx.serializablePointQuery(s)
			}
		}
		// A search over a point read parses against the base snapshot's tin
		// index, which is the read state only when nothing is staged. Staged
		// rows' terms live in the overlay, whose source indexes them.
		fullTextBase := state.snapshot != nil && !state.truncated && state.writes.count() == 0 &&
			(state.readCut == nil || state.readCut.FullOwnership())
		if pointRead && s.query.UsesFullText() && !fullTextBase {
			pointRead = false
		}
		if pointRead {
			var keys []string
			var keyErr error
			if candidateRead {
				keys, keyErr = s.conn.borrowPointCandidateKeys(
					candidateKeys, state.limits.MaxKeyBytes,
				)
			} else {
				keys, keyErr = s.conn.bindPointPredicateKeys(
					pointPredicate, args, state.limits.MaxKeyBytes)
			}
			if keyErr != nil {
				return nil, keyErr
			}
			s.conn.tx.trackSerializablePointReads(state, keys)
			source, err = s.conn.pointTransactionSource(
				ctx, state, keys, s.views == nil && !s.query.RequiresCatalog(),
			)
			if !candidateRead && errors.Is(err, errPointMaterializationTooLarge) {
				source, err = s.conn.tx.querySource(s.query.Table())
			} else if err == nil && s.query.UsesFullText() {
				source = source.WithFullTextSnapshot(state.snapshot)
			}
		} else if !state.incarnation.isColumnar() && s.transactionPrimaryRangeEligible(state) {
			bounds, eligible, empty, bindErr := s.conn.bindPrimaryRangeProgram(s.primaryRange, args, state.limits.MaxKeyBytes)
			switch {
			case bindErr != nil:
				err = bindErr
			case empty:
				source = query.FromSnapshot(store.Snapshot{})
			case !eligible:
				source, err = s.conn.tx.querySource(s.query.Table())
			default:
				s.conn.fileRange.Bind(bounds.lower, bounds.upper, bounds.lowerExclusive)
				s.conn.fileRange.BindPrimaryOrder(s.primaryRange.path)
				if s.primaryRange.coversPredicate {
					s.conn.fileRange.BindPrimaryPredicate(s.primaryRange.path)
				}
				if state.readCut != nil && !state.readCut.FullOwnership() {
					// A replica owning part of the placement seeks the same
					// span and drops the keys it does not own.
					s.conn.fileRange.BindKeyFilter(state)
				}
				source = query.FromFileRange(state.snapshot, &s.conn.fileRange)
			}
		} else {
			hnswUsed := false
			if s.hnswPlan != nil && state.snapshot != nil && !state.truncated && state.writes.count() == 0 &&
				(state.readCut == nil || state.readCut.FullOwnership()) {
				source, hnswUsed, txNeedVectorExt, err = s.conn.hnswQuerySource(
					ctx, s.hnswPlan, state.incarnation, state.snapshot, args,
				)
			}
			if !hnswUsed && err == nil && s.sidecar != nil && state.snapshot != nil && !state.truncated && state.writes.count() == 0 &&
				(state.readCut == nil || state.readCut.FullOwnership()) {
				source, hnswUsed, err = s.conn.sidecarQuerySource(
					ctx, s.sidecar, state.incarnation, state.snapshot, args,
				)
			}
			if !hnswUsed && err == nil {
				source, err = s.conn.tx.querySource(s.query.Table())
			}
		}
		if err != nil {
			return nil, err
		}
		// A validated point source borrows the session document for synchronous
		// execution. Result cells use executor-owned storage. Clear this wrapper
		// on errors and panics too, before the caller can retire the transaction.
		defer s.conn.pointSource.Bind(nil)
		var txRows uint64
		if !pointRead && state.snapshot != nil {
			txRows = state.snapshot.Len()
		}
		prevWorkers := s.conn.exec.Options.Workers
		if w := driverDynamicWorkers(prevWorkers, txRows, pointRead); w != prevWorkers {
			s.conn.exec.Options.Workers = w
			defer func() { s.conn.exec.Options.Workers = prevWorkers }()
		}
		if txNeedVectorExt {
			prevExt := s.conn.exec.Options.Extensions
			s.conn.exec.Options.Extensions = s.conn.db.hnsw.vectorFallbackExt(prevExt)
			defer func() { s.conn.exec.Options.Extensions = prevExt }()
		}
		if sink := s.conn.columns; sink != nil {
			// The source is the one a cursor would read, so ownership,
			// staged rows and undo images decide here as they do there.
			streamed, err := s.query.StreamColumns(&s.conn.exec, source, args, sink)
			if err == nil && streamed {
				err = contextCheckpoint(ctx)
			}
			if err != nil || streamed {
				s.conn.streamed = streamed
				return nil, err
			}
		}
		cursor, err := s.query.RunInto(&s.conn.exec, source, args)
		if err != nil {
			return nil, err
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return nil, err
	}
	if err := s.validateViewDependenciesLocked(); err != nil {
		s.conn.db.mu.RUnlock()
		return nil, err
	}
	execution, span := s.query, s.primaryRange
	if scan := s.joinScan; scan != nil && !candidateRead && s.conn.tx == nil {
		// Recheck the key contract under the same catalog lock used to
		// pin the snapshot. A replacement table may have a different key.
		t := s.conn.db.tables[execution.Table()]
		if t != nil && t.meta != nil && !t.isColumnar() && len(t.primaries) <= 1 && t.meta.PrimaryKey == scan.bounds.path {
			execution, span = scan.query, scan.bounds
		}
	}
	if execution == s.query && s.requiresCatalogSource() {
		if candidateRead {
			s.conn.db.mu.RUnlock()
			return nil, errors.New("vibedb: candidate keys do not support catalog joins")
		}
		if r, ok, err := s.tryExecColumnarEquiJoinLocked(ctx, args); ok {
			return r, err
		}
		hasPartitionedDep := false
		for _, dep := range s.dependencies {
			if dt, ok := s.conn.db.tables[dep.name]; ok && dt.meta != nil && dt.meta.Partitioning.isParent() {
				hasPartitionedDep = true
				break
			}
		}
		if hasPartitionedDep {
			return s.queryPartitionedJoinRowsLocked(ctx, args)
		}
		hasColumnarDep := false
		var depKeyMeta map[string]joinTableKeyMeta
		collectJoinMeta := !s.usesDirectDurableCatalog() && s.tree != nil &&
			s.tree.Kind == sqlast.KindSelect && s.tree.Select != nil && s.tree.Select.Where != nil
		if collectJoinMeta {
			depKeyMeta = make(map[string]joinTableKeyMeta, len(s.dependencies))
		}
		for _, dep := range s.dependencies {
			dt, ok := s.conn.db.tables[dep.name]
			if !ok {
				continue
			}
			if dt.isColumnar() {
				hasColumnarDep = true
			}
			if collectJoinMeta {
				km := joinTableKeyMeta{columnar: dt.isColumnar(), primaryKey: dt.rowKeyPath()}
				if limits, lerr := tableMutationLimits(dt); lerr == nil {
					km.maxKeyBytes = limits.MaxKeyBytes
				}
				depKeyMeta[dep.name] = km
			}
		}
		if s.usesDirectDurableCatalog() && !hasColumnarDep {
			s.conn.prepareJoinIndexSourceMetaLocked(s.dependencies)
		}
		catalog, snapshotErr := s.snapshotCatalogDependenciesLocked(ctx)
		s.conn.db.mu.RUnlock()
		if snapshotErr != nil {
			s.conn.unbindJoinIndexSource()
			return nil, snapshotErr
		}
		if s.usesDirectDurableCatalog() && !hasColumnarDep {
			// Generalized SQL joins materialize their physical, derived, and CTE
			// operands inside the query runtime. Give that runtime the coherent
			// durable catalog directly so every physical operand can retain its
			// durable scan/index path. The catalog is needed only until RunInto
			// returns: durable cells are copied into result- or relation-owned
			// storage before then.
			joinIdxSrc := s.conn.bindDurableJoinIndexSource(catalog)
			catalogRows := maxCatalogDependencyRows(catalog, s.dependencies)
			prevWorkers := s.conn.exec.Options.Workers
			if w := driverDynamicWorkers(prevWorkers, catalogRows, false); w != prevWorkers {
				s.conn.exec.Options.Workers = w
			}
			s.conn.exec.Options.JoinIndexSource = joinIdxSrc
			cursor, runErr := s.query.RunInto(
				&s.conn.exec,
				query.FromFileDatabase(*catalog, s.query.Table()),
				args,
			)
			s.conn.exec.Options.JoinIndexSource = nil
			s.conn.exec.Options.Workers = prevWorkers
			s.conn.unbindJoinIndexSource()
			closeErr := catalog.Close()
			if runErr != nil {
				if closeErr != nil {
					return nil, errors.Join(runErr, closeErr)
				}
				return nil, runErr
			}
			if closeErr != nil {
				return nil, closeErr
			}
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			s.conn.open = true
			return s.conn.resetRows(s, cursor, nil), nil
		}
		if len(s.dependencies) == 0 && s.query.Table() == "" {
			if closeErr := catalog.Close(); closeErr != nil {
				return nil, closeErr
			}
			cursor, runErr := s.query.RunInto(&s.conn.exec, query.Source{}, args)
			if runErr != nil {
				return nil, runErr
			}
			if err := contextCheckpoint(ctx); err != nil {
				return nil, err
			}
			s.conn.open = true
			return s.conn.resetRows(s, cursor, nil), nil
		}
		catalogRows := maxCatalogDependencyRows(catalog, s.dependencies)
		pointKeys := s.extractJoinPrimaryPointKeys(depKeyMeta, args)
		source, materializeErr := s.conn.materializeDurableJoinSourceFiltered(
			ctx, catalog, s.query.Table(), s.dependencies, pointKeys, s.joinedPrimaryRange(depKeyMeta, args))
		closeErr := catalog.Close()
		if err := errors.Join(materializeErr, closeErr); err != nil {
			return nil, err
		}
		prevWorkers := s.conn.exec.Options.Workers
		if w := driverDynamicWorkers(prevWorkers, catalogRows, false); w != prevWorkers {
			s.conn.exec.Options.Workers = w
			defer func() { s.conn.exec.Options.Workers = prevWorkers }()
		}
		cursor, runErr := s.query.RunInto(&s.conn.exec, source, args)
		if runErr != nil {
			return nil, runErr
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		s.conn.open = true
		return s.conn.resetRows(s, cursor, nil), nil
	}
	t, ok := s.conn.db.tables[s.query.Table()]
	if !ok {
		s.conn.db.mu.RUnlock()
		return nil, s.missingDependency(s.query.Table(), false)
	}
	if t.meta.isUnpopulatedMatView() {
		s.conn.db.mu.RUnlock()
		return nil, fmt.Errorf(
			"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
			ErrMaterializedViewNotPopulated, s.query.Table(),
		)
	}
	if t.meta.Partitioning.isParent() {
		return s.queryPartitionedRows(ctx, t, args)
	}
	if candidateRead && !primaryPathsMatchTable(primaryPaths, t.meta.PrimaryKey, t.meta.PrimaryKeys) {
		s.conn.db.mu.RUnlock()
		return nil, errors.New("vibedb: candidate primary path does not match the live table")
	}
	var (
		source             query.Source
		snapshot           *durable.Snapshot
		inlineColumnarSnap bool
		inlineQuerySnap    bool
		needVectorExt      bool
		hnswUsed           bool
	)
	primaryPath := ""
	if len(t.meta.PrimaryKeys) <= 1 {
		primaryPath = t.meta.PrimaryKey
	}
	pointPredicate := s.pointPredicate
	if candidateRead || s.pointCandidate && s.pointPath == t.rowKeyPath() {
		limits, limitErr := tableMutationLimits(t)
		if limitErr != nil {
			err = limitErr
		} else {
			var keys []string
			var keyErr error
			if candidateRead {
				keys, keyErr = s.conn.borrowPointCandidateKeys(
					candidateKeys, limits.MaxKeyBytes,
				)
			} else {
				keys, keyErr = s.conn.bindPointPredicateKeys(
					pointPredicate, args, limits.MaxKeyBytes)
			}
			if keyErr != nil {
				err = keyErr
			} else if t.collection == nil {
				source = query.FromSnapshot(store.Snapshot{})
			} else {
				source, err = s.conn.pointTableSource(
					ctx, t, keys, s.views == nil && !s.query.RequiresCatalog(),
				)
				if err == nil && s.query.UsesFullText() {
					// The fetched rows carry no tin index; the search
					// parses against the table's own snapshot.
					snapshot, inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, false)
					if err == nil {
						source = source.WithFullTextSnapshot(snapshot)
					}
				}
				if !candidateRead && errors.Is(err, errPointMaterializationTooLarge) {
					snapshot, inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, false)
					if err == nil {
						if t.isColumnar() {
							source = query.FromFileColumnar(snapshot, t.columnarSchema)
						} else {
							source = query.FromFile(snapshot)
						}
					}
				}
			}
		}
	} else if !t.isColumnar() && span != nil && span.path == t.meta.PrimaryKey {
		limits, limitErr := tableMutationLimits(t)
		if limitErr != nil {
			err = limitErr
		} else {
			bounds, eligible, empty, bindErr := s.conn.bindPrimaryRangeProgram(
				span, args, limits.MaxKeyBytes,
			)
			switch {
			case bindErr != nil:
				err = bindErr
			case empty || t.collection == nil:
				source = query.FromSnapshot(store.Snapshot{})
			case !eligible:
				snapshot, inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, false)
				if err == nil {
					source = query.FromFile(snapshot)
				}
			default:
				short := s.rowQuery && bounds.lower != nil && bounds.upper != nil
				snapshot, inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, short)
				if err == nil {
					s.conn.fileRange.Bind(
						bounds.lower, bounds.upper, bounds.lowerExclusive,
					)
					s.conn.fileRange.BindPrimaryOrder(span.path)
					if span.coversPredicate {
						s.conn.fileRange.BindPrimaryPredicate(span.path)
					}
					source = query.FromFileRange(snapshot, &s.conn.fileRange)
				}
			}
		}
	} else if t.collection == nil {
		source = query.FromSnapshot(store.Snapshot{})
	} else {
		if s.hnswPlan != nil {
			source, hnswUsed, needVectorExt, err = s.conn.hnswQuerySource(
				ctx, s.hnswPlan, t, nil, args,
			)
		}
		if !hnswUsed && err == nil && s.sidecar != nil {
			source, hnswUsed, err = s.conn.sidecarQuerySource(
				ctx, s.sidecar, t, nil, args,
			)
		}
		if !hnswUsed && err == nil {
			if t.isColumnar() {
				err = t.collection.SnapshotInto(&s.conn.columnarSnap)
				if err == nil {
					inlineColumnarSnap = true
					source = query.FromFileColumnar(&s.conn.columnarSnap, t.columnarSchema)
				}
			} else {
				snapshot, inlineQuerySnap, err = s.conn.acquireQuerySnapshot(t.collection, s.indexLookup)
				if err == nil {
					source = query.FromFile(snapshot)
				}
			}
		}
	}
	s.conn.db.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	var scanRows uint64
	if snapshot != nil {
		scanRows = snapshot.Len()
	} else if inlineColumnarSnap {
		scanRows = s.conn.columnarSnap.Len()
	}
	prevWorkers := s.conn.exec.Options.Workers
	if w := driverDynamicWorkers(prevWorkers, scanRows, false); w != prevWorkers {
		s.conn.exec.Options.Workers = w
		defer func() { s.conn.exec.Options.Workers = prevWorkers }()
	}
	if needVectorExt {
		prevExt := s.conn.exec.Options.Extensions
		s.conn.exec.Options.Extensions = s.conn.db.hnsw.vectorFallbackExt(prevExt)
		defer func() { s.conn.exec.Options.Extensions = prevExt }()
	}
	s.conn.exec.Options.PrimaryPath = primaryPath
	cursor, err := execution.RunInto(&s.conn.exec, source, args)
	s.conn.exec.Options.PrimaryPath = ""
	if inlineColumnarSnap {
		closeErr := s.conn.columnarSnap.Close()
		if err == nil {
			err = closeErr
		}
	}
	if err != nil {
		s.conn.releaseQuerySnapshot(snapshot, inlineQuerySnap)
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		s.conn.releaseQuerySnapshot(snapshot, inlineQuerySnap)
		return nil, err
	}
	s.conn.open = true
	rowset := s.conn.resetRows(s, cursor, snapshot)
	if inlineQuerySnap {
		s.conn.querySnapInUse = false
	}
	return rowset, nil
}

// acquireQuerySnapshot pins the table for one query. A live snapshot leaves the
// rows of the last writes in memory, which suits a query that reads few rows.
func (c *conn) acquireQuerySnapshot(collection *durable.Table, live bool) (*durable.Snapshot, bool, error) {
	if !c.querySnapInUse && c.rowset.snapshot != &c.querySnap {
		if live {
			if err := collection.SnapshotLiveInto(&c.querySnap); err != nil {
				return nil, false, err
			}
			c.querySnapInUse = true
			return &c.querySnap, true, nil
		}
		if err := collection.SnapshotIntoExclusive(&c.querySnap); err != nil {
			return nil, false, err
		}
		c.querySnapInUse = true
		return &c.querySnap, true, nil
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		return nil, false, err
	}
	return snapshot, false, nil
}

func (c *conn) releaseQuerySnapshot(snapshot *durable.Snapshot, inline bool) {
	if snapshot != nil {
		_ = snapshot.Close()
	}
	if inline {
		c.querySnapInUse = false
	}
}

func (c *conn) borrowPointCandidateKeys(
	encoded [][]byte,
	maxKeyBytes int,
) ([]string, error) {
	clear(c.pointKeys)
	c.pointKeys = c.pointKeys[:0]
	for i := range encoded {
		key := encoded[i]
		if len(key) == 0 || len(key) > maxKeyBytes ||
			(i != 0 && bytes.Compare(encoded[i-1], key) >= 0) {
			clear(c.pointKeys)
			c.pointKeys = c.pointKeys[:0]
			return nil, fmt.Errorf("vibedb: candidate primary key %d is not canonical", i)
		}
		c.pointKeys = append(c.pointKeys, byteview.String(key))
	}
	return c.pointKeys, nil
}

// analyzeRows deliberately re-enters the existing normal query path. This
// keeps EXPLAIN ANALYZE honest: it measures the same source selection, bind,
// index admission, joins, scans, and result pipeline that SELECT uses. The
// plain SELECT path never reaches this method and pays no timer/counter cost.
func (s *stmt) analyzeRows(ctx context.Context, args []any) (*rows, error) {
	started := time.Now()
	s.explain = false
	resultRows, err := s.queryRows(ctx, args)
	s.explain = true
	if err != nil {
		return nil, err
	}
	returned := 0
	for resultRows.cursor.Next() {
		returned++
	}

	options := query.ExplainOptions{}
	if resultRows.snapshot != nil {
		options.IndexCatalogKnown = true
		options.IndexRanges = true
		options.Indexes = resultRows.snapshot.AppendIndexes(nil)
	} else {
		options, err = s.explainOptions(ctx)
		if err != nil {
			_ = resultRows.Close()
			return nil, err
		}
	}
	pointSource := resultRows.snapshot == nil
	if err := resultRows.Close(); err != nil {
		return nil, err
	}
	stats := s.conn.exec.Stats
	plan, err := s.query.ExplainAnalyze(options, query.ExplainAnalysis{
		ElapsedNanoseconds: time.Since(started).Nanoseconds(),
		Rows:               returned,
		ActualAccessPath:   analyzeAccessPath(s, options.PrimaryPoint, pointSource, stats),
		Stats:              stats,
	})
	if err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(
		s, query.NewTextCursor("QUERY PLAN", plan), nil,
	), nil
}

func analyzeAccessPath(
	s *stmt,
	primaryPoint, pointSource bool,
	stats query.ExecStats,
) string {
	if stats.ColumnPlan {
		return "column-plan"
	}
	if s.requiresCatalogSource() {
		switch {
		case stats.JoinBuilds != 0:
			return "hash-build-and-probe"
		case stats.JoinMemberships != 0:
			return "join-membership"
		case stats.JoinLookups != 0:
			if s.query != nil && s.query.UsesGeneralizedRelationJoin() {
				return "index-nested-loop"
			}
			return "join-key-lookup"
		default:
			return "join-no-matches"
		}
	}
	if primaryPoint && pointSource {
		return "primary-key-point"
	}
	if stats.PrimaryRangeBounded {
		return "primary-key-range"
	}
	if stats.IndexBounded {
		return "exact-index"
	}
	return "full-scan"
}

// explainPlan is cold-path work: it binds only the EXPLAIN statement, captures
// immutable index metadata, and never opens a row source. Keeping it here
// leaves normal query execution on the existing source-selection and RunInto
// path with no explain-specific planner work.
func (s *stmt) explainPlan(ctx context.Context, args []any) (string, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return "", err
	}
	options, err := s.explainOptions(ctx)
	if err != nil {
		return "", err
	}
	plan, err := s.query.ExplainBoundWith(args, options)
	if err != nil {
		return "", err
	}
	if pruneLine, perr := s.explainPartitionPruning(ctx, args); perr == nil && pruneLine != "" {
		plan += pruneLine
	}
	return plan, nil
}

func (s *stmt) explainOptions(ctx context.Context) (query.ExplainOptions, error) {
	if err := s.validatePreparedViewDependencies(ctx); err != nil {
		return query.ExplainOptions{}, err
	}
	options := query.ExplainOptions{}
	// A catalog-dependent relation plan may read several physical sources, while
	// ExplainOptions carries one index catalog. Keep that part of the plan
	// logical rather than attributing one operand's indexes to every source;
	// EXPLAIN ANALYZE still reports the generalized stages' actual algorithms
	// and counters. Dependency validation uses the same coherent catalog cut.
	if s.requiresCatalogSource() {
		return options, s.validateCatalogDependenciesForExplain(ctx)
	}
	collection := s.query.Table()
	if sourceIndependentStatement(s.query) {
		return options, contextCheckpoint(ctx)
	}
	options.IndexCatalogKnown = true
	if s.conn.tx != nil {
		state, ok := s.conn.tx.tables[collection]
		if !ok {
			return query.ExplainOptions{}, s.missingDependency(collection, true)
		}
		if state.snapshot != nil && !state.truncated {
			options.IndexRanges = true
			options.Indexes = state.snapshot.AppendIndexes(options.Indexes)
		}
		options.PrimaryPoint = s.pointCandidate && s.pointPath == state.rowKeyPath()
		options.PrimaryRange = !state.incarnation.isColumnar() && s.transactionPrimaryRangeEligible(state)
		if state.incarnation.isColumnar() {
			options.ColumnarStorage = true
			options.ColumnarSchema = state.incarnation.columnarSchema
		}
		return options, contextCheckpoint(ctx)
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return query.ExplainOptions{}, err
	}
	t, ok := s.conn.db.tables[collection]
	if !ok {
		s.conn.db.mu.RUnlock()
		return query.ExplainOptions{}, s.missingDependency(collection, false)
	}
	options.PrimaryPoint = s.pointCandidate && s.pointPath == t.rowKeyPath()
	options.PrimaryRange = !t.isColumnar() && s.primaryRange != nil && s.primaryRange.path == t.meta.PrimaryKey
	if t.isColumnar() {
		options.ColumnarStorage = true
		options.ColumnarSchema = t.columnarSchema
	}
	if t.collection == nil {
		s.conn.db.mu.RUnlock()
		return options, contextCheckpoint(ctx)
	}
	snapshot, err := t.collection.Snapshot()
	s.conn.db.mu.RUnlock()
	if err != nil {
		return query.ExplainOptions{}, err
	}
	options.Indexes = snapshot.AppendIndexes(options.Indexes)
	options.IndexRanges = true
	closeErr := snapshot.Close()
	if closeErr != nil {
		return query.ExplainOptions{}, closeErr
	}
	return options, contextCheckpoint(ctx)
}

// requiresCatalogSource honors the prepared runtime's source contract. A
// catalog can be required either for multiple physical relations or because a
// source-free intermediate must rebind a deeper physical read; distinct-name
// counts alone cannot distinguish those cases.
func (s *stmt) requiresCatalogSource() bool {
	return s != nil && s.query != nil && s.query.RequiresCatalog()
}

// sourceIndependentStatement is the single adapter boundary for a prepared
// query whose root reads no relation. The query runtime is authoritative here:
// an unreferenced SELECT CTE is parsed and prepared for semantic validation but
// contributes neither execution nor dependency/catalog classification. The
// RequiresCatalog guard remains necessary because a root without FROM can
// still execute a physical predicate subquery.
func sourceIndependentStatement(statement *query.Statement) bool {
	return statement != nil && statement.Table() == "" &&
		!statement.RequiresCatalog()
}

// usesDirectDurableCatalog is the cross-layer source contract for SQL JOINs.
// The generalized relation pipeline owns operand materialization and can
// consume every physical source from one FromFileDatabase cut. The legacy
// physical equi-join pipeline retains the driver's existing bounded heap path
// until the durable executor can publish projected fan-out rows itself.
// Keeping the decision on the prepared statement makes the ordinary no-JOIN
// path one nil-cheap pointer test with no feature state or allocation.
func (s *stmt) usesDirectDurableCatalog() bool {
	return s != nil && s.query != nil && s.query.UsesDirectCatalogExecution()
}

func (s *stmt) transactionRequiresCatalogSource() bool {
	return s.requiresCatalogSource()
}

func (s *stmt) missingDependency(name string, transaction bool) error {
	for i := range s.dependencies {
		if s.dependencies[i].name == name {
			return missingTableDependency(
				name, s.dependencies[i].pos, transaction,
			)
		}
	}
	if s.tree != nil && s.tree.Select != nil && len(s.tree.Select.From) != 0 {
		return missingTableDependency(
			name, s.tree.Select.From[0].Pos, transaction,
		)
	}
	return missingTableDependency(name, 0, transaction)
}

// snapshotCatalogDependenciesLocked captures every physical relation the
// prepared statement may read at one durable instant. The caller holds db.mu
// for reading; retaining that lock through SnapshotTables keeps DROP and
// replacement publication from changing the catalog between name resolution
// and the generation cut. The connection-owned destination retains only its
// high-water scratch after Close, so a stable catalog capture is allocation
// free once warm and cannot leak leases across executions.
func (s *stmt) snapshotCatalogDependenciesLocked(
	ctx context.Context,
) (*durable.DatabaseSnapshot, error) {
	clear(s.conn.joinCatalog)
	collections := s.conn.joinCatalog[:0]
	for _, dependency := range s.dependencies {
		t, ok := s.conn.db.tables[dependency.name]
		if !ok {
			s.conn.releaseJoinCatalog(collections)
			return nil,
				missingTableDependency(
					dependency.name, dependency.pos, false,
				)
		}
		if t.meta.isUnpopulatedMatView() {
			s.conn.releaseJoinCatalog(collections)
			return nil, fmt.Errorf(
				"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
				ErrMaterializedViewNotPopulated, dependency.name,
			)
		}
		collections = append(collections, durable.NamedTable{
			Name: dependency.name, Table: t.collection,
		})
	}
	if err := contextCheckpoint(ctx); err != nil {
		s.conn.releaseJoinCatalog(collections)
		return nil, err
	}
	err := durable.SnapshotTablesIntoContext(
		ctx, &s.conn.joinSnapshot, collections,
	)
	s.conn.releaseJoinCatalog(collections)
	if err != nil {
		return nil, err
	}
	return &s.conn.joinSnapshot, nil
}

// validateCatalogDependenciesForExplain performs the source-acquisition part
// of ordinary execution without materializing or scanning rows. A logical
// EXPLAIN may omit physical access details for catalog plans, but it must not
// claim an executable plan after one of its recursively discovered physical
// dependencies has disappeared or can no longer be snapshotted.
func (s *stmt) validateCatalogDependenciesForExplain(ctx context.Context) error {
	if s.conn.tx != nil {
		if s.conn.tx.done {
			return errors.New("vibedb: transaction is finished")
		}
		for _, dependency := range s.dependencies {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			if _, ok := s.conn.tx.tables[dependency.name]; !ok {
				return missingTableDependency(
					dependency.name, dependency.pos, true,
				)
			}
		}
		return contextCheckpoint(ctx)
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return err
	}
	catalog, err := s.snapshotCatalogDependenciesLocked(ctx)
	s.conn.db.mu.RUnlock()
	if err != nil {
		return err
	}
	if err := catalog.Close(); err != nil {
		return err
	}
	return contextCheckpoint(ctx)
}

func (c *conn) releaseJoinCatalog(collections []durable.NamedTable) {
	c.joinCatalog = collections
	clear(c.joinCatalog)
	c.joinCatalog = c.joinCatalog[:0]
}

// pointTableSource copies only the primary-key candidates into a
// connection-owned scratch Segment. Segment.Reset retains its arenas, so after
// one warm execution this preserves the O(candidate keys) point-read path
// without constructing a heap Table for every query.
//
// Result cells from a Segment borrow it. The connection's one-open-rows rule
// therefore is also the lifetime fence: another query cannot Reset pointDocs
// until the current rows have closed.
func (c *conn) pointTableSource(
	ctx context.Context,
	t *table,
	keys []string,
	validatedRaw bool,
) (query.Source, error) {
	if !t.isColumnar() {
		return c.pointDiskTableSource(ctx, t.collection, keys, validatedRaw)
	}
	c.pointDocs.Reset()
	limit, err := driverQueryMemory(c.exec.Options)
	if err != nil {
		return query.Source{}, err
	}
	budget := pointMaterializationBudget{limit: limit}
	document := c.pointRaw[:0]
	if validatedRaw && len(keys) == 1 {
		if err := contextCheckpoint(ctx); err != nil {
			return query.Source{}, err
		}
		var found bool
		document, found, err = getColumnarRowJSONFromTable(document, t.collection, byteview.Bytes(keys[0]))
		c.pointRaw = document
		if err != nil {
			return query.Source{}, err
		}
		if !found {
			return query.FromSnapshot(store.Snapshot{}), nil
		}
		if err := budget.add(keys[0], document); err != nil {
			return query.Source{}, err
		}
		c.pointSource.Bind(document)
		return query.FromValidatedRaw(&c.pointSource), nil
	}
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		var found bool
		document, found, err = getColumnarRowJSONFromTable(document[:0], t.collection, byteview.Bytes(key))
		if err != nil {
			c.pointRaw = document
			return query.Source{}, err
		}
		if found {
			if err := budget.add(key, document); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
			if _, err := c.pointDocs.Append(document); err != nil {
				c.pointRaw = document
				return query.Source{}, err
			}
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

func (c *conn) pointDiskTableSource(
	ctx context.Context,
	collection *durable.Table,
	keys []string,
	validatedRaw bool,
) (query.Source, error) {
	c.pointDocs.Reset()
	limit, err := driverQueryMemory(c.exec.Options)
	if err != nil {
		return query.Source{}, err
	}
	budget := pointMaterializationBudget{limit: limit}
	document := c.pointRaw[:0]
	if validatedRaw && len(keys) == 1 {
		if err := contextCheckpoint(ctx); err != nil {
			return query.Source{}, err
		}
		var found bool
		document, found, err = collection.AppendDocument(document, byteview.Bytes(keys[0]))
		c.pointRaw = document
		if err != nil {
			return query.Source{}, err
		}
		if !found {
			return query.FromSnapshot(store.Snapshot{}), nil
		}
		if err := budget.add(keys[0], document); err != nil {
			return query.Source{}, err
		}
		c.pointSource.Bind(document)
		return query.FromValidatedRaw(&c.pointSource), nil
	}
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		var (
			found bool
			err   error
		)
		document, found, err = collection.AppendDocument(document[:0], byteview.Bytes(key))
		if err != nil {
			c.pointRaw = document
			return query.Source{}, err
		}
		if found {
			if err := budget.add(key, document); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
			// Reserve only on cold materialization. A flat point document
			// usually needs fewer than 16 entries; wider shapes retain the
			// ordinary spill/growth path after this capacity hint.
			if c.pointDocs.Len() == 0 {
				c.pointDocs.Reserve(1, len(document), 16)
			}
			if _, err := c.pointDocs.Append(document); err != nil {
				c.pointRaw = document
				return query.Source{}, err
			}
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

func (c *conn) pointTransactionSource(
	ctx context.Context,
	state *txTable,
	keys []string,
	validatedRaw bool,
) (query.Source, error) {
	c.pointDocs.Reset()
	c.pointSource.Bind(nil)
	limit, err := driverQueryMemory(c.exec.Options)
	if err != nil {
		return query.Source{}, err
	}
	budget := pointMaterializationBudget{limit: limit}
	if validatedRaw && state.pointBacked && len(keys) == 1 {
		if err := contextCheckpoint(ctx); err != nil {
			return query.Source{}, err
		}
		key := keys[0]
		if !state.Keep(byteview.Bytes(key)) ||
			!state.pointFound || key != state.pointKey {
			return query.FromSnapshot(store.Snapshot{}), nil
		}
		if err := budget.add(key, state.pointDocument); err != nil {
			return query.Source{}, err
		}
		c.pointSource.Bind(state.pointDocument)
		return query.FromValidatedRaw(&c.pointSource), nil
	}
	document := c.pointRaw[:0]
	for _, key := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		var (
			found bool
			err   error
		)
		document, found, err = state.appendRaw(document[:0], key)
		if err != nil {
			c.pointRaw = document
			return query.Source{}, err
		}
		if found {
			if err := budget.add(key, document); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
			// Reserve only on cold materialization. A flat point document
			// usually needs fewer than 16 entries; wider shapes retain the
			// ordinary spill/growth path after this capacity hint.
			if c.pointDocs.Len() == 0 {
				c.pointDocs.Reserve(1, len(document), 16)
			}
			if _, err := c.pointDocs.Append(document); err != nil {
				c.pointRaw = document
				return query.Source{}, err
			}
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

var errPointMaterializationTooLarge = errors.New(
	"vibedb: primary point-source materialization exceeds the query memory bound")

type pointMaterializationBudget struct {
	limit int64
	used  int64
}

func (b *pointMaterializationBudget) add(key string, document []byte) error {
	return b.addBytes(len(key), document)
}

func (b *pointMaterializationBudget) addBytes(keyBytes int, document []byte) error {
	raw := int64(keyBytes) + int64(len(document))
	remaining := b.limit - b.used
	if remaining < joinMaterializationRowBytes ||
		raw > (remaining-joinMaterializationRowBytes)/
			joinMaterializationExpansion {
		return errPointMaterializationTooLarge
	}
	b.used += raw*joinMaterializationExpansion + joinMaterializationRowBytes
	return nil
}

func (s *stmt) Exec(values []sqldriver.Value) (sqldriver.Result, error) {
	if err := s.preflightExec(len(values)); err != nil {
		return nil, err
	}
	if err := checkSQLValues(values); err != nil {
		return nil, err
	}
	args, err := s.conn.bindPositionalValues(values, s.paramOrder, s.NumInput())
	if err != nil {
		return nil, err
	}
	return s.exec(backgroundContext, args)
}

// ExecContext is the context-aware mutation boundary required by database/sql.
// Scan-shaped UPDATE and DELETE operations observe ctx through the same query
// CancelFlag as SELECT. Cancellation is joined before return, and publication
// still begins only after the final contextCheckpoint in the mutation path.
func (s *stmt) ExecContext(
	ctx context.Context,
	arguments []sqldriver.NamedValue,
) (result sqldriver.Result, err error) {
	if err := s.preflightExec(len(arguments)); err != nil {
		return nil, err
	}
	if err := checkSQLNamedValues(arguments); err != nil {
		return nil, err
	}
	args, err := s.conn.bindNamedValues(arguments, s.paramOrder, s.NumInput())
	if err != nil {
		return nil, err
	}
	scope, err := s.conn.beginContextCancellation(ctx)
	if err != nil {
		clear(args)
		return nil, err
	}
	if scope != nil {
		defer func() { err = scope.finish(err) }()
	}
	return s.exec(ctx, args)
}

func (s *stmt) exec(ctx context.Context, args []any) (res sqldriver.Result, resultErr error) {
	defer clear(args)
	if s.closed {
		return nil, errors.New("vibedb: statement is closed")
	}
	s.conn.enterStatement(ctx)
	defer s.conn.leaveStatement()
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		return nil, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		return nil, err
	}
	if err := s.conn.usable(ctx); err != nil {
		return nil, err
	}
	if s.conn.open {
		return nil, errors.New("vibedb: close the current rows before executing another statement on this connection")
	}
	s.conn.applyTrgmExecOptions()
	if s.portal != nil && s.portal.IsClose {
		return sqldriver.RowsAffected(0), s.portal.Close(&s.conn.portals)
	}
	if s.tree != nil && (s.tree.Kind == sqlast.KindSetRole || s.tree.Kind == sqlast.KindResetRole) {
		return s.conn.execRBACStatement(ctx, s.tree)
	}
	if s.tree != nil && s.tree.Kind == sqlast.KindSetConfig {
		return s.conn.execSetConfig(s.tree.SetConfig)
	}
	// CALL delegates changes to its steps. DELETE captures the base only
	// after finding a match, or before running any trigger.
	if s.conn.memory != nil && s.conn.temps.inTx && s.tree != nil &&
		s.tree.Kind != sqlast.KindCall && s.tree.Kind != sqlast.KindDelete && !isSavepointKind(s.tree.Kind) {
		s.conn.temps.beforeWrite()
	}
	var catalogJobID uint64
	if table, op := SchemaJobTarget(s.tree); op != "" && (s.conn.db != nil || s.conn.memory != nil) {
		r, owner := s.conn.jobRegistry(), s.conn.jobOwner
		if m := s.conn.memory; m != nil && s.tree.Kind == sqlast.KindTruncate && r.TryStartSealed(ctx, &m.schemaJob, owner, table, op) {
			defer func() { m.schemaJob.Finish(resultErr) }()
		} else if m != nil && s.tree.Kind == sqlast.KindRefreshMaterializedView && r.TryStartRunning(ctx, &m.schemaJob, owner, table, op, &m.stopRefresh) {
			m.refreshing = true
			defer func() { m.refreshing = false; m.schemaJob.Finish(resultErr) }()
		} else if !r.Committing(ctx, owner, table) {
			// CTAS propagates its job into a nested CREATE. Refresh stays
			// cancellable until publication. Other disk DDL seals at admission.
			ctas := s.tree.Kind == sqlast.KindCreateTable && s.tree.CreateTable != nil && s.tree.CreateTable.AsQuery != nil
			if s.conn.db != nil && r.Store != nil && !ctas && s.tree.Kind != sqlast.KindRefreshMaterializedView {
				var j dbjob.Job
				var err error
				spec := dbjob.Spec{Kind: dbjob.Schema, Table: table, Operation: op}
				admission := withCooperativeCancellation(ctx, s.conn.exec.Options.Cancel)
				if s.conn.tx == nil && s.mutation != nil && !s.tempOp && !s.hasTempDep && (s.tree.Kind == sqlast.KindCreateTable || s.tree.Kind == sqlast.KindDropTable || s.tree.Kind == sqlast.KindCreateIndex) {
					j, err = r.BeginCatalog(admission, owner, spec)
					catalogJobID = j.ID
				} else {
					j, err = r.BeginDurable(admission, owner, spec, true)
				}
				if err != nil {
					return nil, err
				}
				defer func() { resultErr = j.Complete(ctx, resultErr) }()
			} else {
				var j *dbjob.Job
				var startErr error
				ctx, j, startErr = r.Begin(withCooperativeCancellation(ctx, s.conn.exec.Options.Cancel), owner, table, op)
				if startErr != nil {
					return nil, startErr
				}
				defer func() { resultErr = j.Complete(ctx, resultErr) }()
				if s.tree.Kind != sqlast.KindRefreshMaterializedView {
					if err := dbjob.Seal(ctx); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	if s.tree != nil && s.tree.Kind == sqlast.KindComment {
		return s.conn.execComment(ctx, s.tree.Comment)
	}
	if s.tree != nil && s.tree.Kind == sqlast.KindAlterOwner {
		return s.conn.execAlterOwner(ctx, s.tree.AlterOwner)
	}
	if err := s.checkRBAC(); err != nil {
		return nil, err
	}
	if s.tree != nil && (s.tree.Kind == sqlast.KindCreatePropertyGraph || s.tree.Kind == sqlast.KindDropPropertyGraph) {
		return s.conn.execPropertyGraphDDL(ctx, s.text, s.tree)
	}
	if s.tree != nil && isRBACStatementKind(s.tree.Kind) {
		return s.conn.execRBACStatement(ctx, s.tree)
	}
	if s.funcDDL != nil {
		switch s.tree.Kind {
		case sqlast.KindCreateTrigger, sqlast.KindDropTrigger:
			return s.conn.changeTrigger(ctx, s.tree)
		case sqlast.KindCreateProcedure, sqlast.KindDropProcedure:
			return s.conn.changeProcedure(ctx, s.tree)
		case sqlast.KindCall:
			return s.execCall(ctx, args, nil)
		case sqlast.KindDo:
			return s.funcDDL.doBlock.exec(ctx, s.conn)
		}
	}
	if s.tempOp || s.hasTempDep {
		return s.execTemp(ctx, args)
	}
	if s.tree != nil && s.tree.Kind == sqlast.KindCreateTable && s.tree.CreateTable != nil && s.tree.CreateTable.AsQuery != nil {
		return s.conn.execCreateTableAsSelect(ctx, s.tree.CreateTable, args)
	}
	if s.tree != nil && s.tree.Kind == sqlast.KindMerge && s.tree.Merge != nil {
		if err := s.conn.requireDirectWriteAllowed(); err != nil {
			return nil, err
		}
		return s.conn.execMergeContext(ctx, s.tree.Merge, args)
	}
	if s.tree != nil && isSavepointKind(s.tree.Kind) {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		if err := s.conn.execSavepointTree(s.tree); err != nil {
			return nil, err
		}
		return result{}, nil
	}
	if s.mutation != nil || (s.views != nil && s.views.ddl != nil) || s.seqDDL != nil || s.extDDL != nil || s.funcDDL != nil || s.hnswDDL != nil || (s.sidecar != nil && s.sidecar.ddl != nil) {
		if err := s.conn.requireDirectWriteAllowed(); err != nil {
			return nil, err
		}
	}
	if s.mutation == nil && (s.views == nil || s.views.ddl == nil) && s.seqDDL == nil && s.extDDL == nil && s.funcDDL == nil && s.hnswDDL == nil && (s.sidecar == nil || s.sidecar.ddl == nil) {
		return nil, errors.New("vibedb: SELECT returns rows; use Query")
	}
	if s.views != nil && s.views.ddl != nil {
		return s.conn.execViewDDL(ctx, s.views.ddl)
	}
	if s.seqDDL != nil {
		return s.conn.execSequenceDDL(ctx, s.seqDDL)
	}
	if s.extDDL != nil {
		return s.conn.execExtensionDDL(ctx, s.extDDL)
	}
	if s.funcDDL != nil {
		return s.conn.execWASMFuncDDL(ctx, s.funcDDL)
	}
	if s.hnswDDL != nil {
		return s.conn.execHNSWIndexDDL(ctx, s.hnswDDL)
	}
	if s.sidecar != nil && s.sidecar.ddl != nil {
		return s.conn.execSidecarIndexDDL(ctx, s.sidecar.ddl)
	}
	if s.conn.tx != nil {
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		if handled, res, txErr := s.conn.tx.tryExecExtendedMutationNoReturningContext(ctx, s, args); handled {
			return res, txErr
		}
		return s.conn.tx.execPreparedMutationContext(ctx, s, args)
	}
	if s.conn.updateAssignsPrimaryKey(s.mutation) {
		// A primary-key change removes one key and writes another; the
		// transaction write set stages both atomically.
		return s.conn.inImplicitTx(ctx, func() (sqldriver.Result, error) {
			return s.conn.tx.execPreparedMutationContext(ctx, s, args)
		})
	}
	res, err = s.conn.execMutationCoreContext(ctx, s.mutation, args, s, catalogJobID)
	if err != nil && errors.Is(err, durable.ErrBatchTooLarge) && s.stagedAutocommitEligible(catalogJobID) {
		return s.execStagedAutocommit(ctx, args)
	}
	return res, err
}

func isSavepointKind(kind sqlast.Kind) bool {
	switch kind {
	case sqlast.KindSavepoint, sqlast.KindReleaseSavepoint, sqlast.KindRollbackToSavepoint:
		return true
	default:
		return false
	}
}

func (t *tx) execSavepointStatement(tree *sqlast.Statement) error {
	if t == nil || tree == nil {
		return errors.New("vibedb: internal savepoint statement is nil")
	}
	switch tree.Kind {
	case sqlast.KindSavepoint:
		if tree.Savepoint == nil {
			return errors.New("vibedb: internal SAVEPOINT body is nil")
		}
		return t.savepoint(tree.Savepoint.Name)
	case sqlast.KindReleaseSavepoint:
		if tree.ReleaseSavepoint == nil {
			return errors.New("vibedb: internal RELEASE SAVEPOINT body is nil")
		}
		return t.releaseSavepoint(tree.ReleaseSavepoint.Name)
	case sqlast.KindRollbackToSavepoint:
		if tree.RollbackToSavepoint == nil {
			return errors.New("vibedb: internal ROLLBACK TO SAVEPOINT body is nil")
		}
		return t.rollbackToSavepoint(tree.RollbackToSavepoint.Name)
	default:
		return fmt.Errorf("vibedb: unsupported savepoint statement %s", tree.Kind)
	}
}

// A native range may borrow the transaction snapshot only when no staged
// writes need overlay visibility and no split ownership filter is required.
// Serializable admission remains unchanged; this is only a physical source
// choice after the existing transaction checks.
func (s *stmt) transactionPrimaryRangeEligible(state *txTable) bool {
	return state != nil && state.snapshot != nil && !state.truncated && state.writes.count() == 0 &&
		s.primaryRange != nil && s.primaryRange.path == state.primaryKey
}

// execSavepointTree runs SAVEPOINT, RELEASE SAVEPOINT or ROLLBACK TO
// SAVEPOINT against the session's open transaction, in memory or on file.
func (c *conn) execSavepointTree(tree *sqlast.Statement) error {
	if c.memory != nil {
		switch tree.Kind {
		case sqlast.KindSavepoint:
			return c.temps.savepoint(tree.Savepoint.Name)
		case sqlast.KindReleaseSavepoint:
			return c.temps.releaseSavepoint(tree.ReleaseSavepoint.Name)
		case sqlast.KindRollbackToSavepoint:
			return c.temps.rollbackToSavepoint(tree.RollbackToSavepoint.Name)
		}
	}
	if c.tx == nil {
		return ErrNoTransaction
	}
	return c.tx.execSavepointStatement(tree)
}

// updateAssignsPrimaryKey reports whether statement is an UPDATE that assigns
// a primary-key column of a durable table.
func (c *conn) updateAssignsPrimaryKey(statement *query.DMLStatement) bool {
	if statement == nil || statement.Kind() != query.DMLUpdate || c.db == nil {
		return false
	}
	assignments := statement.Tree().Update.Assignments
	if len(assignments) == 0 {
		return false
	}
	c.db.mu.RLock()
	t := c.db.tables[statement.Table()]
	var meta *tableMeta
	if t != nil {
		meta = t.meta
	}
	c.db.mu.RUnlock()
	if meta == nil || isSyntheticRowID(meta.PrimaryKey) {
		return false
	}
	var buf [64]byte
	for i := range assignments {
		ptr := appendUpdateColumnPointer(buf[:0], assignments[i].Column)
		if string(ptr) == meta.PrimaryKey {
			return true
		}
		for _, pk := range meta.PrimaryKeys {
			if string(ptr) == pk {
				return true
			}
		}
	}
	return false
}

// inImplicitTx runs one autocommit statement inside its own transaction.
func (c *conn) inImplicitTx(ctx context.Context, run func() (sqldriver.Result, error)) (sqldriver.Result, error) {
	txn, err := c.BeginTx(ctx, sqldriver.TxOptions{})
	if err != nil {
		return nil, err
	}
	res, err := run()
	if err != nil {
		_ = txn.Rollback()
		return nil, err
	}
	if err := txn.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}
