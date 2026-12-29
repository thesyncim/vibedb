package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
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
	parser         *sqlast.Parser
	tree           *sqlast.Statement
	query          *query.Statement
	joinScan       *primarySelfScan
	mutation       *query.DMLStatement
	insertSource   *insertSelectPlan
	views          *preparedViewState
	seqDDL         *preparedSequenceDDL
	extDDL         *preparedExtensionDDL
	funcDDL        *preparedWASMFuncDDL
	hnswDDL        *preparedHNSWIndexDDL
	hnswPlan       *hnswQueryPlan
	sidecar        *stmtSidecarState
	pointPredicate *sqlast.Expr
	projection     *columnProjection
	pointPath      string
	rowKeys        rowKeys
	pointProjSc    *durable.PointFieldScratch
	vrs1Cache      *stmtVRS1Cache
	direct         *directRead
	fastUpd        *fastIntUpdatePlan
	vrs1JoinCache  *stmtVRS1JoinCache
	complexPlan    *complexRouterPlan
	primaryRange   *primaryRangeProgram
	returningCTE   *stmt
	returningEpoch uint64
	params         int
	paramOrder     []int
	paramInputs    int
	paramKinds     []ParamKind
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
	paramPositions   []int
	paramColumnTypes []sqlast.SQLType
	computed         *computedArgs
	timestampCols    []sqlast.TimestampTypeKind
	mutCTECols       []string
	mutCTESchema     []query.OutputColumn
	dependencies     []physicalDependency
	rbacChecks       []rbacRequirement
	rbacAction       string
	// reuseRetainedBytes is populated when the binding-specific query state is
	// detached. It lets the cache account the query helper once without
	// rebuilding or mutating it a second time while measuring the slot.
	reuseRetainedBytes int64

	pointCandidate        bool
	primaryPoint          bool
	serialPointSafe       bool
	indexLookup           bool // reads the rows of one index key
	rowQuery              bool // reads one table and aggregates nothing
	serialMutationSafe    bool
	catalogJoin           bool
	virtualCatalog        bool
	mutationCTE           bool
	tempOp                bool
	hasTempDep            bool
	referencesGraph       bool
	rbacSuperuser         bool
	explain               bool
	analyze               bool
	closed                bool
	primaryRangePathOwned bool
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
		inferred := ParamType(statement.ParameterType(local))
		if inferred == ParamTypeUnspecified {
			continue
		}
		if inferred >= ParamTypeInvalid {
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
		for _, entry := range s.triggerPlan.children {
			entry.child.step.Close()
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
	s.fastUpd = nil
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
	if s.funcDDL != nil {
		if s.funcDDL.call != nil {
			_ = s.funcDDL.call.Close()
		}
		if s.funcDDL.doBlock != nil {
			_ = s.funcDDL.doBlock.Close()
		}
	}
	s.funcDDL = nil
	s.hnswDDL = nil
	s.hnswPlan = nil
	s.sidecar = nil
	s.pointPredicate = nil
	s.pointProjSc = nil
	s.direct = nil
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
		if handled, res, pErr := s.conn.tryExecPartitionedInTx(ctx, s.mutation, args, s, nil, nil); handled {
			return res, pErr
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
			if handled, res, pErr := s.conn.tryExecPartitionedInTx(ctx, s.mutation, args, s, nil, nil); handled {
				return res, pErr
			}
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
	t := c.db.tables.get(statement.Table())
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

func (s *stmt) hasPointExecution() bool {
	return s != nil && s.conn.pointExecution() != nil
}

func (s *stmt) pointExecution() *replicatedPointExecution {
	if s == nil {
		return nil
	}
	return s.conn.pointExecution()
}

func (s *stmt) driverHost() DriverHost {
	if s == nil || s.conn == nil {
		return nil
	}
	return s.conn.db.driverHost()
}
