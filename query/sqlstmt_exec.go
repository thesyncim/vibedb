package query

import (
	"errors"
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Release drops every buffer s retains, invalidating its plan. A Statement is
// meant to be held and reused — the retained compiler arenas are exactly what
// makes a warmed bind allocation-free — so Release is for tearing one down, not
// for reclaiming space between executions.
func (s *Statement) Release() {
	if s == nil {
		return
	}
	if s.distinctOn != nil {
		s.distinctOn.release()
		s.distinctOn = nil
	}
	if s.extAgg != nil {
		s.extAgg.release()
		s.extAgg = nil
	}
	if s.pagePlan != nil {
		s.pagePlan.Release()
		s.pagePlan = nil
	}
	if s.columns != nil {
		s.columns.release()
		s.columns = nil
	}
	s.c.release()
	if s.nested != nil {
		if s.nested.set != nil {
			s.nested.set.Release()
		}
		if s.nested.scalar != nil {
			s.nested.scalar.releaseSubqueries()
			if s.nested.scalar.ordered != nil {
				s.nested.scalar.ordered.arena.release()
			}
		}
		s.nested.scalar = nil
		for i := range s.nested.subqueries {
			s.nested.subqueries[i].stmt.Release()
			s.nested.subqueries[i].exec.Release()
		}
		clear(s.nested.decorrelated)
		s.nested.decorrelated = nil
		if s.nested.derived != nil {
			s.nested.derived.stmt.Release()
			s.nested.derived.exec.Release()
			s.nested.derived.spool.release()
		}
		if s.nested.relationJoin != nil {
			s.nested.relationJoin.release()
		}
		if s.nested.window != nil {
			s.nested.window.release()
		}
		if s.nested.cte != nil {
			s.nested.cte.spool.release()
		}
		if s.nested.ownsCTEs && s.nested.ctes != nil {
			s.nested.ctes.release()
		}
	}
	*s = Statement{}
}

// StopColumnPool stops any parked document column-plan worker goroutines
// retained by s while keeping its compiled plan intact for reuse.
func (s *Statement) StopColumnPool() {
	if s != nil && s.columns != nil {
		s.columns.stopPool()
	}
}

// RunInto binds args and executes s into e's caller-owned storage, returning a
// cursor over the surviving rows.
//
// args must hold exactly [Statement.NumParams] values. Each may be nil, a
// bool, any signed or unsigned integer, a float, a string, a []byte, or a
// [Number]. The pointer forms *bool, *int64, *float64, *string, and *Number are
// also accepted so protocol adapters can bind stable scalar slots without
// boxing allocations; a nil pointer or nil argument makes its leaf UNKNOWN,
// exactly as a SQL NULL comparison would. Anything else is rejected by name.
//
// The returned [Cursor] walks e.Result, applying the HAVING filter and the
// OFFSET and LIMIT the plan could not carry. It borrows e and stays valid until
// the next execution into e, the same rule e.Result itself carries.
func (s *Statement) RunInto(e *Exec, src Source, args []any) (Cursor, error) {
	if e == nil {
		return Cursor{}, fmt.Errorf("query: RunInto requires a non-nil Exec")
	}
	if restore, pinned := e.pinClock(); pinned {
		defer func() { e.Options.Clock = restore }()
	}
	e.bindNodeMemory()
	// An invalid statement-wide option is still an execution attempt. Match
	// Query.RunInto's destination contract by invalidating the prior result and
	// stats before validating anything that can fail.
	e.clearBorrowedViews()
	e.Result.borrow(src)
	e.Stats = ExecStats{}
	if s.columnTree != nil {
		if cursor, handled, err := s.runColumnPlan(e, src, args); handled || err != nil {
			return cursor, err
		}
	}
	if s.distinctOn != nil {
		return s.runDistinctOnInto(e, src, args)
	}
	if s.extAgg != nil {
		return s.runExtAggInto(e, src, args)
	}
	if s.nested == nil {
		// IntermediateBytes is a statement-wide option even when this statement
		// has no relation-valued child. Validate it without constructing a frame;
		// passing a stack frame into the recursive nested executor would force one
		// heap allocation on every ordinary execution.
		if _, err := normalizeIntermediateBytes(e.Options); err != nil {
			return Cursor{}, err
		}
		return s.runDirectInto(e, src, args)
	}
	s.discardRelations()
	frame := &s.nested.frame
	if err := frame.begin(e.Options); err != nil {
		return Cursor{}, err
	}
	frame.args = args
	cursor, err := s.runIntoFrame(e, src, args, frame, "")
	// The persistent frame exists only to keep nested execution allocation-free.
	// It must not extend the lifetime of caller-owned bindings past this
	// synchronous execution; recursive and CTE children have completed before
	// runIntoFrame returns, and the result cursor borrows only Exec.Result.
	frame.args = nil
	return cursor, err
}

// RunIntermediateInto binds and executes s like [Statement.RunInto], but makes
// its final Result part of the statement-wide IntermediateBytes allowance.
// This is the execution boundary for a query result that immediately feeds a
// larger atomic operation, such as INSERT ... SELECT.
//
// The returned retained byte count is exact for the successful execution: it
// includes e.Result plus every relation, CTE, set, window, join, and scalar
// dependency spool that remains live while the cursor is consumed. A caller
// starts its next staging account with that count and keeps it admitted until
// it is finished with the cursor. Historical intermediates already released by
// the query are not included; their peaks were enforced while they were live.
//
// ResultRows and ResultBytes retain their ordinary caller-visible semantics.
// If both byte limits would reject the same growth, the stricter limit selects
// the error type and ResultBytes wins an equal-limit tie. Rejected and canceled
// executions return a zero count and expose no partial Result. The method is
// single-consumer and allocation-free after the same warm-up as RunInto.
func (s *Statement) RunIntermediateInto(
	e *Exec,
	src Source,
	args []any,
) (cursor Cursor, retained int64, err error) {
	if e == nil {
		return Cursor{}, 0, fmt.Errorf(
			"query: RunIntermediateInto requires a non-nil Exec",
		)
	}
	if restore, pinned := e.pinClock(); pinned {
		defer func() { e.Options.Clock = restore }()
	}
	e.bindNodeMemory()
	// Match RunInto's failed-attempt contract before validating either budget.
	e.clearBorrowedViews()
	e.Result.borrow(src)
	e.Stats = ExecStats{}
	limit, err := normalizeIntermediateBytes(e.Options)
	if err != nil {
		return Cursor{}, 0, err
	}

	if s.distinctOn != nil {
		d := s.distinctOn
		d.input.discardRelations()
		if err = d.frame.begin(e.Options); err != nil {
			d.resetExecution(s.names)
			return Cursor{}, 0, err
		}
		d.frame.args = args
		defer func() { d.frame.args = nil }()
		return s.runDistinctOnIntoFrame(e, src, args, &d.frame, true, nil, true)
	}
	if s.extAgg != nil {
		ext := s.extAgg
		ext.input.discardRelations()
		if err = ext.frame.begin(e.Options); err != nil {
			ext.resetExecution()
			return Cursor{}, 0, err
		}
		ext.frame.args = args
		defer func() { ext.frame.args = nil }()
		return s.runExtAggIntoFrame(e, src, args, &ext.frame, true, nil, true)
	}
	if s.nested == nil {
		e.Result.beginRootIntermediate(nil, limit)
		defer e.Result.endRootIntermediate()
		cursor, err = s.runDirectInto(e, src, args)
		if err != nil {
			return Cursor{}, 0, err
		}
		return cursor, e.Result.resultBytesUsed, nil
	}

	s.discardRelations()
	frame := &s.nested.frame
	if err = frame.begin(e.Options); err != nil {
		return Cursor{}, 0, err
	}
	frame.args = args
	e.Result.beginRootIntermediate(&frame.intermediate, 0)
	defer func() {
		e.Result.endRootIntermediate()
		frame.args = nil
	}()

	cursor, err = s.runIntoFrame(e, src, args, frame, "")
	if err != nil {
		// Every branch normally releases its own live relation state. The root
		// cleanup is intentionally idempotent and closes that invariant at the
		// API boundary for bind, cancellation, and future execution branches.
		e.clearBorrowedViews()
		s.releaseRelations(frame)
		return Cursor{}, 0, err
	}
	retained = saturatedBytes(
		frame.intermediate.used, e.Result.resultBytesUsed,
	)
	return cursor, retained, nil
}

// runDirectInto is the no-nested-state execution path. Keeping it separate is
// an escape-analysis boundary: the recursive relation executor may retain a
// statementFrame during one synchronous nested run, but an ordinary SELECT has
// no frame to retain and therefore remains allocation-free.
func (s *Statement) runDirectInto(e *Exec, src Source, args []any) (Cursor, error) {
	if len(args) != s.params {
		return Cursor{}, fmt.Errorf(
			"query: statement has %d placeholder(s) and %d argument(s) were bound",
			s.params, len(args),
		)
	}
	if src.kind == sourceValidatedRaw && s.hasDirectPoint {
		if raw := (*ValidatedRawSource)(src.payload); raw != nil && len(raw.value) != 0 {
			if cur, ok, err := s.tryRunDirectPointRaw(e, raw.value, args); ok {
				return cur, err
			}
		}
	}
	if err := s.bind(args); err != nil {
		return Cursor{}, err
	}
	if s.sourceIndependent() {
		src = sourceIndependentSQLSource()
	}
	var err error
	if s.tablePlan != nil && src.kind == sourceTableBatches {
		err = s.q.runIntoTableBatches(e, src, s.tablePlan, nil)
	} else {
		err = s.q.runInto(e, src, nil, nil)
	}
	if err != nil {
		return Cursor{}, s.translateSQLPathComparisonError(err)
	}
	return s.cursor(&e.Result), nil
}

// runIntoFrame is RunInto with the statement-wide accounts already installed.
// Nested statements call this entry point so recursion never manufactures a
// fresh intermediate allowance.
func (s *Statement) runIntoFrame(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	intermediateResource string,
) (Cursor, error) {
	cursor, err := s.runIntoFrameMode(
		e, src, args, frame, intermediateResource, nil, true,
	)
	return cursor, s.translateSQLPathComparisonError(err)
}

func (s *Statement) runIntoCorrelationFrame(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	intermediateResource string,
	correlations []scalar,
	bindPlan bool,
) (Cursor, error) {
	if s.correlation == nil {
		return Cursor{}, fmt.Errorf("query: correlation values supplied to an ordinary statement")
	}
	cursor, err := s.runIntoFrameMode(
		e, src, args, frame, intermediateResource, correlations, bindPlan,
	)
	return cursor, s.translateSQLPathComparisonError(err)
}

func (s *Statement) runIntoFrameMode(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	intermediateResource string,
	correlations []scalar,
	bindPlan bool,
) (Cursor, error) {
	// Invalidate the previous root or nested result before any fallible bind or
	// child execution. Query.RunInto performs the same reset later, but a
	// subquery error happens before that call and must not leave a prior success
	// looking like the failed execution's output.
	e.clearBorrowedViews()
	e.bindNodeMemory()
	// Nested relation materialization runs before the final Query scan. Publish
	// the tuple now so a nested LATERAL can borrow its containing child's slots;
	// Query.runIntoCorrelations will re-publish the same tuple after its own entry
	// cleanup for the final scan. The defer closes every early error/cancel path.
	if err := e.Workspace.bindCorrelations(correlations); err != nil {
		return Cursor{}, err
	}
	defer e.Workspace.resetCorrelationBindings()
	if intermediateResource != "" {
		// ResultRows and ResultBytes bound only the caller-visible result. A
		// relation-valued child is instead bounded by the one statement frame;
		// inheriting the outer limits changes valid LIMIT queries into failures.
		e.Options.ResultRows = -1
		e.Options.ResultBytes = -1
	}
	if len(args) != s.params {
		return Cursor{}, fmt.Errorf(
			"query: statement has %d placeholder(s) and %d argument(s) were bound",
			s.params, len(args))
	}
	if s.distinctOn != nil {
		cur, _, err := s.runDistinctOnIntoFrame(e, src, args, frame, false, correlations, bindPlan)
		return cur, err
	}
	if s.extAgg != nil {
		cur, _, err := s.runExtAggIntoFrame(e, src, args, frame, false, correlations, bindPlan)
		return cur, err
	}
	if set := s.setSQL(); set != nil {
		return s.runSetIntoFrame(e, src, args, frame, intermediateResource, set)
	}
	runSource := src
	if s.sourceIndependent() {
		runSource = sourceIndependentSQLSource()
	}
	if s.nested != nil {
		if s.nested.window != nil {
			return s.nested.window.run(
				s, e, src, args, frame, intermediateResource,
				correlations, bindPlan,
			)
		}
		if len(correlations) == 0 && s.canFuseCTE() {
			return s.runFusedCTE(e, src, frame, intermediateResource)
		}
		if len(correlations) == 0 && intermediateResource == "" {
			if cursor, handled, err := s.tryRunFused2WayInnerPK(e, runSource, args, frame); err != nil {
				return Cursor{}, err
			} else if handled {
				return cursor, nil
			}
		}
		var err error
		runSource, err = s.runRelations(e, runSource, args, frame)
		if err != nil {
			s.releaseRelations(frame)
			return Cursor{}, err
		}
	}
	if err := s.runSubqueries(e, src, args, frame); err != nil {
		s.releaseSubqueries(frame)
		s.releaseRelations(frame)
		return Cursor{}, err
	}
	defer s.releaseSubqueries(frame)
	if bindPlan {
		if err := s.bind(args); err != nil {
			s.releaseRelations(frame)
			return Cursor{}, err
		}
	}
	if intermediateResource != "" {
		remaining := frame.intermediate.remaining()
		if remaining == 0 {
			s.releaseRelations(frame)
			return Cursor{}, &IntermediateBudgetError{
				Resource: intermediateResource,
				Bytes:    saturatedBytes(frame.intermediate.used, 1),
				Limit:    frame.intermediate.limit,
			}
		}
		// Install the remainder immediately before final materialization. A
		// deeper derived relation or predicate subquery may have consumed part
		// of the allowance since this nested statement began.
		e.Options.ResultBytes = remaining
	}
	if scalar := s.scalarStatement(); scalar != nil {
		return s.runScalarIntoFrame(
			scalar, e, src, runSource, args, frame,
			intermediateResource, correlations,
		)
	}
	return s.runFinalQueryIntoFrame(e, runSource, frame, intermediateResource, correlations)
}

func (s *Statement) runSetIntoFrame(
	e *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	intermediateResource string,
	set *statementSetSQL,
) (Cursor, error) {
	if s.nested.ownsCTEs && s.nested.ctes != nil {
		defer s.nested.ctes.releaseExecution(frame)
	}
	limit := e.Options.ResultBytes
	if intermediateResource != "" {
		limit = frame.intermediate.remaining()
		if limit == 0 {
			return Cursor{}, &IntermediateBudgetError{
				Resource: intermediateResource,
				Bytes:    saturatedBytes(frame.intermediate.used, 1),
				Limit:    frame.intermediate.limit,
			}
		}
		e.Options.ResultBytes = limit
	}
	cursor, err := set.runIntoFrame(e, src, args, frame, intermediateResource)
	if err != nil && intermediateResource != "" {
		err = translateSetIntermediateError(
			err, frame, limit, intermediateResource,
		)
	}
	return cursor, err
}

func (s *Statement) runQueryIntoCorrelations(
	e *Exec,
	runSource Source,
	correlations []scalar,
) error {
	if s.tablePlan != nil && runSource.kind == sourceTableBatches {
		return s.q.runIntoTableBatches(e, runSource, s.tablePlan, correlations)
	}
	return s.q.runIntoCorrelations(e, runSource, correlations)
}

func (s *Statement) runScalarIntoFrame(
	scalar *statementScalar,
	e *Exec,
	src Source,
	runSource Source,
	args []any,
	frame *statementFrame,
	intermediateResource string,
	correlations []scalar,
) (Cursor, error) {
	options := e.Options
	remaining := frame.intermediate.remaining()
	if remaining == 0 {
		s.releaseRelations(frame)
		return Cursor{}, &IntermediateBudgetError{
			Resource: "scalar dependency result",
			Bytes:    saturatedBytes(frame.intermediate.used, 1),
			Limit:    frame.intermediate.limit,
		}
	}
	e.Options.ResultRows = -1
	e.Options.ResultBytes = remaining
	var err error
	if tb := s.nested.tableBatch; tb != nil {
		err = tb.fill(e, runSource, options.Cancel)
	} else {
		err = s.runQueryIntoCorrelations(e, runSource, correlations)
	}
	e.Options = options
	if err != nil {
		used := frame.intermediate.used
		e.clearBorrowedViews()
		s.releaseRelations(frame)
		if resultErr, ok := errors.AsType[*ResultBudgetError](err); ok && resultErr.ByteLimit == remaining {
			return Cursor{}, &IntermediateBudgetError{
				Resource: "scalar dependency result",
				Bytes:    saturatedBytes(used, resultErr.Bytes),
				Limit:    frame.intermediate.limit,
			}
		}
		return Cursor{}, err
	}
	cursor, err := scalar.execute(s, e, src, args, frame, options, intermediateResource)
	if err != nil {
		s.releaseRelations(frame)
	}
	return cursor, err
}

func (s *Statement) runFinalQueryIntoFrame(
	e *Exec,
	runSource Source,
	frame *statementFrame,
	intermediateResource string,
	correlations []scalar,
) (Cursor, error) {
	if runErr := s.runQueryIntoCorrelations(e, runSource, correlations); runErr != nil {
		// A relation execution may have parked grouped/order state that borrows
		// its spool before a later result-budget or cancellation error. Sever
		// every parent view before resetting the statement-owned spool.
		used := frame.intermediate.used
		e.clearBorrowedViews()
		s.releaseRelations(frame)
		if intermediateResource != "" {
			if resultErr, ok := errors.AsType[*ResultBudgetError](runErr); ok &&
				resultErr.ByteLimit == e.Options.ResultBytes {
				return Cursor{}, &IntermediateBudgetError{
					Resource: intermediateResource,
					Bytes:    saturatedBytes(used, resultErr.Bytes),
					Limit:    frame.intermediate.limit,
				}
			}
		}
		return Cursor{}, runErr
	}
	return s.cursor(&e.Result), nil
}

func (s *Statement) sourceIndependent() bool {
	if s == nil {
		return false
	}
	if s.distinctOn != nil {
		return s.distinctOn.input.sourceIndependent()
	}
	if s.extAgg != nil {
		return s.extAgg.input.sourceIndependent()
	}
	return s.tree != nil && s.tree.Set == nil && len(s.tree.From) == 0
}

func (s *Statement) prepareSubqueries(argBase int) error {
	if err := s.prepareDecorrelatedExists(); err != nil {
		return err
	}
	s.lowerCorrelatedExists()
	if err := s.collectSubqueries(s.tree.Where, argBase); err != nil {
		return err
	}
	return s.collectSubqueries(s.tree.Having, argBase)
}

func (s *Statement) collectSubqueries(e *sqlast.Expr, argBase int) error {
	if e == nil {
		return nil
	}
	if e.Subquery != nil {
		if e.Subquery.Correlation != nil {
			if s.decorrelatedExistsFor(e) != nil {
				return nil
			}
			return sqlast.NewFeatureNotSupportedError(
				s.text, e.Pos,
				"correlated predicate subquery was not proved as a supported top-level conjunct with complete equality correlation keys",
			)
		}
		use := subqueryScalarUse
		switch e.Kind {
		case sqlast.ExprIn:
			use = subqueryIn
		case sqlast.ExprExists:
			use = subqueryExists
		}
		if use != subqueryExists && len(e.Subquery.Columns) != 1 {
			return fmt.Errorf("query: a scalar or IN subquery must return exactly one column")
		}
		limit := uint8(2)
		if use == subqueryExists {
			limit = 1
		}
		if use == subqueryIn {
			limit = 0
		}
		stmt, err := prepareTreeInContext(
			s.text, e.Subquery, limit, s.cteCatalog(), argBase+e.Subquery.ParamBase,
			s.parameterTypeHints,
			s.childPrepareMode(false, false),
		)
		if err != nil {
			return err
		}
		if s.nested == nil {
			s.nested = new(nestedStatements)
		}
		allowJSONB := e.Path != nil && e.Path.Type == sqlast.SQLTypeJSONB
		s.nested.subqueries = append(s.nested.subqueries, statementSubquery{
			tree: e.Subquery, stmt: stmt, use: use, preview: true, exists: true,
			allowJSONB: allowJSONB,
		})
		return nil
	}
	for _, kid := range e.Kids {
		if err := s.collectSubqueries(kid, argBase); err != nil {
			return err
		}
	}
	return nil
}

func (s *Statement) childPrepareMode(preserveDocument, deferScalar bool) unknownOutputPrepareMode {
	return unknownOutputPrepareMode{
		preserveDocument: preserveDocument,
		deferScalar:      deferScalar,
		tableColumns:     s.tableColumns,
	}
}

func (s *Statement) runSubqueries(
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
) error {
	if s.nested == nil {
		return nil
	}
	for i := range s.nested.subqueries {
		sub := &s.nested.subqueries[i]
		n := sub.stmt.NumParams()
		base := sub.tree.ParamBase
		if base < 0 || base+n > len(args) {
			return fmt.Errorf("query: invalid nested placeholder range")
		}
		nestedSource, err := src.subquerySource(s.Table(), sub.stmt.Table())
		if err != nil {
			return err
		}
		sub.exec.Options = parent.Options
		cursor, err := sub.stmt.runIntoFrame(
			&sub.exec, nestedSource, args[base:base+n], frame,
			"predicate subquery result",
		)
		if err != nil {
			return err
		}
		retained := sub.exec.Result.resultBytesUsed
		if err := frame.intermediate.reserve("predicate subquery result", retained); err != nil {
			return err
		}
		sub.resultBytes = retained
		sub.preview = false
		sub.exists = false
		sub.hasNull = false
		clear(sub.values)
		sub.values = sub.values[:0]

		rows, known, payload, hasNull, err := cursor.measureSubqueryValues(sub.use, sub.allowJSONB, parent.Options.Cancel)
		if err != nil {
			return err
		}
		sub.exists = rows != 0
		sub.hasNull = hasNull
		if sub.use == subqueryScalarUse && rows > 1 {
			return &CardinalityViolationError{}
		}
		charge := predicateValuesRetainedBytes(known, payload)
		if err := frame.intermediate.reserve(
			"predicate subquery values", charge,
		); err != nil {
			return err
		}
		sub.activeBytes = charge
		if known != 0 {
			sub.slots = reserve(sub.slots[:0], known)[:known]
			for slot := range sub.slots {
				buf := sub.slots[slot].buf[:0]
				sub.slots[slot] = subqueryScalar{buf: buf}
			}
			sub.values = reserve(sub.values, known)
			cursor = sub.stmt.cursor(&sub.exec.Result)
			if err := sub.materializeValues(&cursor, parent.Options.Cancel); err != nil {
				return err
			}
		} else {
			sub.slots = sub.slots[:0]
		}
		// Predicate values now own every variable-width byte. Drop the child
		// Result, its borrowed workspace views, and any derived spool before
		// evaluating the next sibling subquery.
		s.releaseSubqueryResult(sub, frame)
	}
	return nil
}

func (cursor *Cursor) measureSubqueryValues(
	use subqueryUse,
	allowJSONB bool,
	cancel *CancelFlag,
) (rows, known int, payload int64, hasNull bool, err error) {
	for {
		var next bool
		next, err = cursor.NextWithCancel(cancel)
		if err != nil || !next {
			return
		}
		rows++
		if use == subqueryExists {
			continue
		}
		cell := cursor.Cell(0)
		switch cell.Kind() {
		case TypeNull:
			hasNull = true
		case TypeBool:
			known++
		case TypeNumber:
			known++
			if _, integer := cell.Int64(); !integer {
				payload = saturatedBytes(
					payload, int64(encodedCellJSONBytes(cell)),
				)
			}
		case TypeString:
			known++
			text, _ := cell.Text()
			payload = saturatedBytes(payload, int64(len(text)))
		case TypeJSON:
			if allowJSONB {
				known++
				payload = saturatedBytes(payload, int64(encodedCellJSONBytes(cell)))
				continue
			}
			err = fmt.Errorf(
				"query: a subquery predicate requires scalar values, got %v",
				cell.Kind(),
			)
			return
		default:
			err = fmt.Errorf(
				"query: a subquery predicate requires scalar values, got %v",
				cell.Kind(),
			)
			return
		}
	}
}

func (sub *statementSubquery) materializeValues(
	cursor *Cursor,
	cancel *CancelFlag,
) error {
	slot := 0
	for {
		next, err := cursor.NextWithCancel(cancel)
		if err != nil {
			return err
		}
		if !next {
			return nil
		}
		cell := cursor.Cell(0)
		if cell.Kind() == TypeNull {
			continue
		}
		value, known, err := sub.slots[slot].fromCellSemantic(cell, sub.allowJSONB)
		if err != nil {
			return err
		}
		if !known {
			continue
		}
		sub.values = append(sub.values, value)
		slot++
	}
}

func (s *Statement) releaseSubqueryResult(
	sub *statementSubquery,
	frame *statementFrame,
) {
	sub.exec.clearBorrowedViews()
	sub.stmt.releaseRelations(frame)
	frame.intermediate.release(sub.resultBytes)
	sub.resultBytes = 0
}

func (s *Statement) releaseSubqueries(frame *statementFrame) {
	if s.nested == nil {
		return
	}
	for i := range s.nested.subqueries {
		sub := &s.nested.subqueries[i]
		s.releaseSubqueryResult(sub, frame)
		frame.intermediate.release(sub.activeBytes)
		sub.activeBytes = 0
		clear(sub.values)
		sub.values = sub.values[:0]
		for slot := range sub.slots {
			buf := sub.slots[slot].buf[:0]
			sub.slots[slot] = subqueryScalar{buf: buf}
		}
		sub.slots = sub.slots[:0]
		sub.hasNull = false
		sub.exists = false
	}
}

func (e *Exec) clearBorrowedViews() {
	e.Result.abortResult()
	e.Workspace.clearBorrowedViews()
	e.Workspace.resetJoinBindings()
	for i := range e.file.workers {
		e.file.workers[i].clearBorrowedViews()
	}
}

func (slot *subqueryScalar) fromCellSemantic(cell Cell, allowJSONB bool) (any, bool, error) {
	if allowJSONB && cell.Kind() == TypeJSON {
		slot.buf = cell.AppendJSON(slot.buf[:0])
		slot.s = byteview.String(slot.buf)
		return &slot.s, true, nil
	}
	return slot.fromCell(cell)
}

func (slot *subqueryScalar) fromCell(cell Cell) (any, bool, error) {
	switch cell.Kind() {
	case TypeNull:
		return nil, false, nil
	case TypeBool:
		slot.b, _ = cell.Bool()
		return &slot.b, true, nil
	case TypeNumber:
		if v, ok := cell.Int64(); ok {
			slot.i = v
			return &slot.i, true, nil
		}
		slot.buf = cell.AppendJSON(slot.buf[:0])
		slot.n = Number(byteview.String(slot.buf))
		return &slot.n, true, nil
	case TypeString:
		text, _ := cell.Text()
		slot.buf = append(slot.buf[:0], text...)
		slot.s = byteview.String(slot.buf)
		return &slot.s, true, nil
	default:
		return nil, false, fmt.Errorf(
			"query: a subquery predicate requires scalar values, got %v", cell.Kind())
	}
}

func (s *Statement) subquery(tree *sqlast.SelectStmt) *statementSubquery {
	if s.nested == nil {
		return nil
	}
	for i := range s.nested.subqueries {
		if s.nested.subqueries[i].tree == tree {
			return &s.nested.subqueries[i]
		}
	}
	return nil
}

// Run binds args and executes s over src with transient storage this call
// owns. It is [Statement.RunInto] for a one-off; a hot loop holds an [Exec].
func (s *Statement) Run(src Source, args []any) (Result, Cursor, error) {
	var e Exec
	cursor, err := s.RunInto(&e, src, args)
	// Match Query.Run's one-shot lifecycle: a durable execution parks a
	// scanner and workers in Exec for reuse, but this transient Exec has no
	// second call or Release through which to retire them. Stopping the pool
	// does not affect Result or Cursor; durable cells own their bytes and the
	// cursor only walks the completed Result.
	e.file.stopPool()
	return e.Result, cursor, err
}

// bind re-lowers the plan when parameters or nested results can change it. A
// statement with neither lowered once at prepare and uses the cached outcome.
func (s *Statement) bind(args []any) error {
	if s == nil || s.tree == nil {
		return fmt.Errorf("query: cannot execute a nil or released Statement")
	}
	if len(args) != s.params {
		return fmt.Errorf(
			"query: statement has %d placeholder(s) and %d argument(s) were bound",
			s.params, len(args))
	}
	if s.cached {
		return s.lowerErr
	}
	return s.lower(args)
}

// cursor builds the iterator over an executed result.
//
// OFFSET skips rows that survived HAVING, never rows the filter was going to
// reject: SQL applies HAVING first and OFFSET afterwards, and a cursor that
// skipped raw result rows would be skipping groups the clause had already
// removed. When there is no HAVING the two are the same sequence, so the rule
// costs nothing to state uniformly.
func (s *Statement) cursor(res *Result) Cursor {
	c := Cursor{st: s, res: res, skip: s.offset, cur: -1, left: -1}
	if s.hasLimit && s.driverLimit {
		// The plan could not carry the limit, so the cursor does. Without
		// HAVING the plan was asked for offset+limit rows instead, precisely
		// so that skipping offset of them leaves limit behind.
		c.left = s.limit
	}
	return c
}

// prepareRouterResult ensures res has len(s.names) columns sized for rows cells.
func (s *Statement) prepareRouterResult(res *Result, rows int) {
	cols := len(s.names)
	res.RowCount = rows
	if cols == 0 {
		return
	}
	if cap(res.Columns) < cols {
		res.Columns = make([]ResultColumn, cols)
	} else {
		res.Columns = res.Columns[:cols]
	}
	for c := range cols {
		rc := &res.Columns[c]
		rc.Header = s.names[c]
		if cap(rc.Cells) < rows {
			rc.Cells = make([]Cell, rows)
		} else {
			rc.Cells = rc.Cells[:rows]
		}
	}
}

func routerIntCell(v uint64) Cell { return Cell{kind: TypeNumber, flag: cellInteger, word: v} }

func (s *Statement) routerCursor(res *Result, rows int) Cursor {
	return Cursor{st: s, res: res, skip: 0, cur: -1, left: rows}
}
