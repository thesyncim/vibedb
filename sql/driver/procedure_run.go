package driver

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
)

// ProcedureHost runs the statements of a CALL as its invoker, on the engine
// and in the transaction of the calling session.
type ProcedureHost[S any] interface {
	// PrepareStep prepares a statement with the given placeholders, which
	// returns rows exactly when into is set.
	PrepareStep(ctx context.Context, text string, params int, into bool) (S, error)
	ExecStep(ctx context.Context, step S, args []any) error
	// QueryStep answers the rows of a statement, or fills cursor when it is not
	// zero and answers none.
	QueryStep(ctx context.Context, step S, args []any, cursor int) ([]string, ProcedureRows, error)
	// ReusePlans reports whether an EXECUTE may run a plan it prepared before.
	ReusePlans() bool

	Begin(context.Context, TxOptions) error
	Commit(context.Context) error
	Rollback(context.Context) error
	Savepoint(ctx context.Context, name string) error
	RollbackTo(ctx context.Context, name string) error
	ReleaseSavepoint(ctx context.Context, name string) error
	// MarkFailed refuses further statements until the transaction ends.
	MarkFailed()
}

// Every savepoint operation resolves the most recent mark with its name, so
// these shadow outer marks and a user's savepoints without releasing them.
const (
	procedureMark = "vibedb_procedure"
	exceptionMark = "vibedb_exception"
)

// ProcedureRun is one prepared CALL: the statement plans of its procedure and
// the storage that its invocations reuse.
type ProcedureRun[S interface{ Close() error }] struct {
	ProcedureCursors
	Host      ProcedureHost[S]
	Def       *Procedure
	call      *ast.CallStmt
	literals  []any
	inputsBuf [8]any
	inputs    []any
	steps     []S
	bound     []any
	dynamic   *dynamicStep[S]
}

// Prepare prepares every static statement of def through the host.
func (r *ProcedureRun[S]) Prepare(ctx context.Context, host ProcedureHost[S], def *Procedure, call *ast.CallStmt) error {
	*r = ProcedureRun[S]{Host: host, Def: def, call: call, literals: def.prepareInputs(call)}
	if n := len(def.spec.Params); n <= len(r.inputsBuf) {
		r.inputs = r.inputsBuf[:n]
	} else {
		r.inputs = make([]any, n)
	}
	if len(def.sql) != 0 {
		r.steps = make([]S, len(def.sql))
	}
	params := 0
	for i := range def.sql {
		q := &def.sql[i]
		if q.sql == "" {
			continue
		}
		step, err := host.PrepareStep(ctx, q.sql, len(q.order), q.into)
		if err != nil {
			r.steps = r.steps[:i]
			if cleanup := r.Close(); cleanup != nil {
				err = errors.Join(err, cleanup)
			}
			return err
		}
		r.steps[i] = step
		params = max(params, len(q.order))
	}
	if params != 0 {
		r.bound = make([]any, params)
	}
	return nil
}

// Close releases the plans.
func (r *ProcedureRun[S]) Close() error {
	var err error
	if r.dynamic != nil {
		err = r.dynamic.Close()
	}
	for i := range r.steps {
		if r.Def.sql[i].sql == "" {
			continue
		}
		if e := r.steps[i].Close(); e != nil {
			err = errors.Join(err, e)
		}
	}
	*r = ProcedureRun[S]{}
	return err
}

// Bind converts the arguments of one invocation.
func (r *ProcedureRun[S]) Bind(args []any) error {
	return r.Def.bindCall(r.call, args, r.inputs, r.literals)
}

// Execute runs the bound invocation atomically and releases its arguments. A
// session without a transaction gets one of its own.
func (r *ProcedureRun[S]) Execute(ctx context.Context, implicit bool, out *query.Exec) error {
	defer clear(r.inputs)
	if len(r.steps) == 0 {
		return r.Def.runBlock(ctx, r.inputs, nil, nil, out)
	}
	if r.Def.IsBlock() {
		defer r.ResetCursors()
	}
	var err error
	if implicit {
		err = r.Host.Begin(ctx, TxOptions{})
	} else {
		err = r.Host.Savepoint(ctx, procedureMark)
	}
	if err != nil {
		return err
	}
	if r.Def.IsBlock() {
		err = r.Def.runBlock(ctx, r.inputs, r, &r.ProcedureCursors, out)
	} else {
		for i := range r.steps {
			if err = r.RunStep(ctx, i); err != nil {
				break
			}
		}
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		if implicit {
			return r.Host.Commit(ctx)
		}
		if err = r.Host.ReleaseSavepoint(ctx, procedureMark); err != nil {
			r.Host.MarkFailed()
		}
		return err
	}
	// The cleanup must run although the statement was cancelled.
	cleanup := context.WithoutCancel(ctx)
	if implicit {
		return errors.Join(err, r.Host.Rollback(cleanup))
	}
	undo := r.Host.RollbackTo(cleanup, procedureMark)
	if undo == nil {
		undo = r.Host.ReleaseSavepoint(cleanup, procedureMark)
	}
	if undo != nil {
		r.Host.MarkFailed()
		return errors.Join(err, undo)
	}
	return err
}

// RunStep runs one statement of a SQL-language body with the arguments.
func (r *ProcedureRun[S]) RunStep(ctx context.Context, index int) error {
	order := r.Def.sql[index].order
	bound := r.bound[:len(order)]
	for i, n := range order {
		bound[i] = r.inputs[n-1]
	}
	err := r.Host.ExecStep(ctx, r.steps[index], bound)
	clear(bound)
	return err
}

// ExecMutation runs one statement of a PL/pgSQL body with the current locals.
func (r *ProcedureRun[S]) ExecMutation(ctx context.Context, index int, locals []sqlfunc.Value) error {
	q := &r.Def.sql[index]
	if q.sql == "" {
		if r.dynamic == nil {
			r.dynamic = new(dynamicStep[S])
		}
		d := r.dynamic
		if err := d.bind(ctx, r.Host, r.Def, index, locals, r.inputs); err != nil {
			return err
		}
		return d.finish(r.run(ctx, index, d.step, d.args, locals), r.Host.ReusePlans())
	}
	bound, err := bindProcedureSlots(q.order, locals, r.inputs, r.bound)
	if err != nil {
		return err
	}
	err = r.run(ctx, index, r.steps[index], bound, locals)
	clear(bound)
	return err
}

func (r *ProcedureRun[S]) run(ctx context.Context, index int, step S, args []any, locals []sqlfunc.Value) error {
	return execProcedureStep(ctx, r.Host, step, r.Def.block.IntoTargets(index), args, locals)
}

func execProcedureStep[S any](ctx context.Context, host ProcedureHost[S], step S, target sqlfunc.IntoTargets, args []any, locals []sqlfunc.Value) error {
	if target.Count == 0 && target.Cursor == 0 {
		return host.ExecStep(ctx, step, args)
	}
	columns, rows, err := host.QueryStep(ctx, step, args, target.Cursor)
	if err != nil || rows == nil {
		return err
	}
	return fetchProcedureRow(target, locals, columns, rows)
}

func (r *ProcedureRun[S]) BeginException(ctx context.Context) error {
	if err := r.Host.Savepoint(ctx, exceptionMark); err != nil {
		return err
	}
	r.BeginCursorScope()
	return nil
}

func (r *ProcedureRun[S]) EndException(ctx context.Context, failed bool) error {
	r.EndCursorScope(failed)
	if failed {
		if err := r.Host.RollbackTo(ctx, exceptionMark); err != nil {
			return err
		}
	}
	return r.Host.ReleaseSavepoint(ctx, exceptionMark)
}

func (r *ProcedureRun[S]) ExceptionState(err error) string { return procedureExceptionState(err) }

// procedureExceptionState recognizes write errors without SQLState methods.
// Transport failures and internal errors must abort the containing CALL.
func procedureExceptionState(err error) string {
	switch {
	case errors.Is(err, ErrDuplicatePrimaryKey), errors.Is(err, ErrUniqueConstraint):
		return "23505"
	case errors.Is(err, ErrForeignKeyViolation):
		return "23503"
	case errors.Is(err, ErrCheckViolation):
		return "23514"
	}
	return ""
}
