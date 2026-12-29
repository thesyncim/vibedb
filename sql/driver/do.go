package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// A prepared block is private to the session. Reuse its stacks across Exec
// calls without publishing a function or installing a catalog sidecar.
type preparedDo struct {
	fn      *sqlfunc.CompiledFunc
	call    *procedureCall
	scratch sqlfunc.EvalScratch
	cancel  cooperativeContext
}

func (c *conn) prepareDo(ctx context.Context, src string, block *sqlast.DoStmt) (*preparedDo, error) {
	var reg *sqlfunc.Registry
	if c.db != nil && c.db.wasmFuncs != nil {
		r := c.db.wasmFuncs
		r.mu.Lock()
		reg = r.sqlReg
		r.mu.Unlock()
	}
	proc := &Procedure{
		spec: sqlfunc.FuncSpec{
			Name:       "inline_code_block",
			Schema:     "pg_catalog",
			Language:   "plpgsql",
			ReturnType: "void",
			Body:       block.Source,
		},
	}
	fn, err := sqlfunc.CompileBlockWithDML(block.Source, reg, proc.addMutation)
	if errors.Is(err, sqlfunc.ErrUnsupportedBlock) {
		return nil, sqlast.NewFeatureNotSupportedError(src, block.Pos, err.Error())
	}
	if err != nil {
		return nil, err
	}
	proc.block = fn
	for i, q := range proc.sql {
		if q.sql != "" && q.into != (proc.block.IntoTargets(i).Count > 0 || proc.cursorID(i) != 0) {
			return nil, &wasmFuncError{"0A000", "DO query requires INTO"}
		}
	}
	if len(proc.sql) == 0 {
		return &preparedDo{fn: fn}, nil
	}
	call := &procedureCall{conn: c}
	if err := call.Prepare(ctx, call, proc, nil); err != nil {
		return nil, err
	}
	return &preparedDo{fn: fn, call: call}, nil
}

func (d *preparedDo) Close() error {
	if d.call == nil {
		return nil
	}
	return d.call.Close()
}

func (d *preparedDo) exec(ctx context.Context, c *conn) (sqldriver.Result, error) {
	if flag := c.exec.Options.Cancel; flag != nil {
		d.cancel.Context, d.cancel.flag = ctx, flag
		ctx = &d.cancel
	}
	var err error
	if d.call == nil {
		err = d.fn.EvalBlock(ctx, &d.scratch)
	} else if err = c.requireDirectWriteAllowed(); err == nil {
		implicit := c.tx == nil && (c.memory == nil || !c.temps.inTx)
		err = d.call.Execute(ctx, implicit, nil)
	}
	d.cancel = cooperativeContext{}
	if err != nil {
		return nil, err
	}
	return result{}, nil
}
