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
	scratch sqlfunc.EvalScratch
	cancel  cooperativeContext
}

func (c *conn) prepareDo(src string, block *sqlast.DoStmt) (*preparedDo, error) {
	var reg *sqlfunc.Registry
	if c.db != nil && c.db.wasmFuncs != nil {
		r := c.db.wasmFuncs
		r.mu.Lock()
		reg = r.sqlReg
		r.mu.Unlock()
	}
	fn, err := sqlfunc.CompileBlock(block.Source, reg)
	if errors.Is(err, sqlfunc.ErrUnsupportedBlock) {
		return nil, sqlast.NewFeatureNotSupportedError(src, block.Pos, err.Error())
	}
	if err != nil {
		return nil, err
	}
	return &preparedDo{fn: fn}, nil
}

func (d *preparedDo) exec(ctx context.Context, c *conn) (sqldriver.Result, error) {
	if flag := c.exec.Options.Cancel; flag != nil {
		d.cancel.Context, d.cancel.flag = ctx, flag
		ctx = &d.cancel
	}
	err := d.fn.EvalBlock(ctx, &d.scratch)
	d.cancel = cooperativeContext{}
	if err != nil {
		return nil, err
	}
	return result{}, nil
}
