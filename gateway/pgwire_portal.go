package gateway

import (
	"context"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Cursor projections belong to the transaction that ran CALL. Fetches use
// the detached rows even if the source table has since changed.
type postgresPortal struct {
	session *postgresSession
	cmd     driver.PortalCommand
	columns []string
	schema  []query.OutputColumn
}

func (s *postgresSession) preparePortal(cmd driver.PortalCommand) (pgwire.BackendStatement, error) {
	p := &postgresPortal{session: s, cmd: cmd}
	if !cmd.IsClose {
		cols, err := cmd.Columns(&s.portals)
		if err != nil {
			return nil, err
		}
		p.columns = slices.Clone(cols)
		p.schema = slices.Clone(cmd.Schema(&s.portals))
	}
	return p, nil
}

func (p *postgresPortal) Kind() sqlast.Kind {
	if p.cmd.IsClose {
		return sqlast.KindCloseCursor
	}
	return sqlast.KindFetch
}
func (p *postgresPortal) ReturnsRows() bool            { return !p.cmd.IsClose }
func (*postgresPortal) SessionLocal() bool             { return true }
func (*postgresPortal) NumParams() int                 { return 0 }
func (*postgresPortal) ParamKind(int) driver.ParamKind { return driver.ParamScalar }
func (*postgresPortal) ParamPosition(int) int          { return 0 }
func (p *postgresPortal) Columns() []string            { return p.columns }
func (p *postgresPortal) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	return append(dst, p.schema...)
}
func (p *postgresPortal) Close() error { p.session = nil; return nil }
func (p *postgresPortal) check(ctx context.Context, args []any) error {
	s := p.session
	if s == nil || s.state == driver.SessionClosed {
		return driver.ErrSessionClosed
	}
	if s.state == driver.SessionFailedTransaction {
		return driver.ErrTransactionFailed
	}
	if s.distTx != nil && s.distTx.Expired(ctx) {
		return distributedtxn.ErrTransactionExpired
	}
	if len(args) != 0 {
		return errors.New("gateway: cursor commands take no parameters")
	}
	return ctx.Err()
}
func (p *postgresPortal) Exec(ctx context.Context, args []any) (driver.Result, error) {
	if err := p.check(ctx, args); err != nil {
		return driver.Result{}, err
	}
	if !p.cmd.IsClose {
		return driver.Result{}, errors.New("gateway: FETCH returns rows")
	}
	return driver.Result{}, p.cmd.Close(&p.session.portals)
}
func (p *postgresPortal) QueryInto(ctx context.Context, args []any, rows *pgwire.BackendRows) error {
	if err := p.check(ctx, args); err != nil {
		return err
	}
	if p.cmd.IsClose {
		return errors.New("gateway: CLOSE returns no rows")
	}
	if err := rows.CheckDestination(); err != nil {
		return err
	}
	s := p.session
	// A prepared FETCH can outlive a closed portal of the same name.
	cols, err := p.cmd.Columns(&s.portals)
	if err != nil {
		return err
	}
	if !slices.Equal(cols, p.columns) || !slices.Equal(p.schema, p.cmd.Schema(&s.portals)) {
		return sqlStateError{"0A000", "cached plan must not change result type"}
	}
	if _, err = s.beginStatement(ctx); err != nil {
		return err
	}
	defer s.endStatement()
	o, _ := callOutputs.Get().(*callOutput)
	if o == nil {
		o = new(callOutput)
		o.closeRows = o.release
	}
	o.exec.Options = query.ExecOptions{Clock: p.session.clock.current, Cancel: s.flag, Memory: s.statementMemory(), ResultRows: s.rows, ResultBytes: s.bytes, IntermediateBytes: s.intermediate, SpillBytes: s.tempFileLimit, Extensions: s.queryExtensions()}
	cur, err := p.cmd.Fetch(&s.portals, &o.exec)
	if err == nil {
		err = rows.SetMaterialized(cur, o.closeRows)
	}
	if err != nil {
		_ = o.release()
	}
	return s.statementError(err)
}

func (p *postgresCall) openProcedureCursor(ctx context.Context, id int, step pgwire.BackendStatement, rows *pgwire.BackendRows) error {
	if p.ProcedureCursors.Registry != nil {
		schema := step.AppendSchema(p.dynamic.schema[:0])
		err := p.OpenCursorSchema(ctx, id, step.Columns(), rows, schema)
		clear(schema)
		if cap(schema) <= 64 {
			p.dynamic.schema = schema[:0]
		}
		return err
	}
	return p.OpenCursor(ctx, id, step.Columns(), rows)
}
