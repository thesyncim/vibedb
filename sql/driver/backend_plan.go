package driver

import (
	"context"
	"errors"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

// StatementBackend supplies an already authorized cluster statement. QuerySnapshot
// lends one materialized result until ReleaseRows. Implementations retain
// ownership of the session and must reject a second concurrent result.
type StatementBackend interface {
	Kind() sqlast.Kind
	ReturnsRows() bool
	NumParams() int
	ParamKind(int) ParamKind
	ParamType(int) ParamType
	ParamTypePosition(int) int
	ParamTypeTargetDefault(int) bool
	ParamPosition(int) int
	Columns() []string
	AppendSchema([]query.OutputColumn) []query.OutputColumn
	Exec(context.Context, []any) (Result, error)
	QuerySnapshot(context.Context, []any) (query.Cursor, error)
	ReleaseRows() error
	Close() error
}

// resultBackend lets native sessions fetch a single exported portal on demand.
// An ordinary SELECT does not retain the caller's context.
type resultBackend interface {
	PendingResultSets() []string
	FetchResultSet(context.Context, string) (query.Cursor, []string, []query.OutputColumn, error)
}

type backendPlan struct {
	sets      resultBackend
	resultCtx context.Context
	pending   []string
	handle    Prepared
	StatementBackend
	result rows
	active *Cursor
}

// NewBackendPrepared adapts a cluster plan once, at preparation time. The
// underlying cursor is borrowed by value so Next and Cell keep their local path.
func NewBackendPrepared(plan StatementBackend) *Prepared {
	b := &backendPlan{StatementBackend: plan}
	b.sets, _ = plan.(resultBackend)
	b.handle.backend = b
	return &b.handle
}

func (p *Prepared) queryBackend(ctx context.Context, args []any, dst *Cursor) error {
	if dst == nil {
		return errors.New("vibedb: QueryInto requires a non-nil cursor destination")
	}
	b := p.backend
	if b.active != nil || (!dst.closed && dst.rows != nil) {
		return ErrCursorOpen
	}
	if err := contextCheckpoint(ctx); err != nil {
		return err
	}
	cur, err := b.QuerySnapshot(ctx, args)
	if err != nil {
		return err
	}
	if sets := b.sets; sets != nil {
		b.pending = sets.PendingResultSets()
		if len(b.pending) > 0 {
			b.resultCtx = ctx
		}
	}
	b.result.cursor = cur
	*dst = Cursor{rows: &b.result, prepared: p}
	b.active = dst
	return nil
}

// AppendResultSetNames appends the remaining exported cursor names, in
// declaration order, for native transports. Names are borrowed until Close.
func (c *Cursor) AppendResultSetNames(dst []string) []string {
	if c == nil || c.closed || c.rows == nil {
		return dst
	}
	if b := c.prepared.backend; b != nil {
		return append(dst, b.pending...)
	}
	for _, p := range c.rows.pendingPortals {
		dst = append(dst, p.name)
	}
	return dst
}

func (b *backendPlan) nextResultSet() (bool, error) {
	if len(b.pending) == 0 {
		return false, nil
	}
	b.result.cursor = query.Cursor{}
	b.result.resultColumns, b.result.schema = nil, nil
	cur, names, schema, err := b.sets.FetchResultSet(b.resultCtx, b.pending[0])
	if err != nil {
		b.pending = nil
		return false, err
	}
	b.pending = b.pending[1:]
	b.result.cursor, b.result.resultColumns, b.result.schema = cur, names, schema
	return true, nil
}
