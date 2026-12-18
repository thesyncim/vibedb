package gateway

import (
	"bytes"
	"context"
	"sync"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

// A page boundary must preserve every operator's state. Unsupported plans
// stay on the ordinary executor, including locking and volatile statements.
func streamSelectEligible(tree *sqlast.SelectStmt, compiled *query.Statement) bool {
	if tree == nil || compiled == nil || tree.With != nil || tree.Set != nil || tree.Extensions != nil || tree.Distinct || tree.LockMode != sqlast.RowLockNone ||
		len(tree.From) == 0 || len(tree.Windows) != 0 || tree.Correlation != nil {
		return false
	}
	if len(tree.From) > 1 {
		return streamJoinEligible(tree, compiled)
	}
	if tree.From[0].Kind != sqlast.RelationTable || tree.From[0].Query != nil || compiled.RequiresCatalog() {
		return false
	}
	if len(tree.OrderBy) != 0 {
		return streamOrderEligible(tree, compiled)
	}
	if compiled.CanPageAggregate() {
		return true
	}
	if len(tree.GroupBy) != 0 || tree.Having != nil {
		return false
	}
	for _, col := range tree.Columns {
		if col.Path == nil || col.Agg != sqlast.AggNone || col.Scalar != nil || col.Window != nil {
			return false
		}
	}
	return streamPredicate(tree.Where)
}

func streamPredicate(e *sqlast.Expr) bool {
	if e == nil {
		return true
	}
	if e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
		return false
	}
	for _, child := range e.Kids {
		if !streamPredicate(child) {
			return false
		}
	}
	return true
}

const readPageRows = 32

// The consumer owns a single page of keys and documents.
// ReadBatch enforces visibility, intent resolution and read tracking against
// the original transaction. No worker runs while the consumer is blocked.
type distributedRowStream struct {
	scratch   *distributedtxn.ScanScratch
	ctx       context.Context
	dtx       *DistributedTxSession
	ephemeral bool
	stmt      *postgresStatement
	args      []any
	prefix    []byte
	shards    []distributedShardTarget
	snap      *Snapshot
	cursor    distributedtxn.ScanCursor
	window    query.PageWindow
	batch     *store.ScanBatch
	aggregate *query.AggregatePages
	join      *streamJoinState
	order     *streamOrderState
	*streamBuffers
	oversize  bool
	budget    query.PageBudget
	evaluated bool
}

// Only recycle ordinary pages. Large documents can leave a large tape and
// source arena attached to a Segment even after Reset.
type streamBuffers struct {
	segment store.Segment
	exec    query.Exec
}

var streamBufferPool = sync.Pool{New: func() any { return new(streamBuffers) }}
var scanScratchPool = sync.Pool{New: func() any { return new(distributedtxn.ScanScratch) }}

func (p *postgresStatement) newRowStream(ctx context.Context, dtx *DistributedTxSession, ephemeral bool, args []any, opts query.ExecOptions) (*distributedRowStream, error) {
	snap := dtx.executor.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}
	s := &distributedRowStream{ctx: ctx, dtx: dtx, ephemeral: ephemeral, stmt: p, args: args, snap: snap}
	if err := s.resetScan(p.tree.From[0].Name); err != nil {
		return nil, err
	}
	if len(p.tree.From) == 1 && len(p.tree.OrderBy) == 0 {
		if p.compiled.CanPageAggregate() {
			s.aggregate = new(query.AggregatePages)
		} else if p.tree.Offset != nil || p.tree.Limit != nil {
			window, err := p.compiled.BindPageWindow(args)
			if err != nil {
				return nil, err
			}
			s.window = window
		}
	}
	s.streamBuffers = streamBufferPool.Get().(*streamBuffers)
	s.exec.Options = opts
	s.scratch = scanScratchPool.Get().(*distributedtxn.ScanScratch)
	return s, nil
}

func (s *distributedRowStream) resetScan(table string) error {
	shards, err := s.dtx.tableShards(s.snap, table)
	if err != nil {
		return err
	}
	s.prefix = EncodeDistributedTablePrefix(table)
	s.shards = shards
	s.cursor.Reset()
	return nil
}

func (s *distributedRowStream) NextBatch() (query.Cursor, bool, error) {
	cur, ok, err := s.next()
	return cur, ok, s.stmt.session.statementError(err)
}

func (s *distributedRowStream) next() (query.Cursor, bool, error) {
	if len(s.stmt.tree.From) > 1 {
		return s.nextJoin()
	}
	if len(s.stmt.tree.OrderBy) > 0 {
		return s.nextOrder()
	}
	for {
		ok, err := s.readPage()
		if err != nil {
			return query.Cursor{}, false, err
		}
		if !ok {
			if s.evaluated {
				return query.Cursor{}, false, nil
			}
			// Bind on empty input, including LIMIT 0.
			s.evaluated = true
			s.segment.Reset()
			if s.aggregate != nil {
				cur, err := s.aggregate.Finish(s.stmt.compiled, &s.exec, &s.segment, s.args)
				return cur, true, err
			}
			return s.project()
		}
		if s.aggregate == nil {
			return s.project()
		}
		if err := s.aggregate.Add(s.stmt.compiled, &s.exec, &s.segment, s.args); err != nil {
			return query.Cursor{}, false, err
		}
	}
}

func (s *distributedRowStream) readPage() (bool, error) {
	size := s.window.PageSize(readPageRows)
	for len(s.shards) > 0 && size > 0 {
		if err := s.ctx.Err(); err != nil {
			return false, err
		}
		group := s.shards[0].groupID
		keys, done, err := s.dtx.txn.ScanPrefixPage(s.ctx, group, s.prefix, &s.cursor, size, s.scratch)
		if err != nil {
			return false, wrapDistributedTxError(err)
		}
		if done {
			s.shards = s.shards[1:]
			s.cursor.Reset()
		}
		if len(keys) == 0 {
			continue
		}
		vals, found, err := s.dtx.txn.ReadBatchInto(s.ctx, group, keys, s.scratch)
		if err != nil {
			return false, wrapDistributedTxError(err)
		}
		if s.batch != nil {
			s.batch.Reset()
		} else {
			s.segment.Reset()
		}
		pageBytes := 0
		for i, doc := range vals {
			if !found[i] || len(keys[i]) <= len(s.prefix) || !bytes.HasPrefix(keys[i], s.prefix) {
				continue
			}
			pageBytes += len(doc)
			if pageBytes > 8<<10 {
				s.oversize = true
			}
			if s.batch != nil {
				_, err = s.batch.Append(doc)
			} else {
				_, err = s.segment.Append(doc)
			}
			if err != nil {
				return false, err
			}
		}
		return true, nil
	}
	return false, s.ctx.Err()
}

func (s *distributedRowStream) project() (query.Cursor, bool, error) {
	s.evaluated = true
	cur, err := s.stmt.compiled.RunInto(&s.exec, query.FromSegment(&s.segment), s.args)
	if err != nil {
		return query.Cursor{}, false, err
	}
	if err = s.budget.Admit(&s.exec.Result); err != nil {
		return query.Cursor{}, false, err
	}
	s.window.Apply(&cur)
	return cur, true, nil
}

func (s *distributedRowStream) Close() error {
	var err error
	if s.order != nil {
		err = s.order.close()
	}
	if s.oversize {
		s.exec.Release()
	} else {
		s.exec.ResetReadForReuse(64 << 10)
		s.segment.Reset()
		streamBufferPool.Put(s.streamBuffers)
	}
	if s.join != nil {
		s.join.close(s)
		s.join = nil
		s.batch = nil
	}
	s.streamBuffers = nil
	if s.scratch != nil {
		s.scratch.Reset()
		scanScratchPool.Put(s.scratch)
		s.scratch = nil
	}
	if s.ephemeral {
		_ = s.dtx.Rollback(context.WithoutCancel(s.ctx))
	}
	s.stmt.session.endStatement()
	return err
}
