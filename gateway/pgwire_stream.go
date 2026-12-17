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

// Only independent row projections and predicates can restart at a page
// boundary. Ordered, reducing, locking and volatile plans use the full executor.
func streamSelectEligible(tree *sqlast.SelectStmt, compiled *query.Statement) bool {
	if tree == nil || tree.With != nil || tree.Set != nil || tree.Extensions != nil || tree.Distinct || tree.LockMode != sqlast.RowLockNone ||
		len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable || tree.From[0].Query != nil ||
		len(tree.GroupBy) != 0 || tree.Having != nil || len(tree.Windows) != 0 || len(tree.OrderBy) != 0 || tree.Offset != nil || tree.Limit != nil || tree.Correlation != nil || compiled.RequiresCatalog() {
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

// The consumer owns a single batch and the current shard's candidate keys.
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
	keys      [][]byte
	group     uint64
	segment   store.Segment
	exec      query.Exec
	budget    query.PageBudget
	evaluated bool
}

var scanScratchPool = sync.Pool{New: func() any { return new(distributedtxn.ScanScratch) }}

func (p *postgresStatement) newRowStream(ctx context.Context, dtx *DistributedTxSession, ephemeral bool, args []any, opts query.ExecOptions) (*distributedRowStream, error) {
	snap := dtx.executor.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}
	table := p.tree.From[0].Name
	shards, err := dtx.tableShards(snap, table)
	if err != nil {
		return nil, err
	}
	return &distributedRowStream{scratch: scanScratchPool.Get().(*distributedtxn.ScanScratch), ctx: ctx, dtx: dtx, ephemeral: ephemeral, stmt: p, args: args, prefix: EncodeDistributedTablePrefix(table), shards: shards, exec: query.Exec{Options: opts}}, nil
}

func (s *distributedRowStream) NextBatch() (query.Cursor, bool, error) {
	cur, ok, err := s.next()
	return cur, ok, s.stmt.session.statementError(err)
}

func (s *distributedRowStream) next() (query.Cursor, bool, error) {
	for {
		if err := s.ctx.Err(); err != nil {
			return query.Cursor{}, false, err
		}
		if len(s.keys) == 0 {
			s.keys = nil
			if len(s.shards) == 0 {
				// Bind even on an empty table so invalid parameters and
				// column budget failures match ordinary query execution.
				if !s.evaluated {
					return s.project()
				}
				return query.Cursor{}, false, nil
			}
			s.group = s.shards[0].groupID
			s.shards = s.shards[1:]
			keys, err := s.dtx.txn.ScanPrefixKeysInto(s.ctx, s.group, s.prefix, s.scratch)
			if err != nil {
				return query.Cursor{}, false, wrapDistributedTxError(err)
			}
			s.keys = keys
			continue
		}
		n := min(readPageRows, len(s.keys))
		keys := s.keys[:n]
		s.keys = s.keys[n:]
		vals, found, err := s.dtx.txn.ReadBatchInto(s.ctx, s.group, keys, s.scratch)
		if err != nil {
			return query.Cursor{}, false, wrapDistributedTxError(err)
		}
		s.segment.Reset()
		for i, doc := range vals {
			if !found[i] {
				continue
			}
			if len(keys[i]) <= len(s.prefix) || !bytes.HasPrefix(keys[i], s.prefix) {
				continue
			}
			if _, err := s.segment.Append(doc); err != nil {
				return query.Cursor{}, false, err
			}
		}
		clear(keys)
		return s.project()
	}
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
	return cur, true, nil
}

func (s *distributedRowStream) Close() error {
	s.exec.Release()
	s.keys = nil
	if s.scratch != nil {
		s.scratch.Reset()
		scanScratchPool.Put(s.scratch)
		s.scratch = nil
	}
	if s.ephemeral {
		_ = s.dtx.Rollback(context.WithoutCancel(s.ctx))
	}
	s.stmt.session.endStatement()
	return nil
}
