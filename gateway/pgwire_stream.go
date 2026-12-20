package gateway

import (
	"bytes"
	"context"
	"sync"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
)

// A page boundary must preserve every operator's state. Unsupported plans
// stay on the ordinary executor, including locking and volatile statements.
func streamSelectEligible(tree *sqlast.SelectStmt, compiled *query.Statement) bool {
	if tree == nil || compiled == nil || tree.Extensions != nil || (tree.Distinct && !compiled.CanPageAggregate()) || tree.LockMode != sqlast.RowLockNone ||
		len(tree.From) == 0 || tree.Correlation != nil {
		return false
	}
	if selectUsesFullText(tree) {
		return false
	}
	if tree.Set != nil {
		arm := 0
		return tree.With == nil && tree.Set.Tail == nil && streamUnionAll(tree.Set.Root, compiled, &arm)
	}
	if tree.With != nil || len(tree.From) == 1 && tree.From[0].Query != nil {
		return !compiled.RequiresCatalog() && streamProjectionChain(tree)
	}
	if compiled.CanPageWindow() {
		return streamWindowEligible(tree, compiled)
	}
	if len(tree.Windows) != 0 {
		return false
	}
	if len(tree.From) > 2 {
		return streamMultiEligible(tree, compiled)
	}
	if len(tree.From) > 1 {
		return streamJoinEligible(tree, compiled)
	}
	if tree.From[0].Kind != sqlast.RelationTable || tree.From[0].Query != nil || compiled.RequiresCatalog() {
		return false
	}
	if len(tree.OrderBy) != 0 && !compiled.CanPageAggregate() {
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

func streamUnionAll(x *sqlast.SetExpr, compiled *query.Statement, arm *int) bool {
	if x == nil || x.Tail != nil {
		return false
	}
	switch x.Kind {
	case sqlast.SetBinaryExpr:
		return x.Operation == sqlast.SetUnionAll && streamUnionAll(x.Left, compiled, arm) && streamUnionAll(x.Right, compiled, arm)
	case sqlast.SetSelectExpr:
		// Check every source before exposing rows. Otherwise an unsupported
		// later arm could be mistaken for the end of the stream.
		table := compiled.UnionPageTable(*arm)
		*arm++
		return table != "" && x.Select != nil && streamProjectionChain(x.Select) && x.Select.From[0].Kind == sqlast.RelationTable && x.Select.From[0].Name == table
	}
	return false
}

// A chain of projections and filters commutes with page concatenation.
// Require a single physical input and exclude operators with global state.
func streamProjectionChain(t *sqlast.SelectStmt) bool {
	for t != nil {
		if len(t.From) != 1 || t.Set != nil || t.Extensions != nil || t.Distinct || t.LockMode != sqlast.RowLockNone || t.Correlation != nil || len(t.Windows)+len(t.GroupBy)+len(t.OrderBy) != 0 || t.Having != nil || t.Offset != nil || t.Limit != nil || !streamPredicate(t.Where) || selectUsesFullText(t) {
			return false
		}
		for _, c := range t.Columns {
			if c.Path == nil || c.Agg != sqlast.AggNone || c.Scalar != nil || c.Window != nil {
				return false
			}
		}
		ref := &t.From[0]
		if t.With != nil {
			if t.With.Recursive || len(t.With.CTEs) != 1 || ref.Kind != sqlast.RelationCTE || ref.Query != t.With.CTEs[0].Query || t.With.CTEs[0].Materialization == sqlast.CTEMaterialized {
				return false
			}
		} else if ref.Kind == sqlast.RelationTable {
			return ref.Query == nil
		} else if ref.Kind != sqlast.RelationDerived {
			return false
		}
		t = ref.Query
	}
	return false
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

// scanPageKeys is the read page of a single-table stream. Each page costs
// a key round trip and a value round trip to every shard it touches, so a
// scan that feeds one operator reads large pages; join inputs keep
// readPageRows because a join stage's work is the product of its pages.
const scanPageKeys = 1024

// streamRetainPageBytes is the largest page whose buffers a pooled stream
// keeps for its next execution.
const streamRetainPageBytes = 256 << 10

// The consumer owns a single page of keys and documents.
// ReadBatch enforces visibility, intent resolution and read tracking against
// the original transaction. No worker runs while the consumer is blocked.
type distributedRowStream struct {
	unionArm  int
	scratch   *distributedtxn.ScanScratch
	ctx       context.Context
	dtx       *DistributedTxSession
	ephemeral bool
	stmt      *postgresStatement
	args      []any
	prefix    []byte
	targets   []distributedShardTarget
	shards    []distributedShardTarget
	snap      *Snapshot
	cursor    distributedtxn.ScanCursor
	window    query.PageWindow
	batch     *store.ScanBatch
	aggregate *query.AggregatePages
	multi     *streamMultiState
	join      *streamJoinState
	hashJoin  *streamHashJoin
	// docSink, when set, receives each document read instead of a batch.
	docSink func([]byte) error
	order   *streamOrderState
	windows *streamWindowState
	*streamBuffers
	oversize  bool
	pageKeys  int // keys per read page; zero means readPageRows
	evaluated bool
}

// Only recycle ordinary pages. Large documents can leave a large tape and
// source arena attached to a Segment even after Reset.
type streamBuffers struct {
	reduction query.AggregatePages
	segment   store.Segment
	exec      query.Exec
}

var streamBufferPool = sync.Pool{New: func() any { return new(streamBuffers) }}
var scanScratchPool = sync.Pool{New: func() any { return new(distributedtxn.ScanScratch) }}

func (p *postgresStatement) newRowStream(ctx context.Context, dtx *DistributedTxSession, ephemeral bool, args []any, opts query.ExecOptions) (*distributedRowStream, error) {
	snap := dtx.executor.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}
	// Alternating OPEN statements in one CALL would otherwise evict each
	// other's scan scratch. Reuse only with the identical compiled plan.
	s := p.session.idleStream
	p.session.idleStream = nil
	if s == nil || s.stmt != p {
		spares := &p.session.otherStreams
		var hit *distributedRowStream
		for i, idle := range spares {
			if idle != nil && idle.stmt == p {
				hit = idle
				copy(spares[i:], spares[i+1:])
				spares[len(spares)-1] = nil
				break
			}
		}
		if s != nil {
			if s.exec.Result.ReuseCapacityBytes() <= 64<<10 {
				if evicted := spares[len(spares)-1]; evicted != nil {
					evicted.exec.Release()
				}
				copy(spares[1:], spares[:])
				spares[0] = s
			} else {
				s.exec.Release()
			}
		}
		s = hit
		if s == nil {
			s = &distributedRowStream{stmt: p}
		}
	}
	s.ctx, s.dtx, s.ephemeral, s.args, s.snap = ctx, dtx, ephemeral, args, snap
	table := p.tree.From[0].Name
	if p.tree.Set != nil {
		table = p.compiled.UnionPageTable(0)
	}
	if len(p.tree.From) == 1 && p.tree.From[0].Query != nil {
		table = p.compiled.Table()
	}
	if err := s.resetScan(table); err != nil {
		if s.streamBuffers != nil {
			s.exec.Release()
		}
		return nil, err
	}
	if s.streamBuffers == nil {
		s.streamBuffers = streamBufferPool.Get().(*streamBuffers)
	}
	if len(p.tree.From) == 1 && (len(p.tree.OrderBy) == 0 || p.compiled.CanPageAggregate()) && !p.compiled.CanPageWindow() {
		if p.compiled.CanPageAggregate() {
			s.aggregate = &s.reduction
			if p.compiled.GroupedPages() {
				s.aggregate.EnableGroupSpill()
			}
		} else if p.tree.Offset != nil || p.tree.Limit != nil {
			window, err := p.compiled.BindPageWindow(args)
			if err != nil {
				s.exec.Release()
				return nil, err
			}
			s.window = window
		}
	}
	s.exec.Options = opts
	s.pageKeys = 0
	if p.tree.Set == nil && len(p.tree.From) == 1 && p.tree.From[0].Query == nil {
		s.pageKeys = scanPageKeys
	}
	// The session's result quota bounds a materialized result. A stream
	// retains only its current page, whose size the read page bounds, so
	// delivered pages are never charged against it. Intermediate, memory
	// and spill budgets still apply to the stream's own state.
	s.exec.Options.ResultRows, s.exec.Options.ResultBytes = -1, -1
	s.scratch = scanScratchPool.Get().(*distributedtxn.ScanScratch)
	return s, nil
}

func (s *distributedRowStream) resetScan(table string) error {
	shards, err := tableShardsInto(s.snap, table, s.targets)
	if err != nil {
		return err
	}
	s.prefix = append(append(s.prefix[:0], table...), 0)
	s.targets = shards
	s.shards = shards
	s.cursor.Reset()
	return nil
}

func (s *distributedRowStream) NextBatch() (query.Cursor, bool, error) {
	cur, ok, err := s.next()
	if err != nil {
		s.oversize = true
	}
	return cur, ok, s.stmt.session.statementError(err)
}

func (s *distributedRowStream) next() (query.Cursor, bool, error) {
	if s.stmt.compiled == nil {
		return query.Cursor{}, false, driver.ErrPreparedClosed
	}
	if s.stmt.tree.Set != nil {
		for {
			ok, err := s.readPage()
			if err != nil {
				return query.Cursor{}, false, err
			}
			if ok || !s.evaluated {
				if !ok {
					s.segment.Reset()
				}
				s.evaluated = true
				cur, err := s.stmt.compiled.RunUnionPage(s.unionArm, &s.exec, query.FromSegment(&s.segment), s.args)
				return cur, true, err
			}
			s.unionArm++
			table := s.stmt.compiled.UnionPageTable(s.unionArm)
			if table == "" {
				return query.Cursor{}, false, nil
			}
			if err := s.resetScan(table); err != nil {
				return query.Cursor{}, false, err
			}
			s.evaluated = false
		}
	}
	if s.stmt.compiled.CanPageWindow() {
		return s.nextWindow()
	}
	if len(s.stmt.tree.From) > 2 {
		return s.nextMulti()
	}
	if len(s.stmt.tree.From) > 1 {
		return s.nextJoin()
	}
	if len(s.stmt.tree.OrderBy) > 0 && s.aggregate == nil {
		return s.nextOrder()
	}
	if s.aggregate != nil && s.evaluated && s.stmt.compiled.GroupedPages() {
		return s.nextGroups()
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
				if s.stmt.compiled.GroupedPages() {
					return s.nextGroups()
				}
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

// Once the input is exhausted, only pull another group page on demand.
// Closing early releases the remaining runs without scanning them.
func (s *distributedRowStream) nextGroups() (query.Cursor, bool, error) {
	if err := s.ctx.Err(); err != nil {
		return query.Cursor{}, false, err
	}
	return s.aggregate.Next(s.stmt.compiled, &s.exec, &s.segment, s.args, readPageRows)
}

func (s *distributedRowStream) readPage() (bool, error) {
	keys := s.pageKeys
	if keys == 0 {
		keys = readPageRows
	}
	return s.readPageSize(s.window.PageSize(keys))
}
func (s *distributedRowStream) readPageSize(size int) (bool, error) {
	// A short final page on one shard would multiply the number of page
	// combinations at every later join stage. Pack small join batches
	// across shard boundaries, keeping the same candidate-key budget.
	pack := s.batch != nil && size < readPageRows
	started := false
	pageBytes := 0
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
		if !started {
			if s.docSink != nil {
				// The sink owns its documents.
			} else if s.batch != nil {
				s.batch.Reset()
			} else {
				s.segment.Reset()
			}
			started = true
		}
		for i, doc := range vals {
			if !found[i] || len(keys[i]) <= len(s.prefix) || !bytes.HasPrefix(keys[i], s.prefix) {
				continue
			}
			pageBytes += len(doc)
			if pageBytes > streamRetainPageBytes {
				s.oversize = true
			}
			if s.docSink != nil {
				err = s.docSink(doc)
			} else if s.batch != nil {
				_, err = s.batch.Append(doc)
			} else {
				_, err = s.segment.Append(doc)
			}
			if err != nil {
				return false, err
			}
		}
		if !pack || !done {
			return true, nil
		}
		size -= len(keys)
	}
	return started, s.ctx.Err()
}

func (s *distributedRowStream) project() (query.Cursor, bool, error) {
	s.evaluated = true
	cur, err := s.stmt.compiled.RunInto(&s.exec, query.FromSegment(&s.segment), s.args)
	if err != nil {
		return query.Cursor{}, false, err
	}
	s.window.Apply(&cur)
	return cur, true, nil
}

func (s *distributedRowStream) Close() error {
	var err error
	if s.hashJoin != nil {
		if closeErr := s.hashJoin.close(); err == nil {
			err = closeErr
		}
		s.hashJoin = nil
	}
	if s.windows != nil {
		err = s.windows.close()
	}
	if s.order != nil {
		err = s.order.close()
		s.order = nil
	}
	p := s.stmt
	if s.aggregate != nil {
		err = s.aggregate.Close()
	}
	reuse := !s.oversize && err == nil && p.compiled != nil && p.session.idleStream == nil &&
		len(p.tree.Columns) <= 16 && len(p.tree.From) <= 8 && cap(s.targets) <= 256 && cap(s.prefix) <= 1024 &&
		s.exec.Result.ReuseCapacityBytes() <= 512<<10
	if reuse {
		s.exec.ClearBorrowedViews()
		s.exec.Options = query.ExecOptions{}
		s.segment.Reset()
	} else if s.oversize {
		s.exec.Release()
	} else {
		s.exec.ResetReadForReuse(64 << 10)
		s.segment.Reset()
		streamBufferPool.Put(s.streamBuffers)
	}
	if s.multi != nil {
		s.multi.close(s)
		s.multi = nil
	}
	if s.join != nil {
		s.join.close(s)
		s.join = nil
		s.batch = nil
	}
	if s.scratch != nil {
		s.scratch.Reset()
		scanScratchPool.Put(s.scratch)
		s.scratch = nil
	}
	if s.ephemeral {
		_ = s.dtx.Rollback(context.WithoutCancel(s.ctx))
	}
	p.session.endStatement()
	if reuse {
		s.cursor.Reset()
		clear(s.targets)
		*s = distributedRowStream{stmt: p, targets: s.targets, prefix: s.prefix, cursor: s.cursor, streamBuffers: s.streamBuffers}
		p.session.idleStream = s
	} else {
		s.streamBuffers = nil
	}
	return err
}
