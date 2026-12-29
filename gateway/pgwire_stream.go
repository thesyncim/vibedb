package gateway

import (
	"bytes"
	"context"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibemem/memlife"
)

// A page boundary must preserve every operator's state. Unsupported plans
// stay on the ordinary executor, including locking and volatile statements.
func streamSelectEligible(tree *sqlast.SelectStmt, compiled *query.Statement) bool {
	return pageDriverStreamEligible(tree, compiled) || fallbackSpillStreamEligible(tree, compiled)
}

func pageDriverStreamEligible(tree *sqlast.SelectStmt, compiled *query.Statement) bool {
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
		return streamPredicate(tree.Where)
	}
	if len(tree.Windows) != 0 {
		return false
	}
	if len(tree.From) > 1 {
		return streamJoinEligible(tree)
	}
	if tree.From[0].Kind != sqlast.RelationTable || tree.From[0].Query != nil || compiled.RequiresCatalog() {
		return false
	}
	if len(tree.OrderBy) != 0 && !compiled.CanPageAggregate() {
		return streamPredicate(tree.Where) && compiled.CanPageOrder()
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

// streamJoinEligible admits joins of stored tables without a global operator
// above them. The page driver decides unmatched rows across pages.
func streamJoinEligible(t *sqlast.SelectStmt) bool {
	if t.Distinct || len(t.GroupBy) != 0 || t.Having != nil || len(t.OrderBy) != 0 ||
		t.Offset != nil || t.Limit != nil || !streamPredicate(t.Where) {
		return false
	}
	for i := range t.From {
		f := &t.From[i]
		if f.Kind != sqlast.RelationTable || f.Query != nil || f.Lateral != nil || f.On != nil && !streamPredicate(f.On.Expr) {
			return false
		}
		if i == 0 {
			continue
		}
		switch f.Join {
		case sqlast.JoinInner, sqlast.JoinCross, sqlast.JoinLeft, sqlast.JoinRight, sqlast.JoinFull:
		default:
			return false
		}
	}
	for i := range t.Columns {
		c := &t.Columns[i]
		if c.Path == nil || c.Agg != sqlast.AggNone || c.Scalar != nil || c.Window != nil {
			return false
		}
	}
	return true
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

// readPageRows is the output page of a sort, a grouping or a window.
const readPageRows = 32

// scanPageKeys is the largest read page of a table scan. Each page costs a
// key round trip and a value round trip to every shard it touches.
const scanPageKeys = 1024

// streamRetainPageBytes is the largest page whose buffers a pooled stream
// keeps for its next execution.
const streamRetainPageBytes = 256 << 10

// shardScan reads one table's keys in order, shard by shard.
type shardScan struct {
	prefix  []byte
	targets []distributedShardTarget // owned storage behind shards
	shards  []distributedShardTarget // shards not read to their end
	cursor  distributedtxn.ScanCursor
	input   int // the statement input it reads, from one; zero is unopened
}

func (c *shardScan) open(snap *Snapshot, table string, input int) error {
	shards, err := snap.tableShardsInto(table, c.targets)
	if err != nil {
		return err
	}
	c.prefix = append(append(c.prefix[:0], table...), 0)
	c.targets, c.shards = shards, shards
	c.cursor.Reset()
	c.input = input + 1
	return nil
}

// release drops references to the shards and reports whether the buffers are
// small enough to keep.
func (c *shardScan) release() bool {
	c.cursor.Reset()
	clear(c.targets)
	c.shards, c.input = nil, 0
	return cap(c.targets) <= 256 && cap(c.prefix) <= 1024
}

// distributedRowStream is the page source of one streamed SELECT and hands
// the pages of its driver to the client. Reads resolve visibility, intents
// and read tracking against the original transaction. Nothing runs while the
// consumer is blocked.
type distributedRowStream struct {
	scratch   *distributedtxn.ScanScratch
	ctx       context.Context
	dtx       *DistributedTxSession
	ephemeral bool
	stmt      *postgresStatement
	args      []any
	snap      *Snapshot
	scan      shardScan   // the only input, or the first of a join
	joined    []shardScan // the other inputs of a join
	colInit   bool
	colOK     bool
	colCols   []string
	*streamBuffers
	fallback *spilledRowStream
	oversize bool
}

// Only recycle ordinary pages. Large documents can leave a large tape and
// source arena attached to a Segment even after Reset.
// streamBuffers retains reusable buffers for one streamed SELECT.
type streamBuffers struct {
	driver  query.PageDriver
	exec    query.Exec
	colPage distributedtxn.ColumnPage
	colPld  columnPagePayload
}

var streamBufferPool memlife.Pool[streamBuffers]
var scanScratchPool = memlife.NewPool(nil, func(s *distributedtxn.ScanScratch) bool {
	s.Clear()
	s.Reset()
	return true
})

func (p *postgresStatement) newRowStream(ctx context.Context, dtx *DistributedTxSession, ephemeral bool, args []any, opts query.ExecOptions) (*distributedRowStream, error) {
	snap := dtx.executor.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}
	if !pageDriverStreamEligible(p.tree, p.compiled) {
		if !fallbackSpillStreamEligible(p.tree, p.compiled) {
			return nil, ErrPlanParameters
		}
		return &distributedRowStream{
			stmt:      p,
			ctx:       ctx,
			dtx:       dtx,
			ephemeral: ephemeral,
			args:      args,
			snap:      snap,
			fallback:  newSpilledRowStream(ctx, dtx, p, args, opts),
		}, nil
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
	if s.streamBuffers == nil {
		s.streamBuffers = streamBufferPool.Get()
	}
	s.exec.Options = opts
	// The session's result quota bounds a materialized result. A stream
	// retains only its current page, whose size the read page bounds, so
	// delivered pages are never charged against it. Intermediate, memory
	// and spill budgets still apply to the stream's own state.
	s.exec.Options.ResultRows, s.exec.Options.ResultBytes = -1, -1
	err := s.scan.open(snap, s.table(0), 0)
	if err == nil {
		err = s.driver.Open(p.compiled, &s.exec, args, query.PageLimits{Input: scanPageKeys, Output: readPageRows, Retain: streamRetainPageBytes})
	}
	if err != nil {
		_ = s.driver.Close()
		s.exec.Release()
		return nil, err
	}
	s.scratch = scanScratchPool.Get()
	return s, nil
}

// table names the stored table behind an input of the statement.
func (s *distributedRowStream) table(input int) string {
	p := s.stmt
	switch {
	case p.tree.Set != nil:
		return p.compiled.UnionPageTable(input)
	case len(p.tree.From) == 1 && p.tree.From[0].Query != nil:
		return p.compiled.Table()
	}
	return p.tree.From[input].Name
}

func (s *distributedRowStream) NextBatch() (query.Cursor, bool, error) {
	if s.fallback != nil {
		cur, ok, err := s.fallback.next()
		return cur, ok, s.stmt.session.statementError(err)
	}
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
	if err := s.ctx.Err(); err != nil {
		return query.Cursor{}, false, err
	}
	return s.driver.Next(s)
}

// Rewind reports that a transaction scan is read once: repeating it would
// repeat its round trips.
func (s *distributedRowStream) Rewind(int) bool { return false }

// streamLiveColumns collects the plain top-level column names read from input
// by a single-table SELECT. It returns ok=false on SELECT *, nested paths,
// IS MISSING, subqueries, or any shape that needs raw documents.
func streamLiveColumns(tree *sqlast.SelectStmt, input int) ([]string, bool) {
	return streamLiveColumnsInto(nil, tree, input)
}

func streamLiveColumnsInto(dst []string, tree *sqlast.SelectStmt, input int) ([]string, bool) {
	if tree == nil || tree.Set != nil || tree.With != nil ||
		len(tree.From) != 1 || tree.From[0].Kind != sqlast.RelationTable || tree.From[0].Query != nil {
		return dst[:0], false
	}
	cols := dst[:0]
	var seen bytemap.Set
	addPath := func(p *sqlast.PathExpr) bool {
		if p == nil {
			return true
		}
		if p.Source != input || p.MergedUsing != 0 || len(p.Segments) != 1 || p.Segments[0].IsIndex {
			return false
		}
		name := p.Segments[0].Key
		if name == "" {
			return false
		}
		if seen.Len() != 0 {
			if seen.AddString(name) {
				cols = append(cols, name)
			}
			return true
		}
		if !slices.Contains(cols, name) {
			if len(cols) >= 32 {
				seen.Reserve(len(cols) + 8)
				for _, existing := range cols {
					seen.AddString(existing)
				}
				seen.AddString(name)
			}
			cols = append(cols, name)
		}
		return true
	}
	var walkExpr func(e *sqlast.Expr) bool
	walkExpr = func(e *sqlast.Expr) bool {
		if e == nil {
			return true
		}
		if e.Kind == sqlast.ExprIsMissing || e.Subquery != nil || e.ScalarLeft != nil || e.ScalarRight != nil {
			return false
		}
		if !addPath(e.Path) || !addPath(e.RightPath) {
			return false
		}
		for _, k := range e.Kids {
			if !walkExpr(k) {
				return false
			}
		}
		return true
	}
	for i := range tree.Columns {
		c := &tree.Columns[i]
		if c.Scalar != nil || c.Window != nil {
			return nil, false
		}
		if c.Path == nil {
			if c.Agg == sqlast.AggCount {
				continue
			}
			return nil, false
		}
		if !addPath(c.Path) {
			return nil, false
		}
	}
	if !walkExpr(tree.Where) || !walkExpr(tree.Having) {
		return nil, false
	}
	for _, p := range tree.GroupBy {
		if !addPath(p) {
			return nil, false
		}
	}
	for i := range tree.OrderBy {
		o := &tree.OrderBy[i]
		if o.Scalar != nil || (o.Output == 0 && !addPath(o.Path)) {
			return nil, false
		}
	}
	return cols, len(cols) > 0
}

// ReadPage reads up to rows keys of the next shard that has any, and their
// visible documents. On eligible single-table scans backed by a
// ParticipantColumnPager, it fetches only live columns in a single round trip
// and falls back to ReadBatchInto only for conflicted/historical rows.
func (s *distributedRowStream) ReadPage(input, rows int, sink *query.PageSink) (bool, error) {
	scan := &s.scan
	if s.stmt.tree.Set == nil && input > 0 {
		if len(s.joined) < len(s.stmt.tree.From)-1 {
			s.joined = append(s.joined[:cap(s.joined)], make([]shardScan, len(s.stmt.tree.From)-1-cap(s.joined))...)
		}
		scan = &s.joined[input-1]
	}
	if scan.input != input+1 {
		if err := scan.open(s.snap, s.table(input), input); err != nil {
			return false, err
		}
	}
	if !s.colInit && input == 0 {
		s.colInit = true
		if s.dtx.txn.SupportsColumnPages() {
			s.colCols, s.colOK = streamLiveColumnsInto(s.colCols, s.stmt.tree, 0)
		}
	}
	for len(scan.shards) > 0 && sink.Rows() == 0 {
		if err := s.ctx.Err(); err != nil {
			return false, err
		}
		group := scan.shards[0].groupID
		if input == 0 && s.colOK {
			s.colPage.Payload = &s.colPld
			handled, done, err := s.dtx.txn.ScanColumnPage(s.ctx, group, scan.prefix, s.colCols, &scan.cursor, rows, &s.colPage, s.scratch)
			if err != nil {
				return false, wrapDistributedTxError(err)
			}
			if handled {
				var fbVals [][]byte
				var fbFound []bool
				if len(s.colPage.FallbackKeys) > 0 {
					fbVals, fbFound, err = s.dtx.txn.ReadBatchInto(s.ctx, group, s.colPage.FallbackKeys, s.scratch)
					if err != nil {
						return false, wrapDistributedTxError(err)
					}
				}
				fbAt := 0
				for i := range s.colPage.RowCount {
					if s.colPage.Skip[i] {
						continue
					}
					var doc []byte
					if s.colPage.NeedsRead[i] {
						found := fbFound[fbAt]
						val := fbVals[fbAt]
						fbAt++
						if !found || len(s.colPage.Keys[i]) <= len(scan.prefix) {
							continue
						}
						doc = val
					} else {
						doc = appendColumnRowJSON(s.colPld.docBuf[:0], &s.colPld, i)
						s.colPld.docBuf = doc
					}
					if err := sink.Append(doc); err != nil {
						return false, err
					}
				}
				s.oversize = s.oversize || sink.Bytes() > streamRetainPageBytes
				if done {
					scan.shards = scan.shards[1:]
					scan.cursor.Reset()
				}
				continue
			}
		}
		keys, done, err := s.dtx.txn.ScanPrefixPage(s.ctx, group, scan.prefix, &scan.cursor, rows, s.scratch)
		if err != nil {
			return false, wrapDistributedTxError(err)
		}
		if done {
			scan.shards = scan.shards[1:]
			scan.cursor.Reset()
		}
		if len(keys) == 0 {
			continue
		}
		vals, found, err := s.dtx.txn.ReadBatchInto(s.ctx, group, keys, s.scratch)
		if err != nil {
			return false, wrapDistributedTxError(err)
		}
		for i, doc := range vals {
			if !found[i] || len(keys[i]) <= len(scan.prefix) || !bytes.HasPrefix(keys[i], scan.prefix) {
				continue
			}
			if err := sink.Append(doc); err != nil {
				return false, err
			}
		}
		s.oversize = s.oversize || sink.Bytes() > streamRetainPageBytes
	}
	return len(scan.shards) > 0, s.ctx.Err()
}

func (s *distributedRowStream) Close() error {
	p := s.stmt
	if s.fallback != nil {
		err := s.fallback.close()
		if s.ephemeral {
			_ = s.dtx.Rollback(context.WithoutCancel(s.ctx))
		}
		p.session.endStatement()
		s.ctx, s.dtx, s.snap, s.args, s.fallback = nil, nil, nil, nil, nil
		return err
	}
	s.oversize = s.oversize || s.driver.Oversized()
	err := s.driver.Close()
	small := s.scan.release()
	for i := range s.joined {
		small = s.joined[i].release() && small
	}
	reuse := small && !s.oversize && err == nil && p.compiled != nil && p.session.idleStream == nil &&
		len(p.tree.Columns) <= 16 && len(p.tree.From) <= 8 &&
		s.exec.Result.ReuseCapacityBytes() <= 512<<10
	if reuse {
		s.exec.ClearBorrowedViews()
		s.exec.Options = query.ExecOptions{}
		s.colPage.Reset()
		s.colPld.rows = nil
	} else if s.oversize {
		s.colPage.Release()
		s.colPld = columnPagePayload{}
		s.exec.Release()
	} else {
		s.colPage.Release()
		s.colPld = columnPagePayload{}
		s.exec.ResetReadForReuse(64 << 10)
		streamBufferPool.Put(s.streamBuffers)
	}
	if s.scratch != nil {
		scanScratchPool.Put(s.scratch)
		s.scratch = nil
	}
	if s.ephemeral {
		_ = s.dtx.Rollback(context.WithoutCancel(s.ctx))
	}
	p.session.endStatement()
	if reuse {
		clear(s.colCols)
		*s = distributedRowStream{stmt: p, scan: s.scan, joined: s.joined, colCols: s.colCols[:0], streamBuffers: s.streamBuffers}
		p.session.idleStream = s
	} else {
		s.streamBuffers = nil
	}
	return err
}
