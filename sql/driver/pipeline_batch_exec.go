package driver

import (
	"context"
	"errors"
	"sync"
)

// ErrPipelineWriteBatchClosed reports use of a closed PipelineWriteBatcher or
// GroupCommitter.
var ErrPipelineWriteBatchClosed = errors.New("vibedb: pipeline write batch executor is closed")

// PipelineWriteOp describes one parameterized DML execution (INSERT, UPDATE,
// or DELETE) inside a coalesced pipeline write batch. StmtID indexes the
// registered prepared statement table so warm batches avoid map/string lookups.
type PipelineWriteOp struct {
	StmtID int
	Args   []any
}

// PipelineWriteBatchResult summarizes one ExecBatch invocation.
type PipelineWriteBatchResult struct {
	Committed    bool
	OpsCompleted int
	FailedIndex  int // -1 when all ops succeeded
}

// PipelineWriteBatcher executes N consecutive DML operations inside a single
// transaction, coalescing all writes into one RecoveryJournal batch and one
// DataSync (fsync or F_FULLFSYNC).
//
// Instances are single-goroutine owned and retain prepared statements plus an
// affected-row scratch slice so warm ExecBatch calls allocate zero heap memory.
type PipelineWriteBatcher struct {
	session *Session
	stmts   []*Prepared
	closed  bool
}

// NewPipelineWriteBatcher creates a batcher bound to db with its own Session.
func NewPipelineWriteBatcher(ctx context.Context, db *Database) (*PipelineWriteBatcher, error) {
	if db == nil {
		return nil, errors.New("vibedb: nil database")
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		return nil, err
	}
	return &PipelineWriteBatcher{session: sess}, nil
}

// Register prepares sql once and returns its integer StmtID for reuse across
// batches.
func (b *PipelineWriteBatcher) Register(ctx context.Context, sql string) (int, error) {
	if b == nil || b.closed || b.session == nil {
		return -1, ErrPipelineWriteBatchClosed
	}
	p, err := b.session.Prepare(ctx, sql)
	if err != nil {
		return -1, err
	}
	id := len(b.stmts)
	b.stmts = append(b.stmts, p)
	return id, nil
}

// Close closes all registered prepared statements and the underlying Session.
func (b *PipelineWriteBatcher) Close() error {
	if b == nil || b.closed {
		return nil
	}
	b.closed = true
	var firstErr error
	for i, p := range b.stmts {
		if p != nil {
			if err := p.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			b.stmts[i] = nil
		}
	}
	b.stmts = b.stmts[:0]
	if b.session != nil {
		if err := b.session.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		b.session = nil
	}
	return firstErr
}

// ExecBatch runs ops[0..len(ops)-1] in order inside ONE Begin/Commit pair
// (one RecoveryJournal batch + one DataSync). If affected is non-nil and has
// length >= len(ops), each entry receives its corresponding RowsAffected count.
//
// On any mid-batch error, all uncommitted writes are rolled back atomically,
// FailedIndex reports the offending op index, and the exact error is returned.
func (b *PipelineWriteBatcher) ExecBatch(
	ctx context.Context,
	ops []PipelineWriteOp,
	affected []int64,
) (PipelineWriteBatchResult, error) {
	res := PipelineWriteBatchResult{FailedIndex: -1}
	if b == nil || b.closed || b.session == nil {
		return res, ErrPipelineWriteBatchClosed
	}
	if len(ops) == 0 {
		res.Committed = true
		return res, nil
	}
	if err := b.session.Begin(ctx, TxOptions{}); err != nil {
		return res, err
	}
	for i := range ops {
		op := &ops[i]
		if op.StmtID < 0 || op.StmtID >= len(b.stmts) || b.stmts[op.StmtID] == nil {
			_ = b.session.Rollback(ctx)
			res.FailedIndex = i
			return res, errors.New("vibedb: invalid prepared statement id")
		}
		r, err := b.stmts[op.StmtID].Exec(ctx, op.Args)
		if err != nil {
			_ = b.session.Rollback(ctx)
			res.FailedIndex = i
			return res, err
		}
		if i < len(affected) {
			affected[i] = r.RowsAffected
		}
		res.OpsCompleted++
	}
	if err := b.session.Commit(ctx); err != nil {
		_ = b.session.Rollback(ctx)
		return res, err
	}
	res.Committed = true
	return res, nil
}

// GroupCommitRequest is a reusable, caller-owned request submitted to
// GroupCommitter. Keeping done pre-allocated (cap 1) makes warm submissions
// allocation-free.
type GroupCommitRequest struct {
	StmtID   int
	Args     []any
	Affected int64
	Err      error
	done     chan struct{}
	next     *GroupCommitRequest
	failed   bool
}

// Init prepares a reusable request slot once.
func (r *GroupCommitRequest) Init() {
	if r.done == nil {
		r.done = make(chan struct{}, 1)
	}
}

// GroupCommitter implements synchronous leader-follower group commit across
// concurrent callers with zero background goroutines.
//
// When multiple client goroutines submit writes concurrently while a DataSync
// is in flight, the leader drains all waiting requests into one Begin/Commit
// pair (one coalesced RecoveryJournal batch + one DataSync) and wakes each
// caller with its exact individual RowsAffected or error. If any op fails
// (for example, a duplicate primary key), the leader isolates and excludes the
// failing op so valid peers in the same batch still commit cleanly.
type GroupCommitter struct {
	mu          sync.Mutex
	closed      bool
	leading     bool
	maxBatch    int
	pendingHead *GroupCommitRequest
	pendingTail *GroupCommitRequest
	pendingLen  int
	activeHead  *GroupCommitRequest

	batcher *PipelineWriteBatcher
	commits int64
	ops     int64
	batches int64
}

// NewGroupCommitter creates a synchronous group committer backed by one
// PipelineWriteBatcher. Zero maxBatch selects 64.
func NewGroupCommitter(ctx context.Context, db *Database, maxBatch int) (*GroupCommitter, error) {
	if maxBatch <= 0 {
		maxBatch = 64
	}
	b, err := NewPipelineWriteBatcher(ctx, db)
	if err != nil {
		return nil, err
	}
	return &GroupCommitter{
		maxBatch: maxBatch,
		batcher:  b,
	}, nil
}

// Register prepares sql once on the coordinator session and returns its StmtID.
func (g *GroupCommitter) Register(ctx context.Context, sql string) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || g.batcher == nil {
		return -1, ErrPipelineWriteBatchClosed
	}
	return g.batcher.Register(ctx, sql)
}

// Stats returns (durableCommits, totalOps, totalBatches).
func (g *GroupCommitter) Stats() (commits, ops, batches int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.commits, g.ops, g.batches
}

// Close rejects new submissions and closes the coordinator session once any
// in-flight leader exits.
func (g *GroupCommitter) Close() error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	g.closed = true
	for req := g.pendingHead; req != nil; {
		next := req.next
		req.next = nil
		req.Err = ErrPipelineWriteBatchClosed
		req.done <- struct{}{}
		req = next
	}
	g.pendingHead = nil
	g.pendingTail = nil
	g.pendingLen = 0
	b := g.batcher
	g.batcher = nil
	leading := g.leading
	g.mu.Unlock()
	if !leading && b != nil {
		return b.Close()
	}
	return nil
}

// Submit enqueues req and blocks until its durable commit (or individual error)
// completes. Safe for concurrent use by many client goroutines.
func (g *GroupCommitter) Submit(ctx context.Context, req *GroupCommitRequest) error {
	if req == nil {
		return errors.New("vibedb: nil group commit request")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.done == nil {
		req.done = make(chan struct{}, 1)
	}
	req.Affected = 0
	req.Err = nil
	req.next = nil
	req.failed = false

	g.mu.Lock()
	if g.closed || g.batcher == nil {
		g.mu.Unlock()
		return ErrPipelineWriteBatchClosed
	}
	if g.pendingTail == nil {
		g.pendingHead = req
		g.pendingTail = req
	} else {
		g.pendingTail.next = req
		g.pendingTail = req
	}
	g.pendingLen++
	if g.leading {
		g.mu.Unlock()
		<-req.done
		return req.Err
	}
	g.leading = true
	g.mu.Unlock()

	g.drainLoop()
	<-req.done
	return req.Err
}

func (g *GroupCommitter) drainLoop() {
	for {
		g.mu.Lock()
		if g.pendingHead == nil {
			g.leading = false
			var toClose *PipelineWriteBatcher
			if g.closed {
				toClose = g.batcher
				g.batcher = nil
			}
			g.mu.Unlock()
			if toClose != nil {
				_ = toClose.Close()
			}
			return
		}
		n := min(g.pendingLen, g.maxBatch)
		head := g.pendingHead
		tail := head
		for i := 1; i < n; i++ {
			tail = tail.next
		}
		g.pendingHead = tail.next
		if g.pendingHead == nil {
			g.pendingTail = nil
		}
		tail.next = nil
		g.pendingLen -= n
		g.activeHead = head
		b := g.batcher
		g.mu.Unlock()

		// Use context.Background so one leader's cancellation cannot abort peers.
		g.commitActive(context.Background(), b)
	}
}

func (g *GroupCommitter) commitActive(ctx context.Context, b *PipelineWriteBatcher) {
	head := g.activeHead
	g.activeHead = nil
	if b == nil {
		for req := head; req != nil; {
			next := req.next
			req.next = nil
			req.Err = ErrPipelineWriteBatchClosed
			req.done <- struct{}{}
			req = next
		}
		return
	}

	// Happy path: all requests succeed in ONE Begin/Commit (1 DataSync).
	// On any individual op error, mark that request failed, roll back, and
	// retry only the remaining valid requests so peers are never poisoned.
	var committedOps int64
	var didCommit bool
	for {
		validCount := 0
		for req := head; req != nil; req = req.next {
			if !req.failed {
				validCount++
			}
		}
		if validCount == 0 {
			break
		}
		if err := b.session.Begin(ctx, TxOptions{}); err != nil {
			for req := head; req != nil; req = req.next {
				if !req.failed {
					req.Err = err
					req.failed = true
				}
			}
			break
		}
		failedAny := false
		for req := head; req != nil; req = req.next {
			if req.failed {
				continue
			}
			if req.StmtID < 0 || req.StmtID >= len(b.stmts) || b.stmts[req.StmtID] == nil {
				req.Err = errors.New("vibedb: invalid prepared statement id")
				req.failed = true
				failedAny = true
				break
			}
			r, err := b.stmts[req.StmtID].Exec(ctx, req.Args)
			if err != nil {
				req.Err = err
				req.failed = true
				failedAny = true
				break
			}
			req.Affected = r.RowsAffected
		}
		if failedAny {
			_ = b.session.Rollback(ctx)
			continue
		}
		if err := b.session.Commit(ctx); err != nil {
			_ = b.session.Rollback(ctx)
			for req := head; req != nil; req = req.next {
				if !req.failed {
					req.Err = err
				}
			}
			break
		}
		committedOps = int64(validCount)
		didCommit = true
		break
	}

	if didCommit {
		g.mu.Lock()
		g.commits++
		g.ops += committedOps
		g.batches++
		g.mu.Unlock()
	}

	for req := head; req != nil; {
		next := req.next
		req.next = nil
		req.done <- struct{}{}
		req = next
	}
}
