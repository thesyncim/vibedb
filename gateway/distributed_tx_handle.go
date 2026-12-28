package gateway

import (
	"context"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// DistributedTx is a copyable reference to one transaction. Commit or
// Rollback invalidates every copy, even when the next transaction reuses
// the same storage. Close every transaction, including on execution errors.
type DistributedTx struct {
	slot       *distributedTxSlot
	generation uint64
	readOnly   bool
}

// The handle lock covers the generation check AND the entire operation.
// Returning just a checked pointer would race a concurrent Rollback and Begin.
type distributedTxSlot struct {
	mu         sync.Mutex
	generation uint64
	active     bool
	exposed    bool
	cursors    int
	workspace  DistributedTxWorkspace
}

var distributedTxSlots memlife.Pool[distributedTxSlot]

// BeginDistributedTx starts a transaction on the current catalog. Use
// BeginDistributedTxInto for explicit control of workspace lifetime.
func (e *Executor) BeginDistributedTx(ctx context.Context, coord *distributedtxn.InteractiveCoordinator, opts driver.TxOptions) (DistributedTx, error) {
	slot := distributedTxSlots.Get()
	slot.mu.Lock()
	_, err := e.BeginDistributedTxInto(ctx, coord, opts, &slot.workspace)
	if err != nil {
		slot.mu.Unlock()
		distributedTxSlots.Put(slot)
		return DistributedTx{}, err
	}
	slot.generation++
	slot.active = true
	tx := DistributedTx{slot, slot.generation, opts.ReadOnly}
	slot.mu.Unlock()
	return tx, nil
}

func (t DistributedTx) lock() *DistributedTxSession {
	slot := t.slot
	if slot == nil {
		return nil
	}
	slot.mu.Lock()
	if !slot.active || slot.generation != t.generation {
		slot.mu.Unlock()
		return nil
	}
	return &slot.workspace.session
}

func (t DistributedTx) finish() {
	slot := t.slot
	defer slot.mu.Unlock()
	if !slot.workspace.txn.Completed() {
		return
	}
	slot.active = false
	slot.recycleLocked()
}

// A raw Txn can outlive the caller's handle. Do not recycle its storage.
// A cursor instead has an explicit release callback which unpins the slot.
func (slot *distributedTxSlot) recycleLocked() {
	if slot.exposed || slot.cursors != 0 || !slot.workspace.txn.DetachCompleted() {
		return
	}
	s := &slot.workspace.session
	*s = DistributedTxSession{
		savepointNames: resetSavepointStack(s.savepointNames),
		cascades:       memlife.ResetSlice(s.cascades, 64),
	}
	// Never wrap a generation counter and revive an ancient handle.
	if slot.generation != ^uint64(0) {
		distributedTxSlots.Put(slot)
	}
}

func (t DistributedTx) Commit(ctx context.Context) (hlc.Timestamp, error) {
	s := t.lock()
	if s == nil {
		return hlc.Timestamp{}, distributedtxn.ErrTxnClosed
	}
	defer t.finish()
	return s.Commit(ctx)
}

func (t DistributedTx) Rollback(ctx context.Context) error {
	s := t.lock()
	if s == nil {
		return nil
	}
	defer t.finish()
	return s.Rollback(ctx)
}

// Txn exposes the underlying transaction and prevents recycling its storage.
// A completed handle returns nil.
func (t DistributedTx) Txn() *distributedtxn.InteractiveTxn {
	s := t.lock()
	if s == nil {
		return nil
	}
	defer t.slot.mu.Unlock()
	t.slot.exposed = true
	return s.Txn()
}
func (t DistributedTx) ReadOnly() bool { return t.readOnly }

func (t DistributedTx) SetLockTimeout(d time.Duration) {
	s := t.lock()
	if s == nil {
		return
	}
	defer t.slot.mu.Unlock()
	s.SetLockTimeout(d)
}

func (t DistributedTx) IsClean() bool {
	s := t.lock()
	if s == nil {
		return false
	}
	defer t.slot.mu.Unlock()
	return s.IsClean()
}

func (t DistributedTx) Expired(ctx context.Context) bool {
	s := t.lock()
	if s == nil {
		return false
	}
	defer t.slot.mu.Unlock()
	return s.Expired(ctx)
}

func (t DistributedTx) ReadCut() hlc.ReadCut {
	s := t.lock()
	if s == nil {
		return hlc.ReadCut{}
	}
	defer t.slot.mu.Unlock()
	return s.ReadCut()
}

func (t DistributedTx) Savepoint(ctx context.Context, name string) error {
	s := t.lock()
	if s == nil {
		return distributedtxn.ErrTxnClosed
	}
	defer t.slot.mu.Unlock()
	return s.Savepoint(ctx, name)
}

func (t DistributedTx) ReleaseSavepoint(ctx context.Context, name string) error {
	s := t.lock()
	if s == nil {
		return distributedtxn.ErrTxnClosed
	}
	defer t.slot.mu.Unlock()
	return s.ReleaseSavepoint(ctx, name)
}

func (t DistributedTx) RollbackTo(ctx context.Context, name string) error {
	s := t.lock()
	if s == nil {
		return distributedtxn.ErrTxnClosed
	}
	defer t.slot.mu.Unlock()
	return s.RollbackTo(ctx, name)
}

func (t DistributedTx) ExecSQL(ctx context.Context, text string, args []any) (driver.Result, error) {
	s := t.lock()
	if s == nil {
		return driver.Result{}, distributedtxn.ErrTxnClosed
	}
	defer t.slot.mu.Unlock()
	return s.ExecSQL(ctx, text, args)
}

func (t DistributedTx) ExecSQLWithReturning(ctx context.Context, text string, args []any) (driver.Result, [][]byte, error) {
	s := t.lock()
	if s == nil {
		return driver.Result{}, nil, distributedtxn.ErrTxnClosed
	}
	defer t.slot.mu.Unlock()
	return s.ExecSQLWithReturning(ctx, text, args)
}

func (t DistributedTx) ExecParsed(ctx context.Context, parsed *sqlast.Statement, text string, args []any) (driver.Result, error) {
	s := t.lock()
	if s == nil {
		return driver.Result{}, distributedtxn.ErrTxnClosed
	}
	defer t.slot.mu.Unlock()
	return s.ExecParsed(ctx, parsed, text, args)
}

func (t DistributedTx) QueryPrepared(ctx context.Context, compiled *query.Statement, tree *sqlast.SelectStmt, args []any, opts query.ExecOptions) (query.Cursor, func() error, error) {
	s := t.lock()
	if s == nil {
		return query.Cursor{}, nil, distributedtxn.ErrTxnClosed
	}
	defer t.slot.mu.Unlock()
	cursor, exec, stats, err := s.queryPreparedIntoExec(ctx, compiled, tree, args, opts)
	if err != nil {
		return query.Cursor{}, nil, err
	}
	return cursor, t.slot.pinCursor(exec, stats.pointLookup), nil
}

func (t DistributedTx) QueryPreparedLocked(ctx context.Context, compiled *query.Statement, tree *sqlast.SelectStmt, args []any, opts query.ExecOptions) (query.Cursor, func() error, error) {
	s := t.lock()
	if s == nil {
		return query.Cursor{}, nil, distributedtxn.ErrTxnClosed
	}
	defer t.slot.mu.Unlock()
	cursor, exec, _, err := s.queryPreparedLockedIntoExec(ctx, compiled, tree, args, opts)
	if err != nil {
		return query.Cursor{}, nil, err
	}
	return cursor, t.slot.pinCursor(exec, false), nil
}

func (t DistributedTx) ExplainAnalyzePrepared(ctx context.Context, compiled *query.Statement, tree *sqlast.SelectStmt, args []any, opts query.ExecOptions) (explainAnalyzeStats, query.ExecStats, bool, error) {
	s := t.lock()
	if s == nil {
		return explainAnalyzeStats{}, query.ExecStats{}, false, distributedtxn.ErrTxnClosed
	}
	defer t.slot.mu.Unlock()
	return s.ExplainAnalyzePrepared(ctx, compiled, tree, args, opts)
}

// The cursor owns its executor until release. Clear the captured pointer
// exactly once, including if release races terminal cleanup or is repeated
// after the slot is checked out by a different transaction.
func (slot *distributedTxSlot) pinCursor(exec *query.Exec, point bool) func() error {
	slot.cursors++
	return func() error {
		slot.mu.Lock()
		defer slot.mu.Unlock()
		if exec == nil {
			return nil
		}
		releaseDistributedRead(exec, point)
		exec = nil
		slot.cursors--
		if !slot.active {
			slot.recycleLocked()
		}
		return nil
	}
}
