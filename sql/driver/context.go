package driver

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/query"
)

// contextLockPoll bounds cancellation latency when a catalog lock is
// contended. The uncontended and non-cancellable paths never create a timer.
const contextLockPoll = 100 * time.Microsecond

// backgroundContext keeps the non-cancellable context interface boxed once.
// Passing context.Background() from a database/sql fallback method otherwise
// makes the interface box escape on every call, even when the branch using it
// (for example JOIN materialization) is not taken.
var backgroundContext = context.Background()

// cooperativeContext composes context cancellation with the typed runtime's
// allocation-free CancelFlag. pgwire installs one flag for the session and
// executes prepared DDL with context.Background; without this adapter, query
// scans observe CancelRequest but catalog-lock waits and durable DDL build loops
// do not. Done deliberately remains the base context's channel. The lock
// helpers below recognize this wrapper and poll the atomic flag at the same
// bounded interval used for a contended context lock, while durable build code
// that calls Err directly sees query.ErrCanceled immediately.
type cooperativeContext struct {
	context.Context
	flag *query.CancelFlag
}

func (c cooperativeContext) Err() error {
	if err := c.Context.Err(); err != nil {
		return err
	}
	if c.flag.Canceled() {
		return query.ErrCanceled
	}
	return nil
}

func withCooperativeCancellation(
	ctx context.Context,
	flag *query.CancelFlag,
) context.Context {
	if flag == nil {
		return ctx
	}
	return cooperativeContext{Context: ctx, flag: flag}
}

// A cooperative flag can interrupt a wait even when Done is nil.
// Match both the by-value wrapper and the connection-owned pointer directly.
// An interface assertion here can allocate a runtime assertion cache during
// an otherwise allocation-free sequence of background queries.
func contextCanCancel(ctx context.Context) bool {
	switch ctx.(type) {
	case cooperativeContext, *cooperativeContext:
		return true
	default:
		return ctx.Done() != nil
	}
}

func contextCancellationError(ctx context.Context) error {
	return ctx.Err()
}

// A single-consumer connection can borrow the request's Done channel
// directly. Only a separate, caller-owned cancellation flag needs a watcher
// to merge two independent signals. Join it before returning the connection.
type contextCancelScope struct {
	conn     *conn
	ctx      context.Context
	previous *query.CancelFlag
	local    query.CancelFlag
	flag     *query.CancelFlag
	stop     chan struct{}
	stopped  chan struct{}
}

func (c *conn) beginContextCancellation(
	ctx context.Context,
) (*contextCancelScope, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ctx.Done() == nil {
		return nil, nil
	}
	if c.exec.Options.Cancel.ObservesDone(ctx.Done()) {
		return nil, nil
	}
	if c.exec.Options.Cancel == nil {
		scope := &c.requestCancel
		scope.conn, scope.ctx = c, ctx
		scope.local.BindDone(ctx.Done())
		scope.flag = &scope.local
		c.exec.Options.Cancel = scope.flag
		return scope, nil
	}
	scope := &contextCancelScope{
		conn: c, ctx: ctx, previous: c.exec.Options.Cancel,
		stop: make(chan struct{}), stopped: make(chan struct{}),
	}
	scope.flag = scope.previous
	go func() {
		defer close(scope.stopped)
		select {
		case <-ctx.Done():
			scope.flag.Cancel()
		case <-scope.stop:
		}
	}()
	return scope, nil
}

func (s *contextCancelScope) finish(err error) error {
	if s == nil {
		return err
	}
	if s.stop != nil {
		close(s.stop)
		<-s.stopped
	}
	s.conn.exec.Options.Cancel = s.previous
	contextErr := s.ctx.Err()
	if s.previous == nil {
		s.local.BindDone(nil)
		s.local.Reset()
		s.ctx, s.conn, s.flag = nil, nil, nil
	}
	if contextErr != nil && s.previous != nil {
		// The installed flag belongs to the typed caller, but this operation's
		// context armed it. Execution has joined every worker, so it is now safe
		// to clear only that operation-local cancellation before reuse.
		s.previous.Reset()
	}
	if errors.Is(err, query.ErrCanceled) && contextErr != nil {
		return contextErr
	}
	return err
}

// mutexLockContext is the cancellable acquisition used by the connector
// ownership lock. Connector.Close can hold that lock while it performs the
// database's terminal durability fences, so Connect must not turn a canceled
// context into an unbounded wait behind that work.
//
// As with the catalog RWMutex helpers below, a context without a Done channel
// takes the ordinary Lock path. That keeps the database/sql background hot path
// allocation-free.
func mutexLockContext(ctx context.Context, mu *sync.Mutex) error {
	if !contextCanCancel(ctx) {
		mu.Lock()
		return nil
	}
	if err := contextCancellationError(ctx); err != nil {
		return err
	}
	if mu.TryLock() {
		if err := contextCancellationError(ctx); err != nil {
			mu.Unlock()
			return err
		}
		return nil
	}

	timer := time.NewTimer(contextLockPoll)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return contextCancellationError(ctx)
		case <-timer.C:
			if err := contextCancellationError(ctx); err != nil {
				return err
			}
			if mu.TryLock() {
				if err := contextCancellationError(ctx); err != nil {
					mu.Unlock()
					return err
				}
				return nil
			}
			timer.Reset(contextLockPoll)
		}
	}
}

type tryLocker interface {
	sync.Locker
	TryLock() bool
}

type tryRLocker interface {
	RLock()
	RUnlock()
	TryRLock() bool
}

// lockContext acquires mu for writing while the acquisition remains
// cancellable. A context without a Done channel takes the ordinary Lock path,
// which is the zero-allocation database/sql hot path.
func lockContext(ctx context.Context, mu tryLocker) error {
	if !contextCanCancel(ctx) {
		mu.Lock()
		return nil
	}
	if err := contextCancellationError(ctx); err != nil {
		return err
	}
	if mu.TryLock() {
		if err := contextCancellationError(ctx); err != nil {
			mu.Unlock()
			return err
		}
		return nil
	}

	timer := time.NewTimer(contextLockPoll)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return contextCancellationError(ctx)
		case <-timer.C:
			if err := contextCancellationError(ctx); err != nil {
				return err
			}
			if mu.TryLock() {
				if err := contextCancellationError(ctx); err != nil {
					mu.Unlock()
					return err
				}
				return nil
			}
			timer.Reset(contextLockPoll)
		}
	}
}

// rlockContext is the read-lock counterpart to lockContext.
func rlockContext(ctx context.Context, mu tryRLocker) error {
	if !contextCanCancel(ctx) {
		mu.RLock()
		return nil
	}
	if err := contextCancellationError(ctx); err != nil {
		return err
	}
	if mu.TryRLock() {
		if err := contextCancellationError(ctx); err != nil {
			mu.RUnlock()
			return err
		}
		return nil
	}

	timer := time.NewTimer(contextLockPoll)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return contextCancellationError(ctx)
		case <-timer.C:
			if err := contextCancellationError(ctx); err != nil {
				return err
			}
			if mu.TryRLock() {
				if err := contextCancellationError(ctx); err != nil {
					mu.RUnlock()
					return err
				}
				return nil
			}
			timer.Reset(contextLockPoll)
		}
	}
}

// contextCheckpoint is placed immediately before a durable publication.
//
// Once a publication has begun it must run to its storage outcome; returning
// early would let the caller observe context cancellation while the write
// continued in the background. That outcome may explicitly be
// durable.ErrCommitOutcomeUnknown after a namespace fence failure.
// Cancellation therefore controls all work up to this point of no return.
func contextCheckpoint(ctx context.Context) error {
	done := ctx.Done()
	if done == nil {
		return contextCancellationError(ctx)
	}
	select {
	case <-done:
		return contextCancellationError(ctx)
	default:
		return contextCancellationError(ctx)
	}
}
