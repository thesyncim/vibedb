package gateway

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
)

var noopCancel context.CancelFunc = func() {}

// sameContext compares two context.Context values without panicking when
// either dynamic type is non-comparable (e.g. a struct containing a slice).
func sameContext(a, b context.Context) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta := reflect.TypeOf(a)
	tb := reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	return a == b
}

// enterSharedContext marks a statementContext as shared across concurrent
// goroutines so workers fall back to standard per-call contexts and pooled RPC
// workspaces instead of aliasing the session-owned scratch state.
func enterSharedContext(ctx context.Context) func() {
	sc, ok := ctx.(*statementContext)
	if !ok {
		return noopCancel
	}
	sc.shared.Add(1)
	return func() {
		sc.shared.Add(-1)
	}
}

type savedStatementDeadline struct {
	deadline    time.Time
	hasDeadline bool
}

// statementContext is a per-session reusable context.Context for sequential
// statement execution. It avoids per-statement context.WithCancel,
// context.WithTimeout, context.WithValue, and time.Timer allocations by
// reusing one done channel (when not canceled), one time.Timer, a cached
// serviceauthz value context, and an embedded replicatedSQLAttempt slot.
type statementContext struct {
	mu                      sync.Mutex
	active                  bool
	shared                  atomic.Int32
	rpcBusy                 atomic.Bool
	canceled                bool
	canceledByPushedTimeout bool
	err                     error
	deadline                time.Time
	hasDeadline             bool
	savedDeadlines          [4]savedStatementDeadline
	savedDepth              int
	done                    chan struct{}
	timer                   *time.Timer
	onTimeoutFn             func()
	popDeadlineFn           func()
	cancelParentFn          func()
	stopParent              func() bool

	parent        context.Context
	watchedParent context.Context
	authCtx       context.Context
	authAuthority serviceauthz.Authority
	hasAttempt    bool
	attempt       replicatedSQLAttempt

	// Reusable per-session RPC and SQL response decode workspace. Only used
	// when active && shared.Load() == 0 (single-shard sequential execution).
	rpcReq       shardservice.ReplicatedRequest
	rpcResp      shardservice.ReplicatedResponse
	rpcPayload   []byte
	rpcEncodeBuf []byte
	rpcReply     shardservice.ReplicatedReply
	sqlDecode    shardservice.ResponseDecodeWorkspace
	argsBuf      []any
	numArgsBuf   []query.Number
	strArgsBuf   []string
	bindScratch  planBindScratch
}

func (c *statementContext) isExclusive() bool {
	c.mu.Lock()
	ok := c.active && c.shared.Load() == 0
	c.mu.Unlock()
	return ok
}

func (c *statementContext) arm(
	parent context.Context,
	authority serviceauthz.Authority,
	cancelFlag *query.CancelFlag,
) (context.Context, error) {
	if parent == nil || !authority.Valid() {
		return nil, serviceauthz.ErrInvalidPolicy
	}
	if c.authCtx == nil || c.authAuthority != authority {
		ac, err := serviceauthz.WithAuthority(context.Background(), authority)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		c.authCtx = ac
		c.authAuthority = authority
		c.mu.Unlock()
	}
	if c.onTimeoutFn == nil {
		c.onTimeoutFn = c.onTimeout
		c.popDeadlineFn = c.popDeadline
		c.cancelParentFn = c.cancelFromParent
	}

	c.mu.Lock()
	if c.done == nil {
		c.done = make(chan struct{})
	}
	c.parent = parent
	c.active = true
	c.shared.Store(0)
	c.rpcBusy.Store(false)
	c.canceled = false
	c.canceledByPushedTimeout = false
	c.err = nil
	c.savedDepth = 0
	c.hasAttempt = false
	c.attempt = replicatedSQLAttempt{}
	if pd, ok := parent.Deadline(); ok {
		c.deadline = pd
		c.hasDeadline = true
	} else {
		c.deadline = time.Time{}
		c.hasDeadline = false
	}
	if pErr := parent.Err(); pErr != nil {
		c.cancelLocked(context.Cause(parent))
	} else if cancelFlag != nil && cancelFlag.Canceled() {
		c.cancelLocked(context.Canceled)
	}
	needWatch := !c.canceled && parent.Done() != nil
	c.mu.Unlock()

	if needWatch {
		if !sameContext(c.watchedParent, parent) {
			if c.stopParent != nil {
				c.stopParent()
			}
			c.watchedParent = parent
			c.stopParent = context.AfterFunc(parent, c.cancelParentFn)
		}
	} else if c.stopParent != nil && parent.Done() == nil {
		c.stopParent()
		c.stopParent = nil
		c.watchedParent = nil
	}
	return c, nil
}

func (c *statementContext) disarm() {
	c.mu.Lock()
	c.active = false
	c.shared.Store(0)
	c.rpcBusy.Store(false)
	c.savedDepth = 0
	c.hasAttempt = false
	c.attempt = replicatedSQLAttempt{}
	if c.timer != nil {
		c.timer.Stop()
	}
	if c.canceled {
		// Channel was closed; next arm() will allocate a fresh one.
		c.done = nil
		c.canceled = false
		c.canceledByPushedTimeout = false
		c.err = nil
	}
	c.hasDeadline = false
	c.deadline = time.Time{}
	c.parent = nil
	if cap(c.rpcPayload) > 64<<10 {
		c.rpcPayload = nil
	}
	if cap(c.rpcEncodeBuf) > 64<<10 {
		c.rpcEncodeBuf = nil
	}
	c.mu.Unlock()
}

func (c *statementContext) close() {
	c.disarm()
	if c.stopParent != nil {
		c.stopParent()
		c.stopParent = nil
		c.watchedParent = nil
	}
	c.mu.Lock()
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	c.mu.Unlock()
	c.rpcReq = shardservice.ReplicatedRequest{}
	c.rpcResp = shardservice.ReplicatedResponse{}
	c.rpcPayload = nil
	c.rpcEncodeBuf = nil
	c.rpcReply = shardservice.ReplicatedReply{}
	c.sqlDecode.Reset()
}

func (c *statementContext) cancel(err error) {
	if err == nil {
		err = context.Canceled
	}
	c.mu.Lock()
	if c.active {
		c.canceledByPushedTimeout = false
		c.cancelLocked(err)
	}
	c.mu.Unlock()
}

func (c *statementContext) cancelFromParent() {
	c.mu.Lock()
	if c.active && c.parent != nil {
		c.canceledByPushedTimeout = false
		c.cancelLocked(context.Cause(c.parent))
	}
	c.mu.Unlock()
}

func (c *statementContext) onTimeout() {
	c.mu.Lock()
	if c.active && !c.canceled && c.hasDeadline && !time.Now().Before(c.deadline) {
		if c.savedDepth > 0 {
			outer := c.savedDeadlines[0]
			if !outer.hasDeadline || time.Now().Before(outer.deadline) {
				c.canceledByPushedTimeout = true
			}
		}
		c.cancelLocked(context.DeadlineExceeded)
	}
	c.mu.Unlock()
}

func (c *statementContext) cancelLocked(err error) {
	if c.canceled {
		return
	}
	c.canceled = true
	c.err = err
	if c.done != nil {
		close(c.done)
	}
}

func (c *statementContext) pushDeadline(d time.Duration) (context.Context, context.CancelFunc) {
	c.mu.Lock()
	if !c.active || c.shared.Load() > 0 || c.savedDepth >= len(c.savedDeadlines) {
		c.mu.Unlock()
		return context.WithTimeout(c, d)
	}
	now := time.Now()
	target := now.Add(d)
	if c.hasDeadline && !c.deadline.After(target) {
		c.mu.Unlock()
		return c, noopCancel
	}
	c.savedDeadlines[c.savedDepth] = savedStatementDeadline{
		deadline:    c.deadline,
		hasDeadline: c.hasDeadline,
	}
	c.savedDepth++
	c.deadline = target
	c.hasDeadline = true
	if !c.canceled {
		if d <= 0 {
			if c.timer != nil {
				c.timer.Stop()
			}
			outer := c.savedDeadlines[0]
			if !outer.hasDeadline || now.Before(outer.deadline) {
				c.canceledByPushedTimeout = true
			}
			c.cancelLocked(context.DeadlineExceeded)
		} else if c.timer == nil {
			c.timer = time.AfterFunc(d, c.onTimeoutFn)
		} else {
			c.timer.Reset(d)
		}
	}
	c.mu.Unlock()
	return c, c.popDeadlineFn
}

func (c *statementContext) popDeadline() {
	c.mu.Lock()
	if c.savedDepth == 0 {
		c.mu.Unlock()
		return
	}
	c.savedDepth--
	prev := c.savedDeadlines[c.savedDepth]
	c.deadline = prev.deadline
	c.hasDeadline = prev.hasDeadline
	if c.canceled && c.canceledByPushedTimeout {
		parentAlive := c.parent == nil || c.parent.Err() == nil
		outerAlive := !c.hasDeadline || time.Now().Before(c.deadline)
		if c.active && parentAlive && outerAlive {
			// Only the inner attempt deadline expired; restore the outer
			// context so subsequent failover attempts can proceed.
			c.canceled = false
			c.canceledByPushedTimeout = false
			c.err = nil
			c.done = make(chan struct{})
		}
	}
	if c.timer != nil {
		if !c.active || c.canceled || !c.hasDeadline {
			c.timer.Stop()
		} else if rem := time.Until(c.deadline); rem > 0 {
			c.timer.Reset(rem)
		} else {
			c.timer.Stop()
			c.canceledByPushedTimeout = false
			c.cancelLocked(context.DeadlineExceeded)
		}
	}
	c.mu.Unlock()
}

func (c *statementContext) setAttempt(snap *Snapshot, skipObservations bool) *replicatedSQLAttempt {
	c.mu.Lock()
	c.attempt = replicatedSQLAttempt{snapshot: snap, skipObservations: skipObservations}
	c.hasAttempt = true
	c.mu.Unlock()
	return &c.attempt
}

func (c *statementContext) Deadline() (time.Time, bool) {
	c.mu.Lock()
	d, ok := c.deadline, c.hasDeadline
	c.mu.Unlock()
	return d, ok
}

func (c *statementContext) Done() <-chan struct{} {
	c.mu.Lock()
	ch := c.done
	c.mu.Unlock()
	return ch
}

func (c *statementContext) Err() error {
	c.mu.Lock()
	err := c.err
	c.mu.Unlock()
	return err
}

func (c *statementContext) Value(key any) any {
	c.mu.Lock()
	if key == (replicatedSQLSnapshotKey{}) && c.hasAttempt {
		c.mu.Unlock()
		return &c.attempt
	}
	authCtx := c.authCtx
	parent := c.parent
	c.mu.Unlock()
	if authCtx != nil {
		if v := authCtx.Value(key); v != nil {
			return v
		}
	}
	if parent != nil {
		return parent.Value(key)
	}
	return nil
}
