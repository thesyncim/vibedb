package gateway

import (
	"context"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
)

var noopCancel context.CancelFunc = func() {}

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
	mu             sync.Mutex
	active         bool
	shared         int32
	canceled       bool
	err            error
	deadline       time.Time
	hasDeadline    bool
	savedDeadlines [4]savedStatementDeadline
	savedDepth     int
	done           chan struct{}
	timer          *time.Timer
	onTimeoutFn    func()
	popDeadlineFn  func()
	cancelParentFn func()
	stopParent     func() bool

	parent        context.Context
	watchedParent context.Context
	authCtx       context.Context
	authAuthority serviceauthz.Authority
	hasAttempt    bool
	attempt       replicatedSQLAttempt

	// Reusable per-session RPC and SQL response decode workspace. Only used
	// when active && shared == 0 (single-shard sequential execution).
	rpcReq       shardservice.ReplicatedRequest
	rpcResp      shardservice.ReplicatedResponse
	rpcPayload   []byte
	rpcEncodeBuf []byte
	rpcReply     shardservice.ReplicatedReply
	sqlDecode    shardservice.ResponseDecodeWorkspace
	argsBuf      []any
	numArgsBuf   []query.Number
	strArgsBuf   []string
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
		c.authCtx = ac
		c.authAuthority = authority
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
	c.shared = 0
	c.canceled = false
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
		if c.watchedParent != parent {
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
	c.shared = 0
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
		c.err = nil
	}
	c.hasDeadline = false
	c.deadline = time.Time{}
	c.parent = nil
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
		c.cancelLocked(err)
	}
	c.mu.Unlock()
}

func (c *statementContext) cancelFromParent() {
	c.mu.Lock()
	if c.active && c.parent != nil {
		c.cancelLocked(context.Cause(c.parent))
	}
	c.mu.Unlock()
}

func (c *statementContext) onTimeout() {
	c.mu.Lock()
	if c.active && !c.canceled && c.hasDeadline && !time.Now().Before(c.deadline) {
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
	if !c.active || c.shared > 0 || c.savedDepth >= len(c.savedDeadlines) {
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
		if c.timer == nil {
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
	if c.timer != nil {
		if !c.active || c.canceled || !c.hasDeadline {
			c.timer.Stop()
		} else if rem := time.Until(c.deadline); rem > 0 {
			c.timer.Reset(rem)
		} else {
			c.timer.Stop()
			c.cancelLocked(context.DeadlineExceeded)
		}
	}
	c.mu.Unlock()
}

func (c *statementContext) setAttempt(snap *Snapshot, skipObservations bool) *replicatedSQLAttempt {
	c.attempt = replicatedSQLAttempt{snapshot: snap, skipObservations: skipObservations}
	c.hasAttempt = true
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
	if key == (replicatedSQLSnapshotKey{}) && c.hasAttempt {
		return &c.attempt
	}
	if c.authCtx != nil {
		if v := c.authCtx.Value(key); v != nil {
			return v
		}
	}
	if c.parent != nil {
		return c.parent.Value(key)
	}
	return nil
}
