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

// statementContextOf returns the statement context that owns ctx when ctx is
// a statement context or one of its pushed attempt contexts.
func statementContextOf(ctx context.Context) (*statementContext, bool) {
	switch c := ctx.(type) {
	case *statementContext:
		return c, true
	case *statementAttemptContext:
		return c.stmt, true
	}
	return nil, false
}

// EnterShared and LeaveShared implement distributedtxn.SharedContext.
func (c *statementContext) EnterShared() { c.shared.Add(1) }
func (c *statementContext) LeaveShared() { c.shared.Add(-1) }

func (a *statementAttemptContext) EnterShared() { a.stmt.EnterShared() }
func (a *statementAttemptContext) LeaveShared() { a.stmt.LeaveShared() }

// enterSharedContext marks a statementContext as shared across concurrent
// goroutines so workers fall back to standard per-call contexts and pooled RPC
// workspaces instead of aliasing the session-owned scratch state.
func enterSharedContext(ctx context.Context) func() {
	sc, ok := statementContextOf(ctx)
	if !ok {
		return noopCancel
	}
	sc.EnterShared()
	return sc.LeaveShared
}

// statementWorkspace is the per-session RPC, SQL response decode, argument,
// and bind scratch. It is used only while its statement context is exclusive
// (active && shared.Load() == 0) and moves to the session's next statement
// context when a canceled one is retired.
type statementWorkspace struct {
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

// maxStatementAttempts bounds the nesting of pooled attempt contexts; deeper
// pushes fall back to context.WithTimeout.
const maxStatementAttempts = 4

// statementContext is a per-session reusable context.Context for sequential
// statement execution. It avoids per-statement context.WithCancel,
// context.WithTimeout, context.WithValue, and time.Timer allocations by
// reusing one done channel, pooled attempt contexts with their timers, a
// cached serviceauthz value context, and an embedded replicatedSQLAttempt
// slot.
//
// Like every context.Context, once Done() has closed the object stays
// canceled: Err() never returns to nil and Done() keeps returning the same
// closed channel. A canceled statement context is therefore never armed
// again; disarm retires it and hands the session a fresh object. A statement
// context that ends without being canceled is reused as is.
//
// Deadlines tighter than the statement's are pushed as attempt contexts
// (statementAttemptContext), children of the statement whose cancellation
// is independent: an attempt deadline cancels that attempt and the attempts
// nested in it, never the statement or an enclosing attempt.
type statementContext struct {
	mu          sync.Mutex
	active      bool
	shared      atomic.Int32
	rpcBusy     atomic.Bool
	canceled    bool
	err         error
	deadline    time.Time
	hasDeadline bool
	done        chan struct{}

	cancelParentFn func()
	stopParent     func() bool

	parent        context.Context
	watchedParent context.Context
	authCtx       context.Context
	authAuthority serviceauthz.Authority
	hasAttempt    bool
	attempt       replicatedSQLAttempt
	// sequences is the session's sequence provider, so every expression the
	// statement evaluates (SELECT lists, INSERT VALUES, defaults, MERGE)
	// draws from the same sequences and sees the same currval.
	sequences query.SequenceProvider
	kept      *keptInsertRows

	// attempts[:depth] are the pushed attempt contexts, innermost last. A
	// slot holds a never-canceled attempt for reuse; a canceled attempt is
	// dropped from its slot when popped.
	attempts [maxStatementAttempts]*statementAttemptContext
	depth    int

	ws *statementWorkspace

	// clock is the statement's SQL clock (sqlClockFrom). The session sets it
	// before arm and nothing changes it while the statement runs.
	clock query.Clock
}

// statementAttemptContext is a pushed attempt deadline under a
// statementContext. Its state is guarded by the statement's mutex. Like the
// statement context, an attempt context that was canceled stays canceled and
// is never pushed again.
type statementAttemptContext struct {
	stmt        *statementContext
	level       int
	done        chan struct{}
	onTimeoutFn func()
	popFn       func()

	pushed   bool
	canceled bool
	err      error
	deadline time.Time
	timer    *time.Timer
}

func (c *statementContext) isExclusive() bool {
	c.mu.Lock()
	ok := c.active && c.shared.Load() == 0
	c.mu.Unlock()
	return ok
}

// arm starts a statement on c. c must not have been canceled: disarm retires
// a canceled statement context and returns the one to arm next.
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
	if c.cancelParentFn == nil {
		c.cancelParentFn = c.cancelFromParent
	}

	c.mu.Lock()
	if c.done == nil {
		c.done = make(chan struct{})
	}
	if c.ws == nil {
		c.ws = &statementWorkspace{}
	}
	c.parent = parent
	c.active = true
	c.shared.Store(0)
	c.rpcBusy.Store(false)
	c.depth = 0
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

// disarm ends the statement and returns the statement context the session
// arms next: c itself when it was not canceled, otherwise a fresh object
// that takes over c's workspace and cached authority context.
func (c *statementContext) disarm() *statementContext {
	c.mu.Lock()
	// Attempts still pushed when the statement ends are over with it.
	for level := c.depth - 1; level >= 0; level-- {
		c.attempts[level].cancelLocked(context.Canceled)
		c.releaseAttemptLocked(level)
	}
	c.depth = 0
	rpcBusy := c.rpcBusy.Load()
	c.active = false
	c.shared.Store(0)
	c.rpcBusy.Store(false)
	c.hasAttempt = false
	c.attempt = replicatedSQLAttempt{}
	c.hasDeadline = false
	c.deadline = time.Time{}
	c.parent = nil
	if ws := c.ws; ws != nil {
		if cap(ws.rpcPayload) > 64<<10 {
			ws.rpcPayload = nil
		}
		if cap(ws.rpcEncodeBuf) > 64<<10 {
			ws.rpcEncodeBuf = nil
		}
	}
	canceled := c.canceled
	c.mu.Unlock()
	if !canceled {
		return c
	}
	return c.retire(rpcBusy)
}

// retire detaches the canceled, disarmed c from its parent watch and attempt
// timers and returns its successor. The successor takes the workspace unless
// an RPC was still using it.
func (c *statementContext) retire(rpcBusy bool) *statementContext {
	if c.stopParent != nil {
		c.stopParent()
		c.stopParent = nil
		c.watchedParent = nil
	}
	c.mu.Lock()
	next := &statementContext{
		authCtx:       c.authCtx,
		authAuthority: c.authAuthority,
	}
	if !rpcBusy {
		next.ws = c.ws
	}
	for level, a := range c.attempts {
		if a != nil && a.timer != nil {
			a.timer.Stop()
		}
		c.attempts[level] = nil
	}
	c.mu.Unlock()
	return next
}

func (c *statementContext) close() {
	c.disarm()
	if c.stopParent != nil {
		c.stopParent()
		c.stopParent = nil
		c.watchedParent = nil
	}
	c.mu.Lock()
	for level, a := range c.attempts {
		if a != nil && a.timer != nil {
			a.timer.Stop()
		}
		c.attempts[level] = nil
	}
	c.ws = nil
	c.mu.Unlock()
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

// cancelFromParent runs from the parent watch. The watch may fire late, after
// the statement it was registered for ended and the next one armed under a
// different parent, so it cancels only when the current parent is canceled.
func (c *statementContext) cancelFromParent() {
	c.mu.Lock()
	if c.active && c.parent != nil && c.parent.Err() != nil {
		c.cancelLocked(context.Cause(c.parent))
	}
	c.mu.Unlock()
}

// cancelLocked cancels the statement and every pushed attempt. It is
// idempotent and irreversible, and a canceled statement always reports a
// non-nil Err.
func (c *statementContext) cancelLocked(err error) {
	if c.canceled {
		return
	}
	if err == nil {
		err = context.Canceled
	}
	c.canceled = true
	c.err = err
	if c.done != nil {
		close(c.done)
	}
	c.cancelAttemptsLocked(0, err)
}

// cancelAttemptsLocked cancels the pushed attempts at level and deeper.
func (c *statementContext) cancelAttemptsLocked(level int, err error) {
	for i := level; i < c.depth; i++ {
		c.attempts[i].cancelLocked(err)
	}
}

// releaseAttemptLocked unpushes the attempt at level. A canceled attempt
// leaves its slot so it is never pushed again.
func (c *statementContext) releaseAttemptLocked(level int) {
	a := c.attempts[level]
	a.pushed = false
	if a.timer != nil {
		a.timer.Stop()
	}
	if a.canceled {
		c.attempts[level] = nil
	}
}

// pushAttempt returns a context expiring after d under parent, which is the
// statement itself (parent == nil) or one of its pushed attempts. The result
// is a pooled attempt context when parent is the innermost pushed context of
// an exclusive statement, and a standard context.WithTimeout otherwise.
func (c *statementContext) pushAttempt(parent *statementAttemptContext, d time.Duration, independent bool) (context.Context, context.CancelFunc) {
	var parentCtx context.Context = c
	level := 0
	if parent != nil {
		parentCtx = parent
		level = parent.level + 1
	}
	c.mu.Lock()
	var (
		parentCanceled    bool
		parentDeadline    time.Time
		parentHasDeadline bool
	)
	if parent == nil {
		parentCanceled = c.canceled
		parentDeadline, parentHasDeadline = c.deadline, c.hasDeadline
	} else {
		parentCanceled = parent.canceled
		parentDeadline, parentHasDeadline = parent.deadline, true
	}
	if parentCanceled {
		c.mu.Unlock()
		return parentCtx, noopCancel
	}
	now := time.Now()
	target := now.Add(d)
	inherit := parentHasDeadline && !parentDeadline.After(target)
	if inherit && !independent {
		c.mu.Unlock()
		return parentCtx, noopCancel
	}
	if d <= 0 || !c.active || c.shared.Load() > 0 || level != c.depth || level >= len(c.attempts) ||
		(parent != nil && (!parent.pushed || c.attempts[parent.level] != parent)) {
		c.mu.Unlock()
		return context.WithTimeout(parentCtx, d)
	}
	a := c.attempts[level]
	if a == nil {
		a = newStatementAttemptContext(c, level)
		c.attempts[level] = a
	}
	a.pushed = true
	a.deadline = target
	c.depth = level + 1
	if inherit {
		// Parent cancellation already reaches every pushed child.
		a.deadline = parentDeadline
	} else if a.timer == nil {
		a.timer = time.AfterFunc(d, a.onTimeoutFn)
	} else {
		a.timer.Reset(d)
	}
	c.mu.Unlock()
	return a, a.popFn
}

func newStatementAttemptContext(stmt *statementContext, level int) *statementAttemptContext {
	a := &statementAttemptContext{
		stmt:  stmt,
		level: level,
		done:  make(chan struct{}),
	}
	a.onTimeoutFn = a.onTimeout
	a.popFn = a.pop
	return a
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
	if key == (query.ClockContextKey{}) {
		c.mu.Unlock()
		return &c.clock
	}
	if key == (keptInsertRowsKey{}) && c.kept != nil {
		kept := c.kept
		c.mu.Unlock()
		return kept
	}
	if key == (statementSequencesKey{}) && c.sequences != nil {
		sequences := c.sequences
		c.mu.Unlock()
		return sequences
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

// cancelLocked cancels the attempt. It is idempotent and irreversible.
func (a *statementAttemptContext) cancelLocked(err error) {
	if a.canceled {
		return
	}
	if err == nil {
		err = context.Canceled
	}
	a.canceled = true
	a.err = err
	close(a.done)
	if a.timer != nil {
		a.timer.Stop()
	}
}

// abort cancels a still-pushed attempt, and every attempt inside it, with
// err from any goroutine. A popped or already canceled attempt is left
// alone, so an abort can never reach a later reuse of the slot as long as
// the caller pops only after the aborting side has stopped.
func (a *statementAttemptContext) abort(err error) {
	c := a.stmt
	c.mu.Lock()
	if a.pushed && !a.canceled {
		c.cancelAttemptsLocked(a.level, err)
	}
	c.mu.Unlock()
}

// onTimeout runs from the attempt's timer. A stale fire after the attempt
// was popped, or re-pushed with a later deadline, is a no-op.
func (a *statementAttemptContext) onTimeout() {
	c := a.stmt
	c.mu.Lock()
	if a.pushed && !a.canceled && !time.Now().Before(a.deadline) {
		c.cancelAttemptsLocked(a.level, context.DeadlineExceeded)
	}
	c.mu.Unlock()
}

// pop is the attempt's CancelFunc. It unpushes the attempt without closing
// Done(), so a never-canceled attempt stays reusable, and cancels any attempt
// still pushed inside it. Calling it again before the attempt is pushed
// again is a no-op.
func (a *statementAttemptContext) pop() {
	c := a.stmt
	c.mu.Lock()
	if a.pushed {
		for level := c.depth - 1; level > a.level; level-- {
			c.attempts[level].cancelLocked(context.Canceled)
			c.releaseAttemptLocked(level)
		}
		c.releaseAttemptLocked(a.level)
		c.depth = a.level
	}
	c.mu.Unlock()
}

func (a *statementAttemptContext) Deadline() (time.Time, bool) {
	c := a.stmt
	c.mu.Lock()
	d := a.deadline
	c.mu.Unlock()
	return d, true
}

func (a *statementAttemptContext) Done() <-chan struct{} {
	return a.done
}

func (a *statementAttemptContext) Err() error {
	c := a.stmt
	c.mu.Lock()
	err := a.err
	c.mu.Unlock()
	return err
}

func (a *statementAttemptContext) Value(key any) any {
	return a.stmt.Value(key)
}
