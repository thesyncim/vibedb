package gateway

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
)

func statementContextTestAuthority() serviceauthz.Authority {
	return serviceauthz.Authority{
		Node:       rafttransport.NodeID{1, 2, 3, 4},
		Generation: 1,
	}
}

// canceledContexts records every context observed with a closed Done channel
// and checks that each stays canceled: Err non-nil and Done the same closed
// channel for the rest of its life.
type canceledContexts struct {
	t    *testing.T
	seen []canceledContext
}

type canceledContext struct {
	name string
	ctx  context.Context
	done <-chan struct{}
}

func (r *canceledContexts) observe(name string, ctx context.Context) {
	r.t.Helper()
	done := ctx.Done()
	select {
	case <-done:
	default:
		r.t.Fatalf("%s: Done() is not closed", name)
	}
	if ctx.Err() == nil {
		r.t.Fatalf("%s: Done() closed but Err() is nil", name)
	}
	r.seen = append(r.seen, canceledContext{name: name, ctx: ctx, done: done})
}

func (r *canceledContexts) verify(step string) {
	r.t.Helper()
	for _, c := range r.seen {
		if err := c.ctx.Err(); err == nil {
			r.t.Fatalf("after %s: %s went from canceled back to live (Err() is nil)", step, c.name)
		}
		if got := c.ctx.Done(); got != c.done {
			r.t.Fatalf("after %s: %s replaced its closed Done() channel", step, c.name)
		}
		select {
		case <-c.done:
		default:
			r.t.Fatalf("after %s: %s Done() channel is open again", step, c.name)
		}
	}
}

func requireLive(t *testing.T, name string, ctx context.Context) {
	t.Helper()
	if err := ctx.Err(); err != nil {
		t.Fatalf("%s: Err() = %v, want live", name, err)
	}
	select {
	case <-ctx.Done():
		t.Fatalf("%s: Done() is closed, want live", name)
	default:
	}
}

func TestStatementContextInnerTimeoutCancelsOnlyTheAttempt(t *testing.T) {
	sc := &statementContext{}
	defer func() { sc.close() }()
	var flag query.CancelFlag
	seen := &canceledContexts{t: t}

	ctx, err := sc.arm(context.Background(), statementContextTestAuthority(), &flag)
	if err != nil {
		t.Fatalf("arm: %v", err)
	}
	outer, outerCancel := tightenTimeout(ctx, 5*time.Second)
	defer outerCancel()

	// An inner attempt deadline expires: only the attempt is canceled.
	inner, innerCancel := tightenTimeout(outer, time.Millisecond)
	select {
	case <-inner.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("inner attempt deadline did not fire")
	}
	if inner.Err() != context.DeadlineExceeded {
		t.Fatalf("inner.Err() = %v, want DeadlineExceeded", inner.Err())
	}
	seen.observe("expired inner attempt", inner)
	requireLive(t, "statement context while the inner attempt is expired", ctx)
	requireLive(t, "outer attempt while the inner attempt is expired", outer)
	innerCancel()
	seen.verify("popping the expired inner attempt")
	requireLive(t, "statement context after inner-only timeout", ctx)
	requireLive(t, "outer attempt after inner-only timeout", outer)

	// The failover attempt proceeds on a live context.
	retry, retryCancel := tightenTimeout(outer, time.Second)
	requireLive(t, "failover attempt", retry)
	retryCancel()
	seen.verify("the failover attempt")
	requireLive(t, "outer attempt after the failover attempt", outer)
}

func TestStatementContextRetiresCanceledStatement(t *testing.T) {
	sc := &statementContext{}
	defer func() { sc.close() }()
	var flag query.CancelFlag
	auth := statementContextTestAuthority()
	seen := &canceledContexts{t: t}

	ctx, err := sc.arm(context.Background(), auth, &flag)
	if err != nil {
		t.Fatalf("arm: %v", err)
	}
	outer, outerCancel := tightenTimeout(ctx, 5*time.Second)

	// The statement is canceled: every live context in its tree closes.
	sc.cancel(context.Canceled)
	seen.observe("canceled statement context", ctx)
	seen.observe("outer attempt of canceled statement", outer)
	outerCancel()
	seen.verify("popping the outer attempt")

	// The session ends the canceled statement and arms the next one.
	sc = sc.disarm()
	seen.verify("disarming the canceled statement")
	next, err := sc.arm(context.Background(), auth, &flag)
	if err != nil {
		t.Fatalf("re-arm: %v", err)
	}
	seen.verify("re-arming the session")
	requireLive(t, "next statement context", next)
	nextAttempt, nextAttemptCancel := tightenTimeout(next, time.Second)
	requireLive(t, "next statement attempt", nextAttempt)
	nextAttemptCancel()
	sc = sc.disarm()
	seen.verify("the next statement")
}

func TestStatementContextStaleParentCallbackLeavesNextStatementLive(t *testing.T) {
	sc := &statementContext{}
	defer func() { sc.close() }()
	var flag query.CancelFlag
	auth := statementContextTestAuthority()

	first, firstCancel := context.WithCancel(context.Background())
	defer firstCancel()
	if _, err := sc.arm(first, auth, &flag); err != nil {
		t.Fatalf("arm: %v", err)
	}
	sc = sc.disarm()

	// The next statement runs under a live parent; the watch callback
	// registered for the first parent fires late.
	ctx, err := sc.arm(context.Background(), auth, &flag)
	if err != nil {
		t.Fatalf("re-arm: %v", err)
	}
	sc.cancelFromParent()
	requireLive(t, "statement context after a stale parent callback", ctx)
	sc = sc.disarm()
}

// wrappedStatementContext hides the statement context's concrete type so
// context.WithCancel cannot find a known cancel context and must watch it
// from a goroutine that reads Err() after Done() closes.
type wrappedStatementContext struct {
	context.Context
}

func TestStatementContextDerivedWatcherAcrossInnerTimeouts(t *testing.T) {
	const (
		sessions   = 4
		statements = 200
	)
	auth := statementContextTestAuthority()
	var wg sync.WaitGroup
	wg.Add(sessions)
	for range sessions {
		go func() {
			defer wg.Done()
			sc := &statementContext{}
			defer func() { sc.close() }()
			var flag query.CancelFlag
			for i := range statements {
				ctx, err := sc.arm(context.Background(), auth, &flag)
				if err != nil {
					t.Errorf("arm: %v", err)
					return
				}
				outer, outerCancel := tightenTimeout(ctx, 5*time.Second)
				inner, innerCancel := tightenTimeout(outer, 20*time.Microsecond)
				child, childCancel := context.WithCancel(wrappedStatementContext{inner})
				<-inner.Done()
				innerCancel()
				select {
				case <-child.Done():
				case <-time.After(5 * time.Second):
					t.Errorf("derived context did not observe the inner timeout")
				}
				if child.Err() == nil {
					t.Errorf("derived context Done() closed with nil Err()")
				}
				childCancel()
				if err := outer.Err(); err != nil {
					t.Errorf("outer attempt canceled by an inner-only timeout: %v", err)
				}
				if i%10 == 0 {
					stmtChild, stmtChildCancel := context.WithCancel(wrappedStatementContext{ctx})
					sc.cancel(context.Canceled)
					<-stmtChild.Done()
					stmtChildCancel()
				}
				outerCancel()
				sc = sc.disarm()
			}
		}()
	}
	wg.Wait()
}

func TestStatementContextAbortWithInheritedDeadline(t *testing.T) {
	sc := &statementContext{}
	defer sc.close()
	ctx, err := sc.arm(context.Background(), statementContextTestAuthority(), nil)
	if err != nil {
		t.Fatal(err)
	}
	outer, stop := tightenTimeout(ctx, time.Minute)
	defer stop()
	want, _ := outer.Deadline()
	child, release := attemptTimeoutContext(outer, time.Hour, true)
	a, ok := child.(*statementAttemptContext)
	if !ok || child == outer || a.timer != nil {
		t.Fatal("expected reusable child without another timer")
	}
	if got, ok := child.Deadline(); !ok || !got.Equal(want) {
		t.Fatalf("deadline %v want %v", got, want)
	}
	a.abort(errLeaderSuperseded)
	release()
	requireLive(t, "parent after leader change", outer)
	retry, finish := attemptTimeoutContext(outer, time.Hour, true)
	defer finish()
	requireLive(t, "retry", retry)
	outer.(*statementAttemptContext).abort(context.Canceled)
	if retry.Err() != context.Canceled || child.Err() != errLeaderSuperseded {
		t.Fatalf("retry %v, previous %v", retry.Err(), child.Err())
	}
}

func BenchmarkStatementInheritedAttempt(b *testing.B) {
	sc := &statementContext{}
	defer sc.close()
	ctx, err := sc.arm(context.Background(), statementContextTestAuthority(), nil)
	if err != nil {
		b.Fatal(err)
	}
	outer, stop := tightenTimeout(ctx, time.Minute)
	defer stop()
	_, release := attemptTimeoutContext(outer, time.Hour, true)
	release()
	b.ReportAllocs()
	for b.Loop() {
		_, release := attemptTimeoutContext(outer, time.Hour, true)
		release()
	}
}
