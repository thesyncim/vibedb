package pgwire

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func TestStatementTimeoutReuseZeroAlloc(t *testing.T) {
	s := &session{
		params: map[string]string{
			"statement_timeout": "5s",
		},
	}
	s.updateCachedParam("statement_timeout", "5s")
	s.bindCancellationCheck()
	// Warm the single per-session time.Timer once.
	s.beginCancelable()
	s.endCancelable()
	defer func() {
		if s.statementTimer != nil {
			s.statementTimer.Stop()
		}
	}()

	allocs := testing.AllocsPerRun(500, func() {
		s.beginCancelable()
		s.endCancelable()
	})
	if allocs != 0 {
		t.Fatalf("beginCancelable/endCancelable with statement_timeout allocs/op = %.1f, want 0", allocs)
	}
}

func TestStatementTimeoutStaleTimerDoesNotCancelDisabledStatement(t *testing.T) {
	s := &session{
		params: map[string]string{
			"statement_timeout": "10ms",
		},
	}
	s.updateCachedParam("statement_timeout", "10ms")
	s.bindCancellationCheck()

	// Statement 1 runs with a 10ms timeout and finishes cleanly.
	s.beginCancelable()
	s.endCancelable()
	defer func() {
		if s.statementTimer != nil {
			s.statementTimer.Stop()
		}
	}()

	// User disables statement_timeout, and Statement 2 begins after Statement 1's
	// old deadline has passed.
	s.updateCachedParam("statement_timeout", "0")
	time.Sleep(15 * time.Millisecond)
	s.beginCancelable()
	defer s.endCancelable()

	// Simulate a stale timer callback from Statement 1 arriving after lock.
	s.triggerStatementTimeout()

	if s.wasStatementTimeout() {
		t.Fatal("stale timer callback spuriously canceled statement with statement_timeout=0")
	}
	if s.queryCancel.Canceled() {
		t.Fatal("stale timer callback canceled queryCancel on statement with statement_timeout=0")
	}
}

func TestDrainDirectPendingErrorDrainsRemainingPooledWorkers(t *testing.T) {
	p1 := &directPooledSession{
		doneCh: make(chan struct{}, 1),
		resErr: errors.New("unclassified fatal backend error"),
	}
	p2 := &directPooledSession{
		doneCh: make(chan struct{}, 1),
	}
	p1.doneCh <- struct{}{}
	p2.doneCh <- struct{}{}

	s := &session{
		w:          newWriter(&bytes.Buffer{}, 4096),
		directPool: make(chan *directPooledSession, 2),
		directPending: []pendingDirectExec{
			{kind: pendingDirectExecResult, pooled: p1, text: "INSERT 1"},
			{kind: pendingDirectExecResult, pooled: p2, text: "INSERT 2"},
		},
	}
	_ = s.drainDirectPending()
	// Both pooled sessions MUST be returned to directPool (or still tracked in
	// directPending) so closeDirectPool does not leak worker goroutines.
	if got := len(s.directPool) + len(s.directPending); got != 2 {
		t.Fatalf("returned+pending pooled sessions = %d, want 2 (leaked %d workers)", got, 2-got)
	}
}
