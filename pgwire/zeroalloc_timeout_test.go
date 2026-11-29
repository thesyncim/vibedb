package pgwire

import (
	"testing"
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
