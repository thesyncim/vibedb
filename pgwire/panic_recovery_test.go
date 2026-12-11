package pgwire

import (
	"context"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type panicTestBackend struct {
	inner       Backend
	closedCount atomic.Int32
}

func (b *panicTestBackend) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	sess, err := b.inner.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &panicTestSession{BackendSession: sess, closedCount: &b.closedCount}, nil
}

type panicTestSession struct {
	BackendSession
	closedCount *atomic.Int32
}

func (s *panicTestSession) Prepare(ctx context.Context, queryText string) (BackendStatement, error) {
	if strings.Contains(queryText, "TRIGGER_PGWIRE_PANIC") {
		panic("injected backend prepare panic")
	}
	return s.BackendSession.Prepare(ctx, queryText)
}

func (s *panicTestSession) Close() error {
	s.closedCount.Add(1)
	return s.BackendSession.Close()
}

func TestServerRecoversSessionPanicAndContinuesServing(t *testing.T) {
	db := testDatabase(t, "items", nil)
	backend := &panicTestBackend{inner: embeddedBackend{database: db}}
	errCh := make(chan error, 4)

	srv, err := NewServerWithBackend(backend, Options{
		Auth:           Trust(),
		Database:       "panicdb",
		MaxConnections: 1, // Forces panic cleanup to release the slot before conn 2 can connect.
		OnError: func(err error) {
			errCh <- err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	// Connection 1 triggers a panic inside BackendSession.Prepare.
	c1 := dial(t, srv)
	c1.startup(map[string]string{"user": "alice", "database": "panicdb"})
	c1.send(msgQuery, append([]byte("SELECT * FROM items WHERE name = 'TRIGGER_PGWIRE_PANIC'"), 0))

	// Client should receive a best-effort FATAL XX000 ErrorResponse and then EOF.
	m := c1.recv()
	if m.tag != msgErrorResponse {
		t.Fatalf("expected FATAL ErrorResponse after panic, got %q", m.tag)
	}
	fs := errorFields(m.body)
	if fs['S'] != "FATAL" || fs['C'] != sqlstateInternalError {
		t.Fatalf("ErrorResponse = %s, want FATAL %s", formatError(m.body), sqlstateInternalError)
	}
	_ = c1.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var tail [1]byte
	if _, err := io.ReadFull(c1.br, tail[:]); err == nil {
		t.Fatal("expected EOF/closed connection after FATAL panic response")
	} else if err != io.EOF && !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected EOF/closed after FATAL, got %v", err)
	}

	// OnError must receive the recovered panic with stack trace after cleanup.
	select {
	case gotErr := <-errCh:
		msg := gotErr.Error()
		if !strings.Contains(msg, "injected backend prepare panic") {
			t.Fatalf("OnError = %q, want panic payload", msg)
		}
		if !strings.Contains(msg, "goroutine ") {
			t.Fatalf("OnError = %q, want stack trace", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for OnError panic report")
	}

	if backend.closedCount.Load() != 1 {
		t.Fatalf("panicking backend session Close count = %d, want 1", backend.closedCount.Load())
	}
	if st := srv.AdmissionState(); st.ActiveConnections != 0 || st.ActiveSessions != 0 {
		t.Fatalf("server leaked admission slots after panic: %+v", st)
	}

	// Connection 2 must be admitted (proving MaxConnections=1 slot was freed) and work normally.
	c2 := dial(t, srv)
	c2.startup(map[string]string{"user": "alice", "database": "panicdb"})
	rows := rowsOf(t, c2.query("SELECT 1"))
	if len(rows) != 1 || string(rows[0][0]) != "1" {
		t.Fatalf("follow-up query rows = %q, want [[1]]", rows)
	}
}
