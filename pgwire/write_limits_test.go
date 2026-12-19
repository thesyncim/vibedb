package pgwire

import (
	"context"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/settings"
)

type writeLimitCall struct{ keys, bytes int64 }

type writeLimitBackend struct {
	Backend
	mu    *sync.Mutex
	calls *[]writeLimitCall
}

func (b writeLimitBackend) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	sess, err := b.Backend.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &writeLimitSession{BackendSession: sess, b: b}, nil
}

type writeLimitSession struct {
	BackendSession
	b writeLimitBackend
}

func (s *writeLimitSession) IsSuperuser() bool { return true }

// SessionDefaults is the role default ALTER ROLE ... SET would store.
func (s *writeLimitSession) SessionDefaults(context.Context) ([]settings.Applied, error) {
	return []settings.Applied{{Name: settings.MaxTransactionWriteKeys, Value: "7", Source: settings.SourceUser}}, nil
}

func (s *writeLimitSession) SetTransactionWriteLimits(keys, bytes int64) error {
	s.b.mu.Lock()
	*s.b.calls = append(*s.b.calls, writeLimitCall{keys, bytes})
	s.b.mu.Unlock()
	return nil
}

// The backend sees every change of the effective write limits: the role
// default at startup, SET, SET LOCAL and its end, RESET (back to the role
// default, not the built-in 0) and DISCARD ALL.
func TestWriteLimitsReachBackend(t *testing.T) {
	var mu sync.Mutex
	var calls []writeLimitCall
	srv, err := NewServerWithBackend(
		writeLimitBackend{Backend: embeddedBackend{database: testDatabase(t, "items", nil)}, mu: &mu, calls: &calls},
		Options{Auth: Trust(), Database: "wl"},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	last := func() writeLimitCall {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if len(calls) == 0 {
			t.Fatal("the backend never received the write limits")
		}
		return calls[len(calls)-1]
	}

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "wl", settings.MaxTransactionWriteBytes: "1MB"})
	if got := last(); got != (writeLimitCall{7, 1 << 20}) {
		t.Fatalf("at startup = %+v, want the role default keys and the startup bytes", got)
	}
	requireWireOK(t, c.query(`SET vibedb.max_transaction_write_keys = 3`))
	if got := last(); got.keys != 3 {
		t.Fatalf("after SET = %+v", got)
	}
	requireWireOK(t, c.query(`RESET vibedb.max_transaction_write_keys`))
	if got := last(); got.keys != 7 {
		t.Fatalf("after RESET = %+v, want the role default 7", got)
	}
	requireWireOK(t, c.query(`BEGIN`))
	requireWireOK(t, c.query(`SET LOCAL vibedb.max_transaction_write_keys = 1`))
	if got := last(); got.keys != 1 {
		t.Fatalf("after SET LOCAL = %+v", got)
	}
	requireWireOK(t, c.query(`ROLLBACK`))
	if got := last(); got.keys != 7 {
		t.Fatalf("after ROLLBACK = %+v, want 7", got)
	}
	requireWireOK(t, c.query(`SET vibedb.max_transaction_write_bytes = 0`))
	requireWireOK(t, c.query(`SET vibedb.max_transaction_write_keys = 2`))
	requireWireOK(t, c.query(`DISCARD ALL`))
	if got := last(); got != (writeLimitCall{7, 1 << 20}) {
		t.Fatalf("after DISCARD ALL = %+v, want the session-start values", got)
	}
}
