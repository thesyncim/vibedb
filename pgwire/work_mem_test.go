package pgwire

import (
	"context"
	"sync/atomic"
	"testing"
)

type recordingLimitBackend struct {
	Backend
	lastLimit *atomic.Int64
}

func (b recordingLimitBackend) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	sess, err := b.Backend.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &recordingLimitSession{BackendSession: sess, lastLimit: b.lastLimit}, nil
}

type recordingLimitSession struct {
	BackendSession
	lastLimit *atomic.Int64
}

func (s *recordingLimitSession) SetIntermediateLimit(bytes int64) error {
	s.lastLimit.Store(bytes)
	return s.BackendSession.SetIntermediateLimit(bytes)
}

func TestWorkMemUpdatesBackendIntermediateLimit(t *testing.T) {
	var lastLimit atomic.Int64
	base := embeddedBackend{database: testDatabase(t, "items", nil)}
	srv, err := NewServerWithBackend(
		recordingLimitBackend{Backend: base, lastLimit: &lastLimit},
		Options{Auth: Trust(), Database: "wm", MaxIntermediateBytes: 32 << 20},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "wm"})

	requireWireOK(t, c.query(`SET work_mem = '4MB'`))
	if got := lastLimit.Load(); got != 4<<20 {
		t.Fatalf("after SET work_mem='4MB', intermediate limit = %d, want %d", got, 4<<20)
	}

	// Attempting to raise work_mem above server MaxIntermediateBytes clamps to server ceiling.
	requireWireOK(t, c.query(`SET work_mem = '256MB'`))
	if got := lastLimit.Load(); got != 32<<20 {
		t.Fatalf("after SET work_mem='256MB', intermediate limit = %d, want clamped %d", got, 32<<20)
	}

	// Kilobyte suffix works per PostgreSQL work_mem syntax.
	requireWireOK(t, c.query(`SET work_mem = '512kB'`))
	if got := lastLimit.Load(); got != 512<<10 {
		t.Fatalf("after SET work_mem='512kB', intermediate limit = %d, want %d", got, 512<<10)
	}
}
