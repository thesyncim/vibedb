package pgwire

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

type tempFileBackend struct {
	Backend
	last *atomic.Int64
}

func (b tempFileBackend) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	sess, err := b.Backend.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &tempFileSession{BackendSession: sess, last: b.last}, nil
}

type tempFileSession struct {
	BackendSession
	last *atomic.Int64
}

func (s *tempFileSession) SetTempFileLimit(bytes int64) error {
	s.last.Store(bytes)
	return s.BackendSession.(BackendSessionTempFileLimit).SetTempFileLimit(bytes)
}

// temp_file_limit reaches the backend as bytes, -1 (unlimited) by default,
// and the spill quota error is PostgreSQL's 53400 naming the setting.
func TestTempFileLimitReachesBackend(t *testing.T) {
	var last atomic.Int64
	last.Store(-2)
	srv, err := NewServerWithBackend(
		tempFileBackend{Backend: embeddedBackend{database: testDatabase(t, "items", nil)}, last: &last},
		Options{Auth: Trust(), Database: "tf"},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "tf"})
	if got := last.Load(); got != -1 {
		t.Fatalf("session start temp file limit = %d, want -1 (unlimited)", got)
	}
	if rows := rowsOf(t, c.query(`SHOW temp_file_limit`)); len(rows) != 1 || string(rows[0][0]) != "-1" {
		t.Fatalf("SHOW temp_file_limit = %v", rows)
	}
	requireWireOK(t, c.query(`SET temp_file_limit = '2MB'`))
	if got := last.Load(); got != 2<<20 {
		t.Fatalf("after SET = %d, want %d", got, 2<<20)
	}
	requireWireOK(t, c.query(`RESET temp_file_limit`))
	if got := last.Load(); got != -1 {
		t.Fatalf("after RESET = %d, want -1", got)
	}

	e := asPGError(&query.SpillBudgetError{Bytes: 3 << 20, Limit: 2 << 20})
	if e.code != "53400" || e.message != "temporary file size exceeds temp_file_limit (2MB)" {
		t.Fatalf("spill quota maps to %s %q", e.code, e.message)
	}
}
