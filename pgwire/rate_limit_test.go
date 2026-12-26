package pgwire

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/settings"
)

// rateBackend models roles: every session is a non-superuser, and roles
// alice and bea carry rate defaults as ALTER ROLE ... SET would store them.
type rateBackend struct{ Backend }

func (b rateBackend) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	sess, err := b.Backend.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &rateSession{BackendSession: sess, user: id.User}, nil
}

type rateSession struct {
	BackendSession
	user string
}

func (s *rateSession) IsSuperuser() bool { return s.user == "root" }

func (s *rateSession) SessionDefaults(context.Context) ([]settings.Applied, error) {
	switch s.user {
	case "alice", "root":
		return []settings.Applied{{Name: settings.MaxStatementsPerSecond, Value: "4", Source: settings.SourceUser}}, nil
	case "bea":
		return []settings.Applied{{Name: settings.MaxBytesPerSecond, Value: "2000", Source: settings.SourceUser}}, nil
	}
	return nil, nil
}

func newRateServer(t *testing.T) *Server {
	t.Helper()
	srv, err := NewServerWithBackend(rateBackend{Backend: embeddedBackend{database: testDatabase(t, "items", nil)}},
		Options{Auth: Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return srv
}

func firstError(msgs []backendMessage) map[byte]string {
	for _, m := range msgs {
		if m.tag == msgErrorResponse {
			return errorFields(m.body)
		}
	}
	return nil
}

// A role's statement rate is one bucket shared by all its sessions on the
// server; a statement over it is refused with 53400 before it runs, on the
// simple and the extended protocol. Other roles and superusers are not
// throttled, and the role cannot lift its own rate.
func TestRoleStatementRate(t *testing.T) {
	srv := newRateServer(t)
	a := dial(t, srv)
	a.startup(map[string]string{"user": "alice", "database": "app"})
	b := dial(t, srv)
	b.startup(map[string]string{"user": "alice", "database": "app"})

	admitted, start := 0, time.Now()
	var refused map[byte]string
	for i := 0; i < 20 && refused == nil; i++ {
		c := a
		if i%2 == 1 {
			c = b
		}
		if refused = firstError(c.query(`SELECT 1`)); refused == nil {
			admitted++
		}
	}
	if refused == nil || refused['C'] != "53400" ||
		!strings.Contains(refused['M'], "vibedb.max_statements_per_second (4)") {
		t.Fatalf("refusal = %v", refused)
	}
	if limit := 4 + int(4*time.Since(start).Seconds()); admitted > limit {
		t.Fatalf("admitted %d statements across the role's sessions, want at most %d", admitted, limit)
	}
	// Extended protocol: Execute is refused the same way.
	a.send(msgParse, parseMsg("", "SELECT 1"))
	a.send(msgBind, bindMsg("", "", nil, nil, nil))
	a.send(msgExecute, executeMsg("", 0))
	a.send(msgSync, nil)
	if e := firstError(a.until(msgReadyForQuery)); e == nil || e['C'] != "53400" {
		t.Fatalf("extended refusal = %v", e)
	}
	time.Sleep(300 * time.Millisecond)
	expectError(t, a.query(`SET vibedb.max_statements_per_second = 0`), "42501")

	for _, user := range []string{"carol", "root"} {
		c := dial(t, srv)
		c.startup(map[string]string{"user": user, "database": "app"})
		for i := 0; i < 10; i++ {
			requireWireOK(t, c.query(`SELECT 1`))
		}
	}
	// Buckets live only while a session of the role is open.
	_ = a.conn.Close()
	_ = b.conn.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		srv.mu.Lock()
		n := srv.roleRates.Len()
		srv.mu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d role buckets retained after the role's sessions closed", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Protocol bytes beyond the byte rate become debt the next statement waits
// out: it is refused with 53400 until the bucket refills.
func TestRoleByteRate(t *testing.T) {
	c := dial(t, newRateServer(t))
	c.startup(map[string]string{"user": "bea", "database": "app"})
	requireWireOK(t, c.query(`SELECT '`+strings.Repeat("x", 1400)+`'`))
	e := expectError(t, c.query(`SELECT 1`), "53400")
	if !strings.Contains(e['M'], "vibedb.max_bytes_per_second") {
		t.Fatalf("message = %q", e['M'])
	}
	time.Sleep(1500 * time.Millisecond)
	requireWireOK(t, c.query(`SELECT 1`))
}

func TestStatementAdmissionUnsetDoesNotAllocate(t *testing.T) {
	s := &session{}
	if n := testing.AllocsPerRun(1000, func() {
		if s.rate != nil {
			_ = s.admitStatement()
		}
	}); n != 0 {
		t.Fatalf("unset admission allocates %v", n)
	}
}
