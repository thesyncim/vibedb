package pgwire

import (
	"strings"
	"testing"
	"time"
)

// A role's statement rate is one bucket shared by all its sessions on the
// server; a statement over it is refused with 53400 before it runs, other
// roles are unaffected, and RESET lifts it.
func TestRoleStatementRate(t *testing.T) {
	srv := newTestServer(t, Options{})
	a := dial(t, srv)
	a.startup(map[string]string{"user": "alice", "database": "app"})
	b := dial(t, srv)
	b.startup(map[string]string{"user": "alice", "database": "app"})
	other := dial(t, srv)
	other.startup(map[string]string{"user": "carol", "database": "app"})

	requireWireOK(t, a.query(`SET vibedb.max_statements_per_second = 4`))
	requireWireOK(t, b.query(`SET vibedb.max_statements_per_second = 4`))
	admitted, start := 0, time.Now()
	var refused map[byte]string
	for i := 0; i < 20 && refused == nil; i++ {
		c := a
		if i%2 == 1 {
			c = b
		}
		msgs := c.query(`SELECT 1`)
		for _, m := range msgs {
			if m.tag == msgErrorResponse {
				refused = errorFields(m.body)
			}
		}
		if refused == nil {
			admitted++
		}
	}
	if refused == nil || refused['C'] != "53400" {
		t.Fatalf("never refused: %v", refused)
	}
	if !strings.Contains(refused['M'], "vibedb.max_statements_per_second (4)") {
		t.Fatalf("message = %q", refused['M'])
	}
	// Both sessions drew on one bucket: a burst of four plus four a second.
	if limit := 4 + int(4*time.Since(start).Seconds()); admitted > limit {
		t.Fatalf("admitted %d statements across the role's sessions, want at most %d", admitted, limit)
	}
	for i := 0; i < 10; i++ {
		requireWireOK(t, other.query(`SELECT 1`))
	}
	// The refusal holds until the bucket refills: one statement every 250 ms.
	time.Sleep(300 * time.Millisecond)
	requireWireOK(t, a.query(`RESET vibedb.max_statements_per_second`))
	time.Sleep(300 * time.Millisecond)
	requireWireOK(t, b.query(`RESET vibedb.max_statements_per_second`))
	for i := 0; i < 10; i++ {
		requireWireOK(t, a.query(`SELECT 1`))
	}
	srv.mu.Lock()
	n := len(srv.roleRates)
	srv.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d role buckets retained after every session cleared its rate", n)
	}
}

// Protocol bytes beyond the byte rate become debt the next statement waits
// out: it is refused with 53400.
func TestRoleByteRate(t *testing.T) {
	c := connect(t)
	requireWireOK(t, c.query(`SET vibedb.max_bytes_per_second = 1000`))
	requireWireOK(t, c.query(`SELECT '`+strings.Repeat("x", 800)+`'`))
	e := expectError(t, c.query(`SELECT 1`), "53400")
	if !strings.Contains(e['M'], "vibedb.max_bytes_per_second") {
		t.Fatalf("message = %q", e['M'])
	}
	// About 1.7 KB moved at 1 KB/s with a one-second burst: the debt is
	// worked off within a second.
	time.Sleep(time.Second)
	requireWireOK(t, c.query(`RESET vibedb.max_bytes_per_second`))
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
