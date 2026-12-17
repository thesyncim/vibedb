package pgwire

import (
	"encoding/binary"
	"net"
	"strings"
	"sync/atomic"
	"testing"
)

func TestPgStatActivityVirtualTable(t *testing.T) {
	s := newTestServer(t, Options{})

	c1 := dial(t, s)
	c1.startup(map[string]string{"user": "alice", "database": "appdb", "application_name": "worker-1"})
	if got := commandTagOf(t, c1.query(`BEGIN`)); got != "BEGIN" {
		t.Fatalf("c1 BEGIN: %q", got)
	}

	c2 := dial(t, s)
	c2.startup(map[string]string{"user": "admin", "database": "appdb", "application_name": "inspector"})

	// Query all active sessions via pg_stat_activity.
	rows := rowsOf(t, c2.query(`SELECT pid, datname, usename, application_name, state, query FROM pg_stat_activity ORDER BY application_name`))
	if len(rows) != 2 {
		t.Fatalf("pg_stat_activity row count = %d, want 2 (rows=%v)", len(rows), rows)
	}
	// inspector (c2) is actively executing the SELECT.
	if string(rows[0][3]) != "inspector" || string(rows[0][2]) != "admin" || string(rows[0][4]) != "active" {
		t.Fatalf("inspector row = %q", rows[0])
	}
	if !strings.Contains(string(rows[0][5]), "pg_stat_activity") {
		t.Fatalf("inspector query = %q, want pg_stat_activity", rows[0][5])
	}
	// worker-1 (c1) is idle in transaction.
	if string(rows[1][3]) != "worker-1" || string(rows[1][2]) != "alice" || string(rows[1][4]) != "idle in transaction" {
		t.Fatalf("worker-1 row = %q", rows[1])
	}

	// Filtering with WHERE state = 'idle in transaction' returns only worker-1.
	filtered := rowsOf(t, c2.query(`SELECT application_name FROM pg_catalog.pg_stat_activity WHERE state = 'idle in transaction'`))
	if len(filtered) != 1 || string(filtered[0][0]) != "worker-1" {
		t.Fatalf("filtered pg_stat_activity = %v, want [[worker-1]]", filtered)
	}
}

// readyForQueryHoldConn is the server end of a test connection that, once
// armed, parks the session goroutine after every write ending with a
// ReadyForQuery until the test releases it. A net.Pipe write returns only once
// the peer has consumed it, so by the time the session is parked the client
// holds the acknowledgement and nothing the session would do after sending it
// has happened. That turns "the state a client observes after the
// acknowledgement" from a scheduling accident into a deterministic question.
type readyForQueryHoldConn struct {
	net.Conn
	armed   atomic.Bool
	release chan struct{}
	stop    chan struct{}
}

func (c *readyForQueryHoldConn) Write(p []byte) (int, error) {
	// Snapshot armed before Write: net.Pipe delivers ReadyForQuery to the peer
	// before Write returns, so checking armed afterwards can observe a later
	// armed.Store(true) from the test goroutine and park startup's write.
	hold := c.armed.Load() && endsWithReadyForQuery(p)
	n, err := c.Conn.Write(p)
	if err == nil && hold {
		select {
		case <-c.release:
		case <-c.stop:
		}
	}
	return n, err
}

func endsWithReadyForQuery(p []byte) bool {
	const size = 6 // tag, int32 length 5, transaction status
	if len(p) < size {
		return false
	}
	m := p[len(p)-size:]
	return m[0] == msgReadyForQuery && binary.BigEndian.Uint32(m[1:5]) == 5
}

// TestPgStatActivityStateIsCurrentWhenReadyForQueryArrives pins that every
// activity transition a command makes is published before its ReadyForQuery
// is written: a client acting on the acknowledgement, here by reading
// pg_stat_activity from another session, never sees the state the command was
// leaving. Each step parks the session right after the ReadyForQuery write, so
// nothing it does afterwards can mask a late update.
func TestPgStatActivityStateIsCurrentWhenReadyForQueryArrives(t *testing.T) {
	srv := newTestServer(t, Options{})

	clientEnd, serverEnd := net.Pipe()
	held := &readyForQueryHoldConn{
		Conn:    serverEnd,
		release: make(chan struct{}),
		stop:    make(chan struct{}),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(held)
	}()
	worker := newTestClient(t, clientEnd)
	t.Cleanup(func() {
		close(held.stop)
		close(worker.outbox)
		_ = clientEnd.Close()
		<-done
	})
	worker.startup(map[string]string{"user": "alice", "database": "appdb", "application_name": "worker"})

	observer := dial(t, srv)
	observer.startup(map[string]string{"user": "admin", "database": "appdb", "application_name": "observer"})
	stateOf := func() string {
		t.Helper()
		rows := rowsOf(t, observer.query(`SELECT state FROM pg_stat_activity WHERE application_name = 'worker'`))
		if len(rows) != 1 {
			t.Fatalf("worker rows = %v, want one", rows)
		}
		return string(rows[0][0])
	}

	held.armed.Store(true)
	steps := []struct {
		name string
		run  func()
		want string
	}{
		{"simple BEGIN", func() { worker.query(`BEGIN`) }, "idle in transaction"},
		{"simple failing statement", func() { worker.query(`SELECT * FROM no_such_table`) }, "idle in transaction (aborted)"},
		{"simple ROLLBACK", func() { worker.query(`ROLLBACK`) }, "idle"},
		{"simple autocommit SELECT", func() { worker.query(`SELECT 1`) }, "idle"},
		{"extended BEGIN", func() { extendedRunSync(worker, `BEGIN`) }, "idle in transaction"},
		{"extended failing statement", func() { extendedRunSync(worker, `SELECT * FROM no_such_table`) }, "idle in transaction (aborted)"},
		{"extended ROLLBACK", func() { extendedRunSync(worker, `ROLLBACK`) }, "idle"},
		{"extended autocommit SELECT", func() { extendedRunSync(worker, `SELECT 1`) }, "idle"},
	}
	for _, step := range steps {
		step.run()
		got := stateOf()
		held.release <- struct{}{}
		if got != step.want {
			t.Errorf("%s: pg_stat_activity state after ReadyForQuery = %q, want %q", step.name, got, step.want)
		}
	}
}

// extendedRunSync sends Parse/Bind/Execute/Sync for one unnamed statement and
// reads through ReadyForQuery.
func extendedRunSync(c *testClient, sql string) []backendMessage {
	c.t.Helper()
	c.send(msgParse, parseMsg("", sql))
	c.send(msgBind, bindMsg("", "", nil, nil, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	return c.until(msgReadyForQuery)
}

func TestSchemaJobsAcrossConnections(t *testing.T) {
	server := newTestServer(t, Options{})
	worker := dial(t, server)
	worker.startup(map[string]string{"user": "alice", "database": "appdb"})
	commandTagOf(t, worker.query("CREATE TABLE scores (id INTEGER PRIMARY KEY)"))
	for _, user := range []string{"alice", "bob"} {
		inspector := dial(t, server)
		inspector.startup(map[string]string{"user": user, "database": "appdb"})
		rows := rowsOf(t, inspector.query("SELECT id, table_name, state FROM vibedb_jobs"))
		if user == "bob" {
			if len(rows) != 0 {
				t.Fatal("cross-user job visibility")
			}
			continue
		}
		if len(rows) != 1 || string(rows[0][1]) != "scores" || string(rows[0][2]) != "succeeded" {
			t.Fatalf("jobs=%s", rows)
		}
		got := rowsOf(t, inspector.query("SELECT vibedb_cancel_job("+string(rows[0][0])+")"))
		if len(got) != 1 || string(got[0][0]) != "f" {
			t.Fatalf("cancel completed=%s", got)
		}
	}
}

func TestPreparedSchemaJobsRefreshOnBind(t *testing.T) {
	server := newTestServer(t, Options{})
	worker, inspector := dial(t, server), dial(t, server)
	for _, c := range []*testClient{worker, inspector} {
		c.startup(map[string]string{"user": "alice", "database": "appdb"})
	}
	inspector.send(msgParse, parseMsg("poll", "SELECT state FROM vibedb_jobs WHERE table_name = 'scores'"))
	poll := func() []decodedRow {
		inspector.send(msgBind, bindMsg("", "poll", nil, nil, nil))
		inspector.send(msgExecute, executeMsg("", 0))
		inspector.send(msgSync, nil)
		return rowsOf(t, inspector.until(msgReadyForQuery))
	}
	if got := poll(); len(got) != 0 {
		t.Fatal(got)
	}
	commandTagOf(t, worker.query("CREATE TABLE scores (id INTEGER PRIMARY KEY)"))
	if got := poll(); len(got) != 1 || string(got[0][0]) != "succeeded" {
		t.Fatal(got)
	}
}
