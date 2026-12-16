package pgwire

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type delayFirstExecBackend struct {
	Backend
	delayed   atomic.Bool
	delayFor  time.Duration
	substring string
}

func (b *delayFirstExecBackend) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	sess, err := b.Backend.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &delayFirstExecSession{BackendSession: sess, parent: b}, nil
}

type delayFirstExecSession struct {
	BackendSession
	parent *delayFirstExecBackend
}

func (s *delayFirstExecSession) DirectAutocommit() bool { return true }

func (s *delayFirstExecSession) Prepare(ctx context.Context, text string) (BackendStatement, error) {
	st, err := s.BackendSession.Prepare(ctx, text)
	if err != nil {
		return nil, err
	}
	return &delayFirstExecStmt{BackendStatement: st, text: text, parent: s.parent}, nil
}

type delayFirstExecStmt struct {
	BackendStatement
	text   string
	parent *delayFirstExecBackend
}

func (st *delayFirstExecStmt) Exec(ctx context.Context, args []any) (sqldriver.Result, error) {
	if (st.parent.substring == "" || strings.Contains(st.text, st.parent.substring)) &&
		st.parent.delayed.CompareAndSwap(false, true) {
		select {
		case <-time.After(st.parent.delayFor):
		case <-ctx.Done():
			return sqldriver.Result{}, ctx.Err()
		}
	}
	return st.BackendStatement.Exec(ctx, args)
}

func TestDirectPipelinePreservesDependentWriteOrder(t *testing.T) {
	base := atomicTestBackend{embeddedBackend{database: testDatabase(t, "items", nil)}}
	backend := &delayFirstExecBackend{
		Backend:   base,
		delayFor:  40 * time.Millisecond,
		substring: "INSERT",
	}
	srv, err := NewServerWithBackend(backend, Options{Auth: Trust(), Database: "pipeorder"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "pipeorder"})
	requireWireOK(t, c.query(`CREATE TABLE pipe_items (id BIGINT PRIMARY KEY, note TEXT)`))

	// Pipeline INSERT -> UPDATE -> UPDATE on the same key with the INSERT
	// deliberately delayed; without conflict-aware draining the UPDATEs would
	// race ahead of the INSERT and miss the row or overwrite in reverse order.
	c.send(msgParse, parseMsg("ins", `INSERT INTO pipe_items (id, note) VALUES ($1, $2)`, oidInt8, oidText))
	c.send(msgBind, bindMsg("", "ins", nil, [][]byte{[]byte("1"), []byte("v1")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)

	c.send(msgParse, parseMsg("upd", `UPDATE pipe_items SET note = $1 WHERE id = $2`, oidText, oidInt8))
	c.send(msgBind, bindMsg("", "upd", nil, [][]byte{[]byte("v2"), []byte("1")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)

	c.send(msgBind, bindMsg("", "upd", nil, [][]byte{[]byte("v3"), []byte("1")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)

	for range 3 {
		requireWireOK(t, c.until(msgReadyForQuery))
	}

	rows := rowsOf(t, c.query(`SELECT note FROM pipe_items WHERE id = 1`))
	if len(rows) != 1 || string(rows[0][0]) != `"v3"` {
		t.Fatalf("after dependent pipeline INSERT->UPDATE->UPDATE: rows=%v, want [[\"v3\"]]", rows)
	}
}

func TestDirectPipelineHonorsStatementTimeout(t *testing.T) {
	base := atomicTestBackend{embeddedBackend{database: testDatabase(t, "items", nil)}}
	backend := &delayFirstExecBackend{
		Backend:   base,
		delayFor:  2 * time.Second,
		substring: "INSERT",
	}
	srv, err := NewServerWithBackend(backend, Options{Auth: Trust(), Database: "pipetimeout"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "bob", "database": "pipetimeout"})
	requireWireOK(t, c.query(`SET statement_timeout = '40ms'`))

	c.send(msgParse, parseMsg("slow_ins", `INSERT INTO items ("_pgwire_key", id) VALUES ($1, $2)`, oidText, oidInt8))
	c.send(msgBind, bindMsg("", "slow_ins", nil, [][]byte{[]byte("k1"), []byte("1")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)

	start := time.Now()
	msgs := c.until(msgReadyForQuery)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("pipelined statement_timeout took %v, expected prompt cancellation", elapsed)
	}
	var gotCode string
	for _, m := range msgs {
		if m.tag == msgErrorResponse {
			gotCode = errorFields(m.body)['C']
		}
	}
	if gotCode != sqlstateQueryCanceled {
		t.Fatalf("pipelined statement_timeout SQLSTATE = %q, want %q", gotCode, sqlstateQueryCanceled)
	}
}
