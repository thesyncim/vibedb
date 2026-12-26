//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestSimpleInsertInlineConcurrentAndErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inline_ins.db")
	db, err := sqldriver.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	srv, err := NewServer(db, Options{
		Auth:                Trust(),
		Database:            "test",
		DefaultTypedResults: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	dial := func() *testClient {
		t.Helper()
		conn, derr := net.Dial("tcp", ln.Addr().String())
		if derr != nil {
			t.Fatal(derr)
		}
		tc := newTestClient(t, conn)
		tc.startup(map[string]string{"user": "postgres", "database": "test"})
		return tc
	}
	c0 := dial()
	defer c0.conn.Close()

	for _, ddl := range []string{
		`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL, tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', body)) STORED)`,
		`CREATE INDEX items_grp_idx ON items (grp)`,
		`CREATE INDEX items_tsv_gin ON items USING gin (tsv)`,
	} {
		msgs := c0.query(ddl)
		if fields := firstError(msgs); fields != nil {
			t.Fatalf("DDL %q failed: %v", ddl, fields)
		}
	}

	// First insert moves connection to sticky worker; subsequent inserts hit trySimpleInsertInline.
	for i := 1; i <= 3; i++ {
		q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'consensus raft')", i, i, i*10)
		msgs := c0.query(q)
		if fields := firstError(msgs); fields != nil {
			t.Fatalf("insert %d failed: %v", i, fields)
		}
	}
	// Duplicate PK must return SQLSTATE 23505 and leave session usable.
	dupMsgs := c0.query("INSERT INTO items (id, grp, val, body) VALUES (1, 1, 1, 'dup')")
	dupFields := firstError(dupMsgs)
	if dupFields == nil || dupFields['C'] != "23505" {
		t.Fatalf("dup insert error = %v, want SQLSTATE 23505", dupFields)
	}
	// Verify session remains healthy after inline error.
	if fields := firstError(c0.query("INSERT INTO items (id, grp, val, body) VALUES (4, 1, 40, 'after dup')")); fields != nil {
		t.Fatalf("post-dup insert failed: %v", fields)
	}

	// Concurrent 8-connection simple INSERTs exercising trySimpleInsertInline + directWriteCombiner.
	const conns = 8
	const per = 15
	clients := make([]*testClient, conns)
	clients[0] = c0
	for i := 1; i < conns; i++ {
		clients[i] = dial()
		defer clients[i].conn.Close()
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := range conns {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			for i := range per {
				id := 100 + w*per + i
				q := fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'inline concurrent raft')", id, (id%4)+1, id)
				msgs := clients[w].query(q)
				if fields := firstError(msgs); fields != nil {
					t.Errorf("w=%d i=%d err: %v", w, i, fields)
					return
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()

	// Verify exact row count using SQL session.
	s, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rows, err := s.Query(context.Background(), "SELECT COUNT(*) FROM items")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("missing COUNT(*)")
	}
	got, ok := rows.Cell(0).Int64()
	want := int64(4 + conns*per)
	if !ok || got != want {
		t.Fatalf("COUNT(*) = (%d, %v), want %d", got, ok, want)
	}
}
