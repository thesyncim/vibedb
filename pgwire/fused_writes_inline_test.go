//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strings"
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

func TestSimpleMultiInsertAndShapedInsertInlineEndToEnd(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	s, conn := newFusedTestSession(t, srv, true)

	qFrame := func(q string) []byte {
		return appendPGMsg(nil, msgQuery, append([]byte(q), 0))
	}
	execSimple := func(q string) []byte {
		t.Helper()
		return bytes.Clone(runSessionBytes(t, s, conn, qFrame(q)))
	}
	execInline := func(q string) (handled bool, out []byte) {
		t.Helper()
		var sink bytes.Buffer
		conn.out = &sink
		msg := qFrame(q)
		used, ok, alive := s.tryFusedWritesInline(msg)
		conn.out = nil
		if !alive {
			t.Fatalf("tryFusedWritesInline(%q) killed session", q)
		}
		if ok && used != len(msg) {
			t.Fatalf("tryFusedWritesInline(%q) consumed %d of %d bytes", q, used, len(msg))
		}
		return ok, sink.Bytes()
	}

	if out := execSimple(`CREATE TABLE docs (id BIGINT PRIMARY KEY, tenant BIGINT NOT NULL, title TEXT NOT NULL, meta JSONB, tsv TSVECTOR)`); bytes.Contains(out, []byte("SERROR")) {
		t.Fatalf("CREATE TABLE docs: %q", out)
	}
	if out := execSimple(`CREATE INDEX docs_tsv_gin ON docs USING gin (tsv)`); bytes.Contains(out, []byte("SERROR")) {
		t.Fatalf("CREATE INDEX docs_tsv_gin: %q", out)
	}
	if out := execSimple(`CREATE TABLE shaped_ins (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, note TEXT NOT NULL)`); bytes.Contains(out, []byte("SERROR")) {
		t.Fatalf("CREATE TABLE shaped_ins: %q", out)
	}

	buildMulti := func(start, count int) string {
		var b strings.Builder
		b.WriteString("INSERT INTO docs (id, tenant, title, meta, tsv) VALUES ")
		for i := range count {
			if i > 0 {
				b.WriteByte(',')
			}
			id := start + i
			fmt.Fprintf(&b, "(%d, %d, 'doc-%d', '{\"n\":%d}'::jsonb, to_tsvector('english', 'raft consensus %d'))", id, id%4, id, id, id)
		}
		return b.String()
	}

	// Real TryExecSimpleMultiInsert via tryFusedWritesInline (4 rows and 12 rows).
	for _, tc := range []struct {
		start, count int
		wantTag      string
	}{
		{1, 4, "INSERT 0 4"},
		{10, 12, "INSERT 0 12"},
	} {
		ok, out := execInline(buildMulti(tc.start, tc.count))
		if !ok {
			t.Fatalf("expected inline multi-insert (%s) to be handled", tc.wantTag)
		}
		if !bytes.Contains(out, []byte(tc.wantTag)) || !bytes.HasSuffix(out, fusedReadyIdle[:]) {
			t.Fatalf("inline multi-insert reply = %q, want tag %q + ReadyForQuery(I)", out, tc.wantTag)
		}
	}

	// Real TryExecSimpleMultiInsert via simpleQuery (11 rows).
	if out := execSimple(buildMulti(30, 11)); !bytes.Contains(out, []byte("INSERT 0 11")) {
		t.Fatalf("simpleQuery multi-insert reply = %q, want INSERT 0 11", out)
	}

	// Real TryExecSimpleInsert via tryFusedWritesInline + duplicate-key recovery.
	if ok, out := execInline(`INSERT INTO shaped_ins (id, val, note) VALUES (1, 10, 'one')`); !ok || !bytes.Contains(out, []byte("INSERT 0 1")) {
		t.Fatalf("inline single insert = (ok=%v, out=%q)", ok, out)
	}
	if ok, out := execInline(`INSERT INTO shaped_ins (id, val, note) VALUES (1, 20, 'dup')`); !ok || !bytes.Contains(out, []byte("C23505")) {
		t.Fatalf("inline dup insert = (ok=%v, out=%q), want SQLSTATE 23505", ok, out)
	}

	// Warm a positional (column-list-free) INSERT shape that TryExecSimpleInsert declines,
	// then confirm tryFusedWritesInline handles the 3rd invocation directly via execShapedWrite.
	for _, id := range []int{2, 3} {
		q := fmt.Sprintf(`INSERT INTO shaped_ins VALUES (%d, %d, 'pos-%d')`, id, id*10, id)
		if out := execSimple(q); !bytes.Contains(out, []byte("INSERT 0 1")) {
			t.Fatalf("warm shaped insert %d = %q", id, out)
		}
	}
	if ok, out := execInline(`INSERT INTO shaped_ins VALUES (4, 40, 'pos-4')`); !ok || !bytes.Contains(out, []byte("INSERT 0 1")) {
		t.Fatalf("inline shaped positional insert = (ok=%v, out=%q), want handled + INSERT 0 1", ok, out)
	}

	// Warm an ON CONFLICT DO NOTHING shape, then confirm tryFusedWritesInline handles it directly.
	for _, id := range []int{5, 6} {
		q := fmt.Sprintf(`INSERT INTO shaped_ins (id, val, note) VALUES (%d, %d, 'oc-%d') ON CONFLICT DO NOTHING`, id, id*10, id)
		if out := execSimple(q); bytes.Contains(out, []byte("SERROR")) {
			t.Fatalf("warm ON CONFLICT insert %d = %q", id, out)
		}
	}
	if ok, out := execInline(`INSERT INTO shaped_ins (id, val, note) VALUES (1, 99, 'conflict') ON CONFLICT DO NOTHING`); !ok || !bytes.Contains(out, []byte("INSERT 0 0")) {
		t.Fatalf("inline ON CONFLICT insert = (ok=%v, out=%q), want handled + INSERT 0 0", ok, out)
	}

	// Verify exact stored row counts across both tables.
	sqlSess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sqlSess.Close()
	for _, tc := range []struct {
		table string
		want  int64
	}{
		{"docs", 27},
		{"shaped_ins", 6},
	} {
		rows, err := sqlSess.Query(context.Background(), "SELECT COUNT(*) FROM "+tc.table)
		if err != nil {
			t.Fatal(err)
		}
		if !rows.Next() {
			rows.Close()
			t.Fatalf("missing COUNT(*) for %s", tc.table)
		}
		got, ok := rows.Cell(0).Int64()
		rows.Close()
		if !ok || got != tc.want {
			t.Fatalf("COUNT(*) FROM %s = (%d, %v), want %d", tc.table, got, ok, tc.want)
		}
	}
}
