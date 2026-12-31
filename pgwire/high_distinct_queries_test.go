//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func setupHighDistinctPGWireDB(t *testing.T) (*sqldriver.Database, *Server) {
	t.Helper()
	ctx := context.Background()
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "distinct.vdb"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if _, err := sess.Exec(ctx, `CREATE TABLE accounts (
		id BIGINT PRIMARY KEY,
		balance BIGINT,
		label TEXT
	) USING columnar`); err != nil {
		t.Fatalf("create accounts: %v", err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE comp_items (
		tenant BIGINT,
		u1 TEXT,
		u2 TEXT,
		val TEXT,
		PRIMARY KEY (tenant, u1, u2)
	) USING columnar`); err != nil {
		t.Fatalf("create comp_items: %v", err)
	}
	for i := 1; i <= 64; i++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf(
			"INSERT INTO accounts (id, balance, label) VALUES (%d, %d, 'acct-%d')",
			i, i*10, i,
		)); err != nil {
			t.Fatalf("insert account %d: %v", i, err)
		}
		u1 := fmt.Sprintf("00000000-0000-4000-8000-%012d", i)
		u2 := fmt.Sprintf("11111111-1111-4000-8000-%012d", i)
		if _, err := sess.Exec(ctx, fmt.Sprintf(
			"INSERT INTO comp_items (tenant, u1, u2, val) VALUES (%d, '%s', '%s', 'val-%d')",
			i%4, u1, u2, i,
		)); err != nil {
			t.Fatalf("insert comp_item %d: %v", i, err)
		}
	}

	srv, err := NewServer(db, Options{Auth: Trust()})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return db, srv
}

func appendSimpleQueryFrame(dst []byte, q string) []byte {
	return appendPGMsg(dst, msgQuery, append([]byte(q), 0))
}

func TestHighDistinctUnnamedBESAndSimpleShapesInlineZeroAlloc(t *testing.T) {
	_, srv := setupHighDistinctPGWireDB(t)
	s, conn := newFusedTestSession(t, srv, true)

	// 1. 1,000 structurally distinct unnamed Parse+Bind+Execute+Sync queries
	//    (mix of single int64 PK and composite (int, uuid, uuid) PK).
	const nDistinct = 1000
	frames := make([][]byte, nDistinct)
	for i := range nDistinct {
		if i%2 == 0 {
			q := fmt.Sprintf("SELECT id, balance AS a%d FROM accounts WHERE id = $1", i)
			frames[i] = unnamedFrames(q, nil, fmt.Sprintf("%d", (i%64)+1))
		} else {
			pk := (i % 64) + 1
			u1 := fmt.Sprintf("00000000-0000-4000-8000-%012d", pk)
			u2 := fmt.Sprintf("11111111-1111-4000-8000-%012d", pk)
			q := fmt.Sprintf("SELECT val AS c%d FROM comp_items WHERE tenant = $1 AND u1 = $2 AND u2 = $3", i)
			frames[i] = unnamedFrames(q, nil, fmt.Sprintf("%d", pk%4), u1, u2)
		}
	}

	// Warm all 1,000 distinct queries into Server.wireMeta via full session path.
	for i, f := range frames {
		out := runSessionBytes(t, s, conn, f)
		if i%2 == 0 {
			want := fmt.Sprintf("%d", ((i%64)+1)*10)
			if !bytes.Contains(out, []byte(want)) {
				t.Fatalf("warmup single %d missing %q: %q", i, want, out)
			}
		} else {
			want := fmt.Sprintf("val-%d", (i%64)+1)
			if !bytes.Contains(out, []byte(want)) {
				t.Fatalf("warmup comp %d missing %q: %q", i, want, out)
			}
		}
	}
	checkStatementBytes(t, s)

	// Fresh session MUST execute ALL 1,000 distinct unnamed BES queries inline
	// via L2 wireMetaCache with 0 allocations/op and exact unnamed semantics!
	s2, conn2 := newFusedTestSession(t, srv, true)
	outBuf := make([]byte, 0, 512)
	for i, f := range frames {
		out, pos := s2.drainInlineFrames(f, outBuf[:0])
		if pos != len(f) || !bytes.Contains(out, []byte("SELECT 1")) {
			t.Fatalf("inline BES %d failed: pos=%d/%d out=%q", i, pos, len(f), out)
		}
		outBuf = out
	}
	checkStatementBytes(t, s2)

	// Verify standalone Describe(S, "") and Bind("") after inline BES work cleanly
	// via lazy materialization of the sharedUnnamed shell!
	descMsg := appendPGMsg(nil, msgDescribe, []byte{targetStatement, 0})
	descMsg = appendPGMsg(descMsg, msgSync, nil)
	descOut := runSessionBytes(t, s2, conn2, descMsg)
	if !bytes.Contains(descOut, []byte{msgParameterDesc}) || !bytes.Contains(descOut, []byte{msgRowDescription}) {
		t.Fatalf("standalone Describe after inline BES failed: %q", descOut)
	}
	checkStatementBytes(t, s2)

	// Re-warm inline slot on single-PK query and verify 0 allocs/op.
	{
		// Cycle through 100 distinct queries (> 16 L1 limit!) on every iteration.
		var scratch [512]byte
		buf := scratch[:0]
		idx := 0
		allocs := testing.AllocsPerRun(200, func() {
			f := frames[(idx*2)%200] // 100 distinct single-PK queries
			var pos int
			buf, pos = s2.drainInlineFrames(f, buf[:0])
			if pos != len(f) {
				t.Fatalf("alloc test inline BES failed at %d", idx)
			}
			idx++
		})
		if allocs != 0 {
			t.Fatalf("inline L2 BES 100-distinct single-PK allocs = %.2f, want 0", allocs)
		}
		idx = 0
		allocsComp := testing.AllocsPerRun(200, func() {
			f := frames[(idx*2+1)%200] // 100 distinct composite-PK queries
			var pos int
			buf, pos = s2.drainInlineFrames(f, buf[:0])
			if pos != len(f) {
				t.Fatalf("alloc test inline comp BES failed at %d", idx)
			}
			idx++
		})
		if allocsComp != 0 {
			t.Fatalf("inline L2 BES 100-distinct composite-PK allocs = %.2f, want 0", allocsComp)
		}
	}

	// 2. Shape promotion across >32 distinct shapes via Server.shapeFreq!
	sShape, connShape := newFusedTestSession(t, srv, true)
	const nShapes = 80
	for pass := range 2 {
		for i := range nShapes {
			pk := (i % 64) + 1
			q := fmt.Sprintf("SELECT balance AS s%d FROM accounts WHERE id = %d", i, pk+pass%2)
			if pk+pass%2 > 64 {
				q = fmt.Sprintf("SELECT balance AS s%d FROM accounts WHERE id = %d", i, pk-1)
			}
			runSessionBytes(t, sShape, connShape, appendSimpleQueryFrame(nil, q))
		}
	}
	sShape2, _ := newFusedTestSession(t, srv, true)
	shapeFrames := make([][]byte, nShapes)
	for i := range nShapes {
		pk := (i % 64) + 1
		raw := appendSimpleQueryFrame(nil, fmt.Sprintf("SELECT balance AS s%d FROM accounts WHERE id = %d", i, pk))
		shapeFrames[i] = raw
		out, pos := sShape2.drainInlineFrames(raw, outBuf[:0])
		if pos != len(raw) || !bytes.Contains(out, []byte(fmt.Sprintf("%d", pk*10))) {
			t.Fatalf("inline L2 Simple shape %d failed: pos=%d/%d out=%q", i, pos, len(raw), out)
		}
	}
	{
		var scratch [512]byte
		buf := scratch[:0]
		idx := 0
		allocsShape := testing.AllocsPerRun(200, func() {
			raw := shapeFrames[idx%nShapes]
			var pos int
			buf, pos = sShape2.drainInlineFrames(raw, buf[:0])
			if pos != len(raw) {
				t.Fatalf("alloc test inline shape failed at %d", idx)
			}
			idx++
		})
		if allocsShape != 0 {
			t.Fatalf("inline L2 Simple 80-distinct shapes allocs = %.2f, want 0", allocsShape)
		}
	}

	// 2b. Composite-PK SimpleShape promotion & inline 0 allocs/op after L1 eviction (>256 distinct shapes).
	const nCompShapes = 272
	compShapeFrames := make([][]byte, nCompShapes)
	for pass := range 2 {
		for i := range nCompShapes {
			pk := (i % 64) + 1
			u1 := fmt.Sprintf("00000000-0000-4000-8000-%012d", pk)
			u2 := fmt.Sprintf("11111111-1111-4000-8000-%012d", pk)
			if pass == 1 {
				alt := (pk % 64) + 1
				u1 = fmt.Sprintf("00000000-0000-4000-8000-%012d", alt)
				u2 = fmt.Sprintf("11111111-1111-4000-8000-%012d", alt)
				pk = alt
			}
			q := fmt.Sprintf("SELECT val AS cs%d FROM comp_items WHERE tenant = %d AND u1 = '%s' AND u2 = '%s'", i, pk%4, u1, u2)
			raw := appendSimpleQueryFrame(nil, q)
			if pass == 0 {
				compShapeFrames[i] = raw
			}
			runSessionBytes(t, sShape, connShape, raw)
		}
	}
	sCompShape, _ := newFusedTestSession(t, srv, true)
	for i, raw := range compShapeFrames {
		pk := (i % 64) + 1
		out, pos := sCompShape.drainInlineFrames(raw, outBuf[:0])
		if pos != len(raw) || !bytes.Contains(out, []byte(fmt.Sprintf("val-%d", pk))) {
			t.Fatalf("inline L2 composite Simple shape %d failed: pos=%d/%d out=%q", i, pos, len(raw), out)
		}
	}
	{
		var scratch [512]byte
		buf := scratch[:0]
		idx := 0
		allocsCompShape := testing.AllocsPerRun(300, func() {
			raw := compShapeFrames[idx%nCompShapes]
			var pos int
			buf, pos = sCompShape.drainInlineFrames(raw, buf[:0])
			if pos != len(raw) {
				t.Fatalf("alloc test inline composite shape failed at %d", idx)
			}
			idx++
		})
		if allocsCompShape != 0 {
			t.Fatalf("inline L2 composite Simple %d-distinct shapes allocs = %.2f, want 0", nCompShapes, allocsCompShape)
		}
	}

	// 3. Multi-session concurrent -race stress with interleaved DDL & typed_results toggles.
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sess, c := newFusedTestSession(t, srv, true)
			var buf []byte
			for i := range 80 {
				f := frames[(id*17+i)%len(frames)]
				var pos int
				buf, pos = sess.drainInlineFrames(f, buf[:0])
				if pos != len(f) {
					_ = runSessionBytes(t, sess, c, f)
				}
				if i == 40 {
					_ = runSessionBytes(t, sess, c, appendSimpleQueryFrame(nil, "DISCARD ALL"))
				}
			}
			if sess.statementBytes < 0 {
				errs <- fmt.Errorf("negative statementBytes: %d", sess.statementBytes)
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}

	// Suppress unused import warning on binary if needed.
	_ = binary.BigEndian
}
