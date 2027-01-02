package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestColumnarInsertScratchPoolBoundsAndReuse(t *testing.T) {
	// Warm path for 512-row inserts should reuse slices without growing or leaking.
	sc := acquireColumnarInsertScratch(512)
	if len(sc.keySpans) != 512 || len(sc.keys) != 512 || cap(sc.keyArena) < 512*12 {
		t.Fatalf("unexpected scratch sizing: spans=%d keys=%d arenaCap=%d", len(sc.keySpans), len(sc.keys), cap(sc.keyArena))
	}
	sc.keyArena = append(sc.keyArena, "hello"...)
	sc.keys[0] = sc.keyArena[:5]
	sc.release()

	sc2 := acquireColumnarInsertScratch(512)
	if len(sc2.keyArena) != 0 || sc2.keys[0] != nil {
		t.Fatalf("released scratch retained stale state: arenaLen=%d key0=%v", len(sc2.keyArena), sc2.keys[0])
	}
	sc2.release()

	// Oversized scratch must not be returned to the pool.
	big := acquireColumnarInsertScratch(columnarInsertScratchMaxRows + 1)
	bigCap := cap(big.keySpans)
	big.release()
	if bigCap <= columnarInsertScratchMaxRows {
		t.Fatalf("expected oversized cap > %d, got %d", columnarInsertScratchMaxRows, bigCap)
	}
}

func TestColumnarInsertDirectMultiRow512AndDupPK(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(filepath.Join(t.TempDir(), "col.vdb"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rt.Close() }()

	sess, err := rt.NewSession(ctx)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if _, err := sess.Exec(ctx, `CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT, amount BIGINT) USING columnar`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	// Insert 512 rows (exercises pooled columnarInsertScratch path > 64 stack limit).
	var sb strings.Builder
	sb.WriteString(`INSERT INTO items (id, name, amount) VALUES `)
	for i := 1; i <= 512; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d, 'item-%04d', %d)", i, i, i*10)
	}
	res, err := sess.Exec(ctx, sb.String())
	if err != nil {
		t.Fatalf("INSERT 512 rows: %v", err)
	}
	if res.RowsAffected != 512 {
		t.Fatalf("RowsAffected=%d, want 512", res.RowsAffected)
	}

	// Duplicate PK in a new batch must be rejected.
	if _, err := sess.Exec(ctx, `INSERT INTO items (id, name, amount) VALUES (512, 'dup', 0)`); err == nil {
		t.Fatal("expected duplicate primary key error")
	}

	qst, err := sess.Prepare(ctx, `SELECT COUNT(*) FROM items`)
	if err != nil {
		t.Fatalf("Prepare COUNT: %v", err)
	}
	defer func() { _ = qst.Close() }()
	cur, err := qst.Query(ctx, nil)
	if err != nil {
		t.Fatalf("Query COUNT: %v", err)
	}
	defer func() { _ = cur.Close() }()
	if !cur.Next() {
		t.Fatal("expected COUNT row")
	}
	if count, ok := cur.Cell(0).Int64(); !ok || count != 512 {
		t.Fatalf("count=%d (ok=%v), want 512", count, ok)
	}
}
