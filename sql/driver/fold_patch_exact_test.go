package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func TestFoldPrimaryColumnsExactIndexInPlacePatchAndInsert(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "catalog.db")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	exec := func(q string) {
		t.Helper()
		if _, err := sess.Exec(ctx, q); err != nil {
			t.Fatalf("exec %q: %v", q, err)
		}
	}
	docs := []string{
		"distributed consensus raft linearizable transaction log replication quorum leader",
		"columnar compression bitpacking simd neon avx2 zero allocation cache line",
		"hybrid vector search rabitq quantization bm25 roaring bitmap filter topk",
		"postgres wire protocol prepared statement streaming cursor execution batch",
	}
	exec(`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL)`)
	exec(`CREATE INDEX items_grp_idx ON items (grp)`)
	if err := sess.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	q := "INSERT INTO items (id, grp, val, body) VALUES "
	for id := 1; id <= 512; id++ {
		if id > 1 {
			q += ","
		}
		q += fmt.Sprintf("(%d,%d,%d,'%s doc%d')", id, (id%16)+1, (id*37)%100000, docs[id%len(docs)], id%13)
	}
	exec(q)
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	tbl := bulkTableTable(t, sess.conn.db, "items")
	before := tbl.Stats()
	prep, err := sess.Prepare(ctx, "UPDATE items SET val = val + 1 WHERE id = $1")
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 32; i++ {
		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := prep.Exec(ctx, []any{int64(i)}); err != nil {
			t.Fatal(err)
		}
		if err := sess.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		// A point UPDATE takes no snapshot, so fold its overlay row here.
		snapshot, err := tbl.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if err := snapshot.Close(); err != nil {
			t.Fatal(err)
		}
	}
	_ = prep.Close()
	after := tbl.Stats()
	if got := after.PrimaryCompactColumnPatches - before.PrimaryCompactColumnPatches; got < 31 {
		t.Fatalf("expected >=31 compact column patches on exact-indexed UPDATEs, got %d (folds=%d attempts=%d)",
			got, after.PrimaryOverlayFolds-before.PrimaryOverlayFolds,
			after.PrimaryCompactColumnPatchAttempts-before.PrimaryCompactColumnPatchAttempts)
	}

	// Also exercise single-row INSERTs through snapshot fold (FSST hint reuse).
	for id := 513; id <= 528; id++ {
		if err := sess.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		exec(fmt.Sprintf("INSERT INTO items (id, grp, val, body) VALUES (%d,%d,%d,'%s doc%d')",
			id, (id%16)+1, id*7, docs[id%len(docs)], id%13))
		if err := sess.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	_ = sess.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify exact values + exact secondary index counts.
	db2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	sess2, err := db2.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()
	for _, check := range []struct {
		query string
		want  int64
	}{
		{"SELECT COUNT(*) FROM items", 528},
		{"SELECT val FROM items WHERE id = 1", 38},
		{"SELECT val FROM items WHERE id = 32", (32*37)%100000 + 1},
		{"SELECT val FROM items WHERE id = 528", 528 * 7},
		{"SELECT COUNT(*) FROM items WHERE grp = 1", 33},
	} {
		cur, err := sess2.Query(ctx, check.query)
		if err != nil {
			t.Fatalf("%q: %v", check.query, err)
		}
		if !cur.Next() {
			_ = cur.Close()
			t.Fatalf("%q: expected row", check.query)
		}
		got, ok := cur.Cell(0).Int64()
		_ = cur.Close()
		if !ok || got != check.want {
			t.Fatalf("%q = (%d, %v), want %d", check.query, got, ok, check.want)
		}
	}
}
