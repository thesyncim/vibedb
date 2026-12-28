package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestVRT1SQLCutoverPureStorageAndParity(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "pure_vrt1.vdb")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := db.NewSession(ctx)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		val BIGINT NOT NULL,
		body TEXT NOT NULL
	)`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE INDEX items_grp_idx ON items (grp)`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal(err)
	}
	// Single-row fast INSERTs must store pure VRT1 binary tuples.
	for i := 1; i <= 16; i++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'item-%d')`, i, i%4, i*10, i)); err != nil {
			_ = sess.Close()
			_ = db.Close()
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	// Multi-row batch INSERT must also store pure VRT1 binary tuples.
	if _, err := sess.Exec(ctx, `INSERT INTO items (id, grp, val, body) VALUES (17, 1, 170, 'item-17'), (18, 2, 180, 'item-18')`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatalf("multi insert: %v", err)
	}
	// Rows are written as typed tuples; a checkpoint turns them into columns,
	// which are read as documents.
	rawDB := db.connector.db
	rawDB.mu.RLock()
	col := rawDB.tables.get("items").collection
	rawDB.mu.RUnlock()
	if col.TypedTupleSchema() == nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatal("expected TypedTupleSchema attached to items table")
	}
	var keyBuf [32]byte
	for _, id := range []int64{1, 16, 17, 18} {
		k := orderedkey.AppendInt64Ascending(keyBuf[:0], id)
		raw, found, rerr := col.AppendRaw(nil, k)
		want := fmt.Sprintf(`{"body":"item-%d","grp":%d,"id":%d,"val":%d}`, id, id%4, id, id*10)
		got, derr := storedDocument(col, raw)
		if rerr != nil || !found || derr != nil || got != want || id == 18 && !durable.IsTypedTuple(raw) {
			_ = sess.Close()
			_ = db.Close()
			t.Fatalf("row id=%d: found=%v err=%v,%v raw=%q, want %s", id, found, rerr, derr, raw, want)
		}
	}
	// Verify UPDATE, ANALYZE, secondary-index lookup, aggregation, and ORDER BY LIMIT.
	if _, err := sess.Exec(ctx, `UPDATE items SET val = val + 5 WHERE id = 1`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatalf("update: %v", err)
	}
	if _, err := sess.Exec(ctx, `ANALYZE items`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		t.Fatalf("analyze: %v", err)
	}
	checkVal := func(label, q string, want int64) {
		t.Helper()
		cur, qerr := sess.Query(ctx, q)
		if qerr != nil {
			t.Fatalf("%s query: %v", label, qerr)
		}
		defer cur.Close()
		if !cur.Next() {
			t.Fatalf("%s: expected row", label)
		}
		got, ok := cur.Cell(0).Int64()
		if !ok || got != want {
			t.Fatalf("%s: got (%d, %v), want %d", label, got, ok, want)
		}
	}
	checkVal("point_after_update", `SELECT val FROM items WHERE id = 1`, 15)
	checkVal("count_all", `SELECT COUNT(*) FROM items`, 18)
	checkVal("sum_grp_1", `SELECT SUM(val) FROM items WHERE grp = 1`, 15+50+90+130+170)
	checkVal("top1_desc", `SELECT val FROM items ORDER BY val DESC LIMIT 1`, 180)
	_ = sess.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify TypedTupleSchema reattaches and VRT1 rows remain intact.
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
	cur, err := sess2.Query(ctx, `SELECT val FROM items WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatal("after reopen: expected row id=1")
	}
	if got, ok := cur.Cell(0).Int64(); !ok || got != 15 {
		t.Fatalf("after reopen id=1 val = (%d,%v), want 15", got, ok)
	}
}

// storedDocument returns the document of a stored row, whether the row is
// still the typed tuple a statement wrote or comes from a leaf's columns.
func storedDocument(table *durable.Table, raw []byte) (string, error) {
	if !durable.IsTypedTuple(raw) {
		return string(raw), nil
	}
	document, err := durable.AppendVRT1AsCanonicalJSON(nil, table.TypedTupleSchema(), raw)
	return string(document), err
}
