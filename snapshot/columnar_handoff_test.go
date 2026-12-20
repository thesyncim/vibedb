package snapshot

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/sql/driver"
)

// Force a rewrite during both readiness waits. The second rewrite lands
// after the final live pass, so Seal itself must detect the stale image.
func TestCutoverColumnarRewriteBeforeFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	sessions := func(name string) (*driver.Session, *driver.Session) {
		owner, e := driver.Open(filepath.Join(t.TempDir(), name))
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { owner.Close() })
		session := func() *driver.Session {
			s, e := owner.NewSession(ctx)
			if e != nil {
				t.Fatal(e)
			}
			t.Cleanup(func() { s.Close() })
			return s
		}
		return session(), session()
	}
	publisher, writer := sessions("source")
	control, client := sessions("ledger")
	if err := InitLedger(ctx, control); err != nil {
		t.Fatal(err)
	}
	h := Handoff{"columnar", control}
	candidate := Handoff{"columnar", client}
	owner := strings.Repeat("a", 64)
	execSQL(t, writer, "CREATE TABLE items (id TEXT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	pub, mirror, _ := streamPair(t, publisher)
	execSQL(t, writer, "INSERT INTO items (id,kind) VALUES ('a','initial')")
	done := make(chan error, 1)
	go func() { done <- h.Cutover(ctx, pub, time.Millisecond) }()
	var positions [3]Position
	for i := range positions {
		for pub.Position() == mirror.Position() {
			select {
			case e := <-done:
				t.Fatalf("premature cutover at pass %d: %v", i, e)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(time.Millisecond):
			}
		}
		pos := step(t, mirror)
		if pos != pub.Position() || i == 0 && pos.End != 0 || i > 0 && (pos.Base != positions[0].Base || pos.End <= positions[i-1].End) {
			t.Fatal("expected one initial materialization then incremental WAL", pos)
		}
		positions[i] = pos
		switch i {
		case 0:
			execSQL(t, writer, "UPDATE items SET kind = 'changed' WHERE id = 'a'")
		case 1:
			execSQL(t, writer, "DELETE FROM items WHERE id = 'a'")
		}
		if e := candidate.TryClaim(ctx, pos, owner); e != ErrNotReady && !(i == 2 && e == nil) {
			t.Fatal(e)
		}
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	for _, pos := range positions[:2] {
		if e := candidate.TryClaim(ctx, pos, owner); e != ErrNotReady {
			t.Fatalf("stale claim: %v", e)
		}
	}
	if e := candidate.TryClaim(ctx, positions[2], owner); e != nil {
		t.Fatal(e)
	}
}

// A second, short-lived reader must not disable redo for the primary
// cursor. Keep writing for many consecutive cuts and reopen both ends.
func TestColumnarIncrementalMirror(t *testing.T) {
	db := openSource(t, "local")
	execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	execSQL(t, db, "INSERT INTO items (id,kind) VALUES (1,'a')")
	p, m, _ := streamPair(t, db)
	base := p.Position()
	extra, e := (Source{DB: db, Name: "extra"}).OpenCursor(t.Context(), t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	if e = extra.Close(); e != nil {
		t.Fatal(e)
	}
	prev := base
	for i := range 32 {
		execSQL(t, db, fmt.Sprintf("INSERT INTO items (id,kind) VALUES (%d,'a')", i+2))
		pos := step(t, p)
		if pos.Base != base.Base || pos.End <= prev.End || step(t, m) != pos {
			t.Fatalf("cut %d lost base %v -> %v", i, prev, pos)
		}
		prev = pos
	}
	checkRows(t, m.root, base.String(), 1)
	checkRows(t, m.root, prev.String(), 33)
}

func BenchmarkColumnarIncrementalMirror(b *testing.B) {
	db := openSource(b, "local")
	execSQL(b, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
	execSQL(b, db, "INSERT INTO items (id,kind) VALUES (1,'a')")
	p, m, _ := streamPair(b, db)
	base := p.Position()
	queries := [2]string{"UPDATE items SET kind = 'b' WHERE id = 1", "UPDATE items SET kind = 'a' WHERE id = 1"}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		execSQL(b, db, queries[i%2])
		pos := step(b, p)
		if pos.Base != base.Base || step(b, m) != pos {
			b.Fatalf("lost base %v", pos)
		}
		i++
	}
	b.ReportMetric(float64(p.Position().End)/float64(b.N), "WAL-B/op")
}
