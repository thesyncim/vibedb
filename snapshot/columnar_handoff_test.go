package snapshot

import (
	"context"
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
		if pos != pub.Position() || pos.End != 0 {
			t.Fatal("expected new image", pos)
		}
		positions[i] = pos
		switch i {
		case 0:
			execSQL(t, writer, "UPDATE items SET kind = 'changed' WHERE id = 'a'")
		case 1:
			execSQL(t, writer, "DELETE FROM items WHERE id = 'a'")
		}
		if e := candidate.TryClaim(ctx, pos, owner); e != ErrNotReady {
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
