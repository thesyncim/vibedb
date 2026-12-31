package driver

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
)

func prepareFilePointUpdate(tb testing.TB) (*Database, *Session, *Prepared) {
	tb.Helper()
	ctx := context.Background()
	db, err := Open(filepath.Join(tb.TempDir(), "catalog.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	var core *database
	tb.Cleanup(func() {
		if err := db.Close(); err != nil {
			tb.Error(err)
		}
		if core != nil && core.fileChange != nil {
			tb.Error("database close retained its update workspace")
		}
	})
	s, err := db.NewSession(ctx)
	if err != nil {
		tb.Fatal(err)
	}
	core = s.conn.db
	tb.Cleanup(func() {
		if err := s.Close(); err != nil {
			tb.Error(err)
		}
	})
	for _, sql := range []string{
		"CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, val BIGINT NOT NULL, body TEXT NOT NULL)",
		"INSERT INTO items (id, grp, val, body) VALUES (123, 17, 8765, 'consensus raft durability log entry 123')",
	} {
		if _, err := s.Exec(ctx, sql); err != nil {
			tb.Fatal(err)
		}
	}
	p, err := s.Prepare(ctx, "UPDATE items SET val = $1 WHERE id = $2")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := p.Close(); err != nil {
			tb.Error(err)
		}
	})
	return db, s, p
}

func discardFilePointScratch(c *conn) {
	c.db.mu.Lock()
	c.db.releaseFileChangeLocked()
	c.db.mu.Unlock()
	c.args, c.pointKeys, c.pointKeyEnds = nil, nil, nil
	c.insertSeeds, c.insertTape = nil, nil
}

// Exercise the general SQL path even when a direct wire plan is available.
// Keep storage, prepared plan, write turn and the encoded key arena warm.
// ColdScratch discards the UPDATE workspace and argument slots every time.
func BenchmarkFilePointUpdate(b *testing.B) {
	for _, cold := range []bool{true, false} {
		name := "Reuse"
		if cold {
			name = "ColdScratch"
		}
		b.Run(name, func(b *testing.B) {
			_, s, p := prepareFilePointUpdate(b)
			args := []any{int64(1 << 32), int64(123)}
			exec := func() {
				r, err := p.Exec(backgroundContext, args)
				if err != nil || r.RowsAffected != 1 {
					b.Fatalf("UPDATE affected %d rows, %v", r.RowsAffected, err)
				}
			}
			exec()
			b.ReportAllocs()
			for b.Loop() {
				if cold {
					discardFilePointScratch(s.conn)
				}
				exec()
			}
			b.ReportMetric(float64(reflect.TypeFor[fileChange]().Size()), "workspace-B/db")
		})
	}
}

func TestFilePointUpdateLeaseIsolation(t *testing.T) {
	db, s, p := prepareFilePointUpdate(t)
	ctx := context.Background()
	peer, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	rows, err := s.Query(ctx, "UPDATE items SET val=11 WHERE id=123 RETURNING val")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	core := s.conn.db
	first := core.fileChange
	if first == nil {
		t.Fatal("UPDATE did not return its workspace")
	}
	if _, err := peer.Exec(ctx, "UPDATE items SET val=NULL WHERE id=123"); err == nil {
		t.Fatal("NOT NULL constraint accepted a null update")
	}
	if core.fileChange != first || first.access.c != nil || first.access.table != nil ||
		first.work.rows.conn != nil || first.work.rows.args != nil || first.seed[0].document != nil {
		t.Fatal("failed UPDATE retained borrowed state")
	}
	if _, err := peer.Exec(ctx, "UPDATE items SET val=22 WHERE id=123"); err != nil {
		t.Fatal(err)
	}
	if core.fileChange != first || !rows.Next() {
		t.Fatal("workspace not reused or lost RETURNING row")
	}
	if v, ok := rows.Cell(0).Int64(); !ok || v != 11 {
		t.Fatalf("RETURNING changed after reuse: %d", v)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	args := []any{int64(1 << 32), int64(123)}
	exec := func() {
		r, err := p.Exec(ctx, args)
		if err != nil || r.RowsAffected != 1 {
			t.Fatalf("UPDATE affected %d rows, %v", r.RowsAffected, err)
		}
	}
	assertZeroAllocs(t, "warm SQL fallback point UPDATE", 50, exec)
	assertZeroAllocs(t, "fresh SQL fallback point scratch", 50, func() {
		discardFilePointScratch(s.conn)
		exec()
	})
}

func TestFileChangeNestedLeaseAndRelease(t *testing.T) {
	var d database
	d.mu.Lock()
	defer d.mu.Unlock()
	outer := d.takeFileChangeLocked()
	inner := d.takeFileChangeLocked()
	if outer == inner {
		t.Fatal("nested statement reused an active workspace")
	}
	outer.access.rows = append(outer.access.rows, seedDocument{key: "outer", document: []byte("row")})
	d.putFileChangeLocked(inner)
	if outer.access.rows[0].key != "outer" {
		t.Fatal("nested completion changed outer rows")
	}
	d.putFileChangeLocked(outer)
	d.releaseFileChangeLocked()
	if d.fileChange != nil {
		t.Fatal("released database retained its workspace")
	}
}

func TestFileChangeDiscardsPanickedWorkspace(t *testing.T) {
	var d database
	d.mu.Lock()
	defer d.mu.Unlock()
	func() {
		defer func() {
			if cause := recover(); cause != context.Canceled {
				t.Fatalf("lost panic: %v", cause)
			}
		}()
		f := d.takeFileChangeLocked()
		defer d.putFileChangeLocked(f)
		f.access.c = &conn{}
		panic(context.Canceled)
	}()
	if d.fileChange != nil {
		t.Fatal("panicked operation left its workspace available for reuse")
	}
}

func TestFilePointUpdateColdBindings(t *testing.T) {
	_, s, p := prepareFilePointUpdate(t)
	c := s.conn
	where := p.statement.mutation.Tree().Update.Filter.Where
	args := []any{int64(97), int64(123)}
	// The encoded key arena also serves direct writes and point reads.
	c.pointKeyRaw = make([]byte, 0, 32)
	assertZeroAllocs(t, "first argument slots and point key", 100, func() {
		c.args, c.pointKeys, c.pointKeyEnds = nil, nil, nil
		copy(c.resetArgs(len(args)), args)
		keys, err := c.bindPointPredicateKeys(where, c.args, 4096)
		if err != nil || len(keys) != 1 || len(keys[0]) == 0 {
			t.Fatalf("point binding: %v, %v", keys, err)
		}
		clear(c.args)
	})
	c.resetArgs(1)[0] = args
	c.resetArgs(10)
	if c.smallArgs[0] != nil {
		t.Fatal("larger argument buffer retained a previous argument")
	}
}
