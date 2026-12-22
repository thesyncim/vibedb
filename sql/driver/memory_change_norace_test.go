//go:build !race

package driver

import (
	"context"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibejson/x/byteview"
)

func TestMemoryChangeAccessZeroAllocs(t *testing.T) {
	ctx := context.Background()
	s := NewMemorySession()
	defer s.Close()
	if _, err := s.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER UNIQUE)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, `INSERT INTO t (id, v) VALUES (1, 10), (2, 20), (3, 30)`); err != nil {
		t.Fatal(err)
	}
	c := s.conn
	tbl, _, _ := c.temps.lookup("t")
	if tbl == nil {
		t.Fatal("missing table t")
	}
	if _, err := tbl.rows.openUnique(ctx, tbl.meta.Indexes); err != nil {
		t.Fatal(err)
	}
	access := &memoryChangeAccess{c: c, table: tbl, undo: make([]memoryUndo, 0, 8)}
	doc1 := []byte(`{"id":1,"v":10}`)
	doc2 := []byte(`{"id":1,"v":11}`)
	k1, _, err := appendDocumentKey(nil, doc1, tbl.meta.PrimaryKey, tbl.primary, 128)
	if err != nil {
		t.Fatal(err)
	}
	k2, _, err := appendDocumentKey(nil, []byte(`{"id":2,"v":20}`), tbl.meta.PrimaryKey, tbl.primary, 128)
	if err != nil {
		t.Fatal(err)
	}

	var changes tableaccess.Changes
	var getBatch tableaccess.RowBatch
	keys := [][]byte{k1}
	found := make([]bool, 1)

	runGet := func() {
		getBatch.Reset()
		if err := access.Get(ctx, keys, &getBatch, found); err != nil || !found[0] {
			t.Fatalf("get failed: found=%v err=%v", found, err)
		}
	}
	runGet()
	if allocs := testing.AllocsPerRun(50, runGet); allocs != 0 {
		t.Fatalf("memoryChangeAccess.Get allocs = %v, want 0", allocs)
	}

	runUpdate := func() {
		mark, err := access.Mark(ctx)
		if err != nil {
			t.Fatal(err)
		}
		changes.Reset()
		changes.Update(k1, doc1, k1, doc2)
		if _, err := access.Apply(ctx, &changes); err != nil {
			t.Fatal(err)
		}
		if err := access.RollbackTo(ctx, mark); err != nil {
			t.Fatal(err)
		}
		if err := access.Release(ctx, mark); err != nil {
			t.Fatal(err)
		}
	}
	runUpdate()
	if allocs := testing.AllocsPerRun(50, runUpdate); allocs != 0 {
		t.Fatalf("memoryChangeAccess.Apply(update+rollback) allocs = %v, want 0", allocs)
	}

	badDoc := []byte(`{"id":1,"v":20}`)
	changes.Reset()
	changes.Update(k1, doc1, k1, badDoc)
	if _, err := access.Apply(ctx, &changes); !errors.Is(err, ErrUniqueConstraint) {
		t.Fatalf("expected ErrUniqueConstraint, got %v", err)
	}
	if _, got := tbl.rows.readKey(byteview.String(k2), nil); got == nil {
		t.Fatal("row 2 disappeared")
	}

	runDelete := func() {
		mark, err := access.Mark(ctx)
		if err != nil {
			t.Fatal(err)
		}
		changes.Reset()
		changes.Delete(k1, doc1)
		if _, err := access.Apply(ctx, &changes); err != nil {
			t.Fatal(err)
		}
		if err := access.RollbackTo(ctx, mark); err != nil {
			t.Fatal(err)
		}
		if err := access.Release(ctx, mark); err != nil {
			t.Fatal(err)
		}
	}
	runDelete()
	if allocs := testing.AllocsPerRun(50, runDelete); allocs != 0 {
		t.Fatalf("memoryChangeAccess.Apply(delete+rollback) allocs = %v, want 0", allocs)
	}

	doc3 := []byte(`{"id":3,"v":30}`)
	k3, _, err := appendDocumentKey(nil, doc3, tbl.meta.PrimaryKey, tbl.primary, 128)
	if err != nil {
		t.Fatal(err)
	}
	doc99 := []byte(`{"id":99,"v":30}`)
	k99, _, err := appendDocumentKey(nil, doc99, tbl.meta.PrimaryKey, tbl.primary, 128)
	if err != nil {
		t.Fatal(err)
	}
	runMove := func() {
		mark, err := access.Mark(ctx)
		if err != nil {
			t.Fatal(err)
		}
		changes.Reset()
		changes.Update(k3, doc3, k99, doc99)
		if _, err := access.Apply(ctx, &changes); err != nil {
			t.Fatal(err)
		}
		if err := access.RollbackTo(ctx, mark); err != nil {
			t.Fatal(err)
		}
		if err := access.Release(ctx, mark); err != nil {
			t.Fatal(err)
		}
	}
	runMove()
	if allocs := testing.AllocsPerRun(50, runMove); allocs != 0 {
		t.Fatalf("memoryChangeAccess.Apply(move+rollback) allocs = %v, want 0", allocs)
	}
}
