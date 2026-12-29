package clusterdriver

import (
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"testing"
)

func partialIDs(t *testing.T, p *sqldriver.Prepared, args ...any) []int64 {
	t.Helper()
	var c sqldriver.Cursor
	if err := p.QueryInto(t.Context(), args, &c); err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for c.Next() {
		id, _ := c.Cell(0).Int64()
		ids = append(ids, id)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	return ids
}

// A replica owning part of the placement seeks a primary-key span and
// drops the keys it does not own, instead of scanning and sorting every
// physical row.
func TestReplicatedPrimaryRangePartialOwnership(t *testing.T) {
	all, owned := partialCursorInput(t, "SELECT id FROM docs ORDER BY id")
	want := partialIDs(t, all)
	if len(want) != owned {
		t.Fatal("owned", len(want), owned)
	}
	for _, shape := range []struct {
		sql     string
		keep    func(id, after int64) bool
		limit   int
		bounded bool
	}{
		{"SELECT id FROM docs WHERE id > ? ORDER BY id LIMIT 30", func(id, after int64) bool { return id > after }, 30, true},
		{"SELECT id FROM docs WHERE id > ? ORDER BY id", func(id, after int64) bool { return id > after }, 0, true},
		{"SELECT id FROM docs WHERE id >= ? AND id < 200 ORDER BY id", func(id, after int64) bool { return id >= after && id < 200 }, 0, false},
	} {
		p, _ := partialCursorInput(t, shape.sql)
		for _, after := range []int64{-1, 0, 20, 150, 255, 1000} {
			got := partialIDs(t, p, after)
			if shape.bounded && !p.session.conn.exec.Stats.PrimaryRangeBounded {
				t.Fatalf("%s: not a primary range", shape.sql)
			}
			var exp []int64
			for _, id := range want {
				if shape.keep(id, after) && (shape.limit == 0 || len(exp) < shape.limit) {
					exp = append(exp, id)
				}
			}
			if len(got) != len(exp) {
				t.Fatalf("%s after %d: got %d rows want %d", shape.sql, after, len(got), len(exp))
			}
			for i := range exp {
				if got[i] != exp[i] {
					t.Fatalf("%s after %d: row %d got %d want %d", shape.sql, after, i, got[i], exp[i])
				}
			}
		}
	}
	p, _ := partialCursorInput(t, "SELECT count(*) FROM docs WHERE id > ?")
	for _, after := range []int64{-1, 20, 255} {
		n := int64(0)
		for _, id := range want {
			if id > after {
				n++
			}
		}
		if got := partialIDs(t, p, after); len(got) != 1 || got[0] != n {
			t.Fatalf("count after %d: got %v want %d", after, got, n)
		}
	}
}
