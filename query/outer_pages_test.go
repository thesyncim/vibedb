package query

import (
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestOuterPageDelayedMiss(t *testing.T) {
	var a, b store.ScanBatch
	add := func(batch *store.ScanBatch, doc string) {
		if _, err := batch.Append([]byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	add(&a, `{"k":1}`)
	add(&a, `{"k":2}`)
	add(&a, `{"k":2}`)
	add(&a, `{"k":null}`)
	for _, where := range []string{"", " WHERE b.k IS NULL"} {
		stmt, err := PrepareStatement("SELECT a.k,b.k FROM a FULL JOIN b ON a.k=b.k" + where)
		if err != nil {
			t.Fatal(err)
		}
		var e Exec
		var page OuterPage
		run := func(final bool, want int) {
			cur, err := page.RunInto(stmt, &e, FromNamedSnapshots([]NamedSnapshot{{Name: "a", Snapshot: a.Snapshot()}, {Name: "b", Snapshot: b.Snapshot()}}, stmt.Table()), nil, final)
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			for cur.Next() {
				n++
			}
			if n != want {
				t.Fatalf("where=%q final=%t got %d rows, want %d", where, final, n, want)
			}
		}
		add(&b, `{"k":null}`)
		add(&b, `{"k":3}`)
		run(false, 0)
		b.Reset()
		add(&b, `{"k":2}`)
		add(&b, `{"k":2}`)
		if where == "" {
			run(false, 4)
		} else {
			run(false, 0)
		}
		b.Reset()
		run(true, 2)
		e.Release()
		stmt.Release()
	}
}
