package query

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// TestSelectsRowMatchesRun checks SelectsRow against running the statement,
// for conditions it evaluates directly and for ones it leaves to the engine.
func TestSelectsRowMatchesRun(t *testing.T) {
	docs := []string{
		`{"id":1,"qty":5,"note":"a","ok":true}`,
		`{"id":2,"qty":0,"note":"b\n\u00e9","ok":false}`,
		`{"id":3,"qty":null}`,
		`{"id":4}`,
		`{"id":5,"qty":-1.50,"note":"","p":{"q":1}}`,
		`{"id":6,"qty":1e2,"note":"zz","":7}`,
		`{"id":7,"\u0071ty":9,"note":"escaped key"}`,
		`{"id":8,"qty":1,"qty":0}`,
		`{"id":9,"qty":"text","note":3}`,
		`{}`,
	}
	for _, c := range []struct {
		where  string
		direct bool
	}{
		{`NOT (qty > 0)`, true},
		{`qty > 0`, true},
		{`NOT (qty >= 0 AND qty < 100)`, true},
		{`NOT (qty = 5 OR note = 'zz')`, true},
		{`qty IS NULL`, true},
		{`NOT (note IS NOT NULL)`, true},
		{`NOT (note = 'b' || chr(10) || 'é')`, false},
		{`NOT (note IN ('a', 'zz'))`, true},
		{`NOT (ok = true)`, true},
		{`NOT (qty < id)`, false},
		{`p.q = 1`, false},
		{`length(note) > 1`, false},
	} {
		stmt, err := PrepareStatement(`SELECT * FROM t WHERE ` + c.where)
		if err != nil {
			t.Fatalf("%s: %v", c.where, err)
		}
		for _, doc := range docs {
			var raw ValidatedRawSource
			raw.Bind([]byte(doc))
			var plain, direct Exec
			cursor, wantErr := stmt.RunInto(&plain, FromValidatedRaw(&raw), nil)
			want := wantErr == nil && cursor.Next()
			for range 2 { // the second run is warm
				got, err := stmt.SelectsRow(&direct, &raw)
				if got != want || (err == nil) != (wantErr == nil) || err != nil && err.Error() != wantErr.Error() {
					t.Errorf("%s over %s: %v, %v; the engine says %v, %v", c.where, doc, got, err, want, wantErr)
				}
			}
		}
		if c.direct {
			p, err := stmt.q.compiled()
			if err != nil || stmt.nested != nil || !p.filtersTopLevelFields() {
				t.Errorf("%s is not evaluated directly", c.where)
			}
		}
	}
}

func TestSelectsRowAllocs(t *testing.T) {
	stmt, err := PrepareStatement(`SELECT * FROM t WHERE NOT (qty > 0)`)
	if err != nil {
		t.Fatal(err)
	}
	var e Exec
	var raw ValidatedRawSource
	raw.Bind([]byte(`{"id":1,"qty":5,"note":"widget"}`))
	run := func() {
		if selected, err := stmt.SelectsRow(&e, &raw); err != nil || selected {
			t.Fatal(selected, err)
		}
	}
	run()
	if n := alloctest.PerRun(100, run); n != 0 {
		t.Fatalf("%v allocations per row", n)
	}
}

func BenchmarkSelectsRow(b *testing.B) {
	stmt, err := PrepareStatement(`SELECT * FROM t WHERE NOT (qty > 0)`)
	if err != nil {
		b.Fatal(err)
	}
	var e Exec
	var raw ValidatedRawSource
	raw.Bind([]byte(`{"id":1,"qty":5,"note":"widget","state":"new"}`))
	b.Run("direct", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if selected, err := stmt.SelectsRow(&e, &raw); err != nil || selected {
				b.Fatal(selected, err)
			}
		}
	})
	b.Run("engine", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			cursor, err := stmt.RunInto(&e, FromValidatedRaw(&raw), nil)
			if err != nil || cursor.Next() {
				b.Fatal(err)
			}
		}
	})
}
