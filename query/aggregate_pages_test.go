package query

import (
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestAggregatePages(t *testing.T) {
	docs := []string{`{"g":"first","n":1.125}`, `{"n":4.2}`, `{"n":null}`, `{}`, `{"n":3.1}`, `{"n":0}`, `{"g":"first","n":9.33}`}
	for _, tc := range []struct {
		text string
		args []any
	}{
		{"SELECT COUNT(*),COUNT(n),SUM(n),AVG(n),MIN(n),MAX(n) FROM docs", nil},
		{"SELECT COUNT(*),COUNT(n),SUM(n),AVG(n),MIN(n),MAX(n) FROM docs WHERE n>?", []any{int64(1)}},
		{"SELECT COUNT(*) FROM docs WHERE n>2", nil},
		{"SELECT n,COUNT(*),SUM(n),MIN(n),MAX(n),AVG(n) FROM docs GROUP BY n", nil},
		{"SELECT g,COUNT(*),SUM(n),MIN(n),MAX(n),AVG(n) FROM docs GROUP BY g HAVING COUNT(*)>1", nil},
		{"SELECT SUM(n) FROM docs WHERE n>2000", nil},
		{"SELECT COUNT(*) FROM docs HAVING COUNT(*)>2", nil},
	} {
		t.Run(tc.text, func(t *testing.T) {
			s, err := PrepareStatement(tc.text)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Release()
			if !s.CanPageAggregate() {
				t.Fatal("not eligible")
			}
			var e, ref Exec
			defer e.Release()
			defer ref.Release()
			var a AggregatePages
			for _, data := range [][]string{docs, nil, docs} {
				a.Reset()
				want, err := s.RunInto(&ref, FromSegment(mustSegment(t, data...)), tc.args)
				if err != nil {
					t.Fatal(err)
				}
				var page store.Segment
				for _, doc := range data {
					page.Reset()
					if _, err := page.Append([]byte(doc)); err != nil {
						t.Fatal(err)
					}
					if err := a.Add(s, &e, &page, tc.args); err != nil {
						t.Fatal(err)
					}
				}
				page.Reset()
				got, err := a.Finish(s, &e, &page, tc.args)
				if err != nil {
					t.Fatal(err)
				}
				for want.Next() {
					if !got.Next() {
						t.Fatal("missing row")
					}
					for i := range s.Columns() {
						if v, w := string(got.Cell(i).JSON()), string(want.Cell(i).JSON()); v != w {
							t.Fatalf("col %d got %q want %q", i, v, w)
						}
					}
				}
				if got.Next() {
					t.Fatal("extra row")
				}
			}
		})
	}
}

func TestAggregatePagesGroupBudget(t *testing.T) {
	s, err := PrepareStatement("SELECT g,COUNT(*) FROM docs GROUP BY g")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	var e Exec
	defer e.Release()
	e.Options.MemoryBytes = minimumHeapMemoryBytes
	var page store.Segment
	var a AggregatePages
	for i := range 256 {
		page.Reset()
		if _, err := page.Append([]byte(fmt.Sprintf(`{"g":%d}`, i))); err != nil {
			t.Fatal(err)
		}
		if err := a.Add(s, &e, &page, nil); err != nil {
			var budget *WorkBudgetError
			if i == 0 || !errors.As(err, &budget) {
				t.Fatalf("page %d: %v", i, err)
			}
			return
		}
	}
	t.Fatal("group storage was not charged across pages")
}

func BenchmarkAggregatePagesReuse(b *testing.B) {
	for _, clause := range []string{"", " GROUP BY g"} {
		b.Run("fold"+clause, func(b *testing.B) {
			st, err := PrepareStatement("SELECT COUNT(*), SUM(n), MIN(n), MAX(n), AVG(n) FROM docs WHERE n>=2" + clause)
			if err != nil {
				b.Fatal(err)
			}
			defer st.Release()
			var seg store.Segment
			for i := range 32 {
				if _, err := seg.Append([]byte(fmt.Sprintf(`{"n":%d,"g":%d}`, i, i%3))); err != nil {
					b.Fatal(err)
				}
			}
			var a AggregatePages
			var e Exec
			defer e.Release()
			b.ReportAllocs()
			for b.Loop() {
				for range 3 {
					if err := a.Add(st, &e, &seg, nil); err != nil {
						b.Fatal(err)
					}
				}
				cur, err := a.Finish(st, &e, &seg, nil)
				if err != nil || !cur.Next() {
					b.Fatal(err)
				}
				a.Reset()
			}
		})
	}
}

func TestAggregatePagesReset(t *testing.T) {
	var a AggregatePages
	page := mustSegment(t, `{"g":"a","n":1.5}`, `{"g":"b","n":2.5}`)
	for _, clause := range []string{"", " GROUP BY g", ""} {
		s, err := PrepareStatement("SELECT COUNT(*), SUM(n), MIN(n), MAX(n) FROM docs" + clause)
		if err != nil {
			t.Fatal(err)
		}
		var e Exec
		fold := func() {
			if err := a.Add(s, &e, page, nil); err != nil {
				t.Fatal(err)
			}
			result, err := a.Finish(s, &e, page, nil)
			if err != nil || !result.Next() {
				t.Fatal(err)
			}
			want := 2.0
			if clause != "" {
				want = 1
			}
			if got, ok := result.Cell(0).Float64(); !ok || got != want {
				t.Fatalf("count=%v", got)
			}
			a.Reset()
		}
		fold()
		if got := testing.AllocsPerRun(30, fold); got != 0 {
			t.Errorf("%q allocs: %v", clause, got)
		}
		e.Release()
		s.Release()
	}
}
