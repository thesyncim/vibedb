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
			for _, data := range [][]string{docs, nil} {
				want, err := s.RunInto(&ref, FromSegment(mustSegment(t, data...)), tc.args)
				if err != nil {
					t.Fatal(err)
				}
				var page store.Segment
				var a AggregatePages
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
