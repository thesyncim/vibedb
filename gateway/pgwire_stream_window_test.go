package gateway

import (
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
)

func prepareStreamWindow(tb testing.TB) (*postgresSession, pgwire.BackendStatement) {
	tb.Helper()
	s, _ := prepareStreamSelect(tb, 97)
	st, err := s.Prepare(tb.Context(), "SELECT n,ROW_NUMBER() OVER (ORDER BY n),LAG(n) OVER (ORDER BY n),SUM(n) OVER (ORDER BY n ROWS UNBOUNDED PRECEDING) FROM messages ORDER BY n")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { st.Close() })
	return s, st
}
func TestDistributedStreamWindowRanks(t *testing.T) {
	s, st := prepareStreamWindow(t)
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	for _, limit := range []int{1, 97, 97} {
		if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
			t.Fatal(err)
		}
		if !s.stmtCtxActive {
			t.Fatal("materialized")
		}
		n := 0
		for rows.Next() {
			for i, v := range []int{n, n + 1, n - 1, n * (n + 1) / 2} {
				if n == 0 && i == 2 {
					if !rows.Cell(i).IsNull() {
						t.Fatal("lag carried across executions")
					}
					continue
				}
				if got, ok := rows.Cell(i).Float64(); !ok || got != float64(v) {
					t.Fatalf("row %d col %d got %v want %v", n, i, got, v)
				}
			}
			n++
			if limit == 1 {
				break
			}
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if n != limit {
			t.Fatalf("got %d rows", n)
		}
	}
}
func BenchmarkDistributedStreamWindow(b *testing.B) {
	_, st := prepareStreamWindow(b)
	benchmarkWindow(b, st)
}

func prepareLookahead(tb testing.TB) (*postgresSession, pgwire.BackendStatement) {
	tb.Helper()
	s, _ := prepareStreamSelect(tb, 97)
	st, err := s.Prepare(tb.Context(), "SELECT n,LEAD(n,3,-1) OVER (ORDER BY n),SUM(n) OVER (ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING) FROM messages ORDER BY n")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { st.Close() })
	return s, st
}

func TestDistributedStreamWindowLookahead(t *testing.T) {
	s, st := prepareLookahead(t)
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	for _, limit := range []int{1, 97, 97} {
		if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
			t.Fatal(err)
		}
		if !s.stmtCtxActive {
			t.Fatal("materialized")
		}
		n := 0
		for rows.Next() {
			lead := n + 3
			if lead >= 97 {
				lead = -1
			}
			last := min(n+2, 96)
			for i, want := range []int{n, lead, last * (last + 1) / 2} {
				if got, ok := rows.Cell(i).Float64(); !ok || got != float64(want) {
					t.Fatalf("row %d col %d got %v want %v", n, i, got, want)
				}
			}
			n++
			if n == limit {
				break
			}
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if n != limit {
			t.Fatalf("got %d rows", n)
		}
	}
}
func BenchmarkDistributedStreamWindowLookahead(b *testing.B) {
	_, st := prepareLookahead(b)
	benchmarkWindow(b, st)
}
func benchmarkWindow(b *testing.B, st pgwire.BackendStatement) {
	for _, tc := range []struct {
		name   string
		stream bool
	}{{"materialized", false}, {"paged", true}} {
		b.Run(tc.name, func(b *testing.B) {
			var rows pgwire.BackendRows
			rows.AllowStreaming(tc.stream)
			b.ReportAllocs()
			for b.Loop() {
				if err := st.QueryInto(b.Context(), nil, &rows); err != nil {
					b.Fatal(err)
				}
				n := 0
				for rows.Next() {
					n++
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
				if n != 97 {
					b.Fatal(n)
				}
			}
		})
	}
}

func BenchmarkDistributedStreamWindowDistant(b *testing.B) {
	s, _ := prepareStreamSelect(b, 97)
	st, err := s.Prepare(b.Context(), "SELECT n,LEAD(n,80,-1) OVER (ORDER BY n),SUM(n) OVER (ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND 80 FOLLOWING) FROM messages ORDER BY n")
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	benchmarkWindow(b, st)
}
