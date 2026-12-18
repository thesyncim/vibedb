package gateway

import (
	"errors"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
)

func TestDistributedStreamMulti(t *testing.T) {
	const n = 13
	for _, tc := range []struct {
		sql      string
		want     int
		diagonal bool
	}{
		{"SELECT a.n,b.n,c.n FROM messages a JOIN messages b ON a.n=b.n JOIN messages c ON b.n=c.n", n, true},
		{"SELECT a.n,b.n,c.n FROM messages a CROSS JOIN messages b CROSS JOIN messages c", n * n * n, false},
		{"SELECT a.n,b.n,c.n FROM messages a JOIN messages b ON a.n=b.n JOIN messages c ON b.n=c.n JOIN messages d ON c.n=d.n", n, true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			s, _ := prepareStreamSelect(t, n)
			st, err := s.Prepare(t.Context(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			var rows pgwire.BackendRows
			rows.AllowStreaming(true)
			for _, stop := range []bool{true, false} {
				if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
					t.Fatal(err)
				}
				if !s.stmtCtxActive {
					t.Fatal("materialized multiway join")
				}
				seen := map[[3]int]bool{}
				for rows.Next() {
					var key [3]int
					for i := range key {
						v, err := strconv.Atoi(string(rows.Cell(i).JSON()))
						if err != nil || v < 0 || v >= n {
							t.Fatalf("invalid value %d", v)
						}
						key[i] = v
					}
					if seen[key] || tc.diagonal && (key[0] != key[1] || key[1] != key[2]) {
						t.Fatalf("unexpected tuple %v", key)
					}
					seen[key] = true
					if stop {
						break
					}
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
				if !stop && len(seen) != tc.want {
					t.Fatalf("got %d want %d", len(seen), tc.want)
				}
			}
			s.rows = tc.want - 1
			if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
			}
			if err := rows.Close(); !errors.Is(err, query.ErrResultBudget) {
				t.Fatalf("budget: %v", err)
			}
		})
	}
}

func TestMultiPageWidth(t *testing.T) {
	for n := 3; n <= 32; n++ {
		product := 1
		for i := n; i > 0; i-- {
			width := multiPageWidth(readPageRows*readPageRows/product, i)
			if width < 1 || width > readPageRows {
				t.Fatalf("width %d", width)
			}
			product *= width
		}
		if product > readPageRows*readPageRows {
			t.Fatalf("%d-way page size %d", n, product)
		}
	}
}

func BenchmarkDistributedStreamMulti(b *testing.B) {
	const n = 13
	s, _ := prepareStreamSelect(b, n)
	st, err := s.Prepare(b.Context(), "SELECT a.n,b.n,c.n FROM messages a CROSS JOIN messages b CROSS JOIN messages c")
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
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
				count := 0
				for rows.Next() {
					count++
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
				if count != n*n*n {
					b.Fatalf("got %d", count)
				}
			}
		})
	}
}
