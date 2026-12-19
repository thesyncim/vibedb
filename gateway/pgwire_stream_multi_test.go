package gateway

import (
	"maps"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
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
			// Delivered pages are not charged against the session quota.
			streamed := 0
			for rows.Next() {
				streamed++
			}
			if err := rows.Close(); err != nil || streamed != tc.want {
				t.Fatalf("quota-free stream: rows=%d err=%v want %d", streamed, err, tc.want)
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

const mixedJoinSQL = "SELECT a.n,b.n,c.n FROM messages a FULL JOIN messages b ON a.n=b.n AND a.n>=5 LEFT JOIN messages c ON b.n=c.n AND b.n<10"

func TestDistributedStreamMixed(t *testing.T) {
	for _, n := range []int{13, 17} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			s, _ := prepareStreamSelect(t, n)
			for _, sql := range []string{
				mixedJoinSQL,
				"SELECT a.n,b.n,c.n FROM messages a CROSS JOIN messages b LEFT JOIN messages c ON b.n=c.n",
				mixedJoinSQL + " WHERE c.n IS NULL",
				"SELECT a.n,b.n,c.n FROM messages a LEFT JOIN messages b ON a.n=b.n AND a.n<10 RIGHT JOIN messages c ON b.n=c.n",
				"SELECT a.n,b.n,c.n FROM messages a CROSS JOIN messages b FULL JOIN messages c ON a.n=c.n AND b.n>=10",
				"SELECT a.n,b.n,c.n FROM messages a JOIN messages b ON a.n=b.n AND a.n<0 FULL JOIN messages c ON b.n=c.n",
				"SELECT a.n,b.n,c.n FROM messages a FULL JOIN messages b ON a.n=b.n AND a.n>5 FULL JOIN messages c ON b.n=c.n AND c.n>8 RIGHT JOIN messages d ON c.n=d.n",
			} {
				t.Run(sql, func(t *testing.T) {
					st, err := s.Prepare(t.Context(), sql)
					if err != nil {
						t.Fatal(err)
					}
					defer st.Close()
					fetch := func(stream bool) map[[3]string]int {
						var rows pgwire.BackendRows
						rows.AllowStreaming(stream)
						if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
							t.Fatal(err)
						}
						if stream && !s.stmtCtxActive {
							t.Fatal("materialized mixed join")
						}
						result := map[[3]string]int{}
						for rows.Next() {
							var key [3]string
							for i := range key {
								key[i] = string(rows.Cell(i).JSON())
							}
							result[key]++
						}
						if err := rows.Close(); err != nil {
							t.Fatal(err)
						}
						return result
					}
					want := fetch(false)
					for range 2 {
						if got := fetch(true); !maps.Equal(got, want) {
							t.Fatalf("paged %v, materialized %v", got, want)
						}
					}
				})
			}
		})
	}
}

func BenchmarkDistributedStreamMixed(b *testing.B) {
	s, _ := prepareStreamSelect(b, 13)
	st, err := s.Prepare(b.Context(), mixedJoinSQL)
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
				if count != 18 {
					b.Fatal(count)
				}
			}
		})
	}
}
