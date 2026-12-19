package gateway

import (
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
)

func TestDistributedStreamJoin(t *testing.T) {
	const n = 2*readPageRows + 1

	for _, tc := range []struct {
		sql      string
		diagonal bool
	}{
		{"SELECT a.n,b.n FROM messages a JOIN messages b ON a.n=b.n", true},
		{"SELECT a.n,b.n FROM messages a CROSS JOIN messages b", false},
	} {
		s, _ := prepareStreamSelect(t, n)
		st, err := s.Prepare(t.Context(), tc.sql)
		if err != nil {
			t.Fatal(err)
		}
		var rows pgwire.BackendRows
		rows.AllowStreaming(true)
		if err = st.QueryInto(t.Context(), nil, &rows); err != nil {
			t.Fatal(err)
		}
		if !s.stmtCtxActive {
			t.Fatal("materialized join")
		}
		seen := make(map[[2]int]bool)
		for rows.Next() {
			var pair [2]int
			for i := range pair {
				v, err := strconv.Atoi(string(rows.Cell(i).JSON()))
				if err != nil || v < 0 || v >= n {
					t.Fatalf("invalid value %d: %v", v, err)
				}
				pair[i] = v
			}
			if seen[pair] || tc.diagonal && pair[0] != pair[1] {
				t.Fatalf("unexpected pair %v", pair)
			}
			seen[pair] = true
		}
		if err = rows.Close(); err != nil {
			t.Fatal(err)
		}
		want := n * n
		if tc.diagonal {
			want = n
		}
		if len(seen) != want {
			t.Fatalf("got %d want %d", len(seen), want)
		}
		s.rows = readPageRows + 1
		if err = st.QueryInto(t.Context(), nil, &rows); err != nil {
			t.Fatal(err)
		}
		// Delivered pages are not charged against the session quota.
		streamed := 0
		for rows.Next() {
			streamed++
		}
		if err = rows.Close(); err != nil || streamed != want {
			t.Fatalf("quota-free join stream: rows=%d err=%v want %d", streamed, err, want)
		}
		st.Close()
	}
}

func BenchmarkDistributedStreamJoin(b *testing.B) {
	const count = 2*readPageRows + 1
	s, _ := prepareStreamSelect(b, count)
	st, err := s.Prepare(b.Context(), "SELECT a.n,b.n FROM messages a CROSS JOIN messages b")
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	for _, tc := range []struct {
		name          string
		stream, early bool
	}{{"materialized", false, false}, {"stream", true, false}, {"first_row", true, true}} {
		b.Run(tc.name, func(b *testing.B) {
			var rows pgwire.BackendRows
			rows.AllowStreaming(tc.stream)
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err := st.QueryInto(ctx, nil, &rows); err != nil {
					b.Fatal(err)
				}
				n := 0
				for rows.Next() {
					n++
					if tc.early {
						break
					}
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
				if !tc.early && n != count*count || tc.early && n != 1 {
					b.Fatalf("returned %d rows", n)
				}
			}
		})
	}
}

func TestDistributedStreamJoinWarm(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("race runtime can evict pooled scratch on every Put")
	}
	const n = 2*readPageRows + 1
	s, _ := prepareStreamSelect(t, n)
	ctx := t.Context()
	st, err := s.Prepare(ctx, "SELECT a.n,b.n FROM messages a CROSS JOIN messages b")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	run := func() {
		if err := st.QueryInto(ctx, nil, &rows); err != nil {
			t.Fatal(err)
		}
		count := 0
		for rows.Next() {
			count++
		}
		if err := rows.Close(); err != nil || count != n*n {
			t.Fatalf("cross join returned %d rows: %v", count, err)
		}
	}
	for range 4 {
		run()
	}
	if got := testing.AllocsPerRun(30, run); got != 0 {
		t.Fatalf("warmed cross join: %v allocations per scan", got)
	}
}
