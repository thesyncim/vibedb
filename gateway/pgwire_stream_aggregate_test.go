package gateway

import (
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
)

func prepareAggregateStream(t testing.TB) pgwire.BackendStatement {
	t.Helper()
	session, _ := prepareStreamSelect(t, 97)
	st, err := session.Prepare(t.Context(), "SELECT COUNT(*), SUM(n), MIN(n), MAX(n), AVG(n) FROM messages WHERE n>=2")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func TestDistributedStreamAggregate(t *testing.T) {
	st := prepareAggregateStream(t)
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("missing aggregate row: %v", rows.Close())
	}
	for i, want := range []float64{95, 4655, 2, 96, 49} {
		if got, ok := rows.Cell(i).Float64(); !ok || got != want {
			t.Fatalf("column %d got %v want %v", i, got, want)
		}
	}
	if rows.Next() {
		t.Fatal("extra aggregate row")
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkDistributedStreamAggregate(b *testing.B) {
	st := prepareAggregateStream(b)
	for _, tc := range []struct {
		name   string
		stream bool
	}{{"materialized", false}, {"stream", true}} {
		b.Run(tc.name, func(b *testing.B) {
			var rows pgwire.BackendRows
			rows.AllowStreaming(tc.stream)
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err := st.QueryInto(ctx, nil, &rows); err != nil {
					b.Fatal(err)
				}
				if !rows.Next() || rows.Next() {
					b.Fatal("expected one row", rows.Close())
				}
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDistributedStreamGroupHaving(t *testing.T) {
	s, _ := prepareStreamSelect(t, 97)
	st, err := s.Prepare(t.Context(), "SELECT n, COUNT(*) FROM messages GROUP BY n HAVING COUNT(*)=1")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	if err := st.QueryInto(t.Context(), nil, &rows); err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !s.stmtCtxActive {
		t.Fatal("materialized input")
	}
	var seen [97]bool
	count := 0
	for rows.Next() {
		n, ok := rows.Cell(0).Float64()
		if !ok || n < 0 || n >= 97 || seen[int(n)] {
			t.Fatalf("invalid group %v", n)
		}
		seen[int(n)] = true
		count++
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if count != len(seen) {
		t.Fatalf("saw %d groups", count)
	}
}
