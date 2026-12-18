package gateway

import (
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
)

func TestDistributedStreamOrder(t *testing.T) {
	s, _ := prepareStreamSelect(t, 129)
	st, err := s.Prepare(t.Context(), "SELECT n FROM messages WHERE n>=? ORDER BY n DESC LIMIT ? OFFSET ?")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	for _, offset := range []int64{35, 0, 124} {
		if err := st.QueryInto(t.Context(), []any{int64(1), int64(55), offset}, &rows); err != nil {
			t.Fatal(err)
		}
		if !s.stmtCtxActive {
			t.Fatal("materialized ordered query")
		}
		var n int64
		for rows.Next() {
			if got, want := string(rows.Cell(0).JSON()), strconv.FormatInt(128-offset-n, 10); got != want {
				t.Fatalf("row %d got %s want %s", n, got, want)
			}
			n++
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if n != min(55, 128-offset) {
			t.Fatalf("rows %d", n)
		}
	}
}

func BenchmarkDistributedStreamOrder(b *testing.B) {
	s, _ := prepareStreamSelect(b, 257)
	st, err := s.Prepare(b.Context(), "SELECT n FROM messages ORDER BY n DESC LIMIT 10")
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	for _, tc := range []struct {
		name  string
		allow bool
	}{{"materialized", false}, {"paged", true}} {
		b.Run(tc.name, func(b *testing.B) {
			var rows pgwire.BackendRows
			rows.AllowStreaming(tc.allow)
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
				if n != 10 {
					b.Fatal(n)
				}
			}
		})
	}
}
