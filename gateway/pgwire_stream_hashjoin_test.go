package gateway

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
)

// A streamed hash join returns what the materialized statement returns, also
// when a small work_mem sends both sides to partitions.
func TestDistributedStreamHashJoinMatchesMaterialized(t *testing.T) {
	const n = 7*readPageRows + 5
	s, _ := prepareStreamSelect(t, 0)
	ctx := t.Context()
	rng := rand.New(rand.NewPCG(1, 2))
	put, err := s.Prepare(ctx, "INSERT INTO messages(id,n,g,v) VALUES(?,?,?,?)")
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		var g any = int64(rng.IntN(n / 3))
		switch rng.IntN(10) {
		case 0:
			g = nil
		case 1:
			g = int64(7) // a hot key
		}
		if _, err := put.Exec(ctx, []any{fmt.Sprintf("r-%05d", i), int64(i), g, strings.Repeat("v", rng.IntN(40))}); err != nil {
			t.Fatal(err)
		}
	}
	put.Close()
	queries := []string{
		"SELECT a.n,b.n FROM messages a JOIN messages b ON a.g=b.n",
		"SELECT a.n,b.n FROM messages a LEFT JOIN messages b ON a.g=b.n",
		"SELECT a.n,b.n FROM messages a RIGHT JOIN messages b ON a.n=b.g",
		"SELECT a.n,b.v FROM messages a JOIN messages b ON a.g=b.g AND a.n<b.n WHERE b.n>=10",
		"SELECT a.n,b.n FROM messages a LEFT JOIN messages b ON a.g=b.n AND b.n>40",
		"SELECT a.n,b.n FROM messages a FULL JOIN messages b ON a.g=b.n AND a.n>40",
	}
	run := func(sql string, stream bool) []string {
		st, err := s.Prepare(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		var rows pgwire.BackendRows
		rows.AllowStreaming(stream)
		if err := st.QueryInto(ctx, nil, &rows); err != nil {
			t.Fatal(sql, err)
		}
		if s.stmtCtxActive != stream {
			t.Fatal(sql, "streaming", !stream)
		}
		var out []string
		for rows.Next() {
			out = append(out, string(rows.Cell(0).JSON())+"|"+string(rows.Cell(1).JSON()))
		}
		if err := rows.Close(); err != nil {
			t.Fatal(sql, err)
		}
		slices.Sort(out)
		return out
	}
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	defer func(m int64) { s.intermediate = m }(s.intermediate)
	for _, sql := range queries {
		s.intermediate = 0
		want := run(sql, false)
		if len(want) < n/2 {
			t.Fatalf("%s: only %d rows", sql, len(want))
		}
		for _, memory := range []int64{0, 8 << 10, 1200} {
			s.intermediate = memory
			if got := run(sql, true); !slices.Equal(got, want) {
				t.Fatalf("%s memory=%d: %d rows, want %d", sql, memory, len(got), len(want))
			}
		}
		if files, _ := os.ReadDir(dir); len(files) != 0 {
			t.Fatalf("hash join left %d scratch files", len(files))
		}
	}
}

// BenchmarkDistributedStreamEquiJoin streams an equi-join in memory and
// through partitions.
func BenchmarkDistributedStreamEquiJoin(b *testing.B) {
	const n = 5000
	s, _ := prepareStreamSelect(b, 0)
	ctx := b.Context()
	put, err := s.Prepare(ctx, "INSERT INTO messages(id,n,g) VALUES(?,?,?)")
	if err != nil {
		b.Fatal(err)
	}
	for i := range n {
		if _, err := put.Exec(ctx, []any{fmt.Sprintf("r-%05d", i), int64(i), int64(i % (n / 2))}); err != nil {
			b.Fatal(err)
		}
	}
	put.Close()
	st, err := s.Prepare(ctx, "SELECT a.n,b.n FROM messages a JOIN messages b ON a.g=b.n")
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	defer func(m int64) { s.intermediate = m }(s.intermediate)
	for _, mode := range []struct {
		name   string
		memory int64
	}{{"hash", 0}, {"hash-partitioned", 128 << 10}} {
		b.Run(mode.name, func(b *testing.B) {
			s.intermediate = mode.memory
			for b.Loop() {
				var rows pgwire.BackendRows
				rows.AllowStreaming(true)
				if err := st.QueryInto(ctx, nil, &rows); err != nil {
					b.Fatal(err)
				}
				count := 0
				for rows.Next() {
					count++
				}
				if err := rows.Close(); err != nil || count != n {
					b.Fatal(count, err)
				}
			}
		})
	}
}
