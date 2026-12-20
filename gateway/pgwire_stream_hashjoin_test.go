package gateway

import (
	"fmt"
	"hash/maphash"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibejson"
)

// The hash join must return exactly what the page-pair join returns, in
// memory and when a tiny join memory forces partitioning and re-splitting.
func TestDistributedStreamHashJoinMatchesPagePairs(t *testing.T) {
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
	}
	run := func(sql string) []string {
		st, err := s.Prepare(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		var rows pgwire.BackendRows
		rows.AllowStreaming(true)
		if err := st.QueryInto(ctx, nil, &rows); err != nil {
			t.Fatal(sql, err)
		}
		if !s.stmtCtxActive {
			t.Fatal("materialized join")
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
	defer func(m int64, off bool) { hashJoinMemory, streamHashJoinDisabled = m, off }(hashJoinMemory, streamHashJoinDisabled)
	for _, sql := range queries {
		streamHashJoinDisabled = true
		want := run(sql)
		if len(want) < n/2 {
			t.Fatalf("%s: only %d rows", sql, len(want))
		}
		streamHashJoinDisabled = false
		for _, memory := range []int64{32 << 20, 4 << 10, 600} {
			hashJoinMemory = memory
			closed, spilled, splits := 0, false, 0
			hashJoinClosed = func(s bool, n int) { closed, spilled, splits = closed+1, s, n }
			if got := run(sql); !slices.Equal(got, want) {
				t.Fatalf("%s memory=%d: %d rows, want %d", sql, memory, len(got), len(want))
			}
			hashJoinClosed = nil
			if closed != 1 || spilled != (memory < 1<<20) || memory == 600 && splits == 0 {
				t.Fatalf("%s memory=%d: closed=%d spilled=%t splits=%d", sql, memory, closed, spilled, splits)
			}
		}
		if files, _ := os.ReadDir(dir); len(files) != 0 {
			t.Fatalf("hash join left %d scratch files", len(files))
		}
	}
}

// BenchmarkDistributedStreamEquiJoin compares the hash join with the
// page-pair join it replaces for equi-joins, in memory and partitioned.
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
	defer func(m int64) { hashJoinMemory, streamHashJoinDisabled = m, false }(hashJoinMemory)
	for _, mode := range []struct {
		name     string
		disabled bool
		memory   int64
	}{{"page-pairs", true, 32 << 20}, {"hash", false, 32 << 20}, {"hash-partitioned", false, 64 << 10}} {
		b.Run(mode.name, func(b *testing.B) {
			streamHashJoinDisabled, hashJoinMemory = mode.disabled, mode.memory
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

func TestStreamHashJoinEscapedKeys(t *testing.T) {
	var h streamHashJoin
	h.seeds[0] = maphash.MakeSeed()
	var side hashJoinSide
	for _, path := range []string{"/a", "/b"} {
		p, err := vibejson.CompilePointer(path)
		if err != nil {
			t.Fatal(err)
		}
		side.keys = append(side.keys, p)
	}
	var want uint64
	for i, doc := range []string{`{"a":"café","b":123}`, `{"a":"caf\u00e9","b":"\u003123"}`, `{"a":"café","b":"123"}`} {
		got, ok, err := h.keyHash(&side, []byte(doc), 0)
		if err != nil || !ok || i != 0 && got != want {
			t.Fatal(doc, got, ok, err)
		}
		want = got
	}
}
