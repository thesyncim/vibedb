package gateway

import (
	"context"
	"errors"
	"os"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
)

const streamedGroupsSQL = "SELECT n,COUNT(*),SUM(n) FROM messages GROUP BY n HAVING COUNT(*)=1"

// Force several runs and fetch across the output boundary. Reuse the
// statement after early close and cancellation against the same read cut.
func TestDistributedStreamGroupSpill(t *testing.T) {
	const n = 257
	s, _ := prepareStreamSelect(t, n)
	dir := t.TempDir()
	for _, k := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(k, dir)
	}
	s.intermediate = 16 << 10
	st, err := s.Prepare(t.Context(), streamedGroupsSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	for _, mode := range []string{"close", "cancel", "drain", "budget"} {
		ctx, cancel := context.WithCancel(t.Context())
		if mode == "budget" {
			s.rows = readPageRows + 1
		}
		if err := st.QueryInto(ctx, nil, &rows); err != nil {
			cancel()
			t.Fatal(mode, err)
		}
		if !s.stmtCtxActive {
			cancel()
			t.Fatal("materialized groups")
		}
		var seen [n]bool
		count := 0
		for rows.Next() {
			key, ok := rows.Cell(0).Int64()
			if !ok || key < 0 || key >= n || seen[key] {
				t.Fatalf("%s bad key %d", mode, key)
			}
			seen[key] = true
			sum, _ := rows.Cell(2).Int64()
			total, _ := rows.Cell(1).Int64()
			if total != 1 || sum != key {
				t.Fatalf("%s group %d count=%d sum=%d", mode, key, total, sum)
			}
			count++
			if mode == "close" {
				break
			}
			if mode == "cancel" && count == 1 {
				cancel()
				s.Cancel()
			}
		}
		err := rows.Close()
		cancel()
		switch mode {
		case "close":
			if count != 1 || err != nil {
				t.Fatal(mode, count, err)
			}
		case "cancel":
			if count < 1 || count > readPageRows || !errors.Is(err, context.Canceled) {
				t.Fatal(mode, count, err)
			}
		case "budget":
			if count > readPageRows+1 || !errors.Is(err, query.ErrResultBudget) {
				t.Fatal(mode, count, err)
			}
		case "drain":
			if err != nil || count != n {
				t.Fatal(mode, count, err)
			}
		}
		if files, err := os.ReadDir(dir); err != nil || len(files) != 0 || s.stmtCtxActive {
			t.Fatalf("%s leaked stream or files %v %v", mode, files, err)
		}
	}
}

func BenchmarkDistributedStreamGroup(b *testing.B)     { benchmarkDistributedStreamGroup(b, false) }
func BenchmarkDistributedStreamGroupWarm(b *testing.B) { benchmarkDistributedStreamGroup(b, true) }
func benchmarkDistributedStreamGroup(b *testing.B, warm bool) {
	for _, mode := range []string{"memory", "spill"} {
		b.Run(mode, func(b *testing.B) {
			const n = 257
			s, _ := prepareStreamSelect(b, n)
			if mode == "spill" {
				s.intermediate = 16 << 10
			}
			st, err := s.Prepare(b.Context(), streamedGroupsSQL)
			if err != nil {
				b.Fatal(err)
			}
			defer st.Close()
			var rows pgwire.BackendRows
			rows.AllowStreaming(true)
			benchalloc.Run(b, warm, func() {
				if err := st.QueryInto(b.Context(), nil, &rows); err != nil {
					b.Fatal(err)
				}
				count := 0
				for rows.Next() {
					count++
				}
				if err := rows.Close(); err != nil || count != n {
					b.Fatal(err, count)
				}
			})
		})
	}
}

func TestDistributedStreamGroupReuse(t *testing.T) {
	if raceDetectorEnabled || (runtime.GOOS != "linux" && runtime.GOOS != "darwin") {
		t.Skip("requires reusable unlinked files and stable pooled scratch")
	}
	for _, budget := range []int64{0, 16 << 10} {
		s, _ := prepareStreamSelect(t, 257)
		if budget != 0 {
			s.intermediate = budget
		}
		ctx := t.Context()
		st, err := s.Prepare(ctx, streamedGroupsSQL)
		if err != nil {
			t.Fatal(err)
		}
		var rows pgwire.BackendRows
		rows.AllowStreaming(true)
		run := func() {
			if err := st.QueryInto(ctx, nil, &rows); err != nil {
				t.Fatal(err)
			}
			n := 0
			for rows.Next() {
				n++
			}
			if err := rows.Close(); err != nil || n != 257 {
				t.Fatal(err, n)
			}
		}
		for range 5 {
			run()
		}
		if n := testing.AllocsPerRun(30, run); n != 0 {
			t.Errorf("budget %d, %g allocs per warmed query", budget, n)
		}
		st.Close()
	}
}
