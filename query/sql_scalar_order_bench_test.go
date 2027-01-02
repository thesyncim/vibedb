package query

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func newScalarOrderBench(t testing.TB, data string, rows int, tail string) (*Statement, Source) {
	t.Helper()
	stmt, err := PrepareStatement("SELECT id FROM docs " + tail)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stmt.Release)
	if r := stmt.scalarStatement(); r == nil || r.ordered == nil || len(r.ordered.order) == 0 {
		t.Fatalf("expected scalar ORDER BY for %q", tail)
	}
	var perm []int
	if data != "ascending" {
		perm = rand.New(rand.NewPCG(19, 71)).Perm(rows)
	}
	var seg store.Segment
	var doc []byte
	for i := range rows {
		n := i
		if perm != nil {
			n = perm[i]
		}
		fraction := ""
		if data == "decimals" && n%2 != 0 {
			fraction = ".123456789"
		}
		doc = fmt.Appendf(doc[:0], `{"id":%d,"n":%d%s,"bucket":%d,"label":"Item-%08d"}`, n, n, fraction, n/32, n)
		if _, err := seg.Append(doc); err != nil {
			t.Fatal(err)
		}
	}
	return stmt, FromSegment(&seg)
}

// BenchmarkSQLScalarOrder measures warm prepared statements including the scan,
// key evaluation, selection and final projection. Ascending input forces every
// new key into the descending top K. With ties, the winning bucket stays stable.
func BenchmarkSQLScalarOrder(b *testing.B) {
	const n = 1 << 14
	for _, tc := range []struct {
		name, data string
		rows       int
		tail       string
		count      int
		first      int
		step       int
	}{
		{"small", "random", 64, "ORDER BY n * 2 DESC LIMIT 20", 20, 63, -1},
		{"top1", "random", n, "ORDER BY n * 2 DESC LIMIT 1", 1, n - 1, -1},
		{"top20", "random", n, "ORDER BY n * 2 DESC LIMIT 20", 20, n - 1, -1},
		{"top512", "random", n, "ORDER BY n * 2 DESC LIMIT 512", 512, n - 1, -1},
		{"nearFull", "random", n, "ORDER BY n * 2 DESC LIMIT 16383", n - 1, n - 1, -1},
		{"decimalTop", "decimals", n, "ORDER BY n DESC, id + 0 LIMIT 20", 20, n - 1, -1},
		{"decimalFull", "decimals", n, "ORDER BY n DESC, id + 0", n, n - 1, -1},
		{"ascending", "ascending", n, "ORDER BY n * 2 DESC LIMIT 20", 20, n - 1, -1},
		{"twoKeys", "random", n, "ORDER BY bucket * 2 DESC, n DESC LIMIT 20", 20, n - 1, -1},
		{"mixed", "random", n, "ORDER BY bucket * 2 DESC, lower(label) DESC LIMIT 20", 20, n - 1, -1},
		{"text", "random", n, "ORDER BY lower(label) DESC LIMIT 20", 20, n - 1, -1},
		{"textAscending", "ascending", n, "ORDER BY lower(label) DESC LIMIT 20", 20, n - 1, -1},
		{"filtered", "random", n, "WHERE n < 8192 ORDER BY n * 2 DESC OFFSET 7 LIMIT 20", 20, 8192 - 8, -1},
		{"modulo", "random", n, "WHERE n % 2 = 1 ORDER BY n * 2 DESC OFFSET 7 LIMIT 20", 20, n - 15, -2},
		{"full", "random", n, "ORDER BY n * 2 DESC", n, n - 1, -1},
		{"withTies", "ascending", n, "ORDER BY bucket * 2 DESC FETCH FIRST 20 ROWS WITH TIES", 32, n - 32, 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stmt, src := newScalarOrderBench(b, tc.data, tc.rows, tc.tail)
			e := Exec{Options: ExecOptions{Workers: 1}}
			defer e.Release()
			run := func() {
				if _, err := stmt.RunInto(&e, src, nil); err != nil {
					b.Fatal(err)
				}
			}
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
			if e.Result.RowCount != tc.count || len(e.Result.Columns) != 1 {
				b.Fatalf("got %d rows, %d columns", e.Result.RowCount, len(e.Result.Columns))
			}
			for i, cell := range e.Result.Columns[0].Cells {
				want := int64(tc.first + i*tc.step)
				if got, ok := cell.Int64(); !ok || got != want {
					b.Fatalf("row %d: got %d, want %d", i, got, want)
				}
			}
		})
	}
}
