package clusterdriver

import (
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"context"
	"fmt"
	"runtime"
	"testing"
)

var pagedShapes = []struct {
	name, sql string
	largest   int
}{
	{"scan", "SELECT id,n FROM cursor_input", 4096},
	{"limit", "SELECT id,n FROM cursor_input LIMIT 10", 4096},
	{"order", "SELECT id,n FROM cursor_input ORDER BY n DESC LIMIT 10", 4096},
	{"sort", "SELECT id,n FROM cursor_input ORDER BY n DESC", 4096},
	{"aggregate", "SELECT COUNT(*),SUM(n) FROM cursor_input", 4096},
	{"group", "SELECT n,COUNT(*) FROM cursor_input GROUP BY n", 4096},
	{"window", "SELECT n,ROW_NUMBER() OVER (ORDER BY n) FROM cursor_input", 4096},
	{"join", "SELECT a.id,b.id FROM cursor_input a JOIN cursor_input b ON a.id=b.n", 32},
	{"left", "SELECT a.id,b.id FROM cursor_input a LEFT JOIN cursor_input b ON a.id=b.n", 32},
	{"right", "SELECT a.id,b.id FROM cursor_input a RIGHT JOIN cursor_input b ON a.id=b.n", 32},
	{"full", "SELECT a.id,b.id FROM cursor_input a FULL JOIN cursor_input b ON a.id=b.n", 32},
	{"range", "SELECT a.id,b.id FROM cursor_input a JOIN cursor_input b ON a.id<b.n AND b.n<3", 32},
	{"three", "SELECT a.id,b.id,c.id FROM cursor_input a JOIN cursor_input b ON a.id=b.n JOIN cursor_input c ON b.id=c.n", 32},
	{"mixed", "SELECT a.id,b.id,c.id FROM cursor_input a LEFT JOIN cursor_input b ON a.id=b.n RIGHT JOIN cursor_input c ON a.id=c.n", 32},
}

// pagedShapeRunner returns a warmed function that opens a cursor over sql in a
// procedure, which drains every page, and closes it.
func pagedShapeRunner(t testing.TB, s *Session, name, sql string) func() {
	t.Helper()
	ctx := t.Context()
	if _, err := s.Exec(ctx, "CREATE OR REPLACE PROCEDURE "+name+"(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR "+sql+"; END; $$"); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Rollback(context.Background()) })
	p, err := s.Prepare(ctx, "CALL "+name+"('report')")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	closeStmt, err := s.Prepare(ctx, "CLOSE report")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeStmt.Close() })
	c := new(Cursor)
	run := func() {
		if err := p.QueryInto(ctx, nil, c); err != nil {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := closeStmt.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		run()
	}
	return run
}

// A warmed statement allocates nothing, whether it reads one row or replays a
// table of 4,096 rows for a join.
func TestPagedShapesDoNotAllocate(t *testing.T) {
	if raceDetectorEnabled() {
		t.Skip("pooled buffers can be dropped at random under the race detector")
	}
	for _, mode := range []string{"memory", "durable"} {
		for _, n := range []int{1, 4096} {
			s := pagedProcedureSession(t, mode == "durable", n)
			for _, tc := range pagedShapes {
				// A full sort of 4,096 rows spills.
				if n == 4096 && (tc.largest < n && tc.name != "join" || tc.name == "sort" || tc.name == "window") {
					continue
				}
				t.Run(fmt.Sprintf("%s/%s/%d", mode, tc.name, n), func(t *testing.T) {
					prev := runtime.GOMAXPROCS(1)
					defer runtime.GOMAXPROCS(prev)
					run := pagedShapeRunner(t, s, fmt.Sprintf("shape_%s_%d", tc.name, n), tc.sql)
					if got := testing.AllocsPerRun(3, run); got != 0 {
						t.Fatalf("%v allocations", got)
					}
				})
			}
		}
	}
}

// BenchmarkPagedShapes opens a cursor over every paged operator at one, 32
// and 4,096 rows, over memory and durable tables.
func BenchmarkPagedShapes(b *testing.B) {
	for _, mode := range []string{"memory", "durable"} {
		for _, n := range []int{1, 32, 4096} {
			s := pagedProcedureSession(b, mode == "durable", n)
			for _, tc := range pagedShapes {
				if n > tc.largest {
					continue
				}
				b.Run(fmt.Sprintf("%s/%s/%d", mode, tc.name, n), func(b *testing.B) {
					run := pagedShapeRunner(b, s, fmt.Sprintf("shape_%s_%d", tc.name, n), tc.sql)
					for range 3 {
						run()
					}
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						run()
					}
				})
			}
		}
	}
}

// BenchmarkReplicatedPagesShapes drains a shard cursor's page producer.
func BenchmarkReplicatedPagesShapes(b *testing.B) {
	for _, sql := range []string{
		"SELECT id,source_id FROM docs",
		"SELECT id FROM docs LIMIT 10",
		"SELECT id FROM docs ORDER BY target_id DESC, id LIMIT 10",
		"SELECT source_id,count(*) FROM docs GROUP BY source_id",
		"SELECT count(*),sum(source_id) FROM docs",
	} {
		for _, input := range []int{32, 1024} {
			b.Run(fmt.Sprintf("%s/%d", sql, input), func(b *testing.B) {
				p, _ := partialCursorInput(b, sql)
				var pages ReplicatedPages
				run := func() {
					if err := p.OpenPages(b.Context(), nil, &pages); err != nil {
						b.Fatal(err)
					}
					for {
						c, ok, err := pages.Next(b.Context(), input)
						if err != nil {
							b.Fatal(err)
						}
						if !ok {
							break
						}
						for c.Next() {
						}
					}
					if err := pages.Close(); err != nil {
						b.Fatal(err)
					}
				}
				for range 3 {
					run()
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					run()
				}
			})
		}
	}
}
