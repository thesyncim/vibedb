package driver

import (
	"fmt"
	"maps"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
)

const cursorMixed = "SELECT a.n,b.n,c.n FROM cursor_input a FULL JOIN cursor_input b ON a.n=b.n AND a.n>=5 LEFT JOIN cursor_input c ON b.n=c.n AND b.n<10"

func TestProcedurePagedMultiJoin(t *testing.T) {
	for _, disk := range []bool{false, true} {
		for _, n := range []int{13, 35, 67} {
			s := pagedProcedureSession(t, disk, n)
			ctx := t.Context()
			queries := []string{
				cursorMixed,
				cursorMixed + " WHERE c.n IS NULL",
				"SELECT a.n,b.n,c.n FROM cursor_input a CROSS JOIN cursor_input b LEFT JOIN cursor_input c ON b.n=c.n",
				"SELECT a.n,b.n,c.n FROM cursor_input a LEFT JOIN cursor_input b ON a.n=b.n AND a.n<10 RIGHT JOIN cursor_input c ON b.n=c.n",
				"SELECT a.n,b.n,c.n FROM cursor_input a JOIN cursor_input b ON a.n=b.n AND a.n<0 FULL JOIN cursor_input c ON b.n=c.n",
			}
			// A small selective four-way plan can finish in one pass. Use a
			// Cartesian prefix to force the mixed four-way replay as well.
			switch n {
			case 13:
				queries = append(queries, "SELECT a.n,b.n,c.n FROM cursor_input a FULL JOIN cursor_input b ON a.n=b.n AND a.n>5 FULL JOIN cursor_input c ON b.n=c.n AND c.n>8 RIGHT JOIN cursor_input d ON c.n=d.n WHERE a.n IS NULL")
			case 35:
				queries = append(queries, "SELECT a.n,b.n,c.n FROM cursor_input a CROSS JOIN cursor_input b FULL JOIN cursor_input c ON a.n=c.n AND b.n>8 RIGHT JOIN cursor_input d ON c.n=d.n WHERE a.n IS NULL")
			}
			for i, sel := range queries {
				t.Run(fmt.Sprintf("disk=%t/n=%d/%d", disk, n, i), func(t *testing.T) {
					name := fmt.Sprintf("mixed%d", i)
					if _, err := s.Exec(ctx, "CREATE PROCEDURE "+name+"(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR "+sel+"; END; $$"); err != nil {
						t.Fatal(err)
					}
					if err := s.Begin(ctx, TxOptions{}); err != nil {
						t.Fatal(err)
					}
					defer s.Rollback(ctx)
					if _, err := s.Exec(ctx, "DELETE FROM cursor_input WHERE id=2"); err != nil {
						t.Fatal(err)
					}
					fetch := func(stmt string) map[[3]string]int {
						c, err := s.Query(ctx, stmt)
						if err != nil {
							t.Fatal(err)
						}
						defer c.Close()
						m := make(map[[3]string]int)
						for c.Next() {
							var k [3]string
							for i := range k {
								k[i] = string(c.Cell(i).JSON())
							}
							m[k]++
						}
						return m
					}
					want := fetch(sel)
					pagedCall(t, s, "CALL "+name+"('report')")
					got := fetch("FETCH ALL FROM report")
					if !maps.Equal(got, want) {
						t.Fatalf("got %d distinct rows, want %d", len(got), len(want))
					}
				})
			}
		}
	}
}

func TestProcedurePagedMultiMasks(t *testing.T) {
	var m joinPageMasks
	defer m.close()
	for _, i := range []int{0, joinMaskWords - 1, joinMaskWords + 4, joinMaskWords} {
		if _, err := m.mask(i, 1); err != nil {
			t.Fatal(err)
		}
		if v, err := m.mask(i, 4); err != nil || v != 5 {
			t.Fatal(v, err)
		}
	}
	if v, err := m.mask(joinMaskWords+2, 0); v != 0 || err != nil {
		t.Fatal(v, err)
	}
	if m.f == nil {
		t.Fatal("expected spill")
	}
	if err := m.close(); err != nil {
		t.Fatal(err)
	}
	if v, err := m.mask(0, 0); v != 0 || err != nil {
		t.Fatal(v, err)
	}
}

func BenchmarkProcedurePagedMultiJoin(b *testing.B)     { benchmarkProcedurePagedMultiJoin(b, false) }
func BenchmarkProcedurePagedMultiJoinWarm(b *testing.B) { benchmarkProcedurePagedMultiJoin(b, true) }
func benchmarkProcedurePagedMultiJoin(b *testing.B, warm bool) {
	for _, mode := range []string{"memory", "durable"} {
		for _, n := range []int{35, 67} {
			b.Run(fmt.Sprintf("%s/%d", mode, n), func(b *testing.B) {
				s := pagedProcedureSession(b, mode == "durable", n)
				ctx := b.Context()
				if _, err := s.Exec(ctx, "CREATE PROCEDURE joined(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR "+cursorMixed+"; END; $$"); err != nil {
					b.Fatal(err)
				}
				if err := s.Begin(ctx, TxOptions{}); err != nil {
					b.Fatal(err)
				}
				defer s.Rollback(ctx)
				p, err := s.Prepare(ctx, "CALL joined('report')")
				if err != nil {
					b.Fatal(err)
				}
				defer p.Close()
				closeStmt, err := s.Prepare(ctx, "CLOSE report")
				if err != nil {
					b.Fatal(err)
				}
				defer closeStmt.Close()
				var c Cursor
				benchalloc.Run(b, warm, func() {
					if err = p.QueryInto(ctx, nil, &c); err != nil {
						b.Fatal(err)
					}
					if err = c.Close(); err != nil {
						b.Fatal(err)
					}
					if p := s.conn.portals.find("report"); p == nil || p.rowCount != n+5 {
						b.Fatal("missing result")
					}
					if _, err = closeStmt.Exec(ctx, nil); err != nil {
						b.Fatal(err)
					}
				})
			})
		}
	}
}
