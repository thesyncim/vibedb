package driver

import "testing"

const (
	cursorComputed  = "SELECT DISTINCT n % 17 AS v FROM cursor_input ORDER BY v DESC LIMIT 8 OFFSET 4"
	cursorScalar    = "SELECT n+2 AS v FROM cursor_input WHERE n % 3 = 1"
	cursorLead      = "SELECT id, lead(n,80,-1) OVER (ORDER BY id) AS future_n FROM cursor_input ORDER BY id"
	cursorUnordered = "SELECT row_number() OVER () AS rn FROM cursor_input LIMIT 69 OFFSET 63"
	cursorTotals    = "SELECT count(*),sum(n) FROM cursor_input WHERE n >= 3"
	cursorGroups    = "SELECT n,count(*) FROM cursor_input GROUP BY n HAVING count(*) > 1"
)

func prepareComplexOpen(t testing.TB, s *Session, sel string) {
	t.Helper()
	ctx := t.Context()
	if _, err := s.Exec(ctx, "CREATE PROCEDURE complex_open(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR "+sel+"; END; $$"); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestProcedurePagedComplexOpen(t *testing.T) {
	for _, disk := range []bool{false, true} {
		for _, sel := range []string{cursorLead, cursorUnordered, cursorTotals, cursorGroups, cursorScalar, cursorComputed} {
			t.Run(sel, func(t *testing.T) {
				s := pagedProcedureSession(t, disk, 192)
				ctx := t.Context()
				prepareComplexOpen(t, s, sel)
				defer s.Rollback(ctx)
				if sel == cursorGroups {
					if _, err := s.Exec(ctx, "UPDATE cursor_input SET n=0 WHERE id=190"); err != nil {
						t.Fatal(err)
					}
				}
				pagedCall(t, s, "CALL complex_open('report')")
				c, err := s.Query(ctx, "FETCH ALL FROM report")
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				n := 1
				switch sel {
				case cursorComputed:
					n = 8
				case cursorScalar:
					n = 64
				case cursorLead:
					n = 192
				case cursorUnordered:
					n = 69
				}
				for i := range n {
					if !c.Next() {
						t.Fatal("missing row", i)
					}
					check := func(col, want int) {
						got, ok := c.Cell(col).Int64()
						if !ok || got != int64(want) {
							t.Fatalf("disk=%v row %d col %d got %d ok=%v want %d", disk, i, col, got, ok, want)
						}
					}
					switch sel {
					case cursorComputed:
						check(0, 12-i)
					case cursorScalar:
						check(0, i*3+3)
					case cursorLead:
						check(0, i)
						if i+80 < n {
							check(1, i+80)
						} else {
							check(1, -1)
						}
					case cursorUnordered:
						check(0, i+64)
					case cursorTotals:
						check(0, 189)
						check(1, 191*192/2-3)
					case cursorGroups:
						check(0, 0)
						check(1, 2)
					}
				}
				if c.Next() {
					t.Fatal("extra row")
				}
			})
		}
	}
}

func BenchmarkProcedurePagedComplexOpen(b *testing.B) {
	for _, tc := range []struct {
		name, sel string
		count     int
	}{{"computed", cursorComputed, 8}, {"scalar", cursorScalar, 341}, {"lead", cursorLead, 1024}, {"rowNumber", cursorUnordered, 69}, {"aggregate", cursorTotals, 1}, {"distinct", "SELECT DISTINCT n FROM cursor_input", 1024}} {
		b.Run(tc.name, func(b *testing.B) {
			s := pagedProcedureSession(b, false, 1024)
			ctx := b.Context()
			prepareComplexOpen(b, s, tc.sel)
			defer s.Rollback(ctx)
			p, err := s.Prepare(ctx, "CALL complex_open('report')")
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
			b.ReportAllocs()
			for b.Loop() {
				if err = p.QueryInto(ctx, nil, &c); err != nil {
					b.Fatal(err)
				}
				if err = c.Close(); err != nil {
					b.Fatal(err)
				}
				if portal := s.conn.portals.find("report"); portal == nil || portal.rowCount != tc.count {
					b.Fatal("unexpected row count")
				}
				if _, err = closeStmt.Exec(ctx, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
