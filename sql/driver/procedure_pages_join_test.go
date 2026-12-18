package driver

import "testing"

func TestProcedurePagedLocalJoin(t *testing.T) {
	for _, disk := range []bool{false, true} {
		s := pagedProcedureSession(t, disk, 99)
		ctx := t.Context()
		for _, tc := range []struct {
			kind string
			want int
		}{{"INNER", 97}, {"LEFT", 98}, {"RIGHT", 98}, {"FULL", 99}, {"CROSS", 98 * 98}} {
			on := " ON a.id=b.n"
			if tc.kind == "CROSS" {
				on = ""
			}
			if _, err := s.Exec(ctx, "CREATE PROCEDURE pages_"+tc.kind+"(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR SELECT a.id,b.id FROM cursor_input a "+tc.kind+" JOIN cursor_input b"+on+"; END; $$"); err != nil {
				t.Fatal(err)
			}
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			for _, sql := range []string{"UPDATE cursor_input SET n=111 WHERE id=2", "DELETE FROM cursor_input WHERE id=42"} {
				if _, err := s.Exec(ctx, sql); err != nil {
					t.Fatal(err)
				}
			}
			pagedCall(t, s, "CALL pages_"+tc.kind+"('report')")
			p := s.conn.portals.find("report")
			if p == nil {
				t.Fatal("missing portal")
			}
			if p.rowCount != tc.want {
				t.Fatalf("disk=%v join=%s got %d want %d", disk, tc.kind, p.rowCount, tc.want)
			}
			if err := s.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func BenchmarkProcedurePagedJoin(b *testing.B) {
	for _, mode := range []string{"memory", "durable"} {
		b.Run(mode, func(b *testing.B) {
			s := pagedProcedureSession(b, mode == "durable", 128)
			ctx := b.Context()
			if _, err := s.Exec(ctx, "CREATE PROCEDURE joined(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR SELECT a.id,b.id FROM cursor_input a LEFT JOIN cursor_input b ON a.id=b.n; END; $$"); err != nil {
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
			b.ReportAllocs()
			for b.Loop() {
				if err = p.QueryInto(ctx, nil, &c); err != nil {
					b.Fatal(err)
				}
				if err = c.Close(); err != nil {
					b.Fatal(err)
				}
				if p := s.conn.portals.find("report"); p == nil || p.rowCount != 128 {
					b.Fatal("missing result")
				}
				if _, err = closeStmt.Exec(ctx, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
