package driver

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
)

// CALL, a scroll into the middle of a spilled snapshot, and CLOSE use
// the same prepared statements in one transaction.
func widePortalCycle(t testing.TB, durable bool, width, rows int) func() {
	t.Helper()
	s := pagedProcedureSession(t, durable, rows)
	ctx := t.Context()
	sel := "SELECT id"
	for i := 1; i < width; i++ {
		sel += fmt.Sprintf(",n AS n%d", i)
	}
	if _, err := s.Exec(ctx, "CREATE PROCEDURE wide_report(INOUT p REFCURSOR) LANGUAGE plpgsql AS $$ BEGIN OPEN p FOR "+sel+" FROM cursor_input; END; $$"); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Rollback(ctx) })
	prepare := func(q string) *Prepared {
		p, err := s.Prepare(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { p.Close() })
		return p
	}
	p := prepare("CALL wide_report('report')")
	var fetch *Prepared
	closeStmt := prepare("CLOSE report")
	var c Cursor
	return func() {
		if err := p.QueryInto(ctx, nil, &c); err != nil {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if portal := s.conn.portals.find("report"); portal == nil || portal.rowCount != rows || portal.spill == nil || !portal.spill.Spilled() {
			t.Fatal("missing spill")
		}
		if fetch == nil {
			fetch = prepare(fmt.Sprintf("FETCH ABSOLUTE %d FROM report", rows/2))
		}
		if err := fetch.QueryInto(ctx, nil, &c); err != nil {
			t.Fatal(err)
		}
		if !c.Next() {
			t.Fatal("missing row")
		}
		id, ok := c.Cell(0).Int64()
		if !ok || id < 0 || id >= int64(rows) {
			t.Fatal(id)
		}
		for i := 1; i < width; i++ {
			if v, ok := c.Cell(i).Int64(); !ok || v != id {
				t.Fatal(i, v)
			}
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := closeStmt.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
}
func TestProcedureWideSpill(t *testing.T) {
	for _, disk := range []bool{false, true} {
		run := widePortalCycle(t, disk, 32, 640)
		for range 4 {
			run()
		}
	}
}
func BenchmarkProcedureWideSpillWarm(b *testing.B) {
	for _, mode := range []string{"memory", "durable"} {
		b.Run(mode, func(b *testing.B) { benchalloc.Run(b, true, widePortalCycle(b, mode == "durable", 32, 640)) })
	}
}

func TestProcedureOversizedExport(t *testing.T) {
	run := widePortalCycle(t, false, 512, 48)
	for range 4 {
		run()
	}
}

func BenchmarkProcedureOversizedExport(b *testing.B) {
	benchalloc.Run(b, true, widePortalCycle(b, false, 512, 48))
}
