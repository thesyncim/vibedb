package driver

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
)

type spillSource struct {
	n, limit int
	buf      [32]byte
	closed   bool
}

func (s *spillSource) Next() bool { s.n++; return s.n <= s.limit }
func (s *spillSource) Cell(int) query.Cell {
	_, c := query.AppendInt64Cell(s.buf[:0], int64(s.n))
	return c
}
func (s *spillSource) Close() error { s.closed = true; return nil }

func openSpilledPortal(t testing.TB, n int) *PortalRegistry {
	t.Helper()
	var s ProcedureCursors
	t.Cleanup(s.ResetCursors)
	src := spillSource{limit: n}
	if err := s.OpenCursor(context.Background(), 1, []string{"id"}, &src); err != nil {
		t.Fatal(err)
	}
	p := &s.slots[0]
	if !src.closed || p.spill == nil || !p.spill.Spilled() || p.rowCount != n || p.cells != nil || p.data != nil {
		t.Fatal("expected detached disk projection")
	}
	var locals [1]sqlfunc.Value
	ok, err := s.ExecCursor(context.Background(), 1, sqlfunc.IntoTargets{Count: 1, Direction: sqlfunc.FetchAbsolute, Offset: -1}, locals[:])
	if !ok || err != nil || locals[0].Int64 != int64(n) {
		t.Fatalf("absolute -1: got %v %v %v", ok, locals, err)
	}
	r := &PortalRegistry{entries: []exportedPortal{{name: "c", serial: 1, procedurePortal: *p}}, bytes: p.bytes}
	*p = procedurePortal{}
	s.bytes = 0
	t.Cleanup(r.Reset)
	return r
}

func TestProcedurePortalSpill(t *testing.T) {
	const n = (64<<20)/64 + 1
	r := openSpilledPortal(t, n)
	var e query.Exec
	for _, tc := range []struct {
		command      string
		first, count int
	}{
		{"FETCH BACKWARD 500 FROM c", n - 1, 500},
		{"FETCH FIRST FROM c", 1, 1},
		{"FETCH LAST FROM c", n, 1},
	} {
		cmd, _, err := ParsePortalCommand(tc.command)
		if err != nil {
			t.Fatal(err)
		}
		cur, err := cmd.Fetch(r, &e)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < tc.count; i++ {
			if !cur.Next() {
				t.Fatal("missing row", i)
			}
			got, ok := cur.Cell(0).Int64()
			if !ok || int(got) != tc.first-i {
				t.Fatal(tc.command, i, got)
			}
		}
		if cur.Next() {
			t.Fatal("extra rows")
		}
	}
	r.RollbackTo(0)
	if r.bytes != 0 || len(r.entries) != 0 {
		t.Fatal("portal not released")
	}
}

func BenchmarkProcedureSpillSeek(b *testing.B) {
	r := openSpilledPortal(b, 100000)
	var e query.Exec
	cmd := PortalCommand{Name: "c", direction: "absolute"}
	b.ReportAllocs()
	for b.Loop() {
		cmd.count = 1 + (cmd.count+32767)%100000
		cur, err := cmd.Fetch(r, &e)
		if err != nil || !cur.Next() {
			b.Fatal(err)
		}
		if got, _ := cur.Cell(0).Int64(); int(got) != cmd.count {
			b.Fatal(got)
		}
	}
}

// A streaming source reports a late failure via Close. No partial portal
// may survive the failure, even when the last input page was already read.
type failedSpillSource struct {
	spillSource
	owner *ProcedureCursors
	spool *query.PortalSpool
}

func (s *failedSpillSource) Close() error {
	s.spool = s.owner.slots[0].spill
	return context.Canceled
}

func TestProcedurePortalSpillLateError(t *testing.T) {
	var cursors ProcedureCursors
	defer cursors.ResetCursors()
	src := failedSpillSource{spillSource: spillSource{limit: 20000}, owner: &cursors}
	if err := cursors.OpenCursor(context.Background(), 1, []string{"id"}, &src); err == nil {
		t.Fatal("expected source error")
	}
	if src.spool == nil || cursors.bytes != 0 || cursors.slots[0].spill != nil || cursors.slots[0].id != 0 {
		t.Fatal("partial cursor retained")
	}
	if _, err := src.spool.Row(0); err == nil {
		t.Fatal("spool was not closed")
	}
}

// Each iteration starts a fresh call and includes consumption, writes and
// cleanup. Anonymous file handles and buffers can be warm across calls.
// See BenchmarkPortalSpoolFreshFiles for cold file creation and close.
func BenchmarkProcedurePortalOpen(b *testing.B) {
	for _, tc := range []struct {
		name string
		n    int
	}{{"small", 2}, {"medium", 1000}, {"spill", 20000}} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := b.Context()
			var src spillSource
			b.ReportAllocs()
			for b.Loop() {
				var s ProcedureCursors
				src = spillSource{limit: tc.n}
				if err := s.OpenCursor(ctx, 1, []string{"id"}, &src); err != nil {
					b.Fatal(err)
				}
				if s.slots[0].rowCount != tc.n || !src.closed || (s.slots[0].spill != nil && s.slots[0].spill.Spilled()) != (tc.name == "spill") {
					b.Fatal("invalid snapshot")
				}
				s.ResetCursors()
			}
		})
	}
}

// A second call can outlive the first and a third can reuse the released
// slot without overwriting the second call's scrollable snapshot.
func TestProcedurePortalOverlappingSpills(t *testing.T) {
	var calls [3]ProcedureCursors
	for i := range calls {
		c := &calls[i]
		defer c.ResetCursors()
		if i == 2 {
			calls[0].ResetCursors()
		}
		src := spillSource{n: i * 100000, limit: i*100000 + 20000}
		if err := c.OpenCursor(t.Context(), 1, []string{"id"}, &src); err != nil {
			t.Fatal(err)
		}
	}
	for _, i := range []int{2, 1} {
		c := &calls[i]
		var locals [1]sqlfunc.Value
		ok, err := c.ExecCursor(t.Context(), 1, sqlfunc.IntoTargets{Count: 1, Direction: sqlfunc.FetchAbsolute, Offset: -1}, locals[:])
		if !ok || err != nil || locals[0].Int64 != int64(i*100000+20000) {
			t.Fatal(i, ok, err, locals)
		}
	}
}
