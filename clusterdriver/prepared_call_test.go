package clusterdriver

import (
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"context"
	"errors"
	"testing"
)

func TestPreparedCapturePanicReleasesCancellation(t *testing.T) {
	s := pagedProcedureSession(t, true, 1)
	p := runtimePrepare(t, s, "DELETE FROM cursor_input WHERE id = ?")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	original := s.conn.exec.Options.Cancel
	func() {
		defer func() {
			if recover() != "visitor" {
				t.Fatal("visitor panic missing")
			}
		}()
		if err := p.CaptureMutationImagesInto(ctx, []any{int64(0)}, func(_, _, _ []byte) error { panic("visitor") }); err != nil {
			t.Fatal(err)
		}
	}()
	cancel()
	if s.conn.exec.Options.Cancel != original || s.conn.argsRawValidated {
		t.Fatal("leaked execution state")
	}
	if _, err := p.Exec(t.Context(), []any{int64(0)}); err != nil {
		t.Fatal(err)
	}
}
func TestReplicatedPagesRejectBusySession(t *testing.T) {
	p, _ := partialCursorInput(t, "SELECT id FROM docs")
	p.session.current = &Cursor{}
	defer func() { p.session.current = nil }()
	var pages ReplicatedPages
	if err := p.OpenPages(t.Context(), nil, &pages); !errors.Is(err, ErrCursorOpen) || pages.open {
		t.Fatal(err)
	}
}
func BenchmarkPreparedCall(b *testing.B) {
	for _, mode := range []string{"memory", "local"} {
		b.Run(mode, func(b *testing.B) {
			s := pagedProcedureSession(b, mode == "local", 1)
			ctx := b.Context()
			p, err := s.Prepare(ctx, "SELECT n FROM cursor_input WHERE id = ?")
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			args := []any{int64(0)}
			var c Cursor
			b.ReportAllocs()
			for b.Loop() {
				if err := p.QueryInto(ctx, args, &c); err != nil {
					b.Fatal(err)
				}
				if err := c.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
