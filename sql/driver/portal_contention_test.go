package driver

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
	"github.com/thesyncim/vibedb/query"
)

// Keep all sessions alive to ensure each reports its own results and no
// connection can borrow the same VM frame or detached portals.
func BenchmarkProcedureReportsOverlapping(b *testing.B) {
	var sessions [8]*Session
	var calls [8]*Prepared
	var rows [8]Cursor
	for i := range sessions {
		sessions[i] = resultsSession(b)
		p, err := sessions[i].Prepare(b.Context(), callTickets)
		if err != nil {
			b.Fatal(err)
		}
		calls[i] = p
		defer p.Close()
	}
	benchalloc.Run(b, true, func() {
		for i, s := range sessions {
			runProcedureReport(b, s, calls[i], &rows[i])
		}
	})
}

// Include acquisition and release in every iteration.
func BenchmarkProcedureScratchOverlapping(b *testing.B) {
	ctx := b.Context()
	var sources [8]spillSource
	var local [8]ProcedureCursors
	var registries [8]PortalRegistry
	benchalloc.Run(b, true, func() {
		for i := range registries {
			registries[i].acquireBuffers()
			sources[i] = spillSource{limit: 32 + i}
			if err := local[i].OpenCursor(ctx, 1, []string{"id"}, &sources[i]); err != nil {
				b.Fatal(err)
			}
		}
		for i := range registries {
			if local[i].slots[0].rowCount != 32+i {
				b.Fatal(i)
			}
			local[i].ResetCursors()
			registries[i].release()
		}
	})
}

func BenchmarkProcedureDetachedWideHeaders(b *testing.B) {
	ctx := b.Context()
	var source spillSource
	var local ProcedureCursors
	var columns [32]string
	var schema [32]query.OutputColumn
	benchalloc.Run(b, true, func() {
		source = spillSource{limit: 16}
		if err := local.OpenCursorSchema(ctx, 1, columns[:], &source, schema[:]); err != nil {
			b.Fatal(err)
		}
		if local.slots[0].rowCount != 16 || len(local.slots[0].columns) != 32 {
			b.Fatal("invalid wide snapshot")
		}
		local.ResetCursors()
	})
}

// Start workers before the timed batch. Each worker acquires, uses and
// releases its own registry and snapshot on every iteration.
func BenchmarkProcedureScratchConcurrent(b *testing.B) {
	ctx := b.Context()
	type worker struct {
		r   PortalRegistry
		s   ProcedureCursors
		src spillSource
	}
	var workers [8]worker
	benchalloc.Concurrent(b, len(workers), func(i int) error {
		w := &workers[i]
		w.r.acquireBuffers()
		w.src = spillSource{limit: 32 + i}
		err := w.s.OpenCursor(ctx, 1, []string{"id"}, &w.src)
		if err == nil && w.s.slots[0].rowCount != 32+i {
			err = errors.New("invalid concurrent snapshot")
		}
		w.s.ResetCursors()
		w.r.release()
		return err
	})
}
