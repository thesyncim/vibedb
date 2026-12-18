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
	benchmarkProcedureReports(b, 8)
}

func BenchmarkProcedureReportsOverlap32(b *testing.B) {
	benchmarkProcedureReports(b, 32)
}

func benchmarkProcedureReports(b *testing.B, n int) {
	sessions := make([]*Session, n)
	calls := make([]*Prepared, n)
	rows := make([]Cursor, n)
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
	benchmarkProcedureScratch(b, 8)
}

func BenchmarkProcedureScratchOverlap32(b *testing.B) {
	benchmarkProcedureScratch(b, 32)
}

func benchmarkProcedureScratch(b *testing.B, n int) {
	ctx := b.Context()
	sources := make([]spillSource, n)
	local := make([]ProcedureCursors, n)
	registries := make([]PortalRegistry, n)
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
	benchmarkProcedureHeaders(b, 32)
}

func BenchmarkProcedureDetachedOversizedHeaders(b *testing.B) {
	benchmarkProcedureHeaders(b, 512)
}

func benchmarkProcedureHeaders(b *testing.B, n int) {
	ctx := b.Context()
	var source spillSource
	var local ProcedureCursors
	columns := make([]string, n)
	schema := make([]query.OutputColumn, n)
	benchalloc.Run(b, true, func() {
		source = spillSource{limit: 16}
		if err := local.OpenCursorSchema(ctx, 1, columns, &source, schema); err != nil {
			b.Fatal(err)
		}
		if local.slots[0].rowCount != 16 || len(local.slots[0].columns) != len(columns) {
			b.Fatal("invalid wide snapshot")
		}
		local.ResetCursors()
	})
}

// Start workers before the timed batch. Each worker acquires, uses and
// releases its own registry and snapshot on every iteration.
func BenchmarkProcedureScratchConcurrent(b *testing.B) {
	benchmarkProcedureScratchConcurrent(b, 8)
}

func BenchmarkProcedureScratchConcurrent32(b *testing.B) {
	benchmarkProcedureScratchConcurrent(b, 32)
}

func benchmarkProcedureScratchConcurrent(b *testing.B, n int) {
	ctx := b.Context()
	type worker struct {
		r   PortalRegistry
		s   ProcedureCursors
		src spillSource
	}
	workers := make([]worker, n)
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

func TestProcedureOverlappingWideHeaders(t *testing.T) {
	const width = 512
	var columns [width]string
	var schema [width]query.OutputColumn
	var local [16]ProcedureCursors
	var source spillSource
	ctx := t.Context()
	run := func() {
		for i := range local {
			source = spillSource{n: i, limit: i + 1}
			schema[width-1].Ordinal = uint32(i)
			if err := local[i].OpenCursorSchema(ctx, 1, columns[:], &source, schema[:]); err != nil {
				t.Fatal(err)
			}
		}
		for i := range local {
			p := &local[i].slots[0]
			if p.schema[width-1].Ordinal != uint32(i) {
				t.Fatal("shared schema", i)
			}
			row, err := p.spill.Row(0)
			if err != nil {
				t.Fatal(err)
			}
			if v, ok := row[width-1].Int64(); !ok || v != int64(i+1) {
				t.Fatal("shared row", i, v)
			}
			local[i].ResetCursors()
		}
	}
	run()
	assertZeroAllocs(t, "overlapping wide cursors", 10, run)
}
