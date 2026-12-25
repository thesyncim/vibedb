package shardservice

import (
	"errors"
	"fmt"
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
)

func TestReplicatedSQLResultRows(t *testing.T) {
	for _, tc := range []struct {
		asked uint64
		want  int
	}{
		{0, -1},
		{1, 1},
		{50_000, 50_000},
		{100_000, 100_000},
		{150_000, 150_000},
		{maxRows, maxRows},
		{maxRows + 1, maxRows},
	} {
		req := &ShardRequest{MaxRows: tc.asked}
		if got := replicatedSQLResultRows(req); got != tc.want {
			t.Errorf("MaxRows=%d: got %d, want %d", tc.asked, got, tc.want)
		}
	}
}

// TestReplicatedSQLOver100kRows verifies that omitting MaxRows allows results
// past the former 100,000-row cap: tiny results fit in a single columnar frame
// bounded by ResultBytes, and wider results stream across multiple bounded
// columnar cursor frames in exact order without materializing the full result.
func TestReplicatedSQLOver100kRows(t *testing.T) {
	const totalRows = 120_000

	t.Run("SingleFrameWithinByteBudget", func(t *testing.T) {
		var docs store.Segment
		for range totalRows {
			if _, err := docs.Append([]byte(`{"v":null}`)); err != nil {
				t.Fatal(err)
			}
		}
		stmt, err := query.PrepareStatement(`SELECT v FROM docs`)
		if err != nil {
			t.Fatal(err)
		}
		// Under a 4 MiB cell-budgeted RunInto, 120k rows fail on ByteLimit
		// (NOT the former 100k row limit), so sqlCursorContinues triggers paging.
		exec := query.Exec{
			Options: query.ExecOptions{
				ResultRows:  replicatedSQLResultRows(&ShardRequest{}),
				ResultBytes: MaxReplicatedSQLResultBytes,
			},
		}
		_, err = stmt.RunInto(&exec, query.FromSegment(&docs), nil)
		exec.Release()
		if err == nil || !sqlCursorContinues(err) {
			t.Fatalf("expected cursor-continuable byte budget error, got: %v", err)
		}
		var budgetErr *query.ResultBudgetError
		if !errors.As(err, &budgetErr) || budgetErr.RowLimit != -1 || budgetErr.ByteLimit != MaxReplicatedSQLResultBytes {
			t.Fatalf("unexpected budget error: %v", err)
		}
		// Without the 100k row cap, 120k NULL rows still fit cleanly in one
		// compressed columnar reply frame (< 4 MiB) and decode back intact.
		exec = query.Exec{
			Options: query.ExecOptions{
				ResultRows:  replicatedSQLResultRows(&ShardRequest{}),
				ResultBytes: 8 << 20,
			},
		}
		cursor, err := stmt.RunInto(&exec, query.FromSegment(&docs), nil)
		if err != nil {
			t.Fatalf("120k NULL rows under ResultRows=%d failed: %v", exec.Options.ResultRows, err)
		}
		var dst []byte
		dst, err = encodeSQLReadCursorInto(dst, cursor, stmt.Columns(), MaxReplicatedSQLResultBytes, nil)
		exec.Release()
		if err != nil {
			t.Fatalf("encodeSQLReadCursorInto(120k rows): %v", err)
		}
		var ws ResponseDecodeWorkspace
		resp, err := DecodeReplicatedSQLResponseInto(dst, &ws)
		if err != nil {
			t.Fatalf("DecodeReplicatedSQLResponseInto(120k rows in %d B): %v", len(dst), err)
		}
		if resp.Rows.Len() != totalRows {
			t.Fatalf("decoded rows = %d, want %d", resp.Rows.Len(), totalRows)
		}
		if len(dst) > MaxReplicatedSQLResultBytes {
			t.Fatalf("frame bytes = %d > %d", len(dst), MaxReplicatedSQLResultBytes)
		}
		t.Logf("single-frame %d rows encoded in %d bytes", totalRows, len(dst))
	})

	t.Run("MultiFrameCursorStreamsOver100kRows", func(t *testing.T) {
		const pageBytes = 64 << 10
		var docs store.Segment
		var buf [128]byte
		for i := range totalRows {
			doc := fmt.Appendf(buf[:0], `{"id":%d,"pad":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}`, i)
			if _, err := docs.Append(doc); err != nil {
				t.Fatal(err)
			}
		}
		stmt, err := query.PrepareStatement(`SELECT id, pad FROM docs`)
		if err != nil {
			t.Fatal(err)
		}
		exec := query.Exec{
			Options: query.ExecOptions{
				ResultRows:  -1,
				ResultBytes: -1,
			},
		}
		defer exec.Release()
		pending, err := stmt.RunInto(&exec, query.FromSegment(&docs), nil)
		if err != nil {
			t.Fatal(err)
		}
		c := &sqlCursor{id: 1, pending: pending}
		for _, name := range stmt.Columns() {
			c.columns = append(c.columns, Column{Name: name, TypeOID: pgOIDJSON})
		}
		var ws ResponseDecodeWorkspace
		got := 0
		frames := 0
		maxFrame := 0
		var ms runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&ms)
		baseHeap := ms.HeapAlloc
		peakFrameHeap := uint64(0)
		cols := len(c.columns)
		for !c.pending.Exhausted() {
			frame, err := beginCursorFrame(c.columns)
			if err != nil {
				t.Fatal(err)
			}
			page := sqlCursorPage{wire: beginResultRows(frame, cols, maxFrameBody)}
			limit := pageBytes
			for !c.pending.Exhausted() {
				n, err := c.pending.NextRun(min(sqlCursorInputRows, maxRows-page.count), nil)
				if err != nil {
					page.abandon()
					t.Fatalf("page %d NextRun: %v", frames, err)
				}
				if n == 0 {
					break
				}
				page.run.SetRun(&c.pending, cols, n)
				fit, size := page.run.Fit(0, limit)
				if fit == 0 && page.count == 0 {
					fit, size = 1, limit
				}
				c.pending.Unread(n - fit)
				if err := page.add(fit); err != nil {
					page.abandon()
					t.Fatalf("page %d add: %v", frames, err)
				}
				limit -= size
				if fit < n || limit <= 0 || page.count >= maxRows {
					break
				}
			}
			more := !c.pending.Exhausted()
			cursorID := uint64(0)
			if more {
				cursorID = c.id
			}
			encoded, err := finishCursorFrame(page.finish(), c.observed, cursorID)
			if err != nil {
				t.Fatalf("finish page %d: %v", frames, err)
			}
			frames++
			if len(encoded) > maxFrame {
				maxFrame = len(encoded)
			}
			decoded, err := DecodeReplicatedSQLResponseInto(encoded, &ws)
			if err != nil {
				t.Fatalf("decode page %d (%d B): %v", frames, len(encoded), err)
			}
			if more && decoded.CursorID != c.id {
				t.Fatalf("page %d cursor ID = %d, want %d", frames, decoded.CursorID, c.id)
			}
			n := decoded.Rows.Len()
			idCol := decoded.Rows.Column(0)
			for i := range n {
				v, ok := idCol[i].Int64()
				if !ok || v != int64(got+i) {
					t.Fatalf("row %d id = (%d, %v), want %d", got+i, v, ok, got+i)
				}
			}
			got += n
			if frames%16 == 0 {
				runtime.ReadMemStats(&ms)
				if ms.HeapAlloc > baseHeap && ms.HeapAlloc-baseHeap > peakFrameHeap {
					peakFrameHeap = ms.HeapAlloc - baseHeap
				}
			}
		}
		if got != totalRows {
			t.Fatalf("streamed rows = %d, want %d", got, totalRows)
		}
		if frames < 2 {
			t.Fatalf("expected multi-frame reply, got %d frame(s)", frames)
		}
		if maxFrame > pageBytes+1024 {
			t.Fatalf("max frame = %d B, want <= %d B", maxFrame, pageBytes+1024)
		}
		t.Logf("streamed %d rows across %d frames (max frame %d B, peak heap delta %d B)",
			got, frames, maxFrame, peakFrameHeap)
	})
}

func TestReplicatedSQLSingleFrameZeroAllocs(t *testing.T) {
	var docs store.Segment
	for i := range 32 {
		if _, err := docs.Append(fmt.Appendf(nil, `{"id":%d,"s":"ok"}`, i)); err != nil {
			t.Fatal(err)
		}
	}
	stmt, err := query.PrepareStatement(`SELECT id, s FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	var exec query.Exec
	defer exec.Release()
	cursor, err := stmt.RunInto(&exec, query.FromSegment(&docs), nil)
	if err != nil {
		t.Fatal(err)
	}
	names := stmt.Columns()
	dst := make([]byte, 0, 8<<10)
	var ws ResponseDecodeWorkspace
	// Warm up pooled stream writer, decoder, workspace, and dst.
	dst, err = encodeSQLReadCursorInto(dst[:0], cursor, names, MaxReplicatedSQLResultBytes, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeReplicatedSQLResponseInto(dst, &ws); err != nil {
		t.Fatal(err)
	}
	allocs := alloctest.PerRun(50, func() {
		var encErr error
		dst, encErr = encodeSQLReadCursorInto(dst[:0], cursor, names, MaxReplicatedSQLResultBytes, nil)
		if encErr != nil {
			t.Fatal(encErr)
		}
		resp, decErr := DecodeReplicatedSQLResponseInto(dst, &ws)
		if decErr != nil || resp.Rows.Len() != 32 {
			t.Fatalf("decode: rows=%d err=%v", resp.Rows.Len(), decErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm single-frame encode+decode allocs = %v, want 0", allocs)
	}
}

func BenchmarkReplicatedSQLSingleFrameEncodeDecode(b *testing.B) {
	for _, rows := range []int{1, 32, 1024} {
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			var docs store.Segment
			for i := range rows {
				if _, err := docs.Append(fmt.Appendf(nil, `{"id":%d,"s":"ok"}`, i)); err != nil {
					b.Fatal(err)
				}
			}
			stmt, err := query.PrepareStatement(`SELECT id, s FROM docs`)
			if err != nil {
				b.Fatal(err)
			}
			var exec query.Exec
			defer exec.Release()
			cursor, err := stmt.RunInto(&exec, query.FromSegment(&docs), nil)
			if err != nil {
				b.Fatal(err)
			}
			names := stmt.Columns()
			dst := make([]byte, 0, 64<<10)
			var ws ResponseDecodeWorkspace
			dst, err = encodeSQLReadCursorInto(dst[:0], cursor, names, MaxReplicatedSQLResultBytes, nil)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := DecodeReplicatedSQLResponseInto(dst, &ws); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var encErr error
				dst, encErr = encodeSQLReadCursorInto(dst[:0], cursor, names, MaxReplicatedSQLResultBytes, nil)
				if encErr != nil {
					b.Fatal(encErr)
				}
				resp, decErr := DecodeReplicatedSQLResponseInto(dst, &ws)
				if decErr != nil || resp.Rows.Len() != rows {
					b.Fatalf("decode: rows=%d err=%v", resp.Rows.Len(), decErr)
				}
			}
		})
	}
}
