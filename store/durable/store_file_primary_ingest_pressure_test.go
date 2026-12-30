package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/cores"
)

type pressureIngestSource struct {
	rows []struct {
		k, v []byte
	}
	pos  int
	mark int
}

func (s *pressureIngestSource) Next() (key, value []byte, remove, ok bool, err error) {
	if s.pos >= len(s.rows) {
		return nil, nil, false, false, nil
	}
	r := s.rows[s.pos]
	s.pos++
	return r.k, r.v, false, true, nil
}

func (s *pressureIngestSource) Mark()         { s.mark = s.pos }
func (s *pressureIngestSource) Rewind() error { s.pos = s.mark; return nil }

func makeTestIngestRows(n int, multiShape bool) *pressureIngestSource {
	src := &pressureIngestSource{}
	src.rows = make([]struct{ k, v []byte }, n)
	for i := range n {
		key := fmt.Appendf(nil, "k%08d", i)
		var val []byte
		if multiShape {
			switch i % 6 {
			case 0:
				val = fmt.Appendf(nil, `{"a":"https://cdn.example.com/u/%08d.jpg","b":"payload-%06d","c":%d,"tag":"alpha"}`, i, i, i)
			case 1:
				val = fmt.Appendf(nil, `{"a":"https://cdn.example.com/u/%08d.jpg","b":"payload-%06d","c":%d,"d":true,"tag":"beta"}`, i, i, i)
			case 2:
				// Non-ASCII UTF-8 exercises ingestCheckAhead fallback to sequential validator.
				val = fmt.Appendf(nil, `{"a":"https://cdn.example.com/u/%08d.jpg","b":"café-%06d","c":%d,"tag":"gamma"}`, i, i, i)
			case 3:
				val = fmt.Appendf(nil, `{"a":"https://cdn.example.com/u/%08d.jpg","b":"payload-%06d","e":[%d,%d],"tag":"delta"}`, i, i, i, i+1)
			case 4:
				val = fmt.Appendf(nil, `{"a":"https://cdn.example.com/u/%08d.jpg","b":"payload-%06d","f":"%s","tag":"eps"}`, i, i, strings.Repeat("x", 180))
			default:
				val = fmt.Appendf(nil, `{"a":"https://cdn.example.com/u/%08d.jpg","b":"payload-%06d","c":%d,"g":{"k1":"v1","k2":"v2"},"tag":"zeta"}`, i, i, i)
			}
		} else {
			val = fmt.Appendf(nil, `{"a":"https://cdn.example.com/u/%08d.jpg","b":"%s","c":%d,"d":"stream-video-ts-chrome-macos-15"}`,
				i, strings.Repeat("p", 120), i)
		}
		src.rows[i].k = key
		src.rows[i].v = val
	}
	return src
}

func makeIncompressibleIngestRows(n int) *pressureIngestSource {
	const hexDigits = "0123456789abcdef"
	src := &pressureIngestSource{}
	src.rows = make([]struct{ k, v []byte }, n)
	var x uint64 = 0x9e3779b97f4a7c15
	nextHex := func(dst []byte) {
		for j := 0; j < len(dst); j += 16 {
			x ^= x << 13
			x ^= x >> 7
			x ^= x << 17
			v := x
			for k := 0; k < 16 && j+k < len(dst); k++ {
				dst[j+k] = hexDigits[v&0xf]
				v >>= 4
			}
		}
	}
	var payload [1100]byte
	for i := range n {
		nextHex(payload[:])
		src.rows[i].k = fmt.Appendf(nil, "k%08d", i)
		src.rows[i].v = fmt.Appendf(nil, `{"id":%d,"p":"%s"}`, i, payload)
	}
	return src
}

// TestIngestSortedRelievesPageCachePinned verifies that IngestSorted flushes
// and retries on ErrPageCachePinned (not just ErrCheckpointRequired) under both
// BeginRedoOwned and DeferSyncs when the table page cache is tight.
func TestIngestSortedRelievesPageCachePinned(t *testing.T) {
	for _, mode := range []string{"redo-owned", "deferred"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "tight.vjc")
			f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			opts := Options{
				ResidentBytes:     48 << 20, // default 48 MiB cache; >60 MiB of leaves forces ErrPageCachePinned
				MaxKeyBytes:       64,
				MaxDocumentBytes:  16 << 10,
				MaxBatchDocuments: 256,
				Durability:        DurabilitySync,
			}
			tbl, err := Create(f, opts)
			if err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			defer func() {
				if tbl != nil {
					if err := tbl.Close(); err != nil {
						t.Errorf("close: %v", err)
					}
				}
			}()
			if mode == "redo-owned" {
				if err := tbl.BeginRedoOwned(); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := tbl.DeferSyncs(); err != nil {
					t.Fatal(err)
				}
			}
			const rows = 50_000
			src := makeIncompressibleIngestRows(rows)
			stats, err := tbl.IngestSorted(src)
			if err != nil {
				t.Fatalf("IngestSorted (%s): %v", mode, err)
			}
			if stats.Inserted != rows {
				t.Fatalf("inserted=%d, want %d", stats.Inserted, rows)
			}
			if mode == "redo-owned" {
				if err := tbl.EndRedoOwned(); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := tbl.ResumeSyncs(); err != nil {
					t.Fatal(err)
				}
			}
			if err := tbl.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			tbl = nil
			rf, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer rf.Close()
			report, err := Verify(rf)
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			if !report.OK() || report.Documents != rows {
				t.Fatalf("Verify ok=%v documents=%d findings=%v, want %d", report.OK(), report.Documents, report.Findings, rows)
			}
		})
	}
}

// TestIngestSortedParallelAppendParity checks parallel append wave encoding
// against multi-shape rows (including non-ASCII UTF-8 fallback rows) and
// verifies every row reads back identically and passes Verify().
func TestIngestSortedParallelAppendParity(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		name := "unindexed"
		if indexed {
			name = "indexed"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "par.vjc")
			f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			opts := Options{
				ResidentBytes:     48 << 20,
				MaxKeyBytes:       64,
				MaxDocumentBytes:  16 << 10,
				MaxBatchDocuments: 256,
				Durability:        DurabilitySync,
			}
			if indexed {
				opts.Indexes = []store.IndexDefinition{{Name: "by_tag", Paths: []string{"/tag"}}}
			}
			tbl, err := Create(f, opts)
			if err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			defer func() {
				if tbl != nil {
					if err := tbl.Close(); err != nil {
						t.Errorf("close: %v", err)
					}
				}
			}()
			if err := tbl.BeginRedoOwned(); err != nil {
				t.Fatal(err)
			}
			wavesBefore := ingestParallelAppendWaves.Load()
			const rows = 35_000
			src := makeTestIngestRows(rows, true)
			stats, err := tbl.IngestSorted(src)
			if err != nil {
				t.Fatalf("IngestSorted: %v", err)
			}
			if stats.Inserted != rows {
				t.Fatalf("inserted=%d, want %d", stats.Inserted, rows)
			}
			wavesAfter := ingestParallelAppendWaves.Load()
			if !indexed && cores.Count() > 1 && wavesAfter == wavesBefore {
				t.Fatalf("expected parallel append waves to execute on %d cores, got 0", cores.Count())
			}
			if err := tbl.EndRedoOwned(); err != nil {
				t.Fatal(err)
			}
			snap, err := tbl.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			var got []byte
			for i := 0; i < rows; i += 97 {
				var ok bool
				var getErr error
				got, ok, getErr = snap.AppendRaw(got[:0], src.rows[i].k)
				if getErr != nil || !ok {
					_ = snap.Close()
					t.Fatalf("missing key %q: ok=%v err=%v", src.rows[i].k, ok, getErr)
				}
				if string(got) != string(src.rows[i].v) {
					_ = snap.Close()
					t.Fatalf("row %d mismatch:\ngot =%s\nwant=%s", i, got, src.rows[i].v)
				}
			}
			if err := snap.Close(); err != nil {
				t.Fatal(err)
			}
			if err := tbl.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			tbl = nil
			rf, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer rf.Close()
			report, err := Verify(rf)
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			if !report.OK() || report.Documents != rows {
				t.Fatalf("Verify ok=%v documents=%d findings=%v, want %d", report.OK(), report.Documents, report.Findings, rows)
			}
		})
	}
}

func TestBulkLeafStreamCommitVerifyAndFallback(t *testing.T) {
	t.Run("multi_tablet_commit_verify", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "bulk_stream.vjc")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		opts := Options{
			Backend:          BackendPortable,
			ResidentBytes:    32 << 20,
			MaxDocumentBytes: 1 << 20,
			MaxKeyBytes:      256,
		}
		tbl, err := Create(f, opts)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		defer func() {
			if tbl != nil {
				_ = tbl.Close()
			}
		}()
		if err := tbl.DeferSyncs(); err != nil {
			t.Fatal(err)
		}
		// Force multiple tablets with small tablet fill limit? Actually 45k rows
		// of ~400 B each gives ~100+ leaves; lower ingestTabletFillLeaves temporarily
		// to exercise multi-tablet macro splits deterministically.
		prevFill := ingestTabletFillLeaves
		ingestTabletFillLeaves = 2
		defer func() { ingestTabletFillLeaves = prevFill }()

		stream, err := tbl.BeginBulkLeafStream(true)
		if err != nil {
			t.Fatal(err)
		}
		const rows = 20_000
		src := makeTestIngestRows(rows, true)
		for i := range rows {
			if err := stream.Append(src.rows[i].k, src.rows[i].v); err != nil {
				t.Fatalf("append %d: %v", i, err)
			}
		}
		stats, err := stream.Commit()
		if err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if stats.Inserted != rows || stats.Generations < 2 {
			t.Fatalf("stats=%+v, want inserted=%d generations>=2", stats, rows)
		}
		if err := tbl.ResumeSyncs(); err != nil {
			t.Fatal(err)
		}
		snap, err := tbl.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		var got []byte
		for i := 0; i < rows; i += 37 {
			var ok bool
			got, ok, err = snap.AppendRaw(got[:0], src.rows[i].k)
			if err != nil || !ok || string(got) != string(src.rows[i].v) {
				_ = snap.Close()
				t.Fatalf("row %d mismatch: ok=%v err=%v", i, ok, err)
			}
		}
		if err := snap.Close(); err != nil {
			t.Fatal(err)
		}
		if err := tbl.Close(); err != nil {
			t.Fatal(err)
		}
		tbl = nil

		rf, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer rf.Close()
		report, err := Verify(rf)
		if err != nil {
			t.Fatalf("Verify: %v", err)
		}
		if !report.OK() || report.Documents != rows {
			t.Fatalf("Verify ok=%v documents=%d findings=%v, want %d", report.OK(), report.Documents, report.Findings, rows)
		}
	})

	t.Run("drain_and_abort_truncate", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "bulk_stream_abort.vjc")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		tbl, err := Create(f, Options{
			Backend:          BackendPortable,
			ResidentBytes:    32 << 20,
			MaxDocumentBytes: 1 << 20,
			MaxKeyBytes:      256,
		})
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		defer tbl.Close()
		if err := tbl.DeferSyncs(); err != nil {
			t.Fatal(err)
		}
		baseInfo, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		stream, err := tbl.BeginBulkLeafStream(true)
		if err != nil {
			t.Fatal(err)
		}
		const rows = 5_000
		src := makeTestIngestRows(rows, true)
		for i := range rows {
			if err := stream.Append(src.rows[i].k, src.rows[i].v); err != nil {
				t.Fatalf("append %d: %v", i, err)
			}
		}
		// Out-of-order key must trigger ErrBulkStreamFallback.
		if err := stream.Append(src.rows[0].k, src.rows[0].v); !errors.Is(err, ErrBulkStreamFallback) {
			t.Fatalf("out-of-order Append = %v, want ErrBulkStreamFallback", err)
		}
		count := 0
		if err := stream.DrainRecords(func(k, v []byte) error {
			if string(k) != string(src.rows[count].k) || string(v) != string(src.rows[count].v) {
				t.Fatalf("drain row %d mismatch", count)
			}
			count++
			return nil
		}); err != nil {
			t.Fatalf("DrainRecords: %v", err)
		}
		if count != rows {
			t.Fatalf("drained %d rows, want %d", count, rows)
		}
		afterInfo, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if afterInfo.Size() > baseInfo.Size()+4096 {
			t.Fatalf("file grew after Abort: before=%d after=%d", baseInfo.Size(), afterInfo.Size())
		}
		if !tbl.IsEmpty() {
			t.Fatal("expected table to remain empty after DrainRecords/Abort")
		}
	})
}
