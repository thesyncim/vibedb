package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCopyBulkIngestTypedAcrossGenerations(t *testing.T) {
	// Force publication between leaves and a new sibling tablet on append.
	defer func(leaves, limit int) {
		ingestLeavesPerGeneration, ingestTabletLeafLimit = leaves, limit
	}(ingestLeavesPerGeneration, ingestTabletLeafLimit)
	ingestLeavesPerGeneration, ingestTabletLeafLimit = 1, 2
	const n = storeio.CompactPrimaryStripeMaxRows*2 + 17
	ids := make([]int64, n)
	want := make(map[string]string, n)
	for i := range ids {
		ids[i] = int64(i)
		want[ingestKey(i)] = fmt.Sprintf(`{"i":%d}`, i)
	}
	src := &CopyTypedIngestSource{
		QuotedKeys: []string{`"i":`},
		RowCount:   n,
		KeyAt: func(dst []byte, i int) []byte {
			return append(dst, ingestKey(i)...)
		},
		Window: func(start, count int, dst []storeio.TypedIngestColumn) []storeio.TypedIngestColumn {
			return append(dst[:0], storeio.TypedIngestColumn{
				Kind: storeio.TypedIngestInt64, Ints: ids[start : start+count],
			})
		},
	}
	opts := ingestTestOptions()
	table, file, _ := newIngestTable(t, opts)
	defer file.Close()
	stats, err := table.CopyBulkIngestTyped(src)
	if err != nil || stats.Rows != n || stats.Inserted != n ||
		stats.Generations < 3 || stats.LeavesWritten != stats.Generations {
		t.Fatalf("typed ingest = %+v, %v", stats, err)
	}
	if _, err := table.CopyBulkIngestTyped(src); !errors.Is(err, ErrIngestUnsupported) {
		t.Fatalf("typed ingest into nonempty table = %v", err)
	}
	checkIngestContent(t, table, want)
	if err := table.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	checkIngestContent(t, reopened, want)
}

func makeCopyBulkTestRows(n int) []CopyBulkRow {
	rows := make([]CopyBulkRow, n)
	var numBuf [32]byte
	for i := range n {
		nb := strconv.AppendInt(numBuf[:0], int64(i+1), 10)
		key, _ := orderedkey.AppendNumber(nil, nb, orderedkey.Ascending)
		active := "false"
		if i%2 == 0 {
			active = "true"
		}
		val := fmt.Appendf(nil,
			`{"active":%s,"id":%d,"label":"payload_row_%d","ratio":%.3f,"seq":%d,"ts":"2026-01-15T00:00:01.000000Z"}`,
			active, i+1, i%256, float64(i+1)*0.125, (i+1)*17,
		)
		rows[i] = CopyBulkRow{Key: key, Value: val}
	}
	return rows
}

func TestCopyBulkIngestSortedParityAndReload(t *testing.T) {
	const n = 5000
	rows := makeCopyBulkTestRows(n)
	path := filepath.Join(t.TempDir(), "copybulk.db")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	tbl, err := Create(f, Options{PageSize: 4096, MaxPageSize: 65536})
	if err != nil {
		t.Fatal(err)
	}
	if !tbl.CanIngestSorted() {
		t.Fatal("expected fresh 4KiB/64KiB table to support sorted ingest")
	}

	// Reject non-ascending order before mutating table.
	bad := []CopyBulkRow{rows[10], rows[5]}
	if _, err := tbl.CopyBulkIngestAscending(bad); err == nil {
		t.Fatal("expected ErrIngestOrder for descending input")
	}

	stats, err := tbl.CopyBulkIngestAscending(rows)
	if err != nil {
		t.Fatalf("CopyBulkIngestAscending: %v", err)
	}
	if stats.Inserted != n || stats.Rows != n {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	// Verify point lookup, UPDATE, and DELETE on ingested rows.
	var buf []byte
	got, found, err := tbl.AppendRaw(buf[:0], rows[1234].Key)
	if err != nil || !found || string(got) != string(rows[1234].Value) {
		t.Fatalf("AppendRaw mismatch: found=%v err=%v got=%q want=%q", found, err, got, rows[1234].Value)
	}
	updated := []byte(`{"active":true,"id":1235,"label":"updated","ratio":9.5,"seq":1,"ts":"2026-01-15T00:00:01.000000Z"}`)
	if _, err := tbl.Put(rows[1234].Key, updated); err != nil {
		t.Fatalf("Put update: %v", err)
	}
	if _, err := tbl.Delete(rows[2000].Key); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Verify(f); err != nil {
		t.Fatalf("Verify after Close: %v", err)
	}

	// Reopen and verify updated, deleted, and untouched rows.
	reopened, err := Open(f, Options{PageSize: 4096, MaxPageSize: 65536})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	got, found, err = reopened.AppendRaw(buf[:0], rows[1234].Key)
	if err != nil || !found || string(got) != string(updated) {
		t.Fatalf("reopened updated row mismatch: found=%v err=%v got=%q", found, err, got)
	}
	_, found, err = reopened.AppendRaw(buf[:0], rows[2000].Key)
	if err != nil || found {
		t.Fatalf("reopened deleted row still present: found=%v err=%v", found, err)
	}
	got, found, err = reopened.AppendRaw(buf[:0], rows[4999].Key)
	if err != nil || !found || string(got) != string(rows[4999].Value) {
		t.Fatalf("reopened tail row mismatch: found=%v err=%v got=%q", found, err, got)
	}
}

func BenchmarkCopyBulkIngestVsApplyWrites100k(b *testing.B) {
	const n = 100_000
	rows := makeCopyBulkTestRows(n)

	b.Run("IngestSorted", func(b *testing.B) {
		b.ReportAllocs()
		for iter := 0; b.Loop(); iter++ {
			b.StopTimer()
			f, err := os.OpenFile(filepath.Join(b.TempDir(), fmt.Sprintf("ing-%d.db", iter)), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			tbl, err := Create(f, Options{PageSize: 4096, MaxPageSize: 65536})
			if err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			if _, err := tbl.CopyBulkIngestSorted(NewCopyBulkSliceSource(rows)); err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			_ = tbl.Close()
			_ = f.Close()
			b.StartTimer()
		}
	})

	b.Run("ApplyWrites", func(b *testing.B) {
		b.ReportAllocs()
		for iter := 0; b.Loop(); iter++ {
			b.StopTimer()
			f, err := os.OpenFile(filepath.Join(b.TempDir(), fmt.Sprintf("app-%d.db", iter)), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				b.Fatal(err)
			}
			tbl, err := Create(f, Options{PageSize: 4096, MaxPageSize: 65536})
			if err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			chunk := max(1, tbl.MaxBatchDocuments())
			for start := 0; start < len(rows); start += chunk {
				end := min(start+chunk, len(rows))
				i := start
				err = tbl.ApplyWrites(func() ([]byte, []byte, bool, bool) {
					if i >= end {
						return nil, nil, false, false
					}
					r := rows[i]
					i++
					return r.Key, r.Value, false, true
				})
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			_ = tbl.Close()
			_ = f.Close()
			b.StartTimer()
		}
	})
}
