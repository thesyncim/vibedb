package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func openWidePointProjectTable(tb testing.TB, name string, n int) (*Table, [][]byte) {
	tb.Helper()
	file, err := os.OpenFile(filepath.Join(tb.TempDir(), name), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = file.Close() })
	tbl, err := Create(file, Options{Durability: DurabilitySync})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = tbl.Close() })

	keys := make([][]byte, n)
	var sb strings.Builder
	for first := 0; first < n; first += tbl.MaxBatchDocuments() {
		last := min(first+tbl.MaxBatchDocuments(), n)
		if err := tbl.Update(func(batch *WriteBatch) error {
			for idx := first; idx < last; idx++ {
				i := idx + 1
				keys[idx] = fmt.Appendf(nil, "k%06d", i)
				sb.Reset()
				fmt.Fprintf(&sb, `{"id":%d`, i)
				for c := 1; c < 20; c++ {
					if c%2 == 0 {
						fmt.Fprintf(&sb, `,"c%d":"payload-string-column-%02d-row-%06d"`, c, c, i)
					} else {
						fmt.Fprintf(&sb, `,"c%d":%d`, c, i*1000+c)
					}
				}
				sb.WriteByte('}')
				if err := batch.Put(keys[idx], []byte(sb.String())); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		tb.Fatalf("Flush: %v", err)
	}
	return tbl, keys
}

func TestPointFieldProjectParityFallbackAndZeroAllocs(t *testing.T) {
	const n = 512
	tbl, keys := openWidePointProjectTable(t, "pt.vdb", n)

	var sc PointFieldScratch
	var vals [2]PointFieldValue
	proj := []string{"c19", "c10"}
	for idx := 0; idx < n; idx += 17 {
		i := idx + 1
		wv, found, supported, err := tbl.ProjectPointFields(keys[idx], "id", proj, vals[:], &sc)
		if err != nil || !supported || !found {
			t.Fatalf("row %d: found=%v supported=%v err=%v", i, found, supported, err)
		}
		if wv.Kind != PointFieldInt64 || wv.IntVal != int64(i) {
			t.Fatalf("row %d: whereVal=%+v", i, wv)
		}
		if vals[0].Kind != PointFieldInt64 || vals[0].IntVal != int64(i*1000+19) {
			t.Fatalf("row %d: c19=%+v", i, vals[0])
		}
		wantStr := fmt.Sprintf("payload-string-column-10-row-%06d", i)
		if vals[1].Kind != PointFieldString || string(vals[1].Text) != wantStr {
			t.Fatalf("row %d: c10=%+v want %q", i, vals[1], wantStr)
		}
	}

	// Missing key returns found=false, supported=true.
	if _, found, supported, err := tbl.ProjectPointFields([]byte("k999999"), "id", proj, vals[:], &sc); err != nil || !supported || found {
		t.Fatalf("missing key: found=%v supported=%v err=%v", found, supported, err)
	}

	// Warm zero-alloc gate.
	probeKey := keys[122]
	if allocs := alloctest.PerRun(200, func() {
		_, found, supported, err := tbl.ProjectPointFields(probeKey, "id", proj, vals[:], &sc)
		if err != nil || !supported || !found {
			t.Fatalf("found=%v supported=%v err=%v", found, supported, err)
		}
	}); allocs != 0 {
		t.Fatalf("ProjectPointFields allocated %.2f allocs/run", allocs)
	}

	// Dirty overlay hit must fail closed (supported=false) or reflect update cleanly.
	if _, err := tbl.Put(keys[0], []byte(`{"id":1,"c19":777,"c10":"updated"}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, supported, err := tbl.ProjectPointFields(keys[0], "id", proj, vals[:], &sc); err != nil {
		t.Fatalf("dirty key err: %v", err)
	} else if supported && (vals[0].Kind != PointFieldInt64 || vals[0].IntVal != 777) {
		t.Fatalf("dirty key returned stale value %+v", vals[0])
	}
}

func BenchmarkWide20ColPointProjection(b *testing.B) {
	const n = 4096
	tbl, keys := openWidePointProjectTable(b, "wide.vdb", n)

	b.Run("append_raw_full_json", func(b *testing.B) {
		dst := make([]byte, 0, 2048)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var found bool
			var err error
			dst, found, err = tbl.AppendRaw(dst[:0], keys[(i*257)%n])
			if err != nil || !found {
				b.Fatalf("found=%v err=%v", found, err)
			}
		}
	})
	b.Run("project_1_col_direct", func(b *testing.B) {
		var sc PointFieldScratch
		var vals [1]PointFieldValue
		proj := []string{"c1"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, found, supported, err := tbl.ProjectPointFields(keys[(i*257)%n], "id", proj, vals[:], &sc)
			if err != nil || !found || !supported {
				b.Fatalf("found=%v supported=%v err=%v", found, supported, err)
			}
		}
	})
	b.Run("project_c19_direct", func(b *testing.B) {
		var sc PointFieldScratch
		var vals [1]PointFieldValue
		proj := []string{"c19"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, found, supported, err := tbl.ProjectPointFields(keys[(i*257)%n], "id", proj, vals[:], &sc)
			if err != nil || !found || !supported {
				b.Fatalf("found=%v supported=%v err=%v", found, supported, err)
			}
		}
	})
	b.Run("project_2_col_c19_c10_direct", func(b *testing.B) {
		var sc PointFieldScratch
		var vals [2]PointFieldValue
		proj := []string{"c19", "c10"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, found, supported, err := tbl.ProjectPointFields(keys[(i*257)%n], "id", proj, vals[:], &sc)
			if err != nil || !found || !supported {
				b.Fatalf("found=%v supported=%v err=%v", found, supported, err)
			}
		}
	})
}
