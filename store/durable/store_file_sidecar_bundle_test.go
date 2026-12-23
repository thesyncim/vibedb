package durable

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func testSidecarOptions() SidecarBundleOptions {
	return SidecarBundleOptions{
		ZoneCols: []storeio.LeafZoneColSpec{
			{Name: "/created_at", Kind: storeio.LeafZoneInt},
			{Name: "/country", Kind: storeio.LeafZoneBytes},
		},
		IntCols:    []string{"/created_at", "/updated_at"},
		DictCols:   []string{"/country", "/endpoint"},
		DeltaPairs: [][2]string{{"/created_at", "/updated_at"}},
		FDPairs:    [][2]string{{"/country", "/currency"}, {"/endpoint", "/service"}},
		MaxCard:    128,
		MaxExcPct:  5,
	}
}

func TestSidecarBundlePersistReopenAndFailClosed(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "table.vjc")
	vsbPath := filepath.Join(dir, "table.vsb1")

	file, err := os.Create(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := Create(file, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}

	const rows = 4096
	countries := []string{"BR", "DE", "FR", "GB", "JP", "US"}
	currencies := []string{"BRL", "EUR", "EUR", "GBP", "JPY", "USD"}
	endpoints := []string{"/api/v1/users", "/api/v1/orders", "/auth/login", "/health/live"}
	services := []string{"core", "core", "auth", "edge"}
	rng := rand.New(rand.NewPCG(12, 34))

	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := tbl.Update(func(batch *WriteBatch) error {
			for i := at; i < end; i++ {
				ca := int64(1_700_000_000 + i)
				ua := ca + int64(rng.IntN(512))
				ci := rng.IntN(len(countries))
				ei := rng.IntN(len(endpoints))
				cur := currencies[ci]
				if i%250 == 0 {
					cur = "USD"
				}
				doc := fmt.Appendf(nil,
					`{"id":%d,"created_at":%d,"updated_at":%d,"country":%q,"currency":%q,"endpoint":%q,"service":%q}`,
					i, ca, ua, countries[ci], cur, endpoints[ei], services[ei],
				)
				if err := batch.Put(fmt.Appendf(nil, "k-%06d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	sb, err := BuildSidecarBundle(snap, testSidecarOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := SaveSidecarBundle(vsbPath, sb); err != nil {
		t.Fatalf("SaveSidecarBundle: %v", err)
	}
	// Close snapshot, table, and file completely to simulate process restart!
	_ = snap.Close()
	_ = tbl.Close()
	_ = file.Close()

	// Reopen .vjc and mmap-reload VSB1 with zero rebuild.
	file2, err := os.OpenFile(dbPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file2.Close()
	tbl2, err := Open(file2, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl2.Close()
	snap2, err := tbl2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()

	reloaded, err := OpenSidecarBundleMmap(vsbPath, snap2)
	if err != nil {
		t.Fatalf("OpenSidecarBundleMmap: %v", err)
	}
	defer reloaded.Close()

	if !reloaded.MatchesSnapshot(snap2) || reloaded.RowCount != rows {
		t.Fatal("reloaded bundle mismatch")
	}
	if reloaded.Zone == nil || reloaded.Int == nil || reloaded.Dict == nil || reloaded.VCC == nil {
		t.Fatal("expected all 4 sections loaded from VSB1")
	}

	// Verify VFD1 zero-decode filter on mmap'd bundle matches full scan.
	var vsc storeio.VCC1Scratch
	mRaw, err := reloaded.VCC.FilterFDEqInto(nil, "/country", "/currency", []byte("EUR"), nil, &vsc)
	if err != nil {
		t.Fatal(err)
	}
	var mv storeio.RoaringView
	if err := storeio.OpenVRP1Into(mRaw, &mv); err != nil {
		t.Fatal(err)
	}
	got := mv.AppendIDsInto(nil)
	var cbSc ColumnBlockScratch
	curVals, curValid, _, _ := readVCCStringCol(snap2, "/currency", 128, &cbSc)
	var want []uint32
	for i := range rows {
		if curValid[i] && string(curVals[i]) == "EUR" {
			want = append(want, uint32(i))
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("mmap VFD1 EUR mismatch: got %d want %d", len(got), len(want))
	}

	// Mutate .vjc -> old VSB1 MUST fail closed with ErrSidecarBundleStale!
	if err := tbl2.Update(func(batch *WriteBatch) error {
		return batch.Put([]byte("k-999999"), []byte(`{"id":999999,"created_at":1,"updated_at":2,"country":"US","currency":"USD","endpoint":"/health/live","service":"edge"}`))
	}); err != nil {
		t.Fatal(err)
	}
	snap3, err := tbl2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap3.Close()
	if _, err := OpenSidecarBundleMmap(vsbPath, snap3); !errors.Is(err, ErrSidecarBundleStale) {
		t.Fatalf("expected ErrSidecarBundleStale, got %v", err)
	}

	// Corrupt VSB1 on disk -> MUST fail closed with ErrSidecarBundleCorrupt!
	raw, err := os.ReadFile(vsbPath)
	if err != nil {
		t.Fatal(err)
	}
	badPath := filepath.Join(dir, "bad.vsb1")
	raw[len(raw)-1] ^= 0x55
	if err := os.WriteFile(badPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSidecarBundleMmap(badPath, nil); !errors.Is(err, ErrSidecarBundleCorrupt) {
		t.Fatalf("expected ErrSidecarBundleCorrupt, got %v", err)
	}
	truncPath := filepath.Join(dir, "trunc.vsb1")
	if err := os.WriteFile(truncPath, raw[:len(raw)/2], 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSidecarBundleMmap(truncPath, nil); !errors.Is(err, ErrSidecarBundleCorrupt) {
		t.Fatalf("expected ErrSidecarBundleCorrupt on trunc, got %v", err)
	}
}

func BenchmarkSidecarBundleReopen(b *testing.B) {
	const rows = 32768
	_, snap := buildTestVCC1Table(b, rows)
	opts := testSidecarOptions()
	sb, err := BuildSidecarBundle(snap, opts)
	if err != nil {
		b.Fatal(err)
	}
	vsbPath := filepath.Join(b.TempDir(), "bench.vsb1")
	if err := SaveSidecarBundle(vsbPath, sb); err != nil {
		b.Fatal(err)
	}
	st, _ := os.Stat(vsbPath)
	b.Logf("VSB1 bundle (%d rows): %d B (%.3f B/row total across VZM1+TBI1+TDI1+TVC1)",
		rows, st.Size(), float64(st.Size())/rows)

	b.Run("Mmap_Reload_VSB1", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			r, err := OpenSidecarBundleMmap(vsbPath, snap)
			if err != nil {
				b.Fatal(err)
			}
			_ = r.Close()
		}
	})
	b.Run("Cold_Rebuild_From_VJC", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, err := BuildSidecarBundle(snap, opts)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
