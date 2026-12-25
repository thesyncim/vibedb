package durable

import (
	"bytes"
	"compress/flate"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildTestVCC1Table(t testing.TB, rows int) (*Table, *Snapshot) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "vcc1-*.vjc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	tbl, err := Create(file, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	countries := []string{"AU", "BR", "CA", "DE", "ES", "FR", "GB", "IN", "JP", "NL", "SG", "US"}
	currencies := []string{"AUD", "BRL", "CAD", "EUR", "EUR", "EUR", "GBP", "INR", "JPY", "EUR", "SGD", "USD"}
	endpoints := []string{"/api/v1/users", "/api/v1/orders", "/api/v2/events", "/auth/login", "/billing/charge", "/health/live"}
	services := []string{"core", "core", "analytics", "auth", "billing", "edge"}
	rng := rand.New(rand.NewPCG(4242, 77))

	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := tbl.Update(func(batch *WriteBatch) error {
			for i := at; i < end; i++ {
				createdAt := int64(1_700_000_000 + i*2)
				delta := int64(rng.IntN(1024))
				if i%400 == 0 {
					delta = 86400 * 14 // sparse outlier -> PFOR
				}
				updatedAt := createdAt + delta
				ci := rng.IntN(len(countries))
				ei := rng.IntN(len(endpoints))
				cur := currencies[ci]
				if i%200 == 0 {
					cur = "USD" // 0.5% cross-border USD exception
				}
				doc := fmt.Appendf(nil,
					`{"id":%d,"created_at":%d,"updated_at":%d,"country":%q,"currency":%q,"endpoint":%q,"service":%q,"noise":%d}`,
					i, createdAt, updatedAt, countries[ci], cur, endpoints[ei], services[ei], rng.IntN(1<<30),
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
	t.Cleanup(func() { _ = snap.Close() })
	return tbl, snap
}

func TestDurableVCC1ParityPersistenceAndStaleness(t *testing.T) {
	const rows = 8192
	tbl, snap := buildTestVCC1Table(t, rows)
	var cbSc ColumnBlockScratch

	idx, err := BuildTableVCC1(
		snap,
		[][2]string{{"/created_at", "/updated_at"}, {"/created_at", "/noise"}},
		[][2]string{{"/country", "/currency"}, {"/endpoint", "/service"}, {"/country", "/endpoint"}},
		128, 5, &cbSc,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !idx.MatchesSnapshot(snap) {
		t.Fatal("fresh VCC1 index does not match snapshot")
	}
	if _, ok := idx.DeltaEntry("/created_at", "/updated_at"); !ok {
		t.Fatal("expected /created_at->/updated_at delta")
	}
	if _, _, ok := idx.FDEntry("/country", "/currency"); !ok {
		t.Fatal("expected /country->/currency FD")
	}
	if _, _, ok := idx.FDEntry("/endpoint", "/service"); !ok {
		t.Fatal("expected /endpoint->/service FD")
	}
	// Uncorrelated FD pair (/country -> /endpoint) must be cleanly declined.
	if _, _, ok := idx.FDEntry("/country", "/endpoint"); ok {
		t.Fatal("uncorrelated /country->/endpoint unexpectedly accepted")
	}

	// Persist/decode round-trip + fail-closed corruption checks.
	wire := AppendTableVCC1Into(nil, idx)
	var decoded TableVCC1Index
	if err := DecodeTableVCC1Into(wire, &decoded); err != nil {
		t.Fatalf("DecodeTableVCC1Into: %v", err)
	}
	if !decoded.MatchesSnapshot(snap) || decoded.RowCount != rows {
		t.Fatal("decoded VCC1 mismatch")
	}
	for _, cut := range []int{0, 8, tableVCCHdrLen, len(wire) / 2, len(wire) - 1} {
		var tmp TableVCC1Index
		if err := DecodeTableVCC1Into(wire[:cut], &tmp); !errors.Is(err, ErrTableVCCCorrupt) {
			t.Fatalf("trunc %d: %v", cut, err)
		}
	}
	bad := append([]byte(nil), wire...)
	bad[len(bad)-1] ^= 1
	var tmp TableVCC1Index
	if err := DecodeTableVCC1Into(bad, &tmp); !errors.Is(err, ErrTableVCCCorrupt) {
		t.Fatalf("bad crc: %v", err)
	}

	// Verify byte-exact decode of /updated_at from /created_at.
	created, _, _, _ := readVCCIntCol(snap, "/created_at", &cbSc)
	updated, _, _, _ := readVCCIntCol(snap, "/updated_at", &cbSc)
	dv, _ := decoded.DeltaEntry("/created_at", "/updated_at")
	var vsc storeio.VCC1Scratch
	gotUpdated, err := dv.DecodeInto(nil, created, &vsc)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotUpdated, updated) {
		t.Fatal("decoded /updated_at mismatch")
	}

	// Verify zero-decode WHERE currency = 'EUR' / 'USD' / 'JPY' directly on /country!
	currencies, cValid, _, _ := readVCCStringCol(snap, "/currency", 128, &cbSc)
	for _, target := range []string{"EUR", "USD", "JPY", "BRL", "ZZZ"} {
		mRaw, err := decoded.FilterFDEqInto(nil, "/country", "/currency", []byte(target), nil, &vsc)
		if err != nil {
			t.Fatal(err)
		}
		var mv storeio.RoaringView
		if err := storeio.OpenVRP1Into(mRaw, &mv); err != nil {
			t.Fatal(err)
		}
		got := mv.AppendIDsInto(nil)
		var want []uint32
		for i := range rows {
			if cValid[i] && string(currencies[i]) == target {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("FilterFDEq(%q): got %d want %d", target, len(got), len(want))
		}
	}

	// Staleness after mutation.
	if err := tbl.Update(func(batch *WriteBatch) error {
		return batch.Put([]byte("k-999999"), []byte(`{"id":999999,"created_at":1,"updated_at":2,"country":"US","currency":"USD","endpoint":"/health/live","service":"edge","noise":0}`))
	}); err != nil {
		t.Fatal(err)
	}
	snap2, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	if decoded.MatchesSnapshot(snap2) {
		t.Fatal("stale VCC1 index matched newer snapshot")
	}
}

func TestDurableVCC1ZeroAllocs(t *testing.T) {
	const rows = 4096
	_, snap := buildTestVCC1Table(t, rows)
	var cbSc ColumnBlockScratch
	idx, err := BuildTableVCC1(
		snap,
		[][2]string{{"/created_at", "/updated_at"}},
		[][2]string{{"/country", "/currency"}},
		128, 5, &cbSc,
	)
	if err != nil {
		t.Fatal(err)
	}
	created, _, _, _ := readVCCIntCol(snap, "/created_at", &cbSc)
	dv, _ := idx.DeltaEntry("/created_at", "/updated_at")
	var vsc storeio.VCC1Scratch
	dstI := make([]int64, rows)
	dstR := make([]byte, 0, 8192)
	target := []byte("EUR")

	dstI, _ = dv.DecodeInto(dstI[:0], created, &vsc)
	dstR, _ = idx.FilterFDEqInto(dstR[:0], "/country", "/currency", target, nil, &vsc)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"DeltaDecode", func() { dstI, _ = dv.DecodeInto(dstI[:0], created, &vsc) }},
		{"FilterFDEq", func() { dstR, _ = idx.FilterFDEqInto(dstR[:0], "/country", "/currency", target, nil, &vsc) }},
	} {
		if a := alloctest.PerRun(50, tc.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", tc.name, a)
		}
	}
}

func vccFlateBytes(b []byte) int {
	var buf bytes.Buffer
	w, _ := flate.NewWriter(&buf, flate.BestSpeed)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Len()
}

func BenchmarkDurableVCC1(b *testing.B) {
	const rows = 32768
	_, snap := buildTestVCC1Table(b, rows)
	var cbSc ColumnBlockScratch
	idx, err := BuildTableVCC1(
		snap,
		[][2]string{{"/created_at", "/updated_at"}},
		[][2]string{{"/country", "/currency"}, {"/endpoint", "/service"}},
		128, 5, &cbSc,
	)
	if err != nil {
		b.Fatal(err)
	}
	dv, _ := idx.DeltaEntry("/created_at", "/updated_at")
	_, fdCur, _ := idx.FDEntry("/country", "/currency")
	_, fdSvc, _ := idx.FDEntry("/endpoint", "/service")

	curVals, _, _, _ := readVCCStringCol(snap, "/currency", 128, &cbSc)
	var curBuf bytes.Buffer
	for _, s := range curVals {
		curBuf.Write(s)
		curBuf.WriteByte('\n')
	}
	svcVals, _, _, _ := readVCCStringCol(snap, "/service", 128, &cbSc)
	var svcBuf bytes.Buffer
	for _, s := range svcVals {
		svcBuf.Write(s)
		svcBuf.WriteByte('\n')
	}
	b.Logf("32,768 rows .vjc -> VCC1:")
	b.Logf("  /updated_at | /created_at: VCD1=%d B (%.3f B/row, bw=%d, exc=%d) vs raw 8.000 B/row",
		dv.Bytes(), float64(dv.Bytes())/rows, dv.BitWidth(), dv.ExceptionCount())
	b.Logf("  /currency   | /country:    VFD1=%d B (%.4f B/row, exc=%d) vs flate.BestSpeed=%d B (%.3f B/row)",
		fdCur.Bytes(), float64(fdCur.Bytes())/rows, fdCur.ExceptionCount(), vccFlateBytes(curBuf.Bytes()), float64(vccFlateBytes(curBuf.Bytes()))/rows)
	b.Logf("  /service    | /endpoint:   VFD1=%d B (%.4f B/row, exc=%d) vs flate.BestSpeed=%d B (%.3f B/row)",
		fdSvc.Bytes(), float64(fdSvc.Bytes())/rows, fdSvc.ExceptionCount(), vccFlateBytes(svcBuf.Bytes()), float64(vccFlateBytes(svcBuf.Bytes()))/rows)

	var vsc storeio.VCC1Scratch
	dstR := make([]byte, 0, 8192)
	target := []byte("EUR")
	dstR, _ = idx.FilterFDEqInto(dstR[:0], "/country", "/currency", target, nil, &vsc)
	fCur, _ := NewProjectionFilter([]string{"/currency"})

	b.Run("VCC1_FilterFDEq_EUR", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dstR, _ = idx.FilterFDEqInto(dstR[:0], "/country", "/currency", target, nil, &vsc)
		}
	})
	b.Run("VJC_Scan_Eq_EUR", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			hits := 0
			_, _ = snap.VisitColumnBlocks(fCur, nil, nil, false, -1, 0, nil, &cbSc,
				func(n int, cols []storeio.ColumnBlock) error {
					cb := &cols[0]
					if cb.Kind == storeio.ColumnBlockMissing {
						return nil
					}
					vi := 0
					for r := range n {
						if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
							continue
						}
						var raw []byte
						if cb.Kind == storeio.ColumnBlockDict {
							raw = cb.Entries[cb.Codes[vi]]
						} else if cb.Kind == storeio.ColumnBlockJSON {
							sp := cb.Spans[vi]
							raw = cb.Data[sp.Start:sp.End]
						}
						vi++
						if len(raw) == 5 && raw[1] == 'E' && raw[2] == 'U' && raw[3] == 'R' {
							hits++
						}
					}
					return nil
				},
				func([]byte) error { return nil },
			)
			_ = hits
		}
	})
}
