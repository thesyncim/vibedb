package durable

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildTestDurableBSITable(t testing.TB, rows int) (*Table, *Snapshot) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "bsi-*.vjc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	table, err := Create(file, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = table.Close() })

	rng := rand.New(rand.NewPCG(42, 7))
	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := table.Update(func(batch *WriteBatch) error {
			for i := at; i < end; i++ {
				status := rng.IntN(5)
				tenant := rng.IntN(1000)
				price := rng.IntN(100_000) - 5_000 // signed negative..positive
				var doc []byte
				if i%13 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"status":%d,"tenant":%d,"tag":"ok"}`, i, status, tenant) // price omitted (NULL)
				} else if i%17 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"status":%d,"tenant":%d,"price":null,"tag":"ok"}`, i, status, tenant)
				} else {
					doc = fmt.Appendf(nil, `{"id":%d,"status":%d,"tenant":%d,"price":%d,"const":7,"tag":"ok"}`, i, status, tenant, price)
				}
				if err := batch.Put(fmt.Appendf(nil, "k-%06d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	return table, snap
}

func scanIntColViaBlocks(t testing.TB, snap *Snapshot, path string, cbScratch *ColumnBlockScratch) ([]int64, []bool) {
	t.Helper()
	f, err := NewProjectionFilter([]string{path})
	if err != nil {
		t.Fatal(err)
	}
	var vals []int64
	var valid []bool
	_, err = snap.VisitColumnBlocks(f, nil, nil, false, -1, 0, nil, cbScratch,
		func(rows int, cols []storeio.ColumnBlock) error {
			cb := &cols[0]
			switch cb.Kind {
			case storeio.ColumnBlockMissing:
				for range rows {
					vals = append(vals, 0)
					valid = append(valid, false)
				}
			case storeio.ColumnBlockInts:
				vi := 0
				for r := range rows {
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						vals = append(vals, 0)
						valid = append(valid, false)
						continue
					}
					vals = append(vals, cb.Ints[vi])
					valid = append(valid, true)
					vi++
				}
			case storeio.ColumnBlockDict:
				vi := 0
				for r := range rows {
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						vals = append(vals, 0)
						valid = append(valid, false)
						continue
					}
					v, ok, isNull := parseStrictCanonicalInt64(cb.Entries[cb.Codes[vi]])
					if !ok {
						t.Fatalf("unexpected non-int dict entry %q", cb.Entries[cb.Codes[vi]])
					}
					vals = append(vals, v)
					valid = append(valid, !isNull)
					vi++
				}
			case storeio.ColumnBlockJSON:
				vi := 0
				for r := range rows {
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						vals = append(vals, 0)
						valid = append(valid, false)
						continue
					}
					sp := cb.Spans[vi]
					vi++
					v, ok, isNull := parseStrictCanonicalInt64(cb.Data[sp.Start:sp.End])
					if !ok {
						t.Fatalf("unexpected non-int json entry %q", cb.Data[sp.Start:sp.End])
					}
					vals = append(vals, v)
					valid = append(valid, !isNull)
				}
			}
			return nil
		},
		func([]byte) error { return fmt.Errorf("unexpected fallback row") },
	)
	if err != nil {
		t.Fatal(err)
	}
	return vals, valid
}

func TestDurableBSIParityPersistenceAndStaleness(t *testing.T) {
	const rows = 8192
	table, snap := buildTestDurableBSITable(t, rows)

	var cbScratch ColumnBlockScratch
	cols := []string{"/status", "/tenant", "/price", "/const", "/tag"}
	idx, err := BuildTableBSIIndex(snap, cols, &cbScratch)
	if err != nil {
		t.Fatal(err)
	}
	if !idx.MatchesSnapshot(snap) {
		t.Fatal("fresh index does not match its snapshot")
	}
	if idx.RowCount != rows {
		t.Fatalf("RowCount=%d want %d", idx.RowCount, rows)
	}
	// /tag is string -> cleanly marked unsupported!
	if _, ok := idx.Column("/tag"); ok {
		t.Fatal("string column /tag unexpectedly marked supported")
	}
	if _, err := idx.Count("/tag", nil); !errors.Is(err, ErrTableBSIUnsupported) {
		t.Fatalf("expected ErrTableBSIUnsupported, got %v", err)
	}
	if _, err := idx.Count("/missing", nil); !errors.Is(err, ErrTableBSINotFound) {
		t.Fatalf("expected ErrTableBSINotFound, got %v", err)
	}

	// Round-trip persist/decode with CRC32C check.
	wire := AppendTableBSIInto(nil, idx)
	var decoded TableBSIIndex
	if err := DecodeTableBSIInto(wire, &decoded); err != nil {
		t.Fatalf("DecodeTableBSIInto: %v", err)
	}
	if !decoded.MatchesSnapshot(snap) || decoded.RowCount != rows {
		t.Fatal("decoded index mismatch")
	}
	// Fail-closed truncation, bit flips, trailing bytes.
	for _, cut := range []int{0, 10, tableBSIHdrLen, len(wire) / 2, len(wire) - 1} {
		var tmp TableBSIIndex
		if err := DecodeTableBSIInto(wire[:cut], &tmp); !errors.Is(err, ErrTableBSICorrupt) {
			t.Fatalf("trunc %d: %v", cut, err)
		}
	}
	bad := append([]byte(nil), wire...)
	bad[len(bad)-1] ^= 1
	var tmp TableBSIIndex
	if err := DecodeTableBSIInto(bad, &tmp); !errors.Is(err, ErrTableBSICorrupt) {
		t.Fatalf("bad crc: %v", err)
	}
	if err := DecodeTableBSIInto(append(append([]byte(nil), wire...), 0), &tmp); !errors.Is(err, ErrTableBSICorrupt) {
		t.Fatalf("trailing byte accepted: %v", err)
	}

	// Exact parity vs full VisitColumnBlocks scan on /status, /tenant, /price.
	statusVals, _ := scanIntColViaBlocks(t, snap, "/status", &cbScratch)
	tenantVals, _ := scanIntColViaBlocks(t, snap, "/tenant", &cbScratch)
	priceVals, priceValid := scanIntColViaBlocks(t, snap, "/price", &cbScratch)

	var sc storeio.BSIScratch
	var maskV storeio.RoaringView
	mRaw, err := decoded.BetweenInto(nil, "/tenant", 100, 199, true, true, nil, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := storeio.OpenVRP1Into(mRaw, &maskV); err != nil {
		t.Fatal(err)
	}

	// Verify Sum, Min, Max, Median on /price filtered by tenant IN [100,199].
	var filtPrices []int64
	var wantSum int64
	for i := range rows {
		if tenantVals[i] >= 100 && tenantVals[i] <= 199 && priceValid[i] {
			filtPrices = append(filtPrices, priceVals[i])
			wantSum += priceVals[i]
		}
	}
	slices.Sort(filtPrices)
	gotSum, nn, ok, err := decoded.Sum("/price", &maskV, &sc)
	if err != nil || !nn || !ok || gotSum != wantSum {
		t.Fatalf("Sum=%d want %d (err=%v)", gotSum, wantSum, err)
	}
	gotMin, okMin, err := decoded.Min("/price", &maskV, &sc)
	if err != nil || !okMin || gotMin != filtPrices[0] {
		t.Fatalf("Min=%d want %d", gotMin, filtPrices[0])
	}
	gotMax, okMax, err := decoded.Max("/price", &maskV, &sc)
	if err != nil || !okMax || gotMax != filtPrices[len(filtPrices)-1] {
		t.Fatalf("Max=%d want %d", gotMax, filtPrices[len(filtPrices)-1])
	}
	gotMed, okMed, err := decoded.Quantile("/price", &maskV, 0.5, &sc)
	wantMed := filtPrices[(len(filtPrices)-1)/2]
	if err != nil || !okMed || gotMed != wantMed {
		t.Fatalf("Median=%d want %d", gotMed, wantMed)
	}

	// Verify GroupByCountSum(/status, SUM(/price)).
	wantGrpCnt := make(map[int64]uint64)
	wantGrpSum := make(map[int64]int64)
	for i := range rows {
		wantGrpCnt[statusVals[i]]++
		if priceValid[i] {
			wantGrpSum[statusVals[i]] += priceVals[i]
		}
	}
	err = decoded.GroupByCountSum("/status", "/price", nil, &sc, func(key int64, count uint64, sum int64, sumNN, sumOK bool) bool {
		if !sumOK || !sumNN || count != wantGrpCnt[key] || sum != wantGrpSum[key] {
			t.Fatalf("group %d: got=(%d,%d) want=(%d,%d)", key, count, sum, wantGrpCnt[key], wantGrpSum[key])
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}

	// Staleness guard: mutating the table invalidates MatchesSnapshot!
	if err := table.Update(func(batch *WriteBatch) error {
		return batch.Put([]byte("k-999999"), []byte(`{"id":999999,"status":1,"tenant":1,"price":50,"tag":"ok"}`))
	}); err != nil {
		t.Fatal(err)
	}
	snap2, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	if decoded.MatchesSnapshot(snap2) {
		t.Fatal("stale index falsely matched mutated snapshot")
	}
}

func TestDurableBSIZeroAllocs(t *testing.T) {
	const rows = 32768
	_, snap := buildTestDurableBSITable(t, rows)
	var cbScratch ColumnBlockScratch
	idx, err := BuildTableBSIIndex(snap, []string{"/status", "/tenant", "/price"}, &cbScratch)
	if err != nil {
		t.Fatal(err)
	}
	var sc storeio.BSIScratch
	dst := make([]byte, 0, 128<<10)
	inVals := []int64{10, 20, 30, 50, 75, 100}
	mRaw, _ := idx.BetweenInto(nil, "/tenant", 100, 199, true, true, nil, &sc)
	var maskV storeio.RoaringView
	_ = storeio.OpenVRP1Into(mRaw, &maskV)
	noop := func(int64, uint64, int64, bool, bool) bool { return true }

	// Warm all scratch.
	dst, _ = idx.EqInto(dst[:0], "/status", 2, nil, &sc)
	dst, _ = idx.BetweenInto(dst[:0], "/tenant", 100, 199, true, true, nil, &sc)
	dst, _ = idx.InSortedInto(dst[:0], "/tenant", inVals, nil, &sc)
	_, _, _, _ = idx.Sum("/price", &maskV, &sc)
	_, _, _ = idx.Min("/price", &maskV, &sc)
	_, _, _ = idx.Max("/price", &maskV, &sc)
	_, _, _ = idx.Quantile("/price", &maskV, 0.5, &sc)
	_ = idx.GroupByCountSum("/status", "/price", nil, &sc, noop)

	checks := []struct {
		name string
		fn   func()
	}{
		{"EqInto", func() { dst, _ = idx.EqInto(dst[:0], "/status", 2, nil, &sc) }},
		{"BetweenInto", func() { dst, _ = idx.BetweenInto(dst[:0], "/tenant", 100, 199, true, true, nil, &sc) }},
		{"InSortedInto", func() { dst, _ = idx.InSortedInto(dst[:0], "/tenant", inVals, nil, &sc) }},
		{"Sum", func() { _, _, _, _ = idx.Sum("/price", &maskV, &sc) }},
		{"Min", func() { _, _, _ = idx.Min("/price", &maskV, &sc) }},
		{"Max", func() { _, _, _ = idx.Max("/price", &maskV, &sc) }},
		{"Quantile_Median", func() { _, _, _ = idx.Quantile("/price", &maskV, 0.5, &sc) }},
		{"GroupByCountSum", func() { _ = idx.GroupByCountSum("/status", "/price", nil, &sc, noop) }},
	}
	for _, c := range checks {
		if a := alloctest.PerRun(50, c.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", c.name, a)
		}
	}
}

func BenchmarkDurableBSI(b *testing.B) {
	const rows = 32768
	_, snap := buildTestDurableBSITable(b, rows)
	var cbScratch ColumnBlockScratch
	idx, err := BuildTableBSIIndex(snap, []string{"/status", "/tenant", "/price"}, &cbScratch)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("32,768 rows .vjc -> BSI1 total=%d B (%.3f B/row/col)", idx.Bytes(), float64(idx.Bytes())/float64(rows*3))
	for _, name := range []string{"/status", "/tenant", "/price"} {
		if col, ok := idx.Column(name); ok {
			b.Logf("  %s: %d B (%.3f B/row)", name, col.Bytes(), float64(col.Bytes())/float64(rows))
		}
	}

	var sc storeio.BSIScratch
	mRaw, _ := idx.BetweenInto(nil, "/tenant", 100, 199, true, true, nil, &sc)
	var maskV storeio.RoaringView
	_ = storeio.OpenVRP1Into(mRaw, &maskV)
	fBoth, _ := NewProjectionFilter([]string{"/status", "/price"})
	fPrice, _ := NewProjectionFilter([]string{"/price"})
	fTenantPrice, _ := NewProjectionFilter([]string{"/tenant", "/price"})
	noop := func(int64, uint64, int64, bool, bool) bool { return true }
	_ = idx.GroupByCountSum("/status", "/price", nil, &sc, noop)
	_, _, _ = idx.Quantile("/price", nil, 0.5, &sc)

	readIntAt := func(cb *storeio.ColumnBlock, vi int) (int64, bool) {
		switch cb.Kind {
		case storeio.ColumnBlockInts:
			return cb.Ints[vi], true
		case storeio.ColumnBlockDict:
			v, ok, isNull := parseStrictCanonicalInt64(cb.Entries[cb.Codes[vi]])
			return v, ok && !isNull
		case storeio.ColumnBlockJSON:
			sp := cb.Spans[vi]
			v, ok, isNull := parseStrictCanonicalInt64(cb.Data[sp.Start:sp.End])
			return v, ok && !isNull
		default:
			return 0, false
		}
	}

	b.Run("BSI_GroupByStatusSum", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := idx.GroupByCountSum("/status", "/price", nil, &sc, noop); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("VJC_Scan_GroupByStatusSum", func(b *testing.B) {
		var mCnt [5]uint64
		var mSum [5]int64
		b.ReportAllocs()
		for b.Loop() {
			clear(mCnt[:])
			clear(mSum[:])
			_, err := snap.VisitColumnBlocks(fBoth, nil, nil, false, -1, 0, nil, &cbScratch,
				func(n int, cols []storeio.ColumnBlock) error {
					sCol, pCol := &cols[0], &cols[1]
					si, pi := 0, 0
					for r := range n {
						sNull := sCol.Kind == storeio.ColumnBlockMissing || (sCol.Nulls != nil && (sCol.Nulls[r>>6]>>(uint(r)&63))&1 != 0)
						pNull := pCol.Kind == storeio.ColumnBlockMissing || (pCol.Nulls != nil && (pCol.Nulls[r>>6]>>(uint(r)&63))&1 != 0)
						var st int64
						if !sNull {
							st, _ = readIntAt(sCol, si)
							si++
						}
						if !pNull {
							pv, ok := readIntAt(pCol, pi)
							pi++
							if !sNull && ok {
								mSum[st] += pv
							}
						}
						if !sNull {
							mCnt[st]++
						}
					}
					return nil
				},
				func([]byte) error { return nil },
			)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("BSI_Median_Price", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok, err := idx.Quantile("/price", nil, 0.5, &sc); err != nil || !ok {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("VJC_Scan_Median_Price", func(b *testing.B) {
		vals := make([]int64, 0, rows)
		b.ReportAllocs()
		for b.Loop() {
			vals = vals[:0]
			_, err := snap.VisitColumnBlocks(fPrice, nil, nil, false, -1, 0, nil, &cbScratch,
				func(n int, cols []storeio.ColumnBlock) error {
					pCol := &cols[0]
					if pCol.Kind == storeio.ColumnBlockMissing {
						return nil
					}
					pi := 0
					for r := range n {
						if pCol.Nulls != nil && (pCol.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
							continue
						}
						pv, ok := readIntAt(pCol, pi)
						pi++
						if ok {
							vals = append(vals, pv)
						}
					}
					return nil
				},
				func([]byte) error { return nil },
			)
			if err != nil {
				b.Fatal(err)
			}
			slices.Sort(vals)
			_ = vals[(len(vals)-1)/2]
		}
	})
	b.Run("BSI_FilteredSum_10pct", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, _, err := idx.Sum("/price", &maskV, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("VJC_Scan_FilteredSum_10pct", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var sum int64
			_, err := snap.VisitColumnBlocks(fTenantPrice, nil, nil, false, -1, 0, nil, &cbScratch,
				func(n int, cols []storeio.ColumnBlock) error {
					tCol, pCol := &cols[0], &cols[1]
					ti, pi := 0, 0
					for r := range n {
						tNull := tCol.Kind == storeio.ColumnBlockMissing || (tCol.Nulls != nil && (tCol.Nulls[r>>6]>>(uint(r)&63))&1 != 0)
						pNull := pCol.Kind == storeio.ColumnBlockMissing || (pCol.Nulls != nil && (pCol.Nulls[r>>6]>>(uint(r)&63))&1 != 0)
						var tv int64
						if !tNull {
							tv, _ = readIntAt(tCol, ti)
							ti++
						}
						if !pNull {
							pv, ok := readIntAt(pCol, pi)
							pi++
							if !tNull && ok && tv >= 100 && tv <= 199 {
								sum += pv
							}
						}
					}
					return nil
				},
				func([]byte) error { return nil },
			)
			if err != nil {
				b.Fatal(err)
			}
			_ = sum
		}
	})
}
