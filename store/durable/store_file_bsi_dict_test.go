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

var (
	testCountries = []string{"US", "DE", "GB", "FR", "JP", "BR", "CA", "AU", "IN", "NL", "ES", "SE", "SG", "KR", "MX", "IT", "PL", "CH", "NO", "DK"}
	testPlans     = []string{"free", "starter", "pro", "team", "enterprise"}
	testEndpoints = []string{
		"/api/v1/users", "/api/v1/orders", "/api/v1/invoices", "/api/v1/sessions",
		"/api/v2/events", "/api/v2/search", "/api/v2/metrics", "/api/v2/webhooks",
		"/auth/login", "/auth/refresh", "/auth/logout", "/health/live",
	}
)

func buildTestDurableDictBSITable(t testing.TB, rows int) (*Table, *Snapshot) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "bsi-dict-*.vjc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	table, err := Create(file, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = table.Close() })

	rng := rand.New(rand.NewPCG(77, 13))
	for at := 0; at < rows; at += 128 {
		end := min(at+128, rows)
		if err := table.Update(func(batch *WriteBatch) error {
			for i := at; i < end; i++ {
				cc := testCountries[rng.IntN(len(testCountries))]
				pl := testPlans[rng.IntN(len(testPlans))]
				ep := testEndpoints[rng.IntN(len(testEndpoints))]
				price := rng.IntN(100_000) - 1_000
				uid := fmt.Sprintf("u-%07d", i) // high-card -> cleanly declined
				var doc []byte
				if i%17 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"plan":%q,"endpoint":%q,"price":%d,"uid":%q}`, i, pl, ep, price, uid) // country omitted
				} else if i%23 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"country":null,"plan":%q,"endpoint":%q,"price":null,"uid":%q}`, i, pl, ep, uid)
				} else if i%31 == 0 {
					doc = fmt.Appendf(nil, `{"id":%d,"country":"","plan":%q,"endpoint":"%s\n\t\"q\"","price":%d,"uid":%q}`, i, pl, ep, price, uid)
				} else {
					doc = fmt.Appendf(nil, `{"id":%d,"country":%q,"plan":%q,"endpoint":%q,"price":%d,"uid":%q}`, i, cc, pl, ep, price, uid)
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

func scanStringColViaBlocks(t testing.TB, snap *Snapshot, path string, cbScratch *ColumnBlockScratch) ([][]byte, []bool) {
	t.Helper()
	f, err := NewProjectionFilter([]string{path})
	if err != nil {
		t.Fatal(err)
	}
	var vals [][]byte
	var valid []bool
	_, err = snap.VisitColumnBlocks(f, nil, nil, false, -1, 0, nil, cbScratch,
		func(rows int, cols []storeio.ColumnBlock) error {
			cb := &cols[0]
			switch cb.Kind {
			case storeio.ColumnBlockMissing:
				for range rows {
					vals = append(vals, nil)
					valid = append(valid, false)
				}
			case storeio.ColumnBlockDict:
				vi := 0
				for r := range rows {
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						vals = append(vals, nil)
						valid = append(valid, false)
						continue
					}
					v, ok, isNull := parseStrictJSONString(cb.Entries[cb.Codes[vi]])
					vi++
					if !ok {
						t.Fatalf("unexpected non-string entry")
					}
					cp := append([]byte(nil), v...)
					vals = append(vals, cp)
					valid = append(valid, !isNull)
				}
			case storeio.ColumnBlockJSON:
				vi := 0
				for r := range rows {
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						vals = append(vals, nil)
						valid = append(valid, false)
						continue
					}
					sp := cb.Spans[vi]
					vi++
					v, ok, isNull := parseStrictJSONString(cb.Data[sp.Start:sp.End])
					if !ok {
						t.Fatalf("unexpected non-string json entry %q", cb.Data[sp.Start:sp.End])
					}
					cp := append([]byte(nil), v...)
					vals = append(vals, cp)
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

func TestDurableDictBSIParityPersistenceAndStaleness(t *testing.T) {
	const rows = 8192
	table, snap := buildTestDurableDictBSITable(t, rows)

	var cbScratch ColumnBlockScratch
	cols := []string{"/country", "/plan", "/endpoint", "/price", "/uid"}
	idx, err := BuildTableDictBSI(snap, cols, 64, &cbScratch)
	if err != nil {
		t.Fatal(err)
	}
	if !idx.MatchesSnapshot(snap) {
		t.Fatal("fresh dict index does not match snapshot")
	}
	// /price is int and /uid exceeds maxCard=64 -> both cleanly unsupported!
	if _, ok := idx.Column("/price"); ok {
		t.Fatal("int column /price unexpectedly supported")
	}
	if _, ok := idx.Column("/uid"); ok {
		t.Fatal("high-card column /uid unexpectedly supported")
	}
	if _, err := idx.EqStringInto(nil, "/uid", []byte("u-0000001"), nil, nil); !errors.Is(err, ErrTableDictBSIUnsupported) {
		t.Fatalf("expected unsupported for /uid, got %v", err)
	}
	if _, err := idx.EqStringInto(nil, "/missing", []byte("x"), nil, nil); !errors.Is(err, ErrTableDictBSINotFound) {
		t.Fatalf("expected not found, got %v", err)
	}

	// Build numeric BSI1 on /price for joined GroupByStringCountSum parity.
	numIdx, err := BuildTableBSIIndex(snap, []string{"/price"}, &cbScratch)
	if err != nil {
		t.Fatal(err)
	}
	priceBSI, ok := numIdx.Column("/price")
	if !ok {
		t.Fatal("expected /price BSI")
	}

	// Persist/decode round-trip + fail-closed checks.
	wire := AppendTableDictBSIInto(nil, idx)
	var decoded TableDictBSIIndex
	if err := DecodeTableDictBSIInto(wire, &decoded); err != nil {
		t.Fatalf("DecodeTableDictBSIInto: %v", err)
	}
	if !decoded.MatchesSnapshot(snap) || decoded.RowCount != rows {
		t.Fatal("decoded dict index mismatch")
	}
	for _, cut := range []int{0, 8, tableDictBSIHdrLen, len(wire) / 2, len(wire) - 1} {
		var tmp TableDictBSIIndex
		if err := DecodeTableDictBSIInto(wire[:cut], &tmp); !errors.Is(err, ErrTableDictBSICorrupt) {
			t.Fatalf("trunc %d: %v", cut, err)
		}
	}
	bad := append([]byte(nil), wire...)
	bad[len(bad)-1] ^= 1
	var tmp TableDictBSIIndex
	if err := DecodeTableDictBSIInto(bad, &tmp); !errors.Is(err, ErrTableDictBSICorrupt) {
		t.Fatalf("bad crc: %v", err)
	}
	withTrail := append(append([]byte(nil), wire...), 0)
	if err := DecodeTableDictBSIInto(withTrail, &tmp); !errors.Is(err, ErrTableDictBSICorrupt) {
		t.Fatalf("trailing byte: %v", err)
	}

	// Parity vs full VisitColumnBlocks scan.
	countries, cValid := scanStringColViaBlocks(t, snap, "/country", &cbScratch)
	endpoints, eValid := scanStringColViaBlocks(t, snap, "/endpoint", &cbScratch)
	prices, pValid := scanIntColViaBlocks(t, snap, "/price", &cbScratch)

	var sc storeio.DictBSIScratch
	var rv storeio.RoaringView
	// Eq "" vs NULL.
	for _, q := range []string{"", "US", "DE", "ZZ"} {
		m, err := decoded.EqStringInto(nil, "/country", []byte(q), nil, &sc)
		if err != nil {
			t.Fatal(err)
		}
		if err := storeio.OpenVRP1Into(m, &rv); err != nil {
			t.Fatal(err)
		}
		got := rv.AppendIDsInto(nil)
		var want []uint32
		for i, v := range countries {
			if cValid[i] && string(v) == q {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("Eq(/country=%q): got %d want %d", q, len(got), len(want))
		}
	}

	// Prefix on /endpoint.
	m, err := decoded.PrefixInto(nil, "/endpoint", []byte("/api/v1/"), nil, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := storeio.OpenVRP1Into(m, &rv); err != nil {
		t.Fatal(err)
	}
	gotPfx := rv.AppendIDsInto(nil)
	var wantPfx []uint32
	for i, v := range endpoints {
		if eValid[i] && bytes.HasPrefix(v, []byte("/api/v1/")) {
			wantPfx = append(wantPfx, uint32(i))
		}
	}
	if !slices.Equal(gotPfx, wantPfx) {
		t.Fatalf("Prefix(/api/v1/): got %d want %d", len(gotPfx), len(wantPfx))
	}

	// GroupByStringCountSum(/country, /price).
	type grp struct {
		cnt uint64
		sum int64
		nn  bool
	}
	wantGrp := map[string]grp{}
	for i, v := range countries {
		if !cValid[i] {
			continue
		}
		g := wantGrp[string(v)]
		g.cnt++
		if pValid[i] {
			g.sum += prices[i]
			g.nn = true
		}
		wantGrp[string(v)] = g
	}
	var prev []byte
	seenCnt := 0
	if err := decoded.GroupByStringCountSum("/country", nil, priceBSI, &sc, func(k []byte, cnt uint64, sum int64, nn, ok bool) bool {
		if !ok {
			t.Fatal("overflow")
		}
		if seenCnt > 0 && bytes.Compare(prev, k) >= 0 {
			t.Fatalf("not sorted: %q >= %q", prev, k)
		}
		prev = append(prev[:0], k...)
		seenCnt++
		w := wantGrp[string(k)]
		if cnt != w.cnt || sum != w.sum || nn != w.nn {
			t.Fatalf("grp %q: got (%d,%d,%v) want %+v", k, cnt, sum, nn, w)
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if seenCnt != len(wantGrp) {
		t.Fatalf("groups=%d want %d", seenCnt, len(wantGrp))
	}

	// Staleness after mutation.
	if err := table.Update(func(batch *WriteBatch) error {
		return batch.Put([]byte("k-999999"), []byte(`{"id":999999,"country":"US","plan":"pro","endpoint":"/health/live","price":10,"uid":"u-999999"}`))
	}); err != nil {
		t.Fatal(err)
	}
	snap2, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	if decoded.MatchesSnapshot(snap2) {
		t.Fatal("stale dict index matched newer snapshot")
	}
}

func TestDurableDictBSIZeroAllocs(t *testing.T) {
	const rows = 4096
	_, snap := buildTestDurableDictBSITable(t, rows)
	var cbScratch ColumnBlockScratch
	idx, err := BuildTableDictBSI(snap, []string{"/country", "/plan", "/endpoint"}, 128, &cbScratch)
	if err != nil {
		t.Fatal(err)
	}
	numIdx, err := BuildTableBSIIndex(snap, []string{"/price"}, &cbScratch)
	if err != nil {
		t.Fatal(err)
	}
	priceBSI, _ := numIdx.Column("/price")
	var sc storeio.DictBSIScratch
	dst := make([]byte, 0, 8192)
	eqKey := []byte("US")
	pfxKey := []byte("/api/v1/")
	inKeys := [][]byte{[]byte("BR"), []byte("DE"), []byte("FR"), []byte("GB"), []byte("JP"), []byte("US")}
	noop := func([]byte, uint64, int64, bool, bool) bool { return true }
	// Warm scratch & dst so benchmark loops measure steady-state 0 B/op, 0 allocs/op.
	dst, _ = idx.EqStringInto(dst[:0], "/country", eqKey, nil, &sc)
	dst, _ = idx.PrefixInto(dst[:0], "/endpoint", pfxKey, nil, &sc)
	dst, _ = idx.InStringsInto(dst[:0], "/country", inKeys, nil, &sc)
	_ = idx.GroupByStringCountSum("/country", nil, priceBSI, &sc, noop)

	for _, c := range []struct {
		name string
		fn   func()
	}{
		{"EqStringInto", func() { dst, _ = idx.EqStringInto(dst[:0], "/country", eqKey, nil, &sc) }},
		{"PrefixInto", func() { dst, _ = idx.PrefixInto(dst[:0], "/endpoint", pfxKey, nil, &sc) }},
		{"InStringsInto", func() { dst, _ = idx.InStringsInto(dst[:0], "/country", inKeys, nil, &sc) }},
		{"GroupByStringCountSum", func() { _ = idx.GroupByStringCountSum("/country", nil, priceBSI, &sc, noop) }},
	} {
		if a := alloctest.PerRun(50, c.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", c.name, a)
		}
	}
}

func flateSize(src []byte) int {
	var buf bytes.Buffer
	w, _ := flate.NewWriter(&buf, flate.BestSpeed)
	_, _ = w.Write(src)
	_ = w.Close()
	return buf.Len()
}

func BenchmarkDurableDictBSI(b *testing.B) {
	const rows = 32768
	_, snap := buildTestDurableDictBSITable(b, rows)
	var cbScratch ColumnBlockScratch
	cols := []string{"/country", "/plan", "/endpoint"}
	idx, err := BuildTableDictBSI(snap, cols, 128, &cbScratch)
	if err != nil {
		b.Fatal(err)
	}
	numIdx, err := BuildTableBSIIndex(snap, []string{"/price"}, &cbScratch)
	if err != nil {
		b.Fatal(err)
	}
	priceBSI, _ := numIdx.Column("/price")

	b.Logf("32,768 rows .vjc -> VBD1 total=%d B (%.3f B/row/col)", idx.Bytes(), float64(idx.Bytes())/float64(rows*3))
	for _, name := range cols {
		if col, ok := idx.Column(name); ok {
			vals, valid := scanStringColViaBlocks(b, snap, name, &cbScratch)
			var rawBuf bytes.Buffer
			for i, v := range vals {
				if valid[i] {
					rawBuf.Write(v)
				}
				rawBuf.WriteByte('\n')
			}
			fb := flateSize(rawBuf.Bytes())
			b.Logf("  %s: VBD1=%d B (%.3f B/row, card=%d) vs flate.BestSpeed=%d B (%.3f B/row)",
				name, col.Bytes(), float64(col.Bytes())/float64(rows), col.Cardinality(), fb, float64(fb)/float64(rows))
		}
	}

	var sc storeio.DictBSIScratch
	dst := make([]byte, 0, 16384)
	eqKey := []byte("US")
	pfxKey := []byte("/api/v1/")
	inKeys := [][]byte{
		[]byte("AU"), []byte("BR"), []byte("CA"), []byte("DE"), []byte("ES"),
		[]byte("FR"), []byte("GB"), []byte("IN"), []byte("JP"), []byte("US"),
	}
	inMap := make(map[string]struct{}, len(inKeys))
	for _, k := range inKeys {
		inMap[string(k)] = struct{}{}
	}
	noop := func([]byte, uint64, int64, bool, bool) bool { return true }
	// Warm scratch & dst so benchmark loops measure steady-state 0 B/op, 0 allocs/op.
	dst, _ = idx.EqStringInto(dst[:0], "/country", eqKey, nil, &sc)
	dst, _ = idx.PrefixInto(dst[:0], "/endpoint", pfxKey, nil, &sc)
	dst, _ = idx.InStringsInto(dst[:0], "/country", inKeys, nil, &sc)
	_ = idx.GroupByStringCountSum("/country", nil, priceBSI, &sc, noop)

	fCountry, _ := NewProjectionFilter([]string{"/country"})
	fEndpoint, _ := NewProjectionFilter([]string{"/endpoint"})
	fCP, _ := NewProjectionFilter([]string{"/country", "/price"})

	readRawStr := func(cb *storeio.ColumnBlock, vi int) ([]byte, bool) {
		var raw []byte
		switch cb.Kind {
		case storeio.ColumnBlockDict:
			raw = cb.Entries[cb.Codes[vi]]
		case storeio.ColumnBlockJSON:
			sp := cb.Spans[vi]
			raw = cb.Data[sp.Start:sp.End]
		default:
			return nil, false
		}
		if len(raw) < 2 || raw[0] != '"' {
			return nil, false
		}
		return raw[1 : len(raw)-1], true
	}
	readInt := func(cb *storeio.ColumnBlock, vi int) (int64, bool) {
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

	b.Run("VBD1_Eq", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dst, _ = idx.EqStringInto(dst[:0], "/country", eqKey, nil, &sc)
		}
	})
	b.Run("VJC_Scan_Eq", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			hits := 0
			_, _ = snap.VisitColumnBlocks(fCountry, nil, nil, false, -1, 0, nil, &cbScratch,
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
						sv, ok := readRawStr(cb, vi)
						vi++
						if ok && bytes.Equal(sv, eqKey) {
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

	b.Run("VBD1_Prefix", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dst, _ = idx.PrefixInto(dst[:0], "/endpoint", pfxKey, nil, &sc)
		}
	})
	b.Run("VJC_Scan_Prefix", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			hits := 0
			_, _ = snap.VisitColumnBlocks(fEndpoint, nil, nil, false, -1, 0, nil, &cbScratch,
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
						sv, ok := readRawStr(cb, vi)
						vi++
						if ok && bytes.HasPrefix(sv, pfxKey) {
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

	b.Run("VBD1_In10", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dst, _ = idx.InStringsInto(dst[:0], "/country", inKeys, nil, &sc)
		}
	})
	b.Run("VJC_Scan_In10", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			hits := 0
			_, _ = snap.VisitColumnBlocks(fCountry, nil, nil, false, -1, 0, nil, &cbScratch,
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
						sv, ok := readRawStr(cb, vi)
						vi++
						if ok {
							if _, found := inMap[string(sv)]; found {
								hits++
							}
						}
					}
					return nil
				},
				func([]byte) error { return nil },
			)
			_ = hits
		}
	})

	b.Run("VBD1_GroupByCountrySum", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = idx.GroupByStringCountSum("/country", nil, priceBSI, &sc, noop)
		}
	})
	b.Run("VJC_Scan_GroupByCountrySum", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			mCnt := make(map[string]uint64, 32)
			mSum := make(map[string]int64, 32)
			_, _ = snap.VisitColumnBlocks(fCP, nil, nil, false, -1, 0, nil, &cbScratch,
				func(n int, cols []storeio.ColumnBlock) error {
					cCol, pCol := &cols[0], &cols[1]
					ci, pi := 0, 0
					for r := range n {
						cNull := cCol.Kind == storeio.ColumnBlockMissing || (cCol.Nulls != nil && (cCol.Nulls[r>>6]>>(uint(r)&63))&1 != 0)
						pNull := pCol.Kind == storeio.ColumnBlockMissing || (pCol.Nulls != nil && (pCol.Nulls[r>>6]>>(uint(r)&63))&1 != 0)
						var cs []byte
						var cOK bool
						if !cNull {
							cs, cOK = readRawStr(cCol, ci)
							ci++
						}
						if !pNull {
							pv, pOK := readInt(pCol, pi)
							pi++
							if !cNull && cOK && pOK {
								mSum[string(cs)] += pv
							}
						}
						if !cNull && cOK {
							mCnt[string(cs)]++
						}
					}
					return nil
				},
				func([]byte) error { return nil },
			)
			_ = mCnt
			_ = mSum
		}
	})
}
