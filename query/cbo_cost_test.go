package query

import (
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildTestCBOStats(t testing.TB) storeio.VCS1StatsView {
	t.Helper()
	const rows = 10_000
	var b storeio.VCS1Builder
	b.Reset(1, rows)

	var cZip, cCity, cAge, cScore storeio.VCS1ColSpec
	cZip.Reset(1, storeio.VCS1KindInt64)
	cCity.Reset(2, storeio.VCS1KindString)
	cAge.Reset(3, storeio.VCS1KindInt64)
	cScore.Reset(4, storeio.VCS1KindFloat64)

	for i := 0; i < rows; i++ {
		if i%2 == 0 {
			cZip.AddInt64(94107)
			cCity.AddString("sf")
		} else if i%4 == 1 {
			cZip.AddInt64(10001)
			cCity.AddString("nyc")
		} else {
			z := int64(20000 + (i % 100))
			cZip.AddInt64(z)
			cCity.AddString(fmt.Sprintf("c%03d", i%100))
		}
		cAge.AddInt64(int64(20 + (i % 60)))
		if i%10 == 0 {
			cScore.AddNull()
		} else {
			cScore.AddFloat64(float64(i % 100))
		}
	}
	b.Cols = append(b.Cols, cZip, cCity, cAge, cScore)
	// Exact FD: zip -> city.
	b.Corrs = append(b.Corrs, storeio.VCS1CorrEntry{
		ColA:      1,
		ColB:      2,
		CorrMilli: 980,
		FDABMilli: 1000,
		FDBAMilli: 1000,
		Flags:     storeio.VCS1CorrFlagVFD1,
		JointNDV:  102,
	})
	raw, err := b.AppendInto(nil)
	if err != nil {
		t.Fatalf("AppendInto: %v", err)
	}
	var view storeio.VCS1StatsView
	if err := storeio.OpenVCS1Into(raw, &view); err != nil {
		t.Fatalf("OpenVCS1Into: %v", err)
	}
	return view
}

func TestCBOSelectivityAndCorrelationAwareness(t *testing.T) {
	stats := buildTestCBOStats(t)

	pZipSF := CBOPredicate{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(94107)}
	pCitySF := CBOPredicate{ColID: 2, Op: CBOPredEq, Kind: storeio.VCS1KindString, Key: storeio.VCS1OrderKeyString("sf"), Hash: storeio.VCS1HashString("sf")}
	pAgeRange := CBOPredicate{ColID: 3, Op: CBOPredBetween, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(20), KeyHi: storeio.VCS1OrderKeyInt64(34)}
	pScoreNull := CBOPredicate{ColID: 4, Op: CBOPredIsNull, Kind: storeio.VCS1KindFloat64}
	pScoreNotNull := CBOPredicate{ColID: 4, Op: CBOPredIsNotNull, Kind: storeio.VCS1KindFloat64}
	pZipNEq := CBOPredicate{ColID: 1, Op: CBOPredNEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(94107)}
	pZipIn := CBOPredicate{
		ColID:  1,
		Op:     CBOPredIn,
		Kind:   storeio.VCS1KindInt64,
		InLen:  3,
		InKeys: [8]uint64{storeio.VCS1OrderKeyInt64(94107), storeio.VCS1OrderKeyInt64(10001), storeio.VCS1OrderKeyInt64(94107)},
	}

	if got := CBOSelectivity(&stats, pZipSF); math.Abs(got-0.50) > 1e-4 {
		t.Fatalf("zip=94107 sel = %.4f, want 0.50", got)
	}
	if got := CBOSelectivity(&stats, pZipNEq); math.Abs(got-0.50) > 1e-4 {
		t.Fatalf("zip!=94107 sel = %.4f, want 0.50", got)
	}
	if got := CBOSelectivity(&stats, pZipIn); math.Abs(got-0.75) > 1e-4 {
		t.Fatalf("zip IN (94107,10001,94107) sel = %.4f, want 0.75", got)
	}
	if got := CBOSelectivity(&stats, pScoreNull); math.Abs(got-0.10) > 1e-4 {
		t.Fatalf("score IS NULL sel = %.4f, want 0.10", got)
	}
	if got := CBOSelectivity(&stats, pScoreNotNull); math.Abs(got-0.90) > 1e-4 {
		t.Fatalf("score IS NOT NULL sel = %.4f, want 0.90", got)
	}
	if got := CBOSelectivity(&stats, pAgeRange); math.Abs(got-0.25) > 0.04 {
		t.Fatalf("age BETWEEN 20 AND 34 sel = %.4f, want ~0.25", got)
	}

	// Exact FD correlation: zip=94107 AND city='sf' must be ~0.50 (NOT 0.25!).
	if got := CBOSelectivityAND(&stats, []CBOPredicate{pZipSF, pCitySF}); math.Abs(got-0.50) > 1e-4 {
		t.Fatalf("correlated FD AND sel = %.4f, want 0.50", got)
	}
	// Independent conjunction: zip=94107 AND age BETWEEN 20..34 ~= 0.125.
	if got := CBOSelectivityAND(&stats, []CBOPredicate{pZipSF, pAgeRange}); math.Abs(got-0.125) > 0.03 {
		t.Fatalf("independent AND sel = %.4f, want ~0.125", got)
	}
	// Disjoint same-column OR: zip=94107 OR zip=10001 == 0.75.
	pZipNYC := CBOPredicate{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(10001)}
	if got := CBOSelectivityOR(&stats, []CBOPredicate{pZipSF, pZipNYC}); math.Abs(got-0.75) > 1e-4 {
		t.Fatalf("OR sel = %.4f, want 0.75", got)
	}
}

func TestCBOAccessAndJoinSelection(t *testing.T) {
	stats := buildTestCBOStats(t)
	params := DefaultCBOCostParams()
	pRare := []CBOPredicate{{ColID: 3, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(42)}}

	// Exact PK lookup wins.
	c := ChooseAccessPath(&stats, pRare, CBOStorageCaps{HasPKIndex: true, HasExactPK: true, HasBSI1: true, HasCWPT: true, RowBytes: 256}, params)
	if c.Path != AccessDirectPoint {
		t.Fatalf("exact PK chose %s, want DirectPoint", c.Path)
	}
	// Selective FD lookup prefers VCC1.
	c = ChooseAccessPath(&stats, pRare, CBOStorageCaps{HasVCC1FD: true, HasBSI1: true, HasVBD1: true, HasCWPT: true, RowBytes: 256}, params)
	if c.Path != AccessVCC1FD {
		t.Fatalf("FD chose %s, want VCC1", c.Path)
	}
	// Selective numeric filter prefers BSI1 when no VCC1.
	c = ChooseAccessPath(&stats, pRare, CBOStorageCaps{HasBSI1: true, HasCWPT: true, HasCSBA: true, RowBytes: 256}, params)
	if c.Path != AccessBSI1 {
		t.Fatalf("BSI chose %s, want BSI1", c.Path)
	}
	// Unfiltered scan prefers CSBA over RowScan.
	c = ChooseAccessPath(&stats, nil, CBOStorageCaps{HasCWPT: true, HasCSBA: true, RowBytes: 256}, params)
	if c.Path != AccessCSBA {
		t.Fatalf("unfiltered chose %s, want CSBA", c.Path)
	}
	// No sidecars falls back to RowScan.
	c = ChooseAccessPath(&stats, nil, CBOStorageCaps{RowBytes: 256}, params)
	if c.Path != AccessRowScan {
		t.Fatalf("no caps chose %s, want RowScan", c.Path)
	}

	// Join build side chooses smaller payload relation.
	jc := ChooseJoinStrategy(10_000, 100, 64, 64, 1, true, params)
	if jc.Strategy != JoinHashBroadcast || !jc.BuildRight {
		t.Fatalf("small right join = %+v, want HashBroadcast buildRight", jc)
	}
	// Large distributed equi-join chooses HashRepartition over broadcast.
	jcDist := ChooseJoinStrategy(500_000, 500_000, 128, 128, 8, true, params)
	if jcDist.Strategy != JoinHashRepartition {
		t.Fatalf("large distributed join = %+v, want HashRepartition", jcDist)
	}
	// Non-equi join chooses NestedLoop.
	jcNL := ChooseJoinStrategy(100, 100, 64, 64, 1, false, params)
	if jcNL.Strategy != JoinNestedLoop {
		t.Fatalf("non-equi join = %+v, want NestedLoop", jcNL)
	}
}

func TestCBOWarmZeroAllocs(t *testing.T) {
	stats := buildTestCBOStats(t)
	params := DefaultCBOCostParams()
	preds := []CBOPredicate{
		{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(94107)},
		{ColID: 2, Op: CBOPredEq, Kind: storeio.VCS1KindString, Key: storeio.VCS1OrderKeyString("sf"), Hash: storeio.VCS1HashString("sf")},
	}
	caps := CBOStorageCaps{HasBSI1: true, HasVBD1: true, HasVCC1FD: true, HasCWPT: true, HasCSBA: true, RowBytes: 256}

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if allocs := alloctest.PerRun(100, fn); allocs != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", name, allocs)
		}
	}
	check("CBOSelectivity", func() { _ = CBOSelectivity(&stats, preds[0]) })
	check("CBOSelectivityAND", func() { _ = CBOSelectivityAND(&stats, preds) })
	check("CBOSelectivityANDWithFD", func() { _ = CBOSelectivityANDWithFD(&stats, nil, 1, preds) })
	check("CBOSelectivityOR", func() { _ = CBOSelectivityOR(&stats, preds) })
	check("ChooseAccessPath", func() { _ = ChooseAccessPath(&stats, preds, caps, params) })
	check("ChooseAccessPathWithFD", func() { _ = ChooseAccessPathWithFD(&stats, nil, 1, preds, caps, params) })
	check("ChooseJoinStrategy", func() { _ = ChooseJoinStrategy(100_000, 2_000, 128, 64, 4, true, params) })
}

func TestCBOSelectivityANDWithFDAndCorrelationDamping(t *testing.T) {
	// Build VCS1 stats WITHOUT pairwise CorrEntries so FDGraph alone drives FD elimination
	// and exponential damping drives multi-predicate uncorrelated backoff.
	const rows = 100_000
	var b storeio.VCS1Builder
	b.Reset(1, rows)

	var cCity, cState, cCountry, cTier, cChan storeio.VCS1ColSpec
	cCity.Reset(1, storeio.VCS1KindString)
	cState.Reset(2, storeio.VCS1KindString)
	cCountry.Reset(3, storeio.VCS1KindString)
	cTier.Reset(4, storeio.VCS1KindInt64)
	cChan.Reset(5, storeio.VCS1KindInt64)

	for i := range rows {
		// city='paris' = 1% (1,000 rows), state='idf' = 10% (10,000 rows), country='fr' = 10% (10,000 rows).
		// Naive independence: 0.01 * 0.10 * 0.10 = 0.0001 (100x underestimate!).
		if i < 1_000 {
			cCity.AddString("paris")
			cState.AddString("idf")
			cCountry.AddString("fr")
		} else if i < 10_000 {
			cCity.AddString(fmt.Sprintf("fr-%02d", i%10))
			cState.AddString("idf")
			cCountry.AddString("fr")
		} else {
			cCity.AddString(fmt.Sprintf("w-%03d", i%100))
			cState.AddString(fmt.Sprintf("s-%02d", i%10))
			cCountry.AddString(fmt.Sprintf("c-%02d", i%10))
		}
		cTier.AddInt64(int64(i % 10)) // 10% each
		cChan.AddInt64(int64(i % 10)) // 10% each
	}
	b.Cols = append(b.Cols, cCity, cState, cCountry, cTier, cChan)
	raw, err := b.AppendInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	var stats storeio.VCS1StatsView
	if err := storeio.OpenVCS1Into(raw, &stats); err != nil {
		t.Fatal(err)
	}

	pCity := CBOPredicate{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindString, Key: storeio.VCS1OrderKeyString("paris"), Hash: storeio.VCS1HashString("paris")}
	pState := CBOPredicate{ColID: 2, Op: CBOPredEq, Kind: storeio.VCS1KindString, Key: storeio.VCS1OrderKeyString("idf"), Hash: storeio.VCS1HashString("idf")}
	pCountry := CBOPredicate{ColID: 3, Op: CBOPredEq, Kind: storeio.VCS1KindString, Key: storeio.VCS1OrderKeyString("fr"), Hash: storeio.VCS1HashString("fr")}
	pTier := CBOPredicate{ColID: 4, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(3)}
	pChan := CBOPredicate{ColID: 5, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(7)}

	// Transitive FDGraph: city(1) -> state(2) -> country(3).
	fds := &FDGraph{
		Edges: []FDEdge{
			{TableID: 7, DetColID: 1, DepColID: 2, Exact: true, NullSafe: true},
			{TableID: 7, DetColID: 2, DepColID: 3, Exact: true, NullSafe: true},
		},
	}

	gotCity := CBOSelectivity(&stats, pCity)
	gotFD2 := CBOSelectivityANDWithFD(&stats, fds, 7, []CBOPredicate{pCity, pCountry})
	if math.Abs(gotFD2-gotCity) > 1e-6 {
		t.Fatalf("2-col transitive FD sel = %.6f, want exact city sel %.6f", gotFD2, gotCity)
	}
	gotFD3 := CBOSelectivityANDWithFD(&stats, fds, 7, []CBOPredicate{pCity, pState, pCountry})
	if math.Abs(gotFD3-gotCity) > 1e-6 {
		t.Fatalf("3-col transitive FD sel = %.6f, want exact city sel %.6f", gotFD3, gotCity)
	}
	// Compare against unguided estimate (must show massive underestimate avoided).
	gotNaive := CBOSelectivity(&stats, pCity) * CBOSelectivity(&stats, pState) * CBOSelectivity(&stats, pCountry)
	if gotFD3/gotNaive < 50 {
		t.Fatalf("expected FD elimination to avoid >=50x underestimate: fd=%.6f naive=%.6f", gotFD3, gotNaive)
	}

	// Unverified (Exact: false) FD edge must NOT collapse predicates.
	badFD := &FDGraph{
		Edges: []FDEdge{{TableID: 7, DetColID: 1, DepColID: 3, Exact: false, NullSafe: false}},
	}
	gotUnverified := CBOSelectivityANDWithFD(&stats, badFD, 7, []CBOPredicate{pCity, pCountry})
	if math.Abs(gotUnverified-gotCity) < 1e-4 {
		t.Fatalf("unverified FD edge should not eliminate predicate: got=%.6f city=%.6f", gotUnverified, gotCity)
	}

	// 4 uncorrelated predicates (no FD): exponential damping beats blind product.
	preds4 := []CBOPredicate{pState, pCountry, pTier, pChan}
	gotDamped := CBOSelectivityANDWithFD(&stats, nil, 0, preds4)
	blind := CBOSelectivity(&stats, pState) * CBOSelectivity(&stats, pCountry) * CBOSelectivity(&stats, pTier) * CBOSelectivity(&stats, pChan)
	if gotDamped <= blind*5 {
		t.Fatalf("expected exponential damping to prevent collapse on 4 predicates: damped=%.6f blind=%.6f", gotDamped, blind)
	}

	// ChooseAccessPathWithFD must reflect exact FD cardinality.
	params := DefaultCBOCostParams()
	caps := CBOStorageCaps{HasBSI1: true, HasCWPT: true, RowBytes: 128}
	choice := ChooseAccessPathWithFD(&stats, fds, 7, []CBOPredicate{pCity, pState, pCountry}, caps, params)
	if math.Abs(choice.Selectivity-gotCity) > 1e-6 {
		t.Fatalf("ChooseAccessPathWithFD sel=%.6f want=%.6f", choice.Selectivity, gotCity)
	}

	// Warm zero-alloc gate with non-nil FDGraph.
	if allocs := alloctest.PerRun(200, func() {
		_ = CBOSelectivityANDWithFD(&stats, fds, 7, []CBOPredicate{pCity, pState, pCountry})
		_ = ChooseAccessPathWithFD(&stats, fds, 7, []CBOPredicate{pCity, pState, pCountry}, caps, params)
	}); allocs != 0 {
		t.Fatalf("FD-aware CBO warm allocs/run = %.2f, want 0", allocs)
	}
}

var cboBenchSink float64

func BenchmarkCBOHotPaths(b *testing.B) {
	stats := buildTestCBOStats(b)
	params := DefaultCBOCostParams()
	fds := &FDGraph{
		Edges: []FDEdge{
			{TableID: 1, DetColID: 1, DepColID: 2, Exact: true, NullSafe: true},
		},
	}
	preds := []CBOPredicate{
		{ColID: 1, Op: CBOPredEq, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(94107)},
		{ColID: 2, Op: CBOPredEq, Kind: storeio.VCS1KindString, Key: storeio.VCS1OrderKeyString("sf"), Hash: storeio.VCS1HashString("sf")},
		{ColID: 3, Op: CBOPredBetween, Kind: storeio.VCS1KindInt64, Key: storeio.VCS1OrderKeyInt64(20), KeyHi: storeio.VCS1OrderKeyInt64(34)},
	}
	caps := CBOStorageCaps{HasBSI1: true, HasVBD1: true, HasVCC1FD: true, HasCWPT: true, HasCSBA: true, RowBytes: 256}

	b.Run("CBOSelectivity", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cboBenchSink = CBOSelectivity(&stats, preds[0])
		}
	})
	b.Run("CBOSelectivityAND", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cboBenchSink = CBOSelectivityAND(&stats, preds)
		}
	})
	b.Run("CBOSelectivityANDWithFD", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cboBenchSink = CBOSelectivityANDWithFD(&stats, fds, 1, preds)
		}
	})
	b.Run("ChooseAccessPathWithFD", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cboBenchSink = ChooseAccessPathWithFD(&stats, fds, 1, preds, caps, params).Cost
		}
	})
	b.Run("ChooseJoinStrategy", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cboBenchSink = ChooseJoinStrategy(500_000, 10_000, 128, 64, 8, true, params).Cost
		}
	})
}
