package query

import (
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func makeC5GeoAndCommerceVCC2(t testing.TB, rows int) ([]byte, []storeio.VCC2ColumnInput, storeio.VCC2Plan) {
	t.Helper()
	type geo struct {
		city, state, country, tz []byte
	}
	// 128 cities across 16 states, 4 countries, 4 timezones so naive independence
	// severely underestimates conjunctive selectivity (100x-1000x error!).
	geos := make([]geo, 128)
	states := [][]byte{
		[]byte("CA"), []byte("NY"), []byte("TX"), []byte("WA"),
		[]byte("BE"), []byte("BY"), []byte("HH"), []byte("NW"),
		[]byte("IDF"), []byte("ARA"), []byte("PACA"), []byte("OCC"),
		[]byte("ENG"), []byte("SCT"), []byte("WLS"), []byte("NIR"),
	}
	countries := [][]byte{[]byte("US"), []byte("DE"), []byte("FR"), []byte("GB")}
	tzs := [][]byte{[]byte("America/New_York"), []byte("Europe/Berlin"), []byte("Europe/Paris"), []byte("Europe/London")}
	for i := range geos {
		ci := i / 32
		si := i / 8
		geos[i] = geo{
			city:    []byte("city-" + string(rune('A'+i/26)) + string(rune('a'+i%26)) + string(rune('0'+i%10))),
			state:   states[si],
			country: countries[ci],
			tz:      tzs[ci],
		}
	}
	// Ensure city names are strictly unique across all 128 entries.
	for i := range geos {
		b := []byte("city-000")
		b[5] = byte('0' + (i / 100))
		b[6] = byte('0' + ((i / 10) % 10))
		b[7] = byte('0' + (i % 10))
		geos[i].city = b
	}

	city := make([][]byte, rows)
	state := make([][]byte, rows)
	country := make([][]byte, rows)
	tz := make([][]byte, rows)
	orderdate := make([]int64, rows)
	shipdate := make([]int64, rows)
	receiptdate := make([]int64, rows)
	price := make([]int64, rows)
	total := make([]int64, rows)
	altTZ := []byte("UTC")

	for i := range rows {
		g := geos[i%len(geos)]
		city[i] = g.city
		state[i] = g.state
		country[i] = g.country
		// 1% approximate FD exceptions on tz.
		if i%101 == 0 {
			tz[i] = altTZ
		} else {
			tz[i] = g.tz
		}
		od := int64(18000 + (i*17)%1000)
		sd := od + int64(1+i%5)
		rd := sd + int64(1+i%4)
		orderdate[i] = od
		shipdate[i] = sd
		receiptdate[i] = rd

		p := int64(100 + (i*7919)%100_000)
		price[i] = p
		total[i] = p + (p*8+50)/100
	}
	cols := []storeio.VCC2ColumnInput{
		{Kind: storeio.VCC2String, Strings: city},    // 0
		{Kind: storeio.VCC2String, Strings: state},   // 1
		{Kind: storeio.VCC2String, Strings: country}, // 2
		{Kind: storeio.VCC2String, Strings: tz},      // 3
		{Kind: storeio.VCC2Int64, Ints: orderdate},   // 4
		{Kind: storeio.VCC2Int64, Ints: shipdate},    // 5
		{Kind: storeio.VCC2Int64, Ints: receiptdate}, // 6
		{Kind: storeio.VCC2Int64, Ints: price},       // 7
		{Kind: storeio.VCC2Int64, Ints: total},       // 8
	}
	var sc storeio.VCC2EncodeScratch
	raw, plan, err := storeio.EncodeVCC2Into(nil, cols, nil, &sc)
	if err != nil {
		t.Fatalf("EncodeVCC2Into: %v", err)
	}
	return raw, cols, plan
}

func TestVCC2CBOBridgeAndAccuracyProof(t *testing.T) {
	const rows = 32_768
	raw, cols, _ := makeC5GeoAndCommerceVCC2(t, rows)

	var fd FDGraph
	var model VCC2CBOModel
	const tableID = uint32(7)
	if err := ExtractVCC2CBOModelInto(tableID, raw, &fd, &model); err != nil {
		t.Fatalf("ExtractVCC2CBOModelInto: %v", err)
	}
	if model.Rows != rows || model.ColCount != 9 || model.EdgeCount < 5 {
		t.Fatalf("unexpected model: rows=%d cols=%d edges=%d", model.Rows, model.ColCount, model.EdgeCount)
	}
	// Verify VCS1CorrEntry ordering invariant (ColA < ColB) and non-empty export.
	corrs := model.CorrEntries()
	if len(corrs) != model.EdgeCount {
		t.Fatalf("corr len=%d != edgeCount=%d", len(corrs), model.EdgeCount)
	}
	for _, ce := range corrs {
		if ce.ColA >= ce.ColB {
			t.Fatalf("VCS1CorrEntry violated ColA < ColB: %+v", ce)
		}
	}
	// Verify exact FDGraph integration (city -> state -> country must be Exact+NullSafe).
	if ok, hops, _ := fd.Determines(tableID, 0, 2); !ok || hops < 1 {
		t.Fatalf("expected FDGraph to prove city(0) -> country(2), got ok=%v hops=%d", ok, hops)
	}
	// Verify transitive exact chain probability on city -> state -> country.
	if ok, hops, pExact := model.FDChainDetermines(0, 2); !ok || hops < 1 || pExact != 1.0 {
		t.Fatalf("expected exact chain city->country, got ok=%v hops=%d pExact=%.4f", ok, hops, pExact)
	}

	// 1) Geo 4-predicate query: city='city-000' AND state='CA' AND country='US' AND tz='America/New_York'
	actualGeo := 0
	for i := range rows {
		if string(cols[0].Strings[i]) == "city-000" &&
			string(cols[1].Strings[i]) == "CA" &&
			string(cols[2].Strings[i]) == "US" &&
			string(cols[3].Strings[i]) == "America/New_York" {
			actualGeo++
		}
	}
	trueGeoSel := float64(actualGeo) / float64(rows)
	geoPreds := []VCC2CBOPredicate{
		{Col: 0, Kind: VCC2PredEq, Sel: 1.0 / 128.0},
		{Col: 1, Kind: VCC2PredEq, Sel: 1.0 / 16.0},
		{Col: 2, Kind: VCC2PredEq, Sel: 1.0 / 4.0},
		{Col: 3, Kind: VCC2PredEq, Sel: 1.0 / 4.0},
	}
	naiveGeo := EstimateNaiveSelectivity(geoPreds)
	vcc2Geo := model.EstimateConjunctiveSelectivity(geoPreds)
	naiveGeoErr := math.Max(trueGeoSel/naiveGeo, naiveGeo/trueGeoSel)
	vcc2GeoErr := math.Max(trueGeoSel/vcc2Geo, vcc2Geo/trueGeoSel)
	t.Logf("Geo 4-pred: true=%.6f (%d rows) | naive=%.8f (err=%.1fx) | VCC2-CBO=%.6f (err=%.3fx)",
		trueGeoSel, actualGeo, naiveGeo, naiveGeoErr, vcc2Geo, vcc2GeoErr)
	if naiveGeoErr < 100 || vcc2GeoErr > 1.25 {
		t.Fatalf("unexpected geo accuracy: naiveErr=%.1fx vcc2Err=%.3fx", naiveGeoErr, vcc2GeoErr)
	}

	// 2) Correlated date chain query: orderdate, shipdate, receiptdate in narrow window.
	loOD, hiOD := int64(18200), int64(18249) // 5% of 1000-day range
	loSD, hiSD := int64(18201), int64(18254)
	loRD, hiRD := int64(18202), int64(18258)
	actualDate := 0
	for i := range rows {
		if cols[4].Ints[i] >= loOD && cols[4].Ints[i] <= hiOD &&
			cols[5].Ints[i] >= loSD && cols[5].Ints[i] <= hiSD &&
			cols[6].Ints[i] >= loRD && cols[6].Ints[i] <= hiRD {
			actualDate++
		}
	}
	trueDateSel := float64(actualDate) / float64(rows)
	datePreds := []VCC2CBOPredicate{
		{Col: 4, Kind: VCC2PredRange, Sel: 50.0 / 1000.0, HasRange: true, LoInt: loOD, HiInt: hiOD},
		{Col: 5, Kind: VCC2PredRange, Sel: 54.0 / 1000.0, HasRange: true, LoInt: loSD, HiInt: hiSD},
		{Col: 6, Kind: VCC2PredRange, Sel: 57.0 / 1000.0, HasRange: true, LoInt: loRD, HiInt: hiRD},
	}
	naiveDate := EstimateNaiveSelectivity(datePreds)
	vcc2Date := model.EstimateConjunctiveSelectivity(datePreds)
	naiveDateErr := math.Max(trueDateSel/naiveDate, naiveDate/trueDateSel)
	vcc2DateErr := math.Max(trueDateSel/vcc2Date, vcc2Date/trueDateSel)
	t.Logf("Date 3-pred: true=%.6f (%d rows) | naive=%.8f (err=%.1fx) | VCC2-CBO=%.6f (err=%.3fx)",
		trueDateSel, actualDate, naiveDate, naiveDateErr, vcc2Date, vcc2DateErr)
	if naiveDateErr < 100 || vcc2DateErr > 1.5 {
		t.Fatalf("unexpected date accuracy: naiveErr=%.1fx vcc2Err=%.3fx", naiveDateErr, vcc2DateErr)
	}

	// 3) Rational price/total query (total = round(price * 108 / 100)).
	loP, hiP := int64(20_000), int64(29_999) // 10%
	loT, hiT := int64(21_600), int64(32_400)
	actualPrice := 0
	for i := range rows {
		if cols[7].Ints[i] >= loP && cols[7].Ints[i] <= hiP &&
			cols[8].Ints[i] >= loT && cols[8].Ints[i] <= hiT {
			actualPrice++
		}
	}
	truePriceSel := float64(actualPrice) / float64(rows)
	pricePreds := []VCC2CBOPredicate{
		{Col: 7, Kind: VCC2PredRange, Sel: 0.10, HasRange: true, LoInt: loP, HiInt: hiP},
		{Col: 8, Kind: VCC2PredRange, Sel: 0.10, HasRange: true, LoInt: loT, HiInt: hiT},
	}
	naivePrice := EstimateNaiveSelectivity(pricePreds)
	vcc2Price := model.EstimateConjunctiveSelectivity(pricePreds)
	naivePriceErr := math.Max(truePriceSel/naivePrice, naivePrice/truePriceSel)
	vcc2PriceErr := math.Max(truePriceSel/vcc2Price, vcc2Price/truePriceSel)
	t.Logf("Price/Total 2-pred: true=%.6f (%d rows) | naive=%.8f (err=%.1fx) | VCC2-CBO=%.6f (err=%.3fx)",
		truePriceSel, actualPrice, naivePrice, naivePriceErr, vcc2Price, vcc2PriceErr)
	if vcc2PriceErr >= naivePriceErr {
		t.Fatalf("expected VCC2-CBO (%.3fx) better than naive (%.1fx)", vcc2PriceErr, naivePriceErr)
	}

	// Fail-closed on corrupt VCC2 bytes.
	bad := append([]byte(nil), raw...)
	bad[0] = 'X'
	if err := ExtractVCC2CBOModelInto(tableID, bad, nil, &model); err == nil {
		t.Fatal("expected error on corrupt VCC2 input")
	}
}

func TestVCC2CBOZeroAllocsWarm(t *testing.T) {
	raw, _, _ := makeC5GeoAndCommerceVCC2(t, 4096)
	var model VCC2CBOModel
	var fd FDGraph
	fd.Edges = make([]FDEdge, 0, 16)
	if err := ExtractVCC2CBOModelInto(1, raw, &fd, &model); err != nil {
		t.Fatal(err)
	}
	geoPreds := []VCC2CBOPredicate{
		{Col: 0, Kind: VCC2PredEq, Sel: 1.0 / 128.0},
		{Col: 1, Kind: VCC2PredEq, Sel: 1.0 / 16.0},
		{Col: 2, Kind: VCC2PredEq, Sel: 1.0 / 4.0},
		{Col: 3, Kind: VCC2PredEq, Sel: 1.0 / 4.0},
	}
	datePreds := []VCC2CBOPredicate{
		{Col: 4, Kind: VCC2PredRange, Sel: 0.05, HasRange: true, LoInt: 18200, HiInt: 18249},
		{Col: 5, Kind: VCC2PredRange, Sel: 0.054, HasRange: true, LoInt: 18201, HiInt: 18254},
		{Col: 6, Kind: VCC2PredRange, Sel: 0.057, HasRange: true, LoInt: 18202, HiInt: 18258},
	}

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(100, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	check("ExtractVCC2CBOModelInto", func() {
		fd.Edges = fd.Edges[:0]
		if e := ExtractVCC2CBOModelInto(1, raw, &fd, &model); e != nil {
			panic(e)
		}
	})
	check("FDChainDetermines", func() {
		if ok, _, _ := model.FDChainDetermines(0, 2); !ok {
			panic("expected chain")
		}
	})
	check("EstimateSel_Geo4Pred", func() {
		if s := model.EstimateConjunctiveSelectivity(geoPreds); s <= 0 {
			panic("zero sel")
		}
	})
	check("EstimateSel_Date3Pred", func() {
		if s := model.EstimateConjunctiveSelectivity(datePreds); s <= 0 {
			panic("zero sel")
		}
	})
}

func BenchmarkVCC2CBOBridgeAndSelectivity(b *testing.B) {
	raw, _, _ := makeC5GeoAndCommerceVCC2(b, 32_768)
	var model VCC2CBOModel
	var fd FDGraph
	fd.Edges = make([]FDEdge, 0, 16)
	if err := ExtractVCC2CBOModelInto(1, raw, &fd, &model); err != nil {
		b.Fatal(err)
	}
	geoPreds := []VCC2CBOPredicate{
		{Col: 0, Kind: VCC2PredEq, Sel: 1.0 / 128.0},
		{Col: 1, Kind: VCC2PredEq, Sel: 1.0 / 16.0},
		{Col: 2, Kind: VCC2PredEq, Sel: 1.0 / 4.0},
		{Col: 3, Kind: VCC2PredEq, Sel: 1.0 / 4.0},
	}
	datePreds := []VCC2CBOPredicate{
		{Col: 4, Kind: VCC2PredRange, Sel: 0.05, HasRange: true, LoInt: 18200, HiInt: 18249},
		{Col: 5, Kind: VCC2PredRange, Sel: 0.054, HasRange: true, LoInt: 18201, HiInt: 18254},
		{Col: 6, Kind: VCC2PredRange, Sel: 0.057, HasRange: true, LoInt: 18202, HiInt: 18258},
	}

	b.Run("ExtractBridge", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			fd.Edges = fd.Edges[:0]
			if e := ExtractVCC2CBOModelInto(1, raw, &fd, &model); e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("FDChainDetermines", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _, _ = model.FDChainDetermines(0, 2)
		}
	})
	b.Run("EstimateSel_Geo4Pred", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = model.EstimateConjunctiveSelectivity(geoPreds)
		}
	})
	b.Run("EstimateSel_Date3Pred", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_ = model.EstimateConjunctiveSelectivity(datePreds)
		}
	})
}
