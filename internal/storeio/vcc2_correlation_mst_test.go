package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"
)

func makeVCC2CorrelatedTable(rows int) ([]VCC2ColumnInput, []string, int) {
	names := []string{
		"orderdate", "shipdate", "receiptdate",
		"city", "state", "country", "tz",
		"price", "tax", "total",
		"start_ts", "end_ts",
		"noise",
	}
	orderdate := make([]int64, rows)
	shipdate := make([]int64, rows)
	receiptdate := make([]int64, rows)
	city := make([][]byte, rows)
	state := make([][]byte, rows)
	country := make([][]byte, rows)
	tz := make([][]byte, rows)
	price := make([]int64, rows)
	tax := make([]int64, rows)
	total := make([]int64, rows)
	startTS := make([]int64, rows)
	endTS := make([]int64, rows)
	noise := make([]int64, rows)

	type geo struct {
		city, state, country, tz []byte
	}
	geos := []geo{
		{[]byte("San Francisco"), []byte("CA"), []byte("US"), []byte("America/Los_Angeles")},
		{[]byte("Los Angeles"), []byte("CA"), []byte("US"), []byte("America/Los_Angeles")},
		{[]byte("San Diego"), []byte("CA"), []byte("US"), []byte("America/Los_Angeles")},
		{[]byte("New York"), []byte("NY"), []byte("US"), []byte("America/New_York")},
		{[]byte("Buffalo"), []byte("NY"), []byte("US"), []byte("America/New_York")},
		{[]byte("Austin"), []byte("TX"), []byte("US"), []byte("America/Chicago")},
		{[]byte("Dallas"), []byte("TX"), []byte("US"), []byte("America/Chicago")},
		{[]byte("Seattle"), []byte("WA"), []byte("US"), []byte("America/Los_Angeles")},
		{[]byte("London"), []byte("ENG"), []byte("GB"), []byte("Europe/London")},
		{[]byte("Manchester"), []byte("ENG"), []byte("GB"), []byte("Europe/London")},
		{[]byte("Berlin"), []byte("BE"), []byte("DE"), []byte("Europe/Berlin")},
		{[]byte("Munich"), []byte("BY"), []byte("DE"), []byte("Europe/Berlin")},
		{[]byte("Paris"), []byte("IDF"), []byte("FR"), []byte("Europe/Paris")},
		{[]byte("Lyon"), []byte("ARA"), []byte("FR"), []byte("Europe/Paris")},
		{[]byte("Tokyo"), []byte("TYO"), []byte("JP"), []byte("Asia/Tokyo")},
		{[]byte("Osaka"), []byte("OSK"), []byte("JP"), []byte("Asia/Tokyo")},
	}
	altTZ := []byte("UTC")

	rawBytes := 0
	var x uint64 = 0x9e3779b97f4a7c15
	nextRand := func() uint64 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		return x
	}
	for i := range rows {
		// Dates in days since epoch (wide multi-year range).
		od := int64(18000 + (i*17)%1800)
		sd := od + int64(1+i%7)
		rd := sd + int64(1+i%5)
		orderdate[i] = od
		shipdate[i] = sd
		receiptdate[i] = rd

		// Geo hierarchy with 1% exception rows in tz to exercise approximate FD patches.
		g := geos[i%len(geos)]
		city[i] = g.city
		state[i] = g.state
		country[i] = g.country
		if i%101 == 0 {
			tz[i] = altTZ
		} else {
			tz[i] = g.tz
		}

		// Pricing: tax ≈ 8% of price (integer cents), total = price + tax.
		p := int64(100 + (i*7919)%500_000)
		tx := (p*8 + 50) / 100
		price[i] = p
		tax[i] = tx
		total[i] = p + tx

		// Timestamps with small durations + 0.5% huge outlier durations (PFOR).
		st := int64(1_700_000_000_000_000_000) + int64(i)*1_000_000
		dur := int64(500 + (i*31)%4000)
		if i%200 == 0 {
			dur += 10_000_000_000
		}
		startTS[i] = st
		endTS[i] = st + dur

		// Uncorrelated pseudo-random int64 column.
		noise[i] = int64(nextRand())

		rawBytes += 9*8 + len(city[i]) + len(state[i]) + len(country[i]) + len(tz[i])
	}

	cols := []VCC2ColumnInput{
		{Kind: VCC2Int64, Ints: orderdate},
		{Kind: VCC2Int64, Ints: shipdate},
		{Kind: VCC2Int64, Ints: receiptdate},
		{Kind: VCC2String, Strings: city},
		{Kind: VCC2String, Strings: state},
		{Kind: VCC2String, Strings: country},
		{Kind: VCC2String, Strings: tz},
		{Kind: VCC2Int64, Ints: price},
		{Kind: VCC2Int64, Ints: tax},
		{Kind: VCC2Int64, Ints: total},
		{Kind: VCC2Int64, Ints: startTS},
		{Kind: VCC2Int64, Ints: endTS},
		{Kind: VCC2Int64, Ints: noise},
	}
	return cols, names, rawBytes
}

func TestVCC2TPCAndClickBenchRoundTrip(t *testing.T) {
	const rows = 16_384
	cols, names, rawBytes := makeVCC2CorrelatedTable(rows)
	var esc VCC2EncodeScratch
	frame, plan, err := EncodeVCC2Into(nil, cols, nil, &esc)
	if err != nil {
		t.Fatalf("EncodeVCC2Into: %v", err)
	}
	var indepTotal int
	var edgesFound int
	for _, e := range plan.Edges {
		indepTotal += e.IndepBytes
		if e.Parent >= 0 {
			edgesFound++
		}
		t.Logf("  col=%-11s parent=%-11s enc=%2d mul=%d div=%d indep=%6d B actual=%6d B saved=%6d B",
			names[e.Col],
			func() string {
				if e.Parent < 0 {
					return "ROOT"
				}
				return names[e.Parent]
			}(),
			e.Encoding, e.Mul, e.Div, e.IndepBytes, e.ActualBytes, e.SavedBytes)
	}
	t.Logf("VCC2 (%d rows, %d MST edges): raw=%d B (%.2f B/r) | indep=%d B (%.2f B/r) | VCC2=%d B (%.2f B/r, %.2fx vs indep, %.2fx vs raw)",
		rows, edgesFound,
		rawBytes, float64(rawBytes)/rows,
		indepTotal, float64(indepTotal)/rows,
		len(frame), float64(len(frame))/rows,
		float64(indepTotal)/float64(len(frame)),
		float64(rawBytes)/float64(len(frame)))

	if edgesFound < 6 {
		t.Fatalf("expected >= 6 MST correlation edges, got %d", edgesFound)
	}
	if len(frame) >= indepTotal {
		t.Fatalf("expected VCC2 (%d) < indep (%d)", len(frame), indepTotal)
	}

	var view VCC2View
	if err := OpenVCC2ViewInto(frame, &view); err != nil {
		t.Fatalf("OpenVCC2ViewInto: %v", err)
	}
	if view.Rows() != rows || view.ColCount() != len(cols) || view.EdgeCount() != edgesFound {
		t.Fatalf("view header mismatch: rows=%d cols=%d edges=%d", view.Rows(), view.ColCount(), view.EdgeCount())
	}
	for c, e := range plan.Edges {
		meta, ok := view.ColumnMeta(c)
		if !ok || meta.Kind != e.Kind || meta.Encoding != e.Encoding || meta.Parent != e.Parent {
			t.Fatalf("ColumnMeta(%d) = (%+v,%v), want kind=%d enc=%d parent=%d", c, meta, ok, e.Kind, e.Encoding, e.Parent)
		}
	}
	// Verify uncorrelated noise column stayed a root.
	if view.Parent(12) != -1 {
		t.Fatalf("expected noise col 12 to be ROOT, got parent=%d", view.Parent(12))
	}

	// Full cell-by-cell round-trip verification for every column.
	var dsc VCC2DecodeScratch
	var intBuf []int64
	var codeBuf []uint16
	var strBuf []byte
	for c := range cols {
		if cols[c].Kind == VCC2Int64 {
			intBuf, err = view.DecodeInt64ColumnInto(c, intBuf[:0], &dsc)
			if err != nil {
				t.Fatalf("DecodeInt64ColumnInto(%s): %v", names[c], err)
			}
			for r, want := range cols[c].Ints {
				if intBuf[r] != want {
					t.Fatalf("col=%s row=%d got=%d want=%d", names[c], r, intBuf[r], want)
				}
			}
		} else {
			codeBuf, err = view.DecodeStringCodesInto(c, codeBuf[:0], &dsc)
			if err != nil {
				t.Fatalf("DecodeStringCodesInto(%s): %v", names[c], err)
			}
			for r, want := range cols[c].Strings {
				b, ok := view.DictEntryBytes(c, codeBuf[r])
				if !ok || !bytes.Equal(b, want) {
					t.Fatalf("col=%s row=%d bulk got=%q ok=%v want=%q", names[c], r, b, ok, want)
				}
				if r%37 == 0 {
					strBuf, ok = view.DecodeStringAtInto(c, r, strBuf[:0])
					if !ok || !bytes.Equal(strBuf, want) {
						t.Fatalf("col=%s row=%d point got=%q ok=%v want=%q", names[c], r, strBuf, ok, want)
					}
				}
			}
		}
	}
}

func TestVCC2OverflowWrappingAndEmpty(t *testing.T) {
	// Empty table.
	empty := []VCC2ColumnInput{{Kind: VCC2Int64}, {Kind: VCC2String}}
	rawE, _, err := EncodeVCC2Into(nil, empty, nil, nil)
	if err != nil {
		t.Fatalf("empty encode: %v", err)
	}
	var ve VCC2View
	if err := OpenVCC2ViewInto(rawE, &ve); err != nil || ve.Rows() != 0 {
		t.Fatalf("empty open: err=%v rows=%d", err, ve.Rows())
	}

	// Extreme wrapping int64 bounds + constant column.
	n := 512
	a := make([]int64, n)
	b := make([]int64, n)
	c := make([]int64, n)
	for i := range n {
		a[i] = math.MinInt64 + int64(i)*1000
		if i&1 == 0 {
			b[i] = math.MaxInt64 - int64(i)
		} else {
			b[i] = a[i] + 123
		}
		c[i] = -7
	}
	cols := []VCC2ColumnInput{
		{Kind: VCC2Int64, Ints: a},
		{Kind: VCC2Int64, Ints: b},
		{Kind: VCC2Int64, Ints: c},
	}
	raw, _, err := EncodeVCC2Into(nil, cols, nil, nil)
	if err != nil {
		t.Fatalf("extreme encode: %v", err)
	}
	var v VCC2View
	if err := OpenVCC2ViewInto(raw, &v); err != nil {
		t.Fatalf("extreme open: %v", err)
	}
	var dsc VCC2DecodeScratch
	var out []int64
	for ci := range cols {
		out, err = v.DecodeInt64ColumnInto(ci, out[:0], &dsc)
		if err != nil {
			t.Fatalf("decode col %d: %v", ci, err)
		}
		for r, want := range cols[ci].Ints {
			if out[r] != want {
				t.Fatalf("col=%d row=%d got=%d want=%d", ci, r, out[r], want)
			}
		}
	}
}

func TestVCC2CycleRejectionAndFailClosed(t *testing.T) {
	// Reject cyclic user plan on encode.
	cols := []VCC2ColumnInput{
		{Kind: VCC2Int64, Ints: []int64{1, 2, 3, 4}},
		{Kind: VCC2Int64, Ints: []int64{2, 3, 4, 5}},
		{Kind: VCC2Int64, Ints: []int64{3, 4, 5, 6}},
	}
	cyclicPlan := VCC2Plan{
		ColCount: 3,
		Edges: []VCC2EdgeDesc{
			{Col: 0, Kind: VCC2Int64, Parent: 2, Encoding: VCCEncIntAffine, Mul: 1, Div: 1},
			{Col: 1, Kind: VCC2Int64, Parent: 0, Encoding: VCCEncIntAffine, Mul: 1, Div: 1},
			{Col: 2, Kind: VCC2Int64, Parent: 1, Encoding: VCCEncIntAffine, Mul: 1, Div: 1},
		},
	}
	if _, _, err := EncodeVCC2Into(nil, cols, &cyclicPlan, nil); !errors.Is(err, ErrVCC2Cycle) {
		t.Fatalf("cyclic encode: got %v, want ErrVCC2Cycle", err)
	}

	// Build a valid correlated frame, then test fail-closed frame tampering.
	bigCols, _, _ := makeVCC2CorrelatedTable(512)
	raw, _, err := EncodeVCC2Into(nil, bigCols, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var v VCC2View
	reCRC := func(b []byte) {
		binary.LittleEndian.PutUint32(b[len(b)-vcc2TrailerLen:], PageChecksum(b[:len(b)-vcc2TrailerLen]))
	}

	// Bad magic, version, flags, reserved, truncation, trailing byte, CRC flip.
	mut := bytes.Clone(raw)
	mut[0] = 'X'
	if err := OpenVCC2ViewInto(mut, &v); err == nil {
		t.Fatal("expected error for bad magic")
	}
	mut = bytes.Clone(raw)
	mut[4] = 99
	if err := OpenVCC2ViewInto(mut, &v); err == nil {
		t.Fatal("expected error for bad version")
	}
	mut = bytes.Clone(raw)
	mut[5] = 1
	if err := OpenVCC2ViewInto(mut, &v); err == nil {
		t.Fatal("expected error for unknown flag")
	}
	mut = bytes.Clone(raw)
	mut[20] = 1
	if err := OpenVCC2ViewInto(mut, &v); err == nil {
		t.Fatal("expected error for reserved byte")
	}
	if err := OpenVCC2ViewInto(raw[:len(raw)-1], &v); err == nil {
		t.Fatal("expected error for truncation")
	}
	if err := OpenVCC2ViewInto(append(bytes.Clone(raw), 0), &v); err == nil {
		t.Fatal("expected error for trailing byte")
	}
	mut = bytes.Clone(raw)
	mut[len(mut)/2] ^= 0x20
	if err := OpenVCC2ViewInto(mut, &v); err == nil {
		t.Fatal("expected error for CRC flip")
	}

	// Craft a self-loop in directory entry 0 (with valid CRC) -> must return ErrVCC2Cycle.
	mut = bytes.Clone(raw)
	mut[vcc2HeaderLen+2] = 0 // col 0 parent = 0
	reCRC(mut)
	if err := OpenVCC2ViewInto(mut, &v); !errors.Is(err, ErrVCC2Cycle) {
		t.Fatalf("self-loop: got %v, want ErrVCC2Cycle", err)
	}

	// Craft a 2-node cycle (0 -> 1 -> 0) directly in binary bytes (with valid CRC).
	cycFrame := make([]byte, vcc2HeaderLen+2*vcc2DirEntryLen+2*26+vcc2TrailerLen)
	copy(cycFrame[0:4], "VCC2")
	cycFrame[4] = vcc2Version
	binary.LittleEndian.PutUint16(cycFrame[6:8], 2)
	binary.LittleEndian.PutUint32(cycFrame[8:12], 0)
	binary.LittleEndian.PutUint32(cycFrame[12:16], uint32(2*vcc2DirEntryLen+2*26))
	binary.LittleEndian.PutUint16(cycFrame[16:18], 2)
	off0 := vcc2HeaderLen
	off1 := off0 + vcc2DirEntryLen
	d0 := 2 * vcc2DirEntryLen
	d1 := d0 + 26
	// Col 0 -> parent 1
	cycFrame[off0] = byte(VCC2Int64)
	cycFrame[off0+1] = VCCEncIntAffine
	cycFrame[off0+2] = 1
	cycFrame[off0+3] = 0
	binary.LittleEndian.PutUint32(cycFrame[off0+4:off0+8], uint32(d0))
	binary.LittleEndian.PutUint32(cycFrame[off0+8:off0+12], 26)
	p0 := vcc2HeaderLen + d0
	cycFrame[p0] = 1
	cycFrame[p0+1] = 0
	binary.LittleEndian.PutUint32(cycFrame[p0+2:p0+6], 1)
	// Col 1 -> parent 0
	cycFrame[off1] = byte(VCC2Int64)
	cycFrame[off1+1] = VCCEncIntAffine
	cycFrame[off1+2] = 0
	cycFrame[off1+3] = 0
	binary.LittleEndian.PutUint32(cycFrame[off1+4:off1+8], uint32(d1))
	binary.LittleEndian.PutUint32(cycFrame[off1+8:off1+12], 26)
	p1 := vcc2HeaderLen + d1
	cycFrame[p1] = 0
	cycFrame[p1+1] = 0
	binary.LittleEndian.PutUint32(cycFrame[p1+2:p1+6], 1)
	reCRC(cycFrame)
	if err := OpenVCC2ViewInto(cycFrame, &v); !errors.Is(err, ErrVCC2Cycle) {
		t.Fatalf("2-node cycle: got %v, want ErrVCC2Cycle", err)
	}
}

func TestVCC2ZeroAllocsWarmDecode(t *testing.T) {
	const rows = 4096
	cols, _, _ := makeVCC2CorrelatedTable(rows)
	var esc VCC2EncodeScratch
	frame, _, err := EncodeVCC2Into(nil, cols, nil, &esc)
	if err != nil {
		t.Fatal(err)
	}
	var view VCC2View
	if err := OpenVCC2ViewInto(frame, &view); err != nil {
		t.Fatal(err)
	}
	var dsc VCC2DecodeScratch
	intBuf := make([]int64, 0, rows)
	codeBuf := make([]uint16, 0, rows)
	strBuf := make([]byte, 0, 128)

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(100, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	check("OpenVCC2ViewInto", func() {
		if e := OpenVCC2ViewInto(frame, &view); e != nil {
			panic(e)
		}
	})
	check("DecodeInt_receiptdate", func() {
		var e error
		intBuf, e = view.DecodeInt64ColumnInto(2, intBuf[:0], &dsc)
		if e != nil || len(intBuf) != rows {
			panic("bad int")
		}
	})
	check("DecodeInt_tax_rational", func() {
		var e error
		intBuf, e = view.DecodeInt64ColumnInto(8, intBuf[:0], &dsc)
		if e != nil || len(intBuf) != rows {
			panic("bad tax")
		}
	})
	check("DecodeInt_end_ts_PFOR", func() {
		var e error
		intBuf, e = view.DecodeInt64ColumnInto(11, intBuf[:0], &dsc)
		if e != nil || len(intBuf) != rows {
			panic("bad end_ts")
		}
	})
	check("DecodeStrCodes_tz_chain", func() {
		var e error
		codeBuf, e = view.DecodeStringCodesInto(6, codeBuf[:0], &dsc)
		if e != nil || len(codeBuf) != rows {
			panic("bad tz")
		}
	})
	check("DecodeStringAt_tz_exc", func() {
		var ok bool
		strBuf, ok = view.DecodeStringAtInto(6, 101, strBuf[:0])
		if !ok || string(strBuf) != "UTC" {
			panic("bad tz exc")
		}
	})
}

func BenchmarkVCC2AnalyzeEncodeDecode(b *testing.B) {
	const rows = 100_000
	cols, _, rawBytes := makeVCC2CorrelatedTable(rows)
	var esc VCC2EncodeScratch
	frame, plan, err := EncodeVCC2Into(nil, cols, nil, &esc)
	if err != nil {
		b.Fatal(err)
	}
	indepTotal := 0
	edges := 0
	for _, e := range plan.Edges {
		indepTotal += e.IndepBytes
		if e.Parent >= 0 {
			edges++
		}
	}
	var view VCC2View
	if err := OpenVCC2ViewInto(frame, &view); err != nil {
		b.Fatal(err)
	}
	b.Logf("Size (%d rows, %d edges): raw=%d B (%.2f B/r) | indep=%d B (%.2f B/r) | VCC2=%d B (%.2f B/r, %.2fx vs indep, %.2fx vs raw)",
		rows, edges,
		rawBytes, float64(rawBytes)/rows,
		indepTotal, float64(indepTotal)/rows,
		len(frame), float64(len(frame))/rows,
		float64(indepTotal)/float64(len(frame)),
		float64(rawBytes)/float64(len(frame)))

	b.Run("Analyze256", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, e := AnalyzeVCC2MST(cols, &esc); e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("Encode100k", func(b *testing.B) {
		dst := make([]byte, 0, len(frame)+64)
		b.ReportAllocs()
		b.SetBytes(int64(rawBytes))
		b.ResetTimer()
		for range b.N {
			var e error
			dst, _, e = EncodeVCC2Into(dst[:0], cols, &plan, &esc)
			if e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("DecodeInt_receiptdate", func(b *testing.B) {
		var dsc VCC2DecodeScratch
		out := make([]int64, 0, rows)
		b.ReportAllocs()
		b.SetBytes(rows * 8)
		b.ResetTimer()
		for range b.N {
			var e error
			out, e = view.DecodeInt64ColumnInto(2, out[:0], &dsc)
			if e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("DecodeInt_tax_rational", func(b *testing.B) {
		var dsc VCC2DecodeScratch
		out := make([]int64, 0, rows)
		b.ReportAllocs()
		b.SetBytes(rows * 8)
		b.ResetTimer()
		for range b.N {
			var e error
			out, e = view.DecodeInt64ColumnInto(8, out[:0], &dsc)
			if e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("DecodeStrCodes_tz_chain", func(b *testing.B) {
		var dsc VCC2DecodeScratch
		out := make([]uint16, 0, rows)
		b.ReportAllocs()
		b.SetBytes(rows * 2)
		b.ResetTimer()
		for range b.N {
			var e error
			out, e = view.DecodeStringCodesInto(6, out[:0], &dsc)
			if e != nil {
				b.Fatal(e)
			}
		}
	})
}

func TestVCC2ExtendedEncodingsAndFailClosed(t *testing.T) {
	const rows = 4096
	// Monotonic delta timestamps, skewed discrete ints, wide >256-card dict strings,
	// canonical IPv4 dotted quads, UUID hex strings with dashes, and raw repetitive strings.
	ts := make([]int64, rows)
	status := make([]int64, rows)
	wide := make([][]byte, rows)
	ips := make([][]byte, rows)
	badIP := make([][]byte, rows)
	uuids := make([][]byte, rows)
	rawRep := make([][]byte, rows)
	statuses := []int64{200, 200, 200, 200, 200, 201, 404, 503}
	for i := range rows {
		ts[i] = 1_750_000_000_000 + int64(i)*10 + int64(i%3)
		status[i] = statuses[i%len(statuses)]
		wide[i] = fmt.Appendf(nil, "/api/v1/resource/%03d", i%320)
		ips[i] = fmt.Appendf(nil, "10.%d.%d.%d", i%4, (i/4)%32, (i*7)%255)
		badIP[i] = fmt.Appendf(nil, "10.0%d.%d.%d", i%4, (i/4)%32, (i*7)%255)
		uuids[i] = fmt.Appendf(nil, "%08x-%04x-%04x-%04x-%012x", uint32(i)*2654435761, i%65536, (i*3)%65536, (i*7)%65536, uint64(i)*0x9e3779b9)
		rawRep[i] = fmt.Appendf(nil, "log_prefix_constant_key=%06d;ok=true", i)
	}
	cols := []VCC2ColumnInput{
		{Kind: VCC2Int64, Ints: ts},
		{Kind: VCC2Int64, Ints: status},
		{Kind: VCC2String, Strings: wide},
		{Kind: VCC2String, Strings: ips},
		{Kind: VCC2String, Strings: badIP},
		{Kind: VCC2String, Strings: uuids},
		{Kind: VCC2String, Strings: rawRep},
	}
	var esc VCC2EncodeScratch
	frame, _, err := EncodeVCC2Into(nil, cols, nil, &esc)
	if err != nil {
		t.Fatalf("EncodeVCC2Into: %v", err)
	}
	var v VCC2View
	if err := OpenVCC2ViewInto(frame, &v); err != nil {
		t.Fatalf("OpenVCC2ViewInto: %v", err)
	}
	if v.Encoding(3) != VCCEncStrDotQuad {
		t.Fatalf("expected DotQuad for canonical IPv4 col, got enc=%d", v.Encoding(3))
	}
	if v.Encoding(4) == VCCEncStrDotQuad {
		t.Fatalf("leading-zero IPv4 must NOT use DotQuad")
	}
	if v.Encoding(5) != VCCEncStrHexPack {
		t.Fatalf("expected HexPack for UUID col, got enc=%d", v.Encoding(5))
	}

	var dsc VCC2DecodeScratch
	var iBuf []int64
	var bBuf [][]byte
	var ar []byte
	for ci, col := range cols {
		if col.Kind == VCC2Int64 {
			iBuf, err = v.DecodeInt64ColumnInto(ci, iBuf[:0], &dsc)
			if err != nil {
				t.Fatalf("col %d int decode: %v", ci, err)
			}
			for r, want := range col.Ints {
				if iBuf[r] != want {
					t.Fatalf("col %d row %d got %d want %d", ci, r, iBuf[r], want)
				}
			}
		} else {
			bBuf, ar, err = v.DecodeStringColumnInto(ci, bBuf[:0], ar[:0], &dsc)
			if err != nil {
				t.Fatalf("col %d str decode: %v", ci, err)
			}
			for r, want := range col.Strings {
				if !bytes.Equal(bBuf[r], want) {
					t.Fatalf("col %d row %d got %q want %q", ci, r, bBuf[r], want)
				}
			}
			// Warm zero-alloc gate on bulk string decode.
			if a := testing.AllocsPerRun(20, func() {
				var e error
				bBuf, ar, e = v.DecodeStringColumnInto(ci, bBuf[:0], ar[:0], &dsc)
				if e != nil || len(bBuf) != rows {
					panic(e)
				}
			}); a != 0 {
				t.Fatalf("col %d (enc=%d) warm DecodeStringColumnInto allocated %.2f allocs/run, want 0", ci, v.Encoding(ci), a)
			}
		}
	}
	// Warm zero-alloc gates on int extended encodings.
	for ci := 0; ci < 2; ci++ {
		iBuf, err = v.DecodeInt64ColumnInto(ci, iBuf[:0], &dsc)
		if err != nil {
			t.Fatal(err)
		}
		if a := testing.AllocsPerRun(20, func() {
			var e error
			iBuf, e = v.DecodeInt64ColumnInto(ci, iBuf[:0], &dsc)
			if e != nil || len(iBuf) != rows {
				panic(e)
			}
		}); a != 0 {
			t.Fatalf("col %d (enc=%d) warm DecodeInt64ColumnInto allocated %.2f allocs/run, want 0", ci, v.Encoding(ci), a)
		}
	}

	// Verify point lookup on DotQuad, HexPack, and leading-zero RawRANS.
	var pBuf []byte
	for _, ci := range []int{3, 4, 5, 6} {
		for _, r := range []int{0, 17, 1023, rows - 1} {
			var ok bool
			pBuf, ok = v.DecodeStringAtWithScratchInto(ci, r, pBuf[:0], &dsc)
			if !ok || !bytes.Equal(pBuf, cols[ci].Strings[r]) {
				t.Fatalf("point read col=%d row=%d got %q ok=%v want %q", ci, r, pBuf, ok, cols[ci].Strings[r])
			}
		}
	}

	// Zip-bomb / tampered VRA1 origLen inside VCC2 directory must fail closed.
	mut := bytes.Clone(frame)
	// Locate col 0's payload offset in dir entry 0.
	off0 := int(binary.LittleEndian.Uint32(mut[vcc2HeaderLen+4 : vcc2HeaderLen+8]))
	pStart := vcc2HeaderLen + off0
	// Scan for VRA1 magic inside col 0 payload and corrupt its origLen field.
	if idx := bytes.Index(mut[pStart:pStart+64], []byte("VRA1")); idx >= 0 {
		binary.LittleEndian.PutUint32(mut[pStart+idx+6:pStart+idx+10], rows*99)
		binary.LittleEndian.PutUint32(mut[len(mut)-vcc2TrailerLen:], PageChecksum(mut[:len(mut)-vcc2TrailerLen]))
		var bad VCC2View
		if err := OpenVCC2ViewInto(mut, &bad); err == nil {
			t.Fatal("expected fail-closed error for tampered VRA1 origLen")
		}
	}
}
