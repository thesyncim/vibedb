package columnbatch

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

func TestSWARHelpersExactBorrowFree(t *testing.T) {
	// Classic borrow hazard for (x - lo) & ^x & hi: byte 0 = 0x00, byte 1 = 0x01.
	w := uint64(0x0202020202020100)
	if got := swarEq8(w, 0); got != 0x0000000000000080 {
		t.Fatalf("swarEq8(0x0202020202020100, 0) = %#x, want 0x80 (borrow hazard!)", got)
	}
	if got := swarEq8(uint64(0x0001000100010001), 0); got != 0x8000800080008000 {
		t.Fatalf("swarEq8 alternating 0/1 = %#x, want 0x8000800080008000", got)
	}

	// Exhaustive 256x256 check for swarEq8 and swarLt8 across all byte lanes.
	for a := 0; a < 256; a++ {
		aw := uint64(a) * swarLo8
		for b := 0; b < 256; b++ {
			bw := uint64(b) * swarLo8
			bLo := bw & swarMid8
			eq := swarEq8(aw, bw)
			wantEq := uint64(0)
			if a == b {
				wantEq = swarHi8
			}
			if eq != wantEq {
				t.Fatalf("swarEq8(%d,%d) = %#x want %#x", a, b, eq, wantEq)
			}
			lt := swarLt8(aw, bw, bLo)
			wantLt := uint64(0)
			if a < b {
				wantLt = swarHi8
			}
			if lt != wantLt {
				t.Fatalf("swarLt8(%d,%d) = %#x want %#x", a, b, lt, wantLt)
			}
		}
	}

	// Exhaustive 16x16 check for swarEq4 and swarLt4.
	for a := 0; a < 16; a++ {
		aw := uint64(a) * swarLo4
		for b := 0; b < 16; b++ {
			bw := uint64(b) * swarLo4
			bLo := bw & swarMid4
			eq := swarEq4(aw, bw)
			wantEq := uint64(0)
			if a == b {
				wantEq = swarHi4
			}
			if eq != wantEq {
				t.Fatalf("swarEq4(%d,%d) = %#x want %#x", a, b, eq, wantEq)
			}
			lt := swarLt4(aw, bw, bLo)
			wantLt := uint64(0)
			if a < b {
				wantLt = swarHi4
			}
			if lt != wantLt {
				t.Fatalf("swarLt4(%d,%d) = %#x want %#x", a, b, lt, wantLt)
			}
		}
	}
}

func TestSWARDictAndDeltaFORAllWidths(t *testing.T) {
	rng := rand.New(rand.NewSource(909))
	// Test bw in {1, 2, 4, 8} across both exact power-of-two and partial dicts,
	// with and without NULLs, and non-multiple-of-64 row counts.
	cases := []struct {
		distinct int
		rows     int
		withNull bool
	}{
		{2, 259, false},
		{2, 259, true},
		{3, 261, false},
		{4, 263, true},
		{12, 519, false},
		{16, 523, true},
		{137, 1031, false},
		{256, 1033, true},
	}

	var sc CompressedOpScratch
	var got []uint32
	for _, tc := range cases {
		var wb WideBatch
		wb.ResetSchema(
			ColSpec{Name: "s", Type: TypeBytes},
			ColSpec{Name: "x", Type: TypeInt64},
		)
		dictStrs := make([]string, tc.distinct)
		for d := 0; d < tc.distinct; d++ {
			dictStrs[d] = fmt.Sprintf("val-%04d", d)
		}
		vals := make([]int, tc.rows)
		nulls := make([]bool, tc.rows)
		for i := 0; i < tc.rows; i++ {
			if tc.withNull && rng.Intn(13) == 0 {
				nulls[i] = true
				wb.Cols[0].AppendWideNull()
				wb.Cols[1].AppendWideNull()
			} else {
				v := rng.Intn(tc.distinct)
				vals[i] = v
				wb.Cols[0].AppendWideString(dictStrs[v])
				wb.Cols[1].AppendWideInt64(1000 + int64(v))
			}
		}
		wb.Rows = tc.rows

		stripe, err := EncodeWideStripe(nil, &wb)
		if err != nil {
			t.Fatalf("case %+v EncodeWideStripe: %v", tc, err)
		}

		// Test Eq and Range on TypeBytes (EncDict) and TypeInt64 (EncDeltaFOR FOR).
		target := tc.distinct / 2
		var wantEq []uint32
		lo, hi := tc.distinct/4, (tc.distinct*3)/4
		var wantRange []uint32
		for i := 0; i < tc.rows; i++ {
			if nulls[i] {
				continue
			}
			if vals[i] == target {
				wantEq = append(wantEq, uint32(i))
			}
			if vals[i] >= lo && vals[i] <= hi {
				wantRange = append(wantRange, uint32(i))
			}
		}

		got, ok, err := FilterEncodedDictEq(stripe, 0, []byte(dictStrs[target]), got, &sc)
		if err != nil || !ok || !slices.Equal(got, wantEq) {
			t.Fatalf("case %+v DictEq mismatch: ok=%v err=%v got=%d want=%d", tc, ok, err, len(got), len(wantEq))
		}
		got, ok, err = FilterEncodedDictRange(stripe, 0, []byte(dictStrs[lo]), []byte(dictStrs[hi]), true, true, got, &sc)
		if err != nil || !ok || !slices.Equal(got, wantRange) {
			t.Fatalf("case %+v DictRange mismatch: ok=%v err=%v got=%d want=%d", tc, ok, err, len(got), len(wantRange))
		}
		got, ok, err = FilterEncodedInt64Range(stripe, 1, 1000+int64(lo), 1000+int64(hi), true, true, got, &sc)
		if err != nil || !ok || !slices.Equal(got, wantRange) {
			t.Fatalf("case %+v Int64FORRange mismatch: ok=%v err=%v got=%d want=%d", tc, ok, err, len(got), len(wantRange))
		}
		got, ok, err = FilterEncodedInt64Range(stripe, 1, 1000+int64(target), 1000+int64(target), true, true, got, &sc)
		if err != nil || !ok || !slices.Equal(got, wantEq) {
			t.Fatalf("case %+v Int64FOREq mismatch: ok=%v err=%v got=%d want=%d", tc, ok, err, len(got), len(wantEq))
		}

		if allocs := testing.AllocsPerRun(20, func() {
			got, _, err = FilterEncodedDictEq(stripe, 0, []byte(dictStrs[target]), got, &sc)
			if err != nil {
				t.Fatal(err)
			}
		}); allocs != 0 {
			t.Fatalf("case %+v DictEq allocs=%.2f want 0", tc, allocs)
		}
	}

	// Verify OOB code detection in SWAR path fails closed.
	var p []byte
	p = binary.LittleEndian.AppendUint32(p, 12) // dictCount=12 -> bw=4, partial (<16)
	p = binary.LittleEndian.AppendUint32(p, 12)
	for d := 0; d < 12; d++ {
		p = binary.LittleEndian.AppendUint64(p, CanonicalHash64([]byte{byte('a' + d)}))
	}
	for d := 0; d < 12; d++ {
		p = binary.LittleEndian.AppendUint32(p, 1)
	}
	for d := 0; d < 12; d++ {
		p = append(p, byte('a'+d))
	}
	p = append(p, 4) // bw=4
	packed := make([]byte, packedByteLen(32, 4))
	packed[5] = 0xF0 // code 15 >= 12!
	p = append(p, packed...)
	badStripe := craftSingleColStripe(t, TypeBytes, 32, EncDict, p)
	if _, _, err := FilterEncodedDictEq(badStripe, 0, []byte("b"), got, &sc); err != ErrCorruptStream {
		t.Fatalf("expected ErrCorruptStream on SWAR OOB code, got %v", err)
	}
}

func TestFSSTBloomSoundnessUnicodeAndEscapes(t *testing.T) {
	// Include pure ASCII, non-ASCII UTF-8 ("café"), Kelvin sign U+212A ('K'),
	// long s U+017F ('ſ'), literal '%', '_', '\', and rare needles.
	var wb WideBatch
	wb.ResetSchema(ColSpec{Name: "msg", Type: TypeBytes})
	const rows = 2048
	raw := make([]string, rows)
	for i := 0; i < rows; i++ {
		switch i {
		case 100:
			raw[i] = "ALERT temp=100K unit=kelvin status=503" // U+212A Kelvin sign folds to 'K'/'k'
		case 200:
			raw[i] = "WARN mode=ſafe service=auth status=429" // U+017F long s folds to 'S'/'s'
		case 300:
			raw[i] = "INFO discount=50%_off path=C:\\tmp\\log status=200"
		case 400:
			raw[i] = "INFO user=café region=eu-west status=200"
		case 1500:
			raw[i] = "ERROR code=FATAL_OOM service=billing status=500"
		default:
			raw[i] = fmt.Sprintf("INFO req=%06d svc=gateway path=/api/v1/items/%d status=200 ok=true", i, i*3)
		}
		wb.Cols[0].AppendWideString(raw[i])
	}
	wb.Rows = rows

	var enc StripeEncoder
	fsstBytes, ok := enc.tryEncodeFSST(&wb.Cols[0], rows, math.MaxInt)
	if !ok {
		t.Fatal("tryEncodeFSST failed")
	}
	stripe := buildBenchStripe(TypeBytes, rows, EncFSST, fsstBytes)

	var sc CompressedOpScratch
	var got []uint32

	// 1. Verify bloom skips almost all mini-blocks on rare ASCII needle with exact parity & 0 allocs.
	got, ok, err := MatchEncodedTextLike(stripe, 0, "%FATAL_OOM%", false, got, &sc)
	if err != nil || !ok || !slices.Equal(got, []uint32{1500}) {
		t.Fatalf("FSST bloom rare needle: got=%v ok=%v err=%v", got, ok, err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		got, _, err = MatchEncodedTextLike(stripe, 0, "%FATAL_OOM%", false, got, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("FSST bloom warm allocs=%.2f want 0", allocs)
	}

	// 2. Case-insensitive LIKE with U+212A Kelvin sign & U+017F long s MUST NEVER produce false negatives
	// (must fail safe handled=false when fold-to-ASCII mini-blocks are encountered).
	if _, ok, err := MatchEncodedTextLike(stripe, 0, "%kelvin%", true, got, &sc); err != nil || ok {
		t.Fatalf("expected handled=false for ILIKE touching U+212A/U+017F mini-block, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := MatchEncodedTextLike(stripe, 0, "%100K%", true, got, &sc); err != nil || ok {
		t.Fatalf("expected handled=false for ILIKE '%%100K%%' touching U+212A, got ok=%v err=%v", ok, err)
	}
	if _, ok, err := MatchEncodedTextLike(stripe, 0, "%SAFE%", true, got, &sc); err != nil || ok {
		t.Fatalf("expected handled=false for ILIKE '%%SAFE%%' touching U+017F, got ok=%v err=%v", ok, err)
	}

	// 3. Escaped LIKE literals: \%, \_, \\.
	escapedTests := []struct {
		pat  string
		want []uint32
	}{
		{`%50\%\_off%`, []uint32{300}},
		{`%C:\\tmp\\log%`, []uint32{300}},
		{`%50%\_off%`, []uint32{300}},
		{`%50\_off%`, nil}, // literal '%' missing before '_'
		{`%café%`, []uint32{400}},
		{`%status=503%`, []uint32{100}},
		{`%status=429%`, []uint32{200}},
	}
	for _, tc := range escapedTests {
		got, ok, err = MatchEncodedTextLike(stripe, 0, tc.pat, false, got, &sc)
		if err != nil || !ok || !slices.Equal(got, tc.want) {
			t.Fatalf("pattern %q: got=%v want=%v ok=%v err=%v", tc.pat, got, tc.want, ok, err)
		}
	}

	// 4. Randomized zero-false-negative property test over pure ASCII mini-blocks + fold runes.
	rng := rand.New(rand.NewSource(1234))
	var b2 WideBatch
	b2.ResetSchema(ColSpec{Name: "t", Type: TypeBytes})
	const n2 = 512
	lines := make([]string, n2)
	alphabet := "abcdefgABCDEFG0123456789_-=/ "
	for i := 0; i < n2; i++ {
		var sb strings.Builder
		l := 20 + rng.Intn(40)
		for j := 0; j < l; j++ {
			sb.WriteByte(alphabet[rng.Intn(len(alphabet))])
		}
		lines[i] = sb.String()
		b2.Cols[0].AppendWideString(lines[i])
	}
	b2.Rows = n2
	fb2, ok := enc.tryEncodeFSST(&b2.Cols[0], n2, math.MaxInt)
	if !ok {
		t.Fatal("tryEncodeFSST b2 failed")
	}
	s2 := buildBenchStripe(TypeBytes, n2, EncFSST, fb2)
	for trial := 0; trial < 50; trial++ {
		row := rng.Intn(n2)
		line := lines[row]
		start := rng.Intn(len(line) - 6)
		sub := line[start : start+3+rng.Intn(4)]
		escSub := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(sub)
		pat := "%" + escSub + "%"
		ci := trial%2 == 0
		got, ok, err = MatchEncodedTextLike(s2, 0, pat, ci, got, &sc)
		if err != nil || !ok {
			t.Fatalf("trial %d pat=%q ci=%v: ok=%v err=%v", trial, pat, ci, ok, err)
		}
		if !slices.Contains(got, uint32(row)) {
			t.Fatalf("FALSE NEGATIVE trial %d: row %d (%q) missing for pat=%q ci=%v", trial, row, line, pat, ci)
		}
		// Verify exact match parity (no false positives either).
		var want []uint32
		needleCmp := sub
		if ci {
			needleCmp = strings.ToLower(sub)
		}
		for r := 0; r < n2; r++ {
			hay := lines[r]
			if ci {
				hay = strings.ToLower(hay)
			}
			if strings.Contains(hay, needleCmp) {
				want = append(want, uint32(r))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("trial %d pat=%q ci=%v mismatch: got=%d want=%d", trial, pat, ci, len(got), len(want))
		}
	}
}

func TestConstAndRLEFastPathsAllOperators(t *testing.T) {
	const rows = 4096
	buildCol := func(kind string, vals []string, i64s []int64, f64s []float64) []byte {
		var wb WideBatch
		wb.ResetSchema(
			ColSpec{Name: "s", Type: TypeBytes},
			ColSpec{Name: "i", Type: TypeInt64},
			ColSpec{Name: "f", Type: TypeFloat64},
		)
		for i := 0; i < rows; i++ {
			if i%53 == 0 && kind != "nonull" {
				wb.Cols[0].AppendWideNull()
				wb.Cols[1].AppendWideNull()
				wb.Cols[2].AppendWideNull()
			} else {
				wb.Cols[0].AppendWideString(vals[i])
				wb.Cols[1].AppendWideInt64(i64s[i])
				wb.Cols[2].AppendWideFloat64(f64s[i])
			}
		}
		wb.Rows = rows
		stripe, err := EncodeWideStripe(nil, &wb)
		if err != nil {
			t.Fatal(err)
		}
		return stripe
	}

	// Build 3 shapes: Const, RLE (clustered runs), Dict (interleaved).
	cStr := make([]string, rows)
	cI64 := make([]int64, rows)
	cF64 := make([]float64, rows)
	rStr := make([]string, rows)
	rI64 := make([]int64, rows)
	rF64 := make([]float64, rows)
	dStr := make([]string, rows)
	dI64 := make([]int64, rows)
	dF64 := make([]float64, rows)
	services := []string{"alpha", "beta", "gamma", "delta"}
	for i := 0; i < rows; i++ {
		cStr[i], cI64[i], cF64[i] = "beta", 42, 3.5
		rStr[i], rI64[i], rF64[i] = services[(i/256)%4], int64(10*((i/256)%4)), float64((i/256)%4)*1.5
		dStr[i], dI64[i], dF64[i] = services[i%4], int64(10*(i%4)), float64(i%4)*1.5
	}

	stripes := map[string][]byte{
		"const": buildCol("nulls", cStr, cI64, cF64),
		"rle":   buildCol("nulls", rStr, rI64, rF64),
		"dict":  buildCol("nulls", dStr, dI64, dF64),
	}
	wantEnc := map[string]Encoding{"const": EncConst, "rle": EncRLE, "dict": EncDict}
	for name, s := range stripes {
		ci, err := locateStripeCol(s, 0)
		if err != nil || ci.enc != wantEnc[name] {
			t.Fatalf("stripe %s col0 enc = %v, want %v (err=%v)", name, ci.enc, wantEnc[name], err)
		}
	}

	var sc CompressedOpScratch
	var got []uint32

	// Verify FilterEncodedInt64Range, FilterEncodedFloat64Range, FilterEncodedDictEq/Range/Like,
	// MatchEncodedTextEq/Like, GroupByEncodedDict, and AggregateEncodedTimeBuckets on Const & RLE.
	for _, name := range []string{"const", "rle"} {
		s := stripes[name]
		var ok bool
		var err error
		got, ok, err = FilterEncodedInt64Range(s, 1, 10, 42, true, true, got, &sc)
		if err != nil || !ok {
			t.Fatalf("%s Int64Range: ok=%v err=%v", name, ok, err)
		}
		got, ok, err = FilterEncodedFloat64Range(s, 2, 1.5, 3.5, true, true, got, &sc)
		if err != nil || !ok {
			t.Fatalf("%s Float64Range: ok=%v err=%v", name, ok, err)
		}
		got, ok, err = FilterEncodedDictEq(s, 0, []byte("beta"), got, &sc)
		if err != nil || !ok {
			t.Fatalf("%s DictEq: ok=%v err=%v", name, ok, err)
		}
		got, ok, err = FilterEncodedDictRange(s, 0, []byte("beta"), []byte("gamma"), true, true, got, &sc)
		if err != nil || !ok {
			t.Fatalf("%s DictRange: ok=%v err=%v", name, ok, err)
		}
		got, ok, err = FilterEncodedDictLike(s, 0, "b%", true, got, &sc)
		if err != nil || !ok {
			t.Fatalf("%s DictLike: ok=%v err=%v", name, ok, err)
		}
		got, ok, err = MatchEncodedTextEq(s, 0, []byte("beta"), got, &sc)
		if err != nil || !ok {
			t.Fatalf("%s TextEq: ok=%v err=%v", name, ok, err)
		}
		got, ok, err = MatchEncodedTextLike(s, 0, "%et%", false, got, &sc)
		if err != nil || !ok {
			t.Fatalf("%s TextLike: ok=%v err=%v", name, ok, err)
		}
		var aggs []DictGroupAgg
		aggs, ok, err = GroupByEncodedDict(s, 0, -1, DictAggCount, aggs, &sc)
		if err != nil || !ok || len(aggs) == 0 {
			t.Fatalf("%s GroupByCount: ok=%v len=%d err=%v", name, ok, len(aggs), err)
		}
		var total uint64
		for _, a := range aggs {
			total += a.Count
		}
		wantNonNull := uint64(rows - ((rows-1)/53 + 1))
		if total != wantNonNull {
			t.Fatalf("%s GroupByCount total=%d want %d", name, total, wantNonNull)
		}
		var bkts []TimeBucketCount
		bkts, ok, err = AggregateEncodedTimeBuckets(s, 1, 20, bkts, &sc)
		if err != nil || !ok || len(bkts) == 0 {
			t.Fatalf("%s TimeBuckets: ok=%v len=%d err=%v", name, ok, len(bkts), err)
		}
	}

	// Verify ALL 9 join combinations: {const, rle, dict} x {const, rle, dict}.
	rawVals := map[string][]string{"const": cStr, "rle": rStr, "dict": dStr}
	var cm EncodedDictCodeMap
	pairs := make([]JoinPair, 0, 1024)
	for _, bName := range []string{"const", "rle", "dict"} {
		for _, pName := range []string{"const", "rle", "dict"} {
			ok, err := BuildEncodedDictCodeMap(stripes[bName], 0, stripes[pName], 0, &cm, &sc)
			if err != nil || !ok {
				t.Fatalf("BuildEncodedDictCodeMap(%s x %s): ok=%v err=%v", bName, pName, ok, err)
			}
			for _, mode := range []JoinMode{JoinSemi, JoinAnti} {
				pairs, ok, err = JoinEncodedDictStripes(stripes[bName], 0, stripes[pName], 0, mode, &cm, pairs, &sc)
				if err != nil || !ok {
					t.Fatalf("Join(%s x %s, mode=%d): ok=%v err=%v", bName, pName, mode, ok, err)
				}
				bSet := map[string]bool{}
				for i := 0; i < rows; i++ {
					if i%53 != 0 {
						bSet[rawVals[bName][i]] = true
					}
				}
				var want []JoinPair
				for pr := 0; pr < rows; pr++ {
					if pr%53 == 0 {
						continue
					}
					hit := bSet[rawVals[pName][pr]]
					if (mode == JoinSemi && hit) || (mode == JoinAnti && !hit) {
						want = append(want, JoinPair{ProbeRow: uint32(pr)})
					}
				}
				if !slices.Equal(pairs, want) {
					t.Fatalf("Join(%s x %s, mode=%d) mismatch: got=%d want=%d", bName, pName, mode, len(pairs), len(want))
				}
			}
		}
	}

	// Verify Inner join on smaller stripes across all 9 combinations.
	const sr = 32
	smallVals := map[string][]string{
		"const": make([]string, sr),
		"rle":   make([]string, sr),
		"dict":  make([]string, sr),
	}
	smallStripes := map[string][]byte{}
	for i := 0; i < sr; i++ {
		smallVals["const"][i] = "beta"
		smallVals["rle"][i] = services[(i/8)%4]
		smallVals["dict"][i] = services[i%4]
	}
	for name, vals := range smallVals {
		var b Batch
		b.ResetSchema(ColSpec{Name: "s", Type: TypeBytes})
		for i := 0; i < sr; i++ {
			b.Cols[0].AppendString(vals[i])
		}
		b.Rows = sr
		s, err := EncodeBatch(nil, &b)
		if err != nil {
			t.Fatal(err)
		}
		smallStripes[name] = s
	}
	for _, bName := range []string{"const", "rle", "dict"} {
		for _, pName := range []string{"const", "rle", "dict"} {
			ok, err := BuildEncodedDictCodeMap(smallStripes[bName], 0, smallStripes[pName], 0, &cm, &sc)
			if err != nil || !ok {
				t.Fatalf("small BuildEncodedDictCodeMap(%s x %s): ok=%v err=%v", bName, pName, ok, err)
			}
			pairs, ok, err = JoinEncodedDictStripes(smallStripes[bName], 0, smallStripes[pName], 0, JoinInner, &cm, pairs, &sc)
			if err != nil || !ok {
				t.Fatalf("small JoinInner(%s x %s): ok=%v err=%v", bName, pName, ok, err)
			}
			var want []JoinPair
			for pr := 0; pr < sr; pr++ {
				for br := 0; br < sr; br++ {
					if smallVals[bName][br] == smallVals[pName][pr] {
						want = append(want, JoinPair{BuildRow: uint32(br), ProbeRow: uint32(pr)})
					}
				}
			}
			if !slices.Equal(pairs, want) {
				t.Fatalf("small JoinInner(%s x %s) mismatch: got=%d want=%d", bName, pName, len(pairs), len(want))
			}
		}
	}
}

func TestUnifiedDictGenWraparoundNoPanic(t *testing.T) {
	var enc StripeEncoder
	enc.dictGen = math.MaxUint16
	b := GetBatch()
	defer PutBatch(b)
	b.ResetSchema(
		ColSpec{Name: "s", Type: TypeBytes},
		ColSpec{Name: "i", Type: TypeInt64},
		ColSpec{Name: "f", Type: TypeFloat64},
	)
	for i := 0; i < 64; i++ {
		b.Cols[0].AppendString(fmt.Sprintf("k-%d", i%4))
		b.Cols[1].AppendInt64(int64(i%4) * 1_000_000_000)
		b.Cols[2].AppendFloat64(float64(i%4) * 3.141592653589793)
	}
	b.Rows = 64
	dst := GetBatch()
	defer PutBatch(dst)
	for iter := 0; iter < 5; iter++ {
		raw, err := enc.EncodeBatch(nil, b)
		if err != nil {
			t.Fatalf("iter %d EncodeBatch: %v", iter, err)
		}
		if err := DecodeBatchInto(dst, raw); err != nil {
			t.Fatalf("iter %d DecodeBatchInto: %v", iter, err)
		}
		assertBatchesEqual(t, b, dst)
	}
}

func BenchmarkCodecTurbo(b *testing.B) {
	const rows = MaxWideStripeRows // 65536
	rng := rand.New(rand.NewSource(777))

	// 1. SWAR EncDict 8-bit & 4-bit & 1-bit filters (zero unpack!).
	for _, tc := range []struct {
		name     string
		distinct int
	}{
		{"SWAR_Dict_1bit_Eq", 2},
		{"SWAR_Dict_2bit_Eq", 4},
		{"SWAR_Dict_4bit_Eq", 16},
		{"SWAR_Dict_8bit_Eq", 256},
		{"SWAR_Dict_8bit_Range", 256},
	} {
		var wb WideBatch
		wb.ResetSchema(ColSpec{Name: "k", Type: TypeBytes})
		dict := make([]string, tc.distinct)
		for d := 0; d < tc.distinct; d++ {
			dict[d] = fmt.Sprintf("svc-%04d", d)
		}
		for i := 0; i < rows; i++ {
			wb.Cols[0].AppendWideString(dict[rng.Intn(tc.distinct)])
		}
		wb.Rows = rows
		stripe, _ := EncodeWideStripe(nil, &wb)
		var sc CompressedOpScratch
		dst := make([]uint32, 0, rows)
		rawBytes := int64(rows * 8)
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(rawBytes)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if strings.HasSuffix(tc.name, "_Range") {
					dst, _, _ = FilterEncodedDictRange(stripe, 0, []byte(dict[10]), []byte(dict[15]), true, true, dst, &sc)
				} else {
					dst, _, _ = FilterEncodedDictEq(stripe, 0, []byte(dict[tc.distinct/2]), dst, &sc)
				}
			}
		})
	}

	// 2. EncFSST inline 256-bit mini-block trigram bloom LIKE (65,536-row wide block).
	var fsstWB WideBatch
	fsstWB.ResetSchema(ColSpec{Name: "msg", Type: TypeBytes})
	for i := 0; i < rows; i++ {
		if i == 50000 {
			fsstWB.Cols[0].AppendWideString("ERROR service=billing err=ERR-TIMEOUT-991 path=/api/v1/charge status=504")
		} else {
			fsstWB.Cols[0].AppendWideString(fmt.Sprintf("INFO service=gateway req=%08d path=/api/v1/items/%d status=200 ok=true", i, 10000+i))
		}
	}
	fsstWB.Rows = rows
	var enc StripeEncoder
	fsstBytes, ok := enc.tryEncodeFSST(&fsstWB.Cols[0], rows, math.MaxInt)
	if !ok {
		b.Fatal("tryEncodeFSST failed")
	}
	fsstStripe := buildBenchStripe(TypeBytes, rows, EncFSST, fsstBytes)
	rawTextBytes := int64(len(fsstWB.Cols[0].Arena))
	var sc CompressedOpScratch
	dst := make([]uint32, 0, rows)
	b.Run("FSST_Bloom_LIKE_Rare", func(b *testing.B) {
		b.SetBytes(rawTextBytes)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dst, _, _ = MatchEncodedTextLike(fsstStripe, 0, "%ERR-TIMEOUT-991%", false, dst, &sc)
		}
	})
	b.Run("FSST_Bloom_ILIKE_Rare", func(b *testing.B) {
		b.SetBytes(rawTextBytes)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dst, _, _ = MatchEncodedTextLike(fsstStripe, 0, "%err-timeout-991%", true, dst, &sc)
		}
	})
	b.Run("FSST_Bloom_LIKE_Wildcard", func(b *testing.B) {
		b.SetBytes(rawTextBytes)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dst, _, _ = MatchEncodedTextLike(fsstStripe, 0, "%ERR_TIMEOUT_991%", false, dst, &sc)
		}
	})

	// 3. EncConst O(1) & EncRLE O(runs) filter / join / groupby.
	var constWB, rleWB WideBatch
	constWB.ResetSchema(ColSpec{Name: "svc", Type: TypeBytes}, ColSpec{Name: "ts", Type: TypeInt64})
	rleWB.ResetSchema(ColSpec{Name: "svc", Type: TypeBytes}, ColSpec{Name: "ts", Type: TypeInt64})
	svcs := []string{"auth", "billing", "gateway", "orders", "search"}
	for i := 0; i < rows; i++ {
		constWB.Cols[0].AppendWideString("gateway")
		constWB.Cols[1].AppendWideInt64(1_700_000_000)
		rleWB.Cols[0].AppendWideString(svcs[(i/2048)%len(svcs)])
		rleWB.Cols[1].AppendWideInt64(1_700_000_000 + int64(i/2048)*3600)
	}
	constWB.Rows = rows
	rleWB.Rows = rows
	constStripe, _ := EncodeWideStripe(nil, &constWB)
	rleStripe, _ := EncodeWideStripe(nil, &rleWB)
	rawBytes := int64(rows * 8)

	b.Run("Const_FilterDictEq_Miss", func(b *testing.B) {
		b.SetBytes(rawBytes)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dst, _, _ = FilterEncodedDictEq(constStripe, 0, []byte("orders"), dst, &sc)
		}
	})
	var aggs []DictGroupAgg
	b.Run("Const_GroupByCount", func(b *testing.B) {
		b.SetBytes(rawBytes)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			aggs, _, _ = GroupByEncodedDict(constStripe, 0, -1, DictAggCount, aggs, &sc)
		}
	})
	b.Run("RLE_FilterDictEq", func(b *testing.B) {
		b.SetBytes(rawBytes)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dst, _, _ = FilterEncodedDictEq(rleStripe, 0, []byte("orders"), dst, &sc)
		}
	})
	b.Run("RLE_GroupByCount", func(b *testing.B) {
		b.SetBytes(rawBytes)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			aggs, _, _ = GroupByEncodedDict(rleStripe, 0, -1, DictAggCount, aggs, &sc)
		}
	})
	var cm EncodedDictCodeMap
	pairs := make([]JoinPair, 0, rows)
	_, _ = BuildEncodedDictCodeMap(constStripe, 0, rleStripe, 0, &cm, &sc)
	b.Run("RLE_x_Const_SemiJoin", func(b *testing.B) {
		b.SetBytes(rawBytes)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			pairs, _, _ = JoinEncodedDictStripes(constStripe, 0, rleStripe, 0, JoinSemi, &cm, pairs, &sc)
		}
	})
	var bkts []TimeBucketCount
	b.Run("RLE_TimeBuckets", func(b *testing.B) {
		b.SetBytes(rawBytes)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			bkts, _, _ = AggregateEncodedTimeBuckets(rleStripe, 1, 3600, bkts, &sc)
		}
	})
}
