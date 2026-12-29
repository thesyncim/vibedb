package storeio

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func vccFlateLen(b []byte) int {
	var buf bytes.Buffer
	w, _ := flate.NewWriter(&buf, flate.BestSpeed)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Len()
}

func TestVCC1CrossDeltaParityAndSIMD(t *testing.T) {
	rng := rand.New(rand.NewPCG(17, 23))
	var sc VCC1Scratch

	cases := []struct {
		name   string
		colA   []int64
		colB   []int64
		validB []bool
	}{
		{"empty", nil, nil, nil},
		{"constant_offset", []int64{100, 200, 300, 400, 500, 600, 700, 800, 900},
			[]int64{160, 260, 360, 460, 560, 660, 760, 860, 960}, nil},
		{"correlated_with_outliers_and_nulls", func() []int64 {
			a := make([]int64, 4096)
			for i := range a {
				a[i] = 1_700_000_000 + int64(i)*3
			}
			return a
		}(), func() []int64 {
			b := make([]int64, 4096)
			for i := range b {
				d := int64(rng.IntN(3600))
				if i%400 == 0 {
					d = 86400 * 365 * 2 // 2-year outlier -> PFOR exception!
				}
				b[i] = 1_700_000_000 + int64(i)*3 + d
			}
			return b
		}(), func() []bool {
			ok := make([]bool, 4096)
			for i := range ok {
				ok[i] = i%29 != 0
			}
			return ok
		}()},
		{"wraparound_extreme", []int64{math.MinInt64, math.MaxInt64, 0, -5, 5, math.MinInt64 + 1, math.MaxInt64 - 1, 10, 20},
			[]int64{math.MinInt64 + 7, math.MinInt64 + 6, 7, 2, 12, math.MinInt64 + 8, math.MinInt64 + 5, 17, 27}, nil},
	}

	for _, tc := range cases {
		raw, err := BuildCrossDeltaInto(nil, tc.colA, tc.colB, tc.validB, 0, &sc)
		if err != nil {
			t.Fatalf("%s build: %v", tc.name, err)
		}
		var v CrossDeltaView
		if err := OpenVCD1Into(raw, &v); err != nil {
			t.Fatalf("%s open: %v", tc.name, err)
		}
		got, err := v.DecodeInto(nil, tc.colA, &sc)
		if err != nil {
			t.Fatalf("%s decode: %v", tc.name, err)
		}
		for i := range tc.colB {
			if len(tc.validB) > 0 && !tc.validB[i] {
				if !v.NullBM().Contains(uint32(i)) {
					t.Fatalf("%s row %d expected null", tc.name, i)
				}
				continue
			}
			if got[i] != tc.colB[i] {
				t.Fatalf("%s row %d: got %d want %d", tc.name, i, got[i], tc.colB[i])
			}
		}

		// Verify SIMD == scalar bit-for-bit on len >= 8.
		if len(tc.colA) >= 8 {
			dstConstS := make([]int64, len(tc.colA))
			dstConstV := make([]int64, len(tc.colA))
			vccAddConstScalar(dstConstS, tc.colA, 42)
			vccAddConstImpl(dstConstV, tc.colA, 42)
			if !slices.Equal(dstConstS, dstConstV) {
				t.Fatalf("%s vccAddConst mismatch", tc.name)
			}
			dstDeltaS := make([]int64, len(tc.colA))
			dstDeltaV := make([]int64, len(tc.colA))
			vccAddDeltaScalar(dstDeltaS, tc.colA, got, -19)
			vccAddDeltaImpl(dstDeltaV, tc.colA, got, -19)
			if !slices.Equal(dstDeltaS, dstDeltaV) {
				t.Fatalf("%s vccAddDelta mismatch", tc.name)
			}
		}
	}

	// Verify fail-closed ErrVCC1NoBenefit on uncorrelated random 64-bit values.
	randA := make([]int64, 512)
	randB := make([]int64, 512)
	for i := range randA {
		randA[i] = int64(rng.Uint64())
		randB[i] = int64(rng.Uint64())
	}
	if _, err := BuildCrossDeltaInto(nil, randA, randB, nil, 0, &sc); !errors.Is(err, ErrVCC1NoBenefit) {
		t.Fatalf("expected ErrVCC1NoBenefit, got %v", err)
	}

	// Fail-closed corruption checks.
	a := []int64{10, 20, 30, 40, 50, 60, 70, 80, 90}
	b := []int64{15, 25, 35, 45, 55, 65, 75, 85, 95}
	raw, err := BuildCrossDeltaInto(nil, a, b, nil, 0, &sc)
	if err != nil {
		t.Fatal(err)
	}
	for _, cut := range []int{0, 4, vcdHdrLen, len(raw) - 1} {
		var tmp CrossDeltaView
		if err := OpenVCD1Into(raw[:cut], &tmp); !errors.Is(err, ErrVCC1Corrupt) {
			t.Fatalf("vcd trunc %d: %v", cut, err)
		}
	}
	bad := append([]byte(nil), raw...)
	bad[len(bad)-1] ^= 1
	var tmp CrossDeltaView
	if err := OpenVCD1Into(bad, &tmp); !errors.Is(err, ErrVCC1Corrupt) {
		t.Fatalf("vcd bad crc: %v", err)
	}
}

func TestVCC1FuncDepParityAndExceptions(t *testing.T) {
	rng := rand.New(rand.NewPCG(31, 41))
	const rows = 4096
	countries := []string{"BR", "DE", "FR", "GB", "JP", "US"}
	currencies := []string{"BRL", "EUR", "EUR", "GBP", "JPY", "USD"}
	cVals := make([]string, rows)
	cValid := make([]bool, rows)
	curVals := make([][]byte, rows)
	curValid := make([]bool, rows)

	for i := range rows {
		if i%37 == 0 {
			// NULL country with occasional non-null currency (exception).
			if i%74 == 0 {
				curVals[i] = []byte("USD")
				curValid[i] = true
			}
			continue
		}
		idx := rng.IntN(len(countries))
		cVals[i] = countries[idx]
		cValid[i] = true
		cur := currencies[idx]
		if i%113 == 0 {
			// ~0.9% exception: e.g. US paying in EUR or NULL currency.
			if i%226 == 0 {
				curVals[i] = []byte("EUR")
				curValid[i] = true
			} else {
				curValid[i] = false
			}
			continue
		}
		curVals[i] = []byte(cur)
		curValid[i] = true
	}

	var dsc DictBSIScratch
	var vsc VCC1Scratch
	rawA, err := BuildDictBSIFromStringsInto(nil, cVals, cValid, 0, &dsc)
	if err != nil {
		t.Fatal(err)
	}
	var dictA DictBSIView
	if err := OpenVBD1Into(rawA, &dictA); err != nil {
		t.Fatal(err)
	}
	codesA := make([]uint32, rows)
	for i := range rows {
		if !cValid[i] {
			codesA[i] = VFDNullCode
			continue
		}
		id, _ := dictA.Lookup([]byte(cVals[i]))
		codesA[i] = uint32(id)
	}

	rawFD, err := BuildFuncDepInto(nil, codesA, dictA.Cardinality(), curVals, curValid, 5)
	if err != nil {
		t.Fatalf("BuildFuncDepInto: %v", err)
	}
	if got := string(rawFD[:4]); got != "VDF1" {
		t.Fatalf("functional dependency magic = %q, want VDF1", got)
	}
	var fd FuncDepView
	if err := OpenVFD1Into(rawFD, &fd); err != nil {
		t.Fatalf("OpenVFD1Into: %v", err)
	}
	if fd.ExceptionCount() == 0 {
		t.Fatal("expected exceptions > 0")
	}

	// Verify exact row-by-row DecodeCodesInto & LookupRowCode.
	gotCodes, err := fd.DecodeCodesInto(nil, codesA)
	if err != nil {
		t.Fatal(err)
	}
	for i := range rows {
		single := fd.LookupRowCode(uint32(i), codesA[i])
		if single != gotCodes[i] {
			t.Fatalf("LookupRowCode[%d] mismatch", i)
		}
		if !curValid[i] {
			if gotCodes[i] != VFDNullCode {
				t.Fatalf("row %d want NULL, got %d", i, gotCodes[i])
			}
			continue
		}
		if !bytes.Equal(fd.EntryB(int(gotCodes[i])), curVals[i]) {
			t.Fatalf("row %d: got %q want %q", i, fd.EntryB(int(gotCodes[i])), curVals[i])
		}
	}

	// Verify zero-decode WHERE currency = target directly via dictA!
	for _, target := range []string{"EUR", "USD", "JPY", "BRL", "GBP", "CHF"} {
		mRaw, err := fd.FilterEqViaDictAInto(nil, &dictA, []byte(target), nil, &vsc)
		if err != nil {
			t.Fatal(err)
		}
		var mv RoaringView
		if err := OpenVRP1Into(mRaw, &mv); err != nil {
			t.Fatal(err)
		}
		got := mv.AppendIDsInto(nil)
		var want []uint32
		for i := range rows {
			if curValid[i] && string(curVals[i]) == target {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("FilterEqViaDictA(%q): got %d want %d", target, len(got), len(want))
		}
	}

	// Verify >5% exceptions declines cleanly with ErrVCC1NoBenefit.
	noiseB := make([][]byte, rows)
	for i := range rows {
		noiseB[i] = []byte(countries[rng.IntN(len(countries))])
	}
	if _, err := BuildFuncDepInto(nil, codesA, dictA.Cardinality(), noiseB, nil, 5); !errors.Is(err, ErrVCC1NoBenefit) {
		t.Fatalf("expected ErrVCC1NoBenefit on random colB, got %v", err)
	}

	// Fail-closed corruption checks.
	for _, cut := range []int{0, 4, vfdHdrLen, len(rawFD) - 1} {
		var tmp FuncDepView
		if err := OpenVFD1Into(rawFD[:cut], &tmp); !errors.Is(err, ErrVCC1Corrupt) {
			t.Fatalf("VDF1 trunc %d: %v", cut, err)
		}
	}
	bad := append([]byte(nil), rawFD...)
	bad[len(bad)-1] ^= 0x80
	var tmp FuncDepView
	if err := OpenVFD1Into(bad, &tmp); !errors.Is(err, ErrVCC1Corrupt) {
		t.Fatalf("VDF1 bad crc: %v", err)
	}
	copy(bad[:4], tableDictFSSTColMagic)
	end := len(bad) - vfdCRCLen
	binary.LittleEndian.PutUint32(bad[end:], PageChecksum(bad[:end]))
	if err := OpenVFD1Into(bad, &tmp); !errors.Is(err, ErrVCC1Corrupt) {
		t.Fatalf("functional dependency with FSST magic: %v", err)
	}
}

func TestBuildFuncDepEdgeCases(t *testing.T) {
	// 1. All NULL colB (cardB == 0) with valid and NULL colA.
	codesA := []uint32{0, 1, VFDNullCode, 0}
	valsB := [][]byte{nil, nil, nil, nil}
	validB := []bool{false, false, false, false}
	raw, err := BuildFuncDepInto(nil, codesA, 2, valsB, validB, 5)
	if err != nil {
		t.Fatalf("all-null BuildFuncDepInto: %v", err)
	}
	var fd FuncDepView
	if err := OpenVFD1Into(raw, &fd); err != nil {
		t.Fatalf("all-null OpenVFD1Into: %v", err)
	}
	if fd.CardB() != 0 || fd.ExceptionCount() != 0 {
		t.Fatalf("all-null got cardB=%d exc=%d", fd.CardB(), fd.ExceptionCount())
	}

	// 2. Single unique non-null value (cardB == 1), pure FD fast path.
	raw, err = BuildFuncDepInto(nil, []uint32{0, 1, 2, 0}, 4, [][]byte{[]byte("USD"), []byte("USD"), []byte("USD"), []byte("USD")}, nil, 5)
	if err != nil {
		t.Fatalf("single-val BuildFuncDepInto: %v", err)
	}
	if err := OpenVFD1Into(raw, &fd); err != nil {
		t.Fatalf("single-val OpenVFD1Into: %v", err)
	}
	if fd.CardB() != 1 || fd.MappedCode(3) != VFDNullCode || fd.MappedCode(0) != 0 || fd.ExceptionCount() != 0 {
		t.Fatalf("single-val unexpected: cardB=%d m0=%d m3=%d exc=%d", fd.CardB(), fd.MappedCode(0), fd.MappedCode(3), fd.ExceptionCount())
	}

	// 3. Conflict tie-breaking: smallest sorted dictB code wins, and HT growth (>64 unique).
	const uniqueCount = 80
	cA := make([]uint32, 0, uniqueCount*2)
	vB := make([][]byte, 0, uniqueCount*2)
	for i := range uniqueCount {
		s := []byte(fmt.Sprintf("val-%03d", i))
		cA = append(cA, uint32(i), uint32(i))
		vB = append(vB, s, s)
	}
	// Introduce exact 1-vs-1 tie on ca=0 between "val-000" (code 0) and "val-079" (code 79).
	vB[1] = []byte("val-079")
	raw, err = BuildFuncDepInto(nil, cA, uniqueCount, vB, nil, 5)
	if err != nil {
		t.Fatalf("ht-grow tie BuildFuncDepInto: %v", err)
	}
	if err := OpenVFD1Into(raw, &fd); err != nil {
		t.Fatalf("ht-grow tie OpenVFD1Into: %v", err)
	}
	if fd.CardB() != uniqueCount {
		t.Fatalf("ht-grow cardB=%d want %d", fd.CardB(), uniqueCount)
	}
	if fd.MappedCode(0) != 0 {
		t.Fatalf("tie-break mapped code=%d want 0", fd.MappedCode(0))
	}
	if fd.ExceptionCount() != 1 {
		t.Fatalf("tie-break exc=%d want 1", fd.ExceptionCount())
	}
}

func TestVCC1ZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 12))
	const rows = 4096
	colA := make([]int64, rows)
	colB := make([]int64, rows)
	for i := range rows {
		colA[i] = 1_700_000_000 + int64(i)
		colB[i] = colA[i] + int64(rng.IntN(1024))
	}
	countries := []string{"BR", "DE", "FR", "GB", "JP", "US"}
	currencies := []string{"BRL", "EUR", "EUR", "GBP", "JPY", "USD"}
	cVals := make([]string, rows)
	curVals := make([][]byte, rows)
	for i := range rows {
		k := rng.IntN(len(countries))
		cVals[i] = countries[k]
		if i%250 == 0 {
			curVals[i] = []byte("CHF")
		} else {
			curVals[i] = []byte(currencies[k])
		}
	}

	var dsc DictBSIScratch
	var vsc VCC1Scratch
	rawD, _ := BuildCrossDeltaInto(nil, colA, colB, nil, 0, &vsc)
	var dv CrossDeltaView
	_ = OpenVCD1Into(rawD, &dv)

	rawA, _ := BuildDictBSIFromStringsInto(nil, cVals, nil, 0, &dsc)
	var dictA DictBSIView
	_ = OpenVBD1Into(rawA, &dictA)
	codesA := make([]uint32, rows)
	for i := range rows {
		id, _ := dictA.Lookup([]byte(cVals[i]))
		codesA[i] = uint32(id)
	}
	rawFD, _ := BuildFuncDepInto(nil, codesA, dictA.Cardinality(), curVals, nil, 5)
	var fd FuncDepView
	_ = OpenVFD1Into(rawFD, &fd)

	dstI := make([]int64, rows)
	dstC := make([]uint32, rows)
	dstR := make([]byte, 0, 8192)
	target := []byte("EUR")

	// Warm all scratch.
	dstI, _ = dv.DecodeInto(dstI[:0], colA, &vsc)
	dstC, _ = fd.DecodeCodesInto(dstC[:0], codesA)
	dstR, _ = fd.FilterEqViaDictAInto(dstR[:0], &dictA, target, nil, &vsc)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"OpenVCD1Into", func() { _ = OpenVCD1Into(rawD, &dv) }},
		{"VCD1_DecodeInto", func() { dstI, _ = dv.DecodeInto(dstI[:0], colA, &vsc) }},
		{"OpenVFD1Into", func() { _ = OpenVFD1Into(rawFD, &fd) }},
		{"VFD1_DecodeCodesInto", func() { dstC, _ = fd.DecodeCodesInto(dstC[:0], codesA) }},
		{"VFD1_FilterEqViaDictA", func() { dstR, _ = fd.FilterEqViaDictAInto(dstR[:0], &dictA, target, nil, &vsc) }},
	} {
		if a := testing.AllocsPerRun(50, tc.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", tc.name, a)
		}
	}
}

func FuzzVCC1Correlation(f *testing.F) {
	f.Add([]byte("VDF1"), uint8(0))
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, uint8(0x55))
	f.Add([]byte{0, 255, 128, 127, 0, 0, 1, 2}, uint8(0xff))
	f.Fuzz(func(t *testing.T, data []byte, mask uint8) {
		// 1. Fail-closed on arbitrary corrupt bytes.
		var tmpD CrossDeltaView
		_ = OpenVCD1Into(data, &tmpD)
		var tmpF FuncDepView
		_ = OpenVFD1Into(data, &tmpF)

		// 2. Round-trip VCD1 + SIMD==scalar check.
		n := min(len(data), 64)
		if n < 2 {
			return
		}
		colA := make([]int64, n)
		colB := make([]int64, n)
		for i := range n {
			colA[i] = int64(i) * 100
			colB[i] = colA[i] + int64(int8(data[i]))
		}
		var sc VCC1Scratch
		raw, err := BuildCrossDeltaInto(nil, colA, colB, nil, n*16, &sc)
		if err != nil {
			if errors.Is(err, ErrVCC1NoBenefit) {
				return
			}
			t.Fatalf("build: %v", err)
		}
		var dv CrossDeltaView
		if err := OpenVCD1Into(raw, &dv); err != nil {
			t.Fatalf("open: %v", err)
		}
		got, err := dv.DecodeInto(nil, colA, &sc)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if !slices.Equal(got, colB) {
			t.Fatalf("vcd1 mismatch: got %v want %v", got, colB)
		}
		_ = mask
	})
}

func BenchmarkVCC1(b *testing.B) {
	const rows = 32768
	rng := rand.New(rand.NewPCG(77, 88))
	created := make([]int64, rows)
	updated := make([]int64, rows)
	rawBytes := make([]byte, rows*8)
	for i := range rows {
		created[i] = 1_700_000_000 + int64(i)*2
		d := int64(rng.IntN(1024))
		if i%500 == 0 {
			d = 86400 * 30 // occasional outlier
		}
		updated[i] = created[i] + d
		binary.LittleEndian.PutUint64(rawBytes[i*8:], uint64(updated[i]))
	}
	var sc VCC1Scratch
	rawD, err := BuildCrossDeltaInto(nil, created, updated, nil, 0, &sc)
	if err != nil {
		b.Fatal(err)
	}
	flateD := vccFlateLen(rawBytes)
	b.Logf("VCD1 updated_at|created_at (%d rows): VCD1=%d B (%.3f B/row) vs flate.BestSpeed=%d B (%.3f B/row) vs raw=%d B (8.000 B/row)",
		rows, len(rawD), float64(len(rawD))/rows, flateD, float64(flateD)/rows, rows*8)

	var dv CrossDeltaView
	_ = OpenVCD1Into(rawD, &dv)
	dstI := make([]int64, rows)
	dstI, _ = dv.DecodeInto(dstI[:0], created, &sc)

	b.Run("VCD1_Decode_32k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dstI, _ = dv.DecodeInto(dstI[:0], created, &sc)
		}
	})
	b.Run("VCD1_VAdd_Only_32k", func(b *testing.B) {
		tmp := make([]int64, rows)
		if bw := dv.BitWidth(); bw > 0 {
			mask := (uint64(1) << uint(bw)) - 1
			for i := range rows {
				tmp[i] = int64(vccReadTailBits(dv.packed, uint64(i)*uint64(bw), uint8(bw), mask))
			}
		}
		b.ReportAllocs()
		for b.Loop() {
			vccAddDeltaImpl(dstI, created, tmp, dv.MinDelta())
		}
	})
}
