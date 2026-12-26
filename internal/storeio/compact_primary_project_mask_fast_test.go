package storeio

import (
	"encoding/binary"
	"testing"
)

func TestCompactStreamEncodedLenValidation(t *testing.T) {
	// Truncated header must fail closed.
	if _, ok := compactStreamEncodedLen(make([]byte, compactStreamHeader-1)); ok {
		t.Fatal("compactStreamEncodedLen accepted truncated header")
	}
	var hdr [compactStreamHeader + 10]byte
	binary.LittleEndian.PutUint16(hdr[2:], 2)  // 2 dict entries -> 4 dir bytes
	binary.LittleEndian.PutUint16(hdr[8:], 3)  // 3 dict bytes
	binary.LittleEndian.PutUint16(hdr[10:], 3) // 3 data bytes -> exact fit
	n, ok := compactStreamEncodedLen(hdr[:])
	if !ok || n != len(hdr) {
		t.Fatalf("compactStreamEncodedLen = (%d, %v), want (%d, true)", n, ok, len(hdr))
	}
	// Overflowing dataBytes must fail closed.
	binary.LittleEndian.PutUint16(hdr[10:], 4)
	if _, ok := compactStreamEncodedLen(hdr[:]); ok {
		t.Fatal("compactStreamEncodedLen accepted overflowing stream length")
	}
}

func TestCompactPrimaryMultiShapePointAndMaskZeroAllocs(t *testing.T) {
	// Build a multi-shape stripe with FOR ints, static nulls, strings, and
	// extra untouched columns, and prove both ProjectPointFields and
	// ExtractMaskColumnsSkipKeys run at 0.00 allocs/run warm.
	rows := 64
	keys := make([][]byte, rows)
	docs := make([][]byte, rows)
	for i := range rows {
		keys[i] = []byte("k-" + itoaPad4(i))
		if i%3 == 0 {
			docs[i] = []byte(`{"id":` + itoaSimple(i) + `,"deleted_at":null,"score":` + itoaSimple(1000+i*7) + `,"kind":"alpha","unused":"xxxxxxxxxxxx"}`)
		} else {
			docs[i] = []byte(`{"id":` + itoaSimple(i) + `,"deleted_at":null,"score":` + itoaSimple(1000+i*7) + `,"kind":"beta","extra":"yyyyyyyyyyyy","unused":"zzzzzzzzzzzz"}`)
		}
	}
	strKeys := make([]string, rows)
	strDocs := make([]string, rows)
	for i := range rows {
		strKeys[i] = string(keys[i])
		strDocs[i] = string(docs[i])
	}
	view := buildTestCompactStripe(t, strKeys, strDocs)
	projKeys := []string{"deleted_at", "score", "kind"}
	var ptVals [3]CompactPointValue
	var ptScratch CompactPointScratch
	var maskScratch MaskProjectScratch
	var sel [4]uint64
	sel[0] = 0x5555555555555555

	// Warm both paths.
	for i := 0; i < 4; i++ {
		if _, _, ok := view.ProjectPointFields(i, "", projKeys, ptVals[:], &ptScratch); !ok {
			t.Fatalf("ProjectPointFields(%d) not supported", i)
		}
	}
	n, ok, err := view.ExtractMaskColumnsSkipKeys(sel, projKeys, nil, nil, false, true, &maskScratch)
	if err != nil || !ok || n != 32 {
		t.Fatalf("ExtractMaskColumnsSkipKeys = (%d, %v, %v), want (32, true, nil)", n, ok, err)
	}

	// Verify exact values for row 0 (deleted_at=null, score=1000, kind="alpha").
	if _, _, ok := view.ProjectPointFields(0, "", projKeys, ptVals[:], &ptScratch); !ok {
		t.Fatal("ProjectPointFields(0) failed")
	}
	if ptVals[0].Kind != CompactPointNull || ptVals[1].Kind != CompactPointInt64 || ptVals[1].IntVal != 1000 ||
		ptVals[2].Kind != CompactPointString || string(ptVals[2].Text) != "alpha" {
		t.Fatalf("ProjectPointFields(0) got %+v", ptVals)
	}

	ptAllocs := testing.AllocsPerRun(200, func() {
		if _, _, ok := view.ProjectPointFields(12, "", projKeys, ptVals[:], &ptScratch); !ok {
			t.Fatal("ProjectPointFields(12) failed")
		}
	})
	if ptAllocs != 0 {
		t.Fatalf("ProjectPointFields warm allocs = %.2f, want 0.00", ptAllocs)
	}

	maskAllocs := testing.AllocsPerRun(200, func() {
		if _, ok, err := view.ExtractMaskColumnsSkipKeys(sel, projKeys, nil, nil, false, true, &maskScratch); err != nil || !ok {
			t.Fatalf("ExtractMaskColumnsSkipKeys failed: ok=%v err=%v", ok, err)
		}
	})
	if maskAllocs != 0 {
		t.Fatalf("ExtractMaskColumnsSkipKeys warm allocs = %.2f, want 0.00", maskAllocs)
	}
}

func TestExtractMaskColumnsSkipKeysBucketBounds(t *testing.T) {
	rows := 32
	keys := make([]string, rows)
	docs := make([]string, rows)
	for i := range rows {
		keys[i] = "k-" + itoaPad4(i)
		docs[i] = `{"id":` + itoaSimple(i) + `,"kind":"alpha"}`
	}
	view := buildTestCompactStripe(t, keys, docs)
	projKeys := []string{"id", "kind"}
	var sc MaskProjectScratch
	sel := [4]uint64{(1 << 32) - 1}

	// Fully inside [k-0000, k-9999) -> all 32 rows.
	n, ok, err := view.ExtractMaskColumnsSkipKeys(sel, projKeys, []byte("k-0000"), []byte("k-9999"), false, true, &sc)
	if err != nil || !ok || n != rows {
		t.Fatalf("inside bounds = (%d, %v, %v), want (%d, true, nil)", n, ok, err, rows)
	}
	// Fully above upper -> 0 rows.
	n, ok, err = view.ExtractMaskColumnsSkipKeys(sel, projKeys, nil, []byte("k-0000"), false, true, &sc)
	if err != nil || !ok || n != 0 {
		t.Fatalf("below lower = (%d, %v, %v), want (0, true, nil)", n, ok, err)
	}
	// Fully below lower (exclusive on max) -> 0 rows.
	n, ok, err = view.ExtractMaskColumnsSkipKeys(sel, projKeys, []byte("k-0031"), nil, true, true, &sc)
	if err != nil || !ok || n != 0 {
		t.Fatalf("above max excl = (%d, %v, %v), want (0, true, nil)", n, ok, err)
	}
	// Partial overlap (k-0010, k-0020) -> 9 rows (11..19).
	n, ok, err = view.ExtractMaskColumnsSkipKeys(sel, projKeys, []byte("k-0010"), []byte("k-0020"), true, true, &sc)
	if err != nil || !ok || n != 9 {
		t.Fatalf("partial bounds = (%d, %v, %v), want (9, true, nil)", n, ok, err)
	}
	if sc.Col(0, 0).IntVal != 11 || sc.Col(0, 8).IntVal != 19 {
		t.Fatalf("unexpected id range: first=%d last=%d", sc.Col(0, 0).IntVal, sc.Col(0, 8).IntVal)
	}
}

func itoaPad4(n int) string {
	var buf [4]byte
	for i := 3; i >= 0; i-- {
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[:])
}

func itoaSimple(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
