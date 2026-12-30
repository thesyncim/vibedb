package storeio

import (
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
)

func buildFORRawStream(t *testing.T, base int64, width uint8, rows int, vals []int64) []byte {
	t.Helper()
	packedBytes := (rows*int(width) + 7) / 8
	data := make([]byte, 8+packedBytes)
	binary.LittleEndian.PutUint64(data[0:8], uint64(base))
	for i := range rows {
		off := uint64(vals[i] - base)
		if width > 0 {
			compactPutBits(data[8:], i*int(width), int(width), off)
		}
	}
	enc := compactStreamEncoding{
		kind:  compactStreamFOR,
		width: width,
		count: rows,
		data:  data,
	}
	raw, err := enc.appendBinary(nil)
	if err != nil {
		t.Fatalf("buildFORRawStream(w=%d): %v", width, err)
	}
	return raw
}

func TestRawStreamSelectedParityAndZeroAlloc(t *testing.T) {
	const rows = 257

	// 1. RawStreamFOR across widths (w=0 constant, narrow w=5, wide w=17).
	testedFOR := 0
	for _, tc := range []struct {
		name  string
		base  int64
		width uint8
		mask  int64
	}{
		{"for_w0_const", 42, 0, 1},
		{"for_w5", 1000, 5, 32},
		{"for_w17", 100000, 17, 1 << 17},
	} {
		wantAll := make([]int64, rows)
		for i := range rows {
			// Deterministic non-monotonic scatter inside [0, mask).
			off := int64((uint64(i)*2654435761 + 17) % uint64(tc.mask))
			wantAll[i] = tc.base + off
		}
		raw := buildFORRawStream(t, tc.base, tc.width, rows, wantAll)
		var rv RawStreamView
		if err := OpenRawColumnStreamInto(&rv, RawStreamFOR, 0, rows, raw); err != nil {
			t.Fatalf("%s open: %v", tc.name, err)
		}
		testedFOR++
		full, err := rv.DecodeInts(nil)
		if err != nil {
			t.Fatalf("%s DecodeInts: %v", tc.name, err)
		}
		if !slices.Equal(full, wantAll) {
			t.Fatalf("%s DecodeInts mismatch", tc.name)
		}
		idxs := []int{0, 1, 7, 63, 64, 128, 255, 256}
		got, handled, err := rv.DecodeSelectedIntsInto(nil, idxs)
		if err != nil || !handled {
			t.Fatalf("%s DecodeSelectedIntsInto: handled=%v err=%v", tc.name, handled, err)
		}
		for i, idx := range idxs {
			if got[i] != full[idx] {
				t.Fatalf("%s idx=%d got=%d want=%d", tc.name, idx, got[i], full[idx])
			}
		}
		if _, _, err := rv.DecodeSelectedIntsInto(got[:0], []int{rows}); err != ErrRawStreamInvalid {
			t.Fatalf("%s OOB err=%v want ErrRawStreamInvalid", tc.name, err)
		}
		if _, _, err := rv.DecodeSelectedIntsInto(got[:0], []int{-1}); err != ErrRawStreamInvalid {
			t.Fatalf("%s neg err=%v want ErrRawStreamInvalid", tc.name, err)
		}
		if a := testing.AllocsPerRun(100, func() {
			var e error
			var ok bool
			got, ok, e = rv.DecodeSelectedIntsInto(got[:0], idxs)
			if e != nil || !ok {
				t.Fatalf("%s warm: ok=%v err=%v", tc.name, ok, e)
			}
		}); a != 0 {
			t.Fatalf("%s warm allocs=%.2f want 0", tc.name, a)
		}
	}
	if testedFOR != 3 {
		t.Fatalf("testedFOR=%d want 3", testedFOR)
	}

	// 2. RawStreamRankAffine / affine RawStreamPrefixInt with positive, negative, and zero steps.
	testedAffine := 0
	for _, step := range []int64{3, -5, 0} {
		vals := make([][]byte, rows)
		ranks := make([]uint16, rows)
		for i := range rows {
			ranks[i] = uint16(i)
			vals[i] = []byte(fmt.Sprintf("%d", int64(10_000)+int64(i)*step))
		}
		var sc compactStreamScratch
		enc := sc.encodeShape(vals, ranks, rows)
		raw, err := enc.appendBinary(nil)
		if err != nil {
			t.Fatalf("affine step=%d appendBinary: %v", step, err)
		}
		cv, cerr := openCompactStream(raw)
		if cerr != nil {
			t.Fatalf("affine step=%d openCompactStream: %v", step, cerr)
		}
		rk, sk, ok := cv.classifyRaw()
		if !ok {
			continue
		}
		var rv RawStreamView
		if err := OpenRawColumnStreamInto(&rv, rk, sk, rows, raw); err != nil {
			t.Fatalf("affine step=%d open: %v", step, err)
		}
		if !rv.IsIntStream() {
			continue
		}
		full, err := rv.DecodeInts(nil)
		if err != nil {
			t.Fatalf("affine step=%d DecodeInts: %v", step, err)
		}
		idxs := []int{0, 15, 64, 199, 256}
		got, handled, err := rv.DecodeSelectedIntsInto(nil, idxs)
		if err != nil || !handled {
			t.Fatalf("affine step=%d handled=%v err=%v", step, handled, err)
		}
		for i, idx := range idxs {
			if got[i] != full[idx] {
				t.Fatalf("affine step=%d idx=%d got=%d want=%d", step, idx, got[i], full[idx])
			}
		}
		if _, _, err := rv.DecodeSelectedIntsInto(got[:0], []int{rows}); err != ErrRawStreamInvalid {
			t.Fatalf("affine step=%d OOB err=%v want ErrRawStreamInvalid", step, err)
		}
		if a := testing.AllocsPerRun(100, func() {
			var e error
			var ok bool
			got, ok, e = rv.DecodeSelectedIntsInto(got[:0], idxs)
			if e != nil || !ok {
				t.Fatalf("affine step=%d warm: ok=%v err=%v", step, ok, e)
			}
		}); a != 0 {
			t.Fatalf("affine step=%d warm allocs=%.2f want 0", step, a)
		}
		testedAffine++
	}
	if testedAffine == 0 {
		t.Fatal("expected at least one affine int stream test to run")
	}

	// 3. Sequential int stream (Delta/DeltaPack) returns handled=false, err=nil.
	deltaVals := make([][]byte, rows)
	cur := int64(500)
	for i := range rows {
		cur += int64(1 + (i*i)%19)
		deltaVals[i] = []byte(fmt.Sprintf("%d", cur))
	}
	var dsc compactStreamScratch
	denc := dsc.encode(deltaVals)
	draw, err := denc.appendBinary(nil)
	if err != nil {
		t.Fatalf("delta appendBinary: %v", err)
	}
	dcv, err := openCompactStream(draw)
	if err != nil {
		t.Fatalf("delta openCompactStream: %v", err)
	}
	drk, dsk, ok := dcv.classifyRaw()
	if ok && (drk == RawStreamDelta || drk == RawStreamDeltaPack) {
		var drv RawStreamView
		if err := OpenRawColumnStreamInto(&drv, drk, dsk, rows, draw); err != nil {
			t.Fatalf("delta open: %v", err)
		}
		got, handled, err := drv.DecodeSelectedIntsInto(nil, []int{0, 10, 200})
		if err != nil || handled || len(got) != 0 {
			t.Fatalf("delta DecodeSelectedIntsInto: handled=%v len=%d err=%v want false/0/nil", handled, len(got), err)
		}
	} else {
		// Construct a minimal RawStreamDelta view directly to verify handled=false.
		var data []byte
		data = binary.AppendVarint(data, 10)
		data = binary.AppendVarint(data, 5)
		data = binary.AppendVarint(data, 7)
		rawDelta, derr := (compactStreamEncoding{kind: compactStreamDelta, count: 3, data: data}).appendBinary(nil)
		if derr != nil {
			t.Fatalf("direct delta appendBinary: %v", derr)
		}
		var drv RawStreamView
		if err := OpenRawColumnStreamInto(&drv, RawStreamDelta, 0, 3, rawDelta); err != nil {
			t.Fatalf("direct delta open: %v", err)
		}
		got, handled, err := drv.DecodeSelectedIntsInto(nil, []int{0, 2})
		if err != nil || handled || len(got) != 0 {
			t.Fatalf("direct delta DecodeSelectedIntsInto: handled=%v len=%d err=%v want false/0/nil", handled, len(got), err)
		}
	}

	// 4. RawStreamDictionary selected codes parity & warm 0-alloc.
	dictVals := []string{"alpha", "beta", "gamma", "delta", "eps"}
	rawRows := make([][]byte, rows)
	for i := range rows {
		rawRows[i] = []byte(`"` + dictVals[i%len(dictVals)] + `"`)
	}
	enc := encodeCompactDictionary(rawRows)
	raw, err := enc.appendBinary(nil)
	if err != nil {
		t.Fatalf("dict appendBinary: %v", err)
	}
	var rv RawStreamView
	if err := OpenRawColumnStreamInto(&rv, RawStreamDictionary, 0, rows, raw); err != nil {
		t.Fatalf("dict open: %v", err)
	}
	fullCodes, err := rv.DecodeDictionaryCodes(nil)
	if err != nil {
		t.Fatalf("DecodeDictionaryCodes: %v", err)
	}
	idxs := []int{0, 3, 64, 127, 255, 256}
	gotCodes, err := rv.DecodeSelectedDictionaryCodesInto(nil, idxs)
	if err != nil {
		t.Fatalf("DecodeSelectedDictionaryCodesInto: %v", err)
	}
	wantCodes := make([]int64, len(idxs))
	for i, idx := range idxs {
		wantCodes[i] = fullCodes[idx]
	}
	if !slices.Equal(gotCodes, wantCodes) {
		t.Fatalf("dict selected codes got=%v want=%v", gotCodes, wantCodes)
	}
	if _, err := rv.DecodeSelectedDictionaryCodesInto(gotCodes[:0], []int{rows}); err != ErrRawStreamInvalid {
		t.Fatalf("dict OOB err=%v want ErrRawStreamInvalid", err)
	}
	if a := testing.AllocsPerRun(100, func() {
		var e error
		gotCodes, e = rv.DecodeSelectedDictionaryCodesInto(gotCodes[:0], idxs)
		if e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("dict warm allocs=%.2f want 0", a)
	}
}
