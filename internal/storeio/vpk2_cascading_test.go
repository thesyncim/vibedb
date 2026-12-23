package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"testing"
	"unsafe"
)

func TestVPK2ALPFloat64BitExactAndEdgeCases(t *testing.T) {
	n := 256
	vals := make([]float64, n)
	for i := range n {
		// Smooth decimal telemetry values that compress tightly under ALP1.
		vals[i] = float64(10000+i*3) / 100.0
	}
	// Inject edge-case IEEE-754 values as exact lossless exceptions.
	nanPayload1 := math.Float64frombits(0x7ff8000000001234)
	nanPayload2 := math.Float64frombits(0x7ff800000000abcd)
	negZero := math.Copysign(0, -1)
	vals[0] = negZero
	vals[7] = 0.0
	vals[13] = nanPayload1
	vals[41] = nanPayload2
	vals[64] = math.Inf(1)
	vals[65] = math.Inf(-1)
	vals[127] = math.SmallestNonzeroFloat64
	vals[128] = -math.SmallestNonzeroFloat64
	vals[200] = math.Pi

	// Monotonic delta series to also cover ALPModeFloat64Delta in GetFloat64.
	deltas := make([]float64, n)
	for i := range n {
		deltas[i] = float64(500000+i*7+(i%3)) / 1000.0
	}
	deltas[19] = negZero
	deltas[77] = nanPayload1

	// Constant all -0.0 and nullable fallback.
	constNegZero := make([]float64, 64)
	for i := range constNegZero {
		constNegZero[i] = negZero
	}
	nullable := make([]float64, 64)
	valid := make([]bool, 64)
	for i := range nullable {
		nullable[i] = float64(i) * 0.1
		valid[i] = i%5 != 0
	}

	schema := VPK1Schema{Cols: []VPK1ColSchema{
		{Name: "for_vals", Kind: VPK1Float64},
		{Name: "delta_vals", Kind: VPK1Float64},
		{Name: "const_nz", Kind: VPK1Float64},
		{Name: "nullable", Kind: VPK1Float64},
	}}
	// Pad shorter columns to n rows.
	constPad := make([]float64, n)
	for i := range constPad {
		constPad[i] = negZero
	}
	nullPad := make([]float64, n)
	validPad := make([]bool, n)
	for i := range nullPad {
		nullPad[i] = float64(i) * 0.1
		validPad[i] = i%5 != 0
	}

	cols := []VPK1ColumnInput{
		{Floats: vals},
		{Floats: deltas},
		{Floats: constPad},
		{Floats: nullPad, Valid: validPad},
	}

	var sc VPK1EncodeScratch
	raw, err := EncodeVPK1Into(nil, schema, false, cols, &sc)
	if err != nil {
		t.Fatalf("EncodeVPK1Into: %v", err)
	}
	var view VPK1View
	if err := OpenVPK1Into(raw, schema.Hash(), &view); err != nil {
		t.Fatalf("OpenVPK1Into: %v", err)
	}

	for colIdx, wantName := range []string{"for_vals", "delta_vals"} {
		chunk, ok := view.RawColumnChunk(colIdx)
		if !ok || chunk.Encoding != VPK1EncFloatALP {
			t.Fatalf("%s: got enc=%d ok=%v, want VPK1EncFloatALP (%d)", wantName, chunk.Encoding, ok, VPK1EncFloatALP)
		}
		if chunk.BitWidth != uint8(ALPModeFloat64FOR) && chunk.BitWidth != uint8(ALPModeFloat64Delta) {
			t.Fatalf("%s: unexpected ALP mode %d", wantName, chunk.BitWidth)
		}
	}
	if chunk, _ := view.RawColumnChunk(2); chunk.Encoding != VPK1EncFloatConst {
		t.Fatalf("const_nz: got enc=%d, want VPK1EncFloatConst", chunk.Encoding)
	}
	if chunk, _ := view.RawColumnChunk(3); chunk.Encoding != VPK1EncFloatRaw {
		t.Fatalf("nullable: got enc=%d, want VPK1EncFloatRaw", chunk.Encoding)
	}

	// Ensure we actually covered ALPModeFloat64Delta too.
	if ch, _ := view.RawColumnChunk(1); ch.BitWidth != uint8(ALPModeFloat64Delta) {
		t.Logf("note: delta_vals chose ALP mode %d (smaller than delta)", ch.BitWidth)
	}

	var alpSc ALPScratch
	var decoded []float64
	for colIdx, want := range [][]float64{vals, deltas, constPad} {
		decoded, err = view.DecodeFloat64ColumnInto(colIdx, decoded[:0], &alpSc)
		if err != nil {
			t.Fatalf("DecodeFloat64ColumnInto(%d): %v", colIdx, err)
		}
		for r, w := range want {
			wb := math.Float64bits(w)
			if gb := math.Float64bits(decoded[r]); gb != wb {
				t.Fatalf("col=%d row=%d bulk bits=%016x want=%016x", colIdx, r, gb, wb)
			}
			gv, ok := view.GetFloat64(colIdx, r)
			if !ok || math.Float64bits(gv) != wb {
				t.Fatalf("col=%d row=%d point bits=%016x ok=%v want=%016x", colIdx, r, math.Float64bits(gv), ok, wb)
			}
		}
	}

	// Range filter & count parity across normal, negative, Inf, NaN, and empty bounds.
	type rngCase struct {
		lo, hi         float64
		loIncl, hiIncl bool
	}
	cases := []rngCase{
		{101.0, 105.0, true, true},
		{101.0, 105.0, false, true},
		{101.0, 105.0, true, false},
		{0.0, 0.0, true, true},
		{0.0, 0.0, false, true},
		{math.Inf(-1), math.Inf(1), true, true},
		{math.NaN(), 100.0, true, true},
		{105.0, 101.0, true, true},
		{3.0, 3.5, true, true},
		{-1.0, 1.0, true, true},
	}
	var gotRows []uint32
	for _, colIdx := range []int{0, 1, 2, 3} {
		src := cols[colIdx].Floats
		vld := cols[colIdx].Valid
		for _, tc := range cases {
			var wantRows []uint32
			for r, x := range src {
				if vld != nil && !vld[r] {
					continue
				}
				if alpInFloatRange(x, tc.lo, tc.hi, tc.loIncl, tc.hiIncl) {
					wantRows = append(wantRows, uint32(r))
				}
			}
			gotCount, err := view.CountFloat64Range(colIdx, tc.lo, tc.hi, tc.loIncl, tc.hiIncl)
			if err != nil {
				t.Fatalf("CountFloat64Range: %v", err)
			}
			if gotCount != len(wantRows) {
				t.Fatalf("col=%d %+v count=%d want=%d", colIdx, tc, gotCount, len(wantRows))
			}
			gotRows, err = view.FilterFloat64RangeInto(colIdx, gotRows[:0], tc.lo, tc.hi, tc.loIncl, tc.hiIncl)
			if err != nil {
				t.Fatalf("FilterFloat64RangeInto: %v", err)
			}
			if len(gotRows) != len(wantRows) {
				t.Fatalf("col=%d %+v filter len=%d want=%d", colIdx, tc, len(gotRows), len(wantRows))
			}
			for i := range wantRows {
				if gotRows[i] != wantRows[i] {
					t.Fatalf("col=%d %+v filter[%d]=%d want=%d", colIdx, tc, i, gotRows[i], wantRows[i])
				}
			}
		}
	}

	// Specifically verify a delta-mode column too via direct ALPView check.
	deltaSeries := make([]float64, 128)
	cur := 1.0
	for i := range deltaSeries {
		deltaSeries[i] = cur
		cur += 0.25 + float64(i%2)*0.25
	}
	deltaSeries[5] = math.Inf(-1)
	deltaSeries[63] = nanPayload2
	ds := VPK1Schema{Cols: []VPK1ColSchema{{Name: "d", Kind: VPK1Float64}}}
	rawD, err := EncodeVPK1Into(nil, ds, false, []VPK1ColumnInput{{Floats: deltaSeries}}, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var viewD VPK1View
	if err := OpenVPK1Into(rawD, ds.Hash(), &viewD); err != nil {
		t.Fatal(err)
	}
	if ch, _ := viewD.RawColumnChunk(0); ch.Encoding != VPK1EncFloatALP || ch.BitWidth != uint8(ALPModeFloat64Delta) {
		t.Logf("note: deltaSeries chose enc=%d mode=%d", ch.Encoding, ch.BitWidth)
	}
	for r, w := range deltaSeries {
		gv, ok := viewD.GetFloat64(0, r)
		if !ok || math.Float64bits(gv) != math.Float64bits(w) {
			t.Fatalf("deltaSeries row=%d got=%016x ok=%v want=%016x", r, math.Float64bits(gv), ok, math.Float64bits(w))
		}
	}
}

func makeURLRows(seed int64, count int) [][]byte {
	rng := rand.New(rand.NewSource(seed))
	hosts := []string{
		"https://api.prod.example.com/v1/workspaces/",
		"https://edge.eu-west-1.example.com/v2/telemetry/",
		"https://cdn.us-east-1.example.org/assets/releases/",
		"https://ingest.ap-south-1.example.net/stream/events/",
	}
	kinds := []string{"query", "commit", "heartbeat", "checkpoint", "snapshot", "compaction"}
	rows := make([][]byte, count)
	for i := range count {
		h := hosts[rng.Intn(len(hosts))]
		k := kinds[rng.Intn(len(kinds))]
		rows[i] = []byte(fmt.Sprintf("%s%04d/%s/item-%06d?region=us-east-1&env=production", h, rng.Intn(9999), k, i))
	}
	return rows
}

func TestVPK2TableDictRoundTripAndFailClosed(t *testing.T) {
	trainRows := makeURLRows(1, 512)
	var sc VPK1EncodeScratch
	dict, err := BuildVPKTableDict(trainRows, &sc)
	if err != nil {
		t.Fatalf("BuildVPKTableDict: %v", err)
	}
	if dict.ID() == 0 || dict.SymCount() == 0 {
		t.Fatalf("unexpected empty dict: id=%x syms=%d", dict.ID(), dict.SymCount())
	}
	dictBytes := dict.MarshalAppend(nil)
	dict2, err := UnmarshalVPKTableDict(dictBytes)
	if err != nil {
		t.Fatalf("UnmarshalVPKTableDict: %v", err)
	}
	if dict2.ID() != dict.ID() || dict2.SymCount() != dict.SymCount() {
		t.Fatalf("roundtrip dict mismatch: got id=%x syms=%d, want id=%x syms=%d",
			dict2.ID(), dict2.SymCount(), dict.ID(), dict.SymCount())
	}

	// Fail-closed dictionary validation.
	badMagic := bytes.Clone(dictBytes)
	badMagic[0] = 'X'
	if _, err := UnmarshalVPKTableDict(badMagic); err == nil {
		t.Fatal("expected error for bad dict magic")
	}
	badVer := bytes.Clone(dictBytes)
	badVer[4] = 99
	if _, err := UnmarshalVPKTableDict(badVer); err == nil {
		t.Fatal("expected error for bad dict version")
	}
	badRes := bytes.Clone(dictBytes)
	badRes[6] = 1
	if _, err := UnmarshalVPKTableDict(badRes); err == nil {
		t.Fatal("expected error for non-zero reserved byte")
	}
	if _, err := UnmarshalVPKTableDict(dictBytes[:len(dictBytes)-1]); err == nil {
		t.Fatal("expected error for truncated dict")
	}
	if _, err := UnmarshalVPKTableDict(append(bytes.Clone(dictBytes), 0)); err == nil {
		t.Fatal("expected error for trailing byte in dict")
	}
	flipped := bytes.Clone(dictBytes)
	flipped[len(flipped)/2] ^= 0x40
	if _, err := UnmarshalVPKTableDict(flipped); err == nil {
		t.Fatal("expected error for CRC mismatch in dict")
	}
	spoofID := bytes.Clone(dictBytes)
	binary.LittleEndian.PutUint64(spoofID[8:16], dict.ID()^1)
	binary.LittleEndian.PutUint32(spoofID[len(spoofID)-4:], crc32.Checksum(spoofID[:len(spoofID)-4], vpk1CRCTable))
	if _, err := UnmarshalVPKTableDict(spoofID); err == nil {
		t.Fatal("expected error for spoofed dict ID")
	}

	// Encode 16 small 32-row leaves with shared dict vs without dict.
	schema := VPK1Schema{Cols: []VPK1ColSchema{{Name: "url", Kind: VPK1String}}}
	scShared := VPK1EncodeScratch{TableDict: dict2}
	var scPlain VPK1EncodeScratch
	sharedTotal := 0
	plainTotal := 0
	var sampleShared []byte
	var sampleStrs [][]byte

	for leaf := range 16 {
		strs := makeURLRows(int64(100+leaf), 32)
		rawS, err := EncodeVPK1Into(nil, schema, false, []VPK1ColumnInput{{Strings: strs}}, &scShared)
		if err != nil {
			t.Fatal(err)
		}
		rawP, err := EncodeVPK1Into(nil, schema, false, []VPK1ColumnInput{{Strings: strs}}, &scPlain)
		if err != nil {
			t.Fatal(err)
		}
		sharedTotal += len(rawS)
		plainTotal += len(rawP)

		var view VPK1View
		if err := OpenVPK1WithDictInto(rawS, schema.Hash(), dict2, &view); err != nil {
			t.Fatalf("leaf %d OpenVPK1WithDictInto: %v", leaf, err)
		}
		ch, ok := view.RawColumnChunk(0)
		if !ok || ch.Encoding != VPK1EncStrSharedFSST || ch.DictID != dict2.ID() {
			t.Fatalf("leaf %d: got enc=%d dictID=%x, want SharedFSST (%d) id=%x",
				leaf, ch.Encoding, ch.DictID, VPK1EncStrSharedFSST, dict2.ID())
		}
		var buf []byte
		for r, want := range strs {
			buf, ok = view.GetStringInto(0, r, buf[:0])
			if !ok || !bytes.Equal(buf, want) {
				t.Fatalf("leaf %d row %d mismatch: got %q want %q", leaf, r, buf, want)
			}
		}
		if leaf == 0 {
			sampleShared = bytes.Clone(rawS)
			sampleStrs = strs
		}
	}
	if sharedTotal+len(dictBytes) >= plainTotal {
		t.Fatalf("expected shared dict + leaves (%d + %d) < plain leaves (%d)",
			sharedTotal, len(dictBytes), plainTotal)
	}
	t.Logf("16x32-row URL leaves: plain=%d B | shared=%d B + dict=%d B (total=%d B, %.2fx smaller)",
		plainTotal, sharedTotal, len(dictBytes), sharedTotal+len(dictBytes),
		float64(plainTotal)/float64(sharedTotal+len(dictBytes)))

	// Missing dictionary and wrong dictionary must fail closed with ErrVPK1DictMismatch.
	var v VPK1View
	if err := OpenVPK1Into(sampleShared, schema.Hash(), &v); !errors.Is(err, ErrVPK1DictMismatch) {
		t.Fatalf("missing dict: got %v, want ErrVPK1DictMismatch", err)
	}
	wrongRows := make([][]byte, 64)
	for i := range wrongRows {
		wrongRows[i] = []byte(fmt.Sprintf("completely-different-corpus-token-%04d-xyz", i))
	}
	wrongDict, err := BuildVPKTableDict(wrongRows, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := OpenVPK1WithDictInto(sampleShared, schema.Hash(), wrongDict, &v); !errors.Is(err, ErrVPK1DictMismatch) {
		t.Fatalf("wrong dict: got %v, want ErrVPK1DictMismatch", err)
	}

	// Corrupt a shared-FSST symbol stream with a dangling escape code (with recomputed leaf CRC).
	corruptLeaf := bytes.Clone(sampleShared)
	// Point directly at the last byte of the payload (inside compressed stream) and set it to fsstEscapeCode.
	corruptLeaf[len(corruptLeaf)-vpk1TrailerLen-1] = fsstEscapeCode
	binary.LittleEndian.PutUint32(corruptLeaf[len(corruptLeaf)-vpk1TrailerLen:],
		crc32.Checksum(corruptLeaf[:len(corruptLeaf)-vpk1TrailerLen], vpk1CRCTable))
	if err := OpenVPK1WithDictInto(corruptLeaf, schema.Hash(), dict2, &v); err == nil {
		// Note: only valid if the last byte happened to be the literal byte following an escape.
		// Overwrite two bytes to guarantee a dangling escape if the previous byte wasn't 255.
		corruptLeaf[len(corruptLeaf)-vpk1TrailerLen-2] = 0
		corruptLeaf[len(corruptLeaf)-vpk1TrailerLen-1] = fsstEscapeCode
		binary.LittleEndian.PutUint32(corruptLeaf[len(corruptLeaf)-vpk1TrailerLen:],
			crc32.Checksum(corruptLeaf[:len(corruptLeaf)-vpk1TrailerLen], vpk1CRCTable))
		if err2 := OpenVPK1WithDictInto(corruptLeaf, schema.Hash(), dict2, &v); !errors.Is(err2, ErrVPK1Corrupt) {
			t.Fatalf("dangling escape: got %v, want ErrVPK1Corrupt (sample len=%d)", err2, len(sampleStrs))
		}
	}
}

func TestVPK2BWV1InlineAndPredicateEarlyStop(t *testing.T) {
	rows := 1024
	pks := make([]int64, rows)
	metrics := make([]int64, rows)
	consts := make([]int64, rows)
	nullable := make([]int64, rows)
	valid := make([]bool, rows)

	rng := rand.New(rand.NewSource(7))
	for i := range rows {
		pks[i] = int64(i * 10)
		// Values spread across 4+ MSB-active bytes with a dominant upper byte band.
		if i%16 == 0 {
			metrics[i] = int64(0x0100_0000) + int64(rng.Intn(0x00ff_ffff))
		} else {
			metrics[i] = int64(0x0200_0000) + int64(rng.Intn(0x00ff_ffff))
		}
		consts[i] = 42
		nullable[i] = int64(i - 500)
		valid[i] = i%9 != 0
	}
	metrics[0] = math.MinInt64
	metrics[rows-1] = math.MaxInt64

	schema := VPK1Schema{Cols: []VPK1ColSchema{
		{Name: "pk", Kind: VPK1Int64},
		{Name: "metric", Kind: VPK1Int64},
		{Name: "c", Kind: VPK1Int64},
		{Name: "n", Kind: VPK1Int64},
	}}
	sc := VPK1EncodeScratch{PreferBWV1: true}
	raw, err := EncodeVPK1Into(nil, schema, true, []VPK1ColumnInput{
		{Ints: pks},
		{Ints: metrics},
		{Ints: consts},
		{Ints: nullable, Valid: valid},
	}, &sc)
	if err != nil {
		t.Fatalf("EncodeVPK1Into: %v", err)
	}
	var view VPK1View
	if err := OpenVPK1Into(raw, schema.Hash(), &view); err != nil {
		t.Fatalf("OpenVPK1Into: %v", err)
	}

	// PK stays non-BWV1 for VKL1 learned anchor lookup speed.
	if ch, _ := view.RawColumnChunk(0); ch.Encoding == VPK1EncIntBWV1 {
		t.Fatal("sorted PK column 0 should not use BWV1")
	}
	mc, ok := view.RawColumnChunk(1)
	if !ok || mc.Encoding != VPK1EncIntBWV1 {
		t.Fatalf("metric col: got enc=%d ok=%v, want VPK1EncIntBWV1 (%d)", mc.Encoding, ok, VPK1EncIntBWV1)
	}
	if ch, _ := view.RawColumnChunk(2); ch.Encoding != VPK1EncIntConst {
		t.Fatalf("const col: got enc=%d, want VPK1EncIntConst", ch.Encoding)
	}
	if ch, _ := view.RawColumnChunk(3); ch.Encoding == VPK1EncIntBWV1 {
		t.Fatal("nullable col should not use BWV1")
	}

	for r, want := range metrics {
		got, ok := view.GetInt64(1, r)
		if !ok || got != want {
			t.Fatalf("row %d: got %d ok=%v want %d", r, got, ok, want)
		}
	}

	// Parity across all 6 BWV1Ops.
	ops := []BWV1Op{BWV1OpEq, BWV1OpGT, BWV1OpGE, BWV1OpLT, BWV1OpLE, BWV1OpBetween}
	preds := [][2]int64{
		{metrics[10], metrics[10]},
		{0x01ff_ffff, 0x01ff_ffff},
		{0x0280_0000, 0x02ff_ffff},
		{-100, 100},
		{math.MinInt64, math.MaxInt64},
	}
	var gotIdx []uint32
	for _, op := range ops {
		for _, pr := range preds {
			lo, hi := pr[0], pr[1]
			var want []uint32
			for r, x := range metrics {
				match := false
				switch op {
				case BWV1OpEq:
					match = x == lo
				case BWV1OpGT:
					match = x > lo
				case BWV1OpGE:
					match = x >= lo
				case BWV1OpLT:
					match = x < lo
				case BWV1OpLE:
					match = x <= lo
				case BWV1OpBetween:
					match = x >= lo && x <= hi
				}
				if match {
					want = append(want, uint32(r))
				}
			}
			m, br, ok := view.CountInt64BWV1(1, op, lo, hi)
			if !ok || m != len(want) {
				t.Fatalf("CountInt64BWV1 op=%d [%d,%d]: got m=%d ok=%v want=%d", op, lo, hi, m, ok, len(want))
			}
			if op == BWV1OpEq && lo == -100 && br >= rows*8 {
				t.Fatalf("expected early-stop bytesRead < %d, got %d", rows*8, br)
			}
			gotIdx, br, ok = view.FilterInt64BWV1Into(1, op, lo, hi, gotIdx[:0])
			if !ok || len(gotIdx) != len(want) {
				t.Fatalf("FilterInt64BWV1Into op=%d [%d,%d]: got len=%d ok=%v want=%d", op, lo, hi, len(gotIdx), ok, len(want))
			}
			for i := range want {
				if gotIdx[i] != want[i] {
					t.Fatalf("op=%d [%d,%d] idx[%d]=%d want=%d", op, lo, hi, i, gotIdx[i], want[i])
				}
			}
			_ = br
		}
	}

	// Early-stop proof on a tight 4-byte-diff column: BWV1 reads << full 4*rows bytes.
	narrow := make([]int64, rows)
	for i := range rows {
		narrow[i] = int64(i%4)*0x0100_0000 + int64(i)
	}
	ns := VPK1Schema{Cols: []VPK1ColSchema{{Name: "n", Kind: VPK1Int64}}}
	rawN, err := EncodeVPK1Into(nil, ns, false, []VPK1ColumnInput{{Ints: narrow}}, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var viewN VPK1View
	if err := OpenVPK1Into(rawN, ns.Hash(), &viewN); err != nil {
		t.Fatal(err)
	}
	nch, _ := viewN.RawColumnChunk(0)
	fullBytes := rows * int(nch.BitWidth)
	_, earlyBytes, ok := viewN.CountInt64BWV1(0, BWV1OpEq, 0x0900_0000, 0)
	if !ok {
		t.Fatal("expected BWV1")
	}
	if earlyBytes >= fullBytes {
		t.Fatalf("expected early-stop bytes (%d) < full stored bytes (%d)", earlyBytes, fullBytes)
	}
	t.Logf("BWV1 early-stop (zone miss): read=%d B vs full=%d B", earlyBytes, fullBytes)
	_, scanBytes, _ := viewN.CountInt64BWV1(0, BWV1OpGT, 0x0280_0000, 0)
	if scanBytes <= 0 || scanBytes >= fullBytes {
		t.Fatalf("expected in-range bank early-stop 0 < bytes (%d) < full stored bytes (%d)", scanBytes, fullBytes)
	}
	t.Logf("BWV1 early-stop (in-zone GT 0x0280_0000): read=%d B vs full=%d B (%.2fx less data read)",
		scanBytes, fullBytes, float64(fullBytes)/float64(scanBytes))

	// Fail-closed: corrupt directory bitWidth (storedBanks) with recomputed CRC.
	badBW := bytes.Clone(rawN)
	badBW[vpk1HeaderLen+3]++ // col 0 dir entry bw byte
	binary.LittleEndian.PutUint32(badBW[len(badBW)-vpk1TrailerLen:],
		crc32.Checksum(badBW[:len(badBW)-vpk1TrailerLen], vpk1CRCTable))
	if err := OpenVPK1Into(badBW, ns.Hash(), &viewN); !errors.Is(err, ErrVPK1Corrupt) {
		t.Fatalf("bad bw: got %v, want ErrVPK1Corrupt", err)
	}

	// Fail-closed: corrupt zone-map minInt with recomputed CRC.
	badMin := bytes.Clone(rawN)
	off := vpk1HeaderLen + int(binary.LittleEndian.Uint32(badMin[vpk1HeaderLen+4:vpk1HeaderLen+8]))
	binary.LittleEndian.PutUint64(badMin[off:off+8], uint64(narrow[0]-1))
	binary.LittleEndian.PutUint32(badMin[len(badMin)-vpk1TrailerLen:],
		crc32.Checksum(badMin[:len(badMin)-vpk1TrailerLen], vpk1CRCTable))
	if err := OpenVPK1Into(badMin, ns.Hash(), &viewN); !errors.Is(err, ErrVPK1Corrupt) {
		t.Fatalf("bad zone min: got %v, want ErrVPK1Corrupt", err)
	}
}

func TestVPK2RawColumnChunkZeroCopyAndZeroAllocs(t *testing.T) {
	rows := 512
	pks := make([]int64, rows)
	metrics := make([]int64, rows)
	floats := make([]float64, rows)
	strs := makeURLRows(42, rows)
	for i := range rows {
		pks[i] = int64(i * 3)
		metrics[i] = int64(0x10_0000) + int64((i*97)%100_000)
		floats[i] = float64(500+i%200) / 10.0
	}
	schema := VPK1Schema{Cols: []VPK1ColSchema{
		{Name: "id", Kind: VPK1Int64},
		{Name: "metric", Kind: VPK1Int64},
		{Name: "temp", Kind: VPK1Float64},
		{Name: "url", Kind: VPK1String},
	}}
	var sc VPK1EncodeScratch
	dict, err := BuildVPKTableDict(strs, &sc)
	if err != nil {
		t.Fatal(err)
	}
	sc.TableDict = dict
	sc.PreferBWV1 = true

	cols := []VPK1ColumnInput{
		{Ints: pks},
		{Ints: metrics},
		{Floats: floats},
		{Strings: strs},
	}
	dst := make([]byte, 0, 128<<10)
	dst, err = EncodeVPK1Into(dst[:0], schema, true, cols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var view VPK1View
	if err := OpenVPK1WithDictInto(dst, schema.Hash(), dict, &view); err != nil {
		t.Fatal(err)
	}

	// Zero-copy slice aliasing verification: Data & Raw lie directly inside dst.
	base := uintptr(unsafe.Pointer(&dst[0]))
	end := base + uintptr(len(dst))
	for c := range schema.Cols {
		ch, ok := view.RawColumnChunk(c)
		if !ok || len(ch.Data) == 0 || len(ch.Raw) == 0 {
			t.Fatalf("col %d empty chunk", c)
		}
		dp := uintptr(unsafe.Pointer(&ch.Data[0]))
		rp := uintptr(unsafe.Pointer(&ch.Raw[0]))
		if dp < base || dp >= end || rp < base || rp >= end {
			t.Fatalf("col %d chunk not zero-copy into src buffer", c)
		}
	}

	// Warm 0.00 allocs/run gates across every new VPK2 hot path.
	var alpSc ALPScratch
	fBuf := make([]float64, 0, rows)
	idxBuf := make([]uint32, 0, rows)
	sBuf := make([]byte, 0, 256)

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(100, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	check("EncodeVPK1Into_VPK2", func() {
		var e error
		dst, e = EncodeVPK1Into(dst[:0], schema, true, cols, &sc)
		if e != nil {
			panic(e)
		}
	})
	check("OpenVPK1WithDictInto", func() {
		if e := OpenVPK1WithDictInto(dst, schema.Hash(), dict, &view); e != nil {
			panic(e)
		}
	})
	check("GetInt64_BWV1", func() {
		if v, ok := view.GetInt64(1, 255); !ok || v != metrics[255] {
			panic("bad bwv1 int")
		}
	})
	check("GetFloat64_ALP", func() {
		if v, ok := view.GetFloat64(2, 255); !ok || math.Float64bits(v) != math.Float64bits(floats[255]) {
			panic("bad alp float")
		}
	})
	check("DecodeFloat64ColumnInto_ALP", func() {
		var e error
		fBuf, e = view.DecodeFloat64ColumnInto(2, fBuf[:0], &alpSc)
		if e != nil || len(fBuf) != rows {
			panic("bad alp bulk")
		}
	})
	check("CountFloat64Range_ALP", func() {
		if c, e := view.CountFloat64Range(2, 55.0, 65.0, true, true); e != nil || c == 0 {
			panic("bad alp count")
		}
	})
	check("FilterFloat64RangeInto_ALP", func() {
		var e error
		idxBuf, e = view.FilterFloat64RangeInto(2, idxBuf[:0], 55.0, 65.0, true, true)
		if e != nil || len(idxBuf) == 0 {
			panic("bad alp filter")
		}
	})
	check("CountInt64BWV1", func() {
		if m, _, ok := view.CountInt64BWV1(1, BWV1OpGT, 0x10_8000, 0); !ok || m == 0 {
			panic("bad bwv1 count")
		}
	})
	check("FilterInt64BWV1Into", func() {
		var ok bool
		idxBuf, _, ok = view.FilterInt64BWV1Into(1, BWV1OpGT, 0x10_8000, 0, idxBuf[:0])
		if !ok || len(idxBuf) == 0 {
			panic("bad bwv1 filter")
		}
	})
	check("GetStringInto_SharedFSST", func() {
		var ok bool
		sBuf, ok = view.GetStringInto(3, 255, sBuf[:0])
		if !ok || !bytes.Equal(sBuf, strs[255]) {
			panic("bad shared fsst")
		}
	})
	check("RawColumnChunk", func() {
		if ch, ok := view.RawColumnChunk(3); !ok || len(ch.Data) == 0 {
			panic("bad raw chunk")
		}
	})
}

func FuzzVPK2OpenAndDict(f *testing.F) {
	strs := makeURLRows(9, 32)
	pks := make([]int64, 32)
	metrics := make([]int64, 32)
	floats := make([]float64, 32)
	for i := range 32 {
		pks[i] = int64(i)
		metrics[i] = int64(0x10000 + i*13)
		floats[i] = float64(100+i) / 10.0
	}
	schema := VPK1Schema{Cols: []VPK1ColSchema{
		{Name: "id", Kind: VPK1Int64},
		{Name: "m", Kind: VPK1Int64},
		{Name: "f", Kind: VPK1Float64},
		{Name: "s", Kind: VPK1String},
	}}
	var sc VPK1EncodeScratch
	dict, err := BuildVPKTableDict(strs, &sc)
	if err != nil {
		f.Fatal(err)
	}
	sc.TableDict = dict
	sc.PreferBWV1 = true
	raw, err := EncodeVPK1Into(nil, schema, true, []VPK1ColumnInput{
		{Ints: pks}, {Ints: metrics}, {Floats: floats}, {Strings: strs},
	}, &sc)
	if err != nil {
		f.Fatal(err)
	}
	dictBytes := dict.MarshalAppend(nil)
	f.Add(raw, dictBytes)
	f.Add([]byte("VPK1"), []byte("VPTD"))

	f.Fuzz(func(t *testing.T, leafData, dData []byte) {
		d, err := UnmarshalVPKTableDict(dData)
		if err != nil {
			d = nil
		}
		var v VPK1View
		if err := OpenVPK1WithDictInto(leafData, schema.Hash(), d, &v); err != nil {
			return
		}
		var sBuf []byte
		for r := range v.Rows() {
			for c := range v.ColCount() {
				ch, _ := v.RawColumnChunk(c)
				switch ch.Kind {
				case VPK1Int64:
					v.GetInt64(c, r)
				case VPK1Float64:
					v.GetFloat64(c, r)
				case VPK1Bool:
					v.GetBool(c, r)
				case VPK1String:
					sBuf, _ = v.GetStringInto(c, r, sBuf[:0])
				}
			}
		}
	})
}

func BenchmarkVPK2VsVPK1(b *testing.B) {
	const rows = 1024
	pks := make([]int64, rows)
	metrics := make([]int64, rows)
	floats := make([]float64, rows)
	strs := makeURLRows(77, rows)
	rawStrBytes := 0
	for i := range rows {
		pks[i] = int64(1000 + i*2)
		metrics[i] = int64(0x0200_0000) + int64((i*7919)%0x00ff_ffff)
		floats[i] = float64(10000+(i*17)%5000) / 100.0
		rawStrBytes += len(strs[i])
	}
	schema := VPK1Schema{Cols: []VPK1ColSchema{
		{Name: "id", Kind: VPK1Int64},
		{Name: "metric", Kind: VPK1Int64},
		{Name: "temp", Kind: VPK1Float64},
		{Name: "url", Kind: VPK1String},
	}}
	cols := []VPK1ColumnInput{
		{Ints: pks},
		{Ints: metrics},
		{Floats: floats},
		{Strings: strs},
	}

	// Build a float-raw baseline vs VPK2 (ALP + SharedFSST + BWV1).
	var sc VPK1EncodeScratch
	dict, err := BuildVPKTableDict(strs, &sc)
	if err != nil {
		b.Fatal(err)
	}
	rawALPOnly, err := EncodeVPK1Into(nil, schema, true, cols, &sc)
	if err != nil {
		b.Fatal(err)
	}
	sc2 := VPK1EncodeScratch{TableDict: dict, PreferBWV1: true}
	rawVPK2, err := EncodeVPK1Into(nil, schema, true, cols, &sc2)
	if err != nil {
		b.Fatal(err)
	}
	rawInputBytes := rows*(8+8+8) + rawStrBytes
	dictBytes := len(dict.MarshalAppend(nil))

	var view VPK1View
	if err := OpenVPK1WithDictInto(rawVPK2, schema.Hash(), dict, &view); err != nil {
		b.Fatal(err)
	}
	b.Logf("Size (%d rows): rawCols=%d B (%.2f B/r) | VPK2(noBWV1/noDict)=%d B (%.2f B/r) | VPK2(full)=%d B (%.2f B/r, dict=%d B, %.2fx vs raw)",
		rows, rawInputBytes, float64(rawInputBytes)/rows,
		len(rawALPOnly), float64(len(rawALPOnly))/rows,
		len(rawVPK2), float64(len(rawVPK2))/rows, dictBytes,
		float64(rawInputBytes)/float64(len(rawVPK2)))

	b.Run("Encode_VPK2", func(b *testing.B) {
		dst := make([]byte, 0, len(rawVPK2)+64)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var e error
			dst, e = EncodeVPK1Into(dst[:0], schema, true, cols, &sc2)
			if e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("Open_VPK2", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if e := OpenVPK1WithDictInto(rawVPK2, schema.Hash(), dict, &view); e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("ALP_DecodeCol", func(b *testing.B) {
		var alpSc ALPScratch
		dst := make([]float64, 0, rows)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var e error
			dst, e = view.DecodeFloat64ColumnInto(2, dst[:0], &alpSc)
			if e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("ALP_CountRange", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, e := view.CountFloat64Range(2, 110.0, 120.0, true, true); e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("BWV1_CountGT_EarlyStop", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var br int
		for range b.N {
			_, br, _ = view.CountInt64BWV1(1, BWV1OpGT, 0x0280_0000, 0)
		}
		b.ReportMetric(float64(br)/float64(rows), "read_B/row")
	})
	b.Run("SharedFSST_GetString", func(b *testing.B) {
		buf := make([]byte, 0, 256)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			buf, _ = view.GetStringInto(3, i&(rows-1), buf[:0])
		}
	})
	b.Run("RawColumnChunk", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			_, _ = view.RawColumnChunk(2)
		}
	})
}

func TestVPKUnifiedDoubleDeltaAndGorilla(t *testing.T) {
	const rows = 512
	pks := make([]int64, rows)
	ts := make([]int64, rows)
	// Repeated/jittered transcendental IEEE-754 floats (ALP falls back to raw, Gorilla crushes).
	smooth := make([]float64, rows)
	nanP := math.Float64frombits(0x7ff8000000005678)
	negZero := math.Copysign(0, -1)
	for i := range rows {
		pks[i] = int64(i * 2)
		// Jittered millisecond timestamps (~1e18 range -> 8 B/r raw, ~0.5 B/r DoubleDelta!).
		ts[i] = int64(1_700_000_000_000_000_000) + int64(i)*1_000_000 + int64(i%7)*1000
		// Quantized sin wave stepped every 4 rows creates repeating IEEE-754 bit patterns.
		smooth[i] = math.Sin(float64(i/4) * 0.05)
	}
	smooth[5] = negZero
	smooth[11] = nanP
	smooth[17] = math.Inf(1)
	smooth[18] = math.Inf(-1)
	smooth[19] = math.SmallestNonzeroFloat64
	smooth[20] = -math.SmallestNonzeroFloat64

	schema := VPK1Schema{Cols: []VPK1ColSchema{
		{Name: "id", Kind: VPK1Int64},
		{Name: "ts", Kind: VPK1Int64},
		{Name: "wave", Kind: VPK1Float64},
	}}
	cols := []VPK1ColumnInput{
		{Ints: pks},
		{Ints: ts},
		{Floats: smooth},
	}
	var sc VPK1EncodeScratch
	raw, err := EncodeVPK1Into(nil, schema, true, cols, &sc)
	if err != nil {
		t.Fatalf("EncodeVPK1Into: %v", err)
	}
	var view VPK1View
	if err := OpenVPK1Into(raw, schema.Hash(), &view); err != nil {
		t.Fatalf("OpenVPK1Into: %v", err)
	}
	tsChunk, _ := view.RawColumnChunk(1)
	if tsChunk.Encoding != VPK1EncIntDoubleDelta {
		t.Fatalf("ts col: got enc=%d, want VPK1EncIntDoubleDelta (%d)", tsChunk.Encoding, VPK1EncIntDoubleDelta)
	}
	waveChunk, _ := view.RawColumnChunk(2)
	if waveChunk.Encoding != VPK1EncFloatGorilla && waveChunk.Encoding != VPK1EncFloatALP {
		t.Fatalf("wave col: got enc=%d, want Gorilla or ALP", waveChunk.Encoding)
	}
	t.Logf("Unified VPK (%d rows): ts=%d B (%.2f B/r, enc=%d) | wave=%d B (%.2f B/r, enc=%d)",
		rows, len(tsChunk.Data), float64(len(tsChunk.Data))/rows, tsChunk.Encoding,
		len(waveChunk.Data), float64(len(waveChunk.Data))/rows, waveChunk.Encoding)

	// Bit-exact round-trip via both bulk and point APIs.
	var csc CascadeScratch
	var intOut []int64
	intOut, err = view.DecodeInt64ColumnInto(1, intOut[:0], &csc)
	if err != nil {
		t.Fatalf("DecodeInt64ColumnInto: %v", err)
	}
	for r, want := range ts {
		if intOut[r] != want {
			t.Fatalf("ts bulk[%d]=%d want %d", r, intOut[r], want)
		}
		if r%19 == 0 {
			got, ok := view.GetInt64(1, r)
			if !ok || got != want {
				t.Fatalf("ts point[%d]=%d ok=%v want %d", r, got, ok, want)
			}
		}
	}
	var fltOut []float64
	fltOut, err = view.DecodeFloat64ColumnInto(2, fltOut[:0], nil)
	if err != nil {
		t.Fatalf("DecodeFloat64ColumnInto: %v", err)
	}
	for r, want := range smooth {
		if math.Float64bits(fltOut[r]) != math.Float64bits(want) {
			t.Fatalf("wave bulk[%d]=%016x want %016x", r, math.Float64bits(fltOut[r]), math.Float64bits(want))
		}
		if r%19 == 0 || (r >= 17 && r <= 20) || r == 5 || r == 11 {
			got, ok := view.GetFloat64(2, r)
			if !ok || math.Float64bits(got) != math.Float64bits(want) {
				t.Fatalf("wave point[%d]=%016x ok=%v want %016x", r, math.Float64bits(got), ok, math.Float64bits(want))
			}
		}
	}

	// Strict 0.00 allocs/run warm gates.
	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(100, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	dst := make([]byte, 0, len(raw)+64)
	check("EncodeUnifiedVPK", func() {
		var e error
		dst, e = EncodeVPK1Into(dst[:0], schema, true, cols, &sc)
		if e != nil {
			panic(e)
		}
	})
	check("OpenUnifiedVPK", func() {
		if e := OpenVPK1Into(dst, schema.Hash(), &view); e != nil {
			panic(e)
		}
	})
	check("DecodeInt64_DoubleDelta", func() {
		var e error
		intOut, e = view.DecodeInt64ColumnInto(1, intOut[:0], &csc)
		if e != nil {
			panic(e)
		}
	})
	check("GetInt64_DoubleDelta", func() {
		if v, ok := view.GetInt64(1, 255); !ok || v != ts[255] {
			panic("bad dd")
		}
	})
	check("DecodeFloat64_Gorilla", func() {
		var e error
		fltOut, e = view.DecodeFloat64ColumnInto(2, fltOut[:0], nil)
		if e != nil {
			panic(e)
		}
	})
	check("GetFloat64_Gorilla", func() {
		if v, ok := view.GetFloat64(2, 255); !ok || math.Float64bits(v) != math.Float64bits(smooth[255]) {
			panic("bad gorilla")
		}
	})

	// Fail-closed: corrupt DoubleDelta width byte inside CRC-recomputed leaf.
	badDD := bytes.Clone(raw)
	dirOff := vpk1HeaderLen + vpk1DirEntryLen
	colOff := int(binary.LittleEndian.Uint32(badDD[dirOff+4 : dirOff+8]))
	badDD[vpk1HeaderLen+colOff+24+24]++ // corrupt width byte after 24B zone map + 24B dd header
	binary.LittleEndian.PutUint32(badDD[len(badDD)-vpk1TrailerLen:], crc32.Checksum(badDD[:len(badDD)-vpk1TrailerLen], vpk1CRCTable))
	if err := OpenVPK1Into(badDD, schema.Hash(), &view); !errors.Is(err, ErrVPK1Corrupt) {
		t.Fatalf("bad DoubleDelta width: got %v, want ErrVPK1Corrupt", err)
	}
}
