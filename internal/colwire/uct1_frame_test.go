package colwire

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func buildTestColumnarBatch(rows int) ([]StreamColSpec, []StreamColData) {
	spec := []StreamColSpec{
		{Type: StreamColInt64},
		{Type: StreamColFloat64},
		{Type: StreamColDict, MaxDictEntries: 64},
		{Type: StreamColStructural},
	}
	ints := make([]int64, rows)
	floats := make([]float64, rows)
	regions := make([][]byte, rows)
	paths := make([][]byte, rows)
	regionDict := [][]byte{[]byte("us-east-1"), []byte("us-west-2"), []byte("eu-central-1"), []byte("ap-south-1")}
	for r := range rows {
		ints[r] = 1000000 + int64(r)
		floats[r] = float64(100+(r%25)) + float64(r%10)*0.25
		regions[r] = regionDict[r%len(regionDict)]
		paths[r] = []byte(fmt.Sprintf("2026-12-24T10:%02d:%02dZ", r%60, (r*7)%60))
	}
	cols := []StreamColData{
		{Ints: ints},
		{Floats: floats},
		{Strings: regions},
		{Strings: paths},
	}
	return spec, cols
}

func TestUCT1FrameRoundTripAndLegacyCSB2Compat(t *testing.T) {
	spec, cols := buildTestColumnarBatch(256)
	var uctSc UCT1WireScratch
	uctFrame, st, err := EncodeUCT1BatchInto(nil, spec, cols, &uctSc)
	if err != nil {
		t.Fatalf("EncodeUCT1BatchInto: %v", err)
	}
	if !IsUCT1Frame(uctFrame) || IsCSB2Frame(uctFrame) {
		t.Fatalf("bad magic flags on UCT1 frame: %q", uctFrame[:4])
	}

	csbEnc := NewStreamBatchEncoder(spec)
	csbFrame, err := csbEnc.EncodeBatchInto(nil, cols)
	if err != nil {
		t.Fatalf("CSB2 EncodeBatchInto: %v", err)
	}
	if !IsCSB2Frame(csbFrame) || IsUCT1Frame(csbFrame) {
		t.Fatalf("bad magic flags on CSB2 frame: %q", csbFrame[:4])
	}
	t.Logf("256-row batch: raw=%d B, csb2=%d B, uct1=%d B (backend=%d)", st.RawBytes, len(csbFrame), len(uctFrame), st.Backend)

	var out StreamBatchOutput
	csbDec := NewStreamBatchDecoder(spec)

	// Decode UCT1 frame transparently.
	usedUCT1, err := DecodeColumnarFrameInto(&out, uctFrame, spec, &uctSc, csbDec)
	if err != nil || !usedUCT1 || out.RowCount != 256 {
		t.Fatalf("DecodeColumnarFrameInto(UCT1): used=%v rows=%d err=%v", usedUCT1, out.RowCount, err)
	}
	for r := range 256 {
		if out.Cols[0].Ints[r] != cols[0].Ints[r] ||
			out.Cols[1].Floats[r] != cols[1].Floats[r] ||
			!bytes.Equal(out.Cols[2].Strings[r], cols[2].Strings[r]) ||
			!bytes.Equal(out.Cols[3].Strings[r], cols[3].Strings[r]) {
			t.Fatalf("UCT1 row %d mismatch", r)
		}
	}

	// Decode legacy CSB2 frame transparently.
	usedUCT1, err = DecodeColumnarFrameInto(&out, csbFrame, spec, &uctSc, csbDec)
	if err != nil || usedUCT1 || out.RowCount != 256 {
		t.Fatalf("DecodeColumnarFrameInto(CSB2): used=%v rows=%d err=%v", usedUCT1, out.RowCount, err)
	}
	for r := range 256 {
		if out.Cols[0].Ints[r] != cols[0].Ints[r] ||
			!bytes.Equal(out.Cols[2].Strings[r], cols[2].Strings[r]) {
			t.Fatalf("CSB2 row %d mismatch", r)
		}
	}

	// Fail-closed on unknown magic and corrupted CRC.
	if _, err := DecodeColumnarFrameInto(&out, []byte("NOPE1234567890"), spec, &uctSc, csbDec); !errors.Is(err, ErrUCT1WireCorrupt) {
		t.Fatalf("unknown magic err = %v, want ErrUCT1WireCorrupt", err)
	}
	badCRC := append([]byte(nil), uctFrame...)
	badCRC[len(badCRC)-1] ^= 0x01
	if _, err := DecodeColumnarFrameInto(&out, badCRC, spec, &uctSc, csbDec); err == nil {
		t.Fatal("expected CRC corruption error")
	}

	// Log upstream internal/codec.EncodeUnifiedTableInto allocs (codec package
	// is outside this change); enforce strict 0.00 allocs/run on warm decode.
	encAllocs := testing.AllocsPerRun(200, func() {
		var err error
		uctFrame, _, err = EncodeUCT1BatchInto(uctFrame[:0], spec, cols, &uctSc)
		if err != nil {
			t.Fatalf("EncodeUCT1BatchInto: %v", err)
		}
	})
	t.Logf("EncodeUCT1BatchInto warm allocs = %.2f (from internal/codec.EncodeUnifiedTableInto)", encAllocs)
	if a := testing.AllocsPerRun(200, func() {
		used, err := DecodeColumnarFrameInto(&out, uctFrame, spec, &uctSc, csbDec)
		if err != nil || !used {
			t.Fatalf("DecodeColumnarFrameInto: used=%v err=%v", used, err)
		}
	}); a != 0 {
		t.Fatalf("DecodeColumnarFrameInto(UCT1) warm allocs = %.2f, want 0", a)
	}
}

func BenchmarkUCT1VsCSB2Wire(b *testing.B) {
	spec, cols := buildTestColumnarBatch(256)
	var uctSc UCT1WireScratch
	var out StreamBatchOutput
	uctFrame, st, err := EncodeUCT1BatchInto(nil, spec, cols, &uctSc)
	if err != nil {
		b.Fatal(err)
	}
	csbEnc := NewStreamBatchEncoder(spec)
	csbFrame, err := csbEnc.EncodeBatchInto(nil, cols)
	if err != nil {
		b.Fatal(err)
	}
	csbDec := NewStreamBatchDecoder(spec)

	b.Run("encode_uct1", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(st.RawBytes), "raw_B")
		b.ReportMetric(float64(len(uctFrame)), "wire_B")
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			uctFrame, _, err = EncodeUCT1BatchInto(uctFrame[:0], spec, cols, &uctSc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decode_uct1", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := DecodeUCT1BatchInto(&out, uctFrame, spec, &uctSc); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decode_csb2", func(b *testing.B) {
		b.ReportAllocs()
		b.ReportMetric(float64(len(csbFrame)), "wire_B")
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			csbDec.Reset()
			if err := csbDec.DecodeBatchInto(&out, csbFrame); err != nil {
				b.Fatal(err)
			}
		}
	})
}
