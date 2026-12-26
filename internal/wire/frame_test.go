package wire

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func makeMixedFrame(rows int) *Frame {
	rng := rand.New(rand.NewPCG(42, 99))
	entityID := make([]int64, rows)
	eventTime := make([]int64, rows)
	tenantID := make([]int64, rows)
	score := make([]int64, rows)
	latency := make([]float64, rows)
	active := make([]bool, rows)
	activeValid := make([]bool, rows)
	path := make([][]byte, rows)
	region := make([][]byte, rows)
	regionValid := make([]bool, rows)

	regions := [][]byte{[]byte("us-east-1"), []byte("us-west-2"), []byte("eu-west-1"), []byte("ap-northeast-1")}
	templates := []string{"/v1/accounts/%d/entities", "/v1/entities/%d/profiles", "/v1/memberships/%d/status"}

	for i := range rows {
		entityID[i] = 1_000_000 + int64(i)
		eventTime[i] = 1_750_000_000 + int64(i/8)
		tenantID[i] = int64(1 + rng.IntN(32))
		score[i] = int64(100 + rng.IntN(4096))
		latency[i] = math.Round((1.0+rng.Float64()*50.0)*100) / 100
		active[i] = rng.IntN(5) != 0
		activeValid[i] = i%17 != 0
		path[i] = fmt.Appendf(nil, templates[i%len(templates)], 100+rng.IntN(500))
		region[i] = regions[rng.IntN(len(regions))]
		regionValid[i] = i%29 != 0
	}
	return &Frame{
		Rows: rows,
		Cols: []Column{
			{Kind: ColInt64, Ints: entityID},
			{Kind: ColInt64, Ints: eventTime},
			{Kind: ColInt64, Ints: tenantID},
			{Kind: ColInt64, Ints: score},
			{Kind: ColFloat64, Floats: latency},
			{Kind: ColBool, Bools: active, Valid: activeValid},
			{Kind: ColBytes, Bytes: path},
			{Kind: ColBytes, Bytes: region, Valid: regionValid},
		},
	}
}

func assertFramesEqual(t *testing.T, got, want *Frame) {
	t.Helper()
	if got.Rows != want.Rows || len(got.Cols) != len(want.Cols) {
		t.Fatalf("shape mismatch: got (%d,%d) want (%d,%d)", got.Rows, len(got.Cols), want.Rows, len(want.Cols))
	}
	for ci := range want.Cols {
		wc, gc := &want.Cols[ci], &got.Cols[ci]
		if wc.Kind != gc.Kind {
			t.Fatalf("col %d kind got %d want %d", ci, gc.Kind, wc.Kind)
		}
		for r := range want.Rows {
			wv := len(wc.Valid) == 0 || wc.Valid[r]
			gv := len(gc.Valid) == 0 || gc.Valid[r]
			if wv != gv {
				t.Fatalf("col %d row %d valid got %v want %v", ci, r, gv, wv)
			}
			if !wv {
				continue
			}
			switch wc.Kind {
			case ColInt64:
				if gc.Ints[r] != wc.Ints[r] {
					t.Fatalf("col %d row %d int got %d want %d", ci, r, gc.Ints[r], wc.Ints[r])
				}
			case ColFloat64:
				if math.Float64bits(gc.Floats[r]) != math.Float64bits(wc.Floats[r]) {
					t.Fatalf("col %d row %d float bits mismatch", ci, r)
				}
			case ColBool:
				if gc.Bools[r] != wc.Bools[r] {
					t.Fatalf("col %d row %d bool mismatch", ci, r)
				}
			case ColBytes:
				if !bytes.Equal(gc.Bytes[r], wc.Bytes[r]) {
					t.Fatalf("col %d row %d bytes got %q want %q", ci, r, gc.Bytes[r], wc.Bytes[r])
				}
			}
		}
	}
}

func TestVWF1RoundTripAndPGv3Parity(t *testing.T) {
	f := makeMixedFrame(4096)
	var sc FrameScratch
	encoded, err := EncodeFrameInto(nil, f, EncodeOptions{}, &sc)
	if err != nil {
		t.Fatalf("EncodeFrameInto: %v", err)
	}
	t.Logf("VWF1 (4096x8): %d B | encodings=%v", len(encoded), f.Encodings)

	var decoded Frame
	if err := DecodeFrameInto(&decoded, encoded, 64<<20, &sc); err != nil {
		t.Fatalf("DecodeFrameInto: %v", err)
	}
	assertFramesEqual(t, &decoded, f)

	// Verify edge PG v3 Text & Binary DataRow transcoder with spec-exact parser.
	var psc PGTranscodeScratch
	for _, fm := range []PGFormat{PGFormatText, PGFormatBinary} {
		fmts := make([]PGFormat, len(f.Cols))
		for i := range fmts {
			fmts[i] = fm
		}
		pgWire, err := TranscodeToPGv3DataRowsInto(nil, &decoded, fmts, &psc)
		if err != nil {
			t.Fatalf("transcode fmt=%d: %v", fm, err)
		}
		parsedRows, err := ParsePGv3DataRows(pgWire, len(f.Cols), func(r int, fields [][]byte, nulls []bool) error {
			for ci := range f.Cols {
				col := &f.Cols[ci]
				wantValid := len(col.Valid) == 0 || col.Valid[r]
				if nulls[ci] != !wantValid {
					return fmt.Errorf("fmt=%d row=%d col=%d null=%v want=%v", fm, r, ci, nulls[ci], !wantValid)
				}
				if !wantValid {
					continue
				}
				switch col.Kind {
				case ColInt64:
					if fm == PGFormatBinary {
						if int64(binary.BigEndian.Uint64(fields[ci])) != col.Ints[r] {
							return fmt.Errorf("bin int mismatch at %d,%d", r, ci)
						}
					} else {
						v, e := strconv.ParseInt(string(fields[ci]), 10, 64)
						if e != nil || v != col.Ints[r] {
							return fmt.Errorf("txt int mismatch at %d,%d", r, ci)
						}
					}
				case ColFloat64:
					if fm == PGFormatBinary {
						if binary.BigEndian.Uint64(fields[ci]) != math.Float64bits(col.Floats[r]) {
							return fmt.Errorf("bin float mismatch at %d,%d", r, ci)
						}
					} else {
						v, e := strconv.ParseFloat(string(fields[ci]), 64)
						if e != nil || v != col.Floats[r] {
							return fmt.Errorf("txt float mismatch at %d,%d", r, ci)
						}
					}
				case ColBool:
					if fm == PGFormatBinary {
						if (fields[ci][0] == 1) != col.Bools[r] {
							return fmt.Errorf("bin bool mismatch")
						}
					} else if (string(fields[ci]) == "t") != col.Bools[r] {
						return fmt.Errorf("txt bool mismatch")
					}
				case ColBytes:
					if !bytes.Equal(fields[ci], col.Bytes[r]) {
						return fmt.Errorf("bytes mismatch at %d,%d", r, ci)
					}
				}
			}
			return nil
		})
		if err != nil || parsedRows != f.Rows {
			t.Fatalf("ParsePGv3DataRows fmt=%d: rows=%d err=%v", fm, parsedRows, err)
		}
	}

	// Empty frame + special float64 bits (-0.0, NaN payload, +-Inf).
	empty := &Frame{Rows: 0, Cols: []Column{{Kind: ColInt64}, {Kind: ColBytes}}}
	eb, err := EncodeFrameInto(nil, empty, EncodeOptions{}, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeFrameInto(&decoded, eb, 1024, &sc); err != nil || decoded.Rows != 0 {
		t.Fatalf("empty decode failed: rows=%d err=%v", decoded.Rows, err)
	}
	nanPayload := math.Float64frombits(0x7ff8000000001234)
	special := &Frame{
		Rows: 4,
		Cols: []Column{
			{Kind: ColFloat64, Floats: []float64{math.Copysign(0, -1), math.Inf(1), math.Inf(-1), nanPayload}},
			{Kind: ColInt64, Ints: []int64{42, 42, 42, 42}},
			{Kind: ColBool, Bools: []bool{true, true, true, true}},
			{Kind: ColBytes, Bytes: [][]byte{{}, {}, {}, {}}},
		},
	}
	sb, err := EncodeFrameInto(nil, special, EncodeOptions{}, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeFrameInto(&decoded, sb, 1024, &sc); err != nil {
		t.Fatal(err)
	}
	assertFramesEqual(t, &decoded, special)
}

func TestVWF1MemLimitAndCorruptionFailClosed(t *testing.T) {
	f := makeMixedFrame(512)
	var sc FrameScratch
	raw, err := EncodeFrameInto(nil, f, EncodeOptions{}, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var dst Frame
	// Strict MemLimitBytes rejects BEFORE decoding payload.
	if err := DecodeFrameInto(&dst, raw, 1024, &sc); !errors.Is(err, ErrFrameMemLimit) {
		t.Fatalf("mem limit: got %v want ErrFrameMemLimit", err)
	}
	// Forged huge estDecodedBytes in header with valid header CRC.
	forged := bytes.Clone(raw)
	binary.LittleEndian.PutUint64(forged[16:24], 1<<40)
	binary.LittleEndian.PutUint32(forged[28:32], storeio.PageChecksum(forged[0:28]))
	if err := DecodeFrameInto(&dst, forged, 64<<20, &sc); !errors.Is(err, ErrFrameMemLimit) {
		t.Fatalf("forged estDecoded: got %v want ErrFrameMemLimit", err)
	}
	// Magic, version, header CRC, body CRC, truncation, trailing byte.
	for _, cut := range []int{0, 4, frameHeaderLen, len(raw) - 1} {
		if err := DecodeFrameInto(&dst, raw[:cut], 64<<20, &sc); !errors.Is(err, ErrFrameCorrupt) {
			t.Fatalf("trunc %d: got %v want ErrFrameCorrupt", cut, err)
		}
	}
	for _, pos := range []int{0, 4, 5, 29, frameHeaderLen + 2, len(raw) - 1} {
		bad := bytes.Clone(raw)
		bad[pos] ^= 0x10
		if err := DecodeFrameInto(&dst, bad, 64<<20, &sc); !errors.Is(err, ErrFrameCorrupt) {
			t.Fatalf("flip pos=%d: got %v want ErrFrameCorrupt", pos, err)
		}
	}
	if err := DecodeFrameInto(&dst, append(bytes.Clone(raw), 0), 64<<20, &sc); !errors.Is(err, ErrFrameCorrupt) {
		t.Fatalf("trailing byte: got %v want ErrFrameCorrupt", err)
	}
}

func TestVWF1ZeroAllocsWarm(t *testing.T) {
	f := makeMixedFrame(4096)
	var sc FrameScratch
	var psc PGTranscodeScratch
	// DisableShred isolates zero-alloc warm decode (GSH1 OpenShredFrame allocates a tiny view).
	opts := EncodeOptions{DisableShred: true}
	enc, err := EncodeFrameInto(nil, f, opts, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var dec Frame
	if err := DecodeFrameInto(&dec, enc, 64<<20, &sc); err != nil {
		t.Fatal(err)
	}
	pgTxt, err := TranscodeToPGv3DataRowsInto(nil, &dec, nil, &psc)
	if err != nil {
		t.Fatal(err)
	}
	binFmts := make([]PGFormat, len(f.Cols))
	for i := range binFmts {
		binFmts[i] = PGFormatBinary
	}
	pgBin, err := TranscodeToPGv3DataRowsInto(nil, &dec, binFmts, &psc)
	if err != nil {
		t.Fatal(err)
	}

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(50, fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", name, a)
		}
	}
	check("EncodeFrameInto", func() {
		enc, err = EncodeFrameInto(enc[:0], f, opts, &sc)
		if err != nil {
			panic(err)
		}
	})
	check("DecodeFrameInto", func() {
		if err := DecodeFrameInto(&dec, enc, 64<<20, &sc); err != nil {
			panic(err)
		}
	})
	check("TranscodePGv3_Text", func() {
		pgTxt, err = TranscodeToPGv3DataRowsInto(pgTxt[:0], &dec, nil, &psc)
		if err != nil {
			panic(err)
		}
	})
	check("TranscodePGv3_Binary", func() {
		pgBin, err = TranscodeToPGv3DataRowsInto(pgBin[:0], &dec, binFmts, &psc)
		if err != nil {
			panic(err)
		}
	})
}

func BenchmarkVWF1VsPGv3_64k(b *testing.B) {
	const rows = 65_536
	f := makeMixedFrame(rows)
	var sc FrameScratch
	var psc PGTranscodeScratch
	binFmts := make([]PGFormat, len(f.Cols))
	for i := range binFmts {
		binFmts[i] = PGFormatBinary
	}

	pgTxt, _ := TranscodeToPGv3DataRowsInto(nil, f, nil, &psc)
	pgBin, _ := TranscodeToPGv3DataRowsInto(nil, f, binFmts, &psc)

	var lz4Comp lz4.Compressor
	lz4Buf := make([]byte, lz4.CompressBlockBound(len(pgTxt)))
	lz4N, _ := lz4Comp.CompressBlock(pgTxt, lz4Buf)
	lz4Buf = lz4Buf[:lz4N]

	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write(pgTxt)
	_ = gw.Close()

	vwf, err := EncodeFrameInto(nil, f, EncodeOptions{DisableShred: true}, &sc)
	if err != nil {
		b.Fatal(err)
	}
	vwfShred, err := EncodeFrameInto(nil, f, EncodeOptions{}, &sc)
	if err != nil {
		b.Fatal(err)
	}
	base := float64(len(pgTxt))
	b.Logf("65,536 rows x 8 cols wire bytes (ratio vs PG v3 Text):")
	b.Logf("  (a) PG v3 Text DataRow   : %7d B (1.00x)", len(pgTxt))
	b.Logf("  (b) PG v3 Binary DataRow : %7d B (%.2fx)", len(pgBin), base/float64(len(pgBin)))
	b.Logf("  (c) PG v3 Text + lz4     : %7d B (%.2fx)", len(lz4Buf), base/float64(len(lz4Buf)))
	b.Logf("  (d) PG v3 Text + gzip    : %7d B (%.2fx)", gzBuf.Len(), base/float64(gzBuf.Len()))
	b.Logf("  (e) VWF1 (0-alloc)       : %7d B (%.2fx) encodings=%v", len(vwf), base/float64(len(vwf)), f.Encodings)
	b.Logf("  (f) VWF1 (+GSH1 shred)   : %7d B (%.2fx)", len(vwfShred), base/float64(len(vwfShred)))

	b.Run("Encode_PGv3_Text", func(b *testing.B) {
		b.SetBytes(int64(len(pgTxt)))
		b.ReportAllocs()
		for range b.N {
			pgTxt, _ = TranscodeToPGv3DataRowsInto(pgTxt[:0], f, nil, &psc)
		}
	})
	b.Run("Encode_PGv3_Binary", func(b *testing.B) {
		b.SetBytes(int64(len(pgTxt)))
		b.ReportAllocs()
		for range b.N {
			pgBin, _ = TranscodeToPGv3DataRowsInto(pgBin[:0], f, binFmts, &psc)
		}
	})
	b.Run("Encode_PGv3_Text_LZ4", func(b *testing.B) {
		dst := make([]byte, lz4.CompressBlockBound(len(pgTxt)))
		var c lz4.Compressor
		b.SetBytes(int64(len(pgTxt)))
		b.ReportAllocs()
		for range b.N {
			_, _ = c.CompressBlock(pgTxt, dst)
		}
	})
	b.Run("Encode_PGv3_Text_Gzip", func(b *testing.B) {
		var tmp bytes.Buffer
		tmp.Grow(gzBuf.Len() + 1024)
		b.SetBytes(int64(len(pgTxt)))
		b.ReportAllocs()
		for range b.N {
			tmp.Reset()
			w := gzip.NewWriter(&tmp)
			_, _ = w.Write(pgTxt)
			_ = w.Close()
		}
	})
	b.Run("Encode_VWF1", func(b *testing.B) {
		b.SetBytes(int64(len(pgTxt)))
		b.ReportAllocs()
		for range b.N {
			vwf, _ = EncodeFrameInto(vwf[:0], f, EncodeOptions{DisableShred: true}, &sc)
		}
	})
	var dec Frame
	_ = DecodeFrameInto(&dec, vwf, 64<<20, &sc)
	b.Run("Decode_VWF1", func(b *testing.B) {
		b.SetBytes(int64(len(pgTxt)))
		b.ReportAllocs()
		for range b.N {
			_ = DecodeFrameInto(&dec, vwf, 64<<20, &sc)
		}
	})
	b.Run("Decode_LZ4", func(b *testing.B) {
		out := make([]byte, len(pgTxt))
		b.SetBytes(int64(len(pgTxt)))
		b.ReportAllocs()
		for range b.N {
			_, _ = lz4.UncompressBlock(lz4Buf, out)
		}
	})
	b.Run("Edge_VWF1_to_PGv3_Text", func(b *testing.B) {
		b.SetBytes(int64(len(pgTxt)))
		b.ReportAllocs()
		for range b.N {
			pgTxt, _ = TranscodeToPGv3DataRowsInto(pgTxt[:0], &dec, nil, &psc)
		}
	})
}

func TestVWF1DictAndPGv3BoundsFailClosed(t *testing.T) {
	var sc FrameScratch
	col := &Column{Kind: ColBytes}
	for _, payload := range [][]byte{
		{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0},
		{1, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0},
	} {
		if err := decodeBytesCol(col, EncDict, payload, 1, 0, &sc); !errors.Is(err, ErrFrameCorrupt) {
			t.Fatalf("EncDict %x: got %v want ErrFrameCorrupt", payload, err)
		}
	}
	if _, err := ParsePGv3DataRows(nil, -1, nil); !errors.Is(err, ErrFrameInvalid) {
		t.Fatalf("negative wantCols: got %v want ErrFrameInvalid", err)
	}
	if _, err := ParsePGv3DataRows([]byte{'D', 0xff, 0xff, 0xff, 0xff, 0, 1}, 1, nil); !errors.Is(err, ErrFrameCorrupt) {
		t.Fatalf("overflow msgLen: got %v want ErrFrameCorrupt", err)
	}
	badFrame := &Frame{Rows: 2, Cols: []Column{{Kind: ColInt64, Ints: []int64{1}}}}
	if _, err := TranscodeToPGv3DataRowsInto(nil, badFrame, nil, nil); !errors.Is(err, ErrFrameInvalid) {
		t.Fatalf("short col: got %v want ErrFrameInvalid", err)
	}
	if _, err := TranscodeToPGv3DataRowsInto(nil, &Frame{Rows: -1}, nil, nil); !errors.Is(err, ErrFrameInvalid) {
		t.Fatalf("negative rows: got %v want ErrFrameInvalid", err)
	}
	shredVals := make([][]byte, 16)
	for i := range shredVals {
		shredVals[i] = []byte("prefix-template-value-0123456789")
	}
	shredPayload := codec.MarshalShredInto(nil, shredVals)
	if err := decodeBytesCol(col, EncShred, shredPayload, len(shredVals), 32, &sc); !errors.Is(err, ErrFrameMemLimit) {
		t.Fatalf("EncShred over mem limit: got %v want ErrFrameMemLimit", err)
	}
}
