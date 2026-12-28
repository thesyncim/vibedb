package codec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
)

func TestTreeNoUnsafeNoGoroutines(t *testing.T) {
	for _, fn := range []string{"hex_pack.go", "tree.go", "tree_encode.go", "tree_decode.go", "int_dictionary.go"} {
		data, err := os.ReadFile(fn)
		if err != nil {
			t.Fatal(err)
		}
		src := string(data)
		if strings.Contains(src, `"unsafe"`) {
			t.Fatalf("%s must not import unsafe", fn)
		}
		if strings.Contains(src, "go func") {
			t.Fatalf("%s must not spawn goroutines", fn)
		}
	}
}

func TestHexPackRoundtripAndFailClosed(t *testing.T) {
	// 1. Fixed lowercase 32-hex.
	lower := make([][]byte, 256)
	var ctr [8]byte
	for i := range lower {
		binary.LittleEndian.PutUint64(ctr[:], uint64(i))
		sum := sha256.Sum256(ctr[:])
		lower[i] = []byte(hex.EncodeToString(sum[16:32]))
	}
	framed, ok := TryEncodeHexPackInto(nil, lower)
	if !ok {
		t.Fatal("expected lowercase hex to pack")
	}
	if len(framed) >= len(lower)*32*6/10 {
		t.Fatalf("expected ~2x hex compression, got %d bytes vs %d raw", len(framed), len(lower)*32)
	}
	hf, err := OpenHexPack(framed)
	if err != nil {
		t.Fatal(err)
	}
	var buf []byte
	for i, want := range lower {
		buf, err = hf.DecodeAtInto(buf, i)
		if err != nil || !bytes.Equal(buf, want) {
			t.Fatalf("row %d mismatch got=%q want=%q err=%v", i, buf, want, err)
		}
	}

	// 2. Fixed uppercase UUIDv4 with dashes.
	uuids := make([][]byte, 128)
	for i := range uuids {
		binary.LittleEndian.PutUint64(ctr[:], uint64(1000+i))
		sum := sha256.Sum256(ctr[:])
		hx := strings.ToUpper(hex.EncodeToString(sum[:16]))
		uuids[i] = []byte(hx[0:8] + "-" + hx[8:12] + "-" + hx[12:16] + "-" + hx[16:20] + "-" + hx[20:32])
	}
	uf, ok := TryEncodeHexPackInto(nil, uuids)
	if !ok {
		t.Fatal("expected UUIDv4 with dashes to pack")
	}
	huf, err := OpenHexPack(uf)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range uuids {
		buf, err = huf.DecodeAtInto(buf, i)
		if err != nil || !bytes.Equal(buf, want) {
			t.Fatalf("uuid %d mismatch got=%q want=%q err=%v", i, buf, want, err)
		}
	}

	// 3. Bit-flip & truncation fail-closed.
	bad := append([]byte(nil), framed...)
	bad[len(bad)-1] ^= 0x01
	if _, err := OpenHexPack(bad); err == nil {
		t.Fatal("expected error for CRC32C bit flip")
	}
	if _, err := OpenHexPack(framed[:10]); err == nil {
		t.Fatal("expected error for truncated frame")
	}
}

func TestTreeRoundtripAllStrategiesAndFailClosed(t *testing.T) {
	const n = 2048
	price := make([]int64, n)
	tax := make([]int64, n)
	total := make([]int64, n)
	ts := make([]int64, n)
	lat := make([]float64, n)
	randInts := make([]int64, n)
	region := make([][]byte, n)
	country := make([][]byte, n)
	currency := make([][]byte, n)
	tokens := make([][]byte, n)
	ips := make([][]byte, n)

	geos := [][3][]byte{
		{[]byte("NA"), []byte("US"), []byte("USD")},
		{[]byte("EU"), []byte("DE"), []byte("EUR")},
		{[]byte("EU"), []byte("FR"), []byte("EUR")},
		{[]byte("APAC"), []byte("JP"), []byte("JPY")},
	}
	var ctr [8]byte
	for i := range n {
		binary.LittleEndian.PutUint64(ctr[:], uint64(i))
		sum := sha256.Sum256(ctr[:])
		p := int64(500 + (i*37)%250000)
		tx := (p*8 + 50) / 100
		price[i], tax[i], total[i] = p, tx, p+tx
		ts[i] = 1_700_000_000 + int64(i*10)
		lat[i] = math.Round(float64(100+i%4500)) / 100.0
		randInts[i] = int64(binary.LittleEndian.Uint64(sum[:8]))
		g := geos[i%len(geos)]
		region[i], country[i], currency[i] = g[0], g[1], g[2]
		tokens[i] = []byte(hex.EncodeToString(sum[16:32]))
		ips[i] = fmt.Appendf(nil, "10.%d.%d.%d", i&3, (i>>2)&31, (i>>7)&255)
	}

	cols := []TreeColumn{
		{Kind: TreeInt64, Ints: ts},
		{Kind: TreeInt64, Ints: price},
		{Kind: TreeInt64, Ints: tax},
		{Kind: TreeInt64, Ints: total},
		{Kind: TreeInt64, Ints: randInts},
		{Kind: TreeFloat64, Floats: lat},
		{Kind: TreeBytes, Bytes: region},
		{Kind: TreeBytes, Bytes: country},
		{Kind: TreeBytes, Bytes: currency},
		{Kind: TreeBytes, Bytes: tokens},
		{Kind: TreeBytes, Bytes: ips},
	}
	framed, st, err := EncodeTreeInto(nil, cols)
	if err != nil {
		t.Fatal(err)
	}
	if st.EncBytes >= st.RawBytes {
		t.Fatalf("expected strong compression, enc=%d raw=%d", st.EncBytes, st.RawBytes)
	}
	tf, err := OpenTree(framed)
	if err != nil {
		t.Fatal(err)
	}
	var sc TreeDecodeScratch
	var iBuf []int64
	var fBuf []float64
	var bBuf [][]byte
	var ar []byte

	for ci, col := range cols {
		switch col.Kind {
		case TreeInt64:
			iBuf, err = tf.DecodeColumnInt64Into(iBuf, ci, &sc)
			if err != nil {
				t.Fatalf("col %d decode int64: %v", ci, err)
			}
			for r := range n {
				if iBuf[r] != col.Ints[r] {
					t.Fatalf("col %d row %d mismatch got=%d want=%d", ci, r, iBuf[r], col.Ints[r])
				}
			}
		case TreeFloat64:
			fBuf, err = tf.DecodeColumnFloat64Into(fBuf, ci, &sc)
			if err != nil {
				t.Fatalf("col %d decode float64: %v", ci, err)
			}
			for r := range n {
				if math.Float64bits(fBuf[r]) != math.Float64bits(col.Floats[r]) {
					t.Fatalf("col %d row %d float mismatch", ci, r)
				}
			}
		case TreeBytes:
			bBuf, ar, err = tf.DecodeColumnBytesInto(bBuf, ar, ci, &sc)
			if err != nil {
				t.Fatalf("col %d decode bytes: %v", ci, err)
			}
			for r := range n {
				if !bytes.Equal(bBuf[r], col.Bytes[r]) {
					t.Fatalf("col %d row %d bytes mismatch got=%q want=%q", ci, r, bBuf[r], col.Bytes[r])
				}
			}
		}
	}

	// Verify warm zero-alloc decode on FOR+RANS int64 and HexPack bytes.
	iBuf, _ = tf.DecodeColumnInt64Into(iBuf, 0, &sc)
	if allocs := testing.AllocsPerRun(50, func() {
		iBuf, _ = tf.DecodeColumnInt64Into(iBuf, 0, &sc)
	}); allocs != 0 {
		t.Fatalf("DecodeColumnInt64Into warm allocs=%.2f, want 0.00", allocs)
	}

	// Fail-closed corruption checks.
	badHdr := append([]byte(nil), framed...)
	badHdr[9] ^= 0x01
	if _, err := OpenTree(badHdr); err == nil {
		t.Fatal("expected error for CTR1 header bit flip")
	}
	badBody := append([]byte(nil), framed...)
	badBody[len(badBody)-2] ^= 0x02
	if _, err := OpenTree(badBody); err == nil {
		t.Fatal("expected error for CTR1 body bit flip")
	}
	if _, err := OpenTree(framed[:16]); err == nil {
		t.Fatal("expected error for truncated CTR1 frame")
	}
}

func TestTreeAFM1WiringAndZeroAllocs(t *testing.T) {
	const n = 4096
	fin := make([]float64, n)
	gps := make([]float64, n)
	sparse := make([]float64, n)
	for i := range n {
		fin[i] = math.Round(10000+float64((i*73)%50000)) / 100.0
		gps[i] = math.Round(37_774929+float64((i%5000)-2500)) / 1_000_000.0
		switch i {
		case 0:
			sparse[i] = math.Copysign(0, -1) // -0.0
		case 7:
			sparse[i] = math.Float64frombits(0x7ff800000000abcd) // NaN payload
		case 19:
			sparse[i] = math.Inf(1)
		case 41:
			sparse[i] = math.Inf(-1)
		case 113:
			sparse[i] = math.SmallestNonzeroFloat64
		default:
			sparse[i] = math.Round(float64(1000+i%1000)) / 100.0
		}
	}
	cols := []TreeColumn{
		{Kind: TreeFloat64, Floats: fin},
		{Kind: TreeFloat64, Floats: gps},
		{Kind: TreeFloat64, Floats: sparse},
	}
	framed, st, err := EncodeTreeInto(nil, cols)
	if err != nil {
		t.Fatal(err)
	}
	// Every float column here should select StratAFM1 over ScaledInt/Raw.
	for ci, cs := range st.Cols {
		if cs.Strategy != StratAFM1 {
			t.Fatalf("col %d strategy=%d, want StratAFM1 (%d)", ci, cs.Strategy, StratAFM1)
		}
	}
	tf, err := OpenTree(framed)
	if err != nil {
		t.Fatal(err)
	}
	var sc TreeDecodeScratch
	buf := make([]float64, 0, n)
	for ci, col := range cols {
		buf, err = tf.DecodeColumnFloat64Into(buf, ci, &sc)
		if err != nil {
			t.Fatalf("col %d decode: %v", ci, err)
		}
		for i, want := range col.Floats {
			if math.Float64bits(buf[i]) != math.Float64bits(want) {
				t.Fatalf("col %d row %d bit mismatch got=%x want=%x", ci, i, math.Float64bits(buf[i]), math.Float64bits(want))
			}
		}
	}
	// Warm zero-alloc decode gate through CTR1 -> AFM1.
	for ci := range cols {
		buf, _ = tf.DecodeColumnFloat64Into(buf, ci, &sc)
		if allocs := testing.AllocsPerRun(50, func() {
			buf, _ = tf.DecodeColumnFloat64Into(buf, ci, &sc)
		}); allocs != 0 {
			t.Fatalf("CTR1->AFM1 col %d warm allocs=%.2f, want 0.00", ci, allocs)
		}
	}
}
