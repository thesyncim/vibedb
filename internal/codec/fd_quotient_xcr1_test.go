package codec

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/crc32c"
)

func TestIntDictionaryReuse(t *testing.T) {
	var d intDictionary
	d.reset(1)
	// Force multiple resizes, including key zero and dictionary code zero.
	for i := range 256 {
		key := int64(i - 128)
		if code, added := d.getOrInsert(key, uint32(i)); !added || code != uint32(i) {
			t.Fatalf("insert %d got code %d, added=%v", key, code, added)
		}
	}
	for i := range 256 {
		key := int64(i - 128)
		if code, added := d.getOrInsert(key, 999); added || code != uint32(i) {
			t.Fatalf("lookup %d got code %d, added=%v", key, code, added)
		}
	}

	// Reuse the storage for pairs. Both halves of the key distinguish pairs.
	d.reset(1)
	for pass := uint32(1); pass <= 2; pass++ {
		for i := range uint32(1024) {
			if count := d.incPair(i/32, i%32); count != pass {
				t.Fatalf("pair %d count %d, want %d", i, count, pass)
			}
		}
	}
}

func buildCorrelatedXCR1Table(rows int, withNulls bool) ([]XCR1Column, int) {
	rng := rand.New(rand.NewPCG(20261223, 991))

	cities := make([][]byte, 200)
	countries := make([][]byte, 200)
	regions := make([][]byte, 200)
	countryNames := []string{
		"UnitedStates", "Germany", "Japan", "Brazil", "Canada",
		"France", "UnitedKingdom", "Australia", "India", "Netherlands",
		"Sweden", "Singapore", "Spain", "Italy", "SouthKorea",
		"Poland", "Mexico", "Norway", "Switzerland", "Portugal",
	}
	regionNames := []string{"NA", "EMEA", "APAC", "LATAM"}
	for i := range 200 {
		cities[i] = fmt.Appendf(nil, "city-%03d-metropolis", i)
		ci := i % len(countryNames)
		countries[i] = []byte(countryNames[ci])
		regions[i] = []byte(regionNames[ci%len(regionNames)])
	}

	merchants := make([][]byte, 500)
	categories := make([][]byte, 500)
	catNames := []string{
		"electronics", "groceries", "apparel", "hardware", "software",
		"travel", "health", "books", "home_goods", "automotive",
	}
	for i := range 500 {
		merchants[i] = fmt.Appendf(nil, "merchant-acct-%04d", i)
		categories[i] = []byte(catNames[i%len(catNames)])
	}

	endpoints := make([][]byte, 64)
	baseStatus := make([]int64, 64)
	for i := range 64 {
		endpoints[i] = fmt.Appendf(nil, "/api/v1/resource-%02d/items", i)
		baseStatus[i] = 200
		if i%16 == 15 {
			baseStatus[i] = 204
		}
	}

	modalPrices := make([]int64, 1000)
	for i := range 1000 {
		modalPrices[i] = 1000 + int64(i)*37
	}

	cityCol := make([][]byte, rows)
	countryCol := make([][]byte, rows)
	regionCol := make([][]byte, rows)
	merchantCol := make([][]byte, rows)
	categoryCol := make([][]byte, rows)
	skuCol := make([]int64, rows)
	priceCol := make([]int64, rows)
	epCol := make([][]byte, rows)
	statusCol := make([]int64, rows)

	rawBytes := 0
	for i := range rows {
		cIdx := rng.IntN(200)
		cityCol[i] = cities[cIdx]
		countryCol[i] = countries[cIdx]
		regionCol[i] = regions[cIdx]

		mIdx := rng.IntN(500)
		merchantCol[i] = merchants[mIdx]
		if rng.IntN(100) == 0 { // 1% noisy FD
			categoryCol[i] = []byte(catNames[rng.IntN(len(catNames))])
		} else {
			categoryCol[i] = categories[mIdx]
		}

		sku := int64(rng.IntN(1000))
		skuCol[i] = sku
		if rng.IntN(20) == 0 { // 5% noisy numeric near-FD
			priceCol[i] = modalPrices[sku] + int64(rng.IntN(17)-8)
		} else {
			priceCol[i] = modalPrices[sku]
		}

		eIdx := rng.IntN(64)
		epCol[i] = endpoints[eIdx]
		if rng.IntN(100) == 0 { // 1% noisy FD
			statusCol[i] = 500
		} else {
			statusCol[i] = baseStatus[eIdx]
		}

		rawBytes += len(cityCol[i]) + len(countryCol[i]) + len(regionCol[i]) +
			len(merchantCol[i]) + len(categoryCol[i]) + len(epCol[i]) + 24
	}

	var catNulls, priceNulls []byte
	if withNulls {
		nb := (rows + 7) >> 3
		catNulls = make([]byte, nb)
		priceNulls = make([]byte, nb)
		for i := range rows {
			if i%97 == 0 {
				catNulls[i>>3] |= 1 << uint(i&7)
			}
			if i%131 == 0 {
				priceNulls[i>>3] |= 1 << uint(i&7)
			}
		}
	}

	cols := []XCR1Column{
		{Kind: XCR1Bytes, Bytes: cityCol},
		{Kind: XCR1Bytes, Bytes: countryCol},
		{Kind: XCR1Bytes, Bytes: regionCol},
		{Kind: XCR1Bytes, Bytes: merchantCol},
		{Kind: XCR1Bytes, Bytes: categoryCol, Nulls: catNulls},
		{Kind: XCR1Int64, Ints: skuCol},
		{Kind: XCR1Int64, Ints: priceCol, Nulls: priceNulls},
		{Kind: XCR1Bytes, Bytes: epCol},
		{Kind: XCR1Int64, Ints: statusCol},
	}
	return cols, rawBytes
}

func serializeRowMajorForBaseline(cols []XCR1Column) []byte {
	rows := colRowCount(cols[0])
	var buf bytes.Buffer
	var tmp [8]byte
	for i := range rows {
		for ci := range cols {
			c := &cols[ci]
			if c.Kind == XCR1Bytes {
				b := c.Bytes[i]
				binary.LittleEndian.PutUint32(tmp[:4], uint32(len(b)))
				buf.Write(tmp[:4])
				buf.Write(b)
			} else {
				binary.LittleEndian.PutUint64(tmp[:8], uint64(c.Ints[i]))
				buf.Write(tmp[:8])
			}
		}
	}
	return buf.Bytes()
}

func serializeColumnMajorForBaseline(cols []XCR1Column) []byte {
	rows := colRowCount(cols[0])
	var buf bytes.Buffer
	var tmp [8]byte
	for ci := range cols {
		c := &cols[ci]
		if c.Kind == XCR1Bytes {
			for i := range rows {
				b := c.Bytes[i]
				binary.LittleEndian.PutUint32(tmp[:4], uint32(len(b)))
				buf.Write(tmp[:4])
				buf.Write(b)
			}
		} else {
			for i := range rows {
				binary.LittleEndian.PutUint64(tmp[:8], uint64(c.Ints[i]))
				buf.Write(tmp[:8])
			}
		}
	}
	return buf.Bytes()
}

func assertDecodedEquals(t *testing.T, want []XCR1Column, got *XCR1Decoded) {
	t.Helper()
	rows := colRowCount(want[0])
	if got.Rows != rows || got.Cols != len(want) {
		t.Fatalf("shape got (%d,%d) want (%d,%d)", got.Rows, got.Cols, rows, len(want))
	}
	for ci := range want {
		wc := &want[ci]
		hasNulls := hasAnyNull(wc.Nulls)
		if hasNulls {
			if !bytes.Equal(got.NullsData[ci], wc.Nulls) {
				t.Fatalf("col %d nulls mismatch", ci)
			}
		}
		if wc.Kind == XCR1Bytes {
			for r := range rows {
				if hasNulls && isNullAt(wc.Nulls, r) {
					continue
				}
				if !bytes.Equal(got.BytesData[ci][r], wc.Bytes[r]) {
					t.Fatalf("col %d row %d bytes mismatch: got %q want %q", ci, r, got.BytesData[ci][r], wc.Bytes[r])
				}
			}
		} else {
			for r := range rows {
				if hasNulls && isNullAt(wc.Nulls, r) {
					continue
				}
				if got.IntsData[ci][r] != wc.Ints[r] {
					t.Fatalf("col %d row %d int mismatch: got %d want %d", ci, r, got.IntsData[ci][r], wc.Ints[r])
				}
			}
		}
	}
}

func TestXCR1CorrelatedTableParityAndRatios(t *testing.T) {
	const rows = 65536
	for _, withNulls := range []bool{false, true} {
		name := "non_null"
		if withNulls {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			cols, rawBytes := buildCorrelatedXCR1Table(rows, withNulls)
			var sc XCR1Scratch
			t0 := time.Now()
			frame, err := EncodeXCR1Into(nil, cols, &sc)
			encDur := time.Since(t0)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}

			var dec XCR1Decoded
			t1 := time.Now()
			if err := DecodeXCR1Into(&dec, frame, &sc); err != nil {
				_, _, ms, perr := ParseXCR1Header(frame, nil)
				t.Logf("parse err=%v", perr)
				for i, m := range ms {
					t.Logf("  meta[%d] kind=%d mode=%d parent=%d hasNulls=%v payLen=%d", i, m.Kind, m.Mode, m.Parent, m.HasNulls, m.PayloadLen)
				}
				t.Fatalf("decode: %v", err)
			}
			decDur := time.Since(t1)
			assertDecodedEquals(t, cols, &dec)

			// Verify modes discovered include FDCat and FDIntResidual.
			var hasFDCat, hasFDRes bool
			for ci := range cols {
				t.Logf("  col %d: kind=%d mode=%d parent=%d", ci, dec.Kinds[ci], dec.Modes[ci], dec.Parents[ci])
				if dec.Modes[ci] == XCR1ModeFDCat {
					hasFDCat = true
				}
				if dec.Modes[ci] == XCR1ModeFDIntResidual {
					hasFDRes = true
				}
			}
			if !hasFDCat {
				t.Fatal("expected at least one XCR1ModeFDCat column")
			}
			if !hasFDRes {
				t.Fatal("expected at least one XCR1ModeFDIntResidual column")
			}

			// Verify point-read parity across all columns and sampled rows.
			sampleRows := []int{0, 1, 97, 131, 512, 12345, rows - 1}
			for ci := range cols {
				for _, r := range sampleRows {
					b, v, isNull, err := DecodeXCR1RowAt(frame, ci, r, &sc)
					if err != nil {
						t.Fatalf("point read (%d,%d): %v", ci, r, err)
					}
					wantNull := len(cols[ci].Nulls) > 0 && isNullAt(cols[ci].Nulls, r)
					if isNull != wantNull {
						t.Fatalf("point read (%d,%d) null=%v want=%v", ci, r, isNull, wantNull)
					}
					if isNull {
						continue
					}
					if cols[ci].Kind == XCR1Bytes {
						if !bytes.Equal(b, cols[ci].Bytes[r]) {
							t.Fatalf("point read (%d,%d) bytes mismatch", ci, r)
						}
					} else if v != cols[ci].Ints[r] {
						t.Fatalf("point read (%d,%d) int=%d want=%d", ci, r, v, cols[ci].Ints[r])
					}
				}
			}

			// Baseline comparisons against gzip and LZ4 (both row-major and column-major).
			if !withNulls {
				rowBlob := serializeRowMajorForBaseline(cols)
				colBlob := serializeColumnMajorForBaseline(cols)

				var gzRow, gzCol bytes.Buffer
				w, _ := gzip.NewWriterLevel(&gzRow, gzip.DefaultCompression)
				_, _ = w.Write(rowBlob)
				_ = w.Close()
				w, _ = gzip.NewWriterLevel(&gzCol, gzip.DefaultCompression)
				_, _ = w.Write(colBlob)
				_ = w.Close()

				lzRowBuf := make([]byte, lz4.CompressBlockBound(len(rowBlob)))
				var lzComp lz4.Compressor
				lzRowN, _ := lzComp.CompressBlock(rowBlob, lzRowBuf)
				lzColBuf := make([]byte, lz4.CompressBlockBound(len(colBlob)))
				lzColN, _ := lzComp.CompressBlock(colBlob, lzColBuf)

				rawMB := float64(rawBytes) / (1024 * 1024)
				t.Logf("65k correlated (%dB raw, %.2f MB):\n  XCR1:    %dB (%.2fx vs raw, enc=%.1f MB/s, dec=%.1f MB/s)\n  gzipRow: %dB (%.2fx vs raw, XCR1 is %.2fx smaller)\n  gzipCol: %dB (%.2fx vs raw, XCR1 is %.2fx smaller)\n  lz4Row:  %dB (%.2fx vs raw, XCR1 is %.2fx smaller)\n  lz4Col:  %dB (%.2fx vs raw, XCR1 is %.2fx smaller)",
					rawBytes, rawMB,
					len(frame), float64(rawBytes)/float64(len(frame)), rawMB/encDur.Seconds(), rawMB/decDur.Seconds(),
					gzRow.Len(), float64(rawBytes)/float64(gzRow.Len()), float64(gzRow.Len())/float64(len(frame)),
					gzCol.Len(), float64(rawBytes)/float64(gzCol.Len()), float64(gzCol.Len())/float64(len(frame)),
					lzRowN, float64(rawBytes)/float64(lzRowN), float64(lzRowN)/float64(len(frame)),
					lzColN, float64(rawBytes)/float64(lzColN), float64(lzColN)/float64(len(frame)))
			}
		})
	}
}

func TestXCR1RandomSHA256NonExpansion(t *testing.T) {
	const rows = 4096
	hashes := make([][]byte, rows)
	for i := range rows {
		sum := sha256.Sum256(fmt.Appendf(nil, "random-block-%d", i))
		b := make([]byte, 32)
		copy(b, sum[:])
		hashes[i] = b
	}
	cols := []XCR1Column{{Kind: XCR1Bytes, Bytes: hashes}}
	var sc XCR1Scratch
	frame, err := EncodeXCR1Into(nil, cols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	rawBytes := rows * 32
	ratio := float64(len(frame)) / float64(rawBytes)
	t.Logf("random SHA256: raw=%dB xcr1=%dB expansion=%.4fx (overhead=%dB)", rawBytes, len(frame), ratio, len(frame)-rawBytes)
	if ratio > 1.001 {
		t.Fatalf("unexpected expansion on random SHA256: %.4fx", ratio)
	}
	var dec XCR1Decoded
	if err := DecodeXCR1Into(&dec, frame, &sc); err != nil {
		t.Fatal(err)
	}
	assertDecodedEquals(t, cols, &dec)
	if dec.Modes[0] != XCR1ModeRaw {
		t.Fatalf("expected XCR1ModeRaw on SHA256, got %d", dec.Modes[0])
	}
	// Verify O(1) point read on raw fixed-length column.
	got, _, _, err := DecodeXCR1RowAt(frame, 0, 1234, &sc)
	if err != nil || !bytes.Equal(got, hashes[1234]) {
		t.Fatalf("SHA256 point read failed: err=%v", err)
	}
}

func TestXCR1FailClosedCorruption(t *testing.T) {
	cols, _ := buildCorrelatedXCR1Table(256, true)
	var sc XCR1Scratch
	frame, err := EncodeXCR1Into(nil, cols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var dec XCR1Decoded

	// 1. Every truncation length.
	for cut := 0; cut < len(frame); cut += 17 {
		if err := DecodeXCR1Into(&dec, frame[:cut], &sc); err == nil {
			t.Fatalf("truncation at %d accepted", cut)
		}
	}
	// 2. Trailing garbage.
	withTail := append(append([]byte(nil), frame...), 0)
	if err := DecodeXCR1Into(&dec, withTail, &sc); err == nil {
		t.Fatal("trailing garbage accepted")
	}
	// 3. Bad magic / version / flags.
	for _, tc := range []struct {
		off int
		val byte
	}{
		{0, 'Z'},
		{4, 2},
		{5, 1},
	} {
		bad := append([]byte(nil), frame...)
		bad[tc.off] = tc.val
		binary.LittleEndian.PutUint32(bad[16:20], crc32c.Checksum(bad[0:16]))
		if err := DecodeXCR1Into(&dec, bad, &sc); err == nil {
			t.Fatalf("bad header byte at %d accepted", tc.off)
		}
	}
	// 4. Bit flips in header and body.
	for _, off := range []int{7, 19, 24, len(frame) / 2, len(frame) - 1} {
		bad := append([]byte(nil), frame...)
		bad[off] ^= 0x01
		if err := DecodeXCR1Into(&dec, bad, &sc); err == nil {
			t.Fatalf("bit flip at %d accepted", off)
		}
	}
	// 5. Corrupt parent index >= colIdx (re-sealed CRCs).
	badParent := append([]byte(nil), frame...)
	// Column 0 header starts at offset 20; parentCol is at offset 23..24.
	binary.LittleEndian.PutUint16(badParent[23:25], 0)
	bodyEnd := len(badParent) - 4
	binary.LittleEndian.PutUint32(badParent[bodyEnd:], crc32c.Checksum(badParent[20:bodyEnd]))
	if err := DecodeXCR1Into(&dec, badParent, &sc); err == nil {
		t.Fatal("self-parent cycle accepted")
	}
	// 6. Out-of-range point reads.
	if _, _, _, err := DecodeXCR1RowAt(frame, -1, 0, &sc); err == nil {
		t.Fatal("negative colIdx accepted")
	}
	if _, _, _, err := DecodeXCR1RowAt(frame, len(cols), 0, &sc); err == nil {
		t.Fatal("overflow colIdx accepted")
	}
	if _, _, _, err := DecodeXCR1RowAt(frame, 0, 256, &sc); err == nil {
		t.Fatal("overflow rowIdx accepted")
	}
}

func TestXCR1ZeroAllocsWarm(t *testing.T) {
	cols, _ := buildCorrelatedXCR1Table(1024, true)
	var sc XCR1Scratch
	var frame []byte
	var dec XCR1Decoded

	// Warm twice so all scratch buffers reach steady capacity.
	var err error
	for range 2 {
		frame, err = EncodeXCR1Into(frame[:0], cols, &sc)
		if err != nil {
			t.Fatal(err)
		}
		if err := DecodeXCR1Into(&dec, frame, &sc); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := DecodeXCR1RowAt(frame, 4, 512, &sc); err != nil {
			t.Fatal(err)
		}
	}

	if a := testing.AllocsPerRun(50, func() {
		var e error
		frame, e = EncodeXCR1Into(frame[:0], cols, &sc)
		if e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("EncodeXCR1Into allocs=%.2f want 0", a)
	}

	if a := testing.AllocsPerRun(50, func() {
		if e := DecodeXCR1Into(&dec, frame, &sc); e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("DecodeXCR1Into allocs=%.2f want 0", a)
	}

	if a := testing.AllocsPerRun(50, func() {
		if _, _, _, e := DecodeXCR1RowAt(frame, 4, 512, &sc); e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("DecodeXCR1RowAt allocs=%.2f want 0", a)
	}
}

func BenchmarkXCR1(b *testing.B) {
	cols, rawBytes := buildCorrelatedXCR1Table(65536, false)
	var sc XCR1Scratch
	frame, err := EncodeXCR1Into(nil, cols, &sc)
	if err != nil {
		b.Fatal(err)
	}
	var dec XCR1Decoded
	if err := DecodeXCR1Into(&dec, frame, &sc); err != nil {
		b.Fatal(err)
	}

	b.Run("Encode65k", func(b *testing.B) {
		b.SetBytes(int64(rawBytes))
		b.ReportAllocs()
		for range b.N {
			var e error
			frame, e = EncodeXCR1Into(frame[:0], cols, &sc)
			if e != nil {
				b.Fatal(e)
			}
		}
	})

	b.Run("Decode65k", func(b *testing.B) {
		b.SetBytes(int64(rawBytes))
		b.ReportAllocs()
		for range b.N {
			if e := DecodeXCR1Into(&dec, frame, &sc); e != nil {
				b.Fatal(e)
			}
		}
	})
}
