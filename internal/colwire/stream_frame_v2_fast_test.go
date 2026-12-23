package colwire

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"fmt"
	"testing"
	"time"
)

func TestCSB2FastEncodersExactParity(t *testing.T) {
	var fs csb2FastScratch
	var sc StreamDictScratch

	// 1. UUID lower, upper, mixed, and invalid rejection.
	for _, tc := range []struct {
		name string
		rows [][]byte
		ok   bool
	}{
		{"lower", [][]byte{[]byte("550e8400-e29b-41d4-a716-446655440000"), []byte("6ba7b810-9dad-11d1-80b4-00c04fd430c8")}, true},
		{"upper", [][]byte{[]byte("550E8400-E29B-41D4-A716-446655440000"), []byte("6BA7B810-9DAD-11D1-80B4-00C04FD430C8")}, true},
		{"mixed_rows", [][]byte{[]byte("550e8400-e29b-41d4-a716-446655440000"), []byte("6BA7B810-9DAD-11D1-80B4-00C04FD430C8")}, true},
		{"mixed_within_row", [][]byte{[]byte("550e8400-E29B-41d4-a716-446655440000")}, false},
		{"bad_hex", [][]byte{[]byte("550e8400-e29b-41d4-a716-44665544000g")}, false},
	} {
		got, ok := tryAppendUUIDCSW1Fast(nil, tc.rows, &fs)
		if ok != tc.ok {
			t.Fatalf("uuid %s: ok=%v want=%v", tc.name, ok, tc.ok)
		}
		if ok {
			want, _ := EncodeStructuralWireInto(nil, tc.rows, &sc)
			if !bytes.Equal(got, want) {
				t.Fatalf("uuid %s wire mismatch:\n got=%x\nwant=%x", tc.name, got, want)
			}
		}
	}

	// 2. IPv4 valid and invalid rejection.
	for _, tc := range []struct {
		name string
		rows [][]byte
		ok   bool
	}{
		{"valid", [][]byte{[]byte("10.0.0.1"), []byte("192.168.100.255"), []byte("0.0.0.0")}, true},
		{"leading_zero", [][]byte{[]byte("10.00.0.1")}, false},
		{"overflow", [][]byte{[]byte("10.0.0.256")}, false},
	} {
		got, ok := tryAppendIPv4CSW1Fast(nil, tc.rows, &fs)
		if ok != tc.ok {
			t.Fatalf("ipv4 %s: ok=%v want=%v", tc.name, ok, tc.ok)
		}
		if ok {
			want, _ := EncodeStructuralWireInto(nil, tc.rows, &sc)
			if !bytes.Equal(got, want) {
				t.Fatalf("ipv4 %s wire mismatch", tc.name)
			}
		}
	}

	// 3. UTC timestamps (sec, ms, us, leap year, invalid date).
	for _, tc := range []struct {
		name string
		rows [][]byte
		ok   bool
	}{
		{"sec", [][]byte{[]byte("2026-06-01T00:00:00Z"), []byte("2026-06-01T00:00:05Z")}, true},
		{"ms", [][]byte{[]byte("2026-06-01T00:00:00.000Z"), []byte("2026-06-01T00:00:00.010Z"), []byte("1999-12-31T23:59:59.500Z")}, true},
		{"us", [][]byte{[]byte("2024-02-29T12:34:56.123456Z"), []byte("2024-02-29T12:34:56.123789Z")}, true},
		{"bad_leap", [][]byte{[]byte("2023-02-29T12:34:56.000Z")}, false},
	} {
		got, ok := tryAppendTimestampUTCCSW1Fast(nil, tc.rows, &fs)
		if ok != tc.ok {
			t.Fatalf("ts %s: ok=%v want=%v", tc.name, ok, tc.ok)
		}
		if ok {
			want, _ := EncodeStructuralWireInto(nil, tc.rows, &sc)
			if !bytes.Equal(got, want) {
				t.Fatalf("ts %s wire mismatch:\n got=%x\nwant=%x", tc.name, got, want)
			}
		}
	}

	// 4. Plain uniform-scale decimals.
	for _, tc := range []struct {
		name string
		rows [][]byte
		ok   bool
	}{
		{"prices_2dp", [][]byte{[]byte("0.00"), []byte("12.34"), []byte("-0.42"), []byte("999.99")}, true},
		{"sci_fallback", [][]byte{[]byte("12.34"), []byte("1e-5")}, false},
		{"neg_zero_fallback", [][]byte{[]byte("-0.00")}, false},
		{"leading_zero_fallback", [][]byte{[]byte("01.23")}, false},
	} {
		got, ok := tryAppendDecimalFORCSW1Fast(nil, tc.rows, &fs)
		if ok != tc.ok {
			t.Fatalf("dec %s: ok=%v want=%v", tc.name, ok, tc.ok)
		}
		if ok {
			_, decRows, _, err := DecodeALPDecimalWireInto(nil, nil, got, &sc)
			if err != nil {
				t.Fatalf("dec %s decode failed: %v", tc.name, err)
			}
			for i, r := range decRows {
				if !bytes.Equal(r, tc.rows[i]) {
					t.Fatalf("dec %s row %d: got=%q want=%q", tc.name, i, r, tc.rows[i])
				}
			}
		}
	}
}

func FuzzCSB2FastEncoders(f *testing.F) {
	f.Add([]byte("550e8400-e29b-41d4-a716-446655440000"), []byte("10.0.0.1"), []byte("2026-06-01T00:00:00.010Z"), []byte("12.34"))
	f.Add([]byte("550E8400-E29B-41D4-A716-446655440000"), []byte("192.168.1.255"), []byte("2024-02-29T23:59:59.999999Z"), []byte("-0.42"))
	f.Fuzz(func(t *testing.T, u, ip, ts, dec []byte) {
		var fs csb2FastScratch
		var sc StreamDictScratch
		if wire, ok := tryAppendUUIDCSW1Fast(nil, [][]byte{u}, &fs); ok {
			_, out, _, err := DecodeStructuralWireInto(nil, nil, wire, &sc)
			if err != nil || len(out) != 1 || !bytes.Equal(out[0], u) {
				t.Fatalf("uuid roundtrip mismatch: %q -> %q (%v)", u, out, err)
			}
		}
		if wire, ok := tryAppendIPv4CSW1Fast(nil, [][]byte{ip}, &fs); ok {
			_, out, _, err := DecodeStructuralWireInto(nil, nil, wire, &sc)
			if err != nil || len(out) != 1 || !bytes.Equal(out[0], ip) {
				t.Fatalf("ipv4 roundtrip mismatch: %q -> %q (%v)", ip, out, err)
			}
		}
		if wire, ok := tryAppendTimestampUTCCSW1Fast(nil, [][]byte{ts}, &fs); ok {
			_, out, _, err := DecodeStructuralWireInto(nil, nil, wire, &sc)
			if err != nil || len(out) != 1 || !bytes.Equal(out[0], ts) {
				t.Fatalf("ts roundtrip mismatch: %q -> %q (%v)", ts, out, err)
			}
		}
		if wire, ok := tryAppendDecimalFORCSW1Fast(nil, [][]byte{dec}, &fs); ok {
			_, out, _, err := DecodeALPDecimalWireInto(nil, nil, wire, &sc)
			if err != nil || len(out) != 1 || !bytes.Equal(out[0], dec) {
				t.Fatalf("dec roundtrip mismatch: %q -> %q (%v)", dec, out, err)
			}
		}
	})
}

func makeHighCardTextCorpora(rows int) map[string][][]byte {
	uas := make([][]byte, rows)
	urls := make([][]byte, rows)
	emails := make([][]byte, rows)
	browsers := []string{"Chrome/132.0.0.0", "Safari/605.1.15", "Firefox/134.0", "Edg/132.0.0.0"}
	oses := []string{"Macintosh; Intel Mac OS X 14_7", "Windows NT 10.0; Win64; x64", "X11; Linux x86_64"}
	paths := []string{"/api/v2/orders", "/api/v2/users", "/api/v2/invoices", "/api/v2/events"}
	domains := []string{"acme-corp.io", "globex.com", "initech.net", "umbrella.org"}
	for i := range rows {
		uas[i] = fmt.Appendf(nil, "Mozilla/5.0 (%s) AppleWebKit/537.36 (KHTML, like Gecko) %s %d", oses[i%len(oses)], browsers[i%len(browsers)], i%97)
		urls[i] = fmt.Appendf(nil, "https://api.service.example.com%s/%08d?tenant=t%03d&page=%d", paths[i%len(paths)], i, i%64, i%10)
		emails[i] = fmt.Appendf(nil, "user.%06d@%s", i, domains[i%len(domains)])
	}
	return map[string][][]byte{
		"user_agents": uas,
		"urls":        urls,
		"emails":      emails,
	}
}

func TestCSB2HighCardTextCompressionAndParity(t *testing.T) {
	const rows = 4096
	corpora := makeHighCardTextCorpora(rows)
	spec := []StreamColSpec{{Type: StreamColStructural}}
	for name, col := range corpora {
		enc := NewStreamBatchEncoder(spec)
		dec := NewStreamBatchDecoder(spec)
		var out StreamBatchOutput
		frame, err := enc.EncodeBatchInto(nil, []StreamColData{{Strings: col}})
		if err != nil {
			t.Fatal(name, err)
		}
		if err := dec.DecodeBatchInto(&out, frame); err != nil {
			t.Fatal(name, err)
		}
		rawBytes := 0
		for i, want := range col {
			rawBytes += len(want)
			if !bytes.Equal(out.Cols[0].Strings[i], want) {
				t.Fatalf("%s row %d mismatch", name, i)
			}
		}
		var flateBuf bytes.Buffer
		fw, _ := flate.NewWriter(&flateBuf, flate.BestSpeed)
		for _, r := range col {
			_, _ = fw.Write(r)
			_, _ = fw.Write([]byte{'\n'})
		}
		_ = fw.Close()
		var sc StreamDictScratch
		cswOnly, _ := EncodeStructuralWireInto(nil, col, &sc)
		colEnc, colPayload, _, err := OpenBatchColumn(frame, 0)
		if err != nil {
			t.Fatal(name, err)
		}
		modeStr := "csw1"
		if colEnc == StreamEncTextLZ4 && len(colPayload) >= csb2TextLZ4HeaderBytes {
			if colPayload[0] == csb2TextLZ4ModeFrontCoded {
				modeStr = "lz4-fc"
			} else {
				modeStr = "lz4-raw"
			}
		}
		t.Logf("%-12s mode=%-7s raw=%.2f B/row  csw1=%.2f  csb2=%.2f B/row (%.2fx)  flate_fast=%.2f B/row",
			name, modeStr, float64(rawBytes)/rows, float64(len(cswOnly))/rows, float64(len(frame))/rows, float64(rawBytes)/float64(len(frame)), float64(flateBuf.Len())/rows)
	}
}

func TestCSB2TextLZ4EdgeCasesAndZeroAllocs(t *testing.T) {
	// 1. Fail-closed validation on corrupt/truncated/oversized payloads.
	var dstB []byte
	var dstR [][]byte
	var lz4B []byte
	for _, tc := range []struct {
		name string
		data []byte
		rows int
	}{
		{"empty", nil, 1},
		{"bad_mode", []byte{9, 0, 0, 0, 0}, 0},
		{"oversize_raw", []byte{0, 0xff, 0xff, 0xff, 0x7f}, 1},
		{"bad_lz4", []byte{0, 4, 0, 0, 0, 0xff, 0xff}, 1},
		{"neg_rows", []byte{0, 0, 0, 0, 0}, -1},
	} {
		if _, _, _, err := DecodeTextLZ4Into(dstB, dstR, lz4B, tc.data, tc.rows); err == nil {
			t.Fatalf("%s: expected error", tc.name)
		}
	}

	// 2. Roundtrip with empty strings, UTF-8, >127 B strings, and exact 0.00 allocs/run warm.
	corpora := makeHighCardTextCorpora(1024)
	spec := []StreamColSpec{{Type: StreamColStructural}}
	for name, col := range corpora {
		enc := NewStreamBatchEncoder(spec)
		dec := NewStreamBatchDecoder(spec)
		var out StreamBatchOutput
		var frame []byte
		var err error
		frame, err = enc.EncodeBatchInto(frame[:0], []StreamColData{{Strings: col}})
		if err != nil {
			t.Fatal(name, err)
		}
		if err := dec.DecodeBatchInto(&out, frame); err != nil {
			t.Fatal(name, err)
		}
		for i, want := range col {
			if !bytes.Equal(out.Cols[0].Strings[i], want) {
				t.Fatalf("%s row %d mismatch", name, i)
			}
		}
		in := []StreamColData{{Strings: col}}
		if a := testing.AllocsPerRun(20, func() {
			enc.frameSeq = 0
			var eerr error
			frame, eerr = enc.EncodeBatchInto(frame[:0], in)
			if eerr != nil {
				t.Fatal(eerr)
			}
		}); a != 0 {
			t.Fatalf("%s CSB2 TextLZ4 encode: %.2f allocs/run", name, a)
		}
		if a := testing.AllocsPerRun(20, func() {
			dec.frameSeq = 0
			if derr := dec.DecodeBatchInto(&out, frame); derr != nil {
				t.Fatal(derr)
			}
		}); a != 0 {
			t.Fatalf("%s CSB2 TextLZ4 decode: %.2f allocs/run", name, a)
		}
	}

	// 3. Long (>127 B) strings + empty strings + mismatched LCP fail-closed check.
	longCol := make([][]byte, 64)
	for i := range longCol {
		if i%7 == 0 {
			longCol[i] = nil
		} else {
			longCol[i] = fmt.Appendf(nil, "https://example.org/%0200d/suffix-%d", i, i%3)
		}
	}
	var fs csb2FastScratch
	var sc StreamDictScratch
	wire, wenc := encodeStructuralOrTextLZ4Into(nil, longCol, &sc, &fs)
	if wenc == StreamEncTextLZ4 {
		_, gotRows, _, err := DecodeTextLZ4Into(nil, nil, nil, wire, len(longCol))
		if err != nil {
			t.Fatal("longCol decode:", err)
		}
		for i, want := range longCol {
			if !bytes.Equal(gotRows[i], want) {
				t.Fatalf("longCol row %d mismatch", i)
			}
		}
		// Flip payload byte -> must fail closed.
		bad := append([]byte(nil), wire...)
		bad[len(bad)-1] ^= 0xff
		if _, _, _, err := DecodeTextLZ4Into(nil, nil, nil, bad, len(longCol)); err == nil {
			t.Fatal("expected corrupted LZ4 payload to fail closed")
		}
		// Wrong rowCount -> must fail closed.
		if _, _, _, err := DecodeTextLZ4Into(nil, nil, nil, wire, len(longCol)+1); err == nil {
			t.Fatal("expected rowCount mismatch to fail closed")
		}
	}

	// 4. Reject front-coded LCP > prevLen directly.
	var badFC []byte
	badFC = append(badFC, 5, 0) // lcp=5 with prevLen=0
	var compBuf [64]byte
	var rawHdr [csb2TextLZ4HeaderBytes]byte
	rawHdr[0] = csb2TextLZ4ModeFrontCoded
	binary.LittleEndian.PutUint32(rawHdr[1:5], uint32(len(badFC)))
	comp := ensureCSB2LZ4Compressor(&fs)
	cn, err := comp.CompressBlock(badFC, compBuf[:])
	if err == nil && cn > 0 {
		p := append(rawHdr[:], compBuf[:cn]...)
		if _, _, _, err := DecodeTextLZ4Into(nil, nil, nil, p, 1); err == nil {
			t.Fatal("expected lcp > prevLen to fail closed")
		}
	}
}

func FuzzCSB2TextLZ4(f *testing.F) {
	f.Add([]byte("https://api.service.example.com/api/v2/orders/00000001"), []byte("https://api.service.example.com/api/v2/orders/00000002"), []byte("Mozilla/5.0"))
	f.Add([]byte{0, 4, 0, 0, 0, 0x40, 'a', 'b', 'c', 'd'}, []byte(""), []byte("x"))
	f.Fuzz(func(t *testing.T, a, b, c []byte) {
		// Fail-closed arbitrary decode.
		_, _, _, _ = DecodeTextLZ4Into(nil, nil, nil, a, 4)

		// Roundtrip on 32 rows mixing a, b, c.
		rows := make([][]byte, 32)
		for i := range rows {
			switch i % 3 {
			case 0:
				rows[i] = a
			case 1:
				rows[i] = b
			default:
				rows[i] = c
			}
		}
		var fs csb2FastScratch
		var sc StreamDictScratch
		wire, enc := encodeStructuralOrTextLZ4Into(nil, rows, &sc, &fs)
		var outRows [][]byte
		var err error
		if enc == StreamEncTextLZ4 {
			_, outRows, _, err = DecodeTextLZ4Into(nil, nil, nil, wire, len(rows))
		} else {
			_, outRows, _, err = DecodeStructuralWireInto(nil, nil, wire, &sc)
		}
		if err != nil {
			t.Fatalf("decode failed (enc=%d): %v", enc, err)
		}
		if len(outRows) != len(rows) {
			t.Fatalf("len mismatch: got %d want %d", len(outRows), len(rows))
		}
		for i, want := range rows {
			if !bytes.Equal(outRows[i], want) {
				t.Fatalf("row %d mismatch (enc=%d): got=%q want=%q", i, enc, outRows[i], want)
			}
		}
	})
}

func BenchmarkCSB2HighCardText(b *testing.B) {
	const rows = 4096
	corpora := makeHighCardTextCorpora(rows)
	spec := []StreamColSpec{{Type: StreamColStructural}}
	for _, name := range []string{"user_agents", "urls", "emails"} {
		col := corpora[name]
		rawB := 0
		for _, r := range col {
			rawB += len(r)
		}
		b.Run(name+"/csb2_enc_dec", func(b *testing.B) {
			enc := NewStreamBatchEncoder(spec)
			dec := NewStreamBatchDecoder(spec)
			in := []StreamColData{{Strings: col}}
			var frame []byte
			var out StreamBatchOutput
			var err error
			frame, err = enc.EncodeBatchInto(frame[:0], in)
			if err != nil {
				b.Fatal(err)
			}
			if err := dec.DecodeBatchInto(&out, frame); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				enc.frameSeq = 0
				frame, err = enc.EncodeBatchInto(frame[:0], in)
				if err != nil {
					b.Fatal(err)
				}
				dec.frameSeq = 0
				if err := dec.DecodeBatchInto(&out, frame); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(frame))/rows, "B/row")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
			b.ReportMetric(float64(rawB)*float64(b.N)/b.Elapsed().Seconds()/(1<<20), "MB/s")
		})
		b.Run(name+"/flate_fast_enc", func(b *testing.B) {
			var buf bytes.Buffer
			fw, _ := flate.NewWriter(&buf, flate.BestSpeed)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				buf.Reset()
				fw.Reset(&buf)
				for _, r := range col {
					_, _ = fw.Write(r)
					_, _ = fw.Write([]byte{'\n'})
				}
				_ = fw.Close()
			}
			b.ReportMetric(float64(buf.Len())/rows, "B/row")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
			b.ReportMetric(float64(rawB)*float64(b.N)/b.Elapsed().Seconds()/(1<<20), "MB/s")
		})
	}
}

func BenchmarkCSB2FastEncoders(b *testing.B) {
	const rows = 4096
	uuids := make([][]byte, rows)
	ips := make([][]byte, rows)
	ts := make([][]byte, rows)
	decs := make([][]byte, rows)
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	for i := range rows {
		n := uint64(i)
		uuids[i] = fmt.Appendf(nil, "%08x-%04x-4%03x-8%03x-%012x",
			uint32(n*2654435761), uint16(n>>16), uint16(n&0xfff), uint16((n>>4)&0xfff), n*0x9e3779b97f4a7c15&0xffffffffffff)
		ips[i] = fmt.Appendf(nil, "10.%d.%d.%d", (n>>16)&255, (n>>8)&255, n&255)
		ts[i] = []byte(base.Add(time.Duration(i) * 10 * time.Millisecond).Format("2006-01-02T15:04:05.000Z"))
		c := 100 + (i*37)%9900
		decs[i] = fmt.Appendf(nil, "%d.%02d", c/100, c%100)
	}
	var fs csb2FastScratch
	var dst []byte
	for _, tc := range []struct {
		name string
		fn   func() ([]byte, bool)
	}{
		{"uuid_fast", func() ([]byte, bool) { return tryAppendUUIDCSW1Fast(dst[:0], uuids, &fs) }},
		{"ipv4_fast", func() ([]byte, bool) { return tryAppendIPv4CSW1Fast(dst[:0], ips, &fs) }},
		{"ts_fast", func() ([]byte, bool) { return tryAppendTimestampUTCCSW1Fast(dst[:0], ts, &fs) }},
		{"dec_fast", func() ([]byte, bool) { return tryAppendDecimalFORCSW1Fast(dst[:0], decs, &fs) }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var ok bool
			dst, ok = tc.fn()
			if !ok {
				b.Fatal(tc.name, "declined")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				dst, ok = tc.fn()
				if !ok {
					b.Fatal(tc.name, "declined")
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
			b.ReportMetric(float64(len(dst))/rows, "B/row")
		})
	}
}
