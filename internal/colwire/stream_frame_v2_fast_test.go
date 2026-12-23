package colwire

import (
	"bytes"
	"compress/flate"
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
		t.Logf("%-12s raw=%.2f B/row  csb2=%.2f B/row (%.2fx)  flate_fast=%.2f B/row",
			name, float64(rawBytes)/rows, float64(len(frame))/rows, float64(rawBytes)/float64(len(frame)), float64(flateBuf.Len())/rows)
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
