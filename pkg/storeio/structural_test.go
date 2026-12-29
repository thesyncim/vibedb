package storeio

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"net/netip"
	"testing"
	"time"

	"github.com/pierrec/lz4/v4"
)

func verifyRoundTrip(t *testing.T, rows [][]byte, wantKind StructuralKind) *StructuralColumn {
	t.Helper()
	enc, gotKind := EncodeStructuralStrings(nil, rows)
	if gotKind != wantKind {
		t.Fatalf("kind = %s, want %s (encoded %d bytes)", gotKind, wantKind, len(enc))
	}
	col, err := DecodeStructuralColumn(enc)
	if err != nil {
		t.Fatalf("DecodeStructuralColumn: %v", err)
	}
	if col.Kind() != wantKind || col.Len() != len(rows) {
		t.Fatalf("decoded kind=%s len=%d, want %s %d", col.Kind(), col.Len(), wantKind, len(rows))
	}
	var dst []byte
	for i, want := range rows {
		dst, err = col.DecodeRow(dst[:0], i)
		if err != nil {
			t.Fatalf("DecodeRow(%d): %v", i, err)
		}
		if !bytes.Equal(dst, want) {
			t.Fatalf("row %d: got %q, want %q", i, dst, want)
		}
	}
	_, all, err := col.DecodeAll(nil, nil)
	if err != nil {
		t.Fatalf("DecodeAll: %v", err)
	}
	for i, want := range rows {
		if !bytes.Equal(all[i], want) {
			t.Fatalf("DecodeAll row %d: got %q, want %q", i, all[i], want)
		}
	}
	// Check out-of-range row fails closed.
	if _, err := col.DecodeRow(nil, -1); err != ErrStructuralRowOutOfRange {
		t.Fatalf("row -1 err=%v", err)
	}
	if _, err := col.DecodeRow(nil, len(rows)); err != ErrStructuralRowOutOfRange {
		t.Fatalf("row len err=%v", err)
	}
	return col
}

func TestStructuralTimestampsRoundTripAndFilter(t *testing.T) {
	base := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name   string
		format string
		step   time.Duration
		count  int
	}{
		{"sec_Z_w7", "2006-01-02T15:04:05Z", time.Second, 100},
		{"sec_Z_w8", "2006-01-02T15:04:05Z", time.Second, 250},
		{"sec_Z_w10", "2006-01-02T15:04:05Z", time.Second, 1000},
		{"sec_Z_w16", "2006-01-02T15:04:05Z", time.Second, 60000},
		{"sec_Z_w17", "2006-01-02T15:04:05Z", time.Second, 86400},
		{"ms_offset", "2006-01-02T15:04:05.000-07:00", 137 * time.Millisecond, 512},
		{"us_space", "2006-01-02 15:04:05.000000-07:00", 1234 * time.Microsecond, 256},
		{"ns_Z", "2006-01-02T15:04:05.000000000Z", 17 * time.Nanosecond, 512},
		{"identical_w0", "2006-01-02T15:04:05Z", 0, 128},
		{"u32_ms", "2006-01-02T15:04:05.000Z", 600000 * time.Millisecond, 4096},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := make([][]byte, tc.count)
			nanos := make([]int64, tc.count)
			for i := range tc.count {
				ts := base.Add(time.Duration(i) * tc.step)
				nanos[i] = ts.UnixNano()
				if tc.name == "ms_offset" {
					ts = ts.In(time.FixedZone("+02:00", 2*3600))
				} else if tc.name == "us_space" {
					ts = ts.In(time.FixedZone("-05:30", -(5*3600 + 30*60)))
				}
				rows[i] = []byte(ts.Format(tc.format))
			}
			col := verifyRoundTrip(t, rows, StructuralTimestamp)
			if tc.name == "u32_ms" && col.tsWidth != 32 {
				t.Fatalf("width=%d, want 32", col.tsWidth)
			}
			// Verify range & equal scans against naive reference.
			for _, q := range []struct {
				lo, hi         int64
				loIncl, hiIncl bool
			}{
				{nanos[0], nanos[tc.count/2], true, true},
				{nanos[tc.count/4], nanos[3*tc.count/4], false, false},
				{nanos[tc.count/3], nanos[tc.count/3], true, true},
				{nanos[0] - 10, nanos[0] - 1, true, true},
				{nanos[tc.count-1] + 1, nanos[tc.count-1] + 100, true, true},
				{nanos[0] + 1, nanos[tc.count-1] - 1, true, true},
			} {
				want := 0
				for _, v := range nanos {
					okLo := v > q.lo || (q.loIncl && v == q.lo)
					okHi := v < q.hi || (q.hiIncl && v == q.hi)
					if okLo && okHi {
						want++
					}
				}
				got, err := col.CountTimestampRange(q.lo, q.hi, q.loIncl, q.hiIncl)
				if err != nil {
					t.Fatal(err)
				}
				if got != want {
					t.Fatalf("range [%d,%d] incl=(%v,%v): got %d, want %d", q.lo, q.hi, q.loIncl, q.hiIncl, got, want)
				}
			}
		})
	}
}

func TestStructuralTimestampRangeAtLastWholeSecond(t *testing.T) {
	// Rounding this lower bound up by adding scale-1 would overflow int64.
	const scale = 1_000_000_000
	const last = math.MaxInt64 / scale * scale
	const width = 34
	src := appendStructuralHeader(nil, StructuralTimestamp, 2)
	src = append(src, 'T', 0, 1, width, 'Z')
	src = binary.LittleEndian.AppendUint64(src, 0)
	src = binary.LittleEndian.AppendUint64(src, last/scale)
	// Pack two 34-bit deltas: 0 and last/scale.
	var packed [9]byte
	d1 := uint64(last / scale)
	for bit := uint(0); bit < uint(width); bit++ {
		if (d1>>bit)&1 != 0 {
			pos := uint(width) + bit
			packed[pos>>3] |= 1 << (pos & 7)
		}
	}
	src = append(src, packed[:]...)
	raw := RawStreamView{kind: RawStreamStructural, rows: 2}
	if err := DecodeStructuralColumnInto(&raw.st, src); err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		lo, hi    int64
		inclusive bool
		want      int
	}{
		{last, math.MaxInt64, true, 1},
		{last - 1, math.MaxInt64, false, 1},
		{last, math.MaxInt64, false, 0},
		{math.MaxInt64, math.MaxInt64, false, 0},
		{math.MinInt64, math.MinInt64, false, 0},
		{math.MinInt64, math.MaxInt64, true, 2},
	} {
		got, err := raw.CountTimestampRange(q.lo, q.hi, q.inclusive, q.inclusive)
		if err != nil || got != q.want {
			t.Fatalf("count %+v = %d, %v", q, got, err)
		}
		rows, err := raw.FilterTimestampRangeInto(nil, q.lo, q.hi, q.inclusive, q.inclusive)
		if err != nil || len(rows) != q.want || q.want == 1 && rows[0] != 1 {
			t.Fatalf("filtered %+v = %v, %v", q, rows, err)
		}
	}
}

func TestStructuralTimestampsFailClosed(t *testing.T) {
	bad := [][]byte{
		[]byte("2026-02-29T00:00:00Z"),      // invalid leap day
		[]byte("2026-12-22T24:00:00Z"),      // invalid hour
		[]byte("2026-12-22T12:00:60Z"),      // leap second rejected
		[]byte("2026-12-22T12:00:00.Z"),     // trailing dot
		[]byte("1969-12-31T23:59:59Z"),      // before 1970
		[]byte("2026-12-22T12:00:00+25:00"), // invalid tz hour
		[]byte("2026-12-22T12:00:00"),       // missing tz
	}
	for _, b := range bad {
		if _, _, _, _, ok := parseTimestampStrict(b); ok {
			t.Fatalf("accepted invalid timestamp %q", b)
		}
	}
	// Mixed fractional precision falls back cleanly.
	mixed := [][]byte{
		[]byte("2026-12-22T12:00:00Z"),
		[]byte("2026-12-22T12:00:01.5Z"),
	}
	enc, kind := EncodeStructuralStrings(nil, mixed)
	if kind == StructuralTimestamp {
		t.Fatalf("mixed timestamp format should not use StructuralTimestamp")
	}
	verifyRoundTrip(t, mixed, kind)
	_ = enc
}

func TestStructuralUUIDsRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	makeUUIDs := func(n int, upperMode int) [][]byte {
		rows := make([][]byte, n)
		for i := range n {
			var b [16]byte
			rng.Read(b[:])
			upper := upperMode == 1 || (upperMode == 2 && i%2 == 1)
			rows[i] = formatUUID(nil, b[:], upper)
		}
		return rows
	}
	verifyRoundTrip(t, makeUUIDs(128, 0), StructuralUUID)
	verifyRoundTrip(t, makeUUIDs(128, 1), StructuralUUID)
	verifyRoundTrip(t, makeUUIDs(128, 2), StructuralUUID)

	// Mixed case within a single UUID must fail closed.
	bad := [][]byte{[]byte("550e8400-e29B-41d4-a716-446655440000")}
	if _, ok := parseUUIDStrict(make([]byte, 16), bad[0]); ok {
		t.Fatal("accepted mixed-case single UUID")
	}
}

func TestStructuralIPsRoundTrip(t *testing.T) {
	v4 := make([][]byte, 128)
	v6 := make([][]byte, 128)
	for i := range 128 {
		v4[i] = []byte(fmt.Sprintf("10.%d.%d.%d", i/16, i%256, (i*7)%256))
		addr := netip.AddrFrom16([16]byte{
			0x20, 0x01, 0x0d, 0xb8, byte(i * 3), byte(i * 7), byte(i * 11), byte(i * 13),
			byte(i * 17), byte(i * 19), byte(i * 23), byte(i * 29), byte(i * 31), byte(i * 37), byte(i >> 8), byte(i),
		})
		v6[i] = []byte(addr.String())
	}
	verifyRoundTrip(t, v4, StructuralIP)
	verifyRoundTrip(t, v6, StructuralIP)

	// Non-canonical inputs fail closed.
	for _, s := range []string{"010.0.0.1", "2001:0db8::1", "::FFFF:192.0.2.1", "fe80::1%eth0"} {
		if _, ok := parseIPStrict([]byte(s)); ok {
			t.Fatalf("accepted non-canonical IP %q", s)
		}
	}
}

func generateFSSTCorpora(n int) map[string][][]byte {
	rng := rand.New(rand.NewSource(42))
	hosts := []string{"api.example.com", "cdn.vibedb.io", "auth.internal.net", "metrics.prod.local"}
	endpoints := []string{"/v1/users/profile", "/v2/orders/checkout", "/assets/js/bundle.min.js", "/api/events/ingest", "/healthz/ready"}
	agents := []string{
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 14_7) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/130.0.0.0 Safari/537.36",
		"curl/8.7.1 (darwin24.0) libcurl/8.7.1 OpenSSL/3.3.2 zlib/1.3.1",
	}
	makeSet := func(fn func(int) string) [][]byte {
		rows := make([][]byte, n)
		for i := range n {
			rows[i] = []byte(fn(i))
		}
		return rows
	}
	return map[string][][]byte{
		"urls": makeSet(func(i int) string {
			return fmt.Sprintf("https://%s%s?req=%08x&ts=%d", hosts[i%len(hosts)], endpoints[rng.Intn(len(endpoints))], rng.Uint32(), 1700000000+i)
		}),
		"emails": makeSet(func(i int) string {
			return fmt.Sprintf("user.%06d@%s", i, hosts[i%len(hosts)])
		}),
		"user_agents": makeSet(func(i int) string {
			return fmt.Sprintf("%s rid=%08x", agents[i%len(agents)], rng.Uint32())
		}),
		"escape_heavy": makeSet(func(i int) string {
			b := make([]byte, 48)
			for j := range b {
				if j%5 == 0 {
					b[j] = 0xFF
				} else {
					b[j] = byte('a' + (i+j)%26)
				}
			}
			return string(b)
		}),
	}
}

func TestStructuralFSSTRoundTrip(t *testing.T) {
	for name, rows := range generateFSSTCorpora(1024) {
		t.Run(name, func(t *testing.T) {
			verifyRoundTrip(t, rows, StructuralFSST)
		})
	}
	// Verify mixed/empty/binary rows round-trip safely (either FSST or Raw).
	edge := [][]byte{
		{},
		{0xFF},
		{0xFF, 0xFF, 0xFF},
		[]byte("short"),
		bytes.Repeat([]byte("abcde"), 60),
		bytes.Repeat([]byte{0xFF, 0x00, 0xFE, 0x01}, 40),
	}
	enc, kind := EncodeStructuralStrings(nil, edge)
	col, err := DecodeStructuralColumn(enc)
	if err != nil {
		t.Fatal(err)
	}
	if col.Kind() != kind {
		t.Fatalf("kind mismatch")
	}
	for i, want := range edge {
		got, err := col.DecodeRow(nil, i)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("edge row %d: got %x err=%v, want %x", i, got, err, want)
		}
	}
}

func TestStructuralCorruptInputsFailClosed(t *testing.T) {
	base := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	tsRows := make([][]byte, 64)
	for i := range tsRows {
		tsRows[i] = []byte(base.Add(time.Duration(i) * time.Second).Format(time.RFC3339))
	}
	samples := [][][]byte{
		tsRows,
		generateFSSTCorpora(128)["urls"],
		{[]byte("550e8400-e29b-41d4-a716-446655440000"), []byte("550e8400-e29b-41d4-a716-446655440001")},
		{[]byte("10.0.0.1"), []byte("10.0.0.2")},
	}
	for _, rows := range samples {
		enc, _ := EncodeStructuralStrings(nil, rows)
		// Every truncation fails closed.
		for cut := range len(enc) {
			if _, err := DecodeStructuralColumn(enc[:cut]); err == nil {
				t.Fatalf("truncation to %d/%d accepted", cut, len(enc))
			}
		}
		// Trailing byte fails closed.
		if _, err := DecodeStructuralColumn(append(append([]byte(nil), enc...), 0)); err == nil {
			t.Fatalf("trailing byte accepted")
		}
	}
}

func TestStructuralSIMDMatchesScalar(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	// FSST escape scan parity across all alignments and lengths.
	for n := range 96 {
		buf := make([]byte, n)
		for i := range buf {
			if rng.Intn(17) == 0 {
				buf[i] = fsstEscapeCode
			} else {
				buf[i] = byte(rng.Intn(255))
			}
		}
		if got, want := fsstNextEscapeImpl(buf), fsstNextEscapeScalar(buf); got != want {
			t.Fatalf("len=%d: escape got %d, want %d", n, got, want)
		}
	}
	// U32 range filter parity across sizes including tails.
	for _, rows := range []int{0, 1, 7, 15, 16, 17, 31, 32, 33, 1000, 4096} {
		data := make([]byte, rows*4)
		for i := range rows {
			binary.LittleEndian.PutUint32(data[i*4:], uint32(i*3))
		}
		for _, r := range [][2]uint32{{0, 0}, {10, 500}, {500, 2900}, {0, ^uint32(0)}, {10000, 20000}} {
			got := countStructuralRangeU32Impl(data, rows, r[0], r[1])
			want := countStructuralRangeU32Scalar(data, rows, r[0], r[1])
			if got != want {
				t.Fatalf("rows=%d range=%v: got %d, want %d", rows, r, got, want)
			}
		}
	}
}

func fsstNextEscapeScalar(src []byte) int {
	for i, b := range src {
		if b == fsstEscapeCode {
			return i
		}
	}
	return len(src)
}

func FuzzStructuralStrings(f *testing.F) {
	f.Add([]byte("2026-12-22T12:00:00Z"), []byte("2026-12-22T12:00:01Z"))
	f.Add([]byte("550e8400-e29b-41d4-a716-446655440000"), []byte("550e8400-e29b-41d4-a716-446655440001"))
	f.Add([]byte("10.0.0.1"), []byte("192.168.1.1"))
	f.Add([]byte("https://example.com/a?b=1"), []byte{0xFF, 0x00, 0xFF})
	f.Fuzz(func(t *testing.T, a, b []byte) {
		rows := [][]byte{a, b}
		enc, _ := EncodeStructuralStrings(nil, rows)
		col, err := DecodeStructuralColumn(enc)
		if err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		for i, want := range rows {
			got, err := col.DecodeRow(nil, i)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("row %d mismatch: got=%x err=%v want=%x", i, got, err, want)
			}
		}
		// Never panic when decoding arbitrary bytes.
		_, _ = DecodeStructuralColumn(a)
	})
}

func structuralFlateSize(rows [][]byte) int {
	var raw bytes.Buffer
	for _, r := range rows {
		raw.Write(r)
		raw.WriteByte(0)
	}
	var out bytes.Buffer
	w, _ := flate.NewWriter(&out, flate.BestSpeed)
	_, _ = w.Write(raw.Bytes())
	_ = w.Close()
	return out.Len()
}

func lz4Size(rows [][]byte) int {
	var raw bytes.Buffer
	for _, r := range rows {
		raw.Write(r)
		raw.WriteByte(0)
	}
	src := raw.Bytes()
	dst := make([]byte, lz4.CompressBlockBound(len(src)))
	n, err := lz4.CompressBlock(src, dst, nil)
	if err != nil || n == 0 {
		return len(src)
	}
	return n
}

func BenchmarkStructuralMatrix(b *testing.B) {
	const N = 4096
	rng := rand.New(rand.NewSource(7))
	base := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)

	tsRows := make([][]byte, N)
	for i := range N {
		tsRows[i] = []byte(base.Add(time.Duration(i*500) * time.Millisecond).Format("2006-01-02T15:04:05.000Z"))
	}
	uuidRows := make([][]byte, N)
	for i := range N {
		var u [16]byte
		rng.Read(u[:])
		uuidRows[i] = formatUUID(nil, u[:], false)
	}
	ipRows := make([][]byte, N)
	for i := range N {
		ipRows[i] = []byte(fmt.Sprintf("10.%d.%d.%d", (i>>8)&255, i&255, (i*13)&255))
	}
	fsst := generateFSSTCorpora(N)
	datasets := []struct {
		name string
		rows [][]byte
	}{
		{"timestamp_ms", tsRows},
		{"uuid", uuidRows},
		{"ipv4", ipRows},
		{"urls", fsst["urls"]},
		{"emails", fsst["emails"]},
		{"user_agents", fsst["user_agents"]},
	}
	for _, ds := range datasets {
		rawBytes := 0
		for _, r := range ds.rows {
			rawBytes += len(r)
		}
		enc, kind := EncodeStructuralStrings(nil, ds.rows)
		col, err := DecodeStructuralColumn(enc)
		if err != nil {
			b.Fatal(err)
		}
		fBytes := structuralFlateSize(ds.rows)
		lBytes := lz4Size(ds.rows)
		b.Run(ds.name, func(b *testing.B) {
			b.Run("encode", func(b *testing.B) {
				var dst []byte
				b.ResetTimer()
				for range b.N {
					dst, _ = EncodeStructuralStrings(dst[:0], ds.rows)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*N), "ns/row")
				b.ReportMetric(float64(rawBytes)/N, "rawB/row")
				b.ReportMetric(float64(fBytes)/N, "flateB/row")
				b.ReportMetric(float64(lBytes)/N, "lz4B/row")
				b.ReportMetric(float64(len(enc))/N, "encB/row")
				_ = kind
			})
			b.Run("decode_all", func(b *testing.B) {
				var dst []byte
				out := make([][]byte, N)
				b.ResetTimer()
				for range b.N {
					dst, out, _ = col.DecodeAll(dst[:0], out)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*N), "ns/row")
			})
			b.Run("decode_random", func(b *testing.B) {
				var dst []byte
				b.ResetTimer()
				for i := range b.N {
					dst, _ = col.DecodeRow(dst[:0], int((uint64(i)*2654435761)&(N-1)))
				}
			})
			if kind == StructuralTimestamp {
				lo := base.Add(time.Duration(N/4*500) * time.Millisecond).UnixNano()
				hi := base.Add(time.Duration(3*N/4*500) * time.Millisecond).UnixNano()
				b.Run("filter_range", func(b *testing.B) {
					b.ResetTimer()
					for range b.N {
						_, _ = col.CountTimestampRange(lo, hi, true, true)
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*N), "ns/row")
				})
			}
		})
	}
}

func BenchmarkStructuralTimestampFilterU32(b *testing.B) {
	const N = 4096
	base := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	rows := make([][]byte, N)
	for i := range N {
		rows[i] = []byte(base.Add(time.Duration(i*600000) * time.Millisecond).Format("2006-01-02T15:04:05.000Z"))
	}
	enc, _ := EncodeStructuralStrings(nil, rows)
	col, err := DecodeStructuralColumn(enc)
	if err != nil || col.tsWidth != 32 {
		b.Fatalf("width=%d err=%v", col.tsWidth, err)
	}
	lo := base.Add(time.Duration(N/4*600000) * time.Millisecond).UnixNano()
	hi := base.Add(time.Duration(3*N/4*600000) * time.Millisecond).UnixNano()
	b.ResetTimer()
	for range b.N {
		_, _ = col.CountTimestampRange(lo, hi, true, true)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*N), "ns/row")
}

func TestStructuralZeroAllocs(t *testing.T) {
	const N = 256
	rng := rand.New(rand.NewSource(11))
	base := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)

	tsRows := make([][]byte, N)
	for i := range N {
		tsRows[i] = []byte(base.Add(time.Duration(i*500) * time.Millisecond).Format("2006-01-02T15:04:05.000Z"))
	}
	uuidRows := make([][]byte, N)
	for i := range N {
		var u [16]byte
		rng.Read(u[:])
		uuidRows[i] = formatUUID(nil, u[:], false)
	}
	ipRows := make([][]byte, N)
	for i := range N {
		ipRows[i] = []byte(fmt.Sprintf("10.%d.%d.%d", (i>>8)&255, i&255, (i*13)&255))
	}
	fsstRows := generateFSSTCorpora(N)["urls"]

	lo := base.Add(time.Duration(N/4*500) * time.Millisecond).UnixNano()
	hi := base.Add(time.Duration(3*N/4*500) * time.Millisecond).UnixNano()

	for _, tc := range []struct {
		name string
		rows [][]byte
		want StructuralKind
	}{
		{"timestamp", tsRows, StructuralTimestamp},
		{"uuid", uuidRows, StructuralUUID},
		{"ip", ipRows, StructuralIP},
		{"fsst", fsstRows, StructuralFSST},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var scratch StructuralScratch
			var enc, dst []byte
			var kind StructuralKind
			enc, kind = EncodeStructuralStringsInto(enc[:0], tc.rows, &scratch)
			if kind != tc.want {
				t.Fatalf("kind=%s want=%s", kind, tc.want)
			}
			// Warm encode twice so scratch maps/buffers are sized.
			enc, _ = EncodeStructuralStringsInto(enc[:0], tc.rows, &scratch)
			if n := testing.AllocsPerRun(20, func() {
				enc, _ = EncodeStructuralStringsInto(enc[:0], tc.rows, &scratch)
			}); n != 0 {
				t.Fatalf("encode allocs/run = %v, want 0", n)
			}
			col, err := DecodeStructuralColumn(enc)
			if err != nil {
				t.Fatal(err)
			}
			out := make([][]byte, N)
			dst, out, err = col.DecodeAllInto(dst[:0], out, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			if n := testing.AllocsPerRun(20, func() {
				dst, out, _ = col.DecodeAllInto(dst[:0], out, &scratch)
			}); n != 0 {
				t.Fatalf("decode_all allocs/run = %v, want 0", n)
			}
			var rowBuf [256]byte
			rowDst := rowBuf[:0]
			if n := testing.AllocsPerRun(20, func() {
				rowDst, _ = col.DecodeRow(rowDst[:0], N/2)
			}); n != 0 {
				t.Fatalf("decode_random allocs/run = %v, want 0", n)
			}
			if kind == StructuralTimestamp {
				if n := testing.AllocsPerRun(20, func() {
					_, _ = col.CountTimestampRange(lo, hi, true, true)
				}); n != 0 {
					t.Fatalf("filter_range allocs/run = %v, want 0", n)
				}
			}
		})
	}
}

func structuralAllKindFixtures(n int) []struct {
	name string
	rows [][]byte
	want StructuralKind
} {
	rng := rand.New(rand.NewSource(17))
	base := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)

	tsRows := make([][]byte, n)
	for i := range n {
		tsRows[i] = []byte(base.Add(time.Duration(i*500) * time.Millisecond).Format("2006-01-02T15:04:05.000Z"))
	}
	uuidRows := make([][]byte, n)
	for i := range n {
		var u [16]byte
		rng.Read(u[:])
		uuidRows[i] = formatUUID(nil, u[:], i%3 == 0)
	}
	ipRows := make([][]byte, n)
	for i := range n {
		ipRows[i] = []byte(fmt.Sprintf("10.%d.%d.%d", (i>>8)&255, i&255, (i*13)&255))
	}
	fsstRows := generateFSSTCorpora(n)["urls"]
	rawRows := make([][]byte, n)
	for i := range n {
		// Incompressible high-entropy per-row bytes so EncodeStructuralStrings picks StructuralRaw.
		buf := make([]byte, 24)
		rng.Read(buf)
		rawRows[i] = buf
	}
	return []struct {
		name string
		rows [][]byte
		want StructuralKind
	}{
		{"timestamp", tsRows, StructuralTimestamp},
		{"uuid", uuidRows, StructuralUUID},
		{"ip", ipRows, StructuralIP},
		{"fsst", fsstRows, StructuralFSST},
		{"raw", rawRows, StructuralRaw},
	}
}

func TestStructuralDecodeIntoZeroAllocs(t *testing.T) {
	const N = 256
	fixtures := structuralAllKindFixtures(N)
	var encScratch StructuralScratch
	encoded := make([][]byte, len(fixtures))
	for i, tc := range fixtures {
		var kind StructuralKind
		encoded[i], kind = EncodeStructuralStringsInto(nil, tc.rows, &encScratch)
		if kind != tc.want {
			t.Fatalf("%s: kind=%s want=%s", tc.name, kind, tc.want)
		}
	}

	if err := DecodeStructuralColumnInto(nil, encoded[0]); err != ErrStructuralCorrupt {
		t.Fatalf("nil dst: got %v, want ErrStructuralCorrupt", err)
	}

	// Reuse one StructuralColumn across every kind to verify no stale metadata leaks
	// and every warm DecodeStructuralColumnInto call performs 0 allocations.
	var col StructuralColumn
	var rowDst []byte
	for i, tc := range fixtures {
		t.Run(tc.name, func(t *testing.T) {
			enc := encoded[i]
			if err := DecodeStructuralColumnInto(&col, enc); err != nil {
				t.Fatalf("DecodeStructuralColumnInto: %v", err)
			}
			if col.Kind() != tc.want || col.Len() != N {
				t.Fatalf("kind=%s len=%d, want %s %d", col.Kind(), col.Len(), tc.want, N)
			}
			for r, want := range tc.rows {
				var err error
				rowDst, err = col.DecodeRow(rowDst[:0], r)
				if err != nil || !bytes.Equal(rowDst, want) {
					t.Fatalf("row %d: got %x err=%v, want %x", r, rowDst, err, want)
				}
			}
			allocs := testing.AllocsPerRun(50, func() {
				if err := DecodeStructuralColumnInto(&col, enc); err != nil {
					t.Fatalf("DecodeStructuralColumnInto: %v", err)
				}
			})
			if allocs != 0 {
				t.Fatalf("DecodeStructuralColumnInto(%s) allocs/run = %.2f, want 0", tc.name, allocs)
			}
			// Fail-closed: truncation, trailing byte, and bad version must error and reset col.
			for _, bad := range [][]byte{enc[:len(enc)-1], append(append([]byte(nil), enc...), 0)} {
				if err := DecodeStructuralColumnInto(&col, bad); err != ErrStructuralCorrupt {
					t.Fatalf("corrupt input: err=%v, want ErrStructuralCorrupt", err)
				}
				if col.Len() != 0 || col.raw != nil {
					t.Fatalf("failed decode did not reset dst: len=%d raw_nil=%v", col.Len(), col.raw == nil)
				}
			}
			badVer := append([]byte(nil), enc...)
			badVer[2] = structuralVersion + 1
			if err := DecodeStructuralColumnInto(&col, badVer); err != ErrStructuralCorrupt {
				t.Fatalf("bad version: err=%v, want ErrStructuralCorrupt", err)
			}
			if col.Len() != 0 || col.raw != nil {
				t.Fatalf("bad version did not reset dst: len=%d raw_nil=%v", col.Len(), col.raw == nil)
			}
		})
	}

	// Verify FSST corrupt symbol table entry resets dst and fails closed.
	fsstEnc := encoded[3]
	badFSST := append([]byte(nil), fsstEnc...)
	badFSST[structuralHdrLen] = 255 // symCnt ok, but corrupt first symbol length to 0
	badFSST[structuralHdrLen+1] = 0
	if err := DecodeStructuralColumnInto(&col, badFSST); err != ErrStructuralCorrupt {
		t.Fatalf("bad FSST symbol length: err=%v, want ErrStructuralCorrupt", err)
	}
	if col.Len() != 0 || col.fsst.symCnt != 0 || col.fsst.data != nil {
		t.Fatalf("bad FSST did not reset dst: len=%d symCnt=%d data_nil=%v", col.Len(), col.fsst.symCnt, col.fsst.data == nil)
	}
}

func BenchmarkStructuralDecode(b *testing.B) {
	fixtures := structuralAllKindFixtures(256)
	var encScratch StructuralScratch
	for _, tc := range fixtures {
		enc, kind := EncodeStructuralStringsInto(nil, tc.rows, &encScratch)
		if kind != tc.want {
			b.Fatalf("%s: kind=%s want=%s", tc.name, kind, tc.want)
		}
		b.Run(tc.name+"/alloc", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				col, err := DecodeStructuralColumn(enc)
				if err != nil {
					b.Fatal(err)
				}
				_ = col
			}
		})
		b.Run(tc.name+"/into", func(b *testing.B) {
			var col StructuralColumn
			b.ReportAllocs()
			for range b.N {
				if err := DecodeStructuralColumnInto(&col, enc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
