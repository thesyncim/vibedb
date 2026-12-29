package pginput

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestLane32A_SWARAndFastPathParity(t *testing.T) {
	// Verify swarAllDigits8 / swarParse8Digits / swarParse4Digits across boundary bytes.
	for _, b := range []byte{0x00, 0x01, 0x2f, '0', '5', '9', 0x3a, 0x7f, 0x80, 0xb0, 0xb9, 0xff} {
		var buf8 [8]byte
		var buf4 [4]byte
		for i := range buf8 {
			buf8[i] = '5'
		}
		for i := range buf4 {
			buf4[i] = '5'
		}
		want := b >= '0' && b <= '9'
		for pos := range 8 {
			buf8[pos] = b
			if got := swarAllDigits8(loadU64LE(string(buf8[:]), 0)); got != want {
				t.Fatalf("swarAllDigits8 pos=%d b=0x%02x got %v want %v", pos, b, got, want)
			}
			buf8[pos] = '5'
		}
		for pos := range 4 {
			buf4[pos] = b
			_, ok := swarParse4Digits(loadU32LE(string(buf4[:]), 0))
			if ok != want {
				t.Fatalf("swarParse4Digits pos=%d b=0x%02x got %v want %v", pos, b, ok, want)
			}
			buf4[pos] = '5'
		}
	}
	if v, ok := swarParse8Digits(loadU64LE("01234567", 0)); !ok || v != 1234567 {
		t.Fatalf("swarParse8Digits = %d, %v", v, ok)
	}
	if v, ok := swarParse8Digits(loadU64LE("98765432", 0)); !ok || v != 98765432 {
		t.Fatalf("swarParse8Digits = %d, %v", v, ok)
	}
	if v, ok := swarParse4Digits(loadU32LE("2026", 0)); !ok || v != 2026 {
		t.Fatalf("swarParse4Digits = %d, %v", v, ok)
	}

	// Verify daysFromCivil matches time.Date across representative & boundary years.
	for _, y := range []int{1, 4, 100, 400, 1600, 1900, 1969, 1970, 1971, 2000, 2024, 2100, 2400, 9999} {
		for _, m := range []int{1, 2, 3, 6, 12} {
			for _, d := range []int{1, 15, daysIn(y, m)} {
				got := daysFromCivil(y, m, d)
				want := time.Date(y, time.Month(m), d, 0, 0, 0, 0, time.UTC).Unix() / 86400
				if got != want {
					t.Fatalf("daysFromCivil(%04d-%02d-%02d) = %d, want %d", y, m, d, got, want)
				}
			}
		}
	}
	if minDateUnixSec != time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).Unix() {
		t.Fatalf("minDateUnixSec mismatch")
	}
	if maxDateUnixSec != time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC).Unix() {
		t.Fatalf("maxDateUnixSec mismatch")
	}

	// Verify ParseTimestamp boundary & timezone rollover.
	for _, tc := range []struct {
		in   string
		tz   bool
		want string
		ok   bool
	}{
		{"0001-01-01 00:00:00+00:00", true, "0001-01-01T00:00:00Z", true},
		{"0001-01-01 00:00:00+01:00", true, "", false},
		{"9999-12-31 23:59:59.999999+00:00", true, "9999-12-31T23:59:59.999999Z", true},
		{"9999-12-31 23:59:59-01:00", true, "", false},
		{"2026-12-22 10:20:30.123456+05:30", true, "2026-12-22T04:50:30.123456Z", true},
		{"2026-01-01 00:00:00+05:00", true, "2025-12-31T19:00:00Z", true},
	} {
		got, _, err := ParseTimestamp(tc.in, tc.tz, time.Time{})
		if (err == nil) != tc.ok {
			t.Fatalf("ParseTimestamp(%q) err=%v want ok=%v", tc.in, err, tc.ok)
		}
		if tc.ok && got.Format(time.RFC3339Nano) != tc.want {
			t.Fatalf("ParseTimestamp(%q) = %s, want %s", tc.in, got.Format(time.RFC3339Nano), tc.want)
		}
	}

	// Verify AppendByteaHex with nil and pre-allocated buffers across long runs.
	longHex := `\x` + strings.Repeat("DeAdBeEf01234567", 40)
	wantHex := `\x` + strings.Repeat("deadbeef01234567", 40)
	for _, dst := range [][]byte{nil, make([]byte, 0, 1024)} {
		got, err := AppendByteaHex(dst, longHex)
		if err != nil || string(got) != wantHex {
			t.Fatalf("AppendByteaHex(longHex) err=%v len=%d", err, len(got))
		}
	}
	longEsc := strings.Repeat(`a\\b\001c`, 80)
	wantEsc := `\x` + strings.Repeat("615c620163", 80)
	for _, dst := range [][]byte{nil, make([]byte, 0, 1024)} {
		got, err := AppendByteaHex(dst, longEsc)
		if err != nil || string(got) != wantEsc {
			t.Fatalf("AppendByteaHex(longEsc) err=%v len=%d", err, len(got))
		}
	}
	// Verify compact UUID fast path & AppendUUID parity.
	var u1, u2 [16]byte
	if !UUID("550e8400-e29b-41d4-a716-446655440000", &u1) || !UUID("550e8400e29b41d4a716446655440000", &u2) || u1 != u2 {
		t.Fatalf("compact UUID mismatch: %x vs %x", u1, u2)
	}
	if UUID("550e8400e29b41d4a71644665544000z", &u2) {
		t.Fatal("invalid compact UUID accepted")
	}
	if got := string(AppendUUID(nil, &u1)); got != "550e8400-e29b-41d4-a716-446655440000" {
		t.Fatalf("AppendUUID = %s", got)
	}
	// Verify Numeric rounding carry boundary on fast path.
	for _, tc := range []struct {
		s     string
		p, s2 int
		want  bool
	}{
		{"99.9949", 4, 2, true},
		{"99.995", 4, 2, false},
		{"999999999999.999999", 18, 6, true},
		{"999999999999.9999995", 18, 6, false},
		{"000000000000.00000000", 18, 6, true},
		{"0.00000000001", 18, 6, true},
	} {
		got, err := Numeric(tc.s, tc.p, tc.s2, nil)
		if err != nil || got != tc.want {
			t.Fatalf("Numeric(%q,%d,%d) = %v,%v want %v", tc.s, tc.p, tc.s2, got, err, tc.want)
		}
	}
	// Verify Integer SWAR 16-digit and 12-digit values + error fallback.
	for _, tc := range []struct {
		s    string
		bits int
		want int64
		ok   bool
	}{
		{"1234567890123456", 64, 1234567890123456, true},
		{"-123456789012345678", 64, -123456789012345678, true},
		{"123456789012", 64, 123456789012, true},
		{"1234_5678_9012", 64, 123456789012, true},
		{"12345678a0123456", 64, 0, false},
		{"9223372036854775807", 64, 9223372036854775807, true},
		{"-9223372036854775808", 64, -9223372036854775808, true},
		{"9223372036854775808", 64, 0, false},
	} {
		got, err := Integer(tc.s, tc.bits, nil)
		if (err == nil) != tc.ok || (tc.ok && got != tc.want) {
			t.Fatalf("Integer(%q,%d) = %d,%v want %d,%v", tc.s, tc.bits, got, err, tc.want, tc.ok)
		}
	}
	// Verify intervalUnitOf matches every entry in intervalUnitWords case-insensitively.
	for _, e := range intervalUnitWords {
		if got := intervalUnitOf(e.word); got != e.unit {
			t.Fatalf("intervalUnitOf(%q) = %v, want %v", e.word, got, e.unit)
		}
		if got := intervalUnitOf(strings.ToUpper(e.word)); got != e.unit {
			t.Fatalf("intervalUnitOf(%q) = %v, want %v", strings.ToUpper(e.word), got, e.unit)
		}
	}
	// Verify networkIPv4Fast edge cases.
	for _, tc := range []struct {
		s    string
		cidr bool
		want bool
	}{
		{"192.168.100.42/24", false, true},
		{"192.168.100.42/24", true, false},
		{"192.168.100.0/24", true, true},
		{"0.0.0.0/0", true, true},
		{"1.0.0.0/0", true, false},
		{"256.0.0.1", false, false},
		{"1.2.3.4/33", false, false},
	} {
		got, err := Network(tc.s, tc.cidr, nil)
		if err != nil || got != tc.want {
			t.Fatalf("Network(%q,%v) = %v,%v want %v", tc.s, tc.cidr, got, err, tc.want)
		}
	}
	// Verify cancellation error still fires on Network and MAC with check != nil.
	stop := fmt.Errorf("stop")
	if ok, err := Network("192.168.100.42/24", false, func() error { return stop }); ok || err != stop {
		t.Fatalf("Network cancel: %v %v", ok, err)
	}
	if ok, err := MAC(" 08:00:2B:01:02:03", false, func() error { return stop }); ok || err != stop {
		t.Fatalf("MAC cancel: %v %v", ok, err)
	}
}

func BenchmarkLane32A_Scan(b *testing.B) {
	bits2k := strings.Repeat("01101001", 256)
	bits12 := "010101101001"
	hex2k := strings.Repeat("deadbeefCAFEBABE", 128)
	hex32 := "550e8400e29b41d4a716446655440000"
	textQuote2k := strings.Repeat("The quick brown fox jumps over the lazy dog. ", 45) + `"`
	textJSON2k := strings.Repeat("abcdefghijklmnopqrstuvwxyz ", 75) + `"x"`

	b.Run("allBits01_2KiB", func(b *testing.B) {
		b.SetBytes(int64(len(bits2k)))
		b.ReportAllocs()
		for b.Loop() {
			if !allBits01(bits2k) {
				b.Fatal("bad")
			}
		}
	})
	b.Run("allBits01_12B", func(b *testing.B) {
		b.SetBytes(int64(len(bits12)))
		b.ReportAllocs()
		for b.Loop() {
			if !allBits01(bits12) {
				b.Fatal("bad")
			}
		}
	})
	b.Run("allHexASCII_2KiB", func(b *testing.B) {
		b.SetBytes(int64(len(hex2k)))
		b.ReportAllocs()
		for b.Loop() {
			if !allHexASCII(hex2k) {
				b.Fatal("bad")
			}
		}
	})
	b.Run("allHexASCII_32B", func(b *testing.B) {
		b.SetBytes(int64(len(hex32)))
		b.ReportAllocs()
		for b.Loop() {
			if !allHexASCII(hex32) {
				b.Fatal("bad")
			}
		}
	})
	b.Run("findQuoteOrSlash_2KiB", func(b *testing.B) {
		b.SetBytes(int64(len(textQuote2k)))
		b.ReportAllocs()
		for b.Loop() {
			if findQuoteOrSlash(textQuote2k) < 0 {
				b.Fatal("missing")
			}
		}
	})
	b.Run("findJSONBOutsideSpecial_2KiB", func(b *testing.B) {
		b.SetBytes(int64(len(textJSON2k)))
		b.ReportAllocs()
		for b.Loop() {
			if findJSONBOutsideSpecial(textJSON2k) < 0 {
				b.Fatal("missing")
			}
		}
	})
}

func BenchmarkLane32A_Binary(b *testing.B) {
	hexIn := `\x` + strings.Repeat("deadbeefCAFEBABE", 128)
	escIn := strings.Repeat("plain-ascii-bytes-for-bytea-escape-fast-path-", 46)
	escMixed := strings.Repeat(`plain\001ascii\\bytes`, 96)
	dst := make([]byte, 0, 8192)
	b.Run("AppendByteaHex_Hex2KiB", func(b *testing.B) {
		b.SetBytes(int64(len(hexIn)))
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = AppendByteaHex(dst[:0], hexIn)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("AppendByteaHex_Esc2KiB", func(b *testing.B) {
		b.SetBytes(int64(len(escIn)))
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = AppendByteaHex(dst[:0], escIn)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("AppendByteaHex_EscMixed2KiB", func(b *testing.B) {
		b.SetBytes(int64(len(escMixed)))
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = AppendByteaHex(dst[:0], escMixed)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("BitString_Hex2KiB", func(b *testing.B) {
		s := "x" + strings.Repeat("deadbeefCAFEBABE", 128)
		b.SetBytes(int64(len(s)))
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := BitString(s, 0, true, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
}

func BenchmarkLane32A_Scalars(b *testing.B) {
	var u [16]byte
	dst := make([]byte, 0, 64)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	b.Run("UUID_Hyphen", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !UUID("550e8400-e29b-41d4-a716-446655440000", &u) {
				b.Fatal("bad")
			}
		}
	})
	b.Run("UUID_Compact", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !UUID("550e8400e29b41d4a716446655440000", &u) {
				b.Fatal("bad")
			}
		}
	})
	b.Run("AppendUUID", func(b *testing.B) {
		u = [16]byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00}
		b.ReportAllocs()
		for b.Loop() {
			dst = AppendUUID(dst[:0], &u)
		}
	})
	b.Run("Integer_16d", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := Integer("1234567890123456", 64, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Integer_neg9d", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := Integer("-987654321", 32, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Numeric_18_6", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := Numeric("1234567890.123456", 18, 6, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("Numeric_UnconstrainedLong", func(b *testing.B) {
		const s = "123456789012345678901234567890.12345678901234567890"
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := Numeric(s, 0, 0, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("NumericScale", func(b *testing.B) {
		src := []byte("1234567890.123456e-2")
		b.ReportAllocs()
		for b.Loop() {
			_ = NumericScale(src)
		}
	})
	b.Run("IsPlainFloat8", func(b *testing.B) {
		src := []byte("12345.75")
		b.ReportAllocs()
		for b.Loop() {
			if !IsPlainFloat8(src) {
				b.Fatal("bad")
			}
		}
	})
	b.Run("Float_Decimal", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := Float("123456789.123456", 64, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("ParseTimestampISO", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := ParseTimestamp("2026-12-22 10:20:30.123456+00:00", true, now); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ParseDateISO", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ParseDate("2026-12-22", now); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ParseTimeISO", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := ParseTime("10:20:30.123456+05:30", true, now); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ParseInterval_Text", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ParseInterval("1 year 2 mons 3 days 04:05:06.123456"); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ParseInterval_ISO", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ParseInterval("P1Y2M3DT4H5M6.123456S"); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Boolean_true", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if v, ok := Boolean("true"); !ok || !v {
				b.Fatal(v, ok)
			}
		}
	})
	b.Run("LSN", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !LSN("16/B374D848") {
				b.Fatal("bad")
			}
		}
	})
	b.Run("OID_single", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := OID("12345678", false, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("TID", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := TID("(4294967295,65535)", nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("MAC_colon", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := MAC("08:00:2B:01:02:03", false, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("MAC8_colon", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := MAC("08:00:2B:01:02:03:04:05", true, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("Network_IPv4", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := Network("192.168.100.42/24", false, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("Network_IPv6", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := Network("2001:0db8:85a3:0000:0000:8a2e:0370:7334/64", false, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("JSONBScalars_Numbers", func(b *testing.B) {
		s := `[` + strings.Repeat(`1234567890.12345,`, 64) + `1]`
		b.SetBytes(int64(len(s)))
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := JSONBScalars(s, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("JSONBScalars_Mixed2KiB", func(b *testing.B) {
		s := `{"doc":"` + strings.Repeat("The quick brown fox jumps over the lazy dog. ", 40) + `","count":12345,"ok":true,"tags":["alpha","beta","gamma"]}`
		b.SetBytes(int64(len(s)))
		b.ReportAllocs()
		for b.Loop() {
			if ok, err := JSONBScalars(s, nil); !ok || err != nil {
				b.Fatal(ok, err)
			}
		}
	})
}
