package fastconv

import (
	"encoding/binary"
	"math"
	"strconv"
	"testing"
	"time"
)

func TestAppendInt64AndUint64(t *testing.T) {
	intCases := []int64{
		0, 1, -1, 9, -9, 10, -10, 99, -99, 100, -100,
		123456789, -987654321,
		math.MaxInt64, math.MaxInt64 - 1,
		math.MinInt64, math.MinInt64 + 1,
	}
	var buf [32]byte
	for _, v := range intCases {
		got := string(AppendInt64(buf[:0], v))
		want := strconv.FormatInt(v, 10)
		if got != want {
			t.Fatalf("AppendInt64(%d)=%q want %q", v, got, want)
		}
	}
	uintCases := []uint64{0, 1, 9, 10, 99, 100, 999, 1000, math.MaxUint64 - 1, math.MaxUint64}
	for _, v := range uintCases {
		got := string(AppendUint64(buf[:0], v))
		want := strconv.FormatUint(v, 10)
		if got != want {
			t.Fatalf("AppendUint64(%d)=%q want %q", v, got, want)
		}
	}
}

func TestParseFloat64Fast(t *testing.T) {
	exactCases := []string{
		"0", "-0", "+0", "0.0", "-0.0", "1", "-1", "+3.14159",
		"12345.678901", "-0.000125", "1e10", "2.5E-4", "1e22", "1e-22",
		"999999999999999", "-999999999999999", "0.0000000000000001",
		"12345678", "12345678.8765432", "0.12345678", "0.000012345678",
	}
	for _, s := range exactCases {
		got, ok := ParseFloat64Fast([]byte(s))
		if !ok {
			t.Fatalf("ParseFloat64Fast(%q) unexpectedly declined", s)
		}
		want, err := strconv.ParseFloat(s, 64)
		if err != nil {
			t.Fatalf("strconv(%q): %v", s, err)
		}
		if math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("ParseFloat64Fast(%q)=%#x want %#x", s, math.Float64bits(got), math.Float64bits(want))
		}
	}
	declineCases := []string{
		"", "-", "+", ".", "abc", "NaN", "Inf", "-Inf", "1e", "1e30", "1e-30",
		"1234567890123456", // 16 sig digits
		"0x1.8p3",
	}
	for _, s := range declineCases {
		if _, ok := ParseFloat64Fast([]byte(s)); ok {
			t.Fatalf("ParseFloat64Fast(%q) unexpectedly accepted", s)
		}
	}
}

func TestFastDaysFromCivil(t *testing.T) {
	cases := [][3]int{
		{1970, 1, 1},
		{1969, 12, 31},
		{1900, 2, 28}, // non-leap century
		{1900, 3, 1},
		{2000, 2, 29}, // leap 400-year century
		{2000, 3, 1},
		{2024, 2, 29}, // leap year
		{2024, 3, 1},
		{2026, 12, 24},
		{1600, 1, 1},
		{2400, 12, 31},
	}
	for _, c := range cases {
		got := FastDaysFromCivil(c[0], c[1], c[2])
		want := int32(time.Date(c[0], time.Month(c[1]), c[2], 0, 0, 0, 0, time.UTC).Unix() / 86400)
		if got != want {
			t.Fatalf("FastDaysFromCivil(%d,%d,%d)=%d want %d", c[0], c[1], c[2], got, want)
		}
	}
}

func TestSWARMatchByte(t *testing.T) {
	for pos := range 8 {
		for _, target := range []byte{0x00, '\n', '\t', ',', '\\', '"', 0x7F, 0x80, 0xFF} {
			var b [8]byte
			for i := range 8 {
				if i == pos {
					b[i] = target
				} else {
					b[i] = target ^ 0x55
				}
			}
			w := binary.LittleEndian.Uint64(b[:])
			got := SWARMatchByte(w, target)
			want := uint64(0x80) << uint(pos*8)
			if got != want {
				t.Fatalf("pos=%d target=%#x: got=%#016x want=%#016x", pos, target, got, want)
			}
		}
	}
}

func TestSWARIs8DigitsAndParseUint64Fast(t *testing.T) {
	if !SWARIs8Digits(binary.LittleEndian.Uint64([]byte("01234567"))) {
		t.Fatal("expected digits")
	}
	if !SWARIs8Digits(binary.LittleEndian.Uint64([]byte("99999999"))) {
		t.Fatal("expected digits")
	}
	for pos := range 8 {
		for _, bad := range []byte{'/', ':', '.', '-', 'a', 0x00, 0x7F, 0x80, 0xFF} {
			b := []byte("12345678")
			b[pos] = bad
			if SWARIs8Digits(binary.LittleEndian.Uint64(b)) {
				t.Fatalf("pos=%d bad=%#x unexpectedly accepted", pos, bad)
			}
		}
	}
	uintCases := []string{
		"0", "7", "42", "9999", "10000", "12345678", "87654321",
		"1234567890123456", "18446744073709551614", "18446744073709551615",
		"00000000000000000042",
	}
	for _, s := range uintCases {
		got, ok := ParseUint64Fast([]byte(s))
		want, err := strconv.ParseUint(s, 10, 64)
		if !ok || err != nil || got != want {
			t.Fatalf("ParseUint64Fast(%q)=(%d,%v) want (%d,%v)", s, got, ok, want, err == nil)
		}
	}
	for _, bad := range []string{"", "a", "123a", "18446744073709551616", "99999999999999999999", "123456789012345678901"} {
		if _, ok := ParseUint64Fast([]byte(bad)); ok {
			t.Fatalf("ParseUint64Fast(%q) unexpectedly accepted", bad)
		}
	}
	if v, ok := SWARParse8DigitsLE(binary.LittleEndian.Uint64([]byte("01234567"))); !ok || v != 1234567 {
		t.Fatalf("SWARParse8DigitsLE=(%d,%v)", v, ok)
	}
	if _, ok := SWARParse8DigitsLE(binary.LittleEndian.Uint64([]byte("0123x567"))); ok {
		t.Fatal("SWARParse8DigitsLE accepted non-digit")
	}
	if v, ok := SWARParse4DigitsLE(binary.LittleEndian.Uint32([]byte("2026"))); !ok || v != 2026 {
		t.Fatalf("SWARParse4DigitsLE=(%d,%v)", v, ok)
	}
	for pos := range 4 {
		for _, bad := range []byte{'/', ':', '.', '-', 'a', 0x00, 0x7F, 0x80, 0xB0, 0xB9, 0xFF} {
			b := []byte("1234")
			b[pos] = bad
			if _, ok := SWARParse4DigitsLE(binary.LittleEndian.Uint32(b)); ok {
				t.Fatalf("SWARParse4DigitsLE pos=%d bad=%#x accepted", pos, bad)
			}
		}
	}
}

func TestFastConvZeroAllocs(t *testing.T) {
	var buf [32]byte
	raw := []byte("-12345.6789")
	if a := testing.AllocsPerRun(100, func() {
		_ = AppendInt64(buf[:0], math.MinInt64)
		_ = AppendUint64(buf[:0], math.MaxUint64)
		if v, ok := ParseFloat64Fast(raw); !ok || v != -12345.6789 {
			t.Fatal("bad float")
		}
		_ = FastDaysFromCivil(2024, 2, 29)
		_ = SWARMatchByte(0x0102030405060708, 0x05)
	}); a != 0 {
		t.Fatalf("allocs=%v want 0", a)
	}
}
