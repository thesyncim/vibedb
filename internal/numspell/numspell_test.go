package numspell

import (
	"bytes"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

func refCanonicalFloat(raw []byte, word uint64) bool {
	return bytes.Equal(strconv.AppendFloat(nil, math.Float64frombits(word), 'g', -1, 64), raw)
}

func checkCanonicalFloat(t *testing.T, raw string, f float64) {
	t.Helper()
	w := math.Float64bits(f)
	got, scale := CanonicalFloat([]byte(raw), w)
	if want := refCanonicalFloat([]byte(raw), w); got != want {
		t.Fatalf("CanonicalFloat(%q, %v [%#x]) = %v, want %v", raw, f, w, got, want)
	}
	if got && scale >= 0 {
		// The scale must make the value an exact decimal.
		p := math.Pow10(scale)
		if m := math.Round(f * p); math.Float64bits(m/p) != w {
			t.Fatalf("scale %d does not reproduce %q", scale, raw)
		}
	}
	pf, st := ParseCanonical([]byte(raw))
	if st == NotCanonical {
		if ref, err := strconv.ParseFloat(raw, 64); err == nil && strconv.FormatFloat(ref, 'g', -1, 64) == raw {
			t.Fatalf("ParseCanonical(%q) = NotCanonical for a canonical spelling", raw)
		}
	}
	if st == Canonical {
		ref, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.Float64bits(pf) != math.Float64bits(ref) ||
			strconv.FormatFloat(ref, 'g', -1, 64) != raw {
			t.Fatalf("ParseCanonical(%q) = %v, ParseFloat = %v, %v", raw, pf, ref, err)
		}
	} else if ref, err := strconv.ParseFloat(raw, 64); err == nil && strconv.FormatFloat(ref, 'g', -1, 64) == raw &&
		len(raw) <= 24 && !math.IsInf(ref, 0) {
		// Declining a canonical spelling is allowed (slow path) but should
		// be rare; count it.
		declined++
	}
}

var declined int

func TestCanonicalFloat(t *testing.T) {
	declined = 0
	fixed := []struct {
		raw string
		f   float64
	}{
		{"1.5", 1.5}, {"1.50", 1.5}, {"1e2", 100}, {"100", 100}, {"1e+02", 100},
		{"-0", math.Copysign(0, -1)}, {"0", 0}, {"-0", 0}, {"0", math.Copysign(0, -1)},
		{"0.0", 0}, {"0.1", 0.1}, {".1", 0.1}, {"00.1", 0.1}, {"0.10", 0.1},
		{"1e+06", 1e6}, {"1000000", 1e6}, {"123456", 123456}, {"123456.7", 123456.7},
		{"1.2345678e+06", 1234567.8}, {"1234567.8", 1234567.8}, {"0.0001", 1e-4},
		{"1e-05", 1e-5}, {"0.00001", 1e-5}, {"1e-5", 1e-5}, {"1E-05", 1e-5},
		{"1e+21", 1e21}, {"1e+100", 1e100}, {"1e+0100", 1e100}, {"5e-324", 5e-324},
		{"1.7976931348623157e+308", math.MaxFloat64}, {"2.2250738585072014e-308", 2.2250738585072014e-308},
		{"0.30000000000000004", 0.1 + 0.2}, {"0.3000000000000000444", 0.1 + 0.2},
		{"0.30000000000000003", 0.1 + 0.2}, {"0.3", 0.3}, {"-1.25", -1.25}, {"1.25", -1.25},
		{"9007199254740993", 9007199254740992}, {"9.007199254740992e+15", 9007199254740992},
		{"123.456", 123.456}, {"123.4560", 123.456}, {"+1.5", 1.5}, {"1.5 ", 1.5}, {"", 0},
		{"-", 0}, {"1.", 1}, {"1e", 1}, {"1e+", 1}, {"1e+5", 1e5}, {"2.5e-07", 2.5e-7},
		{"1.0000000000000002", 1.0000000000000002}, {"0.9999999999999999", 0.9999999999999999},
		{"4.35", 4.35}, {"1.7", 1.7},
	}
	for _, c := range fixed {
		checkCanonicalFloat(t, c.raw, c.f)
	}
	r := rand.New(rand.NewPCG(7, 9))
	for i := 0; i < 400000; i++ {
		var f float64
		switch i % 6 {
		case 0:
			f = r.NormFloat64() * 1000
		case 1:
			f = math.Float64frombits(r.Uint64())
		case 2:
			f = float64(r.IntN(1e6)) / 100
		case 3:
			f = r.Float64() * math.Pow(10, float64(r.IntN(40)-20))
		case 4:
			f = math.Nextafter(float64(r.IntN(1e4))/1000, math.Inf(1-2*r.IntN(2)))
		case 5:
			f = r.NormFloat64() * math.Pow(10, float64(r.IntN(600)-300))
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			continue
		}
		s := strconv.FormatFloat(f, 'g', -1, 64)
		checkCanonicalFloat(t, s, f)
		// Alternative spellings of the same and of neighboring values.
		checkCanonicalFloat(t, strconv.FormatFloat(f, 'g', 17, 64), f)
		checkCanonicalFloat(t, strconv.FormatFloat(f, 'e', 16, 64), f)
		checkCanonicalFloat(t, strconv.FormatFloat(f, 'f', -1, 64), f)
		checkCanonicalFloat(t, strconv.FormatFloat(f, 'e', -1, 64), f)
		checkCanonicalFloat(t, s, math.Nextafter(f, math.Inf(1)))
		checkCanonicalFloat(t, s, math.Nextafter(f, math.Inf(-1)))
		if g := strconv.FormatFloat(f, 'g', 16, 64); g != s {
			checkCanonicalFloat(t, g, f)
		}
	}
	t.Logf("ParseCanonical declined %d canonical spellings", declined)
}

func TestRandomDecimalSpellings(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	check := func(s string) {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return
		}
		checkCanonicalFloat(t, s, f)
		checkCanonicalFloat(t, s, math.Nextafter(f, 1))
	}
	for _, s := range []string{"0.1", "-0.5", "0.0001", "0.00001", "123456.7", "1234567.5", "19.99", "1.0", "0.10",
		"-0.0", "00.5", "1.", ".5", "999999.999999999", "999999.9999999999", "0.000123456789012345"} {
		check(s)
	}
	for i := 0; i < 200000; i++ {
		digits := 1 + r.IntN(17)
		var sb []byte
		if r.IntN(2) == 0 {
			sb = append(sb, '-')
		}
		ip := r.IntN(8)
		if ip == 0 {
			sb = append(sb, '0')
		} else {
			sb = append(sb, byte('1'+r.IntN(9)))
			for j := 1; j < ip; j++ {
				sb = append(sb, byte('0'+r.IntN(10)))
			}
		}
		sb = append(sb, '.')
		for j := 0; j < digits; j++ {
			sb = append(sb, byte('0'+r.IntN(10)))
		}
		check(string(sb))
	}
}

func TestParseCanonicalDeclinesIntegers(t *testing.T) {
	for _, s := range []string{"0", "-0", "120", "5", "100000", "-7"} {
		if _, st := ParseCanonical([]byte(s)); st != Undecided {
			t.Fatalf("ParseCanonical(%q) accepted a plain integer", s)
		}
	}
}
