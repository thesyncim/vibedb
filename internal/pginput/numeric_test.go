package pginput

import (
	"errors"
	"math"
	"math/big"
	"strings"
	"testing"
)

func TestNumericBoundaries(t *testing.T) {
	for _, tc := range []struct {
		text             string
		precision, scale int
		want             bool
	}{
		{"1e131071", 0, 0, true}, {"1e131072", 0, 0, false},
		{"1e-16383", 0, 0, true}, {"1e-16384", 0, 0, false},
		{"0.0000e-16380", 0, 0, false}, {"0.0000e-16380", 2, 1, true},
		{"-1_2.3_4e+0_1", 5, 2, true}, {"0.00994", 2, 4, true}, {"-0.00995", 2, 4, false},
		{"99499", 2, -3, true}, {"99500", 2, -3, false}, {"-99500", 2, -3, false},
		{"99.9949", 4, 2, true}, {"99.995", 4, 2, false}, {"999.95e-1", 4, 2, false},
		{"0.0000", 2, 4, true}, {"00.0100", 2, 4, false},
		{"0x_63", 2, 0, true}, {"0x64", 2, 0, false}, {"0o143", 2, 0, true}, {"0b110_0100", 2, 0, false},
		{"0x184ab", 2, -3, true}, {"0x184ac", 2, -3, false},
		{"NaN", 2, 1, true}, {"-NaN", 0, 0, false}, {"-inf", 0, 0, true}, {"+infinity", 2, 1, false},
	} {
		got, err := Numeric(tc.text, tc.precision, tc.scale, nil)
		if err != nil || got != tc.want {
			t.Errorf("%q (%d,%d) = %v, %v", tc.text, tc.precision, tc.scale, got, err)
		}
	}
	for _, s := range []string{"", "+", ".", "1.2.3", "1-2", ".e1", "1.e+", "_1", "1_.", "1._0", "1__0", "1e_0", "1e0_", "0b", "0x__1", "0o8", "0b2", "1e1073741824"} {
		if ok, err := Numeric(s, 0, 0, nil); ok || err != nil {
			t.Errorf("%q: %v %v", s, ok, err)
		}
	}
}

func TestNumericLargeRadixThreshold(t *testing.T) {
	var n big.Int
	n.Exp(big.NewInt(10), big.NewInt(131072), nil)
	for _, want := range []bool{false, true} {
		ok, err := Numeric("0x"+n.Text(16), 0, 0, nil)
		if ok != want || err != nil {
			t.Fatalf("want %v, got %v, %v", want, ok, err)
		}
		n.Sub(&n, big.NewInt(1))
	}
}

func TestNumericCancellation(t *testing.T) {
	stop := errors.New("stop")
	for _, s := range []string{"0.", "1e", "0x"} {
		calls := 0
		_, err := Numeric(s+strings.Repeat("0", 8192), 0, 0, func() error {
			calls++
			if calls > 1 {
				return stop
			}
			return nil
		})
		if !errors.Is(err, stop) {
			t.Fatalf("%q: %v", s, err)
		}
	}
}

func TestFloatingInput(t *testing.T) {
	for _, tc := range []struct {
		text string
		bits int
		want bool
	}{
		{"1e-45", 32, true}, {"1e-46", 32, false}, {"1e39", 32, false}, {"1e39", 64, true},
		{"1e-324", 64, false}, {"5e-324", 64, true}, {"1.7976931348623157e308", 64, true}, {"1.7976931348623159e308", 64, false},
		{"-0e50000", 32, true}, {"0x1.8", 32, true}, {"0x1p-200", 32, false}, {"0x0p-200", 32, true},
		{"-NaN", 64, true}, {"+inf", 64, true}, {"1_0", 64, false}, {"10e+", 32, false},
	} {
		ok, err := Float(tc.text, tc.bits, nil)
		if ok != tc.want || err != nil {
			t.Errorf("%s (%d): %v %v", tc.text, tc.bits, ok, err)
		}
	}
}

func BenchmarkRadixLimit(b *testing.B) {
	for _, tc := range []struct {
		name                     string
		precision, scale, places int
	}{
		{"numeric38", 38, 0, 38}, {"negativeScale", 1000, -1000, 2000}, {"unconstrained", 0, 0, 131072},
	} {
		b.Run(tc.name, func(b *testing.B) {
			n := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(tc.places)), nil)
			text := "0x" + n.Text(16)
			b.ReportAllocs()
			for b.Loop() {
				if valid, err := Numeric(text, tc.precision, tc.scale, nil); valid || err != nil {
					b.Fatal(valid, err)
				}
			}
		})
	}
}

func TestDeclaredRadixLimit(t *testing.T) {
	ten := big.NewInt(10)
	for _, p := range []int{1, 2, 18, 19, 20, 38, 100, 999, 1000} {
		for _, s := range []int{-1000, -100, -19, -1, 0, 1, 18, 256, 999} {
			if s >= p {
				continue
			}
			limit := new(big.Int).Exp(ten, big.NewInt(int64(p-s)), nil)
			if s < 0 {
				half := new(big.Int).Exp(ten, big.NewInt(int64(-s)), nil)
				limit.Sub(limit, half.Rsh(half, 1))
			}
			for _, want := range []bool{false, true} {
				got, err := Numeric("0x"+limit.Text(16), p, s, nil)
				if err != nil || got != want {
					t.Fatalf("numeric(%d,%d) got %v %v want %v", p, s, got, err, want)
				}
				limit.Sub(limit, big.NewInt(1))
			}
		}
	}
}

func TestNumericScaleMatchesPostgreSQLDisplayScale(t *testing.T) {
	for raw, want := range map[string]int32{
		"1": 0, "1.50": 2, "-0.000": 3, "15e-1": 1, "1e3": 0, "1.5E+1": 0,
		"1.25e1": 1, "2.500e-2": 5, "0e999999999999": 0, "1e-99999999999": math.MaxInt32,
	} {
		if got := NumericScale([]byte(raw)); got != want {
			t.Errorf("NumericScale(%s) = %d, want %d", raw, got, want)
		}
	}
}
