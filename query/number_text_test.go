package query

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestAppendPositionalNumber(t *testing.T) {
	for in, want := range map[string]string{
		"12": "12", "1.5": "1.5", "1.2e1": "12", "3e1": "30", "1e2": "100",
		"1.03e2": "103", "1.25e1": "12.5", "3.05e1": "30.5", "1.000e3": "1000",
		"1.25e-3": "0.00125", "-4.5e0": "-4.5", "-1.2e1": "-12", "5e-1": "0.5",
		"1.2E+3": "1200", "0e5": "0", "-0e0": "0", "123.456e1": "1234.56",
		"9.223372036854775807e18": "9223372036854775807", "x": "x", "1e": "1e",
	} {
		if got := string(AppendPositionalNumber(nil, []byte(in))); got != want {
			t.Errorf("%s => %s, want %s", in, got, want)
		}
		if n := PositionalNumberLen([]byte(in)); n != len(want) {
			t.Errorf("PositionalNumberLen(%s) = %d, want %d", in, n, len(want))
		}
	}
	raw := []byte("1.25e1")
	buf := make([]byte, 0, 32)
	if n := alloctest.PerRun(100, func() { buf = AppendPositionalNumber(buf[:0], raw) }); n != 0 {
		t.Fatalf("allocs = %v", n)
	}
	if n := alloctest.PerRun(100, func() { _ = PositionalNumberLen(raw) }); n != 0 {
		t.Fatalf("len allocs = %v", n)
	}
}
