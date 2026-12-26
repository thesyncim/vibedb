package pginput

import (
	"math/rand/v2"
	"strconv"
	"testing"
)

// TestIsPlainFloat8 checks that IsPlainFloat8 never accepts a number that
// float8out spells differently, and accepts the usual ones.
func TestIsPlainFloat8(t *testing.T) {
	for _, s := range []string{"0", "1", "-7", "0.5", "-0.25", "123456789012345", "99.95", "10"} {
		if !IsPlainFloat8([]byte(s)) {
			t.Errorf("%s is spelled as float8out spells it", s)
		}
	}
	digits := "0000123459.-e"
	for range 200_000 {
		b := make([]byte, 1+rand.IntN(18))
		for i := range b {
			b[i] = digits[rand.IntN(len(digits))]
		}
		if !validJSONNumber(b) || !IsPlainFloat8(b) {
			continue
		}
		v, err := strconv.ParseFloat(string(b), 64)
		if err != nil {
			t.Fatal(err)
		}
		if got := AppendFloat8(nil, v); string(got) != string(b) {
			t.Fatalf("%s is accepted, but float8out spells it %s", b, got)
		}
	}
}

func validJSONNumber(b []byte) bool {
	if b[0] == '-' {
		b = b[1:]
	}
	if len(b) == 0 || b[0] < '0' || b[0] > '9' || b[len(b)-1] == '.' || len(b) > 1 && b[0] == '0' && b[1] >= '0' && b[1] <= '9' {
		return false
	}
	_, err := strconv.ParseFloat(string(b), 64)
	return err == nil
}

func BenchmarkIsPlainFloat8(b *testing.B) {
	src := []byte("12345.75")
	for b.Loop() {
		IsPlainFloat8(src)
	}
}
