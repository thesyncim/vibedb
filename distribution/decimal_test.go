package distribution

import (
	"bytes"
	"testing"
)

// Exercise the canonical tuple bytes used for placement. Moving a decimal
// point across a 64-bit exponent boundary must carry or borrow exactly.
func TestTupleExponentBoundaries(t *testing.T) {
	encode := func(s string) []byte {
		t.Helper()
		n, err := NewNumber(s)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := CurrentTupleCodec.AppendScalar(nil, n)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	for _, tc := range []struct{ lower, upper string }{
		{"9", "10"},
		{"9223372036854775807", "9223372036854775808"},
		{"9999999999999999999", "10000000000000000000"},
		{"18446744073709551614", "18446744073709551615"},
		{"18446744073709551615", "18446744073709551616"},
		{"99999999999999999999", "100000000000000000000"},
	} {
		small, large := encode("1e"+tc.lower), encode("1e"+tc.upper)
		if bytes.Compare(small, large) >= 0 || !bytes.Equal(encode("10e"+tc.lower), large) ||
			!bytes.Equal(encode("0.1e"+tc.upper), small) {
			t.Errorf("incorrect positive exponent ordering or normalization for %s and %s", tc.lower, tc.upper)
		}
		small, large = encode("1e-"+tc.upper), encode("1e-"+tc.lower)
		if bytes.Compare(small, large) >= 0 || !bytes.Equal(encode("10e-"+tc.upper), large) ||
			!bytes.Equal(encode("0.1e-"+tc.lower), small) {
			t.Errorf("incorrect negative exponent ordering or normalization for %s and %s", tc.lower, tc.upper)
		}
	}
}
