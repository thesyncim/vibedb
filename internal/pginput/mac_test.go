package pginput

import (
	"errors"
	"strings"
	"testing"
)

func TestMAC(t *testing.T) {
	// PostgreSQL 18 pg_input_is_valid results, including the two
	// types' different field widths and handling of trailing data.
	for _, tc := range []struct {
		input           string
		short, extended bool
	}{
		{"", false, false},
		{" 08:00:2B:01:02:03\t", true, true},
		{"0:1:2:3:4:5", true, false},
		{"0xff:00:0:1:2:3", true, false},
		{"100:1:2:3:4:5", false, false},
		{"001122-334455", true, true},
		{"0011-2233-4455", true, true},
		{"0011:2233:4455", false, true},
		{"001122.334455", false, true},
		{"0000.0000.0000", true, true},
		{"00:11-22:33:44:55", false, false},
		{"123456789ab", true, false},
		{"123456789abcX", false, true},
		{"123456789abcX ", false, false},
		{"00112233445566", false, false},
		{"0011223344556677", false, true},
		{"001122334455667788", false, false},
	} {
		for _, extended := range []bool{false, true} {
			want := tc.short
			if extended {
				want = tc.extended
			}
			if got, err := MAC(tc.input, extended, nil); got != want || err != nil {
				t.Errorf("MAC(%q, %t) = %t, %v, want %t", tc.input, extended, got, err, want)
			}
		}
	}
}

func TestMACCancel(t *testing.T) {
	cancel := errors.New("cancel")
	for index, input := range []string{strings.Repeat("0", 8192) + ":1:2:3:4:5", "001122334455" + strings.Repeat(" ", 8192)} {
		if ok, err := MAC(input, index == 1, func() error { return cancel }); ok || err != cancel {
			t.Fatal(ok, err)
		}
	}
}
