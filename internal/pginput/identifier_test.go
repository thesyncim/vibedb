package pginput

import (
	"errors"
	"strings"
	"testing"
)

func TestOID(t *testing.T) {
	for _, tc := range []struct {
		s              string
		single, vector bool
	}{
		{"", false, true}, {" \t", false, true}, {"0", true, true},
		{" 4294967295 ", true, true}, {"4294967296", false, false},
		{"-2147483648", true, true}, {"-2147483649", false, false},
		{"18446744073709551615", true, true}, {"18446744073709551616", false, false},
		{"037777777777", true, true}, {"040000000000", false, false},
		{"08", false, true}, {"0xFF", true, true}, {"-0X80000000", true, true},
		{"0b101", false, false}, {"1_2", false, false}, {"0x", false, false},
		{"1-2+3", false, true}, {"1 2\t3\n4", false, true}, {"1,2", false, false},
	} {
		for _, vector := range []bool{false, true} {
			want := tc.single
			if vector {
				want = tc.vector
			}
			if got, err := OID(tc.s, vector, nil); got != want || err != nil {
				t.Errorf("OID(%q,%v) = %v, %v, want %v", tc.s, vector, got, err, want)
			}
		}
	}
}

func TestTID(t *testing.T) {
	for _, tc := range []struct {
		s    string
		want bool
	}{
		{"(4294967295,65535)", true}, {"(-1,0)", true}, {"(08,08)", true},
		{"(4294967296,0)", false}, {"(1,65536)", false}, {"(1,-1)", false},
		{"(0x10,0)", false}, {"( 1, 2)", true}, {"(1 ,2)", false},
		{"(1,2", false}, {"(1,)", false}, {"(,2)", false}, {"1,2", false},
		// PostgreSQL 18 permits a prefix, a comma as the first delimiter and trailing data.
		{"foo(1,2)bar", true}, {",1,2)", true}, {"((1,2))", false},
	} {
		if got, err := TID(tc.s, nil); got != tc.want || err != nil {
			t.Errorf("TID(%q) = %v, %v, want %v", tc.s, got, err, tc.want)
		}
	}
}

func TestLSN(t *testing.T) {
	for _, s := range []string{"0/0", "ffffffff/FFFFFFFF", "16/B374D848"} {
		if !LSN(s) {
			t.Errorf("rejected %q", s)
		}
	}
	for _, s := range []string{"", "/0", "0/", "1/2/3", "000000000/0", "0/000000000", "0x1/2", " 1/2", "1/2 ", "1/G"} {
		if LSN(s) {
			t.Errorf("accepted %q", s)
		}
	}
}

func TestIdentifierCancel(t *testing.T) {
	cancel := errors.New("cancel")
	check := func() error { return cancel }
	for _, s := range []string{strings.Repeat(" ", 8192), strings.Repeat("0", 8192), strings.Repeat("1 ", 8192)} {
		if ok, err := OID(s, true, check); ok || err != cancel {
			t.Fatal(ok, err)
		}
	}
	if ok, err := TID(strings.Repeat("x", 8192)+"(1,2)", check); ok || err != cancel {
		t.Fatal(ok, err)
	}
}
