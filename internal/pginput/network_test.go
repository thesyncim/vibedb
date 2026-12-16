package pginput

import (
	"errors"
	"strings"
	"testing"
)

func TestNetwork(t *testing.T) {
	for _, tc := range []struct {
		s          string
		inet, cidr bool
	}{
		{"", false, false}, {"10", false, true}, {"10/8", true, true}, {"10/15", true, true}, {"10/16", false, true},
		{"10.1/8", true, false}, {"10.1/24", false, true}, {"0.0.0.0/0", true, true},
		{"192.0.2.5/24", true, false}, {"010.001.2.3/032", true, true}, {"256.0.0.1", false, false},
		{"1.2.3.4/33", false, false}, {"1.2.3.4/-1", false, false}, {"1.2.3.4/", false, false},
		{"1.2.3.4.", true, false}, {"1..2.3", false, false}, {"1.2.3.4 ", false, false},
		{"0x1/4", false, true}, {"0x1/3", false, false}, {"0xC00002/24", false, true}, {"0x123456789", false, false},
		{"::", true, true}, {"::1/0", true, false}, {"::/00", false, false}, {"::1/128", true, true},
		{"2001:db8::/32", true, true}, {"2001:db8::1/32", true, false}, {"2001:db8::/129", false, false},
		{"00000::", false, false}, {"1:2:3:4:5:6:7:8", true, true}, {"1:2:3:4:5:6:7::8", false, false},
		{"::1::", false, false}, {"fe80::1%en0", false, false}, {"1:2:3:4:5:6:7", false, false},
		{"::ffff:192.0.2.1/120", true, false}, {"::ffff:192.0.2/120", true, true},
		{"::ffff:192.0.02.1", false, false}, {"::ffff:192.0.2.256", false, false},
		{"::1:", false, false}, {"::1:/128", true, true}, {"::1.2./128", true, true},
	} {
		for _, network := range []bool{false, true} {
			want := tc.inet
			if network {
				want = tc.cidr
			}
			got, err := Network(tc.s, network, nil)
			if got != want || err != nil {
				t.Errorf("%q cidr=%t got %v, %v", tc.s, network, got, err)
			}
		}
	}
}

func TestNetworkCancellation(t *testing.T) {
	stop := errors.New("stop")
	for _, s := range []string{strings.Repeat("0", 8192) + ".0.0.0", "10.0.0.0/" + strings.Repeat("0", 8192)} {
		calls := 0
		ok, err := Network(s, false, func() error {
			calls++
			if calls == 3 {
				return stop
			}
			return nil
		})
		if ok || err != stop {
			t.Fatal(ok, err, calls)
		}
	}
}
