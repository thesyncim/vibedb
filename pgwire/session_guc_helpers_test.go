package pgwire

import (
	"strings"
	"testing"
)

func TestSessionGUCTrimHelpersParityAndZeroAllocs(t *testing.T) {
	samples := []string{
		"",
		"   ",
		"\t\r\n 64MB \v\f",
		"'128kB'",
		`"  4GB  "`,
		"''\"\"  2TB  \"''",
		"\u00a064MB\u00a0",
		" \u00a0foo\t",
		"plain",
		"'unclosed",
	}
	for _, s := range samples {
		if got, want := trimSpaceExact(s), strings.TrimSpace(s); got != want {
			t.Fatalf("trimSpaceExact(%q) = %q, want %q", s, got, want)
		}
		if got, want := trimGUCQuoted(s), strings.TrimSpace(strings.Trim(s, "'\"")); got != want {
			t.Fatalf("trimGUCQuoted(%q) = %q, want %q", s, got, want)
		}
	}

	memCases := []struct {
		raw  string
		want int64
		ok   bool
	}{
		{"64MB", 64 << 20, true},
		{"' 4 kB '", 4 << 10, true},
		{`"1GB"`, 1 << 30, true},
		{"2tb", 2 << 40, true},
		{"512B", 512, true},
		{"8", 8 << 10, true},
		{"0", 0, false},
		{"-1MB", 0, false},
		{"128XB", 0, false},
		{"", 0, false},
	}
	for _, tc := range memCases {
		got, ok := parsePGMemoryBytes(tc.raw)
		if ok != tc.ok || got != tc.want {
			t.Fatalf("parsePGMemoryBytes(%q) = (%d, %v), want (%d, %v)", tc.raw, got, ok, tc.want, tc.ok)
		}
	}

	if allocs := testing.AllocsPerRun(100, func() {
		_, ok := parsePGMemoryBytes("' 64 MB '")
		if !ok {
			t.Fatal("expected ok")
		}
	}); allocs != 0 {
		t.Fatalf("parsePGMemoryBytes allocs/run = %v, want 0", allocs)
	}

	sess := &session{params: make(map[string]string)}
	if allocs := testing.AllocsPerRun(100, func() {
		if err := sess.startupParameter("user", "alice"); err != nil {
			t.Fatal(err)
		}
		if err := sess.startupParameter("options", "   \t  "); err != nil {
			t.Fatal(err)
		}
		if err := sess.startupParameter("replication", "false"); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("startupParameter allocs/run = %v, want 0", allocs)
	}
}
