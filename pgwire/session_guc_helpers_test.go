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

	sess := &session{}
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

func TestGUCWave8PG18Parity(t *testing.T) {
	// Boolean prefix forms match PostgreSQL parse_bool.
	for _, valid := range []string{"1", "0", "t", "T", "tr", "tru", "true", "f", "fa", "fal", "fals", "false", "y", "ye", "yes", "n", "no", "on", "of", "off", "'t'", `"YES"`} {
		if err := requireBoolGUC(valid); err != nil {
			t.Fatalf("requireBoolGUC(%q) unexpected error: %v", valid, err)
		}
	}
	for _, invalid := range []string{"", "o", "maybe", "2", "truex", "'nope'"} {
		if err := requireBoolGUC(invalid); err == nil {
			t.Fatalf("requireBoolGUC(%q) succeeded, want error", invalid)
		}
	}

	// parsePGDurationMillis supports microseconds (us) with ceiling rounding for > 0.
	durCases := []struct {
		raw  string
		want int64
		ok   bool
	}{
		{"0us", 0, true},
		{"1us", 1, true},
		{"500us", 1, true},
		{"1000us", 1, true},
		{"1500us", 2, true},
		{"5000us", 5, true},
		{"'2500 us'", 3, true},
		{"-1us", 0, false},
		{"999999999999999999us", 0, false},
	}
	for _, tc := range durCases {
		got, err := parsePGDurationMillis(tc.raw)
		if (err == nil) != tc.ok || (tc.ok && got != tc.want) {
			t.Fatalf("parsePGDurationMillis(%q) = (%d, %v), want (%d, ok=%v)", tc.raw, got, err, tc.want, tc.ok)
		}
	}

	// SET TIME ZONE LOCAL resets TimeZone to default.
	cmd, err := parseSetCancelable("SET TIME ZONE LOCAL", nil)
	if err != nil || cmd.name != "TimeZone" || !cmd.reset {
		t.Fatalf("parseSetCancelable(SET TIME ZONE LOCAL) = (%+v, %v), want reset TimeZone", cmd, err)
	}
	cmd, err = parseSetCancelable("SET TIME ZONE 'LOCAL'", nil)
	if err != nil || cmd.name != "TimeZone" || cmd.reset || cmd.value != "LOCAL" {
		t.Fatalf("parseSetCancelable(SET TIME ZONE 'LOCAL') = (%+v, %v), want value LOCAL", cmd, err)
	}

	// Standard PG 18.6 enum/range/memory GUC validation.
	gucChecks := []struct {
		name    string
		valid   []string
		invalid []string
	}{
		{"xmloption", []string{"content", "DOCUMENT"}, []string{"invalid", ""}},
		{"bytea_output", []string{"hex", "ESCAPE"}, []string{"base64"}},
		{"IntervalStyle", []string{"postgres", "postgres_verbose", "sql_standard", "ISO_8601"}, []string{"compact"}},
		{"client_min_messages", []string{"debug5", "debug1", "log", "notice", "WARNING", "error"}, []string{"fatal", "panic"}},
		{"extra_float_digits", []string{"-15", "0", "1", "3"}, []string{"-16", "4", "abc"}},
		{"synchronous_commit", []string{"on", "off", "t", "f", "local", "remote_write", "REMOTE_APPLY"}, []string{"maybe"}},
		{"work_mem", []string{"64MB", "512kB", "4"}, []string{"bogus", "0", "-1MB"}},
	}
	for _, tc := range gucChecks {
		_, p, ok := lookupParameterFast(tc.name)
		if !ok || p.check == nil {
			t.Fatalf("parameter %q missing check function", tc.name)
		}
		for _, v := range tc.valid {
			if err := p.check(v); err != nil {
				t.Fatalf("%s check(%q) unexpected error: %v", tc.name, v, err)
			}
		}
		for _, v := range tc.invalid {
			if err := p.check(v); err == nil {
				t.Fatalf("%s check(%q) succeeded, want error", tc.name, v)
			}
		}
	}

	// End-to-end wire check: SET vibedb.typed_results = t/f and GUC rejections.
	c := connect(t)
	requireWireOK(t, c.query(`SET vibedb.typed_results = t`))
	if rows := rowsOf(t, c.query(`SHOW vibedb.typed_results`)); len(rows) != 1 || string(rows[0][0]) != "t" {
		t.Fatalf("SHOW vibedb.typed_results = %q, want t", rows)
	}
	desc := decodeRowDescription(t, find(t, c.query(`SELECT length('abc')`), msgRowDescription).body)
	if len(desc) != 1 || desc[0].oid != oidInt4 {
		t.Fatalf("typed_results=t SELECT length('abc') desc = %+v, want int4", desc)
	}
	requireWireOK(t, c.query(`SET vibedb.typed_results = f`))
	expectError(t, c.query(`SET xmloption = 'bogus'`), sqlstateInvalidParameterValue)
	expectError(t, c.query(`SET bytea_output = 'base64'`), sqlstateInvalidParameterValue)
	expectError(t, c.query(`SET IntervalStyle = 'bogus'`), sqlstateInvalidParameterValue)
	expectError(t, c.query(`SET extra_float_digits = 9`), sqlstateInvalidParameterValue)
	expectError(t, c.query(`SET work_mem = 'bogus'`), sqlstateInvalidParameterValue)
	requireWireOK(t, c.query(`SET statement_timeout = '2000us'`))
	requireWireOK(t, c.query(`SET TIME ZONE 'Europe/Lisbon'`))
	requireWireOK(t, c.query(`SET TIME ZONE LOCAL`))
	if rows := rowsOf(t, c.query(`SHOW TimeZone`)); len(rows) != 1 || string(rows[0][0]) != "UTC" {
		t.Fatalf("SHOW TimeZone after SET TIME ZONE LOCAL = %q, want UTC", rows)
	}
}
