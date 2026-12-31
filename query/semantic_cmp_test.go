package query

import (
	"bytes"
	"hash/maphash"
	"testing"
)

func TestSemanticIntervalCompare(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"1 day", "24:00:00", 0},
		{"1 mon", "30 days", 0},
		{"1 year", "360 days", 0},
		{"-1 day 2 hours", "-22:00:00", 0},
		{"2 days -1 hour", "47:00:00", 0},
		{"24:00:00", "25:00:00", -1},
		{"3 days", "71:00:00", 1},
		{"1 mon 1 day", "31 days 00:00:00", 0},
		{"-1 mon", "-30 days", 0},
		{"0", "00:00:00", 0},
	}
	for _, tc := range cases {
		sa := scalar{kind: kindString, sval: tc.a}
		sb := scalar{kind: kindString, sval: tc.b}
		if got := compareSemantic(semanticInterval, sa, sb); got != tc.want {
			t.Errorf("interval(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
		if got := compareSemantic(semanticInterval, sb, sa); got != -tc.want {
			t.Errorf("interval(%q, %q) = %d, want %d", tc.b, tc.a, got, -tc.want)
		}
		ka := appendSemanticGroupKey(nil, semanticInterval, sa)
		kb := appendSemanticGroupKey(nil, semanticInterval, sb)
		if eq := bytes.Equal(ka, kb); eq != (tc.want == 0) {
			t.Errorf("interval group key eq(%q, %q) = %v, want %v", tc.a, tc.b, eq, tc.want == 0)
		}
		seed := maphash.MakeSeed()
		if tc.want == 0 && hashSemanticValue(seed, semanticInterval, sa) != hashSemanticValue(seed, semanticInterval, sb) {
			t.Errorf("interval hash mismatch for equal %q and %q", tc.a, tc.b)
		}
	}
}

func TestSemanticTimeTZCompare(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		// Same UTC instant (08:00), ordered by PG zone offset (seconds west of UTC).
		{"10:00:00+02", "08:00:00+00", -1},
		{"10:00:00+02", "09:00:00+01", -1},
		{"10:00:00+02", "03:00:00-05", -1},
		{"09:00:00+01", "08:00:00+00", -1},
		{"10:00:00+00", "10:00:00+00", 0},
		{"10:00:00+02", "10:00:00+02:00", 0},
		// Different UTC instants.
		{"10:00:00+02", "10:30:00+01", -1}, // 08:00 < 09:30
		{"10:00:00+00", "10:30:00+01", 1},  // 10:00 > 09:30
		{"08:00:00+00", "09:00:00+00", -1},
	}
	for _, tc := range cases {
		sa := scalar{kind: kindString, sval: tc.a}
		sb := scalar{kind: kindString, sval: tc.b}
		if got := compareSemantic(semanticTimeTZ, sa, sb); got != tc.want {
			t.Errorf("timetz(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
		if got := compareSemantic(semanticTimeTZ, sb, sa); got != -tc.want {
			t.Errorf("timetz(%q, %q) = %d, want %d", tc.b, tc.a, got, -tc.want)
		}
		ka := appendSemanticGroupKey(nil, semanticTimeTZ, sa)
		kb := appendSemanticGroupKey(nil, semanticTimeTZ, sb)
		if eq := bytes.Equal(ka, kb); eq != (tc.want == 0) {
			t.Errorf("timetz group key eq(%q, %q) = %v, want %v", tc.a, tc.b, eq, tc.want == 0)
		}
		seed := maphash.MakeSeed()
		if tc.want == 0 && hashSemanticValue(seed, semanticTimeTZ, sa) != hashSemanticValue(seed, semanticTimeTZ, sb) {
			t.Errorf("timetz hash mismatch for equal %q and %q", tc.a, tc.b)
		}
	}
}

func TestSemanticJSONBComparePG18(t *testing.T) {
	// Verified directly against PostgreSQL 18.6 (COLLATE "C").
	cases := []struct {
		a, b string
		want int
	}{
		// Top-level empty array quirk: [] < null < string < number < bool < [x] < {}
		{`[]`, `null`, -1},
		{`[]`, `{}`, -1},
		{`[]`, `[1]`, -1},
		{`null`, `"a"`, -1},
		{`"a"`, `1`, -1},
		{`1`, `false`, -1},
		{`false`, `true`, -1},
		{`true`, `[1]`, -1},
		{`[1]`, `{}`, -1},
		// Nested empty array follows normal rank: [] (array) > null.
		{`[[]]`, `[null]`, 1},
		{`[[1]]`, `[{}]`, -1},
		// Arrays: length first, then element-by-element.
		{`[2]`, `[1, 1]`, -1},
		{`[1, 2]`, `[1, 10]`, -1},
		{`[1, 2.0]`, `[1.0, 2]`, 0},
		// Objects: pair count first, then (len,bytes)-sorted keys compared bytewise then value.
		{`{"a":1,"b":2}`, `{"z":9}`, 1},
		{`{"a":1}`, `{"z":1}`, -1},
		{`{"aa":1}`, `{"b":1}`, -1},
		{`{"z":1,"aa":2}`, `{"a":1,"zz":2}`, 1},
		{`{"b": 2, "a": 1}`, `{"a":1,"b":2}`, 0},
		{`{"a":1,"a":2}`, `{"a":2}`, 0},
		{`{"k":5}`, `{"k":5.0}`, 0},
		{`{"k":1e2}`, `{"k":100}`, 0},
		// Numbers: exact decimal, >53-bit precision.
		{`9007199254740992`, `9007199254740993`, -1},
		{`-0.0`, `0`, 0},
		// Strings: decoded escapes.
		{`"\u0041"`, `"A"`, 0},
		{`"a"`, `"b"`, -1},
	}
	for _, tc := range cases {
		sa := scalar{kind: kindString, sval: tc.a}
		sb := scalar{kind: kindString, sval: tc.b}
		if got := compareSemantic(semanticJSONB, sa, sb); got != tc.want {
			t.Errorf("jsonb(%s, %s) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
		if got := compareSemantic(semanticJSONB, sb, sa); got != -tc.want {
			t.Errorf("jsonb(%s, %s) = %d, want %d", tc.b, tc.a, got, -tc.want)
		}
		ka := appendSemanticGroupKey(nil, semanticJSONB, sa)
		kb := appendSemanticGroupKey(nil, semanticJSONB, sb)
		if eq := bytes.Equal(ka, kb); eq != (tc.want == 0) {
			t.Errorf("jsonb group key eq(%s, %s) = %v (%q vs %q), want %v", tc.a, tc.b, eq, ka, kb, tc.want == 0)
		}
		seed := maphash.MakeSeed()
		if tc.want == 0 && hashSemanticValue(seed, semanticJSONB, sa) != hashSemanticValue(seed, semanticJSONB, sb) {
			t.Errorf("jsonb hash mismatch for equal %s and %s", tc.a, tc.b)
		}
	}
}

func TestSemanticJSONBR2UnquotedStrings(t *testing.T) {
	cases := []struct {
		name   string
		unq    scalar
		quoted scalar
	}{
		{
			name:   "empty",
			unq:    scalar{kind: kindString, sval: ""},
			quoted: scalar{kind: kindString, sval: "", raw: []byte(`""`)},
		},
		{
			name:   "plain",
			unq:    scalar{kind: kindString, sval: "hello"},
			quoted: scalar{kind: kindString, sval: "hello", raw: []byte(`"hello"`)},
		},
		{
			name:   "escaped",
			unq:    scalar{kind: kindString, sval: "a\"b\nc"},
			quoted: scalar{kind: kindString, sval: "a\"b\nc", raw: []byte(`"a\"b\nc"`)},
		},
		{
			name:   "spaces",
			unq:    scalar{kind: kindString, sval: "   "},
			quoted: scalar{kind: kindString, sval: "   ", raw: []byte(`"   "`)},
		},
	}
	seed := maphash.MakeSeed()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ku := appendSemanticGroupKey(nil, semanticJSONB, tc.unq)
			kq := appendSemanticGroupKey(nil, semanticJSONB, tc.quoted)
			if !bytes.Equal(ku, kq) {
				t.Fatalf("group key mismatch: %q vs %q", ku, kq)
			}
			if su, sq := semanticGroupKeyBytes(semanticJSONB, tc.unq), semanticGroupKeyBytes(semanticJSONB, tc.quoted); su != sq {
				t.Fatalf("group key size mismatch: %d vs %d", su, sq)
			}
			if hu, hq := hashSemanticValue(seed, semanticJSONB, tc.unq), hashSemanticValue(seed, semanticJSONB, tc.quoted); hu != hq {
				t.Fatalf("hash mismatch: %x vs %x", hu, hq)
			}
		})
	}
}
