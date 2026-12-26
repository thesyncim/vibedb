package query

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestMatchDigitBlockLiteral(t *testing.T) {
	blk := &storeio.ColumnBlock{
		Kind:   storeio.ColumnBlockDigits,
		Prefix: []byte(`"acct-`),
		Suffix: []byte(`"`),
		Width:  5,
	}
	cases := []struct {
		target string
		want   int64
		ok     bool
	}{
		{"acct-00010", 10, true},
		{"acct-00000", 0, true},
		{"acct-99999", 99999, true},
		{"acct-10", 0, false},   // wrong zero-padding width
		{"acct-0010", 0, false}, // wrong zero-padding width
		{"acct-00010x", 0, false},
		{"ent-00010", 0, false},
		{"acct-abcde", 0, false},
		{"acct-", 0, false},
		{"acct--0001", 0, false},
	}
	for _, tc := range cases {
		got, ok := matchDigitBlockLiteral(blk, []byte(tc.target))
		if ok != tc.ok || (ok && got != tc.want) {
			t.Errorf("matchDigitBlockLiteral(%q) = (%d, %v), want (%d, %v)", tc.target, got, ok, tc.want, tc.ok)
		}
	}

	// Escaped prefix/suffix must fail closed.
	escaped := &storeio.ColumnBlock{
		Kind:   storeio.ColumnBlockDigits,
		Prefix: []byte(`"a\"-`),
		Suffix: []byte(`"`),
		Width:  4,
	}
	if _, ok := matchDigitBlockLiteral(escaped, []byte(`a"-0001`)); ok {
		t.Fatalf("expected escaped prefix to fail closed")
	}
}

func TestReadDigitEq(t *testing.T) {
	blk := &storeio.ColumnBlock{
		Kind:   storeio.ColumnBlockDigits,
		Prefix: []byte(`"acct-`),
		Suffix: []byte(`"`),
		Width:  5,
		Count:  5,
		Ints:   []int64{1, 10, 17, 10, 99},
	}
	var r colReader
	if !r.readDigitEq(blk, []byte("acct-00010")) {
		t.Fatal("readDigitEq returned false")
	}
	want := []int64{1, 0, 1, 0, 1}
	for i, w := range want {
		if r.dense[i] != w {
			t.Fatalf("dense[%d] = %d, want %d", i, r.dense[i], w)
		}
	}
	if string(r.dict[0].text) != "acct-00010" || string(r.dict[1].text) == "acct-00010" {
		t.Fatalf("unexpected dict entries: %q / %q", r.dict[0].text, r.dict[1].text)
	}
	// Impossible literal produces all mismatches (1) without failing.
	if !r.readDigitEq(blk, []byte("other-00010")) {
		t.Fatal("readDigitEq impossible literal returned false")
	}
	for i := range blk.Count {
		if r.dense[i] != 1 {
			t.Fatalf("impossible literal dense[%d] = %d, want 1", i, r.dense[i])
		}
	}
}

func TestIsSimpleJSONText(t *testing.T) {
	for _, tc := range []struct {
		s    string
		want bool
	}{
		{"", true},
		{"evt-00000001", true},
		{"person-0010", true},
		{`a"b`, false},
		{`a\b`, false},
		{"a\nb", false},
		{"a\tb", false},
		{"a\x00b", false},
	} {
		if got := isSimpleJSONText([]byte(tc.s)); got != tc.want {
			t.Errorf("isSimpleJSONText(%q) = %v, want %v", tc.s, got, tc.want)
		}
	}
}

func TestTopKPredEvalAndShortCircuit(t *testing.T) {
	var s fileSmallScan
	s.maskValColMap = []int{0, 1, 2, -1}
	s.topKIsConst = []bool{false, false, false, true}
	s.topKConst = []scalar{{}, {}, {}, {kind: kindNumber, isInt: true, ival: 1}}

	// deleted_at IS NULL (col 0) AND tenant_id = 1 (col 3, prefix-proven) AND (pinned = true (col 1) OR created_at < 50 (col 2))
	pred := &compiledPredicate{
		kind: predAnd,
		kids: []*compiledPredicate{
			{kind: predIsNull, col: 0},
			{kind: predCmp, col: 3, op: Eq, lit: scalar{kind: kindNumber, isInt: true, ival: 1}},
			{
				kind: predOr,
				kids: []*compiledPredicate{
					{kind: predCmp, col: 1, op: Eq, lit: scalar{kind: kindBool, bval: true}},
					{kind: predCmp, col: 2, op: Lt, lit: scalar{kind: kindNumber, isInt: true, ival: 50}},
				},
			},
		},
	}
	root := s.compileTopKPred(pred)
	if root < 0 {
		t.Fatalf("compileTopKPred returned %d, want >= 0", root)
	}

	vals := []storeio.CompactPointValue{
		{Kind: storeio.CompactPointNull},
		{Kind: storeio.CompactPointBool, BoolVal: true},
		{Kind: storeio.CompactPointInt64, IntVal: 100},
	}
	if !s.evalTopKNode(root, vals) {
		t.Fatal("expected match when deleted_at IS NULL and pinned=true")
	}
	vals[1].BoolVal = false
	if s.evalTopKNode(root, vals) {
		t.Fatal("expected reject when pinned=false and created_at=100")
	}
	vals[2].IntVal = 25
	if !s.evalTopKNode(root, vals) {
		t.Fatal("expected match when created_at=25 < 50")
	}
	vals[0] = storeio.CompactPointValue{Kind: storeio.CompactPointInt64, IntVal: 123}
	if s.evalTopKNode(root, vals) {
		t.Fatal("expected reject when deleted_at is non-null")
	}
}
