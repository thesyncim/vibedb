package replication

import (
	"bytes"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestCompactBatchSIMDMatchesScalar(t *testing.T) {
	cases := []string{
		`""`,
		`"a"`,
		`"hello"`,
		`"0123456789abcde"`,
		`"0123456789abcdef"`,
		`"0123456789abcdefg"`,
		`"` + strings.Repeat("x", 30) + `"`,
		`"` + strings.Repeat("x", 31) + `"`,
		`"` + strings.Repeat("x", 32) + `"`,
		`"` + strings.Repeat("x", 33) + `"`,
		`"` + strings.Repeat("a", 63) + `\"` + strings.Repeat("b", 17) + `"`,
		`"escaped \\\\ backslash and \"quote\""`,
		`"unterminated`,
		`"trailing\`,
		`"bad`,
		`"` + strings.Repeat("café", 20) + `"`,
	}
	for i, s := range cases {
		b := []byte(s)
		// Also test with trailing JSON padding so SIMD loads cross string end.
		for _, pad := range []string{"", `,"next":"val"}`, strings.Repeat("z", 40)} {
			full := append(bytes.Clone(b), pad...)
			got := scanJSONStringEnd(full, 0)
			want := scanJSONStringEndScalar(full, 0)
			if got != want {
				t.Fatalf("case %d (%q, pad=%d): got=%d want=%d", i, s, len(pad), got, want)
			}
		}
	}
	// Non-quote start must fail closed identically.
	for _, s := range []string{"", "x", "123"} {
		b := []byte(s)
		if got, want := scanJSONStringEnd(b, 0), scanJSONStringEndScalar(b, 0); got != want {
			t.Fatalf("non-quote %q: got=%d want=%d", s, got, want)
		}
	}
}

func TestCompactBatchFastPathEdgeCases(t *testing.T) {
	muts := []Mutation{
		// Triggers int -> non-int transition for lazy recomputeHoleLCP.
		{Kind: MutationPut, Key: []byte("k_0001"), Value: []byte(fmt.Sprintf(`{"c":"USD","n":%d,"s":"pfx_12345","x":12345}`, int64(math.MinInt64)))},
		{Kind: MutationPut, Key: []byte("k_0002"), Value: []byte(fmt.Sprintf(`{"c":"USD","n":%d,"s":"pfx_12346","x":12346}`, int64(math.MaxInt64)))},
		{Kind: MutationPut, Key: []byte("k_0003"), Value: []byte(`{"c":"USD","n":-0,"s":"pfx_12347","x":"1234x"}`)},
		{Kind: MutationPut, Key: []byte("k_0004"), Value: []byte(`{"c":"USD","n":0,"s":"pfx_12348","x":"1234y"}`)},
		{Kind: MutationPut, Key: []byte("k_0005"), Value: []byte(`{"c":"USD","n":99,"s":"pfx_12349","x":"1234z"}`)},
		{Kind: MutationPut, Key: []byte("k_0006"), Value: []byte(`{"c":"USD","n":100,"s":"pfx_12350","x":"1234w"}`)},
		{Kind: MutationPut, Key: []byte("k_0007"), Value: []byte(`{"c":"USD","n":-1,"s":"pfx_12351","x":"1234v"}`)},
		{Kind: MutationPut, Key: []byte("k_0008"), Value: []byte(`{"c":"USD","n":123456789012345678,"s":"pfx_12352","x":"1234u"}`)},
		{Kind: MutationPut, Key: []byte("k_0009"), Value: []byte(`{"c":"USD","n":1234567890123456789,"s":"pfx_12353","x":"1234t"}`)},
	}
	var enc CompactBatchEncoder
	var cur CompactBatchCursor
	wire, err := enc.EncodeInto(nil, muts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cur.Open(wire); err != nil {
		t.Fatal(err)
	}
	var kBuf, vBuf []byte
	var tm hlc.StatementTimes
	for i := range muts {
		k, key, val, _, _, _, ok, decErr := cur.NextRowInto(kBuf, vBuf, &tm)
		if decErr != nil || !ok {
			t.Fatalf("row %d: ok=%v err=%v", i, ok, decErr)
		}
		if k != muts[i].Kind || !bytes.Equal(key, muts[i].Key) || !bytes.Equal(val, muts[i].Value) {
			t.Fatalf("row %d mismatch:\n got=%q %q\nwant=%q %q", i, key, val, muts[i].Key, muts[i].Value)
		}
	}
	if _, _, _, _, _, _, ok, decErr := cur.NextRowInto(kBuf, vBuf, &tm); decErr != nil || ok {
		t.Fatalf("trailing: ok=%v err=%v", ok, decErr)
	}

	// Verify byte-for-byte helpers on boundary lengths 0..24.
	for n := range 25 {
		a := bytes.Repeat([]byte("abcdefgh"), 4)[:n]
		b := bytes.Clone(a)
		if !equalBytesInline(a, b) {
			t.Fatalf("equalBytesInline equal n=%d", n)
		}
		if n > 0 {
			b[n-1] ^= 1
			if equalBytesInline(a, b) {
				t.Fatalf("equalBytesInline diff tail n=%d", n)
			}
			b[n-1] ^= 1
			b[0] ^= 1
			if equalBytesInline(a, b) {
				t.Fatalf("equalBytesInline diff head n=%d", n)
			}
		}
		if got := commonPrefix(a, a); len(got) != n {
			t.Fatalf("commonPrefix full n=%d got=%d", n, len(got))
		}
		if n > 0 {
			d := bytes.Clone(a)
			mid := n / 2
			d[mid] ^= 0xff
			if got := commonPrefix(a, d); len(got) != mid {
				t.Fatalf("commonPrefix mid n=%d mid=%d got=%d", n, mid, len(got))
			}
		}
	}
}
