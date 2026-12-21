package distributedtxn

import (
	"bytes"
	"crypto/sha256"
	"testing"
)

// FuzzRangeChecksCanonical checks that every payload OpenRangeChecks
// accepts re-encodes to the same bytes, so a replica that accepts a payload
// decides the same checks as every other.
func FuzzRangeChecksCanonical(f *testing.F) {
	seed := []RangeCheck{
		{Relation: 1, Owner: ID{1}, After: []byte("a"), Through: []byte("m")},
		{Relation: 2, Owner: ID{2}},
	}
	seed[0].Rows.AddRow([]byte("b"), 1, sha256.Sum256([]byte("1")))
	payload, err := AppendRangeChecks(nil, seed)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(payload)
	f.Add([]byte{1, 0})
	f.Fuzz(func(t *testing.T, src []byte) {
		it, err := OpenRangeChecks(src)
		if err != nil {
			return
		}
		var checks []RangeCheck
		for it.Next() {
			checks = append(checks, it.Check())
		}
		again, err := AppendRangeChecks(nil, checks)
		if err != nil || !bytes.Equal(again, src) {
			t.Fatalf("accepted payload is not canonical: %x vs %x (%v)", src, again, err)
		}
	})
}

// TestRangeChecksCarryAnyCount: a payload holds as many checks as fit its
// byte bound, its count is a canonical uvarint, and a payload past the
// bound or with a non-minimal count is refused.
func TestRangeChecksCarryAnyCount(t *testing.T) {
	const n = 5000
	checks := make([]RangeCheck, n)
	for i := range checks {
		checks[i] = RangeCheck{Relation: uint16(1 + i%7), Owner: ID{1, byte(i)}, After: []byte{byte(i >> 8), byte(i)}, Through: []byte{byte(i >> 8), byte(i), 1}}
		checks[i].Rows.AddRow(checks[i].Through, 1, sha256.Sum256([]byte{byte(i)}))
	}
	payload, err := AppendRangeChecks(nil, checks)
	if err != nil {
		t.Fatal(err)
	}
	it, err := OpenRangeChecks(payload)
	if err != nil || it.Count() != n {
		t.Fatalf("open %d checks: %v (count %d)", n, err, it.Count())
	}
	for i := 0; it.Next(); i++ {
		got := it.Check()
		if got.Relation != checks[i].Relation || !bytes.Equal(got.After, checks[i].After) || got.Rows != checks[i].Rows {
			t.Fatalf("check %d = %+v, want %+v", i, got, checks[i])
		}
	}
	// A non-minimal count (0x80|lo, 0x00 for a one-byte value) is refused.
	one, err := AppendRangeChecks(nil, checks[:1])
	if err != nil {
		t.Fatal(err)
	}
	padded := append([]byte{one[0] | 0x80, 0}, one[1:]...)
	if _, err := OpenRangeChecks(padded); err == nil {
		t.Fatal("non-minimal count accepted")
	}
	// Past the payload bound.
	big := make([]RangeCheck, MaxRangeCheckPayloadBytes/(rangeCheckFixedBytes+1)+1)
	for i := range big {
		big[i] = RangeCheck{Relation: 1, Owner: ID{1}, After: []byte{byte(i)}}
	}
	over, err := AppendRangeChecks(nil, big)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRangeChecks(over); err == nil {
		t.Fatalf("payload of %d bytes past the %d-byte bound accepted", len(over), MaxRangeCheckPayloadBytes)
	}
}
