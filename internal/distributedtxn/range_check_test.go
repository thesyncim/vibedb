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
