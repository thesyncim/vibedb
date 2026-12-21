package gateway

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/orderedkey"
)

// The orderedkey tuple a row is stored under is the placement mapper's
// canonical tuple, so a key routes by hashing its own bytes.
func TestOrderedKeyIsPlacementTuple(t *testing.T) {
	bad := 0
	for i := range 2000 {
		var k []byte
		switch i % 3 {
		case 0:
			k, _ = orderedkey.AppendStringString(nil, fmt.Sprintf("k%d\x00é", i), orderedkey.Ascending)
		case 1:
			k, _ = orderedkey.AppendNumberString(nil, fmt.Sprintf("%d.5e%d", i, i%7-3), orderedkey.Ascending)
		default:
			k, _ = orderedkey.AppendStringString(nil, fmt.Sprintf("a%d", i), orderedkey.Ascending)
			k, _ = orderedkey.AppendNumberString(k, fmt.Sprint(-i), orderedkey.Ascending)
		}
		arity := 1
		if i%3 == 2 {
			arity = 2
		}
		want, err := pointForOrderedCompositeKey(k, arity, 12)
		got, n, ok := distribution.NativePointForEncodedTuplePrefix(k, arity, 12)
		if err != nil || !ok || n != len(k) || got != want {
			bad++
			if bad < 3 {
				t.Logf("i=%d err=%v ok=%v n=%d len=%d eq=%v", i, err, ok, n, len(k), got == want)
			}
		}
	}
	if bad > 0 {
		t.Fatalf("%d mismatches", bad)
	}
}
