package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

var errSeekTestStop = errors.New("seek test stop")

// assertCurrentSeekMatchesOracle checks RangeFromRawCurrentBuffer against
// the oracle at many lower bounds: every visited row is at or above lower,
// rows come in order with their current values, and a callback stop after
// limit rows ends the scan.
func assertCurrentSeekMatchesOracle(t *testing.T, collection *Table, oracle map[string][]byte, rng *rand.Rand) {
	t.Helper()
	keys := make([]string, 0, len(oracle))
	for key := range oracle {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	lowers := []string{"", "\x00", "primary-key-", "zzzz"}
	for range 40 {
		k := keys[rng.IntN(len(keys))]
		lowers = append(lowers, k, k+"\x00", k[:len(k)-1])
	}
	var scratch []byte
	for _, lower := range lowers {
		start, _ := slices.BinarySearch(keys, lower)
		for _, limit := range []int{1, 7, len(keys) + 1} {
			want := keys[start:min(len(keys), start+limit)]
			var got []string
			var err error
			scratch, err = collection.RangeFromRawCurrentBuffer([]byte(lower), scratch, func(key, value []byte) error {
				if !bytes.Equal(value, oracle[string(key)]) {
					return fmt.Errorf("key %q value %q, want %q", key, value, oracle[string(key)])
				}
				got = append(got, string(key))
				if len(got) == limit {
					return errSeekTestStop
				}
				return nil
			})
			if err != nil && !errors.Is(err, errSeekTestStop) {
				t.Fatalf("lower %q limit %d: %v", lower, limit, err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("lower %q limit %d: got %d rows %q.., want %d rows", lower, limit, len(got), got[:min(3, len(got))], len(want))
			}
		}
	}
}

func TestRangeFromRawCurrentBufferSeeksRootedAndOverlay(t *testing.T) {
	fixture := openConcurrentPrimaryTestFixture(t, 3000, concurrentPrimaryTestOptions())
	collection := fixture.collection
	oracle := bufferedCurrentScanOracle(fixture)
	rng := rand.New(rand.NewPCG(7, 11))
	// Rooted: no overlay yet.
	assertCurrentSeekMatchesOracle(t, collection, oracle, rng)
	// Overlay edits across the keyspace: replacements, deletes and inserts
	// between existing keys, including in the first and last leaves.
	for i := range 120 {
		idx := rng.IntN(len(fixture.keys))
		key := fixture.keys[idx]
		switch i % 3 {
		case 0:
			if _, ok := oracle[key]; ok {
				putBufferedCurrentScanRow(t, collection, oracle, key, []byte(fmt.Sprintf(`{"seek":"replace","i":%d}`, i)), false)
			}
		case 1:
			if _, ok := oracle[key]; ok {
				deleteBufferedCurrentScanRow(t, collection, oracle, key)
			}
		default:
			if _, ok := oracle[key+"-ins"]; ok {
				continue
			}
			putBufferedCurrentScanRow(t, collection, oracle, key+"-ins", []byte(fmt.Sprintf(`{"seek":"insert","i":%d}`, i)), true)
		}
	}
	putBufferedCurrentScanRow(t, collection, oracle, "\x01first", []byte(`{"seek":"first"}`), true)
	putBufferedCurrentScanRow(t, collection, oracle, "zzzz-last", []byte(`{"seek":"last"}`), true)
	if !collection.primaryUnifiedOverlay.hasPending() {
		t.Fatal("setup left no overlay pending")
	}
	assertCurrentSeekMatchesOracle(t, collection, oracle, rng)
}
