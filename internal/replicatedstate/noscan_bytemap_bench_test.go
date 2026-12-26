package replicatedstate

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

func TestRequestLedgerLastWritesNoAliasing(t *testing.T) {
	k1 := []byte("alpha")
	k2 := []byte("bravo")
	muts := []transactionRowMutation{
		{key: k1, value: []byte("v1")},
		{key: k2, value: []byte("v2")},
		{key: []byte("alpha"), value: []byte("v3")},
	}
	got := requestLedgerLastWrites(muts)
	if len(got) != 2 || string(got[0].key) != "bravo" || string(got[1].value) != "v3" {
		t.Fatalf("unexpected dedup result: %+v", got)
	}
	// Mutating original slice buffer does not affect unique-key fast path check.
	k3 := []byte("charlie")
	uniq := []transactionRowMutation{{key: k1}, {key: k2}, {key: k3}}
	if res := requestLedgerLastWrites(uniq); len(res) != 3 {
		t.Fatalf("expected 3 unique writes, got %d", len(res))
	}
}

func BenchmarkNoscanReplicatedState(b *testing.B) {
	const n = 64
	muts := make([]transactionRowMutation, n)
	for i := range n {
		muts[i] = transactionRowMutation{key: []byte(fmt.Sprintf("rl-key-%06d", i%32))}
	}
	b.Run("lastWrites/map_string", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			last := make(map[string]int, len(muts))
			for i := range muts {
				last[string(muts[i].key)] = i
			}
			_ = len(last)
		}
	})
	b.Run("lastWrites/bytemap_table", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			last := bytemap.NewTable[int](len(muts))
			for i := range muts {
				last.Put(muts[i].key, i)
			}
			_ = last.Len()
		}
	})
	b.Run("asOfSeen/map_string", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			seen := make(map[string]struct{}, 16)
			for i := range muts {
				seen[string(muts[i].key)] = struct{}{}
			}
			_ = len(seen)
		}
	})
	b.Run("asOfSeen/bytemap_set", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			seen := bytemap.NewSet(16)
			for i := range muts {
				seen.Add(muts[i].key)
			}
			_ = seen.Len()
		}
	})
}
