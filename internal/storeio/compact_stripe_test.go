package storeio

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

func buildAlphabetTestStripe(t testing.TB, variable bool) (*CompactPrimaryStripeView, [][]byte) {
	t.Helper()
	const rows = 200
	keys := make([][]byte, rows)
	records := make([]CommonPrimaryLeafRecord, rows)
	for i := range rows {
		if variable {
			// Variable-length middle over hex alphabet (encodes as compactStreamAlphabet).
			keys[i] = fmt.Appendf(nil, "team:%x:end", i*13+1)
		} else {
			// Fixed-length middle over hex alphabet (encodes as compactStreamAlphabet).
			keys[i] = fmt.Appendf(nil, "team:%06x:end", i*7+10)
		}
		records[i] = CommonPrimaryLeafRecord{
			Key:   keys[i],
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"id":%d,"k":"same","n":%d}`, i, i*3)},
			Slot:  uint8(i % CommonPrimaryLeafWideSlots),
		}
	}
	// Ensure sorted order for variable-length hex keys.
	if variable {
		for i := 1; i < len(records); i++ {
			for j := i; j > 0 && bytes.Compare(records[j-1].Key, records[j].Key) > 0; j-- {
				records[j-1], records[j] = records[j], records[j-1]
			}
		}
		for i := range records {
			keys[i] = records[i].Key
		}
	}
	storeID := [16]byte{9, 8, 7, 6, 5, 4, 3, 2, 1}
	builder := NewUnifiedPrimaryLeafBuilder()
	const extent = 65536
	page, err := EncodeCompactPrimaryStripe(
		make([]byte, extent), CommonPrimaryLeafHeader{
			StoreID: storeID, Generation: 1, Bucket: 0, PageSize: extent,
		},
		records, builder,
	)
	if err != nil {
		t.Fatalf("EncodeCompactPrimaryStripe: %v", err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{
			Offset: 4096, Length: extent, LogicalID: logicalID,
			Generation: 1, Kind: PagePrimaryLeaf,
		},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatalf("OpenCompactPrimaryStripe: %v", err)
	}
	return &view, keys
}

func TestFindAlphabetKeyMatchesRestartKey(t *testing.T) {
	for _, tc := range []struct {
		name     string
		variable bool
	}{
		{name: "fixed", variable: false},
		{name: "variable", variable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view, keys := buildAlphabetTestStripe(t, tc.variable)
			t.Logf("key.kind=%d rows=%d", view.key.kind, view.rows)
			// Check every present key.
			for i, k := range keys {
				gotRank, gotOK := view.FindKey(k)
				wantRank, wantOK := view.findRestartKey(k)
				if gotRank != wantRank || gotOK != wantOK {
					t.Fatalf("present key %q: got=(%d,%v) want=(%d,%v)", k, gotRank, gotOK, wantRank, wantOK)
				}
				if !gotOK || gotRank != i {
					t.Fatalf("present key %q: got=(%d,%v) want=(%d,true)", k, gotRank, gotOK, i)
				}
			}
			// Check misses: before first, between rows, after last, wrong prefix, short/long.
			misses := [][]byte{
				[]byte("a"),
				[]byte("team:"),
				[]byte("team:000000:end"),
				[]byte("team:000012:end"),
				[]byte("team:999999:end"),
				[]byte("team:000010:enx"),
				[]byte("team:000010:end!"),
				[]byte("teax:000010:end"),
				[]byte("zzzz"),
			}
			for _, k := range misses {
				_, gotOK := view.FindKey(k)
				_, wantOK := view.findRestartKey(k)
				if gotOK || wantOK {
					t.Fatalf("miss key %q: gotOK=%v wantOK=%v", k, gotOK, wantOK)
				}
			}
			if view.key.kind == compactStreamAlphabet {
				probe := keys[len(keys)/2]
				allocs := testing.AllocsPerRun(1000, func() {
					r, ok := view.findAlphabetKey(probe)
					if !ok || r != len(keys)/2 {
						t.Fatalf("findAlphabetKey mismatch: %d,%v", r, ok)
					}
				})
				if allocs != 0 {
					t.Fatalf("findAlphabetKey allocs = %.2f, want 0", allocs)
				}
			}
		})
	}
}

func TestPatchStableCanonicalReplacementScalarPatchAtRankParity(t *testing.T) {
	view, keys := buildAlphabetTestStripe(t, false)
	key := keys[42]
	rank, ok := view.FindKey(key)
	if !ok {
		t.Fatal("missing key")
	}
	doc := []byte(`{"id":42,"k":"same","n":999}`)
	var idxBuf [64]vibejson.IndexEntry
	var spans [64]UnifiedTokenSpan
	var canonDst [256]byte
	var scratchA [256]byte
	var scratchB [256]byte
	canonDstOut, cIdx, fastOK := AppendFastCanonicalASCIISpans(canonDst[:0], doc, spans[:0], 0)
	if !fastOK {
		idx, err := vibejson.BuildIndexOptions(doc, idxBuf[:], document.IndexOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var ws CanonicalWorkspace
		var err2 error
		canonDstOut, cIdx, err2 = AppendCanonicalIndexedSpans(canonDst[:0], idx, &ws, spans[:0])
		if err2 != nil {
			t.Fatal(err2)
		}
	}
	_ = canonDstOut
	slot, _ := view.PostingSlot(rank)
	patchA, _, resA, errA := view.PatchStableCanonicalReplacementScalarPatch(key, slot, cIdx, scratchA[:0])
	patchB, _, resB, errB := view.PatchStableCanonicalReplacementScalarPatchAtRank(rank, slot, cIdx, scratchB[:0])
	if errA != nil || errB != nil || patchA != patchB || resA != resB {
		t.Fatalf("mismatch: A=(%+v,%v,%v) B=(%+v,%v,%v)", patchA, resA, errA, patchB, resB, errB)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		_, _, _, err := view.PatchStableCanonicalReplacementScalarPatchAtRank(rank, slot, cIdx, scratchB[:0])
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("PatchStableCanonicalReplacementScalarPatchAtRank allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkFindAlphabetKeyVsRestartKey(b *testing.B) {
	view, keys := buildAlphabetTestStripe(b, false)
	if view.key.kind != compactStreamAlphabet {
		b.Skipf("encoded key.kind=%d, not alphabet", view.key.kind)
	}
	b.Run("findRestartKey", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok := view.findRestartKey(keys[i%len(keys)]); !ok {
				b.Fatal("miss")
			}
		}
	})
	b.Run("findAlphabetKey", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, ok := view.findAlphabetKey(keys[i%len(keys)]); !ok {
				b.Fatal("miss")
			}
		}
	})
}
