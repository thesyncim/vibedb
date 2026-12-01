package distributedtxn

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestManifestLayoutMatchesBuilderPages checks that the size-only layout and
// the encoder agree page for page, including page breaks forced by long,
// low-prefix identities and the uncompressed first entry of each page.
func TestManifestLayoutMatchesBuilderPages(t *testing.T) {
	random := rand.New(rand.NewPCG(7, 11))
	identity := func(length int) []byte {
		out := make([]byte, length)
		for i := range out {
			out[i] = 'a' + byte(random.IntN(26))
		}
		return out
	}
	for _, shape := range []struct {
		name            string
		count           int
		distribution    int
		shardMin, shard int
		duplicates      bool
	}{
		{name: "one", count: 1, distribution: 4, shardMin: 1, shard: 8},
		{name: "short", count: 900, distribution: 4, shardMin: 1, shard: 16},
		{name: "max_width", count: 4000, distribution: MaxShardIdentityBytes, shardMin: 200, shard: MaxShardIdentityBytes},
		{name: "duplicates", count: 600, distribution: 32, shardMin: 1, shard: 64, duplicates: true},
	} {
		t.Run(shape.name, func(t *testing.T) {
			refs := make([]TransactionTargetRef, 0, shape.count)
			for range shape.count {
				ref := manifestTarget(uint64(len(refs)))
				ref.Distribution = identity(1 + random.IntN(shape.distribution))
				ref.Shard = identity(shape.shardMin + random.IntN(shape.shard-shape.shardMin+1))
				refs = append(refs, ref)
			}
			slices.SortFunc(refs, func(a, b TransactionTargetRef) int { return compareTargetIdentity(a, b) })
			refs = slices.CompactFunc(refs, func(a, b TransactionTargetRef) bool { return compareTargetIdentity(a, b) == 0 })
			if shape.duplicates {
				// The builder folds an exact duplicate; the layout must too.
				for i := len(refs) - 1; i >= 0; i -= 3 {
					refs = slices.Insert(refs, i, refs[i])
				}
			}
			var pages []int
			builder, err := NewManifestBuilder(make([]byte, ManifestSegmentBytes), func(segment ManifestSegment) error {
				pages = append(pages, len(segment.Raw))
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			var layout ManifestLayout
			var sized []int
			for i := range refs {
				if err := builder.Append(refs[i]); err != nil {
					t.Fatalf("builder %d: %v", i, err)
				}
				closed, err := layout.Append(refs[i].Distribution, refs[i].Shard)
				if err != nil {
					t.Fatalf("layout %d: %v", i, err)
				}
				if closed != 0 {
					sized = append(sized, closed)
				}
			}
			descriptor, err := builder.Seal()
			if err != nil {
				t.Fatal(err)
			}
			closed, err := layout.Seal()
			if err != nil {
				t.Fatal(err)
			}
			sized = append(sized, closed)
			if !slices.Equal(pages, sized) || layout.SegmentCount() != descriptor.SegmentCount {
				t.Fatalf("builder pages=%v (%d) layout=%v (%d)", pages, descriptor.SegmentCount, sized, layout.SegmentCount())
			}
			total := 0
			for _, page := range sized {
				total += page
			}
			if uint64(total) != descriptor.EncodedBytes {
				t.Fatalf("layout bytes=%d descriptor=%d", total, descriptor.EncodedBytes)
			}
			t.Logf("targets=%d pages=%d bytes=%d", len(refs), len(pages), total)
		})
	}
}

func TestManifestLayoutRejectsWhatTheBuilderRejects(t *testing.T) {
	var layout ManifestLayout
	if _, err := layout.Append([]byte("b"), []byte("s")); err != nil {
		t.Fatal(err)
	}
	if _, err := layout.Append([]byte("a"), []byte("s")); err == nil {
		t.Fatal("layout accepted a reordered identity")
	}
	var empty ManifestLayout
	if _, err := empty.Seal(); err == nil {
		t.Fatal("layout sealed an empty manifest")
	}
	var invalid ManifestLayout
	if _, err := invalid.Append(bytes.Repeat([]byte{'x'}, MaxShardIdentityBytes+1), []byte("s")); err == nil {
		t.Fatal("layout accepted an oversized distribution")
	}
}
