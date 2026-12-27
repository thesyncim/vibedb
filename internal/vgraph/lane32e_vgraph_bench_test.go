package vgraph

import (
	"context"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

func BenchmarkLane32E_VGraph(b *testing.B) {
	rng := rand.New(rand.NewPCG(3205, 3205))
	const (
		n = 16384
		m = 131072
	)
	r := randomAlgoReader(b, rng, n, m)
	defer r.Close()

	b.Run("TraverseTyped_Near2", func(b *testing.B) {
		var sc TraverseScratch
		sc.Prepare(n)
		dst := make([]uint32, 0, n)
		seeds := []uint32{0, 1, 2, 3}
		b.ReportAllocs()
		for b.Loop() {
			dst = r.TraverseTypedInto(seeds, 2, DirOut, EdgeFilter{}, &sc, dst[:0])
		}
		if len(dst) == 0 {
			b.Fatal("empty traversal")
		}
	})
	b.Run("TraverseTyped_Wide6", func(b *testing.B) {
		var sc TraverseScratch
		sc.Prepare(n)
		dst := make([]uint32, 0, n)
		seeds := []uint32{0, 1, 2, 3}
		b.ReportAllocs()
		for b.Loop() {
			dst = r.TraverseTypedInto(seeds, 6, DirOut, EdgeFilter{}, &sc, dst[:0])
		}
		if len(dst) == 0 {
			b.Fatal("empty traversal")
		}
	})
	b.Run("AccumulatePageRank_Unfiltered", func(b *testing.B) {
		rank := make([]float64, n)
		next := make([]float64, n)
		inv := 1.0 / float64(n)
		for i := range rank {
			rank[i] = inv
		}
		ctx := context.Background()
		b.ReportAllocs()
		for b.Loop() {
			clear(next)
			if _, err := AccumulatePageRank(ctx, r, nil, EdgeFilter{}, rank, next); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("AccumulatePageRank_Filtered", func(b *testing.B) {
		rank := make([]float64, n)
		next := make([]float64, n)
		inv := 1.0 / float64(n)
		for i := range rank {
			rank[i] = inv
		}
		ctx := context.Background()
		f := EdgeFilter{HasType: true, Type: 1}
		b.ReportAllocs()
		for b.Loop() {
			clear(next)
			if _, err := AccumulatePageRank(ctx, r, nil, f, rank, next); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("PPRInto_Top20", func(b *testing.B) {
		var sc PPRScratch
		sc.Prepare(n)
		dst := make([]PPRScore, 0, 32)
		seeds := []uint32{0, 7, 13}
		cfg := PPRConfig{TopK: 20, Dir: DirOut}
		b.ReportAllocs()
		for b.Loop() {
			dst = r.PPRInto(seeds, cfg, &sc, dst[:0])
		}
		if len(dst) == 0 {
			b.Fatal("empty PPR")
		}
	})
	b.Run("ShortestPath_BFS", func(b *testing.B) {
		var sc ShortestPathScratch
		sc.Prepare(n)
		path := make([]uint32, 0, 64)
		b.ReportAllocs()
		for b.Loop() {
			path, _, _ = r.ShortestPathInto(0, n-1, DirOut, EdgeFilter{}, nil, &sc, path[:0])
		}
	})
	b.Run("ShortestPath_Weighted", func(b *testing.B) {
		var sc ShortestPathScratch
		sc.Prepare(n)
		path := make([]uint32, 0, 64)
		wf := func(e CSREdge) uint64 { return uint64(e.Conf) + 1 }
		b.ReportAllocs()
		for b.Loop() {
			path, _, _ = r.ShortestPathInto(0, n-1, DirOut, EdgeFilter{}, wf, &sc, path[:0])
		}
	})
	b.Run("SCC_Unfiltered", func(b *testing.B) {
		var sc ComponentScratch
		sc.Prepare(n)
		members := make([]uint32, 0, n)
		offsets := make([]uint32, 0, n+1)
		b.ReportAllocs()
		for b.Loop() {
			members, offsets = r.StronglyConnectedComponentsInto(EdgeFilter{}, &sc, members[:0], offsets[:0])
		}
	})
	b.Run("WCC_Unfiltered", func(b *testing.B) {
		var sc ComponentScratch
		sc.Prepare(n)
		members := make([]uint32, 0, n)
		offsets := make([]uint32, 0, n+1)
		b.ReportAllocs()
		for b.Loop() {
			members, offsets = r.WeaklyConnectedComponentsInto(EdgeFilter{}, &sc, members[:0], offsets[:0])
		}
	})
	b.Run("FlatMap_u64U32_Get", func(b *testing.B) {
		var fm idxutil.FlatMap
		for i := range uint64(4096) {
			fm.Set(i*2654435761, uint32(i))
		}
		var sink uint32
		b.ReportAllocs()
		for b.Loop() {
			for i := range uint64(64) {
				v, _ := fm.Get(i * 2654435761)
				sink += v
			}
		}
		_ = sink
	})
}
