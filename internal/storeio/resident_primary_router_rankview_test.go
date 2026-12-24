package storeio

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/index"
)

func TestResidentPrimaryRankViewParityAndLiveUpdate(t *testing.T) {
	const count = 1024
	router := residentPrimaryRouterScalingFixture(t, count)
	view := router.BuildRankView()
	if view.Len() != count {
		t.Fatalf("view.Len() = %d, want %d", view.Len(), count)
	}
	for rank := range count {
		got, gok := view.RouteAtRank(rank, uint64(rank+1))
		want, wok := router.RouteAtRank(rank)
		if gok != wok || got.Ref != want.Ref || got.Bucket != want.Bucket || got.Rank() != want.Rank() {
			t.Fatalf("rank %d mismatch: got=%+v want=%+v", rank, got, want)
		}
	}
	if _, ok := view.RouteAtRank(-1, 0); ok {
		t.Fatal("expected false for negative rank")
	}
	if _, ok := view.RouteAtRank(count, 0); ok {
		t.Fatal("expected false for out-of-range rank")
	}

	// Verify in-place UpdateLeaf is immediately visible through RankView (zero stale Ref).
	targetRank := 512
	oldRoute, ok := router.RouteAtRank(targetRank)
	if !ok {
		t.Fatal("RouteAtRank target")
	}
	updatedRef := oldRoute.Ref
	updatedRef.Offset += 1 << 20
	updatedRef.Generation++
	router.UpdateLeaf(oldRoute, updatedRef, updatedRef.Generation)
	liveRoute, ok := view.RouteAtRank(targetRank, 99)
	if !ok || liveRoute.Ref != updatedRef || liveRoute.Hash != 99 {
		t.Fatalf("RankView observed stale Ref after UpdateLeaf: got=%+v want=%+v", liveRoute.Ref, updatedRef)
	}

	allocs := testing.AllocsPerRun(500, func() {
		r, rok := view.RouteAtRank(targetRank, 7)
		if !rok {
			t.Fatal("unexpected miss")
		}
		residentPrimaryRouterScalingRouteSink = r
	})
	if allocs != 0 {
		t.Fatalf("RankView.RouteAtRank allocs/run = %.2f, want 0", allocs)
	}

	// BuildRankViewInto reuses dst with exact parity and 0 allocs/run warm.
	dst := make([]*residentRouteCell, 0, count)
	reused := router.BuildRankViewInto(dst)
	if reused.Len() != count {
		t.Fatalf("reused.Len() = %d, want %d", reused.Len(), count)
	}
	for rank := range count {
		g, gok := reused.RouteAtRank(rank, uint64(rank+1))
		w, wok := view.RouteAtRank(rank, uint64(rank+1))
		if gok != wok || g.Ref != w.Ref || g.Bucket != w.Bucket || g.Rank() != w.Rank() {
			t.Fatalf("reused rank %d mismatch: got=%+v want=%+v", rank, g, w)
		}
	}
	intoAllocs := testing.AllocsPerRun(200, func() {
		v := router.BuildRankViewInto(dst)
		if v.Len() != count {
			t.Fatal("unexpected len")
		}
	})
	if intoAllocs != 0 {
		t.Fatalf("BuildRankViewInto warm allocs/run = %.2f, want 0", intoAllocs)
	}
}

func BenchmarkResidentPrimaryRankViewVsRoute(b *testing.B) {
	for _, count := range []int{1024, 16384} {
		router := residentPrimaryRouterScalingFixture(b, count)
		view := router.BuildRankView()
		fences := make([]uint64, count-1)
		for i := range count - 1 {
			fences[i] = uint64(i + 1)
		}
		lci, err := index.BuildLearnedCDF(fences, 4)
		if err != nil {
			b.Fatal(err)
		}
		const qCount = 4096
		rawKeys := make([][]byte, qCount)
		numKeys := make([]uint64, qCount)
		for i := range qCount {
			k := 1 + ((i * 7919) % (count - 1))
			numKeys[i] = uint64(k)
			rawKeys[i] = fmt.Appendf(nil, "f%06d", k)
		}
		mask := qCount - 1

		b.Run(fmt.Sprintf("leaves=%d/LCI1_RankView", count), func(b *testing.B) {
			b.ReportMetric(float64(lci.IndexBytes()), "idxB")
			b.ReportAllocs()
			var sink ResidentPrimaryRoute
			for i := range b.N {
				idx := i & mask
				rank := lci.FindLeaf(numKeys[idx], fences) + 1
				h := KeyHashBytes(router.storeID, rawKeys[idx])
				sink, _ = view.RouteAtRank(rank, h)
			}
			residentPrimaryRouterScalingRouteSink = sink
		})
		b.Run(fmt.Sprintf("leaves=%d/RankViewOnly", count), func(b *testing.B) {
			b.ReportAllocs()
			var sink ResidentPrimaryRoute
			for i := range b.N {
				idx := i & mask
				sink, _ = view.RouteAtRank(int(numKeys[idx]), numKeys[idx])
			}
			residentPrimaryRouterScalingRouteSink = sink
		})
		b.Run(fmt.Sprintf("leaves=%d/RouterRoute", count), func(b *testing.B) {
			b.ReportAllocs()
			var sink ResidentPrimaryRoute
			for i := range b.N {
				sink, _ = router.Route(rawKeys[i&mask])
			}
			residentPrimaryRouterScalingRouteSink = sink
		})
	}
}
