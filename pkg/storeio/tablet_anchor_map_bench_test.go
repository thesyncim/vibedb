package storeio

import (
	"fmt"
	"testing"
)

var (
	tabletAnchorMapBenchmarkRoute  TabletAnchorMapRoute
	tabletAnchorMapBenchmarkID     BucketID
	tabletAnchorMapBenchmarkImage  []byte
	tabletAnchorMapBenchmarkCursor TabletAnchorMapCursor
)

func BenchmarkTabletAnchorMapRoute(b *testing.B) {
	anchors := tabletAnchorMapTestAnchors(4300)
	view := openTabletAnchorMapTest(b, anchors)
	key := []byte("tenant/0042/document/00054321")
	hash := KeyHashBytes(tabletAnchorMapTestSeed, key)
	b.ReportMetric(view.BytesPerAnchor(), "B/anchor")
	b.ReportMetric(view.BytesPerAnchor()/230, "B/document")

	b.Run("hash-included", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var route TabletAnchorMapRoute
		for b.Loop() {
			route = view.Route(tabletAnchorMapTestSeed, key)
		}
		tabletAnchorMapBenchmarkRoute = route
		b.ReportMetric(view.BytesPerAnchor(), "B/anchor")
		b.ReportMetric(view.BytesPerAnchor()/230, "B/document")
	})
	b.Run("reused-hash", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var route TabletAnchorMapRoute
		for b.Loop() {
			route = view.RouteHashed(hash, key)
		}
		tabletAnchorMapBenchmarkRoute = route
		b.ReportMetric(view.BytesPerAnchor(), "B/anchor")
		b.ReportMetric(view.BytesPerAnchor()/230, "B/document")
	})
	b.Run("lower-bound", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var cursor TabletAnchorMapCursor
		for b.Loop() {
			cursor = view.LowerBound(key)
		}
		tabletAnchorMapBenchmarkCursor = cursor
		b.ReportMetric(view.BytesPerAnchor(), "B/anchor")
		b.ReportMetric(view.BytesPerAnchor()/230, "B/document")
	})
	b.Run("walk-256", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var bucket BucketID
		for b.Loop() {
			cursor := view.LowerBound(key)
			for range 256 {
				bucket, _ = cursor.Bucket()
				cursor.Next()
			}
		}
		tabletAnchorMapBenchmarkID = bucket
		b.ReportMetric(view.BytesPerAnchor(), "B/anchor")
		b.ReportMetric(view.BytesPerAnchor()/230, "B/document")
	})
}

func BenchmarkTabletAnchorMapCOWBatchRewrite(b *testing.B) {
	anchors := tabletAnchorMapTestAnchors(4300)
	view := openTabletAnchorMapTest(b, anchors)
	maxFence := int(view.maxFence)
	scratch := make([]byte, maxFence*2)
	dst := make([]byte, 1<<20)

	for _, editCount := range []int{1, 8} {
		edits := make([]TabletAnchorMapEdit, editCount)
		for rank := range edits {
			// Existing fences are multiples of 230; these lie strictly between
			// neighbors and model batched ordered-leaf splits.
			value := 500_001 + rank*10_001
			edits[rank] = TabletAnchorMapEdit{
				Operation: TabletAnchorMapInsert,
				Fence: []byte(fmt.Sprintf(
					"tenant/0042/document/%08d", value,
				)),
				Bucket: BucketID(10_000 + rank),
			}
		}
		b.Run(fmt.Sprintf("%d-insert", editCount), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(view.PersistentBytes())))
			b.ResetTimer()
			var image []byte
			for b.Loop() {
				var err error
				image, err = view.ApplyBatch(
					dst, scratch, view.header.Generation+1, edits,
				)
				if err != nil {
					b.Fatal(err)
				}
			}
			tabletAnchorMapBenchmarkImage = image
		})
	}
}
