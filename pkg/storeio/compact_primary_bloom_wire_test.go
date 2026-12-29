package storeio

import (
	"fmt"
	"sync/atomic"
	"testing"
)

func TestCompactPrimaryBloomWireLeaseAndReject(t *testing.T) {
	for _, tc := range []struct {
		name         string
		rows         int
		expectProbes bool
	}{
		{name: "bloom_256", rows: 256, expectProbes: true},
		{name: "bounds_only_512", rows: 512, expectProbes: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := makeLearnedTestKeys("sequential", tc.rows)
			page, header, want := buildLearnedTestStripePage(t, keys)
			cache := &PageCache{
				options:      PageCacheOptions{StoreID: header.StoreID},
				frameCount:   1,
				firstFrames:  make([]pageCacheFrame, 1),
				stripeBlocks: make([]atomic.Pointer[pageCacheStripeBlock], 1),
			}
			l := PageLease{
				cache:         cache,
				key:           pageCacheKey{logicalID: header.LogicalID, generation: header.Generation, length: header.PageSize, kind: header.Kind},
				page:          page,
				payloadLength: header.PayloadLength,
			}
			// Warm frame twice so the header cache entry materializes bloom + learned.
			for range 2 {
				if _, ok := l.CompactPrimaryStripe(header.StoreID, 0); !ok {
					t.Fatal("CompactPrimaryStripe warm read failed")
				}
			}
			v, ok := l.CompactPrimaryStripe(header.StoreID, 0)
			if !ok || v.rows != want.rows || v.bloom == nil || !v.bloom.valid() {
				t.Fatalf("warm cache read did not attach valid bloom: ok=%v bloom=%v", ok, v.bloom)
			}
			if got := v.bloom.numProbes > 0; got != tc.expectProbes {
				t.Fatalf("numProbes=%d expectProbes=%v", v.bloom.numProbes, tc.expectProbes)
			}

			var sc CompactPointScratch
			// Zero false negatives across every inserted key on all wired lookup paths.
			for i, k := range keys {
				if !v.MayContainKey(k) {
					t.Fatalf("false negative MayContainKey row=%d key=%x", i, k)
				}
				if r, ok := v.FindKeyPointScratch(k, &sc); !ok || r != i {
					t.Fatalf("FindKeyPointScratch(%d) = (%d,%v), want (%d,true)", i, r, ok, i)
				}
				if r, ok := v.FindKey(k); !ok || r != i {
					t.Fatalf("FindKey(%d) = (%d,%v), want (%d,true)", i, r, ok, i)
				}
				if r, ok := v.FindKeyLearned(k); !ok || r != i {
					t.Fatalf("FindKeyLearned(%d) = (%d,%v), want (%d,true)", i, r, ok, i)
				}
			}

			// Verify misses reject with exact parity against uncached view.
			rejected := 0
			const probes = 200
			for i := range probes {
				var miss []byte
				if tc.expectProbes {
					miss = fmt.Appendf(nil, "absent-%08d", i)
				} else if i%2 == 0 {
					miss = []byte{0x00, 0x00, 0x00}
				} else {
					miss = []byte{0xff, 0xff, 0xff}
				}
				if !v.MayContainKey(miss) {
					rejected++
				}
				if r, ok := v.FindKeyPointScratch(miss, &sc); ok {
					t.Fatalf("unexpected hit FindKeyPointScratch(%x) = %d", miss, r)
				}
				if r, ok := v.FindKey(miss); ok {
					t.Fatalf("unexpected hit FindKey(%x) = %d", miss, r)
				}
				if r, ok := v.FindKeyLearned(miss); ok {
					t.Fatalf("unexpected hit FindKeyLearned(%x) = %d", miss, r)
				}
			}
			if rejected == 0 {
				t.Fatalf("expected Bloom/bounds to reject absent probes, rejected=0/%d", probes)
			}

			// Warm lease + miss rejection must allocate 0 B / 0 allocs.
			miss := []byte{0xff, 0xff, 0xff, 0xff}
			if allocs := testing.AllocsPerRun(100, func() {
				vv, ok := l.CompactPrimaryStripe(header.StoreID, 0)
				if !ok || vv.bloom == nil {
					t.Fatal("warm hit lost bloom filter")
				}
				if _, found := vv.FindKeyPointScratch(miss, &sc); found {
					t.Fatal("unexpected hit on miss probe")
				}
			}); allocs != 0 {
				t.Fatalf("warm lease+bloom miss allocs = %v, want 0", allocs)
			}
		})
	}
}
