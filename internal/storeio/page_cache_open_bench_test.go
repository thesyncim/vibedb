package storeio

import (
	"fmt"
	"testing"
)

// BenchmarkPageCacheOpen measures cold directory construction, first verified
// read and deterministic release at small and larger resident budgets.
func BenchmarkPageCacheOpen(b *testing.B) {
	file, storeID, refs := newPageCacheFixture(b, 1)
	for _, mib := range []int64{1, 16, 64} {
		b.Run(fmt.Sprintf("%dMiB", mib), func(b *testing.B) {
			opts := PageCacheOptions{PageSize: pageCacheTestPageSize, MaxPageSize: 64 << 10, ResidentBytes: mib << 20, StoreID: storeID, Backend: BackendPortable}
			b.ReportAllocs()
			for b.Loop() {
				cache, err := NewPageCache(file, opts)
				if err != nil {
					b.Fatal(err)
				}
				lease, err := cache.Acquire(refs[0])
				if err != nil {
					b.Fatal(err)
				}
				lease.Release()
				if err := cache.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
