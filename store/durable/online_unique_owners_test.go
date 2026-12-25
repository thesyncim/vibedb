package durable

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestOnlineUniqueOwnersZeroAllocsAndDelete(t *testing.T) {
	var o onlineUniqueOwners
	o.reserve(128)
	keys := make([][]byte, 64)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "uniq-term-%06d", i)
		o.set(keys[i], storeio.BucketID(i+1))
	}
	// Delete even entries, verify odd intact and even absent.
	for i := 0; i < len(keys); i += 2 {
		o.del(keys[i])
	}
	for i, k := range keys {
		got, ok := o.get(k)
		if i%2 == 0 {
			if ok {
				t.Fatalf("expected deleted key %d absent", i)
			}
		} else if !ok || got != storeio.BucketID(i+1) {
			t.Fatalf("key %d: got (%v, %v)", i, got, ok)
		}
	}
	// Re-insert one deleted key and verify zero allocs warm on get/overwrite.
	target := keys[1]
	miss := []byte("missing-uniq-term")
	if a := alloctest.PerRun(100, func() {
		if _, ok := o.get(target); !ok {
			t.Fatal("missing target")
		}
		if _, ok := o.get(miss); ok {
			t.Fatal("unexpected hit")
		}
		o.set(target, 99)
	}); a != 0 {
		t.Fatalf("warm get/overwrite allocated %v times, want 0", a)
	}
}

func TestOnlineUniqueOwnersGCPauseReport(t *testing.T) {
	const n = 65536
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "uniq-owner-key-%08d", i)
	}
	measure := func(label string, build func() any) {
		runtime.GC()
		keep := build()
		var best time.Duration
		for i := range 3 {
			start := time.Now()
			runtime.GC()
			d := time.Since(start)
			if i == 0 || d < best {
				best = d
			}
		}
		runtime.KeepAlive(keep)
		t.Logf("%-12s | entries=%d | best runtime.GC()=%v", label, n, best)
	}
	measure("map[string]", func() any {
		m := make(map[string]storeio.BucketID, n)
		for i, k := range keys {
			m[string(k)] = storeio.BucketID(i)
		}
		return m
	})
	measure("noscan-slab", func() any {
		var o onlineUniqueOwners
		o.reserve(n)
		for i, k := range keys {
			o.set(k, storeio.BucketID(i))
		}
		return o
	})
}

func BenchmarkOnlineUniqueOwnersLookup(b *testing.B) {
	const n = 4096
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "uniq-owner-key-%08d", i)
	}
	b.Run("LegacyMap", func(b *testing.B) {
		m := make(map[string]storeio.BucketID, n)
		for i, k := range keys {
			m[string(k)] = storeio.BucketID(i + 1)
		}
		b.ReportAllocs()
		b.ResetTimer()
		var sink uint64
		for i := range b.N {
			if id, ok := m[string(keys[i&(n-1)])]; ok {
				sink += uint64(id)
			}
		}
		if sink == 0 {
			b.Fatal("empty sink")
		}
	})
	b.Run("NoscanSlab", func(b *testing.B) {
		var o onlineUniqueOwners
		o.reserve(n)
		for i, k := range keys {
			o.set(k, storeio.BucketID(i+1))
		}
		b.ReportAllocs()
		b.ResetTimer()
		var sink uint64
		for i := range b.N {
			if id, ok := o.get(keys[i&(n-1)]); ok {
				sink += uint64(id)
			}
		}
		if sink == 0 {
			b.Fatal("empty sink")
		}
	})
}
