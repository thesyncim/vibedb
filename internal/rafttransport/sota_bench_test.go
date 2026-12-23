package rafttransport

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRaftTransportSOTAZeroAllocsAnd16GroupStress(t *testing.T) {
	cache := newBoundedFrameBufferCache(1024, 16<<20, 4096)
	defer cache.close()

	// Pre-warm 16 shards representing 16 concurrent Raft groups replicating to one peer.
	const peerShard = uint8(3)
	var warmed [frameCacheShards]*pooledFrameBuffer
	for g := range frameCacheShards {
		buf, err := cache.getFramedShard(256, int(peerShard^uint8(g)))
		if err != nil {
			t.Fatal(err)
		}
		warmed[g] = buf
	}
	for _, buf := range warmed {
		cache.put(buf)
	}

	allocs := testing.AllocsPerRun(200, func() {
		buf, err := cache.getFramedShard(256, int(peerShard^uint8(5)))
		if err != nil {
			t.Fatal(err)
		}
		cache.put(buf)
	})
	if allocs != 0 {
		t.Fatalf("warm getFramedShard+put allocs = %v, want 0", allocs)
	}

	// 16-goroutine concurrent frame pool stress against one peer across 16 groups.
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			hint := int(peerShard ^ uint8(g))
			for range 500 {
				buf, err := cache.getFramedShard(256, hint)
				if err != nil {
					t.Errorf("getFramedShard: %v", err)
					return
				}
				buf.bytes[0] = byte(g)
				cache.put(buf)
			}
		})
	}
	wg.Wait()

	// Verify wait-free peersSnap lookup allocates nothing.
	var tr OrdinaryTransport
	peer := &ordinaryPeer{node: NodeID{1}, cacheShard: peerShard}
	tr.peers = []*ordinaryPeer{peer}
	tr.byNode = map[NodeID]*ordinaryPeer{peer.node: peer}
	tr.publishByNodeLocked()
	tr.state.Store(transportRunning)
	tr.epoch = time.Now().Add(-time.Second)
	if allocs := testing.AllocsPerRun(200, func() {
		snap := tr.peersSnap.Load()
		if snap == nil || len(*snap) != 1 {
			t.Fatal("missing peer snapshot")
		}
	}); allocs != 0 {
		t.Fatalf("peersSnap load allocs = %v, want 0", allocs)
	}
}

func BenchmarkFrameCache16GroupsSamePeer(b *testing.B) {
	const peerShard = uint8(3)
	b.Run("SingleShardOld", func(b *testing.B) {
		cache := newBoundedFrameBufferCache(1024, 16<<20, 4096)
		defer cache.close()
		var warm [64]*pooledFrameBuffer
		for i := range warm {
			buf, _ := cache.getFramedShard(256, int(peerShard))
			warm[i] = buf
		}
		for _, buf := range warm {
			cache.put(buf)
		}
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				buf, err := cache.getFramedShard(256, int(peerShard))
				if err != nil {
					b.Fatal(err)
				}
				cache.put(buf)
			}
		})
	})

	b.Run("GroupSpreadNew", func(b *testing.B) {
		cache := newBoundedFrameBufferCache(1024, 16<<20, 4096)
		defer cache.close()
		var warm [64]*pooledFrameBuffer
		for i := range warm {
			buf, _ := cache.getFramedShard(256, int(peerShard^uint8(i)))
			warm[i] = buf
		}
		for _, buf := range warm {
			cache.put(buf)
		}
		var nextGroup atomic.Uint32
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			hint := int(peerShard ^ uint8(nextGroup.Add(1)))
			for pb.Next() {
				buf, err := cache.getFramedShard(256, hint)
				if err != nil {
					b.Fatal(err)
				}
				cache.put(buf)
			}
		})
	})
}
