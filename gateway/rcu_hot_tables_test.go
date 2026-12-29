package gateway

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/shardservice"
)

type rcuBenchOpener struct{}

func (rcuBenchOpener) OpenShardControl(context.Context, rafttransport.NodeID) (rafttransport.PeerConnection, error) {
	return nil, nil
}

func makeRCUBenchRoute(tb testing.TB) (ReplicatedRoute, ReplicatedEndpoint, shardservice.ReplicatedMemberState) {
	tb.Helper()
	route, _, states := testReplicatedRouteCommand(tb)
	return route, route.Replicas[1], states["m2"]
}

func BenchmarkRCUHotTables(b *testing.B) {
	// 1. Leader hint cache (hot lookup under RunParallel).
	route, ep, state := makeRCUBenchRoute(b)
	lcache := newReplicatedLeaderHintCache(64)
	lcache.publish(route, ep, state)
	b.Run("leader_cache_hot_lookup", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, _, ok := lcache.lookup(route); !ok {
					b.Fatal("expected hit")
				}
			}
		})
	})

	// 2. Leader hint cache (second way — exercises set.snap vs set.mu.RLock!).
	route2 := route
	route2.AllocationGeneration = 2
	ep2 := ep
	state2 := state
	state2.Fence.AllocationGeneration = 2
	lcache1 := newReplicatedLeaderHintCache(4)
	lcache1.publish(route2, ep2, state2)
	lcache1.publish(route, ep, state)
	b.Run("leader_cache_nonhot_way", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, _, ok := lcache1.lookup(route2); !ok {
					b.Fatal("expected hit")
				}
			}
		})
	})

	// 3. Participant store getGroup + cachedScanSQL under RunParallel.
	ps := &ReplicatedShardParticipantStore{
		groups: make(map[uint64]*replicatedParticipantGroup),
	}
	for gid := uint64(1); gid <= 16; gid++ {
		ps.getOrCreateGroup(gid)
	}
	pk := []string{"id"}
	_ = ps.cachedScanSQL("orders", pk)
	b.Run("participant_get_group", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var i uint64
			for pb.Next() {
				i++
				if ps.getGroup((i&15)+1) == nil {
					b.Fatal("expected group")
				}
			}
		})
	})
	b.Run("participant_cached_scan_sql", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if ps.cachedScanSQL("orders", pk) == "" {
					b.Fatal("expected sql")
				}
			}
		})
	})

	// 4. distributedPlanCache.get under RunParallel.
	var dpc distributedPlanCache
	plan := &queryplanner.Plan{}
	for i := range uint64(16) {
		k := distributedPlanCacheKey{catalogDigest: 1, generation: i + 1, table: "orders"}
		dpc.put(k, plan, queryplanner.OptimizerStatistics{})
	}
	b.Run("plan_cache_get", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var i uint64
			for pb.Next() {
				i++
				k := distributedPlanCacheKey{catalogDigest: 1, generation: (i & 15) + 1, table: "orders"}
				if _, _, ok := dpc.get(k); !ok {
					b.Fatal("expected plan hit")
				}
			}
		})
	})

	// 5. DistributedMetrics.snapshotAt under RunParallel.
	dm, err := NewDistributedMetrics(rcuBenchOpener{}, []ReplicatedRoute{route})
	if err != nil {
		b.Fatal(err)
	}
	b.Run("distributed_metrics_snapshot_at", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, _, _, _, err := dm.snapshotAt(0); err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	// 6. Metrics observeRoute + ObserveReadLatency under RunParallel.
	var m Metrics
	b.Run("metrics_observe_route_latency", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				m.observeRoute(distribution.RouteSingle, 1, ScatterNone)
				m.ObserveReadLatency(250 * time.Microsecond)
			}
		})
	})
}

func TestRCUHotTablesZeroAllocsAndConcurrentStress(t *testing.T) {
	route, ep, state := makeRCUBenchRoute(t)
	lcache := newReplicatedLeaderHintCache(64)
	lcache.publish(route, ep, state)
	if a := testing.AllocsPerRun(200, func() {
		if _, _, ok := lcache.lookup(route); !ok {
			t.Fatal("expected leader hit")
		}
	}); a != 0 {
		t.Fatalf("leader lookup allocated %.2f", a)
	}
	route2 := route
	route2.AllocationGeneration = 2
	state2 := state
	state2.Fence.AllocationGeneration = 2
	lcache1 := newReplicatedLeaderHintCache(4)
	lcache1.publish(route2, ep, state2)
	lcache1.publish(route, ep, state)
	if a := testing.AllocsPerRun(200, func() {
		if _, _, ok := lcache1.lookup(route2); !ok {
			t.Fatal("expected non-hot leader hit")
		}
	}); a != 0 {
		t.Fatalf("leader non-hot lookup allocated %.2f", a)
	}

	ps := &ReplicatedShardParticipantStore{
		groups: make(map[uint64]*replicatedParticipantGroup),
	}
	ps.getOrCreateGroup(1)
	pk := []string{"id"}
	_ = ps.cachedScanSQL("orders", pk)
	if a := testing.AllocsPerRun(200, func() {
		if ps.getGroup(1) == nil {
			t.Fatal("expected group")
		}
		if ps.cachedScanSQL("orders", pk) == "" {
			t.Fatal("expected sql")
		}
	}); a != 0 {
		t.Fatalf("participant lookup allocated %.2f", a)
	}

	var dpc distributedPlanCache
	plan := &queryplanner.Plan{}
	k := distributedPlanCacheKey{catalogDigest: 1, generation: 1, table: "orders"}
	dpc.put(k, plan, queryplanner.OptimizerStatistics{})
	if a := testing.AllocsPerRun(200, func() {
		if _, _, ok := dpc.get(k); !ok {
			t.Fatal("expected plan hit")
		}
	}); a != 0 {
		t.Fatalf("plan cache get allocated %.2f", a)
	}

	dm, err := NewDistributedMetrics(rcuBenchOpener{}, []ReplicatedRoute{route})
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(200, func() {
		if _, _, _, _, err := dm.snapshotAt(0); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("distributed metrics snapshotAt allocated %.2f", a)
	}

	var m Metrics
	m.observeRoute(distribution.RouteSingle, 1, ScatterNone)
	m.ObserveReadLatency(100 * time.Microsecond)

	// Concurrent reader+writer stress for -race.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if id == 0 {
					lcache.publish(route, ep, state)
					if i%7 == 0 {
						lcache.invalidate(route, ep, state)
					}
					ps.getOrCreateGroup(uint64(i%32) + 1)
					_ = ps.cachedScanSQL(fmt.Sprintf("tbl_%d", i%32), pk)
					dk := distributedPlanCacheKey{catalogDigest: 1, generation: uint64(i%16) + 1, table: "orders"}
					dpc.put(dk, plan, queryplanner.OptimizerStatistics{})
					_ = dm.UpdateNodeAggregates([]ReplicatedEndpoint{ep, {
						Node: rafttransport.NodeID{byte(i%4 + 2)}, NodeIncarnation: 1, ControlAddress: fmt.Sprintf("127.0.0.1:%d", 9102+i%4),
					}})
					_ = m.Snapshot()
				} else {
					lcache.lookup(route)
					ps.getGroup(uint64(i%32) + 1)
					_ = ps.cachedScanSQL(fmt.Sprintf("tbl_%d", i%32), pk)
					dk := distributedPlanCacheKey{catalogDigest: 1, generation: uint64(i%16) + 1, table: "orders"}
					dpc.get(dk)
					_, _, _, _, _ = dm.snapshotAt(0)
					_ = dm.Len()
					m.observeRoute(distribution.RouteSingle, 1, ScatterNone)
					m.ObserveReadLatency(50 * time.Microsecond)
				}
			}
		}(w)
	}
	time.Sleep(150 * time.Millisecond)
	close(stop)
	wg.Wait()
}
