package gateway

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/sequence"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

type rcuNoopViewStore struct{}

func (rcuNoopViewStore) Save(context.Context, []driver.ViewInfo) error { return nil }

type rcuNoopDrainCollector struct{}

func (rcuNoopDrainCollector) CollectClusterCatalogDrain(
	context.Context,
	ClusterCatalogDrainFence,
	func(rafttransport.PeerIdentity, ClusterCatalogDrainAck) error,
) error {
	return nil
}

func newRCUBenchTransportClient() (*AuthenticatedReplicatedClient, []replicatedTransportEndpoint) {
	client := &AuthenticatedReplicatedClient{}
	eps := make([]replicatedTransportEndpoint, 16)
	client.mu.Lock()
	for i := range eps {
		eps[i] = replicatedTransportEndpoint{
			node:    rafttransport.NodeID{byte(i + 1)},
			address: fmt.Sprintf("127.0.0.1:%d", 9000+i),
		}
		_ = client.getOrCreateEndpointLocked(eps[i])
	}
	client.mu.Unlock()
	return client, eps
}

func newRCUBenchViewRegistry() *distributedViewRegistry {
	reg := newDistributedViewRegistry(rcuNoopViewStore{})
	set := make(map[string]driver.ViewInfo, 16)
	for i := range 16 {
		name := fmt.Sprintf("v_orders_%d", i)
		set[name] = driver.ViewInfo{
			Name:  name,
			Query: "SELECT id FROM orders",
		}
	}
	set["v_orders"] = driver.ViewInfo{
		Name:  "v_orders",
		Query: "SELECT id FROM orders",
	}
	reg.applyCatalog(set, nil)
	return reg
}

func newRCUBenchSequences() *clusterSequences {
	cs := newClusterSequences(nil)
	for i := range 16 {
		name := fmt.Sprintf("seq_%d", i)
		st := sequence.State{
			ID:        uint64(i + 1),
			Version:   1,
			DataType:  "BIGINT",
			Increment: 1,
			MinValue:  1,
			MaxValue:  1<<62 - 1,
			Start:     1,
			Cache:     1,
		}
		cs.adopt(name, st)
	}
	return cs
}

func newRCUBenchDrainCoordinator(tb testing.TB) *ClusterCatalogDrainCoordinator {
	tb.Helper()
	trust := rafttransport.TrustDomain{
		ClusterID:          [16]byte{1},
		ClusterIncarnation: [16]byte{2},
	}
	members := []ClusterCatalogDrainMember{
		{Node: rafttransport.NodeID{1}, Incarnation: 1},
		{Node: rafttransport.NodeID{2}, Incarnation: 1},
		{Node: rafttransport.NodeID{3}, Incarnation: 1},
	}
	coord, err := NewClusterCatalogDrainCoordinator(trust, members, rcuNoopDrainCollector{})
	if err != nil {
		tb.Fatalf("NewClusterCatalogDrainCoordinator: %v", err)
	}
	return coord
}

func BenchmarkRCUTransportAndCatalog(b *testing.B) {
	client, eps := newRCUBenchTransportClient()
	b.Run("transport_lookup_endpoint", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var i int
			for pb.Next() {
				i++
				if client.lookupEndpoint(eps[i&15]) == nil {
					b.Fatal("expected endpoint")
				}
			}
		})
	})

	reg := newRCUBenchViewRegistry()
	b.Run("views_current_generation", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if reg.currentGeneration() == 0 {
					b.Fatal("expected generation")
				}
			}
		})
	})
	b.Run("views_has_relation", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if !reg.hasRelation("v_orders") {
					b.Fatal("expected view")
				}
			}
		})
	})
	b.Run("views_lookup_relation", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, ok := reg.lookupRelation("v_orders"); !ok {
					b.Fatal("expected view")
				}
			}
		})
	})

	ctx := context.Background()
	cs := newRCUBenchSequences()
	b.Run("sequences_find", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				seq, err := cs.find(ctx, "seq_0")
				if err != nil || seq == nil {
					b.Fatalf("expected seq: %v", err)
				}
			}
		})
	})

	coord := newRCUBenchDrainCoordinator(b)
	b.Run("drain_members", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if len(coord.Members()) != 3 {
					b.Fatal("expected 3 members")
				}
			}
		})
	})
}

func TestRCUTransportAndCatalogZeroAllocsAndRace(t *testing.T) {
	client, eps := newRCUBenchTransportClient()
	if a := testing.AllocsPerRun(200, func() {
		if client.lookupEndpoint(eps[0]) == nil {
			t.Fatal("expected endpoint")
		}
	}); a != 0 {
		t.Fatalf("transport lookupEndpoint allocated %.2f", a)
	}

	reg := newRCUBenchViewRegistry()
	if a := testing.AllocsPerRun(200, func() {
		if reg.currentGeneration() == 0 {
			t.Fatal("expected generation")
		}
		if !reg.hasAny() {
			t.Fatal("expected views")
		}
		if !reg.hasRelation("v_orders") {
			t.Fatal("expected relation")
		}
		if _, ok := reg.lookupRelation("v_orders"); !ok {
			t.Fatal("expected view info")
		}
	}); a != 0 {
		t.Fatalf("view registry lookups allocated %.2f", a)
	}

	ctx := context.Background()
	cs := newRCUBenchSequences()
	if a := testing.AllocsPerRun(200, func() {
		seq, err := cs.find(ctx, "seq_0")
		if err != nil || seq == nil {
			t.Fatalf("expected seq: %v", err)
		}
	}); a != 0 {
		t.Fatalf("sequences find allocated %.2f", a)
	}

	// Verify concurrent readers + writers + deletes/closes are race-free.
	coord := newRCUBenchDrainCoordinator(t)
	if len(coord.Members()) != 3 {
		t.Fatal("expected 3 drain members")
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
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
					epKey := replicatedTransportEndpoint{
						node:    rafttransport.NodeID{byte(i%8 + 100)},
						address: fmt.Sprintf("127.0.0.1:%d", 10000+i%8),
					}
					client.mu.Lock()
					pool := client.getOrCreateEndpointLocked(epKey)
					if i%3 == 0 {
						client.pruneEmptyEndpointLocked(pool)
					}
					client.mu.Unlock()

					name := fmt.Sprintf("dyn_v_%d", i%8)
					if i%4 == 0 {
						reg.applyCatalog(nil, map[string][sha256.Size]byte{name: {1}})
					} else {
						reg.applyCatalog(map[string]driver.ViewInfo{
							name: {Name: name, Query: "SELECT 1"},
						}, nil)
					}

					sname := fmt.Sprintf("dyn_s_%d", i%8)
					if i%3 == 0 {
						cs.forget(sname)
					} else {
						cs.adopt(sname, sequence.State{
							ID: uint64(i + 100), Version: 1, DataType: "BIGINT",
							Increment: 1, MinValue: 1, MaxValue: 1<<62 - 1, Start: 1, Cache: 1,
						})
					}

					if i%2 == 0 {
						_ = coord.UpdateMembers([]ClusterCatalogDrainMember{
							{Node: rafttransport.NodeID{1}, Incarnation: 1},
							{Node: rafttransport.NodeID{2}, Incarnation: 1},
						})
					} else {
						_ = coord.UpdateMembers([]ClusterCatalogDrainMember{
							{Node: rafttransport.NodeID{1}, Incarnation: 1},
							{Node: rafttransport.NodeID{2}, Incarnation: 1},
							{Node: rafttransport.NodeID{3}, Incarnation: 1},
						})
					}
				} else {
					_ = client.lookupEndpoint(eps[i&15])
					_ = client.lookupEndpoint(replicatedTransportEndpoint{
						node:    rafttransport.NodeID{byte(i%8 + 100)},
						address: fmt.Sprintf("127.0.0.1:%d", 10000+i%8),
					})
					_ = reg.currentGeneration()
					_ = reg.hasRelation("v_orders")
					_, _ = reg.lookupRelation(fmt.Sprintf("dyn_v_%d", i%8))
					_ = reg.hasAny()
					_, _ = cs.find(ctx, "seq_0")
					_, _ = cs.find(ctx, fmt.Sprintf("dyn_s_%d", i%8))
					_ = coord.Members()
				}
			}
		}(w)
	}
	time.Sleep(150 * time.Millisecond)
	close(stop)
	wg.Wait()

	// Exercise Close() path safely with concurrent lookups.
	if err := client.Close(); err != nil {
		t.Fatalf("client.Close: %v", err)
	}
	_ = client.lookupEndpoint(eps[0])
}
