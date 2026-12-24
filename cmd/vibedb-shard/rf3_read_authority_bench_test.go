package main

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

var rf3ReadAuthBenchSink uint64

type benchElapsedClock struct{ now atomic.Int64 }

func (c *benchElapsedClock) Now() (time.Duration, error) { return time.Duration(c.now.Load()), nil }

func makeBenchReadAuthorityCache(numGroups int) (*rf3ReadAuthorityIncarnationCache, []raftmember.GroupKey) {
	rc := &benchElapsedClock{}
	rc.now.Store(int64(10 * time.Second))
	clock := raftauthority.NewCheckedClock(rc)
	cache := &rf3ReadAuthorityIncarnationCache{
		values:        make(map[rf3ReadAuthorityCacheKey]rf3ReadAuthorityCacheValue, numGroups*rf3ManifestMembers),
		targets:       make(map[rf3ReadAuthorityGroupMember]rf3ReadAuthorityProbeTarget, numGroups*rf3ManifestMembers),
		registrations: make(map[uint64]rf3ReadAuthorityRegistration, numGroups),
		groups:        make(map[raftmember.GroupKey]uint64, numGroups),
		nodeAddresses: make(map[rafttransport.NodeID]string, numGroups*rf3ManifestMembers),
		connections:   make(map[rafttransport.NodeID]*rf3ReadAuthorityProbeConnection),
		localNode:     rafttransport.NodeID{1},
		ttl:           time.Hour,
		clock:         clock,
	}
	groups := make([]raftmember.GroupKey, numGroups)
	for i := range numGroups {
		g := raftmember.GroupKey{GroupID: [16]byte{byte(i + 1), byte((i + 1) >> 8)}, TopologyRecoveryEpoch: 1}
		groups[i] = g
		members := make([]rf3ReadAuthorityProbeTarget, rf3ManifestMembers)
		for m := range rf3ManifestMembers {
			members[m] = rf3ReadAuthorityProbeTarget{
				key: rf3ReadAuthorityCacheKey{
					group: g, member: uint64(m + 1), node: rafttransport.NodeID{byte(m + 1)},
					store: [16]byte{byte(i + 1), byte(m + 1)}, allocation: 1,
				},
				allocation: 1, address: "127.0.0.1:7501",
			}
		}
		if _, err := cache.RegisterGroups([]rf3ReadAuthorityGroupTargets{{
			group: g, allocation: 1, members: members,
			localMember: 1, localStore: [16]byte{byte(i + 1), 1}, localIncarnation: 10,
		}}); err != nil {
			panic(err)
		}
	}
	return cache, groups
}

func BenchmarkRF3ReadAuthorityLookupParallel(b *testing.B) {
	cache, groups := makeBenchReadAuthorityCache(16)
	g0 := groups[0]
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var sum uint64
		for pb.Next() {
			inc, ok, err := cache.Lookup(g0, 1)
			if err != nil || !ok {
				b.Fatalf("Lookup failed: %v %v", ok, err)
			}
			sum += inc
		}
		rf3ReadAuthBenchSink = sum
	})
}

func BenchmarkRF3ReadAuthorityRegistrationForParallel(b *testing.B) {
	cache, groups := makeBenchReadAuthorityCache(16)
	g0 := groups[0]
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var hits uint64
		for pb.Next() {
			if _, ok := cache.RegistrationFor(g0, 1); !ok {
				b.Fatal("missing registration")
			}
			hits++
		}
		rf3ReadAuthBenchSink = hits
	})
}
