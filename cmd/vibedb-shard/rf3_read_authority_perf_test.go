package main

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

func newSOTAReadAuthorityCache(numGroups int) (*rf3ReadAuthorityIncarnationCache, []raftmember.GroupKey, []rf3ReadAuthorityProbeTarget) {
	clock := raftauthority.NewCheckedClock(&fakeReadAuthorityElapsedClock{now: 10 * time.Second})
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
	targets := make([]rf3ReadAuthorityProbeTarget, 0, numGroups*rf3ManifestMembers)
	for i := range numGroups {
		g := raftmember.GroupKey{GroupID: [16]byte{byte(i + 1), byte((i + 1) >> 8)}, TopologyRecoveryEpoch: 1}
		groups[i] = g
		regGroups := make([]rf3ReadAuthorityProbeTarget, rf3ManifestMembers)
		for m := range rf3ManifestMembers {
			node := rafttransport.NodeID{byte(m + 1)}
			regGroups[m] = rf3ReadAuthorityProbeTarget{
				key: rf3ReadAuthorityCacheKey{
					group: g, member: uint64(m + 1), node: node,
					store: [16]byte{byte(i + 1), byte(m + 1)}, allocation: 1,
				},
				allocation: 1,
				address:    "127.0.0.1:7501",
			}
		}
		if _, err := cache.RegisterGroups([]rf3ReadAuthorityGroupTargets{{
			group: g, allocation: 1, members: regGroups,
			localMember: 1, localStore: [16]byte{byte(i + 1), 1}, localIncarnation: 10,
		}}); err != nil {
			panic(err)
		}
		for m := 1; m < rf3ManifestMembers; m++ {
			target := regGroups[m]
			target.generation = uint64(i + 1)
			cache.putProbe(target, uint64(10+m))
			targets = append(targets, target)
		}
	}
	return cache, groups, targets
}

func TestRF3ReadAuthorityRCUZeroAllocsAndStress(t *testing.T) {
	cache, groups, targets := newSOTAReadAuthorityCache(16)
	g0 := groups[0]
	if n := testing.AllocsPerRun(100, func() {
		inc, ok, err := cache.Lookup(g0, 1)
		if err != nil || !ok || inc != 10 {
			t.Fatalf("Lookup = (%d, %v, %v)", inc, ok, err)
		}
	}); n != 0 {
		t.Fatalf("Lookup allocs/run = %.2f, want 0", n)
	}
	if n := testing.AllocsPerRun(100, func() {
		reg, ok := cache.RegistrationFor(g0, 1)
		if !ok || reg.group != g0 {
			t.Fatalf("RegistrationFor = (%+v, %v)", reg, ok)
		}
	}); n != 0 {
		t.Fatalf("RegistrationFor allocs/run = %.2f, want 0", n)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	for r := range 16 {
		g := groups[r%len(groups)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				inc, ok, err := cache.Lookup(g, 2)
				if err != nil {
					t.Errorf("Lookup error: %v", err)
					return
				}
				if ok && inc < 11 {
					t.Errorf("unexpected stale incarnation %d", inc)
					return
				}
				if _, rok := cache.RegistrationFor(g, 1); !rok {
					t.Errorf("registration vanished for %+v", g)
					return
				}
			}
		}()
	}
	for i := range 200 {
		tgt := targets[i%len(targets)]
		cache.putProbe(tgt, uint64(20+i))
	}
	stop.Store(true)
	wg.Wait()

	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if inc, ok, err := cache.Lookup(g0, 1); err != nil || ok || inc != 0 {
		t.Fatalf("Lookup after Close = (%d, %v, %v)", inc, ok, err)
	}
	if _, ok := cache.RegistrationFor(g0, 1); ok {
		t.Fatal("RegistrationFor succeeded after Close")
	}
}
