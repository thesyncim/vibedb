package main

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

type rf3ReadAuthorityCacheKey struct {
	group      raftmember.GroupKey
	member     uint64
	node       rafttransport.NodeID
	store      [16]byte
	allocation uint64
}

type rf3ReadAuthorityProbeTarget struct {
	key        rf3ReadAuthorityCacheKey
	allocation uint64
	command    raftservice.CommandFence
	address    string
	// generation is an in-process registration generation. It is deliberately
	// separate from the durable allocation so a late probe from a removed
	// group cannot publish into a same-key group recreated in this process.
	generation uint64
}

// rf3ReadAuthorityGroupTargets is the complete, already manifest-validated
// native roster for one newly serving group. RegisterGroups validates the
// whole batch before publishing any target or local incarnation.
type rf3ReadAuthorityGroupTargets struct {
	group            raftmember.GroupKey
	allocation       uint64
	members          []rf3ReadAuthorityProbeTarget
	localMember      uint64
	localStore       [16]byte
	localIncarnation uint64
}

// rf3ReadAuthorityRegistration is an opaque cache capability. The group and
// allocation fields are diagnostic identity only; removal requires the exact
// in-process generation returned by RegisterGroups.
type rf3ReadAuthorityRegistration struct {
	group      raftmember.GroupKey
	allocation uint64
	generation uint64
}

type rf3ReadAuthorityGroupMember struct {
	group  raftmember.GroupKey
	member uint64
}

type rf3ReadAuthorityCacheValue struct {
	incarnation uint64
	seen        time.Duration
}

type rf3ReadAuthorityProbeConnection struct {
	mu      sync.Mutex
	address string
	conn    rafttransport.PeerConnection
	encoder shardservice.FrameEncoder
}

type rf3ReadAuthorityProbeResult uint8

const (
	rf3ReadAuthorityProbeSuccess rf3ReadAuthorityProbeResult = iota + 1
	rf3ReadAuthorityProbeTransportFailure
	rf3ReadAuthorityProbeGroupRefused
)

// rf3ReadAuthoritySnapshot is an immutable wait-free view of the live
// read-authority incarnation and registration tables. Lookup and
// RegistrationFor read a single map without acquiring cache.mu.
type rf3ReadAuthoritySnapshot struct {
	closed        bool
	entries       map[rf3ReadAuthorityGroupMember]rf3ReadAuthorityCacheValue
	registrations map[raftmember.GroupKey]rf3ReadAuthorityRegistration
}

// rf3ReadAuthorityIncarnationCache retains exact serving targets for the
// process lifetime. Local values are seeded from the durable Runtime identity;
// remote values are populated only by authenticated native ReplicatedProbe
// responses. Runtime callbacks are read-only and never dial or call an Owner;
// a miss simply keeps ReadIndex as the safe path.
type rf3ReadAuthorityIncarnationCache struct {
	snap             atomic.Pointer[rf3ReadAuthoritySnapshot]
	mu               sync.RWMutex
	values           map[rf3ReadAuthorityCacheKey]rf3ReadAuthorityCacheValue
	targets          map[rf3ReadAuthorityGroupMember]rf3ReadAuthorityProbeTarget
	registrations    map[uint64]rf3ReadAuthorityRegistration
	groups           map[raftmember.GroupKey]uint64
	nodeAddresses    map[rafttransport.NodeID]string
	localNode        rafttransport.NodeID
	nextGeneration   uint64
	closed           bool
	connections      map[rafttransport.NodeID]*rf3ReadAuthorityProbeConnection
	profile          *rafttransport.PeerTLS
	authority        serviceauthz.Authority
	ttl              time.Duration
	clock            *raftauthority.CheckedClock
	defaultClockOnce sync.Once
	defaultClock     *raftauthority.CheckedClock
	defaultClockErr  error
	cursors          map[rafttransport.NodeID]uint32
	// probeOverride is test-only dependency injection. Production leaves it
	// nil, which selects the authenticated ReplicatedProbe implementation.
	probeOverride func(context.Context, rf3ReadAuthorityProbeTarget) bool
	// probeResultOverride and probeTimeout are test-only dependency injection.
	// Production leaves both at their zero values.
	probeResultOverride func(context.Context, rf3ReadAuthorityProbeTarget) rf3ReadAuthorityProbeResult
	probeTimeout        time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

func (cache *rf3ReadAuthorityIncarnationCache) probeTargetResult(
	ctx context.Context,
	target rf3ReadAuthorityProbeTarget,
) rf3ReadAuthorityProbeResult {
	if cache.probeResultOverride != nil {
		return cache.probeResultOverride(ctx, target)
	}
	if cache.probeOverride != nil {
		if cache.probeOverride(ctx, target) {
			return rf3ReadAuthorityProbeSuccess
		}
		return rf3ReadAuthorityProbeTransportFailure
	}
	return cache.probeResult(ctx, target)
}

func newRF3ReadAuthorityCache(
	profile *rafttransport.PeerTLS,
	authPolicy *serviceauthz.Policy,
	groups []preparedRF3Group,
	runtimes []*raftmember.Runtime,
	localNode rafttransport.NodeID,
) (*rf3ReadAuthorityIncarnationCache, error) {
	if profile == nil || authPolicy == nil || localNode == (rafttransport.NodeID{}) ||
		len(groups) == 0 || len(groups) != len(runtimes) {
		return nil, errRF3ReadAuthority
	}
	clock, err := newRF3ReadAuthorityClock()
	if err != nil {
		return nil, err
	}
	cache := &rf3ReadAuthorityIncarnationCache{
		values:        make(map[rf3ReadAuthorityCacheKey]rf3ReadAuthorityCacheValue),
		targets:       make(map[rf3ReadAuthorityGroupMember]rf3ReadAuthorityProbeTarget),
		registrations: make(map[uint64]rf3ReadAuthorityRegistration),
		groups:        make(map[raftmember.GroupKey]uint64),
		nodeAddresses: make(map[rafttransport.NodeID]string, rf3ReadAuthorityCacheEntries),
		connections:   make(map[rafttransport.NodeID]*rf3ReadAuthorityProbeConnection),
		cursors:       make(map[rafttransport.NodeID]uint32),
		localNode:     localNode,
		profile:       profile,
		authority:     serviceauthz.Authority{Node: profile.LocalIdentity().Node, Generation: authPolicy.Generation()},
		ttl:           rf3ReadAuthorityCacheTTL,
		clock:         clock,
	}
	registrations := make([]rf3ReadAuthorityGroupTargets, 0, len(groups))
	for index := range groups {
		if groups[index].adoptedChild || runtimes[index] == nil {
			return nil, errRF3ReadAuthority
		}
		identity := runtimes[index].Identity()
		group := identity.Group
		if groups[index].manifest.Route.Group != group ||
			groups[index].manifest.Route.AllocationGeneration != identity.AllocationGeneration ||
			identity.MemberID == 0 || identity.StoreID == ([16]byte{}) ||
			identity.AllocationGeneration == 0 || identity.NodeIncarnation == 0 {
			return nil, errRF3ReadAuthority
		}
		groupTargets, err := rf3ReadAuthorityGroupTargetsForPrepared(groups[index], identity)
		if err != nil {
			return nil, err
		}
		registrations = append(registrations, groupTargets)
	}
	if _, err := cache.RegisterGroups(registrations); err != nil {
		return nil, err
	}
	return cache, nil
}

func rf3ReadAuthorityGroupTargetsForPrepared(
	item preparedRF3Group, identity raftmember.RuntimeIdentity,
) (rf3ReadAuthorityGroupTargets, error) {
	group := identity.Group
	if item.manifest.Route.Group != group ||
		item.manifest.Route.AllocationGeneration != identity.AllocationGeneration ||
		identity.MemberID == 0 || identity.StoreID == ([16]byte{}) ||
		identity.AllocationGeneration == 0 || identity.NodeIncarnation == 0 {
		return rf3ReadAuthorityGroupTargets{}, errRF3ReadAuthority
	}
	command, err := currentRF3CommandFence(item.apply, identity, item.publication)
	if err != nil {
		return rf3ReadAuthorityGroupTargets{}, errRF3ReadAuthority
	}
	members := item.manifest.memberRoster()
	if len(members) != rf3ManifestMembers {
		return rf3ReadAuthorityGroupTargets{}, errRF3ReadAuthority
	}
	targets := make([]rf3ReadAuthorityProbeTarget, 0, len(members))
	for _, member := range members {
		if member.MemberID == 0 || member.NodeID == (rafttransport.NodeID{}) ||
			member.StoreID == ([16]byte{}) || member.NativeAddress == "" {
			return rf3ReadAuthorityGroupTargets{}, errRF3ReadAuthority
		}
		targets = append(targets, rf3ReadAuthorityProbeTarget{
			key: rf3ReadAuthorityCacheKey{
				group: group, member: member.MemberID, node: member.NodeID,
				store: member.StoreID, allocation: identity.AllocationGeneration,
			},
			allocation: identity.AllocationGeneration,
			command:    command,
			address:    member.NativeAddress,
		})
	}
	return rf3ReadAuthorityGroupTargets{
		group: group, allocation: identity.AllocationGeneration, members: targets,
		localMember: identity.MemberID, localStore: identity.StoreID,
		localIncarnation: identity.NodeIncarnation,
	}, nil
}

func (cache *rf3ReadAuthorityIncarnationCache) RegisterGroups(
	groups []rf3ReadAuthorityGroupTargets,
) ([]rf3ReadAuthorityRegistration, error) {
	if cache == nil || len(groups) == 0 ||
		len(groups) > rf3ReadAuthorityCacheEntries/rf3ManifestMembers {
		return nil, errRF3ReadAuthority
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed {
		return nil, errRF3ReadAuthority
	}

	// Work from detached maps until every group has passed validation. This is
	// what makes a suffix enrollment all-or-nothing even when one target has a
	// bad store, native endpoint, or local incarnation.
	nodeAddresses := make(map[rafttransport.NodeID]string, len(cache.nodeAddresses)+len(groups)*rf3ManifestMembers)
	for node, address := range cache.nodeAddresses {
		nodeAddresses[node] = address
	}
	for _, target := range cache.targets {
		if prior, found := nodeAddresses[target.key.node]; found && prior != target.address {
			return nil, errRF3ReadAuthority
		}
		nodeAddresses[target.key.node] = target.address
	}
	for node, connection := range cache.connections {
		if connection != nil {
			if prior, found := nodeAddresses[node]; found && prior != connection.address {
				return nil, errRF3ReadAuthority
			}
			nodeAddresses[node] = connection.address
		}
	}

	seenGroups := make(map[raftmember.GroupKey]struct{}, len(groups))
	for _, group := range groups {
		if group.group == (raftmember.GroupKey{}) || group.allocation == 0 ||
			group.localMember == 0 || group.localStore == ([16]byte{}) ||
			group.localIncarnation == 0 || len(group.members) != rf3ManifestMembers {
			return nil, errRF3ReadAuthority
		}
		if _, duplicate := seenGroups[group.group]; duplicate {
			return nil, errRF3ReadAuthority
		}
		seenGroups[group.group] = struct{}{}
		if _, registered := cache.groups[group.group]; registered || cache.hasTargetsForGroupLocked(group.group) {
			// A registration is immutable. Retrying the exact group after a
			// failed append must first remove its unpublished registration.
			return nil, errRF3ReadAuthority
		}
		localFound := false
		for i := range group.members {
			target := &group.members[i]
			if target.key.group != group.group || target.key.allocation != group.allocation ||
				target.allocation != group.allocation || target.key.member == 0 ||
				target.key.node == (rafttransport.NodeID{}) || target.key.store == ([16]byte{}) ||
				target.address == "" {
				return nil, errRF3ReadAuthority
			}
			// A fixed RF3 roster needs at most three pairwise comparisons.
			for j := range i {
				prior := &group.members[j].key
				if prior.member == target.key.member || prior.node == target.key.node {
					return nil, errRF3ReadAuthority
				}
			}
			if target.key.member == group.localMember {
				if target.key.node != cache.localNode || target.key.store != group.localStore {
					return nil, errRF3ReadAuthority
				}
				localFound = true
			}
			if prior, found := nodeAddresses[target.key.node]; found && prior != target.address {
				return nil, errRF3ReadAuthority
			}
			nodeAddresses[target.key.node] = target.address
		}
		if !localFound {
			return nil, errRF3ReadAuthority
		}
	}
	if len(cache.targets)+len(groups)*rf3ManifestMembers > rf3ReadAuthorityCacheEntries || len(nodeAddresses) > rf3ReadAuthorityCacheEntries {
		return nil, errRF3ReadAuthority
	}

	registrations := make([]rf3ReadAuthorityRegistration, len(groups))
	// Registration generations are process-local ABA protection. Never wrap
	// them: reusing an old generation could make a delayed probe or stale
	// teardown capability match a later registration.
	if cache.nextGeneration > ^uint64(0)-uint64(len(groups)) {
		return nil, errRF3ReadAuthority
	}
	nextGeneration := cache.nextGeneration
	for index, group := range groups {
		for {
			nextGeneration++
			if nextGeneration == 0 {
				continue
			}
			if _, used := cache.registrations[nextGeneration]; !used {
				break
			}
		}
		registrations[index] = rf3ReadAuthorityRegistration{
			group: group.group, allocation: group.allocation, generation: nextGeneration,
		}
	}

	if cache.values == nil {
		cache.values = make(map[rf3ReadAuthorityCacheKey]rf3ReadAuthorityCacheValue)
	}
	if cache.targets == nil {
		cache.targets = make(map[rf3ReadAuthorityGroupMember]rf3ReadAuthorityProbeTarget)
	}
	if cache.registrations == nil {
		cache.registrations = make(map[uint64]rf3ReadAuthorityRegistration)
	}
	if cache.groups == nil {
		cache.groups = make(map[raftmember.GroupKey]uint64)
	}
	cache.nodeAddresses = nodeAddresses
	now, clockErr := cache.elapsedNow()
	if clockErr != nil {
		return nil, clockErr
	}
	for index, group := range groups {
		registration := registrations[index]
		cache.registrations[registration.generation] = registration
		cache.groups[group.group] = registration.generation
		for _, original := range group.members {
			target := original
			target.generation = registration.generation
			lookup := rf3ReadAuthorityGroupMember{group: group.group, member: target.key.member}
			cache.targets[lookup] = target
			if target.key.member == group.localMember {
				cache.values[target.key] = rf3ReadAuthorityCacheValue{incarnation: group.localIncarnation, seen: now}
			}
		}
	}
	cache.nextGeneration = nextGeneration
	cache.publishSnapshotLocked()
	return registrations, nil
}

func (cache *rf3ReadAuthorityIncarnationCache) buildEntriesLocked() map[rf3ReadAuthorityGroupMember]rf3ReadAuthorityCacheValue {
	entries := make(map[rf3ReadAuthorityGroupMember]rf3ReadAuthorityCacheValue, len(cache.targets))
	for lookup, target := range cache.targets {
		if value, ok := cache.values[target.key]; ok && value.incarnation != 0 {
			entries[lookup] = value
		}
	}
	return entries
}

func (cache *rf3ReadAuthorityIncarnationCache) publishSnapshotLocked() {
	if cache.closed {
		cache.snap.Store(&rf3ReadAuthoritySnapshot{closed: true})
		return
	}
	registrations := make(map[raftmember.GroupKey]rf3ReadAuthorityRegistration, len(cache.groups))
	for group, generation := range cache.groups {
		if registration, ok := cache.registrations[generation]; ok {
			registrations[group] = registration
		}
	}
	cache.snap.Store(&rf3ReadAuthoritySnapshot{
		entries:       cache.buildEntriesLocked(),
		registrations: registrations,
	})
}

func (cache *rf3ReadAuthorityIncarnationCache) publishEntriesLocked() {
	if cache.closed {
		cache.snap.Store(&rf3ReadAuthoritySnapshot{closed: true})
		return
	}
	prev := cache.snap.Load()
	if prev == nil || prev.closed {
		cache.publishSnapshotLocked()
		return
	}
	cache.snap.Store(&rf3ReadAuthoritySnapshot{
		entries:       cache.buildEntriesLocked(),
		registrations: prev.registrations,
	})
}

func (cache *rf3ReadAuthorityIncarnationCache) hasTargetsForGroupLocked(group raftmember.GroupKey) bool {
	for lookup := range cache.targets {
		if lookup.group == group {
			return true
		}
	}
	return false
}

func (cache *rf3ReadAuthorityIncarnationCache) RegistrationFor(
	group raftmember.GroupKey, allocation uint64,
) (rf3ReadAuthorityRegistration, bool) {
	if cache == nil {
		return rf3ReadAuthorityRegistration{}, false
	}
	if snap := cache.snap.Load(); snap != nil {
		if snap.closed {
			return rf3ReadAuthorityRegistration{}, false
		}
		registration, registered := snap.registrations[group]
		return registration, registered && registration.allocation == allocation
	}
	cache.mu.RLock()
	if cache.closed {
		cache.mu.RUnlock()
		return rf3ReadAuthorityRegistration{}, false
	}
	generation, found := cache.groups[group]
	registration, registered := cache.registrations[generation]
	cache.mu.RUnlock()
	return registration, found && registered && registration.allocation == allocation
}

func (cache *rf3ReadAuthorityIncarnationCache) UnregisterGroups(
	registrations []rf3ReadAuthorityRegistration,
) error {
	if cache == nil || len(registrations) == 0 {
		return errRF3ReadAuthority
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed {
		return errRF3ReadAuthority
	}
	seen := make(map[uint64]struct{}, len(registrations))
	for _, registration := range registrations {
		if registration.group == (raftmember.GroupKey{}) || registration.allocation == 0 ||
			registration.generation == 0 {
			return errRF3ReadAuthority
		}
		if _, duplicate := seen[registration.generation]; duplicate {
			return errRF3ReadAuthority
		}
		seen[registration.generation] = struct{}{}
		generation, found := cache.groups[registration.group]
		current, registered := cache.registrations[registration.generation]
		if !found || generation != registration.generation || !registered || current != registration {
			return errRF3ReadAuthority
		}
		targetCount := 0
		for lookup, target := range cache.targets {
			if lookup.group != registration.group {
				continue
			}
			if target.generation != registration.generation {
				return errRF3ReadAuthority
			}
			targetCount++
		}
		if targetCount != rf3ManifestMembers {
			return errRF3ReadAuthority
		}
	}
	for _, registration := range registrations {
		for lookup, target := range cache.targets {
			if lookup.group == registration.group {
				if target.generation != registration.generation {
					return errRF3ReadAuthority
				}
				delete(cache.values, target.key)
				delete(cache.targets, lookup)
			}
		}
		delete(cache.groups, registration.group)
		delete(cache.registrations, registration.generation)
	}
	cache.publishSnapshotLocked()
	return nil
}
