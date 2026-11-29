package gateway

import (
	"encoding/binary"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/shardservice"
)

const replicatedLeaderHintWays = 4

type replicatedLeaderHintKey struct {
	group                raftmember.GroupKey
	allocationGeneration uint64
	command              raftservice.CommandFence
}

type replicatedLeaderHintEntry struct {
	catalogIncarnation uint64
	catalogReplicaSet  uint64
	endpoint           ReplicatedEndpoint
	state              shardservice.ReplicatedMemberState
	valid              bool
}

func (entry *replicatedLeaderHintEntry) matches(key replicatedLeaderHintKey) bool {
	command := entry.state.Fence.Command
	command.ReplicaSetVersion = entry.catalogReplicaSet
	return entry.valid && entry.state.Fence.Group == key.group &&
		entry.state.Fence.AllocationGeneration == key.allocationGeneration &&
		command == key.command
}

// A set owns at most four exact route hints. The final set may expose fewer
// ways when the configured capacity is not a multiple of four. One lock per
// set prevents unrelated shard traffic from contending while keeping lookup,
// publication, and invalidation allocation-free after construction.
type replicatedLeaderHintSet struct {
	hot     atomic.Pointer[replicatedLeaderHintEntry]
	mu      sync.RWMutex
	entries [replicatedLeaderHintWays]replicatedLeaderHintEntry
	next    uint8
	ways    uint8
}

type replicatedLeaderHintCache struct {
	sets []replicatedLeaderHintSet
	mask uint64
}

func newReplicatedLeaderHintCache(capacity int) replicatedLeaderHintCache {
	setCount := (capacity + replicatedLeaderHintWays - 1) / replicatedLeaderHintWays
	cache := replicatedLeaderHintCache{sets: make([]replicatedLeaderHintSet, setCount)}
	remaining := capacity
	for index := range cache.sets {
		ways := replicatedLeaderHintWays
		if remaining < ways {
			ways = remaining
		}
		cache.sets[index].ways = uint8(ways)
		remaining -= ways
	}
	if setCount > 1 && setCount&(setCount-1) == 0 {
		cache.mask = uint64(setCount - 1)
	}
	return cache
}

func replicatedLeaderKey(route ReplicatedRoute) replicatedLeaderHintKey {
	return replicatedLeaderHintKey{group: route.Group,
		allocationGeneration: route.AllocationGeneration, command: route.Command}
}

func replicatedLeaderHash(key replicatedLeaderHintKey) uint64 {
	// Mix fixed-width identity and every command generation. This is not a
	// security boundary; exact key comparison below rejects all collisions.
	hash := uint64(0x9e3779b97f4a7c15)
	for _, identity := range [...][16]byte{key.group.ClusterID, key.group.ClusterIncarnation,
		key.group.ShardIncarnation, key.group.GroupID} {
		for offset := 0; offset < len(identity); offset += 8 {
			hash ^= binary.LittleEndian.Uint64(identity[offset : offset+8])
			hash *= 0xbf58476d1ce4e5b9
			hash ^= hash >> 29
		}
	}
	hash ^= key.group.TopologyRecoveryEpoch
	hash ^= key.allocationGeneration
	hash ^= key.command.ReplicaSetVersion * 0x94d049bb133111eb
	hash ^= key.command.ActivePolicyGeneration
	hash ^= key.command.ProtectionEpoch << 7
	hash ^= key.command.OwnershipEpoch << 13
	hash ^= key.command.SchemaGeneration << 19
	hash ^= key.command.RoutingVersion << 23
	hash ^= key.command.RouteGeneration << 31
	for offset := 0; offset < len(key.command.RelationManifestDigest); offset += 8 {
		hash ^= binary.LittleEndian.Uint64(key.command.RelationManifestDigest[offset : offset+8])
		hash *= 0x9e3779b97f4a7c15
	}
	hash ^= hash >> 32
	return hash
}

func (cache *replicatedLeaderHintCache) set(key replicatedLeaderHintKey) *replicatedLeaderHintSet {
	if cache == nil || len(cache.sets) == 0 {
		return nil
	}
	hash := replicatedLeaderHash(key)
	if cache.mask != 0 {
		return &cache.sets[hash&cache.mask]
	}
	return &cache.sets[hash%uint64(len(cache.sets))]
}

func sameReplicatedEndpoint(left, right ReplicatedEndpoint) bool {
	return left.Member == right.Member && left.Node == right.Node &&
		left.StoreID == right.StoreID && left.NodeIncarnation == right.NodeIncarnation &&
		left.Address == right.Address
}

// sameReplicatedLeaderHintState compares the routing-relevant leader identity
// and serving fence of two member states. Monotonically advancing Commit,
// Applied, and CheckpointApplied indices do not change the leader route, so
// steady-state concurrent writes do not serialize on set.mu or churn set.hot.
func sameReplicatedLeaderHintState(left, right shardservice.ReplicatedMemberState) bool {
	return left.Fence == right.Fence && left.LeaderID == right.LeaderID
}

func (cache *replicatedLeaderHintCache) lookup(
	route ReplicatedRoute,
) (ReplicatedEndpoint, shardservice.ReplicatedMemberState, bool) {
	key := replicatedLeaderKey(route)
	set := cache.set(key)
	if set == nil {
		return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, false
	}
	var entry replicatedLeaderHintEntry
	if hot := set.hot.Load(); hot != nil && hot.matches(key) {
		entry = *hot
	} else {
		set.mu.RLock()
		for way := uint8(0); way < set.ways; way++ {
			candidate := &set.entries[way]
			if candidate.matches(key) {
				entry = *candidate
				break
			}
		}
		set.mu.RUnlock()
	}
	current, _, found := replicatedEndpoint(route, entry.endpoint.Member)
	if !entry.valid || !found || current.NodeIncarnation != entry.catalogIncarnation {
		return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, false
	}
	current.NodeIncarnation = entry.endpoint.NodeIncarnation
	if !sameReplicatedEndpoint(current, entry.endpoint) ||
		!validReplicatedLeaderHint(route, entry.endpoint, entry.state) {
		return ReplicatedEndpoint{}, shardservice.ReplicatedMemberState{}, false
	}
	return entry.endpoint, entry.state, true
}

func (cache *replicatedLeaderHintCache) publish(
	route ReplicatedRoute,
	endpoint ReplicatedEndpoint,
	state shardservice.ReplicatedMemberState,
) {
	if !validReplicatedLeaderHint(route, endpoint, state) {
		return
	}
	catalogEndpoint, _, found := replicatedEndpoint(route, endpoint.Member)
	if !found || catalogEndpoint.NodeIncarnation > endpoint.NodeIncarnation {
		return
	}
	physical := endpoint
	physical.NodeIncarnation = catalogEndpoint.NodeIncarnation
	if !sameReplicatedEndpoint(catalogEndpoint, physical) {
		return
	}
	next := replicatedLeaderHintEntry{catalogIncarnation: catalogEndpoint.NodeIncarnation,
		catalogReplicaSet: route.Command.ReplicaSetVersion, endpoint: endpoint, state: state, valid: true}
	key := replicatedLeaderKey(route)
	set := cache.set(key)
	if set == nil {
		return
	}
	// Lock-free fast check: steady-state reads and writes hit the unchanged hot
	// leader hint without acquiring set.mu or allocating a new entry.
	if hot := set.hot.Load(); hot != nil && hot.matches(key) &&
		hot.catalogIncarnation == next.catalogIncarnation &&
		hot.catalogReplicaSet == next.catalogReplicaSet &&
		sameReplicatedEndpoint(hot.endpoint, next.endpoint) &&
		sameReplicatedLeaderHintState(hot.state, next.state) {
		return
	}
	// Steady-state reads and writes hit an unchanged leader hint; check under
	// RLock first so concurrent callers do not serialize on an exclusive write lock.
	set.mu.RLock()
	for way := uint8(0); way < set.ways; way++ {
		entry := &set.entries[way]
		if entry.matches(key) {
			unchanged := entry.catalogIncarnation == next.catalogIncarnation &&
				entry.catalogReplicaSet == next.catalogReplicaSet &&
				sameReplicatedEndpoint(entry.endpoint, next.endpoint) &&
				sameReplicatedLeaderHintState(entry.state, next.state)
			set.mu.RUnlock()
			if unchanged {
				published := next
				set.hot.Store(&published)
				return
			}
			goto writeHint
		}
	}
	set.mu.RUnlock()
writeHint:
	set.mu.Lock()
	for way := uint8(0); way < set.ways; way++ {
		entry := &set.entries[way]
		if entry.matches(key) {
			// Never let a delayed response for the same allocation overwrite a
			// newer leadership term.
			if state.Fence.Term >= entry.state.Fence.Term &&
				(endpoint.Member != entry.endpoint.Member || endpoint.StoreID != entry.endpoint.StoreID ||
					endpoint.NodeIncarnation >= entry.endpoint.NodeIncarnation) {
				*entry = next
				published := next
				set.hot.Store(&published)
			}
			set.mu.Unlock()
			return
		}
	}
	way := set.next
	for candidate := uint8(0); candidate < set.ways; candidate++ {
		if !set.entries[candidate].valid {
			way = candidate
			break
		}
	}
	set.entries[way] = next
	set.next = (way + 1) % set.ways
	published := next
	set.hot.Store(&published)
	set.mu.Unlock()
}

func (cache *replicatedLeaderHintCache) invalidate(
	route ReplicatedRoute,
	endpoint ReplicatedEndpoint,
	state shardservice.ReplicatedMemberState,
) {
	key := replicatedLeaderKey(route)
	set := cache.set(key)
	if set == nil {
		return
	}
	set.mu.Lock()
	for way := uint8(0); way < set.ways; way++ {
		entry := &set.entries[way]
		// Compare the exact hint consumed by the caller. A slow failure must
		// not erase a newer term concurrently published by another request.
		if entry.matches(key) && sameReplicatedEndpoint(entry.endpoint, endpoint) &&
			sameReplicatedLeaderHintState(entry.state, state) {
			*entry = replicatedLeaderHintEntry{}
			if hot := set.hot.Load(); hot != nil && hot.matches(key) &&
				sameReplicatedEndpoint(hot.endpoint, endpoint) &&
				sameReplicatedLeaderHintState(hot.state, state) {
				set.hot.Store(nil)
			}
			break
		}
	}
	set.mu.Unlock()
}
