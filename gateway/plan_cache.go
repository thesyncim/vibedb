package gateway

import (
	"hash/maphash"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/distribution"
)

// executorPlanCacheMax bounds the shared physical-plan cache. The cache is
// organized as a 4-way set-associative lock-free Clock-LRU table (256 buckets
// x 4 ways = 1024 entries), eliminating full map copies on miss/update while
// keeping reads completely lock-free and zero-allocation.
const (
	executorPlanCacheBuckets = 256
	executorPlanCacheWays    = 4
	executorPlanCacheMax     = executorPlanCacheBuckets * executorPlanCacheWays
)

// executorPlanSlot is one immutable slot entry published into
// executorPlanSnapshot. Readers load the slot pointer atomically without
// locks or allocations; the used bit drives Clock-LRU eviction without
// cache-line bouncing on repeated warm hits.
type executorPlanSlot struct {
	hash  uint64
	key   string
	entry executorPlanEntry
	used  atomic.Uint32
}

// executorPlanBucket pads each 4-way bucket to a 64-byte cache line so
// unrelated buckets never false-share on concurrent updates.
type executorPlanBucket struct {
	ways [executorPlanCacheWays]atomic.Pointer[executorPlanSlot]
	_    [32]byte
}

// executorPlanSnapshot is a fixed-size, lock-free 4-way set-associative
// Clock-LRU table published once into Executor.planSnap. Updates mutate only a
// single atomic slot pointer under Executor.planMu, eliminating O(N) maps.Copy
// allocations on cache miss or replacement.
type executorPlanSnapshot struct {
	buckets [executorPlanCacheBuckets]executorPlanBucket
	hands   [executorPlanCacheBuckets]uint8 // mutated only under Executor.planMu
}

// executorPlanEntry is one cached physical planning outcome. The prepared
// statement itself stays in the snapshot's own plan cache; only the
// distribution-dependent physical selection is shared here. The target
// identities, effective optimizer memory caps, and aggregate/stat digest
// certify that the cost context used to admit the plan is unchanged. Plans are
// immutable, so entries are safe for concurrent reads once published.
type executorPlanEntry struct {
	generation              uint64
	statsEpoch              uint64
	routeKind               distribution.RouteKind
	targets                 []distribution.Target
	maxAggregateBytes       uint64
	maxWorkerAggregateBytes uint64
	groupLocal              bool
	hasAggregates           bool
	statDigest              uint64
	physical                *queryplanner.Plan
	planning                queryplanner.OptimizerStatistics
}

func (e executorPlanEntry) matchesPublished(generation, statsEpoch uint64, cache *preparedQueryExecution) bool {
	return e.generation == generation &&
		e.statsEpoch == statsEpoch &&
		e.routeKind == cache.routeKind &&
		e.maxAggregateBytes == cache.maxAggregateBytes &&
		e.maxWorkerAggregateBytes == cache.maxWorkerAggregateBytes &&
		e.physical == cache.physical &&
		slices.Equal(e.targets, cache.targets)
}

const (
	fnv1aOffset64 uint64 = 14695981039346656037
	fnv1aPrime64  uint64 = 1099511628211
)

func fnv1aMix(h, v uint64) uint64 { return (h ^ v) * fnv1aPrime64 }

func fnv1aAppendString(h uint64, s string) uint64 {
	for i := range len(s) {
		h = (h ^ uint64(s[i])) * fnv1aPrime64
	}
	return h
}

func fnv1aAppendBytes(h uint64, b []byte) uint64 {
	for _, c := range b {
		h = (h ^ uint64(c)) * fnv1aPrime64
	}
	return h
}

func avalanche64(h uint64) uint64 {
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

func planCacheHashString(s string) uint64 {
	return avalanche64(fnv1aAppendString(fnv1aOffset64, s))
}

func (bound *BoundPlan) statDigest() uint64 {
	if bound == nil {
		return 0
	}
	h := fnv1aMix(fnv1aOffset64, uint64(len(bound.aggregates)))
	for _, a := range bound.aggregates {
		h = fnv1aMix(h, uint64(a))
	}
	h = fnv1aMix(h, uint64(len(bound.groupKeys)))
	for _, k := range bound.groupKeys {
		h = fnv1aMix(h, uint64(k))
	}
	if bound.groupLocal {
		h = fnv1aMix(h, 1)
	}
	if bound.hasLimit {
		h = fnv1aMix(h, 2)
		h = fnv1aMix(h, uint64(bound.limit))
		h = fnv1aMix(h, uint64(bound.offset))
	}
	for _, ord := range bound.order {
		h = fnv1aMix(h, uint64(ord.Column))
		if ord.Desc {
			h = fnv1aMix(h, 1)
		}
		h = fnv1aMix(h, uint64(ord.Nulls))
	}
	// Incorporate stat constraint domains so aggregate/group memory admission
	// never conflates selective vs unconstrained predicate bindings.
	domains := bound.statConstraints
	if len(domains) == 0 {
		domains = bound.constraints
	}
	h = fnv1aMix(h, uint64(len(domains)))
	for _, d := range domains {
		h = fnv1aMix(h, uint64(d.Kind))
		h = fnv1aMix(h, uint64(len(d.Values)))
		for _, v := range d.Values {
			h = fnv1aMix(h, uint64(v.Kind()))
			if s, ok := v.StringValue(); ok {
				h = fnv1aMix(h, planCacheHashString(s))
			} else if n, ok := v.NumberSpelling(); ok {
				h = fnv1aMix(h, planCacheHashString(n))
			}
		}
	}
	return h
}

func (s *executorPlanSnapshot) lookup(sqlText string, hash uint64) (*executorPlanSlot, bool) {
	if s == nil {
		return nil, false
	}
	bucket := &s.buckets[hash&(executorPlanCacheBuckets-1)]
	for i := range executorPlanCacheWays {
		slot := bucket.ways[i].Load()
		if slot != nil && slot.hash == hash && slot.key == sqlText {
			if slot.used.Load() == 0 {
				slot.used.Store(1)
			}
			return slot, true
		}
	}
	return nil, false
}

func (e *Executor) currentStatsEpoch() uint64 {
	if e == nil || e.catalog == nil {
		return 0
	}
	return e.catalog.statsEpoch.Load()
}

// InvalidatePlanCache drops cached physical plans on this Executor so
// subsequent queries and EXPLAINs re-optimize against newly published statistics.
func (e *Executor) InvalidatePlanCache() {
	if e == nil {
		return
	}
	e.planMu.Lock()
	e.planSnap.Store(nil)
	e.planCacheIdx.Reset()
	clear(e.planCache)
	e.planCache = e.planCache[:0]
	e.planFree = e.planFree[:0]
	e.planMu.Unlock()
}

func (e *Executor) deletePlanCacheKeyLocked(key string) {
	if idx, ok := e.planCacheIdx.DeleteString(key); ok {
		e.planCache[idx] = executorPlanEntry{}
		e.planFree = append(e.planFree, idx)
	}
}

func (e *Executor) putPlanCacheEntryLocked(key string, entry executorPlanEntry) {
	if idx, exists := e.planCacheIdx.GetString(key); exists {
		e.planCache[idx] = entry
		return
	}
	var idx uint32
	if n := len(e.planFree); n > 0 {
		idx = e.planFree[n-1]
		e.planFree = e.planFree[:n-1]
		e.planCache[idx] = entry
	} else {
		idx = uint32(len(e.planCache))
		e.planCache = append(e.planCache, entry)
	}
	e.planCacheIdx.PutString(key, idx)
}

// cachedPhysical returns the physical plan cached for sqlText at generation,
// or false. Reads are completely lock-free via the 4-way set-associative
// atomic table with zero heap allocations.
func (e *Executor) cachedPhysical(sqlText string, generation uint64) (executorPlanEntry, bool) {
	if e == nil || len(sqlText) > maxCachedSQLBytes {
		return executorPlanEntry{}, false
	}
	snap := e.planSnap.Load()
	if snap == nil {
		return executorPlanEntry{}, false
	}
	hash := planCacheHashString(sqlText)
	slot, ok := snap.lookup(sqlText, hash)
	if !ok || slot.entry.generation != generation || slot.entry.statsEpoch != e.currentStatsEpoch() || slot.entry.physical == nil {
		return executorPlanEntry{}, false
	}
	return slot.entry, true
}

// publishPhysical records a working copy's physical plan for reuse, supporting
// both ordinary SELECT and aggregate/GROUP BY physical plans when cache.physical
// is populated. Overlong SQL bypasses the cache instead of pinning unbounded
// request bytes. Updates touch only a single atomic slot (no maps.Copy).
func (e *Executor) publishPhysical(
	sqlText string,
	generation uint64,
	bound *BoundPlan,
	cache *preparedQueryExecution,
) {
	if e == nil || cache == nil || cache.physical == nil || bound == nil ||
		len(sqlText) > maxCachedSQLBytes {
		return
	}
	statsEpoch := e.currentStatsEpoch()
	hash := planCacheHashString(sqlText)
	hasAggs := len(bound.aggregates) != 0 || len(bound.groupKeys) != 0
	var statDigest uint64
	if hasAggs {
		statDigest = bound.statDigest()
	}

	// Lock-free fast path: on a warm hit the atomic slot already carries this
	// exact plan, so avoid acquiring planMu or allocating anything.
	if snap := e.planSnap.Load(); snap != nil {
		if slot, exists := snap.lookup(sqlText, hash); exists &&
			slot.entry.matchesPublished(generation, statsEpoch, cache) &&
			slot.entry.hasAggregates == hasAggs &&
			slot.entry.groupLocal == bound.groupLocal &&
			(!hasAggs || slot.entry.statDigest == statDigest) {
			return
		}
	}

	// Cold publication or replacement: serialize mutations under planMu and
	// update a single slot in the lock-free Clock-LRU table (O(1), no maps.Copy).
	e.planMu.Lock()
	defer e.planMu.Unlock()
	if e.planCache == nil {
		e.planCacheIdx.Reserve(64)
		e.planCache = make([]executorPlanEntry, 0, 64)
	}
	snap := e.planSnap.Load()
	if snap == nil {
		snap = &executorPlanSnapshot{}
		e.planSnap.Store(snap)
	}

	// Re-check under lock to avoid duplicate allocations on concurrent cold misses.
	if idx, exists := e.planCacheIdx.GetString(sqlText); exists &&
		e.planCache[idx].matchesPublished(generation, statsEpoch, cache) &&
		e.planCache[idx].hasAggregates == hasAggs &&
		e.planCache[idx].groupLocal == bound.groupLocal &&
		(!hasAggs || e.planCache[idx].statDigest == statDigest) {
		return
	}

	// Own both the SQL key and target slice: ingress SQL may alias a reused
	// message buffer that must never outlive the request.
	key := strings.Clone(sqlText)
	entry := executorPlanEntry{
		generation:              generation,
		statsEpoch:              statsEpoch,
		routeKind:               cache.routeKind,
		targets:                 slices.Clone(cache.targets),
		maxAggregateBytes:       cache.maxAggregateBytes,
		maxWorkerAggregateBytes: cache.maxWorkerAggregateBytes,
		groupLocal:              bound.groupLocal,
		hasAggregates:           hasAggs,
		statDigest:              statDigest,
		physical:                cache.physical,
		planning:                cache.planning,
	}
	newSlot := &executorPlanSlot{
		hash:  hash,
		key:   key,
		entry: entry,
	}
	newSlot.used.Store(1)

	bucketIdx := hash & (executorPlanCacheBuckets - 1)
	bucket := &snap.buckets[bucketIdx]

	// 1. Replace existing slot for the same key or claim an empty slot.
	targetWay := -1
	for i := range executorPlanCacheWays {
		cur := bucket.ways[i].Load()
		if cur == nil {
			if targetWay < 0 {
				targetWay = i
			}
			continue
		}
		if cur.hash == hash && cur.key == sqlText {
			targetWay = i
			e.deletePlanCacheKeyLocked(cur.key)
			break
		}
	}

	// 2. Bucket is full: run 2-pass Clock-LRU sweep to evict a cold slot.
	if targetWay < 0 {
		hand := int(snap.hands[bucketIdx])
		for step := 0; step < executorPlanCacheWays*2; step++ {
			way := (hand + step) & (executorPlanCacheWays - 1)
			cur := bucket.ways[way].Load()
			if cur == nil {
				targetWay = way
				break
			}
			if cur.used.Swap(0) == 0 {
				targetWay = way
				e.deletePlanCacheKeyLocked(cur.key)
				break
			}
		}
		if targetWay < 0 {
			targetWay = hand
			if cur := bucket.ways[targetWay].Load(); cur != nil {
				e.deletePlanCacheKeyLocked(cur.key)
			}
		}
		snap.hands[bucketIdx] = uint8((targetWay + 1) & (executorPlanCacheWays - 1))
	}

	e.putPlanCacheEntryLocked(key, entry)
	bucket.ways[targetWay].Store(newSlot)
}

// distributedPlanCacheKey uniquely identifies a distributed physical plan
// optimization context, including cluster/catalog identity, aggregate/GROUP BY
// shapes, target shards, row/memory budgets, and stat constraints.
type distributedPlanCacheKey struct {
	catalogDigest           uint64
	generation              uint64
	table                   string
	tablesDigest            uint64
	routeKind               distribution.RouteKind
	targetsDigest           uint64
	targetCount             int
	maxAggregateRows        uint64
	maxAggregateBytes       uint64
	maxWorkerAggregateBytes uint64
	statDigest              uint64
	logicalAccess           queryplanner.Operator
	physicalAccess          queryplanner.Operator
	indexLookup             bool
	candidateRows           int
}

type distributedPlanCacheSlot struct {
	key      distributedPlanCacheKey
	physical *queryplanner.Plan
	planning queryplanner.OptimizerStatistics
	used     atomic.Uint32
}

type distributedPlanBucket struct {
	ways [executorPlanCacheWays]atomic.Pointer[distributedPlanCacheSlot]
	_    [32]byte
}

type distributedPlanBucketMeta struct {
	mu   sync.Mutex
	hand uint8
	_    [48]byte
}

// distributedPlanCache is a 4-way set-associative Clock-LRU cache used by
// optimizeDistributedAccessPlan to cache physical plans for aggregate and
// GROUP BY queries. Buckets and write metadata are cache-line padded so reads
// are completely lock-free, zero-allocation, and free of cross-bucket false sharing.
type distributedPlanCache struct {
	buckets [executorPlanCacheBuckets]distributedPlanBucket
	meta    [executorPlanCacheBuckets]distributedPlanBucketMeta
}

var sharedAggregatePlanCache distributedPlanCache

func (k distributedPlanCacheKey) hash() uint64 {
	h := fnv1aOffset64
	h = fnv1aMix(h, k.catalogDigest)
	h = fnv1aMix(h, k.generation)
	h = fnv1aMix(h, planCacheHashString(k.table))
	h = fnv1aMix(h, k.tablesDigest)
	h = fnv1aMix(h, uint64(k.routeKind))
	h = fnv1aMix(h, k.targetsDigest)
	h = fnv1aMix(h, uint64(k.targetCount))
	h = fnv1aMix(h, k.maxAggregateRows)
	h = fnv1aMix(h, k.maxAggregateBytes)
	h = fnv1aMix(h, k.maxWorkerAggregateBytes)
	h = fnv1aMix(h, k.statDigest)
	h = fnv1aMix(h, uint64(k.logicalAccess))
	h = fnv1aMix(h, uint64(k.physicalAccess))
	if k.indexLookup {
		h = fnv1aMix(h, 1)
	}
	return avalanche64(fnv1aMix(h, uint64(k.candidateRows)))
}

// catalogDigest derives an immutable, allocation-free cluster and
// distribution identity digest without retaining *Snapshot pointers in the
// process-global aggregate plan cache.
func (snap *Snapshot) catalogDigest(route distribution.Route) uint64 {
	h := fnv1aOffset64
	if snap != nil {
		h = fnv1aMix(h, snap.StatsEpoch())
		var zeroSeed maphash.Seed
		if snap.planSeed != zeroSeed {
			h = fnv1aMix(h, maphash.String(snap.planSeed, string(route.Distribution)))
			h = fnv1aMix(h, maphash.String(snap.planSeed, "catalog"))
		}
		h = fnv1aMix(h, uint64(len(snap.config.Distributions)))
		h = fnv1aMix(h, uint64(len(snap.replicatedShards)))
		for i := range route.Targets {
			if rs, ok := snap.replicatedShardAt(route.Distribution, route.Targets[i].Shard); ok {
				h = fnv1aMix(h, 1)
				for _, b := range rs.group.GroupID {
					h = fnv1aMix(h, uint64(b))
				}
				for _, b := range rs.group.ShardIncarnation {
					h = fnv1aMix(h, uint64(b))
				}
				h = fnv1aMix(h, uint64(rs.allocation))
			} else {
				h = fnv1aMix(h, 0)
			}
		}
	}
	h = fnv1aMix(h, planCacheHashString(string(route.Distribution)))
	h = fnv1aMix(h, uint64(route.RoutingVersion))
	return h
}

func (c *distributedPlanCache) get(key distributedPlanCacheKey) (*queryplanner.Plan, queryplanner.OptimizerStatistics, bool) {
	bucket := &c.buckets[key.hash()&(executorPlanCacheBuckets-1)]
	for i := range executorPlanCacheWays {
		slot := bucket.ways[i].Load()
		if slot != nil && slot.key == key && slot.physical != nil {
			if slot.used.Load() == 0 {
				slot.used.Store(1)
			}
			return slot.physical, slot.planning, true
		}
	}
	return nil, queryplanner.OptimizerStatistics{}, false
}

func (c *distributedPlanCache) put(key distributedPlanCacheKey, physical *queryplanner.Plan, planning queryplanner.OptimizerStatistics) {
	if physical == nil {
		return
	}
	key.table = strings.Clone(key.table)
	bucketIdx := key.hash() & (executorPlanCacheBuckets - 1)
	ns := &distributedPlanCacheSlot{key: key, physical: physical, planning: planning}
	ns.used.Store(1)

	meta := &c.meta[bucketIdx]
	meta.mu.Lock()
	defer meta.mu.Unlock()

	bucket := &c.buckets[bucketIdx]
	targetWay := -1
	for i := range executorPlanCacheWays {
		cur := bucket.ways[i].Load()
		if cur == nil {
			if targetWay < 0 {
				targetWay = i
			}
			continue
		}
		if cur.key == key {
			targetWay = i
			break
		}
	}
	if targetWay < 0 {
		// Bucket is full: 2-pass Clock-LRU sweep starting from the bucket hand.
		hand := int(meta.hand)
		for step := 0; step < executorPlanCacheWays*2; step++ {
			way := (hand + step) & (executorPlanCacheWays - 1)
			cur := bucket.ways[way].Load()
			if cur == nil || cur.used.Swap(0) == 0 {
				targetWay = way
				break
			}
		}
		if targetWay < 0 {
			targetWay = hand
		}
		meta.hand = uint8((targetWay + 1) & (executorPlanCacheWays - 1))
	}
	bucket.ways[targetWay].Store(ns)
}

func targetsDigest(targets []distribution.Target) uint64 {
	h := fnv1aOffset64
	for i := range targets {
		h = fnv1aMix(h, planCacheHashString(string(targets[i].Shard)))
		h = fnv1aMix(h, uint64(targets[i].AllocationGeneration))
		h = fnv1aMix(h, uint64(targets[i].OwnershipEpoch))
	}
	return h
}

func tablesDigest(tables []string) uint64 {
	h := fnv1aOffset64
	for _, t := range tables {
		h = fnv1aMix(h, planCacheHashString(t))
	}
	return h
}
