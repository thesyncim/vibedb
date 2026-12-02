package gateway

import (
	"encoding/binary"
	"sync"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

// interactiveExactCheckBytes is the running byte sum above which the
// per-statement limit check runs the exact request encoder instead of
// trusting the tracker's upper bounds: half of the 16 MiB wave bound.
const interactiveExactCheckBytes = replication.MaxCommandBytes / 2

// interactiveLimitItem is one mutation a commit entry contributes to the
// request: its base row, or one global-index entry before netting.
type interactiveLimitItem struct {
	group    raftmember.GroupKey
	relation replication.RelationID
	bucket   uint32
	// name identifies the mutation's key within its relation; two entries
	// that net onto one index entry share it.
	name    string
	bytes   uint64
	index   bool
	install bool
	// route and bits are what the exact lowering requires every mutation
	// of one group to agree on. route is the tracker's one interned copy:
	// every item of a group shares it.
	route *ReplicatedRoute
	bits  uint8
}

// interactiveGroupState is one group's share of the bounds: its relations
// with a mutation, and the route every mutation of the group carries with
// the items that reference it.
type interactiveGroupState struct {
	relations int
	route     *ReplicatedRoute
	bits      uint8
	refs      int
}

type interactiveGroupRelation struct {
	group    raftmember.GroupKey
	relation replication.RelationID
}

type interactiveGroupBucket struct {
	group  raftmember.GroupKey
	bucket uint32
}

// interactiveLimitTracker keeps upper bounds of what lowering a transaction's
// entries produces, updated per changed key, so the per-statement size check
// costs the statement's own keys and not the whole block. The bounds only
// certify that the block fits: when any bound reaches a limit the exact
// lowering decides, so a block is refused exactly when COMMIT would refuse
// it. A catalog generation change recomputes every key.
type interactiveLimitTracker struct {
	generation uint64
	lowerer    *interactiveLowerer
	keys       map[string][]interactiveLimitItem
	// items reference-counts each distinct (group, relation, name).
	items map[string]int
	// distinct counts distinct names per group and relation.
	distinct map[interactiveGroupRelation]int
	groups   map[raftmember.GroupKey]interactiveGroupState
	scopes   map[interactiveGroupBucket]int
	buckets  map[raftmember.GroupKey]int
	installs map[string]int
	removes  map[string]int
	// interned supplies the one shared copy of each route the generation's
	// items reference.
	interned  *interactiveRouteCache
	mutations uint64
	bytes     uint64
}

func (tracker *interactiveLimitTracker) reset(snapshot *Snapshot, interned *interactiveRouteCache) {
	*tracker = interactiveLimitTracker{
		generation: snapshot.Generation(), lowerer: newInteractiveLowerer(snapshot),
		keys: make(map[string][]interactiveLimitItem), items: make(map[string]int),
		distinct: make(map[interactiveGroupRelation]int),
		groups:   make(map[raftmember.GroupKey]interactiveGroupState),
		scopes:   make(map[interactiveGroupBucket]int), buckets: make(map[raftmember.GroupKey]int),
		installs: make(map[string]int), removes: make(map[string]int),
		interned: interned,
	}
}

// interactiveRouteCacheRoutesPerGroup bounds the routes one generation
// interns per group; a route past it is copied for its block alone.
const interactiveRouteCacheRoutesPerGroup = 4

// interactiveRouteCache interns, for one catalog generation, the routes the
// limit trackers of every block a committer checks reference. A route is
// immutable once interned, so blocks share one copy and a block that meets
// only interned routes copies none. A newer generation replaces the cache.
type interactiveRouteCache struct {
	mu         sync.Mutex
	generation uint64
	routes     map[raftmember.GroupKey][]*ReplicatedRoute
}

func (cache *interactiveRouteCache) intern(generation uint64, route ReplicatedRoute) *ReplicatedRoute {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if generation > cache.generation || cache.routes == nil {
		cache.generation, cache.routes = generation, make(map[raftmember.GroupKey][]*ReplicatedRoute)
	}
	current := generation == cache.generation
	if current {
		for _, interned := range cache.routes[route.Group] {
			if sameReplicatedSQLRoute(*interned, route) {
				return interned
			}
		}
	}
	interned := cloneDurableRequestRoute(route)
	if current && len(cache.routes[route.Group]) < interactiveRouteCacheRoutesPerGroup {
		cache.routes[route.Group] = append(cache.routes[route.Group], &interned)
	}
	return &interned
}

func interactiveItemID(item *interactiveLimitItem) string {
	id := make([]byte, 0, len(item.group.GroupID)+4+len(item.name))
	id = append(id, item.group.GroupID[:]...)
	id = binary.LittleEndian.AppendUint32(id, uint32(item.relation))
	return string(append(id, item.name...))
}

func (tracker *interactiveLimitTracker) apply(items []interactiveLimitItem, delta int) {
	for index := range items {
		item := &items[index]
		group := tracker.groups[item.group]
		if group.refs == 0 {
			group.route, group.bits = item.route, item.bits
		}
		group.refs += delta
		id := interactiveItemID(item)
		tracker.items[id] += delta
		if count := tracker.items[id]; count == 0 || count == 1 && delta > 0 {
			// The first reference adds a distinct mutation; the last
			// removes it.
			gr := interactiveGroupRelation{group: item.group, relation: item.relation}
			tracker.distinct[gr] += delta
			tracker.mutations = uint64(int64(tracker.mutations) + int64(delta))
			if count == 0 {
				delete(tracker.items, id)
			}
			switch tracker.distinct[gr] {
			case 0:
				delete(tracker.distinct, gr)
				group.relations--
			case 1:
				if delta > 0 {
					group.relations++
				}
			}
		}
		if group.refs == 0 {
			delete(tracker.groups, item.group)
		} else {
			tracker.groups[item.group] = group
		}
		scope := interactiveGroupBucket{group: item.group, bucket: item.bucket}
		tracker.scopes[scope] += delta
		if count := tracker.scopes[scope]; count == 0 || count == 1 && delta > 0 {
			tracker.buckets[item.group] += delta
			if count == 0 {
				delete(tracker.scopes, scope)
			}
		}
		if delta > 0 {
			tracker.bytes += item.bytes
		} else {
			tracker.bytes -= item.bytes
		}
		if item.index {
			if item.install {
				tracker.installs[item.name] += delta
			} else {
				tracker.removes[item.name] += delta
			}
		}
	}
}

// update replaces key's contribution with entry's, or removes it.
func (tracker *interactiveLimitTracker) update(key []byte, entry distributedtxn.CommitEntry, present bool) error {
	if old, ok := tracker.keys[string(key)]; ok {
		tracker.apply(old, -1)
		delete(tracker.keys, string(key))
	}
	if !present {
		return nil
	}
	items, err := tracker.itemsFor(&entry)
	if err != nil {
		return err
	}
	// The exact lowering builds one target per group and refuses a mutation
	// whose route or bucket bits differ from that target's.
	for index := range items {
		item := &items[index]
		if group, ok := tracker.groups[item.group]; ok &&
			(group.bits != item.bits || !sameReplicatedSQLRoute(*group.route, *item.route)) {
			return ErrReplicatedSQLTransactionUnsupported
		}
	}
	tracker.keys[string(key)] = items
	tracker.apply(items, 1)
	return nil
}

func (tracker *interactiveLimitTracker) itemsFor(entry *distributedtxn.CommitEntry) ([]interactiveLimitItem, error) {
	base, sides, err := tracker.lowerer.entry(entry)
	if err != nil {
		return nil, err
	}
	mutation := base.mutation
	bytes := uint64(len(mutation.Key)) + uint64(len(mutation.Value))
	if mutation.Kind == replication.MutationDeleteDigestEqual || mutation.Kind == replication.MutationPutDigestEqual ||
		mutation.Kind == replication.MutationCheckDigestEqual {
		bytes += replication.MutationDigestCompareBytes
	}
	items := make([]interactiveLimitItem, 0, 1+len(sides))
	items = append(items, interactiveLimitItem{
		group: base.route.Group, relation: base.relation, bucket: base.scope.Start,
		name: string(entry.Key), bytes: bytes, route: tracker.internRoute(base.route), bits: base.bits,
	})
	for index := range sides {
		side := &sides[index]
		name, indexRoute, indexProfile, err := tracker.lowerer.snapshot.interactiveIndexTarget(side.program, side.route)
		if err != nil {
			return nil, err
		}
		// The bounds the exact lowering applies to every index entry it
		// writes; netting only removes entries, so a side that fails them
		// fails COMMIT too unless netted away by a later change of the
		// same key, which the next check recomputes.
		if len(side.route.EntryKey) == 0 || len(side.route.EntryKey) > int(indexProfile.MaxKeyBytes) ||
			len(side.route.LocatorValue) > int(indexProfile.MaxDocumentBytes) {
			return nil, ErrTransactionByteLimit
		}
		items = append(items, interactiveLimitItem{
			group: indexRoute.Group, relation: indexProfile.Relation, bucket: side.route.IndexScope.Start,
			route: tracker.internRoute(indexRoute), bits: side.route.IndexBucketBits,
			name: name, index: true, install: side.install,
			bytes: uint64(len(side.route.EntryKey)) + uint64(len(side.route.LocatorValue)) +
				replication.MutationDigestCompareBytes,
		})
	}
	return items, nil
}

// fits reports whether every bound is within its limit, so the exact
// lowering cannot refuse the block for its size.
func (tracker *interactiveLimitTracker) fits(profile Profile) bool {
	if tracker.mutations > profile.MaxTransactionMutations || tracker.bytes > profile.MaxTransactionBytes ||
		tracker.bytes > interactiveExactCheckBytes {
		return false
	}
	for _, count := range tracker.distinct {
		if count > replicatedstate.MaxDistinctMutations {
			return false
		}
	}
	for _, group := range tracker.groups {
		if group.relations > replication.MaxRelationBatches {
			return false
		}
	}
	for _, count := range tracker.buckets {
		if count > distributedtxn.MaxIntentScopes {
			return false
		}
	}
	// Two entries claiming or releasing one index entry: lowering nets or
	// refuses them; let it decide.
	for _, count := range tracker.installs {
		if count > 1 {
			return false
		}
	}
	for _, count := range tracker.removes {
		if count > 1 {
			return false
		}
	}
	return true
}

// checkInteractiveLimits is the per-statement size check of one interactive
// transaction. It updates tracker with the keys the statement changed and
// runs the exact lowering only when a bound reaches its limit.
func (c *InteractiveCommitter) checkInteractiveLimits(
	tracker *interactiveLimitTracker, txn *distributedtxn.InteractiveTxn,
) error {
	snapshot := c.planner.catalog.Current()
	if snapshot == nil {
		return ErrNoCatalog
	}
	rebuild := tracker.lowerer == nil || tracker.generation != snapshot.Generation()
	if rebuild {
		tracker.reset(snapshot, &c.routes)
	}
	err := txn.TakeDirty(func(key []byte, entry distributedtxn.CommitEntry, present bool) error {
		if rebuild {
			return nil
		}
		return tracker.update(key, entry, present)
	})
	if err == nil && rebuild {
		entries, entriesErr := txn.Entries()
		if entriesErr != nil {
			return entriesErr
		}
		for index := range entries {
			if err = tracker.update(entries[index].Key, entries[index], true); err != nil {
				break
			}
		}
	}
	if err != nil {
		// A key that does not lower fails COMMIT the same way; the tracker
		// is rebuilt on the next check.
		tracker.lowerer = nil
		if interactiveSizeError(err) {
			return interactiveLimitError(err)
		}
		return err
	}
	if tracker.fits(c.profile()) {
		return nil
	}
	entries, err := txn.Entries()
	if err != nil {
		return err
	}
	return c.CheckLimits(entries)
}

// internRoute returns the shared copy of route for the tracker's generation.
func (tracker *interactiveLimitTracker) internRoute(route ReplicatedRoute) *ReplicatedRoute {
	return tracker.interned.intern(tracker.generation, route)
}
