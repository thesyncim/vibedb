package rafttransport

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"slices"

	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

type groupMemberNode struct {
	memberID uint64
	node     NodeID
}

type groupReadSnapshot struct {
	members        []groupMemberNode
	authority      *authoritySlot
	digest         [sha256.Size]byte
	legacyDigest   [sha256.Size]byte
	localMember    uint64
	hasDigest      bool
	hasLocalMember bool
}

func (g *groupReadSnapshot) lookupMember(memberID uint64) (NodeID, bool) {
	for i := range g.members {
		if g.members[i].memberID == memberID {
			return g.members[i].node, true
		}
	}
	return NodeID{}, false
}

func (g *groupReadSnapshot) lookupNode(node NodeID) (uint64, bool) {
	for i := range g.members {
		if g.members[i].node == node {
			return g.members[i].memberID, true
		}
	}
	return 0, false
}

func (g *groupReadSnapshot) lookupPair(from, to uint64) (fromNode, toNode NodeID, fromOK, toOK bool) {
	for i := range g.members {
		m := &g.members[i]
		if m.memberID == from {
			fromNode = m.node
			fromOK = true
			if toOK {
				return
			}
		} else if m.memberID == to {
			toNode = m.node
			toOK = true
			if fromOK {
				return
			}
		}
	}
	return
}

const (
	// Small snapshots scan packed key slices linearly (all keys sit in 1-2 cache lines).
	// Larger snapshots probe compact power-of-two open-addressed index tables (<=50% load).
	flatGroupLinearCap = 4
	flatPeerLinearCap  = 8
	flatTableLinearCap = 8
)

type flatKV[K comparable, V any] struct {
	key K
	val V
}

type flatHashSlot struct {
	hash uint64
	idx  uint32
}

// flatTable is a compact open-addressed index over packed key/value slices.
// Small tables (<= flatTableLinearCap) scan linearly with zero hash slots.
// For pointer-free K and V, both backing slices reside on noscan spans.
type flatTable[K comparable, V any] struct {
	entries []flatKV[K, V]
	slots   []flatHashSlot
}

func (t *flatTable[K, V]) len() int { return len(t.entries) }

func (t *flatTable[K, V]) initCap(n int) {
	if n <= 0 {
		return
	}
	t.entries = make([]flatKV[K, V], 0, n)
	if n > flatTableLinearCap {
		t.slots = make([]flatHashSlot, nextPow2(n*2))
	}
}

func (t *flatTable[K, V]) clone() flatTable[K, V] {
	if len(t.entries) == 0 {
		return flatTable[K, V]{}
	}
	return flatTable[K, V]{
		entries: slices.Clone(t.entries),
		slots:   slices.Clone(t.slots),
	}
}

func (t *flatTable[K, V]) lookupIdx(key K, hashFn func(K) uint64) (int, bool) {
	if len(t.slots) > 0 {
		h := hashFn(key)
		mask := uint64(len(t.slots) - 1)
		pos := h & mask
		for {
			slot := t.slots[pos]
			if slot.hash == 0 {
				return -1, false
			}
			if slot.hash == h && t.entries[slot.idx].key == key {
				return int(slot.idx), true
			}
			pos = (pos + 1) & mask
		}
	}
	for i := range t.entries {
		if t.entries[i].key == key {
			return i, true
		}
	}
	return -1, false
}

func (t *flatTable[K, V]) get(key K, hashFn func(K) uint64) (V, bool) {
	if idx, ok := t.lookupIdx(key, hashFn); ok {
		return t.entries[idx].val, true
	}
	var zero V
	return zero, false
}

func (t *flatTable[K, V]) getOrZero(key K, hashFn func(K) uint64) V {
	v, _ := t.get(key, hashFn)
	return v
}

func (t *flatTable[K, V]) has(key K, hashFn func(K) uint64) bool {
	_, ok := t.lookupIdx(key, hashFn)
	return ok
}

func (t *flatTable[K, V]) insertSlot(h uint64, idx uint32) {
	mask := uint64(len(t.slots) - 1)
	pos := h & mask
	for t.slots[pos].hash != 0 {
		pos = (pos + 1) & mask
	}
	t.slots[pos] = flatHashSlot{hash: h, idx: idx}
}

func (t *flatTable[K, V]) rebuildSlots(capSlots int, hashFn func(K) uint64) {
	slots := make([]flatHashSlot, capSlots)
	t.slots = slots
	for i := range t.entries {
		t.insertSlot(hashFn(t.entries[i].key), uint32(i))
	}
}

func (t *flatTable[K, V]) set(key K, val V, hashFn func(K) uint64) {
	if idx, ok := t.lookupIdx(key, hashFn); ok {
		t.entries[idx].val = val
		return
	}
	idx := len(t.entries)
	t.entries = append(t.entries, flatKV[K, V]{key: key, val: val})
	if len(t.slots) > 0 {
		if len(t.entries)*2 > len(t.slots) {
			t.rebuildSlots(len(t.slots)*2, hashFn)
		} else {
			t.insertSlot(hashFn(key), uint32(idx))
		}
	} else if len(t.entries) > flatTableLinearCap {
		t.rebuildSlots(nextPow2(len(t.entries)*2), hashFn)
	}
}

func (t *flatTable[K, V]) delete(key K, hashFn func(K) uint64) {
	idx, ok := t.lookupIdx(key, hashFn)
	if !ok {
		return
	}
	last := len(t.entries) - 1
	t.entries[idx] = t.entries[last]
	var zero flatKV[K, V]
	t.entries[last] = zero
	t.entries = t.entries[:last]
	if len(t.slots) > 0 {
		if len(t.entries) <= flatTableLinearCap {
			t.slots = nil
		} else {
			t.rebuildSlots(len(t.slots), hashFn)
		}
	}
}

func mixHashUint64(h, v uint64) uint64 {
	h ^= v
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 30
	return h
}

func nonzeroHash(h uint64) uint64 {
	if h == 0 {
		return 1
	}
	return h
}

func nodeIDKeyHash(node NodeID) uint64 {
	return nonzeroHash(nodeIDHash(node))
}

func memberKeyHash(k memberKey) uint64 {
	return nonzeroHash(mixHashUint64(groupKeyHash(k.group), k.memberID))
}

func nodeKeyHash(k nodeKey) uint64 {
	return nonzeroHash(mixHashUint64(groupKeyHash(k.group), nodeIDHash(k.node)))
}

type groupHashSlot struct {
	hash uint64
	idx  uint32
}

type peerHashSlot struct {
	id  NodeID
	idx uint32
}

// registryReadSnapshot is a pre-merged, immutable copy-on-write read view of
// static + dynamic enrollment state. Writers publish a fresh snapshot under
// dynamicMu while hot-path readers perform a single atomic pointer load and
// flat linear or open-addressed lookup with zero allocations and no mutex contention.
type registryReadSnapshot struct {
	groupKeys            []raftmember.GroupKey
	groupVals            []groupReadSnapshot
	groupSlots           []groupHashSlot
	groupMask            uint64
	peerIDs              []NodeID
	peerVals             []PhysicalPeer
	peerSlots            []peerHashSlot
	peerMask             uint64
	peerDigest           [sha256.Size]byte
	hasDynamicPeerDigest bool
	directoryRevision    uint64
}

func groupKeyHash(group raftmember.GroupKey) uint64 {
	// Mix the per-group distinguishing fields (TopologyRecoveryEpoch, ShardIncarnation,
	// GroupID). Returns a nonzero hash so 0 uniquely marks an empty slot.
	h := group.TopologyRecoveryEpoch ^ 0x9e3779b97f4a7c15
	h ^= binary.LittleEndian.Uint64(group.ShardIncarnation[0:8])
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 30
	h ^= binary.LittleEndian.Uint64(group.ShardIncarnation[8:16])
	h *= 0x94d049bb133111eb
	h ^= h >> 27
	h ^= binary.LittleEndian.Uint64(group.GroupID[0:8])
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 30
	h ^= binary.LittleEndian.Uint64(group.GroupID[8:16])
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	if h == 0 {
		return 1
	}
	return h
}

func nodeIDHash(node NodeID) uint64 {
	h := binary.LittleEndian.Uint64(node[0:8]) ^ 0x9e3779b97f4a7c15
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 30
	h ^= binary.LittleEndian.Uint64(node[8:16])
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func nextPow2(n int) int {
	size := 1
	for size < n {
		size <<= 1
	}
	return size
}

func (snap *registryReadSnapshot) buildGroupLookup(groups flatTable[raftmember.GroupKey, groupReadSnapshot]) {
	n := groups.len()
	if n == 0 {
		return
	}
	keys := make([]raftmember.GroupKey, n)
	vals := make([]groupReadSnapshot, n)
	for i := range groups.entries {
		keys[i] = groups.entries[i].key
		vals[i] = groups.entries[i].val
	}
	snap.groupKeys = keys
	snap.groupVals = vals
	if n <= flatGroupLinearCap {
		return
	}
	capSlots := nextPow2(n * 2)
	slots := make([]groupHashSlot, capSlots)
	mask := uint64(capSlots - 1)
	for i := range keys {
		h := groupKeyHash(keys[i])
		pos := h & mask
		for slots[pos].hash != 0 {
			pos = (pos + 1) & mask
		}
		slots[pos] = groupHashSlot{hash: h, idx: uint32(i)}
	}
	snap.groupSlots = slots
	snap.groupMask = mask
}

func (snap *registryReadSnapshot) buildPeerLookup(physical flatTable[NodeID, PhysicalPeer]) {
	n := physical.len()
	if n == 0 {
		return
	}
	ids := make([]NodeID, n)
	vals := make([]PhysicalPeer, n)
	for i := range physical.entries {
		ids[i] = physical.entries[i].key
		vals[i] = physical.entries[i].val
	}
	snap.peerIDs = ids
	snap.peerVals = vals
	if n <= flatPeerLinearCap {
		return
	}
	capSlots := nextPow2(n * 2)
	slots := make([]peerHashSlot, capSlots)
	mask := uint64(capSlots - 1)
	for i := range ids {
		pos := nodeIDHash(ids[i]) & mask
		for slots[pos].id != (NodeID{}) {
			pos = (pos + 1) & mask
		}
		slots[pos] = peerHashSlot{id: ids[i], idx: uint32(i)}
	}
	snap.peerSlots = slots
	snap.peerMask = mask
}

func (snap *registryReadSnapshot) lookupGroup(group raftmember.GroupKey) (*groupReadSnapshot, bool) {
	if len(snap.groupSlots) > 0 {
		return snap.lookupGroupHashed(group)
	}
	for i := range snap.groupKeys {
		if snap.groupKeys[i] == group {
			return &snap.groupVals[i], true
		}
	}
	return nil, false
}

func (snap *registryReadSnapshot) lookupGroupHashed(group raftmember.GroupKey) (*groupReadSnapshot, bool) {
	h := groupKeyHash(group)
	mask := snap.groupMask
	slots := snap.groupSlots
	pos := h & mask
	for {
		slot := slots[pos]
		if slot.hash == 0 {
			return nil, false
		}
		if slot.hash == h && snap.groupKeys[slot.idx] == group {
			return &snap.groupVals[slot.idx], true
		}
		pos = (pos + 1) & mask
	}
}

func (snap *registryReadSnapshot) lookupPeer(node NodeID) (int, bool) {
	if len(snap.peerSlots) > 0 {
		return snap.lookupPeerHashed(node)
	}
	for i := range snap.peerIDs {
		if snap.peerIDs[i] == node {
			return i, true
		}
	}
	return 0, false
}

func (snap *registryReadSnapshot) lookupPeerHashed(node NodeID) (int, bool) {
	mask := snap.peerMask
	slots := snap.peerSlots
	pos := nodeIDHash(node) & mask
	for {
		slot := slots[pos]
		if slot.id == (NodeID{}) {
			return 0, false
		}
		if slot.id == node {
			return int(slot.idx), true
		}
		pos = (pos + 1) & mask
	}
}

func (registry *StaticRegistry) buildReadSnapshot(current *dynamicEnrollment) *registryReadSnapshot {
	snap := &registryReadSnapshot{
		directoryRevision: registry.currentDirectoryRevision(current),
	}
	var groups flatTable[raftmember.GroupKey, groupReadSnapshot]
	groupCap := max(registry.authorities.len(), registry.digests.len())
	if current != nil {
		groupCap += max(current.authorities.len(), current.digests.len())
		if current.peerDigest != ([sha256.Size]byte{}) {
			snap.peerDigest = current.peerDigest
			snap.hasDynamicPeerDigest = true
		}
	}
	groups.initCap(groupCap)

	ensureGroup := func(g raftmember.GroupKey) int {
		if idx, ok := groups.lookupIdx(g, groupKeyHash); ok {
			return idx
		}
		groups.set(g, groupReadSnapshot{}, groupKeyHash)
		idx, _ := groups.lookupIdx(g, groupKeyHash)
		return idx
	}

	// Dynamic authorities first, then static (static takes precedence, matching authoritySlot).
	if current != nil {
		for i := range current.authorities.entries {
			e := current.authorities.entries[i]
			idx := ensureGroup(e.key)
			groups.entries[idx].val.authority = e.val
		}
	}
	for i := range registry.authorities.entries {
		e := registry.authorities.entries[i]
		idx := ensureGroup(e.key)
		groups.entries[idx].val.authority = e.val
	}

	// Static digests first, then dynamic overlay.
	for i := range registry.digests.entries {
		e := registry.digests.entries[i]
		idx := ensureGroup(e.key)
		groups.entries[idx].val.digest = e.val
		groups.entries[idx].val.hasDigest = true
	}
	if current != nil {
		for i := range current.digests.entries {
			e := current.digests.entries[i]
			idx := ensureGroup(e.key)
			groups.entries[idx].val.digest = e.val
			groups.entries[idx].val.hasDigest = true
		}
		for i := range current.legacyDigests.entries {
			e := current.legacyDigests.entries[i]
			idx := ensureGroup(e.key)
			groups.entries[idx].val.legacyDigest = e.val
		}
	}

	// Local members: static first, then dynamic overlay.
	for i := range registry.localMembers.entries {
		e := registry.localMembers.entries[i]
		idx := ensureGroup(e.key)
		groups.entries[idx].val.localMember = e.val
		groups.entries[idx].val.hasLocalMember = true
	}
	if current != nil {
		for i := range current.localMembers.entries {
			e := current.localMembers.entries[i]
			idx := ensureGroup(e.key)
			groups.entries[idx].val.localMember = e.val
			groups.entries[idx].val.hasLocalMember = true
		}
	}

	// Nodes: static first, then dynamic overlay (excluding retired members).
	setMember := func(k memberKey, node NodeID) {
		idx := ensureGroup(k.group)
		ms := groups.entries[idx].val.members
		for j := range ms {
			if ms[j].memberID == k.memberID {
				ms[j].node = node
				return
			}
		}
		groups.entries[idx].val.members = append(ms, groupMemberNode{memberID: k.memberID, node: node})
	}
	for i := range registry.nodes.entries {
		e := registry.nodes.entries[i]
		if !registry.memberIsRetired(current, e.key) {
			setMember(e.key, e.val.node)
		}
	}
	if current != nil {
		for i := range current.nodes.entries {
			e := current.nodes.entries[i]
			if !registry.memberIsRetired(current, e.key) {
				setMember(e.key, e.val.node)
			}
		}
	}

	// Physical peers: static first, then dynamic overlay, minus purged.
	physical := registry.physical
	if current != nil && (current.physical.len() > 0 || current.purgedPhysical.len() > 0) {
		physical = registry.physical.clone()
		for i := range current.physical.entries {
			e := current.physical.entries[i]
			physical.set(e.key, e.val, nodeIDKeyHash)
		}
		for i := range current.purgedPhysical.entries {
			physical.delete(current.purgedPhysical.entries[i].key, nodeIDKeyHash)
		}
	}

	snap.buildGroupLookup(groups)
	snap.buildPeerLookup(physical)
	return snap
}

func (registry *StaticRegistry) lookupGroupFrameContext(
	group raftmember.GroupKey,
	from, to uint64,
) (fromNode, toNode NodeID, fromOK, toOK bool, view *authorityView, roster [sha256.Size]byte, hasRoster bool) {
	if snap := registry.readSnap.Load(); snap != nil {
		if g, ok := snap.lookupGroup(group); ok {
			fromNode, toNode, fromOK, toOK = g.lookupPair(from, to)
			if g.authority != nil {
				view = g.authority.view.Load()
			}
			return fromNode, toNode, fromOK, toOK, view, g.digest, g.hasDigest
		}
		return NodeID{}, NodeID{}, false, false, nil, [sha256.Size]byte{}, false
	}
	var err error
	if fromNode, err = registry.Node(group, from); err == nil {
		fromOK = true
	}
	if toNode, err = registry.Node(group, to); err == nil {
		toOK = true
	}
	view, _ = registry.currentAuthority(group)
	roster, hasRoster = registry.rosterDigest(group)
	return
}

func (registry *StaticRegistry) publishDynamic(next *dynamicEnrollment) {
	snap := registry.buildReadSnapshot(next)
	registry.dynamic.Store(next)
	registry.readSnap.Store(snap)
}

func (registry *StaticRegistry) staticMemberCount() int { return registry.nodes.len() }

func (registry *StaticRegistry) effectiveMemberCount(current *dynamicEnrollment) int {
	if registry == nil {
		return 0
	}
	retired := 0
	dynamicMembers := 0
	if current != nil {
		retired = current.retiredCount
		dynamicMembers = current.memberCount
	}
	return registry.staticMemberCount() - retired + dynamicMembers
}

func (registry *StaticRegistry) membersForGroup(
	group raftmember.GroupKey,
	current *dynamicEnrollment,
) []Member {
	version, _ := registry.ReplicaSetVersion(group)
	members := make([]Member, 0)
	var seenBuf [16]uint64
	seen := seenBuf[:0]
	for i := range registry.nodes.entries {
		key := registry.nodes.entries[i].key
		record := registry.nodes.entries[i].val
		if key.group != group || registry.memberIsRetired(current, key) {
			continue
		}
		members = append(members, Member{Group: group, ReplicaSetVersion: version,
			MemberID: key.memberID, Node: record.node, Role: MemberEnrolled})
		seen = append(seen, key.memberID)
	}
	if current != nil {
		for i := range current.nodes.entries {
			key := current.nodes.entries[i].key
			record := current.nodes.entries[i].val
			if key.group != group || registry.memberIsRetired(current, key) {
				continue
			}
			if slices.Contains(seen, key.memberID) {
				continue
			}
			members = append(members, Member{Group: group, ReplicaSetVersion: version,
				MemberID: key.memberID, Node: record.node, Role: MemberEnrolled})
		}
	}
	// The immutable and dynamic tables have deliberately different storage
	// paths, but their roster digest must be identical on every process. Keep
	// the detached view in canonical member-ID order before any caller hashes
	// it or publishes a handoff proof.
	slices.SortFunc(members, compareMembers)
	return members
}

func (registry *StaticRegistry) memberIsRetired(
	current *dynamicEnrollment,
	key memberKey,
) bool {
	if current == nil {
		return false
	}
	return current.retiredMembers.has(key, memberKeyHash)
}

func physicalPeerDigest(peers flatTable[NodeID, PhysicalPeer]) [sha256.Size]byte {
	ordered := make([]PhysicalPeer, 0, peers.len())
	for i := range peers.entries {
		ordered = append(ordered, peers.entries[i].val)
	}
	slices.SortFunc(ordered, func(left, right PhysicalPeer) int {
		return slices.Compare(left.NodeID[:], right.NodeID[:])
	})
	hash := sha256.New()
	var stateBuf [1]byte
	const domain = "vibedb/raft-transport/physical-peer-directory/v2\x00"
	_, _ = hash.Write([]byte(domain))
	var scalar [8]byte
	for _, peer := range ordered {
		_, _ = hash.Write(peer.NodeID[:])
		_, _ = hash.Write(peer.TrustDomain.ClusterID[:])
		_, _ = hash.Write(peer.TrustDomain.ClusterIncarnation[:])
		binary.BigEndian.PutUint64(scalar[:], peer.Incarnation)
		_, _ = hash.Write(scalar[:])
		binary.BigEndian.PutUint64(scalar[:], peer.Revision)
		_, _ = hash.Write(scalar[:])
		_, _ = hash.Write(peer.ServiceKeyDigest[:])
		_, _ = hash.Write(peer.EnrollmentDigest[:])
		stateBuf[0] = byte(peer.State)
		_, _ = hash.Write(stateBuf[:])
		binary.BigEndian.PutUint32(scalar[:4], uint32(len(peer.Endpoint)))
		_, _ = hash.Write(scalar[:4])
		_, _ = hash.Write([]byte(peer.Endpoint))
	}
	var digest [sha256.Size]byte
	hash.Sum(digest[:0])
	return digest
}

func (current *dynamicEnrollment) clone() *dynamicEnrollment {
	if current == nil {
		current = &dynamicEnrollment{}
	}
	next := *current
	next.nodes = current.nodes.clone()
	next.members = current.members.clone()
	next.retiredMembers = current.retiredMembers.clone()
	next.physical = current.physical.clone()
	next.purgedPhysical = current.purgedPhysical.clone()
	next.legacyDigests = current.legacyDigests.clone()
	next.localMembers = current.localMembers.clone()
	next.digests = current.digests.clone()
	// Preserve the shared atomic slots while detaching the membership table.
	next.authorities = current.authorities.clone()
	return &next
}

// LocalMember returns the sole local member ID for group.
func (registry *StaticRegistry) LocalMember(group raftmember.GroupKey) (uint64, error) {
	if registry == nil {
		return 0, ErrGroupNotFound
	}
	if snap := registry.readSnap.Load(); snap != nil {
		g, ok := snap.lookupGroup(group)
		if !ok || !g.hasLocalMember {
			return 0, ErrGroupNotFound
		}
		return g.localMember, nil
	}
	view := registry.dynamic.Load()
	memberID, ok := uint64(0), false
	if view != nil {
		memberID, ok = view.localMembers.get(group, groupKeyHash)
	}
	if !ok {
		memberID, ok = registry.localMembers.get(group, groupKeyHash)
	}
	if !ok {
		return 0, ErrGroupNotFound
	}
	return memberID, nil
}

// Node returns the node hosting memberID in group.
func (registry *StaticRegistry) Node(group raftmember.GroupKey, memberID uint64) (NodeID, error) {
	if registry == nil {
		return NodeID{}, ErrMemberNotFound
	}
	if snap := registry.readSnap.Load(); snap != nil {
		g, ok := snap.lookupGroup(group)
		if !ok {
			return NodeID{}, ErrMemberNotFound
		}
		node, ok := g.lookupMember(memberID)
		if !ok {
			return NodeID{}, ErrMemberNotFound
		}
		return node, nil
	}
	key := memberKey{group: group, memberID: memberID}
	view := registry.dynamic.Load()
	if registry.memberIsRetired(view, key) {
		return NodeID{}, ErrMemberNotFound
	}
	record, ok := memberRecord{}, false
	if view != nil {
		record, ok = view.nodes.get(key, memberKeyHash)
	}
	if !ok {
		record, ok = registry.nodes.get(key, memberKeyHash)
	}
	if !ok {
		return NodeID{}, ErrMemberNotFound
	}
	return record.node, nil
}

// Role returns memberID's current committed dynamic role in group.
func (registry *StaticRegistry) Role(group raftmember.GroupKey, memberID uint64) (MemberRole, error) {
	view, ok := registry.currentAuthority(group)
	if !ok {
		return 0, ErrMemberNotFound
	}
	role, ok := view.roles.lookup(memberID)
	if !ok {
		return 0, ErrMemberNotFound
	}
	return role, nil
}

// ReplicaSetVersion returns the exact committed authority generation currently
// used to authenticate group traffic.
func (registry *StaticRegistry) ReplicaSetVersion(
	group raftmember.GroupKey,
) (uint64, bool) {
	view, ok := registry.currentAuthority(group)
	if !ok {
		return 0, false
	}
	return view.version, true
}

// ReplicaSetVoterCount reads the voter count and version from the same
// committed authority cut. Bootstrap member mappings can retain removed
// replicas and omit later replacements, so they cannot supply this count.
func (registry *StaticRegistry) ReplicaSetVoterCount(group raftmember.GroupKey) (version uint64, voters int, found bool) {
	view, ok := registry.currentAuthority(group)
	if !ok {
		return 0, 0, false
	}
	for i := range view.roles {
		if view.roles[i].role == MemberVoter {
			voters++
		}
	}
	return view.version, voters, true
}

// Member returns the member hosted by node in group.
func (registry *StaticRegistry) Member(group raftmember.GroupKey, node NodeID) (uint64, error) {
	if registry == nil {
		return 0, ErrNodeNotFound
	}
	if snap := registry.readSnap.Load(); snap != nil {
		g, ok := snap.lookupGroup(group)
		if !ok {
			return 0, ErrNodeNotFound
		}
		memberID, ok := g.lookupNode(node)
		if !ok {
			return 0, ErrNodeNotFound
		}
		return memberID, nil
	}
	key := nodeKey{group: group, node: node}
	view := registry.dynamic.Load()
	memberID, ok := uint64(0), false
	if view != nil {
		memberID, ok = view.members.get(key, nodeKeyHash)
	}
	if !ok {
		memberID, ok = registry.members.get(key, nodeKeyHash)
	}
	if ok && registry.memberIsRetired(view, memberKey{group: group, memberID: memberID}) {
		return 0, ErrNodeNotFound
	}
	if !ok {
		return 0, ErrNodeNotFound
	}
	return memberID, nil
}

func (registry *StaticRegistry) rosterDigest(group raftmember.GroupKey) ([sha256.Size]byte, bool) {
	if registry == nil {
		return [sha256.Size]byte{}, false
	}
	if snap := registry.readSnap.Load(); snap != nil {
		if g, ok := snap.lookupGroup(group); ok && g.hasDigest {
			return g.digest, true
		}
		return [sha256.Size]byte{}, false
	}
	view := registry.dynamic.Load()
	digest, ok := [sha256.Size]byte{}, false
	if view != nil {
		digest, ok = view.digests.get(group, groupKeyHash)
	}
	if !ok {
		digest, ok = registry.digests.get(group, groupKeyHash)
	}
	return digest, ok
}

// RosterDigest returns the exact stable member-to-node enrollment digest for
// one group. It is a detached cut for control-plane ACKs; it does not grant a
// role and must not be used in place of Current ConfState authority.
func (registry *StaticRegistry) RosterDigest(group raftmember.GroupKey) ([sha256.Size]byte, bool) {
	return registry.rosterDigest(group)
}

// AcceptsRosterDigest reports whether digest names the current roster or the
// one bounded adjacent handoff cut retained while an exact enrollment replay
// is still draining. Callers must authenticate the endpoints and bind the
// intent separately; this method only exposes the registry's accepted cuts.
func (registry *StaticRegistry) AcceptsRosterDigest(
	group raftmember.GroupKey,
	digest [sha256.Size]byte,
) bool {
	if registry == nil || digest == ([sha256.Size]byte{}) {
		return false
	}
	if snap := registry.readSnap.Load(); snap != nil {
		g, ok := snap.lookupGroup(group)
		if !ok {
			return false
		}
		if g.hasDigest && g.digest == digest {
			return true
		}
		return g.legacyDigest == digest
	}
	if current, found := registry.rosterDigest(group); found && current == digest {
		return true
	}
	view := registry.dynamic.Load()
	return view != nil && view.legacyDigests.getOrZero(group, groupKeyHash) == digest
}

// AcceptsEnrollmentRosterDigest accepts the normal current roster cut and the
// one static-predeclaration shape used by AddLearner. A static serving process
// may know the exact target member-to-node mapping before that target has a
// Raft role. The gateway can certify only the three current voters at that
// phase, so its digest deliberately excludes that already-known target. This
// helper recognizes precisely that shape; it does not accept a historical or
// arbitrary subset of the registry mapping.
func (registry *StaticRegistry) AcceptsEnrollmentRosterDigest(
	group raftmember.GroupKey, digest [sha256.Size]byte,
	targetMember uint64, targetNode NodeID, initialVoters [3]uint64,
) bool {
	if registry == nil || digest == ([sha256.Size]byte{}) || targetMember == 0 || targetNode == (NodeID{}) {
		return false
	}
	if known, err := registry.Node(group, targetMember); err == nil && known != targetNode {
		return false
	}
	if registry.AcceptsRosterDigest(group, digest) {
		return true
	}
	view, ok := registry.currentAuthority(group)
	if ok && view != nil && len(view.roles) == 3 && view.roles.roleOf(targetMember) == MemberEnrolled {
		for _, member := range registry.membersForGroup(group, registry.dynamic.Load()) {
			if view.roles.roleOf(member.MemberID) == MemberEnrolled && member.MemberID != targetMember &&
				(view.grant == (membershipgrant.Grant{}) || !exactCompletedGrantCut(view.roles, view.grant) || member.MemberID != view.grant.SourceMember) {
				return false
			}
		}
		serving := make([]Member, 0, 3)
		for _, id := range initialVoters {
			if view.roles.roleOf(id) != MemberVoter {
				return false
			}
			node, err := registry.Node(group, id)
			if err != nil {
				return false
			}
			serving = append(serving, Member{Group: group, MemberID: id, Node: node, ReplicaSetVersion: view.version, Role: MemberVoter})
		}
		expected, err := StableRosterDigest(serving)
		if err == nil && expected == digest {
			return true
		}
	}
	members := registry.membersForGroup(group, registry.dynamic.Load())
	if len(members) != len(initialVoters)+1 {
		return false
	}
	for i, memberID := range initialVoters {
		if memberID == 0 {
			return false
		}
		for j := range i {
			if initialVoters[j] == memberID {
				return false
			}
		}
	}
	serving := make([]Member, 0, len(initialVoters))
	seenTarget := false
	for _, member := range members {
		if member.MemberID == targetMember {
			if seenTarget || member.Node != targetNode {
				return false
			}
			seenTarget = true
			continue
		}
		expected := false
		for _, id := range initialVoters {
			if member.MemberID == id {
				expected = true
				break
			}
		}
		if !expected {
			return false
		}
		serving = append(serving, member)
	}
	if !seenTarget || len(serving) != len(initialVoters) {
		return false
	}
	expected, err := StableRosterDigest(serving)
	return err == nil && expected == digest
}

func (registry *StaticRegistry) currentAuthority(group raftmember.GroupKey) (*authorityView, bool) {
	if registry == nil {
		return nil, false
	}
	slot := registry.authoritySlot(group)
	if slot == nil {
		return nil, false
	}
	view := slot.view.Load()
	return view, view != nil
}

func compareMembers(left, right Member) int {
	if result := compareGroupKeys(left.Group, right.Group); result != 0 {
		return result
	}
	return cmp.Compare(left.MemberID, right.MemberID)
}

func compareGroupKeys(left, right raftmember.GroupKey) int {
	if result := slices.Compare(left.ClusterID[:], right.ClusterID[:]); result != 0 {
		return result
	}
	if result := slices.Compare(left.ClusterIncarnation[:], right.ClusterIncarnation[:]); result != 0 {
		return result
	}
	if result := cmp.Compare(left.TopologyRecoveryEpoch, right.TopologyRecoveryEpoch); result != 0 {
		return result
	}
	if result := slices.Compare(left.ShardIncarnation[:], right.ShardIncarnation[:]); result != 0 {
		return result
	}
	return slices.Compare(left.GroupID[:], right.GroupID[:])
}

// StableRosterDigest computes the exact same stable-enrollment digest a
// StaticRegistry bootstrapped from this same member set already carries for
// itself (see rosterDigest). It lets a remote control-plane caller — for
// example the gateway, certifying an EnrollmentIntent.ExpectedRosterDigest
// before fanning an AddLearner enrollment out to every current voter —
// derive the exact fencing value those voters will check against, without
// local access to any one voter's registry. Every member must share the
// same Group; members need not be pre-sorted, matching bootstrap order.
func StableRosterDigest(members []Member) ([sha256.Size]byte, error) {
	if len(members) == 0 {
		return [sha256.Size]byte{}, ErrInvalidGroup
	}
	sorted := slices.Clone(members)
	slices.SortFunc(sorted, compareMembers)
	group := sorted[0].Group
	for _, member := range sorted {
		if member.Group != group {
			return [sha256.Size]byte{}, ErrInvalidGroup
		}
	}
	return rosterDigest(sorted), nil
}

func rosterDigest(members []Member) [sha256.Size]byte {
	hash := sha256.New()
	_, _ = hash.Write([]byte("vibedb/raft-transport/stable-enrollment\x00"))
	var fixed [84]byte
	appendGroupKey(fixed[0:72], members[0].Group)
	clear(fixed[72:80])
	binary.BigEndian.PutUint32(fixed[80:84], uint32(len(members)))
	_, _ = hash.Write(fixed[:])
	var encoded [32]byte
	for _, member := range members {
		binary.BigEndian.PutUint64(encoded[0:8], member.MemberID)
		encoded[8] = 0
		clear(encoded[9:16])
		copy(encoded[16:32], member.Node[:])
		_, _ = hash.Write(encoded[:])
	}
	var digest [sha256.Size]byte
	copy(digest[:], hash.Sum(nil))
	return digest
}

// certifiedEnrollmentBase is a complete proof of the next RF3 membership
// transition. Historical mappings are not authority and cannot veto this cut.
func (registry *StaticRegistry) certifiedEnrollmentBase(group raftmember.GroupKey, grant membershipgrant.Grant, digest [sha256.Size]byte) ([]Member, bool) {
	view, ok := registry.currentAuthority(group)
	if !ok || view == nil || !grant.Valid() || grant.Group != group || view.version != grant.InitialReplicaSetVersion || !exactInitialGrantCut(view.roles, grant) || view.promotion != nil {
		return nil, false
	}
	if prior := view.grant; prior != (membershipgrant.Grant{}) && prior != grant &&
		(!exactCompletedGrantCut(view.roles, prior) || grant.CatalogGeneration <= prior.CatalogGeneration || grant.InitialReplicaSetVersion <= prior.InitialReplicaSetVersion) {
		return nil, false
	}
	members := make([]Member, 3)
	var voters [3]membershipgrant.RosterMember
	for i, id := range grant.InitialVoters {
		node, err := registry.Node(group, id)
		if err != nil {
			return nil, false
		}
		members[i] = Member{Group: group, MemberID: id, Node: node, ReplicaSetVersion: view.version, Role: MemberVoter}
		voters[i] = membershipgrant.RosterMember{Member: id, Node: [16]byte(node)}
	}
	if membershipgrant.CertifiedRosterDigest(group, view.version, voters) != grant.InitialRosterDigest {
		return nil, false
	}
	expected, err := StableRosterDigest(members)
	return members, err == nil && expected == digest
}
