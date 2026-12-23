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
	members   []groupMemberNode
	authority *authoritySlot
	digest    [sha256.Size]byte
	hasDigest bool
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
)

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
	nodes                map[memberKey]NodeID
	members              map[nodeKey]uint64
	localMembers         map[raftmember.GroupKey]uint64
	physical             map[NodeID]PhysicalPeer
	digests              map[raftmember.GroupKey][sha256.Size]byte
	legacyDigests        map[raftmember.GroupKey][sha256.Size]byte
	authorities          map[raftmember.GroupKey]*authoritySlot
	groups               map[raftmember.GroupKey]groupReadSnapshot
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

func (snap *registryReadSnapshot) buildGroupLookup() {
	n := len(snap.groups)
	if n == 0 {
		return
	}
	keys := make([]raftmember.GroupKey, 0, n)
	vals := make([]groupReadSnapshot, 0, n)
	for g, entry := range snap.groups {
		keys = append(keys, g)
		vals = append(vals, entry)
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

func (snap *registryReadSnapshot) buildPeerLookup() {
	n := len(snap.physical)
	if n == 0 {
		return
	}
	ids := make([]NodeID, 0, n)
	vals := make([]PhysicalPeer, 0, n)
	for id, peer := range snap.physical {
		ids = append(ids, id)
		vals = append(vals, peer)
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
		nodes:             make(map[memberKey]NodeID, len(registry.nodes)),
		members:           registry.members,
		localMembers:      registry.localMembers,
		physical:          registry.physical,
		digests:           registry.digests,
		authorities:       registry.authorities,
		directoryRevision: registry.currentDirectoryRevision(current),
	}
	for k, rec := range registry.nodes {
		if !registry.memberIsRetired(current, k) {
			snap.nodes[k] = rec.node
		}
	}
	if current != nil {
		for k, rec := range current.nodes {
			if !registry.memberIsRetired(current, k) {
				snap.nodes[k] = rec.node
			}
		}
		if len(current.members) > 0 || len(current.retiredMembers) > 0 {
			snap.members = make(map[nodeKey]uint64, len(registry.members)+len(current.members))
			for k, memberID := range registry.members {
				snap.members[k] = memberID
			}
			for k, memberID := range current.members {
				snap.members[k] = memberID
			}
			if len(current.retiredMembers) > 0 {
				for k, memberID := range snap.members {
					if registry.memberIsRetired(current, memberKey{group: k.group, memberID: memberID}) {
						delete(snap.members, k)
					}
				}
			}
		}
		if len(current.localMembers) > 0 {
			snap.localMembers = make(map[raftmember.GroupKey]uint64, len(registry.localMembers)+len(current.localMembers))
			for k, memberID := range registry.localMembers {
				snap.localMembers[k] = memberID
			}
			for k, memberID := range current.localMembers {
				snap.localMembers[k] = memberID
			}
		}
		if len(current.physical) > 0 || len(current.purgedPhysical) > 0 {
			snap.physical = make(map[NodeID]PhysicalPeer, len(registry.physical)+len(current.physical))
			for k, peer := range registry.physical {
				snap.physical[k] = peer
			}
			for k, peer := range current.physical {
				snap.physical[k] = peer
			}
			for k := range current.purgedPhysical {
				delete(snap.physical, k)
			}
		}
		if len(current.digests) > 0 {
			snap.digests = make(map[raftmember.GroupKey][sha256.Size]byte, len(registry.digests)+len(current.digests))
			for k, digest := range registry.digests {
				snap.digests[k] = digest
			}
			for k, digest := range current.digests {
				snap.digests[k] = digest
			}
		}
		if len(current.legacyDigests) > 0 {
			snap.legacyDigests = make(map[raftmember.GroupKey][sha256.Size]byte, len(current.legacyDigests))
			for k, digest := range current.legacyDigests {
				snap.legacyDigests[k] = digest
			}
		}
		if len(current.authorities) > 0 {
			snap.authorities = make(map[raftmember.GroupKey]*authoritySlot, len(registry.authorities)+len(current.authorities))
			for k, slot := range current.authorities {
				snap.authorities[k] = slot
			}
			// Static authority slots take precedence over dynamic overlay, matching authoritySlot.
			for k, slot := range registry.authorities {
				snap.authorities[k] = slot
			}
		}
		if current.peerDigest != ([sha256.Size]byte{}) {
			snap.peerDigest = current.peerDigest
			snap.hasDynamicPeerDigest = true
		}
	}
	// Pre-merge per-group routing + authority + digest into one compact lookup
	// entry so EncodeOutbound and DecodeInbound resolve fromNode, toNode,
	// authority, and roster digest in a single map lookup.
	groupCount := max(len(snap.authorities), len(snap.digests))
	if groupCount > 0 || len(snap.nodes) > 0 {
		snap.groups = make(map[raftmember.GroupKey]groupReadSnapshot, groupCount)
		for g, slot := range snap.authorities {
			entry := snap.groups[g]
			entry.authority = slot
			snap.groups[g] = entry
		}
		for g, digest := range snap.digests {
			entry := snap.groups[g]
			entry.digest = digest
			entry.hasDigest = true
			snap.groups[g] = entry
		}
		for k, node := range snap.nodes {
			entry := snap.groups[k.group]
			entry.members = append(entry.members, groupMemberNode{memberID: k.memberID, node: node})
			snap.groups[k.group] = entry
		}
	}
	snap.buildGroupLookup()
	snap.buildPeerLookup()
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

func (registry *StaticRegistry) staticMemberCount() int { return len(registry.nodes) }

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
	seen := make(map[uint64]struct{})
	for key, record := range registry.nodes {
		if key.group != group {
			continue
		}
		if registry.memberIsRetired(current, key) {
			continue
		}
		members = append(members, Member{Group: group, ReplicaSetVersion: version,
			MemberID: key.memberID, Node: record.node, Role: MemberEnrolled})
		seen[key.memberID] = struct{}{}
	}
	if current != nil {
		for key, record := range current.nodes {
			if key.group != group {
				continue
			}
			if registry.memberIsRetired(current, key) {
				continue
			}
			if _, exists := seen[key.memberID]; exists {
				continue
			}
			members = append(members, Member{Group: group, ReplicaSetVersion: version,
				MemberID: key.memberID, Node: record.node, Role: MemberEnrolled})
		}
	}
	// The immutable and dynamic maps have deliberately different storage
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
	_, retired := current.retiredMembers[key]
	return retired
}

func physicalPeerDigest(peers map[NodeID]PhysicalPeer) [sha256.Size]byte {
	ordered := make([]PhysicalPeer, 0, len(peers))
	for _, peer := range peers {
		ordered = append(ordered, peer)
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

func clonePhysicalPeers(peers map[NodeID]PhysicalPeer) map[NodeID]PhysicalPeer {
	copyPeers := make(map[NodeID]PhysicalPeer, len(peers))
	for node, peer := range peers {
		copyPeers[node] = peer
	}
	return copyPeers
}

func cloneDynamicEnrollment(current *dynamicEnrollment) *dynamicEnrollment {
	next := &dynamicEnrollment{
		nodes: make(map[memberKey]memberRecord), members: make(map[nodeKey]uint64),
		retiredMembers: make(map[memberKey]struct{}),
		physical:       make(map[NodeID]PhysicalPeer),
		purgedPhysical: make(map[NodeID]struct{}),
		legacyDigests:  make(map[raftmember.GroupKey][sha256.Size]byte),
		legacyMembers:  make(map[raftmember.GroupKey]map[uint64]NodeID),
		localMembers:   make(map[raftmember.GroupKey]uint64),
		digests:        make(map[raftmember.GroupKey][sha256.Size]byte),
		authorities:    make(map[raftmember.GroupKey]*authoritySlot),
	}
	if current == nil {
		return next
	}
	next.memberCount = current.memberCount
	next.retiredCount = current.retiredCount
	next.peerDigest = current.peerDigest
	next.directoryRevision = current.directoryRevision
	for key, value := range current.nodes {
		next.nodes[key] = value
	}
	for key, value := range current.members {
		next.members[key] = value
	}
	for key := range current.retiredMembers {
		next.retiredMembers[key] = struct{}{}
	}
	for node := range current.purgedPhysical {
		next.purgedPhysical[node] = struct{}{}
	}
	for key, value := range current.physical {
		next.physical[key] = value
	}
	for group, digest := range current.legacyDigests {
		next.legacyDigests[group] = digest
	}
	for group, members := range current.legacyMembers {
		copyMembers := make(map[uint64]NodeID, len(members))
		for member, node := range members {
			copyMembers[member] = node
		}
		next.legacyMembers[group] = copyMembers
	}
	for key, value := range current.localMembers {
		next.localMembers[key] = value
	}
	for key, value := range current.digests {
		next.digests[key] = value
	}
	for key, value := range current.authorities {
		next.authorities[key] = value
	}
	return next
}

// LocalMember returns the sole local member ID for group.
func (registry *StaticRegistry) LocalMember(group raftmember.GroupKey) (uint64, error) {
	if registry == nil {
		return 0, ErrGroupNotFound
	}
	if snap := registry.readSnap.Load(); snap != nil {
		memberID, ok := snap.localMembers[group]
		if !ok {
			return 0, ErrGroupNotFound
		}
		return memberID, nil
	}
	view := registry.dynamic.Load()
	memberID, ok := uint64(0), false
	if view != nil {
		memberID, ok = view.localMembers[group]
	}
	if !ok {
		memberID, ok = registry.localMembers[group]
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
	key := memberKey{group: group, memberID: memberID}
	if snap := registry.readSnap.Load(); snap != nil {
		node, ok := snap.nodes[key]
		if !ok {
			return NodeID{}, ErrMemberNotFound
		}
		return node, nil
	}
	view := registry.dynamic.Load()
	if registry.memberIsRetired(view, key) {
		return NodeID{}, ErrMemberNotFound
	}
	record, ok := memberRecord{}, false
	if view != nil {
		record, ok = view.nodes[key]
	}
	if !ok {
		record, ok = registry.nodes[key]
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
	role, ok := view.roles[memberID]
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
	for _, role := range view.roles {
		if role == MemberVoter {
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
	key := nodeKey{group: group, node: node}
	if snap := registry.readSnap.Load(); snap != nil {
		memberID, ok := snap.members[key]
		if !ok {
			return 0, ErrNodeNotFound
		}
		return memberID, nil
	}
	view := registry.dynamic.Load()
	memberID, ok := uint64(0), false
	if view != nil {
		memberID, ok = view.members[key]
	}
	if !ok {
		memberID, ok = registry.members[key]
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
		digest, ok = view.digests[group]
	}
	if !ok {
		digest, ok = registry.digests[group]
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
		if current, found := snap.digests[group]; found && current == digest {
			return true
		}
		return snap.legacyDigests[group] == digest
	}
	if current, found := registry.rosterDigest(group); found && current == digest {
		return true
	}
	view := registry.dynamic.Load()
	return view != nil && view.legacyDigests[group] == digest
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
	if ok && view != nil && len(view.roles) == 3 && view.roles[targetMember] == MemberEnrolled {
		for _, member := range registry.membersForGroup(group, registry.dynamic.Load()) {
			if view.roles[member.MemberID] == MemberEnrolled && member.MemberID != targetMember &&
				(view.grant == (membershipgrant.Grant{}) || !exactCompletedGrantCut(view.roles, view.grant) || member.MemberID != view.grant.SourceMember) {
				return false
			}
		}
		serving := make([]Member, 0, 3)
		for _, id := range initialVoters {
			if view.roles[id] != MemberVoter {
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
	wantVoters := make(map[uint64]struct{}, len(initialVoters))
	for _, memberID := range initialVoters {
		if memberID == 0 {
			return false
		}
		if _, duplicate := wantVoters[memberID]; duplicate {
			return false
		}
		wantVoters[memberID] = struct{}{}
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
		if _, expected := wantVoters[member.MemberID]; !expected {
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
