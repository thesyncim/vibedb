package rafttransport

import (
	"crypto/sha256"
	"slices"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

// LocalNode returns the registry's configured local node ID.
func (registry *StaticRegistry) LocalNode() NodeID {
	if registry == nil {
		return NodeID{}
	}
	return registry.local
}

// TrustDomain returns the single cluster identity bound to every group in the
// immutable registry.
func (registry *StaticRegistry) TrustDomain() TrustDomain {
	if registry == nil {
		return TrustDomain{}
	}
	return registry.trustDomain
}

// PhysicalPeer returns the current authenticated directory record.  A
// retired record remains visible until its stable group mappings can be
// forgotten by the authoritative owner; this preserves restart diagnostics
// without keeping a transport worker alive.
func (registry *StaticRegistry) PhysicalPeer(node NodeID) (PhysicalPeer, error) {
	if registry == nil || node == (NodeID{}) {
		return PhysicalPeer{}, ErrNodeNotFound
	}
	if snap := registry.readSnap.Load(); snap != nil {
		idx, ok := snap.lookupPeer(node)
		if !ok {
			return PhysicalPeer{}, ErrNodeNotFound
		}
		return snap.peerVals[idx], nil
	}
	peer, ok := registry.physicalPeerFrom(registry.dynamic.Load(), node)
	if !ok {
		return PhysicalPeer{}, ErrNodeNotFound
	}
	return peer, nil
}

// Peer is a concise lookup alias for PhysicalPeer.
func (registry *StaticRegistry) Peer(node NodeID) (PhysicalPeer, error) {
	return registry.PhysicalPeer(node)
}

// IsPeerEnrolled reports whether node is currently eligible for an
// authenticated ordinary stream.  It does not inspect or grant group roles.
func (registry *StaticRegistry) IsPeerEnrolled(node NodeID) bool {
	peer, err := registry.PhysicalPeer(node)
	return err == nil && peer.State == PeerEnrolled
}

// VerifyPeerBinding checks the credential that authenticated one connection
// against the current physical directory cut.  The check is deliberately
// independent of group authority: enrollment only makes the endpoint
// discoverable, while ConfState admission still decides whether it may carry
// Raft traffic.
//
// A zero ServiceKeyDigest is retained only for legacy in-memory test/loopback
// records created by NewStaticRegistry, where the connection also has no TLS
// key material. A real authenticated leaf must never be accepted against an
// unbound static record; restored and dynamically enrolled directory records
// must carry a nonzero digest. Once a digest is present, every connection
// (including a reused pooled stream) must present the exact same leaf SPKI
// digest.
func (registry *StaticRegistry) VerifyPeerBinding(
	identity PeerIdentity,
	serviceKeyDigest [sha256.Size]byte,
) error {
	if registry == nil || !validPeerIdentity(identity) ||
		identity.TrustDomain != registry.trustDomain {
		return ErrPeerUnauthorized
	}
	peer, err := registry.PhysicalPeer(identity.Node)
	if err != nil || peer.State != PeerEnrolled || peer.TrustDomain != identity.TrustDomain {
		return ErrPeerUnauthorized
	}
	if peer.ServiceKeyDigest == ([sha256.Size]byte{}) {
		if serviceKeyDigest == ([sha256.Size]byte{}) {
			return nil
		}
		return ErrPeerKeyMismatch
	}
	if serviceKeyDigest == ([sha256.Size]byte{}) ||
		serviceKeyDigest != peer.ServiceKeyDigest {
		return ErrPeerKeyMismatch
	}
	return nil
}

// VerifyPeerConnectionBinding is the convenience form used by authenticated
// service adapters.  It performs no network operation and is safe to call
// before every request on a pooled PeerConnection.
func (registry *StaticRegistry) VerifyPeerConnectionBinding(
	connection PeerConnection,
) error {
	if connection == nil {
		return ErrPeerUnauthorized
	}
	return registry.VerifyPeerBinding(connection.PeerIdentity(), connection.PeerKeyDigest())
}

// PeerDirectory returns a bounded, node-ID-sorted detached directory cut.
func (registry *StaticRegistry) PeerDirectory() []PhysicalPeer {
	if registry == nil {
		return nil
	}
	merged := registry.mergedPhysical(registry.dynamic.Load())
	peers := make([]PhysicalPeer, 0, len(merged))
	for _, peer := range merged {
		peers = append(peers, peer)
	}
	slices.SortFunc(peers, func(left, right PhysicalPeer) int {
		return slices.Compare(left.NodeID[:], right.NodeID[:])
	})
	return peers
}

// PeerDirectoryDigest identifies the exact physical directory cut.  It is
// intentionally distinct from the group roster digest carried in Raft frames.
func (registry *StaticRegistry) PeerDirectoryDigest() [sha256.Size]byte {
	if registry == nil {
		return [sha256.Size]byte{}
	}
	if snap := registry.readSnap.Load(); snap != nil {
		if snap.hasDynamicPeerDigest {
			return snap.peerDigest
		}
		return registry.peerDigest
	}
	current := registry.dynamic.Load()
	if current != nil && current.peerDigest != ([sha256.Size]byte{}) {
		return current.peerDigest
	}
	return registry.peerDigest
}

// PeerDirectoryRevision returns the monotonic revision used to fence a
// committed enrollment or retirement against concurrent control changes.
func (registry *StaticRegistry) PeerDirectoryRevision() uint64 {
	if registry == nil {
		return 0
	}
	if snap := registry.readSnap.Load(); snap != nil {
		return snap.directoryRevision
	}
	return registry.currentDirectoryRevision(registry.dynamic.Load())
}

// CanRetirePeer checks all currently retained group authority views.  It is a
// local safety check; a control-plane caller should additionally bind its
// complete catalog/gateway reference scan in PeerRetirementProof.
func (registry *StaticRegistry) CanRetirePeer(node NodeID) error {
	if registry == nil {
		return ErrNodeNotFound
	}
	peer, err := registry.PhysicalPeer(node)
	if err != nil {
		return err
	}
	if peer.State == PeerRetired {
		return nil
	}
	if registry.peerInUse(node) {
		return ErrPeerInUse
	}
	return nil
}

func (registry *StaticRegistry) peerInUse(node NodeID) bool {
	if registry == nil {
		return false
	}
	for key, record := range registry.nodes {
		if record.node != node {
			continue
		}
		if registry.memberIsRetired(registry.dynamic.Load(), key) {
			continue
		}
		if view, ok := registry.currentAuthority(key.group); ok {
			if _, active := view.roles[key.memberID]; active {
				return true
			}
			if view.grant.SourceMember == key.memberID || view.grant.TargetMember == key.memberID {
				return true
			}
		}
	}
	current := registry.dynamic.Load()
	if current != nil {
		for key, record := range current.nodes {
			if record.node != node {
				continue
			}
			if registry.memberIsRetired(current, key) {
				continue
			}
			if view, ok := registry.currentAuthority(key.group); ok {
				if _, active := view.roles[key.memberID]; active {
					return true
				}
				if view.grant.SourceMember == key.memberID || view.grant.TargetMember == key.memberID {
					return true
				}
			}
		}
	}
	return false
}

// peerReplicates reports the union of current replication participants across
// all hosted groups. Historical enrollment and completed transition receipts
// retain identity, but do not require a live outbound stream. Callers selecting
// queues for reclamation hold dynamicMu across this check and their selection.
func (registry *StaticRegistry) peerReplicates(node NodeID) bool {
	current := registry.dynamic.Load()
	active := func(key memberKey, record memberRecord) bool {
		if record.node != node || registry.memberIsRetired(current, key) {
			return false
		}
		view, ok := registry.currentAuthority(key.group)
		return ok && replicationRole(view, key.memberID) != MemberEnrolled
	}
	for key, record := range registry.nodes {
		if active(key, record) {
			return true
		}
	}
	if current != nil {
		for key, record := range current.nodes {
			if active(key, record) {
				return true
			}
		}
	}
	return false
}

// RetirePhysicalPeer marks one physical identity retired at an exact
// directory revision.  The optional commit callback is used by
// OrdinaryTransport to fence its queue before the new directory cut becomes
// visible. No callback is invoked while a network operation is in progress.
func (registry *StaticRegistry) RetirePhysicalPeer(
	proof PeerRetirementProof,
	commit ...func() error,
) error {
	if registry == nil || proof.NodeID == (NodeID{}) || proof.NodeID == registry.local || proof.Revision == 0 ||
		proof.Incarnation == 0 || proof.DirectoryRevision == 0 {
		return ErrPeerConflict
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	current := registry.dynamic.Load()
	if current == nil {
		current = &dynamicEnrollment{directoryRevision: registry.directoryRevision}
	}
	peer, ok := registry.physicalPeerFrom(current, proof.NodeID)
	if !ok {
		return ErrNodeNotFound
	}
	if peer.Incarnation != proof.Incarnation || peer.Revision != proof.Revision ||
		proof.DirectoryRevision != registry.currentDirectoryRevision(current) {
		return ErrPeerConflict
	}
	if proof.DirectoryDigest != ([sha256.Size]byte{}) &&
		proof.DirectoryDigest != registry.PeerDirectoryDigest() {
		return ErrPeerConflict
	}
	if peer.State == PeerRetired {
		if len(commit) > 1 {
			return ErrPeerConflict
		}
		if len(commit) == 1 && commit[0] != nil {
			return commit[0]()
		}
		return nil
	}
	if registry.peerInUse(proof.NodeID) {
		return ErrPeerInUse
	}
	next := cloneDynamicEnrollment(current)
	retired := peer
	retired.State = PeerRetired
	next.physical[proof.NodeID] = retired
	next.directoryRevision = registry.currentDirectoryRevision(current) + 1
	if len(commit) > 1 {
		return ErrPeerConflict
	}
	next.peerDigest = physicalPeerDigest(registry.mergedPhysical(next))
	if len(commit) == 1 && commit[0] != nil {
		if err := commit[0](); err != nil {
			return err
		}
	}
	registry.publishDynamic(next)
	for _, hook := range registry.retiredHooks {
		hook(proof.NodeID)
	}
	return nil
}

// ForgetRetiredPeer compacts a retired physical record only after the
// committed control directory has persisted its tombstone and all group
// mappings/transport queues are gone. The exact retirement proof fences the
// operation; a future enrollment must present a newer authority-certified
// identity at a fresh directory revision.
func (registry *StaticRegistry) ForgetRetiredPeer(proof PeerRetirementProof) error {
	if registry == nil || proof.NodeID == (NodeID{}) || proof.NodeID == registry.local ||
		proof.Incarnation == 0 || proof.Revision == 0 || proof.DirectoryRevision == 0 {
		return ErrPeerConflict
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	current := registry.dynamic.Load()
	if current == nil {
		return ErrNodeNotFound
	}
	peer, ok := registry.physicalPeerFrom(current, proof.NodeID)
	if !ok {
		return ErrNodeNotFound
	}
	if peer.State != PeerRetired || peer.Incarnation != proof.Incarnation ||
		peer.Revision != proof.Revision ||
		proof.DirectoryRevision != registry.currentDirectoryRevision(current) {
		return ErrPeerConflict
	}
	if proof.DirectoryDigest == ([sha256.Size]byte{}) ||
		proof.DirectoryDigest != registry.PeerDirectoryDigest() {
		return ErrPeerConflict
	}
	if registry.peerInUse(proof.NodeID) {
		return ErrPeerInUse
	}
	next := cloneDynamicEnrollment(current)
	delete(next.physical, proof.NodeID)
	if _, immutable := registry.physical[proof.NodeID]; immutable {
		next.purgedPhysical[proof.NodeID] = struct{}{}
	}
	next.directoryRevision = registry.currentDirectoryRevision(current) + 1
	next.peerDigest = physicalPeerDigest(registry.mergedPhysical(next))
	registry.publishDynamic(next)
	return nil
}

// PurgeRetiredPeer is the control-plane wording for ForgetRetiredPeer.
func (registry *StaticRegistry) PurgeRetiredPeer(proof PeerRetirementProof) error {
	return registry.ForgetRetiredPeer(proof)
}

// CompleteRosterHandoff retires the one adjacent compatibility digest after a
// control-plane fanout has observed queue drain from every authorized voter.
// The registry cannot infer that remote fact locally, so the caller supplies a
// certified exact authority/roster/directory cut. No network work is performed
// under dynamicMu and no arbitrary stale digest becomes acceptable.
func (registry *StaticRegistry) CompleteRosterHandoff(
	proof RosterHandoffProof,
) error {
	if registry == nil || proof.Group == (raftmember.GroupKey{}) ||
		proof.LegacyDigest == ([sha256.Size]byte{}) ||
		proof.CurrentDigest == ([sha256.Size]byte{}) ||
		proof.AuthorityVersion == 0 || proof.DirectoryRevision == 0 {
		return ErrEnrollmentConflict
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	current := registry.dynamic.Load()
	if current == nil {
		return ErrEnrollmentConflict
	}
	slot := registry.authoritySlot(proof.Group)
	if slot == nil {
		return ErrGroupNotFound
	}
	view := slot.view.Load()
	if view == nil || view.version != proof.AuthorityVersion ||
		proof.DirectoryRevision != registry.currentDirectoryRevision(current) {
		return ErrPeerConflict
	}
	if current.legacyDigests[proof.Group] != proof.LegacyDigest {
		return ErrEnrollmentConflict
	}
	currentDigest, ok := registry.rosterDigest(proof.Group)
	if !ok || currentDigest != proof.CurrentDigest {
		return ErrEnrollmentConflict
	}
	if registry.groupHasPendingEnrollment(proof.Group, current) {
		return ErrEnrollmentConflict
	}
	next := cloneDynamicEnrollment(current)
	delete(next.legacyDigests, proof.Group)
	delete(next.legacyMembers, proof.Group)
	next.directoryRevision = registry.currentDirectoryRevision(current) + 1
	registry.publishDynamic(next)
	return nil
}

// AcknowledgeRosterHandoff is the control-plane wording for
// CompleteRosterHandoff.
func (registry *StaticRegistry) AcknowledgeRosterHandoff(
	proof RosterHandoffProof,
) error {
	return registry.CompleteRosterHandoff(proof)
}

// RetireMember compacts one group mapping after the committed authority has
// removed it and any transition grant has been revoked. The exact roster,
// authority, and directory revisions fence the operation against a concurrent
// enrollment or decommission. It leaves the physical peer record intact so a
// separate all-groups reference scan can decide when to retire its queue.
func (registry *StaticRegistry) RetireMember(
	proof MemberRetirementProof,
	commit ...func() error,
) error {
	if registry == nil || proof.Group == (raftmember.GroupKey{}) ||
		proof.MemberID == 0 || proof.Node == (NodeID{}) ||
		proof.AuthorityVersion == 0 || proof.RosterDigest == ([sha256.Size]byte{}) ||
		proof.DirectoryRevision == 0 || len(commit) > 1 {
		return ErrEnrollmentConflict
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	current := registry.dynamic.Load()
	if current == nil {
		current = &dynamicEnrollment{directoryRevision: registry.directoryRevision}
	}
	slot := registry.authoritySlot(proof.Group)
	if slot == nil {
		return ErrGroupNotFound
	}
	view := slot.view.Load()
	if view == nil || view.version != proof.AuthorityVersion ||
		proof.DirectoryRevision != registry.currentDirectoryRevision(current) {
		return ErrPeerConflict
	}
	currentDigest, ok := registry.rosterDigest(proof.Group)
	if !ok || currentDigest != proof.RosterDigest {
		return ErrEnrollmentConflict
	}
	key := memberKey{group: proof.Group, memberID: proof.MemberID}
	record, ok := registry.memberRecord(proof.Group, proof.MemberID, current)
	if !ok {
		return ErrMemberNotFound
	}
	if record.node != proof.Node {
		return ErrEnrollmentConflict
	}
	if proof.Node == registry.local {
		return ErrLocalMember
	}
	if _, active := view.roles[proof.MemberID]; active ||
		view.grant.SourceMember == proof.MemberID || view.grant.TargetMember == proof.MemberID ||
		(view.promotion != nil && view.promotion.TargetMember == proof.MemberID) {
		return ErrPeerInUse
	}
	if _, handoffPending := current.legacyDigests[proof.Group]; handoffPending {
		return ErrEnrollmentConflict
	}

	next := cloneDynamicEnrollment(current)
	if _, already := next.retiredMembers[key]; already {
		if len(commit) == 1 && commit[0] != nil {
			return commit[0]()
		}
		return nil
	}
	if _, immutable := registry.nodes[key]; immutable {
		// A certified bootstrap member has an override in next.nodes, but
		// still occupies its original static slot. Hide the immutable mapping
		// as well as discarding that override so it cannot reappear.
		delete(next.nodes, key)
		delete(next.members, nodeKey{group: proof.Group, node: proof.Node})
		next.retiredMembers[key] = struct{}{}
		next.retiredCount++
	} else if _, dynamic := next.nodes[key]; dynamic {
		delete(next.nodes, key)
		delete(next.members, nodeKey{group: proof.Group, node: proof.Node})
		if next.memberCount <= 0 {
			return ErrEnrollmentConflict
		}
		next.memberCount--
	} else {
		return ErrMemberNotFound
	}
	activeMembers := registry.membersForGroup(proof.Group, next)
	if len(activeMembers) == 0 {
		return ErrLocalMember
	}
	if next.digests == nil {
		next.digests = make(map[raftmember.GroupKey][sha256.Size]byte)
	}
	next.digests[proof.Group] = rosterDigest(activeMembers)
	if next.legacyDigests == nil {
		next.legacyDigests = make(map[raftmember.GroupKey][sha256.Size]byte)
	}
	if next.legacyMembers == nil {
		next.legacyMembers = make(map[raftmember.GroupKey]map[uint64]NodeID)
	}
	next.legacyDigests[proof.Group] = currentDigest
	oldMembers := make(map[uint64]NodeID, len(activeMembers)+1)
	for _, member := range registry.membersForGroup(proof.Group, current) {
		oldMembers[member.MemberID] = member.Node
	}
	next.legacyMembers[proof.Group] = oldMembers
	next.directoryRevision = registry.currentDirectoryRevision(current) + 1
	if len(commit) == 1 && commit[0] != nil {
		if err := commit[0](); err != nil {
			return err
		}
	}
	registry.publishDynamic(next)
	return nil
}
