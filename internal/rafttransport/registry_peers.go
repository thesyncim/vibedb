package rafttransport

import (
	"crypto/sha256"
	"slices"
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
	snap := registry.readSnap.Load()
	if snap == nil {
		return PhysicalPeer{}, ErrNodeNotFound
	}
	idx, ok := snap.lookupPeer(node)
	if !ok {
		return PhysicalPeer{}, ErrNodeNotFound
	}
	return snap.peerVals[idx], nil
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
	peers := make([]PhysicalPeer, 0, merged.len())
	for i := range merged.entries {
		peers = append(peers, merged.entries[i].val)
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
	snap := registry.readSnap.Load()
	if snap == nil {
		return [sha256.Size]byte{}
	}
	if snap.hasDynamicPeerDigest {
		return snap.peerDigest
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
	return 0
}

func (registry *StaticRegistry) anyActiveMember(node NodeID, match func(*authorityView, uint64) bool) bool {
	if registry == nil {
		return false
	}
	current := registry.dynamic.Load()
	check := func(key memberKey, record memberRecord) bool {
		if record.node != node || registry.memberIsRetired(current, key) {
			return false
		}
		view, ok := registry.currentAuthority(key.group)
		return ok && match(view, key.memberID)
	}
	for i := range registry.nodes.entries {
		e := registry.nodes.entries[i]
		if check(e.key, e.val) {
			return true
		}
	}
	if current != nil {
		for i := range current.nodes.entries {
			e := current.nodes.entries[i]
			if check(e.key, e.val) {
				return true
			}
		}
	}
	return false
}

func (registry *StaticRegistry) peerInUse(node NodeID) bool {
	return registry.anyActiveMember(node, func(view *authorityView, memberID uint64) bool {
		return view.roles.has(memberID) || view.grant.SourceMember == memberID || view.grant.TargetMember == memberID
	})
}

// peerReplicates reports the union of current replication participants across
// all hosted groups. Historical enrollment and completed transition receipts
// retain identity, but do not require a live outbound stream. Callers selecting
// queues for reclamation hold dynamicMu across this check and their selection.
func (registry *StaticRegistry) peerReplicates(node NodeID) bool {
	return registry.anyActiveMember(node, func(view *authorityView, memberID uint64) bool {
		return view.replicationRole(memberID) != MemberEnrolled
	})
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
	next := current.clone()
	retired := peer
	retired.State = PeerRetired
	next.physical.set(proof.NodeID, retired, nodeIDKeyHash)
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
