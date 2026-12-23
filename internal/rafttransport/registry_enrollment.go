package rafttransport

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
)

func (registry *StaticRegistry) currentDirectoryRevision(current *dynamicEnrollment) uint64 {
	if current != nil && current.directoryRevision != 0 {
		return current.directoryRevision
	}
	return registry.directoryRevision
}

func (registry *StaticRegistry) normalizeEnrollment(intent EnrollmentIntent) (EnrollmentIntent, error) {
	if registry == nil {
		return EnrollmentIntent{}, ErrPeerUnauthorized
	}
	if intent.Domain == (TrustDomain{}) {
		intent.Domain = registry.trustDomain
	}
	if intent.Domain != registry.trustDomain || !validTrustDomain(intent.Domain) ||
		intent.Digest == ([sha256.Size]byte{}) || intent.DirectoryRevision == 0 {
		return EnrollmentIntent{}, ErrPeerUnauthorized
	}
	peer, err := intent.Peer.normalized(registry.trustDomain)
	if err != nil {
		return EnrollmentIntent{}, err
	}
	if peer.NodeID != registry.local && peer.ServiceKeyDigest == ([sha256.Size]byte{}) {
		return EnrollmentIntent{}, ErrPeerUnauthorized
	}
	intent.Peer = peer
	intent.Peer.EnrollmentDigest = intent.Digest
	if intent.Peer.State != PeerEnrolled {
		return EnrollmentIntent{}, ErrPeerUnauthorized
	}
	if intent.Group == (raftmember.GroupKey{}) {
		if intent.Member != (Member{}) {
			return EnrollmentIntent{}, ErrInvalidGroup
		}
		return intent, nil
	}
	if err := validateMember(intent.Member); err != nil ||
		intent.Member.Group != intent.Group || intent.Member.Node != peer.NodeID ||
		intent.Member.Role != MemberEnrolled ||
		intent.Group.ClusterID != registry.trustDomain.ClusterID ||
		intent.Group.ClusterIncarnation != registry.trustDomain.ClusterIncarnation {
		if err != nil {
			return EnrollmentIntent{}, err
		}
		return EnrollmentIntent{}, ErrPeerUnauthorized
	}
	if intent.ExpectedRosterDigest == ([sha256.Size]byte{}) {
		return EnrollmentIntent{}, ErrPeerUnauthorized
	}
	return intent, nil
}

func enrollmentVerifier(verifiers []EnrollmentVerifier) (EnrollmentVerifier, error) {
	if len(verifiers) > 1 || (len(verifiers) == 1 && verifiers[0] == nil) {
		return nil, ErrPeerUnauthorized
	}
	if len(verifiers) == 0 {
		return nil, ErrPeerUnauthorized
	}
	return verifiers[0], nil
}

func verifyEnrollment(intent EnrollmentIntent, verifier EnrollmentVerifier) error {
	if verifier == nil {
		return ErrPeerUnauthorized
	}
	if err := verifier.VerifyEnrollment(intent); err != nil {
		return errors.Join(ErrPeerUnauthorized, err)
	}
	return nil
}

func verifyEnrollmentContext(
	ctx context.Context,
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
) error {
	if ctx == nil || verifier == nil {
		return ErrPeerUnauthorized
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if contextual, ok := verifier.(ContextEnrollmentVerifier); ok {
		if err := contextual.VerifyEnrollmentContext(ctx, intent); err != nil {
			return errors.Join(ErrPeerUnauthorized, err)
		}
		return nil
	}
	return verifyEnrollment(intent, verifier)
}

func (registry *StaticRegistry) physicalPeerFrom(
	current *dynamicEnrollment,
	node NodeID,
) (PhysicalPeer, bool) {
	if current != nil {
		if _, purged := current.purgedPhysical[node]; purged {
			return PhysicalPeer{}, false
		}
		if peer, ok := current.physical[node]; ok {
			return peer, true
		}
	}
	peer, ok := registry.physical[node]
	return peer, ok
}

func samePhysicalIdentity(left, right PhysicalPeer) bool {
	return left.NodeID == right.NodeID && left.TrustDomain == right.TrustDomain &&
		left.Incarnation == right.Incarnation && left.Revision == right.Revision &&
		left.ServiceKeyDigest == right.ServiceKeyDigest &&
		left.Endpoint == right.Endpoint && left.State == right.State
}

// samePhysicalBinding is the immutable authenticated endpoint binding. A
// control-directory revision may advance while the process incarnation,
// service key, and listener address remain unchanged.
func samePhysicalBinding(left, right PhysicalPeer) bool {
	return left.NodeID == right.NodeID && left.TrustDomain == right.TrustDomain &&
		left.Incarnation == right.Incarnation &&
		left.ServiceKeyDigest == right.ServiceKeyDigest &&
		left.Endpoint == right.Endpoint && left.State == right.State
}

func samePhysicalPrincipal(left, right PhysicalPeer) bool {
	return left.NodeID == right.NodeID && left.TrustDomain == right.TrustDomain &&
		left.Incarnation == right.Incarnation && left.Revision == right.Revision &&
		left.State == right.State &&
		// A legacy static placeholder may acquire its first certified key. A
		// record that already has a key cannot silently rotate it at the same
		// incarnation/revision; rotation must publish a fresh physical record.
		(left.ServiceKeyDigest == right.ServiceKeyDigest ||
			left.ServiceKeyDigest == ([sha256.Size]byte{}))
}

// physicalPeerConflictContext retains the sentinel error while exposing the
// non-secret identity fields needed to diagnose a stale remote directory cut.
// Service-key and enrollment-digest values are intentionally represented only
// by equality booleans; neither digest is safe to put in a process log.
func physicalPeerConflictContext(
	reason string,
	existing, candidate PhysicalPeer,
	intentRevision, currentRevision uint64,
) error {
	return fmt.Errorf(
		"%w: %s node=%x existing_incarnation=%d candidate_incarnation=%d existing_revision=%d candidate_revision=%d existing_endpoint=%q candidate_endpoint=%q intent_directory_revision=%d current_directory_revision=%d same_domain=%t same_node=%t same_incarnation=%t same_revision=%t same_service_key=%t same_endpoint=%t same_state=%t same_enrollment_digest=%t",
		ErrPeerConflict, reason, candidate.NodeID[:], existing.Incarnation, candidate.Incarnation,
		existing.Revision, candidate.Revision, existing.Endpoint, candidate.Endpoint,
		intentRevision, currentRevision, existing.TrustDomain == candidate.TrustDomain,
		existing.NodeID == candidate.NodeID, existing.Incarnation == candidate.Incarnation,
		existing.Revision == candidate.Revision, existing.ServiceKeyDigest == candidate.ServiceKeyDigest,
		existing.Endpoint == candidate.Endpoint, existing.State == candidate.State,
		existing.EnrollmentDigest == candidate.EnrollmentDigest,
	)
}

func (registry *StaticRegistry) mergedPhysical(
	current *dynamicEnrollment,
) map[NodeID]PhysicalPeer {
	merged := make(map[NodeID]PhysicalPeer, len(registry.physical))
	for node, peer := range registry.physical {
		if current != nil {
			if _, purged := current.purgedPhysical[node]; purged {
				continue
			}
		}
		merged[node] = peer
	}
	if current != nil {
		for node, peer := range current.physical {
			if _, purged := current.purgedPhysical[node]; purged {
				continue
			}
			merged[node] = peer
		}
	}
	return merged
}

// EnrollPeer publishes one committed physical identity.  It is deliberately
// independent of any group role.  A caller may supply a commit callback when
// a transport queue must be installed in the same publication window.
func (registry *StaticRegistry) EnrollPeer(
	intent EnrollmentIntent,
	verifiers ...EnrollmentVerifier,
) error {
	verifier, err := enrollmentVerifier(verifiers)
	if err != nil {
		return err
	}
	return registry.enrollPeerWithCommitContext(context.Background(), intent, verifier, nil)
}

func (registry *StaticRegistry) EnrollPeerWithCommit(
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
	commit func() error,
) error {
	return registry.enrollPeerWithCommitContext(context.Background(), intent, verifier, commit)
}

// EnrollPeerContext is the context-aware physical enrollment form. Remote
// verification happens before registry locks are acquired.
func (registry *StaticRegistry) EnrollPeerContext(
	ctx context.Context,
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
) error {
	return registry.enrollPeerWithCommitContext(ctx, intent, verifier, nil)
}

// EnrollPeerContextWithCommit combines context-aware verification with the
// queue publication callback used by OrdinaryTransport.
func (registry *StaticRegistry) EnrollPeerContextWithCommit(
	ctx context.Context,
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
	commit func() error,
) error {
	return registry.enrollPeerWithCommitContext(ctx, intent, verifier, commit)
}

func (registry *StaticRegistry) enrollPeerWithCommitContext(
	ctx context.Context,
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
	commit func() error,
) error {
	if ctx == nil {
		return ErrPeerUnauthorized
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	intent, err := registry.normalizeEnrollment(intent)
	if err != nil {
		return err
	}
	if intent.Group != (raftmember.GroupKey{}) {
		return ErrInvalidGroup
	}
	if err := verifyEnrollmentContext(ctx, intent, verifier); err != nil {
		return err
	}
	if intent.Peer.NodeID == registry.local {
		return ErrPeerConflict
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	current := registry.dynamic.Load()
	if current == nil {
		current = &dynamicEnrollment{directoryRevision: registry.directoryRevision}
	}
	if existing, ok := registry.physicalPeerFrom(current, intent.Peer.NodeID); ok {
		// An exact authenticated enrollment retry may precede later lifecycle
		// revisions of the same principal. Acknowledge it without changing the
		// current record; it cannot revive retirement, rotate a key, or downgrade
		// an endpoint/incarnation. Verification above still runs on every retry.
		if existing.EnrollmentDigest == intent.Digest &&
			existing.Revision >= intent.Peer.Revision && samePhysicalBinding(existing, intent.Peer) {
			if commit != nil {
				return commit()
			}
			return nil
		}
		if intent.DirectoryRevision != registry.currentDirectoryRevision(current) {
			return physicalPeerConflictContext(
				"stale directory revision", existing, intent.Peer,
				intent.DirectoryRevision, registry.currentDirectoryRevision(current),
			)
		}
		// Static bootstrap rosters know the authenticated node but have no
		// endpoint proof.  The first certified directory intent may bind that
		// endpoint in place at the exact current revision.
		if existing.EnrollmentDigest == ([sha256.Size]byte{}) &&
			samePhysicalPrincipal(existing, intent.Peer) &&
			existing.State == PeerEnrolled {
			// Continue below as a bounded copy-on-write update.
		} else if existing.State == PeerEnrolled && intent.Peer.State == PeerEnrolled &&
			samePhysicalBinding(existing, intent.Peer) && intent.Peer.Revision > existing.Revision {
			// A newer authenticated directory cut may refresh lifecycle/revision
			// metadata without rotating the physical enrollment proof. Keep the
			// first grant digest bound to this endpoint while publishing the newer
			// monotone revision.
			intent.Peer.EnrollmentDigest = existing.EnrollmentDigest
		} else {
			if existing.State != PeerRetired || intent.Peer.State != PeerEnrolled ||
				intent.Peer.Incarnation <= existing.Incarnation ||
				intent.Peer.Revision <= existing.Revision {
				return physicalPeerConflictContext(
					"existing enrolled identity is not a newer retired incarnation", existing, intent.Peer,
					intent.DirectoryRevision, registry.currentDirectoryRevision(current),
				)
			}
		}
	} else if intent.DirectoryRevision != registry.currentDirectoryRevision(current) {
		return ErrPeerConflict
	}
	merged := registry.mergedPhysical(current)
	if _, exists := merged[intent.Peer.NodeID]; !exists &&
		len(merged) >= peerLimit(registry.limits) {
		return ErrRegistryBound
	}
	next := cloneDynamicEnrollment(current)
	if next.physical == nil {
		next.physical = make(map[NodeID]PhysicalPeer)
	}
	delete(next.purgedPhysical, intent.Peer.NodeID)
	next.physical[intent.Peer.NodeID] = intent.Peer
	next.directoryRevision = registry.currentDirectoryRevision(current) + 1
	merged[intent.Peer.NodeID] = intent.Peer
	next.peerDigest = physicalPeerDigest(merged)
	if commit != nil {
		if err := commit(); err != nil {
			return err
		}
	}
	registry.publishDynamic(next)
	return nil
}

// EnrollMember atomically adds a stable member-to-node mapping in an existing
// group and, when needed, its physical peer record. The MemberRole must be
// MemberEnrolled; only InstallTransitionGrant plus committed ConfState can
// create voter or learner authority.
func (registry *StaticRegistry) EnrollMember(
	intent EnrollmentIntent,
	verifiers ...EnrollmentVerifier,
) error {
	verifier, err := enrollmentVerifier(verifiers)
	if err != nil {
		return err
	}
	return registry.enrollMemberWithCommitContext(context.Background(), intent, verifier, nil)
}

func (registry *StaticRegistry) EnrollMemberWithCommit(
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
	commit func() error,
) error {
	return registry.enrollMemberWithCommitContext(context.Background(), intent, verifier, commit)
}

// EnrollMemberContext is the context-aware group-member enrollment form.
func (registry *StaticRegistry) EnrollMemberContext(
	ctx context.Context,
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
) error {
	return registry.enrollMemberWithCommitContext(ctx, intent, verifier, nil)
}

// EnrollMemberContextWithCommit combines context-aware verification with the
// queue publication callback used by OrdinaryTransport.
func (registry *StaticRegistry) EnrollMemberContextWithCommit(
	ctx context.Context,
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
	commit func() error,
) error {
	return registry.enrollMemberWithCommitContext(ctx, intent, verifier, commit)
}

func (registry *StaticRegistry) enrollMemberWithCommitContext(
	ctx context.Context,
	intent EnrollmentIntent,
	verifier EnrollmentVerifier,
	commit func() error,
) error {
	if ctx == nil {
		return ErrPeerUnauthorized
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	intent, err := registry.normalizeEnrollment(intent)
	if err != nil {
		return err
	}
	if intent.Group == (raftmember.GroupKey{}) {
		return ErrInvalidGroup
	}
	if err := verifyEnrollmentContext(ctx, intent, verifier); err != nil {
		return err
	}
	if intent.Peer.NodeID == registry.local {
		return ErrPeerConflict
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	current := registry.dynamic.Load()
	if current == nil {
		current = &dynamicEnrollment{directoryRevision: registry.directoryRevision}
	}
	slot := registry.staticAuthority(intent.Group)
	if slot == nil {
		slot = current.authorities[intent.Group]
	}
	if slot == nil {
		return ErrGroupNotFound
	}
	view := slot.view.Load()
	// > rather than !=: intent.Member.ReplicaSetVersion is the config
	// generation this enrollment was computed against, a floor the live
	// authority view must have already reached - not a value it must still
	// match exactly. This registry-level bookkeeping does not itself propose
	// the raft config change, so an unrelated or already-in-flight config
	// change on the same group advancing view.version past that floor is not
	// a conflict; only an intent that claims a NEWER generation than the
	// live view has actually reached is inconsistent. An exact match would
	// reject every retry of an outcome-unknown enrollment once view.version
	// advances even once, since it can never regress back to match.
	if view == nil || intent.Member.ReplicaSetVersion > view.version {
		return ErrPeerConflict
	}
	enrollmentKey := memberKey{group: intent.Group, memberID: intent.Member.MemberID}
	enrollmentNodeKey := nodeKey{group: intent.Group, node: intent.Peer.NodeID}
	if registry.memberIsRetired(current, enrollmentKey) {
		return ErrEnrollmentConflict
	}
	if existing, ok := registry.memberRecord(intent.Group, intent.Member.MemberID, current); ok {
		if existing.node != intent.Peer.NodeID {
			return ErrEnrollmentConflict
		}
		if existing.node == intent.Peer.NodeID &&
			existing.enrollmentDigest == intent.Digest {
			peer, peerOK := registry.physicalPeerFrom(current, intent.Peer.NodeID)
			if !peerOK || !samePhysicalIdentity(peer, intent.Peer) {
				return ErrEnrollmentConflict
			}
			if commit != nil {
				return commit()
			}
			return nil
		}
		if existing.enrollmentDigest != ([sha256.Size]byte{}) {
			return ErrEnrollmentConflict
		}
		// Construction and InstallGroup both declare stable node bindings
		// before enrollment certifies their first intent. This updates the
		// existing mapping without consuming another member slot.
		peer, peerOK := registry.physicalPeerFrom(current, intent.Peer.NodeID)
		if !peerOK {
			return ErrPeerConflict
		}
		if !samePhysicalIdentity(peer, intent.Peer) {
			// A static physical peer record was declared at construction too,
			// before its own process ever started: its endpoint (and any
			// other certified detail) is unknown until enrollment observes it
			// for real. This is the same "bind the first certified endpoint"
			// case the genuinely-new-member path below already handles for a
			// brand-new physical peer.
			if peer.EnrollmentDigest != ([sha256.Size]byte{}) || !samePhysicalPrincipal(peer, intent.Peer) ||
				peer.State != PeerEnrolled {
				return ErrPeerConflict
			}
		}
		if intent.DirectoryRevision != registry.currentDirectoryRevision(current) {
			return ErrPeerConflict
		}
		next := cloneDynamicEnrollment(current)
		if next.physical == nil {
			next.physical = make(map[NodeID]PhysicalPeer)
		}
		certifiedPeer := intent.Peer
		if samePhysicalIdentity(peer, intent.Peer) && peer.State == PeerEnrolled {
			certifiedPeer = peer
		}
		next.physical[intent.Peer.NodeID] = certifiedPeer
		next.nodes[enrollmentKey] = memberRecord{
			node: intent.Peer.NodeID, enrollmentDigest: intent.Digest,
			revision: intent.DirectoryRevision,
		}
		next.directoryRevision = registry.currentDirectoryRevision(current) + 1
		next.peerDigest = physicalPeerDigest(registry.mergedPhysical(next))
		if commit != nil {
			if err := commit(); err != nil {
				return err
			}
		}
		registry.publishDynamic(next)
		return nil
	}
	base, successor := registry.certifiedEnrollmentBase(intent.Group, intent.Grant, intent.ExpectedRosterDigest)
	if expected, ok := registry.rosterDigest(intent.Group); !successor && (!ok || expected != intent.ExpectedRosterDigest) {
		return ErrEnrollmentConflict
	}
	if intent.DirectoryRevision != registry.currentDirectoryRevision(current) {
		return ErrPeerConflict
	}
	if oldMember, err := registry.Member(intent.Group, intent.Peer.NodeID); err == nil {
		if !successor || view.roles[oldMember] != MemberEnrolled {
			return ErrDuplicateNode
		}
	}
	if _, ok := registry.localMembers[intent.Group]; ok && intent.Peer.NodeID == registry.local {
		return ErrLocalMember
	}
	if _, ok := current.localMembers[intent.Group]; ok && intent.Peer.NodeID == registry.local {
		return ErrLocalMember
	}
	oldMembers := registry.membersForGroup(intent.Group, current)
	removed := 0
	if successor {
		removed = len(oldMembers) - len(base)
	}
	if len(oldMembers)-removed >= raftmodel.MaxConfStateMembers ||
		registry.effectiveMemberCount(current)-removed >= registry.limits.MaxMembers {
		return ErrRegistryBound
	}
	if existingPeer, ok := registry.physicalPeerFrom(current, intent.Peer.NodeID); ok {
		if !samePhysicalIdentity(existingPeer, intent.Peer) {
			if existingPeer.EnrollmentDigest == ([sha256.Size]byte{}) &&
				samePhysicalPrincipal(existingPeer, intent.Peer) &&
				existingPeer.State == PeerEnrolled {
				// Bind the first certified endpoint to a static bootstrap peer.
			} else if existingPeer.State != PeerRetired || intent.Peer.State != PeerEnrolled ||
				intent.Peer.Incarnation <= existingPeer.Incarnation ||
				intent.Peer.Revision <= existingPeer.Revision {
				return ErrPeerConflict
			}
		}
	}
	merged := registry.mergedPhysical(current)
	if _, exists := merged[intent.Peer.NodeID]; !exists &&
		len(merged) >= peerLimit(registry.limits) {
		return ErrRegistryBound
	}
	next := cloneDynamicEnrollment(current)
	if successor {
		// The authenticated successor names the exact current RF3. Older
		// mappings and their one previous handoff have no remaining role.
		for _, member := range oldMembers {
			if view.roles[member.MemberID] != MemberEnrolled {
				continue
			}
			key := memberKey{group: intent.Group, memberID: member.MemberID}
			delete(next.nodes, key)
			delete(next.members, nodeKey{group: intent.Group, node: member.Node})
			if _, immutable := registry.nodes[key]; immutable {
				next.retiredMembers[key] = struct{}{}
				next.retiredCount++
			} else {
				next.memberCount--
			}
		}
		delete(next.legacyDigests, intent.Group)
		delete(next.legacyMembers, intent.Group)
	}
	if next.physical == nil {
		next.physical = make(map[NodeID]PhysicalPeer)
	}
	delete(next.purgedPhysical, intent.Peer.NodeID)
	peer := intent.Peer
	if existingPeer, ok := registry.physicalPeerFrom(current, intent.Peer.NodeID); ok &&
		samePhysicalIdentity(existingPeer, intent.Peer) && existingPeer.State == PeerEnrolled {
		// A physical identity may be certified once and then referenced by
		// several group intents.  Keep its original immutable directory proof;
		// the group-specific digest lives in memberRecord below.
		peer = existingPeer
	}
	next.physical[intent.Peer.NodeID] = peer
	next.nodes[enrollmentKey] = memberRecord{
		node: intent.Peer.NodeID, enrollmentDigest: intent.Digest,
		revision: intent.DirectoryRevision,
	}
	next.members[enrollmentNodeKey] = intent.Member.MemberID
	priorMembers := registry.membersForGroup(intent.Group, current)
	if successor {
		priorMembers = base
	}
	allMembers := slices.Clone(priorMembers)
	allMembers = append(allMembers, intent.Member)
	slices.SortFunc(allMembers, compareMembers)
	next.digests[intent.Group] = rosterDigest(allMembers)
	if next.legacyDigests == nil {
		next.legacyDigests = make(map[raftmember.GroupKey][sha256.Size]byte)
	}
	if next.legacyMembers == nil {
		next.legacyMembers = make(map[raftmember.GroupKey]map[uint64]NodeID)
	}
	if priorDigest, ok := registry.rosterDigest(intent.Group); ok {
		// A second enrollment may start only after the control plane has
		// certified that the prior adjacent cut drained. Retaining one legacy
		// digest while allowing a new one would skip a mixed update and permit
		// a queued frame from a non-adjacent roster to be accepted.
		if _, exists := next.legacyDigests[intent.Group]; exists {
			return ErrEnrollmentConflict
		}
		next.legacyDigests[intent.Group] = priorDigest
		oldMembers := make(map[uint64]NodeID, len(priorMembers))
		for _, member := range priorMembers {
			oldMembers[member.MemberID] = member.Node
		}
		next.legacyMembers[intent.Group] = oldMembers
	}
	next.memberCount++
	next.directoryRevision = registry.currentDirectoryRevision(current) + 1
	merged[intent.Peer.NodeID] = peer
	next.peerDigest = physicalPeerDigest(merged)
	if commit != nil {
		if err := commit(); err != nil {
			return err
		}
	}
	registry.publishDynamic(next)
	return nil
}

func (registry *StaticRegistry) groupHasPendingEnrollment(
	group raftmember.GroupKey,
	current *dynamicEnrollment,
) bool {
	view, ok := registry.currentAuthority(group)
	if !ok || view == nil {
		return false
	}
	for _, member := range registry.membersForGroup(group, current) {
		if _, present := view.roles[member.MemberID]; !present {
			// A completed replacement intentionally leaves the retired source
			// mapping in the bounded history until the control plane proves it
			// can be compacted. It is absent from the current roles, but that is
			// a removal cut rather than a pending enrollment. Dynamic enrollment
			// records carry a nonzero intent digest, so they distinguish a newly
			// enrolled target that has not reached ConfState from static/tombstone
			// history without retaining an unbounded compatibility list.
			record, found := registry.memberRecord(group, member.MemberID, current)
			if found && record.enrollmentDigest != ([sha256.Size]byte{}) {
				return true
			}
		}
	}
	return false
}

func (registry *StaticRegistry) memberRecord(
	group raftmember.GroupKey,
	memberID uint64,
	current *dynamicEnrollment,
) (memberRecord, bool) {
	key := memberKey{group: group, memberID: memberID}
	if registry.memberIsRetired(current, key) {
		return memberRecord{}, false
	}
	if current != nil {
		if record, ok := current.nodes[key]; ok {
			return record, true
		}
	}
	record, ok := registry.nodes[key]
	return record, ok
}

func validateLimits(limits Limits) (int, error) {
	if limits.MaxGroups <= 0 || limits.MaxGroups > AbsoluteMaxGroups ||
		limits.MaxMembers <= 0 || limits.MaxPeers < 0 ||
		limits.MaxPeers > AbsoluteMaxPeerDirectoryEntries {
		return 0, fmt.Errorf("%w: %+v", ErrInvalidLimits, limits)
	}
	if limits.MaxGroups > math.MaxInt/raftmodel.MaxConfStateMembers {
		return 0, fmt.Errorf("%w: member capacity overflow", ErrInvalidLimits)
	}
	maxMembers := limits.MaxGroups * raftmodel.MaxConfStateMembers
	if limits.MaxMembers > maxMembers {
		return 0, fmt.Errorf("%w: MaxMembers %d exceeds %d", ErrInvalidLimits, limits.MaxMembers, maxMembers)
	}
	if limits.MaxPeers == 0 {
		limits.MaxPeers = limits.MaxMembers
	}
	return maxMembers, nil
}

func peerLimit(limits Limits) int {
	if limits.MaxPeers > 0 {
		return limits.MaxPeers
	}
	return limits.MaxMembers
}

func validateMember(member Member) error {
	if member.Node == (NodeID{}) {
		return ErrInvalidNode
	}
	if member.MemberID == 0 || raft.IsLocalMsgTarget(member.MemberID) {
		return ErrInvalidMember
	}
	if member.Role != MemberEnrolled && member.Role != MemberVoter && member.Role != MemberLearner {
		return ErrInvalidRole
	}
	if member.ReplicaSetVersion == 0 {
		return ErrReplicaSet
	}
	group := member.Group
	if group.ClusterID == ([16]byte{}) ||
		group.ClusterIncarnation == ([16]byte{}) ||
		group.TopologyRecoveryEpoch == 0 ||
		group.ShardIncarnation == ([16]byte{}) ||
		group.GroupID == ([16]byte{}) {
		return ErrInvalidGroup
	}
	return nil
}

// InstallGroup publishes one complete new group only after install has bound
// its local Runtime to the execution owner. publish is a no-fail closure: the
// caller must invoke it from the serialized owner before that owner can run
// the new Runtime. Returning without invoking publish rolls back enrollment
// and leaves the registry byte-identical.
func (registry *StaticRegistry) InstallGroup(
	members []Member,
	install func(publish func()) error,
) error {
	return registry.installGroup(members, membershipgrant.Grant{}, install)
}

// InstallGroupWithTransitionGrant restores an exact retained grant in the
// same publication as its group. The grant must fit the recovered committed
// authority and certified initial node mapping, just as InstallTransitionGrant
// requires; no observer or execution lane can see an ungranted intermediate cut.
func (registry *StaticRegistry) InstallGroupWithTransitionGrant(
	members []Member,
	grant membershipgrant.Grant,
	install func(publish func()) error,
) error {
	if !grant.Valid() {
		return ErrInvalidMember
	}
	return registry.installGroup(members, grant, install)
}

func (registry *StaticRegistry) installGroup(
	members []Member,
	grant membershipgrant.Grant,
	install func(publish func()) error,
) error {
	if registry == nil || len(members) == 0 || install == nil {
		return ErrInvalidGroup
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()

	group := members[0].Group
	version := members[0].ReplicaSetVersion
	if group == (raftmember.GroupKey{}) || registry.staticAuthority(group) != nil ||
		registry.dynamicAuthority(group) != nil {
		return ErrDuplicateMember
	}
	current := registry.dynamic.Load()
	if current == nil || len(registry.authorities)+len(current.authorities) >= registry.limits.MaxGroups ||
		registry.effectiveMemberCount(current)+len(members) > registry.limits.MaxMembers ||
		len(members) > raftmodel.MaxConfStateMembers {
		return ErrRegistryBound
	}
	detached := slices.Clone(members)
	seenMembers := make(map[uint64]struct{}, len(detached))
	seenNodes := make(map[NodeID]struct{}, len(detached))
	roles := make(map[uint64]MemberRole, len(detached))
	localMember := uint64(0)
	voters := 0
	for index := range detached {
		member := detached[index]
		if err := validateMember(member); err != nil || member.Group != group ||
			member.ReplicaSetVersion != version ||
			member.Group.ClusterID != registry.trustDomain.ClusterID ||
			member.Group.ClusterIncarnation != registry.trustDomain.ClusterIncarnation {
			return errors.Join(ErrInvalidGroup, err)
		}
		if !registry.knownNode(current, member.Node) {
			// OrdinaryTransport owns a fixed per-node queue/dial set. Dynamic
			// groups may reuse those authenticated nodes, but cannot silently
			// introduce a node the shared transport cannot reach.
			return ErrNodeNotFound
		}
		if _, duplicate := seenMembers[member.MemberID]; duplicate {
			return ErrDuplicateMember
		}
		if _, duplicate := seenNodes[member.Node]; duplicate {
			return ErrDuplicateNode
		}
		seenMembers[member.MemberID] = struct{}{}
		seenNodes[member.Node] = struct{}{}
		if member.Node == registry.local {
			if localMember != 0 {
				return ErrLocalMember
			}
			localMember = member.MemberID
		}
		if member.Role == MemberVoter {
			voters++
		}
		if member.Role != MemberEnrolled {
			roles[member.MemberID] = member.Role
		}
	}
	if localMember == 0 {
		return ErrLocalMember
	}
	if voters == 0 {
		return ErrInvalidRole
	}
	view := &authorityView{version: version, roles: roles, roleList: buildRoleList(roles)}
	if grant != (membershipgrant.Grant{}) {
		if grant.Group != group || !grantFitsCommittedCut(view, grant) {
			return ErrReplicaSet
		}
		var initial [3]membershipgrant.RosterMember
		var target NodeID
		for _, member := range detached {
			if member.MemberID == grant.TargetMember {
				target = member.Node
			}
			for index, memberID := range grant.InitialVoters {
				if member.MemberID == memberID {
					initial[index] = membershipgrant.RosterMember{Member: memberID, Node: [16]byte(member.Node)}
				}
			}
		}
		if [16]byte(target) != grant.TargetNode || membershipgrant.CertifiedRosterDigest(
			group, grant.InitialReplicaSetVersion, initial,
		) != grant.InitialRosterDigest {
			return ErrReplicaSet
		}
		view.grant = grant
	}
	slices.SortFunc(detached, compareMembers)
	next := cloneDynamicEnrollment(current)
	for _, member := range detached {
		next.nodes[memberKey{group: group, memberID: member.MemberID}] = memberRecord{node: member.Node, revision: 1}
		next.members[nodeKey{group: group, node: member.Node}] = member.MemberID
	}
	next.localMembers[group] = localMember
	next.digests[group] = rosterDigest(detached)
	slot := &authoritySlot{}
	slot.view.Store(view)
	next.authorities[group] = slot
	next.memberCount += len(detached)
	published := false
	publish := func() {
		if !published {
			registry.publishDynamic(next)
			published = true
		}
	}
	if err := install(publish); err != nil {
		return err
	}
	if !published {
		return ErrInvalidGroup
	}
	return nil
}

func (registry *StaticRegistry) knownNode(dynamic *dynamicEnrollment, node NodeID) bool {
	peer, ok := registry.physicalPeerFrom(dynamic, node)
	return ok && peer.State == PeerEnrolled
}

// RemoveGroup withdraws one dynamically installed group at the exact point
// chosen by its serialized execution owner. Static bootstrap enrollment is
// immutable. A failed uninstall leaves transport authority untouched.
func (registry *StaticRegistry) RemoveGroup(
	group raftmember.GroupKey,
	uninstall func(withdraw func()) error,
) error {
	if registry == nil || group == (raftmember.GroupKey{}) || uninstall == nil {
		return ErrInvalidGroup
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	if registry.staticAuthority(group) != nil {
		return ErrInvalidGroup
	}
	current := registry.dynamic.Load()
	if current == nil || current.authorities[group] == nil {
		return ErrGroupNotFound
	}
	next := cloneDynamicEnrollment(current)
	removed := 0
	for key := range next.nodes {
		if key.group == group {
			delete(next.nodes, key)
			removed++
		}
	}
	for key := range next.members {
		if key.group == group {
			delete(next.members, key)
		}
	}
	for key := range next.retiredMembers {
		if key.group == group {
			if _, static := registry.nodes[key]; static {
				next.retiredCount--
			}
			delete(next.retiredMembers, key)
		}
	}
	delete(next.localMembers, group)
	delete(next.digests, group)
	delete(next.legacyDigests, group)
	delete(next.legacyMembers, group)
	delete(next.authorities, group)
	next.memberCount -= removed
	withdrawn := false
	withdraw := func() {
		if !withdrawn {
			registry.publishDynamic(next)
			withdrawn = true
		}
	}
	if err := uninstall(withdraw); err != nil {
		return err
	}
	if !withdrawn {
		return ErrInvalidGroup
	}
	return nil
}
