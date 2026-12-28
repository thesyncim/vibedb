// Package rafttransport provides a bounded static identity registry, a
// current-format ordinary-message frame boundary, and a composable
// authenticated peer-stream foundation for Multi-Raft.
//
// Callers supply connection discovery, enrolled certificates, listener
// ownership, and the exact trusted metadata grant. raftservice publishes each
// durable ConfState cut into the bounded dynamic authority view.
package rafttransport

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

// AbsoluteMaxGroups is the process-wide hard ceiling for retained Raft groups.
const AbsoluteMaxGroups = 4096

var (
	ErrInvalidLimits   = errors.New("rafttransport: invalid registry limits")
	ErrRegistryBound   = errors.New("rafttransport: registry bound exceeded")
	ErrInvalidNode     = errors.New("rafttransport: invalid node ID")
	ErrInvalidGroup    = errors.New("rafttransport: invalid group key")
	ErrInvalidMember   = errors.New("rafttransport: invalid member ID")
	ErrInvalidRole     = errors.New("rafttransport: invalid member role")
	ErrReplicaSet      = errors.New("rafttransport: invalid replica-set version")
	ErrDuplicateMember = errors.New("rafttransport: duplicate group member")
	ErrDuplicateNode   = errors.New("rafttransport: duplicate group node")
	ErrLocalMember     = errors.New("rafttransport: group must have exactly one local member")
	ErrGroupNotFound   = errors.New("rafttransport: group not found")
	ErrMemberNotFound  = errors.New("rafttransport: member not found")
	ErrNodeNotFound    = errors.New("rafttransport: node not found")
	// ErrPeerUnauthorized means that a physical endpoint was presented without
	// a committed enrollment proof.  A certificate identity alone is never
	// enough to add a peer to the transport directory.
	ErrPeerUnauthorized   = errors.New("rafttransport: physical peer enrollment is not authorized")
	ErrPeerConflict       = errors.New("rafttransport: physical peer enrollment conflicts")
	ErrPeerKeyMismatch    = errors.New("rafttransport: physical peer service key does not match")
	ErrPeerInUse          = errors.New("rafttransport: physical peer is still referenced")
	ErrPeerRetired        = errors.New("rafttransport: physical peer is retired")
	ErrPeerBusy           = errors.New("rafttransport: physical peer still has queued traffic")
	ErrEnrollmentConflict = errors.New("rafttransport: group member enrollment conflicts")
)

// NodeID identifies one enrolled endpoint. PeerTLS derives this exact binary
// principal from a verified critical certificate extension.
type NodeID [16]byte

// MemberRole is dynamic committed Raft authority. MemberEnrolled carries only
// stable authenticated identity and grants no Raft traffic role.
type MemberRole uint8

const (
	MemberEnrolled MemberRole = 0
	MemberVoter    MemberRole = 1
	MemberLearner  MemberRole = 2
)

// Member binds one Raft member ID to its transport node within one group.
type Member struct {
	Group             raftmember.GroupKey
	ReplicaSetVersion uint64
	MemberID          uint64
	Node              NodeID
	Role              MemberRole
}

// Limits bounds all retained registry state. Both fields are required.
type Limits struct {
	MaxGroups  int
	MaxMembers int
	// MaxPeers bounds physical identities retained by the process.  A zero
	// value uses MaxMembers as the conservative default, keeping old callers
	// source compatible while ensuring a dynamic directory remains bounded.
	MaxPeers int
}

const (
	AbsoluteMaxPeerDirectoryEntries = AbsoluteMaxTransportPeers
	MaxPeerEndpointBytes            = 4096
)

// PeerState is the physical-node lifecycle.  It deliberately carries no Raft
// role: MemberVoter and MemberLearner are derived only from committed
// ConfState authority below.
type PeerState uint8

const (
	PeerEnrolled PeerState = iota + 1
	PeerRetiring
	PeerRetired
)

// PhysicalPeer is the bounded, authenticated endpoint directory record.  The
// endpoint is discovery data and is accepted only when a caller-provided
// EnrollmentVerifier certifies the exact record.  Node is retained as a
// compatibility spelling for small integrations; NodeID is canonical.
type PhysicalPeer struct {
	NodeID      NodeID
	Node        NodeID
	TrustDomain TrustDomain
	Incarnation uint64
	Revision    uint64
	// ServiceKeyDigest binds this physical incarnation to the authenticated
	// leaf public key.  It is intentionally separate from NodeID: a recycled
	// certificate or a new session cannot claim an old directory entry merely
	// by presenting the same logical principal.
	ServiceKeyDigest [sha256.Size]byte
	EnrollmentDigest [sha256.Size]byte
	Endpoint         string
	Address          string
	State            PeerState
}

func (peer PhysicalPeer) normalized(domain TrustDomain) (PhysicalPeer, error) {
	if peer.NodeID == (NodeID{}) {
		peer.NodeID = peer.Node
	} else if peer.Node != (NodeID{}) && peer.Node != peer.NodeID {
		return PhysicalPeer{}, ErrInvalidNode
	}
	if peer.NodeID == (NodeID{}) {
		return PhysicalPeer{}, ErrInvalidNode
	}
	if peer.TrustDomain == (TrustDomain{}) {
		peer.TrustDomain = domain
	}
	if peer.TrustDomain != domain || peer.Incarnation == 0 || peer.Revision == 0 {
		return PhysicalPeer{}, ErrPeerConflict
	}
	if peer.Endpoint != "" && peer.Address != "" && peer.Endpoint != peer.Address {
		return PhysicalPeer{}, ErrPeerConflict
	}
	if peer.Endpoint == "" {
		peer.Endpoint = peer.Address
	}
	if len(peer.Endpoint) > MaxPeerEndpointBytes {
		return PhysicalPeer{}, ErrPeerConflict
	}
	if peer.State == 0 {
		peer.State = PeerEnrolled
	}
	if peer.State != PeerEnrolled && peer.State != PeerRetiring && peer.State != PeerRetired {
		return PhysicalPeer{}, ErrPeerConflict
	}
	peer.Node = peer.NodeID
	peer.Address = peer.Endpoint
	return peer, nil
}

// EnrollmentIntent is the small leaf contract between a replicated control
// plane and this package.  The verifier must have read and certified the
// exact committed intent; this package then checks identity, revision, role,
// and roster invariants before publishing a copy-on-write directory cut.
// Group and Member are zero for physical-only enrollment.
type EnrollmentIntent struct {
	Digest               [sha256.Size]byte
	Domain               TrustDomain
	Peer                 PhysicalPeer
	Group                raftmember.GroupKey
	Member               Member
	ExpectedRosterDigest [sha256.Size]byte
	DirectoryRevision    uint64
	// Grant carries the exact catalog transition authority that certified this
	// enrollment.  It is optional for the low-level registry API and legacy
	// physical-only callers, but the RF3 serving callback requires it before
	// publishing a durable enrollment receipt.
	Grant membershipgrant.Grant
}

// EnrollmentVerifier is intentionally tiny so gateway can adapt its
// committed GroupEnrollmentIntent without an import cycle.  Implementations
// must not perform network I/O while registry publication is in progress.
type EnrollmentVerifier interface {
	VerifyEnrollment(EnrollmentIntent) error
}

// ContextEnrollmentVerifier is the optional context-aware form used when a
// control-plane adapter must read a committed catalog row or certificate
// authority remotely. The registry invokes it before taking dynamicMu, then
// rechecks the intent's directory revision under that lock.
type ContextEnrollmentVerifier interface {
	EnrollmentVerifier
	VerifyEnrollmentContext(context.Context, EnrollmentIntent) error
}

type EnrollmentVerifierFunc func(EnrollmentIntent) error

func (verify EnrollmentVerifierFunc) VerifyEnrollment(intent EnrollmentIntent) error {
	if verify == nil {
		return ErrPeerUnauthorized
	}
	return verify(intent)
}

// VerifyEnrollmentContext lets the small function adapter participate in a
// context-aware enrollment call while preserving the original synchronous
// verifier contract.
func (verify EnrollmentVerifierFunc) VerifyEnrollmentContext(
	ctx context.Context,
	intent EnrollmentIntent,
) error {
	if ctx == nil {
		return ErrPeerUnauthorized
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if verify == nil {
		return ErrPeerUnauthorized
	}
	return verify(intent)
}

// PeerRetirementProof fences a physical directory cut.  Current authority
// references are checked locally as well; the proof lets a control-plane
// adapter bind retirement to its complete external reference scan.
type PeerRetirementProof struct {
	NodeID            NodeID
	Incarnation       uint64
	Revision          uint64
	DirectoryRevision uint64
	DirectoryDigest   [sha256.Size]byte
}

// MemberRetirementProof authorizes bounded compaction of one historical
// member-to-node mapping after the committed authority no longer references
// it. Physical peer retirement remains a separate operation: the node record
// may still be needed by another group or by the transport drain fence.
type MemberRetirementProof struct {
	Group             raftmember.GroupKey
	MemberID          uint64
	Node              NodeID
	AuthorityVersion  uint64
	RosterDigest      [sha256.Size]byte
	DirectoryRevision uint64
}

// RosterHandoffProof certifies that every currently authorized endpoint has
// drained the old roster cut. The registry uses it to retire the one adjacent
// compatibility digest before a subsequent enrollment starts a new handoff.
type RosterHandoffProof struct {
	Group             raftmember.GroupKey
	LegacyDigest      [sha256.Size]byte
	CurrentDigest     [sha256.Size]byte
	AuthorityVersion  uint64
	DirectoryRevision uint64
}

type memberKey struct {
	group    raftmember.GroupKey
	memberID uint64
}

type memberRecord struct {
	node             NodeID
	enrollmentDigest [sha256.Size]byte
	revision         uint64
}

type nodeKey struct {
	group raftmember.GroupKey
	node  NodeID
}

type memberRoleList []memberRoleEntry

func (r memberRoleList) lookup(memberID uint64) (MemberRole, bool) {
	for i := range r {
		if r[i].memberID == memberID {
			return r[i].role, true
		}
	}
	return MemberEnrolled, false
}

func (r memberRoleList) roleOf(memberID uint64) MemberRole {
	role, _ := r.lookup(memberID)
	return role
}

func (r memberRoleList) has(memberID uint64) bool {
	_, ok := r.lookup(memberID)
	return ok
}

func (r memberRoleList) set(memberID uint64, role MemberRole) memberRoleList {
	for i := range r {
		if r[i].memberID == memberID {
			r[i].role = role
			return r
		}
	}
	return append(r, memberRoleEntry{memberID: memberID, role: role})
}

// StaticRegistry keeps immutable member-to-node enrollment plus atomically
// published bounded dynamic ConfState authority. Its methods are concurrent.
//
// The enrollment digest excludes roles and ReplicaSetVersion. Dynamic views
// are advanced only from an exact committed ConfState and metadata grant.
type StaticRegistry struct {
	local             NodeID
	trustDomain       TrustDomain
	limits            Limits
	nodes             flatTable[memberKey, memberRecord]
	members           flatTable[nodeKey, uint64]
	physical          flatTable[NodeID, PhysicalPeer]
	peerDigest        [sha256.Size]byte
	directoryRevision uint64
	localMembers      flatTable[raftmember.GroupKey, uint64]
	digests           flatTable[raftmember.GroupKey, [sha256.Size]byte]
	authorities       flatTable[raftmember.GroupKey, *authoritySlot]
	_                 [64]byte
	readSnap          atomic.Pointer[registryReadSnapshot]
	_                 [64]byte
	dynamicMu         sync.Mutex
	dynamic           atomic.Pointer[dynamicEnrollment]
	// retiredHooks run, under dynamicMu, after a physical peer is retired.
	retiredHooks []func(NodeID)
}

// OnPeerRetired registers hook to run once each time a physical peer is
// retired, after the retirement is published. hook must not block and must
// not call back into the registry.
func (registry *StaticRegistry) OnPeerRetired(hook func(NodeID)) {
	if registry == nil || hook == nil {
		return
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	registry.retiredHooks = append(registry.retiredHooks, hook)
}

// dynamicEnrollment is a copy-on-write overlay for groups adopted after
// process start. Ordinary frame admission remains lock-free: mutations are
// cold control-plane operations and publish one immutable overlay pointer.
type dynamicEnrollment struct {
	nodes   flatTable[memberKey, memberRecord]
	members flatTable[nodeKey, uint64]
	// retiredMembers hides immutable bootstrap mappings only after an exact
	// committed removal cut. Keeping tombstones bounded by MaxMembers avoids
	// resurrecting a stale member during restart or a mixed directory update.
	retiredMembers flatTable[memberKey, struct{}]
	physical       flatTable[NodeID, PhysicalPeer]
	// purgedPhysical hides immutable bootstrap records only after the
	// authority has durably tombstoned the node. Dynamic records can be
	// removed outright; the separate set prevents a stale static principal
	// from reappearing through the immutable base map.
	purgedPhysical    flatTable[NodeID, struct{}]
	peerDigest        [sha256.Size]byte
	directoryRevision uint64
	// legacyDigests forms one bounded enrollment handoff.  The current roster
	// digest still names the complete member-to-node map, while the legacy cut
	// lets already-authorized members finish in-flight traffic during
	// staggered directory publication.
	legacyDigests flatTable[raftmember.GroupKey, [sha256.Size]byte]
	localMembers  flatTable[raftmember.GroupKey, uint64]
	digests       flatTable[raftmember.GroupKey, [sha256.Size]byte]
	authorities   flatTable[raftmember.GroupKey, *authoritySlot]
	memberCount   int
	retiredCount  int // retired tombstones that hide immutable mappings
}

type memberRoleEntry struct {
	memberID uint64
	role     MemberRole
}

type authorityView struct {
	version      uint64
	roles        memberRoleList
	grant        membershipgrant.Grant
	revokedGrant membershipgrant.Grant
	promotion    *raftmember.DurablePromotionProof
	// replay belongs to the same durable Runtime incarnation. It proves old
	// configuration bytes, never a historical sender role.
	replay raftmember.CommittedConfigurationReplay
}

func (v *authorityView) roleOf(memberID uint64) MemberRole {
	return v.roles.roleOf(memberID)
}

type authoritySlot struct{ view atomic.Pointer[authorityView] }

// NewStaticRegistry validates and copies one current static roster before
// publishing it. It accepts members in any order. The caller must derive every
// group, role, and ReplicaSetVersion from the exact trusted bootstrap topology.
func NewStaticRegistry(local NodeID, members []Member, limits Limits) (*StaticRegistry, error) {
	maxMembers, err := validateLimits(limits)
	if err != nil {
		return nil, err
	}
	if len(members) == 0 {
		return nil, ErrInvalidGroup
	}
	if len(members) > limits.MaxMembers || len(members) > maxMembers {
		return nil, fmt.Errorf("%w: members %d exceed %d", ErrRegistryBound, len(members), limits.MaxMembers)
	}
	if local == (NodeID{}) {
		return nil, ErrInvalidNode
	}

	registry := &StaticRegistry{
		local:  local,
		limits: limits,
	}
	registry.nodes.initCap(len(members))
	registry.members.initCap(len(members))
	registry.directoryRevision = 1
	registry.dynamic.Store(&dynamicEnrollment{directoryRevision: registry.directoryRevision})
	var groups flatTable[raftmember.GroupKey, struct{}]
	var groupMembers flatTable[raftmember.GroupKey, int]
	var groupVoters flatTable[raftmember.GroupKey, int]
	var groupVersions flatTable[raftmember.GroupKey, uint64]
	detached := slices.Clone(members)
	for i := range members {
		member := members[i]
		if err := validateMember(member); err != nil {
			return nil, fmt.Errorf("member %d: %w", i, err)
		}
		memberDomain := TrustDomain{
			ClusterID:          member.Group.ClusterID,
			ClusterIncarnation: member.Group.ClusterIncarnation,
		}
		if i == 0 {
			registry.trustDomain = memberDomain
		} else if memberDomain != registry.trustDomain {
			return nil, fmt.Errorf("member %d: %w: mixed trust domain", i, ErrInvalidGroup)
		}

		mKey := memberKey{group: member.Group, memberID: member.MemberID}
		if registry.nodes.has(mKey, memberKeyHash) {
			return nil, fmt.Errorf("member %d: %w", i, ErrDuplicateMember)
		}
		nKey := nodeKey{group: member.Group, node: member.Node}
		if registry.members.has(nKey, nodeKeyHash) {
			return nil, fmt.Errorf("member %d: %w", i, ErrDuplicateNode)
		}
		if !groups.has(member.Group, groupKeyHash) {
			if groups.len() == limits.MaxGroups {
				return nil, fmt.Errorf("%w: groups exceed %d", ErrRegistryBound, limits.MaxGroups)
			}
			groups.set(member.Group, struct{}{}, groupKeyHash)
			groupVersions.set(member.Group, member.ReplicaSetVersion, groupKeyHash)
		} else if groupVersions.getOrZero(member.Group, groupKeyHash) != member.ReplicaSetVersion {
			return nil, fmt.Errorf("member %d: %w", i, ErrReplicaSet)
		}
		cnt := groupMembers.getOrZero(member.Group, groupKeyHash)
		if cnt == raftmodel.MaxConfStateMembers {
			return nil, fmt.Errorf("%w: group members exceed %d", ErrRegistryBound, raftmodel.MaxConfStateMembers)
		}
		groupMembers.set(member.Group, cnt+1, groupKeyHash)
		if member.Role == MemberVoter {
			groupVoters.set(member.Group, groupVoters.getOrZero(member.Group, groupKeyHash)+1, groupKeyHash)
		}

		registry.nodes.set(mKey, memberRecord{node: member.Node, revision: 1}, memberKeyHash)
		registry.members.set(nKey, member.MemberID, nodeKeyHash)
		if !registry.physical.has(member.Node, nodeIDKeyHash) {
			registry.physical.set(member.Node, PhysicalPeer{
				NodeID: member.Node, Node: member.Node, TrustDomain: registry.trustDomain,
				Incarnation: 1, Revision: 1, State: PeerEnrolled,
			}, nodeIDKeyHash)
		}
		if member.Node == local {
			registry.localMembers.set(member.Group, member.MemberID, groupKeyHash)
		}
	}
	if registry.localMembers.len() != groups.len() {
		return nil, ErrLocalMember
	}
	if registry.physical.len() > peerLimit(limits) {
		return nil, fmt.Errorf("%w: peers exceed %d", ErrRegistryBound, peerLimit(limits))
	}
	for i := range groups.entries {
		if groupVoters.getOrZero(groups.entries[i].key, groupKeyHash) == 0 {
			return nil, fmt.Errorf("%w: group has no voter", ErrInvalidRole)
		}
	}
	registry.peerDigest = physicalPeerDigest(registry.physical)
	slices.SortFunc(detached, compareMembers)
	for first := 0; first < len(detached); {
		last := first + 1
		for last < len(detached) && detached[last].Group == detached[first].Group {
			last++
		}
		group := detached[first].Group
		registry.digests.set(group, rosterDigest(detached[first:last]), groupKeyHash)
		roles := make(memberRoleList, 0, last-first)
		for _, member := range detached[first:last] {
			if member.Role != MemberEnrolled {
				roles = roles.set(member.MemberID, member.Role)
			}
		}
		slot := &authoritySlot{}
		slot.view.Store(&authorityView{version: detached[first].ReplicaSetVersion, roles: roles})
		registry.authorities.set(group, slot, groupKeyHash)
		first = last
	}
	registry.publishDynamic(registry.dynamic.Load())
	return registry, nil
}

// NewStaticRegistryWithPhysicalPeers restores a static roster together with
// the certified physical directory cut that was persisted by the control
// authority. The ordinary constructor intentionally uses only a bootstrap
// principal (incarnation/revision 1 and no endpoint); this form is required
// when a restart must preserve real node incarnations or discovered addresses.
// The supplied slice is trusted recovery state and must cover every member
// node, while it may also contain bounded future physical peers.
func NewStaticRegistryWithPhysicalPeers(
	local NodeID,
	members []Member,
	peers []PhysicalPeer,
	limits Limits,
) (*StaticRegistry, error) {
	return NewStaticRegistryWithDirectory(local, members, peers, 1, limits)
}

// NewStaticRegistryWithDirectory is the revision-fenced form of
// NewStaticRegistryWithPhysicalPeers. DirectoryRevision is the committed
// control-directory cut used by subsequent EnrollmentIntent/retirement proofs.
func NewStaticRegistryWithDirectory(
	local NodeID,
	members []Member,
	peers []PhysicalPeer,
	directoryRevision uint64,
	limits Limits,
) (*StaticRegistry, error) {
	if directoryRevision == 0 {
		return nil, ErrPeerConflict
	}
	registry, err := NewStaticRegistry(local, members, limits)
	if err != nil {
		return nil, err
	}
	if len(peers) == 0 || len(peers) > peerLimit(limits) ||
		len(peers) > AbsoluteMaxPeerDirectoryEntries {
		return nil, fmt.Errorf("%w: physical directory has %d entries", ErrRegistryBound, len(peers))
	}
	var memberNodes flatTable[NodeID, struct{}]
	memberNodes.initCap(len(members))
	for _, member := range members {
		memberNodes.set(member.Node, struct{}{}, nodeIDKeyHash)
	}
	var physical flatTable[NodeID, PhysicalPeer]
	physical.initCap(len(peers))
	for index, supplied := range peers {
		peer, normalizeErr := supplied.normalized(registry.trustDomain)
		if normalizeErr != nil {
			return nil, fmt.Errorf("physical peer %d: %w", index, normalizeErr)
		}
		if peer.State == PeerRetiring {
			return nil, fmt.Errorf("physical peer %d: %w", index, ErrPeerConflict)
		}
		if peer.State == PeerRetired {
			if memberNodes.has(peer.NodeID, nodeIDKeyHash) {
				return nil, fmt.Errorf("physical peer %d: %w", index, ErrPeerConflict)
			}
		}
		if peer.NodeID == local && peer.State != PeerEnrolled {
			return nil, ErrInvalidNode
		}
		if peer.ServiceKeyDigest == ([sha256.Size]byte{}) {
			return nil, fmt.Errorf("physical peer %d: %w: missing service key digest", index, ErrPeerUnauthorized)
		}
		if physical.has(peer.NodeID, nodeIDKeyHash) {
			return nil, ErrPeerConflict
		}
		physical.set(peer.NodeID, peer, nodeIDKeyHash)
	}
	for _, member := range members {
		peer, ok := physical.get(member.Node, nodeIDKeyHash)
		if !ok || peer.State != PeerEnrolled {
			return nil, fmt.Errorf("member node %x: %w", member.Node, ErrNodeNotFound)
		}
	}
	if localPeer, ok := physical.get(local, nodeIDKeyHash); !ok || localPeer.State != PeerEnrolled {
		return nil, ErrInvalidNode
	}
	registry.physical = physical
	registry.peerDigest = physicalPeerDigest(physical)
	registry.directoryRevision = directoryRevision
	registry.publishDynamic(&dynamicEnrollment{
		physical:          physical.clone(),
		peerDigest:        registry.peerDigest,
		directoryRevision: directoryRevision,
	})
	return registry, nil
}

// NewNodeRegistryWithDirectory installs initial groups into the same mutable
// inventory used for later adoption. Retiring an initial replica can therefore
// withdraw its exact mapping before the node receives a new member of that
// group. Validation and all subsequent publications use the ordinary registry
// rules; there is no immutable bootstrap roster to resurrect.
func NewNodeRegistryWithDirectory(local NodeID, members []Member, peers []PhysicalPeer,
	directoryRevision uint64, limits Limits,
) (*StaticRegistry, error) {
	registry, err := NewStaticRegistryWithDirectory(local, members, peers, directoryRevision, limits)
	if err != nil {
		return nil, err
	}
	current := registry.dynamic.Load().clone()
	current.nodes, current.members = registry.nodes, registry.members
	current.localMembers, current.digests, current.authorities = registry.localMembers, registry.digests, registry.authorities
	current.memberCount = registry.nodes.len()
	registry.nodes = flatTable[memberKey, memberRecord]{}
	registry.members = flatTable[nodeKey, uint64]{}
	registry.physical = flatTable[NodeID, PhysicalPeer]{}
	registry.localMembers = flatTable[raftmember.GroupKey, uint64]{}
	registry.digests = flatTable[raftmember.GroupKey, [sha256.Size]byte]{}
	registry.authorities = flatTable[raftmember.GroupKey, *authoritySlot]{}
	registry.publishDynamic(current)
	return registry, nil
}

// NewEmptyRegistry creates a node-scoped registry before any Raft group is
// known.  The trust domain is explicit because there is no roster from which
// to infer it.  The local physical identity is trusted as the process owner;
// every remote identity still requires an EnrollmentVerifier proof.
func NewEmptyRegistry(local NodeID, domain TrustDomain, limits Limits) (*StaticRegistry, error) {
	return newEmptyRegistry(local, domain, PhysicalPeer{
		NodeID: local, Node: local, TrustDomain: domain,
		Incarnation: 1, Revision: 1, State: PeerEnrolled,
	}, limits, false)
}

// NewEmptyRegistryWithLocalPeer restores an empty node from the committed
// physical directory when the local incarnation or leaf key is not the
// process-default placeholder. The supplied local record is the certified
// authority cut; it cannot be used to add any remote peer or Raft member.
func NewEmptyRegistryWithLocalPeer(local PhysicalPeer, limits Limits) (*StaticRegistry, error) {
	if local.ServiceKeyDigest == ([sha256.Size]byte{}) {
		return nil, ErrPeerUnauthorized
	}
	node := local.NodeID
	if node == (NodeID{}) {
		node = local.Node
	}
	return newEmptyRegistry(node, local.TrustDomain, local, limits, true)
}

func newEmptyRegistry(
	local NodeID,
	domain TrustDomain,
	localPeer PhysicalPeer,
	limits Limits,
	requireLocalKey bool,
) (*StaticRegistry, error) {
	if _, err := validateLimits(limits); err != nil {
		return nil, err
	}
	if local == (NodeID{}) {
		return nil, ErrInvalidNode
	}
	if domain.ClusterID == ([16]byte{}) || domain.ClusterIncarnation == ([16]byte{}) {
		return nil, ErrInvalidGroup
	}
	normalizedLocal, err := localPeer.normalized(domain)
	if err != nil || normalizedLocal.NodeID != local || normalizedLocal.State != PeerEnrolled {
		return nil, ErrPeerConflict
	}
	if requireLocalKey && normalizedLocal.ServiceKeyDigest == ([sha256.Size]byte{}) {
		return nil, ErrPeerUnauthorized
	}
	registry := &StaticRegistry{
		local: local, trustDomain: domain, limits: limits,
		directoryRevision: 1,
	}
	registry.physical.set(local, normalizedLocal, nodeIDKeyHash)
	registry.peerDigest = physicalPeerDigest(registry.physical)
	registry.publishDynamic(&dynamicEnrollment{directoryRevision: registry.directoryRevision})
	return registry, nil
}

func validTrustDomain(domain TrustDomain) bool {
	return domain.ClusterID != ([16]byte{}) && domain.ClusterIncarnation != ([16]byte{})
}
