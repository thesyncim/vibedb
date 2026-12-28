package rafttransport

import (
	"runtime"

	"github.com/thesyncim/vibedb/internal/membershipgrant"
	"github.com/thesyncim/vibedb/internal/raftmember"
	pb "go.etcd.io/raft/v3/raftpb"
)

func (registry *StaticRegistry) staticAuthority(group raftmember.GroupKey) *authoritySlot {
	if registry == nil {
		return nil
	}
	return registry.authorities.getOrZero(group, groupKeyHash)
}

func (registry *StaticRegistry) dynamicAuthority(group raftmember.GroupKey) *authoritySlot {
	if registry == nil {
		return nil
	}
	view := registry.dynamic.Load()
	if view == nil {
		return nil
	}
	return view.authorities.getOrZero(group, groupKeyHash)
}

func (registry *StaticRegistry) authoritySlot(group raftmember.GroupKey) *authoritySlot {
	if registry == nil {
		return nil
	}
	if snap := registry.readSnap.Load(); snap != nil {
		if g, ok := snap.lookupGroup(group); ok {
			return g.authority
		}
		return nil
	}
	if slot := registry.staticAuthority(group); slot != nil {
		return slot
	}
	return registry.dynamicAuthority(group)
}

// InstallTransitionGrant installs an exact catalog-replicated grant at a legal
// committed lifecycle cut. Both identities must already be enrolled. Exact
// reinstall is idempotent; a different live grant always conflicts.
func (registry *StaticRegistry) InstallTransitionGrant(grant membershipgrant.Grant) error {
	return registry.InstallTransitionGrantWithCommit(grant, nil)
}

// InstallTransitionGrantWithCommit validates authority before committing its
// durable restart evidence, then publishes the grant to transport readers. A
// failed commit leaves runtime authority unchanged. The callback must not call
// the registry; exact retries invoke it again to settle unknown durable writes.
func (registry *StaticRegistry) InstallTransitionGrantWithCommit(grant membershipgrant.Grant, commit func() error) error {
	return registry.installTransitionGrant(grant, membershipgrant.Grant{}, commit)
}

// ReplaceTransitionGrantWithCommit advances from one completed lifecycle to
// the exact current RF3 roster. An intermediate or merely higher-generation
// grant cannot replace live authority. Persistence and publication share the
// same serialization boundary as membership changes.
func (registry *StaticRegistry) ReplaceTransitionGrantWithCommit(expected, grant membershipgrant.Grant, commit func() error) error {
	if !expected.Valid() || !grant.Valid() || expected.Group != grant.Group ||
		expected == grant || grant.CatalogGeneration <= expected.CatalogGeneration ||
		grant.InitialReplicaSetVersion <= expected.InitialReplicaSetVersion {
		return ErrReplicaSet
	}
	return registry.installTransitionGrant(grant, expected, commit)
}

func (registry *StaticRegistry) installTransitionGrant(grant, expected membershipgrant.Grant, commit func() error) error {
	if registry == nil || !grant.Valid() {
		return ErrInvalidMember
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	slot := registry.authoritySlot(grant.Group)
	if slot == nil {
		return ErrGroupNotFound
	}
	sourceNode, err := registry.Node(grant.Group, grant.SourceMember)
	if err != nil {
		return err
	}
	if !registry.IsPeerEnrolled(sourceNode) {
		return ErrPeerRetired
	}
	targetNode, err := registry.Node(grant.Group, grant.TargetMember)
	if err != nil {
		return err
	}
	if !registry.IsPeerEnrolled(targetNode) {
		return ErrPeerRetired
	}
	if [16]byte(targetNode) != grant.TargetNode {
		return ErrReplicaSet
	}
	var initial [3]membershipgrant.RosterMember
	for index, memberID := range grant.InitialVoters {
		node, err := registry.Node(grant.Group, memberID)
		if err != nil {
			return err
		}
		if !registry.IsPeerEnrolled(node) {
			return ErrPeerRetired
		}
		initial[index] = membershipgrant.RosterMember{Member: memberID, Node: [16]byte(node)}
	}
	if membershipgrant.CertifiedRosterDigest(
		grant.Group, grant.InitialReplicaSetVersion, initial,
	) != grant.InitialRosterDigest {
		return ErrReplicaSet
	}
	for {
		current := slot.view.Load()
		if current.grant == grant {
			if commit != nil {
				return commit()
			}
			return nil
		}
		if current.promotion != nil {
			return ErrReplicaSet
		}
		if expected != (membershipgrant.Grant{}) {
			if current.grant != expected &&
				!(current.grant == (membershipgrant.Grant{}) && current.revokedGrant == expected) ||
				current.version <= expected.InitialReplicaSetVersion || !exactCompletedGrantCut(current.roles, expected) ||
				grant.InitialReplicaSetVersion != current.version || !exactInitialGrantCut(current.roles, grant) {
				return ErrReplicaSet
			}
		} else if current.grant != (membershipgrant.Grant{}) || !current.grantFitsCommittedCut(grant) {
			return ErrReplicaSet
		}
		if commit != nil {
			if err := commit(); err != nil {
				return err
			}
		}
		next := *current
		next.grant = grant
		next.revokedGrant = membershipgrant.Grant{}
		if slot.view.CompareAndSwap(current, &next) {
			return nil
		}
	}
}

func (current *authorityView) grantFitsCommittedCut(grant membershipgrant.Grant) bool {
	if current == nil || current.version < grant.InitialReplicaSetVersion {
		return false
	}
	if current.version == grant.InitialReplicaSetVersion {
		return exactInitialGrantCut(current.roles, grant)
	}
	return exactLearnerGrantCut(current.roles, grant) ||
		exactPromotedGrantCut(current.roles, grant) ||
		exactCompletedGrantCut(current.roles, grant)
}

func exactInitialGrantCut(roles memberRoleList, grant membershipgrant.Grant) bool {
	if len(roles) != len(grant.InitialVoters) || roles.roleOf(grant.TargetMember) != MemberEnrolled {
		return false
	}
	for _, voter := range grant.InitialVoters {
		if roles.roleOf(voter) != MemberVoter {
			return false
		}
	}
	return true
}

func exactLearnerGrantCut(roles memberRoleList, grant membershipgrant.Grant) bool {
	return exactProgressedGrantCut(roles, grant, MemberLearner)
}

func exactPromotedGrantCut(roles memberRoleList, grant membershipgrant.Grant) bool {
	return exactProgressedGrantCut(roles, grant, MemberVoter)
}

func exactProgressedGrantCut(
	roles memberRoleList,
	grant membershipgrant.Grant,
	targetRole MemberRole,
) bool {
	if len(roles) != len(grant.InitialVoters)+1 || roles.roleOf(grant.TargetMember) != targetRole {
		return false
	}
	for _, voter := range grant.InitialVoters {
		if roles.roleOf(voter) != MemberVoter {
			return false
		}
	}
	return true
}

func exactCompletedGrantCut(roles memberRoleList, grant membershipgrant.Grant) bool {
	if len(roles) != len(grant.InitialVoters) || roles.roleOf(grant.SourceMember) != MemberEnrolled ||
		roles.roleOf(grant.TargetMember) != MemberVoter {
		return false
	}
	for _, voter := range grant.InitialVoters {
		if voter != grant.SourceMember && roles.roleOf(voter) != MemberVoter {
			return false
		}
	}
	return true
}

// CurrentTransitionGrant returns one allocation-free detached grant snapshot.
func (registry *StaticRegistry) CurrentTransitionGrant(
	group raftmember.GroupKey,
) (membershipgrant.Grant, bool, error) {
	if registry == nil || group == (raftmember.GroupKey{}) {
		return membershipgrant.Grant{}, false, ErrInvalidGroup
	}
	slot := registry.authoritySlot(group)
	if slot == nil {
		return membershipgrant.Grant{}, false, ErrGroupNotFound
	}
	grant := slot.view.Load().grant
	return grant, grant != (membershipgrant.Grant{}), nil
}

// RevokeTransitionGrant clears only the exact untouched or completed
// transition. Intermediate learner/RF4 cuts remain non-revocable so recovery
// cannot strand a partially changed Raft configuration without its authority.
func (registry *StaticRegistry) RevokeTransitionGrant(expected membershipgrant.Grant) error {
	if registry == nil || !expected.Valid() {
		return ErrInvalidMember
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	slot := registry.authoritySlot(expected.Group)
	if slot == nil {
		return ErrGroupNotFound
	}
	for {
		current := slot.view.Load()
		untouched := current.version == expected.InitialReplicaSetVersion &&
			current.grantFitsCommittedCut(expected)
		completed := current.version > expected.InitialReplicaSetVersion &&
			exactCompletedGrantCut(current.roles, expected)
		if (!untouched && !completed) || current.promotion != nil {
			return ErrReplicaSet
		}
		if current.grant == (membershipgrant.Grant{}) {
			if current.revokedGrant == expected {
				return nil
			}
			return ErrReplicaSet
		}
		if current.grant != expected {
			return ErrReplicaSet
		}
		next := *current
		next.grant = membershipgrant.Grant{}
		next.revokedGrant = expected
		if slot.view.CompareAndSwap(current, &next) {
			return nil
		}
	}
}

func (registry *StaticRegistry) PublishCommittedAuthority(
	group raftmember.GroupKey, version uint64, conf *pb.ConfState,
) error {
	return registry.publishCommittedAuthority(group, version, conf, nil)
}

// PublishCommittedAuthorityWithReplay publishes one durable membership cut and
// its exact retained-log evidence. No previous or prospective role is retained.
func (registry *StaticRegistry) PublishCommittedAuthorityWithReplay(
	group raftmember.GroupKey, version uint64, conf *pb.ConfState,
	replay raftmember.CommittedConfigurationReplay,
) error {
	if replay == nil {
		return ErrReplicaSet
	}
	return registry.publishCommittedAuthority(group, version, conf, replay)
}

func (registry *StaticRegistry) publishCommittedAuthority(
	group raftmember.GroupKey, version uint64, conf *pb.ConfState,
	replay raftmember.CommittedConfigurationReplay,
) error {
	if registry == nil || version == 0 || conf == nil {
		return ErrReplicaSet
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	slot := registry.authoritySlot(group)
	if slot == nil {
		return ErrGroupNotFound
	}
	current := slot.view.Load()
	if version == current.version {
		if !confMatchesRoles(conf, current.roles) {
			return ErrReplicaSet
		}
		if replay != nil && !sameConfigurationReplay(current.replay, replay) {
			next := *current
			next.replay = replay
			slot.view.Store(&next)
		}
		return nil
	}
	roles, err := registry.rolesFromConf(group, conf)
	if err != nil {
		return err
	}
	if version < current.version || !current.validAdjacentRoles(roles) {
		return ErrReplicaSet
	}
	if replay == nil {
		replay = current.replay
	}
	slot.view.Store(&authorityView{version: version, roles: roles, grant: current.grant,
		revokedGrant: current.revokedGrant, replay: replay})
	return nil
}

// Runtime capabilities are stable pointers. Keep their steady-state owner
// publication allocation-free, while accepting other implementations without
// ever comparing an interface whose dynamic value is not comparable.
func sameConfigurationReplay(left, right raftmember.CommittedConfigurationReplay) (same bool) {
	if right == nil {
		return true
	}
	defer func() {
		if rec := recover(); rec != nil {
			if _, ok := rec.(runtime.Error); ok {
				same = false
				return
			}
			panic(rec)
		}
	}()
	return left == right
}

func confMatchesRoles(conf *pb.ConfState, roles memberRoleList) bool {
	if conf == nil || len(conf.GetVotersOutgoing()) != 0 ||
		len(conf.GetLearnersNext()) != 0 || conf.GetAutoLeave() ||
		len(conf.GetVoters())+len(conf.GetLearners()) != len(roles) {
		return false
	}
	var previous uint64
	for index, member := range conf.GetVoters() {
		if (index != 0 && member <= previous) || roles.roleOf(member) != MemberVoter {
			return false
		}
		previous = member
	}
	previous = 0
	for index, member := range conf.GetLearners() {
		if (index != 0 && member <= previous) || roles.roleOf(member) != MemberLearner {
			return false
		}
		previous = member
	}
	return true
}

// PublishDurablePromotion installs a narrow election witness only after the
// local durable log proves the exact granted target's canonical promotion.
// It does not publish the target as a general voter.
func (registry *StaticRegistry) PublishDurablePromotion(
	group raftmember.GroupKey,
	proof raftmember.DurablePromotionProof,
) error {
	if registry == nil || proof.Version == 0 || proof.TargetMember == 0 {
		return ErrReplicaSet
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	slot := registry.authoritySlot(group)
	if slot == nil {
		return ErrGroupNotFound
	}
	for {
		current := slot.view.Load()
		if current.grant.TargetMember != proof.TargetMember ||
			current.grant.Digest() != proof.AuthorizationDigest ||
			current.roles.roleOf(proof.TargetMember) != MemberLearner ||
			proof.Version <= current.version {
			return ErrReplicaSet
		}
		targetNode, err := registry.Node(group, proof.TargetMember)
		if err != nil || !registry.IsPeerEnrolled(targetNode) {
			return ErrPeerRetired
		}
		if current.promotion != nil {
			if *current.promotion == proof {
				return nil
			}
			return ErrReplicaSet
		}
		detached := proof
		next := *current
		next.promotion = &detached
		if slot.view.CompareAndSwap(current, &next) {
			return nil
		}
	}
}

// ClearDurablePromotion revokes a transient election witness when the exact
// entry is no longer present in the durable unapplied suffix.
func (registry *StaticRegistry) ClearDurablePromotion(group raftmember.GroupKey) error {
	if registry == nil {
		return ErrReplicaSet
	}
	registry.dynamicMu.Lock()
	defer registry.dynamicMu.Unlock()
	slot := registry.authoritySlot(group)
	if slot == nil {
		return ErrGroupNotFound
	}
	for {
		current := slot.view.Load()
		if current.promotion == nil {
			return nil
		}
		next := *current
		next.promotion = nil
		if slot.view.CompareAndSwap(current, &next) {
			return nil
		}
	}
}

func (registry *StaticRegistry) rolesFromConf(
	group raftmember.GroupKey,
	conf *pb.ConfState,
) (memberRoleList, error) {
	if len(conf.GetVotersOutgoing()) != 0 || len(conf.GetLearnersNext()) != 0 || conf.GetAutoLeave() {
		return nil, ErrReplicaSet
	}
	roles := make(memberRoleList, 0, len(conf.GetVoters())+len(conf.GetLearners()))
	for _, member := range conf.GetVoters() {
		node, err := registry.Node(group, member)
		if err != nil {
			return nil, err
		}
		if !registry.IsPeerEnrolled(node) {
			return nil, ErrPeerRetired
		}
		roles = roles.set(member, MemberVoter)
	}
	for _, member := range conf.GetLearners() {
		node, err := registry.Node(group, member)
		if err != nil || roles.roleOf(member) != MemberEnrolled {
			return nil, ErrReplicaSet
		}
		if !registry.IsPeerEnrolled(node) {
			return nil, ErrPeerRetired
		}
		roles = roles.set(member, MemberLearner)
	}
	return roles, nil
}

func (current *authorityView) validAdjacentRoles(next memberRoleList) bool {
	grant := current.grant
	if grant == (membershipgrant.Grant{}) {
		return false
	}
	sourceCurrent, sourceNext := current.roles.roleOf(grant.SourceMember), next.roleOf(grant.SourceMember)
	targetCurrent, targetNext := current.roles.roleOf(grant.TargetMember), next.roleOf(grant.TargetMember)
	if sourceCurrent != MemberVoter {
		return false
	}
	switch {
	case targetCurrent == MemberEnrolled:
		return targetNext == MemberLearner && sourceNext == MemberVoter &&
			onlyRoleChange(current.roles, next, grant.TargetMember)
	case targetCurrent == MemberLearner:
		return targetNext == MemberVoter && sourceNext == MemberVoter &&
			onlyRoleChange(current.roles, next, grant.TargetMember)
	case targetCurrent == MemberVoter:
		return sourceNext == MemberEnrolled &&
			onlyRoleChange(current.roles, next, grant.SourceMember)
	default:
		return false
	}
}

func onlyRoleChange(current, next memberRoleList, member uint64) bool {
	for i := range current {
		id, role := current[i].memberID, current[i].role
		if id != member && next.roleOf(id) != role {
			return false
		}
	}
	for i := range next {
		id, role := next[i].memberID, next[i].role
		if id != member && current.roleOf(id) != role {
			return false
		}
	}
	return true
}
