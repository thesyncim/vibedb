package raftmember

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

var (
	// ErrAuthorityElectionBlocked is returned while an enabled voter promise
	// or restart quarantine prevents an election edge. Callers should keep the
	// ordinary Raft tick/read path alive and retry after the local promise ends.
	ErrAuthorityElectionBlocked = errors.New("raftmember: read authority blocks election")
	// ErrAuthorityRoundActive prevents two holder rounds from overlapping. The
	// existing round remains the only source of serving authority until it is
	// invalidated or expires.
	ErrAuthorityRoundActive = errors.New("raftmember: read authority round is active")
	// ErrAuthorityReconfiguration keeps a live promise from being discarded by
	// an in-process policy change. A deployment must drain the old policy and
	// explicitly re-enable a complete voter set.
	ErrAuthorityReconfiguration = errors.New("raftmember: read authority reconfiguration refused")
	// ErrAuthorityLeaderIncarnationUnavailable refuses a follower grant until
	// the topology/transport owner supplies an independently authenticated
	// current incarnation for the remote leader.
	ErrAuthorityLeaderIncarnationUnavailable = errors.New("raftmember: leader incarnation is unavailable")
	// ErrAuthorityConfigurationMismatch keeps a policy tied to the exact
	// published stable voter set. A stale/shrunk policy can never form a
	// self-only quorum after membership changes.
	ErrAuthorityConfigurationMismatch = errors.New("raftmember: authority voter set differs from applied configuration")
	// ErrAuthorityTransferPending reports that an explicit leader-transfer
	// preparation currently owns the local authority optimization. ReadIndex
	// remains available while the finite transfer guard drains readiness and
	// election promises.
	ErrAuthorityTransferPending = errors.New("raftmember: leader transfer is pending")
)

// ReadAuthorityOptions is the explicit per-member feature contract. An
// enabled policy must be installed on every voter with the same version,
// digest inputs, and capabilities; Runtime never auto-enables it from the
// host platform. ConfigureReadAuthority enters restart quarantine before the
// member can participate in the protocol.
type ReadAuthorityOptions struct {
	Policy raftauthority.ReadAuthorityPolicy
	Clock  *raftauthority.CheckedClock
	// LeaderIncarnation resolves the current boot incarnation of a remote
	// leader from an authenticated topology/source record. Runtime never uses
	// the request's claim or the local voter's counter as this value.
	LeaderIncarnation func(memberID uint64) (uint64, bool, error)
}

type cachedConfStateDigest struct {
	conf    *pb.ConfState
	version uint64
	digest  [32]byte
}

type runtimeAuthority struct {
	policy  raftauthority.ReadAuthorityPolicy
	clock   *raftauthority.CheckedClock
	promise *raftauthority.PromiseBook
	// round is the currently serving or initial acquisition round. renewal is
	// one newer bounded acquisition; keeping both lets existing reads finish
	// under the old token while the next quorum is collected.
	round   *raftauthority.AuthorityRound
	renewal *raftauthority.AuthorityRound
	storage [2]*raftauthority.AuthorityRound
	nonce   uint64
	// disabled retains the promise book and election gate while a local
	// downgrade drains. Clearing a live promise here would let an election
	// overlap a grant made under the previous feature policy.
	disabled bool
	// installedVoters is the stable published roster present when this
	// authority state was installed or last re-enabled. A later committed
	// roster change disables optimized reads. Restore onto an already
	// changed roster snapshots that later cut so fail-closed mismatch is
	// preserved instead of looking like a disabled policy.
	installedVoters   []uint64
	leaderIncarnation func(uint64) (uint64, bool, error)
	outbound          []OutboundMessage
	queue             []OutboundMessage
	// confDigest caches the deterministic SHA-256 of the immutable published
	// ConfState so high-frequency read-authority checks avoid re-marshaling and
	// re-hashing the same membership configuration on every read.
	confDigest atomic.Pointer[cachedConfStateDigest]
	// These counters are read by diagnostics outside the serialized owner. The
	// protocol state itself remains single-owner; only the detached counters are
	// atomic.
	roundsStarted   atomic.Uint64
	requestsCreated atomic.Uint64
	grantsAccepted  atomic.Uint64
	gate            ReadAuthorityGateMetrics
}

func authorityGroupKey(group GroupKey) raftauthority.GroupIdentity {
	return raftauthority.GroupIdentity{
		ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
		TopologyRecoveryEpoch: group.TopologyRecoveryEpoch,
		ShardIncarnation:      group.ShardIncarnation, GroupID: group.GroupID,
	}
}

// ConfigureReadAuthority explicitly installs or disables this member's
// authority state. Enabled installation is fail-closed on unsupported clocks,
// incomplete voter capability policy, unstable persisted configuration, or a
// live prior authority. The caller must persist the feature marker that makes
// this configuration operational across restart; this method conservatively
// applies the required local quarantine on every enabled installation.
func (runtime *Runtime) ConfigureReadAuthority(options ReadAuthorityOptions) error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if !options.Policy.Enabled {
		if runtime.authority == nil {
			return nil
		}
		runtime.authority.disabled = true
		return nil
	}
	if options.Clock == nil {
		return raftauthority.ErrClockUnavailable
	}
	if err := options.Policy.Validate(); err != nil {
		return err
	}
	conf := runtime.node.Published().ConfState
	if conf == nil || jointAuthorityConfig(conf) || !slices.Equal(conf.Voters, options.Policy.Voters) {
		return ErrAuthorityConfigurationMismatch
	}
	if runtime.authority != nil {
		if runtime.authority.policy.PolicyVersion != options.Policy.PolicyVersion ||
			runtime.authority.policy.PolicyDigest() != options.Policy.PolicyDigest() {
			return ErrAuthorityReconfiguration
		}
		if runtime.authority.clock != options.Clock {
			return ErrAuthorityReconfiguration
		}
		runtime.authority.disabled = false
		runtime.authority.installedVoters = clonePublishedVoters(runtime)
		return nil
	}
	return runtime.installReadAuthority(options, false)
}

// RestoreReadAuthority reinstalls an already qualified authority policy during
// startup when the durable publication has moved to a different, stable voter
// set. Fresh ConfigureReadAuthority remains exact-roster-only; this narrow
// restore path preserves the original PromiseBook and quarantine while making
// the changed configuration fail closed for every authority round. Ordinary
// Raft input remains available after quarantine expires.
//
// The caller must have authenticated and resynced the exact pre-existing
// durable policy marker before calling RestoreReadAuthority. Runtime therefore
// does not inspect marker files here and never treats a newly-created marker as
// permission to restore an authority policy.
func (runtime *Runtime) RestoreReadAuthority(options ReadAuthorityOptions) error {
	if err := runtime.checkUsable(); err != nil {
		return err
	}
	if !options.Policy.Enabled {
		return ErrAuthorityConfigurationMismatch
	}
	if options.Clock == nil {
		return raftauthority.ErrClockUnavailable
	}
	if err := options.Policy.Validate(); err != nil {
		return err
	}
	if runtime.authority != nil {
		return ErrAuthorityReconfiguration
	}
	publication := runtime.node.Published()
	confState := publication.ConfState
	if !stableAuthorityRoster(publication.ReplicaSetVersion, confState) {
		return ErrAuthorityConfigurationMismatch
	}
	// A restore is meaningful only for a changed stable membership cut. Keep
	// the fresh exact-roster path and its stricter deployment contract intact.
	if slices.Equal(confState.GetVoters(), options.Policy.Voters) ||
		!slices.Contains(options.Policy.Voters, runtime.identity.MemberID) {
		return ErrAuthorityConfigurationMismatch
	}
	return runtime.installReadAuthority(options, true)
}

func (runtime *Runtime) installReadAuthority(options ReadAuthorityOptions, pristine bool) error {
	var gateErr error
	if pristine {
		gateErr = runtime.node.CheckElectionGatePristineActivation()
	} else {
		gateErr = runtime.node.CheckElectionGateActivation()
	}
	if gateErr != nil {
		return gateErr
	}
	book, err := raftauthority.NewPromiseBook(
		options.Clock, authorityGroupKey(runtime.identity.Group), runtime.identity.MemberID,
		options.Policy,
	)
	if err != nil {
		return err
	}
	if err := book.EnterRestartQuarantine(); err != nil {
		return err
	}
	state := &runtimeAuthority{
		policy: cloneAuthorityPolicy(options.Policy), clock: options.Clock, promise: book,
		leaderIncarnation: options.LeaderIncarnation,
		queue:             make([]OutboundMessage, 0, len(options.Policy.Voters)),
		installedVoters:   clonePublishedVoters(runtime),
	}
	runtime.authority = state
	return nil
}

// ReadAuthorityEnabled reports whether this Runtime currently accepts
// authority requests. It is a diagnostic owner-lane query; a true result does
// not itself authorize a read.
func (runtime *Runtime) ReadAuthorityEnabled() bool {
	return runtime != nil && runtime.authority != nil && !runtime.authority.disabled
}

func (state *runtimeAuthority) recordClockBlocked(input raftmodel.ElectionInput, reason int) {
	clock := state.clock.Evidence()
	state.recordGateBlocked(input, reason, clock.Sample, clock.Initialized && !clock.Faulted)
}

func (runtime *Runtime) authorityElectionGate(input raftmodel.ElectionInput) error {
	state := runtime.authority
	if state == nil || state.promise == nil {
		return nil
	}
	quarantined, err := state.promise.ElectionQuarantined()
	if err != nil {
		if authorityGateErrorIsClockFault(err) {
			state.recordGateBlocked(input, ReadAuthorityGateClockFault, 0, false)
		} else {
			state.recordClockBlocked(input, ReadAuthorityGateQuarantine)
		}
		return err
	}
	if quarantined {
		state.recordClockBlocked(input, ReadAuthorityGateQuarantine)
		return ErrAuthorityElectionBlocked
	}
	state.observeQuarantineExpired()
	until, held, err := state.promise.PromiseUntil()
	if err != nil {
		state.recordGateBlocked(input, ReadAuthorityGateClockFault, 0, false)
		return err
	}
	if !held {
		state.recordGateAllowed(input, false)
		return nil
	}
	now, err := state.clock.Now()
	if err != nil {
		state.recordGateBlocked(input, ReadAuthorityGateClockFault, 0, false)
		return err
	}
	if now >= until {
		state.recordGateAllowed(input, false)
		return nil
	}
	// A current leader must continue logical ticks to send ordinary
	// heartbeats and renew the authority. Ticks on followers remain election
	// edges and are refused for the duration of the voter promise.
	if input == raftmodel.ElectionTickInput && runtime.node.Status().RaftState == raft.StateLeader {
		state.recordGateAllowed(input, true)
		return nil
	}
	state.recordGateBlocked(input, ReadAuthorityGateLivePromise, now, true)
	return ErrAuthorityElectionBlocked
}

func (runtime *Runtime) confStateDigest(publication raftmodel.Publication) ([32]byte, error) {
	if state := runtime.authority; state != nil {
		if cached := state.confDigest.Load(); cached != nil &&
			cached.conf == publication.ConfState && cached.version == publication.ReplicaSetVersion {
			return cached.digest, nil
		}
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(publication.ConfState)
	if err != nil {
		return [32]byte{}, fmt.Errorf("raftmember: encode authority ConfState: %w", err)
	}
	digest := sha256.Sum256(encoded)
	if state := runtime.authority; state != nil {
		state.confDigest.Store(&cachedConfStateDigest{
			conf:    publication.ConfState,
			version: publication.ReplicaSetVersion,
			digest:  digest,
		})
	}
	return digest, nil
}

// readAuthorityObservation preserves partial evidence for diagnostics when
// configuration or leader resolution fails. Protocol callers reject it on
// any error. Shared readers must use the read-only Node queries.
func (runtime *Runtime) readAuthorityObservation(readOnly bool) (raftauthority.AuthorityObservation, error) {
	if err := runtime.checkUsable(); err != nil {
		return raftauthority.AuthorityObservation{}, err
	}
	status := runtime.node.Status()
	publication := runtime.node.Published()
	var currentTermCommitted bool
	var pendingConfig bool
	if readOnly {
		currentTermCommitted = runtime.node.CurrentTermCommittedReadOnly()
		pendingConfig = runtime.node.PendingConfigurationReadOnly()
	} else {
		currentTermCommitted = runtime.node.CurrentTermCommitted()
		pendingConfig = runtime.node.PendingConfiguration()
	}
	observation := raftauthority.AuthorityObservation{
		Group: authorityGroupKey(runtime.identity.Group), Term: status.GetTerm(),
		Leader: status.Lead, CurrentTermCommitted: currentTermCommitted,
	}
	if publication.ConfState == nil {
		return observation, errors.New("raftmember: authority observation has nil ConfState")
	}
	digest, err := runtime.confStateDigest(publication)
	if err != nil {
		return observation, err
	}
	config := raftauthority.ConfigIdentity{
		AppliedVersion: publication.ReplicaSetVersion,
		Digest:         digest,
		Joint:          jointAuthorityConfig(publication.ConfState),
		Pending:        pendingConfig,
	}
	observation.Config = config
	observation.Stable = !config.Joint && !config.Pending
	if runtime.authority != nil && (config.Joint || !slices.Equal(publication.ConfState.Voters, runtime.authority.policy.Voters)) {
		return observation, ErrAuthorityConfigurationMismatch
	}
	if status.Lead == runtime.identity.MemberID {
		observation.LeaderIncarnation = runtime.identity.NodeIncarnation
	} else if runtime.authority != nil && runtime.authority.leaderIncarnation != nil && status.Lead != 0 {
		var found bool
		observation.LeaderIncarnation, found, err = runtime.authority.leaderIncarnation(status.Lead)
		if err != nil {
			return observation, err
		}
		if !found || observation.LeaderIncarnation == 0 {
			return observation, ErrAuthorityLeaderIncarnationUnavailable
		}
	} else if runtime.authority != nil && !runtime.authority.disabled && status.Lead != 0 {
		return observation, ErrAuthorityLeaderIncarnationUnavailable
	}
	return observation, nil
}

// ReadAuthorityObservation returns a fresh serialized observation for holder
// admission, grant validation, and final token revalidation. Config digest is
// deterministic over the published ConfState and the pending/applied flags
// are deliberately conservative.
func (runtime *Runtime) ReadAuthorityObservation() (raftauthority.AuthorityObservation, error) {
	observation, err := runtime.readAuthorityObservation(false)
	if err != nil {
		return raftauthority.AuthorityObservation{}, err
	}
	return observation, nil
}

func jointAuthorityConfig(conf *pb.ConfState) bool {
	return len(conf.VotersOutgoing) != 0 || len(conf.LearnersNext) != 0 || conf.GetAutoLeave()
}

func stableAuthorityRoster(version uint64, conf *pb.ConfState) bool {
	return version != 0 && conf != nil && len(conf.Voters) != 0 && !jointAuthorityConfig(conf)
}

func cloneAuthorityPolicy(policy raftauthority.ReadAuthorityPolicy) raftauthority.ReadAuthorityPolicy {
	policy.Voters = append([]uint64(nil), policy.Voters...)
	policy.Capabilities = append([]raftauthority.VoterCapability(nil), policy.Capabilities...)
	return policy
}

func clonePublishedVoters(runtime *Runtime) []uint64 {
	if runtime == nil || runtime.node == nil {
		return nil
	}
	publication := runtime.node.Published()
	if publication.ConfState == nil {
		return nil
	}
	return append([]uint64(nil), publication.ConfState.GetVoters()...)
}

func (runtime *Runtime) refreshAuthority() {
	runtime.refreshLeaderTransfer()
	state := runtime.authority
	if state == nil {
		return
	}
	// A later committed stable membership change invalidates the policy that
	// was installed for an earlier published roster. Restore snapshots the
	// already-changed cut at install time, so this only fires when the
	// published voters move again after that install. Keep the PromiseBook so
	// a previously issued grant remains an election fence, but close optimized
	// reads and discard rounds/outbound requests tied to the old cut.
	if runtime.disableStaleAuthorityOnCommittedRosterChange(state) {
		return
	}
	if state.round == nil && state.renewal == nil {
		return
	}
	observation, err := runtime.ReadAuthorityObservation()
	valid := func(round *raftauthority.AuthorityRound) bool {
		if round == nil {
			return true
		}
		request := round.Request()
		return err == nil && observation.Group == request.Group &&
			observation.Term == request.Term && observation.Leader == request.Holder &&
			observation.LeaderIncarnation == request.HolderIncarnation &&
			observation.Config == request.Config && observation.CurrentTermCommitted &&
			observation.Stable
	}
	if !valid(state.round) || !valid(state.renewal) {
		state.invalidateRounds()
	}
}

// Transient observation failures keep the invalidated rounds for diagnostics.
// A topology change also drops both references. Neither revokes voter promises.
func (state *runtimeAuthority) invalidateRounds() {
	state.round.Invalidate()
	state.renewal.Invalidate()
	state.clearOutbound()
}

func (runtime *Runtime) disableStaleAuthorityOnCommittedRosterChange(state *runtimeAuthority) bool {
	if runtime == nil || runtime.node == nil || state == nil {
		return false
	}
	publication := runtime.node.Published()
	confState := publication.ConfState
	// Published is the applied control cut. Only a complete, stable voter set
	// is allowed to retire an authority policy; transient joint/pending cuts
	// remain on the existing invalidation path until their committed result is
	// published.
	if !stableAuthorityRoster(publication.ReplicaSetVersion, confState) {
		return false
	}
	if slices.Equal(confState.GetVoters(), state.installedVoters) {
		return false
	}
	state.disabled = true
	state.invalidateRounds()
	state.round, state.renewal = nil, nil
	return true
}

func (runtime *Runtime) transferPending() bool {
	if runtime == nil {
		return false
	}
	runtime.refreshLeaderTransfer()
	return runtime.leaderTransfer != nil
}

// invalidateAuthority is called before topology-changing operations and after
// every ordinary protocol edge that can change term, leader, or publication.
func (runtime *Runtime) invalidateAuthority() {
	if runtime != nil && runtime.authority != nil {
		state := runtime.authority
		state.invalidateRounds()
		state.round, state.renewal = nil, nil
	}
}
