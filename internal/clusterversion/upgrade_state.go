package clusterversion

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

var (
	// ErrUpgradeConflict is returned when a CAS upgrade state write loses to a
	// concurrent coordinator update.
	ErrUpgradeConflict = errors.New("clusterversion: upgrade state CAS conflict")
	// ErrInvalidTransition is returned when a requested cluster upgrade phase
	// transition is not permitted from the current state.
	ErrInvalidTransition = errors.New("clusterversion: invalid upgrade phase transition")
	// ErrVersionSkip is returned when attempting to skip intermediate versions
	// instead of upgrading step-by-step across adjacent N -> N+1 versions.
	ErrVersionSkip = errors.New("clusterversion: cannot skip intermediate cluster versions")
	// ErrPeerOutOfWindow is returned when a live or joining peer's supported
	// [MinVersion, MaxVersion] window does not contain the cluster ActiveVersion.
	ErrPeerOutOfWindow = errors.New("clusterversion: peer version window excludes active cluster version")
	// ErrTargetNotSupportedByAllNodes is returned when Finalize or Verifying is
	// attempted before every live peer advertises support for TargetVersion.
	ErrTargetNotSupportedByAllNodes = errors.New("clusterversion: not all nodes support target version")
	// ErrQuorumDegraded is returned when quorum cannot be preserved during a
	// rolling node drain or upgrade step.
	ErrQuorumDegraded = errors.New("clusterversion: cluster quorum is degraded")
)

// UpgradePhase describes the lifecycle phase of a cluster rolling upgrade.
type UpgradePhase string

const (
	PhaseIdle      UpgradePhase = "idle"
	PhasePreparing UpgradePhase = "preparing"
	PhaseRolling   UpgradePhase = "rolling"
	PhaseVerifying UpgradePhase = "verifying"
	PhaseFinalized UpgradePhase = "finalized"
	PhaseAborted   UpgradePhase = "aborted"
)

// Valid reports whether p is a known UpgradePhase.
func (p UpgradePhase) Valid() bool {
	switch p {
	case PhaseIdle, PhasePreparing, PhaseRolling, PhaseVerifying, PhaseFinalized, PhaseAborted:
		return true
	default:
		return false
	}
}

// Active reports whether an upgrade workflow is currently in progress.
func (p UpgradePhase) Active() bool {
	return p == PhasePreparing || p == PhaseRolling || p == PhaseVerifying
}

// NodeUpgradeState describes the observed operational state of one cluster node
// during version negotiation and rolling upgrades.
type NodeUpgradeState string

const (
	NodeStateReady        NodeUpgradeState = "ready"
	NodeStateDraining     NodeUpgradeState = "draining"
	NodeStateUpgraded     NodeUpgradeState = "upgraded"
	NodeStateUnreachable  NodeUpgradeState = "unreachable"
	NodeStateIncompatible NodeUpgradeState = "incompatible"
)

// Valid reports whether s is a known NodeUpgradeState.
func (s NodeUpgradeState) Valid() bool {
	switch s {
	case NodeStateReady, NodeStateDraining, NodeStateUpgraded, NodeStateUnreachable, NodeStateIncompatible:
		return true
	default:
		return false
	}
}

// Healthy reports whether a node in state s can actively serve Raft quorum traffic.
func (s NodeUpgradeState) Healthy() bool {
	return s == NodeStateReady || s == NodeStateUpgraded
}

// NodeVersionReport captures one node's advertised protocol/storage window,
// grammar digests, enabled capabilities, and rolling-upgrade state.
type NodeVersionReport struct {
	NodeID            string           `json:"node_id"`
	Endpoint          string           `json:"endpoint,omitempty"`
	MinVersion        Version          `json:"min_version"`
	MaxVersion        Version          `json:"max_version"`
	BinaryVersion     Version          `json:"binary_version"`
	BuildID           string           `json:"build_id,omitempty"`
	WireGrammarDigest string           `json:"wire_grammar_digest,omitempty"`
	DiskGrammarDigest string           `json:"disk_grammar_digest,omitempty"`
	Capabilities      []string         `json:"capabilities,omitempty"`
	State             NodeUpgradeState `json:"state"`
	LastSeenAt        time.Time        `json:"last_seen_at,omitempty"`
}

// NodeVersion projects r into its canonical NodeVersion window.
func (r NodeVersionReport) NodeVersion() NodeVersion {
	bin := r.BinaryVersion
	if !bin.Valid() {
		bin = r.MaxVersion
	}
	return NodeVersion{
		MinSupported:  r.MinVersion,
		MaxSupported:  r.MaxVersion,
		BinaryVersion: bin,
	}
}

// Supports reports whether r's [MinVersion, MaxVersion] window includes v.
func (r NodeVersionReport) Supports(v Version) bool {
	if !v.Valid() || !r.NodeVersion().Valid() {
		return false
	}
	return r.MinVersion.Compare(v) <= 0 && v.Compare(r.MaxVersion) <= 0
}

// Valid reports whether r has a valid state and (unless unreachable) a valid
// monotonic version window.
func (r NodeVersionReport) Valid() bool {
	if r.NodeID == "" || !r.State.Valid() {
		return false
	}
	if r.State == NodeStateUnreachable {
		return true
	}
	return r.NodeVersion().Valid()
}

// Clone returns a deep copy of r.
func (r NodeVersionReport) Clone() NodeVersionReport {
	out := r
	if len(r.Capabilities) > 0 {
		out.Capabilities = append([]string(nil), r.Capabilities...)
	}
	return out
}

// ClusterUpgradeState is the canonical CAS-versioned state of cluster version
// negotiation and rolling upgrades. NodeVersions is kept sorted by NodeID.
type ClusterUpgradeState struct {
	Generation           uint64              `json:"generation"`
	ActiveVersion        Version             `json:"active_version"`
	TargetVersion        *Version            `json:"target_version,omitempty"`
	Phase                UpgradePhase        `json:"phase"`
	MinCompatibleVersion Version             `json:"min_compatible_version"`
	UpdatedAt            time.Time           `json:"updated_at"`
	StartedBy            string              `json:"started_by,omitempty"`
	AbortReason          string              `json:"abort_reason,omitempty"`
	NodeVersions         []NodeVersionReport `json:"node_versions,omitempty"`
}

// FindNodeVersion looks up nodeID in s.NodeVersions.
func (s ClusterUpgradeState) FindNodeVersion(nodeID string) (NodeVersionReport, bool) {
	if idx, ok := findNodeReportIndex(s.NodeVersions, nodeID); ok {
		return s.NodeVersions[idx], true
	}
	return NodeVersionReport{}, false
}

func findNodeReportIndex(reports []NodeVersionReport, nodeID string) (int, bool) {
	idx, ok := slices.BinarySearchFunc(reports, nodeID, func(rep NodeVersionReport, id string) int {
		return strings.Compare(rep.NodeID, id)
	})
	if ok {
		return idx, true
	}
	// Tolerate unsorted input (e.g. hand-constructed state or unmarshaled JSON).
	for i := range reports {
		if reports[i].NodeID == nodeID {
			return i, true
		}
	}
	return -1, false
}

// InitialUpgradeState constructs a fresh generation-1 idle ClusterUpgradeState
// pinned at active.
func InitialUpgradeState(active Version, now time.Time) (ClusterUpgradeState, error) {
	if !active.Valid() {
		return ClusterUpgradeState{}, fmt.Errorf("%w: zero initial active version", ErrInvalidVersion)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	return ClusterUpgradeState{
		Generation:           1,
		ActiveVersion:        active,
		Phase:                PhaseIdle,
		MinCompatibleVersion: active,
		UpdatedAt:            now,
	}, nil
}

// Clone returns a deep copy of s so callers cannot mutate shared slices or pointers.
func (s ClusterUpgradeState) Clone() ClusterUpgradeState {
	out := s.cloneWithoutReports()
	if len(s.NodeVersions) > 0 {
		out.NodeVersions = make([]NodeVersionReport, len(s.NodeVersions))
		for i := range s.NodeVersions {
			out.NodeVersions[i] = s.NodeVersions[i].Clone()
		}
	}
	return out
}

// Transitions replace the entire peer map with fresh reports.
func (s ClusterUpgradeState) cloneWithoutReports() ClusterUpgradeState {
	s.NodeVersions = nil
	if s.TargetVersion != nil {
		tv := *s.TargetVersion
		s.TargetVersion = &tv
	}
	return s
}

func (s ClusterUpgradeState) cloneWithoutReportsAndTarget() ClusterUpgradeState {
	s.NodeVersions = nil
	s.TargetVersion = nil
	return s
}

// Valid validates structural invariants of s.
func (s ClusterUpgradeState) Valid() error {
	if s.Generation == 0 {
		return fmt.Errorf("%w: generation must be >= 1", ErrInvalidVersion)
	}
	if !s.ActiveVersion.Valid() {
		return fmt.Errorf("%w: invalid active_version", ErrInvalidVersion)
	}
	if !s.MinCompatibleVersion.Valid() {
		return fmt.Errorf("%w: invalid min_compatible_version", ErrInvalidVersion)
	}
	if s.MinCompatibleVersion.Compare(s.ActiveVersion) > 0 {
		return fmt.Errorf("%w: min_compatible_version %s > active_version %s",
			ErrInvalidVersion, s.MinCompatibleVersion, s.ActiveVersion)
	}
	if !s.Phase.Valid() {
		return fmt.Errorf("%w: unknown phase %q", ErrInvalidTransition, s.Phase)
	}
	if s.TargetVersion != nil {
		if !s.TargetVersion.Valid() {
			return fmt.Errorf("%w: invalid target_version", ErrInvalidVersion)
		}
		if s.TargetVersion.Compare(s.ActiveVersion) < 0 {
			return fmt.Errorf("%w: target %s < active %s", ErrVersionDowngrade, *s.TargetVersion, s.ActiveVersion)
		}
	}
	if s.Phase.Active() && s.TargetVersion == nil {
		return fmt.Errorf("%w: phase %q requires target_version", ErrInvalidTransition, s.Phase)
	}
	for i := range s.NodeVersions {
		rep := s.NodeVersions[i]
		if rep.NodeID == "" || !rep.Valid() {
			return fmt.Errorf("%w: invalid node report for %q", ErrInvalidVersion, rep.NodeID)
		}
		for j := 0; j < i; j++ {
			if s.NodeVersions[j].NodeID == rep.NodeID {
				return fmt.Errorf("%w: duplicate node report for %q", ErrInvalidVersion, rep.NodeID)
			}
		}
	}
	return nil
}

// IsAdjacentUpgradeStep reports whether upgrading directly from -> to is an
// allowed N -> N+1 step without skipping intermediate versions.
// Same-version (from == to) is treated as a no-op; moving to (Major, Minor+1)
// or (Major+1, 0) is a single adjacent step.
func IsAdjacentUpgradeStep(from, to Version) bool {
	if !from.Valid() || !to.Valid() {
		return false
	}
	if from == to {
		return true
	}
	if to.Compare(from) < 0 {
		return false
	}
	if to.Major == from.Major && to.Minor == from.Minor+1 {
		return true
	}
	if to.Major == from.Major+1 && to.Minor == 0 {
		return true
	}
	return false
}

// ValidateMixedVersionCluster verifies strict N <-> N+1 mixed-version
// compatibility across all live peers against active:
//   - Every peer must be valid and have active inside [MinVersion, MaxVersion].
//   - No peer may be downgraded below active (MaxVersion < active).
//   - No peer may jump ahead beyond an adjacent N+1 step relative to active.
func ValidateMixedVersionCluster(active Version, peers []NodeVersionReport) (NegotiatedWindow, error) {
	if !active.Valid() {
		return NegotiatedWindow{}, fmt.Errorf("%w: zero active version", ErrInvalidVersion)
	}
	if len(peers) == 0 {
		return NegotiatedWindow{}, fmt.Errorf("%w: empty peer set", ErrIncompatibleClusterVersion)
	}
	var win NegotiatedWindow
	for _, peer := range peers {
		if peer.State == NodeStateUnreachable {
			return NegotiatedWindow{}, fmt.Errorf("%w: peer %q is unreachable", ErrQuorumDegraded, peer.NodeID)
		}
		if peer.State == NodeStateIncompatible {
			return NegotiatedWindow{}, fmt.Errorf("%w: peer %q marked incompatible", ErrPeerOutOfWindow, peer.NodeID)
		}
		nv := peer.NodeVersion()
		if !nv.Valid() {
			return NegotiatedWindow{}, fmt.Errorf("%w: peer %q has invalid version window", ErrInvalidVersion, peer.NodeID)
		}
		if nv.MaxSupported.Compare(active) < 0 {
			return NegotiatedWindow{}, fmt.Errorf(
				"%w: %w: peer %q max version %s < active %s",
				ErrPeerOutOfWindow, ErrVersionDowngrade, peer.NodeID, nv.MaxSupported, active,
			)
		}
		if nv.MinSupported.Compare(active) > 0 {
			return NegotiatedWindow{}, fmt.Errorf(
				"%w: peer %q min version %s > active %s",
				ErrPeerOutOfWindow, peer.NodeID, nv.MinSupported, active,
			)
		}
		if !IsAdjacentUpgradeStep(active, nv.BinaryVersion) {
			return NegotiatedWindow{}, fmt.Errorf(
				"%w: peer %q binary %s skips beyond N+1 from active %s",
				ErrVersionSkip, peer.NodeID, nv.BinaryVersion, active,
			)
		}
		// Each accepted interval contains active, so their intersection does too.
		win.include(nv)
	}
	return win, nil
}

// ValidateJoiningPeer checks whether a newly connecting or rejoining peer is
// permitted to join a cluster at state. It enforces downgrade fencing (rejecting
// stale peers whose MaxVersion < ActiveVersion) and prevents out-of-window or
// version-skipping nodes from entering the cluster.
func ValidateJoiningPeer(state ClusterUpgradeState, peer NodeVersionReport) error {
	if err := state.Valid(); err != nil {
		return err
	}
	if peer.State == NodeStateUnreachable || peer.State == NodeStateIncompatible {
		return fmt.Errorf("%w: joining peer %q state %q", ErrPeerOutOfWindow, peer.NodeID, peer.State)
	}
	nv := peer.NodeVersion()
	if !nv.Valid() {
		return fmt.Errorf("%w: joining peer %q has invalid version window", ErrInvalidVersion, peer.NodeID)
	}
	if nv.MaxSupported.Compare(state.ActiveVersion) < 0 {
		return fmt.Errorf(
			"%w: %w: joining peer %q max %s is fenced below active cluster version %s",
			ErrPeerOutOfWindow, ErrVersionDowngrade, peer.NodeID, nv.MaxSupported, state.ActiveVersion,
		)
	}
	if nv.MinSupported.Compare(state.ActiveVersion) > 0 {
		return fmt.Errorf(
			"%w: joining peer %q min %s exceeds active cluster version %s",
			ErrPeerOutOfWindow, peer.NodeID, nv.MinSupported, state.ActiveVersion,
		)
	}
	if !IsAdjacentUpgradeStep(state.ActiveVersion, nv.BinaryVersion) {
		return fmt.Errorf(
			"%w: joining peer %q binary %s skips beyond N+1 from active %s",
			ErrVersionSkip, peer.NodeID, nv.BinaryVersion, state.ActiveVersion,
		)
	}
	if state.Phase == PhaseVerifying && state.TargetVersion != nil && !peer.Supports(*state.TargetVersion) {
		return fmt.Errorf(
			"%w: joining peer %q does not support verifying target %s",
			ErrTargetNotSupportedByAllNodes, peer.NodeID, *state.TargetVersion,
		)
	}
	return nil
}

// validateRoster prevents a shortened probe list or replacement node from
// silently erasing a participant. Addresses may change during restart.
func (s ClusterUpgradeState) validateRoster(peers []NodeVersionReport) error {
	if s.Phase.Active() && (len(s.NodeVersions) == 0 || len(peers) != len(s.NodeVersions)) {
		return fmt.Errorf("%w: expected %d prepared nodes, observed %d", ErrUpgradeConflict, len(s.NodeVersions), len(peers))
	}
	for i := range peers {
		id := peers[i].NodeID
		if id == "" {
			return fmt.Errorf("%w: empty node identity", ErrInvalidVersion)
		}
		for j := 0; j < i; j++ {
			if peers[j].NodeID == id {
				return fmt.Errorf("%w: duplicate node identity %q", ErrInvalidVersion, id)
			}
		}
		if s.Phase.Active() {
			if _, ok := findNodeReportIndex(s.NodeVersions, id); !ok {
				return fmt.Errorf("%w: node %q was absent at prepare", ErrUpgradeConflict, id)
			}
		}
	}
	return nil
}

// normalizePeerReportsInto clones peers into dst[:0], sorts by NodeID, and
// promotes ready nodes supporting target to NodeStateUpgraded.
func normalizePeerReportsInto(dst, peers []NodeVersionReport, target *Version) []NodeVersionReport {
	if cap(dst) < len(peers) {
		dst = make([]NodeVersionReport, 0, len(peers))
	} else {
		dst = dst[:0]
	}
	for i := range peers {
		cp := peers[i].Clone()
		if target != nil && cp.State == NodeStateReady && cp.Supports(*target) && cp.NodeVersion().BinaryVersion.Compare(*target) >= 0 {
			cp.State = NodeStateUpgraded
		}
		dst = append(dst, cp)
	}
	slices.SortFunc(dst, func(a, b NodeVersionReport) int {
		return strings.Compare(a.NodeID, b.NodeID)
	})
	return dst
}

func sortPeerReportsInto(dst, peers []NodeVersionReport) []NodeVersionReport {
	if cap(dst) < len(peers) {
		dst = make([]NodeVersionReport, 0, len(peers))
	} else {
		dst = dst[:0]
	}
	dst = append(dst, peers...)
	slices.SortFunc(dst, func(a, b NodeVersionReport) int {
		return strings.Compare(a.NodeID, b.NodeID)
	})
	return dst
}

// Prepare locks target in a new ClusterUpgradeState in PhasePreparing.
// It enforces monotonicity (no downgrade), adjacent step (no version skip),
// quorum health, and verifies every live peer supports ActiveVersion.
func (s ClusterUpgradeState) Prepare(
	target Version,
	startedBy string,
	peers []NodeVersionReport,
	now time.Time,
) (ClusterUpgradeState, error) {
	if err := s.Valid(); err != nil {
		return ClusterUpgradeState{}, err
	}
	if s.Phase != PhaseIdle && s.Phase != PhaseFinalized && s.Phase != PhaseAborted {
		return ClusterUpgradeState{}, fmt.Errorf("%w: cannot prepare from phase %q", ErrInvalidTransition, s.Phase)
	}
	if !target.Valid() {
		return ClusterUpgradeState{}, fmt.Errorf("%w: zero target version", ErrInvalidVersion)
	}
	if target.Compare(s.ActiveVersion) < 0 {
		return ClusterUpgradeState{}, fmt.Errorf("%w: target %s < active %s", ErrVersionDowngrade, target, s.ActiveVersion)
	}
	if target == s.ActiveVersion {
		return ClusterUpgradeState{}, fmt.Errorf("%w: cluster is already at active version %s", ErrInvalidTransition, s.ActiveVersion)
	}
	if !IsAdjacentUpgradeStep(s.ActiveVersion, target) {
		return ClusterUpgradeState{}, fmt.Errorf("%w: %s -> %s", ErrVersionSkip, s.ActiveVersion, target)
	}
	if err := s.validateRoster(peers); err != nil {
		return ClusterUpgradeState{}, err
	}
	var peerBuf [8]NodeVersionReport
	peerSlice := sortPeerReportsInto(peerBuf[:0], peers)
	if _, err := ValidateMixedVersionCluster(s.ActiveVersion, peerSlice); err != nil {
		return ClusterUpgradeState{}, err
	}
	if err := validateClusterQuorumHealthy(peerSlice); err != nil {
		return ClusterUpgradeState{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	next := s.cloneWithoutReportsAndTarget()
	next.Generation++
	tv := target
	next.TargetVersion = &tv
	next.Phase = PhasePreparing
	next.UpdatedAt = now
	next.StartedBy = startedBy
	next.AbortReason = ""
	next.NodeVersions = normalizePeerReportsInto(nil, peerSlice, &tv)
	return next, nil
}

// BeginRolling transitions from PhasePreparing to PhaseRolling (or refreshes
// observed node versions while already in PhaseRolling).
func (s ClusterUpgradeState) BeginRolling(
	peers []NodeVersionReport,
	now time.Time,
) (ClusterUpgradeState, error) {
	if err := s.Valid(); err != nil {
		return ClusterUpgradeState{}, err
	}
	if s.Phase != PhasePreparing && s.Phase != PhaseRolling {
		return ClusterUpgradeState{}, fmt.Errorf("%w: cannot enter rolling from phase %q", ErrInvalidTransition, s.Phase)
	}
	if s.TargetVersion == nil {
		return ClusterUpgradeState{}, fmt.Errorf("%w: missing target version", ErrInvalidTransition)
	}
	if err := s.validateRoster(peers); err != nil {
		return ClusterUpgradeState{}, err
	}
	var peerBuf [8]NodeVersionReport
	peerSlice := sortPeerReportsInto(peerBuf[:0], peers)
	if _, err := ValidateMixedVersionCluster(s.ActiveVersion, peerSlice); err != nil {
		return ClusterUpgradeState{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	next := s.cloneWithoutReports()
	next.Generation++
	next.Phase = PhaseRolling
	next.UpdatedAt = now
	next.NodeVersions = normalizePeerReportsInto(nil, peerSlice, next.TargetVersion)
	return next, nil
}

// MarkVerifying transitions from PhasePreparing or PhaseRolling to
// PhaseVerifying once every live peer is healthy and supports TargetVersion.
func (s ClusterUpgradeState) MarkVerifying(
	peers []NodeVersionReport,
	now time.Time,
) (ClusterUpgradeState, error) {
	if err := s.Valid(); err != nil {
		return ClusterUpgradeState{}, err
	}
	if s.Phase != PhasePreparing && s.Phase != PhaseRolling && s.Phase != PhaseVerifying {
		return ClusterUpgradeState{}, fmt.Errorf("%w: cannot enter verifying from phase %q", ErrInvalidTransition, s.Phase)
	}
	if s.TargetVersion == nil {
		return ClusterUpgradeState{}, fmt.Errorf("%w: missing target version", ErrInvalidTransition)
	}
	if err := s.validateRoster(peers); err != nil {
		return ClusterUpgradeState{}, err
	}
	var peerBuf [8]NodeVersionReport
	peerSlice := sortPeerReportsInto(peerBuf[:0], peers)
	if err := validateAllNodesSupportTarget(s.ActiveVersion, *s.TargetVersion, peerSlice); err != nil {
		return ClusterUpgradeState{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	next := s.cloneWithoutReports()
	next.Generation++
	next.Phase = PhaseVerifying
	next.UpdatedAt = now
	next.NodeVersions = normalizePeerReportsInto(nil, peerSlice, next.TargetVersion)
	return next, nil
}

// Finalize verifies that every live node is healthy and supports TargetVersion,
// then atomically advances ActiveVersion and MinCompatibleVersion to
// TargetVersion, fencing older binaries from rejoining.
func (s ClusterUpgradeState) Finalize(
	peers []NodeVersionReport,
	now time.Time,
) (ClusterUpgradeState, error) {
	if err := s.Valid(); err != nil {
		return ClusterUpgradeState{}, err
	}
	if !s.Phase.Active() {
		return ClusterUpgradeState{}, fmt.Errorf("%w: cannot finalize from phase %q", ErrInvalidTransition, s.Phase)
	}
	if s.TargetVersion == nil {
		return ClusterUpgradeState{}, fmt.Errorf("%w: missing target version", ErrInvalidTransition)
	}
	target := *s.TargetVersion
	if err := s.validateRoster(peers); err != nil {
		return ClusterUpgradeState{}, err
	}
	var peerBuf [8]NodeVersionReport
	peerSlice := sortPeerReportsInto(peerBuf[:0], peers)
	if err := validateAllNodesSupportTarget(s.ActiveVersion, target, peerSlice); err != nil {
		return ClusterUpgradeState{}, err
	}
	var nvBuf [8]NodeVersion
	var nodeVersions []NodeVersion
	if len(peerSlice) <= len(nvBuf) {
		nodeVersions = nvBuf[:0]
	} else {
		nodeVersions = make([]NodeVersion, 0, len(peerSlice))
	}
	for _, peer := range peerSlice {
		nodeVersions = append(nodeVersions, peer.NodeVersion())
	}
	if err := ValidateAdvance(s.ActiveVersion, target, nodeVersions); err != nil {
		return ClusterUpgradeState{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	next := s.cloneWithoutReportsAndTarget()
	next.Generation++
	next.ActiveVersion = target
	next.MinCompatibleVersion = target
	next.Phase = PhaseFinalized
	next.UpdatedAt = now
	next.AbortReason = ""
	next.NodeVersions = normalizePeerReportsInto(nil, peerSlice, &target)
	return next, nil
}

// Abort cleanly aborts an in-progress pre-finalize upgrade back to PhaseIdle
// while preserving ActiveVersion unchanged. Finalized upgrades cannot be aborted.
func (s ClusterUpgradeState) Abort(reason string, now time.Time) (ClusterUpgradeState, error) {
	if err := s.Valid(); err != nil {
		return ClusterUpgradeState{}, err
	}
	if !s.Phase.Active() {
		return ClusterUpgradeState{}, fmt.Errorf("%w: cannot abort from phase %q", ErrInvalidTransition, s.Phase)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	next := s.Clone()
	next.Generation++
	next.TargetVersion = nil
	next.Phase = PhaseIdle
	next.UpdatedAt = now
	next.AbortReason = reason
	return next, nil
}

// MarkAborted records an aborted upgrade terminal marker in PhaseAborted (e.g.,
// when an automated preflight or safety invariant aborts an active rollout).
// Call ResetToIdle to return PhaseAborted to PhaseIdle.
func (s ClusterUpgradeState) MarkAborted(reason string, now time.Time) (ClusterUpgradeState, error) {
	if err := s.Valid(); err != nil {
		return ClusterUpgradeState{}, err
	}
	if !s.Phase.Active() {
		return ClusterUpgradeState{}, fmt.Errorf("%w: cannot mark aborted from phase %q", ErrInvalidTransition, s.Phase)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	next := s.Clone()
	next.Generation++
	next.TargetVersion = nil
	next.Phase = PhaseAborted
	next.UpdatedAt = now
	next.AbortReason = reason
	return next, nil
}

// ResetToIdle returns a completed (PhaseFinalized or PhaseAborted) state back
// to PhaseIdle without modifying ActiveVersion or MinCompatibleVersion.
func (s ClusterUpgradeState) ResetToIdle(now time.Time) (ClusterUpgradeState, error) {
	if err := s.Valid(); err != nil {
		return ClusterUpgradeState{}, err
	}
	if s.Phase != PhaseFinalized && s.Phase != PhaseAborted {
		return ClusterUpgradeState{}, fmt.Errorf("%w: cannot reset to idle from phase %q", ErrInvalidTransition, s.Phase)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	next := s.Clone()
	next.Generation++
	next.TargetVersion = nil
	next.Phase = PhaseIdle
	next.UpdatedAt = now
	return next, nil
}

func validateClusterQuorumHealthy(peers []NodeVersionReport) error {
	if len(peers) == 0 {
		return fmt.Errorf("%w: no nodes reported", ErrQuorumDegraded)
	}
	quorum := len(peers)/2 + 1
	healthy := 0
	for _, p := range peers {
		if p.State.Healthy() {
			healthy++
		}
	}
	if healthy < quorum {
		return fmt.Errorf("%w: only %d/%d nodes healthy (quorum requires %d)",
			ErrQuorumDegraded, healthy, len(peers), quorum)
	}
	return nil
}

func validateAllNodesSupportTarget(active, target Version, peers []NodeVersionReport) error {
	if len(peers) == 0 {
		return fmt.Errorf("%w: empty peer set", ErrIncompatibleClusterVersion)
	}
	if _, err := ValidateMixedVersionCluster(active, peers); err != nil {
		return err
	}
	for _, peer := range peers {
		if !peer.State.Healthy() {
			return fmt.Errorf("%w: peer %q state is %q", ErrQuorumDegraded, peer.NodeID, peer.State)
		}
		// A wider window alone cannot guarantee that the binary can
		// rejoin when the target becomes active.
		if !IsAdjacentUpgradeStep(target, peer.NodeVersion().BinaryVersion) {
			return fmt.Errorf("%w: peer %q binary %s cannot rejoin at %s", ErrTargetNotSupportedByAllNodes, peer.NodeID, peer.NodeVersion().BinaryVersion, target)
		}
		if !peer.Supports(target) {
			return fmt.Errorf(
				"%w: peer %q window [%s, %s] does not include target %s",
				ErrTargetNotSupportedByAllNodes, peer.NodeID, peer.MinVersion, peer.MaxVersion, target,
			)
		}
	}
	for _, peer := range peers {
		if peer.WireGrammarDigest != peers[0].WireGrammarDigest || peer.DiskGrammarDigest != peers[0].DiskGrammarDigest {
			return fmt.Errorf("%w: wire or disk grammar mismatch between %q and %q", ErrIncompatibleClusterVersion, peers[0].NodeID, peer.NodeID)
		}
	}
	return nil
}
