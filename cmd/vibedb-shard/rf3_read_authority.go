package main

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibejson"
)

const (
	rf3ReadAuthorityFeatureVersion = uint32(1)
	rf3ReadAuthorityClockRatePPM   = uint32(100_000)
	rf3ReadAuthorityMargin         = time.Millisecond
	rf3ReadAuthorityMarkerBytes    = 8 << 10
	rf3ReadAuthorityCacheEntries   = 4096
	rf3ReadAuthorityCacheTTL       = 15 * time.Second
	rf3ReadAuthorityProbeTimeout   = 2 * time.Second
	rf3ReadAuthorityRefreshWorkers = 8
)

var (
	errRF3ReadAuthority          = errors.New("vibedb-shard: read authority configuration refused")
	errRF3ReadAuthorityDowngrade = errors.New("vibedb-shard: read authority policy marker prevents downgrade")
	errRF3ReadAuthorityState     = errors.New("vibedb-shard: read authority policy marker is invalid")
)

func rf3NativePeerNodes(policy *serviceauthz.Policy) []rafttransport.NodeID {
	if policy == nil {
		return nil
	}
	nodes := policy.NodesWith(serviceauthz.CapabilityDelegate)
	slices.SortFunc(nodes, func(a, b rafttransport.NodeID) int { return bytes.Compare(a[:], b[:]) })
	return slices.Compact(nodes)
}

func (left *rf3ManifestReadAuthority) equal(right *rf3ManifestReadAuthority) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.Enabled == right.Enabled && left.FeatureVersion == right.FeatureVersion &&
		left.PolicyVersion == right.PolicyVersion && left.MaxGrantMillis == right.MaxGrantMillis &&
		left.ClockRatePPM == right.ClockRatePPM && left.RoundingMarginMillis == right.RoundingMarginMillis &&
		equalRF3List(left.Voters, right.Voters) && equalRF3List(left.Capabilities, right.Capabilities)
}

// rf3ReadAuthorityPolicy returns the core protocol policy only after the
// persisted manifest section has passed its fixed-width shape checks.
func (config *rf3ManifestReadAuthority) rf3Policy() (raftauthority.ReadAuthorityPolicy, error) {
	if config == nil {
		return raftauthority.ReadAuthorityPolicy{}, nil
	}
	if !config.Enabled || config.FeatureVersion != rf3ReadAuthorityFeatureVersion ||
		config.MaxGrantMillis == 0 || config.RoundingMarginMillis == 0 {
		return raftauthority.ReadAuthorityPolicy{}, errRF3ReadAuthority
	}
	if config.MaxGrantMillis > uint64((24*time.Hour)/time.Millisecond) ||
		config.RoundingMarginMillis > uint64((24*time.Hour)/time.Millisecond) {
		return raftauthority.ReadAuthorityPolicy{}, errRF3ReadAuthority
	}
	if config.MaxGrantMillis != raftauthority.RF3GrantMillis(config.PolicyVersion) ||
		config.ClockRatePPM != rf3ReadAuthorityClockRatePPM ||
		config.RoundingMarginMillis != uint64(rf3ReadAuthorityMargin/time.Millisecond) {
		// The version fixes the grant, drift and margin as one contract.
		return raftauthority.ReadAuthorityPolicy{}, errRF3ReadAuthority
	}
	policy := raftauthority.ReadAuthorityPolicy{
		Enabled:        true,
		PolicyVersion:  config.PolicyVersion,
		MaxGrant:       time.Duration(config.MaxGrantMillis) * time.Millisecond,
		ClockRatePPM:   config.ClockRatePPM,
		RoundingMargin: time.Duration(config.RoundingMarginMillis) * time.Millisecond,
		Voters:         slices.Clone(config.Voters),
		Capabilities:   make([]raftauthority.VoterCapability, len(config.Capabilities)),
	}
	for index, capability := range config.Capabilities {
		policy.Capabilities[index] = raftauthority.VoterCapability{
			MemberID: capability.MemberID, PolicyVersion: capability.PolicyVersion,
			Enabled: capability.Enabled,
		}
	}
	if err := policy.Validate(); err != nil {
		return raftauthority.ReadAuthorityPolicy{}, errors.Join(errRF3ReadAuthority, err)
	}
	return policy, nil
}

func (config *rf3ManifestReadAuthority) validate(
	groups []rf3ManifestGroup,
	developmentOnly bool,
) error {
	if config == nil {
		return nil
	}
	policy, err := config.rf3Policy()
	if err != nil || developmentOnly || len(groups) == 0 || len(policy.Voters) != rf3ManifestMembers {
		return errRF3ReadAuthority
	}
	nativeByNode := make(map[rafttransport.NodeID]string, len(policy.Voters))
	nodeByNative := bytemap.NewTable[rafttransport.NodeID](len(policy.Voters))
	for _, group := range groups {
		if group.MemberCount != rf3ManifestMembers {
			return errRF3ReadAuthority
		}
		voters := make([]uint64, len(group.Members))
		for index, member := range group.Members[:group.MemberCount] {
			if member.MemberID == 0 || member.NodeID == (rafttransport.NodeID{}) ||
				member.StoreID == ([16]byte{}) || member.NativeAddress == "" {
				return errRF3ReadAuthority
			}
			if prior, found := nativeByNode[member.NodeID]; found && prior != member.NativeAddress {
				return errRF3ReadAuthority
			}
			if prior, found := nodeByNative.GetString(member.NativeAddress); found && prior != member.NodeID {
				return errRF3ReadAuthority
			}
			nativeByNode[member.NodeID] = member.NativeAddress
			nodeByNative.PutString(member.NativeAddress, member.NodeID)
			voters[index] = member.MemberID
		}
		if !slices.Equal(voters, policy.Voters) {
			return errRF3ReadAuthority
		}
	}
	return nil
}

// rf3ReadAuthorityState is a durable downgrade/restart fence. It intentionally
// contains no wall-clock deadline: every enabled startup enters the core's
// suspend-aware quarantine again, while this marker prevents an omitted or
// changed policy from silently bypassing the old promise.
type rf3ReadAuthorityState struct {
	Enabled        bool     `json:"enabled"`
	FeatureVersion uint32   `json:"feature_version"`
	PolicyVersion  uint32   `json:"policy_version"`
	PolicyDigest   string   `json:"policy_digest"`
	Voters         []uint64 `json:"voters"`
}

func rf3ReadAuthorityMarkerPath(memberRoot string) string {
	return filepath.Join(memberRoot, "read-authority.state.vibejson")
}

func rf3ReadAuthorityStateFor(policy raftauthority.ReadAuthorityPolicy) rf3ReadAuthorityState {
	digest := policy.PolicyDigest()
	return rf3ReadAuthorityState{
		Enabled: true, FeatureVersion: rf3ReadAuthorityFeatureVersion,
		PolicyVersion: policy.PolicyVersion, PolicyDigest: hex.EncodeToString(digest[:]),
		Voters: slices.Clone(policy.Voters),
	}
}

func readRF3ReadAuthorityState(path string) (rf3ReadAuthorityState, error) {
	linkInfo, err := os.Lstat(path)
	if err != nil {
		return rf3ReadAuthorityState{}, err
	}
	if !linkInfo.Mode().IsRegular() {
		return rf3ReadAuthorityState{}, errRF3ReadAuthorityState
	}
	file, err := os.Open(path)
	if err != nil {
		return rf3ReadAuthorityState{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > rf3ReadAuthorityMarkerBytes {
		return rf3ReadAuthorityState{}, errors.Join(errRF3ReadAuthorityState, err)
	}
	raw := make([]byte, int(info.Size()))
	if _, err := io.ReadFull(file, raw); err != nil {
		return rf3ReadAuthorityState{}, errors.Join(errRF3ReadAuthorityState, err)
	}
	var trailing [1]byte
	if count, readErr := file.Read(trailing[:]); count != 0 || !errors.Is(readErr, io.EOF) {
		return rf3ReadAuthorityState{}, errRF3ReadAuthorityState
	}
	var state rf3ReadAuthorityState
	if err := vibejson.Unmarshal(raw, &state); err != nil {
		return rf3ReadAuthorityState{}, errors.Join(errRF3ReadAuthorityState, err)
	}
	canonical, err := vibejson.Marshal(&state)
	if err != nil || !bytes.Equal(raw, canonical) || !state.Enabled ||
		state.FeatureVersion != rf3ReadAuthorityFeatureVersion || state.PolicyVersion == 0 ||
		len(state.PolicyDigest) != hex.EncodedLen(32) || len(state.Voters) == 0 {
		return rf3ReadAuthorityState{}, errRF3ReadAuthorityState
	}
	if _, err := hex.DecodeString(state.PolicyDigest); err != nil {
		return rf3ReadAuthorityState{}, errRF3ReadAuthorityState
	}
	for index, voter := range state.Voters {
		if voter == 0 || index != 0 && state.Voters[index-1] >= voter {
			return rf3ReadAuthorityState{}, errRF3ReadAuthorityState
		}
	}
	return state, nil
}

func writeRF3ReadAuthorityState(path string, state rf3ReadAuthorityState) error {
	raw, err := vibejson.Marshal(&state)
	if err != nil {
		return errors.Join(errRF3ReadAuthorityState, err)
	}
	if len(raw) > rf3ReadAuthorityMarkerBytes {
		return errRF3ReadAuthorityState
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			_ = file.Close()
			_ = os.Remove(path)
		}
	}()
	if _, err := file.Write(raw); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	syncErr := directory.Sync()
	closeErr := directory.Close()
	if err := errors.Join(syncErr, closeErr); err != nil {
		return err
	}
	ok = true
	return nil
}

func syncRF3ReadAuthorityState(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	directory, dirErr := os.Open(filepath.Dir(path))
	if dirErr != nil {
		return errors.Join(syncErr, closeErr, dirErr)
	}
	dirSyncErr := directory.Sync()
	dirCloseErr := directory.Close()
	return errors.Join(syncErr, closeErr, dirSyncErr, dirCloseErr)
}

// inspectRF3ReadAuthorityState validates and repairs an existing marker without
// creating one. The returned bit is the durable pre-startup fact used to
// distinguish a previously qualified policy from a marker that this startup
// may create after its publication/roster preflight.
func inspectRF3ReadAuthorityState(memberRoot string, policy raftauthority.ReadAuthorityPolicy) (bool, error) {
	if !policy.Enabled {
		return false, errors.Join(errRF3ReadAuthorityState, errRF3ReadAuthority)
	}
	if err := policy.Validate(); err != nil {
		return false, errors.Join(errRF3ReadAuthorityState, err)
	}
	path := rf3ReadAuthorityMarkerPath(memberRoot)
	want := rf3ReadAuthorityStateFor(policy)
	got, err := readRF3ReadAuthorityState(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if got.PolicyVersion != want.PolicyVersion || got.PolicyDigest != want.PolicyDigest ||
		!slices.Equal(got.Voters, want.Voters) {
		return false, errors.Join(errRF3ReadAuthorityState, errRF3ReadAuthorityDowngrade)
	}
	// A previous process may have written the marker and died before its file
	// or containing directory reached stable storage. Repair both fences before
	// Runtime can enter a new quarantine or make a grant.
	if err := syncRF3ReadAuthorityState(path); err != nil {
		return false, errors.Join(errRF3ReadAuthorityState, err)
	}
	return true, nil
}

func ensureRF3ReadAuthorityState(memberRoot string, policy raftauthority.ReadAuthorityPolicy) error {
	exists, err := inspectRF3ReadAuthorityState(memberRoot, policy)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	path := rf3ReadAuthorityMarkerPath(memberRoot)
	want := rf3ReadAuthorityStateFor(policy)
	if err := writeRF3ReadAuthorityState(path, want); err != nil {
		if errors.Is(err, os.ErrExist) {
			return ensureRF3ReadAuthorityState(memberRoot, policy)
		}
		return err
	}
	return nil
}

// preflightRF3ReadAuthorityRoster obtains one read-only publication cut before
// a marker can be created. It returns whether the current non-joint voter set
// is the exact persisted policy roster. A changed set is restorable only when
// the caller has already found the exact durable marker and the local runtime
// remains an enrolled voter in the retained policy. Pending replay is allowed
// here so RestoreReadAuthority can install quarantine before that replay; its
// startup-pristine Node check and authority observation keep it fail-closed.
func preflightRF3ReadAuthorityRoster(
	runtime *raftmember.Runtime, policy raftauthority.ReadAuthorityPolicy,
) (bool, error) {
	if runtime == nil || !policy.Enabled {
		return false, errRF3ReadAuthority
	}
	publication, err := runtime.Publication()
	if err != nil || publication.ConfState == nil || publication.ReplicaSetVersion == 0 {
		return false, errors.Join(errRF3ReadAuthority, err)
	}
	confState := publication.ConfState
	if len(confState.GetVoters()) == 0 || len(confState.GetVotersOutgoing()) != 0 ||
		len(confState.GetLearnersNext()) != 0 || confState.GetAutoLeave() {
		return false, errRF3ReadAuthority
	}
	observation, err := runtime.ReadAuthorityObservation()
	if err != nil || observation.Config.Joint {
		return false, errors.Join(errRF3ReadAuthority, err)
	}
	identity := runtime.Identity()
	if !slices.Contains(policy.Voters, identity.MemberID) {
		return false, errRF3ReadAuthority
	}
	return slices.Equal(confState.GetVoters(), policy.Voters), nil
}

// rf3ReadAuthorityDynamicCut classifies a stable membership cut reconstructed
// from a durable, authenticated enrollment receipt. The static authority
// marker remains bound to the original voter policy, so accepting that old
// policy after a post-remove cut would make every local observation fail (and
// would leave a retired member with a serving authority). Keep the runtime
// alive for ordinary Raft and retired-control replay, but leave its read
// authority disabled until deployment publishes a policy for the new voters.
// A dynamic target is deliberately required to be present in the current
// voter set and absent from the static policy; otherwise the receipt cannot
// explain this cut and startup must remain fail-closed.
func rf3ReadAuthorityDynamicCut(
	item preparedRF3Group, publication raftmodel.Publication, localMember uint64,
	policy raftauthority.ReadAuthorityPolicy,
) (skip, localRetired bool, err error) {
	if item.readAuthorityDynamicMember == 0 {
		return false, false, nil
	}
	if publication.ConfState == nil || publication.ReplicaSetVersion == 0 {
		return false, false, errRF3ReadAuthority
	}
	confState := publication.ConfState
	if len(confState.GetVoters()) == 0 || len(confState.GetVotersOutgoing()) != 0 ||
		len(confState.GetLearnersNext()) != 0 || confState.GetAutoLeave() {
		return false, false, errRF3ReadAuthority
	}
	if slices.Equal(confState.GetVoters(), policy.Voters) {
		// A target that is still a learner does not alter the authority voter
		// contract; the exact static policy may be configured normally.
		return false, false, nil
	}
	if slices.Contains(policy.Voters, item.readAuthorityDynamicMember) ||
		!slices.Contains(confState.GetVoters(), item.readAuthorityDynamicMember) {
		return false, false, errRF3ReadAuthority
	}
	return true, !slices.Contains(confState.GetVoters(), localMember), nil
}

func ensureRF3ReadAuthorityDisabled(memberRoot string) error {
	path := rf3ReadAuthorityMarkerPath(memberRoot)
	_, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errors.Join(errRF3ReadAuthorityState, err)
	}
	return errRF3ReadAuthorityDowngrade
}

func newRF3ReadAuthorityClock() (*raftauthority.CheckedClock, error) {
	source, err := raftauthority.NewQualifiedElapsedClock()
	if err != nil {
		return nil, err
	}
	clock := raftauthority.NewCheckedClock(source)
	if _, err := clock.Now(); err != nil {
		return nil, err
	}
	return clock, nil
}

func configureRF3ReadAuthorityGroup(
	manifest rf3Manifest, item preparedRF3Group, runtime *raftmember.Runtime,
	cache *rf3ReadAuthorityIncarnationCache,
) (rf3ReadAuthorityRegistration, error) {
	if cache == nil || manifest.ReadAuthority == nil || runtime == nil || item.adoptedChild {
		return rf3ReadAuthorityRegistration{}, errRF3ReadAuthority
	}
	policy, err := manifest.ReadAuthority.rf3Policy()
	if err != nil {
		return rf3ReadAuthorityRegistration{}, err
	}
	clock, err := newRF3ReadAuthorityClock()
	if err != nil {
		return rf3ReadAuthorityRegistration{}, err
	}
	if err := ensureRF3ReadAuthorityState(item.manifest.Route.MemberRoot, policy); err != nil {
		return rf3ReadAuthorityRegistration{}, err
	}
	if err := runtime.Failure(); errors.Is(err, raftmember.ErrRuntimeClosed) {
		return rf3ReadAuthorityRegistration{}, err
	}
	identity := runtime.Identity()
	targets, err := rf3ReadAuthorityGroupTargetsForPrepared(item, identity)
	if err != nil {
		return rf3ReadAuthorityRegistration{}, err
	}
	registrations, err := cache.RegisterGroups([]rf3ReadAuthorityGroupTargets{targets})
	if err != nil {
		return rf3ReadAuthorityRegistration{}, err
	}
	registration := registrations[0]
	if err := runtime.ConfigureReadAuthority(raftmember.ReadAuthorityOptions{
		Policy: policy, Clock: clock,
		LeaderIncarnation: func(memberID uint64) (uint64, bool, error) {
			return cache.Lookup(identity.Group, memberID)
		},
	}); err != nil {
		return rf3ReadAuthorityRegistration{}, errors.Join(
			err, cache.UnregisterGroups([]rf3ReadAuthorityRegistration{registration}),
		)
	}
	return registration, nil
}

func configureRF3ReadAuthorities(
	manifest rf3Manifest,
	prepared []preparedRF3Group,
	runtimes []*raftmember.Runtime,
	profile *rafttransport.PeerTLS,
	authPolicy *serviceauthz.Policy,
	localNode rafttransport.NodeID,
) (*rf3ReadAuthorityIncarnationCache, []raftmember.ReadAuthorityEvidence, error) {
	if len(prepared) != len(runtimes) {
		return nil, nil, errRF3ReadAuthority
	}
	// An adopted child is reconstructed from a receipt for this local child
	// replica while its recovered bundle still carries the parent split
	// template. That template cannot authenticate the child's complete native
	// roster. Keep this restart path on ReadIndex and reject any durable marker
	// that would claim the child was enrolled; do this before cache enrollment
	// or creation of a marker for an ordinary group.
	for _, item := range prepared {
		if item.adoptedChild {
			if err := ensureRF3ReadAuthorityDisabled(item.manifest.Route.MemberRoot); err != nil {
				return nil, nil, err
			}
		}
	}
	if manifest.ReadAuthority == nil {
		for _, item := range prepared {
			if err := ensureRF3ReadAuthorityDisabled(item.manifest.Route.MemberRoot); err != nil {
				return nil, nil, err
			}
		}
		return nil, nil, nil
	}
	policy, err := manifest.ReadAuthority.rf3Policy()
	if err != nil || manifest.DevelopmentOnly || profile == nil || authPolicy == nil ||
		authPolicy.Check(profile.LocalIdentity().Node, serviceauthz.CapabilityDelegate) != serviceauthz.DecisionAllow ||
		authPolicy.Check(profile.LocalIdentity().Node, serviceauthz.CapabilityDataRead) != serviceauthz.DecisionAllow {
		// The bounded refresh uses the already authenticated embedded gateway
		// principal. Standalone storage-only serving has no delegated probe
		// identity and therefore keeps ReadIndex as its only read path.
		return nil, nil, errRF3ReadAuthority
	}
	if err := manifest.ReadAuthority.validate(manifest.groupBundles(), manifest.DevelopmentOnly); err != nil {
		return nil, nil, err
	}
	configuredPrepared := make([]preparedRF3Group, 0, len(prepared))
	configuredRuntimes := make([]*raftmember.Runtime, 0, len(runtimes))
	dynamicCut := make([]bool, len(prepared))
	for index, item := range prepared {
		if item.adoptedChild {
			continue
		}
		var publication raftmodel.Publication
		if item.readAuthorityDynamicMember != 0 {
			if runtimes[index] == nil {
				return nil, nil, errRF3ReadAuthority
			}
			publication, err = runtimes[index].Publication()
			if err != nil {
				return nil, nil, errors.Join(errRF3ReadAuthority, err)
			}
		}
		localMember := uint64(0)
		if runtimes[index] != nil {
			localMember = runtimes[index].Identity().MemberID
		}
		dynamicCut[index], _, err = rf3ReadAuthorityDynamicCut(item, publication, localMember, policy)
		if err != nil {
			return nil, nil, err
		}
		if dynamicCut[index] {
			// Validate a retained marker when present, but never create a new
			// marker for a roster that has no corresponding policy. This keeps
			// the durable downgrade fence intact while allowing a source whose
			// local member was removed to restart for control replay.
			if _, markerErr := inspectRF3ReadAuthorityState(item.manifest.Route.MemberRoot, policy); markerErr != nil {
				return nil, nil, markerErr
			}
			continue
		}
		configuredPrepared = append(configuredPrepared, item)
		configuredRuntimes = append(configuredRuntimes, runtimes[index])
	}
	if len(configuredPrepared) == 0 {
		startup := make([]raftmember.ReadAuthorityEvidence, 0, len(runtimes))
		for _, runtime := range runtimes {
			startup = append(startup, runtime.ReadAuthorityEvidence())
		}
		return nil, startup, nil
	}
	cache, err := newRF3ReadAuthorityCache(profile, authPolicy, configuredPrepared, configuredRuntimes, localNode)
	if err != nil {
		return nil, nil, err
	}
	// Qualify every clock before mutating any durable policy marker. On an
	// unsupported platform an explicitly requested feature must fail before a
	// partial enrollment can be mistaken for a completed voter rollout.
	clocks := make([]*raftauthority.CheckedClock, len(configuredRuntimes))
	for index := range clocks {
		// Linux construction is intentionally cheap and the CLOCK_BOOTTIME
		// syscall occurs on Now. Exercise every source before the first marker
		// write, then reuse the initialized checked clock for Runtime startup.
		clocks[index], err = newRF3ReadAuthorityClock()
		if err != nil {
			_ = cache.Close()
			return nil, nil, err
		}
	}
	// Inspect every marker and publication before creating any missing marker.
	// A changed membership cut may use RestoreReadAuthority only when the
	// exact policy marker was already durable before this startup. This keeps a
	// failed cold/mismatched configuration from laundering a newly-created
	// marker into a later restore.
	preexisting := make([]bool, len(configuredRuntimes))
	exactRoster := make([]bool, len(configuredRuntimes))
	for index, runtime := range configuredRuntimes {
		exactRoster[index], err = preflightRF3ReadAuthorityRoster(runtime, policy)
		if err != nil {
			_ = cache.Close()
			return nil, nil, err
		}
	}
	for index := range configuredRuntimes {
		item := &configuredPrepared[index]
		preexisting[index], err = inspectRF3ReadAuthorityState(item.manifest.Route.MemberRoot, policy)
		if err != nil {
			_ = cache.Close()
			return nil, nil, err
		}
		if !exactRoster[index] && !preexisting[index] {
			_ = cache.Close()
			return nil, nil, errRF3ReadAuthority
		}
	}
	for index, item := range configuredPrepared {
		if preexisting[index] {
			continue
		}
		if err := ensureRF3ReadAuthorityState(item.manifest.Route.MemberRoot, policy); err != nil {
			_ = cache.Close()
			return nil, nil, err
		}
	}
	for index, runtime := range configuredRuntimes {
		group := runtime.Identity().Group
		options := raftmember.ReadAuthorityOptions{
			Policy: policy, Clock: clocks[index],
			LeaderIncarnation: func(memberID uint64) (uint64, bool, error) {
				return cache.Lookup(group, memberID)
			},
		}
		var configureErr error
		if exactRoster[index] {
			configureErr = runtime.ConfigureReadAuthority(options)
		} else {
			configureErr = runtime.RestoreReadAuthority(options)
		}
		if configureErr != nil {
			_ = cache.Close()
			return nil, nil, configureErr
		}
	}
	// Include every runtime in startup evidence, including adopted children.
	// Their explicit Disabled status documents the deliberate ReadIndex path.
	startup := make([]raftmember.ReadAuthorityEvidence, 0, len(runtimes))
	for _, runtime := range runtimes {
		startup = append(startup, runtime.ReadAuthorityEvidence())
	}
	return cache, startup, nil
}
