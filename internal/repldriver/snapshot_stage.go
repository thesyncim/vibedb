package repldriver

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// SnapshotStageState tracks the exclusive non-serving lifecycle of one
// SnapshotStage receiver.
type SnapshotStageState uint8

const (
	SnapshotStageReceiving SnapshotStageState = iota
	SnapshotStageCandidateProved
	SnapshotStageInstalled
	SnapshotStageActivated
	SnapshotStageClosed
)

// SnapshotActivationResult is the driver-neutral result returned by
// SnapshotStage.Activate and VerifyResumedSnapshotMachine.
type SnapshotActivationResult struct {
	Claim            any
	SnapshotBase     *pb.Snapshot
	ArtifactManifest replicatedstate.SnapshotArtifactManifest
}

// CloneSnapshotActivationResult returns a deep copy of SnapshotBase and
// ArtifactManifest while preserving the opaque Claim handle.
func CloneSnapshotActivationResult(res SnapshotActivationResult) SnapshotActivationResult {
	res.ArtifactManifest = OwnedSnapshotManifest(res.ArtifactManifest)
	if res.SnapshotBase != nil {
		res.SnapshotBase = proto.Clone(res.SnapshotBase).(*pb.Snapshot)
	}
	return res
}

// OwnedSnapshotManifest returns an owned deep copy of manifest.
func OwnedSnapshotManifest(manifest replicatedstate.SnapshotArtifactManifest) replicatedstate.SnapshotArtifactManifest {
	return manifest.Clone()
}

// EqualSnapshotImage checks exact equality of all relation image fields
// between two snapshot artifact manifests.
func EqualSnapshotImage(left, right replicatedstate.SnapshotArtifactManifest) bool {
	if left.Bundle != right.Bundle ||
		left.RelationManifestDigest != right.RelationManifestDigest ||
		!bytes.Equal(left.UserTable, right.UserTable) ||
		left.SystemRows != right.SystemRows || left.UserRows != right.UserRows ||
		left.CaptureRows != right.CaptureRows || left.ImageDigest != right.ImageDigest ||
		left.CaptureImageDigest != right.CaptureImageDigest ||
		len(left.Relations) != len(right.Relations) {
		return false
	}
	for ordinal := range left.Relations {
		a, b := left.Relations[ordinal], right.Relations[ordinal]
		if a.Relation != b.Relation || a.Kind != b.Kind || a.Rows != b.Rows ||
			a.ImageDigest != b.ImageDigest || !bytes.Equal(a.Table, b.Table) {
			return false
		}
	}
	return true
}

// EqualActivatedSnapshotImage compares a streamed export of an activated image
// against its certified manifest, accounting for compact singleton seeds
// (SystemRows=0 -> 1) and non-streamed bundles with absent capture members.
func EqualActivatedSnapshotImage(
	current, certified replicatedstate.SnapshotArtifactManifest,
	hasCapture bool,
) bool {
	if certified.Seeded {
		if certified.Bundle || current.Seeded || current.Bundle ||
			certified.SystemRows != 0 || current.SystemRows != 1 {
			return false
		}
		certified.SystemRows = 1
	}
	if certified.Bundle && certified.TargetChunkBytes == 0 {
		if !hasCapture {
			if certified.CaptureRows != 0 ||
				certified.CaptureImageDigest != ([32]byte{}) ||
				current.CaptureRows != 0 ||
				current.CaptureImageDigest != replicatedstate.EmptyCaptureImageDigest() {
				return false
			}
			certified.CaptureImageDigest = replicatedstate.EmptyCaptureImageDigest()
		} else if certified.CaptureImageDigest == ([32]byte{}) {
			return false
		}
	}
	return EqualSnapshotImage(current, certified)
}

// VerifyResumedSnapshotMachine checks that an opened bundle machine matches
// the certified snapshot-base digest, canonical state envelope, and relation
// image manifest before reclaiming an activation after restart.
func VerifyResumedSnapshotMachine(
	machine *replicatedstate.Machine,
	manifest replicatedstate.SnapshotArtifactManifest,
	certificateDigest [32]byte,
	hasCapture bool,
) error {
	cut, err := machine.Snapshot()
	if err != nil {
		return errors.Join(ErrSnapshotStageProof, err)
	}
	current, writeErr := replicatedstate.WriteSnapshotArtifact(io.Discard, cut,
		replicatedstate.SnapshotArtifactOptions{TargetChunkBytes: int(manifest.TargetChunkBytes)})
	closeErr := cut.Close()
	currentState := current.State
	if currentState.SnapshotBaseDigest != certificateDigest {
		return errors.Join(
			fmt.Errorf("%w: durable snapshot-base digest", ErrSnapshotStageProof),
			writeErr, closeErr,
		)
	}
	currentState.SnapshotBaseDigest = manifest.State.SnapshotBaseDigest
	currentEnvelope, currentErr := replicatedstate.AppendState(nil, currentState)
	expectedEnvelope, expectedErr := replicatedstate.AppendState(nil, manifest.State)
	if writeErr != nil || closeErr != nil || currentErr != nil || expectedErr != nil ||
		!bytes.Equal(currentEnvelope, expectedEnvelope) ||
		!EqualActivatedSnapshotImage(current, manifest, hasCapture) {
		return errors.Join(
			fmt.Errorf("%w: durable activation image", ErrSnapshotStageProof),
			writeErr, closeErr, currentErr, expectedErr,
		)
	}
	return nil
}

// SnapshotStageConfig holds immutable stage parameters for SnapshotStage.
type SnapshotStageConfig struct {
	RelationCount int
	Expected      replicatedstate.SnapshotArtifactManifest
	TxnLimits     durable.TxnLimits
	MaxSessions   uint64
	RetryWindow   uint16
	Ledger        SnapshotLedgerContract
}

// SnapshotStage manages the exclusive non-serving receive/activate/close
// lifecycle of one authenticated snapshot artifact.
type SnapshotStage struct {
	mu sync.Mutex

	host         SnapshotStageHost
	config       SnapshotStageConfig
	stage        *replicatedstate.SnapshotArtifactStage
	seedEnvelope []byte
	seedKey      []byte
	claim        any
	machine      *replicatedstate.Machine
	snapshotBase *pb.Snapshot
	activation   SnapshotActivationResult
	state        SnapshotStageState
}

// NewSnapshotStage constructs a SnapshotStage bound to host and stage.
func NewSnapshotStage(
	host SnapshotStageHost,
	config SnapshotStageConfig,
	stage *replicatedstate.SnapshotArtifactStage,
) *SnapshotStage {
	config.Expected = OwnedSnapshotManifest(config.Expected)
	return &SnapshotStage{
		host:   host,
		config: config,
		stage:  stage,
	}
}

// Offset returns the next expected byte offset while receiving.
func (s *SnapshotStage) Offset() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state >= SnapshotStageActivated || s.stage == nil {
		return 0
	}
	return s.stage.Offset()
}

// Receive streams artifact bytes through the underlying verifier stage.
func (s *SnapshotStage) Receive(
	r io.Reader,
	persist replicatedstate.SnapshotCursorPersistence,
) (replicatedstate.SnapshotArtifactManifest, error) {
	if s == nil {
		return replicatedstate.SnapshotArtifactManifest{}, ErrSnapshotStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != SnapshotStageReceiving || s.stage == nil {
		return replicatedstate.SnapshotArtifactManifest{}, ErrSnapshotStageClosed
	}
	return s.stage.Receive(r, persist)
}

// Activate authenticates every final table image, installs the exact snapshot
// base, and commits the exclusive claim transition via SnapshotStageHost.
func (s *SnapshotStage) Activate(staticBootstrap *pb.Snapshot) (SnapshotActivationResult, error) {
	if s == nil {
		return SnapshotActivationResult{}, ErrSnapshotStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.state {
	case SnapshotStageActivated:
		return CloneSnapshotActivationResult(s.activation), nil
	case SnapshotStageClosed:
		return SnapshotActivationResult{}, ErrSnapshotStageClosed
	}
	if s.stage == nil || s.host == nil {
		return SnapshotActivationResult{}, ErrSnapshotStageClosed
	}
	s.host.ConnectorLock()
	defer s.host.ConnectorUnlock()
	s.host.DriverLock()
	defer s.host.DriverUnlock()
	if !s.host.ActiveForActivate() {
		return SnapshotActivationResult{}, ErrSnapshotStageClosed
	}
	members, err := s.host.CheckpointMembers()
	if err != nil {
		return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, err)
	}
	if s.snapshotBase == nil {
		s.snapshotBase, err = replicatedstate.BuildSnapshotBase(s.config.Expected, staticBootstrap)
		if err != nil {
			return SnapshotActivationResult{}, err
		}
	} else {
		candidate, buildErr := replicatedstate.BuildSnapshotBase(s.config.Expected, staticBootstrap)
		if buildErr != nil || !proto.Equal(candidate, s.snapshotBase) {
			return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, buildErr)
		}
	}
	txnLog := s.host.TxnLog()
	group := s.host.CheckpointGroup()
	if s.state < SnapshotStageCandidateProved && group == nil {
		var captureTarget replicatedstate.TransitionCaptureTarget
		if capture := s.host.CaptureTable(); capture != nil {
			captureTarget = replicatedstate.TransitionCaptureTarget{
				Name:  replicatedstate.TransitionCaptureTableName,
				Table: capture,
			}
		}
		candidateOptions := ApplySnapshotLedgerOptions(s.config.Ledger, replicatedstate.Options{
			TxnLimits:               s.config.TxnLimits,
			MaxSessions:             s.config.MaxSessions,
			RetryWindow:             s.config.RetryWindow,
			TransitionCaptureTarget: captureTarget,
		})
		if s.config.RelationCount == 1 {
			_, err = s.stage.OpenCandidate(staticBootstrap, txnLog, candidateOptions)
		} else {
			_, err = s.stage.OpenCandidateBundle(staticBootstrap, txnLog, candidateOptions)
		}
		if err != nil {
			return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, err)
		}
		s.seedEnvelope = s.stage.AppendSeedEnvelope(s.seedEnvelope[:0])
		s.seedKey = s.stage.AppendSeedKey(s.seedKey[:0])
		s.state = SnapshotStageCandidateProved
	} else if s.state < SnapshotStageCandidateProved {
		s.seedKey, s.seedEnvelope, err = s.stage.AppendRecoveredSeed(
			nil, nil, group, replicatedstate.SystemTableName,
		)
		if err != nil || !group.Owns(members) {
			return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, err)
		}
		s.state = SnapshotStageCandidateProved
	}
	if len(s.seedEnvelope) == 0 || len(s.seedKey) == 0 {
		return SnapshotActivationResult{}, ErrSnapshotStageProof
	}
	seedImages := make([]durable.CheckpointGroupSeedImage, 0, len(members))
	for i := range members {
		seedImages = append(seedImages, durable.CheckpointGroupSeedImage{
			Table: members[i].Table, Generation: members[i].Table.Generation(),
		})
	}
	seed := durable.CheckpointGroupSeed{
		Applied:  s.config.Expected.State.Applied,
		Member:   replicatedstate.SystemTableName,
		Envelope: s.seedEnvelope,
		Images:   seedImages,
	}
	if group == nil {
		group, err = durable.NewSeededCheckpointGroup(
			txnLog, members, seed, durable.CheckpointGroupOptions{WALBacked: true, WALBackedAdoptExisting: true},
		)
		if err != nil || !group.Owns(members) {
			return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, err)
		}
		s.host.SetCheckpointGroup(group)
		if err = snapshotStageFault(SnapshotStageAfterGroupCreate); err != nil {
			return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, err)
		}
	}
	if s.state < SnapshotStageInstalled && group.SeedActivationPending() {
		if err = group.Seed(seed, members[0], s.config.TxnLimits, s.seedKey); err != nil {
			return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, err)
		}
		if err = snapshotStageFault(SnapshotStageAfterSeed); err != nil {
			return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, err)
		}
	}
	if s.claim == nil {
		s.claim = s.host.EnsureClaim()
	}
	if s.machine == nil {
		var machineErr error
		s.machine, machineErr = s.host.OpenMachine(s.claim, staticBootstrap)
		if machineErr != nil {
			return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, machineErr)
		}
		if err = snapshotStageFault(SnapshotStageAfterMachineOpen); err != nil {
			return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, err)
		}
	}
	publication, err := s.machine.InstallSnapshot(s.snapshotBase)
	if err != nil || publication.Applied != s.config.Expected.State.Applied ||
		publication.ReplicaSetVersion != s.config.Expected.State.ReplicaSetVersion {
		return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, err)
	}
	s.state = SnapshotStageInstalled
	if err = snapshotStageFault(SnapshotStageAfterSnapshotInstall); err != nil {
		return SnapshotActivationResult{}, errors.Join(ErrSnapshotStageProof, err)
	}
	certificate, err := replicatedstate.OpenSnapshotBase(s.snapshotBase)
	if err != nil {
		return SnapshotActivationResult{}, err
	}
	s.host.CommitActivation(s.claim, s.machine, certificate.Digest)
	result := SnapshotActivationResult{
		Claim:            s.claim,
		SnapshotBase:     s.snapshotBase,
		ArtifactManifest: s.config.Expected,
	}
	s.activation = CloneSnapshotActivationResult(result)
	s.state, s.stage = SnapshotStageActivated, nil
	return CloneSnapshotActivationResult(result), nil
}

// Close releases an unactivated snapshot stage owner.
func (s *SnapshotStage) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state >= SnapshotStageActivated {
		return nil
	}
	if s.host == nil {
		s.state = SnapshotStageClosed
		return nil
	}
	s.host.ConnectorLock()
	s.host.DriverLock()
	if !s.host.ActiveForClose() {
		s.host.DriverUnlock()
		s.host.ConnectorUnlock()
		return ErrSnapshotStageClosed
	}
	s.host.ClearClaim()
	s.state, s.stage = SnapshotStageClosed, nil
	s.host.DriverUnlock()
	s.host.ConnectorUnlock()
	return s.host.Release()
}
