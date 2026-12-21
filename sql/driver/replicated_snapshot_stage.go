package driver

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

var (
	ErrReplicatedSnapshotStageBusy   = errors.New("vibedb: replicated snapshot stage already has an owner")
	ErrReplicatedSnapshotStageClosed = errors.New("vibedb: replicated snapshot stage is closed")
	ErrReplicatedSnapshotStageProof  = errors.New("vibedb: replicated snapshot stage proof mismatch")
	replicatedSnapshotStageFaultHook func(replicatedSnapshotStageFaultPoint) error
)

type replicatedSnapshotStageFaultPoint uint8

const (
	replicatedSnapshotStageAfterGroupCreate replicatedSnapshotStageFaultPoint = iota + 1
	replicatedSnapshotStageAfterSeed
	replicatedSnapshotStageAfterMachineOpen
	replicatedSnapshotStageAfterSnapshotInstall
	// replicatedSnapshotStageAfterActivatedState is the WAL-backed cut after
	// the activated State row is written and before the root vector exists.
	replicatedSnapshotStageAfterActivatedState
)

func replicatedSnapshotStageFault(point replicatedSnapshotStageFaultPoint) error {
	if replicatedSnapshotStageFaultHook == nil {
		return nil
	}
	return replicatedSnapshotStageFaultHook(point)
}

// ResumeReplicatedSnapshotActivation reclaims an already-certified snapshot
// activation after process restart. resumed is false only while no complete
// snapshot-base transition exists, in which case the caller must resume the
// artifact stage. A completed but non-matching transition fails closed.
func (d *Database) ResumeReplicatedSnapshotActivation(
	expected ReplicatedShardStoreIdentity,
	manifest replicatedstate.SnapshotArtifactManifest,
	staticBootstrap *pb.Snapshot,
	applyOptions ReplicatedApplyOptions,
) (activation ReplicatedChildActivation, resumed bool, err error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return activation, false, err
	}
	if err := validateReplicatedApplyOptions(expected, applyOptions); err != nil {
		return activation, false, err
	}
	if d == nil || d.connector == nil {
		return activation, false, ErrDatabaseClosed
	}
	connector := d.connector
	connector.mu.Lock()
	defer connector.mu.Unlock()
	if connector.closed || connector.db == nil || connector.refs != 0 || connector.exclusive {
		return activation, false, ErrReplicatedSnapshotStageBusy
	}
	core := connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed || core.replicatedApplyClaim != nil || core.replicatedChildStageClaim != nil ||
		core.replicatedSnapshotStageClaim != nil {
		return activation, false, ErrReplicatedSnapshotStageBusy
	}
	if core.checkpointGroup == nil {
		return activation, false, nil
	}
	if core.checkpointGroup.IsWALBacked() {
		// A WAL-backed install activates in its first root vector publication;
		// the machine's State proves below that it is this artifact's.
		if !applyOptions.WALBacked {
			return activation, false, fmt.Errorf("%w: WAL-backed group under legacy apply options", ErrReplicatedSnapshotStageProof)
		}
	} else {
		seedApplied, seeded := core.checkpointGroup.SeedAppliedIndex()
		if !seeded || seedApplied != manifest.State.Applied {
			return activation, false, fmt.Errorf(
				"%w: durable seed cut %d/%d seeded=%v",
				ErrReplicatedSnapshotStageProof, seedApplied, manifest.State.Applied, seeded,
			)
		}
		if core.checkpointGroup.SeedActivationPending() {
			return activation, false, nil
		}
	}
	if core.catalog.ReplicatedShardStore == nil ||
		!core.catalog.ReplicatedShardStore.Equal(expected) ||
		core.catalog.ReplicatedApply == nil ||
		manifest.State.Binding != replicatedStateBindingAt(expected, applyOptions.Placement.Range) ||
		!equalWALBaseManifestShape(manifest, expected) {
		return activation, false, fmt.Errorf("%w: durable activation identity", ErrReplicatedSnapshotStageProof)
	}
	if err := core.settleCatalogLocked(); err != nil {
		return activation, false, err
	}
	table := core.tables[expected.UserTable]
	if table == nil || table.collection == nil || core.replicatedApplyTable == nil {
		return activation, false, fmt.Errorf("%w: durable activation tables", ErrReplicatedSnapshotStageProof)
	}
	members, err := replicatedApplyCheckpointMembers(expected, core)
	if err != nil || !core.checkpointGroup.Owns(members) {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	identity, err := core.prepareReplicatedApplyStorageLocked(expected, applyOptions, nil)
	if err != nil {
		return activation, false, err
	}
	snapshotBase, err := replicatedstate.BuildSnapshotBase(manifest, staticBootstrap)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	certificate, err := replicatedstate.OpenSnapshotBase(snapshotBase)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	claim := &ReplicatedApply{owner: connector, database: core, table: table,
		identity: identity, exclusiveConnector: true}
	relations, err := replicatedApplyRelations(expected, identity, core, claim)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	machine, err := replicatedstate.OpenBundle(
		replicatedStateBindingAt(expected, applyOptions.Placement.Range), staticBootstrap,
		replicatedstate.TableTarget{Table: core.replicatedApplyTable,
			Validation: replicatedstate.ValidationOpaqueBinary,
			Limits:     replicatedStateTableLimits(identity.SystemLimits)},
		relations, core.txnLog, claim.servingMachineOptions(expected),
	)
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	cut, err := machine.Snapshot()
	if err != nil {
		return activation, false, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	current, writeErr := replicatedstate.WriteSnapshotArtifact(io.Discard, cut,
		replicatedstate.SnapshotArtifactOptions{TargetChunkBytes: int(manifest.TargetChunkBytes)})
	closeErr := cut.Close()
	currentState := current.State
	if currentState.SnapshotBaseDigest != certificate.Digest {
		return activation, false, errors.Join(
			fmt.Errorf("%w: durable snapshot-base digest", ErrReplicatedSnapshotStageProof),
			writeErr, closeErr,
		)
	}
	currentState.SnapshotBaseDigest = manifest.State.SnapshotBaseDigest
	currentEnvelope, currentErr := replicatedstate.AppendState(nil, currentState)
	expectedEnvelope, expectedErr := replicatedstate.AppendState(nil, manifest.State)
	if writeErr != nil || closeErr != nil || currentErr != nil || expectedErr != nil ||
		!bytes.Equal(currentEnvelope, expectedEnvelope) ||
		!equalReplicatedActivatedSnapshotImage(current, manifest, core.replicatedCaptureTable != nil) {
		return activation, false, errors.Join(
			fmt.Errorf("%w: durable activation image", ErrReplicatedSnapshotStageProof),
			writeErr, closeErr, currentErr, expectedErr,
		)
	}
	claim.machine = machine
	claim.activationBasePending = certificate.Digest
	core.replicatedApplyClaim = claim
	core.replicatedSeedPending = true
	connector.exclusive = true
	connector.refs++
	return ReplicatedChildActivation{Apply: claim, ApplyIdentity: identity,
		SnapshotBase: snapshotBase, ArtifactManifest: ownedReplicatedSnapshotManifest(manifest)}, true, nil
}

// ReplicatedSnapshotStage is the exclusive non-serving owner of an empty
// replica while one authenticated snapshot artifact is written directly into
// its final hidden and dense relation tables. Artifact memory is bounded by the
// replicated-state verifier; no complete artifact copy is retained here.
type replicatedSnapshotStageState uint8

const (
	snapshotStageReceiving replicatedSnapshotStageState = iota
	snapshotStageCandidateProved
	snapshotStageInstalled
	snapshotStageActivated
	snapshotStageClosed
)

type ReplicatedSnapshotStage struct {
	mu sync.Mutex

	owner        *dbConnector
	database     *database
	table        *table
	base         ReplicatedShardStoreIdentity
	identity     ReplicatedApplyIdentity
	expected     replicatedstate.SnapshotArtifactManifest
	stage        *replicatedstate.SnapshotArtifactStage
	seedEnvelope []byte
	seedKey      []byte
	claim        *ReplicatedApply
	machine      *replicatedstate.Machine
	snapshotBase *pb.Snapshot
	activation   ReplicatedChildActivation
	state        replicatedSnapshotStageState
	// walBacked installs into the WAL-backed lane: activation is the one
	// publication of the group's first root vector at the artifact's cut.
	walBacked bool
}

// OpenReplicatedSnapshotStage creates or resumes the sole non-serving snapshot
// receiver. A durable apply descriptor may already exist only through the
// explicit child/snapshot-stage recovery open policy; ordinary SQL/apply opens
// remain fail-closed until Activate installs the exact immutable snapshot base.
func (d *Database) OpenReplicatedSnapshotStage(
	expected ReplicatedShardStoreIdentity,
	manifest replicatedstate.SnapshotArtifactManifest,
	persistedCursor []byte,
	applyOptions ReplicatedApplyOptions,
	stageOptions replicatedstate.SnapshotArtifactStageOptions,
) (*ReplicatedSnapshotStage, ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(expected, applyOptions); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if !equalWALBaseManifestShape(manifest, expected) ||
		manifest.State.Binding != replicatedStateBindingAt(expected, applyOptions.Placement.Range) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageProof
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	applyOptions.Placement = ownedReplicatedPlacementProfile(applyOptions.Placement)
	if d == nil || d.connector == nil {
		return nil, ReplicatedApplyIdentity{}, ErrDatabaseClosed
	}
	connector := d.connector
	connector.mu.Lock()
	defer connector.mu.Unlock()
	if connector.closed || connector.db == nil {
		return nil, ReplicatedApplyIdentity{}, ErrDatabaseClosed
	}
	if connector.refs != 0 || connector.exclusive {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageBusy
	}
	core := connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed || core.replicatedApplyClaim != nil ||
		core.replicatedChildStageClaim != nil || core.replicatedSnapshotStageClaim != nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageBusy
	}
	if core.catalog.ReplicatedShardStore == nil ||
		!core.catalog.ReplicatedShardStore.Equal(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	if err := core.settleCatalogLocked(); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if core.txnLog == nil || core.txnLog.Options() != expectedTxnLogOptions(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	t := core.tables[expected.UserTable]
	if t == nil || t.collection == nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	if core.catalog.ReplicatedApply == nil {
		for ordinal := range expected.Relations {
			table := core.tables[expected.Relations[ordinal].Table]
			if table == nil || table.collection == nil || table.collection.Len() != 0 {
				return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageProof
			}
		}
		if len(persistedCursor) != 0 {
			return nil, ReplicatedApplyIdentity{}, ErrReplicatedSnapshotStageProof
		}
	}
	if core.checkpointGroup != nil {
		cursor, cursorErr := replicatedstate.OpenSnapshotArtifactCursor(persistedCursor)
		members, membersErr := replicatedApplyCheckpointMembers(expected, core)
		offset := cursor.Offset()
		owns := membersErr == nil && core.checkpointGroup.Owns(members)
		footerOffset, footerBound := uint64(0), manifest.EncodedBytes >= replicatedstate.SnapshotArtifactFooterBytes
		if footerBound {
			footerOffset = manifest.EncodedBytes - replicatedstate.SnapshotArtifactFooterBytes
		}
		if !footerBound || cursorErr != nil || membersErr != nil || offset != footerOffset || !owns {
			return nil, ReplicatedApplyIdentity{}, errors.Join(
				fmt.Errorf("%w: resumed cursor %d/%d group-owned=%v",
					ErrReplicatedSnapshotStageProof, offset, manifest.EncodedBytes, owns),
				cursorErr, membersErr,
			)
		}
	}
	identity, err := core.prepareReplicatedApplyStorageLocked(expected, applyOptions, nil)
	if err != nil {
		return nil, identity, err
	}
	if core.replicatedApplyTable == nil {
		return nil, identity, ErrReplicatedApplyMismatch
	}
	if manifest.CaptureRows > 0 && core.replicatedCaptureTable == nil {
		if _, err := core.ensureReplicatedCaptureStorageLocked(); err != nil {
			return nil, identity, err
		}
	}
	validatorClaim := &ReplicatedApply{owner: connector, database: core, table: t, identity: identity}
	relations, err := replicatedApplyRelations(expected, identity, core, validatorClaim)
	if err != nil {
		return nil, identity, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	if core.replicatedCaptureTable != nil {
		stageOptions.Capture = replicatedstate.TableTarget{
			Table:      core.replicatedCaptureTable,
			Validation: replicatedstate.ValidationOpaqueBinary,
			Limits: replicatedstate.TableLimits{
				MaxKeyBytes:          core.replicatedCaptureTable.MaxKeyBytes(),
				MaxDocumentBytes:     core.replicatedCaptureTable.MaxDocumentBytes(),
				MaxDistinctMutations: core.replicatedCaptureTable.MaxBatchDocuments(),
				MaxBatchBytes:        core.replicatedCaptureTable.MaxBatchBytes(),
			},
		}
	}
	systemTarget := replicatedstate.TableTarget{
		Table:      core.replicatedApplyTable,
		Validation: replicatedstate.ValidationOpaqueBinary,
		Limits:     replicatedStateTableLimits(identity.SystemLimits),
	}
	var stage *replicatedstate.SnapshotArtifactStage
	if expected.RelationCount == 1 {
		stageOptions.LocalIndexes = relations[0].LocalIndexes
		stage, err = replicatedstate.NewSnapshotArtifactStageWithOptions(
			manifest, systemTarget, relations[0].Target, persistedCursor, stageOptions,
		)
	} else {
		stage, err = replicatedstate.NewBundleSnapshotArtifactStageWithOptions(
			manifest, systemTarget, relations, persistedCursor, stageOptions,
		)
	}
	if err != nil {
		return nil, identity, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	manifest = ownedReplicatedSnapshotManifest(manifest)
	claim := &ReplicatedSnapshotStage{owner: connector, database: core, table: t,
		base: expected, identity: identity,
		expected: manifest, stage: stage, walBacked: applyOptions.WALBacked}
	core.replicatedSnapshotStageClaim = claim
	core.replicatedSeedPending = true
	connector.exclusive = true
	connector.refs++
	return claim, identity, nil
}

func ownedReplicatedSnapshotManifest(
	manifest replicatedstate.SnapshotArtifactManifest,
) replicatedstate.SnapshotArtifactManifest {
	return manifest.Clone()
}

func equalReplicatedSnapshotImage(
	left, right replicatedstate.SnapshotArtifactManifest,
) bool {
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

// A compact singleton seed certifies the fresh user image before its one
// imported State row is materialized. Its authenticated grammar requires
// SystemRows=0; a streamed export of the activated image must contain exactly
// that one row. Similarly, a non-streamed bundle certificate without a
// materialized capture member represents that absent capture as zero rows plus
// a zero CaptureImageDigest, whereas a streamed export always authenticates an
// empty/absent capture with EmptyCaptureImageDigest. All other image fields
// remain exact, and the caller separately compares the canonical State against
// the authenticated snapshot base.
func equalReplicatedActivatedSnapshotImage(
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
	return equalReplicatedSnapshotImage(current, certified)
}

func (s *ReplicatedSnapshotStage) Offset() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state >= snapshotStageActivated || s.stage == nil {
		return 0
	}
	return s.stage.Offset()
}

func (s *ReplicatedSnapshotStage) Receive(
	r io.Reader,
	persist replicatedstate.SnapshotCursorPersistence,
) (replicatedstate.SnapshotArtifactManifest, error) {
	if s == nil {
		return replicatedstate.SnapshotArtifactManifest{}, ErrReplicatedSnapshotStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != snapshotStageReceiving || s.stage == nil {
		return replicatedstate.SnapshotArtifactManifest{}, ErrReplicatedSnapshotStageClosed
	}
	return s.stage.Receive(r, persist)
}

// Activate authenticates every final table image, installs the exact
// snapshot base, and transfers the exclusive stage to ReplicatedApply. It does
// not create a WAL, mint a node incarnation, join multiraft, promote the
// learner, or grant serving authority.
func (s *ReplicatedSnapshotStage) Activate(
	staticBootstrap *pb.Snapshot,
) (ReplicatedChildActivation, error) {
	if s == nil {
		return ReplicatedChildActivation{}, ErrReplicatedSnapshotStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.state {
	case snapshotStageActivated:
		return ownedReplicatedSnapshotActivation(s.activation), nil
	case snapshotStageClosed:
		return ReplicatedChildActivation{}, ErrReplicatedSnapshotStageClosed
	}
	if s.stage == nil || s.owner == nil || s.database == nil {
		return ReplicatedChildActivation{}, ErrReplicatedSnapshotStageClosed
	}
	connector, core := s.owner, s.database
	connector.mu.Lock()
	defer connector.mu.Unlock()
	core.mu.Lock()
	defer core.mu.Unlock()
	if connector.closed || connector.db != core || !connector.exclusive || connector.refs != 1 ||
		core.closed || core.replicatedSnapshotStageClaim != s || core.replicatedApplyClaim != nil {
		return ReplicatedChildActivation{}, ErrReplicatedSnapshotStageClosed
	}
	members, err := replicatedApplyCheckpointMembers(s.base, core)
	if err != nil {
		return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	if s.snapshotBase == nil {
		s.snapshotBase, err = replicatedstate.BuildSnapshotBase(s.expected, staticBootstrap)
		if err != nil {
			return ReplicatedChildActivation{}, err
		}
	} else {
		candidate, buildErr := replicatedstate.BuildSnapshotBase(s.expected, staticBootstrap)
		if buildErr != nil || !proto.Equal(candidate, s.snapshotBase) {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, buildErr)
		}
	}
	if s.state < snapshotStageCandidateProved && core.checkpointGroup == nil {
		var captureTarget replicatedstate.TransitionCaptureTarget
		if core.replicatedCaptureTable != nil {
			captureTarget = replicatedstate.TransitionCaptureTarget{
				Name:  replicatedstate.TransitionCaptureTableName,
				Table: core.replicatedCaptureTable,
			}
		}
		candidateOptions := replicatedSnapshotLedgerOptions(s.identity, replicatedstate.Options{
			TxnLimits: s.identity.TxnLimits, MaxSessions: s.identity.MaxSessions,
			RetryWindow:             s.identity.RetryWindow,
			TransitionCaptureTarget: captureTarget,
		})
		if s.base.RelationCount == 1 {
			_, err = s.stage.OpenCandidate(staticBootstrap, core.txnLog, candidateOptions)
		} else {
			_, err = s.stage.OpenCandidateBundle(staticBootstrap, core.txnLog, candidateOptions)
		}
		if err != nil {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
		}
		if s.walBacked {
			s.seedKey, s.seedEnvelope, err = s.stage.WriteActivatedState(s.snapshotBase)
			if err != nil {
				return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
			}
			if err = replicatedSnapshotStageFault(replicatedSnapshotStageAfterActivatedState); err != nil {
				return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
			}
		} else {
			s.seedEnvelope = s.stage.AppendSeedEnvelope(s.seedEnvelope[:0])
			s.seedKey = s.stage.AppendSeedKey(s.seedKey[:0])
		}
		s.state = snapshotStageCandidateProved
	} else if s.state < snapshotStageCandidateProved && core.checkpointGroup.IsWALBacked() {
		if !s.walBacked {
			return ReplicatedChildActivation{}, fmt.Errorf("%w: WAL-backed group under a legacy stage", ErrReplicatedSnapshotStageProof)
		}
		s.seedKey, s.seedEnvelope, err = s.stage.AppendRecoveredActivatedState(nil, nil, s.snapshotBase)
		if err != nil || !core.checkpointGroup.Owns(members) {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
		}
		s.state = snapshotStageCandidateProved
	} else if s.state < snapshotStageCandidateProved {
		s.seedKey, s.seedEnvelope, err = s.stage.AppendRecoveredSeed(
			nil, nil, core.checkpointGroup, replicatedstate.SystemTableName,
		)
		if err != nil || !core.checkpointGroup.Owns(members) {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
		}
		s.state = snapshotStageCandidateProved
	}
	if len(s.seedEnvelope) == 0 || len(s.seedKey) == 0 {
		return ReplicatedChildActivation{}, ErrReplicatedSnapshotStageProof
	}
	seedImages := make([]durable.CheckpointGroupSeedImage, 0, len(members))
	for i := range members {
		seedImages = append(seedImages, durable.CheckpointGroupSeedImage{
			Table: members[i].Table, Generation: members[i].Table.Generation(),
		})
	}
	seed := durable.CheckpointGroupSeed{
		Applied: s.expected.State.Applied, Member: replicatedstate.SystemTableName,
		Envelope: s.seedEnvelope,
		Images:   seedImages,
	}
	if core.checkpointGroup == nil {
		groupOptions := durable.CheckpointGroupOptions{}
		if s.walBacked {
			groupOptions = durable.CheckpointGroupOptions{
				WALBacked: true, WALBackedAdoptExisting: true, OverlaySlotGeometry: true,
			}
		}
		core.checkpointGroup, err = durable.NewSeededCheckpointGroup(
			core.txnLog, members, seed, groupOptions,
		)
		if err != nil || !core.checkpointGroup.Owns(members) {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
		}
		if err = replicatedSnapshotStageFault(replicatedSnapshotStageAfterGroupCreate); err != nil {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
		}
	}
	if s.state < snapshotStageInstalled && core.checkpointGroup.SeedActivationPending() {
		if err = core.checkpointGroup.Seed(seed, members[0], s.identity.TxnLimits, s.seedKey); err != nil {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
		}
		if err = replicatedSnapshotStageFault(replicatedSnapshotStageAfterSeed); err != nil {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
		}
	}
	if s.claim == nil {
		s.claim = &ReplicatedApply{owner: connector, database: core, table: s.table,
			identity: s.identity, exclusiveConnector: true}
	}
	if s.machine == nil {
		relations, relationErr := replicatedApplyRelations(s.base, s.identity, core, s.claim)
		if relationErr != nil {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, relationErr)
		}
		s.machine, err = replicatedstate.OpenBundle(
			replicatedStateBindingAt(s.base, s.identity.Placement.Range), staticBootstrap,
			replicatedstate.TableTarget{
				Table:      core.replicatedApplyTable,
				Validation: replicatedstate.ValidationOpaqueBinary,
				Limits:     replicatedStateTableLimits(s.identity.SystemLimits),
			},
			relations,
			core.txnLog, s.claim.servingMachineOptions(s.base),
		)
		if err != nil {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
		}
		if err = replicatedSnapshotStageFault(replicatedSnapshotStageAfterMachineOpen); err != nil {
			return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
		}
	}
	publication, err := s.machine.InstallSnapshot(s.snapshotBase)
	if err != nil || publication.Applied != s.expected.State.Applied ||
		publication.ReplicaSetVersion != s.expected.State.ReplicaSetVersion {
		return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	s.state = snapshotStageInstalled
	if err = replicatedSnapshotStageFault(replicatedSnapshotStageAfterSnapshotInstall); err != nil {
		return ReplicatedChildActivation{}, errors.Join(ErrReplicatedSnapshotStageProof, err)
	}
	certificate, err := replicatedstate.OpenSnapshotBase(s.snapshotBase)
	if err != nil {
		return ReplicatedChildActivation{}, err
	}
	s.claim.machine = s.machine
	s.claim.activationBasePending = certificate.Digest
	core.replicatedSnapshotStageClaim = nil
	core.replicatedApplyClaim = s.claim
	core.replicatedSeedPending = true
	result := ReplicatedChildActivation{Apply: s.claim, ApplyIdentity: s.identity,
		SnapshotBase: s.snapshotBase, ArtifactManifest: s.expected}
	s.activation = ownedReplicatedSnapshotActivation(result)
	s.state, s.stage = snapshotStageActivated, nil
	return ownedReplicatedSnapshotActivation(result), nil
}

func ownedReplicatedSnapshotActivation(
	activation ReplicatedChildActivation,
) ReplicatedChildActivation {
	activation.ArtifactManifest = ownedReplicatedSnapshotManifest(activation.ArtifactManifest)
	if activation.SnapshotBase != nil {
		activation.SnapshotBase = proto.Clone(activation.SnapshotBase).(*pb.Snapshot)
	}
	return activation
}

func (s *ReplicatedSnapshotStage) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state >= snapshotStageActivated {
		return nil
	}
	connector, core := s.owner, s.database
	if connector == nil || core == nil {
		s.state = snapshotStageClosed
		return nil
	}
	connector.mu.Lock()
	core.mu.Lock()
	if core.replicatedSnapshotStageClaim != s || !connector.exclusive {
		core.mu.Unlock()
		connector.mu.Unlock()
		return ErrReplicatedSnapshotStageClosed
	}
	core.replicatedSnapshotStageClaim = nil
	connector.exclusive = false
	s.state, s.stage = snapshotStageClosed, nil
	core.mu.Unlock()
	connector.mu.Unlock()
	return connector.release()
}

// hasExactRootVector reports whether the data directory holds a WAL-backed
// group's root vector. Beside a snapshot target it means the install already
// activated: the vector is its one activation step, so the target reopens
// as an ordinary WAL-backed group.
func (d *database) hasExactRootVector() bool {
	_, err := os.Lstat(filepath.Join(d.dataDir, durable.ExactRootVectorFilename))
	return err == nil
}
