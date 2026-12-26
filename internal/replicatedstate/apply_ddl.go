package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"math"
)

// errSchemaTransitionDeferred is preallocated so a held source machine can be
// polled without allocating. It satisfies both ErrSchemaTransitionPending and
// raftmodel.ErrApplyDeferred.
var errSchemaTransitionDeferred = fmt.Errorf("%w: %w", ErrSchemaTransitionPending, raftmodel.ErrApplyDeferred)

// deferrableAfterSchemaTransition reports whether a fenced source may defer,
// rather than refuse, the next committed entry; the activated target then
// applies it at the same index. Two kinds of normal entry qualify, right after
// the applied transition. One without a command (a new leader's empty entry or
// a clock tick) carries no replicated intent the source could misjudge. A
// further schema transition is another copy of the applied one, proposed again
// because its proposer could not see it commit; the target refuses it, as it
// cites the old schema. Every other entry still fails as
// ErrSchemaTransitionPending.
func (m *Machine) deferrableAfterSchemaTransition(meta raftmodel.ApplyMeta, data []byte) bool {
	return m.schemaTransitioned && m.poisonError() == nil && (len(data) == 0 || IsSchemaTransition(data)) &&
		meta.Type == pb.EntryNormal && meta.Term != 0 && meta.Term != math.MaxUint64 &&
		meta.Term >= m.state.LastTerm && m.state.LastKind == RecordSchema &&
		m.state.Applied != math.MaxUint64 && meta.Index == m.state.Applied+1
}

// ApplyNormal implements raftmodel.StateMachine.

func (m *Machine) ApplyConfiguration(meta raftmodel.ApplyMeta, conf *pb.ConfState) (raftmodel.Publication, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return raftmodel.Publication{}, err
	}
	if (meta.Type != pb.EntryConfChange && meta.Type != pb.EntryConfChangeV2) ||
		meta.Term == 0 || meta.Term == math.MaxUint64 {
		return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: invalid configuration metadata", ErrApplySequence))
	}
	if err := raftmodel.ValidateConfState(conf, meta.Index); err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	digest, err := configurationEntryDigest(meta, conf)
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	replay, err := m.checkTransition(meta, RecordConfiguration, digest)
	if err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	if replay {
		if !proto.Equal(m.state.ConfState, conf) {
			return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: replay ConfState mismatch", ErrApplySequence))
		}
		return clonePublication(m.publication), nil
	}
	next := m.nextState(meta, RecordConfiguration, digest)
	next.ConfState = cloneConfState(conf)
	next.ReplicaSetVersion = meta.Index
	if err := m.persistTransition(next, nil, commandPlan{}); err != nil {
		return raftmodel.Publication{}, m.fail(err)
	}
	if err := m.drainRetiredCaptureStepLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	return clonePublication(m.publication), nil
}

// InstallSnapshot implements raftmodel.StateMachine. The index-one bootstrap
// initializes an empty store. A newer certificate may only bind an already
// staged, fully validated candidate at the exact same publication; table
// rows are never carried or rewritten through Raft snapshot data.
func (m *Machine) InstallSnapshot(snapshot *pb.Snapshot) (raftmodel.Publication, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkUsable(); err != nil {
		return raftmodel.Publication{}, err
	}
	encoded, digest, bootstrapErr := validateBootstrap(snapshot)
	if bootstrapErr == nil && digest == m.bootstrapDigest && bytes.Equal(encoded, m.bootstrap) {
		if m.initialized {
			if m.state.Applied == 1 && m.state.LastKind == RecordStaticSnapshot &&
				m.state.LastTerm == 1 && m.state.LastEntryDigest == m.bootstrapDigest &&
				m.state.SnapshotBaseDigest == m.bootstrapDigest &&
				proto.Equal(m.state.ConfState, snapshot.GetMetadata().GetConfState()) {
				return clonePublication(m.publication), nil
			}
			return raftmodel.Publication{}, m.fail(ErrStaticSnapshotOnly)
		}
		next := State{
			Binding: m.binding, Applied: 1, LastTerm: 1,
			LastKind: RecordStaticSnapshot, LastEntryType: pb.EntryNormal,
			LastEntryDigest: m.bootstrapDigest, DataChainDigest: m.state.DataChainDigest,
			ApplyContractDigest: m.applyContract,
			ConfState:           cloneConfState(snapshot.GetMetadata().GetConfState()),
			ReplicaSetVersion:   1, BootstrapDigest: m.bootstrapDigest,
			SnapshotBaseDigest: m.bootstrapDigest, ContentApplied: 1,
		}
		if err := m.persistTransition(next, nil, commandPlan{}); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		m.retiredTransactions.reset(nil)
		return clonePublication(m.publication), nil
	}

	certificate, certificateErr := OpenSnapshotBase(snapshot)
	if certificateErr != nil {
		return raftmodel.Publication{}, m.fail(errors.Join(ErrStaticSnapshotOnly, certificateErr))
	}
	certBootstrap, certBootstrapDigest, err := validateBootstrap(certificate.StaticBootstrap)
	if err != nil || certBootstrapDigest != m.bootstrapDigest ||
		!bytes.Equal(certBootstrap, m.bootstrap) || !m.initialized ||
		certificate.Manifest.State.Binding != m.binding ||
		certificate.Manifest.State.BootstrapDigest != m.bootstrapDigest ||
		!equalStateExceptSnapshotBaseDigest(certificate.Manifest.State, m.state) {
		certified := certificate.Manifest.State
		return raftmodel.Publication{}, m.fail(fmt.Errorf(
			"%w: applied state: checkpoint at index %d term %d schema %d, replica at index %d term %d schema %d", ErrSnapshotBase,
			certified.Applied, certified.LastTerm, certified.Binding.SchemaGeneration,
			m.state.Applied, m.state.LastTerm, m.state.Binding.SchemaGeneration))
	}
	if certificate.Manifest.Bundle {
		if !m.bundleSnapshotManifestMatches(certificate.Manifest) {
			return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: tables or row counts", ErrSnapshotBase))
		}
	} else if len(m.relations) != 1 ||
		!bytes.Equal(certificate.Manifest.UserTable, []byte(m.userName)) ||
		certificate.Manifest.UserRows != m.user.Table.Len() {
		return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: table or row count", ErrSnapshotBase))
	}
	// A schema build and its cleanup write the capture table on each replica
	// without a log entry, so its rows can change while Applied stays at the
	// base. They are only compared until the base is bound.
	if m.state.SnapshotBaseDigest != certificate.Digest {
		if err := m.verifySnapshotBaseCapture(certificate.Manifest); err != nil {
			return raftmodel.Publication{}, m.fail(fmt.Errorf("capture rows: %w", err))
		}
	}
	imageDigest, imageErr := m.snapshotBaseImageDigest()
	if imageErr != nil || certificate.Manifest.ImageDigest != imageDigest {
		return raftmodel.Publication{}, m.fail(errors.Join(fmt.Errorf("%w: table rows", ErrSnapshotBase), imageErr))
	}
	switch m.state.SnapshotBaseDigest {
	case certificate.Digest:
		return clonePublication(m.publication), nil
	case certificate.Manifest.State.SnapshotBaseDigest:
		next := cloneState(m.state)
		next.SnapshotBaseDigest = certificate.Digest
		if err := m.persistTransition(next, nil, commandPlan{}); err != nil {
			return raftmodel.Publication{}, m.fail(err)
		}
		m.resetBeforeImages()
		return clonePublication(m.publication), nil
	default:
		return raftmodel.Publication{}, m.fail(fmt.Errorf("%w: previous checkpoint", ErrSnapshotBase))
	}
}

func (m *Machine) verifySnapshotBaseCapture(manifest SnapshotArtifactManifest) error {
	capture := m.reservedCaptureTarget.Table
	if capture == nil {
		wantDigest := snapshotArtifactEmptyCaptureImageDigest()
		if manifest.Bundle && manifest.TargetChunkBytes == 0 {
			wantDigest = [sha256.Size]byte{}
		}
		if manifest.CaptureRows != 0 || manifest.CaptureImageDigest != wantDigest {
			return ErrSnapshotBase
		}
		return nil
	}
	if manifest.CaptureImageDigest == ([sha256.Size]byte{}) {
		return ErrSnapshotBase
	}
	snapshot, err := capture.Snapshot()
	if err != nil {
		return err
	}
	rows := snapshot.Len()
	digest, digestErr := snapshotArtifactOpaqueImageDigest(snapshot)
	closeErr := snapshot.Close()
	if digestErr != nil || closeErr != nil || rows != manifest.CaptureRows ||
		digest != manifest.CaptureImageDigest {
		return errors.Join(ErrSnapshotBase, digestErr, closeErr)
	}
	return nil
}

func (m *Machine) snapshotBaseImageDigest() ([32]byte, error) {
	if m == nil || m.user.Table == nil {
		return [32]byte{}, ErrSnapshotBase
	}
	if m.openedImageApplied == m.state.Applied && m.openedBundleImageCurrent() {
		return m.openedImageDigest, nil
	}
	if len(m.relations) == 1 {
		currentGeneration := m.user.Table.Generation()
		snapshot, err := m.user.Table.Snapshot()
		if err != nil {
			return [32]byte{}, err
		}
		generation := snapshot.Generation()
		digest, scanErr := canonicalImageDigest(
			m.userName, m.user.Validation, m.user.ValidationDigest,
			m.user.Validator, snapshot, nil,
		)
		closeErr := snapshot.Close()
		if scanErr != nil || closeErr != nil || generation == 0 ||
			m.user.Table.Generation() != generation || currentGeneration != generation {
			return [32]byte{}, errors.Join(ErrInconsistentSnapshot, scanErr, closeErr)
		}
		m.openedImageDigest = digest
		m.openedImageApplied = m.state.Applied
		m.openedImageGeneration = generation
		m.relations[0].openedImage = digest
		m.relations[0].openedApplied = m.state.Applied
		m.relations[0].openedGen = generation
		return digest, nil
	}
	cut, err := durable.SnapshotTables(m.members)
	if err != nil {
		return [32]byte{}, err
	}
	relationImages := make([]SnapshotArtifactRelation, len(m.relations))
	var relationGenerations [replication.MaxRelationsPerBundle]uint64
	var scanErr error
	for i := range m.relations {
		relation := &m.relations[i]
		snapshot, ok := cut.Table(relation.name)
		if !ok || snapshot == nil || snapshot.Generation() == 0 {
			scanErr = ErrInconsistentSnapshot
			break
		}
		digest, digestErr := canonicalImageDigest(
			relation.name, relation.target.Validation, relation.target.ValidationDigest,
			relation.target.Validator, snapshot, nil,
		)
		if digestErr != nil {
			scanErr = digestErr
			break
		}
		relationImages[i] = SnapshotArtifactRelation{
			Relation: relation.id, Kind: relation.kind,
			Table: []byte(relation.name), Rows: snapshot.Len(), ImageDigest: digest,
		}
		relationGenerations[i] = snapshot.Generation()
	}
	closeErr := cut.Close()
	if scanErr != nil || closeErr != nil {
		return [32]byte{}, errors.Join(ErrInconsistentSnapshot, scanErr, closeErr)
	}
	digest := canonicalBundleImageDigest(relationImages)
	for i := range m.relations {
		m.relations[i].openedImage = relationImages[i].ImageDigest
		m.relations[i].openedGen = relationGenerations[i]
		m.relations[i].openedApplied = m.state.Applied
	}
	m.openedImageDigest = digest
	m.openedImageApplied = m.state.Applied
	m.openedImageGeneration = m.relations[0].openedGen
	return digest, nil
}

func (m *Machine) bundleSnapshotManifestMatches(manifest SnapshotArtifactManifest) bool {
	if !manifest.Bundle || manifest.RelationManifestDigest != m.manifestDigest ||
		len(manifest.Relations) != len(m.relations) || len(m.relations) == 0 ||
		!bytes.Equal(manifest.UserTable, []byte(m.relations[0].name)) {
		return false
	}
	var rows uint64
	for i := range m.relations {
		want := &m.relations[i]
		got := &manifest.Relations[i]
		if got.Relation != want.id || got.Kind != want.kind ||
			!bytes.Equal(got.Table, []byte(want.name)) ||
			got.Rows != want.target.Table.Len() || rows > math.MaxUint64-got.Rows {
			return false
		}
		rows += got.Rows
	}
	return rows == manifest.UserRows &&
		manifest.SystemRows == m.system.Table.Len()
}

// AdmitCommand performs the complete non-reserving pre-proposal check.
// Serving remains forbidden because a successful return does not reserve the
// proved storage for the future committed entry. It is AdmitCommandAt with no
