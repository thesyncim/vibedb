package clusterdriver

import (
	"errors"
	"io"
	"sync"

	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

var (
	ErrReplicatedChildStageBusy   = errors.New("vibedb: replicated child stage already has an owner")
	ErrReplicatedChildStageClosed = errors.New("vibedb: replicated child stage is closed")
	ErrReplicatedChildStageProof  = errors.New("vibedb: replicated child stage proof mismatch")
)

// ReplicatedChildStage is the exclusive, non-serving SQL ownership claim used
// while one split child is streamed directly into its final user table.
type ReplicatedChildStage struct {
	mu sync.Mutex

	owner    sqldriver.ConnectorHost
	database sqldriver.DriverStoreOps
	table    sqldriver.TableHost
	base     ReplicatedShardStoreIdentity
	options  ReplicatedApplyOptions
	stage    *replstore.ChildStage
	owned    replstore.KeyRange
	closed   bool
}

// ReplicatedChildActivation is the no-copy handoff from a sealed child stage
// to normal SQL replicated apply.
type ReplicatedChildActivation struct {
	Apply            *ReplicatedApply
	ApplyIdentity    ReplicatedApplyIdentity
	SnapshotBase     *pb.Snapshot
	ArtifactManifest replstore.SnapshotArtifactManifest
}

// OpenReplicatedChildStage exclusively claims the already-bound final user
// table for one exact child artifact.
func (d *Database) OpenReplicatedChildStage(
	expected ReplicatedShardStoreIdentity,
	partitioner *replstore.Partitioner,
	artifact replstore.ChildArtifactManifest,
	persistedCursor []byte,
	applyOptions ReplicatedApplyOptions,
	stageOptions replstore.ChildStageOptions,
) (*ReplicatedChildStage, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, err
	}
	if err := validateReplicatedApplyOptions(expected, applyOptions); err != nil {
		return nil, err
	}
	if err := validateReplicatedChildArtifactProfile(
		expected, partitioner, artifact, applyOptions,
	); err != nil {
		return nil, err
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	applyOptions.Placement = ownedReplicatedPlacementProfile(applyOptions.Placement)
	if d.ConnectorHost() == nil {
		return nil, sqldriver.ErrDatabaseClosed
	}
	claim := &ReplicatedChildStage{base: expected, options: applyOptions}
	adapter := &childStageOpenHostAdapter{
		d:            d,
		applyOptions: applyOptions,
		claim:        claim,
	}
	if err := replstore.OpenChildStage(adapter, toRSIdentity(expected), partitioner, artifact, persistedCursor, stageOptions); err != nil {
		return nil, err
	}
	return claim, nil
}

func validateReplicatedChildArtifactProfile(
	expected ReplicatedShardStoreIdentity,
	partitioner *replstore.Partitioner,
	artifact replstore.ChildArtifactManifest,
	options ReplicatedApplyOptions,
) error {
	return replstore.ValidateChildArtifactProfile(
		toRSIdentity(expected),
		partitioner,
		artifact,
		options.Placement.ShardKeys,
		options.Placement.Range,
		ErrReplicatedChildStageProof,
		func() error {
			return validateReplicatedSplitRelations(expected, partitioner, ErrReplicatedChildStageProof)
		},
	)
}

func expectedTxnLogOptions(expected ReplicatedShardStoreIdentity) durable.TxnLogOptions {
	return replstore.ExpectedTxnLogOptions(toRSIdentity(expected))
}

// Cursor returns the detached current durable stage cursor.
func (s *ReplicatedChildStage) Cursor() (replstore.ChildStageCursor, bool) {
	if s == nil {
		return replstore.ChildStageCursor{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.stage == nil {
		return replstore.ChildStageCursor{}, false
	}
	return s.stage.Cursor()
}

// ArtifactComplete reports whether the complete artifact has entered tail catch-up.
func (s *ReplicatedChildStage) ArtifactComplete() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && s.stage != nil && s.stage.ArtifactComplete()
}

// ReceiveArtifact streams verified child chunks directly into the final user table.
func (s *ReplicatedChildStage) ReceiveArtifact(
	r io.Reader,
	persist replstore.ChildStageCursorPersistence,
) (replstore.ChildArtifactManifest, error) {
	if s == nil {
		return replstore.ChildArtifactManifest{}, ErrReplicatedChildStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.stage == nil {
		return replstore.ChildArtifactManifest{}, ErrReplicatedChildStageClosed
	}
	return s.stage.ReceiveArtifact(r, persist)
}

// ApplyTailBatch applies one verified consecutive translated batch directly to
// the final user table and persists its caller-owned progress cursor.
func (s *ReplicatedChildStage) ApplyTailBatch(
	batch replstore.TailBatch,
	persist replstore.ChildStageCursorPersistence,
) error {
	if s == nil {
		return ErrReplicatedChildStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.stage == nil {
		return ErrReplicatedChildStageClosed
	}
	return s.stage.ApplyTailBatch(batch, persist)
}

// Activate publishes or reuses the hidden apply target, initializes its state
// row against the sealed child image, and atomically transfers this exclusive
// claim to normal ReplicatedApply.
func (s *ReplicatedChildStage) Activate(
	certificate replstore.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	artifactOptions replstore.SnapshotArtifactOptions,
) (ReplicatedChildActivation, error) {
	return s.activate(certificate, staticBootstrap, artifactOptions, nil)
}

func (s *ReplicatedChildStage) activate(
	certificate replstore.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	artifactOptions replstore.SnapshotArtifactOptions,
	persist func(*database) (bool, error),
) (ReplicatedChildActivation, error) {
	if s == nil {
		return ReplicatedChildActivation{}, ErrReplicatedChildStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.stage == nil || s.owner == nil || s.database == nil {
		return ReplicatedChildActivation{}, ErrReplicatedChildStageClosed
	}
	adapter := &childStageActivateHostAdapter{s: s, persist: persist}
	baseSnap, manifest, err := replstore.ActivateChildStage(adapter, certificate, staticBootstrap, artifactOptions)
	if err != nil {
		return adapter.result, err
	}
	adapter.result.SnapshotBase = baseSnap
	adapter.result.ArtifactManifest = manifest
	return adapter.result, nil
}

// Close releases an unactivated stage and its exclusive connector reference.
func (s *ReplicatedChildStage) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	connector := s.owner
	core := s.database
	if connector == nil || core == nil {
		s.closed = true
		return nil
	}
	connector.Lock()
	core.Lock()
	// TODO(seam): DriverStoreOps does not expose ReplicatedChildStageClaim()/SetReplicatedChildStageClaim() or unlocked connector.release().
	if core.Core().getReplicatedChildStageClaim() != s || !connector.Exclusive() {
		core.Unlock()
		connector.Unlock()
		return ErrReplicatedChildStageClosed
	}
	core.Core().setReplicatedChildStageClaim(nil)
	connector.SetExclusive(false)
	s.closed = true
	s.stage = nil
	core.Unlock()
	err := connector.ReleaseLocked()
	connector.Unlock()
	return err
}
