//go:build !norepl

package driver

import (
	"errors"
	"io"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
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

	owner    *dbConnector
	database *database
	table    *table
	base     ReplicatedShardStoreIdentity
	options  ReplicatedApplyOptions
	stage    *rangesplit.ChildStage
	owned    distribution.KeyRange
	closed   bool
}

// ReplicatedChildActivation is the no-copy handoff from a sealed child stage
// to normal SQL replicated apply.
type ReplicatedChildActivation struct {
	Apply            *ReplicatedApply
	ApplyIdentity    ReplicatedApplyIdentity
	SnapshotBase     *pb.Snapshot
	ArtifactManifest replicatedstate.SnapshotArtifactManifest
}

// OpenReplicatedChildStage exclusively claims the already-bound final user
// table for one exact child artifact.
func (d *Database) OpenReplicatedChildStage(
	expected ReplicatedShardStoreIdentity,
	partitioner *rangesplit.Partitioner,
	artifact rangesplit.ChildArtifactManifest,
	persistedCursor []byte,
	applyOptions ReplicatedApplyOptions,
	stageOptions rangesplit.ChildStageOptions,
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
	if d == nil || d.connector == nil {
		return nil, ErrDatabaseClosed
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
	partitioner *rangesplit.Partitioner,
	artifact rangesplit.ChildArtifactManifest,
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
func (s *ReplicatedChildStage) Cursor() (rangesplit.ChildStageCursor, bool) {
	if s == nil {
		return rangesplit.ChildStageCursor{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.stage == nil {
		return rangesplit.ChildStageCursor{}, false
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
	persist rangesplit.ChildStageCursorPersistence,
) (rangesplit.ChildArtifactManifest, error) {
	if s == nil {
		return rangesplit.ChildArtifactManifest{}, ErrReplicatedChildStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.stage == nil {
		return rangesplit.ChildArtifactManifest{}, ErrReplicatedChildStageClosed
	}
	return s.stage.ReceiveArtifact(r, persist)
}

// ApplyTailBatch applies one verified consecutive translated batch directly to
// the final user table and persists its caller-owned progress cursor.
func (s *ReplicatedChildStage) ApplyTailBatch(
	batch rangesplit.TailBatch,
	persist rangesplit.ChildStageCursorPersistence,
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
	certificate rangesplit.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	artifactOptions replicatedstate.SnapshotArtifactOptions,
) (ReplicatedChildActivation, error) {
	return s.activate(certificate, staticBootstrap, artifactOptions, nil)
}

func (s *ReplicatedChildStage) activate(
	certificate rangesplit.CutoverCertificate,
	staticBootstrap *pb.Snapshot,
	artifactOptions replicatedstate.SnapshotArtifactOptions,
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
	connector.mu.Lock()
	core.mu.Lock()
	if core.getReplicatedChildStageClaim() != s || !connector.isExclusive() {
		core.mu.Unlock()
		connector.mu.Unlock()
		return ErrReplicatedChildStageClosed
	}
	core.setReplicatedChildStageClaim(nil)
	connector.setExclusive(false)
	s.closed = true
	s.stage = nil
	core.mu.Unlock()
	connector.mu.Unlock()
	return connector.release()
}
