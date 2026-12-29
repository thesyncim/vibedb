//go:build !norepl

package driver

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

var ErrWALBasePreparation = errors.New("vibedb: WAL base preparation is invalid")

var walBasePreparationDomain = replapply.WALBasePreparationDomain

// WALBaseCaptureOptions controls only caller-owned bounded scan workspace.
type WALBaseCaptureOptions struct {
	Workspace []byte
	Sealed    func()
}

// WALBasePreparation is a non-activating, bounded preparation.
type WALBasePreparation struct {
	owner              *ReplicatedApply
	retention          durable.CheckpointRetentionWitness
	snapshotBase       *pb.Snapshot
	snapshotBaseDigest [sha256.Size]byte
	artifactDigest     [sha256.Size]byte
	imageDigest        [sha256.Size]byte
	binding            [sha256.Size]byte
	encodedBytes       uint64
	captureGeneration  uint64
	scanPasses         uint8
}

var _ raftstore.GenerationActivationSettler = (*ReplicatedApply)(nil)

func (p *WALBasePreparation) data() *replapply.WALBasePreparationData {
	if p == nil {
		return nil
	}
	return &replapply.WALBasePreparationData{
		Retention:          p.retention,
		SnapshotBase:       p.snapshotBase,
		SnapshotBaseDigest: p.snapshotBaseDigest,
		ArtifactDigest:     p.artifactDigest,
		ImageDigest:        p.imageDigest,
		Binding:            p.binding,
		EncodedBytes:       p.encodedBytes,
		CaptureGeneration:  p.captureGeneration,
		ScanPasses:         p.scanPasses,
	}
}

func (p *WALBasePreparation) SnapshotBase() (*pb.Snapshot, error) {
	return p.data().SnapshotBaseClone(ErrWALBasePreparation)
}

func (p *WALBasePreparation) GenerationInput() (raftstore.GenerationInput, error) {
	return p.data().GenerationInput(ErrWALBasePreparation)
}

var captureWALBaseScanHook func()

func (a *ReplicatedApply) CaptureWALBase(options WALBaseCaptureOptions) (*WALBasePreparation, error) {
	data, err := replapply.CaptureWALBase(a.replApplyHost(), options.Workspace, options.Sealed)
	if err != nil {
		return nil, err
	}
	return &WALBasePreparation{
		owner:              a,
		retention:          data.Retention,
		snapshotBase:       data.SnapshotBase,
		snapshotBaseDigest: data.SnapshotBaseDigest,
		artifactDigest:     data.ArtifactDigest,
		imageDigest:        data.ImageDigest,
		binding:            data.Binding,
		encodedBytes:       data.EncodedBytes,
		captureGeneration:  data.CaptureGeneration,
		scanPasses:         data.ScanPasses,
	}, nil
}

func (a *ReplicatedApply) SetCheckpointCertificateSyncForTesting(sync func(*os.File) error) {
	if a == nil || a.database == nil {
		return
	}
	core := a.database
	core.mu.RLock()
	group := core.checkpointGroup
	core.mu.RUnlock()
	group.SetCertificateSyncForTesting(sync)
}

func (a *ReplicatedApply) ValidateWALBasePreparation(preparation *WALBasePreparation) error {
	if preparation == nil || preparation.owner != a {
		return ErrWALBasePreparation
	}
	return replapply.ValidateWALBasePreparation(a.replApplyHost(), preparation.data())
}

var errWALBaseCaptureMoved = replapply.ErrCaptureMoved

func (d *database) captureGenerationLocked() uint64 {
	capture := d.getReplicatedCaptureTable()
	if capture == nil {
		return 0
	}
	return capture.Generation()
}

func (a *ReplicatedApply) PublishWALGenerationSelection(
	preparation *WALBasePreparation,
	wal *raftstore.Store,
	builder *raftstore.GenerationBuilder,
) error {
	if preparation == nil || preparation.owner != a {
		return ErrWALBasePreparation
	}
	return replapply.PublishWALGenerationSelection(a.replApplyHost(), preparation.data(), wal, builder)
}

func (a *ReplicatedApply) SettleGenerationActivation(activation raftstore.GenerationActivation) error {
	return replapply.SettleGenerationActivation(a.replApplyHost(), activation)
}

func (a *ReplicatedApply) LatchGenerationActivation(activation raftstore.GenerationActivation) error {
	return replapply.LatchGenerationActivation(a.replApplyHost(), activation)
}

func (a *ReplicatedApply) CompleteGenerationActivation(completion raftstore.GenerationActivationCompletion) {
	replapply.CompleteGenerationActivation(a.replApplyHost(), completion)
}

func (a *ReplicatedApply) wakeWALBaseWaitersLocked() {
	if a.walBaseSettled != nil {
		close(a.walBaseSettled)
		a.walBaseSettled = nil
	}
}

func (a *ReplicatedApply) awaitWALBaseSettledLocked(ctx context.Context) error {
	for a.walBaseState >= walBaseSelectActive {
		if a.walBaseSettled == nil {
			a.walBaseSettled = make(chan struct{})
		}
		settled := a.walBaseSettled
		a.database.mu.Unlock()
		select {
		case <-settled:
		case <-ctx.Done():
		}
		a.database.mu.Lock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := a.checkLocked(); err != nil {
			return err
		}
	}
	return a.checkActivationBaseLocked()
}

func equalWALBaseManifestShape(manifest replicatedstate.SnapshotArtifactManifest, base ReplicatedShardStoreIdentity) bool {
	return replapply.EqualWALBaseManifestShape(manifest, toReplStoreIdentity(base))
}

func equalWALBaseManifest(
	manifest replicatedstate.SnapshotArtifactManifest,
	base ReplicatedShardStoreIdentity,
	machineDigest [sha256.Size]byte,
) bool {
	return replapply.EqualWALBaseManifest(manifest, toReplStoreIdentity(base), machineDigest)
}

func walBaseBindingMatches(
	certified replicatedstate.Binding, base ReplicatedShardStoreIdentity, owned distribution.KeyRange,
) bool {
	return replapply.WALBaseBindingMatches(certified, toReplStoreIdentity(base), owned)
}
