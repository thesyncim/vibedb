package repldriver

import (
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Domain-owned re-exports allowing sql/driver (!norepl) to depend exclusively
// on internal/repldriver rather than importing cluster packages directly.
const (
	MutationValidationAccept        = replicatedstate.MutationValidationAccept
	SnapshotArtifactFooterBytes     = replicatedstate.SnapshotArtifactFooterBytes
	SystemTableName                 = replicatedstate.SystemTableName
	TransitionCaptureTableName      = replicatedstate.TransitionCaptureTableName
	ValidationDeterministicMutation = replicatedstate.ValidationDeterministicMutation
	ValidationOpaqueBinary          = replicatedstate.ValidationOpaqueBinary
)

type (
	ClusterConfig                = distribution.ClusterConfig
	Scalar                       = distribution.Scalar
	Publication                  = raftmodel.Publication
	Partitioner                  = rangesplit.Partitioner
	Binding                      = replicatedstate.Binding
	DataReadCut                  = replicatedstate.DataReadCut
	Machine                      = replicatedstate.Machine
	MutationValidator            = replicatedstate.MutationValidator
	Options                      = replicatedstate.Options
	ProjectionRow                = replicatedstate.ProjectionRow
	RelationStorage              = replicatedstate.RelationStorage
	RelationTable                = replicatedstate.RelationTable
	RestoreImageProfile          = replicatedstate.RestoreImageProfile
	SchemaSourceRecoveryProof    = replicatedstate.SchemaSourceRecoveryProof
	SnapshotArtifactCursor       = replicatedstate.SnapshotArtifactCursor
	SnapshotArtifactManifest     = replicatedstate.SnapshotArtifactManifest
	SnapshotArtifactOptions      = replicatedstate.SnapshotArtifactOptions
	SnapshotArtifactStage        = replicatedstate.SnapshotArtifactStage
	SnapshotArtifactStageOptions = replicatedstate.SnapshotArtifactStageOptions
	SnapshotCursorPersistence    = replicatedstate.SnapshotCursorPersistence
	SnapshotFence                = replicatedstate.SnapshotFence
	StagedSnapshotCut            = replicatedstate.StagedSnapshotCut
	TableLimits                  = replicatedstate.TableLimits
	TableTarget                  = replicatedstate.TableTarget
	RelationID                   = replication.RelationID
)

func BuildSnapshotBase(manifest SnapshotArtifactManifest, staticBootstrap *pb.Snapshot) (*pb.Snapshot, error) {
	return replicatedstate.BuildSnapshotBase(manifest, staticBootstrap)
}

func NewBundleSnapshotArtifactStageWithOptions(
	expected SnapshotArtifactManifest,
	system TableTarget,
	relations []RelationTable,
	persistedCursor []byte,
	options SnapshotArtifactStageOptions,
) (*SnapshotArtifactStage, error) {
	return replicatedstate.NewBundleSnapshotArtifactStageWithOptions(expected, system, relations, persistedCursor, options)
}

func NewSnapshotArtifactStageWithOptions(
	expected SnapshotArtifactManifest,
	system TableTarget,
	user TableTarget,
	persistedCursor []byte,
	options SnapshotArtifactStageOptions,
) (*SnapshotArtifactStage, error) {
	return replicatedstate.NewSnapshotArtifactStageWithOptions(expected, system, user, persistedCursor, options)
}

func OpenBundle(
	binding Binding,
	bootstrap *pb.Snapshot,
	system TableTarget,
	relationSpecs []RelationTable,
	txnLog *durable.TxnLog,
	options Options,
) (*Machine, error) {
	return replicatedstate.OpenBundle(binding, bootstrap, system, relationSpecs, txnLog, options)
}

func OpenSnapshotArtifactCursor(src []byte) (*SnapshotArtifactCursor, error) {
	return replicatedstate.OpenSnapshotArtifactCursor(src)
}

func OpenSnapshotBase(snapshot *pb.Snapshot) (replicatedstate.SnapshotBaseCertificate, error) {
	return replicatedstate.OpenSnapshotBase(snapshot)
}
