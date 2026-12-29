package replstore

import (
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// Domain-owned re-exports allowing sql/driver (!norepl) to depend exclusively
// on internal/repldriver/replstore rather than importing cluster packages directly.
const (
	MutationValidationInvalid = replicatedstate.MutationValidationInvalid
	ChildStageSealed          = rangesplit.ChildStageSealed
)

type (
	DistributionName            = distribution.DistributionName
	KeyRange                    = distribution.KeyRange
	KeyspacePoint               = distribution.KeyspacePoint
	MapperVersion               = distribution.MapperVersion
	ShardAllocationGeneration   = distribution.ShardAllocationGeneration
	ShardID                     = distribution.ShardID
	TupleVersion                = distribution.TupleVersion
	ChildActivationTarget       = rangesplit.ChildActivationTarget
	ChildArtifactManifest       = rangesplit.ChildArtifactManifest
	ChildBundleActivationTarget = rangesplit.ChildBundleActivationTarget
	ChildStage                  = rangesplit.ChildStage
	ChildStageCursor            = rangesplit.ChildStageCursor
	ChildStageCursorPersistence = rangesplit.ChildStageCursorPersistence
	ChildStageOptions           = rangesplit.ChildStageOptions
	CutoverCertificate          = rangesplit.CutoverCertificate
	Partitioner                 = rangesplit.Partitioner
	TailBatch                   = rangesplit.TailBatch
	Binding                     = replicatedstate.Binding
	Machine                     = replicatedstate.Machine
	MutationValidation          = replicatedstate.MutationValidation
	OpenRequestScanResult       = replicatedstate.OpenRequestScanResult
	RelationTable               = replicatedstate.RelationTable
	SnapshotArtifactManifest    = replicatedstate.SnapshotArtifactManifest
	SnapshotArtifactOptions     = replicatedstate.SnapshotArtifactOptions
	StagedSnapshotPreparation   = replicatedstate.StagedSnapshotPreparation
	TableTarget                 = replicatedstate.TableTarget
	UserTable                   = replicatedstate.UserTable
	ValidationProfile           = replicatedstate.ValidationProfile
	RequestLedgerDigest         = requestledger.Digest
	RequestKey                  = requestledger.RequestKey
)
