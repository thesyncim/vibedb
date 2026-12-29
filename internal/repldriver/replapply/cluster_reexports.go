package replapply

import (
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Domain-owned re-exports allowing sql/driver (!norepl) to depend exclusively
// on internal/repldriver/replapply rather than importing cluster packages directly.
const (
	MutationValidationAccept        = replicatedstate.MutationValidationAccept
	MutationValidationInvalid       = replicatedstate.MutationValidationInvalid
	MutationValidationTargetBound   = replicatedstate.MutationValidationTargetBound
	MutationValidationType          = replicatedstate.MutationValidationType
	ValidationDeterministicMutation = replicatedstate.ValidationDeterministicMutation
	ValidationOpaqueBinary          = replicatedstate.ValidationOpaqueBinary
	MaxRelationsPerBundle           = replication.MaxRelationsPerBundle
)

var (
	ErrApplyPoisoned           = replicatedstate.ErrApplyPoisoned
	ErrCompletionWorkspaceBusy = replicatedstate.ErrCompletionWorkspaceBusy
)

func SQLStateCheckViolation() [5]byte   { return replicatedstate.SQLStateCheckViolation }
func SQLStateDataException() [5]byte    { return replicatedstate.SQLStateDataException }
func SQLStateInternalError() [5]byte    { return replicatedstate.SQLStateInternalError }
func SQLStateInvalidTextRep() [5]byte   { return replicatedstate.SQLStateInvalidTextRep }
func SQLStateNotNullViolation() [5]byte { return replicatedstate.SQLStateNotNullViolation }
func SQLStateProgramLimit() [5]byte     { return replicatedstate.SQLStateProgramLimit }

type (
	DistributionName                  = distribution.DistributionName
	KeyRange                          = distribution.KeyRange
	KeyspacePoint                     = distribution.KeyspacePoint
	MapperVersion                     = distribution.MapperVersion
	NativeMapper                      = distribution.NativeMapper
	ShardID                           = distribution.ShardID
	TupleVersion                      = distribution.TupleVersion
	RaftApplyMeta                     = raftmodel.ApplyMeta
	NormalApply                       = raftmodel.NormalApply
	NormalApplyBatchCompletions       = raftmodel.NormalApplyBatchCompletions
	NormalBatchStateMachine           = raftmodel.NormalBatchStateMachine
	NormalCompletionBatchStateMachine = raftmodel.NormalCompletionBatchStateMachine
	Publication                       = raftmodel.Publication
	StateMachine                      = raftmodel.StateMachine
	GenerationActivation              = raftstore.GenerationActivation
	GenerationActivationCompletion    = raftstore.GenerationActivationCompletion
	GenerationActivationIdentity      = raftstore.GenerationActivationIdentity
	GenerationActivationSettler       = raftstore.GenerationActivationSettler
	GenerationBuilder                 = raftstore.GenerationBuilder
	GenerationInput                   = raftstore.GenerationInput
	RaftStore                         = raftstore.Store
	Partitioner                       = rangesplit.Partitioner
	RelationProfile                   = rangesplit.RelationProfile
	SourceCapture                     = rangesplit.SourceCapture
	SourceCaptureDescriptor           = rangesplit.SourceCaptureDescriptor
	AsOfReadCut                       = replicatedstate.AsOfReadCut
	AttemptedMutationKeys             = replicatedstate.AttemptedMutationKeys
	Binding                           = replicatedstate.Binding
	BootstrapScratch                  = replicatedstate.BootstrapScratch
	CommittedRead                     = replicatedstate.CommittedRead
	CompletionLookup                  = replicatedstate.CompletionLookup
	CompletionLookupWorkspace         = replicatedstate.CompletionLookupWorkspace
	DataReadCut                       = replicatedstate.DataReadCut
	GlobalIndexProfile                = replicatedstate.GlobalIndexProfile
	Machine                           = replicatedstate.Machine
	ManifestRelation                  = replicatedstate.ManifestRelation
	MutationRefusal                   = replicatedstate.MutationRefusal
	MutationValidation                = replicatedstate.MutationValidation
	PointReadAdmission                = replicatedstate.PointReadAdmission
	PointReadResult                   = replicatedstate.PointReadResult
	ReadSnapshot                      = replicatedstate.ReadSnapshot
	RelationStorage                   = replicatedstate.RelationStorage
	RelationTable                     = replicatedstate.RelationTable
	RequestLedgerRange                = replicatedstate.RequestLedgerRange
	RequestLedgerReadRequest          = replicatedstate.RequestLedgerReadRequest
	RequestLedgerReadResult           = replicatedstate.RequestLedgerReadResult
	SchemaImageAudit                  = replicatedstate.SchemaImageAudit
	SchemaSourceRecoveryProof         = replicatedstate.SchemaSourceRecoveryProof
	SessionCapacityState              = replicatedstate.SessionCapacityState
	SnapshotArtifactManifest          = replicatedstate.SnapshotArtifactManifest
	StateSplitReceiptCut              = replicatedstate.SplitReceiptCut
	State                             = replicatedstate.State
	TableLimits                       = replicatedstate.TableLimits
	TableTarget                       = replicatedstate.TableTarget
	TransactionRecoveryReadRequest    = replicatedstate.TransactionRecoveryReadRequest
	TransactionRecoveryReadResult     = replicatedstate.TransactionRecoveryReadResult
	TransactionRecoveryRecord         = replicatedstate.TransactionRecoveryRecord
	CommandView                       = replication.CommandView
	RelationID                        = replication.RelationID
	SchemaSourceCapture               = schemachange.SourceCapture
)

func NewNativeMapper(arity int) *NativeMapper { return distribution.NewNativeMapper(arity) }

func OpenBundle(
	binding Binding,
	bootstrap *pb.Snapshot,
	system TableTarget,
	relationSpecs []RelationTable,
	txnLog *durable.TxnLog,
	options replicatedstate.Options,
) (*Machine, error) {
	return replicatedstate.OpenBundle(binding, bootstrap, system, relationSpecs, txnLog, options)
}

func OpenSchemaTransition(data []byte) (replicatedstate.SchemaTransitionView, error) {
	return replicatedstate.OpenSchemaTransition(data)
}
