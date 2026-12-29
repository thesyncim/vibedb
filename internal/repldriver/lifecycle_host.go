package repldriver

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Sentinel errors for replicated restore and snapshot staging lifecycles.
// sql/driver (!norepl builds) aliases these vars directly so errors.Is
// preserves exact pointer identity.
var (
	ErrRestoreStageBusy    = errors.New("vibedb: replicated restore stage already has an owner")
	ErrRestoreStageClosed  = errors.New("vibedb: replicated restore stage is closed")
	ErrRestoreStageProof   = errors.New("vibedb: replicated restore stage proof mismatch")
	ErrSnapshotStageBusy   = errors.New("vibedb: replicated snapshot stage already has an owner")
	ErrSnapshotStageClosed = errors.New("vibedb: replicated snapshot stage is closed")
	ErrSnapshotStageProof  = errors.New("vibedb: replicated snapshot stage proof mismatch")
)

// SnapshotLedgerContract carries the exact request-ledger budget and range
// parameters required across snapshot preparation and recovery constructors.
type SnapshotLedgerContract struct {
	CapacityBytes       uint64
	CleanupReserveBytes uint64
	RangeStart          [32]byte
	RangeEnd            [32]byte
	RangeIdentity       [32]byte
}

// ServingMachineSpec carries the runtime limits and ledger contract shared
// across every serving state machine minting path.
type ServingMachineSpec struct {
	TxnLimits   durable.TxnLimits
	MaxSessions uint64
	RetryWindow uint16
	Ledger      SnapshotLedgerContract
}

// SplitCaptureHost exposes the narrow database callbacks needed to rebuild a
// source split capture during replicated command replay without leaking
// *database or *ReplicatedApply.
type SplitCaptureHost interface {
	CheckpointGroup() *durable.CheckpointGroup
	CaptureTable() *durable.Table
	ValidateSplitRelations(partitioner *rangesplit.Partitioner, proofErr error) error
	EnsureCaptureTable() (*durable.Table, error)
	RelationStorage() replicatedstate.RelationStorage
}

// SnapshotAuthorizationMachine exposes the read-only publication and fence
// methods required from *replicatedstate.Machine.
type SnapshotAuthorizationMachine interface {
	SnapshotAuthorizationFence() (replicatedstate.SnapshotFence, error)
	Published() raftmodel.Publication
	PublishedLogicalEpochs() (policy, protection, ownership, schema, routing, generation uint64, ok bool)
}

// SnapshotAuthorizationHost exposes the read-lock and readiness checks for
// reading snapshot authorization metadata without leaking *ReplicatedApply.
type SnapshotAuthorizationHost interface {
	RLock()
	RUnlock()
	CheckReadyLocked() error
	CheckActivationBaseLocked() error
	Machine() SnapshotAuthorizationMachine
}

// StageRelationSpec is the immutable identity of one dense user relation in a
// restore or snapshot stage.
type StageRelationSpec struct {
	Relation uint32
	Kind     uint8
	Table    string
}

// RestoreActivationSpec carries the immutable apply identity parameters needed
// by RestoreStage.Activate without exposing driver identity structs.
type RestoreActivationSpec struct {
	Binding       replicatedstate.Binding
	RelationCount int
	UserTable     string
	Relations     []StageRelationSpec
	TxnLimits     durable.TxnLimits
	SystemLimits  replicatedstate.TableLimits
	MaxSessions   uint64
	RetryWindow   uint16
	Ledger        SnapshotLedgerContract
}

// RestoreStageHost adapts *dbConnector/*database/*ReplicatedRestoreStage to
// RestoreStage without exposing driver-private types to internal/repldriver.
type RestoreStageHost interface {
	ConnectorLock()
	ConnectorUnlock()
	DriverLock()
	DriverUnlock()
	ActiveForActivate() bool
	ActiveForClose() bool
	RelationTable(name string) *durable.Table
	UserTable() *durable.Table
	ApplyTable() *durable.Table
	TxnLog() *durable.TxnLog
	CheckpointGroup() *durable.CheckpointGroup
	SetCheckpointGroup(group *durable.CheckpointGroup)
	PrepareActivation(spec RestoreActivationSpec) (claim any, relations []replicatedstate.RelationTable, members []durable.NamedTable, options replicatedstate.Options, err error)
	ValidateProjectionRow(validator replicatedstate.MutationValidator, key, value []byte) bool
	CommitActivation(claim any, machine *replicatedstate.Machine, activationBaseDigest [32]byte)
	ClearClaim()
	Release() error
}

// SnapshotStageFaultPoint identifies deterministic fault-injection points
// during SnapshotStage.Activate.
type SnapshotStageFaultPoint uint8

const (
	SnapshotStageAfterGroupCreate SnapshotStageFaultPoint = iota + 1
	SnapshotStageAfterSeed
	SnapshotStageAfterMachineOpen
	SnapshotStageAfterSnapshotInstall
)

// SnapshotStageFaultHook injects errors at deterministic activation boundaries
// in tests. Production builds leave this nil.
var SnapshotStageFaultHook func(SnapshotStageFaultPoint) error

func snapshotStageFault(point SnapshotStageFaultPoint) error {
	if SnapshotStageFaultHook == nil {
		return nil
	}
	return SnapshotStageFaultHook(point)
}

// SnapshotStageHost adapts *dbConnector/*database/*ReplicatedSnapshotStage to
// SnapshotStage without exposing driver-private types to internal/repldriver.
type SnapshotStageHost interface {
	ConnectorLock()
	ConnectorUnlock()
	DriverLock()
	DriverUnlock()
	ActiveForActivate() bool
	ActiveForClose() bool
	ApplyTable() *durable.Table
	CaptureTable() *durable.Table
	TxnLog() *durable.TxnLog
	CheckpointGroup() *durable.CheckpointGroup
	SetCheckpointGroup(group *durable.CheckpointGroup)
	CheckpointMembers() ([]durable.NamedTable, error)
	EnsureClaim() any
	OpenMachine(claim any, staticBootstrap *pb.Snapshot) (*replicatedstate.Machine, error)
	CommitActivation(claim any, machine *replicatedstate.Machine, activationBaseDigest [32]byte)
	ClearClaim()
	Release() error
}
