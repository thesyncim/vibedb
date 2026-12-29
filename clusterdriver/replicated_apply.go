package clusterdriver

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	// ReplicatedApplyFormat is the current catalog-owned hidden apply-store profile.
	ReplicatedApplyFormat = replapply.ApplyFormat
	// ReplicatedPlacementProfileFormat is the current exact key-to-shard validation profile.
	ReplicatedPlacementProfileFormat = replapply.PlacementProfileFormat
	replicatedApplyKeyProfile        = replapply.ApplyKeyProfile
)

var (
	ErrReplicatedApplyUninitialized = errors.New("vibedb: replicated apply is not initialized")
	ErrReplicatedApplyMismatch      = repldriver.ErrReplicatedApplyMismatch
	ErrReplicatedApplyBusy          = errors.New("vibedb: replicated apply already has an owner")
	ErrReplicatedApplyClosed        = errors.New("vibedb: replicated apply is closed")
	ErrReplicatedApplyBasePending   = errors.New("vibedb: replicated child snapshot base is not installed")
)

var replicatedApplyProfileDomain = replapply.ApplyProfileDomain

// ReplicatedPlacementProfile freezes the placement proof supported by replicated apply.
type ReplicatedPlacementProfile = replapply.PlacementProfile

// ReplicatedApplyOptions fixes the bounded hidden state and cross-table transaction profile.
type ReplicatedApplyOptions = replapply.ApplyOptions

// ReplicatedApplyBatchCompletionStats reports how often atomic apply produced
// bounded original results suitable for settlement without a durable lookup.
type ReplicatedApplyBatchCompletionStats = replapply.ApplyBatchCompletionStats

// ReplicatedApplyResourceStats is one detached, fixed-space storage snapshot
// for a serving replicated bundle.
type ReplicatedApplyResourceStats = replapply.ApplyResourceStats

// ReplicatedApplyIdentity is the complete retained identity of the private
// state-machine target.
type ReplicatedApplyIdentity struct {
	Format                           uint16
	Storage                          string
	CaptureStorage                   string
	ValidationProfile                uint8
	ValidationDigest                 [32]byte
	SystemLimits                     ReplicatedShardStoreLimits
	CaptureLimits                    ReplicatedShardStoreLimits
	MaxSessions                      uint64
	RetryWindow                      uint16
	TxnLimits                        durable.TxnLimits
	Placement                        ReplicatedPlacementProfile
	RequestLedgerCapacityBytes       uint64
	RequestLedgerCleanupReserveBytes uint64
	RequestLedgerRangeStart          [sha256.Size]byte
	RequestLedgerRangeEnd            [sha256.Size]byte
	RequestLedgerRangeIdentity       [sha256.Size]byte
	Sidecars                         ReplicatedApplySidecarProfile
}

// Equal compares two complete apply identities by logical value.
func (i ReplicatedApplyIdentity) Equal(other ReplicatedApplyIdentity) bool {
	return toReplApplyIdentity(i).Equal(toReplApplyIdentity(other))
}

// IsZero reports whether no retained apply identity is present.
func (i ReplicatedApplyIdentity) IsZero() bool {
	return toReplApplyIdentity(i).IsZero()
}

// ReplicatedApplyCapacityProfile is the detached, constant-size apply cut used
// to qualify a fixed no-compaction WAL.
type ReplicatedApplyCapacityProfile struct {
	Binding                ReplicatedShardStoreBinding
	ApplyFormat            uint16
	RelationManifestDigest [sha256.Size]byte
	MaxSessions            uint64
	RetryWindow            uint16
	Initialized            bool
	Applied                uint64
	CheckpointApplied      uint64
	SessionCount           uint64
	SessionSlotCount       uint64
	SessionEpochHighWater  uint64
}

type replicatedApplyAttemptState = replapply.AttemptState

const (
	replicatedAttemptIdle   = replapply.AttemptIdle
	replicatedAttemptSingle = replapply.AttemptSingle
	replicatedAttemptBatch  = replapply.AttemptBatch
)

type replicatedWALBaseState = replapply.WALBaseState

const (
	walBaseIdle          = replapply.WALBaseIdle
	walBaseCaptureActive = replapply.WALBaseCaptureActive
	walBaseSelectActive  = replapply.WALBaseSelectActive
	walBaseSelectPending = replapply.WALBaseSelectPending
)

// ReplicatedApply is the opaque, singleton trusted apply claim over one bound SQL root.
type ReplicatedApply struct {
	owner                   sqldriver.ConnectorHost
	database                sqldriver.DriverStoreOps
	machine                 *replapply.Machine
	table                   sqldriver.TableHost
	identity                ReplicatedApplyIdentity
	schemaCapture           *replapply.SchemaSourceCapture
	closed                  bool
	attemptState            replicatedApplyAttemptState
	walBaseState            replicatedWALBaseState
	attemptGeneration       uint64
	attemptKeys             replicatedAttemptBinaryKeys
	batchCompletionBatches  uint64
	batchCompletionEntries  uint64
	batchCompletionComplete uint64
	walBasePending          replapply.GenerationActivationIdentity
	walBaseSettled          chan struct{}
	readReuseMu             sync.Mutex
	readReuse               *replicatedReadReuseCache
	readReuseAtomic         atomic.Pointer[replicatedReadReuseCache]
	exclusiveConnector      bool
	activationBasePending   [sha256.Size]byte
}

// CompletionLookupWorkspace owns one reusable exact completion snapshot for a
// serialized ReplicatedApply batch.
type CompletionLookupWorkspace struct {
	machine replapply.CompletionLookupWorkspace
	owner   *ReplicatedApply
}

type replicatedAttemptBinaryKeys struct {
	keys replapply.AttemptedMutationKeys
}

func (keys *replicatedAttemptBinaryKeys) Len() int             { return keys.keys.Len() }
func (keys *replicatedAttemptBinaryKeys) Key(index int) []byte { return keys.keys.Key(index) }

var _ replapply.StateMachine = (*ReplicatedApply)(nil)
var _ replapply.NormalBatchStateMachine = (*ReplicatedApply)(nil)
var _ replapply.NormalCompletionBatchStateMachine = (*ReplicatedApply)(nil)

type replicatedApplyMeta struct {
	Format                           uint16
	Storage                          string
	CaptureStorage                   string
	ValidationProfile                uint8
	ValidationDigest                 [32]byte
	SystemLimits                     ReplicatedShardStoreLimits
	CaptureLimits                    ReplicatedShardStoreLimits
	MaxSessions                      uint64
	RetryWindow                      uint16
	TxnMaxTables                     int
	TxnMaxDocuments                  int
	TxnMaxBytes                      int64
	Placement                        ReplicatedPlacementProfile
	RequestLedgerCapacityBytes       uint64
	RequestLedgerCleanupReserveBytes uint64
	RequestLedgerRangeStart          [sha256.Size]byte
	RequestLedgerRangeEnd            [sha256.Size]byte
	RequestLedgerRangeIdentity       [sha256.Size]byte
	Sidecars                         ReplicatedApplySidecarProfile
}

func (m replicatedApplyMeta) equal(other replicatedApplyMeta) bool {
	return toReplApplyMeta(m).Equal(toReplApplyMeta(other))
}

func (a *ReplicatedApply) checkLocked() error {
	if a == nil || a.database == nil || a.machine == nil || a.closed ||
		a.database.Closed() {
		return ErrReplicatedApplyClosed
	}
	// TODO(seam): DriverHost does not expose getReplicatedApplyClaim() for singleton claim check.
	if a.database.getReplicatedApplyClaim() != a {
		return ErrReplicatedApplyClosed
	}
	return nil
}

func (a *ReplicatedApply) checkActivationBaseLocked() error {
	if a.walBaseState >= walBaseSelectActive {
		return ErrReplicatedApplyBusy
	}
	if a.activationBasePending != ([sha256.Size]byte{}) {
		return ErrReplicatedApplyBasePending
	}
	return nil
}

func (a *ReplicatedApply) checkActiveLocked() error {
	if err := a.checkLocked(); err != nil {
		return err
	}
	return a.checkActivationBaseLocked()
}

// Identity returns the detached identity that must be retained for exact open.
func (a *ReplicatedApply) Identity() (ReplicatedApplyIdentity, error) {
	if a == nil || a.database == nil {
		return ReplicatedApplyIdentity{}, ErrReplicatedApplyClosed
	}
	a.database.RLock()
	defer a.database.RUnlock()
	if err := a.checkLocked(); err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	identity := a.identity
	identity.Storage = strings.Clone(identity.Storage)
	identity.CaptureStorage = strings.Clone(identity.CaptureStorage)
	identity.Placement = ownedReplicatedPlacementProfile(identity.Placement)
	return identity, nil
}

// CapacityQualificationProfile returns the exact binding and constant-size
// durable apply cut needed by a higher-level capacity proof.
func (a *ReplicatedApply) CapacityQualificationProfile() (ReplicatedApplyCapacityProfile, error) {
	binding, format, manifestDigest, state, checkpointApplied, err := replapply.CapacityQualification(a.replApplyHost())
	if err != nil {
		return ReplicatedApplyCapacityProfile{}, err
	}
	return ReplicatedApplyCapacityProfile{
		Binding:                ownedReplicatedShardStoreBinding(fromReplBinding(binding)),
		ApplyFormat:            format,
		RelationManifestDigest: manifestDigest,
		MaxSessions:            a.identity.MaxSessions,
		RetryWindow:            a.identity.RetryWindow,
		Initialized:            state.Initialized,
		Applied:                state.Applied,
		CheckpointApplied:      checkpointApplied,
		SessionCount:           state.SessionCount,
		SessionSlotCount:       state.SessionSlotCount,
		SessionEpochHighWater:  state.SessionEpochHighWater,
	}, nil
}

// ClaimRuntimeOwnership atomically transfers sole connector ownership to this apply claim.
func (a *ReplicatedApply) ClaimRuntimeOwnership(database *sqldriver.Database) error {
	if a == nil || database == nil {
		return ErrReplicatedApplyClosed
	}
	// TODO(seam): Database does not expose its ConnectorHost accessor (e.g. database.ConnectorHost()).
	connector := database.connectorHost()
	if connector == nil {
		return ErrReplicatedApplyClosed
	}
	connector.Lock()
	defer connector.Unlock()
	if connector.Closed() || connector.Driver() == nil {
		return ErrDatabaseClosed
	}
	if a.owner != connector || a.database != connector.Driver() || connector.Refs() != 1 ||
		(connector.Exclusive() && !a.exclusiveConnector) {
		return fmt.Errorf(
			"%w: runtime ownership requires the apply claim as the sole live reference",
			ErrReplicatedApplyBusy,
		)
	}
	core := connector.Driver()
	core.RLock()
	defer core.RUnlock()
	if err := a.checkLocked(); err != nil {
		return err
	}
	if a.walBaseState != walBaseIdle {
		return ErrReplicatedApplyBusy
	}
	// TODO(seam): ConnectorHost does not expose SetClosed(true).
	connector.SetExclusive(false)
	return nil
}

// Close releases the singleton apply claim and its connector lifetime reference.
func (a *ReplicatedApply) Close() error {
	if a == nil || a.database == nil || a.owner == nil {
		return nil
	}
	connector := a.owner
	core := a.database
	connector.Lock()
	defer connector.Unlock()
	core.Lock()
	if a.closed {
		core.Unlock()
		return nil
	}
	// TODO(seam): DriverHost does not expose getReplicatedApplyClaim()/setReplicatedApplyClaim().
	if core.getReplicatedApplyClaim() != a {
		core.Unlock()
		return ErrReplicatedApplyClosed
	}
	if a.walBaseState == walBaseCaptureActive || a.walBaseState == walBaseSelectActive {
		core.Unlock()
		return ErrReplicatedApplyBusy
	}
	cg := core.CheckpointGroup()
	if cg == nil {
		core.Unlock()
		return ErrReplicatedApplyMismatch
	}
	if err := cg.Checkpoint(); err != nil {
		core.Unlock()
		return err
	}
	if a.walBaseState == walBaseSelectPending {
		// TODO(seam): ConnectorHost does not expose SetClosed(true).
	}
	a.closed = true
	a.wakeWALBaseWaitersLocked()
	core.setReplicatedApplyClaim(nil)
	core.Unlock()
	a.readReuseMu.Lock()
	readReuse := a.readReuse
	a.readReuseMu.Unlock()
	if readReuse != nil {
		readReuse.shutdown()
	}
	if a.exclusiveConnector {
		connector.SetExclusive(false)
	}
	return connector.ReleaseLocked()
}

// Applied implements replapply.StateMachine.
func (a *ReplicatedApply) Applied() uint64 {
	v, _ := replapply.ApplyRead(a.replApplyHost(), false, func() (uint64, error) {
		return a.machine.Applied(), nil
	})
	return v
}

func (a *ReplicatedApply) contentUnchangedSince(cut uint64) bool {
	if a == nil || a.database == nil {
		return false
	}
	a.database.RLock()
	defer a.database.RUnlock()
	return a.checkLocked() == nil && a.machine.ContentUnchangedSince(cut)
}

// ContentApplied returns the cut a schema target should be built at when none was given.
func (a *ReplicatedApply) ContentApplied() uint64 {
	v, _ := replapply.ApplyRead(a.replApplyHost(), false, func() (uint64, error) {
		return a.machine.ContentApplied(), nil
	})
	return v
}

// SessionCapacityState returns the replicated session counters of the published state.
func (a *ReplicatedApply) SessionCapacityState() (replapply.SessionCapacityState, error) {
	if a == nil || a.database == nil {
		return replapply.SessionCapacityState{}, replapply.ErrApplyPoisoned
	}
	a.database.RLock()
	defer a.database.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replapply.SessionCapacityState{}, err
	}
	return a.machine.SessionCapacityState()
}

// CheckpointAppliedIndex is the authenticated durable apply cut supplied to Raft WAL retention.
func (a *ReplicatedApply) CheckpointAppliedIndex() uint64 {
	v, _ := replapply.ApplyRead(a.replApplyHost(), false, func() (uint64, error) {
		return a.machine.CheckpointAppliedIndex(), nil
	})
	return v
}

// Published implements replapply.StateMachine.
func (a *ReplicatedApply) Published() replapply.Publication {
	v, _ := replapply.ApplyRead(a.replApplyHost(), false, func() (replapply.Publication, error) {
		return a.machine.Published(), nil
	})
	return v
}

// DurabilityStats returns detached physical checkpoint-group counters.
func (a *ReplicatedApply) DurabilityStats() (durable.CheckpointGroupStats, error) {
	return replapply.DurabilityStats(a.replApplyHost())
}

// ResourceStats returns exact table I/O and space counters without exposing handles.
func (a *ReplicatedApply) ResourceStats() (ReplicatedApplyResourceStats, error) {
	return replapply.ResourceStats(a.replApplyHost())
}
