//go:build !norepl

package driver

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/schemachange"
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
	owner                   *dbConnector
	database                *database
	machine                 *replicatedstate.Machine
	table                   *table
	identity                ReplicatedApplyIdentity
	schemaCapture           *schemachange.SourceCapture
	closed                  bool
	attemptState            replicatedApplyAttemptState
	walBaseState            replicatedWALBaseState
	attemptGeneration       uint64
	attemptKeys             replicatedAttemptBinaryKeys
	batchCompletionBatches  uint64
	batchCompletionEntries  uint64
	batchCompletionComplete uint64
	walBasePending          raftstore.GenerationActivationIdentity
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
	machine replicatedstate.CompletionLookupWorkspace
	owner   *ReplicatedApply
}

type replicatedAttemptBinaryKeys struct {
	keys replicatedstate.AttemptedMutationKeys
}

func (keys *replicatedAttemptBinaryKeys) Len() int             { return keys.keys.Len() }
func (keys *replicatedAttemptBinaryKeys) Key(index int) []byte { return keys.keys.Key(index) }

var _ raftmodel.StateMachine = (*ReplicatedApply)(nil)
var _ raftmodel.NormalBatchStateMachine = (*ReplicatedApply)(nil)
var _ raftmodel.NormalCompletionBatchStateMachine = (*ReplicatedApply)(nil)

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
		a.database.closed || a.database.getReplicatedApplyClaim() != a {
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
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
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
func (a *ReplicatedApply) ClaimRuntimeOwnership(database *Database) error {
	if a == nil || database == nil || database.connector == nil {
		return ErrReplicatedApplyClosed
	}
	connector := database.connector
	connector.mu.Lock()
	defer connector.mu.Unlock()
	if connector.closed || connector.db == nil {
		return ErrDatabaseClosed
	}
	if a.owner != connector || a.database != connector.db || connector.refs != 1 ||
		(connector.isExclusive() && !a.exclusiveConnector) {
		return fmt.Errorf(
			"%w: runtime ownership requires the apply claim as the sole live reference",
			ErrReplicatedApplyBusy,
		)
	}
	core := connector.db
	core.mu.RLock()
	defer core.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return err
	}
	if core.getReplicatedApplyClaim() != a {
		return ErrReplicatedApplyClosed
	}
	if a.walBaseState != walBaseIdle {
		return ErrReplicatedApplyBusy
	}
	connector.closed = true
	connector.setExclusive(false)
	return nil
}

// Close releases the singleton apply claim and its connector lifetime reference.
func (a *ReplicatedApply) Close() error {
	if a == nil || a.database == nil || a.owner == nil {
		return nil
	}
	connector := a.owner
	core := a.database
	connector.mu.Lock()
	defer connector.mu.Unlock()
	core.mu.Lock()
	if a.closed {
		core.mu.Unlock()
		return nil
	}
	if core.getReplicatedApplyClaim() != a {
		core.mu.Unlock()
		return ErrReplicatedApplyClosed
	}
	if a.walBaseState == walBaseCaptureActive || a.walBaseState == walBaseSelectActive {
		core.mu.Unlock()
		return ErrReplicatedApplyBusy
	}
	if core.checkpointGroup == nil {
		core.mu.Unlock()
		return ErrReplicatedApplyMismatch
	}
	if err := core.checkpointGroup.Checkpoint(); err != nil {
		core.mu.Unlock()
		return err
	}
	if a.walBaseState == walBaseSelectPending {
		connector.closed = true
	}
	a.closed = true
	a.wakeWALBaseWaitersLocked()
	core.setReplicatedApplyClaim(nil)
	core.mu.Unlock()
	a.readReuseMu.Lock()
	readReuse := a.readReuse
	a.readReuseMu.Unlock()
	if readReuse != nil {
		readReuse.shutdown()
	}
	if a.exclusiveConnector {
		connector.setExclusive(false)
	}
	return connector.releaseLocked()
}

// Applied implements raftmodel.StateMachine.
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
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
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
func (a *ReplicatedApply) SessionCapacityState() (replicatedstate.SessionCapacityState, error) {
	if a == nil || a.database == nil {
		return replicatedstate.SessionCapacityState{}, replicatedstate.ErrApplyPoisoned
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.SessionCapacityState{}, err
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

// Published implements raftmodel.StateMachine.
func (a *ReplicatedApply) Published() raftmodel.Publication {
	v, _ := replapply.ApplyRead(a.replApplyHost(), false, func() (raftmodel.Publication, error) {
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
