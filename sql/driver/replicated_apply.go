//go:build !norepl

package driver

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	// ReplicatedApplyFormat is the current catalog-owned hidden apply-store
	// profile. It is deliberately separate from the public SQL table catalog:
	// the hidden table is a state-machine target, never a SQL relation.
	ReplicatedApplyFormat uint16 = 0

	// ReplicatedPlacementProfileFormat is the current exact key-to-shard
	// validation profile. It is deliberately limited to the sole primary-key
	// column.
	ReplicatedPlacementProfileFormat uint16 = 0

	replicatedApplyKeyProfile uint16 = 0
)

var (
	ErrReplicatedApplyUninitialized = errors.New("vibedb: replicated apply is not initialized")
	ErrReplicatedApplyMismatch      = repldriver.ErrReplicatedApplyMismatch
	ErrReplicatedApplyBusy          = errors.New("vibedb: replicated apply already has an owner")
	ErrReplicatedApplyClosed        = errors.New("vibedb: replicated apply is closed")
	ErrReplicatedApplyBasePending   = errors.New("vibedb: replicated child snapshot base is not installed")
)

var replicatedApplyProfileDomain = []byte("vibedb/sql/replicated-apply-profile\x00")

// ReplicatedPlacementProfile freezes the placement proof supported by
// replicated apply: 1 to 4 ordered primary-key/shard-key scalars mapped by the
// native tuple/mapper revisions into one exact half-open shard range.
type ReplicatedPlacementProfile struct {
	Format        uint16
	ShardKeys     []string
	TupleVersion  distribution.TupleVersion
	MapperVersion distribution.MapperVersion
	Range         distribution.KeyRange
}

// Equal compares two placement profiles by logical value.
func (p ReplicatedPlacementProfile) Equal(other ReplicatedPlacementProfile) bool {
	return p.Format == other.Format &&
		slices.Equal(p.ShardKeys, other.ShardKeys) &&
		p.TupleVersion == other.TupleVersion &&
		p.MapperVersion == other.MapperVersion &&
		p.Range == other.Range
}

// Clone returns an independent copy of p with owned shard-key storage.
func (p ReplicatedPlacementProfile) Clone() ReplicatedPlacementProfile {
	p.ShardKeys = cloneStringSlice(p.ShardKeys)
	return p
}

// ReplicatedApplyOptions fixes the bounded hidden state and cross-table
// transaction profile. Every dimension is required and is persisted exactly;
// this non-serving slice performs no zero-to-default substitution.
type ReplicatedApplyOptions struct {
	MaxSessions uint64
	RetryWindow uint16
	TxnLimits   durable.TxnLimits
	Placement   ReplicatedPlacementProfile
	// WALBacked activates Wave C exact-root-vector checkpoints (no per-member
	// .rjournal redo writes or txn.vtm decision logging) when an external
	// authoritative Raft WAL guarantees durability and replay.
	WALBacked bool
	// RequestLedgerCapacityBytes is the exact resident-plus-future byte budget
	// for a dedicated request-ledger group. All request-ledger fields must be
	// zero to keep the ordinary data-group path disabled.
	RequestLedgerCapacityBytes uint64
	// RequestLedgerCleanupReserveBytes prevents new requests from consuming the
	// bytes required for ACK, recovery, and bounded garbage collection.
	RequestLedgerCleanupReserveBytes uint64
	// RequestLedgerRangeStart and RequestLedgerRangeEnd are a half-open SHA-256
	// key interval. An all-zero end is the canonical unbounded upper endpoint.
	RequestLedgerRangeStart [sha256.Size]byte
	RequestLedgerRangeEnd   [sha256.Size]byte
	// RequestLedgerRangeIdentity fences stale routing against a different
	// immutable ledger-range generation.
	RequestLedgerRangeIdentity [sha256.Size]byte
}

// Equal compares two apply option profiles by logical value.
func (o ReplicatedApplyOptions) Equal(other ReplicatedApplyOptions) bool {
	return o.MaxSessions == other.MaxSessions &&
		o.RetryWindow == other.RetryWindow &&
		o.TxnLimits == other.TxnLimits &&
		o.Placement.Equal(other.Placement) &&
		o.WALBacked == other.WALBacked &&
		o.RequestLedgerCapacityBytes == other.RequestLedgerCapacityBytes &&
		o.RequestLedgerCleanupReserveBytes == other.RequestLedgerCleanupReserveBytes &&
		o.RequestLedgerRangeStart == other.RequestLedgerRangeStart &&
		o.RequestLedgerRangeEnd == other.RequestLedgerRangeEnd &&
		o.RequestLedgerRangeIdentity == other.RequestLedgerRangeIdentity
}

// ReplicatedApplyIdentity is the complete retained identity of the private
// state-machine target. Storage is random local namespace identity; the
// remaining fields freeze the portable validation and bounded apply profile.
// Exact restart must retain this value separately from the base SQL/WAL binding.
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
	return i.Format == other.Format &&
		i.Storage == other.Storage &&
		i.CaptureStorage == other.CaptureStorage &&
		i.ValidationProfile == other.ValidationProfile &&
		i.ValidationDigest == other.ValidationDigest &&
		i.SystemLimits == other.SystemLimits &&
		i.CaptureLimits == other.CaptureLimits &&
		i.MaxSessions == other.MaxSessions &&
		i.RetryWindow == other.RetryWindow &&
		i.TxnLimits == other.TxnLimits &&
		i.Placement.Equal(other.Placement) &&
		i.RequestLedgerCapacityBytes == other.RequestLedgerCapacityBytes &&
		i.RequestLedgerCleanupReserveBytes == other.RequestLedgerCleanupReserveBytes &&
		i.RequestLedgerRangeStart == other.RequestLedgerRangeStart &&
		i.RequestLedgerRangeEnd == other.RequestLedgerRangeEnd &&
		i.RequestLedgerRangeIdentity == other.RequestLedgerRangeIdentity &&
		i.Sidecars == other.Sidecars
}

// IsZero reports whether no retained apply identity is present.
func (i ReplicatedApplyIdentity) IsZero() bool {
	return i.Equal(ReplicatedApplyIdentity{})
}

// ReplicatedApplyCapacityProfile is the detached, constant-size apply cut used
// to qualify a fixed no-compaction WAL. Binding is the exact catalog-owned WAL
// and authority lineage; ApplyFormat freezes the result/session grammar; all
// counters come from the same locked machine publication.
// RelationManifestDigest is the portable logical digest: it excludes every
// replica-local storage name and is safe to compare during RF3 registration.
// This profile does not reserve physical storage or grant serving authority.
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

// ReplicatedApply is the opaque, singleton trusted apply claim over one bound
// SQL root. Its implementation deliberately does not expose the underlying
// durable tables, transaction log, or replicated-state Machine.
type replicatedApplyAttemptState uint8

const (
	replicatedAttemptIdle replicatedApplyAttemptState = iota
	replicatedAttemptSingle
	replicatedAttemptBatch
)

type replicatedWALBaseState uint8

const (
	walBaseIdle replicatedWALBaseState = iota
	walBaseCaptureActive
	walBaseSelectActive
	walBaseSelectPending
)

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
	// walBaseSettled, when a waiter made it, is closed once the selected base
	// is settled or the claim is closed.
	walBaseSettled chan struct{}
	// readReuse owns a fixed, per-apply set of prepared-only replicated SQL
	// slots. It is deliberately independent of catalog/session locks: closing
	// the claim first rejects new leases, then retires idle slots.
	readReuseMu     sync.Mutex
	readReuse       *replicatedReadReuseCache
	readReuseAtomic atomic.Pointer[replicatedReadReuseCache]
	// exclusiveConnector is set only by a no-copy child-stage handoff. It keeps
	// SQL sessions fenced until raftmember atomically retires the connector or
	// the apply claim is explicitly closed.
	exclusiveConnector bool
	// activationBasePending is the exact compact snapshot-base identity that
	// must be installed before a no-copy child claim may propose, apply, look
	// up completions, or export another snapshot.
	activationBasePending [sha256.Size]byte
}

// CompletionLookupWorkspace owns one reusable exact completion snapshot for a
// serialized ReplicatedApply batch. The zero value is ready for use. It is
// single-consumer, must not be copied, and retains only bounded snapshot
// scratch between batches.
type CompletionLookupWorkspace struct {
	machine replicatedstate.CompletionLookupWorkspace
	owner   *ReplicatedApply
}

// ReplicatedApplyBatchCompletionStats reports how often atomic apply produced
// bounded original results suitable for settlement without a durable lookup.
type ReplicatedApplyBatchCompletionStats struct {
	Batches         uint64
	Entries         uint64
	CompleteBatches uint64
}

// replicatedAttemptBinaryKeys is stable storage for the interface value passed
// into txnclock. Pointing the interface at this claim-owned adapter keeps the
// synchronous borrowed-key call allocation-free. Keys is cleared immediately
// after publication and is never retained by the clock.
type replicatedAttemptBinaryKeys struct {
	keys replicatedstate.AttemptedMutationKeys
}

func (keys *replicatedAttemptBinaryKeys) Len() int { return keys.keys.Len() }
func (keys *replicatedAttemptBinaryKeys) Key(index int) []byte {
	return keys.keys.Key(index)
}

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
	return m.Format == other.Format &&
		m.Storage == other.Storage &&
		m.CaptureStorage == other.CaptureStorage &&
		m.ValidationProfile == other.ValidationProfile &&
		m.ValidationDigest == other.ValidationDigest &&
		m.SystemLimits == other.SystemLimits &&
		m.CaptureLimits == other.CaptureLimits &&
		m.MaxSessions == other.MaxSessions &&
		m.RetryWindow == other.RetryWindow &&
		m.TxnMaxTables == other.TxnMaxTables &&
		m.TxnMaxDocuments == other.TxnMaxDocuments &&
		m.TxnMaxBytes == other.TxnMaxBytes &&
		m.Placement.Equal(other.Placement) &&
		m.RequestLedgerCapacityBytes == other.RequestLedgerCapacityBytes &&
		m.RequestLedgerCleanupReserveBytes == other.RequestLedgerCleanupReserveBytes &&
		m.RequestLedgerRangeStart == other.RequestLedgerRangeStart &&
		m.RequestLedgerRangeEnd == other.RequestLedgerRangeEnd &&
		m.RequestLedgerRangeIdentity == other.RequestLedgerRangeIdentity &&
		m.Sidecars == other.Sidecars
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
// durable apply cut needed by a higher-level capacity proof. It fails closed
// for a closed or poisoned claim.
func (a *ReplicatedApply) CapacityQualificationProfile() (
	ReplicatedApplyCapacityProfile,
	error,
) {
	if a == nil || a.database == nil {
		return ReplicatedApplyCapacityProfile{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return ReplicatedApplyCapacityProfile{}, err
	}
	base := a.database.catalog.getReplicatedShardStore()
	if base == nil {
		return ReplicatedApplyCapacityProfile{}, ErrReplicatedApplyMismatch
	}
	state, err := a.machine.SessionCapacityState()
	if err != nil {
		return ReplicatedApplyCapacityProfile{}, err
	}
	manifestDigest, err := a.machine.RelationManifestDigest()
	if err != nil {
		return ReplicatedApplyCapacityProfile{}, err
	}
	return ReplicatedApplyCapacityProfile{
		Binding:     ownedReplicatedShardStoreBinding(base.Binding),
		ApplyFormat: a.identity.Format, MaxSessions: a.identity.MaxSessions,
		RelationManifestDigest: manifestDigest,
		RetryWindow:            a.identity.RetryWindow, Initialized: state.Initialized,
		Applied: state.Applied, CheckpointApplied: a.machine.CheckpointAppliedIndex(),
		SessionCount:          state.SessionCount,
		SessionSlotCount:      state.SessionSlotCount,
		SessionEpochHighWater: state.SessionEpochHighWater,
	}, nil
}

// ClaimRuntimeOwnership proves that database is the live owner of this apply
// claim, requires the claim's lifetime reference to be the connector's only
// live reference, and atomically retires the connector against future SQL
// sessions. This is a one-way ownership transfer: after success, the caller
// must close the apply claim before the Database, and the root cannot return to
// ordinary session ownership without a complete close/reopen.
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

// Close releases the singleton apply claim and its connector lifetime
// reference. It does not unbind or remove the durable hidden target. A
// pending WAL-generation selection retires the connector before releasing the
// claim: only a complete root close/reopen may reconstruct that durable fence,
// so the same Database can never mint an unfenced replacement claim.
func (a *ReplicatedApply) Close() error {
	if a == nil || a.database == nil || a.owner == nil {
		return nil
	}
	connector := a.owner
	core := a.database
	// Connector -> database is the common ownership lock order used by Connect,
	// OpenReplicatedApply, and ClaimRuntimeOwnership. Holding connector.mu keeps
	// replacement sessions and claims out until a pending selection has made
	// retirement irrevocable.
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
	if a == nil || a.database == nil {
		return 0
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if a.checkLocked() != nil {
		return 0
	}
	return a.machine.Applied()
}

// contentUnchangedSince reports that no entry after cut could have changed a
// row or the schema, so a target built at cut is still current.
func (a *ReplicatedApply) contentUnchangedSince(cut uint64) bool {
	if a == nil || a.database == nil {
		return false
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	return a.checkLocked() == nil && a.machine.ContentUnchangedSince(cut)
}

// ContentApplied is the cut a schema target should be built at when none was
// given: every caught-up replica of the group reads the same index.
func (a *ReplicatedApply) ContentApplied() uint64 {
	if a == nil || a.database == nil {
		return 0
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if a.checkLocked() != nil {
		return 0
	}
	return a.machine.ContentApplied()
}

// SessionCapacityState returns the replicated session counters of the
// published state; see replicatedstate.Machine.SessionCapacityState.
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

// CheckpointAppliedIndex is the authenticated durable apply cut supplied to
// Raft WAL retention qualification. It may trail Applied by at most the fixed
// checkpoint batch and is not standalone deletion authority.
func (a *ReplicatedApply) CheckpointAppliedIndex() uint64 {
	if a == nil || a.database == nil {
		return 0
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if a.checkLocked() != nil {
		return 0
	}
	return a.machine.CheckpointAppliedIndex()
}

// Published implements raftmodel.StateMachine.
func (a *ReplicatedApply) Published() raftmodel.Publication {
	if a == nil || a.database == nil {
		return raftmodel.Publication{}
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if a.checkLocked() != nil {
		return raftmodel.Publication{}
	}
	return a.machine.Published()
}

// DurabilityStats returns detached physical checkpoint-group counters for
// apply batching and checkpoint observability. It exposes no storage handle or
// serving authority.
func (a *ReplicatedApply) DurabilityStats() (durable.CheckpointGroupStats, error) {
	if a == nil || a.database == nil {
		return durable.CheckpointGroupStats{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return durable.CheckpointGroupStats{}, err
	}
	if a.database.checkpointGroup == nil {
		return durable.CheckpointGroupStats{}, ErrReplicatedApplyMismatch
	}
	return a.database.checkpointGroup.Stats(), nil
}

// ReplicatedApplyResourceStats is one detached, fixed-space storage snapshot
// for a serving replicated bundle. Relations are dense in authenticated
// relation-ID order. The hidden system and split-capture targets are
// reported separately so benchmark tooling can account for every physical
// byte without acquiring a table or database capability.
type ReplicatedApplyResourceStats struct {
	Publication   raftmodel.Publication
	System        durable.Stats
	Capture       durable.Stats
	Relations     [replication.MaxRelationsPerBundle]durable.Stats
	RelationCount uint16
}

// ResourceStats returns exact table I/O and space counters without
// exposing storage handles. The database catalog lock keeps the relation
// manifest and table pointers on one coherent cut.
func (a *ReplicatedApply) ResourceStats() (ReplicatedApplyResourceStats, error) {
	if a == nil || a.database == nil {
		return ReplicatedApplyResourceStats{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return ReplicatedApplyResourceStats{}, err
	}
	identity := a.database.catalog.getReplicatedShardStore()
	applyTable := a.database.getReplicatedApplyTable()
	if identity == nil || identity.RelationCount == 0 ||
		identity.RelationCount > uint16(len((ReplicatedApplyResourceStats{}).Relations)) ||
		applyTable == nil {
		return ReplicatedApplyResourceStats{}, ErrReplicatedApplyMismatch
	}
	var captureStats durable.Stats
	if capture := a.database.getReplicatedCaptureTable(); capture != nil {
		captureStats = capture.Stats()
	}
	result := ReplicatedApplyResourceStats{
		Publication:   a.machine.Published(),
		System:        applyTable.Stats(),
		Capture:       captureStats,
		RelationCount: identity.RelationCount,
	}
	for ordinal := uint16(0); ordinal < identity.RelationCount; ordinal++ {
		relation := identity.Relations[ordinal]
		table := a.database.tables.get(relation.Table)
		if table == nil || table.collection == nil {
			return ReplicatedApplyResourceStats{}, ErrReplicatedApplyMismatch
		}
		result.Relations[ordinal] = table.collection.Stats()
	}
	return result, nil
}
