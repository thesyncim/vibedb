//go:build !norepl

package driver

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemachange"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	pb "go.etcd.io/raft/v3/raftpb"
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
	ErrReplicatedApplyMismatch      = errors.New("vibedb: replicated apply profile mismatch")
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

// OpenReplicatedShardStoreWithApply opens an activated root only when both the
// retained base SQL/WAL identity and the complete private apply identity match.
// Both comparisons occur before namespace or transaction recovery.
func OpenReplicatedShardStoreWithApply(
	path string,
	expected ReplicatedShardStoreIdentity,
	expectedApply ReplicatedApplyIdentity,
	opening ...ReplicatedOpenOptions,
) (*Database, error) {
	openOptions, err := replicatedOpeningOptions(opening)
	if err != nil {
		return nil, err
	}
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, err
	}
	if err := validateReplicatedApplyIdentity(expectedApply, expected); err != nil {
		return nil, err
	}
	absolute, err := canonicalCatalogPath(path)
	if err != nil {
		return nil, err
	}
	if schemaRecovery, recoveryErr := replicatedSchemaActivationMatchesCatalog(absolute); recoveryErr != nil {
		return nil, recoveryErr
	} else if schemaRecovery {
		return OpenReplicatedShardStoreWithSchemaTransition(path, expected, expectedApply, openOptions)
	}
	if _, err := os.Stat(absolute); err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", ErrReplicatedApplyUninitialized, absolute)
		}
		return nil, err
	}
	policy := shardStoreOpenPolicy{
		mode:                    shardStoreOpenReplicatedApplyExisting,
		openOptions:             openOptions,
		expectedReplicated:      ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedApply: expectedApply,
	}
	if lineage, selected, err := selectedSchemaLineage(absolute); err != nil {
		return nil, err
	} else if selected {
		transition, err := replicatedstate.OpenSchemaTransition(lineage.activation.command)
		if err != nil {
			return nil, err
		}
		machineCommand := lineage.activation.command
		machineTransition := transition
		if openOptions.SchemaCommittedTransition != "" {
			committed, committedErr := replicatedstate.OpenSchemaTransition([]byte(openOptions.SchemaCommittedTransition))
			if committedErr != nil || !transition.SameChange(committed) {
				return nil, errors.Join(committedErr, ErrReplicatedSchemaCatalogImage)
			}
			machineCommand = []byte(openOptions.SchemaCommittedTransition)
			machineTransition = committed
		}
		policy.schemaMembershipSelected = true
		policy.schemaTransition = machineCommand
		policy.schemaMembership = lineage.marker.membership
		policy.schemaAuthorization = machineTransition.AuthorizationDigest
		policy.schemaCatalogCAS = machineTransition.CatalogCASDigest
	}
	core, err := openDatabaseWithShardStorePolicy(path, nil, policy)
	if err != nil {
		return nil, err
	}
	return &Database{connector: &dbConnector{db: core}}, nil
}

// OpenReplicatedShardStoreWithApplyForSettlement recovers the crash window in
// which activation's catalog publication became durable but the random hidden
// storage identity did not reach its caller. The retained base identity and
// complete intended options are checked before recovery; success returns the
// full identity that must be durably retained for ordinary future opens.
func OpenReplicatedShardStoreWithApplyForSettlement(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) (*Database, ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(expected, options); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	absolute, err := canonicalCatalogPath(path)
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if _, err := os.Stat(absolute); err != nil {
		if os.IsNotExist(err) {
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
				"%w: %s", ErrReplicatedApplyUninitialized, absolute,
			)
		}
		return nil, ReplicatedApplyIdentity{}, err
	}
	core, err := openDatabaseWithShardStorePolicy(path, nil, shardStoreOpenPolicy{
		mode:                      shardStoreOpenReplicatedApplySettlement,
		expectedReplicated:        ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedOptions: options,
	})
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	identity := core.catalog.ReplicatedApply.identity()
	return &Database{connector: &dbConnector{db: core}}, identity, nil
}

// OpenReplicatedShardStoreForChildStageResume recovers only the non-serving
// split-child activation interval after the apply descriptor is durable. It is
// the sole SQL open policy allowed to admit a missing checkpoint certificate
// beside an exact clean staged user image. NewSession and ordinary apply stay
// fenced until OpenReplicatedChildStage reclaims a sealed cursor and completes
// or reuses the authenticated seed transition.
func OpenReplicatedShardStoreForChildStageResume(
	path string,
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) (*Database, ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(expected, options); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	absolute, err := canonicalCatalogPath(path)
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if _, err := os.Stat(absolute); err != nil {
		if os.IsNotExist(err) {
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
				"%w: %s", ErrReplicatedApplyUninitialized, absolute,
			)
		}
		return nil, ReplicatedApplyIdentity{}, err
	}
	core, err := openDatabaseWithShardStorePolicy(path, nil, shardStoreOpenPolicy{
		mode:                      shardStoreOpenReplicatedChildStageResume,
		expectedReplicated:        ownedReplicatedShardStoreIdentity(expected),
		expectedReplicatedOptions: options,
	})
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	identity := core.catalog.ReplicatedApply.identity()
	return &Database{connector: &dbConnector{db: core}}, identity, nil
}

func (d *database) replicatedApplyPath(meta *replicatedApplyMeta) string {
	if d == nil || meta == nil {
		return ""
	}
	return filepath.Join(d.dataDir, meta.Storage+".vjc")
}

func (d *database) replicatedCapturePath(meta *replicatedApplyMeta) string {
	if d == nil || meta == nil {
		return ""
	}
	return filepath.Join(d.dataDir, meta.CaptureStorage+".vjc")
}

func replicatedApplySystemLimits(retryWindow uint16) ReplicatedShardStoreLimits {
	return replicatedApplySystemLimitsForLedger(retryWindow, false)
}

func replicatedApplySystemLimitsForLedger(retryWindow uint16, ledger bool, transactionDocuments ...int) ReplicatedShardStoreLimits {
	required, ok := replicatedstate.RequiredSystemTableLimits(retryWindow, ledger)
	if len(transactionDocuments) == 1 {
		required, ok = replicatedstate.RequiredTransactionSystemTableLimits(retryWindow, ledger, transactionDocuments[0])
	} else if len(transactionDocuments) != 0 {
		return ReplicatedShardStoreLimits{}
	}
	if !ok {
		return ReplicatedShardStoreLimits{}
	}
	return ReplicatedShardStoreLimits{
		MaxKeyBytes: required.MaxKeyBytes, MaxDocumentBytes: required.MaxDocumentBytes,
		MaxBatchDocuments: required.MaxDistinctMutations,
		MaxBatchBytes:     required.MaxBatchBytes,
	}
}

func replicatedApplyTransactionSystemLimits(
	identity ReplicatedShardStoreIdentity, retryWindow uint16, ledger bool, transactionDocuments int,
) ReplicatedShardStoreLimits {
	documents := 0
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		documents += identity.Relations[ordinal].Limits.MaxBatchDocuments
	}
	// The system participant stores one intent per distinct relation key,
	// one packed row per relation, two controls, a coordinator payload, an
	// initial manifest pack, and state. Do not reserve unrelated tables'
	// transaction slots in every hidden table.
	documents += int(identity.RelationCount) + distributedtxn.MaxManifestSegmentsPerCommand + 4
	minimum, ok := replicatedstate.RequiredSystemTableLimits(retryWindow, ledger)
	if !ok {
		return ReplicatedShardStoreLimits{}
	}
	documents = min(transactionDocuments, max(documents, minimum.MaxDistinctMutations))
	return replicatedApplySystemLimitsForLedger(retryWindow, ledger, documents)
}

func replicatedApplyDurableOptions(limits ReplicatedShardStoreLimits) durable.Options {
	sidecars := canonicalReplicatedApplySidecarsForLimits(limits)
	options := durable.Options{
		Durability:                 durable.DurabilitySync,
		OpaqueValues:               true,
		MaxKeyBytes:                limits.MaxKeyBytes,
		MaxDocumentBytes:           limits.MaxDocumentBytes,
		MaxBatchDocuments:          limits.MaxBatchDocuments,
		MaxBatchBytes:              limits.MaxBatchBytes,
		SealedRecoveryJournalBytes: sidecars.SystemRecoveryJournalBytes,
		PortableSealedCapacity:     true,
	}
	// Large configured retry windows can retain more cleanup keys than the
	// default 64 MiB cache admits. Derive only the exact dirty-transaction
	// minimum, without changing any frozen document or journal limits. This
	// preflight is cold construction work, never a per-command adjustment.
	var residency *durable.ResidentCapacityError
	if _, err := durable.NormalizeOptions(options); errors.As(err, &residency) && residency.Required <= math.MaxInt64 {
		options.ResidentBytes = int64(residency.Required)
	}
	return options
}

// replicatedCaptureLimits sizes the hidden split-capture table for the
// worst-case record of any relation set a replicated shard store can carry.
// The limits are frozen in the apply identity at first activation, a schema
// successor may add global-index relations, and a multi-relation split
// captures every relation a command mutates in one record. The bound therefore
// uses the per-relation replicated maxima over the largest relation bundle and
// never the store's current relation set.
func replicatedCaptureLimits() (ReplicatedShardStoreLimits, error) {
	maximum, err := rangesplit.MaximumBundleSourceCaptureRecordBytes(
		replication.MaxRelationsPerBundle*replicatedMaxDistinctMutations,
		replicatedMaxKeyBytes, replicatedMaxDocumentBytes, replication.MaxCommandBytes,
	)
	if err != nil || maximum > math.MaxInt-8 {
		return ReplicatedShardStoreLimits{}, errors.Join(err, ErrReplicatedApplyMismatch)
	}
	return ReplicatedShardStoreLimits{
		MaxKeyBytes: 8, MaxDocumentBytes: maximum,
		MaxBatchDocuments: 1, MaxBatchBytes: maximum + 8,
	}, nil
}

func replicatedCaptureDurableOptions(limits ReplicatedShardStoreLimits) durable.Options {
	options := durable.Options{
		Durability:                 durable.DurabilitySync,
		OpaqueValues:               true,
		MaxKeyBytes:                limits.MaxKeyBytes,
		MaxDocumentBytes:           limits.MaxDocumentBytes,
		MaxBatchDocuments:          limits.MaxBatchDocuments,
		MaxBatchBytes:              limits.MaxBatchBytes,
		SealedRecoveryJournalBytes: replicatedCaptureRecoveryJournalBytes(limits),
		PortableSealedCapacity:     true,
		ReadConcurrency:            1,
		PrefetchQueue:              4,
		ReadQueueDepth:             4,
		MaxSnapshotLeases:          16,
		MaxRetiredExtents:          4096,
	}
	options.ResidentBytes = replicatedCaptureResidentBytes(options)
	return options
}

func replicatedCaptureWALBackedDurableOptions(limits ReplicatedShardStoreLimits) durable.Options {
	options := replicatedCaptureDurableOptions(limits)
	options.Durability = durable.DurabilityBufferedVisible
	options.SealedRecoveryJournalBytes = 0
	options.PortableSealedCapacity = false
	options.ResidentBytes = replicatedCaptureResidentBytes(options)
	return options
}

func replicatedCaptureResidentBytes(options durable.Options) int64 {
	probe := options
	probe.ResidentBytes = 1
	var residency *durable.ResidentCapacityError
	if _, err := durable.NormalizeOptions(probe); errors.As(err, &residency) &&
		residency.Required > 0 && residency.Required <= math.MaxInt64-(512<<10) {
		return int64(residency.Required) + (512 << 10)
	}
	return 0
}

// ReplicatedApplyTransactionByteFloor returns the exact frozen transaction
// byte ceiling required to admit one worst-case base/index apply together with
// its source-split capture record and replicated system state. Operators use
// this before first activation; the retained identity cannot grow the limit on
// a later split attempt. This preparation helper describes data-only apply;
// OpenReplicatedApply additionally checks the larger exact control-record floor
// when the supplied options enable a request ledger.
func ReplicatedApplyTransactionByteFloor(
	identity ReplicatedShardStoreIdentity,
	retryWindow uint16,
) (int64, error) {
	return replicatedApplyTransactionByteFloor(identity, retryWindow, false)
}

func replicatedApplyTransactionByteFloor(
	identity ReplicatedShardStoreIdentity,
	retryWindow uint16,
	ledger bool,
	transactionDocuments ...int,
) (int64, error) {
	if retryWindow == 0 || retryWindow > replicatedstate.MaxSessionRetryWindow ||
		validateReplicatedShardStoreIdentity(identity) != nil {
		return 0, ErrReplicatedApplyMismatch
	}
	relationBytes := int64(0)
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		limit := int64(identity.Relations[ordinal].Limits.MaxBatchBytes)
		if limit <= 0 || relationBytes > math.MaxInt64-limit {
			return 0, ErrReplicatedApplyMismatch
		}
		relationBytes = min(int64(replication.MaxCommandBytes), relationBytes+limit)
	}
	documents := max(defaultDriverTxnLimits().MaxDocuments, 4*replicatedMaxDistinctMutations)
	if len(transactionDocuments) == 1 {
		documents = transactionDocuments[0]
	} else if len(transactionDocuments) != 0 {
		return 0, ErrReplicatedApplyMismatch
	}
	systemBytes := int64(replicatedApplyTransactionSystemLimits(identity, retryWindow, ledger, documents).MaxBatchBytes)
	capture, err := replicatedCaptureLimits()
	if err != nil || systemBytes <= 0 || capture.MaxBatchBytes <= 0 ||
		relationBytes > math.MaxInt64-systemBytes ||
		relationBytes+systemBytes > math.MaxInt64-int64(capture.MaxBatchBytes) {
		return 0, errors.Join(err, ErrReplicatedApplyMismatch)
	}
	return relationBytes + systemBytes + int64(capture.MaxBatchBytes), nil
}

func validateReplicatedApplyTable(
	collection *durable.Table,
	limits ReplicatedShardStoreLimits,
	sidecars ReplicatedApplySidecarProfile,
) error {
	if collection == nil || !collection.HasOpaqueValues() ||
		collection.HasSchema() || collection.HasIndexes() || collection.HasTinIndexes() ||
		!collection.HasSynchronousDurability() || !collection.SupportsUpdate() ||
		collection.MaxKeyBytes() != limits.MaxKeyBytes ||
		collection.MaxDocumentBytes() != limits.MaxDocumentBytes ||
		collection.MaxBatchDocuments() != limits.MaxBatchDocuments ||
		collection.MaxBatchBytes() != limits.MaxBatchBytes ||
		collection.SealedRecoveryJournalBytes() != sidecars.SystemRecoveryJournalBytes {
		return fmt.Errorf("%w: hidden table profile", ErrReplicatedApplyMismatch)
	}
	return nil
}

// OpenReplicatedApply creates or acquires the sole trusted apply claim over an
// exactly bound root. First activation requires an empty user table and
// publishes the hidden system target before its catalog descriptor. The
// returned identity must be retained for exact restart. If catalog publication
// is indeterminate, the identity is returned with the error and no claim; an
// exact same-handle retry or the settlement open resolves the outcome.
func (d *Database) OpenReplicatedApply(
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return d.openReplicatedApply(expected, bootstrap, options, nil)
}

func (d *Database) openReplicatedApply(
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
	persist func(*database) (bool, error),
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return d.openReplicatedApplyWithSchemaAudit(expected, bootstrap, options, persist, nil, 0)
}

func (d *Database) openReplicatedApplyWithSchemaAudit(
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
	persist func(*database) (bool, error),
	audit *replicatedstate.SchemaImageAudit, bootstrapRows uint64,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	return d.openReplicatedApplyMachine(expected, bootstrap, options, persist, audit, bootstrapRows, false)
}

// OpenPrivateLedgerSplitApply opens an exclusively owned, non-serving voter.
// The machine is borrowed from the claim only until adoption into its Raft
// runtime. A partially imported machine refuses every normal operation.
func (d *Database) OpenPrivateLedgerSplitApply(
	expected ReplicatedShardStoreIdentity, bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions, child replicatedstate.RequestLedgerRange,
) (*ReplicatedApply, ReplicatedApplyIdentity, *replicatedstate.Machine, error) {
	if !options.WALBacked || child.Identity == ([32]byte{}) || expected.UserTable != "request_ledger" ||
		options.RequestLedgerRangeIdentity != child.Identity || options.RequestLedgerRangeStart != child.Start ||
		options.RequestLedgerRangeEnd != child.End {
		return nil, ReplicatedApplyIdentity{}, nil, ErrReplicatedApplyMismatch
	}
	claim, id, err := d.openReplicatedApplyMachine(expected, bootstrap, options, nil, nil, 0, true)
	if err != nil {
		return nil, ReplicatedApplyIdentity{}, nil, err
	}
	return claim, id, claim.machine, nil
}

func (d *Database) openReplicatedApplyMachine(
	expected ReplicatedShardStoreIdentity,
	bootstrap *pb.Snapshot,
	options ReplicatedApplyOptions,
	persist func(*database) (bool, error),
	audit *replicatedstate.SchemaImageAudit, bootstrapRows uint64, resumeLedger bool,
) (*ReplicatedApply, ReplicatedApplyIdentity, error) {
	if err := validateReplicatedShardStoreIdentity(expected); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	if err := validateReplicatedApplyOptions(expected, options); err != nil {
		return nil, ReplicatedApplyIdentity{}, err
	}
	expected = ownedReplicatedShardStoreIdentity(expected)
	if d == nil || d.connector == nil {
		return nil, ReplicatedApplyIdentity{}, ErrDatabaseClosed
	}

	// Keep connector.mu through activation and claim publication. Connect takes
	// the same lock, so no SQL session can slip between the refs==0 proof and
	// the lifetime reference installed below.
	d.connector.mu.Lock()
	defer d.connector.mu.Unlock()
	if d.connector.closed || d.connector.db == nil {
		return nil, ReplicatedApplyIdentity{}, ErrDatabaseClosed
	}
	if d.connector.refs != 0 {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
			"%w: %d live SQL session(s)", ErrReplicatedApplyBusy, d.connector.refs,
		)
	}
	core := d.connector.db
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.closed {
		return nil, ReplicatedApplyIdentity{}, ErrDatabaseClosed
	}
	if core.replicatedSeedPending {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedChildStageBusy
	}
	if core.replicatedApplyClaim != nil {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyBusy
	}
	if core.catalog.ReplicatedShardStore == nil ||
		!core.catalog.ReplicatedShardStore.Equal(expected) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedShardStoreIdentityMismatch
	}
	if err := core.settleCatalogLocked(); err != nil {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
			"vibedb: settle SQL catalog before replicated apply: %w", err,
		)
	}
	wantTxnOptions := durable.TxnLogOptions{
		Capacity:       expected.Sidecars.TransactionMarkerBytes,
		SealedCapacity: true, PortableCapacity: true,
	}
	if core.txnLog == nil || core.txnLog.Options() != wantTxnOptions {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
			"%w: transaction-marker profile", ErrReplicatedApplyMismatch,
		)
	}
	if core.checkpointGroup == nil {
		if err := core.txnLog.EnsureMinted(); err != nil {
			return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
				"vibedb: qualify replicated transaction marker: %w", err,
			)
		}
	}

	t := core.tables[expected.UserTable]
	if t == nil || t.collection == nil {
		return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
			"%w: replicated user table is unavailable", ErrReplicatedApplyMismatch,
		)
	}
	if bootstrapRows != 0 && (core.catalog.ReplicatedApply != nil || expected.RelationCount != 1) {
		return nil, ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	if core.catalog.ReplicatedApply == nil {
		for ordinal := 0; ordinal < int(expected.RelationCount); ordinal++ {
			relation := expected.Relations[ordinal]
			table := core.tables[relation.Table]
			if table == nil || table.collection == nil || table.collection.Len() != bootstrapRows {
				return nil, ReplicatedApplyIdentity{}, fmt.Errorf(
					"%w: first activation requires empty relation %q",
					ErrReplicatedApplyMismatch, relation.Table,
				)
			}
		}
	}
	identity, err := core.prepareReplicatedApplyStorageLocked(expected, options, persist)
	if err != nil {
		return nil, identity, err
	}
	if core.replicatedApplyTable == nil {
		return nil, identity, fmt.Errorf(
			"%w: hidden table is not open", ErrReplicatedApplyMismatch,
		)
	}
	groupMembers, err := replicatedApplyCheckpointMembers(expected, core)
	if err != nil {
		return nil, identity, err
	}
	if core.checkpointGroup == nil {
		cgOpts := durable.CheckpointGroupOptions{
			CheckpointEvery:       replicatedCheckpointEvery,
			BufferedJournalWrites: true,
			OverlaySlotGeometry:   true,
		}
		if options.WALBacked {
			cgOpts = durable.CheckpointGroupOptions{
				WALBacked:              true,
				WALBackedAdoptExisting: true,
				OverlaySlotGeometry:    true,
			}
		}
		if bootstrapRows != 0 {
			cgOpts.BootstrapTable = t.collection
		}
		core.checkpointGroup, err = durable.NewCheckpointGroup(
			core.txnLog, groupMembers, cgOpts,
		)
		if err != nil {
			return nil, identity, fmt.Errorf(
				"vibedb: activate replicated checkpoint group: %w", err,
			)
		}
	} else if !core.checkpointGroup.Owns(groupMembers) {
		return nil, identity, fmt.Errorf(
			"%w: checkpoint-group membership", ErrReplicatedApplyMismatch,
		)
	}
	claim := &ReplicatedApply{
		owner: d.connector, database: core, table: t, identity: identity,
	}
	relations, err := replicatedApplyRelations(expected, identity, core, claim)
	if err != nil {
		return nil, identity, err
	}
	initialBinding := replicatedStateBindingAt(expected, options.Placement.Range)
	machineOptions := claim.servingMachineOptions(expected)
	machineOptions.SchemaTransition = core.schemaTransition
	machineOptions.SchemaMembershipWitness = core.schemaMembership
	machineOptions.SchemaAuthorizationDigest = core.schemaAuthorization
	machineOptions.SchemaCatalogCASDigest = core.schemaCatalogCAS
	machineOptions.SchemaSourceRecovery = core.schemaSourceRecovery
	machineOptions.SchemaImageAudit = audit
	machineOptions.BootstrapRows = bootstrapRows
	machineOptions.ResumeLedgerBootstrap = resumeLedger
	machine, err := replicatedstate.OpenBundle(
		initialBinding, bootstrap,
		replicatedstate.TableTarget{
			Table:      core.replicatedApplyTable,
			Validation: replicatedstate.ValidationOpaqueBinary,
			Limits:     replicatedStateTableLimits(identity.SystemLimits),
		},
		relations,
		core.txnLog,
		machineOptions,
	)
	if err != nil {
		return nil, identity, fmt.Errorf("vibedb: open replicated state machine: %w", err)
	}
	claim.machine = machine
	// Recover the replica-local schema stream before publishing the claim.
	// Unlike a serving mutation, installing a private artifact capture does
	// not require all replicas to start from the same applied cut.
	if err := claim.restoreSchemaCaptureLocked(); err != nil {
		return nil, identity, fmt.Errorf("vibedb: recover schema capture: %w", err)
	}
	core.replicatedApplyClaim = claim
	d.connector.refs++
	return claim, identity, nil
}

// replicatedApplyLocalIndexes converts the cold SQL catalog into the native
// exact-index manifest consumed by replicatedstate.Open. No name or pointer is
// resolved while applying a command: Open canonicalizes these definitions,
// authenticates them in the schema-generation contract, and binds them to the
// already-open table handle.
func replicatedApplyLocalIndexes(t *table) []store.IndexDefinition {
	if t == nil || t.meta == nil || t.meta.Columnar || len(t.meta.Indexes) == 0 {
		return nil
	}
	result := make([]store.IndexDefinition, len(t.meta.Indexes))
	for i := range t.meta.Indexes {
		result[i] = store.IndexDefinition{
			Name:   strings.Clone(t.meta.Indexes[i].Name),
			Paths:  append([]string(nil), t.meta.Indexes[i].Paths...),
			Unique: t.meta.Indexes[i].Unique,
		}
		// A replicated USING tin declaration must stay tin when applied:
		// an exact index over the same path answers a different question.
		if t.meta.Indexes[i].Method == indexMethodTin {
			result[i].Kind = store.IndexTin
		}
	}
	return result
}

func replicatedApplyRelations(
	base ReplicatedShardStoreIdentity,
	apply ReplicatedApplyIdentity,
	database *database,
	claim *ReplicatedApply,
) ([]replicatedstate.RelationTable, error) {
	baseTable := database.tables[base.UserTable]
	if baseTable == nil || baseTable.collection == nil {
		return nil, ErrReplicatedApplyMismatch
	}
	result, err := replicatedRelationSchemas(base, apply, replicatedApplyLocalIndexes(baseTable))
	if err != nil {
		return nil, err
	}
	for ordinal := range result {
		relation := base.Relations[ordinal]
		table := database.tables[relation.Table]
		if table == nil || table.collection == nil {
			return nil, fmt.Errorf(
				"%w: relation %q is unavailable", ErrReplicatedApplyMismatch, relation.Table,
			)
		}
		spec := &result[ordinal]
		spec.Target.Table = table.collection
		switch relation.Kind {
		case ReplicatedShardRelationJSON:
			spec.Target.Validator = newReplicatedSQLMutationValidator(base, baseTable, apply.Placement)
			spec.Target.ObserveMutationAttempt = claim.observeMutationAttempt
		case ReplicatedShardRelationGlobalIndex:
			spec.Target.Validator = replicatedGlobalIndexMutationValidator{
				relation: relation, placement: apply.Placement.Range,
			}
		default:
			return nil, ErrReplicatedApplyMismatch
		}
	}
	// Added relations follow the base relations in the order their steps
	// added them, which is the overlay's slot order.
	for i := range database.replicatedRelations {
		slot := len(base.Relations) + i + 1
		if slot > replication.MaxRelationsPerBundle {
			return nil, ErrReplicatedApplyMismatch
		}
		result = append(result, database.replicatedRelations[i].relationTable(uint16(slot), apply.Placement.Range))
	}
	return result, nil
}

// replicatedApplyCheckpointMembers returns the exact dense ownership set used
// by apply, snapshot capture, receiver activation, and restart. Keeping this
// construction in one place prevents a newly added relation from escaping the
// checkpoint cut while still preserving the singleton member order.
func replicatedApplyCheckpointMembers(
	base ReplicatedShardStoreIdentity,
	database *database,
) ([]durable.NamedTable, error) {
	if database == nil || database.replicatedApplyTable == nil ||
		base.RelationCount == 0 ||
		len(base.Relations) != int(base.RelationCount) {
		return nil, ErrReplicatedApplyMismatch
	}
	capacity := int(base.RelationCount) + 1 + len(database.replicatedRelations)
	if database.replicatedCaptureTable != nil {
		capacity++
	}
	members := make([]durable.NamedTable, 0, capacity)
	members = append(members, durable.NamedTable{
		Name: replicatedstate.SystemTableName, Table: database.replicatedApplyTable,
	})
	for ordinal := range base.Relations {
		relation := base.Relations[ordinal]
		table := database.tables[relation.Table]
		if table == nil || table.collection == nil {
			return nil, fmt.Errorf(
				"%w: relation %q is unavailable", ErrReplicatedApplyMismatch, relation.Table,
			)
		}
		members = append(members, durable.NamedTable{
			Name: relation.Table, Table: table.collection,
		})
	}
	for i := range database.replicatedRelations {
		members = append(members, durable.NamedTable{
			Name: database.replicatedRelations[i].entry.Name, Table: database.replicatedRelations[i].table,
		})
	}
	if database.replicatedCaptureTable != nil {
		members = append(members, durable.NamedTable{
			Name:  replicatedstate.TransitionCaptureTableName,
			Table: database.replicatedCaptureTable,
		})
	}
	return members, nil
}

var replicatedGlobalIndexValidationDomain = []byte(
	"vibedb/sql/replicated-global-index-validation\x00",
)

var replicatedRelationApplyManifestDomain = []byte(
	"vibedb/sql/replicated-relation-apply-manifest\x00",
)

// replicatedRelationApplyManifestDigest is the portable deterministic schema
// contract shared by every replica. The retained catalog manifest separately
// authenticates each replica's local storage identities; those physical names
// must never enter replicated results, data-chain witnesses, or snapshot
// identities because healthy replicas necessarily use different files.
func replicatedRelationApplyManifestDigest(
	identity ReplicatedShardStoreIdentity,
) [sha256.Size]byte {
	return relationDescriptorDigest(replicatedRelationApplyManifestDomain, identity, false)
}

func replicatedGlobalIndexValidationDigest(
	base ReplicatedShardStoreIdentity,
	relation ReplicatedShardRelationIdentity,
	logicalManifest [sha256.Size]byte,
) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(replicatedGlobalIndexValidationDomain)
	_, _ = h.Write(logicalManifest[:])
	var fixed [40]byte
	binary.LittleEndian.PutUint64(fixed[0:8], base.RelationSchemaGeneration)
	binary.LittleEndian.PutUint16(fixed[8:10], relation.Relation)
	fixed[10] = relation.LocatorCount
	if relation.Unique {
		fixed[11] = 1
	}
	fixed[12] = byte(relation.KeyEncoding)
	fixed[13] = relation.KeyArity
	fixed[14] = relation.BucketBits
	binary.LittleEndian.PutUint64(fixed[16:24], relation.IndexID)
	binary.LittleEndian.PutUint64(fixed[24:32], relation.Incarnation)
	binary.LittleEndian.PutUint32(fixed[32:36], uint32(relation.TupleVersion))
	binary.LittleEndian.PutUint32(fixed[36:40], uint32(relation.MapperVersion))
	_, _ = h.Write(fixed[:])
	var result [sha256.Size]byte
	_ = h.Sum(result[:0])
	return result
}

type replicatedGlobalIndexMutationValidator struct {
	relation  ReplicatedShardRelationIdentity
	placement distribution.KeyRange
}

func (v replicatedGlobalIndexMutationValidator) ValidatePut(
	key, _ []byte,
) replicatedstate.MutationValidation {
	point, ok := v.relation.GlobalIndexStorageKeyPoint(key)
	if !ok {
		return replicatedstate.MutationValidationInvalid
	}
	if !v.placement.Contains(point) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

func (v replicatedGlobalIndexMutationValidator) ValidateDelete(
	key, _ []byte, _ bool,
) replicatedstate.MutationValidation {
	return v.ValidatePut(key, nil)
}

func (v replicatedGlobalIndexMutationValidator) ValidatePutOwnership(
	key, _ []byte,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	point, ok := v.relation.GlobalIndexStorageKeyPoint(key)
	if !ok {
		return replicatedstate.MutationValidationInvalid
	}
	if !owned.Contains(point) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

func (v replicatedGlobalIndexMutationValidator) ValidateDeleteOwnership(
	key, _ []byte,
	_ bool,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	return v.ValidatePutOwnership(key, nil, owned)
}

func (v replicatedGlobalIndexMutationValidator) ValidatePointOwnership(
	key []byte,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	return v.ValidatePutOwnership(key, nil, owned)
}

func (v replicatedGlobalIndexMutationValidator) GlobalIndexPlacementPoint(
	key []byte,
) (distribution.KeyspacePoint, bool) {
	return v.relation.GlobalIndexStorageKeyPoint(key)
}

func (v replicatedGlobalIndexMutationValidator) GlobalIndexPlacementRange() distribution.KeyRange {
	return v.placement
}

// prepareReplicatedApplyStorageLocked makes the hidden target and its
// descriptor durable, or validates the exact already-published target.
// The caller owns database.mu and is responsible for deciding whether a
// non-empty user table is legal before calling this common publication
// boundary.
func (d *database) prepareReplicatedApplyStorageLocked(
	expected ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
	persist func(*database) (bool, error),
) (ReplicatedApplyIdentity, error) {
	if d.catalog.ReplicatedApply != nil {
		if !replicatedApplyMetaMatchesOptions(d.catalog.ReplicatedApply, expected, options) {
			return ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
		}
		identity := d.catalog.ReplicatedApply.identity()
		if d.replicatedApplyTable == nil {
			return identity, fmt.Errorf(
				"%w: hidden table is not open", ErrReplicatedApplyMismatch,
			)
		}
		return identity, nil
	}

	// A prior definite descriptor failure may have retained an unpublished
	// candidate because detaching it from the transaction log could not yet
	// complete. Retry ownership discharge and cleanup before allocating a new
	// identity; never overwrite the only pointers to a still-registered store.
	if d.replicatedApplyTable != nil || d.replicatedApplyFile != nil ||
		d.replicatedCaptureTable != nil || d.replicatedCaptureFile != nil {
		if d.replicatedApplyTable == nil || d.replicatedApplyFile == nil ||
			(d.replicatedCaptureTable != nil) != (d.replicatedCaptureFile != nil) {
			return ReplicatedApplyIdentity{}, errors.New(
				"vibedb: incomplete unpublished replicated apply ownership",
			)
		}
		detachErr := d.detachReplicatedApplyTable(d.replicatedApplyTable)
		if d.replicatedCaptureTable != nil {
			detachErr = errors.Join(detachErr, d.detachReplicatedApplyTable(d.replicatedCaptureTable))
		}
		if detachErr != nil {
			return ReplicatedApplyIdentity{}, fmt.Errorf(
				"vibedb: retry unpublished replicated apply detach: %w", detachErr,
			)
		}
		path := d.replicatedApplyFile.Name()
		cleanupErr := d.discardUnpublishedStorageLocked(
			d.replicatedApplyTable, d.replicatedApplyFile, path,
		)
		if d.replicatedCaptureTable != nil {
			capturePath := d.replicatedCaptureFile.Name()
			cleanupErr = errors.Join(cleanupErr, d.discardUnpublishedStorageLocked(
				d.replicatedCaptureTable, d.replicatedCaptureFile, capturePath,
			))
		}
		d.replicatedApplyTable = nil
		d.replicatedApplyFile = nil
		d.replicatedCaptureTable = nil
		d.replicatedCaptureFile = nil
		if cleanupErr != nil {
			return ReplicatedApplyIdentity{}, fmt.Errorf(
				"vibedb: retry unpublished replicated apply cleanup: %w", cleanupErr,
			)
		}
	}
	// Generic detach recycles txn.vtm after discharging its conditional window.
	// That clean recycle retains a nonzero monotonic BaseSequence. Reset it before
	// publishing a new apply identity: the SQL descriptor is durable before the
	// checkpoint certificate, and recovery must be able to distinguish that
	// legitimate activation seam from deletion of an already-live certificate.
	if err := d.txnLog.ResetDischargedForCheckpointGroupActivation(); err != nil {
		return ReplicatedApplyIdentity{}, fmt.Errorf(
			"vibedb: prepare replicated checkpoint activation baseline: %w", err,
		)
	}

	reserved := d.catalog.ReplicatedChildApply
	if reserved != nil && !replicatedApplyMetaMatchesOptions(reserved, expected, options) {
		return ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	identity, err := d.createReplicatedApplyStorageLocked(expected, options, reserved)
	if err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	if reserved != nil && !identity.Equal(reserved.identity()) {
		return ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
	}
	previousPending := d.catalogWritePending
	stored := replicatedApplyMetaFromIdentity(identity)
	d.catalog.ReplicatedApply = &stored
	d.catalog.ReplicatedChildApply = nil
	d.catalogWritePending = true
	var published bool
	if persist != nil {
		published, err = persist(d)
	} else {
		published, err = d.persistCatalogLocked()
	}
	if err == nil && !published {
		err = errors.New("catalog persistence returned without publication")
	}
	if err == nil {
		return identity, nil
	}
	publicationErr := fmt.Errorf("vibedb: publish replicated apply descriptor: %w", err)
	if published || errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		d.catalogWritePending = !published
		return identity, publicationErr
	}
	d.catalog.ReplicatedApply = nil
	if reserved != nil {
		owned := *reserved
		d.catalog.ReplicatedChildApply = &owned
	}
	d.catalogWritePending = previousPending
	path := d.replicatedApplyPath(&stored)
	detachErr := d.detachReplicatedApplyTable(d.replicatedApplyTable)
	if d.replicatedCaptureTable != nil {
		detachErr = errors.Join(detachErr, d.detachReplicatedApplyTable(d.replicatedCaptureTable))
	}
	if detachErr != nil {
		// Keep the unpublished candidate owned by the database. Closing or
		// unlinking it while the transaction log still names the handle would
		// leave stale catalog scope; the detach failure already makes retry unsafe.
		return ReplicatedApplyIdentity{}, errors.Join(
			publicationErr,
			fmt.Errorf(
				"vibedb: detach unpublished replicated apply storage: %w", detachErr,
			),
		)
	}
	cleanupErr := d.discardUnpublishedStorageLocked(
		d.replicatedApplyTable, d.replicatedApplyFile, path,
	)
	if d.replicatedCaptureTable != nil {
		capturePath := d.replicatedCapturePath(&stored)
		cleanupErr = errors.Join(cleanupErr, d.discardUnpublishedStorageLocked(
			d.replicatedCaptureTable, d.replicatedCaptureFile, capturePath,
		))
	}
	d.replicatedApplyTable = nil
	d.replicatedApplyFile = nil
	d.replicatedCaptureTable = nil
	d.replicatedCaptureFile = nil
	return ReplicatedApplyIdentity{}, errors.Join(publicationErr, cleanupErr)
}

func (d *database) createReplicatedApplyStorageLocked(
	base ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
	reserved *replicatedApplyMeta,
) (ReplicatedApplyIdentity, error) {
	if err := d.checkRetirementCapacityLocked(2); err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	if err := d.ensureDataDir(); err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	var storage, captureStorage string
	if reserved != nil {
		storage, captureStorage = reserved.Storage, reserved.CaptureStorage
		if validateReplicatedApplyMeta(reserved, &base) != nil ||
			!replicatedApplyMetaMatchesOptions(reserved, base, options) {
			return ReplicatedApplyIdentity{}, ErrReplicatedApplyMismatch
		}
	} else {
		var err error
		storage, err = d.newStorageIdentityLocked()
		if err != nil {
			return ReplicatedApplyIdentity{}, err
		}
		captureStorage, err = d.newStorageIdentityLocked()
		if err != nil || captureStorage == storage {
			return ReplicatedApplyIdentity{}, errors.Join(err, ErrReplicatedApplyMismatch)
		}
	}
	meta := newReplicatedApplyMeta(base, storage, captureStorage, options)
	path := d.replicatedApplyPath(&meta)
	file, err := createPublishableTableTemp(
		d.dataDir, "."+filepath.Base(path)+".tmp-",
	)
	if err != nil {
		return ReplicatedApplyIdentity{}, err
	}
	tmpPath := file.Name()
	collection, err := durable.Create(file, replicatedApplyDurableOptions(meta.SystemLimits))
	if err != nil {
		return ReplicatedApplyIdentity{}, errors.Join(err,
			d.discardUnpublishedStorageLocked(collection, file, tmpPath))
	}
	file, collection, err = d.publishTableStorageLocked(
		tmpPath, path, file, collection, replicatedApplyDurableOptions(meta.SystemLimits),
	)
	if err != nil {
		return ReplicatedApplyIdentity{}, fmt.Errorf(
			"vibedb: publish replicated apply storage: %w", err,
		)
	}
	if err := validateReplicatedApplyTable(
		collection, meta.SystemLimits, meta.Sidecars,
	); err != nil {
		return ReplicatedApplyIdentity{}, errors.Join(err,
			d.discardUnpublishedStorageLocked(collection, file, path))
	}
	if err = d.adoptReplicatedApplyTable(collection); err != nil {
		return ReplicatedApplyIdentity{}, errors.Join(err,
			d.discardUnpublishedStorageLocked(collection, file, path))
	}
	d.replicatedApplyFile = file
	d.replicatedApplyTable = collection
	return meta.identity(), nil
}

// ensureReplicatedCaptureStorageLocked lazily creates, publishes, and attaches
// the hidden split/schema capture table on first capture activation or
// non-empty capture snapshot receive. Shards that never split or run online
// schema capture avoid allocating capture files, FDs, goroutines, and cache
// budget altogether. Caller holds d.mu.Lock().
func (d *database) ensureReplicatedCaptureStorageLocked() (*durable.Table, error) {
	if d == nil || d.closed {
		return nil, ErrDatabaseClosed
	}
	if d.replicatedCaptureTable != nil {
		return d.replicatedCaptureTable, nil
	}
	meta := d.catalog.ReplicatedApply
	if meta == nil || d.txnLog == nil {
		return nil, ErrReplicatedApplyMismatch
	}
	if err := d.checkRetirementCapacityLocked(1); err != nil {
		return nil, err
	}
	if err := d.ensureDataDir(); err != nil {
		return nil, err
	}
	walBacked := d.checkpointGroup != nil && d.checkpointGroup.IsWALBacked()
	opts := replicatedCaptureDurableOptions(meta.CaptureLimits)
	if walBacked {
		opts = replicatedCaptureWALBackedDurableOptions(meta.CaptureLimits)
	}
	capturePath := d.replicatedCapturePath(meta)
	if d.checkpointGroup != nil {
		captureFile, capture, err := d.checkpointGroup.CreateAndAddMember(
			replicatedstate.TransitionCaptureTableName,
			capturePath,
			opts,
		)
		if err != nil {
			return nil, fmt.Errorf("vibedb: create replicated capture storage: %w", err)
		}
		d.replicatedCaptureFile = captureFile
		d.replicatedCaptureTable = capture
		return capture, nil
	}
	captureFile, err := createPublishableTableTemp(
		d.dataDir, "."+filepath.Base(capturePath)+".tmp-",
	)
	if err != nil {
		return nil, err
	}
	captureTemp := captureFile.Name()
	capture, err := durable.Create(captureFile, opts)
	if err != nil {
		return nil, errors.Join(err,
			d.discardUnpublishedStorageLocked(capture, captureFile, captureTemp))
	}
	captureFile, capture, err = d.publishTableStorageLocked(
		captureTemp, capturePath, captureFile, capture, opts,
	)
	if err != nil {
		return nil, fmt.Errorf("vibedb: publish replicated capture storage: %w", err)
	}
	if err := d.adoptReplicatedApplyTable(capture); err != nil {
		return nil, errors.Join(err,
			d.discardUnpublishedStorageLocked(capture, captureFile, capturePath))
	}
	d.replicatedCaptureFile = captureFile
	d.replicatedCaptureTable = capture
	return capture, nil
}

func (d *database) adoptReplicatedApplyTable(collection *durable.Table) error {
	if d != nil && d.adoptTable != nil {
		return d.adoptTable(collection)
	}
	return d.txnLog.AdoptTable(collection)
}

func (d *database) detachReplicatedApplyTable(collection *durable.Table) error {
	if d != nil && d.detachTable != nil {
		return d.detachTable(collection)
	}
	return d.txnLog.DetachTable(collection)
}

func replicatedStateBindingAt(
	identity ReplicatedShardStoreIdentity,
	owned distribution.KeyRange,
) replicatedstate.Binding {
	b := identity.Binding
	return replicatedstate.Binding{
		ClusterID:             replication.ID128(b.ClusterID),
		ClusterIncarnation:    replication.ID128(b.ClusterIncarnation),
		TopologyRecoveryEpoch: b.TopologyRecoveryEpoch,
		Distribution:          b.Distribution, Shard: b.Shard,
		AllocationGeneration:   b.AllocationGeneration,
		ShardIncarnation:       replication.ID128(b.ShardIncarnation),
		GroupID:                replication.ID128(b.GroupID),
		ActivePolicyGeneration: b.Authority.ActivePolicyGeneration,
		ProtectionEpoch:        b.Authority.ProtectionEpoch,
		OwnershipEpoch:         b.Authority.OwnershipEpoch,
		SchemaGeneration:       b.Authority.SchemaGeneration,
		RoutingVersion:         b.Authority.RoutingVersion,
		RouteGeneration:        b.Authority.RouteGeneration,
		OwnedRange:             owned,
	}
}

func replicatedStateTableLimits(limits ReplicatedShardStoreLimits) replicatedstate.TableLimits {
	return replicatedstate.TableLimits{
		MaxKeyBytes:          limits.MaxKeyBytes,
		MaxDocumentBytes:     limits.MaxDocumentBytes,
		MaxDistinctMutations: limits.MaxBatchDocuments,
		MaxBatchBytes:        limits.MaxBatchBytes,
	}
}

type replicatedSQLMutationValidator struct {
	conflict *replicatedConflictPlan
	// Machine apply is serial, but detached snapshot audits may share this
	// validator concurrently. The mutex gives the reusable owned scratch one
	// caller at a time; request-backed placement Scalars remain stack-local.
	mu               sync.Mutex
	primaryKeys      []string
	primary          vibejson.CompiledPointer
	primaries        []vibejson.CompiledPointer
	maxKeyBytes      int
	placement        replicatedSQLPlacementValidator
	keyScratch       []byte
	decodeScratch    []byte
	schema           *store.Schema
	meta             *tableMeta
	schemaTape       []vibejson.IndexEntry
	maxDocumentBytes int
}

type replicatedSQLPlacementValidator struct {
	mapper *distribution.NativeMapper
	target distribution.KeyRange
}

func (v *replicatedSQLMutationValidator) ValidateTableSchema(schema *store.Schema) bool {
	return v.schema != nil && schema != nil &&
		replicatedSchemaDigest(schemaMetaFrom(v.schema)) == replicatedSchemaDigest(schemaMetaFrom(schema))
}

func newReplicatedSQLMutationValidator(
	identity ReplicatedShardStoreIdentity,
	table *table,
	profile ReplicatedPlacementProfile,
) *replicatedSQLMutationValidator {
	primaries := table.primaries
	if len(primaries) == 0 && len(identity.UserPrimaryKeys) > 1 {
		primaries = make([]vibejson.CompiledPointer, len(identity.UserPrimaryKeys))
		for i, pk := range identity.UserPrimaryKeys {
			cp, _ := vibejson.CompilePointer(pk)
			primaries[i] = cp
		}
	}
	validator := &replicatedSQLMutationValidator{
		primaryKeys: cloneStringSlice(identity.UserPrimaryKeys),
		primary:     table.primary,
		primaries:   primaries,
		maxKeyBytes: identity.UserLimits.MaxKeyBytes,
		schema:      table.schema, meta: table.meta, maxDocumentBytes: identity.UserLimits.MaxDocumentBytes,
	}
	arity := len(identity.UserPrimaryKeys)
	if arity < 1 {
		arity = 1
	}
	mapper := distribution.NewNativeMapper(arity)
	validator.placement = replicatedSQLPlacementValidator{
		mapper: mapper, target: profile.Range,
	}
	return validator
}

func (v *replicatedSQLMutationValidator) appendEncodedKeyLocked(value []byte) ([]byte, error) {
	if len(v.primaryKeys) <= 1 {
		encoded, _, err := appendDocumentKey(
			v.keyScratch[:0], value, v.primaryKeys[0], v.primary, v.maxKeyBytes,
		)
		v.keyScratch = encoded
		return encoded, err
	}
	buf := v.keyScratch[:0]
	for i, cp := range v.primaries {
		var err error
		buf, _, err = appendDocumentKey(buf, value, v.primaryKeys[i], cp, v.maxKeyBytes-len(buf))
		if err != nil {
			v.keyScratch = buf
			return nil, err
		}
	}
	v.keyScratch = buf
	return buf, nil
}

// replicatedSchemaValidation classifies a refused document. A declared
// column's NOT NULL and type are data refusals the client sees as their own
// SQL class; every other failure (malformed JSON, a non-object root, the
// document bound) stays an invalid document.
func replicatedSchemaValidation(err error) replicatedstate.MutationValidation {
	var violation *store.SchemaViolationError
	switch {
	case !errors.As(err, &violation) || violation == nil || violation.Path == "":
		return replicatedstate.MutationValidationInvalid
	case violation.NotNull():
		return replicatedstate.MutationValidationNotNull
	default:
		return replicatedstate.MutationValidationType
	}
}

func (v *replicatedSQLMutationValidator) ValidatePut(
	key, value []byte,
) replicatedstate.MutationValidation {
	return v.ValidatePutAt(key, value, nil)
}

// ValidatePutAt judges a row being written. CHECK and predicate triggers read
// only the row and the statement's times, never this replica's clock, so every
// replica of the entry decides alike.
func (v *replicatedSQLMutationValidator) ValidatePutAt(key, value []byte, times *hlc.StatementTimes) replicatedstate.MutationValidation {
	return v.ValidatePutDetailed(key, value, times, nil)
}

// ValidatePutDetailed implements replicatedstate.DetailedMutationValidator,
// populating refusal with the exact PG16 SQLSTATE and column or constraint name
// without allocating.
func (v *replicatedSQLMutationValidator) ValidatePutDetailed(key, value []byte, times *hlc.StatementTimes, refusal *replicatedstate.MutationRefusal) replicatedstate.MutationValidation {
	v.mu.Lock()
	defer v.mu.Unlock()
	if validation := v.validateRowDetailedLocked(key, value, v.placement.target, refusal); validation != replicatedstate.MutationValidationAccept {
		return validation
	}
	if v.meta == nil || len(v.meta.Checks)+len(v.meta.Triggers) == 0 {
		return replicatedstate.MutationValidationAccept
	}
	return v.validateRowChecksDetailedLocked(value, times, refusal)
}

func (v *replicatedSQLMutationValidator) validateRowChecksDetailedLocked(value []byte, times *hlc.StatementTimes, refusal *replicatedstate.MutationRefusal) replicatedstate.MutationValidation {
	cc := v.meta.compiledConstraintsFor()
	if cc == nil || len(cc.checks) == 0 {
		return replicatedstate.MutationValidationAccept
	}
	first := 0
	if hasTriggerActions(v.meta) {
		first = len(v.meta.Triggers)
	}
	env := replayEnv(times)
	for i := first; i < len(cc.checks); i++ {
		if i < len(v.meta.Triggers) && v.meta.Triggers[i].special() {
			continue
		}
		check := &cc.checks[i]
		if check.runner.compileErr != nil {
			if refusal != nil {
				refusal.SQLState = replicatedstate.SQLStateInternalError
			}
			return replicatedstate.MutationValidationInvalid
		}
		r, err := check.runner.acquire()
		if err != nil {
			if refusal != nil {
				refusal.SQLState = replicatedstate.SQLStateInternalError
			}
			return replicatedstate.MutationValidationInvalid
		}
		r.rawSrc.Bind(value)
		env.bind(&r.exec.Options)
		violated, runErr := r.stmt.SelectsRow(&r.exec, &r.rawSrc)
		check.runner.release(r)
		if runErr != nil {
			if refusal != nil {
				refusal.SQLState = replicatedstate.SQLStateDataException
			}
			return replicatedstate.MutationValidationInvalid
		}
		if violated {
			if i < len(v.meta.Triggers) {
				if refusal != nil {
					refusal.SQLState = [5]byte{'P', '0', '0', '0', '1'}
					refusal.SetDetailString(v.meta.Triggers[i].Message)
				}
				return replicatedstate.MutationValidationInvalid
			}
			if refusal != nil {
				refusal.SQLState = replicatedstate.SQLStateCheckViolation
				ci := i - len(v.meta.Triggers)
				if ci >= 0 && ci < len(v.meta.CheckNames) && v.meta.CheckNames[ci] != "" {
					refusal.SetDetailString(v.meta.CheckNames[ci])
				} else {
					refusal.SetDetailString(check.sql)
				}
			}
			return replicatedstate.MutationValidationType
		}
	}
	return replicatedstate.MutationValidationAccept
}

func (v *replicatedSQLMutationValidator) validateRowDetailedLocked(key, value []byte, owned distribution.KeyRange, refusal *replicatedstate.MutationRefusal) replicatedstate.MutationValidation {
	if v.schema != nil {
		if err := validateDocument(v.schema, value, v.maxDocumentBytes, &v.schemaTape); err != nil {
			validation := replicatedSchemaValidation(err)
			if refusal != nil {
				var violation *store.SchemaViolationError
				if errors.As(err, &violation) && violation != nil {
					if violation.NotNull() {
						refusal.SQLState = replicatedstate.SQLStateNotNullViolation
					} else {
						refusal.SQLState = replicatedstate.SQLStateInvalidTextRep
					}
					if violation.Path != "" {
						refusal.SetDetailString(strings.TrimPrefix(violation.Path, "/"))
					}
				} else {
					refusal.SQLState = replicatedstate.SQLStateInvalidTextRep
				}
			}
			return validation
		}
	}
	encoded, err := v.appendEncodedKeyLocked(value)
	if errors.Is(err, durable.ErrKeyTooLarge) {
		if refusal != nil {
			refusal.SQLState = replicatedstate.SQLStateProgramLimit
		}
		return replicatedstate.MutationValidationTargetBound
	}
	if err != nil || !bytes.Equal(encoded, key) {
		if refusal != nil {
			refusal.SQLState = replicatedstate.SQLStateInvalidTextRep
		}
		return replicatedstate.MutationValidationInvalid
	}
	return v.validateOwnedKeyLocked(key, owned)
}

// ValidateImageRow checks a row that is already stored. CHECK constraints and
// triggers are rules for writing a row: they do not apply to it again.
func (v *replicatedSQLMutationValidator) ValidateImageRow(key, value []byte) replicatedstate.MutationValidation {
	return v.validateRow(key, value, v.placement.target)
}

func (v *replicatedSQLMutationValidator) validateRow(key, value []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.validateRowLocked(key, value, owned)
}

func (v *replicatedSQLMutationValidator) validateRowLocked(key, value []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {

	if v.schema != nil {
		if err := validateDocument(v.schema, value, v.maxDocumentBytes, &v.schemaTape); err != nil {
			return replicatedSchemaValidation(err)
		}
	}
	encoded, err := v.appendEncodedKeyLocked(value)
	if errors.Is(err, durable.ErrKeyTooLarge) {
		return replicatedstate.MutationValidationTargetBound
	}
	if err != nil || !bytes.Equal(encoded, key) {
		return replicatedstate.MutationValidationInvalid
	}
	return v.validateOwnedKeyLocked(key, owned)
}

func (v *replicatedSQLMutationValidator) ValidateDelete(
	key, current []byte,
	found bool,
) replicatedstate.MutationValidation {
	return v.ValidateDeleteOwnership(key, current, found, v.placement.target)
}

// ValidatePutOwnership checks a row's schema, key and placement. The rules for
// writing it are ValidatePutAt's, which apply runs first.
func (v *replicatedSQLMutationValidator) ValidatePutOwnership(
	key, value []byte,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	return v.validateRow(key, value, owned)
}

func (v *replicatedSQLMutationValidator) ValidateDeleteOwnership(
	key, current []byte,
	found bool,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	if found {
		return v.validateRow(key, current, owned)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.validateOwnedKeyLocked(key, owned)
}

func (v *replicatedSQLMutationValidator) ValidatePointOwnership(
	key []byte,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.validateOwnedKeyLocked(key, owned)
}

func (v *replicatedSQLMutationValidator) validateOwnedKeyLocked(
	key []byte,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	point, ok := v.pointForEncodedKeyLocked(key)
	if !ok {
		return replicatedstate.MutationValidationInvalid
	}
	if !owned.Contains(point) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

// pointForEncodedKeyLocked maps the already-validated primary-key encoding.
// Replicated placement freezes the shard key to that same primary key, so this
// avoids reparsing the document and bounds decode scratch by the compact key
// profile plus canonical-number expansion, never by document size.
func (v *replicatedSQLMutationValidator) pointForEncodedKeyLocked(
	key []byte,
) (distribution.KeyspacePoint, bool) {
	arity := len(v.primaryKeys)
	if arity < 1 || arity > distribution.KeyspaceWidth {
		return distribution.KeyspacePoint{}, false
	}
	var scalars [distribution.KeyspaceWidth]distribution.Scalar
	decoded := v.decodeScratch[:0]
	offset := 0
	for i := 0; i < arity; i++ {
		if offset >= len(key) {
			v.decodeScratch = decoded
			return distribution.KeyspacePoint{}, false
		}
		component, nextDecoded, next, err := orderedkey.DecodeComponent(decoded, key, offset)
		decoded = nextDecoded
		if err != nil || component.Descending || component.Kind == orderedkey.KindNull {
			v.decodeScratch = decoded
			return distribution.KeyspacePoint{}, false
		}
		payload := decoded[component.PayloadStart:component.PayloadEnd]
		switch component.Kind {
		case orderedkey.KindString:
			scalars[i] = distribution.NewString(byteview.String(payload))
		case orderedkey.KindNumber:
			var scalarErr error
			scalars[i], scalarErr = distribution.NewNumber(byteview.String(payload))
			if scalarErr != nil {
				v.decodeScratch = decoded
				return distribution.KeyspacePoint{}, false
			}
		default:
			v.decodeScratch = decoded
			return distribution.KeyspacePoint{}, false
		}
		offset = next
	}
	v.decodeScratch = decoded
	if offset != len(key) {
		return distribution.KeyspacePoint{}, false
	}
	point, err := v.placement.mapper.PointFor(scalars[:arity])
	if err != nil {
		return distribution.KeyspacePoint{}, false
	}
	return point, true
}

func (a *ReplicatedApply) observeMutationAttempt(
	keys replicatedstate.AttemptedMutationKeys,
	updateErr error,
) {
	if a == nil || a.table == nil || keys.Len() == 0 {
		return
	}
	// The core invokes this only while the wrapper still holds database.mu.
	// A generation move proves publication; a sticky persistence failure makes
	// the in-process outcome uncertain. A checkpoint-group decision failure can
	// report the same uncertainty without changing either table signal, so
	// its explicit outcome-unknown classification also advances conservatively.
	if a.attemptState == replicatedAttemptIdle ||
		(a.table.collection.Generation() == a.attemptGeneration &&
			a.table.collection.PersistenceError() == nil &&
			!errors.Is(updateErr, durable.ErrCommitOutcomeUnknown) &&
			!(a.attemptState == replicatedAttemptBatch && updateErr == nil)) {
		return
	}
	if a.table.conflicts.recordWriteIfNoActive() {
		return
	}
	a.attemptKeys.keys = keys
	a.table.conflicts.recordBinary(&a.attemptKeys)
	a.attemptKeys.keys = replicatedstate.AttemptedMutationKeys{}
}

func (a *ReplicatedApply) checkLocked() error {
	if a == nil || a.database == nil || a.machine == nil || a.closed ||
		a.database.closed || a.database.replicatedApplyClaim != a {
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
	base := a.database.catalog.ReplicatedShardStore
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
		(connector.exclusive && !a.exclusiveConnector) {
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
	if core.replicatedApplyClaim != a {
		return ErrReplicatedApplyClosed
	}
	if a.walBaseState != walBaseIdle {
		return ErrReplicatedApplyBusy
	}
	connector.closed = true
	connector.exclusive = false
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
	if core.replicatedApplyClaim != a {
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
	core.replicatedApplyClaim = nil
	core.mu.Unlock()
	a.readReuseMu.Lock()
	readReuse := a.readReuse
	a.readReuseMu.Unlock()
	if readReuse != nil {
		readReuse.shutdown()
	}
	if a.exclusiveConnector {
		connector.exclusive = false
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

// BeginRangeSplitCapture installs or recovers the exact source transition log
// in the capture target reserved at first apply activation. The database
// lock orders this cold control operation before subsequent committed apply.
func (a *ReplicatedApply) BeginRangeSplitCapture(
	partitioner *rangesplit.Partitioner,
) (*rangesplit.SourceCapture, error) {
	if a == nil || a.database == nil || partitioner == nil {
		return nil, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil ||
		a.database.catalog.ReplicatedShardStore == nil {
		return nil, errors.Join(err, ErrReplicatedApplyMismatch)
	}
	if err := validateReplicatedSplitRelations(
		a.database.replicatedBundleIdentityLocked(*a.database.catalog.ReplicatedShardStore),
		partitioner, ErrReplicatedApplyMismatch,
	); err != nil {
		return nil, err
	}
	if attached := a.machine.ActiveTransitionCapture(); attached != nil {
		active, ok := attached.(*rangesplit.SourceCapture)
		if !ok || active.PartitionerDigest() != partitioner.Digest() {
			return nil, replicatedstate.ErrSplitCaptureActivation
		}
		return active, nil
	}
	captureTable, err := a.database.ensureReplicatedCaptureStorageLocked()
	if err != nil {
		return nil, err
	}
	if err := a.machine.AttachTransitionCaptureTarget(replicatedstate.TransitionCaptureTarget{
		Name:  replicatedstate.TransitionCaptureTableName,
		Table: captureTable,
	}); err != nil {
		return nil, err
	}
	capture, err := rangesplit.NewSourceCapture(
		partitioner, replicatedstate.TransitionCaptureTableName,
		captureTable,
	)
	if err != nil {
		return nil, err
	}
	if err = a.machine.BeginTransitionCapture(capture); err != nil {
		return nil, err
	}
	return capture, nil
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

// RangeSplitSourceCut returns one coherent apply cut. When ancestor names the
// plan of the split capture attached at that cut, it also returns the capture
// head proven at exactly that cut. Apply holds the database write lock, so the
// cut and the capture cannot straddle an applied entry. A capture recording
// another plan, or none, yields head zero.
func (a *ReplicatedApply) RangeSplitSourceCut(ancestor *rangesplit.SourceCaptureDescriptor) (*replicatedstate.ReadSnapshot, uint64, error) {
	if a == nil || a.database == nil {
		return nil, 0, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return nil, 0, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return nil, 0, err
	}
	if base := a.database.catalog.ReplicatedShardStore; base == nil || base.RelationCount == 0 {
		return nil, 0, ErrReplicatedApplyMismatch
	}
	cut, err := a.machine.Snapshot()
	if err != nil || ancestor == nil {
		return cut, 0, err
	}
	capture, ok := a.machine.ActiveTransitionCapture().(*rangesplit.SourceCapture)
	if !ok || capture == nil || capture.PartitionerDigest() != ancestor.PlanDigest {
		return cut, 0, nil
	}
	head, err := rangeSplitCaptureHeadAtLocked(capture, cut.State(), *ancestor)
	if err != nil {
		return nil, 0, errors.Join(err, cut.Close())
	}
	return cut, head, nil
}

// rangeSplitCaptureHeadAtLocked proves a retained descriptor is an ancestor of
// the exact observed source publication. Controller files can lag committed
// Raft entries (including the terminal seal); they are not the live capture
// head.
func rangeSplitCaptureHeadAtLocked(
	capture *rangesplit.SourceCapture, state replicatedstate.State, ancestor rangesplit.SourceCaptureDescriptor,
) (uint64, error) {
	current, err := capture.Descriptor()
	if err != nil {
		return 0, err
	}
	if current.Head.Applied != state.Applied || current.Head.Term != state.LastTerm ||
		current.Head.EntryDigest != state.LastEntryDigest || current.Head.DataChainDigest != state.DataChainDigest ||
		current.Head.BaseDigest != state.SnapshotBaseDigest || current.Head.RouteGeneration != state.Binding.RouteGeneration ||
		current.Coordinates.OwnershipEpoch != state.Binding.OwnershipEpoch ||
		current.Coordinates.RoutingVersion != state.Binding.RoutingVersion || current.Coordinates.RouteGeneration != state.Binding.RouteGeneration {
		return 0, rangesplit.ErrSourceCapture
	}
	var workspace rangesplit.SourceCaptureWorkspace
	if err := capture.ValidateDescriptorAncestor(ancestor, &workspace); err != nil {
		return 0, err
	}
	return current.Head.Applied, nil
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

// PointReadInto serves one dense relation from an exact replicated publication
// cut. It does not resolve table names and the applied floor is explicit.
func (a *ReplicatedApply) PointReadInto(
	relation replication.RelationID,
	key []byte,
	minimumApplied uint64,
	maxValueBytes int,
	dst []byte,
) (replicatedstate.PointReadResult, error) {
	return a.PointReadAdmittedInto(relation, key, minimumApplied, maxValueBytes, dst, nil)
}

// PointReadAdmittedInto is PointReadInto with the machine's exact response
// admission; see replicatedstate.Machine.PointReadAdmittedInto.
func (a *ReplicatedApply) PointReadAdmittedInto(
	relation replication.RelationID,
	key []byte,
	minimumApplied uint64,
	maxValueBytes int,
	dst []byte,
	admission replicatedstate.PointReadAdmission,
) (replicatedstate.PointReadResult, error) {
	if a == nil || a.database == nil {
		return replicatedstate.PointReadResult{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.PointReadResult{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.PointReadResult{}, err
	}
	return a.machine.PointReadAdmittedInto(relation, key, minimumApplied, maxValueBytes, dst, admission)
}

// TransactionRecoveryReadInto forwards the closed hidden-state recovery read
// to the replicated machine under the same live apply/activation fence as an
// ordinary replicated point read. The caller owns both bounded arenas; SQL
// names, planning, and the legacy local transaction journal are not involved.
func (a *ReplicatedApply) TransactionRecoveryReadInto(
	request replicatedstate.TransactionRecoveryReadRequest,
	records []replicatedstate.TransactionRecoveryRecord,
	payload []byte,
) (replicatedstate.TransactionRecoveryReadResult, error) {
	if a == nil || a.database == nil {
		return replicatedstate.TransactionRecoveryReadResult{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.TransactionRecoveryReadResult{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.TransactionRecoveryReadResult{}, err
	}
	return a.machine.TransactionRecoveryReadInto(request, records, payload)
}

// RequestLedgerReadInto forwards one full-key hidden request-ledger read under
// the same live apply/activation fence as transaction recovery. The result
// aliases dst and never exposes the private system table or relation ID.
func (a *ReplicatedApply) RequestLedgerReadInto(
	request replicatedstate.RequestLedgerReadRequest,
	dst []byte,
) (replicatedstate.RequestLedgerReadResult, error) {
	if a == nil || a.database == nil {
		return replicatedstate.RequestLedgerReadResult{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.RequestLedgerReadResult{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.RequestLedgerReadResult{}, err
	}
	return a.machine.RequestLedgerReadInto(request, dst)
}

// DataReadCutInto captures a data-only cut under the live apply and catalog
// activation fences. The caller supplies a quorum-derived floor and reusable
// storage, and must enforce the captured ownership range before SQL evaluation.
func (a *ReplicatedApply) DataReadCutInto(
	relations []replication.RelationID, minimumApplied uint64, dst *replicatedstate.DataReadCut,
) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return err
	}
	return a.machine.DataReadCutInto(relations, minimumApplied, dst)
}

// CommittedReadCutInto is DataReadCutInto of every relation under read's intent
// rule.
func (a *ReplicatedApply) CommittedReadCutInto(
	read replicatedstate.CommittedRead, minimumApplied uint64, dst *replicatedstate.DataReadCut,
) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return err
	}
	return a.machine.CommittedReadCutInto(read, minimumApplied, dst)
}

// ArmAsOf arms the underlying replicated state machine's before-image history
// window and returns its history floor timestamp.
func (a *ReplicatedApply) ArmAsOf() (hlc.Timestamp, error) {
	if a == nil || a.database == nil {
		return hlc.Timestamp{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return hlc.Timestamp{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return hlc.Timestamp{}, err
	}
	return a.machine.ArmAsOf()
}

// AsOfFloor reports the underlying state machine's before-image history floor
// and whether the before-image window is currently armed.
func (a *ReplicatedApply) AsOfFloor() (hlc.Timestamp, bool) {
	if a == nil || a.database == nil {
		return hlc.Timestamp{}, false
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return hlc.Timestamp{}, false
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return hlc.Timestamp{}, false
	}
	return a.machine.AsOfFloor()
}

// DataReadCutAsOfInto captures a timestamped historical cut at at under the
// live apply and catalog activation fences.
func (a *ReplicatedApply) DataReadCutAsOfInto(
	relations []replication.RelationID, at hlc.Timestamp, minimumApplied uint64, dst *replicatedstate.AsOfReadCut,
) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return err
	}
	return a.machine.DataReadCutAsOfInto(relations, at, minimumApplied, dst)
}

// SnapshotArtifactCut captures one coherent, read-only system/relation/capture
// cut for streaming snapshot export. The returned handle owns every durable
// table snapshot until Close; it carries no SQL session or serving authority.
func (a *ReplicatedApply) SnapshotArtifactCut() (*replicatedstate.ReadSnapshot, error) {
	if a == nil || a.database == nil {
		return nil, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return nil, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return nil, err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil || base.RelationCount == 0 {
		return nil, ErrReplicatedApplyMismatch
	}
	// An artifact cut is exported, backed up, or split from: it must name the
	// group's durable cut. A snapshot cut alone is device-silent and may sit
	// above the certificate, so certify first.
	if group := a.database.checkpointGroup; group != nil {
		if err := group.Checkpoint(); err != nil {
			return nil, err
		}
	}
	return a.machine.Snapshot()
}

// SnapshotArtifactCutAt is the live-backup source boundary. The floor must be
// obtained from the serving leader's quorum ReadIndex; a behind local apply is
// rejected rather than silently weakening the cut.
func (a *ReplicatedApply) SnapshotArtifactCutAt(minimumApplied uint64) (*replicatedstate.ReadSnapshot, error) {
	if minimumApplied == 0 {
		return nil, replicatedstate.ErrReadBehind
	}
	cut, err := a.SnapshotArtifactCut()
	if err != nil {
		return nil, err
	}
	if cut.Fence().Applied < minimumApplied {
		_ = cut.Close()
		return nil, replicatedstate.ErrReadBehind
	}
	return cut, nil
}

// RangeSplitSnapshot returns the same coherent full apply cut through the
// narrow split-source capability consumed by the distributed split runtime.
func (a *ReplicatedApply) RangeSplitSnapshot() (*replicatedstate.ReadSnapshot, error) {
	return a.SnapshotArtifactCut()
}

// RangeSplitRelationManifestDigest returns the machine-authenticated logical
// relation bundle identity without exposing the machine itself.
func (a *ReplicatedApply) RangeSplitRelationManifestDigest() ([sha256.Size]byte, error) {
	if a == nil || a.database == nil {
		return [sha256.Size]byte{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return [sha256.Size]byte{}, err
	}
	return a.machine.RelationManifestDigest()
}

// SchemaApplyContractDigest returns the exact replicated command/result
// contract for schema rollout fencing. It never exposes the underlying state
// machine and fails once an ordered schema transition has fenced this bundle.
func (a *ReplicatedApply) SchemaApplyContractDigest() ([sha256.Size]byte, error) {
	if a == nil || a.database == nil {
		return [sha256.Size]byte{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return [sha256.Size]byte{}, err
	}
	return a.machine.ApplyContractDigest()
}

// RangeSplitCaptureCount is an O(1) recovery guard for a persisted capture
// descriptor. Zero proves that no matching capture target exists locally.
func (a *ReplicatedApply) RangeSplitCaptureCount() (uint64, error) {
	if a == nil || a.database == nil {
		return 0, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return 0, errors.Join(err, ErrReplicatedApplyMismatch)
	}
	if a.database.replicatedCaptureTable == nil {
		return 0, nil
	}
	return a.database.replicatedCaptureTable.Len(), nil
}

// ActiveRangeSplitCapture returns the currently attached split capture when it
// matches partitioner, nil when no capture is attached, or an error if another
// capture is active or the apply handle is unusable.
func (a *ReplicatedApply) ActiveRangeSplitCapture(
	partitioner *rangesplit.Partitioner,
) (*rangesplit.SourceCapture, error) {
	if a == nil || a.database == nil {
		return nil, ErrReplicatedApplyClosed
	}
	if partitioner == nil {
		return nil, ErrReplicatedApplyMismatch
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return nil, err
	}
	attached := a.machine.ActiveTransitionCapture()
	if attached == nil {
		return nil, nil
	}
	active, ok := attached.(*rangesplit.SourceCapture)
	if !ok || active == nil || active.PartitionerDigest() != partitioner.Digest() {
		return nil, replicatedstate.ErrSplitCaptureActivation
	}
	return active, nil
}

// ReclaimRetiredSplitCapture removes one bounded batch of records from the
// retired split capture table once CommandSplitCaptureRetire has detached
// the capture and the shard's ownership epoch has advanced past
// sourceOwnershipEpoch. Apply drains the same backlog one batch per entry.
func (a *ReplicatedApply) ReclaimRetiredSplitCapture(
	header [32]byte,
	sourceOwnershipEpoch uint64,
	limit int,
) (bool, error) {
	if a == nil || a.database == nil {
		return false, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return false, err
	}
	return a.machine.ReclaimRetiredSplitCapture(header, sourceOwnershipEpoch, limit)
}

// RangeSplitCaptureHeaderDigest verifies the persisted split capture header
// against partitioner and returns its SHA-256 digest for fenced reclamation.
func (a *ReplicatedApply) RangeSplitCaptureHeaderDigest(
	partitioner *rangesplit.Partitioner,
) ([32]byte, bool, error) {
	if a == nil || a.database == nil {
		return [32]byte{}, false, ErrReplicatedApplyClosed
	}
	if partitioner == nil {
		return [32]byte{}, false, ErrReplicatedApplyMismatch
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return [32]byte{}, false, err
	}
	if a.database.replicatedCaptureTable == nil {
		return [32]byte{}, false, nil
	}
	var zero [8]byte
	raw, found, err := a.database.replicatedCaptureTable.AppendRaw(nil, zero[:])
	if err != nil || !found {
		return [32]byte{}, false, err
	}
	digest, err := partitioner.VerifyCaptureHeaderDigest(raw)
	if err != nil {
		return [32]byte{}, false, err
	}
	return digest, true, nil
}

// BuildBundleSnapshotBase captures and certifies the hidden apply image plus
// every fixed bundle relation at one database-snapshot cut. The certificate is
// small; the durable member images are transported under its authenticated
// relation manifest and checkpoint-group membership.
func (a *ReplicatedApply) BuildBundleSnapshotBase() (
	*pb.Snapshot,
	replicatedstate.SnapshotArtifactManifest,
	error,
) {
	if a == nil || a.database == nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return nil, replicatedstate.SnapshotArtifactManifest{}, err
	}
	base := a.database.catalog.ReplicatedShardStore
	if base == nil || base.RelationCount == 0 {
		return nil, replicatedstate.SnapshotArtifactManifest{}, ErrReplicatedApplyMismatch
	}
	return a.machine.BuildBundleSnapshotBase()
}

// ApplyNormal implements raftmodel.StateMachine under the SQL publication
// lock, pairing durable user/system mutation with conflict-clock publication.
func (a *ReplicatedApply) ApplyNormal(
	meta raftmodel.ApplyMeta,
	data []byte,
) (raftmodel.Publication, error) {
	publication, _, err := a.applyNormal(meta, data, false)
	return publication, err
}

// ApplyNormalWithCompletion carries the original durable result to the Raft
// settlement lane without changing explicit post-apply lookup semantics.
func (a *ReplicatedApply) ApplyNormalWithCompletion(
	meta raftmodel.ApplyMeta, data []byte,
) (raftmodel.Publication, []byte, error) {
	return a.applyNormal(meta, data, true)
}

func (a *ReplicatedApply) applyNormal(
	meta raftmodel.ApplyMeta, data []byte, captureCompletion bool,
) (raftmodel.Publication, []byte, error) {
	if a == nil || a.database == nil {
		return raftmodel.Publication{}, nil, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return raftmodel.Publication{}, nil, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return raftmodel.Publication{}, nil, err
	}
	a.attemptGeneration = a.table.collection.Generation()
	a.attemptState = replicatedAttemptSingle
	var publication raftmodel.Publication
	var completion []byte
	var err error
	if captureCompletion {
		publication, completion, err = a.machine.ApplyNormalWithCompletion(meta, data)
	} else {
		publication, err = a.machine.ApplyNormal(meta, data)
	}
	a.attemptState = replicatedAttemptIdle
	a.attemptGeneration = 0
	return publication, completion, err
}

// ApplyNormalBatch implements raftmodel.NormalBatchStateMachine under one SQL
// publication lock. The underlying Machine publishes an exact prefix through
// one checkpoint-group transaction and reports the union of its logically
// attempted user keys to the conflict clock.
func (a *ReplicatedApply) ApplyNormalBatch(
	entries []raftmodel.NormalApply,
	dataChainWitnesses [][32]byte,
) (int, raftmodel.Publication, error) {
	clear(dataChainWitnesses[:min(len(entries), len(dataChainWitnesses))])
	if a == nil || a.database == nil {
		return 0, raftmodel.Publication{}, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	a.attemptGeneration = a.table.collection.Generation()
	a.attemptState = replicatedAttemptBatch
	applied, publication, err := a.machine.ApplyNormalBatch(entries, dataChainWitnesses)
	a.attemptState = replicatedAttemptIdle
	a.attemptGeneration = 0
	return applied, publication, err
}

// ApplyNormalBatchWithCompletions is ApplyNormalBatch with bounded original
// result capture for the direct settlement lane.
func (a *ReplicatedApply) ApplyNormalBatchWithCompletions(
	entries []raftmodel.NormalApply,
	dataChainWitnesses [][32]byte,
	completions *raftmodel.NormalApplyBatchCompletions,
) (int, raftmodel.Publication, error) {
	if completions == nil {
		return a.ApplyNormalBatch(entries, dataChainWitnesses)
	}
	completions.Reset()
	clear(dataChainWitnesses[:min(len(entries), len(dataChainWitnesses))])
	if a == nil || a.database == nil {
		return 0, raftmodel.Publication{}, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return 0, raftmodel.Publication{}, err
	}
	a.attemptGeneration = a.table.collection.Generation()
	a.attemptState = replicatedAttemptBatch
	applied, publication, err := a.machine.ApplyNormalBatchWithCompletions(
		entries, dataChainWitnesses, completions,
	)
	if err == nil && applied > 0 {
		a.batchCompletionBatches++
		captured := 0
		complete := true
		for index := 0; index < applied; index++ {
			if len(entries[index].Data) == 0 {
				continue
			}
			if _, ok := completions.Completion(index); ok {
				captured++
			} else {
				complete = false
			}
		}
		a.batchCompletionEntries += uint64(captured)
		if complete {
			a.batchCompletionComplete++
		}
	}
	a.attemptState = replicatedAttemptIdle
	a.attemptGeneration = 0
	return applied, publication, err
}

// BatchCompletionStats returns a detached fast-settlement counter cut.
func (a *ReplicatedApply) BatchCompletionStats() ReplicatedApplyBatchCompletionStats {
	if a == nil || a.database == nil {
		return ReplicatedApplyBatchCompletionStats{}
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if a.checkLocked() != nil {
		return ReplicatedApplyBatchCompletionStats{}
	}
	return ReplicatedApplyBatchCompletionStats{
		Batches: a.batchCompletionBatches, Entries: a.batchCompletionEntries,
		CompleteBatches: a.batchCompletionComplete,
	}
}

// ApplyConfiguration implements raftmodel.StateMachine under the SQL
// publication lock.
func (a *ReplicatedApply) ApplyConfiguration(
	meta raftmodel.ApplyMeta,
	conf *pb.ConfState,
) (raftmodel.Publication, error) {
	if a == nil || a.database == nil {
		return raftmodel.Publication{}, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	return a.machine.ApplyConfiguration(meta, conf)
}

// InstallSnapshot implements raftmodel.StateMachine. The underlying machine
// initializes from its exact static bootstrap or binds an already-staged exact
// candidate to a certified immutable Raft base.
func (a *ReplicatedApply) InstallSnapshot(
	snapshot *pb.Snapshot,
) (raftmodel.Publication, error) {
	if a == nil || a.database == nil {
		return raftmodel.Publication{}, ErrReplicatedApplyClosed
	}
	a.database.mu.Lock()
	defer a.database.mu.Unlock()
	if err := a.checkLocked(); err != nil {
		return raftmodel.Publication{}, err
	}
	if a.walBaseState >= walBaseSelectActive {
		return raftmodel.Publication{}, ErrReplicatedApplyBusy
	}
	pending := a.activationBasePending
	if pending != ([sha256.Size]byte{}) {
		certificate, err := replicatedstate.OpenSnapshotBase(snapshot)
		if err != nil || certificate.Digest != pending {
			return raftmodel.Publication{}, errors.Join(
				ErrReplicatedApplyBasePending, err,
			)
		}
	}
	publication, err := a.machine.InstallSnapshot(snapshot)
	if err == nil && pending != ([sha256.Size]byte{}) {
		if a.database.checkpointGroup == nil {
			return publication, ErrReplicatedApplyMismatch
		}
		if err = a.database.checkpointGroup.Checkpoint(); err != nil {
			return publication, err
		}
		a.activationBasePending = [sha256.Size]byte{}
		a.database.replicatedSeedPending = false
	}
	return publication, err
}

// AdmitCommand delegates the bounded, non-reserving pre-proposal check. A nil
// result does not grant serving or reserve session capacity.
func (a *ReplicatedApply) AdmitCommand(data []byte) error {
	return a.AdmitCommandAt(data, hlc.Timestamp{})
}

// AdmitCommandAt is AdmitCommand with the proposing leader's estimate of the
// commit clock its entry will apply at (replicatedstate.Machine.AdmitCommandAt).
func (a *ReplicatedApply) AdmitCommandAt(data []byte, leaderClock hlc.Timestamp) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return err
	}
	err := a.machine.AdmitCommandAt(data, leaderClock)
	if err == nil {
		return nil
	}
	// Machine admission returns the exact first causal error even when that
	// error poisons the durable apply boundary. Attach the constant-size health
	// result so a Runtime can terminally classify the first failure rather than
	// discovering ErrApplyPoisoned only on a later proposal.
	if _, healthErr := a.machine.SessionCapacityState(); healthErr != nil {
		return errors.Join(err, healthErr)
	}
	return err
}

// LookupCompletion returns an owned exact completion envelope.
func (a *ReplicatedApply) LookupCompletion(
	data []byte,
) (replicatedstate.CompletionLookup, error) {
	if a == nil || a.database == nil {
		return replicatedstate.CompletionLookup{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.CompletionLookup{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.CompletionLookup{}, err
	}
	return a.machine.LookupCompletion(data)
}

// LookupCompletionInto returns an exact completion in caller-owned storage.
// The destination contract is defined by
// [replicatedstate.Machine.LookupCompletionInto].
func (a *ReplicatedApply) LookupCompletionInto(
	data []byte,
	dst []byte,
) (replicatedstate.CompletionLookup, error) {
	if a == nil || a.database == nil {
		return replicatedstate.CompletionLookup{}, ErrReplicatedApplyClosed
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if err := a.checkLocked(); err != nil {
		return replicatedstate.CompletionLookup{}, err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		return replicatedstate.CompletionLookup{}, err
	}
	return a.machine.LookupCompletionInto(data, dst)
}

// BeginCompletionLookupBatch captures one exact completion snapshot and holds
// the SQL publication fence until EndCompletionLookupBatch. Every lookup in
// the batch observes the same activated ReplicatedApply owner and durable cut.
func (a *ReplicatedApply) BeginCompletionLookupBatch(
	workspace *CompletionLookupWorkspace,
	expected raftmodel.Publication,
) error {
	if a == nil || a.database == nil {
		return ErrReplicatedApplyClosed
	}
	if workspace == nil || workspace.owner != nil {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	a.database.mu.RLock()
	if err := a.checkLocked(); err != nil {
		a.database.mu.RUnlock()
		return err
	}
	if err := a.checkActivationBaseLocked(); err != nil {
		a.database.mu.RUnlock()
		return err
	}
	if err := a.machine.BeginCompletionLookupBatch(&workspace.machine, expected); err != nil {
		a.database.mu.RUnlock()
		return err
	}
	workspace.owner = a
	return nil
}

// LookupCompletionIntoWorkspace resolves one command through the exact cut
// held by BeginCompletionLookupBatch into caller-owned result storage.
func (a *ReplicatedApply) LookupCompletionIntoWorkspace(
	workspace *CompletionLookupWorkspace,
	data []byte,
	dst []byte,
) (replicatedstate.CompletionLookup, error) {
	if workspace == nil || workspace.owner != a {
		return replicatedstate.CompletionLookup{}, replicatedstate.ErrCompletionWorkspaceBusy
	}
	return a.machine.LookupCompletionIntoWorkspace(&workspace.machine, data, dst)
}

// EndCompletionLookupBatch releases the exact completion snapshot and SQL
// publication fence. The workspace remains warm for a later batch.
func (a *ReplicatedApply) EndCompletionLookupBatch(
	workspace *CompletionLookupWorkspace,
) error {
	if a == nil || a.database == nil || workspace == nil || workspace.owner != a {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	workspace.owner = nil
	err := a.machine.EndCompletionLookupBatch(&workspace.machine)
	a.database.mu.RUnlock()
	return err
}

// Release drops every inactive reusable snapshot buffer retained by workspace.
func (workspace *CompletionLookupWorkspace) Release() error {
	if workspace == nil {
		return nil
	}
	if workspace.owner != nil {
		return replicatedstate.ErrCompletionWorkspaceBusy
	}
	return workspace.machine.Release()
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
	identity := a.database.catalog.ReplicatedShardStore
	if identity == nil || identity.RelationCount == 0 ||
		identity.RelationCount > uint16(len((ReplicatedApplyResourceStats{}).Relations)) ||
		a.database.replicatedApplyTable == nil {
		return ReplicatedApplyResourceStats{}, ErrReplicatedApplyMismatch
	}
	var captureStats durable.Stats
	if a.database.replicatedCaptureTable != nil {
		captureStats = a.database.replicatedCaptureTable.Stats()
	}
	result := ReplicatedApplyResourceStats{
		Publication:   a.machine.Published(),
		System:        a.database.replicatedApplyTable.Stats(),
		Capture:       captureStats,
		RelationCount: identity.RelationCount,
	}
	for ordinal := uint16(0); ordinal < identity.RelationCount; ordinal++ {
		relation := identity.Relations[ordinal]
		table := a.database.tables[relation.Table]
		if table == nil || table.collection == nil {
			return ReplicatedApplyResourceStats{}, ErrReplicatedApplyMismatch
		}
		result.Relations[ordinal] = table.collection.Stats()
	}
	return result, nil
}

func replicatedApplyProfileDigest(
	identity ReplicatedShardStoreIdentity,
	placement ReplicatedPlacementProfile,
) [32]byte {
	// The profile consists only of names, key paths and fixed-width fields.
	// Encode the usual case on the stack, growing only for long key lists.
	var scratch [512]byte
	buf := append(scratch[:0], replicatedApplyProfileDomain...)
	buf = binary.LittleEndian.AppendUint16(buf, replicatedApplyKeyProfile)
	buf = appendApplyProfileString(buf, identity.UserTable)
	buf = appendApplyProfileStrings(buf, identity.UserPrimaryKeys)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxKeyBytes))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxDocumentBytes))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxBatchDocuments))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(identity.UserLimits.MaxBatchBytes))
	buf = appendApplyProfileString(buf, identity.Binding.Distribution)
	buf = appendApplyProfileString(buf, identity.Binding.Shard)
	// Routing and ownership are authenticated by the current command/state
	// fence. They do not change row validation and must not change the schema
	// contract when a replacement replica is prepared after an ownership move.
	buf = binary.LittleEndian.AppendUint64(buf, identity.Binding.AllocationGeneration)
	buf = binary.LittleEndian.AppendUint16(buf, placement.Format)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(placement.TupleVersion))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(placement.MapperVersion))
	buf = appendApplyProfileStrings(buf, placement.ShardKeys)
	buf = append(buf, placement.Range.Start[:]...)
	buf = append(buf, placement.Range.End.Point[:]...)
	if placement.Range.End.Max {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = binary.LittleEndian.AppendUint16(buf, identity.RelationCount)
	buf = binary.LittleEndian.AppendUint64(buf, identity.RelationSchemaGeneration)
	logicalManifest := replicatedRelationApplyManifestDigest(identity)
	return sha256.Sum256(append(buf, logicalManifest[:]...))
}

func appendApplyProfileString(buf []byte, value string) []byte {
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(value)))
	return append(buf, value...)
}

func appendApplyProfileStrings(buf []byte, values []string) []byte {
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(values)))
	for _, value := range values {
		buf = appendApplyProfileString(buf, value)
	}
	return buf
}

func newReplicatedApplyMeta(
	identity ReplicatedShardStoreIdentity,
	storage, captureStorage string,
	options ReplicatedApplyOptions,
) replicatedApplyMeta {
	captureLimits, _ := replicatedCaptureLimits()
	systemLimits := replicatedApplyTransactionSystemLimits(identity, options.RetryWindow,
		options.RequestLedgerRangeIdentity != ([sha256.Size]byte{}), options.TxnLimits.MaxDocuments)
	return replicatedApplyMeta{
		Format:                           ReplicatedApplyFormat,
		Storage:                          strings.Clone(storage),
		CaptureStorage:                   strings.Clone(captureStorage),
		ValidationProfile:                uint8(replicatedstate.ValidationDeterministicMutation),
		ValidationDigest:                 replicatedApplyProfileDigest(identity, options.Placement),
		SystemLimits:                     systemLimits,
		CaptureLimits:                    captureLimits,
		MaxSessions:                      options.MaxSessions,
		RetryWindow:                      options.RetryWindow,
		TxnMaxTables:                     options.TxnLimits.MaxTables,
		TxnMaxDocuments:                  options.TxnLimits.MaxDocuments,
		TxnMaxBytes:                      options.TxnLimits.MaxBytes,
		Placement:                        ownedReplicatedPlacementProfile(options.Placement),
		RequestLedgerCapacityBytes:       options.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: options.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          options.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            options.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       options.RequestLedgerRangeIdentity,
		Sidecars:                         canonicalReplicatedApplySidecarsForLimits(systemLimits),
	}
}

func validateReplicatedApplyOptions(
	identity ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) error {
	if identity.UserTable == replicatedstate.SystemTableName ||
		identity.UserTable == replicatedstate.TransitionCaptureTableName {
		return fmt.Errorf(
			"%w: user table uses the reserved system table name",
			ErrReplicatedApplyMismatch,
		)
	}
	relationCount := int(identity.RelationCount)
	relationDocuments := 0
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		limits := identity.Relations[ordinal].Limits
		relationDocuments = min(
			replication.MaxMutations, relationDocuments+limits.MaxBatchDocuments,
		)
	}
	maxTxnDocuments, err := replicatedstate.RequiredBundleTransactionDocuments(
		relationDocuments, options.RetryWindow, true,
	)
	if err != nil {
		return fmt.Errorf("%w: transaction document profile", ErrReplicatedApplyMismatch)
	}
	if options.MaxSessions == 0 ||
		options.MaxSessions > replicatedstate.MaxRetainedSessions ||
		options.RetryWindow == 0 ||
		options.RetryWindow > replicatedstate.MaxSessionRetryWindow ||
		options.TxnLimits.MaxTables < relationCount+2 ||
		options.TxnLimits.MaxDocuments < maxTxnDocuments ||
		options.TxnLimits.MaxBytes <= 0 {
		return fmt.Errorf("%w: invalid transaction or retention limits", ErrReplicatedApplyMismatch)
	}
	requiredBytes, err := replicatedApplyTransactionByteFloor(identity, options.RetryWindow,
		options.RequestLedgerRangeIdentity != ([sha256.Size]byte{}), options.TxnLimits.MaxDocuments)
	if err != nil || options.TxnLimits.MaxBytes < requiredBytes {
		return fmt.Errorf("%w: transaction byte limit does not cover apply and capture", ErrReplicatedApplyMismatch)
	}
	if err := validateReplicatedPlacementProfile(options.Placement, identity); err != nil {
		return err
	}
	if err := validateReplicatedRequestLedgerOptions(options); err != nil {
		return err
	}
	return nil
}

func validateReplicatedRequestLedgerOptions(options ReplicatedApplyOptions) error {
	enabled := options.RequestLedgerCapacityBytes != 0 ||
		options.RequestLedgerCleanupReserveBytes != 0 ||
		options.RequestLedgerRangeStart != ([sha256.Size]byte{}) ||
		options.RequestLedgerRangeEnd != ([sha256.Size]byte{}) ||
		options.RequestLedgerRangeIdentity != ([sha256.Size]byte{})
	if !enabled {
		return nil
	}
	if options.RequestLedgerCapacityBytes == 0 ||
		options.RequestLedgerCapacityBytes > math.MaxInt64 ||
		options.RequestLedgerCleanupReserveBytes == 0 ||
		options.RequestLedgerCleanupReserveBytes >= options.RequestLedgerCapacityBytes ||
		options.RequestLedgerRangeIdentity == ([sha256.Size]byte{}) ||
		(options.RequestLedgerRangeEnd != ([sha256.Size]byte{}) &&
			bytes.Compare(options.RequestLedgerRangeStart[:], options.RequestLedgerRangeEnd[:]) >= 0) {
		return fmt.Errorf("%w: invalid request-ledger capacity or range", ErrReplicatedApplyMismatch)
	}
	return nil
}

func validateReplicatedPlacementProfile(
	profile ReplicatedPlacementProfile,
	identity ReplicatedShardStoreIdentity,
) error {
	if validateReplicatedPlacementProfileGrammar(profile) != nil ||
		!slices.Equal(profile.ShardKeys, identity.UserPrimaryKeys) {
		return fmt.Errorf(
			"%w: unsupported or non-canonical primary-key placement profile",
			ErrReplicatedApplyMismatch,
		)
	}
	return nil
}

func validateReplicatedPlacementProfileGrammar(profile ReplicatedPlacementProfile) error {
	if profile.Format != ReplicatedPlacementProfileFormat ||
		validateReplicatedPrimaryKeyPointers(profile.ShardKeys) != nil ||
		profile.TupleVersion != distribution.CurrentTupleVersion ||
		profile.MapperVersion != distribution.NativeMapperVersion ||
		!profile.Range.Valid() ||
		(profile.Range.End.Max && profile.Range.End.Point != (distribution.KeyspacePoint{})) {
		return fmt.Errorf(
			"%w: unsupported or non-canonical primary-key placement profile",
			ErrReplicatedApplyMismatch,
		)
	}
	return nil
}

func ownedReplicatedPlacementProfile(profile ReplicatedPlacementProfile) ReplicatedPlacementProfile {
	profile.ShardKeys = cloneStringSlice(profile.ShardKeys)
	return profile
}

func replicatedApplyMetaMatchesOptions(
	meta *replicatedApplyMeta,
	identity ReplicatedShardStoreIdentity,
	options ReplicatedApplyOptions,
) bool {
	if meta == nil || validateReplicatedApplyOptions(identity, options) != nil {
		return false
	}
	want := newReplicatedApplyMeta(identity, meta.Storage, meta.CaptureStorage, options)
	if meta.equal(want) {
		return true
	}
	// SystemLimits and Sidecars are frozen at initial shard activation and stay
	// unchanged when an online schema rollout adds or drops a global-index
	// relation; allow them whenever validateReplicatedApplyMeta accepts them.
	if validateReplicatedApplyMeta(meta, &identity) == nil {
		want.SystemLimits = meta.SystemLimits
		want.Sidecars = meta.Sidecars
		return meta.equal(want)
	}
	return false
}

func (m replicatedApplyMeta) options() ReplicatedApplyOptions {
	return ReplicatedApplyOptions{
		MaxSessions: m.MaxSessions, RetryWindow: m.RetryWindow,
		TxnLimits: durable.TxnLimits{
			MaxTables:    m.TxnMaxTables,
			MaxDocuments: m.TxnMaxDocuments,
			MaxBytes:     m.TxnMaxBytes,
		},
		Placement:                        ownedReplicatedPlacementProfile(m.Placement),
		RequestLedgerCapacityBytes:       m.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: m.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          m.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            m.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       m.RequestLedgerRangeIdentity,
	}
}

func (m replicatedApplyMeta) identity() ReplicatedApplyIdentity {
	return ReplicatedApplyIdentity{
		Format: m.Format, Storage: strings.Clone(m.Storage), CaptureStorage: strings.Clone(m.CaptureStorage),
		ValidationProfile: m.ValidationProfile, ValidationDigest: m.ValidationDigest,
		SystemLimits: m.SystemLimits, CaptureLimits: m.CaptureLimits, MaxSessions: m.MaxSessions,
		RetryWindow: m.RetryWindow,
		TxnLimits:   m.options().TxnLimits, Placement: ownedReplicatedPlacementProfile(m.Placement),
		RequestLedgerCapacityBytes:       m.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: m.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          m.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            m.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       m.RequestLedgerRangeIdentity,
		Sidecars:                         m.Sidecars,
	}
}

func replicatedApplyMetaFromIdentity(identity ReplicatedApplyIdentity) replicatedApplyMeta {
	return replicatedApplyMeta{
		Format: identity.Format, Storage: strings.Clone(identity.Storage), CaptureStorage: strings.Clone(identity.CaptureStorage),
		ValidationProfile: identity.ValidationProfile,
		ValidationDigest:  identity.ValidationDigest, SystemLimits: identity.SystemLimits,
		CaptureLimits:                    identity.CaptureLimits,
		MaxSessions:                      identity.MaxSessions,
		RetryWindow:                      identity.RetryWindow,
		TxnMaxTables:                     identity.TxnLimits.MaxTables,
		TxnMaxDocuments:                  identity.TxnLimits.MaxDocuments,
		TxnMaxBytes:                      identity.TxnLimits.MaxBytes,
		Placement:                        ownedReplicatedPlacementProfile(identity.Placement),
		RequestLedgerCapacityBytes:       identity.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: identity.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart:          identity.RequestLedgerRangeStart,
		RequestLedgerRangeEnd:            identity.RequestLedgerRangeEnd,
		RequestLedgerRangeIdentity:       identity.RequestLedgerRangeIdentity,
		Sidecars:                         identity.Sidecars,
	}
}

func validateReplicatedApplyIdentity(
	identity ReplicatedApplyIdentity,
	base ReplicatedShardStoreIdentity,
) error {
	meta := replicatedApplyMetaFromIdentity(identity)
	return validateReplicatedApplyMeta(&meta, &base)
}

func validateReplicatedApplyMeta(
	m *replicatedApplyMeta,
	identity *ReplicatedShardStoreIdentity,
) error {
	if m == nil {
		return nil
	}
	if identity == nil {
		return fmt.Errorf("%w: replicated shard binding is missing", ErrReplicatedApplyMismatch)
	}
	if m.Format != ReplicatedApplyFormat ||
		m.ValidationProfile != uint8(replicatedstate.ValidationDeterministicMutation) ||
		validateReplicatedPlacementProfile(m.Placement, *identity) != nil ||
		m.ValidationDigest != replicatedApplyProfileDigest(*identity, m.Placement) {
		return ErrReplicatedApplyMismatch
	}
	if err := validateStorageIdentity(m.Storage); err != nil || m.Storage == "" ||
		m.Storage == identity.UserStorage {
		return fmt.Errorf("%w: invalid or aliased system storage identity", ErrReplicatedApplyMismatch)
	}
	if err := validateStorageIdentity(m.CaptureStorage); err != nil ||
		m.CaptureStorage == "" || m.CaptureStorage == identity.UserStorage ||
		m.CaptureStorage == m.Storage {
		return fmt.Errorf("%w: invalid or aliased capture storage identity", ErrReplicatedApplyMismatch)
	}
	hasLedger := m.RequestLedgerRangeIdentity != ([sha256.Size]byte{})
	baseIdentity := *identity
	baseIdentity.RelationCount = 1
	baseIdentity.Relations = identity.Relations[:1]
	minLimits := replicatedApplyTransactionSystemLimits(baseIdentity, m.RetryWindow, hasLedger, m.TxnMaxDocuments)
	maxLimits := replicatedApplyTransactionSystemLimits(*identity, m.RetryWindow, hasLedger, m.TxnMaxDocuments)
	validSystemLimits := m.SystemLimits == maxLimits ||
		(m.SystemLimits.MaxBatchDocuments >= minLimits.MaxBatchDocuments &&
			m.SystemLimits.MaxBatchDocuments <= m.TxnMaxDocuments &&
			m.SystemLimits == replicatedApplySystemLimitsForLedger(m.RetryWindow, hasLedger, m.SystemLimits.MaxBatchDocuments))
	if !validSystemLimits {
		return fmt.Errorf("%w: system table limits", ErrReplicatedApplyMismatch)
	}
	captureLimits, err := replicatedCaptureLimits()
	if err != nil || m.CaptureLimits != captureLimits {
		return fmt.Errorf("%w: capture table limits", ErrReplicatedApplyMismatch)
	}
	if err := validateReplicatedApplySidecarsForLimits(m.Sidecars, m.SystemLimits); err != nil {
		return err
	}
	options := m.options()
	if err := validateReplicatedApplyOptions(*identity, options); err != nil {
		return err
	}
	return nil
}

// DirectCommitReceipt only exposes a positive, exact applied witness while
// this SQL incarnation is still live.
func (a *ReplicatedApply) DirectCommitReceipt(command replication.CommandView, manifest [32]byte) (int64, bool) {
	if a == nil || a.database == nil {
		return 0, false
	}
	a.database.mu.RLock()
	defer a.database.mu.RUnlock()
	if a.checkLocked() != nil || a.checkActivationBaseLocked() != nil {
		return 0, false
	}
	return a.machine.DirectCommitReceipt(command, manifest)
}
