package replapply

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	// ApplyFormat is the current catalog-owned hidden apply-store profile.
	ApplyFormat uint16 = 0

	// PlacementProfileFormat is the current exact key-to-shard validation profile.
	PlacementProfileFormat uint16 = 0

	// ApplyKeyProfile identifies the canonical primary-key profile digest format.
	ApplyKeyProfile uint16 = 0

	// CheckpointEvery is the default checkpoint batch size for replicated apply.
	CheckpointEvery = 1024

	// MaxKeyBytes is the engine's initial replicated max key size.
	MaxKeyBytes = 256
	// MaxDocumentBytes is the engine's initial replicated max document size.
	MaxDocumentBytes = 4 << 20
	// MaxDistinctMutations is the engine's initial replicated max batch document count.
	MaxDistinctMutations = 256
	// MaxBatchBytes is the engine's initial replicated max batch byte size.
	MaxBatchBytes = replication.MaxCommandBytes + MaxDistinctMutations*MaxKeyBytes

	// MaxCatalogTableNameBytes matches the SQL catalog table name limit.
	MaxCatalogTableNameBytes = 1<<16 - 1

	// IntegrityEnvelopeMagicBytes is the magic header size of wrapped metadata files.
	IntegrityEnvelopeMagicBytes  = 8
	integrityEnvelopeHeaderBytes = IntegrityEnvelopeMagicBytes + sha256.Size

	// RelationDirectoryName is the replica-local record of added relations.
	RelationDirectoryName = "replicated-relations.vrd"
	// MaxRelationDirectoryBytes bounds an untrusted directory read.
	MaxRelationDirectoryBytes = 1 << 20
)

var (
	// ApplyProfileDomain authenticates canonical apply-profile digests.
	ApplyProfileDomain = []byte("vibedb/sql/replicated-apply-profile\x00")
	// GlobalIndexValidationDomain authenticates global-index validation digests.
	GlobalIndexValidationDomain = []byte("vibedb/sql/replicated-global-index-validation\x00")
	// RelationApplyManifestDomain authenticates portable relation apply manifests.
	RelationApplyManifestDomain = []byte("vibedb/sql/replicated-relation-apply-manifest\x00")
	// WALBasePreparationDomain authenticates bound WAL-base preparations.
	WALBasePreparationDomain = []byte("vibedb/sql/wal-base-preparation/fixed\x00")
	// RelationDirectoryMagic identifies replicated-relations.vrd envelopes.
	RelationDirectoryMagic = [IntegrityEnvelopeMagicBytes]byte{'V', 'D', 'B', 'R', 'E', 'L', 0, 1}
	// RelationDirectoryDomain authenticates replicated-relations.vrd envelopes.
	RelationDirectoryDomain = []byte("vibedb/sql/replicated-relations/1\x00")

	// ErrCaptureMoved reports that schema capture rows moved after the checkpoint cut.
	ErrCaptureMoved = errors.New("vibedb: a schema change wrote its capture rows after the checkpoint's cut")
)

// Errors carries exact sentinel errors from the host driver so errors.Is
// preserves pointer identity across the package boundary.
type Errors struct {
	Closed                     error
	DatabaseClosed             error
	Mismatch                   error
	Busy                       error
	BasePending                error
	Uninitialized              error
	Profile                    error
	IdentityMismatch           error
	WALBaseInvalid             error
	ShardStoreUnbound          error
	ShardStoreIdentityMismatch error
	ShardStoreServingClaimed   error
	DirectWriteFenced          error
	ChildStageBusy             error
	SnapshotStageProof         error
}

// AttemptState tracks the active replicated apply mutation attempt kind.
type AttemptState uint8

const (
	AttemptIdle AttemptState = iota
	AttemptSingle
	AttemptBatch
)

// WALBaseState tracks the active WAL-base capture or generation-selection phase.
type WALBaseState uint8

const (
	WALBaseIdle WALBaseState = iota
	WALBaseCaptureActive
	WALBaseSelectActive
	WALBaseSelectPending
)

// Limits mirrors the frozen per-table byte and batch limits of a shard store.
type Limits struct {
	MaxKeyBytes       int `json:"max_key_bytes"`
	MaxDocumentBytes  int `json:"max_document_bytes"`
	MaxBatchDocuments int `json:"max_batch_documents"`
	MaxBatchBytes     int `json:"max_batch_bytes"`
}

// RelationKind mirrors the catalog's replicated relation kind.
type RelationKind uint8

const (
	RelationJSON RelationKind = iota + 1
	RelationGlobalIndex
)

// RelationKeyEncoding mirrors the catalog's global-index key encoding.
type RelationKeyEncoding uint8

// Authority mirrors ReplicatedAuthorityProfile with pure value fields.
type Authority struct {
	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	OwnershipEpoch         uint64
	SchemaGeneration       uint64
	RoutingVersion         uint64
	RouteGeneration        uint64
}

// StoreBinding mirrors ReplicatedShardStoreBinding with pure value fields.
type StoreBinding struct {
	ClusterID             [16]byte
	ClusterIncarnation    [16]byte
	TopologyRecoveryEpoch uint64
	Distribution          string
	Shard                 string
	AllocationGeneration  uint64
	ShardIncarnation      [16]byte
	GroupID               [16]byte
	MemberID              uint64
	StoreID               [16]byte
	Authority             Authority
}

// RelationIdentity mirrors ReplicatedShardRelationIdentity with pure value fields.
type RelationIdentity struct {
	Relation         uint16
	Kind             RelationKind
	Table            string
	Storage          string
	Limits           Limits
	LocalIndexDigest [sha256.Size]byte
	SchemaDigest     [sha256.Size]byte
	Columnar         bool
	IndexID          uint64
	Incarnation      uint64
	LocatorCount     uint8
	Unique           bool
	KeyEncoding      RelationKeyEncoding
	KeyArity         uint8
	TupleVersion     distribution.TupleVersion
	MapperVersion    distribution.MapperVersion
	BucketBits       uint8
}

// GlobalIndexProfile returns the stored-key contract of a global-index relation.
func (r RelationIdentity) GlobalIndexProfile() replicatedstate.GlobalIndexProfile {
	return replicatedstate.GlobalIndexProfile{
		IndexID: r.IndexID, Incarnation: r.Incarnation, LocatorCount: r.LocatorCount,
		Unique: r.Unique, KeyEncoding: replicatedstate.GlobalIndexKeyEncoding(r.KeyEncoding),
		KeyArity: r.KeyArity, TupleVersion: r.TupleVersion, MapperVersion: r.MapperVersion,
		BucketBits: r.BucketBits,
	}
}

// GlobalIndexStorageKeyPoint maps a global-index storage key into keyspace.
func (r RelationIdentity) GlobalIndexStorageKeyPoint(key []byte) (distribution.KeyspacePoint, bool) {
	if r.Kind != RelationGlobalIndex {
		return distribution.KeyspacePoint{}, false
	}
	return r.GlobalIndexProfile().GlobalIndexStorageKeyPoint(key)
}

// StoreIdentity mirrors ReplicatedShardStoreIdentity with pure value fields.
type StoreIdentity struct {
	Format                   uint16
	Binding                  StoreBinding
	LogID                    [16]byte
	UserTable                string
	UserStorage              string
	UserPrimaryKeys          []string
	UserLimits               Limits
	RelationCount            uint16
	RelationSchemaGeneration uint64
	Relations                []RelationIdentity
	Sidecars                 ShardStoreSidecarProfile
}

// Clone returns a deep copy of StoreIdentity.
func (i StoreIdentity) Clone() StoreIdentity {
	i.UserPrimaryKeys = CloneStringSlice(i.UserPrimaryKeys)
	i.Relations = slices.Clone(i.Relations)
	return i
}

// PlacementProfile freezes the placement proof supported by replicated apply:
// 1 to 4 ordered primary-key/shard-key scalars mapped by the native tuple/mapper
// revisions into one exact half-open shard range.
type PlacementProfile struct {
	Format        uint16
	ShardKeys     []string
	TupleVersion  distribution.TupleVersion
	MapperVersion distribution.MapperVersion
	Range         distribution.KeyRange
}

// Equal compares two placement profiles by logical value.
func (p PlacementProfile) Equal(other PlacementProfile) bool {
	return p.Format == other.Format &&
		slices.Equal(p.ShardKeys, other.ShardKeys) &&
		p.TupleVersion == other.TupleVersion &&
		p.MapperVersion == other.MapperVersion &&
		p.Range == other.Range
}

// Clone returns an independent copy of p with owned shard-key storage.
func (p PlacementProfile) Clone() PlacementProfile {
	p.ShardKeys = CloneStringSlice(p.ShardKeys)
	return p
}

// ApplyOptions fixes the bounded hidden state and cross-table transaction profile.
type ApplyOptions struct {
	MaxSessions uint64
	RetryWindow uint16
	TxnLimits   durable.TxnLimits
	Placement   PlacementProfile
	// WALBacked activates exact-root-vector checkpoints when an external
	// authoritative Raft WAL guarantees durability and replay.
	WALBacked bool
	// RequestLedgerCapacityBytes is the exact resident-plus-future byte budget
	// for a dedicated request-ledger group.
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
func (o ApplyOptions) Equal(other ApplyOptions) bool {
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

// ApplyIdentity is the complete retained identity of the private state-machine target.
type ApplyIdentity struct {
	Format                           uint16
	Storage                          string
	CaptureStorage                   string
	ValidationProfile                uint8
	ValidationDigest                 [32]byte
	SystemLimits                     Limits
	CaptureLimits                    Limits
	MaxSessions                      uint64
	RetryWindow                      uint16
	TxnLimits                        durable.TxnLimits
	Placement                        PlacementProfile
	RequestLedgerCapacityBytes       uint64
	RequestLedgerCleanupReserveBytes uint64
	RequestLedgerRangeStart          [sha256.Size]byte
	RequestLedgerRangeEnd            [sha256.Size]byte
	RequestLedgerRangeIdentity       [sha256.Size]byte
	Sidecars                         ApplySidecarProfile
}

// Equal compares two complete apply identities by logical value.
func (i ApplyIdentity) Equal(other ApplyIdentity) bool {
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
func (i ApplyIdentity) IsZero() bool {
	return i.Equal(ApplyIdentity{})
}

// ApplyMeta is the persisted catalog form of ApplyIdentity.
type ApplyMeta struct {
	Format                           uint16
	Storage                          string
	CaptureStorage                   string
	ValidationProfile                uint8
	ValidationDigest                 [32]byte
	SystemLimits                     Limits
	CaptureLimits                    Limits
	MaxSessions                      uint64
	RetryWindow                      uint16
	TxnMaxTables                     int
	TxnMaxDocuments                  int
	TxnMaxBytes                      int64
	Placement                        PlacementProfile
	RequestLedgerCapacityBytes       uint64
	RequestLedgerCleanupReserveBytes uint64
	RequestLedgerRangeStart          [sha256.Size]byte
	RequestLedgerRangeEnd            [sha256.Size]byte
	RequestLedgerRangeIdentity       [sha256.Size]byte
	Sidecars                         ApplySidecarProfile
}

// Equal compares two ApplyMeta records by logical value.
func (m ApplyMeta) Equal(other ApplyMeta) bool {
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

// ApplyBatchCompletionStats reports how often atomic apply produced bounded
// original results suitable for settlement without a durable lookup.
type ApplyBatchCompletionStats struct {
	Batches         uint64
	Entries         uint64
	CompleteBatches uint64
}

// ApplyResourceStats is one detached, fixed-space storage snapshot for a
// serving replicated bundle.
type ApplyResourceStats struct {
	Publication   raftmodel.Publication
	System        durable.Stats
	Capture       durable.Stats
	Relations     [replication.MaxRelationsPerBundle]durable.Stats
	RelationCount uint16
}

// MetaCallbacks provides the small host-owned validation/digest hooks required
// by apply metadata validation.
type MetaCallbacks struct {
	ValidateStorageIdentity      func(string) error
	RelationApplyManifestDigest  func(StoreIdentity) [sha256.Size]byte
	DefaultDriverTxnMaxDocuments int
}

// MetaErrors mirrors Errors for metadata validation without importing sql/driver.
var (
	defaultMismatchErr          = repldriver.ErrReplicatedApplyMismatch
	defaultShardStoreProfileErr = errors.New("vibedb: SQL catalog does not satisfy the replicated shard store profile")
)

// ApplyHost adapts a live *ReplicatedApply claim for core lifecycle, exec,
// and read operations.
type ApplyHost interface {
	Valid() bool
	Errors() Errors
	Lock()
	RLock()
	Unlock()
	RUnlock()
	CheckLocked() error
	CheckActivationBaseLocked() error
	CheckActiveLocked() error
	Machine() *replicatedstate.Machine
	CheckpointGroup() *durable.CheckpointGroup
	BaseIdentity() (StoreIdentity, bool)
	BundleIdentityLocked(base StoreIdentity) StoreIdentity
	ApplyTable() *durable.Table
	CaptureTable() *durable.Table
	EnsureCaptureStorageLocked() (*durable.Table, error)
	RelationTable(name string) *durable.Table
	WALBaseState() WALBaseState
	ActivationBasePending() [sha256.Size]byte
	ClearActivationBasePending()
	SetSeedPending(pending bool)
	SetAttempt(state AttemptState, generation uint64)
	UserGeneration() uint64
	RecordBatchCompletionStats(captured uint64, complete bool)
}

// StorageHost adapts a *database for prepare/create/ensure replicated storage operations.
type StorageHost interface {
	Errors() Errors
	Closed() bool
	DataDir() string
	TxnLog() *durable.TxnLog
	CheckpointGroup() *durable.CheckpointGroup
	MetaCallbacks() MetaCallbacks
	ExistingApply() (*ApplyMeta, bool)
	ReservedChildApply() (*ApplyMeta, bool)
	ApplyTable() *durable.Table
	ApplyFile() *os.File
	CaptureTable() *durable.Table
	CaptureFile() *os.File
	SetApplyStorage(table *durable.Table, file *os.File)
	SetCaptureStorage(table *durable.Table, file *os.File)
	SetApplyMeta(meta *ApplyMeta)
	SetChildApplyMeta(meta *ApplyMeta)
	CatalogWritePending() bool
	SetCatalogWritePending(pending bool)
	PersistCatalogLocked(custom func() (bool, error)) (bool, error)
	CheckRetirementCapacityLocked(count int) error
	EnsureDataDir() error
	NewStorageIdentityLocked() (string, error)
	CreatePublishableTemp(prefix string) (*os.File, error)
	PublishTableStorageLocked(tmpPath, finalPath string, file *os.File, table *durable.Table, opts durable.Options) (*os.File, *durable.Table, error)
	DiscardUnpublishedStorageLocked(table *durable.Table, file *os.File, path string) error
	AdoptTable(table *durable.Table) error
	DetachTable(table *durable.Table) error
}

// RelationDirHost adapts *ReplicatedApply for dynamic relation creation.
type RelationDirHost interface {
	Errors() Errors
	DataDir() string
	ApplyMeta() (*ApplyMeta, bool)
	CheckpointGroup() *durable.CheckpointGroup
	BaseRelations() []RelationIdentity
	OpenRelations() []OpenRelation
	AppendOpenRelation(rel OpenRelation)
	RelationDirectory() []AddedRelation
	SetRelationDirectory(entries []AddedRelation)
	DirectorySync(dir string) error
	PlacementRange() distribution.KeyRange
	ValidateBundleRelationName(name string) error
}

// WALBaseHost adapts *ReplicatedApply for WAL-base capture, validation,
// selection, settlement, and latching.
type WALBaseHost interface {
	Valid() bool
	Errors() Errors
	Lock()
	RLock()
	Unlock()
	RUnlock()
	CheckLocked() error
	CheckActivationBaseLocked() error
	Machine() *replicatedstate.Machine
	CheckpointGroup() *durable.CheckpointGroup
	BaseIdentity() (StoreIdentity, bool)
	BundleIdentityLocked(base StoreIdentity) StoreIdentity
	ApplyIdentity() ApplyIdentity
	PlacementRange() distribution.KeyRange
	WALBaseState() WALBaseState
	SetWALBaseState(state WALBaseState)
	WALBasePending() raftstore.GenerationActivationIdentity
	SetWALBasePending(id raftstore.GenerationActivationIdentity)
	WakeWALBaseWaitersLocked()
	ActivationBasePending() [sha256.Size]byte
	CaptureGenerationLocked() uint64
	ScanHook() func()
}

// ShardStoreHost adapts *Database for ClaimShardStoreServing.
type ShardStoreHost interface {
	Errors() Errors
	ConnectorReady() (ok bool, err error)
	Lock()
	Unlock()
	Closed() bool
	Path() string
	HasReplicatedShardStore() bool
	ShardStore() (*ShardStoreIdentity, bool)
	ShardStoreFence() (ShardStoreFence, bool)
	HasServingClaim() bool
	SettleCatalogLocked() error
	CatalogWritePending() bool
	SetCatalogWritePending(pending bool)
	SetShardStoreFence(fence *ShardStoreFence)
	PersistCatalogLocked(custom func() (bool, error)) (bool, error)
	InstallServingClaim(identity ShardStoreIdentity, fence ShardStoreFence)
}

// CloneStringSlice returns an independent copy of src.
func CloneStringSlice(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	out := make([]string, len(src))
	copy(out, src)
	return out
}

// AppendStringArray encodes a JSON string array onto a vibejson TrustedAppender.
func AppendStringArray(w vibejson.TrustedAppender, values []string) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('[')
	for i, value := range values {
		if i > 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(value)
	}
	return w.RawByteUnchecked(']')
}

// DecodeVibeObject decodes a JSON object strictly using a FieldSet and duplicate tracker.
func DecodeVibeObject(
	c *vibejson.DecodeCursor,
	beginLabel, objectErrLabel, unknownLabel string,
	fields vibejson.FieldSet,
	mark func(*uint64, int, string, string) error,
	decode func(int) error,
) (uint64, error) {
	if err := c.BeginObject(beginLabel); err != nil {
		return 0, fmt.Errorf("vibedb: %s must be a JSON object", objectErrLabel)
	}
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		index, known := fields.Lookup(name, true)
		if !known {
			return 0, fmt.Errorf("vibedb: %s contains unknown member %q", unknownLabel, name)
		}
		if err := mark(&seen, index, unknownLabel, name); err != nil {
			return 0, err
		}
		if err := decode(index); err != nil {
			return 0, err
		}
	}
	return seen, nil
}

// MarkCatalogField rejects duplicate object members while tracking presence in seen.
func MarkCatalogField(seen *uint64, index int, kind, name string) error {
	bit := uint64(1) << index
	if *seen&bit != 0 {
		return fmt.Errorf("vibedb: %s contains duplicate member %q", kind, name)
	}
	*seen |= bit
	return nil
}

// ComputeIntegrityEnvelopeDigest computes the SHA-256 digest of a wrapped envelope.
func ComputeIntegrityEnvelopeDigest(
	domain []byte,
	magic [IntegrityEnvelopeMagicBytes]byte,
	payload []byte,
) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(domain)
	_, _ = h.Write(magic[:])
	_, _ = h.Write(payload)
	var sum [sha256.Size]byte
	_ = h.Sum(sum[:0])
	return sum
}

// WrapIntegrityEnvelope wraps payload with magic and SHA-256 digest.
func WrapIntegrityEnvelope(
	domain []byte,
	magic [IntegrityEnvelopeMagicBytes]byte,
	payload []byte,
) []byte {
	sum := ComputeIntegrityEnvelopeDigest(domain, magic, payload)
	out := make([]byte, integrityEnvelopeHeaderBytes+len(payload))
	copy(out[:IntegrityEnvelopeMagicBytes], magic[:])
	copy(out[IntegrityEnvelopeMagicBytes:integrityEnvelopeHeaderBytes], sum[:])
	copy(out[integrityEnvelopeHeaderBytes:], payload)
	return out
}

// UnwrapIntegrityEnvelope verifies magic and SHA-256 digest and returns payload.
func UnwrapIntegrityEnvelope(
	raw []byte,
	domain []byte,
	magic [IntegrityEnvelopeMagicBytes]byte,
	errClass error,
) ([]byte, error) {
	if len(raw) < integrityEnvelopeHeaderBytes {
		return nil, fmt.Errorf("%w: truncated integrity envelope", errClass)
	}
	if !bytes.Equal(raw[:IntegrityEnvelopeMagicBytes], magic[:]) {
		return nil, fmt.Errorf("%w: invalid integrity envelope magic", errClass)
	}
	payload := raw[integrityEnvelopeHeaderBytes:]
	want := ComputeIntegrityEnvelopeDigest(domain, magic, payload)
	if !bytes.Equal(raw[IntegrityEnvelopeMagicBytes:integrityEnvelopeHeaderBytes], want[:]) {
		return nil, fmt.Errorf("%w: integrity envelope checksum mismatch", errClass)
	}
	return payload, nil
}

// RelationDescriptorDigest computes the exact portable or physical relation
// descriptor digest matching sql/driver/replicated_store_manifest.go byte-for-byte.
func RelationDescriptorDigest(domain []byte, identity StoreIdentity, includeStorage bool) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(domain)
	var fixed [56]byte
	binary.LittleEndian.PutUint64(fixed[0:8], identity.RelationSchemaGeneration)
	binary.LittleEndian.PutUint64(fixed[8:16], uint64(identity.RelationCount))
	_, _ = h.Write(fixed[:16])
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		relation := &identity.Relations[ordinal]
		binary.LittleEndian.PutUint16(fixed[0:2], relation.Relation)
		fixed[2] = byte(relation.Kind)
		fixed[3] = relation.LocatorCount
		if relation.Unique {
			fixed[4] = 1
		} else {
			fixed[4] = 0
		}
		fixed[5] = byte(relation.KeyEncoding)
		fixed[6] = relation.KeyArity
		fixed[7] = relation.BucketBits
		binary.LittleEndian.PutUint64(fixed[8:16], relation.IndexID)
		binary.LittleEndian.PutUint64(fixed[16:24], relation.Incarnation)
		binary.LittleEndian.PutUint64(fixed[24:32], uint64(relation.Limits.MaxKeyBytes))
		binary.LittleEndian.PutUint64(fixed[32:40], uint64(relation.Limits.MaxDocumentBytes))
		binary.LittleEndian.PutUint32(fixed[40:44], uint32(relation.Limits.MaxBatchDocuments))
		binary.LittleEndian.PutUint32(fixed[44:48], uint32(relation.Limits.MaxBatchBytes))
		binary.LittleEndian.PutUint32(fixed[48:52], uint32(relation.TupleVersion))
		binary.LittleEndian.PutUint32(fixed[52:56], uint32(relation.MapperVersion))
		_, _ = h.Write(fixed[:])
		writeLenString(h, relation.Table)
		if includeStorage {
			writeLenString(h, relation.Storage)
		}
		_, _ = h.Write(relation.LocalIndexDigest[:])
	}
	for ordinal := range identity.Relations {
		relation := &identity.Relations[ordinal]
		if relation.SchemaDigest != ([sha256.Size]byte{}) {
			n := copy(fixed[:], "vibedb/sql/declared-schema/v1\x00")
			_, _ = h.Write(fixed[:n])
			binary.LittleEndian.PutUint16(fixed[:2], relation.Relation)
			_, _ = h.Write(fixed[:2])
			_, _ = h.Write(relation.SchemaDigest[:])
		}
		if relation.Columnar {
			n := copy(fixed[:], "vibedb/sql/columnar-storage/v1\x00")
			_, _ = h.Write(fixed[:n])
			binary.LittleEndian.PutUint16(fixed[:2], relation.Relation)
			_, _ = h.Write(fixed[:2])
		}
	}
	var sum [sha256.Size]byte
	_ = h.Sum(sum[:0])
	return sum
}

func writeLenString(h interface{ Write([]byte) (int, error) }, s string) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(s)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write([]byte(s))
}

// ValidatePrimaryKeyPointers validates 1..KeyspaceWidth unique primary-key pointers.
func ValidatePrimaryKeyPointers(keys []string, errProfile error) error {
	if len(keys) < 1 || len(keys) > distribution.KeyspaceWidth {
		return fmt.Errorf("%w: invalid user primary keys", errProfile)
	}
	for i, key := range keys {
		if !replication.ValidKeyPointer(key) {
			return fmt.Errorf("%w: invalid user primary key", errProfile)
		}
		for j := 0; j < i; j++ {
			if keys[j] == key {
				return fmt.Errorf("%w: duplicate user primary key", errProfile)
			}
		}
	}
	return nil
}

// ValidateStorageIdentityHex validates a 64-char lowercase hex storage identity.
func ValidateStorageIdentityHex(identity string) error {
	const storageIdentityBytes = 32
	if identity == "" {
		return errors.New("identity is empty")
	}
	if len(identity) != storageIdentityBytes*2 {
		return fmt.Errorf(
			"identity is %d bytes, want %d lowercase hexadecimal bytes",
			len(identity), storageIdentityBytes*2,
		)
	}
	for _, c := range []byte(identity) {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return errors.New("identity must be lowercase hexadecimal")
		}
	}
	return nil
}

// StateBindingAt converts a StoreBinding and owned range into a replicatedstate.Binding.
func StateBindingAt(identity StoreIdentity, owned distribution.KeyRange) replicatedstate.Binding {
	b := identity.Binding
	return replicatedstate.Binding{
		ClusterID:              replication.ID128(b.ClusterID),
		ClusterIncarnation:     replication.ID128(b.ClusterIncarnation),
		TopologyRecoveryEpoch:  b.TopologyRecoveryEpoch,
		Distribution:           b.Distribution,
		Shard:                  b.Shard,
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

// StateTableLimits converts Limits to replicatedstate.TableLimits.
func StateTableLimits(limits Limits) replicatedstate.TableLimits {
	return replicatedstate.TableLimits{
		MaxKeyBytes:          limits.MaxKeyBytes,
		MaxDocumentBytes:     limits.MaxDocumentBytes,
		MaxDistinctMutations: limits.MaxBatchDocuments,
		MaxBatchBytes:        limits.MaxBatchBytes,
	}
}

// ReplicatedOpenHelpers is used by open.go helpers that accept callbacks.
type ReplicatedOpenHelpers struct {
	BootstrapSnapshot *pb.Snapshot
	Indexes           []store.IndexDefinition
}

// Ensure context is imported cleanly for future host methods.
var _ context.Context
var _ = strings.Clone
