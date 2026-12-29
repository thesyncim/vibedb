package replstore

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	// ReplicatedShardStoreFormat is the current write-once SQL catalog binding
	// between a prepared local shard store and one replicated WAL/apply lineage.
	ReplicatedShardStoreFormat uint16 = 0

	// MaxIdentityBytes bounds distribution and shard identity strings.
	MaxIdentityBytes = 255
	// MaxKeyBytes bounds encoded user keys.
	MaxKeyBytes = 256
	// MaxDocumentBytes bounds encoded user documents.
	MaxDocumentBytes = 4 << 20
	// MaxDistinctMutations bounds distinct mutations per replicated batch.
	MaxDistinctMutations = 256
	// MaxBatchBytes bounds total encoded bytes per replicated batch.
	MaxBatchBytes = replication.MaxCommandBytes +
		MaxDistinctMutations*MaxKeyBytes

	// ChildSchemaMaxBytes bounds the complete cold provisioning schema before parsing.
	ChildSchemaMaxBytes = 64 << 10

	// ConflictAssignmentLimit bounds ON CONFLICT DO UPDATE assignments and dense params.
	ConflictAssignmentLimit = 1024
	// ConflictWorkBytes bounds executor work memory for conflict materialization.
	ConflictWorkBytes = 16 << 20

	// JSON encoded size bounds for replicated store metadata.
	MaxAuthorityJSONBytes = 1 << 10
	MaxBindingJSONBytes   = 4 << 10
	MaxLimitsJSONBytes    = 512
	MaxSidecarsJSONBytes  = 512
	MaxRelationJSONBytes  = 4 << 10
	MaxStoreJSONBytes     = 256 << 10
)

// ErrConflictProgram reports an invalid replicated conflict program.
var ErrConflictProgram = errors.New("vibedb: invalid replicated conflict program")

// Errors carries exact sentinel error values from the host driver so errors.Is
// preserves pointer identity across the package boundary.
type Errors struct {
	DatabaseClosed     error
	StoreUnbound       error
	StoreIdentity      error
	StoreProfile       error
	StoreBusy          error
	ShardStoreUnbound  error
	ApplyMismatch      error
	ChildStageBusy     error
	ChildStageClosed   error
	ChildStageProof    error
	SnapshotStageProof error
	CommitOutcomeUnk   error
	ConflictProgram    error
}

// RelationKind freezes the meaning of one dense physical slot in a replicated shard bundle.
type RelationKind uint8

const (
	RelationJSON RelationKind = iota + 1
	RelationGlobalIndex
)

// KeyEncoding freezes the byte grammar used by one relation storage key.
type KeyEncoding uint8

const (
	KeyCanonicalTuple KeyEncoding = iota + 1
)

// AuthorityProfile freezes the six topology authority generations.
type AuthorityProfile struct {
	ActivePolicyGeneration uint64
	ProtectionEpoch        uint64
	OwnershipEpoch         uint64
	SchemaGeneration       uint64
	RoutingVersion         uint64
	RouteGeneration        uint64
}

// StoreBinding is an exact WAL, placement, recovery, and authority lineage.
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
	Authority             AuthorityProfile
}

// StoreLimits is the exact durable admission profile frozen at bind.
type StoreLimits struct {
	MaxKeyBytes       int
	MaxDocumentBytes  int
	MaxBatchDocuments int
	MaxBatchBytes     int
}

// SidecarProfile freezes the exact sealed sidecars owned by the base replicated SQL root.
type SidecarProfile struct {
	UserRecoveryJournalBytes uint64
	TransactionMarkerBytes   uint64
}

// GlobalIndexRelation is the cold provisioning input for one global exact-index image.
type GlobalIndexRelation struct {
	Relation      uint16
	Table         string
	IndexID       uint64
	Incarnation   uint64
	LocatorCount  uint8
	Unique        bool
	KeyEncoding   KeyEncoding
	KeyArity      uint8
	TupleVersion  distribution.TupleVersion
	MapperVersion distribution.MapperVersion
	BucketBits    uint8
}

// RelationIdentity is one immutable, comparable manifest slot.
type RelationIdentity struct {
	Relation         uint16
	Kind             RelationKind
	Table            string
	Storage          string
	Limits           StoreLimits
	LocalIndexDigest [sha256.Size]byte
	SchemaDigest     [sha256.Size]byte
	Columnar         bool
	IndexID          uint64
	Incarnation      uint64
	LocatorCount     uint8
	Unique           bool
	KeyEncoding      KeyEncoding
	KeyArity         uint8
	TupleVersion     distribution.TupleVersion
	MapperVersion    distribution.MapperVersion
	BucketBits       uint8
}

// StoreIdentity is the complete reopen identity mirrored from sql/driver.
type StoreIdentity struct {
	Format                   uint16
	Binding                  StoreBinding
	LogID                    [16]byte
	UserTable                string
	UserStorage              string
	UserPrimaryKeys          []string
	UserLimits               StoreLimits
	Sidecars                 SidecarProfile
	RelationCount            uint16
	RelationSchemaGeneration uint64
	RelationManifestDigest   [sha256.Size]byte
	Relations                []RelationIdentity
}

// ShardStoreIdentity mirrors sql/driver.ShardStoreIdentity.
type ShardStoreIdentity struct {
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	AllocationGeneration distribution.ShardAllocationGeneration
	LogID                [16]byte
}

// ShardStoreFence mirrors sql/driver.ShardStoreFence.
type ShardStoreFence struct {
	OwnershipEpoch distribution.OwnershipEpoch
	RoutingVersion distribution.RoutingVersion
}

// IndexMetaView is the immutable read-only projection of a table index needed
// by local-index manifest hashing.
type IndexMetaView struct {
	Name   string
	Paths  []string
	Unique bool
	Method string
}

// SchemaFieldMetaView is the immutable read-only projection of a declared schema field.
type SchemaFieldMetaView struct {
	Path     string
	Types    uint16
	Required bool
}

// SchemaMetaView is the immutable read-only projection of a declared schema.
type SchemaMetaView struct {
	Root   uint16
	Fields []SchemaFieldMetaView
}

// TableValidationView captures the read-only durable/catalog table fields needed
// by store identity derivation and opened-relation checks.
type TableValidationView struct {
	Exists                   bool
	Materialized             bool
	Storage                  string
	PrimaryKeyPaths          []string
	Indexes                  []IndexMetaView
	HasSchema                bool
	Schema                   *SchemaMetaView
	Columnar                 bool
	SchemaMatches            bool
	CollectionPresent        bool
	CollectionHasSchema      bool
	CollectionHasIndexes     bool
	CollectionHasTinIndexes  bool
	CollectionIsColumnar     bool
	CollectionSyncDurability bool
	CollectionSupportsUpdate bool
	CollectionSealedJournal  uint64
	CollectionLen            int64
	CollectionMaxKeyBytes    int
	CollectionMaxDocBytes    int
	CollectionMaxBatchDocs   int
	CollectionMaxBatchBytes  int
	Table                    *durable.Table
}

// TableMetaValidationView captures table metadata from catalogFile for cold validation.
type TableMetaValidationView struct {
	Exists                     bool
	Materialized               bool
	Storage                    string
	PrimaryKeyPaths            []string
	Indexes                    []IndexMetaView
	Schema                     *SchemaMetaView
	Columnar                   bool
	SealedRecoveryJournalBytes uint64
	TriggersValid              bool
	NormalizedLimits           StoreLimits
	NormalizeErr               error
}

// Equal compares the complete logical identity, including every relation descriptor.
func (i StoreIdentity) Equal(other StoreIdentity) bool {
	return i.Format == other.Format && i.Binding == other.Binding && i.LogID == other.LogID &&
		i.UserTable == other.UserTable && i.UserStorage == other.UserStorage &&
		slices.Equal(i.UserPrimaryKeys, other.UserPrimaryKeys) && i.UserLimits == other.UserLimits &&
		i.Sidecars == other.Sidecars && i.RelationCount == other.RelationCount &&
		i.RelationSchemaGeneration == other.RelationSchemaGeneration &&
		i.RelationManifestDigest == other.RelationManifestDigest &&
		slices.Equal(i.Relations, other.Relations)
}

// IsZero reports whether no retained identity is present.
func (i StoreIdentity) IsZero() bool {
	return i.Equal(StoreIdentity{})
}

// Clone returns an independently owned identity.
func (i StoreIdentity) Clone() StoreIdentity {
	i.Binding = OwnedBinding(i.Binding)
	i.UserTable = strings.Clone(i.UserTable)
	i.UserStorage = strings.Clone(i.UserStorage)
	i.UserPrimaryKeys = cloneStrings(i.UserPrimaryKeys)
	if len(i.Relations) == 0 {
		i.Relations = nil
		return i
	}
	relations := make([]RelationIdentity, len(i.Relations))
	copy(relations, i.Relations)
	for ordinal := range relations {
		relations[ordinal].Table = strings.Clone(relations[ordinal].Table)
		relations[ordinal].Storage = strings.Clone(relations[ordinal].Storage)
	}
	i.Relations = relations
	return i
}

// OwnedBinding clones string fields of a StoreBinding.
func OwnedBinding(b StoreBinding) StoreBinding {
	b.Distribution = strings.Clone(b.Distribution)
	b.Shard = strings.Clone(b.Shard)
	return b
}

// OwnedIdentity clones all slice and string fields of a StoreIdentity.
func OwnedIdentity(i StoreIdentity) StoreIdentity {
	return i.Clone()
}

func cloneStrings(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	dst := make([]string, len(src))
	for i, s := range src {
		dst[i] = strings.Clone(s)
	}
	return dst
}

// ValidGlobalIndexPlacement checks global-index key placement coordinates.
func ValidGlobalIndexPlacement(
	encoding KeyEncoding,
	arity uint8,
	tuple distribution.TupleVersion,
	mapper distribution.MapperVersion,
	bucketBits uint8,
) bool {
	return encoding == KeyCanonicalTuple &&
		arity >= 1 && arity <= distribution.KeyspaceWidth &&
		tuple == distribution.CurrentTupleVersion &&
		mapper == distribution.NativeMapperVersion &&
		distribution.ValidVirtualBucketBits(bucketBits)
}

// ValidationHost provides host-owned grammar/validation helpers and sentinels.
type ValidationHost struct {
	Errors                     Errors
	IndexMethodTin             string
	CanonicalSidecars          func() SidecarProfile
	ValidateStorageIdentity    func(string) error
	ValidateCatalogTableName   func(string) error
	ValidateShardStoreIdentity func(ShardStoreIdentity) error
	ValidateShardStoreFence    func(ShardStoreFence) error
	ValidateSidecarGrammar     func(SidecarProfile) error
	ValidateSidecarsForLimits  func(SidecarProfile, StoreLimits) error
	UnknownCatalogMember       func(kind, name string) error
	MarkCatalogField           func(seen *uint64, index int, kind, name string) error
	CheckValueByteBound        func(c *vibejson.DecodeCursor, limit int, msg string) error
	DecodeSystemLimits         func(c *vibejson.DecodeCursor, dst *StoreLimits) error
	DecodeSidecars             func(c *vibejson.DecodeCursor, dst *SidecarProfile) error
}

// CatalogFileView exposes cold catalogFile state for ValidateCatalog.
type CatalogFileView struct {
	Replicated         *StoreIdentity
	ReplicatedErr      error
	ApplyPresent       bool
	ApplyErr           error
	ChildApplyPresent  bool
	ChildApplyErr      error
	ChildApplyValid    func(*StoreIdentity) error
	ApplyValid         func(*StoreIdentity) error
	Local              *ShardStoreIdentity
	LocalErr           error
	HasShardStoreFence bool
	TableCount         int
	ViewCount          int
	TableMeta          func(name string) TableMetaValidationView
}

// OpenedDatabaseView exposes locked *database state for ValidateOpenedCatalog.
type OpenedDatabaseView struct {
	Replicated         *StoreIdentity
	Table              func(name string) TableValidationView
	HasApply           bool
	ValidateApplyTable func() error
	ApplyTable         *durable.Table
	CaptureTable       *durable.Table
	CaptureLimits      StoreLimits
	ValidateTxnTables  func([]durable.NamedTable) error
	TxnLogOptions      durable.TxnLogOptions
}

// ChildSchemaHost provides DDL lowering and validation callbacks from sql/driver.
type ChildSchemaHost struct {
	Errors                      Errors
	IndexMethodTin              string
	ValidateStorageIdentity     func(string) error
	ValidateCatalogTableName    func(string) error
	ValidateStoreIdentity       func(StoreIdentity) error
	ValidateClusterSchemaStmt   func(sqlText string, stmt *sqlast.Statement) error
	ValidatePrimarySchema       func(pk string, schema *store.Schema) error
	DeclaredTriggersAndValidate func(ct *sqlast.CreateTableStmt, schema *store.Schema, columnar bool) ([sha256.Size]byte, error)
	CompileLocalIndex           func(store.IndexDefinition) (IndexMetaView, error)
}

// ConflictColumnInfo mirrors the column metadata needed by ValidateConflictAction.
type ConflictColumnInfo struct {
	Path          string
	Types         uint16
	Required      bool
	DefaultSQL    string
	GeneratedExpr string
}

// ConflictTableInfo mirrors sql/driver.TableInfo fields needed by conflict validation.
type ConflictTableInfo struct {
	Name        string
	PrimaryKey  string
	PrimaryKeys []string
	Columns     []ConflictColumnInfo
}

// ConflictHost provides SQL-specific upsert/default/coercion callbacks from sql/driver.
type ConflictHost struct {
	ValidateUpsertAction      func(tableName, alias string, primaryKey string, primaryKeys []string, cols []ConflictColumnInfo, action *sqlast.InsertConflictUpdate) error
	ValidateTemplateSchema    func(action *sqlast.InsertConflictUpdate, schema *store.Schema) error
	BindConflictDefaults      func(action *sqlast.InsertConflictUpdate) (*sqlast.InsertConflictUpdate, error)
	EncodeAssignmentScalar    func(op sqlast.Operand, args []any) ([]byte, error)
	ValidJSONNumber           func(string) bool
	ValidatePutAt             func(key, candidate []byte, times *hlc.StatementTimes) replicatedstate.MutationValidation
	MaterializeUpdate         func(stmt *query.DMLStatement, exec *query.Exec, current, candidate []byte, args []any, maxDocBytes int, times *hlc.StatementTimes) ([]byte, bool, error)
	TypedInputReadsClock      func() bool
	CoerceTypedColumnsAt      func(value []byte, maxDocBytes int, times *hlc.StatementTimes) ([]byte, error)
	ApplyGeneratedColumns     func(value []byte, maxDocBytes int) ([]byte, error)
	CanonicalCapturePostimage func(value []byte, maxDocBytes int) ([]byte, error)
	IsTargetBoundError        func(error) bool
}

// BindHost adapts *Database / *dbConnector / *database for BindCore.
type BindHost interface {
	Errors() Errors
	ValidationHost() ValidationHost
	ConnectorLock()
	ConnectorUnlock()
	ConnectorClosed() bool
	ConnectorRefs() int
	CoreLock()
	CoreUnlock()
	CoreClosed() bool
	CorePath() string
	CoreDataDir() string
	CurrentReplicated() *StoreIdentity
	SetCurrentReplicated(*StoreIdentity)
	SettleCatalogLocked() error
	TxnLog() *durable.TxnLog
	HasServingClaimOrFenceOrRetired() bool
	LocalShardStore() *ShardStoreIdentity
	CatalogTableCount() int
	CatalogViewCount() int
	TableInfoForBind(name string) (exists, schemaMatches, materialized, hasCollection, hasFile, hasIndexes, hasSchema bool, storage string, primaryKeys []string, indexCount int, err error)
	ValidateTableCatalogProfile(name string) error
	ValidateReservedBundleLocked(expected StoreIdentity, sidecars SidecarProfile, logID [16]byte) error
	CheckRetirementCapacityLocked(n int) error
	StoragePathInUseLocked(path string) bool
	PrepareCandidate(name, storage string, isBundle bool, sidecars SidecarProfile) (candidate any, coll *durable.Table, err error)
	RollbackCandidate(name string, candidate any, unpubTag string) []error
	IdentityForCandidate(binding StoreBinding, logID [16]byte, userTable string, candidate any, sidecars SidecarProfile) (StoreIdentity, error)
	CandidateRelationMeta(candidate any) (storage string, limits StoreLimits, localIndexDigest, schemaDigest [sha256.Size]byte, columnar bool)
	ApplyPublished(names []string, candidates []any, stored StoreIdentity) (previousPending bool)
	RestorePrevious(names []string, previousPending bool)
	MarkCatalogPending()
	PersistCatalogLocked(custom bool) (published bool, err error)
}

// ChildReservationHost adapts *Database for ReserveChildApply / ChildApplyReservation.
type ChildReservationHost interface {
	Errors() Errors
	ConnectorLock()
	ConnectorUnlock()
	ConnectorReady() (busy bool, closed bool)
	CoreLock()
	CoreRLock()
	CoreUnlock()
	CoreRUnlock()
	CanReserve(expected StoreIdentity, coldSnapshot bool) (ok bool, err error)
	CheckApplyAndReservation(expected StoreIdentity, reservedMatches func() bool, currentMatches func() bool) (done bool, err error)
	SettleCatalogLocked() error
	ReservationPaths() [2]string
	PublishReservation() (bool, error)
	ReservationState(expected StoreIdentity) (found bool, pending bool, err error)
	ReadReservation(applyIdentityDst any) error
}

// ChildStageOpenHost adapts *Database for OpenChildStage.
type ChildStageOpenHost interface {
	Errors() Errors
	ValidateApplyOptions(expected StoreIdentity) error
	ConnectorLock()
	ConnectorUnlock()
	ConnectorClosed() bool
	ConnectorRefs() int
	ConnectorExclusive() bool
	SetConnectorExclusive(bool)
	CoreLock()
	CoreUnlock()
	CoreClosed() bool
	HasStageOrApplyClaim() bool
	MatchesBaseIdentity(expected StoreIdentity) bool
	SettleCatalogLocked() error
	TxnLog() *durable.TxnLog
	QualifyMarker() error
	RelationCollection(name string) *durable.Table
	ValidatePublishedApplyForStage(expected StoreIdentity, stage *rangesplit.ChildStage) error
	InstallStageClaim(stage *rangesplit.ChildStage, owned distribution.KeyRange)
}

// ChildStageActivateHost adapts *ReplicatedChildStage for Activate and Close.
type ChildStageActivateHost interface {
	Errors() Errors
	Base() StoreIdentity
	Owned() distribution.KeyRange
	Stage() *rangesplit.ChildStage
	StateBinding() replicatedstate.Binding
	LockAndVerifyForActivate() (ok bool, err error)
	UnlockAfterActivate()
	SettleCatalogLocked() error
	TxnLog() *durable.TxnLog
	QualifyMarker() error
	PrepareApplyStorage() (identityZero bool, systemTable *durable.Table, captureTable *durable.Table, systemLimits StoreLimits, txnLimits durable.TxnLimits, err error)
	MarkSeedPending()
	CheckpointGroup() *durable.CheckpointGroup
	SetCheckpointGroup(*durable.CheckpointGroup)
	PrepareSingleTarget(certificate rangesplit.CutoverCertificate, staticBootstrap *pb.Snapshot, system replicatedstate.TableTarget, artifactOptions replicatedstate.SnapshotArtifactOptions) (*replicatedstate.StagedSnapshotPreparation, []durable.NamedTable, *durable.Table, error)
	PrepareBundleTarget(certificate rangesplit.CutoverCertificate, staticBootstrap *pb.Snapshot, system replicatedstate.TableTarget, artifactOptions replicatedstate.SnapshotArtifactOptions) (*replicatedstate.StagedSnapshotPreparation, []durable.NamedTable, []replicatedstate.RelationTable, error)
	InstallActivatedClaim(machine *replicatedstate.Machine, baseDigest [32]byte)
	LockAndVerifyForClose() bool
	UnlockAndReleaseForClose() error
}

// OpenRequestScanner abstracts the read fence for ScanOpenRequestHeads.
type OpenRequestScanner interface {
	ScanOpenRequestHeads(
		rangeIdentity requestledger.Digest,
		after requestledger.RequestKey,
		limit int,
		minimumApplied uint64,
	) (replicatedstate.OpenRequestScanResult, error)
}

// AppendHexString appends a lowercase quoted hex string to w.
func AppendHexString(w vibejson.TrustedAppender, src []byte) vibejson.TrustedAppender {
	var encoded [sha256.Size * 2]byte
	n := hex.Encode(encoded[:], src)
	w = w.RawByteUnchecked('"').RawBytesUnchecked(encoded[:n])
	return w.RawByteUnchecked('"')
}

// AppendStringArray appends a JSON array of strings to w.
func AppendStringArray(w vibejson.TrustedAppender, values []string) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('[')
	for i, v := range values {
		if i != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(v)
	}
	return w.RawByteUnchecked(']')
}

// DecodeLowerHex decodes an exact-length lowercase hex JSON string into dst.
func DecodeLowerHex(c *vibejson.DecodeCursor, dst []byte, grammar, label string) error {
	raw, err := c.Raw()
	if err != nil {
		return err
	}
	expected := hex.EncodedLen(len(dst))
	text, unescaped := raw.StringBytes()
	if !unescaped {
		if len(raw.Bytes()) > expected*6+2 {
			return errors.New(grammar)
		}
		var scratch [sha256.Size * 2 * 6]byte
		var isString bool
		text, isString, err = raw.AppendText(scratch[:0])
		if err != nil {
			return err
		}
		if !isString {
			return errors.New(grammar)
		}
	}
	if len(text) != expected || containsUpperASCII(text) {
		return errors.New(grammar)
	}
	if _, err := hex.Decode(dst, text); err != nil {
		return fmt.Errorf("%s: %w", label, err)
	}
	return nil
}

func containsUpperASCII(value []byte) bool {
	for _, b := range value {
		if b >= 'A' && b <= 'Z' {
			return true
		}
	}
	return false
}

// DecodeRequiredUint16 decodes a non-null uint16 JSON number.
func DecodeRequiredUint16(c *vibejson.DecodeCursor, label string, dst *uint16) error {
	null, err := c.Null()
	if err != nil {
		return err
	}
	if null {
		return fmt.Errorf("vibedb: %s must not be null", label)
	}
	return c.Uint(dst)
}

// DecodePointerArray decodes a non-empty bounded JSON array of strings.
func DecodePointerArray(c *vibejson.DecodeCursor, label string, maxCount int, dst *[]string) error {
	if err := c.BeginArray(label); err != nil {
		return fmt.Errorf("vibedb: %s must be a JSON array", label)
	}
	var items [distribution.KeyspaceWidth]string
	count := 0
	for first := true; ; first = false {
		more, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !more {
			break
		}
		if count >= maxCount || count >= len(items) {
			return fmt.Errorf("vibedb: %s exceeds %d entries", label, maxCount)
		}
		if err := c.String(&items[count]); err != nil {
			return err
		}
		count++
	}
	if count == 0 {
		return fmt.Errorf("vibedb: %s must not be empty", label)
	}
	out := make([]string, count)
	copy(out, items[:count])
	*dst = out
	return nil
}

// DecodeVibeObject parses a strict JSON object whose fields are known in fields.
func DecodeVibeObject(
	c *vibejson.DecodeCursor,
	objectLabel, errLabel, fieldLabel string,
	fields vibejson.FieldSet,
	mark func(seen *uint64, index int, kind, name string) error,
	assign func(index int) error,
) (uint64, error) {
	if err := c.BeginObject(objectLabel); err != nil {
		return 0, fmt.Errorf("vibedb: %s must be a JSON object", errLabel)
	}
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return 0, err
		}
		if !ok {
			return seen, nil
		}
		index, known := fields.Lookup(name, true)
		if !known {
			return 0, fmt.Errorf("vibedb: %s contains unknown member %q", fieldLabel, name)
		}
		if err := mark(&seen, index, fieldLabel, name); err != nil {
			return 0, err
		}
		if err := assign(index); err != nil {
			return 0, err
		}
	}
}

// RequireFields verifies every expected bit in seen is set.
func RequireFields(seen uint64, names []string, kind string) error {
	for index, name := range names {
		if seen&(uint64(1)<<index) == 0 {
			return fmt.Errorf("vibedb: %s is missing member %q", kind, name)
		}
	}
	return nil
}

// MarkField sets bit index in seen or reports a duplicate member error.
func MarkField(seen *uint64, index int, kind, name string) error {
	bit := uint64(1) << index
	if *seen&bit != 0 {
		return fmt.Errorf("vibedb: %s contains duplicate member %q", kind, name)
	}
	*seen |= bit
	return nil
}

// CheckValueByteBound probes the raw JSON token size before decoding.
func CheckValueByteBound(c *vibejson.DecodeCursor, limit int, msg string) error {
	probe := *c
	raw, err := probe.Raw()
	if err != nil {
		return err
	}
	if len(raw.Bytes()) > limit {
		return errors.New(msg)
	}
	return nil
}

// ReceiveArtifactFn mirrors (*rangesplit.ChildStage).ReceiveArtifact callback shape.
type ReceiveArtifactFn = func(io.Reader, rangesplit.ChildStageCursorPersistence) (rangesplit.ChildArtifactManifest, error)
