package driver

import (
	sqldriver "database/sql/driver"
	"encoding/json"
	"errors"
	"os"
	"sync/atomic"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// Sentinel errors returned by optional cluster write routing. Kept untagged in
// sql/driver so standalone and norepl builds share identical sentinel values
// without importing clusterdriver or internal/repldriver.
var (
	ErrCrossShardWrite   = errors.New("vibedb: cross-shard write unsupported")
	ErrShardKeyImmutable = errors.New("vibedb: shard key is immutable")
	ErrScatterWrite      = errors.New("vibedb: write does not resolve to a single shard")
	ErrShardKeyNotLocal  = errors.New("vibedb: unique or primary key does not contain every shard-key column")
)

type driverReadCut interface {
	FullOwnership() bool
	OwnsKey(relation uint16, key []byte) bool
}

type driverRelationID = uint16

const (
	driverSystemTableName            = clusterSystemTableName
	driverTransitionCaptureTableName = clusterTransitionCaptureTableName
)

// Cluster extension keys stored as opaque json.RawMessage slots on catalogFile.
const (
	clusterExtShardStore           = "shard_store"
	clusterExtShardStoreFence      = "shard_store_fence"
	clusterExtReplicatedShardStore = "replicated_shard_store"
	clusterExtReplicatedApply      = "replicated_apply"
	clusterExtReplicatedChildApply = "replicated_child_apply"

	// Frozen cluster protocol constants mirrored here so core files do not
	// import internal/repldriver just for immutable wire/format values.
	clusterSystemTableName            = "__vibedb_replicated_state"
	clusterTransitionCaptureTableName = "__vibedb_split_capture"
	clusterDefaultVirtualBucketBits   = uint8(20)
	clusterCurrentTupleVersion        = 1
	clusterNativeMapperVersion        = 1
	clusterMaxRelationsPerBundle      = 59
)

// Well-known opaque cluster slot keys for DriverHost.GetClusterSlot/SetClusterSlot.
const (
	ClusterSlotServingClaim                 = "serving_claim"
	ClusterSlotReplicatedApplyClaim         = "replicated_apply_claim"
	ClusterSlotReplicatedChildStageClaim    = "replicated_child_stage_claim"
	ClusterSlotReplicatedSnapshotStageClaim = "replicated_snapshot_stage_claim"
	ClusterSlotReplicatedRestoreStageClaim  = "replicated_restore_stage_claim"
	ClusterSlotReplicatedRelations          = "replicated_relations"
	ClusterSlotReplicatedRelationDirectory  = "replicated_relation_directory"
)

// ClusterCodec encodes, decodes, bounds-checks, and validates the opaque
// cluster metadata extensions carried on a catalogFile. Standalone and norepl
// builds leave extensions empty and fail closed on non-empty payloads.
type ClusterCodec interface {
	AppendCatalogExtensions(w vibejson.TrustedAppender, catalog CatalogHost) vibejson.TrustedAppender
	DecodeCatalogExtension(c *vibejson.DecodeCursor, key string, catalog CatalogHost) error
	ValidateCatalogExtensions(catalog CatalogHost) error
	ExtensionsSizeUpperBound(catalog CatalogHost) (int, error)
}

// IndexMetaView is the immutable read-only projection of a table index needed
// by cluster schema validation and routing locality checks.
type IndexMetaView struct {
	Name   string
	Paths  []string
	Method string
	Unique bool
}

// TableMetaHost exposes the narrow read-only table metadata boundary needed by
// cluster routing, schema validation, and replication without leaking *tableMeta.
type TableMetaHost interface {
	PrimaryKeyPaths() []string
	Indexes() []IndexMetaView
	HasChecks() bool
	HasTriggers() bool
	IsColumnar() bool
	ReplicatedDigest() [32]byte
}

// CatalogHost exposes the narrow catalog metadata and opaque extension slots
// needed across the driver/cluster boundary without exposing catalogFile fields.
type CatalogHost interface {
	ExtensionRaw(key string) json.RawMessage
	SetExtensionRaw(key string, raw json.RawMessage)
	HasClusterBinding() bool
	HasShardStore() bool
	HasShardStoreFence() bool
	HasReplicatedShardStore() bool
	HasReplicatedApply() bool
	HasReplicatedChildApply() bool
	FormatVersion() string
	SetFormatVersion(version string)
	TableCount() int
	ViewCount() int
	TableMeta(name string) (*tableMeta, bool)
	SetTableMeta(name string, meta *tableMeta)
	RemoveTableMeta(name string)
	LookupTableMeta(name string) (TableMetaHost, bool)
	GetShardStore() *ShardStoreIdentity
	GetShardStoreErr() (*ShardStoreIdentity, error)
	SetShardStore(v *ShardStoreIdentity)
	GetShardStoreFence() *ShardStoreFence
	SetShardStoreFence(v *ShardStoreFence)
	GetReplicatedShardStore() *ReplicatedShardStoreIdentity
	GetReplicatedShardStoreErr() (*ReplicatedShardStoreIdentity, error)
	SetReplicatedShardStore(v *ReplicatedShardStoreIdentity)
	GetReplicatedApply() *replicatedApplyMeta
	GetReplicatedApplyErr() (*replicatedApplyMeta, error)
	SetReplicatedApply(v *replicatedApplyMeta)
	GetReplicatedChildApply() *replicatedApplyMeta
	GetReplicatedChildApplyErr() (*replicatedApplyMeta, error)
	SetReplicatedChildApply(v *replicatedApplyMeta)
	EnsureObjectMaps()
}

// ClusterRouting abstracts compiled table placement routing behind the
// ClusterSeam boundary without exposing internal/repldriver types to sql/driver.
type ClusterRouting interface {
	Binding(table string) *PlacementBinding
	ValidatePlacementLocality(table string, primaryKeys []string) error
	ValidateUniqueIndexLocality(table, index string, paths []string) error
	ValidateOpenedSchema(host DriverHost) error
}

// PlacementBinding wraps an opaque compiled table placement binding owned by
// the registered ClusterSeam implementation.
type PlacementBinding struct {
	raw any
}

// NewPlacementBinding wraps a seam-owned placement binding handle.
func NewPlacementBinding(raw any) *PlacementBinding {
	if raw == nil {
		return nil
	}
	return &PlacementBinding{raw: raw}
}

// Raw returns the underlying seam-owned placement binding handle.
func (b *PlacementBinding) Raw() any {
	if b == nil {
		return nil
	}
	return b.raw
}

// InsertPreflight carries reusable scratch state for single-shard INSERT
// preflight routing without per-row allocations.
type InsertPreflight struct {
	Text  []byte
	State any
}

// Add checks that document routes to the same shard as prior rows in s.
func (s *InsertPreflight) Add(binding *PlacementBinding, document []byte, row int) error {
	if binding == nil || binding.raw == nil {
		return nil
	}
	rs := currentRoutingSeam()
	if rs == nil {
		return nil
	}
	return rs.AddPreflight(binding.raw, s, document, row)
}

// RoutingSeam implements optional single-shard write routing and locality
// checks for a registered ClusterSeam.
type RoutingSeam interface {
	AddPreflight(binding any, state *InsertPreflight, document []byte, row int) error
	CheckUpsertShardKeyImmutable(host ConnHost, binding any, current, replacement []byte) error
	RouteUpdateInto(host ConnHost, binding any, statement *query.DMLStatement, args []any, document, text []byte) ([]byte, error)
	RouteDelete(host ConnHost, binding any, statement *query.DMLStatement, args []any) error
}

// ConnHost exposes the narrow per-connection state needed by cluster routing,
// point execution, and read reuse hooks without leaking *conn.
type ConnHost interface {
	ClusterRouterRaw() any
	SetClusterRouter(router any)
	PointRaw() []byte
	SetPointRaw(buf []byte)
	IsDirectWritesFenced() bool
	SetDirectWritesFenced(fenced bool)
	ResetForReadReuse() error
}

// TxHost exposes the narrow transaction boundary needed by replicated apply
// and distributed transaction hooks without leaking *tx.
type TxHost interface {
	RefusesWrites() bool
	Finish()
}

// DriverHost exposes the narrow standalone database lifecycle, locking, and
// catalog boundaries needed by a ClusterSeam implementation.
type DriverHost interface {
	Lock()
	RLock()
	Unlock()
	RUnlock()
	ClusterState() any
	SetClusterState(state any)
	ClusterRouting() ClusterRouting
	SetClusterRouting(routing ClusterRouting)
	Catalog() CatalogHost
	Path() string
	DataDir() string
	Closed() bool
	CheckpointGroup() *durable.CheckpointGroup
	TxnLog() *durable.TxnLog
	TxnLimits() durable.TxnLimits
	TableCount() int
	TableDurable(name string) *durable.Table
	ValidateReplicatedCatalog() error
	EnsureDataDir() error
	DirectorySync(path string) error
	PersistCatalogLocked() (bool, error)
	SettleCatalogLocked() error
	StoragePathInUseLocked(path string) bool
	TablePathForMeta(meta *tableMeta) string
	NextTableSchemaRevLocked() uint64
	AdvanceLayoutEpochLocked()
	CatalogWritePending() bool
	SetCatalogWritePending(pending bool)
	CatalogFencePending() bool
	SetCatalogFencePending(pending bool)
	GetClusterSlot(key string) any
	SetClusterSlot(key string, val any)
	GetSchemaTransition() []byte
	GetSchemaMembership() durable.CheckpointMembershipWitness
	GetSchemaAuthorization() [32]byte
	GetSchemaCatalogCAS() [32]byte
	CachedReplicatedShardStore() *ReplicatedShardStoreIdentity
	Close() error
}

// ConnectorHost exposes the narrow dbConnector ownership and exclusivity
// boundary required by replicated apply and staging workflows.
type ConnectorHost interface {
	Lock()
	Unlock()
	Closed() bool
	SetClosed(closed bool)
	Refs() int
	IncrementRefs()
	AddRef()
	Exclusive() bool
	SetExclusive(exclusive bool)
	Driver() DriverHost
	ReleaseLocked() error
	CloseDatabaseLocked() error
}

// ClusterSeam connects standalone sql/driver to an optional cluster and
// replication implementation (clusterdriver). It contains zero mutable
// exported fields.
type ClusterSeam interface {
	Enabled() bool
	Codec() ClusterCodec
	Routing() RoutingSeam
	MigrateCatalogFormat(catalog CatalogHost) (int, error)
	SystemTableName() string
	TransitionCaptureTableName() string
	ValidateDatabase(host DriverHost) error
	HasReplicatedBinding(catalog CatalogHost) bool
	HasActiveApply(host DriverHost) bool
	HasActiveChildStage(host DriverHost) bool
}

// activeClusterSeam is intentionally unexported so the package exposes zero
// mutable exported fields or variables.
var activeClusterSeam atomic.Pointer[ClusterSeam]

// RegisterClusterSeam installs the optional cluster and replication seam
// implementation. Passing nil restores standalone no-op behavior.
func RegisterClusterSeam(seam ClusterSeam) {
	registerClusterSeam(seam)
}

func registerClusterSeam(seam ClusterSeam) {
	if seam == nil {
		activeClusterSeam.Store(nil)
		return
	}
	activeClusterSeam.Store(&seam)
}

func currentClusterSeam() ClusterSeam {
	p := activeClusterSeam.Load()
	if p == nil {
		return nil
	}
	return *p
}

// ClusterOpenPolicySeam is an optional interface implemented by ClusterSeam
// providers to verify shard-store and replicated open policies and writer locks
// without leaking cluster types into sql/driver.
type ClusterOpenPolicySeam interface {
	VerifyOpenPolicy(absolute, dataDir string, catalog CatalogHost, exists bool, policy OpenPolicy) (newShardStoreRaw json.RawMessage, err error)
	LockWriter(openOptions any, lockFile *os.File) error
}

func currentClusterOpenSeam() ClusterOpenPolicySeam {
	ops, _ := currentClusterSeam().(ClusterOpenPolicySeam)
	return ops
}

func currentClusterCodec() ClusterCodec {
	if seam := currentClusterSeam(); seam != nil {
		return seam.Codec()
	}
	return nil
}

func currentRoutingSeam() RoutingSeam {
	if seam := currentClusterSeam(); seam != nil {
		return seam.Routing()
	}
	return nil
}

// OpenConnectorWithSetup opens a standalone database connector at dsn and runs
// setup against its DriverHost before returning the connector. On setup error,
// the connector is closed before returning.
func OpenConnectorWithSetup(dsn string, setup func(DriverHost) error) (sqldriver.Connector, error) {
	connector, err := openConnector(dsn)
	if err != nil {
		return nil, err
	}
	if setup != nil {
		if err := setup(connector.db.driverHost()); err != nil {
			_ = connector.Close()
			return nil, err
		}
	}
	return connector, nil
}

// Compile-time interface assertions.
var (
	_ CatalogHost   = catalogHost{}
	_ TableMetaHost = tableMetaHost{}
	_ DriverHost    = databaseHost{}
	_ ConnectorHost = connectorHost{}
	_ ConnHost      = connHost{}
	_ TxHost        = txHost{}
)
