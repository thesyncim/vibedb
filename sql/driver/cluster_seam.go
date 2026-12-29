package driver

import (
	"bytes"
	sqldriver "database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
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
	seam := currentClusterSeam()
	if seam == nil {
		return nil
	}
	ops, _ := seam.(ClusterOpenPolicySeam)
	return ops
}

func currentClusterCodec() ClusterCodec {
	seam := currentClusterSeam()
	if seam == nil {
		return nil
	}
	return seam.Codec()
}

func currentRoutingSeam() RoutingSeam {
	seam := currentClusterSeam()
	if seam == nil {
		return nil
	}
	return seam.Routing()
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

// catalogHost adapts *catalogFile to CatalogHost.
type catalogHost struct {
	c *catalogFile
}

func (c *catalogFile) catalogHost() CatalogHost {
	return catalogHost{c: c}
}

func (h catalogHost) ExtensionRaw(key string) json.RawMessage {
	if h.c == nil {
		return nil
	}
	return h.c.clusterExtensionRaw(key)
}

func (h catalogHost) SetExtensionRaw(key string, raw json.RawMessage) {
	if h.c == nil {
		return
	}
	h.c.setClusterExtensionRaw(key, raw)
}

func (h catalogHost) HasClusterBinding() bool {
	if h.c == nil {
		return false
	}
	return h.c.hasAnyClusterMetadata()
}

func (h catalogHost) HasShardStore() bool {
	return h.c != nil && len(h.c.shardStoreRaw) != 0
}

func (h catalogHost) HasShardStoreFence() bool {
	return h.c != nil && len(h.c.shardStoreFenceRaw) != 0
}

func (h catalogHost) HasReplicatedShardStore() bool {
	return h.c != nil && len(h.c.replicatedShardStoreRaw) != 0
}

func (h catalogHost) HasReplicatedApply() bool {
	return h.c != nil && len(h.c.replicatedApplyRaw) != 0
}

func (h catalogHost) HasReplicatedChildApply() bool {
	return h.c != nil && len(h.c.replicatedChildApplyRaw) != 0
}

func (h catalogHost) FormatVersion() string {
	if h.c == nil {
		return ""
	}
	return h.c.FormatVersion
}

func (h catalogHost) SetFormatVersion(version string) {
	if h.c == nil {
		return
	}
	h.c.FormatVersion = version
}

func (h catalogHost) TableCount() int {
	if h.c == nil {
		return 0
	}
	return h.c.Tables.len()
}

func (h catalogHost) ViewCount() int {
	if h.c == nil {
		return 0
	}
	return h.c.Views.len()
}

func (h catalogHost) TableMeta(name string) (*tableMeta, bool) {
	if h.c == nil {
		return nil, false
	}
	return h.c.Tables.find(name)
}

func (h catalogHost) SetTableMeta(name string, meta *tableMeta) {
	if h.c == nil {
		return
	}
	h.c.Tables.set(name, meta)
}

func (h catalogHost) RemoveTableMeta(name string) {
	if h.c == nil {
		return
	}
	h.c.Tables.remove(name)
}

func (h catalogHost) GetShardStore() *ShardStoreIdentity { return h.c.getShardStore() }
func (h catalogHost) GetShardStoreErr() (*ShardStoreIdentity, error) {
	return h.c.getShardStoreErr()
}
func (h catalogHost) SetShardStore(v *ShardStoreIdentity) { h.c.setShardStore(v) }
func (h catalogHost) GetShardStoreFence() *ShardStoreFence {
	return h.c.getShardStoreFence()
}
func (h catalogHost) SetShardStoreFence(v *ShardStoreFence) { h.c.setShardStoreFence(v) }
func (h catalogHost) GetReplicatedShardStore() *ReplicatedShardStoreIdentity {
	return h.c.getReplicatedShardStore()
}
func (h catalogHost) GetReplicatedShardStoreErr() (*ReplicatedShardStoreIdentity, error) {
	return h.c.getReplicatedShardStoreErr()
}
func (h catalogHost) SetReplicatedShardStore(v *ReplicatedShardStoreIdentity) {
	h.c.setReplicatedShardStore(v)
}
func (h catalogHost) GetReplicatedApply() *replicatedApplyMeta { return h.c.getReplicatedApply() }
func (h catalogHost) GetReplicatedApplyErr() (*replicatedApplyMeta, error) {
	return h.c.getReplicatedApplyErr()
}
func (h catalogHost) SetReplicatedApply(v *replicatedApplyMeta) { h.c.setReplicatedApply(v) }
func (h catalogHost) GetReplicatedChildApply() *replicatedApplyMeta {
	return h.c.getReplicatedChildApply()
}
func (h catalogHost) GetReplicatedChildApplyErr() (*replicatedApplyMeta, error) {
	return h.c.getReplicatedChildApplyErr()
}
func (h catalogHost) SetReplicatedChildApply(v *replicatedApplyMeta) {
	h.c.setReplicatedChildApply(v)
}

func (h catalogHost) LookupTableMeta(name string) (TableMetaHost, bool) {
	if h.c == nil {
		return nil, false
	}
	meta, ok := h.c.Tables.find(name)
	if !ok {
		return nil, false
	}
	return tableMetaHost{m: meta}, true
}

type tableMetaHost struct {
	m *tableMeta
}

func (h tableMetaHost) PrimaryKeyPaths() []string {
	if h.m == nil {
		return nil
	}
	return h.m.primaryKeyPaths()
}

func (h tableMetaHost) Indexes() []IndexMetaView {
	if h.m == nil || len(h.m.Indexes) == 0 {
		return nil
	}
	out := make([]IndexMetaView, len(h.m.Indexes))
	for i, idx := range h.m.Indexes {
		out[i] = IndexMetaView{Name: idx.Name, Paths: idx.Paths, Method: idx.Method, Unique: idx.Unique}
	}
	return out
}

func (h tableMetaHost) HasChecks() bool   { return h.m != nil && len(h.m.Checks) != 0 }
func (h tableMetaHost) HasTriggers() bool { return h.m != nil && len(h.m.Triggers) != 0 }
func (h tableMetaHost) IsColumnar() bool  { return h.m != nil && h.m.Columnar }
func (h tableMetaHost) ReplicatedDigest() [32]byte {
	if h.m == nil {
		return [32]byte{}
	}
	return h.m.replicatedDigest()
}

// migrateFormatOnOpen delegates to the registered ClusterSeam, falling back
// to standalone v1.0 -> v1.1 validation when no seam is registered.
func (c *catalogFile) migrateFormatOnOpen() (int, error) {
	if seam := currentClusterSeam(); seam != nil {
		return seam.MigrateCatalogFormat(c.catalogHost())
	}
	if c == nil {
		return 0, fmt.Errorf("vibedb: nil catalog")
	}
	steps := 0
	switch c.FormatVersion {
	case "", "1.0":
		steps = 1
	case "1.1":
	default:
		return 0, fmt.Errorf("invalid catalog format_version %q", c.FormatVersion)
	}
	if steps > 0 {
		c.ensureObjectMaps()
		if !c.hasReplicatedShardStore() && !c.hasShardStore() {
			c.FormatVersion = "1.1"
		}
	}
	return steps, nil
}

func (h catalogHost) EnsureObjectMaps() {
	if h.c == nil {
		return
	}
	h.c.ensureObjectMaps()
}

func (c *catalogFile) clusterExtSlot(key string) *json.RawMessage {
	if c == nil {
		return nil
	}
	switch key {
	case clusterExtShardStore:
		return &c.shardStoreRaw
	case clusterExtShardStoreFence:
		return &c.shardStoreFenceRaw
	case clusterExtReplicatedShardStore:
		return &c.replicatedShardStoreRaw
	case clusterExtReplicatedApply:
		return &c.replicatedApplyRaw
	case clusterExtReplicatedChildApply:
		return &c.replicatedChildApplyRaw
	default:
		return nil
	}
}

func (c *catalogFile) clusterExtensionRaw(key string) json.RawMessage {
	if slot := c.clusterExtSlot(key); slot != nil {
		return *slot
	}
	return nil
}

func (c *catalogFile) setClusterExtensionRaw(key string, raw json.RawMessage) {
	if slot := c.clusterExtSlot(key); slot != nil {
		*slot = raw
	}
}

func (c *catalogFile) hasAnyClusterMetadata() bool {
	if c == nil {
		return false
	}
	return len(c.shardStoreRaw) != 0 || len(c.shardStoreFenceRaw) != 0 ||
		len(c.replicatedShardStoreRaw) != 0 || len(c.replicatedApplyRaw) != 0 ||
		len(c.replicatedChildApplyRaw) != 0
}

func (c *catalogFile) hasShardStore() bool {
	return c != nil && len(c.shardStoreRaw) != 0
}

func (c *catalogFile) hasShardStoreFence() bool {
	return c != nil && len(c.shardStoreFenceRaw) != 0
}

func (c *catalogFile) hasReplicatedShardStore() bool {
	return c != nil && len(c.replicatedShardStoreRaw) != 0
}

func (c *catalogFile) hasReplicatedApply() bool {
	return c != nil && len(c.replicatedApplyRaw) != 0
}

func (c *catalogFile) hasReplicatedChildApply() bool {
	return c != nil && len(c.replicatedChildApplyRaw) != 0
}

// malformedClusterExtSentinel marks an opaque slot that was assigned an
// invalid or unencodable metadata value so fail-closed validators reject it
// instead of silently treating the slot as absent.
var malformedClusterExtSentinel = json.RawMessage(`{invalid}`)

func decodeClusterExt[Wire, Out any](raw json.RawMessage, convert func(Wire) Out) (*Out, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded Wire
	if err := vibejson.Unmarshal(raw, &decoded); err != nil {
		return nil, err
	}
	v := convert(decoded)
	return &v, nil
}

func decodeClusterExtOrNil[Out any](fn func() (*Out, error)) *Out {
	v, err := fn()
	if err != nil {
		return nil
	}
	return v
}

func encodeClusterExt[In, Wire any](c *catalogFile, slot *json.RawMessage, v *In, valid func(*In) bool, convert func(In) Wire) {
	if c == nil {
		return
	}
	if v == nil {
		*slot = nil
		return
	}
	if valid != nil && !valid(v) {
		*slot = malformedClusterExtSentinel
		return
	}
	encoded := convert(*v)
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		*slot = malformedClusterExtSentinel
		return
	}
	*slot = raw
}

// Unexported catalogFile seam accessors backed exclusively by the five opaque
// json.RawMessage extension slots on catalogFile.
func (c *catalogFile) getShardStoreErr() (*ShardStoreIdentity, error) {
	if c == nil {
		return nil, nil
	}
	return decodeClusterExt(c.shardStoreRaw, func(d shardStoreIdentityVibe) ShardStoreIdentity { return ShardStoreIdentity(d) })
}
func (c *catalogFile) getShardStore() *ShardStoreIdentity {
	return decodeClusterExtOrNil(c.getShardStoreErr)
}
func (c *catalogFile) setShardStore(v *ShardStoreIdentity) {
	encodeClusterExt(c, &c.shardStoreRaw, v, nil, func(s ShardStoreIdentity) shardStoreIdentityVibe { return shardStoreIdentityVibe(s) })
}

func (c *catalogFile) getShardStoreFenceErr() (*ShardStoreFence, error) {
	if c == nil {
		return nil, nil
	}
	return decodeClusterExt(c.shardStoreFenceRaw, func(d shardStoreFenceVibe) ShardStoreFence { return ShardStoreFence(d) })
}
func (c *catalogFile) getShardStoreFence() *ShardStoreFence {
	return decodeClusterExtOrNil(c.getShardStoreFenceErr)
}
func (c *catalogFile) setShardStoreFence(v *ShardStoreFence) {
	encodeClusterExt(c, &c.shardStoreFenceRaw, v, nil, func(s ShardStoreFence) shardStoreFenceVibe { return shardStoreFenceVibe(s) })
}

func (c *catalogFile) getReplicatedShardStoreErr() (*ReplicatedShardStoreIdentity, error) {
	if c == nil {
		return nil, nil
	}
	return decodeClusterExt(c.replicatedShardStoreRaw, func(d replicatedStoreIdentityVibe) ReplicatedShardStoreIdentity { return d.identity })
}
func (c *catalogFile) getReplicatedShardStore() *ReplicatedShardStoreIdentity {
	return decodeClusterExtOrNil(c.getReplicatedShardStoreErr)
}
func (c *catalogFile) setReplicatedShardStore(v *ReplicatedShardStoreIdentity) {
	encodeClusterExt(c, &c.replicatedShardStoreRaw, v,
		func(s *ReplicatedShardStoreIdentity) bool { return int(s.RelationCount) == len(s.Relations) },
		func(s ReplicatedShardStoreIdentity) replicatedStoreIdentityVibe {
			return replicatedStoreIdentityVibe{identity: s}
		})
}

func (c *catalogFile) getReplicatedApplyErr() (*replicatedApplyMeta, error) {
	if c == nil {
		return nil, nil
	}
	return decodeClusterExt(c.replicatedApplyRaw, func(d replicatedApplyMetaVibe) replicatedApplyMeta { return d.meta })
}
func (c *catalogFile) getReplicatedApply() *replicatedApplyMeta {
	return decodeClusterExtOrNil(c.getReplicatedApplyErr)
}
func (c *catalogFile) setReplicatedApply(v *replicatedApplyMeta) {
	encodeClusterExt(c, &c.replicatedApplyRaw, v, nil, func(m replicatedApplyMeta) replicatedApplyMetaVibe { return replicatedApplyMetaVibe{meta: m} })
}

func (c *catalogFile) getReplicatedChildApplyErr() (*replicatedApplyMeta, error) {
	if c == nil {
		return nil, nil
	}
	return decodeClusterExt(c.replicatedChildApplyRaw, func(d replicatedApplyMetaVibe) replicatedApplyMeta { return d.meta })
}
func (c *catalogFile) getReplicatedChildApply() *replicatedApplyMeta {
	return decodeClusterExtOrNil(c.getReplicatedChildApplyErr)
}
func (c *catalogFile) setReplicatedChildApply(v *replicatedApplyMeta) {
	encodeClusterExt(c, &c.replicatedChildApplyRaw, v, nil, func(m replicatedApplyMeta) replicatedApplyMetaVibe { return replicatedApplyMetaVibe{meta: m} })
}

// CatalogHost exposes the CatalogHost view of c.
func (c *catalogFile) CatalogHost() CatalogHost { return c.catalogHost() }

// Exported catalogFile extension accessors for clusterdriver staging and validation paths.
func (c *catalogFile) GetShardStore() *ShardStoreIdentity { return c.getShardStore() }
func (c *catalogFile) GetShardStoreErr() (*ShardStoreIdentity, error) {
	return c.getShardStoreErr()
}
func (c *catalogFile) SetShardStore(v *ShardStoreIdentity) { c.setShardStore(v) }
func (c *catalogFile) HasShardStoreFence() bool            { return c.hasShardStoreFence() }
func (c *catalogFile) GetShardStoreFence() *ShardStoreFence {
	return c.getShardStoreFence()
}
func (c *catalogFile) SetShardStoreFence(v *ShardStoreFence) { c.setShardStoreFence(v) }
func (c *catalogFile) GetReplicatedShardStore() *ReplicatedShardStoreIdentity {
	return c.getReplicatedShardStore()
}
func (c *catalogFile) GetReplicatedShardStoreErr() (*ReplicatedShardStoreIdentity, error) {
	return c.getReplicatedShardStoreErr()
}
func (c *catalogFile) SetReplicatedShardStore(v *ReplicatedShardStoreIdentity) {
	c.setReplicatedShardStore(v)
}
func (c *catalogFile) HasReplicatedApply() bool { return c.hasReplicatedApply() }
func (c *catalogFile) GetReplicatedApply() *replicatedApplyMeta {
	return c.getReplicatedApply()
}
func (c *catalogFile) GetReplicatedApplyErr() (*replicatedApplyMeta, error) {
	return c.getReplicatedApplyErr()
}
func (c *catalogFile) SetReplicatedApply(v *replicatedApplyMeta) { c.setReplicatedApply(v) }
func (c *catalogFile) GetReplicatedChildApply() *replicatedApplyMeta {
	return c.getReplicatedChildApply()
}
func (c *catalogFile) GetReplicatedChildApplyErr() (*replicatedApplyMeta, error) {
	return c.getReplicatedChildApplyErr()
}
func (c *catalogFile) SetReplicatedChildApply(v *replicatedApplyMeta) {
	c.setReplicatedChildApply(v)
}

// databaseHost adapts *database to DriverHost.
type databaseHost struct {
	d *database
}

func (d *database) driverHost() DriverHost {
	return databaseHost{d: d}
}

func (h databaseHost) Lock()                 { h.d.mu.Lock() }
func (h databaseHost) RLock()                { h.d.mu.RLock() }
func (h databaseHost) Unlock()               { h.d.mu.Unlock() }
func (h databaseHost) RUnlock()              { h.d.mu.RUnlock() }
func (h databaseHost) ClusterState() any     { return h.d.clusterStateValue() }
func (h databaseHost) SetClusterState(s any) { h.d.setClusterStateValue(s) }
func (h databaseHost) Catalog() CatalogHost  { return h.d.catalog.catalogHost() }
func (h databaseHost) Path() string          { return h.d.path }
func (h databaseHost) DataDir() string       { return h.d.dataDir }
func (h databaseHost) Closed() bool          { return h.d == nil || h.d.closed }
func (h databaseHost) CheckpointGroup() *durable.CheckpointGroup {
	if h.d == nil {
		return nil
	}
	return h.d.checkpointGroup
}
func (h databaseHost) TxnLog() *durable.TxnLog {
	if h.d == nil {
		return nil
	}
	return h.d.txnLog
}
func (h databaseHost) TxnLimits() durable.TxnLimits {
	if h.d == nil {
		return durable.TxnLimits{}
	}
	return h.d.txnLimits
}
func (h databaseHost) TableCount() int {
	if h.d == nil {
		return 0
	}
	return h.d.tables.len()
}
func (h databaseHost) TableDurable(name string) *durable.Table {
	if h.d == nil {
		return nil
	}
	t := h.d.tables.get(name)
	if t == nil {
		return nil
	}
	return t.collection
}
func (h databaseHost) ClusterRouting() ClusterRouting {
	return h.d.clusterRoutingState().inner
}
func (h databaseHost) SetClusterRouting(routing ClusterRouting) {
	if routing == nil {
		h.d.setClusterRoutingState(nil)
		return
	}
	h.d.setClusterRoutingState(&clusterRouting{inner: routing})
}
func (h databaseHost) ValidateReplicatedCatalog() error {
	return h.d.validateReplicatedCatalog()
}
func (h databaseHost) EnsureDataDir() error {
	return h.d.ensureDataDir()
}
func (h databaseHost) DirectorySync(path string) error {
	return h.d.directorySync(path)
}
func (h databaseHost) PersistCatalogLocked() (bool, error) {
	return h.d.persistCatalogLocked()
}
func (h databaseHost) SettleCatalogLocked() error {
	return h.d.settleCatalogLocked()
}
func (h databaseHost) StoragePathInUseLocked(path string) bool {
	return h.d.storagePathInUseLocked(path)
}
func (h databaseHost) TablePathForMeta(meta *tableMeta) string {
	return h.d.tablePathForMeta(meta)
}
func (h databaseHost) NextTableSchemaRevLocked() uint64 {
	return h.d.nextTableSchemaRevLocked()
}
func (h databaseHost) AdvanceLayoutEpochLocked() {
	h.d.advanceLayoutEpochLocked()
}
func (h databaseHost) CatalogWritePending() bool {
	return h.d != nil && h.d.catalogWritePending
}
func (h databaseHost) SetCatalogWritePending(pending bool) {
	if h.d != nil {
		h.d.catalogWritePending = pending
	}
}
func (h databaseHost) CatalogFencePending() bool {
	return h.d != nil && h.d.catalogFencePending
}
func (h databaseHost) SetCatalogFencePending(pending bool) {
	if h.d != nil {
		h.d.catalogFencePending = pending
	}
}
func (h databaseHost) GetClusterSlot(key string) any {
	return h.d.getClusterSlot(key)
}
func (h databaseHost) SetClusterSlot(key string, val any) {
	h.d.setClusterSlot(key, val)
}
func (h databaseHost) GetSchemaTransition() []byte {
	return h.d.getSchemaTransition()
}
func (h databaseHost) GetSchemaMembership() durable.CheckpointMembershipWitness {
	return h.d.getSchemaMembership()
}
func (h databaseHost) GetSchemaAuthorization() [32]byte {
	return h.d.getSchemaAuthorization()
}
func (h databaseHost) GetSchemaCatalogCAS() [32]byte {
	return h.d.getSchemaCatalogCAS()
}
func (h databaseHost) CachedReplicatedShardStore() *ReplicatedShardStoreIdentity {
	return h.d.cachedReplicatedShardStore()
}
func (h databaseHost) Close() error {
	return h.d.close()
}

type connHost struct {
	c *conn
}

func (c *conn) connHost() ConnHost { return connHost{c: c} }

func (h connHost) ClusterRouterRaw() any        { return h.c.clusterRouterRaw() }
func (h connHost) SetClusterRouter(router any)  { h.c.setClusterRouter(router) }
func (h connHost) PointRaw() []byte             { return h.c.pointRaw }
func (h connHost) SetPointRaw(buf []byte)       { h.c.pointRaw = buf }
func (h connHost) IsDirectWritesFenced() bool   { return h.c.isDirectWritesFenced() }
func (h connHost) SetDirectWritesFenced(v bool) { h.c.setDirectWritesFenced(v) }
func (h connHost) ResetForReadReuse() error     { return h.c.resetForReadReuse() }

type txHost struct {
	t *tx
}

func (t *tx) txHost() TxHost { return txHost{t: t} }

func (h txHost) RefusesWrites() bool { return h.t.refusesWrites() }
func (h txHost) Finish()             { h.t.finish() }

// connectorHost adapts *dbConnector to ConnectorHost.
type connectorHost struct {
	c *dbConnector
}

func (c *dbConnector) connectorHost() ConnectorHost {
	return connectorHost{c: c}
}

func (h connectorHost) Lock()        { h.c.mu.Lock() }
func (h connectorHost) Unlock()      { h.c.mu.Unlock() }
func (h connectorHost) Closed() bool { return h.c == nil || h.c.closed }
func (h connectorHost) SetClosed(v bool) {
	if h.c != nil {
		h.c.closed = v
	}
}
func (h connectorHost) Refs() int { return h.c.refs }
func (h connectorHost) IncrementRefs() {
	if h.c != nil {
		h.c.refs++
	}
}
func (h connectorHost) AddRef()              { h.IncrementRefs() }
func (h connectorHost) Exclusive() bool      { return h.c.isExclusive() }
func (h connectorHost) SetExclusive(v bool)  { h.c.setExclusive(v) }
func (h connectorHost) Driver() DriverHost   { return h.c.db.driverHost() }
func (h connectorHost) ReleaseLocked() error { return h.c.releaseLocked() }
func (h connectorHost) CloseDatabaseLocked() error {
	return h.c.closeDatabaseLocked()
}

// databaseClusterState holds all optional cluster, replication, schema
// transition, distributed-transaction, connector exclusivity, and per-conn
// cluster state behind the single opaque database.clusterState slot. It stays
// nil for standalone databases.
type databaseClusterState struct {
	routing                      *clusterRouting
	servingClaim                 *ShardStoreServingClaim
	replicatedApplyFile          *os.File
	replicatedApplyTable         *durable.Table
	replicatedCaptureFile        *os.File
	replicatedCaptureTable       *durable.Table
	replicatedRelationDirectory  []replicatedAddedRelation
	replicatedRelations          []replicatedOpenRelation
	replicatedApplyClaim         *ReplicatedApply
	replicatedChildStageClaim    *ReplicatedChildStage
	replicatedSnapshotStageClaim *ReplicatedSnapshotStage
	replicatedRestoreStageClaim  *ReplicatedRestoreStage
	schemaTransition             []byte
	schemaMembership             durable.CheckpointMembershipWitness
	schemaCheckpointAuthority    [32]byte
	schemaAuthorization          [32]byte
	schemaCatalogCAS             [32]byte
	schemaSourceRecovery         any
	distributedTxnFile           *os.File
	distributedTxnTable          *durable.Table
	replicatedSeedRecovery       bool
	replicatedSeedPending        bool
	replicatedSnapshotRecovery   bool
	schemaMembershipSelected     bool
	exclusive                    bool

	cacheMu                  sync.RWMutex
	cachedReplicatedStoreRaw []byte
	cachedReplicatedStore    *ReplicatedShardStoreIdentity
	slots                    map[string]any

	connMu sync.RWMutex
	conns  map[*conn]*connClusterState
}

type connClusterState struct {
	pointRead          *replicatedPointExecution
	routing            any
	directWritesFenced bool
}

// cachedReplicatedShardStore returns the decoded replicated shard store
// identity for d.catalog without allocating on warm reads, invalidating
// automatically whenever d.catalog.replicatedShardStoreRaw changes. Callers
// must treat the returned pointer as read-only.
func (d *database) cachedReplicatedShardStore() *ReplicatedShardStoreIdentity {
	if d == nil || !d.catalog.hasReplicatedShardStore() {
		return nil
	}
	raw := d.catalog.replicatedShardStoreRaw
	if cs := d.clusterStatePtr(); cs != nil {
		cs.cacheMu.RLock()
		cached := cs.cachedReplicatedStore
		match := cached != nil && bytes.Equal(cs.cachedReplicatedStoreRaw, raw)
		cs.cacheMu.RUnlock()
		if match {
			return cached
		}
	}
	rs := d.catalog.getReplicatedShardStore()
	if rs == nil {
		return nil
	}
	cs := d.ensureClusterState()
	cs.cacheMu.Lock()
	cs.cachedReplicatedStore = rs
	cs.cachedReplicatedStoreRaw = bytes.Clone(raw)
	cs.cacheMu.Unlock()
	return rs
}

// Unexported database seam accessors backed exclusively by the single opaque
// database.clusterState slot.
func (d *database) clusterStateValue() any {
	if d == nil {
		return nil
	}
	return d.clusterState
}

func (d *database) setClusterStateValue(state any) {
	if d == nil {
		return
	}
	d.clusterState = state
}

func (d *database) clusterStatePtr() *databaseClusterState {
	if d == nil || d.clusterState == nil {
		return nil
	}
	cs, _ := d.clusterState.(*databaseClusterState)
	return cs
}

func (d *database) ensureClusterState() *databaseClusterState {
	if d == nil {
		return nil
	}
	if cs, ok := d.clusterState.(*databaseClusterState); ok && cs != nil {
		return cs
	}
	cs := &databaseClusterState{}
	if routing, ok := d.clusterState.(*clusterRouting); ok {
		cs.routing = routing
	}
	d.clusterState = cs
	return cs
}

func (d *database) clusterRoutingState() *clusterRouting {
	if d == nil || d.clusterState == nil {
		return nil
	}
	if cs, ok := d.clusterState.(*databaseClusterState); ok && cs != nil {
		return cs.routing
	}
	if routing, ok := d.clusterState.(*clusterRouting); ok {
		return routing
	}
	return nil
}

func getDBClusterField[T any](d *database, field func(*databaseClusterState) *T) T {
	if cs := d.clusterStatePtr(); cs != nil {
		return *field(cs)
	}
	var zero T
	return zero
}

func setDBClusterField[T comparable](d *database, field func(*databaseClusterState) *T, v T) {
	if d == nil {
		return
	}
	var zero T
	if v == zero {
		if cs := d.clusterStatePtr(); cs != nil {
			*field(cs) = zero
		}
		return
	}
	*field(d.ensureClusterState()) = v
}

func setDBClusterSlice[T any](d *database, field func(*databaseClusterState) *[]T, v []T) {
	if d == nil {
		return
	}
	if len(v) == 0 {
		if cs := d.clusterStatePtr(); cs != nil {
			*field(cs) = nil
		}
		return
	}
	*field(d.ensureClusterState()) = v
}

func getConnClusterField[T any](c *conn, field func(*connClusterState) *T) T {
	var zero T
	if c == nil || c.db == nil {
		return zero
	}
	cs := c.db.clusterStatePtr()
	if cs == nil {
		return zero
	}
	cs.connMu.RLock()
	if st := cs.conns[c]; st != nil {
		zero = *field(st)
	}
	cs.connMu.RUnlock()
	return zero
}

func setConnClusterField[T comparable](c *conn, field func(*connClusterState) *T, v T) {
	if c == nil || c.db == nil {
		return
	}
	var zero T
	if v == zero {
		cs := c.db.clusterStatePtr()
		if cs == nil {
			return
		}
		cs.connMu.Lock()
		if st := cs.conns[c]; st != nil {
			*field(st) = zero
		}
		cs.connMu.Unlock()
		return
	}
	cs := c.db.ensureClusterState()
	cs.connMu.Lock()
	if cs.conns == nil {
		cs.conns = make(map[*conn]*connClusterState)
	}
	st := cs.conns[c]
	if st == nil {
		st = &connClusterState{}
		cs.conns[c] = st
	}
	*field(st) = v
	cs.connMu.Unlock()
}

func (d *database) setClusterRoutingState(routing *clusterRouting) {
	setDBClusterField(d, func(cs *databaseClusterState) **clusterRouting { return &cs.routing }, routing)
}

func (d *database) getClusterSlot(key string) any {
	cs := d.clusterStatePtr()
	if cs == nil {
		return nil
	}
	cs.cacheMu.RLock()
	v := cs.slots[key]
	cs.cacheMu.RUnlock()
	return v
}

func (d *database) setClusterSlot(key string, val any) {
	if d == nil {
		return
	}
	if val == nil {
		cs := d.clusterStatePtr()
		if cs == nil {
			return
		}
		cs.cacheMu.Lock()
		delete(cs.slots, key)
		cs.cacheMu.Unlock()
		return
	}
	cs := d.ensureClusterState()
	cs.cacheMu.Lock()
	if cs.slots == nil {
		cs.slots = make(map[string]any)
	}
	cs.slots[key] = val
	cs.cacheMu.Unlock()
}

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

func (d *database) getServingClaim() *ShardStoreServingClaim {
	return getDBClusterField(d, func(cs *databaseClusterState) **ShardStoreServingClaim { return &cs.servingClaim })
}
func (d *database) setServingClaim(claim *ShardStoreServingClaim) {
	setDBClusterField(d, func(cs *databaseClusterState) **ShardStoreServingClaim { return &cs.servingClaim }, claim)
}

func (d *database) getReplicatedApplyFile() *os.File {
	return getDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.replicatedApplyFile })
}
func (d *database) setReplicatedApplyFile(f *os.File) {
	setDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.replicatedApplyFile }, f)
}

func (d *database) getReplicatedApplyTable() *durable.Table {
	return getDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.replicatedApplyTable })
}
func (d *database) setReplicatedApplyTable(t *durable.Table) {
	setDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.replicatedApplyTable }, t)
}

func (d *database) getReplicatedCaptureFile() *os.File {
	return getDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.replicatedCaptureFile })
}
func (d *database) setReplicatedCaptureFile(f *os.File) {
	setDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.replicatedCaptureFile }, f)
}

func (d *database) getReplicatedCaptureTable() *durable.Table {
	return getDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.replicatedCaptureTable })
}
func (d *database) setReplicatedCaptureTable(t *durable.Table) {
	setDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.replicatedCaptureTable }, t)
}

func (d *database) getReplicatedRelationDirectory() []replicatedAddedRelation {
	return getDBClusterField(d, func(cs *databaseClusterState) *[]replicatedAddedRelation { return &cs.replicatedRelationDirectory })
}
func (d *database) setReplicatedRelationDirectory(dir []replicatedAddedRelation) {
	setDBClusterSlice(d, func(cs *databaseClusterState) *[]replicatedAddedRelation { return &cs.replicatedRelationDirectory }, dir)
}

func (d *database) getReplicatedRelations() []replicatedOpenRelation {
	return getDBClusterField(d, func(cs *databaseClusterState) *[]replicatedOpenRelation { return &cs.replicatedRelations })
}
func (d *database) setReplicatedRelations(rels []replicatedOpenRelation) {
	setDBClusterSlice(d, func(cs *databaseClusterState) *[]replicatedOpenRelation { return &cs.replicatedRelations }, rels)
}

func (d *database) appendReplicatedRelation(rel replicatedOpenRelation) {
	if d == nil {
		return
	}
	cs := d.ensureClusterState()
	cs.replicatedRelations = append(cs.replicatedRelations, rel)
}

func (d *database) getReplicatedApplyClaim() *ReplicatedApply {
	return getDBClusterField(d, func(cs *databaseClusterState) **ReplicatedApply { return &cs.replicatedApplyClaim })
}
func (d *database) setReplicatedApplyClaim(claim *ReplicatedApply) {
	setDBClusterField(d, func(cs *databaseClusterState) **ReplicatedApply { return &cs.replicatedApplyClaim }, claim)
}

func (d *database) getReplicatedChildStageClaim() *ReplicatedChildStage {
	return getDBClusterField(d, func(cs *databaseClusterState) **ReplicatedChildStage { return &cs.replicatedChildStageClaim })
}
func (d *database) setReplicatedChildStageClaim(claim *ReplicatedChildStage) {
	setDBClusterField(d, func(cs *databaseClusterState) **ReplicatedChildStage { return &cs.replicatedChildStageClaim }, claim)
}

func (d *database) getReplicatedSnapshotStageClaim() *ReplicatedSnapshotStage {
	return getDBClusterField(d, func(cs *databaseClusterState) **ReplicatedSnapshotStage { return &cs.replicatedSnapshotStageClaim })
}
func (d *database) setReplicatedSnapshotStageClaim(claim *ReplicatedSnapshotStage) {
	setDBClusterField(d, func(cs *databaseClusterState) **ReplicatedSnapshotStage { return &cs.replicatedSnapshotStageClaim }, claim)
}

func (d *database) getReplicatedRestoreStageClaim() *ReplicatedRestoreStage {
	return getDBClusterField(d, func(cs *databaseClusterState) **ReplicatedRestoreStage { return &cs.replicatedRestoreStageClaim })
}
func (d *database) setReplicatedRestoreStageClaim(claim *ReplicatedRestoreStage) {
	setDBClusterField(d, func(cs *databaseClusterState) **ReplicatedRestoreStage { return &cs.replicatedRestoreStageClaim }, claim)
}

func (d *database) isReplicatedSeedRecovery() bool {
	return getDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSeedRecovery })
}
func (d *database) setReplicatedSeedRecovery(v bool) {
	setDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSeedRecovery }, v)
}

func (d *database) isReplicatedSeedPending() bool {
	return getDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSeedPending })
}
func (d *database) setReplicatedSeedPending(v bool) {
	setDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSeedPending }, v)
}

func (d *database) isReplicatedSnapshotRecovery() bool {
	return getDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSnapshotRecovery })
}
func (d *database) setReplicatedSnapshotRecovery(v bool) {
	setDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.replicatedSnapshotRecovery }, v)
}

func (d *database) getSchemaTransition() []byte {
	return getDBClusterField(d, func(cs *databaseClusterState) *[]byte { return &cs.schemaTransition })
}
func (d *database) setSchemaTransition(v []byte) {
	setDBClusterSlice(d, func(cs *databaseClusterState) *[]byte { return &cs.schemaTransition }, v)
}

func (d *database) getSchemaMembership() durable.CheckpointMembershipWitness {
	return getDBClusterField(d, func(cs *databaseClusterState) *durable.CheckpointMembershipWitness { return &cs.schemaMembership })
}
func (d *database) setSchemaMembership(v durable.CheckpointMembershipWitness) {
	setDBClusterField(d, func(cs *databaseClusterState) *durable.CheckpointMembershipWitness { return &cs.schemaMembership }, v)
}

func (d *database) isSchemaMembershipSelected() bool {
	return getDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.schemaMembershipSelected })
}
func (d *database) setSchemaMembershipSelected(v bool) {
	setDBClusterField(d, func(cs *databaseClusterState) *bool { return &cs.schemaMembershipSelected }, v)
}

func (d *database) getSchemaCheckpointAuthority() [32]byte {
	return getDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaCheckpointAuthority })
}
func (d *database) setSchemaCheckpointAuthority(v [32]byte) {
	setDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaCheckpointAuthority }, v)
}

func (d *database) getSchemaAuthorization() [32]byte {
	return getDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaAuthorization })
}
func (d *database) setSchemaAuthorization(v [32]byte) {
	setDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaAuthorization }, v)
}

func (d *database) getSchemaCatalogCAS() [32]byte {
	return getDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaCatalogCAS })
}
func (d *database) setSchemaCatalogCAS(v [32]byte) {
	setDBClusterField(d, func(cs *databaseClusterState) *[32]byte { return &cs.schemaCatalogCAS }, v)
}

func (d *database) getSchemaSourceRecovery() any {
	return getDBClusterField(d, func(cs *databaseClusterState) *any { return &cs.schemaSourceRecovery })
}
func (d *database) setSchemaSourceRecovery(v any) {
	setDBClusterField(d, func(cs *databaseClusterState) *any { return &cs.schemaSourceRecovery }, v)
}

func (d *database) getDistributedTxnFile() *os.File {
	return getDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.distributedTxnFile })
}
func (d *database) setDistributedTxnFile(f *os.File) {
	setDBClusterField(d, func(cs *databaseClusterState) **os.File { return &cs.distributedTxnFile }, f)
}

func (d *database) getDistributedTxnTable() *durable.Table {
	return getDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.distributedTxnTable })
}
func (d *database) setDistributedTxnTable(t *durable.Table) {
	setDBClusterField(d, func(cs *databaseClusterState) **durable.Table { return &cs.distributedTxnTable }, t)
}

// Unexported dbConnector and conn seam accessors backed by database.clusterState.
func (c *dbConnector) isExclusive() bool {
	if c == nil {
		return false
	}
	return getDBClusterField(c.db, func(cs *databaseClusterState) *bool { return &cs.exclusive })
}
func (c *dbConnector) setExclusive(v bool) {
	if c == nil {
		return
	}
	setDBClusterField(c.db, func(cs *databaseClusterState) *bool { return &cs.exclusive }, v)
}

func (c *conn) isDirectWritesFenced() bool {
	return getConnClusterField(c, func(st *connClusterState) *bool { return &st.directWritesFenced })
}
func (c *conn) setDirectWritesFenced(v bool) {
	setConnClusterField(c, func(st *connClusterState) *bool { return &st.directWritesFenced }, v)
}

func (c *conn) pointExecution() *replicatedPointExecution {
	return getConnClusterField(c, func(st *connClusterState) **replicatedPointExecution { return &st.pointRead })
}
func (c *conn) setPointExecution(exec *replicatedPointExecution) {
	setConnClusterField(c, func(st *connClusterState) **replicatedPointExecution { return &st.pointRead }, exec)
}

func (c *conn) clusterRouterRaw() any {
	return getConnClusterField(c, func(st *connClusterState) *any { return &st.routing })
}
func (c *conn) setClusterRouter(router any) {
	setConnClusterField(c, func(st *connClusterState) *any { return &st.routing }, router)
}

func (c *conn) resetClusterStateForReadReuse() {
	if c == nil || c.db == nil {
		return
	}
	cs := c.db.clusterStatePtr()
	if cs == nil {
		return
	}
	cs.connMu.Lock()
	if st := cs.conns[c]; st != nil {
		st.pointRead = nil
		st.routing = nil
	}
	cs.connMu.Unlock()
}

func (c *conn) releaseClusterState() {
	if c == nil || c.db == nil {
		return
	}
	cs := c.db.clusterStatePtr()
	if cs == nil {
		return
	}
	cs.connMu.Lock()
	delete(cs.conns, c)
	cs.connMu.Unlock()
}

type (
	placementBinding     = PlacementBinding
	insertPreflightState = InsertPreflight
)

type clusterRouting struct {
	inner ClusterRouting
}

func (r *clusterRouting) Binding(table string) *placementBinding {
	if r == nil || r.inner == nil {
		return nil
	}
	return r.inner.Binding(table)
}

func (r *clusterRouting) ValidatePlacementLocality(table string, primaryKeys []string) error {
	if r == nil || r.inner == nil {
		return nil
	}
	return r.inner.ValidatePlacementLocality(table, primaryKeys)
}

func (r *clusterRouting) ValidateUniqueIndexLocality(table, index string, paths []string) error {
	if r == nil || r.inner == nil {
		return nil
	}
	return r.inner.ValidateUniqueIndexLocality(table, index, paths)
}

func (c *conn) clusterBinding(table string) *placementBinding {
	if c == nil || c.db == nil {
		return nil
	}
	return c.db.clusterRoutingState().Binding(table)
}

func (c *conn) routeInsertSeedsWithBinding(binding *placementBinding, seeds []seedDocument) error {
	if binding == nil || binding.raw == nil {
		return nil
	}
	rs := currentRoutingSeam()
	if rs == nil {
		return nil
	}
	s := &c.routePreflight
	s.Text = c.pointRaw[:0]
	var err error
	for i := range seeds {
		if err = rs.AddPreflight(binding.raw, s, seeds[i].document, i); err != nil {
			break
		}
	}
	c.pointRaw = s.Text[:0]
	return err
}

func (c *conn) routeInsertStagedWithBinding(binding *placementBinding, staged []stagedTxMutation) error {
	if binding == nil || binding.raw == nil {
		return nil
	}
	rs := currentRoutingSeam()
	if rs == nil {
		return nil
	}
	s := &c.routePreflight
	s.Text = c.pointRaw[:0]
	var err error
	for i := range staged {
		if err = rs.AddPreflight(binding.raw, s, staged[i].document, i); err != nil {
			break
		}
	}
	c.pointRaw = s.Text[:0]
	return err
}

func (c *conn) checkUpsertShardKeyImmutable(table string, current, replacement []byte) error {
	binding := c.clusterBinding(table)
	if binding == nil || binding.raw == nil {
		return nil
	}
	rs := currentRoutingSeam()
	if rs == nil {
		return nil
	}
	return rs.CheckUpsertShardKeyImmutable(c.connHost(), binding.raw, current, replacement)
}

func (c *conn) routeUpdate(statement *query.DMLStatement, args []any, document []byte) error {
	text, err := c.routeUpdateInto(statement, args, document, c.pointRaw[:0])
	c.pointRaw = text[:0]
	return err
}

func (c *conn) routeUpdateInto(statement *query.DMLStatement, args []any, document, text []byte) ([]byte, error) {
	binding := c.clusterBinding(statement.Table())
	if binding == nil || binding.raw == nil {
		return text, nil
	}
	rs := currentRoutingSeam()
	if rs == nil {
		return text, nil
	}
	return rs.RouteUpdateInto(c.connHost(), binding.raw, statement, args, document, text)
}

func (c *conn) routeDelete(statement *query.DMLStatement, args []any) error {
	binding := c.clusterBinding(statement.Table())
	if binding == nil || binding.raw == nil {
		return nil
	}
	rs := currentRoutingSeam()
	if rs == nil {
		return nil
	}
	return rs.RouteDelete(c.connHost(), binding.raw, statement, args)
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
