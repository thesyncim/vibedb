package driver

import (
	"bytes"
	"encoding/json"
	"os"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// Cluster extension keys stored as opaque json.RawMessage slots on catalogFile.
const (
	clusterExtShardStore           = "shard_store"
	clusterExtShardStoreFence      = "shard_store_fence"
	clusterExtReplicatedShardStore = "replicated_shard_store"
	clusterExtReplicatedApply      = "replicated_apply"
	clusterExtReplicatedChildApply = "replicated_child_apply"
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
	EnsureObjectMaps()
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
	PersistCatalogLocked() (bool, error)
	NextTableSchemaRevLocked() uint64
	AdvanceLayoutEpochLocked()
}

// ConnectorHost exposes the narrow dbConnector ownership and exclusivity
// boundary required by replicated apply and staging workflows.
type ConnectorHost interface {
	Lock()
	Unlock()
	Closed() bool
	Refs() int
	Exclusive() bool
	SetExclusive(exclusive bool)
	Driver() DriverHost
	ReleaseLocked() error
	CloseDatabaseLocked() error
}

// ClusterSeam connects standalone sql/driver to an optional cluster and
// replication implementation (repldriver in PR 3). It contains zero mutable
// exported fields.
type ClusterSeam interface {
	Enabled() bool
	Codec() ClusterCodec
	ValidateDatabase(host DriverHost) error
	HasReplicatedBinding(catalog CatalogHost) bool
	HasActiveApply(host DriverHost) bool
	HasActiveChildStage(host DriverHost) bool
}

// activeClusterSeam is intentionally unexported so the package exposes zero
// mutable exported fields or variables.
var activeClusterSeam atomic.Pointer[ClusterSeam]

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

func currentClusterCodec() ClusterCodec {
	seam := currentClusterSeam()
	if seam == nil {
		return nil
	}
	return seam.Codec()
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

func (h catalogHost) EnsureObjectMaps() {
	if h.c == nil {
		return
	}
	h.c.ensureObjectMaps()
}

func (c *catalogFile) clusterExtensionRaw(key string) json.RawMessage {
	if c == nil {
		return nil
	}
	switch key {
	case clusterExtShardStore:
		return c.shardStoreRaw
	case clusterExtShardStoreFence:
		return c.shardStoreFenceRaw
	case clusterExtReplicatedShardStore:
		return c.replicatedShardStoreRaw
	case clusterExtReplicatedApply:
		return c.replicatedApplyRaw
	case clusterExtReplicatedChildApply:
		return c.replicatedChildApplyRaw
	default:
		return nil
	}
}

func (c *catalogFile) setClusterExtensionRaw(key string, raw json.RawMessage) {
	if c == nil {
		return
	}
	switch key {
	case clusterExtShardStore:
		c.shardStoreRaw = raw
	case clusterExtShardStoreFence:
		c.shardStoreFenceRaw = raw
	case clusterExtReplicatedShardStore:
		c.replicatedShardStoreRaw = raw
	case clusterExtReplicatedApply:
		c.replicatedApplyRaw = raw
	case clusterExtReplicatedChildApply:
		c.replicatedChildApplyRaw = raw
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

// Unexported catalogFile seam accessors backed exclusively by the five opaque
// json.RawMessage extension slots on catalogFile.
func (c *catalogFile) getShardStoreErr() (*ShardStoreIdentity, error) {
	if c == nil || len(c.shardStoreRaw) == 0 {
		return nil, nil
	}
	var decoded shardStoreIdentityVibe
	if err := vibejson.Unmarshal(c.shardStoreRaw, &decoded); err != nil {
		return nil, err
	}
	v := ShardStoreIdentity(decoded)
	return &v, nil
}

func (c *catalogFile) getShardStore() *ShardStoreIdentity {
	v, err := c.getShardStoreErr()
	if err != nil {
		return nil
	}
	return v
}

func (c *catalogFile) setShardStore(v *ShardStoreIdentity) {
	if c == nil {
		return
	}
	if v == nil {
		c.shardStoreRaw = nil
		return
	}
	encoded := shardStoreIdentityVibe(*v)
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		c.shardStoreRaw = malformedClusterExtSentinel
		return
	}
	c.shardStoreRaw = raw
}

func (c *catalogFile) getShardStoreFenceErr() (*ShardStoreFence, error) {
	if c == nil || len(c.shardStoreFenceRaw) == 0 {
		return nil, nil
	}
	var decoded shardStoreFenceVibe
	if err := vibejson.Unmarshal(c.shardStoreFenceRaw, &decoded); err != nil {
		return nil, err
	}
	v := ShardStoreFence(decoded)
	return &v, nil
}

func (c *catalogFile) getShardStoreFence() *ShardStoreFence {
	v, err := c.getShardStoreFenceErr()
	if err != nil {
		return nil
	}
	return v
}

func (c *catalogFile) setShardStoreFence(v *ShardStoreFence) {
	if c == nil {
		return
	}
	if v == nil {
		c.shardStoreFenceRaw = nil
		return
	}
	encoded := shardStoreFenceVibe(*v)
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		c.shardStoreFenceRaw = malformedClusterExtSentinel
		return
	}
	c.shardStoreFenceRaw = raw
}

func (c *catalogFile) getReplicatedShardStoreErr() (*ReplicatedShardStoreIdentity, error) {
	if c == nil || len(c.replicatedShardStoreRaw) == 0 {
		return nil, nil
	}
	var decoded replicatedStoreIdentityVibe
	if err := vibejson.Unmarshal(c.replicatedShardStoreRaw, &decoded); err != nil {
		return nil, err
	}
	v := decoded.identity
	return &v, nil
}

func (c *catalogFile) getReplicatedShardStore() *ReplicatedShardStoreIdentity {
	v, err := c.getReplicatedShardStoreErr()
	if err != nil {
		return nil
	}
	return v
}

func (c *catalogFile) setReplicatedShardStore(v *ReplicatedShardStoreIdentity) {
	if c == nil {
		return
	}
	if v == nil {
		c.replicatedShardStoreRaw = nil
		return
	}
	if int(v.RelationCount) != len(v.Relations) {
		c.replicatedShardStoreRaw = malformedClusterExtSentinel
		return
	}
	encoded := replicatedStoreIdentityVibe{identity: *v}
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		c.replicatedShardStoreRaw = malformedClusterExtSentinel
		return
	}
	c.replicatedShardStoreRaw = raw
}

func (c *catalogFile) getReplicatedApplyErr() (*replicatedApplyMeta, error) {
	if c == nil || len(c.replicatedApplyRaw) == 0 {
		return nil, nil
	}
	var decoded replicatedApplyMetaVibe
	if err := vibejson.Unmarshal(c.replicatedApplyRaw, &decoded); err != nil {
		return nil, err
	}
	v := decoded.meta
	return &v, nil
}

func (c *catalogFile) getReplicatedApply() *replicatedApplyMeta {
	v, err := c.getReplicatedApplyErr()
	if err != nil {
		return nil
	}
	return v
}

func (c *catalogFile) setReplicatedApply(v *replicatedApplyMeta) {
	if c == nil {
		return
	}
	if v == nil {
		c.replicatedApplyRaw = nil
		return
	}
	encoded := replicatedApplyMetaVibe{meta: *v}
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		c.replicatedApplyRaw = malformedClusterExtSentinel
		return
	}
	c.replicatedApplyRaw = raw
}

func (c *catalogFile) getReplicatedChildApplyErr() (*replicatedApplyMeta, error) {
	if c == nil || len(c.replicatedChildApplyRaw) == 0 {
		return nil, nil
	}
	var decoded replicatedApplyMetaVibe
	if err := vibejson.Unmarshal(c.replicatedChildApplyRaw, &decoded); err != nil {
		return nil, err
	}
	v := decoded.meta
	return &v, nil
}

func (c *catalogFile) getReplicatedChildApply() *replicatedApplyMeta {
	v, err := c.getReplicatedChildApplyErr()
	if err != nil {
		return nil
	}
	return v
}

func (c *catalogFile) setReplicatedChildApply(v *replicatedApplyMeta) {
	if c == nil {
		return
	}
	if v == nil {
		c.replicatedChildApplyRaw = nil
		return
	}
	encoded := replicatedApplyMetaVibe{meta: *v}
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		c.replicatedChildApplyRaw = malformedClusterExtSentinel
		return
	}
	c.replicatedChildApplyRaw = raw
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
func (h databaseHost) ValidateReplicatedCatalog() error {
	return h.d.validateReplicatedCatalog()
}
func (h databaseHost) PersistCatalogLocked() (bool, error) {
	return h.d.persistCatalogLocked()
}
func (h databaseHost) NextTableSchemaRevLocked() uint64 {
	return h.d.nextTableSchemaRevLocked()
}
func (h databaseHost) AdvanceLayoutEpochLocked() {
	h.d.advanceLayoutEpochLocked()
}

// connectorHost adapts *dbConnector to ConnectorHost.
type connectorHost struct {
	c *dbConnector
}

func (c *dbConnector) connectorHost() ConnectorHost {
	return connectorHost{c: c}
}

func (h connectorHost) Lock()                { h.c.mu.Lock() }
func (h connectorHost) Unlock()              { h.c.mu.Unlock() }
func (h connectorHost) Closed() bool         { return h.c == nil || h.c.closed }
func (h connectorHost) Refs() int            { return h.c.refs }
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
	schemaSourceRecovery         *driverSourceRecovery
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

	connMu sync.RWMutex
	conns  map[*conn]*connClusterState
}

type connClusterState struct {
	pointRead          *replicatedPointExecution
	routing            *distribution.Router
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

func (d *database) setClusterRoutingState(routing *clusterRouting) {
	if d == nil {
		return
	}
	if routing == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.routing = nil
		}
		return
	}
	d.ensureClusterState().routing = routing
}

func (d *database) getServingClaim() *ShardStoreServingClaim {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.servingClaim
	}
	return nil
}

func (d *database) setServingClaim(claim *ShardStoreServingClaim) {
	if d == nil {
		return
	}
	if claim == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.servingClaim = nil
		}
		return
	}
	d.ensureClusterState().servingClaim = claim
}

func (d *database) getReplicatedApplyFile() *os.File {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedApplyFile
	}
	return nil
}

func (d *database) setReplicatedApplyFile(f *os.File) {
	if d == nil {
		return
	}
	if f == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedApplyFile = nil
		}
		return
	}
	d.ensureClusterState().replicatedApplyFile = f
}

func (d *database) getReplicatedApplyTable() *durable.Table {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedApplyTable
	}
	return nil
}

func (d *database) setReplicatedApplyTable(t *durable.Table) {
	if d == nil {
		return
	}
	if t == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedApplyTable = nil
		}
		return
	}
	d.ensureClusterState().replicatedApplyTable = t
}

func (d *database) getReplicatedCaptureFile() *os.File {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedCaptureFile
	}
	return nil
}

func (d *database) setReplicatedCaptureFile(f *os.File) {
	if d == nil {
		return
	}
	if f == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedCaptureFile = nil
		}
		return
	}
	d.ensureClusterState().replicatedCaptureFile = f
}

func (d *database) getReplicatedCaptureTable() *durable.Table {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedCaptureTable
	}
	return nil
}

func (d *database) setReplicatedCaptureTable(t *durable.Table) {
	if d == nil {
		return
	}
	if t == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedCaptureTable = nil
		}
		return
	}
	d.ensureClusterState().replicatedCaptureTable = t
}

func (d *database) getReplicatedRelationDirectory() []replicatedAddedRelation {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedRelationDirectory
	}
	return nil
}

func (d *database) setReplicatedRelationDirectory(dir []replicatedAddedRelation) {
	if d == nil {
		return
	}
	if len(dir) == 0 {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedRelationDirectory = nil
		}
		return
	}
	d.ensureClusterState().replicatedRelationDirectory = dir
}

func (d *database) getReplicatedRelations() []replicatedOpenRelation {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedRelations
	}
	return nil
}

func (d *database) setReplicatedRelations(rels []replicatedOpenRelation) {
	if d == nil {
		return
	}
	if len(rels) == 0 {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedRelations = nil
		}
		return
	}
	d.ensureClusterState().replicatedRelations = rels
}

func (d *database) appendReplicatedRelation(rel replicatedOpenRelation) {
	if d == nil {
		return
	}
	cs := d.ensureClusterState()
	cs.replicatedRelations = append(cs.replicatedRelations, rel)
}

func (d *database) getReplicatedApplyClaim() *ReplicatedApply {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedApplyClaim
	}
	return nil
}

func (d *database) setReplicatedApplyClaim(claim *ReplicatedApply) {
	if d == nil {
		return
	}
	if claim == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedApplyClaim = nil
		}
		return
	}
	d.ensureClusterState().replicatedApplyClaim = claim
}

func (d *database) getReplicatedChildStageClaim() *ReplicatedChildStage {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedChildStageClaim
	}
	return nil
}

func (d *database) setReplicatedChildStageClaim(claim *ReplicatedChildStage) {
	if d == nil {
		return
	}
	if claim == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedChildStageClaim = nil
		}
		return
	}
	d.ensureClusterState().replicatedChildStageClaim = claim
}

func (d *database) getReplicatedSnapshotStageClaim() *ReplicatedSnapshotStage {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedSnapshotStageClaim
	}
	return nil
}

func (d *database) setReplicatedSnapshotStageClaim(claim *ReplicatedSnapshotStage) {
	if d == nil {
		return
	}
	if claim == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedSnapshotStageClaim = nil
		}
		return
	}
	d.ensureClusterState().replicatedSnapshotStageClaim = claim
}

func (d *database) getReplicatedRestoreStageClaim() *ReplicatedRestoreStage {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedRestoreStageClaim
	}
	return nil
}

func (d *database) setReplicatedRestoreStageClaim(claim *ReplicatedRestoreStage) {
	if d == nil {
		return
	}
	if claim == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedRestoreStageClaim = nil
		}
		return
	}
	d.ensureClusterState().replicatedRestoreStageClaim = claim
}

func (d *database) isReplicatedSeedRecovery() bool {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedSeedRecovery
	}
	return false
}

func (d *database) setReplicatedSeedRecovery(v bool) {
	if d == nil {
		return
	}
	if !v {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedSeedRecovery = false
		}
		return
	}
	d.ensureClusterState().replicatedSeedRecovery = true
}

func (d *database) isReplicatedSeedPending() bool {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedSeedPending
	}
	return false
}

func (d *database) setReplicatedSeedPending(v bool) {
	if d == nil {
		return
	}
	if !v {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedSeedPending = false
		}
		return
	}
	d.ensureClusterState().replicatedSeedPending = true
}

func (d *database) isReplicatedSnapshotRecovery() bool {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.replicatedSnapshotRecovery
	}
	return false
}

func (d *database) setReplicatedSnapshotRecovery(v bool) {
	if d == nil {
		return
	}
	if !v {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.replicatedSnapshotRecovery = false
		}
		return
	}
	d.ensureClusterState().replicatedSnapshotRecovery = true
}

func (d *database) getSchemaTransition() []byte {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.schemaTransition
	}
	return nil
}

func (d *database) setSchemaTransition(v []byte) {
	if d == nil {
		return
	}
	if len(v) == 0 {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.schemaTransition = nil
		}
		return
	}
	d.ensureClusterState().schemaTransition = v
}

func (d *database) getSchemaMembership() durable.CheckpointMembershipWitness {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.schemaMembership
	}
	return durable.CheckpointMembershipWitness{}
}

func (d *database) setSchemaMembership(v durable.CheckpointMembershipWitness) {
	if d == nil {
		return
	}
	if v == (durable.CheckpointMembershipWitness{}) {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.schemaMembership = durable.CheckpointMembershipWitness{}
		}
		return
	}
	d.ensureClusterState().schemaMembership = v
}

func (d *database) isSchemaMembershipSelected() bool {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.schemaMembershipSelected
	}
	return false
}

func (d *database) setSchemaMembershipSelected(v bool) {
	if d == nil {
		return
	}
	if !v {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.schemaMembershipSelected = false
		}
		return
	}
	d.ensureClusterState().schemaMembershipSelected = true
}

func (d *database) getSchemaCheckpointAuthority() [32]byte {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.schemaCheckpointAuthority
	}
	return [32]byte{}
}

func (d *database) setSchemaCheckpointAuthority(v [32]byte) {
	if d == nil {
		return
	}
	if v == ([32]byte{}) {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.schemaCheckpointAuthority = [32]byte{}
		}
		return
	}
	d.ensureClusterState().schemaCheckpointAuthority = v
}

func (d *database) getSchemaAuthorization() [32]byte {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.schemaAuthorization
	}
	return [32]byte{}
}

func (d *database) setSchemaAuthorization(v [32]byte) {
	if d == nil {
		return
	}
	if v == ([32]byte{}) {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.schemaAuthorization = [32]byte{}
		}
		return
	}
	d.ensureClusterState().schemaAuthorization = v
}

func (d *database) getSchemaCatalogCAS() [32]byte {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.schemaCatalogCAS
	}
	return [32]byte{}
}

func (d *database) setSchemaCatalogCAS(v [32]byte) {
	if d == nil {
		return
	}
	if v == ([32]byte{}) {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.schemaCatalogCAS = [32]byte{}
		}
		return
	}
	d.ensureClusterState().schemaCatalogCAS = v
}

func (d *database) getSchemaSourceRecovery() *driverSourceRecovery {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.schemaSourceRecovery
	}
	return nil
}

func (d *database) setSchemaSourceRecovery(v *driverSourceRecovery) {
	if d == nil {
		return
	}
	if v == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.schemaSourceRecovery = nil
		}
		return
	}
	d.ensureClusterState().schemaSourceRecovery = v
}

func (d *database) getDistributedTxnFile() *os.File {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.distributedTxnFile
	}
	return nil
}

func (d *database) setDistributedTxnFile(f *os.File) {
	if d == nil {
		return
	}
	if f == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.distributedTxnFile = nil
		}
		return
	}
	d.ensureClusterState().distributedTxnFile = f
}

func (d *database) getDistributedTxnTable() *durable.Table {
	if cs := d.clusterStatePtr(); cs != nil {
		return cs.distributedTxnTable
	}
	return nil
}

func (d *database) setDistributedTxnTable(t *durable.Table) {
	if d == nil {
		return
	}
	if t == nil {
		if cs := d.clusterStatePtr(); cs != nil {
			cs.distributedTxnTable = nil
		}
		return
	}
	d.ensureClusterState().distributedTxnTable = t
}

// Unexported dbConnector and conn seam accessors backed by database.clusterState.
func (c *dbConnector) isExclusive() bool {
	if c == nil || c.db == nil {
		return false
	}
	if cs := c.db.clusterStatePtr(); cs != nil {
		return cs.exclusive
	}
	return false
}

func (c *dbConnector) setExclusive(v bool) {
	if c == nil || c.db == nil {
		return
	}
	if !v {
		if cs := c.db.clusterStatePtr(); cs != nil {
			cs.exclusive = false
		}
		return
	}
	c.db.ensureClusterState().exclusive = true
}

func (cs *databaseClusterState) connState(c *conn) *connClusterState {
	cs.connMu.RLock()
	st := cs.conns[c]
	cs.connMu.RUnlock()
	return st
}

func (cs *databaseClusterState) ensureConnState(c *conn) *connClusterState {
	cs.connMu.Lock()
	if cs.conns == nil {
		cs.conns = make(map[*conn]*connClusterState)
	}
	st := cs.conns[c]
	if st == nil {
		st = &connClusterState{}
		cs.conns[c] = st
	}
	cs.connMu.Unlock()
	return st
}

func (c *conn) isDirectWritesFenced() bool {
	if c == nil || c.db == nil {
		return false
	}
	cs := c.db.clusterStatePtr()
	if cs == nil {
		return false
	}
	cs.connMu.RLock()
	st := cs.conns[c]
	fenced := st != nil && st.directWritesFenced
	cs.connMu.RUnlock()
	return fenced
}

func (c *conn) setDirectWritesFenced(v bool) {
	if c == nil || c.db == nil {
		return
	}
	if !v {
		cs := c.db.clusterStatePtr()
		if cs == nil {
			return
		}
		cs.connMu.Lock()
		if st := cs.conns[c]; st != nil {
			st.directWritesFenced = false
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
	st.directWritesFenced = true
	cs.connMu.Unlock()
}

func (c *conn) pointExecution() *replicatedPointExecution {
	if c == nil || c.db == nil {
		return nil
	}
	cs := c.db.clusterStatePtr()
	if cs == nil {
		return nil
	}
	cs.connMu.RLock()
	st := cs.conns[c]
	var exec *replicatedPointExecution
	if st != nil {
		exec = st.pointRead
	}
	cs.connMu.RUnlock()
	return exec
}

func (c *conn) setPointExecution(exec *replicatedPointExecution) {
	if c == nil || c.db == nil {
		return
	}
	if exec == nil {
		cs := c.db.clusterStatePtr()
		if cs == nil {
			return
		}
		cs.connMu.Lock()
		if st := cs.conns[c]; st != nil {
			st.pointRead = nil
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
	st.pointRead = exec
	cs.connMu.Unlock()
}

func (c *conn) clusterRouterRaw() *distribution.Router {
	if c == nil || c.db == nil {
		return nil
	}
	cs := c.db.clusterStatePtr()
	if cs == nil {
		return nil
	}
	cs.connMu.RLock()
	st := cs.conns[c]
	var router *distribution.Router
	if st != nil {
		router = st.routing
	}
	cs.connMu.RUnlock()
	return router
}

func (c *conn) setClusterRouter(router *distribution.Router) {
	if c == nil || c.db == nil {
		return
	}
	if router == nil {
		cs := c.db.clusterStatePtr()
		if cs == nil {
			return
		}
		cs.connMu.Lock()
		if st := cs.conns[c]; st != nil {
			st.routing = nil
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
	st.routing = router
	cs.connMu.Unlock()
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

// Compile-time interface assertions.
var (
	_ CatalogHost   = catalogHost{}
	_ DriverHost    = databaseHost{}
	_ ConnectorHost = connectorHost{}
)
