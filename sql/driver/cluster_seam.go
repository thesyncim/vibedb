package driver

import (
	"encoding/json"
	"os"
	"sync/atomic"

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
	return h.c != nil && (h.c.ShardStore != nil || len(h.c.shardStoreRaw) != 0)
}

func (h catalogHost) HasShardStoreFence() bool {
	return h.c != nil && (h.c.ShardStoreFence != nil || len(h.c.shardStoreFenceRaw) != 0)
}

func (h catalogHost) HasReplicatedShardStore() bool {
	return h.c != nil && (h.c.ReplicatedShardStore != nil || len(h.c.replicatedShardStoreRaw) != 0)
}

func (h catalogHost) HasReplicatedApply() bool {
	return h.c != nil && (h.c.ReplicatedApply != nil || len(h.c.replicatedApplyRaw) != 0)
}

func (h catalogHost) HasReplicatedChildApply() bool {
	return h.c != nil && (h.c.ReplicatedChildApply != nil || len(h.c.replicatedChildApplyRaw) != 0)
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
	return c.ShardStore != nil || c.ShardStoreFence != nil ||
		c.ReplicatedShardStore != nil || c.ReplicatedApply != nil ||
		c.ReplicatedChildApply != nil ||
		len(c.shardStoreRaw) != 0 || len(c.shardStoreFenceRaw) != 0 ||
		len(c.replicatedShardStoreRaw) != 0 || len(c.replicatedApplyRaw) != 0 ||
		len(c.replicatedChildApplyRaw) != 0
}

// Unexported catalogFile seam accessors used by migrated !norepl files so
// direct struct field references stay localized to this boundary ahead of PR 3.
func (c *catalogFile) getShardStore() *ShardStoreIdentity {
	if c == nil {
		return nil
	}
	return c.ShardStore
}

func (c *catalogFile) setShardStore(v *ShardStoreIdentity) {
	if c == nil {
		return
	}
	c.ShardStore = v
}

func (c *catalogFile) getShardStoreFence() *ShardStoreFence {
	if c == nil {
		return nil
	}
	return c.ShardStoreFence
}

func (c *catalogFile) setShardStoreFence(v *ShardStoreFence) {
	if c == nil {
		return
	}
	c.ShardStoreFence = v
}

func (c *catalogFile) getReplicatedShardStore() *ReplicatedShardStoreIdentity {
	if c == nil {
		return nil
	}
	return c.ReplicatedShardStore
}

func (c *catalogFile) setReplicatedShardStore(v *ReplicatedShardStoreIdentity) {
	if c == nil {
		return
	}
	c.ReplicatedShardStore = v
}

func (c *catalogFile) getReplicatedApply() *replicatedApplyMeta {
	if c == nil {
		return nil
	}
	return c.ReplicatedApply
}

func (c *catalogFile) setReplicatedApply(v *replicatedApplyMeta) {
	if c == nil {
		return
	}
	c.ReplicatedApply = v
}

func (c *catalogFile) getReplicatedChildApply() *replicatedApplyMeta {
	if c == nil {
		return nil
	}
	return c.ReplicatedChildApply
}

func (c *catalogFile) setReplicatedChildApply(v *replicatedApplyMeta) {
	if c == nil {
		return
	}
	c.ReplicatedChildApply = v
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

// Unexported database seam accessors. They keep the single opaque clusterState
// slot synchronized with legacy fields while untouched files in sql/driver
// migrate in PR 3.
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

func (d *database) clusterRoutingState() *clusterRouting {
	if d == nil {
		return nil
	}
	if routing, ok := d.clusterState.(*clusterRouting); ok {
		return routing
	}
	return d.cluster
}

func (d *database) setClusterRoutingState(routing *clusterRouting) {
	if d == nil {
		return
	}
	d.clusterState = routing
	d.cluster = routing
}

func (d *database) getServingClaim() *ShardStoreServingClaim {
	if d == nil {
		return nil
	}
	return d.servingClaim
}

func (d *database) setServingClaim(claim *ShardStoreServingClaim) {
	if d == nil {
		return
	}
	d.servingClaim = claim
}

func (d *database) getReplicatedApplyFile() *os.File {
	if d == nil {
		return nil
	}
	return d.replicatedApplyFile
}

func (d *database) setReplicatedApplyFile(f *os.File) {
	if d == nil {
		return
	}
	d.replicatedApplyFile = f
}

func (d *database) getReplicatedApplyTable() *durable.Table {
	if d == nil {
		return nil
	}
	return d.replicatedApplyTable
}

func (d *database) setReplicatedApplyTable(t *durable.Table) {
	if d == nil {
		return
	}
	d.replicatedApplyTable = t
}

func (d *database) getReplicatedCaptureFile() *os.File {
	if d == nil {
		return nil
	}
	return d.replicatedCaptureFile
}

func (d *database) setReplicatedCaptureFile(f *os.File) {
	if d == nil {
		return
	}
	d.replicatedCaptureFile = f
}

func (d *database) getReplicatedCaptureTable() *durable.Table {
	if d == nil {
		return nil
	}
	return d.replicatedCaptureTable
}

func (d *database) setReplicatedCaptureTable(t *durable.Table) {
	if d == nil {
		return
	}
	d.replicatedCaptureTable = t
}

func (d *database) getReplicatedRelationDirectory() []replicatedAddedRelation {
	if d == nil {
		return nil
	}
	return d.replicatedRelationDirectory
}

func (d *database) setReplicatedRelationDirectory(dir []replicatedAddedRelation) {
	if d == nil {
		return
	}
	d.replicatedRelationDirectory = dir
}

func (d *database) getReplicatedRelations() []replicatedOpenRelation {
	if d == nil {
		return nil
	}
	return d.replicatedRelations
}

func (d *database) appendReplicatedRelation(rel replicatedOpenRelation) {
	if d == nil {
		return
	}
	d.replicatedRelations = append(d.replicatedRelations, rel)
}

func (d *database) getReplicatedApplyClaim() *ReplicatedApply {
	if d == nil {
		return nil
	}
	return d.replicatedApplyClaim
}

func (d *database) setReplicatedApplyClaim(claim *ReplicatedApply) {
	if d == nil {
		return
	}
	d.replicatedApplyClaim = claim
}

func (d *database) getReplicatedChildStageClaim() *ReplicatedChildStage {
	if d == nil {
		return nil
	}
	return d.replicatedChildStageClaim
}

func (d *database) setReplicatedChildStageClaim(claim *ReplicatedChildStage) {
	if d == nil {
		return
	}
	d.replicatedChildStageClaim = claim
}

func (d *database) getReplicatedSnapshotStageClaim() *ReplicatedSnapshotStage {
	if d == nil {
		return nil
	}
	return d.replicatedSnapshotStageClaim
}

func (d *database) setReplicatedSnapshotStageClaim(claim *ReplicatedSnapshotStage) {
	if d == nil {
		return
	}
	d.replicatedSnapshotStageClaim = claim
}

func (d *database) getReplicatedRestoreStageClaim() *ReplicatedRestoreStage {
	if d == nil {
		return nil
	}
	return d.replicatedRestoreStageClaim
}

func (d *database) setReplicatedRestoreStageClaim(claim *ReplicatedRestoreStage) {
	if d == nil {
		return
	}
	d.replicatedRestoreStageClaim = claim
}

func (d *database) isReplicatedSeedRecovery() bool {
	return d != nil && d.replicatedSeedRecovery
}

func (d *database) setReplicatedSeedRecovery(v bool) {
	if d == nil {
		return
	}
	d.replicatedSeedRecovery = v
}

func (d *database) isReplicatedSeedPending() bool {
	return d != nil && d.replicatedSeedPending
}

func (d *database) setReplicatedSeedPending(v bool) {
	if d == nil {
		return
	}
	d.replicatedSeedPending = v
}

func (d *database) isReplicatedSnapshotRecovery() bool {
	return d != nil && d.replicatedSnapshotRecovery
}

func (d *database) getSchemaTransition() []byte {
	if d == nil {
		return nil
	}
	return d.schemaTransition
}

func (d *database) getSchemaMembership() durable.CheckpointMembershipWitness {
	if d == nil {
		return durable.CheckpointMembershipWitness{}
	}
	return d.schemaMembership
}

func (d *database) isSchemaMembershipSelected() bool {
	return d != nil && d.schemaMembershipSelected
}

func (d *database) getSchemaCheckpointAuthority() [32]byte {
	if d == nil {
		return [32]byte{}
	}
	return d.schemaCheckpointAuthority
}

func (d *database) getSchemaAuthorization() [32]byte {
	if d == nil {
		return [32]byte{}
	}
	return d.schemaAuthorization
}

func (d *database) getSchemaCatalogCAS() [32]byte {
	if d == nil {
		return [32]byte{}
	}
	return d.schemaCatalogCAS
}

func (d *database) getSchemaSourceRecovery() *driverSourceRecovery {
	if d == nil {
		return nil
	}
	return d.schemaSourceRecovery
}

func (d *database) getDistributedTxnFile() *os.File {
	if d == nil {
		return nil
	}
	return d.distributedTxnFile
}

func (d *database) setDistributedTxnFile(f *os.File) {
	if d == nil {
		return
	}
	d.distributedTxnFile = f
}

func (d *database) getDistributedTxnTable() *durable.Table {
	if d == nil {
		return nil
	}
	return d.distributedTxnTable
}

func (d *database) setDistributedTxnTable(t *durable.Table) {
	if d == nil {
		return
	}
	d.distributedTxnTable = t
}

// Unexported dbConnector and conn seam accessors.
func (c *dbConnector) isExclusive() bool {
	return c != nil && c.exclusive
}

func (c *dbConnector) setExclusive(v bool) {
	if c == nil {
		return
	}
	c.exclusive = v
}

func (c *conn) isDirectWritesFenced() bool {
	return c != nil && c.directWritesFenced
}

func (c *conn) setDirectWritesFenced(v bool) {
	if c == nil {
		return
	}
	c.directWritesFenced = v
}

func (c *conn) pointExecution() *replicatedPointExecution {
	if c == nil {
		return nil
	}
	return c.pointRead
}

func (c *conn) setPointExecution(exec *replicatedPointExecution) {
	if c == nil {
		return
	}
	c.pointRead = exec
}

// Compile-time interface assertions.
var (
	_ CatalogHost   = catalogHost{}
	_ DriverHost    = databaseHost{}
	_ ConnectorHost = connectorHost{}
)
