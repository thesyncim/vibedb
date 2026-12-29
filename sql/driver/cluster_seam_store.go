package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"os"
	"time"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

// ShardStoreOpenMode identifies the catalog/store open policy used by OpenWithPolicy.
type ShardStoreOpenMode = shardStoreOpenMode

// Exported ShardStoreOpenMode constants matching sql/driver open policies.
const (
	ShardStoreOpenGeneric                    ShardStoreOpenMode = shardStoreOpenGeneric
	ShardStoreOpenInitialize                 ShardStoreOpenMode = shardStoreOpenInitialize
	ShardStoreOpenExisting                   ShardStoreOpenMode = shardStoreOpenExisting
	ShardStoreOpenReplicatedExisting         ShardStoreOpenMode = shardStoreOpenReplicatedExisting
	ShardStoreOpenReplicatedSettlement       ShardStoreOpenMode = shardStoreOpenReplicatedSettlement
	ShardStoreOpenReplicatedApplyExisting    ShardStoreOpenMode = shardStoreOpenReplicatedApplyExisting
	ShardStoreOpenReplicatedApplySettlement  ShardStoreOpenMode = shardStoreOpenReplicatedApplySettlement
	ShardStoreOpenReplicatedChildStageResume ShardStoreOpenMode = shardStoreOpenReplicatedChildStageResume
	ShardStoreOpenReplicatedSchemaTransition ShardStoreOpenMode = shardStoreOpenReplicatedSchemaTransition
	ShardStoreOpenReplicatedSnapshotTarget   ShardStoreOpenMode = shardStoreOpenReplicatedSnapshotTarget
)

// ShardStoreOpenPolicy exports shardStoreOpenPolicy so clusterdriver store and
// stage workflows can open databases with explicit shard-store open policies.
type ShardStoreOpenPolicy = shardStoreOpenPolicy

// LayoutToken is an opaque comparable snapshot of a database's catalog layout epoch.
type LayoutToken = catalogLayoutIdentity

// Exported core aliases used by clusterdriver staging/lifecycle code.
type (
	DatabaseCore           = database
	ConnectorCore          = dbConnector
	TableCore              = table
	RetiredTable           = retiredTable
	ViewMeta               = viewMeta
	TxCore                 = tx
	TxTableCore            = txTable
	TxMutation             = txMutation
	StagedTxMutation       = stagedTxMutation
	TransactionTableLayout = transactionTableLayout
	NameTable[V any]       = nameTable[V]
	Uint64Map[V any]       = uint64Map[V]
)

// DriverStoreOps exposes the narrow database storage lifecycle methods needed
// by clusterdriver replicated store, child stage, snapshot, and restore paths.
type DriverStoreOps interface {
	DriverHost
	Core() *database
	LayoutToken() LayoutToken
	SetCheckpointGroup(group *durable.CheckpointGroup)
	NewStorageIdentityLocked() (string, error)
	CheckRetirementCapacityLocked(add int) error
	BuildReplacementStorageLocked(ctx context.Context, name string, old, candidate *table, copyDocuments bool) error
	DiscardTableStorageLocked(name string, t *table) error
	DiscardUnpublishedStorageLocked(collection *durable.Table, file *os.File, paths ...string) error
	PublishTableStorageLocked(tmpPath, path string, file *os.File, collection *durable.Table, options durable.Options) (*os.File, *durable.Table, error)
	LookupTableHost(name string) (TableHost, bool)
	SetTable(name string, t TableHost)
	SetTableMeta(name string, meta *tableMeta)
	RetiredLen() int
	RetiredTables() []RetiredTable
	AppendRetired(name, path, journal string, file *os.File, collection *durable.Table)
	SettleDroppedTablesLocked() error
	DirectorySyncFunc() func(string) error
	SetDirectorySync(fn func(string) error)
	SetCloseTableHook(fn func(*durable.Table) error)
	SetAdoptTableHook(fn func(*durable.Table) error)
	AdoptTable(collection *durable.Table) error
	CloneTableForReplacementHost(orig TableHost, meta *tableMeta) TableHost
	BuildReplacementStorageLockedHost(ctx context.Context, name string, old, candidate TableHost, copyDocuments bool) error
	DiscardTableStorageLockedHost(name string, t TableHost) error
	ReplicatedApplyFile() *os.File
	SetReplicatedApplyFile(f *os.File)
	ReplicatedApplyTable() *durable.Table
	SetReplicatedApplyTable(t *durable.Table)
	ReplicatedCaptureFile() *os.File
	SetReplicatedCaptureFile(f *os.File)
	ReplicatedCaptureTable() *durable.Table
	SetReplicatedCaptureTable(t *durable.Table)
	ReplicatedRelations() []ReplicatedOpenRelation
	DistributedTxnFile() *os.File
	SetDistributedTxnFile(f *os.File)
	DistributedTxnTable() *durable.Table
	SetDistributedTxnTable(t *durable.Table)
	SchemaSourceRecovery() any
	SetSchemaSourceRecovery(v any)
	ReplicatedSeedPending() bool
	SetReplicatedSeedPending(v bool)
	ReplicatedSeedRecovery() bool
	SetReplicatedSeedRecovery(v bool)
	ReplicatedSnapshotRecovery() bool
	SetReplicatedSnapshotRecovery(v bool)
}

func unwrapDatabaseHost(host DriverHost) (databaseHost, bool) {
	switch v := host.(type) {
	case databaseHost:
		return v, v.d != nil
	case driverStoreOps:
		return v.databaseHost, v.d != nil
	default:
		return databaseHost{}, false
	}
}

// AsDriverStoreOps returns the DriverStoreOps view of host when backed by *database.
func AsDriverStoreOps(host DriverHost) (DriverStoreOps, bool) {
	dh, ok := unwrapDatabaseHost(host)
	if !ok {
		return nil, false
	}
	return driverStoreOps{databaseHost: dh}, true
}

type driverStoreOps struct {
	databaseHost
}

func (h driverStoreOps) Core() *database { return h.d }
func (h driverStoreOps) LayoutToken() LayoutToken {
	if h.d == nil {
		return LayoutToken{}
	}
	if epoch := h.d.layoutEpoch.Load(); epoch != nil && epoch.identity != nil {
		return *epoch.identity
	}
	return LayoutToken{}
}
func (h driverStoreOps) SetCheckpointGroup(group *durable.CheckpointGroup) {
	if h.d != nil {
		h.d.checkpointGroup = group
	}
}
func (h driverStoreOps) NewStorageIdentityLocked() (string, error) {
	return h.d.newStorageIdentityLocked()
}
func (h driverStoreOps) CheckRetirementCapacityLocked(add int) error {
	return h.d.checkRetirementCapacityLocked(add)
}
func (h driverStoreOps) BuildReplacementStorageLocked(ctx context.Context, name string, old, candidate *table, copyDocuments bool) error {
	return h.d.buildReplacementStorageLocked(ctx, name, old, candidate, copyDocuments)
}
func (h driverStoreOps) DiscardTableStorageLocked(name string, t *table) error {
	return h.d.discardTableStorageLocked(name, t)
}
func (h driverStoreOps) DiscardUnpublishedStorageLocked(collection *durable.Table, file *os.File, paths ...string) error {
	return h.d.discardUnpublishedStorageLocked(collection, file, paths...)
}
func (h driverStoreOps) PublishTableStorageLocked(tmpPath, path string, file *os.File, collection *durable.Table, options durable.Options) (*os.File, *durable.Table, error) {
	return h.d.publishTableStorageLocked(tmpPath, path, file, collection, options)
}
func (h driverStoreOps) LookupTableHost(name string) (TableHost, bool) {
	t := h.d.tables.get(name)
	if t == nil {
		return nil, false
	}
	return AsTableHost(t), true
}
func (h driverStoreOps) SetTable(name string, tbl TableHost) {
	if h.d == nil {
		return
	}
	th, ok := tbl.(tableHost)
	if !ok {
		return
	}
	h.d.tables.set(name, th.t)
}
func (h driverStoreOps) SetTableMeta(name string, meta *tableMeta) {
	if h.d != nil {
		h.d.catalog.Tables.set(name, meta)
	}
}
func (h driverStoreOps) RetiredLen() int {
	if h.d == nil {
		return 0
	}
	return len(h.d.retired)
}
func (h driverStoreOps) RetiredTables() []RetiredTable {
	if h.d == nil || len(h.d.retired) == 0 {
		return nil
	}
	return append([]RetiredTable(nil), h.d.retired...)
}
func (h driverStoreOps) SettleDroppedTablesLocked() error {
	return h.d.settleDroppedTablesLocked()
}
func (h driverStoreOps) DirectorySyncFunc() func(string) error {
	if h.d == nil {
		return nil
	}
	return h.d.syncDir
}
func (h driverStoreOps) SetDirectorySync(fn func(string) error) {
	if h.d != nil {
		h.d.syncDir = fn
	}
}
func (h driverStoreOps) SetCloseTableHook(fn func(*durable.Table) error) {
	if h.d != nil {
		h.d.closeTable = fn
	}
}
func (h driverStoreOps) SetAdoptTableHook(fn func(*durable.Table) error) {
	if h.d != nil {
		h.d.adoptTable = fn
	}
}
func (h driverStoreOps) AdoptTable(collection *durable.Table) error {
	if h.d != nil && h.d.adoptTable != nil {
		return h.d.adoptTable(collection)
	}
	if h.d == nil || h.d.txnLog == nil {
		return ErrDatabaseClosed
	}
	return h.d.txnLog.AdoptTable(collection)
}
func (h driverStoreOps) AppendRetired(name, path, journal string, file *os.File, collection *durable.Table) {
	if h.d != nil {
		h.d.retired = append(h.d.retired, retiredTable{
			name: name, path: path, journal: journal, file: file, collection: collection,
		})
	}
}
func (h driverStoreOps) CloneTableForReplacementHost(orig TableHost, meta *tableMeta) TableHost {
	var o *table
	if th, ok := orig.(tableHost); ok {
		o = th.t
	}
	return AsTableHost(CloneTableForReplacement(o, meta))
}
func (h driverStoreOps) BuildReplacementStorageLockedHost(ctx context.Context, name string, old, candidate TableHost, copyDocuments bool) error {
	var oldT, candT *table
	if th, ok := old.(tableHost); ok {
		oldT = th.t
	}
	if th, ok := candidate.(tableHost); ok {
		candT = th.t
	}
	return h.d.buildReplacementStorageLocked(ctx, name, oldT, candT, copyDocuments)
}
func (h driverStoreOps) DiscardTableStorageLockedHost(name string, tbl TableHost) error {
	var t *table
	if th, ok := tbl.(tableHost); ok {
		t = th.t
	}
	return h.d.discardTableStorageLocked(name, t)
}
func (h driverStoreOps) ReplicatedApplyFile() *os.File     { return h.d.getReplicatedApplyFile() }
func (h driverStoreOps) SetReplicatedApplyFile(f *os.File) { h.d.setReplicatedApplyFile(f) }
func (h driverStoreOps) ReplicatedApplyTable() *durable.Table {
	return h.d.getReplicatedApplyTable()
}
func (h driverStoreOps) SetReplicatedApplyTable(t *durable.Table) {
	h.d.setReplicatedApplyTable(t)
}
func (h driverStoreOps) ReplicatedCaptureFile() *os.File     { return h.d.getReplicatedCaptureFile() }
func (h driverStoreOps) SetReplicatedCaptureFile(f *os.File) { h.d.setReplicatedCaptureFile(f) }
func (h driverStoreOps) ReplicatedCaptureTable() *durable.Table {
	return h.d.getReplicatedCaptureTable()
}
func (h driverStoreOps) SetReplicatedCaptureTable(t *durable.Table) {
	h.d.setReplicatedCaptureTable(t)
}
func (h driverStoreOps) ReplicatedRelations() []ReplicatedOpenRelation {
	return append([]ReplicatedOpenRelation(nil), h.d.getReplicatedRelations()...)
}
func (h driverStoreOps) DistributedTxnFile() *os.File     { return h.d.getDistributedTxnFile() }
func (h driverStoreOps) SetDistributedTxnFile(f *os.File) { h.d.setDistributedTxnFile(f) }
func (h driverStoreOps) DistributedTxnTable() *durable.Table {
	return h.d.getDistributedTxnTable()
}
func (h driverStoreOps) SetDistributedTxnTable(t *durable.Table) {
	h.d.setDistributedTxnTable(t)
}
func (h driverStoreOps) SchemaSourceRecovery() any       { return h.d.getSchemaSourceRecovery() }
func (h driverStoreOps) SetSchemaSourceRecovery(v any)   { h.d.setSchemaSourceRecovery(v) }
func (h driverStoreOps) ReplicatedSeedPending() bool     { return h.d.isReplicatedSeedPending() }
func (h driverStoreOps) SetReplicatedSeedPending(v bool) { h.d.setReplicatedSeedPending(v) }
func (h driverStoreOps) ReplicatedSeedRecovery() bool    { return h.d.isReplicatedSeedRecovery() }
func (h driverStoreOps) SetReplicatedSeedRecovery(v bool) {
	h.d.setReplicatedSeedRecovery(v)
}
func (h driverStoreOps) ReplicatedSnapshotRecovery() bool {
	return h.d.isReplicatedSnapshotRecovery()
}
func (h driverStoreOps) SetReplicatedSnapshotRecovery(v bool) {
	h.d.setReplicatedSnapshotRecovery(v)
}

// OpenPolicy mirrors shardStoreOpenPolicy with exported fields so clusterdriver
// can open databases under explicit shard-store policies without touching
// unexported sql/driver fields.
type OpenPolicy struct {
	LocalOpenContext            context.Context
	WriterLockContext           context.Context
	WriterLockDeadline          time.Time
	OpenOptions                 any
	Mode                        ShardStoreOpenMode
	Expected                    any
	ExpectedIdentity            any
	ExpectedReplicated          any
	ExpectedReplicatedLogID     [16]byte
	ExpectedReplicatedUserTable string
	ExpectedReplicatedApply     any
	ExpectedReplicatedOptions   any
	PersistIdentity             func(DriverStoreOps) (bool, error)
	SchemaTransition            []byte
	SchemaMembershipSelected    bool
	SchemaMembership            durable.CheckpointMembershipWitness
	SchemaCheckpointAuthority   [32]byte
	SchemaAuthorization         [32]byte
	SchemaCatalogCAS            [32]byte
	SchemaSourceRecovery        any
}

// ProtectedStoragePaths aliases protectedStoragePaths for clusterdriver staging.
type ProtectedStoragePaths = protectedStoragePaths

// CloneTableForReplacement creates a replacement *table copying runtime primary
// key metadata from orig while replacing meta.
func CloneTableForReplacement(orig *table, meta *tableMeta) *table {
	if orig == nil {
		return &table{meta: meta}
	}
	return &table{meta: meta, schema: orig.schema, primary: orig.primary, primaries: orig.primaries}
}

// OpenWithPolicySpec converts policy to shardStoreOpenPolicy and opens the database.
func OpenWithPolicySpec(path string, syncDir func(string) error, policy OpenPolicy) (DriverStoreOps, error) {
	p := shardStoreOpenPolicy{
		rawPolicy:                   &policy,
		localOpenContext:            policy.LocalOpenContext,
		mode:                        policy.Mode,
		expectedReplicatedLogID:     policy.ExpectedReplicatedLogID,
		expectedReplicatedUserTable: policy.ExpectedReplicatedUserTable,
		schemaTransition:            policy.SchemaTransition,
		schemaMembershipSelected:    policy.SchemaMembershipSelected,
		schemaMembership:            policy.SchemaMembership,
		schemaCheckpointAuthority:   policy.SchemaCheckpointAuthority,
		schemaAuthorization:         policy.SchemaAuthorization,
		schemaCatalogCAS:            policy.SchemaCatalogCAS,
	}
	if v, ok := policy.OpenOptions.(ReplicatedOpenOptions); ok {
		p.openOptions = v
	} else {
		p.openOptions = ReplicatedOpenOptions{
			WriterLockContext:  policy.WriterLockContext,
			WriterLockDeadline: policy.WriterLockDeadline,
		}
	}
	if v, ok := policy.Expected.(ShardStoreBinding); ok {
		p.expected = v
	}
	if v, ok := policy.ExpectedIdentity.(ShardStoreIdentity); ok {
		p.expectedIdentity = v
	}
	if v, ok := policy.ExpectedReplicated.(ReplicatedShardStoreIdentity); ok {
		p.expectedReplicated = v
	}
	if policy.PersistIdentity != nil {
		fn := policy.PersistIdentity
		p.persistIdentity = func(db *database) (bool, error) {
			return fn(driverStoreOps{databaseHost: databaseHost{d: db}})
		}
	}
	ops, err := OpenWithPolicy(path, syncDir, p)
	if err == nil && policy.SchemaSourceRecovery != nil {
		ops.SetSchemaSourceRecovery(policy.SchemaSourceRecovery)
	}
	return ops, err
}

// OpenWithPolicy opens a database with an explicit ShardStoreOpenPolicy and
// returns its DriverStoreOps view.
func OpenWithPolicy(path string, syncDir func(string) error, policy ShardStoreOpenPolicy) (DriverStoreOps, error) {
	db, err := openDatabaseWithShardStorePolicy(path, syncDir, policy)
	if err != nil {
		return nil, err
	}
	return driverStoreOps{databaseHost: databaseHost{d: db}}, nil
}

// NewNameTable exposes newNameTable for clusterdriver catalog/table staging.
func NewNameTable[V any](hint int) *nameTable[V] {
	return newNameTable[V](hint)
}

// NewUint64Map exposes newUint64Map for clusterdriver flat lookup maps.
func NewUint64Map[V any](hint int) uint64Map[V] {
	return newUint64Map[V](hint)
}

// Exported staging constructors and collection/path helpers for clusterdriver.
func NewStagingDatabase(dataDir string, catalog *CatalogFile) *database {
	return NewStagingDatabaseWithPath("", dataDir, catalog, nil)
}

func NewStagingDatabaseWithPath(path, dataDir string, catalog *CatalogFile, syncDir func(string) error) *database {
	var c catalogFile
	if catalog != nil {
		c = *catalog
	}
	return &database{
		path:    path,
		dataDir: dataDir,
		catalog: c,
		tables:  newNameTable[*table](c.Tables.len()),
		syncDir: syncDir,
	}
}

func NewStagingTable(meta *tableMeta, schema *store.Schema, file *os.File, collection *durable.Table) *table {
	return &table{meta: meta, schema: schema, file: file, collection: collection}
}

func NewStagingTableFull(
	meta *tableMeta, schema *store.Schema,
	primary vibejson.CompiledPointer, primaries []vibejson.CompiledPointer,
	file *os.File, collection *durable.Table,
) *table {
	return &table{
		meta: meta, schema: schema, primary: primary, primaries: primaries,
		file: file, collection: collection,
	}
}

func WrapStagingDatabase(d *database) *Database {
	if d == nil {
		return nil
	}
	return &Database{connector: &dbConnector{db: d}}
}

func DatabaseConnector(d *Database) sqldriver.Connector {
	if d == nil || d.connector == nil {
		return nil
	}
	return d.connector
}

func DatabaseFromConnector(c sqldriver.Connector) *Database {
	dc, ok := c.(*dbConnector)
	if !ok || dc == nil {
		return nil
	}
	return &Database{connector: dc}
}

func (r RetiredTable) Name() string               { return r.name }
func (r RetiredTable) Path() string               { return r.path }
func (r RetiredTable) Journal() string            { return r.journal }
func (r RetiredTable) File() *os.File             { return r.file }
func (r RetiredTable) Collection() *durable.Table { return r.collection }
func (r RetiredTable) Removed() bool              { return r.removed }

const MaxCatalogJSONDepth = maxCatalogJSONDepth

func NewRetiredTable(name, path, journal string, file *os.File, collection *durable.Table) retiredTable {
	return retiredTable{name: name, path: path, journal: journal, file: file, collection: collection}
}

func CompileSchemaMeta(schema *store.Schema) *schemaMeta {
	return schemaMetaFrom(schema)
}

func (t *nameTable[V]) Get(name string) V               { return t.get(name) }
func (t *nameTable[V]) Set(name string, val V)          { t.set(name, val) }
func (t *nameTable[V]) Remove(name string)              { t.remove(name) }
func (t *nameTable[V]) Len() int                        { return t.len() }
func (t *nameTable[V]) ForEach(fn func(string, V) bool) { t.all(fn) }

func (m *uint64Map[V]) Get(key uint64) (V, bool)        { return m.get(key) }
func (m *uint64Map[V]) Set(key uint64, val V) bool      { return m.set(key, val) }
func (m *uint64Map[V]) ForEach(fn func(uint64, V) bool) { m.forEach(fn) }

func (p *protectedStoragePaths) Set(path, name string) { p.set(path, name) }

// DatabaseCoreStoreOps returns DriverStoreOps for a raw *database staging value.
func DatabaseCoreStoreOps(d *database) DriverStoreOps {
	if d == nil {
		return nil
	}
	return driverStoreOps{databaseHost: databaseHost{d: d}}
}

var _ DriverStoreOps = driverStoreOps{}
