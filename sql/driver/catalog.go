package driver

import (
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/internal/sequence"
	"github.com/thesyncim/vibedb/internal/settings"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

const catalogVersion = 0

const maxCatalogTableNameBytes = 1<<16 - 1

const (
	replicatedCheckpointEvery             = 1024
	maxCatalogViews                       = 256
	maxCatalogViewQueryBytes              = 1 << 20
	maxCatalogViewColumns                 = 1024
	maxCatalogViewDependencies            = 1024
	maxCatalogPropertyGraphs              = 256
	maxCatalogPropertyGraphPredicateBytes = 64 << 10
	maxCatalogSequences                   = 512
	maxCatalogRoles                       = 256
)

// Durable databases eagerly open materialized tables. Reserve half the
// descriptor budget for journals, sockets and other users of the process.
// Snapshot the budget once so catalog validation never makes a syscall.
var maxCatalogTables = catalogTableBudget(resourceguard.FDSoftLimit())

const catalogTableOverhead = 512

func catalogTableBudget(soft uint64, known bool) int {
	if !known {
		return 128
	}
	// The catalog size check already charges at least this much per table.
	return int(min(soft/2, uint64(maxCatalogBytes/catalogTableOverhead)))
}

// maxPrimaryKeyColumns bounds a composite PRIMARY KEY on an embedded database.
// The primary key is an ordered list of compiled pointers with no fixed-width
// encoding; the bound is the width the SQL grammar accepts in one key list.
// The cluster endpoint keeps its own narrower limit
// (maxClusterPrimaryKeyColumns), because a cluster primary key is also the
// shard routing key.
const maxPrimaryKeyColumns = 8

// maxClusterPrimaryKeyColumns is the composite PRIMARY KEY width the cluster
// endpoint's routing profiles carry.
const maxClusterPrimaryKeyColumns = 4

// maxCatalogBytes bounds both untrusted catalog reads and prospective catalog
// rewrites. DDL is cold, so persistCatalogLocked computes a conservative
// allocation-free upper bound before allocating the canonical image.
const maxCatalogBytes = 16 << 20

type catalogFile struct {
	Version              int                           `json:"version"`
	FormatVersion        string                        `json:"format_version,omitempty"`
	Tables               map[string]*tableMeta         `json:"tables"`
	Views                map[string]*viewMeta          `json:"views,omitempty"`
	PropertyGraphs       map[string]*propertyGraphMeta `json:"property_graphs,omitempty"`
	Sequences            map[string]*sequenceMeta      `json:"sequences,omitempty"`
	Roles                map[string]*roleMeta          `json:"roles,omitempty"`
	Grants               map[string]map[string]uint8   `json:"grants,omitempty"`
	ShardStore           *ShardStoreIdentity           `json:"shard_store,omitempty"`
	ShardStoreFence      *ShardStoreFence              `json:"shard_store_fence,omitempty"`
	ReplicatedShardStore *ReplicatedShardStoreIdentity `json:"replicated_shard_store,omitempty"`
	ReplicatedChildApply *replicatedApplyMeta          `json:"replicated_child_apply,omitempty"`
	ReplicatedApply      *replicatedApplyMeta          `json:"replicated_apply,omitempty"`
	// Settings holds ALTER SYSTEM and ALTER ROLE ... SET defaults.
	Settings settings.Catalog `json:"settings,omitzero"`
}

// ensureObjectMaps initializes the writable relation catalogs. Read and
// validate the required tables member before filling in missing maps.
func (c *catalogFile) ensureObjectMaps() {
	if c.Tables == nil {
		c.Tables = make(map[string]*tableMeta)
	}
	if c.Views == nil {
		c.Views = make(map[string]*viewMeta)
	}
	if c.PropertyGraphs == nil {
		c.PropertyGraphs = make(map[string]*propertyGraphMeta)
	}
	if c.Sequences == nil {
		c.Sequences = make(map[string]*sequenceMeta)
	}
}

// Temporary and transactional savepoints store metadata as flat entries.
// Only temporary catalogs can reuse a map during restore. Transaction views
// may still refer to the immutable layout epoch.
type namedMetaEntry[V any] struct {
	name string
	val  V
}

func snapshotNamedMeta[V any](src map[string]V) []namedMetaEntry[V] {
	if len(src) == 0 {
		return nil
	}
	out := make([]namedMetaEntry[V], 0, len(src))
	for k, v := range src {
		out = append(out, namedMetaEntry[V]{name: k, val: v})
	}
	return out
}

func restoreNamedMeta[V any](dst map[string]V, src []namedMetaEntry[V], makeIfEmpty bool) map[string]V {
	if dst != nil {
		clear(dst)
	} else if len(src) != 0 || makeIfEmpty {
		dst = make(map[string]V, len(src))
	}
	for _, entry := range src {
		dst[entry.name] = entry.val
	}
	return dst
}

// propertyGraphMeta is the durable catalog definition of one persistent
// property graph. It is immutable after publication.
type propertyGraphMeta struct {
	Vertices  string `json:"vertices"`
	Edges     string `json:"edges"`
	VertexKey string `json:"vertex_key,omitempty"`
	EdgeKey   string `json:"edge_key,omitempty"`
	Source    string `json:"source"`
	Target    string `json:"target"`
	EdgeAlias string `json:"edge_alias,omitempty"`
	EdgeWhere string `json:"edge_where,omitempty"`
}

// viewMeta is immutable after publication. Prepared statements retain its
// pointer as an in-process definition generation: DROP/recreate installs a new
// object, so an old plan can never silently execute against a replacement.
type viewMeta struct {
	Query             string   `json:"query"`
	Columns           []string `json:"columns,omitempty"`
	Outputs           []string `json:"outputs"`
	ViewDependencies  []string `json:"view_dependencies,omitempty"`
	TableDependencies []string `json:"table_dependencies,omitempty"`
}

type materializedViewMeta struct {
	Query     string   `json:"query"`
	Columns   []string `json:"columns,omitempty"`
	Outputs   []string `json:"outputs"`
	Populated bool     `json:"populated,omitempty"`
}

// TableStats holds compact, persisted per-table and per-column statistics
// produced by ANALYZE.
type TableStats struct {
	RowCount        uint64        `json:"row_count"`
	UpdatedUnixNano int64         `json:"updated_unix_nano"`
	Columns         []ColumnStats `json:"columns,omitempty"`
}

// ColumnStats holds bounded O(1)-memory streaming statistics for one top-level
// column.
type ColumnStats struct {
	Name             string `json:"name"`
	NullCount        uint64 `json:"null_count,omitempty"`
	NonNullCount     uint64 `json:"non_null_count,omitempty"`
	DistinctEstimate uint64 `json:"distinct_estimate,omitempty"`
	MinJSON          string `json:"min_json,omitempty"`
	MaxJSON          string `json:"max_json,omitempty"`
}

type tableMeta struct {
	PrimaryKey                 string                `json:"primary_key"`
	PrimaryKeys                []string              `json:"primary_keys,omitempty"`
	Schema                     *schemaMeta           `json:"schema,omitempty"`
	Indexes                    []indexMeta           `json:"indexes,omitempty"`
	Triggers                   []triggerMeta         `json:"triggers,omitempty"`
	Checks                     []string              `json:"checks,omitempty"`
	CheckNames                 []string              `json:"check_names,omitempty"`
	ForeignKeys                []foreignKeyMeta      `json:"foreign_keys,omitempty"`
	Storage                    string                `json:"storage,omitempty"`
	Materialized               bool                  `json:"materialized,omitempty"`
	Columnar                   bool                  `json:"columnar,omitempty"`
	SealedRecoveryJournalBytes uint64                `json:"sealed_recovery_journal_bytes,omitempty"`
	MaterializedView           *materializedViewMeta `json:"materialized_view,omitempty"`
	Stats                      *TableStats           `json:"stats,omitempty"`
	Partitioning               *tablePartitionMeta   `json:"partitioning,omitempty"`

	// compiledConstraints caches compiled DEFAULT and CHECK expression
	// runners for this table-layout epoch. It is lazily populated on first
	// write and invalidated whenever advanceLayoutEpochLocked publishes a
	// schema or constraint change.
	compiledConstraints atomic.Pointer[compiledTableConstraints]

	// caps caches the immutable TableCaps bitmask for this layout epoch.
	// Refreshed eagerly in advanceLayoutEpochLocked and lazily on first read
	// if zero (e.g. standalone test fixtures).
	caps atomic.Uint64
}

func (m *tableMeta) invalidateCompiledConstraints() {
	if m != nil {
		m.compiledConstraints.Store(nil)
		m.caps.Store(0)
	}
}

func (m *tableMeta) refreshCaps() TableCaps {
	if m == nil {
		return tableCapInitialized
	}
	c := computeTableCaps(m)
	m.caps.Store(uint64(c))
	return c
}

func (m *tableMeta) tableCaps() TableCaps {
	if m == nil {
		return tableCapInitialized
	}
	if c := TableCaps(m.caps.Load()); c&tableCapInitialized != 0 {
		return c
	}
	return m.refreshCaps()
}

func (m *tableMeta) addCheckConstraint(name, checkSQL string) {
	if m == nil {
		return
	}
	checkSQL = strings.TrimSpace(checkSQL)
	if checkSQL == "" {
		return
	}
	idx := len(m.Checks)
	m.Checks = append(m.Checks, checkSQL)
	if name != "" || len(m.CheckNames) != 0 {
		for len(m.CheckNames) < idx {
			m.CheckNames = append(m.CheckNames, "")
		}
		m.CheckNames = append(m.CheckNames, name)
	}
}

// validateRules compiles the table's CHECK, trigger and generated column expressions
// before a definition is published, so that one no row could ever satisfy
// fails its DDL instead of every later write.
func (m *tableMeta) validateRules() error {
	if m == nil {
		return nil
	}
	m.invalidateCompiledConstraints()
	if cc := m.compiledConstraintsFor(); cc != nil {
		for i := range cc.checks {
			if err := cc.checks[i].runner.compileErr; err != nil {
				if i < len(m.Triggers) {
					return fmt.Errorf("vibedb: trigger %q: %w", m.Triggers[i].Name, err)
				}
				return fmt.Errorf("vibedb: CHECK constraint %q: %w", cc.checks[i].sql, err)
			}
		}
	}
	if m.Schema != nil {
		for i := range m.Schema.Fields {
			if f := &m.Schema.Fields[i]; f.GeneratedExpr != "" {
				if err := refuseRelativeLiteral("SELECT ("+f.GeneratedExpr+") FROM _row", m); err != nil {
					return fmt.Errorf("vibedb: generated column %q: %w", f.Path, err)
				}
			}
		}
	}
	return nil
}

func (m *tableMeta) dropCheckConstraint(cname string) bool {
	if m == nil || cname == "" {
		return false
	}
	for i := range m.Checks {
		if i < len(m.CheckNames) && m.CheckNames[i] == cname {
			m.Checks = append(m.Checks[:i], m.Checks[i+1:]...)
			m.CheckNames = append(m.CheckNames[:i], m.CheckNames[i+1:]...)
			if !hasNonEmptyString(m.CheckNames) {
				m.CheckNames = nil
			}
			m.invalidateCompiledConstraints()
			return true
		}
	}
	return false
}

func (m *tableMeta) hasConstraintName(cname string) bool {
	if m == nil || cname == "" {
		return false
	}
	for i := range m.ForeignKeys {
		if m.ForeignKeys[i].Name == cname {
			return true
		}
	}
	for i := range m.Checks {
		if i < len(m.CheckNames) && m.CheckNames[i] == cname {
			return true
		}
	}
	return false
}

func (m *tableMeta) renameCheckConstraint(oldName, newName string) bool {
	if m == nil || oldName == "" || newName == "" {
		return false
	}
	for i := range m.Checks {
		if i < len(m.CheckNames) && m.CheckNames[i] == oldName {
			m.CheckNames[i] = newName
			m.invalidateCompiledConstraints()
			return true
		}
	}
	return false
}

func hasNonEmptyString(values []string) bool {
	for _, v := range values {
		if v != "" {
			return true
		}
	}
	return false
}

func (m *tableMeta) isMaterializedView() bool {
	return m != nil && m.MaterializedView != nil
}

func (m *tableMeta) isUnpopulatedMatView() bool {
	return m != nil && m.MaterializedView != nil && !m.MaterializedView.Populated
}

type foreignKeyMeta struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns"`
	RefTable   string   `json:"ref_table"`
	RefColumns []string `json:"ref_columns"`
	OnDelete   string   `json:"on_delete,omitempty"`
	OnUpdate   string   `json:"on_update,omitempty"`
}

type schemaMeta struct {
	Root   uint16            `json:"root"`
	Fields []schemaFieldMeta `json:"fields,omitempty"`
}

type schemaFieldMeta struct {
	Path             string `json:"path"`
	Types            uint16 `json:"types"`
	Required         bool   `json:"required,omitempty"`
	DefaultSQL       string `json:"default_sql,omitempty"`
	Identity         string `json:"identity,omitempty"`
	IdentitySequence string `json:"identity_sequence,omitempty"`
	GeneratedExpr    string `json:"generated_expr,omitempty"`
	ExactNumeric     bool   `json:"exact_numeric,omitempty"`
	SQLType          string `json:"sql_type,omitempty"`
}

type indexMeta struct {
	Name   string   `json:"name"`
	Paths  []string `json:"paths"`
	Unique bool     `json:"unique,omitempty"`
	// Method names the index access method: "" is the engine's exact
	// scalar index, "tin" is a full-text index over one text path
	// (CREATE INDEX ... USING tin). It rides the SQL catalog so a
	// catalog-only declaration still materializes with its Kind.
	Method string `json:"method,omitempty"`
}

// indexMethodTin is the indexMeta.Method spelling of a full-text index,
// matching the SQL parser's lowered method name.
const indexMethodTin = "tin"

type table struct {
	meta           *tableMeta
	schema         *store.Schema
	primary        vibejson.CompiledPointer
	primaries      []vibejson.CompiledPointer
	file           *os.File
	collection     *durable.Table
	conflicts      txConflictClock
	claim          sync.Mutex // see database.claimTable
	directCombiner directWriteCombiner
	columnarCols   []columnbatch.ColSpec
	columnarSchema *query.ColumnarSchema
	schemaRev      uint64

	columnarCursors atomic.Int64
	// Protected by db.mu. A cursor behind this generation must copy
	// every chunk of the staged statement in one cut.
	columnarStagedThrough uint64
}

// transactionTableLayout is the immutable part of one table incarnation that
// a transaction used to copy eagerly at BEGIN. Keeping it in the shared layout
// epoch lets Read Committed materialize only statement dependencies while
// retaining the exact primary-key, schema, admission, and incarnation identity
// that existed when the transaction began.
type transactionTableLayout struct {
	name          string
	incarnation   *table
	primaryKey    string
	primaryKeys   []string
	primary       vibejson.CompiledPointer
	schema        *store.Schema
	uniqueIndexes []indexMeta
	limits        durable.Options
	// batchDocuments and batchBytes are one durable batch's capacity,
	// before staging widens limits.
	batchDocuments int
	batchBytes     int
	limitsErr      error
	schemaRev      uint64
	caps           TableCaps
}

// catalogLayoutIdentity can outlive its epoch without retaining the catalog.
// It must have nonzero size: distinct live tokens must have distinct addresses.
type catalogLayoutIdentity struct{ _ uint64 }

var nextCatalogLayoutEpochVersion atomic.Uint64

// catalogLayoutEpoch is an immutable in-process catalog/layout generation.
// Transactions retain one pointer instead of copying every table and view at
// BEGIN. DDL is the cold copy-on-publish boundary: table layouts and the view
// generation map are rebuilt once and then never mutated. Its separate identity
// has no counter to wrap and no wall-clock dependency.
type compiledPersistentGraph struct {
	graph   *propertyGraph
	meta    *propertyGraphMeta
	vTable  *table
	eTable  *table
	indexes graphIndexes
}

type catalogLayoutEpoch struct {
	fkTriggerTargets *bytemap.Set
	identity         *catalogLayoutIdentity
	version          uint64
	tableIdx         bytemap.Table[uint32]
	tables           []transactionTableLayout
	views            map[string]*viewMeta
	propertyGraphs   map[string]*propertyGraphMeta
	compiledGraphIdx bytemap.Table[uint32]
	compiledGraphs   []compiledPersistentGraph
}

func (e *catalogLayoutEpoch) tableLayout(name string) (transactionTableLayout, bool) {
	if e == nil || len(e.tables) == 0 {
		return transactionTableLayout{}, false
	}
	idx, ok := e.tableIdx.GetString(name)
	if !ok || int(idx) >= len(e.tables) {
		return transactionTableLayout{}, false
	}
	return e.tables[idx], true
}

func (e *catalogLayoutEpoch) compiledPropertyGraph(name string) *compiledPersistentGraph {
	if e == nil || len(e.compiledGraphs) == 0 {
		return nil
	}
	idx, ok := e.compiledGraphIdx.GetString(name)
	if !ok || int(idx) >= len(e.compiledGraphs) {
		return nil
	}
	return &e.compiledGraphs[idx]
}

func newCatalogLayoutEpoch(
	tables map[string]*table,
	views map[string]*viewMeta,
) *catalogLayoutEpoch {
	return newCatalogLayoutEpochWithGraphs(tables, views, nil, nil)
}

func newCatalogLayoutEpochWithGraphs(
	tables map[string]*table,
	views map[string]*viewMeta,
	propertyGraphs map[string]*propertyGraphMeta,
	liveGraphs map[string]*propertyGraph,
) *catalogLayoutEpoch {
	epoch := &catalogLayoutEpoch{
		identity: new(catalogLayoutIdentity),
		version:  nextCatalogLayoutEpochVersion.Add(1),
	}
	if len(tables) != 0 {
		var stackNames [8]string
		names := stackNames[:0]
		if len(tables) > len(stackNames) {
			names = make([]string, 0, len(tables))
		}
		for name := range tables {
			names = append(names, name)
		}
		slices.Sort(names)
		epoch.tableIdx.Reserve(len(names))
		epoch.tables = make([]transactionTableLayout, 0, len(names))
		for _, name := range names {
			table := tables[name]
			limits, err := tableMutationLimits(table)
			if len(table.meta.Triggers) > 0 && len(table.meta.ForeignKeys) > 0 {
				epoch.addCascadeParents(tables, table)
			}
			idx := uint32(len(epoch.tables))
			epoch.tables = append(epoch.tables, transactionTableLayout{
				name:           name,
				incarnation:    table,
				primaryKey:     table.meta.PrimaryKey,
				primaryKeys:    table.meta.PrimaryKeys,
				primary:        table.primary,
				schema:         table.schema,
				uniqueIndexes:  cloneUniqueIndexMeta(table.meta.Indexes),
				limits:         stagedTransactionLimits(table, limits),
				batchDocuments: limits.MaxBatchDocuments,
				batchBytes:     limits.MaxBatchBytes,
				limitsErr:      err,
				schemaRev:      table.schemaRev,
				caps:           table.meta.refreshCaps(),
			})
			epoch.tableIdx.PutString(name, idx)
		}
	}
	if len(views) != 0 {
		epoch.views = maps.Clone(views)
	}
	if len(propertyGraphs) != 0 {
		epoch.propertyGraphs = maps.Clone(propertyGraphs)
		for name, meta := range propertyGraphs {
			p := liveGraphs[name]
			if p == nil {
				continue
			}
			v, e := tables[p.Vertices], tables[p.Edges]
			if v == nil || e == nil || v.isColumnar() || e.isColumnar() {
				continue
			}
			if indexes, err := p.check(v.meta, e.meta); err == nil && indexes.source != "" {
				if len(epoch.compiledGraphs) == 0 {
					epoch.compiledGraphIdx.Reserve(len(propertyGraphs))
					epoch.compiledGraphs = make([]compiledPersistentGraph, 0, len(propertyGraphs))
				}
				idx := uint32(len(epoch.compiledGraphs))
				epoch.compiledGraphs = append(epoch.compiledGraphs, compiledPersistentGraph{
					graph:   p,
					meta:    meta,
					vTable:  v,
					eTable:  e,
					indexes: indexes,
				})
				epoch.compiledGraphIdx.PutString(name, idx)
			}
		}
	}
	return epoch
}

func cloneUniqueIndexMeta(indexes []indexMeta) []indexMeta {
	var unique []indexMeta
	for i := range indexes {
		if indexes[i].Unique {
			unique = append(unique, indexMeta{
				Name:   indexes[i].Name,
				Paths:  slices.Clone(indexes[i].Paths),
				Unique: true,
			})
		}
	}
	return unique
}

// retiredTable keeps the physical resources or unresolved namespace paths of a
// dropped, replaced, or unpublished table incarnation until teardown and its
// directory fence complete. Existing SQL cursors and transactions may still
// hold generation leases after the catalog stops naming this storage identity.
type retiredTable struct {
	name         string
	path         string
	journal      string
	extraPath    string
	extraJournal string
	file         *os.File
	collection   *durable.Table
	removed      bool
}

type database struct {
	triggerFunctions map[string]string
	procedures       procedureCatalog
	jobs             dbjob.Registry
	catalogCommitBuf []byte
	mu               databaseLock
	turns            writeTurns
	path             string
	dataDir          string
	lockFile         *os.File
	syncDir          func(string) error
	closeTable       func(*durable.Table) error
	adoptTable       func(*durable.Table) error
	detachTable      func(*durable.Table) error
	catalog          catalogFile
	tables           map[string]*table
	propertyGraphs   map[string]*propertyGraph
	seqMu            sync.RWMutex
	seqSnap          atomic.Pointer[sequenceSnapshot]
	seqPersistMu     sync.Mutex
	sequences        bytemap.Table[*sequence.Sequence]
	seqPersisted     bytemap.Table[seqStateEntry]
	retired          []retiredTable
	// txnReattach contains authoritative catalog tables that were
	// successfully detached for a tentative DDL cut but could not be re-adopted
	// after that cut definitely failed. The table remains owned by tables;
	// this list is only a fail-closed registration barrier. Every later catalog
	// or data mutation retries it before doing work.
	txnReattach          []*durable.Table
	catalogWritePending  bool
	catalogFencePending  bool
	tableDirFencePending bool
	bulkLoad             bool // see beginBulkLoadLocked
	bulkDeferred         []*durable.Table
	// primaryKeyRewrites counts ALTER TABLE ADD PRIMARY KEY statements that
	// rebuilt a populated table's storage under the new key; see
	// (*conn).PrimaryKeyRewrites.
	primaryKeyRewrites atomic.Uint64
	closed             bool
	closedAtomic       atomic.Bool
	closeDone          bool
	// txnLog is the caller-owned decision log for multi-table commits. Initial
	// recovery opens the complete hidden+user table set as one private
	// phase before this handle becomes reachable.
	txnLog *durable.TxnLog
	// stagedFailure fails every statement after a staged transaction whose
	// decision is durable could not be fully applied in this process. Reopen
	// rolls it forward.
	stagedFailure atomic.Pointer[error]
	// checkpointGroup exclusively owns the hidden replicated-state table,
	// its sole user table, and txnLog after replicated apply activation.
	// It is recovered before any table becomes reachable and gracefully
	// checkpointed before table/TxnLog close.
	checkpointGroup *durable.CheckpointGroup
	// replicatedSeedRecovery authorizes only the exact child-stage reopen path
	// to inspect a missing certificate beside a clean staged user image.
	// replicatedSeedPending keeps that image non-serving until a sealed stage
	// proves the seed and installs its exact immutable snapshot base through the
	// group-owned same-index transition.
	replicatedSeedRecovery bool
	replicatedSeedPending  bool
	// Snapshot recovery can include imported hidden rows before certification,
	// but must reject ordinary initialized checkpoints before replay begins.
	replicatedSnapshotRecovery bool
	// txnLimits is the driver's normalized cross-table commit bound, matching
	// durable's package defaults. UpdateTables is fail-closed at zero.
	txnLimits durable.TxnLimits
	// cluster is the optional local-cluster routing state attached by the
	// OpenCluster facade. It is nil for the default single-store driver, whose
	// write path is unchanged.
	cluster *clusterRouting
	// layoutEpoch changes whenever a retained table, view, or index layout
	// publication can affect prepared dependency identity. Published atomically
	// under mu via copy-on-publish so lock-free readers (LayoutCurrent,
	// ReusableForParse, READ COMMITTED beginTx) can load it without db.mu.
	layoutEpoch atomic.Pointer[catalogLayoutEpoch]
	// rbac holds the immutable copy-on-write flattened privilege snapshot for
	// lock-free O(1), 0-alloc RBAC enforcement on hot read/write paths.
	rbac atomic.Pointer[rbacSnapshot]
	// rowLocks coordinates explicit SELECT ... FOR UPDATE / FOR SHARE row locks
	// across concurrent transactions with clean release on COMMIT/ROLLBACK.
	rowLocks rowLockTable
	// servingClaim is an in-process exclusion guard for one shard service over
	// this writer-owning catalog. Its coordinates are also checked against the
	// durable ShardStoreFence before the pointer is installed.
	servingClaim *ShardStoreServingClaim
	// replicatedApplyTable is the catalog-owned, non-SQL-visible system
	// target paired atomically with the sole replicated user table. It is
	// opened through txnDecisions and closed before txnLog, exactly like catalog
	// tables, but never enters the SQL namespace or layout epoch.
	replicatedApplyFile    *os.File
	replicatedApplyTable   *durable.Table
	replicatedCaptureFile  *os.File
	replicatedCaptureTable *durable.Table
	// replicatedRelationDirectory lists the relations metadata-only manifest
	// steps added (durable, replica-local); replicatedRelations are the ones
	// whose storage is open, in the order the steps added them.
	replicatedRelationDirectory []replicatedAddedRelation
	replicatedRelations         []replicatedOpenRelation
	replicatedApplyClaim        *ReplicatedApply
	// replicatedChildStageClaim exclusively owns the sole user table
	// while a certified split child is received and converted in place into
	// replicated apply. It is never a SQL or serving capability.
	replicatedChildStageClaim *ReplicatedChildStage
	// replicatedSnapshotStageClaim exclusively owns the hidden target and
	// sole user relation while a certified RF learner snapshot is materialized.
	// It grants neither SQL sessions nor serving authority.
	replicatedSnapshotStageClaim *ReplicatedSnapshotStage
	// replicatedRestoreStageClaim exclusively owns fresh relation files while
	// an authenticated source artifact is imported without source authority.
	replicatedRestoreStageClaim *ReplicatedRestoreStage
	// schemaTransition is populated only by the explicit post-Raft catalog-CAS
	// recovery opener. It authorizes target checkpoint membership selection and
	// exact target-machine replay before any serving claim can be minted.
	schemaTransition          []byte
	schemaMembershipSelected  bool
	schemaMembership          durable.CheckpointMembershipWitness
	schemaCheckpointAuthority [32]byte
	schemaAuthorization       [32]byte
	schemaCatalogCAS          [32]byte
	schemaSourceRecovery      *driverSourceRecovery
	// distributedTxnTable is the raw-ID keyed, SQL-invisible target
	// state joined atomically with user-table publication. The larger staged
	// mutation remains in the append-only transaction journal.
	distributedTxnFile  *os.File
	distributedTxnTable *durable.Table
	extensions          *ext.Manager
	wasmFuncs           *wasmFuncRegistry
	hnsw                *hnswRegistry
	rangeIdx            *rangeRegistry
	trgmIdx             *trgmRegistry
	sparseIdx           *sparseRegistry
	pgftsIdx            *pgftsRegistry
	tableSchemaRevSeq   uint64
}

func (d *database) nextTableSchemaRevLocked() uint64 {
	d.tableSchemaRevSeq++
	return d.tableSchemaRevSeq
}

func (d *database) advanceLayoutEpochLocked() {
	for _, t := range d.tables {
		if t != nil && t.meta != nil {
			t.meta.invalidateCompiledConstraints()
			t.meta.refreshCaps()
		}
	}
	d.layoutEpoch.Store(newCatalogLayoutEpochWithGraphs(d.tables, d.catalog.Views, d.catalog.PropertyGraphs, d.propertyGraphs))
}
