package driver

import (
	"context"
	"os"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibegraph/graphwalk"
	"github.com/thesyncim/vibejson"
)

// TableMetaOps exposes the schema, constraint, and trigger mutation helpers on
// *tableMeta needed by clusterdriver schema/DDL workflows without leaking
// unexported *tableMeta methods across the package boundary.
type TableMetaOps interface {
	TableMetaHost
	Meta() *tableMeta
	Clone() *tableMeta
	PrimaryKeyPointers() []string
	AddCheckConstraint(name, checkSQL string)
	RenameCheckConstraint(oldName, newName string) bool
	DropForeignKeyOrCheck(name string) bool
	HasConstraintName(cname string) bool
	InvalidateCompiledConstraints()
	CompiledConstraintsFor() *compiledTableConstraints
	ValidateRowChecks(document []byte, fireTriggers bool, env ExprEnv) error
	ValidateRowChecksDetailed(document []byte, fireTriggers bool, env ExprEnv) (failedSQL string, compileErr bool, runErr error, violated bool)
	ValidateRules() error
	HasTriggerActions() bool
	AddReplicatedTrigger(tr TriggerInfo) error
	BindReplicatedTriggers() error
	ValidateReplicatedTriggers() error
	TypedInputReadsClock() bool
	ColumnReferencedByGenerated(colPath string) string
	CheckGeneratedColumnDependency(tableName, colPath, verb string) error
	MutableDefaultField(alt *sqlast.AlterTableStmt, fallbackPath, verb string) (*schemaFieldMeta, string, error)
	CompileAddedColumnSchema(field store.SchemaField, ifNotExists bool) (*store.Schema, bool, error)
	CompileDropColumnSchema(path string, ifExists bool) (*store.Schema, bool, error)
	CompileRenameColumnSchema(oldPath, newPath string) (*store.Schema, bool, error)
	CompileSetNullabilitySchema(path string, notNull bool) (*store.Schema, bool, error)
	CompileSetTypeSchema(path string, newTypes store.SchemaType) (*store.Schema, bool, error)
}

// AsTableMetaOps wraps meta in a TableMetaOps adapter. Returns nil when meta is nil.
func AsTableMetaOps(meta *tableMeta) TableMetaOps {
	if meta == nil {
		return nil
	}
	return tableMetaOps{tableMetaHost: tableMetaHost{m: meta}}
}

type tableMetaOps struct {
	tableMetaHost
}

func (h tableMetaOps) Meta() *tableMeta                       { return h.m }
func (h tableMetaOps) Clone() *tableMeta                      { return h.m.clone() }
func (h tableMetaOps) PrimaryKeyPointers() []string           { return h.m.primaryKeyPointers() }
func (h tableMetaOps) AddCheckConstraint(n, sql string)       { h.m.addCheckConstraint(n, sql) }
func (h tableMetaOps) RenameCheckConstraint(o, n string) bool { return h.m.renameCheckConstraint(o, n) }
func (h tableMetaOps) DropForeignKeyOrCheck(n string) bool    { return h.m.dropForeignKeyOrCheck(n) }
func (h tableMetaOps) HasConstraintName(n string) bool        { return h.m.hasConstraintName(n) }
func (h tableMetaOps) InvalidateCompiledConstraints()         { h.m.invalidateCompiledConstraints() }
func (h tableMetaOps) CompiledConstraintsFor() *compiledTableConstraints {
	return h.m.compiledConstraintsFor()
}
func (h tableMetaOps) ValidateRowChecks(doc []byte, fire bool, env ExprEnv) error {
	return h.m.validateRowChecks(doc, fire, env)
}
func (h tableMetaOps) ValidateRowChecksDetailed(doc []byte, fire bool, env ExprEnv) (string, bool, error, bool) {
	if h.m == nil || len(h.m.Checks)+len(h.m.Triggers) == 0 {
		return "", false, nil, false
	}
	cc := h.m.compiledConstraintsFor()
	if cc == nil || len(cc.checks) == 0 {
		return "", false, nil, false
	}
	first := 0
	if !fire {
		first = len(h.m.Triggers)
	}
	for i := first; i < len(cc.checks); i++ {
		if i < len(h.m.Triggers) && h.m.Triggers[i].special() {
			continue
		}
		check := &cc.checks[i]
		if check.runner.compileErr != nil {
			return check.sql, true, nil, false
		}
		r, err := check.runner.acquire()
		if err != nil {
			return check.sql, true, err, false
		}
		r.rawSrc.Bind(doc)
		env.bind(&r.exec.Options)
		violated, runErr := r.stmt.SelectsRow(&r.exec, &r.rawSrc)
		check.runner.release(r)
		if runErr != nil {
			return check.sql, false, runErr, false
		}
		if violated {
			return check.sql, false, nil, true
		}
	}
	return "", false, nil, false
}
func (h tableMetaOps) ValidateRules() error                      { return h.m.validateRules() }
func (h tableMetaOps) HasTriggerActions() bool                   { return h.m.hasTriggerActions() }
func (h tableMetaOps) AddReplicatedTrigger(tr TriggerInfo) error { return h.m.addReplicatedTrigger(tr) }
func (h tableMetaOps) BindReplicatedTriggers() error             { return h.m.bindReplicatedTriggers() }
func (h tableMetaOps) ValidateReplicatedTriggers() error         { return h.m.validateReplicatedTriggers() }
func (h tableMetaOps) TypedInputReadsClock() bool                { return h.m.typedInputReadsClock() }
func (h tableMetaOps) ColumnReferencedByGenerated(colPath string) string {
	return h.m.columnReferencedByGenerated(colPath)
}
func (h tableMetaOps) CheckGeneratedColumnDependency(tableName, colPath, verb string) error {
	return h.m.checkGeneratedColumnDependency(tableName, colPath, verb)
}
func (h tableMetaOps) MutableDefaultField(alt *sqlast.AlterTableStmt, fallbackPath, verb string) (*schemaFieldMeta, string, error) {
	return h.m.mutableDefaultField(alt, fallbackPath, verb)
}
func (h tableMetaOps) CompileAddedColumnSchema(field store.SchemaField, ifNotExists bool) (*store.Schema, bool, error) {
	return h.m.compileAddedColumnSchema(field, ifNotExists)
}
func (h tableMetaOps) CompileDropColumnSchema(path string, ifExists bool) (*store.Schema, bool, error) {
	return h.m.compileDropColumnSchema(path, ifExists)
}
func (h tableMetaOps) CompileRenameColumnSchema(oldPath, newPath string) (*store.Schema, bool, error) {
	return h.m.compileRenameColumnSchema(oldPath, newPath)
}
func (h tableMetaOps) CompileSetNullabilitySchema(path string, notNull bool) (*store.Schema, bool, error) {
	return h.m.compileSetNullabilitySchema(path, notNull)
}
func (h tableMetaOps) CompileSetTypeSchema(path string, newTypes store.SchemaType) (*store.Schema, bool, error) {
	return h.m.compileSetTypeSchema(path, newTypes)
}

// SchemaMetaFields returns the declared schema fields of meta.
func SchemaMetaFields(meta *schemaMeta) []store.SchemaField {
	if meta == nil {
		return nil
	}
	return meta.fields()
}

// Exported accessors on core schema, constraint, partition, and DDL transform types.
func (m *schemaMeta) ReplicatedDigest() [32]byte       { return m.replicatedDigest() }
func (m *tableMeta) ReplicatedDigest() [32]byte        { return m.replicatedDigest() }
func (m *tableMeta) ValidateReplicatedTriggers() error { return m.validateReplicatedTriggers() }
func (t ImageTable) Meta() *tableMeta                  { return t.meta }
func (p *tablePartitionMeta) IsParent() bool           { return p.isParent() }
func (env ExprEnv) Bind(o *query.ExecOptions)          { env.bind(o) }

func (c *ClusterTableConstraints) Meta() *tableMeta {
	if c == nil {
		return nil
	}
	return c.meta
}

func (c *ClusterTableConstraints) FKs() []ClusterForeignKey {
	if c == nil {
		return nil
	}
	return c.fks
}

func NewClusterTableConstraintsFromMeta(meta *tableMeta) *ClusterTableConstraints {
	return &ClusterTableConstraints{meta: meta}
}

func (m *tableMeta) HasAfterTriggers() bool { return m.hasAfterTriggers() }

func (t *schemaDDLTransform) Truncate() bool                    { return t != nil && t.truncate }
func (t *schemaDDLTransform) SetTruncate(v bool)                { t.truncate = v }
func (t *schemaDDLTransform) Seal() bool                        { return t != nil && t.seal }
func (t *schemaDDLTransform) SetSeal(v bool)                    { t.seal = v }
func (t *schemaDDLTransform) DropKey() string                   { return t.dropKey }
func (t *schemaDDLTransform) SetDropKey(v string)               { t.dropKey = v }
func (t *schemaDDLTransform) AddDefaultKey() string             { return t.addDefaultKey }
func (t *schemaDDLTransform) SetAddDefaultKey(v string)         { t.addDefaultKey = v }
func (t *schemaDDLTransform) AddDefaultVal() []byte             { return t.addDefaultVal }
func (t *schemaDDLTransform) SetAddDefaultVal(v []byte)         { t.addDefaultVal = v }
func (t *schemaDDLTransform) RenameOldKey() string              { return t.renameOldKey }
func (t *schemaDDLTransform) SetRenameOldKey(v string)          { t.renameOldKey = v }
func (t *schemaDDLTransform) RenameNewKey() string              { return t.renameNewKey }
func (t *schemaDDLTransform) SetRenameNewKey(v string)          { t.renameNewKey = v }
func (t *schemaDDLTransform) TypeConv() *AlterTypeConverter     { return t.typeConv }
func (t *schemaDDLTransform) SetTypeConv(v *AlterTypeConverter) { t.typeConv = v }
func (t *schemaDDLTransform) ExpirePartitions() bool            { return t != nil && t.expirePartitions }
func (t *schemaDDLTransform) SetExpirePartitions(v bool)        { t.expirePartitions = v }
func (t *schemaDDLTransform) Close()                            { t.close() }
func (t *schemaDDLTransform) PrepareExpireTransform(pm *tablePartitionMeta, expireBefore *sqlast.Operand) error {
	return t.prepareExpireTransform(pm, expireBefore)
}
func (t *schemaDDLTransform) ShouldExpireDocument(doc []byte) (bool, error) {
	return t.shouldExpireDocument(doc)
}
func (t *schemaDDLTransform) CopyDocument(value []byte, maxBytes int) ([]byte, error) {
	return t.copyDocument(value, maxBytes)
}

// Immutable catalog and protocol constants mirrored for clusterdriver.
const (
	CatalogVersion                  = catalogVersion
	MaxCatalogBytes                 = maxCatalogBytes
	IndexMethodTin                  = indexMethodTin
	ClusterDefaultVirtualBucketBits = clusterDefaultVirtualBucketBits
	ClusterCurrentTupleVersion      = clusterCurrentTupleVersion
	ClusterNativeMapperVersion      = clusterNativeMapperVersion
	ClusterMaxRelationsPerBundle    = clusterMaxRelationsPerBundle
)

// Exported sentinel errors shared with clusterdriver.
var (
	ErrTriggerDependency = errTriggerDependency
	ErrGraphProjection   = errGraphProjection
	ErrGraphID           = errGraphID
	ErrGraphWeight       = errGraphWeight
	ErrGraphEdgeID       = errGraphEdgeID
)

// Exported schema/catalog core aliases used by clusterdriver DDL and staging paths.
type (
	TableMeta          = tableMeta
	SchemaMeta         = schemaMeta
	SchemaFieldMeta    = schemaFieldMeta
	IndexMeta          = indexMeta
	CatalogFile        = catalogFile
	CatalogFileVibe    = catalogFileVibe
	SchemaDDLTransform = schemaDDLTransform
	GraphPredicate     = graphPredicate
)

// AppendCatalogHostJSON encodes catalog's underlying catalogFile as JSON.
func AppendCatalogHostJSON(dst []byte, catalog CatalogHost) ([]byte, error) {
	ch, ok := catalog.(catalogHost)
	if !ok || ch.c == nil {
		return dst, ErrCatalogCorrupt
	}
	return appendCatalogJSON(dst, *ch.c)
}

// CatalogHostSizeUpperBound returns the JSON encoding size upper bound for catalog.
func CatalogHostSizeUpperBound(catalog CatalogHost) (int, error) {
	ch, ok := catalog.(catalogHost)
	if !ok || ch.c == nil {
		return 0, ErrCatalogCorrupt
	}
	return catalogSizeUpperBound(*ch.c)
}

// DecodeCatalogHostJSON decodes JSON catalog bytes into a new CatalogFile.
func DecodeCatalogHostJSON(data []byte) (*CatalogFile, error) {
	var decoded catalogFileVibe
	if err := decodeCatalogJSON(data, &decoded); err != nil {
		return nil, err
	}
	c := catalogFile(decoded)
	return &c, nil
}

// SchemaReplicatedDigest computes the canonical replicated digest for schema.
func SchemaReplicatedDigest(schema *store.Schema) [32]byte {
	return schemaMetaFrom(schema).replicatedDigest()
}

// ValidateUpsertConflictActionForSchema validates an ON CONFLICT action against schema.
func ValidateUpsertConflictActionForSchema(table, targetRelation string, schema *store.Schema, action *sqlast.InsertConflictUpdate) error {
	meta := &tableMeta{Schema: schemaMetaFrom(schema)}
	return validateUpsertConflictAction(table, targetRelation, meta, action)
}

// PrepareAlteredSchema prepares schema metadata copied from prev for an altered schema.
func PrepareAlteredSchema(prev *SchemaMeta, schema *store.Schema) *SchemaMeta {
	return prev.prepareAltered(schema)
}

// FindSchemaField looks up path in m.
func FindSchemaField(m *SchemaMeta, path string) (SchemaFieldMeta, bool) {
	return m.findField(path)
}

// CopySchemaColumnMetadata copies src metadata onto path in m.
func CopySchemaColumnMetadata(m *SchemaMeta, path string, src SchemaFieldMeta) bool {
	return m.copyColumnMetadata(path, src)
}

// SetSchemaColumnTypeMeta sets exactNumeric and sqlType metadata for path in m.
func SetSchemaColumnTypeMeta(m *SchemaMeta, path string, exactNumeric bool, sqlType string) {
	m.setColumnTypeMeta(path, exactNumeric, sqlType)
}

// CatalogEnvelopeMagic returns a copy of the catalog integrity envelope magic bytes.
func CatalogEnvelopeMagic() [integrityEnvelopeMagicBytes]byte { return catalogEnvelopeMagic }

// CatalogCommitMagic returns a copy of the catalog commit envelope magic bytes.
func CatalogCommitMagic() [integrityEnvelopeMagicBytes]byte { return catalogCommitMagic }

// JSONNullBytes returns a copy of the canonical JSON null token bytes.
func JSONNullBytes() []byte { return append([]byte(nil), jsonNullBytes...) }

// Exported schema, catalog, JSON, and validation wrappers for clusterdriver.
func AppendCatalogJSON(dst []byte, catalog catalogFile) ([]byte, error) {
	return appendCatalogJSON(dst, catalog)
}
func DecodeCatalogJSON(data []byte, dst *catalogFileVibe) error {
	return decodeCatalogJSON(data, dst)
}
func CatalogSizeUpperBound(catalog catalogFile) (int, error) {
	return catalogSizeUpperBound(catalog)
}
func ReadCatalogFile(path string) ([]byte, bool, error) { return readCatalogFile(path) }
func ReplaceCatalogFile(from, to string) error          { return replaceCatalogFile(from, to) }
func CanonicalCatalogPath(path string) (string, error)  { return canonicalCatalogPath(path) }
func SyncDirectory(path string) error                   { return syncDirectory(path) }
func CreatePublishableTableTemp(dir, pattern string) (*os.File, error) {
	return createPublishableTableTemp(dir, pattern)
}
func WrapCatalogEnvelope(payload []byte) []byte { return wrapCatalogEnvelope(payload) }
func MarkCatalogField(seen *uint64, index int, kind, name string) error {
	return markCatalogField(seen, index, kind, name)
}
func UnknownCatalogMember(kind, name string) error { return unknownCatalogMember(kind, name) }
func CheckReplicatedValueByteBound(c *vibejson.DecodeCursor, maximum int, message string) error {
	return checkReplicatedValueByteBound(c, maximum, message)
}
func ValidateCatalogTableName(name string) error { return validateCatalogTableName(name) }
func ValidatePrimarySchema(primaryKey string, schema *store.Schema) error {
	return validatePrimarySchema(primaryKey, schema)
}
func SchemaMetaFrom(schema *store.Schema) *schemaMeta { return schemaMetaFrom(schema) }
func TableInfoFromMeta(name string, meta *tableMeta) TableInfo {
	return tableInfoFromMeta(name, meta)
}
func StorageIdentityValid(identity string) bool     { return storageIdentityValid(identity) }
func ValidateStorageIdentity(identity string) error { return validateStorageIdentity(identity) }
func CloneStringSlice(src []string) []string        { return cloneStringSlice(src) }
func EqFoldASCII(a, b string) bool                  { return eqFoldASCII(a, b) }
func HasNonEmptyString(values []string) bool        { return hasNonEmptyString(values) }
func JSONTypeFromStore(t store.SchemaType) sqlast.JSONType {
	return jsonTypeFromStore(t)
}
func ReferentialActionToMeta(a sqlast.ReferentialAction) string { return referentialActionToMeta(a) }
func ValidJSONNumber(value string) bool                         { return validJSONNumber(value) }
func RewriteJSONDocumentRenameColumn(doc []byte, oldKey, newKey string, maxBytes int) ([]byte, error) {
	return rewriteJSONDocumentRenameColumn(doc, oldKey, newKey, maxBytes)
}
func EvalClusterAddedColumnDefault(column *sqlast.ColumnDef, maxBytes int) ([]byte, error) {
	return evalClusterAddedColumnDefault(column, maxBytes)
}
func CompileReplicatedLocalIndex(def store.IndexDefinition) (indexMeta, error) {
	return compileReplicatedLocalIndex(def)
}
func ValidateUpsertConflictAction(table, targetRelation string, meta *tableMeta, action *sqlast.InsertConflictUpdate) error {
	return validateUpsertConflictAction(table, targetRelation, meta, action)
}
func ApplyGeneratedColumns(doc []byte, meta *tableMeta, maxDocBytes int, rejectExplicit bool) ([]byte, error) {
	return applyGeneratedColumns(doc, meta, maxDocBytes, rejectExplicit)
}
func CoerceTypedColumnsAt(doc []byte, meta *tableMeta, maxDocBytes int, now time.Time) ([]byte, error) {
	return coerceTypedColumnsAt(doc, meta, maxDocBytes, now)
}
func AppendDocumentKey(dst, doc []byte, pointer string, primary vibejson.CompiledPointer, maxKeyBytes int) ([]byte, string, error) {
	return appendDocumentKey(dst, doc, pointer, primary, maxKeyBytes)
}
func ValidateDocument(schema *store.Schema, doc []byte, maxDocBytes int, tape *[]vibejson.IndexEntry) error {
	return validateDocument(schema, doc, maxDocBytes, tape)
}
func AppendOrderedScalarFromRaw(dst, raw []byte) ([]byte, bool) {
	return appendOrderedScalarFromRaw(dst, raw)
}
func EncodeAssignmentScalar(operand sqlast.Operand, args []any) ([]byte, error) {
	return encodeAssignmentScalar(operand, args)
}
func MaterializeConflictUpdateWithMeta(stmt *query.DMLStatement, exec *query.Exec, doc, excluded []byte, args []any, maxBytes int, meta *tableMeta, env ExprEnv) ([]byte, bool, error) {
	return materializeConflictUpdateWithMeta(stmt, exec, doc, excluded, args, maxBytes, meta, env)
}
func ReplayClockEnv(clock query.Clock) ExprEnv { return replayClockEnv(clock) }
func FindColumnarColIndex(cols []columnbatch.ColSpec, name string) int {
	return findColumnarColIndex(cols, name)
}
func PrimaryPathsMatchStrings(paths [][]byte, want []string) bool {
	return primaryPathsMatchStrings(paths, want)
}
func PrimaryPathsMatchTable(paths [][]byte, primaryKey string, primaryKeys []string) bool {
	return primaryPathsMatchTable(paths, primaryKey, primaryKeys)
}
func GraphEdgeID(s *store.Schema, col uint16, doc []byte) (int64, error) {
	return graphEdgeID(s, col, doc)
}
func ParseGraphID(raw []byte) (uint32, error) { return parseGraphID(raw) }
func ProjectEdge(s *store.Schema, p graphwalk.Projection, doc []byte) (uint64, bool, error) {
	return projectEdge(s, p, doc)
}
func ValidProjection(s *store.Schema, p graphwalk.Projection) bool { return validProjection(s, p) }
func ContextCheckpoint(ctx context.Context) error                  { return contextCheckpoint(ctx) }
func DriverQueryMemory(options query.ExecOptions) (int64, error)   { return driverQueryMemory(options) }
func DefaultDriverTxnLimits() durable.TxnLimits                    { return defaultDriverTxnLimits() }

var _ TableMetaOps = tableMetaOps{}
