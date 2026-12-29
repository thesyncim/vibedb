package driver

import (
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// defaultSQLMaxBatchDocuments sets the default durable WriteBatch document
// bound for non-replicated SQL tables so 256-row multi-row INSERT batches
// commit directly without spilling to .txspill.
const defaultSQLMaxBatchDocuments = 256

func (t *table) durableOptions() durable.Options {
	options := durable.Options{
		Table: store.Options{Schema: t.schema},
		// SQL acknowledges a mutation only after its recovery record or root is
		// durable. Replacement rebuilds use bounded WriteBatch chunks under this
		// same contract; batching changes barrier count, not durability semantics.
		Durability:                 durable.DurabilitySync,
		MaxBatchDocuments:          defaultSQLMaxBatchDocuments,
		SealedRecoveryJournalBytes: t.meta.SealedRecoveryJournalBytes,
		PortableSealedCapacity:     t.meta.SealedRecoveryJournalBytes != 0,
	}
	if t.meta != nil && t.meta.SealedRecoveryJournalBytes == ReplicatedUserRecoveryJournalBytes {
		options.MaxBatchDocuments = replicatedMaxDistinctMutations
		options.MaxBatchBytes = replicatedMaxBatchBytes
	}
	if t.meta != nil && t.meta.Columnar {
		options.ColumnarCols = t.columnarCols
		return options
	}
	for _, index := range t.meta.Indexes {
		definition := store.IndexDefinition{
			Name: index.Name, Paths: append([]string(nil), index.Paths...), Unique: index.Unique,
		}
		// The SQL catalog is the only record of a catalog-only USING tin
		// declaration; dropping the method here would materialize it as an
		// exact index — silent corruption, not a fallback.
		if index.Method == indexMethodTin {
			definition.Kind = store.IndexTin
		}
		options.Indexes = append(options.Indexes, definition)
	}
	return options
}

// defaultDriverTxnLimits mirrors durable's package defaults for Database.Update.
// The numbers are pinned here because UpdateTables is fail-closed at zero
// and does not substitute defaults for caller-owned catalogs.
func defaultDriverTxnLimits() durable.TxnLimits {
	const defaultBatchValueBytes = 16 << 20
	return durable.TxnLimits{
		MaxTables:    16,
		MaxDocuments: 4 * store.MaxChunkDocuments,
		MaxBytes:     4 * (int64(store.MaxChunkDocuments)*256 + defaultBatchValueBytes),
	}
}

func (t *table) syncIndexMeta() (bool, error) {
	if t == nil || t.collection == nil {
		return false, nil
	}
	snapshot, err := t.collection.Snapshot()
	if err != nil {
		return false, err
	}
	infos := snapshot.AppendIndexes(nil)
	if err := snapshot.Close(); err != nil {
		return false, err
	}
	next := make([]indexMeta, len(infos))
	for i := range infos {
		next[i].Name = infos[i].Name
		next[i].Paths = append(
			[]string(nil), infos[i].Columns[:infos[i].ColumnCount]...,
		)
		next[i].Unique = infos[i].Unique
		if infos[i].Kind == store.IndexTin {
			next[i].Method = indexMethodTin
		}
	}
	if len(next) == len(t.meta.Indexes) {
		equal := true
		for i := range next {
			if next[i].Name != t.meta.Indexes[i].Name ||
				!slices.Equal(next[i].Paths, t.meta.Indexes[i].Paths) ||
				next[i].Unique != t.meta.Indexes[i].Unique ||
				next[i].Method != t.meta.Indexes[i].Method {
				equal = false
				break
			}
		}
		if equal {
			return false, nil
		}
	}
	t.meta.Indexes = next
	return true, nil
}

func (meta *schemaMeta) compile() (*store.Schema, error) {
	if meta == nil {
		return nil, nil
	}
	definition := store.SchemaDefinition{
		Root:   store.SchemaType(meta.Root),
		Fields: make([]store.SchemaField, len(meta.Fields)),
	}
	for i, field := range meta.Fields {
		definition.Fields[i] = store.SchemaField{
			Path: field.Path, Types: store.SchemaType(field.Types),
			Required: field.Required,
		}
	}
	return store.CompileSchema(definition)
}

func schemaMetaFrom(schema *store.Schema) *schemaMeta {
	if schema == nil {
		return nil
	}
	definition := schema.Definition()
	meta := &schemaMeta{
		Root:   uint16(definition.Root),
		Fields: make([]schemaFieldMeta, len(definition.Fields)),
	}
	for i, field := range definition.Fields {
		meta.Fields[i] = schemaFieldMeta{
			Path: field.Path, Types: uint16(field.Types),
			Required: field.Required,
		}
	}
	return meta
}

func validatePrimarySchema(primaryKey string, schema *store.Schema) error {
	if isSyntheticRowID(primaryKey) {
		return nil
	}
	if schema == nil {
		// Schema-free JSON tables still have a driver-owned physical primary
		// key. documentKey validates that the pointer exists and resolves to a
		// scalar on every mutation; a durable document schema is optional.
		return nil
	}
	definition := schema.Definition()
	if definition.Root != store.SchemaObject {
		return fmt.Errorf("schema root is %s, want object", definition.Root)
	}
	const scalarTypes = store.SchemaBool | store.SchemaNumber |
		store.SchemaInteger | store.SchemaString
	for _, field := range definition.Fields {
		if field.Path != primaryKey {
			continue
		}
		if !field.Required {
			return fmt.Errorf("schema path %q is not required", primaryKey)
		}
		if field.Types == 0 || field.Types&^scalarTypes != 0 {
			return fmt.Errorf(
				"schema path %q has non-scalar type set %s",
				primaryKey, field.Types)
		}
		return nil
	}
	return fmt.Errorf("schema does not constrain primary-key path %q", primaryKey)
}

// tablePath returns the cataloged storage incarnation. An absent table has no
// current storage path; current catalogs never derive storage identity from a
// SQL name.
func (d *database) tablePath(name string) string {
	if meta := d.catalog.Tables.get(name); meta != nil {
		return d.tablePathForMeta(meta)
	}
	return ""
}

func validateCatalogTableName(name string) error {
	switch {
	case name == "":
		return errors.New("table name is empty")
	case !utf8.ValidString(name):
		return errors.New("table name must be valid UTF-8")
	case len(name) > maxCatalogTableNameBytes:
		return fmt.Errorf(
			"table name is %d bytes, maximum is %d",
			len(name), maxCatalogTableNameBytes)
	default:
		return nil
	}
}

func validateCatalogViewMeta(name string, meta *viewMeta) error {
	if err := validateCatalogTableName(name); err != nil {
		return fmt.Errorf("vibedb: SQL catalog view name %q: %w", name, err)
	}
	if meta == nil {
		return fmt.Errorf("vibedb: SQL catalog view %q has null metadata", name)
	}
	if meta.Query == "" {
		return fmt.Errorf("vibedb: SQL catalog view %q has an empty query", name)
	}
	if !utf8.ValidString(meta.Query) {
		return fmt.Errorf("vibedb: SQL catalog view %q query is not valid UTF-8", name)
	}
	if len(meta.Query) > maxCatalogViewQueryBytes {
		return fmt.Errorf(
			"vibedb: SQL catalog view %q query is %d bytes, maximum is %d",
			name, len(meta.Query), maxCatalogViewQueryBytes,
		)
	}
	if len(meta.Columns) > maxCatalogViewColumns || len(meta.Outputs) > maxCatalogViewColumns {
		return fmt.Errorf(
			"vibedb: SQL catalog view %q exceeds the %d-column bound",
			name, maxCatalogViewColumns,
		)
	}
	if len(meta.Outputs) == 0 {
		return fmt.Errorf("vibedb: SQL catalog view %q has no outputs", name)
	}
	if len(meta.Columns) > len(meta.Outputs) {
		return fmt.Errorf(
			"vibedb: SQL catalog view %q has %d aliases for %d outputs",
			name, len(meta.Columns), len(meta.Outputs),
		)
	}
	if err := validateCatalogViewNames(name, "column", meta.Columns, false); err != nil {
		return err
	}
	if err := validateCatalogViewNames(name, "output", meta.Outputs, false); err != nil {
		return err
	}
	if len(meta.ViewDependencies) > maxCatalogViewDependencies ||
		len(meta.TableDependencies) > maxCatalogViewDependencies {
		return fmt.Errorf(
			"vibedb: SQL catalog view %q exceeds the %d-dependency bound",
			name, maxCatalogViewDependencies,
		)
	}
	if err := validateCatalogViewNames(
		name, "view dependency", meta.ViewDependencies, true,
	); err != nil {
		return err
	}
	return validateCatalogViewNames(
		name, "table dependency", meta.TableDependencies, true,
	)
}

func validateCatalogViewNames(
	view string,
	kind string,
	names []string,
	allowView bool,
) error {
	for i, name := range names {
		if err := validateCatalogTableName(name); err != nil {
			return fmt.Errorf(
				"vibedb: SQL catalog view %q %s %q: %w",
				view, kind, name, err,
			)
		}
		if allowView && name == view {
			return fmt.Errorf(
				"vibedb: SQL catalog view %q depends on itself", view,
			)
		}
		for previous := 0; previous < i; previous++ {
			if names[previous] == name {
				return fmt.Errorf(
					"vibedb: SQL catalog view %q repeats %s %q",
					view, kind, name,
				)
			}
		}
	}
	return nil
}

// checkCatalogSize computes a conservative upper bound for canonical encoding
// without allocating. The fixed allowances cover field names, punctuation,
// booleans/numbers, newlines, and indentation at each structural level;
// encodedJSONStringBytes conservatively accounts for JSON string escaping.
func checkCatalogSize(catalog catalogFile) error {
	_, err := catalogSizeUpperBound(catalog)
	return err
}

func catalogSizeUpperBound(catalog catalogFile) (int, error) {
	if err := validateCatalogSizePreconditions(catalog); err != nil {
		return maxCatalogBytes + 1, err
	}
	size := 256 + integrityEnvelopeHeaderBytes
	add := func(part int) bool {
		if part < 0 || part > maxCatalogBytes-size {
			size = maxCatalogBytes + 1
			return false
		}
		size += part
		return true
	}
	if err := addCatalogIdentitySize(catalog, add); err != nil {
		return size, err
	}
	for name, meta := range catalog.Tables.all {
		if err := addTableMetaSize(name, meta, add); err != nil {
			return size, err
		}
	}
	if err := addCatalogObjectsSize(catalog, add); err != nil {
		return size, err
	}
	return size, nil
}

func validateCatalogSizePreconditions(catalog catalogFile) error {
	shardStore, err := catalog.getShardStoreErr()
	if err != nil {
		return fmt.Errorf("vibedb: invalid shard store identity: %w", err)
	}
	if shardStore != nil {
		if err := validateShardStoreIdentity(*shardStore); err != nil {
			return fmt.Errorf("vibedb: invalid shard store identity: %w", err)
		}
	}
	shardStoreFence, err := catalog.getShardStoreFenceErr()
	if err != nil {
		return fmt.Errorf("vibedb: invalid shard store fence: %w", err)
	}
	if shardStoreFence != nil {
		if shardStore == nil {
			return errors.New("vibedb: shard store fence requires a shard store identity")
		}
		if err := validateShardStoreFence(*shardStoreFence); err != nil {
			return fmt.Errorf("vibedb: invalid shard store fence: %w", err)
		}
	}
	if err := validateReplicatedCatalog(catalog); err != nil {
		return fmt.Errorf("vibedb: invalid replicated shard store identity: %w", err)
	}
	if err := checkCatalogTableCount(catalog.Tables.len()); err != nil {
		return err
	}
	if err := checkCatalogViewCount(catalog.Views.len()); err != nil {
		return err
	}
	if err := checkCatalogPropertyGraphCount(catalog.PropertyGraphs.len()); err != nil {
		return err
	}
	if err := checkCatalogSequenceCount(catalog.Sequences.len()); err != nil {
		return err
	}
	return checkCatalogRoleCount(catalog.Roles.len())
}

func addCatalogIdentitySize(catalog catalogFile, add func(int) bool) error {
	shardStore := catalog.getShardStore()
	shardStoreFence := catalog.getShardStoreFence()
	replicatedShardStore := catalog.getReplicatedShardStore()
	replicatedApply := catalog.getReplicatedApply()
	replicatedChildApply := catalog.getReplicatedChildApply()
	if shardStore != nil {
		if !add(encodedJSONStringBytes(string(shardStore.Distribution)) +
			encodedJSONStringBytes(string(shardStore.Shard)) + 512) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
	}
	if shardStoreFence != nil && !add(256) {
		return catalogSizeError(maxCatalogBytes + 1)
	}
	if replicatedShardStore != nil {
		r := replicatedShardStore
		relationBytes := 0
		for ordinal := 0; ordinal < int(r.RelationCount); ordinal++ {
			relation := r.Relations[ordinal]
			part := encodedJSONStringBytes(relation.Table) +
				encodedJSONStringBytes(relation.Storage) + 1024
			if part < 0 || relationBytes > maxCatalogBytes-part {
				relationBytes = maxCatalogBytes + 1
				break
			}
			relationBytes += part
		}
		primaryKeyBytes := 16
		for _, pk := range r.UserPrimaryKeys {
			primaryKeyBytes += encodedJSONStringBytes(pk) + 4
		}
		if !add(encodedJSONStringBytes(r.Binding.Distribution) +
			encodedJSONStringBytes(r.Binding.Shard) +
			encodedJSONStringBytes(r.UserTable) +
			encodedJSONStringBytes(r.UserStorage) +
			primaryKeyBytes + relationBytes + 4096) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
	}
	if replicatedApply != nil && !add(replicatedApply.sizeBound()) {
		return catalogSizeError(maxCatalogBytes + 1)
	}
	if replicatedChildApply != nil && !add(replicatedChildApply.sizeBound()) {
		return catalogSizeError(maxCatalogBytes + 1)
	}
	return nil
}

func addStringSliceSize(values []string, perItem int, add func(int) bool) bool {
	for _, value := range values {
		if !add(encodedJSONStringBytes(value) + perItem) {
			return false
		}
	}
	return true
}

func addTableMetaSize(name string, meta *tableMeta, add func(int) bool) error {
	if !add(encodedJSONStringBytes(name) + catalogTableOverhead) {
		return catalogSizeError(maxCatalogBytes + 1)
	}
	if meta == nil {
		return nil
	}
	if !add(encodedJSONStringBytes(meta.PrimaryKey)) ||
		!add(encodedJSONStringBytes(meta.Storage)+32) {
		return catalogSizeError(maxCatalogBytes + 1)
	}
	if meta.Schema != nil {
		if !add(256) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
		for i := range meta.Schema.Fields {
			f := &meta.Schema.Fields[i]
			part := encodedJSONStringBytes(f.Path) + encodedJSONStringBytes(f.DefaultSQL) +
				encodedJSONStringBytes(f.Identity) + encodedJSONStringBytes(f.IdentitySequence) +
				encodedJSONStringBytes(f.GeneratedExpr) + encodedJSONStringBytes(f.SQLType) + 256
			if !add(part) {
				return catalogSizeError(maxCatalogBytes + 1)
			}
		}
	}
	for i := range meta.Indexes {
		index := &meta.Indexes[i]
		part := encodedJSONStringBytes(index.Name) + 256
		if index.Unique {
			part += len(`,"unique":true`)
		}
		if index.Method != "" {
			part += len(`,"method":""`) + len(index.Method)
		}
		if !add(part) || !addStringSliceSize(index.Paths, 64, add) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
	}
	for _, tr := range meta.Triggers {
		if !add(encodedJSONStringBytes(tr.Name) + encodedJSONStringBytes(tr.Function) + encodedJSONStringBytes(tr.Predicate) + encodedJSONStringBytes(tr.Message) + encodedJSONStringBytes(tr.Body) + 64) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
	}
	if !addStringSliceSize(meta.Checks, 32, add) || !addStringSliceSize(meta.CheckNames, 32, add) {
		return catalogSizeError(maxCatalogBytes + 1)
	}
	for i := range meta.ForeignKeys {
		fk := &meta.ForeignKeys[i]
		part := encodedJSONStringBytes(fk.Name) +
			encodedJSONStringBytes(fk.RefTable) +
			encodedJSONStringBytes(fk.OnDelete) +
			encodedJSONStringBytes(fk.OnUpdate) + 256
		if !add(part) || !addStringSliceSize(fk.Columns, 32, add) || !addStringSliceSize(fk.RefColumns, 32, add) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
	}
	if mv := meta.MaterializedView; mv != nil {
		if !add(encodedJSONStringBytes(mv.Query)+256) ||
			!addStringSliceSize(mv.Columns, 32, add) ||
			!addStringSliceSize(mv.Outputs, 32, add) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
	}
	if st := meta.Stats; st != nil {
		if !add(256) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
		for i := range st.Columns {
			col := &st.Columns[i]
			part := encodedJSONStringBytes(col.Name) +
				encodedJSONStringBytes(col.MinJSON) +
				encodedJSONStringBytes(col.MaxJSON) + 256
			if !add(part) {
				return catalogSizeError(maxCatalogBytes + 1)
			}
		}
	}
	if p := meta.Partitioning; p != nil {
		part := encodedJSONStringBytes(p.KeyColumn) +
			encodedJSONStringBytes(p.KeyType) +
			encodedJSONStringBytes(p.DefaultChild) +
			encodedJSONStringBytes(p.Parent) + 256
		for _, s := range p.ClusterBy {
			part += encodedJSONStringBytes(s) + 8
		}
		for _, s := range p.SkipColumns {
			part += encodedJSONStringBytes(s) + 8
		}
		if !add(part) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
		for i := range p.Children {
			ch := &p.Children[i]
			cpart := encodedJSONStringBytes(ch.Name) +
				encodedJSONStringBytes(ch.Lower) +
				encodedJSONStringBytes(ch.Upper) + 128
			if !add(cpart) {
				return catalogSizeError(maxCatalogBytes + 1)
			}
		}
	}
	return nil
}

func addCatalogObjectsSize(catalog catalogFile, add func(int) bool) error {
	for name, meta := range catalog.Views.all {
		if !add(encodedJSONStringBytes(name) + 512) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
		if meta == nil {
			continue
		}
		if !add(encodedJSONStringBytes(meta.Query)+256) ||
			!addStringSliceSize(meta.Columns, 32, add) ||
			!addStringSliceSize(meta.Outputs, 32, add) ||
			!addStringSliceSize(meta.ViewDependencies, 32, add) ||
			!addStringSliceSize(meta.TableDependencies, 32, add) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
	}
	for name, meta := range catalog.PropertyGraphs.all {
		if !add(encodedJSONStringBytes(name) + 256) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
		if meta == nil {
			continue
		}
		part := encodedJSONStringBytes(meta.Vertices) + encodedJSONStringBytes(meta.Edges) +
			encodedJSONStringBytes(meta.VertexKey) + encodedJSONStringBytes(meta.EdgeKey) +
			encodedJSONStringBytes(meta.Source) + encodedJSONStringBytes(meta.Target) +
			encodedJSONStringBytes(meta.EdgeAlias) + encodedJSONStringBytes(meta.EdgeWhere) + 256
		if !add(part) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
	}
	if !add(settingsCatalogSizeBound(catalog.Settings)) {
		return catalogSizeError(maxCatalogBytes + 1)
	}
	for name, meta := range catalog.Sequences.all {
		if !add(encodedJSONStringBytes(name) + 512) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
		if meta != nil && !add(encodedJSONStringBytes(meta.OwnerTable)+encodedJSONStringBytes(meta.OwnerColumn)+256) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
	}
	for name, meta := range catalog.Roles.all {
		if !add(encodedJSONStringBytes(name) + 512) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
		if meta == nil {
			continue
		}
		if !add(encodedJSONStringBytes(meta.PasswordHash)+encodedJSONStringBytes(meta.ValidUntil)) ||
			!addStringSliceSize(meta.InRoles, 32, add) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
	}
	for role, tableGrants := range catalog.Grants.all {
		if !add(encodedJSONStringBytes(role) + 64) {
			return catalogSizeError(maxCatalogBytes + 1)
		}
		for tbl := range tableGrants.all {
			if !add(encodedJSONStringBytes(tbl) + 32) {
				return catalogSizeError(maxCatalogBytes + 1)
			}
		}
	}
	return nil
}

func (apply *replicatedApplyMeta) sizeBound() int {
	placementBytes := 16
	for _, sk := range apply.Placement.ShardKeys {
		placementBytes += encodedJSONStringBytes(sk) + 4
	}
	return encodedJSONStringBytes(apply.Storage) +
		encodedJSONStringBytes(apply.CaptureStorage) + placementBytes + 3072
}

func checkCatalogBound(count, maximum int, sentinel error, kind string) error {
	if count <= maximum {
		return nil
	}
	return fmt.Errorf("%w: catalog has %d %s, maximum is %d", sentinel, count, kind, maximum)
}

func checkCatalogRoleCount(roles int) error {
	return checkCatalogBound(roles, maxCatalogRoles, ErrTooManyRoles, "roles")
}

func checkCatalogSequenceCount(sequences int) error {
	return checkCatalogBound(sequences, maxCatalogSequences, ErrTooManySequences, "sequences")
}

func checkCatalogTableCount(tables int) error {
	return checkCatalogBound(tables, maxCatalogTables, ErrTooManyTables, "tables")
}

func checkCatalogViewCount(views int) error {
	return checkCatalogBound(views, maxCatalogViews, ErrTooManyViews, "views")
}

func catalogSizeError(estimated int) error {
	return fmt.Errorf(
		"%w: prospective encoded upper bound exceeds %d bytes (at least %d)",
		ErrCatalogTooLarge, maxCatalogBytes, estimated,
	)
}

func encodedJSONStringBytes(value string) int {
	size := 2 // surrounding quotes
	for len(value) != 0 {
		r, width := utf8.DecodeRuneInString(value)
		switch {
		case r == utf8.RuneError && width == 1:
			size += 6 // canonical encoding replaces invalid UTF-8 with \ufffd
		case r == '"' || r == '\\':
			size += 2
		case r == '\b' || r == '\f' || r == '\n' || r == '\r' || r == '\t':
			size += 2
		case r < 0x20 || r == '<' || r == '>' || r == '&' ||
			r == '\u2028' || r == '\u2029':
			size += 6
		default:
			size += width
		}
		value = value[width:]
	}
	return size
}
