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
		next[i].Paths = append([]string(nil), infos[i].Columns[:infos[i].ColumnCount]...)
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
	fields := make([]store.SchemaField, len(meta.Fields))
	for i, f := range meta.Fields {
		fields[i] = store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required}
	}
	return store.CompileSchema(store.SchemaDefinition{Root: store.SchemaType(meta.Root), Fields: fields})
}

func schemaMetaFrom(schema *store.Schema) *schemaMeta {
	if schema == nil {
		return nil
	}
	def := schema.Definition()
	fields := make([]schemaFieldMeta, len(def.Fields))
	for i, f := range def.Fields {
		fields[i] = schemaFieldMeta{Path: f.Path, Types: uint16(f.Types), Required: f.Required}
	}
	return &schemaMeta{Root: uint16(def.Root), Fields: fields}
}

func validatePrimarySchema(primaryKey string, schema *store.Schema) error {
	if isSyntheticRowID(primaryKey) || schema == nil {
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
			return fmt.Errorf("schema path %q has non-scalar type set %s", primaryKey, field.Types)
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
		return fmt.Errorf("table name is %d bytes, maximum is %d", len(name), maxCatalogTableNameBytes)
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
		return fmt.Errorf("vibedb: SQL catalog view %q query is %d bytes, maximum is %d", name, len(meta.Query), maxCatalogViewQueryBytes)
	}
	if len(meta.Columns) > maxCatalogViewColumns || len(meta.Outputs) > maxCatalogViewColumns {
		return fmt.Errorf("vibedb: SQL catalog view %q exceeds the %d-column bound", name, maxCatalogViewColumns)
	}
	if len(meta.Outputs) == 0 {
		return fmt.Errorf("vibedb: SQL catalog view %q has no outputs", name)
	}
	if len(meta.Columns) > len(meta.Outputs) {
		return fmt.Errorf("vibedb: SQL catalog view %q has %d aliases for %d outputs", name, len(meta.Columns), len(meta.Outputs))
	}
	if err := validateCatalogViewNames(name, "column", meta.Columns, false); err != nil {
		return err
	}
	if err := validateCatalogViewNames(name, "output", meta.Outputs, false); err != nil {
		return err
	}
	if len(meta.ViewDependencies) > maxCatalogViewDependencies || len(meta.TableDependencies) > maxCatalogViewDependencies {
		return fmt.Errorf("vibedb: SQL catalog view %q exceeds the %d-dependency bound", name, maxCatalogViewDependencies)
	}
	if err := validateCatalogViewNames(name, "view dependency", meta.ViewDependencies, true); err != nil {
		return err
	}
	return validateCatalogViewNames(name, "table dependency", meta.TableDependencies, true)
}

func validateCatalogViewNames(view, kind string, names []string, allowView bool) error {
	for i, name := range names {
		if err := validateCatalogTableName(name); err != nil {
			return fmt.Errorf("vibedb: SQL catalog view %q %s %q: %w", view, kind, name, err)
		}
		if allowView && name == view {
			return fmt.Errorf("vibedb: SQL catalog view %q depends on itself", view)
		}
		for previous := 0; previous < i; previous++ {
			if names[previous] == name {
				return fmt.Errorf("vibedb: SQL catalog view %q repeats %s %q", view, kind, name)
			}
		}
	}
	return nil
}

type catalogSizer struct{ size int }

func (s *catalogSizer) add(part int) error {
	if part < 0 || part > maxCatalogBytes-s.size {
		s.size = maxCatalogBytes + 1
		return catalogSizeError(s.size)
	}
	s.size += part
	return nil
}

func (s *catalogSizer) strs(values []string, perItem int) error {
	for _, value := range values {
		if err := s.add(encodedJSONStringBytes(value) + perItem); err != nil {
			return err
		}
	}
	return nil
}

func (s *catalogSizer) fields(base int, values ...string) error {
	total := base
	for _, v := range values {
		part := encodedJSONStringBytes(v)
		if part < 0 || total > maxCatalogBytes-part {
			s.size = maxCatalogBytes + 1
			return catalogSizeError(s.size)
		}
		total += part
	}
	return s.add(total)
}

// checkCatalogSize computes a conservative upper bound for canonical encoding
// without allocating.
func checkCatalogSize(catalog catalogFile) error {
	_, err := catalogSizeUpperBound(catalog)
	return err
}

func catalogSizeUpperBound(catalog catalogFile) (int, error) {
	if err := validateCatalogSizePreconditions(catalog); err != nil {
		return maxCatalogBytes + 1, err
	}
	s := catalogSizer{size: 256 + integrityEnvelopeHeaderBytes}
	if err := addCatalogIdentitySize(catalog, &s); err != nil {
		return s.size, err
	}
	for name, meta := range catalog.Tables.all {
		if err := addTableMetaSize(name, meta, &s); err != nil {
			return s.size, err
		}
	}
	if err := addCatalogObjectsSize(catalog, &s); err != nil {
		return s.size, err
	}
	return s.size, nil
}

func validateCatalogSizePreconditions(catalog catalogFile) error {
	if codec := currentClusterCodec(); codec != nil {
		if err := codec.ValidateCatalogExtensions(catalog.catalogHost()); err != nil {
			return err
		}
	} else {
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
	}
	for _, check := range [...]error{
		checkCatalogTableCount(catalog.Tables.len()),
		checkCatalogViewCount(catalog.Views.len()),
		checkCatalogPropertyGraphCount(catalog.PropertyGraphs.len()),
		checkCatalogSequenceCount(catalog.Sequences.len()),
		checkCatalogRoleCount(catalog.Roles.len()),
	} {
		if check != nil {
			return check
		}
	}
	return nil
}

func addCatalogIdentitySize(catalog catalogFile, s *catalogSizer) error {
	if codec := currentClusterCodec(); codec != nil {
		n, err := codec.ExtensionsSizeUpperBound(catalog.catalogHost())
		if err != nil {
			return err
		}
		return s.add(n)
	}
	if ss := catalog.getShardStore(); ss != nil {
		if err := s.fields(512, string(ss.Distribution), string(ss.Shard)); err != nil {
			return err
		}
	}
	if catalog.getShardStoreFence() != nil {
		if err := s.add(256); err != nil {
			return err
		}
	}
	if r := catalog.getReplicatedShardStore(); r != nil {
		if err := s.fields(4096+16, r.Binding.Distribution, r.Binding.Shard, r.UserTable, r.UserStorage); err != nil {
			return err
		}
		if err := s.strs(r.UserPrimaryKeys, 4); err != nil {
			return err
		}
		for ordinal := 0; ordinal < int(r.RelationCount); ordinal++ {
			rel := r.Relations[ordinal]
			if err := s.fields(1024, rel.Table, rel.Storage); err != nil {
				return err
			}
		}
	}
	if apply := catalog.getReplicatedApply(); apply != nil {
		if err := s.add(apply.sizeBound()); err != nil {
			return err
		}
	}
	if child := catalog.getReplicatedChildApply(); child != nil {
		if err := s.add(child.sizeBound()); err != nil {
			return err
		}
	}
	return nil
}

func addTableMetaSize(name string, meta *tableMeta, s *catalogSizer) error {
	if err := s.fields(catalogTableOverhead, name); err != nil || meta == nil {
		return err
	}
	if err := s.fields(32, meta.PrimaryKey, meta.Storage); err != nil {
		return err
	}
	if meta.Schema != nil {
		if err := s.add(256); err != nil {
			return err
		}
		for i := range meta.Schema.Fields {
			f := &meta.Schema.Fields[i]
			if err := s.fields(256, f.Path, f.DefaultSQL, f.Identity, f.IdentitySequence, f.GeneratedExpr, f.SQLType); err != nil {
				return err
			}
		}
	}
	for i := range meta.Indexes {
		idx := &meta.Indexes[i]
		extra := 256
		if idx.Unique {
			extra += len(`,"unique":true`)
		}
		if idx.Method != "" {
			extra += len(`,"method":""`) + len(idx.Method)
		}
		if err := s.fields(extra, idx.Name); err != nil {
			return err
		}
		if err := s.strs(idx.Paths, 64); err != nil {
			return err
		}
	}
	for _, tr := range meta.Triggers {
		if err := s.fields(64, tr.Name, tr.Function, tr.Predicate, tr.Message, tr.Body); err != nil {
			return err
		}
	}
	if err := s.strs(meta.Checks, 32); err != nil {
		return err
	}
	if err := s.strs(meta.CheckNames, 32); err != nil {
		return err
	}
	for i := range meta.ForeignKeys {
		fk := &meta.ForeignKeys[i]
		if err := s.fields(256, fk.Name, fk.RefTable, fk.OnDelete, fk.OnUpdate); err != nil {
			return err
		}
		if err := s.strs(fk.Columns, 32); err != nil {
			return err
		}
		if err := s.strs(fk.RefColumns, 32); err != nil {
			return err
		}
	}
	if mv := meta.MaterializedView; mv != nil {
		if err := s.fields(256, mv.Query); err != nil {
			return err
		}
		if err := s.strs(mv.Columns, 32); err != nil {
			return err
		}
		if err := s.strs(mv.Outputs, 32); err != nil {
			return err
		}
	}
	if st := meta.Stats; st != nil {
		if err := s.add(256); err != nil {
			return err
		}
		for i := range st.Columns {
			col := &st.Columns[i]
			if err := s.fields(256, col.Name, col.MinJSON, col.MaxJSON); err != nil {
				return err
			}
		}
	}
	if p := meta.Partitioning; p != nil {
		if err := s.fields(256, p.KeyColumn, p.KeyType, p.DefaultChild, p.Parent); err != nil {
			return err
		}
		if err := s.strs(p.ClusterBy, 8); err != nil {
			return err
		}
		if err := s.strs(p.SkipColumns, 8); err != nil {
			return err
		}
		for i := range p.Children {
			ch := &p.Children[i]
			if err := s.fields(128, ch.Name, ch.Lower, ch.Upper); err != nil {
				return err
			}
		}
	}
	return nil
}

func addCatalogObjectsSize(catalog catalogFile, s *catalogSizer) error {
	for name, meta := range catalog.Views.all {
		if err := s.fields(512, name); err != nil {
			return err
		}
		if meta == nil {
			continue
		}
		if err := s.fields(256, meta.Query); err != nil {
			return err
		}
		for _, list := range [...][]string{meta.Columns, meta.Outputs, meta.ViewDependencies, meta.TableDependencies} {
			if err := s.strs(list, 32); err != nil {
				return err
			}
		}
	}
	for name, meta := range catalog.PropertyGraphs.all {
		if err := s.fields(256, name); err != nil {
			return err
		}
		if meta == nil {
			continue
		}
		if err := s.fields(256, meta.Vertices, meta.Edges, meta.VertexKey, meta.EdgeKey, meta.Source, meta.Target, meta.EdgeAlias, meta.EdgeWhere); err != nil {
			return err
		}
	}
	if err := s.add(settingsCatalogSizeBound(catalog.Settings)); err != nil {
		return err
	}
	for name, meta := range catalog.Sequences.all {
		if err := s.fields(512, name); err != nil {
			return err
		}
		if meta != nil {
			if err := s.fields(256, meta.OwnerTable, meta.OwnerColumn); err != nil {
				return err
			}
		}
	}
	for name, meta := range catalog.Roles.all {
		if err := s.fields(512, name); err != nil {
			return err
		}
		if meta != nil {
			if err := s.fields(0, meta.PasswordHash, meta.ValidUntil); err != nil {
				return err
			}
			if err := s.strs(meta.InRoles, 32); err != nil {
				return err
			}
		}
	}
	for role, tableGrants := range catalog.Grants.all {
		if err := s.fields(64, role); err != nil {
			return err
		}
		for tbl := range tableGrants.all {
			if err := s.fields(32, tbl); err != nil {
				return err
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

func checkCatalogRoleCount(n int) error {
	return checkCatalogBound(n, maxCatalogRoles, ErrTooManyRoles, "roles")
}
func checkCatalogSequenceCount(n int) error {
	return checkCatalogBound(n, maxCatalogSequences, ErrTooManySequences, "sequences")
}
func checkCatalogTableCount(n int) error {
	return checkCatalogBound(n, maxCatalogTables, ErrTooManyTables, "tables")
}
func checkCatalogViewCount(n int) error {
	return checkCatalogBound(n, maxCatalogViews, ErrTooManyViews, "views")
}

func catalogSizeError(estimated int) error {
	return fmt.Errorf("%w: prospective encoded upper bound exceeds %d bytes (at least %d)", ErrCatalogTooLarge, maxCatalogBytes, estimated)
}

func encodedJSONStringBytes(value string) int {
	size := 2 // surrounding quotes
	for len(value) != 0 {
		r, width := utf8.DecodeRuneInString(value)
		switch {
		case r == utf8.RuneError && width == 1:
			size += 6 // canonical encoding replaces invalid UTF-8 with \ufffd
		case r == '"' || r == '\\' || r == '\b' || r == '\f' || r == '\n' || r == '\r' || r == '\t':
			size += 2
		case r < 0x20 || r == '<' || r == '>' || r == '&' || r == '\u2028' || r == '\u2029':
			size += 6
		default:
			size += width
		}
		value = value[width:]
	}
	return size
}
