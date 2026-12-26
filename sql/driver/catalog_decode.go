package driver

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

// Catalog metadata has one canonical, bounded vibejson grammar. Unknown,
// duplicate (including escape-equivalent), missing, oversized, and trailing
// input fail closed.
type catalogFileVibe catalogFile
type shardStoreIdentityVibe ShardStoreIdentity
type shardStoreFenceVibe ShardStoreFence

const (
	maxCanonicalJSONStringExpansion = 6
	maxShardStoreIdentityJSONBytes  = 2*(maxCanonicalJSONStringExpansion*maxCatalogTableNameBytes+2) + 256
	maxShardStoreFenceJSONBytes     = 256
	// The deepest canonical catalog value is currently six containers (root,
	// tables, table metadata, schema, fields, field metadata). Two spare levels
	// keep the bound explicit without coupling additions to that exact shape.
	maxCatalogJSONDepth = 8
	// Any decoded catalog map key is bounded by maxCatalogTableNameBytes.
	// Six source bytes per decoded byte is JSON's worst escape expansion.
	maxCatalogEncodedKeyBytes = 6 * maxCatalogTableNameBytes
)

// The hooks below implement the entire catalog grammar. Keep the payload
// private so the generic compiler does not also build an unused structural
// codec for every SQL, graph and replication metadata type.
type catalogWire struct{ value catalogFileVibe }

func (w *catalogWire) MarshalVibeJSON(dst vibejson.TrustedAppender) vibejson.TrustedAppender {
	return w.value.MarshalVibeJSON(dst)
}
func (w *catalogWire) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	return w.value.UnmarshalVibeJSON(c)
}

var catalogVibeDecoder = sync.OnceValue(func() vibejson.Decoder[catalogWire] {
	decoder, err := vibejson.CompileDecoder[catalogWire](vibejson.DecoderOptions{
		MaxDepth:      maxCatalogJSONDepth,
		CaseSensitive: true,
		Replace:       true,
	})
	if err != nil {
		panic("driver: compile SQL catalog decoder: " + err.Error())
	}
	return decoder
})

var catalogVibeEncoder = sync.OnceValue(func() vibejson.Encoder[catalogWire] {
	encoder, err := vibejson.CompileEncoder[catalogWire](vibejson.EncoderOptions{})
	if err != nil {
		panic("driver: compile SQL catalog encoder: " + err.Error())
	}
	return encoder
})

var (
	catalogRootFields          = vibejson.MakeFieldSet("version", "tables", "views", "shard_store", "shard_store_fence", "replicated_shard_store", "replicated_apply", "replicated_child_apply", "sequences", "roles", "grants", "format_version", "settings", "property_graphs")
	propertyGraphMetaFields    = vibejson.MakeFieldSet("vertices", "edges", "vertex_key", "edge_key", "source", "target", "edge_alias", "edge_where")
	roleMetaFields             = vibejson.MakeFieldSet("superuser", "login", "createdb", "in_roles", "createrole", "no_inherit", "bypassrls", "replication", "connlimit", "password_hash", "valid_until")
	tableMetaFields            = vibejson.MakeFieldSet("primary_key", "schema", "indexes", "storage", "materialized", "sealed_recovery_journal_bytes", "primary_keys", "checks", "foreign_keys", "materialized_view", "stats", "columnar", "check_names", "triggers", "partitioning")
	partitioningFields         = vibejson.MakeFieldSet("key_column", "key_type", "retention_ns", "interval_ns", "cluster_by", "skip_columns", "default_child", "children", "parent")
	childPartitionFields       = vibejson.MakeFieldSet("name", "lower", "upper", "has_lower", "has_upper", "lower_num", "upper_num", "is_numeric")
	materializedViewMetaFields = vibejson.MakeFieldSet("query", "columns", "outputs", "populated")
	tableStatsFields           = vibejson.MakeFieldSet("row_count", "updated_unix_nano", "columns")
	columnStatsFields          = vibejson.MakeFieldSet("name", "null_count", "non_null_count", "distinct_estimate", "min_json", "max_json")
	foreignKeyMetaFields       = vibejson.MakeFieldSet("name", "columns", "ref_table", "ref_columns", "on_delete", "on_update")
	viewMetaFields             = vibejson.MakeFieldSet("query", "columns", "outputs", "view_dependencies", "table_dependencies")
	sequenceMetaFields         = vibejson.MakeFieldSet("increment", "min_value", "max_value", "start", "cache", "cycle", "is_called", "persisted_value", "generation", "owner_table", "owner_column", "data_type")
	schemaMetaFields           = vibejson.MakeFieldSet("root", "fields")
	schemaFieldFields          = vibejson.MakeFieldSet("path", "types", "required", "default_sql", "identity", "identity_sequence", "generated_expr", "exact_numeric", "sql_type")
	indexMetaFields            = vibejson.MakeFieldSet("name", "paths", "unique", "method")
	shardStoreIdentityFields   = vibejson.MakeFieldSet("distribution", "shard", "allocation_generation", "log_id")
	shardStoreFenceFields      = vibejson.MakeFieldSet("ownership_epoch", "routing_version")
)

func (i *shardStoreIdentityVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return appendShardStoreIdentity(w, ShardStoreIdentity(*i))
}

func appendShardStoreIdentity(w vibejson.TrustedAppender, i ShardStoreIdentity) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"distribution":`).String(string(i.Distribution)).RawUnchecked(`,"shard":`).String(string(i.Shard)).RawUnchecked(`,"allocation_generation":`).Uint(uint64(i.AllocationGeneration)).RawUnchecked(`,"log_id":`)
	w = appendReplicatedHexString(w, i.LogID[:])
	return w.RawByteUnchecked('}')
}

func (i *shardStoreIdentityVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded ShardStoreIdentity
	if err := decodeShardStoreIdentityVibe(&c, &decoded); err != nil {
		return c, err
	}
	*i = shardStoreIdentityVibe(decoded)
	return c, nil
}

func decodeShardStoreIdentityVibe(c *vibejson.DecodeCursor, dst *ShardStoreIdentity) error {
	if err := c.BeginObject("shard store identity"); err != nil {
		return errors.New("vibedb: SQL catalog shard store identity must be a JSON object")
	}
	var decoded ShardStoreIdentity
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := shardStoreIdentityFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("shard store identity", name)
		}
		if err := markCatalogField(&seen, index, "shard store identity", name); err != nil {
			return err
		}
		switch index {
		case 0:
			var value string
			err = c.String(&value)
			decoded.Distribution = distribution.DistributionName(strings.Clone(value))
		case 1:
			var value string
			err = c.String(&value)
			decoded.Shard = distribution.ShardID(strings.Clone(value))
		case 2:
			err = c.Uint(&decoded.AllocationGeneration)
		case 3:
			err = decodeReplicatedLowerHex(c, decoded.LogID[:], "vibedb: shard store log id must contain exactly 128 bits of lowercase hexadecimal", "vibedb: shard store log id")
		}
		if err != nil {
			return err
		}
	}
	names := [...]string{"distribution", "shard", "allocation_generation", "log_id"}
	if err := requireReplicatedFields(seen, names[:], "shard store identity"); err != nil {
		return err
	}
	if err := validateShardStoreIdentity(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func appendShardStoreFence(w vibejson.TrustedAppender, f ShardStoreFence) vibejson.TrustedAppender {
	return w.RawUnchecked(`{"ownership_epoch":`).Uint(uint64(f.OwnershipEpoch)).RawUnchecked(`,"routing_version":`).Uint(uint64(f.RoutingVersion)).RawByteUnchecked('}')
}

func (f *shardStoreFenceVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return appendShardStoreFence(w, ShardStoreFence(*f))
}

func (f *shardStoreFenceVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded ShardStoreFence
	if err := decodeShardStoreFenceVibe(&c, &decoded); err != nil {
		return c, err
	}
	*f = shardStoreFenceVibe(decoded)
	return c, nil
}

func decodeShardStoreFenceVibe(c *vibejson.DecodeCursor, dst *ShardStoreFence) error {
	if err := c.BeginObject("shard store fence"); err != nil {
		return errors.New("vibedb: SQL catalog shard store fence must be a JSON object")
	}
	var decoded ShardStoreFence
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := shardStoreFenceFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("shard store fence", name)
		}
		if err := markCatalogField(&seen, index, "shard store fence", name); err != nil {
			return err
		}
		if index == 0 {
			err = c.Uint(&decoded.OwnershipEpoch)
		} else {
			err = c.Uint(&decoded.RoutingVersion)
		}
		if err != nil {
			return err
		}
	}
	names := [...]string{"ownership_epoch", "routing_version"}
	if err := requireReplicatedFields(seen, names[:], "shard store fence"); err != nil {
		return err
	}
	if err := validateShardStoreFence(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func (c catalogFile) MarshalJSON() ([]byte, error) {
	bound, err := catalogSizeUpperBound(c)
	if err != nil {
		return nil, err
	}
	return appendCatalogJSON(make([]byte, 0, bound), c)
}

func appendCatalogJSON(dst []byte, catalog catalogFile) ([]byte, error) {
	encoded := catalogWire{value: catalogFileVibe(catalog)}
	return catalogVibeEncoder().AppendJSON(dst, &encoded)
}

func (c *catalogFile) UnmarshalJSON(data []byte) error {
	var decoded catalogFileVibe
	if err := decodeCatalogJSON(data, &decoded); err != nil {
		return err
	}
	*c = catalogFile(decoded)
	return nil
}

func decodeCatalogJSON(data []byte, dst *catalogFileVibe) error {
	if len(data) > maxCatalogBytes {
		return catalogSizeError(len(data))
	}
	if err := preflightCatalogJSON(data); err != nil {
		return err
	}
	var wire catalogWire
	if err := catalogVibeDecoder().Decode(data, &wire); err != nil {
		return err
	}
	*dst = wire.value
	return nil
}

// preflightCatalogJSON is an allocation-free structural admission pass. The
// compiled decoder remains the syntax authority; this pass exists so an
// attacker cannot make it build a huge escaped-key arena or walk thousands of
// nested containers before the catalog grammar rejects the value.
func preflightCatalogJSON(data []byte) error {
	var containers [maxCatalogJSONDepth]byte
	var objectNeedsKey [maxCatalogJSONDepth]bool
	depth := 0
	for offset := 0; offset < len(data); offset++ {
		switch data[offset] {
		case '"':
			key := depth != 0 && containers[depth-1] == '{' && objectNeedsKey[depth-1]
			start := offset + 1
			offset++
			for ; offset < len(data); offset++ {
				if key && offset-start > maxCatalogEncodedKeyBytes {
					return errors.New("vibedb: SQL catalog member name exceeds its encoded byte bound")
				}
				if data[offset] == '\\' {
					offset++
					continue
				}
				if data[offset] == '"' {
					break
				}
			}
			if offset >= len(data) {
				return errors.New("vibedb: SQL catalog contains an unterminated string")
			}
		case '{', '[':
			if depth == maxCatalogJSONDepth {
				return fmt.Errorf("vibedb: SQL catalog exceeds the maximum JSON depth of %d", maxCatalogJSONDepth)
			}
			containers[depth] = data[offset]
			objectNeedsKey[depth] = data[offset] == '{'
			depth++
		case '}', ']':
			if depth != 0 {
				depth--
			}
		case ':':
			if depth != 0 && containers[depth-1] == '{' {
				objectNeedsKey[depth-1] = false
			}
		case ',':
			if depth != 0 && containers[depth-1] == '{' {
				objectNeedsKey[depth-1] = true
			}
		}
	}
	return nil
}

func (c *catalogFileVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	catalog := catalogFile(*c)
	w = w.RawUnchecked(`{"version":`).Int(int64(catalog.Version)).RawUnchecked(`,"tables":`)
	w = appendCatalogTables(w, catalog.Tables)
	if len(catalog.Views) != 0 {
		w = w.RawUnchecked(`,"views":`)
		w = appendCatalogViews(w, catalog.Views)
	}
	if len(catalog.PropertyGraphs) != 0 {
		w = w.RawUnchecked(`,"property_graphs":`)
		w = appendCatalogPropertyGraphs(w, catalog.PropertyGraphs)
	}
	if len(catalog.Sequences) != 0 {
		w = w.RawUnchecked(`,"sequences":`)
		w = appendCatalogSequences(w, catalog.Sequences)
	}
	if len(catalog.Roles) != 0 {
		w = w.RawUnchecked(`,"roles":`)
		w = appendCatalogRoles(w, catalog.Roles)
	}
	if len(catalog.Grants) != 0 {
		w = w.RawUnchecked(`,"grants":`)
		w = appendCatalogGrants(w, catalog.Grants)
	}
	if catalog.ShardStore != nil {
		w = w.RawUnchecked(`,"shard_store":`)
		w = appendShardStoreIdentity(w, *catalog.ShardStore)
	}
	if catalog.ShardStoreFence != nil {
		w = w.RawUnchecked(`,"shard_store_fence":`)
		w = appendShardStoreFence(w, *catalog.ShardStoreFence)
	}
	if catalog.ReplicatedShardStore != nil {
		w = w.RawUnchecked(`,"replicated_shard_store":`)
		encoded := replicatedStoreIdentityVibe{identity: *catalog.ReplicatedShardStore}
		w = encoded.MarshalVibeJSON(w)
	}
	if catalog.ReplicatedApply != nil {
		w = w.RawUnchecked(`,"replicated_apply":`)
		encoded := replicatedApplyMetaVibe{meta: *catalog.ReplicatedApply}
		w = encoded.MarshalVibeJSON(w)
	}
	if catalog.ReplicatedChildApply != nil {
		w = w.RawUnchecked(`,"replicated_child_apply":`)
		encoded := replicatedApplyMetaVibe{meta: *catalog.ReplicatedChildApply}
		w = encoded.MarshalVibeJSON(w)
	}
	if !catalog.Settings.Empty() {
		w = w.RawUnchecked(`,"settings":`).RawBytesUnchecked(encodeSettingsCatalog(catalog.Settings))
	}
	if catalog.FormatVersion != "" {
		w = w.RawUnchecked(`,"format_version":`).String(catalog.FormatVersion)
	}
	return w.RawByteUnchecked('}')
}

func appendCatalogTables(w vibejson.TrustedAppender, values map[string]*tableMeta) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	for ordinal, name := range names {
		if ordinal != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(name).RawByteUnchecked(':')
		if values[name] == nil {
			w = w.RawUnchecked("null")
		} else {
			w = appendTableMeta(w, values[name])
		}
	}
	return w.RawByteUnchecked('}')
}

func appendCatalogViews(w vibejson.TrustedAppender, values map[string]*viewMeta) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	for ordinal, name := range names {
		if ordinal != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(name).RawByteUnchecked(':')
		if values[name] == nil {
			w = w.RawUnchecked("null")
		} else {
			w = appendViewMeta(w, *values[name])
		}
	}
	return w.RawByteUnchecked('}')
}

func appendCatalogPropertyGraphs(w vibejson.TrustedAppender, values map[string]*propertyGraphMeta) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	for ordinal, name := range names {
		if ordinal != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(name).RawByteUnchecked(':')
		if values[name] == nil {
			w = w.RawUnchecked("null")
		} else {
			w = appendPropertyGraphMeta(w, *values[name])
		}
	}
	return w.RawByteUnchecked('}')
}

func appendPropertyGraphMeta(w vibejson.TrustedAppender, m propertyGraphMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"vertices":`).String(m.Vertices).
		RawUnchecked(`,"edges":`).String(m.Edges)
	if m.VertexKey != "" {
		w = w.RawUnchecked(`,"vertex_key":`).String(m.VertexKey)
	}
	if m.EdgeKey != "" {
		w = w.RawUnchecked(`,"edge_key":`).String(m.EdgeKey)
	}
	w = w.RawUnchecked(`,"source":`).String(m.Source).
		RawUnchecked(`,"target":`).String(m.Target)
	if m.EdgeAlias != "" {
		w = w.RawUnchecked(`,"edge_alias":`).String(m.EdgeAlias)
	}
	if m.EdgeWhere != "" {
		w = w.RawUnchecked(`,"edge_where":`).String(m.EdgeWhere)
	}
	return w.RawByteUnchecked('}')
}

func appendCatalogSequences(w vibejson.TrustedAppender, values map[string]*sequenceMeta) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	for ordinal, name := range names {
		if ordinal != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(name).RawByteUnchecked(':')
		if values[name] == nil {
			w = w.RawUnchecked("null")
		} else {
			w = appendSequenceMeta(w, *values[name])
		}
	}
	return w.RawByteUnchecked('}')
}

func appendSequenceMeta(w vibejson.TrustedAppender, m sequenceMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"increment":`).Int(m.Increment).
		RawUnchecked(`,"min_value":`).Int(m.MinValue).
		RawUnchecked(`,"max_value":`).Int(m.MaxValue).
		RawUnchecked(`,"start":`).Int(m.Start).
		RawUnchecked(`,"cache":`).Int(m.Cache)
	if m.Cycle {
		w = w.RawUnchecked(`,"cycle":true`)
	}
	if m.Called {
		w = w.RawUnchecked(`,"is_called":true`)
	}
	w = w.RawUnchecked(`,"persisted_value":`).Int(m.Last)
	if m.Version != 0 {
		w = w.RawUnchecked(`,"generation":`).Uint(m.Version)
	}
	if m.OwnerTable != "" {
		w = w.RawUnchecked(`,"owner_table":`).String(m.OwnerTable)
	}
	if m.OwnerColumn != "" {
		w = w.RawUnchecked(`,"owner_column":`).String(m.OwnerColumn)
	}
	if m.DataType != "" {
		w = w.RawUnchecked(`,"data_type":`).String(m.DataType)
	}
	return w.RawByteUnchecked('}')
}

func appendTableMeta(w vibejson.TrustedAppender, m *tableMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"primary_key":`).String(m.PrimaryKey)
	if len(m.PrimaryKeys) > 1 {
		w = w.RawUnchecked(`,"primary_keys":[`)
		for i, pk := range m.PrimaryKeys {
			if i != 0 {
				w = w.RawByteUnchecked(',')
			}
			w = w.String(pk)
		}
		w = w.RawByteUnchecked(']')
	}
	if m.Schema != nil {
		w = w.RawUnchecked(`,"schema":`)
		w = appendSchemaMeta(w, *m.Schema)
	}
	if len(m.Indexes) != 0 {
		w = w.RawUnchecked(`,"indexes":[`)
		for i := range m.Indexes {
			if i != 0 {
				w = w.RawByteUnchecked(',')
			}
			w = appendIndexMeta(w, m.Indexes[i])
		}
		w = w.RawByteUnchecked(']')
	}
	if m.Storage != "" {
		w = w.RawUnchecked(`,"storage":`).String(m.Storage)
	}
	if m.Materialized {
		w = w.RawUnchecked(`,"materialized":true`)
	}
	if m.Columnar {
		w = w.RawUnchecked(`,"columnar":true`)
	}
	if m.SealedRecoveryJournalBytes != 0 {
		w = w.RawUnchecked(`,"sealed_recovery_journal_bytes":`).Uint(m.SealedRecoveryJournalBytes)
	}
	if len(m.Triggers) != 0 {
		w = appendTriggers(w, m.Triggers)
	}
	if len(m.Checks) != 0 {
		w = w.RawUnchecked(`,"checks":`)
		w = appendStringArray(w, m.Checks)
	}
	if hasNonEmptyString(m.CheckNames) {
		w = w.RawUnchecked(`,"check_names":`)
		w = appendStringArray(w, m.CheckNames)
	}
	if len(m.ForeignKeys) != 0 {
		w = w.RawUnchecked(`,"foreign_keys":[`)
		for i := range m.ForeignKeys {
			if i != 0 {
				w = w.RawByteUnchecked(',')
			}
			w = appendForeignKeyMeta(w, m.ForeignKeys[i])
		}
		w = w.RawByteUnchecked(']')
	}
	if m.MaterializedView != nil {
		w = w.RawUnchecked(`,"materialized_view":`)
		w = appendMaterializedViewMeta(w, *m.MaterializedView)
	}
	if m.Stats != nil {
		w = w.RawUnchecked(`,"stats":`)
		w = appendTableStats(w, *m.Stats)
	}
	if m.Partitioning != nil {
		w = w.RawUnchecked(`,"partitioning":`)
		w = appendPartitioningMeta(w, *m.Partitioning)
	}
	return w.RawByteUnchecked('}')
}

func appendPartitioningMeta(w vibejson.TrustedAppender, p tablePartitionMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"key_column":`).String(p.KeyColumn)
	if p.KeyType != "" {
		w = w.RawUnchecked(`,"key_type":`).String(p.KeyType)
	}
	if p.RetentionNS != 0 {
		w = w.RawUnchecked(`,"retention_ns":`).Int(p.RetentionNS)
	}
	if p.IntervalNS != 0 {
		w = w.RawUnchecked(`,"interval_ns":`).Int(p.IntervalNS)
	}
	if len(p.ClusterBy) != 0 {
		w = w.RawUnchecked(`,"cluster_by":`)
		w = appendStringArray(w, p.ClusterBy)
	}
	if len(p.SkipColumns) != 0 {
		w = w.RawUnchecked(`,"skip_columns":`)
		w = appendStringArray(w, p.SkipColumns)
	}
	if p.DefaultChild != "" {
		w = w.RawUnchecked(`,"default_child":`).String(p.DefaultChild)
	}
	if len(p.Children) != 0 {
		w = w.RawUnchecked(`,"children":[`)
		for i := range p.Children {
			if i != 0 {
				w = w.RawByteUnchecked(',')
			}
			w = appendChildPartitionMeta(w, p.Children[i])
		}
		w = w.RawByteUnchecked(']')
	}
	if p.Parent != "" {
		w = w.RawUnchecked(`,"parent":`).String(p.Parent)
	}
	return w.RawByteUnchecked('}')
}

func appendChildPartitionMeta(w vibejson.TrustedAppender, ch childPartitionMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"name":`).String(ch.Name)
	if ch.Lower != "" {
		w = w.RawUnchecked(`,"lower":`).String(ch.Lower)
	}
	if ch.Upper != "" {
		w = w.RawUnchecked(`,"upper":`).String(ch.Upper)
	}
	if ch.HasLower {
		w = w.RawUnchecked(`,"has_lower":true`)
	}
	if ch.HasUpper {
		w = w.RawUnchecked(`,"has_upper":true`)
	}
	if ch.LowerNum != 0 {
		w = w.RawUnchecked(`,"lower_num":`).Int(ch.LowerNum)
	}
	if ch.UpperNum != 0 {
		w = w.RawUnchecked(`,"upper_num":`).Int(ch.UpperNum)
	}
	if ch.IsNumeric {
		w = w.RawUnchecked(`,"is_numeric":true`)
	}
	return w.RawByteUnchecked('}')
}

func appendMaterializedViewMeta(w vibejson.TrustedAppender, mv materializedViewMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"query":`).String(mv.Query)
	if len(mv.Columns) != 0 {
		w = w.RawUnchecked(`,"columns":`)
		w = appendStringArray(w, mv.Columns)
	}
	w = w.RawUnchecked(`,"outputs":`)
	w = appendStringArray(w, mv.Outputs)
	if mv.Populated {
		w = w.RawUnchecked(`,"populated":true`)
	}
	return w.RawByteUnchecked('}')
}

func appendTableStats(w vibejson.TrustedAppender, st TableStats) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"row_count":`).Uint(st.RowCount).
		RawUnchecked(`,"updated_unix_nano":`).Int(st.UpdatedUnixNano)
	if len(st.Columns) != 0 {
		w = w.RawUnchecked(`,"columns":[`)
		for i := range st.Columns {
			if i != 0 {
				w = w.RawByteUnchecked(',')
			}
			w = appendColumnStats(w, st.Columns[i])
		}
		w = w.RawByteUnchecked(']')
	}
	return w.RawByteUnchecked('}')
}

func appendColumnStats(w vibejson.TrustedAppender, col ColumnStats) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"name":`).String(col.Name)
	if col.NullCount != 0 {
		w = w.RawUnchecked(`,"null_count":`).Uint(col.NullCount)
	}
	if col.NonNullCount != 0 {
		w = w.RawUnchecked(`,"non_null_count":`).Uint(col.NonNullCount)
	}
	if col.DistinctEstimate != 0 {
		w = w.RawUnchecked(`,"distinct_estimate":`).Uint(col.DistinctEstimate)
	}
	if col.MinJSON != "" {
		w = w.RawUnchecked(`,"min_json":`).String(col.MinJSON)
	}
	if col.MaxJSON != "" {
		w = w.RawUnchecked(`,"max_json":`).String(col.MaxJSON)
	}
	return w.RawByteUnchecked('}')
}

func appendForeignKeyMeta(w vibejson.TrustedAppender, fk foreignKeyMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"name":`).String(fk.Name).
		RawUnchecked(`,"columns":`)
	w = appendStringArray(w, fk.Columns)
	w = w.RawUnchecked(`,"ref_table":`).String(fk.RefTable).
		RawUnchecked(`,"ref_columns":`)
	w = appendStringArray(w, fk.RefColumns)
	if fk.OnDelete != "" {
		w = w.RawUnchecked(`,"on_delete":`).String(fk.OnDelete)
	}
	if fk.OnUpdate != "" {
		w = w.RawUnchecked(`,"on_update":`).String(fk.OnUpdate)
	}
	return w.RawByteUnchecked('}')
}

func appendViewMeta(w vibejson.TrustedAppender, m viewMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"query":`).String(m.Query)
	if len(m.Columns) != 0 {
		w = w.RawUnchecked(`,"columns":`)
		w = appendStringArray(w, m.Columns)
	}
	w = w.RawUnchecked(`,"outputs":`)
	w = appendStringArray(w, m.Outputs)
	if len(m.ViewDependencies) != 0 {
		w = w.RawUnchecked(`,"view_dependencies":`)
		w = appendStringArray(w, m.ViewDependencies)
	}
	if len(m.TableDependencies) != 0 {
		w = w.RawUnchecked(`,"table_dependencies":`)
		w = appendStringArray(w, m.TableDependencies)
	}
	return w.RawByteUnchecked('}')
}

func appendSchemaMeta(w vibejson.TrustedAppender, m schemaMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"root":`).Uint(uint64(m.Root))
	if len(m.Fields) != 0 {
		w = w.RawUnchecked(`,"fields":[`)
		for i, f := range m.Fields {
			if i != 0 {
				w = w.RawByteUnchecked(',')
			}
			w = w.RawUnchecked(`{"path":`).String(f.Path).RawUnchecked(`,"types":`).Uint(uint64(f.Types))
			if f.Required {
				w = w.RawUnchecked(`,"required":true`)
			}
			if f.DefaultSQL != "" {
				w = w.RawUnchecked(`,"default_sql":`).String(f.DefaultSQL)
			}
			if f.Identity != "" {
				w = w.RawUnchecked(`,"identity":`).String(f.Identity)
			}
			if f.IdentitySequence != "" {
				w = w.RawUnchecked(`,"identity_sequence":`).String(f.IdentitySequence)
			}
			if f.GeneratedExpr != "" {
				w = w.RawUnchecked(`,"generated_expr":`).String(f.GeneratedExpr)
			}
			if f.ExactNumeric {
				w = w.RawUnchecked(`,"exact_numeric":true`)
			}
			if f.SQLType != "" {
				w = w.RawUnchecked(`,"sql_type":`).String(f.SQLType)
			}
			w = w.RawByteUnchecked('}')
		}
		w = w.RawByteUnchecked(']')
	}
	return w.RawByteUnchecked('}')
}

func appendIndexMeta(w vibejson.TrustedAppender, m indexMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"name":`).String(m.Name).RawUnchecked(`,"paths":`)
	w = appendStringArray(w, m.Paths)
	if m.Unique {
		w = w.RawUnchecked(`,"unique":true`)
	}
	if m.Method != "" {
		w = w.RawUnchecked(`,"method":`).String(m.Method)
	}
	return w.RawByteUnchecked('}')
}

func appendStringArray(w vibejson.TrustedAppender, values []string) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('[')
	for i, value := range values {
		if i != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(value)
	}
	return w.RawByteUnchecked(']')
}

func (c *catalogFileVibe) UnmarshalVibeJSON(cursor vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded catalogFile
	if err := decodeCatalogFile(&cursor, &decoded); err != nil {
		return cursor, err
	}
	*c = catalogFileVibe(decoded)
	return cursor, nil
}

func decodeCatalogFile(c *vibejson.DecodeCursor, dst *catalogFile) error {
	if err := c.BeginObject("SQL catalog root"); err != nil {
		return errors.New("vibedb: SQL catalog root must be a JSON object")
	}
	var decoded catalogFile
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := catalogRootFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("root", name)
		}
		if err := markCatalogField(&seen, index, "root", name); err != nil {
			return err
		}
		switch index {
		case 0:
			null, nullErr := c.Null()
			if nullErr != nil {
				return nullErr
			}
			if null {
				return errors.New("vibedb: SQL catalog version must not be null")
			}
			var value int64
			err = c.Int(&value)
			if err == nil && (value < 0 || int64(int(value)) != value) {
				err = errors.New("vibedb: SQL catalog version is out of range")
			}
			decoded.Version = int(value)
		case 1:
			err = decodeCatalogTables(c, &decoded.Tables)
		case 2:
			err = decodeCatalogViews(c, &decoded.Views)
		case 3:
			decoded.ShardStore = new(ShardStoreIdentity)
			err = checkReplicatedValueByteBound(c, maxShardStoreIdentityJSONBytes, "vibedb: shard store identity exceeds its byte bound")
			if err == nil {
				err = decodeShardStoreIdentityVibe(c, decoded.ShardStore)
			}
		case 4:
			decoded.ShardStoreFence = new(ShardStoreFence)
			err = checkReplicatedValueByteBound(c, maxShardStoreFenceJSONBytes, "vibedb: shard store fence exceeds its byte bound")
			if err == nil {
				err = decodeShardStoreFenceVibe(c, decoded.ShardStoreFence)
			}
		case 5:
			decoded.ReplicatedShardStore = new(ReplicatedShardStoreIdentity)
			err = checkReplicatedValueByteBound(c, maxReplicatedStoreJSONBytes, "vibedb: replicated shard store identity exceeds its byte bound")
			if err == nil {
				err = decodeReplicatedStoreIdentityVibe(c, decoded.ReplicatedShardStore)
			}
		case 6:
			decoded.ReplicatedApply = new(replicatedApplyMeta)
			err = decodeReplicatedApplyMetaVibe(c, decoded.ReplicatedApply)
		case 7:
			decoded.ReplicatedChildApply = new(replicatedApplyMeta)
			err = decodeReplicatedApplyMetaVibe(c, decoded.ReplicatedChildApply)
		case 8:
			err = decodeCatalogSequences(c, &decoded.Sequences)
		case 9:
			err = decodeCatalogRoles(c, &decoded.Roles)
		case 10:
			err = decodeCatalogGrants(c, &decoded.Grants)
		case 12:
			err = decodeSettingsCatalog(c, &decoded.Settings)
		case 13:
			err = decodeCatalogPropertyGraphs(c, &decoded.PropertyGraphs)
		case 11:
			var fv string
			err = c.String(&fv)
			if err == nil {
				if len(fv) > 32 {
					err = errors.New("vibedb: SQL catalog format_version exceeds its byte bound")
				} else {
					decoded.FormatVersion = strings.Clone(fv)
				}
			}
		}
		if err != nil {
			return err
		}
	}
	if seen&1 == 0 {
		return fmt.Errorf("vibedb: SQL catalog root is missing member %q", "version")
	}
	if seen&2 == 0 {
		return fmt.Errorf("vibedb: SQL catalog root is missing member %q", "tables")
	}
	if decoded.ShardStoreFence != nil && decoded.ShardStore == nil {
		return errors.New("vibedb: SQL catalog shard store fence requires a shard store identity")
	}
	if err := validateReplicatedCatalog(decoded); err != nil {
		return fmt.Errorf("vibedb: SQL catalog replicated shard store: %w", err)
	}
	*dst = decoded
	return nil
}

func decodeCatalogTables(c *vibejson.DecodeCursor, dst *map[string]*tableMeta) error {
	if err := c.BeginObject("SQL catalog tables"); err != nil {
		return errors.New("vibedb: SQL catalog tables must be a JSON object")
	}
	decoded := make(map[string]*tableMeta)
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if _, duplicate := decoded[name]; duplicate {
			return duplicateCatalogMember("tables", name)
		}
		if len(name) > maxCatalogTableNameBytes {
			return errors.New("vibedb: SQL catalog table name exceeds its byte bound")
		}
		if err := checkCatalogTableCount(len(decoded) + 1); err != nil {
			return err
		}
		null, err := c.Null()
		if err != nil {
			return err
		}
		if null {
			decoded[strings.Clone(name)] = nil
			continue
		}
		meta := new(tableMeta)
		if err := decodeTableMetaVibe(c, meta); err != nil {
			return fmt.Errorf("table %q: %w", name, err)
		}
		decoded[strings.Clone(name)] = meta
	}
	*dst = decoded
	return nil
}

func decodeCatalogViews(c *vibejson.DecodeCursor, dst *map[string]*viewMeta) error {
	if err := c.BeginObject("SQL catalog views"); err != nil {
		return errors.New("vibedb: SQL catalog views must be a JSON object")
	}
	decoded := make(map[string]*viewMeta)
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if _, duplicate := decoded[name]; duplicate {
			return duplicateCatalogMember("views", name)
		}
		if len(name) > maxCatalogTableNameBytes {
			return errors.New("vibedb: SQL catalog view name exceeds its byte bound")
		}
		if err := checkCatalogViewCount(len(decoded) + 1); err != nil {
			return err
		}
		null, err := c.Null()
		if err != nil {
			return err
		}
		if null {
			decoded[strings.Clone(name)] = nil
			continue
		}
		meta := new(viewMeta)
		if err := decodeViewMetaVibe(c, meta); err != nil {
			return fmt.Errorf("view %q: %w", name, err)
		}
		decoded[strings.Clone(name)] = meta
	}
	*dst = decoded
	return nil
}

func decodeCatalogPropertyGraphs(c *vibejson.DecodeCursor, dst *map[string]*propertyGraphMeta) error {
	if err := c.BeginObject("SQL catalog property graphs"); err != nil {
		return errors.New("vibedb: SQL catalog property graphs must be a JSON object")
	}
	decoded := make(map[string]*propertyGraphMeta)
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if _, duplicate := decoded[name]; duplicate {
			return duplicateCatalogMember("property_graphs", name)
		}
		if err := validatePropertyGraphName(name); err != nil {
			return err
		}
		if err := checkCatalogPropertyGraphCount(len(decoded) + 1); err != nil {
			return err
		}
		null, err := c.Null()
		if err != nil {
			return err
		}
		if null {
			return fmt.Errorf("vibedb: SQL catalog property graph %q must not be null", name)
		}
		meta := new(propertyGraphMeta)
		if err := decodePropertyGraphMetaVibe(c, meta); err != nil {
			return fmt.Errorf("property graph %q: %w", name, err)
		}
		decoded[strings.Clone(name)] = meta
	}
	*dst = decoded
	return nil
}

func decodePropertyGraphMetaVibe(c *vibejson.DecodeCursor, dst *propertyGraphMeta) error {
	if err := c.BeginObject("SQL catalog property graph metadata"); err != nil {
		return errors.New("vibedb: SQL catalog property graph metadata must be a JSON object")
	}
	var decoded propertyGraphMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := propertyGraphMetaFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("property_graph", name)
		}
		if err := markCatalogField(&seen, index, "property_graph", name); err != nil {
			return err
		}
		var value string
		if err := c.String(&value); err != nil {
			return err
		}
		switch index {
		case 0:
			decoded.Vertices = strings.Clone(value)
		case 1:
			decoded.Edges = strings.Clone(value)
		case 2:
			decoded.VertexKey = strings.Clone(value)
		case 3:
			decoded.EdgeKey = strings.Clone(value)
		case 4:
			decoded.Source = strings.Clone(value)
		case 5:
			decoded.Target = strings.Clone(value)
		case 6:
			decoded.EdgeAlias = strings.Clone(value)
		case 7:
			decoded.EdgeWhere = strings.Clone(value)
		}
	}
	if seen&(1<<0) == 0 || decoded.Vertices == "" {
		return errors.New("vibedb: property graph metadata is missing vertices")
	}
	if seen&(1<<1) == 0 || decoded.Edges == "" {
		return errors.New("vibedb: property graph metadata is missing edges")
	}
	if seen&(1<<4) == 0 || decoded.Source == "" {
		return errors.New("vibedb: property graph metadata is missing source")
	}
	if seen&(1<<5) == 0 || decoded.Target == "" {
		return errors.New("vibedb: property graph metadata is missing target")
	}
	if (decoded.EdgeAlias == "") != (decoded.EdgeWhere == "") {
		return errors.New("vibedb: property graph edge_alias and edge_where must both be set or both empty")
	}
	if len(JoinPropertyGraphPredicate(decoded.EdgeAlias, decoded.EdgeWhere)) > maxCatalogPropertyGraphPredicateBytes {
		return fmt.Errorf("vibedb: property graph edge predicate exceeds %d bytes", maxCatalogPropertyGraphPredicateBytes)
	}
	*dst = decoded
	return nil
}

func decodeCatalogSequences(c *vibejson.DecodeCursor, dst *map[string]*sequenceMeta) error {
	if err := c.BeginObject("SQL catalog sequences"); err != nil {
		return errors.New("vibedb: SQL catalog sequences must be a JSON object")
	}
	decoded := make(map[string]*sequenceMeta)
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if _, duplicate := decoded[name]; duplicate {
			return duplicateCatalogMember("sequences", name)
		}
		if len(name) > maxCatalogTableNameBytes {
			return errors.New("vibedb: SQL catalog sequence name exceeds its byte bound")
		}
		if err := checkCatalogSequenceCount(len(decoded) + 1); err != nil {
			return err
		}
		null, err := c.Null()
		if err != nil {
			return err
		}
		if null {
			decoded[strings.Clone(name)] = nil
			continue
		}
		meta := new(sequenceMeta)
		if err := decodeSequenceMetaVibe(c, meta); err != nil {
			return fmt.Errorf("sequence %q: %w", name, err)
		}
		decoded[strings.Clone(name)] = meta
	}
	*dst = decoded
	return nil
}

func decodeSequenceMetaVibe(c *vibejson.DecodeCursor, dst *sequenceMeta) error {
	if err := c.BeginObject("SQL catalog sequence metadata"); err != nil {
		return errors.New("vibedb: SQL catalog sequence metadata must be a JSON object")
	}
	var decoded sequenceMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := sequenceMetaFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("sequence", name)
		}
		if err := markCatalogField(&seen, index, "sequence", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = c.Int(&decoded.Increment)
		case 1:
			err = c.Int(&decoded.MinValue)
		case 2:
			err = c.Int(&decoded.MaxValue)
		case 3:
			err = c.Int(&decoded.Start)
		case 4:
			err = c.Int(&decoded.Cache)
		case 5:
			err = c.Bool(&decoded.Cycle)
		case 6:
			err = c.Bool(&decoded.Called)
		case 7:
			err = c.Int(&decoded.Last)
		case 8:
			err = c.Uint(&decoded.Version)
		case 9:
			err = decodeBoundedCatalogString(c, &decoded.OwnerTable, maxCatalogTableNameBytes, "sequence owner_table")
		case 10:
			err = decodeBoundedCatalogString(c, &decoded.OwnerColumn, maxCatalogTableNameBytes, "sequence owner_column")
		case 11:
			err = decodeBoundedCatalogString(c, &decoded.DataType, 32, "sequence data_type")
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeTableMetaVibe(c *vibejson.DecodeCursor, dst *tableMeta) error {
	if err := c.BeginObject("SQL catalog table metadata"); err != nil {
		return errors.New("vibedb: SQL catalog table metadata must be a JSON object")
	}
	var decoded tableMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := tableMetaFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("table metadata", name)
		}
		if err := markCatalogField(&seen, index, "table metadata", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = decodeBoundedCatalogString(c, &decoded.PrimaryKey, maxCatalogBytes, "primary key")
		case 1:
			decoded.Schema = new(schemaMeta)
			err = decodeSchemaMetaVibe(c, decoded.Schema)
		case 2:
			err = decodeIndexListVibe(c, &decoded.Indexes)
		case 3:
			err = decodeBoundedCatalogString(c, &decoded.Storage, maxCatalogBytes, "storage identity")
		case 4:
			err = c.Bool(&decoded.Materialized)
		case 5:
			err = c.Uint(&decoded.SealedRecoveryJournalBytes)
		case 6:
			err = decodeStringListVibe(c, &decoded.PrimaryKeys, maxPrimaryKeyColumns, "primary keys")
		case 7:
			err = decodeStringListVibe(c, &decoded.Checks, 64, "check constraints")
		case 8:
			err = decodeForeignKeyListVibe(c, &decoded.ForeignKeys)
		case 9:
			decoded.MaterializedView = new(materializedViewMeta)
			err = decodeMaterializedViewMetaVibe(c, decoded.MaterializedView)
		case 10:
			decoded.Stats = new(TableStats)
			err = decodeTableStatsVibe(c, decoded.Stats)
		case 11:
			err = c.Bool(&decoded.Columnar)
		case 12:
			err = decodeStringListVibe(c, &decoded.CheckNames, 64, "check constraint names")
		case 13:
			err = decodeTriggers(c, &decoded.Triggers)
		case 14:
			decoded.Partitioning = new(tablePartitionMeta)
			err = decodePartitioningMetaVibe(c, decoded.Partitioning)
		}
		if err != nil {
			return err
		}
	}
	dst.PrimaryKey = decoded.PrimaryKey
	dst.PrimaryKeys = decoded.PrimaryKeys
	dst.Schema = decoded.Schema
	dst.Indexes = decoded.Indexes
	dst.Triggers = decoded.Triggers
	dst.Checks = decoded.Checks
	dst.CheckNames = decoded.CheckNames
	dst.ForeignKeys = decoded.ForeignKeys
	dst.Storage = decoded.Storage
	dst.Materialized = decoded.Materialized
	dst.Columnar = decoded.Columnar
	dst.SealedRecoveryJournalBytes = decoded.SealedRecoveryJournalBytes
	dst.MaterializedView = decoded.MaterializedView
	dst.Stats = decoded.Stats
	dst.Partitioning = decoded.Partitioning
	dst.invalidateCompiledConstraints()
	return nil
}

func decodePartitioningMetaVibe(c *vibejson.DecodeCursor, dst *tablePartitionMeta) error {
	if err := c.BeginObject("table partitioning metadata"); err != nil {
		return errors.New("vibedb: SQL catalog partitioning must be a JSON object")
	}
	var decoded tablePartitionMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := partitioningFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("partitioning metadata", name)
		}
		if err := markCatalogField(&seen, index, "partitioning metadata", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = decodeBoundedCatalogString(c, &decoded.KeyColumn, maxCatalogTableNameBytes, "partition key_column")
		case 1:
			err = decodeBoundedCatalogString(c, &decoded.KeyType, 64, "partition key_type")
		case 2:
			err = c.Int(&decoded.RetentionNS)
		case 3:
			err = c.Int(&decoded.IntervalNS)
		case 4:
			err = decodeStringListVibe(c, &decoded.ClusterBy, 64, "partition cluster_by")
		case 5:
			err = decodeStringListVibe(c, &decoded.SkipColumns, 128, "partition skip_columns")
		case 6:
			err = decodeBoundedCatalogString(c, &decoded.DefaultChild, maxCatalogTableNameBytes, "partition default_child")
		case 7:
			err = decodeChildPartitionListVibe(c, &decoded.Children)
		case 8:
			err = decodeBoundedCatalogString(c, &decoded.Parent, maxCatalogTableNameBytes, "partition parent")
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeChildPartitionListVibe(c *vibejson.DecodeCursor, dst *[]childPartitionMeta) error {
	null, err := c.Null()
	if err != nil {
		return err
	}
	if null {
		*dst = nil
		return nil
	}
	if err := c.BeginArray("child partitions"); err != nil {
		return errors.New("vibedb: SQL catalog partitioning children must be a JSON array")
	}
	var out []childPartitionMeta
	for first := true; ; first = false {
		ok, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if len(out) >= maxCatalogTables {
			return errors.New("vibedb: SQL catalog child partition count exceeds table budget")
		}
		var ch childPartitionMeta
		if err := decodeChildPartitionMetaVibe(c, &ch); err != nil {
			return err
		}
		out = append(out, ch)
	}
	*dst = out
	return nil
}

func decodeChildPartitionMetaVibe(c *vibejson.DecodeCursor, dst *childPartitionMeta) error {
	if err := c.BeginObject("child partition metadata"); err != nil {
		return errors.New("vibedb: SQL catalog child partition entry must be a JSON object")
	}
	var decoded childPartitionMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := childPartitionFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("child partition metadata", name)
		}
		if err := markCatalogField(&seen, index, "child partition metadata", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = decodeBoundedCatalogString(c, &decoded.Name, maxCatalogTableNameBytes, "child partition name")
		case 1:
			err = decodeBoundedCatalogString(c, &decoded.Lower, maxCatalogTableNameBytes, "child partition lower")
		case 2:
			err = decodeBoundedCatalogString(c, &decoded.Upper, maxCatalogTableNameBytes, "child partition upper")
		case 3:
			err = c.Bool(&decoded.HasLower)
		case 4:
			err = c.Bool(&decoded.HasUpper)
		case 5:
			err = c.Int(&decoded.LowerNum)
		case 6:
			err = c.Int(&decoded.UpperNum)
		case 7:
			err = c.Bool(&decoded.IsNumeric)
		}
		if err != nil {
			return err
		}
	}
	if seen&1 == 0 || decoded.Name == "" {
		return errors.New("vibedb: SQL catalog child partition entry is missing name")
	}
	*dst = decoded
	return nil
}

func decodeMaterializedViewMetaVibe(c *vibejson.DecodeCursor, dst *materializedViewMeta) error {
	if err := c.BeginObject("materialized view metadata"); err != nil {
		return errors.New("vibedb: SQL catalog materialized_view must be a JSON object")
	}
	var decoded materializedViewMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := materializedViewMetaFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("materialized view metadata", name)
		}
		if err := markCatalogField(&seen, index, "materialized view metadata", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = decodeBoundedCatalogString(c, &decoded.Query, maxCatalogViewQueryBytes, "materialized view query")
		case 1:
			err = decodeStringListVibe(c, &decoded.Columns, maxCatalogViewColumns, "materialized view columns")
		case 2:
			err = decodeStringListVibe(c, &decoded.Outputs, maxCatalogViewColumns, "materialized view outputs")
		case 3:
			err = c.Bool(&decoded.Populated)
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeTableStatsVibe(c *vibejson.DecodeCursor, dst *TableStats) error {
	if err := c.BeginObject("table stats"); err != nil {
		return errors.New("vibedb: SQL catalog stats must be a JSON object")
	}
	var decoded TableStats
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := tableStatsFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("table stats", name)
		}
		if err := markCatalogField(&seen, index, "table stats", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = c.Uint(&decoded.RowCount)
		case 1:
			err = c.Int(&decoded.UpdatedUnixNano)
		case 2:
			err = decodeColumnStatsListVibe(c, &decoded.Columns)
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeColumnStatsListVibe(c *vibejson.DecodeCursor, dst *[]ColumnStats) error {
	null, err := c.Null()
	if err != nil {
		return err
	}
	if null {
		*dst = nil
		return nil
	}
	if err := c.BeginArray("column stats"); err != nil {
		return errors.New("vibedb: SQL catalog stats columns must be a JSON array")
	}
	var out []ColumnStats
	for first := true; ; first = false {
		ok, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if len(out) >= 1024 {
			return errors.New("vibedb: SQL catalog column stats count exceeds bound")
		}
		var col ColumnStats
		if err := decodeColumnStatsVibe(c, &col); err != nil {
			return err
		}
		out = append(out, col)
	}
	*dst = out
	return nil
}

func decodeColumnStatsVibe(c *vibejson.DecodeCursor, dst *ColumnStats) error {
	if err := c.BeginObject("column stats entry"); err != nil {
		return errors.New("vibedb: SQL catalog column stats entry must be a JSON object")
	}
	var decoded ColumnStats
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := columnStatsFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("column stats entry", name)
		}
		if err := markCatalogField(&seen, index, "column stats entry", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = decodeBoundedCatalogString(c, &decoded.Name, maxCatalogTableNameBytes, "column stats name")
		case 1:
			err = c.Uint(&decoded.NullCount)
		case 2:
			err = c.Uint(&decoded.NonNullCount)
		case 3:
			err = c.Uint(&decoded.DistinctEstimate)
		case 4:
			err = decodeBoundedCatalogString(c, &decoded.MinJSON, maxCatalogBytes, "column stats min")
		case 5:
			err = decodeBoundedCatalogString(c, &decoded.MaxJSON, maxCatalogBytes, "column stats max")
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeForeignKeyListVibe(c *vibejson.DecodeCursor, dst *[]foreignKeyMeta) error {
	null, err := c.Null()
	if err != nil {
		return err
	}
	if null {
		*dst = nil
		return nil
	}
	if err := c.BeginArray("foreign keys"); err != nil {
		return errors.New("vibedb: SQL catalog foreign_keys must be a JSON array")
	}
	var out []foreignKeyMeta
	for first := true; ; first = false {
		ok, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if len(out) >= 128 {
			return errors.New("vibedb: SQL catalog foreign key count exceeds bound")
		}
		var fk foreignKeyMeta
		if err := decodeForeignKeyMetaVibe(c, &fk); err != nil {
			return err
		}
		out = append(out, fk)
	}
	*dst = out
	return nil
}

func decodeForeignKeyMetaVibe(c *vibejson.DecodeCursor, dst *foreignKeyMeta) error {
	if err := c.BeginObject("foreign key metadata"); err != nil {
		return errors.New("vibedb: SQL catalog foreign key metadata must be a JSON object")
	}
	var decoded foreignKeyMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := foreignKeyMetaFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("foreign key metadata", name)
		}
		if err := markCatalogField(&seen, index, "foreign key metadata", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = decodeBoundedCatalogString(c, &decoded.Name, maxCatalogTableNameBytes, "foreign key name")
		case 1:
			err = decodeStringListVibe(c, &decoded.Columns, 16, "foreign key columns")
		case 2:
			err = decodeBoundedCatalogString(c, &decoded.RefTable, maxCatalogTableNameBytes, "foreign key ref_table")
		case 3:
			err = decodeStringListVibe(c, &decoded.RefColumns, 16, "foreign key ref_columns")
		case 4:
			err = decodeBoundedCatalogString(c, &decoded.OnDelete, 32, "foreign key on_delete")
		case 5:
			err = decodeBoundedCatalogString(c, &decoded.OnUpdate, 32, "foreign key on_update")
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeViewMetaVibe(c *vibejson.DecodeCursor, dst *viewMeta) error {
	if err := c.BeginObject("SQL catalog view metadata"); err != nil {
		return errors.New("vibedb: SQL catalog view metadata must be a JSON object")
	}
	var decoded viewMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := viewMetaFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("view metadata", name)
		}
		if err := markCatalogField(&seen, index, "view metadata", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = decodeBoundedCatalogString(c, &decoded.Query, maxCatalogViewQueryBytes, "view query")
		case 1:
			err = decodeStringListVibe(c, &decoded.Columns, maxCatalogViewColumns, "view columns")
		case 2:
			err = decodeStringListVibe(c, &decoded.Outputs, maxCatalogViewColumns, "view outputs")
		case 3:
			err = decodeStringListVibe(c, &decoded.ViewDependencies, maxCatalogViewDependencies, "view dependencies")
		case 4:
			err = decodeStringListVibe(c, &decoded.TableDependencies, maxCatalogViewDependencies, "table dependencies")
		}
		if err != nil {
			return err
		}
	}
	if seen&1 == 0 {
		return fmt.Errorf("vibedb: SQL catalog view metadata is missing member %q", "query")
	}
	if seen&(1<<2) == 0 {
		return fmt.Errorf("vibedb: SQL catalog view metadata is missing member %q", "outputs")
	}
	*dst = decoded
	return nil
}

func decodeSchemaMetaVibe(c *vibejson.DecodeCursor, dst *schemaMeta) error {
	if err := c.BeginObject("SQL catalog schema"); err != nil {
		return errors.New("vibedb: SQL catalog schema must be a JSON object")
	}
	var decoded schemaMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := schemaMetaFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("schema", name)
		}
		if err := markCatalogField(&seen, index, "schema", name); err != nil {
			return err
		}
		if index == 0 {
			err = c.Uint(&decoded.Root)
		} else {
			err = decodeSchemaFieldsVibe(c, &decoded.Fields)
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeSchemaFieldsVibe(c *vibejson.DecodeCursor, dst *[]schemaFieldMeta) error {
	if err := c.BeginArray("SQL catalog schema fields"); err != nil {
		return errors.New("vibedb: SQL catalog schema fields must be a JSON array")
	}
	decoded := make([]schemaFieldMeta, 0)
	for first := true; ; first = false {
		more, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !more {
			break
		}
		if len(decoded) >= storeio.PageCatalogMaxSchemaFields {
			return fmt.Errorf("vibedb: SQL catalog schema fields exceeds the format limit of %d", storeio.PageCatalogMaxSchemaFields)
		}
		var field schemaFieldMeta
		if err := decodeSchemaFieldVibe(c, &field); err != nil {
			return err
		}
		decoded = append(decoded, field)
	}
	*dst = decoded
	return nil
}

func decodeSchemaFieldVibe(c *vibejson.DecodeCursor, dst *schemaFieldMeta) error {
	if err := c.BeginObject("SQL catalog schema field"); err != nil {
		return errors.New("vibedb: SQL catalog schema field must be a JSON object")
	}
	var decoded schemaFieldMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := schemaFieldFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("schema field", name)
		}
		if err := markCatalogField(&seen, index, "schema field", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = decodeBoundedCatalogString(c, &decoded.Path, maxCatalogBytes, "schema field path")
		case 1:
			err = c.Uint(&decoded.Types)
		case 2:
			err = c.Bool(&decoded.Required)
		case 3:
			err = decodeBoundedCatalogString(c, &decoded.DefaultSQL, maxCatalogBytes, "schema field default")
		case 4:
			err = decodeBoundedCatalogString(c, &decoded.Identity, maxCatalogBytes, "schema field identity")
		case 5:
			err = decodeBoundedCatalogString(c, &decoded.IdentitySequence, maxCatalogBytes, "schema field identity sequence")
		case 6:
			err = decodeBoundedCatalogString(c, &decoded.GeneratedExpr, maxCatalogBytes, "schema field generated expression")
		case 7:
			err = c.Bool(&decoded.ExactNumeric)
		case 8:
			err = decodeBoundedCatalogString(c, &decoded.SQLType, maxCatalogBytes, "schema field SQL type")
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeIndexListVibe(c *vibejson.DecodeCursor, dst *[]indexMeta) error {
	if err := c.BeginArray("SQL catalog indexes"); err != nil {
		return errors.New("vibedb: SQL catalog indexes must be a JSON array")
	}
	decoded := make([]indexMeta, 0)
	for first := true; ; first = false {
		more, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !more {
			break
		}
		if len(decoded) >= storeio.PageCatalogMaxLogicalIndexes {
			return fmt.Errorf("vibedb: SQL catalog indexes exceeds the format limit of %d", storeio.PageCatalogMaxLogicalIndexes)
		}
		var index indexMeta
		if err := decodeIndexMetaVibe(c, &index); err != nil {
			return err
		}
		decoded = append(decoded, index)
	}
	*dst = decoded
	return nil
}

func decodeIndexMetaVibe(c *vibejson.DecodeCursor, dst *indexMeta) error {
	if err := c.BeginObject("SQL catalog index"); err != nil {
		return errors.New("vibedb: SQL catalog index must be a JSON object")
	}
	var decoded indexMeta
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := indexMetaFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("index", name)
		}
		if err := markCatalogField(&seen, index, "index", name); err != nil {
			return err
		}
		switch index {
		case 0:
			err = decodeBoundedCatalogString(c, &decoded.Name, maxCatalogBytes, "index name")
		case 1:
			err = decodeStringListVibe(c, &decoded.Paths, storeio.PageCatalogMaxIndexColumns, "index paths")
		case 2:
			err = c.Bool(&decoded.Unique)
		case 3:
			err = decodeBoundedCatalogString(c, &decoded.Method, maxCatalogBytes, "index method")
			if err == nil && decoded.Method != indexMethodTin {
				err = fmt.Errorf("vibedb: SQL catalog index method %q is not supported", decoded.Method)
			}
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
	return nil
}

func decodeStringListVibe(c *vibejson.DecodeCursor, dst *[]string, limit int, kind string) error {
	if err := c.BeginArray("SQL catalog " + kind); err != nil {
		return fmt.Errorf("vibedb: SQL catalog %s must be a JSON array", kind)
	}
	decoded := make([]string, 0)
	for first := true; ; first = false {
		more, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !more {
			break
		}
		if len(decoded) >= limit {
			return fmt.Errorf("vibedb: SQL catalog %s exceeds the format limit of %d", kind, limit)
		}
		var value string
		if err := decodeBoundedCatalogString(c, &value, maxCatalogBytes, kind); err != nil {
			return err
		}
		decoded = append(decoded, value)
	}
	*dst = decoded
	return nil
}

func decodeBoundedCatalogString(c *vibejson.DecodeCursor, dst *string, maximum int, kind string) error {
	encodedMaximum := maximum*maxCanonicalJSONStringExpansion + 2
	if err := checkReplicatedValueByteBound(c, encodedMaximum, fmt.Sprintf("vibedb: SQL catalog %s exceeds its encoded byte bound", kind)); err != nil {
		return err
	}
	var decoded string
	if err := c.String(&decoded); err != nil {
		return err
	}
	if len(decoded) > maximum {
		return fmt.Errorf("vibedb: SQL catalog %s exceeds its decoded byte bound", kind)
	}
	*dst = strings.Clone(decoded)
	return nil
}

func markCatalogField(seen *uint64, index int, kind, name string) error {
	bit := uint64(1) << uint(index)
	if *seen&bit != 0 {
		return duplicateCatalogMember(kind, name)
	}
	*seen |= bit
	return nil
}

func duplicateCatalogMember(kind, name string) error {
	return fmt.Errorf("vibedb: SQL catalog %s has duplicate member %q", kind, name)
}

func unknownCatalogMember(kind, name string) error {
	return fmt.Errorf("vibedb: SQL catalog %s has unknown member %q", kind, name)
}

func checkReplicatedValueByteBound(
	c *vibejson.DecodeCursor,
	maximum int,
	message string,
) error {
	if c == nil || maximum <= 0 {
		return errors.New(message)
	}
	probe := *c
	raw, err := probe.Raw()
	if err != nil {
		return err
	}
	if len(raw.Bytes()) > maximum {
		return errors.New(message)
	}
	return nil
}
