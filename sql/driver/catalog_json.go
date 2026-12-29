package driver

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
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
	w = appendCatalogMap(w, catalog.Tables, appendTableMeta)
	if catalog.Views.len() != 0 {
		w = w.RawUnchecked(`,"views":`)
		w = appendCatalogMap(w, catalog.Views, appendViewMeta)
	}
	if catalog.PropertyGraphs.len() != 0 {
		w = w.RawUnchecked(`,"property_graphs":`)
		w = appendCatalogMap(w, catalog.PropertyGraphs, appendPropertyGraphMeta)
	}
	if catalog.Sequences.len() != 0 {
		w = w.RawUnchecked(`,"sequences":`)
		w = appendCatalogMap(w, catalog.Sequences, appendSequenceMeta)
	}
	if catalog.Roles.len() != 0 {
		w = w.RawUnchecked(`,"roles":`)
		w = appendCatalogMap(w, catalog.Roles, appendRoleMeta)
	}
	if catalog.Grants.len() != 0 {
		w = w.RawUnchecked(`,"grants":`)
		w = appendCatalogGrants(w, catalog.Grants)
	}
	if cat := (*catalogFile)(c); cat.hasAnyClusterMetadata() {
		if codec := currentClusterCodec(); codec != nil {
			w = codec.AppendCatalogExtensions(w, catalogHost{c: cat})
		} else {
			w = appendCatalogClusterMetadata(w, cat)
		}
	}
	if !catalog.Settings.Empty() {
		w = w.RawUnchecked(`,"settings":`).RawBytesUnchecked(encodeSettingsCatalog(catalog.Settings))
	}
	if catalog.FormatVersion != "" {
		w = w.RawUnchecked(`,"format_version":`).String(catalog.FormatVersion)
	}
	return w.RawByteUnchecked('}')
}

func appendCatalogMap[T any](
	w vibejson.TrustedAppender, values *nameTable[*T],
	appendValue func(vibejson.TrustedAppender, *T) vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	w = w.RawByteUnchecked('{')
	var stackNames [linearNameLimit]string
	names := values.sortedNames(stackNames[:0])
	for ordinal, name := range names {
		if ordinal != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.String(name).RawByteUnchecked(':')
		if value := values.get(name); value == nil {
			w = w.RawUnchecked("null")
		} else {
			w = appendValue(w, value)
		}
	}
	return w.RawByteUnchecked('}')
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
			err = decodeCatalogMap(c, &decoded.Tables, "tables", "table", checkCatalogTableCount)
		case 2:
			err = decodeCatalogMap(c, &decoded.Views, "views", "view", checkCatalogViewCount)
		case 3:
			if codec := currentClusterCodec(); codec != nil {
				err = codec.DecodeCatalogExtension(c, clusterExtShardStore, catalogHost{c: &decoded})
			} else {
				decoded.ShardStore = new(ShardStoreIdentity)
				err = checkReplicatedValueByteBound(c, maxShardStoreIdentityJSONBytes, "vibedb: shard store identity exceeds its byte bound")
				if err == nil {
					err = decodeShardStoreIdentityVibe(c, decoded.ShardStore)
				}
			}
		case 4:
			if codec := currentClusterCodec(); codec != nil {
				err = codec.DecodeCatalogExtension(c, clusterExtShardStoreFence, catalogHost{c: &decoded})
			} else {
				decoded.ShardStoreFence = new(ShardStoreFence)
				err = checkReplicatedValueByteBound(c, maxShardStoreFenceJSONBytes, "vibedb: shard store fence exceeds its byte bound")
				if err == nil {
					err = decodeShardStoreFenceVibe(c, decoded.ShardStoreFence)
				}
			}
		case 5:
			if codec := currentClusterCodec(); codec != nil {
				err = codec.DecodeCatalogExtension(c, clusterExtReplicatedShardStore, catalogHost{c: &decoded})
			} else {
				decoded.ReplicatedShardStore = new(ReplicatedShardStoreIdentity)
				err = checkReplicatedValueByteBound(c, maxReplicatedStoreJSONBytes, "vibedb: replicated shard store identity exceeds its byte bound")
				if err == nil {
					err = decodeReplicatedStoreIdentityVibe(c, decoded.ReplicatedShardStore)
				}
			}
		case 6:
			if codec := currentClusterCodec(); codec != nil {
				err = codec.DecodeCatalogExtension(c, clusterExtReplicatedApply, catalogHost{c: &decoded})
			} else {
				decoded.ReplicatedApply = new(replicatedApplyMeta)
				err = decodeReplicatedApplyMetaVibe(c, decoded.ReplicatedApply)
			}
		case 7:
			if codec := currentClusterCodec(); codec != nil {
				err = codec.DecodeCatalogExtension(c, clusterExtReplicatedChildApply, catalogHost{c: &decoded})
			} else {
				decoded.ReplicatedChildApply = new(replicatedApplyMeta)
				err = decodeReplicatedApplyMetaVibe(c, decoded.ReplicatedChildApply)
			}
		case 8:
			err = decodeCatalogMap(c, &decoded.Sequences, "sequences", "sequence", checkCatalogSequenceCount)
		case 9:
			err = decodeCatalogMap(c, &decoded.Roles, "roles", "role", checkCatalogRoleCount)
		case 10:
			err = decodeCatalogGrants(c, &decoded.Grants)
		case 12:
			err = decodeSettingsCatalog(c, &decoded.Settings)
		case 13:
			err = decodeCatalogMap(c, &decoded.PropertyGraphs, "property_graphs", "property graph", checkCatalogPropertyGraphCount)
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
	if codec := currentClusterCodec(); codec != nil {
		if err := codec.ValidateCatalogExtensions(catalogHost{c: &decoded}); err != nil {
			return fmt.Errorf("vibedb: SQL catalog replicated shard store: %w", err)
		}
	} else if err := validateReplicatedCatalog(decoded); err != nil {
		return fmt.Errorf("vibedb: SQL catalog replicated shard store: %w", err)
	}
	*dst = decoded
	return nil
}

func appendCatalogClusterMetadata(w vibejson.TrustedAppender, catalog *catalogFile) vibejson.TrustedAppender {
	if catalog.ShardStore != nil {
		w = w.RawUnchecked(`,"shard_store":`)
		w = appendShardStoreIdentity(w, *catalog.ShardStore)
	} else if len(catalog.shardStoreRaw) != 0 {
		w = w.RawUnchecked(`,"shard_store":`).RawBytesUnchecked(catalog.shardStoreRaw)
	}
	if catalog.ShardStoreFence != nil {
		w = w.RawUnchecked(`,"shard_store_fence":`)
		w = appendShardStoreFence(w, *catalog.ShardStoreFence)
	} else if len(catalog.shardStoreFenceRaw) != 0 {
		w = w.RawUnchecked(`,"shard_store_fence":`).RawBytesUnchecked(catalog.shardStoreFenceRaw)
	}
	if catalog.ReplicatedShardStore != nil {
		w = w.RawUnchecked(`,"replicated_shard_store":`)
		encoded := replicatedStoreIdentityVibe{identity: *catalog.ReplicatedShardStore}
		w = encoded.MarshalVibeJSON(w)
	} else if len(catalog.replicatedShardStoreRaw) != 0 {
		w = w.RawUnchecked(`,"replicated_shard_store":`).RawBytesUnchecked(catalog.replicatedShardStoreRaw)
	}
	if catalog.ReplicatedApply != nil {
		w = w.RawUnchecked(`,"replicated_apply":`)
		encoded := replicatedApplyMetaVibe{meta: *catalog.ReplicatedApply}
		w = encoded.MarshalVibeJSON(w)
	} else if len(catalog.replicatedApplyRaw) != 0 {
		w = w.RawUnchecked(`,"replicated_apply":`).RawBytesUnchecked(catalog.replicatedApplyRaw)
	}
	if catalog.ReplicatedChildApply != nil {
		w = w.RawUnchecked(`,"replicated_child_apply":`)
		encoded := replicatedApplyMetaVibe{meta: *catalog.ReplicatedChildApply}
		w = encoded.MarshalVibeJSON(w)
	} else if len(catalog.replicatedChildApplyRaw) != 0 {
		w = w.RawUnchecked(`,"replicated_child_apply":`).RawBytesUnchecked(catalog.replicatedChildApplyRaw)
	}
	return w
}

type catalogMapValue interface {
	tableMeta | viewMeta | propertyGraphMeta | sequenceMeta | roleMeta
}

func decodeCatalogMap[T catalogMapValue](
	c *vibejson.DecodeCursor, dst **nameTable[*T], section, entry string, checkCount func(int) error,
) error {
	if err := c.BeginObject(section); err != nil {
		return fmt.Errorf("vibedb: SQL catalog %ss must be a JSON object", entry)
	}
	decoded := newNameTable[*T](0)
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if _, duplicate := decoded.find(name); duplicate {
			return duplicateCatalogMember(section, name)
		}
		var meta *T
		switch any(meta).(type) {
		case *propertyGraphMeta:
			err = validatePropertyGraphName(name)
		case *roleMeta:
			err = validateCatalogRoleName(name)
		default:
			if len(name) > maxCatalogTableNameBytes {
				return fmt.Errorf("vibedb: SQL catalog %s name exceeds its byte bound", entry)
			}
		}
		if err != nil {
			return err
		}
		if err := checkCount(decoded.len() + 1); err != nil {
			return err
		}
		null, err := c.Null()
		if err != nil {
			return err
		}
		if null {
			if _, graph := any(meta).(*propertyGraphMeta); graph {
				return fmt.Errorf("vibedb: SQL catalog %s %q must not be null", entry, name)
			}
			decoded.set(strings.Clone(name), nil)
			continue
		}
		// Direct calls keep the cursor on the stack throughout the grammar.
		meta = new(T)
		switch m := any(meta).(type) {
		case *tableMeta:
			err = decodeTableMetaVibe(c, m)
		case *viewMeta:
			err = decodeViewMetaVibe(c, m)
		case *propertyGraphMeta:
			err = decodePropertyGraphMetaVibe(c, m)
		case *sequenceMeta:
			err = decodeSequenceMetaVibe(c, m)
		case *roleMeta:
			err = decodeRoleMetaVibe(c, m)
		}
		if err != nil {
			return fmt.Errorf("%s %q: %w", entry, name, err)
		}
		decoded.set(strings.Clone(name), meta)
	}
	*dst = decoded
	return nil
}
