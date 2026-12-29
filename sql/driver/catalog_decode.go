package driver

import (
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

// decodeVibeObject parses a strict JSON object whose fields are known in
// fields, rejecting duplicates and unknown keys and returning the seen bitmask.
func decodeVibeObject(
	c *vibejson.DecodeCursor,
	objectLabel string,
	errLabel string,
	fieldLabel string,
	fields vibejson.FieldSet,
	mark func(seen *uint64, index int, label string, name string) error,
	assign func(index int) error,
) (uint64, error) {
	if err := c.BeginObject(objectLabel); err != nil {
		return 0, errors.New("vibedb: " + errLabel + " must be a JSON object")
	}
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		index, known := fields.Lookup(name, true)
		if !known {
			return 0, unknownCatalogMember(fieldLabel, name)
		}
		if err := mark(&seen, index, fieldLabel, name); err != nil {
			return 0, err
		}
		if err := assign(index); err != nil {
			return 0, err
		}
	}
	return seen, nil
}

func decodeCatalogObject(
	c *vibejson.DecodeCursor,
	objectLabel string,
	errLabel string,
	fieldLabel string,
	fields vibejson.FieldSet,
	assign func(index int) error,
) (uint64, error) {
	return decodeVibeObject(c, objectLabel, errLabel, fieldLabel, fields, markCatalogField, assign)
}

func decodeBoundedCatalogArray[T any](
	c *vibejson.DecodeCursor,
	label string,
	maxLen int,
	dst *[]T,
	elem func(*vibejson.DecodeCursor, *T) error,
) error {
	if err := c.BeginArray(label); err != nil {
		return errors.New("vibedb: " + label + " must be a JSON array")
	}
	decoded := make([]T, 0)
	for first := true; ; first = false {
		more, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !more {
			break
		}
		if len(decoded) >= maxLen {
			return fmt.Errorf("vibedb: %s exceeds the format limit of %d", label, maxLen)
		}
		var item T
		if err := elem(c, &item); err != nil {
			return err
		}
		decoded = append(decoded, item)
	}
	*dst = decoded
	return nil
}

func decodePropertyGraphMetaVibe(c *vibejson.DecodeCursor, dst *propertyGraphMeta) error {
	var decoded propertyGraphMeta
	seen, err := decodeCatalogObject(c, "SQL catalog property graph metadata", "SQL catalog property graph metadata", "property_graph", propertyGraphMetaFields, func(index int) error {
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
		return nil
	})
	if err != nil {
		return err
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

func decodeSequenceMetaVibe(c *vibejson.DecodeCursor, dst *sequenceMeta) error {
	var decoded sequenceMeta
	_, err := decodeCatalogObject(c, "SQL catalog sequence metadata", "SQL catalog sequence metadata", "sequence", sequenceMetaFields, func(index int) error {
		switch index {
		case 0:
			return c.Int(&decoded.Increment)
		case 1:
			return c.Int(&decoded.MinValue)
		case 2:
			return c.Int(&decoded.MaxValue)
		case 3:
			return c.Int(&decoded.Start)
		case 4:
			return c.Int(&decoded.Cache)
		case 5:
			return c.Bool(&decoded.Cycle)
		case 6:
			return c.Bool(&decoded.Called)
		case 7:
			return c.Int(&decoded.Last)
		case 8:
			return c.Uint(&decoded.Version)
		case 9:
			return decodeBoundedCatalogString(c, &decoded.OwnerTable, maxCatalogTableNameBytes, "sequence owner_table")
		case 10:
			return decodeBoundedCatalogString(c, &decoded.OwnerColumn, maxCatalogTableNameBytes, "sequence owner_column")
		case 11:
			return decodeBoundedCatalogString(c, &decoded.DataType, 32, "sequence data_type")
		}
		return nil
	})
	if err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeTableMetaVibe(c *vibejson.DecodeCursor, dst *tableMeta) error {
	var decoded tableMeta
	_, err := decodeCatalogObject(c, "SQL catalog table metadata", "SQL catalog table metadata", "table metadata", tableMetaFields, func(index int) error {
		switch index {
		case 0:
			return decodeBoundedCatalogString(c, &decoded.PrimaryKey, maxCatalogBytes, "primary key")
		case 1:
			decoded.Schema = new(schemaMeta)
			return decodeSchemaMetaVibe(c, decoded.Schema)
		case 2:
			return decodeIndexListVibe(c, &decoded.Indexes)
		case 3:
			return decodeBoundedCatalogString(c, &decoded.Storage, maxCatalogBytes, "storage identity")
		case 4:
			return c.Bool(&decoded.Materialized)
		case 5:
			return c.Uint(&decoded.SealedRecoveryJournalBytes)
		case 6:
			return decodeStringListVibe(c, &decoded.PrimaryKeys, maxPrimaryKeyColumns, "primary keys")
		case 7:
			return decodeStringListVibe(c, &decoded.Checks, 64, "check constraints")
		case 8:
			return decodeOptionalCatalogList(c, &decoded.ForeignKeys, "foreign_keys", 128,
				"foreign key count exceeds bound")
		case 9:
			decoded.MaterializedView = new(materializedViewMeta)
			return decodeMaterializedViewMetaVibe(c, decoded.MaterializedView)
		case 10:
			decoded.Stats = new(TableStats)
			return decodeTableStatsVibe(c, decoded.Stats)
		case 11:
			return c.Bool(&decoded.Columnar)
		case 12:
			return decodeStringListVibe(c, &decoded.CheckNames, 64, "check constraint names")
		case 13:
			return decodeTriggers(c, &decoded.Triggers)
		case 14:
			decoded.Partitioning = new(tablePartitionMeta)
			return decodePartitioningMetaVibe(c, decoded.Partitioning)
		}
		return nil
	})
	if err != nil {
		return err
	}
	assignTableMeta(dst, &decoded)
	return nil
}

// assignTableMeta copies every persisted field of tableMeta without copying
// its embedded atomic cache fields, then invalidates the destination caches.
func assignTableMeta(dst, src *tableMeta) {
	dst.PrimaryKey = src.PrimaryKey
	dst.PrimaryKeys = src.PrimaryKeys
	dst.Schema = src.Schema
	dst.Indexes = src.Indexes
	dst.Triggers = src.Triggers
	dst.Checks = src.Checks
	dst.CheckNames = src.CheckNames
	dst.ForeignKeys = src.ForeignKeys
	dst.Storage = src.Storage
	dst.Materialized = src.Materialized
	dst.Columnar = src.Columnar
	dst.SealedRecoveryJournalBytes = src.SealedRecoveryJournalBytes
	dst.MaterializedView = src.MaterializedView
	dst.Stats = src.Stats
	dst.Partitioning = src.Partitioning
	dst.invalidateCompiledConstraints()
}

func decodePartitioningMetaVibe(c *vibejson.DecodeCursor, dst *tablePartitionMeta) error {
	var decoded tablePartitionMeta
	_, err := decodeCatalogObject(c, "table partitioning metadata", "SQL catalog partitioning", "partitioning metadata", partitioningFields, func(index int) error {
		switch index {
		case 0:
			return decodeBoundedCatalogString(c, &decoded.KeyColumn, maxCatalogTableNameBytes, "partition key_column")
		case 1:
			return decodeBoundedCatalogString(c, &decoded.KeyType, 64, "partition key_type")
		case 2:
			return c.Int(&decoded.RetentionNS)
		case 3:
			return c.Int(&decoded.IntervalNS)
		case 4:
			return decodeStringListVibe(c, &decoded.ClusterBy, 64, "partition cluster_by")
		case 5:
			return decodeStringListVibe(c, &decoded.SkipColumns, 128, "partition skip_columns")
		case 6:
			return decodeBoundedCatalogString(c, &decoded.DefaultChild, maxCatalogTableNameBytes, "partition default_child")
		case 7:
			return decodeOptionalCatalogList(c, &decoded.Children, "partitioning children", maxCatalogTables,
				"child partition count exceeds table budget")
		case 8:
			return decodeBoundedCatalogString(c, &decoded.Parent, maxCatalogTableNameBytes, "partition parent")
		}
		return nil
	})
	if err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeChildPartitionMetaVibe(c *vibejson.DecodeCursor, dst *childPartitionMeta) error {
	var decoded childPartitionMeta
	seen, err := decodeCatalogObject(c, "child partition metadata", "SQL catalog child partition entry", "child partition metadata", childPartitionFields, func(index int) error {
		switch index {
		case 0:
			return decodeBoundedCatalogString(c, &decoded.Name, maxCatalogTableNameBytes, "child partition name")
		case 1:
			return decodeBoundedCatalogString(c, &decoded.Lower, maxCatalogTableNameBytes, "child partition lower")
		case 2:
			return decodeBoundedCatalogString(c, &decoded.Upper, maxCatalogTableNameBytes, "child partition upper")
		case 3:
			return c.Bool(&decoded.HasLower)
		case 4:
			return c.Bool(&decoded.HasUpper)
		case 5:
			return c.Int(&decoded.LowerNum)
		case 6:
			return c.Int(&decoded.UpperNum)
		case 7:
			return c.Bool(&decoded.IsNumeric)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if seen&1 == 0 || decoded.Name == "" {
		return errors.New("vibedb: SQL catalog child partition entry is missing name")
	}
	*dst = decoded
	return nil
}

func decodeMaterializedViewMetaVibe(c *vibejson.DecodeCursor, dst *materializedViewMeta) error {
	var decoded materializedViewMeta
	_, err := decodeCatalogObject(c, "materialized view metadata", "SQL catalog materialized_view", "materialized view metadata", materializedViewMetaFields, func(index int) error {
		switch index {
		case 0:
			return decodeBoundedCatalogString(c, &decoded.Query, maxCatalogViewQueryBytes, "materialized view query")
		case 1:
			return decodeStringListVibe(c, &decoded.Columns, maxCatalogViewColumns, "materialized view columns")
		case 2:
			return decodeStringListVibe(c, &decoded.Outputs, maxCatalogViewColumns, "materialized view outputs")
		case 3:
			return c.Bool(&decoded.Populated)
		}
		return nil
	})
	if err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeTableStatsVibe(c *vibejson.DecodeCursor, dst *TableStats) error {
	var decoded TableStats
	_, err := decodeCatalogObject(c, "table stats", "SQL catalog stats", "table stats", tableStatsFields, func(index int) error {
		switch index {
		case 0:
			return c.Uint(&decoded.RowCount)
		case 1:
			return c.Int(&decoded.UpdatedUnixNano)
		case 2:
			return decodeOptionalCatalogList(c, &decoded.Columns, "stats columns", 1024,
				"column stats count exceeds bound")
		}
		return nil
	})
	if err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeColumnStatsVibe(c *vibejson.DecodeCursor, dst *ColumnStats) error {
	var decoded ColumnStats
	_, err := decodeCatalogObject(c, "column stats entry", "SQL catalog column stats entry", "column stats entry", columnStatsFields, func(index int) error {
		switch index {
		case 0:
			return decodeBoundedCatalogString(c, &decoded.Name, maxCatalogTableNameBytes, "column stats name")
		case 1:
			return c.Uint(&decoded.NullCount)
		case 2:
			return c.Uint(&decoded.NonNullCount)
		case 3:
			return c.Uint(&decoded.DistinctEstimate)
		case 4:
			return decodeBoundedCatalogString(c, &decoded.MinJSON, maxCatalogBytes, "column stats min")
		case 5:
			return decodeBoundedCatalogString(c, &decoded.MaxJSON, maxCatalogBytes, "column stats max")
		}
		return nil
	})
	if err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeForeignKeyMetaVibe(c *vibejson.DecodeCursor, dst *foreignKeyMeta) error {
	var decoded foreignKeyMeta
	_, err := decodeCatalogObject(c, "foreign key metadata", "SQL catalog foreign key metadata", "foreign key metadata", foreignKeyMetaFields, func(index int) error {
		switch index {
		case 0:
			return decodeBoundedCatalogString(c, &decoded.Name, maxCatalogTableNameBytes, "foreign key name")
		case 1:
			return decodeStringListVibe(c, &decoded.Columns, 16, "foreign key columns")
		case 2:
			return decodeBoundedCatalogString(c, &decoded.RefTable, maxCatalogTableNameBytes, "foreign key ref_table")
		case 3:
			return decodeStringListVibe(c, &decoded.RefColumns, 16, "foreign key ref_columns")
		case 4:
			return decodeBoundedCatalogString(c, &decoded.OnDelete, 32, "foreign key on_delete")
		case 5:
			return decodeBoundedCatalogString(c, &decoded.OnUpdate, 32, "foreign key on_update")
		}
		return nil
	})
	if err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeViewMetaVibe(c *vibejson.DecodeCursor, dst *viewMeta) error {
	var decoded viewMeta
	seen, err := decodeCatalogObject(c, "SQL catalog view metadata", "SQL catalog view metadata", "view metadata", viewMetaFields, func(index int) error {
		switch index {
		case 0:
			return decodeBoundedCatalogString(c, &decoded.Query, maxCatalogViewQueryBytes, "view query")
		case 1:
			return decodeStringListVibe(c, &decoded.Columns, maxCatalogViewColumns, "view columns")
		case 2:
			return decodeStringListVibe(c, &decoded.Outputs, maxCatalogViewColumns, "view outputs")
		case 3:
			return decodeStringListVibe(c, &decoded.ViewDependencies, maxCatalogViewDependencies, "view dependencies")
		case 4:
			return decodeStringListVibe(c, &decoded.TableDependencies, maxCatalogViewDependencies, "table dependencies")
		}
		return nil
	})
	if err != nil {
		return err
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
	var decoded schemaMeta
	_, err := decodeCatalogObject(c, "SQL catalog schema", "SQL catalog schema", "schema", schemaMetaFields, func(index int) error {
		if index == 0 {
			return c.Uint(&decoded.Root)
		}
		return decodeSchemaFieldsVibe(c, &decoded.Fields)
	})
	if err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeSchemaFieldsVibe(c *vibejson.DecodeCursor, dst *[]schemaFieldMeta) error {
	return decodeBoundedCatalogArray(c, "SQL catalog schema fields", storeio.PageCatalogMaxSchemaFields, dst, decodeSchemaFieldVibe)
}

func decodeSchemaFieldVibe(c *vibejson.DecodeCursor, dst *schemaFieldMeta) error {
	var decoded schemaFieldMeta
	_, err := decodeCatalogObject(c, "SQL catalog schema field", "SQL catalog schema field", "schema field", schemaFieldFields, func(index int) error {
		switch index {
		case 0:
			return decodeBoundedCatalogString(c, &decoded.Path, maxCatalogBytes, "schema field path")
		case 1:
			return c.Uint(&decoded.Types)
		case 2:
			return c.Bool(&decoded.Required)
		case 3:
			return decodeBoundedCatalogString(c, &decoded.DefaultSQL, maxCatalogBytes, "schema field default")
		case 4:
			return decodeBoundedCatalogString(c, &decoded.Identity, maxCatalogBytes, "schema field identity")
		case 5:
			return decodeBoundedCatalogString(c, &decoded.IdentitySequence, maxCatalogBytes, "schema field identity sequence")
		case 6:
			return decodeBoundedCatalogString(c, &decoded.GeneratedExpr, maxCatalogBytes, "schema field generated expression")
		case 7:
			return c.Bool(&decoded.ExactNumeric)
		case 8:
			return decodeBoundedCatalogString(c, &decoded.SQLType, maxCatalogBytes, "schema field SQL type")
		}
		return nil
	})
	if err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeIndexListVibe(c *vibejson.DecodeCursor, dst *[]indexMeta) error {
	return decodeBoundedCatalogArray(c, "SQL catalog indexes", storeio.PageCatalogMaxLogicalIndexes, dst, decodeIndexMetaVibe)
}

func decodeIndexMetaVibe(c *vibejson.DecodeCursor, dst *indexMeta) error {
	var decoded indexMeta
	_, err := decodeCatalogObject(c, "SQL catalog index", "SQL catalog index", "index", indexMetaFields, func(index int) error {
		switch index {
		case 0:
			return decodeBoundedCatalogString(c, &decoded.Name, maxCatalogBytes, "index name")
		case 1:
			return decodeStringListVibe(c, &decoded.Paths, storeio.PageCatalogMaxIndexColumns, "index paths")
		case 2:
			return c.Bool(&decoded.Unique)
		case 3:
			if err := decodeBoundedCatalogString(c, &decoded.Method, maxCatalogBytes, "index method"); err != nil {
				return err
			}
			if decoded.Method != indexMethodTin {
				return fmt.Errorf("vibedb: SQL catalog index method %q is not supported", decoded.Method)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	*dst = decoded
	return nil
}

// Optional metadata lists accept null and leave both null and [] as nil.
func decodeOptionalCatalogList[T childPartitionMeta | ColumnStats | foreignKeyMeta](
	c *vibejson.DecodeCursor, dst *[]T, field string, limit int, limitError string,
) error {
	null, err := c.Null()
	if err != nil {
		return err
	}
	if null {
		*dst = nil
		return nil
	}
	if err := c.BeginArray(field); err != nil {
		return fmt.Errorf("vibedb: SQL catalog %s must be a JSON array", field)
	}
	var out []T
	for first := true; ; first = false {
		more, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !more {
			*dst = out
			return nil
		}
		if len(out) >= limit {
			return errors.New("vibedb: SQL catalog " + limitError)
		}
		var item T
		switch v := any(&item).(type) {
		case *childPartitionMeta:
			err = decodeChildPartitionMetaVibe(c, v)
		case *ColumnStats:
			err = decodeColumnStatsVibe(c, v)
		case *foreignKeyMeta:
			err = decodeForeignKeyMetaVibe(c, v)
		}
		if err != nil {
			return err
		}
		out = append(out, item)
	}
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
