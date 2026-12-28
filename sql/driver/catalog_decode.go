package driver

import (
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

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
			err = decodeOptionalCatalogList(c, &decoded.ForeignKeys, "foreign_keys", 128,
				"foreign key count exceeds bound")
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
			err = decodeOptionalCatalogList(c, &decoded.Children, "partitioning children", maxCatalogTables,
				"child partition count exceeds table budget")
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
			err = decodeOptionalCatalogList(c, &decoded.Columns, "stats columns", 1024,
				"column stats count exceeds bound")
		}
		if err != nil {
			return err
		}
	}
	*dst = decoded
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
