package driver

import (
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibejson"
)

// decodeVibeObject parses a strict JSON object whose fields are known in
// fields, rejecting duplicates and unknown keys and returning the seen bitmask.
func decodeVibeObject(
	c *vibejson.DecodeCursor,
	objectLabel, errLabel, fieldLabel string,
	fields vibejson.FieldSet,
	mark func(seen *uint64, index int, label, name string) error,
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
			return seen, nil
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
}

type catField struct {
	dst   any // *string, *int64, *uint64, *uint16, *bool, *[]string, or func() error
	limit int
	name  string
}

func decodeCatalogStruct(c *vibejson.DecodeCursor, label, fieldLabel string, fields vibejson.FieldSet, spec []catField) (uint64, error) {
	return decodeVibeObject(c, label, label, fieldLabel, fields, markCatalogField, func(i int) error {
		f := spec[i]
		switch p := f.dst.(type) {
		case *string:
			return decodeBoundedCatalogString(c, p, f.limit, f.name)
		case *[]string:
			return decodeStringListVibe(c, p, f.limit, f.name)
		case *int64:
			return c.Int(p)
		case *uint64:
			return c.Uint(p)
		case *uint16:
			return c.Uint(p)
		case *bool:
			return c.Bool(p)
		case func() error:
			return p()
		}
		return nil
	})
}

func decodeBoundedCatalogArray[T any](
	c *vibejson.DecodeCursor,
	label string,
	maxLen int,
	dst *[]T,
	elem func(*vibejson.DecodeCursor, *T) error,
) error {
	return decodeBoundedArray(c, label, "vibedb: "+label+" must be a JSON array", fmt.Sprintf("vibedb: %s exceeds the format limit of %d", label, maxLen), maxLen, false, dst, elem)
}

func decodeBoundedArray[T any](
	c *vibejson.DecodeCursor,
	label, notArrayErr, limitErr string,
	maxLen int,
	allowNull bool,
	dst *[]T,
	elem func(*vibejson.DecodeCursor, *T) error,
) error {
	if allowNull {
		if null, err := c.Null(); err != nil || null {
			*dst = nil
			return err
		}
	}
	if err := c.BeginArray(label); err != nil {
		return errors.New(notArrayErr)
	}
	var decoded []T
	if !allowNull {
		decoded = make([]T, 0)
	}
	for first := true; ; first = false {
		more, err := c.NextElement(first)
		if err != nil || !more {
			if err == nil {
				*dst = decoded
			}
			return err
		}
		if len(decoded) >= maxLen {
			return errors.New(limitErr)
		}
		var item T
		if err := elem(c, &item); err != nil {
			return err
		}
		decoded = append(decoded, item)
	}
}

func decodePropertyGraphMetaVibe(c *vibejson.DecodeCursor, dst *propertyGraphMeta) error {
	var d propertyGraphMeta
	fields := [...]*string{&d.Vertices, &d.Edges, &d.VertexKey, &d.EdgeKey, &d.Source, &d.Target, &d.EdgeAlias, &d.EdgeWhere}
	seen, err := decodeVibeObject(c, "SQL catalog property graph metadata", "SQL catalog property graph metadata", "property_graph", propertyGraphMetaFields, markCatalogField, func(i int) error {
		var v string
		if err := c.String(&v); err != nil {
			return err
		}
		*fields[i] = strings.Clone(v)
		return nil
	})
	if err != nil {
		return err
	}
	for _, req := range [...]struct {
		bit  uint64
		val  string
		name string
	}{
		{1 << 0, d.Vertices, "vertices"},
		{1 << 1, d.Edges, "edges"},
		{1 << 4, d.Source, "source"},
		{1 << 5, d.Target, "target"},
	} {
		if seen&req.bit == 0 || req.val == "" {
			return errors.New("vibedb: property graph metadata is missing " + req.name)
		}
	}
	if (d.EdgeAlias == "") != (d.EdgeWhere == "") {
		return errors.New("vibedb: property graph edge_alias and edge_where must both be set or both empty")
	}
	if len(JoinPropertyGraphPredicate(d.EdgeAlias, d.EdgeWhere)) > maxCatalogPropertyGraphPredicateBytes {
		return fmt.Errorf("vibedb: property graph edge predicate exceeds %d bytes", maxCatalogPropertyGraphPredicateBytes)
	}
	*dst = d
	return nil
}

func decodeSequenceMetaVibe(c *vibejson.DecodeCursor, dst *sequenceMeta) error {
	var d sequenceMeta
	_, err := decodeCatalogStruct(c, "SQL catalog sequence metadata", "sequence", sequenceMetaFields, []catField{
		{dst: &d.Increment}, {dst: &d.MinValue}, {dst: &d.MaxValue}, {dst: &d.Start},
		{dst: &d.Cache}, {dst: &d.Cycle}, {dst: &d.Called}, {dst: &d.Last}, {dst: &d.Version},
		{&d.OwnerTable, maxCatalogTableNameBytes, "sequence owner_table"},
		{&d.OwnerColumn, maxCatalogTableNameBytes, "sequence owner_column"},
		{&d.DataType, 32, "sequence data_type"},
	})
	if err == nil {
		*dst = d
	}
	return err
}

func decodeTableMetaVibe(c *vibejson.DecodeCursor, dst *tableMeta) error {
	var d tableMeta
	_, err := decodeCatalogStruct(c, "SQL catalog table metadata", "table metadata", tableMetaFields, []catField{
		{&d.PrimaryKey, maxCatalogBytes, "primary key"},
		{dst: func() error { d.Schema = new(schemaMeta); return decodeSchemaMetaVibe(c, d.Schema) }},
		{dst: func() error {
			return decodeBoundedCatalogArray(c, "SQL catalog indexes", storeio.PageCatalogMaxLogicalIndexes, &d.Indexes, decodeIndexMetaVibe)
		}},
		{&d.Storage, maxCatalogBytes, "storage identity"},
		{dst: &d.Materialized},
		{dst: &d.SealedRecoveryJournalBytes},
		{&d.PrimaryKeys, maxPrimaryKeyColumns, "primary keys"},
		{&d.Checks, 64, "check constraints"},
		{dst: func() error {
			return decodeOptionalCatalogList(c, &d.ForeignKeys, "foreign_keys", 128, "foreign key count exceeds bound", decodeForeignKeyMetaVibe)
		}},
		{dst: func() error {
			d.MaterializedView = new(materializedViewMeta)
			return decodeMaterializedViewMetaVibe(c, d.MaterializedView)
		}},
		{dst: func() error { d.Stats = new(TableStats); return decodeTableStatsVibe(c, d.Stats) }},
		{dst: &d.Columnar},
		{&d.CheckNames, 64, "check constraint names"},
		{dst: func() error { return decodeTriggers(c, &d.Triggers) }},
		{dst: func() error {
			d.Partitioning = new(tablePartitionMeta)
			return decodePartitioningMetaVibe(c, d.Partitioning)
		}},
	})
	if err == nil {
		assignTableMeta(dst, &d)
	}
	return err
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
	var d tablePartitionMeta
	_, err := decodeCatalogStruct(c, "SQL catalog partitioning", "partitioning metadata", partitioningFields, []catField{
		{&d.KeyColumn, maxCatalogTableNameBytes, "partition key_column"},
		{&d.KeyType, 64, "partition key_type"},
		{dst: &d.RetentionNS}, {dst: &d.IntervalNS},
		{&d.ClusterBy, 64, "partition cluster_by"},
		{&d.SkipColumns, 128, "partition skip_columns"},
		{&d.DefaultChild, maxCatalogTableNameBytes, "partition default_child"},
		{dst: func() error {
			return decodeOptionalCatalogList(c, &d.Children, "partitioning children", maxCatalogTables, "child partition count exceeds table budget", decodeChildPartitionMetaVibe)
		}},
		{&d.Parent, maxCatalogTableNameBytes, "partition parent"},
	})
	if err == nil {
		*dst = d
	}
	return err
}

func decodeChildPartitionMetaVibe(c *vibejson.DecodeCursor, dst *childPartitionMeta) error {
	var d childPartitionMeta
	seen, err := decodeCatalogStruct(c, "SQL catalog child partition entry", "child partition metadata", childPartitionFields, []catField{
		{&d.Name, maxCatalogTableNameBytes, "child partition name"},
		{&d.Lower, maxCatalogTableNameBytes, "child partition lower"},
		{&d.Upper, maxCatalogTableNameBytes, "child partition upper"},
		{dst: &d.HasLower}, {dst: &d.HasUpper}, {dst: &d.LowerNum}, {dst: &d.UpperNum}, {dst: &d.IsNumeric},
	})
	if err != nil {
		return err
	}
	if seen&1 == 0 || d.Name == "" {
		return errors.New("vibedb: SQL catalog child partition entry is missing name")
	}
	*dst = d
	return nil
}

func decodeMaterializedViewMetaVibe(c *vibejson.DecodeCursor, dst *materializedViewMeta) error {
	var d materializedViewMeta
	_, err := decodeCatalogStruct(c, "SQL catalog materialized_view", "materialized view metadata", materializedViewMetaFields, []catField{
		{&d.Query, maxCatalogViewQueryBytes, "materialized view query"},
		{&d.Columns, maxCatalogViewColumns, "materialized view columns"},
		{&d.Outputs, maxCatalogViewColumns, "materialized view outputs"},
		{dst: &d.Populated},
		{&d.ViewDependencies, maxCatalogViewDependencies, "materialized view view dependencies"},
		{&d.TableDependencies, maxCatalogViewDependencies, "materialized view table dependencies"},
	})
	if err == nil {
		*dst = d
	}
	return err
}

func decodeTableStatsVibe(c *vibejson.DecodeCursor, dst *TableStats) error {
	var d TableStats
	_, err := decodeCatalogStruct(c, "SQL catalog stats", "table stats", tableStatsFields, []catField{
		{dst: &d.RowCount}, {dst: &d.UpdatedUnixNano},
		{dst: func() error {
			return decodeOptionalCatalogList(c, &d.Columns, "stats columns", 1024, "column stats count exceeds bound", decodeColumnStatsVibe)
		}},
	})
	if err == nil {
		*dst = d
	}
	return err
}

func decodeColumnStatsVibe(c *vibejson.DecodeCursor, dst *ColumnStats) error {
	var d ColumnStats
	_, err := decodeCatalogStruct(c, "SQL catalog column stats entry", "column stats entry", columnStatsFields, []catField{
		{&d.Name, maxCatalogTableNameBytes, "column stats name"},
		{dst: &d.NullCount}, {dst: &d.NonNullCount}, {dst: &d.DistinctEstimate},
		{&d.MinJSON, maxCatalogBytes, "column stats min"},
		{&d.MaxJSON, maxCatalogBytes, "column stats max"},
	})
	if err == nil {
		*dst = d
	}
	return err
}

func decodeForeignKeyMetaVibe(c *vibejson.DecodeCursor, dst *foreignKeyMeta) error {
	var d foreignKeyMeta
	_, err := decodeCatalogStruct(c, "SQL catalog foreign key metadata", "foreign key metadata", foreignKeyMetaFields, []catField{
		{&d.Name, maxCatalogTableNameBytes, "foreign key name"},
		{&d.Columns, 16, "foreign key columns"},
		{&d.RefTable, maxCatalogTableNameBytes, "foreign key ref_table"},
		{&d.RefColumns, 16, "foreign key ref_columns"},
		{&d.OnDelete, 32, "foreign key on_delete"},
		{&d.OnUpdate, 32, "foreign key on_update"},
	})
	if err == nil {
		*dst = d
	}
	return err
}

func decodeViewMetaVibe(c *vibejson.DecodeCursor, dst *viewMeta) error {
	var d viewMeta
	seen, err := decodeCatalogStruct(c, "SQL catalog view metadata", "view metadata", viewMetaFields, []catField{
		{&d.Query, maxCatalogViewQueryBytes, "view query"},
		{&d.Columns, maxCatalogViewColumns, "view columns"},
		{&d.Outputs, maxCatalogViewColumns, "view outputs"},
		{&d.ViewDependencies, maxCatalogViewDependencies, "view dependencies"},
		{&d.TableDependencies, maxCatalogViewDependencies, "table dependencies"},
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
	*dst = d
	return nil
}

func decodeSchemaMetaVibe(c *vibejson.DecodeCursor, dst *schemaMeta) error {
	var d schemaMeta
	_, err := decodeCatalogStruct(c, "SQL catalog schema", "schema", schemaMetaFields, []catField{
		{dst: &d.Root},
		{dst: func() error {
			return decodeBoundedCatalogArray(c, "SQL catalog schema fields", storeio.PageCatalogMaxSchemaFields, &d.Fields, decodeSchemaFieldVibe)
		}},
	})
	if err == nil {
		*dst = d
	}
	return err
}

func decodeSchemaFieldVibe(c *vibejson.DecodeCursor, dst *schemaFieldMeta) error {
	var d schemaFieldMeta
	_, err := decodeCatalogStruct(c, "SQL catalog schema field", "schema field", schemaFieldFields, []catField{
		{&d.Path, maxCatalogBytes, "schema field path"},
		{dst: &d.Types}, {dst: &d.Required},
		{&d.DefaultSQL, maxCatalogBytes, "schema field default"},
		{&d.Identity, maxCatalogBytes, "schema field identity"},
		{&d.IdentitySequence, maxCatalogBytes, "schema field identity sequence"},
		{&d.GeneratedExpr, maxCatalogBytes, "schema field generated expression"},
		{dst: &d.ExactNumeric},
		{&d.SQLType, maxCatalogBytes, "schema field SQL type"},
	})
	if err == nil {
		*dst = d
	}
	return err
}

func decodeIndexMetaVibe(c *vibejson.DecodeCursor, dst *indexMeta) error {
	var d indexMeta
	_, err := decodeCatalogStruct(c, "SQL catalog index", "index", indexMetaFields, []catField{
		{&d.Name, maxCatalogBytes, "index name"},
		{&d.Paths, storeio.PageCatalogMaxIndexColumns, "index paths"},
		{dst: &d.Unique},
		{dst: func() error {
			if err := decodeBoundedCatalogString(c, &d.Method, maxCatalogBytes, "index method"); err != nil {
				return err
			}
			if d.Method != indexMethodTin {
				return fmt.Errorf("vibedb: SQL catalog index method %q is not supported", d.Method)
			}
			return nil
		}},
	})
	if err == nil {
		*dst = d
	}
	return err
}

// Optional metadata lists accept null and leave both null and [] as nil.
func decodeOptionalCatalogList[T any](
	c *vibejson.DecodeCursor, dst *[]T, field string, limit int, limitError string,
	elem func(*vibejson.DecodeCursor, *T) error,
) error {
	return decodeBoundedArray(c, field, fmt.Sprintf("vibedb: SQL catalog %s must be a JSON array", field), "vibedb: SQL catalog "+limitError, limit, true, dst, elem)
}

func decodeStringListVibe(c *vibejson.DecodeCursor, dst *[]string, limit int, kind string) error {
	return decodeBoundedCatalogArray(c, "SQL catalog "+kind, limit, dst, func(c *vibejson.DecodeCursor, v *string) error {
		return decodeBoundedCatalogString(c, v, maxCatalogBytes, kind)
	})
}

func decodeBoundedCatalogString(c *vibejson.DecodeCursor, dst *string, maximum int, kind string) error {
	if err := checkReplicatedValueByteBound(c, maximum*maxCanonicalJSONStringExpansion+2, fmt.Sprintf("vibedb: SQL catalog %s exceeds its encoded byte bound", kind)); err != nil {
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

func checkReplicatedValueByteBound(c *vibejson.DecodeCursor, maximum int, message string) error {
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
