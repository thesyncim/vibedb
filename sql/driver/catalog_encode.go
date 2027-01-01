package driver

import (
	"github.com/thesyncim/vibejson"
)

func appendOptStr(w vibejson.TrustedAppender, key, val string) vibejson.TrustedAppender {
	if val == "" {
		return w
	}
	return w.RawUnchecked(key).String(val)
}

func appendOptBool(w vibejson.TrustedAppender, key string, val bool) vibejson.TrustedAppender {
	if !val {
		return w
	}
	return w.RawUnchecked(key)
}

func appendOptInt(w vibejson.TrustedAppender, key string, val int64) vibejson.TrustedAppender {
	if val == 0 {
		return w
	}
	return w.RawUnchecked(key).Int(val)
}

func appendOptUint(w vibejson.TrustedAppender, key string, val uint64) vibejson.TrustedAppender {
	if val == 0 {
		return w
	}
	return w.RawUnchecked(key).Uint(val)
}

func appendOptStrArray(w vibejson.TrustedAppender, key string, values []string) vibejson.TrustedAppender {
	if len(values) == 0 {
		return w
	}
	return appendStringArray(w.RawUnchecked(key), values)
}

func appendJSONSlice[T any](w vibejson.TrustedAppender, key string, values []T, fn func(vibejson.TrustedAppender, T) vibejson.TrustedAppender) vibejson.TrustedAppender {
	if len(values) == 0 {
		return w
	}
	w = w.RawUnchecked(key).RawByteUnchecked('[')
	for i := range values {
		if i != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = fn(w, values[i])
	}
	return w.RawByteUnchecked(']')
}

func appendPropertyGraphMeta(w vibejson.TrustedAppender, m *propertyGraphMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"vertices":`).String(m.Vertices).RawUnchecked(`,"edges":`).String(m.Edges)
	w = appendOptStr(w, `,"vertex_key":`, m.VertexKey)
	w = appendOptStr(w, `,"edge_key":`, m.EdgeKey)
	w = w.RawUnchecked(`,"source":`).String(m.Source).RawUnchecked(`,"target":`).String(m.Target)
	w = appendOptStr(w, `,"edge_alias":`, m.EdgeAlias)
	return appendOptStr(w, `,"edge_where":`, m.EdgeWhere).RawByteUnchecked('}')
}

func appendSequenceMeta(w vibejson.TrustedAppender, m *sequenceMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"increment":`).Int(m.Increment).
		RawUnchecked(`,"min_value":`).Int(m.MinValue).
		RawUnchecked(`,"max_value":`).Int(m.MaxValue).
		RawUnchecked(`,"start":`).Int(m.Start).
		RawUnchecked(`,"cache":`).Int(m.Cache)
	w = appendOptBool(w, `,"cycle":true`, m.Cycle)
	w = appendOptBool(w, `,"is_called":true`, m.Called)
	w = w.RawUnchecked(`,"persisted_value":`).Int(m.Last)
	w = appendOptUint(w, `,"generation":`, m.Version)
	w = appendOptStr(w, `,"owner_table":`, m.OwnerTable)
	w = appendOptStr(w, `,"owner_column":`, m.OwnerColumn)
	return appendOptStr(w, `,"data_type":`, m.DataType).RawByteUnchecked('}')
}

func appendTableMeta(w vibejson.TrustedAppender, m *tableMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"primary_key":`).String(m.PrimaryKey)
	if len(m.PrimaryKeys) > 1 {
		w = appendStringArray(w.RawUnchecked(`,"primary_keys":`), m.PrimaryKeys)
	}
	if m.Schema != nil {
		w = appendSchemaMeta(w.RawUnchecked(`,"schema":`), *m.Schema)
	}
	w = appendJSONSlice(w, `,"indexes":`, m.Indexes, appendIndexMeta)
	w = appendOptStr(w, `,"storage":`, m.Storage)
	w = appendOptBool(w, `,"materialized":true`, m.Materialized)
	w = appendOptBool(w, `,"columnar":true`, m.Columnar)
	w = appendOptUint(w, `,"sealed_recovery_journal_bytes":`, m.SealedRecoveryJournalBytes)
	if len(m.Triggers) != 0 {
		w = appendTriggers(w, m.Triggers)
	}
	w = appendOptStrArray(w, `,"checks":`, m.Checks)
	if hasNonEmptyString(m.CheckNames) {
		w = appendStringArray(w.RawUnchecked(`,"check_names":`), m.CheckNames)
	}
	w = appendJSONSlice(w, `,"foreign_keys":`, m.ForeignKeys, appendForeignKeyMeta)
	if m.MaterializedView != nil {
		w = appendMaterializedViewMeta(w.RawUnchecked(`,"materialized_view":`), *m.MaterializedView)
	}
	if m.Stats != nil {
		w = appendTableStats(w.RawUnchecked(`,"stats":`), *m.Stats)
	}
	if m.Partitioning != nil {
		w = appendPartitioningMeta(w.RawUnchecked(`,"partitioning":`), *m.Partitioning)
	}
	return w.RawByteUnchecked('}')
}

func appendPartitioningMeta(w vibejson.TrustedAppender, p tablePartitionMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"key_column":`).String(p.KeyColumn)
	w = appendOptStr(w, `,"key_type":`, p.KeyType)
	w = appendOptInt(w, `,"retention_ns":`, p.RetentionNS)
	w = appendOptInt(w, `,"interval_ns":`, p.IntervalNS)
	w = appendOptStrArray(w, `,"cluster_by":`, p.ClusterBy)
	w = appendOptStrArray(w, `,"skip_columns":`, p.SkipColumns)
	w = appendOptStr(w, `,"default_child":`, p.DefaultChild)
	w = appendJSONSlice(w, `,"children":`, p.Children, appendChildPartitionMeta)
	return appendOptStr(w, `,"parent":`, p.Parent).RawByteUnchecked('}')
}

func appendChildPartitionMeta(w vibejson.TrustedAppender, ch childPartitionMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"name":`).String(ch.Name)
	w = appendOptStr(w, `,"lower":`, ch.Lower)
	w = appendOptStr(w, `,"upper":`, ch.Upper)
	w = appendOptBool(w, `,"has_lower":true`, ch.HasLower)
	w = appendOptBool(w, `,"has_upper":true`, ch.HasUpper)
	w = appendOptInt(w, `,"lower_num":`, ch.LowerNum)
	w = appendOptInt(w, `,"upper_num":`, ch.UpperNum)
	return appendOptBool(w, `,"is_numeric":true`, ch.IsNumeric).RawByteUnchecked('}')
}

func appendMaterializedViewMeta(w vibejson.TrustedAppender, mv materializedViewMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"query":`).String(mv.Query)
	w = appendOptStrArray(w, `,"columns":`, mv.Columns)
	w = appendStringArray(w.RawUnchecked(`,"outputs":`), mv.Outputs)
	w = appendOptBool(w, `,"populated":true`, mv.Populated)
	w = appendOptStrArray(w, `,"view_dependencies":`, mv.ViewDependencies)
	return appendOptStrArray(w, `,"table_dependencies":`, mv.TableDependencies).RawByteUnchecked('}')
}

func appendTableStats(w vibejson.TrustedAppender, st TableStats) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"row_count":`).Uint(st.RowCount).
		RawUnchecked(`,"updated_unix_nano":`).Int(st.UpdatedUnixNano)
	return appendJSONSlice(w, `,"columns":`, st.Columns, appendColumnStats).RawByteUnchecked('}')
}

func appendColumnStats(w vibejson.TrustedAppender, col ColumnStats) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"name":`).String(col.Name)
	w = appendOptUint(w, `,"null_count":`, col.NullCount)
	w = appendOptUint(w, `,"non_null_count":`, col.NonNullCount)
	w = appendOptUint(w, `,"distinct_estimate":`, col.DistinctEstimate)
	w = appendOptStr(w, `,"min_json":`, col.MinJSON)
	return appendOptStr(w, `,"max_json":`, col.MaxJSON).RawByteUnchecked('}')
}

func appendForeignKeyMeta(w vibejson.TrustedAppender, fk foreignKeyMeta) vibejson.TrustedAppender {
	w = appendStringArray(w.RawUnchecked(`{"name":`).String(fk.Name).RawUnchecked(`,"columns":`), fk.Columns)
	w = appendStringArray(w.RawUnchecked(`,"ref_table":`).String(fk.RefTable).RawUnchecked(`,"ref_columns":`), fk.RefColumns)
	w = appendOptStr(w, `,"on_delete":`, fk.OnDelete)
	return appendOptStr(w, `,"on_update":`, fk.OnUpdate).RawByteUnchecked('}')
}

func appendViewMeta(w vibejson.TrustedAppender, m *viewMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"query":`).String(m.Query)
	w = appendOptStrArray(w, `,"columns":`, m.Columns)
	w = appendStringArray(w.RawUnchecked(`,"outputs":`), m.Outputs)
	w = appendOptStrArray(w, `,"view_dependencies":`, m.ViewDependencies)
	return appendOptStrArray(w, `,"table_dependencies":`, m.TableDependencies).RawByteUnchecked('}')
}

func appendSchemaFieldMeta(w vibejson.TrustedAppender, f schemaFieldMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"path":`).String(f.Path).RawUnchecked(`,"types":`).Uint(uint64(f.Types))
	w = appendOptBool(w, `,"required":true`, f.Required)
	w = appendOptStr(w, `,"default_sql":`, f.DefaultSQL)
	w = appendOptStr(w, `,"identity":`, f.Identity)
	w = appendOptStr(w, `,"identity_sequence":`, f.IdentitySequence)
	w = appendOptStr(w, `,"generated_expr":`, f.GeneratedExpr)
	w = appendOptBool(w, `,"exact_numeric":true`, f.ExactNumeric)
	return appendOptStr(w, `,"sql_type":`, f.SQLType).RawByteUnchecked('}')
}

func appendSchemaMeta(w vibejson.TrustedAppender, m schemaMeta) vibejson.TrustedAppender {
	return appendJSONSlice(w.RawUnchecked(`{"root":`).Uint(uint64(m.Root)), `,"fields":`, m.Fields, appendSchemaFieldMeta).RawByteUnchecked('}')
}

func appendIndexMeta(w vibejson.TrustedAppender, m indexMeta) vibejson.TrustedAppender {
	w = appendStringArray(w.RawUnchecked(`{"name":`).String(m.Name).RawUnchecked(`,"paths":`), m.Paths)
	w = appendOptBool(w, `,"unique":true`, m.Unique)
	return appendOptStr(w, `,"method":`, m.Method).RawByteUnchecked('}')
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
