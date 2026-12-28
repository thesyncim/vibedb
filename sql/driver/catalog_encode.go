package driver

import (
	"github.com/thesyncim/vibejson"
)

func appendPropertyGraphMeta(w vibejson.TrustedAppender, m *propertyGraphMeta) vibejson.TrustedAppender {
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

func appendSequenceMeta(w vibejson.TrustedAppender, m *sequenceMeta) vibejson.TrustedAppender {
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

func appendViewMeta(w vibejson.TrustedAppender, m *viewMeta) vibejson.TrustedAppender {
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
