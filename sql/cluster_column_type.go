package sql

// ClusterColumnSQLType is the SQL type a column has on a cluster table. A
// cluster draws SERIAL and IDENTITY values from a 63-bit cluster ID
// generator rather than a per-table sequence, so its auto-valued integer
// columns are BIGINT whatever width they name (CockroachDB's
// serial_normalization = rowid makes the same choice). Every other column
// keeps its declared type.
func ClusterColumnSQLType(col *ColumnDef) string {
	if col.Serial != SerialNone {
		return "BIGINT"
	}
	if col.Identity != IdentityNone && (col.SQLType == "SMALLINT" || col.SQLType == "INTEGER") {
		return "BIGINT"
	}
	return col.SQLType
}
