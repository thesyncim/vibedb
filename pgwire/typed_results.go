package pgwire

import (
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/pgv3enc"
)

// pgEpochUnix is 2000-01-01 00:00:00 UTC in Unix seconds (PostgreSQL's binary
// date/timestamp epoch), and pgEpochDays is the same date in days since Unix epoch.
const (
	pgEpochUnix = pgv3enc.PGEpochUnix
	pgEpochDays = pgv3enc.PGEpochDays
)

func parseBoolGUC(v string) bool {
	return pgv3enc.ParseBoolGUC(v)
}

func sqlColumnTypeByName(t string) (columnType, bool) {
	switch sqlast.ClassifyTimestampSQLType(t) {
	case sqlast.TimestampTypeNoTZ:
		return typeTimestamp, true
	case sqlast.TimestampTypeWithTZ:
		return typeTimestamptz, true
	}
	var buf [16]byte
	if len(t) > len(buf) {
		return columnType{}, false
	}
	switch string(appendASCIIUpper(buf[:0], t)) {
	case "OID", "BIGINT":
		return typeInt8, true
	case "DATE":
		return typeDate, true
	case "TIME":
		return typeTime, true
	case "UUID":
		return typeUUID, true
	case "BYTEA":
		return typeBytea, true
	case "JSONB":
		return typeJSONB, true
	case "TIMETZ":
		return typeTimetz, true
	case "NUMERIC":
		return typeNumeric, true
	case "INTEGER":
		return typeInt4, true
	case "INTERVAL":
		return typeInterval, true
	case "SMALLINT":
		return typeInt2, true
	}
	return columnType{}, false
}

func nativeColumnTypeForColumn(col sqldriver.ColumnInfo) (columnType, bool) {
	if ct, ok := sqlColumnTypeByName(col.SQLType); ok {
		return ct, true
	}
	if sqldriver.ColumnSQLType(col) == sqlast.SQLTypeNumeric {
		return typeNumeric, true // NUMERIC(p,s)
	}
	if t := col.SQLType; len(t) >= 9 && eqFoldASCIIUpper(t[:7], "BPCHAR(") && t[len(t)-1] == ')' {
		return typeBPChar, true
	}
	return nativeColumnTypeForJSONType(col.Types)
}

func nativeColumnTypeForJSONType(jt sqlast.JSONType) (columnType, bool) {
	nonNull := jt &^ sqlast.TypeNull
	switch nonNull {
	case sqlast.TypeInteger:
		return typeInt8, true
	case sqlast.TypeNumber:
		return typeFloat8, true
	case sqlast.TypeBool:
		return typeBool, true
	case sqlast.TypeString:
		return typeText, true
	default:
		return typeJSON, false
	}
}

func isHexBytea(text []byte) bool {
	return pgv3enc.IsHexBytea(text)
}

func parseUUIDBytes(s []byte, out *[16]byte) bool {
	return pgv3enc.ParseUUIDBytes(s, out)
}

func daysFromCivil(y, m, d int) int64 {
	return pgv3enc.DaysFromCivil(y, m, d)
}

func parsePGDateDays(text []byte) (int32, bool) {
	return pgv3enc.ParsePGDateDays(text)
}

func parsePGTimestampMicros(text []byte, withTZ bool) (int64, bool) {
	return pgv3enc.ParsePGTimestampMicros(text, withTZ)
}

func civilFromDays(z int64) (y, m, d int) {
	return pgv3enc.CivilFromDays(z)
}

type pgNumericSpec[S ~[]byte | ~string] = pgv3enc.NumericSpec[S]

func parseASCIIInt64[S ~[]byte | ~string](s S) (int64, error) {
	return pgv3enc.ParseASCIIInt64(s)
}

func parsePGNumericSpec[S ~[]byte | ~string](raw S) (pgNumericSpec[S], error) {
	return pgv3enc.ParseNumericSpec(raw)
}

func appendPGNumericBinarySpec[S ~[]byte | ~string](dst []byte, spec pgNumericSpec[S]) []byte {
	return pgv3enc.AppendNumericBinarySpec(dst, spec)
}

func appendPGNumericBinary[S ~[]byte | ~string](dst []byte, raw S) ([]byte, error) {
	return pgv3enc.AppendNumericBinary(dst, raw)
}

// inferredColumnParamOID returns the PostgreSQL parameter OID advertised in
// Describe for specialized typed columns and BOOL columns so pgx/v5 and ORMs
// can encode Go structs/maps/[]byte/time.Time/uuid/bool directly. Integer
// columns advertise their declared width. A plain STRING column declared
// without a SQL type returns text; other schemaless columns return 0.
func inferredColumnParamOID(col sqldriver.ColumnInfo, allowJSON bool) int32 {
	if allowJSON {
		if eqFoldASCIIUpper(col.SQLType, "JSON") {
			return oidJSON
		}
		if eqFoldASCIIUpper(col.SQLType, "JSONB") {
			return oidJSONB
		}
	}
	if ct, ok := sqlColumnTypeByName(col.SQLType); ok && ct.oid != oidTimetz && ct.oid != oidInterval && ct.oid != oidJSONB {
		return ct.oid
	}
	if col.Types&^sqlast.TypeNull == sqlast.TypeBool {
		return oidBool
	}
	static := sqldriver.ColumnSQLType(col)
	if static == sqlast.SQLTypeNumeric {
		return oidNumeric // NUMERIC(p,s)
	}
	if (col.SQLType == "" || static == sqlast.SQLTypeText) && col.Types&^sqlast.TypeNull == sqlast.TypeString {
		// A parameter compared with or assigned to a column declared as a
		// string takes the column's type, as it does in PostgreSQL. Left
		// unspecified, text-format input that spells a number would bind as
		// that number and never equal the stored string.
		return oidText
	}
	return 0
}

type virtualCatalogTableDef struct {
	name string
	cols string // space-separated name:type (i=int8, t=text, b=bool, f=float8)
}

type virtualCatalogTableIndex struct {
	name string
	cols bytemap.Table[columnType]
}

var (
	virtualCatalogTables   []virtualCatalogTableIndex
	virtualCatalogShortIdx bytemap.Table[uint32]
	virtualCatalogCanonIdx bytemap.Table[uint32]
)

func init() {
	const prefix = "pg_catalog."
	n := len(virtualCatalogTableDefs)
	virtualCatalogTables = make([]virtualCatalogTableIndex, n)
	virtualCatalogShortIdx.Reserve(n)
	virtualCatalogCanonIdx.Reserve(n)
	for i := range virtualCatalogTableDefs {
		def := &virtualCatalogTableDefs[i]
		dst := &virtualCatalogTables[i]
		dst.name = def.name
		fields := strings.Fields(def.cols)
		dst.cols.Reserve(len(fields))
		for _, spec := range fields {
			name, kind, _ := strings.Cut(spec, ":")
			var typ columnType
			switch kind {
			case "i":
				typ = typeInt8
			case "t":
				typ = typeText
			case "b":
				typ = typeBool
			case "f":
				typ = typeFloat8
			default:
				panic("unknown virtual catalog col type: " + kind)
			}
			dst.cols.PutString(name, typ)
		}
		idx := uint32(i)
		virtualCatalogCanonIdx.PutString(def.name, idx)
		if strings.HasPrefix(def.name, prefix) {
			virtualCatalogShortIdx.PutString(def.name[len(prefix):], idx)
		}
	}
}

func canonicalVirtualCatalogName(name string) (string, bool) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "", false
	}
	tbl := &virtualCatalogShortIdx
	if hasPrefixFoldASCIIUpper(trimmed, "PG_CATALOG.") || hasPrefixFoldASCIIUpper(trimmed, "INFORMATION_SCHEMA.") {
		tbl = &virtualCatalogCanonIdx
	}
	if idx, ok := getLowerBytemap(tbl, trimmed); ok {
		return virtualCatalogTables[idx].name, true
	}
	return "", false
}

func virtualCatalogColumnType(table, col string) (columnType, bool) {
	idx, ok := virtualCatalogCanonIdx.GetString(table)
	if !ok {
		return columnType{}, false
	}
	return getLowerBytemap(&virtualCatalogTables[idx].cols, col)
}

// virtualCatalogTableDefs maps every column of every built-in pg_catalog.*
// and information_schema.* virtual table to its native PostgreSQL wire type
// for vibedb.typed_results = on. Array-valued columns (e.g. conkey, confkey)
// are deliberately omitted so they stay typeJSON.
var virtualCatalogTableDefs = []virtualCatalogTableDef{
	{"pg_catalog.pg_namespace", "oid:i nspname:t nspowner:i nspacl:t"},
	{"pg_catalog.pg_type", "oid:i typname:t typnamespace:i typowner:i typlen:i typbyval:b typtype:t typcategory:t typisdefined:b typdelim:t typrelid:i typelem:i typarray:i typbasetype:i typtypmod:i"},
	{"pg_catalog.pg_class", "oid:i relname:t relnamespace:i reltype:i relowner:i relam:i relfilenode:i reltablespace:i relpages:i reltuples:f relallvisible:i reltoastrelid:i relhasindex:b relisshared:b relpersistence:t relkind:t relnatts:i relchecks:i relhasrules:b relhastriggers:b relhassubclass:b relrowsecurity:b relforcerowsecurity:b relispopulated:b relreplident:t relispartition:b"},
	{"pg_catalog.pg_attribute", "attrelid:i attname:t atttypid:i attlen:i attnum:i attndims:i atttypmod:i attbyval:b attnotnull:b atthasdef:b atthasmissing:b attidentity:t attgenerated:t attisdropped:b attislocal:b attinhcount:i attcollation:i"},
	{"pg_catalog.pg_index", "indexrelid:i indrelid:i indnatts:i indnkeyatts:i indisunique:b indnullsnotdistinct:b indisprimary:b indisexclusion:b indimmediate:b indisclustered:b indisvalid:b indcheckxmin:b indisready:b indislive:b indisreplident:b indkey:t"},
	{"pg_catalog.pg_constraint", "oid:i conname:t connamespace:i contype:t condeferrable:b condeferred:b convalidated:b conrelid:i contypid:i conindid:i conparentid:i confrelid:i confupdtype:t confdeltype:t confmatchtype:t conislocal:b coninhcount:i connoinherit:b"},
	{"pg_catalog.pg_attrdef", "oid:i adrelid:i adnum:i adbin:t"},
	{"pg_catalog.pg_sequences", "schemaname:t sequencename:t sequenceowner:t data_type:t start_value:i min_value:i max_value:i increment_by:i cycle:b cache_size:i last_value:i"},
	{"pg_catalog.pg_matviews", "schemaname:t matviewname:t matviewowner:t tablespace:t hasindexes:b ispopulated:b definition:t"},
	{"pg_catalog.pg_tables", "schemaname:t tablename:t tableowner:t tablespace:t hasindexes:b hasrules:b hastriggers:b rowsecurity:b"},
	{"pg_catalog.pg_views", "schemaname:t viewname:t viewowner:t definition:t"},
	{"pg_catalog.pg_indexes", "schemaname:t tablename:t indexname:t tablespace:t indexdef:t"},
	{"pg_catalog.pg_roles", "oid:i rolname:t rolsuper:b rolinherit:b rolcreaterole:b rolcreatedb:b rolcanlogin:b rolreplication:b rolbypassrls:b rolconnlimit:i rolpassword:t rolvaliduntil:t"},
	{"pg_catalog.pg_auth_members", "oid:i roleid:i member:i grantor:i admin_option:b inherit_option:b set_option:b"},
	{"pg_catalog.pg_description", "objoid:i classoid:i objsubid:i description:t"},
	{"pg_catalog.pg_am", "oid:i amname:t amhandler:t amtype:t"},
	{"pg_catalog.pg_enum", "oid:i enumtypid:i enumsortorder:f enumlabel:t"},
	{"pg_catalog.pg_database", "oid:i datname:t datdba:i encoding:i datcollate:t datctype:t datistemplate:b datallowconn:b datconnlimit:i datlastsysoid:i datfrozenxid:i datminmxid:i dattablespace:i datacl:t"},
	{"information_schema.tables", "table_catalog:t table_schema:t table_name:t table_type:t self_referencing_column_name:t reference_generation:t user_defined_type_catalog:t user_defined_type_schema:t user_defined_type_name:t is_insertable_into:t is_typed:t commit_action:t"},
	{"information_schema.columns", "table_catalog:t table_schema:t table_name:t column_name:t ordinal_position:i column_default:t is_nullable:t data_type:t character_maximum_length:i character_octet_length:i numeric_precision:i numeric_precision_radix:i numeric_scale:i datetime_precision:i udt_catalog:t udt_schema:t udt_name:t is_self_referencing:t is_identity:t identity_generation:t identity_start:t identity_increment:t identity_maximum:t identity_minimum:t identity_cycle:t is_generated:t generation_expression:t is_updatable:t"},
	{"information_schema.views", "table_catalog:t table_schema:t table_name:t view_definition:t check_option:t is_updatable:t is_insertable_into:t is_trigger_updatable:t is_trigger_deletable:t is_trigger_insertable_into:t"},
	{"information_schema.table_constraints", "constraint_catalog:t constraint_schema:t constraint_name:t table_catalog:t table_schema:t table_name:t constraint_type:t is_deferrable:t initially_deferred:t enforced:t"},
	{"information_schema.key_column_usage", "constraint_catalog:t constraint_schema:t constraint_name:t table_catalog:t table_schema:t table_name:t column_name:t ordinal_position:i position_in_unique_constraint:i"},
	{"information_schema.referential_constraints", "constraint_catalog:t constraint_schema:t constraint_name:t unique_constraint_catalog:t unique_constraint_schema:t unique_constraint_name:t match_option:t update_rule:t delete_rule:t"},
	{"information_schema.constraint_column_usage", "table_catalog:t table_schema:t table_name:t column_name:t constraint_catalog:t constraint_schema:t constraint_name:t"},
	{"information_schema.sequences", "sequence_catalog:t sequence_schema:t sequence_name:t data_type:t numeric_precision:i numeric_precision_radix:i numeric_scale:i start_value:i minimum_value:i maximum_value:i increment:i cycle_option:t"},
	{"information_schema.schemata", "catalog_name:t schema_name:t schema_owner:t default_character_set_catalog:t default_character_set_schema:t default_character_set_name:t sql_path:t"},
}
