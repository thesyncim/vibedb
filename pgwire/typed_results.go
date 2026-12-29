package pgwire

import (
	"encoding/hex"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// pgEpochUnix is 2000-01-01 00:00:00 UTC in Unix seconds (PostgreSQL's binary
// date/timestamp epoch), and pgEpochDays is the same date in days since Unix epoch.
const (
	pgEpochUnix int64 = 946684800
	pgEpochDays int64 = 10957
)

func parseBoolGUC(v string) bool {
	s := strings.TrimSpace(strings.Trim(v, "'\""))
	switch len(s) {
	case 1:
		return s[0] == '1'
	case 2:
		return eqFoldASCIIUpper(s, "ON")
	case 3:
		return eqFoldASCIIUpper(s, "YES")
	case 4:
		return eqFoldASCIIUpper(s, "TRUE")
	default:
		return false
	}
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

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func isHexBytea(text []byte) bool {
	if len(text) < 2 || text[0] != '\\' || (text[1] != 'x' && text[1] != 'X') || (len(text)-2)%2 != 0 {
		return false
	}
	for _, b := range text[2:] {
		if !isHexDigit(b) {
			return false
		}
	}
	return true
}

func parseUUIDBytes(s []byte, out *[16]byte) bool {
	var clean [32]byte
	n := 0
	for _, b := range s {
		if b == '-' {
			continue
		}
		if n >= 32 {
			return false
		}
		clean[n] = b
		n++
	}
	if n != 32 {
		return false
	}
	_, err := hex.Decode(out[:], clean[:])
	return err == nil
}

// daysFromCivil returns days since 1970-01-01 for a valid proleptic Gregorian
// civil date (Howard Hinnant's civil-to-days algorithm), allocation-free and
// exact across all 4-digit years 0000..9999.
func daysFromCivil(y, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 && y%400 != 0 {
		era--
	}
	yoe := y - era*400
	mp := m - 3
	if m <= 2 {
		mp = m + 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era)*146097 + int64(doe) - 719468
}

func parsePGDateDays(text []byte) (int32, bool) {
	trimmed := trimASCIIBytes(text)
	if y, m, d, ok := parseISODateStrict(trimmed); ok {
		return int32(daysFromCivil(y, m, d) - pgEpochDays), true
	}
	if y, m, d, _, _, _, _, _, ok := parsePGTimestampText(trimmed); ok {
		return int32(daysFromCivil(y, m, d) - pgEpochDays), true
	}
	return 0, false
}

func parsePGTimestampMicros(text []byte, withTZ bool) (int64, bool) {
	y, m, d, h, mi, se, micros, offsetSec, ok := parsePGTimestampText(trimASCIIBytes(text))
	if !ok {
		return 0, false
	}
	days := daysFromCivil(y, m, d) - pgEpochDays
	sec := days*86400 + int64(h)*3600 + int64(mi)*60 + int64(se)
	if withTZ {
		sec -= int64(offsetSec)
	}
	return sec*1_000_000 + int64(micros), true
}

// civilFromDays is the exact inverse of daysFromCivil (Howard Hinnant's
// days-to-civil algorithm), mapping days since 1970-01-01 to proleptic
// Gregorian (y, m, d) without allocations.
func civilFromDays(z int64) (y, m, d int) {
	z += 719468
	era := z / 146097
	if z < 0 && z%146097 != 0 {
		era--
	}
	doe := uint64(z - era*146097)
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = int(int64(yoe) + era*400)
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = int(doy - (153*mp+2)/5 + 1)
	if mp < 10 {
		m = int(mp + 3)
	} else {
		m = int(mp - 9)
	}
	if m <= 2 {
		y++
	}
	return y, m, d
}

type pgNumericSpec[S ~[]byte | ~string] struct {
	intPart  S
	fracPart S
	exp      int64
	firstNZ  int
	lastNZ   int
	weight   int16
	ndigits  int
	sign     uint16
	dscale   uint16
	wireLen  int
	isNaN    bool
	isZero   bool
}

var pgNumericPow10 = [4]uint16{1, 10, 100, 1000}

func parseASCIIInt64[S ~[]byte | ~string](s S) (int64, error) {
	if len(s) == 0 {
		return 0, strconv.ErrSyntax
	}
	neg := false
	i := 0
	switch s[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i >= len(s) {
		return 0, strconv.ErrSyntax
	}
	var mag uint64
	const maxNeg = uint64(1) << 63
	for ; i < len(s); i++ {
		b := s[i]
		if b < '0' || b > '9' {
			return 0, strconv.ErrSyntax
		}
		d := uint64(b - '0')
		if mag > (maxNeg-d)/10 {
			return 0, strconv.ErrRange
		}
		mag = mag*10 + d
	}
	if neg {
		if mag == maxNeg {
			return math.MinInt64, nil
		}
		return -int64(mag), nil
	}
	if mag > math.MaxInt64 {
		return 0, strconv.ErrRange
	}
	return int64(mag), nil
}

func parsePGNumericSpec[S ~[]byte | ~string](raw S) (pgNumericSpec[S], error) {
	start, end := 0, len(raw)
	for start < end && isPGWhitespace(raw[start]) {
		start++
	}
	for end > start && isPGWhitespace(raw[end-1]) {
		end--
	}
	s := raw[start:end]
	if len(s) == 0 {
		return pgNumericSpec[S]{}, strconv.ErrSyntax
	}
	if len(s) == 3 && (s[0]|0x20) == 'n' && (s[1]|0x20) == 'a' && (s[2]|0x20) == 'n' {
		return pgNumericSpec[S]{isNaN: true, wireLen: 8}, nil
	}
	var sign uint16
	switch s[0] {
	case '-':
		sign = pgNumericNeg
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if len(s) == 0 {
		return pgNumericSpec[S]{}, strconv.ErrSyntax
	}

	dot := -1
	eIdx := -1
	firstNZ := -1
	lastNZ := -1
	digitIdx := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= '0' && b <= '9' {
			if b != '0' {
				if firstNZ < 0 {
					firstNZ = digitIdx
				}
				lastNZ = digitIdx
			}
			digitIdx++
			continue
		}
		if b == '.' && dot < 0 {
			dot = i
			continue
		}
		if b == 'e' || b == 'E' {
			eIdx = i
			break
		}
		return pgNumericSpec[S]{}, strconv.ErrSyntax
	}
	if digitIdx == 0 {
		return pgNumericSpec[S]{}, strconv.ErrSyntax
	}

	mantEnd := len(s)
	var exp int64
	if eIdx >= 0 {
		mantEnd = eIdx
		var err error
		exp, err = parseASCIIInt64(s[eIdx+1:])
		if err != nil {
			return pgNumericSpec[S]{}, err
		}
	}

	var intPart, fracPart S
	if dot >= 0 {
		intPart = s[:dot]
		fracPart = s[dot+1 : mantEnd]
	} else {
		intPart = s[:mantEnd]
	}

	nFrac := int64(len(fracPart))
	var dscale64 int64
	if exp < 0 {
		if nFrac > math.MaxInt64+exp {
			return pgNumericSpec[S]{}, strconv.ErrRange
		}
		dscale64 = nFrac - exp
	} else if nFrac > exp {
		dscale64 = nFrac - exp
	}
	if dscale64 > pgNumericMaxDScale {
		return pgNumericSpec[S]{}, strconv.ErrRange
	}

	if firstNZ < 0 {
		return pgNumericSpec[S]{
			isZero:  true,
			dscale:  uint16(dscale64),
			wireLen: 8,
		}, nil
	}

	nInt := int64(len(intPart))
	pHiBase := nInt - 1 - int64(firstNZ)
	pLoBase := nInt - 1 - int64(lastNZ)
	if (exp > 0 && pHiBase > math.MaxInt64-exp) || (exp < 0 && pLoBase < math.MinInt64-exp) {
		return pgNumericSpec[S]{}, strconv.ErrRange
	}
	pHi := pHiBase + exp
	pLo := pLoBase + exp

	gHi := pHi >> 2
	gLo := pLo >> 2
	if gHi < math.MinInt16 || gHi > math.MaxInt16 {
		return pgNumericSpec[S]{}, strconv.ErrRange
	}
	ndigits64 := gHi - gLo + 1
	if ndigits64 < 0 || ndigits64 > math.MaxInt16 {
		return pgNumericSpec[S]{}, strconv.ErrRange
	}
	ndigits := int(ndigits64)
	return pgNumericSpec[S]{
		intPart:  intPart,
		fracPart: fracPart,
		exp:      exp,
		firstNZ:  firstNZ,
		lastNZ:   lastNZ,
		weight:   int16(gHi),
		ndigits:  ndigits,
		sign:     sign,
		dscale:   uint16(dscale64),
		wireLen:  8 + 2*ndigits,
	}, nil
}

func appendPGNumericBinarySpec[S ~[]byte | ~string](dst []byte, spec pgNumericSpec[S]) []byte {
	if spec.isNaN {
		return append(dst, 0, 0, 0, 0, 0xC0, 0x00, 0, 0)
	}
	if spec.isZero {
		return append(dst, 0, 0, 0, 0, 0, 0, byte(spec.dscale>>8), byte(spec.dscale))
	}
	dst = slices.Grow(dst, spec.wireLen)
	start := len(dst)
	dst = dst[:start+spec.wireLen]
	out := dst[start:]

	nd := uint16(spec.ndigits)
	w := uint16(spec.weight)
	out[0] = byte(nd >> 8)
	out[1] = byte(nd)
	out[2] = byte(w >> 8)
	out[3] = byte(w)
	out[4] = byte(spec.sign >> 8)
	out[5] = byte(spec.sign)
	out[6] = byte(spec.dscale >> 8)
	out[7] = byte(spec.dscale)

	pos := 8
	nInt := len(spec.intPart)
	pHi := int64(nInt-1-spec.firstNZ) + spec.exp
	slot := int(pHi & 3)
	var cur uint16

	packPart := func(part S, from, to int) {
		i := from
		for i <= to && slot != 3 {
			cur = cur*10 + uint16(part[i]-'0')
			i++
			if slot == 0 {
				out[pos], out[pos+1], pos, cur, slot = byte(cur>>8), byte(cur), pos+2, 0, 3
				break
			}
			slot--
		}
		for i+3 <= to {
			v := uint16(part[i]-'0')*1000 + uint16(part[i+1]-'0')*100 + uint16(part[i+2]-'0')*10 + uint16(part[i+3]-'0')
			out[pos], out[pos+1], pos, i = byte(v>>8), byte(v), pos+2, i+4
		}
		for ; i <= to; i++ {
			cur = cur*10 + uint16(part[i]-'0')
			if slot == 0 {
				out[pos], out[pos+1], pos, cur, slot = byte(cur>>8), byte(cur), pos+2, 0, 3
			} else {
				slot--
			}
		}
	}
	if spec.firstNZ < nInt {
		packPart(spec.intPart, spec.firstNZ, min(spec.lastNZ, nInt-1))
	}
	if spec.lastNZ >= nInt {
		packPart(spec.fracPart, max(0, spec.firstNZ-nInt), spec.lastNZ-nInt)
	}

	if slot != 3 {
		cur *= pgNumericPow10[slot+1]
		out[pos] = byte(cur >> 8)
		out[pos+1] = byte(cur)
	}
	return dst
}

// appendPGNumericBinary encodes a decimal number in PostgreSQL's binary
// numeric wire format (ndigits, weight, sign, dscale, base-10000 digits)
// directly from raw bytes or string with zero allocations up to 128 digits.
func appendPGNumericBinary[S ~[]byte | ~string](dst []byte, raw S) ([]byte, error) {
	spec, err := parsePGNumericSpec(raw)
	if err != nil {
		return nil, err
	}
	return appendPGNumericBinarySpec(dst, spec), nil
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
