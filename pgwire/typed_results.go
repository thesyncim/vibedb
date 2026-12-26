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

func nativeColumnTypeForColumn(col sqldriver.ColumnInfo) (columnType, bool) {
	switch sqlast.ClassifyTimestampSQLType(col.SQLType) {
	case sqlast.TimestampTypeNoTZ:
		return typeTimestamp, true
	case sqlast.TimestampTypeWithTZ:
		return typeTimestamptz, true
	}
	t := col.SQLType
	switch len(t) {
	case 4:
		switch {
		case eqFoldASCIIUpper(t, "DATE"):
			return typeDate, true
		case eqFoldASCIIUpper(t, "TIME"):
			return typeTime, true
		case eqFoldASCIIUpper(t, "UUID"):
			return typeUUID, true
		}
	case 5:
		switch {
		case eqFoldASCIIUpper(t, "BYTEA"):
			return typeBytea, true
		case eqFoldASCIIUpper(t, "JSONB"):
			return typeJSONB, true
		}
	case 6:
		switch {
		case eqFoldASCIIUpper(t, "TIMETZ"):
			return typeTimetz, true
		case eqFoldASCIIUpper(t, "BIGINT"):
			return typeInt8, true
		}
	case 7:
		switch {
		case eqFoldASCIIUpper(t, "NUMERIC"):
			return typeNumeric, true
		case eqFoldASCIIUpper(t, "INTEGER"):
			return typeInt4, true
		}
	case 8:
		switch {
		case eqFoldASCIIUpper(t, "INTERVAL"):
			return typeInterval, true
		case eqFoldASCIIUpper(t, "SMALLINT"):
			return typeInt2, true
		}
	}
	if sqldriver.ColumnSQLType(col) == sqlast.SQLTypeNumeric {
		return typeNumeric, true // NUMERIC(p,s)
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

	if spec.firstNZ < nInt {
		endInt := spec.lastNZ
		if endInt >= nInt {
			endInt = nInt - 1
		}
		i := spec.firstNZ
		for i <= endInt && slot != 3 {
			cur = cur*10 + uint16(spec.intPart[i]-'0')
			i++
			if slot == 0 {
				out[pos] = byte(cur >> 8)
				out[pos+1] = byte(cur)
				pos += 2
				cur = 0
				slot = 3
				break
			}
			slot--
		}
		for i+3 <= endInt {
			v := uint16(spec.intPart[i]-'0')*1000 +
				uint16(spec.intPart[i+1]-'0')*100 +
				uint16(spec.intPart[i+2]-'0')*10 +
				uint16(spec.intPart[i+3]-'0')
			out[pos] = byte(v >> 8)
			out[pos+1] = byte(v)
			pos += 2
			i += 4
		}
		for ; i <= endInt; i++ {
			cur = cur*10 + uint16(spec.intPart[i]-'0')
			if slot == 0 {
				out[pos] = byte(cur >> 8)
				out[pos+1] = byte(cur)
				pos += 2
				cur = 0
				slot = 3
			} else {
				slot--
			}
		}
	}

	if spec.lastNZ >= nInt {
		startFrac := 0
		if spec.firstNZ > nInt {
			startFrac = spec.firstNZ - nInt
		}
		endFrac := spec.lastNZ - nInt
		i := startFrac
		for i <= endFrac && slot != 3 {
			cur = cur*10 + uint16(spec.fracPart[i]-'0')
			i++
			if slot == 0 {
				out[pos] = byte(cur >> 8)
				out[pos+1] = byte(cur)
				pos += 2
				cur = 0
				slot = 3
				break
			}
			slot--
		}
		for i+3 <= endFrac {
			v := uint16(spec.fracPart[i]-'0')*1000 +
				uint16(spec.fracPart[i+1]-'0')*100 +
				uint16(spec.fracPart[i+2]-'0')*10 +
				uint16(spec.fracPart[i+3]-'0')
			out[pos] = byte(v >> 8)
			out[pos+1] = byte(v)
			pos += 2
			i += 4
		}
		for ; i <= endFrac; i++ {
			cur = cur*10 + uint16(spec.fracPart[i]-'0')
			if slot == 0 {
				out[pos] = byte(cur >> 8)
				out[pos+1] = byte(cur)
				pos += 2
				cur = 0
				slot = 3
			} else {
				slot--
			}
		}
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
	switch sqlast.ClassifyTimestampSQLType(col.SQLType) {
	case sqlast.TimestampTypeNoTZ:
		return oidTimestamp
	case sqlast.TimestampTypeWithTZ:
		return oidTimestamptz
	}
	t := col.SQLType
	switch len(t) {
	case 4:
		switch {
		case eqFoldASCIIUpper(t, "JSON"):
			if allowJSON {
				return oidJSON
			}
			return 0
		case eqFoldASCIIUpper(t, "UUID"):
			return oidUUID
		case eqFoldASCIIUpper(t, "DATE"):
			return oidDate
		case eqFoldASCIIUpper(t, "TIME"):
			return oidTime
		}
	case 5:
		switch {
		case eqFoldASCIIUpper(t, "JSONB"):
			if allowJSON {
				return oidJSONB
			}
			return 0
		case eqFoldASCIIUpper(t, "BYTEA"):
			return oidBytea
		}
	case 6:
		if eqFoldASCIIUpper(t, "BIGINT") {
			return oidInt8
		}
	case 7:
		switch {
		case eqFoldASCIIUpper(t, "NUMERIC"):
			return oidNumeric
		case eqFoldASCIIUpper(t, "INTEGER"):
			return oidInt4
		}
	case 8:
		if eqFoldASCIIUpper(t, "SMALLINT") {
			return oidInt2
		}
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

type virtualCatalogColDef struct {
	name string
	typ  columnType
}

type virtualCatalogTableDef struct {
	name string
	cols []virtualCatalogColDef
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
		dst.cols.Reserve(len(def.cols))
		for j := range def.cols {
			dst.cols.PutString(def.cols[j].name, def.cols[j].typ)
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
	if !hasASCIIUpper(trimmed) {
		if strings.HasPrefix(trimmed, "pg_catalog.") || strings.HasPrefix(trimmed, "information_schema.") {
			if idx, ok := virtualCatalogCanonIdx.GetString(trimmed); ok {
				return virtualCatalogTables[idx].name, true
			}
			return "", false
		}
		if idx, ok := virtualCatalogShortIdx.GetString(trimmed); ok {
			return virtualCatalogTables[idx].name, true
		}
		return "", false
	}
	var stack [64]byte
	if len(trimmed) <= len(stack) {
		for i := 0; i < len(trimmed); i++ {
			c := trimmed[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			stack[i] = c
		}
		low := stack[:len(trimmed)]
		if hasPrefixFoldASCIIUpper(trimmed, "PG_CATALOG.") || hasPrefixFoldASCIIUpper(trimmed, "INFORMATION_SCHEMA.") {
			if idx, ok := virtualCatalogCanonIdx.Get(low); ok {
				return virtualCatalogTables[idx].name, true
			}
			return "", false
		}
		if idx, ok := virtualCatalogShortIdx.Get(low); ok {
			return virtualCatalogTables[idx].name, true
		}
		return "", false
	}
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "pg_catalog.") || strings.HasPrefix(lower, "information_schema.") {
		if idx, ok := virtualCatalogCanonIdx.GetString(lower); ok {
			return virtualCatalogTables[idx].name, true
		}
		return "", false
	}
	if idx, ok := virtualCatalogShortIdx.GetString(lower); ok {
		return virtualCatalogTables[idx].name, true
	}
	return "", false
}

func virtualCatalogColumnType(table, col string) (columnType, bool) {
	idx, ok := virtualCatalogCanonIdx.GetString(table)
	if !ok {
		return columnType{}, false
	}
	cols := &virtualCatalogTables[idx].cols
	if ct, ok := cols.GetString(col); ok {
		return ct, true
	}
	if !hasASCIIUpper(col) {
		return columnType{}, false
	}
	var stack [64]byte
	if len(col) <= len(stack) {
		for i := 0; i < len(col); i++ {
			c := col[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			stack[i] = c
		}
		return cols.Get(stack[:len(col)])
	}
	return cols.GetString(strings.ToLower(col))
}

// virtualCatalogTableDefs maps every column of every built-in pg_catalog.*
// and information_schema.* virtual table to its native PostgreSQL wire type
// for vibedb.typed_results = on. Array-valued columns (e.g. conkey, confkey)
// are deliberately omitted so they stay typeJSON.
var virtualCatalogTableDefs = []virtualCatalogTableDef{
	{
		name: "pg_catalog.pg_namespace",
		cols: []virtualCatalogColDef{
			{"oid", typeInt8},
			{"nspname", typeText},
			{"nspowner", typeInt8},
			{"nspacl", typeText},
		},
	},
	{
		name: "pg_catalog.pg_type",
		cols: []virtualCatalogColDef{
			{"oid", typeInt8},
			{"typname", typeText},
			{"typnamespace", typeInt8},
			{"typowner", typeInt8},
			{"typlen", typeInt8},
			{"typbyval", typeBool},
			{"typtype", typeText},
			{"typcategory", typeText},
			{"typisdefined", typeBool},
			{"typdelim", typeText},
			{"typrelid", typeInt8},
			{"typelem", typeInt8},
			{"typarray", typeInt8},
			{"typbasetype", typeInt8},
			{"typtypmod", typeInt8},
		},
	},
	{
		name: "pg_catalog.pg_class",
		cols: []virtualCatalogColDef{
			{"oid", typeInt8},
			{"relname", typeText},
			{"relnamespace", typeInt8},
			{"reltype", typeInt8},
			{"relowner", typeInt8},
			{"relam", typeInt8},
			{"relfilenode", typeInt8},
			{"reltablespace", typeInt8},
			{"relpages", typeInt8},
			{"reltuples", typeFloat8},
			{"relallvisible", typeInt8},
			{"reltoastrelid", typeInt8},
			{"relhasindex", typeBool},
			{"relisshared", typeBool},
			{"relpersistence", typeText},
			{"relkind", typeText},
			{"relnatts", typeInt8},
			{"relchecks", typeInt8},
			{"relhasrules", typeBool},
			{"relhastriggers", typeBool},
			{"relhassubclass", typeBool},
			{"relrowsecurity", typeBool},
			{"relforcerowsecurity", typeBool},
			{"relispopulated", typeBool},
			{"relreplident", typeText},
			{"relispartition", typeBool},
		},
	},
	{
		name: "pg_catalog.pg_attribute",
		cols: []virtualCatalogColDef{
			{"attrelid", typeInt8},
			{"attname", typeText},
			{"atttypid", typeInt8},
			{"attlen", typeInt8},
			{"attnum", typeInt8},
			{"attndims", typeInt8},
			{"atttypmod", typeInt8},
			{"attbyval", typeBool},
			{"attnotnull", typeBool},
			{"atthasdef", typeBool},
			{"atthasmissing", typeBool},
			{"attidentity", typeText},
			{"attgenerated", typeText},
			{"attisdropped", typeBool},
			{"attislocal", typeBool},
			{"attinhcount", typeInt8},
			{"attcollation", typeInt8},
		},
	},
	{
		name: "pg_catalog.pg_index",
		cols: []virtualCatalogColDef{
			{"indexrelid", typeInt8},
			{"indrelid", typeInt8},
			{"indnatts", typeInt8},
			{"indnkeyatts", typeInt8},
			{"indisunique", typeBool},
			{"indnullsnotdistinct", typeBool},
			{"indisprimary", typeBool},
			{"indisexclusion", typeBool},
			{"indimmediate", typeBool},
			{"indisclustered", typeBool},
			{"indisvalid", typeBool},
			{"indcheckxmin", typeBool},
			{"indisready", typeBool},
			{"indislive", typeBool},
			{"indisreplident", typeBool},
			{"indkey", typeText},
		},
	},
	{
		name: "pg_catalog.pg_constraint",
		cols: []virtualCatalogColDef{
			{"oid", typeInt8},
			{"conname", typeText},
			{"connamespace", typeInt8},
			{"contype", typeText},
			{"condeferrable", typeBool},
			{"condeferred", typeBool},
			{"convalidated", typeBool},
			{"conrelid", typeInt8},
			{"contypid", typeInt8},
			{"conindid", typeInt8},
			{"conparentid", typeInt8},
			{"confrelid", typeInt8},
			{"confupdtype", typeText},
			{"confdeltype", typeText},
			{"confmatchtype", typeText},
			{"conislocal", typeBool},
			{"coninhcount", typeInt8},
			{"connoinherit", typeBool},
		},
	},
	{
		name: "pg_catalog.pg_attrdef",
		cols: []virtualCatalogColDef{
			{"oid", typeInt8},
			{"adrelid", typeInt8},
			{"adnum", typeInt8},
			{"adbin", typeText},
		},
	},
	{
		name: "pg_catalog.pg_sequences",
		cols: []virtualCatalogColDef{
			{"schemaname", typeText},
			{"sequencename", typeText},
			{"sequenceowner", typeText},
			{"data_type", typeText},
			{"start_value", typeInt8},
			{"min_value", typeInt8},
			{"max_value", typeInt8},
			{"increment_by", typeInt8},
			{"cycle", typeBool},
			{"cache_size", typeInt8},
			{"last_value", typeInt8},
		},
	},
	{
		name: "pg_catalog.pg_matviews",
		cols: []virtualCatalogColDef{
			{"schemaname", typeText},
			{"matviewname", typeText},
			{"matviewowner", typeText},
			{"tablespace", typeText},
			{"hasindexes", typeBool},
			{"ispopulated", typeBool},
			{"definition", typeText},
		},
	},
	{
		name: "pg_catalog.pg_tables",
		cols: []virtualCatalogColDef{
			{"schemaname", typeText},
			{"tablename", typeText},
			{"tableowner", typeText},
			{"tablespace", typeText},
			{"hasindexes", typeBool},
			{"hasrules", typeBool},
			{"hastriggers", typeBool},
			{"rowsecurity", typeBool},
		},
	},
	{
		name: "pg_catalog.pg_views",
		cols: []virtualCatalogColDef{
			{"schemaname", typeText},
			{"viewname", typeText},
			{"viewowner", typeText},
			{"definition", typeText},
		},
	},
	{
		name: "pg_catalog.pg_indexes",
		cols: []virtualCatalogColDef{
			{"schemaname", typeText},
			{"tablename", typeText},
			{"indexname", typeText},
			{"tablespace", typeText},
			{"indexdef", typeText},
		},
	},
	{
		name: "pg_catalog.pg_roles",
		cols: []virtualCatalogColDef{
			{"oid", typeInt8},
			{"rolname", typeText},
			{"rolsuper", typeBool},
			{"rolinherit", typeBool},
			{"rolcreaterole", typeBool},
			{"rolcreatedb", typeBool},
			{"rolcanlogin", typeBool},
			{"rolreplication", typeBool},
			{"rolbypassrls", typeBool},
			{"rolconnlimit", typeInt8},
			{"rolpassword", typeText},
			{"rolvaliduntil", typeText},
		},
	},
	{
		name: "pg_catalog.pg_auth_members",
		cols: []virtualCatalogColDef{
			{"oid", typeInt8},
			{"roleid", typeInt8},
			{"member", typeInt8},
			{"grantor", typeInt8},
			{"admin_option", typeBool},
			{"inherit_option", typeBool},
			{"set_option", typeBool},
		},
	},
	{
		name: "pg_catalog.pg_description",
		cols: []virtualCatalogColDef{
			{"objoid", typeInt8},
			{"classoid", typeInt8},
			{"objsubid", typeInt8},
			{"description", typeText},
		},
	},
	{
		name: "pg_catalog.pg_am",
		cols: []virtualCatalogColDef{
			{"oid", typeInt8},
			{"amname", typeText},
			{"amhandler", typeText},
			{"amtype", typeText},
		},
	},
	{
		name: "pg_catalog.pg_enum",
		cols: []virtualCatalogColDef{
			{"oid", typeInt8},
			{"enumtypid", typeInt8},
			{"enumsortorder", typeFloat8},
			{"enumlabel", typeText},
		},
	},
	{
		name: "pg_catalog.pg_database",
		cols: []virtualCatalogColDef{
			{"oid", typeInt8},
			{"datname", typeText},
			{"datdba", typeInt8},
			{"encoding", typeInt8},
			{"datcollate", typeText},
			{"datctype", typeText},
			{"datistemplate", typeBool},
			{"datallowconn", typeBool},
			{"datconnlimit", typeInt8},
			{"datlastsysoid", typeInt8},
			{"datfrozenxid", typeInt8},
			{"datminmxid", typeInt8},
			{"dattablespace", typeInt8},
			{"datacl", typeText},
		},
	},
	{
		name: "information_schema.tables",
		cols: []virtualCatalogColDef{
			{"table_catalog", typeText},
			{"table_schema", typeText},
			{"table_name", typeText},
			{"table_type", typeText},
			{"self_referencing_column_name", typeText},
			{"reference_generation", typeText},
			{"user_defined_type_catalog", typeText},
			{"user_defined_type_schema", typeText},
			{"user_defined_type_name", typeText},
			{"is_insertable_into", typeText},
			{"is_typed", typeText},
			{"commit_action", typeText},
		},
	},
	{
		name: "information_schema.columns",
		cols: []virtualCatalogColDef{
			{"table_catalog", typeText},
			{"table_schema", typeText},
			{"table_name", typeText},
			{"column_name", typeText},
			{"ordinal_position", typeInt8},
			{"column_default", typeText},
			{"is_nullable", typeText},
			{"data_type", typeText},
			{"character_maximum_length", typeInt8},
			{"character_octet_length", typeInt8},
			{"numeric_precision", typeInt8},
			{"numeric_precision_radix", typeInt8},
			{"numeric_scale", typeInt8},
			{"datetime_precision", typeInt8},
			{"udt_catalog", typeText},
			{"udt_schema", typeText},
			{"udt_name", typeText},
			{"is_self_referencing", typeText},
			{"is_identity", typeText},
			{"identity_generation", typeText},
			{"identity_start", typeText},
			{"identity_increment", typeText},
			{"identity_maximum", typeText},
			{"identity_minimum", typeText},
			{"identity_cycle", typeText},
			{"is_generated", typeText},
			{"generation_expression", typeText},
			{"is_updatable", typeText},
		},
	},
	{
		name: "information_schema.views",
		cols: []virtualCatalogColDef{
			{"table_catalog", typeText},
			{"table_schema", typeText},
			{"table_name", typeText},
			{"view_definition", typeText},
			{"check_option", typeText},
			{"is_updatable", typeText},
			{"is_insertable_into", typeText},
			{"is_trigger_updatable", typeText},
			{"is_trigger_deletable", typeText},
			{"is_trigger_insertable_into", typeText},
		},
	},
	{
		name: "information_schema.table_constraints",
		cols: []virtualCatalogColDef{
			{"constraint_catalog", typeText},
			{"constraint_schema", typeText},
			{"constraint_name", typeText},
			{"table_catalog", typeText},
			{"table_schema", typeText},
			{"table_name", typeText},
			{"constraint_type", typeText},
			{"is_deferrable", typeText},
			{"initially_deferred", typeText},
			{"enforced", typeText},
		},
	},
	{
		name: "information_schema.key_column_usage",
		cols: []virtualCatalogColDef{
			{"constraint_catalog", typeText},
			{"constraint_schema", typeText},
			{"constraint_name", typeText},
			{"table_catalog", typeText},
			{"table_schema", typeText},
			{"table_name", typeText},
			{"column_name", typeText},
			{"ordinal_position", typeInt8},
			{"position_in_unique_constraint", typeInt8},
		},
	},
	{
		name: "information_schema.referential_constraints",
		cols: []virtualCatalogColDef{
			{"constraint_catalog", typeText},
			{"constraint_schema", typeText},
			{"constraint_name", typeText},
			{"unique_constraint_catalog", typeText},
			{"unique_constraint_schema", typeText},
			{"unique_constraint_name", typeText},
			{"match_option", typeText},
			{"update_rule", typeText},
			{"delete_rule", typeText},
		},
	},
	{
		name: "information_schema.constraint_column_usage",
		cols: []virtualCatalogColDef{
			{"table_catalog", typeText},
			{"table_schema", typeText},
			{"table_name", typeText},
			{"column_name", typeText},
			{"constraint_catalog", typeText},
			{"constraint_schema", typeText},
			{"constraint_name", typeText},
		},
	},
	{
		name: "information_schema.sequences",
		cols: []virtualCatalogColDef{
			{"sequence_catalog", typeText},
			{"sequence_schema", typeText},
			{"sequence_name", typeText},
			{"data_type", typeText},
			{"numeric_precision", typeInt8},
			{"numeric_precision_radix", typeInt8},
			{"numeric_scale", typeInt8},
			{"start_value", typeInt8},
			{"minimum_value", typeInt8},
			{"maximum_value", typeInt8},
			{"increment", typeInt8},
			{"cycle_option", typeText},
		},
	},
	{
		name: "information_schema.schemata",
		cols: []virtualCatalogColDef{
			{"catalog_name", typeText},
			{"schema_name", typeText},
			{"schema_owner", typeText},
			{"default_character_set_catalog", typeText},
			{"default_character_set_schema", typeText},
			{"default_character_set_name", typeText},
			{"sql_path", typeText},
		},
	},
}
