package pgwire

import (
	"encoding/binary"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/query"
)

// RowDescription, DataRow, and the type mapping — the one genuinely new
// decision in this package.
//
// # Why every projected column is json (OID 114)
//
// RowDescription must declare one type OID per column before a single row has
// been read, and this store is schemaless: a path holds a number in one
// document and a string in the next, a projection has no declared type, and
// there is no moment at which the server could learn one that is not after the
// point where it has already had to answer. PostgreSQL has no "any" type in a
// result set, so a type must be picked that every value can honestly be.
//
// Four candidates were considered, and the constraint that decides between them
// is not expressiveness — it is which of them can be encoded in *both* wire
// formats without a chance of silent corruption.
//
// text (OID 25) is the obvious answer and is the wrong one. It is a lossy cast
// performed by the server: the string "123" and the number 123 both arrive as
// the three bytes "123", and a client has no way left to tell them apart. In a
// store whose whole point is that a path's type is per-document, erasing type
// at the boundary erases the only information the client needed.
//
// numeric (OID 1700) is right for an aggregate and impossible for a projection,
// which may not be a number at all. It also has a nontrivial binary encoding —
// a base-10000 digit vector with a weight, a sign, and a display scale — and
// this package has no PostgreSQL to validate an implementation of it against.
// Shipping an unvalidated numeric_send is precisely the failure the format
// question is dangerous for: a subtly wrong digit grouping produces a number
// the client accepts and misreads. It is not used here.
//
// jsonb (OID 3802) describes a normalized document: PostgreSQL's jsonb sorts
// object keys, drops duplicate keys, and does not preserve number spelling.
// Only a column declared JSONB is stored that way, and it is described as
// jsonb. Any other value keeps its duplicates and its exact digits, so calling
// it jsonb would declare a normalization that did not happen.
//
// json (OID 114) is what these values actually are. It is the only candidate
// whose domain contains every kind a cell can hold: null, boolean, number,
// string, array, and object all have a JSON spelling, and the spelling is the
// document's own bytes rather than a re-rendering. Exact decimal survives
// because a projected number's text is the digits the document was written
// with; nothing passes through float64 on this path. Containers, which have no
// scalar OID at all, need no special case. And — the property that settles it —
// json's *binary* format is byte-for-byte its text format. PostgreSQL's
// json_send emits the value's text with no header, no length, and no
// transformation, so a client asking for binary and a client asking for text
// receive the same bytes, and there is no encoder here that could get binary
// subtly wrong. Binary is therefore supported for every column this server can
// produce rather than refused, which removes the worst failure mode available
// instead of documenting it.
//
// Statically typed SQL expressions are the exceptions. COUNT and integer
// window reductions are int8 (OID 20); concatenation and CAST AS TEXT are text
// (OID 25); CAST AS BOOLEAN is bool (OID 16). Their text and binary encodings
// are implemented and checked as a pair below. Exact arithmetic and CAST AS
// NUMERIC remain json deliberately: PostgreSQL numeric's binary base-10000
// format is not advertised until a separately validated numeric_send exists,
// while json carries every exact decimal spelling without a float fallback.
//
// # What the mapping costs
//
// A string arrives JSON-quoted. `SELECT name` yields `"alice"`, seven bytes,
// not five. Clients that understand OID 114 — psycopg, node-postgres, pgx —
// parse it back into a native string automatically; a client that treats every
// column as raw text sees the quotes. That is the price of not erasing the
// difference between the string "123" and the number 123, and it is paid in a
// place the client can undo.
//
// A client's JSON decoder may narrow a number that this server did not. The
// bytes on the wire are exact — 9007199254740993 is sent as those seventeen
// digits — but a JavaScript client parsing them with JSON.parse gets a float64
// and loses the last digit. That loss is the client's decoder, not this
// encoding, and it is avoidable on every client by reading the column as raw
// text or as a lazy JSON value. Declaring numeric would have moved the loss
// rather than removed it, because a schemaless column cannot be declared
// numeric in the first place.
//
// SUM, AVG, MIN, and MAX are json rather than numeric, so a client that wants
// a decimal type gets a JSON number. SUM, MIN, and MAX preserve exact decimal
// values. AVG returns an exact finite quotient when one exists and otherwise
// rounds once to 34 significant decimal digits, ties to even. The executor
// bounds the retained exact-decimal workspace and fails rather than substituting
// a float64 approximation when that budget is exhausted.
//
// # Absent, null, and NULL
//
// This engine defines an absent path and an explicit JSON null as one value:
// both produce a null cell and both satisfy IS NULL. The protocol has exactly
// one NULL, encoded as a length of -1, and that is what both become. The
// distinction is not destroyed, it is simply not carried by the value: a client
// that needs it asks for it in the statement, with this dialect's IS MISSING,
// which is true only for a path that resolves to nothing.
//
// One consequence is worth stating because it surprises people: a NULL from
// this server never means "the JSON literal null was stored here" and never
// means "the field was absent". It means one of the two and does not say which.

// A columnType is how one result column is declared on the wire.
type columnType struct {
	oid int32
	// size is the type's fixed byte width, or -1 for a variable-width type. It
	// is advisory — the DataRow carries its own length — but clients do read it
	// and a wrong value there is a wrong value.
	size int16
}

var (
	typeJSON        = columnType{oid: oidJSON, size: -1}
	typeJSONB       = columnType{oid: oidJSONB, size: -1}
	typeInt2        = columnType{oid: oidInt2, size: 2}
	typeInt4        = columnType{oid: oidInt4, size: 4}
	typeInt8        = columnType{oid: oidInt8, size: 8}
	typeFloat8      = columnType{oid: oidFloat8, size: 8}
	typeBool        = columnType{oid: oidBool, size: 1}
	typeText        = columnType{oid: oidText, size: -1}
	typeVarchar     = columnType{oid: oidVarchar, size: -1}
	typeName        = columnType{oid: oidName, size: 64}
	typeBPChar      = columnType{oid: oidBPChar, size: -1}
	typeDate        = columnType{oid: oidDate, size: 4}
	typeTime        = columnType{oid: oidTime, size: 8}
	typeTimestamp   = columnType{oid: oidTimestamp, size: 8}
	typeTimestamptz = columnType{oid: oidTimestamptz, size: 8}
	typeInterval    = columnType{oid: oidInterval, size: 16}
	typeTimetz      = columnType{oid: oidTimetz, size: 12}
	typeUUID        = columnType{oid: oidUUID, size: 16}
	typeBytea       = columnType{oid: oidBytea, size: -1}
	typeNumeric     = columnType{oid: oidNumeric, size: -1}
	typeVoid        = columnType{oid: oidVoid, size: 4}
)

// A column is one entry in a RowDescription.
type column struct {
	name        string
	tableOID    uint32
	attrNum     int16
	typ         columnType
	bpcharWidth int32 // declared CHAR(n) width for text-format blank padding; 0 if unpadded
}

// columnsFor maps a statement's output schema onto wire columns.
func columnsFor(dst []column, names []string, schema []query.OutputColumn) []column {
	dst = dst[:0]
	for i, name := range names {
		typ := typeJSON
		if i < len(schema) {
			switch {
			case schema[i].Reduction == query.ReductionCount ||
				schema[i].Reduction == query.ReductionWindowInteger:
				typ = typeInt8
			case schema[i].Representation == query.OutputSQLInt8:
				typ = typeInt8
			case schema[i].Representation == query.OutputSQLInt4:
				typ = typeInt4
			case schema[i].Representation == query.OutputSQLInt2:
				typ = typeInt2
			case schema[i].Representation == query.OutputSQLNumeric,
				schema[i].Representation == query.OutputSQLNumber:
				// A computed number whose operands are schemaless is still a
				// SQL numeric value: PostgreSQL resolves such arithmetic to
				// numeric, never json.
				typ = typeNumeric
			case schema[i].Representation == query.OutputSQLFloat8:
				typ = typeFloat8
			case schema[i].Representation == query.OutputSQLText:
				typ = typeText
			case schema[i].Representation == query.OutputSQLBool:
				typ = typeBool
			case schema[i].Representation == query.OutputSQLVarchar:
				typ = typeVarchar
			case schema[i].Representation == query.OutputSQLName:
				typ = typeName
			case schema[i].Representation == query.OutputSQLBPChar:
				typ = typeBPChar
			case schema[i].Representation == query.OutputSQLTimestamp:
				typ = typeTimestamp
			case schema[i].Representation == query.OutputSQLTimestampTZ:
				typ = typeTimestamptz
			case schema[i].Representation == query.OutputSQLDate:
				typ = typeDate
			case schema[i].Representation == query.OutputSQLTime:
				typ = typeTime
			case schema[i].Representation == query.OutputSQLTimeTZ:
				typ = typeTimetz
			case schema[i].Representation == query.OutputSQLInterval:
				typ = typeInterval
			}
		}
		dst = append(dst, column{name: name, typ: typ})
	}
	return dst
}

// rowDescription writes the result schema.
//
// Columns identified as direct projections of a cataloged table or view carry
// that relation's deterministic pg_class.oid and 1-based pg_attribute.attnum
// (or attnum 0 for a whole-document projection); computed expressions,
// aggregates, literals, and set operations carry zero for both, matching the
// PostgreSQL wire specification. The type modifier is -1, which is "no
// modifier" for every type here.
//
// The format code in each field must be the format the DataRow will actually
// use. Sending a description that says text and rows that are binary is the
// single most damaging inconsistency available in this protocol, because the
// client decodes without complaint and gets nonsense, so the formats are passed
// in from the same slice the row encoder reads.
func (w *writer) rowDescription(cols []column, formats []int16) error {
	size, err := rowDescriptionSize(cols)
	if err != nil {
		return err
	}
	w.begin(msgRowDescription)
	if w.err == nil {
		w.out = appendRowDescriptionBody(slices.Grow(w.out, size), cols, formats)
	}
	w.end()
	return nil
}

// preparedRowDescription writes the RowDescription of stmt for formats.
func (w *writer) preparedRowDescription(stmt *prepared, formats []int16) error {
	if stmt == nil {
		return nil
	}
	frame, err := stmt.rowDescription(formats)
	if err != nil {
		return err
	}
	w.write(frame)
	return nil
}

// rowDescription returns the RowDescription frame for formats. It encodes one
// for each class of formats once, and stays valid until the next call.
func (p *prepared) rowDescription(formats []int16) (frame []byte, err error) {
	if len(formats) == 0 || allFormat(formats, formatText) {
		if p.rowDescText == nil {
			p.rowDescText, err = encodeRowDescriptionFrame(nil, p.cols, nil)
		}
		return p.rowDescText, err
	}
	if allFormat(formats, formatBinary) {
		if p.rowDescBin == nil {
			p.rowDescBin, err = encodeRowDescriptionFrame(nil, p.cols, formats)
		}
		return p.rowDescBin, err
	}
	if p.rowDescCustom == nil || !slices.Equal(p.rowDescFormats, formats) {
		frame, err := encodeRowDescriptionFrame(p.rowDescCustom[:0], p.cols, formats)
		if err != nil {
			return nil, err
		}
		p.rowDescCustom = frame
		p.rowDescFormats = append(p.rowDescFormats[:0], formats...)
	}
	return p.rowDescCustom, nil
}

func allFormat(formats []int16, want int16) bool {
	for _, f := range formats {
		if f&1 != want {
			return false
		}
	}
	return true
}

func encodeRowDescriptionFrame(dst []byte, cols []column, formats []int16) ([]byte, error) {
	size, err := rowDescriptionSize(cols)
	if err != nil {
		return nil, err
	}
	if cap(dst) < 5+size {
		dst = make([]byte, 0, 5+size)
	}
	dst = append(dst[:0], msgRowDescription)
	dst = binary.BigEndian.AppendUint32(dst, uint32(size+4))
	return appendRowDescriptionBody(dst, cols, formats), nil
}

func appendRowDescriptionBody(dst []byte, cols []column, formats []int16) []byte {
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(cols)))
	for i, c := range cols {
		dst = append(dst, c.name...)
		dst = append(dst, 0)
		dst = binary.BigEndian.AppendUint32(dst, c.tableOID)
		dst = binary.BigEndian.AppendUint16(dst, uint16(c.attrNum))
		dst = binary.BigEndian.AppendUint32(dst, uint32(c.typ.oid))
		dst = binary.BigEndian.AppendUint16(dst, uint16(c.typ.size))
		dst = append(dst, 0xff, 0xff, 0xff, 0xff) // type modifier -1
		dst = binary.BigEndian.AppendUint16(dst, uint16(formatFor(formats, i)))
	}
	return dst
}

// rowDescriptionSize admits the complete message before the writer touches
// its buffer. A column name is SQL input, and repeating a large one is an
// output-amplification path unless the sum is bounded independently of the
// frontend message that produced it.
func rowDescriptionSize(cols []column) (int, error) {
	if len(cols) > maxResultColumns {
		return 0, newError(sqlstateProgramLimitExceeded,
			"a result has too many columns for the PostgreSQL protocol boundary")
	}
	size := 2 // Int16 field count.
	for i := range cols {
		// One terminating NUL plus the 18 fixed bytes following each name.
		const fixed = 1 + 4 + 2 + 4 + 2 + 4 + 2
		n := len(cols[i].name) + fixed
		if n > maxRowDescriptionBytes-size {
			return 0, newError(sqlstateProgramLimitExceeded,
				"a RowDescription exceeds the PostgreSQL message bound")
		}
		size += n
	}
	return size, nil
}

// appendUint32 appends v in big-endian order.
func appendUint32(dst []byte, v uint32) []byte {
	return append(dst, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

// appendUint64 appends v in big-endian order.
func appendUint64(dst []byte, v uint64) []byte {
	return append(dst,
		byte(v>>56), byte(v>>48), byte(v>>40), byte(v>>32),
		byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

// fixedRow writes one DataRow of values already held as text, a nil entry
// meaning NULL. It serves the fixed result sets in command.go — SHOW,
// version(), a literal SELECT — which have no cells and no schemaless types.
//
// A text column needs no conversion in either format, because text's binary
// encoding is its bytes unchanged. int8, float8, and bool use their PostgreSQL
// binary encodings when requested. int8 and float8 are converted back from
// their digits, which is exact for every value that reached this path and is
// the only place in this package where a value is re-parsed rather than carried.
func (w *writer) fixedRow(cols []column, values []string, valid []uint64, off int, formats []int16) error {
	if len(values) != len(cols) {
		return newError(sqlstateInternalError,
			"a fixed result row does not match its result schema")
	}
	if len(values) > maxResultColumns {
		return newError(sqlstateProgramLimitExceeded,
			"a fixed result row has too many columns for the PostgreSQL protocol boundary")
	}
	size := 2 + 4*len(values)
	for i, val := range values {
		if valid != nil && valid[(off+i)>>6]&(uint64(1)<<((off+i)&63)) == 0 {
			continue
		}
		n := len(val)
		if formatFor(formats, i) == formatBinary {
			switch cols[i].typ.oid {
			case 1009: // fixed text[] values for current_schemas(false|true)
				switch val {
				case "{public}":
					n = 30 // 20-byte header + 4-byte len + 6-byte "public"
				case "{pg_catalog,public}":
					n = 44 // 20-byte header + (4+10) + (4+6)
				default:
					return newError(sqlstateInternalError, "invalid fixed search path")
				}
			case oidInt4:
				n = 4
				if _, err := strconv.ParseInt(val, 10, 32); err != nil {
					return newError(sqlstateInternalError,
						"a fixed column declared int4 does not contain an int32")
				}
			case oidInt8:
				n = 8
				if _, err := strconv.ParseInt(val, 10, 64); err != nil {
					return newError(sqlstateInternalError,
						"a fixed column declared int8 does not contain an int64")
				}
			case oidNumeric:
				spec, err := parsePGNumericSpec(val)
				if err != nil {
					return newError(sqlstateInternalError,
						"a fixed column declared numeric does not contain a number")
				}
				n = 8
				if !spec.isNaN && !spec.isZero {
					n = spec.wireLen
				}
			case oidFloat8:
				n = 8
				if _, err := strconv.ParseFloat(val, 64); err != nil {
					return newError(sqlstateInternalError,
						"a fixed column declared float8 does not contain a float64")
				}
			case oidBool:
				n = 1
				if val != "t" && val != "f" {
					return newError(sqlstateInternalError,
						"a fixed column declared bool does not contain t or f")
				}
			}
		}
		if n > maxDataRowBytes-size {
			return newError(sqlstateProgramLimitExceeded,
				"a fixed result row exceeds the PostgreSQL message bound")
		}
		size += n
	}
	w.begin(msgDataRow)
	w.int16(len(values))
	for i, val := range values {
		if valid != nil && valid[(off+i)>>6]&(uint64(1)<<((off+i)&63)) == 0 {
			w.int32(-1)
			continue
		}
		if formatFor(formats, i) == formatBinary {
			switch cols[i].typ.oid {
			case 1009:
				if val == "{pg_catalog,public}" {
					w.int32(44)
					w.int32(1) // dimensions
					w.int32(0) // no nulls
					w.int32(oidText)
					w.int32(2) // dimension length
					w.int32(1) // lower bound
					w.int32(10)
					w.rawString("pg_catalog")
					w.int32(6)
					w.rawString("public")
					continue
				}
				w.int32(30)
				w.int32(1) // dimensions
				w.int32(0) // no nulls
				w.int32(oidText)
				w.int32(1) // dimension length
				w.int32(1) // lower bound
				w.int32(6)
				w.rawString("public")
				continue
			case oidInt4:
				n, _ := strconv.ParseInt(val, 10, 32)
				w.int32(4)
				w.out = binary.BigEndian.AppendUint32(w.out, uint32(n))
				continue
			case oidInt8:
				n, _ := strconv.ParseInt(val, 10, 64)
				w.int32(8)
				w.out = appendUint64(w.out, uint64(n))
				continue
			case oidNumeric:
				spec, _ := parsePGNumericSpec(val)
				lenPos := len(w.out)
				w.int32(0)
				w.out = appendPGNumericBinarySpec(w.out, spec)
				binary.BigEndian.PutUint32(w.out[lenPos:], uint32(len(w.out)-lenPos-4))
				continue
			case oidFloat8:
				f, _ := strconv.ParseFloat(val, 64)
				w.int32(8)
				w.out = appendUint64(w.out, math.Float64bits(f))
				continue
			case oidBool:
				w.int32(1)
				if val == "t" {
					w.out = append(w.out, 1)
				} else {
					w.out = append(w.out, 0)
				}
				continue
			}
		}
		w.int32(int32(len(val)))
		w.rawString(val)
	}
	w.end()
	return nil
}
