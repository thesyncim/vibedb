package pgwire

import (
	"bytes"
	"encoding/binary"
	"math"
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
	name     string
	tableOID uint32
	attrNum  int16
	typ      columnType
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
	if err := checkRowDescription(cols); err != nil {
		return err
	}
	w.begin(msgRowDescription)
	w.int16(len(cols))
	for i, c := range cols {
		w.str(c.name)
		w.int32(int32(c.tableOID))
		w.int16(int(c.attrNum))
		w.int32(c.typ.oid)
		w.int16(int(c.typ.size))
		w.int32(-1) // type modifier
		w.int16(int(formatFor(formats, i)))
	}
	w.end()
	return nil
}

// checkRowDescription admits the complete message before the writer touches
// its buffer. A column name is SQL input, and repeating a large one is an
// output-amplification path unless the sum is bounded independently of the
// frontend message that produced it.
func checkRowDescription(cols []column) error {
	if len(cols) > maxResultColumns {
		return newError(sqlstateProgramLimitExceeded,
			"a result has too many columns for the PostgreSQL protocol boundary")
	}
	size := 2 // Int16 field count.
	for i := range cols {
		// One terminating NUL plus the 18 fixed bytes following each name.
		const fixed = 1 + 4 + 2 + 4 + 2 + 4 + 2
		n := len(cols[i].name) + fixed
		if n > maxRowDescriptionBytes-size {
			return newError(sqlstateProgramLimitExceeded,
				"a RowDescription exceeds the PostgreSQL message bound")
		}
		size += n
	}
	return nil
}

// checkDataRows walks a copy of an executed cursor and admits every DataRow
// before the first one is written.
//
// Result materialization already happens atomically under the executor's row
// and byte budgets. The protocol has one additional, independent constraint:
// each backend message body is bounded by maxDataRowBytes. A small first row
// followed by a row that repeats one large projection many times must not send
// the first row and only then discover that the second cannot be represented.
// Cursor is deliberately a value, so this pass advances only its copy and
// retains no per-row storage.
func checkDataRows(cursor query.Cursor, cols []column, formats []int16) error {
	if len(cols) > maxResultColumns {
		return newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL protocol boundary")
	}
	framing := 2 + 4*len(cols)
	if framing > maxDataRowBytes {
		return newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL message bound")
	}
	uniformFormat := int16(formatText)
	perColFormat := false
	switch len(formats) {
	case 0:
	case 1:
		uniformFormat = formats[0]
	default:
		perColFormat = true
	}
	for cursor.Next() {
		size := framing
		for i := range cols {
			cell := cursor.Cell(i)
			if cell.IsNull() {
				continue
			}
			format := uniformFormat
			if perColFormat && i < len(formats) {
				format = formats[i]
			}
			n, err := cellWireSize(cell, cols[i].typ, format)
			if err != nil {
				return err
			}
			if n > maxDataRowBytes-size {
				return newError(sqlstateProgramLimitExceeded,
					"a result row exceeds the PostgreSQL message bound")
			}
			size += n
		}
	}
	return nil
}

// Length functions produce a decimal spelling in the scalar result arena.
// A binary int4 must be range checked before the first row is sent.
func int4Cell(cell query.Cell) (int32, bool) {
	v, ok := cell.Int64()
	if !ok && cell.Kind() == query.TypeNumber && len(cell.Payload()) != 0 {
		var err error
		v, err = parseASCIIInt64(cell.Payload())
		ok = err == nil
	}
	return int32(v), ok && v >= math.MinInt32 && v <= math.MaxInt32
}

// int2Cell is int4Cell for a smallint result.
func int2Cell(cell query.Cell) (int16, bool) {
	v, ok := int4Cell(cell)
	return int16(v), ok && v >= math.MinInt16 && v <= math.MaxInt16
}

// cellWireSize is the allocation-free size twin of appendDataRow. Keep the two
// switches exhaustive together: preflight must reject every value appendDataRow
// would reject, and must return exactly the number of bytes appendDataRow writes.
func cellWireSize(cell query.Cell, typ columnType, format int16) (int, error) {
	switch typ.oid {
	case oidInt2:
		v, ok := int2Cell(cell)
		if !ok {
			return 0, newError(sqlstateInternalError, "invalid int2 result")
		}
		if format == formatBinary {
			return 2, nil
		}
		var scratch [8]byte
		return len(strconv.AppendInt(scratch[:0], int64(v), 10)), nil
	case oidInt4:
		v, ok := int4Cell(cell)
		if !ok {
			return 0, newError(sqlstateInternalError, "invalid int4 result")
		}
		if format == formatBinary {
			return 4, nil
		}
		var scratch [12]byte
		return len(strconv.AppendInt(scratch[:0], int64(v), 10)), nil
	case oidInt8:
		v, ok := cell.Int64()
		if !ok {
			return 0, newError(sqlstateInternalError,
				"a column declared int8 produced a value that is not an integer")
		}
		if format == formatBinary {
			return 8, nil
		}
		var scratch [32]byte
		return len(strconv.AppendInt(scratch[:0], v, 10)), nil

	case oidFloat8:
		v, ok := cell.Float64()
		if !ok {
			return 0, newError(sqlstateInternalError,
				"a column declared float8 produced a value that is not a number")
		}
		if format == formatBinary {
			return 8, nil
		}
		var scratch [32]byte
		return len(appendFloat8Text(scratch[:0], v)), nil

	case oidJSON, oidJSONB:
		extra := 0
		if typ.oid == oidJSONB && format == formatBinary {
			extra = 1 // PostgreSQL jsonb binary version byte (0x01)
		}
		if payload := cell.Payload(); payload != nil {
			if len(payload) == 0 {
				return 0, newError(sqlstateInternalError,
					"a result cell produced no JSON encoding")
			}
			if cell.Kind() == query.TypeNumber && bytes.IndexAny(payload, "eE") >= 0 {
				return extra + query.PositionalNumberLen(payload), nil
			}
			return extra + len(payload), nil
		}
		// Only computed numeric cells have no source spelling. Every JSON
		// number produced by the executor fits in this fixed scratch: int64 is
		// at most 20 bytes and float64's shortest round-trip form at most 24.
		var scratch [32]byte
		encoded := cell.AppendJSON(scratch[:0])
		if len(encoded) == 0 {
			return 0, newError(sqlstateInternalError,
				"a result cell produced no JSON encoding")
		}
		return extra + len(encoded), nil

	case oidText, oidVarchar, oidName, oidBPChar:
		text, ok := cell.TextBytes()
		if !ok {
			return 0, newError(sqlstateInternalError,
				"a column declared string produced a value that is not a string")
		}
		return len(text), nil

	case oidBool:
		_, ok := cell.Bool()
		if !ok {
			return 0, newError(sqlstateInternalError,
				"a column declared bool produced a value that is not boolean")
		}
		if format == formatBinary {
			return 1, nil
		}
		return 1, nil // PostgreSQL text bool is the one-byte spelling t/f.

	case oidDate, oidTime, oidTimestamp, oidTimestamptz, oidInterval, oidTimetz, oidUUID, oidBytea, oidNumeric:
		return nativeTypedCellWireSize(cell, typ.oid, format)

	default:
		return 0, newError(sqlstateInternalError, "unhandled result column type")
	}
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

// appendFloat8Text appends PostgreSQL's float8 text representation of v.
func appendFloat8Text(dst []byte, v float64) []byte {
	switch {
	case math.IsNaN(v):
		return append(dst, "NaN"...)
	case math.IsInf(v, 1):
		return append(dst, "Infinity"...)
	case math.IsInf(v, -1):
		return append(dst, "-Infinity"...)
	default:
		return strconv.AppendFloat(dst, v, 'g', -1, 64)
	}
}

// columnsHaveFixedWireWidth reports whether every column in cols has a tiny
// fixed maximum wire encoding (int8 <= 20 bytes, float8 <= 24 bytes, bool = 1 byte),
// making it mathematically impossible for any row to exceed maxDataRowBytes.
func columnsHaveFixedWireWidth(cols []column) bool {
	for i := range cols {
		switch cols[i].typ.oid {
		case oidInt8, oidFloat8, oidBool:
		default:
			return false
		}
	}
	return true
}

// A rowEncoder encodes DataRow messages directly into the session writer's
// scratch buffer, backpatching each 4-byte field length and the 4-byte message
// length in place without an intermediate per-row copy.
type rowEncoder struct{}

// appendDataRow appends one complete msgDataRow frame directly onto dst,
// writing known-length fields in one pass and backpatching variable computed
// field lengths plus the 4-byte message length in place. On any error dst is
// returned truncated back to its original length so no partial DataRow ever
// enters the buffer.
func appendDataRow(dst []byte, cells []query.Cell, cols []column, formats []int16) ([]byte, error) {
	msgStart := len(dst)
	if len(cells) != len(cols) {
		return dst, newError(sqlstateInternalError,
			"the executor returned a row whose width does not match its result schema")
	}
	if len(cells) > maxResultColumns {
		return dst, newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL protocol boundary")
	}
	// The body begins with the column count and one length word per column.
	// Account that fixed framing before any value is copied, then admit each
	// payload against the remaining row budget. This is the output-side
	// counterpart to maxMessageBody: projecting one large value repeatedly
	// must not amplify a tiny SELECT into an unbounded backend allocation.
	framing := 2 + 4*len(cells)
	if framing > maxDataRowBytes {
		return dst, newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL message bound")
	}
	rem := maxDataRowBytes - framing
	uniformFormat := int16(formatText)
	perColFormat := false
	switch len(formats) {
	case 0:
	case 1:
		uniformFormat = formats[0]
	default:
		perColFormat = true
	}

	dst = append(dst, msgDataRow, 0, 0, 0, 0, byte(len(cells)>>8), byte(len(cells)))
	for i := range cells {
		cell := cells[i]
		if cell.IsNull() {
			dst = append(dst, 0xff, 0xff, 0xff, 0xff)
			continue
		}
		format := uniformFormat
		if perColFormat && i < len(formats) {
			format = formats[i]
		}
		switch cols[i].typ.oid {
		case oidJSON, oidJSONB:
			jsonbBinary := cols[i].typ.oid == oidJSONB && format == formatBinary
			if payload := cell.Payload(); payload != nil {
				if len(payload) == 0 {
					return dst[:msgStart], newError(sqlstateInternalError,
						"a result cell produced no JSON encoding")
				}
				positional := cell.Kind() == query.TypeNumber && bytes.IndexAny(payload, "eE") >= 0
				valLen := len(payload)
				if positional {
					valLen = query.PositionalNumberLen(payload)
				}
				if jsonbBinary {
					valLen++
				}
				if valLen > rem {
					return dst[:msgStart], newError(sqlstateProgramLimitExceeded,
						"a result row exceeds the PostgreSQL message bound")
				}
				rem -= valLen
				dst = appendUint32(dst, uint32(valLen))
				if jsonbBinary {
					dst = append(dst, 1)
				}
				if positional {
					// Computed numbers keep a canonical exponent encoding
					// internally; clients get PostgreSQL's positional text.
					dst = query.AppendPositionalNumber(dst, payload)
				} else {
					dst = append(dst, payload...)
				}
				continue
			}
			lenPos := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			valStart := len(dst)
			if jsonbBinary {
				dst = append(dst, 1)
			}
			dst = cell.AppendJSON(dst)
			valLen := len(dst) - valStart
			if valLen == 0 || (jsonbBinary && valLen == 1) {
				return dst[:msgStart], newError(sqlstateInternalError,
					"a result cell produced no JSON encoding")
			}
			if valLen > rem {
				return dst[:msgStart], newError(sqlstateProgramLimitExceeded,
					"a result row exceeds the PostgreSQL message bound")
			}
			rem -= valLen
			binary.BigEndian.PutUint32(dst[lenPos:valStart], uint32(valLen))

		case oidInt2, oidInt4, oidInt8:
			var v int64
			if cols[i].typ.oid == oidInt2 {
				n, ok := int2Cell(cell)
				if !ok {
					return dst[:msgStart], newError(sqlstateInternalError, "invalid int2 result")
				}
				if format == formatBinary {
					if rem < 2 {
						return dst[:msgStart], newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
					}
					rem -= 2
					dst = append(dst, 0, 0, 0, 2)
					dst = binary.BigEndian.AppendUint16(dst, uint16(n))
					continue
				}
				v = int64(n)
			} else if cols[i].typ.oid == oidInt4 {
				n, ok := int4Cell(cell)
				if !ok {
					return dst[:msgStart], newError(sqlstateInternalError, "invalid int4 result")
				}
				if format == formatBinary {
					if rem < 4 {
						return dst[:msgStart], newError(sqlstateProgramLimitExceeded, "a result row exceeds the PostgreSQL message bound")
					}
					rem -= 4
					dst = append(dst, 0, 0, 0, 4)
					dst = binary.BigEndian.AppendUint32(dst, uint32(n))
					continue
				}
				v = int64(n)
			} else {
				var ok bool
				v, ok = cell.Int64()
				if !ok {
					return dst[:msgStart], newError(sqlstateInternalError,
						"a column declared int8 produced a value that is not an integer")
				}
			}
			if format == formatBinary {
				if 8 > rem {
					return dst[:msgStart], newError(sqlstateProgramLimitExceeded,
						"a result row exceeds the PostgreSQL message bound")
				}
				rem -= 8
				u := uint64(v)
				dst = append(dst,
					0, 0, 0, 8,
					byte(u>>56), byte(u>>48), byte(u>>40), byte(u>>32),
					byte(u>>24), byte(u>>16), byte(u>>8), byte(u))
				continue
			}
			lenPos := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			valStart := len(dst)
			dst = strconv.AppendInt(dst, v, 10)
			valLen := len(dst) - valStart
			if valLen > rem {
				return dst[:msgStart], newError(sqlstateProgramLimitExceeded,
					"a result row exceeds the PostgreSQL message bound")
			}
			rem -= valLen
			binary.BigEndian.PutUint32(dst[lenPos:valStart], uint32(valLen))

		case oidFloat8:
			v, ok := cell.Float64()
			if !ok {
				return dst[:msgStart], newError(sqlstateInternalError,
					"a column declared float8 produced a value that is not a number")
			}
			if format == formatBinary {
				if 8 > rem {
					return dst[:msgStart], newError(sqlstateProgramLimitExceeded,
						"a result row exceeds the PostgreSQL message bound")
				}
				rem -= 8
				u := math.Float64bits(v)
				dst = append(dst,
					0, 0, 0, 8,
					byte(u>>56), byte(u>>48), byte(u>>40), byte(u>>32),
					byte(u>>24), byte(u>>16), byte(u>>8), byte(u))
				continue
			}
			lenPos := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			valStart := len(dst)
			dst = appendFloat8Text(dst, v)
			valLen := len(dst) - valStart
			if valLen > rem {
				return dst[:msgStart], newError(sqlstateProgramLimitExceeded,
					"a result row exceeds the PostgreSQL message bound")
			}
			rem -= valLen
			binary.BigEndian.PutUint32(dst[lenPos:valStart], uint32(valLen))

		case oidBool:
			v, ok := cell.Bool()
			if !ok {
				return dst[:msgStart], newError(sqlstateInternalError,
					"a column declared bool produced a value that is not boolean")
			}
			if 1 > rem {
				return dst[:msgStart], newError(sqlstateProgramLimitExceeded,
					"a result row exceeds the PostgreSQL message bound")
			}
			rem--
			if format == formatBinary {
				var b byte
				if v {
					b = 1
				}
				dst = append(dst, 0, 0, 0, 1, b)
				continue
			}
			b := byte('f')
			if v {
				b = 't'
			}
			dst = append(dst, 0, 0, 0, 1, b)

		case oidText, oidVarchar, oidName, oidBPChar:
			text, ok := cell.TextBytes()
			if !ok {
				return dst[:msgStart], newError(sqlstateInternalError,
					"a column declared string produced a value that is not a string")
			}
			if len(text) > rem {
				return dst[:msgStart], newError(sqlstateProgramLimitExceeded,
					"a result row exceeds the PostgreSQL message bound")
			}
			rem -= len(text)
			dst = appendUint32(dst, uint32(len(text)))
			dst = append(dst, text...)

		case oidDate, oidTime, oidTimestamp, oidTimestamptz, oidInterval, oidTimetz, oidUUID, oidBytea, oidNumeric:
			var err error
			dst, rem, err = appendNativeTypedCell(dst, cell, cols[i].typ.oid, format, rem)
			if err != nil {
				return dst[:msgStart], err
			}

		default:
			return dst[:msgStart], newError(sqlstateInternalError, "unhandled result column type")
		}
	}
	binary.BigEndian.PutUint32(dst[msgStart+1:msgStart+5], uint32(len(dst)-msgStart-1))
	return dst, nil
}

// row writes one DataRow directly into w.buf and hands it to the buffered writer.
func (e *rowEncoder) row(w *writer, cells []query.Cell, cols []column, formats []int16) error {
	buf, err := appendDataRow(w.buf[:0], cells, cols, formats)
	if err != nil {
		w.buf = buf[:0]
		return err
	}
	w.buf = buf
	w.write(w.buf)
	return nil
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
func (w *writer) fixedRow(cols []column, values []*string, formats []int16) error {
	if len(values) != len(cols) {
		return newError(sqlstateInternalError,
			"a fixed result row does not match its result schema")
	}
	if len(values) > maxResultColumns {
		return newError(sqlstateProgramLimitExceeded,
			"a fixed result row has too many columns for the PostgreSQL protocol boundary")
	}
	size := 2 + 4*len(values)
	for i, v := range values {
		if v == nil {
			continue
		}
		n := len(*v)
		if formatFor(formats, i) == formatBinary {
			switch cols[i].typ.oid {
			case 1009: // fixed text[] values for current_schemas(false|true)
				switch *v {
				case "{public}":
					n = 30 // 20-byte header + 4-byte len + 6-byte "public"
				case "{pg_catalog,public}":
					n = 44 // 20-byte header + (4+10) + (4+6)
				default:
					return newError(sqlstateInternalError, "invalid fixed search path")
				}
			case oidInt4:
				n = 4
				if _, err := strconv.ParseInt(*v, 10, 32); err != nil {
					return newError(sqlstateInternalError,
						"a fixed column declared int4 does not contain an int32")
				}
			case oidInt8:
				n = 8
				if _, err := strconv.ParseInt(*v, 10, 64); err != nil {
					return newError(sqlstateInternalError,
						"a fixed column declared int8 does not contain an int64")
				}
			case oidNumeric:
				spec, err := parsePGNumericSpec(*v)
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
				if _, err := strconv.ParseFloat(*v, 64); err != nil {
					return newError(sqlstateInternalError,
						"a fixed column declared float8 does not contain a float64")
				}
			case oidBool:
				n = 1
				if *v != "t" && *v != "f" {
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
	for i, v := range values {
		if v == nil {
			w.int32(-1)
			continue
		}
		if formatFor(formats, i) == formatBinary {
			switch cols[i].typ.oid {
			case 1009:
				if *v == "{pg_catalog,public}" {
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
				n, _ := strconv.ParseInt(*v, 10, 32)
				w.int32(4)
				w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(n))
				continue
			case oidInt8:
				n, _ := strconv.ParseInt(*v, 10, 64)
				w.int32(8)
				w.buf = appendUint64(w.buf, uint64(n))
				continue
			case oidNumeric:
				spec, _ := parsePGNumericSpec(*v)
				lenPos := len(w.buf)
				w.int32(0)
				w.buf = appendPGNumericBinarySpec(w.buf, spec)
				binary.BigEndian.PutUint32(w.buf[lenPos:], uint32(len(w.buf)-lenPos-4))
				continue
			case oidFloat8:
				f, _ := strconv.ParseFloat(*v, 64)
				w.int32(8)
				w.buf = appendUint64(w.buf, math.Float64bits(f))
				continue
			case oidBool:
				w.int32(1)
				if *v == "t" {
					w.buf = append(w.buf, 1)
				} else {
					w.buf = append(w.buf, 0)
				}
				continue
			}
		}
		w.int32(int32(len(*v)))
		w.rawString(*v)
	}
	w.end()
	return nil
}
