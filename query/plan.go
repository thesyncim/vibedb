package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// Prepare compiles q now instead of at its first execution, so a malformed
// query — an unparsable path, a projection absent from GROUP BY, a mixed
// projection and aggregate — is reported where it was written rather than from
// inside a hot loop. It is otherwise optional: execution compiles once through
// the same [sync.Once] and returns the identical error. Repeated calls are
// idempotent and return the cached result, so Prepare is also the cheap way to
// force compilation before timing anything.
func (q *Query) Prepare() error {
	if q == nil {
		return fmt.Errorf("query: cannot prepare a nil Query")
	}
	_, err := q.compiled()
	return err
}

// A Reduction identifies the typed reduction performed by an output column.
// ReductionNone denotes a projected JSON value.
type Reduction uint8

const (
	ReductionNone Reduction = iota
	ReductionCount
	ReductionSum
	ReductionAvg
	ReductionMin
	ReductionMax
	// ReductionWindowInteger identifies analytic outputs whose SQL type is an
	// exact signed 64-bit integer: ranking functions, NTILE, and window COUNT.
	ReductionWindowInteger
	// ReductionWindowNumber identifies analytic outputs that are statically
	// numeric but are not restricted to int64, including distribution and
	// window aggregate functions.
	ReductionWindowNumber
)

// OutputRepresentation identifies the caller-visible SQL representation of a
// statically typed expression. Its zero value deliberately preserves the
// engine's established JSON boundary: knowing that a JSON cell currently
// contains a string or number is not enough to reinterpret that value as SQL
// text or numeric. Only lowering that actually computes a SQL scalar opts in.
type OutputRepresentation uint8

const (
	OutputJSON OutputRepresentation = iota
	OutputSQLNumber
	OutputSQLText
	OutputSQLBool
	// OutputSQLVarchar, OutputSQLName, and OutputSQLBPChar preserve the exact
	// PostgreSQL string-category domain selected during common-type analysis.
	// Their cells are still TypeString; the distinction exists for adapters
	// which must publish an exact result OID.
	OutputSQLVarchar
	OutputSQLName
	OutputSQLBPChar
	// Preserve declared numeric domains on routine output rows. Unlike
	// OutputSQLNumber, each has an unambiguous PostgreSQL wire type.
	OutputSQLInt8
	OutputSQLFloat8
	// OutputSQLInt2, OutputSQLInt4, and OutputSQLNumeric are the exact
	// statically resolved types of computed numeric expressions: integer
	// arithmetic keeps its operand width and numeric arithmetic is numeric.
	// OutputSQLNumber remains the numeric category whose exact type is not
	// statically known (a schemaless operand).
	OutputSQLInt2
	OutputSQLInt4
	OutputSQLNumeric
	// The declared date/time types MIN and MAX keep. Cells are TypeString
	// holding the type's PostgreSQL output form (timestamps in the stored
	// fixed-width UTC form, which adapters print in the session's style).
	OutputSQLTimestamp
	OutputSQLTimestampTZ
	OutputSQLDate
	OutputSQLTime
	OutputSQLTimeTZ
	OutputSQLInterval
)

// IsSQLNumber reports every representation whose cells are SQL numbers.
func (o OutputRepresentation) IsSQLNumber() bool {
	switch o {
	case OutputSQLNumber, OutputSQLInt2, OutputSQLInt4, OutputSQLInt8, OutputSQLNumeric, OutputSQLFloat8:
		return true
	}
	return false
}

// numericRepresentation publishes a statically typed numeric expression.
func numericRepresentation(t sqlast.SQLType) OutputRepresentation {
	switch t {
	case sqlast.SQLTypeInt2:
		return OutputSQLInt2
	case sqlast.SQLTypeInt4:
		return OutputSQLInt4
	case sqlast.SQLTypeInt8:
		return OutputSQLInt8
	case sqlast.SQLTypeNumeric:
		return OutputSQLNumeric
	case sqlast.SQLTypeFloat4, sqlast.SQLTypeFloat8:
		return OutputSQLFloat8
	default:
		return OutputSQLNumber
	}
}

// OutputColumn is cold result-schema metadata. Ordinal is the stable column ID
// used by the typed result batch; Header is its display spelling.
type OutputColumn struct {
	Header    string
	Ordinal   uint32
	Reduction Reduction
	// Type is TypeAny for a schemaless projection and TypeNumber for the
	// current aggregate family. Future aggregate or schema-aware output types
	// extend ValueType without changing column ordinals or instruction opcodes.
	Type ValueType
	// Representation is independent of Type. VALUES, ordinary projections,
	// set operands, and EXPLAIN may have a statically known cell kind while
	// still retaining exact JSON encoding. Computed arithmetic, concatenation,
	// and explicit CAST targets select their SQL boundary representation.
	Representation OutputRepresentation
	// IsTimestamp marks statically known timestamp outputs (e.g. NOW(),
	// TO_TIMESTAMP(), TIMESTAMP casts, timestamp ± interval) so drivers can
	// decode them as native time.Time values without re-walking raw ASTs.
	// TimestampKind distinguishes TIMESTAMP WITHOUT TIME ZONE from TIMESTAMPTZ.
	IsTimestamp   bool
	TimestampKind sqlast.TimestampTypeKind
}

// AppendSchema appends q's output schema to dst, compiling q if execution has
// not already done so, and allocating nothing when dst has enough capacity.
// Headers borrow immutable compiled-plan storage. A query that does not
// compile has no schema and leaves dst untouched; the error is reported by
// [Query.Prepare] or by execution, so a transport encoder negotiating a schema
// never has to distinguish "no columns" from "not a query".
func (q *Query) AppendSchema(dst []OutputColumn) []OutputColumn {
	if q == nil {
		return dst
	}
	p, err := q.compiled()
	if err != nil {
		return dst
	}
	for i, col := range p.columns {
		valueType := TypeAny
		if col.agg != aggNone {
			valueType = TypeNumber
		}
		out := OutputColumn{
			Header:    p.headers[i],
			Ordinal:   uint32(i),
			Reduction: Reduction(col.agg),
			Type:      valueType,
		}
		switch col.agg {
		case aggSum, aggAvg:
			out.Representation = aggregateRepresentation(col.agg == aggAvg, col.argType)
		case aggMin, aggMax:
			out.Representation = extremeRepresentation(col.argType)
			out.Type = extremeValueType(col.argType)
		}
		dst = append(dst, out)
	}
	return dst
}
