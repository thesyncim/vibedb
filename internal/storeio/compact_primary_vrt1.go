package storeio

import "github.com/thesyncim/vibecodec/vrs1"

const (
	vrt1TupleMagic       = "VRT1"
	vrt1TupleVersion     = 1
	vrt1TupleHeaderBytes = 8

	// MaxVRT1StripeColumns caps columns per VRS1 stripe.
	MaxVRT1StripeColumns = vrs1.MaxStripeColumns
	// MaxVRT1StripeRows caps rows per VRS1 stripe.
	MaxVRT1StripeRows = vrs1.MaxStripeRows
)

var (
	// ErrCompactVRT1Corrupt reports malformed, truncated, CRC-invalid, or non-canonical VRS1/VRT1 bytes.
	ErrCompactVRT1Corrupt = vrs1.ErrCorrupt
	// ErrCompactVRT1Schema reports an invalid or mismatched VRS1 schema.
	ErrCompactVRT1Schema = vrs1.ErrSchema
	// ErrCompactVRT1Type reports a column type mismatch on encode or projection.
	ErrCompactVRT1Type = vrs1.ErrType
)

// VRT1ColumnKind names a fixed-schema VRT1/VRS1 column type.
type VRT1ColumnKind = vrs1.ColumnKind

const (
	VRT1ColInvalid   = vrs1.ColInvalid
	VRT1ColInt64     = vrs1.ColInt64
	VRT1ColFloat64   = vrs1.ColFloat64
	VRT1ColBool      = vrs1.ColBool
	VRT1ColText      = vrs1.ColText
	VRT1ColTimestamp = vrs1.ColTimestamp // int64 Unix nanoseconds
	VRT1ColUUID      = vrs1.ColUUID      // 16 raw bytes
)

// VRT1ColumnSpec describes one column in a VRS1 schema.
type VRT1ColumnSpec = vrs1.ColumnSpec

// VRT1Schema is the immutable compiled schema shared by VRT1 tuples and VRS1 stripes.
type VRT1Schema = vrs1.Schema

// CompileVRT1Schema compiles column layout metadata once per schema.
func CompileVRT1Schema(specs []VRT1ColumnSpec) (*VRT1Schema, error) {
	return vrs1.CompileSchema(specs)
}

// VRT1ColumnCodec identifies the encoding selected for one VRS1 column block.
type VRT1ColumnCodec = vrs1.ColumnCodec

// VRT1ColumnInput supplies one column's dense typed slice plus optional NULL
// bitmap ((rows+7)/8 bytes, bit i == 1 means row i is NULL).
type VRT1ColumnInput = vrs1.ColumnInput

// VRT1StripeScratch owns reusable buffers so warm encode, decode, and column
// projection perform zero heap allocations.
type VRT1StripeScratch = vrs1.Scratch

// CompactVRT1Stripe is a validated, zero-copy reader over a VRS1 stripe.
type CompactVRT1Stripe = vrs1.Stripe

// EncodeCompactVRT1StripeInto encodes column vectors directly into a canonical,
// CRC32C-verified VRS1 stripe with zero JSON formatting. Warm calls perform zero
// heap allocations.
func EncodeCompactVRT1StripeInto(
	dst []byte,
	schema *VRT1Schema,
	rows int,
	cols []VRT1ColumnInput,
	scratch *VRT1StripeScratch,
) ([]byte, error) {
	return vrs1.EncodeInto(dst, schema, rows, cols, scratch)
}

// OpenCompactVRT1Stripe validates the VRS1 header, CRC32C, schema match, and
// contiguous column directory bounds with zero heap allocations.
func OpenCompactVRT1Stripe(src []byte, schema *VRT1Schema) (CompactVRT1Stripe, error) {
	return vrs1.Open(src, schema)
}
