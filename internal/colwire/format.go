package colwire

import "errors"

// Version is the batch format version written in byte 0 of every batch.
const Version = 1

const (
	headerSize = 8

	flagCompMask uint8 = 0x03
	compNone     uint8 = 0
	compLZ4      uint8 = 1
	compZstd     uint8 = 2 // reserved; not produced or accepted yet
)

// Physical kinds (low nibble of a column's first byte, and child kinds of a
// MIXED column).
const (
	kindNull      uint8 = 0 // every row is NULL; the column is this one byte
	kindBool      uint8 = 1
	kindInt       uint8 = 2 // int64 with canonical decimal spelling
	kindFloat     uint8 = 3 // float64 whose spelling is shortest 'g'
	kindStr       uint8 = 4 // decoded text with canonical JSON escaping
	kindStrRaw    uint8 = 5 // a string kept as its exact quoted JSON spelling
	kindNumText   uint8 = 6 // a number kept as its exact JSON spelling
	kindJSON      uint8 = 7 // raw JSON object/array bytes
	kindMixed     uint8 = 8
	numKinds            = 9
	numValueKinds       = 8 // kinds a cell can be classified into (1..7, 0 unused)
)

// Null forms (bits 4-5 of a column's first byte).
const (
	nullNone      uint8 = 0
	nullBitmap    uint8 = 1
	nullPositions uint8 = 2
)

// Vector encodings. One namespace; each vector type accepts a subset.
const (
	encConst    uint8 = 0 // int float bool bytes
	encPlain    uint8 = 1 // int float bytes
	encFOR      uint8 = 2 // int
	encDelta    uint8 = 3 // int
	encRLE      uint8 = 4 // int
	encDict     uint8 = 5 // int float bytes
	encALP      uint8 = 6 // float
	encBitmap   uint8 = 7 // bool
	encOff32    uint8 = 8 // bytes
	encTemplate uint8 = 9 // str: fixed-width digit template
)

const (
	maxTemplateLen = 64
	// templateMaxRatio bounds decoded bytes per encoded byte of a template
	// vector, so a tiny vector cannot make the decoder materialize much.
	templateMaxRatio = 32
)

// maxDepth bounds vector nesting (an int vector inside RLE inside ALP ...).
const maxDepth = 4

// Hint is an optional per-column logical type hint carried in the schema. The
// codec does not interpret it; batches stay self-describing.
type Hint uint8

const (
	HintNone Hint = iota
	HintBool
	HintInt
	HintFloat
	HintNumeric
	HintText
	HintJSON
	HintTimestamp
	HintDate
	HintBytes
)

// Compression selects whole-body compression for AppendBatch.
type Compression uint8

const (
	// CompressAuto compresses with LZ4 when the body reaches
	// Options.CompressThreshold and compression saves at least
	// Options.MinCompressSavingPct percent.
	CompressAuto Compression = iota
	// CompressNone never compresses.
	CompressNone
)

// Default limits. Zero option fields select these.
const (
	DefaultMaxRows           = 1 << 16
	DefaultMaxCols           = 1 << 12
	DefaultMaxBytes          = 64 << 20
	DefaultMaxCells          = 1 << 22
	DefaultCompressThreshold = 64 << 10
	DefaultMinCompressSaving = 10
	maxColsFormat            = 1<<16 - 1
)

// Options control AppendBatch.
type Options struct {
	MaxRows  int // rows per batch; 0 = DefaultMaxRows
	MaxCols  int // columns per batch; 0 = DefaultMaxCols (format max 65535)
	MaxBytes int // encoded batch bytes and uncompressed body bytes; 0 = DefaultMaxBytes

	Compression Compression
	// CompressThreshold is the minimum uncompressed body size that is tried
	// with LZ4; 0 = DefaultCompressThreshold, negative disables compression.
	CompressThreshold int
	// MinCompressSavingPct is the minimum saving (percent of the body) LZ4
	// must achieve to be kept; 0 = DefaultMinCompressSaving.
	MinCompressSavingPct int

	// forceBytesEnc forces a bytes encoding (tests/benchmarks only).
	forceBytesEnc uint8
}

// DecodeLimits bound what a batch may make the decoder materialize. Zero
// fields select the defaults.
type DecodeLimits struct {
	MaxRows      int // 0 = DefaultMaxRows
	MaxCols      int // 0 = DefaultMaxCols
	MaxCells     int // rows*cols; 0 = DefaultMaxCells
	MaxBodyBytes int // uncompressed body; 0 = DefaultMaxBytes
}

var (
	// ErrMalformed reports a batch or schema that violates the format.
	ErrMalformed = errors.New("colwire: malformed batch")
	// ErrLimit reports a batch beyond a configured row, column, cell, or
	// byte limit.
	ErrLimit = errors.New("colwire: batch exceeds limit")
	// ErrShape reports an AppendRow/Append call inconsistent with Reset.
	ErrShape = errors.New("colwire: row shape does not match the builder")
	// ErrVersion reports an unknown batch version or compression codec.
	ErrVersion = errors.New("colwire: unsupported batch version or codec")
	// ErrContent reports invalid UTF-8 or JSON found by Workspace.Validate.
	ErrContent = errors.New("colwire: invalid cell content")
)

func orDefault(v, d int) int {
	if v <= 0 {
		return d
	}
	return v
}
