package ext

import (
	"encoding/binary"
	"math"
)

// Kind identifies the canonical value domain of an extension function argument
// or serialized result payload.
type Kind uint8

const (
	KindNull Kind = iota
	KindBool
	KindInt64
	KindFloat64
	KindText
	KindBytes
	KindUUID
	KindVector32
	KindVector64
)

// String returns the canonical display name of k.
func (k Kind) String() string {
	switch k {
	case KindNull:
		return "null"
	case KindBool:
		return "bool"
	case KindInt64:
		return "int64"
	case KindFloat64:
		return "float64"
	case KindText:
		return "text"
	case KindBytes:
		return "bytes"
	case KindUUID:
		return "uuid"
	case KindVector32:
		return "vector32"
	case KindVector64:
		return "vector64"
	default:
		return "unknown"
	}
}

// Volatility mirrors PostgreSQL function volatility categories so planners
// know whether calls can be constant-folded or cached per statement.
type Volatility uint8

const (
	VolatilityImmutable Volatility = iota
	VolatilityStable
	VolatilityVolatile
)

// Arg is a flat, allocation-free tagged argument passed into ScalarFunc.EvalInto
// and TableFunc.Scan. Using a concrete value struct avoids interface boxing on
// hot execution paths.
type Arg struct {
	Kind  Kind
	Bool  bool
	Int64 int64
	Float float64
	Bytes []byte
	F32   []float32
	F64   []float64
}

// NullArg constructs a SQL NULL argument.
func NullArg() Arg { return Arg{Kind: KindNull} }

// BoolArg constructs a boolean argument.
func BoolArg(v bool) Arg { return Arg{Kind: KindBool, Bool: v} }

// Int64Arg constructs an int64 argument.
func Int64Arg(v int64) Arg { return Arg{Kind: KindInt64, Int64: v} }

// Float64Arg constructs a float64 argument.
func Float64Arg(v float64) Arg { return Arg{Kind: KindFloat64, Float: v} }

// TextArg constructs a UTF-8 text argument referencing b without copying.
func TextArg(b []byte) Arg { return Arg{Kind: KindText, Bytes: b} }

// BytesArg constructs a binary bytea argument referencing b without copying.
func BytesArg(b []byte) Arg { return Arg{Kind: KindBytes, Bytes: b} }

// UUIDArg constructs a UUID argument referencing b (36-byte canonical ASCII or
// 16-byte raw binary) without copying.
func UUIDArg(b []byte) Arg { return Arg{Kind: KindUUID, Bytes: b} }

// Vector32Arg constructs a dense float32 vector argument without copying.
func Vector32Arg(v []float32) Arg { return Arg{Kind: KindVector32, F32: v} }

// Vector64Arg constructs a dense float64 vector argument without copying.
func Vector64Arg(v []float64) Arg { return Arg{Kind: KindVector64, F64: v} }

// IsNull reports whether a represents SQL NULL.
func (a Arg) IsNull() bool { return a.Kind == KindNull }

// AppendBool appends a canonical 1-byte KindBool payload to dst.
func AppendBool(dst []byte, v bool) []byte {
	if v {
		return append(dst, 1)
	}
	return append(dst, 0)
}

// DecodeBool decodes a canonical KindBool payload produced by AppendBool.
func DecodeBool(b []byte) bool {
	return len(b) > 0 && b[0] != 0
}

// AppendInt64 appends a canonical 8-byte little-endian KindInt64 payload to dst.
func AppendInt64(dst []byte, v int64) []byte {
	return binary.LittleEndian.AppendUint64(dst, uint64(v))
}

// DecodeInt64 decodes a canonical KindInt64 payload produced by AppendInt64.
func DecodeInt64(b []byte) int64 {
	if len(b) < 8 {
		return 0
	}
	return int64(binary.LittleEndian.Uint64(b))
}

// AppendFloat64 appends a canonical 8-byte little-endian IEEE-754 KindFloat64 payload to dst.
func AppendFloat64(dst []byte, v float64) []byte {
	return binary.LittleEndian.AppendUint64(dst, math.Float64bits(v))
}

// DecodeFloat64 decodes a canonical KindFloat64 payload produced by AppendFloat64.
func DecodeFloat64(b []byte) float64 {
	if len(b) < 8 {
		return 0
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(b))
}

// ScalarFunc evaluates one scalar extension invocation, appending its canonical
// result payload directly into dst so callers reuse scratch arenas with
// 0 B/op, 0 allocs/op.
//
// Canonical encodings appended to dst:
//   - KindNull (isNull == true): dst returned unchanged
//   - KindBool: 1 byte (0 or 1) via AppendBool
//   - KindInt64: 8 bytes little-endian via AppendInt64
//   - KindFloat64: 8 bytes little-endian IEEE-754 via AppendFloat64
//   - KindText / KindBytes: raw bytes
//   - KindUUID: 36-byte canonical lowercase hyphenated ASCII UUID
//   - KindVector32 / KindVector64: packed little-endian float32/float64 words
type ScalarFunc interface {
	EvalInto(dst []byte, args []Arg) ([]byte, Kind, bool, error)
}

// ScalarFuncFunc adapts an ordinary Go function to ScalarFunc.
type ScalarFuncFunc func(dst []byte, args []Arg) ([]byte, Kind, bool, error)

// EvalInto invokes f directly.
func (f ScalarFuncFunc) EvalInto(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	return f(dst, args)
}

// ScalarFuncDef declares a compile-time scalar function exported by an Extension.
type ScalarFuncDef struct {
	Name       string
	MinArgs    int
	MaxArgs    int // negative means variadic
	ReturnKind Kind
	Strict     bool // when true, any NULL argument yields NULL without calling Func
	Volatility Volatility
	Func       ScalarFunc
}

// BatchColumn carries a typed columnar input vector for vectorized BatchFunc
// execution without per-row boxing or allocations.
type BatchColumn struct {
	Kind    Kind
	Int64   []int64
	Float64 []float64
	Bool    []bool
	// Bytes + Offsets encode variable-length text/bytea/uuid rows:
	// row i occupies Bytes[Offsets[i]:Offsets[i+1]]. Offsets has len >= rows+1.
	Bytes   []byte
	Offsets []int32
	// Float32 and Float64 (when Kind == KindVector32/KindVector64) hold densely
	// packed row vectors of fixed width Dims (len >= rows*Dims). If Broadcast is
	// true, a single vector of length Dims is reused across all rows.
	Float32   []float32
	Dims      int
	Broadcast bool
	// Nulls, if non-nil, marks null rows (len >= rows).
	Nulls []bool
}

// IsNull reports whether row i is NULL in c.
func (c *BatchColumn) IsNull(i int) bool {
	return len(c.Nulls) > i && c.Nulls[i]
}

// BytesAt returns the byte slice for row i without allocating.
func (c *BatchColumn) BytesAt(i int) []byte {
	if c.Broadcast {
		if len(c.Offsets) >= 2 {
			return c.Bytes[c.Offsets[0]:c.Offsets[1]]
		}
		return c.Bytes
	}
	return c.Bytes[c.Offsets[i]:c.Offsets[i+1]]
}

// BatchOutput is a caller-owned reusable columnar result buffer for BatchFunc.
// Reusing BatchOutput across batches achieves 0 B/op, 0 allocs/op.
type BatchOutput struct {
	Kind    Kind
	Int64   []int64
	Float64 []float64
	Bool    []bool
	Bytes   []byte
	Offsets []int32
	Nulls   []bool
}

// ResetFloat64 prepares out for n float64 output rows, reusing backing capacity.
func (o *BatchOutput) ResetFloat64(n int) []float64 {
	o.Kind = KindFloat64
	if cap(o.Float64) < n {
		o.Float64 = make([]float64, n)
	} else {
		o.Float64 = o.Float64[:n]
	}
	o.resetNulls(n)
	return o.Float64
}

// ResetInt64 prepares out for n int64 output rows, reusing backing capacity.
func (o *BatchOutput) ResetInt64(n int) []int64 {
	o.Kind = KindInt64
	if cap(o.Int64) < n {
		o.Int64 = make([]int64, n)
	} else {
		o.Int64 = o.Int64[:n]
	}
	o.resetNulls(n)
	return o.Int64
}

// ResetBool prepares out for n bool output rows, reusing backing capacity.
func (o *BatchOutput) ResetBool(n int) []bool {
	o.Kind = KindBool
	if cap(o.Bool) < n {
		o.Bool = make([]bool, n)
	} else {
		o.Bool = o.Bool[:n]
	}
	o.resetNulls(n)
	return o.Bool
}

// ResetBytes prepares out for n variable-length byte/text/uuid rows, reusing
// backing capacity.
func (o *BatchOutput) ResetBytes(kind Kind, n int, estimatedBytes int) {
	o.Kind = kind
	if cap(o.Bytes) < estimatedBytes {
		o.Bytes = make([]byte, 0, estimatedBytes)
	} else {
		o.Bytes = o.Bytes[:0]
	}
	needOffsets := n + 1
	if cap(o.Offsets) < needOffsets {
		o.Offsets = make([]int32, needOffsets)
	} else {
		o.Offsets = o.Offsets[:needOffsets]
	}
	o.Offsets[0] = 0
	o.resetNulls(n)
}

func (o *BatchOutput) resetNulls(n int) {
	if cap(o.Nulls) < n {
		o.Nulls = make([]bool, n)
	} else {
		o.Nulls = o.Nulls[:n]
		clear(o.Nulls)
	}
}

// BatchFunc evaluates a vectorized columnar batch directly into out.
type BatchFunc interface {
	EvalBatch(rows int, inputs []BatchColumn, out *BatchOutput) error
}

// BatchFuncFunc adapts a function to BatchFunc.
type BatchFuncFunc func(rows int, inputs []BatchColumn, out *BatchOutput) error

// EvalBatch invokes f directly.
func (f BatchFuncFunc) EvalBatch(rows int, inputs []BatchColumn, out *BatchOutput) error {
	return f(rows, inputs, out)
}

// BatchFuncDef declares a vectorized columnar function exported by an Extension.
type BatchFuncDef struct {
	Name       string
	MinArgs    int
	MaxArgs    int
	ReturnKind Kind
	Func       BatchFunc
}

// TableColumn describes one column of a table-valued extension function.
type TableColumn struct {
	Name string
	Kind Kind
}

// TableFunc streams rows for a table-valued extension function or virtual view.
// Implementations may reuse the row slice passed to yield across iterations;
// consumers must copy any retained values.
type TableFunc interface {
	Columns() []TableColumn
	Scan(args []Arg, yield func(row []Arg) bool) error
}

// TableFuncDef declares a table-valued function exported by an Extension.
type TableFuncDef struct {
	Name    string
	Columns []TableColumn
	Func    TableFunc
}

// Extension describes a compile-time zero-overhead VibeDB extension.
// Extensions register once (typically in init()) and incur zero runtime cost
// until enabled in a Manager via CREATE EXTENSION.
type Extension struct {
	Name        string
	Version     string
	Comment     string
	Schema      string // default schema; defaults to "public" when empty
	Relocatable bool
	Requires    []string
	ScalarFuncs []ScalarFuncDef
	BatchFuncs  []BatchFuncDef
	TableFuncs  []TableFuncDef
	OnEnable    func(m *Manager, schema string) error
	OnDisable   func(m *Manager) error

	// BindScalar and BindTable are optional hooks allowing stateful extensions
	// (such as pg_stat_statements) to bind manager-scoped function instances at
	// snapshot build time with zero per-call overhead.
	BindScalar func(m *Manager, def ScalarFuncDef) ScalarFuncDef
	BindTable  func(m *Manager, def TableFuncDef) TableFuncDef
}

// CreateOptions configures Manager.CreateExtension.
type CreateOptions struct {
	IfNotExists bool
	Schema      string
	Version     string
	Cascade     bool
}

// AvailableExtension describes an extension registered in the compile-time
// registry, along with its installation state in a specific Manager.
type AvailableExtension struct {
	Name             string
	DefaultVersion   string
	InstalledVersion string
	Installed        bool
	Comment          string
	Requires         []string
}

// InstalledExtension describes one currently enabled extension in a Manager.
type InstalledExtension struct {
	OID         int64
	Name        string
	Version     string
	Schema      string
	Relocatable bool
	Comment     string
	Requires    []string
}
