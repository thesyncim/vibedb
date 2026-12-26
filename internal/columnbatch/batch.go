// Package columnbatch provides a GC-invisible vectorized columnar batch
// representation, SIMD-accelerated selection-vector filter/aggregate/hash
// kernels, and the typed columnar binary stripe codec.
//
// Strict GC invisibility: every column stores values in flat scalar slices
// ([]uint64, []int64, []float64, []uint8, []byte) with zero Go pointers per
// row or cell. Variable-length byte/string/JSON cells are packed into a single
// flat Arena []byte addressed by uint64 Refs ((off << 24) | len).
package columnbatch

import (
	"bytes"
	"fmt"
	"math"
	"math/bits"
	"sync"
)

const (
	// MaxBatchRows is the maximum number of rows a Batch can hold.
	// Sized so row indices fit in uint16 selection vectors and hot columns
	// stay L1/L2 cache-resident.
	MaxBatchRows = 4096

	// MaxWideStripeRows is the maximum number of rows a wide columnar stripe
	// (EncodeWideStripe / ValidateWideStripe / DecodeWideStripeChunkInto) can hold.
	MaxWideStripeRows = 65536

	// MaxBatchCols is the maximum number of columns accepted by the codec.
	MaxBatchCols = 4096

	// NullWordsPerBatch is the number of uint64 words needed for MaxBatchRows bits.
	NullWordsPerBatch = MaxBatchRows / 64

	// MaxCellLen is the maximum length in bytes of a single variable-length cell
	// encoded in a packed Ref ((off << 24) | len).
	MaxCellLen = (1 << 24) - 1

	refLenMask = uint64(MaxCellLen)
	refOffBits = 24
)

// ColType identifies the physical storage type of a Column.
type ColType uint8

const (
	TypeInt64 ColType = iota + 1
	TypeFloat64
	TypeBool
	TypeBytes   // UTF-8 strings and raw JSON/JSONB values
	TypeDecimal // Fixed-scale int64 (unscaled value in I64, decimal scale in Scale)
	TypeDynamic // Heterogeneous per-row values: Kinds []uint8 + Words []uint64 + Arena []byte
)

// String returns a human-readable name for the column type.
func (t ColType) String() string {
	switch t {
	case TypeInt64:
		return "int64"
	case TypeFloat64:
		return "float64"
	case TypeBool:
		return "bool"
	case TypeBytes:
		return "bytes"
	case TypeDecimal:
		return "decimal"
	case TypeDynamic:
		return "dynamic"
	default:
		return fmt.Sprintf("ColType(%d)", uint8(t))
	}
}

// Valid reports whether t is a known column type.
func (t ColType) Valid() bool {
	return t >= TypeInt64 && t <= TypeDynamic
}

// DynamicKind identifies the per-row value kind in a TypeDynamic column.
type DynamicKind uint8

const (
	DynNull DynamicKind = iota
	DynBool
	DynInt64
	DynFloat64
	DynBytes
	DynJSON
)

// Valid reports whether k is a known dynamic value kind.
func (k DynamicKind) Valid() bool {
	return k <= DynJSON
}

// ColSpec describes a column's schema for Batch initialization.
type ColSpec struct {
	Name  string
	Type  ColType
	Scale int8 // Used for TypeDecimal; ignored otherwise.
}

// PackRef packs a byte offset and length into a single uint64 reference
// ((off << 24) | len) into Column.Arena.
func PackRef(off, length int) uint64 {
	return (uint64(off) << refOffBits) | (uint64(length) & refLenMask)
}

// UnpackRef unpacks a packed arena reference into (off, length).
func UnpackRef(ref uint64) (off, length int) {
	return int(ref >> refOffBits), int(ref & refLenMask)
}

// Column is a GC-invisible columnar vector. Every data buffer is a scalar slice
// containing zero Go pointers, so the garbage collector never scans row data.
//
// Null bitset convention: bit (row & 63) of Nulls[row >> 6] is 1 when row is
// NULL and 0 when row is valid (non-null).
type Column struct {
	Name  string
	Type  ColType
	Scale int8
	Rows  int

	// Nulls is a 64-row-per-word bitset (1 = NULL, 0 = valid).
	// Length is always NullWords(Rows).
	Nulls []uint64

	// Typed flat scalar payloads (zero Go pointers per cell):
	I64       []int64   // TypeInt64, TypeDecimal
	F64       []float64 // TypeFloat64
	Bools     []uint64  // TypeBool (64-row bitset, 1 = true, 0 = false)
	Refs      []uint64  // TypeBytes: packed (off << 24) | len into Arena
	Arena     []byte    // TypeBytes, TypeDynamic: single flat byte arena
	DictRefs  []uint64  // TypeBytes (EncDict/EncConst): unique dictionary entry refs into Arena
	DictCodes []uint32  // TypeBytes (EncDict/EncConst): per-row dictionary code in [0, len(DictRefs))
	Kinds     []uint8   // TypeDynamic: DynamicKind per row
	Words     []uint64  // TypeDynamic: inline value or packed Ref per row

	// hasNulls is true if any bit in Nulls is set. Maintained on write and
	// recomputable via RefreshNullState.
	hasNulls bool
}

// HasDict reports whether c carries a valid per-batch byte dictionary aligned
// with c.Rows (populated when decoding EncDict or EncConst TypeBytes stripes).
func (c *Column) HasDict() bool {
	return c.Type == TypeBytes && len(c.DictRefs) > 0 && len(c.DictCodes) == c.Rows
}

// DictBytes returns the byte slice for dictionary entry code without allocation.
func (c *Column) DictBytes(code uint32) []byte {
	off, length := UnpackRef(c.DictRefs[code])
	return c.Arena[off : off+length]
}

// NullWords returns the number of uint64 bitset words required for n rows.
func NullWords(n int) int {
	if n <= 0 {
		return 0
	}
	return (n + 63) >> 6
}

// Reset clears the column's row count while retaining all backing slice
// capacities for zero-allocation reuse.
func (c *Column) Reset() {
	c.Rows = 0
	c.hasNulls = false
	c.Nulls = c.Nulls[:0]
	c.I64 = c.I64[:0]
	c.F64 = c.F64[:0]
	c.Bools = c.Bools[:0]
	c.Refs = c.Refs[:0]
	c.Arena = c.Arena[:0]
	c.DictRefs = c.DictRefs[:0]
	c.DictCodes = c.DictCodes[:0]
	c.Kinds = c.Kinds[:0]
	c.Words = c.Words[:0]
}

// Init configures the column metadata and resets its row data while preserving
// backing capacities.
func (c *Column) Init(spec ColSpec) {
	c.Name = spec.Name
	c.Type = spec.Type
	c.Scale = spec.Scale
	c.Reset()
}

// HasNulls reports whether the column contains at least one NULL value.
func (c *Column) HasNulls() bool {
	return c.hasNulls
}

// RefreshNullState recomputes the cached hasNulls flag from the Nulls bitset.
func (c *Column) RefreshNullState() {
	c.hasNulls = false
	for _, w := range c.Nulls {
		if w != 0 {
			c.hasNulls = true
			return
		}
	}
}

// IsNull reports whether row is NULL.
func (c *Column) IsNull(row int) bool {
	if !c.hasNulls {
		return false
	}
	return (c.Nulls[row>>6]>>(uint(row)&63))&1 != 0
}

// SetNull marks row as NULL.
func (c *Column) SetNull(row int) {
	c.Nulls[row>>6] |= uint64(1) << (uint(row) & 63)
	c.hasNulls = true
}

// ClearNull marks row as non-null. Note: does not eagerly clear hasNulls;
// call RefreshNullState if exact tracking after clearing is needed.
func (c *Column) ClearNull(row int) {
	c.Nulls[row>>6] &^= uint64(1) << (uint(row) & 63)
}

// NullCount returns the exact number of NULL rows in the column.
func (c *Column) NullCount() int {
	if !c.hasNulls || c.Rows == 0 {
		return 0
	}
	nw := NullWords(c.Rows)
	if nw > len(c.Nulls) {
		nw = len(c.Nulls)
	}
	total := 0
	for w := 0; w < nw; w++ {
		word := c.Nulls[w]
		if w == nw-1 && (c.Rows&63) != 0 {
			word &= (uint64(1) << uint(c.Rows&63)) - 1
		}
		total += bits.OnesCount64(word)
	}
	return total
}

func (c *Column) growNullBit(row int) {
	w := row >> 6
	if w >= len(c.Nulls) {
		c.Nulls = append(c.Nulls, 0)
	}
}

func (c *Column) growBoolBit(row int) {
	w := row >> 6
	if w >= len(c.Bools) {
		c.Bools = append(c.Bools, 0)
	}
}

// AppendNull appends a NULL entry to the column regardless of its ColType.
func (c *Column) AppendNull() {
	row := c.Rows
	if row >= MaxBatchRows {
		panic("columnbatch: batch row limit exceeded")
	}
	c.growNullBit(row)
	c.Nulls[row>>6] |= uint64(1) << (uint(row) & 63)
	c.hasNulls = true
	switch c.Type {
	case TypeInt64, TypeDecimal:
		c.I64 = append(c.I64, 0)
	case TypeFloat64:
		c.F64 = append(c.F64, 0)
	case TypeBool:
		c.growBoolBit(row)
		c.Bools[row>>6] &^= uint64(1) << (uint(row) & 63)
	case TypeBytes:
		c.Refs = append(c.Refs, 0)
	case TypeDynamic:
		c.Kinds = append(c.Kinds, uint8(DynNull))
		c.Words = append(c.Words, 0)
	}
	c.Rows++
}

// AppendInt64 appends a non-null int64 value (for TypeInt64 or TypeDecimal).
func (c *Column) AppendInt64(v int64) {
	row := c.Rows
	if row >= MaxBatchRows {
		panic("columnbatch: batch row limit exceeded")
	}
	c.growNullBit(row)
	c.I64 = append(c.I64, v)
	c.Rows++
}

// AppendDecimal appends a non-null unscaled fixed-scale decimal value.
func (c *Column) AppendDecimal(unscaled int64) {
	c.AppendInt64(unscaled)
}

// AppendFloat64 appends a non-null float64 value.
func (c *Column) AppendFloat64(v float64) {
	row := c.Rows
	if row >= MaxBatchRows {
		panic("columnbatch: batch row limit exceeded")
	}
	c.growNullBit(row)
	c.F64 = append(c.F64, v)
	c.Rows++
}

// AppendBool appends a non-null bool value.
func (c *Column) AppendBool(v bool) {
	row := c.Rows
	if row >= MaxBatchRows {
		panic("columnbatch: batch row limit exceeded")
	}
	c.growNullBit(row)
	c.growBoolBit(row)
	bit := uint64(1) << (uint(row) & 63)
	if v {
		c.Bools[row>>6] |= bit
	} else {
		c.Bools[row>>6] &^= bit
	}
	c.Rows++
}

// AppendBytes appends a non-null byte slice (UTF-8 string or raw JSON/JSONB)
// into the flat Arena with zero per-cell pointers.
func (c *Column) AppendBytes(v []byte) {
	row := c.Rows
	if row >= MaxBatchRows {
		panic("columnbatch: batch row limit exceeded")
	}
	if len(v) > MaxCellLen {
		panic("columnbatch: cell exceeds MaxCellLen")
	}
	c.growNullBit(row)
	off := len(c.Arena)
	c.Arena = append(c.Arena, v...)
	c.Refs = append(c.Refs, PackRef(off, len(v)))
	c.Rows++
}

// AppendBytesForEncoding lets adjacent equal cells share storage in an
// immutable encoder input. The first occurrence is always copied.
func (c *Column) AppendBytesForEncoding(v []byte) {
	row := c.Rows
	if row > 0 && len(v) >= 16 && bytes.Equal(c.Bytes(row-1), v) {
		ref := c.Refs[row-1]
		c.AppendBytes(nil)
		c.Refs[row] = ref
		return
	}
	c.AppendBytes(v)
}

// AppendString appends a non-null string into the flat Arena with zero allocations.
func (c *Column) AppendString(s string) {
	row := c.Rows
	if row >= MaxBatchRows {
		panic("columnbatch: batch row limit exceeded")
	}
	if len(s) > MaxCellLen {
		panic("columnbatch: cell exceeds MaxCellLen")
	}
	c.growNullBit(row)
	off := len(c.Arena)
	c.Arena = append(c.Arena, s...)
	c.Refs = append(c.Refs, PackRef(off, len(s)))
	c.Rows++
}

// AppendDynamicNull appends a NULL value to a TypeDynamic column.
func (c *Column) AppendDynamicNull() {
	c.AppendNull()
}

// AppendDynamicBool appends a boolean value to a TypeDynamic column.
func (c *Column) AppendDynamicBool(v bool) {
	row := c.Rows
	if row >= MaxBatchRows {
		panic("columnbatch: batch row limit exceeded")
	}
	c.growNullBit(row)
	c.Kinds = append(c.Kinds, uint8(DynBool))
	var w uint64
	if v {
		w = 1
	}
	c.Words = append(c.Words, w)
	c.Rows++
}

// AppendDynamicInt64 appends an int64 value to a TypeDynamic column.
func (c *Column) AppendDynamicInt64(v int64) {
	row := c.Rows
	if row >= MaxBatchRows {
		panic("columnbatch: batch row limit exceeded")
	}
	c.growNullBit(row)
	c.Kinds = append(c.Kinds, uint8(DynInt64))
	c.Words = append(c.Words, uint64(v))
	c.Rows++
}

// AppendDynamicFloat64 appends a float64 value to a TypeDynamic column.
func (c *Column) AppendDynamicFloat64(v float64) {
	row := c.Rows
	if row >= MaxBatchRows {
		panic("columnbatch: batch row limit exceeded")
	}
	c.growNullBit(row)
	c.Kinds = append(c.Kinds, uint8(DynFloat64))
	c.Words = append(c.Words, math.Float64bits(v))
	c.Rows++
}

// AppendDynamicBytes appends a byte slice value to a TypeDynamic column.
func (c *Column) AppendDynamicBytes(v []byte) {
	c.appendDynamicArena(DynBytes, v)
}

// AppendDynamicJSON appends raw JSON/JSONB bytes to a TypeDynamic column.
func (c *Column) AppendDynamicJSON(v []byte) {
	c.appendDynamicArena(DynJSON, v)
}

func (c *Column) appendDynamicArena(kind DynamicKind, v []byte) {
	row := c.Rows
	if row >= MaxBatchRows {
		panic("columnbatch: batch row limit exceeded")
	}
	if len(v) > MaxCellLen {
		panic("columnbatch: cell exceeds MaxCellLen")
	}
	c.growNullBit(row)
	off := len(c.Arena)
	c.Arena = append(c.Arena, v...)
	c.Kinds = append(c.Kinds, uint8(kind))
	c.Words = append(c.Words, PackRef(off, len(v)))
	c.Rows++
}

// Int64 returns the int64 value at row (undefined if row is NULL).
func (c *Column) Int64(row int) int64 {
	return c.I64[row]
}

// Float64 returns the float64 value at row (undefined if row is NULL).
func (c *Column) Float64(row int) float64 {
	return c.F64[row]
}

// Bool returns the bool value at row (undefined if row is NULL).
func (c *Column) Bool(row int) bool {
	return (c.Bools[row>>6]>>(uint(row)&63))&1 != 0
}

// Bytes returns a zero-copy subslice of Arena for row (nil if NULL).
func (c *Column) Bytes(row int) []byte {
	if c.IsNull(row) {
		return nil
	}
	off, length := UnpackRef(c.Refs[row])
	return c.Arena[off : off+length]
}

// DynamicKindAt returns the DynamicKind of row in a TypeDynamic column.
func (c *Column) DynamicKindAt(row int) DynamicKind {
	if c.IsNull(row) {
		return DynNull
	}
	return DynamicKind(c.Kinds[row])
}

// DynamicBool returns the bool value at row in a TypeDynamic column.
func (c *Column) DynamicBool(row int) bool {
	return c.Words[row] != 0
}

// DynamicInt64 returns the int64 value at row in a TypeDynamic column.
func (c *Column) DynamicInt64(row int) int64 {
	return int64(c.Words[row])
}

// DynamicFloat64 returns the float64 value at row in a TypeDynamic column.
func (c *Column) DynamicFloat64(row int) float64 {
	return math.Float64frombits(c.Words[row])
}

// DynamicBytes returns a zero-copy subslice of Arena for a DynBytes or DynJSON cell.
func (c *Column) DynamicBytes(row int) []byte {
	if c.IsNull(row) {
		return nil
	}
	off, length := UnpackRef(c.Words[row])
	return c.Arena[off : off+length]
}

// ViewInt64 configures c as a zero-copy TypeInt64 view over vals and an
// optional null bitset (required when hasNulls is true, with length >=
// NullWords(len(vals))). len(vals) must be <= MaxBatchRows.
func (c *Column) ViewInt64(vals []int64, nulls []uint64, hasNulls bool) {
	if len(vals) > MaxBatchRows {
		panic("columnbatch: view row limit exceeded")
	}
	c.Type = TypeInt64
	c.Scale = 0
	c.Rows = len(vals)
	c.I64 = vals
	c.Nulls = nulls
	c.hasNulls = hasNulls
}

// ViewFloat64 configures c as a zero-copy TypeFloat64 view over vals and an
// optional null bitset (required when hasNulls is true, with length >=
// NullWords(len(vals))). len(vals) must be <= MaxBatchRows.
func (c *Column) ViewFloat64(vals []float64, nulls []uint64, hasNulls bool) {
	if len(vals) > MaxBatchRows {
		panic("columnbatch: view row limit exceeded")
	}
	c.Type = TypeFloat64
	c.Scale = 0
	c.Rows = len(vals)
	c.F64 = vals
	c.Nulls = nulls
	c.hasNulls = hasNulls
}

// resizeNulls resizes Nulls to NullWords(rows) without allocating if capacity suffices.
func (c *Column) resizeNulls(rows int) {
	nw := NullWords(rows)
	if cap(c.Nulls) >= nw {
		c.Nulls = c.Nulls[:nw]
		clear(c.Nulls)
	} else {
		c.Nulls = make([]uint64, nw)
	}
}

func (c *Column) resizeI64(rows int) {
	if cap(c.I64) >= rows {
		c.I64 = c.I64[:rows]
	} else {
		c.I64 = make([]int64, rows)
	}
}

func (c *Column) resizeF64(rows int) {
	if cap(c.F64) >= rows {
		c.F64 = c.F64[:rows]
	} else {
		c.F64 = make([]float64, rows)
	}
}

func (c *Column) resizeBools(rows int) {
	nw := NullWords(rows)
	if cap(c.Bools) >= nw {
		c.Bools = c.Bools[:nw]
		clear(c.Bools)
	} else {
		c.Bools = make([]uint64, nw)
	}
}

func (c *Column) resizeRefs(rows int) {
	if cap(c.Refs) >= rows {
		c.Refs = c.Refs[:rows]
	} else {
		c.Refs = make([]uint64, rows)
	}
}

func (c *Column) resizeDictRefs(n int) {
	if cap(c.DictRefs) >= n {
		c.DictRefs = c.DictRefs[:n]
	} else {
		c.DictRefs = make([]uint64, n)
	}
}

func (c *Column) resizeDictCodes(rows int) {
	if cap(c.DictCodes) >= rows {
		c.DictCodes = c.DictCodes[:rows]
	} else {
		c.DictCodes = make([]uint32, rows)
	}
}

func (c *Column) resizeArena(n int) {
	if cap(c.Arena) >= n {
		c.Arena = c.Arena[:n]
	} else {
		c.Arena = make([]byte, n)
	}
}

func (c *Column) resizeDynamic(rows int) {
	if cap(c.Kinds) >= rows {
		c.Kinds = c.Kinds[:rows]
	} else {
		c.Kinds = make([]uint8, rows)
	}
	if cap(c.Words) >= rows {
		c.Words = c.Words[:rows]
	} else {
		c.Words = make([]uint64, rows)
	}
}

// Batch is a columnar batch of up to MaxBatchRows rows across multiple Columns.
type Batch struct {
	Cols []Column
	Rows int

	// Sel is an optional selection vector of active row indices in [0, Rows).
	// When HasSel is false, all rows [0, Rows) are active.
	Sel    []uint16
	HasSel bool

	// Reusable codec scratch buffers to achieve 0 B/op, 0 allocs/op on warm decode.
	scratch     []byte
	dictIndices []uint32
	auxBytes    []byte
	auxI64      []int64
	auxU32      []uint32
	auxRefs     []uint64
}

func (b *Batch) resizeDictIndices(rows int) []uint32 {
	if cap(b.dictIndices) >= rows {
		b.dictIndices = b.dictIndices[:rows]
	} else {
		b.dictIndices = make([]uint32, rows)
	}
	return b.dictIndices
}

// Full scans and point reads need no selection storage. SetSel borrows
// the caller's vector, which must not escape to the next pool user.
var batchPool = sync.Pool{New: func() any { return new(Batch) }}

// GetBatch acquires a reset Batch from the package pool.
func GetBatch() *Batch {
	b := batchPool.Get().(*Batch)
	b.Reset()
	return b
}

// PutBatch returns a Batch to the package pool after resetting its row state.
func PutBatch(b *Batch) {
	if b == nil {
		return
	}
	b.Reset()
	batchPool.Put(b)
}

// Reset detaches the selection and clears rows while preserving column
// capacities for zero-allocation steady-state reuse.
func (b *Batch) Reset() {
	b.Rows = 0
	b.ClearSel()
	for i := range b.Cols {
		b.Cols[i].Reset()
	}
}

// ResetWorkspace detaches borrowed column names and selections, including
// columns hidden by a narrower schema. Bound the total retained payload of
// an exclusively owned codec batch independently of its compressed size.
// Only a dedicated decoder may retain its own copied schema names.
func (b *Batch) ResetWorkspace(maxBytes int, decoded bool) {
	if cap(b.Cols) > 64 {
		*b = Batch{}
		return
	}
	remaining := maxBytes - cap(b.scratch) - 4*cap(b.dictIndices) - cap(b.auxBytes) - 8*cap(b.auxI64) - 4*cap(b.auxU32) - 8*cap(b.auxRefs)
	if remaining < 0 {
		*b = Batch{}
		return
	}
	b.Cols = b.Cols[:cap(b.Cols)]
	for i := range b.Cols {
		c := &b.Cols[i]
		if decoded {
			remaining -= len(c.Name)
		} else {
			c.Name = ""
		}
		remaining -= cap(c.Arena) + cap(c.Kinds) + 4*cap(c.DictCodes) + 8*(cap(c.Nulls)+cap(c.I64)+cap(c.F64)+cap(c.Bools)+cap(c.Refs)+cap(c.DictRefs)+cap(c.Words))
		if remaining < 0 {
			*b = Batch{}
			return
		}
	}
	b.Reset()
	b.Cols = b.Cols[:0]
}

// ResetSchema configures the batch to match specs, reusing existing Column
// backing buffers when available.
func (b *Batch) ResetSchema(specs ...ColSpec) {
	b.Rows = 0
	b.ClearSel()
	n := len(specs)
	if cap(b.Cols) >= n {
		b.Cols = b.Cols[:n]
	} else {
		old := b.Cols
		b.Cols = make([]Column, n)
		copy(b.Cols, old)
	}
	for i, spec := range specs {
		b.Cols[i].Init(spec)
	}
}

// ActiveSel returns b.Sel if b.HasSel is true, or nil otherwise.
func (b *Batch) ActiveSel() []uint16 {
	if !b.HasSel {
		return nil
	}
	return b.Sel
}

// SetSel borrows the active selection vector until the batch is reset or cleared.
func (b *Batch) SetSel(sel []uint16) {
	b.Sel = sel
	b.HasSel = true
}

// ClearSel clears the selection vector so all [0, Rows) rows are active.
func (b *Batch) ClearSel() {
	b.Sel = nil
	b.HasSel = false
}

// NumActiveRows returns the number of active rows in the batch.
func (b *Batch) NumActiveRows() int {
	if b.HasSel {
		return len(b.Sel)
	}
	return b.Rows
}

// ResetSchemaFrom configures b to match src's column names, types, and scales
// while retaining all existing Column backing capacities for zero-alloc reuse.
func (b *Batch) ResetSchemaFrom(src *Batch) {
	b.Rows = 0
	b.ClearSel()
	n := len(src.Cols)
	if cap(b.Cols) >= n {
		b.Cols = b.Cols[:n]
	} else {
		old := b.Cols
		b.Cols = make([]Column, n)
		copy(b.Cols, old)
	}
	for i := range n {
		sc := &src.Cols[i]
		dc := &b.Cols[i]
		dc.Name = sc.Name
		dc.Type = sc.Type
		dc.Scale = sc.Scale
		dc.Reset()
	}
}

// AppendFrom appends row from src into c. c and src must share the same ColType.
func (c *Column) AppendFrom(src *Column, row int) error {
	if src == nil || row < 0 || row >= src.Rows || c.Type != src.Type {
		return ErrInvalidColumn
	}
	if c.Rows >= MaxBatchRows {
		return ErrBoundsExceeded
	}
	if src.IsNull(row) {
		c.AppendNull()
		return nil
	}
	switch c.Type {
	case TypeInt64, TypeDecimal:
		c.AppendInt64(src.I64[row])
	case TypeFloat64:
		c.AppendFloat64(src.F64[row])
	case TypeBool:
		c.AppendBool(src.Bool(row))
	case TypeBytes:
		c.AppendBytes(src.Bytes(row))
	case TypeDynamic:
		switch src.DynamicKindAt(row) {
		case DynNull:
			c.AppendNull()
		case DynBool:
			c.AppendDynamicBool(src.DynamicBool(row))
		case DynInt64:
			c.AppendDynamicInt64(src.DynamicInt64(row))
		case DynFloat64:
			c.AppendDynamicFloat64(src.DynamicFloat64(row))
		case DynBytes:
			c.AppendDynamicBytes(src.DynamicBytes(row))
		case DynJSON:
			c.AppendDynamicJSON(src.DynamicBytes(row))
		default:
			return ErrInvalidColumn
		}
	default:
		return ErrInvalidColumn
	}
	return nil
}

// AppendRowFrom appends row from src into b. b must already be initialized with
// the same column count and types as src. Validation is performed upfront so an
// error never leaves b partially mutated.
func (b *Batch) AppendRowFrom(src *Batch, row int) error {
	return b.appendRowFrom(src, row, false)
}

// AppendRowForEncoding copies a typed row into encoder scratch. Equal byte
// cells may share an arena range within the destination.
func (b *Batch) AppendRowForEncoding(src *Batch, row int) error {
	return b.appendRowFrom(src, row, true)
}

func (b *Batch) appendRowFrom(src *Batch, row int, encoding bool) error {
	if b == nil || src == nil || row < 0 || row >= src.Rows || len(b.Cols) != len(src.Cols) {
		return ErrInvalidBatch
	}
	if b.Rows >= MaxBatchRows {
		return ErrBoundsExceeded
	}
	for i := range b.Cols {
		if b.Cols[i].Type != src.Cols[i].Type || row >= src.Cols[i].Rows {
			return ErrInvalidColumn
		}
		if b.Cols[i].Rows >= MaxBatchRows {
			return ErrBoundsExceeded
		}
		if src.Cols[i].Type == TypeDynamic && !src.Cols[i].IsNull(row) {
			if !src.Cols[i].DynamicKindAt(row).Valid() {
				return ErrInvalidColumn
			}
		}
	}
	for i := range b.Cols {
		if encoding && src.Cols[i].Type == TypeBytes && !src.Cols[i].IsNull(row) {
			b.Cols[i].AppendBytesForEncoding(src.Cols[i].Bytes(row))
			continue
		}
		if err := b.Cols[i].AppendFrom(&src.Cols[i], row); err != nil {
			return err
		}
	}
	b.Rows++
	return nil
}

// ExtractRowInto resets dst to b's schema and copies a single row into dst.
func (b *Batch) ExtractRowInto(dst *Batch, row int) error {
	if b == nil || dst == nil || row < 0 || row >= b.Rows {
		return ErrInvalidBatch
	}
	dst.ResetSchemaFrom(b)
	return dst.AppendRowFrom(b, row)
}

// SliceRowsInto resets dst to b's schema and copies rows [start, end) into dst.
func (b *Batch) SliceRowsInto(dst *Batch, start, end int) error {
	if b == nil || dst == nil || b == dst || start < 0 || end < start || end > b.Rows {
		return ErrInvalidBatch
	}
	n := end - start
	if n > MaxBatchRows {
		return ErrBoundsExceeded
	}
	dst.ResetSchemaFrom(b)
	if n == 0 {
		return nil
	}
	if n == 1 {
		return dst.AppendRowFrom(b, start)
	}
	for i := range b.Cols {
		if err := dst.Cols[i].copyRange(&b.Cols[i], start, end); err != nil {
			dst.Reset()
			return err
		}
	}
	dst.Rows = n
	return nil
}

// Fixed-width vectors can move as a contiguous range. Use AppendFrom for
// nullable columns to canonicalize null payloads, and for variable-width
// cells to relocate references into the destination's own arena.
func (c *Column) copyRange(src *Column, start, end int) error {
	if end > src.Rows {
		return ErrInvalidColumn
	}
	if !src.HasNulls() {
		switch src.Type {
		case TypeInt64, TypeDecimal:
			if len(src.I64) < end {
				return ErrInvalidColumn
			}
			c.I64 = append(c.I64, src.I64[start:end]...)
		case TypeFloat64:
			if len(src.F64) < end {
				return ErrInvalidColumn
			}
			c.F64 = append(c.F64, src.F64[start:end]...)
		case TypeBool:
			if len(src.Bools) < NullWords(end) {
				return ErrInvalidColumn
			}
			c.Bools = appendBitRange(c.Bools, src.Bools, start, end)
		default:
			return c.copyCells(src, start, end)
		}
		c.Rows = end - start
		c.Nulls = append(c.Nulls, make([]uint64, NullWords(c.Rows))...)
		return nil
	}
	return c.copyCells(src, start, end)
}

func (c *Column) copyCells(src *Column, start, end int) error {
	for r := start; r < end; r++ {
		if err := c.AppendFrom(src, r); err != nil {
			return err
		}
	}
	return nil
}

// Rebase a physical boolean window to bit zero. Never copy padding bits
// into the next row appended to a reused batch.
func appendBitRange(dst, src []uint64, start, end int) []uint64 {
	shift := uint(start) & 63
	words := src[start>>6 : NullWords(end)]
	n := end - start
	if shift == 0 {
		dst = append(dst, words...)
	} else {
		for i := 0; i < NullWords(n); i++ {
			v := words[i] >> shift
			if i+1 < len(words) {
				v |= words[i+1] << (64 - shift)
			}
			dst = append(dst, v)
		}
	}
	if tail := uint(n) & 63; tail != 0 {
		dst[len(dst)-1] &= (uint64(1) << tail) - 1
	}
	return dst
}

// WideBatch holds up to MaxWideStripeRows rows across multiple Columns for
// cold columnar extent encoding via EncodeWideStripe. Standard Batch remains
// capped at MaxBatchRows (4096) for L1/L2 cache residency and uint16 selection vectors.
type WideBatch struct {
	Cols []Column
	Rows int
}

// Reset clears row counts on all columns while retaining backing capacities.
func (w *WideBatch) Reset() {
	w.Rows = 0
	for i := range w.Cols {
		w.Cols[i].Reset()
	}
}

// ResetSchema configures w to match specs while reusing column buffers.
func (w *WideBatch) ResetSchema(specs ...ColSpec) {
	w.Rows = 0
	n := len(specs)
	if cap(w.Cols) >= n {
		w.Cols = w.Cols[:n]
	} else {
		old := w.Cols
		w.Cols = make([]Column, n)
		copy(w.Cols, old)
	}
	for i, spec := range specs {
		w.Cols[i].Init(spec)
	}
}

// ViewInt64Wide configures c as a zero-copy TypeInt64 view of up to MaxWideStripeRows.
func (c *Column) ViewInt64Wide(vals []int64, nulls []uint64, hasNulls bool) {
	if len(vals) > MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.Type = TypeInt64
	c.Scale = 0
	c.Rows = len(vals)
	c.I64 = vals
	c.Nulls = nulls
	c.hasNulls = hasNulls
}

// ViewFloat64Wide configures c as a zero-copy TypeFloat64 view of up to MaxWideStripeRows.
func (c *Column) ViewFloat64Wide(vals []float64, nulls []uint64, hasNulls bool) {
	if len(vals) > MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.Type = TypeFloat64
	c.Scale = 0
	c.Rows = len(vals)
	c.F64 = vals
	c.Nulls = nulls
	c.hasNulls = hasNulls
}

// ViewBoolWide configures c as a zero-copy TypeBool view of up to MaxWideStripeRows.
func (c *Column) ViewBoolWide(bools []uint64, rows int, nulls []uint64, hasNulls bool) {
	if rows < 0 || rows > MaxWideStripeRows || len(bools) < NullWords(rows) {
		panic("columnbatch: wide stripe bool view invalid")
	}
	c.Type = TypeBool
	c.Scale = 0
	c.Rows = rows
	c.Bools = bools
	c.Nulls = nulls
	c.hasNulls = hasNulls
}

// ViewBytesWide configures c as a zero-copy TypeBytes view of up to MaxWideStripeRows.
func (c *Column) ViewBytesWide(refs []uint64, arena []byte, nulls []uint64, hasNulls bool) {
	if len(refs) > MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.Type = TypeBytes
	c.Scale = 0
	c.Rows = len(refs)
	c.Refs = refs
	c.Arena = arena
	c.Nulls = nulls
	c.hasNulls = hasNulls
}

// AppendWideNull appends a NULL entry up to MaxWideStripeRows.
func (c *Column) AppendWideNull() {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.growNullBit(row)
	c.Nulls[row>>6] |= uint64(1) << (uint(row) & 63)
	c.hasNulls = true
	switch c.Type {
	case TypeInt64, TypeDecimal:
		c.I64 = append(c.I64, 0)
	case TypeFloat64:
		c.F64 = append(c.F64, 0)
	case TypeBool:
		c.growBoolBit(row)
		c.Bools[row>>6] &^= uint64(1) << (uint(row) & 63)
	case TypeBytes:
		c.Refs = append(c.Refs, 0)
	case TypeDynamic:
		c.Kinds = append(c.Kinds, uint8(DynNull))
		c.Words = append(c.Words, 0)
	}
	c.Rows++
}

// AppendWideInt64 appends a non-null int64 value up to MaxWideStripeRows.
func (c *Column) AppendWideInt64(v int64) {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.growNullBit(row)
	c.I64 = append(c.I64, v)
	c.Rows++
}

// AppendWideFloat64 appends a non-null float64 value up to MaxWideStripeRows.
func (c *Column) AppendWideFloat64(v float64) {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.growNullBit(row)
	c.F64 = append(c.F64, v)
	c.Rows++
}

// AppendWideBool appends a non-null bool value up to MaxWideStripeRows.
func (c *Column) AppendWideBool(v bool) {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	c.growNullBit(row)
	c.growBoolBit(row)
	bit := uint64(1) << (uint(row) & 63)
	if v {
		c.Bools[row>>6] |= bit
	} else {
		c.Bools[row>>6] &^= bit
	}
	c.Rows++
}

// AppendWideBytes appends a non-null byte slice up to MaxWideStripeRows.
func (c *Column) AppendWideBytes(v []byte) {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	if len(v) > MaxCellLen {
		panic("columnbatch: cell exceeds MaxCellLen")
	}
	c.growNullBit(row)
	off := len(c.Arena)
	c.Arena = append(c.Arena, v...)
	c.Refs = append(c.Refs, PackRef(off, len(v)))
	c.Rows++
}

// AppendWideString appends a non-null string up to MaxWideStripeRows.
func (c *Column) AppendWideString(s string) {
	row := c.Rows
	if row >= MaxWideStripeRows {
		panic("columnbatch: wide stripe row limit exceeded")
	}
	if len(s) > MaxCellLen {
		panic("columnbatch: cell exceeds MaxCellLen")
	}
	c.growNullBit(row)
	off := len(c.Arena)
	c.Arena = append(c.Arena, s...)
	c.Refs = append(c.Refs, PackRef(off, len(s)))
	c.Rows++
}
