package pgwire

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"

	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

// DirectBinaryKind selects the PostgreSQL v3 binary wire encoding for a column
// in DirectBinaryBatch.
type DirectBinaryKind uint8

const (
	// DirectBinaryInt64 encodes an int64 as an 8-byte big-endian payload.
	DirectBinaryInt64 DirectBinaryKind = iota + 1
	// DirectBinaryFloat64 encodes a float64 as an 8-byte IEEE-754 big-endian payload.
	DirectBinaryFloat64
	// DirectBinaryBool encodes a bool as a 1-byte payload (0 = false, 1 = true).
	DirectBinaryBool
	// DirectBinaryBytes encodes raw bytes zero-copy as [be32(len)][bytes...].
	DirectBinaryBytes
	// DirectBinaryText encodes UTF-8 text zero-copy as [be32(len)][bytes...].
	DirectBinaryText
)

// DirectBinaryColumnEncoder emits PostgreSQL v3 DataRow ('D') binary frames
// directly into dst from a DirectBinaryBatch.
//
// Wave B (D5) attaches exprjit.CompileWireBinary adapters through this seam
// without changing callers or adding intermediate Cell boxing.
type DirectBinaryColumnEncoder interface {
	Emit(in *DirectBinaryBatch, dst []byte) (int, error)
}

type directBinaryFastLaneEncoder struct{}

func (directBinaryFastLaneEncoder) Emit(in *DirectBinaryBatch, dst []byte) (int, error) {
	return WriteDirectBinaryDataRows(dst, in)
}

var defaultDirectBinaryEncoder DirectBinaryColumnEncoder = directBinaryFastLaneEncoder{}

// DefaultDirectBinaryColumnEncoder returns the pure-Go zero-copy columnar
// DataRow ('D') binary encoder.
func DefaultDirectBinaryColumnEncoder() DirectBinaryColumnEncoder {
	return defaultDirectBinaryEncoder
}

const maxCachedWireBinaryEncoders = 64

var wireBinaryInputPool = memlife.NewPool(
	func() *exprjit.WireBinaryInput { return &exprjit.WireBinaryInput{} },
	func(wi *exprjit.WireBinaryInput) bool {
		if wi == nil {
			return false
		}
		*wi = exprjit.WireBinaryInput{}
		return true
	},
)

type wireSchemaKey struct {
	n         uint8
	floatMask uint32
}

// JITDirectBinaryColumnEncoder implements DirectBinaryColumnEncoder backed by
// exprjit.CompileWireBinary for fixed-width int64/float64 batches (up to
// exprjit.MaxCols columns). Batches containing bool, bytes, text, wider
// schemas, or run after Close fall back seamlessly to
// WriteDirectBinaryDataRows with identical validation and byte-for-byte output.
type JITDirectBinaryColumnEncoder struct {
	mu       sync.RWMutex
	compiled map[wireSchemaKey]*exprjit.CompiledWireBinary
	closed   atomic.Bool
}

// NewJITDirectBinaryColumnEncoder creates a reusable PGv3 binary DataRow ('D')
// encoder that compiles and caches native exprjit.CompiledWireBinary kernels
// per fixed-width int64/float64 column shape. Call Close to release executable
// mappings when finished.
func NewJITDirectBinaryColumnEncoder() *JITDirectBinaryColumnEncoder {
	return &JITDirectBinaryColumnEncoder{
		compiled: make(map[wireSchemaKey]*exprjit.CompiledWireBinary, 8),
	}
}

func makeWireSchemaKey(cols []DirectBinaryColumn) (wireSchemaKey, bool) {
	if len(cols) == 0 || len(cols) > exprjit.MaxCols {
		return wireSchemaKey{}, false
	}
	var k wireSchemaKey
	k.n = uint8(len(cols))
	for i := range cols {
		switch cols[i].Kind {
		case DirectBinaryInt64:
		case DirectBinaryFloat64:
			k.floatMask |= uint32(1) << uint(i)
		default:
			return wireSchemaKey{}, false
		}
	}
	return k, true
}

func (e *JITDirectBinaryColumnEncoder) getOrCompileLocked(key wireSchemaKey) (*exprjit.CompiledWireBinary, bool) {
	if e.closed.Load() {
		return nil, false
	}
	if cw := e.compiled[key]; cw != nil {
		return cw, true
	}
	specs := make([]exprjit.WireColSpec, key.n)
	for i := range int(key.n) {
		kind := exprjit.WireColInt64
		if key.floatMask&(uint32(1)<<uint(i)) != 0 {
			kind = exprjit.WireColFloat64
		}
		specs[i] = exprjit.WireColSpec{Kind: kind, ColIdx: i}
	}
	cw, err := exprjit.CompileWireBinary(specs)
	if err != nil {
		return nil, false
	}
	if len(e.compiled) >= maxCachedWireBinaryEncoders {
		for oldK, old := range e.compiled {
			_ = old.Close()
			delete(e.compiled, oldK)
			break
		}
	}
	e.compiled[key] = cw
	return cw, true
}

func (e *JITDirectBinaryColumnEncoder) acquireCompiled(key wireSchemaKey) *exprjit.CompiledWireBinary {
	e.mu.RLock()
	cw := e.compiled[key]
	if cw != nil && !e.closed.Load() {
		return cw
	}
	e.mu.RUnlock()

	e.mu.Lock()
	if _, ok := e.getOrCompileLocked(key); !ok {
		e.mu.Unlock()
		return nil
	}
	e.mu.Unlock()

	e.mu.RLock()
	cw = e.compiled[key]
	if cw == nil || e.closed.Load() {
		e.mu.RUnlock()
		return nil
	}
	return cw
}

// IsNative reports whether e compiles and runs native machine code for cols.
func (e *JITDirectBinaryColumnEncoder) IsNative(cols []DirectBinaryColumn) bool {
	if e == nil || e.closed.Load() {
		return false
	}
	key, ok := makeWireSchemaKey(cols)
	if !ok {
		return false
	}
	cw := e.acquireCompiled(key)
	if cw == nil {
		return false
	}
	native := cw.IsNative()
	e.mu.RUnlock()
	return native
}

// Close releases all cached executable mappings owned by e. Idempotent and
// safe on a nil receiver; subsequent Emit calls fall back to
// WriteDirectBinaryDataRows.
func (e *JITDirectBinaryColumnEncoder) Close() error {
	if e == nil || !e.closed.CompareAndSwap(false, true) {
		return nil
	}
	e.mu.Lock()
	var firstErr error
	for k, cw := range e.compiled {
		if err := cw.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(e.compiled, k)
	}
	e.mu.Unlock()
	return firstErr
}

// Emit writes PostgreSQL v3 binary DataRow ('D') frames for in into dst using
// a cached exprjit.CompiledWireBinary kernel when eligible, or falls back
// seamlessly to WriteDirectBinaryDataRows.
func (e *JITDirectBinaryColumnEncoder) Emit(in *DirectBinaryBatch, dst []byte) (int, error) {
	if e == nil || e.closed.Load() || in == nil || in.NumRows < 0 {
		return WriteDirectBinaryDataRows(dst, in)
	}
	cols := in.Columns
	key, ok := makeWireSchemaKey(cols)
	if !ok {
		return WriteDirectBinaryDataRows(dst, in)
	}
	sel := in.SelIndices
	hasSel := sel != nil
	outRows := in.NumRows
	if hasSel {
		outRows = len(sel)
	}
	if outRows == 0 {
		return 0, nil
	}
	if in.NumRows == 0 {
		return 0, errDirectBinaryInvalidSel
	}

	anyNulls := false
	for i := range cols {
		if err := cols[i].validate(in.NumRows, false); err != nil {
			return 0, err
		}
		if cols[i].hasNulls() {
			anyNulls = true
		}
	}
	if hasSel {
		baseRows := uint64(in.NumRows)
		for _, idx := range sel {
			if uint64(idx) >= baseRows {
				return 0, errDirectBinaryInvalidSel
			}
		}
	}

	var total uint64
	if !anyNulls {
		rowStride := uint64(directBinaryRowHeader) + uint64(len(cols))*12
		hi, t64 := bits.Mul64(uint64(outRows), rowStride)
		if hi != 0 || t64 > math.MaxInt {
			return 0, errDirectBinarySizeOverflow
		}
		total = t64
	} else {
		var err error
		total, err = sizeDirectBinaryMixed(cols, outRows, sel)
		if err != nil {
			return 0, err
		}
	}
	if total > uint64(len(dst)) {
		return 0, errDirectBinaryShortDst
	}

	cw := e.acquireCompiled(key)
	if cw == nil {
		return WriteDirectBinaryDataRows(dst, in)
	}
	wi := wireBinaryInputPool.Get()
	wi.RowCount = in.NumRows
	wi.Out = dst[:total]
	wi.SelIndices = sel
	for i := range cols {
		if key.floatMask&(uint32(1)<<uint(i)) != 0 {
			wi.F64Cols[i] = cols[i].Float64
		} else {
			wi.Cols[i] = cols[i].Int64
		}
		wi.ColNulls[i] = cols[i].Nulls
	}
	n, err := cw.Emit(wi)
	wireBinaryInputPool.Put(wi)
	e.mu.RUnlock()
	if err != nil {
		return WriteDirectBinaryDataRows(dst, in)
	}
	return n, nil
}

// DirectBinaryColumn holds one columnar stripe for direct PGv3 binary framing.
//
// Nulls, when non-nil, is an LSB-first bitmap of 64-bit words indexed by base
// row index r: bit (r & 63) of Nulls[r>>6] set to 1 marks SQL NULL (encoded as
// length int32(-1)).
//
// For DirectBinaryBytes and DirectBinaryText, callers populate either packed
// Data + Offsets (len >= batch.NumRows+1, non-decreasing offsets into Data) or
// raw zero-copy Slices (len >= batch.NumRows).
type DirectBinaryColumn struct {
	Kind    DirectBinaryKind
	Int64   []int64
	Float64 []float64
	Bool    []bool
	Data    []byte
	Offsets []uint32
	Slices  [][]byte
	Nulls   []uint64
}

// DirectBinaryBatch describes a columnar batch encoded into PostgreSQL v3
// binary DataRow ('D') frames without query.Result or query.Cell boxing.
//
// When SelIndices is non-nil, len(SelIndices) rows are emitted in selection
// order, with each entry indexing into base rows [0, NumRows). When SelIndices
// is nil, rows [0, NumRows) are emitted sequentially.
type DirectBinaryBatch struct {
	Columns    []DirectBinaryColumn
	NumRows    int
	SelIndices []uint32
}

var (
	errDirectBinaryNilBatch       = errors.New("pgwire: nil direct binary batch")
	errDirectBinaryInvalidRows    = errors.New("pgwire: invalid direct binary row count")
	errDirectBinaryTooManyColumns = errors.New("pgwire: direct binary column count exceeds protocol limit")
	errDirectBinaryInvalidKind    = errors.New("pgwire: invalid direct binary column kind")
	errDirectBinaryShortColumn    = errors.New("pgwire: direct binary column shorter than row count")
	errDirectBinaryShortNulls     = errors.New("pgwire: direct binary null bitmap shorter than row count")
	errDirectBinaryInvalidOffsets = errors.New("pgwire: direct binary byte offsets invalid or out of range")
	errDirectBinaryInvalidSel     = errors.New("pgwire: direct binary selection index out of range")
	errDirectBinaryRowTooLarge    = errors.New("pgwire: direct binary DataRow exceeds protocol message bound")
	errDirectBinarySizeOverflow   = errors.New("pgwire: direct binary encoded size overflows int")
	errDirectBinaryShortDst       = errors.New("pgwire: destination buffer too small for direct binary DataRows")
)

const (
	directBinaryNullTag   = uint32(0xffffffff)
	directBinaryLen8      = uint32(8)
	directBinaryLen1      = uint32(1)
	directBinaryRowHeader = 7 // 'D'(1) + be32(len)(4) + be16(ncols)(2)
)

func (c *DirectBinaryColumn) fixedWireWidth() (uint64, bool) {
	switch c.Kind {
	case DirectBinaryInt64, DirectBinaryFloat64:
		return 12, true
	case DirectBinaryBool:
		return 5, true
	default:
		return 0, false
	}
}

func (c *DirectBinaryColumn) hasNulls() bool {
	return len(c.Nulls) != 0
}

func isNullAt64(nulls []uint64, row int) bool {
	return len(nulls) != 0 && (nulls[row>>6]>>(uint(row)&63))&1 != 0
}

func countNulls64(nulls []uint64, nRows int) int {
	if nRows <= 0 || len(nulls) == 0 {
		return 0
	}
	full := nRows >> 6
	n := 0
	for i := range full {
		n += bits.OnesCount64(nulls[i])
	}
	if rem := uint(nRows & 63); rem != 0 {
		n += bits.OnesCount64(nulls[full] & ((uint64(1) << rem) - 1))
	}
	return n
}

func requiredNullWords(nRows int) int {
	words := nRows >> 6
	if nRows&63 != 0 {
		words++
	}
	return words
}

func addCheckedUint64(total, delta uint64) (uint64, bool) {
	if delta > math.MaxInt-total {
		return 0, false
	}
	return total + delta, true
}

func (c *DirectBinaryColumn) validate(numRows int, validateAllOffsets bool) error {
	if c.Nulls != nil && len(c.Nulls) < requiredNullWords(numRows) {
		return errDirectBinaryShortNulls
	}
	switch c.Kind {
	case DirectBinaryInt64:
		if len(c.Int64) < numRows {
			return errDirectBinaryShortColumn
		}
	case DirectBinaryFloat64:
		if len(c.Float64) < numRows {
			return errDirectBinaryShortColumn
		}
	case DirectBinaryBool:
		if len(c.Bool) < numRows {
			return errDirectBinaryShortColumn
		}
	case DirectBinaryBytes, DirectBinaryText:
		if c.Offsets != nil {
			if len(c.Offsets) == 0 || len(c.Offsets)-1 < numRows {
				return errDirectBinaryShortColumn
			}
			if validateAllOffsets {
				dataLen := uint64(len(c.Data))
				prev := c.Offsets[0]
				if uint64(prev) > dataLen {
					return errDirectBinaryInvalidOffsets
				}
				for r := 1; r <= numRows; r++ {
					cur := c.Offsets[r]
					if cur < prev || uint64(cur) > dataLen {
						return errDirectBinaryInvalidOffsets
					}
					prev = cur
				}
			}
			return nil
		}
		if len(c.Slices) < numRows {
			return errDirectBinaryShortColumn
		}
	default:
		return errDirectBinaryInvalidKind
	}
	return nil
}

// WriteDirectBinaryDataRows encodes batch as PostgreSQL v3 binary DataRow ('D')
// messages into dst[0:], returning the exact number of bytes written.
//
// It performs complete validation and overflow-safe sizing before writing a
// single byte to dst, so errors never panic or leave partial frames in dst.
// When warm with preallocated dst, it allocates 0 B/op and 0 allocs/op.
func WriteDirectBinaryDataRows(dst []byte, batch *DirectBinaryBatch) (int, error) {
	if batch == nil {
		return 0, errDirectBinaryNilBatch
	}
	if batch.NumRows < 0 {
		return 0, errDirectBinaryInvalidRows
	}
	cols := batch.Columns
	width := len(cols)
	if width > maxResultColumns {
		return 0, errDirectBinaryTooManyColumns
	}

	sel := batch.SelIndices
	hasSel := sel != nil
	outRows := batch.NumRows
	if hasSel {
		outRows = len(sel)
	}
	if outRows == 0 {
		return 0, nil
	}

	allFixed := true
	anyNulls := false
	var fixedPayload uint64
	for i := range cols {
		if err := cols[i].validate(batch.NumRows, !hasSel); err != nil {
			return 0, err
		}
		if cols[i].hasNulls() {
			anyNulls = true
		}
		if fw, ok := cols[i].fixedWireWidth(); ok {
			var okAdd bool
			fixedPayload, okAdd = addCheckedUint64(fixedPayload, fw)
			if !okAdd {
				return 0, errDirectBinarySizeOverflow
			}
		} else {
			allFixed = false
		}
	}

	if hasSel {
		baseRows := uint64(batch.NumRows)
		for _, idx := range sel {
			if uint64(idx) >= baseRows {
				return 0, errDirectBinaryInvalidSel
			}
		}
	}

	if allFixed && !anyNulls {
		return writeDirectBinaryFixedNoNull(dst, cols, outRows, sel, fixedPayload)
	}

	total, err := sizeDirectBinaryMixed(cols, outRows, sel)
	if err != nil {
		return 0, err
	}
	if total > uint64(len(dst)) {
		return 0, errDirectBinaryShortDst
	}
	return emitDirectBinaryMixed(dst[:total], cols, outRows, sel), nil
}

func writeDirectBinaryFixedNoNull(dst []byte, cols []DirectBinaryColumn, outRows int, sel []uint32, fixedPayload uint64) (int, error) {
	rowStride64, ok := addCheckedUint64(directBinaryRowHeader, fixedPayload)
	if !ok {
		return 0, errDirectBinarySizeOverflow
	}
	if rowStride64-1 > maxDataRowBytes {
		return 0, errDirectBinaryRowTooLarge
	}
	hi, total64 := bits.Mul64(uint64(outRows), rowStride64)
	if hi != 0 || total64 > math.MaxInt {
		return 0, errDirectBinarySizeOverflow
	}
	if total64 > uint64(len(dst)) {
		return 0, errDirectBinaryShortDst
	}

	total := int(total64)
	rowStride := int(rowStride64)
	msgLen := uint32(rowStride - 1)
	width := len(cols)
	out := dst[:total]

	if sel == nil && width == 1 {
		emitDirectBinarySingleFixed(out, &cols[0], outRows, msgLen)
		return total, nil
	}

	if width == 0 {
		for r := range outRows {
			off := r * rowStride
			out[off] = msgDataRow
			binary.BigEndian.PutUint32(out[off+1:off+5], msgLen)
			binary.BigEndian.PutUint16(out[off+5:off+7], 0)
		}
		return total, nil
	}

	// Write fixed DataRow headers first, then blast each column stripe at its
	// constant offset to keep reads sequential and avoid per-row kind switches.
	// Byte off+7 is overwritten immediately by the first column's length prefix.
	_ = out[total-1]
	hdr0 := (uint64(msgDataRow) << 56) | (uint64(msgLen) << 24) | (uint64(uint16(width)) << 8)
	for r := range outRows {
		off := r * rowStride
		binary.BigEndian.PutUint64(out[off:off+8], hdr0)
	}

	if sel == nil {
		colOff := directBinaryRowHeader
		for c := range cols {
			colOff += emitFixedStripeSeq(out, colOff, rowStride, &cols[c], outRows)
		}
		return total, nil
	}

	colOff := directBinaryRowHeader
	for c := range cols {
		colOff += emitFixedStripeSel(out, colOff, rowStride, &cols[c], sel)
	}
	return total, nil
}

func emitDirectBinarySingleFixed(out []byte, col *DirectBinaryColumn, outRows int, msgLen uint32) {
	hdr0 := (uint64(msgDataRow) << 56) | (uint64(msgLen) << 24) | (uint64(1) << 8)
	switch col.Kind {
	case DirectBinaryInt64:
		const rowStride = 19
		vals := col.Int64
		_ = out[outRows*rowStride-1]
		_ = vals[outRows-1]
		for r := range outRows {
			row := out[r*rowStride : r*rowStride+rowStride]
			binary.BigEndian.PutUint64(row[0:8], hdr0)
			row[8], row[9], row[10] = 0, 0, 8
			binary.BigEndian.PutUint64(row[11:19], uint64(vals[r]))
		}
	case DirectBinaryFloat64:
		const rowStride = 19
		vals := col.Float64
		_ = out[outRows*rowStride-1]
		_ = vals[outRows-1]
		for r := range outRows {
			row := out[r*rowStride : r*rowStride+rowStride]
			binary.BigEndian.PutUint64(row[0:8], hdr0)
			row[8], row[9], row[10] = 0, 0, 8
			binary.BigEndian.PutUint64(row[11:19], math.Float64bits(vals[r]))
		}
	case DirectBinaryBool:
		const rowStride = 12
		vals := col.Bool
		_ = out[outRows*rowStride-1]
		_ = vals[outRows-1]
		for r := range outRows {
			row := out[r*rowStride : r*rowStride+rowStride]
			binary.BigEndian.PutUint64(row[0:8], hdr0)
			row[8], row[9], row[10] = 0, 0, 1
			if vals[r] {
				row[11] = 1
			} else {
				row[11] = 0
			}
		}
	}
}

func emitFixedStripeSeq(out []byte, colOff, rowStride int, col *DirectBinaryColumn, outRows int) int {
	pos := colOff
	switch col.Kind {
	case DirectBinaryInt64:
		vals := col.Int64
		_ = vals[outRows-1]
		for r := range outRows {
			d := out[pos : pos+12]
			binary.BigEndian.PutUint32(d[0:4], directBinaryLen8)
			binary.BigEndian.PutUint64(d[4:12], uint64(vals[r]))
			pos += rowStride
		}
		return 12
	case DirectBinaryFloat64:
		vals := col.Float64
		_ = vals[outRows-1]
		for r := range outRows {
			d := out[pos : pos+12]
			binary.BigEndian.PutUint32(d[0:4], directBinaryLen8)
			binary.BigEndian.PutUint64(d[4:12], math.Float64bits(vals[r]))
			pos += rowStride
		}
		return 12
	case DirectBinaryBool:
		vals := col.Bool
		_ = vals[outRows-1]
		for r := range outRows {
			d := out[pos : pos+5]
			binary.BigEndian.PutUint32(d[0:4], directBinaryLen1)
			if vals[r] {
				d[4] = 1
			} else {
				d[4] = 0
			}
			pos += rowStride
		}
		return 5
	default:
		return 0
	}
}

func emitFixedStripeSel(out []byte, colOff, rowStride int, col *DirectBinaryColumn, sel []uint32) int {
	pos := colOff
	switch col.Kind {
	case DirectBinaryInt64:
		vals := col.Int64
		for _, idx := range sel {
			d := out[pos : pos+12]
			binary.BigEndian.PutUint32(d[0:4], directBinaryLen8)
			binary.BigEndian.PutUint64(d[4:12], uint64(vals[idx]))
			pos += rowStride
		}
		return 12
	case DirectBinaryFloat64:
		vals := col.Float64
		for _, idx := range sel {
			d := out[pos : pos+12]
			binary.BigEndian.PutUint32(d[0:4], directBinaryLen8)
			binary.BigEndian.PutUint64(d[4:12], math.Float64bits(vals[idx]))
			pos += rowStride
		}
		return 12
	case DirectBinaryBool:
		vals := col.Bool
		for _, idx := range sel {
			d := out[pos : pos+5]
			binary.BigEndian.PutUint32(d[0:4], directBinaryLen1)
			if vals[idx] {
				d[4] = 1
			} else {
				d[4] = 0
			}
			pos += rowStride
		}
		return 5
	default:
		return 0
	}
}

func sizeDirectBinaryMixed(cols []DirectBinaryColumn, outRows int, sel []uint32) (uint64, error) {
	hi, total := bits.Mul64(uint64(outRows), directBinaryRowHeader)
	if hi != 0 || total > math.MaxInt {
		return 0, errDirectBinarySizeOverflow
	}
	var maxRowBytes uint64 = directBinaryRowHeader
	var maxVarSum uint64

	for c := range cols {
		col := &cols[c]
		if fw, ok := col.fixedWireWidth(); ok {
			var okAdd bool
			maxRowBytes, okAdd = addCheckedUint64(maxRowBytes, fw)
			if !okAdd {
				return 0, errDirectBinarySizeOverflow
			}
			var colBytes uint64
			if !col.hasNulls() {
				hi, colBytes = bits.Mul64(uint64(outRows), fw)
				if hi != 0 {
					return 0, errDirectBinarySizeOverflow
				}
			} else if sel == nil {
				nulls := uint64(countNulls64(col.Nulls, outRows))
				nonNulls := uint64(outRows) - nulls
				colBytes = nonNulls*fw + nulls*4
			} else {
				for _, idx := range sel {
					if isNullAt64(col.Nulls, int(idx)) {
						colBytes += 4
					} else {
						colBytes += fw
					}
				}
			}
			total, okAdd = addCheckedUint64(total, colBytes)
			if !okAdd {
				return 0, errDirectBinarySizeOverflow
			}
			continue
		}

		colMax, colBytes, err := sizeVarColumn(col, outRows, sel)
		if err != nil {
			return 0, err
		}
		if colMax > maxDataRowBytes-4 {
			return 0, errDirectBinaryRowTooLarge
		}
		var okAdd bool
		maxVarSum, okAdd = addCheckedUint64(maxVarSum, 4+colMax)
		if !okAdd {
			return 0, errDirectBinarySizeOverflow
		}
		total, okAdd = addCheckedUint64(total, colBytes)
		if !okAdd {
			return 0, errDirectBinarySizeOverflow
		}
	}

	if maxRowBytes > maxDataRowBytes+1 || maxVarSum > maxDataRowBytes+1-maxRowBytes {
		if err := validateMixedRowBounds(cols, outRows, sel); err != nil {
			return 0, err
		}
	}
	return total, nil
}

func sizeVarColumn(col *DirectBinaryColumn, outRows int, sel []uint32) (uint64, uint64, error) {
	var colMax uint64
	var colBytes uint64
	dataLen := uint64(len(col.Data))
	hasNulls := col.hasNulls()

	for i := range outRows {
		r := i
		if sel != nil {
			r = int(sel[i])
		}
		if hasNulls && isNullAt64(col.Nulls, r) {
			var ok bool
			colBytes, ok = addCheckedUint64(colBytes, 4)
			if !ok {
				return 0, 0, errDirectBinarySizeOverflow
			}
			continue
		}
		var n uint64
		if col.Offsets != nil {
			lo, hi := col.Offsets[r], col.Offsets[r+1]
			if hi < lo || uint64(hi) > dataLen {
				return 0, 0, errDirectBinaryInvalidOffsets
			}
			n = uint64(hi - lo)
		} else {
			n = uint64(len(col.Slices[r]))
		}
		if n > colMax {
			colMax = n
		}
		var ok bool
		colBytes, ok = addCheckedUint64(colBytes, 4+n)
		if !ok {
			return 0, 0, errDirectBinarySizeOverflow
		}
	}
	return colMax, colBytes, nil
}

func validateMixedRowBounds(cols []DirectBinaryColumn, outRows int, sel []uint32) error {
	for i := range outRows {
		r := i
		if sel != nil {
			r = int(sel[i])
		}
		var rowBytes uint64 = directBinaryRowHeader
		for c := range cols {
			col := &cols[c]
			if isNullAt64(col.Nulls, r) {
				rowBytes += 4
			} else if fw, ok := col.fixedWireWidth(); ok {
				rowBytes += fw
			} else {
				var n uint64
				if col.Offsets != nil {
					n = uint64(col.Offsets[r+1] - col.Offsets[r])
				} else {
					n = uint64(len(col.Slices[r]))
				}
				if n > maxDataRowBytes || rowBytes+4 > maxDataRowBytes+1-n {
					return errDirectBinaryRowTooLarge
				}
				rowBytes += 4 + n
			}
			if rowBytes-1 > maxDataRowBytes {
				return errDirectBinaryRowTooLarge
			}
		}
	}
	return nil
}

func emitDirectBinaryMixed(out []byte, cols []DirectBinaryColumn, outRows int, sel []uint32) int {
	width := uint16(len(cols))
	off := 0
	for i := range outRows {
		r := i
		if sel != nil {
			r = int(sel[i])
		}
		rowStart := off
		out[off] = msgDataRow
		binary.BigEndian.PutUint16(out[off+5:off+7], width)
		pos := off + directBinaryRowHeader
		for c := range cols {
			col := &cols[c]
			if isNullAt64(col.Nulls, r) {
				binary.BigEndian.PutUint32(out[pos:pos+4], directBinaryNullTag)
				pos += 4
				continue
			}
			switch col.Kind {
			case DirectBinaryInt64:
				binary.BigEndian.PutUint32(out[pos:pos+4], directBinaryLen8)
				binary.BigEndian.PutUint64(out[pos+4:pos+12], uint64(col.Int64[r]))
				pos += 12
			case DirectBinaryFloat64:
				binary.BigEndian.PutUint32(out[pos:pos+4], directBinaryLen8)
				binary.BigEndian.PutUint64(out[pos+4:pos+12], math.Float64bits(col.Float64[r]))
				pos += 12
			case DirectBinaryBool:
				binary.BigEndian.PutUint32(out[pos:pos+4], directBinaryLen1)
				if col.Bool[r] {
					out[pos+4] = 1
				} else {
					out[pos+4] = 0
				}
				pos += 5
			case DirectBinaryBytes, DirectBinaryText:
				var payload []byte
				if col.Offsets != nil {
					lo, hi := col.Offsets[r], col.Offsets[r+1]
					payload = col.Data[lo:hi]
				} else {
					payload = col.Slices[r]
				}
				n := len(payload)
				binary.BigEndian.PutUint32(out[pos:pos+4], uint32(n))
				pos += 4
				if n > 0 {
					copy(out[pos:pos+n], payload)
					pos += n
				}
			}
		}
		binary.BigEndian.PutUint32(out[rowStart+1:rowStart+5], uint32(pos-rowStart-1))
		off = pos
	}
	return off
}
