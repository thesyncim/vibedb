package pgwire

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

// VTR1 Pre-Rendered PGWire Fragment Emitter produces exact PostgreSQL v3
// DataRow wire messages for unmodified libpq/pgx/JDBC clients without per-row
// strconv formatting, FSST decode, or UTF-8 escaping.
//
// Pre-framed [4B BE len][payload] fragments are stored once per dictionary code
// in a pointer-free (noscan) flat slab strictly bounded by MaxMemBytes
// (default 1 MiB). When a dictionary exceeds MaxMemBytes, the cache refuses
// growth and emission falls back cleanly to direct framing with identical wire
// bytes. Zero unsafe; 0 B/op and 0 allocs/op warm.

const (
	// VTR1DefaultMaxMemBytes is the default 1 MiB cap for a fragment slab.
	VTR1DefaultMaxMemBytes = 1 << 20
	// VTR1NullCode marks a SQL NULL row in dictionary code arrays.
	VTR1NullCode = uint32(math.MaxUint32)
)

var (
	ErrVTR1InvalidInput = errors.New("pgwire: vtr1 invalid input")
	ErrVTR1RowTooLarge  = errors.New("pgwire: vtr1 row exceeds PostgreSQL message bound")

	vtr1NullField      = [4]byte{0xff, 0xff, 0xff, 0xff}
	vtr1BoolTextFalse  = [5]byte{0, 0, 0, 1, 'f'}
	vtr1BoolTextTrue   = [5]byte{0, 0, 0, 1, 't'}
	vtr1BoolBinFalse   = [5]byte{0, 0, 0, 1, 0}
	vtr1BoolBinTrue    = [5]byte{0, 0, 0, 1, 1}
	vtr1EmptyTextField = [4]byte{0, 0, 0, 0}
)

// VTR1DictFragments stores pre-framed PG v3 [4B BE len][payload] fragments
// indexed by dictionary code inside a bounded pointer-free flat slab.
type VTR1DictFragments struct {
	slab        []byte
	offsets     []uint32 // len = dictLen + 1 when cached
	maxMemBytes int
	memBytes    int
	evicted     bool
}

// Reset clears the fragment slab and configures its strict memory cap
// (<= 0 selects VTR1DefaultMaxMemBytes = 1 MiB). Backing arrays are retained.
func (f *VTR1DictFragments) Reset(maxMemBytes int) {
	if maxMemBytes <= 0 {
		maxMemBytes = VTR1DefaultMaxMemBytes
	}
	f.slab = f.slab[:0]
	f.offsets = f.offsets[:0]
	f.maxMemBytes = maxMemBytes
	f.memBytes = 0
	f.evicted = false
}

// Cached reports whether all dictionary fragments fit within MaxMemBytes.
func (f *VTR1DictFragments) Cached() bool {
	return !f.evicted && len(f.offsets) > 0
}

// Evicted reports whether the last build exceeded MaxMemBytes and fell back.
func (f *VTR1DictFragments) Evicted() bool {
	return f.evicted
}

// MemBytes returns the exact byte footprint accounted against MaxMemBytes.
func (f *VTR1DictFragments) MemBytes() int {
	return f.memBytes
}

// MaxMemBytes returns the configured memory cap.
func (f *VTR1DictFragments) MaxMemBytes() int {
	if f.maxMemBytes <= 0 {
		return VTR1DefaultMaxMemBytes
	}
	return f.maxMemBytes
}

// DictLen returns the number of cached dictionary entries.
func (f *VTR1DictFragments) DictLen() int {
	if f.evicted || len(f.offsets) == 0 {
		return 0
	}
	return len(f.offsets) - 1
}

// Fragment returns the pre-framed [4B BE len][bytes] slice for code.
func (f *VTR1DictFragments) Fragment(code uint32) ([]byte, bool) {
	if f.evicted || int(code) >= f.DictLen() {
		return nil, false
	}
	lo := f.offsets[code]
	hi := f.offsets[code+1]
	if hi < lo || int(hi) > len(f.slab) {
		return nil, false
	}
	return f.slab[lo:hi], true
}

func (f *VTR1DictFragments) ensureCap() int {
	if f.maxMemBytes <= 0 {
		f.maxMemBytes = VTR1DefaultMaxMemBytes
	}
	return f.maxMemBytes
}

func (f *VTR1DictFragments) evict() {
	f.slab = f.slab[:0]
	f.offsets = f.offsets[:0]
	f.memBytes = 0
	f.evicted = true
}

func (f *VTR1DictFragments) beginBuild(count int) bool {
	capBytes := f.ensureCap()
	f.slab = f.slab[:0]
	f.offsets = f.offsets[:0]
	f.memBytes = 0
	f.evicted = false
	// Reserve 4 bytes per offset entry (count+1).
	offBytes := (count + 1) * 4
	if count < 0 || offBytes < 0 || offBytes > capBytes {
		f.evict()
		return false
	}
	if cap(f.offsets) < count+1 {
		f.offsets = make([]uint32, 0, count+1)
	}
	f.offsets = append(f.offsets, 0)
	f.memBytes = offBytes
	return true
}

func (f *VTR1DictFragments) canAppend(n int) bool {
	if n < 0 || f.memBytes+n > f.maxMemBytes {
		return false
	}
	if uint64(len(f.slab))+uint64(n) > math.MaxUint32 {
		return false
	}
	return true
}

// BuildTextDict pre-frames text dictionary entries stored in flat (dictData,
// dictOffsets) slices. Exceeding MaxMemBytes triggers clean eviction without
// returning an error so callers fall back seamlessly.
func (f *VTR1DictFragments) BuildTextDict(dictData []byte, dictOffsets []uint32) error {
	if len(dictOffsets) == 0 {
		if len(dictData) != 0 {
			return ErrVTR1InvalidInput
		}
		f.Reset(f.maxMemBytes)
		f.offsets = append(f.offsets, 0)
		return nil
	}
	if dictOffsets[0] != 0 || int(dictOffsets[len(dictOffsets)-1]) != len(dictData) {
		return ErrVTR1InvalidInput
	}
	count := len(dictOffsets) - 1
	totalPayload := len(dictData)
	for i := range count {
		if dictOffsets[i+1] < dictOffsets[i] {
			return ErrVTR1InvalidInput
		}
	}
	if !f.beginBuild(count) {
		return nil
	}
	needSlab := totalPayload + count*4
	if needSlab < 0 || !f.canAppend(needSlab) {
		f.evict()
		return nil
	}
	if cap(f.slab) < needSlab {
		f.slab = make([]byte, 0, needSlab)
	}
	for i := range count {
		lo := dictOffsets[i]
		hi := dictOffsets[i+1]
		entry := dictData[lo:hi]
		if uint64(len(entry)) > math.MaxInt32 {
			f.evict()
			return ErrVTR1RowTooLarge
		}
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(entry)))
		f.slab = append(f.slab, lenBuf[:]...)
		f.slab = append(f.slab, entry...)
		f.offsets = append(f.offsets, uint32(len(f.slab)))
		f.memBytes += 4 + len(entry)
	}
	return nil
}

// BuildFromEntries pre-frames a slice of raw byte entries once per code.
func (f *VTR1DictFragments) BuildFromEntries(entries [][]byte) error {
	count := len(entries)
	if !f.beginBuild(count) {
		return nil
	}
	totalSlab := 0
	for _, e := range entries {
		if uint64(len(e)) > math.MaxInt32 {
			f.evict()
			return ErrVTR1RowTooLarge
		}
		if len(e)+4 < 0 || totalSlab > f.maxMemBytes-(len(e)+4) {
			f.evict()
			return nil
		}
		totalSlab += 4 + len(e)
	}
	if !f.canAppend(totalSlab) {
		f.evict()
		return nil
	}
	if cap(f.slab) < totalSlab {
		f.slab = make([]byte, 0, totalSlab)
	}
	for _, e := range entries {
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(e)))
		f.slab = append(f.slab, lenBuf[:]...)
		f.slab = append(f.slab, e...)
		f.offsets = append(f.offsets, uint32(len(f.slab)))
		f.memBytes += 4 + len(e)
	}
	return nil
}

// BuildInt64Dict pre-frames int64 dictionary entries in PG v3 text or binary
// format once per code.
func (f *VTR1DictFragments) BuildInt64Dict(vals []int64, binaryFmt bool) error {
	count := len(vals)
	if !f.beginBuild(count) {
		return nil
	}
	for _, v := range vals {
		var tmp [28]byte
		frag := vtr1AppendInt64Field(tmp[:0], v, binaryFmt)
		if !f.canAppend(len(frag)) {
			f.evict()
			return nil
		}
		f.slab = append(f.slab, frag...)
		f.offsets = append(f.offsets, uint32(len(f.slab)))
		f.memBytes += len(frag)
	}
	return nil
}

// BuildFloat64Dict pre-frames float64 dictionary entries in PG v3 text
// (matching float8out / appendFloat8Text) or binary format once per code.
func (f *VTR1DictFragments) BuildFloat64Dict(vals []float64, binaryFmt bool) error {
	count := len(vals)
	if !f.beginBuild(count) {
		return nil
	}
	var tmp [64]byte
	for _, v := range vals {
		frag := vtr1AppendFloat64Field(tmp[:0], v, binaryFmt)
		if !f.canAppend(len(frag)) {
			f.evict()
			return nil
		}
		f.slab = append(f.slab, frag...)
		f.offsets = append(f.offsets, uint32(len(f.slab)))
		f.memBytes += len(frag)
	}
	return nil
}

// BuildBoolDict pre-frames bool dictionary entries in PG v3 text ('t'/'f') or
// binary (0x01/0x00) format once per code.
func (f *VTR1DictFragments) BuildBoolDict(vals []bool, binaryFmt bool) error {
	count := len(vals)
	if !f.beginBuild(count) {
		return nil
	}
	needSlab := count * 5
	if !f.canAppend(needSlab) {
		f.evict()
		return nil
	}
	if cap(f.slab) < needSlab {
		f.slab = make([]byte, 0, needSlab)
	}
	for _, v := range vals {
		if binaryFmt {
			if v {
				f.slab = append(f.slab, vtr1BoolBinTrue[:]...)
			} else {
				f.slab = append(f.slab, vtr1BoolBinFalse[:]...)
			}
		} else {
			if v {
				f.slab = append(f.slab, vtr1BoolTextTrue[:]...)
			} else {
				f.slab = append(f.slab, vtr1BoolTextFalse[:]...)
			}
		}
		f.offsets = append(f.offsets, uint32(len(f.slab)))
		f.memBytes += 5
	}
	return nil
}

// ============================================================================
// Column Descriptors & Zero-Decode DataRow Emission
// ============================================================================

// VTR1ColumnKind identifies a column's physical encoding for VTR1 emission.
type VTR1ColumnKind uint8

const (
	VTR1ColDictText VTR1ColumnKind = iota
	VTR1ColDictInt64
	VTR1ColDictFloat64
	VTR1ColDictBool
	VTR1ColInt64
	VTR1ColFloat64
	VTR1ColBool
)

// VTR1Column describes one column feeding VTR1EmitRowsInto / VTR1EmitRLEInto.
// For dictionary columns, if Frags is non-nil and Cached(), pre-rendered wire
// fragments are copied directly; if Frags evicted (exceeded MaxMemBytes), the
// emitter falls back cleanly to DictData/DictOffsets or the typed Dict slice.
type VTR1Column struct {
	Kind      VTR1ColumnKind
	BinaryFmt bool

	// Dictionary columns:
	Codes       []uint32
	Frags       *VTR1DictFragments
	DictData    []byte
	DictOffsets []uint32
	Int64Dict   []int64
	Float64Dict []float64
	BoolDict    []bool

	// Direct typed columns:
	Int64s  []int64
	Float64 []float64
	Bools   []bool
	Nulls   []uint8 // optional: len == 0 or len >= rowCount; non-zero means SQL NULL
}

func (c *VTR1Column) validateLen(rowCount int) error {
	if len(c.Nulls) != 0 && len(c.Nulls) < rowCount {
		return ErrVTR1InvalidInput
	}
	switch c.Kind {
	case VTR1ColDictText, VTR1ColDictInt64, VTR1ColDictFloat64, VTR1ColDictBool:
		if len(c.Codes) < rowCount {
			return ErrVTR1InvalidInput
		}
		if c.Frags == nil || !c.Frags.Cached() {
			switch c.Kind {
			case VTR1ColDictText:
				if len(c.DictOffsets) == 0 && rowCount > 0 {
					// Still allowed if all codes are VTR1NullCode.
					return nil
				}
			case VTR1ColDictInt64:
				if len(c.Int64Dict) == 0 && rowCount > 0 {
					return nil
				}
			case VTR1ColDictFloat64:
				if len(c.Float64Dict) == 0 && rowCount > 0 {
					return nil
				}
			case VTR1ColDictBool:
				if len(c.BoolDict) == 0 && rowCount > 0 {
					return nil
				}
			}
		}
	case VTR1ColInt64:
		if len(c.Int64s) < rowCount {
			return ErrVTR1InvalidInput
		}
	case VTR1ColFloat64:
		if len(c.Float64) < rowCount {
			return ErrVTR1InvalidInput
		}
	case VTR1ColBool:
		if len(c.Bools) < rowCount {
			return ErrVTR1InvalidInput
		}
	default:
		return ErrVTR1InvalidInput
	}
	return nil
}

// VTR1EmitRowsInto appends rowCount exact PostgreSQL v3 DataRow frames for cols
// into dst. Zero unsafe; 0 B/op and 0 allocs/op when dst has sufficient capacity
// and dictionary fragments are cached.
func VTR1EmitRowsInto(dst []byte, cols []VTR1Column, rowCount int) ([]byte, error) {
	if rowCount < 0 || len(cols) > math.MaxUint16 {
		return dst, ErrVTR1InvalidInput
	}
	if rowCount == 0 {
		return dst, nil
	}
	for i := range cols {
		if err := cols[i].validateLen(rowCount); err != nil {
			return dst, err
		}
	}
	width := len(cols)
	wHi := byte(width >> 8)
	wLo := byte(width)

	// Ultra-fast single-column cached dictionary text/typed path: zero loops
	// over cols, direct slab copy straight into dst.
	if width == 1 {
		c0 := &cols[0]
		if c0.Frags != nil && c0.Frags.Cached() && len(c0.Nulls) == 0 &&
			(c0.Kind == VTR1ColDictText || c0.Kind == VTR1ColDictInt64 ||
				c0.Kind == VTR1ColDictFloat64 || c0.Kind == VTR1ColDictBool) {
			return vtr1EmitSingleDictCached(dst, c0.Codes[:rowCount], c0.Frags)
		}
	}

	// Fast multi-column all-cached dictionary path (zero per-cell kind switches).
	allDictCached := width > 0
	for i := range cols {
		c := &cols[i]
		if len(c.Nulls) != 0 || c.Frags == nil || !c.Frags.Cached() ||
			(c.Kind != VTR1ColDictText && c.Kind != VTR1ColDictInt64 &&
				c.Kind != VTR1ColDictFloat64 && c.Kind != VTR1ColDictBool) {
			allDictCached = false
			break
		}
	}
	if allDictCached {
		return vtr1EmitAllDictCached(dst, cols, rowCount, wHi, wLo)
	}

	// General mixed path (cached dict + evicted dict fallback + typed columns).
	for row := range rowCount {
		start := len(dst)
		dst = append(dst, msgDataRow, 0, 0, 0, 0, wHi, wLo)
		for ci := range cols {
			var err error
			dst, err = vtr1AppendCell(dst, &cols[ci], row)
			if err != nil {
				return dst[:start], err
			}
		}
		msgLen := len(dst) - start - 1
		if msgLen > math.MaxInt32 {
			return dst[:start], ErrVTR1RowTooLarge
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(msgLen))
	}
	return dst, nil
}

func vtr1EmitSingleDictCached(dst []byte, codes []uint32, frags *VTR1DictFragments) ([]byte, error) {
	slab := frags.slab
	offs := frags.offsets
	dl := uint32(len(offs) - 1)
	for _, code := range codes {
		start := len(dst)
		if code == VTR1NullCode {
			dst = append(dst, msgDataRow, 0, 0, 0, 10, 0, 1, 0xff, 0xff, 0xff, 0xff)
			continue
		}
		if code >= dl {
			return dst[:start], ErrVTR1InvalidInput
		}
		lo := offs[code]
		hi := offs[code+1]
		fragLen := int(hi - lo)
		msgLen := 6 + fragLen
		if msgLen > math.MaxInt32 {
			return dst[:start], ErrVTR1RowTooLarge
		}
		need := 7 + fragLen
		if cap(dst)-start >= need {
			dst = dst[:start+need]
			out := dst[start : start+need]
			out[0] = msgDataRow
			binary.BigEndian.PutUint32(out[1:5], uint32(msgLen))
			out[5] = 0
			out[6] = 1
			copy(out[7:], slab[lo:hi])
		} else {
			var hdr [7]byte
			hdr[0] = msgDataRow
			binary.BigEndian.PutUint32(hdr[1:5], uint32(msgLen))
			hdr[5] = 0
			hdr[6] = 1
			dst = append(dst, hdr[:]...)
			dst = append(dst, slab[lo:hi]...)
		}
	}
	return dst, nil
}

type vtr1CachedCol struct {
	codes []uint32
	slab  []byte
	offs  []uint32
	dl    uint32
}

func vtr1EmitAllDictCached(dst []byte, cols []VTR1Column, rowCount int, wHi, wLo byte) ([]byte, error) {
	width := len(cols)
	var stackCols [8]vtr1CachedCol
	var cc []vtr1CachedCol
	if width <= len(stackCols) {
		cc = stackCols[:width]
	} else {
		cc = make([]vtr1CachedCol, width)
	}
	maxRowFrag := 0
	for ci := range width {
		c := &cols[ci]
		f := c.Frags
		dl := len(f.offsets) - 1
		cc[ci] = vtr1CachedCol{
			codes: c.Codes[:rowCount],
			slab:  f.slab,
			offs:  f.offsets,
			dl:    uint32(dl),
		}
		// Compute upper bound for one fragment to eliminate per-row cap checks.
		maxFrag := 4
		for k := range dl {
			if fl := int(f.offsets[k+1] - f.offsets[k]); fl > maxFrag {
				maxFrag = fl
			}
		}
		maxRowFrag += maxFrag
	}
	maxRowTotal := 7 + maxRowFrag
	pos := len(dst)
	if maxRowTotal <= 0 || rowCount > (cap(dst)-pos)/maxRowTotal {
		for row := range rowCount {
			start := len(dst)
			dst = append(dst, msgDataRow, 0, 0, 0, 0, wHi, wLo)
			for ci := range cc {
				col := &cc[ci]
				code := col.codes[row]
				if code == VTR1NullCode {
					dst = append(dst, vtr1NullField[:]...)
					continue
				}
				if code >= col.dl {
					return dst[:start], ErrVTR1InvalidInput
				}
				lo := col.offs[code]
				hi := col.offs[code+1]
				dst = append(dst, col.slab[lo:hi]...)
			}
			msgLen := len(dst) - start - 1
			if msgLen > math.MaxInt32 {
				return dst[:start], ErrVTR1RowTooLarge
			}
			binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(msgLen))
		}
		return dst, nil
	}
	// Fast path: full capacity guaranteed upfront — zero append, zero growth checks.
	buf := dst[:cap(dst)]
	for row := range rowCount {
		start := pos
		buf[pos] = msgDataRow
		buf[pos+5] = wHi
		buf[pos+6] = wLo
		pos += 7
		for ci := range cc {
			col := &cc[ci]
			code := col.codes[row]
			if code == VTR1NullCode {
				buf[pos] = 0xff
				buf[pos+1] = 0xff
				buf[pos+2] = 0xff
				buf[pos+3] = 0xff
				pos += 4
				continue
			}
			if code >= col.dl {
				return buf[:start], ErrVTR1InvalidInput
			}
			lo := col.offs[code]
			hi := col.offs[code+1]
			pos += copy(buf[pos:], col.slab[lo:hi])
		}
		msgLen := pos - start - 1
		if msgLen > math.MaxInt32 {
			return buf[:start], ErrVTR1RowTooLarge
		}
		binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(msgLen))
	}
	return buf[:pos], nil
}

// VTR1EmitRowRepeatInto appends count copies of a pre-framed DataRow message
// into dst using exponential doubling copy() to saturate memory bandwidth.
func VTR1EmitRowRepeatInto(dst, rowFrame []byte, count int) ([]byte, error) {
	if count < 0 {
		return dst, ErrVTR1InvalidInput
	}
	if count == 0 {
		return dst, nil
	}
	if len(rowFrame) < 7 || rowFrame[0] != msgDataRow {
		return dst, ErrVTR1InvalidInput
	}
	rowLen := len(rowFrame)
	if rowLen > 0 && count > math.MaxInt/rowLen {
		return dst, ErrVTR1RowTooLarge
	}
	total := rowLen * count
	start := len(dst)
	if cap(dst)-start < total {
		grown := make([]byte, start+total)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+total]
	}
	out := dst[start : start+total]
	copy(out, rowFrame)
	written := rowLen
	for written < total {
		chunk := written
		if total-written < chunk {
			chunk = total - written
		}
		copy(out[written:written+chunk], out[:chunk])
		written += chunk
	}
	return dst, nil
}

// VTR1EmitRLERunsInto formats each logical run row i once into a PG v3 DataRow
// and repeats it runLengths[i] times via exponential doubling copy().
func VTR1EmitRLERunsInto(dst []byte, cols []VTR1Column, runLengths []uint32) ([]byte, error) {
	numRuns := len(runLengths)
	if len(cols) > math.MaxUint16 {
		return dst, ErrVTR1InvalidInput
	}
	if numRuns == 0 {
		return dst, nil
	}
	for i := range cols {
		if err := cols[i].validateLen(numRuns); err != nil {
			return dst, err
		}
	}
	width := len(cols)
	wHi := byte(width >> 8)
	wLo := byte(width)
	for run := range numRuns {
		rl := int(runLengths[run])
		if rl == 0 {
			continue
		}
		start := len(dst)
		dst = append(dst, msgDataRow, 0, 0, 0, 0, wHi, wLo)
		for ci := range cols {
			var err error
			dst, err = vtr1AppendCell(dst, &cols[ci], run)
			if err != nil {
				return dst[:start], err
			}
		}
		rowLen := len(dst) - start
		msgLen := rowLen - 1
		if msgLen > math.MaxInt32 {
			return dst[:start], ErrVTR1RowTooLarge
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(msgLen))
		if rl == 1 {
			continue
		}
		if rl > math.MaxInt/rowLen {
			return dst[:start], ErrVTR1RowTooLarge
		}
		extra := rowLen * (rl - 1)
		end := start + rowLen
		if cap(dst)-end < extra {
			grown := make([]byte, end+extra)
			copy(grown, dst)
			dst = grown
		} else {
			dst = dst[:end+extra]
		}
		out := dst[start : end+extra]
		written := rowLen
		total := rowLen * rl
		for written < total {
			chunk := written
			if total-written < chunk {
				chunk = total - written
			}
			copy(out[written:written+chunk], out[:chunk])
			written += chunk
		}
	}
	return dst, nil
}

func vtr1AppendCell(dst []byte, c *VTR1Column, row int) ([]byte, error) {
	if len(c.Nulls) != 0 && c.Nulls[row] != 0 {
		return append(dst, vtr1NullField[:]...), nil
	}
	switch c.Kind {
	case VTR1ColDictText:
		code := c.Codes[row]
		if code == VTR1NullCode {
			return append(dst, vtr1NullField[:]...), nil
		}
		if c.Frags != nil && c.Frags.Cached() {
			offs := c.Frags.offsets
			if int(code) >= len(offs)-1 {
				return dst, ErrVTR1InvalidInput
			}
			lo := offs[code]
			hi := offs[code+1]
			return append(dst, c.Frags.slab[lo:hi]...), nil
		}
		if int(code)+1 >= len(c.DictOffsets) {
			return dst, ErrVTR1InvalidInput
		}
		lo := c.DictOffsets[code]
		hi := c.DictOffsets[code+1]
		if hi < lo || int(hi) > len(c.DictData) {
			return dst, ErrVTR1InvalidInput
		}
		entry := c.DictData[lo:hi]
		if len(entry) == 0 {
			return append(dst, vtr1EmptyTextField[:]...), nil
		}
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(entry)))
		dst = append(dst, lenBuf[:]...)
		return append(dst, entry...), nil

	case VTR1ColDictInt64:
		code := c.Codes[row]
		if code == VTR1NullCode {
			return append(dst, vtr1NullField[:]...), nil
		}
		if c.Frags != nil && c.Frags.Cached() {
			offs := c.Frags.offsets
			if int(code) >= len(offs)-1 {
				return dst, ErrVTR1InvalidInput
			}
			return append(dst, c.Frags.slab[offs[code]:offs[code+1]]...), nil
		}
		if int(code) >= len(c.Int64Dict) {
			return dst, ErrVTR1InvalidInput
		}
		return vtr1AppendInt64Field(dst, c.Int64Dict[code], c.BinaryFmt), nil

	case VTR1ColDictFloat64:
		code := c.Codes[row]
		if code == VTR1NullCode {
			return append(dst, vtr1NullField[:]...), nil
		}
		if c.Frags != nil && c.Frags.Cached() {
			offs := c.Frags.offsets
			if int(code) >= len(offs)-1 {
				return dst, ErrVTR1InvalidInput
			}
			return append(dst, c.Frags.slab[offs[code]:offs[code+1]]...), nil
		}
		if int(code) >= len(c.Float64Dict) {
			return dst, ErrVTR1InvalidInput
		}
		return vtr1AppendFloat64Field(dst, c.Float64Dict[code], c.BinaryFmt), nil

	case VTR1ColDictBool:
		code := c.Codes[row]
		if code == VTR1NullCode {
			return append(dst, vtr1NullField[:]...), nil
		}
		if c.Frags != nil && c.Frags.Cached() {
			offs := c.Frags.offsets
			if int(code) >= len(offs)-1 {
				return dst, ErrVTR1InvalidInput
			}
			return append(dst, c.Frags.slab[offs[code]:offs[code+1]]...), nil
		}
		if int(code) >= len(c.BoolDict) {
			return dst, ErrVTR1InvalidInput
		}
		return vtr1AppendBoolField(dst, c.BoolDict[code], c.BinaryFmt), nil

	case VTR1ColInt64:
		return vtr1AppendInt64Field(dst, c.Int64s[row], c.BinaryFmt), nil

	case VTR1ColFloat64:
		return vtr1AppendFloat64Field(dst, c.Float64[row], c.BinaryFmt), nil

	case VTR1ColBool:
		return vtr1AppendBoolField(dst, c.Bools[row], c.BinaryFmt), nil
	}
	return dst, ErrVTR1InvalidInput
}

func vtr1AppendBoolField(dst []byte, v, binaryFmt bool) []byte {
	if binaryFmt {
		if v {
			return append(dst, vtr1BoolBinTrue[:]...)
		}
		return append(dst, vtr1BoolBinFalse[:]...)
	}
	if v {
		return append(dst, vtr1BoolTextTrue[:]...)
	}
	return append(dst, vtr1BoolTextFalse[:]...)
}

func vtr1AppendInt64Field(dst []byte, v int64, binaryFmt bool) []byte {
	if binaryFmt {
		var buf [12]byte
		buf[3] = 8
		binary.BigEndian.PutUint64(buf[4:12], uint64(v))
		return append(dst, buf[:]...)
	}
	if uint64(v) < 100 {
		if v < 10 {
			return append(dst, 0, 0, 0, 1, byte('0'+v))
		}
		r := v * 2
		return append(dst, 0, 0, 0, 2, digitPairs[r], digitPairs[r+1])
	}
	u, sign := uint64(v), 0
	if v < 0 {
		u, sign = -u, 1
	}
	n := bits.Len64(u|1) * 1233 >> 12
	if u >= pow10[n] {
		n++
	}
	if n < 1 {
		n = 1
	}
	n += sign
	var buf [24]byte
	buf[3] = byte(n)
	out := buf[4 : 4+n]
	if sign != 0 {
		out[0] = '-'
	}
	i := len(out)
	for u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		u = q
		i -= 2
		out[i], out[i+1] = digitPairs[r], digitPairs[r+1]
	}
	if u >= 10 {
		out[i-2], out[i-1] = digitPairs[u*2], digitPairs[u*2+1]
	} else {
		out[i-1] = byte('0' + u)
	}
	return append(dst, buf[:4+n]...)
}

func vtr1AppendFloat64Field(dst []byte, v float64, binaryFmt bool) []byte {
	if binaryFmt {
		var buf [12]byte
		buf[3] = 8
		binary.BigEndian.PutUint64(buf[4:12], math.Float64bits(v))
		return append(dst, buf[:]...)
	}
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	dst = appendFloat8Text(dst, v)
	n := len(dst) - at - 4
	binary.BigEndian.PutUint32(dst[at:at+4], uint32(n))
	return dst
}
