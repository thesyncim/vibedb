package pgwire

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/thesyncim/vibedb/internal/pginput"
)

// VectoredRowFrameTarget is the coalesced output buffer threshold (128 KiB)
// before VectoredRowBatchEncoder invokes the caller's flush callback.
const VectoredRowFrameTarget = 128 << 10

var (
	// ErrVectoredBatchInvalid reports invalid column counts, lengths, offsets,
	// dictionary codes, or format-code arrays passed to VectoredRowBatchEncoder.
	ErrVectoredBatchInvalid = errors.New("pgwire: invalid vectored row batch")
)

// VectoredColumnKind selects the physical columnar input layout.
type VectoredColumnKind uint8

const (
	VectoredInt64 VectoredColumnKind = iota
	VectoredFloat64
	VectoredBool
	VectoredBytes
	VectoredDict
)

// VectoredColumn describes one typed column vector for a batch of rows.
// When Nulls is non-nil, LSB-first bit r (Nulls[r>>6] & (1 << (r&63))) marks
// row r as SQL NULL.
type VectoredColumn struct {
	Kind    VectoredColumnKind
	Ints    []int64
	Floats  []float64
	Bools   []bool
	Data    []byte
	Offsets []uint32 // len >= rows+1 for VectoredBytes
	Codes   []uint32 // len >= rows for VectoredDict
	Dict    [][]byte // distinct entries indexed by Codes
	Nulls   []uint64 // optional LSB-first NULL bitmap
}

type vectoredPreDict struct {
	data    []byte
	offsets []uint32
	maxLen  int
}

func (p *vectoredPreDict) reset() {
	p.data = p.data[:0]
	if cap(p.offsets) == 0 {
		p.offsets = make([]uint32, 1, 65)
	} else {
		p.offsets = p.offsets[:1]
	}
	p.offsets[0] = 0
	p.maxLen = 0
}

// VectoredRowBatchEncoder encodes columnar batches directly into coalesced
// 128 KiB standard PostgreSQL v3 DataRow ('D') wire buffers for Text, Binary,
// or mixed per-column formats.
//
// Design invariants:
//   - Dictionary columns are length-prefixed and formatted ONCE per batch into
//     reusable slabs; each row emits a single slice copy.
//   - Integer text formatting reuses pgwire's L1 two-digit fastconv.DigitPairs table via
//     appendIntField with a single capacity reservation per row.
//   - Steady-state warm encoding performs zero heap allocations.
//   - Not safe for concurrent use; one encoder serves one stream.
type VectoredRowBatchEncoder struct {
	frame         []byte
	preDict       []vectoredPreDict
	fmtBuf        []byte
	rowsEmitted   int64
	framesFlushed int64
}

// NewVectoredRowBatchEncoder allocates a reusable 128 KiB PG v3 batch encoder.
func NewVectoredRowBatchEncoder() *VectoredRowBatchEncoder {
	return &VectoredRowBatchEncoder{
		frame:  make([]byte, 0, VectoredRowFrameTarget+4096),
		fmtBuf: make([]byte, 0, 64),
	}
}

// Reset clears counters and buffers while retaining all allocated capacities.
func (e *VectoredRowBatchEncoder) Reset() {
	e.frame = e.frame[:0]
	e.fmtBuf = e.fmtBuf[:0]
	e.rowsEmitted = 0
	e.framesFlushed = 0
}

// RowsEmitted returns total DataRow messages emitted since construction or Reset.
func (e *VectoredRowBatchEncoder) RowsEmitted() int64 { return e.rowsEmitted }

// FramesFlushed returns total wire chunks delivered to flush callbacks.
func (e *VectoredRowBatchEncoder) FramesFlushed() int64 { return e.framesFlushed }

// EncodeBatch encodes rows across cols using uniform Text (binaryFormat=false)
// or Binary (binaryFormat=true) PG v3 DataRow format.
func (e *VectoredRowBatchEncoder) EncodeBatch(
	cols []VectoredColumn,
	rows int,
	binaryFormat bool,
	flush func(wire []byte) error,
) error {
	var single [1]int16
	if binaryFormat {
		single[0] = formatBinary
	}
	return e.EncodeBatchFormats(cols, rows, single[:], flush)
}

// EncodeBatchFormats encodes rows using standard PG v3 Bind result format rules:
// empty colFormats = all text, len 1 = uniform format for all columns,
// len == len(cols) = per-column format (0=text, 1=binary).
func (e *VectoredRowBatchEncoder) EncodeBatchFormats(
	cols []VectoredColumn,
	rows int,
	colFormats []int16,
	flush func(wire []byte) error,
) error {
	if rows < 0 || len(cols) == 0 || len(cols) > math.MaxUint16 || flush == nil {
		return ErrVectoredBatchInvalid
	}
	if len(colFormats) != 0 && len(colFormats) != 1 && len(colFormats) != len(cols) {
		return ErrVectoredBatchInvalid
	}
	if rows == 0 {
		return nil
	}

	numCols := len(cols)
	nullWords := (rows + 63) / 64
	if err := validateVectoredCols(cols, rows, nullWords); err != nil {
		return err
	}

	// Ensure reusable per-column pre-formatted dictionary slabs.
	if cap(e.preDict) < numCols {
		e.preDict = make([]vectoredPreDict, numCols)
	} else {
		e.preDict = e.preDict[:numCols]
	}

	// Pre-format every VectoredDict column ONCE per batch and compute the
	// worst-case fixed/dict row byte budget for single-check reservation.
	maxFixedRow := 7 + numCols*4 // 'D' + len32 + colCount16 + null headers
	var varBytesStack [8]int
	varBytesCols := varBytesStack[:0]
	varBytesOverflow := false
	var isBinStack [32]bool
	var isBin []bool
	if numCols <= len(isBinStack) {
		isBin = isBinStack[:numCols]
	} else {
		isBin = make([]bool, numCols)
	}

	for c := range numCols {
		fc := formatText
		if len(colFormats) == 1 {
			fc = int(colFormats[0])
		} else if len(colFormats) == numCols {
			fc = int(colFormats[c])
		}
		if fc != formatText && fc != formatBinary {
			return ErrVectoredBatchInvalid
		}
		isBin[c] = fc == formatBinary

		col := &cols[c]
		switch col.Kind {
		case VectoredInt64:
			if isBin[c] {
				maxFixedRow += 8
			} else {
				maxFixedRow += 20 // max int64 digits including '-'
			}
		case VectoredFloat64:
			if isBin[c] {
				maxFixedRow += 8
			} else {
				maxFixedRow += 32 // generous bound for float8out shortest spelling
			}
		case VectoredBool:
			maxFixedRow += 1
		case VectoredBytes:
			if len(varBytesCols) < len(varBytesStack) {
				varBytesCols = append(varBytesCols, c)
			} else {
				varBytesOverflow = true
			}
		case VectoredDict:
			pd := &e.preDict[c]
			pd.reset()
			for _, entry := range col.Dict {
				var l [4]byte
				binary.BigEndian.PutUint32(l[:], uint32(len(entry)))
				pd.data = append(pd.data, l[:]...)
				pd.data = append(pd.data, entry...)
				if uint64(len(pd.data)) > math.MaxUint32 {
					return ErrVectoredBatchInvalid
				}
				pd.offsets = append(pd.offsets, uint32(len(pd.data)))
				if n := len(entry); n > pd.maxLen {
					pd.maxLen = n
				}
			}
			maxFixedRow += pd.maxLen
		}
	}

	hasVarBytes := len(varBytesCols) > 0 || varBytesOverflow
	frame := e.frame
	pos := len(frame)
	buf := frame[:cap(frame)]
	colCountHi, colCountLo := byte(numCols>>8), byte(numCols)

	for r := range rows {
		if pos >= VectoredRowFrameTarget {
			if err := flush(buf[:pos]); err != nil {
				e.frame = buf[:0]
				return err
			}
			e.framesFlushed++
			pos = 0
		}
		need := maxFixedRow
		if hasVarBytes {
			wBit := uint64(1) << (uint(r) & 63)
			wIdx := r >> 6
			if !varBytesOverflow {
				for _, c := range varBytesCols {
					col := &cols[c]
					if col.Nulls == nil || (col.Nulls[wIdx]&wBit) == 0 {
						s0, s1 := col.Offsets[r], col.Offsets[r+1]
						if s1 < s0 || int(s1) > len(col.Data) {
							e.frame = buf[:0]
							return ErrVectoredBatchInvalid
						}
						need += int(s1 - s0)
					}
				}
			} else {
				for c := range numCols {
					col := &cols[c]
					if col.Kind == VectoredBytes && (col.Nulls == nil || (col.Nulls[wIdx]&wBit) == 0) {
						s0, s1 := col.Offsets[r], col.Offsets[r+1]
						if s1 < s0 || int(s1) > len(col.Data) {
							e.frame = buf[:0]
							return ErrVectoredBatchInvalid
						}
						need += int(s1 - s0)
					}
				}
			}
		}
		if len(buf)-pos < need {
			grow := max(need, VectoredRowFrameTarget)
			grown := make([]byte, pos, pos+grow)
			copy(grown, buf[:pos])
			buf = grown[:cap(grown)]
		}

		msgStart := pos
		buf[pos] = msgDataRow
		buf[pos+5] = colCountHi
		buf[pos+6] = colCountLo
		pos += 7
		wBit := uint64(1) << (uint(r) & 63)
		wIdx := r >> 6

		for c := range numCols {
			col := &cols[c]
			if col.Nulls != nil && (col.Nulls[wIdx]&wBit) != 0 {
				binary.BigEndian.PutUint32(buf[pos:pos+4], 0xffffffff)
				pos += 4
				continue
			}
			switch col.Kind {
			case VectoredInt64:
				v := col.Ints[r]
				if isBin[c] {
					binary.BigEndian.PutUint32(buf[pos:pos+4], 8)
					binary.BigEndian.PutUint64(buf[pos+4:pos+12], uint64(v))
					pos += 12
				} else {
					pos = writeInt64TextAt(buf, pos, v)
				}
			case VectoredFloat64:
				v := col.Floats[r]
				if isBin[c] {
					binary.BigEndian.PutUint32(buf[pos:pos+4], 8)
					binary.BigEndian.PutUint64(buf[pos+4:pos+12], math.Float64bits(v))
					pos += 12
				} else {
					lenPos := pos
					valStart := pos + 4
					out := pginput.AppendFloat8(buf[:valStart], v)
					if cap(out) != cap(buf) {
						buf = out[:cap(out)]
					}
					pos = len(out)
					binary.BigEndian.PutUint32(buf[lenPos:lenPos+4], uint32(pos-valStart))
				}
			case VectoredBool:
				binary.BigEndian.PutUint32(buf[pos:pos+4], 1)
				if isBin[c] {
					if col.Bools[r] {
						buf[pos+4] = 1
					} else {
						buf[pos+4] = 0
					}
				} else {
					if col.Bools[r] {
						buf[pos+4] = 't'
					} else {
						buf[pos+4] = 'f'
					}
				}
				pos += 5
			case VectoredBytes:
				s0 := col.Offsets[r]
				s1 := col.Offsets[r+1]
				if s1 < s0 || int(s1) > len(col.Data) {
					e.frame = buf[:0]
					return ErrVectoredBatchInvalid
				}
				raw := col.Data[s0:s1]
				binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(raw)))
				pos += 4
				pos += copy(buf[pos:], raw)
			case VectoredDict:
				code := col.Codes[r]
				pd := &e.preDict[c]
				if len(pd.offsets) == 0 || code >= uint32(len(pd.offsets)-1) {
					e.frame = buf[:0]
					return ErrVectoredBatchInvalid
				}
				pos += copy(buf[pos:], pd.data[pd.offsets[code]:pd.offsets[code+1]])
			}
		}
		binary.BigEndian.PutUint32(buf[msgStart+1:msgStart+5], uint32(pos-msgStart-1))
		e.rowsEmitted++
	}

	if pos > 0 {
		if err := flush(buf[:pos]); err != nil {
			e.frame = buf[:0]
			return err
		}
		e.framesFlushed++
		pos = 0
	}
	e.frame = buf[:pos]
	return nil
}

func vectoredIsNull(nulls []uint64, row int) bool {
	return nulls != nil && (nulls[row>>6]&(uint64(1)<<(uint(row)&63))) != 0
}

func validateVectoredCols(cols []VectoredColumn, rows, nullWords int) error {
	for i := range cols {
		c := &cols[i]
		if c.Nulls != nil && len(c.Nulls) < nullWords {
			return ErrVectoredBatchInvalid
		}
		switch c.Kind {
		case VectoredInt64:
			if len(c.Ints) < rows {
				return ErrVectoredBatchInvalid
			}
		case VectoredFloat64:
			if len(c.Floats) < rows {
				return ErrVectoredBatchInvalid
			}
		case VectoredBool:
			if len(c.Bools) < rows {
				return ErrVectoredBatchInvalid
			}
		case VectoredBytes:
			if len(c.Offsets) < rows+1 {
				return ErrVectoredBatchInvalid
			}
		case VectoredDict:
			if len(c.Codes) < rows {
				return ErrVectoredBatchInvalid
			}
		default:
			return ErrVectoredBatchInvalid
		}
	}
	return nil
}
