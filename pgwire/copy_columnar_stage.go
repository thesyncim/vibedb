package pgwire

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"

	"github.com/thesyncim/vibejson/x/byteview"
)

// CopyStageBatchRows is the default row capacity per column-major slab emitted
// by CopyColumnarStage.
const CopyStageBatchRows = 4096

// CopyStageFormat selects the PostgreSQL COPY wire encoding decoded by
// CopyColumnarStage.
type CopyStageFormat uint8

const (
	CopyStageText CopyStageFormat = iota
	CopyStageCSV
	CopyStageBinary
)

// CopyStageColumnKind identifies the physical slab layout for one column.
type CopyStageColumnKind uint8

const (
	CopyStageInt64 CopyStageColumnKind = iota
	CopyStageFloat64
	CopyStageBool
	CopyStageBytes
)

// CopyStageColumnSpec describes the typed column slab and binary wire decoding
// rule for one COPY target column.
type CopyStageColumnSpec struct {
	Kind    CopyStageColumnKind
	IntBits uint8 // 16, 32, or 64 (0 defaults to 64) for CopyStageInt64
	binKind copyBinaryKind
}

func CopyStageColInt64(bits uint8) CopyStageColumnSpec {
	k := copyBinInt8
	if bits == 16 {
		k = copyBinInt2
	} else if bits == 32 {
		k = copyBinInt4
	} else {
		bits = 64
	}
	return CopyStageColumnSpec{Kind: CopyStageInt64, IntBits: bits, binKind: k}
}

func CopyStageColFloat64() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageFloat64, binKind: copyBinFloat8}
}
func CopyStageColFloat32() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageFloat64, binKind: copyBinFloat4}
}
func CopyStageColFloatAny() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageFloat64, binKind: copyBinFloatAny}
}
func CopyStageColBool() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageBool, binKind: copyBinBool}
}
func CopyStageColText() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageBytes, binKind: copyBinText}
}
func CopyStageColBytea() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageBytes, binKind: copyBinBytea}
}
func CopyStageColUUID() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageBytes, binKind: copyBinUUID}
}
func CopyStageColDate() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageBytes, binKind: copyBinDate}
}
func CopyStageColTimestamp() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageBytes, binKind: copyBinTimestamp}
}
func CopyStageColTimestamptz() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageBytes, binKind: copyBinTimestamptz}
}
func CopyStageColJSON() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageBytes, binKind: copyBinJSON}
}
func CopyStageColJSONB() CopyStageColumnSpec {
	return CopyStageColumnSpec{Kind: CopyStageBytes, binKind: copyBinJSONB}
}

// CopyStageOptions configures CopyColumnarStage decoding.
type CopyStageOptions struct {
	Format    CopyStageFormat
	Delimiter byte   // default '\t' for TEXT, ',' for CSV
	Quote     byte   // default '"' for CSV
	Escape    byte   // default '"' for CSV
	NullStr   string // default `\N` for TEXT, "" for CSV
	NullSet   bool   // distinguishes explicit empty NullStr from default
	Header    bool
	BatchRows int // default CopyStageBatchRows
}

func (opts *CopyStageOptions) setDefaults() {
	if opts.BatchRows <= 0 {
		opts.BatchRows = CopyStageBatchRows
	}
	if opts.Format != CopyStageBinary {
		if opts.Delimiter == 0 {
			if opts.Format == CopyStageCSV {
				opts.Delimiter = ','
			} else {
				opts.Delimiter = '\t'
			}
		}
		if opts.Format == CopyStageCSV {
			if opts.Quote == 0 {
				opts.Quote = '"'
			}
			if opts.Escape == 0 {
				opts.Escape = opts.Quote
			}
		}
		if !opts.NullSet {
			if opts.Format == CopyStageText {
				opts.NullStr = `\N`
			} else {
				opts.NullStr = ""
			}
		}
	}
}

// CopyColumnSlab holds one column's values for up to BatchRows rows in
// contiguous column-major layout. Bit r in Nulls is 1 when row r is NULL.
// Slices remain valid only during the synchronous onBatch callback invocation;
// callers retaining values across batches must copy them.
type CopyColumnSlab struct {
	Kind      CopyStageColumnKind
	Ints      []int64
	Floats    []float64
	Bools     []bool
	Data      []byte
	Offsets   []uint32
	Nulls     []uint64
	NullCount int
}

// IsNull reports whether row is NULL.
func (c *CopyColumnSlab) IsNull(row int) bool {
	return (c.Nulls[row>>6] & (uint64(1) << (uint(row) & 63))) != 0
}

// BytesAt returns the flat arena slice for a non-null CopyStageBytes row.
func (c *CopyColumnSlab) BytesAt(row int) []byte {
	return c.Data[c.Offsets[row]:c.Offsets[row+1]]
}

func (c *CopyColumnSlab) setNull(row int) {
	c.Nulls[row>>6] |= uint64(1) << (uint(row) & 63)
	c.NullCount++
}

func (c *CopyColumnSlab) reset(capRows int) {
	c.NullCount = 0
	clear(c.Nulls)
	switch c.Kind {
	case CopyStageInt64:
		c.Ints = c.Ints[:capRows]
	case CopyStageFloat64:
		c.Floats = c.Floats[:capRows]
	case CopyStageBool:
		c.Bools = c.Bools[:capRows]
	case CopyStageBytes:
		c.Data = c.Data[:0]
		c.Offsets = c.Offsets[:1]
		c.Offsets[0] = 0
	}
}

// CopyColumnarStage decodes PostgreSQL COPY TEXT, CSV, or BINARY streams in a
// single pass directly into pre-allocated column-major slabs, eliminating
// per-row []any slices, JSON tape building, and row-to-column transposition.
//
// Invariants and thread-safety:
//   - Not safe for concurrent use; one stage serves one COPY stream.
//   - On warm batches (steady-state sizes within slab capacities), Feed and
//     Finish perform zero heap allocations.
//   - Every framing, column-count, width, syntax, null-bit, and offset check
//     fails closed with a PostgreSQL-compatible error.
type CopyColumnarStage struct {
	specs     []CopyStageColumnSpec
	slabs     []CopyColumnSlab
	batchRows int
	opts      CopyStageOptions

	rowsInBatch   int
	totalRows     int64
	lineNum       int64
	headerSkipped bool
	headerDone    bool // binary header consumed
	eofSeen       bool // \. or binary -1 trailer observed

	pending      []byte
	fieldScratch []byte
}

// NewCopyColumnarStage allocates a reusable columnar COPY staging decoder.
func NewCopyColumnarStage(specs []CopyStageColumnSpec, opts CopyStageOptions) (*CopyColumnarStage, error) {
	if len(specs) == 0 {
		return nil, newError(sqlstateSyntaxError, "COPY columnar stage requires at least one column")
	}
	if opts.Format == CopyStageBinary && opts.Header {
		return nil, newError(sqlstateFeatureNotSupported, "COPY HEADER is not supported in binary format")
	}
	opts.setDefaults()

	copiedSpecs := make([]CopyStageColumnSpec, len(specs))
	slabs := make([]CopyColumnSlab, len(specs))
	nullWords := (opts.BatchRows + 63) / 64
	for i, sp := range specs {
		if sp.Kind == CopyStageInt64 && sp.IntBits == 0 {
			sp.IntBits = 64
			if sp.binKind == 0 {
				sp.binKind = copyBinInt8
			}
		}
		if sp.Kind == CopyStageFloat64 && sp.binKind == 0 {
			sp.binKind = copyBinFloat8
		}
		if sp.Kind == CopyStageBool && sp.binKind == 0 {
			sp.binKind = copyBinBool
		}
		copiedSpecs[i] = sp
		slab := CopyColumnSlab{
			Kind:  sp.Kind,
			Nulls: make([]uint64, nullWords),
		}
		switch sp.Kind {
		case CopyStageInt64:
			slab.Ints = make([]int64, opts.BatchRows)
		case CopyStageFloat64:
			slab.Floats = make([]float64, opts.BatchRows)
		case CopyStageBool:
			slab.Bools = make([]bool, opts.BatchRows)
		case CopyStageBytes:
			slab.Data = make([]byte, 0, opts.BatchRows*24)
			slab.Offsets = make([]uint32, 1, opts.BatchRows+1)
			slab.Offsets[0] = 0
		}
		slabs[i] = slab
	}
	return &CopyColumnarStage{
		specs:        copiedSpecs,
		slabs:        slabs,
		batchRows:    opts.BatchRows,
		opts:         opts,
		pending:      make([]byte, 0, 4096),
		fieldScratch: make([]byte, 0, 256),
	}, nil
}

// Reset clears stream and batch state while retaining all slab capacities.
func (s *CopyColumnarStage) Reset() {
	s.rowsInBatch = 0
	s.totalRows = 0
	s.lineNum = 0
	s.headerSkipped = false
	s.headerDone = false
	s.eofSeen = false
	s.pending = s.pending[:0]
	s.fieldScratch = s.fieldScratch[:0]
	for i := range s.slabs {
		s.slabs[i].reset(s.batchRows)
	}
}

// RowsDecoded returns the total number of rows emitted across flushed batches.
func (s *CopyColumnarStage) RowsDecoded() int64 { return s.totalRows }

// Feed decodes chunk directly into column slabs, invoking onBatch whenever
// BatchRows rows accumulate and immediately resetting slabs for reuse.
func (s *CopyColumnarStage) Feed(chunk []byte, onBatch func(cols []CopyColumnSlab, rows int) error) error {
	if len(chunk) == 0 {
		return nil
	}
	if s.opts.Format == CopyStageBinary {
		return s.feedBinaryFast(chunk, onBatch)
	}
	if s.eofSeen {
		return nil
	}
	if s.opts.Format == CopyStageText {
		return s.feedTextFast(chunk, onBatch)
	}
	return s.feedCSVFast(chunk, onBatch)
}

// Finish completes the COPY stream, validating binary framing or unterminated
// records and flushing any partial trailing batch.
func (s *CopyColumnarStage) Finish(onBatch func(cols []CopyColumnSlab, rows int) error) error {
	if s.opts.Format == CopyStageBinary {
		if !s.headerDone {
			return newError(sqlstateCopyDataException, "unexpected EOF in COPY binary header")
		}
		if !s.eofSeen {
			return newError(sqlstateCopyDataException, "unexpected EOF in COPY binary data (missing end-of-data trailer)")
		}
		if len(s.pending) != 0 {
			return newError(sqlstateCopyDataException, "truncated tuple in COPY binary data")
		}
	} else if !s.eofSeen && len(s.pending) > 0 {
		s.pending = append(s.pending, '\n')
		var err error
		if s.opts.Format == CopyStageCSV {
			err = s.feedCSVFast(nil, onBatch)
			if err == nil && len(s.pending) > 0 {
				s.pending = s.pending[:0]
				return newError(sqlstateCopyDataException, "invalid CSV line: unterminated quoted field")
			}
		} else {
			err = s.feedTextFast(nil, onBatch)
		}
		if err != nil {
			return err
		}
	}
	return s.flushBatch(onBatch)
}

func (s *CopyColumnarStage) flushBatch(onBatch func(cols []CopyColumnSlab, rows int) error) error {
	rows := s.rowsInBatch
	if rows == 0 {
		return nil
	}
	if onBatch != nil {
		if err := onBatch(s.slabs, rows); err != nil {
			return err
		}
	}
	s.totalRows += int64(rows)
	s.rowsInBatch = 0
	for i := range s.slabs {
		s.slabs[i].reset(s.batchRows)
	}
	return nil
}

func (s *CopyColumnarStage) rollbackPartialRow(row, colsWritten int) {
	word := row >> 6
	bit := uint64(1) << (uint(row) & 63)
	for c := range colsWritten {
		slab := &s.slabs[c]
		if (slab.Nulls[word] & bit) != 0 {
			slab.Nulls[word] &^= bit
			slab.NullCount--
		}
		if slab.Kind == CopyStageBytes {
			slab.Offsets = slab.Offsets[:row+1]
			slab.Data = slab.Data[:slab.Offsets[row]]
		}
	}
}

type copyTextErrKind uint8

const (
	copyTextErrNone copyTextErrKind = iota
	copyTextErrIntSyntax
	copyTextErrIntRange
	copyTextErrFloatSyntax
	copyTextErrFloatRange
	copyTextErrBoolSyntax
	copyTextErrArenaOverflow
)

func copyTextParseErr(kind copyTextErrKind, lineNum int64) error {
	switch kind {
	case copyTextErrIntSyntax:
		return newError(sqlstateInvalidTextRepresentation, fmt.Sprintf("invalid input syntax for type integer at line %d", lineNum))
	case copyTextErrIntRange:
		return newError(sqlstateNumericValueOutOfRange, fmt.Sprintf("integer out of range at line %d", lineNum))
	case copyTextErrFloatSyntax:
		return newError(sqlstateInvalidTextRepresentation, fmt.Sprintf("invalid input syntax for type double precision at line %d", lineNum))
	case copyTextErrFloatRange:
		return newError(sqlstateNumericValueOutOfRange, fmt.Sprintf("non-finite float value at line %d", lineNum))
	case copyTextErrBoolSyntax:
		return newError(sqlstateInvalidTextRepresentation, fmt.Sprintf("invalid input syntax for type boolean at line %d", lineNum))
	default:
		return newError(sqlstateProgramLimitExceeded, "COPY column byte arena exceeds 4 GiB")
	}
}

func compactPending(pending *[]byte, usingPending bool, body []byte, consumed int) {
	if usingPending {
		if consumed == len(*pending) {
			*pending = (*pending)[:0]
		} else if consumed > 0 {
			rem := copy(*pending, (*pending)[consumed:])
			*pending = (*pending)[:rem]
		}
	} else if consumed < len(body) {
		*pending = append((*pending)[:0], body[consumed:]...)
	}
}

func (s *CopyColumnarStage) prepareChunkBuf(chunk []byte) ([]byte, bool) {
	if len(s.pending) > 0 {
		s.pending = append(s.pending, chunk...)
		return s.pending, true
	}
	return chunk, false
}

func (s *CopyColumnarStage) compactPendingBuf(usingPending bool, chunk []byte, consumed int) {
	compactPending(&s.pending, usingPending, chunk, consumed)
}

func (s *CopyColumnarStage) storeUnescapedScalar(colIdx, row int, raw []byte, arenaSafe bool) copyTextErrKind {
	slab := &s.slabs[colIdx]
	switch slab.Kind {
	case CopyStageInt64:
		v, ok := parseInt64SWAR(raw)
		if !ok {
			return copyTextErrIntSyntax
		}
		if !copyStageIntFits(v, s.specs[colIdx].IntBits) {
			return copyTextErrIntRange
		}
		slab.Ints[row] = v
	case CopyStageFloat64:
		v, ok := parseFloat64Fast(raw)
		if !ok {
			return copyTextErrFloatSyntax
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return copyTextErrFloatRange
		}
		slab.Floats[row] = v
	case CopyStageBool:
		if len(raw) == 1 && (raw[0] == 't' || raw[0] == 'f') {
			slab.Bools[row] = raw[0] == 't'
		} else if len(raw) == 4 && binary.LittleEndian.Uint32(raw) == uint32('t')|uint32('r')<<8|uint32('u')<<16|uint32('e')<<24 {
			slab.Bools[row] = true
		} else if len(raw) == 5 && binary.LittleEndian.Uint32(raw) == uint32('f')|uint32('a')<<8|uint32('l')<<16|uint32('s')<<24 && raw[4] == 'e' {
			slab.Bools[row] = false
		} else {
			b, ok := parseCopyBool(raw)
			if !ok {
				return copyTextErrBoolSyntax
			}
			slab.Bools[row] = b
		}
	default:
		if !arenaSafe && uint64(len(slab.Data))+uint64(len(raw)) > math.MaxUint32 {
			return copyTextErrArenaOverflow
		}
		slab.Data = append(slab.Data, raw...)
		slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
	}
	return 0
}

func (s *CopyColumnarStage) feedTextFast(chunk []byte, onBatch func(cols []CopyColumnSlab, rows int) error) error {
	buf, usingPending := s.prepareChunkBuf(chunk)
	delim := s.opts.Delimiter
	nullStr := s.opts.NullStr
	nullIsDefault := len(nullStr) == 2 && nullStr[0] == '\\' && nullStr[1] == 'N'
	slabs := s.slabs
	numCols := len(s.specs)
	batchRows := s.batchRows
	n := len(buf)
	consumed := 0

	delimMask := uint64(delim) * swarMask01
	bsMask := uint64('\\') * swarMask01
	nlMask := uint64('\n') * swarMask01

	// wordMask retains unconsumed delimiter/escape/newline match bits from the
	// 8-byte word loaded at wordPos so short fields avoid reloading the same word.
	var wordMask uint64
	var wordPos int
	i := 0

	arenaSafe := true
	for c := range slabs {
		if slabs[c].Kind == CopyStageBytes && uint64(len(slabs[c].Data))+uint64(n) > math.MaxUint32 {
			arenaSafe = false
			break
		}
	}

	if s.opts.Header && !s.headerSkipped {
		nl := swarFindTextNewline(buf[consumed:])
		if nl < 0 {
			goto doneText
		}
		line := buf[consumed : consumed+nl]
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		s.lineNum++
		if len(line) == 2 && line[0] == '\\' && line[1] == '.' {
			s.eofSeen = true
			s.pending = s.pending[:0]
			return nil
		}
		s.headerSkipped = true
		consumed += nl + 1
		i = consumed
	}

	for consumed < n {
		if buf[consumed] == '\\' && n-consumed >= 2 && buf[consumed+1] == '.' {
			if n-consumed == 2 || (n-consumed == 3 && buf[consumed+2] == '\r') {
				break
			}
			if buf[consumed+2] == '\n' || (buf[consumed+2] == '\r' && buf[consumed+3] == '\n') {
				s.lineNum++
				s.eofSeen = true
				s.pending = s.pending[:0]
				return nil
			}
		}

		rowStart := consumed
		start := consumed
		colIdx := 0
		hasBackslash := false
		row := s.rowsInBatch
		complete := false

		for {
			var pos int
			if wordMask != 0 {
				off := bits.TrailingZeros64(wordMask) >> 3
				wordMask &= wordMask - 1
				pos = wordPos + off
			} else {
				found := false
				for n-i >= 8 {
					w := binary.LittleEndian.Uint64(buf[i : i+8])
					xd := w ^ delimMask
					xb := w ^ bsMask
					xn := w ^ nlMask
					m := ^((((xd&swarMask7F)+swarMask7F)|xd)&
						(((xb&swarMask7F)+swarMask7F)|xb)&
						(((xn&swarMask7F)+swarMask7F)|xn) | swarMask7F)
					if m != 0 {
						off := bits.TrailingZeros64(m) >> 3
						wordPos = i
						wordMask = m & (m - 1)
						pos = i + off
						i += 8
						found = true
						break
					}
					i += 8
				}
				if !found {
					for i < n && buf[i] != delim && buf[i] != '\\' && buf[i] != '\n' {
						i++
					}
					if i >= n {
						break
					}
					pos = i
					i++
				}
			}

			c := buf[pos]
			if c == '\\' {
				if pos+1 >= n || (buf[pos+1] == '\r' && pos+2 >= n) {
					break
				}
				if buf[pos+1] == '\n' || (buf[pos+1] == '\r' && buf[pos+2] == '\n') {
					s.lineNum++
					s.pending = s.pending[:0]
					return newError(sqlstateCopyDataException, "invalid TEXT line: trailing backslash at end of line")
				}
				hasBackslash = true
				skip := pos + 2
				if wordMask != 0 {
					off2 := skip - wordPos
					if off2 >= 8 {
						wordMask = 0
						i = skip
					} else {
						wordMask &= ^((uint64(1) << uint(off2*8)) - 1)
					}
				} else if skip > i {
					i = skip
				}
				continue
			}

			var fieldEnd int
			isEOL := c == '\n'
			if isEOL {
				fieldEnd = pos
				if fieldEnd > start && buf[fieldEnd-1] == '\r' {
					fieldEnd--
				}
				s.lineNum++
				if colIdx != numCols-1 {
					s.pending = s.pending[:0]
					return newError(sqlstateCopyDataException, fmt.Sprintf("missing or extra data for columns at line %d: got %d, expected %d", s.lineNum, colIdx+1, numCols))
				}
			} else {
				if colIdx >= numCols {
					s.lineNum++
					s.pending = s.pending[:0]
					return newError(sqlstateCopyDataException, fmt.Sprintf("extra data after last expected column at line %d", s.lineNum))
				}
				fieldEnd = pos
			}

			raw := buf[start:fieldEnd]
			if !hasBackslash {
				slab := &slabs[colIdx]
				if !nullIsDefault && len(raw) == len(nullStr) && byteview.String(raw) == nullStr {
					slab.setNull(row)
					if slab.Kind == CopyStageBytes {
						slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
					}
				} else if ek := s.storeUnescapedScalar(colIdx, row, raw, arenaSafe); ek != 0 {
					s.pending = s.pending[:0]
					return copyTextParseErr(ek, s.lineNum)
				}
			} else {
				if err := s.storeTextField(colIdx, row, raw, true, nullStr, true); err != nil {
					s.pending = s.pending[:0]
					return err
				}
				hasBackslash = false
			}

			if isEOL {
				consumed = pos + 1
				complete = true
				break
			}
			colIdx++
			start = pos + 1
		}

		if !complete {
			s.rollbackPartialRow(row, colIdx)
			consumed = rowStart
			break
		}
		s.rowsInBatch = row + 1
		if s.rowsInBatch >= batchRows {
			if err := s.flushBatch(onBatch); err != nil {
				s.pending = s.pending[:0]
				return err
			}
		}
	}

doneText:
	s.compactPendingBuf(usingPending, chunk, consumed)
	return nil
}
