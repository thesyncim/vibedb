package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (s *CopyColumnarStage) feedCSVFast(chunk []byte, onBatch func(cols []CopyColumnSlab, rows int) error) error {
	var buf []byte
	usingPending := len(s.pending) > 0
	if usingPending {
		s.pending = append(s.pending, chunk...)
		buf = s.pending
	} else {
		buf = chunk
	}
	delim := s.opts.Delimiter
	quote := s.opts.Quote
	escape := s.opts.Escape
	nullStr := s.opts.NullStr
	nullIsEmpty := len(nullStr) == 0
	slabs := s.slabs
	specs := s.specs
	numCols := len(specs)
	batchRows := s.batchRows
	n := len(buf)
	consumed := 0

	delimMask := uint64(delim) * swarMask01
	quoteMask := uint64(quote) * swarMask01
	nlMask := uint64('\n') * swarMask01
	escMask := uint64(escape) * swarMask01
	sameEsc := escape == quote

	arenaSafe := true
	for c := range slabs {
		if slabs[c].Kind == CopyStageBytes && uint64(len(slabs[c].Data))+uint64(n) > math.MaxUint32 {
			arenaSafe = false
			break
		}
	}

	// wordMask retains unconsumed delimiter/quote/newline match bits from the
	// 8-byte word loaded at wordPos so short unquoted fields avoid reloading.
	var wordMask uint64
	var wordPos int
	i := 0

	if s.opts.Header && !s.headerSkipped {
		nl := swarFindCSVRecord(buf[consumed:], delim, quote, escape)
		if nl < 0 {
			goto doneCSV
		}
		s.lineNum++
		s.headerSkipped = true
		consumed += nl + 1
		i = consumed
	}

	for consumed < n {

		rowStart := consumed
		pos := consumed
		colIdx := 0
		row := s.rowsInBatch
		complete := false

		for {
			if colIdx >= numCols {
				s.lineNum++
				s.pending = s.pending[:0]
				return newError(sqlstateCopyDataException, fmt.Sprintf("extra data after last expected column at line %d", s.lineNum))
			}
			if pos >= n {
				break
			}
			if buf[pos] == quote {
				pos++
				start := pos
				needScratch := false
				closed := false
				s.fieldScratch = s.fieldScratch[:0]
				for pos < n {
					chunkStart := pos
					for n-pos >= 8 {
						w := binary.LittleEndian.Uint64(buf[pos : pos+8])
						xq := w ^ quoteMask
						m := (xq - swarMask01) &^ xq
						if !sameEsc {
							xe := w ^ escMask
							m |= (xe - swarMask01) &^ xe
						}
						if m &= swarMask80; m != 0 {
							pos += bits.TrailingZeros64(m) >> 3
							break
						}
						pos += 8
					}
					if needScratch && pos > chunkStart {
						s.fieldScratch = append(s.fieldScratch, buf[chunkStart:pos]...)
					}
					if pos >= n {
						break
					}
					c := buf[pos]
					if c == escape {
						if sameEsc {
							if pos+1 >= n {
								// Ambiguous quote at chunk end: wait for more bytes or Finish.
								break
							}
							if buf[pos+1] == quote {
								if !needScratch {
									s.fieldScratch = append(s.fieldScratch[:0], buf[start:pos]...)
									needScratch = true
								}
								s.fieldScratch = append(s.fieldScratch, quote)
								pos += 2
								continue
							}
							closed = true
							if !needScratch {
								if err := s.storeTextField(colIdx, row, buf[start:pos], false, nullStr, false); err != nil {
									s.pending = s.pending[:0]
									return err
								}
								pos++
								goto afterCSVQuoted
							}
							pos++
							break
						}
						if pos+1 >= n {
							break
						}
						if !needScratch {
							s.fieldScratch = append(s.fieldScratch[:0], buf[start:pos]...)
							needScratch = true
						}
						s.fieldScratch = append(s.fieldScratch, buf[pos+1])
						pos += 2
						continue
					}
					if c == quote {
						closed = true
						if !needScratch {
							if err := s.storeTextField(colIdx, row, buf[start:pos], false, nullStr, false); err != nil {
								s.pending = s.pending[:0]
								return err
							}
							pos++
							goto afterCSVQuoted
						}
						pos++
						break
					}
					if needScratch {
						s.fieldScratch = append(s.fieldScratch, c)
					}
					pos++
				}
				if !closed {
					break
				}
				if err := s.storeTextField(colIdx, row, s.fieldScratch, false, nullStr, false); err != nil {
					s.pending = s.pending[:0]
					return err
				}
			afterCSVQuoted:
				colIdx++
				if pos >= n {
					break
				}
				if buf[pos] == '\r' {
					if pos+1 >= n {
						break
					}
					if buf[pos+1] == '\n' {
						s.lineNum++
						if colIdx != numCols {
							s.pending = s.pending[:0]
							return newError(sqlstateCopyDataException, fmt.Sprintf("missing data for columns at line %d: got %d, expected %d", s.lineNum, colIdx, numCols))
						}
						consumed = pos + 2
						i = consumed
						wordMask = 0
						complete = true
						break
					}
				}
				if buf[pos] == '\n' {
					s.lineNum++
					if colIdx != numCols {
						s.pending = s.pending[:0]
						return newError(sqlstateCopyDataException, fmt.Sprintf("missing data for columns at line %d: got %d, expected %d", s.lineNum, colIdx, numCols))
					}
					consumed = pos + 1
					i = consumed
					wordMask = 0
					complete = true
					break
				}
				if buf[pos] != delim {
					s.pending = s.pending[:0]
					return newError(sqlstateCopyDataException, "invalid CSV line: unexpected trailing character after quoted field")
				}
				pos++
				if wordMask != 0 {
					off2 := pos - wordPos
					if off2 >= 8 || off2 < 0 {
						wordMask = 0
						i = pos
					} else {
						wordMask &= ^((uint64(1) << uint(off2*8)) - 1)
					}
				} else {
					i = pos
				}
				continue
			}

			// Unquoted field: carry-free 8-byte SWAR scan retaining wordMask across short fields.
			start := pos
			var endPos int
			if wordMask != 0 {
				off := bits.TrailingZeros64(wordMask) >> 3
				wordMask &= wordMask - 1
				endPos = wordPos + off
			} else {
				found := false
				for n-i >= 8 {
					w := binary.LittleEndian.Uint64(buf[i : i+8])
					xd := w ^ delimMask
					xq := w ^ quoteMask
					xn := w ^ nlMask
					m := ^((((xd&swarMask7F)+swarMask7F)|xd)&
						(((xq&swarMask7F)+swarMask7F)|xq)&
						(((xn&swarMask7F)+swarMask7F)|xn) | swarMask7F)
					if m != 0 {
						off := bits.TrailingZeros64(m) >> 3
						wordPos = i
						wordMask = m & (m - 1)
						endPos = i + off
						i += 8
						found = true
						break
					}
					i += 8
				}
				if !found {
					for i < n && buf[i] != delim && buf[i] != quote && buf[i] != '\n' {
						i++
					}
					if i >= n {
						break
					}
					endPos = i
					i++
				}
			}

			c := buf[endPos]
			if c == quote {
				s.pending = s.pending[:0]
				return newError(sqlstateCopyDataException, "invalid CSV line: unescaped quote in unquoted field")
			}

			isEOL := c == '\n'
			fieldEnd := endPos
			if isEOL {
				if fieldEnd > start && buf[fieldEnd-1] == '\r' {
					fieldEnd--
				}
				s.lineNum++
				if colIdx == 0 && fieldEnd == rowStart && numCols != 1 {
					s.pending = s.pending[:0]
					return newError(sqlstateCopyDataException, fmt.Sprintf("missing data for columns at line %d", s.lineNum))
				}
			}

			raw := buf[start:fieldEnd]
			slab := &slabs[colIdx]
			if (nullIsEmpty && len(raw) == 0) || (!nullIsEmpty && len(raw) == len(nullStr) && byteview.String(raw) == nullStr) {
				slab.setNull(row)
				if slab.Kind == CopyStageBytes {
					slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
				}
			} else {
				switch slab.Kind {
				case CopyStageInt64:
					v, ok := parseInt64SWAR(raw)
					if !ok {
						s.pending = s.pending[:0]
						return copyTextParseErr(copyTextErrIntSyntax, s.lineNum)
					}
					if !copyStageIntFits(v, specs[colIdx].IntBits) {
						s.pending = s.pending[:0]
						return copyTextParseErr(copyTextErrIntRange, s.lineNum)
					}
					slab.Ints[row] = v
				case CopyStageFloat64:
					v, ok := parseFloat64Fast(raw)
					if !ok {
						s.pending = s.pending[:0]
						return copyTextParseErr(copyTextErrFloatSyntax, s.lineNum)
					}
					if math.IsNaN(v) || math.IsInf(v, 0) {
						s.pending = s.pending[:0]
						return copyTextParseErr(copyTextErrFloatRange, s.lineNum)
					}
					slab.Floats[row] = v
				case CopyStageBool:
					if len(raw) == 4 && binary.LittleEndian.Uint32(raw) == uint32('t')|uint32('r')<<8|uint32('u')<<16|uint32('e')<<24 {
						slab.Bools[row] = true
					} else if len(raw) == 5 && binary.LittleEndian.Uint32(raw) == uint32('f')|uint32('a')<<8|uint32('l')<<16|uint32('s')<<24 && raw[4] == 'e' {
						slab.Bools[row] = false
					} else if len(raw) == 1 && raw[0] == 't' {
						slab.Bools[row] = true
					} else if len(raw) == 1 && raw[0] == 'f' {
						slab.Bools[row] = false
					} else {
						b, ok := parseCopyBool(raw)
						if !ok {
							s.pending = s.pending[:0]
							return copyTextParseErr(copyTextErrBoolSyntax, s.lineNum)
						}
						slab.Bools[row] = b
					}
				default:
					if !arenaSafe && uint64(len(slab.Data))+uint64(len(raw)) > math.MaxUint32 {
						s.pending = s.pending[:0]
						return copyTextParseErr(copyTextErrArenaOverflow, s.lineNum)
					}
					slab.Data = append(slab.Data, raw...)
					slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
				}
			}

			colIdx++
			if isEOL {
				if colIdx != numCols {
					s.pending = s.pending[:0]
					return newError(sqlstateCopyDataException, fmt.Sprintf("missing data for columns at line %d: got %d, expected %d", s.lineNum, colIdx, numCols))
				}
				consumed = endPos + 1
				complete = true
				break
			}
			pos = endPos + 1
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

doneCSV:
	if usingPending {
		if consumed == len(s.pending) {
			s.pending = s.pending[:0]
		} else if consumed > 0 {
			rem := copy(s.pending, s.pending[consumed:])
			s.pending = s.pending[:rem]
		}
	} else if consumed < len(chunk) {
		s.pending = append(s.pending[:0], chunk[consumed:]...)
	}
	return nil
}

func (s *CopyColumnarStage) decodeCSVLineInto(line []byte, row int) error {
	delim := s.opts.Delimiter
	quote := s.opts.Quote
	escape := s.opts.Escape
	nullStr := s.opts.NullStr
	numCols := len(s.specs)
	n := len(line)
	if n == 0 {
		if numCols != 1 {
			return newError(sqlstateCopyDataException, fmt.Sprintf("missing data for columns at line %d", s.lineNum))
		}
		return s.storeTextField(0, row, nil, false, nullStr, true)
	}
	colIdx := 0
	i := 0
	for {
		if colIdx >= numCols {
			return newError(sqlstateCopyDataException, fmt.Sprintf("extra data after last expected column at line %d", s.lineNum))
		}
		if i < n && line[i] == quote {
			i++
			start := i
			needScratch := false
			closed := false
			s.fieldScratch = s.fieldScratch[:0]
			for i < n {
				chunkStart := i
				for n-i >= 8 {
					w := binary.LittleEndian.Uint64(line[i : i+8])
					m := swarMatchByte(w, quote)
					if escape != quote {
						m |= swarMatchByte(w, escape)
					}
					if m != 0 {
						i += bits.TrailingZeros64(m) >> 3
						break
					}
					i += 8
				}
				if needScratch && i > chunkStart {
					s.fieldScratch = append(s.fieldScratch, line[chunkStart:i]...)
				}
				if i >= n {
					break
				}
				c := line[i]
				if c == escape {
					if escape == quote {
						if i+1 < n && line[i+1] == quote {
							if !needScratch {
								s.fieldScratch = append(s.fieldScratch[:0], line[start:i]...)
								needScratch = true
							}
							s.fieldScratch = append(s.fieldScratch, quote)
							i += 2
							continue
						}
						closed = true
						if !needScratch {
							startSlice := line[start:i]
							i++
							if err := s.storeTextField(colIdx, row, startSlice, false, nullStr, false); err != nil {
								return err
							}
							goto afterQuoted
						}
						i++
						break
					}
					if i+1 >= n {
						return newError(sqlstateCopyDataException, "invalid CSV line: trailing escape character")
					}
					if !needScratch {
						s.fieldScratch = append(s.fieldScratch[:0], line[start:i]...)
						needScratch = true
					}
					s.fieldScratch = append(s.fieldScratch, line[i+1])
					i += 2
					continue
				}
				if c == quote {
					closed = true
					if !needScratch {
						startSlice := line[start:i]
						i++
						if err := s.storeTextField(colIdx, row, startSlice, false, nullStr, false); err != nil {
							return err
						}
						goto afterQuoted
					}
					i++
					break
				}
				if needScratch {
					s.fieldScratch = append(s.fieldScratch, c)
				}
				i++
			}
			if !closed {
				return newError(sqlstateCopyDataException, "invalid CSV line: unterminated quoted field")
			}
			if err := s.storeTextField(colIdx, row, s.fieldScratch, false, nullStr, false); err != nil {
				return err
			}
		afterQuoted:
			colIdx++
			if i == n {
				break
			}
			if line[i] != delim {
				return newError(sqlstateCopyDataException, "invalid CSV line: unexpected trailing character after quoted field")
			}
			i++
			if i == n {
				if colIdx >= numCols {
					return newError(sqlstateCopyDataException, fmt.Sprintf("extra data after last expected column at line %d", s.lineNum))
				}
				if err := s.storeTextField(colIdx, row, nil, false, nullStr, true); err != nil {
					return err
				}
				colIdx++
				break
			}
			continue
		}
		start := i
		for n-i >= 8 {
			w := binary.LittleEndian.Uint64(line[i : i+8])
			m := swarMatchByte(w, delim) | swarMatchByte(w, quote)
			if m != 0 {
				i += bits.TrailingZeros64(m) >> 3
				break
			}
			i += 8
		}
		for i < n && line[i] != delim {
			if line[i] == quote {
				return newError(sqlstateCopyDataException, "invalid CSV line: unescaped quote in unquoted field")
			}
			i++
		}
		if err := s.storeTextField(colIdx, row, line[start:i], false, nullStr, true); err != nil {
			return err
		}
		colIdx++
		if i == n {
			break
		}
		i++
		if i == n {
			if colIdx >= numCols {
				return newError(sqlstateCopyDataException, fmt.Sprintf("extra data after last expected column at line %d", s.lineNum))
			}
			if err := s.storeTextField(colIdx, row, nil, false, nullStr, true); err != nil {
				return err
			}
			colIdx++
			break
		}
	}
	if colIdx != numCols {
		return newError(sqlstateCopyDataException, fmt.Sprintf("missing data for columns at line %d: got %d, expected %d", s.lineNum, colIdx, numCols))
	}
	return nil
}

func (s *CopyColumnarStage) storeTextField(colIdx, row int, raw []byte, hasBackslash bool, nullStr string, allowNull bool) error {
	slab := &s.slabs[colIdx]
	sp := &s.specs[colIdx]
	if allowNull && len(raw) == len(nullStr) && byteview.String(raw) == nullStr {
		slab.setNull(row)
		if slab.Kind == CopyStageBytes {
			slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
		}
		return nil
	}
	if hasBackslash {
		if slab.Kind == CopyStageBytes {
			if err := appendUnescapedCopyText(&slab.Data, raw); err != nil {
				return err
			}
			if uint64(len(slab.Data)) > math.MaxUint32 {
				return newError(sqlstateProgramLimitExceeded, "COPY column byte arena exceeds 4 GiB")
			}
			slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
			return nil
		}
		s.fieldScratch = s.fieldScratch[:0]
		if err := appendUnescapedCopyText(&s.fieldScratch, raw); err != nil {
			return err
		}
		raw = s.fieldScratch
	}
	switch slab.Kind {
	case CopyStageInt64:
		v, ok := parseInt64SWAR(raw)
		if !ok {
			return newError(sqlstateInvalidTextRepresentation, fmt.Sprintf("invalid input syntax for type integer at line %d", s.lineNum))
		}
		if !copyStageIntFits(v, sp.IntBits) {
			return newError(sqlstateNumericValueOutOfRange, fmt.Sprintf("integer out of range at line %d", s.lineNum))
		}
		slab.Ints[row] = v
		return nil
	case CopyStageFloat64:
		v, ok := parseFloat64Fast(raw)
		if !ok {
			return newError(sqlstateInvalidTextRepresentation, fmt.Sprintf("invalid input syntax for type double precision at line %d", s.lineNum))
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return newError(sqlstateNumericValueOutOfRange, fmt.Sprintf("non-finite float value at line %d", s.lineNum))
		}
		slab.Floats[row] = v
		return nil
	case CopyStageBool:
		b, ok := parseCopyBool(raw)
		if !ok {
			return newError(sqlstateInvalidTextRepresentation, fmt.Sprintf("invalid input syntax for type boolean at line %d", s.lineNum))
		}
		slab.Bools[row] = b
		return nil
	default:
		if uint64(len(slab.Data))+uint64(len(raw)) > math.MaxUint32 {
			return newError(sqlstateProgramLimitExceeded, "COPY column byte arena exceeds 4 GiB")
		}
		slab.Data = append(slab.Data, raw...)
		slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
		return nil
	}
}

// feedBinaryFast decodes PostgreSQL COPY FORMAT BINARY tuples in a single
// pass without a duplicate pre-scan loop. Fixed-width integers, floats,
// booleans, plain text, dates, and epoch-2000 microsecond timestamps are
// decoded inline directly into column slabs; partial split tuples roll back
// via rollbackPartialRow without allocating.
func (s *CopyColumnarStage) feedBinaryFast(chunk []byte, onBatch func(cols []CopyColumnSlab, rows int) error) error {
	if s.eofSeen {
		return newError(sqlstateCopyDataException, "COPY binary data found after end-of-data trailer")
	}
	var buf []byte
	usingPending := len(s.pending) > 0
	if usingPending {
		s.pending = append(s.pending, chunk...)
		buf = s.pending
	} else {
		buf = chunk
	}
	off := 0
	if !s.headerDone {
		if len(buf)-off < copyBinaryHeaderLen {
			if !usingPending {
				s.pending = append(s.pending[:0], buf[off:]...)
			}
			return nil
		}
		if string(buf[off:off+11]) != copyBinarySignature {
			return newError(sqlstateCopyDataException, "COPY file signature not recognized")
		}
		if flags := binary.BigEndian.Uint32(buf[off+11 : off+15]); flags != 0 {
			return newError(sqlstateFeatureNotSupported, fmt.Sprintf("unsupported COPY binary flags 0x%x", flags))
		}
		if extLen := binary.BigEndian.Uint32(buf[off+15 : off+19]); extLen != 0 {
			return newError(sqlstateFeatureNotSupported, fmt.Sprintf("unsupported COPY binary header extension length %d", extLen))
		}
		off += copyBinaryHeaderLen
		s.headerDone = true
	}

	specs := s.specs
	slabs := s.slabs
	numCols := len(specs)
	batchRows := s.batchRows
	bufLen := len(buf)
	var tsCache pgTimestampCache

	// Pre-check arena capacities once for the entire chunk: text grows by at
	// most len(buf) bytes and each timestamp/timestamptz expands by at most 27
	// bytes per remaining row (or 27 bytes per 12 wire bytes).
	arenaSafe := true
	maxRowsInBuf := uint64(bufLen / 2)
	for c := range slabs {
		if slabs[c].Kind == CopyStageBytes {
			var maxAdd uint64
			switch specs[c].binKind {
			case copyBinTimestamp, copyBinTimestamptz:
				maxAdd = maxRowsInBuf * 27
			case copyBinDate:
				maxAdd = maxRowsInBuf * 10
			default:
				maxAdd = uint64(bufLen)
			}
			if uint64(len(slabs[c].Data))+maxAdd > math.MaxUint32 {
				arenaSafe = false
				break
			}
		}
	}

	for bufLen-off >= 2 {
		tupleStart := off
		fieldCount := int(int16(binary.BigEndian.Uint16(buf[off : off+2])))
		off += 2
		if fieldCount == -1 {
			s.eofSeen = true
			s.pending = s.pending[:0]
			if off != bufLen {
				return newError(sqlstateCopyDataException, "COPY binary data found after end-of-data trailer")
			}
			return nil
		}
		if fieldCount != numCols {
			return newError(sqlstateCopyDataException, fmt.Sprintf("row field count is %d, expected %d", fieldCount, numCols))
		}
		row := s.rowsInBatch
		rowWord := row >> 6
		rowBit := uint64(1) << (uint(row) & 63)
		complete := true
		c := 0
		for ; c < numCols; c++ {
			if bufLen-off < 4 {
				complete = false
				break
			}
			flen := int(int32(binary.BigEndian.Uint32(buf[off : off+4])))
			off += 4
			if flen == -1 {
				slab := &slabs[c]
				slab.Nulls[rowWord] |= rowBit
				slab.NullCount++
				if slab.Kind == CopyStageBytes {
					slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
				}
				continue
			}
			if flen < -1 {
				return newError(sqlstateCopyDataException, fmt.Sprintf("invalid COPY binary field length %d", flen))
			}
			if bufLen-off < flen {
				complete = false
				break
			}
			raw := buf[off : off+flen]
			off += flen
			slab := &slabs[c]
			switch specs[c].binKind {
			case copyBinInt8:
				if flen != 8 {
					return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for bigint: got %d bytes, want 8", flen))
				}
				slab.Ints[row] = int64(binary.BigEndian.Uint64(raw[:8]))
			case copyBinInt4:
				if flen != 4 {
					return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for integer: got %d bytes, want 4", flen))
				}
				slab.Ints[row] = int64(int32(binary.BigEndian.Uint32(raw[:4])))
			case copyBinInt2:
				if flen != 2 {
					return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for smallint: got %d bytes, want 2", flen))
				}
				slab.Ints[row] = int64(int16(binary.BigEndian.Uint16(raw[:2])))
			case copyBinFloat8:
				if flen != 8 {
					return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for double precision: got %d bytes, want 8", flen))
				}
				v := math.Float64frombits(binary.BigEndian.Uint64(raw[:8]))
				if math.IsNaN(v) || math.IsInf(v, 0) {
					return newError(sqlstateNumericValueOutOfRange, "non-finite double precision value is not supported")
				}
				slab.Floats[row] = v
			case copyBinFloat4:
				if flen != 4 {
					return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for real: got %d bytes, want 4", flen))
				}
				v := float64(math.Float32frombits(binary.BigEndian.Uint32(raw[:4])))
				if math.IsNaN(v) || math.IsInf(v, 0) {
					return newError(sqlstateNumericValueOutOfRange, "non-finite real value is not supported")
				}
				slab.Floats[row] = v
			case copyBinBool:
				if flen != 1 || raw[0] > 1 {
					return newError(sqlstateCopyDataException, "incorrect binary data format for boolean")
				}
				slab.Bools[row] = raw[0] != 0
			case copyBinText:
				if !arenaSafe && uint64(len(slab.Data))+uint64(flen) > math.MaxUint32 {
					return newError(sqlstateProgramLimitExceeded, "COPY column byte arena exceeds 4 GiB")
				}
				slab.Data = append(slab.Data, raw...)
				slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
			case copyBinTimestamptz:
				var err error
				slab.Data, err = appendPGTimestampMicrosCached(slab.Data, raw, true, &tsCache)
				if err != nil {
					return err
				}
				if !arenaSafe && uint64(len(slab.Data)) > math.MaxUint32 {
					return newError(sqlstateProgramLimitExceeded, "COPY column byte arena exceeds 4 GiB")
				}
				slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
			case copyBinTimestamp:
				var err error
				slab.Data, err = appendPGTimestampMicrosCached(slab.Data, raw, false, &tsCache)
				if err != nil {
					return err
				}
				if !arenaSafe && uint64(len(slab.Data)) > math.MaxUint32 {
					return newError(sqlstateProgramLimitExceeded, "COPY column byte arena exceeds 4 GiB")
				}
				slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
			case copyBinDate:
				var err error
				slab.Data, err = appendPGDateDaysDirect(slab.Data, raw)
				if err != nil {
					return err
				}
				if !arenaSafe && uint64(len(slab.Data)) > math.MaxUint32 {
					return newError(sqlstateProgramLimitExceeded, "COPY column byte arena exceeds 4 GiB")
				}
				slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
			default:
				if err := s.storeBinaryField(c, row, raw); err != nil {
					return err
				}
			}
		}
		if !complete {
			s.rollbackPartialRow(row, c)
			off = tupleStart
			break
		}
		s.lineNum++
		s.rowsInBatch = row + 1
		if s.rowsInBatch >= batchRows {
			if err := s.flushBatch(onBatch); err != nil {
				return err
			}
		}
	}
	if usingPending {
		if off == len(s.pending) {
			s.pending = s.pending[:0]
		} else if off > 0 {
			rem := copy(s.pending, s.pending[off:])
			s.pending = s.pending[:rem]
		}
	} else if off < len(chunk) {
		s.pending = append(s.pending[:0], chunk[off:]...)
	}
	return nil
}

func (s *CopyColumnarStage) storeBinaryField(colIdx, row int, raw []byte) error {
	slab := &s.slabs[colIdx]
	sp := &s.specs[colIdx]
	switch sp.binKind {
	case copyBinInt2:
		if len(raw) != 2 {
			return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for smallint: got %d bytes, want 2", len(raw)))
		}
		slab.Ints[row] = int64(int16(binary.BigEndian.Uint16(raw)))
		return nil
	case copyBinInt4:
		if len(raw) != 4 {
			return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for integer: got %d bytes, want 4", len(raw)))
		}
		slab.Ints[row] = int64(int32(binary.BigEndian.Uint32(raw)))
		return nil
	case copyBinInt8:
		if len(raw) != 8 {
			return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for bigint: got %d bytes, want 8", len(raw)))
		}
		slab.Ints[row] = int64(binary.BigEndian.Uint64(raw))
		return nil
	case copyBinFloat4:
		if len(raw) != 4 {
			return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for real: got %d bytes, want 4", len(raw)))
		}
		v := float64(math.Float32frombits(binary.BigEndian.Uint32(raw)))
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return newError(sqlstateNumericValueOutOfRange, "non-finite real value is not supported")
		}
		slab.Floats[row] = v
		return nil
	case copyBinFloat8:
		if len(raw) != 8 {
			return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for double precision: got %d bytes, want 8", len(raw)))
		}
		v := math.Float64frombits(binary.BigEndian.Uint64(raw))
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return newError(sqlstateNumericValueOutOfRange, "non-finite double precision value is not supported")
		}
		slab.Floats[row] = v
		return nil
	case copyBinFloatAny:
		var v float64
		switch len(raw) {
		case 4:
			v = float64(math.Float32frombits(binary.BigEndian.Uint32(raw)))
		case 8:
			v = math.Float64frombits(binary.BigEndian.Uint64(raw))
		default:
			return newError(sqlstateCopyDataException, fmt.Sprintf("incorrect binary data format for float: got %d bytes, want 4 or 8", len(raw)))
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return newError(sqlstateNumericValueOutOfRange, "non-finite float value is not supported")
		}
		slab.Floats[row] = v
		return nil
	case copyBinBool:
		if len(raw) != 1 || raw[0] > 1 {
			return newError(sqlstateCopyDataException, "incorrect binary data format for boolean")
		}
		slab.Bools[row] = raw[0] != 0
		return nil
	case copyBinBytea:
		var bs boundValueSlot
		if _, err := bindBinaryBytea(raw, &bs, &slab.Data); err != nil {
			return err
		}
	case copyBinUUID:
		var bs boundValueSlot
		if _, err := bindBinaryUUID(raw, &bs, &slab.Data); err != nil {
			return err
		}
	case copyBinDate:
		start := len(slab.Data)
		var err error
		slab.Data, err = appendPGDateDaysDirect(slab.Data, raw)
		if err != nil {
			slab.Data = slab.Data[:start]
			return err
		}
	case copyBinTimestamp:
		start := len(slab.Data)
		var err error
		slab.Data, err = appendPGTimestampMicrosDirect(slab.Data, raw, false)
		if err != nil {
			slab.Data = slab.Data[:start]
			return err
		}
	case copyBinTimestamptz:
		start := len(slab.Data)
		var err error
		slab.Data, err = appendPGTimestampMicrosDirect(slab.Data, raw, true)
		if err != nil {
			slab.Data = slab.Data[:start]
			return err
		}
	case copyBinJSON:
		if vibejson.Validate(raw) != nil {
			return newError(sqlstateInvalidTextRepresentation, "invalid input syntax for type json")
		}
		slab.Data = append(slab.Data, raw...)
	case copyBinJSONB:
		if len(raw) < 1 || raw[0] != copyBinaryJSONBVer {
			return newError(sqlstateCopyDataException, "unsupported jsonb version number in COPY binary data")
		}
		payload := raw[1:]
		if vibejson.Validate(payload) != nil {
			return newError(sqlstateInvalidTextRepresentation, "invalid input syntax for type jsonb")
		}
		slab.Data = append(slab.Data, payload...)
	default:
		slab.Data = append(slab.Data, raw...)
	}
	if uint64(len(slab.Data)) > math.MaxUint32 {
		return newError(sqlstateProgramLimitExceeded, "COPY column byte arena exceeds 4 GiB")
	}
	slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
	return nil
}

func copyStageIntFits(v int64, bits uint8) bool {
	switch bits {
	case 16:
		return v >= math.MinInt16 && v <= math.MaxInt16
	case 32:
		return v >= math.MinInt32 && v <= math.MaxInt32
	default:
		return true
	}
}

func appendUnescapedCopyText(dst *[]byte, b []byte) error {
	first := bytes.IndexByte(b, '\\')
	if first < 0 {
		*dst = append(*dst, b...)
		return nil
	}
	buf := append(*dst, b[:first]...)
	for i := first; i < len(b); i++ {
		if b[i] == '\\' && i+1 < len(b) {
			i++
			c := b[i]
			switch c {
			case 'b':
				buf = append(buf, '\b')
			case 'f':
				buf = append(buf, '\f')
			case 'n':
				buf = append(buf, '\n')
			case 'r':
				buf = append(buf, '\r')
			case 't':
				buf = append(buf, '\t')
			case 'v':
				buf = append(buf, '\v')
			case '\\':
				buf = append(buf, '\\')
			case '0', '1', '2', '3', '4', '5', '6', '7':
				val := c - '0'
				for k := 0; k < 2 && i+1 < len(b); k++ {
					next := b[i+1]
					if next < '0' || next > '7' {
						break
					}
					val = (val << 3) | (next - '0')
					i++
				}
				buf = append(buf, val)
			case 'x':
				if i+1 < len(b) {
					if d1, ok := copyHexDigit(b[i+1]); ok {
						i++
						val := d1
						if i+1 < len(b) {
							if d2, ok := copyHexDigit(b[i+1]); ok {
								i++
								val = (val << 4) | d2
							}
						}
						buf = append(buf, val)
						continue
					}
				}
				buf = append(buf, 'x')
			default:
				buf = append(buf, c)
			}
			continue
		}
		buf = append(buf, b[i])
	}
	*dst = buf
	return nil
}
