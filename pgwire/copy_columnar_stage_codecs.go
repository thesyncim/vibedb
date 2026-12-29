package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (s *CopyColumnarStage) feedCSVFast(chunk []byte, onBatch func(cols []CopyColumnSlab, rows int) error) error {
	buf, usingPending := s.prepareChunkBuf(chunk)
	delim := s.opts.Delimiter
	quote := s.opts.Quote
	escape := s.opts.Escape
	nullStr := s.opts.NullStr
	nullIsEmpty := len(nullStr) == 0
	slabs := s.slabs
	numCols := len(s.specs)
	batchRows := s.batchRows
	n := len(buf)
	consumed := 0

	delimMask := uint64(delim) * swarMask01
	quoteMask := uint64(quote) * swarMask01
	nlMask := uint64('\n') * swarMask01
	escMask := uint64(escape) * swarMask01
	sameEsc := escape == quote

	arenaSafe := s.bytesArenaSafe(uint64(n))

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
				nextPos, closed, err := s.consumeCSVQuotedField(buf, pos+1, colIdx, row, quote, escape, sameEsc, quoteMask, escMask, nullStr)
				if err != nil {
					s.pending = s.pending[:0]
					return err
				}
				if !closed {
					break
				}
				pos = nextPos
				colIdx++
				if pos >= n {
					break
				}
				if buf[pos] == '\r' {
					if pos+1 >= n {
						break
					}
					if buf[pos+1] == '\n' {
						pos++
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
			var found bool
			endPos, i, wordPos, wordMask, found = swarNext3CarryFree(buf, i, wordPos, wordMask, delimMask, quoteMask, nlMask)
			if !found {
				break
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
				slab.setNullAt(row)
			} else if ek := s.storeUnescapedScalar(colIdx, row, raw, arenaSafe); ek != 0 {
				s.pending = s.pending[:0]
				return copyTextParseErr(ek, s.lineNum)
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
	s.compactPendingBuf(usingPending, chunk, consumed)
	return nil
}

func (s *CopyColumnarStage) consumeCSVQuotedField(
	buf []byte,
	pos, colIdx, row int,
	quote, escape byte,
	sameEsc bool,
	quoteMask, escMask uint64,
	nullStr string,
) (int, bool, error) {
	n := len(buf)
	start := pos
	needScratch := false
	s.fieldScratch = s.fieldScratch[:0]
	for pos < n {
		chunkStart := pos
		pos = swarNextQuoteOrEscape(buf, pos, sameEsc, quoteMask, escMask)
		if needScratch && pos > chunkStart {
			s.fieldScratch = append(s.fieldScratch, buf[chunkStart:pos]...)
		}
		if pos >= n {
			return pos, false, nil
		}
		c := buf[pos]
		if c == escape {
			if pos+1 >= n {
				// Ambiguous escape/quote at chunk end: wait for more bytes or Finish.
				return pos, false, nil
			}
			if !sameEsc || buf[pos+1] == quote {
				if !needScratch {
					s.fieldScratch = append(s.fieldScratch[:0], buf[start:pos]...)
					needScratch = true
				}
				ch := buf[pos+1]
				if sameEsc {
					ch = quote
				}
				s.fieldScratch = append(s.fieldScratch, ch)
				pos += 2
				continue
			}
			c = quote
		}
		if c == quote {
			field := s.fieldScratch
			if !needScratch {
				field = buf[start:pos]
			}
			if err := s.storeTextField(colIdx, row, field, false, nullStr, false); err != nil {
				return pos, false, err
			}
			return pos + 1, true, nil
		}
		if needScratch {
			s.fieldScratch = append(s.fieldScratch, c)
		}
		pos++
	}
	return pos, false, nil
}

func (s *CopyColumnarStage) storeTextField(colIdx, row int, raw []byte, hasBackslash bool, nullStr string, allowNull bool) error {
	slab := &s.slabs[colIdx]
	if allowNull && len(raw) == len(nullStr) && byteview.String(raw) == nullStr {
		slab.setNullAt(row)
		return nil
	}
	if hasBackslash {
		if slab.Kind == CopyStageBytes {
			if err := appendUnescapedCopyText(&slab.Data, raw); err != nil {
				return err
			}
			if uint64(len(slab.Data)) > math.MaxUint32 {
				return copyTextParseErr(copyTextErrArenaOverflow, s.lineNum)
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
	if ek := s.storeUnescapedScalar(colIdx, row, raw, false); ek != 0 {
		return copyTextParseErr(ek, s.lineNum)
	}
	return nil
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
	buf, usingPending := s.prepareChunkBuf(chunk)
	off := 0
	if !s.headerDone {
		ready, err := validateCopyBinaryHeader(buf[off:])
		if err != nil {
			return err
		}
		if !ready {
			if !usingPending {
				s.pending = append(s.pending[:0], buf[off:]...)
			}
			return nil
		}
		off += copyBinaryHeaderLen
		s.headerDone = true
	}

	numCols := len(s.specs)
	batchRows := s.batchRows
	bufLen := len(buf)
	var tsCache pgTimestampCache

	// Pre-check arena capacities once for the entire chunk: text grows by at
	// most len(buf) bytes and each timestamp/timestamptz expands by at most 27
	// bytes per remaining row (or 27 bytes per 12 wire bytes).
	arenaSafe := true
	maxRowsInBuf := uint64(bufLen / 2)
	for c := range s.slabs {
		if s.slabs[c].Kind == CopyStageBytes {
			var maxAdd uint64
			switch s.specs[c].binKind {
			case copyBinTimestamp, copyBinTimestamptz:
				maxAdd = maxRowsInBuf * 27
			case copyBinDate:
				maxAdd = maxRowsInBuf * 10
			default:
				maxAdd = uint64(bufLen)
			}
			if uint64(len(s.slabs[c].Data))+maxAdd > math.MaxUint32 {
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
				s.slabs[c].setNullAt(row)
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
			if err := s.storeBinaryField(c, row, raw, &tsCache, arenaSafe); err != nil {
				return err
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
	s.compactPendingBuf(usingPending, chunk, off)
	return nil
}

func (s *CopyColumnarStage) storeBinaryField(colIdx, row int, raw []byte, tsCache *pgTimestampCache, arenaSafe bool) error {
	slab := &s.slabs[colIdx]
	sp := &s.specs[colIdx]
	switch sp.binKind {
	case copyBinInt2, copyBinInt4, copyBinInt8:
		v, err := decodeCopyBinaryInt(raw, sp.binKind)
		if err != nil {
			return err
		}
		slab.Ints[row] = v
		return nil
	case copyBinFloat4, copyBinFloat8, copyBinFloatAny:
		v, err := decodeCopyBinaryFloat(raw, sp.binKind)
		if err != nil {
			return err
		}
		slab.Floats[row] = v
		return nil
	case copyBinBool:
		b, err := decodeCopyBinaryBool(raw)
		if err != nil {
			return err
		}
		slab.Bools[row] = b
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
	case copyBinTimestamp, copyBinTimestamptz:
		start := len(slab.Data)
		var err error
		slab.Data, err = appendPGTimestampMicrosCached(slab.Data, raw, sp.binKind == copyBinTimestamptz, tsCache)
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
	if !arenaSafe && uint64(len(slab.Data)) > math.MaxUint32 {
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
