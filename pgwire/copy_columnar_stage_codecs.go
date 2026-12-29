package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/textscan"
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
				return s.failData(fmt.Sprintf("extra data after last expected column at line %d", s.lineNum))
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
						return s.failData(fmt.Sprintf("missing data for columns at line %d: got %d, expected %d", s.lineNum, colIdx, numCols))
					}
					consumed = pos + 1
					i = consumed
					wordMask = 0
					complete = true
					break
				}
				if buf[pos] != delim {
					return s.failData("invalid CSV line: unexpected trailing character after quoted field")
				}
				pos++
				i, wordMask = advanceWordMask(pos, i, wordPos, wordMask, true)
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
				return s.failData("invalid CSV line: unescaped quote in unquoted field")
			}

			isEOL := c == '\n'
			fieldEnd := endPos
			if isEOL {
				if fieldEnd > start && buf[fieldEnd-1] == '\r' {
					fieldEnd--
				}
				s.lineNum++
				if colIdx == 0 && fieldEnd == rowStart && numCols != 1 {
					return s.failData(fmt.Sprintf("missing data for columns at line %d", s.lineNum))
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
					return s.failData(fmt.Sprintf("missing data for columns at line %d: got %d, expected %d", s.lineNum, colIdx, numCols))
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
		if err := s.commitRow(row, onBatch); err != nil {
			return err
		}
	}

doneCSV:
	compactPending(&s.pending, usingPending, chunk, consumed)
	return nil
}

// scanCSVQuotedField parses one CSV quoted field beginning immediately after
// the opening quote byte. When scratch is non-empty on exit, field aliases
// scratch; otherwise it aliases buf[start:end]. On an unclosed field at EOF,
// closed is false (and unterminatedEsc distinguishes a trailing escape byte
// when escape != quote).
func scanCSVQuotedField(
	buf []byte,
	start int,
	quote, escape byte,
	sameEsc, streaming bool,
	quoteMask, escMask uint64,
	scratch *[]byte,
) (field []byte, nextPos int, closed bool, unterminatedEsc bool) {
	n := len(buf)
	pos := start
	sStart := len(*scratch)
	needScratch := false
	for pos < n {
		chunkStart := pos
		pos = swarNextQuoteOrEscape(buf, pos, sameEsc, quoteMask, escMask)
		if needScratch && pos > chunkStart {
			*scratch = append(*scratch, buf[chunkStart:pos]...)
		}
		if pos >= n {
			return nil, pos, false, false
		}
		c := buf[pos]
		if c == escape {
			if pos+1 >= n {
				if streaming {
					return nil, pos, false, false
				}
				if !sameEsc {
					return nil, pos, false, true
				}
				if needScratch {
					return (*scratch)[sStart:len(*scratch):len(*scratch)], pos + 1, true, false
				}
				return buf[start:pos], pos + 1, true, false
			}
			if !sameEsc || buf[pos+1] == quote {
				if !needScratch {
					*scratch = append(*scratch, buf[start:pos]...)
					needScratch = true
				}
				ch := buf[pos+1]
				if sameEsc {
					ch = quote
				}
				*scratch = append(*scratch, ch)
				pos += 2
				continue
			}
			c = quote
		}
		if c == quote {
			if needScratch {
				return (*scratch)[sStart:len(*scratch):len(*scratch)], pos + 1, true, false
			}
			return buf[start:pos], pos + 1, true, false
		}
		if needScratch {
			*scratch = append(*scratch, c)
		}
		pos++
	}
	return nil, pos, false, false
}

func (s *CopyColumnarStage) consumeCSVQuotedField(
	buf []byte,
	pos, colIdx, row int,
	quote, escape byte,
	sameEsc bool,
	quoteMask, escMask uint64,
	nullStr string,
) (int, bool, error) {
	s.fieldScratch = s.fieldScratch[:0]
	field, nextPos, closed, _ := scanCSVQuotedField(buf, pos, quote, escape, sameEsc, true, quoteMask, escMask, &s.fieldScratch)
	if !closed {
		return nextPos, false, nil
	}
	if err := s.storeTextField(colIdx, row, field, false, nullStr, false); err != nil {
		return pos, false, err
	}
	return nextPos, true, nil
}

func (s *CopyColumnarStage) storeTextField(colIdx, row int, raw []byte, hasBackslash bool, nullStr string, allowNull bool) error {
	slab := &s.slabs[colIdx]
	if allowNull && len(raw) == len(nullStr) && byteview.String(raw) == nullStr {
		slab.setNullAt(row)
		return nil
	}
	if hasBackslash {
		if slab.Kind == CopyStageBytes {
			appendUnescapedCopyText(&slab.Data, raw)
			if uint64(len(slab.Data)) > math.MaxUint32 {
				return copyTextParseErr(copyTextErrArenaOverflow, s.lineNum)
			}
			slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
			return nil
		}
		s.fieldScratch = s.fieldScratch[:0]
		appendUnescapedCopyText(&s.fieldScratch, raw)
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
	off, ready, err := consumeCopyBinaryHeader(buf, usingPending, &s.pending, &s.headerDone)
	if err != nil || !ready {
		return err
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
	compactPending(&s.pending, usingPending, chunk, off)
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
	default:
		start := len(slab.Data)
		var err error
		slab.Data, _, err = appendCopyBinaryBytes(slab.Data, raw, sp.binKind, tsCache)
		if err != nil {
			slab.Data = slab.Data[:start]
			return err
		}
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

func appendUnescapedCopyText(dst *[]byte, b []byte) {
	first := bytes.IndexByte(b, '\\')
	if first < 0 {
		*dst = append(*dst, b...)
		return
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
					if d1 := textscan.HexDigit(b[i+1]); d1 < 16 {
						i++
						val := d1
						if i+1 < len(b) {
							if d2 := textscan.HexDigit(b[i+1]); d2 < 16 {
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
}
