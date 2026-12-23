package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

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
					mask := swarHasByte(w, quote)
					if escape != quote {
						mask |= swarHasByte(w, escape)
					}
					if mask != 0 {
						i += bits.TrailingZeros64(mask) / 8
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
			mask := swarHasByte(w, delim) | swarHasByte(w, quote)
			if mask != 0 {
				i += bits.TrailingZeros64(mask) / 8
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
			if len(slab.Data) > math.MaxUint32 {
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
		v, ok := parseCopyInt64Fast(raw)
		if !ok {
			return newError(sqlstateInvalidTextRepresentation, fmt.Sprintf("invalid input syntax for type integer at line %d", s.lineNum))
		}
		if !copyStageIntFits(v, sp.IntBits) {
			return newError(sqlstateNumericValueOutOfRange, fmt.Sprintf("integer out of range at line %d", s.lineNum))
		}
		slab.Ints[row] = v
		return nil
	case CopyStageFloat64:
		v, err := strconv.ParseFloat(byteview.String(raw), 64)
		if err != nil {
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
		if len(slab.Data)+len(raw) > math.MaxUint32 {
			return newError(sqlstateProgramLimitExceeded, "COPY column byte arena exceeds 4 GiB")
		}
		slab.Data = append(slab.Data, raw...)
		slab.Offsets = append(slab.Offsets, uint32(len(slab.Data)))
		return nil
	}
}

func (s *CopyColumnarStage) feedBinary(chunk []byte, onBatch func(cols []CopyColumnSlab, rows int) error) error {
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

	numCols := len(s.specs)
	for len(buf)-off >= 2 {
		tupleStart := off
		fieldCount := int(int16(binary.BigEndian.Uint16(buf[off : off+2])))
		off += 2
		if fieldCount == -1 {
			s.eofSeen = true
			s.pending = s.pending[:0]
			if off != len(buf) {
				return newError(sqlstateCopyDataException, "COPY binary data found after end-of-data trailer")
			}
			return nil
		}
		if fieldCount != numCols {
			return newError(sqlstateCopyDataException, fmt.Sprintf("row field count is %d, expected %d", fieldCount, numCols))
		}
		// Pre-check that the complete tuple resides in buf so partial tuples
		// never mutate slab state before rolling back.
		scan := off
		complete := true
		for range numCols {
			if len(buf)-scan < 4 {
				complete = false
				break
			}
			flen := int(int32(binary.BigEndian.Uint32(buf[scan : scan+4])))
			scan += 4
			if flen == -1 {
				continue
			}
			if flen < -1 {
				return newError(sqlstateCopyDataException, fmt.Sprintf("invalid COPY binary field length %d", flen))
			}
			if len(buf)-scan < flen {
				complete = false
				break
			}
			scan += flen
		}
		if !complete {
			off = tupleStart
			break
		}
		row := s.rowsInBatch
		s.lineNum++
		for c := range numCols {
			flen := int(int32(binary.BigEndian.Uint32(buf[off : off+4])))
			off += 4
			if flen == -1 {
				s.slabs[c].setNull(row)
				if s.slabs[c].Kind == CopyStageBytes {
					s.slabs[c].Offsets = append(s.slabs[c].Offsets, uint32(len(s.slabs[c].Data)))
				}
				continue
			}
			if err := s.storeBinaryField(c, row, buf[off:off+flen]); err != nil {
				return err
			}
			off += flen
		}
		s.rowsInBatch = row + 1
		if s.rowsInBatch >= s.batchRows {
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
		var bs boundValueSlot
		if _, err := bindBinaryDate(raw, &bs, &slab.Data); err != nil {
			return err
		}
	case copyBinTimestamp:
		var bs boundValueSlot
		if _, err := bindBinaryTimestamp(raw, false, &bs, &slab.Data); err != nil {
			return err
		}
	case copyBinTimestamptz:
		var bs boundValueSlot
		if _, err := bindBinaryTimestamp(raw, true, &bs, &slab.Data); err != nil {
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
	if len(slab.Data) > math.MaxUint32 {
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
