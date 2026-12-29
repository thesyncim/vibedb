package pgwirecluster

import (
	"encoding/binary"
	"github.com/thesyncim/vibedb/pgwire"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func (w *CWPTDataRowWriter) emitRow(dst []byte, plans []cwptColPlan, row int, random bool) ([]byte, error) {
	rowStart := len(dst)
	dst = append(dst, pgwire.MsgDataRow, 0, 0, 0, 0, byte(len(plans)>>8), byte(len(plans)))
	for c := range plans {
		p := &plans[c]
		if p.maskMode == storeio.RawColAbsent {
			dst = binary.BigEndian.AppendUint32(dst, 0xffffffff)
			continue
		}
		dense := row
		if p.maskMode == storeio.RawColMasked {
			if p.mask[row>>3]&(byte(1)<<uint(row&7)) == 0 {
				dst = binary.BigEndian.AppendUint32(dst, 0xffffffff)
				continue
			}
			if !random {
				dense = p.denseIdx
				p.denseIdx++
			} else {
				if p.lastRow >= 0 && row > p.lastRow {
					dense = p.lastRank + countMaskBitsRange(p.mask, p.lastRow, row)
				} else if p.lastRow == row {
					dense = p.lastRank
				} else {
					dense = countMaskBitsRange(p.mask, 0, row)
				}
				p.lastRow = row
				p.lastRank = dense
			}
		}
		var err error
		if dst, err = emitPlanCell(dst, p, dense); err != nil {
			return dst[:rowStart], err
		}
	}
	rowLen := len(dst) - rowStart - 1
	if rowLen > pgwire.MaxDataRowBytes {
		return dst[:rowStart], pgwire.RowTooLarge()
	}
	binary.BigEndian.PutUint32(dst[rowStart+1:rowStart+5], uint32(rowLen))
	return dst, nil
}

func (p *cwptColPlan) decodedBytes(row int) []byte {
	var start uint32
	if row > 0 {
		start = p.fsstEnds[row-1]
	}
	return p.fsstBuf[start:p.fsstEnds[row]]
}

func emitPlanCell(dst []byte, p *cwptColPlan, row int) ([]byte, error) {
	switch p.emit {
	case cwptOpAbsent:
		return binary.BigEndian.AppendUint32(dst, 0xffffffff), nil

	case cwptOpDictWire:
		code := int(p.ints[row])
		if code < 0 || code >= len(p.dictNull) {
			return dst, colwire.ErrCorrupt
		}
		if p.dictNull[code] {
			return binary.BigEndian.AppendUint32(dst, 0xffffffff), nil
		}
		sp := p.dictSpans[code]
		return append(dst, p.dictWire[sp.start:sp.end]...), nil

	case cwptOpIntText:
		return pgwire.AppendIntField(slices.Grow(dst, 24), p.ints[row]), nil

	case cwptOpInt8Bin:
		return pgwire.AppendFixed8(dst, uint64(p.ints[row])), nil

	case cwptOpInt4Bin:
		v := p.ints[row]
		if v != int64(int32(v)) {
			return dst, pgwire.CellNotBinary()
		}
		return binary.BigEndian.AppendUint64(dst, (uint64(4)<<32)|uint64(uint32(v))), nil

	case cwptOpInt2Bin:
		v := p.ints[row]
		if v != int64(int16(v)) {
			return dst, pgwire.CellNotBinary()
		}
		at := len(dst)
		dst = slices.Grow(dst, 6)[:at+6]
		binary.BigEndian.PutUint32(dst[at:at+4], 2)
		binary.BigEndian.PutUint16(dst[at+4:at+6], uint16(v))
		return dst, nil

	case cwptOpIntJSONBBin:
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0, 1)
		dst = strconv.AppendInt(dst, p.ints[row], 10)
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil

	case cwptOpIntFloat8Text:
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = pginput.AppendFloat8(dst, float64(p.ints[row]))
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil

	case cwptOpIntFloat8Bin:
		return pgwire.AppendFixed8(dst, math.Float64bits(float64(p.ints[row]))), nil

	case cwptOpIntNumericBin:
		return appendScaledIntNumericBinary(dst, p.ints[row], 0), nil

	case cwptOpTSMicrosText:
		return appendPGMicrosTextCached(dst, p, p.ints[row], false), nil

	case cwptOpTSMicrosTZText:
		return appendPGMicrosTextCached(dst, p, p.ints[row], true), nil

	case cwptOpUUIDBin:
		u, ok := p.raw.UUIDBytes(row)
		if !ok {
			return dst, colwire.ErrCorrupt
		}
		at := len(dst)
		dst = slices.Grow(dst, 20)[:at+20]
		binary.BigEndian.PutUint32(dst[at:at+4], 16)
		binary.LittleEndian.PutUint64(dst[at+4:at+12], binary.LittleEndian.Uint64(u[0:8]))
		binary.LittleEndian.PutUint64(dst[at+12:at+20], binary.LittleEndian.Uint64(u[8:16]))
		return dst, nil

	case cwptOpIPv4Text, cwptOpIPv4JSON, cwptOpIPv4JSONBBin:
		ip, ok := p.raw.IPv4Bytes(row)
		if !ok {
			return dst, colwire.ErrCorrupt
		}
		return appendIPv4Field(dst, ip, p.emit != cwptOpIPv4Text, p.emit == cwptOpIPv4JSONBBin), nil

	case cwptOpFSSTText, cwptOpFSSTJSON, cwptOpFSSTJSONBBin:
		val := p.decodedBytes(row)
		if p.emit == cwptOpFSSTText {
			return pgwire.AppendField(dst, val), nil
		}
		extra := uint32(2)
		if p.emit == cwptOpFSSTJSONBBin {
			extra = 3
		}
		dst = pgwire.AppendUint32(dst, uint32(len(val))+extra)
		if p.emit == cwptOpFSSTJSONBBin {
			dst = append(dst, 1)
		}
		return append(append(append(dst, '"'), val...), '"'), nil

	case cwptOpALPNumericBinFast:
		return appendScaledIntNumericBinary(dst, p.ints[row], int(p.alpScale)), nil

	case cwptOpALPNumericTextFast:
		return appendScaledIntNumericText(dst, p.ints[row], int(p.alpScale), false), nil

	case cwptOpALPJSONBBinFast:
		return appendScaledIntNumericText(dst, p.ints[row], int(p.alpScale), true), nil

	case cwptOpALPSlow:
		var tmp [64]byte
		raw, err := p.st.DecodeRow(tmp[:0], row)
		if err != nil {
			return dst, colwire.ErrCorrupt
		}
		switch p.op {
		case pgwire.OpJSON:
			return appendJSONNumberField(dst, raw)
		case pgwire.OpJSONBBinary:
			return appendJSONBNumberField(dst, raw)
		case pgwire.OpNumeric, pgwire.OpNumericBinary, pgwire.OpFloat8, pgwire.OpFloat8Binary:
			return emitParsedCell(dst, raw, raw, p.op)
		default:
			return dst, pgwire.CellTypeMismatch()
		}

	case cwptOpTSRowSlow:
		var tmp [64]byte
		raw, err := p.st.DecodeRow(tmp[:0], row)
		if err != nil {
			return dst, colwire.ErrCorrupt
		}
		return pgwire.AppendParsedField(dst, raw, p.op, len(dst)+pgwire.MaxDataRowBytes)

	case cwptOpDictSlow:
		code := int(p.ints[row])
		if code < 0 || code >= len(p.entries) {
			return dst, colwire.ErrCorrupt
		}
		if p.dictNull[code] {
			return append(dst, 0xff, 0xff, 0xff, 0xff), nil
		}
		return emitParsedCell(dst, p.entries[code], p.dictText[code], p.op)

	case cwptOpStructDirectText:
		return appendStructuralDirect(dst, p.st, row, false, false)

	case cwptOpStructDirectJSON:
		return appendStructuralDirect(dst, p.st, row, true, false)

	case cwptOpStructDirectJSONBBin:
		return appendStructuralDirect(dst, p.st, row, true, true)

	case cwptOpRawJSONBBin:
		val := p.decodedBytes(row)
		dst = pgwire.AppendUint32(dst, uint32(len(val)+1))
		dst = append(dst, 1)
		return append(dst, val...), nil

	case cwptOpRawDictSlow:
		val := p.decodedBytes(row)
		if isJSONNullBytes(val) {
			return binary.BigEndian.AppendUint32(dst, 0xffffffff), nil
		}
		p.dictBuf = p.dictBuf[:0]
		text, err := p.entryText(val)
		if err != nil {
			return dst, err
		}
		return emitParsedCell(dst, val, text, p.op)

	default:
		return dst, colwire.ErrCorrupt
	}
}

func emitParsedCell(dst, raw, text []byte, op pgwire.WireOp) ([]byte, error) {
	switch op {
	case pgwire.OpTimestamp, pgwire.OpTimestampTZ, pgwire.OpTimestampBinary, pgwire.OpTimestampTZBinary,
		pgwire.OpDateBinary, pgwire.OpTimeBinary, pgwire.OpTimeTZBinary, pgwire.OpIntervalBinary, pgwire.OpUUIDBinary,
		pgwire.OpBytea, pgwire.OpByteaBinary:
		return pgwire.AppendParsedField(dst, text, op, len(dst)+pgwire.MaxDataRowBytes)
	case pgwire.OpNumeric:
		return appendNumericTextField(dst, raw)
	case pgwire.OpNumericBinary:
		return pgwire.AppendPGNumericBinary(dst, raw, len(dst)+pgwire.MaxDataRowBytes)
	case pgwire.OpInt8, pgwire.OpInt4, pgwire.OpInt2, pgwire.OpInt8Binary, pgwire.OpInt4Binary, pgwire.OpInt2Binary:
		v, err := pgwire.ParseASCIIInt64(raw)
		if err != nil {
			return dst, pgwire.CellTypeMismatch()
		}
		switch op {
		case pgwire.OpInt8, pgwire.OpInt4, pgwire.OpInt2:
			return pgwire.AppendIntField(slices.Grow(dst, 24), v), nil
		case pgwire.OpInt8Binary:
			return pgwire.AppendFixed8(dst, uint64(v)), nil
		case pgwire.OpInt4Binary:
			if v != int64(int32(v)) {
				return dst, pgwire.CellNotBinary()
			}
			return pgwire.AppendUint32(append(dst, 0, 0, 0, 4), uint32(v)), nil
		case pgwire.OpInt2Binary:
			if v != int64(int16(v)) {
				return dst, pgwire.CellNotBinary()
			}
			return binary.BigEndian.AppendUint16(append(dst, 0, 0, 0, 2), uint16(v)), nil
		}
	case pgwire.OpFloat8, pgwire.OpFloat8Binary:
		f, err := strconv.ParseFloat(string(raw), 64)
		if err != nil {
			return dst, pgwire.CellTypeMismatch()
		}
		if op == pgwire.OpFloat8Binary {
			return pgwire.AppendFixed8(dst, math.Float64bits(f)), nil
		}
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = pginput.AppendFloat8(dst, f)
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil
	}
	return dst, pgwire.CellTypeMismatch()
}

func appendPGMicrosTextCached(dst []byte, p *cwptColPlan, pgMicros int64, withTZ bool) []byte {
	return p.timestamp.appendField(dst, pgMicros+pgwire.PGEpochUnix*1_000_000, withTZ)
}

// appendStructuralDirect decodes directly into dst and backpatches the 4-byte
// PostgreSQL field length prefix (zero temp buffer, zero double-copy).
func appendStructuralDirect(dst []byte, st *storeio.StructuralColumn, row int, quoted, jsonb bool) ([]byte, error) {
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	if jsonb {
		dst = append(dst, 1)
	}
	if quoted {
		dst = append(dst, '"')
	}
	var err error
	if dst, err = st.DecodeRow(dst, row); err != nil {
		return dst[:at], colwire.ErrCorrupt
	}
	if quoted {
		dst = append(dst, '"')
	}
	binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
	return dst, nil
}

func countMaskBitsRange(mask []byte, from, to int) int {
	n := 0
	for r := from; r < to; r++ {
		if mask[r>>3]&(byte(1)<<uint(r&7)) != 0 {
			n++
		}
	}
	return n
}
