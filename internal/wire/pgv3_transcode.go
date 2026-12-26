package wire

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/pgv3enc"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// PGFormat selects PostgreSQL v3 DataRow column format.
type PGFormat int16

const (
	// PGFormatText encodes column values in PostgreSQL text format.
	PGFormatText PGFormat = 0
	// PGFormatBinary encodes column values in PostgreSQL binary format (big-endian).
	PGFormatBinary PGFormat = 1
)

// PGTranscodeScratch owns reusable temporary buffers for 0 B/op, 0 allocs/op
// warm transcoding to PostgreSQL v3 DataRow messages.
type PGTranscodeScratch struct {
	valBuf []byte
}

// TranscodeToPGv3DataRowsInto emits spec-exact PostgreSQL v3 DataRow ('D')
// messages for every row in frame into dst[:0]. When formats is empty, every
// column defaults to PGFormatText. Zero heap allocations once dst/sc are warmed.
func TranscodeToPGv3DataRowsInto(
	dst []byte,
	frame *Frame,
	formats []PGFormat,
	sc *PGTranscodeScratch,
) ([]byte, error) {
	if frame == nil || frame.Rows < 0 {
		return dst[:0], ErrFrameInvalid
	}
	nCols := len(frame.Cols)
	if nCols > math.MaxUint16 || (len(formats) != 0 && len(formats) != nCols) {
		return dst[:0], ErrFrameInvalid
	}
	for ci := range nCols {
		if err := validateColumnLen(&frame.Cols[ci], frame.Rows); err != nil {
			return dst[:0], err
		}
	}
	if sc == nil {
		sc = &PGTranscodeScratch{}
	}
	_ = sc
	out := dst[:0]
	hasFormats := len(formats) > 0
	for r := range frame.Rows {
		var msgStart int
		out, msgStart = pgv3enc.BeginDataRow(out, uint16(nCols))

		for ci := range nCols {
			col := &frame.Cols[ci]
			if len(col.Valid) > 0 && !col.Valid[r] {
				out = pgv3enc.AppendNull(out)
				continue
			}
			fmtCode := PGFormatText
			if hasFormats {
				fmtCode = formats[ci]
			}
			switch col.Kind {
			case ColInt64:
				if fmtCode == PGFormatBinary {
					out = pgv3enc.AppendInt64Bin(out, col.Ints[r])
				} else {
					out = pgv3enc.AppendInt64Text(out, col.Ints[r])
				}
			case ColFloat64:
				if fmtCode == PGFormatBinary {
					out = pgv3enc.AppendFloat64Bin(out, col.Floats[r])
				} else {
					out = appendFloat64TextG(out, col.Floats[r])
				}
			case ColBool:
				if fmtCode == PGFormatBinary {
					out = pgv3enc.AppendBoolBin(out, col.Bools[r])
				} else {
					out = pgv3enc.AppendBoolText(out, col.Bools[r])
				}
			case ColBytes:
				out = pgv3enc.AppendBytes(out, col.Bytes[r])
			default:
				out = append(out, 0, 0, 0, 0)
			}
		}
		out = pgv3enc.FinishDataRow(out, msgStart)
	}
	return out, nil
}

func appendFloat64TextG(dst []byte, v float64) []byte {
	at := len(dst)
	dst = strconv.AppendFloat(append(dst, 0, 0, 0, 0), v, 'g', -1, 64)
	binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
	return dst
}

// ParsePGv3DataRows validates and decodes a sequence of PostgreSQL v3 DataRow
// ('D') messages, invoking fn per row with borrowed zero-copy field slices.
func ParsePGv3DataRows(raw []byte, wantCols int, fn func(rowIdx int, fields [][]byte, nulls []bool) error) (int, error) {
	if wantCols < 0 {
		return 0, ErrFrameInvalid
	}
	fields := make([][]byte, wantCols)
	nulls := make([]bool, wantCols)
	pos := 0
	rowIdx := 0
	for pos < len(raw) {
		if raw[pos] != 'D' || pos+7 > len(raw) {
			return rowIdx, ErrFrameCorrupt
		}
		msgLenU := binary.BigEndian.Uint32(raw[pos+1 : pos+5])
		if msgLenU < 6 || uint64(msgLenU) > uint64(len(raw)-pos-1) {
			return rowIdx, ErrFrameCorrupt
		}
		end := pos + 1 + int(msgLenU)
		nCols := int(binary.BigEndian.Uint16(raw[pos+5 : pos+7]))
		if nCols != wantCols {
			return rowIdx, ErrFrameCorrupt
		}
		off := pos + 7
		for c := range nCols {
			if off+4 > end {
				return rowIdx, ErrFrameCorrupt
			}
			fLen := int32(binary.BigEndian.Uint32(raw[off : off+4]))
			off += 4
			if fLen == -1 {
				fields[c] = nil
				nulls[c] = true
				continue
			}
			if fLen < 0 || int(fLen) > end-off {
				return rowIdx, ErrFrameCorrupt
			}
			fields[c] = raw[off : off+int(fLen)]
			nulls[c] = false
			off += int(fLen)
		}
		if off != end {
			return rowIdx, ErrFrameCorrupt
		}
		if fn != nil {
			if err := fn(rowIdx, fields, nulls); err != nil {
				return rowIdx, err
			}
		}
		rowIdx++
		pos = end
	}
	return rowIdx, nil
}

// --- Column Codec Helpers (FOR / Dict / Decode) -----------------------------

func packI64FOR(dst []byte, vals []int64, base int64, bw uint8) {
	if bw == 0 || len(vals) == 0 {
		return
	}
	baseU := uint64(base)
	if bw == 64 {
		for i, v := range vals {
			binary.LittleEndian.PutUint64(dst[i*8:], uint64(v)-baseU)
		}
		return
	}
	mask := (uint64(1) << bw) - 1
	var acc uint64
	var accBits uint
	pos := 0
	for _, v := range vals {
		acc |= ((uint64(v) - baseU) & mask) << accBits
		accBits += uint(bw)
		for accBits >= 8 {
			dst[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		dst[pos] = byte(acc)
	}
}

func unpackI64FOR(dst []int64, src []byte, base int64, bw uint8) {
	n := len(dst)
	if bw == 0 {
		for i := range n {
			dst[i] = base
		}
		return
	}
	baseU := uint64(base)
	if bw == 64 {
		for i := range n {
			dst[i] = int64(baseU + binary.LittleEndian.Uint64(src[i*8:]))
		}
		return
	}
	mask := (uint64(1) << bw) - 1
	var bitPos uint64
	srcLen := len(src)
	if bw <= 57 {
		for i := range n {
			bi := int(bitPos >> 3)
			sh := uint(bitPos & 7)
			var word uint64
			if bi+8 <= srcLen {
				word = binary.LittleEndian.Uint64(src[bi:])
			} else {
				for k := 0; bi+k < srcLen && k < 8; k++ {
					word |= uint64(src[bi+k]) << uint(k*8)
				}
			}
			dst[i] = int64(baseU + ((word >> sh) & mask))
			bitPos += uint64(bw)
		}
		return
	}
	for i := range n {
		bi := int(bitPos >> 3)
		sh := uint(bitPos & 7)
		var word uint64
		if bi+8 <= srcLen {
			word = binary.LittleEndian.Uint64(src[bi : bi+8])
		} else {
			for k := 0; bi+k < srcLen && k < 8; k++ {
				word |= uint64(src[bi+k]) << uint(k*8)
			}
		}
		val := (word >> sh) & mask
		if sh+uint(bw) > 64 && bi+8 < srcLen {
			val |= (uint64(src[bi+8]) << (64 - sh)) & mask
		}
		dst[i] = int64(baseU + val)
		bitPos += uint64(bw)
	}
}

func fnv1a32(b []byte) uint32 {
	h := uint32(2166136261)
	for _, c := range b {
		h ^= uint32(c)
		h *= 16777619
	}
	return h
}

func tryEncodeBytesDict(vals [][]byte, rows, limit int, sc *FrameScratch) bool {
	if len(sc.dictHash) < 256 {
		sc.dictHash = make([]uint32, 256)
	} else {
		clear(sc.dictHash)
	}
	sc.dictOffs = append(sc.dictOffs[:0], 0)
	sc.dictArena = sc.dictArena[:0]
	sc.codeBuf = slices.Grow(sc.codeBuf[:0], rows)[:rows]
	mask := uint32(len(sc.dictHash) - 1)
	for r, v := range vals {
		h := fnv1a32(v) & mask
		found := false
		for {
			slot := sc.dictHash[h]
			if slot == 0 {
				break
			}
			idx := slot - 1
			s, e := sc.dictOffs[idx], sc.dictOffs[idx+1]
			if bytes.Equal(sc.dictArena[s:e], v) {
				sc.codeBuf[r] = idx
				found = true
				break
			}
			h = (h + 1) & mask
		}
		if !found {
			idx := uint32(len(sc.dictOffs) - 1)
			if int(idx) > rows/2 && idx > 64 {
				return false
			}
			if int(idx+2)*2 > len(sc.dictHash) {
				newCap := len(sc.dictHash) * 2
				nh := make([]uint32, newCap)
				nm := uint32(newCap - 1)
				for _, sl := range sc.dictHash {
					if sl == 0 {
						continue
					}
					di := sl - 1
					j := fnv1a32(sc.dictArena[sc.dictOffs[di]:sc.dictOffs[di+1]]) & nm
					for nh[j] != 0 {
						j = (j + 1) & nm
					}
					nh[j] = sl
				}
				sc.dictHash = nh
				mask = nm
				h = fnv1a32(v) & mask
				for sc.dictHash[h] != 0 {
					h = (h + 1) & mask
				}
			}
			sc.dictArena = append(sc.dictArena, v...)
			sc.dictOffs = append(sc.dictOffs, uint32(len(sc.dictArena)))
			sc.dictHash[h] = idx + 1
			sc.codeBuf[r] = idx
		}
	}
	dictN := len(sc.dictOffs) - 1
	codeW := 4
	if dictN <= 256 {
		codeW = 1
	} else if dictN <= 65536 {
		codeW = 2
	}
	total := 4 + (dictN+1)*4 + len(sc.dictArena) + rows*codeW
	if total >= limit {
		return false
	}
	sc.trialBuf = slices.Grow(sc.trialBuf[:0], total)[:total]
	binary.LittleEndian.PutUint32(sc.trialBuf[0:4], uint32(dictN))
	pos := 4
	for _, off := range sc.dictOffs {
		binary.LittleEndian.PutUint32(sc.trialBuf[pos:], off)
		pos += 4
	}
	pos += copy(sc.trialBuf[pos:], sc.dictArena)
	switch codeW {
	case 1:
		for _, c := range sc.codeBuf {
			sc.trialBuf[pos] = uint8(c)
			pos++
		}
	case 2:
		for _, c := range sc.codeBuf {
			binary.LittleEndian.PutUint16(sc.trialBuf[pos:], uint16(c))
			pos += 2
		}
	default:
		for _, c := range sc.codeBuf {
			binary.LittleEndian.PutUint32(sc.trialBuf[pos:], c)
			pos += 4
		}
	}
	return true
}

func decodeInt64Col(col *Column, enc ColEncoding, payload []byte, rows, maxBytes int, sc *FrameScratch) error {
	col.Ints = slices.Grow(col.Ints[:0], rows)[:rows]
	if rows == 0 {
		return nil
	}
	switch enc {
	case EncConst:
		if len(payload) != 8 {
			return ErrFrameCorrupt
		}
		v := int64(binary.LittleEndian.Uint64(payload))
		for i := range rows {
			col.Ints[i] = v
		}
	case EncRaw:
		if len(payload) != rows*8 {
			return ErrFrameCorrupt
		}
		for i := range rows {
			col.Ints[i] = int64(binary.LittleEndian.Uint64(payload[i*8:]))
		}
	case EncFOR:
		if len(payload) < 9 || payload[8] > 64 {
			return ErrFrameCorrupt
		}
		base := int64(binary.LittleEndian.Uint64(payload[0:8]))
		bw := payload[8]
		pLen := int((uint64(rows)*uint64(bw) + 7) >> 3)
		if 9+pLen != len(payload) {
			return ErrFrameCorrupt
		}
		unpackI64FOR(col.Ints, payload[9:], base, bw)
	case EncRLE:
		off, r := 0, 0
		for off < len(payload) {
			if off+8 > len(payload) {
				return ErrFrameCorrupt
			}
			v := int64(binary.LittleEndian.Uint64(payload[off:]))
			off += 8
			cnt, n := binary.Uvarint(payload[off:])
			if n <= 0 || cnt == 0 || cnt > uint64(rows-r) {
				return ErrFrameCorrupt
			}
			off += n
			for range int(cnt) {
				col.Ints[r] = v
				r++
			}
		}
		if r != rows {
			return ErrFrameCorrupt
		}
	case EncRANS:
		var err error
		sc.rawBuf, _, err = storeio.DecodeRANSInto(sc.rawBuf[:0], payload, maxBytes, &sc.rans)
		if err != nil || len(sc.rawBuf) != rows*8 {
			return ErrFrameCorrupt
		}
		for i := range rows {
			col.Ints[i] = int64(binary.LittleEndian.Uint64(sc.rawBuf[i*8:]))
		}
	default:
		return ErrFrameCorrupt
	}
	return nil
}

func decodeFloat64Col(col *Column, enc ColEncoding, payload []byte, rows, maxBytes int, sc *FrameScratch) error {
	col.Floats = slices.Grow(col.Floats[:0], rows)[:rows]
	if rows == 0 {
		return nil
	}
	switch enc {
	case EncConst:
		if len(payload) != 8 {
			return ErrFrameCorrupt
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(payload))
		for i := range rows {
			col.Floats[i] = v
		}
	case EncRaw:
		if len(payload) != rows*8 {
			return ErrFrameCorrupt
		}
		for i := range rows {
			col.Floats[i] = math.Float64frombits(binary.LittleEndian.Uint64(payload[i*8:]))
		}
	case EncRANS:
		var err error
		sc.rawBuf, _, err = storeio.DecodeRANSInto(sc.rawBuf[:0], payload, maxBytes, &sc.rans)
		if err != nil || len(sc.rawBuf) != rows*8 {
			return ErrFrameCorrupt
		}
		for i := range rows {
			col.Floats[i] = math.Float64frombits(binary.LittleEndian.Uint64(sc.rawBuf[i*8:]))
		}
	default:
		return ErrFrameCorrupt
	}
	return nil
}

func decodeBoolCol(col *Column, enc ColEncoding, payload []byte, rows, _ int, _ *FrameScratch) error {
	col.Bools = slices.Grow(col.Bools[:0], rows)[:rows]
	if rows == 0 {
		return nil
	}
	switch enc {
	case EncConst:
		if len(payload) != 1 || payload[0] > 1 {
			return ErrFrameCorrupt
		}
		v := payload[0] == 1
		for i := range rows {
			col.Bools[i] = v
		}
	case EncRaw:
		if len(payload) != (rows+7)>>3 {
			return ErrFrameCorrupt
		}
		for i := range rows {
			col.Bools[i] = (payload[i>>3]>>uint(i&7))&1 != 0
		}
	default:
		return ErrFrameCorrupt
	}
	return nil
}

func decodeBytesCol(col *Column, enc ColEncoding, payload []byte, rows, maxBytes int, sc *FrameScratch) error {
	col.Bytes = slices.Grow(col.Bytes[:0], rows)[:rows]
	if rows == 0 {
		return nil
	}
	switch enc {
	case EncRaw:
		return decodeRawBytesPayload(col, payload, rows)
	case EncRANS:
		var err error
		sc.rawBuf, _, err = storeio.DecodeRANSInto(sc.rawBuf[:0], payload, maxBytes, &sc.rans)
		if err != nil {
			return ErrFrameCorrupt
		}
		return decodeRawBytesPayload(col, sc.rawBuf, rows)
	case EncDict:
		if len(payload) < 8 {
			return ErrFrameCorrupt
		}
		dictN64 := uint64(binary.LittleEndian.Uint32(payload[0:4]))
		if dictN64 > uint64(len(payload)-8)/4 {
			return ErrFrameCorrupt
		}
		dictN := int(dictN64)
		offEnd := 4 + (dictN+1)*4
		lastOff := binary.LittleEndian.Uint32(payload[4+dictN*4:])
		if uint64(lastOff) > uint64(len(payload)-offEnd) {
			return ErrFrameCorrupt
		}
		arenaEnd := offEnd + int(lastOff)
		codeW := 4
		if dictN <= 256 {
			codeW = 1
		} else if dictN <= 65536 {
			codeW = 2
		}
		if uint64(rows)*uint64(codeW) != uint64(len(payload)-arenaEnd) {
			return ErrFrameCorrupt
		}
		arena := payload[offEnd:arenaEnd]
		cPos := arenaEnd
		for r := range rows {
			var codeU uint32
			switch codeW {
			case 1:
				codeU = uint32(payload[cPos])
				cPos++
			case 2:
				codeU = uint32(binary.LittleEndian.Uint16(payload[cPos:]))
				cPos += 2
			default:
				codeU = binary.LittleEndian.Uint32(payload[cPos:])
				cPos += 4
			}
			if uint64(codeU) >= dictN64 {
				return ErrFrameCorrupt
			}
			code := int(codeU)
			s := binary.LittleEndian.Uint32(payload[4+code*4:])
			e := binary.LittleEndian.Uint32(payload[4+(code+1)*4:])
			if e < s || uint64(e) > uint64(len(arena)) {
				return ErrFrameCorrupt
			}
			col.Bytes[r] = arena[s:e]
		}
		return nil
	case EncShred:
		sf, err := codec.OpenShredFrame(payload)
		if err != nil || sf.RowCount() != rows {
			return ErrFrameCorrupt
		}
		col.byteArena = col.byteArena[:0]
		starts := sc.codeBuf[:0]
		starts = slices.Grow(starts, rows+1)[:rows+1]
		for r := range rows {
			starts[r] = uint32(len(col.byteArena))
			sc.trialBuf, err = sf.DecodeAtInto(sc.trialBuf[:0], r)
			if err != nil {
				return ErrFrameCorrupt
			}
			nextLen := uint64(len(col.byteArena)) + uint64(len(sc.trialBuf))
			if maxBytes > 0 && nextLen > uint64(maxBytes) {
				return ErrFrameMemLimit
			}
			if nextLen > math.MaxUint32 {
				return ErrFrameCorrupt
			}
			col.byteArena = append(col.byteArena, sc.trialBuf...)
		}
		starts[rows] = uint32(len(col.byteArena))
		sc.codeBuf = starts
		for r := range rows {
			col.Bytes[r] = col.byteArena[starts[r]:starts[r+1]]
		}
		return nil
	default:
		return ErrFrameCorrupt
	}
}

func decodeRawBytesPayload(col *Column, payload []byte, rows int) error {
	offBytes := (rows + 1) * 4
	if len(payload) < offBytes {
		return ErrFrameCorrupt
	}
	var prev uint32
	for r := range rows + 1 {
		cur := binary.LittleEndian.Uint32(payload[r*4:])
		if (r == 0 && cur != 0) || cur < prev {
			return ErrFrameCorrupt
		}
		prev = cur
	}
	if uint64(offBytes)+uint64(prev) != uint64(len(payload)) {
		return ErrFrameCorrupt
	}
	data := payload[offBytes:]
	for r := range rows {
		s := binary.LittleEndian.Uint32(payload[r*4:])
		e := binary.LittleEndian.Uint32(payload[(r+1)*4:])
		col.Bytes[r] = data[s:e]
	}
	return nil
}
