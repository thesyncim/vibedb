package colwire

import (
	"encoding/binary"
	"math/bits"
	"slices"

	"github.com/pierrec/lz4/v4"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// csb2HexValLUT maps ASCII hex bytes to nibble values (0..15) with flag bits:
//   - 0x80: invalid hex character
//   - 0x40: uppercase A..F
//   - 0x20: lowercase a..f
var csb2HexValLUT = func() [256]uint8 {
	var lut [256]uint8
	for i := range lut {
		lut[i] = 0x80
	}
	for c := '0'; c <= '9'; c++ {
		lut[c] = uint8(c - '0')
	}
	for c := 'a'; c <= 'f'; c++ {
		lut[c] = uint8(c-'a'+10) | 0x20
	}
	for c := 'A'; c <= 'F'; c++ {
		lut[c] = uint8(c-'A'+10) | 0x40
	}
	return lut
}()

// EncodeDictIndexedInto encodes a CSD1 delta frame for a column already backed
// by uniqueEntries and integer row codes (e.g. storeio.ColumnBlockDict).
// It interns only len(uniqueEntries) strings instead of hashing every row.
func (e *StreamBatchEncoder) EncodeDictIndexedInto(
	col int,
	dst []byte,
	uniqueEntries [][]byte,
	codes []int64,
	codeToID []uint32,
	ids []uint32,
) ([]byte, []uint32, []uint32, uint32, error) {
	if e == nil || col < 0 || col >= len(e.dicts) || e.dicts[col] == nil {
		return dst, codeToID, ids, 0, ErrStreamBatchSchema
	}
	ed := e.dicts[col]
	baseCount := len(ed.ends)
	baseDataLen := len(ed.data)
	baseGen := ed.generation

	uLen := len(uniqueEntries)
	if cap(codeToID) < uLen {
		codeToID = make([]uint32, uLen)
	} else {
		codeToID = codeToID[:uLen]
	}
	maxID := uint32(0)
	for u, raw := range uniqueEntries {
		if len(raw) > maxStreamDictEntryBytes {
			ed.rollback(baseCount, baseDataLen)
			ed.generation = baseGen
			return dst, codeToID, ids, 0, ErrStreamDictCorrupt
		}
		id, ok := ed.intern(raw)
		if !ok {
			ed.rollback(baseCount, baseDataLen)
			ed.generation = baseGen
			return dst, codeToID, ids, 0, ErrStreamDictFull
		}
		codeToID[u] = id
		if id > maxID {
			maxID = id
		}
	}

	n := len(codes)
	if cap(ids) < n {
		ids = make([]uint32, n)
	} else {
		ids = ids[:n]
	}
	for i, c := range codes {
		if c < 0 || int(c) >= uLen {
			ed.rollback(baseCount, baseDataLen)
			ed.generation = baseGen
			return dst, codeToID, ids, 0, ErrStreamDictCorrupt
		}
		ids[i] = codeToID[c]
	}

	deltaCount := uint32(len(ed.ends) - baseCount)
	var bitWidth uint8
	if n > 0 && maxID > 0 {
		bitWidth = uint8(bits.Len32(maxID))
	}

	start := len(dst)
	var hdr [streamDictHeaderBytes]byte
	copy(hdr[:4], streamDictMagic)
	binary.LittleEndian.PutUint16(hdr[4:6], streamDictVersion)
	hdr[6] = bitWidth
	hdr[7] = 0
	binary.LittleEndian.PutUint64(hdr[8:16], ed.generation)
	binary.LittleEndian.PutUint32(hdr[16:20], deltaCount)
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(n))
	dst = append(dst, hdr[:]...)

	var varBuf [binary.MaxVarintLen64]byte
	for i := baseCount; i < len(ed.ends); i++ {
		s := uint32(0)
		if i > 0 {
			s = ed.ends[i-1]
		}
		entry := ed.data[s:ed.ends[i]]
		vn := binary.PutUvarint(varBuf[:], uint64(len(entry)))
		dst = append(dst, varBuf[:vn]...)
		dst = append(dst, entry...)
	}

	dst = appendBitPackedU32(dst, ids, bitWidth)
	crc := storeio.PageChecksum(dst[start:])
	var crcBuf [streamDictCRCBytes]byte
	binary.LittleEndian.PutUint32(crcBuf[:], crc)
	dst = append(dst, crcBuf[:]...)
	ed.generation++
	return dst, codeToID, ids, deltaCount, nil
}

// appendCSW1Fast wraps an already-written VS/ALP1 inner body with CSW1 header + CRC32C.
func appendCSW1Wrap(dst []byte, kind uint8, rows int, start int) []byte {
	bodyLen := len(dst) - start - structuralWireHeaderBytes
	copy(dst[start:start+4], structuralWireMagic)
	binary.LittleEndian.PutUint16(dst[start+4:start+6], structuralWireVersion)
	dst[start+6] = kind
	dst[start+7] = 0
	binary.LittleEndian.PutUint32(dst[start+8:start+12], uint32(rows))
	_ = bodyLen
	crc := storeio.PageChecksum(dst[start:])
	var crcBuf [streamDictCRCBytes]byte
	binary.LittleEndian.PutUint32(crcBuf[:], crc)
	return append(dst, crcBuf[:]...)
}

func appendCSW1StructuralFast(dst []byte, rows [][]byte, fs *csb2FastScratch) ([]byte, bool) {
	n := len(rows)
	if n == 0 {
		return dst, false
	}
	r0 := rows[0]
	if len(r0) == 36 && r0[8] == '-' {
		return tryAppendUUIDCSW1Fast(dst, rows, fs)
	}
	if len(r0) >= 20 && len(r0) <= 27 && (r0[len(r0)-1] == 'Z' || r0[len(r0)-1] == 'z') {
		return tryAppendTimestampUTCCSW1Fast(dst, rows, fs)
	}
	if len(r0) >= 7 && len(r0) <= 15 && r0[0] >= '0' && r0[0] <= '9' {
		return tryAppendIPv4CSW1Fast(dst, rows, fs)
	}
	return dst, false
}

// tryAppendUUIDCSW1Fast decodes canonical 36-byte UUIDs with a 256-entry LUT
// and one invalid-bit branch per row, emitting standard CSW1+StructuralUUID bytes.
func tryAppendUUIDCSW1Fast(dst []byte, rows [][]byte, fs *csb2FastScratch) ([]byte, bool) {
	n := len(rows)
	rawLen := n * 16
	bmLen := (n + 7) >> 3
	// Ensure scratch buffers without heap growth when warm.
	buf := fs.rawBuf
	if cap(buf) < rawLen+bmLen {
		buf = make([]byte, rawLen+bmLen)
	} else {
		buf = buf[:rawLen+bmLen]
	}
	fs.rawBuf = buf
	raws := buf[:rawLen]
	caseBits := buf[rawLen : rawLen+bmLen]
	clear(caseBits)

	var seen uint8
	lut := &csb2HexValLUT
	for i, s := range rows {
		if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
			return dst, false
		}
		_ = s[35]
		o := raws[i*16 : i*16+16]
		_ = o[15]
		var acc uint8
		a0, b0 := lut[s[0]], lut[s[1]]
		a1, b1 := lut[s[2]], lut[s[3]]
		a2, b2 := lut[s[4]], lut[s[5]]
		a3, b3 := lut[s[6]], lut[s[7]]
		acc |= a0 | b0 | a1 | b1 | a2 | b2 | a3 | b3
		o[0] = (a0&0xf)<<4 | (b0 & 0xf)
		o[1] = (a1&0xf)<<4 | (b1 & 0xf)
		o[2] = (a2&0xf)<<4 | (b2 & 0xf)
		o[3] = (a3&0xf)<<4 | (b3 & 0xf)

		a4, b4 := lut[s[9]], lut[s[10]]
		a5, b5 := lut[s[11]], lut[s[12]]
		acc |= a4 | b4 | a5 | b5
		o[4] = (a4&0xf)<<4 | (b4 & 0xf)
		o[5] = (a5&0xf)<<4 | (b5 & 0xf)

		a6, b6 := lut[s[14]], lut[s[15]]
		a7, b7 := lut[s[16]], lut[s[17]]
		acc |= a6 | b6 | a7 | b7
		o[6] = (a6&0xf)<<4 | (b6 & 0xf)
		o[7] = (a7&0xf)<<4 | (b7 & 0xf)

		a8, b8 := lut[s[19]], lut[s[20]]
		a9, b9 := lut[s[21]], lut[s[22]]
		acc |= a8 | b8 | a9 | b9
		o[8] = (a8&0xf)<<4 | (b8 & 0xf)
		o[9] = (a9&0xf)<<4 | (b9 & 0xf)

		a10, b10 := lut[s[24]], lut[s[25]]
		a11, b11 := lut[s[26]], lut[s[27]]
		a12, b12 := lut[s[28]], lut[s[29]]
		a13, b13 := lut[s[30]], lut[s[31]]
		a14, b14 := lut[s[32]], lut[s[33]]
		a15, b15 := lut[s[34]], lut[s[35]]
		acc |= a10 | b10 | a11 | b11 | a12 | b12 | a13 | b13 | a14 | b14 | a15 | b15
		o[10] = (a10&0xf)<<4 | (b10 & 0xf)
		o[11] = (a11&0xf)<<4 | (b11 & 0xf)
		o[12] = (a12&0xf)<<4 | (b12 & 0xf)
		o[13] = (a13&0xf)<<4 | (b13 & 0xf)
		o[14] = (a14&0xf)<<4 | (b14 & 0xf)
		o[15] = (a15&0xf)<<4 | (b15 & 0xf)

		// Reject invalid hex OR mixed case within one UUID (matches storeio.parseUUIDStrict).
		if acc&0x80 != 0 || acc&0x60 == 0x60 {
			return dst, false
		}
		seen |= acc & 0x60
		if acc&0x40 != 0 {
			caseBits[i>>3] |= 1 << (uint(i) & 7)
		}
	}
	mode := uint8(0)
	switch seen {
	case 0x40:
		mode = 1
	case 0x60:
		mode = 2
	}
	total := structuralWireHeaderBytes + 8 + 1 + rawLen + streamDictCRCBytes
	if mode == 2 {
		total += bmLen
	}
	start := len(dst)
	dst = slices.Grow(dst, total)
	dst = dst[:start+structuralWireHeaderBytes]
	dst = append(dst, 'V', 'S', 1, byte(storeio.StructuralUUID), byte(n), byte(n>>8), byte(n>>16), byte(n>>24), mode)
	if mode == 2 {
		dst = append(dst, caseBits...)
	}
	dst = append(dst, raws...)
	return appendCSW1Wrap(dst, byte(storeio.StructuralUUID), n, start), true
}

// tryAppendIPv4CSW1Fast parses strict canonical dotted-quad IPv4 addresses into
// standard CSW1+StructuralIP (4 B/row) wire bytes without netip.ParseAddr.
func tryAppendIPv4CSW1Fast(dst []byte, rows [][]byte, fs *csb2FastScratch) ([]byte, bool) {
	n := len(rows)
	rawLen := n * 4
	buf := fs.rawBuf
	if cap(buf) < rawLen {
		buf = make([]byte, rawLen)
	} else {
		buf = buf[:rawLen]
	}
	fs.rawBuf = buf

	for i, s := range rows {
		slen := len(s)
		if slen < 7 || slen > 15 {
			return dst, false
		}
		s = s[:slen]
		pos := 0
		o := buf[i*4 : i*4+4]
		_ = o[3]
		for oi := range 4 {
			if pos >= slen {
				return dst, false
			}
			d0 := s[pos] - '0'
			if d0 > 9 {
				return dst, false
			}
			val := int(d0)
			pos++
			if pos < slen && s[pos] != '.' {
				if d0 == 0 { // reject leading zero
					return dst, false
				}
				d1 := s[pos] - '0'
				if d1 > 9 {
					return dst, false
				}
				val = val*10 + int(d1)
				pos++
				if pos < slen && s[pos] != '.' {
					d2 := s[pos] - '0'
					if d2 > 9 {
						return dst, false
					}
					val = val*10 + int(d2)
					if val > 255 {
						return dst, false
					}
					pos++
				}
			}
			o[oi] = byte(val)
			if oi < 3 {
				if pos >= slen || s[pos] != '.' {
					return dst, false
				}
				pos++
			}
		}
		if pos != slen {
			return dst, false
		}
	}
	total := structuralWireHeaderBytes + 8 + 1 + rawLen + streamDictCRCBytes
	start := len(dst)
	dst = slices.Grow(dst, total)
	dst = dst[:start+structuralWireHeaderBytes]
	dst = append(dst, 'V', 'S', 1, byte(storeio.StructuralIP), byte(n), byte(n>>8), byte(n>>16), byte(n>>24), 4)
	dst = append(dst, buf...)
	return appendCSW1Wrap(dst, byte(storeio.StructuralIP), n, start), true
}

func daysFromCivilUTC(y, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y / 400
	if y < 0 {
		era = (y - 399) / 400
	}
	yoe := y - era*400
	mp := m - 3
	if m <= 2 {
		mp = m + 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era)*146097 + int64(doe) - 719468
}

// tryAppendTimestampUTCCSW1Fast parses uniform-format UTC timestamps
// (`YYYY-MM-DD[T| ]HH:MM:SS[.fff|.ffffff]Z`) with a per-second 19-byte cache.
func tryAppendTimestampUTCCSW1Fast(dst []byte, rows [][]byte, fs *csb2FastScratch) ([]byte, bool) {
	n := len(rows)
	r0 := rows[0]
	rLen := len(r0)
	if rLen < 20 {
		return dst, false
	}
	sep := r0[10]
	if sep != 'T' && sep != ' ' {
		return dst, false
	}
	suf := r0[rLen-1]
	if suf != 'Z' && suf != 'z' {
		return dst, false
	}
	var frac uint8
	var scale uint64 = 1_000_000_000
	switch rLen {
	case 20:
		frac = 0
		scale = 1_000_000_000
	case 24:
		if r0[19] != '.' {
			return dst, false
		}
		frac = 3
		scale = 1_000_000
	case 27:
		if r0[19] != '.' {
			return dst, false
		}
		frac = 6
		scale = 1_000
	default:
		return dst, false
	}

	vals := fs.u64
	if cap(vals) < n {
		vals = make([]uint64, n)
	} else {
		vals = vals[:n]
	}
	fs.u64 = vals

	var lastSec [19]byte
	haveSec := false
	var lastSecNanos int64
	var minV, maxV int64

	for i, s := range rows {
		if len(s) != rLen || s[rLen-1] != suf || s[10] != sep {
			return dst, false
		}
		var secNanos int64
		if haveSec && eq19(s, lastSec[:]) {
			secNanos = lastSecNanos
		} else {
			if s[4] != '-' || s[7] != '-' || s[13] != ':' || s[16] != ':' {
				return dst, false
			}
			y0, y1, y2, y3 := s[0]-'0', s[1]-'0', s[2]-'0', s[3]-'0'
			m0, m1 := s[5]-'0', s[6]-'0'
			d0, d1 := s[8]-'0', s[9]-'0'
			h0, h1 := s[11]-'0', s[12]-'0'
			mi0, mi1 := s[14]-'0', s[15]-'0'
			se0, se1 := s[17]-'0', s[18]-'0'
			if y0 > 9 || y1 > 9 || y2 > 9 || y3 > 9 || m0 > 9 || m1 > 9 || d0 > 9 || d1 > 9 ||
				h0 > 9 || h1 > 9 || mi0 > 9 || mi1 > 9 || se0 > 9 || se1 > 9 {
				return dst, false
			}
			// Reject non-digit bytes > '9' (unsigned wraparound already > 9).
			y := int(y0)*1000 + int(y1)*100 + int(y2)*10 + int(y3)
			mo := int(m0)*10 + int(m1)
			d := int(d0)*10 + int(d1)
			h := int(h0)*10 + int(h1)
			mi := int(mi0)*10 + int(mi1)
			se := int(se0)*10 + int(se1)
			if y < 1970 || y > 2261 || mo < 1 || mo > 12 || d < 1 || d > 31 || h > 23 || mi > 59 || se > 59 {
				return dst, false
			}
			// Verify calendar day-of-month (handles leap years accurately).
			maxDay := 31
			switch mo {
			case 4, 6, 9, 11:
				maxDay = 30
			case 2:
				maxDay = 28
				if (y%4 == 0 && y%100 != 0) || y%400 == 0 {
					maxDay = 29
				}
			}
			if d > maxDay {
				return dst, false
			}
			days := daysFromCivilUTC(y, mo, d)
			sec := days*86_400 + int64(h)*3600 + int64(mi)*60 + int64(se)
			secNanos = sec * 1_000_000_000
			copy(lastSec[:], s[:19])
			lastSecNanos = secNanos
			haveSec = true
		}
		var subNanos int64
		if frac > 0 {
			if s[19] != '.' {
				return dst, false
			}
			f0, f1, f2 := s[20]-'0', s[21]-'0', s[22]-'0'
			if f0 > 9 || f1 > 9 || f2 > 9 {
				return dst, false
			}
			if frac == 3 {
				subNanos = int64(int(f0)*100+int(f1)*10+int(f2)) * 1_000_000
			} else {
				f3, f4, f5 := s[23]-'0', s[24]-'0', s[25]-'0'
				if f3 > 9 || f4 > 9 || f5 > 9 {
					return dst, false
				}
				subNanos = int64(int(f0)*100000+int(f1)*10000+int(f2)*1000+int(f3)*100+int(f4)*10+int(f5)) * 1_000
			}
		}
		ns := secNanos + subNanos
		vals[i] = uint64(ns)
		if i == 0 {
			minV, maxV = ns, ns
		} else if ns < minV {
			minV = ns
		} else if ns > maxV {
			maxV = ns
		}
	}

	spanUnits := uint64(maxV-minV) / scale
	width := uint8(bits.Len64(spanUnits))
	packedBytes := 0
	if width > 0 {
		packedBytes = int((uint64(n)*uint64(width) + 7) >> 3)
	}
	total := structuralWireHeaderBytes + 8 + 5 + 16 + packedBytes + streamDictCRCBytes
	start := len(dst)
	dst = slices.Grow(dst, total)
	dst = dst[:start+structuralWireHeaderBytes]
	dst = append(dst, 'V', 'S', 1, byte(storeio.StructuralTimestamp),
		byte(n), byte(n>>8), byte(n>>16), byte(n>>24),
		sep, frac, 1, width, suf,
	)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(minV))
	dst = binary.LittleEndian.AppendUint64(dst, spanUnits)
	if width > 0 {
		pStart := len(dst)
		dst = dst[:pStart+packedBytes]
		out := dst[pStart:]
		clear(out)
		switch width {
		case 8:
			for i, v := range vals {
				out[i] = byte((v - uint64(minV)) / scale)
			}
		case 16:
			for i, v := range vals {
				binary.LittleEndian.PutUint16(out[i*2:], uint16((v-uint64(minV))/scale))
			}
		default:
			var bitOff uint64
			for _, v := range vals {
				d := (v - uint64(minV)) / scale
				byteOff := int(bitOff >> 3)
				shift := uint(bitOff & 7)
				if byteOff+8 <= len(out) {
					cur := binary.LittleEndian.Uint64(out[byteOff:])
					binary.LittleEndian.PutUint64(out[byteOff:], cur|(d<<shift))
					if shift+uint(width) > 64 {
						out[byteOff+8] |= byte(d >> (64 - shift))
					}
				} else {
					shifted := d
					bShift := shift
					for k := byteOff; k < len(out); k++ {
						out[k] |= byte(shifted << bShift)
						if k == byteOff {
							shifted >>= (8 - bShift)
							bShift = 0
						} else {
							shifted >>= 8
						}
					}
				}
				bitOff += uint64(width)
			}
		}
	}
	return appendCSW1Wrap(dst, byte(storeio.StructuralTimestamp), n, start), true
}

// tryAppendDecimalFORCSW1Fast parses uniform-scale canonical plain decimals
// (e.g. "12.34", "-0.42", no exponent, no leading zeros, |mant| < 1e16) directly
// into standard CSW1+ALP1 (ALPModeDecimalFOR, flags=0, excCount=0) wire bytes.
func tryAppendDecimalFORCSW1Fast(dst []byte, rows [][]byte, fs *csb2FastScratch) ([]byte, bool) {
	n := len(rows)
	if n == 0 || len(rows[0]) == 0 {
		return dst, false
	}
	// Detect scale from row 0.
	r0 := rows[0]
	dot := -1
	for i, c := range r0 {
		if c == '.' {
			dot = i
			break
		}
	}
	var scale uint8
	if dot >= 0 {
		sf := len(r0) - dot - 1
		if sf <= 0 || sf > 18 {
			return dst, false
		}
		scale = uint8(sf)
	}

	vals := fs.i64
	if cap(vals) < n {
		vals = make([]int64, n)
	} else {
		vals = vals[:n]
	}
	fs.i64 = vals

	const maxAbs uint64 = 9_999_999_999_999_999 // < 10^16
	var minV, maxV int64
	for i, s := range rows {
		slen := len(s)
		if slen == 0 {
			return dst, false
		}
		pos := 0
		neg := false
		if s[0] == '-' {
			neg = true
			pos = 1
			if pos >= slen {
				return dst, false
			}
		}
		intStart := pos
		var u uint64
		digits := 0
		for pos < slen && s[pos] != '.' {
			d := s[pos] - '0'
			if d > 9 {
				return dst, false
			}
			digits++
			if digits > 16 {
				return dst, false
			}
			u = u*10 + uint64(d)
			pos++
		}
		intLen := pos - intStart
		if intLen == 0 || (intLen > 1 && s[intStart] == '0') {
			return dst, false
		}
		if scale == 0 {
			if pos != slen {
				return dst, false
			}
		} else {
			if pos >= slen || s[pos] != '.' || slen-pos-1 != int(scale) {
				return dst, false
			}
			pos++
			for pos < slen {
				d := s[pos] - '0'
				if d > 9 {
					return dst, false
				}
				digits++
				if digits > 16 {
					return dst, false
				}
				u = u*10 + uint64(d)
				pos++
			}
		}
		if u > maxAbs || (neg && u == 0) {
			return dst, false
		}
		v := int64(u)
		if neg {
			v = -v
		}
		vals[i] = v
		if i == 0 {
			minV, maxV = v, v
		} else if v < minV {
			minV = v
		} else if v > maxV {
			maxV = v
		}
	}

	bw := bits.Len64(uint64(maxV - minV))
	if bw >= 64 {
		return dst, false
	}
	packedLen := columnbatch.PackedByteLen(n, bw)
	bodyLen := 30 + packedLen
	total := structuralWireHeaderBytes + 16 + bodyLen + streamDictCRCBytes
	start := len(dst)
	dst = slices.Grow(dst, total)
	dst = dst[:start+structuralWireHeaderBytes]
	var hdr [16 + 30]byte
	copy(hdr[0:4], "ALP1")
	hdr[4] = 1
	hdr[5] = byte(storeio.ALPModeDecimalFOR)
	hdr[6] = 0 // flags=0 (no duplicate inner CRC; CSW1+CSB2 verify CRC32C)
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(n))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(bodyLen))
	hdr[16] = scale
	hdr[17] = uint8(bw)
	binary.LittleEndian.PutUint32(hdr[18:22], 0) // excCount=0
	binary.LittleEndian.PutUint64(hdr[22:30], uint64(minV))
	binary.LittleEndian.PutUint64(hdr[30:38], uint64(minV))
	binary.LittleEndian.PutUint64(hdr[38:46], uint64(maxV))
	dst = append(dst, hdr[:]...)
	dst = columnbatch.PackFORInt64(dst, vals, minV, bw)
	return appendCSW1Wrap(dst, CSWKindALPDecimal, n, start), true
}

func eq19(a, b []byte) bool {
	return binary.LittleEndian.Uint64(a[0:8]) == binary.LittleEndian.Uint64(b[0:8]) &&
		binary.LittleEndian.Uint64(a[8:16]) == binary.LittleEndian.Uint64(b[8:16]) &&
		binary.LittleEndian.Uint16(a[16:18]) == binary.LittleEndian.Uint16(b[16:18]) &&
		a[18] == b[18]
}

const (
	csb2TextLZ4ModeRaw        uint8 = 0
	csb2TextLZ4ModeFrontCoded uint8 = 1
	csb2TextLZ4HeaderBytes          = 5 // mode(1) + rawLen(4 LE)
	csb2MaxTextLZ4RawBytes          = 64 << 20
	csb2TextLZ4MinRows              = 16
)

func ensureCSB2LZ4Compressor(fs *csb2FastScratch) *lz4.Compressor {
	if fs.lz4Comp == nil {
		fs.lz4Comp = &lz4.Compressor{}
	}
	return fs.lz4Comp
}

// encodeTextRawLenBuf writes uvarint(len(r)) + r for every row into dst.
func encodeTextRawLenBuf(dst []byte, rows [][]byte) []byte {
	total := 0
	for _, r := range rows {
		if len(r) < 128 {
			total += 1 + len(r)
		} else {
			total += binary.MaxVarintLen64 + len(r)
		}
	}
	dst = slices.Grow(dst[:0], total)
	var vbuf [binary.MaxVarintLen64]byte
	for _, r := range rows {
		n := len(r)
		if n < 128 {
			dst = append(dst, byte(n))
		} else {
			vn := binary.PutUvarint(vbuf[:], uint64(n))
			dst = append(dst, vbuf[:vn]...)
		}
		dst = append(dst, r...)
	}
	return dst
}

// encodeTextFrontCodedBuf writes uvarint(lcp) + uvarint(suffixLen) + suffix for each row.
func encodeTextFrontCodedBuf(dst []byte, rows [][]byte) []byte {
	total := 0
	for _, r := range rows {
		total += 2 + len(r)
	}
	dst = slices.Grow(dst[:0], total)
	var vbuf [binary.MaxVarintLen64]byte
	var prev []byte
	for _, r := range rows {
		maxP := min(len(prev), len(r))
		p := 0
		for p+8 <= maxP && binary.LittleEndian.Uint64(prev[p:]) == binary.LittleEndian.Uint64(r[p:]) {
			p += 8
		}
		for p < maxP && prev[p] == r[p] {
			p++
		}
		sufLen := len(r) - p
		if p < 128 && sufLen < 128 {
			dst = append(dst, byte(p), byte(sufLen))
		} else {
			vn := binary.PutUvarint(vbuf[:], uint64(p))
			dst = append(dst, vbuf[:vn]...)
			vn = binary.PutUvarint(vbuf[:], uint64(sufLen))
			dst = append(dst, vbuf[:vn]...)
		}
		dst = append(dst, r[p:]...)
		prev = r
	}
	return dst
}

// encodeStructuralOrTextLZ4Into tries fast LZ4(raw) and LZ4(front-coded)
// before falling back to FSST/CSW1 training so repetitive/structured high-card
// text skips FSST symbol-table construction when LZ4 already beats 2x compression.
func encodeStructuralOrTextLZ4Into(dst []byte, rows [][]byte, sc *StreamDictScratch, fs *csb2FastScratch) ([]byte, StreamColEnc) {
	bestLen := int(^uint(0) >> 1)
	bestMode := uint8(255)
	bestRawLen := 0
	bestStart := 0
	rawBytes := 0
	for _, r := range rows {
		rawBytes += len(r)
	}

	if len(rows) >= csb2TextLZ4MinRows {
		comp := ensureCSB2LZ4Compressor(fs)
		tryMode := func(mode uint8, raw []byte) {
			if len(raw) == 0 || len(raw) > csb2MaxTextLZ4RawBytes {
				return
			}
			bound := lz4.CompressBlockBound(len(raw))
			if cap(fs.lz4Dst) < csb2TextLZ4HeaderBytes+bound {
				fs.lz4Dst = make([]byte, csb2TextLZ4HeaderBytes+bound)
			}
			out := fs.lz4Dst[:csb2TextLZ4HeaderBytes+bound]
			cn, err := comp.CompressBlock(raw, out[csb2TextLZ4HeaderBytes:])
			if err != nil || cn == 0 {
				return
			}
			total := csb2TextLZ4HeaderBytes + cn
			if total < bestLen {
				bestLen = total
				bestMode = mode
				bestRawLen = len(raw)
				bestStart = 0
				out[0] = mode
				binary.LittleEndian.PutUint32(out[1:5], uint32(bestRawLen))
			}
		}

		// Try front-coded LCP + suffix + LZ4 first when adjacent rows share a prefix.
		tryFC := len(rows) >= 2 && len(rows[0]) >= 4 && len(rows[1]) >= 4 &&
			binary.LittleEndian.Uint32(rows[0][:4]) == binary.LittleEndian.Uint32(rows[1][:4])
		if tryFC {
			raw1 := encodeTextFrontCodedBuf(fs.lz4Src, rows)
			fs.lz4Src = raw1
			tryMode(csb2TextLZ4ModeFrontCoded, raw1)
			if bestMode == csb2TextLZ4ModeFrontCoded {
				if cap(fs.rawBuf) < bestLen {
					fs.rawBuf = make([]byte, bestLen)
				}
				fs.rawBuf = fs.rawBuf[:bestLen]
				copy(fs.rawBuf, fs.lz4Dst[:bestLen])
				bestStart = 0
			}
		}

		// Skip raw+LZ4 if front-coded+LZ4 already compressed below 0.30x (huge win).
		if bestMode == 255 || bestLen*10 > rawBytes*3 {
			raw0 := encodeTextRawLenBuf(fs.lz4Src, rows)
			fs.lz4Src = raw0
			prevBest := bestMode
			tryMode(csb2TextLZ4ModeRaw, raw0)
			if bestMode == csb2TextLZ4ModeRaw {
				bestStart = 1 // winner sits in fs.lz4Dst[:bestLen]
			} else if prevBest == csb2TextLZ4ModeFrontCoded {
				bestStart = 0 // winner saved in fs.rawBuf[:bestLen]
			}
		}
	}

	// Only pay for FSST training when LZ4 did not already beat 2x compression.
	if bestMode == 255 || bestLen*2 > rawBytes {
		csw, _ := EncodeStructuralWireInto(fs.cswTmp[:0], rows, sc)
		fs.cswTmp = csw
		if len(csw) <= bestLen {
			return append(dst, csw...), StreamEncStructural
		}
	}
	if bestStart == 0 {
		return append(dst, fs.rawBuf[:bestLen]...), StreamEncTextLZ4
	}
	return append(dst, fs.lz4Dst[:bestLen]...), StreamEncTextLZ4
}

// DecodeTextLZ4Into decodes a StreamEncTextLZ4 column payload strictly
// fail-closed into dstBytes and dstRows with zero heap allocations once warm.
func DecodeTextLZ4Into(dstBytes []byte, dstRows [][]byte, lz4Buf, payload []byte, rowCount int) ([]byte, [][]byte, []byte, error) {
	if rowCount < 0 || rowCount > streamBatchMaxRows || len(payload) < csb2TextLZ4HeaderBytes {
		return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
	}
	mode := payload[0]
	rawLen := int(binary.LittleEndian.Uint32(payload[1:5]))
	if (mode != csb2TextLZ4ModeRaw && mode != csb2TextLZ4ModeFrontCoded) ||
		rawLen < 0 || rawLen > csb2MaxTextLZ4RawBytes {
		return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
	}
	if cap(lz4Buf) < rawLen {
		lz4Buf = make([]byte, rawLen)
	} else {
		lz4Buf = lz4Buf[:rawLen]
	}
	n, err := lz4.UncompressBlock(payload[csb2TextLZ4HeaderBytes:], lz4Buf)
	if err != nil || n != rawLen {
		return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
	}
	raw := lz4Buf[:n]

	if cap(dstRows) < rowCount {
		dstRows = make([][]byte, rowCount)
	} else {
		dstRows = dstRows[:rowCount]
	}
	dstBytes = dstBytes[:0]

	pos := 0
	if mode == csb2TextLZ4ModeRaw {
		if cap(dstBytes) < rawLen {
			dstBytes = make([]byte, 0, rawLen)
		}
		for i := range rowCount {
			if pos >= len(raw) {
				return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
			}
			var slen uint64
			if b := raw[pos]; b < 128 {
				slen = uint64(b)
				pos++
			} else {
				v, vn := binary.Uvarint(raw[pos:])
				if vn <= 0 {
					return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
				}
				slen = v
				pos += vn
			}
			if slen > uint64(len(raw)-pos) {
				return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
			}
			s := len(dstBytes)
			dstBytes = append(dstBytes, raw[pos:pos+int(slen)]...)
			dstRows[i] = dstBytes[s:]
			pos += int(slen)
		}
	} else {
		// Front-coded: rebuild full strings contiguously into dstBytes.
		prevStart, prevEnd := 0, 0
		for i := range rowCount {
			if pos >= len(raw) {
				return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
			}
			var lcp uint64
			if b := raw[pos]; b < 128 {
				lcp = uint64(b)
				pos++
			} else {
				v, vn := binary.Uvarint(raw[pos:])
				if vn <= 0 {
					return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
				}
				lcp = v
				pos += vn
			}
			if pos >= len(raw) {
				return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
			}
			var sufLen uint64
			if b := raw[pos]; b < 128 {
				sufLen = uint64(b)
				pos++
			} else {
				v, vn := binary.Uvarint(raw[pos:])
				if vn <= 0 {
					return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
				}
				sufLen = v
				pos += vn
			}
			prevLen := prevEnd - prevStart
			if lcp > uint64(prevLen) || sufLen > uint64(len(raw)-pos) {
				return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
			}
			rowLen := int(lcp) + int(sufLen)
			s := len(dstBytes)
			if cap(dstBytes)-s < rowLen {
				// Grow cleanly while preserving prev bytes before slicing.
				dstBytes = slices.Grow(dstBytes, rowLen)
			}
			dstBytes = dstBytes[:s+rowLen]
			copy(dstBytes[s:], dstBytes[prevStart:prevStart+int(lcp)])
			copy(dstBytes[s+int(lcp):], raw[pos:pos+int(sufLen)])
			pos += int(sufLen)
			prevStart, prevEnd = s, s+rowLen
			dstRows[i] = dstBytes[prevStart:prevEnd]
		}
	}

	if pos != len(raw) {
		return dstBytes, dstRows, lz4Buf, ErrStreamBatchCorrupt
	}
	return dstBytes, dstRows, lz4Buf, nil
}
