package codec

import (
	"encoding/binary"
	"errors"
)

const (
	// HexPackMagic identifies a 4-bit hex/UUID nibble-packed column frame.
	HexPackMagic = "HXP1"
	// HexPackVersion is the canonical format version.
	HexPackVersion uint8 = 1

	hxpHdrLen = 28

	hxpFlagUpper    uint8 = 1 << 0
	hxpFlagFixedLen uint8 = 1 << 1
	hxpFlagHasDash  uint8 = 1 << 2
)

// ErrHexPackCorrupt reports any magic, version, CRC32C, or bounds violation.
var ErrHexPackCorrupt = errors.New("codec: corrupt HXP1 hex-pack frame")

// HexPackFrame is an immutable, validated view over an HXP1 frame.
// Safe for concurrent read-only use.
type HexPackFrame struct {
	body        []byte
	digitsTable string
	dashMask    uint64 // bit i == 1 means decoded position i is '-'
	rowCount    uint32
	dataOff     uint32
	dataLen     uint32
	fixedLen    uint16 // full decoded byte length when fixed-length
	hexLen      uint16 // hex nibble count per row when fixed-length
	flags       uint8
}

// RowCount returns the number of encoded rows.
func (h *HexPackFrame) RowCount() int { return int(h.rowCount) }

func countHexLen(fixedLen int, hasDash bool, dashMask uint64) int {
	hexLen := 0
	for i := range fixedLen {
		if !hasDash || i >= 64 || (dashMask&(uint64(1)<<uint(i))) == 0 {
			hexLen++
		}
	}
	return hexLen
}

// TryEncodeHexPackInto attempts exact 4-bit nibble packing for rows consisting
// solely of lowercase hex or solely of uppercase hex (with optional constant
// '-' separator positions, e.g., UUIDv4). Returns (out, true) only when valid
// and strictly smaller than the raw byte total.
func TryEncodeHexPackInto(dst []byte, rows [][]byte) ([]byte, bool) {
	n := len(rows)
	if n == 0 {
		return dst[:0], false
	}
	rawBytes := 0
	for _, r := range rows {
		rawBytes += len(r)
	}
	if rawBytes < 64 {
		return dst[:0], false
	}

	upper, caseDecided := false, false
	fixedLen := len(rows[0])
	allFixed, hasDash := true, false
	var dashMask uint64
	for ri, r := range rows {
		if len(r) != fixedLen {
			allFixed = false
		}
		if len(r) == 0 && allFixed {
			continue
		}
		if ri == 0 && len(r) <= 64 {
			for i, b := range r {
				if b == '-' {
					hasDash = true
					dashMask |= uint64(1) << uint(i)
				}
			}
		}
		for i, b := range r {
			isDash := hasDash && allFixed && i < 64 && (dashMask&(uint64(1)<<uint(i))) != 0
			if b == '-' {
				if !isDash {
					return dst[:0], false
				}
				continue
			}
			if isDash {
				return dst[:0], false
			}
			if b >= '0' && b <= '9' {
				continue
			}
			if !caseDecided {
				if b >= 'a' && b <= 'f' {
					caseDecided = true
					continue
				}
				if b >= 'A' && b <= 'F' {
					upper, caseDecided = true, true
					continue
				}
				return dst[:0], false
			}
			if _, ok := hexCharVal(b, upper); !ok {
				return dst[:0], false
			}
		}
	}
	if hasDash && (!allFixed || fixedLen > 64) {
		return dst[:0], false
	}

	var flags uint8
	if upper {
		flags |= hxpFlagUpper
	}
	if hasDash {
		flags |= hxpFlagHasDash
	}
	var totalNibbles, offsBytes uint64
	if allFixed && fixedLen <= 65535 {
		flags |= hxpFlagFixedLen
		totalNibbles = uint64(n) * uint64(countHexLen(fixedLen, hasDash, dashMask))
	} else {
		offsBytes = (uint64(n) + 1) * 4
		for _, r := range rows {
			totalNibbles += uint64(len(r))
		}
	}
	bodyLen := offsBytes + (totalNibbles+1)/2
	total := uint64(hxpHdrLen) + bodyLen + uint64(frameCRCLen)
	if total >= uint64(rawBytes) {
		return dst[:0], false
	}

	out := growBytes(dst, int(total))
	body := out[hxpHdrLen : hxpHdrLen+int(bodyLen)]
	clear(body)
	data := body[int(offsBytes):]
	var wp uint64
	for i, r := range rows {
		if offsBytes > 0 {
			binary.LittleEndian.PutUint32(body[i*4:], uint32(wp))
		}
		for j, b := range r {
			if hasDash && j < 64 && (dashMask&(uint64(1)<<uint(j))) != 0 {
				continue
			}
			nib, _ := hexCharVal(b, upper)
			if wp&1 == 0 {
				data[int(wp>>1)] |= nib << 4
			} else {
				data[int(wp>>1)] |= nib
			}
			wp++
		}
	}
	if offsBytes > 0 {
		binary.LittleEndian.PutUint32(body[n*4:], uint32(wp))
	}

	copy(out[0:4], HexPackMagic)
	out[4], out[5] = HexPackVersion, flags
	binary.LittleEndian.PutUint16(out[6:8], uint16(fixedLen))
	binary.LittleEndian.PutUint32(out[8:12], uint32(n))
	binary.LittleEndian.PutUint64(out[12:20], dashMask)
	binary.LittleEndian.PutUint32(out[20:24], uint32(bodyLen))
	putFrameCRCs(out, hxpHdrLen)
	return out, true
}

// OpenHexPack strictly validates an HXP1 frame (magic, version, header/body
// Castagnoli CRC32C, bounds) and returns an immutable read view.
func OpenHexPack(data []byte) (*HexPackFrame, error) {
	h := &HexPackFrame{}
	if err := h.Open(data); err != nil {
		return nil, err
	}
	return h, nil
}

// Open strictly validates an HXP1 frame and populates dst with zero
// heap allocations.
func (dst *HexPackFrame) Open(data []byte) error {
	if dst == nil || !validFrameHeader(data, HexPackMagic, HexPackVersion, hxpHdrLen) {
		return ErrHexPackCorrupt
	}
	flags := data[5]
	if flags&^(hxpFlagUpper|hxpFlagFixedLen|hxpFlagHasDash) != 0 {
		return ErrHexPackCorrupt
	}
	fixedLen := binary.LittleEndian.Uint16(data[6:8])
	rowCount := binary.LittleEndian.Uint32(data[8:12])
	dashMask := binary.LittleEndian.Uint64(data[12:20])
	bodyLen := binary.LittleEndian.Uint32(data[20:24])
	body, ok := checkedFrameBody(data, hxpHdrLen, bodyLen)
	if !ok {
		return ErrHexPackCorrupt
	}
	digits := hexDigitsLower
	if flags&hxpFlagUpper != 0 {
		digits = hexDigitsUpper
	}
	*dst = HexPackFrame{
		body: body, flags: flags, rowCount: rowCount,
		fixedLen: fixedLen, dashMask: dashMask, digitsTable: digits,
	}
	if flags&hxpFlagFixedLen != 0 {
		hexLen := countHexLen(int(fixedLen), flags&hxpFlagHasDash != 0, dashMask)
		dst.hexLen = uint16(hexLen)
		if (uint64(rowCount)*uint64(hexLen)+1)/2 != uint64(bodyLen) {
			return ErrHexPackCorrupt
		}
		dst.dataLen = bodyLen
		return nil
	}
	offsBytes := (uint64(rowCount) + 1) * 4
	if offsBytes > uint64(bodyLen) {
		return ErrHexPackCorrupt
	}
	dst.dataOff = uint32(offsBytes)
	dst.dataLen = bodyLen - uint32(offsBytes)
	lastNib := binary.LittleEndian.Uint32(body[int(rowCount)*4:])
	if (uint64(lastNib)+1)/2 > uint64(dst.dataLen) {
		return ErrHexPackCorrupt
	}
	return nil
}

// DecodeAtInto decodes row in O(1) into dst[:0] with 0 B/op, 0 allocs/op warm.
func (h *HexPackFrame) DecodeAtInto(dst []byte, row int) ([]byte, error) {
	if row < 0 || uint32(row) >= h.rowCount {
		return dst[:0], ErrHexPackCorrupt
	}
	data := h.body[h.dataOff : h.dataOff+h.dataLen]
	digits := h.digitsTable
	if h.flags&hxpFlagFixedLen != 0 {
		start := uint64(row) * uint64(h.hexLen)
		hasDash := h.flags&hxpFlagHasDash != 0
		need := int(h.fixedLen)
		out := resizeScratch(dst[:0], need)
		if !hasDash && start&1 == 0 {
			byteStart := int(start >> 1)
			pairs := need >> 1
			for p := range pairs {
				b := data[byteStart+p]
				out[p*2], out[p*2+1] = digits[b>>4], digits[b&0x0f]
			}
			if need&1 != 0 {
				out[need-1] = digits[data[byteStart+pairs]>>4]
			}
			return out, nil
		}
		nib := start
		for i := range need {
			if hasDash && i < 64 && (h.dashMask&(uint64(1)<<uint(i))) != 0 {
				out[i] = '-'
				continue
			}
			b := data[int(nib>>1)]
			if nib&1 == 0 {
				out[i] = digits[b>>4]
			} else {
				out[i] = digits[b&0x0f]
			}
			nib++
		}
		return out, nil
	}
	lo := binary.LittleEndian.Uint32(h.body[row*4:])
	hi := binary.LittleEndian.Uint32(h.body[(row+1)*4:])
	if hi < lo || (uint64(hi)+1)/2 > uint64(h.dataLen) {
		return dst[:0], ErrHexPackCorrupt
	}
	return appendDecodedHex(dst[:0], data, int(lo), int(hi-lo), digits), nil
}
