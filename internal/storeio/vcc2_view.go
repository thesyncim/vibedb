package storeio

import (
	"cmp"
	"encoding/binary"
	"math/bits"
	"slices"
)

// --- Zero-Copy Fail-Closed Reader --------------------------------------------

type vcc2ColMeta struct {
	kind         VCC2ColKind
	enc          uint8
	parent       int
	bitWidth     uint8
	bodyOff      uint32
	dataEnd      uint32
	dictCount    uint32
	excCount     uint32
	baseInt      int64
	mul          int64
	div          uint32
	packedOff    uint32
	packedLen    uint32
	excOff       uint32
	dictOffStart uint32
	dictBytesOff uint32
	dictBytesLen uint32
	codesOff     uint32
	mapLen       uint32
	mapOff       uint32
	rawOffStart  uint32
	rawBytesOff  uint32
	subFlags     uint8
	secondInt    int64
	resOff       uint32
	resLen       uint32
	excPayLen    uint32
	mapPayLen    uint32
	dictLenOff   uint32
	dictLenLen   uint32
	quadOff      [4]uint32
	quadLen      [4]uint32
	hexFixed     uint16
	hexDash      uint64
}

// VCC2View is a zero-copy, zero-unsafe, fail-closed reader over a VCC2 MST frame.
type VCC2View struct {
	raw         []byte
	payload     []byte
	rows        int
	colCount    int
	edgeCount   int
	cols        [VCCMaxCols]vcc2ColMeta
	decodeOrder [VCCMaxCols]int
}

// Rows returns the row count.
func (v *VCC2View) Rows() int { return v.rows }

// ColCount returns the column count.
func (v *VCC2View) ColCount() int { return v.colCount }

// EdgeCount returns the number of MST-compressed child columns.
func (v *VCC2View) EdgeCount() int { return v.edgeCount }

// Parent returns column col's parent column index, or -1 if col is a root.
func (v *VCC2View) Parent(col int) int {
	if col < 0 || col >= v.colCount {
		return -1
	}
	return v.cols[col].parent
}

// Encoding returns column col's physical encoding tag.
func (v *VCC2View) Encoding(col int) uint8 {
	if col < 0 || col >= v.colCount {
		return 0
	}
	return v.cols[col].enc
}

// ColumnMeta returns validated zero-copy column metadata for col without
// requiring callers to re-parse frame headers or directory entries.
func (v *VCC2View) ColumnMeta(col int) (VCCColMeta, bool) {
	if v == nil || col < 0 || col >= v.colCount {
		return VCCColMeta{}, false
	}
	cm := &v.cols[col]
	return VCCColMeta{
		Kind:      cm.kind,
		Encoding:  cm.enc,
		Parent:    cm.parent,
		BitWidth:  cm.bitWidth,
		DictCount: cm.dictCount,
		ExcCount:  cm.excCount,
		Mul:       cm.mul,
		Div:       cm.div,
		Bias:      cm.baseInt,
	}, true
}

// OpenVCC2ViewInto strictly validates magic, version, flags, exact length,
// Castagnoli CRC32C, acyclic MST parent links (rejecting cycles with ErrVCC2Cycle),
// contiguous non-overlapping offsets, and every inner section before populating dst.
func OpenVCC2ViewInto(src []byte, dst *VCC2View) error {
	if dst == nil {
		return ErrVCC2Corrupt
	}
	*dst = VCC2View{}
	if len(src) < vcc2HeaderLen+vcc2TrailerLen {
		return ErrVCC2Corrupt
	}
	if src[0] != vcc2Magic0 || src[1] != vcc2Magic1 || src[2] != vcc2Magic2 || src[3] != vcc2Magic3 {
		return ErrVCC2Corrupt
	}
	if src[4] != vcc2Version || src[5] != 0 {
		return ErrVCC2Corrupt
	}
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	rowsU := binary.LittleEndian.Uint32(src[8:12])
	payloadLen := int(binary.LittleEndian.Uint32(src[12:16]))
	edgeCount := int(binary.LittleEndian.Uint16(src[16:18]))
	res16 := binary.LittleEndian.Uint16(src[18:20])
	res32 := binary.LittleEndian.Uint32(src[20:24])
	if colCount <= 0 || colCount > VCCMaxCols || rowsU > vcc2MaxRows || res16 != 0 || res32 != 0 {
		return ErrVCC2Corrupt
	}
	if uint64(vcc2HeaderLen)+uint64(payloadLen)+uint64(vcc2TrailerLen) != uint64(len(src)) {
		return ErrVCC2Corrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[vcc2HeaderLen+payloadLen:])
	if PageChecksum(src[:vcc2HeaderLen+payloadLen]) != wantCRC {
		return ErrVCC2Corrupt
	}
	payload := src[vcc2HeaderLen : vcc2HeaderLen+payloadLen]
	dirLen := colCount * vcc2DirEntryLen
	if payloadLen < dirLen {
		return ErrVCC2Corrupt
	}
	rows := int(rowsU)
	actualEdges := 0
	var parents [VCCMaxCols]int
	type byteSpan struct {
		start, end int
	}
	var spans [VCCMaxCols]byteSpan

	for c := range colCount {
		de := payload[c*vcc2DirEntryLen : (c+1)*vcc2DirEntryLen]
		kind := VCC2ColKind(de[0])
		enc := de[1]
		parent := int(int8(de[2]))
		bw := de[3]
		off := int(binary.LittleEndian.Uint32(de[4:8]))
		dLen := int(binary.LittleEndian.Uint32(de[8:12]))
		dictN := binary.LittleEndian.Uint32(de[12:16])
		excN := binary.LittleEndian.Uint32(de[16:20])

		if parent < -1 || parent >= colCount || parent == c {
			return ErrVCC2Cycle
		}
		if off < dirLen || dLen < 0 || uint64(off)+uint64(dLen) > uint64(payloadLen) {
			return ErrVCC2Corrupt
		}
		spans[c] = byteSpan{start: off, end: off + dLen}
		if parent >= 0 {
			actualEdges++
		}
		parents[c] = parent
		end := off + dLen
		cm := vcc2ColMeta{
			kind:      kind,
			enc:       enc,
			parent:    parent,
			bitWidth:  bw,
			bodyOff:   uint32(off),
			dataEnd:   uint32(end),
			dictCount: dictN,
			excCount:  excN,
		}

		switch kind {
		case VCC2Int64:
			switch enc {
			case VCCEncIntConst:
				if parent != -1 {
					return ErrVCC2Corrupt
				}
				if rows == 0 {
					if off != end {
						return ErrVCC2Corrupt
					}
					break
				}
				if off+8 != end {
					return ErrVCC2Corrupt
				}
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off : off+8]))
			case VCCEncIntFOR:
				if parent != -1 || off+9 > end || bw > 64 {
					return ErrVCC2Corrupt
				}
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off : off+8]))
				if payload[off+8] != bw {
					return ErrVCC2Corrupt
				}
				pLen := vccPackedBytes(rows, bw)
				if off+9+pLen != end {
					return ErrVCC2Corrupt
				}
				cm.packedOff = uint32(off + 9)
				cm.packedLen = uint32(pLen)
			case VCCEncIntAffine:
				if parent < 0 || off+26 > end || bw > 64 {
					return ErrVCC2Corrupt
				}
				if int(payload[off]) != parent || payload[off+1] != bw {
					return ErrVCC2Corrupt
				}
				cm.div = binary.LittleEndian.Uint32(payload[off+2 : off+6])
				if cm.div == 0 {
					return ErrVCC2Corrupt
				}
				cm.mul = int64(binary.LittleEndian.Uint64(payload[off+6 : off+14]))
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off+14 : off+22]))
				if binary.LittleEndian.Uint32(payload[off+22:off+26]) != excN || int(excN) > rows {
					return ErrVCC2Corrupt
				}
				pLen := vccPackedBytes(rows, bw)
				excBytes := uint64(excN) * 12
				if uint64(off+26)+uint64(pLen)+excBytes != uint64(end) {
					return ErrVCC2Corrupt
				}
				cm.packedOff = uint32(off + 26)
				cm.packedLen = uint32(pLen)
				cm.excOff = uint32(off + 26 + pLen)
				if !vccValidateExcRows(payload[cm.excOff:end], int(excN), rows, 12) {
					return ErrVCC2Corrupt
				}
			case VCCEncIntFORRANS:
				if parent != -1 || off+10 > end || bw == 0 || bw > 64 {
					return ErrVCC2Corrupt
				}
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off : off+8]))
				if payload[off+8] != bw {
					return ErrVCC2Corrupt
				}
				flags := payload[off+9]
				if flags&^vcc2IntFORFlagU8 != 0 {
					return ErrVCC2Corrupt
				}
				if flags&vcc2IntFORFlagU8 != 0 && bw > 8 {
					return ErrVCC2Corrupt
				}
				wantLen := vccPackedBytes(rows, bw)
				if flags&vcc2IntFORFlagU8 != 0 {
					wantLen = rows
				}
				rOff := off + 10
				if !vcc2ValidateVRA1Span(payload[rOff:end], wantLen) {
					return ErrVCC2Corrupt
				}
				cm.subFlags = flags
				cm.resOff = uint32(rOff)
				cm.resLen = uint32(end - rOff)
			case VCCEncIntDeltaFORRANS:
				if parent != -1 || off+1 > end || bw > 64 {
					return ErrVCC2Corrupt
				}
				flags := payload[off]
				if flags&^(vcc2DeltaOrder2|vcc2DeltaRANS|vcc2DeltaU8) != 0 {
					return ErrVCC2Corrupt
				}
				order := 1
				if flags&vcc2DeltaOrder2 != 0 {
					order = 2
				}
				if rows <= order {
					return ErrVCC2Corrupt
				}
				if flags&vcc2DeltaU8 != 0 && (flags&vcc2DeltaRANS == 0 || bw > 8) {
					return ErrVCC2Corrupt
				}
				hdrLen := 1 + 8*order + 8 + 1
				if off+hdrLen > end {
					return ErrVCC2Corrupt
				}
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off+1 : off+9]))
				cur := off + 9
				if order == 2 {
					cm.secondInt = int64(binary.LittleEndian.Uint64(payload[cur : cur+8]))
					cur += 8
				}
				cm.mul = int64(binary.LittleEndian.Uint64(payload[cur : cur+8]))
				if payload[cur+8] != bw {
					return ErrVCC2Corrupt
				}
				rOff := off + hdrLen
				rLen := end - rOff
				dLen := rows - order
				if bw == 0 {
					if rLen != 0 {
						return ErrVCC2Corrupt
					}
				} else if flags&vcc2DeltaRANS != 0 {
					wantLen := vccPackedBytes(dLen, bw)
					if flags&vcc2DeltaU8 != 0 {
						wantLen = dLen
					}
					if !vcc2ValidateVRA1Span(payload[rOff:end], wantLen) {
						return ErrVCC2Corrupt
					}
				} else if rLen != vccPackedBytes(dLen, bw) {
					return ErrVCC2Corrupt
				}
				cm.subFlags = flags
				cm.resOff = uint32(rOff)
				cm.resLen = uint32(rLen)
			case VCCEncIntDictRANS:
				if parent != -1 || off+2 > end {
					return ErrVCC2Corrupt
				}
				dc := int(binary.LittleEndian.Uint16(payload[off : off+2]))
				if dc == 0 || dc > 256 {
					return ErrVCC2Corrupt
				}
				dictEnd := off + 2 + dc*8
				if dictEnd > end {
					return ErrVCC2Corrupt
				}
				if !vcc2ValidateVRA1Span(payload[dictEnd:end], rows) {
					return ErrVCC2Corrupt
				}
				cm.dictCount = uint32(dc)
				cm.dictBytesOff = uint32(off + 2)
				cm.resOff = uint32(dictEnd)
				cm.resLen = uint32(end - dictEnd)
			case VCCEncIntAffineV2:
				if parent < 0 || off+31 > end || bw > 64 {
					return ErrVCC2Corrupt
				}
				if int(payload[off]) != parent || payload[off+2] != bw {
					return ErrVCC2Corrupt
				}
				flags := payload[off+1]
				if flags&^(vcc2AffFlagRound|vcc2AffFlagRANS|vcc2AffFlagU8) != 0 {
					return ErrVCC2Corrupt
				}
				if flags&vcc2AffFlagU8 != 0 && (flags&vcc2AffFlagRANS == 0 || bw > 8) {
					return ErrVCC2Corrupt
				}
				cm.div = binary.LittleEndian.Uint32(payload[off+3 : off+7])
				if cm.div == 0 {
					return ErrVCC2Corrupt
				}
				cm.mul = int64(binary.LittleEndian.Uint64(payload[off+7 : off+15]))
				cm.baseInt = int64(binary.LittleEndian.Uint64(payload[off+15 : off+23]))
				if binary.LittleEndian.Uint32(payload[off+23:off+27]) != excN || int(excN) > rows {
					return ErrVCC2Corrupt
				}
				rLen := int(binary.LittleEndian.Uint32(payload[off+27 : off+31]))
				excBytes := uint64(excN) * 12
				if uint64(off+31)+uint64(rLen)+excBytes != uint64(end) {
					return ErrVCC2Corrupt
				}
				rOff := off + 31
				if bw == 0 {
					if rLen != 0 {
						return ErrVCC2Corrupt
					}
				} else if flags&vcc2AffFlagRANS != 0 {
					wantLen := vccPackedBytes(rows, bw)
					if flags&vcc2AffFlagU8 != 0 {
						wantLen = rows
					}
					if !vcc2ValidateVRA1Span(payload[rOff:rOff+rLen], wantLen) {
						return ErrVCC2Corrupt
					}
				} else if rLen != vccPackedBytes(rows, bw) {
					return ErrVCC2Corrupt
				}
				cm.subFlags = flags
				cm.resOff = uint32(rOff)
				cm.resLen = uint32(rLen)
				cm.excOff = uint32(rOff + rLen)
				if !vccValidateExcRows(payload[cm.excOff:end], int(excN), rows, 12) {
					return ErrVCC2Corrupt
				}
			default:
				return ErrVCC2Corrupt
			}
		case VCC2String:
			switch enc {
			case VCCEncStrRaw:
				if parent != -1 {
					return ErrVCC2Corrupt
				}
				offBytes := (rows + 1) * 4
				if off+offBytes > end {
					return ErrVCC2Corrupt
				}
				prev, ok := vccValidateOffsets(payload[off:off+offBytes], rows)
				if !ok || uint64(off+offBytes)+uint64(prev) != uint64(end) {
					return ErrVCC2Corrupt
				}
				cm.rawOffStart = uint32(off)
				cm.rawBytesOff = uint32(off + offBytes)
			case VCCEncStrDict:
				if parent != -1 || off+2 > end {
					return ErrVCC2Corrupt
				}
				dc := int(binary.LittleEndian.Uint16(payload[off : off+2]))
				if uint32(dc) != dictN {
					return ErrVCC2Corrupt
				}
				offStart := off + 2
				offBytes := (dc + 1) * 4
				if offStart+offBytes > end {
					return ErrVCC2Corrupt
				}
				prev, ok := vccValidateOffsets(payload[offStart:offStart+offBytes], dc)
				if !ok {
					return ErrVCC2Corrupt
				}
				bytesOff := offStart + offBytes
				codeB := 1
				if dc > 256 {
					codeB = 2
				}
				codesOff := bytesOff + int(prev)
				if uint64(codesOff)+uint64(rows)*uint64(codeB) != uint64(end) {
					return ErrVCC2Corrupt
				}
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(bytesOff)
				cm.dictBytesLen = prev
				cm.codesOff = uint32(codesOff)
			case VCCEncStrFDFromDict:
				if parent < 0 || off+3 > end {
					return ErrVCC2Corrupt
				}
				if int(payload[off]) != parent {
					return ErrVCC2Corrupt
				}
				dc := int(binary.LittleEndian.Uint16(payload[off+1 : off+3]))
				if dc == 0 || uint32(dc) != dictN {
					return ErrVCC2Corrupt
				}
				offStart := off + 3
				offBytes := (dc + 1) * 4
				if offStart+offBytes > end {
					return ErrVCC2Corrupt
				}
				prev, ok := vccValidateOffsets(payload[offStart:offStart+offBytes], dc)
				if !ok {
					return ErrVCC2Corrupt
				}
				bytesOff := offStart + offBytes
				mapLenOff := bytesOff + int(prev)
				if mapLenOff+4 > end {
					return ErrVCC2Corrupt
				}
				mapLen := int(binary.LittleEndian.Uint32(payload[mapLenOff : mapLenOff+4]))
				codeB := 1
				if dc > 256 {
					codeB = 2
				}
				mapOff := mapLenOff + 4
				excCountOff := mapOff + mapLen*codeB
				if excCountOff+4 > end {
					return ErrVCC2Corrupt
				}
				gotExc := binary.LittleEndian.Uint32(payload[excCountOff : excCountOff+4])
				if gotExc != excN || int(excN) > rows {
					return ErrVCC2Corrupt
				}
				excOff := excCountOff + 4
				if uint64(excOff)+uint64(excN)*6 != uint64(end) {
					return ErrVCC2Corrupt
				}
				for mi := range mapLen {
					var code int
					if codeB == 1 {
						code = int(payload[mapOff+mi])
					} else {
						code = int(binary.LittleEndian.Uint16(payload[mapOff+mi*2:]))
					}
					if code >= dc {
						return ErrVCC2Corrupt
					}
				}
				if !vccValidateExcRows(payload[excOff:end], int(excN), rows, 6) {
					return ErrVCC2Corrupt
				}
				for ei := range int(excN) {
					ec := int(binary.LittleEndian.Uint16(payload[excOff+ei*6+4:]))
					if ec >= dc {
						return ErrVCC2Corrupt
					}
				}
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(bytesOff)
				cm.dictBytesLen = prev
				cm.mapLen = uint32(mapLen)
				cm.mapOff = uint32(mapOff)
				cm.excOff = uint32(excOff)
			case VCCEncStrRawRANS:
				if parent != -1 || off+5 > end {
					return ErrVCC2Corrupt
				}
				offMode := payload[off]
				offPayLen := int(binary.LittleEndian.Uint32(payload[off+1 : off+5]))
				offPayStart := off + 5
				if uint64(offPayStart)+uint64(offPayLen)+4 > uint64(end) {
					return ErrVCC2Corrupt
				}
				switch offMode {
				case vcc2StrRawOffFixed:
					if offPayLen != 4 {
						return ErrVCC2Corrupt
					}
				case vcc2StrRawOffU8:
					if !vcc2ValidateVRA1Span(payload[offPayStart:offPayStart+offPayLen], rows) {
						return ErrVCC2Corrupt
					}
				case vcc2StrRawOffRaw:
					if offPayLen != (rows+1)*4 {
						return ErrVCC2Corrupt
					}
					if _, ok := vccValidateOffsets(payload[offPayStart:offPayStart+offPayLen], rows); !ok {
						return ErrVCC2Corrupt
					}
				default:
					return ErrVCC2Corrupt
				}
				bLenOff := offPayStart + offPayLen
				bLen := int(binary.LittleEndian.Uint32(payload[bLenOff : bLenOff+4]))
				bStart := bLenOff + 4
				if uint64(bStart)+uint64(bLen) != uint64(end) {
					return ErrVCC2Corrupt
				}
				if bLen < ransMinFrame || string(payload[bStart:bStart+4]) != ransMagic || payload[bStart+5] != 0 || RANSMode(payload[bStart+4]) > RANSModeXorRANS {
					return ErrVCC2Corrupt
				}
				cm.subFlags = offMode
				cm.dictLenOff = uint32(offPayStart)
				cm.dictLenLen = uint32(offPayLen)
				cm.resOff = uint32(bStart)
				cm.resLen = uint32(bLen)
			case VCCEncStrDictRANS:
				if parent != -1 || off+2 > end {
					return ErrVCC2Corrupt
				}
				dc := int(binary.LittleEndian.Uint16(payload[off : off+2]))
				if dc == 0 || uint32(dc) != dictN {
					return ErrVCC2Corrupt
				}
				offStart := off + 2
				offBytes := (dc + 1) * 4
				if offStart+offBytes > end {
					return ErrVCC2Corrupt
				}
				prev, ok := vccValidateOffsets(payload[offStart:offStart+offBytes], dc)
				if !ok {
					return ErrVCC2Corrupt
				}
				bytesOff := offStart + offBytes
				modeOff := bytesOff + int(prev)
				if uint64(modeOff)+5 > uint64(end) {
					return ErrVCC2Corrupt
				}
				mode := payload[modeOff]
				cLen := int(binary.LittleEndian.Uint32(payload[modeOff+1 : modeOff+5]))
				cOff := modeOff + 5
				if uint64(cOff)+uint64(cLen) != uint64(end) {
					return ErrVCC2Corrupt
				}
				switch mode {
				case vcc2StrDictModeU8RANS:
					if dc > 256 || !vcc2ValidateVRA1Span(payload[cOff:end], rows) {
						return ErrVCC2Corrupt
					}
				case vcc2StrDictModeU16Split:
					if dc <= 256 || cLen < 4 {
						return ErrVCC2Corrupt
					}
					hiLen := int(binary.LittleEndian.Uint32(payload[cOff : cOff+4]))
					if uint64(cOff+4)+uint64(hiLen) > uint64(end) {
						return ErrVCC2Corrupt
					}
					if !vcc2ValidateVRA1Span(payload[cOff+4:cOff+4+hiLen], rows) {
						return ErrVCC2Corrupt
					}
					if !vcc2ValidateVRA1Span(payload[cOff+4+hiLen:end], rows) {
						return ErrVCC2Corrupt
					}
				case vcc2StrDictModeBitpack:
					bwDict := uint8(bits.Len(uint(dc - 1)))
					if dc <= 256 || bwDict == 0 || bwDict >= 16 || cLen != vccPackedBytes(rows, bwDict) {
						return ErrVCC2Corrupt
					}
					cm.bitWidth = bwDict
				case vcc2StrDictModeBitpackRANS:
					bwDict := uint8(bits.Len(uint(dc - 1)))
					if dc <= 256 || bwDict == 0 || bwDict >= 16 || !vcc2ValidateVRA1Span(payload[cOff:end], vccPackedBytes(rows, bwDict)) {
						return ErrVCC2Corrupt
					}
					cm.bitWidth = bwDict
				default:
					return ErrVCC2Corrupt
				}
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(bytesOff)
				cm.dictBytesLen = prev
				cm.subFlags = mode
				cm.resOff = uint32(cOff)
				cm.resLen = uint32(cLen)
			case VCCEncStrFDFromDictRANS:
				if parent < 0 || off+3 > end {
					return ErrVCC2Corrupt
				}
				if int(payload[off]) != parent {
					return ErrVCC2Corrupt
				}
				dc := int(binary.LittleEndian.Uint16(payload[off+1 : off+3]))
				if dc == 0 || uint32(dc) != dictN {
					return ErrVCC2Corrupt
				}
				offStart := off + 3
				offBytes := (dc + 1) * 4
				if offStart+offBytes > end {
					return ErrVCC2Corrupt
				}
				prev, ok := vccValidateOffsets(payload[offStart:offStart+offBytes], dc)
				if !ok {
					return ErrVCC2Corrupt
				}
				bytesOff := offStart + offBytes
				fOff := bytesOff + int(prev)
				if uint64(fOff)+9 > uint64(end) {
					return ErrVCC2Corrupt
				}
				flags := payload[fOff]
				if flags&^(vcc2FDFlagMapRANS|vcc2FDFlagExcRANS) != 0 {
					return ErrVCC2Corrupt
				}
				mapLen := int(binary.LittleEndian.Uint32(payload[fOff+1 : fOff+5]))
				mapPayLen := int(binary.LittleEndian.Uint32(payload[fOff+5 : fOff+9]))
				mapOff := fOff + 9
				if uint64(mapOff)+uint64(mapPayLen)+4 > uint64(end) {
					return ErrVCC2Corrupt
				}
				codeB := 1
				if dc > 256 {
					codeB = 2
				}
				if flags&vcc2FDFlagMapRANS != 0 {
					if !vcc2ValidateVRA1Span(payload[mapOff:mapOff+mapPayLen], mapLen*codeB) {
						return ErrVCC2Corrupt
					}
				} else {
					if mapPayLen != mapLen*codeB {
						return ErrVCC2Corrupt
					}
					for mi := range mapLen {
						var code int
						if codeB == 1 {
							code = int(payload[mapOff+mi])
						} else {
							code = int(binary.LittleEndian.Uint16(payload[mapOff+mi*2:]))
						}
						if code >= dc {
							return ErrVCC2Corrupt
						}
					}
				}
				excCountOff := mapOff + mapPayLen
				gotExc := binary.LittleEndian.Uint32(payload[excCountOff : excCountOff+4])
				if gotExc != excN || int(excN) > rows {
					return ErrVCC2Corrupt
				}
				excOff := excCountOff + 4
				if flags&vcc2FDFlagExcRANS != 0 {
					if excN == 0 || uint64(excOff)+4 > uint64(end) {
						return ErrVCC2Corrupt
					}
					rRowLen := int(binary.LittleEndian.Uint32(payload[excOff : excOff+4]))
					rRowOff := excOff + 4
					if uint64(rRowOff)+uint64(rRowLen) > uint64(end) {
						return ErrVCC2Corrupt
					}
					if !vcc2ValidateVRA1Span(payload[rRowOff:rRowOff+rRowLen], int(excN)*4) {
						return ErrVCC2Corrupt
					}
					if !vcc2ValidateVRA1Span(payload[rRowOff+rRowLen:end], int(excN)*2) {
						return ErrVCC2Corrupt
					}
				} else {
					if uint64(excOff)+uint64(excN)*6 != uint64(end) {
						return ErrVCC2Corrupt
					}
					if !vccValidateExcRows(payload[excOff:end], int(excN), rows, 6) {
						return ErrVCC2Corrupt
					}
					for ei := range int(excN) {
						ec := int(binary.LittleEndian.Uint16(payload[excOff+ei*6+4:]))
						if ec >= dc {
							return ErrVCC2Corrupt
						}
					}
				}
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(bytesOff)
				cm.dictBytesLen = prev
				cm.subFlags = flags
				cm.mapLen = uint32(mapLen)
				cm.mapOff = uint32(mapOff)
				cm.mapPayLen = uint32(mapPayLen)
				cm.excOff = uint32(excOff)
				cm.excPayLen = uint32(end - excOff)
			case VCCEncStrHexPack:
				if parent != -1 || off+11 > end {
					return ErrVCC2Corrupt
				}
				flags := payload[off]
				if flags&^(vcc2HexFlagUpper|vcc2HexFlagFixedLen|vcc2HexFlagHasDash) != 0 {
					return ErrVCC2Corrupt
				}
				fixedLen := binary.LittleEndian.Uint16(payload[off+1 : off+3])
				dashMask := binary.LittleEndian.Uint64(payload[off+3 : off+11])
				dataOff := off + 11
				if flags&vcc2HexFlagFixedLen != 0 {
					if flags&vcc2HexFlagHasDash != 0 && fixedLen > 64 {
						return ErrVCC2Corrupt
					}
					hexLen := 0
					for i := range int(fixedLen) {
						if flags&vcc2HexFlagHasDash == 0 || i >= 64 || (dashMask&(uint64(1)<<uint(i))) == 0 {
							hexLen++
						}
					}
					needBytes := int((uint64(rows)*uint64(hexLen) + 1) / 2)
					if dataOff+needBytes != end {
						return ErrVCC2Corrupt
					}
					cm.resOff = uint32(dataOff)
					cm.resLen = uint32(needBytes)
				} else {
					if flags&vcc2HexFlagHasDash != 0 {
						return ErrVCC2Corrupt
					}
					offBytes := (rows + 1) * 4
					if dataOff+offBytes > end {
						return ErrVCC2Corrupt
					}
					prev, ok := vccValidateOffsets(payload[dataOff:dataOff+offBytes], rows)
					if !ok {
						return ErrVCC2Corrupt
					}
					needBytes := int((uint64(prev) + 1) / 2)
					if dataOff+offBytes+needBytes != end {
						return ErrVCC2Corrupt
					}
					cm.rawOffStart = uint32(dataOff)
					cm.resOff = uint32(dataOff + offBytes)
					cm.resLen = uint32(needBytes)
				}
				cm.subFlags = flags
				cm.hexFixed = fixedLen
				cm.hexDash = dashMask
			case VCCEncStrDotQuad:
				if parent != -1 {
					return ErrVCC2Corrupt
				}
				cur := off
				for pi := range 4 {
					if cur+4 > end {
						return ErrVCC2Corrupt
					}
					pLen := int(binary.LittleEndian.Uint32(payload[cur : cur+4]))
					cur += 4
					if uint64(cur)+uint64(pLen) > uint64(end) {
						return ErrVCC2Corrupt
					}
					if !vcc2ValidateVRA1Span(payload[cur:cur+pLen], rows) {
						return ErrVCC2Corrupt
					}
					cm.quadOff[pi] = uint32(cur)
					cm.quadLen[pi] = uint32(pLen)
					cur += pLen
				}
				if cur != end {
					return ErrVCC2Corrupt
				}
			default:
				return ErrVCC2Corrupt
			}
		default:
			return ErrVCC2Corrupt
		}
		dst.cols[c] = cm
	}

	// Verify exact contiguous non-overlapping column layout (columns may appear in DecodeOrder).
	spanSlice := spans[:colCount]
	slices.SortFunc(spanSlice, func(a, b byteSpan) int {
		if a.start != b.start {
			return cmp.Compare(a.start, b.start)
		}
		return cmp.Compare(a.end, b.end)
	})
	cursor := dirLen
	for _, sp := range spanSlice {
		if sp.start != cursor {
			return ErrVCC2Corrupt
		}
		cursor = sp.end
	}
	if cursor != payloadLen || actualEdges != edgeCount {
		return ErrVCC2Corrupt
	}
	// Verify MST is strictly acyclic and every parent has matching dict type/size.
	orderLen, err := vcc2TopoOrderInto(parents[:colCount], dst.decodeOrder[:0])
	if err != nil || orderLen != colCount {
		if err != nil {
			return err
		}
		return ErrVCC2Cycle
	}
	for c := range colCount {
		cm := &dst.cols[c]
		if cm.enc == VCCEncIntAffine || cm.enc == VCCEncIntAffineV2 {
			if dst.cols[cm.parent].kind != VCC2Int64 {
				return ErrVCC2Corrupt
			}
		} else if cm.enc == VCCEncStrFDFromDict || cm.enc == VCCEncStrFDFromDictRANS {
			pcm := &dst.cols[cm.parent]
			if pcm.kind != VCC2String || (pcm.enc != VCCEncStrDict && pcm.enc != VCCEncStrDictRANS && pcm.enc != VCCEncStrFDFromDict && pcm.enc != VCCEncStrFDFromDictRANS) {
				return ErrVCC2Corrupt
			}
			if pcm.dictCount != cm.mapLen {
				return ErrVCC2Corrupt
			}
		}
	}

	dst.raw = src
	dst.payload = payload
	dst.rows = rows
	dst.colCount = colCount
	dst.edgeCount = edgeCount
	return nil
}
