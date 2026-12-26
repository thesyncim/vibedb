package storeio

import (
	"encoding/binary"
	"hash/crc32"
	"math/bits"
)

func OpenCascadeInto(src []byte, dst *CascadeView) error {
	if dst == nil || len(src) < cscHdrLen+cscCRCLen {
		return ErrSotaCascadeCorrupt
	}
	if src[0] != cscMagic0 || src[1] != cscMagic1 || src[2] != cscMagic2 || src[3] != cscMagic3 || src[4] != cscVersion {
		return ErrSotaCascadeCorrupt
	}
	colType := CascadeType(src[5])
	if colType > CascadeTypeBytes {
		return ErrSotaCascadeCorrupt
	}
	flags := binary.LittleEndian.Uint16(src[6:])
	if flags&^cscFlagNulls != 0 {
		return ErrSotaCascadeCorrupt
	}
	rowsU := binary.LittleEndian.Uint32(src[8:])
	bodyLenU := binary.LittleEndian.Uint32(src[12:])
	if bodyLenU < 1 || uint64(cscHdrLen)+uint64(bodyLenU)+uint64(cscCRCLen) != uint64(len(src)) || uint64(rowsU) > uint64(^uint(0)>>1) {
		return ErrSotaCascadeCorrupt
	}
	rows := int(rowsU)
	bodyLen := int(bodyLenU)
	wantCRC := binary.LittleEndian.Uint32(src[cscHdrLen+bodyLen:])
	if crc32.Checksum(src[:cscHdrLen+bodyLen], cascadeCRCTable) != wantCRC {
		return ErrSotaCascadeCorrupt
	}
	body := src[cscHdrLen : cscHdrLen+bodyLen]
	hasNulls := flags&cscFlagNulls != 0
	var nullBM []byte
	nonNullRows := rows
	if hasNulls {
		needBM := (rows + 7) >> 3
		if len(body) < needBM+1 {
			return ErrSotaCascadeCorrupt
		}
		nullBM = body[:needBM]
		body = body[needBM:]
		nonNullRows = 0
		full := rows >> 3
		for i := range full {
			nonNullRows += bits.OnesCount8(nullBM[i])
		}
		if rem := rows & 7; rem != 0 {
			mask := byte((1 << uint(rem)) - 1)
			if nullBM[full]&^mask != 0 {
				return ErrSotaCascadeCorrupt
			}
			nonNullRows += bits.OnesCount8(nullBM[full] & mask)
		}
	}
	rest, err := validateCascadeNode(body, colType, nonNullRows, 0)
	if err != nil || len(rest) != 0 {
		return ErrSotaCascadeCorrupt
	}
	inner := CascadeScheme(body[0])
	root := inner
	if hasNulls {
		root = CascadeSparseNull
	}
	*dst = CascadeView{
		raw:         src,
		colType:     colType,
		rows:        rows,
		nonNullRows: nonNullRows,
		hasNulls:    hasNulls,
		nullBitmap:  nullBM,
		rootScheme:  root,
		innerScheme: inner,
		rootNode:    body,
	}
	return nil
}

func validateCascadeNode(src []byte, colType CascadeType, rows, depth int) ([]byte, error) {
	if depth > cscMaxDepth+1 || len(src) < 1 {
		return nil, ErrSotaCascadeCorrupt
	}
	scheme := CascadeScheme(src[0])
	body := src[1:]
	switch scheme {
	case CascadeConstant:
		if colType == CascadeTypeBytes {
			if len(body) < 4 {
				return nil, ErrSotaCascadeCorrupt
			}
			lU := binary.LittleEndian.Uint32(body)
			if uint64(len(body)-4) < uint64(lU) {
				return nil, ErrSotaCascadeCorrupt
			}
			return body[4+int(lU):], nil
		}
		if len(body) < 8 {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[8:], nil
	case CascadeUncompressedInt:
		if colType != CascadeTypeInt64 || uint64(rows)*8 > uint64(len(body)) {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[rows*8:], nil
	case CascadeBitPackFOR:
		if colType != CascadeTypeInt64 || len(body) < 9 {
			return nil, ErrSotaCascadeCorrupt
		}
		w := body[8]
		if w > 64 {
			return nil, ErrSotaCascadeCorrupt
		}
		need64 := (uint64(rows)*uint64(w) + 7) >> 3
		if uint64(len(body)-9) < need64 {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[9+int(need64):], nil
	case CascadeDeltaFOR:
		if colType != CascadeTypeInt64 || rows < 1 || len(body) < 17 {
			return nil, ErrSotaCascadeCorrupt
		}
		w := body[16]
		if w > 64 {
			return nil, ErrSotaCascadeCorrupt
		}
		need64 := (uint64(rows-1)*uint64(w) + 7) >> 3
		if uint64(len(body)-17) < need64 {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[17+int(need64):], nil
	case CascadeRLE:
		if len(body) < 4 {
			return nil, ErrSotaCascadeCorrupt
		}
		rc := int(binary.LittleEndian.Uint32(body))
		if rc <= 0 || rc > rows {
			return nil, ErrSotaCascadeCorrupt
		}
		afterVals, err := validateCascadeNode(body[4:], colType, rc, depth+1)
		if err != nil {
			return nil, err
		}
		afterLens, err := validateCascadeNode(afterVals, CascadeTypeInt64, rc, depth+1)
		if err != nil {
			return nil, err
		}
		// Verify exact sum of run lengths == rows (overflow-safe).
		var sum int64
		if err := walkCascadeInt(afterVals[:len(afterVals)-len(afterLens)], rc, func(_ int, v int64) bool {
			if v <= 0 || v > int64(rows)-sum {
				sum = -1
				return false
			}
			sum += v
			return true
		}); err != nil || sum != int64(rows) {
			return nil, ErrSotaCascadeCorrupt
		}
		return afterLens, nil
	case CascadeDict:
		if len(body) < 4 {
			return nil, ErrSotaCascadeCorrupt
		}
		dc := int(binary.LittleEndian.Uint32(body))
		if dc <= 0 || dc > cscMaxDict {
			return nil, ErrSotaCascadeCorrupt
		}
		afterDict, err := validateCascadeNode(body[4:], colType, dc, depth+1)
		if err != nil {
			return nil, err
		}
		afterCodes, err := validateCascadeNode(afterDict, CascadeTypeInt64, rows, depth+1)
		if err != nil {
			return nil, err
		}
		okCodes := true
		if err := walkCascadeInt(afterDict[:len(afterDict)-len(afterCodes)], rows, func(_ int, code int64) bool {
			if code < 0 || code >= int64(dc) {
				okCodes = false
				return false
			}
			return true
		}); err != nil || !okCodes {
			return nil, ErrSotaCascadeCorrupt
		}
		return afterCodes, nil
	case CascadeALP:
		if colType != CascadeTypeFloat64 {
			return nil, ErrSotaCascadeCorrupt
		}
		var av ALPView
		rest, err := OpenALP(body, &av)
		if err != nil || av.Rows() != rows {
			return nil, ErrSotaCascadeCorrupt
		}
		return rest, nil
	case CascadePseudoDecimal:
		if colType != CascadeTypeFloat64 || len(body) < 5 {
			return nil, ErrSotaCascadeCorrupt
		}
		scale := body[0]
		if scale > 6 {
			return nil, ErrSotaCascadeCorrupt
		}
		excN := int(binary.LittleEndian.Uint32(body[1:]))
		if excN < 0 || excN > rows {
			return nil, ErrSotaCascadeCorrupt
		}
		afterMants, err := validateCascadeNode(body[5:], CascadeTypeInt64, rows, depth+1)
		if err != nil {
			return nil, err
		}
		needExc64 := uint64(excN) * 12
		if uint64(len(afterMants)) < needExc64 {
			return nil, ErrSotaCascadeCorrupt
		}
		needExc := int(needExc64)
		var prev uint32
		for i := range excN {
			pos := binary.LittleEndian.Uint32(afterMants[i*12:])
			if uint64(pos) >= uint64(rows) || (i > 0 && pos <= prev) {
				return nil, ErrSotaCascadeCorrupt
			}
			prev = pos
		}
		return afterMants[needExc:], nil
	case CascadeFSST:
		if colType != CascadeTypeBytes || len(body) < 4 {
			return nil, ErrSotaCascadeCorrupt
		}
		flU := binary.LittleEndian.Uint32(body)
		if uint64(len(body)-4) < uint64(flU) {
			return nil, ErrSotaCascadeCorrupt
		}
		fl := int(flU)
		var col StructuralColumn
		if err := DecodeStructuralColumnInto(&col, body[4:4+fl]); err != nil || col.Kind() != StructuralFSST || col.Len() != rows {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[4+fl:], nil
	case CascadeUncompressedBytes:
		if colType != CascadeTypeBytes || uint64(rows+1)*4 > uint64(len(body)) {
			return nil, ErrSotaCascadeCorrupt
		}
		prev := uint32(0)
		for i := range rows + 1 {
			off := binary.LittleEndian.Uint32(body[i*4:])
			if i == 0 && off != 0 {
				return nil, ErrSotaCascadeCorrupt
			}
			if off < prev {
				return nil, ErrSotaCascadeCorrupt
			}
			prev = off
		}
		dataStart := (rows + 1) * 4
		if uint64(len(body)-dataStart) < uint64(prev) {
			return nil, ErrSotaCascadeCorrupt
		}
		return body[dataStart+int(prev):], nil
	default:
		return nil, ErrSotaCascadeCorrupt
	}
}

// --- Node decoders (0 B/op, 0 allocs/op warm) ---

func walkCascadeInt(node []byte, rows int, fn func(i int, v int64) bool) error {
	scheme := CascadeScheme(node[0])
	body := node[1:]
	switch scheme {
	case CascadeConstant:
		v := int64(binary.LittleEndian.Uint64(body))
		for i := range rows {
			if !fn(i, v) {
				return nil
			}
		}
		return nil
	case CascadeUncompressedInt:
		for i := range rows {
			if !fn(i, int64(binary.LittleEndian.Uint64(body[i*8:]))) {
				return nil
			}
		}
		return nil
	case CascadeBitPackFOR:
		base := int64(binary.LittleEndian.Uint64(body))
		w := body[8]
		packed := body[9:]
		bitPos := 0
		for i := range rows {
			v := base + int64(cascadeReadBits(packed, bitPos, w))
			bitPos += int(w)
			if !fn(i, v) {
				return nil
			}
		}
		return nil
	case CascadeDeltaFOR:
		cur := int64(binary.LittleEndian.Uint64(body))
		dMin := int64(binary.LittleEndian.Uint64(body[8:]))
		w := body[16]
		packed := body[17:]
		if !fn(0, cur) {
			return nil
		}
		bitPos := 0
		for i := 1; i < rows; i++ {
			cur += dMin + int64(cascadeReadBits(packed, bitPos, w))
			bitPos += int(w)
			if !fn(i, cur) {
				return nil
			}
		}
		return nil
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		valNode := body[4:]
		valLen := cascadeNodeLenFast(valNode, CascadeTypeInt64, rc)
		lenNode := valNode[valLen:]
		rowIdx := 0
		vals, err := decodeCascadeIntNodeInto(nil, valNode[:valLen], rc, nil)
		if err != nil {
			return err
		}
		lens, err := decodeCascadeIntNodeInto(nil, lenNode, rc, nil)
		if err != nil {
			return err
		}
		for r := range rc {
			v := vals[r]
			rl := int(lens[r])
			for range rl {
				if !fn(rowIdx, v) {
					return nil
				}
				rowIdx++
			}
		}
		return nil
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dNode := body[4:]
		dLen := cascadeNodeLenFast(dNode, CascadeTypeInt64, dc)
		cNode := dNode[dLen:]
		dict, err := decodeCascadeIntNodeInto(nil, dNode[:dLen], dc, nil)
		if err != nil {
			return err
		}
		rowIdx := 0
		return walkCascadeInt(cNode, rows, func(_ int, code int64) bool {
			ok := fn(rowIdx, dict[code])
			rowIdx++
			return ok
		})
	default:
		return ErrSotaCascadeCorrupt
	}
}

func cascadeNodeLenFast(src []byte, colType CascadeType, rows int) int {
	scheme := CascadeScheme(src[0])
	body := src[1:]
	switch scheme {
	case CascadeConstant:
		if colType == CascadeTypeBytes {
			return 1 + 4 + int(binary.LittleEndian.Uint32(body))
		}
		return 9
	case CascadeUncompressedInt:
		return 1 + rows*8
	case CascadeBitPackFOR:
		return 1 + 9 + cascadePackedBytes(rows, int(body[8]))
	case CascadeDeltaFOR:
		return 1 + 17 + cascadePackedBytes(rows-1, int(body[16]))
	case CascadeRLE:
		rc := int(binary.LittleEndian.Uint32(body))
		vl := cascadeNodeLenFast(body[4:], colType, rc)
		ll := cascadeNodeLenFast(body[4+vl:], CascadeTypeInt64, rc)
		return 1 + 4 + vl + ll
	case CascadeDict:
		dc := int(binary.LittleEndian.Uint32(body))
		dl := cascadeNodeLenFast(body[4:], colType, dc)
		cl := cascadeNodeLenFast(body[4+dl:], CascadeTypeInt64, rows)
		return 1 + 4 + dl + cl
	case CascadeALP:
		var av ALPView
		rest, _ := OpenALP(body, &av)
		return 1 + len(body) - len(rest)
	case CascadePseudoDecimal:
		excN := int(binary.LittleEndian.Uint32(body[1:]))
		ml := cascadeNodeLenFast(body[5:], CascadeTypeInt64, rows)
		return 1 + 5 + ml + excN*12
	case CascadeFSST:
		return 1 + 4 + int(binary.LittleEndian.Uint32(body))
	case CascadeUncompressedBytes:
		total := int(binary.LittleEndian.Uint32(body[rows*4:]))
		return 1 + (rows+1)*4 + total
	default:
		return len(src)
	}
}
