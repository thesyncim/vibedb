package storeio

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/bits"
)

const (
	vpk1Magic0       = 'V'
	vpk1Magic1       = 'P'
	vpk1Magic2       = 'K'
	vpk1Magic3       = '1'
	vpk1Version      = 1
	vpk1HeaderLen    = 32
	vpk1DirEntryLen  = 16
	vpk1TrailerLen   = 4
	vpk1AnchorStride = 64
	vpk1AnchorBytes  = 16
	vpk1MaxCols      = 64
	vpk1MaxRows      = 1 << 20 // 1M rows per leaf safety bound

	vpk1FlagHasPK uint8 = 1 << 0

	vpk1ColFlagAllValid   uint8 = 1 << 0
	vpk1ColFlagHasZoneMap uint8 = 1 << 1

	vpk1IntConst   uint8 = 0
	vpk1IntU8      uint8 = 1
	vpk1IntU16     uint8 = 2
	vpk1IntU32     uint8 = 3
	vpk1IntU64     uint8 = 4
	vpk1IntBitpack uint8 = 5

	vpk1FloatRaw   uint8 = 0
	vpk1FloatConst uint8 = 1

	vpk1BoolBitset uint8 = 0

	vpk1StrRaw    uint8 = 0
	vpk1StrDict8  uint8 = 1
	vpk1StrDict16 uint8 = 2
	vpk1StrFSST   uint8 = 3
)

var (
	vpk1CRCTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrVPK1Corrupt is returned on any magic, version, bounds, CRC32C, or encoding mismatch.
	ErrVPK1Corrupt = errors.New("storeio: corrupt VPK1 binary leaf")
	// ErrVPK1SchemaMismatch is returned when a leaf's schema hash differs from the caller's.
	ErrVPK1SchemaMismatch = errors.New("storeio: VPK1 schema hash mismatch")
	// ErrVPK1InvalidInput is returned when encoding inputs violate schema or PK ordering.
	ErrVPK1InvalidInput = errors.New("storeio: invalid VPK1 encode input")
)

// VPK1ColKind identifies one typed column inside a VPK1 binary relational leaf.
type VPK1ColKind uint8

const (
	VPK1Int64 VPK1ColKind = iota + 1
	VPK1Float64
	VPK1Bool
	VPK1String
)

// VPK1ColSchema describes one column's name and physical type.
type VPK1ColSchema struct {
	Name string
	Kind VPK1ColKind
}

// VPK1Schema is the fixed schema header authenticated via 64-bit FNV-1a hash.
type VPK1Schema struct {
	Cols []VPK1ColSchema
}

// Hash computes a deterministic 64-bit FNV-1a hash over column count, kinds, and names.
func (s VPK1Schema) Hash() uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	mixB := func(b byte) {
		h ^= uint64(b)
		h *= prime64
	}
	mixU32 := func(v uint32) {
		mixB(byte(v))
		mixB(byte(v >> 8))
		mixB(byte(v >> 16))
		mixB(byte(v >> 24))
	}
	mixU32(uint32(len(s.Cols)))
	for _, c := range s.Cols {
		mixB(byte(c.Kind))
		mixU32(uint32(len(c.Name)))
		for i := range len(c.Name) {
			mixB(c.Name[i])
		}
	}
	return h
}

// VPK1ColumnInput supplies typed column values for EncodeVPK1Into with zero
// JSON serialization, quotes, escaping, or index tape construction.
type VPK1ColumnInput struct {
	Ints    []int64
	Floats  []float64
	Bools   []bool
	Strings [][]byte
	Valid   []bool // optional; nil means every row is non-null
}

// VPK1EncodeScratch holds reusable encoding buffers across leaf writes.
type VPK1EncodeScratch struct {
	payload []byte
	dir     []byte
	anchors []byte
	dictMap map[string]uint16
	dictOff []uint32
	dictBuf []byte
	fsst    fsstScratch
	fsstBuf []byte
}

// EncodeVPK1Into writes a self-contained, CRC32C-authenticated VPK1 binary leaf
// into dst (reusing its capacity when sufficient). When hasSortedIntPK is true,
// column 0 must be a strictly ascending non-null VPK1Int64 column and VKL1
// learned key anchors are embedded for O(1) interpolated point lookups.
func EncodeVPK1Into(
	dst []byte,
	schema VPK1Schema,
	hasSortedIntPK bool,
	cols []VPK1ColumnInput,
	sc *VPK1EncodeScratch,
) ([]byte, error) {
	colCount := len(schema.Cols)
	if colCount == 0 || colCount > vpk1MaxCols || len(cols) != colCount {
		return dst, ErrVPK1InvalidInput
	}
	rows, err := vpk1ColLen(schema.Cols[0].Kind, &cols[0])
	if err != nil || rows > vpk1MaxRows {
		return dst, ErrVPK1InvalidInput
	}
	for i := range colCount {
		n, err := vpk1ColLen(schema.Cols[i].Kind, &cols[i])
		if err != nil || n != rows {
			return dst, ErrVPK1InvalidInput
		}
		if cols[i].Valid != nil && len(cols[i].Valid) != rows {
			return dst, ErrVPK1InvalidInput
		}
	}
	if hasSortedIntPK {
		if schema.Cols[0].Kind != VPK1Int64 {
			return dst, ErrVPK1InvalidInput
		}
		if cols[0].Valid != nil {
			for r := range rows {
				if !cols[0].Valid[r] {
					return dst, ErrVPK1InvalidInput
				}
			}
		}
		for r := 1; r < rows; r++ {
			if cols[0].Ints[r] <= cols[0].Ints[r-1] {
				return dst, ErrVPK1InvalidInput
			}
		}
	}

	if sc == nil {
		sc = &VPK1EncodeScratch{}
	}
	dirLen := colCount * vpk1DirEntryLen
	sc.dir = growZeroBytes(sc.dir, dirLen)
	sc.payload = sc.payload[:0]
	sc.payload = append(sc.payload, sc.dir[:dirLen]...)

	for i := range colCount {
		cSchema := schema.Cols[i]
		in := &cols[i]
		off := uint32(len(sc.payload))
		enc, flags, bw, nonNull := vpk1EncodeColumn(cSchema.Kind, in, rows, sc)
		dataLen := uint32(len(sc.payload)) - off

		de := sc.payload[i*vpk1DirEntryLen : (i+1)*vpk1DirEntryLen]
		de[0] = byte(cSchema.Kind)
		de[1] = enc
		de[2] = flags
		de[3] = bw
		binary.LittleEndian.PutUint32(de[4:8], off)
		binary.LittleEndian.PutUint32(de[8:12], dataLen)
		binary.LittleEndian.PutUint32(de[12:16], nonNull)
	}

	var anchorCount uint16
	if hasSortedIntPK && rows > 0 {
		sc.anchors = sc.anchors[:0]
		for r := 0; r < rows; r += vpk1AnchorStride {
			sc.anchors = binary.LittleEndian.AppendUint64(sc.anchors, uint64(cols[0].Ints[r]))
			sc.anchors = binary.LittleEndian.AppendUint32(sc.anchors, uint32(r))
			sc.anchors = binary.LittleEndian.AppendUint32(sc.anchors, 0)
			anchorCount++
		}
		sc.payload = append(sc.payload, sc.anchors...)
	}

	payloadLen := len(sc.payload)
	totalLen := vpk1HeaderLen + payloadLen + vpk1TrailerLen
	start := len(dst)
	if cap(dst)-start < totalLen {
		nd := make([]byte, start, max(cap(dst)*2, start+totalLen))
		copy(nd, dst)
		dst = nd
	}
	dst = dst[:start+totalLen]
	hdr := dst[start : start+vpk1HeaderLen]
	hdr[0], hdr[1], hdr[2], hdr[3] = vpk1Magic0, vpk1Magic1, vpk1Magic2, vpk1Magic3
	hdr[4] = vpk1Version
	var hFlags uint8
	if hasSortedIntPK {
		hFlags |= vpk1FlagHasPK
	}
	hdr[5] = hFlags
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(colCount))
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(rows))
	binary.LittleEndian.PutUint64(hdr[12:20], schema.Hash())
	binary.LittleEndian.PutUint32(hdr[20:24], 0)
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(payloadLen))
	binary.LittleEndian.PutUint16(hdr[28:30], anchorCount)
	binary.LittleEndian.PutUint16(hdr[30:32], 0)

	copy(dst[start+vpk1HeaderLen:start+vpk1HeaderLen+payloadLen], sc.payload)
	crc := crc32.Checksum(dst[start:start+vpk1HeaderLen+payloadLen], vpk1CRCTable)
	binary.LittleEndian.PutUint32(dst[start+vpk1HeaderLen+payloadLen:], crc)
	return dst, nil
}

func vpk1ColLen(k VPK1ColKind, in *VPK1ColumnInput) (int, error) {
	switch k {
	case VPK1Int64:
		return len(in.Ints), nil
	case VPK1Float64:
		return len(in.Floats), nil
	case VPK1Bool:
		return len(in.Bools), nil
	case VPK1String:
		return len(in.Strings), nil
	default:
		return 0, ErrVPK1InvalidInput
	}
}

func growZeroBytes(b []byte, n int) []byte {
	if cap(b) < n {
		return make([]byte, n)
	}
	b = b[:n]
	clear(b)
	return b
}

func vpk1AppendNullBitmap(dst []byte, valid []bool, rows int) (out []byte, allValid bool, nonNull uint32) {
	if valid == nil {
		return dst, true, uint32(rows)
	}
	for r := range rows {
		if valid[r] {
			nonNull++
		}
	}
	if int(nonNull) == rows {
		return dst, true, uint32(rows)
	}
	nBytes := (rows + 7) / 8
	start := len(dst)
	dst = appendZeroTail(dst, nBytes)
	bmp := dst[start : start+nBytes]
	for r := range rows {
		if valid[r] {
			bmp[r>>3] |= byte(1) << uint(r&7)
		}
	}
	return dst, false, nonNull
}

func appendZeroTail(dst []byte, n int) []byte {
	start := len(dst)
	if cap(dst)-start < n {
		nd := make([]byte, start+n, max(cap(dst)*2, start+n))
		copy(nd, dst)
		clear(nd[start:])
		return nd
	}
	dst = dst[:start+n]
	clear(dst[start:])
	return dst
}

func vpk1EncodeColumn(kind VPK1ColKind, in *VPK1ColumnInput, rows int, sc *VPK1EncodeScratch) (enc, flags, bw uint8, nonNull uint32) {
	var allValid bool
	sc.payload, allValid, nonNull = vpk1AppendNullBitmap(sc.payload, in.Valid, rows)
	if allValid {
		flags |= vpk1ColFlagAllValid
	}
	switch kind {
	case VPK1Int64:
		flags |= vpk1ColFlagHasZoneMap
		var minV, maxV, sumV int64
		first := true
		for r := range rows {
			if !allValid && !in.Valid[r] {
				continue
			}
			v := in.Ints[r]
			if first {
				minV, maxV = v, v
				first = false
			} else {
				if v < minV {
					minV = v
				}
				if v > maxV {
					maxV = v
				}
			}
			sumV += v
		}
		sc.payload = binary.LittleEndian.AppendUint64(sc.payload, uint64(minV))
		sc.payload = binary.LittleEndian.AppendUint64(sc.payload, uint64(maxV))
		sc.payload = binary.LittleEndian.AppendUint64(sc.payload, uint64(sumV))
		if nonNull == 0 {
			return vpk1IntConst, flags, 0, 0
		}
		span := uint64(maxV) - uint64(minV)
		if span == 0 {
			sc.payload = binary.LittleEndian.AppendUint64(sc.payload, uint64(minV))
			return vpk1IntConst, flags, 0, nonNull
		}
		bw = uint8(bits.Len64(span))
		sc.payload = binary.LittleEndian.AppendUint64(sc.payload, uint64(minV))
		switch {
		case bw <= 8:
			start := len(sc.payload)
			sc.payload = appendZeroTail(sc.payload, rows)
			out := sc.payload[start:]
			for r := range rows {
				if allValid || in.Valid[r] {
					out[r] = uint8(uint64(in.Ints[r]) - uint64(minV))
				}
			}
			return vpk1IntU8, flags, 8, nonNull
		case bw <= 16:
			start := len(sc.payload)
			sc.payload = appendZeroTail(sc.payload, rows*2)
			out := sc.payload[start:]
			for r := range rows {
				if allValid || in.Valid[r] {
					binary.LittleEndian.PutUint16(out[r*2:], uint16(uint64(in.Ints[r])-uint64(minV)))
				}
			}
			return vpk1IntU16, flags, 16, nonNull
		case bw <= 32:
			start := len(sc.payload)
			sc.payload = appendZeroTail(sc.payload, rows*4)
			out := sc.payload[start:]
			for r := range rows {
				if allValid || in.Valid[r] {
					binary.LittleEndian.PutUint32(out[r*4:], uint32(uint64(in.Ints[r])-uint64(minV)))
				}
			}
			return vpk1IntU32, flags, 32, nonNull
		default:
			start := len(sc.payload)
			sc.payload = appendZeroTail(sc.payload, rows*8)
			out := sc.payload[start:]
			for r := range rows {
				if allValid || in.Valid[r] {
					binary.LittleEndian.PutUint64(out[r*8:], uint64(in.Ints[r])-uint64(minV))
				}
			}
			return vpk1IntU64, flags, 64, nonNull
		}

	case VPK1Float64:
		flags |= vpk1ColFlagHasZoneMap
		var minV, maxV, sumV float64
		first := true
		allEq := true
		for r := range rows {
			if !allValid && !in.Valid[r] {
				continue
			}
			v := in.Floats[r]
			if first {
				minV, maxV = v, v
				first = false
			} else {
				if math.Float64bits(v) != math.Float64bits(minV) {
					allEq = false
				}
				if v < minV {
					minV = v
				}
				if v > maxV {
					maxV = v
				}
			}
			sumV += v
		}
		sc.payload = binary.LittleEndian.AppendUint64(sc.payload, math.Float64bits(minV))
		sc.payload = binary.LittleEndian.AppendUint64(sc.payload, math.Float64bits(maxV))
		sc.payload = binary.LittleEndian.AppendUint64(sc.payload, math.Float64bits(sumV))
		if nonNull == 0 {
			return vpk1FloatConst, flags, 0, 0
		}
		if allEq {
			sc.payload = binary.LittleEndian.AppendUint64(sc.payload, math.Float64bits(minV))
			return vpk1FloatConst, flags, 0, nonNull
		}
		start := len(sc.payload)
		sc.payload = appendZeroTail(sc.payload, rows*8)
		out := sc.payload[start:]
		for r := range rows {
			if allValid || in.Valid[r] {
				binary.LittleEndian.PutUint64(out[r*8:], math.Float64bits(in.Floats[r]))
			}
		}
		return vpk1FloatRaw, flags, 64, nonNull

	case VPK1Bool:
		nBytes := (rows + 7) / 8
		start := len(sc.payload)
		sc.payload = appendZeroTail(sc.payload, nBytes)
		bmp := sc.payload[start : start+nBytes]
		for r := range rows {
			if (allValid || in.Valid[r]) && in.Bools[r] {
				bmp[r>>3] |= byte(1) << uint(r&7)
			}
		}
		return vpk1BoolBitset, flags, 1, nonNull

	default: // VPK1String
		if sc.dictMap == nil {
			sc.dictMap = make(map[string]uint16, 64)
		} else {
			clear(sc.dictMap)
		}
		sc.dictOff = append(sc.dictOff[:0], 0)
		sc.dictBuf = sc.dictBuf[:0]
		rawTotal := 0
		dictOK := true
		for r := range rows {
			if !allValid && !in.Valid[r] {
				continue
			}
			v := in.Strings[r]
			rawTotal += len(v)
			if dictOK {
				if _, exists := sc.dictMap[string(v)]; !exists {
					if len(sc.dictOff)-1 >= 65535 {
						dictOK = false
						continue
					}
					sc.dictMap[string(v)] = uint16(len(sc.dictOff) - 1)
					sc.dictBuf = append(sc.dictBuf, v...)
					sc.dictOff = append(sc.dictOff, uint32(len(sc.dictBuf)))
				}
			}
		}
		rawEst := (rows+1)*4 + rawTotal
		dictCount := len(sc.dictOff) - 1
		codeBytes := 2
		if dictCount <= 256 {
			codeBytes = 1
		}
		dictEst := 2 + (dictCount+1)*4 + len(sc.dictBuf) + rows*codeBytes

		// Attempt FSST only when dict does not already shrink heavily and input is non-trivial.
		fsstOK := false
		if rows >= 16 && rawTotal >= 512 && dictEst > rawEst/2 {
			sc.fsstBuf = sc.fsstBuf[:0]
			sc.fsstBuf, fsstOK = tryEncodeFSST(sc.fsstBuf, in.Strings, &sc.fsst)
			if fsstOK && len(sc.fsstBuf) >= min(rawEst, dictEst) {
				fsstOK = false
			}
		}
		if fsstOK && allValid {
			sc.payload = append(sc.payload, sc.fsstBuf...)
			return vpk1StrFSST, flags, 0, nonNull
		}
		if dictOK && dictEst < rawEst {
			sc.payload = binary.LittleEndian.AppendUint16(sc.payload, uint16(dictCount))
			for _, off := range sc.dictOff {
				sc.payload = binary.LittleEndian.AppendUint32(sc.payload, off)
			}
			sc.payload = append(sc.payload, sc.dictBuf...)
			if dictCount <= 256 {
				start := len(sc.payload)
				sc.payload = appendZeroTail(sc.payload, rows)
				out := sc.payload[start:]
				for r := range rows {
					if allValid || in.Valid[r] {
						out[r] = uint8(sc.dictMap[string(in.Strings[r])])
					}
				}
				return vpk1StrDict8, flags, 8, nonNull
			}
			start := len(sc.payload)
			sc.payload = appendZeroTail(sc.payload, rows*2)
			out := sc.payload[start:]
			for r := range rows {
				if allValid || in.Valid[r] {
					binary.LittleEndian.PutUint16(out[r*2:], sc.dictMap[string(in.Strings[r])])
				}
			}
			return vpk1StrDict16, flags, 16, nonNull
		}
		// Raw string fallback: uint32[rows+1] offsets + concatenated UTF-8 bytes.
		offStart := len(sc.payload)
		sc.payload = appendZeroTail(sc.payload, (rows+1)*4)
		cur := uint32(0)
		for r := range rows {
			binary.LittleEndian.PutUint32(sc.payload[offStart+r*4:], cur)
			if allValid || in.Valid[r] {
				cur += uint32(len(in.Strings[r]))
			}
		}
		binary.LittleEndian.PutUint32(sc.payload[offStart+rows*4:], cur)
		for r := range rows {
			if allValid || in.Valid[r] {
				sc.payload = append(sc.payload, in.Strings[r]...)
			}
		}
		return vpk1StrRaw, flags, 0, nonNull
	}
}

// --- Zero-Copy Fail-Closed Reader --------------------------------------------

type vpk1ColMeta struct {
	kind         VPK1ColKind
	enc          uint8
	flags        uint8
	bitWidth     uint8
	nonNullCount uint32
	nullOff      uint32
	bodyOff      uint32
	dataEnd      uint32
	minInt       int64
	maxInt       int64
	sumInt       int64
	baseInt      int64
	minFloat     float64
	maxFloat     float64
	sumFloat     float64
	dictCount    uint32
	dictOffStart uint32
	dictBytesOff uint32
	dictBytesLen uint32
	codesOff     uint32
	rawOffStart  uint32
	rawBytesOff  uint32
	rawBytesLen  uint32
}

// VPK1View is a zero-copy, fail-closed, pointer-free (except the borrowed raw
// slice) reader over an authenticated VPK1 binary relational leaf.
type VPK1View struct {
	raw         []byte
	payload     []byte
	schemaHash  uint64
	rows        int
	colCount    int
	hasPK       bool
	anchorOff   int
	anchorCount int
	cols        [vpk1MaxCols]vpk1ColMeta
}

// Rows returns the leaf's row count.
func (v *VPK1View) Rows() int { return v.rows }

// ColCount returns the leaf's column count.
func (v *VPK1View) ColCount() int { return v.colCount }

// SchemaHash returns the authenticated 64-bit FNV-1a schema hash.
func (v *VPK1View) SchemaHash() uint64 { return v.schemaHash }

// OpenVPK1Into strictly validates magic, version, bounds, trailing bytes,
// Castagnoli CRC32C, schema hash (when expectedSchemaHash != 0), every column
// directory entry, and every encoding sub-section before populating dst.
func OpenVPK1Into(src []byte, expectedSchemaHash uint64, dst *VPK1View) error {
	if dst == nil {
		return ErrVPK1Corrupt
	}
	*dst = VPK1View{}
	if len(src) < vpk1HeaderLen+vpk1TrailerLen {
		return ErrVPK1Corrupt
	}
	if src[0] != vpk1Magic0 || src[1] != vpk1Magic1 || src[2] != vpk1Magic2 || src[3] != vpk1Magic3 {
		return ErrVPK1Corrupt
	}
	if src[4] != vpk1Version {
		return ErrVPK1Corrupt
	}
	hFlags := src[5]
	colCount := int(binary.LittleEndian.Uint16(src[6:8]))
	rowsU := binary.LittleEndian.Uint32(src[8:12])
	schemaHash := binary.LittleEndian.Uint64(src[12:20])
	reserved := binary.LittleEndian.Uint32(src[20:24])
	payloadLen := int(binary.LittleEndian.Uint32(src[24:28]))
	anchorCount := int(binary.LittleEndian.Uint16(src[28:30]))
	anchorRes := binary.LittleEndian.Uint16(src[30:32])
	if colCount <= 0 || colCount > vpk1MaxCols || rowsU > vpk1MaxRows || reserved != 0 || anchorRes != 0 {
		return ErrVPK1Corrupt
	}
	if uint64(vpk1HeaderLen)+uint64(payloadLen)+uint64(vpk1TrailerLen) != uint64(len(src)) {
		return ErrVPK1Corrupt // catches truncation AND trailing bytes
	}
	wantCRC := binary.LittleEndian.Uint32(src[vpk1HeaderLen+payloadLen:])
	gotCRC := crc32.Checksum(src[:vpk1HeaderLen+payloadLen], vpk1CRCTable)
	if gotCRC != wantCRC {
		return ErrVPK1Corrupt
	}
	if expectedSchemaHash != 0 && schemaHash != expectedSchemaHash {
		return ErrVPK1SchemaMismatch
	}
	rows := int(rowsU)
	payload := src[vpk1HeaderLen : vpk1HeaderLen+payloadLen]
	dirBytes := colCount * vpk1DirEntryLen
	if payloadLen < dirBytes {
		return ErrVPK1Corrupt
	}
	anchorBytes := anchorCount * vpk1AnchorBytes
	if anchorBytes > payloadLen-dirBytes {
		return ErrVPK1Corrupt
	}
	hasPK := hFlags&vpk1FlagHasPK != 0
	if hasPK && rows > 0 {
		wantAnchors := (rows + vpk1AnchorStride - 1) / vpk1AnchorStride
		if anchorCount != wantAnchors {
			return ErrVPK1Corrupt
		}
	} else if anchorCount != 0 {
		return ErrVPK1Corrupt
	}
	dataLimit := payloadLen - anchorBytes
	nullBmpBytes := (rows + 7) / 8

	for i := range colCount {
		de := payload[i*vpk1DirEntryLen : (i+1)*vpk1DirEntryLen]
		kind := VPK1ColKind(de[0])
		enc := de[1]
		flags := de[2]
		bw := de[3]
		off := int(binary.LittleEndian.Uint32(de[4:8]))
		dLen := int(binary.LittleEndian.Uint32(de[8:12]))
		nonNull := binary.LittleEndian.Uint32(de[12:16])
		if off < dirBytes || dLen < 0 || uint64(off)+uint64(dLen) > uint64(dataLimit) || int(nonNull) > rows {
			return ErrVPK1Corrupt
		}
		end := off + dLen
		cur := off
		cm := vpk1ColMeta{
			kind:         kind,
			enc:          enc,
			flags:        flags,
			bitWidth:     bw,
			nonNullCount: nonNull,
			nullOff:      uint32(off),
			dataEnd:      uint32(end),
		}
		if flags&vpk1ColFlagAllValid == 0 {
			if cur+nullBmpBytes > end {
				return ErrVPK1Corrupt
			}
			cur += nullBmpBytes
		}
		cm.bodyOff = uint32(cur)
		switch kind {
		case VPK1Int64:
			if flags&vpk1ColFlagHasZoneMap == 0 || cur+24 > end {
				return ErrVPK1Corrupt
			}
			cm.minInt = int64(binary.LittleEndian.Uint64(payload[cur:]))
			cm.maxInt = int64(binary.LittleEndian.Uint64(payload[cur+8:]))
			cm.sumInt = int64(binary.LittleEndian.Uint64(payload[cur+16:]))
			cur += 24
			if nonNull == 0 {
				if enc != vpk1IntConst || cur != end {
					return ErrVPK1Corrupt
				}
				break
			}
			if cur+8 > end {
				return ErrVPK1Corrupt
			}
			cm.baseInt = int64(binary.LittleEndian.Uint64(payload[cur:]))
			cur += 8
			cm.bodyOff = uint32(cur)
			var need int
			switch enc {
			case vpk1IntConst:
				need = 0
			case vpk1IntU8:
				need = rows
			case vpk1IntU16:
				need = rows * 2
			case vpk1IntU32:
				need = rows * 4
			case vpk1IntU64:
				need = rows * 8
			default:
				return ErrVPK1Corrupt
			}
			if cur+need != end {
				return ErrVPK1Corrupt
			}

		case VPK1Float64:
			if flags&vpk1ColFlagHasZoneMap == 0 || cur+24 > end {
				return ErrVPK1Corrupt
			}
			cm.minFloat = math.Float64frombits(binary.LittleEndian.Uint64(payload[cur:]))
			cm.maxFloat = math.Float64frombits(binary.LittleEndian.Uint64(payload[cur+8:]))
			cm.sumFloat = math.Float64frombits(binary.LittleEndian.Uint64(payload[cur+16:]))
			cur += 24
			cm.bodyOff = uint32(cur)
			if nonNull == 0 {
				if enc != vpk1FloatConst || cur != end {
					return ErrVPK1Corrupt
				}
				break
			}
			switch enc {
			case vpk1FloatConst:
				if cur+8 != end {
					return ErrVPK1Corrupt
				}
			case vpk1FloatRaw:
				if cur+rows*8 != end {
					return ErrVPK1Corrupt
				}
			default:
				return ErrVPK1Corrupt
			}

		case VPK1Bool:
			if enc != vpk1BoolBitset || cur+nullBmpBytes != end {
				return ErrVPK1Corrupt
			}

		case VPK1String:
			switch enc {
			case vpk1StrFSST:
				if flags&vpk1ColFlagAllValid == 0 {
					return ErrVPK1Corrupt
				}
				var sc StructuralColumn
				if err := DecodeStructuralColumnInto(&sc, payload[cur:end]); err != nil || sc.Kind() != StructuralFSST || sc.Len() != rows {
					return ErrVPK1Corrupt
				}
			case vpk1StrDict8, vpk1StrDict16:
				if cur+2 > end {
					return ErrVPK1Corrupt
				}
				dictCount := int(binary.LittleEndian.Uint16(payload[cur:]))
				if enc == vpk1StrDict8 && dictCount > 256 {
					return ErrVPK1Corrupt
				}
				cur += 2
				offBytes := (dictCount + 1) * 4
				if cur+offBytes > end {
					return ErrVPK1Corrupt
				}
				offStart := cur
				prev := uint32(0)
				for d := range dictCount + 1 {
					v := binary.LittleEndian.Uint32(payload[offStart+d*4:])
					if d == 0 && v != 0 {
						return ErrVPK1Corrupt
					}
					if v < prev {
						return ErrVPK1Corrupt
					}
					prev = v
				}
				cur += offBytes
				bytesLen := int(prev)
				codeBytes := rows
				if enc == vpk1StrDict16 {
					codeBytes = rows * 2
				}
				if uint64(cur)+uint64(bytesLen)+uint64(codeBytes) != uint64(end) {
					return ErrVPK1Corrupt
				}
				cm.dictCount = uint32(dictCount)
				cm.dictOffStart = uint32(offStart)
				cm.dictBytesOff = uint32(cur)
				cm.dictBytesLen = prev
				cm.codesOff = uint32(cur + bytesLen)
			case vpk1StrRaw:
				offBytes := (rows + 1) * 4
				if cur+offBytes > end {
					return ErrVPK1Corrupt
				}
				offStart := cur
				prev := uint32(0)
				for r := range rows + 1 {
					v := binary.LittleEndian.Uint32(payload[offStart+r*4:])
					if r == 0 && v != 0 {
						return ErrVPK1Corrupt
					}
					if v < prev {
						return ErrVPK1Corrupt
					}
					prev = v
				}
				cur += offBytes
				if uint64(cur)+uint64(prev) != uint64(end) {
					return ErrVPK1Corrupt
				}
				cm.rawOffStart = uint32(offStart)
				cm.rawBytesOff = uint32(cur)
				cm.rawBytesLen = prev
			default:
				return ErrVPK1Corrupt
			}
		default:
			return ErrVPK1Corrupt
		}
		dst.cols[i] = cm
	}

	if hasPK && dst.cols[0].kind != VPK1Int64 {
		return ErrVPK1Corrupt
	}
	dst.raw = src
	dst.payload = payload
	dst.schemaHash = schemaHash
	dst.rows = rows
	dst.colCount = colCount
	dst.hasPK = hasPK
	dst.anchorOff = dataLimit
	dst.anchorCount = anchorCount
	return nil
}

func (v *VPK1View) isValid(cm *vpk1ColMeta, row int) bool {
	if cm.flags&vpk1ColFlagAllValid != 0 {
		return true
	}
	return v.payload[int(cm.nullOff)+(row>>3)]&(byte(1)<<uint(row&7)) != 0
}

// GetInt64 decodes one int64 cell directly with 0 B/0 allocs.
func (v *VPK1View) GetInt64(col, row int) (int64, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows {
		return 0, false
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Int64 || !v.isValid(cm, row) {
		return 0, false
	}
	p := v.payload[cm.bodyOff:]
	switch cm.enc {
	case vpk1IntConst:
		return cm.baseInt, true
	case vpk1IntU8:
		return cm.baseInt + int64(p[row]), true
	case vpk1IntU16:
		return cm.baseInt + int64(binary.LittleEndian.Uint16(p[row*2:])), true
	case vpk1IntU32:
		return cm.baseInt + int64(binary.LittleEndian.Uint32(p[row*4:])), true
	default:
		return cm.baseInt + int64(binary.LittleEndian.Uint64(p[row*8:])), true
	}
}

// GetFloat64 decodes one float64 cell directly with 0 B/0 allocs.
func (v *VPK1View) GetFloat64(col, row int) (float64, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows {
		return 0, false
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Float64 || !v.isValid(cm, row) {
		return 0, false
	}
	p := v.payload[cm.bodyOff:]
	if cm.enc == vpk1FloatConst {
		return math.Float64frombits(binary.LittleEndian.Uint64(p)), true
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(p[row*8:])), true
}

// GetBool decodes one boolean cell directly with 0 B/0 allocs.
func (v *VPK1View) GetBool(col, row int) (bool, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows {
		return false, false
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Bool || !v.isValid(cm, row) {
		return false, false
	}
	return v.payload[int(cm.bodyOff)+(row>>3)]&(byte(1)<<uint(row&7)) != 0, true
}

// GetStringInto appends one UTF-8 string cell directly into dst with 0 B/0 allocs
// warm (using the lock-free FSST decoder cache for FSST columns).
func (v *VPK1View) GetStringInto(col, row int, dst []byte) ([]byte, bool) {
	if col < 0 || col >= v.colCount || row < 0 || row >= v.rows {
		return dst, false
	}
	cm := &v.cols[col]
	if cm.kind != VPK1String || !v.isValid(cm, row) {
		return dst, false
	}
	switch cm.enc {
	case vpk1StrRaw:
		s := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+row*4:])
		e := binary.LittleEndian.Uint32(v.payload[int(cm.rawOffStart)+(row+1)*4:])
		b := v.payload[int(cm.rawBytesOff)+int(s) : int(cm.rawBytesOff)+int(e)]
		return append(dst, b...), true
	case vpk1StrDict8:
		code := int(v.payload[int(cm.codesOff)+row])
		if code >= int(cm.dictCount) {
			return dst, false
		}
		s := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+code*4:])
		e := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+(code+1)*4:])
		b := v.payload[int(cm.dictBytesOff)+int(s) : int(cm.dictBytesOff)+int(e)]
		return append(dst, b...), true
	case vpk1StrDict16:
		code := int(binary.LittleEndian.Uint16(v.payload[int(cm.codesOff)+row*2:]))
		if code >= int(cm.dictCount) {
			return dst, false
		}
		s := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+code*4:])
		e := binary.LittleEndian.Uint32(v.payload[int(cm.dictOffStart)+(code+1)*4:])
		b := v.payload[int(cm.dictBytesOff)+int(s) : int(cm.dictBytesOff)+int(e)]
		return append(dst, b...), true
	case vpk1StrFSST:
		src := v.payload[cm.bodyOff:cm.dataEnd]
		dec, offsets, data, cachedOK, err := lookupOrCacheFSSTDecoder(src[structuralHdrLen:], v.rows)
		if cachedOK && err == nil {
			s, e, err2 := offsets.rowSpan(row, len(data))
			if err2 == nil {
				return fsstDecodeWithTables(dst, data[s:e], &dec.syms, &dec.lens), true
			}
		}
		var sc StructuralColumn
		if err := openStructuralColumnInto(&sc, src, false); err != nil {
			return dst, false
		}
		out, err := sc.DecodeRow(dst, row)
		if err != nil {
			return dst, false
		}
		return out, true
	default:
		return dst, false
	}
}

// LookupInt64PK performs a zero-alloc learned VKL1-style interpolated lookup
// over the sorted int64 PK column using embedded anchors with binary fallback.
func (v *VPK1View) LookupInt64PK(pk int64) (int, bool) {
	if !v.hasPK || v.rows == 0 {
		return 0, false
	}
	cm := &v.cols[0]
	if pk < cm.minInt || pk > cm.maxInt {
		return 0, false
	}
	// Fast O(1) learned prediction using embedded anchors (first/last linear model).
	lo, hi := 0, v.rows-1
	if v.anchorCount > 1 {
		span := uint64(cm.maxInt) - uint64(cm.minInt)
		if span > 0 {
			rel := uint64(pk) - uint64(cm.minInt)
			// 128-bit multiply to avoid overflow on wide int64 key spans.
			hiP, _ := bits.Mul64(rel, uint64(v.anchorCount-1))
			// Safe approximate anchor index using floating slope.
			aGuess := int(float64(rel) / float64(span) * float64(v.anchorCount-1))
			_ = hiP
			if aGuess < 0 {
				aGuess = 0
			} else if aGuess >= v.anchorCount {
				aGuess = v.anchorCount - 1
			}
			aKey := int64(binary.LittleEndian.Uint64(v.payload[v.anchorOff+aGuess*vpk1AnchorBytes:]))
			if aKey == pk {
				return int(binary.LittleEndian.Uint32(v.payload[v.anchorOff+aGuess*vpk1AnchorBytes+8:])), true
			}
			if aKey < pk {
				lo = int(binary.LittleEndian.Uint32(v.payload[v.anchorOff+aGuess*vpk1AnchorBytes+8:])) + 1
				if aGuess+1 < v.anchorCount {
					hi = int(binary.LittleEndian.Uint32(v.payload[v.anchorOff+(aGuess+1)*vpk1AnchorBytes+8:])) - 1
				}
			} else {
				hi = int(binary.LittleEndian.Uint32(v.payload[v.anchorOff+aGuess*vpk1AnchorBytes+8:])) - 1
				if aGuess > 0 {
					lo = int(binary.LittleEndian.Uint32(v.payload[v.anchorOff+(aGuess-1)*vpk1AnchorBytes+8:])) + 1
				}
			}
		}
	}
	// If anchor prediction missed exact bucket (skewed data), widen to full leaf safely.
	if lo <= hi && lo >= 0 && hi < v.rows {
		if row, ok := v.binarySearchPK(pk, lo, hi); ok {
			return row, true
		}
		loVal, _ := v.GetInt64(0, lo)
		hiVal, _ := v.GetInt64(0, hi)
		if pk >= loVal && pk <= hiVal {
			return 0, false
		}
	}
	return v.binarySearchPK(pk, 0, v.rows-1)
}

func (v *VPK1View) binarySearchPK(pk int64, lo, hi int) (int, bool) {
	p := v.payload[v.cols[0].bodyOff:]
	base := v.cols[0].baseInt
	switch v.cols[0].enc {
	case vpk1IntU8:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val := base + int64(p[mid])
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	case vpk1IntU16:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val := base + int64(binary.LittleEndian.Uint16(p[mid*2:]))
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	case vpk1IntU32:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val := base + int64(binary.LittleEndian.Uint32(p[mid*4:]))
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	default:
		for lo <= hi {
			mid := int(uint(lo+hi) >> 1)
			val, ok := v.GetInt64(0, mid)
			if !ok {
				return 0, false
			}
			if val == pk {
				return mid, true
			}
			if val < pk {
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
	}
	return 0, false
}

// RangeScanInt64 appends all row indices whose col value lies in [lo, hi],
// using the inline zone map to skip non-matching leaves in O(1).
func (v *VPK1View) RangeScanInt64(col int, lo, hi int64, dst []uint32) []uint32 {
	if col < 0 || col >= v.colCount || lo > hi || v.rows == 0 {
		return dst
	}
	cm := &v.cols[col]
	if cm.kind != VPK1Int64 || cm.nonNullCount == 0 || cm.maxInt < lo || cm.minInt > hi {
		return dst
	}
	allValid := cm.flags&vpk1ColFlagAllValid != 0
	if allValid && cm.minInt >= lo && cm.maxInt <= hi {
		for r := range v.rows {
			dst = append(dst, uint32(r))
		}
		return dst
	}
	for r := range v.rows {
		val, ok := v.GetInt64(col, r)
		if ok && val >= lo && val <= hi {
			dst = append(dst, uint32(r))
		}
	}
	return dst
}

// FilterSumInt64 computes COUNT and SUM(sumCol) for rows where filterCol is in
// [lo, hi] using inline zone-map pruning/bulk-accept and branchless aligned loops.
func (v *VPK1View) FilterSumInt64(filterCol int, lo, hi int64, sumCol int) (count int64, sum int64) {
	if filterCol < 0 || filterCol >= v.colCount || sumCol < 0 || sumCol >= v.colCount || lo > hi || v.rows == 0 {
		return 0, 0
	}
	fc := &v.cols[filterCol]
	sc := &v.cols[sumCol]
	if fc.kind != VPK1Int64 || sc.kind != VPK1Int64 || fc.nonNullCount == 0 || fc.maxInt < lo || fc.minInt > hi {
		return 0, 0
	}
	fAll := fc.flags&vpk1ColFlagAllValid != 0
	sAll := sc.flags&vpk1ColFlagAllValid != 0
	if fAll && sAll && fc.minInt >= lo && fc.maxInt <= hi {
		return int64(v.rows), sc.sumInt
	}
	if fAll && sAll && fc.enc == vpk1IntU8 && sc.enc == vpk1IntU16 {
		loRel := lo - fc.baseInt
		hiRel := hi - fc.baseInt
		if loRel < 0 {
			loRel = 0
		}
		if loRel > 255 || hiRel < 0 {
			return 0, 0
		}
		if hiRel > 255 {
			hiRel = 255
		}
		loU := uint8(loRel)
		spanU := uint8(hiRel - loRel)
		fp := v.payload[fc.bodyOff : int(fc.bodyOff)+v.rows]
		sp := v.payload[sc.bodyOff : int(sc.bodyOff)+v.rows*2]
		_ = fp[v.rows-1]
		_ = sp[v.rows*2-1]
		var c, dsum int64
		for r := range v.rows {
			var m int64
			if fp[r]-loU <= spanU {
				m = 1
			}
			c += m
			dsum += int64(binary.LittleEndian.Uint16(sp[r*2:])) & -m
		}
		return c, dsum + c*sc.baseInt
	}
	for r := range v.rows {
		fv, ok := v.GetInt64(filterCol, r)
		if !ok || fv < lo || fv > hi {
			continue
		}
		sv, ok2 := v.GetInt64(sumCol, r)
		if ok2 {
			count++
			sum += sv
		}
	}
	return count, sum
}
