package storeio

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
)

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
// Set TableDict to enable table-shared FSST string compression, and PreferBWV1
// to encode dense non-constant int64 columns (other than sorted PK column 0)
// in inline MSB-first BWV1 byte-sliced format for SIMD early-stop scans.
type VPK1EncodeScratch struct {
	TableDict  *VPKTableDict
	PreferBWV1 bool

	payload    []byte
	dir        []byte
	anchors    []byte
	dictHash   []uint32 // open-addressed table storing dictIdx+1 (0 = empty), zero-alloc & noscan
	dictOff    []uint32
	dictBuf    []byte
	fsst       fsstScratch
	fsstBuf    []byte
	alp        ALPScratch
	alpBuf     []byte
	bwv1Buf    []byte
	cascade    CascadeScratch
	ddBuf      []byte
	gorillaBuf []byte
	u64Work    []uint64
	sharedLens []int
	sharedComp []byte
	sharedBuf  []byte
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
		skipBWV1 := hasSortedIntPK && i == 0
		enc, flags, bw, nonNull := vpk1EncodeColumn(cSchema.Kind, in, rows, skipBWV1, sc)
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

func vpk1EncodeColumn(kind VPK1ColKind, in *VPK1ColumnInput, rows int, skipBWV1 bool, sc *VPK1EncodeScratch) (enc, flags, bw uint8, nonNull uint32) {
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
		if sc.PreferBWV1 && allValid && rows >= 16 && !skipBWV1 {
			if encoded, err := EncodeBWV1Int64(sc.bwv1Buf[:0], in.Ints); err == nil {
				sc.bwv1Buf = encoded
				minKey := uint64(minV) ^ (1 << 63)
				maxKey := uint64(maxV) ^ (1 << 63)
				storedBanks := uint8(8 - bwv1FirstDiffBank(minKey, maxKey))
				sc.payload = append(sc.payload, sc.bwv1Buf...)
				return vpk1IntBWV1, flags, storedBanks, nonNull
			}
		}
		bw = uint8(bits.Len64(span))
		// Try unified DoubleDelta+FOR (timestamps/counters) guided by the <2 µs sampler.
		if allValid && rows >= 16 && !skipBWV1 && !sc.PreferBWV1 {
			fixedBytes := 8 + rows*8
			switch {
			case bw <= 8:
				fixedBytes = 8 + rows
			case bw <= 16:
				fixedBytes = 8 + rows*2
			case bw <= 32:
				fixedBytes = 8 + rows*4
			}
			sel := SelectInt64Codec(in.Ints, &sc.cascade)
			if sel == CascadeCodecDoubleDelta || sel == CascadeCodecDeltaFOR {
				if cap(sc.u64Work) < rows {
					sc.u64Work = make([]uint64, rows)
				}
				u := sc.u64Work[:rows]
				for r, v := range in.Ints {
					u[r] = uint64(v)
				}
				if cap(sc.ddBuf) < fixedBytes {
					sc.ddBuf = make([]byte, 0, fixedBytes)
				}
				if encoded, ok := tryEncodeU64DoubleDelta(sc.ddBuf[:0], u, &sc.cascade, fixedBytes); ok {
					sc.ddBuf = encoded
					sc.payload = append(sc.payload, sc.ddBuf...)
					return vpk1IntDoubleDelta, flags, sc.ddBuf[24], nonNull
				}
			}
		}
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
		if allValid && rows >= 8 {
			rawLen := rows * 8
			bestEnc := vpk1FloatRaw
			bestBW := uint8(64)
			var bestBuf []byte

			var mode ALPMode
			sc.alpBuf, mode = EncodeALPFloat64Into(sc.alpBuf[:0], in.Floats, false, &sc.alp)
			if mode != ALPModeFloat64Raw && len(sc.alpBuf) < rawLen {
				bestEnc = vpk1FloatALP
				bestBW = uint8(mode)
				bestBuf = sc.alpBuf
			}
			// Try bit-exact Gorilla/Chimp XOR when ALP falls back to raw or the <2 µs
			// sampler selects Gorilla on smooth IEEE-754 streams.
			if bestEnc == vpk1FloatRaw || SelectFloat64Codec(in.Floats, &sc.cascade) == CascadeCodecGorilla {
				maxB := rawLen
				if bestBuf != nil && len(bestBuf) < maxB {
					maxB = len(bestBuf)
				}
				if cap(sc.u64Work) < rows {
					sc.u64Work = make([]uint64, rows)
				}
				u := sc.u64Work[:rows]
				for r, f := range in.Floats {
					u[r] = math.Float64bits(f)
				}
				if cap(sc.gorillaBuf) < maxB+16 {
					sc.gorillaBuf = make([]byte, 0, maxB+16)
				}
				if gBuf, ok := tryEncodeGorillaXOR(sc.gorillaBuf[:0], u, maxB); ok {
					sc.gorillaBuf = gBuf
					bestEnc = vpk1FloatGorilla
					bestBW = 0
					bestBuf = sc.gorillaBuf
				}
			}
			if bestBuf != nil {
				sc.payload = append(sc.payload, bestBuf...)
				return bestEnc, flags, bestBW, nonNull
			}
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
		if len(sc.dictHash) == 0 {
			sc.dictHash = make([]uint32, 256)
		} else {
			clear(sc.dictHash)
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
				if _, exists := vpk1DictLookup(sc, v); !exists {
					if len(sc.dictOff)-1 >= 65535 {
						dictOK = false
						continue
					}
					idx := uint16(len(sc.dictOff) - 1)
					sc.dictBuf = append(sc.dictBuf, v...)
					sc.dictOff = append(sc.dictOff, uint32(len(sc.dictBuf)))
					vpk1DictInsert(sc, v, idx)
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

		// Try table-shared FSST dict on any dense string column (no min-size gate).
		sharedOK := false
		if sc.TableDict != nil && allValid && rows > 0 {
			if cap(sc.sharedLens) < rows {
				sc.sharedLens = make([]int, rows)
			}
			sLens := sc.sharedLens[:rows]
			sComp := sc.sharedComp[:0]
			for r := range rows {
				start := len(sComp)
				sComp = sc.TableDict.enc.encodeRow(sComp, in.Strings[r])
				sLens[r] = len(sComp) - start
			}
			sc.sharedComp = sComp
			sBuf := binary.LittleEndian.AppendUint64(sc.sharedBuf[:0], sc.TableDict.id)
			sBuf = encodeRawOffsetsFromLens(sBuf, sLens)
			sBuf = append(sBuf, sComp...)
			sc.sharedBuf = sBuf
			if len(sBuf) < min(rawEst, dictEst) {
				sharedOK = true
			}
		}

		// Attempt per-leaf FSST only when dict does not already shrink heavily and input is non-trivial.
		fsstOK := false
		if rows >= 16 && rawTotal >= 512 && dictEst > rawEst/2 {
			sc.fsstBuf = sc.fsstBuf[:0]
			sc.fsstBuf, fsstOK = tryEncodeFSST(sc.fsstBuf, in.Strings, &sc.fsst)
			if fsstOK && len(sc.fsstBuf) >= min(rawEst, dictEst) {
				fsstOK = false
			}
		}
		if sharedOK && allValid && (!fsstOK || len(sc.sharedBuf) <= len(sc.fsstBuf)) {
			sc.payload = append(sc.payload, sc.sharedBuf...)
			return vpk1StrSharedFSST, flags, 0, nonNull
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
						code, _ := vpk1DictLookup(sc, in.Strings[r])
						out[r] = uint8(code)
					}
				}
				return vpk1StrDict8, flags, 8, nonNull
			}
			start := len(sc.payload)
			sc.payload = appendZeroTail(sc.payload, rows*2)
			out := sc.payload[start:]
			for r := range rows {
				if allValid || in.Valid[r] {
					code, _ := vpk1DictLookup(sc, in.Strings[r])
					binary.LittleEndian.PutUint16(out[r*2:], code)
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

func vpk1HashBytes(b []byte) uint32 {
	h := uint32(2166136261)
	for _, c := range b {
		h ^= uint32(c)
		h *= 16777619
	}
	h ^= h >> 16
	h *= 0x7feb352d
	h ^= h >> 15
	return h
}

func vpk1DictLookup(sc *VPK1EncodeScratch, v []byte) (uint16, bool) {
	mask := uint32(len(sc.dictHash) - 1)
	i := vpk1HashBytes(v) & mask
	for {
		slot := sc.dictHash[i]
		if slot == 0 {
			return 0, false
		}
		idx := slot - 1
		s := sc.dictOff[idx]
		e := sc.dictOff[idx+1]
		if bytes.Equal(sc.dictBuf[s:e], v) {
			return uint16(idx), true
		}
		i = (i + 1) & mask
	}
}

func vpk1DictInsert(sc *VPK1EncodeScratch, v []byte, idx uint16) {
	if (int(idx)+1)*2 > len(sc.dictHash) {
		newCap := len(sc.dictHash) * 2
		if newCap < 256 {
			newCap = 256
		}
		nh := make([]uint32, newCap)
		mask := uint32(newCap - 1)
		for _, slot := range sc.dictHash {
			if slot == 0 {
				continue
			}
			di := slot - 1
			j := vpk1HashBytes(sc.dictBuf[sc.dictOff[di]:sc.dictOff[di+1]]) & mask
			for nh[j] != 0 {
				j = (j + 1) & mask
			}
			nh[j] = slot
		}
		sc.dictHash = nh
	}
	mask := uint32(len(sc.dictHash) - 1)
	i := vpk1HashBytes(v) & mask
	for sc.dictHash[i] != 0 {
		i = (i + 1) & mask
	}
	sc.dictHash[i] = uint32(idx) + 1
}
