package replication

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
)

func encodeStringStream(dst []byte, cv *VCRColumnView, n int, scratch *VCRScratch) ([]byte, uint8, error) {
	// Reset only occupied dictionary slots in O(unique).
	for _, slotIdx := range scratch.dictUsed {
		scratch.dictSlots[slotIdx].used = 0
	}
	scratch.dictUsed = scratch.dictUsed[:0]
	scratch.dictSpans = scratch.dictSpans[:0]
	scratch.codes = slices.Grow(scratch.codes[:0], n)[:n]

	var firstStr []byte
	haveFirst := false
	allSame := true
	dictInit := false
	var prevStr []byte
	var prevCode uint32
	runs := 0
	rlePayloadBytes := 0
	rawBytes := 0
	dictOK := true
	dictPayloadBytes := 0

	for r := range n {
		var s []byte
		if cv.HasNulls && cv.IsNull(r) {
			if haveFirst {
				s = prevStr
			}
		} else {
			s = cv.Strs[r]
			if uint64(len(s)) > uint64(vcrMaxStrLen) {
				return dst, 0, ErrVCR1Limit
			}
		}
		rawBytes += len(s)
		if !haveFirst {
			firstStr = s
			prevStr = s
			haveFirst = true
			runs = 1
			rlePayloadBytes = 8 + len(s)
			scratch.codes[r] = 0
			prevCode = 0
			continue
		}
		if bytes.Equal(s, prevStr) {
			scratch.codes[r] = prevCode
			continue
		}
		if allSame {
			allSame = false
			// Lazily insert firstStr as dict entry 0 once a second value appears.
			if _, ok := scratch.dictLookupInsert(cv, 0, firstStr); ok {
				dictInit = true
				dictPayloadBytes += len(firstStr)
			} else {
				dictOK = false
			}
		}
		runs++
		rlePayloadBytes += 8 + len(s)
		prevStr = s
		if dictOK && dictInit {
			code, ok := scratch.dictLookupInsert(cv, r, s)
			if !ok {
				dictOK = false
			} else {
				scratch.codes[r] = code
				prevCode = code
				if int(code) == len(scratch.dictSpans)-1 {
					dictPayloadBytes += len(s)
				}
			}
		}
	}

	if allSame {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(firstStr)))
		return append(dst, firstStr...), vcrStrEncConst, nil
	}

	// Raw size: offsets[(n+1)*4] + rawBytes.
	rawSize := (n+1)*4 + rawBytes
	// RLE size: runCount(4) + sum(runLen(4)+strLen(4)+len(s)).
	rleSize := 4 + rlePayloadBytes
	// Dict size: dictCount(4) + offsets[(dictCount+1)*4] + dictBytes + codeWidth(1) + packedCodes.
	dictCount := len(scratch.dictSpans)
	codeWidth := 0
	dictSize := math.MaxInt
	if dictOK && dictCount > 0 {
		codeWidth = bitWidth64(uint64(dictCount - 1))
		dictSize = 4 + (dictCount+1)*4 + dictPayloadBytes + 1 + packedBytes(n, codeWidth)
	}

	bestMode := vcrStrEncRaw
	bestSize := rawSize
	if dictSize < bestSize {
		bestMode = vcrStrEncDict
		bestSize = dictSize
	}
	if rleSize < bestSize {
		bestMode = vcrStrEncRLE
	}

	switch bestMode {
	case vcrStrEncRLE:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(runs))
		var cur []byte
		haveCur := false
		cnt := uint32(0)
		for r := range n {
			var s []byte
			if cv.HasNulls && cv.IsNull(r) {
				s = cur
			} else {
				s = cv.Strs[r]
			}
			if !haveCur {
				cur = s
				haveCur = true
				cnt = 1
				continue
			}
			if bytes.Equal(s, cur) {
				cnt++
				continue
			}
			dst = binary.LittleEndian.AppendUint32(dst, cnt)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(cur)))
			dst = append(dst, cur...)
			cur = s
			cnt = 1
		}
		dst = binary.LittleEndian.AppendUint32(dst, cnt)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(cur)))
		return append(dst, cur...), vcrStrEncRLE, nil

	case vcrStrEncDict:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(dictCount))
		var off uint32
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		for _, sp := range scratch.dictSpans {
			off += sp.len
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		for _, sp := range scratch.dictSpans {
			if cv.HasNulls && cv.IsNull(int(sp.off)) {
				// Representative row for initial NULL before first non-null is empty string.
				continue
			}
			dst = append(dst, cv.Strs[sp.off]...)
		}
		dst = append(dst, uint8(codeWidth))
		if codeWidth == 0 {
			return dst, vcrStrEncDict, nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		for r := range n {
			pack[r] = uint64(scratch.codes[r])
		}
		scratch.packBuf = pack
		return appendBitpacked(dst, pack, codeWidth), vcrStrEncDict, nil

	default:
		var off uint32
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		for r := range n {
			var s []byte
			if !cv.HasNulls || !cv.IsNull(r) {
				s = cv.Strs[r]
			}
			off += uint32(len(s))
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		for r := range n {
			if cv.HasNulls && cv.IsNull(r) {
				continue
			}
			dst = append(dst, cv.Strs[r]...)
		}
		return dst, vcrStrEncRaw, nil
	}
}

func (scratch *VCRScratch) dictLookupInsert(cv *VCRColumnView, row int, s []byte) (uint32, bool) {
	h := vcrFNV1a(s)
	mask := uint64(vcrDictHashSize - 1)
	pos := h & mask
	for {
		slot := &scratch.dictSlots[pos]
		if slot.used == 0 {
			if len(scratch.dictSpans) >= vcrMaxDictCount {
				return 0, false
			}
			idx := int32(len(scratch.dictSpans))
			scratch.dictSpans = append(scratch.dictSpans, vcrSpan{off: uint32(row), len: uint32(len(s))})
			slot.hash = h
			slot.entry = idx
			slot.used = 1
			scratch.dictUsed = append(scratch.dictUsed, uint16(pos))
			return uint32(idx), true
		}
		if slot.hash == h {
			sp := scratch.dictSpans[slot.entry]
			var existing []byte
			if !cv.HasNulls || !cv.IsNull(int(sp.off)) {
				existing = cv.Strs[sp.off]
			}
			if bytes.Equal(existing, s) {
				return uint32(slot.entry), true
			}
		}
		pos = (pos + 1) & mask
	}
}

func (cv *VCRColumnView) decodeStringStream(src []byte, encMode uint8, n int, scratch *VCRScratch) error {
	switch encMode {
	case vcrStrEncConst:
		if len(src) < 4 {
			return ErrVCR1Corrupt
		}
		ln := binary.LittleEndian.Uint32(src[0:4])
		if uint64(ln) > uint64(vcrMaxStrLen) || uint64(4)+uint64(ln) != uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		val := src[4 : 4+ln : 4+ln]
		if cv.HasNulls {
			for r := range n {
				if cv.IsNull(r) {
					cv.Strs[r] = nil
				} else {
					cv.Strs[r] = val
				}
			}
		} else {
			for r := range n {
				cv.Strs[r] = val
			}
		}
		return nil

	case vcrStrEncRLE:
		if len(src) < 4 {
			return ErrVCR1Corrupt
		}
		runs := binary.LittleEndian.Uint32(src[0:4])
		if uint64(runs) > uint64(n) {
			return ErrVCR1Corrupt
		}
		pos := 4
		out := 0
		for range runs {
			if uint64(pos)+8 > uint64(len(src)) {
				return ErrVCR1Corrupt
			}
			cnt := binary.LittleEndian.Uint32(src[pos : pos+4])
			ln := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
			pos += 8
			if cnt == 0 || uint64(out)+uint64(cnt) > uint64(n) ||
				uint64(ln) > uint64(vcrMaxStrLen) || uint64(pos)+uint64(ln) > uint64(len(src)) {
				return ErrVCR1Corrupt
			}
			val := src[pos : pos+int(ln) : pos+int(ln)]
			pos += int(ln)
			end := out + int(cnt)
			if cv.HasNulls {
				for r := out; r < end; r++ {
					if cv.IsNull(r) {
						cv.Strs[r] = nil
					} else {
						cv.Strs[r] = val
					}
				}
			} else {
				for r := out; r < end; r++ {
					cv.Strs[r] = val
				}
			}
			out = end
		}
		if out != n || pos != len(src) {
			return ErrVCR1Corrupt
		}
		return nil

	case vcrStrEncDict:
		if len(src) < 4 {
			return ErrVCR1Corrupt
		}
		dictCount := binary.LittleEndian.Uint32(src[0:4])
		if dictCount == 0 || dictCount > vcrMaxDictCount {
			return ErrVCR1Corrupt
		}
		offBytes := uint64(dictCount+1) * 4
		if uint64(4)+offBytes > uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		offSec := src[4 : 4+int(offBytes)]
		if binary.LittleEndian.Uint32(offSec[0:4]) != 0 {
			return ErrVCR1Corrupt
		}
		totalDictBytes := binary.LittleEndian.Uint32(offSec[dictCount*4 : dictCount*4+4])
		dictStart := uint64(4) + offBytes
		if dictStart+uint64(totalDictBytes)+1 > uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		dictData := src[dictStart : dictStart+uint64(totalDictBytes)]
		// Validate monotonic offsets and capture spans into scratch.
		scratch.dictSpans = slices.Grow(scratch.dictSpans[:0], int(dictCount))[:int(dictCount)]
		prevOff := uint32(0)
		for i := range int(dictCount) {
			endOff := binary.LittleEndian.Uint32(offSec[(i+1)*4 : (i+2)*4])
			if endOff < prevOff || endOff > totalDictBytes || uint64(endOff-prevOff) > uint64(vcrMaxStrLen) {
				return ErrVCR1Corrupt
			}
			scratch.dictSpans[i] = vcrSpan{off: prevOff, len: endOff - prevOff}
			prevOff = endOff
		}
		widthPos := int(dictStart + uint64(totalDictBytes))
		codeWidth := int(src[widthPos])
		wantWidth := bitWidth64(uint64(dictCount - 1))
		if codeWidth != wantWidth {
			return ErrVCR1Corrupt
		}
		packed := src[widthPos+1:]
		if codeWidth == 0 {
			if len(packed) != 0 {
				return ErrVCR1Corrupt
			}
			sp := scratch.dictSpans[0]
			val := dictData[sp.off : sp.off+sp.len : sp.off+sp.len]
			for r := range n {
				if cv.HasNulls && cv.IsNull(r) {
					cv.Strs[r] = nil
				} else {
					cv.Strs[r] = val
				}
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		if err := unpackBitpacked(pack, packed, codeWidth); err != nil {
			return err
		}
		scratch.packBuf = pack
		for r := range n {
			if cv.HasNulls && cv.IsNull(r) {
				cv.Strs[r] = nil
				continue
			}
			code := pack[r]
			if code >= uint64(dictCount) {
				return ErrVCR1Corrupt
			}
			sp := scratch.dictSpans[code]
			cv.Strs[r] = dictData[sp.off : sp.off+sp.len : sp.off+sp.len]
		}
		return nil

	case vcrStrEncRaw:
		offBytes := uint64(n+1) * 4
		if offBytes > uint64(len(src)) {
			return ErrVCR1Corrupt
		}
		offSec := src[0:int(offBytes)]
		if binary.LittleEndian.Uint32(offSec[0:4]) != 0 {
			return ErrVCR1Corrupt
		}
		rawBytes := src[int(offBytes):]
		rawLen := uint32(len(rawBytes))
		prevOff := uint32(0)
		for r := range n {
			endOff := binary.LittleEndian.Uint32(offSec[(r+1)*4 : (r+2)*4])
			if endOff < prevOff || endOff > rawLen || uint64(endOff-prevOff) > uint64(vcrMaxStrLen) {
				return ErrVCR1Corrupt
			}
			if cv.HasNulls && cv.IsNull(r) {
				cv.Strs[r] = nil
			} else {
				cv.Strs[r] = rawBytes[prevOff:endOff:endOff]
			}
			prevOff = endOff
		}
		if prevOff != rawLen {
			return ErrVCR1Corrupt
		}
		return nil

	default:
		return ErrVCR1Corrupt
	}
}

func vcrFNV1a(b []byte) uint64 {
	const (
		seed  = 0x9e3779b97f4a7c15
		prime = 0xbf58476d1ce4e5b9
	)
	h := uint64(seed) ^ uint64(len(b))*prime
	for len(b) >= 8 {
		h ^= binary.LittleEndian.Uint64(b)
		h *= prime
		h ^= h >> 31
		b = b[8:]
	}
	if len(b) >= 4 {
		h ^= uint64(binary.LittleEndian.Uint32(b))
		h *= prime
		b = b[4:]
	}
	for _, c := range b {
		h ^= uint64(c)
		h *= prime
	}
	return h ^ (h >> 32)
}
