package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"
)

func encodeU64WithFallback(scratch *CascadeScratch, vals []uint64, choice CascadeCodec, _ bool) ([]byte, CascadeCodec) {
	n := len(vals)
	rawSize := n * 8
	var ok bool
	buf := scratch.bodyBuf[:0]
	switch choice {
	case CascadeCodecConst:
		if buf, ok = tryEncodeU64Const(buf, vals); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecConst
		}
	case CascadeCodecRLE:
		if buf, ok = tryEncodeU64RLE(buf, vals, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecRLE
		}
	case CascadeCodecDoubleDelta:
		if buf, ok = tryEncodeU64DoubleDelta(buf, vals, scratch, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecDoubleDelta
		}
	case CascadeCodecDeltaFOR:
		if buf, ok = tryEncodeU64DeltaFOR(buf, vals, scratch, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecDeltaFOR
		}
	case CascadeCodecDict:
		if buf, ok = tryEncodeU64Dict(buf, vals, scratch, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecDict
		}
	}
	// If sampling picked a codec that didn't beat Raw on the full chunk, fall back cleanly.
	buf = encodeU64Raw(scratch.bodyBuf[:0], vals)
	scratch.bodyBuf = buf
	return buf, CascadeCodecRaw
}

func encodeF64WithFallback(scratch *CascadeScratch, floats []float64, vals []uint64, choice CascadeCodec) ([]byte, CascadeCodec) {
	n := len(vals)
	rawSize := n * 8
	var ok bool
	buf := scratch.bodyBuf[:0]
	bestCodec := CascadeCodecRaw
	switch choice {
	case CascadeCodecConst:
		if buf, ok = tryEncodeU64Const(buf, vals); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecConst
		}
	case CascadeCodecRLE:
		if buf, ok = tryEncodeU64RLE(buf, vals, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecRLE
		}
	case CascadeCodecGorilla:
		if buf, ok = tryEncodeGorillaXOR(buf, vals, rawSize); ok {
			bestCodec = CascadeCodecGorilla
		}
	case CascadeCodecDict:
		if buf, ok = tryEncodeU64Dict(buf, vals, scratch, rawSize); ok {
			bestCodec = CascadeCodecDict
		}
	}
	// Trial bit-exact ALP decimal-scaled float encoding when it strictly beats
	// the current best (and rawSize).
	bestLen := rawSize
	if bestCodec != CascadeCodecRaw {
		bestLen = len(buf)
	}
	if n >= 8 {
		scratch.alpBuf, _ = EncodeALPFloat64Into(scratch.alpBuf[:0], floats, false, &scratch.alp)
		if len(scratch.alpBuf) > 0 && len(scratch.alpBuf) < bestLen {
			buf = append(buf[:0], scratch.alpBuf...)
			scratch.bodyBuf = buf
			return buf, CascadeCodecALP
		}
	}
	if bestCodec != CascadeCodecRaw {
		scratch.bodyBuf = buf
		return buf, bestCodec
	}
	buf = encodeU64Raw(scratch.bodyBuf[:0], vals)
	scratch.bodyBuf = buf
	return buf, CascadeCodecRaw
}

func tryEncodeU64Const(dst []byte, vals []uint64) ([]byte, bool) {
	first := vals[0]
	for i := 1; i < len(vals); i++ {
		if vals[i] != first {
			return dst[:0], false
		}
	}
	return binary.LittleEndian.AppendUint64(dst[:0], first), true
}

func tryEncodeU64RLE(dst []byte, vals []uint64, maxBytes int) ([]byte, bool) {
	n := len(vals)
	dst = binary.LittleEndian.AppendUint32(dst[:0], 0) // placeholder runCount
	cur := vals[0]
	cnt := uint32(1)
	runs := uint32(0)
	for i := 1; i < n; i++ {
		if vals[i] == cur {
			cnt++
			continue
		}
		if len(dst)+12 >= maxBytes {
			return dst[:0], false
		}
		dst = binary.LittleEndian.AppendUint64(dst, cur)
		dst = binary.LittleEndian.AppendUint32(dst, cnt)
		runs++
		cur = vals[i]
		cnt = 1
	}
	if len(dst)+12 >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint64(dst, cur)
	dst = binary.LittleEndian.AppendUint32(dst, cnt)
	runs++
	binary.LittleEndian.PutUint32(dst[0:4], runs)
	return dst, true
}

func tryEncodeU64DeltaFOR(dst []byte, vals []uint64, scratch *CascadeScratch, maxBytes int) ([]byte, bool) {
	n := len(vals)
	if n < 2 {
		return dst[:0], false
	}
	first := vals[0]
	d0 := int64(vals[1] - first)
	minD, maxD := d0, d0
	for i := 2; i < n; i++ {
		d := int64(vals[i] - vals[i-1])
		if d < minD {
			minD = d
		}
		if d > maxD {
			maxD = d
		}
	}
	baseD := uint64(minD)
	width := bits.Len64(uint64(maxD) - uint64(minD))
	total := 17 + cascadePackedBytes(n-1, width)
	if total >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint64(dst[:0], first)
	dst = binary.LittleEndian.AppendUint64(dst, baseD)
	dst = append(dst, uint8(width))
	if width == 0 {
		return dst, true
	}
	pack := slices.Grow(scratch.packBuf[:0], n-1)[:n-1]
	for i := 1; i < n; i++ {
		pack[i-1] = (vals[i] - vals[i-1]) - baseD
	}
	scratch.packBuf = pack
	return cascadeAppendBitpacked(dst, pack, width), true
}

func tryEncodeU64DoubleDelta(dst []byte, vals []uint64, scratch *CascadeScratch, maxBytes int) ([]byte, bool) {
	n := len(vals)
	if n < 3 {
		return tryEncodeU64DeltaFOR(dst, vals, scratch, maxBytes)
	}
	first := vals[0]
	firstD := vals[1] - first
	prevD := firstD
	dd0 := int64((vals[2] - vals[1]) - prevD)
	minDD, maxDD := dd0, dd0
	prevD = vals[2] - vals[1]
	for i := 3; i < n; i++ {
		d := vals[i] - vals[i-1]
		dd := int64(d - prevD)
		if dd < minDD {
			minDD = dd
		}
		if dd > maxDD {
			maxDD = dd
		}
		prevD = d
	}
	baseDD := uint64(minDD)
	width := bits.Len64(uint64(maxDD) - uint64(minDD))
	total := 25 + cascadePackedBytes(n-2, width)
	if total >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint64(dst[:0], first)
	dst = binary.LittleEndian.AppendUint64(dst, firstD)
	dst = binary.LittleEndian.AppendUint64(dst, baseDD)
	dst = append(dst, uint8(width))
	if width == 0 {
		return dst, true
	}
	pack := slices.Grow(scratch.packBuf[:0], n-2)[:n-2]
	prevD = firstD
	for i := 2; i < n; i++ {
		d := vals[i] - vals[i-1]
		pack[i-2] = (d - prevD) - baseDD
		prevD = d
	}
	scratch.packBuf = pack
	return cascadeAppendBitpacked(dst, pack, width), true
}

// tryEncodeGorillaXOR encodes bit-exact float64 values using Gorilla/Chimp XOR
// windowing (LSB-first safe bit writer, no unsafe).
func tryEncodeGorillaXOR(dst []byte, vals []uint64, maxBytes int) ([]byte, bool) {
	n := len(vals)
	dst = binary.LittleEndian.AppendUint64(dst[:0], vals[0])
	if n == 1 {
		return dst, true
	}
	var bw cascadeBitWriter
	bw.buf = dst
	prev := vals[0]
	prevLead, prevTrail, prevSig := 255, 0, 0
	for i := 1; i < n; i++ {
		cur := vals[i]
		xor := cur ^ prev
		prev = cur
		if xor == 0 {
			bw.writeBits(0, 1)
		} else {
			lead := min(bits.LeadingZeros64(xor), 31)
			trail := bits.TrailingZeros64(xor)
			sig := 64 - lead - trail
			if prevLead != 255 && lead >= prevLead && trail >= prevTrail {
				bw.writeBits(1, 2) // control bits: 1 (nonzero), 0 (reuse window) LSB-first
				bw.writeBits(xor>>uint(prevTrail), prevSig)
			} else {
				bw.writeBits(3, 2) // control bits: 1 (nonzero), 1 (new window) LSB-first
				bw.writeBits(uint64(lead), 5)
				bw.writeBits(uint64(sig-1), 6)
				bw.writeBits(xor>>uint(trail), sig)
				prevLead, prevTrail, prevSig = lead, trail, sig
			}
		}
		if len(bw.buf)+9 >= maxBytes {
			return dst[:0], false
		}
	}
	out := bw.flush()
	if len(out) >= maxBytes {
		return dst[:0], false
	}
	return out, true
}

func tryEncodeU64Dict(dst []byte, vals []uint64, scratch *CascadeScratch, maxBytes int) ([]byte, bool) {
	n := len(vals)
	scratch.resetDict()
	codes := slices.Grow(scratch.codes[:0], n)[:n]
	mask := uint64(vpc2DictHashSize - 1)
	for i := range n {
		v := vals[i]
		h := cascadeMix64(v)
		pos := h & mask
		for {
			slot := &scratch.dictSlots[pos]
			if slot.used == 0 {
				if len(scratch.dictU64) >= vpc2MaxDictCount {
					scratch.codes = codes
					return dst[:0], false
				}
				idx := int32(len(scratch.dictU64))
				scratch.dictU64 = append(scratch.dictU64, v)
				slot.hash = h
				slot.entry = idx
				slot.used = 1
				scratch.dictUsed = append(scratch.dictUsed, uint32(pos))
				codes[i] = uint32(idx)
				break
			}
			if slot.hash == h && scratch.dictU64[slot.entry] == v {
				codes[i] = uint32(slot.entry)
				break
			}
			pos = (pos + 1) & mask
		}
	}
	scratch.codes = codes
	dc := len(scratch.dictU64)
	cw := bits.Len(uint(max(1, dc-1)))
	total := 4 + dc*8 + 1 + cascadePackedBytes(n, cw)
	if total >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint32(dst[:0], uint32(dc))
	for i := range dc {
		dst = binary.LittleEndian.AppendUint64(dst, scratch.dictU64[i])
	}
	dst = append(dst, uint8(cw))
	if cw == 0 {
		return dst, true
	}
	pack := slices.Grow(scratch.packBuf[:0], n)[:n]
	for i := range n {
		pack[i] = uint64(codes[i])
	}
	scratch.packBuf = pack
	return cascadeAppendBitpacked(dst, pack, cw), true
}

func encodeU64Raw(dst []byte, vals []uint64) []byte {
	n := len(vals)
	dst = appendZeroTail(dst[:0], n*8)
	for i := range n {
		binary.LittleEndian.PutUint64(dst[i*8:], vals[i])
	}
	return dst
}

func encodeBytesWithFallback(scratch *CascadeScratch, vals [][]byte, choice CascadeCodec) ([]byte, CascadeCodec, error) {
	n := len(vals)
	rawSize := (n + 1) * 4
	for i := range n {
		rawSize += len(vals[i])
	}
	var ok bool
	buf := scratch.bodyBuf[:0]
	switch choice {
	case CascadeCodecConst:
		if buf, ok = tryEncodeBytesConst(buf, vals); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecConst, nil
		}
	case CascadeCodecRLE:
		if buf, ok = tryEncodeBytesRLE(buf, vals, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecRLE, nil
		}
	case CascadeCodecDict:
		if buf, ok = tryEncodeBytesDict(buf, vals, scratch, rawSize); ok {
			scratch.bodyBuf = buf
			return buf, CascadeCodecDict, nil
		}
	}
	// Fixed-length and 4-bit hex nibble fast paths eliminate +4 B/row offset bloat.
	if buf, ok = tryEncodeBytesFixedHex(buf, vals, rawSize); ok {
		scratch.bodyBuf = buf
		return buf, CascadeCodecFixedHex, nil
	}
	if buf, ok = tryEncodeBytesFixedRaw(buf, vals, rawSize); ok {
		scratch.bodyBuf = buf
		return buf, CascadeCodecFixedRaw, nil
	}
	buf = encodeBytesRaw(scratch.bodyBuf[:0], vals)
	scratch.bodyBuf = buf
	return buf, CascadeCodecRaw, nil
}

func cascadeHexVal(b byte) (byte, bool, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', false, true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, false, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true, true
	default:
		return 0, false, false
	}
}

// tryEncodeBytesFixedHex encodes equal-length pure-hex strings (lowercase or
// uppercase, not mixed) 2:1 into packed 4-bit nibbles.
func tryEncodeBytesFixedHex(dst []byte, vals [][]byte, maxBytes int) ([]byte, bool) {
	n := len(vals)
	if n == 0 || len(vals[0]) == 0 {
		return dst[:0], false
	}
	elemLen := len(vals[0])
	packedElem := (elemLen + 1) >> 1
	total := 5 + n*packedElem
	if total >= maxBytes {
		return dst[:0], false
	}
	hasLower, hasUpper := false, false
	for i := range n {
		s := vals[i]
		if len(s) != elemLen {
			return dst[:0], false
		}
		for j := range elemLen {
			c := s[j]
			if c >= '0' && c <= '9' {
				continue
			}
			if c >= 'a' && c <= 'f' {
				hasLower = true
				continue
			}
			if c >= 'A' && c <= 'F' {
				hasUpper = true
				continue
			}
			return dst[:0], false
		}
		if hasLower && hasUpper {
			return dst[:0], false
		}
	}
	var caseFlag byte
	if hasUpper {
		caseFlag = 1
	}
	dst = slices.Grow(dst[:0], total)[:total]
	binary.LittleEndian.PutUint32(dst[0:4], uint32(elemLen))
	dst[4] = caseFlag
	pos := 5
	for i := range n {
		s := vals[i]
		j := 0
		for ; j+1 < elemLen; j += 2 {
			hi, _, _ := cascadeHexVal(s[j])
			lo, _, _ := cascadeHexVal(s[j+1])
			dst[pos] = (hi << 4) | lo
			pos++
		}
		if j < elemLen {
			hi, _, _ := cascadeHexVal(s[j])
			dst[pos] = hi << 4
			pos++
		}
	}
	return dst, true
}

// tryEncodeBytesFixedRaw encodes equal-length strings without +4 B/row offsets.
func tryEncodeBytesFixedRaw(dst []byte, vals [][]byte, maxBytes int) ([]byte, bool) {
	n := len(vals)
	if n == 0 {
		return dst[:0], false
	}
	elemLen := len(vals[0])
	total := 4 + n*elemLen
	if total >= maxBytes {
		return dst[:0], false
	}
	for i := 1; i < n; i++ {
		if len(vals[i]) != elemLen {
			return dst[:0], false
		}
	}
	dst = slices.Grow(dst[:0], total)[:total]
	binary.LittleEndian.PutUint32(dst[0:4], uint32(elemLen))
	pos := 4
	for i := range n {
		pos += copy(dst[pos:], vals[i])
	}
	return dst, true
}

func tryEncodeBytesConst(dst []byte, vals [][]byte) ([]byte, bool) {
	first := vals[0]
	for i := 1; i < len(vals); i++ {
		if !bytes.Equal(vals[i], first) {
			return dst[:0], false
		}
	}
	dst = binary.LittleEndian.AppendUint32(dst[:0], uint32(len(first)))
	return append(dst, first...), true
}

func tryEncodeBytesRLE(dst []byte, vals [][]byte, maxBytes int) ([]byte, bool) {
	n := len(vals)
	dst = binary.LittleEndian.AppendUint32(dst[:0], 0)
	cur := vals[0]
	cnt := uint32(1)
	runs := uint32(0)
	for i := 1; i < n; i++ {
		if bytes.Equal(vals[i], cur) {
			cnt++
			continue
		}
		if uint64(len(dst))+8+uint64(len(cur)) >= uint64(maxBytes) {
			return dst[:0], false
		}
		dst = binary.LittleEndian.AppendUint32(dst, cnt)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(cur)))
		dst = append(dst, cur...)
		runs++
		cur = vals[i]
		cnt = 1
	}
	if uint64(len(dst))+8+uint64(len(cur)) >= uint64(maxBytes) {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint32(dst, cnt)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(cur)))
	dst = append(dst, cur...)
	runs++
	binary.LittleEndian.PutUint32(dst[0:4], runs)
	return dst, true
}

func tryEncodeBytesDict(dst []byte, vals [][]byte, scratch *CascadeScratch, maxBytes int) ([]byte, bool) {
	n := len(vals)
	scratch.resetDict()
	codes := slices.Grow(scratch.codes[:0], n)[:n]
	mask := uint64(vpc2DictHashSize - 1)
	dictBytesLen := 0
	for i := range n {
		s := vals[i]
		h := cascadeFNV1a(s)
		pos := h & mask
		for {
			slot := &scratch.dictSlots[pos]
			if slot.used == 0 {
				if len(scratch.dictSpans) >= vpc2MaxDictCount || uint64(dictBytesLen)+uint64(len(s)) >= uint64(maxBytes) {
					scratch.codes = codes
					return dst[:0], false
				}
				idx := int32(len(scratch.dictSpans))
				scratch.dictSpans = append(scratch.dictSpans, vpc2Span{off: uint32(i), len: uint32(len(s))})
				dictBytesLen += len(s)
				slot.hash = h
				slot.entry = idx
				slot.used = 1
				scratch.dictUsed = append(scratch.dictUsed, uint32(pos))
				codes[i] = uint32(idx)
				break
			}
			if slot.hash == h && bytes.Equal(vals[scratch.dictSpans[slot.entry].off], s) {
				codes[i] = uint32(slot.entry)
				break
			}
			pos = (pos + 1) & mask
		}
	}
	scratch.codes = codes
	dc := len(scratch.dictSpans)
	cw := bits.Len(uint(max(1, dc-1)))
	total := 4 + (dc+1)*4 + dictBytesLen + 1 + cascadePackedBytes(n, cw)
	if total >= maxBytes {
		return dst[:0], false
	}
	dst = binary.LittleEndian.AppendUint32(dst[:0], uint32(dc))
	var off uint32
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	for _, sp := range scratch.dictSpans {
		off += sp.len
		dst = binary.LittleEndian.AppendUint32(dst, off)
	}
	for _, sp := range scratch.dictSpans {
		dst = append(dst, vals[sp.off]...)
	}
	dst = append(dst, uint8(cw))
	if cw == 0 {
		return dst, true
	}
	pack := slices.Grow(scratch.packBuf[:0], n)[:n]
	for i := range n {
		pack[i] = uint64(codes[i])
	}
	scratch.packBuf = pack
	return cascadeAppendBitpacked(dst, pack, cw), true
}

func encodeBytesRaw(dst []byte, vals [][]byte) []byte {
	n := len(vals)
	var off uint32
	dst = binary.LittleEndian.AppendUint32(dst[:0], 0)
	for i := range n {
		off += uint32(len(vals[i]))
		dst = binary.LittleEndian.AppendUint32(dst, off)
	}
	for i := range n {
		dst = append(dst, vals[i]...)
	}
	return dst
}
