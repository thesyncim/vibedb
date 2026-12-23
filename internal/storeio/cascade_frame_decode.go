package storeio

import (
	"encoding/binary"
	"math/bits"
	"slices"
)

func decodeU64Body(dst []uint64, src []byte, codec CascadeCodec, scratch *CascadeScratch) error {
	n := len(dst)
	switch codec {
	case CascadeCodecConst:
		if len(src) != 8 {
			return ErrCascadeCorrupt
		}
		v := binary.LittleEndian.Uint64(src)
		for i := range n {
			dst[i] = v
		}
		return nil

	case CascadeCodecRaw:
		if uint64(len(src)) != uint64(n)*8 {
			return ErrCascadeCorrupt
		}
		for i := range n {
			dst[i] = binary.LittleEndian.Uint64(src[i*8:])
		}
		return nil

	case CascadeCodecRLE:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		runs := binary.LittleEndian.Uint32(src[0:4])
		if uint64(runs) > uint64(n) || uint64(len(src)-4) != uint64(runs)*12 {
			return ErrCascadeCorrupt
		}
		pos := 4
		out := 0
		for range runs {
			val := binary.LittleEndian.Uint64(src[pos : pos+8])
			cnt := binary.LittleEndian.Uint32(src[pos+8 : pos+12])
			pos += 12
			if cnt == 0 || uint64(out)+uint64(cnt) > uint64(n) {
				return ErrCascadeCorrupt
			}
			end := out + int(cnt)
			for i := out; i < end; i++ {
				dst[i] = val
			}
			out = end
		}
		if out != n {
			return ErrCascadeCorrupt
		}
		return nil

	case CascadeCodecDeltaFOR:
		if len(src) < 17 {
			return ErrCascadeCorrupt
		}
		first := binary.LittleEndian.Uint64(src[0:8])
		baseD := binary.LittleEndian.Uint64(src[8:16])
		width := int(src[16])
		if width > 64 || n < 2 {
			return ErrCascadeCorrupt
		}
		packed := src[17:]
		dst[0] = first
		if width == 0 {
			if len(packed) != 0 {
				return ErrCascadeCorrupt
			}
			cur := first
			for i := 1; i < n; i++ {
				cur += baseD
				dst[i] = cur
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n-1)[:n-1]
		if err := cascadeUnpackBitpacked(pack, packed, width); err != nil {
			return err
		}
		scratch.packBuf = pack
		cur := first
		for i := 1; i < n; i++ {
			cur += baseD + pack[i-1]
			dst[i] = cur
		}
		return nil

	case CascadeCodecDoubleDelta:
		if n < 3 {
			return decodeU64Body(dst, src, CascadeCodecDeltaFOR, scratch)
		}
		if len(src) < 25 {
			return ErrCascadeCorrupt
		}
		first := binary.LittleEndian.Uint64(src[0:8])
		firstD := binary.LittleEndian.Uint64(src[8:16])
		baseDD := binary.LittleEndian.Uint64(src[16:24])
		width := int(src[24])
		if width > 64 {
			return ErrCascadeCorrupt
		}
		packed := src[25:]
		dst[0] = first
		dst[1] = first + firstD
		prevD := firstD
		cur := dst[1]
		if width == 0 {
			if len(packed) != 0 {
				return ErrCascadeCorrupt
			}
			for i := 2; i < n; i++ {
				d := prevD + baseDD
				cur += d
				dst[i] = cur
				prevD = d
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n-2)[:n-2]
		if err := cascadeUnpackBitpacked(pack, packed, width); err != nil {
			return err
		}
		scratch.packBuf = pack
		for i := 2; i < n; i++ {
			d := prevD + baseDD + pack[i-2]
			cur += d
			dst[i] = cur
			prevD = d
		}
		return nil

	case CascadeCodecGorilla:
		return decodeGorillaU64Into(dst, src, n)

	case CascadeCodecDict:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		dc := binary.LittleEndian.Uint32(src[0:4])
		if dc == 0 || dc > vpc2MaxDictCount {
			return ErrCascadeCorrupt
		}
		tableEnd := uint64(4) + uint64(dc)*8
		if tableEnd+1 > uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		dictU := slices.Grow(scratch.dictU64[:0], int(dc))[:int(dc)]
		for i := range int(dc) {
			dictU[i] = binary.LittleEndian.Uint64(src[4+i*8:])
		}
		scratch.dictU64 = dictU
		cw := int(src[int(tableEnd)])
		if cw != bits.Len(uint(dc-1)) {
			return ErrCascadeCorrupt
		}
		packed := src[int(tableEnd)+1:]
		if cw == 0 {
			if len(packed) != 0 {
				return ErrCascadeCorrupt
			}
			v := dictU[0]
			for i := range n {
				dst[i] = v
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		if err := cascadeUnpackBitpacked(pack, packed, cw); err != nil {
			return err
		}
		scratch.packBuf = pack
		for i := range n {
			code := pack[i]
			if code >= uint64(dc) {
				return ErrCascadeCorrupt
			}
			dst[i] = dictU[code]
		}
		return nil

	default:
		return ErrCascadeCorrupt
	}
}

// --- Bytes Codecs ---

func decodeBytesBody(dst [][]byte, src []byte, codec CascadeCodec, scratch *CascadeScratch) error {
	n := len(dst)
	switch codec {
	case CascadeCodecConst:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		ln := binary.LittleEndian.Uint32(src[0:4])
		if uint64(ln) > uint64(vpc2MaxStrBytes) || uint64(4)+uint64(ln) != uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		v := src[4 : 4+ln : 4+ln]
		for i := range n {
			dst[i] = v
		}
		return nil

	case CascadeCodecRLE:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		runs := binary.LittleEndian.Uint32(src[0:4])
		if uint64(runs) > uint64(n) {
			return ErrCascadeCorrupt
		}
		pos := 4
		out := 0
		for range runs {
			if uint64(pos)+8 > uint64(len(src)) {
				return ErrCascadeCorrupt
			}
			cnt := binary.LittleEndian.Uint32(src[pos : pos+4])
			ln := binary.LittleEndian.Uint32(src[pos+4 : pos+8])
			pos += 8
			if cnt == 0 || uint64(out)+uint64(cnt) > uint64(n) ||
				uint64(ln) > uint64(vpc2MaxStrBytes) || uint64(pos)+uint64(ln) > uint64(len(src)) {
				return ErrCascadeCorrupt
			}
			v := src[pos : pos+int(ln) : pos+int(ln)]
			pos += int(ln)
			end := out + int(cnt)
			for i := out; i < end; i++ {
				dst[i] = v
			}
			out = end
		}
		if out != n || pos != len(src) {
			return ErrCascadeCorrupt
		}
		return nil

	case CascadeCodecDict:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		dc := binary.LittleEndian.Uint32(src[0:4])
		if dc == 0 || dc > vpc2MaxDictCount {
			return ErrCascadeCorrupt
		}
		offBytes := uint64(dc+1) * 4
		if uint64(4)+offBytes > uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		offSec := src[4 : 4+int(offBytes)]
		if binary.LittleEndian.Uint32(offSec[0:4]) != 0 {
			return ErrCascadeCorrupt
		}
		totalBytes := binary.LittleEndian.Uint32(offSec[dc*4 : dc*4+4])
		dataStart := uint64(4) + offBytes
		if dataStart+uint64(totalBytes)+1 > uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		dictData := src[dataStart : dataStart+uint64(totalBytes)]
		spans := slices.Grow(scratch.dictSpans[:0], int(dc))[:int(dc)]
		prev := uint32(0)
		for i := range int(dc) {
			end := binary.LittleEndian.Uint32(offSec[(i+1)*4 : (i+2)*4])
			if end < prev || end > totalBytes || uint64(end-prev) > uint64(vpc2MaxStrBytes) {
				return ErrCascadeCorrupt
			}
			spans[i] = vpc2Span{off: prev, len: end - prev}
			prev = end
		}
		scratch.dictSpans = spans
		widthPos := int(dataStart + uint64(totalBytes))
		cw := int(src[widthPos])
		if cw != bits.Len(uint(dc-1)) {
			return ErrCascadeCorrupt
		}
		packed := src[widthPos+1:]
		if cw == 0 {
			if len(packed) != 0 {
				return ErrCascadeCorrupt
			}
			sp := spans[0]
			v := dictData[sp.off : sp.off+sp.len : sp.off+sp.len]
			for i := range n {
				dst[i] = v
			}
			return nil
		}
		pack := slices.Grow(scratch.packBuf[:0], n)[:n]
		if err := cascadeUnpackBitpacked(pack, packed, cw); err != nil {
			return err
		}
		scratch.packBuf = pack
		for i := range n {
			code := pack[i]
			if code >= uint64(dc) {
				return ErrCascadeCorrupt
			}
			sp := spans[code]
			dst[i] = dictData[sp.off : sp.off+sp.len : sp.off+sp.len]
		}
		return nil

	case CascadeCodecFixedRaw:
		if len(src) < 4 {
			return ErrCascadeCorrupt
		}
		elemLen := uint64(binary.LittleEndian.Uint32(src[0:4]))
		if elemLen > uint64(vpc2MaxStrBytes) || uint64(4)+uint64(n)*elemLen != uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		data := src[4:]
		el := int(elemLen)
		for i := range n {
			off := i * el
			dst[i] = data[off : off+el : off+el]
		}
		return nil

	case CascadeCodecFixedHex:
		if len(src) < 5 {
			return ErrCascadeCorrupt
		}
		elemLen := uint64(binary.LittleEndian.Uint32(src[0:4]))
		caseFlag := src[4]
		if caseFlag > 1 || elemLen == 0 || elemLen > uint64(vpc2MaxStrBytes) {
			return ErrCascadeCorrupt
		}
		packedElem := (elemLen + 1) >> 1
		if uint64(5)+uint64(n)*packedElem != uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		totalOut := uint64(n) * elemLen
		if totalOut > uint64(vpc2MaxRawBody) {
			return ErrCascadeLimit
		}
		hexTab := "0123456789abcdef"
		if caseFlag == 1 {
			hexTab = "0123456789ABCDEF"
		}
		out := slices.Grow(scratch.hexBuf[:0], int(totalOut))[:int(totalOut)]
		el := int(elemLen)
		pe := int(packedElem)
		in := src[5:]
		odd := (el & 1) == 1
		for i := range n {
			p := in[i*pe : (i+1)*pe]
			o := out[i*el : (i+1)*el]
			j := 0
			for k := 0; j+1 < el; k++ {
				b := p[k]
				o[j] = hexTab[b>>4]
				o[j+1] = hexTab[b&0x0f]
				j += 2
			}
			if odd {
				b := p[pe-1]
				if b&0x0f != 0 {
					return ErrCascadeCorrupt
				}
				o[el-1] = hexTab[b>>4]
			}
			dst[i] = o[:el:el]
		}
		scratch.hexBuf = out
		return nil

	case CascadeCodecRaw:
		offBytes := uint64(n+1) * 4
		if offBytes > uint64(len(src)) {
			return ErrCascadeCorrupt
		}
		offSec := src[0:int(offBytes)]
		if binary.LittleEndian.Uint32(offSec[0:4]) != 0 {
			return ErrCascadeCorrupt
		}
		rawBytes := src[int(offBytes):]
		rawLen := uint32(len(rawBytes))
		prev := uint32(0)
		for i := range n {
			end := binary.LittleEndian.Uint32(offSec[(i+1)*4 : (i+2)*4])
			if end < prev || end > rawLen || uint64(end-prev) > uint64(vpc2MaxStrBytes) {
				return ErrCascadeCorrupt
			}
			dst[i] = rawBytes[prev:end:end]
			prev = end
		}
		if prev != rawLen {
			return ErrCascadeCorrupt
		}
		return nil

	default:
		return ErrCascadeCorrupt
	}
}
