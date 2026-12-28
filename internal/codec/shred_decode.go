package codec

import (
	"encoding/binary"
	"strconv"
)

// --- Open & O(1) Decode -----------------------------------------------------

// OpenShredFrame strictly validates a GSH1 frame (magic, version, header/body
// Castagnoli CRC32C, template/segment/offset bounds) and returns a read-only view.
func OpenShredFrame(data []byte) (*ShredFrame, error) {
	f := new(ShredFrame)
	if err := f.Open(data); err != nil {
		return nil, err
	}
	return f, nil
}

// Open strictly validates a GSH1 frame and populates f in place,
// reusing f's inline or previously grown slice backing arrays for 0 B/op,
// 0 allocs/op warm decode.
func (f *ShredFrame) Open(data []byte) error {
	if f == nil || !validFrameHeader(data, ShredMagic, ShredVersion, shredHdrLen) || data[7] != 0 {
		return ErrShredCorrupt
	}
	mode := data[5]
	tidBits := data[6]
	rowCount := binary.LittleEndian.Uint32(data[8:12])
	tplCount := binary.LittleEndian.Uint32(data[12:16])
	fbCount := binary.LittleEndian.Uint32(data[16:20])
	bodyLen := binary.LittleEndian.Uint32(data[20:24])
	body, ok := checkedFrameBody(data, shredHdrLen, bodyLen)
	if !ok {
		return ErrShredCorrupt
	}
	f.raw = data
	f.body = body
	f.mode = mode
	f.tidBits = tidBits
	f.localBits = 0
	f.rowCount = rowCount
	f.tplCount = tplCount
	f.fbCount = fbCount
	f.tidOff = 0
	f.localOff = 0
	f.fbDataOff = 0
	f.fbOffsOff = 0
	f.litArena = nil
	f.segs = f.segs[:0]
	f.templates = f.templates[:0]
	f.vars = f.vars[:0]
	f.rawOffsOff = 0
	f.rawDataOff = 0
	if mode == shredModeRaw {
		offsBytes := (uint64(rowCount) + 1) * 4
		if offsBytes > uint64(len(body)) {
			return ErrShredCorrupt
		}
		f.rawOffsOff = 0
		f.rawDataOff = uint32(offsBytes)
		if prev := binary.LittleEndian.Uint32(body[0:4]); prev != 0 {
			return ErrShredCorrupt
		}
		last := binary.LittleEndian.Uint32(body[int(rowCount)*4:])
		if uint64(f.rawDataOff)+uint64(last) != uint64(len(body)) {
			return ErrShredCorrupt
		}
		return nil
	}
	if mode != shredModeShred || tplCount > ShredMaxTemplates || tidBits > 13 || len(body) < 1 {
		return ErrShredCorrupt
	}
	p := 0
	f.localBits = body[p]
	p++
	if f.localBits > 32 || p+4 > len(body) {
		return ErrShredCorrupt
	}
	litLen := binary.LittleEndian.Uint32(body[p:])
	p += 4
	if uint64(p)+uint64(litLen) > uint64(len(body)) {
		return ErrShredCorrupt
	}
	f.litArena = body[p : p+int(litLen)]
	p += int(litLen)
	if p+4 > len(body) {
		return ErrShredCorrupt
	}
	segTotal := binary.LittleEndian.Uint32(body[p:])
	p += 4
	if uint64(p)+uint64(segTotal)*12 > uint64(len(body)) {
		return ErrShredCorrupt
	}
	nSeg := int(segTotal)
	if nSeg <= len(f.inlineSegs) {
		f.segs = f.inlineSegs[:nSeg]
	} else if cap(f.segs) >= nSeg {
		f.segs = f.segs[:nSeg]
	} else {
		f.segs = make([]shredSegDesc, nSeg)
	}
	for i := range segTotal {
		k := body[p]
		vi := binary.LittleEndian.Uint16(body[p+2:])
		lo := binary.LittleEndian.Uint32(body[p+4:])
		ll := binary.LittleEndian.Uint32(body[p+8:])
		if k > segVarRaw || (k == segLit && uint64(lo)+uint64(ll) > uint64(litLen)) {
			return ErrShredCorrupt
		}
		f.segs[i] = shredSegDesc{kind: k, varIdx: vi, litOff: lo, litLen: ll}
		p += 12
	}
	if uint64(p)+uint64(tplCount)*16 > uint64(len(body)) {
		return ErrShredCorrupt
	}
	nTpl := int(tplCount)
	if nTpl <= len(f.inlineTpls) {
		f.templates = f.inlineTpls[:nTpl]
	} else if cap(f.templates) >= nTpl {
		f.templates = f.templates[:nTpl]
	} else {
		f.templates = make([]shredTemplateMeta, nTpl)
	}
	var varTotal uint32
	for i := range tplCount {
		tm := shredTemplateMeta{
			segOff:   binary.LittleEndian.Uint32(body[p:]),
			segCount: binary.LittleEndian.Uint16(body[p+4:]),
			varCount: binary.LittleEndian.Uint16(body[p+6:]),
			rowCount: binary.LittleEndian.Uint32(body[p+8:]),
			varOff:   binary.LittleEndian.Uint32(body[p+12:]),
		}
		if uint64(tm.segOff)+uint64(tm.segCount) > uint64(segTotal) || tm.segCount > ShredMaxSegs {
			return ErrShredCorrupt
		}
		if tm.varOff != varTotal {
			return ErrShredCorrupt
		}
		varTotal += uint32(tm.varCount)
		f.templates[i] = tm
		p += 16
	}
	if uint64(p)+uint64(varTotal)*28 > uint64(len(body)) {
		return ErrShredCorrupt
	}
	nVar := int(varTotal)
	if nVar <= len(f.inlineVars) {
		f.vars = f.inlineVars[:nVar]
	} else if cap(f.vars) >= nVar {
		f.vars = f.vars[:nVar]
	} else {
		f.vars = make([]shredVarMeta, nVar)
	}
	for i := range varTotal {
		vm := shredVarMeta{
			kind:     body[p],
			bitWidth: body[p+1],
			fixedLen: binary.LittleEndian.Uint16(body[p+2:]),
			count:    binary.LittleEndian.Uint32(body[p+4:]),
			minVal:   binary.LittleEndian.Uint64(body[p+8:]),
			dataOff:  binary.LittleEndian.Uint32(body[p+16:]),
			dataLen:  binary.LittleEndian.Uint32(body[p+20:]),
			auxOff:   binary.LittleEndian.Uint32(body[p+24:]),
		}
		if vm.bitWidth > 64 || uint64(vm.dataOff)+uint64(vm.dataLen) > uint64(len(body)) {
			return ErrShredCorrupt
		}
		f.vars[i] = vm
		p += 28
	}
	tidBytes := packedByteLen(uint64(rowCount), tidBits)
	if uint64(p)+tidBytes > uint64(len(body)) {
		return ErrShredCorrupt
	}
	f.tidOff = uint32(p)
	p += int(tidBytes)
	if f.localBits > 0 {
		locBytes := packedByteLen(uint64(rowCount), f.localBits)
		if uint64(p)+locBytes > uint64(len(body)) {
			return ErrShredCorrupt
		}
		f.localOff = uint32(p)
		p += int(locBytes)
	}
	if fbCount > 0 {
		offsBytes := (uint64(fbCount) + 1) * 4
		if uint64(p)+offsBytes > uint64(len(body)) {
			return ErrShredCorrupt
		}
		f.fbOffsOff = uint32(p)
		fbLen := binary.LittleEndian.Uint32(body[p+int(fbCount)*4:])
		p += int(offsBytes)
		if uint64(p)+uint64(fbLen) > uint64(len(body)) {
			return ErrShredCorrupt
		}
		f.fbDataOff = uint32(p)
	}
	return nil
}

// DecodeAtInto decodes row in O(1) random access into dst[:0], achieving
// 0 B/op, 0 allocs/op warm.
func (f *ShredFrame) DecodeAtInto(dst []byte, row int) ([]byte, error) {
	if row < 0 || uint32(row) >= f.rowCount {
		return dst[:0], ErrShredRange
	}
	out := dst[:0]
	if f.mode == shredModeRaw {
		lo := binary.LittleEndian.Uint32(f.body[int(f.rawOffsOff)+row*4:])
		hi := binary.LittleEndian.Uint32(f.body[int(f.rawOffsOff)+(row+1)*4:])
		if hi < lo || uint64(f.rawDataOff)+uint64(hi) > uint64(len(f.body)) {
			return out, ErrShredCorrupt
		}
		return append(out, f.body[int(f.rawDataOff)+int(lo):int(f.rawDataOff)+int(hi)]...), nil
	}
	tid := uint32(readPackedU64(f.body[f.tidOff:], uint64(row), f.tidBits))
	local := uint32(row)
	if f.localBits > 0 {
		local = uint32(readPackedU64(f.body[f.localOff:], uint64(row), f.localBits))
	}
	if tid == f.tplCount {
		if local >= f.fbCount {
			return out, ErrShredCorrupt
		}
		lo := binary.LittleEndian.Uint32(f.body[int(f.fbOffsOff)+int(local)*4:])
		hi := binary.LittleEndian.Uint32(f.body[int(f.fbOffsOff)+int(local+1)*4:])
		if hi < lo || uint64(f.fbDataOff)+uint64(hi) > uint64(len(f.body)) {
			return out, ErrShredCorrupt
		}
		return append(out, f.body[int(f.fbDataOff)+int(lo):int(f.fbDataOff)+int(hi)]...), nil
	}
	if tid >= f.tplCount {
		return out, ErrShredCorrupt
	}
	tm := &f.templates[tid]
	if local >= tm.rowCount {
		return out, ErrShredCorrupt
	}
	segs := f.segs[tm.segOff : tm.segOff+uint32(tm.segCount)]
	vars := f.vars[tm.varOff : tm.varOff+uint32(tm.varCount)]
	for _, sd := range segs {
		switch sd.kind {
		case segLit:
			out = append(out, f.litArena[sd.litOff:sd.litOff+sd.litLen]...)
		case segVarInt:
			vm := &vars[sd.varIdx]
			d := readPackedU64(f.body[vm.dataOff:], uint64(local), vm.bitWidth)
			out = strconv.AppendUint(out, vm.minVal+d, 10)
		case segVarHex:
			vm := &vars[sd.varIdx]
			if vm.fixedLen > 0 {
				cl := int(vm.fixedLen)
				bl := (cl + 1) / 2
				bOff := int(vm.dataOff) + int(local)*bl
				out = appendDecodedHex(out, f.body[bOff:bOff+bl], 0, cl)
			} else {
				cLo := binary.LittleEndian.Uint32(f.body[int(vm.auxOff)+int(local)*4:])
				cHi := binary.LittleEndian.Uint32(f.body[int(vm.auxOff)+int(local+1)*4:])
				out = appendDecodedHex(out, f.body[int(vm.dataOff):int(vm.dataOff)+int(vm.dataLen)], int(cLo), int(cHi-cLo))
			}
		case segVarRaw:
			vm := &vars[sd.varIdx]
			lo := binary.LittleEndian.Uint32(f.body[int(vm.auxOff)+int(local)*4:])
			hi := binary.LittleEndian.Uint32(f.body[int(vm.auxOff)+int(local+1)*4:])
			out = append(out, f.body[int(vm.dataOff)+int(lo):int(vm.dataOff)+int(hi)]...)
		}
	}
	return out, nil
}

// --- Bit-packing & Hex helpers ----------------------------------------------

func writeShredHeaderAndCRCs(out []byte, mode, tidBits uint8, rows, tpls, fbs, bodyLen uint32) {
	copy(out[0:4], ShredMagic)
	out[4], out[5], out[6], out[7] = ShredVersion, mode, tidBits, 0
	binary.LittleEndian.PutUint32(out[8:12], rows)
	binary.LittleEndian.PutUint32(out[12:16], tpls)
	binary.LittleEndian.PutUint32(out[16:20], fbs)
	binary.LittleEndian.PutUint32(out[20:24], bodyLen)
	putFrameCRCs(out, shredHdrLen)
}

func packedByteLen(n uint64, width uint8) uint64 {
	if width == 0 || n == 0 {
		return 0
	}
	return (n*uint64(width) + 7) / 8
}

func appendPackedU64(dst []byte, vals []uint64, width uint8) []byte {
	nb := int(packedByteLen(uint64(len(vals)), width))
	if nb == 0 {
		return dst
	}
	start := len(dst)
	dst = growBytes(dst, start+nb)
	clear(dst[start : start+nb])
	for i, v := range vals {
		bitPos := uint64(i) * uint64(width)
		rem := uint(width)
		for rem > 0 {
			byteIdx := int(bitPos >> 3)
			bitOff := uint(bitPos & 7)
			take := min(rem, 8-bitOff)
			dst[start+byteIdx] |= byte((v & ((1 << take) - 1)) << bitOff)
			v >>= take
			bitPos += uint64(take)
			rem -= take
		}
	}
	return dst
}

func readPackedU64(src []byte, idx uint64, width uint8) uint64 {
	if width == 0 {
		return 0
	}
	bitPos := idx * uint64(width)
	rem := uint(width)
	var out uint64
	var shift uint
	for rem > 0 {
		byteIdx := int(bitPos >> 3)
		bitOff := uint(bitPos & 7)
		take := min(rem, 8-bitOff)
		mask := uint8((1 << take) - 1)
		out |= uint64((src[byteIdx]>>bitOff)&mask) << shift
		bitPos += uint64(take)
		shift += take
		rem -= take
	}
	return out
}

const hexDigits = "0123456789abcdef"

func hexNibble(b byte) byte {
	if b >= '0' && b <= '9' {
		return b - '0'
	}
	return b - 'a' + 10
}

func appendPackedHex(dst, s []byte) []byte {
	for i := 0; i < len(s); i += 2 {
		hi := hexNibble(s[i]) << 4
		if i+1 < len(s) {
			hi |= hexNibble(s[i+1])
		}
		dst = append(dst, hi)
	}
	return dst
}

func appendDecodedHex(dst, src []byte, startNibble, charLen int) []byte {
	for i := range charLen {
		pos := startNibble + i
		b := src[pos>>1]
		if pos&1 == 0 {
			dst = append(dst, hexDigits[b>>4])
		} else {
			dst = append(dst, hexDigits[b&0x0f])
		}
	}
	return dst
}

func appendU16LE(dst []byte, v uint16) []byte { return binary.LittleEndian.AppendUint16(dst, v) }
func appendU32LE(dst []byte, v uint32) []byte { return binary.LittleEndian.AppendUint32(dst, v) }
func growBytes(dst []byte, n int) []byte {
	if cap(dst) < n {
		out := make([]byte, n)
		copy(out, dst)
		return out
	}
	return dst[:n]
}
