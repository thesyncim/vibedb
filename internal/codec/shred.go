// Package codec implements compact, fail-closed columnar codecs with O(1)
// random access and zero-allocation decoding.
package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"
)

const (
	// ShredMagic identifies a grammar-shredded columnar frame.
	ShredMagic = "GSH1"
	// ShredVersion is the canonical frame format version.
	ShredVersion = uint8(1)
	// ShredMaxTemplates caps Drain-style templates per epoch frame.
	ShredMaxTemplates = 4096
	// ShredMaxSegs caps segments (literals + variables) per template.
	ShredMaxSegs = 32

	shredModeRaw   uint8 = 0
	shredModeShred uint8 = 1

	shredHdrLen      = 28
	shredFallbackTID = uint32(0xffffffff)

	// SegKind identifies a template segment kind.
	segLit    uint8 = 0
	segVarInt uint8 = 1
	segVarHex uint8 = 2 // lowercase hex [0-9a-f]+ packed 4 bits/char
	segVarRaw uint8 = 3
)

var (
	// ErrShredCorrupt reports any magic, version, CRC32C, or bounds failure.
	ErrShredCorrupt = errors.New("codec: corrupt GSH1 shred frame")
	// ErrShredRange reports an out-of-range row index on DecodeAtInto.
	ErrShredRange = errors.New("codec: shred row index out of range")
)

type shredSegDesc struct {
	kind   uint8
	_      uint8
	varIdx uint16 // variable column index (for segVar*)
	litOff uint32 // byte offset in litArena (for segLit)
	litLen uint32 // byte length in litArena (for segLit)
}

type shredTemplateMeta struct {
	segOff   uint32
	segCount uint16
	varCount uint16
	rowCount uint32
	varOff   uint32 // start index in Frame.vars
}

type shredVarMeta struct {
	kind     uint8
	bitWidth uint8  // segVarInt FOR width (0..64)
	fixedLen uint16 // segVarHex constant length (0 = variable lengths stored)
	count    uint32
	minVal   uint64 // segVarInt FOR base
	dataOff  uint32 // offset into body slice
	dataLen  uint32 // byte length of primary packed data
	auxOff   uint32 // segVarHex lengths / segVarRaw offsets inside body
	auxLen   uint32
}

// ShredFrame is a validated, read-only view over a GSH1 grammar-shredded
// byte slice. Safe for concurrent reads by multiple goroutines.
type ShredFrame struct {
	raw        []byte
	body       []byte
	mode       uint8
	tidBits    uint8
	localBits  uint8
	rowCount   uint32
	tplCount   uint32
	fbCount    uint32
	tidOff     uint32
	localOff   uint32
	fbDataOff  uint32
	fbOffsOff  uint32
	litArena   []byte
	segs       []shredSegDesc
	templates  []shredTemplateMeta
	vars       []shredVarMeta
	rawOffsOff uint32
	rawDataOff uint32

	// Inline backing arrays avoid separate heap allocations for small frames
	// without inflating OpenShredFrame's zero-fill footprint.
	inlineSegs [16]shredSegDesc
	inlineTpls [2]shredTemplateMeta
	inlineVars [8]shredVarMeta
}

// RowCount returns the number of rows in the frame.
func (f *ShredFrame) RowCount() int { return int(f.rowCount) }

// TemplateCount returns the number of grammar templates stored (0 in raw mode).
func (f *ShredFrame) TemplateCount() int { return int(f.tplCount) }

// IsShredded reports whether the MDL gate selected grammar shredding.
func (f *ShredFrame) IsShredded() bool { return f.mode == shredModeShred }

// FallbackCount returns the number of rows stored in the catch-all fallback.
func (f *ShredFrame) FallbackCount() int { return int(f.fbCount) }

// --- Tokenizer & Drain-style Signature --------------------------------------

type rawTok struct {
	kind uint8
	off  int
	end  int
	uval uint64
}

func isDelim(b byte) bool {
	switch b {
	case '/', '=', ':', ',', ';', ' ', '\t', '[', ']', '{', '}', '(', ')', '"', '\'', '&', '?', '#':
		return true
	}
	return false
}

func isLowerHex(b byte) bool { return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') }

func tokenizeRow(row []byte, dst []rawTok) ([]rawTok, bool) {
	out := dst[:0]
	n := len(row)
	for i := 0; i < n; {
		if len(out) >= ShredMaxSegs {
			return out, false
		}
		if isDelim(row[i]) {
			j := i + 1
			for j < n && isDelim(row[j]) {
				j++
			}
			out = append(out, rawTok{kind: segLit, off: i, end: j})
			i = j
			continue
		}
		j := i + 1
		for j < n && !isDelim(row[j]) {
			j++
		}
		tok := row[i:j]
		if isCanonicalUint64(tok) {
			v, _ := parseUint64Fast(tok)
			out = append(out, rawTok{kind: segVarInt, off: i, end: j, uval: v})
		} else if len(tok) >= 4 && isAllLowerHexWithLetter(tok) {
			out = append(out, rawTok{kind: segVarHex, off: i, end: j})
		} else {
			out = append(out, rawTok{kind: segLit, off: i, end: j})
		}
		i = j
	}
	// Coalesce adjacent literal tokens (e.g. "/", "api", "/", "v2", "/" -> "/api/v2/").
	// Cuts template segment count 3x-5x for faster DecodeAtInto and sharper
	// Always/Never literal-segment predicate pruning (e.g. LIKE '%/orders/%').
	if len(out) > 1 {
		w := 0
		for _, tk := range out {
			if w > 0 && tk.kind == segLit && out[w-1].kind == segLit {
				out[w-1].end = tk.end
				continue
			}
			out[w] = tk
			w++
		}
		out = out[:w]
	}
	return out, true
}

func isCanonicalUint64(b []byte) bool {
	if len(b) == 0 || len(b) > 20 {
		return false
	}
	if len(b) > 1 && b[0] == '0' {
		return false
	}
	for _, c := range b {
		if c < '0' || c > '9' {
			return false
		}
	}
	_, ok := parseUint64Fast(b)
	return ok
}

func parseUint64Fast(b []byte) (uint64, bool) {
	var v uint64
	for _, c := range b {
		d := uint64(c - '0')
		if v > (^uint64(0)-d)/10 {
			return 0, false
		}
		v = v*10 + d
	}
	return v, true
}

func isAllLowerHexWithLetter(b []byte) bool {
	hasLetter := false
	for _, c := range b {
		if !isLowerHex(c) {
			return false
		}
		if c >= 'a' && c <= 'f' {
			hasLetter = true
		}
	}
	return hasLetter
}

func templateSig(row []byte, toks []rawTok) uint64 {
	h := uint64(len(toks))*0x9e3779b97f4a7c15 ^ 0xcbf29ce484222325
	for _, tk := range toks {
		h ^= uint64(tk.kind)
		h *= 0x100000001b3
		if tk.kind == segLit {
			for _, b := range row[tk.off:tk.end] {
				h ^= uint64(b)
				h *= 0x100000001b3
			}
		}
	}
	return h
}

// --- Encoder with Strict MDL Gate -------------------------------------------

type buildVarCol struct {
	kind     uint8
	ints     []uint64
	hexBytes [][]byte
	rawBytes [][]byte
}

type buildTemplate struct {
	segs []shredSegDesc
	vars []buildVarCol
	rows uint32
}

// ShredEncodeScratch holds caller-owned reusable state for zero-allocation warm
// GSH1 grammar-shredded encoding. Not safe for concurrent use on the same
// instance.
type ShredEncodeScratch struct {
	litArena  []byte
	templates []buildTemplate
	sigHead   []int32
	sigNext   []int32
	sigHash   []uint64
	rowTID    []uint32
	rowLocal  []uint32
	fbRows    [][]byte
	body      []byte
	out       []byte
	tidPacked []uint64
	locPacked []uint64
	deltas    []uint64
}

func (sc *ShredEncodeScratch) reset(n int) {
	sc.litArena = sc.litArena[:0]
	sc.templates = sc.templates[:0]
	if len(sc.sigHead) == 0 {
		sc.sigHead = make([]int32, 256)
	}
	for i := range sc.sigHead {
		sc.sigHead[i] = -1
	}
	sc.sigNext = sc.sigNext[:0]
	sc.sigHash = sc.sigHash[:0]
	sc.rowTID = resizeScratch(sc.rowTID, n)
	sc.rowLocal = resizeScratch(sc.rowLocal, n)
	sc.fbRows = sc.fbRows[:0]
	sc.body = sc.body[:0]
}

func (sc *ShredEncodeScratch) insertSig(tid int, sig uint64) {
	if tid*2 >= len(sc.sigHead) {
		sc.sigHead = resizeScratch(sc.sigHead, len(sc.sigHead)*2)
		for i := range sc.sigHead {
			sc.sigHead[i] = -1
		}
		mask := uint64(len(sc.sigHead) - 1)
		for i := range tid {
			b := sc.sigHash[i] & mask
			sc.sigNext[i], sc.sigHead[b] = sc.sigHead[b], int32(i)
		}
	}
	sc.sigHash = append(sc.sigHash, sig)
	sc.sigNext = append(sc.sigNext, -1)
	b := sig & (uint64(len(sc.sigHead)) - 1)
	sc.sigNext[tid], sc.sigHead[b] = sc.sigHead[b], int32(tid)
}

func (sc *ShredEncodeScratch) allocTemplate(segCount int) *buildTemplate {
	if idx := len(sc.templates); idx < cap(sc.templates) {
		sc.templates = sc.templates[:idx+1]
	} else {
		sc.templates = append(sc.templates, buildTemplate{})
	}
	bt := &sc.templates[len(sc.templates)-1]
	bt.rows = 0
	bt.segs = resizeScratch(bt.segs, segCount)
	for i := range bt.vars {
		bt.vars[i].ints, bt.vars[i].hexBytes, bt.vars[i].rawBytes = bt.vars[i].ints[:0], bt.vars[i].hexBytes[:0], bt.vars[i].rawBytes[:0]
	}
	bt.vars = bt.vars[:0]
	return bt
}

func (sc *ShredEncodeScratch) pushVar(bt *buildTemplate, kind uint8) {
	if idx := len(bt.vars); idx < cap(bt.vars) {
		bt.vars = bt.vars[:idx+1]
	} else {
		bt.vars = append(bt.vars, buildVarCol{})
	}
	vc := &bt.vars[len(bt.vars)-1]
	vc.kind, vc.ints, vc.hexBytes, vc.rawBytes = kind, vc.ints[:0], vc.hexBytes[:0], vc.rawBytes[:0]
}

// MarshalShredInto encodes rows into a GSH1 frame appended to dst[:0], choosing
// grammar shredding only when it strictly beats the raw baseline frame size
// (MDL gate). Returns the framed slice with Castagnoli CRC32C protection.
func MarshalShredInto(dst []byte, rows [][]byte) []byte {
	return MarshalShredWithScratchInto(dst, rows, nil)
}

// MarshalShredWithScratchInto encodes rows into a GSH1 frame appended to dst[:0]
// reusing caller-owned scratch for 0 B/op, 0 allocs/op warm encoding.
func MarshalShredWithScratchInto(dst []byte, rows [][]byte, sc *ShredEncodeScratch) []byte {
	if sc == nil {
		sc = &ShredEncodeScratch{}
	}
	rawSize := uint64(shredHdrLen + frameCRCLen + (len(rows)+1)*4)
	for _, r := range rows {
		rawSize += uint64(len(r))
	}
	shred := sc.encodeCandidate(rows)
	if shred != nil && uint64(len(shred)) < rawSize {
		dst = append(dst[:0], shred...)
		return dst
	}
	return encodeRawFrameInto(dst, rows)
}

func encodeRawFrameInto(dst []byte, rows [][]byte) []byte {
	n := len(rows)
	raw := encodeRawBytesInto(nil, rows)
	bodyLen := len(raw)
	out := growBytes(dst, shredHdrLen+bodyLen+frameCRCLen)
	copy(out[shredHdrLen:], raw)
	writeShredHeaderAndCRCs(out, shredModeRaw, 0, uint32(n), 0, 0, uint32(bodyLen))
	return out
}

func (sc *ShredEncodeScratch) encodeCandidate(rows [][]byte) []byte {
	n := len(rows)
	if n == 0 {
		return nil
	}
	sc.reset(n)
	var toksBuf [ShredMaxSegs]rawTok
	mask := uint64(len(sc.sigHead)) - 1

	for rIdx, row := range rows {
		toks, ok := tokenizeRow(row, toksBuf[:0])
		if !ok {
			sc.rowTID[rIdx] = shredFallbackTID
			sc.rowLocal[rIdx] = uint32(len(sc.fbRows))
			sc.fbRows = append(sc.fbRows, row)
			continue
		}
		sig := templateSig(row, toks)
		matched := -1
		for tid := sc.sigHead[sig&mask]; tid >= 0; tid = sc.sigNext[tid] {
			if sc.sigHash[tid] == sig && sc.templates[tid].match(sc.litArena, row, toks) {
				matched = int(tid)
				break
			}
		}
		if matched < 0 {
			if len(sc.templates) >= ShredMaxTemplates {
				sc.rowTID[rIdx] = shredFallbackTID
				sc.rowLocal[rIdx] = uint32(len(sc.fbRows))
				sc.fbRows = append(sc.fbRows, row)
				continue
			}
			matched = len(sc.templates)
			bt := sc.allocTemplate(len(toks))
			vc := 0
			for i, tk := range toks {
				if tk.kind == segLit {
					off := uint32(len(sc.litArena))
					sc.litArena = append(sc.litArena, row[tk.off:tk.end]...)
					bt.segs[i] = shredSegDesc{kind: segLit, litOff: off, litLen: uint32(tk.end - tk.off)}
				} else {
					bt.segs[i] = shredSegDesc{kind: tk.kind, varIdx: uint16(vc)}
					sc.pushVar(bt, tk.kind)
					vc++
				}
			}
			sc.insertSig(matched, sig)
			mask = uint64(len(sc.sigHead)) - 1
		}
		bt := &sc.templates[matched]
		local := bt.rows
		bt.rows++
		sc.rowTID[rIdx] = uint32(matched)
		sc.rowLocal[rIdx] = local
		for i, tk := range toks {
			if tk.kind == segLit {
				continue
			}
			vc := &bt.vars[bt.segs[i].varIdx]
			switch tk.kind {
			case segVarInt:
				vc.ints = append(vc.ints, tk.uval)
			case segVarHex:
				vc.hexBytes = append(vc.hexBytes, row[tk.off:tk.end])
			default:
				vc.rawBytes = append(vc.rawBytes, row[tk.off:tk.end])
			}
		}
	}

	templates := sc.templates
	rowTID := sc.rowTID
	rowLocal := sc.rowLocal
	fbRows := sc.fbRows
	litArena := sc.litArena

	// Compute bit widths.
	totalTIDSpace := len(templates)
	if len(fbRows) > 0 {
		totalTIDSpace++
	}
	tidBits := uint8(0)
	if totalTIDSpace > 1 {
		tidBits = uint8(bits.Len(uint(totalTIDSpace - 1)))
	}
	maxLocal := uint32(len(fbRows))
	for i := range templates {
		if templates[i].rows > maxLocal {
			maxLocal = templates[i].rows
		}
	}
	localBits := uint8(0)
	if len(templates) > 1 || len(fbRows) > 0 {
		if maxLocal > 1 {
			localBits = uint8(bits.Len32(maxLocal - 1))
		}
	}
	fbCode := uint32(len(templates))

	tplCount, segCountTotal, varCountTotal := len(templates), 0, 0
	for i := range templates {
		segCountTotal, varCountTotal = segCountTotal+len(templates[i].segs), varCountTotal+len(templates[i].vars)
	}
	body := appendU32LE(append(sc.body[:0], localBits), uint32(len(litArena)))
	body = append(body, litArena...)
	body = appendU32LE(body, uint32(segCountTotal))
	for ti := range templates {
		for _, sd := range templates[ti].segs {
			body = appendU32LE(appendU32LE(appendU16LE(append(body, sd.kind, 0), sd.varIdx), sd.litOff), sd.litLen)
		}
	}
	var sOff, vOff uint32
	for ti := range templates {
		bt := &templates[ti]
		body = appendU32LE(appendU32LE(appendU16LE(appendU16LE(appendU32LE(body, sOff), uint16(len(bt.segs))), uint16(len(bt.vars))), bt.rows), vOff)
		sOff, vOff = sOff+uint32(len(bt.segs)), vOff+uint32(len(bt.vars))
	}
	// Serialize directory & variable metadata compactly.
	varMetaPos := len(body)
	body = growBytes(body, varMetaPos+varCountTotal*28)
	sc.tidPacked = resizeScratch(sc.tidPacked, n)
	for i, tid := range rowTID {
		if tid == shredFallbackTID {
			sc.tidPacked[i] = uint64(fbCode)
		} else {
			sc.tidPacked[i] = uint64(tid)
		}
	}
	body = appendPackedU64(body, sc.tidPacked, tidBits)
	if localBits > 0 {
		sc.locPacked = resizeScratch(sc.locPacked, n)
		for i, loc := range rowLocal {
			sc.locPacked[i] = uint64(loc)
		}
		body = appendPackedU64(body, sc.locPacked, localBits)
	}
	// Fallback raw rows.
	if len(fbRows) > 0 {
		fbOff := uint32(0)
		for _, fr := range fbRows {
			body = appendU32LE(body, fbOff)
			fbOff += uint32(len(fr))
		}
		body = appendU32LE(body, fbOff)
		for _, fr := range fbRows {
			body = append(body, fr...)
		}
	}
	// Variable payloads.
	vIdx := 0
	for ti := range templates {
		bt := &templates[ti]
		for vi := range bt.vars {
			var vm shredVarMeta
			body, vm = sc.encodeVarPayload(body, &bt.vars[vi])
			p := varMetaPos + vIdx*28
			body[p], body[p+1] = vm.kind, vm.bitWidth
			binary.LittleEndian.PutUint16(body[p+2:], vm.fixedLen)
			binary.LittleEndian.PutUint32(body[p+4:], vm.count)
			binary.LittleEndian.PutUint64(body[p+8:], vm.minVal)
			binary.LittleEndian.PutUint32(body[p+16:], vm.dataOff)
			binary.LittleEndian.PutUint32(body[p+20:], vm.dataLen)
			binary.LittleEndian.PutUint32(body[p+24:], vm.auxOff)
			vIdx++
		}
	}

	sc.body = body
	out := growBytes(sc.out, shredHdrLen+len(body)+frameCRCLen)
	copy(out[shredHdrLen:], body)
	writeShredHeaderAndCRCs(out, shredModeShred, tidBits, uint32(n), uint32(tplCount), uint32(len(fbRows)), uint32(len(body)))
	sc.out = out
	return out
}

func (sc *ShredEncodeScratch) encodeVarPayload(body []byte, vc *buildVarCol) ([]byte, shredVarMeta) {
	vm := shredVarMeta{kind: vc.kind}
	switch vc.kind {
	case segVarInt:
		vm.count = uint32(len(vc.ints))
		if vm.count == 0 {
			return body, vm
		}
		mn, mx := vc.ints[0], vc.ints[0]
		for _, v := range vc.ints[1:] {
			mn, mx = min(mn, v), max(mx, v)
		}
		vm.minVal, vm.bitWidth, vm.dataOff = mn, uint8(bits.Len64(mx-mn)), uint32(len(body))
		sc.deltas = resizeScratch(sc.deltas, len(vc.ints))
		for i, v := range vc.ints {
			sc.deltas[i] = v - mn
		}
		body = appendPackedU64(body, sc.deltas, vm.bitWidth)
		vm.dataLen = uint32(len(body)) - vm.dataOff
	case segVarHex:
		vm.count = uint32(len(vc.hexBytes))
		if vm.count == 0 {
			return body, vm
		}
		same, l0 := true, len(vc.hexBytes[0])
		for _, hb := range vc.hexBytes[1:] {
			if len(hb) != l0 {
				same = false
				break
			}
		}
		if same && l0 > 0 && l0 <= 65535 {
			vm.fixedLen, vm.dataOff = uint16(l0), uint32(len(body))
			for _, hb := range vc.hexBytes {
				body = appendPackedHex(body, hb)
			}
		} else {
			vm.auxOff = uint32(len(body))
			var nibblePos uint64
			for _, hb := range vc.hexBytes {
				body = appendU32LE(body, uint32(nibblePos))
				nibblePos += uint64(len(hb))
			}
			body = appendU32LE(body, uint32(nibblePos))
			vm.auxLen, vm.dataOff = uint32(len(body))-vm.auxOff, uint32(len(body))
			start, nb := len(body), int((nibblePos+1)/2)
			body = growBytes(body, start+nb)
			clear(body[start : start+nb])
			var wp uint64
			for _, hb := range vc.hexBytes {
				for _, ch := range hb {
					nib := hexNibble(ch)
					if wp&1 == 0 {
						body[start+int(wp>>1)] |= nib << 4
					} else {
						body[start+int(wp>>1)] |= nib
					}
					wp++
				}
			}
		}
		vm.dataLen = uint32(len(body)) - vm.dataOff
	default:
		vm.count, vm.auxOff = uint32(len(vc.rawBytes)), uint32(len(body))
		var o uint32
		for _, rb := range vc.rawBytes {
			body = appendU32LE(body, o)
			o += uint32(len(rb))
		}
		body = appendU32LE(body, o)
		vm.auxLen, vm.dataOff = uint32(len(body))-vm.auxOff, uint32(len(body))
		for _, rb := range vc.rawBytes {
			body = append(body, rb...)
		}
		vm.dataLen = uint32(len(body)) - vm.dataOff
	}
	return body, vm
}

func (bt *buildTemplate) match(litArena, row []byte, toks []rawTok) bool {
	if len(bt.segs) != len(toks) {
		return false
	}
	for i, sd := range bt.segs {
		if sd.kind != toks[i].kind {
			return false
		}
		if sd.kind == segLit && !bytes.Equal(litArena[sd.litOff:sd.litOff+sd.litLen], row[toks[i].off:toks[i].end]) {
			return false
		}
	}
	return true
}
