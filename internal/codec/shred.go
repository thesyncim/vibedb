// Package codec implements compact, fail-closed columnar codecs with O(1)
// random access and zero-allocation decoding.
package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math/bits"
	"slices"
	"strconv"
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
	shredCRCLen      = 4
	shredFallbackTID = uint32(0xffffffff)

	// SegKind identifies a template segment kind.
	segLit    uint8 = 0
	segVarInt uint8 = 1
	segVarHex uint8 = 2 // lowercase hex [0-9a-f]+ packed 4 bits/char
	segVarRaw uint8 = 3
)

var (
	shredCRCTable = crc32c.Table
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

func isDigit(b byte) bool    { return b >= '0' && b <= '9' }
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
		if !isDigit(c) {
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
	if cap(sc.rowTID) < n {
		sc.rowTID = make([]uint32, n)
	} else {
		sc.rowTID = sc.rowTID[:n]
	}
	if cap(sc.rowLocal) < n {
		sc.rowLocal = make([]uint32, n)
	} else {
		sc.rowLocal = sc.rowLocal[:n]
	}
	sc.fbRows = sc.fbRows[:0]
	sc.body = sc.body[:0]
}

func (sc *ShredEncodeScratch) insertSig(tid int, sig uint64) {
	if tid*2 >= len(sc.sigHead) {
		newCap := len(sc.sigHead) * 2
		if cap(sc.sigHead) < newCap {
			sc.sigHead = make([]int32, newCap)
		} else {
			sc.sigHead = sc.sigHead[:newCap]
		}
		for i := range sc.sigHead {
			sc.sigHead[i] = -1
		}
		mask := uint64(newCap - 1)
		for i := range tid {
			b := sc.sigHash[i] & mask
			sc.sigNext[i] = sc.sigHead[b]
			sc.sigHead[b] = int32(i)
		}
	}
	sc.sigHash = append(sc.sigHash, sig)
	sc.sigNext = append(sc.sigNext, -1)
	b := sig & (uint64(len(sc.sigHead)) - 1)
	sc.sigNext[tid] = sc.sigHead[b]
	sc.sigHead[b] = int32(tid)
}

func (sc *ShredEncodeScratch) allocTemplate(segCount int) *buildTemplate {
	idx := len(sc.templates)
	if idx < cap(sc.templates) {
		sc.templates = sc.templates[:idx+1]
	} else {
		sc.templates = append(sc.templates, buildTemplate{})
	}
	bt := &sc.templates[idx]
	bt.rows = 0
	if cap(bt.segs) < segCount {
		bt.segs = make([]shredSegDesc, segCount)
	} else {
		bt.segs = bt.segs[:segCount]
	}
	// Reset var column slices in place to retain backing capacities across calls.
	for i := range bt.vars {
		bt.vars[i].ints = bt.vars[i].ints[:0]
		bt.vars[i].hexBytes = bt.vars[i].hexBytes[:0]
		bt.vars[i].rawBytes = bt.vars[i].rawBytes[:0]
	}
	bt.vars = bt.vars[:0]
	return bt
}

func (sc *ShredEncodeScratch) pushVar(bt *buildTemplate, kind uint8) {
	idx := len(bt.vars)
	if idx < cap(bt.vars) {
		bt.vars = bt.vars[:idx+1]
	} else {
		bt.vars = append(bt.vars, buildVarCol{})
	}
	vc := &bt.vars[idx]
	vc.kind = kind
	vc.ints = vc.ints[:0]
	vc.hexBytes = vc.hexBytes[:0]
	vc.rawBytes = vc.rawBytes[:0]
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
	rawSize := uint64(shredHdrLen + shredCRCLen + (len(rows)+1)*4)
	for _, r := range rows {
		rawSize += uint64(len(r))
	}
	shred := encodeShredCandidate(rows, sc)
	if shred != nil && uint64(len(shred)) < rawSize {
		dst = append(dst[:0], shred...)
		return dst
	}
	return encodeRawFrameInto(dst, rows)
}

func encodeRawFrameInto(dst []byte, rows [][]byte) []byte {
	n := len(rows)
	dataLen := 0
	for _, r := range rows {
		dataLen += len(r)
	}
	bodyLen := (n+1)*4 + dataLen
	total := shredHdrLen + bodyLen + shredCRCLen
	out := growBytes(dst, total)
	body := out[shredHdrLen : shredHdrLen+bodyLen]
	off := 0
	for i, r := range rows {
		binary.LittleEndian.PutUint32(body[i*4:], uint32(off))
		copy(body[(n+1)*4+off:], r)
		off += len(r)
	}
	binary.LittleEndian.PutUint32(body[n*4:], uint32(off))
	writeShredHeaderAndCRCs(out, shredModeRaw, 0, uint32(n), 0, 0, uint32(bodyLen))
	return out
}

func encodeShredCandidate(rows [][]byte, sc *ShredEncodeScratch) []byte {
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
			if sc.sigHash[tid] == sig && matchTemplate(&sc.templates[tid], sc.litArena, row, toks) {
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

	// Serialize body into reusable buffer.
	body := sc.body[:0]
	body = append(body, localBits)
	// Template descriptors.
	tplCount := len(templates)
	segCountTotal := 0
	varCountTotal := 0
	for i := range templates {
		segCountTotal += len(templates[i].segs)
		varCountTotal += len(templates[i].vars)
	}
	body = appendU32LE(body, uint32(len(litArena)))
	body = append(body, litArena...)
	body = appendU32LE(body, uint32(segCountTotal))
	for ti := range templates {
		for _, sd := range templates[ti].segs {
			body = append(body, sd.kind, 0)
			body = appendU16LE(body, sd.varIdx)
			body = appendU32LE(body, sd.litOff)
			body = appendU32LE(body, sd.litLen)
		}
	}
	// Template metadata table (20 B each).
	sOff, vOff := uint32(0), uint32(0)
	for ti := range templates {
		bt := &templates[ti]
		body = appendU32LE(body, sOff)
		body = appendU16LE(body, uint16(len(bt.segs)))
		body = appendU16LE(body, uint16(len(bt.vars)))
		body = appendU32LE(body, bt.rows)
		body = appendU32LE(body, vOff)
		sOff += uint32(len(bt.segs))
		vOff += uint32(len(bt.vars))
	}
	// Reserve variable metadata table (28 B each), filled once payloads appended.
	varMetaPos := len(body)
	body = growBytes(body, varMetaPos+varCountTotal*28)
	body = body[:varMetaPos+varCountTotal*28]
	// Pack row template IDs and local indices.
	sc.tidPacked = slices.Grow(sc.tidPacked[:0], n)[:n]
	for i, tid := range rowTID {
		if tid == shredFallbackTID {
			sc.tidPacked[i] = uint64(fbCode)
		} else {
			sc.tidPacked[i] = uint64(tid)
		}
	}
	body = appendPackedU64(body, sc.tidPacked, tidBits)
	if localBits > 0 {
		sc.locPacked = slices.Grow(sc.locPacked[:0], n)[:n]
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
			vc := &bt.vars[vi]
			var vm shredVarMeta
			vm.kind = vc.kind
			switch vc.kind {
			case segVarInt:
				vm.count = uint32(len(vc.ints))
				if vm.count > 0 {
					mn, mx := vc.ints[0], vc.ints[0]
					for _, v := range vc.ints[1:] {
						if v < mn {
							mn = v
						}
						if v > mx {
							mx = v
						}
					}
					vm.minVal = mn
					vm.bitWidth = uint8(bits.Len64(mx - mn))
					vm.dataOff = uint32(len(body))
					sc.deltas = slices.Grow(sc.deltas[:0], len(vc.ints))[:len(vc.ints)]
					for i, v := range vc.ints {
						sc.deltas[i] = v - mn
					}
					body = appendPackedU64(body, sc.deltas, vm.bitWidth)
					vm.dataLen = uint32(len(body)) - vm.dataOff
				}
			case segVarHex:
				vm.count = uint32(len(vc.hexBytes))
				if vm.count > 0 {
					same := true
					l0 := len(vc.hexBytes[0])
					for _, hb := range vc.hexBytes[1:] {
						if len(hb) != l0 {
							same = false
							break
						}
					}
					if same && l0 > 0 && l0 <= 65535 {
						vm.fixedLen = uint16(l0)
					} else {
						vm.auxOff = uint32(len(body))
						var o uint32
						for _, hb := range vc.hexBytes {
							body = appendU32LE(body, o)
							o += uint32((len(hb) + 1) / 2)
						}
						body = appendU32LE(body, o)
						vm.auxLen = uint32(len(body)) - vm.auxOff
					}
					vm.dataOff = uint32(len(body))
					if vm.fixedLen > 0 {
						for _, hb := range vc.hexBytes {
							body = appendPackedHex(body, hb)
						}
					} else {
						// Pack variable-length hex strings into one contiguous nibble stream
						// indexed by exact character offsets stored in auxOff (O(1), zero pad).
						var nibblePos uint64
						pos := vm.auxOff
						start := len(body)
						for _, hb := range vc.hexBytes {
							binary.LittleEndian.PutUint32(body[pos:], uint32(nibblePos))
							pos += 4
							nibblePos += uint64(len(hb))
						}
						binary.LittleEndian.PutUint32(body[pos:], uint32(nibblePos))
						nb := int((nibblePos + 1) / 2)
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
				}
			default:
				vm.count = uint32(len(vc.rawBytes))
				vm.auxOff = uint32(len(body))
				var o uint32
				for _, rb := range vc.rawBytes {
					body = appendU32LE(body, o)
					o += uint32(len(rb))
				}
				body = appendU32LE(body, o)
				vm.auxLen = uint32(len(body)) - vm.auxOff
				vm.dataOff = uint32(len(body))
				for _, rb := range vc.rawBytes {
					body = append(body, rb...)
				}
				vm.dataLen = uint32(len(body)) - vm.dataOff
			}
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
	out := growBytes(sc.out, shredHdrLen+len(body)+shredCRCLen)
	copy(out[shredHdrLen:], body)
	writeShredHeaderAndCRCs(out, shredModeShred, tidBits, uint32(n), uint32(tplCount), uint32(len(fbRows)), uint32(len(body)))
	sc.out = out
	return out
}

func matchTemplate(bt *buildTemplate, litArena, row []byte, toks []rawTok) bool {
	if len(bt.segs) != len(toks) {
		return false
	}
	for i, sd := range bt.segs {
		if sd.kind != toks[i].kind {
			return false
		}
		if sd.kind == segLit {
			if !bytes.Equal(litArena[sd.litOff:sd.litOff+sd.litLen], row[toks[i].off:toks[i].end]) {
				return false
			}
		}
	}
	return true
}

// --- Open & O(1) Decode -----------------------------------------------------

// OpenShredFrame strictly validates a GSH1 frame (magic, version, header/body
// Castagnoli CRC32C, template/segment/offset bounds) and returns a read-only view.
func OpenShredFrame(data []byte) (*ShredFrame, error) {
	f := new(ShredFrame)
	if err := OpenShredFrameInto(f, data); err != nil {
		return nil, err
	}
	return f, nil
}

// OpenShredFrameInto strictly validates a GSH1 frame and populates dst in place,
// reusing dst's inline or previously grown slice backing arrays for 0 B/op,
// 0 allocs/op warm decode.
func OpenShredFrameInto(f *ShredFrame, data []byte) error {
	if f == nil || len(data) < shredHdrLen+shredCRCLen {
		return ErrShredCorrupt
	}
	if string(data[:4]) != ShredMagic || data[4] != ShredVersion || data[7] != 0 {
		return ErrShredCorrupt
	}
	wantHdrCRC := binary.LittleEndian.Uint32(data[24:28])
	if crc32.Checksum(data[:24], shredCRCTable) != wantHdrCRC {
		return ErrShredCorrupt
	}
	mode := data[5]
	tidBits := data[6]
	rowCount := binary.LittleEndian.Uint32(data[8:12])
	tplCount := binary.LittleEndian.Uint32(data[12:16])
	fbCount := binary.LittleEndian.Uint32(data[16:20])
	bodyLen := binary.LittleEndian.Uint32(data[20:24])
	if uint64(shredHdrLen)+uint64(bodyLen)+uint64(shredCRCLen) != uint64(len(data)) {
		return ErrShredCorrupt
	}
	body := data[shredHdrLen : shredHdrLen+int(bodyLen)]
	wantBodyCRC := binary.LittleEndian.Uint32(data[shredHdrLen+int(bodyLen):])
	if crc32.Checksum(body, shredCRCTable) != wantBodyCRC {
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
	binary.LittleEndian.PutUint32(out[24:28], crc32.Checksum(out[:24], shredCRCTable))
	binary.LittleEndian.PutUint32(out[shredHdrLen+int(bodyLen):], crc32.Checksum(out[shredHdrLen:shredHdrLen+int(bodyLen)], shredCRCTable))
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
