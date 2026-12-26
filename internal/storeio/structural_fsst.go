package storeio

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"slices"
	"sync/atomic"
)

const (
	fsstEscapeCode     = 255
	fsstMaxSymbols     = 255
	fsstMaxSymLen      = 8
	fsstSampleCap      = 16 << 10 // 16 KiB training sample (matches FSST paper)
	fsstGenerations    = 5
	fsstDirectBits     = 11
	fsstDirectSize     = 1 << fsstDirectBits // 2048 slots (1024 2-way sets = 32 KiB L1-resident)
	fsstDirectMask     = fsstDirectSize - 1
	fsstSubsampleFloor = 2048
	fsstHashBits       = 10
	fsstHashSize       = 1 << fsstHashBits
	fsstHashMask       = fsstHashSize - 1
)

// fsstSymbol stores one 1..8 byte symbol in little-endian padded form.
type fsstSymbol struct {
	val uint64
	len uint8
}

type fsstDecoder struct {
	syms    [256]uint64
	lens    [256]uint8
	symCnt  int
	offsets rawOffsetIndex
	data    []byte
}

type fsstByteCount struct {
	b byte
	c uint32
}

const (
	fsstMaxGen = (1 << 28) - 1
)

type fsstCountSlot struct {
	val    uint64
	count  uint32
	genLen uint32 // gen<<4 | uint32(len)
}

// fsstCountTable is a pointer-free, generation-stamped open-addressing map
// from fsstSymbol to uint32 count. Reset is O(1) without clearing slots.
type fsstCountTable struct {
	slots  []fsstCountSlot
	active []uint32
	mask   uint32
	gen    uint32
}

func (t *fsstCountTable) reset() {
	if len(t.slots) == 0 {
		t.slots = make([]fsstCountSlot, 2048)
		t.mask = uint32(len(t.slots) - 1)
		t.gen = 1
	} else if t.gen >= fsstMaxGen {
		clear(t.slots)
		t.gen = 1
	} else {
		t.gen++
	}
	t.active = t.active[:0]
}

func (t *fsstCountTable) grow() {
	newCap := len(t.slots) * 2
	if newCap < 2048 {
		newCap = 2048
	}
	newSlots := make([]fsstCountSlot, newCap)
	mask := uint32(newCap - 1)
	gen := t.gen
	for ai, idx := range t.active {
		s := t.slots[idx]
		if s.genLen>>4 != gen {
			continue
		}
		symLen := uint8(s.genLen & 0xf)
		i := fsstMixSym(s.val, symLen) & mask
		for newSlots[i].genLen>>4 == gen {
			i = (i + 1) & mask
		}
		newSlots[i] = s
		t.active[ai] = i
	}
	t.slots = newSlots
	t.mask = mask
}

func (t *fsstCountTable) inc(sym fsstSymbol) {
	gen := t.gen
	gl := (gen << 4) | uint32(sym.len)
	mask := t.mask
	slots := t.slots
	i := fsstMixSym(sym.val, sym.len) & mask
	for {
		s := &slots[i]
		sgl := s.genLen
		if sgl == gl && s.val == sym.val {
			s.count++
			return
		}
		if sgl>>4 != gen {
			s.val = sym.val
			s.count = 1
			s.genLen = gl
			t.active = append(t.active, i)
			if len(t.active)*2 > len(slots) {
				t.grow()
			}
			return
		}
		i = (i + 1) & mask
	}
}

func (t *fsstCountTable) incPair2(val uint64) {
	gen := t.gen
	gl := (gen << 4) | 2
	mask := t.mask
	slots := t.slots
	i := fsstMixSym(val, 2) & mask
	for {
		s := &slots[i]
		sgl := s.genLen
		if sgl == gl && s.val == val {
			s.count++
			return
		}
		if sgl>>4 != gen {
			s.val = val
			s.count = 1
			s.genLen = gl
			t.active = append(t.active, i)
			if len(t.active)*2 > len(slots) {
				t.grow()
			}
			return
		}
		i = (i + 1) & mask
	}
}

type fsstGainSlot struct {
	val    uint64
	gain   uint64
	genLen uint32 // gen<<4 | uint32(len)
	_      uint32
}

// fsstGainTable is a pointer-free, generation-stamped open-addressing map
// from fsstSymbol to max uint64 gain. Reset is O(1) without clearing slots.
type fsstGainTable struct {
	slots  []fsstGainSlot
	active []uint32
	mask   uint32
	gen    uint32
}

func (t *fsstGainTable) reset() {
	if len(t.slots) == 0 {
		t.slots = make([]fsstGainSlot, 2048)
		t.mask = uint32(len(t.slots) - 1)
		t.gen = 1
	} else if t.gen >= fsstMaxGen {
		clear(t.slots)
		t.gen = 1
	} else {
		t.gen++
	}
	t.active = t.active[:0]
}

func (t *fsstGainTable) grow() {
	newCap := len(t.slots) * 2
	if newCap < 2048 {
		newCap = 2048
	}
	newSlots := make([]fsstGainSlot, newCap)
	mask := uint32(newCap - 1)
	gen := t.gen
	for ai, idx := range t.active {
		s := t.slots[idx]
		if s.genLen>>4 != gen {
			continue
		}
		symLen := uint8(s.genLen & 0xf)
		i := fsstMixSym(s.val, symLen) & mask
		for newSlots[i].genLen>>4 == gen {
			i = (i + 1) & mask
		}
		newSlots[i] = s
		t.active[ai] = i
	}
	t.slots = newSlots
	t.mask = mask
}

func (t *fsstGainTable) setMax(sym fsstSymbol, gain uint64) {
	if (len(t.active)+1)*2 > len(t.slots) {
		t.grow()
	}
	gen := t.gen
	gl := (gen << 4) | uint32(sym.len)
	mask := t.mask
	i := fsstMixSym(sym.val, sym.len) & mask
	for {
		s := &t.slots[i]
		if s.genLen>>4 != gen {
			s.val = sym.val
			s.gain = gain
			s.genLen = gl
			t.active = append(t.active, i)
			return
		}
		if s.genLen == gl && s.val == sym.val {
			if gain > s.gain {
				s.gain = gain
			}
			return
		}
		i = (i + 1) & mask
	}
}

func fsstMixSym(val uint64, symLen uint8) uint32 {
	h := val ^ uint64(symLen)*0x9e3779b97f4a7c15
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	return uint32(h ^ (h >> 31))
}

// fsstDirectCountTable is an L1-resident (16 KiB), pointer-free,
// direct-mapped symbol-pair counter with zero linear probing and zero heap
// growth. On rare slot collisions, Space-Saving-style decrement/replace keeps
// heavy hitters without stalling the inner loop.
type fsstDirectCountTable struct {
	slots     [fsstDirectSize]fsstCountSlot
	active    [fsstDirectSize]uint16
	activeLen int
	gen       uint32
}

func (t *fsstDirectCountTable) reset() {
	if t.gen == 0 || t.gen >= fsstMaxGen {
		clear(t.slots[:])
		t.gen = 1
	} else {
		t.gen++
	}
	t.activeLen = 0
}

func (t *fsstDirectCountTable) incFast(val uint64, symLen uint8) {
	gen := t.gen
	gl := (gen << 4) | uint32(symLen)
	// 2-instruction Fibonacci hash -> 2-way set inside one 64-byte cache line.
	i := uint32(((val^(uint64(symLen)<<56))*0x9e3779b97f4a7c15)>>(64-fsstDirectBits)) &^ 1
	s0 := &t.slots[i]
	if s0.genLen == gl && s0.val == val {
		s0.count++
		return
	}
	if s0.genLen>>4 != gen {
		s0.val = val
		s0.count = 1
		s0.genLen = gl
		t.active[t.activeLen] = uint16(i)
		t.activeLen++
		return
	}
	s1 := &t.slots[i+1]
	if s1.genLen == gl && s1.val == val {
		s1.count++
		return
	}
	if s1.genLen>>4 != gen {
		s1.val = val
		s1.count = 1
		s1.genLen = gl
		t.active[t.activeLen] = uint16(i + 1)
		t.activeLen++
		return
	}
	// Replace weaker slot in the 2-way set (keeps heavy hitters in L1).
	victim := s0
	if s1.count < s0.count {
		victim = s1
	}
	if victim.count <= 1 {
		victim.val = val
		victim.count = 1
		victim.genLen = gl
		return
	}
	victim.count--
}

func (t *fsstTable) contains(sym fsstSymbol) bool {
	v := sym.val & fsstMasks[sym.len]
	switch sym.len {
	case 1:
		return t.short1[byte(v)] != fsstEscapeCode
	case 2:
		return t.short2[uint16(v)] != fsstEscapeCode
	case 3:
		for c := t.hash3[fsstHash3(v)]; c != fsstEscapeCode; c = t.next[c] {
			if t.vals[c] == v {
				return true
			}
		}
		return false
	case 4:
		for c := t.hash4[fsstHash4(v)]; c != fsstEscapeCode; c = t.next[c] {
			if t.vals[c] == v {
				return true
			}
		}
		return false
	case 5:
		for c := t.hash5[fsstHash5(v)]; c != fsstEscapeCode; c = t.next[c] {
			if t.vals[c] == v {
				return true
			}
		}
		return false
	default:
		for c := t.hash6[fsstHash6(v)]; c != fsstEscapeCode; c = t.next[c] {
			if t.lens[c] == sym.len && t.vals[c] == v {
				return true
			}
		}
		return false
	}
}

type fsstScratch struct {
	table       fsstTable
	next        fsstTable
	sample      [][]byte
	compBuf     []byte
	compLens    []int
	bytesList   []fsstByteCount
	pairCounts  fsstCountTable
	directPairs fsstDirectCountTable
	candsMap    fsstGainTable
	cands       []fsstCand
	hintBody    []byte
}

func parseFSSTTableFromBody(t *fsstTable, src []byte) bool {
	if len(src) < structuralHdrLen+1 ||
		src[0] != structuralMagic0 ||
		src[1] != structuralMagic1 ||
		src[2] != structuralVersion ||
		StructuralKind(src[3]) != StructuralFSST {
		return false
	}
	body := src[structuralHdrLen:]
	symCnt := int(body[0])
	if symCnt == 0 || symCnt > fsstMaxSymbols {
		return false
	}
	body = body[1:]
	if len(body) < symCnt {
		return false
	}
	lens := body[:symCnt]
	body = body[symCnt:]
	totalSymBytes := 0
	for _, l := range lens {
		if l == 0 || l > fsstMaxSymLen {
			return false
		}
		totalSymBytes += int(l)
	}
	if len(body) < totalSymBytes {
		return false
	}
	t.reset()
	for i := range symCnt {
		l := lens[i]
		val := loadUpTo8(body[:l])
		if !t.add(fsstSymbol{val: val, len: l}) {
			return false
		}
		body = body[l:]
	}
	return t.count > 0
}

func tryEncodeFSST(dst []byte, rows [][]byte, sc *fsstScratch) ([]byte, bool) {
	return tryEncodeFSSTBounded(dst, rows, int(^uint(0)>>1), sc)
}

func fsstTableHeaderBytes(t *fsstTable) int {
	symBytes := 0
	for i := range t.count {
		symBytes += int(t.lens[i])
	}
	return 1 + t.count + symBytes
}

func tryEncodeFSSTBounded(dst []byte, rows [][]byte, maxPayload int, sc *fsstScratch) ([]byte, bool) {
	if len(rows) == 0 {
		return nil, false
	}
	totalRaw := 0
	nonEmpty := 0
	for _, r := range rows {
		totalRaw += len(r)
		if len(r) > 0 {
			nonEmpty++
		}
	}
	if totalRaw < 64 {
		return nil, false
	}
	// Mathematical lower bound: even if every non-empty row encodes to a single
	// 1-byte code, the frame still pays header + 1-byte count + >=2 bytes of
	// symbol table + offset directory + >=1 byte per non-empty row.
	offsetFixed := ((len(rows) + 15) >> 4) * 4
	minPossible := structuralHdrLen + 3 + offsetFixed + len(rows) + nonEmpty
	if minPossible >= maxPayload {
		return nil, false
	}

	var table *fsstTable
	usedHint := false
	if len(sc.hintBody) > 0 && parseFSSTTableFromBody(&sc.table, sc.hintBody) {
		table = &sc.table
		usedHint = true
	} else {
		sample := buildFSSTSampleInto(sc.sample[:0], rows)
		sc.sample = sample
		table = trainFSSTInto(sample, sc)
		if table.count == 0 {
			return nil, false
		}
	}

	// Compress every row and record compressed lengths without allocating slices.
	if cap(sc.compLens) < len(rows) {
		sc.compLens = make([]int, len(rows))
	}
	compLens := sc.compLens[:len(rows)]
	compBuf := sc.compBuf[:0]
	baseOverhead := structuralHdrLen + fsstTableHeaderBytes(table) + offsetFixed + len(rows)
	aborted := false
	for i, r := range rows {
		if baseOverhead+len(compBuf) >= maxPayload {
			aborted = true
			break
		}
		start := len(compBuf)
		compBuf = table.encodeRow(compBuf, r)
		compLens[i] = len(compBuf) - start
	}
	if usedHint && (aborted || len(compBuf) >= totalRaw) {
		sample := buildFSSTSampleInto(sc.sample[:0], rows)
		sc.sample = sample
		table = trainFSSTInto(sample, sc)
		if table.count == 0 {
			return nil, false
		}
		baseOverhead = structuralHdrLen + fsstTableHeaderBytes(table) + offsetFixed + len(rows)
		compBuf = compBuf[:0]
		aborted = false
		for i, r := range rows {
			if baseOverhead+len(compBuf) >= maxPayload {
				aborted = true
				break
			}
			start := len(compBuf)
			compBuf = table.encodeRow(compBuf, r)
			compLens[i] = len(compBuf) - start
		}
	}
	sc.compBuf = compBuf
	if aborted {
		return nil, false
	}

	// Header + symbol table + offsets + compressed bytes.
	dst = appendStructuralHeader(dst, StructuralFSST, len(rows))
	dst = append(dst, uint8(table.count))
	for i := range table.count {
		dst = append(dst, table.lens[i])
	}
	for i := range table.count {
		v := table.vals[i]
		for b := range int(table.lens[i]) {
			dst = append(dst, byte(v>>(b*8)))
		}
	}
	dst = encodeRawOffsetsFromLens(dst, compLens)
	dst = append(dst, compBuf...)
	return dst, true
}

func (c *StructuralColumn) parseFSST(body []byte) error {
	return c.parseFSSTMode(body, true)
}

func (c *StructuralColumn) parseFSSTMode(body []byte, validate bool) error {
	if len(body) < 1 {
		return ErrStructuralCorrupt
	}
	symCnt := int(body[0])
	if symCnt > fsstMaxSymbols {
		return ErrStructuralCorrupt
	}
	body = body[1:]
	if len(body) < symCnt {
		return ErrStructuralCorrupt
	}
	lens := body[:symCnt]
	body = body[symCnt:]
	dec := &c.fsst
	dec.symCnt = symCnt
	totalSymBytes := 0
	for i, l := range lens {
		if l == 0 || l > fsstMaxSymLen {
			return ErrStructuralCorrupt
		}
		totalSymBytes += int(l)
		dec.lens[i] = l
	}
	if len(body) < totalSymBytes {
		return ErrStructuralCorrupt
	}
	for i := range symCnt {
		l := int(dec.lens[i])
		if len(body) >= 8 {
			dec.syms[i] = binary.LittleEndian.Uint64(body)
		} else {
			dec.syms[i] = loadUpTo8(body[:l])
		}
		body = body[l:]
	}
	clear(dec.syms[symCnt:])
	clear(dec.lens[symCnt:])
	idx, data, err := parseRawOffsets(body, c.rows)
	if err != nil {
		return err
	}
	if validate {
		if err := idx.validate(len(data)); err != nil {
			return err
		}
		if symCnt == fsstMaxSymbols {
			// Every code 0..254 is valid; only escape bytes (255) need a following byte.
			for row := range c.rows {
				s, e, err := idx.rowSpan(row, len(data))
				if err != nil {
					return err
				}
				p := s
				for p < e {
					esc := p + fsstNextEscapeImpl(data[p:e])
					if esc >= e {
						break
					}
					if esc+1 >= e {
						return ErrStructuralCorrupt
					}
					p = esc + 2
				}
			}
		} else {
			for row := range c.rows {
				s, e, err := idx.rowSpan(row, len(data))
				if err != nil {
					return err
				}
				p := s
				for p < e {
					code := data[p]
					if code == fsstEscapeCode {
						if p+1 >= e {
							return ErrStructuralCorrupt
						}
						p += 2
						continue
					}
					if int(code) >= symCnt {
						return ErrStructuralCorrupt
					}
					p++
				}
			}
		}
	}
	dec.offsets = idx
	dec.data = data
	return nil
}

// decodedLen returns the exact decoded byte length of one compressed row.
func (d *fsstDecoder) decodedLen(src []byte) int {
	n := 0
	for p := 0; p < len(src); {
		code := src[p]
		if code == fsstEscapeCode {
			n++
			p += 2
			continue
		}
		n += int(d.lens[code])
		p++
	}
	return n
}

// decode appends one compressed row's exact original bytes to dst.
// Uses SIMD escape-byte scanning to run branchless 8-byte stores across
// escape-free runs of codes.
func (d *fsstDecoder) decode(dst, src []byte) []byte {
	return fsstDecodeWithTables(dst, src, &d.syms, &d.lens)
}

func fsstDecodeWithTables(dst, src []byte, syms *[256]uint64, lens *[256]uint8) []byte {
	// Pre-grow dst generously (average expansion <= 4x; grow dynamically if needed).
	pos := len(dst)
	need := len(src) * 3
	if cap(dst)-pos < need+8 {
		growCap := cap(dst) * 2
		if cap(dst) >= 64<<10 {
			growCap = cap(dst) + cap(dst)/4
		}
		nd := make([]byte, pos, max(growCap, pos+need+8))
		copy(nd, dst)
		dst = nd
	}
	buf := dst[:cap(dst)]
	i := 0
	for i < len(src) {
		rem := len(src) - i
		if rem >= 16 {
			runEnd := i + fsstNextEscapeImpl(src[i:])
			runLen := runEnd - i
			if len(buf)-pos < runLen*8 {
				nd := make([]byte, pos, max(len(buf)*2, pos+rem*8+8))
				copy(nd, buf[:pos])
				buf = nd[:cap(nd)]
			}
			for ; i+4 <= runEnd; i += 4 {
				c0, c1, c2, c3 := src[i], src[i+1], src[i+2], src[i+3]
				binary.LittleEndian.PutUint64(buf[pos:], syms[c0])
				pos += int(lens[c0])
				binary.LittleEndian.PutUint64(buf[pos:], syms[c1])
				pos += int(lens[c1])
				binary.LittleEndian.PutUint64(buf[pos:], syms[c2])
				pos += int(lens[c2])
				binary.LittleEndian.PutUint64(buf[pos:], syms[c3])
				pos += int(lens[c3])
			}
			for ; i < runEnd; i++ {
				code := src[i]
				binary.LittleEndian.PutUint64(buf[pos:], syms[code])
				pos += int(lens[code])
			}
			if i < len(src) {
				if len(buf)-pos < 1 {
					nd := make([]byte, pos, max(len(buf)*2, pos+(len(src)-i)+8))
					copy(nd, buf[:pos])
					buf = nd[:cap(nd)]
				}
				buf[pos] = src[i+1]
				pos++
				i += 2
			}
			continue
		}
		if len(buf)-pos < rem*8 {
			nd := make([]byte, pos, max(len(buf)*2, pos+rem*8+8))
			copy(nd, buf[:pos])
			buf = nd[:cap(nd)]
		}
		for i < len(src) {
			code := src[i]
			if code == fsstEscapeCode {
				buf[pos] = src[i+1]
				pos++
				i += 2
				continue
			}
			binary.LittleEndian.PutUint64(buf[pos:], syms[code])
			pos += int(lens[code])
			i++
		}
	}
	return buf[:pos]
}

const (
	fsstDecCacheSlots  = 256  // power of 2
	fsstDecCacheMaxHdr = 2304 // >= max valid FSST symbol header (1 + 255 + 255*8 = 2296 B)
)

// fsstCachedDecoder is an immutable, pointer-free (noscan) parsed FSST symbol
// table shared lock-free across readers. Every lookup verifies exact byte
// equality against the serialized symbol header, eliminating any possibility
// of address reuse or hash-collision aliasing.
type fsstCachedDecoder struct {
	syms    [256]uint64
	lens    [256]uint8
	hdr     [fsstDecCacheMaxHdr]byte
	hdrHash uint64
	hdrLen  uint16
	symCnt  uint8
}

var (
	fsstDecCache  [fsstDecCacheSlots]atomic.Pointer[fsstCachedDecoder]
	fsstDecRecent [fsstDecCacheSlots]atomic.Uint64 // 2-hit admission filter for sequential scans
)

func hashFSSTSymHeader(symHdr []byte, symCnt int) uint64 {
	n := len(symHdr)
	h := uint64(n)*0x9e3779b97f4a7c15 ^ uint64(symCnt)*0xff51afd7ed558ccd
	if n >= 32 {
		h ^= binary.LittleEndian.Uint64(symHdr[0:]) * 0xc4ceb9fe1a85ec53
		h ^= binary.LittleEndian.Uint64(symHdr[n/4:]) * 0x9e3779b97f4a7c15
		h ^= binary.LittleEndian.Uint64(symHdr[n/2:]) * 0xff51afd7ed558ccd
		h ^= binary.LittleEndian.Uint64(symHdr[(3*n)/4:]) * 0xc4ceb9fe1a85ec53
		h ^= binary.LittleEndian.Uint64(symHdr[n-8:])
	} else if n >= 8 {
		h ^= binary.LittleEndian.Uint64(symHdr[0:]) * 0xc4ceb9fe1a85ec53
		h ^= binary.LittleEndian.Uint64(symHdr[n/2-4:]) * 0xff51afd7ed558ccd
		h ^= binary.LittleEndian.Uint64(symHdr[n-8:])
	} else {
		h ^= loadUpTo8(symHdr)
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	return h
}

func populateFSSTDecoder(dst *fsstCachedDecoder, symHdr, lens []byte, symCnt int, hdrHash uint64) {
	dst.hdrLen = uint16(len(symHdr))
	dst.symCnt = uint8(symCnt)
	dst.hdrHash = hdrHash
	copy(dst.hdr[:len(symHdr)], symHdr)
	symBytes := symHdr[1+symCnt:]
	for i := range symCnt {
		l := int(lens[i])
		dst.lens[i] = uint8(l)
		if len(symBytes) >= 8 {
			dst.syms[i] = binary.LittleEndian.Uint64(symBytes)
		} else {
			dst.syms[i] = loadUpTo8(symBytes[:l])
		}
		symBytes = symBytes[l:]
	}
}

func parseFSSTDecoderHeader(body []byte, rowCount int) (symHdr, lens []byte, symCnt int, offsets rawOffsetIndex, data []byte, handled bool, err error) {
	if len(body) < 1 {
		return nil, nil, 0, rawOffsetIndex{}, nil, true, ErrStructuralCorrupt
	}
	symCnt = int(body[0])
	if symCnt > fsstMaxSymbols || len(body) < 1+symCnt {
		return nil, nil, 0, rawOffsetIndex{}, nil, true, ErrStructuralCorrupt
	}
	lens = body[1 : 1+symCnt]
	totalSymBytes := 0
	for _, l := range lens {
		if l == 0 || l > fsstMaxSymLen {
			return nil, nil, 0, rawOffsetIndex{}, nil, true, ErrStructuralCorrupt
		}
		totalSymBytes += int(l)
	}
	hdrLen := 1 + symCnt + totalSymBytes
	if len(body) < hdrLen {
		return nil, nil, 0, rawOffsetIndex{}, nil, true, ErrStructuralCorrupt
	}
	offsets, data, err = parseRawOffsets(body[hdrLen:], rowCount)
	if err != nil {
		return nil, nil, 0, rawOffsetIndex{}, nil, true, err
	}
	if hdrLen > fsstDecCacheMaxHdr {
		return nil, nil, 0, rawOffsetIndex{}, nil, false, nil
	}
	return body[:hdrLen], lens, symCnt, offsets, data, true, nil
}

// lookupOrCacheFSSTDecoderInto avoids heap-allocating a 4.6 KiB fsstCachedDecoder
// on one-hit sequential leaf scans by parsing into caller-owned dst on first
// sight and only promoting a symbol table into fsstDecCache on a second hit.
func lookupOrCacheFSSTDecoderInto(body []byte, rowCount int, dst *fsstCachedDecoder) (dec *fsstCachedDecoder, offsets rawOffsetIndex, data []byte, handled bool, err error) {
	symHdr, lens, symCnt, offsets, data, handled, err := parseFSSTDecoderHeader(body, rowCount)
	if !handled || err != nil {
		return nil, rawOffsetIndex{}, nil, handled, err
	}
	h := hashFSSTSymHeader(symHdr, symCnt)
	idx := h & (fsstDecCacheSlots - 1)
	slot := &fsstDecCache[idx]
	hdrLen := len(symHdr)
	if cached := slot.Load(); cached != nil && cached.hdrHash == h && int(cached.hdrLen) == hdrLen && bytes.Equal(cached.hdr[:hdrLen], symHdr) {
		return cached, offsets, data, true, nil
	}
	if fsstDecRecent[idx].Swap(h) == h {
		entry := &fsstCachedDecoder{}
		populateFSSTDecoder(entry, symHdr, lens, symCnt, h)
		slot.Store(entry)
		return entry, offsets, data, true, nil
	}
	populateFSSTDecoder(dst, symHdr, lens, symCnt, h)
	return dst, offsets, data, true, nil
}

// lookupOrCacheFSSTDecoder returns a verified immutable FSST symbol decoder
// matching body's serialized symbol header, plus parsed row offsets and data.
// Returns handled=false when the symbol header exceeds fsstDecCacheMaxHdr so
// callers fall back to the stack-based openStructuralColumnInto path.
func lookupOrCacheFSSTDecoder(body []byte, rowCount int) (dec *fsstCachedDecoder, offsets rawOffsetIndex, data []byte, handled bool, err error) {
	symHdr, lens, symCnt, offsets, data, handled, err := parseFSSTDecoderHeader(body, rowCount)
	if !handled || err != nil {
		return nil, rawOffsetIndex{}, nil, handled, err
	}
	h := hashFSSTSymHeader(symHdr, symCnt)
	idx := h & (fsstDecCacheSlots - 1)
	slot := &fsstDecCache[idx]
	hdrLen := len(symHdr)
	if cached := slot.Load(); cached != nil && cached.hdrHash == h && int(cached.hdrLen) == hdrLen && bytes.Equal(cached.hdr[:hdrLen], symHdr) {
		return cached, offsets, data, true, nil
	}
	entry := &fsstCachedDecoder{}
	populateFSSTDecoder(entry, symHdr, lens, symCnt, h)
	slot.Store(entry)
	return entry, offsets, data, true, nil
}

// appendStructuralFSSTQuotedAdmitted decodes one row of an admitted
// StructuralFSST column directly into dst wrapped in double quotes. It finds
// each symbol in the serialized table by the sum of the lengths before it, which
// takes less time than looking the parsed table up and keeps nothing.
func appendStructuralFSSTQuotedAdmitted(dst, src []byte, row int) (out []byte, handled bool, ok bool) {
	if len(src) < structuralHdrLen ||
		src[0] != structuralMagic0 || src[1] != structuralMagic1 ||
		src[2] != structuralVersion ||
		StructuralKind(src[3]) != StructuralFSST {
		return dst, false, false
	}
	rowCount := int(binary.LittleEndian.Uint32(src[4:8]))
	if rowCount > structuralMaxRows || row < 0 || row >= rowCount || len(src) == structuralHdrLen {
		return dst, true, false
	}
	body := src[structuralHdrLen:]
	var table fsstSpans
	symbols := int(body[0])
	if symbols > fsstMaxSymbols || len(body) < 1+symbols {
		return dst, true, false
	}
	size, ok := table.sum(body[1 : 1+symbols])
	header := 1 + symbols + size
	if !ok || len(body) < header {
		return dst, true, false
	}
	offsets, data, err := parseRawOffsets(body[header:], rowCount)
	if err != nil {
		return dst, true, false
	}
	start, end, err := offsets.rowSpan(row, len(data))
	if err != nil {
		return dst, true, false
	}
	out, ok = table.appendRow(append(dst, '"'), data[start:end], body[1+symbols:header], symbols)
	if !ok {
		return dst, true, false
	}
	return append(out, '"'), true, true
}

// fsstSpans finds the symbols of a serialized table: eight lengths to a word,
// and the bytes of the symbols before each word.
type fsstSpans struct {
	lens   [(fsstMaxSymbols + 7) / 8]uint64
	before [(fsstMaxSymbols + 7) / 8]uint16
}

const fsstEachByte = 0x0101010101010101

// sum reads the lengths of a table. ok is false when one isn't from 1 to 8.
func (t *fsstSpans) sum(lens []byte) (size int, ok bool) {
	var bad uint64
	for block := 0; len(lens) != 0; block++ {
		var word, checked uint64
		if len(lens) >= 8 {
			word = binary.LittleEndian.Uint64(lens)
			checked, lens = word, lens[8:]
		} else {
			word = loadUpTo8(lens)
			checked, lens = word|uint64(fsstEachByte)<<(8*len(lens)), nil
		}
		bad |= checked | (checked - fsstEachByte) | (checked + 0x77*fsstEachByte)
		t.lens[block], t.before[block] = word, uint16(size)
		size += int(word * fsstEachByte >> 56)
	}
	return size, bad&(0x80*fsstEachByte) == 0
}

// appendRow appends the decoded codes of one row.
func (t *fsstSpans) appendRow(dst, codes, symbols []byte, count int) ([]byte, bool) {
	pos := len(dst)
	buf := slices.Grow(dst, 3*len(codes)+8)
	buf = buf[:cap(buf)]
	for i := 0; i < len(codes); i++ {
		if len(buf)-pos < 8 {
			buf = slices.Grow(buf[:pos], 8*(len(codes)-i)+8)
			buf = buf[:cap(buf)]
		}
		code := int(codes[i])
		if code == fsstEscapeCode {
			if i++; i == len(codes) {
				return dst, false
			}
			buf[pos] = codes[i]
			pos++
			continue
		}
		if code >= count {
			return dst, false
		}
		word, shift := t.lens[code>>3], uint(code&7)*8
		at := int(t.before[code>>3]) + int((word&(1<<shift-1))*fsstEachByte>>56)
		length := int(word >> shift & 0xff)
		if at+8 <= len(symbols) {
			binary.LittleEndian.PutUint64(buf[pos:], binary.LittleEndian.Uint64(symbols[at:]))
		} else {
			binary.LittleEndian.PutUint64(buf[pos:], loadUpTo8(symbols[at:at+length]))
		}
		pos += length
	}
	return buf[:pos], true
}

// --- FSST Encoder & Trainer (bounded 5-generation greedy optimizer) ---

type fsstTable struct {
	vals  [fsstMaxSymbols]uint64
	masks [fsstMaxSymbols]uint64
	lens  [fsstMaxSymbols]uint8
	count int

	// Fast lookup tables:
	//   short1[b] = code for 1-byte symbol {b}, or 255 if none.
	//   short2[uint16] = code for 2-byte symbol {b0,b1}, or 255 if none.
	//   hash3/hash4/hash5 = length-exact chains for 3-, 4-, 5-byte symbols.
	//   hash6 = length-descending chain for 6..8-byte symbols (keyed on first 6 B).
	// Length stratification eliminates long collision chains from shared 3-byte
	// prefixes across symbols of different lengths.
	short1 [256]uint8
	short2 [65536]uint8
	hash3  [fsstHashSize]uint8
	hash4  [fsstHashSize]uint8
	hash5  [fsstHashSize]uint8
	hash6  [fsstHashSize]uint8
	// Per-bucket chain (descending length for hash6; newest first otherwise).
	next [fsstMaxSymbols]uint8
	// Bitmask of available symbol lengths starting with byte b (bit l-1 set).
	lenMask [256]uint8
	// Track written slots so reset clears only <= 255 entries per table.
	short2Used [fsstMaxSymbols]uint16
	hash3Used  [fsstMaxSymbols]uint16
	hash4Used  [fsstMaxSymbols]uint16
	hash5Used  [fsstMaxSymbols]uint16
	hash6Used  [fsstMaxSymbols]uint16
	short2Len  int
	hash3Len   int
	hash4Len   int
	hash5Len   int
	hash6Len   int
	tablesInit bool
}

var fsstMasks = [9]uint64{
	0,
	0x00000000000000FF,
	0x000000000000FFFF,
	0x0000000000FFFFFF,
	0x00000000FFFFFFFF,
	0x000000FFFFFFFFFF,
	0x0000FFFFFFFFFFFF,
	0x00FFFFFFFFFFFFFF,
	0xFFFFFFFFFFFFFFFF,
}

var fsstAllEscape [65536]uint8

func init() {
	for i := range fsstAllEscape {
		fsstAllEscape[i] = fsstEscapeCode
	}
}

func (t *fsstTable) reset() {
	t.count = 0
	copy(t.short1[:], fsstAllEscape[:len(t.short1)])
	if !t.tablesInit {
		copy(t.short2[:], fsstAllEscape[:])
		copy(t.hash3[:], fsstAllEscape[:len(t.hash3)])
		copy(t.hash4[:], fsstAllEscape[:len(t.hash4)])
		copy(t.hash5[:], fsstAllEscape[:len(t.hash5)])
		copy(t.hash6[:], fsstAllEscape[:len(t.hash6)])
		t.tablesInit = true
	} else {
		for i := range t.short2Len {
			t.short2[t.short2Used[i]] = fsstEscapeCode
		}
		for i := range t.hash3Len {
			t.hash3[t.hash3Used[i]] = fsstEscapeCode
		}
		for i := range t.hash4Len {
			t.hash4[t.hash4Used[i]] = fsstEscapeCode
		}
		for i := range t.hash5Len {
			t.hash5[t.hash5Used[i]] = fsstEscapeCode
		}
		for i := range t.hash6Len {
			t.hash6[t.hash6Used[i]] = fsstEscapeCode
		}
	}
	t.short2Len = 0
	t.hash3Len = 0
	t.hash4Len = 0
	t.hash5Len = 0
	t.hash6Len = 0
	clear(t.lenMask[:])
}

func fsstHash3(v uint64) uint32 {
	k := uint32(v & 0xFFFFFF)
	k *= 0x9E3779B1
	return (k >> (32 - fsstHashBits)) & fsstHashMask
}

func fsstHash4(v uint64) uint32 {
	k := uint32(v)
	k *= 0x9E3779B1
	return (k >> (32 - fsstHashBits)) & fsstHashMask
}

func fsstHash5(v uint64) uint32 {
	k := uint32(v) ^ ((uint32(v>>32) & 0xFF) * 0x85EBCA6B)
	k *= 0x9E3779B1
	return (k >> (32 - fsstHashBits)) & fsstHashMask
}

func fsstHash6(v uint64) uint32 {
	k := uint32(v) ^ ((uint32(v>>32) & 0xFFFF) * 0x85EBCA6B)
	k *= 0x9E3779B1
	return (k >> (32 - fsstHashBits)) & fsstHashMask
}

func fsstMask(l uint8) uint64 {
	return fsstMasks[l]
}

func (t *fsstTable) add(sym fsstSymbol) bool {
	if t.count >= fsstMaxSymbols || sym.len == 0 || sym.len > fsstMaxSymLen {
		return false
	}
	mask := fsstMasks[sym.len]
	v := sym.val & mask
	code := uint8(t.count)
	t.vals[code] = v
	t.masks[code] = mask
	t.lens[code] = sym.len
	t.next[code] = fsstEscapeCode
	first := byte(v)
	t.lenMask[first] |= 1 << (sym.len - 1)
	switch sym.len {
	case 1:
		t.short1[first] = code
	case 2:
		idx := uint16(v)
		if t.short2[idx] == fsstEscapeCode && t.short2Len < len(t.short2Used) {
			t.short2Used[t.short2Len] = idx
			t.short2Len++
		}
		t.short2[idx] = code
	case 3:
		h := fsstHash3(v)
		head := t.hash3[h]
		if head == fsstEscapeCode && t.hash3Len < len(t.hash3Used) {
			t.hash3Used[t.hash3Len] = uint16(h)
			t.hash3Len++
		}
		t.next[code] = head
		t.hash3[h] = code
	case 4:
		h := fsstHash4(v)
		head := t.hash4[h]
		if head == fsstEscapeCode && t.hash4Len < len(t.hash4Used) {
			t.hash4Used[t.hash4Len] = uint16(h)
			t.hash4Len++
		}
		t.next[code] = head
		t.hash4[h] = code
	case 5:
		h := fsstHash5(v)
		head := t.hash5[h]
		if head == fsstEscapeCode && t.hash5Len < len(t.hash5Used) {
			t.hash5Used[t.hash5Len] = uint16(h)
			t.hash5Len++
		}
		t.next[code] = head
		t.hash5[h] = code
	default:
		// Keep 6..8-byte bucket chains sorted descending by length (ties: newest first)
		// so findLongest returns on the very first match with bit-identical output.
		h := fsstHash6(v)
		head := t.hash6[h]
		if head == fsstEscapeCode && t.hash6Len < len(t.hash6Used) {
			t.hash6Used[t.hash6Len] = uint16(h)
			t.hash6Len++
		}
		if head == fsstEscapeCode || sym.len >= t.lens[head] {
			t.next[code] = head
			t.hash6[h] = code
		} else {
			prev := head
			cur := t.next[prev]
			for cur != fsstEscapeCode && t.lens[cur] > sym.len {
				prev = cur
				cur = t.next[cur]
			}
			t.next[code] = cur
			t.next[prev] = code
		}
	}
	t.count++
	return true
}

func loadUpTo8(src []byte) uint64 {
	if len(src) >= 8 {
		return binary.LittleEndian.Uint64(src)
	}
	var v uint64
	for i, b := range src {
		v |= uint64(b) << (i * 8)
	}
	return v
}

// findLongest returns (code, len). If code == fsstEscapeCode, emit literal src[0].
func (t *fsstTable) findLongest(src []byte) (uint8, int) {
	rem := len(src)
	first := src[0]
	lm := t.lenMask[first]
	if lm == 0 {
		return fsstEscapeCode, 1
	}
	if lm >= 0x04 && rem >= 3 {
		var word uint64
		if rem >= 8 {
			word = binary.LittleEndian.Uint64(src)
		} else {
			word = loadUpTo8(src)
		}
		if lm >= 0x20 && rem >= 6 {
			h := fsstHash6(word)
			for c := t.hash6[h]; c != fsstEscapeCode; c = t.next[c] {
				l := int(t.lens[c])
				if l > rem {
					continue
				}
				if (word & t.masks[c]) == t.vals[c] {
					return c, l
				}
			}
		}
		if lm&0x10 != 0 && rem >= 5 {
			w5 := word & 0xFFFFFFFFFF
			for c := t.hash5[fsstHash5(word)]; c != fsstEscapeCode; c = t.next[c] {
				if t.vals[c] == w5 {
					return c, 5
				}
			}
		}
		if lm&0x08 != 0 && rem >= 4 {
			w4 := uint32(word)
			for c := t.hash4[fsstHash4(word)]; c != fsstEscapeCode; c = t.next[c] {
				if uint32(t.vals[c]) == w4 {
					return c, 4
				}
			}
		}
		if lm&0x04 != 0 {
			w3 := uint32(word & 0xFFFFFF)
			for c := t.hash3[fsstHash3(word)]; c != fsstEscapeCode; c = t.next[c] {
				if uint32(t.vals[c]) == w3 {
					return c, 3
				}
			}
		}
	}
	if lm&0x02 != 0 && rem >= 2 {
		if c := t.short2[binary.LittleEndian.Uint16(src)]; c != fsstEscapeCode {
			return c, 2
		}
	}
	if lm&0x01 != 0 {
		if c := t.short1[first]; c != fsstEscapeCode {
			return c, 1
		}
	}
	return fsstEscapeCode, 1
}

func (t *fsstTable) encodeRow(dst, src []byte) []byte {
	n := len(src)
	// Worst case: every source byte is escaped (2 bytes output per input byte).
	dst = slices.Grow(dst, n*2)
	out := len(dst)
	buf := dst[:cap(dst)]
	i := 0
	for i+8 <= n {
		first := src[i]
		lm := t.lenMask[first]
		if lm == 0 {
			buf[out] = fsstEscapeCode
			buf[out+1] = first
			out += 2
			i++
			continue
		}
		if lm >= 0x04 {
			word := binary.LittleEndian.Uint64(src[i : i+8])
			if lm >= 0x20 {
				for c := t.hash6[fsstHash6(word)]; c != fsstEscapeCode; c = t.next[c] {
					if (word & t.masks[c]) == t.vals[c] {
						buf[out] = c
						out++
						i += int(t.lens[c])
						goto nextByte
					}
				}
			}
			if lm&0x10 != 0 {
				w5 := word & 0xFFFFFFFFFF
				for c := t.hash5[fsstHash5(word)]; c != fsstEscapeCode; c = t.next[c] {
					if t.vals[c] == w5 {
						buf[out] = c
						out++
						i += 5
						goto nextByte
					}
				}
			}
			if lm&0x08 != 0 {
				w4 := uint32(word)
				for c := t.hash4[fsstHash4(word)]; c != fsstEscapeCode; c = t.next[c] {
					if uint32(t.vals[c]) == w4 {
						buf[out] = c
						out++
						i += 4
						goto nextByte
					}
				}
			}
			if lm&0x04 != 0 {
				w3 := uint32(word & 0xFFFFFF)
				for c := t.hash3[fsstHash3(word)]; c != fsstEscapeCode; c = t.next[c] {
					if uint32(t.vals[c]) == w3 {
						buf[out] = c
						out++
						i += 3
						goto nextByte
					}
				}
			}
		}
		if lm&0x02 != 0 {
			if c := t.short2[binary.LittleEndian.Uint16(src[i:i+2])]; c != fsstEscapeCode {
				buf[out] = c
				out++
				i += 2
				continue
			}
		}
		if lm&0x01 != 0 {
			if c := t.short1[first]; c != fsstEscapeCode {
				buf[out] = c
				out++
				i++
				continue
			}
		}
		buf[out] = fsstEscapeCode
		buf[out+1] = first
		out += 2
		i++
	nextByte:
	}
	for i < n {
		code, step := t.findLongest(src[i:])
		if code == fsstEscapeCode {
			buf[out] = fsstEscapeCode
			buf[out+1] = src[i]
			out += 2
			i++
		} else {
			buf[out] = code
			out++
			i += step
		}
	}
	return buf[:out]
}

func buildFSSTSampleInto(dst [][]byte, rows [][]byte) [][]byte {
	total := 0
	for _, r := range rows {
		total += len(r)
	}
	if total <= fsstSampleCap {
		return append(dst[:0], rows...)
	}
	dst = dst[:0]
	step := max(1, len(rows)/512)
	// Avoid power-of-two strides aliasing with cyclic column values (e.g. hosts[i%4] at 2048 rows).
	if step > 1 && step&1 == 0 {
		step--
	}
	used := 0
	for i := 0; i < len(rows) && used < fsstSampleCap; i += step {
		r := rows[i]
		if len(r) == 0 {
			continue
		}
		if len(r) > 512 {
			r = r[:512]
		}
		dst = append(dst, r)
		used += len(r)
	}
	return dst
}

type fsstCand struct {
	sym  fsstSymbol
	gain uint64
}

func fsstCandBetter(a, b fsstCand) bool {
	if a.gain != b.gain {
		return a.gain > b.gain
	}
	if a.sym.len != b.sym.len {
		return a.sym.len > b.sym.len
	}
	return a.sym.val < b.sym.val
}

// fsstMinHeapSiftDown restores the min-heap invariant (worst candidate at [0])
// over the top-K selection heap used by trainFSSTInto.
func fsstMinHeapSiftDown(h []fsstCand, i int) {
	n := len(h)
	for {
		l := i*2 + 1
		if l >= n {
			return
		}
		worst := l
		if r := l + 1; r < n && fsstCandBetter(h[worst], h[r]) {
			worst = r
		}
		if !fsstCandBetter(h[i], h[worst]) {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func trainFSSTInto(sample [][]byte, sc *fsstScratch) *fsstTable {
	table := &sc.table
	table.reset()
	var byteCount [256]uint32
	sampleBytes := 0
	for _, r := range sample {
		if sampleBytes >= fsstSampleCap {
			break
		}
		for _, b := range r {
			byteCount[b]++
		}
		sampleBytes += len(r)
	}
	bytesList := sc.bytesList[:0]
	for b, c := range byteCount {
		if c > 0 {
			bytesList = append(bytesList, fsstByteCount{byte(b), c})
		}
	}
	slices.SortFunc(bytesList, func(a, b fsstByteCount) int {
		if a.c != b.c {
			return cmp.Compare(b.c, a.c)
		}
		return cmp.Compare(a.b, b.b)
	})
	sc.bytesList = bytesList
	flatHighAlphabet := false
	if sampleBytes >= fsstSubsampleFloor && len(bytesList) >= 64 {
		var top16 uint64
		for i := range 16 {
			top16 += uint64(bytesList[i].c)
		}
		flatHighAlphabet = top16*4 < uint64(sampleBytes)
	}
	for _, e := range bytesList {
		if table.count >= fsstMaxSymbols {
			break
		}
		table.add(fsstSymbol{val: uint64(e.b), len: 1})
	}
	directPairs := &sc.directPairs
	next := &sc.next
	// Progressive contiguous byte cap across generations: early generations
	// stay hot in L1 on the first 4–8 KiB; final generation scans up to 16 KiB.
	genCaps := [fsstGenerations]int{4096, 4096, 8192, 8192, fsstSampleCap}

	for gen := range fsstGenerations {
		var singleCount [256]uint32
		directPairs.reset()
		genCap := fsstSampleCap
		if sampleBytes >= fsstSubsampleFloor {
			genCap = genCaps[gen]
		}
		scannedBytes := 0
		if gen == 0 {
			for ri := 0; ri < len(sample) && scannedBytes < genCap; ri++ {
				r := sample[ri]
				nr := len(r)
				if nr < 2 {
					continue
				}
				scannedBytes += nr
				prevVal := uint64(r[0])
				for i := 1; i < nr; i++ {
					curVal := uint64(r[i])
					directPairs.incFast(prevVal|(curVal<<8), 2)
					prevVal = curVal
				}
			}
			// Scale single-byte counts down to the sub-sampled byte count so
			// gen-0 2-byte pairs compete fairly against 1-byte symbols.
			if sampleBytes > 0 && scannedBytes < sampleBytes {
				for code := range table.count {
					c := uint64(byteCount[byte(table.vals[code])])
					singleCount[code] = uint32((c * uint64(scannedBytes)) / uint64(sampleBytes))
				}
			} else {
				for code := range table.count {
					singleCount[code] = byteCount[byte(table.vals[code])]
				}
			}
		} else {
			for ri := 0; ri < len(sample) && scannedBytes < genCap; ri++ {
				r := sample[ri]
				i := 0
				nr := len(r)
				scannedBytes += nr
				prevSym := fsstSymbol{}
				for i < nr {
					var code uint8
					var n int
					if i+8 <= nr {
						first := r[i]
						lm := table.lenMask[first]
						if lm == 0 {
							code, n = fsstEscapeCode, 1
						} else {
							code = fsstEscapeCode
							if lm >= 0x04 {
								word := binary.LittleEndian.Uint64(r[i : i+8])
								if lm >= 0x20 {
									for c := table.hash6[fsstHash6(word)]; c != fsstEscapeCode; c = table.next[c] {
										if (word & table.masks[c]) == table.vals[c] {
											code = c
											n = int(table.lens[c])
											break
										}
									}
								}
								if code == fsstEscapeCode && lm&0x10 != 0 {
									w5 := word & 0xFFFFFFFFFF
									for c := table.hash5[fsstHash5(word)]; c != fsstEscapeCode; c = table.next[c] {
										if table.vals[c] == w5 {
											code, n = c, 5
											break
										}
									}
								}
								if code == fsstEscapeCode && lm&0x08 != 0 {
									w4 := uint32(word)
									for c := table.hash4[fsstHash4(word)]; c != fsstEscapeCode; c = table.next[c] {
										if uint32(table.vals[c]) == w4 {
											code, n = c, 4
											break
										}
									}
								}
								if code == fsstEscapeCode && lm&0x04 != 0 {
									w3 := uint32(word & 0xFFFFFF)
									for c := table.hash3[fsstHash3(word)]; c != fsstEscapeCode; c = table.next[c] {
										if uint32(table.vals[c]) == w3 {
											code, n = c, 3
											break
										}
									}
								}
							}
							if code == fsstEscapeCode && lm&0x02 != 0 {
								if c := table.short2[binary.LittleEndian.Uint16(r[i:i+2])]; c != fsstEscapeCode {
									code, n = c, 2
								}
							}
							if code == fsstEscapeCode && lm&0x01 != 0 {
								if c := table.short1[first]; c != fsstEscapeCode {
									code, n = c, 1
								}
							}
							if code == fsstEscapeCode {
								n = 1
							}
						}
					} else {
						code, n = table.findLongest(r[i:])
					}
					var curSym fsstSymbol
					if code == fsstEscapeCode {
						curSym = fsstSymbol{val: uint64(r[i]), len: 1}
						i++
					} else {
						singleCount[code]++
						curSym = fsstSymbol{val: table.vals[code], len: table.lens[code]}
						i += n
					}
					if prevSym.len > 0 && prevSym.len+curSym.len <= fsstMaxSymLen {
						directPairs.incFast(
							prevSym.val|(curSym.val<<(uint(prevSym.len)*8)),
							prevSym.len+curSym.len,
						)
					}
					prevSym = curSym
				}
			}
		}

		if gen == 0 && flatHighAlphabet {
			var maxPair uint32
			for ai := range directPairs.activeLen {
				if cnt := directPairs.slots[directPairs.active[ai]].count; cnt > maxPair {
					maxPair = cnt
				}
			}
			// Uniform high-alphabet noise has negligible byte skew and almost
			// no repeated 2-byte pairs, so skip multi-generation FSST training.
			if scannedBytes > 0 && uint64(maxPair)*256 < uint64(scannedBytes) {
				table.count = 0
				return table
			}
		}

		// Stream singles + direct-mapped pairs straight into the bounded
		// [fsstMaxSymbols]fsstCand min-heap with register-cached minGain pruning,
		// avoiding the 48 KiB fsstGainTable completely.
		var topHeap [fsstMaxSymbols]fsstCand
		heapLen := 0
		var minGain uint64
		pushCand := func(val uint64, symLen uint8, gain uint64) {
			if heapLen == fsstMaxSymbols && gain < minGain {
				return
			}
			cand := fsstCand{sym: fsstSymbol{val: val, len: symLen}, gain: gain}
			if heapLen < fsstMaxSymbols {
				topHeap[heapLen] = cand
				i := heapLen
				heapLen++
				for i > 0 {
					p := (i - 1) >> 1
					if !fsstCandBetter(topHeap[p], topHeap[i]) {
						break
					}
					topHeap[p], topHeap[i] = topHeap[i], topHeap[p]
					i = p
				}
				minGain = topHeap[0].gain
				return
			}
			if fsstCandBetter(cand, topHeap[0]) {
				topHeap[0] = cand
				fsstMinHeapSiftDown(topHeap[:], 0)
				minGain = topHeap[0].gain
			}
		}
		for code := range table.count {
			cnt := uint64(singleCount[code])
			if cnt == 0 {
				continue
			}
			symLen := table.lens[code]
			gain := cnt * uint64(symLen)
			if gen < fsstGenerations-1 && symLen == 1 {
				gain = cnt
			}
			pushCand(table.vals[code], symLen, gain)
		}
		for ai := range directPairs.activeLen {
			s := directPairs.slots[directPairs.active[ai]]
			if s.count < 2 {
				continue
			}
			symLen := uint8(s.genLen & 0xf)
			pushCand(s.val, symLen, uint64(s.count)*uint64(symLen))
		}
		// Pop min-heap in reverse order to yield winners best-first.
		var ordered [fsstMaxSymbols]fsstCand
		rem := heapLen
		for k := heapLen - 1; k >= 0; k-- {
			ordered[k] = topHeap[0]
			rem--
			if rem > 0 {
				topHeap[0] = topHeap[rem]
				fsstMinHeapSiftDown(topHeap[:rem], 0)
			}
		}
		next.reset()
		for k := range heapLen {
			if next.count >= fsstMaxSymbols {
				break
			}
			if !next.contains(ordered[k].sym) {
				next.add(ordered[k].sym)
			}
		}
		for _, e := range bytesList {
			if next.count >= fsstMaxSymbols {
				break
			}
			if next.short1[e.b] == fsstEscapeCode {
				next.add(fsstSymbol{val: uint64(e.b), len: 1})
			}
		}
		table, next = next, table
	}
	return table
}
