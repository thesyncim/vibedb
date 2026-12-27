package storeio

import (
	"bytes"
	"encoding/binary"
	"slices"
	"sync/atomic"
)

const (
	fsstEscapeCode = 255
	fsstMaxSymbols = 255
	fsstMaxSymLen  = 8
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

type fsstScratch struct {
	table       fsstTable
	next        fsstTable
	sample      [][]byte
	compBuf     []byte
	compLens    []int
	bytesList   []fsstByteCount
	directPairs fsstDirectCountTable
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
