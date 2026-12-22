package storeio

import (
	"encoding/binary"
	"sort"
)

const (
	fsstEscapeCode  = 255
	fsstMaxSymbols  = 255
	fsstMaxSymLen   = 8
	fsstSampleCap   = 16 << 10 // 16 KiB training sample (matches FSST paper)
	fsstGenerations = 5
	fsstHashBits    = 10
	fsstHashSize    = 1 << fsstHashBits
	fsstHashMask    = fsstHashSize - 1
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

func tryEncodeFSST(dst []byte, rows [][]byte) ([]byte, bool) {
	if len(rows) == 0 {
		return nil, false
	}
	totalRaw := 0
	for _, r := range rows {
		totalRaw += len(r)
	}
	if totalRaw < 64 {
		return nil, false
	}

	sample := buildFSSTSample(rows)
	table := trainFSST(sample)
	if table.count == 0 {
		return nil, false
	}

	// Compress every row and record compressed lengths.
	compRows := make([][]byte, len(rows))
	var compBuf []byte
	totalComp := 0
	for i, r := range rows {
		start := len(compBuf)
		compBuf = table.encodeRow(compBuf, r)
		compRows[i] = compBuf[start:]
		totalComp += len(compBuf) - start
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
	dst = encodeRawOffsets(dst, compRows)
	dst = append(dst, compBuf...)

	// Only report ok when we have valid symbol data (caller compares size).
	return dst, true
}

func (c *StructuralColumn) parseFSST(body []byte) error {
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
	var dec fsstDecoder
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
		var v uint64
		for b := range l {
			v |= uint64(body[b]) << (b * 8)
		}
		dec.syms[i] = v
		body = body[l:]
	}
	idx, data, err := parseRawOffsets(body, c.rows)
	if err != nil {
		return err
	}
	if err := idx.validate(len(data)); err != nil {
		return err
	}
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
	dec.offsets = idx
	dec.data = data
	c.fsst = dec
	return nil
}

// decode appends one compressed row's exact original bytes to dst.
// Uses SIMD escape-byte scanning to run branchless 8-byte stores across
// escape-free runs of codes.
func (d *fsstDecoder) decode(dst, src []byte) []byte {
	// Pre-grow dst generously (average expansion <= 4x; grow dynamically if needed).
	pos := len(dst)
	need := len(src) * 3
	if cap(dst)-pos < need+8 {
		nd := make([]byte, pos, max(cap(dst)*2, pos+need+8))
		copy(nd, dst)
		dst = nd
	}
	buf := dst[:cap(dst)]
	i := 0
	for i < len(src) {
		rem := len(src) - i
		if rem >= 32 {
			runEnd := i + fsstNextEscapeImpl(src[i:])
			for i < runEnd {
				if len(buf)-pos < 8 {
					nd := make([]byte, pos, max(len(buf)*2, pos+(len(src)-i)*8+8))
					copy(nd, buf[:pos])
					buf = nd[:cap(nd)]
				}
				code := src[i]
				binary.LittleEndian.PutUint64(buf[pos:], d.syms[code])
				pos += int(d.lens[code])
				i++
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
		if len(buf)-pos < 8 {
			nd := make([]byte, pos, max(len(buf)*2, pos+rem*8+8))
			copy(nd, buf[:pos])
			buf = nd[:cap(nd)]
		}
		code := src[i]
		if code == fsstEscapeCode {
			buf[pos] = src[i+1]
			pos++
			i += 2
			continue
		}
		binary.LittleEndian.PutUint64(buf[pos:], d.syms[code])
		pos += int(d.lens[code])
		i++
	}
	return buf[:pos]
}

// --- FSST Encoder & Trainer (bounded 5-generation greedy optimizer) ---

type fsstTable struct {
	vals  [fsstMaxSymbols]uint64
	lens  [fsstMaxSymbols]uint8
	count int

	// Fast lookup tables:
	//   short1[b] = code for 1-byte symbol {b}, or 255 if none.
	//   short2[uint16] = code for 2-byte symbol {b0,b1}, or 255 if none.
	//   hash[] = open-addressed slot for 3..8-byte symbols (indexed by 3-byte hash).
	short1 [256]uint8
	short2 [65536]uint8
	hash   [fsstHashSize]uint8 // code, or 255 if empty
	// Per-bucket chain for exact lookup when 3-byte prefix hashes collide.
	next [fsstMaxSymbols]uint8
	// Longest symbol starting with byte b (0 if none, else 1..8).
	maxByFirst [256]uint8
}

func (t *fsstTable) reset() {
	t.count = 0
	for i := range t.short1 {
		t.short1[i] = fsstEscapeCode
	}
	for i := range t.short2 {
		t.short2[i] = fsstEscapeCode
	}
	for i := range t.hash {
		t.hash[i] = fsstEscapeCode
	}
	clear(t.maxByFirst[:])
}

func fsstHash3(v uint64) uint32 {
	k := uint32(v & 0xFFFFFF)
	k *= 0x9E3779B1
	return (k >> (32 - fsstHashBits)) & fsstHashMask
}

func fsstMask(l uint8) uint64 {
	if l >= 8 {
		return ^uint64(0)
	}
	return 1<<(uint(l)*8) - 1
}

func (t *fsstTable) add(sym fsstSymbol) bool {
	if t.count >= fsstMaxSymbols || sym.len == 0 || sym.len > fsstMaxSymLen {
		return false
	}
	v := sym.val & fsstMask(sym.len)
	code := uint8(t.count)
	t.vals[code] = v
	t.lens[code] = sym.len
	t.next[code] = fsstEscapeCode
	first := byte(v)
	if sym.len > t.maxByFirst[first] {
		t.maxByFirst[first] = sym.len
	}
	switch sym.len {
	case 1:
		t.short1[first] = code
	case 2:
		t.short2[uint16(v)] = code
	default:
		h := fsstHash3(v)
		t.next[code] = t.hash[h]
		t.hash[h] = code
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
	ml := int(t.maxByFirst[first])
	if ml == 0 {
		return fsstEscapeCode, 1
	}
	if ml > rem {
		ml = rem
	}
	if ml >= 3 {
		word := loadUpTo8(src)
		h := fsstHash3(word)
		bestCode := uint8(fsstEscapeCode)
		bestLen := 0
		for c := t.hash[h]; c != fsstEscapeCode; c = t.next[c] {
			l := int(t.lens[c])
			if l > rem || l <= bestLen {
				continue
			}
			if (word & fsstMask(uint8(l))) == t.vals[c] {
				bestCode = c
				bestLen = l
				if l == ml {
					return bestCode, bestLen
				}
			}
		}
		if bestCode != fsstEscapeCode {
			return bestCode, bestLen
		}
	}
	if ml >= 2 && rem >= 2 {
		if c := t.short2[binary.LittleEndian.Uint16(src)]; c != fsstEscapeCode {
			return c, 2
		}
	}
	if c := t.short1[first]; c != fsstEscapeCode {
		return c, 1
	}
	return fsstEscapeCode, 1
}

func (t *fsstTable) encodeRow(dst, src []byte) []byte {
	i := 0
	for i < len(src) {
		code, n := t.findLongest(src[i:])
		if code == fsstEscapeCode {
			dst = append(dst, fsstEscapeCode, src[i])
			i++
		} else {
			dst = append(dst, code)
			i += n
		}
	}
	return dst
}

func buildFSSTSample(rows [][]byte) [][]byte {
	total := 0
	for _, r := range rows {
		total += len(r)
	}
	if total <= fsstSampleCap {
		return rows
	}
	sample := make([][]byte, 0, min(len(rows), 512))
	step := max(1, len(rows)/512)
	used := 0
	for i := 0; i < len(rows) && used < fsstSampleCap; i += step {
		r := rows[i]
		if len(r) == 0 {
			continue
		}
		if len(r) > 512 {
			r = r[:512]
		}
		sample = append(sample, r)
		used += len(r)
	}
	return sample
}

type fsstCand struct {
	sym  fsstSymbol
	gain uint64
}

func trainFSST(sample [][]byte) *fsstTable {
	table := new(fsstTable)
	table.reset()
	// Seed single-byte counts for generation 0.
	var byteCount [256]uint32
	for _, r := range sample {
		for _, b := range r {
			byteCount[b]++
		}
	}
	type bEntry struct {
		b byte
		c uint32
	}
	var bytesList []bEntry
	for b, c := range byteCount {
		if c > 0 {
			bytesList = append(bytesList, bEntry{byte(b), c})
		}
	}
	sort.Slice(bytesList, func(i, j int) bool {
		if bytesList[i].c != bytesList[j].c {
			return bytesList[i].c > bytesList[j].c
		}
		return bytesList[i].b < bytesList[j].b
	})
	for _, e := range bytesList {
		if table.count >= fsstMaxSymbols {
			break
		}
		table.add(fsstSymbol{val: uint64(e.b), len: 1})
	}

	// Iterative training: compress sample with current table, count single
	// symbols and adjacent pairs (concatenated up to 8 bytes), pick top 255
	// by gain = count * len.
	for gen := range fsstGenerations {
		var singleCount [256]uint32
		pairCount := make(map[fsstSymbol]uint32, 1024)
		for _, r := range sample {
			i := 0
			prevSym := fsstSymbol{}
			for i < len(r) {
				code, n := table.findLongest(r[i:])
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
					merged := fsstSymbol{
						val: prevSym.val | (curSym.val << (uint(prevSym.len) * 8)),
						len: prevSym.len + curSym.len,
					}
					pairCount[merged]++
				}
				prevSym = curSym
			}
		}

		// Merge candidates, deduplicating symbols.
		candsMap := make(map[fsstSymbol]uint64, len(pairCount)+table.count)
		// Slightly discount old 1-byte symbols in early generations so longer
		// combinations win slots quickly.
		for code := range table.count {
			cnt := uint64(singleCount[code])
			if cnt == 0 {
				continue
			}
			sym := fsstSymbol{val: table.vals[code], len: table.lens[code]}
			gain := cnt * uint64(sym.len)
			if gen < fsstGenerations-1 && sym.len == 1 {
				// Keep frequent single bytes alive, but boost gain slightly less.
				gain = cnt
			}
			if gain > candsMap[sym] {
				candsMap[sym] = gain
			}
		}
		for sym, cnt := range pairCount {
			if cnt < 2 {
				continue
			}
			gain := uint64(cnt) * uint64(sym.len)
			if gain > candsMap[sym] {
				candsMap[sym] = gain
			}
		}
		cands := make([]fsstCand, 0, len(candsMap))
		for sym, gain := range candsMap {
			cands = append(cands, fsstCand{sym: sym, gain: gain})
		}
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].gain != cands[j].gain {
				return cands[i].gain > cands[j].gain
			}
			if cands[i].sym.len != cands[j].sym.len {
				return cands[i].sym.len > cands[j].sym.len
			}
			return cands[i].sym.val < cands[j].sym.val
		})

		next := new(fsstTable)
		next.reset()
		for _, c := range cands {
			if next.count >= fsstMaxSymbols {
				break
			}
			next.add(c.sym)
		}
		// Add single bytes back into any remaining slots (up to 255).
		for _, e := range bytesList {
			if next.count >= fsstMaxSymbols {
				break
			}
			if next.short1[e.b] == fsstEscapeCode {
				next.add(fsstSymbol{val: uint64(e.b), len: 1})
			}
		}
		table = next
	}
	return table
}
