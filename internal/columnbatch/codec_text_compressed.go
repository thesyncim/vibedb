package columnbatch

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"strconv"
	"unicode"
	"unicode/utf8"
)

const (
	fsstMaxSymbols    = 255
	fsstEscape        = 0xFF
	fsstMaxSymLen     = 8
	fsstTrainBytes    = 16384
	fsstRounds        = 5
	fsstPairTabSz     = 4096 // power of 2 for bigram counting during training
	fsstPairTabMsk    = fsstPairTabSz - 1
	fsstMiniBlockRows = 64
	fsstBloomBytes    = 32 // 256-bit ASCII case-folded trigram bitmask per 64-row mini-block (0.5 B/row)

	tplMaxTemplates = 16
	tplMaxSlots     = 16
	tplMaxSamples   = 64
	tplSlotInt64    = uint8(1)
	tplSlotBytes    = uint8(2)
)

func foldTrigramBit(b0, b1, b2 byte) uint8 {
	k := uint32(toLowerASCII(b0)) | (uint32(toLowerASCII(b1)) << 8) | (uint32(toLowerASCII(b2)) << 16)
	k *= 0x9e3779b1
	return uint8(k >> 24)
}

func foldsToASCII(r rune) bool {
	if r < 0x80 {
		return false
	}
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		if f < 0x80 {
			return true
		}
	}
	return false
}

// addRowToTrigramBloom sets all ASCII case-folded trigram bits from row into bloom
// and returns true if row contains any non-ASCII rune that folds to ASCII under
// Unicode SimpleFold (e.g. U+017F 'ſ', U+212A 'K').
func addRowToTrigramBloom(row []byte, bloom *[4]uint64) bool {
	hasFold := false
	var l0, l1 byte
	runLen := 0
	for i, b := range row {
		if b >= 0x80 {
			runLen = 0
			if !hasFold {
				r, _ := utf8.DecodeRune(row[i:])
				if foldsToASCII(r) {
					hasFold = true
				}
			}
			continue
		}
		lb := toLowerASCII(b)
		if runLen >= 2 {
			k := (uint32(l0) | (uint32(l1) << 8) | (uint32(lb) << 16)) * 0x9e3779b1
			bit := uint8(k >> 24)
			bloom[bit>>6] |= uint64(1) << (bit & 63)
		} else {
			runLen++
		}
		l0 = l1
		l1 = lb
	}
	return hasFold
}

// extractLikeTrigramBloom extracts all contiguous ASCII literal runs of length >= 3
// from a SQL LIKE pattern (honoring '%', '_', and '\' escapes) and returns the
// required 256-bit case-folded trigram mask plus whether any trigram was added.
func extractLikeTrigramBloom(pat string) (q [4]uint64, hasAny bool) {
	var r0, r1 byte
	runLen := 0
	for i := 0; i < len(pat); i++ {
		c := pat[i]
		if c == '%' || c == '_' {
			runLen = 0
			continue
		}
		if c == '\\' {
			if i+1 < len(pat) {
				i++
				c = pat[i]
			}
		}
		if c >= 0x80 {
			runLen = 0
			continue
		}
		switch runLen {
		case 0:
			r0 = c
			runLen = 1
		case 1:
			r1 = c
			runLen = 2
		default:
			bit := foldTrigramBit(r0, r1, c)
			q[bit>>6] |= uint64(1) << (bit & 63)
			hasAny = true
			r0 = r1
			r1 = c
		}
	}
	return q, hasAny
}

// fsstTable is a pure-Go, bounds-safe Fast Static Symbol Table (NO unsafe).
type fsstTable struct {
	count  int
	syms   [fsstMaxSymbols][fsstMaxSymLen]byte
	lens   [fsstMaxSymbols]uint8
	bStart [256]uint16 // first symbol index with leading byte b
	bLen   [256]uint16 // number of symbols with leading byte b (sorted longest-first)
	order  [fsstMaxSymbols]uint8
	words  [fsstMaxSymbols]fsstWord // the symbols in that order
}

// fsstWord is a symbol as the little-endian word that begins with it.
type fsstWord struct {
	val, mask uint64
	len       uint8
}

// fsstPairEntry tracks bigram frequency during training.
type fsstPairEntry struct {
	a    uint16
	b    uint16
	cnt  uint32
	used uint8
}

// fsstCandidate represents a candidate symbol during table selection.
type fsstCandidate struct {
	data [fsstMaxSymLen]byte
	len  uint8
	gain uint32
}

// fsstEncoderScratch holds reusable training buffers on StripeEncoder.
type fsstEncoderScratch struct {
	sample   []byte
	sampleOf []uint32 // row ends within sample
	pairs    [fsstPairTabSz]fsstPairEntry
	pairUsed [fsstPairTabSz]uint16
	pairCnt  int
	symFreq  [fsstMaxSymbols + 1]uint32
	escFreq  [256]uint32
	cands    []fsstCandidate
	table    fsstTable
	outBuf   []byte
	offsets  []uint32
	stream   []byte
	blooms   [][4]uint64
	foldBits []uint64
}

func (f *fsstTable) rebuildIndex() {
	var counts [256]uint16
	for c := 0; c < f.count; c++ {
		if f.lens[c] > 0 {
			counts[f.syms[c][0]]++
		}
	}
	var pos uint16
	for b := 0; b < 256; b++ {
		f.bStart[b] = pos
		f.bLen[b] = counts[b]
		pos += counts[b]
	}
	var cur [256]uint16
	copy(cur[:], f.bStart[:])
	for c := 0; c < f.count; c++ {
		if f.lens[c] > 0 {
			b := f.syms[c][0]
			f.order[cur[b]] = uint8(c)
			cur[b]++
		}
	}
	// Insertion sort each bucket by descending symbol length (greedy longest match).
	for b := 0; b < 256; b++ {
		start := int(f.bStart[b])
		end := start + int(f.bLen[b])
		for i := start + 1; i < end; i++ {
			key := f.order[i]
			keyLen := f.lens[key]
			j := i - 1
			for j >= start && f.lens[f.order[j]] < keyLen {
				f.order[j+1] = f.order[j]
				j--
			}
			f.order[j+1] = key
		}
	}
	for i := range pos {
		c := f.order[i]
		l := f.lens[c]
		f.words[i] = fsstWord{
			val:  binary.LittleEndian.Uint64(f.syms[c][:]) & (^uint64(0) >> (64 - 8*uint(l))),
			mask: ^uint64(0) >> (64 - 8*uint(l)),
			len:  l,
		}
	}
}

// findLongest returns the longest symbol that s, which is not empty, begins
// with, or 0, 0, false.
func (f *fsstTable) findLongest(s []byte) (code uint8, symLen int, ok bool) {
	var w uint64
	if len(s) >= 8 {
		w = binary.LittleEndian.Uint64(s)
	} else {
		for i, b := range s {
			w |= uint64(b) << (8 * uint(i))
		}
	}
	start := int(f.bStart[s[0]])
	words := f.words[start : start+int(f.bLen[s[0]])]
	for i := range words {
		if e := &words[i]; (w^e.val)&e.mask == 0 && int(e.len) <= len(s) {
			return f.order[start+i], int(e.len), true
		}
	}
	return 0, 0, false
}

func (f *fsstTable) encodeInto(dst []byte, s []byte) []byte {
	i := 0
	n := len(s)
	for i < n {
		if code, l, ok := f.findLongest(s[i:]); ok {
			dst = append(dst, code)
			i += l
		} else {
			dst = append(dst, fsstEscape, s[i])
			i++
		}
	}
	return dst
}

// train selects the symbols for col from a sample. It reports false when they
// would not bring the text below limit bytes.
func (s *fsstEncoderScratch) train(col *Column, rows, limit int) bool {
	// Collect up to fsstTrainBytes evenly sampled non-null rows.
	s.sample = s.sample[:0]
	s.sampleOf = s.sampleOf[:0]
	s.sampleOf = append(s.sampleOf, 0)
	hasNulls := col.hasNulls
	nulls := col.Nulls
	refs := col.Refs[:rows]
	arena := col.Arena
	step := 1
	if rows > 512 {
		step = rows / 256
	}
	for i := 0; i < rows && len(s.sample) < fsstTrainBytes; i += step {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		ref := refs[i]
		off, l := int(ref>>refOffBits), int(ref&refLenMask)
		if l == 0 {
			continue
		}
		take := l
		if len(s.sample)+take > fsstTrainBytes {
			take = fsstTrainBytes - len(s.sample)
		}
		s.sample = append(s.sample, arena[off:off+take]...)
		s.sampleOf = append(s.sampleOf, uint32(len(s.sample)))
	}
	if len(s.sample) == 0 {
		s.table.count = 0
		s.table.rebuildIndex()
		return false
	}
	total := 0
	for i, ref := range refs {
		if !hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
			total += int(ref & refLenMask)
		}
	}

	// Round 0: seed with most frequent single bytes (up to 255).
	clear(s.escFreq[:])
	for _, b := range s.sample {
		s.escFreq[b]++
	}
	cands := s.cands[:0]
	for b := 0; b < 256; b++ {
		if s.escFreq[b] > 0 {
			var c fsstCandidate
			c.data[0] = byte(b)
			c.len = 1
			c.gain = s.escFreq[b]
			cands = append(cands, c)
		}
	}
	s.cands = cands
	heapCandidatesByGain(cands)
	s.table.count = min(len(cands), fsstMaxSymbols)
	for i, left := 0, cands; i < s.table.count; i++ {
		var c fsstCandidate
		c, left = popCandidate(left)
		s.table.syms[i], s.table.lens[i] = c.data, c.len
	}
	s.table.rebuildIndex()

	// Iterative compression + pair-merge rounds.
	for round := 0; round < fsstRounds; round++ {
		clear(s.symFreq[:])
		clear(s.escFreq[:])
		for k := 0; k < s.pairCnt; k++ {
			s.pairs[s.pairUsed[k]].used = 0
			s.pairs[s.pairUsed[k]].cnt = 0
		}
		s.pairCnt = 0
		size := 0 // of the sample with the symbols so far

		for r := 1; r < len(s.sampleOf); r++ {
			row := s.sample[s.sampleOf[r-1]:s.sampleOf[r]]
			i := 0
			prevSym := uint16(0xFFFF)
			for i < len(row) {
				var curSym uint16
				if code, l, ok := s.table.findLongest(row[i:]); ok {
					curSym = uint16(code)
					s.symFreq[code]++
					size++
					i += l
				} else {
					curSym = 256 + uint16(row[i])
					s.escFreq[row[i]]++
					size += 2
					i++
				}
				if prevSym != 0xFFFF {
					s.countPair(prevSym, curSym)
				}
				prevSym = curSym
			}
		}

		// Symbols grow from pairs. When the first pairs save less than an
		// eighth of the sample they were picked for, the text is close to
		// random: they save half as much of the rest, and longer symbols are
		// rarer still. The last round changes the size only a little.
		if round == 1 && size > len(s.sample)-len(s.sample)/8 {
			return false
		}
		if whole := total * size / len(s.sample); round == fsstRounds-1 && whole-whole/8 > limit {
			return false
		}

		cands = cands[:0]
		// Keep existing symbols with non-zero frequency.
		for c := 0; c < s.table.count; c++ {
			freq := s.symFreq[c]
			if freq == 0 {
				continue
			}
			var cand fsstCandidate
			cand.data = s.table.syms[c]
			cand.len = s.table.lens[c]
			// Net savings: each occurrence replaces len bytes with 1 code byte.
			cand.gain = freq * uint32(cand.len)
			cands = append(cands, cand)
		}
		// Add escaped single bytes that occurred frequently.
		for b := 0; b < 256; b++ {
			if s.escFreq[b] > 0 {
				var cand fsstCandidate
				cand.data[0] = byte(b)
				cand.len = 1
				// Replacing an escape (2 bytes) with a 1-byte code saves 1 byte + avoids miss.
				cand.gain = s.escFreq[b]
				cands = append(cands, cand)
			}
		}
		// Add merged pairs.
		for k := 0; k < s.pairCnt; k++ {
			pe := s.pairs[s.pairUsed[k]]
			if pe.cnt < 2 {
				continue
			}
			var tmp [16]byte
			l1 := s.decodeSymBytes(pe.a, tmp[:])
			l2 := s.decodeSymBytes(pe.b, tmp[l1:])
			totalL := l1 + l2
			if totalL > fsstMaxSymLen || totalL <= 1 {
				continue
			}
			var cand fsstCandidate
			copy(cand.data[:totalL], tmp[:totalL])
			cand.len = uint8(totalL)
			cand.gain = pe.cnt * uint32(totalL)
			cands = append(cands, cand)
		}

		// Deduplicate and select top fsstMaxSymbols using a stack hash table.
		s.cands = cands
		heapCandidatesByGain(cands)
		s.table.count = 0
		var seen [512]uint16 // 1-based symbol index; 0 = empty
		for left := cands; len(left) != 0 && s.table.count < fsstMaxSymbols; {
			var cand fsstCandidate
			cand, left = popCandidate(left)
			key := binary.LittleEndian.Uint64(cand.data[:])
			slot := int(((key ^ (uint64(cand.len) * 0x9e3779b185ebca87)) * 0xbf58476d1ce4e5b9) >> 55)
			dup := false
			for {
				v := seen[slot]
				if v == 0 {
					break
				}
				j := int(v - 1)
				if s.table.lens[j] == cand.len && s.table.syms[j] == cand.data {
					dup = true
					break
				}
				slot = (slot + 1) & 511
			}
			if dup {
				continue
			}
			idx := s.table.count
			seen[slot] = uint16(idx + 1)
			s.table.syms[idx] = cand.data
			s.table.lens[idx] = cand.len
			s.table.count++
		}
		s.table.rebuildIndex()
	}
	return true
}

func (s *fsstEncoderScratch) decodeSymBytes(sym uint16, dst []byte) int {
	if sym < 256 {
		l := int(s.table.lens[sym])
		copy(dst[:l], s.table.syms[sym][:l])
		return l
	}
	dst[0] = byte(sym - 256)
	return 1
}

func (s *fsstEncoderScratch) countPair(a, b uint16) {
	h := (uint32(a)*2654435761 ^ uint32(b)*40503) & fsstPairTabMsk
	for probe := 0; probe < 16; probe++ {
		idx := (int(h) + probe) & fsstPairTabMsk
		pe := &s.pairs[idx]
		if pe.used == 0 {
			pe.a = a
			pe.b = b
			pe.cnt = 1
			pe.used = 1
			s.pairUsed[s.pairCnt] = uint16(idx)
			s.pairCnt++
			return
		}
		if pe.a == a && pe.b == b {
			pe.cnt++
			return
		}
	}
}

// better orders candidates by descending gain, then by descending length.
func (c *fsstCandidate) better(than *fsstCandidate) bool {
	if c.gain != than.gain {
		return c.gain > than.gain
	}
	return c.len > than.len
}

// heapCandidatesByGain arranges cands for popCandidate.
func heapCandidatesByGain(cands []fsstCandidate) {
	for i := len(cands)/2 - 1; i >= 0; i-- {
		siftCandidate(cands, i)
	}
}

// popCandidate returns the best of cands, and the others.
func popCandidate(cands []fsstCandidate) (fsstCandidate, []fsstCandidate) {
	best, last := cands[0], len(cands)-1
	cands[0] = cands[last]
	cands = cands[:last]
	siftCandidate(cands, 0)
	return best, cands
}

func siftCandidate(cands []fsstCandidate, at int) {
	for {
		child := 2*at + 1
		if child >= len(cands) {
			return
		}
		if child+1 < len(cands) && cands[child+1].better(&cands[child]) {
			child++
		}
		if !cands[child].better(&cands[at]) {
			return
		}
		cands[at], cands[child] = cands[child], cands[at]
		at = child
	}
}

// tryEncodeFSST encodes a TypeBytes column with pure-Go FSST.
// Returns (encoded, true) when strictly smaller than sizeLimit.
func (e *StripeEncoder) tryEncodeFSST(col *Column, rows int, sizeLimit int) ([]byte, bool) {
	if rows < 4 || len(col.Refs) < rows || len(col.Arena) < 64 {
		return nil, false
	}
	if e.fsst == nil {
		e.fsst = &fsstEncoderScratch{}
	}
	fs := e.fsst
	if !fs.train(col, rows, sizeLimit) {
		return nil, false
	}

	// Calculate symbol table + inline 64-row mini-block trigram bloom overhead.
	symTotalBytes := 0
	for c := 0; c < fs.table.count; c++ {
		symTotalBytes += int(fs.table.lens[c])
	}
	numBlocks := (rows + fsstMiniBlockRows - 1) / fsstMiniBlockRows
	foldWords := NullWords(numBlocks)
	hdrOverhead := 1 + fs.table.count + symTotalBytes + foldWords*8 + numBlocks*fsstBloomBytes + (rows+1)*4 + 4
	if hdrOverhead >= sizeLimit {
		return nil, false
	}

	if cap(fs.offsets) < rows+1 {
		fs.offsets = make([]uint32, rows+1)
	} else {
		fs.offsets = fs.offsets[:rows+1]
	}
	if cap(fs.blooms) < numBlocks {
		fs.blooms = make([][4]uint64, numBlocks)
	} else {
		fs.blooms = fs.blooms[:numBlocks]
		clear(fs.blooms)
	}
	if cap(fs.foldBits) < foldWords {
		fs.foldBits = make([]uint64, foldWords)
	} else {
		fs.foldBits = fs.foldBits[:foldWords]
		clear(fs.foldBits)
	}
	fs.stream = fs.stream[:0]
	fs.offsets[0] = 0
	maxStream := sizeLimit - hdrOverhead

	hasNulls := col.hasNulls
	nulls := col.Nulls
	refs := col.Refs[:rows]
	arena := col.Arena
	for i := 0; i < rows; i++ {
		if !hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
			ref := refs[i]
			off, l := int(ref>>refOffBits), int(ref&refLenMask)
			if l > 0 {
				row := arena[off : off+l]
				bi := i >> 6
				if addRowToTrigramBloom(row, &fs.blooms[bi]) {
					fs.foldBits[bi>>6] |= uint64(1) << (uint(bi) & 63)
				}
				fs.stream = fs.table.encodeInto(fs.stream, row)
			}
		}
		if len(fs.stream) >= maxStream {
			return nil, false
		}
		fs.offsets[i+1] = uint32(len(fs.stream))
	}

	totalSize := hdrOverhead + len(fs.stream)
	if totalSize >= sizeLimit {
		return nil, false
	}

	out := fs.outBuf[:0]
	if cap(out) < totalSize {
		out = make([]byte, totalSize)
	} else {
		out = out[:totalSize]
	}
	pos := 0
	out[pos] = uint8(fs.table.count)
	pos++
	for c := 0; c < fs.table.count; c++ {
		out[pos] = fs.table.lens[c]
		pos++
	}
	for c := 0; c < fs.table.count; c++ {
		l := int(fs.table.lens[c])
		pos += copy(out[pos:pos+l], fs.table.syms[c][:l])
	}
	for w := 0; w < foldWords; w++ {
		binary.LittleEndian.PutUint64(out[pos:pos+8], fs.foldBits[w])
		pos += 8
	}
	for b := 0; b < numBlocks; b++ {
		bl := &fs.blooms[b]
		binary.LittleEndian.PutUint64(out[pos:pos+8], bl[0])
		binary.LittleEndian.PutUint64(out[pos+8:pos+16], bl[1])
		binary.LittleEndian.PutUint64(out[pos+16:pos+24], bl[2])
		binary.LittleEndian.PutUint64(out[pos+24:pos+32], bl[3])
		pos += fsstBloomBytes
	}
	for i := 0; i <= rows; i++ {
		binary.LittleEndian.PutUint32(out[pos:pos+4], fs.offsets[i])
		pos += 4
	}
	binary.LittleEndian.PutUint32(out[pos:pos+4], uint32(len(fs.stream)))
	pos += 4
	copy(out[pos:], fs.stream)
	fs.outBuf = out
	return fs.outBuf, true
}

// fsstView provides zero-allocation, pure-Go bounds-safe access to a validated EncFSST payload.
type fsstView struct {
	symCount  int
	symLens   []byte
	symOffs   [fsstMaxSymbols]uint16
	symData   []byte
	numBlocks int
	foldBits  []byte // NullWords(numBlocks) * 8 bytes LE
	blooms    []byte // numBlocks * 32 bytes LE
	offsets   []byte // (rows+1) * 4 bytes LE
	stream    []byte
	rows      int
}

func (v *fsstView) blockHasFoldToASCII(b int) bool {
	word := binary.LittleEndian.Uint64(v.foldBits[(b>>6)*8 : (b>>6)*8+8])
	return (word>>(uint(b)&63))&1 != 0
}

func (v *fsstView) blockMatchesBloom(b int, q *[4]uint64) bool {
	off := b * fsstBloomBytes
	bl := v.blooms[off : off+fsstBloomBytes]
	return (binary.LittleEndian.Uint64(bl[0:8])&q[0]) == q[0] &&
		(binary.LittleEndian.Uint64(bl[8:16])&q[1]) == q[1] &&
		(binary.LittleEndian.Uint64(bl[16:24])&q[2]) == q[2] &&
		(binary.LittleEndian.Uint64(bl[24:32])&q[3]) == q[3]
}

func parseFSSTMeta(data []byte, rows int) (fsstView, error) {
	var v fsstView
	if rows <= 0 || len(data) < 1 {
		return v, ErrCorruptStream
	}
	symCount := int(data[0])
	if symCount > fsstMaxSymbols {
		return v, ErrCorruptStream
	}
	pos := 1
	if pos+symCount > len(data) {
		return v, ErrCorruptStream
	}
	v.symCount = symCount
	v.symLens = data[pos : pos+symCount]
	pos += symCount
	symTotal := 0
	for c := 0; c < symCount; c++ {
		l := int(v.symLens[c])
		if l == 0 || l > fsstMaxSymLen {
			return v, ErrCorruptStream
		}
		v.symOffs[c] = uint16(symTotal)
		symTotal += l
	}
	if pos+symTotal > len(data) {
		return v, ErrCorruptStream
	}
	v.symData = data[pos : pos+symTotal]
	pos += symTotal

	numBlocks := (rows + fsstMiniBlockRows - 1) / fsstMiniBlockRows
	foldWords := NullWords(numBlocks)
	foldBytes := uint64(foldWords) * 8
	bloomBytes := uint64(numBlocks) * fsstBloomBytes
	offsBytes := uint64(rows+1) * 4
	if uint64(pos)+foldBytes+bloomBytes+offsBytes+4 > uint64(len(data)) {
		return v, ErrCorruptStream
	}
	v.numBlocks = numBlocks
	v.foldBits = data[pos : pos+int(foldBytes)]
	pos += int(foldBytes)
	if rem := numBlocks & 63; rem != 0 {
		last := binary.LittleEndian.Uint64(v.foldBits[(foldWords-1)*8 : foldWords*8])
		if last&^((uint64(1)<<uint(rem))-1) != 0 {
			return v, ErrCorruptStream
		}
	}
	v.blooms = data[pos : pos+int(bloomBytes)]
	pos += int(bloomBytes)
	v.offsets = data[pos : pos+int(offsBytes)]
	pos += int(offsBytes)
	streamLenU32 := binary.LittleEndian.Uint32(data[pos : pos+4])
	pos += 4
	if uint64(pos)+uint64(streamLenU32) != uint64(len(data)) {
		return v, ErrCorruptStream
	}
	v.stream = data[pos:]
	v.rows = rows

	firstOff := binary.LittleEndian.Uint32(v.offsets[0:4])
	if firstOff != 0 {
		return v, ErrCorruptStream
	}
	lastOff := binary.LittleEndian.Uint32(v.offsets[rows*4 : rows*4+4])
	if lastOff != streamLenU32 {
		return v, ErrCorruptStream
	}
	prev := uint32(0)
	for i := 1; i <= rows; i++ {
		cur := binary.LittleEndian.Uint32(v.offsets[i*4 : i*4+4])
		if cur < prev || cur > streamLenU32 {
			return v, ErrCorruptStream
		}
		prev = cur
	}
	return v, nil
}

func (v *fsstView) symBytes(code uint8) []byte {
	off := int(v.symOffs[code])
	l := int(v.symLens[code])
	return v.symData[off : off+l]
}

func (v *fsstView) rowCodes(row int) []byte {
	start := binary.LittleEndian.Uint32(v.offsets[row*4 : row*4+4])
	end := binary.LittleEndian.Uint32(v.offsets[(row+1)*4 : (row+1)*4+4])
	return v.stream[start:end]
}

func (v *fsstView) decodeRowInto(dst []byte, row int) ([]byte, error) {
	codes := v.rowCodes(row)
	for p := 0; p < len(codes); p++ {
		c := codes[p]
		if c == fsstEscape {
			p++
			if p >= len(codes) {
				return dst, ErrCorruptStream
			}
			dst = append(dst, codes[p])
			continue
		}
		if int(c) >= v.symCount {
			return dst, ErrCorruptStream
		}
		dst = append(dst, v.symBytes(c)...)
		if len(dst) > stripeMaxArenaSize {
			return dst, ErrBoundsExceeded
		}
	}
	return dst, nil
}

func decodeFSSTColumn(col *Column, rows int, data []byte) error {
	v, err := parseFSSTMeta(data, rows)
	if err != nil {
		return err
	}
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]
	col.resizeRefs(rows)
	arena := col.Arena[:0]
	totalLen := uint64(0)
	for i := 0; i < rows; i++ {
		start := len(arena)
		if col.IsNull(i) {
			// Still validate code stream integrity for null rows.
			codes := v.rowCodes(i)
			for p := 0; p < len(codes); p++ {
				c := codes[p]
				if c == fsstEscape {
					p++
					if p >= len(codes) {
						return ErrCorruptStream
					}
				} else if int(c) >= v.symCount {
					return ErrCorruptStream
				}
			}
			col.Refs[i] = 0
			continue
		}
		codes := v.rowCodes(i)
		for p := 0; p < len(codes); p++ {
			c := codes[p]
			if c == fsstEscape {
				p++
				if p >= len(codes) {
					return ErrCorruptStream
				}
				totalLen++
				if totalLen > stripeMaxArenaSize {
					return ErrBoundsExceeded
				}
				arena = append(arena, codes[p])
				continue
			}
			if int(c) >= v.symCount {
				return ErrCorruptStream
			}
			sb := v.symBytes(c)
			totalLen += uint64(len(sb))
			if totalLen > stripeMaxArenaSize {
				return ErrBoundsExceeded
			}
			arena = append(arena, sb...)
		}
		cellLen := len(arena) - start
		if cellLen > MaxCellLen {
			return ErrBoundsExceeded
		}
		col.Refs[i] = PackRef(start, cellLen)
	}
	col.Arena = arena
	return nil
}

func decodeFSSTRow(col *Column, rows, rowIdx int, data []byte) error {
	v, err := parseFSSTMeta(data, rows)
	if err != nil {
		return err
	}
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]
	arena, err := v.decodeRowInto(col.Arena[:0], rowIdx)
	if err != nil {
		return err
	}
	if len(arena) > MaxCellLen {
		return ErrBoundsExceeded
	}
	col.Arena = arena
	col.resizeRefs(1)
	col.Refs[0] = PackRef(0, len(arena))
	col.Rows = 1
	return nil
}

// ---------- EncTemplate: structural log/URL framing + typed slot sub-stripes ----------

func isTplDelim(b byte) bool {
	switch b {
	case ' ', '=', ':', '/', '?', '&', ',', ';', '"', '\'', '[', ']', '(', ')', '{', '}', '\t', '\n', '\r':
		return true
	default:
		return false
	}
}

func isASCIIHexOrDash(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F') || b == '-'
}

func isCanonicalNonNegInt64(s []byte) (int64, bool) {
	if len(s) == 0 || len(s) > 19 {
		return 0, false
	}
	if len(s) > 1 && s[0] == '0' {
		return 0, false
	}
	var v uint64
	for _, b := range s {
		if b < '0' || b > '9' {
			return 0, false
		}
		d := uint64(b - '0')
		if v > (uint64(9223372036854775807)-d)/10 {
			return 0, false
		}
		v = v*10 + d
	}
	return int64(v), true
}

func isIPv4Token(s []byte) bool {
	if len(s) < 7 || len(s) > 15 {
		return false
	}
	dots := 0
	octVal := 0
	octLen := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b == '.' {
			if octLen == 0 || dots == 3 {
				return false
			}
			dots++
			octVal = 0
			octLen = 0
			continue
		}
		if b < '0' || b > '9' {
			return false
		}
		if octLen == 1 && octVal == 0 {
			return false
		}
		octVal = octVal*10 + int(b-'0')
		if octVal > 255 {
			return false
		}
		octLen++
	}
	return dots == 3 && octLen > 0
}

func isUUIDToken(tok []byte) bool {
	if len(tok) != 36 {
		return false
	}
	if tok[8] != '-' || tok[13] != '-' || tok[18] != '-' || tok[23] != '-' {
		return false
	}
	for _, b := range tok {
		if !isASCIIHexOrDash(b) {
			return false
		}
	}
	return true
}

func isTplVariableToken(tok []byte) bool {
	if len(tok) == 0 {
		return false
	}
	for _, b := range tok {
		if b >= '0' && b <= '9' {
			return true
		}
	}
	if isUUIDToken(tok) || isIPv4Token(tok) {
		return true
	}
	return false
}

// extractTemplateParts splits s into alternating static literal parts (len = numSlots+1)
// with variable tokens replaced by slots. Returns (parts, numSlots, ok).
type tplPattern struct {
	numSlots int
	parts    [tplMaxSlots + 1][]byte
	count    int
	hash     uint64
	backing  []byte
}

func extractTemplateSkeleton(s []byte, backing []byte) (tpl tplPattern, outBacking []byte, ok bool) {
	if len(s) < 8 {
		return tpl, backing, false
	}
	outBacking = backing[:0]
	var partStart [tplMaxSlots + 1]int
	var partLen [tplMaxSlots + 1]int
	curPart := 0
	partStart[0] = 0
	slots := 0
	staticBytes := 0

	i := 0
	n := len(s)
	for i < n {
		// Copy delimiters verbatim into current static part.
		if isTplDelim(s[i]) {
			outBacking = append(outBacking, s[i])
			partLen[curPart]++
			staticBytes++
			i++
			continue
		}
		// Scan non-delimiter token.
		tokStart := i
		for i < n && !isTplDelim(s[i]) {
			i++
		}
		tok := s[tokStart:i]
		// Check for embedded trailing numeric suffix after '-' (e.g., "segment-000123", "req-42").
		if isTplVariableToken(tok) && slots < tplMaxSlots {
			// Preserve static prefix ending in '-' or '_' if present!
			splitAt := -1
			for j := len(tok) - 1; j > 0; j-- {
				if tok[j] == '-' || tok[j] == '_' {
					prefix := tok[:j+1]
					if !isTplVariableToken(prefix) {
						splitAt = j + 1
						break
					}
				}
			}
			if splitAt > 0 {
				outBacking = append(outBacking, tok[:splitAt]...)
				partLen[curPart] += splitAt
				staticBytes += splitAt
			}
			// End current static part and start a new one after this slot.
			slots++
			curPart++
			partStart[curPart] = len(outBacking)
			partLen[curPart] = 0
			continue
		}
		outBacking = append(outBacking, tok...)
		partLen[curPart] += len(tok)
		staticBytes += len(tok)
	}
	if slots == 0 || staticBytes < 4 || slots > tplMaxSlots {
		return tpl, outBacking, false
	}
	tpl.numSlots = slots
	tpl.backing = outBacking
	var h uint64 = 14695981039346656037
	for p := 0; p <= slots; p++ {
		pb := outBacking[partStart[p] : partStart[p]+partLen[p]]
		tpl.parts[p] = pb
		h = bits.RotateLeft64(h^uint64(len(pb)), 7) * 1099511628211
		h = bits.RotateLeft64(h^CanonicalHash64(pb), 13) * 1099511628211
	}
	tpl.hash = h
	return tpl, outBacking, true
}

func (t *tplPattern) equal(o *tplPattern) bool {
	if t.numSlots != o.numSlots || t.hash != o.hash {
		return false
	}
	for p := 0; p <= t.numSlots; p++ {
		if !bytes.Equal(t.parts[p], o.parts[p]) {
			return false
		}
	}
	return true
}

// matchTemplate checks whether row matches t and extracts its slot byte slices into slotOut.
func (t *tplPattern) match(row []byte, slotOut [][]byte) bool {
	k := t.numSlots
	p0 := t.parts[0]
	if !bytes.HasPrefix(row, p0) {
		return false
	}
	pos := len(p0)
	pk := t.parts[k]
	if !bytes.HasSuffix(row[pos:], pk) {
		return false
	}
	end := len(row) - len(pk)
	if pos > end {
		return false
	}
	for s := 0; s < k-1; s++ {
		sep := t.parts[s+1]
		if len(sep) == 0 {
			slotOut[s] = row[pos:pos]
			continue
		}
		idx := bytes.Index(row[pos:end], sep)
		if idx < 0 {
			return false
		}
		slotOut[s] = row[pos : pos+idx]
		pos += idx + len(sep)
	}
	slotOut[k-1] = row[pos:end]
	return true
}

// tplEncoderScratch owns reusable buffers for zero-alloc warm EncTemplate encoding.
type tplEncoderScratch struct {
	sampleBacking []byte
	tplIDs        []uint32
	tplRowLists   [tplMaxTemplates][]int
	residualList  []int
	buf           []byte
	slotI64       []int64
	slotCol       Column
	iCol          Column
	resCol        Column
	subEnc        StripeEncoder
}

func (e *StripeEncoder) tryEncodeTemplate(col *Column, rows int, sizeLimit int) ([]byte, bool, error) {
	if rows < 8 || len(col.Refs) < rows || len(col.Arena) < 64 {
		return nil, false, nil
	}
	if e.tpl == nil {
		e.tpl = &tplEncoderScratch{}
	}
	ts := e.tpl
	refs := col.Refs[:rows]
	arena := col.Arena
	hasNulls := col.hasNulls
	nulls := col.Nulls

	// Sample up to tplMaxSamples non-null rows to discover dominant templates.
	step := rows / tplMaxSamples
	if step < 1 {
		step = 1
	}
	var templates [tplMaxTemplates]tplPattern
	numTemplates, repeats := 0, false
	sampleBacking := ts.sampleBacking[:0]
	var tmpBack [1024]byte

	for i := 0; i < rows; i += step {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		ref := refs[i]
		off, l := int(ref>>refOffBits), int(ref&refLenMask)
		if l == 0 || l > 4096 {
			continue
		}
		row := arena[off : off+l]
		var back []byte
		if l <= len(tmpBack) {
			back = tmpBack[:0]
		} else {
			back = make([]byte, 0, l)
		}
		cand, usedBack, ok := extractTemplateSkeleton(row, back)
		if !ok {
			continue
		}
		matched := false
		for t := 0; t < numTemplates; t++ {
			if templates[t].equal(&cand) {
				templates[t].count++
				matched, repeats = true, true
				break
			}
		}
		if !matched && numTemplates < tplMaxTemplates {
			// Copy part bytes into sampleBacking so they stay alive.
			var stored tplPattern
			stored.numSlots = cand.numSlots
			stored.hash = cand.hash
			stored.count = 1
			baseOff := len(sampleBacking)
			sampleBacking = append(sampleBacking, usedBack...)
			cur := baseOff
			for p := 0; p <= cand.numSlots; p++ {
				pl := len(cand.parts[p])
				stored.parts[p] = sampleBacking[cur : cur+pl]
				cur += pl
			}
			templates[numTemplates] = stored
			numTemplates++
			if numTemplates == tplMaxTemplates && !repeats {
				// Every row so far has its own pattern.
				ts.sampleBacking = sampleBacking
				return nil, false, nil
			}
		}
	}
	ts.sampleBacking = sampleBacking

	// Keep templates seen at least twice (sorted descending count).
	kept := 0
	for t := 0; t < numTemplates; t++ {
		if templates[t].count >= 2 {
			templates[kept] = templates[t]
			kept++
		}
	}
	numTemplates = kept
	if numTemplates == 0 {
		return nil, false, nil
	}
	for i := 1; i < numTemplates; i++ {
		key := templates[i]
		j := i - 1
		for j >= 0 && templates[j].count < key.count {
			templates[j+1] = templates[j]
			j--
		}
		templates[j+1] = key
	}

	// Assign every non-null row to the first matching template (or residual).
	var slotSlice [tplMaxSlots][]byte
	if cap(ts.tplIDs) < rows {
		ts.tplIDs = make([]uint32, rows)
	} else {
		ts.tplIDs = ts.tplIDs[:rows]
	}
	tplIDs := ts.tplIDs
	var tplRowCounts [tplMaxTemplates]int
	for t := 0; t < numTemplates; t++ {
		ts.tplRowLists[t] = ts.tplRowLists[t][:0]
	}
	ts.residualList = ts.residualList[:0]
	nonNullCount := 0

	for i := 0; i < rows; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			tplIDs[i] = 0
			continue
		}
		nonNullCount++
		ref := refs[i]
		off, l := int(ref>>refOffBits), int(ref&refLenMask)
		row := arena[off : off+l]
		assigned := -1
		for t := 0; t < numTemplates; t++ {
			if templates[t].match(row, slotSlice[:templates[t].numSlots]) {
				assigned = t
				break
			}
		}
		if assigned >= 0 {
			tplIDs[i] = uint32(assigned)
			tplRowCounts[assigned]++
			ts.tplRowLists[assigned] = append(ts.tplRowLists[assigned], i)
		} else {
			tplIDs[i] = uint32(numTemplates)
			ts.residualList = append(ts.residualList, i)
		}
	}

	if nonNullCount == 0 || len(ts.residualList)*2 > nonNullCount {
		return nil, false, nil
	}

	// Drop unused templates and compact IDs.
	active := 0
	for t := 0; t < numTemplates; t++ {
		if tplRowCounts[t] > 0 {
			templates[active] = templates[t]
			tplRowCounts[active] = tplRowCounts[t]
			ts.tplRowLists[active] = ts.tplRowLists[t]
			active++
		}
	}
	numTemplates = active
	if numTemplates == 0 {
		return nil, false, nil
	}
	hasResidual := len(ts.residualList) > 0
	// Populate exact final tplIDs directly from tplRowLists and residualList.
	clear(tplIDs)
	for t := 0; t < numTemplates; t++ {
		for _, r := range ts.tplRowLists[t] {
			tplIDs[r] = uint32(t)
		}
	}
	for _, r := range ts.residualList {
		tplIDs[r] = uint32(numTemplates)
	}

	maxID := numTemplates - 1
	if hasResidual {
		maxID = numTemplates
	}
	idBW := bits.Len32(uint32(maxID))

	// Encode payload into reusable buffer.
	buf := ts.buf[:0]
	buf = append(buf, uint8(numTemplates))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(ts.residualList)))
	buf = append(buf, uint8(idBW))
	buf = packUint32(buf, tplIDs, idBW)
	if len(buf) >= sizeLimit {
		ts.buf = buf
		return nil, false, nil
	}

	subEnc := &ts.subEnc
	for t := 0; t < numTemplates; t++ {
		tpl := &templates[t]
		tRows := tplRowCounts[t]
		buf = binary.LittleEndian.AppendUint32(buf, uint32(tRows))
		buf = append(buf, uint8(tpl.numSlots))
		for p := 0; p <= tpl.numSlots; p++ {
			if len(tpl.parts[p]) > 0xFFFF {
				ts.buf = buf
				return nil, false, nil
			}
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(tpl.parts[p])))
		}
		for p := 0; p <= tpl.numSlots; p++ {
			buf = append(buf, tpl.parts[p]...)
		}

		// Encode each slot sub-stripe.
		for s := 0; s < tpl.numSlots; s++ {
			allInt := true
			slotI64 := ts.slotI64[:0]
			ts.slotCol.Reset()
			ts.slotCol.Type = TypeBytes
			ts.slotCol.Rows = tRows
			for _, r := range ts.tplRowLists[t] {
				ref := refs[r]
				off, l := int(ref>>refOffBits), int(ref&refLenMask)
				row := arena[off : off+l]
				tpl.match(row, slotSlice[:tpl.numSlots])
				sv := slotSlice[s]
				if allInt {
					iv, ok := isCanonicalNonNegInt64(sv)
					if ok {
						slotI64 = append(slotI64, iv)
					} else {
						allInt = false
					}
				}
				ts.slotCol.Refs = append(ts.slotCol.Refs, PackRef(len(ts.slotCol.Arena), len(sv)))
				ts.slotCol.Arena = append(ts.slotCol.Arena, sv...)
			}
			ts.slotI64 = slotI64
			var slotKind uint8
			var slotEncoding Encoding
			var err error
			lenPos := len(buf)
			buf = append(buf, 0, 0, 0, 0, 0, 0) // slotKind, slotEnc, slotLen(4)
			dataStart := len(buf)
			if allInt && len(slotI64) == tRows {
				slotKind = tplSlotInt64
				ts.iCol.Reset()
				ts.iCol.Type = TypeInt64
				ts.iCol.Rows = tRows
				ts.iCol.I64 = slotI64
				buf, slotEncoding, err = subEnc.encodeInt64Column(buf, &ts.iCol, tRows)
			} else {
				slotKind = tplSlotBytes
				buf, slotEncoding, err = subEnc.encodeBytesSubStripe(buf, &ts.slotCol, tRows)
			}
			if err != nil {
				ts.buf = buf
				return nil, false, err
			}
			buf[lenPos] = slotKind
			buf[lenPos+1] = uint8(slotEncoding)
			binary.LittleEndian.PutUint32(buf[lenPos+2:lenPos+6], uint32(len(buf)-dataStart))
			if len(buf) >= sizeLimit {
				ts.buf = buf
				return nil, false, nil
			}
		}
	}

	if hasResidual {
		ts.resCol.Reset()
		ts.resCol.Type = TypeBytes
		ts.resCol.Rows = len(ts.residualList)
		for _, r := range ts.residualList {
			ref := refs[r]
			off, l := int(ref>>refOffBits), int(ref&refLenMask)
			ts.resCol.Refs = append(ts.resCol.Refs, PackRef(len(ts.resCol.Arena), l))
			ts.resCol.Arena = append(ts.resCol.Arena, arena[off:off+l]...)
		}
		lenPos := len(buf)
		buf = append(buf, 0, 0, 0, 0, 0) // resEnc, resLen(4)
		dataStart := len(buf)
		var resEncoding Encoding
		var err error
		buf, resEncoding, err = subEnc.encodeBytesSubStripe(buf, &ts.resCol, len(ts.residualList))
		if err != nil {
			ts.buf = buf
			return nil, false, err
		}
		buf[lenPos] = uint8(resEncoding)
		binary.LittleEndian.PutUint32(buf[lenPos+1:lenPos+5], uint32(len(buf)-dataStart))
	}

	ts.buf = buf
	if len(buf) >= sizeLimit {
		return nil, false, nil
	}
	return ts.buf, true, nil
}

// encodeBytesSubStripe encodes a TypeBytes slice without recursive EncTemplate.
func (e *StripeEncoder) encodeBytesSubStripe(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	return e.encodeBytesColumnWithTemplate(dst, col, rows, false)
}

type tplSlotMeta struct {
	kind uint8
	enc  Encoding
	data []byte
}

type tplDef struct {
	rows     int
	numSlots int
	parts    [tplMaxSlots + 1][]byte
	slots    [tplMaxSlots]tplSlotMeta
}

type tplView struct {
	numTemplates int
	residualRows int
	idBW         int
	idsPacked    []byte
	tpls         [tplMaxTemplates]tplDef
	resEnc       Encoding
	resData      []byte
}

func parseTemplateMeta(data []byte, rows int, hasNulls bool, nulls []uint64) (tplView, error) {
	var v tplView
	if rows <= 0 || len(data) < 6 {
		return v, ErrCorruptStream
	}
	numTemplates := int(data[0])
	residualRowsU32 := binary.LittleEndian.Uint32(data[1:5])
	idBW := int(data[5])
	if numTemplates == 0 || numTemplates > tplMaxTemplates || residualRowsU32 > uint32(rows) || idBW > 5 {
		return v, ErrCorruptStream
	}
	v.numTemplates = numTemplates
	v.residualRows = int(residualRowsU32)
	v.idBW = idBW
	pos := 6
	idPackedLen := packedByteLen(rows, idBW)
	if pos+idPackedLen > len(data) {
		return v, ErrCorruptStream
	}
	v.idsPacked = data[pos : pos+idPackedLen]
	pos += idPackedLen

	sumTplRows := uint64(0)
	for t := 0; t < numTemplates; t++ {
		if pos+5 > len(data) {
			return v, ErrCorruptStream
		}
		tRowsU32 := binary.LittleEndian.Uint32(data[pos : pos+4])
		numSlots := int(data[pos+4])
		pos += 5
		if tRowsU32 == 0 || tRowsU32 > uint32(rows) || numSlots > tplMaxSlots {
			return v, ErrCorruptStream
		}
		sumTplRows += uint64(tRowsU32)
		if sumTplRows > uint64(rows) {
			return v, ErrCorruptStream
		}
		td := &v.tpls[t]
		td.rows = int(tRowsU32)
		td.numSlots = numSlots

		partLensBytes := (numSlots + 1) * 2
		if pos+partLensBytes > len(data) {
			return v, ErrCorruptStream
		}
		var pLens [tplMaxSlots + 1]int
		for p := 0; p <= numSlots; p++ {
			pLens[p] = int(binary.LittleEndian.Uint16(data[pos : pos+2]))
			pos += 2
		}
		for p := 0; p <= numSlots; p++ {
			if pos+pLens[p] > len(data) {
				return v, ErrCorruptStream
			}
			td.parts[p] = data[pos : pos+pLens[p]]
			pos += pLens[p]
		}
		for s := 0; s < numSlots; s++ {
			if pos+6 > len(data) {
				return v, ErrCorruptStream
			}
			sk := data[pos]
			se := Encoding(data[pos+1])
			slU32 := binary.LittleEndian.Uint32(data[pos+2 : pos+6])
			pos += 6
			if (sk != tplSlotInt64 && sk != tplSlotBytes) || !se.valid() || se == EncTemplate {
				return v, ErrCorruptStream
			}
			if uint64(slU32) > uint64(len(data)-pos) {
				return v, ErrCorruptStream
			}
			td.slots[s] = tplSlotMeta{
				kind: sk,
				enc:  se,
				data: data[pos : pos+int(slU32)],
			}
			pos += int(slU32)
		}
	}

	if v.residualRows > 0 {
		if pos+5 > len(data) {
			return v, ErrCorruptStream
		}
		re := Encoding(data[pos])
		rlU32 := binary.LittleEndian.Uint32(data[pos+1 : pos+5])
		pos += 5
		if !re.valid() || re == EncTemplate {
			return v, ErrCorruptStream
		}
		if uint64(rlU32) != uint64(len(data)-pos) {
			return v, ErrCorruptStream
		}
		v.resEnc = re
		v.resData = data[pos:]
		pos += int(rlU32)
	}
	if pos != len(data) {
		return v, ErrCorruptStream
	}

	// Count non-null rows and verify sum matches header.
	nonNull := rows
	if hasNulls {
		nonNull = 0
		for i := 0; i < rows; i++ {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
				nonNull++
			}
		}
	}
	if sumTplRows+uint64(v.residualRows) != uint64(nonNull) {
		return v, ErrCorruptStream
	}
	return v, nil
}

func decodeSubStripeColumn(batch *Batch, colType ColType, enc Encoding, rows int, data []byte) (Column, error) {
	var c Column
	c.Type = colType
	c.Rows = rows
	c.resizeNulls(rows)
	if err := decodeColumn(batch, &c, enc, colFlagAllValid, rows, data); err != nil {
		return c, err
	}
	return c, nil
}

func decodeTemplateColumn(batch *Batch, col *Column, rows int, data []byte) error {
	v, err := parseTemplateMeta(data, rows, col.hasNulls, col.Nulls)
	if err != nil {
		return err
	}
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]

	var ids []uint32
	if batch != nil {
		ids = batch.resizeDictIndices(rows)
	} else {
		ids = make([]uint32, rows)
	}
	unpackUint32(ids, v.idsPacked, v.idBW)

	// Validate per-template counts and decode template slot sub-stripes.
	var tplCols [tplMaxTemplates][tplMaxSlots]Column
	var tmpBatch Batch
	for t := 0; t < v.numTemplates; t++ {
		td := &v.tpls[t]
		for s := 0; s < td.numSlots; s++ {
			sm := &td.slots[s]
			ct := TypeBytes
			if sm.kind == tplSlotInt64 {
				ct = TypeInt64
			}
			sc, err := decodeSubStripeColumn(&tmpBatch, ct, sm.enc, td.rows, sm.data)
			if err != nil {
				return err
			}
			tplCols[t][s] = sc
		}
	}
	var resCol Column
	if v.residualRows > 0 {
		var err error
		resCol, err = decodeSubStripeColumn(&tmpBatch, TypeBytes, v.resEnc, v.residualRows, v.resData)
		if err != nil {
			return err
		}
	}

	col.resizeRefs(rows)
	arena := col.Arena[:0]
	var tplCursor [tplMaxTemplates]int
	resCursor := 0
	var numBuf [24]byte
	totalArena := uint64(0)

	for i := 0; i < rows; i++ {
		if col.IsNull(i) {
			col.Refs[i] = 0
			continue
		}
		id := int(ids[i])
		start := len(arena)
		if id < v.numTemplates {
			td := &v.tpls[id]
			idx := tplCursor[id]
			if idx >= td.rows {
				return ErrCorruptStream
			}
			tplCursor[id]++
			for s := 0; s < td.numSlots; s++ {
				part := td.parts[s]
				totalArena += uint64(len(part))
				if totalArena > stripeMaxArenaSize {
					return ErrBoundsExceeded
				}
				arena = append(arena, part...)
				sm := &td.slots[s]
				if sm.kind == tplSlotInt64 {
					nb := strconv.AppendInt(numBuf[:0], tplCols[id][s].I64[idx], 10)
					totalArena += uint64(len(nb))
					if totalArena > stripeMaxArenaSize {
						return ErrBoundsExceeded
					}
					arena = append(arena, nb...)
				} else {
					sb := tplCols[id][s].Bytes(idx)
					totalArena += uint64(len(sb))
					if totalArena > stripeMaxArenaSize {
						return ErrBoundsExceeded
					}
					arena = append(arena, sb...)
				}
			}
			tail := td.parts[td.numSlots]
			totalArena += uint64(len(tail))
			if totalArena > stripeMaxArenaSize {
				return ErrBoundsExceeded
			}
			arena = append(arena, tail...)
		} else if id == v.numTemplates && v.residualRows > 0 {
			if resCursor >= v.residualRows {
				return ErrCorruptStream
			}
			sb := resCol.Bytes(resCursor)
			resCursor++
			totalArena += uint64(len(sb))
			if totalArena > stripeMaxArenaSize {
				return ErrBoundsExceeded
			}
			arena = append(arena, sb...)
		} else {
			return ErrCorruptStream
		}
		cellLen := len(arena) - start
		if cellLen > MaxCellLen {
			return ErrBoundsExceeded
		}
		col.Refs[i] = PackRef(start, cellLen)
	}
	for t := 0; t < v.numTemplates; t++ {
		if tplCursor[t] != v.tpls[t].rows {
			return ErrCorruptStream
		}
	}
	if resCursor != v.residualRows {
		return ErrCorruptStream
	}
	col.Arena = arena
	return nil
}

func decodeTemplateRow(col *Column, colFlags uint8, nullBytes []byte, rows, rowIdx int, data []byte) error {
	hasNulls := colFlags == 0
	var nulls []uint64
	if hasNulls {
		nw := NullWords(rows)
		if len(nullBytes) < nw*8 {
			return ErrCorruptStream
		}
		nulls = make([]uint64, nw)
		for w := 0; w < nw; w++ {
			nulls[w] = binary.LittleEndian.Uint64(nullBytes[w*8 : w*8+8])
		}
	}
	v, err := parseTemplateMeta(data, rows, hasNulls, nulls)
	if err != nil {
		return err
	}
	id := int(unpackBitWidthAt(v.idsPacked, rowIdx, v.idBW))
	if id > v.numTemplates || (id == v.numTemplates && v.residualRows == 0) {
		return ErrCorruptStream
	}
	// Count how many non-null rows with this same id precede rowIdx.
	subIdx := 0
	for r := 0; r < rowIdx; r++ {
		if hasNulls && (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
			continue
		}
		if int(unpackBitWidthAt(v.idsPacked, r, v.idBW)) == id {
			subIdx++
		}
	}
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]
	arena := col.Arena[:0]
	var tmpBatch Batch
	if id == v.numTemplates {
		if subIdx >= v.residualRows {
			return ErrCorruptStream
		}
		var rc Column
		rc.Type = TypeBytes
		if err := decodeColumnRow(&tmpBatch, &rc, v.resEnc, colFlagAllValid, v.residualRows, subIdx, v.resData); err != nil {
			return err
		}
		arena = append(arena, rc.Bytes(0)...)
	} else {
		td := &v.tpls[id]
		if subIdx >= td.rows {
			return ErrCorruptStream
		}
		for s := 0; s < td.numSlots; s++ {
			arena = append(arena, td.parts[s]...)
			sm := &td.slots[s]
			var sc Column
			if sm.kind == tplSlotInt64 {
				sc.Type = TypeInt64
				if err := decodeColumnRow(&tmpBatch, &sc, sm.enc, colFlagAllValid, td.rows, subIdx, sm.data); err != nil {
					return err
				}
				arena = strconv.AppendInt(arena, sc.I64[0], 10)
			} else {
				sc.Type = TypeBytes
				if err := decodeColumnRow(&tmpBatch, &sc, sm.enc, colFlagAllValid, td.rows, subIdx, sm.data); err != nil {
					return err
				}
				arena = append(arena, sc.Bytes(0)...)
			}
		}
		arena = append(arena, td.parts[td.numSlots]...)
	}
	if len(arena) > MaxCellLen {
		return ErrBoundsExceeded
	}
	col.Arena = arena
	col.resizeRefs(1)
	col.Refs[0] = PackRef(0, len(arena))
	col.Rows = 1
	return nil
}

// decodeTemplateSelectedRows decodes ONLY the strictly ascending row indices in
// sel from an EncTemplate payload into col (col.Rows = len(sel)), reusing
// nullsScratch and tmpBatch to avoid per-call heap allocations.
func decodeTemplateSelectedRows(
	col *Column,
	colFlags uint8,
	nullBytes []byte,
	rows int,
	sel []uint32,
	data []byte,
	nullsScratch []uint64,
	tmpBatch *Batch,
	tmpCol *Column,
) ([]uint64, error) {
	hasNulls := colFlags == 0
	if hasNulls {
		nw := NullWords(rows)
		if len(nullBytes) < nw*8 {
			return nullsScratch, ErrCorruptStream
		}
		if cap(nullsScratch) < nw {
			nullsScratch = make([]uint64, nw)
		} else {
			nullsScratch = nullsScratch[:nw]
		}
		for w := 0; w < nw; w++ {
			nullsScratch[w] = binary.LittleEndian.Uint64(nullBytes[w*8 : w*8+8])
		}
	} else {
		nullsScratch = nullsScratch[:0]
	}
	v, err := parseTemplateMeta(data, rows, hasNulls, nullsScratch)
	if err != nil {
		return nullsScratch, err
	}
	n := len(sel)
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]
	col.resizeRefs(n)
	col.resizeNulls(n)
	clear(col.Nulls)
	col.hasNulls = false
	arena := col.Arena[:0]
	if n == 0 {
		col.Arena = arena
		col.Rows = 0
		return nullsScratch, nil
	}

	var tplCursor [tplMaxTemplates + 1]int
	curRow := 0
	var localCol Column
	sc := tmpCol
	if sc == nil {
		sc = &localCol
	}
	var totalArena uint64
	if tmpBatch == nil {
		tmpBatch = &Batch{}
	}

	for i, rU32 := range sel {
		r := int(rU32)
		if r >= rows || r < curRow {
			return nullsScratch, ErrBoundsExceeded
		}
		for curRow < r {
			if !hasNulls || (nullsScratch[curRow>>6]>>(uint(curRow)&63))&1 == 0 {
				pid := int(unpackBitWidthAt(v.idsPacked, curRow, v.idBW))
				if pid > v.numTemplates {
					return nullsScratch, ErrCorruptStream
				}
				tplCursor[pid]++
			}
			curRow++
		}
		if hasNulls && (nullsScratch[r>>6]>>(uint(r)&63))&1 != 0 {
			col.Nulls[i>>6] |= uint64(1) << uint(i&63)
			col.hasNulls = true
			col.Refs[i] = 0
			curRow = r + 1
			continue
		}
		id := int(unpackBitWidthAt(v.idsPacked, r, v.idBW))
		if id > v.numTemplates || (id == v.numTemplates && v.residualRows == 0) {
			return nullsScratch, ErrCorruptStream
		}
		subIdx := tplCursor[id]
		tplCursor[id]++
		curRow = r + 1

		start := len(arena)
		if id == v.numTemplates {
			if subIdx >= v.residualRows {
				return nullsScratch, ErrCorruptStream
			}
			sc.Reset()
			sc.Type = TypeBytes
			if err := decodeColumnRow(tmpBatch, sc, v.resEnc, colFlagAllValid, v.residualRows, subIdx, v.resData); err != nil {
				return nullsScratch, err
			}
			sb := sc.Bytes(0)
			totalArena += uint64(len(sb))
			if totalArena > stripeMaxArenaSize {
				return nullsScratch, ErrBoundsExceeded
			}
			arena = append(arena, sb...)
		} else {
			td := &v.tpls[id]
			if subIdx >= td.rows {
				return nullsScratch, ErrCorruptStream
			}
			for s := 0; s < td.numSlots; s++ {
				part := td.parts[s]
				totalArena += uint64(len(part))
				if totalArena > stripeMaxArenaSize {
					return nullsScratch, ErrBoundsExceeded
				}
				arena = append(arena, part...)
				sm := &td.slots[s]
				sc.Reset()
				if sm.kind == tplSlotInt64 {
					sc.Type = TypeInt64
					if err := decodeColumnRow(tmpBatch, sc, sm.enc, colFlagAllValid, td.rows, subIdx, sm.data); err != nil {
						return nullsScratch, err
					}
					var numBuf [24]byte
					nb := strconv.AppendInt(numBuf[:0], sc.I64[0], 10)
					totalArena += uint64(len(nb))
					if totalArena > stripeMaxArenaSize {
						return nullsScratch, ErrBoundsExceeded
					}
					arena = append(arena, nb...)
				} else {
					sc.Type = TypeBytes
					if err := decodeColumnRow(tmpBatch, sc, sm.enc, colFlagAllValid, td.rows, subIdx, sm.data); err != nil {
						return nullsScratch, err
					}
					sb := sc.Bytes(0)
					totalArena += uint64(len(sb))
					if totalArena > stripeMaxArenaSize {
						return nullsScratch, ErrBoundsExceeded
					}
					arena = append(arena, sb...)
				}
			}
			tail := td.parts[td.numSlots]
			totalArena += uint64(len(tail))
			if totalArena > stripeMaxArenaSize {
				return nullsScratch, ErrBoundsExceeded
			}
			arena = append(arena, tail...)
		}
		cellLen := len(arena) - start
		if cellLen > MaxCellLen {
			return nullsScratch, ErrBoundsExceeded
		}
		col.Refs[i] = PackRef(start, cellLen)
	}
	col.Arena = arena
	col.Rows = n
	return nullsScratch, nil
}
