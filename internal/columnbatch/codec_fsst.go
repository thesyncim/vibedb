package columnbatch

import (
	"encoding/binary"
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
