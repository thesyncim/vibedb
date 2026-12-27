package query

import (
	"bytes"
	"encoding/binary"
	"math"
)

const (
	cdeFSSTEscapeCode  = byte(255)
	cdeFSSTMaxSymbols  = 255
	cdeFSSTMaxSymLen   = 8
	cdeFSSTSampleCap   = 16 << 10
	cdeFSSTGenerations = 5
	cdeFSSTHashBits    = 10
	cdeFSSTHashSize    = 1 << cdeFSSTHashBits
	cdeFSSTHashMask    = cdeFSSTHashSize - 1
	cdeFSSTMaxGen      = (1 << 28) - 1
)

// CDEFSSTColumn stores strings compressed with a 1..8-byte FSST symbol table
// (code 255 escapes one literal byte). All storage is flat and pointer-free.
type CDEFSSTColumn struct {
	SymCount uint16
	SymLen   [cdeFSSTMaxSymbols]uint8
	SymBytes [cdeFSSTMaxSymbols][cdeFSSTMaxSymLen]byte
	Data     []byte
	Offsets  []uint32 // len = numRows + 1
	Nulls    []uint64 // optional bitset (len == 0 means no SQL NULLs)
}

// RowCount returns the number of logical rows.
func (f *CDEFSSTColumn) RowCount() int {
	if len(f.Offsets) == 0 {
		return 0
	}
	return len(f.Offsets) - 1
}

func (f *CDEFSSTColumn) isNull(row int) bool {
	if len(f.Nulls) == 0 {
		return false
	}
	return (f.Nulls[row>>6] & (uint64(1) << (uint(row) & 63))) != 0
}

// Validate checks offsets, symbol lengths, codes, and truncated escapes fail-closed.
func (f *CDEFSSTColumn) Validate() error {
	if f.SymCount > cdeFSSTMaxSymbols {
		return ErrCDEInvalidInput
	}
	for i := range int(f.SymCount) {
		l := f.SymLen[i]
		if l == 0 || l > cdeFSSTMaxSymLen {
			return ErrCDEInvalidInput
		}
	}
	if len(f.Offsets) == 0 {
		if len(f.Data) != 0 {
			return ErrCDEInvalidInput
		}
		return nil
	}
	if f.Offsets[0] != 0 || uint64(f.Offsets[len(f.Offsets)-1]) != uint64(len(f.Data)) {
		return ErrCDEInvalidInput
	}
	if len(f.Nulls) != 0 && len(f.Nulls) < (f.RowCount()+63)/64 {
		return ErrCDEInvalidInput
	}
	for i := 1; i < len(f.Offsets); i++ {
		lo := f.Offsets[i-1]
		hi := f.Offsets[i]
		if hi < lo {
			return ErrCDEInvalidInput
		}
		if f.isNull(i - 1) {
			continue
		}
		enc := f.Data[lo:hi]
		for p := 0; p < len(enc); {
			c := enc[p]
			if c == cdeFSSTEscapeCode {
				if p+1 >= len(enc) {
					return ErrCDEInvalidInput
				}
				p += 2
				continue
			}
			if uint16(c) >= f.SymCount {
				return ErrCDEInvalidInput
			}
			p++
		}
	}
	return nil
}

// DecodeRowInto decodes one FSST-encoded row into dst.
func (f *CDEFSSTColumn) DecodeRowInto(dst []byte, row int) ([]byte, bool, error) {
	if row < 0 || row >= f.RowCount() {
		return dst[:0], false, ErrCDEInvalidInput
	}
	if f.isNull(row) {
		return dst[:0], true, nil
	}
	lo := f.Offsets[row]
	hi := f.Offsets[row+1]
	if hi < lo || uint64(hi) > uint64(len(f.Data)) {
		return dst[:0], false, ErrCDEInvalidInput
	}
	enc := f.Data[lo:hi]
	out := dst[:0]
	for p := 0; p < len(enc); {
		c := enc[p]
		if c == cdeFSSTEscapeCode {
			if p+1 >= len(enc) {
				return out[:0], false, ErrCDEInvalidInput
			}
			out = append(out, enc[p+1])
			p += 2
			continue
		}
		if uint16(c) >= f.SymCount {
			return out[:0], false, ErrCDEInvalidInput
		}
		sl := f.SymLen[c]
		out = append(out, f.SymBytes[c][:sl]...)
		p++
	}
	return out, false, nil
}

type cdeFSSTSym struct {
	val uint64
	len uint8
}

type cdeFSSTCountEntry struct {
	val    uint64
	count  uint32
	genLen uint32
}

type cdeFSSTCand struct {
	sym  cdeFSSTSym
	gain uint64
}

// EncodeCDEFSSTColumnInto trains an FSST symbol table over rows (up to 16 KiB
// sample, 5 generations of greedy gain selection) and encodes all rows into dst.
func EncodeCDEFSSTColumnInto(dst *CDEFSSTColumn, rows [][]byte, nulls []uint8) error {
	if len(nulls) != 0 && len(nulls) != len(rows) {
		return ErrCDEInvalidInput
	}
	dst.SymCount = 0
	dst.Data = dst.Data[:0]
	dst.Offsets = dst.Offsets[:0]
	dst.Offsets = append(dst.Offsets, 0)
	dst.Nulls = dst.Nulls[:0]
	if len(rows) == 0 {
		return nil
	}
	hasNulls := false
	for _, nf := range nulls {
		if nf != 0 {
			hasNulls = true
			break
		}
	}
	if hasNulls {
		words := (len(rows) + 63) / 64
		if cap(dst.Nulls) < words {
			dst.Nulls = make([]uint64, words)
		} else {
			dst.Nulls = dst.Nulls[:words]
			clear(dst.Nulls)
		}
		for i, nf := range nulls {
			if nf != 0 {
				dst.Nulls[i>>6] |= uint64(1) << (uint(i) & 63)
			}
		}
	}

	// Collect sample up to cdeFSSTSampleCap.
	sample := make([]byte, 0, cdeFSSTSampleCap)
	var sampleRows [][]byte
	for i, r := range rows {
		if hasNulls && nulls[i] != 0 {
			continue
		}
		if len(r) == 0 {
			continue
		}
		if len(sample)+len(r) > cdeFSSTSampleCap {
			if len(sample) == 0 {
				sampleRows = append(sampleRows, r[:cdeFSSTSampleCap])
			}
			break
		}
		sampleRows = append(sampleRows, r)
		sample = append(sample, r...)
	}

	// Build symbol table via multi-generation FSST training.
	syms, symCount := cdeTrainFSST(sampleRows)
	dst.SymCount = uint16(symCount)
	var lut [256][]uint8 // candidate symbol codes sorted longest-first per first byte
	for c := range symCount {
		s := syms[c]
		dst.SymLen[c] = s.len
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], s.val)
		copy(dst.SymBytes[c][:s.len], buf[:s.len])
		fb := buf[0]
		lut[fb] = append(lut[fb], uint8(c))
	}
	// Sort each bucket longest-first (tie-break by smaller code).
	for fb := range 256 {
		b := lut[fb]
		for i := 1; i < len(b); i++ {
			cur := b[i]
			cl := dst.SymLen[cur]
			j := i - 1
			for j >= 0 && dst.SymLen[b[j]] < cl {
				b[j+1] = b[j]
				j--
			}
			b[j+1] = cur
		}
	}

	// Encode all rows greedily (longest matching symbol wins).
	for i, r := range rows {
		if hasNulls && nulls[i] != 0 {
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
			continue
		}
		for p := 0; p < len(r); {
			rem := r[p:]
			bestCode := -1
			bestLen := 0
			for _, code := range lut[rem[0]] {
				sl := int(dst.SymLen[code])
				if sl <= len(rem) && sl > bestLen && bytes.Equal(dst.SymBytes[code][:sl], rem[:sl]) {
					bestCode = int(code)
					bestLen = sl
					break // bucket is sorted longest-first
				}
			}
			if bestCode >= 0 {
				dst.Data = append(dst.Data, byte(bestCode))
				p += bestLen
			} else {
				dst.Data = append(dst.Data, cdeFSSTEscapeCode, rem[0])
				p++
			}
		}
		if uint64(len(dst.Data)) > math.MaxUint32 {
			return ErrCDEOverflow
		}
		dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
	}
	return nil
}

func cdeMixSym(val uint64, l uint8) uint32 {
	x := (val ^ (uint64(l) * 0x9e3779b97f4a7c15)) * 0xbf58476d1ce4e5b9
	x ^= x >> 29
	return uint32(x)
}

func cdeTrainFSST(sampleRows [][]byte) ([cdeFSSTMaxSymbols]cdeFSSTSym, int) {
	var syms [cdeFSSTMaxSymbols]cdeFSSTSym
	if len(sampleRows) == 0 {
		return syms, 0
	}
	// Seed with most frequent 1-byte symbols.
	var freq [256]uint32
	for _, r := range sampleRows {
		for _, b := range r {
			freq[b]++
		}
	}
	type bc struct {
		b byte
		c uint32
	}
	var bytesRank [256]bc
	nBytes := 0
	for b := range 256 {
		if freq[b] > 0 {
			bytesRank[nBytes] = bc{b: byte(b), c: freq[b]}
			nBytes++
		}
	}
	for i := 1; i < nBytes; i++ {
		cur := bytesRank[i]
		j := i - 1
		for j >= 0 && bytesRank[j].c < cur.c {
			bytesRank[j+1] = bytesRank[j]
			j--
		}
		bytesRank[j+1] = cur
	}
	symCount := nBytes
	if symCount > cdeFSSTMaxSymbols {
		symCount = cdeFSSTMaxSymbols
	}
	for i := range symCount {
		syms[i] = cdeFSSTSym{val: uint64(bytesRank[i].b), len: 1}
	}

	// Fast generation loop counting single symbols and adjacent pairs.
	slots := make([]cdeFSSTCountEntry, 2048)
	mask := uint32(len(slots) - 1)
	active := make([]uint32, 0, 512)
	var gen uint32
	var lut [256][]uint8
	var symBytes [cdeFSSTMaxSymbols][8]byte
	var symLens [cdeFSSTMaxSymbols]uint8

	incSym := func(s cdeFSSTSym) {
		if s.len == 0 || s.len > 8 {
			return
		}
		if (len(active)+1)*2 > len(slots) {
			newSlots := make([]cdeFSSTCountEntry, len(slots)*2)
			newMask := uint32(len(newSlots) - 1)
			for ai, idx := range active {
				e := slots[idx]
				if e.genLen>>4 != gen {
					continue
				}
				ni := cdeMixSym(e.val, uint8(e.genLen&0xf)) & newMask
				for newSlots[ni].genLen>>4 == gen {
					ni = (ni + 1) & newMask
				}
				newSlots[ni] = e
				active[ai] = ni
			}
			slots = newSlots
			mask = newMask
		}
		gl := (gen << 4) | uint32(s.len)
		idx := cdeMixSym(s.val, s.len) & mask
		for {
			e := &slots[idx]
			if e.genLen>>4 != gen {
				e.val = s.val
				e.count = 1
				e.genLen = gl
				active = append(active, idx)
				return
			}
			if e.genLen == gl && e.val == s.val {
				e.count++
				return
			}
			idx = (idx + 1) & mask
		}
	}

	cands := make([]cdeFSSTCand, 0, 1024)
	for range cdeFSSTGenerations {
		gen++
		if gen >= cdeFSSTMaxGen {
			clear(slots)
			gen = 1
		}
		active = active[:0]
		for fb := range 256 {
			lut[fb] = lut[fb][:0]
		}
		for c := range symCount {
			s := syms[c]
			symLens[c] = s.len
			binary.LittleEndian.PutUint64(symBytes[c][:], s.val)
			fb := symBytes[c][0]
			lut[fb] = append(lut[fb], uint8(c))
		}
		for fb := range 256 {
			b := lut[fb]
			for i := 1; i < len(b); i++ {
				cur := b[i]
				cl := symLens[cur]
				j := i - 1
				for j >= 0 && symLens[b[j]] < cl {
					b[j+1] = b[j]
					j--
				}
				b[j+1] = cur
			}
		}
		for _, r := range sampleRows {
			var prev cdeFSSTSym
			for p := 0; p < len(r); {
				rem := r[p:]
				var cur cdeFSSTSym
				found := false
				for _, code := range lut[rem[0]] {
					sl := int(symLens[code])
					if sl <= len(rem) && bytes.Equal(symBytes[code][:sl], rem[:sl]) {
						cur = syms[code]
						p += sl
						found = true
						break
					}
				}
				if !found {
					cur = cdeFSSTSym{val: uint64(rem[0]), len: 1}
					p++
				}
				incSym(cur)
				if prev.len > 0 && prev.len+cur.len <= cdeFSSTMaxSymLen {
					merged := cdeFSSTSym{
						val: prev.val | (cur.val << (uint(prev.len) * 8)),
						len: prev.len + cur.len,
					}
					incSym(merged)
				}
				prev = cur
			}
		}
		cands = cands[:0]
		for _, idx := range active {
			e := slots[idx]
			if e.genLen>>4 != gen {
				continue
			}
			sl := uint8(e.genLen & 0xf)
			gain := uint64(e.count) * uint64(sl)
			if sl == 1 {
				gain = uint64(e.count)
			}
			cands = append(cands, cdeFSSTCand{
				sym:  cdeFSSTSym{val: e.val, len: sl},
				gain: gain,
			})
		}
		// Partial top-255 selection via simple insertion/quicksort-free top pass
		// (active is bounded by sample size).
		if len(cands) > 1 {
			cdeSortCandidatesDesc(cands)
		}
		symCount = len(cands)
		if symCount > cdeFSSTMaxSymbols {
			symCount = cdeFSSTMaxSymbols
		}
		for i := range symCount {
			syms[i] = cands[i].sym
		}
	}
	return syms, symCount
}

func cdeSortCandidatesDesc(cands []cdeFSSTCand) {
	// Heapsort placing highest-gain symbols first: pure safe Go, zero extra
	// allocs, O(n log n) worst case.
	n := len(cands)
	worse := func(a, b cdeFSSTCand) bool {
		if a.gain != b.gain {
			return a.gain < b.gain
		}
		if a.sym.len != b.sym.len {
			return a.sym.len < b.sym.len
		}
		return a.sym.val > b.sym.val
	}
	siftDown := func(root, end int) {
		for {
			child := 2*root + 1
			if child >= end {
				return
			}
			if child+1 < end && worse(cands[child+1], cands[child]) {
				child++
			}
			if !worse(cands[child], cands[root]) {
				return
			}
			cands[root], cands[child] = cands[child], cands[root]
			root = child
		}
	}
	for i := n/2 - 1; i >= 0; i-- {
		siftDown(i, n)
	}
	for end := n - 1; end > 0; end-- {
		cands[0], cands[end] = cands[end], cands[0]
		siftDown(0, end)
	}
}

// CDEFSSTFilterScratch holds reusable symbol-space precomputation tables for
// zero-allocation FSST equality and prefix filtering (0 B/op, 0 allocs/op warm).
type CDEFSSTFilterScratch struct {
	// firstCodeOK[c] != 0 iff encoded first code c can possibly start a match.
	firstCodeOK [256]uint8
	// FirstCodeRejected counts rows rejected on their very first code byte
	// without consulting the symbol table.
	FirstCodeRejected uint64
	// SymbolChecked counts rows that passed byte-0 screening and were verified
	// directly in symbol space (without allocating or writing a decode buffer).
	SymbolChecked uint64
}

func (f *CDEFSSTColumn) prepareFirstCodeTable(target []byte, isPrefix bool, scratch *CDEFSSTFilterScratch) {
	clear(scratch.firstCodeOK[:])
	if len(target) == 0 {
		return
	}
	t0 := target[0]
	// Escape code can match iff the escaped byte equals target[0].
	scratch.firstCodeOK[cdeFSSTEscapeCode] = 1
	sc := int(f.SymCount)
	for c := range sc {
		sl := int(f.SymLen[c])
		if sl == 0 {
			continue
		}
		if f.SymBytes[c][0] != t0 {
			continue
		}
		if isPrefix {
			// A symbol can start a prefix match if it is a prefix of target OR
			// target is a prefix of the symbol.
			cmpLen := sl
			if len(target) < cmpLen {
				cmpLen = len(target)
			}
			if bytes.Equal(f.SymBytes[c][:cmpLen], target[:cmpLen]) {
				scratch.firstCodeOK[c] = 1
			}
		} else {
			// For equality, the first symbol cannot be longer than target.
			if sl <= len(target) && bytes.Equal(f.SymBytes[c][:sl], target[:sl]) {
				scratch.firstCodeOK[c] = 1
			}
		}
	}
}

// FilterEqCount counts rows equal to needle directly in FSST symbol space —
// zero decompression buffer, zero heap allocs. Guaranteed zero false negatives
// and zero false positives even on non-canonical FSST encodings.
func (f *CDEFSSTColumn) FilterEqCount(needle []byte, scratch *CDEFSSTFilterScratch) (uint64, error) {
	if scratch == nil {
		return 0, ErrCDEInvalidInput
	}
	scratch.FirstCodeRejected = 0
	scratch.SymbolChecked = 0
	nRows := f.RowCount()
	if nRows == 0 {
		return 0, nil
	}
	if len(needle) == 0 {
		var cnt uint64
		for r := range nRows {
			if f.isNull(r) {
				continue
			}
			if f.Offsets[r] == f.Offsets[r+1] {
				cnt++
			}
		}
		return cnt, nil
	}
	f.prepareFirstCodeTable(needle, false, scratch)
	nLen := len(needle)
	n0 := needle[0]
	data := f.Data
	offsets := f.Offsets
	sc := f.SymCount
	hasNulls := len(f.Nulls) != 0
	var cnt uint64
	for r := range nRows {
		if hasNulls && f.isNull(r) {
			continue
		}
		lo := offsets[r]
		hi := offsets[r+1]
		if hi == lo {
			scratch.FirstCodeRejected++
			continue
		}
		c0 := data[lo]
		if scratch.firstCodeOK[c0] == 0 {
			scratch.FirstCodeRejected++
			continue
		}
		if c0 == cdeFSSTEscapeCode {
			if lo+1 >= hi {
				return 0, ErrCDEInvalidInput
			}
			if data[lo+1] != n0 {
				scratch.FirstCodeRejected++
				continue
			}
		}
		scratch.SymbolChecked++
		if matched, err := f.matchRowEq(data[lo:hi], needle, nLen, sc); err != nil {
			return 0, err
		} else if matched {
			cnt++
		}
	}
	return cnt, nil
}

// FilterEqIndicesInto appends row indices equal to needle directly in FSST
// symbol space into dst.
func (f *CDEFSSTColumn) FilterEqIndicesInto(dst []uint32, needle []byte, scratch *CDEFSSTFilterScratch) ([]uint32, error) {
	if scratch == nil {
		return dst[:0], ErrCDEInvalidInput
	}
	scratch.FirstCodeRejected = 0
	scratch.SymbolChecked = 0
	out := dst[:0]
	nRows := f.RowCount()
	if nRows == 0 {
		return out, nil
	}
	if len(needle) == 0 {
		for r := range nRows {
			if f.isNull(r) {
				continue
			}
			if f.Offsets[r] == f.Offsets[r+1] {
				out = append(out, uint32(r))
			}
		}
		return out, nil
	}
	f.prepareFirstCodeTable(needle, false, scratch)
	nLen := len(needle)
	n0 := needle[0]
	data := f.Data
	offsets := f.Offsets
	sc := f.SymCount
	hasNulls := len(f.Nulls) != 0
	for r := range nRows {
		if hasNulls && f.isNull(r) {
			continue
		}
		lo := offsets[r]
		hi := offsets[r+1]
		if hi == lo {
			scratch.FirstCodeRejected++
			continue
		}
		c0 := data[lo]
		if scratch.firstCodeOK[c0] == 0 {
			scratch.FirstCodeRejected++
			continue
		}
		if c0 == cdeFSSTEscapeCode {
			if lo+1 >= hi {
				return out[:0], ErrCDEInvalidInput
			}
			if data[lo+1] != n0 {
				scratch.FirstCodeRejected++
				continue
			}
		}
		scratch.SymbolChecked++
		if matched, err := f.matchRowEq(data[lo:hi], needle, nLen, sc); err != nil {
			return out[:0], err
		} else if matched {
			out = append(out, uint32(r))
		}
	}
	return out, nil
}

func (f *CDEFSSTColumn) matchRowEq(enc, needle []byte, nLen int, sc uint16) (bool, error) {
	pos := 0
	for p := 0; p < len(enc); {
		c := enc[p]
		if c == cdeFSSTEscapeCode {
			if p+1 >= len(enc) {
				return false, ErrCDEInvalidInput
			}
			if pos >= nLen || enc[p+1] != needle[pos] {
				return false, nil
			}
			pos++
			p += 2
			continue
		}
		if uint16(c) >= sc {
			return false, ErrCDEInvalidInput
		}
		sl := int(f.SymLen[c])
		if pos+sl > nLen || !bytes.Equal(f.SymBytes[c][:sl], needle[pos:pos+sl]) {
			return false, nil
		}
		pos += sl
		p++
	}
	return pos == nLen, nil
}

// FilterPrefixCount counts non-null rows starting with prefix directly in FSST
// symbol space — stops at the first mismatch or as soon as prefix is matched.
func (f *CDEFSSTColumn) FilterPrefixCount(prefix []byte, scratch *CDEFSSTFilterScratch) (uint64, error) {
	if scratch == nil {
		return 0, ErrCDEInvalidInput
	}
	scratch.FirstCodeRejected = 0
	scratch.SymbolChecked = 0
	nRows := f.RowCount()
	if nRows == 0 {
		return 0, nil
	}
	if len(prefix) == 0 {
		if len(f.Nulls) == 0 {
			return uint64(nRows), nil
		}
		var cnt uint64
		for r := range nRows {
			if !f.isNull(r) {
				cnt++
			}
		}
		return cnt, nil
	}
	f.prepareFirstCodeTable(prefix, true, scratch)
	pLen := len(prefix)
	p0 := prefix[0]
	data := f.Data
	offsets := f.Offsets
	sc := f.SymCount
	hasNulls := len(f.Nulls) != 0
	var cnt uint64
	for r := range nRows {
		if hasNulls && f.isNull(r) {
			continue
		}
		lo := offsets[r]
		hi := offsets[r+1]
		if hi == lo {
			scratch.FirstCodeRejected++
			continue
		}
		c0 := data[lo]
		if scratch.firstCodeOK[c0] == 0 {
			scratch.FirstCodeRejected++
			continue
		}
		if c0 == cdeFSSTEscapeCode {
			if lo+1 >= hi {
				return 0, ErrCDEInvalidInput
			}
			if data[lo+1] != p0 {
				scratch.FirstCodeRejected++
				continue
			}
		}
		scratch.SymbolChecked++
		if matched, err := f.matchRowPrefix(data[lo:hi], prefix, pLen, sc); err != nil {
			return 0, err
		} else if matched {
			cnt++
		}
	}
	return cnt, nil
}

func (f *CDEFSSTColumn) matchRowPrefix(enc, prefix []byte, pLen int, sc uint16) (bool, error) {
	pos := 0
	for p := 0; p < len(enc); {
		c := enc[p]
		if c == cdeFSSTEscapeCode {
			if p+1 >= len(enc) {
				return false, ErrCDEInvalidInput
			}
			if enc[p+1] != prefix[pos] {
				return false, nil
			}
			pos++
			if pos == pLen {
				return true, nil
			}
			p += 2
			continue
		}
		if uint16(c) >= sc {
			return false, ErrCDEInvalidInput
		}
		sl := int(f.SymLen[c])
		rem := pLen - pos
		if sl >= rem {
			return bytes.Equal(f.SymBytes[c][:rem], prefix[pos:pLen]), nil
		}
		if !bytes.Equal(f.SymBytes[c][:sl], prefix[pos:pos+sl]) {
			return false, nil
		}
		pos += sl
		p++
	}
	return false, nil
}
