package query

import (
	"bytes"
	"hash/maphash"
	"math/bits"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

const (
	// colTextBatchSize batches lookups to overlap memory latency on the hash table.
	colTextBatchSize = 128

	colTextBlockInit = 4 << 10
	colTextBlockMax  = 256 << 10

	colTextHasRaw  uint32 = 1 << 31
	colTextWraps   uint32 = 1 << 30
	colTextLenMask uint32 = colTextWraps - 1
)

// colTextEntry describes one interned string with no Go pointers.
// The decoded text lies at blocks[block][textOff : textOff+textLen].
// When meta&colTextHasRaw != 0:
//   - if meta&colTextWraps != 0, raw JSON lies at [textOff-1 : textOff+textLen+1]
//   - otherwise rawLen = meta&colTextLenMask and raw lies at [textOff-rawLen : textOff]
type colTextEntry struct {
	textOff uint32
	textLen uint32
	block   uint32
	meta    uint32
}

// colTextSlot is one open-addressing hash-table slot. Storing the 32-bit hash
// directly beside id eliminates a secondary hash-array cache miss on probe.
type colTextSlot struct {
	hash uint32
	id   uint32 // 1 + index into entries; 0 means empty
}

// colTexts is a pointer-free interning table backed by chunked byte blocks.
type colTexts struct {
	seed    maphash.Seed
	hasSeed bool
	slots   []colTextSlot
	entries []colTextEntry
	hashes  []uint32
	blocks  [][]byte
	used    int
	capB    int64
}

func (t *colTexts) ensureSeed() {
	if !t.hasSeed {
		t.seed = maphash.MakeSeed()
		t.hasSeed = true
	}
}

func (t *colTexts) setSeed(seed maphash.Seed) {
	t.seed = seed
	t.hasSeed = true
}

func (t *colTexts) reset() {
	if len(t.entries) != 0 {
		clear(t.slots)
	}
	t.entries = t.entries[:0]
	t.hashes = t.hashes[:0]
	for i := range t.blocks {
		t.blocks[i] = t.blocks[i][:0]
	}
	t.used = 0
}

func (t *colTexts) swapState(other *colTexts) {
	*t, *other = *other, *t
}

func (t *colTexts) hashBytes(b []byte) uint32 {
	t.ensureSeed()
	return uint32(maphash.Bytes(t.seed, b))
}

func (t *colTexts) len() int { return len(t.entries) }

func (t *colTexts) hashAt(id int64) uint32 { return t.hashes[id] }

func (t *colTexts) textAt(id int64) []byte {
	e := &t.entries[id]
	blk := t.blocks[e.block]
	return blk[e.textOff : e.textOff+e.textLen]
}

func (t *colTexts) get(id int64) colString {
	e := &t.entries[id]
	blk := t.blocks[e.block]
	text := blk[e.textOff : e.textOff+e.textLen]
	if e.meta&colTextHasRaw == 0 {
		return colString{text: text}
	}
	if e.meta&colTextWraps != 0 {
		return colString{raw: blk[e.textOff-1 : e.textOff+e.textLen+1], text: text}
	}
	rawLen := e.meta & colTextLenMask
	if e.textLen == 0 {
		return colString{raw: blk[e.textOff-rawLen : e.textOff]}
	}
	return colString{raw: blk[e.textOff-rawLen : e.textOff], text: text}
}

func (t *colTexts) bytes() int64 {
	return int64(8*cap(t.slots)+16*cap(t.entries)+4*cap(t.hashes)+24*cap(t.blocks)) + t.capB
}

func (t *colTexts) growFor(want int) {
	t.ensureSeed()
	need := 2 * want
	if need < 256 {
		need = 256
	}
	size := 1 << bits.Len(uint(need-1))
	if size <= len(t.slots) {
		return
	}
	t.slots = make([]colTextSlot, size)
	mask := uint32(size - 1)
	for i, h := range t.hashes {
		at := h & mask
		for t.slots[at].id != 0 {
			at = (at + 1) & mask
		}
		t.slots[at] = colTextSlot{hash: h, id: uint32(i + 1)}
	}
}

func (t *colTexts) allocBytes(need int) (blkIdx uint32, off uint32) {
	for t.used < len(t.blocks) {
		cur := t.blocks[t.used]
		if cap(cur)-len(cur) >= need {
			start := len(cur)
			t.blocks[t.used] = cur[:start+need]
			return uint32(t.used), uint32(start)
		}
		if len(cur) == 0 {
			// Skip smaller empty blocks from an earlier execution without losing them.
			t.used++
			continue
		}
		t.used++
	}
	size := colTextBlockInit
	if n := len(t.blocks); n > 0 {
		size = min(colTextBlockMax, max(colTextBlockInit, cap(t.blocks[n-1])*2))
	}
	if need > size {
		size = need
	}
	blk := make([]byte, need, size)
	t.blocks = append(t.blocks, blk)
	t.capB += int64(size)
	t.used = len(t.blocks) - 1
	return uint32(t.used), 0
}

func (t *colTexts) storeString(s colString) colTextEntry {
	if s.raw == nil {
		b, off := t.allocBytes(len(s.text))
		copy(t.blocks[b][off:], s.text)
		return colTextEntry{textOff: off, textLen: uint32(len(s.text)), block: b}
	}
	if s.text == nil {
		rawLen := len(s.raw)
		b, off := t.allocBytes(rawLen)
		copy(t.blocks[b][off:], s.raw)
		return colTextEntry{
			textOff: off + uint32(rawLen),
			block:   b,
			meta:    colTextHasRaw | uint32(rawLen),
		}
	}
	if len(s.raw) == len(s.text)+2 && s.raw[0] == '"' && s.raw[len(s.raw)-1] == '"' {
		b, off := t.allocBytes(len(s.raw))
		copy(t.blocks[b][off:], s.raw)
		return colTextEntry{
			textOff: off + 1,
			textLen: uint32(len(s.text)),
			block:   b,
			meta:    colTextHasRaw | colTextWraps,
		}
	}
	rawLen := len(s.raw)
	b, off := t.allocBytes(rawLen + len(s.text))
	dst := t.blocks[b][off:]
	copy(dst, s.raw)
	copy(dst[rawLen:], s.text)
	return colTextEntry{
		textOff: off + uint32(rawLen),
		textLen: uint32(len(s.text)),
		block:   b,
		meta:    colTextHasRaw | uint32(rawLen),
	}
}

func (t *colTexts) equalEntry(id uint32, text []byte) bool {
	e := &t.entries[id]
	if int(e.textLen) != len(text) {
		return false
	}
	blk := t.blocks[e.block]
	return string(blk[e.textOff:e.textOff+e.textLen]) == string(text)
}

func (t *colTexts) insertAt(s colString, h, at, mask uint32) int64 {
	slots := t.slots
	for ; ; at = (at + 1) & mask {
		sl := slots[at]
		if sl.id == 0 {
			entry := t.storeString(s)
			t.entries = append(t.entries, entry)
			t.hashes = append(t.hashes, h)
			id := uint32(len(t.entries))
			slots[at] = colTextSlot{hash: h, id: id}
			return int64(id - 1)
		}
		if sl.hash == h && t.equalEntry(sl.id-1, s.text) {
			return int64(sl.id - 1)
		}
	}
}

func (t *colTexts) idWithHash(s colString, h uint32) int64 {
	if 2*len(t.entries) >= len(t.slots) {
		t.growFor(len(t.entries) + 1)
	}
	mask := uint32(len(t.slots) - 1)
	return t.insertAt(s, h, h&mask, mask)
}

func (t *colTexts) id(s colString) int64 {
	return t.idWithHash(s, t.hashBytes(s.text))
}

func (t *colTexts) lookupWithHash(text []byte, h uint32) (int64, bool) {
	if len(t.slots) == 0 {
		return 0, false
	}
	mask := uint32(len(t.slots) - 1)
	slots := t.slots
	for at := h & mask; ; at = (at + 1) & mask {
		sl := slots[at]
		if sl.id == 0 {
			return 0, false
		}
		if sl.hash == h && t.equalEntry(sl.id-1, text) {
			return int64(sl.id - 1), true
		}
	}
}

// colInterner numbers the distinct strings of a run's keys, so joining,
// grouping and testing equality compare integers.
// All hot-path storage lives inside pointer-free colTexts; dict is populated
// lazily only when external callers require []colString views.
type colInterner struct {
	texts colTexts
	dict  []colString

	// digits finds the strings of a stored digit pattern by their number.
	digits   []colDigits
	patterns int
	spelled  []byte

	// batch scratch for 128-string batched lookup/interning.
	batchHashes [colTextBatchSize]uint32
	batchAts    [colTextBatchSize]uint32
	batchCodes  [colTextBatchSize]int64
	batchRows   [colTextBatchSize]int32
}

// colDigits numbers strings spelled prefix, a number in width digits, suffix.
type colDigits struct {
	prefix, suffix []byte
	width          int
	ids            []int32 // 1 + the id of the string with that number
}

func (t *colInterner) reset() {
	for i := range t.digits[:t.patterns] {
		clear(t.digits[i].ids)
	}
	t.patterns = 0
	if len(t.dict) != 0 {
		clear(t.dict)
		t.dict = t.dict[:0]
	}
	t.texts.reset()
}

func (t *colInterner) swapState(other *colInterner) {
	t.texts.swapState(&other.texts)
	t.dict, other.dict = other.dict, t.dict
	for i := range t.digits[:t.patterns] {
		clear(t.digits[i].ids)
	}
	t.patterns = 0
	for i := range other.digits[:other.patterns] {
		clear(other.digits[i].ids)
	}
	other.patterns = 0
}

func (t *colInterner) id(s colString) int64 {
	return t.texts.id(s)
}

func (t *colInterner) idWithHash(s colString, h uint32) int64 {
	return t.texts.idWithHash(s, h)
}

func (t *colInterner) get(id int64) colString {
	return t.texts.get(id)
}

func (t *colInterner) hashAt(id int64) uint32 {
	return t.texts.hashAt(id)
}

// materialize fills t.dict for entries added since the last call.
func (t *colInterner) materialize() []colString {
	want := t.texts.len()
	if len(t.dict) == want {
		return t.dict
	}
	if cap(t.dict) < want {
		next := make([]colString, want)
		copy(next, t.dict)
		t.dict = next
	} else {
		prev := len(t.dict)
		t.dict = t.dict[:want]
		for i := prev; i < want; i++ {
			t.dict[i] = t.texts.get(int64(i))
		}
		return t.dict
	}
	for i := 0; i < want; i++ {
		if t.dict[i].text == nil && t.dict[i].raw == nil {
			t.dict[i] = t.texts.get(int64(i))
		}
	}
	return t.dict
}

func (t *colInterner) bytes() int64 {
	size := t.texts.bytes() + int64(32*cap(t.dict))
	for i := range t.digits {
		size += 4 * int64(cap(t.digits[i].ids))
	}
	return size
}

// flushBatchRows probes and inserts m entries from dict into t.texts, writing
// each resolved ID to out[batchRows[j]].
func (t *colInterner) flushBatchRows(dict []colString, m int, out []int64) {
	if 2*(t.texts.len()+m) >= len(t.texts.slots) {
		t.texts.growFor(t.texts.len() + m)
	}
	mask := uint32(len(t.texts.slots) - 1)
	for j := range m {
		t.batchAts[j] = t.batchHashes[j] & mask
	}
	for j := range m {
		id := t.texts.insertAt(dict[t.batchCodes[j]], t.batchHashes[j], t.batchAts[j], mask)
		out[t.batchRows[j]] = id
	}
}

// flushBatchKnown probes and inserts m unique dictionary entries into t.texts,
// writing each resolved ID to known[batchCodes[j]].
func (t *colInterner) flushBatchKnown(dict []colString, m int, known []int64) {
	if 2*(t.texts.len()+m) >= len(t.texts.slots) {
		t.texts.growFor(t.texts.len() + m)
	}
	mask := uint32(len(t.texts.slots) - 1)
	for j := range m {
		t.batchAts[j] = t.batchHashes[j] & mask
	}
	for j := range m {
		code := t.batchCodes[j]
		known[code] = t.texts.insertAt(dict[code], t.batchHashes[j], t.batchAts[j], mask)
	}
}

// internBatchFromTexts re-interns n codes referencing src into t, reusing
// src's precomputed 32-bit hashes whenever src shares t's seed.
func (t *colInterner) internBatchFromTexts(src *colTexts, codes []int64, nulls []bool, constant bool, out []int64, ids *[]int64) {
	n := len(out)
	sameSeed := src.hasSeed && t.texts.hasSeed && src.seed == t.texts.seed
	if !t.texts.hasSeed && src.hasSeed {
		t.texts.setSeed(src.seed)
		sameSeed = true
	}
	if src.len() > 2*n {
		m := 0
		mask := 0
		if !constant {
			mask = -1
		}
		for r := range n {
			if nulls != nil && nulls[r&mask] {
				out[r] = 0
				continue
			}
			code := codes[r&mask]
			var h uint32
			if sameSeed {
				h = src.hashAt(code)
			} else {
				h = t.texts.hashBytes(src.textAt(code))
			}
			t.batchHashes[m] = h
			t.batchCodes[m] = code
			t.batchRows[m] = int32(r)
			m++
			if m == colTextBatchSize {
				t.flushBatchFromTexts(src, m, out, nil)
				m = 0
			}
		}
		if m > 0 {
			t.flushBatchFromTexts(src, m, out, nil)
		}
		return
	}
	known := colGrow(*ids, src.len())
	*ids = known
	for i := range known {
		known[i] = -1
	}
	m := 0
	mask := 0
	if !constant {
		mask = -1
	}
	for r := range n {
		if nulls != nil && nulls[r&mask] {
			out[r] = 0
			continue
		}
		code := codes[r&mask]
		if known[code] == -1 {
			known[code] = -2
			var h uint32
			if sameSeed {
				h = src.hashAt(code)
			} else {
				h = t.texts.hashBytes(src.textAt(code))
			}
			t.batchHashes[m] = h
			t.batchCodes[m] = code
			m++
			if m == colTextBatchSize {
				t.flushBatchFromTexts(src, m, nil, known)
				m = 0
			}
		}
	}
	if m > 0 {
		t.flushBatchFromTexts(src, m, nil, known)
	}
	for r := range n {
		if nulls != nil && nulls[r&mask] {
			out[r] = 0
			continue
		}
		out[r] = known[codes[r&mask]]
	}
}

func (t *colInterner) flushBatchFromTexts(src *colTexts, m int, out, known []int64) {
	if 2*(t.texts.len()+m) >= len(t.texts.slots) {
		t.texts.growFor(t.texts.len() + m)
	}
	mask := uint32(len(t.texts.slots) - 1)
	for j := range m {
		t.batchAts[j] = t.batchHashes[j] & mask
	}
	for j := range m {
		code := t.batchCodes[j]
		id := t.texts.insertAt(src.get(code), t.batchHashes[j], t.batchAts[j], mask)
		if out != nil {
			out[t.batchRows[j]] = id
		} else {
			known[code] = id
		}
	}
}

// intern rewrites v's codes to the interner's. ids and ints are v's to reuse.
func (t *colInterner) intern(v *colVec, n int, ids, ints *[]int64) {
	if v.interned {
		return
	}
	if v.constant {
		n = 1
	}
	out := colGrow(*ints, n)
	*ints = out
	t.texts.ensureSeed()
	dict := v.dict
	if len(dict) > 2*n {
		m := 0
		for r, code := range v.ints[:n] {
			if v.nulls != nil && v.nulls[r] {
				out[r] = 0
				continue
			}
			t.batchHashes[m] = t.texts.hashBytes(dict[code].text)
			t.batchCodes[m] = code
			t.batchRows[m] = int32(r)
			m++
			if m == colTextBatchSize {
				t.flushBatchRows(dict, m, out)
				m = 0
			}
		}
		if m > 0 {
			t.flushBatchRows(dict, m, out)
		}
	} else {
		known := colGrow(*ids, len(dict))
		*ids = known
		for i := range known {
			known[i] = -1
		}
		m := 0
		for r, code := range v.ints[:n] {
			if v.nulls != nil && v.nulls[r] {
				out[r] = 0
				continue
			}
			if known[code] == -1 {
				known[code] = -2
				t.batchHashes[m] = t.texts.hashBytes(dict[code].text)
				t.batchCodes[m] = code
				m++
				if m == colTextBatchSize {
					t.flushBatchKnown(dict, m, known)
					m = 0
				}
			}
		}
		if m > 0 {
			t.flushBatchKnown(dict, m, known)
		}
		for r, code := range v.ints[:n] {
			if v.nulls != nil && v.nulls[r] {
				out[r] = 0
				continue
			}
			out[r] = known[code]
		}
	}
	v.ints, v.dict, v.interned, v.lines = out, t.dict, true, nil
}

// numbered writes the ids of b's strings to out without spelling those it knows.
// It reports false for a pattern that needs unescaping or lacks its quotes.
func (t *colInterner) numbered(b *storeio.ColumnBlock, out []int64) bool {
	var d *colDigits
	for i := range t.digits[:t.patterns] {
		p := &t.digits[i]
		if p.width == b.Width && bytes.Equal(p.prefix, b.Prefix) && bytes.Equal(p.suffix, b.Suffix) {
			d = p
			break
		}
	}
	if d == nil {
		if len(b.Prefix) == 0 || b.Prefix[0] != '"' || len(b.Suffix) == 0 ||
			bytes.IndexByte(b.Prefix, '\\') >= 0 || bytes.IndexByte(b.Suffix, '\\') >= 0 {
			return false
		}
		if t.patterns == len(t.digits) {
			t.digits = append(t.digits, colDigits{})
		}
		d = &t.digits[t.patterns]
		t.patterns++
		d.prefix, d.suffix = append(d.prefix[:0], b.Prefix...), append(d.suffix[:0], b.Suffix...)
		d.width = b.Width
	}
	for i, v := range b.Ints[:b.Count] {
		if uint64(v) < uint64(len(d.ids)) && d.ids[v] != 0 {
			out[i] = int64(d.ids[v] - 1)
			continue
		}
		t.spelled = appendColDigits(t.spelled[:0], b, v)
		id := t.id(colString{raw: t.spelled, text: t.spelled[1 : len(t.spelled)-1]})
		// The table stays within a few entries for each string that was seen.
		if uint64(v) >= uint64(len(d.ids)) && uint64(v) < uint64(4*t.texts.len()+4096) {
			d.ids = append(d.ids, make([]int32, int(v)+1-len(d.ids)/2)...)
		}
		if uint64(v) < uint64(len(d.ids)) {
			d.ids[v] = int32(id + 1)
		}
		out[i] = id
	}
	return true
}
