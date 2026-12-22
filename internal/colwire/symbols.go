package colwire

import (
	"encoding/binary"
	"slices"
)

// A symbol section replaces frequent byte runs with one-byte codes, after
// FSST (Boncz, Neumann, Leis, VLDB 2020): up to 255 symbols of one to eight
// bytes, and an escape before any byte no symbol covers. The table is trained
// on a sample of the section it codes and travels with it, so no text of one
// result can show up in another.
//
//	section = u8 2, u8 symbols, 8 bytes: symbols of length 1..8,
//	          symbol bytes in that order, uvarint coded length, codes

const (
	maxSymbols   = 255
	symbolEscape = 255

	// A shorter section cannot pay for a table.
	minSymbolSection = 512
	// symbolSample is how many bytes the table is trained on, taken in runs
	// from all over the section.
	symbolSample    = 4096
	symbolSampleRun = 128
	symbolRounds    = 4

	symbolHashSlots  = 1 << 10
	symbolCountSlots = 1 << 13 // more than the symbols and pairs of a sample
)

type symbol struct {
	val uint64 // bytes, first in the low byte
	n   int
}

func (s symbol) mask() uint64 { return ^uint64(0) >> (64 - 8*uint(s.n)) }

// A match packs what the coder does next: the code in the low byte, the bytes
// of input it covers in the next four bits, and then whether that input byte
// has to follow the code because no symbol covers it.
const (
	matchWidthShift  = 8
	matchEscapeShift = 12
	matchNone        = symbolEscape | 1<<matchWidthShift | 1<<matchEscapeShift
)

func packMatch(code, n int) uint32 { return uint32(code) | uint32(n)<<matchWidthShift }

// symbolTable finds the longest symbol at a position: one of three bytes or
// more through a hash of its first three, else one of two, else one byte. The
// lookup does not branch: which of the three it is cannot be predicted.
type symbolTable struct {
	syms  []symbol
	long  [symbolHashSlots]longSymbol
	short []uint32 // match by the first two bytes
}

// longSymbol is empty when no word gives val under mask.
type longSymbol struct {
	val, mask uint64
	match     uint32
}

type symbolCount struct {
	symbol
	count uint32
}

type symbolCoder struct {
	table  symbolTable
	sample []byte
	counts []symbolCount
	found  []symbolCount
	out    []byte
}

func symbolHash(val uint64) uint32 {
	return uint32(val&0xFFFFFF) * 2654435761 >> (32 - 10)
}

func (t *symbolTable) clear() {
	t.syms = t.syms[:0]
	for i := range t.long {
		t.long[i] = longSymbol{val: 1}
	}
}

// add gives s the next code. It reports false when a symbol with the same
// first three bytes is there already.
func (t *symbolTable) add(s symbol) bool {
	code := len(t.syms)
	if s.n >= 3 {
		slot := &t.long[symbolHash(s.val)]
		if slot.mask != 0 {
			return false
		}
		*slot = longSymbol{s.val, s.mask(), packMatch(code, s.n)}
	}
	t.syms = append(t.syms, s)
	return true
}

// index fills the table of short symbols. A two-byte symbol wins over the
// one-byte symbol it starts with.
func (t *symbolTable) index() {
	var one [256]uint32
	for i := range one {
		one[i] = matchNone
	}
	for code, s := range t.syms {
		if s.n == 1 {
			one[s.val] = packMatch(code, 1)
		}
	}
	if t.short == nil {
		t.short = make([]uint32, 1<<16)
	}
	for hi := 0; hi < 1<<16; hi += 256 {
		copy(t.short[hi:hi+256], one[:])
	}
	for code, s := range t.syms {
		if s.n == 2 {
			t.short[s.val] = packMatch(code, 2)
		}
	}
}

// match returns the packed match of the longest symbol at the start of word.
func (t *symbolTable) match(word uint64) uint32 {
	long := &t.long[symbolHash(word)]
	m := t.short[uint16(word)]
	if word&long.mask == long.val {
		m = long.match
	}
	return m
}

// matchWidth returns the input bytes m covers, at most left: a word read near
// the end is padded with zeros, which a symbol may match.
func matchWidth(m uint32, left int) (n int, ok bool) {
	n = int(m >> matchWidthShift & 15)
	return n, n <= left && m>>matchEscapeShift == 0
}

// load reads up to eight bytes of data at i.
func load(data []byte, i int) uint64 {
	if len(data)-i >= 8 {
		return binary.LittleEndian.Uint64(data[i:])
	}
	var w [8]byte
	copy(w[:], data[i:])
	return binary.LittleEndian.Uint64(w[:])
}

func (c *symbolCoder) note(s symbol) {
	h := (s.val ^ uint64(s.n)<<59) * 0x9E3779B97F4A7C15 >> (64 - 13)
	for {
		slot := &c.counts[h]
		if slot.count == 0 {
			*slot = symbolCount{s, 1}
			return
		}
		if slot.symbol == s {
			slot.count++
			return
		}
		h = (h + 1) % symbolCountSlots
	}
}

// train builds a table for data and returns the coded size it expects,
// table included. It gives up, returning len(data), when data holds too few
// repeats to save an eighth.
func (c *symbolCoder) train(data []byte) int {
	c.sample = c.sample[:0]
	if len(data) <= symbolSample {
		c.sample = append(c.sample, data...)
	} else {
		const runs = symbolSample / symbolSampleRun
		for i := range runs {
			at := i * (len(data) - symbolSampleRun) / (runs - 1)
			c.sample = append(c.sample, data[at:at+symbolSampleRun]...)
		}
	}
	if c.counts == nil {
		c.counts = make([]symbolCount, symbolCountSlots)
	}
	sample := c.sample
	t := &c.table
	t.clear()
	t.index()
	for round := range symbolRounds {
		clear(c.counts)
		var prev symbol
		for i := 0; i < len(sample); {
			word := load(sample, i)
			n, ok := matchWidth(t.match(word), len(sample)-i)
			if !ok {
				n = 1
			}
			s := symbol{val: word, n: n}
			s.val &= s.mask()
			c.note(s)
			if prev.n != 0 && prev.n < 8 {
				joined := symbol{val: prev.val | s.val<<(8*uint(prev.n)), n: min(8, prev.n+n)}
				c.note(joined)
			}
			prev = s
			i += n
		}
		c.found = c.found[:0]
		for _, f := range c.counts {
			// Once in the sample is chance, and the table has to be sent.
			if f.count > 1 {
				c.found = append(c.found, f)
			}
		}
		slices.SortFunc(c.found, func(a, b symbolCount) int {
			if d := b.gain() - a.gain(); d != 0 {
				return d
			}
			if a.n != b.n {
				return b.n - a.n
			}
			if a.val < b.val {
				return -1
			}
			return 1
		})
		t.clear()
		for _, f := range c.found {
			if len(t.syms) == maxSymbols {
				break
			}
			t.add(f.symbol)
		}
		t.index()
		// Bytes that do not repeat after two rounds will not later.
		if round == 1 && c.estimate(len(data)) > len(data)-len(data)/8 {
			return len(data)
		}
	}
	return c.estimate(len(data))
}

// gain is what the symbol saves over escaped bytes. Single bytes count for
// more: without them everything rare costs an escape.
func (f *symbolCount) gain() int {
	if f.n == 1 {
		return int(f.count) * 8
	}
	return int(f.count) * f.n
}

// estimate codes the sample and scales the result to size bytes.
func (c *symbolCoder) estimate(size int) int {
	coded := 0
	for i := 0; i < len(c.sample); {
		n, ok := matchWidth(c.table.match(load(c.sample, i)), len(c.sample)-i)
		if !ok {
			n = 1
			coded++
		}
		coded++
		i += n
	}
	return c.table.size() + int(int64(coded)*int64(size)/int64(len(c.sample)))
}

func (t *symbolTable) size() int {
	n := 9
	for _, s := range t.syms {
		n += s.n
	}
	return n
}

// appendSymbols appends data as a symbol section when that saves an eighth of
// it, and reports whether it did.
func (e *Encoder) appendSymbols(dst, data []byte) ([]byte, bool) {
	limit := len(data) - len(data)/8
	c := &e.symbols
	if c.train(data) > limit {
		return dst, false
	}
	// Codes go out in the order the section lists the symbols.
	t := &c.table
	slices.SortStableFunc(t.syms, func(a, b symbol) int { return a.n - b.n })
	for code, s := range t.syms {
		if s.n >= 3 {
			t.long[symbolHash(s.val)].match = packMatch(code, s.n)
		}
	}
	t.index()
	if cap(c.out) < limit+2 {
		c.out = make([]byte, limit+2)
	}
	out := c.out[:limit+2]
	n, i := 0, 0
	for i+8 <= len(data) && n < limit {
		word := binary.LittleEndian.Uint64(data[i:])
		m := t.match(word)
		out[n+1] = byte(word)
		out[n] = byte(m)
		n += 1 + int(m>>matchEscapeShift)
		i += int(m >> matchWidthShift & 15)
	}
	for i < len(data) && n < limit {
		m := t.match(load(data, i))
		width, ok := matchWidth(m, len(data)-i)
		if !ok {
			m, width = matchNone, 1
		}
		out[n+1] = data[i]
		out[n] = byte(m)
		n += 1 + int(m>>matchEscapeShift)
		i += width
	}
	if i < len(data) || n+t.size()+uvarintLen(uint64(n)) >= limit {
		return dst, false
	}
	dst = append(dst, sectionSymbols, byte(len(t.syms)))
	var lens [8]byte
	for _, s := range t.syms {
		lens[s.n-1]++
	}
	dst = append(dst, lens[:]...)
	for _, s := range t.syms {
		var w [8]byte
		binary.LittleEndian.PutUint64(w[:], s.val)
		dst = append(dst, w[:s.n]...)
	}
	dst = binary.AppendUvarint(dst, uint64(n))
	return append(dst, out[:n]...), true
}

// readSymbols expands a symbol section of size bytes into the arena.
func (d *Decoder) readSymbols(r *reader, size int) []byte {
	count := int(r.u8())
	lens := r.bytes(8)
	if r.bad {
		return nil
	}
	total := 0
	for _, n := range lens {
		total += int(n)
	}
	if total != count || count > maxSymbols {
		r.bad = true
		return nil
	}
	vals, widths := &d.symbolVals, &d.symbolLens
	code := 0
	for i, n := range lens {
		for range n {
			raw := r.bytes(i + 1)
			if r.bad {
				return nil
			}
			vals[code], widths[code] = load(raw, 0), uint8(i+1)
			code++
		}
	}
	n := r.uvarint()
	// A code stands for eight bytes at most.
	if r.bad || n > uint64(len(r.b)-r.off) || uint64(size) > 8*n || !d.spend(r, size) {
		r.bad = true
		return nil
	}
	src := r.bytes(int(n))
	d.reserve(size)
	start := len(d.arena)
	dst := d.arena[start : start+size : start+size]
	at, i := 0, 0
	for i < len(src) {
		c := src[i]
		i++
		if int(c) < code {
			w := int(widths[c])
			if len(dst)-at >= 8 {
				binary.LittleEndian.PutUint64(dst[at:], vals[c])
			} else {
				if w > len(dst)-at {
					r.bad = true
					return nil
				}
				var word [8]byte
				binary.LittleEndian.PutUint64(word[:], vals[c])
				copy(dst[at:], word[:w])
			}
			at += w
			continue
		}
		if c != symbolEscape || i == len(src) || at == len(dst) {
			r.bad = true
			return nil
		}
		dst[at] = src[i]
		at++
		i++
	}
	if at != size {
		r.bad = true
		return nil
	}
	d.arena = d.arena[:start+size]
	return dst
}
