package colwire

import (
	"encoding/binary"
	"math/bits"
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
	// symbolNoWidth is a bit no symbol's width has.
	symbolNoWidth = 1 << 7

	// A shorter section does not repay the work of training a table.
	minSymbolSection = 32 << 10
	// symbolSample is how many bytes the table is trained on, taken in runs
	// from all over the section.
	symbolSample    = 4096
	symbolSampleOf  = 16 // of the section, at least half of symbolSample
	symbolSampleRun = 128
	symbolRounds    = 3
	maxSymbolGain   = 1<<11 - 1
	maxSymbolSkip   = 15

	// Stretches coded side by side, and the bytes of each.
	symbolLanes = 4
	symbolLane  = 1 << 10

	symbolHashSlots = 1 << 10
	symbolPairSlots = 1 << 12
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

// symbolTable finds the longest symbol at a position: one of three bytes or
// more through a hash of its first three, else one of two, else one byte. The
// lookup does not branch, for which of the three it is cannot be predicted,
// and the tables fit the first-level cache.
type symbolTable struct {
	syms []symbol
	long [symbolHashSlots]longSymbol
	pair [symbolPairSlots]pairSymbol
	one  [256]uint32 // match
}

// longSymbol matches a word whose bytes agree with val once drop bits are
// shifted out. It is empty when match is zero, and then val is a word of
// another slot, which cannot match either.
type longSymbol struct {
	val   uint64
	match uint32
	drop  uint32
}

// pairSymbol is a match and, from bit 32 on, the two bytes and pairUsed. Zero
// is empty.
type pairSymbol uint64

const pairUsed = 1 << 16

type symbolCount struct {
	symbol
	count uint32
}

// symbolMemory is what one column's sections taught the encoder. It is good
// for one stream: a table holds text, and a pooled encoder's next stream may
// answer someone else's query.
type symbolMemory struct {
	stream  uint64
	syms    []symbol
	share   int // coded size expected of the section trained on, in 1/1024
	skip    int // sections to pass by without a look
	backoff int
}

type symbolGain struct {
	symbol
	gain int
}

type symbolCoder struct {
	table  symbolTable
	sample []byte
	counts []symbolCount // hash table, 1<<(64-shift) slots
	shift  uint
	found  []symbolGain
	gains  [maxSymbolGain + 1]int32
	out    []byte
	lanes  [symbolLanes][2*symbolLane + 2]byte
}

// symbolHash hashes the first three bytes of val and pairHash the first two:
// the shift in the multiplier drops the rest.
func symbolHash(val uint64) uint32 {
	return uint32(val) * (hashMultiplier << 8 & (1<<32 - 1)) >> (32 - 10)
}

func pairHash(val uint64) uint32 {
	return uint32(val) * (hashMultiplier << 16 & (1<<32 - 1)) >> (32 - 12)
}

const hashMultiplier = 2654435761

func newSymbolCoder() *symbolCoder {
	c := new(symbolCoder)
	for i := range c.table.long {
		c.table.long[i].val = emptyWord(uint32(i))
	}
	return c
}

// emptyWord returns a word that does not hash to slot.
func emptyWord(slot uint32) uint64 {
	if slot == symbolHash(0) {
		return 1
	}
	return 0
}

func (t *symbolTable) clear() {
	for _, s := range t.syms {
		switch s.n {
		case 1:
		case 2:
			t.pair[pairHash(s.val)] = 0
		default:
			t.long[symbolHash(s.val)] = longSymbol{val: emptyWord(symbolHash(s.val))}
		}
	}
	for i := range t.one {
		t.one[i] = matchNone
	}
	t.syms = t.syms[:0]
}

// add gives s the next code. It drops s when a symbol of its class has the
// same hash.
func (t *symbolTable) add(s symbol) {
	switch s.n {
	case 1:
	case 2:
		if t.pair[pairHash(s.val)] != 0 {
			return
		}
	default:
		if t.long[symbolHash(s.val)].match != 0 {
			return
		}
	}
	t.syms = append(t.syms, s)
	t.set(len(t.syms) - 1)
}

// set enters the symbol with the given code into the lookup tables.
func (t *symbolTable) set(code int) {
	s := t.syms[code]
	m := uint32(code) | uint32(s.n)<<matchWidthShift
	switch s.n {
	case 1:
		t.one[s.val] = m
	case 2:
		t.pair[pairHash(s.val)] = pairSymbol((s.val|pairUsed)<<32 | uint64(m))
	default:
		t.long[symbolHash(s.val)] = longSymbol{s.val, m, 64 - 8*uint32(s.n)}
	}
}

// match returns the packed match of the longest symbol at the start of word.
//
// It stays out of line because the compiler turns its tests into branches when
// it is inlined into the coding loop. Text mispredicts them about once a code,
// which costs twice what the calls do.
//
//go:noinline
func (t *symbolTable) match(word uint64) uint32 {
	m := t.one[uint8(word)]
	pair, long := t.pair[pairHash(word)], &t.long[symbolHash(word)]
	// Loaded ahead of its test, longMatch is a conditional move, not a branch.
	longMatch := long.match
	if pair>>32 == pairSymbol(uint16(word))|pairUsed {
		m = uint32(pair)
	}
	if (word^long.val)<<(long.drop&63) == 0 {
		m = longMatch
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
	h := (s.val ^ uint64(s.n)<<59) * 0x9E3779B97F4A7C15 >> c.shift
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
		h = (h + 1) & uint64(len(c.counts)-1)
	}
}

// prepare readies a table for data and returns the coded size it expects,
// table included. The last table of the column serves again while it fits.
func (c *symbolCoder) prepare(data []byte, m *symbolMemory) int {
	c.takeSample(data)
	if len(m.syms) != 0 {
		c.table.clear()
		for _, s := range m.syms {
			c.table.add(s)
		}
		if n := c.estimate(len(data)); share(n, len(data)) <= m.share+m.share/8 {
			return n
		}
	}
	n := c.train(len(data))
	// Codes go out in the order the section lists the symbols.
	t := &c.table
	slices.SortStableFunc(t.syms, func(a, b symbol) int { return a.n - b.n })
	for code := range t.syms {
		t.set(code)
	}
	m.syms, m.share = append(m.syms[:0], t.syms...), share(n, len(data))
	return n
}

func share(n, of int) int { return int(int64(n) << 10 / int64(of)) }

func (c *symbolCoder) takeSample(data []byte) {
	c.sample = c.sample[:0]
	want := min(symbolSample, max(symbolSample/2, len(data)/symbolSampleOf))
	if len(data) <= want {
		c.sample = append(c.sample, data...)
		return
	}
	runs := want / symbolSampleRun
	for i := range runs {
		at := i * (len(data) - symbolSampleRun) / (runs - 1)
		c.sample = append(c.sample, data[at:at+symbolSampleRun]...)
	}
}

// train builds a table from the sample and returns the size it expects of a
// section of size bytes. It stops early, returning size, when the sample
// holds too few repeats.
func (c *symbolCoder) train(size int) int {
	sample := c.sample
	// Every token of the sample can be counted once itself and once with its
	// neighbour, and the tokens are symbols or single bytes.
	c.shift = uint(64 - bits.Len(uint(len(sample)+maxSymbols+256)))
	slots := 1 << (64 - c.shift)
	if cap(c.counts) < slots {
		c.counts = make([]symbolCount, slots)
	}
	c.counts = c.counts[:slots]
	t := &c.table
	t.clear()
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
		c.choose()
		// The first round finds pairs. Text they leave this long will not halve.
		if round == 0 && c.estimate(size) > size*3/4 {
			return size
		}
	}
	return c.estimate(size)
}

// choose fills the table with the counted symbols that gain the most. It
// buckets them by gain instead of sorting thousands of candidates.
func (c *symbolCoder) choose() {
	clear(c.gains[:])
	c.found = c.found[:0]
	for i := range c.counts {
		// Once in the sample is chance, and the table has to be sent.
		if f := &c.counts[i]; f.count > 1 {
			g := f.gain()
			c.gains[g]++
			c.found = append(c.found, symbolGain{f.symbol, g})
		}
	}
	// at[g] is where bucket g starts, counting down from the largest gain.
	total := int32(0)
	for g := len(c.gains) - 1; g >= 0; g-- {
		c.gains[g], total = total, total+c.gains[g]
	}
	// Collisions drop some, so rank more than fit.
	var ranked [2 * maxSymbols]symbol
	for _, f := range c.found {
		if at := c.gains[f.gain]; at < int32(len(ranked)) {
			ranked[at] = f.symbol
			c.gains[f.gain]++
		}
	}
	t := &c.table
	t.clear()
	for _, s := range ranked[:min(len(c.found), len(ranked))] {
		if len(t.syms) == maxSymbols {
			break
		}
		t.add(s)
	}
}

// gain is what the symbol saves over escaped bytes. Single bytes count for
// more: without them everything rare costs an escape.
func (f *symbolCount) gain() int {
	n := f.n
	if n == 1 {
		n = 8
	}
	return min(int(f.count)*n, maxSymbolGain)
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

// estimateSection returns about how many bytes data takes as a section.
func (e *Encoder) estimateSection(data []byte, m *symbolMemory) int {
	if len(data) < e.symbolsFrom {
		return len(data)
	}
	e.recall(m)
	return e.coder().prepare(data, m)
}

// recall empties m when another stream filled it.
func (e *Encoder) recall(m *symbolMemory) {
	if m.stream != e.stream {
		*m = symbolMemory{stream: e.stream, syms: m.syms[:0]}
	}
}

func (e *Encoder) coder() *symbolCoder {
	if e.symbols == nil {
		e.symbols = newSymbolCoder()
	}
	return e.symbols
}

// symbolLimit is the most a section of n bytes may take as codes. The work is
// per code, so a code has to save a byte and a half: compact text costs a
// shard little next to the bytes it saves, while comments over a large
// vocabulary or random digits would cost it more than the JSON rows did.
func symbolLimit(n int) int { return n * 2 / 5 }

// appendSymbols appends data as a symbol section when symbolLimit allows, and
// reports whether it did.
func (e *Encoder) appendSymbols(dst, data []byte, m *symbolMemory) ([]byte, bool) {
	e.recall(m)
	if m.skip > 0 {
		m.skip--
		return dst, false
	}
	out, ok := e.codeSymbols(dst, data, m)
	if ok {
		m.backoff = 0
	} else {
		m.backoff = min(2*m.backoff+1, maxSymbolSkip)
		m.skip = m.backoff
	}
	return out, ok
}

func (e *Encoder) codeSymbols(dst, data []byte, m *symbolMemory) ([]byte, bool) {
	limit := symbolLimit(len(data))
	c := e.coder()
	t := &c.table
	if c.prepare(data, m) > limit {
		return dst, false
	}
	c.out = c.out[:0]
	for rest := data; len(rest) != 0; {
		if len(c.out) >= limit {
			return dst, false
		}
		n := min(len(rest), symbolLanes*symbolLane)
		c.code(rest[:n])
		rest = rest[n:]
	}
	n := len(c.out)
	if n+t.size()+uvarintLen(uint64(n)) >= limit {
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
	return append(dst, c.out...), true
}

// code appends the codes of data, at most symbolLanes*symbolLane bytes, to
// c.out. Where a match starts depends on the one before it, so one stretch
// leaves the processor waiting; four stretches side by side do not.
func (c *symbolCoder) code(data []byte) {
	t := &c.table
	var in, end, out [symbolLanes]int
	size := (len(data) + symbolLanes - 1) / symbolLanes
	for l := range in {
		in[l], end[l] = min(l*size, len(data)), min((l+1)*size, len(data))
	}
	if size > 8 && end[3]-in[3] > 8 {
		// Reads stop eight bytes before a stretch ends, and the masks, which
		// change nothing, tell the compiler that every index is in range.
		b0, b1, b2, b3 := data[in[0]:end[0]], data[in[1]:end[1]], data[in[2]:end[2]], data[in[3]:end[3]]
		o0, o1, o2, o3 := &c.lanes[0], &c.lanes[1], &c.lanes[2], &c.lanes[3]
		const mask = 2*symbolLane - 1
		var i0, i1, i2, i3, n0, n1, n2, n3 uint
		for i0+8 <= uint(len(b0)) && i1+8 <= uint(len(b1)) && i2+8 <= uint(len(b2)) && i3+8 <= uint(len(b3)) {
			w0 := binary.LittleEndian.Uint64(b0[i0 : i0+8])
			w1 := binary.LittleEndian.Uint64(b1[i1 : i1+8])
			w2 := binary.LittleEndian.Uint64(b2[i2 : i2+8])
			w3 := binary.LittleEndian.Uint64(b3[i3 : i3+8])
			m0, m1, m2, m3 := t.match(w0), t.match(w1), t.match(w2), t.match(w3)
			o0[n0&mask], o0[(n0+1)&mask] = byte(m0), byte(w0)
			o1[n1&mask], o1[(n1+1)&mask] = byte(m1), byte(w1)
			o2[n2&mask], o2[(n2+1)&mask] = byte(m2), byte(w2)
			o3[n3&mask], o3[(n3+1)&mask] = byte(m3), byte(w3)
			n0 += 1 + uint(m0>>matchEscapeShift)
			n1 += 1 + uint(m1>>matchEscapeShift)
			n2 += 1 + uint(m2>>matchEscapeShift)
			n3 += 1 + uint(m3>>matchEscapeShift)
			i0 += uint(m0 >> matchWidthShift & 15)
			i1 += uint(m1 >> matchWidthShift & 15)
			i2 += uint(m2 >> matchWidthShift & 15)
			i3 += uint(m3 >> matchWidthShift & 15)
		}
		in[0], in[1], in[2], in[3] = in[0]+int(i0), in[1]+int(i1), in[2]+int(i2), in[3]+int(i3)
		out = [symbolLanes]int{int(n0), int(n1), int(n2), int(n3)}
	}
	for l := range in {
		i, n, o := in[l], out[l], &c.lanes[l]
		for i < end[l] {
			m := t.match(load(data, i))
			width, ok := matchWidth(m, end[l]-i)
			if !ok {
				m, width = matchNone, 1
			}
			o[n], o[n+1] = byte(m), data[i]
			n += 1 + int(m>>matchEscapeShift)
			i += width
		}
		c.out = append(c.out, o[:n]...)
	}
}

// unpackSymbols expands the section behind r, whose sizes packedSection
// checked, to exactly dst.
func (d *Decoder) unpackSymbols(r *reader, dst []byte) bool {
	r.u8()
	lens := r.bytes(8)
	vals, widths := &d.symbolVals, &d.symbolLens
	code := 0
	for i, n := range lens {
		for range n {
			raw := r.bytes(i + 1)
			if r.bad {
				return false
			}
			vals[code], widths[code] = load(raw, 0), uint8(i+1)
			code++
		}
	}
	for c := code; c < len(widths); c++ {
		widths[c] = symbolNoWidth
	}
	n := r.uvarint()
	src := r.bytes(int(n))
	if r.bad {
		return false
	}
	at, i := 0, 0
	// Four codes give 32 bytes at most. Escapes and codes the section does not
	// define have a width of symbolNoWidth and leave this loop.
	for len(src)-i >= 4 && len(dst)-at >= 32 {
		c := binary.LittleEndian.Uint32(src[i:])
		c0, c1, c2, c3 := uint8(c), uint8(c>>8), uint8(c>>16), uint8(c>>24)
		w0, w1, w2, w3 := widths[c0], widths[c1], widths[c2], widths[c3]
		if (w0|w1|w2|w3)&symbolNoWidth == 0 {
			out := dst[at : at+32]
			at1 := int(w0) & 15
			at2 := at1 + int(w1)&15
			at3 := at2 + int(w2)&15
			binary.LittleEndian.PutUint64(out, vals[c0])
			binary.LittleEndian.PutUint64(out[at1:], vals[c1])
			binary.LittleEndian.PutUint64(out[at2:], vals[c2])
			binary.LittleEndian.PutUint64(out[at3:], vals[c3])
			at += at3 + int(w3)
			i += 4
			continue
		}
		c0 = src[i]
		i++
		if int(c0) < code {
			binary.LittleEndian.PutUint64(dst[at:], vals[c0])
			at += int(widths[c0])
			continue
		}
		if c0 != symbolEscape {
			return false
		}
		dst[at] = src[i]
		at++
		i++
	}
	for i < len(src) {
		c := src[i]
		i++
		if int(c) < code {
			w := int(widths[c])
			if len(dst)-at >= 8 {
				binary.LittleEndian.PutUint64(dst[at:], vals[c])
			} else {
				if w > len(dst)-at {
					return false
				}
				var word [8]byte
				binary.LittleEndian.PutUint64(word[:], vals[c])
				copy(dst[at:], word[:w])
			}
			at += w
			continue
		}
		if c != symbolEscape || i == len(src) || at == len(dst) {
			return false
		}
		dst[at] = src[i]
		at++
		i++
	}
	return at == len(dst)
}
