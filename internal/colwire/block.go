package colwire

import (
	"bytes"
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/fastconv"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

// How a colBuilder currently holds its string values.
const (
	strHeldPlain  = iota // strLens, strData
	strHeldCodes         // strCodes into dict
	strHeldDigits        // strCodes are the digit values of one template
)

// strDictionary interns string contents.
type strDictionary struct {
	data  []byte // '"' s0 '"' s1 '"' ...
	offs  []uint32
	lens  []int64
	keys  []stringKey
	table []uint32 // id+1, 0 when empty
	slots []uint32 // each id's slot in table
	// recent holds strings of up to 16 bytes met before, by hash.
	recent [64]recentString
}

type recentString struct {
	key stringKey
	n   int   // length, 0 when empty
	id  int64 // code
}

// stringKey is a string of up to 16 bytes, once its length is known, or else
// a hash of it.
type stringKey struct{ a, b uint64 }

func keyOf(s []byte, seed uint64) stringKey {
	n := len(s)
	switch {
	case n > 16:
		return stringKey{hashBytes(s, seed), 0}
	case n >= 8:
		return stringKey{binary.LittleEndian.Uint64(s), binary.LittleEndian.Uint64(s[n-8:])}
	case n >= 4:
		return stringKey{uint64(binary.LittleEndian.Uint32(s)), uint64(binary.LittleEndian.Uint32(s[n-4:]))}
	case n > 0:
		return stringKey{uint64(s[0]) | uint64(s[n/2])<<8 | uint64(s[n-1])<<16, 0}
	}
	return stringKey{}
}

// hash mixes the key and a length under the encoder's seed, which keeps
// crafted values from forcing long probe chains.
func (k stringKey) hash(n int, seed uint64) uint32 {
	const m = 0x9E3779B97F4A7C15
	h := (k.a ^ seed ^ uint64(n)<<56) * m
	h = (h ^ h>>29 ^ k.b) * m
	return uint32(h >> 32)
}

func (d *strDictionary) reset() {
	d.data = append(d.data[:0], '"')
	d.offs = d.offs[:0]
	d.lens = d.lens[:0]
	d.keys = d.keys[:0]
	clear(d.recent[:])
	// A few strings after a large dictionary must not pay for its table.
	if 8*len(d.slots) < len(d.table) {
		for _, slot := range d.slots {
			d.table[slot] = 0
		}
	} else {
		clear(d.table)
	}
	d.slots = d.slots[:0]
}

func (d *strDictionary) at(id int64) []byte {
	return d.data[d.offs[id] : int64(d.offs[id])+d.lens[id]]
}

func (d *strDictionary) intern(s []byte, seed uint64) int64 {
	if 2*len(d.lens) >= len(d.table) {
		d.grow(seed)
	}
	mask := uint32(len(d.table) - 1)
	key := keyOf(s, seed)
	slot := key.hash(len(s), seed) & mask
	for d.table[slot] != 0 {
		id := int64(d.table[slot] - 1)
		if d.keys[id] == key && d.lens[id] == int64(len(s)) && (len(s) <= 16 || bytes.Equal(d.at(id), s)) {
			return id
		}
		slot = (slot + 1) & mask
	}
	id := len(d.lens)
	d.table[slot] = uint32(id + 1)
	d.slots = append(d.slots, slot)
	d.offs = append(d.offs, uint32(len(d.data)))
	d.lens = append(d.lens, int64(len(s)))
	d.keys = append(d.keys, key)
	d.data = append(append(d.data, s...), '"')
	return int64(id)
}

func (d *strDictionary) grow(seed uint64) {
	d.table = make([]uint32, max(64, 2*len(d.table)))
	mask := uint32(len(d.table) - 1)
	for id := range d.lens {
		slot := d.keys[id].hash(int(d.lens[id]), seed) & mask
		for d.table[slot] != 0 {
			slot = (slot + 1) & mask
		}
		d.table[slot] = uint32(id + 1)
		d.slots[id] = slot
	}
}

// digitTemplate is a string column's fixed pattern: prefix, width digits,
// suffix, without the quotes. A pattern read from cells can have its digits
// anywhere; its prefix is then spreadDigits and a value is all of them.
type digitTemplate struct {
	text   []byte // prefix, width zeros, suffix
	words  []digitWord
	prefix int
	width  int
	digits int   // digit positions in text, the affixes' own included
	scale  int64 // a value's multiplier among all digit positions
	fixed  int64 // the affixes' digits at their positions
}

const spreadDigits = -1

// digitWord checks and reads eight bytes of a pattern with spread digits.
type digitWord struct {
	at                      int
	text, literals, numbers uint64
	// weights hold the place values of bytes j and j+4 in weights[j], so that
	// a multiplication adds both products in its upper half.
	weights [4]uint64
	scale   int64 // moves the digits before this word past its own
	own     int64 // the digits of text itself
}

// learn makes s the pattern: its digits stand for any digit. It reports
// false for a string without digits or outside the lengths it can check fast.
func (t *digitTemplate) learn(s []byte) bool {
	if len(s) < 8 || len(s) > 32 {
		return false
	}
	t.text = append(t.text[:0], s...)
	t.words = t.words[:0]
	t.prefix, t.width, t.digits, t.scale, t.fixed = spreadDigits, 0, 0, 1, 0
	for at := 0; at < len(s); at += 8 {
		w := digitWord{at: min(at, len(s)-8), scale: 1}
		w.text = binary.LittleEndian.Uint64(s[w.at:])
		for p := 7; p >= 0; p-- {
			if s[w.at+p]-'0' > 9 {
				w.literals |= 0xFF << (8 * p)
				continue
			}
			w.numbers |= 0x80 << (8 * p)
			if w.at+p >= at { // not read by the word before
				w.own += int64(s[w.at+p]-'0') * w.scale
				w.weights[p&3] |= uint64(w.scale) << (32 * (1 - p>>2))
				w.scale *= 10
				t.digits++
			}
		}
		t.words = append(t.words, w)
	}
	return t.digits > 0 && t.digits <= templateChunk
}

// appendValues appends the digits of the leading cells that are plain strings
// of the pattern, a word of all of them at a time.
func (t *digitTemplate) appendValues(dst []int64, cells []query.Cell) []int64 {
	n, size := 0, len(t.text)+2
	for n < len(cells) && len(query.CleanStringSpelling(&cells[n])) == size {
		n++
	}
	cells = cells[:n]
	at := len(dst)
	dst = slices.Grow(dst, n)[:at+n]
	out := dst[at:]
	clear(out)
	for i := range t.words {
		w := t.words[i]
		m0, m1, m2, m3 := w.weights[0], w.weights[1], w.weights[2], w.weights[3]
		// Neighbours often share a date: a word equal to the last is not read
		// again.
		last, sum := w.text, w.own
		for k := range cells {
			if x := binary.LittleEndian.Uint64(cells[k].Payload()[1+w.at:]); x != last {
				d := x ^ 0x3030303030303030
				// A digit leaves d's byte below 10, so adding 0x76 cannot
				// reach 0x80.
				if (x^w.text)&w.literals|(d&0x7F7F7F7F7F7F7F7F+0x7676767676767676|d)&w.numbers != 0 {
					cells = cells[:k]
					break
				}
				const pair = 0x000000FF000000FF
				last = x
				sum = int64(((d&pair)*m0 + (d>>8&pair)*m1 + (d>>16&pair)*m2 + (d>>24&pair)*m3) >> 32)
			}
			out[k] = out[k]*w.scale + sum
		}
		out = out[:len(cells)]
	}
	return dst[:at+len(cells)]
}

// appendText appends the string whose digits are v.
func (t *digitTemplate) appendText(dst []byte, v int64) []byte {
	if t.prefix != spreadDigits {
		dst = append(dst, t.text[:t.prefix]...)
		dst = appendPadded(dst, v, t.width)
		return append(dst, t.text[t.prefix+t.width:]...)
	}
	at := len(dst)
	dst = append(dst, t.text...)
	for i := len(dst) - 1; i >= at; i-- {
		if dst[i]-'0' <= 9 {
			dst[i] = '0' + byte(v%10)
			v /= 10
		}
	}
	return dst
}

// set describes the template of affixes that hold the enclosing quotes and
// reports whether its digits fit one chunk.
func (t *digitTemplate) set(prefix, suffix []byte, width int) bool {
	prefix, suffix = prefix[1:], suffix[:len(suffix)-1]
	if len(prefix)+width+len(suffix) > maxTemplateLen || width > templateChunk ||
		!plainContent(prefix) || !plainContent(suffix) {
		return false
	}
	t.text = append(t.text[:0], prefix...)
	for range width {
		t.text = append(t.text, '0')
	}
	t.text = append(t.text, suffix...)
	t.prefix, t.width, t.digits, t.scale, t.fixed = len(prefix), width, 0, 1, 0
	for i, c := range t.text {
		if c -= '0'; c <= 9 {
			if t.digits++; t.digits > templateChunk {
				return false
			}
			t.fixed = t.fixed*10 + int64(c)
			if i >= len(prefix)+width {
				t.scale *= 10
			}
		}
	}
	return true
}

func (t *digitTemplate) matches(prefix, suffix []byte, width int) bool {
	at := t.prefix + t.width
	return t.prefix != spreadDigits && width == t.width && bytes.Equal(prefix[1:], t.text[:t.prefix]) &&
		bytes.Equal(suffix[:len(suffix)-1], t.text[at:])
}

// AppendBlocks adds rows rows from typed column blocks; column c of the batch
// is blocks[outputs[c]]. It copies what it keeps.
func (e *Encoder) AppendBlocks(rows int, blocks []storeio.ColumnBlock, outputs []int) {
	for col, field := range outputs {
		e.appendBlock(col, rows, &blocks[field])
	}
	e.rows += rows
}

// AppendKeptBlocks is AppendBlocks for the kept of the rows whose bits are set
// in keep; nil keeps all of them. Columns must not be split by shape.
func (e *Encoder) AppendKeptBlocks(rows, kept int, keep []uint64, blocks []storeio.ColumnBlock, outputs []int) {
	if keep == nil {
		e.AppendBlocks(rows, blocks, outputs)
		return
	}
	if kept == 0 {
		return
	}
	keptIdxValid := false
	singleOut := len(outputs) == 1
	for col, field := range outputs {
		blk := &blocks[field]
		if blk.Count != 0 && blk.Nulls == nil && !keptIdxValid && !singleOut {
			e.keptIdx = BitmapFilterIndicesInto(e.keptIdx, keep, rows)
			keptIdxValid = true
		}
		e.keepBlock(blk, rows, kept, keep, keptIdxValid)
		e.appendBlock(col, kept, &e.kept)
	}
	e.rows += kept
}

// keepBlock copies the kept values of block into e.kept using reusable scratch.
func (e *Encoder) keepBlock(block *storeio.ColumnBlock, rows, kept int, keep []uint64, keptIdxValid bool) {
	k := &e.kept
	ints, codes, spans := k.Ints[:0], k.Codes[:0], k.Spans[:0]
	if block.Count == 0 {
		*k = storeio.ColumnBlock{}
		k.Ints, k.Codes, k.Spans = ints, codes, spans
		return
	}
	*k = *block
	if block.Nulls == nil {
		if !keptIdxValid {
			words := (rows + 63) >> 6
			switch block.Kind {
			case storeio.ColumnBlockInts, storeio.ColumnBlockDigits:
				ints = copyKeptDenseValues(ints, block.Ints, kept, keep[:words])
			case storeio.ColumnBlockDict:
				codes = copyKeptDenseValues(codes, block.Codes, kept, keep[:words])
			default:
				spans = copyKeptDenseValues(spans, block.Spans, kept, keep[:words])
			}
			k.Ints, k.Codes, k.Spans, k.Count = ints, codes, spans, len(ints)+len(codes)+len(spans)
			k.Nulls = nil
			return
		}
		idx := e.keptIdx
		switch block.Kind {
		case storeio.ColumnBlockInts, storeio.ColumnBlockDigits:
			ints = slices.Grow(ints, len(idx))[:len(idx)]
			src := block.Ints
			for i, r := range idx {
				ints[i] = src[r]
			}
		case storeio.ColumnBlockDict:
			codes = slices.Grow(codes, len(idx))[:len(idx)]
			src := block.Codes
			for i, r := range idx {
				codes[i] = src[r]
			}
		default:
			spans = slices.Grow(spans, len(idx))[:len(idx)]
			src := block.Spans
			for i, r := range idx {
				spans[i] = src[r]
			}
		}
		k.Ints, k.Codes, k.Spans, k.Count = ints, codes, spans, len(idx)
		k.Nulls = nil
		return
	}
	words := (rows + 63) >> 6
	outWords := (kept + 63) >> 6
	nulls := slices.Grow(e.keptNulls[:0], outWords)[:outWords]
	clear(nulls)
	switch block.Kind {
	case storeio.ColumnBlockInts, storeio.ColumnBlockDigits:
		ints = copyKeptNullValues(ints, block.Ints, kept, keep[:words], block.Nulls[:words], nulls)
	case storeio.ColumnBlockDict:
		codes = copyKeptNullValues(codes, block.Codes, kept, keep[:words], block.Nulls[:words], nulls)
	default:
		spans = copyKeptNullValues(spans, block.Spans, kept, keep[:words], block.Nulls[:words], nulls)
	}
	k.Ints, k.Codes, k.Spans, k.Count = ints, codes, spans, len(ints)+len(codes)+len(spans)
	k.Nulls, e.keptNulls = nulls, nulls
}

func copyKeptDenseValues[T any](dst, src []T, kept int, keep []uint64) []T {
	dst = slices.Grow(dst, kept)
	base := len(dst)
	out := dst[:base+kept]
	pos := base
	rowBase := 0
	for _, wanted := range keep {
		for left := wanted; left != 0; left &= left - 1 {
			out[pos] = src[rowBase+bits.TrailingZeros64(left)]
			pos++
		}
		rowBase += 64
	}
	return out[:pos]
}

func copyKeptNullValues[T any](dst, src []T, kept int, keep, nulls, outNulls []uint64) []T {
	dst = slices.Grow(dst, kept)
	base := len(dst)
	out := dst[:base+kept]
	pos := base
	row := 0
	first := 0
	for word := range keep {
		wanted := keep[word]
		nw := nulls[word]
		has := ^nw
		if wanted == 0 {
			first += bits.OnesCount64(has)
			continue
		}
		if nw == 0 {
			for left := wanted; left != 0; left &= left - 1 {
				at := bits.TrailingZeros64(left)
				out[pos] = src[first+at]
				pos++
			}
			row += bits.OnesCount64(wanted)
			first += 64
			continue
		}
		nn := wanted & has
		if nn == wanted {
			for left := wanted; left != 0; left &= left - 1 {
				at := bits.TrailingZeros64(left)
				out[pos] = src[first+bits.OnesCount64(has&(uint64(1)<<at-1))]
				pos++
			}
			row += bits.OnesCount64(wanted)
			first += bits.OnesCount64(has)
			continue
		}
		if nn == 0 {
			n := bits.OnesCount64(wanted)
			setNullRange(outNulls, row, n)
			row += n
			first += bits.OnesCount64(has)
			continue
		}
		for left := wanted; left != 0; left &= left - 1 {
			at := bits.TrailingZeros64(left)
			bit := uint64(1) << at
			if has&bit != 0 {
				out[pos] = src[first+bits.OnesCount64(has&(bit-1))]
				pos++
			} else {
				outNulls[row>>6] |= uint64(1) << (row & 63)
			}
			row++
		}
		first += bits.OnesCount64(has)
	}
	return out[:pos]
}

func setNullRange(dst []uint64, row, n int) {
	for n > 0 {
		off := row & 63
		chunk := min(n, 64-off)
		mask := ^uint64(0)
		if chunk < 64 {
			mask = (uint64(1) << chunk) - 1
		}
		dst[row>>6] |= mask << off
		row += chunk
		n -= chunk
	}
}

func (b *colBuilder) noteMany(k uint8, n int) {
	if n == 0 {
		return
	}
	if b.mask == 1<<k {
		b.nonNull += n
		return
	}
	b.noteSlow(k)
	if bits.OnesCount8(b.mask) == 1 {
		b.nonNull += n - 1
		return
	}
	for range n - 1 {
		b.noteSlow(k)
	}
}

// setNulls marks rows [from, from+rows) NULL where nulls has a bit, or all of them
// when it is nil.
func (b *colBuilder) setNulls(from, rows int, nulls []uint64) {
	need := (from + rows + 63) / 64
	if len(b.nulls) < need {
		prev := len(b.nulls)
		b.nulls = slices.Grow(b.nulls, need-prev)[:need]
		clear(b.nulls[prev:])
	}
	for r := 0; r < rows; r += 64 {
		word := ^uint64(0)
		if nulls != nil {
			word = nulls[r>>6]
		}
		if rows-r < 64 {
			word &= 1<<(rows-r) - 1
		}
		b.nullCount += bits.OnesCount64(word)
		at := from + r
		b.nulls[at>>6] |= word << (at & 63)
		if spill := word >> (64 - at&63); spill != 0 {
			b.nulls[at>>6+1] |= spill
		}
	}
}

func (e *Encoder) appendBlock(col, rows int, block *storeio.ColumnBlock) {
	b := &e.cols[col]
	if block.Count == 0 {
		b.setNulls(e.rows, rows, nil)
		return
	}
	switch block.Kind {
	case storeio.ColumnBlockInts:
		b.noteMany(kindInt, block.Count)
		b.ints = append(b.ints, block.Ints...)
		e.bound += 10 * block.Count
	case storeio.ColumnBlockDict:
		if !e.appendDictBlock(b, block) {
			e.appendBlockRows(col, rows, block)
			return
		}
	case storeio.ColumnBlockDigits:
		if !e.appendDigitsBlock(b, block) {
			e.appendBlockRows(col, rows, block)
			return
		}
	case storeio.ColumnBlockShape:
		e.appendShapeBlock(b, rows, block)
		return
	default:
		e.appendBlockRows(col, rows, block)
		return
	}
	if block.Nulls != nil {
		b.setNulls(e.rows, rows, block.Nulls)
	}
}

// appendDictBlock maps the entries the block's rows use to the column's
// dictionary once and the rows by code. It declines when one of them is not
// a plain string.
func (e *Encoder) appendDictBlock(b *colBuilder, block *storeio.ColumnBlock) bool {
	remap, longest, ok := e.mapDict(b, block)
	if !ok {
		return false
	}
	b.noteMany(kindString, block.Count)
	at := len(b.strCodes)
	b.strCodes = append(b.strCodes, block.Codes...)
	for i, code := range b.strCodes[at:] {
		b.strCodes[at+i] = remap[code]
	}
	e.bound += (longest + 10) * block.Count
	return true
}

// mapDict returns the column's code of every entry the block's rows use, and
// the longest of these, valid until the next call.
func (e *Encoder) mapDict(b *colBuilder, block *storeio.ColumnBlock) (remap []int64, longest int, ok bool) {
	if len(b.strLens) != 0 || b.strHeld == strHeldDigits {
		return nil, 0, false
	}
	remap = slices.Grow(e.remap[:0], len(block.Entries))[:len(block.Entries)]
	e.remap = remap
	clear(remap)
	for _, code := range block.Codes {
		if remap[code] != 0 {
			continue
		}
		entry := block.Entries[code]
		if len(entry) < 2 || entry[0] != '"' || entry[len(entry)-1] != '"' || !plainContent(entry[1:len(entry)-1]) {
			return nil, 0, false
		}
		longest = max(longest, len(entry))
		remap[code] = -1
	}
	if b.strHeld == strHeldPlain {
		b.strHeld = strHeldCodes
		b.dict.reset()
	}
	for code, used := range remap {
		if used != 0 {
			entry := block.Entries[code]
			remap[code] = b.dict.intern(entry[1:len(entry)-1], e.seed)
		}
	}
	return remap, longest, true
}

func (e *Encoder) appendDigitsBlock(b *colBuilder, block *storeio.ColumnBlock) bool {
	if !e.holdDigits(b, block) {
		return false
	}
	b.noteMany(kindString, block.Count)
	b.strCodes = append(b.strCodes, block.Ints...)
	e.bound += (len(b.tmpl.text) + 10) * block.Count
	return true
}

// holdDigits makes b hold its strings as digits of the block's pattern.
func (e *Encoder) holdDigits(b *colBuilder, block *storeio.ColumnBlock) bool {
	if len(b.strLens) != 0 || b.strHeld == strHeldCodes {
		return false
	}
	if b.strHeld == strHeldPlain {
		if !b.tmpl.set(block.Prefix, block.Suffix, block.Width) {
			return false
		}
		b.strHeld = strHeldDigits
		return true
	}
	return b.tmpl.matches(block.Prefix, block.Suffix, block.Width)
}

// appendBlockRows adds a block value by value from its JSON spellings.
func (e *Encoder) appendBlockRows(col, rows int, block *storeio.ColumnBlock) {
	b := &e.cols[col]
	k := 0
	for r := range rows {
		if block.Nulls != nil && block.Nulls[r>>6]>>(r&63)&1 != 0 {
			e.addNull(b)
			continue
		}
		e.addSpelling(b, e.blockSpelling(block, k))
		k++
	}
}

// blockSpelling returns value k's JSON spelling, valid until the next call.
func (e *Encoder) blockSpelling(block *storeio.ColumnBlock, k int) []byte {
	switch block.Kind {
	case storeio.ColumnBlockInts:
		e.spell = slices.Grow(e.spell[:0], 24)
		n := putInt(e.spell[:24], block.Ints[k])
		e.spell = e.spell[:n]
	case storeio.ColumnBlockDict:
		return block.Entries[block.Codes[k]]
	case storeio.ColumnBlockDigits:
		e.spell = append(e.spell[:0], block.Prefix...)
		e.spell = appendPadded(e.spell, block.Ints[k], block.Width)
		e.spell = append(e.spell, block.Suffix...)
	default:
		span := block.Spans[k]
		return block.Data[span.Start:span.End]
	}
	return e.spell
}

func appendPadded(dst []byte, v int64, width int) []byte {
	at := len(dst)
	dst = slices.Grow(dst, width)[:at+width]
	to := dst[at:]
	u := uint64(v)
	for len(to) >= 2 {
		pair := u % 100 * 2
		u /= 100
		to[len(to)-2], to[len(to)-1] = fastconv.DigitPairs[pair], fastconv.DigitPairs[pair+1]
		to = to[:len(to)-2]
	}
	if len(to) != 0 {
		to[0] = byte('0' + u%10)
	}
	return dst
}

// flattenStrings rewrites coded string values as plain ones, so any string
// can follow them.
func (b *colBuilder) flattenStrings() {
	held := b.strHeld
	if held == strHeldPlain {
		return
	}
	b.strHeld = strHeldPlain
	for _, code := range b.strCodes {
		at := len(b.strData)
		if held == strHeldCodes {
			b.strData = append(b.strData, b.dict.at(code)...)
		} else {
			b.strData = b.tmpl.appendText(b.strData, code)
		}
		n := len(b.strData) - at
		b.strData = append(b.strData, '"')
		b.strLens = append(b.strLens, int64(n))
		b.strMinLen = min(b.strMinLen, n)
		b.strMaxLen = max(b.strMaxLen, n)
	}
	b.strCodes = b.strCodes[:0]
}

// AppendSpellings adds one row from exact JSON spellings, nil for NULL;
// column c of the batch is values[outputs[c]].
func (e *Encoder) AppendSpellings(values [][]byte, outputs []int) {
	for col, field := range outputs {
		if raw := values[field]; len(raw) != 0 {
			e.AppendSpelling(col, raw)
		} else {
			e.AppendNull(col)
		}
	}
	e.EndRow()
}
