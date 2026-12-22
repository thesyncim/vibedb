package colwire

import (
	"bytes"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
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
	table []uint32 // id+1, 0 when empty
	slots []uint32 // each id's slot in table
}

func (d *strDictionary) reset() {
	d.data = append(d.data[:0], '"')
	d.offs = d.offs[:0]
	d.lens = d.lens[:0]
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
	slot := uint32(hashBytes(s, seed)) & mask
	for d.table[slot] != 0 {
		id := int64(d.table[slot] - 1)
		if bytes.Equal(d.at(id), s) {
			return id
		}
		slot = (slot + 1) & mask
	}
	id := len(d.lens)
	d.table[slot] = uint32(id + 1)
	d.slots = append(d.slots, slot)
	d.offs = append(d.offs, uint32(len(d.data)))
	d.lens = append(d.lens, int64(len(s)))
	d.data = append(append(d.data, s...), '"')
	return int64(id)
}

func (d *strDictionary) grow(seed uint64) {
	d.table = make([]uint32, max(64, 2*len(d.table)))
	mask := uint32(len(d.table) - 1)
	for id := range d.lens {
		slot := uint32(hashBytes(d.at(int64(id)), seed)) & mask
		for d.table[slot] != 0 {
			slot = (slot + 1) & mask
		}
		d.table[slot] = uint32(id + 1)
		d.slots[id] = slot
	}
}

// digitTemplate is a string column's fixed pattern: prefix, width digits,
// suffix, without the quotes.
type digitTemplate struct {
	text   []byte // prefix, width zeros, suffix
	prefix int
	width  int
	digits int   // digit positions in text, the affixes' own included
	scale  int64 // a value's multiplier among all digit positions
	fixed  int64 // the affixes' digits at their positions
}

// set describes the template of affixes that hold the enclosing quotes and
// reports whether its digits fit one chunk.
func (t *digitTemplate) set(prefix, suffix []byte, width int) bool {
	prefix, suffix = prefix[1:], suffix[:len(suffix)-1]
	if len(prefix)+width+len(suffix) > maxTemplateLen || width > templateChunk ||
		bytes.IndexByte(prefix, '\\') >= 0 || bytes.IndexByte(suffix, '\\') >= 0 {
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
	return width == t.width && bytes.Equal(prefix[1:], t.text[:t.prefix]) &&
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

// setNulls marks rows [from, from+rows) NULL where present has no bit.
func (b *colBuilder) setNulls(from, rows int, present []uint64) {
	for len(b.nulls) < (from+rows+63)/64 {
		b.nulls = append(b.nulls, 0)
	}
	for r := 0; r < rows; r += 64 {
		word := ^uint64(0)
		if present != nil {
			word = ^present[r>>6]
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
	default:
		e.appendBlockRows(col, rows, block)
		return
	}
	if block.Present != nil {
		b.setNulls(e.rows, rows, block.Present)
	}
}

// appendDictBlock maps the entries the block's rows use to the column's
// dictionary once and the rows by code. It declines when one of them is not
// a plain string.
func (e *Encoder) appendDictBlock(b *colBuilder, block *storeio.ColumnBlock) bool {
	if len(b.strLens) != 0 || b.strHeld == strHeldDigits {
		return false
	}
	if cap(e.remap) < len(block.Entries) {
		e.remap = make([]int64, len(block.Entries))
	}
	remap := e.remap[:len(block.Entries)]
	clear(remap)
	longest := 0
	for _, code := range block.Codes {
		if remap[code] != 0 {
			continue
		}
		entry := block.Entries[code]
		if len(entry) < 2 || entry[0] != '"' || bytes.IndexByte(entry, '\\') >= 0 {
			return false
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
	b.noteMany(kindString, block.Count)
	at := len(b.strCodes)
	b.strCodes = append(b.strCodes, block.Codes...)
	for i, code := range b.strCodes[at:] {
		b.strCodes[at+i] = remap[code]
	}
	e.bound += (longest + 10) * block.Count
	return true
}

func (e *Encoder) appendDigitsBlock(b *colBuilder, block *storeio.ColumnBlock) bool {
	if len(b.strLens) != 0 || b.strHeld == strHeldCodes {
		return false
	}
	if b.strHeld == strHeldPlain {
		if !b.tmpl.set(block.Prefix, block.Suffix, block.Width) {
			return false
		}
		b.strHeld = strHeldDigits
	} else if !b.tmpl.matches(block.Prefix, block.Suffix, block.Width) {
		return false
	}
	b.noteMany(kindString, block.Count)
	b.strCodes = append(b.strCodes, block.Ints...)
	e.bound += (len(b.tmpl.text) + 10) * block.Count
	return true
}

// appendBlockRows adds a block value by value from its JSON spellings.
func (e *Encoder) appendBlockRows(col, rows int, block *storeio.ColumnBlock) {
	b := &e.cols[col]
	k := 0
	for r := range rows {
		if block.Present != nil && block.Present[r>>6]>>(r&63)&1 == 0 {
			e.addNull(b)
			continue
		}
		switch block.Kind {
		case storeio.ColumnBlockDict:
			e.addSpelling(b, block.Entries[block.Codes[k]])
		case storeio.ColumnBlockDigits:
			e.spell = append(e.spell[:0], block.Prefix...)
			e.spell = appendPadded(e.spell, block.Ints[k], block.Width)
			e.addSpelling(b, append(e.spell, block.Suffix...))
		default:
			span := block.Spans[k]
			e.addSpelling(b, block.Data[span.Start:span.End])
		}
		k++
	}
}

func appendPadded(dst []byte, v int64, width int) []byte {
	at := len(dst)
	for range width {
		dst = append(dst, '0')
	}
	for i := at + width - 1; i >= at; i-- {
		dst[i] = byte('0' + v%10)
		v /= 10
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
			t := &b.tmpl
			b.strData = append(b.strData, t.text[:t.prefix]...)
			b.strData = appendPadded(b.strData, code, t.width)
			b.strData = append(b.strData, t.text[t.prefix+t.width:]...)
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
