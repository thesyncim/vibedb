package distributedagg

import (
	"bytes"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"

	"github.com/cespare/xxhash/v2"

	"github.com/thesyncim/vibedb/internal/colwire"
	queryengine "github.com/thesyncim/vibedb/query"
)

// A group key is held and compared by column. Values that GROUP BY takes for
// equal have one form: a string's decoded bytes, and for a number the integer
// num and the least scale with value num/10^scale, or its canonical key bytes
// when that does not fit.
const (
	tagNull = iota
	tagBool
	tagString
	tagContainer
	tagLongNumber
	tagNumber // plus the scale
)

// hasText reports whether values of tag have a text, whose length is their num.
func hasText(tag uint8) bool { return tag >= tagString && tag <= tagLongNumber }

// keyValues is one key column of a page of rows, or of all groups.
type keyValues struct {
	tags  []uint8
	nums  []int64
	texts [][]byte // nil until a value has one
}

func (k *keyValues) reset(n int) {
	k.tags = slices.Grow(k.tags[:0], n)[:n]
	k.nums = slices.Grow(k.nums[:0], n)[:n]
	clear(k.texts[:cap(k.texts)])
	k.texts = k.texts[:0]
}

func (k *keyValues) setText(row int, tag uint8, text []byte) {
	if len(k.texts) == 0 {
		k.texts = slices.Grow(k.texts, len(k.tags))[:len(k.tags)]
	}
	k.tags[row], k.nums[row], k.texts[row] = tag, int64(len(text)), text
}

// KeyPage reads the keys of a page of rows by column and hashes them. Keys that
// GROUP BY takes for equal hash alike.
type KeyPage struct {
	page     []keyValues
	hashes   []uint64
	spell    []byte
	coder    queryengine.JSONGroupKeyEncoder
	salt     uint64
	seed     *maphash.Seed // nil for a hash that is the same in every process
	useLocal bool
	seeded   bool
	local    maphash.Seed
}

// Hashes returns the hash of the key columns of rows [from, from+n), the same
// in every process and valid until the next call. It fails if a key is not
// valid JSON.
func (p *KeyPage) Hashes(rows *colwire.Rows, columns []uint16, from, n int) ([]uint64, bool) {
	if len(p.page) != len(columns) {
		p.page = make([]keyValues, len(columns))
	}
	p.salt = 0x517cc1b727220a95
	p.begin(n)
	for k, column := range columns {
		if int(column) >= rows.Columns() || p.load(k, rows.Column(int(column))[from:from+n]) != n {
			return nil, false
		}
	}
	return p.hashes, true
}

// Release drops what the last page borrowed from its rows.
func (p *KeyPage) Release() {
	for k := range p.page {
		clear(p.page[k].texts[:cap(p.page[k].texts)])
	}
}

func (p *KeyPage) hashText(text []byte) uint64 {
	if p.useLocal {
		if !p.seeded {
			p.local = maphash.MakeSeed()
			p.seeded = true
		}
		return maphash.Bytes(p.local, text)
	}
	if p.seed == nil {
		return xxhash.Sum64(text)
	}
	return maphash.Bytes(*p.seed, text)
}

// groupTable numbers distinct keys in the order in which they first come.
type groupTable struct {
	KeyPage
	slots []uint64 // hash<<32 | id+1, open addressing; zero is empty
	keys  []keyValues
	n     int
	ids   []uint32
	idBuf [1]uint32
}

func newGroupTable(columns int) groupTable {
	return groupTable{
		KeyPage: KeyPage{page: make([]keyValues, columns), salt: 0x517cc1b727220a95, useLocal: true},
		keys:    make([]keyValues, columns),
	}
}

func mix(h, v uint64) uint64 {
	hi, lo := bits.Mul64(h^v, 0x9e3779b97f4a7c15)
	return hi ^ lo
}

// load reads key column k of a page and adds it to the rows' hashes. It
// returns how many rows it read: fewer than cells when the next is not JSON.
func (t *KeyPage) load(k int, cells []queryengine.Cell) int {
	page := &t.page[k]
	page.reset(len(cells))
	hashes := t.hashes[:len(cells)]
	for row := range cells {
		cell := &cells[row]
		if v, ok := cell.Int64(); ok {
			page.tags[row], page.nums[row] = tagNumber, v
			hashes[row] = mix(hashes[row], uint64(v))
			continue
		}
		if !t.loadCell(page, row, cell) {
			return row
		}
		h := mix(hashes[row], uint64(page.nums[row])+uint64(page.tags[row]-tagNumber)<<56)
		if hasText(page.tags[row]) {
			h = mix(h, t.hashText(page.texts[row]))
		}
		hashes[row] = h
	}
	return len(cells)
}

func (t *KeyPage) loadCell(page *keyValues, row int, cell *queryengine.Cell) bool {
	page.nums[row] = 0
	raw := trimJSONSpace(cell.Payload())
	switch cell.Kind() {
	case queryengine.TypeNull:
		page.tags[row] = tagNull
		return true
	case queryengine.TypeBool:
		page.tags[row] = tagBool
		if v, _ := cell.Bool(); v {
			page.nums[row] = 1
		}
		return true
	case queryengine.TypeString:
		if text, ok := cell.TextBytes(); ok {
			page.setText(row, tagString, text)
			return true
		}
	case queryengine.TypeNumber:
		if raw == nil {
			raw = cell.AppendJSON(nil)
		}
		if v, scale, ok := parseSmallDecimal(raw); ok {
			for scale > 0 && v%10 == 0 {
				v, scale = v/10, scale-1
			}
			page.tags[row], page.nums[row] = tagNumber+scale, v
			return true
		}
		if v, scale, ok := parseShortNumber(raw); ok {
			page.tags[row], page.nums[row] = tagNumber+scale, v
			return true
		}
		start := len(t.spell)
		var ok bool
		if t.spell, ok = t.coder.Append(t.spell, raw); ok {
			page.setText(row, tagLongNumber, t.spell[start:len(t.spell):len(t.spell)])
		}
		return ok
	}
	if len(raw) != 0 && (raw[0] == '{' || raw[0] == '[') {
		page.setText(row, tagContainer, raw)
		return true
	}
	// A JSON value that holds a scalar.
	scalar, err := queryengine.ParseJSONCell(raw)
	if err != nil || scalar.Kind() == cell.Kind() {
		return false
	}
	if v, ok := scalar.Int64(); ok {
		page.tags[row], page.nums[row] = tagNumber, v
		return true
	}
	return t.loadCell(page, row, &scalar)
}

// parseShortNumber reads any spelling of a number that is an int64, or an
// integer of at most 18 digits over a power of ten up to 10^18, with the least
// such power.
func parseShortNumber(b []byte) (value int64, scale uint8, ok bool) {
	negative := len(b) != 0 && b[0] == '-'
	if negative {
		b = b[1:]
	}
	var digits [19]byte
	n, zeros, exponent, point, some := 0, 0, 0, false, false
	i := 0
	for ; i < len(b); i++ {
		c := b[i]
		if c == '.' && !point {
			point = true
			continue
		}
		if c < '0' || c > '9' {
			break
		}
		some = true
		if point {
			exponent--
		}
		// Zeros count once a digit follows them.
		if c == '0' {
			if n != 0 {
				zeros++
			}
			continue
		}
		if n+zeros >= len(digits) {
			return 0, 0, false
		}
		for ; zeros > 0; zeros-- {
			digits[n] = '0'
			n++
		}
		digits[n] = c
		n++
	}
	if !some {
		return 0, 0, false
	}
	if i < len(b) {
		if b[i] != 'e' && b[i] != 'E' {
			return 0, 0, false
		}
		i++
		minus := i < len(b) && b[i] == '-'
		if i < len(b) && (minus || b[i] == '+') {
			i++
		}
		if i == len(b) || len(b)-i > 9 {
			return 0, 0, false
		}
		e := 0
		for ; i < len(b); i++ {
			if b[i] < '0' || b[i] > '9' {
				return 0, 0, false
			}
			e = e*10 + int(b[i]-'0')
		}
		if minus {
			e = -e
		}
		exponent += e
	}
	if n == 0 {
		return 0, 0, true
	}
	exponent += zeros
	magnitude := uint64(0)
	for _, c := range digits[:n] {
		magnitude = magnitude*10 + uint64(c-'0')
	}
	if exponent < 0 {
		if n > maxSmallScale || exponent < -maxSmallScale {
			return 0, 0, false
		}
		scale = uint8(-exponent)
	} else {
		if n+exponent > len(digits) {
			return 0, 0, false
		}
		for ; exponent > 0; exponent-- {
			magnitude *= 10
		}
	}
	if negative {
		if magnitude > 1<<63 {
			return 0, 0, false
		}
		return int64(-magnitude), scale, true
	}
	return int64(magnitude), scale, magnitude <= math.MaxInt64
}

// begin starts a page of n rows.
func (t *KeyPage) begin(n int) {
	t.hashes = slices.Grow(t.hashes[:0], n)[:n]
	for i := range t.hashes {
		t.hashes[i] = t.salt
	}
	t.spell = t.spell[:0]
}

// find fills ids for the page's first n rows. add is called before a row's key
// becomes group t.n, and its error ends the page at that row.
func (t *groupTable) find(n int, add func(row int) error) (int, error) {
	// Wait to allocate the hash table until a second group arrives.
	if t.n == 0 && n == 1 && len(t.slots) == 0 {
		t.ids = t.idBuf[:1]
		t.ids[0] = 0
		if err := add(0); err != nil {
			t.ids = nil
			return 0, err
		}
		for k := range t.keys {
			t.keys[k].append(&t.page[k], 0, 0)
		}
		t.n = 1
		return 1, nil
	}
	if t.n > 0 && len(t.slots) == 0 {
		t.grow(max(2*t.n, 64))
		t.rehashKeys()
	}
	t.ids = slices.Grow(t.ids[:0], n)[:n]
	single := len(t.keys) == 1
	for row := range n {
		if (t.n+1)*4 >= len(t.slots)*3 {
			t.grow(max(2*len(t.slots), 64))
		}
		hash := t.hashes[row] >> 32
		mask := uint64(len(t.slots) - 1)
		for at := hash & mask; ; at = (at + 1) & mask {
			slot := t.slots[at]
			if slot == 0 {
				if err := add(row); err != nil {
					return row, err
				}
				for k := range t.keys {
					t.keys[k].append(&t.page[k], row, t.n)
				}
				t.n++
				t.slots[at] = hash<<32 | uint64(t.n)
				t.ids[row] = uint32(t.n - 1)
				break
			}
			if slot>>32 != hash {
				continue
			}
			id := uint32(slot) - 1
			if single && t.keys[0].equal(id, &t.page[0], row) || !single && t.equal(id, row) {
				t.ids[row] = id
				break
			}
		}
	}
	return n, nil
}

func (t *groupTable) equal(id uint32, row int) bool {
	for k := range t.keys {
		if !t.keys[k].equal(id, &t.page[k], row) {
			return false
		}
	}
	return true
}

func (k *keyValues) equal(id uint32, page *keyValues, row int) bool {
	tag := page.tags[row]
	if k.tags[id] != tag || k.nums[id] != page.nums[row] {
		return false
	}
	return !hasText(tag) || page.nums[row] == 0 || bytes.Equal(k.texts[id], page.texts[row])
}

// append adds the page's row as group id. The caller has made texts own it.
func (k *keyValues) append(page *keyValues, row, id int) {
	k.tags = append(k.tags, page.tags[row])
	k.nums = append(k.nums, page.nums[row])
	if hasText(page.tags[row]) && page.nums[row] != 0 {
		for len(k.texts) < id {
			k.texts = append(k.texts, nil)
		}
		k.texts = append(k.texts, page.texts[row])
	} else if len(k.texts) != 0 {
		k.texts = append(k.texts, nil)
	}
}

func (t *groupTable) rehashKeys() {
	mask := uint64(len(t.slots) - 1)
	for id := range t.n {
		h := t.salt
		for k := range t.keys {
			kv := &t.keys[k]
			tag := kv.tags[id]
			h = mix(h, uint64(kv.nums[id])+uint64(tag-tagNumber)<<56)
			if hasText(tag) {
				h = mix(h, t.hashText(kv.texts[id]))
			}
		}
		hash := h >> 32
		for at := hash & mask; ; at = (at + 1) & mask {
			if t.slots[at] == 0 {
				t.slots[at] = hash<<32 | uint64(id+1)
				break
			}
		}
	}
}

func (t *groupTable) grow(size int) {
	slots := make([]uint64, size)
	mask := uint64(size - 1)
	for _, slot := range t.slots {
		if slot == 0 {
			continue
		}
		at := slot >> 32 & mask
		for slots[at] != 0 {
			at = (at + 1) & mask
		}
		slots[at] = slot
	}
	t.slots = slots
}

func (t *groupTable) reserve(n int) {
	size := max(len(t.slots), 64)
	for size*3 <= n*4 {
		size *= 2
	}
	if size > len(t.slots) {
		t.grow(size)
	}
	for k := range t.keys {
		t.keys[k].tags = slices.Grow(t.keys[k].tags, n)
		t.keys[k].nums = slices.Grow(t.keys[k].nums, n)
	}
}
