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

const (
	swarOnes    = uint64(0x0101010101010101)
	swarHigh    = uint64(0x8080808080808080)
	swissH2Mask = uint64(0x7f)
)

func matchH2Word(word, h2Broadcast uint64) uint64 {
	x := word ^ h2Broadcast
	return (x - swarOnes) &^ x & swarHigh
}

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
	if len(k.texts) > 0 {
		clear(k.texts)
		k.texts = k.texts[:0]
	}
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
		if len(p.page[k].texts) > 0 {
			clear(p.page[k].texts)
		}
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
// Uses an 8-way SWAR H2 SwissTable (ctrl: 1 uint64 per 8 slots = 1 B/slot,
// entries: 1 uint32 per slot = 4 B/slot, 87.5% max load = 5.71 B/group vs
// 10.67 B/group for []uint64 at 75% load). Both slices are pointer-free (noscan).
type groupTable struct {
	KeyPage
	ctrl    []uint64 // 8 control bytes per word; 0x80 = empty, 0..0x7f = H2
	entries []uint32 // len = len(ctrl)*8; group id
	keys    []keyValues
	n       int
	ids     []uint32
	idBuf   [1]uint32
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
	tags := page.tags
	nums := page.nums
	salt := t.salt
	first := k == 0
	for row := range cells {
		cell := &cells[row]
		h := salt
		if !first {
			h = hashes[row]
		}
		if v, ok := cell.Int64(); ok {
			tags[row], nums[row] = tagNumber, v
			hashes[row] = mix(h, uint64(v))
			continue
		}
		if !t.loadCell(page, row, cell) {
			return row
		}
		h = mix(h, uint64(nums[row])+uint64(tags[row]-tagNumber)<<56)
		if hasText(tags[row]) && nums[row] != 0 {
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
			var numBuf [64]byte
			raw = cell.AppendJSON(numBuf[:0])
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

// begin starts a page of n rows. Column 0 initializes hashes directly from salt.
func (t *KeyPage) begin(n int) {
	t.hashes = slices.Grow(t.hashes[:0], n)[:n]
	t.spell = t.spell[:0]
}

func (t *groupTable) resetTable() {
	t.n = 0
	for i := range t.ctrl {
		t.ctrl[i] = swarHigh
	}
	for k := range t.keys {
		kv := &t.keys[k]
		kv.tags = kv.tags[:0]
		kv.nums = kv.nums[:0]
		if len(kv.texts) > 0 {
			clear(kv.texts)
			kv.texts = kv.texts[:0]
		}
	}
}

// find fills ids for the page's first n rows. add is called before a row's key
// becomes group t.n, and its error ends the page at that row.
func (t *groupTable) find(n int, add func(row int) error) (int, error) {
	// Wait to allocate the hash table until a second group arrives.
	if t.n == 0 && n == 1 && len(t.ctrl) == 0 {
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
	if len(t.ctrl) == 0 {
		t.grow(max(2*t.n, 64))
	}
	t.ids = slices.Grow(t.ids[:0], n)[:n]
	single := len(t.keys) == 1
	ctrl := t.ctrl
	entries := t.entries
	hashes := t.hashes[:n]
	ids := t.ids[:n]
	gMask := uint64(len(ctrl) - 1)
	growAt := len(ctrl) * 7
	if single && len(t.page[0].texts) == 0 && len(t.keys[0].texts) == 0 {
		pTags := t.page[0].tags[:n]
		pNums := t.page[0].nums[:n]
		k0 := &t.keys[0]
		kTags := k0.tags
		kNums := k0.nums
		for row := range n {
			if t.n >= growAt {
				t.grow(max(len(entries)*2, 64))
				ctrl = t.ctrl
				entries = t.entries
				gMask = uint64(len(ctrl) - 1)
				growAt = len(ctrl) * 7
			}
			full := hashes[row]
			h2 := full & swissH2Mask
			h2b := h2 * swarOnes
			pTag := pTags[row]
			pNum := pNums[row]
			g := (full >> 7) & gMask
			for {
				w := ctrl[g]
				for m := matchH2Word(w, h2b); m != 0; m &= m - 1 {
					slot := (int(g) << 3) + (bits.TrailingZeros64(m) >> 3)
					id := entries[slot]
					if kTags[id] == pTag && kNums[id] == pNum {
						ids[row] = id
						goto nextRowNum
					}
				}
				if emp := w & swarHigh; emp != 0 {
					sh := bits.TrailingZeros64(emp) &^ 7
					slot := (int(g) << 3) + (sh >> 3)
					if err := add(row); err != nil {
						return row, err
					}
					kTags = append(kTags, pTag)
					kNums = append(kNums, pNum)
					k0.tags, k0.nums = kTags, kNums
					newID := uint32(t.n)
					t.n++
					ctrl[g] = (w &^ (uint64(0xff) << sh)) | (h2 << sh)
					entries[slot] = newID
					ids[row] = newID
					goto nextRowNum
				}
				g = (g + 1) & gMask
			}
		nextRowNum:
		}
		return n, nil
	}

	if single && len(t.page[0].texts) == n && len(t.keys[0].texts) == t.n {
		pTags := t.page[0].tags[:n]
		pNums := t.page[0].nums[:n]
		pTexts := t.page[0].texts[:n]
		k0 := &t.keys[0]
		kTags := k0.tags
		kNums := k0.nums
		kTexts := k0.texts
		for row := range n {
			if t.n >= growAt {
				t.grow(max(len(entries)*2, 64))
				ctrl = t.ctrl
				entries = t.entries
				gMask = uint64(len(ctrl) - 1)
				growAt = len(ctrl) * 7
			}
			full := hashes[row]
			h2 := full & swissH2Mask
			h2b := h2 * swarOnes
			pTag := pTags[row]
			pNum := pNums[row]
			pTxt := pTexts[row]
			g := (full >> 7) & gMask
			for {
				w := ctrl[g]
				for m := matchH2Word(w, h2b); m != 0; m &= m - 1 {
					slot := (int(g) << 3) + (bits.TrailingZeros64(m) >> 3)
					id := entries[slot]
					if kTags[id] == pTag && kNums[id] == pNum && (!hasText(pTag) || pNum == 0 || bytes.Equal(kTexts[id], pTxt)) {
						ids[row] = id
						goto nextRowStr
					}
				}
				if emp := w & swarHigh; emp != 0 {
					sh := bits.TrailingZeros64(emp) &^ 7
					slot := (int(g) << 3) + (sh >> 3)
					if err := add(row); err != nil {
						return row, err
					}
					kTags = append(kTags, pTag)
					kNums = append(kNums, pNum)
					if hasText(pTag) && pNum != 0 {
						kTexts = append(kTexts, pTexts[row])
					} else {
						kTexts = append(kTexts, nil)
					}
					k0.tags, k0.nums, k0.texts = kTags, kNums, kTexts
					newID := uint32(t.n)
					t.n++
					ctrl[g] = (w &^ (uint64(0xff) << sh)) | (h2 << sh)
					entries[slot] = newID
					ids[row] = newID
					goto nextRowStr
				}
				g = (g + 1) & gMask
			}
		nextRowStr:
		}
		return n, nil
	}

	for row := range n {
		if t.n >= growAt {
			t.grow(max(len(entries)*2, 64))
			ctrl = t.ctrl
			entries = t.entries
			gMask = uint64(len(ctrl) - 1)
			growAt = len(ctrl) * 7
		}
		full := hashes[row]
		h2 := full & swissH2Mask
		h2b := h2 * swarOnes
		g := (full >> 7) & gMask
		for {
			w := ctrl[g]
			for m := matchH2Word(w, h2b); m != 0; m &= m - 1 {
				slot := (int(g) << 3) + (bits.TrailingZeros64(m) >> 3)
				id := entries[slot]
				if single && t.keys[0].equal(id, &t.page[0], row) || !single && t.equal(id, row) {
					ids[row] = id
					goto nextRowGen
				}
			}
			if emp := w & swarHigh; emp != 0 {
				sh := bits.TrailingZeros64(emp) &^ 7
				slot := (int(g) << 3) + (sh >> 3)
				if err := add(row); err != nil {
					return row, err
				}
				for k := range t.keys {
					t.keys[k].append(&t.page[k], row, t.n)
				}
				newID := uint32(t.n)
				t.n++
				ctrl[g] = (w &^ (uint64(0xff) << sh)) | (h2 << sh)
				entries[slot] = newID
				ids[row] = newID
				goto nextRowGen
			}
			g = (g + 1) & gMask
		}
	nextRowGen:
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

func (t *groupTable) insertKeyHash(id uint32, full uint64) {
	ctrl := t.ctrl
	entries := t.entries
	h2 := full & swissH2Mask
	gMask := uint64(len(ctrl) - 1)
	for g := (full >> 7) & gMask; ; g = (g + 1) & gMask {
		w := ctrl[g]
		if emp := w & swarHigh; emp != 0 {
			sh := bits.TrailingZeros64(emp) &^ 7
			slot := (int(g) << 3) + (sh >> 3)
			ctrl[g] = (w &^ (uint64(0xff) << sh)) | (h2 << sh)
			entries[slot] = id
			return
		}
	}
}

func (t *groupTable) rehashKeys() {
	for id := range t.n {
		h := t.salt
		for k := range t.keys {
			kv := &t.keys[k]
			tag := kv.tags[id]
			h = mix(h, uint64(kv.nums[id])+uint64(tag-tagNumber)<<56)
			if hasText(tag) && kv.nums[id] != 0 {
				h = mix(h, t.hashText(kv.texts[id]))
			}
		}
		t.insertKeyHash(uint32(id), h)
	}
}

func (t *groupTable) grow(size int) {
	if size < 64 {
		size = 64
	}
	words := size >> 3
	ctrl := make([]uint64, words)
	for i := range ctrl {
		ctrl[i] = swarHigh
	}
	t.ctrl = ctrl
	t.entries = make([]uint32, size)
	t.rehashKeys()
}

func (t *groupTable) reserve(n int) {
	size := max(len(t.entries), 64)
	for (size*7)>>3 <= n {
		size *= 2
	}
	if size > len(t.entries) {
		t.grow(size)
	}
	for k := range t.keys {
		t.keys[k].tags = slices.Grow(t.keys[k].tags, n)
		t.keys[k].nums = slices.Grow(t.keys[k].nums, n)
	}
}
