package driver

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/orderedkey"
)

// Dense integer keys are implicit. Each non-key column stores only its
// values. A page widens independently when a larger integer arrives, so a
// single outlier never recodes the rest of the table. For increasing sparse
// keys only the suffix after the first gap stores offsets.
type memoryColumns struct {
	schema  *schemaMeta
	keys    *memoryTextKeys
	fields  []memoryField // sorted in the same order as the flat insert encoder
	primary int
	gap     int // first nonconsecutive key, zero if all keys are implicit
}

type memoryField struct {
	name   string
	prefix []byte // quoted key and colon, including the leading separator
	pages  []integerPage
	text   *memoryDictionary
	// lo and hi bound a declared integer width; a value outside defers the
	// statement to the ordinary writer, which reports 22003. For VARCHAR(n)
	// hi is n: a longer text in bytes defers the same way.
	lo, hi int64
}

const columnPageRows = 4096

type integerPage struct {
	data   []byte
	rows   uint16
	width  uint8
	shared bool
}

// Text values are keyed by decoded text. Both the text and its exact JSON
// belong to the dictionary, never to the caller's argument buffer.
type memoryDictionary struct {
	codes  bytemap.Table[uint32]
	values []query.Cell
	raw    []byte
}

// Keep at most one small set of empty buffers per session. TRUNCATE must
// release large tables, old dictionary entries and any snapshot references.
const maxRecycledColumnBytes = 256 << 10

func (d *memoryColumns) resetForReuse() bool {
	left := maxRecycledColumnBytes
	if keys := d.keys; keys != nil {
		if keys.sharedSlabs {
			return false
		}
		left -= 4*cap(keys.slots) + 24*cap(keys.slabs)
		for _, p := range keys.slabs {
			left -= cap(p)
			if left < 0 {
				return false
			}
		}
	}
	for i := range d.fields {
		f := &d.fields[i]
		left -= cap(f.prefix) + len(f.name) + cap(f.pages)*32
		if t := f.text; t != nil {
			// Include the cells and an allowance for the dictionary map.
			left -= cap(t.raw) + cap(t.values)*128
		}
		for _, p := range f.pages {
			left -= cap(p.data)
			if p.shared || left < 0 {
				return false
			}
		}
	}
	if left < 0 {
		return false
	}
	d.gap = 0
	if keys := d.keys; keys != nil {
		clear(keys.slots)
		keys.count = 0
	}
	for i := range d.fields {
		if t := d.fields[i].text; t != nil {
			t.codes.Reset()
			clear(t.values)
			t.values = t.values[:0]
			t.raw = t.raw[:0]
		}
	}
	return true
}

func (d *memoryDictionary) code(s string) (uint64, bool) {
	if id, ok := d.codes.GetString(s); ok {
		return uint64(id), true
	}
	if len(d.values) == 256 || len(s) > maxColumnTextBytes {
		return 0, false
	}
	start := len(d.raw)
	d.raw = appendJSONString(d.raw, s)
	cell, err := query.ParseJSONCell(d.raw[start:len(d.raw):len(d.raw)])
	if err != nil {
		return 0, false
	}
	owned, _ := cell.Text()
	id := len(d.values)
	d.codes.PutString(owned, uint32(id))
	d.values = append(d.values, cell)
	return uint64(id), true
}

func (d *memoryColumns) clone() *memoryColumns {
	cp := &memoryColumns{schema: d.schema, fields: slices.Clone(d.fields), primary: d.primary, gap: d.gap}
	if d.keys != nil {
		cp.keys = d.keys.clone()
	}
	for i := range cp.fields {
		f := &cp.fields[i]
		for j := range f.pages {
			f.pages[j].shared = true
		}
		f.pages = slices.Clone(f.pages)
		if t := f.text; t != nil {
			// A saved dictionary can still borrow bytes after a later TRUNCATE.
			t.raw = nil
			dict := &memoryDictionary{values: slices.Clone(t.values)}
			if n := t.codes.Len(); n > 0 {
				dict.codes.Reserve(n)
				t.codes.Iterate(func(key []byte, val uint32) bool {
					dict.codes.Put(key, val)
					return true
				})
			}
			f.text = dict
		}
	}
	return cp
}

func (p *integerPage) value(at int) uint64 {
	switch p.width {
	case 2:
		return uint64(p.data[at>>2] >> ((at & 3) * 2) & 3)
	case 4:
		return uint64(p.data[at>>1] >> ((at & 1) * 4) & 15)
	case 8:
		return uint64(p.data[at])
	case 16:
		return uint64(binary.LittleEndian.Uint16(p.data[at*2:]))
	case 32:
		return uint64(binary.LittleEndian.Uint32(p.data[at*4:]))
	default:
		return binary.LittleEndian.Uint64(p.data[at*8:])
	}
}

func (p *integerPage) put(at int, v uint64) {
	switch p.width {
	case 2:
		shift := (at & 3) * 2
		p.data[at>>2] = p.data[at>>2]&^(3<<shift) | byte(v)<<shift
	case 4:
		shift := (at & 1) * 4
		p.data[at>>1] = p.data[at>>1]&^(15<<shift) | byte(v)<<shift
	case 8:
		p.data[at] = byte(v)
	case 16:
		binary.LittleEndian.PutUint16(p.data[at*2:], uint16(v))
	case 32:
		binary.LittleEndian.PutUint32(p.data[at*4:], uint32(v))
	default:
		binary.LittleEndian.PutUint64(p.data[at*8:], v)
	}
}

func (f *memoryField) set(row int, v uint64) {
	idx := row / columnPageRows
	if idx == len(f.pages) {
		f.pages = append(f.pages, integerPage{})
	}
	p := &f.pages[idx]
	at := row % columnPageRows
	if p.shared || at >= int(p.rows) || bits.Len64(v) > int(p.width) {
		p.grow(v, f.text != nil, idx == 0, at)
	}
	p.put(at, v)
}

// Grow the first page gradually for small tables. Later pages start full
// sized. Only a wider value or the first write to a snapshot page copies it.
func (p *integerPage) grow(v uint64, dictionary, first bool, at int) {
	prev := *p
	p.shared = false
	if p.width == 0 {
		p.width = 8
		if dictionary {
			p.width = 2
		}
	}
	for bits.Len64(v) > int(p.width) {
		p.width *= 2
	}
	if at >= int(p.rows) {
		p.rows = columnPageRows
		if first {
			p.rows = max(64, prev.rows*2)
		}
	}
	p.data = make([]byte, int(p.rows)*int(p.width)/8)
	if p.width == prev.width {
		copy(p.data, prev.data)
		return
	}
	for i := 0; i < int(prev.rows); i++ {
		p.put(i, prev.value(i))
	}
}

func (f *memoryField) code(row int) uint64 {
	return f.pages[row/columnPageRows].value(row % columnPageRows)
}

func (d *memoryColumns) integer(col, row int, first int64) int64 {
	if col == d.primary {
		return d.id(row, first)
	}
	v := d.fields[col].code(row)
	return int64(v>>1) ^ -int64(v&1)
}

func (d *memoryColumns) id(row int, first int64) int64 {
	id := first + int64(row)
	if d.gap > 0 && row >= d.gap {
		id += int64(d.fields[d.primary].code(row - d.gap))
	}
	return id
}

func (d *memoryColumns) appendID(row int, first, id int64) bool {
	if d.gap == 0 && id == first+int64(row) {
		return true
	}
	if id <= d.id(row-1, first) {
		return false
	}
	if d.gap == 0 {
		d.gap = row
	}
	d.fields[d.primary].set(row-d.gap, uint64(id-first-int64(row)))
	return true
}

func (d *memoryColumns) idRow(first int64, count int, id int64) int {
	if d.gap == 0 || id-first < int64(d.gap) {
		if uint64(id-first) < uint64(count) {
			return int(id - first)
		}
		return -1
	}
	lo, hi := d.gap, count
	for lo < hi {
		mid := lo + (hi-lo)/2
		k := d.id(mid, first)
		if k < id {
			lo = mid + 1
		} else if k > id {
			hi = mid
		} else {
			return mid
		}
	}
	return -1
}

func (m *memoryRows) columnRow(id int64) int {
	return m.columns.idRow(m.first, m.count, id)
}

func (d *memoryColumns) appendDocument(dst []byte, row int, first int64) []byte {
	for i := range d.fields {
		f := &d.fields[i]
		dst = append(dst, f.prefix...)
		if i == d.primary && d.keys != nil {
			dst = d.keys.appendJSON(dst, row)
		} else if f.text != nil {
			dst = append(dst, f.text.values[f.code(row)].Payload()...)
		} else {
			dst = strconv.AppendInt(dst, d.integer(i, row, first), 10)
		}
	}
	return append(dst, '}')
}

// Expressions and RETURNING run through the general SQL evaluator. Keep a
// point edit in columns if its validated result differs only in the exact
// bytes of one integer. Unchanged bytes include all field delimiters.
func (m *memoryRows) replaceInteger(row int, name string, old, doc []byte) bool {
	d := m.columns
	col := d.index(name)
	if col < 0 || col == d.primary || d.fields[col].text != nil {
		return false
	}
	field := &d.fields[col]
	pos := bytes.Index(old, field.prefix)
	if pos < 0 {
		return false
	}
	start := pos + len(field.prefix)
	end := start + int(flatIntBytes(d.integer(col, row, m.first)))
	next := end + len(doc) - len(old)
	if end > len(old) || next <= start || !bytes.Equal(doc[:start], old[:start]) || !bytes.Equal(doc[next:], old[end:]) {
		return false
	}
	cell, err := query.ParseJSONCell(doc[start:next])
	n, ok := cell.Int64()
	if err != nil || !ok {
		return false
	}
	var buf [20]byte
	if !bytes.Equal(strconv.AppendInt(buf[:0], n, 10), doc[start:next]) {
		return false
	}
	m.heap = nil
	m.moveUnique(row, old, doc)
	field.set(row, uint64(n<<1)^uint64(n>>63))
	return true
}

func (d *memoryColumns) orderedKey(dst []byte, row int, first int64) []byte {
	if d.keys != nil {
		var raw [maxPageKeyBytes]byte
		dst, _ = orderedkey.AppendString(dst, d.keys.appendKey(raw[:0], row), orderedkey.Ascending)
		return dst
	}
	var buf [20]byte
	dst, _ = orderedkey.AppendNumber(dst, strconv.AppendInt(buf[:0], d.id(row, first), 10), orderedkey.Ascending)
	return dst
}

// The general scanner may retain a row after yield returns. Append into
// non-overlapping chunks so a scan never needs a permanent second copy.
func (d *memoryColumns) all(first int64, count int, yield func(string, []byte) bool) {
	var data []byte
	for i := 0; i < count; i++ {
		if len(data) >= memoryPageBytes || cap(data)-len(data) < 64 {
			data = make([]byte, 0, memoryPageBytes)
		}
		start := len(data)
		data = d.orderedKey(data, i, first)
		middle := len(data)
		data = d.appendDocument(data, i, first)
		if !yield(byteview.String(data[start:middle]), data[middle:len(data):len(data)]) {
			return
		}
	}
}

// A mutation outside the column layout can use the general writer without
// a second index or an overlay. This transition preserves insertion order.
func (m *memoryRows) unpack() {
	var out memoryRows
	out.order = make([]memoryRow, 0, m.count)
	if m.columns.gap > 0 || m.columns.keys != nil {
		size := 8
		for size*3/4 < m.count {
			size *= 2
		}
		out.rebuild(size)
	}
	var key, doc []byte
	for i := 0; i < m.count; i++ {
		key = m.columns.orderedKey(key[:0], i, m.first)
		doc = m.columns.appendDocument(doc[:0], i, m.first)
		out.insert(byteview.String(key), doc)
	}
	out.unique = m.unique // every row kept its position
	*m = out
}
