package driver

import (
	"encoding/binary"
	"hash/maphash"
	"slices"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibejson/x/byteview"
)

// memoryRows stores either typed columns or a pointer-free row directory.
// Both representations preserve insertion order. The directory uses
// one-based hash slots and stores keys beside values in byte pages.
// The session is single-consumer. There are no concurrent readers to fence.
type memoryRows struct {
	columns    *memoryColumns
	heap       *heapCopy        // the rows as the query engine reads them, nil after a change
	unique     *uniqueDirectory // who holds each unique value, nil until a write asks
	order      []memoryRow
	slots      []int
	pages      []memoryPage
	seed       maphash.Seed
	count      int
	first      int64  // starting key of the consecutive integer prefix
	tail, free uint32 // one-based page numbers
}

// Small rows never cross a page. An oversized value owns a whole page and
// has end == 0. SQL bounds the encoded key and document before publication.
type memoryRow struct {
	page       uint32
	start, end uint16
}

const memoryPageBytes = 4096

type memoryPage struct {
	data []byte
	live int
	next uint32
}

// Snapshots own their directories and share published bytes. Drop the
// writable tail in the snapshot. Point edits replace shared rows until
// the transaction and its savepoints have been released.
func (m *memoryRows) clone() memoryRows {
	cp := *m
	cp.heap = nil
	cp.unique = m.unique.clone()
	if m.columns != nil {
		cp.columns = m.columns.clone()
		return cp
	}
	cp.order = slices.Clone(m.order)
	cp.slots = slices.Clone(m.slots)
	cp.pages = slices.Clone(m.pages)
	cp.tail = 0
	return cp
}

// Four bytes before each small payload encode key and document lengths.
// A large row occupies its own page, so its value extends to the page end.
func (m *memoryRows) key(r memoryRow) string {
	b := m.pages[r.page-1].data[r.start:]
	n := int(binary.LittleEndian.Uint16(b))
	return byteview.String(b[4 : 4+n])
}

func (m *memoryRows) value(r memoryRow) []byte {
	b := m.pages[r.page-1].data[r.start:]
	start := 4 + int(binary.LittleEndian.Uint16(b))
	end := len(b)
	if r.end != 0 {
		end = start + int(binary.LittleEndian.Uint16(b[2:]))
	}
	return b[start:end:end]
}

func (m *memoryRows) all(yield func(string, []byte) bool) {
	if m.columns != nil {
		m.columns.all(m.first, m.count, yield)
		return
	}
	for _, r := range m.order {
		if r.page != 0 && !yield(m.key(r), m.value(r)) {
			return
		}
	}
}

// Probe the whole key even when hashes collide. All normal probes stop at
// an empty slot. Deletion closes the gap without leaving hash tombstones.
func (m *memoryRows) probe(key string) (int, int) {
	if m.columns != nil {
		m.unpack()
	}
	if len(m.slots) == 0 {
		if m.count != 0 {
			if n, ok := orderedkey.SmallInteger(key); ok && uint64(n-m.first) < uint64(len(m.order)) {
				i := int(n - m.first)
				if m.order[i].page != 0 {
					return 0, i
				}
			}
		}
		return 0, -1
	}
	mask := len(m.slots) - 1
	hash := int(maphash.String(m.seed, key))
	for pos := hash & mask; ; pos = (pos + 1) & mask {
		entry := m.slots[pos]
		if entry == 0 {
			return pos, -1
		}
		// Unused high bits of the position hold a hash fingerprint. Most
		// misses never have to fetch the key page.
		if (entry^hash)&^mask == 0 {
			i := (entry & mask) - 1
			if m.key(m.order[i]) == key {
				return pos, i
			}
		}
	}
}

func (m *memoryRows) get(key string) []byte {
	_, doc := m.readKey(key, nil)
	return doc
}

// A foreign key check or graph probe only needs membership. Avoid an
// implicit document conversion when a parent uses typed columns.
func (m *memoryRows) contains(key string) bool {
	if m.columns != nil {
		return m.columnKeyRow(key) >= 0
	}
	_, row := m.probe(key)
	return row >= 0
}

func (m *memoryRows) columnKeyRow(key string) int {
	if k := m.columns.keys; k != nil {
		return k.orderedRow(key)
	}
	id, ok := orderedkey.SmallInteger(key)
	if !ok {
		return -1
	}
	return m.columnRow(id)
}

// Synchronous readers can supply a reusable buffer. Without it, synthesized
// documents have the same stable lifetime as a row in a byte page.
func (m *memoryRows) readKey(key string, scratch *[]byte) (int, []byte) {
	if m.columns != nil {
		row := m.columnKeyRow(key)
		if row < 0 {
			return -1, nil
		}
		if scratch == nil {
			return row, m.columns.appendDocument(nil, row, m.first)
		}
		*scratch = m.columns.appendDocument((*scratch)[:0], row, m.first)
		return row, *scratch
	}
	_, i := m.probe(key)
	if i < 0 {
		return -1, nil
	}
	return i, m.value(m.order[i])
}

func (m *memoryRows) index(i int, key string) {
	mask := len(m.slots) - 1
	hash := int(maphash.String(m.seed, key))
	pos := hash & mask
	for m.slots[pos] != 0 {
		pos = (pos + 1) & mask
	}
	m.slots[pos] = hash&^mask | (i + 1)
}

func (m *memoryRows) rebuild(size int) {
	for size*3/4 < m.count+1 {
		size *= 2
	}
	if size != len(m.slots) {
		if len(m.slots) == 0 {
			m.seed = maphash.MakeSeed()
		}
		m.slots = make([]int, size)
	} else {
		clear(m.slots)
	}
	if len(m.order) != m.count {
		m.unique = nil // the rows after a hole get new positions
	}
	n := 0
	for _, r := range m.order {
		if r.page == 0 {
			continue
		}
		m.order[n] = r
		m.index(n, m.key(r))
		n++
	}
	m.order = m.order[:n]
}

// Reserve a little growth space for changing scalar widths. Larger values
// are stored separately so one surviving key cannot pin a large neighbor.
func (m *memoryRows) store(key string, doc []byte) memoryRow {
	n := 4 + len(key) + len(doc)
	extent := n + 4
	small := extent <= memoryPageBytes/2
	id := m.tail
	if !small || id == 0 || len(m.pages[id-1].data)+extent > memoryPageBytes {
		size := n
		if small {
			size = memoryPageBytes
		}
		p := memoryPage{data: make([]byte, 0, size)}
		if m.free != 0 {
			id = m.free
			m.free = m.pages[id-1].next
			m.pages[id-1] = p
		} else {
			m.pages = append(m.pages, p)
			id = uint32(len(m.pages))
		}
		if small {
			m.tail = id
		}
	}
	p := &m.pages[id-1]
	start := len(p.data)
	r := memoryRow{page: id, start: uint16(start)}
	if small {
		r.end = uint16(start + extent)
	} else {
		extent = n
	}
	p.data = p.data[:start+extent]
	p.live++
	b := p.data[start:]
	binary.LittleEndian.PutUint16(b, uint16(len(key)))
	if small {
		binary.LittleEndian.PutUint16(b[2:], uint16(len(doc)))
	}
	copy(b[4:], key)
	copy(b[4+len(key):], doc)
	return r
}

func (m *memoryRows) retire(r memoryRow) {
	p := &m.pages[r.page-1]
	p.live--
	if p.live == 0 {
		if m.tail == r.page {
			m.tail = 0
		}
		*p = memoryPage{next: m.free}
		m.free = r.page
	}
}

// insert is only used after ruling out a duplicate. Return the table's
// owned key for foreign keys and RETURNING instead of the caller's scratch.
func (m *memoryRows) insert(key string, doc []byte) (string, []byte) {
	if m.columns != nil {
		m.unpack()
	}
	m.heap = nil
	// Consecutive integer keys need neither a per-row index nor a hash
	// probe. A gap, mixed type or reinsert switches once to ordinary lookup.
	if len(m.slots) == 0 {
		if v, ok := orderedkey.SmallInteger(key); ok && (m.count == 0 || v-m.first == int64(len(m.order))) {
			if m.count == 0 {
				m.first = v
			}
			r := m.store(key, doc)
			m.order = append(m.order, r)
			m.count++
			m.moveUnique(len(m.order)-1, nil, doc)
			return m.key(r), m.value(r)
		}
		m.rebuild(8)
	} else if m.count+1 > len(m.slots)*3/4 {
		m.rebuild(max(8, 2*len(m.slots)))
	} else if len(m.order)+1 >= len(m.slots) {
		// Keep every one-based position representable in the low bits.
		m.rebuild(len(m.slots))
	}
	r := m.store(key, doc)
	m.index(len(m.order), key)
	m.order = append(m.order, r)
	m.count++
	m.moveUnique(len(m.order)-1, nil, doc)
	return m.key(r), m.value(r)
}

// insertIfAbsent stores doc under key if key is absent, probing at most once.
func (m *memoryRows) insertIfAbsent(key string, doc []byte) (string, []byte, bool) {
	if m.columns != nil {
		if m.columnKeyRow(key) >= 0 {
			return "", nil, false
		}
		k, d := m.insert(key, doc)
		return k, d, true
	}
	if len(m.slots) == 0 {
		if v, ok := orderedkey.SmallInteger(key); ok {
			if m.count != 0 && uint64(v-m.first) < uint64(len(m.order)) && m.order[int(v-m.first)].page != 0 {
				return "", nil, false
			}
			k, d := m.insert(key, doc)
			return k, d, true
		}
		m.rebuild(8)
	}
	if pos, i := m.probe(key); i >= 0 {
		return "", nil, false
	} else {
		m.heap = nil
		if m.count+1 > len(m.slots)*3/4 {
			m.rebuild(max(8, 2*len(m.slots)))
			pos, _ = m.probe(key)
		} else if len(m.order)+1 >= len(m.slots) {
			m.rebuild(len(m.slots))
			pos, _ = m.probe(key)
		}
		r := m.store(key, doc)
		mask := len(m.slots) - 1
		hash := int(maphash.String(m.seed, key))
		m.slots[pos] = hash&^mask | (len(m.order) + 1)
		m.order = append(m.order, r)
		m.count++
		m.moveUnique(len(m.order)-1, nil, doc)
		return m.key(r), m.value(r), true
	}
}

func (m *memoryRows) put(key string, doc []byte) (string, []byte) {
	return m.putRow(key, doc, false)
}

func (m *memoryRows) putRow(key string, doc []byte, private bool) (string, []byte) {
	if _, i := m.probe(key); i >= 0 {
		m.replace(i, doc, private)
		r := m.order[i]
		return m.key(r), m.value(r)
	}
	return m.insert(key, doc)
}

// Only a private row may be overwritten. Never overwrite key bytes, even
// when the replacement value has a different width.
func (m *memoryRows) replace(i int, doc []byte, private bool) {
	m.heap = nil
	r := m.order[i]
	m.moveUnique(i, m.value(r), doc)
	if private {
		page := &m.pages[r.page-1]
		data := page.data
		start := int(r.start) + 4 + int(binary.LittleEndian.Uint16(data[r.start:]))
		end := int(r.end)
		if end == 0 {
			end = cap(data)
		}
		if len(doc) <= end-start && (end-start <= maxRetainedFlatInsertBuf || len(doc) >= (end-start)/2) {
			if r.end == 0 {
				page.data = data[:start+len(doc)]
				data = page.data
			} else {
				binary.LittleEndian.PutUint16(data[int(r.start)+2:], uint16(len(doc)))
			}
			copy(data[start:], doc)
			return
		}
	}
	m.order[i] = m.store(m.key(r), doc)
	m.retire(r)
}

func (m *memoryRows) remove(key string) bool { return m.removeRow(key, false) }

func (m *memoryRows) removeRow(key string, private bool) bool {
	hole, i := m.probe(key)
	if i < 0 {
		return false
	}
	m.heap = nil
	m.moveUnique(i, m.value(m.order[i]), nil)
	if len(m.slots) != 0 {
		mask := len(m.slots) - 1
		for pos := (hole + 1) & mask; m.slots[pos] != 0; pos = (pos + 1) & mask {
			slot := m.slots[pos]
			home := int(maphash.String(m.seed, m.key(m.order[(slot&mask)-1]))) & mask
			if (hole-home)&mask < (pos-home)&mask {
				m.slots[hole] = slot
				hole = pos
			}
		}
		m.slots[hole] = 0
	}
	r := m.order[i]
	// Only the last allocation on a private page can be reused. Savepoints
	// and deferred effects may still read bytes from a shared page.
	if private && r.page == m.tail && r.end != 0 && int(r.end) == len(m.pages[r.page-1].data) {
		p := &m.pages[r.page-1]
		p.data = p.data[:r.start]
		p.live--
	} else {
		m.retire(r)
	}
	m.order[i] = memoryRow{}
	m.count--
	for len(m.order) > 0 && m.order[len(m.order)-1].page == 0 {
		m.order = m.order[:len(m.order)-1]
	}
	if m.count == 0 {
		*m = memoryRows{}
	} else if len(m.slots) > 8 && m.count < len(m.slots)/8 {
		m.rebuild(len(m.slots) / 2)
		m.order = slices.Clone(m.order)
	} else if len(m.order) > 2*m.count+32 {
		m.rebuild(max(8, len(m.slots)))
	}
	return true
}

// Rewind only an appended suffix, including after an insert grew the hash
// table and compacted existing holes.
func (m *memoryRows) rewind(count int) {
	for m.count > count {
		m.remove(m.key(m.order[len(m.order)-1]))
	}
}

// clearPrivate is for autocommit DELETE without observers. A snapshot can
// share page bytes during a transaction, so those deletes use normal removal.
func (m *memoryRows) clearPrivate() {
	var empty memoryRows
	if len(m.slots) == 8 {
		clear(m.slots)
		empty.slots, empty.seed = m.slots, m.seed
	}
	if cap(m.order) <= 512 {
		empty.order = m.order[:0]
	}
	if len(m.pages) == 1 && cap(m.pages) == 1 && m.tail == 1 && cap(m.pages[0].data) == memoryPageBytes {
		empty.pages = m.pages
		empty.pages[0] = memoryPage{data: m.pages[0].data[:0]}
		empty.tail = 1
	}
	*m = empty
}
