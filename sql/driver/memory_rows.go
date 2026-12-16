package driver

import (
	"encoding/binary"
	"hash/maphash"
	"slices"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibejson/x/byteview"
)

// memoryRows keeps insertion order in a pointer-free directory. The hash
// table holds one-based directory positions. Keys and values live together
// in byte pages, so neither structure needs a string or slice per row.
// The session is single-consumer. There are no concurrent readers to fence.
type memoryRows struct {
	order      []memoryRow
	slots      []int
	pages      []memoryPage
	seed       maphash.Seed
	count      int
	first      int64  // when slots is nil, row i has integer key first+i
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
	for _, r := range m.order {
		if r.page != 0 && !yield(m.key(r), m.value(r)) {
			return
		}
	}
}

// Probe the whole key even when hashes collide. All normal probes stop at
// an empty slot. Deletion closes the gap without leaving hash tombstones.
func (m *memoryRows) probe(key string) (int, int) {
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
	_, i := m.probe(key)
	if i < 0 {
		return nil
	}
	return m.value(m.order[i])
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
	return m.key(r), m.value(r)
}

func (m *memoryRows) put(key string, doc []byte) (string, []byte) {
	if _, i := m.probe(key); i >= 0 {
		m.replace(i, doc, false)
		r := m.order[i]
		return m.key(r), m.value(r)
	}
	return m.insert(key, doc)
}

// Only a private row may be overwritten. Never overwrite key bytes, even
// when the replacement value has a different width.
func (m *memoryRows) replace(i int, doc []byte, private bool) {
	r := m.order[i]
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

func (m *memoryRows) remove(key string) bool {
	hole, i := m.probe(key)
	if i < 0 {
		return false
	}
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
	m.retire(m.order[i])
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
