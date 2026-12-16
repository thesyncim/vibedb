package driver

import (
	"encoding/binary"
	"hash/maphash"
	"slices"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Each page owns a full first key. Later keys store a byte count shared
// with that key and their remaining bytes. Lookups need at most two spans,
// independent of insertion order or the number of preceding keys. The
// largest page fits uint16 offsets (512 + 253 + 255*254 = 65,535).
const (
	textKeysPerPage = 256
	textKeyHeader   = textKeysPerPage * 2
	maxPageKeyBytes = 253

	// A slab has a small, pointer-free directory of page starts. Its only
	// Go pointer is the backing array for up to 4096 keys. The first slab
	// grows gradually so a small table does not pay for the entire slab.
	textPagesPerSlab = 16
	textKeysPerSlab  = textPagesPerSlab * textKeysPerPage
	textSlabHeader   = textPagesPerSlab * 4
)

type memoryTextKeys struct {
	seed        maphash.Seed
	slots       []uint32
	slabs       [][]byte
	count       int
	maxBytes    int
	shared      bool
	sharedSlabs bool
}

// Appending never changes the bytes or directory entries of an existing
// key. Copy the partial slab on snapshot so two private suffixes may diverge.
// The index is copy-on-write and contains no Go pointers.
func (t *memoryTextKeys) clone() *memoryTextKeys {
	t.shared = true
	t.sharedSlabs = true
	c := *t
	n := (c.count + textKeysPerSlab - 1) / textKeysPerSlab
	c.slabs = slices.Clone(c.slabs[:n])
	if c.count%textKeysPerSlab != 0 {
		c.slabs[n-1] = slices.Clone(c.slabs[n-1])
	}
	return &c
}

func textKeyPageStart(slab []byte, page int) int {
	return int(binary.LittleEndian.Uint32(slab[page*4:]))
}

func (t *memoryTextKeys) parts(row int) ([]byte, []byte) {
	slab := t.slabs[row/textKeysPerSlab]
	p := slab[textKeyPageStart(slab, row/textKeysPerPage%textPagesPerSlab):]
	off := (row % textKeysPerPage) * 2
	end := int(binary.LittleEndian.Uint16(p[off:]))
	if off == 0 {
		return nil, p[textKeyHeader:end]
	}
	start := int(binary.LittleEndian.Uint16(p[off-2:]))
	return p[textKeyHeader : textKeyHeader+int(p[start])], p[start+1 : end]
}

func (t *memoryTextKeys) appendKey(buf []byte, row int) []byte {
	a, b := t.parts(row)
	return append(append(buf, a...), b...)
}

func (t *memoryTextKeys) appendJSON(dst []byte, row int) []byte {
	var buf [maxPageKeyBytes]byte
	return appendJSONString(dst, byteview.String(t.appendKey(buf[:0], row)))
}

// Low bits hold the one-based row. The remaining bits reject collisions
// without decoding a key. Always check both spans on a fingerprint match.
func (t *memoryTextKeys) probe(key string, hash uint32) (uint32, int) {
	mask := uint32(len(t.slots) - 1)
	for pos := hash & mask; ; pos = (pos + 1) & mask {
		slot := t.slots[pos]
		if slot == 0 {
			return pos, -1
		}
		if (slot^hash)&^mask == 0 {
			row := int(slot&mask) - 1
			a, b := t.parts(row)
			if len(key) == len(a)+len(b) && string(a) == key[:len(a)] && string(b) == key[len(a):] {
				return pos, row
			}
		}
	}
}

func (t *memoryTextKeys) lookup(key string) int {
	if len(t.slots) == 0 || len(key) > maxPageKeyBytes {
		return -1
	}
	_, row := t.probe(key, uint32(maphash.String(t.seed, key)))
	return row
}

func (t *memoryTextKeys) orderedRow(key string) int {
	var buf [maxPageKeyBytes + 3]byte
	if len(key) > len(buf) {
		return -1
	}
	c, raw, end, err := orderedkey.DecodeComponent(buf[:0], byteview.Bytes(key), 0)
	if err != nil || c.Descending || c.Kind != orderedkey.KindString || end != len(key) {
		return -1
	}
	return t.lookup(byteview.String(raw))
}

func (t *memoryTextKeys) reserve(n int) bool {
	if uint64(n) > 1<<29 {
		return false
	}
	size := max(8, len(t.slots))
	for n > size*3/4 {
		size *= 2
	}
	if len(t.slots) == size {
		if t.shared {
			t.slots = slices.Clone(t.slots)
			t.shared = false
		}
		return true
	}
	if len(t.slots) == 0 {
		t.seed = maphash.MakeSeed()
	}
	t.slots = make([]uint32, size)
	t.shared = false
	mask := uint32(size - 1)
	var buf [maxPageKeyBytes]byte
	for i := 0; i < t.count; i++ {
		h := uint32(maphash.Bytes(t.seed, t.appendKey(buf[:0], i)))
		pos := h & mask
		for t.slots[pos] != 0 {
			pos = (pos + 1) & mask
		}
		t.slots[pos] = h&^mask | uint32(i+1)
	}
	return true
}

func (t *memoryTextKeys) insert(key string) bool {
	if len(key) > maxPageKeyBytes {
		return false
	}
	if n, ok := orderedkey.StringEncodedSize(byteview.Bytes(key)); !ok || n > t.maxBytes {
		return false
	}
	hash := uint32(maphash.String(t.seed, key))
	pos, old := t.probe(key, hash)
	if old >= 0 {
		return false
	}
	i := t.count / textKeysPerSlab
	if i == len(t.slabs) {
		size := textSlabHeader + textKeyHeader + textKeysPerPage*4
		if i > 0 {
			// Reserve in 4 KiB increments using the last full slab as a
			// predictor. A single atypical slab cannot ratchet up the size.
			size = (len(t.slabs[i-1]) + 4095) &^ 4095
		}
		t.slabs = append(t.slabs, make([]byte, textSlabHeader, size))
	}
	slab := t.slabs[i]
	page, j := t.count/textKeysPerPage%textPagesPerSlab, t.count%textKeysPerPage
	var start int
	if j == 0 {
		if page == 0 {
			slab = slab[:textSlabHeader]
		}
		start = len(slab)
		binary.LittleEndian.PutUint32(slab[page*4:], uint32(start))
		slab = slices.Grow(slab, textKeyHeader+len(key))[:start+textKeyHeader]
	} else {
		start = textKeyPageStart(slab, page)
		first := slab[start+textKeyHeader : start+int(binary.LittleEndian.Uint16(slab[start:]))]
		common := 0
		for common < min(len(first), len(key)) && first[common] == key[common] {
			common++
		}
		slab = append(slab, byte(common))
		key = key[common:]
	}
	slab = append(slab, key...)
	binary.LittleEndian.PutUint16(slab[start+j*2:], uint16(len(slab)-start))
	t.slabs[i] = slab
	t.count++
	t.slots[pos] = hash&^uint32(len(t.slots)-1) | uint32(t.count)
	return true
}

// A statement reserves the index before appending. Reverse insertion order
// guarantees that no surviving probe chain crosses a removed suffix slot.
func (t *memoryTextKeys) rewind(count int) {
	var buf [maxPageKeyBytes]byte
	for t.count > count {
		t.count--
		key := t.appendKey(buf[:0], t.count)
		pos, _ := t.probe(byteview.String(key), uint32(maphash.Bytes(t.seed, key)))
		t.slots[pos] = 0
	}
	n := (count + textKeysPerSlab - 1) / textKeysPerSlab
	clear(t.slabs[n:])
	t.slabs = t.slabs[:n]
	if rem := count % textKeysPerSlab; rem != 0 {
		slab := t.slabs[n-1]
		start := textKeyPageStart(slab, (rem-1)/textKeysPerPage)
		end := binary.LittleEndian.Uint16(slab[start+((rem-1)%textKeysPerPage)*2:])
		t.slabs[n-1] = slab[:start+int(end)]
	}
}
