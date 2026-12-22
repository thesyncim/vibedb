package durable

import (
	"bytes"
	"hash/maphash"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// onlineUniqueOwners maps canonical unique-index terms to their owning
// BucketID using pointer-free (noscan) flat slabs so large online unique-index
// builds never force Go's GC mark phase to scan millions of string headers.
//
// Each slot packs (hashTag32 << 32) | (id + 1), where 0 denotes an empty slot
// and hashTag32 rejects non-matching probes without touching keyArena or ends.
// Deletion uses backward-shift deletion on slots, so the table never
// accumulates tombstones or wastes probes.
type onlineUniqueOwners struct {
	seed     maphash.Seed
	slots    []uint64           // 0 = empty, (tag32<<32)|(id+1) = occupied
	ends     []uint32           // exclusive end offset in keyArena
	owners   []storeio.BucketID // owning BucketID per entry
	keyArena []byte
	count    int
}

func (o *onlineUniqueOwners) hash(key []byte) uint64 {
	return maphash.Bytes(o.seed, key)
}

func onlineOwnersTableSize(need int) int {
	n := max(need*2, 16)
	return 1 << bits.Len(uint(n-1))
}

func (o *onlineUniqueOwners) ensureSeed() {
	if o.seed == (maphash.Seed{}) {
		o.seed = maphash.MakeSeed()
	}
}

func (o *onlineUniqueOwners) reserve(terms int) {
	if terms <= 0 {
		return
	}
	o.ensureSeed()
	size := onlineOwnersTableSize(terms)
	if cap(o.slots) < size {
		o.slots = make([]uint64, size)
	} else {
		o.slots = o.slots[:size]
		clear(o.slots)
	}
	if cap(o.ends) < terms {
		o.ends = make([]uint32, 0, terms)
	} else {
		o.ends = o.ends[:0]
	}
	if cap(o.owners) < terms {
		o.owners = make([]storeio.BucketID, 0, terms)
	} else {
		o.owners = o.owners[:0]
	}
	if cap(o.keyArena) < terms*16 {
		o.keyArena = make([]byte, 0, terms*16)
	} else {
		o.keyArena = o.keyArena[:0]
	}
	o.count = 0
}

func (o *onlineUniqueOwners) termBytes(id uint32) []byte {
	start := uint32(0)
	if id > 0 {
		start = o.ends[id-1]
	}
	return o.keyArena[start:o.ends[id]]
}

func (o *onlineUniqueOwners) get(key []byte) (storeio.BucketID, bool) {
	if len(o.slots) == 0 || o.count == 0 {
		return 0, false
	}
	h := o.hash(key)
	tag := uint32(h >> 32)
	mask := uint64(len(o.slots) - 1)
	for at := h & mask; ; at = (at + 1) & mask {
		v := o.slots[at]
		if v == 0 {
			return 0, false
		}
		if uint32(v>>32) != tag {
			continue
		}
		id := uint32(v) - 1
		if bytes.Equal(o.termBytes(id), key) {
			return o.owners[id], true
		}
	}
}

func (o *onlineUniqueOwners) set(key []byte, owner storeio.BucketID) {
	o.ensureSeed()
	if len(o.slots) == 0 {
		o.rehash(16)
	}
	h := o.hash(key)
	tag := uint32(h >> 32)
	mask := uint64(len(o.slots) - 1)
	for at := h & mask; ; at = (at + 1) & mask {
		v := o.slots[at]
		if v == 0 {
			break
		}
		if uint32(v>>32) != tag {
			continue
		}
		id := uint32(v) - 1
		if bytes.Equal(o.termBytes(id), key) {
			o.owners[id] = owner
			return
		}
	}
	if (o.count+1)*2 > len(o.slots) {
		o.rehash(onlineOwnersTableSize(o.count + 1))
	}
	id := uint32(len(o.ends))
	o.keyArena = append(o.keyArena, key...)
	o.ends = append(o.ends, uint32(len(o.keyArena)))
	o.owners = append(o.owners, owner)
	o.count++
	o.insertSlot(h, id)
}

func (o *onlineUniqueOwners) del(key []byte) {
	if len(o.slots) == 0 || o.count == 0 {
		return
	}
	h := o.hash(key)
	tag := uint32(h >> 32)
	mask := uint64(len(o.slots) - 1)
	at := h & mask
	for {
		v := o.slots[at]
		if v == 0 {
			return
		}
		if uint32(v>>32) == tag && bytes.Equal(o.termBytes(uint32(v)-1), key) {
			break
		}
		at = (at + 1) & mask
	}
	o.count--
	hole := at
	for {
		next := (at + 1) & mask
		v := o.slots[next]
		if v == 0 {
			o.slots[hole] = 0
			return
		}
		home := o.hash(o.termBytes(uint32(v)-1)) & mask
		if (next > hole && (home <= hole || home > next)) ||
			(next < hole && (home <= hole && home > next)) {
			o.slots[hole] = v
			hole = next
		}
		at = next
	}
}

func (o *onlineUniqueOwners) insertSlot(h uint64, id uint32) {
	mask := uint64(len(o.slots) - 1)
	at := h & mask
	for o.slots[at] != 0 {
		at = (at + 1) & mask
	}
	o.slots[at] = (h & 0xffffffff00000000) | uint64(id+1)
}

// rehash rebuilds the table retaining only live entries present in old slots.
func (o *onlineUniqueOwners) rehash(size int) {
	oldSlots := o.slots
	o.slots = make([]uint64, size)
	for _, v := range oldSlots {
		if v == 0 {
			continue
		}
		id := uint32(v) - 1
		o.insertSlot(o.hash(o.termBytes(id)), id)
	}
}
