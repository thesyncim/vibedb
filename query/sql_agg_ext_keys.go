package query

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	extKeyTagNull   byte = 0x00
	extKeyTagFalse  byte = 0x01
	extKeyTagTrue   byte = 0x02
	extKeyTagString byte = 0x03
	extKeyTagInt64  byte = 0x04
	extKeyTagNumber byte = 0x05
	extKeyTagJSON   byte = 0x06
)

type extKeySlot struct {
	gid int32
	gen uint32
}

// extKeyTable is a zero-allocation-on-warm-run open-addressed byte-key hash
// table backed by a single contiguous byte arena. Entries reference key slices
// by compact uint32 (offset, length) so arena growth never invalidates stored
// keys and the table retains no Go pointers inside its per-entry arrays.
// Generation-stamped slots reset in O(1), and oversized slabs (> 256 KiB) are
// dropped on reset so idle prepared statements never hoard memory.
type extKeyTable struct {
	slots        []extKeySlot
	gen          uint32
	tableCharged bool
	hashes       []uint64
	keyOff       []uint32
	keyLen       []uint32
	keyArena     []byte
	seed         maphash.Seed
	intSeed      uint64
	seeded       bool
}

func (t *extKeyTable) ensureSeed() {
	if !t.seeded {
		t.seed = maphash.MakeSeed()
		t.intSeed = maphash.Comparable(t.seed, uint64(0x9e3779b97f4a7c15))
		t.seeded = true
	}
}

func (t *extKeyTable) reset() {
	t.tableCharged = false
	if int64(cap(t.slots))*extKeySlotBytes > maxRetainedOperatorSlabBytes {
		t.slots = nil
		t.gen = 0
	} else if len(t.slots) > 0 {
		t.gen++
		if t.gen == 0 {
			clear(t.slots)
			t.gen = 1
		}
	}
	t.hashes = resetOrDropSlice(t.hashes, uint64Bytes)
	t.keyOff = resetOrDropSlice(t.keyOff, uint32Bytes)
	t.keyLen = resetOrDropSlice(t.keyLen, uint32Bytes)
	t.keyArena = resetOrDropSlice(t.keyArena, 1)
}

func (t *extKeyTable) release() {
	t.slots = nil
	t.gen = 0
	t.tableCharged = false
	t.hashes = nil
	t.keyOff = nil
	t.keyLen = nil
	t.keyArena = nil
}

func reserveExtIntermediate(
	budget *intermediateBudget,
	charged *int64,
	resource string,
	bytes int64,
) error {
	if budget == nil || bytes <= 0 {
		return nil
	}
	if err := budget.reserve(resource, bytes); err != nil {
		return err
	}
	if charged != nil {
		*charged = saturatedBytes(*charged, bytes)
	}
	return nil
}

func (t *extKeyTable) ensureTableReady(
	budget *intermediateBudget,
	charged *int64,
	resource string,
) error {
	t.ensureSeed()
	if len(t.slots) == 0 {
		return t.grow(16, budget, charged, resource)
	}
	if !t.tableCharged {
		need := saturatedProduct(int64(len(t.slots)), extKeySlotBytes)
		if budget != nil && budget.limit >= 0 && saturatedBytes(budget.used, need) > budget.limit && len(t.slots) > 16 {
			// A previously warmed table may be larger than a tight per-call
			// budget; shrink its logical view to 16 slots and validate that.
			t.slots = t.slots[:16]
			t.gen++
			if t.gen == 0 {
				clear(t.slots)
				t.gen = 1
			}
			need = saturatedProduct(16, extKeySlotBytes)
		}
		if err := reserveExtIntermediate(budget, charged, resource, need); err != nil {
			return err
		}
		t.tableCharged = true
	}
	return nil
}

func (t *extKeyTable) grow(
	newCap int,
	budget *intermediateBudget,
	charged *int64,
	resource string,
) error {
	prevCharged := int64(0)
	if t.tableCharged {
		prevCharged = saturatedProduct(int64(len(t.slots)), extKeySlotBytes)
	}
	nextBytes := saturatedProduct(int64(newCap), extKeySlotBytes)
	if delta := nextBytes - prevCharged; delta > 0 {
		if err := reserveExtIntermediate(budget, charged, resource, delta); err != nil {
			return err
		}
	}
	if cap(t.slots) >= newCap {
		t.slots = t.slots[:newCap]
		t.gen++
		if t.gen == 0 {
			clear(t.slots)
			t.gen = 1
		}
	} else {
		t.slots = make([]extKeySlot, newCap)
		t.gen = 1
	}
	t.tableCharged = true
	gen := t.gen
	mask := uint64(newCap - 1)
	for i, h := range t.hashes {
		slot := h & mask
		for t.slots[slot].gen == gen {
			slot = (slot + 1) & mask
		}
		t.slots[slot] = extKeySlot{gid: int32(i), gen: gen}
	}
	return nil
}

func (t *extKeyTable) reserveInsertBytes(
	keyBytes int,
	budget *intermediateBudget,
	charged *int64,
	resource string,
) error {
	if len(t.hashes) >= math.MaxInt32 {
		return fmt.Errorf("query: %s exceeds int32 entry limit", resource)
	}
	if keyBytes < 0 || int64(len(t.keyArena))+int64(keyBytes) > math.MaxUint32 {
		return fmt.Errorf("query: %s key arena exceeds uint32 address limit", resource)
	}
	const perEntryFixed = uint64Bytes + 2*uint32Bytes
	need := saturatedBytes(perEntryFixed, int64(keyBytes))
	return reserveExtIntermediate(budget, charged, resource, need)
}

func (t *extKeyTable) findOrInsert(
	key []byte,
	budget *intermediateBudget,
	charged *int64,
	resource string,
) (int32, bool, error) {
	if !t.tableCharged {
		if err := t.ensureTableReady(budget, charged, resource); err != nil {
			return 0, false, err
		}
	}
	h := maphash.Bytes(t.seed, key)
	slots := t.slots
	gen := t.gen
	mask := uint64(len(slots) - 1)
	slot := h & mask
	for {
		s := slots[slot]
		if s.gen != gen {
			break
		}
		idx := s.gid
		if t.hashes[idx] == h {
			ln := int(t.keyLen[idx])
			if ln == len(key) {
				off := int(t.keyOff[idx])
				if bytes.Equal(t.keyArena[off:off+ln], key) {
					return idx, false, nil
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if (len(t.hashes)+1)*2 > len(t.slots) {
		if err := t.grow(len(t.slots)*2, budget, charged, resource); err != nil {
			return 0, false, err
		}
		slots = t.slots
		gen = t.gen
		mask = uint64(len(slots) - 1)
		slot = h & mask
		for slots[slot].gen == gen {
			slot = (slot + 1) & mask
		}
	}
	if err := t.reserveInsertBytes(len(key), budget, charged, resource); err != nil {
		return 0, false, err
	}
	idx := int32(len(t.hashes))
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, key...)
	t.hashes = append(t.hashes, h)
	t.keyOff = append(t.keyOff, off)
	t.keyLen = append(t.keyLen, uint32(len(key)))
	t.slots[slot] = extKeySlot{gid: idx, gen: gen}
	return idx, true, nil
}

func cellExactInt64(c Cell) (int64, bool) {
	if c.kind != TypeNumber {
		return 0, false
	}
	if c.flag&cellInteger != 0 {
		return int64(c.word), true
	}
	if c.flag&cellNumberRaw == 0 {
		f := math.Float64frombits(c.word)
		if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f &&
			f >= -9223372036854775808.0 && f < 9223372036854775808.0 {
			return int64(f), true
		}
		return 0, false
	}
	if len(c.raw) == 0 {
		return 0, false
	}
	if iv, ok := parseExactInt64JSON(c.raw); ok {
		return iv, true
	}
	d := filterterm.ParseDecimal(c.raw)
	return decimalToExactInt64(&d)
}

// findOrInsertSingleCell probes or inserts a single Cell key directly without
// formatting strings or int64s into JSON scratch on cache hits.
func (t *extKeyTable) findOrInsertSingleCell(
	c Cell,
	scratch *[]byte,
	budget *intermediateBudget,
	charged *int64,
	resource string,
) (int32, bool, error) {
	if !t.tableCharged {
		if err := t.ensureTableReady(budget, charged, resource); err != nil {
			return 0, false, err
		}
	}
	switch c.kind {
	case TypeString:
		s := c.text
		h := maphash.String(t.seed, s) ^ 0x3c6ef372fe94f82b
		slots := t.slots
		gen := t.gen
		mask := uint64(len(slots) - 1)
		slot := h & mask
		wantLen := uint32(1 + len(s))
		for {
			st := slots[slot]
			if st.gen != gen {
				break
			}
			idx := st.gid
			if t.hashes[idx] == h && t.keyLen[idx] == wantLen {
				off := t.keyOff[idx]
				if t.keyArena[off] == extKeyTagString && byteview.String(t.keyArena[off+1:off+wantLen]) == s {
					return idx, false, nil
				}
			}
			slot = (slot + 1) & mask
		}
		if (len(t.hashes)+1)*2 > len(t.slots) {
			if err := t.grow(len(t.slots)*2, budget, charged, resource); err != nil {
				return 0, false, err
			}
			slots = t.slots
			gen = t.gen
			mask = uint64(len(slots) - 1)
			slot = h & mask
			for slots[slot].gen == gen {
				slot = (slot + 1) & mask
			}
		}
		if err := t.reserveInsertBytes(1+len(s), budget, charged, resource); err != nil {
			return 0, false, err
		}
		idx := int32(len(t.hashes))
		off := uint32(len(t.keyArena))
		t.keyArena = append(t.keyArena, extKeyTagString)
		t.keyArena = append(t.keyArena, s...)
		t.hashes = append(t.hashes, h)
		t.keyOff = append(t.keyOff, off)
		t.keyLen = append(t.keyLen, wantLen)
		t.slots[slot] = extKeySlot{gid: idx, gen: gen}
		return idx, true, nil

	case TypeNumber:
		if iv, ok := cellExactInt64(c); ok {
			h := mixGroupInt64(t.intSeed, iv)
			slots := t.slots
			gen := t.gen
			mask := uint64(len(slots) - 1)
			slot := h & mask
			for {
				st := slots[slot]
				if st.gen != gen {
					break
				}
				idx := st.gid
				if t.hashes[idx] == h && t.keyLen[idx] == 9 {
					off := t.keyOff[idx]
					if t.keyArena[off] == extKeyTagInt64 &&
						binary.LittleEndian.Uint64(t.keyArena[off+1:off+9]) == uint64(iv) {
						return idx, false, nil
					}
				}
				slot = (slot + 1) & mask
			}
			if (len(t.hashes)+1)*2 > len(t.slots) {
				if err := t.grow(len(t.slots)*2, budget, charged, resource); err != nil {
					return 0, false, err
				}
				slots = t.slots
				gen = t.gen
				mask = uint64(len(slots) - 1)
				slot = h & mask
				for slots[slot].gen == gen {
					slot = (slot + 1) & mask
				}
			}
			if err := t.reserveInsertBytes(9, budget, charged, resource); err != nil {
				return 0, false, err
			}
			idx := int32(len(t.hashes))
			off := uint32(len(t.keyArena))
			t.keyArena = append(t.keyArena, extKeyTagInt64)
			t.keyArena = binary.LittleEndian.AppendUint64(t.keyArena, uint64(iv))
			t.hashes = append(t.hashes, h)
			t.keyOff = append(t.keyOff, off)
			t.keyLen = append(t.keyLen, 9)
			t.slots[slot] = extKeySlot{gid: idx, gen: gen}
			return idx, true, nil
		}
		kb := (*scratch)[:0]
		kb = append(kb, extKeyTagNumber)
		kb = appendCellNumberKey(kb, c)
		*scratch = kb
		return t.findOrInsert(kb, budget, charged, resource)

	case TypeNull:
		var k [1]byte
		k[0] = extKeyTagNull
		return t.findOrInsert(k[:], budget, charged, resource)

	case TypeBool:
		var k [1]byte
		if c.flag&cellTrue != 0 {
			k[0] = extKeyTagTrue
		} else {
			k[0] = extKeyTagFalse
		}
		return t.findOrInsert(k[:], budget, charged, resource)

	default:
		kb := (*scratch)[:0]
		kb = append(kb, extKeyTagJSON)
		kb = c.AppendJSON(kb)
		*scratch = kb
		return t.findOrInsert(kb, budget, charged, resource)
	}
}

// findOrInsertDistinctCell deduplicates (gIdx, specIdx, cell) directly without
// JSON-formatting int64s or strings on cache hits.
func (t *extKeyTable) findOrInsertDistinctCell(
	gIdx uint32,
	specIdx uint16,
	c Cell,
	scratch *[]byte,
	budget *intermediateBudget,
	charged *int64,
	resource string,
) (int32, bool, error) {
	if !t.tableCharged {
		if err := t.ensureTableReady(budget, charged, resource); err != nil {
			return 0, false, err
		}
	}
	prefixMix := mixGroupInt64(t.intSeed, int64(uint64(gIdx)|(uint64(specIdx)<<32)))
	switch c.kind {
	case TypeString:
		s := c.text
		h := prefixMix ^ maphash.String(t.seed, s)
		slots := t.slots
		gen := t.gen
		mask := uint64(len(slots) - 1)
		slot := h & mask
		wantLen := uint32(7 + len(s))
		for {
			st := slots[slot]
			if st.gen != gen {
				break
			}
			idx := st.gid
			if t.hashes[idx] == h && t.keyLen[idx] == wantLen {
				off := t.keyOff[idx]
				b := t.keyArena[off : off+wantLen]
				if b[6] == extKeyTagString &&
					binary.LittleEndian.Uint32(b[0:4]) == gIdx &&
					binary.LittleEndian.Uint16(b[4:6]) == specIdx &&
					byteview.String(b[7:]) == s {
					return idx, false, nil
				}
			}
			slot = (slot + 1) & mask
		}
		if (len(t.hashes)+1)*2 > len(t.slots) {
			if err := t.grow(len(t.slots)*2, budget, charged, resource); err != nil {
				return 0, false, err
			}
			slots = t.slots
			gen = t.gen
			mask = uint64(len(slots) - 1)
			slot = h & mask
			for slots[slot].gen == gen {
				slot = (slot + 1) & mask
			}
		}
		if err := t.reserveInsertBytes(7+len(s), budget, charged, resource); err != nil {
			return 0, false, err
		}
		idx := int32(len(t.hashes))
		off := uint32(len(t.keyArena))
		t.keyArena = binary.LittleEndian.AppendUint32(t.keyArena, gIdx)
		t.keyArena = binary.LittleEndian.AppendUint16(t.keyArena, specIdx)
		t.keyArena = append(t.keyArena, extKeyTagString)
		t.keyArena = append(t.keyArena, s...)
		t.hashes = append(t.hashes, h)
		t.keyOff = append(t.keyOff, off)
		t.keyLen = append(t.keyLen, wantLen)
		t.slots[slot] = extKeySlot{gid: idx, gen: gen}
		return idx, true, nil

	case TypeNumber:
		if iv, ok := cellExactInt64(c); ok {
			h := mixGroupInt64(prefixMix^bits.RotateLeft64(uint64(specIdx), 17), iv)
			slots := t.slots
			gen := t.gen
			mask := uint64(len(slots) - 1)
			slot := h & mask
			for {
				st := slots[slot]
				if st.gen != gen {
					break
				}
				idx := st.gid
				if t.hashes[idx] == h && t.keyLen[idx] == 15 {
					off := t.keyOff[idx]
					b := t.keyArena[off : off+15]
					if b[6] == extKeyTagInt64 &&
						binary.LittleEndian.Uint32(b[0:4]) == gIdx &&
						binary.LittleEndian.Uint16(b[4:6]) == specIdx &&
						binary.LittleEndian.Uint64(b[7:15]) == uint64(iv) {
						return idx, false, nil
					}
				}
				slot = (slot + 1) & mask
			}
			if (len(t.hashes)+1)*2 > len(t.slots) {
				if err := t.grow(len(t.slots)*2, budget, charged, resource); err != nil {
					return 0, false, err
				}
				slots = t.slots
				gen = t.gen
				mask = uint64(len(slots) - 1)
				slot = h & mask
				for slots[slot].gen == gen {
					slot = (slot + 1) & mask
				}
			}
			if err := t.reserveInsertBytes(15, budget, charged, resource); err != nil {
				return 0, false, err
			}
			idx := int32(len(t.hashes))
			off := uint32(len(t.keyArena))
			t.keyArena = binary.LittleEndian.AppendUint32(t.keyArena, gIdx)
			t.keyArena = binary.LittleEndian.AppendUint16(t.keyArena, specIdx)
			t.keyArena = append(t.keyArena, extKeyTagInt64)
			t.keyArena = binary.LittleEndian.AppendUint64(t.keyArena, uint64(iv))
			t.hashes = append(t.hashes, h)
			t.keyOff = append(t.keyOff, off)
			t.keyLen = append(t.keyLen, 15)
			t.slots[slot] = extKeySlot{gid: idx, gen: gen}
			return idx, true, nil
		}
		dk := (*scratch)[:0]
		dk = binary.LittleEndian.AppendUint32(dk, gIdx)
		dk = binary.LittleEndian.AppendUint16(dk, specIdx)
		dk = append(dk, extKeyTagNumber)
		dk = appendCellNumberKey(dk, c)
		*scratch = dk
		return t.findOrInsert(dk, budget, charged, resource)

	case TypeBool:
		var dk [7]byte
		binary.LittleEndian.PutUint32(dk[0:4], gIdx)
		binary.LittleEndian.PutUint16(dk[4:6], specIdx)
		if c.flag&cellTrue != 0 {
			dk[6] = extKeyTagTrue
		} else {
			dk[6] = extKeyTagFalse
		}
		return t.findOrInsert(dk[:], budget, charged, resource)

	default:
		dk := (*scratch)[:0]
		dk = binary.LittleEndian.AppendUint32(dk, gIdx)
		dk = binary.LittleEndian.AppendUint16(dk, specIdx)
		dk = append(dk, extKeyTagJSON)
		dk = c.AppendJSON(dk)
		*scratch = dk
		return t.findOrInsert(dk, budget, charged, resource)
	}
}

func appendExtKeyCell(dst []byte, c Cell) []byte {
	if c.IsNull() {
		return append(dst, 0)
	}
	dst = append(dst, 1)
	lenAt := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	if c.kind == TypeNumber {
		dst = appendCellNumberKey(dst, c)
	} else {
		dst = c.AppendJSON(dst)
	}
	binary.LittleEndian.PutUint32(dst[lenAt:lenAt+4], uint32(len(dst)-lenAt-4))
	return dst
}

func appendExtSingleKeyCell(dst []byte, c Cell) []byte {
	if c.IsNull() {
		return append(dst, 0)
	}
	dst = append(dst, 1)
	if c.kind == TypeNumber {
		return appendCellNumberKey(dst, c)
	}
	return c.AppendJSON(dst)
}

// appendCellNumberKey appends a number cell's value-canonical key. Numeric
// results keep PostgreSQL's display scale, so one value has many spellings
// (2.5, 2.50, 25e-1); DISTINCT, GROUP BY and DISTINCT ON compare by numeric
// equality as PostgreSQL does, so they key on the value, never the spelling.
func appendCellNumberKey(dst []byte, c Cell) []byte {
	if c.raw != nil {
		return appendNumberKey(dst, c.raw)
	}
	if c.flag&cellInteger != 0 {
		return appendInt64NumberKey(dst, int64(c.word))
	}
	var spelled [32]byte
	return appendNumberKey(dst, strconv.AppendFloat(spelled[:0], math.Float64frombits(c.word), 'g', -1, 64))
}
