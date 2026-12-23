package storeio

import (
	"bytes"
	"encoding/binary"
	"math/bits"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// tableDictKeyIndex stores a flat, pointer-free (noscan) per-template top-level
// JSON key index so scans can skip TableDict-backed leaves in O(1) without
// reading row offsets or decompressing any values.
type tableDictKeyIndex struct {
	bloom []uint64 // 2-hash 64-bit Bloom filter per template (0 false negatives)
	exact []uint8  // 1 if template keys were extracted completely and exactly
	span  []uint32 // len = tplCount+1, cumulative range into ends
	ends  []uint32 // cumulative end offset per key into data
	data  []byte   // concatenated unquoted UTF-8 key bytes
}

func (idx *tableDictKeyIndex) reset() {
	idx.bloom = idx.bloom[:0]
	idx.exact = idx.exact[:0]
	idx.span = idx.span[:0]
	idx.ends = idx.ends[:0]
	idx.data = idx.data[:0]
}

func (idx *tableDictKeyIndex) clone() tableDictKeyIndex {
	return tableDictKeyIndex{
		bloom: cloneSlice(idx.bloom),
		exact: cloneSlice(idx.exact),
		span:  cloneSlice(idx.span),
		ends:  cloneSlice(idx.ends),
		data:  bytes.Clone(idx.data),
	}
}

func tableDictKeyBloomBits(key []byte) uint64 {
	h := tableDictFNV64(key)
	h2 := bits.RotateLeft64(h*0x9e3779b97f4a7c15, 29) ^ (h >> 17)
	return (uint64(1) << (h & 63)) | (uint64(1) << (h2 & 63))
}

func (idx *tableDictKeyIndex) build(tplData []byte, tplEnds []uint32) {
	idx.reset()
	n := len(tplEnds)
	if n == 0 {
		return
	}
	if cap(idx.bloom) < n {
		idx.bloom = make([]uint64, n)
	} else {
		idx.bloom = idx.bloom[:n]
		clear(idx.bloom)
	}
	if cap(idx.exact) < n {
		idx.exact = make([]uint8, n)
	} else {
		idx.exact = idx.exact[:n]
		clear(idx.exact)
	}
	if cap(idx.span) < n+1 {
		idx.span = make([]uint32, n+1)
	} else {
		idx.span = idx.span[:n+1]
	}
	idx.span[0] = 0

	var skel [4096]byte
	var tape [512]vibejson.IndexEntry
	var unq [256]byte

	prev := uint32(0)
	for id, end := range tplEnds {
		raw := tplData[prev:end]
		prev = end
		bloom, ok := idx.extractTemplateKeys(raw, skel[:], tape[:], unq[:])
		if ok {
			idx.bloom[id] = bloom
			idx.exact[id] = 1
		}
		idx.span[id+1] = uint32(len(idx.ends))
	}
}

func (idx *tableDictKeyIndex) extractTemplateKeys(
	raw []byte, skel []byte, tape []vibejson.IndexEntry, unq []byte,
) (uint64, bool) {
	// Format 1: standard compact primary template
	// holes(u16), pad(u16=0), staticBytes(u32), ends[(holes+1)*4], static[staticBytes]
	if len(raw) >= 12 && raw[2] == 0 && raw[3] == 0 {
		holes := int(binary.LittleEndian.Uint16(raw[0:2]))
		staticBytes := int(binary.LittleEndian.Uint32(raw[4:8]))
		endsBytes := (holes + 1) * 4
		if holes >= 1 && 8+endsBytes+staticBytes == len(raw) {
			ends := raw[8 : 8+endsBytes]
			static := raw[8+endsBytes:]
			prevEnd := uint32(0)
			valid := true
			for seg := 0; seg <= holes; seg++ {
				v := binary.LittleEndian.Uint32(ends[seg*4:])
				if v < prevEnd || int(v) > len(static) {
					valid = false
					break
				}
				prevEnd = v
			}
			if valid && int(prevEnd) == len(static) {
				tv := compactPrimaryTemplateView{raw: raw, holes: holes, ends: ends, static: static}
				return idx.extractStandardTemplateKeys(tv, skel, tape, unq)
			}
		}
	}
	// Format 2: union shared header
	// keyLen(u32), keyBlock[keyLen], always[alwaysBytes]
	if len(raw) >= 4 {
		keyLen := int(binary.LittleEndian.Uint32(raw[0:4]))
		if keyLen >= 0 && 4+keyLen <= len(raw) {
			keyBlock := raw[4 : 4+keyLen]
			always := raw[4+keyLen:]
			return idx.extractUnionHeaderKeys(keyBlock, always, unq)
		}
	}
	return 0, false
}

func (idx *tableDictKeyIndex) extractStandardTemplateKeys(
	tv compactPrimaryTemplateView, skel []byte, tape []vibejson.IndexEntry, unq []byte,
) (uint64, bool) {
	savedEnds := len(idx.ends)
	savedData := len(idx.data)
	src, parsed, ok := compactProjectionTemplateIndex(tv, skel, tape)
	if !ok || len(parsed.Entries) == 0 || parsed.Entries[0].Kind() != document.Object {
		return 0, false
	}
	entries := parsed.Entries
	var bloom uint64
	child := 1
	for range int(entries[0].Count()) {
		value := child + 1
		if value >= len(entries) || entries[child].Flags()&document.TapeFlagKey == 0 {
			idx.ends = idx.ends[:savedEnds]
			idx.data = idx.data[:savedData]
			return 0, false
		}
		name, ok := compactProjectionKeyBytes(src, &entries[child], unq[:0])
		if !ok {
			idx.ends = idx.ends[:savedEnds]
			idx.data = idx.data[:savedData]
			return 0, false
		}
		bloom |= tableDictKeyBloomBits(name)
		idx.data = append(idx.data, name...)
		idx.ends = append(idx.ends, uint32(len(idx.data)))
		step := int(entries[value].Next)
		if step <= 0 || step > len(entries)-value {
			idx.ends = idx.ends[:savedEnds]
			idx.data = idx.data[:savedData]
			return 0, false
		}
		child = value + step
	}
	return bloom, true
}

func (idx *tableDictKeyIndex) extractUnionHeaderKeys(
	keyBlock, always, unq []byte,
) (uint64, bool) {
	savedEnds := len(idx.ends)
	savedData := len(idx.data)
	var bloom uint64
	cursor := 0
	cols := 0
	for cursor < len(keyBlock) {
		kLenU, n, valid := readCompactUvarint(keyBlock[cursor:])
		if !valid || n <= 0 || n > len(keyBlock)-cursor || kLenU > uint64(len(keyBlock)-cursor-n) {
			idx.ends = idx.ends[:savedEnds]
			idx.data = idx.data[:savedData]
			return 0, false
		}
		start := cursor + n
		end := start + int(kLenU)
		quoted := keyBlock[start:end]
		cursor = end
		name, ok := unquoteUnionKey(quoted, unq[:0])
		if !ok {
			idx.ends = idx.ends[:savedEnds]
			idx.data = idx.data[:savedData]
			return 0, false
		}
		bloom |= tableDictKeyBloomBits(name)
		idx.data = append(idx.data, name...)
		idx.ends = append(idx.ends, uint32(len(idx.data)))
		cols++
	}
	if cols == 0 || cols > compactUnionMaxCols || len(always) != (cols+7)/8 {
		idx.ends = idx.ends[:savedEnds]
		idx.data = idx.data[:savedData]
		return 0, false
	}
	return bloom, true
}

// TemplateMayHaveKey returns false when tplID's top-level JSON key Bloom filter
// proves key is absent (zero false negatives, ~1.5 ns, 0 allocs).
func (d *TableDict) TemplateMayHaveKey(tplID uint16, key []byte) bool {
	if d == nil || int(tplID) >= len(d.keys.exact) || d.keys.exact[tplID] == 0 {
		return true
	}
	bits := tableDictKeyBloomBits(key)
	return d.keys.bloom[tplID]&bits == bits
}

// TemplateHasKey reports whether top-level JSON key is present in tplID.
// When exact is false, the template's keys were not indexed and callers must
// fall back to scanning. Zero allocations.
func (d *TableDict) TemplateHasKey(tplID uint16, key []byte) (present, exact bool) {
	if d == nil || int(tplID) >= len(d.keys.exact) || d.keys.exact[tplID] == 0 {
		return false, false
	}
	bits := tableDictKeyBloomBits(key)
	if d.keys.bloom[tplID]&bits != bits {
		return false, true
	}
	start := d.keys.span[tplID]
	end := d.keys.span[tplID+1]
	data := d.keys.data
	ends := d.keys.ends
	for i := start; i < end; i++ {
		ks := uint32(0)
		if i > 0 {
			ks = ends[i-1]
		}
		if bytes.Equal(data[ks:ends[i]], key) {
			return true, true
		}
	}
	return false, true
}

// LeafMayHaveKey reports whether any shape in v may contain top-level JSON key.
// For TableDict-backed standard templates and union templates without a sparse
// KV bag, absence is proven in O(shapes) without decoding row offsets or
// values. Zero false negatives, zero allocations.
func (v *CompactPrimaryStripeView) LeafMayHaveKey(key []byte) bool {
	if v == nil || !v.hasTableDict || v.dict == nil || v.shapeCount == 0 {
		return true
	}
	for shape := range v.shapeCount {
		start := uint32(0)
		if shape != 0 {
			start = binary.LittleEndian.Uint32(v.shapeDir[(shape-1)*4:])
		}
		end := binary.LittleEndian.Uint32(v.shapeDir[shape*4:])
		if end <= start || uint64(end) > uint64(len(v.shapeData)) || end-start < compactPrimaryShapeHeader {
			return true
		}
		raw := v.shapeData[start:end]
		kind := raw[6]
		if kind == compactShapeDictTpl {
			tplBytes := int(binary.LittleEndian.Uint32(raw[8:]))
			if tplBytes != 2 || compactPrimaryShapeHeader+2 > len(raw) {
				return true
			}
			tplID := binary.LittleEndian.Uint16(raw[compactPrimaryShapeHeader : compactPrimaryShapeHeader+2])
			present, exact := v.dict.TemplateHasKey(tplID, key)
			if !exact || present {
				return true
			}
			continue
		}
		if kind == compactShapeUnionDictTpl {
			// A sparse KV bag can carry arbitrary per-row keys not in the shared header.
			if raw[7]&unionFlagHasKV != 0 {
				return true
			}
			tplBytes := int(binary.LittleEndian.Uint32(raw[8:]))
			if tplBytes < 2 || compactPrimaryShapeHeader+2 > len(raw) {
				return true
			}
			tplID := binary.LittleEndian.Uint16(raw[compactPrimaryShapeHeader : compactPrimaryShapeHeader+2])
			present, exact := v.dict.TemplateHasKey(tplID, key)
			if !exact || present {
				return true
			}
			continue
		}
		return true
	}
	return false
}
