package storeio

import "encoding/binary"

// LeafMayHaveKey reports whether any shape in v may contain JSON field key.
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
