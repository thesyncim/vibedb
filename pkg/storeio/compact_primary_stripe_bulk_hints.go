package storeio

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibecodec/compactprimary"
)

// SetBulkFixedSchema supplies precomputed static-segment and per-row hole
// lengths for a single sorted-key canonical JSON shape during bulk sorted
// ingest, letting extractRows skip vibejson tape building, canonical checks,
// and shape matching. Passing holes <= 0 clears the hint.
func (b *UnifiedPrimaryLeafBuilder) SetBulkFixedSchema(holes, staticBytes int, segLens, holeLens []uint16) {
	if b == nil {
		return
	}
	b.ensurePlanner().SetBulkFixedSchema(holes, staticBytes, segLens, holeLens)
}

// SetBulkCanonical marks incoming rows as already validated canonical JSON
// during bulk sorted ingest so extractRow skips the redundant
// indexIsCanonicalValidatedTape pass while still running full JSON tape
// building and UTF-8 validation.
func (b *UnifiedPrimaryLeafBuilder) SetBulkCanonical(enabled bool) {
	if b == nil {
		return
	}
	b.ensurePlanner().SetBulkCanonical(enabled)
}

type bulkShapeFSSTCache = compactprimary.BulkShapeFSSTCache

// Only bulk ingest learns shapes across leaves. One builder-owned allocation
// on first enable keeps the 128-entry cache out of every checkpoint lane.
type bulkShapeStorage struct {
	hints  [128]bulkShapeFSSTCache
	skipHi [128][3]uint64
}

func clearBulkShapeSlot(c *bulkShapeFSSTCache) { c.Clear() }

// SetBulkFSSTHints toggles cross-leaf FSST symbol-table reuse during bulk
// sorted ingest. Disabling clears all cached headers so hints never leak
// across tables or unrelated builds.
func (b *UnifiedPrimaryLeafBuilder) SetBulkFSSTHints(enabled bool) {
	if b == nil {
		return
	}
	b.compact.bulkFSSTEnabled = enabled
	if enabled && b.compact.bulkShapeHints == nil {
		storage := new(bulkShapeStorage)
		b.compact.bulkShapeHints = storage.hints[:]
		b.compact.bulkShapeSkipHi = storage.skipHi[:]
	}
	if !enabled {
		for i := range b.compact.bulkFSSTHints {
			b.compact.bulkFSSTHints[i] = b.compact.bulkFSSTHints[i][:0]
		}
		for si := range b.compact.bulkShapeHints {
			clearBulkShapeSlot(&b.compact.bulkShapeHints[si])
		}
		clear(b.compact.bulkShapeSkipHi[:])
		b.compact.bulkUnionPreferred = false
		b.compact.bulkUnionRecheck = 0
		b.compact.bulkRawTargetBytes = 0
		b.compact.union.clearBulkHints()
	}
}

// CopyBulkFSSTHintsFrom replaces b's cached FSST hint tables with deep copies
// of src's tables so parallel worker builders never alias src's buffers.
func (b *UnifiedPrimaryLeafBuilder) CopyBulkFSSTHintsFrom(src *UnifiedPrimaryLeafBuilder) {
	if b == nil || src == nil || b == src {
		return
	}
	bc, sc := &b.compact, &src.compact
	b.SetBulkFSSTHints(sc.bulkFSSTEnabled)
	if !sc.bulkFSSTEnabled {
		return
	}
	bc.bulkUnionPreferred = sc.bulkUnionPreferred
	bc.bulkUnionRecheck = sc.bulkUnionRecheck
	bc.bulkRawTargetBytes = sc.bulkRawTargetBytes
	copy(bc.bulkShapeSkipHi, sc.bulkShapeSkipHi)
	bc.union.copyBulkHintsFrom(&sc.union)
	if len(sc.bulkFSSTHints) > len(bc.bulkFSSTHints) {
		bc.bulkFSSTHints = slices.Grow(bc.bulkFSSTHints, len(sc.bulkFSSTHints)-len(bc.bulkFSSTHints))[:len(sc.bulkFSSTHints)]
	}
	for i := range bc.bulkFSSTHints {
		if i < len(sc.bulkFSSTHints) && len(sc.bulkFSSTHints[i]) > 0 {
			bc.bulkFSSTHints[i] = append(bc.bulkFSSTHints[i][:0], sc.bulkFSSTHints[i]...)
		} else {
			bc.bulkFSSTHints[i] = bc.bulkFSSTHints[i][:0]
		}
	}
	for si := range bc.bulkShapeHints {
		dst, s := &bc.bulkShapeHints[si], &sc.bulkShapeHints[si]
		if len(s.Template) == 0 {
			clearBulkShapeSlot(dst)
			continue
		}
		dst.Template = append(dst.Template[:0], s.Template...)
		dst.SkipMask = s.SkipMask
		if len(s.Hints) > len(dst.Hints) {
			dst.Hints = slices.Grow(dst.Hints, len(s.Hints)-len(dst.Hints))[:len(s.Hints)]
		}
		for hi := range dst.Hints {
			if hi < len(s.Hints) && len(s.Hints[hi]) > 0 {
				dst.Hints[hi] = append(dst.Hints[hi][:0], s.Hints[hi]...)
			} else {
				dst.Hints[hi] = dst.Hints[hi][:0]
			}
		}
	}
}

// MergeBulkFSSTHintsFrom folds newly learned shapes, FSST headers, and skip
// masks from src into b. Call sequentially after parallel workers complete.
func (b *UnifiedPrimaryLeafBuilder) MergeBulkFSSTHintsFrom(src *UnifiedPrimaryLeafBuilder) {
	if b == nil || src == nil || b == src {
		return
	}
	bc, sc := &b.compact, &src.compact
	if !bc.bulkFSSTEnabled {
		return
	}
	if sc.bulkUnionPreferred && !bc.bulkUnionPreferred {
		bc.bulkUnionPreferred = true
		bc.bulkUnionRecheck = sc.bulkUnionRecheck
	}
	if sc.bulkRawTargetBytes > 0 && bc.bulkRawTargetBytes == 0 {
		bc.bulkRawTargetBytes = sc.bulkRawTargetBytes
	}
	bc.union.mergeBulkHintsFrom(&sc.union)
	for hi, h := range sc.bulkFSSTHints {
		if len(h) > 0 && (hi >= len(bc.bulkFSSTHints) || len(bc.bulkFSSTHints[hi]) == 0) {
			setFSSTHint(&bc.bulkFSSTHints, hi, h)
		}
	}
	for si := range sc.bulkShapeHints {
		s := &sc.bulkShapeHints[si]
		if len(s.Template) == 0 {
			continue
		}
		var dst *bulkShapeFSSTCache
		di := -1
		for idx := range bc.bulkShapeHints {
			cand := &bc.bulkShapeHints[idx]
			if len(cand.Template) == 0 {
				clearBulkShapeSlot(cand)
				clear(bc.bulkShapeSkipHi[idx][:])
				cand.Template = append(cand.Template[:0], s.Template...)
				dst = cand
				di = idx
				break
			}
			if bytes.Equal(cand.Template, s.Template) {
				dst = cand
				di = idx
				break
			}
		}
		if dst == nil {
			continue
		}
		dst.SkipMask |= s.SkipMask
		for w := range 3 {
			bc.bulkShapeSkipHi[di][w] |= sc.bulkShapeSkipHi[si][w]
		}
		for hi, h := range s.Hints {
			if len(h) > 0 && (hi >= len(dst.Hints) || len(dst.Hints[hi]) == 0) {
				setFSSTHint(&dst.Hints, hi, h)
				if hi < 64 {
					dst.SkipMask &^= uint64(1) << uint(hi)
				} else if hi < 256 {
					w := (hi - 64) >> 6
					bc.bulkShapeSkipHi[di][w] &^= uint64(1) << uint((hi-64)&63)
				}
			}
		}
	}
}

func (scratch *compactPrimaryBuildScratch) findShapeFSSTHints(
	templateRaw []byte, outShape, holes int,
) (hintStreamRaw []byte, hintRows int, hintActive bool, bulkSlot *bulkShapeFSSTCache, bulkSlotIdx int) {
	if hv := scratch.stream.fsstHintView; hv != nil {
		if he, ok := hv.shapeEntry(outShape); ok && he.template.holes == holes && bytes.Equal(he.template.raw, templateRaw) {
			return he.streamRaw, he.rows, true, nil, -1
		}
		for hi := range hv.shapeCount {
			if hi == outShape {
				continue
			}
			if he, ok := hv.shapeEntry(hi); ok && he.template.holes == holes && bytes.Equal(he.template.raw, templateRaw) {
				return he.streamRaw, he.rows, true, nil, -1
			}
		}
	}
	if scratch.bulkFSSTEnabled {
		for si := range scratch.bulkShapeHints {
			c := &scratch.bulkShapeHints[si]
			if len(c.Template) == 0 {
				clearBulkShapeSlot(c)
				clear(scratch.bulkShapeSkipHi[si][:])
				c.Template = append(c.Template[:0], templateRaw...)
				return nil, 0, false, c, si
			}
			if bytes.Equal(c.Template, templateRaw) {
				return nil, 0, false, c, si
			}
		}
	}
	return nil, 0, false, nil, -1
}

func (scratch *compactPrimaryBuildScratch) applyHoleFSSTHint(
	hintStreamRaw []byte, hintRows int, hintActive bool,
	bulkSlot *bulkShapeFSSTCache, bulkSlotIdx, outShape, hole, shapeRowCount int,
) ([]byte, bool) {
	if hintActive {
		if hs, adm := admittedCompactStreamWithDict(hintStreamRaw, scratch.stream.fsstHintView.dict); adm {
			if hs.kind == compactStreamStructural && len(hs.data) >= structuralHdrLen && StructuralKind(hs.data[3]) == StructuralFSST {
				scratch.stream.fsstHintBody = hs.data
			} else if hs.kind != compactStreamStructural && hintRows >= 16 && shapeRowCount < hintRows*2 {
				scratch.stream.skipFSST = true
			}
			return hintStreamRaw[hs.encoded:], true
		}
		return hintStreamRaw, false
	}
	if bulkSlot != nil && hole < 256 {
		if hole < len(bulkSlot.Hints) && len(bulkSlot.Hints[hole]) > 0 {
			scratch.stream.fsstHintBody = bulkSlot.Hints[hole]
		} else if hole < 64 && bulkSlot.SkipMask&(uint64(1)<<uint(hole)) != 0 {
			scratch.stream.skipFSST = true
		} else if hole >= 64 && bulkSlotIdx >= 0 && scratch.bulkShapeSkipHi[bulkSlotIdx][(hole-64)>>6]&(uint64(1)<<uint((hole-64)&63)) != 0 {
			scratch.stream.skipFSST = true
		}
	} else if scratch.bulkFSSTEnabled && outShape == 0 && hole < len(scratch.bulkFSSTHints) && len(scratch.bulkFSSTHints[hole]) > 0 {
		scratch.stream.fsstHintBody = scratch.bulkFSSTHints[hole]
	}
	return hintStreamRaw, hintActive
}

func (scratch *compactPrimaryBuildScratch) recordHoleFSSTHint(
	bulkSlot *bulkShapeFSSTCache, bulkSlotIdx, outShape, hole, shapeRowCount int,
	stream compactStreamEncoding,
) {
	if bulkSlot != nil && hole < 256 {
		if stream.kind == compactStreamStructural && len(stream.data) >= structuralHdrLen && StructuralKind(stream.data[3]) == StructuralFSST {
			if hdr, ok := fsstSerializedHeader(stream.data); ok {
				setFSSTHint(&bulkSlot.Hints, hole, hdr)
				if hole < 64 {
					bulkSlot.SkipMask &^= uint64(1) << uint(hole)
				} else if bulkSlotIdx >= 0 {
					scratch.bulkShapeSkipHi[bulkSlotIdx][(hole-64)>>6] &^= uint64(1) << uint((hole-64)&63)
				}
			}
		} else if stream.kind != compactStreamStructural && shapeRowCount >= 16 {
			if hole < 64 {
				bulkSlot.SkipMask |= uint64(1) << uint(hole)
			} else if bulkSlotIdx >= 0 {
				scratch.bulkShapeSkipHi[bulkSlotIdx][(hole-64)>>6] |= uint64(1) << uint((hole-64)&63)
			}
		}
	} else if scratch.bulkFSSTEnabled && outShape == 0 && hole < 64 && stream.kind == compactStreamStructural {
		if hdr, ok := fsstSerializedHeader(stream.data); ok {
			setFSSTHint(&scratch.bulkFSSTHints, hole, hdr)
		}
	}
}

func setFSSTHint(hints *[][]byte, hole int, hdr []byte) {
	compactprimary.SetFSSTHint(hints, hole, hdr)
}

// SetBaseFSSTHint supplies an admitted base stripe whose StructuralFSST
// symbol tables may be reused when re-encoding the same shape's columns,
// avoiding full FSST retraining on single-row inserts/folds. Callers must
// clear it with SetBaseFSSTHint(nil) immediately after the encode call.
func (b *UnifiedPrimaryLeafBuilder) SetBaseFSSTHint(base *CompactPrimaryStripeView) {
	if b == nil {
		return
	}
	b.compact.stream.fsstHintView = base
	b.compact.stream.fsstHintBody = nil
	b.compact.stream.skipFSST = false
}
