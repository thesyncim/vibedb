package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/thesyncim/vibecodec/compactprimary"
)

type compactPrimaryBuildScratch struct {
	payload            []byte
	shapeOrder         []uint16
	shapeEnds          []uint16
	shapeCodes         []byte
	streamValues       [][]byte
	counts             []uint16
	overflow           []byte
	stream             compactStreamScratch
	patchHeap          []byte
	patchEnds          []uint32
	patchValues        [][]byte
	patchMods          []compactPrimaryReplacementPatch
	patchGroups        []compactPrimaryStreamPatch
	patchStreams       []byte
	shapeDeltas        []int
	stamp              compactPrimaryStampScratch
	shapeRemap         []int32
	shapeRaw           []bool
	rawDocs            []byte
	rawEnds            []uint32
	union              compactPrimaryUnionScratch
	vcc                vccShapeScratch
	enableVCC1         bool
	bulkFSSTEnabled    bool
	bulkFSSTHints      [][]byte
	bulkShapeHints     [128]bulkShapeFSSTCache
	bulkShapeSkipHi    [128][3]uint64
	bulkUnionPreferred bool
	bulkUnionRecheck   uint8
	bulkRawTargetBytes int
}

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

func clearBulkShapeSlot(c *bulkShapeFSSTCache) { c.Clear() }

// SetBulkFSSTHints toggles cross-leaf FSST symbol-table reuse during bulk
// sorted ingest. Disabling clears all cached headers so hints never leak
// across tables or unrelated builds.
func (b *UnifiedPrimaryLeafBuilder) SetBulkFSSTHints(enabled bool) {
	if b == nil {
		return
	}
	b.compact.bulkFSSTEnabled = enabled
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
	bc.bulkFSSTEnabled = sc.bulkFSSTEnabled
	bc.bulkUnionPreferred = sc.bulkUnionPreferred
	bc.bulkUnionRecheck = sc.bulkUnionRecheck
	bc.bulkRawTargetBytes = sc.bulkRawTargetBytes
	bc.bulkShapeSkipHi = sc.bulkShapeSkipHi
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

type compactPrimaryReplacementPatch struct {
	shape   uint16
	hole    uint16
	ordinal uint16
	value   []byte
}

type compactPrimaryStreamPatch struct {
	shape    uint16
	hole     uint16
	offset   int
	oldBytes int
	newStart int
	newEnd   int
}

// BuildCompactPrimaryStripePayload builds the replacement class-6 VCS1 payload.
// It is exposed only inside storeio so the graph planner can measure a prefix
// before reserving its exact 4 KiB-rounded extent. Records are borrowed; the
// returned payload is borrowed from builder until its next compact build.
func BuildCompactPrimaryStripePayload(
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	return BuildCompactPrimaryStripePayloadWithDict(records, builder, nil)
}

// BuildCompactPrimaryStripePayloadWithDict builds the class-6 VCS1 payload
// using dict for shared shape templates (2 B template IDs) and pre-trained
// FSST symbol tables (VFD1, zero per-leaf training) when beneficial. Passing
// dict == nil produces byte-identical output to BuildCompactPrimaryStripePayload.
func BuildCompactPrimaryStripePayloadWithDict(
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	if err := prepareCompactPrimaryStripe(records, builder); err != nil {
		return nil, err
	}
	return buildPreparedCompactPrimaryStripePayloadWithDict(records, builder, dict)
}

// BuildCompactPrimaryStripePayloadWithVCC1 builds the class-6 VCS1 payload with
// inline VCC1 cross-column delta (compactStreamCrossDelta) and functional
// dependency dictionary folding (compactStreamCrossFD) enabled, choosing a
// cross-column stream only when strictly smaller than independent encoding.
// Kept explicit until CompactPrimaryScanDecoder/Fast handle the two stream kinds.
func BuildCompactPrimaryStripePayloadWithVCC1(
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	if err := prepareCompactPrimaryStripe(records, builder); err != nil {
		return nil, err
	}
	prev := builder.compact.enableVCC1
	builder.compact.enableVCC1 = true
	defer func() { builder.compact.enableVCC1 = prev }()
	return buildPreparedCompactPrimaryStripePayloadWithDict(records, builder, dict)
}

// EncodeCompactPrimaryStripeWithVCC1 writes a sealed primary leaf page with
// inline VCC1 cross-column compression enabled.
func EncodeCompactPrimaryStripeWithVCC1(
	dst []byte,
	header CommonPrimaryLeafHeader,
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	prev := builder.compact.enableVCC1
	builder.compact.enableVCC1 = true
	defer func() { builder.compact.enableVCC1 = prev }()
	return EncodeCompactPrimaryStripe(dst, header, records, builder)
}

func prepareCompactPrimaryStripe(
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
) error {
	return prepareCompactPrimaryStripeOptions(records, builder, false)
}

func prepareCompactPrimaryStripeUnplaced(
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
) error {
	return prepareCompactPrimaryStripeOptions(records, builder, true)
}

func prepareCompactPrimaryStripeOptions(
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
	unplaced bool,
) error {
	if builder == nil || len(records) > CompactPrimaryStripeMaxRows {
		return fmt.Errorf("%w: compact stripe input", ErrInvalidWrite)
	}
	for row := range records {
		if len(records[row].Key) == 0 || len(records[row].Key) > CommonPrimaryLeafMaxKeyBytes ||
			(records[row].Value.IsOverflow() == (len(records[row].Value.Inline) != 0)) ||
			row != 0 && bytes.Compare(records[row-1].Key, records[row].Key) >= 0 {
			return fmt.Errorf("%w: compact stripe record", ErrInvalidWrite)
		}
	}
	var err error
	if unplaced {
		err = builder.extractUnplaced(records)
	} else {
		err = builder.extract(records)
	}
	if err != nil {
		return err
	}
	return nil
}

func prepareCompactPrimaryGraphStripe(
	records []PrimaryGraphRecord,
	placed bool,
	builder *UnifiedPrimaryLeafBuilder,
) error {
	if builder == nil || len(records) > CompactPrimaryStripeMaxRows {
		return fmt.Errorf("%w: compact graph stripe input", ErrInvalidWrite)
	}
	return builder.extractPrimaryGraph(records, placed)
}

func buildPreparedCompactPrimaryStripePayload(
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	return buildPreparedCompactPrimaryStripePayloadWithDict(records, builder, nil)
}

func buildPreparedCompactPrimaryStripePayloadWithDict(
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	if builder == nil || builder.ensurePlanner().GraphRecords != nil ||
		len(records) > len(builder.records) ||
		len(records) > CompactPrimaryStripeMaxRows {
		return nil, fmt.Errorf("%w: prepared compact stripe input", ErrInvalidWrite)
	}
	return buildPreparedCompactPrimaryStripePayloadRowsWithDict(len(records), builder, dict)
}

func buildPreparedCompactPrimaryGraphStripePayload(
	records []PrimaryGraphRecord,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	if builder == nil || builder.ensurePlanner().GraphRecords == nil ||
		len(records) > len(builder.planner.GraphRecords) ||
		len(records) > CompactPrimaryStripeMaxRows {
		return nil, fmt.Errorf("%w: prepared compact graph stripe input", ErrInvalidWrite)
	}
	return buildPreparedCompactPrimaryStripePayloadRowsWithDict(len(records), builder, nil)
}

func buildPreparedCompactPrimaryStripePayloadRows(
	rowCount int,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	return buildPreparedCompactPrimaryStripePayloadRowsWithDict(rowCount, builder, nil)
}

func compactShapeWidth(outShapeCount int, hasOverflow bool) int {
	return compactprimary.CompactShapeWidth(outShapeCount, hasOverflow)
}

func packShapeCodesAndOrder(
	counts, shapeEnds, shapeOrder []uint16,
	shapeCodes []byte,
	rowCount, outShapeCount, shapeWidth int,
	rowShape func(row int) int,
) (countsOut, endsOut, orderOut []uint16, codesOut []byte) {
	return compactprimary.PackShapeCodesAndOrder(
		counts, shapeEnds, shapeOrder, shapeCodes,
		rowCount, outShapeCount, shapeWidth, rowShape,
	)
}

func appendShapeRankTable(
	payload []byte,
	counts []uint16,
	shapeCodes []byte,
	rowCount, outShapeCount, shapeWidth, restarts int,
) []byte {
	return compactprimary.AppendShapeRankTable(
		payload, counts, shapeCodes,
		rowCount, outShapeCount, shapeWidth, restarts,
	)
}

func (scratch *compactPrimaryBuildScratch) planSingletonRawRemap(
	builder *UnifiedPrimaryLeafBuilder,
	counts []uint16,
	shapeCount, restarts int,
) (outShapeCount int, remapped bool) {
	scratch.shapeRemap = scratch.shapeRemap[:0]
	scratch.shapeRaw = scratch.shapeRaw[:0]
	if builder.planner.OpaqueValues || builder.hasVRT1Shape() || shapeCount <= 1 {
		return shapeCount, false
	}
	existingRaw, eligible, saved := -1, 0, 0
	for shape := range shapeCount {
		if counts[shape] == 0 {
			continue
		}
		plan := &builder.planner.Shapes[shape]
		if plan.Holes == 1 && plan.StaticBytes == 0 {
			existingRaw = shape
			continue
		}
		if counts[shape] != 1 {
			continue
		}
		if dedicated := 4 + compactPrimaryShapeHeader + (8 + (plan.Holes+1)*4) + 2*restarts + compactStreamHeader*plan.Holes; dedicated > 2 {
			eligible++
			saved += dedicated - 2
		}
	}
	sharedFixed := 4 + compactPrimaryShapeHeader + 16 + 2*restarts + compactStreamHeader
	if existingRaw >= 0 {
		sharedFixed = 0
	}
	if (eligible < 2 && !(existingRaw >= 0 && eligible > 0)) || saved <= sharedFixed {
		return shapeCount, false
	}
	scratch.shapeRemap = slices.Grow(scratch.shapeRemap[:0], shapeCount)[:shapeCount]
	scratch.shapeRaw = slices.Grow(scratch.shapeRaw[:0], shapeCount)[:shapeCount]
	clear(scratch.shapeRaw)
	sharedRawOut, out := -1, 0
	for shape := range shapeCount {
		if counts[shape] == 0 {
			scratch.shapeRemap[shape] = -1
			continue
		}
		plan := &builder.planner.Shapes[shape]
		isRaw := plan.Holes == 1 && plan.StaticBytes == 0
		if !isRaw && counts[shape] == 1 {
			dedicated := 4 + compactPrimaryShapeHeader + (8 + (plan.Holes+1)*4) + 2*restarts + compactStreamHeader*plan.Holes
			isRaw = dedicated > 2
		}
		if isRaw {
			if sharedRawOut < 0 {
				sharedRawOut = out
				scratch.shapeRaw[out] = true
				out++
			}
			scratch.shapeRemap[shape] = int32(sharedRawOut)
			continue
		}
		scratch.shapeRemap[shape] = int32(out)
		out++
	}
	return out, true
}

func (scratch *compactPrimaryBuildScratch) encodeRawRemappedShape(
	payload []byte,
	builder *UnifiedPrimaryLeafBuilder,
	shapeRows []uint16,
	rowCount, entryStart, outShape, shapeDataStart int,
	hasStructural, hasTableDict *bool,
) ([]byte, error) {
	binary.LittleEndian.PutUint32(payload[entryStart:], uint32(len(shapeRows)))
	binary.LittleEndian.PutUint16(payload[entryStart+4:], 1)
	templateStart := len(payload)
	payload = appendZeroBytes(payload, 8+2*4)
	binary.LittleEndian.PutUint16(payload[templateStart:], 1)
	binary.LittleEndian.PutUint32(payload[entryStart+8:], 16)
	streamsStart := len(payload)
	scratch.rawDocs = scratch.rawDocs[:0]
	scratch.rawEnds = slices.Grow(scratch.rawEnds[:0], len(shapeRows))[:0]
	for _, encodedRow := range shapeRows {
		rowIndex := int(encodedRow)
		row := &builder.planner.Rows[rowIndex]
		origPlan := &builder.planner.Shapes[row.Shape]
		if origPlan.Template != nil {
			scratch.rawDocs = appendCanonicalFromTemplate(
				scratch.rawDocs, origPlan.Template, builder.planner.Heap, builder.planner.Spans[row.SpanStart:row.SpanEnd],
			)
		} else if origPlan.Holes == 1 && origPlan.StaticBytes == 0 {
			span := builder.planner.Spans[row.SpanStart]
			scratch.rawDocs = append(scratch.rawDocs, builder.canonicalOf(rowIndex)[span.Start:span.End]...)
		} else {
			scratch.rawDocs = append(scratch.rawDocs, builder.canonicalOf(rowIndex)...)
		}
		scratch.rawEnds = append(scratch.rawEnds, uint32(len(scratch.rawDocs)))
	}
	scratch.streamValues = slices.Grow(scratch.streamValues[:0], len(shapeRows))[:len(shapeRows)]
	prev := uint32(0)
	for ordinal, end := range scratch.rawEnds {
		scratch.streamValues[ordinal] = scratch.rawDocs[prev:end]
		prev = end
	}
	stream := scratch.stream.encodeShape(scratch.streamValues, shapeRows, rowCount)
	*hasStructural = *hasStructural || stream.kind == compactStreamStructural
	*hasTableDict = *hasTableDict || stream.kind == compactStreamDictFSST
	var err error
	payload, err = stream.appendBinary(payload)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[entryStart+12:], uint32(len(payload)-streamsStart))
	binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes+outShape*4:], uint32(len(payload)-shapeDataStart))
	return payload, nil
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

func fillShapeHoleValues(values [][]byte, builder *UnifiedPrimaryLeafBuilder, shapeRows []uint16, hole int) {
	for ordinal, encodedRow := range shapeRows {
		rowIndex := int(encodedRow)
		span := builder.planner.Spans[int(builder.planner.Rows[rowIndex].SpanStart)+hole]
		values[ordinal] = builder.canonicalOf(rowIndex)[span.Start:span.End]
	}
}

func (scratch *compactPrimaryBuildScratch) encodeStandardShape(
	payload []byte,
	builder *UnifiedPrimaryLeafBuilder,
	plan *unifiedPrimaryLeafShape,
	dict *TableDict,
	shapeRows []uint16,
	rowCount, entryStart, outShape, shapeDataStart int,
	hasStructural, hasTableDict, hasVCC1 *bool,
) ([]byte, error) {
	binary.LittleEndian.PutUint32(payload[entryStart:], uint32(len(shapeRows)))
	binary.LittleEndian.PutUint16(payload[entryStart+4:], uint16(plan.Holes))

	templateStart := len(payload)
	payload = appendCompactPrimaryTemplate(payload, builder, plan)
	templateBytes := len(payload) - templateStart
	if templateBytes != plan.EntryBytes {
		return nil, fmt.Errorf("%w: compact stripe template drift", ErrInvalidWrite)
	}
	payload = maybeCompactDictTemplate(payload, entryStart, templateStart, compactShapeDictTpl, dict, hasTableDict)
	templateBytes = len(payload) - templateStart
	binary.LittleEndian.PutUint32(payload[entryStart+8:], uint32(templateBytes))

	streamsStart := len(payload)
	for _, encodedRow := range shapeRows {
		row := &builder.planner.Rows[int(encodedRow)]
		if int(row.SpanEnd-row.SpanStart) != plan.Holes {
			return nil, fmt.Errorf("%w: compact stripe hole count", ErrInvalidWrite)
		}
	}
	scratch.streamValues = slices.Grow(scratch.streamValues[:0], len(shapeRows))[:len(shapeRows)]
	scratch.vcc.reset()
	var hintStreamRaw []byte
	var hintRows int
	var hintActive bool
	var bulkSlot *bulkShapeFSSTCache
	bulkSlotIdx := -1
	if payload[entryStart+6] == 0 {
		hintStreamRaw, hintRows, hintActive, bulkSlot, bulkSlotIdx = scratch.findShapeFSSTHints(payload[templateStart:streamsStart], outShape, plan.Holes)
	}
	var err error
	for hole := range plan.Holes {
		scratch.stream.fsstHintBody = nil
		scratch.stream.skipFSST = false
		if builder.merge.from != nil {
			stream, mErr := builder.mergeColumn(hole, shapeRows)
			if mErr != nil {
				return nil, mErr
			}
			*hasStructural = *hasStructural || stream.kind == compactStreamStructural
			*hasTableDict = *hasTableDict || stream.kind == compactStreamDictFSST
			if payload, err = stream.appendBinary(payload); err != nil {
				return nil, err
			}
			continue
		}
		if hintActive {
			if hs, adm := admittedCompactStreamWithDict(hintStreamRaw, scratch.stream.fsstHintView.dict); adm {
				if hs.kind == compactStreamStructural && len(hs.data) >= structuralHdrLen && StructuralKind(hs.data[3]) == StructuralFSST {
					scratch.stream.fsstHintBody = hs.data
				} else if hs.kind != compactStreamStructural && hintRows >= 16 && len(shapeRows) < hintRows*2 {
					scratch.stream.skipFSST = true
				}
				hintStreamRaw = hintStreamRaw[hs.encoded:]
			} else {
				hintActive = false
			}
		} else if bulkSlot != nil && hole < 256 {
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
		fillShapeHoleValues(scratch.streamValues, builder, shapeRows, hole)
		stream := scratch.stream.encodeShape(scratch.streamValues, shapeRows, rowCount)
		scratch.stream.fsstHintBody = nil
		scratch.stream.skipFSST = false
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
			} else if stream.kind != compactStreamStructural && len(shapeRows) >= 16 {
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
		if len(shapeRows) >= vccMinShapeRows {
			if vccStream, used := scratch.vcc.maybeEncodeShapeVCC1(hole, stream); used {
				stream = vccStream
				*hasVCC1 = true
			}
		}
		*hasStructural = *hasStructural || stream.kind == compactStreamStructural
		*hasTableDict = *hasTableDict || stream.kind == compactStreamDictFSST
		if payload, err = stream.appendBinary(payload); err != nil {
			return nil, err
		}
	}
	binary.LittleEndian.PutUint32(payload[entryStart+12:], uint32(len(payload)-streamsStart))
	binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes+outShape*4:], uint32(len(payload)-shapeDataStart))
	return payload, nil
}

func buildPreparedCompactPrimaryStripePayloadRowsWithDict(
	rowCount int,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	shapeCount, overflowCount := 0, 0
	for row := range rowCount {
		if shape := int(builder.planner.Rows[row].Shape); shape >= 0 {
			shapeCount = max(shapeCount, shape+1)
		}
		if _, overflow := builder.overflowAt(row); overflow {
			overflowCount++
		}
	}
	if shapeCount > rowCount || shapeCount > len(builder.planner.Shapes) || shapeCount > int(^uint16(0)) {
		return nil, fmt.Errorf("%w: compact stripe shapes", ErrInvalidWrite)
	}
	hasOverflow := overflowCount != 0
	scratch := &builder.compact
	if scratch.bulkFSSTEnabled && scratch.bulkUnionPreferred && scratch.bulkUnionRecheck > 0 &&
		builder.merge.from == nil && !builder.planner.OpaqueValues && !builder.hasVRT1Shape() &&
		shapeCount > 1 && !scratch.enableVCC1 {
		if unionPayload, used, uErr := buildUnionFirstStripePayload(rowCount, shapeCount, hasOverflow, builder, dict); uErr != nil {
			return nil, uErr
		} else if used {
			scratch.bulkUnionRecheck--
			return unionPayload, nil
		}
	}
	scratch.counts = slices.Grow(scratch.counts[:0], shapeCount)[:shapeCount]
	clear(scratch.counts)
	for row := range rowCount {
		shape := int(builder.planner.Rows[row].Shape)
		if shape < 0 {
			if _, overflow := builder.overflowAt(row); !overflow {
				return nil, fmt.Errorf("%w: compact stripe row shape", ErrInvalidWrite)
			}
			continue
		}
		if shape >= shapeCount {
			return nil, fmt.Errorf("%w: compact stripe row shape", ErrInvalidWrite)
		}
		scratch.counts[shape]++
	}
	restarts := (rowCount + compactStreamRestart - 1) / compactStreamRestart
	outShapeCount, remapped := scratch.planSingletonRawRemap(builder, scratch.counts, shapeCount, restarts)
	shapeWidth := compactShapeWidth(outShapeCount, hasOverflow)
	shapeCodeBytes := packedBytes(rowCount, shapeWidth)
	rankBytes64 := uint64(restarts) * uint64(outShapeCount) * 2
	if rankBytes64 > uint64(^uint32(0)) {
		return nil, fmt.Errorf("%w: compact stripe rank checkpoints", ErrInvalidWrite)
	}
	rankBytes := int(rankBytes64)

	var shapeEnds, shapeOrder []uint16
	var shapeCodes []byte
	scratch.counts, shapeEnds, shapeOrder, shapeCodes = packShapeCodesAndOrder(
		scratch.counts, scratch.shapeEnds, scratch.shapeOrder, scratch.shapeCodes,
		rowCount, outShapeCount, shapeWidth,
		func(row int) int {
			if shape := int(builder.planner.Rows[row].Shape); shape >= 0 && remapped {
				return int(scratch.shapeRemap[shape])
			} else {
				return shape
			}
		},
	)
	scratch.shapeEnds, scratch.shapeOrder, scratch.shapeCodes = shapeEnds, shapeOrder, shapeCodes

	scratch.streamValues = slices.Grow(scratch.streamValues[:0], rowCount)[:rowCount]
	keys := scratch.streamValues
	for row := range rowCount {
		keys[row] = builder.keyAt(row)
	}

	headerBytes := compactPrimaryHeaderBytes + 4*outShapeCount
	scratch.payload = slices.Grow(scratch.payload[:0], headerBytes)[:headerBytes]
	clear(scratch.payload)
	payload := scratch.payload
	copy(payload, compactPrimaryMagic)
	binary.LittleEndian.PutUint32(payload[4:], uint32(rowCount))
	binary.LittleEndian.PutUint16(payload[8:], uint16(outShapeCount))
	payload[10] = byte(shapeWidth)
	if hasOverflow {
		payload[11] = compactPrimaryHasOverflow
	}
	keyStart := len(payload)
	keyEncoding, kept := builder.keepKeys(keys)
	if !kept {
		keyEncoding = scratch.stream.encodeKeys(keys)
	}
	var err error
	if payload, err = keyEncoding.appendBinary(payload); err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[12:], uint32(len(payload)-keyStart))

	slotStart := len(payload)
	if rowCount <= CommonPrimaryLeafWideSlots {
		writeSlots := false
		for row := range rowCount {
			if builder.slotAt(row) != 0 {
				for r := range rowCount {
					if builder.slotAt(r) != uint8(r) {
						writeSlots = true
						break
					}
				}
				break
			}
		}
		if writeSlots {
			var used [4]uint64
			for row := range rowCount {
				slot := builder.slotAt(row)
				bit := uint64(1) << uint(slot&63)
				if used[slot>>6]&bit != 0 {
					return nil, fmt.Errorf("%w: compact stripe duplicate slot", ErrInvalidWrite)
				}
				used[slot>>6] |= bit
				payload = append(payload, slot)
			}
		}
	}
	binary.LittleEndian.PutUint32(payload[16:], uint32(shapeCodeBytes))
	binary.LittleEndian.PutUint32(payload[20:], uint32(rankBytes))
	binary.LittleEndian.PutUint32(payload[28:], uint32(len(payload)-slotStart))
	if hasOverflow {
		bitmapBytes := (rowCount + 7) / 8
		scratch.overflow = slices.Grow(scratch.overflow[:0], bitmapBytes)[:bitmapBytes]
		clear(scratch.overflow)
		for row := range rowCount {
			if _, overflow := builder.overflowAt(row); overflow {
				scratch.overflow[row>>3] |= byte(1) << uint(row&7)
			}
		}
		payload = append(payload, scratch.overflow...)
		for row := range rowCount {
			if ref, overflow := builder.overflowAt(row); overflow {
				start := len(payload)
				payload = appendZeroBytes(payload, PageRefSize)
				encodePageRef(payload[start:], ref)
			}
		}
	}
	payload = append(payload, shapeCodes...)
	payload = appendShapeRankTable(payload, scratch.counts, shapeCodes, rowCount, outShapeCount, shapeWidth, restarts)

	shapeDataStart := len(payload)
	hasStructural, hasTableDict, hasVCC1 := false, false, false
	prevDict := scratch.stream.tableDict
	scratch.stream.tableDict = dict
	defer func() { scratch.stream.tableDict = prevDict }()
	for outShape := range outShapeCount {
		shapeStart := uint16(0)
		if outShape != 0 {
			shapeStart = shapeEnds[outShape-1]
		}
		shapeRows := shapeOrder[shapeStart:shapeEnds[outShape]]
		entryStart := len(payload)
		payload = appendZeroBytes(payload, compactPrimaryShapeHeader)
		if remapped && scratch.shapeRaw[outShape] {
			payload, err = scratch.encodeRawRemappedShape(
				payload, builder, shapeRows, rowCount, entryStart, outShape, shapeDataStart,
				&hasStructural, &hasTableDict,
			)
		} else {
			origShape := outShape
			if remapped {
				origShape = int(builder.planner.Rows[shapeRows[0]].Shape)
			}
			payload, err = scratch.encodeStandardShape(
				payload, builder, &builder.planner.Shapes[origShape], dict,
				shapeRows, rowCount, entryStart, outShape, shapeDataStart,
				&hasStructural, &hasTableDict, &hasVCC1,
			)
		}
		if err != nil {
			return nil, err
		}
	}
	shapeBytes := len(payload) - shapeDataStart
	binary.LittleEndian.PutUint32(payload[24:], uint32(shapeBytes))
	summaryStart := len(payload)
	payload, err = appendPreparedCompactPrimarySummaries(payload, builder, rowCount)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint16(
		payload[32:], uint16(len(builder.compactSummaryPointers)),
	)
	binary.LittleEndian.PutUint32(payload[36:], uint32(len(payload)-summaryStart))
	payload, stamped, err := appendCompactPrimaryStamps(payload, builder, rowCount)
	if err != nil {
		return nil, err
	}
	if stamped {
		payload[11] |= compactPrimaryHasStamps
	}
	if hasStructural {
		payload[11] |= compactPrimaryHasStructural
	}
	if hasTableDict {
		payload[11] |= compactPrimaryHasTableDict
	}
	if hasVCC1 {
		payload[11] |= compactPrimaryHasVCC1
	}
	scratch.payload = payload
	if !builder.planner.OpaqueValues && !builder.hasVRT1Shape() && shapeCount > 1 && !hasVCC1 {
		if unionPayload, used, uErr := tryBuildUnionStripePayload(rowCount, shapeCount, outShapeCount, hasOverflow, builder, payload, dict); uErr != nil {
			return nil, uErr
		} else if used {
			if scratch.bulkFSSTEnabled {
				scratch.bulkUnionPreferred = true
				scratch.bulkUnionRecheck = 64
			}
			return unionPayload, nil
		} else if scratch.bulkFSSTEnabled {
			scratch.bulkUnionPreferred = false
			scratch.bulkUnionRecheck = 0
		}
	}
	return payload, nil
}

func setFSSTHint(hints *[][]byte, hole int, hdr []byte) {
	compactprimary.SetFSSTHint(hints, hole, hdr)
}

func appendZeroBytes(dst []byte, n int) []byte {
	return compactprimary.AppendZeroBytes(dst, n)
}

func appendCanonicalFromTemplate(dst, template, heap []byte, spans []UnifiedTokenSpan) []byte {
	holes := int(binary.LittleEndian.Uint16(template))
	ends := template[8 : 8+(holes+1)*4]
	static := template[8+(holes+1)*4:]
	prev := uint32(0)
	for i := range holes {
		end := binary.LittleEndian.Uint32(ends[i*4:])
		dst = append(dst, static[prev:end]...)
		dst = append(dst, heap[spans[i].Start:spans[i].End]...)
		prev = end
	}
	end := binary.LittleEndian.Uint32(ends[holes*4:])
	return append(dst, static[prev:end]...)
}

func appendCompactPrimaryTemplate(
	dst []byte,
	builder *UnifiedPrimaryLeafBuilder,
	shape *unifiedPrimaryLeafShape,
) []byte {
	if shape.Template != nil {
		return append(dst, shape.Template...)
	}
	start := len(dst)
	hdrLen := 8 + (shape.Holes+1)*4
	dst = slices.Grow(dst, hdrLen)[:start+hdrLen]
	clear(dst[start : start+hdrLen])
	binary.LittleEndian.PutUint16(dst[start:], uint16(shape.Holes))
	binary.LittleEndian.PutUint32(dst[start+4:], uint32(shape.StaticBytes))
	row := shape.FirstRow
	canonical := builder.canonicalOf(row)
	spans := builder.planner.Spans[builder.planner.Rows[row].SpanStart:builder.planner.Rows[row].SpanEnd]
	previous, written := uint32(0), 0
	for segment := 0; segment <= len(spans); segment++ {
		end := uint32(len(canonical))
		if segment < len(spans) {
			end = spans[segment].Start
		}
		dst = append(dst, canonical[previous:end]...)
		written += int(end - previous)
		binary.LittleEndian.PutUint32(dst[start+8+segment*4:], uint32(written))
		if segment < len(spans) {
			previous = spans[segment].End
		}
	}
	return dst
}

func EncodeCompactPrimaryStripe(
	dst []byte,
	header CommonPrimaryLeafHeader,
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	return EncodeCompactPrimaryStripeWithDict(dst, header, records, builder, nil)
}

// EncodeCompactPrimaryStripeWithDict encodes records into dst using optional
// shared TableDict templates and FSST symbol tables.
func EncodeCompactPrimaryStripeWithDict(
	dst []byte,
	header CommonPrimaryLeafHeader,
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	payloadBytes, err := BuildCompactPrimaryStripePayloadWithDict(records, builder, dict)
	if err != nil {
		return nil, err
	}
	return encodeCompactPrimaryStripePayload(dst, header, payloadBytes)
}

func encodeCompactPrimaryGraphStripe(
	dst []byte,
	header CommonPrimaryLeafHeader,
	records []PrimaryGraphRecord,
	placed bool,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	if err := prepareCompactPrimaryGraphStripe(records, placed, builder); err != nil {
		return nil, err
	}
	payloadBytes, err := buildPreparedCompactPrimaryGraphStripePayload(records, builder)
	if err != nil {
		return nil, err
	}
	return encodeCompactPrimaryStripePayload(dst, header, payloadBytes)
}

func encodeCompactPrimaryStripePayload(
	dst []byte,
	header CommonPrimaryLeafHeader,
	payloadBytes []byte,
) ([]byte, error) {
	extent := int(header.PageSize)
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(header.Bucket)
	if !logicalOK || header.StoreID == ([16]byte{}) || header.Generation == 0 ||
		extent < int(physicalPageQuantum) || extent%int(physicalPageQuantum) != 0 ||
		extent > int(MaxPhysicalPageSize) || len(dst) < extent ||
		len(payloadBytes) > extent-PageHeaderSize-PageTrailerSize {
		return nil, fmt.Errorf("%w: compact stripe page", ErrInvalidWrite)
	}
	payload, err := initPageAroundPayload(dst, PageHeader{
		StoreID: header.StoreID, Generation: header.Generation,
		LogicalID: logicalID, PageSize: header.PageSize,
		PayloadLength: uint32(len(payloadBytes)), Kind: PagePrimaryLeaf,
	})
	if err != nil {
		return nil, err
	}
	copy(payload, payloadBytes)
	page := dst[:extent]
	if _, err := sealInitializedPage(page); err != nil {
		return nil, err
	}
	return page, nil
}

// compactPrimaryStripeExtentClass quantizes a compact leaf's required byte size
// into 4 KiB-aligned size classes (4, 8, 12, 16, 24, 32, 48, 64 KiB). Adding
// the midpoint classes (12, 24, 48 KiB) bounds per-step slack to <=1.5x above
// 8 KiB while keeping every extent a multiple of the 4 KiB physical quantum for
// PageCache zone-run allocation and offset-coalescing free-log reuse.
func compactPrimaryStripeExtentClass(need int) int {
	return compactprimary.StripeExtentClass(need)
}

// EncodeBestCompactPrimaryStripe encodes a complete mutation/checkpoint row
// set at its smallest extent class (4/8/12/16/24/32/48/64 KiB).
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

func EncodeBestCompactPrimaryStripe(
	dst []byte,
	header CommonPrimaryLeafHeader,
	seed [16]byte,
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
) ([]byte, error) {
	return EncodeBestCompactPrimaryStripeWithDict(dst, header, seed, records, builder, nil)
}

// EncodeBestCompactPrimaryStripeWithDict encodes a complete mutation/checkpoint
// row set at its smallest extent class using optional shared TableDict entries.
func EncodeBestCompactPrimaryStripeWithDict(
	dst []byte,
	header CommonPrimaryLeafHeader,
	seed [16]byte,
	records []CommonPrimaryLeafRecord,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	if builder == nil || header.StoreID != seed {
		return nil, fmt.Errorf("%w: compact fold input", ErrInvalidWrite)
	}
	payload, err := BuildCompactPrimaryStripePayloadWithDict(records, builder, dict)
	if err != nil {
		return nil, err
	}
	return encodeSmallestCompactPrimaryStripe(dst, header, payload)
}

// SealPlannedCompactPrimaryStripe writes the page of a leaf from the payload
// that PrimaryValueLeafWindowPlanner.PlanUnplaced built for its rows. A leaf
// within the slot geometry needs its slots placed, so its rows have to be
// encoded again.
func SealPlannedCompactPrimaryStripe(
	dst []byte, header CommonPrimaryLeafHeader, payload []byte, rows int,
) ([]byte, error) {
	if rows <= CommonPrimaryLeafWideSlots || len(payload) == 0 {
		return nil, fmt.Errorf("%w: planned leaf rows", ErrInvalidWrite)
	}
	return encodeSmallestCompactPrimaryStripe(dst, header, payload)
}

// encodeSmallestCompactPrimaryStripe seals payload in its smallest extent class.
func encodeSmallestCompactPrimaryStripe(
	dst []byte, header CommonPrimaryLeafHeader, payload []byte,
) ([]byte, error) {
	need := PageHeaderSize + len(payload) + PageTrailerSize
	extent := compactPrimaryStripeExtentClass(need)
	if extent > CommonPrimaryLeafMaxExtentBytes {
		return nil, ErrCommonPrimaryLeafFull
	}
	if extent > len(dst) {
		return nil, fmt.Errorf("%w: compact fold destination", ErrInvalidWrite)
	}
	header.PageSize = uint32(extent)
	return encodeCompactPrimaryStripePayload(dst[:extent], header, payload)
}

// CloneCompactPrimaryStripeGeneration copies an unchanged compact leaf into
// another COW generation and reseals it. It is valid only when row content and
// posting slots are unchanged.
func CloneCompactPrimaryStripeGeneration(
	dst, src []byte,
	generation uint64,
) ([]byte, error) {
	header, _, err := OpenPage(src)
	if err != nil || header.Kind != PagePrimaryLeaf ||
		PrimaryLeafClass(src) != CommonPrimaryLeafCompact ||
		generation == 0 || generation == header.Generation || generation >= uint64(1)<<48 ||
		len(dst) < len(src) || commonPrimaryLeafOverlaps(dst, src) {
		return nil, fmt.Errorf("%w: compact generation clone", ErrInvalidWrite)
	}
	page := dst[:len(src)]
	copy(page, src)
	binary.LittleEndian.PutUint64(page[24:32], generation)
	if _, err := sealPage(page, false); err != nil {
		return nil, err
	}
	return page, nil
}
