package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/templatepage"
)

type compactPrimaryBuildScratch struct {
	payload            []byte
	shapeOrder         []uint16
	shapeEnds          []uint16
	shapeCodes         []byte
	streamValues       [][]byte
	counts             []uint16
	stream             compactStreamScratch
	patchHeap          []byte
	patchEnds          []uint32
	patchValues        [][]byte
	patchMods          []compactPrimaryReplacementPatch
	patchGroups        []compactPrimaryStreamPatch
	patchStreams       []byte
	templateUpdate     *templatepage.UpdateScratch
	templateUpdates    []templatepage.RowUpdate
	templateBuf        []byte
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
	bulkShapeHints     []bulkShapeFSSTCache
	bulkShapeSkipHi    [][3]uint64
	bulkUnionPreferred bool
	bulkUnionRecheck   uint8
	bulkRawTargetBytes int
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
		if builder.merge.from != nil && builder.merge.source[encodedRow] >= 0 {
			continue // the stored shape was checked by beginColumns
		}
		row := &builder.planner.Rows[int(encodedRow)]
		if int(row.SpanEnd-row.SpanStart) != plan.Holes {
			return nil, fmt.Errorf("%w: compact stripe hole count", ErrInvalidWrite)
		}
	}
	if builder.merge.from == nil {
		scratch.streamValues = slices.Grow(scratch.streamValues[:0], len(shapeRows))[:len(shapeRows)]
	}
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
			// Rendered changes occupy the heap prefix throughout the merge.
			// Stored spellings added by this column expire after appendBinary.
			heapStart := len(builder.planner.Heap)
			stream, mErr := builder.mergeColumn(hole, shapeRows)
			if mErr != nil {
				return nil, mErr
			}
			*hasStructural = *hasStructural || stream.kind == compactStreamStructural
			*hasTableDict = *hasTableDict || stream.kind == compactStreamDictFSST
			if payload, err = stream.appendBinary(payload); err != nil {
				return nil, err
			}
			builder.planner.Heap = builder.planner.Heap[:heapStart]
			continue
		}
		hintStreamRaw, hintActive = scratch.applyHoleFSSTHint(hintStreamRaw, hintRows, hintActive, bulkSlot, bulkSlotIdx, outShape, hole, len(shapeRows))
		fillShapeHoleValues(scratch.streamValues, builder, shapeRows, hole)
		stream := scratch.stream.encodeShape(scratch.streamValues, shapeRows, rowCount)
		scratch.stream.fsstHintBody = nil
		scratch.stream.skipFSST = false
		scratch.recordHoleFSSTHint(bulkSlot, bulkSlotIdx, outShape, hole, len(shapeRows), stream)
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

func (scratch *compactPrimaryBuildScratch) tallyCompactPrimaryShapes(
	rowCount int, builder *UnifiedPrimaryLeafBuilder,
) (shapeCount int, hasOverflow bool, err error) {
	overflowCount := 0
	for row := range rowCount {
		if shape := int(builder.planner.Rows[row].Shape); shape >= 0 {
			shapeCount = max(shapeCount, shape+1)
		}
		if _, overflow := builder.overflowAt(row); overflow {
			overflowCount++
		}
	}
	if shapeCount > rowCount || shapeCount > len(builder.planner.Shapes) || shapeCount > int(^uint16(0)) {
		return 0, false, fmt.Errorf("%w: compact stripe shapes", ErrInvalidWrite)
	}
	hasOverflow = overflowCount != 0
	scratch.counts = slices.Grow(scratch.counts[:0], shapeCount)[:shapeCount]
	clear(scratch.counts)
	for row := range rowCount {
		shape := int(builder.planner.Rows[row].Shape)
		if shape < 0 {
			if _, overflow := builder.overflowAt(row); !overflow {
				return 0, false, fmt.Errorf("%w: compact stripe row shape", ErrInvalidWrite)
			}
			continue
		}
		if shape >= shapeCount {
			return 0, false, fmt.Errorf("%w: compact stripe row shape", ErrInvalidWrite)
		}
		scratch.counts[shape]++
	}
	return shapeCount, hasOverflow, nil
}

func buildPreparedCompactPrimaryStripePayloadRowsWithDict(
	rowCount int,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	shapeCount, hasOverflow, err := builder.compact.tallyCompactPrimaryShapes(rowCount, builder)
	if err != nil {
		return nil, err
	}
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
			shape := int(builder.planner.Rows[row].Shape)
			if shape >= 0 && remapped {
				return int(scratch.shapeRemap[shape])
			}
			return shape
		},
	)
	scratch.shapeEnds, scratch.shapeOrder, scratch.shapeCodes = shapeEnds, shapeOrder, shapeCodes

	payload := initCompactPrimaryHeader(scratch.payload, rowCount, outShapeCount, shapeWidth)
	scratch.payload = payload
	if hasOverflow {
		payload[11] = compactPrimaryHasOverflow
	}
	keyStart := len(payload)
	keyEncoding := builder.encodeKeys(rowCount)
	if payload, err = keyEncoding.appendBinary(payload); err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[12:], uint32(len(payload)-keyStart))

	slotStart := len(payload)
	var slotsOK bool
	if payload, slotsOK = appendCompactPrimarySlots(payload, rowCount, builder.slotAt); !slotsOK {
		return nil, fmt.Errorf("%w: compact stripe duplicate slot", ErrInvalidWrite)
	}
	binary.LittleEndian.PutUint32(payload[16:], uint32(shapeCodeBytes))
	binary.LittleEndian.PutUint32(payload[20:], uint32(rankBytes))
	binary.LittleEndian.PutUint32(payload[28:], uint32(len(payload)-slotStart))
	if hasOverflow {
		payload = appendCompactPrimaryOverflow(payload, rowCount, builder.overflowAt)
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
	return scratch.finalizeCompactPrimaryPayload(
		payload, builder, dict, rowCount, shapeCount, outShapeCount, shapeDataStart,
		hasOverflow, hasStructural, hasTableDict, hasVCC1,
	)
}

func (scratch *compactPrimaryBuildScratch) finalizeCompactPrimaryPayload(
	payload []byte,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
	rowCount, shapeCount, outShapeCount, shapeDataStart int,
	hasOverflow, hasStructural, hasTableDict, hasVCC1 bool,
) ([]byte, error) {
	binary.LittleEndian.PutUint32(payload[24:], uint32(len(payload)-shapeDataStart))
	summaryStart := len(payload)
	payload, err := appendPreparedCompactPrimarySummaries(payload, builder, rowCount)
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
