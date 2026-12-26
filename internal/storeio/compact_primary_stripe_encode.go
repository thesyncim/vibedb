package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"slices"
)

type compactPrimaryBuildScratch struct {
	payload           []byte
	shapeOrder        []uint16
	shapeEnds         []uint16
	shapeCodes        []byte
	streamValues      [][]byte
	counts            []uint16
	overflow          []byte
	stream            compactStreamScratch
	patchHeap         []byte
	patchEnds         []uint32
	patchValues       [][]byte
	patchMods         []compactPrimaryReplacementPatch
	patchGroups       []compactPrimaryStreamPatch
	patchStreams      []byte
	shapeDeltas       []int
	stamp             compactPrimaryStampScratch
	shapeRemap        []int32
	shapeRaw          []bool
	rawDocs           []byte
	rawEnds           []uint32
	union             compactPrimaryUnionScratch
	vcc               vccShapeScratch
	enableVCC1        bool
	bulkFSSTEnabled   bool
	bulkCanonical     bool
	bulkFSSTHints     [][]byte
	bulkShapeHints    [4]bulkShapeFSSTCache
	bulkShapeOn       bool
	bulkShapeHoles    int
	bulkShapeStatic   int
	bulkShapeSegLens  []uint16
	bulkShapeHoleLens []uint16
}

// SetBulkFixedSchema supplies precomputed static-segment and per-row hole
// lengths for a single sorted-key canonical JSON shape during bulk sorted
// ingest, letting extractRows skip vibejson tape building, canonical checks,
// and shape matching. Passing holes <= 0 clears the hint.
func (b *UnifiedPrimaryLeafBuilder) SetBulkFixedSchema(holes, staticBytes int, segLens, holeLens []uint16) {
	if b == nil {
		return
	}
	if holes <= 0 || len(segLens) != holes+1 {
		b.compact.bulkShapeOn = false
		b.compact.bulkShapeHoles = 0
		b.compact.bulkShapeStatic = 0
		b.compact.bulkShapeSegLens = nil
		b.compact.bulkShapeHoleLens = nil
		return
	}
	b.compact.bulkShapeOn = true
	b.compact.bulkShapeHoles = holes
	b.compact.bulkShapeStatic = staticBytes
	b.compact.bulkShapeSegLens = segLens
	b.compact.bulkShapeHoleLens = holeLens
}

// SetBulkCanonical marks incoming rows as already validated canonical JSON
// during bulk sorted ingest so extractRow skips the redundant
// indexIsCanonicalValidatedTape pass while still running full JSON tape
// building and UTF-8 validation.
func (b *UnifiedPrimaryLeafBuilder) SetBulkCanonical(enabled bool) {
	if b == nil {
		return
	}
	b.compact.bulkCanonical = enabled
}

type bulkShapeFSSTCache struct {
	template []byte
	skipMask uint64
	hints    [][]byte
}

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
			c := &b.compact.bulkShapeHints[si]
			c.template = c.template[:0]
			c.skipMask = 0
			for hi := range c.hints {
				c.hints[hi] = c.hints[hi][:0]
			}
		}
	}
}

func fsstSerializedHeader(data []byte) ([]byte, bool) {
	if len(data) < structuralHdrLen+1 ||
		data[0] != structuralMagic0 ||
		data[1] != structuralMagic1 ||
		data[2] != structuralVersion ||
		StructuralKind(data[3]) != StructuralFSST {
		return nil, false
	}
	symCnt := int(data[structuralHdrLen])
	if symCnt == 0 || symCnt > fsstMaxSymbols || len(data) < structuralHdrLen+1+symCnt {
		return nil, false
	}
	total := 0
	for _, l := range data[structuralHdrLen+1 : structuralHdrLen+1+symCnt] {
		if l == 0 || l > fsstMaxSymLen {
			return nil, false
		}
		total += int(l)
	}
	end := structuralHdrLen + 1 + symCnt + total
	if len(data) < end {
		return nil, false
	}
	return data[:end], true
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
	if builder == nil || builder.graphRecords != nil ||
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
	if builder == nil || builder.graphRecords == nil ||
		len(records) > len(builder.graphRecords) ||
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

func buildPreparedCompactPrimaryStripePayloadRowsWithDict(
	rowCount int,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, error) {
	shapeCount := 0
	for row := range rowCount {
		shape := int(builder.rows[row].shape)
		if shape >= 0 {
			shapeCount = max(shapeCount, shape+1)
		}
	}
	if shapeCount > rowCount ||
		shapeCount > len(builder.shapes) || shapeCount > int(^uint16(0)) {
		return nil, fmt.Errorf("%w: compact stripe shapes", ErrInvalidWrite)
	}
	overflowCount := 0
	for row := range rowCount {
		if _, overflow := builder.overflowAt(row); overflow {
			overflowCount++
		}
	}
	hasOverflow := overflowCount != 0
	scratch := &builder.compact
	scratch.counts = slices.Grow(scratch.counts[:0], shapeCount)[:shapeCount]
	clear(scratch.counts)
	counts := scratch.counts
	for row := range rowCount {
		shape := int(builder.rows[row].shape)
		if shape < 0 {
			if _, overflow := builder.overflowAt(row); !overflow {
				return nil, fmt.Errorf("%w: compact stripe row shape", ErrInvalidWrite)
			}
			continue
		}
		if shape >= shapeCount {
			return nil, fmt.Errorf("%w: compact stripe row shape", ErrInvalidWrite)
		}
		counts[shape]++
	}
	restarts := (rowCount + compactStreamRestart - 1) / compactStreamRestart
	// Collapse singleton JSON shapes into one shared empty-template 1-hole
	// shape when doing so saves bytes over per-shape headers, templates, rank
	// entries, and stream headers.
	outShapeCount := shapeCount
	sharedRawOut := -1
	remapped := false
	scratch.shapeRemap = scratch.shapeRemap[:0]
	scratch.shapeRaw = scratch.shapeRaw[:0]
	if !builder.opaqueValues && builder.vrt1Shape == 0 && shapeCount > 1 {
		existingRaw := -1
		eligible := 0
		saved := 0
		for shape := range shapeCount {
			if counts[shape] == 0 {
				continue
			}
			plan := &builder.shapes[shape]
			if plan.holes == 1 && plan.staticBytes == 0 {
				existingRaw = shape
				continue
			}
			if counts[shape] != 1 {
				continue
			}
			dedicated := 4 + compactPrimaryShapeHeader + (8 + (plan.holes+1)*4) +
				2*restarts + compactStreamHeader*plan.holes
			if dedicated > 2 {
				eligible++
				saved += dedicated - 2
			}
		}
		sharedFixed := 4 + compactPrimaryShapeHeader + 16 + 2*restarts + compactStreamHeader
		if existingRaw >= 0 {
			sharedFixed = 0
		}
		if (eligible >= 2 || existingRaw >= 0 && eligible > 0) && saved > sharedFixed {
			remapped = true
			scratch.shapeRemap = slices.Grow(scratch.shapeRemap[:0], shapeCount)[:shapeCount]
			scratch.shapeRaw = slices.Grow(scratch.shapeRaw[:0], shapeCount)[:shapeCount]
			clear(scratch.shapeRaw)
			out := 0
			for shape := range shapeCount {
				if counts[shape] == 0 {
					scratch.shapeRemap[shape] = -1
					continue
				}
				plan := &builder.shapes[shape]
				isRaw := plan.holes == 1 && plan.staticBytes == 0
				if !isRaw && counts[shape] == 1 {
					dedicated := 4 + compactPrimaryShapeHeader + (8 + (plan.holes+1)*4) +
						2*restarts + compactStreamHeader*plan.holes
					if dedicated > 2 {
						isRaw = true
					}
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
			outShapeCount = out
			if existingRaw < 0 && sharedRawOut >= 0 && sharedRawOut >= len(scratch.shapeRaw) {
				scratch.shapeRaw = append(scratch.shapeRaw, true)
			}
		}
	}
	shapeWidth := 0
	if hasOverflow {
		shapeWidth = bits.Len(uint(outShapeCount))
	} else if outShapeCount != 0 {
		shapeWidth = bits.Len(uint(outShapeCount - 1))
	}
	shapeCodeBytes := (rowCount*shapeWidth + 7) / 8
	rankBytes64 := uint64(restarts) * uint64(outShapeCount) * 2
	if rankBytes64 > uint64(^uint32(0)) {
		return nil, fmt.Errorf("%w: compact stripe rank checkpoints", ErrInvalidWrite)
	}
	rankBytes := int(rankBytes64)

	rowOutShape := func(row int) int {
		shape := int(builder.rows[row].shape)
		if shape < 0 || !remapped {
			return shape
		}
		return int(scratch.shapeRemap[shape])
	}
	scratch.counts = slices.Grow(scratch.counts[:0], outShapeCount)[:outShapeCount]
	clear(scratch.counts)
	counts = scratch.counts
	scratch.shapeCodes = slices.Grow(scratch.shapeCodes[:0], shapeCodeBytes)[:shapeCodeBytes]
	clear(scratch.shapeCodes)
	shapeCodes := scratch.shapeCodes
	for row := range rowCount {
		shape := rowOutShape(row)
		if shape < 0 {
			compactPutBits(shapeCodes, row*shapeWidth, shapeWidth, uint64(outShapeCount))
			continue
		}
		compactPutBits(shapeCodes, row*shapeWidth, shapeWidth, uint64(shape))
		counts[shape]++
	}
	scratch.shapeEnds = slices.Grow(scratch.shapeEnds[:0], outShapeCount)[:outShapeCount]
	shapeEnds := scratch.shapeEnds
	rowsWithShape := uint16(0)
	for shape := range outShapeCount {
		rowsWithShape += counts[shape]
		shapeEnds[shape] = rowsWithShape
	}
	scratch.shapeOrder = slices.Grow(
		scratch.shapeOrder[:0], int(rowsWithShape),
	)[:rowsWithShape]
	shapeOrder := scratch.shapeOrder
	for shape := range outShapeCount {
		if shape == 0 {
			counts[shape] = 0
		} else {
			counts[shape] = shapeEnds[shape-1]
		}
	}
	for row := range rowCount {
		shape := rowOutShape(row)
		if shape >= 0 {
			shapeOrder[counts[shape]] = uint16(row)
			counts[shape]++
		}
	}

	scratch.streamValues = slices.Grow(
		scratch.streamValues[:0], rowCount,
	)[:rowCount]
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
	payload, err = keyEncoding.appendBinary(payload)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[12:], uint32(len(payload)-keyStart))

	slotStart := len(payload)
	if rowCount <= CommonPrimaryLeafWideSlots {
		anyNonZero := false
		for row := range rowCount {
			anyNonZero = anyNonZero || builder.slotAt(row) != 0
		}
		writeSlots := false
		if anyNonZero {
			for row := range rowCount {
				if builder.slotAt(row) != uint8(row) {
					writeSlots = true
					break
				}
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

	clear(scratch.counts)
	for block := 0; block < restarts; block++ {
		for shape := range outShapeCount {
			var encoded [2]byte
			binary.LittleEndian.PutUint16(encoded[:], counts[shape])
			payload = append(payload, encoded[:]...)
		}
		first := block * compactStreamRestart
		last := min(first+compactStreamRestart, rowCount)
		for row := first; row < last; row++ {
			shape := int(compactReadBits(shapeCodes, row*shapeWidth, shapeWidth))
			if shape < outShapeCount {
				counts[shape]++
			}
		}
	}

	shapeDataStart := len(payload)
	hasStructural := false
	hasTableDict := false
	hasVCC1 := false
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
				row := &builder.rows[rowIndex]
				origPlan := &builder.shapes[row.shape]
				if origPlan.template != nil {
					scratch.rawDocs = appendCanonicalFromTemplate(
						scratch.rawDocs, origPlan.template, builder.heap, builder.spans[row.spanStart:row.spanEnd],
					)
				} else if origPlan.holes == 1 && origPlan.staticBytes == 0 {
					span := builder.spans[row.spanStart]
					canonical := builder.canonicalOf(rowIndex)
					scratch.rawDocs = append(scratch.rawDocs, canonical[span.Start:span.End]...)
				} else {
					scratch.rawDocs = append(scratch.rawDocs, builder.canonicalOf(rowIndex)...)
				}
				scratch.rawEnds = append(scratch.rawEnds, uint32(len(scratch.rawDocs)))
			}
			scratch.streamValues = slices.Grow(
				scratch.streamValues[:0], len(shapeRows),
			)[:len(shapeRows)]
			values := scratch.streamValues
			prev := uint32(0)
			for ordinal, end := range scratch.rawEnds {
				values[ordinal] = scratch.rawDocs[prev:end]
				prev = end
			}
			stream := scratch.stream.encodeShape(values, shapeRows, rowCount)
			hasStructural = hasStructural || stream.kind == compactStreamStructural
			hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
			payload, err = stream.appendBinary(payload)
			if err != nil {
				return nil, err
			}
			binary.LittleEndian.PutUint32(
				payload[entryStart+12:], uint32(len(payload)-streamsStart),
			)
			binary.LittleEndian.PutUint32(
				payload[compactPrimaryHeaderBytes+outShape*4:], uint32(len(payload)-shapeDataStart),
			)
			continue
		}
		origShape := outShape
		if remapped {
			origShape = int(builder.rows[shapeRows[0]].shape)
		}
		plan := &builder.shapes[origShape]
		binary.LittleEndian.PutUint32(payload[entryStart:], uint32(len(shapeRows)))
		binary.LittleEndian.PutUint16(payload[entryStart+4:], uint16(plan.holes))

		templateStart := len(payload)
		payload = appendCompactPrimaryTemplate(payload, builder, plan)
		templateBytes := len(payload) - templateStart
		if templateBytes != plan.entryBytes {
			return nil, fmt.Errorf("%w: compact stripe template drift", ErrInvalidWrite)
		}
		if dict != nil {
			if tplID, ok := dict.LookupTemplate(payload[templateStart:]); ok {
				payload = payload[:templateStart]
				payload[entryStart+6] = compactShapeDictTpl
				payload = binary.LittleEndian.AppendUint16(payload, tplID)
				templateBytes = 2
				hasTableDict = true
			}
		}
		binary.LittleEndian.PutUint32(payload[entryStart+8:], uint32(templateBytes))

		streamsStart := len(payload)
		for _, encodedRow := range shapeRows {
			rowIndex := int(encodedRow)
			row := &builder.rows[rowIndex]
			if int(row.spanEnd-row.spanStart) != plan.holes {
				return nil, fmt.Errorf("%w: compact stripe hole count", ErrInvalidWrite)
			}
		}
		scratch.streamValues = slices.Grow(
			scratch.streamValues[:0], len(shapeRows),
		)[:len(shapeRows)]
		scratch.vcc.reset()
		var hintStreamRaw []byte
		hintActive := false
		hintRows := 0
		if hv := scratch.stream.fsstHintView; hv != nil && payload[entryStart+6] == 0 {
			templateRaw := payload[templateStart:streamsStart]
			if he, ok := hv.shapeEntry(outShape); ok && he.template.holes == plan.holes &&
				bytes.Equal(he.template.raw, templateRaw) {
				hintStreamRaw = he.streamRaw
				hintRows = he.rows
				hintActive = true
			} else {
				for hi := range hv.shapeCount {
					if hi == outShape {
						continue
					}
					if he, ok := hv.shapeEntry(hi); ok && he.template.holes == plan.holes &&
						bytes.Equal(he.template.raw, templateRaw) {
						hintStreamRaw = he.streamRaw
						hintRows = he.rows
						hintActive = true
						break
					}
				}
			}
		}
		var bulkSlot *bulkShapeFSSTCache
		if scratch.bulkFSSTEnabled && !hintActive && payload[entryStart+6] == 0 {
			templateRaw := payload[templateStart:streamsStart]
			for si := range scratch.bulkShapeHints {
				c := &scratch.bulkShapeHints[si]
				if len(c.template) == 0 {
					c.template = append(c.template[:0], templateRaw...)
					c.skipMask = 0
					for hi := range c.hints {
						c.hints[hi] = c.hints[hi][:0]
					}
					bulkSlot = c
					break
				}
				if bytes.Equal(c.template, templateRaw) {
					bulkSlot = c
					break
				}
			}
		}
		for hole := range plan.holes {
			scratch.stream.fsstHintBody = nil
			scratch.stream.skipFSST = false
			if builder.merge.from != nil {
				stream, err := builder.mergeColumn(hole, shapeRows)
				if err != nil {
					return nil, err
				}
				hasStructural = hasStructural || stream.kind == compactStreamStructural
				hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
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
			} else if bulkSlot != nil && hole < 64 {
				if hole < len(bulkSlot.hints) && len(bulkSlot.hints[hole]) > 0 {
					scratch.stream.fsstHintBody = bulkSlot.hints[hole]
				} else if bulkSlot.skipMask&(uint64(1)<<uint(hole)) != 0 {
					scratch.stream.skipFSST = true
				}
			} else if scratch.bulkFSSTEnabled && outShape == 0 && hole < len(scratch.bulkFSSTHints) && len(scratch.bulkFSSTHints[hole]) > 0 {
				scratch.stream.fsstHintBody = scratch.bulkFSSTHints[hole]
			}
			values := scratch.streamValues
			for ordinal, encodedRow := range shapeRows {
				rowIndex := int(encodedRow)
				row := &builder.rows[rowIndex]
				span := builder.spans[int(row.spanStart)+hole]
				canonical := builder.canonicalOf(rowIndex)
				values[ordinal] = canonical[span.Start:span.End]
			}
			stream := scratch.stream.encodeShape(values, shapeRows, rowCount)
			scratch.stream.fsstHintBody = nil
			scratch.stream.skipFSST = false
			if bulkSlot != nil && hole < 64 {
				if stream.kind == compactStreamStructural && len(stream.data) >= structuralHdrLen && StructuralKind(stream.data[3]) == StructuralFSST {
					if hdr, ok := fsstSerializedHeader(stream.data); ok {
						for len(bulkSlot.hints) <= hole {
							bulkSlot.hints = append(bulkSlot.hints, nil)
						}
						if !bytes.Equal(bulkSlot.hints[hole], hdr) {
							bulkSlot.hints[hole] = append(bulkSlot.hints[hole][:0], hdr...)
						}
						bulkSlot.skipMask &^= uint64(1) << uint(hole)
					}
				} else if stream.kind != compactStreamStructural && len(shapeRows) >= 32 {
					bulkSlot.skipMask |= uint64(1) << uint(hole)
				}
			} else if scratch.bulkFSSTEnabled && outShape == 0 && hole < 64 && stream.kind == compactStreamStructural {
				if hdr, ok := fsstSerializedHeader(stream.data); ok {
					for len(scratch.bulkFSSTHints) <= hole {
						scratch.bulkFSSTHints = append(scratch.bulkFSSTHints, nil)
					}
					if !bytes.Equal(scratch.bulkFSSTHints[hole], hdr) {
						scratch.bulkFSSTHints[hole] = append(scratch.bulkFSSTHints[hole][:0], hdr...)
					}
				}
			}
			if len(shapeRows) >= vccMinShapeRows {
				if vccStream, used := scratch.vcc.maybeEncodeShapeVCC1(hole, stream); used {
					stream = vccStream
					hasVCC1 = true
				}
			}
			hasStructural = hasStructural || stream.kind == compactStreamStructural
			hasTableDict = hasTableDict || stream.kind == compactStreamDictFSST
			payload, err = stream.appendBinary(payload)
			if err != nil {
				return nil, err
			}
		}
		binary.LittleEndian.PutUint32(
			payload[entryStart+12:], uint32(len(payload)-streamsStart),
		)
		binary.LittleEndian.PutUint32(
			payload[compactPrimaryHeaderBytes+outShape*4:], uint32(len(payload)-shapeDataStart),
		)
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
	if !builder.opaqueValues && builder.vrt1Shape == 0 && shapeCount > 1 && !hasVCC1 {
		if unionPayload, used, uErr := tryBuildUnionStripePayload(rowCount, shapeCount, outShapeCount, hasOverflow, builder, payload, dict); uErr != nil {
			return nil, uErr
		} else if used {
			return unionPayload, nil
		}
	}
	return payload, nil
}

func appendZeroBytes(dst []byte, n int) []byte {
	start := len(dst)
	dst = slices.Grow(dst, n)[:start+n]
	clear(dst[start:])
	return dst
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
	if shape.template != nil {
		return append(dst, shape.template...)
	}
	start := len(dst)
	hdrLen := 8 + (shape.holes+1)*4
	dst = slices.Grow(dst, hdrLen)[:start+hdrLen]
	clear(dst[start : start+hdrLen])
	binary.LittleEndian.PutUint16(dst[start:], uint16(shape.holes))
	binary.LittleEndian.PutUint32(dst[start+4:], uint32(shape.staticBytes))
	row := shape.firstRow
	canonical := builder.canonicalOf(row)
	spans := builder.spans[builder.rows[row].spanStart:builder.rows[row].spanEnd]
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
	if need <= 4<<10 {
		return 4 << 10
	}
	if need <= 8<<10 {
		return 8 << 10
	}
	if need <= 12<<10 {
		return 12 << 10
	}
	if need <= 16<<10 {
		return 16 << 10
	}
	if need <= 24<<10 {
		return 24 << 10
	}
	if need <= 32<<10 {
		return 32 << 10
	}
	if need <= 48<<10 {
		return 48 << 10
	}
	if need <= CommonPrimaryLeafMaxExtentBytes {
		return CommonPrimaryLeafMaxExtentBytes
	}
	return (need + int(physicalPageQuantum) - 1) &^ (int(physicalPageQuantum) - 1)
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
