package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"slices"
	"unsafe"
)

const (
	CompactPrimaryStripeMaxRows = 4 << 10
	compactPrimaryHeaderBytes   = 40
	compactPrimaryShapeHeader   = 16
	compactPrimaryMagic         = "VCS1"
	compactPrimaryHasOverflow   = 1 << 0
	compactPrimaryHasStamps     = 1 << 1
	compactPrimaryHasStructural = 1 << 3
	compactPrimaryHasTableDict  = 1 << 4
	compactPrimaryHasVCC1       = 1 << 5
	compactShapeDictTpl         = 2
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
				payload = append(payload, make([]byte, PageRefSize)...)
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
		payload = append(payload, make([]byte, compactPrimaryShapeHeader)...)
		if remapped && scratch.shapeRaw[outShape] {
			binary.LittleEndian.PutUint32(payload[entryStart:], uint32(len(shapeRows)))
			binary.LittleEndian.PutUint16(payload[entryStart+4:], 1)
			templateStart := len(payload)
			payload = append(payload, make([]byte, 8+2*4)...)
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

// PatchStableCanonicalReplacementScalarPatch consumes the scalar spans already
// produced by concurrent canonical admission and certifies an exact compact
// row or one int/bool/null hole change against this immutable stripe. scratch
// is caller-owned decode storage and is returned so a bounded context retains
// any capacity it learned. The certificate deliberately excludes inserts,
// overflow rows, shape changes, and multi-hole changes; those keep using the
// complete compact planner.
func (v *CompactPrimaryStripeView) PatchStableCanonicalReplacementScalarPatch(
	key []byte,
	slot uint8,
	canonical CanonicalSpanIndex,
	scratch []byte,
) (
	patch CommonPrimaryUnifiedScalarPatch,
	out []byte,
	resolved bool,
	err error,
) {
	out = scratch[:0]
	// The certificate covers only the value. A stamped stripe's new stamp
	// travels in the replacement and is patched with the stamp section.
	if v == nil || v.hasUnion || len(key) == 0 || !canonical.valid ||
		len(canonical.canonical) == 0 {
		return CommonPrimaryUnifiedScalarPatch{}, out, false, nil
	}
	rank, found := v.FindKey(key)
	if !found {
		return CommonPrimaryUnifiedScalarPatch{}, out, false, nil
	}
	return v.PatchStableCanonicalReplacementScalarPatchAtRank(rank, slot, canonical, out)
}

// PatchStableCanonicalReplacementScalarPatchAtRank is the pre-routed sibling of
// PatchStableCanonicalReplacementScalarPatch for callers that already resolved
// rank with FindKey on this exact immutable stripe view.
func (v *CompactPrimaryStripeView) PatchStableCanonicalReplacementScalarPatchAtRank(
	rank int,
	slot uint8,
	canonical CanonicalSpanIndex,
	scratch []byte,
) (
	patch CommonPrimaryUnifiedScalarPatch,
	out []byte,
	resolved bool,
	err error,
) {
	out = scratch[:0]
	if v == nil || v.hasUnion || rank < 0 || rank >= v.rows || !canonical.valid ||
		len(canonical.canonical) == 0 || v.IsOverflow(rank) {
		return CommonPrimaryUnifiedScalarPatch{}, out, false, nil
	}
	if v.rows <= CommonPrimaryLeafWideSlots {
		admittedSlot, slotOK := v.PostingSlot(rank)
		if !slotOK {
			return CommonPrimaryUnifiedScalarPatch{}, out, false,
				fmt.Errorf("%w: compact patch posting slot", ErrCommonPrimaryLeafCorrupt)
		}
		if admittedSlot != slot {
			return CommonPrimaryUnifiedScalarPatch{}, out, false, nil
		}
	}
	var shape, ordinal int
	if v.shapeCount == 1 && len(v.overflow) == 0 {
		shape = 0
		ordinal = rank
	} else {
		shape = v.rowShape(rank)
		ordinal = v.shapeOrdinal(rank, shape)
	}
	entry, entryOK := v.shapeEntry(shape)
	if !entryOK {
		return CommonPrimaryUnifiedScalarPatch{}, out, false,
			fmt.Errorf("%w: compact patch shape entry", ErrCommonPrimaryLeafCorrupt)
	}
	spans := canonical.spans
	if len(spans) != entry.template.holes {
		return CommonPrimaryUnifiedScalarPatch{}, out, true, nil
	}
	if ordinal < 0 || ordinal >= entry.rows {
		return CommonPrimaryUnifiedScalarPatch{}, out, false,
			fmt.Errorf("%w: compact patch shape ordinal", ErrCommonPrimaryLeafCorrupt)
	}

	previousCanonical, previousStatic := uint32(0), uint32(0)
	streamRaw := entry.streamRaw
	changedHole := -1
	hasVCC1Flag := v.payload[11]&compactPrimaryHasVCC1 != 0
	var refInt [vccMaxRefHoles]int64
	var refDict [vccMaxRefHoles]uint32
	var refIntMask, refDictMask uint16
	for hole := 0; hole < entry.template.holes; hole++ {
		staticEnd := binary.LittleEndian.Uint32(entry.template.ends[hole*4:])
		span := spans[hole]
		if staticEnd < previousStatic || span.Start < previousCanonical ||
			span.End < span.Start || int(staticEnd) > len(entry.template.static) ||
			int(span.End) > len(canonical.canonical) ||
			!bytes.Equal(
				entry.template.static[previousStatic:staticEnd],
				canonical.canonical[previousCanonical:span.Start],
			) {
			return CommonPrimaryUnifiedScalarPatch{}, out, true, nil
		}
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return CommonPrimaryUnifiedScalarPatch{}, out, false,
				fmt.Errorf("%w: compact patch source stream", ErrCommonPrimaryLeafCorrupt)
		}
		coord := ordinal
		if v.shapeCount != 1 || len(v.overflow) != 0 {
			coord = stream.shapeCoordinate(rank, ordinal)
		}
		if hasVCC1Flag {
			out, admitted = appendStreamHoleVCC1(
				out[:0], stream, hole, coord, true, &refInt, &refDict, &refIntMask, &refDictMask,
			)
		} else if stream.kind == compactStreamDictionary && stream.dictCount == 1 && stream.width == 0 {
			out = append(out[:0], stream.dictData...)
		} else {
			out, admitted = stream.appendValue(out[:0], coord)
		}
		if !admitted {
			return CommonPrimaryUnifiedScalarPatch{}, out, false,
				fmt.Errorf("%w: compact patch source value", ErrCommonPrimaryLeafCorrupt)
		}
		newValue := canonical.canonical[span.Start:span.End]
		if !bytes.Equal(out, newValue) {
			if changedHole >= 0 {
				return CommonPrimaryUnifiedScalarPatch{}, out, true, nil
			}
			_, oldScalar := unifiedScalarPatchValueClass(out)
			_, newScalar := unifiedScalarPatchValueClass(newValue)
			if !oldScalar || !newScalar || hole > int(^uint16(0)) ||
				int(span.Start) > int(^uint16(0)) || len(out) == 0 ||
				len(out) >= int(commonPrimaryUnifiedScalarPatchValid) ||
				len(newValue) == 0 || len(newValue) > int(^uint8(0)) {
				return CommonPrimaryUnifiedScalarPatch{}, out, true, nil
			}
			patch = CommonPrimaryUnifiedScalarPatch{
				bodyOffset:      uint16(hole),
				canonicalOffset: uint16(span.Start),
				bodyLength: commonPrimaryUnifiedScalarPatchValid |
					uint8(len(out)),
				canonicalLength: uint8(len(newValue)),
			}
			changedHole = hole
		}
		streamRaw = streamRaw[stream.encoded:]
		previousCanonical = span.End
		previousStatic = staticEnd
	}
	lastStatic := binary.LittleEndian.Uint32(
		entry.template.ends[entry.template.holes*4:],
	)
	if lastStatic < previousStatic || int(lastStatic) != len(entry.template.static) ||
		int(previousCanonical) > len(canonical.canonical) ||
		!bytes.Equal(
			entry.template.static[previousStatic:lastStatic],
			canonical.canonical[previousCanonical:],
		) {
		return CommonPrimaryUnifiedScalarPatch{}, out, true, nil
	}
	if changedHole < 0 {
		patch.bodyLength = commonPrimaryUnifiedScalarPatchValid
	}
	return patch, out, true, nil
}

// PatchCompactPrimaryStripeReplacements is the exact existing-row COW fast
// path for compact stripes. Every replacement must retain its admitted JSON
// shape and change at most one scalar hole. Each affected shape/hole column is
// decoded once and run through the complete compact-stream planner; the page
// is then assembled from the unchanged source ranges and the replanned
// streams. Those certificates make the result identical to a complete compact
// rebuild except for the requested generation. Any shape, slot, overflow, or
// maximum-extent violation declines to the ordinary full planner.
func (v *CompactPrimaryStripeView) PatchCompactPrimaryStripeReplacements(
	dst []byte,
	generation uint64,
	replacements []CommonPrimaryUnifiedReplacement,
	builder *UnifiedPrimaryLeafBuilder,
) (page []byte, ok bool, err error) {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: compact patch %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	// A stamped stripe re-encodes only its trailing stamp section from the
	// replacements' stamps; every other section is patched as for an
	// unstamped stripe.
	if v == nil || builder == nil || v.hasUnion || len(v.page) == 0 ||
		len(dst) < len(v.page) || len(replacements) == 0 ||
		generation <= v.header.Generation || generation >= uint64(1)<<48 ||
		commonPrimaryLeafOverlaps(dst[:len(v.page)], v.page) {
		return nil, false, nil
	}
	patch := &builder.compact
	patch.patchHeap = patch.patchHeap[:0]
	patch.patchMods = patch.patchMods[:0]
	stampChanged := false
	patch.stamp.ranks = patch.stamp.ranks[:0]
	for replacementIndex := range replacements {
		replacement := &replacements[replacementIndex]
		if len(replacement.Key) == 0 || len(replacement.Value) == 0 {
			return nil, false, nil
		}
		for previous := 0; previous < replacementIndex; previous++ {
			if bytes.Equal(replacements[previous].Key, replacement.Key) {
				return nil, false, nil
			}
		}
		rank, found := v.FindKey(replacement.Key)
		if !found || v.IsOverflow(rank) {
			return nil, false, nil
		}
		if v.rows <= CommonPrimaryLeafWideSlots {
			admittedSlot, slotOK := v.PostingSlot(rank)
			if !slotOK {
				return nil, false, corrupt("posting slot")
			}
			if admittedSlot != replacement.Slot {
				return nil, false, nil
			}
		}
		// A stripe is stamped as a whole. An unstamped replacement on a
		// stamped stripe, or the reverse, declines to the complete planner,
		// which refuses the mix; it never keeps the old stamp.
		if replacement.Stamp.IsZero() == v.stamped || !replacement.Stamp.valid() {
			return nil, false, nil
		}
		if v.stamped {
			patch.stamp.ranks = append(patch.stamp.ranks, int32(rank))
			if v.stamps.at(rank) != replacement.Stamp {
				stampChanged = true
			}
		}
		if replacement.ScalarPatch.valid() {
			patch.patchHeap = patch.patchHeap[:0]
			var decoded bool
			patch.patchHeap, decoded = v.AppendValue(patch.patchHeap, rank)
			if !decoded {
				return nil, false, corrupt("certified base value")
			}
			if replacement.ScalarPatch.exact() {
				if !bytes.Equal(patch.patchHeap, replacement.Value) {
					return nil, false, nil
				}
				continue
			}
			shape := v.rowShape(rank)
			candidate, entryOK := v.shapeEntry(shape)
			hole := int(replacement.ScalarPatch.bodyOffset)
			start := int(replacement.ScalarPatch.canonicalOffset)
			end := start + int(replacement.ScalarPatch.canonicalLength)
			ordinal := v.shapeOrdinal(rank, shape)
			if !entryOK || hole < 0 || hole >= candidate.template.holes ||
				ordinal < 0 || ordinal > int(^uint16(0)) ||
				shape < 0 || shape > int(^uint16(0)) || start < 0 ||
				end <= start || end > len(replacement.Value) {
				return nil, false, nil
			}
			streamRaw := candidate.streamRaw
			var oldStream compactStreamView
			var oldRefs [vccMaxRefHoles]compactStreamView
			hasVCC1Flag := v.payload[11]&compactPrimaryHasVCC1 != 0
			for at := 0; at <= hole; at++ {
				stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
				if !admitted {
					return nil, false, corrupt("certified source stream")
				}
				if hasVCC1Flag && at < vccMaxRefHoles {
					oldRefs[at] = stream
				}
				if at == hole {
					oldStream = stream
					break
				}
				streamRaw = streamRaw[stream.encoded:]
			}
			baseBytes := len(patch.patchHeap)
			oldLength := replacement.ScalarPatch.oldBodyLength()
			if oldLength <= 0 || start > baseBytes ||
				oldLength > baseBytes-start || len(replacement.Value) !=
				baseBytes-oldLength+int(replacement.ScalarPatch.canonicalLength) ||
				!bytes.Equal(patch.patchHeap[:start], replacement.Value[:start]) ||
				!bytes.Equal(
					patch.patchHeap[start+oldLength:], replacement.Value[end:],
				) {
				return nil, false, nil
			}
			if hasVCC1Flag {
				patch.patchHeap, decoded = appendStreamHoleWithOldRefs(
					patch.patchHeap, oldStream, hole, oldStream.shapeCoordinate(rank, ordinal), &oldRefs,
				)
			} else {
				patch.patchHeap, decoded = oldStream.appendValue(
					patch.patchHeap, oldStream.shapeCoordinate(rank, ordinal),
				)
			}
			oldValue := patch.patchHeap[baseBytes:]
			newValue := replacement.Value[start:end:end]
			_, oldScalar := unifiedScalarPatchValueClass(oldValue)
			_, newScalar := unifiedScalarPatchValueClass(newValue)
			if !decoded || !oldScalar || !newScalar ||
				len(oldValue) != oldLength ||
				!bytes.Equal(oldValue, patch.patchHeap[start:start+oldLength]) ||
				bytes.Equal(oldValue, newValue) {
				return nil, false, nil
			}
			patch.patchMods = append(
				patch.patchMods,
				compactPrimaryReplacementPatch{
					shape: uint16(shape), hole: uint16(hole),
					ordinal: uint16(ordinal), value: newValue,
				},
			)
			continue
		}
		canonical, canonicalOK, canonicalErr :=
			builder.canonicalSpanIndex(replacement.Value)
		if canonicalErr != nil {
			return nil, false, canonicalErr
		}
		if !canonicalOK {
			return nil, false, nil
		}
		shape := v.rowShape(rank)
		candidate, entryOK := v.shapeEntry(shape)
		if !entryOK {
			return nil, false, corrupt("shape entry")
		}
		spans := canonical.spans
		if len(spans) != candidate.template.holes {
			return nil, false, nil
		}
		ordinal := v.shapeOrdinal(rank, shape)
		previousCanonical, previousStatic := uint32(0), uint32(0)
		streamRaw := candidate.streamRaw
		changedHole := -1
		var changedValue []byte
		hasVCC1Flag := v.payload[11]&compactPrimaryHasVCC1 != 0
		var refInt [vccMaxRefHoles]int64
		var refDict [vccMaxRefHoles]uint32
		var refIntMask, refDictMask uint16
		for hole := 0; hole < candidate.template.holes; hole++ {
			staticEnd := binary.LittleEndian.Uint32(candidate.template.ends[hole*4:])
			span := spans[hole]
			if staticEnd < previousStatic || span.Start < previousCanonical ||
				int(staticEnd) > len(candidate.template.static) ||
				int(span.End) > len(canonical.canonical) ||
				!bytes.Equal(
					candidate.template.static[previousStatic:staticEnd],
					canonical.canonical[previousCanonical:span.Start],
				) {
				return nil, false, nil
			}
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return nil, false, corrupt("source stream")
			}
			start := len(patch.patchHeap)
			if hasVCC1Flag {
				patch.patchHeap, admitted = appendStreamHoleVCC1(
					patch.patchHeap, stream, hole, stream.shapeCoordinate(rank, ordinal),
					true, &refInt, &refDict, &refIntMask, &refDictMask,
				)
			} else {
				patch.patchHeap, admitted = stream.appendValue(patch.patchHeap, stream.shapeCoordinate(rank, ordinal))
			}
			if !admitted {
				return nil, false, corrupt("source value")
			}
			newValue := canonical.canonical[span.Start:span.End]
			if !bytes.Equal(patch.patchHeap[start:], newValue) {
				if changedHole >= 0 {
					return nil, false, nil
				}
				changedHole = hole
				changedValue = newValue
			}
			patch.patchHeap = patch.patchHeap[:start]
			streamRaw = streamRaw[stream.encoded:]
			previousCanonical = span.End
			previousStatic = staticEnd
		}
		lastStatic := binary.LittleEndian.Uint32(
			candidate.template.ends[candidate.template.holes*4:],
		)
		if lastStatic < previousStatic ||
			int(lastStatic) != len(candidate.template.static) ||
			int(previousCanonical) > len(canonical.canonical) ||
			!bytes.Equal(
				candidate.template.static[previousStatic:lastStatic],
				canonical.canonical[previousCanonical:],
			) {
			return nil, false, nil
		}
		if changedHole < 0 {
			continue
		}
		if shape < 0 || shape > int(^uint16(0)) ||
			changedHole > int(^uint16(0)) ||
			ordinal < 0 || ordinal > int(^uint16(0)) {
			return nil, false, corrupt("replacement coordinates")
		}
		patch.patchMods = append(
			patch.patchMods,
			compactPrimaryReplacementPatch{
				shape: uint16(shape), hole: uint16(changedHole),
				ordinal: uint16(ordinal), value: changedValue,
			},
		)
	}
	valuesChanged := len(patch.patchMods) != 0
	if !valuesChanged && !stampChanged {
		// Same values and stamps (a replayed write): only the generation moves.
		page, err := CloneCompactPrimaryStripeGeneration(dst, v.page, generation)
		return page, err == nil, err
	}
	if valuesChanged {
		if summariesFit, summaryErr := v.prepareCompactPrimarySummaryWiden(
			builder, replacements,
		); summaryErr != nil || !summariesFit {
			return nil, false, summaryErr
		}
	}
	// The stamp section is the last section. Re-encode it whole from the
	// stripe's stamps with the replacements applied: the new stamp is usually
	// above the leaf's newest, so widths and the mode can change, and the
	// replaced row may have held the only minimum.
	stampSection := patch.stamp.section[:0]
	if stampChanged {
		patch.stamp.stamps = slices.Grow(patch.stamp.stamps[:0], v.rows)[:v.rows]
		for row := range patch.stamp.stamps {
			patch.stamp.stamps[row] = v.stamps.at(row)
		}
		for i, rank := range patch.stamp.ranks {
			patch.stamp.stamps[rank] = replacements[i].Stamp
		}
		var stampErr error
		stampSection, patch.stamp.entries, stampErr = appendCompactPrimaryStampSection(
			stampSection, patch.stamp.stamps, patch.stamp.entries,
		)
		if stampErr != nil {
			return nil, false, stampErr
		}
		patch.stamp.section = stampSection
	} else if v.stamped {
		stampSection = v.payload[len(v.payload)-v.stampBytes:]
	}
	sourceEnd := len(v.payload) - v.stampBytes

	patch.patchGroups = patch.patchGroups[:0]
	for _, modification := range patch.patchMods {
		found := false
		for _, group := range patch.patchGroups {
			if group.shape == modification.shape && group.hole == modification.hole {
				found = true
				break
			}
		}
		if !found {
			patch.patchGroups = append(
				patch.patchGroups,
				compactPrimaryStreamPatch{
					shape: modification.shape, hole: modification.hole,
				},
			)
		}
	}
	hasVCC1Source := v.payload[11]&compactPrimaryHasVCC1 != 0
	var vccExpandedMask uint64
	if hasVCC1Source {
		// Expand a modified shape to all holes 0..holes-1 ONLY when at least
		// one modified hole is CrossDelta/CrossFD or is referenced by one.
		// Independent holes (e.g. score on a leaf with correlated timestamps)
		// replan strictly alone so untouched FSST/dict/prefix columns never
		// re-decode or re-train.
		var checkedShapes uint64
		for _, m := range patch.patchMods {
			s := int(m.shape)
			if s < 64 && checkedShapes&(1<<uint(s)) != 0 {
				continue
			}
			if s < 64 {
				checkedShapes |= 1 << uint(s)
			}
			entry, entryOK := v.shapeEntry(s)
			if !entryOK {
				return nil, false, corrupt("group shape")
			}
			var depOrRefMask uint16
			sr := entry.streamRaw
			for h := range entry.template.holes {
				st, adm := admittedCompactStreamWithDict(sr, v.dict)
				if !adm {
					return nil, false, corrupt("group stream")
				}
				if st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD {
					if h < vccMaxRefHoles {
						depOrRefMask |= 1 << uint(h)
					}
					minHdr := vccCrossDeltaHdrBytes
					if st.kind == compactStreamCrossFD {
						minHdr = vccCrossFDHdrBytes
					}
					if len(st.data) < minHdr {
						return nil, false, corrupt("group vcc1 stream")
					}
					refHole := int(binary.LittleEndian.Uint16(st.data[0:]))
					if refHole < h && refHole < vccMaxRefHoles {
						depOrRefMask |= 1 << uint(refHole)
					}
				}
				sr = sr[st.encoded:]
			}
			needsExpand := false
			for _, mm := range patch.patchMods {
				if int(mm.shape) != s {
					continue
				}
				h := int(mm.hole)
				if h < vccMaxRefHoles && depOrRefMask&(1<<uint(h)) != 0 {
					needsExpand = true
					break
				}
			}
			if !needsExpand {
				continue
			}
			if s < 64 {
				vccExpandedMask |= 1 << uint(s)
			}
			for h := range entry.template.holes {
				seen := false
				for _, g := range patch.patchGroups {
					if g.shape == m.shape && int(g.hole) == h {
						seen = true
						break
					}
				}
				if !seen {
					patch.patchGroups = append(patch.patchGroups, compactPrimaryStreamPatch{
						shape: m.shape, hole: uint16(h),
					})
				}
			}
		}
	}
	slices.SortFunc(patch.patchGroups, func(a, b compactPrimaryStreamPatch) int {
		if a.shape != b.shape {
			return int(a.shape) - int(b.shape)
		}
		return int(a.hole) - int(b.hole)
	})
	patch.patchStreams = patch.patchStreams[:0]
	rankShape := -1
	shapeRanks := patch.shapeOrder[:0]
	patchHasStructural := false
	patchHasVCC1 := false
	vccShapeCur := -1
	var oldShapeRefs [vccMaxRefHoles]compactStreamView
	for groupIndex := range patch.patchGroups {
		group := &patch.patchGroups[groupIndex]
		shape := int(group.shape)
		if hasVCC1Source && shape != vccShapeCur {
			patch.vcc.reset()
			vccShapeCur = shape
		}
		entry, entryOK := v.shapeEntry(shape)
		if !entryOK || int(group.hole) >= entry.template.holes {
			return nil, false, corrupt("group shape")
		}
		shapeOffset := 0
		if shape != 0 {
			shapeOffset = int(binary.LittleEndian.Uint32(v.shapeDir[(shape-1)*4:]))
		}
		templateBytes := 8 + (entry.template.holes+1)*4 + len(entry.template.static)
		streamRaw := entry.streamRaw
		oldStreamOffset := 0
		var oldStream compactStreamView
		for hole := 0; hole <= int(group.hole); hole++ {
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return nil, false, corrupt("group stream")
			}
			if hasVCC1Source && hole < vccMaxRefHoles {
				oldShapeRefs[hole] = stream
			}
			if hole == int(group.hole) {
				oldStream = stream
				break
			}
			oldStreamOffset += stream.encoded
			streamRaw = streamRaw[stream.encoded:]
		}
		group.offset = v.shapeStart + shapeOffset + compactPrimaryShapeHeader +
			templateBytes + oldStreamOffset
		group.oldBytes = oldStream.encoded
		if group.offset < 0 || group.offset+group.oldBytes > len(v.payload) {
			return nil, false, corrupt("group bounds")
		}
		if !oldStream.matchesShapeRows(entry.rows, v.rows) {
			return nil, false, corrupt("group row coordinates")
		}
		// The rank candidate is only possible for a long sparse shape. Keep
		// this context local so ordinary streams never scan the leaf to build a
		// map that their planner cannot use. An existing rank-affine stream
		// resolves immediately because its physical coordinates are required
		// for decoding; a newly planned candidate resolves only after the
		// prefix parser rejects the local ordinal-affine form and its exact
		// witness checks pass.
		var rankContext compactRankContext
		var ranks []uint16
		rankCandidateEligible := entry.rows >= compactStreamRestart && entry.rows < v.rows
		rankContextNeeded := entry.rows < v.rows &&
			(oldStream.kind == compactStreamRankAffine || rankCandidateEligible)
		if rankContextNeeded {
			rankContext = compactRankContext{
				shape: shape, shapeRows: entry.rows, storage: shapeRanks,
			}
			if rankShape == shape {
				rankContext.ranks = shapeRanks
				rankContext.resolved = true
			}
			if oldStream.kind == compactStreamRankAffine && !rankContext.resolved {
				rankContext.resolve(v)
				ranks = rankContext.ranks
				if len(ranks) != entry.rows {
					return nil, false, corrupt("group rank map")
				}
				shapeRanks = ranks
				patch.shapeOrder = shapeRanks
				rankShape = shape
			} else {
				ranks = rankContext.ranks
			}
		}
		patch.patchHeap = patch.patchHeap[:0]
		patch.patchEnds = slices.Grow(
			patch.patchEnds[:0], entry.rows,
		)[:entry.rows]
		if oldStream.kind == compactStreamRankAffine && len(ranks) != 0 {
			for row := 0; row < entry.rows; row++ {
				var decoded bool
				patch.patchHeap, decoded = oldStream.appendValue(
					patch.patchHeap, int(ranks[row]),
				)
				if !decoded || uint64(len(patch.patchHeap)) > uint64(^uint32(0)) {
					return nil, false, corrupt("group value")
				}
				patch.patchEnds[row] = uint32(len(patch.patchHeap))
			}
		} else {
			for row := 0; row < entry.rows; row++ {
				var decoded bool
				if hasVCC1Source {
					patch.patchHeap, decoded = appendStreamHoleWithOldRefs(
						patch.patchHeap, oldStream, int(group.hole), row, &oldShapeRefs,
					)
				} else {
					patch.patchHeap, decoded = oldStream.appendValue(
						patch.patchHeap, row,
					)
				}
				if !decoded || uint64(len(patch.patchHeap)) > uint64(^uint32(0)) {
					return nil, false, corrupt("group value")
				}
				patch.patchEnds[row] = uint32(len(patch.patchHeap))
			}
		}
		patch.patchValues = slices.Grow(
			patch.patchValues[:0], entry.rows,
		)[:entry.rows]
		start := uint32(0)
		for row, end := range patch.patchEnds {
			patch.patchValues[row] = patch.patchHeap[start:end:end]
			start = end
		}
		for _, modification := range patch.patchMods {
			if modification.shape != group.shape || modification.hole != group.hole {
				continue
			}
			if int(modification.ordinal) >= entry.rows {
				return nil, false, corrupt("group ordinal")
			}
			patch.patchValues[modification.ordinal] = modification.value
		}
		var rankContextPtr *compactRankContext
		if rankCandidateEligible {
			rankContextPtr = &rankContext
		}
		encoded := patch.stream.encodeShapeWithRankContext(
			patch.patchValues, ranks, v.rows, rankContextPtr, v,
		)
		if hasVCC1Source && (shape >= 64 || vccExpandedMask&(1<<uint(shape)) != 0) {
			// Re-evaluate VCC1 only when the shape's holes 0..holes-1 were
			// expanded in order so patch.vcc holds every prior reference hole.
			if vccStream, used := patch.vcc.maybeEncodeShapeVCC1(int(group.hole), encoded); used {
				encoded = vccStream
				patchHasVCC1 = true
			}
		}
		patchHasStructural = patchHasStructural || encoded.kind == compactStreamStructural
		if rankCandidateEligible && len(rankContext.ranks) != 0 {
			shapeRanks = rankContext.ranks
			patch.shapeOrder = shapeRanks
			rankShape = shape
		}
		group.newStart = len(patch.patchStreams)
		patch.patchStreams, err = encoded.appendBinary(patch.patchStreams)
		if err != nil {
			return nil, false, err
		}
		group.newEnd = len(patch.patchStreams)
	}
	slices.SortFunc(patch.patchGroups, func(a, b compactPrimaryStreamPatch) int {
		return a.offset - b.offset
	})
	delta := 0
	for _, group := range patch.patchGroups {
		delta += group.newEnd - group.newStart - group.oldBytes
	}
	newPayloadBytes := sourceEnd + delta + len(stampSection)
	need := PageHeaderSize + newPayloadBytes + PageTrailerSize
	extent := compactPrimaryStripeExtentClass(need)
	if newPayloadBytes < compactPrimaryHeaderBytes ||
		extent > CommonPrimaryLeafMaxExtentBytes || extent > len(dst) {
		return nil, false, nil
	}
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(v.header.Bucket)
	if !logicalOK {
		return nil, false, corrupt("logical identity")
	}
	payload, initErr := InitPage(dst[:extent], PageHeader{
		StoreID: v.header.StoreID, Generation: generation,
		LogicalID: logicalID, PageSize: uint32(extent),
		PayloadLength: uint32(newPayloadBytes), Kind: PagePrimaryLeaf,
	})
	if initErr != nil {
		return nil, false, initErr
	}
	cursor, sourceCursor := 0, 0
	for _, group := range patch.patchGroups {
		if group.offset < sourceCursor || group.offset+group.oldBytes > sourceEnd {
			return nil, false, corrupt("assembly bounds")
		}
		cursor += copy(payload[cursor:], v.payload[sourceCursor:group.offset])
		cursor += copy(
			payload[cursor:], patch.patchStreams[group.newStart:group.newEnd],
		)
		sourceCursor = group.offset + group.oldBytes
	}
	cursor += copy(payload[cursor:], v.payload[sourceCursor:sourceEnd])
	cursor += copy(payload[cursor:], stampSection)
	if cursor != newPayloadBytes {
		return nil, false, corrupt("assembly length")
	}
	if len(patch.patchGroups) != 0 {
		if patchHasStructural {
			payload[11] |= compactPrimaryHasStructural
		}
		if hasVCC1Source {
			// Keep compactPrimaryHasVCC1 if any replanned OR untouched shape still
			// contains a CrossDelta/CrossFD stream.
			if !patchHasVCC1 {
				for s := range v.shapeCount {
					se, ok := v.shapeEntry(s)
					if !ok {
						continue
					}
					sr := se.streamRaw
					for h := range se.template.holes {
						st, adm := admittedCompactStreamWithDict(sr, v.dict)
						if !adm {
							break
						}
						sr = sr[st.encoded:]
						replanned := false
						for _, g := range patch.patchGroups {
							if int(g.shape) == s && int(g.hole) == h {
								replanned = true
								break
							}
						}
						if replanned {
							continue
						}
						if st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD {
							patchHasVCC1 = true
							break
						}
					}
					if patchHasVCC1 {
						break
					}
				}
			}
			if patchHasVCC1 {
				payload[11] |= compactPrimaryHasVCC1
			} else {
				payload[11] &^= compactPrimaryHasVCC1
			}
		}
		shapeBytes := int64(binary.LittleEndian.Uint32(payload[24:])) + int64(delta)
		if shapeBytes < 0 || shapeBytes > int64(^uint32(0)) {
			return nil, false, corrupt("shape bytes")
		}
		binary.LittleEndian.PutUint32(payload[24:], uint32(shapeBytes))
		patch.shapeDeltas = slices.Grow(
			patch.shapeDeltas[:0], v.shapeCount,
		)[:v.shapeCount]
		clear(patch.shapeDeltas)
		for _, group := range patch.patchGroups {
			patch.shapeDeltas[group.shape] +=
				group.newEnd - group.newStart - group.oldBytes
		}
		cumulative := 0
		for shape := 0; shape < v.shapeCount; shape++ {
			shapeOffset := 0
			if shape != 0 {
				shapeOffset = int(binary.LittleEndian.Uint32(v.shapeDir[(shape-1)*4:]))
			}
			if patch.shapeDeltas[shape] != 0 {
				streamBytesAt := v.shapeStart + shapeOffset + cumulative + 12
				streamBytes := int64(binary.LittleEndian.Uint32(payload[streamBytesAt:])) +
					int64(patch.shapeDeltas[shape])
				if streamBytes < 0 || streamBytes > int64(^uint32(0)) {
					return nil, false, corrupt("stream bytes")
				}
				binary.LittleEndian.PutUint32(
					payload[streamBytesAt:], uint32(streamBytes),
				)
			}
			cumulative += patch.shapeDeltas[shape]
			at := compactPrimaryHeaderBytes + shape*4
			end := int64(binary.LittleEndian.Uint32(v.shapeDir[shape*4:])) +
				int64(cumulative)
			if end <= 0 || end > int64(^uint32(0)) {
				return nil, false, corrupt("shape directory")
			}
			binary.LittleEndian.PutUint32(payload[at:], uint32(end))
		}
	}
	if valuesChanged && v.summaryCount != 0 {
		summaryStart := len(payload) - len(stampSection) - len(v.summaryRaw)
		if summaryStart < 0 || !v.rewriteCompactPrimarySummaries(
			payload[summaryStart:], builder,
		) {
			return nil, false, corrupt("summary rewrite")
		}
	}
	page = dst[:extent]
	if _, err := sealInitializedPage(page); err != nil {
		return nil, false, err
	}
	return page, true, nil
}

type compactPrimaryTemplateView struct {
	raw    []byte
	holes  int
	ends   []byte
	static []byte
}

type compactPrimaryShapeView struct {
	rows      int
	template  compactPrimaryTemplateView
	streamRaw []byte
	dict      *TableDict
}

type CompactPrimaryStripeView struct {
	header       CommonPrimaryLeafHeader
	page         []byte
	payload      []byte
	rows         int
	shapeCount   int
	shapeWidth   int
	key          compactStreamView
	shapeCodes   []byte
	rankTable    []byte
	shapeDir     []byte
	slots        []byte
	overflow     []byte
	overflowRef  []byte
	shapeData    []byte
	shapeStart   int
	summaryRaw   []byte
	summaryCount int
	stamps       compactPrimaryStampView
	stamped      bool
	hasUnion     bool
	hasTableDict bool
	dict         *TableDict
	stampBytes   int
}

// HasStamps reports whether every row of the stripe carries a stamp.
func (v *CompactPrimaryStripeView) HasStamps() bool { return v != nil && v.stamped }

// StampAt returns the stamp of the row at rank, or false when the stripe is
// unstamped or rank is out of range. It decodes two fixed-width fields.
func (v *CompactPrimaryStripeView) StampAt(rank int) (RowStamp, bool) {
	if v == nil || !v.stamped || rank < 0 || rank >= v.rows {
		return RowStamp{}, false
	}
	return v.stamps.at(rank), true
}

func OpenCompactPrimaryStripe(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) (CompactPrimaryStripeView, error) {
	return OpenCompactPrimaryStripeWithDict(src, storeID, bucket, expected, selectingGeneration, bounds, nil)
}

// OpenCompactPrimaryStripeWithDict opens and validates a compact primary stripe
// page against dict. Fails closed if compactPrimaryHasTableDict is set and
// dict is nil or any referenced template/FSST ID is missing or corrupt.
func OpenCompactPrimaryStripeWithDict(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
	dict *TableDict,
) (CompactPrimaryStripeView, error) {
	corrupt := func(what string) (CompactPrimaryStripeView, error) {
		return CompactPrimaryStripeView{}, fmt.Errorf("%w: compact stripe %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if storeID == ([16]byte{}) ||
		!commonPrimaryLeafValidateExpectedRef(expected, bucket, selectingGeneration, bounds) {
		return corrupt("selector")
	}
	pageHeader, payload, err := OpenPage(src)
	if err != nil {
		return CompactPrimaryStripeView{}, fmt.Errorf("%w: %w", ErrCommonPrimaryLeafCorrupt, err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(bucket)
	if pageHeader.StoreID != storeID || pageHeader.LogicalID != logicalID ||
		pageHeader.Generation != expected.Generation || pageHeader.PageSize != expected.Length ||
		pageHeader.Kind != PagePrimaryLeaf || len(payload) < compactPrimaryHeaderBytes ||
		string(payload[:4]) != compactPrimaryMagic {
		return corrupt("identity or magic")
	}
	view, openErr := openCompactPrimaryStripePayloadWithDict(
		payload, pageHeader, storeID, bucket, bounds, true,
		expected.Offset < bounds.FileEnd, dict,
	)
	view.page = src[:pageHeader.PageSize:pageHeader.PageSize]
	return view, openErr
}

// ValidateCompactPrimaryStripeLoaded validates an already CRC-verified compact
// primary stripe payload during PageCache admission without re-hashing the page.
func ValidateCompactPrimaryStripeLoaded(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
	expected PageRef,
	selectingGeneration uint64,
	bounds CommonPrimaryLeafBounds,
) error {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: compact stripe %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	if storeID == ([16]byte{}) ||
		!commonPrimaryLeafValidateExpectedRef(expected, bucket, selectingGeneration, bounds) {
		return corrupt("selector")
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(bucket)
	if pageHeader.StoreID != storeID || pageHeader.LogicalID != logicalID ||
		pageHeader.Generation != expected.Generation || pageHeader.PageSize != expected.Length ||
		pageHeader.Kind != PagePrimaryLeaf ||
		pageHeader.PayloadLength != uint32(len(payload)) ||
		len(payload) < compactPrimaryHeaderBytes ||
		string(payload[:4]) != compactPrimaryMagic {
		return corrupt("identity or magic")
	}
	_, err := openCompactPrimaryStripePayload(
		payload, pageHeader, storeID, bucket, bounds, true,
		expected.Offset < bounds.FileEnd,
	)
	return err
}

// AdmittedCompactPrimaryStripe opens a page already selected and checksum-
// admitted by the page cache. Selection bounds remain enforced by the cache;
// this function validates the complete compact payload and page identity.
func AdmittedCompactPrimaryStripe(
	src []byte,
	storeID [16]byte,
	bucket BucketID,
) (CompactPrimaryStripeView, bool) {
	pageHeader, payload, err := OpenPage(src)
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(bucket)
	if err != nil || !logicalOK || pageHeader.StoreID != storeID ||
		pageHeader.LogicalID != logicalID || pageHeader.Kind != PagePrimaryLeaf ||
		pageHeader.Generation == 0 || len(payload) < compactPrimaryHeaderBytes ||
		string(payload[:4]) != compactPrimaryMagic {
		return CompactPrimaryStripeView{}, false
	}
	view, err := openCompactPrimaryStripePayload(
		payload, pageHeader, storeID, bucket, CommonPrimaryLeafBounds{}, false, false,
	)
	view.page = src[:pageHeader.PageSize:pageHeader.PageSize]
	return view, err == nil
}

// AdmittedCachedCompactPrimaryStripe opens a payload whose enclosing page was
// already checksum- and identity-validated by PageCache. It repeats the compact
// grammar and logical-identity checks but deliberately does not hash the whole
// page again on every warmed point read.
func AdmittedCachedCompactPrimaryStripe(
	pageHeader PageHeader,
	payload []byte,
	storeID [16]byte,
	bucket BucketID,
) (CompactPrimaryStripeView, bool) {
	return cachedCompactStripe(pageHeader, payload, storeID, bucket, false)
}

// compactStripeHeaderCacheEntry holds pointer-free pre-parsed geometry and key
// stream metadata for one immutable PageCache frame. Every slice returned in
// CompactPrimaryStripeView is re-sliced directly from the caller's live
// l.Payload() so cached entries contain zero heap pointers and never alias a
// recycled page buffer.
type compactStripeHeaderCacheEntry struct {
	epoch        uint64
	storeID      [16]byte
	logicalID    uint64
	generation   uint64
	pageSize     uint32
	payloadLen   uint32
	bucket       BucketID
	rows         uint32
	shapeCount   uint32
	shapeWidth   uint32
	slotOff      uint32
	slotLen      uint32
	overflowOff  uint32
	overflowLen  uint32
	overRefOff   uint32
	overRefLen   uint32
	shapeCodeOff uint32
	shapeCodeLen uint32
	rankOff      uint32
	rankLen      uint32
	shapeStart   uint32
	shapeLen     uint32
	summaryOff   uint32
	summaryLen   uint32
	summaryCount uint32
	stampBytes   uint32
	stamped      bool
	hasUnion     bool
	keyKind      uint8
	keyWidth     uint8
	keyCount     uint32
	keyDictCount uint32
	keyEncoded   uint32
	keyDirOff    uint32
	keyDirLen    uint32
	keyDictOff   uint32
	keyDictLen   uint32
	keyDataOff   uint32
	keyDataLen   uint32
	stampBase    RowStamp
	stampWallW   uint32
	stampLogW    uint32
	stampIdxW    uint32
	stampEntries uint32
	stampWallOff uint32
	stampWallLen uint32
	stampLogOff  uint32
	stampLogLen  uint32
	stampIdxOff  uint32
	stampIdxLen  uint32
}

func compactStripeSliceSpan(payload, sub []byte) (off, ln int, ok bool) {
	if len(sub) == 0 {
		return 0, 0, true
	}
	base := uintptr(unsafe.Pointer(&payload[0]))
	ptr := uintptr(unsafe.Pointer(&sub[0]))
	if ptr < base || ptr-base > uintptr(len(payload)) || len(sub) > len(payload)-int(ptr-base) {
		return 0, 0, false
	}
	return int(ptr - base), len(sub), true
}

func (e *compactStripeHeaderCacheEntry) matches(
	epoch uint64,
	pageHeader PageHeader,
	payloadLen int,
	storeID [16]byte,
	bucket BucketID,
) bool {
	return e != nil &&
		e.epoch == epoch &&
		e.storeID == storeID &&
		e.logicalID == pageHeader.LogicalID &&
		e.generation == pageHeader.Generation &&
		e.pageSize == pageHeader.PageSize &&
		e.payloadLen == uint32(payloadLen) &&
		e.bucket == bucket
}

func (e *compactStripeHeaderCacheEntry) materializeInto(
	v *CompactPrimaryStripeView,
	payload []byte,
	pageHeader PageHeader,
	storeID [16]byte,
	bucket BucketID,
) {
	// Every offset and length was validated against len(payload) when the entry
	// was published, and matches() verified len(payload) == e.payloadLen.
	p := payload[:e.payloadLen]
	v.header = CommonPrimaryLeafHeader{
		StoreID:    storeID,
		Generation: pageHeader.Generation,
		Bucket:     bucket,
		PageSize:   pageHeader.PageSize,
	}
	v.payload = p
	v.rows = int(e.rows)
	v.shapeCount = int(e.shapeCount)
	v.shapeWidth = int(e.shapeWidth)
	v.key.kind = e.keyKind
	v.key.width = e.keyWidth
	v.key.count = int(e.keyCount)
	v.key.dictCount = int(e.keyDictCount)
	v.key.encoded = int(e.keyEncoded)
	v.key.dictDir = p[e.keyDirOff : e.keyDirOff+e.keyDirLen]
	v.key.dictData = p[e.keyDictOff : e.keyDictOff+e.keyDictLen]
	v.key.data = p[e.keyDataOff : e.keyDataOff+e.keyDataLen]
	v.slots = p[e.slotOff : e.slotOff+e.slotLen]
	v.overflow = p[e.overflowOff : e.overflowOff+e.overflowLen]
	v.overflowRef = p[e.overRefOff : e.overRefOff+e.overRefLen]
	v.shapeCodes = p[e.shapeCodeOff : e.shapeCodeOff+e.shapeCodeLen]
	v.rankTable = p[e.rankOff : e.rankOff+e.rankLen]
	v.shapeDir = p[compactPrimaryHeaderBytes : compactPrimaryHeaderBytes+4*e.shapeCount]
	v.shapeData = p[e.shapeStart : e.shapeStart+e.shapeLen]
	v.shapeStart = int(e.shapeStart)
	v.summaryRaw = p[e.summaryOff : e.summaryOff+e.summaryLen]
	v.summaryCount = int(e.summaryCount)
	v.hasUnion = e.hasUnion
	v.stampBytes = int(e.stampBytes)
	if e.stamped {
		v.stamped = true
		v.stamps.base = e.stampBase
		v.stamps.wallWidth = int(e.stampWallW)
		v.stamps.logicalWidth = int(e.stampLogW)
		v.stamps.indexWidth = int(e.stampIdxW)
		v.stamps.entries = int(e.stampEntries)
		v.stamps.walls = p[e.stampWallOff : e.stampWallOff+e.stampWallLen]
		v.stamps.logicals = p[e.stampLogOff : e.stampLogOff+e.stampLogLen]
		v.stamps.indexes = p[e.stampIdxOff : e.stampIdxOff+e.stampIdxLen]
	}
}

func (c *PageCache) buildCompactStripeHeaderCacheEntry(
	epoch uint64,
	payload []byte,
	pageHeader PageHeader,
	storeID [16]byte,
	bucket BucketID,
	v *CompactPrimaryStripeView,
) (*compactStripeHeaderCacheEntry, bool) {
	if v.hasTableDict || len(payload) < compactPrimaryHeaderBytes {
		return nil, false
	}
	slotOff, slotLen, ok1 := compactStripeSliceSpan(payload, v.slots)
	ovOff, ovLen, ok2 := compactStripeSliceSpan(payload, v.overflow)
	ovRefOff, ovRefLen, ok3 := compactStripeSliceSpan(payload, v.overflowRef)
	scOff, scLen, ok4 := compactStripeSliceSpan(payload, v.shapeCodes)
	rkOff, rkLen, ok5 := compactStripeSliceSpan(payload, v.rankTable)
	smOff, smLen, ok6 := compactStripeSliceSpan(payload, v.summaryRaw)
	kDirOff, kDirLen, ok7 := compactStripeSliceSpan(payload, v.key.dictDir)
	kDictOff, kDictLen, ok8 := compactStripeSliceSpan(payload, v.key.dictData)
	kDataOff, kDataLen, ok9 := compactStripeSliceSpan(payload, v.key.data)
	if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6 && ok7 && ok8 && ok9) {
		return nil, false
	}
	var wOff, wLen, lOff, lLen, iOff, iLen int
	if v.stamped {
		var okW, okL, okI bool
		wOff, wLen, okW = compactStripeSliceSpan(payload, v.stamps.walls)
		lOff, lLen, okL = compactStripeSliceSpan(payload, v.stamps.logicals)
		iOff, iLen, okI = compactStripeSliceSpan(payload, v.stamps.indexes)
		if !(okW && okL && okI) {
			return nil, false
		}
	}
	e := c.takeStripe()
	*e = compactStripeHeaderCacheEntry{
		epoch:        epoch,
		storeID:      storeID,
		logicalID:    pageHeader.LogicalID,
		generation:   pageHeader.Generation,
		pageSize:     pageHeader.PageSize,
		payloadLen:   uint32(len(payload)),
		bucket:       bucket,
		rows:         uint32(v.rows),
		shapeCount:   uint32(v.shapeCount),
		shapeWidth:   uint32(v.shapeWidth),
		slotOff:      uint32(slotOff),
		slotLen:      uint32(slotLen),
		overflowOff:  uint32(ovOff),
		overflowLen:  uint32(ovLen),
		overRefOff:   uint32(ovRefOff),
		overRefLen:   uint32(ovRefLen),
		shapeCodeOff: uint32(scOff),
		shapeCodeLen: uint32(scLen),
		rankOff:      uint32(rkOff),
		rankLen:      uint32(rkLen),
		shapeStart:   uint32(v.shapeStart),
		shapeLen:     uint32(len(v.shapeData)),
		summaryOff:   uint32(smOff),
		summaryLen:   uint32(smLen),
		summaryCount: uint32(v.summaryCount),
		stampBytes:   uint32(v.stampBytes),
		stamped:      v.stamped,
		hasUnion:     v.hasUnion,
		keyKind:      v.key.kind,
		keyWidth:     v.key.width,
		keyCount:     uint32(v.key.count),
		keyDictCount: uint32(v.key.dictCount),
		keyEncoded:   uint32(v.key.encoded),
		keyDirOff:    uint32(kDirOff),
		keyDirLen:    uint32(kDirLen),
		keyDictOff:   uint32(kDictOff),
		keyDictLen:   uint32(kDictLen),
		keyDataOff:   uint32(kDataOff),
		keyDataLen:   uint32(kDataLen),
	}
	if v.stamped {
		e.stampBase = v.stamps.base
		e.stampWallW = uint32(v.stamps.wallWidth)
		e.stampLogW = uint32(v.stamps.logicalWidth)
		e.stampIdxW = uint32(v.stamps.indexWidth)
		e.stampEntries = uint32(v.stamps.entries)
		e.stampWallOff = uint32(wOff)
		e.stampWallLen = uint32(wLen)
		e.stampLogOff = uint32(lOff)
		e.stampLogLen = uint32(lLen)
		e.stampIdxOff = uint32(iOff)
		e.stampIdxLen = uint32(iLen)
	}
	return e, true
}

// CompactPrimaryStripe validates the key stream once per immutable frame.
// A lease pins its bytes, and assigning an extent clears all frame flags.
// Identity and section bounds are checked even on a hit.
func (l *PageLease) CompactPrimaryStripe(storeID [16]byte, bucket BucketID) (CompactPrimaryStripeView, bool) {
	if l == nil || l.cache == nil {
		return CompactPrimaryStripeView{}, false
	}
	frame := l.cache.frameAt(l.frame)
	header := l.Header()
	payload := l.Payload()
	if len(payload) < compactPrimaryHeaderBytes ||
		header.StoreID != storeID ||
		header.Kind != PagePrimaryLeaf ||
		header.Generation == 0 ||
		header.PayloadLength != uint32(len(payload)) {
		return CompactPrimaryStripeView{}, false
	}
	epoch := frame.epoch.Load()
	checked := frame.flags.Load()&pageCacheFrameCompactKeyChecked != 0
	if checked {
		if e := l.cache.stripeAt(l.frame); e.matches(epoch, header, len(payload), storeID, bucket) {
			var view CompactPrimaryStripeView
			e.materializeInto(&view, payload, header, storeID, bucket)
			return view, true
		}
	}
	v, ok := cachedCompactStripe(header, payload, storeID, bucket, checked)
	if !ok {
		return CompactPrimaryStripeView{}, false
	}
	if !checked {
		// The first reader of these bytes. A second one makes the header worth
		// keeping.
		frame.flags.Or(pageCacheFrameCompactKeyChecked)
	} else if e, ok := l.cache.buildCompactStripeHeaderCacheEntry(epoch, payload, header, storeID, bucket, &v); ok {
		l.cache.keepStripe(l.frame, e)
	}
	return v, true
}

func cachedCompactStripe(pageHeader PageHeader, payload []byte, storeID [16]byte, bucket BucketID, checked bool) (CompactPrimaryStripeView, bool) {
	logicalID, logicalOK := CommonPrimaryLeafLogicalID(bucket)
	if !logicalOK || pageHeader.StoreID != storeID ||
		pageHeader.LogicalID != logicalID || pageHeader.Kind != PagePrimaryLeaf ||
		pageHeader.Generation == 0 ||
		pageHeader.PayloadLength != uint32(len(payload)) ||
		len(payload) < compactPrimaryHeaderBytes ||
		string(payload[:4]) != compactPrimaryMagic {
		return CompactPrimaryStripeView{}, false
	}
	view, err := decodeCompactStripeWithDict(payload, pageHeader, storeID, bucket, CommonPrimaryLeafBounds{}, false, false, checked, nil)
	return view, err == nil
}

// AdmittedCachedCompactPrimaryStripePage is AdmittedCachedCompactPrimaryStripe
// for callers that also invoke COW page-level operations such as
// PatchCompactPrimaryStripeReplacements against an already-admitted PageLease.
func AdmittedCachedCompactPrimaryStripePage(
	pageHeader PageHeader,
	page []byte,
	storeID [16]byte,
	bucket BucketID,
) (CompactPrimaryStripeView, bool) {
	if int(pageHeader.PageSize) != len(page) ||
		PageHeaderSize+int(pageHeader.PayloadLength)+PageTrailerSize > len(page) {
		return CompactPrimaryStripeView{}, false
	}
	payloadEnd := PageHeaderSize + int(pageHeader.PayloadLength)
	payload := page[PageHeaderSize:payloadEnd:payloadEnd]
	view, ok := AdmittedCachedCompactPrimaryStripe(pageHeader, payload, storeID, bucket)
	if !ok {
		return CompactPrimaryStripeView{}, false
	}
	view.page = page[:pageHeader.PageSize:pageHeader.PageSize]
	return view, true
}

func openCompactPrimaryStripePayload(
	payload []byte,
	pageHeader PageHeader,
	storeID [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
	validate bool,
	validateOverflowBounds bool,
) (CompactPrimaryStripeView, error) {
	return decodeCompactStripeWithDict(payload, pageHeader, storeID, bucket, bounds, validate, validateOverflowBounds, false, nil)
}

func openCompactPrimaryStripePayloadWithDict(
	payload []byte,
	pageHeader PageHeader,
	storeID [16]byte,
	bucket BucketID,
	bounds CommonPrimaryLeafBounds,
	validate bool,
	validateOverflowBounds bool,
	dict *TableDict,
) (CompactPrimaryStripeView, error) {
	return decodeCompactStripeWithDict(payload, pageHeader, storeID, bucket, bounds, validate, validateOverflowBounds, false, dict)
}

func decodeCompactStripe(payload []byte, pageHeader PageHeader, storeID [16]byte, bucket BucketID, bounds CommonPrimaryLeafBounds, validate, validateOverflowBounds, checked bool) (CompactPrimaryStripeView, error) {
	return decodeCompactStripeWithDict(payload, pageHeader, storeID, bucket, bounds, validate, validateOverflowBounds, checked, nil)
}

func decodeCompactStripeWithDict(payload []byte, pageHeader PageHeader, storeID [16]byte, bucket BucketID, bounds CommonPrimaryLeafBounds, validate, validateOverflowBounds, checked bool, dict *TableDict) (CompactPrimaryStripeView, error) {
	corrupt := func(what string) (CompactPrimaryStripeView, error) {
		return CompactPrimaryStripeView{}, fmt.Errorf("%w: compact stripe %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	rows := int(binary.LittleEndian.Uint32(payload[4:]))
	shapeCount := int(binary.LittleEndian.Uint16(payload[8:]))
	shapeWidth := int(payload[10])
	flags := payload[11]
	hasOverflow := flags&compactPrimaryHasOverflow != 0
	hasStamps := flags&compactPrimaryHasStamps != 0
	hasUnion := flags&compactPrimaryHasUnion != 0
	hasTableDict := flags&compactPrimaryHasTableDict != 0
	if hasTableDict && dict == nil {
		return corrupt("missing table dictionary")
	}
	if flags&^(compactPrimaryHasOverflow|compactPrimaryHasStamps|compactPrimaryHasUnion|compactPrimaryHasStructural|compactPrimaryHasTableDict|compactPrimaryHasVCC1) != 0 ||
		rows < 0 || rows > CompactPrimaryStripeMaxRows ||
		(rows == 0 && (shapeCount != 0 || shapeWidth != 0)) ||
		shapeCount > rows ||
		(!hasOverflow && rows != 0 && (shapeCount < 1 ||
			shapeWidth != bits.Len(uint(shapeCount-1)))) ||
		(hasOverflow && (rows == 0 || shapeWidth != bits.Len(uint(shapeCount)))) {
		return corrupt("header geometry")
	}
	keyBytes := int(binary.LittleEndian.Uint32(payload[12:]))
	shapeCodeBytes := int(binary.LittleEndian.Uint32(payload[16:]))
	rankBytes := int(binary.LittleEndian.Uint32(payload[20:]))
	shapeBytes := int(binary.LittleEndian.Uint32(payload[24:]))
	slotBytes := int(binary.LittleEndian.Uint32(payload[28:]))
	summaryCount := int(binary.LittleEndian.Uint16(payload[32:]))
	summaryBytes := int(binary.LittleEndian.Uint32(payload[36:]))
	if binary.LittleEndian.Uint16(payload[34:]) != 0 ||
		summaryCount > PageCatalogMaxSkipIndexes ||
		(summaryCount == 0) != (summaryBytes == 0) ||
		summaryBytes > CompactPrimarySummaryMaxBytes {
		return corrupt("summary header")
	}
	wantShapeCodes := (rows*shapeWidth + 7) / 8
	restarts := (rows + compactStreamRestart - 1) / compactStreamRestart
	wantRanks := restarts * shapeCount * 2
	overflowBitmapBytes := 0
	if hasOverflow {
		overflowBitmapBytes = (rows + 7) / 8
	}
	prefix64 := uint64(compactPrimaryHeaderBytes) + uint64(4*shapeCount) +
		uint64(keyBytes) + uint64(slotBytes) + uint64(overflowBitmapBytes)
	if prefix64 > uint64(len(payload)) {
		return corrupt("overflow bitmap bounds")
	}
	overflowBitmap := payload[int(prefix64)-overflowBitmapBytes : int(prefix64)]
	overflowCount := 0
	for _, word := range overflowBitmap {
		overflowCount += bits.OnesCount8(word)
	}
	if hasOverflow && (overflowCount == 0 ||
		rows&7 != 0 && overflowBitmap[len(overflowBitmap)-1]>>uint(rows&7) != 0) {
		return corrupt("overflow bitmap")
	}
	overflowRefBytes := overflowCount * PageRefSize
	fixed64 := prefix64 + uint64(overflowRefBytes) +
		uint64(shapeCodeBytes) + uint64(rankBytes) + uint64(shapeBytes) +
		uint64(summaryBytes)
	stampBytes, stampOK := compactPrimaryStampSectionBytes(payload, rows, hasStamps, fixed64)
	if !stampOK {
		return corrupt("stamp section")
	}
	fixed64 += uint64(stampBytes)
	if shapeCodeBytes != wantShapeCodes || rankBytes != wantRanks ||
		(slotBytes != 0 && (slotBytes != rows || rows > CommonPrimaryLeafWideSlots)) ||
		fixed64 != uint64(len(payload)) {
		return corrupt("section lengths")
	}
	shapeDir := payload[compactPrimaryHeaderBytes : compactPrimaryHeaderBytes+4*shapeCount]
	cursor := compactPrimaryHeaderBytes + 4*shapeCount
	var key compactStreamView
	rawKey := payload[cursor : cursor+keyBytes]
	if checked {
		var ok bool
		key, ok = admittedCompactStream(rawKey)
		if !ok {
			return corrupt("key stream")
		}
	} else {
		var err error
		key, err = openCompactStream(rawKey)
		if err != nil {
			return corrupt("key stream")
		}
	}
	if key.encoded != keyBytes || key.count != rows || key.kind == compactStreamRankAffine || key.kind == compactStreamStructural || key.kind == compactStreamDictFSST || key.kind == compactStreamCrossDelta || key.kind == compactStreamCrossFD {
		return corrupt("key stream")
	}
	cursor += keyBytes
	slots := payload[cursor : cursor+slotBytes]
	cursor += slotBytes
	overflowBitmap = payload[cursor : cursor+overflowBitmapBytes]
	cursor += overflowBitmapBytes
	overflowRefs := payload[cursor : cursor+overflowRefBytes]
	cursor += overflowRefBytes
	shapeCodes := payload[cursor : cursor+shapeCodeBytes]
	cursor += shapeCodeBytes
	rankTable := payload[cursor : cursor+rankBytes]
	cursor += rankBytes
	shapeData := payload[cursor : cursor+shapeBytes]
	summaryRaw := payload[cursor+shapeBytes : len(payload)-stampBytes]
	var stamps compactPrimaryStampView
	if hasStamps {
		var ok bool
		if stamps, ok = openCompactPrimaryStamps(payload[len(payload)-stampBytes:], rows); !ok {
			return corrupt("stamp section")
		}
	}
	if err := validateCompactPrimarySummaries(summaryRaw, summaryCount); err != nil {
		return CompactPrimaryStripeView{}, err
	}
	v := CompactPrimaryStripeView{
		header: CommonPrimaryLeafHeader{
			StoreID: storeID, Generation: pageHeader.Generation,
			Bucket: bucket, PageSize: pageHeader.PageSize,
		},
		payload: payload, rows: rows, shapeCount: shapeCount, shapeWidth: shapeWidth,
		key: key, slots: slots, overflow: overflowBitmap, overflowRef: overflowRefs,
		shapeCodes: shapeCodes, rankTable: rankTable,
		shapeDir: shapeDir, shapeData: shapeData, shapeStart: cursor,
		summaryRaw: summaryRaw, summaryCount: summaryCount,
		stamps: stamps, stamped: hasStamps, hasUnion: hasUnion, hasTableDict: hasTableDict, dict: dict, stampBytes: stampBytes,
	}
	if validate {
		if err := v.validate(bounds, validateOverflowBounds); err != nil {
			return CompactPrimaryStripeView{}, err
		}
	}
	return v, nil
}

func (v *CompactPrimaryStripeView) validate(
	bounds CommonPrimaryLeafBounds,
	validateOverflowBounds bool,
) error {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: compact stripe %s", ErrCommonPrimaryLeafCorrupt, what)
	}
	var shapeRowsScratch [64]int
	var shapeRows []int
	if v.shapeCount <= len(shapeRowsScratch) {
		shapeRows = shapeRowsScratch[:v.shapeCount]
	} else {
		shapeRows = make([]int, v.shapeCount)
	}
	var usedSlots [4]uint64
	if v.stamped && !v.stamps.validateEntries() {
		return corrupt("stamp dictionary")
	}
	for row := 0; row < v.rows; row++ {
		if v.stamped {
			if stamp := v.stamps.at(row); stamp.IsZero() || !stamp.valid() {
				return corrupt("row stamp")
			}
		}
		if len(v.slots) != 0 {
			slot := v.slots[row]
			bit := uint64(1) << uint(slot&63)
			if usedSlots[slot>>6]&bit != 0 {
				return corrupt("posting slot")
			}
			usedSlots[slot>>6] |= bit
		}
		shape := v.rowShape(row)
		if row%compactStreamRestart == 0 {
			block := row / compactStreamRestart
			for id := range v.shapeCount {
				got := int(binary.LittleEndian.Uint16(v.rankTable[(block*v.shapeCount+id)*2:]))
				if got != shapeRows[id] {
					return corrupt("shape rank checkpoint")
				}
			}
		}
		if v.IsOverflow(row) {
			if shape != v.shapeCount {
				return corrupt("overflow shape code")
			}
			ref, ok := v.OverflowRef(row)
			logicalID, logicalOK := CommonPrimaryLeafLogicalID(v.header.Bucket)
			validRef := ok && logicalOK && ref.Kind == PageOverflow &&
				ref.LogicalID >= CommonPrimaryLeafFirstDynamicLogicalID &&
				ref.LogicalID != logicalID && ref.Generation != 0 &&
				ref.Generation <= v.header.Generation &&
				validPageExtentSize(PageOverflow, ref.Length)
			if validateOverflowBounds {
				validRef = validRef && commonPrimaryLeafValidateOverflow(
					ref, logicalID, v.header.Generation, bounds,
				)
			}
			if !validRef {
				return corrupt(fmt.Sprintf(
					"overflow reference row=%d ref=%+v leaf_generation=%d bounds=%+v",
					row, ref, v.header.Generation, bounds,
				))
			}
			continue
		}
		if shape < 0 || shape >= v.shapeCount {
			return corrupt("shape code")
		}
		shapeRows[shape]++
	}
	previous := uint32(0)
	anyUnion := false
	for shape := 0; shape < v.shapeCount; shape++ {
		end := binary.LittleEndian.Uint32(v.shapeDir[shape*4:])
		if end <= previous || uint64(end) > uint64(len(v.shapeData)) {
			return corrupt("shape directory")
		}
		if v.isUnionShape(shape) {
			anyUnion = true
			if err := v.validateUnionShape(shape, shapeRows[shape]); err != nil {
				return err
			}
			previous = end
			continue
		}
		entry, ok := v.shapeEntry(shape)
		if !ok || entry.rows != shapeRows[shape] {
			return corrupt("shape entry")
		}
		streamRaw := entry.streamRaw
		var vccRefs [vccMaxRefHoles]compactStreamView
		hasVCC1Flag := v.payload[11]&compactPrimaryHasVCC1 != 0
		for hole := range entry.template.holes {
			stream, err := openCompactStreamWithDict(streamRaw, v.dict)
			if err != nil || !stream.matchesShapeRows(entry.rows, v.rows) ||
				(stream.kind == compactStreamStructural && v.payload[11]&compactPrimaryHasStructural == 0) ||
				(stream.kind == compactStreamDictFSST && v.payload[11]&compactPrimaryHasTableDict == 0) ||
				((stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD) && !hasVCC1Flag) {
				return corrupt("shape stream")
			}
			if stream.kind == compactStreamCrossDelta {
				refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
				if refHole >= hole || refHole >= vccMaxRefHoles || !stream.validateCrossDeltaRef(hole, &vccRefs[refHole]) {
					return corrupt("cross-delta ref")
				}
			} else if stream.kind == compactStreamCrossFD {
				refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
				if refHole >= hole || refHole >= vccMaxRefHoles || !stream.validateCrossFDRef(hole, &vccRefs[refHole]) {
					return corrupt("cross-fd ref")
				}
			}
			if hasVCC1Flag && hole < vccMaxRefHoles {
				vccRefs[hole] = stream
			}
			streamRaw = streamRaw[stream.encoded:]
		}
		if len(streamRaw) != 0 {
			return corrupt("shape stream length")
		}
		previous = end
	}
	if anyUnion != v.hasUnion {
		return corrupt("union header flag")
	}
	if int(previous) != len(v.shapeData) {
		return corrupt("shape section length")
	}
	var previousKey [CommonPrimaryLeafMaxKeyBytes]byte
	previousLength := 0
	var keyScratch [CommonPrimaryLeafMaxKeyBytes]byte
	for row := 0; row < v.rows; row++ {
		key, ok := v.key.appendValue(keyScratch[:0], row)
		if !ok || len(key) == 0 || len(key) > CommonPrimaryLeafMaxKeyBytes ||
			row != 0 && bytes.Compare(previousKey[:previousLength], key) >= 0 {
			return corrupt("key order")
		}
		previousLength = copy(previousKey[:], key)
	}
	return nil
}

func (v *CompactPrimaryStripeView) shapeEntry(shape int) (compactPrimaryShapeView, bool) {
	if v == nil || shape < 0 || shape >= v.shapeCount {
		return compactPrimaryShapeView{}, false
	}
	start := uint32(0)
	if shape != 0 {
		start = binary.LittleEndian.Uint32(v.shapeDir[(shape-1)*4:])
	}
	end := binary.LittleEndian.Uint32(v.shapeDir[shape*4:])
	if end <= start || uint64(end) > uint64(len(v.shapeData)) {
		return compactPrimaryShapeView{}, false
	}
	raw := v.shapeData[start:end]
	if len(raw) < compactPrimaryShapeHeader || (raw[6] != 0 && raw[6] != compactShapeDictTpl) || raw[7] != 0 {
		return compactPrimaryShapeView{}, false
	}
	rows := int(binary.LittleEndian.Uint32(raw))
	holes := int(binary.LittleEndian.Uint16(raw[4:]))
	templateBytes := int(binary.LittleEndian.Uint32(raw[8:]))
	streamBytes := int(binary.LittleEndian.Uint32(raw[12:]))
	if holes < 1 || compactPrimaryShapeHeader+templateBytes+streamBytes != len(raw) {
		return compactPrimaryShapeView{}, false
	}
	var template []byte
	if raw[6] == compactShapeDictTpl {
		if !v.hasTableDict || v.dict == nil || templateBytes != 2 {
			return compactPrimaryShapeView{}, false
		}
		tplID := binary.LittleEndian.Uint16(raw[compactPrimaryShapeHeader : compactPrimaryShapeHeader+2])
		var ok bool
		template, ok = v.dict.Template(tplID)
		if !ok || len(template) < 8+(holes+1)*4 {
			return compactPrimaryShapeView{}, false
		}
	} else {
		if templateBytes < 8+(holes+1)*4 {
			return compactPrimaryShapeView{}, false
		}
		template = raw[compactPrimaryShapeHeader : compactPrimaryShapeHeader+templateBytes]
	}
	if int(binary.LittleEndian.Uint16(template)) != holes || template[2] != 0 || template[3] != 0 {
		return compactPrimaryShapeView{}, false
	}
	staticBytes := int(binary.LittleEndian.Uint32(template[4:]))
	endsBytes := (holes + 1) * 4
	if 8+endsBytes+staticBytes != len(template) {
		return compactPrimaryShapeView{}, false
	}
	ends := template[8 : 8+endsBytes]
	static := template[8+endsBytes:]
	previous := uint32(0)
	for segment := 0; segment <= holes; segment++ {
		value := binary.LittleEndian.Uint32(ends[segment*4:])
		if value < previous || uint64(value) > uint64(len(static)) {
			return compactPrimaryShapeView{}, false
		}
		previous = value
	}
	if int(previous) != len(static) {
		return compactPrimaryShapeView{}, false
	}
	return compactPrimaryShapeView{
		rows:      rows,
		template:  compactPrimaryTemplateView{raw: template, holes: holes, ends: ends, static: static},
		streamRaw: raw[compactPrimaryShapeHeader+templateBytes:],
		dict:      v.dict,
	}, true
}

func (v *CompactPrimaryStripeView) rowShape(row int) int {
	if v == nil || row < 0 || row >= v.rows {
		return -1
	}
	// A shape-identical stripe has the canonical zero-bit shape code. It is the
	// overwhelmingly common layout for table- and log-like tables, and it
	// does not need to enter the general bit reservoir just to recover zero.
	if v.shapeCount == 1 && len(v.overflow) == 0 {
		return 0
	}
	return int(compactReadBits(v.shapeCodes, row*v.shapeWidth, v.shapeWidth))
}

func (v *CompactPrimaryStripeView) shapeOrdinal(row, shape int) int {
	// With one shape and no overflow, every preceding row contributes exactly
	// one to that shape's ordinal. Avoid rescanning the row's restart block;
	// unlike a stored rank cache this costs no resident or durable bytes.
	if v.shapeCount == 1 && len(v.overflow) == 0 {
		return row
	}
	block := row / compactStreamRestart
	ordinal := int(binary.LittleEndian.Uint16(v.rankTable[(block*v.shapeCount+shape)*2:]))
	if v.shapeWidth == 2 {
		return ordinal + compactCountTwoBitShapePrefix(
			v.shapeCodes, block*compactStreamRestart, row%compactStreamRestart, shape,
		)
	}
	for at := block * compactStreamRestart; at < row; at++ {
		if v.rowShape(at) == shape {
			ordinal++
		}
	}
	return ordinal
}

// compactCountTwoBitShapePrefix counts one shape in a prefix that starts at a
// 64-row restart boundary. Two-bit codes are the common two-to-four-shape
// layout; comparing all four codes in each byte avoids up to 63 independent
// compactReadBits calls on every random point read.
func compactCountTwoBitShapePrefix(
	codes []byte,
	startRow, count, shape int,
) int {
	if count <= 0 {
		return 0
	}
	packed := codes[startRow/4:]
	target := byte(shape) * 0x55
	matched := 0
	whole := count / 4
	if whole >= 8 {
		const lanes = uint64(0x5555555555555555)
		different := binary.LittleEndian.Uint64(packed) ^ uint64(shape)*lanes
		matched += bits.OnesCount64(^(different | different>>1) & lanes)
		packed = packed[8:]
		whole -= 8
	}
	for _, value := range packed[:whole] {
		different := value ^ target
		matched += bits.OnesCount8(^(different | different>>1) & 0x55)
	}
	if trailing := count & 3; trailing != 0 {
		mask := byte(1<<uint(trailing*2)) - 1
		different := (packed[whole] ^ target) & mask
		matched += bits.OnesCount8(
			^(different | different>>1) & 0x55 & mask,
		)
	}
	return matched
}

func (v *CompactPrimaryStripeView) Len() int {
	if v == nil {
		return 0
	}
	return v.rows
}

func (v *CompactPrimaryStripeView) ShapeCount() int {
	if v == nil {
		return 0
	}
	return v.shapeCount
}

func (v *CompactPrimaryStripeView) Header() CommonPrimaryLeafHeader {
	if v == nil {
		return CommonPrimaryLeafHeader{}
	}
	return v.header
}

// SummaryCount is the table-catalog ordered min/max entry count carried
// by this stripe.
func (v *CompactPrimaryStripeView) SummaryCount() int {
	if v == nil {
		return 0
	}
	return v.summaryCount
}

// Summary returns one borrowed canonical ordered scalar interval. false means
// the entry was deliberately made unprunable by a container, oversized value,
// overflow row, or bounded metadata admission.
func (v *CompactPrimaryStripeView) Summary(index int) (
	minTerm, maxTerm []byte,
	valid bool,
) {
	if v == nil || index < 0 || index >= v.summaryCount {
		return nil, nil, false
	}
	return compactPrimarySummaryAt(v.summaryRaw, index)
}

// RowAt returns the borrowed-through-scratch key at lexical rank.
func (v *CompactPrimaryStripeView) RowAt(rank int) ([]byte, bool) {
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	return v.AppendKey(scratch[:0], rank)
}

// RankAtSlot maps indexed compact stripes' posting ordinal to lexical rank.
func (v *CompactPrimaryStripeView) RankAtSlot(slot uint8) (int, bool) {
	if v == nil {
		return 0, false
	}
	if len(v.slots) == 0 {
		if int(slot) >= v.rows {
			return 0, false
		}
		return int(slot), true
	}
	if rank := bytes.IndexByte(v.slots, slot); rank >= 0 {
		return rank, true
	}
	return 0, false
}

func (v *CompactPrimaryStripeView) PostingSlot(rank int) (uint8, bool) {
	if v == nil || rank < 0 || rank >= v.rows || v.rows > CommonPrimaryLeafWideSlots {
		return 0, false
	}
	if len(v.slots) != 0 {
		return v.slots[rank], true
	}
	return uint8(rank), true
}

func (v *CompactPrimaryStripeView) IsOverflow(row int) bool {
	return v != nil && row >= 0 && row < v.rows && len(v.overflow) != 0 &&
		v.overflow[row>>3]&(byte(1)<<uint(row&7)) != 0
}

// HasOverflowRows reports whether any compact row refers to an out-of-line
// value. A false result certifies that cloning or column-patching the stripe
// cannot preserve a volatile overflow reference across a checkpoint.
func (v *CompactPrimaryStripeView) HasOverflowRows() bool {
	return v != nil && len(v.overflow) != 0
}

// OverflowRef returns the out-of-line descriptor at row. Overflow values are
// exceptional, so deriving their compact ordinal with a bitmap popcount keeps
// the common inline format free of another rank table.
func (v *CompactPrimaryStripeView) OverflowRef(row int) (PageRef, bool) {
	if !v.IsOverflow(row) {
		return PageRef{}, false
	}
	ordinal := 0
	whole := row >> 3
	for _, word := range v.overflow[:whole] {
		ordinal += bits.OnesCount8(word)
	}
	ordinal += bits.OnesCount8(v.overflow[whole] & (byte(1)<<uint(row&7) - 1))
	start := ordinal * PageRefSize
	if start < 0 || start+PageRefSize > len(v.overflowRef) {
		return PageRef{}, false
	}
	return decodePageRef(v.overflowRef[start : start+PageRefSize]), true
}

// ChooseInsertSlotHashed selects a temporary posting slot for a delta-overlay
// insert. Base rows occupy their current lexical ordinals; additional carries
// slots already reserved by newer inserts. A checkpoint rebuilds final
// ordinals and exact postings together.
func (v *CompactPrimaryStripeView) ChooseInsertSlotHashed(
	hash uint64,
	additional [4]uint64,
) (uint8, bool) {
	if v == nil || v.rows >= CommonPrimaryLeafWideSlots {
		return 0, false
	}
	start := uint8(hash)
	for step := 0; step < CommonPrimaryLeafWideSlots; step++ {
		slot := start + uint8(step)
		_, baseOccupied := v.RankAtSlot(slot)
		if baseOccupied || additional[slot>>6]&(uint64(1)<<uint(slot&63)) != 0 {
			continue
		}
		return slot, true
	}
	return 0, false
}

func (v *CompactPrimaryStripeView) EncodedPayloadBytes() int {
	if v == nil {
		return 0
	}
	return len(v.payload)
}

func (v *CompactPrimaryStripeView) FirstRankFrom(key []byte) int {
	if v == nil {
		return 0
	}
	if v.key.kind == compactStreamFront {
		rank, _ := v.frontLowerBound(key)
		return max(0, rank)
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	lo, hi := 0, v.rows
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		candidate, ok := v.key.appendValue(scratch[:0], mid)
		if !ok || bytes.Compare(candidate, key) >= 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

func (v *CompactPrimaryStripeView) AppendKey(dst []byte, row int) ([]byte, bool) {
	if v == nil {
		return dst, false
	}
	return v.key.appendValue(dst, row)
}

func (v *CompactPrimaryStripeView) AppendValue(dst []byte, row int) ([]byte, bool) {
	if v == nil || row < 0 || row >= v.rows || v.IsOverflow(row) {
		return dst, false
	}
	if v.shapeCount == 1 && len(v.overflow) == 0 {
		if v.hasUnion {
			return v.appendValueUnion(dst, 0, row)
		}
		return v.appendValueSingleShape(dst, row)
	}
	shape := v.rowShape(row)
	ordinal := v.shapeOrdinal(row, shape)
	if v.hasUnion && v.isUnionShape(shape) {
		return v.appendValueUnion(dst, shape, ordinal)
	}
	return v.appendValueOrdinal(dst, row, shape, ordinal)
}

// appendValueSingleShape renders a shape-identical row without carrying a
// shape ordinal through the general multi-shape path. A rank-affine stream
// uses the physical row directly; ordinary streams see the same value because
// the one shape makes its ordinal equal to that row.
func (v *CompactPrimaryStripeView) appendValueSingleShape(
	dst []byte,
	row int,
) ([]byte, bool) {
	if v == nil || row < 0 || row >= v.rows || v.IsOverflow(row) {
		return dst, false
	}
	entry, ok := v.shapeEntry(0)
	if !ok || row < 0 || row >= entry.rows {
		return dst, false
	}
	if v.payload[11]&compactPrimaryHasVCC1 != 0 {
		return v.appendValueOrdinalVCC1(dst, entry, row, row)
	}
	start := len(dst)
	streamRaw := entry.streamRaw
	previous := uint32(0)
	for hole := 0; hole < entry.template.holes; hole++ {
		end := binary.LittleEndian.Uint32(entry.template.ends[hole*4:])
		dst = append(dst, entry.template.static[previous:end]...)
		previous = end
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return dst[:start], false
		}
		dst, ok = stream.appendValue(dst, row)
		if !ok {
			return dst[:start], false
		}
		streamRaw = streamRaw[stream.encoded:]
	}
	return append(dst, entry.template.static[previous:]...), true
}

// ValueLength is the exact number of bytes AppendValue appends for an inline
// row, computed without copying. Point-read admission charges it before the
// copy. Overflow rows report false; their length is in the overflow header.
func (v *CompactPrimaryStripeView) ValueLength(row int) (int, bool) {
	return v.valueLength(row)
}

// valueLength computes one inline row's exact JSON length without appending to
// a destination. Projection fallback uses it to reject an undersized bounded
// scratch before AppendValue can grow that scratch behind the work budget.
func (v *CompactPrimaryStripeView) valueLength(row int) (int, bool) {
	if v == nil || row < 0 || row >= v.rows || v.IsOverflow(row) {
		return 0, false
	}
	shape := v.rowShape(row)
	if shape < 0 || shape >= v.shapeCount {
		return 0, false
	}
	if v.hasUnion && v.isUnionShape(shape) {
		return v.valueLengthUnion(shape, v.shapeOrdinal(row, shape))
	}
	entry, ok := v.shapeEntry(shape)
	if !ok || entry.rows < 0 {
		return 0, false
	}
	ordinal := v.shapeOrdinal(row, shape)
	if ordinal < 0 || ordinal >= entry.rows || len(entry.template.ends) < (entry.template.holes+1)*4 {
		return 0, false
	}
	if v.payload[11]&compactPrimaryHasVCC1 != 0 {
		return v.valueLengthVCC1(entry, row, ordinal)
	}
	length := 0
	previous := uint32(0)
	streamRaw := entry.streamRaw
	for hole := 0; hole < entry.template.holes; hole++ {
		end := binary.LittleEndian.Uint32(entry.template.ends[hole*4:])
		if end < previous || uint64(end) > uint64(len(entry.template.static)) {
			return 0, false
		}
		part := int(end - previous)
		if length > int(^uint(0)>>1)-part {
			return 0, false
		}
		length += part
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return 0, false
		}
		part, _, ok = compactProjectionValueLen(stream, stream.shapeCoordinate(row, ordinal))
		if !ok || length > int(^uint(0)>>1)-part {
			return 0, false
		}
		length += part
		streamRaw = streamRaw[stream.encoded:]
		previous = end
	}
	last := binary.LittleEndian.Uint32(entry.template.ends[entry.template.holes*4:])
	if last < previous || uint64(last) > uint64(len(entry.template.static)) {
		return 0, false
	}
	part := int(last - previous)
	if length > int(^uint(0)>>1)-part {
		return 0, false
	}
	return length + part, true
}

// appendValueOrdinal reconstructs a row after a sequential caller has already
// counted this shape's ordinal. Point reads use AppendValue; ordered cursors
// carry the monotonically increasing ordinal instead of rescanning up to one
// restart block of shape codes for every row.
func (v *CompactPrimaryStripeView) appendValueOrdinal(
	dst []byte,
	row, shape, ordinal int,
) ([]byte, bool) {
	if v == nil || row < 0 || row >= v.rows || v.IsOverflow(row) ||
		shape < 0 || shape >= v.shapeCount {
		return dst, false
	}
	if v.hasUnion && v.isUnionShape(shape) {
		return v.appendValueUnion(dst, shape, ordinal)
	}
	entry, ok := v.shapeEntry(shape)
	if !ok || ordinal < 0 || ordinal >= entry.rows {
		return dst, false
	}
	if v.payload[11]&compactPrimaryHasVCC1 != 0 {
		return v.appendValueOrdinalVCC1(dst, entry, row, ordinal)
	}
	start := len(dst)
	streamRaw := entry.streamRaw
	previous := uint32(0)
	for hole := 0; hole < entry.template.holes; hole++ {
		end := binary.LittleEndian.Uint32(entry.template.ends[hole*4:])
		dst = append(dst, entry.template.static[previous:end]...)
		previous = end
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return dst[:start], false
		}
		dst, ok = stream.appendValue(dst, stream.shapeCoordinate(row, ordinal))
		if !ok {
			return dst[:start], false
		}
		streamRaw = streamRaw[stream.encoded:]
	}
	return append(dst, entry.template.static[previous:]...), true
}

// AppendRawValue returns either canonical inline JSON or the encoded overflow
// descriptor used by scan callbacks.
func (v *CompactPrimaryStripeView) AppendRawValue(
	dst []byte, row int,
) (out []byte, overflow, ok bool) {
	if ref, found := v.OverflowRef(row); found {
		out = slices.Grow(dst, PageRefSize)
		start := len(out)
		out = out[:start+PageRefSize]
		encodePageRef(out[start:], ref)
		return out, true, true
	}
	out, ok = v.AppendValue(dst, row)
	return out, false, ok
}

// RenderRecordsWithScratch materializes compact rows into the bounded mutation
// workspace. The returned records borrow scratch until its next use.
func (v *CompactPrimaryStripeView) RenderRecordsWithScratch(
	scratch *PrimaryLeafMutationScratch,
) ([]CommonPrimaryLeafRecord, error) {
	if v == nil || !scratch.reset(v.rows) {
		return nil, ErrCommonPrimaryLeafFull
	}
	initialCap := cap(scratch.heap)
	for row := 0; row < v.rows; row++ {
		start := len(scratch.heap)
		var decoded bool
		scratch.heap, decoded = v.AppendKey(scratch.heap, row)
		if !decoded {
			return nil, ErrCommonPrimaryLeafCorrupt
		}
		keyEnd := len(scratch.heap)
		if !v.IsOverflow(row) {
			scratch.heap, decoded = v.AppendValue(scratch.heap, row)
			if !decoded {
				return nil, ErrCommonPrimaryLeafCorrupt
			}
		}
		end := len(scratch.heap)
		slot, ok := v.PostingSlot(row)
		if !ok && v.rows <= CommonPrimaryLeafWideSlots {
			return nil, ErrCommonPrimaryLeafCorrupt
		}
		value := CommonPrimaryLeafValue{Inline: scratch.heap[keyEnd:end:end]}
		if v.IsOverflow(row) {
			ref, found := v.OverflowRef(row)
			if !found {
				return nil, ErrCommonPrimaryLeafCorrupt
			}
			value = CommonPrimaryLeafValue{Overflow: ref}
		}
		stamp, _ := v.StampAt(row)
		scratch.records = append(scratch.records, CommonPrimaryLeafRecord{
			Key: scratch.heap[start:keyEnd:keyEnd], Value: value, Slot: slot,
			StampWall: stamp.Wall, StampLogical: stamp.Logical,
		})
	}
	// Growing the byte slice leaves earlier rows borrowing superseded
	// buffers. Rebase only on growth, using the output lengths as offsets.
	if cap(scratch.heap) != initialCap {
		pos := 0
		for i := range scratch.records {
			rec := &scratch.records[i]
			end := pos + len(rec.Key)
			rec.Key = scratch.heap[pos:end:end]
			pos = end
			if rec.Value.Inline != nil {
				end = pos + len(rec.Value.Inline)
				rec.Value.Inline = scratch.heap[pos:end:end]
				pos = end
			}
		}
	}
	return scratch.records, nil
}

func (v *CompactPrimaryStripeView) FindKey(key []byte) (int, bool) {
	if v == nil || len(key) == 0 || v.rows == 0 {
		return 0, false
	}
	if v.key.kind == compactStreamPrefixInt {
		return v.key.findPrefixInteger(key)
	}
	if v.key.kind == compactStreamFront {
		rank, exact := v.frontLowerBound(key)
		return max(0, rank), exact
	}
	switch v.key.kind {
	case compactStreamAlphabet:
		return v.findAlphabetKey(key)
	case compactStreamDelta, compactStreamDeltaPack:
		return v.findRestartKey(key)
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	lo, hi := 0, v.rows
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		candidate, ok := v.key.appendValue(scratch[:0], mid)
		if !ok {
			return 0, false
		}
		if bytes.Compare(candidate, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == v.rows {
		return 0, false
	}
	candidate, ok := v.key.appendValue(scratch[:0], lo)
	return lo, ok && bytes.Equal(candidate, key)
}

// frontLowerBound searches restart heads, then compares only suffixes in
// one block. It returns the insertion rank, exact match and a negative rank
// for malformed input. No reconstructed key escapes or needs scratch.
func (v *CompactPrimaryStripeView) frontLowerBound(key []byte) (int, bool) {
	data := v.key.data
	numBlocks := (v.rows + compactStreamRestart - 1) / compactStreamRestart
	if numBlocks*4 > len(data) {
		return -1, false
	}
	loBlock, hiBlock := 0, numBlocks
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		cursor := int(binary.LittleEndian.Uint32(data[midBlock*4:]))
		if cursor < 0 || cursor >= len(data) {
			return -1, false
		}
		length, n, ok := readCompactUvarint(data[cursor:])
		if !ok || length > uint64(len(data)-cursor-n) {
			return -1, false
		}
		head := data[cursor+n : cursor+n+int(length)]
		cmp := bytes.Compare(head, key)
		if cmp == 0 {
			return midBlock * compactStreamRestart, true
		}
		if cmp < 0 {
			loBlock = midBlock + 1
		} else {
			hiBlock = midBlock
		}
	}
	if loBlock == 0 {
		return 0, false
	}
	block := loBlock - 1
	rowStart := block * compactStreamRestart
	rowEnd := min(rowStart+compactStreamRestart, v.rows)
	if rowStart+1 >= rowEnd {
		return rowEnd, false
	}
	cursor := int(binary.LittleEndian.Uint32(data[block*4:]))
	if cursor < 0 || cursor >= len(data) {
		return -1, false
	}
	length, n, ok := readCompactUvarint(data[cursor:])
	if !ok || length > uint64(len(data)-cursor-n) {
		return -1, false
	}
	cursor += n
	previousLen := int(length)
	matched := compactCommonPrefix(data[cursor:cursor+previousLen], key)
	cursor += int(length)
	for row := rowStart + 1; row < rowEnd; row++ {
		if cursor >= len(data) {
			return -1, false
		}
		packed := data[cursor]
		cursor++
		prefix, suffix := int(packed>>4), int(packed&15)
		if packed == 0xff {
			p, pn, ok := readCompactUvarint(data[cursor:])
			if !ok {
				return -1, false
			}
			cursor += pn
			s, sn, ok := readCompactUvarint(data[cursor:])
			if !ok {
				return -1, false
			}
			cursor += sn
			if p > uint64(^uint(0)>>1) || s > uint64(^uint(0)>>1) {
				return -1, false
			}
			prefix, suffix = int(p), int(s)
		}
		if prefix > previousLen || suffix > len(data)-cursor {
			return -1, false
		}
		previousLen = prefix + suffix
		tail := data[cursor : cursor+suffix]
		cursor += suffix
		// The previous key was smaller. If the copied prefix includes
		// its first differing byte, this key must also be smaller.
		if prefix > matched {
			continue
		}
		rest := key[prefix:]
		same := compactCommonPrefix(tail, rest)
		if same == len(rest) {
			return row, same == len(tail)
		}
		if same < len(tail) && tail[same] > rest[same] {
			return row, false
		}
		matched = prefix + same
	}
	return rowEnd, false
}

// findAlphabetKey compares compactStreamAlphabet keys directly from their
// bit-packed symbol stream without reconstructing candidate bytes. When a
// restart block has constant middle length (lengthWidth==0), it binary-searches
// inside the block in O(log compactStreamRestart) probes.
func (v *CompactPrimaryStripeView) findAlphabetKey(key []byte) (int, bool) {
	kv := &v.key
	if len(kv.dictDir) < 2 || kv.dictCount < 2 || kv.dictCount > 3 {
		return v.findRestartKey(key)
	}
	alphabetEnd := int(binary.LittleEndian.Uint16(kv.dictDir))
	prefixEnd := alphabetEnd
	if kv.dictCount == 3 {
		if len(kv.dictDir) < 4 {
			return v.findRestartKey(key)
		}
		prefixEnd = int(binary.LittleEndian.Uint16(kv.dictDir[2:]))
	}
	if alphabetEnd <= 0 || prefixEnd < alphabetEnd || prefixEnd > len(kv.dictData) {
		return v.findRestartKey(key)
	}
	alphabet := kv.dictData[:alphabetEnd]
	prefix := kv.dictData[alphabetEnd:prefixEnd]
	suffix := kv.dictData[prefixEnd:]

	if len(key) < len(prefix) {
		return 0, false
	}
	if !bytes.Equal(prefix, key[:len(prefix)]) {
		return 0, false
	}
	keyAfterPrefix := key[len(prefix):]

	numBlocks := (v.rows + compactStreamRestart - 1) / compactStreamRestart
	if numBlocks*4 > len(kv.data) {
		return 0, false
	}
	symWidth := int(kv.width)
	dataBits := len(kv.data) * 8

	cmpAt := func(bitPos int, length int) (int, bool) {
		endBit := bitPos + length*symWidth
		if endBit > dataBits {
			return 0, false
		}
		cmpLen := min(length, len(keyAfterPrefix))
		if symWidth == 0 {
			ch := alphabet[0]
			for i := 0; i < cmpLen; i++ {
				if ch != keyAfterPrefix[i] {
					if ch < keyAfterPrefix[i] {
						return -1, true
					}
					return 1, true
				}
			}
		} else {
			bp := bitPos
			for i := 0; i < cmpLen; i++ {
				code := compactReadBits(kv.data, bp, symWidth)
				bp += symWidth
				if int(code) >= len(alphabet) {
					return 0, false
				}
				ch := alphabet[code]
				if ch != keyAfterPrefix[i] {
					if ch < keyAfterPrefix[i] {
						return -1, true
					}
					return 1, true
				}
			}
		}
		// Middle matched cmpLen bytes.
		if length > len(keyAfterPrefix) {
			// Candidate middle is strictly longer than remaining key (even before suffix).
			return 1, true
		}
		// Compare suffix against keyAfterPrefix[length:].
		rest := keyAfterPrefix[length:]
		return bytes.Compare(suffix, rest), true
	}

	loBlock, hiBlock := 0, numBlocks
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		cursor := int(binary.LittleEndian.Uint32(kv.data[midBlock*4:]))
		if cursor < 0 || cursor >= len(kv.data) {
			return 0, false
		}
		base, n, ok := readCompactUvarint(kv.data[cursor:])
		if !ok || cursor+n >= len(kv.data) {
			return 0, false
		}
		lengthWidth := int(kv.data[cursor+n])
		rowsInBlock := min(compactStreamRestart, v.rows-midBlock*compactStreamRestart)
		lengthBytes := (rowsInBlock*lengthWidth + 7) / 8
		headerEnd := cursor + n + 1
		if lengthBytes > len(kv.data)-headerEnd {
			return 0, false
		}
		length := uint64(base)
		if lengthWidth != 0 {
			length += compactReadBits(kv.data, headerEnd*8, lengthWidth)
		}
		if length > CommonPrimaryLeafMaxExtentBytes {
			return 0, false
		}
		cmp, valid := cmpAt((headerEnd+lengthBytes)*8, int(length))
		if !valid {
			return 0, false
		}
		if cmp == 0 {
			return midBlock * compactStreamRestart, true
		}
		if cmp < 0 {
			loBlock = midBlock + 1
		} else {
			hiBlock = midBlock
		}
	}
	if loBlock == 0 {
		return 0, false
	}
	block := loBlock - 1
	rowStart := block * compactStreamRestart
	rowEnd := min(rowStart+compactStreamRestart, v.rows)
	if rowStart+1 >= rowEnd {
		return 0, false
	}
	cursor := int(binary.LittleEndian.Uint32(kv.data[block*4:]))
	if cursor < 0 || cursor >= len(kv.data) {
		return 0, false
	}
	base, n, ok := readCompactUvarint(kv.data[cursor:])
	if !ok || cursor+n >= len(kv.data) {
		return 0, false
	}
	lengthWidth := int(kv.data[cursor+n])
	rowsInBlock := rowEnd - rowStart
	lengthBytes := (rowsInBlock*lengthWidth + 7) / 8
	headerEnd := cursor + n + 1
	if lengthBytes > len(kv.data)-headerEnd {
		return 0, false
	}
	lengthBit := headerEnd * 8
	dataBit := (headerEnd + lengthBytes) * 8

	// Fast path: constant middle length inside block -> binary search in <= 4 probes.
	if lengthWidth == 0 {
		if base > CommonPrimaryLeafMaxExtentBytes {
			return 0, false
		}
		middleLen := int(base)
		strideBits := middleLen * symWidth
		lo, hi := 1, rowsInBlock
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			cmp, valid := cmpAt(dataBit+mid*strideBits, middleLen)
			if !valid {
				return 0, false
			}
			if cmp == 0 {
				return rowStart + mid, true
			}
			if cmp < 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return 0, false
	}

	// Variable middle length inside block: skip row 0's bits, then compare linearly.
	len0 := uint64(base) + compactReadBits(kv.data, lengthBit, lengthWidth)
	if len0 > CommonPrimaryLeafMaxExtentBytes {
		return 0, false
	}
	lengthBit += lengthWidth
	bitPos := dataBit + int(len0)*symWidth
	for offset := 1; offset < rowsInBlock; offset++ {
		length := uint64(base) + compactReadBits(kv.data, lengthBit, lengthWidth)
		lengthBit += lengthWidth
		if length > CommonPrimaryLeafMaxExtentBytes {
			return 0, false
		}
		cmp, valid := cmpAt(bitPos, int(length))
		if !valid {
			return 0, false
		}
		if cmp == 0 {
			return rowStart + offset, true
		}
		if cmp > 0 {
			return 0, false
		}
		bitPos += int(length) * symWidth
	}
	return 0, false
}

func (v *CompactPrimaryStripeView) findRestartKey(key []byte) (int, bool) {
	numBlocks := (v.rows + compactStreamRestart - 1) / compactStreamRestart
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	loBlock, hiBlock := 0, numBlocks
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		row := midBlock * compactStreamRestart
		candidate, ok := v.key.appendValue(scratch[:0], row)
		if !ok {
			return 0, false
		}
		cmp := bytes.Compare(candidate, key)
		if cmp == 0 {
			return row, true
		}
		if cmp < 0 {
			loBlock = midBlock + 1
		} else {
			hiBlock = midBlock
		}
	}
	if loBlock == 0 {
		return 0, false
	}
	rowStart := (loBlock - 1) * compactStreamRestart
	rowEnd := min(rowStart+compactStreamRestart, v.rows)
	if rowStart+1 >= rowEnd {
		return 0, false
	}
	state := compactStreamSequentialState{next: -1}
	state.seek(&v.key, rowStart+1)
	for row := rowStart + 1; row < rowEnd; row++ {
		candidate, ok := state.appendValue(scratch[:0], &v.key, row)
		if !ok {
			return 0, false
		}
		cmp := bytes.Compare(candidate, key)
		if cmp == 0 {
			return row, true
		}
		if cmp > 0 {
			return 0, false
		}
	}
	return 0, false
}

func (v *CompactPrimaryStripeView) CountDictionaryHoleEqual(
	holes []int,
	needle []byte,
) (matched int, ok bool) {
	if v == nil || v.hasUnion || len(v.overflow) != 0 || len(holes) != v.shapeCount {
		return 0, false
	}
	for shape, hole := range holes {
		if hole == UnifiedHoleAbsent {
			continue
		}
		entry, found := v.shapeEntry(shape)
		if !found || hole < 0 || hole >= entry.template.holes {
			return 0, false
		}
		streamRaw := entry.streamRaw
		for at := 0; at <= hole; at++ {
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return 0, false
			}
			if at == hole {
				count, supported := stream.countDictionaryEqual(needle)
				if !supported {
					return 0, false
				}
				matched += count
				break
			}
			streamRaw = streamRaw[stream.encoded:]
		}
	}
	return matched, true
}

// CountResolvedDictionaryEqual evaluates one scalar equality directly over
// dictionary streams after resolving the path once per shape. It returns
// ok=false when any present shape needs a non-dictionary comparison.
func (v *CompactPrimaryStripeView) CountResolvedDictionaryEqual(
	resolver *UnifiedHoleResolver,
	needle []byte,
) (matched int, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return 0, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, found := v.shapeEntry(shape)
		if !found {
			return 0, false
		}
		hole := resolver.resolveCompactTemplate(entry.template)
		if hole == UnifiedHoleAbsent {
			continue
		}
		if hole < 0 || hole >= entry.template.holes {
			return 0, false
		}
		streamRaw := entry.streamRaw
		for at := 0; at <= hole; at++ {
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return 0, false
			}
			if at == hole {
				count, supported := stream.countDictionaryEqual(needle)
				if !supported {
					return 0, false
				}
				matched += count
				break
			}
			streamRaw = streamRaw[stream.encoded:]
		}
	}
	return matched, true
}

// CountResolvedSpellingEqual evaluates exact canonical-spelling equality over
// every compact scalar codec. scratch carries front-coded reconstruction state
// across shapes and scans; it is returned even when ok=false.
func (v *CompactPrimaryStripeView) CountResolvedSpellingEqual(
	resolver *UnifiedHoleResolver,
	needle, scratch []byte,
) (matched int, out []byte, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return 0, scratch, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, found := v.shapeEntry(shape)
		if !found {
			return 0, scratch, false
		}
		hole := resolver.resolveCompactTemplate(entry.template)
		if hole == UnifiedHoleAbsent {
			continue
		}
		if hole < 0 || hole >= entry.template.holes {
			return 0, scratch, false
		}
		streamRaw := entry.streamRaw
		for at := 0; at <= hole; at++ {
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return 0, scratch, false
			}
			if at == hole {
				var count int
				if stream.kind == compactStreamRankAffine {
					count, ok = v.rankAffineShapeSpelling(stream, shape, needle), true
				} else {
					count, scratch, ok = stream.countSpellingEqual(needle, scratch)
				}
				if !ok {
					return 0, scratch, false
				}
				matched += count
				break
			}
			streamRaw = streamRaw[stream.encoded:]
		}
	}
	return matched, scratch, true
}

// CountResolvedIntegerEqual evaluates exact integer equality directly over
// FOR or delta streams after resolving the path once per shape. The stream
// counters consume all encoded rows; no posting list or pruning metadata is
// consulted. ok=false asks the caller to use the general scalar path.
func (v *CompactPrimaryStripeView) CountResolvedIntegerEqual(
	resolver *UnifiedHoleResolver,
	needle int64,
) (matched int, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return 0, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, found := v.shapeEntry(shape)
		if !found {
			return 0, false
		}
		hole := resolver.resolveCompactTemplate(entry.template)
		if hole == UnifiedHoleAbsent {
			continue
		}
		if hole < 0 || hole >= entry.template.holes {
			return 0, false
		}
		streamRaw := entry.streamRaw
		for at := 0; at <= hole; at++ {
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return 0, false
			}
			if at == hole {
				var count int
				var supported bool
				if stream.kind == compactStreamRankAffine {
					count = v.rankAffineShapeEqual(stream, shape, needle)
					supported = stream.rankAffineIsNumber()
				} else {
					count, supported = stream.countIntegerEqual(needle)
				}
				if !supported {
					return 0, false
				}
				matched += count
				break
			}
			streamRaw = streamRaw[stream.encoded:]
		}
	}
	return matched, true
}

// CountResolvedIntegerOrdered evaluates one exact signed-integer ordering
// over eligible compact streams, including RankAffine, FOR, and validated
// bare PrefixInt, after resolving the path once per shape. It is all-or-nothing
// at stripe granularity: an overflow bitmap, malformed stream, absent target
// container, or unsupported target returns ok=false and discards any local
// count so the caller can run the authoritative generic executor.
func (v *CompactPrimaryStripeView) CountResolvedIntegerOrdered(
	resolver *UnifiedHoleResolver,
	needle int64,
	op UnifiedIntegerOrder,
) (matched int, ok bool) {
	return v.countResolvedIntegerOrdered(resolver, needle, op, true)
}

func (v *CompactPrimaryStripeView) countResolvedIntegerOrdered(
	resolver *UnifiedHoleResolver,
	needle int64,
	op UnifiedIntegerOrder,
	allowPrefix bool,
) (matched int, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || !validUnifiedIntegerOrder(op) ||
		len(v.overflow) != 0 {
		return 0, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, found := v.shapeEntry(shape)
		if !found {
			return 0, false
		}
		hole := resolver.resolveCompactTemplate(entry.template)
		if hole == UnifiedHoleAbsent {
			continue
		}
		if hole < 0 || hole >= entry.template.holes {
			return 0, false
		}
		streamRaw := entry.streamRaw
		for at := 0; at <= hole; at++ {
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return 0, false
			}
			if at == hole {
				var count int
				var supported bool
				if stream.kind == compactStreamRankAffine {
					count, supported = v.rankAffineShapeOrdered(stream, shape, needle, op)
				} else if stream.kind == compactStreamFOR ||
					(stream.kind == compactStreamPrefixInt && allowPrefix) {
					count, supported = stream.countIntegerOrdered(needle, op)
				}
				if !supported {
					return 0, false
				}
				matched += count
				break
			}
			streamRaw = streamRaw[stream.encoded:]
		}
	}
	return matched, true
}

// CountResolvedIntegerInterval evaluates one normalized signed interval over
// every resolved compact target stream. It is all-or-nothing at stripe
// granularity: overflow, malformed data, a container target, or an unsupported
// target discards the local count and asks the caller to use the generic path.
func (v *CompactPrimaryStripeView) CountResolvedIntegerInterval(
	resolver *UnifiedHoleResolver,
	interval UnifiedIntegerInterval,
) (matched int, ok bool) {
	return v.countResolvedIntegerInterval(resolver, interval, true)
}

func (v *CompactPrimaryStripeView) countResolvedIntegerInterval(
	resolver *UnifiedHoleResolver,
	interval UnifiedIntegerInterval,
	allowPrefix bool,
) (matched int, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return 0, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, found := v.shapeEntry(shape)
		if !found {
			return 0, false
		}
		hole := resolver.resolveCompactTemplate(entry.template)
		if hole == UnifiedHoleAbsent {
			continue
		}
		if hole < 0 || hole >= entry.template.holes {
			return 0, false
		}
		streamRaw := entry.streamRaw
		for at := 0; at <= hole; at++ {
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return 0, false
			}
			if at == hole {
				var count int
				var supported bool
				if stream.kind == compactStreamRankAffine {
					count, supported = v.rankAffineShapeInterval(stream, shape, interval)
				} else if stream.kind == compactStreamFOR ||
					(stream.kind == compactStreamPrefixInt && allowPrefix) {
					count, supported = stream.countIntegerInterval(interval)
				}
				if !supported {
					return 0, false
				}
				matched += count
				break
			}
			streamRaw = streamRaw[stream.encoded:]
		}
	}
	return matched, true
}

// CountResolvedIntegerExtrema reduces one resolved path over eligible compact
// streams, including RankAffine, FOR, and validated bare PrefixInt. It
// resolves the path once per shape and validates the complete target stream
// before publishing any result. Overflow rows, malformed geometry,
// unsupported targets, width-64 lanes, and signed-wrapping FOR spans therefore
// decline the complete stripe atomically.
func (v *CompactPrimaryStripeView) CountResolvedIntegerExtrema(
	resolver *UnifiedHoleResolver,
) (result UnifiedIntegerExtremaResult, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return UnifiedIntegerExtremaResult{}, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, found := v.shapeEntry(shape)
		if !found {
			return UnifiedIntegerExtremaResult{}, false
		}
		hole := resolver.resolveCompactTemplate(entry.template)
		if hole == UnifiedHoleAbsent {
			continue
		}
		if hole < 0 || hole >= entry.template.holes {
			return UnifiedIntegerExtremaResult{}, false
		}
		streamRaw := entry.streamRaw
		for at := 0; at <= hole; at++ {
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return UnifiedIntegerExtremaResult{}, false
			}
			if at == hole {
				var minimum, maximum int64
				var streamFound, supported bool
				if stream.kind == compactStreamRankAffine {
					minimum, maximum, streamFound, supported = v.rankAffineShapeExtrema(stream, shape)
				} else if stream.kind == compactStreamFOR || stream.kind == compactStreamPrefixInt {
					minimum, maximum, streamFound, supported = stream.countIntegerExtrema()
				}
				if !supported {
					return UnifiedIntegerExtremaResult{}, false
				}
				if streamFound {
					if !result.Found || minimum < result.Min {
						result.Min = minimum
					}
					if !result.Found || maximum > result.Max {
						result.Max = maximum
					}
					result.Found = true
				}
				break
			}
			streamRaw = streamRaw[stream.encoded:]
		}
	}
	return result, true
}

// CountResolvedNumberEqual evaluates exact JSON decimal equality over compact
// numeric streams. scratch and ids are caller-owned reusable workspaces and
// are returned on every path so the warmed query remains allocation-free.
func (v *CompactPrimaryStripeView) CountResolvedNumberEqual(
	resolver *UnifiedHoleResolver,
	needle []byte,
	needleInt int64,
	needleIsInt bool,
	scratch []byte,
	ids []uint64,
) (matched int, out []byte, outIDs []uint64, ok bool) {
	if v == nil || v.hasUnion || resolver == nil || len(v.overflow) != 0 {
		return 0, scratch, ids, false
	}
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, found := v.shapeEntry(shape)
		if !found {
			return 0, scratch, ids, false
		}
		hole := resolver.resolveCompactTemplate(entry.template)
		if hole == UnifiedHoleAbsent {
			continue
		}
		if hole < 0 || hole >= entry.template.holes {
			return 0, scratch, ids, false
		}
		streamRaw := entry.streamRaw
		for at := 0; at <= hole; at++ {
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return 0, scratch, ids, false
			}
			if at == hole {
				var count int
				if stream.kind == compactStreamRankAffine {
					ok = stream.rankAffineIsNumber()
					if needleIsInt {
						count = v.rankAffineShapeEqual(stream, shape, needleInt)
					}
				} else {
					count, scratch, ids, ok = stream.countNumberEqual(
						needle, needleInt, needleIsInt, scratch, ids,
					)
				}
				if !ok {
					return 0, scratch, ids, false
				}
				matched += count
				break
			}
			streamRaw = streamRaw[stream.encoded:]
		}
	}
	return matched, scratch, ids, true
}

// AppendResolvedHole appends one scalar hole without reconstructing the rest
// of the document. supported=false asks the caller to take its container path.
func (v *CompactPrimaryStripeView) AppendResolvedHole(
	dst []byte,
	row int,
	resolver *UnifiedHoleResolver,
) (out []byte, found, supported bool) {
	if v == nil || resolver == nil || row < 0 || row >= v.rows {
		return dst, false, false
	}
	shape := v.rowShape(row)
	entry, ok := v.shapeEntry(shape)
	if !ok {
		return dst, false, false
	}
	hole := resolver.resolveCompactTemplate(entry.template)
	if hole == UnifiedHoleAbsent {
		return dst, false, true
	}
	if hole < 0 || hole >= entry.template.holes {
		return dst, false, false
	}
	ordinal := v.shapeOrdinal(row, shape)
	streamRaw := entry.streamRaw
	for at := 0; at <= hole; at++ {
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return dst, false, false
		}
		if at == hole {
			out, ok = stream.appendValue(dst, stream.shapeCoordinate(row, ordinal))
			return out, ok, ok
		}
		streamRaw = streamRaw[stream.encoded:]
	}
	return dst, false, false
}

// CompactScalarColumn reads the scalar at one path from every row of a leaf.
type CompactScalarColumn struct {
	stream compactStreamView
	refs   *CompactColumnRefs // of a stream coded against another column
	absent bool
}

// CompactColumnRefs holds the columns of a leaf that others are coded against.
type CompactColumnRefs struct {
	streams [vccMaxRefHoles]compactStreamView
	count   int
}

// OpenScalarColumn prepares the column at the resolver's path. It reports false
// when the rows differ in shape, keep values elsewhere or have more than a
// scalar at the path; their documents must then be read. The column uses refs,
// which only columns of the same leaf may share.
func (v *CompactPrimaryStripeView) OpenScalarColumn(
	resolver *UnifiedHoleResolver, refs *CompactColumnRefs,
) (column CompactScalarColumn, ok bool) {
	if v == nil || v.hasUnion || v.shapeCount != 1 || len(v.overflow) != 0 {
		return column, false
	}
	entry, ok := v.shapeEntry(0)
	if !ok {
		return column, false
	}
	hole := resolver.resolveCompactTemplate(entry.template)
	if hole == UnifiedHoleAbsent {
		return CompactScalarColumn{absent: true}, true
	}
	if hole < 0 || hole >= entry.template.holes {
		return column, false
	}
	streamRaw := entry.streamRaw
	for at := 0; ; at++ {
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return column, false
		}
		if at == hole {
			column.stream = stream
			if stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD {
				column.refs = refs
				return column, loadVCC1RefStreams(entry, v.rows, &refs.streams, &refs.count)
			}
			return column, true
		}
		streamRaw = streamRaw[stream.encoded:]
	}
}

// Absent reports that no row has a value.
func (c *CompactScalarColumn) Absent() bool { return c.absent }

// AppendValue appends the JSON of a row's value to dst.
func (c *CompactScalarColumn) AppendValue(dst []byte, row int) ([]byte, bool) {
	if c.refs == nil {
		return c.stream.appendValue(dst, row)
	}
	if c.stream.kind == compactStreamCrossFD {
		id, ok := decodeCrossFDValueIDAt(&c.stream, &c.refs.streams, c.refs.count, row)
		if !ok {
			return dst, false
		}
		value, ok := c.stream.dictionaryEntry(id)
		return append(dst, value...), ok
	}
	value, isDate, ok := decodeCrossDeltaValueAt(&c.stream, &c.refs.streams, c.refs.count, row)
	if !ok {
		return dst, false
	}
	if isDate {
		return appendCompactDate(dst, int32(value)), true
	}
	return AppendCanonicalInt(dst, value), true
}

func (v *CompactPrimaryStripeView) ResolveHoles(
	dst []int,
	resolver *UnifiedHoleResolver,
) ([]int, bool) {
	if v == nil || v.hasUnion || resolver == nil {
		return dst, false
	}
	mark := len(dst)
	for shape := 0; shape < v.shapeCount; shape++ {
		entry, ok := v.shapeEntry(shape)
		if !ok {
			return dst[:mark], false
		}
		dst = append(dst, resolver.resolveCompactTemplate(entry.template))
	}
	return dst, true
}
