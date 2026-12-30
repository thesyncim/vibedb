package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/compactstream"
)

type unionMember struct {
	keyStart, keyEnd uint32
	valStart, valEnd uint32
}

type compactPrimaryUnionScratch struct {
	core           compactprimary.UnionScratch
	payload        []byte
	eligible       []bool
	shapeRemap     []int32
	shapeCounts    []int
	counts         []uint16
	shapeEnds      []uint16
	shapeOrder     []uint16
	shapeCodes     []byte
	members        []compactprimary.UnionMember
	unionDocs      [][]byte
	bulkKeyBlock   []byte
	bulkFSSTHints  [][]byte
	bulkSkipFSST   [4]uint64
	bulkSkipDict   [4]uint64
	fastKeyBlock   []byte
	fastKeyArena   []byte
	fastQuotedKeys [][]byte
	fastColVals    [][]byte
	fastAlways     []byte
}

func appendEncodedUnionStream(
	payload []byte, stream compactStreamEncoding,
	hasStructural, hasTableDict *bool,
) ([]byte, bool, error) {
	*hasStructural = *hasStructural || stream.kind == compactStreamStructural
	*hasTableDict = *hasTableDict || stream.kind == compactStreamDictFSST
	payload, err := stream.appendBinary(payload)
	if err == ErrCommonPrimaryLeafFull {
		return payload, false, nil
	}
	if err != nil {
		return payload, false, err
	}
	return payload, true, nil
}

func maybeCompactDictTemplate(
	payload []byte, entryStart, templateStart int, dictFlag byte,
	dict *TableDict, hasTableDict *bool,
) []byte {
	return compactprimary.MaybeDictTemplate(payload, entryStart, templateStart, dictFlag, dict.rawTableDict(), hasTableDict)
}

func (u *compactPrimaryUnionScratch) collectEligibleDocs(
	rowCount, shapeCount int,
	builder *UnifiedPrimaryLeafBuilder,
) bool {
	u.eligible = slices.Grow(u.eligible[:0], shapeCount)[:shapeCount]
	clear(u.eligible)
	u.shapeCounts = slices.Grow(u.shapeCounts[:0], shapeCount)[:shapeCount]
	clear(u.shapeCounts)
	singletonShapes := 0
	for row := range rowCount {
		if builder.planner.Rows[row].Length == math.MaxInt32 {
			// Merge rows store value spans rather than whole canonical documents.
			return false
		}
		if s := int(builder.planner.Rows[row].Shape); s >= 0 && s < shapeCount {
			u.shapeCounts[s]++
		}
	}
	eligibleShapes := 0
	for s := range shapeCount {
		firstRow := builder.planner.Shapes[s].FirstRow
		if firstRow < 0 || firstRow >= rowCount {
			continue
		}
		if _, ov := builder.overflowAt(firstRow); ov {
			continue
		}
		canonical := builder.canonicalOf(firstRow)
		if len(canonical) >= 2 && canonical[0] == '{' && canonical[len(canonical)-1] == '}' {
			u.eligible[s] = true
			eligibleShapes++
			if u.shapeCounts[s] == 1 {
				singletonShapes++
			}
		}
	}
	// Keep standard VCS1 for dense multi-shape leaves; engage union templates
	// when a leaf has genuine shape sparsity (>= 4 singleton object shapes).
	if eligibleShapes < 2 || singletonShapes < 4 {
		return false
	}
	if !builder.planner.BulkCanonical {
		for row := range rowCount {
			shape := int(builder.planner.Rows[row].Shape)
			if shape < 0 || !u.eligible[shape] {
				continue
			}
			var memOK bool
			u.members, memOK = compactprimary.ScanCanonicalObjectMembers(builder.canonicalOf(row), u.members[:0])
			if !memOK {
				u.eligible[shape] = false
				eligibleShapes--
				if eligibleShapes < 2 {
					return false
				}
			}
		}
	}
	u.unionDocs = u.unionDocs[:0]
	for row := range rowCount {
		if shape := int(builder.planner.Rows[row].Shape); shape >= 0 && u.eligible[shape] {
			u.unionDocs = append(u.unionDocs, builder.canonicalOf(row))
		}
	}
	return len(u.unionDocs) >= 2 && eligibleShapes >= 2
}

func (u *compactPrimaryUnionScratch) prepareUnionRemap(
	rowCount, shapeCount int,
	hasOverflow bool,
	builder *UnifiedPrimaryLeafBuilder,
) (unionOutShape, outShapeCount, shapeWidth, shapeCodeBytes, restarts, rankBytes int) {
	u.shapeRemap = slices.Grow(u.shapeRemap[:0], shapeCount)[:shapeCount]
	unionOutShape = -1
	for s := range shapeCount {
		if u.eligible[s] {
			if unionOutShape < 0 {
				unionOutShape = outShapeCount
				outShapeCount++
			}
			u.shapeRemap[s] = int32(unionOutShape)
		} else {
			u.shapeRemap[s] = int32(outShapeCount)
			outShapeCount++
		}
	}
	shapeWidth = compactShapeWidth(outShapeCount, hasOverflow)
	shapeCodeBytes = packedBytes(rowCount, shapeWidth)
	restarts = (rowCount + compactStreamRestart - 1) / compactStreamRestart
	rankBytes = restarts * outShapeCount * 2
	u.counts, u.shapeEnds, u.shapeOrder, u.shapeCodes = packShapeCodesAndOrder(
		u.counts, u.shapeEnds, u.shapeOrder, u.shapeCodes,
		rowCount, outShapeCount, shapeWidth,
		func(row int) int {
			if s := int(builder.planner.Rows[row].Shape); s >= 0 {
				return int(u.shapeRemap[s])
			}
			return -1
		},
	)
	return
}

func appendUnionShapeSection(
	payload []byte,
	u *compactPrimaryUnionScratch,
	scratch *compactPrimaryBuildScratch,
	rowCount, shapeCount, outShapeCount, unionOutShape, maxBytes int,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) (out []byte, hasStructural, hasTableDict, ok bool, err error) {
	for outIdx := range outShapeCount {
		if outIdx == unionOutShape {
			var unionFlags uint8
			payload, unionFlags, err = u.core.EncodeUnionObjects(payload, u.unionDocs, dict.rawTableDict())
			if err != nil {
				u.payload = payload
				if errors.Is(err, compactprimary.ErrInvalidWrite) ||
					errors.Is(err, compactprimary.ErrFull) ||
					errors.Is(err, compactstream.ErrFull) {
					return payload, false, false, false, nil
				}
				return payload, false, false, false, err
			}
			hasStructural = hasStructural || unionFlags&compactprimary.FlagHasStructural != 0
			hasTableDict = hasTableDict || unionFlags&compactprimary.FlagHasTableDict != 0
			if maxBytes > 0 && len(payload) >= maxBytes {
				u.payload = payload
				return payload, false, false, false, nil
			}
			binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes+outIdx*4:], uint32(len(payload)))
			continue
		}
		shapeStart := uint16(0)
		if outIdx != 0 {
			shapeStart = u.shapeEnds[outIdx-1]
		}
		shapeRows := u.shapeOrder[shapeStart:u.shapeEnds[outIdx]]
		srcShape := -1
		if len(shapeRows) > 0 {
			srcShape = int(builder.planner.Rows[shapeRows[0]].Shape)
		} else {
			for s := range shapeCount {
				if !u.eligible[s] && int(u.shapeRemap[s]) == outIdx {
					srcShape = s
					break
				}
			}
		}
		if srcShape < 0 {
			u.payload = payload
			return payload, false, false, false, fmt.Errorf("%w: union remap source", ErrInvalidWrite)
		}
		entryStart := len(payload)
		payload = appendZeroBytes(payload, compactPrimaryShapeHeader)
		plan := &builder.planner.Shapes[srcShape]
		binary.LittleEndian.PutUint32(payload[entryStart:], uint32(len(shapeRows)))
		binary.LittleEndian.PutUint16(payload[entryStart+4:], uint16(plan.Holes))
		templateStart := len(payload)
		payload = appendCompactPrimaryTemplate(payload, builder, plan)
		payload = maybeCompactDictTemplate(payload, entryStart, templateStart, compactShapeDictTpl, dict, &hasTableDict)
		binary.LittleEndian.PutUint32(payload[entryStart+8:], uint32(len(payload)-templateStart))
		streamsStart := len(payload)
		scratch.streamValues = slices.Grow(scratch.streamValues[:0], len(shapeRows))[:len(shapeRows)]
		for hole := range plan.Holes {
			fillShapeHoleValues(scratch.streamValues, builder, shapeRows, hole)
			var streamOK bool
			payload, streamOK, err = appendEncodedUnionStream(payload, scratch.stream.encodeShape(scratch.streamValues, shapeRows, rowCount), &hasStructural, &hasTableDict)
			if err != nil || !streamOK {
				u.payload = payload
				return payload, false, false, false, err
			}
		}
		binary.LittleEndian.PutUint32(payload[entryStart+12:], uint32(len(payload)-streamsStart))
		binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes+outIdx*4:], uint32(len(payload)))
	}
	return payload, hasStructural, hasTableDict, true, nil
}

func initCompactPrimaryHeader(dst []byte, rowCount, outShapeCount, shapeWidth int) []byte {
	headerBytes := compactPrimaryHeaderBytes + 4*outShapeCount
	dst = slices.Grow(dst[:0], headerBytes)[:headerBytes]
	clear(dst)
	copy(dst, compactPrimaryMagic)
	binary.LittleEndian.PutUint32(dst[4:], uint32(rowCount))
	binary.LittleEndian.PutUint16(dst[8:], uint16(outShapeCount))
	dst[10] = byte(shapeWidth)
	return dst
}

func buildUnionFirstStripePayload(
	rowCount, shapeCount int,
	hasOverflow bool,
	builder *UnifiedPrimaryLeafBuilder,
	dict *TableDict,
) ([]byte, bool, error) {
	scratch := &builder.compact
	prevDict := scratch.stream.tableDict
	scratch.stream.tableDict = dict
	defer func() { scratch.stream.tableDict = prevDict }()
	u := &scratch.union
	if !u.collectEligibleDocs(rowCount, shapeCount, builder) {
		return nil, false, nil
	}
	unionOutShape, outShapeCount, shapeWidth, shapeCodeBytes, restarts, rankBytes :=
		u.prepareUnionRemap(rowCount, shapeCount, hasOverflow, builder)

	scratch.streamValues = slices.Grow(scratch.streamValues[:0], rowCount)[:rowCount]
	keys := scratch.streamValues
	for row := range rowCount {
		keys[row] = builder.keyAt(row)
	}
	payload := initCompactPrimaryHeader(u.payload, rowCount, outShapeCount, shapeWidth)
	flags := byte(compactPrimaryHasUnion)
	if hasOverflow {
		flags |= compactPrimaryHasOverflow
	}
	keyStart := len(payload)
	keyEncoding, kept := builder.keepKeys(keys)
	if !kept {
		keyEncoding = scratch.stream.encodeKeys(keys)
	}
	var err error
	if payload, err = keyEncoding.appendBinary(payload); err != nil {
		u.payload = payload
		return nil, false, err
	}
	slotStart := len(payload)
	var slotsOK bool
	if payload, slotsOK = appendCompactPrimarySlots(payload, rowCount, builder.slotAt); !slotsOK {
		u.payload = payload
		return nil, false, fmt.Errorf("%w: compact stripe duplicate slot", ErrInvalidWrite)
	}
	binary.LittleEndian.PutUint32(payload[12:], uint32(slotStart-keyStart))
	binary.LittleEndian.PutUint32(payload[16:], uint32(shapeCodeBytes))
	binary.LittleEndian.PutUint32(payload[20:], uint32(rankBytes))
	binary.LittleEndian.PutUint32(payload[28:], uint32(len(payload)-slotStart))
	if hasOverflow {
		payload = appendCompactPrimaryOverflow(payload, rowCount, builder.overflowAt)
	}
	payload = append(payload, u.shapeCodes...)
	payload = appendShapeRankTable(payload, u.counts, u.shapeCodes, rowCount, outShapeCount, shapeWidth, restarts)

	shapeDataStart := len(payload)
	var hasStructural, hasTableDict, ok bool
	payload, hasStructural, hasTableDict, ok, err = appendUnionShapeSection(
		payload, u, scratch, rowCount, shapeCount, outShapeCount, unionOutShape, 0, builder, dict,
	)
	if err != nil || !ok {
		return nil, false, err
	}
	for outIdx := range outShapeCount {
		at := compactPrimaryHeaderBytes + outIdx*4
		binary.LittleEndian.PutUint32(payload[at:], binary.LittleEndian.Uint32(payload[at:])-uint32(shapeDataStart))
	}
	binary.LittleEndian.PutUint32(payload[24:], uint32(len(payload)-shapeDataStart))
	summaryStart := len(payload)
	if payload, err = appendPreparedCompactPrimarySummaries(payload, builder, rowCount); err != nil {
		u.payload = payload
		return nil, false, err
	}
	binary.LittleEndian.PutUint16(payload[32:], uint16(len(builder.compactSummaryPointers)))
	binary.LittleEndian.PutUint32(payload[36:], uint32(len(payload)-summaryStart))
	payload, stamped, err := appendCompactPrimaryStamps(payload, builder, rowCount)
	if err != nil {
		u.payload = payload
		return nil, false, err
	}
	if stamped {
		flags |= compactPrimaryHasStamps
	}
	if hasStructural {
		flags |= compactPrimaryHasStructural
	}
	if hasTableDict {
		flags |= compactPrimaryHasTableDict
	}
	payload[11] = flags
	u.payload = payload
	return payload, true, nil
}

// tryBuildUnionStripePayload attempts to merge overlapping top-level JSON
// object shapes into one sparse union shape with dense-only columns and a
// compact presence bitmask. Returns ok=true only when the resulting payload is
// strictly smaller than standardPayload.
func tryBuildUnionStripePayload(
	rowCount, shapeCount, stdShapeCount int,
	hasOverflow bool,
	builder *UnifiedPrimaryLeafBuilder,
	standardPayload []byte,
	dict *TableDict,
) ([]byte, bool, error) {
	scratch := &builder.compact
	prevDict := scratch.stream.tableDict
	scratch.stream.tableDict = dict
	defer func() { scratch.stream.tableDict = prevDict }()
	u := &scratch.union
	if !u.collectEligibleDocs(rowCount, shapeCount, builder) {
		return standardPayload, false, nil
	}
	unionOutShape, outShapeCount, shapeWidth, shapeCodeBytes, restarts, rankBytes :=
		u.prepareUnionRemap(rowCount, shapeCount, hasOverflow, builder)

	stdHeaderSize := compactPrimaryHeaderBytes + 4*stdShapeCount
	stdKeyBytes := int(binary.LittleEndian.Uint32(standardPayload[12:]))
	stdSlotBytes := int(binary.LittleEndian.Uint32(standardPayload[28:]))
	stdShapeCodeBytes := int(binary.LittleEndian.Uint32(standardPayload[16:]))
	stdRankBytes := int(binary.LittleEndian.Uint32(standardPayload[20:]))
	stdShapeBytes := int(binary.LittleEndian.Uint32(standardPayload[24:]))
	stdSummaryCount := int(binary.LittleEndian.Uint16(standardPayload[32:]))
	stdSummaryBytes := int(binary.LittleEndian.Uint32(standardPayload[36:]))
	stdOverflowStart := stdHeaderSize + stdKeyBytes + stdSlotBytes
	stdOverflowBytes := 0
	if hasOverflow {
		bmBytes := (rowCount + 7) / 8
		ovCount := 0
		for _, b := range standardPayload[stdOverflowStart : stdOverflowStart+bmBytes] {
			ovCount += bits.OnesCount8(b)
		}
		stdOverflowBytes = bmBytes + ovCount*PageRefSize
	}
	stdTail := standardPayload[stdOverflowStart+stdOverflowBytes+stdShapeCodeBytes+stdRankBytes+stdShapeBytes:]

	headerBytes := compactPrimaryHeaderBytes + 4*outShapeCount
	payload := initCompactPrimaryHeader(
		slices.Grow(u.payload[:0], headerBytes+len(standardPayload)),
		rowCount, outShapeCount, shapeWidth,
	)
	payload[11] = (standardPayload[11] &^ (compactPrimaryHasStructural | compactPrimaryHasTableDict)) | compactPrimaryHasUnion
	binary.LittleEndian.PutUint32(payload[12:], uint32(stdKeyBytes))
	binary.LittleEndian.PutUint32(payload[16:], uint32(shapeCodeBytes))
	binary.LittleEndian.PutUint32(payload[20:], uint32(rankBytes))
	binary.LittleEndian.PutUint32(payload[28:], uint32(stdSlotBytes))
	binary.LittleEndian.PutUint16(payload[32:], uint16(stdSummaryCount))
	binary.LittleEndian.PutUint32(payload[36:], uint32(stdSummaryBytes))
	payload = append(payload, standardPayload[stdHeaderSize:stdOverflowStart+stdOverflowBytes]...)
	payload = append(payload, u.shapeCodes...)
	payload = appendShapeRankTable(payload, u.counts, u.shapeCodes, rowCount, outShapeCount, shapeWidth, restarts)

	shapeDataStart := len(payload)
	var hasStructural, hasTableDict, ok bool
	var err error
	payload, hasStructural, hasTableDict, ok, err = appendUnionShapeSection(
		payload, u, scratch, rowCount, shapeCount, outShapeCount, unionOutShape, len(standardPayload)-len(stdTail), builder, dict,
	)
	if err != nil || !ok {
		return standardPayload, false, err
	}
	for outIdx := range outShapeCount {
		at := compactPrimaryHeaderBytes + outIdx*4
		binary.LittleEndian.PutUint32(payload[at:], binary.LittleEndian.Uint32(payload[at:])-uint32(shapeDataStart))
	}
	if hasStructural {
		payload[11] |= compactPrimaryHasStructural
	}
	if hasTableDict {
		payload[11] |= compactPrimaryHasTableDict
	}
	binary.LittleEndian.PutUint32(payload[24:], uint32(len(payload)-shapeDataStart))
	payload = append(payload, stdTail...)
	u.payload = payload
	if len(payload) >= len(standardPayload) {
		return standardPayload, false, nil
	}
	return payload, true, nil
}

func appendCompactPrimaryOverflow(payload []byte, rowCount int, overflowAt func(int) (PageRef, bool)) []byte {
	bitmapBytes := (rowCount + 7) / 8
	bitmapStart := len(payload)
	payload = slices.Grow(payload, bitmapBytes)[:bitmapStart+bitmapBytes]
	bitmap := payload[bitmapStart : bitmapStart+bitmapBytes]
	clear(bitmap)
	for row := range rowCount {
		if _, overflow := overflowAt(row); overflow {
			bitmap[row>>3] |= byte(1) << uint(row&7)
		}
	}
	for row := range rowCount {
		if ref, overflow := overflowAt(row); overflow {
			start := len(payload)
			payload = appendZeroBytes(payload, PageRefSize)
			encodePageRef(payload[start:], ref)
		}
	}
	return payload
}

func appendCompactPrimarySlots(payload []byte, count int, slotAt func(int) uint8) ([]byte, bool) {
	if count > CommonPrimaryLeafWideSlots {
		return payload, true
	}
	anyNonZero, writeSlots := false, false
	for row := range count {
		slot := slotAt(row)
		if slot != 0 {
			anyNonZero = true
		}
		if slot != uint8(row) {
			writeSlots = true
		}
		if anyNonZero && writeSlots {
			break
		}
	}
	if !anyNonZero || !writeSlots {
		return payload, true
	}
	var used [4]uint64
	for row := range count {
		slot := slotAt(row)
		bit := uint64(1) << uint(slot&63)
		if used[slot>>6]&bit != 0 {
			return payload, false
		}
		used[slot>>6] |= bit
		payload = append(payload, slot)
	}
	return payload, true
}
