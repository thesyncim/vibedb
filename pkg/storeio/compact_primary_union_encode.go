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
	core        compactprimary.UnionScratch
	payload     []byte
	eligible    []bool
	shapeRemap  []int32
	shapeCounts []int
	counts      []uint16
	shapeEnds   []uint16
	shapeOrder  []uint16
	shapeCodes  []byte
	members     []compactprimary.UnionMember
	unionDocs   [][]byte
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
	if dict != nil {
		if tplID, ok := dict.LookupTemplate(payload[templateStart:]); ok {
			payload = payload[:templateStart]
			payload[entryStart+6] = dictFlag
			payload = binary.LittleEndian.AppendUint16(payload, tplID)
			*hasTableDict = true
		}
	}
	return payload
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
	u.unionDocs = u.unionDocs[:0]
	for row := range rowCount {
		if shape := int(builder.planner.Rows[row].Shape); shape >= 0 && u.eligible[shape] {
			u.unionDocs = append(u.unionDocs, builder.canonicalOf(row))
		}
	}
	return len(u.unionDocs) >= 2 && eligibleShapes >= 2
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

	u.shapeRemap = slices.Grow(u.shapeRemap[:0], shapeCount)[:shapeCount]
	unionOutShape := -1
	outShapeCount := 0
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

	shapeWidth := compactShapeWidth(outShapeCount, hasOverflow)
	shapeCodeBytes := packedBytes(rowCount, shapeWidth)
	restarts := (rowCount + compactStreamRestart - 1) / compactStreamRestart
	rankBytes := restarts * outShapeCount * 2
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
	u.payload = slices.Grow(u.payload[:0], headerBytes+len(standardPayload))[:headerBytes]
	clear(u.payload)
	payload := u.payload
	copy(payload, compactPrimaryMagic)
	binary.LittleEndian.PutUint32(payload[4:], uint32(rowCount))
	binary.LittleEndian.PutUint16(payload[8:], uint16(outShapeCount))
	payload[10] = byte(shapeWidth)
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
	hasStructural := false
	hasTableDict := false
	for out := range outShapeCount {
		if out == unionOutShape {
			var unionFlags uint8
			var err error
			payload, unionFlags, err = u.core.EncodeUnionObjects(payload, u.unionDocs, dict.rawTableDict())
			if err != nil {
				u.payload = payload
				if errors.Is(err, compactprimary.ErrInvalidWrite) ||
					errors.Is(err, compactprimary.ErrFull) ||
					errors.Is(err, compactstream.ErrFull) {
					return standardPayload, false, nil
				}
				return standardPayload, false, err
			}
			hasStructural = hasStructural || unionFlags&compactprimary.FlagHasStructural != 0
			hasTableDict = hasTableDict || unionFlags&compactprimary.FlagHasTableDict != 0
			if len(payload)+len(stdTail) >= len(standardPayload) {
				u.payload = payload
				return standardPayload, false, nil
			}
			binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes+out*4:], uint32(len(payload)-shapeDataStart))
			continue
		}
		srcShape := -1
		for s := range shapeCount {
			if !u.eligible[s] && int(u.shapeRemap[s]) == out {
				srcShape = s
				break
			}
		}
		if srcShape < 0 {
			return standardPayload, false, fmt.Errorf("%w: union remap source", ErrInvalidWrite)
		}
		shapeStart := uint16(0)
		if out != 0 {
			shapeStart = u.shapeEnds[out-1]
		}
		shapeRows := u.shapeOrder[shapeStart:u.shapeEnds[out]]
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
			var ok bool
			var err error
			payload, ok, err = appendEncodedUnionStream(payload, scratch.stream.encodeShape(scratch.streamValues, shapeRows, rowCount), &hasStructural, &hasTableDict)
			if err != nil || !ok {
				u.payload = payload
				return standardPayload, false, err
			}
		}
		binary.LittleEndian.PutUint32(payload[entryStart+12:], uint32(len(payload)-streamsStart))
		binary.LittleEndian.PutUint32(payload[compactPrimaryHeaderBytes+out*4:], uint32(len(payload)-shapeDataStart))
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
