package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/compactstream"
	"github.com/thesyncim/vibecodec/primaryleaf"
	"github.com/thesyncim/vibecodec/templatepage"
)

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
	if v == nil || v.hasUnion || len(key) == 0 || !canonical.Valid() ||
		len(canonical.Bytes()) == 0 {
		return CommonPrimaryUnifiedScalarPatch{}, out, false, nil
	}
	rank, found := v.FindKey(key)
	if !found {
		return CommonPrimaryUnifiedScalarPatch{}, out, false, nil
	}
	return v.PatchStableCanonicalReplacementScalarPatchAtRank(rank, slot, canonical, out)
}

type compactSingleHoleStatus uint8

const (
	singleHoleDeclined compactSingleHoleStatus = iota
	singleHoleUnchanged
	singleHoleChanged
)

func (v *CompactPrimaryStripeView) matchCompactSingleHole(
	rank, shape, ordinal int,
	entry compactPrimaryShapeView,
	canonical CanonicalSpanIndex,
	scratch []byte,
	scalarOnly bool,
) (
	status compactSingleHoleStatus,
	changedHole int,
	changedValue []byte,
	oldLen int,
	spanStart uint32,
	out []byte,
	err error,
) {
	out = scratch[:0]
	spans := canonical.Spans()
	canonBytes := canonical.Bytes()
	if len(spans) != entry.template.holes {
		return singleHoleDeclined, -1, nil, 0, 0, out, nil
	}
	previousCanonical, previousStatic := uint32(0), uint32(0)
	streamRaw := entry.streamRaw
	changedHole = -1
	hasVCC1Flag := v.payload[11]&compactPrimaryHasVCC1 != 0
	var refInt [vccMaxRefHoles]int64
	var refDict [vccMaxRefHoles]uint32
	var refIntMask, refDictMask uint16
	for hole := 0; hole < entry.template.holes; hole++ {
		staticEnd := binary.LittleEndian.Uint32(entry.template.ends[hole*4:])
		span := spans[hole]
		if staticEnd < previousStatic || span.Start < previousCanonical ||
			span.End < span.Start || int(staticEnd) > len(entry.template.static) ||
			int(span.End) > len(canonBytes) ||
			!bytes.Equal(
				entry.template.static[previousStatic:staticEnd],
				canonBytes[previousCanonical:span.Start],
			) {
			return singleHoleDeclined, -1, nil, 0, 0, out, nil
		}
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return singleHoleDeclined, -1, nil, 0, 0, out, fmt.Errorf("%w: compact patch source stream", ErrCommonPrimaryLeafCorrupt)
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
			return singleHoleDeclined, -1, nil, 0, 0, out, fmt.Errorf("%w: compact patch source value", ErrCommonPrimaryLeafCorrupt)
		}
		newValue := canonBytes[span.Start:span.End]
		if !bytes.Equal(out, newValue) {
			if changedHole >= 0 {
				return singleHoleDeclined, -1, nil, 0, 0, out, nil
			}
			if scalarOnly {
				_, oldScalar := unifiedScalarPatchValueClass(out)
				_, newScalar := unifiedScalarPatchValueClass(newValue)
				if !oldScalar || !newScalar || hole > int(^uint16(0)) ||
					int(span.Start) > int(^uint16(0)) || len(out) == 0 ||
					len(out) >= int(commonPrimaryUnifiedScalarPatchValid) ||
					len(newValue) == 0 || len(newValue) > int(^uint8(0)) {
					return singleHoleDeclined, -1, nil, 0, 0, out, nil
				}
			}
			changedHole = hole
			changedValue = newValue
			oldLen = len(out)
			spanStart = span.Start
		}
		streamRaw = streamRaw[stream.encoded:]
		previousCanonical = span.End
		previousStatic = staticEnd
	}
	lastStatic := binary.LittleEndian.Uint32(entry.template.ends[entry.template.holes*4:])
	if lastStatic < previousStatic || int(lastStatic) != len(entry.template.static) ||
		int(previousCanonical) > len(canonBytes) ||
		!bytes.Equal(entry.template.static[previousStatic:lastStatic], canonBytes[previousCanonical:]) {
		return singleHoleDeclined, -1, nil, 0, 0, out, nil
	}
	if changedHole < 0 {
		return singleHoleUnchanged, -1, nil, 0, 0, out, nil
	}
	return singleHoleChanged, changedHole, changedValue, oldLen, spanStart, out, nil
}

func (v *CompactPrimaryStripeView) verifyReplacementSlot(rank int, slot uint8, errOnBadSlot bool) (bool, error) {
	if v.rows > CommonPrimaryLeafWideSlots {
		return true, nil
	}
	admittedSlot, slotOK := v.PostingSlot(rank)
	if !slotOK {
		if errOnBadSlot {
			return false, fmt.Errorf("%w: compact patch posting slot", ErrCommonPrimaryLeafCorrupt)
		}
		return false, nil
	}
	return admittedSlot == slot, nil
}

func hasDuplicateReplacementKey(replacements []CommonPrimaryUnifiedReplacement, index int) bool {
	key := replacements[index].Key
	for previous := 0; previous < index; previous++ {
		if bytes.Equal(replacements[previous].Key, key) {
			return true
		}
	}
	return false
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
	if v == nil || v.hasUnion || rank < 0 || rank >= v.rows || !canonical.Valid() ||
		len(canonical.Bytes()) == 0 || v.IsOverflow(rank) {
		return CommonPrimaryUnifiedScalarPatch{}, out, false, nil
	}
	if slotOK, slotErr := v.verifyReplacementSlot(rank, slot, true); slotErr != nil || !slotOK {
		return CommonPrimaryUnifiedScalarPatch{}, out, false, slotErr
	}
	shape, ordinal := 0, rank
	if v.shapeCount != 1 || len(v.overflow) != 0 {
		shape = v.rowShape(rank)
		ordinal = v.shapeOrdinal(rank, shape)
	}
	entry, entryOK := v.shapeEntry(shape)
	if !entryOK {
		return CommonPrimaryUnifiedScalarPatch{}, out, false,
			fmt.Errorf("%w: compact patch shape entry", ErrCommonPrimaryLeafCorrupt)
	}
	if ordinal < 0 || ordinal >= entry.rows {
		return CommonPrimaryUnifiedScalarPatch{}, out, false,
			fmt.Errorf("%w: compact patch shape ordinal", ErrCommonPrimaryLeafCorrupt)
	}
	status, changedHole, changedValue, oldLen, spanStart, out, matchErr := v.matchCompactSingleHole(
		rank, shape, ordinal, entry, canonical, out, true,
	)
	if matchErr != nil {
		return CommonPrimaryUnifiedScalarPatch{}, out, false, matchErr
	}
	if status == singleHoleDeclined {
		return CommonPrimaryUnifiedScalarPatch{}, out, true, nil
	}
	if status == singleHoleUnchanged {
		return primaryleaf.NewCommonPrimaryUnifiedScalarPatch(0, 0, 0, 0), out, true, nil
	}
	return primaryleaf.NewCommonPrimaryUnifiedScalarPatch(
		uint16(changedHole), uint16(spanStart), uint8(oldLen), uint8(len(changedValue)),
	), out, true, nil
}

func readShapeStreamAt(entry compactPrimaryShapeView, dict *TableDict, hole int, hasVCC1 bool, refs *[vccMaxRefHoles]compactStreamView) (stream compactStreamView, offset int, ok bool) {
	raw := entry.streamRaw
	for at := 0; at <= hole; at++ {
		st, admitted := admittedCompactStreamWithDict(raw, dict)
		if !admitted {
			return compactStreamView{}, 0, false
		}
		if hasVCC1 && at < vccMaxRefHoles {
			refs[at] = st
		}
		if at == hole {
			return st, offset, true
		}
		offset += int(st.encoded)
		raw = raw[st.encoded:]
	}
	return compactStreamView{}, 0, false
}

func appendUniquePatchGroup(groups []compactPrimaryStreamPatch, shape, hole uint16) []compactPrimaryStreamPatch {
	for _, g := range groups {
		if g.shape == shape && g.hole == hole {
			return groups
		}
	}
	return append(groups, compactPrimaryStreamPatch{shape: shape, hole: hole})
}

func (v *CompactPrimaryStripeView) hasUnreplannedVCC1(groups []compactPrimaryStreamPatch) bool {
	rawDict := v.dict.rawTableDict()
	for s := range v.shapeCount {
		se, ok := v.shapeEntry(s)
		if !ok {
			continue
		}
		sr := se.streamRaw
		for h := range se.template.holes {
			st, adm := compactstream.AdmittedWithDict(sr, rawDict)
			if !adm {
				break
			}
			sr = sr[st.Encoded():]
			if st.Kind() != compactStreamCrossDelta && st.Kind() != compactStreamCrossFD {
				continue
			}
			replanned := false
			for _, g := range groups {
				if int(g.shape) == s && int(g.hole) == h {
					replanned = true
					break
				}
			}
			if !replanned {
				return true
			}
		}
	}
	return false
}

func vccCrossMinHdr(kind uint8) int {
	return compactprimary.VCCCrossMinHeader(kind)
}

func compactPatchCorrupt(what string) error {
	return fmt.Errorf("%w: compact patch %s", ErrCommonPrimaryLeafCorrupt, what)
}

func (v *CompactPrimaryStripeView) collectReplacementPatches(
	replacements []CommonPrimaryUnifiedReplacement,
	builder *UnifiedPrimaryLeafBuilder,
) (stampChanged bool, ok bool, err error) {
	patch := &builder.compact
	patch.patchHeap = patch.patchHeap[:0]
	patch.patchMods = patch.patchMods[:0]
	patch.stamp.ranks = patch.stamp.ranks[:0]
	for replacementIndex := range replacements {
		replacement := &replacements[replacementIndex]
		if len(replacement.Key) == 0 || len(replacement.Value) == 0 || hasDuplicateReplacementKey(replacements, replacementIndex) {
			return false, false, nil
		}
		rank, found := v.FindKey(replacement.Key)
		if !found || v.IsOverflow(rank) {
			return false, false, nil
		}
		if slotOK, slotErr := v.verifyReplacementSlot(rank, replacement.Slot, true); slotErr != nil || !slotOK {
			return false, false, slotErr
		}
		// A stripe is stamped as a whole. An unstamped replacement on a
		// stamped stripe, or the reverse, declines to the complete planner,
		// which refuses the mix; it never keeps the old stamp.
		if replacement.Stamp.IsZero() == v.stamped || !replacement.Stamp.Valid() {
			return false, false, nil
		}
		if v.stamped {
			patch.stamp.ranks = append(patch.stamp.ranks, int32(rank))
			if v.stamps.at(rank) != replacement.Stamp {
				stampChanged = true
			}
		}
		if replacement.ScalarPatch.Valid() {
			patch.patchHeap = patch.patchHeap[:0]
			var decoded bool
			patch.patchHeap, decoded = v.AppendValue(patch.patchHeap, rank)
			if !decoded {
				return false, false, compactPatchCorrupt("certified base value")
			}
			if replacement.ScalarPatch.Exact() {
				if !bytes.Equal(patch.patchHeap, replacement.Value) {
					return false, false, nil
				}
				continue
			}
			shape := v.rowShape(rank)
			candidate, entryOK := v.shapeEntry(shape)
			hole := int(replacement.ScalarPatch.BodyOffset())
			start := int(replacement.ScalarPatch.CanonicalOffset())
			end := start + int(replacement.ScalarPatch.CanonicalLength())
			ordinal := v.shapeOrdinal(rank, shape)
			if !entryOK || hole < 0 || hole >= candidate.template.holes ||
				ordinal < 0 || ordinal > int(^uint16(0)) ||
				shape < 0 || shape > int(^uint16(0)) || start < 0 ||
				end <= start || end > len(replacement.Value) {
				return false, false, nil
			}
			var oldRefs [vccMaxRefHoles]compactStreamView
			hasVCC1Flag := v.payload[11]&compactPrimaryHasVCC1 != 0
			oldStream, _, admitted := readShapeStreamAt(candidate, v.dict, hole, hasVCC1Flag, &oldRefs)
			if !admitted {
				return false, false, compactPatchCorrupt("certified source stream")
			}
			baseBytes := len(patch.patchHeap)
			oldLength := replacement.ScalarPatch.OldBodyLength()
			if oldLength <= 0 || start > baseBytes ||
				oldLength > baseBytes-start || len(replacement.Value) !=
				baseBytes-oldLength+int(replacement.ScalarPatch.CanonicalLength()) ||
				!bytes.Equal(patch.patchHeap[:start], replacement.Value[:start]) ||
				!bytes.Equal(
					patch.patchHeap[start+oldLength:], replacement.Value[end:],
				) {
				return false, false, nil
			}
			coord := oldStream.shapeCoordinate(rank, ordinal)
			if hasVCC1Flag {
				patch.patchHeap, decoded = appendStreamHoleWithOldRefs(patch.patchHeap, oldStream, hole, coord, &oldRefs)
			} else {
				patch.patchHeap, decoded = oldStream.appendValue(patch.patchHeap, coord)
			}
			oldValue := patch.patchHeap[baseBytes:]
			newValue := replacement.Value[start:end:end]
			_, oldScalar := unifiedScalarPatchValueClass(oldValue)
			_, newScalar := unifiedScalarPatchValueClass(newValue)
			if !decoded || !oldScalar || !newScalar ||
				len(oldValue) != oldLength ||
				!bytes.Equal(oldValue, patch.patchHeap[start:start+oldLength]) ||
				bytes.Equal(oldValue, newValue) {
				return false, false, nil
			}
			patch.patchMods = append(patch.patchMods, compactPrimaryReplacementPatch{
				shape: uint16(shape), hole: uint16(hole),
				ordinal: uint16(ordinal), value: newValue,
			})
			continue
		}
		canonical, canonicalOK, canonicalErr := builder.canonicalSpanIndex(replacement.Value)
		if canonicalErr != nil {
			return false, false, canonicalErr
		}
		if !canonicalOK {
			return false, false, nil
		}
		shape := v.rowShape(rank)
		candidate, entryOK := v.shapeEntry(shape)
		if !entryOK {
			return false, false, compactPatchCorrupt("shape entry")
		}
		ordinal := v.shapeOrdinal(rank, shape)
		if ordinal < 0 || ordinal >= candidate.rows {
			return false, false, compactPatchCorrupt("shape ordinal")
		}
		status, changedHole, changedValue, _, _, out, matchErr := v.matchCompactSingleHole(
			rank, shape, ordinal, candidate, canonical, patch.patchHeap, false,
		)
		patch.patchHeap = out
		if matchErr != nil {
			return false, false, matchErr
		}
		if status == singleHoleDeclined {
			return false, false, nil
		}
		if status == singleHoleUnchanged {
			continue
		}
		if shape < 0 || shape > int(^uint16(0)) ||
			changedHole > int(^uint16(0)) ||
			ordinal < 0 || ordinal > int(^uint16(0)) {
			return false, false, compactPatchCorrupt("replacement coordinates")
		}
		patch.patchMods = append(patch.patchMods, compactPrimaryReplacementPatch{
			shape: uint16(shape), hole: uint16(changedHole),
			ordinal: uint16(ordinal), value: changedValue,
		})
	}
	return stampChanged, true, nil
}

func (v *CompactPrimaryStripeView) expandVCC1PatchGroups(patch *compactPrimaryBuildScratch) (uint64, error) {
	// Expand a modified shape to all holes 0..holes-1 ONLY when at least
	// one modified hole is CrossDelta/CrossFD or is referenced by one.
	// Independent holes replan strictly alone so untouched FSST/dict/prefix
	// columns never re-decode or re-train.
	var checkedShapes, vccExpandedMask uint64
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
			return 0, compactPatchCorrupt("group shape")
		}
		var depOrRefMask uint16
		sr := entry.streamRaw
		rawDict := v.dict.rawTableDict()
		for h := range entry.template.holes {
			st, adm := compactstream.AdmittedWithDict(sr, rawDict)
			if !adm {
				return 0, compactPatchCorrupt("group stream")
			}
			if st.Kind() == compactStreamCrossDelta || st.Kind() == compactStreamCrossFD {
				if h < vccMaxRefHoles {
					depOrRefMask |= 1 << uint(h)
				}
				if len(st.Data()) < vccCrossMinHdr(st.Kind()) {
					return 0, compactPatchCorrupt("group vcc1 stream")
				}
				refHole := int(binary.LittleEndian.Uint16(st.Data()[0:]))
				if refHole < h && refHole < vccMaxRefHoles {
					depOrRefMask |= 1 << uint(refHole)
				}
			}
			sr = sr[st.Encoded():]
		}
		needsExpand := false
		for _, mm := range patch.patchMods {
			if int(mm.shape) == s && int(mm.hole) < vccMaxRefHoles && depOrRefMask&(1<<uint(mm.hole)) != 0 {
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
			patch.patchGroups = appendUniquePatchGroup(patch.patchGroups, m.shape, uint16(h))
		}
	}
	return vccExpandedMask, nil
}

func (v *CompactPrimaryStripeView) replanPatchGroups(
	patch *compactPrimaryBuildScratch,
	hasVCC1Source bool,
	vccExpandedMask uint64,
) (patchHasStructural, patchHasVCC1 bool, err error) {
	patch.patchStreams = patch.patchStreams[:0]
	rankShape := -1
	shapeRanks := patch.shapeOrder[:0]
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
			return false, false, compactPatchCorrupt("group shape")
		}
		shapeOffset := 0
		if shape != 0 {
			shapeOffset = int(binary.LittleEndian.Uint32(v.shapeDir[(shape-1)*4:]))
		}
		if shapeOffset < 0 || shapeOffset+compactPrimaryShapeHeader > len(v.shapeData) {
			return false, false, compactPatchCorrupt("group shape header")
		}
		templateBytes := int(binary.LittleEndian.Uint32(v.shapeData[shapeOffset+8:]))
		if templateBytes < 0 || compactPrimaryShapeHeader+templateBytes > len(v.shapeData)-shapeOffset {
			return false, false, compactPatchCorrupt("group template bounds")
		}
		oldStream, oldStreamOffset, admitted := readShapeStreamAt(entry, v.dict, int(group.hole), hasVCC1Source, &oldShapeRefs)
		if !admitted {
			return false, false, compactPatchCorrupt("group stream")
		}
		group.offset = v.shapeStart + shapeOffset + compactPrimaryShapeHeader + templateBytes + oldStreamOffset
		group.oldBytes = int(oldStream.encoded)
		if group.offset < 0 || group.offset+group.oldBytes > len(v.payload) {
			return false, false, compactPatchCorrupt("group bounds")
		}
		if !oldStream.matchesShapeRows(entry.rows, v.rows) {
			return false, false, compactPatchCorrupt("group row coordinates")
		}
		if !hasVCC1Source && oldStream.isTemplateStream() {
			patch.templateUpdates = patch.templateUpdates[:0]
			allQuoted := true
			for _, modification := range patch.patchMods {
				if modification.shape != group.shape || modification.hole != group.hole {
					continue
				}
				if int(modification.ordinal) >= entry.rows {
					return false, false, compactPatchCorrupt("group ordinal")
				}
				val := modification.value
				if len(val) < 2 || val[0] != '"' || val[len(val)-1] != '"' {
					allQuoted = false
					break
				}
				patch.templateUpdates = append(patch.templateUpdates, templatepage.RowUpdate{
					Row:   int(modification.ordinal),
					Value: val[1 : len(val)-1],
				})
			}
			if allQuoted {
				if patch.templateUpdate == nil {
					patch.templateUpdate = new(templatepage.UpdateScratch)
				}
				res, updErr := UpdateTemplateColumnInto(patch.templateBuf[:0], oldStream.data, patch.templateUpdates, patch.templateUpdate)
				if updErr == nil && !res.NeedsReencode && len(res.Page) <= math.MaxUint16 {
					patch.templateBuf = res.Page
					encoded := compactStreamEncoding{kind: compactStreamStructural, count: entry.rows, data: res.Page}
					patchHasStructural = true
					group.newStart = len(patch.patchStreams)
					if patch.patchStreams, err = encoded.appendBinary(patch.patchStreams); err != nil {
						return false, false, err
					}
					group.newEnd = len(patch.patchStreams)
					continue
				}
			}
		}
		var rankContext compactRankContext
		var ranks []uint16
		rankCandidateEligible := entry.rows >= compactStreamRestart && entry.rows < v.rows
		if entry.rows < v.rows && (oldStream.kind == compactStreamRankAffine || rankCandidateEligible) {
			rankContext = compactRankContext{shape: shape, shapeRows: entry.rows, storage: shapeRanks}
			if rankShape == shape {
				rankContext.ranks = shapeRanks
				rankContext.resolved = true
			}
			if oldStream.kind == compactStreamRankAffine && !rankContext.resolved {
				rankContext.resolve(v)
				ranks = rankContext.ranks
				if len(ranks) != entry.rows {
					return false, false, compactPatchCorrupt("group rank map")
				}
				shapeRanks = ranks
				patch.shapeOrder = shapeRanks
				rankShape = shape
			} else {
				ranks = rankContext.ranks
			}
		}
		patch.patchHeap = patch.patchHeap[:0]
		patch.patchEnds = slices.Grow(patch.patchEnds[:0], entry.rows)[:entry.rows]
		for row := 0; row < entry.rows; row++ {
			var decoded bool
			if oldStream.kind == compactStreamRankAffine && len(ranks) != 0 {
				patch.patchHeap, decoded = oldStream.appendValue(patch.patchHeap, int(ranks[row]))
			} else if hasVCC1Source {
				patch.patchHeap, decoded = appendStreamHoleWithOldRefs(patch.patchHeap, oldStream, int(group.hole), row, &oldShapeRefs)
			} else {
				patch.patchHeap, decoded = oldStream.appendValue(patch.patchHeap, row)
			}
			if !decoded || uint64(len(patch.patchHeap)) > uint64(^uint32(0)) {
				return false, false, compactPatchCorrupt("group value")
			}
			patch.patchEnds[row] = uint32(len(patch.patchHeap))
		}
		patch.patchValues = slices.Grow(patch.patchValues[:0], entry.rows)[:entry.rows]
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
				return false, false, compactPatchCorrupt("group ordinal")
			}
			patch.patchValues[modification.ordinal] = modification.value
		}
		var rankContextPtr *compactRankContext
		if rankCandidateEligible {
			rankContextPtr = &rankContext
		}
		encoded := patch.stream.encodeShapeWithRankContext(patch.patchValues, ranks, v.rows, rankContextPtr, v)
		if hasVCC1Source && (shape >= 64 || vccExpandedMask&(1<<uint(shape)) != 0) {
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
			return false, false, err
		}
		group.newEnd = len(patch.patchStreams)
	}
	return patchHasStructural, patchHasVCC1, nil
}

func (v *CompactPrimaryStripeView) assemblePatchedStripe(
	dst []byte,
	generation uint64,
	builder *UnifiedPrimaryLeafBuilder,
	stampSection []byte,
	sourceEnd int,
	valuesChanged, hasVCC1Source, patchHasStructural, patchHasVCC1 bool,
) ([]byte, bool, error) {
	patch := &builder.compact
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
		return nil, false, compactPatchCorrupt("logical identity")
	}
	// The copy loop and stamp section below fill payload[:newPayloadBytes]
	// completely (verified by cursor == newPayloadBytes), so skip zeroing it.
	payload, initErr := initPageAroundPayload(dst[:extent], PageHeader{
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
			return nil, false, compactPatchCorrupt("assembly bounds")
		}
		cursor += copy(payload[cursor:], v.payload[sourceCursor:group.offset])
		cursor += copy(payload[cursor:], patch.patchStreams[group.newStart:group.newEnd])
		sourceCursor = group.offset + group.oldBytes
	}
	cursor += copy(payload[cursor:], v.payload[sourceCursor:sourceEnd])
	cursor += copy(payload[cursor:], stampSection)
	if cursor != newPayloadBytes {
		return nil, false, compactPatchCorrupt("assembly length")
	}
	if len(patch.patchGroups) != 0 {
		if patchHasStructural {
			payload[11] |= compactPrimaryHasStructural
		}
		if hasVCC1Source {
			if patchHasVCC1 || v.hasUnreplannedVCC1(patch.patchGroups) {
				payload[11] |= compactPrimaryHasVCC1
			} else {
				payload[11] &^= compactPrimaryHasVCC1
			}
		}
		shapeBytes := int64(binary.LittleEndian.Uint32(payload[24:])) + int64(delta)
		if shapeBytes < 0 || shapeBytes > int64(^uint32(0)) {
			return nil, false, compactPatchCorrupt("shape bytes")
		}
		binary.LittleEndian.PutUint32(payload[24:], uint32(shapeBytes))
		patch.shapeDeltas = slices.Grow(patch.shapeDeltas[:0], v.shapeCount)[:v.shapeCount]
		clear(patch.shapeDeltas)
		for _, group := range patch.patchGroups {
			patch.shapeDeltas[group.shape] += group.newEnd - group.newStart - group.oldBytes
		}
		cumulative := 0
		for shape := 0; shape < v.shapeCount; shape++ {
			shapeOffset := 0
			if shape != 0 {
				shapeOffset = int(binary.LittleEndian.Uint32(v.shapeDir[(shape-1)*4:]))
			}
			if patch.shapeDeltas[shape] != 0 {
				streamBytesAt := v.shapeStart + shapeOffset + cumulative + 12
				streamBytes := int64(binary.LittleEndian.Uint32(payload[streamBytesAt:])) + int64(patch.shapeDeltas[shape])
				if streamBytes < 0 || streamBytes > int64(^uint32(0)) {
					return nil, false, compactPatchCorrupt("stream bytes")
				}
				binary.LittleEndian.PutUint32(payload[streamBytesAt:], uint32(streamBytes))
			}
			cumulative += patch.shapeDeltas[shape]
			at := compactPrimaryHeaderBytes + shape*4
			end := int64(binary.LittleEndian.Uint32(v.shapeDir[shape*4:])) + int64(cumulative)
			if end <= 0 || end > int64(^uint32(0)) {
				return nil, false, compactPatchCorrupt("shape directory")
			}
			binary.LittleEndian.PutUint32(payload[at:], uint32(end))
		}
	}
	if valuesChanged && v.summaryCount != 0 {
		summaryStart := len(payload) - len(stampSection) - len(v.summaryRaw)
		if summaryStart < 0 || !v.rewriteCompactPrimarySummaries(payload[summaryStart:], builder) {
			return nil, false, compactPatchCorrupt("summary rewrite")
		}
	}
	page := dst[:extent]
	if _, err := sealInitializedPage(page); err != nil {
		return nil, false, err
	}
	return page, true, nil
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
	if v == nil || builder == nil || v.hasUnion || len(v.page) == 0 ||
		len(dst) < len(v.page) || len(replacements) == 0 ||
		generation <= v.header.Generation || generation >= uint64(1)<<48 ||
		commonPrimaryLeafOverlaps(dst[:len(v.page)], v.page) {
		return nil, false, nil
	}
	stampChanged, ok, err := v.collectReplacementPatches(replacements, builder)
	if err != nil || !ok {
		return nil, false, err
	}
	patch := &builder.compact
	valuesChanged := len(patch.patchMods) != 0
	if !valuesChanged && !stampChanged {
		page, err := CloneCompactPrimaryStripeGeneration(dst, v.page, generation)
		return page, err == nil, err
	}
	if valuesChanged {
		if summariesFit, summaryErr := v.prepareCompactPrimarySummaryWiden(builder, replacements); summaryErr != nil || !summariesFit {
			return nil, false, summaryErr
		}
	}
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
		patch.patchGroups = appendUniquePatchGroup(patch.patchGroups, modification.shape, modification.hole)
	}
	hasVCC1Source := v.payload[11]&compactPrimaryHasVCC1 != 0
	var vccExpandedMask uint64
	if hasVCC1Source {
		vccExpandedMask, err = v.expandVCC1PatchGroups(patch)
		if err != nil {
			return nil, false, err
		}
	}
	slices.SortFunc(patch.patchGroups, func(a, b compactPrimaryStreamPatch) int {
		if a.shape != b.shape {
			return int(a.shape) - int(b.shape)
		}
		return int(a.hole) - int(b.hole)
	})
	patchHasStructural, patchHasVCC1, err := v.replanPatchGroups(patch, hasVCC1Source, vccExpandedMask)
	if err != nil {
		return nil, false, err
	}
	return v.assemblePatchedStripe(
		dst, generation, builder, stampSection, sourceEnd,
		valuesChanged, hasVCC1Source, patchHasStructural, patchHasVCC1,
	)
}
