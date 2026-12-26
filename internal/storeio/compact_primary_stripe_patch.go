package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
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
		if shapeOffset < 0 || shapeOffset+compactPrimaryShapeHeader > len(v.shapeData) {
			return nil, false, corrupt("group shape header")
		}
		templateBytes := int(binary.LittleEndian.Uint32(v.shapeData[shapeOffset+8:]))
		if templateBytes < 0 || compactPrimaryShapeHeader+templateBytes > len(v.shapeData)-shapeOffset {
			return nil, false, corrupt("group template bounds")
		}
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
