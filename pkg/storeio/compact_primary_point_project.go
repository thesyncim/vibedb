package storeio

import (
	"bytes"

	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// CompactPointKind identifies the decoded scalar kind of a single projected
// field read directly from a compact primary leaf without rendering JSON.
type CompactPointKind uint8

const (
	CompactPointMissing CompactPointKind = iota
	CompactPointNull
	CompactPointBool
	CompactPointInt64
	CompactPointString
	CompactPointRaw
)

// CompactPointValue holds one projected scalar value. Text and Raw borrow from
// CompactPointScratch and remain valid until the next call reusing that scratch.
type CompactPointValue struct {
	Kind    CompactPointKind
	BoolVal bool
	IntVal  int64
	Text    []byte
	Raw     []byte
}

const maxCompactPointCols = 64
const maxPointCachedShapes = 4
const maxCompactPointStreamHints = 16

// CompactPointLeafKey uniquely identifies one immutable durable primary leaf
// page version without retaining any raw pointer into page memory.
type CompactPointLeafKey struct {
	StoreID    [16]byte
	Generation uint64
	LogicalID  uint64
	Bucket     BucketID
	Offset     uint64
	PageSize   uint32
	PayloadLen uint32
}

type compactPointStreamHint struct {
	off       uint32
	total     uint32
	dictCount uint32
	dirEnd    uint32
	dataStart uint32
	hole      int8
	dst       int8
}

// CompactPointScratch caches the parsed top-level field-to-hole mapping for the
// last single-shape compact leaf template and owns reusable decode buffers so
// repeated point projections execute with zero heap allocations.
type CompactPointScratch struct {
	// KeepRaw is that of MaskProjectScratch.
	KeepRaw bool

	// Hot single-shape projection metadata kept contiguous for cache locality.
	lastValid          bool
	lastProjValid      bool
	lastHasDupProj     bool
	lastHasMissProj    bool
	lastWhereHole      int8
	lastMaxHole        int8
	lastProjCount      uint8
	lastTemplateInline uint8
	// Cached strictly-ascending alphabet lookup table (0xff = byte absent)
	// for compactStreamAlphabet keys; packed here with the 1-byte flags to
	// avoid a second 7-byte alignment hole.
	lastAlphaValid      bool
	lastLeafValid       bool
	lastLeafHintCount   uint8
	holeCount           int
	lastAlphaLen        int
	lastLeafStreamBytes uint32
	lastNeededMask      uint64
	lastTemplate        []byte
	lastWhereKey        string
	lastLeafKey         CompactPointLeafKey
	lastLeafHints       [maxCompactPointStreamHints]compactPointStreamHint
	lastProjKeys        [maxCompactPointCols]string
	lastTemplateBuf     [64]byte
	lastProjHoles       [maxCompactPointCols]int8
	lastHoleDst         [maxCompactPointCols]int8
	lastProjFirst       [maxCompactPointCols]int8

	keyArena []byte
	holeKeys [maxCompactPointCols]struct {
		start, end uint32
	}
	// holeIsDirect marks holes that are direct top-level object values.
	// Any non-direct hole (nested object/array template containing holes)
	// declines projection cleanly for that field.
	holeIsDirect   [maxCompactPointCols]bool
	lastAlphaBytes [256]byte
	alphaCode      [256]uint8

	// Ephemeral pointer-free VKL1 restart-block locator lives inside lookup.
	lookup compactprimary.PointLookupScratch

	unqBuf   []byte
	valueBuf []byte
	results  [maxCompactPointCols]CompactPointValue

	// Cached parsed shape templates for multi-shape non-union leaves and
	// single-shape leaves containing static literal object members.
	multiCache     [maxPointCachedShapes]maskShapeTemplate
	multiCacheNext int
}

func (sc *CompactPointScratch) ensureTemplateRaw(rawTemplate []byte, holes int) bool {
	if sc.lastValid {
		if sc.lastTemplateInline != 0 {
			if bytes.Equal(sc.lastTemplateBuf[:sc.lastTemplateInline], rawTemplate) {
				return true
			}
		} else if bytes.Equal(sc.lastTemplate, rawTemplate) {
			return true
		}
	}
	sc.lastValid = false
	sc.lastProjValid = false
	sc.lastLeafValid = false
	sc.lastTemplateInline = 0
	endsBytes := (holes + 1) * 4
	if holes <= 0 || holes > maxCompactPointCols || len(rawTemplate) < 8+endsBytes {
		return false
	}
	tpl := compactPrimaryTemplateView{
		raw:    rawTemplate,
		holes:  holes,
		ends:   rawTemplate[8 : 8+endsBytes],
		static: rawTemplate[8+endsBytes:],
	}
	if !validateTemplateEnds(tpl.holes, tpl.ends, tpl.static) {
		return false
	}
	// Verify every hole sits in a JSON value position (after ':'), never inside
	// a static key string.
	for h := 0; h < tpl.holes; h++ {
		end := int(readUint32(tpl.ends[h*4:]))
		if end <= 0 || end > len(tpl.static) || tpl.static[end-1] != ':' {
			return false
		}
	}
	var skel [4096]byte
	var tape [512]vibejson.IndexEntry
	src, index, ok := compactProjectionTemplateIndex(tpl, skel[:], tape[:])
	if !ok || len(index.Entries) == 0 || index.Entries[0].Kind() != document.Object {
		return false
	}
	entries := index.Entries
	memberCount := int(entries[0].Count())
	// Require every member of the root object to be a direct hole so we can
	// answer absent/present strictly from the hole table with zero template
	// static-literal parsing.
	if memberCount != tpl.holes {
		return false
	}
	sc.keyArena = sc.keyArena[:0]
	sc.holeCount = tpl.holes
	child := 1
	for hole := 0; hole < memberCount; hole++ {
		val := child + 1
		if val >= len(entries) || entries[child].Flags()&document.TapeFlagKey == 0 {
			return false
		}
		// Direct hole values appear as sentinel literals in the template skeleton.
		// Verify no nested container spans multiple entries inside this member.
		if entries[val].Kind() == document.Object || entries[val].Kind() == document.Array {
			return false
		}
		k, ok := compactProjectionKeyBytes(src, &entries[child], sc.unqBuf[:0])
		if !ok {
			return false
		}
		start := uint32(len(sc.keyArena))
		sc.keyArena = append(sc.keyArena, k...)
		end := uint32(len(sc.keyArena))
		// Reject duplicate top-level keys in the template.
		for prev := 0; prev < hole; prev++ {
			if bytes.Equal(sc.keyArena[sc.holeKeys[prev].start:sc.holeKeys[prev].end], k) {
				return false
			}
		}
		sc.holeKeys[hole].start = start
		sc.holeKeys[hole].end = end
		sc.holeIsDirect[hole] = true
		child = val + 1
	}
	if len(rawTemplate) <= len(sc.lastTemplateBuf) {
		copy(sc.lastTemplateBuf[:len(rawTemplate)], rawTemplate)
		sc.lastTemplateInline = uint8(len(rawTemplate))
	} else {
		sc.lastTemplate = append(sc.lastTemplate[:0], rawTemplate...)
	}
	sc.lastValid = true
	return true
}

// ProjectPointFields decodes ONLY whereKey and the requested projKeys at row
// rank from a single-shape or multi-shape non-union, non-overflow compact
// primary leaf — never rendering untouched columns to JSON and never
// allocating when warm. Returns supported=false on any shape or value that
// requires the full JSON render fallback.
//
// An empty whereKey asks for no WHERE column: whereFound is then always true.
// When whereFound is false the row has no such column and dst is unspecified.
func (v *CompactPrimaryStripeView) ProjectPointFields(
	rank int,
	whereKey string,
	projKeys []string,
	dst []CompactPointValue,
	sc *CompactPointScratch,
) (whereVal CompactPointValue, whereFound, supported bool) {
	return v.projectPointFields(rank, CompactPointLeafKey{}, false, whereKey, projKeys, dst, sc)
}

// ProjectPointFieldsWithPage is ProjectPointFields with an immutable page
// identity key enabling last-leaf stream-offset hints without retaining raw
// page pointers.
func (v *CompactPrimaryStripeView) ProjectPointFieldsWithPage(
	rank int,
	leafKey CompactPointLeafKey,
	whereKey string,
	projKeys []string,
	dst []CompactPointValue,
	sc *CompactPointScratch,
) (whereVal CompactPointValue, whereFound, supported bool) {
	return v.projectPointFields(rank, leafKey, true, whereKey, projKeys, dst, sc)
}

func (v *CompactPrimaryStripeView) projectPointFields(
	rank int,
	leafKey CompactPointLeafKey,
	hasLeafKey bool,
	whereKey string,
	projKeys []string,
	dst []CompactPointValue,
	sc *CompactPointScratch,
) (whereVal CompactPointValue, whereFound, supported bool) {
	if v == nil || sc == nil || v.shapeCount <= 0 ||
		rank < 0 || rank >= v.rows || v.IsOverflow(rank) ||
		len(projKeys) > len(dst) || len(projKeys) > maxCompactPointCols {
		return CompactPointValue{}, false, false
	}
	if v.shapeCount > 1 || v.hasUnion || len(v.overflow) != 0 {
		return v.projectPointFieldsMultiShape(rank, whereKey, projKeys, dst, sc)
	}
	entryRows, holes, rawTemplate, entryStreamRaw, ok := v.singleShapeRaw()
	if !ok || rank >= entryRows {
		return CompactPointValue{}, false, false
	}
	if !sc.ensureTemplateRaw(rawTemplate, holes) {
		return v.projectPointFieldsMultiShape(rank, whereKey, projKeys, dst, sc)
	}

	nProj := len(projKeys)
	projMatch := sc.lastProjValid && int(sc.lastProjCount) == nProj && sc.lastWhereKey == whereKey
	if projMatch && nProj > 0 {
		cachedKeys := sc.lastProjKeys[:nProj]
		for i, pk := range projKeys {
			if cachedKeys[i] != pk {
				projMatch = false
				break
			}
		}
	}
	if !projMatch {
		holes := sc.holeCount
		for h := 0; h < holes; h++ {
			sc.lastHoleDst[h] = -1
		}
		var neededMask uint64
		whereHole := -1
		maxHole := -1
		hasDupProj := false
		hasMissProj := false
		for i, pk := range projKeys {
			foundHole := -1
			for h := 0; h < holes; h++ {
				k := byteview.String(sc.keyArena[sc.holeKeys[h].start:sc.holeKeys[h].end])
				if k == pk {
					foundHole = h
					break
				}
			}
			sc.lastProjHoles[i] = int8(foundHole)
			if foundHole < 0 {
				sc.lastProjFirst[i] = -1
				hasMissProj = true
				continue
			}
			neededMask |= uint64(1) << uint(foundHole)
			if foundHole > maxHole {
				maxHole = foundHole
			}
			if sc.lastHoleDst[foundHole] < 0 {
				sc.lastHoleDst[foundHole] = int8(i)
				sc.lastProjFirst[i] = -1
			} else {
				sc.lastProjFirst[i] = sc.lastHoleDst[foundHole]
				hasDupProj = true
			}
		}
		if whereKey != "" {
			for h := 0; h < holes; h++ {
				k := byteview.String(sc.keyArena[sc.holeKeys[h].start:sc.holeKeys[h].end])
				if k == whereKey {
					whereHole = h
					neededMask |= uint64(1) << uint(h)
					if h > maxHole {
						maxHole = h
					}
					break
				}
			}
		}
		sc.lastWhereKey = whereKey
		sc.lastWhereHole = int8(whereHole)
		sc.lastProjCount = uint8(nProj)
		copy(sc.lastProjKeys[:], projKeys)
		sc.lastMaxHole = int8(maxHole)
		sc.lastNeededMask = neededMask
		sc.lastHasDupProj = hasDupProj
		sc.lastHasMissProj = hasMissProj
		sc.lastProjValid = true
		sc.lastLeafValid = false
	}

	whereHole := int(sc.lastWhereHole)
	if whereHole < 0 && whereKey != "" {
		// whereKey not present in this single-shape leaf: cannot match.
		return CompactPointValue{}, false, true
	}
	maxHole := int(sc.lastMaxHole)
	neededMask := sc.lastNeededMask

	// Isolate VCC1 ref array in a separate noinline frame so non-VCC1 point
	// reads never allocate or zero [vccMaxRefHoles]compactStreamView on stack.
	if v.hasVCC1() {
		sc.lastLeafValid = false
		return v.projectPointFieldsSingleShapeVCC1(rank, whereHole, maxHole, neededMask, projKeys, dst, entryStreamRaw, sc)
	}

	sc.valueBuf = sc.valueBuf[:0]
	if hasLeafKey && sc.lastLeafValid && sc.lastLeafKey == leafKey && sc.lastLeafStreamBytes == uint32(len(entryStreamRaw)) {
		hintCount := int(sc.lastLeafHintCount)
		streamLen := uint32(len(entryStreamRaw))
		for i := 0; i < hintCount; i++ {
			hm := &sc.lastLeafHints[i]
			end := hm.off + hm.total
			if end < hm.off || end > streamLen || hm.total == 0 {
				sc.lastLeafValid = false
				return CompactPointValue{}, false, false
			}
			t := hm.dst
			target := &whereVal
			if t >= 0 {
				target = &dst[t]
			}
			if !decodeCompactPointStreamRawInto(entryStreamRaw[hm.off:end], int(hm.dictCount), int(hm.dirEnd), int(hm.dataStart), rank, v.dict, sc, target) {
				sc.lastLeafValid = false
				return CompactPointValue{}, false, false
			}
			if int(hm.hole) == whereHole && t >= 0 {
				whereVal = dst[t]
			}
		}
	} else {
		streamRaw := entryStreamRaw
		mask := neededMask
		var off uint32
		hintCount := 0
		recordHints := hasLeafKey && uint64(len(entryStreamRaw)) <= uint64(^uint32(0))
		for h := 0; h <= maxHole; h++ {
			dictCount, dirEnd, dataStart, total := compactStreamBounds(streamRaw)
			if total == 0 {
				sc.lastLeafValid = false
				return CompactPointValue{}, false, false
			}
			if mask&1 != 0 {
				t := sc.lastHoleDst[h]
				target := &whereVal
				if t >= 0 {
					target = &dst[t]
				}
				if !decodeCompactPointStreamRawInto(streamRaw[:total], dictCount, dirEnd, dataStart, rank, v.dict, sc, target) {
					sc.lastLeafValid = false
					return CompactPointValue{}, false, false
				}
				if h == whereHole && t >= 0 {
					whereVal = dst[t]
				}
				if recordHints {
					if hintCount < maxCompactPointStreamHints {
						sc.lastLeafHints[hintCount] = compactPointStreamHint{
							off:       off,
							total:     uint32(total),
							dictCount: uint32(dictCount),
							dirEnd:    uint32(dirEnd),
							dataStart: uint32(dataStart),
							hole:      int8(h),
							dst:       t,
						}
						hintCount++
					} else {
						recordHints = false
					}
				}
			}
			mask >>= 1
			off += uint32(total)
			streamRaw = streamRaw[total:]
		}
		if recordHints {
			sc.lastLeafKey = leafKey
			sc.lastLeafStreamBytes = uint32(len(entryStreamRaw))
			sc.lastLeafHintCount = uint8(hintCount)
			sc.lastLeafValid = true
		} else {
			sc.lastLeafValid = false
		}
	}

	if sc.lastHasDupProj {
		for i := range projKeys {
			if first := sc.lastProjFirst[i]; first >= 0 {
				dst[i] = dst[first]
			}
		}
	}
	if sc.lastHasMissProj {
		for i := range projKeys {
			if sc.lastProjHoles[i] < 0 {
				dst[i] = CompactPointValue{Kind: CompactPointMissing}
			}
		}
	}
	return whereVal, true, true
}

//go:noinline
func (v *CompactPrimaryStripeView) projectPointFieldsSingleShapeVCC1(
	rank, whereHole, maxHole int,
	neededMask uint64,
	projKeys []string,
	dst []CompactPointValue,
	streamRaw []byte,
	sc *CompactPointScratch,
) (whereVal CompactPointValue, whereFound, supported bool) {
	sc.valueBuf = sc.valueBuf[:0]
	var vccRefs [vccMaxRefHoles]compactStreamView
	for h := 0; h <= maxHole; h++ {
		needed := neededMask&(uint64(1)<<uint(h)) != 0
		if !needed && h >= vccMaxRefHoles {
			encLen, okLen := compactStreamEncodedLen(streamRaw)
			if !okLen {
				return CompactPointValue{}, false, false
			}
			streamRaw = streamRaw[encLen:]
			continue
		}
		stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
		if !admitted {
			return CompactPointValue{}, false, false
		}
		if h < vccMaxRefHoles {
			vccRefs[h] = stream
		}
		if needed {
			var val CompactPointValue
			var ok bool
			if stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD {
				val, ok = decodeCompactPointCellVCC1(&stream, h, rank, &vccRefs, sc)
			} else {
				val, ok = decodeCompactPointCell(&stream, rank, sc)
			}
			if !ok {
				return CompactPointValue{}, false, false
			}
			sc.results[h] = val
		}
		streamRaw = streamRaw[stream.encoded:]
	}
	if whereHole >= 0 {
		whereVal = sc.results[whereHole]
	}
	for i := range projKeys {
		if h := sc.lastProjHoles[i]; h >= 0 {
			dst[i] = sc.results[h]
		} else {
			dst[i] = CompactPointValue{Kind: CompactPointMissing}
		}
	}
	return whereVal, true, true
}

// projectPointFieldsMultiShape handles multi-shape non-union leaves and
// single-shape leaves containing static literal members (e.g. "deleted_at":null)
// by reusing the parsed template and decoding only the holes needed by whereKey
// and projKeys at the row's exact shape ordinal.
func (v *CompactPrimaryStripeView) projectPointFieldsMultiShape(
	rank int,
	whereKey string,
	projKeys []string,
	dst []CompactPointValue,
	sc *CompactPointScratch,
) (whereVal CompactPointValue, whereFound, supported bool) {
	shape := 0
	shapeRow := rank
	if v.shapeCount > 1 || len(v.overflow) != 0 {
		shape = v.rowShape(rank)
		if shape < 0 || shape >= v.shapeCount {
			return CompactPointValue{}, false, false
		}
		if v.hasUnion && v.isUnionShape(shape) {
			return CompactPointValue{}, false, false
		}
		shapeRow = v.shapeOrdinal(rank, shape)
		if shapeRow < 0 {
			return CompactPointValue{}, false, false
		}
	} else if v.hasUnion && v.isUnionShape(0) {
		return CompactPointValue{}, false, false
	}
	entry, ok := v.shapeEntry(shape)
	if !ok || shapeRow >= entry.rows {
		return CompactPointValue{}, false, false
	}

	tpl := &entry.template
	idx := lookupMaskTemplateCache(sc.multiCache[:], &sc.multiCacheNext, tpl)
	if idx < 0 {
		return CompactPointValue{}, false, false
	}
	c := &sc.multiCache[idx]

	var whereMember int
	var maxHole int
	projMatch := c.ProjValid && c.WhereKey == whereKey && c.ProjCount == len(projKeys)
	if projMatch {
		for i, pk := range projKeys {
			if c.ProjKeys[i] != pk {
				projMatch = false
				break
			}
		}
	}
	if projMatch {
		whereMember = c.WhereMember
		maxHole = c.MaxHole
		if whereKey != "" && whereMember < 0 {
			for i := range projKeys {
				dst[i] = CompactPointValue{Kind: CompactPointMissing}
			}
			return CompactPointValue{}, false, true
		}
	} else {
		maxHole = -1
		whereMember = -1
		clear(c.Needed[:min(c.Holes, len(c.Needed))])
		findMember := func(target string) (int, bool) {
			for m := 0; m < c.MemberCount; m++ {
				if byteview.String(c.KeyArena[c.Members[m].KeyStart:c.Members[m].KeyEnd]) != target {
					continue
				}
				mem := c.Members[m]
				if mem.HoleEnd > mem.HoleStart {
					if !mem.IsDirect {
						return -1, false
					}
					h := int(mem.HoleStart)
					if h < len(c.Needed) {
						c.Needed[h] = 1
					}
					if h > maxHole {
						maxHole = h
					}
				}
				return m, true
			}
			return -1, true
		}
		for i, pk := range projKeys {
			mi, mOK := findMember(pk)
			if !mOK {
				return CompactPointValue{}, false, false
			}
			c.ProjMembers[i] = mi
			c.ProjKeys[i] = pk
		}
		if whereKey != "" {
			var mOK bool
			whereMember, mOK = findMember(whereKey)
			if !mOK {
				return CompactPointValue{}, false, false
			}
		}
		c.WhereKey = whereKey
		c.WhereMember = whereMember
		c.ProjCount = len(projKeys)
		c.MaxHole = maxHole
		c.ProjValid = true
		if whereKey != "" && whereMember < 0 {
			for i := range projKeys {
				dst[i] = CompactPointValue{Kind: CompactPointMissing}
			}
			return CompactPointValue{}, false, true
		}
	}

	sc.valueBuf = sc.valueBuf[:0]
	if maxHole >= 0 {
		streamRaw := entry.streamRaw
		hasVCC1 := v.hasVCC1()
		var rawRefs [vccMaxRefHoles][]byte
		var vccRefs [vccMaxRefHoles]compactStreamView
		var vccParsed uint32
		for h := 0; h <= maxHole; h++ {
			needed := h < len(c.Needed) && c.Needed[h] != 0
			if !needed {
				encLen, okLen := compactStreamEncodedLen(streamRaw)
				if !okLen {
					return CompactPointValue{}, false, false
				}
				if hasVCC1 && h < vccMaxRefHoles {
					rawRefs[h] = streamRaw[:encLen]
				}
				streamRaw = streamRaw[encLen:]
				continue
			}
			stream, admitted := admittedCompactStreamWithDict(streamRaw, v.dict)
			if !admitted {
				return CompactPointValue{}, false, false
			}
			if hasVCC1 && h < vccMaxRefHoles {
				vccRefs[h] = stream
				vccParsed |= uint32(1) << uint(h)
			}
			var val CompactPointValue
			var decOK bool
			if hasVCC1 && (stream.kind == compactStreamCrossDelta || stream.kind == compactStreamCrossFD) {
				if !loadVCC1RefForCross(stream, h, v.dict, &rawRefs, &vccRefs, &vccParsed) {
					return CompactPointValue{}, false, false
				}
				val, decOK = decodeCompactPointCellVCC1(&stream, h, shapeRow, &vccRefs, sc)
			} else {
				val, decOK = decodeCompactPointCell(&stream, stream.shapeCoordinate(rank, shapeRow), sc)
			}
			if !decOK {
				return CompactPointValue{}, false, false
			}
			sc.results[h] = val
			streamRaw = streamRaw[stream.encoded:]
		}
	}

	for i := range projKeys {
		mi := c.ProjMembers[i]
		if mi < 0 {
			dst[i] = CompactPointValue{Kind: CompactPointMissing}
			continue
		}
		var ok bool
		if dst[i], ok = staticOrResultPointValue(tpl.static, c.Members[mi], sc.results[:]); !ok {
			return CompactPointValue{}, false, false
		}
	}
	if whereKey != "" {
		val, ok := staticOrResultPointValue(tpl.static, c.Members[whereMember], sc.results[:])
		if !ok {
			return CompactPointValue{}, false, false
		}
		return val, true, true
	}
	return CompactPointValue{}, true, true
}
