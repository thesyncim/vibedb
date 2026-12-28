package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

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
	holeCount          int
	lastNeededMask     uint64
	lastTemplate       []byte
	lastTemplateBuf    [64]byte
	lastWhereKey       string
	lastProjHoles      [maxCompactPointCols]int8
	lastHoleDst        [maxCompactPointCols]int8
	lastProjFirst      [maxCompactPointCols]int8
	lastProjKeys       [maxCompactPointCols]string

	keyArena []byte
	holeKeys [maxCompactPointCols]struct {
		start, end uint32
	}
	// holeIsDirect marks holes that are direct top-level object values.
	// Any non-direct hole (nested object/array template containing holes)
	// declines projection cleanly for that field.
	holeIsDirect [maxCompactPointCols]bool

	// Cached strictly-ascending alphabet lookup table (0xff = byte absent)
	// for compactStreamAlphabet keys.
	lastAlphaValid bool
	lastAlphaBytes [256]byte
	lastAlphaLen   int
	alphaCode      [256]uint8

	// Ephemeral pointer-free VKL1 restart-block locator (zero bytes on disk).
	vkl1 vkl1LeafModel

	unqBuf   []byte
	valueBuf []byte
	results  [maxCompactPointCols]CompactPointValue

	// Cached parsed shape templates for multi-shape non-union leaves and
	// single-shape leaves containing static literal object members.
	multiCache     [maxPointCachedShapes]maskShapeTemplate
	multiCacheNext int
}

var (
	compactJSONNull  = []byte("null")
	compactJSONTrue  = []byte("true")
	compactJSONFalse = []byte("false")
)

func compactTemplateEqual(a, b []byte) bool {
	n := len(a)
	if n != len(b) {
		return false
	}
	if n <= 64 {
		i := 0
		for ; i+8 <= n; i += 8 {
			if binary.LittleEndian.Uint64(a[i:]) != binary.LittleEndian.Uint64(b[i:]) {
				return false
			}
		}
		if i+4 <= n {
			if binary.LittleEndian.Uint32(a[i:]) != binary.LittleEndian.Uint32(b[i:]) {
				return false
			}
			i += 4
		}
		for ; i < n; i++ {
			if a[i] != b[i] {
				return false
			}
		}
		return true
	}
	return bytes.Equal(a, b)
}

// singleShapeRaw reads shape 0's row count, raw template bytes, holes count,
// and stream slice without constructing a full compactPrimaryShapeView or
// re-walking the template end table already validated at admission and cached
// on miss by ensureTemplateRaw.
func (v *CompactPrimaryStripeView) singleShapeRaw() (entryRows, holes int, template, streamRaw []byte, ok bool) {
	if len(v.shapeDir) < 4 {
		return 0, 0, nil, nil, false
	}
	end := binary.LittleEndian.Uint32(v.shapeDir)
	if end == 0 || uint64(end) > uint64(len(v.shapeData)) {
		return 0, 0, nil, nil, false
	}
	raw := v.shapeData[:end]
	if len(raw) < compactPrimaryShapeHeader || (raw[6] != 0 && raw[6] != compactShapeDictTpl) || raw[7] != 0 {
		return 0, 0, nil, nil, false
	}
	entryRows = int(binary.LittleEndian.Uint32(raw))
	holes = int(binary.LittleEndian.Uint16(raw[4:]))
	templateBytes := int(binary.LittleEndian.Uint32(raw[8:]))
	streamBytes := int(binary.LittleEndian.Uint32(raw[12:]))
	if holes < 1 || compactPrimaryShapeHeader+templateBytes+streamBytes != len(raw) {
		return 0, 0, nil, nil, false
	}
	if raw[6] == compactShapeDictTpl {
		if !v.hasTableDict || v.dict == nil || templateBytes != 2 {
			return 0, 0, nil, nil, false
		}
		tplID := binary.LittleEndian.Uint16(raw[compactPrimaryShapeHeader : compactPrimaryShapeHeader+2])
		var tplOK bool
		template, tplOK = v.dict.Template(tplID)
		if !tplOK || len(template) < 8+(holes+1)*4 {
			return 0, 0, nil, nil, false
		}
	} else {
		if templateBytes < 8+(holes+1)*4 {
			return 0, 0, nil, nil, false
		}
		template = raw[compactPrimaryShapeHeader : compactPrimaryShapeHeader+templateBytes]
	}
	if int(binary.LittleEndian.Uint16(template)) != holes || template[2] != 0 || template[3] != 0 {
		return 0, 0, nil, nil, false
	}
	staticBytes := int(binary.LittleEndian.Uint32(template[4:]))
	if 8+(holes+1)*4+staticBytes != len(template) {
		return 0, 0, nil, nil, false
	}
	return entryRows, holes, template, raw[compactPrimaryShapeHeader+templateBytes:], true
}

func (sc *CompactPointScratch) ensureTemplateRaw(rawTemplate []byte, holes int) bool {
	if sc.lastValid {
		if sc.lastTemplateInline != 0 {
			if len(rawTemplate) == int(sc.lastTemplateInline) && compactTemplateEqual(sc.lastTemplateBuf[:sc.lastTemplateInline], rawTemplate) {
				return true
			}
		} else if compactTemplateEqual(sc.lastTemplate, rawTemplate) {
			return true
		}
	}
	sc.lastValid = false
	sc.lastProjValid = false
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
	previous := uint32(0)
	for segment := 0; segment <= tpl.holes; segment++ {
		value := readUint32(tpl.ends[segment*4:])
		if value < previous || uint64(value) > uint64(len(tpl.static)) {
			return false
		}
		previous = value
	}
	if int(previous) != len(tpl.static) {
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
		return v.projectPointFieldsSingleShapeVCC1(rank, whereHole, maxHole, neededMask, projKeys, dst, entryStreamRaw, sc)
	}

	sc.valueBuf = sc.valueBuf[:0]
	streamRaw := entryStreamRaw
	for h := 0; h <= maxHole; h++ {
		dictCount, dirEnd, dataStart, total := compactStreamBounds(streamRaw)
		if total == 0 {
			return CompactPointValue{}, false, false
		}
		if neededMask&(uint64(1)<<uint(h)) != 0 {
			t := sc.lastHoleDst[h]
			target := &whereVal
			if t >= 0 {
				target = &dst[t]
			}
			if !decodeCompactPointStreamRawInto(streamRaw[:total], dictCount, dirEnd, dataStart, rank, v.dict, sc, target) {
				return CompactPointValue{}, false, false
			}
			if h == whereHole && t >= 0 {
				whereVal = dst[t]
			}
		}
		streamRaw = streamRaw[total:]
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
	idx := -1
	for i := range sc.multiCache {
		c := &sc.multiCache[i]
		if c.valid && c.holes == tpl.holes &&
			bytes.Equal(c.static, tpl.static) &&
			bytes.Equal(c.ends, tpl.ends) {
			idx = i
			break
		}
	}
	if idx < 0 {
		idx = sc.multiCacheNext
		sc.multiCacheNext = (sc.multiCacheNext + 1) % maxPointCachedShapes
		if !sc.multiCache[idx].parse(tpl) {
			sc.multiCache[idx].valid = false
			return CompactPointValue{}, false, false
		}
	}
	c := &sc.multiCache[idx]

	var whereMember int
	var maxHole int
	projMatch := c.projValid && c.whereKey == whereKey && c.projCount == len(projKeys)
	if projMatch {
		for i, pk := range projKeys {
			if c.projKeys[i] != pk {
				projMatch = false
				break
			}
		}
	}
	if projMatch {
		whereMember = c.whereMember
		maxHole = c.maxHole
		if whereKey != "" && whereMember < 0 {
			for i := range projKeys {
				dst[i] = CompactPointValue{Kind: CompactPointMissing}
			}
			return CompactPointValue{}, false, true
		}
	} else {
		maxHole = -1
		whereMember = -1
		clear(c.needed[:min(c.holes, len(c.needed))])
		for i, pk := range projKeys {
			mi := -1
			for m := 0; m < c.memberCount; m++ {
				k := byteview.String(c.keyArena[c.members[m].keyStart:c.members[m].keyEnd])
				if k == pk {
					mi = m
					mem := c.members[m]
					if mem.holeEnd > mem.holeStart {
						if !mem.isDirect {
							return CompactPointValue{}, false, false
						}
						h := int(mem.holeStart)
						if h < len(c.needed) {
							c.needed[h] = 1
						}
						if h > maxHole {
							maxHole = h
						}
					}
					break
				}
			}
			c.projMembers[i] = mi
			c.projKeys[i] = pk
		}
		if whereKey != "" {
			for m := 0; m < c.memberCount; m++ {
				k := byteview.String(c.keyArena[c.members[m].keyStart:c.members[m].keyEnd])
				if k == whereKey {
					whereMember = m
					mem := c.members[m]
					if mem.holeEnd > mem.holeStart {
						if !mem.isDirect {
							return CompactPointValue{}, false, false
						}
						h := int(mem.holeStart)
						if h < len(c.needed) {
							c.needed[h] = 1
						}
						if h > maxHole {
							maxHole = h
						}
					}
					break
				}
			}
		}
		c.whereKey = whereKey
		c.whereMember = whereMember
		c.projCount = len(projKeys)
		c.maxHole = maxHole
		c.projValid = true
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
			needed := h < len(c.needed) && c.needed[h] != 0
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
				if len(stream.data) >= 2 {
					refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
					if refHole < h && refHole < vccMaxRefHoles && vccParsed&(uint32(1)<<uint(refHole)) == 0 {
						refStream, refOK := admittedCompactStreamWithDict(rawRefs[refHole], v.dict)
						if !refOK {
							return CompactPointValue{}, false, false
						}
						vccRefs[refHole] = refStream
						vccParsed |= uint32(1) << uint(refHole)
					}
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
		mi := c.projMembers[i]
		if mi < 0 {
			dst[i] = CompactPointValue{Kind: CompactPointMissing}
			continue
		}
		mem := c.members[mi]
		if mem.holeEnd == mem.holeStart {
			raw := tpl.static[mem.valStart:mem.valEnd]
			val, ok := parseCompactPointRaw(raw)
			if !ok {
				if len(raw) == 0 {
					return CompactPointValue{}, false, false
				}
				dst[i] = CompactPointValue{Kind: CompactPointRaw, Raw: raw}
				continue
			}
			dst[i] = val
			continue
		}
		dst[i] = sc.results[mem.holeStart]
	}
	if whereKey != "" {
		mem := c.members[whereMember]
		if mem.holeEnd == mem.holeStart {
			raw := tpl.static[mem.valStart:mem.valEnd]
			val, ok := parseCompactPointRaw(raw)
			if !ok {
				if len(raw) == 0 {
					return CompactPointValue{}, false, false
				}
				return CompactPointValue{Kind: CompactPointRaw, Raw: raw}, true, true
			}
			return val, true, true
		}
		return sc.results[mem.holeStart], true, true
	}
	return CompactPointValue{}, true, true
}

func decodeCompactPointCellVCC1(stream *compactStreamView, hole, row int, vccRefs *[vccMaxRefHoles]compactStreamView, sc *CompactPointScratch) (CompactPointValue, bool) {
	if stream.kind == compactStreamCrossDelta && len(stream.data) >= vccCrossDeltaHdrBytes && stream.data[3]&vccStreamFlagDate == 0 {
		refHole := int(binary.LittleEndian.Uint16(stream.data[0:]))
		if refHole < hole && refHole < vccMaxRefHoles {
			if refVal, ok := vccRefs[refHole].vccIntAt(row); ok {
				if iv, _, ok := stream.decodeCrossDeltaAt(row, refVal); ok {
					return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
				}
			}
		}
		return CompactPointValue{}, false
	}
	start := len(sc.valueBuf)
	out, ok := appendStreamHoleWithOldRefs(sc.valueBuf, *stream, hole, row, vccRefs)
	if !ok {
		return CompactPointValue{}, false
	}
	sc.valueBuf = out
	return parseCompactPointScalar(out[start:], sc.KeepRaw)
}

func decodeCompactPointStreamRawInto(src []byte, dictCount, dirEnd, dataStart, row int, dict *TableDict, sc *CompactPointScratch, out *CompactPointValue) bool {
	kind := src[0]
	width := src[1]
	count := int(binary.LittleEndian.Uint32(src[4:]))
	if row < 0 || row >= count {
		return false
	}
	data := src[dataStart:]
	switch kind {
	case compactStreamFOR:
		if len(data) < 8 {
			return false
		}
		base := int64(binary.LittleEndian.Uint64(data))
		iv := base + int64(compactReadBits(data[8:], row*int(width), int(width)))
		*out = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
		return true
	case compactStreamPrefixInt:
		if dictCount == 2 && dirEnd == compactStreamHeader+4 && len(data) == 18 {
			mode := data[0]
			if mode == 2 && dataStart == dirEnd && binary.LittleEndian.Uint32(src[compactStreamHeader:]) == 0 {
				// Bare unpadded linear PrefixInt: avoid dictionaryEntry calls, division,
				// and constructing a full compactStreamView.
				if iv, ok := evalLinearPrefixIntSafe(data, count, row); ok {
					*out = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
					return true
				}
			} else if mode == 3 && dataStart == dirEnd && binary.LittleEndian.Uint32(src[compactStreamHeader:]) == 0 {
				// Bare fixed-width linear PrefixInt (no zero padding needed on endpoints).
				padWidth := int(data[1])
				if padWidth > 0 && padWidth <= 19 {
					if first, step, ok := evalLinearPrefixIntBounds(data, count); ok {
						last := first
						if count > 1 {
							last += step * int64(count-1)
						}
						if canonicalIntRenderedLen(first) == padWidth && canonicalIntRenderedLen(last) == padWidth {
							*out = CompactPointValue{Kind: CompactPointInt64, IntVal: first + int64(row)*step}
							return true
						}
					}
				}
			} else if mode == 3 && dataStart > dirEnd {
				// Fixed-width zero-padded linear PrefixInt string with plain JSON affixes:
				// render directly into valueBuf and skip parseCompactPointRaw scanning.
				pEnd := int(binary.LittleEndian.Uint16(src[compactStreamHeader:]))
				sEnd := int(binary.LittleEndian.Uint16(src[compactStreamHeader+2:]))
				dictLen := dataStart - dirEnd
				if pEnd <= sEnd && sEnd == dictLen {
					prefix := src[dirEnd : dirEnd+pEnd]
					suffix := src[dirEnd+pEnd : dataStart]
					padWidth := int(data[1])
					if padWidth > 0 && padWidth <= 20 && isPlainJSONStringParts(prefix, nil, suffix) {
						if iv, ok := evalLinearPrefixIntSafe(data, count, row); ok && iv >= 0 {
							start := len(sc.valueBuf)
							total := len(prefix) + padWidth + len(suffix)
							if cap(sc.valueBuf)-start < total {
								sc.valueBuf = slices.Grow(sc.valueBuf, total)
							}
							buf := sc.valueBuf[:start+total]
							if len(prefix) <= 8 {
								for i, b := range prefix {
									buf[start+i] = b
								}
							} else {
								copy(buf[start:], prefix)
							}
							u := uint64(iv)
							floor := start + len(prefix)
							pos := floor + padWidth
							for pos-floor >= 2 {
								pair := u % 100
								u /= 100
								pos -= 2
								buf[pos] = canonicalDecimalPairs[pair*2]
								buf[pos+1] = canonicalDecimalPairs[pair*2+1]
							}
							if pos > floor {
								buf[floor] = byte('0' + u%10)
								u /= 10
							}
							if u == 0 {
								if len(suffix) == 1 {
									buf[floor+padWidth] = suffix[0]
								} else {
									copy(buf[floor+padWidth:], suffix)
								}
								sc.valueBuf = buf
								raw := buf[start:]
								*out = CompactPointValue{Kind: CompactPointString, Text: raw[1 : len(raw)-1], Raw: raw}
								return true
							}
						}
					}
				}
			}
		}
	case compactStreamDictionary:
		id := int(compactReadBits(data, row*int(width), int(width)))
		if id < 0 || id >= dictCount {
			return false
		}
		dictDir := src[compactStreamHeader:dirEnd]
		dStart := uint32(0)
		if id != 0 {
			dStart = uint32(binary.LittleEndian.Uint16(dictDir[(id-1)*2:]))
		}
		dEnd := uint32(binary.LittleEndian.Uint16(dictDir[id*2:]))
		dictLen := uint32(dataStart - dirEnd)
		if dEnd < dStart || dEnd > dictLen {
			return false
		}
		raw := src[dirEnd+int(dStart) : dirEnd+int(dEnd)]
		// Fast path for single-digit integers, null, and booleans without calling
		// parseCompactPointScalar.
		switch len(raw) {
		case 1:
			if c := raw[0]; c >= '0' && c <= '9' {
				*out = CompactPointValue{Kind: CompactPointInt64, IntVal: int64(c - '0')}
				return true
			}
		case 4:
			if raw[0] == 'n' && raw[1] == 'u' && raw[2] == 'l' && raw[3] == 'l' {
				*out = CompactPointValue{Kind: CompactPointNull, Raw: compactJSONNull}
				return true
			}
			if raw[0] == 't' && raw[1] == 'r' && raw[2] == 'u' && raw[3] == 'e' {
				*out = CompactPointValue{Kind: CompactPointBool, BoolVal: true, Raw: compactJSONTrue}
				return true
			}
		case 5:
			if raw[0] == 'f' && raw[1] == 'a' && raw[2] == 'l' && raw[3] == 's' && raw[4] == 'e' {
				*out = CompactPointValue{Kind: CompactPointBool, BoolVal: false, Raw: compactJSONFalse}
				return true
			}
		}
		val, ok := parseCompactPointScalar(raw, sc.KeepRaw)
		if !ok {
			return false
		}
		switch val.Kind {
		case CompactPointString, CompactPointRaw:
			start := len(sc.valueBuf)
			sc.valueBuf = append(sc.valueBuf, raw...)
			copied := sc.valueBuf[start:]
			val.Raw = copied
			if val.Kind == CompactPointString {
				val.Text = copied[1 : len(copied)-1]
			}
		case CompactPointNull:
			val.Raw = compactJSONNull
		case CompactPointBool:
			if val.BoolVal {
				val.Raw = compactJSONTrue
			} else {
				val.Raw = compactJSONFalse
			}
		case CompactPointInt64:
			val.Raw = nil
		}
		*out = val
		return true
	case compactStreamDeltaPack:
		sv := compactStreamView{kind: kind, width: width, count: count, data: data}
		if iv, ok := packedDeltaIntegerFast(sv, row); ok {
			*out = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
			return true
		}
		return false
	case compactStreamDelta:
		sv := compactStreamView{kind: kind, width: width, count: count, data: data}
		if iv, ok := sv.restartInteger(row, 0); ok {
			*out = CompactPointValue{Kind: CompactPointInt64, IntVal: iv}
			return true
		}
		return false
	}
	sv := compactStreamView{
		kind:      kind,
		width:     width,
		count:     count,
		dictCount: dictCount,
		dictDir:   src[compactStreamHeader:dirEnd],
		dictData:  src[dirEnd:dataStart],
		data:      data,
		encoded:   len(src),
		dict:      dict,
	}
	val, ok := decodeCompactPointCell(&sv, row, sc)
	if !ok {
		return false
	}
	*out = val
	return true
}

func evalLinearPrefixIntBounds(data []byte, count int) (first, step int64, ok bool) {
	firstBits := binary.LittleEndian.Uint64(data[2:])
	if firstBits > math.MaxInt64 {
		return 0, 0, false
	}
	first = int64(firstBits)
	step = int64(binary.LittleEndian.Uint64(data[10:]))
	if count > 1 {
		steps := uint64(count - 1)
		if step > 0 {
			hi, lo := bits.Mul64(uint64(step), steps)
			if hi != 0 || lo > math.MaxInt64-uint64(first) {
				return 0, 0, false
			}
		} else if step < 0 {
			if step == math.MinInt64 {
				return 0, 0, false
			}
			hi, lo := bits.Mul64(uint64(-step), steps)
			if hi != 0 || lo > uint64(first) {
				return 0, 0, false
			}
		}
	}
	return first, step, true
}

func evalLinearPrefixIntSafe(data []byte, count, row int) (int64, bool) {
	first, step, ok := evalLinearPrefixIntBounds(data, count)
	if !ok {
		return 0, false
	}
	return first + int64(row)*step, true
}

func decodeCompactPointCell(stream *compactStreamView, row int, sc *CompactPointScratch) (CompactPointValue, bool) {
	// Fast direct int64 decode for pure numeric streams without ASCII formatting.
	switch stream.kind {
	case compactStreamFOR:
		if len(stream.data) < 8 {
			return CompactPointValue{}, false
		}
		base := int64(binary.LittleEndian.Uint64(stream.data))
		iv := base + int64(compactReadBits(stream.data[8:], row*int(stream.width), int(stream.width)))
		return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
	case compactStreamDelta:
		if iv, ok := stream.restartInteger(row, 0); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
		}
		return CompactPointValue{}, false
	case compactStreamDeltaPack:
		if iv, ok := packedDeltaIntegerFast(*stream, row); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
		}
		return CompactPointValue{}, false
	case compactStreamRankAffine:
		if stream.rankAffineIsNumber() {
			if iv, ok := stream.rankAffineInteger(row); ok {
				return CompactPointValue{Kind: CompactPointInt64, IntVal: iv}, true
			}
			return CompactPointValue{}, false
		}
	case compactStreamPrefixInt:
		if first, step, ok := barePrefixIntegerArithmeticFast(stream); ok {
			return CompactPointValue{Kind: CompactPointInt64, IntVal: first + int64(row)*step}, true
		}
	}

	start := len(sc.valueBuf)
	out, ok := stream.appendValue(sc.valueBuf, row)
	if !ok {
		return CompactPointValue{}, false
	}
	sc.valueBuf = out
	return parseCompactPointScalar(out[start:], sc.KeepRaw)
}

// barePrefixIntegerArithmeticFast validates bare linear PrefixInt descriptors
// using bits.Mul64 instead of 64-bit integer division.
func barePrefixIntegerArithmeticFast(v *compactStreamView) (first, step int64, supported bool) {
	if v.kind != compactStreamPrefixInt || v.count < 0 || v.dictCount != 2 || len(v.dictDir) != 4 ||
		binary.LittleEndian.Uint32(v.dictDir) != 0 || len(v.data) != 18 {
		return 0, 0, false
	}
	mode := v.data[0]
	if mode != 2 && mode != 3 {
		return 0, 0, false
	}
	firstBits := binary.LittleEndian.Uint64(v.data[2:])
	if firstBits > math.MaxInt64 {
		return 0, 0, false
	}
	first = int64(firstBits)
	step = int64(binary.LittleEndian.Uint64(v.data[10:]))
	if v.count > 1 {
		steps := uint64(v.count - 1)
		if step > 0 {
			hi, lo := bits.Mul64(uint64(step), steps)
			if hi != 0 || lo > math.MaxInt64-uint64(first) {
				return 0, 0, false
			}
		} else if step < 0 {
			if step == math.MinInt64 {
				return 0, 0, false
			}
			hi, lo := bits.Mul64(uint64(-step), steps)
			if hi != 0 || lo > uint64(first) {
				return 0, 0, false
			}
		}
	}
	if mode == 3 {
		width := int(v.data[1])
		if width <= 0 || width > 19 {
			return 0, 0, false
		}
		if v.count > 0 {
			last := first
			if v.count > 1 {
				last += step * int64(v.count-1)
			}
			if canonicalIntRenderedLen(first) != width || canonicalIntRenderedLen(last) != width {
				return 0, 0, false
			}
		}
	}
	return first, step, true
}

// parseCompactPointScalar is parseCompactPointRaw, which may keep what that
// declines as it is.
func parseCompactPointScalar(raw []byte, keepRaw bool) (CompactPointValue, bool) {
	v, ok := parseCompactPointRaw(raw)
	if !ok && keepRaw && len(raw) != 0 {
		return CompactPointValue{Kind: CompactPointRaw, Raw: raw}, true
	}
	return v, ok
}

func parseCompactPointRaw(raw []byte) (CompactPointValue, bool) {
	if len(raw) == 0 {
		return CompactPointValue{}, false
	}
	switch raw[0] {
	case '"':
		// Reject escaped strings cleanly so full JSON decoder handles unescaping.
		if len(raw) < 2 || raw[len(raw)-1] != '"' {
			return CompactPointValue{}, false
		}
		inner := raw[1 : len(raw)-1]
		i := 0
		for ; i+8 <= len(inner); i += 8 {
			w := binary.LittleEndian.Uint64(inner[i : i+8])
			xq := w ^ 0x2222222222222222
			xb := w ^ 0x5c5c5c5c5c5c5c5c
			bad := (((w - 0x2020202020202020) &^ w) |
				((xq - 0x0101010101010101) &^ xq) |
				((xb - 0x0101010101010101) &^ xb)) & 0x8080808080808080
			if bad != 0 {
				return CompactPointValue{}, false
			}
		}
		for ; i < len(inner); i++ {
			c := inner[i]
			if c == '\\' || c < 0x20 || c == '"' {
				return CompactPointValue{}, false
			}
		}
		return CompactPointValue{Kind: CompactPointString, Text: inner, Raw: raw}, true
	case 't':
		if len(raw) == 4 && raw[1] == 'r' && raw[2] == 'u' && raw[3] == 'e' {
			return CompactPointValue{Kind: CompactPointBool, BoolVal: true, Raw: raw}, true
		}
		return CompactPointValue{}, false
	case 'f':
		if len(raw) == 5 && raw[1] == 'a' && raw[2] == 'l' && raw[3] == 's' && raw[4] == 'e' {
			return CompactPointValue{Kind: CompactPointBool, BoolVal: false, Raw: raw}, true
		}
		return CompactPointValue{}, false
	case 'n':
		if len(raw) == 4 && raw[1] == 'u' && raw[2] == 'l' && raw[3] == 'l' {
			return CompactPointValue{Kind: CompactPointNull, Raw: raw}, true
		}
		return CompactPointValue{}, false
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		neg := false
		j := 0
		if raw[0] == '-' {
			neg = true
			j = 1
		}
		if j >= len(raw) || (len(raw)-j > 1 && raw[j] == '0') {
			return CompactPointValue{}, false
		}
		var mag uint64
		const (
			maxNeg      = uint64(1) << 63
			maxNegDiv10 = maxNeg / 10
			maxNegMod10 = maxNeg % 10
		)
		for ; j < len(raw); j++ {
			c := raw[j]
			if c < '0' || c > '9' {
				return CompactPointValue{}, false
			}
			d := uint64(c - '0')
			if mag > maxNegDiv10 || (mag == maxNegDiv10 && d > maxNegMod10) {
				return CompactPointValue{}, false
			}
			mag = mag*10 + d
		}
		var v int64
		if neg {
			if mag == maxNeg {
				v = math.MinInt64
			} else if mag == 0 {
				return CompactPointValue{}, false
			} else {
				v = -int64(mag)
			}
		} else {
			if mag > math.MaxInt64 {
				return CompactPointValue{}, false
			}
			v = int64(mag)
		}
		return CompactPointValue{Kind: CompactPointInt64, IntVal: v, Raw: raw}, true
	default:
		return CompactPointValue{}, false
	}
}

// packedDeltaIntegerFast decodes a single compactStreamDeltaPack row using a
// rolling 64-bit little-endian word loader instead of per-row compactReadBits.
func packedDeltaIntegerFast(v compactStreamView, row int) (int64, bool) {
	if v.kind != compactStreamDeltaPack || row < 0 || row >= v.count {
		return 0, false
	}
	block := row / compactStreamRestart
	cursor := int(binary.LittleEndian.Uint32(v.data[block*4:]))
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	steps := row - block*compactStreamRestart
	if steps == 0 {
		return value, true
	}
	width := int(v.data[cursor+8])
	if width == 0 {
		return value, true
	}
	packed := v.data[cursor+9:]
	if width <= 32 {
		mask := (uint64(1) << uint(width)) - 1
		uWidth := uint(width)
		bitPos := 0
		var word uint64
		bitsLeft := 0
		for i := 0; i < steps; i++ {
			if bitsLeft < width {
				byteOff := bitPos >> 3
				if byteOff+8 <= len(packed) {
					word = binary.LittleEndian.Uint64(packed[byteOff:]) >> uint(bitPos&7)
					bitsLeft = 64 - (bitPos & 7)
				} else {
					u := compactReadBits(packed, bitPos, width)
					value += int64(u>>1) ^ -int64(u&1)
					bitPos += width
					bitsLeft = 0
					continue
				}
			}
			u := word & mask
			value += int64(u>>1) ^ -int64(u&1)
			word >>= uWidth
			bitsLeft -= width
			bitPos += width
		}
		return value, true
	}
	return v.packedDeltaIntegerAt(row, 0)
}
