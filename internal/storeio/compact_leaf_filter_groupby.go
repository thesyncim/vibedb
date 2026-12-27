package storeio

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
)

const (
	// MaxLateMatGroupCardinality bounds the flat hash-free per-leaf array.
	MaxLateMatGroupCardinality = 4096
	// MaxLateMatGroupAggs bounds inline pointer-free accumulators per group.
	MaxLateMatGroupAggs = 8
	// groupGlobalTableSlots is a power-of-two open-addressed pointer-free table
	// (50% load supports up to 4096 active global groups with zero Go maps).
	groupGlobalTableSlots = 8192
)

// LeafGroupKey describes the single GROUP BY column for ExecuteLateMatGroupBy.
type LeafGroupKey struct {
	Key     []byte
	MaxCard int // 0 defaults to MaxLateMatGroupCardinality (4096)
}

// LeafGroupRow holds one aggregated group produced by ExecuteLateMatGroupBy.
// For dictionary/string keys, KeyRaw holds the exact JSON spelling bytes (or is
// nil when IsNull is true). For integer FOR/PrefixInt keys, IsIntKey is true
// and KeyInt holds the exact signed int64 value.
type LeafGroupRow struct {
	IsNull   bool
	IsIntKey bool
	KeyInt   int64
	KeyRaw   []byte
	KeyOff   int32
	KeyLen   int32
	Matched  int64
	Aggs     [MaxLateMatGroupAggs]LeafAggAcc
}

type leafGroupLocalSlot struct {
	stamp   uint32
	matched int64
	aggs    [MaxLateMatGroupAggs]LeafAggAcc
}

// GroupByScratch holds reusable caller-owned, pointer-free flat arrays so
// hash-free compressed GROUP BY performs zero heap allocations when warm and
// zero Go map / GC overhead.
type GroupByScratch struct {
	// Per-leaf flat code-indexed array (reset in O(1) via localGen++!).
	localGen    uint32
	local       []leafGroupLocalSlot
	activeCodes [MaxLateMatGroupCardinality]uint32
	activeCount int
	// Global cross-leaf open-addressed tables (zero Go maps!):
	// integer keys use the flat L1 table; byte/string keys use pointer-free
	// 8-way carry-free SWAR bytemap.Table[int32] (Wyhash-style hashing).
	table     [groupGlobalTableSlots]int32 // 0 = empty, else 1-based index into Groups
	usedSlots [MaxLateMatGroupCardinality]uint16
	usedCount int
	byteTable bytemap.Table[int32]
	Groups    []LeafGroupRow
	keyBuf    []byte
	nullIdx   int32 // -1 if no NULL group yet
	LateMat   LateMatScratch
	aggCount  int
}

// Reset clears accumulated groups for a new query while retaining slice capacity.
func (g *GroupByScratch) Reset(aggCount int) {
	if g == nil {
		return
	}
	// Clear ONLY occupied open-addressed table slots in O(active groups) instead of 32 KB memclr!
	for i := range g.usedCount {
		g.table[g.usedSlots[i]] = 0
	}
	g.usedCount = 0
	g.byteTable.Reset()
	g.Groups = g.Groups[:0]
	g.keyBuf = g.keyBuf[:0]
	g.nullIdx = -1
	g.aggCount = aggCount
}

// Close releases the internal bytemap table and detaches all scratch slices.
// Safe to call multiple times.
func (g *GroupByScratch) Close() error {
	if g == nil {
		return nil
	}
	for i := range g.usedCount {
		g.table[g.usedSlots[i]] = 0
	}
	g.usedCount = 0
	g.activeCount = 0
	g.localGen = 0
	g.local = nil
	g.Groups = nil
	g.keyBuf = nil
	g.nullIdx = -1
	g.aggCount = 0
	return g.byteTable.Close()
}

// Finalize populates Group.KeyRaw slices from g.keyBuf after all leaves are
// merged (safe across keyBuf growth during accumulation).
func (g *GroupByScratch) Finalize() []LeafGroupRow {
	for i := range g.Groups {
		r := &g.Groups[i]
		if !r.IsNull && !r.IsIntKey && r.KeyLen > 0 {
			r.KeyRaw = g.keyBuf[r.KeyOff : r.KeyOff+r.KeyLen]
		} else {
			r.KeyRaw = nil
		}
	}
	return g.Groups
}

func (g *GroupByScratch) nextLocalGen() uint32 {
	g.localGen++
	if g.localGen == 0 {
		clear(g.local)
		g.localGen = 1
	}
	g.activeCount = 0
	return g.localGen
}

func (g *GroupByScratch) growLocal(need int) {
	target := 256
	if need >= target {
		target = 1024
	}
	if need >= target {
		target = MaxLateMatGroupCardinality
	}
	if target > MaxLateMatGroupCardinality {
		target = MaxLateMatGroupCardinality
	}
	next := make([]leafGroupLocalSlot, target)
	copy(next, g.local)
	g.local = next
}

func (g *GroupByScratch) touchLocal(code uint32, gen uint32) *leafGroupLocalSlot {
	if int(code) >= len(g.local) {
		g.growLocal(int(code))
	}
	sl := &g.local[code]
	if sl.stamp != gen {
		sl.stamp = gen
		sl.matched = 0
		for a := range g.aggCount {
			sl.aggs[a] = LeafAggAcc{}
		}
		g.activeCodes[g.activeCount] = code
		g.activeCount++
	}
	return sl
}

func groupKeyHash(isNull, isInt bool, keyInt int64, keyRaw []byte) uint64 {
	if isNull {
		return 0x9e3779b97f4a7c15
	}
	if isInt {
		x := uint64(keyInt)
		x ^= x >> 30
		x *= 0xbf58476d1ce4e5b9
		x ^= x >> 27
		x *= 0x94d049bb133111eb
		return x ^ (x >> 31)
	}
	var h uint64 = 14695981039346656037
	for _, b := range keyRaw {
		h = (h ^ uint64(b)) * 1099511628211
	}
	return h
}

func (g *GroupByScratch) mergeGroup(
	isNull, isInt bool,
	keyInt int64,
	keyRaw []byte,
	matched int64,
	aggs *[MaxLateMatGroupAggs]LeafAggAcc,
	specs []LeafAggSpec,
	maxCard int,
) bool {
	if isNull {
		if g.nullIdx >= 0 {
			dst := &g.Groups[g.nullIdx]
			dst.Matched += matched
			return mergeGroupAggs(&dst.Aggs, aggs, specs)
		}
		if len(g.Groups) >= maxCard {
			return false
		}
		g.nullIdx = int32(len(g.Groups))
		g.Groups = append(g.Groups, LeafGroupRow{IsNull: true, Matched: matched, Aggs: *aggs})
		return true
	}
	if !isInt {
		if idx, ok := g.byteTable.Get(keyRaw); ok {
			dst := &g.Groups[idx]
			dst.Matched += matched
			return mergeGroupAggs(&dst.Aggs, aggs, specs)
		}
		if len(g.Groups) >= maxCard {
			return false
		}
		idx := int32(len(g.Groups))
		row := LeafGroupRow{
			KeyOff:  int32(len(g.keyBuf)),
			KeyLen:  int32(len(keyRaw)),
			Matched: matched,
			Aggs:    *aggs,
		}
		g.keyBuf = append(g.keyBuf, keyRaw...)
		g.Groups = append(g.Groups, row)
		g.byteTable.Put(keyRaw, idx)
		return true
	}
	h := groupKeyHash(false, true, keyInt, nil)
	slot := int(h & (groupGlobalTableSlots - 1))
	for {
		entry := g.table[slot]
		if entry == 0 {
			if len(g.Groups) >= maxCard {
				return false
			}
			g.Groups = append(g.Groups, LeafGroupRow{
				IsIntKey: true,
				KeyInt:   keyInt,
				Matched:  matched,
				Aggs:     *aggs,
			})
			g.table[slot] = int32(len(g.Groups))
			g.usedSlots[g.usedCount] = uint16(slot)
			g.usedCount++
			return true
		}
		idx := entry - 1
		dst := &g.Groups[idx]
		if !dst.IsNull && dst.IsIntKey && dst.KeyInt == keyInt {
			dst.Matched += matched
			return mergeGroupAggs(&dst.Aggs, aggs, specs)
		}
		slot = (slot + 1) & (groupGlobalTableSlots - 1)
	}
}

func mergeGroupAggs(dst, src *[MaxLateMatGroupAggs]LeafAggAcc, specs []LeafAggSpec) bool {
	for a := range specs {
		switch specs[a].Op {
		case LeafAggCountStar, LeafAggCount:
			dst[a].Count += src[a].Count
		case LeafAggSumInt, LeafAggSumDecimal:
			if !src[a].HasValue {
				continue
			}
			dst[a].Scale = src[a].Scale
			if !dst[a].HasValue {
				dst[a].HasValue = true
				dst[a].IntVal = src[a].IntVal
				continue
			}
			s, ok := checkedAddInt64(dst[a].IntVal, src[a].IntVal)
			if !ok {
				return false
			}
			dst[a].IntVal = s
		case LeafAggMinInt, LeafAggMinDecimal:
			if !src[a].HasValue {
				continue
			}
			dst[a].Scale = src[a].Scale
			if !dst[a].HasValue || src[a].IntVal < dst[a].IntVal {
				dst[a].HasValue = true
				dst[a].IntVal = src[a].IntVal
			}
		case LeafAggMaxInt, LeafAggMaxDecimal:
			if !src[a].HasValue {
				continue
			}
			dst[a].Scale = src[a].Scale
			if !dst[a].HasValue || src[a].IntVal > dst[a].IntVal {
				dst[a].HasValue = true
				dst[a].IntVal = src[a].IntVal
			}
		default:
			return false
		}
	}
	return true
}

// ExecuteLateMatGroupBy runs a zero-decode hash-free GROUP BY directly over one
// CompactPrimaryStripeView into gs, decoding group key bytes ONLY ONCE per
// active group at the very end of the leaf.
//
// Supported grouping encodings:
//   - compactStreamDictionary (dictCount <= maxCard)
//   - compactStreamFOR (unsigned delta domain 1<<width <= maxCard)
//   - compactStreamPrefixInt (bare linear domain (n) <= maxCard)
//   - absent key (all matching rows placed in the SQL NULL group)
//
// Returns (matched, supported, err). Fails closed (supported=false) on overflow
// rows, >MaxLateMatGroupAggs, cardinality > maxCard, int64 sum overflow, or
// unsupported value encodings.
func (v *CompactPrimaryStripeView) ExecuteLateMatGroupBy(
	query *LeafQuery,
	group LeafGroupKey,
	specs []LeafAggSpec,
	gs *GroupByScratch,
) (matched int, supported bool, err error) {
	return v.executeLateMatGroupBy(query, group, specs, nil, gs)
}

// ExecuteLateMatGroupByWithJoinFilter is ExecuteLateMatGroupBy with a pushed-down
// JoinKeyFilter (DenseDomainFilter or L1 SplitBlockBloom64) evaluated directly
// on encoded dictionary entries, FOR integers, or PrefixInt keys before any
// aggregate/payload columns are decoded.
func (v *CompactPrimaryStripeView) ExecuteLateMatGroupByWithJoinFilter(
	query *LeafQuery,
	group LeafGroupKey,
	specs []LeafAggSpec,
	filter *JoinKeyFilter,
	gs *GroupByScratch,
) (matched int, supported bool, err error) {
	return v.executeLateMatGroupBy(query, group, specs, filter, gs)
}

func (v *CompactPrimaryStripeView) executeLateMatGroupBy(
	query *LeafQuery,
	group LeafGroupKey,
	specs []LeafAggSpec,
	filter *JoinKeyFilter,
	gs *GroupByScratch,
) (matched int, supported bool, err error) {
	if v == nil || gs == nil || len(specs) > MaxLateMatGroupAggs {
		return 0, false, nil
	}
	sc := &gs.LateMat
	if !sc.begin(query) {
		return 0, false, nil
	}
	if v.rows == 0 {
		return 0, true, nil
	}
	if len(v.overflow) != 0 {
		return 0, false, nil
	}
	// Currently specialized on single-shape standard leaves (zero JSON parse via hole cache).
	if v.hasUnion || v.shapeCount != 1 {
		return 0, false, nil
	}
	maxCard := group.MaxCard
	if maxCard <= 0 || maxCard > MaxLateMatGroupCardinality {
		maxCard = MaxLateMatGroupCardinality
	}
	var preds, orPreds []LeafPredicate
	if query != nil {
		preds = query.Preds
		orPreds = query.OrPreds
	}
	if !v.templateMayMatch(preds, orPreds) {
		sc.SkippedByTemplate = true
		return 0, true, nil
	}

	entry, ok := v.standardFilterShape(sc)
	if !ok {
		return 0, false, nil
	}
	// Resolve the group key alongside the aggregate columns in one pass.
	var extSpecs [MaxLateMatGroupAggs + 1]LeafAggSpec
	copy(extSpecs[:len(specs)], specs)
	extSpecs[len(specs)] = LeafAggSpec{Op: LeafAggCount, Key: group.Key}
	if !resolveStandardAggHolesCached(entry, preds, orPreds, extSpecs[:len(specs)+1], sc) {
		return 0, false, nil
	}
	if !sc.orderPredicates(preds, &sc.pred.aggHoles) {
		return 0, true, nil
	}

	grpHole := sc.tplAggHoles[len(specs)]
	gs.aggCount = len(specs)

	// A missing key and a constant each produce at most one group.
	// Missing keys and literal null both form the SQL NULL group.
	if grpHole < 0 {
		var raw []byte
		if grpHole == -2 {
			raw = sc.tplConstants.value(len(specs))
		}
		isNull := grpHole == -1 || bytes.Equal(raw, []byte("null"))
		var keyInt int64
		var isInt bool
		if !isNull {
			keyInt, isInt = CanonicalIntValue(raw)
		}
		if filter.Active() && (isNull || (isInt && !filter.MayContainInt64(keyInt)) ||
			(!isInt && !filter.MayContainBytes(raw))) {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
		var aggs [MaxLateMatGroupAggs]LeafAggAcc
		m, ok, err := v.ExecuteLateMatAgg(query, specs, aggs[:len(specs)], sc)
		if err != nil || !ok || m == 0 {
			return m, ok, err
		}
		if !gs.mergeGroup(isNull, isInt, keyInt, raw, int64(m), &aggs, specs, maxCard) {
			return 0, false, nil
		}
		return m, true, nil
	}

	grpStream, ok := compactProjectionStreamAt(entry, grpHole, entry.rows)
	if !ok {
		return 0, false, nil
	}
	// Bound the local array by the domain of the encoded group key.
	kind := grpStream.kind
	var needLocal int
	var forBase int64
	var pFirst, pStep int64
	switch kind {
	case compactStreamDictionary:
		if grpStream.dictCount <= 0 || grpStream.dictCount > maxCard {
			return 0, false, nil
		}
		needLocal = grpStream.dictCount
	case compactStreamCrossFD:
		if !sc.vccRefValid || grpStream.dictCount <= 0 || grpStream.dictCount > maxCard || len(grpStream.data) < vccCrossFDHdrBytes {
			return 0, false, nil
		}
		needLocal = grpStream.dictCount
	case compactStreamFOR:
		if grpStream.dictCount != 0 || len(grpStream.dictDir) != 0 || len(grpStream.dictData) != 0 ||
			!grpStream.validIntegerFORData() || grpStream.width > 12 {
			return 0, false, nil
		}
		if (1 << grpStream.width) > maxCard {
			return 0, false, nil
		}
		forBase = int64(binary.LittleEndian.Uint64(grpStream.data))
		if grpStream.width > 0 {
			maxDelta := (uint64(1) << grpStream.width) - 1
			if forBase >= 0 && maxDelta > uint64(math.MaxInt64)-uint64(forBase) {
				return 0, false, nil
			}
		}
		needLocal = 1 << grpStream.width
	case compactStreamPrefixInt:
		f, s, pOK := grpStream.barePrefixIntegerArithmetic()
		if !pOK || s < 0 || v.rows > maxCard {
			return 0, false, nil
		}
		pFirst, pStep = f, s
		needLocal = v.rows
	default:
		return 0, false, nil
	}

	// Push down JoinKeyFilter directly onto encoded group codes/domains before
	// scanning rows or decoding any predicate/aggregate payload columns.
	useJoinFilter := filter.Active()
	var allowedCodes [MaxLateMatGroupCardinality / 64]uint64
	if useJoinFilter {
		if filter.empty {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
		anyAllowed := false
		switch kind {
		case compactStreamDictionary, compactStreamCrossFD:
			for id := range grpStream.dictCount {
				raw, dOK := grpStream.dictionaryEntry(id)
				if !dOK {
					return 0, false, nil
				}
				if bytes.Equal(raw, []byte("null")) {
					continue
				}
				var keep bool
				if iv, iOK := CanonicalIntValue(raw); iOK {
					keep = filter.MayContainInt64(iv)
				} else {
					keep = filter.MayContainBytes(raw)
				}
				if keep {
					allowedCodes[id>>6] |= uint64(1) << (uint(id) & 63)
					anyAllowed = true
				}
			}
		case compactStreamFOR:
			domain := 1 << grpStream.width
			forMax := forBase + int64(domain-1)
			if !filter.MayOverlapInt64Range(forBase, forMax) {
				sc.SkippedByTemplate = true
				return 0, true, nil
			}
			for id := range domain {
				if filter.MayContainInt64(forBase + int64(id)) {
					allowedCodes[id>>6] |= uint64(1) << (uint(id) & 63)
					anyAllowed = true
				}
			}
		case compactStreamPrefixInt:
			if pStep == 0 || (v.rows > 1 && pFirst >= 0 && int64(v.rows-1) <= (math.MaxInt64-pFirst)/pStep) {
				lastVal := pFirst + int64(v.rows-1)*pStep
				if !filter.MayOverlapInt64Range(pFirst, lastVal) {
					sc.SkippedByTemplate = true
					return 0, true, nil
				}
			}
			for id := range v.rows {
				if filter.MayContainInt64(pFirst + int64(id)*pStep) {
					allowedCodes[id>>6] |= uint64(1) << (uint(id) & 63)
					anyAllowed = true
				}
			}
		}
		if !anyAllowed {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}

	if needLocal > len(gs.local) {
		gs.growLocal(needLocal - 1)
	}

	gen := gs.nextLocalGen()
	var aggOpened bool
	var aggStreams [MaxLateMatGroupAggs]compactStreamView

	selection := leafSelection{view: v, sc: sc, lazy: &entry}
	for base := 0; base < v.rows; base += 256 {
		chunkRows := min(256, v.rows-base)
		var mask leafSelMask
		if !selection.selectChunk(preds, orPreds, base, chunkRows, &mask) {
			return 0, false, nil
		}
		if mask.isZero() {
			continue
		}

		if useJoinFilter {
			// Reject non-matching rows directly on encoded group codes before
			// decoding any aggregate/payload columns.
			wBits := int(grpStream.width)
			aw := mask.activeWords()
			for wi := range aw {
				w := mask.words[wi]
				kept := uint64(0)
				for w != 0 {
					bit := bits.TrailingZeros64(w)
					w &= w - 1
					row := base + wi*64 + bit
					var code uint32
					switch kind {
					case compactStreamDictionary:
						if wBits == 8 {
							code = uint32(grpStream.data[row])
						} else if wBits == 0 {
							code = 0
						} else {
							code = uint32(compactReadBits(grpStream.data, row*wBits, wBits))
						}
					case compactStreamCrossFD:
						bID, bOK := decodeCrossFDValueIDAt(&grpStream, &sc.vccRefs, sc.vccRefCount, row)
						if !bOK {
							return 0, false, nil
						}
						code = uint32(bID)
					case compactStreamFOR:
						if wBits == 0 {
							code = 0
						} else if wBits == 8 {
							code = uint32(grpStream.data[8+row])
						} else {
							code = uint32(compactReadBits(grpStream.data[8:], row*wBits, wBits))
						}
					case compactStreamPrefixInt:
						code = uint32(row)
					}
					if (allowedCodes[code>>6]>>(uint(code)&63))&1 != 0 {
						kept |= uint64(1) << uint(bit)
					}
				}
				mask.words[wi] = kept
			}
			if mask.isZero() {
				sc.ShortCircuited = true
				continue
			}
		}

		surv := mask.count()
		matched += surv
		fullChunk := surv == chunkRows

		// All aggregate columns are needed once a row survives both filters.
		if !aggOpened {
			for a := range specs {
				hole := sc.tplAggHoles[a]
				if hole < 0 || specs[a].Op == LeafAggCountStar {
					continue
				}
				st, ok := compactProjectionStreamAt(entry, hole, entry.rows)
				if !ok {
					return 0, false, nil
				}
				aggStreams[a] = st
			}
			aggOpened = true
		}

		// Reuse one array of group codes across all aggregate columns.
		if fullChunk && kind != compactStreamPrefixInt {
			var codes [256]uint32
			if !gs.decodeFullGroupCodes(&grpStream, base, gen, codes[:chunkRows]) ||
				!gs.aggregateGroupColumns(base, codes[:chunkRows], specs, &aggStreams) {
				return 0, false, nil
			}
			continue
		}

		// Process selected rows and PrefixInt keys individually.
		aw := mask.activeWords()
		wBits := int(grpStream.width)
		for wi := range aw {
			w := mask.words[wi]
			for w != 0 {
				bit := bits.TrailingZeros64(w)
				w &= w - 1
				row := base + wi*64 + bit
				var code uint32
				switch kind {
				case compactStreamDictionary:
					if wBits == 8 {
						code = uint32(grpStream.data[row])
					} else {
						code = uint32(compactReadBits(grpStream.data, row*wBits, wBits))
					}
				case compactStreamCrossFD:
					bID, bOK := decodeCrossFDValueIDAt(&grpStream, &sc.vccRefs, sc.vccRefCount, row)
					if !bOK {
						return 0, false, nil
					}
					code = uint32(bID)
				case compactStreamFOR:
					if wBits == 0 {
						code = 0
					} else {
						code = uint32(compactReadBits(grpStream.data[8:], row*wBits, wBits))
					}
				case compactStreamPrefixInt:
					code = uint32(row)
				}
				sl := gs.touchLocal(code, gen)
				sl.matched++
				for a := range specs {
					sp := &specs[a]
					if sp.Op == LeafAggCountStar {
						sl.aggs[a].Count++
						continue
					}
					hole := sc.tplAggHoles[a]
					if hole == -1 {
						continue
					}
					if hole == -2 {
						if !aggRawValue(sp, sc.tplConstants.value(a), &sl.aggs[a]) {
							return 0, false, nil
						}
						continue
					}
					if !aggGroupRow(&aggStreams[a], sp, row, &sl.aggs[a], sc) {
						return 0, false, nil
					}
				}
			}
		}
	}

	// Decode each active group key once, when merging the leaf.
	for i := range gs.activeCount {
		code := gs.activeCodes[i]
		sl := &gs.local[code]
		switch kind {
		case compactStreamDictionary, compactStreamCrossFD:
			raw, ok := grpStream.dictionaryEntry(int(code))
			if !ok {
				return 0, false, nil
			}
			isNull := bytes.Equal(raw, []byte("null"))
			var keyInt int64
			var isInt bool
			if !isNull {
				keyInt, isInt = CanonicalIntValue(raw)
			}
			if !gs.mergeGroup(isNull, isInt, keyInt, raw, sl.matched, &sl.aggs, specs, maxCard) {
				return 0, false, nil
			}
		case compactStreamFOR:
			if !gs.mergeGroup(false, true, forBase+int64(code), nil, sl.matched, &sl.aggs, specs, maxCard) {
				return 0, false, nil
			}
		case compactStreamPrefixInt:
			val := pFirst + int64(code)*pStep
			if !gs.mergeGroup(false, true, val, nil, sl.matched, &sl.aggs, specs, maxCard) {
				return 0, false, nil
			}
		}
	}
	return matched, true, nil
}

// decodeFullGroupCodes fills a zeroed chunk and tallies each group's rows.
func (gs *GroupByScratch) decodeFullGroupCodes(grpStream *compactStreamView, base int, gen uint32, codes []uint32) bool {
	if grpStream.kind == compactStreamCrossFD {
		sc := &gs.LateMat
		refHole := int(binary.LittleEndian.Uint16(grpStream.data[0:]))
		refDictCount := int(binary.LittleEndian.Uint16(grpStream.data[2:]))
		excCount := int(binary.LittleEndian.Uint16(grpStream.data[4:]))
		mapWidth := int(grpStream.data[6])
		mapLen := refDictCount * mapWidth
		mapData := grpStream.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen]
		excData := grpStream.data[vccCrossFDHdrBytes+mapLen:]
		stride := 2 + mapWidth
		excIdx := 0
		ref := &sc.vccRefs[refHole]
		directRef := ref.kind == compactStreamDictionary
		rw := int(ref.width)
		rData := ref.data
		for i := range codes {
			row := base + i
			var c uint32
			if excCount != 0 {
				if bID, hit := vcc1CrossFDExcSeek(excData, excCount, stride, row, &excIdx); hit {
					if bID >= grpStream.dictCount {
						return false
					}
					c = uint32(bID)
					codes[i] = c
					gs.touchLocal(c, gen).matched++
					continue
				}
			}
			var aID uint32
			if directRef {
				aID = uint32(compactReadBits(rData, row*rw, rw))
			} else {
				var ok bool
				aID, ok = resolveVCC1DictIDAt(&sc.vccRefs, sc.vccRefCount, refHole, row)
				if !ok {
					return false
				}
			}
			if int(aID) >= refDictCount {
				return false
			}
			if mapWidth == 1 {
				c = uint32(mapData[aID])
			} else {
				c = uint32(binary.LittleEndian.Uint16(mapData[int(aID)*2:]))
			}
			if int(c) >= grpStream.dictCount {
				return false
			}
			codes[i] = c
			gs.touchLocal(c, gen).matched++
		}
		return true
	}
	wBits := int(grpStream.width)
	gData := grpStream.data
	if grpStream.kind == compactStreamFOR {
		gData = gData[8:]
	}
	switch wBits {
	case 8:
		for i := range codes {
			c := uint32(gData[base+i])
			codes[i] = c
			gs.touchLocal(c, gen).matched++
		}
	case 0:
		sl := gs.touchLocal(0, gen)
		sl.matched += int64(len(codes))
	default:
		for i := range codes {
			c := uint32(compactReadBits(gData, (base+i)*wBits, wBits))
			codes[i] = c
			gs.touchLocal(c, gen).matched++
		}
	}
	return true
}

func (gs *GroupByScratch) countMatched(a int) {
	for _, code := range gs.activeCodes[:gs.activeCount] {
		gs.local[code].aggs[a].Count = gs.local[code].matched
	}
}

func (gs *GroupByScratch) aggregateGroupColumns(
	base int, codes []uint32, specs []LeafAggSpec, aggStreams *[MaxLateMatGroupAggs]compactStreamView,
) bool {
	sc := &gs.LateMat

	for a := range specs {
		sp := &specs[a]
		if sp.Op == LeafAggCountStar {
			gs.countMatched(a)
			continue
		}
		hole := sc.tplAggHoles[a]
		if hole == -1 {
			continue
		}
		if hole == -2 {
			rawConst := sc.tplConstants.value(a)
			for i := range gs.activeCount {
				code := gs.activeCodes[i]
				if !aggConstantValue(sp, rawConst, int(gs.local[code].matched), &gs.local[code].aggs[a]) {
					return false
				}
			}
			continue
		}
		st := &aggStreams[a]
		// An arithmetic prefix stream needs one addition per row.
		intAgg := sp.Op == LeafAggCount || sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt
		if intAgg && st.kind == compactStreamPrefixInt {
			if first, step, ok := st.barePrefixIntegerArithmetic(); ok {
				if sp.Op == LeafAggCount {
					gs.countMatched(a)
					continue
				}
				iv := first + int64(base)*step
				for i := range codes {
					if !aggAddInt(&gs.local[codes[i]].aggs[a], iv, sp.Op) {
						return false
					}
					iv += step
				}
				continue
			}
		}
		// Bare FOR values can be read directly from the packed deltas.
		if intAgg && st.kind == compactStreamFOR && st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && len(st.data) >= 8 {
			if sp.Op == LeafAggCount {
				gs.countMatched(a)
				continue
			}
			fBase := int64(binary.LittleEndian.Uint64(st.data))
			vw := int(st.width)
			packed := st.data[8:]
			for i := range codes {
				var iv int64
				if vw == 0 {
					iv = fBase
				} else {
					iv = int64(uint64(fBase) + compactReadBits(packed, (base+i)*vw, vw))
				}
				if !aggAddInt(&gs.local[codes[i]].aggs[a], iv, sp.Op) {
					return false
				}
			}
			continue
		}
		// Parse each entry in a small dictionary once per column.
		if st.kind == compactStreamDictionary && st.dictCount <= 256 {
			var nonNull [256]bool
			var dVals [256]int64
			parsed := true
			for id := range st.dictCount {
				de, dOK := st.dictionaryEntry(id)
				if !dOK {
					parsed = false
					break
				}
				if bytes.Equal(de, []byte("null")) {
					continue
				}
				nonNull[id] = true
				switch sp.Op {
				case LeafAggCount:
				case LeafAggSumInt, LeafAggMinInt, LeafAggMaxInt:
					iv, iOK := CanonicalIntValue(de)
					if !iOK {
						parsed = false
					}
					dVals[id] = iv
				case LeafAggSumDecimal, LeafAggMinDecimal, LeafAggMaxDecimal:
					dv, dOK2 := parseDecimalAtScale(de, sp.Scale)
					if !dOK2 {
						parsed = false
					}
					dVals[id] = dv
				default:
					parsed = false
				}
			}
			if parsed {
				vw := int(st.width)
				dData := st.data
				if sp.Op == LeafAggCount {
					for i := range codes {
						id := int(compactReadBits(dData, (base+i)*vw, vw))
						if nonNull[id] {
							gs.local[codes[i]].aggs[a].Count++
						}
					}
				} else {
					for i := range codes {
						id := int(compactReadBits(dData, (base+i)*vw, vw))
						if nonNull[id] {
							acc := &gs.local[codes[i]].aggs[a]
							if sp.Op == LeafAggSumDecimal || sp.Op == LeafAggMinDecimal || sp.Op == LeafAggMaxDecimal {
								acc.Scale = sp.Scale
							}
							if !aggAddInt(acc, dVals[id], sp.Op) {
								return false
							}
						}
					}
				}
				continue
			}
		}
		// Generic column loop fallback (e.g. ALP1, Delta).
		for i := range codes {
			if !aggGroupRow(st, sp, base+i, &gs.local[codes[i]].aggs[a], sc) {
				return false
			}
		}
	}
	return true
}

func aggGroupRow(st *compactStreamView, sp *LeafAggSpec, row int, acc *LeafAggAcc, sc *LateMatScratch) bool {
	if st.kind == compactStreamCrossDelta || st.kind == compactStreamCrossFD {
		return vcc1AggStreamRow(st, sp, row, acc, sc)
	}
	if sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt {
		if st.kind == compactStreamPrefixInt {
			if first, step, ok := st.barePrefixIntegerArithmetic(); ok {
				return aggAddInt(acc, first+int64(row)*step, sp.Op)
			}
		}
		if iv, ok := compactStreamIntegerValue(st, row); ok {
			return aggAddInt(acc, iv, sp.Op)
		}
	}
	if sp.Op == LeafAggCount {
		switch st.kind {
		case compactStreamFOR, compactStreamDelta, compactStreamDeltaPack, compactStreamPrefixInt, compactStreamRankAffine:
			acc.Count++
			return true
		case compactStreamDictionary:
			id := int(compactReadBits(st.data, row*int(st.width), int(st.width)))
			raw, ok := st.dictionaryEntry(id)
			if !ok {
				return false
			}
			if !bytes.Equal(raw, []byte("null")) {
				acc.Count++
			}
			return true
		}
	}
	if (sp.Op == LeafAggSumDecimal || sp.Op == LeafAggMinDecimal || sp.Op == LeafAggMaxDecimal) &&
		st.kind == compactStreamStructural && openStructuralColumnInto(&sc.colCache, st.data, false) == nil &&
		sc.colCache.kind == StructuralALP {
		alp := &sc.colCache.alp
		if alp.mode == ALPModeDecimalFOR && alp.scale <= sp.Scale && (alp.excCount == 0 || alp.findExcIndex(uint32(row)) < 0) {
			factor, ok := pow10Int64(int(sp.Scale - alp.scale))
			if !ok {
				return false
			}
			wBits := int(alp.width)
			at := (row / 8) * wBits
			skip := row & 7
			var tmp [8]int64
			bn := columnbatch.PackedByteLen(skip+1, wBits)
			columnbatch.UnpackFORInt64(tmp[:skip+1], alp.packed[at:at+bn], alp.base, wBits)
			scaled, ok := checkedScaleInt64(tmp[skip], factor)
			if !ok {
				return false
			}
			acc.Scale = sp.Scale
			return aggAddInt(acc, scaled, sp.Op)
		}
	}
	return aggStreamRow(st, sp, row, acc, sc)
}
