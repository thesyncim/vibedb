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

// sumMinMaxPacked8Scalar computes exact unsigned sum, min, max over count 8-bit values.
func sumMinMaxPacked8Scalar(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count <= 0 || len(data) < count {
		return 0, 0, 0
	}
	mn = uint64(data[0])
	mx = mn
	for i := range count {
		v := uint64(data[i])
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

// sumMinMaxPacked16Scalar computes exact unsigned sum, min, max over count LE uint16 values.
func sumMinMaxPacked16Scalar(data []byte, count int) (sum uint64, mn, mx uint64) {
	if count <= 0 || len(data) < count*2 {
		return 0, 0, 0
	}
	mn = uint64(binary.LittleEndian.Uint16(data[0:2]))
	mx = mn
	for i := range count {
		v := uint64(binary.LittleEndian.Uint16(data[i*2 : i*2+2]))
		sum += v
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return sum, mn, mx
}

func popcountBytesScalar(data []byte) uint64 {
	var total uint64
	i := 0
	for ; i+8 <= len(data); i += 8 {
		total += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(data[i : i+8])))
	}
	for ; i < len(data); i++ {
		total += uint64(bits.OnesCount8(data[i]))
	}
	return total
}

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
	keyRawBuf []byte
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
	g.keyRawBuf = nil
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
	if v == nil || gs == nil || len(specs) > MaxLateMatGroupAggs {
		return 0, false, nil
	}
	sc := &gs.LateMat
	sc.SkippedByTemplate = false
	sc.ShortCircuited = false
	sc.vccRefValid = false
	sc.vccRefCount = 0
	if query != nil && (len(query.Preds) > len(sc.predCols) || len(query.OrPreds) > len(sc.orCols)) {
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
	for i := range preds {
		p := &preds[i]
		if !p.Negate && p.Op.requiresPresence() && !leafStaticMayHaveKey(v, p.Key) {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}
	if len(orPreds) > 0 {
		anyPossible := false
		for i := range orPreds {
			p := &orPreds[i]
			if p.Negate || !p.Op.requiresPresence() || leafStaticMayHaveKey(v, p.Key) {
				anyPossible = true
				break
			}
		}
		if !anyPossible {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}

	entry, ok := v.shapeEntry(0)
	if !ok {
		return 0, false, nil
	}
	if vcc1HasFlag(v) {
		if !loadVCC1RefStreams(entry, v.rows, &sc.vccRefs, &sc.vccRefCount) {
			return 0, false, nil
		}
		sc.vccRefValid = true
	}
	// Append group.Key as pseudo-agg slot len(specs) to reuse the exact same
	// cross-leaf template-hole cache with zero duplicate parsing!
	var extSpecs [MaxLateMatGroupAggs + 1]LeafAggSpec
	copy(extSpecs[:len(specs)], specs)
	extSpecs[len(specs)] = LeafAggSpec{Op: LeafAggCount, Key: group.Key}
	if !resolveStandardAggHolesCached(entry, preds, orPreds, extSpecs[:len(specs)+1], sc) {
		return 0, false, nil
	}
	for i := range preds {
		p := &preds[i]
		if !p.Negate && p.Op.requiresPresence() && sc.tplPredHoles[i] == -1 {
			sc.SkippedByTemplate = true
			return 0, true, nil
		}
	}
	costOrderPreds(preds, sc.order[:len(preds)])

	grpHole := sc.tplAggHoles[len(specs)]
	gs.aggCount = len(specs)

	// Fast absent group key -> single SQL NULL group!
	if grpHole == -1 {
		var nullAggs [MaxLateMatGroupAggs]LeafAggAcc
		m, ok, err := v.ExecuteLateMatAgg(query, specs, nullAggs[:len(specs)], sc)
		if err != nil || !ok || m == 0 {
			return m, ok, err
		}
		if !gs.mergeGroup(true, false, 0, nil, int64(m), &nullAggs, specs, maxCard) {
			return 0, false, nil
		}
		return m, true, nil
	}
	// Constant group key -> single constant group!
	if grpHole == -2 {
		off, ln := sc.tplConstOff[len(specs)], sc.tplConstLen[len(specs)]
		rawConst := sc.tplConstBuf[off : off+ln]
		var cAggs [MaxLateMatGroupAggs]LeafAggAcc
		m, ok, err := v.ExecuteLateMatAgg(query, specs, cAggs[:len(specs)], sc)
		if err != nil || !ok || m == 0 {
			return m, ok, err
		}
		isNull := bytes.Equal(rawConst, []byte("null"))
		isInt := false
		var keyInt int64
		if !isNull {
			if iv, iOK := CanonicalIntValue(rawConst); iOK {
				isInt, keyInt = true, iv
			}
		}
		if !gs.mergeGroup(isNull, isInt, keyInt, rawConst, int64(m), &cAggs, specs, maxCard) {
			return 0, false, nil
		}
		return m, true, nil
	}

	grpStream, ok := compactProjectionStreamAt(entry, grpHole, entry.rows)
	if !ok {
		return 0, false, nil
	}
	// Determine hash-free flat-array indexing mode.
	var isDictGrp, isCrossFDGrp, isForGrp, isPrefixGrp bool
	var forBase int64
	var pFirst, pStep int64
	switch grpStream.kind {
	case compactStreamDictionary:
		if grpStream.dictCount <= 0 || grpStream.dictCount > maxCard {
			return 0, false, nil
		}
		isDictGrp = true
	case compactStreamCrossFD:
		if !sc.vccRefValid || grpStream.dictCount <= 0 || grpStream.dictCount > maxCard || len(grpStream.data) < vccCrossFDHdrBytes {
			return 0, false, nil
		}
		isCrossFDGrp = true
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
		isForGrp = true
	case compactStreamPrefixInt:
		f, s, pOK := grpStream.barePrefixIntegerArithmetic()
		if !pOK || s < 0 || v.rows > maxCard {
			return 0, false, nil
		}
		pFirst, pStep = f, s
		isPrefixGrp = true
	default:
		return 0, false, nil
	}

	gen := gs.nextLocalGen()
	var predOpened uint32
	var orOpened uint32
	var aggOpened uint32
	var aggStreams [MaxLateMatGroupAggs]compactStreamView

	// Lazy helper to open agg streams only when at least one row survives.
	ensureAggStream := func(a int) bool {
		hole := sc.tplAggHoles[a]
		if hole < 0 {
			return true
		}
		bit := uint32(1) << uint(a)
		if aggOpened&bit == 0 {
			s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
			if !ok {
				return false
			}
			aggStreams[a] = s
			aggOpened |= bit
		}
		return true
	}

	for base := 0; base < v.rows; base += 256 {
		chunkRows := min(256, v.rows-base)
		var mask leafSelMask
		mask.setAll(chunkRows)
		for _, pi := range sc.order[:len(preds)] {
			p := &preds[pi]
			hole := sc.tplPredHoles[pi]
			if hole == -1 {
				var pm leafSelMask
				evalMissingPredicate(p, chunkRows, &pm)
				mask.andWith(&pm)
			} else if hole == -2 {
				off, ln := sc.tplConstOff[64+pi], sc.tplConstLen[64+pi]
				if !evalPredicateOnValue(p, sc.tplConstBuf[off:off+ln], true) {
					mask.clear(chunkRows)
				}
			} else {
				bit := uint32(1) << uint(pi)
				if predOpened&bit == 0 {
					s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
					if !ok {
						return 0, false, nil
					}
					sc.predStream[pi] = s
					predOpened |= bit
				}
				v.evalStreamPredicateOnChunk(&sc.predStream[pi], p, base, chunkRows, &mask, sc)
			}
			if mask.isZero() {
				sc.ShortCircuited = true
				break
			}
		}
		if mask.isZero() {
			continue
		}
		if len(orPreds) > 0 {
			var orMask leafSelMask
			orMask.clear(chunkRows)
			for oi := range orPreds {
				p := &orPreds[oi]
				rem := mask
				rem.words[0] &^= orMask.words[0]
				rem.words[1] &^= orMask.words[1]
				rem.words[2] &^= orMask.words[2]
				rem.words[3] &^= orMask.words[3]
				if rem.isZero() {
					break
				}
				hole := sc.tplOrHoles[oi]
				if hole == -1 {
					var pm leafSelMask
					evalMissingPredicate(p, chunkRows, &pm)
					rem.andWith(&pm)
				} else if hole == -2 {
					off, ln := sc.tplConstOff[96+oi], sc.tplConstLen[96+oi]
					if !evalPredicateOnValue(p, sc.tplConstBuf[off:off+ln], true) {
						rem.clear(chunkRows)
					}
				} else {
					bit := uint32(1) << uint(oi)
					if orOpened&bit == 0 {
						s, ok := compactProjectionStreamAt(entry, hole, entry.rows)
						if !ok {
							return 0, false, nil
						}
						sc.orStream[oi] = s
						orOpened |= bit
					}
					v.evalStreamPredicateOnChunk(&sc.orStream[oi], p, base, chunkRows, &rem, sc)
				}
				orMask.orWith(&rem)
			}
			mask.andWith(&orMask)
			if mask.isZero() {
				sc.ShortCircuited = true
				continue
			}
		}

		surv := mask.count()
		matched += surv
		fullChunk := surv == chunkRows

		// Open referenced aggregate streams once.
		for a := range specs {
			if specs[a].Op != LeafAggCountStar && !ensureAggStream(a) {
				return 0, false, nil
			}
		}

		// Tight branchless column-at-a-time full-chunk path:
		// 1. Decode group codes[0..chunkRows-1] once (zero hash, zero string decode!).
		// 2. Run one specialized tight loop per aggregate column (no inner switches,
		//    no formatBase10/CanonicalIntValue, no per-row dictionaryEntry!).
		if fullChunk && (isDictGrp || isForGrp || isCrossFDGrp) {
			var codes [256]uint32
			wBits := int(grpStream.width)
			if isCrossFDGrp {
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
				for i := range chunkRows {
					row := base + i
					var c uint32
					if excCount != 0 {
						if bID, hit := vcc1CrossFDExcSeek(excData, excCount, stride, row, &excIdx); hit {
							if bID >= grpStream.dictCount {
								return 0, false, nil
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
							return 0, false, nil
						}
					}
					if int(aID) >= refDictCount {
						return 0, false, nil
					}
					if mapWidth == 1 {
						c = uint32(mapData[aID])
					} else {
						c = uint32(binary.LittleEndian.Uint16(mapData[int(aID)*2:]))
					}
					if int(c) >= grpStream.dictCount {
						return 0, false, nil
					}
					codes[i] = c
					gs.touchLocal(c, gen).matched++
				}
			} else if isDictGrp {
				gData := grpStream.data
				switch wBits {
				case 8:
					for i := range chunkRows {
						c := uint32(gData[base+i])
						codes[i] = c
						gs.touchLocal(c, gen).matched++
					}
				case 0:
					sl := gs.touchLocal(0, gen)
					sl.matched += int64(chunkRows)
					for i := range chunkRows {
						codes[i] = 0
					}
				default:
					for i := range chunkRows {
						c := uint32(compactReadBits(gData, (base+i)*wBits, wBits))
						codes[i] = c
						gs.touchLocal(c, gen).matched++
					}
				}
			} else {
				gData := grpStream.data[8:]
				switch wBits {
				case 8:
					for i := range chunkRows {
						c := uint32(gData[base+i])
						codes[i] = c
						gs.touchLocal(c, gen).matched++
					}
				case 0:
					sl := gs.touchLocal(0, gen)
					sl.matched += int64(chunkRows)
					for i := range chunkRows {
						codes[i] = 0
					}
				default:
					for i := range chunkRows {
						c := uint32(compactReadBits(gData, (base+i)*wBits, wBits))
						codes[i] = c
						gs.touchLocal(c, gen).matched++
					}
				}
			}

			for a := range specs {
				sp := &specs[a]
				if sp.Op == LeafAggCountStar {
					for i := range gs.activeCount {
						code := gs.activeCodes[i]
						gs.local[code].aggs[a].Count = gs.local[code].matched
					}
					continue
				}
				hole := sc.tplAggHoles[a]
				if hole == -1 {
					continue
				}
				if hole == -2 {
					off, ln := sc.tplConstOff[a], sc.tplConstLen[a]
					rawConst := sc.tplConstBuf[off : off+ln]
					for i := range gs.activeCount {
						code := gs.activeCodes[i]
						if !aggConstantValue(sp, rawConst, int(gs.local[code].matched), &gs.local[code].aggs[a]) {
							return 0, false, nil
						}
					}
					continue
				}
				st := &aggStreams[a]
				// Specialized tight loop 1: linear PrefixInt (1 ADD per row!).
				if (sp.Op == LeafAggCount || sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt) &&
					st.kind == compactStreamPrefixInt {
					if first, step, ok := st.barePrefixIntegerArithmetic(); ok {
						if sp.Op == LeafAggCount {
							for i := range gs.activeCount {
								code := gs.activeCodes[i]
								gs.local[code].aggs[a].Count = gs.local[code].matched
							}
							continue
						}
						iv := first + int64(base)*step
						for i := range chunkRows {
							if !aggAddInt(&gs.local[codes[i]].aggs[a], iv, sp.Op) {
								return 0, false, nil
							}
							iv += step
						}
						continue
					}
				}
				// Specialized tight loop 2: FOR integer (zero framing!).
				if (sp.Op == LeafAggCount || sp.Op == LeafAggSumInt || sp.Op == LeafAggMinInt || sp.Op == LeafAggMaxInt) &&
					st.kind == compactStreamFOR && st.dictCount == 0 && len(st.dictDir) == 0 && len(st.dictData) == 0 && len(st.data) >= 8 {
					if sp.Op == LeafAggCount {
						for i := range gs.activeCount {
							code := gs.activeCodes[i]
							gs.local[code].aggs[a].Count = gs.local[code].matched
						}
						continue
					}
					fBase := int64(binary.LittleEndian.Uint64(st.data))
					vw := int(st.width)
					packed := st.data[8:]
					for i := range chunkRows {
						var iv int64
						if vw == 0 {
							iv = fBase
						} else {
							iv = int64(uint64(fBase) + compactReadBits(packed, (base+i)*vw, vw))
						}
						if !aggAddInt(&gs.local[codes[i]].aggs[a], iv, sp.Op) {
							return 0, false, nil
						}
					}
					continue
				}
				// Specialized tight loop 3: Dictionary COUNT/INT/DEC (pre-parsed <=256 entries once!).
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
							for i := range chunkRows {
								id := int(compactReadBits(dData, (base+i)*vw, vw))
								if nonNull[id] {
									gs.local[codes[i]].aggs[a].Count++
								}
							}
						} else {
							for i := range chunkRows {
								id := int(compactReadBits(dData, (base+i)*vw, vw))
								if nonNull[id] {
									acc := &gs.local[codes[i]].aggs[a]
									if sp.Op == LeafAggSumDecimal || sp.Op == LeafAggMinDecimal || sp.Op == LeafAggMaxDecimal {
										acc.Scale = sp.Scale
									}
									if !aggAddInt(acc, dVals[id], sp.Op) {
										return 0, false, nil
									}
								}
							}
						}
						continue
					}
				}
				// Generic column loop fallback (e.g. ALP1, Delta).
				for i := range chunkRows {
					if !aggGroupRow(st, sp, base+i, &gs.local[codes[i]].aggs[a], sc) {
						return 0, false, nil
					}
				}
			}
			continue
		}

		// Masked sparse path (or integer FOR / PrefixInt group keys).
		aw := mask.activeWords()
		wBits := int(grpStream.width)
		for wi := range aw {
			w := mask.words[wi]
			for w != 0 {
				bit := bits.TrailingZeros64(w)
				w &= w - 1
				row := base + wi*64 + bit
				var code uint32
				switch {
				case isDictGrp:
					if wBits == 8 {
						code = uint32(grpStream.data[row])
					} else {
						code = uint32(compactReadBits(grpStream.data, row*wBits, wBits))
					}
				case isCrossFDGrp:
					bID, bOK := decodeCrossFDValueIDAt(&grpStream, &sc.vccRefs, sc.vccRefCount, row)
					if !bOK {
						return 0, false, nil
					}
					code = uint32(bID)
				case isForGrp:
					if wBits == 0 {
						code = 0
					} else {
						code = uint32(compactReadBits(grpStream.data[8:], row*wBits, wBits))
					}
				case isPrefixGrp:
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
						off, ln := sc.tplConstOff[a], sc.tplConstLen[a]
						if !aggRawValue(sp, sc.tplConstBuf[off:off+ln], &sl.aggs[a]) {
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

	// Decode group key bytes ONLY ONCE per active group at the very end!
	for i := range gs.activeCount {
		code := gs.activeCodes[i]
		sl := &gs.local[code]
		switch {
		case isDictGrp, isCrossFDGrp:
			raw, ok := grpStream.dictionaryEntry(int(code))
			if !ok {
				return 0, false, nil
			}
			isNull := bytes.Equal(raw, []byte("null"))
			isInt := false
			var keyInt int64
			if !isNull {
				if iv, iOK := CanonicalIntValue(raw); iOK {
					isInt, keyInt = true, iv
				}
			}
			if !gs.mergeGroup(isNull, isInt, keyInt, raw, sl.matched, &sl.aggs, specs, maxCard) {
				return 0, false, nil
			}
		case isForGrp:
			if !gs.mergeGroup(false, true, forBase+int64(code), nil, sl.matched, &sl.aggs, specs, maxCard) {
				return 0, false, nil
			}
		case isPrefixGrp:
			val := pFirst + int64(code)*pStep
			if !gs.mergeGroup(false, true, val, nil, sl.matched, &sl.aggs, specs, maxCard) {
				return 0, false, nil
			}
		}
	}
	return matched, true, nil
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
