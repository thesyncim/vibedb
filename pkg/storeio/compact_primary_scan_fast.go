package storeio

import "encoding/binary"

type scanSkeletonHole struct {
	off    uint16
	width  uint8
	kind   uint8
	dFirst uint16
	dCount uint16
	mask   uint64
	base   int64
	step   int64
	data   []byte
}

const (
	scanExtDictFrag uint8 = iota + 1
	scanExtRankAffine
	scanExtFOR
	scanExtDate
	scanExtDelta
	scanExtDeltaPack
	scanExtPrefixIntLinear
	scanExtPrefixIntPacked
	scanExtPrefixIntRestart
	scanExtAlphabet
	scanExtCrossDelta
	scanExtCrossFD
)

// scanExtHole stores a self-contained hole descriptor for shapes that
// CompactPrimaryScanDecoder left with shapeMaxRow == 0 (such as
// compactStreamPrefixInt and compactStreamAlphabet).
type scanExtHole struct {
	kind      uint8
	pad       uint8
	width     uint8
	dFirst    uint16
	dCount    uint16
	alphaBase uint16
	mask      uint64
	base      int64
	step      int64
	static    []byte
	data      []byte
	prefix    []byte
	suffix    []byte
	alpha     []byte
}

type scanExtStreamState struct {
	value     int64
	mask      uint64
	cursor    int32
	bit       int32
	lengthBit int32
	next      uint16
	width     uint8
}

const (
	scanSkeletonBytes     = 32 << 10
	scanBitsBytes         = 32 << 10
	scanBitsMask          = scanBitsBytes - 1
	scanSkeletonMaxShapes = compactPrimaryScanShapes
	scanSkeletonMaxHoles  = compactPrimaryScanHoles
	scanCompiledMaxShapes = 16
)

const (
	cmpOpDict16Exact uint8 = iota + 1
	cmpOpDict32Exact
	cmpOpDict64Exact
	cmpOpDict128Exact
	cmpOpDict16
	cmpOpDict32
	cmpOpDict64
	cmpOpDict128
	cmpOpDictVar
	cmpOpDictRef
	cmpOpFusedDict16Exact
	cmpOpFusedDict32Exact
	cmpOpFusedDict64Exact
	cmpOpFusedDict128Exact
	cmpOpFusedDict16
	cmpOpFusedDict32
	cmpOpFusedDict64
	cmpOpFusedDict128
	cmpOpFOR
	cmpOpFOR1000
	cmpOpFORUint6
	cmpOpDate
	cmpOpDate1900
	cmpOpRankAffine
	cmpOpRankAffinePad8
	cmpOpPrefixIntLinear
	cmpOpPrefixIntLinearPad8
	cmpOpCrossFD16
	cmpOpCrossFD32
	cmpOpCrossFD64
)

type scanCompiledOp struct {
	kind      uint8
	width     uint8
	staticLen uint8
	staticOff uint16
	dFirst    uint16
	dCount    uint16
	extra     uint16
	extraOff  uint16
	mask      uint64
	base      int64
	step      int64
	data      []byte
	aux       []byte
}

type scanFast10 struct {
	w0, w1, w4, w5 uint8
	w6, w7, w8, w9 uint8
	l2, l3, l5, l8 uint8
	sfx3           byte
	flags          uint8 // bit0: step2==1, bit1: needDCountCheck
	dCount1        uint16
	dCount6        uint16
	tailOff        uint16
	b0, b1, b4, b5 uint16
	b6, b7, b8, b9 uint16
	s0, s1, s2, s3 uint16
	s4, s5, s6, s7 uint16
	s8, s9         uint16
	m0, m1, m4, m6 uint16
	m7, m9         uint16
	m5, m8         uint32
	base5, base8   int32
	base2, step2   int64
}

type scanCompiledPlan struct {
	safeOrd   int32
	shapeRows int32
	tailOff   uint16
	tailLen   uint16
	tailByte  byte
	fastID    uint8
	opCount   uint8
	f10       scanFast10
	ops       [scanSkeletonMaxHoles]scanCompiledOp
}

// CompactPrimaryScanFast holds pre-rendered fixed-offset template skeletons,
// packed dictionary offset+length tables, and extended hole descriptors
// (prefixInt and alphabet) outside CompactPrimaryScanDecoder. Callers pool
// them together and invoke ClearBorrowed on both before returning them.
type CompactPrimaryScanFast struct {
	generation      uint64
	fixedMask       uint64
	extMask         uint64
	extDynMask      uint64
	bucket          BucketID
	maxRowBytes     int32
	bitsUsed        int32
	extCompiledMask uint16
	prepared        bool
	keyArith        bool
	shapesUsed      uint8
	compiledUsed    uint8
	opsUsed         uint8
	extOpsUsed      uint8
	extSeqUsed      uint8
	skelLen         [scanSkeletonMaxShapes]uint16
	skelOff         [scanSkeletonMaxShapes]uint16
	extRefNeed      [scanSkeletonMaxShapes]uint16
	// Shapes share the decoder's dense stream indices. The high-water
	// marks cover at most compactPrimaryScanStreams entries, even if a
	// leaf has many shapes with just one hole each.
	fixedOps    [compactPrimaryScanStreams]scanSkeletonHole
	extOps      [compactPrimaryScanStreams]scanExtHole
	extCompiled [scanCompiledMaxShapes]scanCompiledPlan
	extState    [compactPrimaryScanStreams]scanExtStreamState
	dictOL      [compactPrimaryScanDictionaryBounds]uint32
	refInt      [vccMaxRefHoles]int64
	refDict     [vccMaxRefHoles]uint32
	skelBuf     [scanSkeletonBytes + 128]byte
	bitsBuf     [scanBitsBytes + 8]byte
}

// ClearBorrowed drops all borrowed slice views into a leaf page lease and
// resets preparation state without zeroing the fixed-size scratch arrays.
func (f *CompactPrimaryScanFast) ClearBorrowed() {
	if f == nil {
		return
	}
	f.prepared = false
	f.keyArith = false
	f.fixedMask = 0
	f.extMask = 0
	f.extDynMask = 0
	f.extCompiledMask = 0
	f.bitsUsed = 8 // bytes [0:8] stay zeroed for constant (width == 0) columns
	f.maxRowBytes = 0
	if f.compiledUsed != 0 {
		clear(f.extCompiled[:f.compiledUsed])
		f.compiledUsed = 0
	}
	if f.opsUsed != 0 {
		clear(f.fixedOps[:f.opsUsed])
		f.opsUsed = 0
	}
	if f.extOpsUsed != 0 {
		clear(f.extOps[:f.extOpsUsed])
		f.extOpsUsed = 0
	}
	if f.extSeqUsed != 0 {
		clear(f.extState[:f.extSeqUsed])
		f.extSeqUsed = 0
	}
	if f.shapesUsed != 0 {
		clear(f.skelLen[:f.shapesUsed])
		clear(f.skelOff[:f.shapesUsed])
		clear(f.extRefNeed[:f.shapesUsed])
		f.shapesUsed = 0
	}
}

func (f *CompactPrimaryScanFast) finalizeFixedSkeleton(
	s, opsBase, holes, baseOff, pos, maxRow int,
	meta *compactPrimaryScanShape, tail []byte, hOps []scanSkeletonHole,
) (newSkelUsed, newMaxRow int, ok bool) {
	if pos+len(tail) > len(f.skelBuf) {
		return baseOff, maxRow, false
	}
	pos += copy(f.skelBuf[pos:], tail)
	f.skelOff[s] = uint16(baseOff)
	f.skelLen[s] = uint16(pos - baseOff)
	copy(f.fixedOps[opsBase:opsBase+holes], hOps[:holes])
	if n := opsBase + holes; n > int(f.opsUsed) {
		f.opsUsed = uint8(n)
	}
	f.fixedMask |= 1 << uint(s)
	if sl := int(f.skelLen[s]); sl > maxRow {
		maxRow = sl
	}
	return pos, maxRow, true
}

func (f *CompactPrimaryScanFast) packFixedHole(
	baseOff, pos int,
	kind, pad, width uint8,
	dFirst, dCount uint16,
	mask uint64,
	base, step int64,
	static, prefix, suffix, data []byte,
	dictOL []uint32,
	frags []byte,
) (hole scanSkeletonHole, newPos int, ok bool) {
	switch kind {
	case scanHoleDictFrag16, scanHoleDictFrag32, scanHoleDictFrag:
		if dCount == 0 {
			return hole, pos, false
		}
		first := int(dFirst)
		w := int(dictOL[first] >> 16)
		for id := 1; id < int(dCount); id++ {
			if int(dictOL[first+id]>>16) != w {
				return hole, pos, false
			}
		}
		if pos+w > len(f.skelBuf) {
			return hole, pos, false
		}
		fs0 := int(dictOL[first] & 0xffff)
		copy(f.skelBuf[pos:pos+w], frags[fs0:fs0+w])
		return scanSkeletonHole{
			off: uint16(pos - baseOff), width: width, kind: kind,
			dFirst: dFirst, dCount: dCount, mask: mask, data: data,
		}, pos + w, true
	case scanHoleDate:
		if pos+len(static)+12 > len(f.skelBuf) {
			return hole, pos, false
		}
		pos += copy(f.skelBuf[pos:], static)
		return scanSkeletonHole{
			off: uint16(pos - baseOff), width: width, kind: scanHoleDate,
			mask: mask, base: base, data: data,
		}, pos + 12, true
	case scanHoleRankAffine, scanExtPrefixIntLinear:
		if pad == 0 || width != 8 || pos+len(static)+len(prefix)+8+len(suffix) > len(f.skelBuf) {
			return hole, pos, false
		}
		pos += copy(f.skelBuf[pos:], static)
		pos += copy(f.skelBuf[pos:], prefix)
		hole = scanSkeletonHole{
			off: uint16(pos - baseOff), width: width, kind: kind,
			base: base, step: step,
		}
		pos += 8
		pos += copy(f.skelBuf[pos:], suffix)
		return hole, pos, true
	default:
		return hole, pos, false
	}
}

func (f *CompactPrimaryScanFast) prepareAffineExtHole(
	sv *compactStreamView, static []byte, isRankAffine bool, baseOff, pos, skelUsed int, okFixed bool,
) (hole scanExtHole, fHole scanSkeletonHole, est, newPos, newSkelUsed int, newOKFixed, ok bool) {
	pfx, ok1 := sv.dictionaryEntry(0)
	sfx, ok2 := sv.dictionaryEntry(1)
	if !ok1 || !ok2 {
		return hole, fHole, 0, pos, skelUsed, okFixed, false
	}
	pad, width := sv.data[0]&1, sv.data[1]
	est = len(static) + len(pfx) + int(digitsMaxForPad(pad, width)) + len(sfx)
	js, jp := static, pfx
	if isRankAffine && !okFixed {
		if jLen := len(static) + len(pfx); jLen > 0 && jLen <= 32 && skelUsed+32 <= len(f.skelBuf) {
			copy(f.skelBuf[skelUsed:], static)
			copy(f.skelBuf[skelUsed+len(static):], pfx)
			js, jp, skelUsed = f.skelBuf[skelUsed:skelUsed+jLen:skelUsed+32], nil, skelUsed+32
		}
	}
	kind, fk := scanExtRankAffine, scanHoleRankAffine
	if !isRankAffine {
		kind, fk = scanExtPrefixIntLinear, scanExtPrefixIntLinear
	}
	hole = scanExtHole{
		kind: kind, pad: pad, width: width,
		base:   int64(binary.LittleEndian.Uint64(sv.data[2:])),
		step:   int64(binary.LittleEndian.Uint64(sv.data[10:])),
		static: js, prefix: jp, suffix: sfx,
	}
	if okFixed {
		fHole, pos, okFixed = f.packFixedHole(baseOff, pos, fk, pad, width, 0, 0, 0, hole.base, hole.step, static, pfx, sfx, nil, nil, nil)
	}
	return hole, fHole, est, pos, skelUsed, okFixed, true
}

func (f *CompactPrimaryScanFast) prepareExtShape(
	d *CompactPrimaryScanDecoder, s, opsBase, holes, skelUsed, maxRow int, meta *compactPrimaryScanShape,
) (newSkelUsed, newMaxRow int) {
	var eOps [scanSkeletonMaxHoles]scanExtHole
	var hOps [scanSkeletonMaxHoles]scanSkeletonHole
	okExt, okFixed := true, true
	baseOff, pos, prevEnd := skelUsed, skelUsed, uint32(0)
	estMax, seqEnd := 0, 0
	var refNeed uint16
	hasDyn := false
	for h := range holes {
		sa := opsBase + h
		sv := &d.streamView[sa]
		plan := d.streamPlan[sa]
		end := meta.ends[h]
		if end < prevEnd || int(end) > len(meta.static) {
			okExt = false
			break
		}
		static := meta.static[prevEnd:end]
		prevEnd = end
		switch {
		case sv.kind == compactStreamDictionary && plan.dictionaryCount != 0 && sv.width <= 16:
			first, cnt := int(plan.dictionaryFirst), int(plan.dictionaryCount)
			if first+cnt > len(f.dictOL) {
				okExt = false
				break
			}
			w := int(f.dictOL[first] >> 16)
			maxFrag, sameW := w, true
			for id := 1; id < cnt; id++ {
				fw := int(f.dictOL[first+id] >> 16)
				sameW = sameW && fw == w
				maxFrag = max(maxFrag, fw)
			}
			padFlag := uint8(0)
			if maxFrag <= 16 {
				padFlag = 1
			} else if maxFrag <= 32 {
				padFlag = 2
			}
			if sv.width <= 16 && cnt == (1<<uint(sv.width)) {
				padFlag |= 4
			}
			estMax += maxFrag
			eOps[h] = scanExtHole{
				kind: scanExtDictFrag, pad: padFlag, width: uint8(sv.width),
				dFirst: plan.dictionaryFirst, dCount: plan.dictionaryCount,
				mask: uint64(1)<<uint(sv.width) - 1, data: sv.data,
			}
			if okFixed && sameW {
				hOps[h], pos, okFixed = f.packFixedHole(
					baseOff, pos, scanHoleDictFrag, 0, uint8(sv.width),
					plan.dictionaryFirst, plan.dictionaryCount, uint64(1)<<uint(sv.width)-1,
					0, 0, nil, nil, nil, sv.data, f.dictOL[:], d.fragments[:],
				)
			} else {
				okFixed = false
			}
		case sv.kind == compactStreamRankAffine && len(sv.data) == 18:
			var est int
			var ok bool
			eOps[h], hOps[h], est, pos, skelUsed, okFixed, ok = f.prepareAffineExtHole(sv, static, true, baseOff, pos, skelUsed, okFixed)
			if !ok {
				okExt = false
				break
			}
			estMax += est
		case sv.kind == compactStreamFOR && len(sv.data) >= 8 && sv.width <= 56:
			estMax += len(static) + 21
			eOps[h] = scanExtHole{
				kind: scanExtFOR, width: sv.width, mask: uint64(1)<<uint(sv.width) - 1,
				base: int64(binary.LittleEndian.Uint64(sv.data)), static: static, data: sv.data[8:],
			}
			okFixed = false
		case sv.kind == compactStreamDelta && len(sv.data) >= 12,
			sv.kind == compactStreamDeltaPack && len(sv.data) >= 13:
			estMax += len(static) + 21
			k := scanExtDelta
			if sv.kind == compactStreamDeltaPack {
				k = scanExtDeltaPack
			}
			eOps[h] = scanExtHole{kind: k, static: static, data: sv.data}
			seqEnd = max(seqEnd, sa+1)
			okFixed = false
		case sv.kind == compactStreamDate && len(sv.data) >= 4 && sv.width <= 56:
			estMax += len(static) + 12
			eOps[h] = scanExtHole{
				kind: scanExtDate, width: sv.width, mask: uint64(1)<<uint(sv.width) - 1,
				base: int64(int32(binary.LittleEndian.Uint32(sv.data))), static: static, data: sv.data[4:],
			}
			if okFixed {
				hOps[h], pos, okFixed = f.packFixedHole(
					baseOff, pos, scanHoleDate, 0, sv.width, 0, 0, eOps[h].mask,
					eOps[h].base, 0, static, nil, nil, sv.data[4:], nil, nil,
				)
			}
		case sv.kind == compactStreamPrefixInt && sv.dictCount == 2 && len(sv.data) >= 2:
			if sv.data[0]&2 != 0 {
				if len(sv.data) != 18 {
					okExt = false
					break
				}
				var est int
				var ok bool
				eOps[h], hOps[h], est, pos, skelUsed, okFixed, ok = f.prepareAffineExtHole(sv, static, false, baseOff, pos, skelUsed, okFixed)
				if !ok {
					okExt = false
					break
				}
				estMax += est
			} else {
				pfx, ok1 := sv.dictionaryEntry(0)
				sfx, ok2 := sv.dictionaryEntry(1)
				if !ok1 || !ok2 {
					okExt = false
					break
				}
				pad, width := sv.data[0]&1, sv.data[1]
				estMax += len(static) + len(pfx) + int(digitsMaxForPad(pad, width)) + len(sfx)
				k := scanExtPrefixIntRestart
				if sv.data[0]&4 != 0 {
					k = scanExtPrefixIntPacked
				}
				eOps[h] = scanExtHole{kind: k, pad: pad, width: width, static: static, prefix: pfx, suffix: sfx, data: sv.data}
				seqEnd = max(seqEnd, sa+1)
				okFixed = false
			}
		case sv.kind == compactStreamAlphabet && (sv.dictCount == 1 || sv.dictCount == 3) && sv.width <= 16:
			alpha, pfx, sfx, ok := sv.alphabetParts()
			if !ok || len(alpha) == 0 {
				okExt = false
				break
			}
			estMax += len(static) + len(pfx) + 64 + len(sfx)
			hasDyn = true
			eOps[h] = scanExtHole{
				kind: scanExtAlphabet, width: sv.width, alphaBase: contiguousAlphabetBase(alpha),
				mask: uint64(1)<<uint(sv.width) - 1, static: static, data: sv.data, prefix: pfx, suffix: sfx, alpha: alpha,
			}
			seqEnd = max(seqEnd, sa+1)
			okFixed = false
		case sv.kind == compactStreamCrossDelta && len(sv.data) >= vccCrossDeltaHdrBytes:
			refHole := int(binary.LittleEndian.Uint16(sv.data[0:]))
			bw := sv.data[2]
			excCount := int(binary.LittleEndian.Uint32(sv.data[12:]))
			packedLen := vccCrossDeltaPackedBytes(int(d.shapeRows[s]), bw)
			if refHole >= h || refHole >= vccMaxRefHoles || vccCrossDeltaHdrBytes+packedLen+excCount*vccCrossDeltaExcBytes > len(sv.data) {
				okExt = false
				break
			}
			dMask := ^uint64(0)
			if bw < 64 {
				dMask = uint64(1)<<uint(bw) - 1
			}
			refNeed |= 1 << uint(refHole)
			if sv.data[3]&vccStreamFlagDate != 0 {
				estMax += len(static) + 12
			} else {
				estMax += len(static) + 21
			}
			eOps[h] = scanExtHole{
				kind: scanExtCrossDelta, pad: sv.data[3], width: bw,
				dFirst: uint16(refHole), dCount: uint16(excCount), mask: dMask,
				base: int64(binary.LittleEndian.Uint64(sv.data[4:])), step: int64(packedLen),
				static: static, data: sv.data,
				prefix: sv.data[vccCrossDeltaHdrBytes : vccCrossDeltaHdrBytes+packedLen],
				suffix: sv.data[vccCrossDeltaHdrBytes+packedLen:],
			}
			okFixed = false
		case sv.kind == compactStreamCrossFD && len(sv.data) >= vccCrossFDHdrBytes && sv.dictCount > 0:
			refHole := int(binary.LittleEndian.Uint16(sv.data[0:]))
			refDictCount := int(binary.LittleEndian.Uint16(sv.data[2:]))
			excCount := int(binary.LittleEndian.Uint16(sv.data[4:]))
			mapWidth := int(sv.data[6])
			mapLen := refDictCount * mapWidth
			if refHole >= h || refHole >= vccMaxRefHoles || vccCrossFDHdrBytes+mapLen > len(sv.data) {
				okExt = false
				break
			}
			refNeed |= 1 << uint(refHole)
			maxFrag, prevEndD := 0, 0
			for id := range sv.dictCount {
				curEnd := int(binary.LittleEndian.Uint16(sv.dictDir[id*2:]))
				maxFrag = max(maxFrag, curEnd-prevEndD)
				prevEndD = curEnd
			}
			estMax += len(static) + maxFrag
			var fdPackPad uint8
			var fdPackOff uint16
			fdPackPad, fdPackOff, skelUsed = packCrossFDTable(
				f.skelBuf[:], skelUsed, pos, static, sv.dictDir, sv.dictData,
				int(sv.dictCount), len(static)+maxFrag,
			)
			eOps[h] = scanExtHole{
				kind: scanExtCrossFD, pad: fdPackPad, width: uint8(mapWidth),
				dFirst: uint16(refHole), dCount: uint16(sv.dictCount),
				alphaBase: fdPackOff, mask: uint64(refDictCount), step: int64(excCount),
				static: static, data: sv.data[vccCrossFDHdrBytes+mapLen:],
				suffix: sv.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen],
				alpha:  sv.dictDir, prefix: sv.dictData,
			}
			okFixed = false
		default:
			okExt = false
		}
		if !okExt {
			break
		}
	}
	if !okExt {
		return skelUsed, maxRow
	}
	tail := meta.static[prevEnd:meta.ends[holes]]
	maxRow = max(maxRow, estMax+len(tail))
	copy(f.extOps[opsBase:opsBase+holes], eOps[:holes])
	f.extRefNeed[s] = refNeed
	if hasDyn {
		f.extDynMask |= 1 << uint(s)
	}
	f.extOpsUsed = max(f.extOpsUsed, uint8(opsBase+holes))
	f.extSeqUsed = max(f.extSeqUsed, uint8(seqEnd))
	f.extMask |= 1 << uint(s)
	if okFixed {
		if sl, newPos, ok := f.finalizeFixedSkeleton(s, opsBase, holes, baseOff, pos, maxRow, meta, tail, hOps[:]); ok {
			return sl, newPos
		}
	} else if !hasDyn && seqEnd == 0 && s < scanCompiledMaxShapes {
		skelUsed = f.compileExtShape(d, s, eOps[:holes], tail, refNeed, skelUsed)
	}
	return skelUsed, maxRow
}

func (f *CompactPrimaryScanFast) prepare(d *CompactPrimaryScanDecoder, v *CompactPrimaryStripeView, bucket BucketID) {
	if f.prepared && f.bucket == bucket && f.generation == v.header.Generation {
		return
	}
	f.bucket, f.generation, f.prepared = bucket, v.header.Generation, true
	f.fixedMask, f.extMask, f.extDynMask, f.extCompiledMask = 0, 0, 0, 0
	f.bitsUsed, f.maxRowBytes = 8, 0 // bytes [0:8] stay zeroed for constant (width == 0) columns
	if f.extSeqUsed != 0 {
		clear(f.extState[:f.extSeqUsed])
		f.extSeqUsed = 0
	}
	f.keyArith = d.keyArith && d.keyPad && (d.keyWidth == 8 || d.keyWidth == 9)
	if !d.supported || v.shapeCount > scanSkeletonMaxShapes {
		return
	}
	f.shapesUsed = max(f.shapesUsed, uint8(v.shapeCount))
	skelUsed, maxRow := 0, 0
	for s := range v.shapeCount {
		maxRow = max(maxRow, int(d.shapeMaxRow[s]))
		meta := &d.shapes[s]
		holes := int(meta.holes)
		for h := range holes {
			plan := d.streamPlan[int(meta.first)+h]
			if plan.dictionaryCount == 0 {
				continue
			}
			first, cnt := int(plan.dictionaryFirst), int(plan.dictionaryCount)
			if first+cnt > len(f.dictOL) {
				return
			}
			for id := range cnt {
				fs := int(d.dictionary[first+id])
				f.dictOL[first+id] = uint32(fs) | uint32(int(d.dictionary[first+id+1])-fs)<<16
			}
		}
		if holes > scanSkeletonMaxHoles || s >= 64 {
			continue
		}
		opsBase := int(meta.first)
		if opsBase+holes > len(f.fixedOps) {
			continue
		}
		if d.shapeMaxRow[s] == 0 {
			skelUsed, maxRow = f.prepareExtShape(d, s, opsBase, holes, skelUsed, maxRow, meta)
			continue
		}
		baseOff, pos, okFixed := skelUsed, skelUsed, true
		var hOps [scanSkeletonMaxHoles]scanSkeletonHole
		for h := range holes {
			op := &d.holeOps[opsBase+h]
			static := op.prefix
			if op.kind == scanHoleRankAffine {
				static = op.data
			}
			var hole scanSkeletonHole
			if hole, pos, okFixed = f.packFixedHole(
				baseOff, pos, op.kind, op.pad, op.width,
				op.dFirst, op.dCount, op.mask, op.base, op.step,
				static, op.prefix, op.suffix, op.data, f.dictOL[:], d.fragments[:],
			); !okFixed {
				break
			}
			hOps[h] = hole
		}
		if okFixed {
			tailStart := uint32(0)
			if holes != 0 {
				tailStart = meta.ends[holes-1]
			}
			if sl, newPos, ok := f.finalizeFixedSkeleton(s, opsBase, holes, baseOff, pos, maxRow, meta, meta.static[tailStart:meta.ends[holes]], hOps[:]); ok {
				skelUsed, maxRow = sl, newPos
			}
		}
	}
	f.maxRowBytes = int32(maxRow)
}
