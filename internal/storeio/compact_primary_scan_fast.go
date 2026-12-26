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
	pad    uint8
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
	next      int
	cursor    int
	bit       int
	lengthBit int
	value     int64
	mask      uint64
	width     int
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
// (prefixInt and alphabet) outside CompactPrimaryScanDecoder so the pinned
// CompactPrimaryScanDecoder footprint stays unchanged (55,848 B). Callers pool
// it alongside CompactPrimaryScanDecoder and invoke ClearBorrowed before
// returning it.
type CompactPrimaryScanFast struct {
	bucket          BucketID
	generation      uint64
	prepared        bool
	keyArith        bool
	maxRowBytes     int
	fixedMask       uint64
	extMask         uint64
	extDynMask      uint64
	extCompiledMask uint16
	shapesUsed      uint8
	compiledUsed    uint8
	opsUsed         uint8
	extOpsUsed      uint8
	extSeqUsed      uint8
	skelLen         [scanSkeletonMaxShapes]uint16
	skelOff         [scanSkeletonMaxShapes]uint16
	fixedHoles      [scanSkeletonMaxShapes]uint8
	extHoles        [scanSkeletonMaxShapes]uint8
	extRefNeed      [scanSkeletonMaxShapes]uint16
	shapeSeen       [compactPrimaryScanShapes]uint8
	dictOL          [compactPrimaryScanDictionaryBounds]uint32
	refInt          [vccMaxRefHoles]int64
	refDict         [vccMaxRefHoles]uint32
	skelBuf         [scanSkeletonBytes + 128]byte
	bitsBuf         [scanBitsBytes + 8]byte
	bitsUsed        int
	fixedOps        [scanSkeletonMaxShapes * scanSkeletonMaxHoles]scanSkeletonHole
	extOps          [scanSkeletonMaxShapes * scanSkeletonMaxHoles]scanExtHole
	extState        [compactPrimaryScanStreams]scanExtStreamState
	extCompiled     [scanCompiledMaxShapes]scanCompiledPlan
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
		clear(f.fixedHoles[:f.shapesUsed])
		clear(f.extHoles[:f.shapesUsed])
		clear(f.extRefNeed[:f.shapesUsed])
		f.shapesUsed = 0
	}
}

func (f *CompactPrimaryScanFast) prepare(d *CompactPrimaryScanDecoder, v *CompactPrimaryStripeView, bucket BucketID) {
	if f.prepared && f.bucket == bucket && f.generation == v.header.Generation {
		return
	}
	f.bucket = bucket
	f.generation = v.header.Generation
	f.prepared = true
	f.fixedMask = 0
	f.extMask = 0
	f.extDynMask = 0
	f.extCompiledMask = 0
	f.bitsUsed = 8 // bytes [0:8] stay zeroed for constant (width == 0) columns
	f.maxRowBytes = 0
	if f.extSeqUsed != 0 {
		clear(f.extState[:f.extSeqUsed])
		f.extSeqUsed = 0
	}
	f.keyArith = d.keyArith && d.keyPad && (d.keyWidth == 8 || d.keyWidth == 9)
	if !d.supported || v.shapeCount > scanSkeletonMaxShapes {
		return
	}
	if uint8(v.shapeCount) > f.shapesUsed {
		f.shapesUsed = uint8(v.shapeCount)
	}
	skelUsed := 0
	maxRow := 0
	for s := range v.shapeCount {
		need := int(d.shapeMaxRow[s])
		if need > maxRow {
			maxRow = need
		}
		meta := &d.shapes[s]
		holes := int(meta.holes)
		for h := range holes {
			sa := int(meta.first) + h
			plan := d.streamPlan[sa]
			if plan.dictionaryCount == 0 {
				continue
			}
			first := int(plan.dictionaryFirst)
			cnt := int(plan.dictionaryCount)
			if first+cnt > len(f.dictOL) {
				return
			}
			for id := range cnt {
				fs := int(d.dictionary[first+id])
				fe := int(d.dictionary[first+id+1])
				f.dictOL[first+id] = uint32(fs) | uint32(fe-fs)<<16
			}
		}
		if holes > scanSkeletonMaxHoles || s >= 64 {
			continue
		}
		opsBase := s * scanSkeletonMaxHoles
		if opsBase+holes > len(f.fixedOps) {
			continue
		}
		if need == 0 {
			// Build an extended descriptor (and fixed-offset skeleton if every
			// hole has exact constant width) for shapes containing prefixInt or
			// alphabet streams.
			var eOps [scanSkeletonMaxHoles]scanExtHole
			var hOps [scanSkeletonMaxHoles]scanSkeletonHole
			okExt := true
			okFixed := true
			baseOff := skelUsed
			pos := baseOff
			prevEnd := uint32(0)
			estMax := 0
			seqEnd := 0
			var refNeed uint16
			hasDyn := false
			for h := range holes {
				sa := int(meta.first) + h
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
					first := int(plan.dictionaryFirst)
					cnt := int(plan.dictionaryCount)
					if first+cnt > len(f.dictOL) {
						okExt = false
						break
					}
					w := int(f.dictOL[first] >> 16)
					maxFrag := w
					sameW := true
					for id := 1; id < cnt; id++ {
						fw := int(f.dictOL[first+id] >> 16)
						if fw != w {
							sameW = false
						}
						if fw > maxFrag {
							maxFrag = fw
						}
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
					if okFixed && sameW && pos+w <= len(f.skelBuf) {
						fs0 := int(f.dictOL[first] & 0xffff)
						copy(f.skelBuf[pos:pos+w], d.fragments[fs0:fs0+w])
						hOps[h] = scanSkeletonHole{
							off: uint16(pos - baseOff), width: uint8(sv.width), kind: scanHoleDictFrag,
							dFirst: plan.dictionaryFirst, dCount: plan.dictionaryCount,
							mask: uint64(1)<<uint(sv.width) - 1, data: sv.data,
						}
						pos += w
					} else {
						okFixed = false
					}
				case sv.kind == compactStreamRankAffine && len(sv.data) == 18:
					pfx, ok1 := sv.dictionaryEntry(0)
					sfx, ok2 := sv.dictionaryEntry(1)
					if !ok1 || !ok2 {
						okExt = false
						break
					}
					pad := sv.data[0] & 1
					width := sv.data[1]
					digitsMax := 20
					if pad != 0 && int(width) > digitsMax {
						digitsMax = int(width)
					}
					estMax += len(static) + len(pfx) + digitsMax + len(sfx)
					joinedStatic, joinedPfx := static, pfx
					if !okFixed {
						if jLen := len(static) + len(pfx); jLen > 0 && jLen <= 32 && skelUsed+32 <= len(f.skelBuf) {
							jOff := skelUsed
							copy(f.skelBuf[jOff:], static)
							copy(f.skelBuf[jOff+len(static):], pfx)
							joinedStatic = f.skelBuf[jOff : jOff+jLen : jOff+32]
							joinedPfx = nil
							skelUsed += 32
						}
					}
					eOps[h] = scanExtHole{
						kind: scanExtRankAffine, pad: pad, width: width,
						base:   int64(binary.LittleEndian.Uint64(sv.data[2:])),
						step:   int64(binary.LittleEndian.Uint64(sv.data[10:])),
						static: joinedStatic, prefix: joinedPfx, suffix: sfx,
					}
					if okFixed && pad != 0 && width == 8 && pos+len(static)+len(pfx)+8+len(sfx) <= len(f.skelBuf) {
						pos += copy(f.skelBuf[pos:], static)
						pos += copy(f.skelBuf[pos:], pfx)
						hOps[h] = scanSkeletonHole{
							off: uint16(pos - baseOff), width: width, kind: scanHoleRankAffine,
							base: eOps[h].base, step: eOps[h].step, pad: 1,
						}
						pos += 8
						pos += copy(f.skelBuf[pos:], sfx)
					} else {
						okFixed = false
					}
				case sv.kind == compactStreamFOR && len(sv.data) >= 8 && sv.width <= 56:
					estMax += len(static) + 21
					eOps[h] = scanExtHole{
						kind: scanExtFOR, width: sv.width,
						mask:   uint64(1)<<uint(sv.width) - 1,
						base:   int64(binary.LittleEndian.Uint64(sv.data)),
						static: static, data: sv.data[8:],
					}
					okFixed = false
				case sv.kind == compactStreamDelta && len(sv.data) >= 12:
					estMax += len(static) + 21
					eOps[h] = scanExtHole{
						kind: scanExtDelta, static: static, data: sv.data,
					}
					if sa+1 > seqEnd {
						seqEnd = sa + 1
					}
					okFixed = false
				case sv.kind == compactStreamDeltaPack && len(sv.data) >= 13:
					estMax += len(static) + 21
					eOps[h] = scanExtHole{
						kind: scanExtDeltaPack, static: static, data: sv.data,
					}
					if sa+1 > seqEnd {
						seqEnd = sa + 1
					}
					okFixed = false
				case sv.kind == compactStreamDate && len(sv.data) >= 4 && sv.width <= 56:
					estMax += len(static) + 12
					eOps[h] = scanExtHole{
						kind: scanExtDate, width: sv.width,
						mask:   uint64(1)<<uint(sv.width) - 1,
						base:   int64(int32(binary.LittleEndian.Uint32(sv.data))),
						static: static, data: sv.data[4:],
					}
					if okFixed && pos+len(static)+12 <= len(f.skelBuf) {
						pos += copy(f.skelBuf[pos:], static)
						hOps[h] = scanSkeletonHole{
							off: uint16(pos - baseOff), width: sv.width, kind: scanHoleDate,
							mask: eOps[h].mask, base: eOps[h].base, data: sv.data[4:],
						}
						pos += 12
					} else {
						okFixed = false
					}
				case sv.kind == compactStreamPrefixInt && sv.dictCount == 2 && len(sv.data) >= 2:
					pfx, ok1 := sv.dictionaryEntry(0)
					sfx, ok2 := sv.dictionaryEntry(1)
					if !ok1 || !ok2 {
						okExt = false
						break
					}
					pad := sv.data[0] & 1
					width := sv.data[1]
					digitsMax := 20
					if pad != 0 && int(width) > digitsMax {
						digitsMax = int(width)
					}
					estMax += len(static) + len(pfx) + digitsMax + len(sfx)
					if sv.data[0]&2 != 0 {
						if len(sv.data) != 18 {
							okExt = false
							break
						}
						eOps[h] = scanExtHole{
							kind: scanExtPrefixIntLinear, pad: pad, width: width,
							base:   int64(binary.LittleEndian.Uint64(sv.data[2:])),
							step:   int64(binary.LittleEndian.Uint64(sv.data[10:])),
							static: static, prefix: pfx, suffix: sfx,
						}
						if okFixed && pad != 0 && width == 8 && pos+len(static)+len(pfx)+8+len(sfx) <= len(f.skelBuf) {
							pos += copy(f.skelBuf[pos:], static)
							pos += copy(f.skelBuf[pos:], pfx)
							hOps[h] = scanSkeletonHole{
								off: uint16(pos - baseOff), width: width, kind: scanExtPrefixIntLinear,
								base: eOps[h].base, step: eOps[h].step, pad: 1,
							}
							pos += 8
							pos += copy(f.skelBuf[pos:], sfx)
						} else {
							okFixed = false
						}
					} else {
						kind := scanExtPrefixIntRestart
						if sv.data[0]&4 != 0 {
							kind = scanExtPrefixIntPacked
						}
						eOps[h] = scanExtHole{
							kind: kind, pad: pad, width: width,
							static: static, prefix: pfx, suffix: sfx, data: sv.data,
						}
						if sa+1 > seqEnd {
							seqEnd = sa + 1
						}
						okFixed = false
					}
				case sv.kind == compactStreamAlphabet && (sv.dictCount == 1 || sv.dictCount == 3) && sv.width <= 16:
					alpha, pfx, sfx, ok := sv.alphabetParts()
					if !ok || len(alpha) == 0 {
						okExt = false
						break
					}
					alphaBase := contiguousAlphabetBase(alpha)
					estMax += len(static) + len(pfx) + 64 + len(sfx)
					hasDyn = true
					eOps[h] = scanExtHole{
						kind: scanExtAlphabet, width: sv.width, alphaBase: alphaBase,
						mask:   uint64(1)<<uint(sv.width) - 1,
						static: static, data: sv.data, prefix: pfx, suffix: sfx, alpha: alpha,
					}
					if sa+1 > seqEnd {
						seqEnd = sa + 1
					}
					okFixed = false
				case sv.kind == compactStreamCrossDelta && len(sv.data) >= vccCrossDeltaHdrBytes:
					refHole := int(binary.LittleEndian.Uint16(sv.data[0:]))
					if refHole >= h || refHole >= vccMaxRefHoles {
						okExt = false
						break
					}
					bw := sv.data[2]
					excCount := int(binary.LittleEndian.Uint32(sv.data[12:]))
					packedLen := vccCrossDeltaPackedBytes(int(d.shapeRows[s]), bw)
					if vccCrossDeltaHdrBytes+packedLen+excCount*vccCrossDeltaExcBytes > len(sv.data) {
						okExt = false
						break
					}
					var dMask uint64
					if bw == 64 {
						dMask = ^uint64(0)
					} else {
						dMask = uint64(1)<<uint(bw) - 1
					}
					refNeed |= 1 << uint(refHole)
					isDate := sv.data[3]&vccStreamFlagDate != 0
					if isDate {
						estMax += len(static) + 12
					} else {
						estMax += len(static) + 21
					}
					eOps[h] = scanExtHole{
						kind: scanExtCrossDelta, pad: sv.data[3], width: bw,
						dFirst: uint16(refHole),
						dCount: uint16(excCount),
						mask:   dMask,
						base:   int64(binary.LittleEndian.Uint64(sv.data[4:])),
						step:   int64(packedLen),
						static: static,
						data:   sv.data,
						prefix: sv.data[vccCrossDeltaHdrBytes : vccCrossDeltaHdrBytes+packedLen],
						suffix: sv.data[vccCrossDeltaHdrBytes+packedLen:],
					}
					okFixed = false
				case sv.kind == compactStreamCrossFD && len(sv.data) >= vccCrossFDHdrBytes && sv.dictCount > 0:
					refHole := int(binary.LittleEndian.Uint16(sv.data[0:]))
					if refHole >= h || refHole >= vccMaxRefHoles {
						okExt = false
						break
					}
					refDictCount := int(binary.LittleEndian.Uint16(sv.data[2:]))
					excCount := int(binary.LittleEndian.Uint16(sv.data[4:]))
					mapWidth := int(sv.data[6])
					mapLen := refDictCount * mapWidth
					if vccCrossFDHdrBytes+mapLen > len(sv.data) {
						okExt = false
						break
					}
					refNeed |= 1 << uint(refHole)
					maxFrag := 0
					prevEndD := 0
					for id := range sv.dictCount {
						curEnd := int(binary.LittleEndian.Uint16(sv.dictDir[id*2:]))
						if curEnd-prevEndD > maxFrag {
							maxFrag = curEnd - prevEndD
						}
						prevEndD = curEnd
					}
					estMax += len(static) + maxFrag
					// Pack [lenByte, static+entry, zero-pad] per dictionary ID in f.skelBuf
					// so scanExtCrossFD emits both static prefix and entry in one fixed blit.
					var fdPackPad uint8
					var fdPackOff uint16
					fdPackPad, fdPackOff, skelUsed = packCrossFDTable(
						f.skelBuf[:], skelUsed, pos, static, sv.dictDir, sv.dictData,
						sv.dictCount, len(static)+maxFrag,
					)
					eOps[h] = scanExtHole{
						kind: scanExtCrossFD, pad: fdPackPad, width: uint8(mapWidth),
						dFirst: uint16(refHole), dCount: uint16(sv.dictCount),
						alphaBase: fdPackOff,
						mask:      uint64(refDictCount),
						step:      int64(excCount),
						static:    static,
						data:      sv.data[vccCrossFDHdrBytes+mapLen:],
						suffix:    sv.data[vccCrossFDHdrBytes : vccCrossFDHdrBytes+mapLen],
						alpha:     sv.dictDir, prefix: sv.dictData,
					}
					okFixed = false
				default:
					okExt = false
				}
				if !okExt {
					break
				}
			}
			if okExt {
				tail := meta.static[prevEnd:meta.ends[holes]]
				estMax += len(tail)
				if estMax > maxRow {
					maxRow = estMax
				}
				copy(f.extOps[opsBase:opsBase+holes], eOps[:holes])
				f.extHoles[s] = uint8(holes)
				f.extRefNeed[s] = refNeed
				if hasDyn {
					f.extDynMask |= 1 << uint(s)
				}
				if n := opsBase + holes; n > int(f.extOpsUsed) {
					f.extOpsUsed = uint8(n)
				}
				if seqEnd > int(f.extSeqUsed) {
					f.extSeqUsed = uint8(seqEnd)
				}
				f.extMask |= 1 << uint(s)
				if okFixed && pos+len(tail) <= len(f.skelBuf) {
					pos += copy(f.skelBuf[pos:], tail)
					f.skelOff[s] = uint16(baseOff)
					f.skelLen[s] = uint16(pos - baseOff)
					f.fixedHoles[s] = uint8(holes)
					copy(f.fixedOps[opsBase:opsBase+holes], hOps[:holes])
					if n := opsBase + holes; n > int(f.opsUsed) {
						f.opsUsed = uint8(n)
					}
					f.fixedMask |= 1 << uint(s)
					skelUsed = pos
					if sl := int(f.skelLen[s]); sl > maxRow {
						maxRow = sl
					}
				} else if !hasDyn && seqEnd == 0 && s < scanCompiledMaxShapes {
					skelUsed = f.compileExtShape(d, s, eOps[:holes], tail, refNeed, skelUsed)
				}
			}
			continue
		}
		// Build a pre-rendered fixed-offset skeleton when every hole in shape s
		// has an exact constant byte width.
		baseOff := skelUsed
		pos := baseOff
		okFixed := true
		var hOps [scanSkeletonMaxHoles]scanSkeletonHole
		for h := range holes {
			sa := int(meta.first) + h
			op := &d.holeOps[sa]
			switch op.kind {
			case scanHoleDictFrag16, scanHoleDictFrag32, scanHoleDictFrag:
				if op.dCount == 0 {
					okFixed = false
					break
				}
				first := int(op.dFirst)
				w := int(f.dictOL[first] >> 16)
				for id := 1; id < int(op.dCount); id++ {
					if int(f.dictOL[first+id]>>16) != w {
						okFixed = false
						break
					}
				}
				if !okFixed || pos+w > len(f.skelBuf) {
					okFixed = false
					break
				}
				fs0 := int(f.dictOL[first] & 0xffff)
				copy(f.skelBuf[pos:pos+w], d.fragments[fs0:fs0+w])
				hOps[h] = scanSkeletonHole{
					off: uint16(pos - baseOff), width: op.width, kind: op.kind,
					dFirst: op.dFirst, dCount: op.dCount, mask: op.mask, data: op.data,
				}
				pos += w
			case scanHoleDate:
				if pos+len(op.prefix)+12 > len(f.skelBuf) {
					okFixed = false
					break
				}
				pos += copy(f.skelBuf[pos:], op.prefix)
				hOps[h] = scanSkeletonHole{
					off: uint16(pos - baseOff), width: op.width, kind: scanHoleDate,
					mask: op.mask, base: op.base, data: op.data,
				}
				pos += 12
			case scanHoleRankAffine:
				if op.pad == 0 || op.width != 8 || pos+len(op.data)+len(op.prefix)+8+len(op.suffix) > len(f.skelBuf) {
					okFixed = false
					break
				}
				pos += copy(f.skelBuf[pos:], op.data)
				pos += copy(f.skelBuf[pos:], op.prefix)
				hOps[h] = scanSkeletonHole{
					off: uint16(pos - baseOff), width: op.width, kind: scanHoleRankAffine,
					base: op.base, step: op.step, pad: 1,
				}
				pos += 8
				pos += copy(f.skelBuf[pos:], op.suffix)
			default:
				okFixed = false
			}
			if !okFixed {
				break
			}
		}
		if okFixed {
			tailStart := uint32(0)
			if holes != 0 {
				tailStart = meta.ends[holes-1]
			}
			tail := meta.static[tailStart:meta.ends[holes]]
			if pos+len(tail) <= len(f.skelBuf) {
				pos += copy(f.skelBuf[pos:], tail)
				f.skelOff[s] = uint16(baseOff)
				f.skelLen[s] = uint16(pos - baseOff)
				f.fixedHoles[s] = uint8(holes)
				copy(f.fixedOps[opsBase:opsBase+holes], hOps[:holes])
				if n := opsBase + holes; n > int(f.opsUsed) {
					f.opsUsed = uint8(n)
				}
				f.fixedMask |= 1 << uint(s)
				skelUsed = pos
				if sl := int(f.skelLen[s]); sl > maxRow {
					maxRow = sl
				}
			}
		}
	}
	f.maxRowBytes = maxRow
}
