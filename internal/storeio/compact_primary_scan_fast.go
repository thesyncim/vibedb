package storeio

import (
	"encoding/binary"
	"strconv"
)

// canonicalDigits1000 packs 1..3 ASCII digits for v in [0, 1000):
// low 24 bits hold the digits in little-endian byte order, top 8 bits hold the
// length (1, 2, or 3). One load and one PutUint32 replace division/branch chains.
var canonicalDigits1000 = func() (out [1000]uint32) {
	for v := range 1000 {
		switch {
		case v < 10:
			out[v] = uint32('0'+v) | 1<<24
		case v < 100:
			out[v] = uint32('0'+v/10) | uint32('0'+v%10)<<8 | 2<<24
		default:
			out[v] = uint32('0'+v/100) | uint32('0'+(v/10)%10)<<8 | uint32('0'+v%10)<<16 | 3<<24
		}
	}
	return
}()

// canonicalDigits1000Pad3 packs exactly 3 zero-padded ASCII digits in little-endian
// byte order so 4..6 digit numbers need only one division by 1000 and two stores.
var canonicalDigits1000Pad3 = func() (out [1000]uint32) {
	for v := range 1000 {
		out[v] = uint32('0'+v/100) | uint32('0'+(v/10)%10)<<8 | uint32('0'+v%10)<<16
	}
	return
}()

// compactDateTail6 packs "-MM-DD\"" (7 bytes) for each day offset in the
// 4-year March-based cycle alongside its year offset in bits 56..63.
var compactDateTail6 = func() (out [1461]uint64) {
	for i, packed := range compactDateFourYear {
		yr := uint64(packed >> 9)
		m := int(packed>>5) & 15
		d := int(packed) & 31
		out[i] = uint64('-') |
			uint64('0'+m/10)<<8 | uint64('0'+m%10)<<16 |
			uint64('-')<<24 |
			uint64('0'+d/10)<<32 | uint64('0'+d%10)<<40 |
			uint64('"')<<48 |
			yr<<56
	}
	return
}()

func contiguousAlphabetBase(alpha []byte) uint16 {
	if len(alpha) == 0 || int(alpha[len(alpha)-1])-int(alpha[0]) != len(alpha)-1 {
		return 0
	}
	base := alpha[0]
	for k := 1; k < len(alpha)-1; k++ {
		if alpha[k] != base+byte(k) {
			return 0
		}
	}
	return uint16(base) + 1
}

// compactDateYearPrefix packs "\"YYYY" in bytes 0..4 (bytes 5..7 zero) for
// years 1900..2103 so writeCompactDate12Fast writes all 12 bytes in two stores
// and fits cleanly inside Go's inlining budget.
var compactDateYearPrefix = func() (out [204]uint64) {
	for i := range len(out) {
		y := 1900 + i
		out[i] = uint64('"') |
			uint64('0'+y/1000)<<8 |
			uint64('0'+(y/100)%10)<<16 |
			uint64('0'+(y/10)%10)<<24 |
			uint64('0'+y%10)<<32
	}
	return
}()

// writeCompactDate12Fast writes exact 12 bytes "\"YYYY-MM-DD\"" into dst[:12].
func writeCompactDate12Fast(dst []byte, ordinal int32) {
	_ = dst[11]
	if uint32(ordinal-694020) < 767009-694020 {
		// 1900-03-01..2099-12-31 has an exact 1461-day 4-year cycle (2000 is leap).
		// 2939745 == floor(2^32 / 1461) + 1 is exact across this range.
		d := uint64(ordinal - 694020)
		cycle := (d * 2939745) >> 32
		packed := compactDateTail6[d-cycle*1461]
		yr := compactDateYearPrefix[cycle*4+(packed>>56)]
		binary.LittleEndian.PutUint64(dst, yr|packed<<40)
		binary.LittleEndian.PutUint32(dst[8:], uint32(packed>>24))
		return
	}
	writeCompactDate12Slow(dst, ordinal)
}

func writeCompactDate12Slow(dst []byte, ordinal int32) {
	_ = dst[11]
	z := int(ordinal) - 60
	var era int
	var day uint
	if z >= 0 {
		era = int(uint(z) / 146097)
		day = uint(z) - uint(era)*146097
	} else {
		era = -1
		day = uint(z + 146097)
	}
	day += min(day/36524, 3)
	cycle := day / 1461
	packed := compactDateTail6[day-cycle*1461]
	year := uint(era*400 + int(cycle)*4 + int(packed>>56))
	cent := year / 100
	dst[0] = '"'
	binary.LittleEndian.PutUint16(dst[1:], canonicalDecimalPairU16[cent])
	binary.LittleEndian.PutUint16(dst[3:], canonicalDecimalPairU16[year-cent*100])
	binary.LittleEndian.PutUint32(dst[5:], uint32(packed))
	binary.LittleEndian.PutUint16(dst[9:], uint16(packed>>32))
	dst[11] = '"'
}

func writeCanonicalUint6Fast(dst []byte, v uint64) int {
	if v < 1000 {
		p := canonicalDigits1000[v]
		binary.LittleEndian.PutUint32(dst, p)
		return int(p >> 24)
	}
	// Exact magic reciprocal for v < 1_000_000: 2^38/1000 = 274877906.944.
	// Single 64-bit multiply + shift replaces 128-bit UMULH on hot scan paths.
	q := (v * 274877907) >> 38
	p := canonicalDigits1000[q]
	n := int(p >> 24)
	binary.LittleEndian.PutUint32(dst, p)
	binary.LittleEndian.PutUint32(dst[n:], canonicalDigits1000Pad3[v-q*1000])
	return n + 3
}

func writeCanonicalUint9Fast(dst []byte, v uint64) int {
	if v < 1_000_000 {
		return writeCanonicalUint6Fast(dst, v)
	}
	hi := v / 1_000_000
	rem := v - hi*1_000_000
	mid := rem / 1000
	p := canonicalDigits1000[hi]
	n := int(p >> 24)
	binary.LittleEndian.PutUint32(dst, p)
	binary.LittleEndian.PutUint32(dst[n:], canonicalDigits1000Pad3[mid])
	binary.LittleEndian.PutUint32(dst[n+3:], canonicalDigits1000Pad3[rem-mid*1000])
	return n + 6
}

func writeCanonicalIntFast(dst []byte, v int64) int {
	if uint64(v) < 1_000_000 {
		return writeCanonicalUint6Fast(dst, uint64(v))
	}
	return writeCanonicalIntSlow(dst, v)
}

func writeCanonicalIntSlow(dst []byte, v int64) int {
	if v < 0 && v > -1_000_000 {
		dst[0] = '-'
		return 1 + writeCanonicalUint6Fast(dst[1:], uint64(-v))
	}
	if v >= 0 {
		if v < 1_000_000_000 {
			return writeCanonicalUint9Fast(dst, uint64(v))
		}
		return len(strconv.AppendUint(dst[:0], uint64(v), 10))
	}
	if v > -1_000_000_000 {
		dst[0] = '-'
		return 1 + writeCanonicalUint9Fast(dst[1:], uint64(-v))
	}
	return len(strconv.AppendInt(dst[:0], v, 10))
}

func writeFixedUint8Fast(dst []byte, v uint32) {
	_ = dst[7]
	hi := v / 10_000
	lo := v - hi*10_000
	a := hi / 100
	c := lo / 100
	binary.LittleEndian.PutUint16(dst[0:], canonicalDecimalPairU16[a])
	binary.LittleEndian.PutUint16(dst[2:], canonicalDecimalPairU16[hi-a*100])
	binary.LittleEndian.PutUint16(dst[4:], canonicalDecimalPairU16[c])
	binary.LittleEndian.PutUint16(dst[6:], canonicalDecimalPairU16[lo-c*100])
}

func writeFixedUint9Fast(dst []byte, v uint32) {
	_ = dst[8]
	if v < 100_000_000 {
		dst[0] = '0'
		writeFixedUint8Fast(dst[1:], v)
		return
	}
	top := v / 100_000_000
	dst[0] = byte('0' + top)
	writeFixedUint8Fast(dst[1:], v-top*100_000_000)
}

// scanCopyTiny is kept small so the Go compiler inlines short static JSON
// fragments and key prefixes without calling scanCopyFast or runtime.memmove.
func scanCopyTiny(dst, src []byte) int {
	n := len(src)
	if n <= 16 && cap(src) >= 16 {
		*(*[16]byte)(dst) = *(*[16]byte)(src[:16])
		return n
	}
	if n <= 32 && cap(src) >= 32 {
		*(*[32]byte)(dst) = *(*[32]byte)(src[:32])
		return n
	}
	if n > 16 {
		return scanCopyFast(dst, src)
	}
	if n >= 8 {
		binary.LittleEndian.PutUint64(dst, binary.LittleEndian.Uint64(src))
		binary.LittleEndian.PutUint64(dst[n-8:], binary.LittleEndian.Uint64(src[n-8:]))
		return n
	}
	return scanCopyUnder8(dst, src)
}

func scanCopyUnder8(dst, src []byte) int {
	n := len(src)
	if n >= 4 {
		binary.LittleEndian.PutUint32(dst, binary.LittleEndian.Uint32(src))
		binary.LittleEndian.PutUint32(dst[n-4:], binary.LittleEndian.Uint32(src[n-4:]))
		return n
	}
	if n == 0 {
		return 0
	}
	dst[0] = src[0]
	if n > 1 {
		dst[n-1] = src[n-1]
		if n == 3 {
			dst[1] = src[1]
		}
	}
	return n
}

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
					maxStaticEntry := len(static) + maxFrag
					if maxStaticEntry <= 15 && sv.dictCount <= 64 {
						needPack := sv.dictCount*16 + 1
						if skelUsed+needPack <= len(f.skelBuf) && skelUsed >= pos {
							base := skelUsed
							prevD := 0
							for id := range sv.dictCount {
								curEnd := int(binary.LittleEndian.Uint16(sv.dictDir[id*2:]))
								p := base + id*16
								el := copy(f.skelBuf[p+1:p+16], static)
								el += copy(f.skelBuf[p+1+el:p+16], sv.dictData[prevD:curEnd])
								f.skelBuf[p] = byte(el)
								prevD = curEnd
							}
							fdPackPad = 1
							fdPackOff = uint16(base)
							skelUsed = base + sv.dictCount*16
						}
					} else if maxStaticEntry <= 31 && sv.dictCount <= 64 {
						needPack := sv.dictCount*32 + 1
						if skelUsed+needPack <= len(f.skelBuf) && skelUsed >= pos {
							base := skelUsed
							prevD := 0
							for id := range sv.dictCount {
								curEnd := int(binary.LittleEndian.Uint16(sv.dictDir[id*2:]))
								p := base + id*32
								el := copy(f.skelBuf[p+1:p+32], static)
								el += copy(f.skelBuf[p+1+el:p+32], sv.dictData[prevD:curEnd])
								f.skelBuf[p] = byte(el)
								prevD = curEnd
							}
							fdPackPad = 2
							fdPackOff = uint16(base)
							skelUsed = base + sv.dictCount*32
						}
					} else if maxStaticEntry <= 63 && sv.dictCount <= 64 {
						needPack := sv.dictCount*64 + 1
						if skelUsed+needPack <= len(f.skelBuf) && skelUsed >= pos {
							base := skelUsed
							prevD := 0
							for id := range sv.dictCount {
								curEnd := int(binary.LittleEndian.Uint16(sv.dictDir[id*2:]))
								p := base + id*64
								el := copy(f.skelBuf[p+1:p+64], static)
								el += copy(f.skelBuf[p+1+el:p+64], sv.dictData[prevD:curEnd])
								f.skelBuf[p] = byte(el)
								prevD = curEnd
							}
							fdPackPad = 3
							fdPackOff = uint16(base)
							skelUsed = base + sv.dictCount*64
						}
					}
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

// drainLeaf drains rows [startRow, limit) of a zero-overflow compact leaf using
// inline shape decoding, block-batched shape ordinals, pre-rendered fixed-offset
// skeleton blits when eligible, packed dictOL lookups, and canonicalDigits1000.
func (f *CompactPrimaryScanFast) drainLeaf(
	d *CompactPrimaryScanDecoder,
	dst []byte,
	v *CompactPrimaryStripeView,
	bucket BucketID,
	startRow, limit int,
	fn func(key, value []byte) error,
) ([]byte, int, bool, error) {
	if f == nil || d == nil || v == nil || startRow >= limit {
		return dst, startRow, true, nil
	}
	if d.prepared && d.bucket == bucket &&
		d.generation == v.header.Generation && startRow <= d.lastRow {
		d.prepared = false
		f.prepared = false
	}
	d.prepare(v, bucket)
	f.prepare(d, v, bucket)
	if !d.supported || !f.keyArith || f.maxRowBytes == 0 ||
		startRow != d.keyState.next || limit > d.key.count || limit > int(d.leafRows) ||
		v.shapeCount > len(f.shapeSeen) {
		return dst, startRow, false, nil
	}
	firstKey := d.keyBase + int64(startRow)*d.keyStep
	lastKey := d.keyBase + int64(limit-1)*d.keyStep
	keyDigits := int(d.keyWidth)
	keyCap := int64(100_000_000)
	if keyDigits == 9 {
		keyCap = 1_000_000_000
	}
	if firstKey < 0 || lastKey < 0 || firstKey >= keyCap || lastKey >= keyCap {
		return dst, startRow, false, nil
	}
	extMask := f.extMask
	for s := range v.shapeCount {
		if d.shapeMaxRow[s] == 0 && (s >= 64 || extMask&(1<<uint(s)) == 0) {
			return dst, startRow, false, nil
		}
	}
	kp := d.keyPrefix
	ks := d.keySuffix
	kpLen := len(kp)
	ksLen := len(ks)
	keyEnd := kpLen + keyDigits + ksLen
	need := keyEnd + max(f.maxRowBytes+128, 512)
	if cap(dst) < need {
		dst = make([]byte, need)
	}
	out := dst[:need]
	shapeCount := v.shapeCount
	shapeWidth := v.shapeWidth
	shapeCodes := v.shapeCodes
	rankTable := v.rankTable
	frags := d.fragments[:]
	fragsLen := len(frags)
	dictOL := f.dictOL[:]
	dateLimit := int32(compactDaysBeforeYear(10_000))
	fixedMask := f.fixedMask
	extCompiledMask := f.extCompiledMask
	skel := f.skelBuf[:]
	keyVal := firstKey
	keyStep := d.keyStep
	row := startRow
	singleShape := shapeCount == 1
	fastShape2 := shapeWidth == 2
	shapeMask := uint64(1<<uint(shapeWidth)) - 1
	var rankBase [compactPrimaryScanShapes]uint16

	// Hoist constant key prefix and suffix once per leaf; fn receives a
	// read-only borrowed slice and only out[kpLen:kpLen+keyDigits] varies.
	switch kpLen {
	case 0:
	case 4:
		binary.LittleEndian.PutUint32(out, binary.LittleEndian.Uint32(kp))
	case 12:
		binary.LittleEndian.PutUint64(out, binary.LittleEndian.Uint64(kp))
		binary.LittleEndian.PutUint32(out[8:], binary.LittleEndian.Uint32(kp[8:]))
	default:
		scanCopyFast(out, kp)
	}
	if ksLen != 0 {
		scanCopyFast(out[kpLen+keyDigits:], ks)
	}

	if singleShape && fixedMask&1 == 0 && extCompiledMask&1 != 0 && limit <= int(d.shapeRows[0]) {
		plan := &f.extCompiled[0]
		safeLimit := limit
		if int(plan.safeOrd) < safeLimit {
			safeLimit = int(plan.safeOrd)
		}
		if keyDigits == 8 {
			for row+4 <= safeLimit {
				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
				pos, ok := f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++
			}
		} else {
			for row+4 <= safeLimit {
				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
				pos, ok := f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++

				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
				pos, ok = f.emitCompiledRowFast(out, keyEnd, plan, row, row, dictOL, frags, skel)
				if !ok {
					break
				}
				keyVal += keyStep
				if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
					d.keyState.value = keyVal - keyStep
					d.keyState.next = row + 1
					d.lastRow = row
					return out, row + 1, true, err
				}
				row++
			}
		}
	}

	// Fast path for multi-shape leaves with shapeWidth==2, shapeCount<=4,
	// keyDigits==8, and every shape compiled to straight-line fastID in {1, 2}.
	if !singleShape && fixedMask == 0 && fastShape2 && shapeCount <= 4 && keyDigits == 8 {
		allFast10 := true
		for s := range shapeCount {
			if s >= scanCompiledMaxShapes || extCompiledMask&(1<<uint(s)) == 0 {
				allFast10 = false
				break
			}
			fid := f.extCompiled[s].fastID
			if fid != 1 && fid != 2 {
				allFast10 = false
				break
			}
		}
		if allFast10 {
			var nextOrd [4]int
			var safeOrds [4]int
			var shapeLim [4]int
			for s := range shapeCount {
				safeOrds[s] = int(f.extCompiled[s].safeOrd)
				shapeLim[s] = int(d.shapeRows[s])
			}
			fastKeyStep1 := keyStep == 1
			lastDigit := byte('0' + uint32(keyVal)%10)
			hasValBuf := len(out) >= keyEnd+512
			if fastKeyStep1 {
				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
			}
			keySlice := out[:keyEnd:keyEnd]
			valSlice := out[keyEnd:]
			for row < limit {
				block := row >> 6
				blockEnd := (block + 1) << 6
				if blockEnd > limit {
					blockEnd = limit
				}
				rtOff := block * shapeCount * 2
				for s := range shapeCount {
					nextOrd[s] = int(binary.LittleEndian.Uint16(rankTable[rtOff+s*2:]))
				}
				for at := block << 6; at < row; at++ {
					ps := int((shapeCodes[at>>2] >> uint((at&3)<<1)) & 3)
					if ps >= shapeCount {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
					nextOrd[ps]++
				}
				for row < blockEnd {
					if hasValBuf && fastKeyStep1 && row&3 == 0 && row+4 <= blockEnd && row != startRow && lastDigit <= '6' {
						valBuf := (*[512]byte)(valSlice)
						sc := shapeCodes[row>>2]
						s0 := int(sc & 3)
						s1 := int((sc >> 2) & 3)
						s2 := int((sc >> 4) & 3)
						s3 := int((sc >> 6) & 3)
						if s0 < shapeCount && s1 < shapeCount && s2 < shapeCount && s3 < shapeCount {
							o0 := nextOrd[s0]
							if o0 < safeOrds[s0] {
								nextOrd[s0] = o0 + 1
								o1 := nextOrd[s1]
								if o1 < safeOrds[s1] {
									nextOrd[s1] = o1 + 1
									o2 := nextOrd[s2]
									if o2 < safeOrds[s2] {
										nextOrd[s2] = o2 + 1
										o3 := nextOrd[s3]
										if o3 < safeOrds[s3] {
											nextOrd[s3] = o3 + 1

											// Row 0
											lastDigit++
											out[kpLen+7] = lastDigit
											p0 := &f.extCompiled[s0]
											var n0 int
											var ok0 bool
											if p0.fastID == 1 {
												n0, ok0 = emitCompiledShape10F32Buf(valBuf, p0, row, o0, &f.skelBuf, &f.bitsBuf)
											} else {
												n0, ok0 = emitCompiledShape10F64Buf(valBuf, p0, row, o0, &f.skelBuf, &f.bitsBuf)
											}
											if !ok0 {
												d.keyState.next = row
												d.lastRow = row - 1
												return out, row, false, nil
											}
											keyVal++
											if err := fn(keySlice, valSlice[:n0]); err != nil {
												d.keyState.value = keyVal - 1
												d.keyState.next = row + 1
												d.lastRow = row
												return out, row + 1, true, err
											}
											row++

											// Row 1
											lastDigit++
											out[kpLen+7] = lastDigit
											p1 := &f.extCompiled[s1]
											var n1 int
											var ok1 bool
											if p1.fastID == 1 {
												n1, ok1 = emitCompiledShape10F32Buf(valBuf, p1, row, o1, &f.skelBuf, &f.bitsBuf)
											} else {
												n1, ok1 = emitCompiledShape10F64Buf(valBuf, p1, row, o1, &f.skelBuf, &f.bitsBuf)
											}
											if !ok1 {
												d.keyState.next = row
												d.lastRow = row - 1
												return out, row, false, nil
											}
											keyVal++
											if err := fn(keySlice, valSlice[:n1]); err != nil {
												d.keyState.value = keyVal - 1
												d.keyState.next = row + 1
												d.lastRow = row
												return out, row + 1, true, err
											}
											row++

											// Row 2
											lastDigit++
											out[kpLen+7] = lastDigit
											p2 := &f.extCompiled[s2]
											var n2 int
											var ok2 bool
											if p2.fastID == 1 {
												n2, ok2 = emitCompiledShape10F32Buf(valBuf, p2, row, o2, &f.skelBuf, &f.bitsBuf)
											} else {
												n2, ok2 = emitCompiledShape10F64Buf(valBuf, p2, row, o2, &f.skelBuf, &f.bitsBuf)
											}
											if !ok2 {
												d.keyState.next = row
												d.lastRow = row - 1
												return out, row, false, nil
											}
											keyVal++
											if err := fn(keySlice, valSlice[:n2]); err != nil {
												d.keyState.value = keyVal - 1
												d.keyState.next = row + 1
												d.lastRow = row
												return out, row + 1, true, err
											}
											row++

											// Row 3
											lastDigit++
											out[kpLen+7] = lastDigit
											p3 := &f.extCompiled[s3]
											var n3 int
											var ok3 bool
											if p3.fastID == 1 {
												n3, ok3 = emitCompiledShape10F32Buf(valBuf, p3, row, o3, &f.skelBuf, &f.bitsBuf)
											} else {
												n3, ok3 = emitCompiledShape10F64Buf(valBuf, p3, row, o3, &f.skelBuf, &f.bitsBuf)
											}
											if !ok3 {
												d.keyState.next = row
												d.lastRow = row - 1
												return out, row, false, nil
											}
											keyVal++
											if err := fn(keySlice, valSlice[:n3]); err != nil {
												d.keyState.value = keyVal - 1
												d.keyState.next = row + 1
												d.lastRow = row
												return out, row + 1, true, err
											}
											row++
											continue
										}
										nextOrd[s2] = o2
									}
									nextOrd[s1] = o1
								}
								nextOrd[s0] = o0
							}
						}
					}
					shape := int((shapeCodes[row>>2] >> uint((row&3)<<1)) & 3)
					if shape >= shapeCount {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
					ordinal := nextOrd[shape]
					if ordinal >= shapeLim[shape] {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
					nextOrd[shape] = ordinal + 1
					if fastKeyStep1 {
						if row != startRow {
							if lastDigit < '9' {
								lastDigit++
								out[kpLen+7] = lastDigit
							} else {
								writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
								lastDigit = '0'
							}
						}
					} else {
						writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
					}
					var pos int
					var okCmp bool
					if ordinal >= safeOrds[shape] {
						out, pos, okCmp = f.appendExtRow(d, out, keyEnd, shape, row, ordinal, dictOL, frags, dateLimit)
						if okCmp {
							keySlice = out[:keyEnd:keyEnd]
							valSlice = out[keyEnd:]
							hasValBuf = len(out) >= keyEnd+512
						}
					} else {
						plan := &f.extCompiled[shape]
						if hasValBuf {
							valBuf := (*[512]byte)(valSlice)
							var n int
							if plan.fastID == 1 {
								n, okCmp = emitCompiledShape10F32Buf(valBuf, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
							} else {
								n, okCmp = emitCompiledShape10F64Buf(valBuf, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
							}
							pos = keyEnd + n
						} else if plan.fastID == 1 {
							pos, okCmp = emitCompiledShape10F32(out, keyEnd, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
						} else {
							pos, okCmp = emitCompiledShape10F64(out, keyEnd, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
						}
					}
					if !okCmp {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
					keyVal += keyStep
					if err := fn(keySlice, out[keyEnd:pos]); err != nil {
						d.keyState.value = keyVal - keyStep
						d.keyState.next = row + 1
						d.lastRow = row
						return out, row + 1, true, err
					}
					row++
				}
			}
			d.keyState.value = keyVal - keyStep
			d.keyState.next = row
			d.lastRow = row - 1
			return out, row, true, nil
		}
	}

	for row < limit {
		block := row >> 6
		blockEnd := (block + 1) << 6
		if blockEnd > limit {
			blockEnd = limit
		}
		if !singleShape {
			clear(f.shapeSeen[:shapeCount])
			for at := block << 6; at < row; at++ {
				var ps int
				if fastShape2 {
					ps = int((shapeCodes[at>>2] >> uint((at&3)<<1)) & 3)
				} else {
					ps = int(compactReadBits(shapeCodes, at*shapeWidth, shapeWidth) & shapeMask)
				}
				if ps >= shapeCount {
					d.keyState.next = row
					d.lastRow = row - 1
					return out, row, false, nil
				}
				f.shapeSeen[ps]++
			}
			rtOff := block * shapeCount * 2
			for s := range shapeCount {
				rankBase[s] = binary.LittleEndian.Uint16(rankTable[rtOff+s*2:])
			}
		}
		for ; row < blockEnd; row++ {
			var shape, ordinal int
			if singleShape {
				shape, ordinal = 0, row
			} else {
				if fastShape2 {
					shape = int((shapeCodes[row>>2] >> uint((row&3)<<1)) & 3)
				} else {
					shape = int(compactReadBits(shapeCodes, row*shapeWidth, shapeWidth) & shapeMask)
				}
				if shape >= shapeCount {
					d.keyState.next = row
					d.lastRow = row - 1
					return out, row, false, nil
				}
				seen := f.shapeSeen[shape]
				f.shapeSeen[shape] = seen + 1
				ordinal = int(rankBase[shape]) + int(seen)
			}
			if ordinal >= int(d.shapeRows[shape]) {
				d.keyState.next = row
				d.lastRow = row - 1
				return out, row, false, nil
			}

			if keyDigits == 8 {
				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
			} else {
				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
			}

			var pos int
			if shape < 64 && fixedMask&(1<<uint(shape)) != 0 {
				so := int(f.skelOff[shape])
				sl := int(f.skelLen[shape])
				valBuf := out[keyEnd : keyEnd+sl]
				scanCopyFast(valBuf, f.skelBuf[so:so+sl])
				opsBase := shape * scanSkeletonMaxHoles
				fOps := f.fixedOps[opsBase : opsBase+int(f.fixedHoles[shape])]
				for i := range fOps {
					op := &fOps[i]
					switch op.kind {
					case scanHoleDictFrag16, scanHoleDictFrag32, scanHoleDictFrag:
						id := 0
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
							} else {
								rawID, ok := scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
								id = int(rawID)
							}
						}
						if id >= int(op.dCount) {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						ol := dictOL[int(op.dFirst)+id]
						fs, fl := int(ol&0xffff), int(ol>>16)
						scanCopyFast(valBuf[op.off:int(op.off)+fl], frags[fs:fs+fl])
					case scanHoleDate:
						var offset uint64
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
							} else {
								var ok bool
								offset, ok = scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
							}
						}
						day := int32(op.base) + int32(offset)
						if day < 0 || day >= dateLimit {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						writeCompactDate12Fast(valBuf[op.off:], day)
					case scanHoleRankAffine:
						value := op.base + op.step*int64(row)
						if value < 0 || value >= 100_000_000 {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						writeFixedUint8Fast(valBuf[op.off:], uint32(value))
					case scanExtPrefixIntLinear:
						value := op.base + op.step*int64(ordinal)
						if value < 0 || value >= 100_000_000 {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						writeFixedUint8Fast(valBuf[op.off:], uint32(value))
					}
				}
				pos = keyEnd + sl
			} else if shape < scanCompiledMaxShapes && extCompiledMask&(1<<uint(shape)) != 0 {
				plan := &f.extCompiled[shape]
				if ordinal < int(plan.safeOrd) {
					var okCmp bool
					switch plan.fastID {
					case 1:
						pos, okCmp = emitCompiledShape10F32(out, keyEnd, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
					case 2:
						pos, okCmp = emitCompiledShape10F64(out, keyEnd, plan, row, ordinal, &f.skelBuf, &f.bitsBuf)
					default:
						pos, okCmp = f.emitCompiledRowFast(out, keyEnd, plan, row, ordinal, dictOL, frags, skel)
					}
					if !okCmp {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
				} else {
					var okExt bool
					out, pos, okExt = f.appendExtRow(d, out, keyEnd, shape, row, ordinal, dictOL, frags, dateLimit)
					if !okExt {
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
				}
			} else if shape < 64 && extMask&(1<<uint(shape)) != 0 {
				var okExt bool
				out, pos, okExt = f.appendExtRow(d, out, keyEnd, shape, row, ordinal, dictOL, frags, dateLimit)
				if !okExt {
					d.keyState.next = row
					d.lastRow = row - 1
					return out, row, false, nil
				}
			} else {
				meta := &d.shapes[shape]
				holes := int(meta.holes)
				ops := d.holeOps[meta.first : int(meta.first)+holes]
				static := meta.static
				pos = keyEnd
				for i := range ops {
					op := &ops[i]
					switch op.kind {
					case scanHoleDictFrag16:
						id := 0
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
							} else {
								rawID, ok := scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
								id = int(rawID)
							}
						}
						if id >= int(op.dCount) {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						ol := dictOL[int(op.dFirst)+id]
						fs, fl := int(ol&0xffff), int(ol>>16)
						if fs+16 <= fragsLen {
							*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
							pos += fl
						} else {
							pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
						}
					case scanHoleDictFrag32:
						id := 0
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
							} else {
								rawID, ok := scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
								id = int(rawID)
							}
						}
						if id >= int(op.dCount) {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						ol := dictOL[int(op.dFirst)+id]
						fs, fl := int(ol&0xffff), int(ol>>16)
						if fs+32 <= fragsLen {
							*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
							pos += fl
						} else {
							pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
						}
					case scanHoleDictFrag:
						id := 0
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
							} else {
								rawID, ok := scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
								id = int(rawID)
							}
						}
						if id >= int(op.dCount) {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						ol := dictOL[int(op.dFirst)+id]
						fs, fl := int(ol&0xffff), int(ol>>16)
						if fl > 32 && fl <= 128 {
							pos += scanBlitLarge(out[pos:], frags[fs:fs+fl])
						} else {
							pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
						}
					case scanHoleRankAffine:
						value := op.base + op.step*int64(row)
						if value < 0 {
							d.keyState.next = row
							d.lastRow = row - 1
							return out, row, false, nil
						}
						if len(op.data) != 0 {
							pos += scanCopyFast(out[pos:], op.data)
						}
						pos += scanCopyFast(out[pos:], op.prefix)
						digits := pos
						if op.pad != 0 && op.width == 8 && value < 100_000_000 {
							writeFixedUint8Fast(out[pos:], uint32(value))
							pos += 8
						} else if value < 1_000_000 {
							pos += writeCanonicalUint6Fast(out[pos:], uint64(value))
						} else {
							pos = len(strconv.AppendUint(out[:pos], uint64(value), 10))
						}
						if op.pad != 0 && op.width != 8 {
							width := int(op.width)
							n := pos - digits
							if n > width {
								d.keyState.next = row
								d.lastRow = row - 1
								return out, row, false, nil
							}
							if n < width {
								gap := width - n
								copy(out[digits+gap:pos+gap], out[digits:pos])
								for at := digits; at < digits+gap; at++ {
									out[at] = '0'
								}
								pos += gap
							}
						}
						if len(op.suffix) == 1 {
							out[pos] = op.suffix[0]
							pos++
						} else if len(op.suffix) != 0 {
							pos += scanCopyFast(out[pos:], op.suffix)
						}
					case scanHoleFOR:
						var offset uint64
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
							} else {
								var ok bool
								offset, ok = scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
							}
						}
						pos += scanCopyFast(out[pos:], op.prefix)
						pos += writeCanonicalIntFast(out[pos:], op.base+int64(offset))
					case scanHoleDate:
						var offset uint64
						if width := int(op.width); width != 0 {
							bitPos := ordinal * width
							byteAt := bitPos >> 3
							if byteAt+8 <= len(op.data) {
								offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
							} else {
								var ok bool
								offset, ok = scanReadBitsAt(op.data, bitPos, width)
								if !ok {
									d.keyState.next = row
									d.lastRow = row - 1
									return out, row, false, nil
								}
							}
						}
						pos += scanCopyFast(out[pos:], op.prefix)
						day := int32(op.base) + int32(offset)
						if day >= 0 && day < dateLimit {
							writeCompactDate12Fast(out[pos:], day)
							pos += 12
						} else {
							tmp := appendCompactDateArithmetic(out[:pos], day)
							if len(tmp) > len(out) {
								out = tmp
							}
							pos = len(tmp)
						}
					default:
						d.keyState.next = row
						d.lastRow = row - 1
						return out, row, false, nil
					}
				}
				tailStart := uint32(0)
				if holes != 0 {
					tailStart = meta.ends[holes-1]
				}
				pos += scanCopyFast(out[pos:], static[tailStart:meta.ends[holes]])
			}

			keyVal += keyStep
			if err := fn(out[:keyEnd:keyEnd], out[keyEnd:pos]); err != nil {
				d.keyState.value = keyVal - keyStep
				d.keyState.next = row + 1
				d.lastRow = row
				return out, row + 1, true, err
			}
		}
	}
	d.keyState.value = keyVal - keyStep
	d.keyState.next = row
	d.lastRow = row - 1
	return out, row, true, nil
}

func growScanFastOut(out []byte, need int) []byte {
	if need <= len(out) {
		return out
	}
	if need <= cap(out) {
		return out[:need]
	}
	grown := make([]byte, need, max(cap(out)*2, need))
	copy(grown, out)
	return grown
}

func (f *CompactPrimaryScanFast) appendExtRow(
	d *CompactPrimaryScanDecoder,
	out []byte,
	pos, shape, row, ordinal int,
	dictOL []uint32,
	frags []byte,
	dateLimit int32,
) ([]byte, int, bool) {
	meta := &d.shapes[shape]
	holes := int(f.extHoles[shape])
	opsBase := shape * scanSkeletonMaxHoles
	eOps := f.extOps[opsBase : opsBase+holes]
	firstStream := int(meta.first)
	refNeed := f.extRefNeed[shape]
	hasDyn := shape < 64 && f.extDynMask&(1<<uint(shape)) != 0
	for i := range eOps {
		op := &eOps[i]
		switch op.kind {
		case scanExtDictFrag:
			id := 0
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					id = int((binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask)
				} else {
					rawID, ok := scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out, pos, false
					}
					id = int(rawID)
				}
			}
			if op.pad&4 == 0 && id >= int(op.dCount) {
				return out, pos, false
			}
			if refNeed&(1<<uint(i)) != 0 {
				f.refDict[i] = uint32(id)
			}
			ol := dictOL[int(op.dFirst)+id]
			fs, fl := int(ol&0xffff), int(ol>>16)
			if hasDyn && pos+fl+32 > len(out) {
				out = growScanFastOut(out, pos+fl+32)
			}
			switch op.pad & 3 {
			case 1:
				if fs+16 <= len(frags) {
					*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
					pos += fl
					continue
				}
			case 2:
				if fs+32 <= len(frags) {
					*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
					pos += fl
					continue
				}
			}
			if fl <= 16 && fs+16 <= len(frags) {
				*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
				pos += fl
			} else if fl <= 32 && fs+32 <= len(frags) {
				*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
				pos += fl
			} else {
				pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
			}
		case scanExtRankAffine, scanExtPrefixIntLinear:
			idx := int64(ordinal)
			if op.kind == scanExtRankAffine {
				idx = int64(row)
			}
			value := op.base + op.step*idx
			if value < 0 {
				return out, pos, false
			}
			if hasDyn {
				padMax := 20
				if op.pad != 0 && int(op.width) > padMax {
					padMax = int(op.width)
				}
				if need := pos + len(op.static) + len(op.prefix) + padMax + len(op.suffix) + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			if len(op.prefix) != 0 {
				pos += scanCopyTiny(out[pos:], op.prefix)
			}
			digits := pos
			if op.pad != 0 && op.width == 8 && value < 100_000_000 {
				writeFixedUint8Fast(out[pos:], uint32(value))
				pos += 8
			} else if value < 1_000_000 {
				pos += writeCanonicalUint6Fast(out[pos:], uint64(value))
			} else {
				pos = len(strconv.AppendUint(out[:pos], uint64(value), 10))
			}
			if op.pad != 0 && op.width != 8 {
				width := int(op.width)
				n := pos - digits
				if n > width {
					return out, pos, false
				}
				if n < width {
					gap := width - n
					copy(out[digits+gap:pos+gap], out[digits:pos])
					for at := digits; at < digits+gap; at++ {
						out[at] = '0'
					}
					pos += gap
				}
			}
			if len(op.suffix) == 1 {
				out[pos] = op.suffix[0]
				pos++
			} else if len(op.suffix) != 0 {
				pos += scanCopyFast(out[pos:], op.suffix)
			}
		case scanExtPrefixIntPacked, scanExtPrefixIntRestart:
			st := &f.extState[firstStream+i]
			if ordinal != st.next {
				return out, pos, false
			}
			if op.kind == scanExtPrefixIntPacked {
				if ordinal%compactStreamRestart == 0 {
					block := ordinal / compactStreamRestart
					at := 2 + block*4
					if len(op.data)-at < 4 {
						return out, pos, false
					}
					st.cursor = int(binary.LittleEndian.Uint32(op.data[at:]))
					if len(op.data)-st.cursor < 9 {
						return out, pos, false
					}
					st.value = int64(binary.LittleEndian.Uint64(op.data[st.cursor:]))
					st.width = int(op.data[st.cursor+8])
					if st.width > 64 {
						return out, pos, false
					}
					if st.width == 64 {
						st.mask = ^uint64(0)
					} else {
						st.mask = uint64(1)<<uint(st.width) - 1
					}
					st.cursor += 9
				} else {
					var u uint64
					if w := st.width; w != 0 {
						bitPos := (ordinal%compactStreamRestart - 1) * w
						byteAt := st.cursor + bitPos>>3
						if byteAt+8 <= len(op.data) {
							u = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & st.mask
						} else {
							var ok bool
							u, ok = scanReadBitsAt(op.data[st.cursor:], bitPos, w)
							if !ok {
								return out, pos, false
							}
						}
					}
					st.value += int64(u>>1) ^ -int64(u&1)
				}
			} else {
				if ordinal%compactStreamRestart == 0 {
					block := ordinal / compactStreamRestart
					at := 2 + block*4
					if len(op.data)-at < 4 {
						return out, pos, false
					}
					st.cursor = int(binary.LittleEndian.Uint32(op.data[at:]))
					if len(op.data)-st.cursor < 8 {
						return out, pos, false
					}
					st.value = int64(binary.LittleEndian.Uint64(op.data[st.cursor:]))
					st.cursor += 8
				} else {
					u, n, ok := readCompactUvarint(op.data[st.cursor:])
					if !ok {
						return out, pos, false
					}
					st.cursor += n
					st.value += int64(u>>1) ^ -int64(u&1)
				}
			}
			if st.value < 0 {
				return out, pos, false
			}
			st.next = ordinal + 1
			if hasDyn {
				padMax := 20
				if op.pad != 0 && int(op.width) > padMax {
					padMax = int(op.width)
				}
				if need := pos + len(op.static) + len(op.prefix) + padMax + len(op.suffix) + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			if len(op.prefix) != 0 {
				pos += scanCopyTiny(out[pos:], op.prefix)
			}
			digits := pos
			if op.pad != 0 && op.width == 8 && st.value < 100_000_000 {
				writeFixedUint8Fast(out[pos:], uint32(st.value))
				pos += 8
			} else if st.value < 1_000_000 {
				pos += writeCanonicalUint6Fast(out[pos:], uint64(st.value))
			} else {
				pos += writeCanonicalIntSlow(out[pos:], st.value)
			}
			if op.pad != 0 && op.width != 8 {
				width := int(op.width)
				n := pos - digits
				if n > width {
					return out, pos, false
				}
				if n < width {
					gap := width - n
					copy(out[digits+gap:pos+gap], out[digits:pos])
					for at := digits; at < digits+gap; at++ {
						out[at] = '0'
					}
					pos += gap
				}
			}
			if len(op.suffix) == 1 {
				out[pos] = op.suffix[0]
				pos++
			} else if len(op.suffix) != 0 {
				pos += scanCopyFast(out[pos:], op.suffix)
			}
		case scanExtDelta, scanExtDeltaPack:
			st := &f.extState[firstStream+i]
			if ordinal != st.next {
				return out, pos, false
			}
			if op.kind == scanExtDeltaPack {
				if ordinal%compactStreamRestart == 0 {
					block := ordinal / compactStreamRestart
					at := block * 4
					if len(op.data)-at < 4 {
						return out, pos, false
					}
					st.cursor = int(binary.LittleEndian.Uint32(op.data[at:]))
					if len(op.data)-st.cursor < 9 {
						return out, pos, false
					}
					st.value = int64(binary.LittleEndian.Uint64(op.data[st.cursor:]))
					st.width = int(op.data[st.cursor+8])
					if st.width > 64 {
						return out, pos, false
					}
					if st.width == 64 {
						st.mask = ^uint64(0)
					} else {
						st.mask = uint64(1)<<uint(st.width) - 1
					}
					st.cursor += 9
				} else {
					var u uint64
					if w := st.width; w != 0 {
						bitPos := (ordinal%compactStreamRestart - 1) * w
						byteAt := st.cursor + bitPos>>3
						if byteAt+8 <= len(op.data) {
							u = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & st.mask
						} else {
							var ok bool
							u, ok = scanReadBitsAt(op.data[st.cursor:], bitPos, w)
							if !ok {
								return out, pos, false
							}
						}
					}
					st.value += int64(u>>1) ^ -int64(u&1)
				}
			} else {
				if ordinal%compactStreamRestart == 0 {
					block := ordinal / compactStreamRestart
					at := block * 4
					if len(op.data)-at < 4 {
						return out, pos, false
					}
					st.cursor = int(binary.LittleEndian.Uint32(op.data[at:]))
					if len(op.data)-st.cursor < 8 {
						return out, pos, false
					}
					st.value = int64(binary.LittleEndian.Uint64(op.data[st.cursor:]))
					st.cursor += 8
				} else {
					u, n, ok := readCompactUvarint(op.data[st.cursor:])
					if !ok {
						return out, pos, false
					}
					st.cursor += n
					st.value += int64(u>>1) ^ -int64(u&1)
				}
			}
			st.next = ordinal + 1
			if refNeed&(1<<uint(i)) != 0 {
				f.refInt[i] = st.value
			}
			if hasDyn {
				if need := pos + len(op.static) + 21 + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			pos += writeCanonicalIntFast(out[pos:], st.value)
		case scanExtFOR:
			var offset uint64
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
				} else {
					var ok bool
					offset, ok = scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out, pos, false
					}
				}
			}
			val := op.base + int64(offset)
			if refNeed&(1<<uint(i)) != 0 {
				f.refInt[i] = val
			}
			if hasDyn {
				if need := pos + len(op.static) + 21 + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			pos += writeCanonicalIntFast(out[pos:], val)
		case scanExtDate:
			var offset uint64
			if width := int(op.width); width != 0 {
				bitPos := ordinal * width
				byteAt := bitPos >> 3
				if byteAt+8 <= len(op.data) {
					offset = (binary.LittleEndian.Uint64(op.data[byteAt:]) >> uint(bitPos&7)) & op.mask
				} else {
					var ok bool
					offset, ok = scanReadBitsAt(op.data, bitPos, width)
					if !ok {
						return out, pos, false
					}
				}
			}
			if hasDyn {
				if need := pos + len(op.static) + 12 + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			day := int32(op.base) + int32(offset)
			if refNeed&(1<<uint(i)) != 0 {
				f.refInt[i] = int64(day)
			}
			if day >= 0 && day < dateLimit {
				writeCompactDate12Fast(out[pos:], day)
				pos += 12
			} else {
				tmp := appendCompactDateArithmetic(out[:pos], day)
				if len(tmp) > len(out) {
					out = tmp
				}
				pos = len(tmp)
			}
		case scanExtAlphabet:
			st := &f.extState[firstStream+i]
			if ordinal != st.next {
				return out, pos, false
			}
			if ordinal%compactStreamRestart == 0 {
				block := ordinal / compactStreamRestart
				st.cursor = int(binary.LittleEndian.Uint32(op.data[block*4:]))
				base, n, ok := readCompactUvarint(op.data[st.cursor:])
				if !ok {
					return out, pos, false
				}
				st.value = int64(base)
				st.cursor += n
				if st.cursor >= len(op.data) {
					return out, pos, false
				}
				st.width = int(op.data[st.cursor])
				st.cursor++
				rows := min(compactStreamRestart, int(d.shapeRows[shape])-block*compactStreamRestart)
				lengthBytes := (rows*st.width + 7) / 8
				if lengthBytes > len(op.data)-st.cursor {
					return out, pos, false
				}
				st.lengthBit = st.cursor * 8
				st.bit = (st.cursor + lengthBytes) * 8
			}
			length := int(uint64(st.value) + compactReadBits(op.data, st.lengthBit, st.width))
			st.lengthBit += st.width
			if length < 0 || length > CommonPrimaryLeafMaxExtentBytes {
				return out, pos, false
			}
			endBit := st.bit + length*int(op.width)
			if endBit > len(op.data)*8 {
				return out, pos, false
			}
			if need := pos + len(op.static) + len(op.prefix) + length + len(op.suffix) + 32; need > len(out) {
				out = growScanFastOut(out, need)
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			if len(op.prefix) != 0 {
				pos += scanCopyTiny(out[pos:], op.prefix)
			}
			if op.width == 0 {
				ch := op.alpha[0]
				for c := range length {
					out[pos+c] = ch
				}
				pos += length
			} else {
				width := int(op.width)
				mask := op.mask
				bit := st.bit
				alpha := op.alpha
				alphaLen := len(alpha)
				data := op.data
				dataLen := len(data)
				char := 0
				if length >= 32 && op.alphaBase != 0 {
					var ok bool
					char, ok = compactScanAlphabetSIMD(out[pos:pos+length], data, bit, width, alphaLen, byte(op.alphaBase-1))
					if !ok {
						return out, pos, false
					}
					bit += char * width
				}
				if op.alphaBase != 0 {
					base := byte(op.alphaBase - 1)
					for char+8 <= length && bit>>3+8 <= dataLen {
						packed := binary.LittleEndian.Uint64(data[bit>>3:]) >> uint(bit&7)
						if width == 5 {
							codes := compactSpreadAlphabet5(packed)
							if (codes+uint64(128-alphaLen)*0x0101010101010101)&0x8080808080808080 != 0 {
								return out, pos, false
							}
							binary.LittleEndian.PutUint64(out[pos+char:], codes+uint64(base)*0x0101010101010101)
							char += 8
							bit += 40
							continue
						}
						a := int(packed & mask)
						b := int(packed >> uint(width) & mask)
						c := int(packed >> uint(2*width) & mask)
						d := int(packed >> uint(3*width) & mask)
						e := int(packed >> uint(4*width) & mask)
						g := int(packed >> uint(5*width) & mask)
						h := int(packed >> uint(6*width) & mask)
						j := int(packed >> uint(7*width) & mask)
						if max(a, b, c, d, e, g, h, j) >= alphaLen {
							return out, pos, false
						}
						dst8 := out[pos+char : pos+char+8]
						dst8[0], dst8[1], dst8[2], dst8[3] = base+byte(a), base+byte(b), base+byte(c), base+byte(d)
						dst8[4], dst8[5], dst8[6], dst8[7] = base+byte(e), base+byte(g), base+byte(h), base+byte(j)
						char += 8
						bit += 8 * width
					}
					for ; char < length; char++ {
						byteAt := bit >> 3
						var code uint64
						if byteAt+8 <= dataLen {
							code = (binary.LittleEndian.Uint64(data[byteAt:]) >> uint(bit&7)) & mask
						} else {
							code = compactReadBits(data, bit, width)
						}
						if int(code) >= alphaLen {
							return out, pos, false
						}
						out[pos+char] = base + byte(code)
						bit += width
					}
				} else {
					for char+8 <= length && bit>>3+8 <= dataLen {
						packed := binary.LittleEndian.Uint64(data[bit>>3:]) >> uint(bit&7)
						a := int(packed & mask)
						b := int(packed >> uint(width) & mask)
						c := int(packed >> uint(2*width) & mask)
						d := int(packed >> uint(3*width) & mask)
						e := int(packed >> uint(4*width) & mask)
						g := int(packed >> uint(5*width) & mask)
						h := int(packed >> uint(6*width) & mask)
						j := int(packed >> uint(7*width) & mask)
						if max(a, b, c, d, e, g, h, j) >= alphaLen {
							return out, pos, false
						}
						dst8 := out[pos+char : pos+char+8]
						dst8[0], dst8[1], dst8[2], dst8[3] = alpha[a], alpha[b], alpha[c], alpha[d]
						dst8[4], dst8[5], dst8[6], dst8[7] = alpha[e], alpha[g], alpha[h], alpha[j]
						char += 8
						bit += 8 * width
					}
					for ; char < length; char++ {
						byteAt := bit >> 3
						var code uint64
						if byteAt+8 <= dataLen {
							code = (binary.LittleEndian.Uint64(data[byteAt:]) >> uint(bit&7)) & mask
						} else {
							code = compactReadBits(data, bit, width)
						}
						if int(code) >= alphaLen {
							return out, pos, false
						}
						out[pos+char] = alpha[code]
						bit += width
					}
				}
				pos += length
			}
			st.bit = endBit
			st.next = ordinal + 1
			if len(op.suffix) == 1 {
				out[pos] = op.suffix[0]
				pos++
			} else if len(op.suffix) != 0 {
				pos += scanCopyFast(out[pos:], op.suffix)
			}
		case scanExtCrossDelta:
			refHole := int(op.dFirst)
			isDate := op.pad&vccStreamFlagDate != 0
			excCount := int(op.dCount)
			bw := int(op.width)
			var val int64
			foundExc := false
			if excCount != 0 {
				exc := op.suffix
				lo, hi := 0, excCount
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					r := int(binary.LittleEndian.Uint16(exc[mid*vccCrossDeltaExcBytes:]))
					if r < ordinal {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				if lo < excCount && int(binary.LittleEndian.Uint16(exc[lo*vccCrossDeltaExcBytes:])) == ordinal {
					val = int64(binary.LittleEndian.Uint64(exc[lo*vccCrossDeltaExcBytes+2:]))
					foundExc = true
				}
			}
			if !foundExc {
				var u uint64
				if bw != 0 {
					packed := op.prefix
					bitPos := ordinal * bw
					byteAt := bitPos >> 3
					if byteAt+8 <= len(packed) {
						u = (binary.LittleEndian.Uint64(packed[byteAt:]) >> uint(bitPos&7)) & op.mask
					} else {
						var ok bool
						u, ok = scanReadBitsAt(packed, bitPos, bw)
						if !ok {
							return out, pos, false
						}
					}
				}
				val = f.refInt[refHole] + op.base + int64(u)
			}
			if isDate {
				if val < 0 || val >= int64(dateLimit) {
					return out, pos, false
				}
				if hasDyn {
					if need := pos + len(op.static) + 12 + 32; need > len(out) {
						out = growScanFastOut(out, need)
					}
				}
				if len(op.static) != 0 {
					pos += scanCopyTiny(out[pos:], op.static)
				}
				writeCompactDate12Fast(out[pos:], int32(val))
				pos += 12
			} else {
				if hasDyn {
					if need := pos + len(op.static) + 21 + 32; need > len(out) {
						out = growScanFastOut(out, need)
					}
				}
				if len(op.static) != 0 {
					pos += scanCopyTiny(out[pos:], op.static)
				}
				pos += writeCanonicalIntFast(out[pos:], val)
			}
		case scanExtCrossFD:
			refHole := int(op.dFirst)
			refDictCount := int(op.mask)
			excCount := int(op.step)
			mapWidth := int(op.width)
			var bID int
			foundExc := false
			if excCount != 0 {
				stride := 2 + mapWidth
				excData := op.data
				lo, hi := 0, excCount
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					r := int(binary.LittleEndian.Uint16(excData[mid*stride:]))
					if r < ordinal {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				if lo < excCount && int(binary.LittleEndian.Uint16(excData[lo*stride:])) == ordinal {
					if mapWidth == 1 {
						bID = int(excData[lo*stride+2])
					} else {
						bID = int(binary.LittleEndian.Uint16(excData[lo*stride+2:]))
					}
					foundExc = true
				}
			}
			if !foundExc {
				refID := int(f.refDict[refHole])
				if refID >= refDictCount {
					return out, pos, false
				}
				if mapWidth == 1 {
					bID = int(op.suffix[refID])
				} else {
					bID = int(binary.LittleEndian.Uint16(op.suffix[refID*2:]))
				}
			}
			if bID >= int(op.dCount) {
				return out, pos, false
			}
			if op.pad != 0 && !hasDyn {
				if op.pad == 1 {
					p := int(op.alphaBase) + bID*16
					el := int(f.skelBuf[p])
					*(*[16]byte)(out[pos:]) = *(*[16]byte)(f.skelBuf[p+1:])
					pos += el
					continue
				}
				if op.pad == 2 {
					p := int(op.alphaBase) + bID*32
					el := int(f.skelBuf[p])
					*(*[32]byte)(out[pos:]) = *(*[32]byte)(f.skelBuf[p+1:])
					pos += el
					continue
				}
				if op.pad == 3 {
					p := int(op.alphaBase) + bID*64
					el := int(f.skelBuf[p])
					*(*[64]byte)(out[pos:]) = *(*[64]byte)(f.skelBuf[p+1:])
					pos += el
					continue
				}
			}
			dStart := 0
			if bID != 0 {
				dStart = int(binary.LittleEndian.Uint16(op.alpha[(bID-1)*2:]))
			}
			dEnd := int(binary.LittleEndian.Uint16(op.alpha[bID*2:]))
			if dEnd < dStart || dEnd > len(op.prefix) {
				return out, pos, false
			}
			entryLen := dEnd - dStart
			if hasDyn {
				if need := pos + len(op.static) + entryLen + 32; need > len(out) {
					out = growScanFastOut(out, need)
				}
			}
			if len(op.static) != 0 {
				pos += scanCopyTiny(out[pos:], op.static)
			}
			if entryLen != 0 {
				pos += scanCopyTiny(out[pos:], op.prefix[dStart:dEnd])
			}
		default:
			return out, pos, false
		}
	}
	tailStart := uint32(0)
	if holes != 0 {
		tailStart = meta.ends[holes-1]
	}
	tail := meta.static[tailStart:meta.ends[holes]]
	if hasDyn && pos+len(tail)+32 > len(out) {
		out = growScanFastOut(out, pos+len(tail)+32)
	}
	if len(tail) == 1 {
		out[pos] = tail[0]
		pos++
	} else if len(tail) != 0 {
		pos += scanCopyTiny(out[pos:], tail)
	}
	return out, pos, true
}

var scanPow10 = [7]int64{1, 10, 100, 1_000, 10_000, 100_000, 1_000_000}

// affineNoPad returns true when a padded affine hole never needs leading zeros
// across [startVal, endVal], allowing the unpadded canonical uint6 emitter.
func affineNoPad(pad, width uint8, startVal, endVal int64) bool {
	if pad == 0 {
		return startVal >= 0 && startVal < 1_000_000 && endVal >= 0 && endVal < 1_000_000
	}
	if width == 0 || width > 6 {
		return false
	}
	lo := scanPow10[width-1]
	hi := scanPow10[width]
	return startVal >= lo && startVal < hi && endVal >= lo && endVal < hi
}

func safeBitOrdinalLimit(dataLen, width int) int32 {
	if width == 0 {
		return 1<<31 - 1
	}
	if dataLen < 8 {
		return 0
	}
	return int32(((dataLen-8)*8)/width + 1)
}

// packCompiledDictAligned copies a dictionary op's fragments into aligned
// fixed-stride slots inside f.skelBuf (payload at +0, length at +stride-1).
// Returns the slice covering [0, cnt*stride) and the updated skelUsed offset.
func (f *CompactPrimaryScanFast) packCompiledDictAligned(
	d *CompactPrimaryScanDecoder,
	op *scanCompiledOp,
	stride, skelUsed int,
) ([]byte, int, bool) {
	// Align base to 16 bytes for clean SIMD/pair loads.
	base := (skelUsed + 15) &^ 15
	cnt := int(op.dCount)
	total := cnt * stride
	if cnt == 0 || base+total > len(f.skelBuf) {
		return nil, skelUsed, false
	}
	first := int(op.dFirst)
	frags := d.fragments[:]
	maxLen := stride - 1
	for id := range cnt {
		ol := f.dictOL[first+id]
		fs, fl := int(ol&0xffff), int(ol>>16)
		if fl > maxLen || fs+fl > len(frags) {
			return nil, skelUsed, false
		}
		p := base + id*stride
		clear(f.skelBuf[p : p+stride])
		copy(f.skelBuf[p:p+fl], frags[fs:fs+fl])
		f.skelBuf[p+maxLen] = byte(fl)
	}
	return f.skelBuf[base : base+total : base+total], base + total, true
}

func (f *CompactPrimaryScanFast) packCompiledDictAlignedOff(
	d *CompactPrimaryScanDecoder,
	op *scanCompiledOp,
	stride, skelUsed int,
) (uint16, int, bool) {
	base := (skelUsed + 15) &^ 15
	cnt := int(op.dCount)
	total := cnt * stride
	if cnt == 0 || base+total > scanSkeletonBytes {
		return 0, skelUsed, false
	}
	first := int(op.dFirst)
	frags := d.fragments[:]
	maxLen := stride - 1
	for id := range cnt {
		ol := f.dictOL[first+id]
		fs, fl := int(ol&0xffff), int(ol>>16)
		if fl > maxLen || fs+stride > len(frags) {
			return 0, skelUsed, false
		}
		p := base + id*stride
		copy(f.skelBuf[p:p+stride], frags[fs:fs+stride])
		f.skelBuf[p+maxLen] = byte(fl)
	}
	return uint16(base), base + total, true
}

func (f *CompactPrimaryScanFast) compileExtShape(
	d *CompactPrimaryScanDecoder,
	shape int,
	eOps []scanExtHole,
	tail []byte,
	refNeed uint16,
	skelUsed int,
) int {
	holes := len(eOps)
	if holes > scanSkeletonMaxHoles {
		return skelUsed
	}
	// Pre-validate holes and track the last hole index referencing each hole.
	var lastRef [scanSkeletonMaxHoles]int8
	for i := range holes {
		lastRef[i] = -1
	}
	shapeRows := int(d.shapeRows[shape])
	leafRows := int(d.leafRows)
	dateLimit := int64(compactDaysBeforeYear(10_000))
	for h := range holes {
		e := &eOps[h]
		switch e.kind {
		case scanExtDictFrag:
		case scanExtFOR:
			if len(e.static) > 32 {
				return skelUsed
			}
		case scanExtDate:
			if len(e.static) > 32 || e.base < 0 || e.base+int64(e.mask) >= dateLimit || e.base < -1<<30 {
				return skelUsed
			}
		case scanExtRankAffine:
			if len(e.static)+len(e.prefix) > 32 || len(e.suffix) > 1 {
				return skelUsed
			}
			maxIdx := int64(max(leafRows-1, 0))
			endVal := e.base + e.step*maxIdx
			if e.pad != 0 && e.width == 8 {
				if e.base < 0 || e.base >= 100_000_000 || endVal < 0 || endVal >= 100_000_000 {
					return skelUsed
				}
			} else if !affineNoPad(e.pad, e.width, e.base, endVal) {
				return skelUsed
			}
		case scanExtPrefixIntLinear:
			if len(e.static)+len(e.prefix) > 32 || len(e.suffix) > 1 {
				return skelUsed
			}
			maxIdx := int64(max(shapeRows-1, 0))
			endVal := e.base + e.step*maxIdx
			if e.pad != 0 && e.width == 8 {
				if e.base < 0 || e.base >= 100_000_000 || endVal < 0 || endVal >= 100_000_000 {
					return skelUsed
				}
			} else if !affineNoPad(e.pad, e.width, e.base, endVal) {
				return skelUsed
			}
		case scanExtCrossFD:
			if e.pad == 0 || (e.width != 1 && e.width != 2) {
				return skelUsed
			}
			refHole := int(e.dFirst)
			if refHole >= h || refHole >= holes {
				return skelUsed
			}
			if int8(h) > lastRef[refHole] {
				lastRef[refHole] = int8(h)
			}
			refDictCount := int(e.mask)
			excCount := int(e.step)
			mapWidth := int(e.width)
			mapData := e.suffix
			dCount := int(e.dCount)
			for rID := range refDictCount {
				var bID int
				if mapWidth == 1 {
					bID = int(mapData[rID])
				} else {
					bID = int(binary.LittleEndian.Uint16(mapData[rID*2:]))
				}
				if bID >= dCount {
					return skelUsed
				}
			}
			if excCount != 0 {
				stride := 2 + mapWidth
				if excCount*stride > len(e.data) {
					return skelUsed
				}
				for ex := range excCount {
					var bID int
					if mapWidth == 1 {
						bID = int(e.data[ex*stride+2])
					} else {
						bID = int(binary.LittleEndian.Uint16(e.data[ex*stride+2:]))
					}
					if bID >= dCount {
						return skelUsed
					}
				}
			}
		default:
			return skelUsed
		}
	}
	if len(tail) > 32 {
		return skelUsed
	}

	var plan scanCompiledPlan
	plan.shapeRows = int32(shapeRows)
	plan.safeOrd = int32(shapeRows)
	if len(tail) == 1 {
		plan.tailLen = 1
		plan.tailByte = tail[0]
	} else if len(tail) > 1 {
		if skelUsed+32 > len(f.skelBuf) {
			return skelUsed
		}
		copy(f.skelBuf[skelUsed:skelUsed+32], tail)
		plan.tailOff = uint16(skelUsed)
		plan.tailLen = uint16(len(tail))
		skelUsed += 32
	}

	localSkel := skelUsed
	fragsLen := len(d.fragments)
	outOps := 0
	for h := 0; h < holes; {
		e := &eOps[h]
		switch e.kind {
		case scanExtDictFrag:
			if lim := safeBitOrdinalLimit(len(e.data), int(e.width)); lim < plan.safeOrd {
				plan.safeOrd = lim
			}
			// Try to fuse consecutive zero-exception CrossFD holes referencing
			// this dict chain into a single fixed-stride entry table in skelBuf.
			endH := h
			for next := h + 1; next < holes; next++ {
				ce := &eOps[next]
				if ce.kind != scanExtCrossFD || ce.step != 0 || int(ce.dFirst) < h || int(ce.dFirst) >= next {
					break
				}
				endH = next
			}
			if endH > h && int(e.dCount) <= 64 {
				// Confirm no hole strictly after endH references anything in [h..endH].
				canFuse := true
				for r := h; r <= endH; r++ {
					if int(lastRef[r]) > endH {
						canFuse = false
						break
					}
				}
				cnt := int(e.dCount)
				first := int(e.dFirst)
				maxComb := 0
				if canFuse {
					var chainID [scanSkeletonMaxHoles]int
					for id := range cnt {
						chainID[0] = id
						ol := f.dictOL[first+id]
						total := int(ol >> 16)
						for sub := h + 1; sub <= endH; sub++ {
							ce := &eOps[sub]
							rID := chainID[int(ce.dFirst)-h]
							if rID >= int(ce.mask) {
								canFuse = false
								break
							}
							var bID int
							if ce.width == 1 {
								bID = int(ce.suffix[rID])
							} else {
								bID = int(binary.LittleEndian.Uint16(ce.suffix[rID*2:]))
							}
							chainID[sub-h] = bID
							dStart := 0
							if bID != 0 {
								dStart = int(binary.LittleEndian.Uint16(ce.alpha[(bID-1)*2:]))
							}
							dEnd := int(binary.LittleEndian.Uint16(ce.alpha[bID*2:]))
							if dEnd < dStart || dEnd > len(ce.prefix) {
								canFuse = false
								break
							}
							total += len(ce.static) + (dEnd - dStart)
						}
						if !canFuse {
							break
						}
						if total > maxComb {
							maxComb = total
						}
					}
				}
				if canFuse {
					var stride int
					var opKind uint8
					exact := e.pad&4 != 0 && e.width != 0
					switch {
					case maxComb <= 15:
						stride = 16
						if exact {
							opKind = cmpOpFusedDict16Exact
						} else {
							opKind = cmpOpFusedDict16
						}
					case maxComb <= 31:
						stride = 32
						if exact {
							opKind = cmpOpFusedDict32Exact
						} else {
							opKind = cmpOpFusedDict32
						}
					case maxComb <= 63:
						stride = 64
						if exact {
							opKind = cmpOpFusedDict64Exact
						} else {
							opKind = cmpOpFusedDict64
						}
					case maxComb <= 127:
						stride = 128
						if exact {
							opKind = cmpOpFusedDict128Exact
						} else {
							opKind = cmpOpFusedDict128
						}
					}
					if stride != 0 && localSkel+cnt*stride+1 <= len(f.skelBuf) {
						base := localSkel
						var chainID [scanSkeletonMaxHoles]int
						for id := range cnt {
							chainID[0] = id
							p := base + id*stride
							ol := f.dictOL[first+id]
							fs, fl := int(ol&0xffff), int(ol>>16)
							el := copy(f.skelBuf[p+1:p+stride], d.fragments[fs:fs+fl])
							for sub := h + 1; sub <= endH; sub++ {
								ce := &eOps[sub]
								rID := chainID[int(ce.dFirst)-h]
								var bID int
								if ce.width == 1 {
									bID = int(ce.suffix[rID])
								} else {
									bID = int(binary.LittleEndian.Uint16(ce.suffix[rID*2:]))
								}
								chainID[sub-h] = bID
								dStart := 0
								if bID != 0 {
									dStart = int(binary.LittleEndian.Uint16(ce.alpha[(bID-1)*2:]))
								}
								dEnd := int(binary.LittleEndian.Uint16(ce.alpha[bID*2:]))
								el += copy(f.skelBuf[p+1+el:p+stride], ce.static)
								el += copy(f.skelBuf[p+1+el:p+stride], ce.prefix[dStart:dEnd])
							}
							f.skelBuf[p] = byte(el)
						}
						localSkel = base + cnt*stride
						plan.ops[outOps] = scanCompiledOp{
							kind:      opKind,
							width:     e.width,
							staticOff: uint16(base),
							dCount:    e.dCount,
							mask:      e.mask,
							data:      e.data,
						}
						outOps++
						h = endH + 1
						continue
					}
				}
			}

			if refNeed&(1<<uint(h)) != 0 {
				plan.ops[outOps] = scanCompiledOp{
					kind:   cmpOpDictRef,
					width:  e.width,
					dFirst: e.dFirst,
					dCount: e.dCount,
					extra:  uint16(h),
					mask:   e.mask,
					data:   e.data,
				}
				outOps++
				h++
				continue
			}
			first := int(e.dFirst)
			cnt := int(e.dCount)
			maxFrag := 0
			maxFS := 0
			for id := range cnt {
				ol := f.dictOL[first+id]
				fs, fl := int(ol&0xffff), int(ol>>16)
				if fl > maxFrag {
					maxFrag = fl
				}
				if fs > maxFS {
					maxFS = fs
				}
			}
			exact := e.pad&4 != 0 && e.width != 0
			var opKind uint8
			switch {
			case maxFrag <= 16 && maxFS+16 <= fragsLen:
				if exact {
					opKind = cmpOpDict16Exact
				} else {
					opKind = cmpOpDict16
				}
			case maxFrag <= 32 && maxFS+32 <= fragsLen:
				if exact {
					opKind = cmpOpDict32Exact
				} else {
					opKind = cmpOpDict32
				}
			case maxFrag <= 64 && maxFS+64 <= fragsLen:
				if exact {
					opKind = cmpOpDict64Exact
				} else {
					opKind = cmpOpDict64
				}
			case maxFrag <= 128 && maxFS+128 <= fragsLen:
				if exact {
					opKind = cmpOpDict128Exact
				} else {
					opKind = cmpOpDict128
				}
			default:
				opKind = cmpOpDictVar
			}
			plan.ops[outOps] = scanCompiledOp{
				kind:   opKind,
				width:  e.width,
				dFirst: e.dFirst,
				dCount: e.dCount,
				mask:   e.mask,
				data:   e.data,
			}
			outOps++
			h++
		case scanExtFOR:
			if lim := safeBitOrdinalLimit(len(e.data), int(e.width)); lim < plan.safeOrd {
				plan.safeOrd = lim
			}
			if localSkel+32 > len(f.skelBuf) {
				return skelUsed
			}
			sLen := copy(f.skelBuf[localSkel:localSkel+32], e.static)
			opKind := cmpOpFOR
			if e.base >= 0 {
				if e.base+int64(e.mask) < 1000 && e.base+int64(e.mask) >= e.base {
					opKind = cmpOpFOR1000
				} else if e.base+int64(e.mask) < 1_000_000 && e.base+int64(e.mask) >= e.base {
					opKind = cmpOpFORUint6
				}
			}
			plan.ops[outOps] = scanCompiledOp{
				kind:      opKind,
				width:     e.width,
				staticLen: uint8(sLen),
				staticOff: uint16(localSkel),
				mask:      e.mask,
				base:      e.base,
				data:      e.data,
			}
			localSkel += 32
			outOps++
			h++
		case scanExtDate:
			if lim := safeBitOrdinalLimit(len(e.data), int(e.width)); lim < plan.safeOrd {
				plan.safeOrd = lim
			}
			if localSkel+32 > len(f.skelBuf) {
				return skelUsed
			}
			sLen := copy(f.skelBuf[localSkel:localSkel+32], e.static)
			opKind := cmpOpDate
			if e.base >= 694020 && e.base+int64(e.mask) < 767009 {
				opKind = cmpOpDate1900
			}
			plan.ops[outOps] = scanCompiledOp{
				kind:      opKind,
				width:     e.width,
				staticLen: uint8(sLen),
				staticOff: uint16(localSkel),
				mask:      e.mask,
				base:      e.base,
				data:      e.data,
			}
			localSkel += 32
			outOps++
			h++
		case scanExtRankAffine, scanExtPrefixIntLinear:
			if localSkel+32 > len(f.skelBuf) {
				return skelUsed
			}
			sLen := copy(f.skelBuf[localSkel:localSkel+32], e.static)
			sLen += copy(f.skelBuf[localSkel+sLen:localSkel+32], e.prefix)
			var opKind uint8
			if e.kind == scanExtRankAffine {
				if e.pad != 0 && e.width == 8 {
					opKind = cmpOpRankAffinePad8
				} else {
					opKind = cmpOpRankAffine
				}
			} else {
				if e.pad != 0 && e.width == 8 {
					opKind = cmpOpPrefixIntLinearPad8
				} else {
					opKind = cmpOpPrefixIntLinear
				}
			}
			var sfxLen, sfxByte uint16
			if len(e.suffix) == 1 {
				sfxLen = 1
				sfxByte = uint16(e.suffix[0])
			}
			plan.ops[outOps] = scanCompiledOp{
				kind:      opKind,
				staticLen: uint8(sLen),
				staticOff: uint16(localSkel),
				extra:     sfxLen,
				extraOff:  sfxByte,
				base:      e.base,
				step:      e.step,
			}
			localSkel += 32
			outOps++
			h++
		case scanExtCrossFD:
			var opKind uint8
			switch e.pad {
			case 1:
				opKind = cmpOpCrossFD16
			case 2:
				opKind = cmpOpCrossFD32
			case 3:
				opKind = cmpOpCrossFD64
			default:
				return skelUsed
			}
			plan.ops[outOps] = scanCompiledOp{
				kind:      opKind,
				width:     e.width,
				staticOff: e.alphaBase,
				dFirst:    e.dFirst,
				dCount:    uint16(e.step),
				extra:     uint16(e.mask),
				data:      e.data,
				aux:       e.suffix,
			}
			outOps++
			h++
		}
	}
	plan.opCount = uint8(outOps)
	if outOps == 10 && plan.tailLen == 2 &&
		plan.ops[0].kind == cmpOpDict16Exact && plan.ops[0].width > 0 && plan.ops[0].width <= 8 &&
		plan.ops[1].kind == cmpOpDict16 && plan.ops[1].width > 0 && plan.ops[1].width <= 8 &&
		plan.ops[2].kind == cmpOpRankAffine && plan.ops[2].staticLen <= 16 && plan.ops[2].extra == 0 &&
		plan.ops[3].kind == cmpOpRankAffine && plan.ops[3].staticLen <= 16 && plan.ops[3].extra == 1 &&
		plan.ops[3].base == plan.ops[2].base && plan.ops[3].step == plan.ops[2].step &&
		plan.ops[4].kind == cmpOpDict128Exact && plan.ops[4].width > 0 && plan.ops[4].width <= 8 &&
		plan.ops[5].kind == cmpOpDate1900 && plan.ops[5].width <= 32 &&
		plan.ops[6].kind == cmpOpDict32 && plan.ops[6].width > 0 && plan.ops[6].width <= 8 &&
		plan.ops[7].kind == cmpOpDict32Exact && plan.ops[7].width > 0 && plan.ops[7].width <= 8 &&
		(plan.ops[8].kind == cmpOpFOR1000 || plan.ops[8].kind == cmpOpFORUint6) && plan.ops[8].width != 0 && plan.ops[8].width <= 32 && plan.ops[8].staticLen <= 16 {
		switch plan.ops[9].kind {
		case cmpOpFusedDict32Exact:
			if plan.ops[9].width > 0 && plan.ops[9].width <= 8 {
				plan.fastID = 1
			}
		case cmpOpFusedDict64Exact:
			if plan.ops[9].width > 0 && plan.ops[9].width <= 8 {
				plan.fastID = 2
			}
		}
		if plan.fastID != 0 {
			// Check whether op4 fits in stride 80 (true for standard shapes)
			// so the fast emitter executes straight-line with zero stride switch.
			first4 := int(plan.ops[4].dFirst)
			cnt4 := int(plan.ops[4].dCount)
			maxFrag4, maxFS4 := 0, 0
			for id := range cnt4 {
				ol := f.dictOL[first4+id]
				fs, fl := int(ol&0xffff), int(ol>>16)
				if fl > maxFrag4 {
					maxFrag4 = fl
				}
				if fs > maxFS4 {
					maxFS4 = fs
				}
			}
			if maxFrag4 > 79 || maxFS4+80 > fragsLen {
				plan.fastID = 0
			} else {
				plan.ops[4].extra = 1
				stride4 := 80
				// Pack ops 0, 1, 4, 6, 7 into aligned fixed-stride tables in
				// skelBuf so the fast emitter reads fixed-array slots with zero
				// slice headers and zero bounds checks.
				packAt := localSkel
				var ok0, ok1, ok4, ok6, ok7 bool
				var off0, off1, off4, off6, off7 uint16
				off0, packAt, ok0 = f.packCompiledDictAlignedOff(d, &plan.ops[0], 16, packAt)
				if ok0 {
					off1, packAt, ok1 = f.packCompiledDictAlignedOff(d, &plan.ops[1], 16, packAt)
				}
				if ok1 {
					off4, packAt, ok4 = f.packCompiledDictAlignedOff(d, &plan.ops[4], stride4, packAt)
				}
				if ok4 {
					off6, packAt, ok6 = f.packCompiledDictAlignedOff(d, &plan.ops[6], 32, packAt)
				}
				if ok6 {
					off7, packAt, ok7 = f.packCompiledDictAlignedOff(d, &plan.ops[7], 32, packAt)
				}
				if ok7 {
					plan.ops[0].staticOff = off0
					plan.ops[1].staticOff = off1
					plan.ops[4].staticOff = off4
					plan.ops[6].staticOff = off6
					plan.ops[7].staticOff = off7
					localSkel = packAt
					// Copy the 8 bit-packed columns into f.bitsBuf with 8 zero-pad
					// bytes each so emitCompiledShape10* reads directly from a
					// fixed-size array with zero slice headers, zero Spectre
					// reslice math, zero bounds checks, and zero appendExtRow tail
					// fallbacks when columns cover all shapeRows.
					bitsAt := f.bitsUsed
					bitsOK := true
					bitCols := [8]int{0, 1, 4, 5, 6, 7, 8, 9}
					var bitOffs [8]uint16
					fullBits := true
					for bi, idx := range bitCols {
						op := &plan.ops[idx]
						w := int(op.width)
						if w == 0 {
							// Point at reserved zero bytes f.bitsBuf[0:8].
							bitOffs[bi] = 0
							continue
						}
						dlen := len(op.data)
						if dlen*8 < shapeRows*w {
							fullBits = false
						}
						if bitsAt+dlen > scanBitsBytes {
							bitsOK = false
							break
						}
						bitOffs[bi] = uint16(bitsAt)
						copy(f.bitsBuf[bitsAt:bitsAt+dlen], op.data)
						clear(f.bitsBuf[bitsAt+dlen : bitsAt+dlen+8])
						bitsAt += dlen + 8
					}
					if bitsOK && fullBits {
						f.bitsUsed = bitsAt
						plan.safeOrd = int32(shapeRows)
						var flags uint8
						if plan.ops[2].step == 1 {
							flags |= 1
						}
						if plan.ops[1].mask >= uint64(plan.ops[1].dCount) || plan.ops[6].mask >= uint64(plan.ops[6].dCount) {
							flags |= 2
						}
						plan.f10 = scanFast10{
							w0: plan.ops[0].width, w1: plan.ops[1].width,
							w4: plan.ops[4].width, w5: plan.ops[5].width,
							w6: plan.ops[6].width, w7: plan.ops[7].width,
							w8: plan.ops[8].width, w9: plan.ops[9].width,
							l2: plan.ops[2].staticLen, l3: plan.ops[3].staticLen,
							l5: plan.ops[5].staticLen, l8: plan.ops[8].staticLen,
							sfx3:    byte(plan.ops[3].extraOff),
							flags:   flags,
							dCount1: plan.ops[1].dCount,
							dCount6: plan.ops[6].dCount,
							tailOff: plan.tailOff,
							b0:      bitOffs[0], b1: bitOffs[1], b4: bitOffs[2], b5: bitOffs[3],
							b6: bitOffs[4], b7: bitOffs[5], b8: bitOffs[6], b9: bitOffs[7],
							s0: off0, s1: off1, s2: plan.ops[2].staticOff, s3: plan.ops[3].staticOff,
							s4: off4, s5: plan.ops[5].staticOff, s6: off6, s7: off7,
							s8: plan.ops[8].staticOff, s9: plan.ops[9].staticOff,
							m0: uint16(plan.ops[0].mask), m1: uint16(plan.ops[1].mask),
							m4: uint16(plan.ops[4].mask), m6: uint16(plan.ops[6].mask),
							m7: uint16(plan.ops[7].mask), m9: uint16(plan.ops[9].mask),
							m5: uint32(plan.ops[5].mask), m8: uint32(plan.ops[8].mask),
							base5: int32(plan.ops[5].base),
							base8: int32(plan.ops[8].base),
							base2: plan.ops[2].base,
							step2: plan.ops[2].step,
						}
					} else {
						plan.fastID = 0
					}
				} else {
					plan.fastID = 0
				}
			}
		}
	}
	f.extCompiled[shape] = plan
	if shape+1 > int(f.compiledUsed) {
		f.compiledUsed = uint8(shape + 1)
	}
	f.extCompiledMask |= 1 << uint(shape)
	return localSkel
}

const scanSkeletonMask = scanSkeletonBytes - 1

//go:noinline
func writeCanonicalUint6Overflow(buf *[512]byte, p int, v uint64) int {
	return min(writeCanonicalUint6Fast(buf[p:], v), 6)
}

func emitCompiledShape10F32(
	out []byte,
	pos int,
	plan *scanCompiledPlan,
	row, ordinal int,
	skel *[scanSkeletonBytes + 128]byte,
	bits *[scanBitsBytes + 8]byte,
) (int, bool) {
	if len(out) < pos+512 {
		return pos, false
	}
	n, ok := emitCompiledShape10F32Buf((*[512]byte)(out[pos:]), plan, row, ordinal, skel, bits)
	if !ok {
		return pos, false
	}
	return pos + n, true
}

func emitCompiledShape10F32Buf(
	buf *[512]byte,
	plan *scanCompiledPlan,
	row, ordinal int,
	skel *[scanSkeletonBytes + 128]byte,
	bits *[scanBitsBytes + 8]byte,
) (int, bool) {
	f := &plan.f10

	// Issue independent fixed-array bit-reads from the 2-cache-line plan header.
	bp0 := ordinal * int(f.w0)
	bp1 := ordinal * int(f.w1)
	bp4 := ordinal * int(f.w4)
	bp5 := ordinal * int(f.w5)
	bp6 := ordinal * int(f.w6)
	bp7 := ordinal * int(f.w7)
	bp8 := ordinal * int(f.w8)
	bp9 := ordinal * int(f.w9)
	id0 := int((binary.LittleEndian.Uint16(bits[(uint(f.b0)+uint(bp0>>3))&scanBitsMask:]) >> uint(bp0&7)) & f.m0)
	id1 := int((binary.LittleEndian.Uint16(bits[(uint(f.b1)+uint(bp1>>3))&scanBitsMask:]) >> uint(bp1&7)) & f.m1)
	id4 := int((binary.LittleEndian.Uint16(bits[(uint(f.b4)+uint(bp4>>3))&scanBitsMask:]) >> uint(bp4&7)) & f.m4)
	off5 := (binary.LittleEndian.Uint64(bits[(uint(f.b5)+uint(bp5>>3))&scanBitsMask:]) >> uint(bp5&7)) & uint64(f.m5)
	id6 := int((binary.LittleEndian.Uint16(bits[(uint(f.b6)+uint(bp6>>3))&scanBitsMask:]) >> uint(bp6&7)) & f.m6)
	id7 := int((binary.LittleEndian.Uint16(bits[(uint(f.b7)+uint(bp7>>3))&scanBitsMask:]) >> uint(bp7&7)) & f.m7)
	off8 := (binary.LittleEndian.Uint64(bits[(uint(f.b8)+uint(bp8>>3))&scanBitsMask:]) >> uint(bp8&7)) & uint64(f.m8)
	id9 := int((binary.LittleEndian.Uint16(bits[(uint(f.b9)+uint(bp9>>3))&scanBitsMask:]) >> uint(bp9&7)) & f.m9)
	if f.flags&2 != 0 && (id1 >= int(f.dCount1) || id6 >= int(f.dCount6)) {
		return 0, false
	}

	// 0: aligned dict16 exact (always at offset 0)
	e0 := (*[16]byte)(skel[(uint(f.s0)+(uint(id0)<<4))&scanSkeletonMask:])
	*(*[16]byte)(buf[0:]) = *e0
	p := int(e0[15]) & 15

	// 1: aligned dict16
	e1 := (*[16]byte)(skel[(uint(f.s1)+(uint(id1)<<4))&scanSkeletonMask:])
	*(*[16]byte)(buf[p:]) = *e1
	p += int(e1[15]) & 15

	// 2: rankAffine — build digits once in register id64 (zero STLF stall).
	*(*[16]byte)(buf[p:]) = *(*[16]byte)(skel[uint(f.s2)&scanSkeletonMask:])
	p += int(f.l2) & 15
	v2 := uint64(f.base2 + f.step2*int64(row))
	var id64 uint64
	var idLen int
	if v2 < 1000 {
		p2 := canonicalDigits1000[v2]
		idLen = int(p2>>24) & 3
		id64 = uint64(p2 & 0x00ffffff)
	} else {
		q2 := (v2 * 274877907) >> 38
		p2 := canonicalDigits1000[q2]
		n2 := int(p2>>24) & 3
		id64 = uint64(p2&0x00ffffff) | uint64(canonicalDigits1000Pad3[v2-q2*1000])<<(uint(n2)<<3)
		idLen = n2 + 3
	}
	idLen = min(idLen, 6)
	binary.LittleEndian.PutUint64(buf[p:], id64)
	p += idLen
	p &= 127

	// 3: rankAffine (guaranteed equal to op2) — reuse register id64 + fuse suffix byte.
	*(*[16]byte)(buf[p:]) = *(*[16]byte)(skel[uint(f.s3)&scanSkeletonMask:])
	p += int(f.l3) & 15
	binary.LittleEndian.PutUint64(buf[p:], id64|uint64(f.sfx3)<<(uint(idLen)<<3))
	p += idLen + 1
	p &= 127

	// 4: aligned dict80 exact (zero stride switch)
	e4 := (*[80]byte)(skel[(uint(f.s4)+uint(id4)*80)&scanSkeletonMask:])
	b4 := (*[80]byte)(buf[p:])
	*(*[64]byte)(b4[:64]) = *(*[64]byte)(e4[:64])
	*(*[16]byte)(b4[64:80]) = *(*[16]byte)(e4[64:80])
	p += int(e4[79]) & 127
	p &= 255

	// 5: date1900 inline
	*(*[32]byte)(buf[p:]) = *(*[32]byte)(skel[uint(f.s5)&scanSkeletonMask:])
	p += int(f.l5) & 31
	d := uint64(f.base5 + int32(off5) - 694020)
	cycle := (d * 2939745) >> 32
	packed := compactDateTail6[d-cycle*1461]
	yr := compactDateYearPrefix[cycle*4+(packed>>56)]
	binary.LittleEndian.PutUint64(buf[p:], yr|packed<<40)
	binary.LittleEndian.PutUint32(buf[p+8:], uint32(packed>>24))
	p += 12

	// 6: aligned dict32
	e6 := (*[32]byte)(skel[(uint(f.s6)+(uint(id6)<<5))&scanSkeletonMask:])
	*(*[32]byte)(buf[p:]) = *e6
	p += int(e6[31]) & 31

	// 7: aligned dict32 exact
	e7 := (*[32]byte)(skel[(uint(f.s7)+(uint(id7)<<5))&scanSkeletonMask:])
	*(*[32]byte)(buf[p:]) = *e7
	p += int(e7[31]) & 31

	// 8: FOR uint6 inline (fast < 1000 path; >= 1000 outlined so hot path stays compact)
	*(*[16]byte)(buf[p:]) = *(*[16]byte)(skel[uint(f.s8)&scanSkeletonMask:])
	p += int(f.l8) & 15
	val8 := uint64(f.base8 + int32(off8))
	if val8 < 1000 {
		pDigits := canonicalDigits1000[val8]
		binary.LittleEndian.PutUint32(buf[p:], pDigits)
		p += int(pDigits>>24) & 3
	} else {
		p += writeCanonicalUint6Overflow(buf, p, val8)
	}

	// 9: fused dict32 exact (max p before op9 <= 278, so p+32+2 <= 312 < 512)
	e9 := (*[33]byte)(skel[(uint(f.s9)+(uint(id9)<<5))&scanSkeletonMask:])
	*(*[32]byte)(buf[p:]) = *(*[32]byte)(e9[1:33])
	p += int(e9[0]) & 31

	// tail (2 bytes)
	binary.LittleEndian.PutUint16(buf[p:], binary.LittleEndian.Uint16(skel[uint(f.tailOff)&scanSkeletonMask:]))
	return p + 2, true
}

func emitCompiledShape10F64(
	out []byte,
	pos int,
	plan *scanCompiledPlan,
	row, ordinal int,
	skel *[scanSkeletonBytes + 128]byte,
	bits *[scanBitsBytes + 8]byte,
) (int, bool) {
	if len(out) < pos+512 {
		return pos, false
	}
	n, ok := emitCompiledShape10F64Buf((*[512]byte)(out[pos:]), plan, row, ordinal, skel, bits)
	if !ok {
		return pos, false
	}
	return pos + n, true
}

func emitCompiledShape10F64Buf(
	buf *[512]byte,
	plan *scanCompiledPlan,
	row, ordinal int,
	skel *[scanSkeletonBytes + 128]byte,
	bits *[scanBitsBytes + 8]byte,
) (int, bool) {
	f := &plan.f10

	// Issue independent fixed-array bit-reads from the 2-cache-line plan header.
	bp0 := ordinal * int(f.w0)
	bp1 := ordinal * int(f.w1)
	bp4 := ordinal * int(f.w4)
	bp5 := ordinal * int(f.w5)
	bp6 := ordinal * int(f.w6)
	bp7 := ordinal * int(f.w7)
	bp8 := ordinal * int(f.w8)
	bp9 := ordinal * int(f.w9)
	id0 := int((binary.LittleEndian.Uint16(bits[(uint(f.b0)+uint(bp0>>3))&scanBitsMask:]) >> uint(bp0&7)) & f.m0)
	id1 := int((binary.LittleEndian.Uint16(bits[(uint(f.b1)+uint(bp1>>3))&scanBitsMask:]) >> uint(bp1&7)) & f.m1)
	id4 := int((binary.LittleEndian.Uint16(bits[(uint(f.b4)+uint(bp4>>3))&scanBitsMask:]) >> uint(bp4&7)) & f.m4)
	off5 := (binary.LittleEndian.Uint64(bits[(uint(f.b5)+uint(bp5>>3))&scanBitsMask:]) >> uint(bp5&7)) & uint64(f.m5)
	id6 := int((binary.LittleEndian.Uint16(bits[(uint(f.b6)+uint(bp6>>3))&scanBitsMask:]) >> uint(bp6&7)) & f.m6)
	id7 := int((binary.LittleEndian.Uint16(bits[(uint(f.b7)+uint(bp7>>3))&scanBitsMask:]) >> uint(bp7&7)) & f.m7)
	off8 := (binary.LittleEndian.Uint64(bits[(uint(f.b8)+uint(bp8>>3))&scanBitsMask:]) >> uint(bp8&7)) & uint64(f.m8)
	id9 := int((binary.LittleEndian.Uint16(bits[(uint(f.b9)+uint(bp9>>3))&scanBitsMask:]) >> uint(bp9&7)) & f.m9)
	if f.flags&2 != 0 && (id1 >= int(f.dCount1) || id6 >= int(f.dCount6)) {
		return 0, false
	}

	// 0: aligned dict16 exact (always at offset 0)
	e0 := (*[16]byte)(skel[(uint(f.s0)+(uint(id0)<<4))&scanSkeletonMask:])
	*(*[16]byte)(buf[0:]) = *e0
	p := int(e0[15]) & 15

	// 1: aligned dict16
	e1 := (*[16]byte)(skel[(uint(f.s1)+(uint(id1)<<4))&scanSkeletonMask:])
	*(*[16]byte)(buf[p:]) = *e1
	p += int(e1[15]) & 15

	// 2: rankAffine — build digits once in register id64 (zero STLF stall).
	*(*[16]byte)(buf[p:]) = *(*[16]byte)(skel[uint(f.s2)&scanSkeletonMask:])
	p += int(f.l2) & 15
	v2 := uint64(f.base2 + f.step2*int64(row))
	var id64 uint64
	var idLen int
	if v2 < 1000 {
		p2 := canonicalDigits1000[v2]
		idLen = int(p2>>24) & 3
		id64 = uint64(p2 & 0x00ffffff)
	} else {
		q2 := (v2 * 274877907) >> 38
		p2 := canonicalDigits1000[q2]
		n2 := int(p2>>24) & 3
		id64 = uint64(p2&0x00ffffff) | uint64(canonicalDigits1000Pad3[v2-q2*1000])<<(uint(n2)<<3)
		idLen = n2 + 3
	}
	idLen = min(idLen, 6)
	binary.LittleEndian.PutUint64(buf[p:], id64)
	p += idLen
	p &= 127

	// 3: rankAffine (guaranteed equal to op2) — reuse register id64 + fuse suffix byte.
	*(*[16]byte)(buf[p:]) = *(*[16]byte)(skel[uint(f.s3)&scanSkeletonMask:])
	p += int(f.l3) & 15
	binary.LittleEndian.PutUint64(buf[p:], id64|uint64(f.sfx3)<<(uint(idLen)<<3))
	p += idLen + 1
	p &= 127

	// 4: aligned dict80 exact (zero stride switch)
	e4 := (*[80]byte)(skel[(uint(f.s4)+uint(id4)*80)&scanSkeletonMask:])
	b4 := (*[80]byte)(buf[p:])
	*(*[64]byte)(b4[:64]) = *(*[64]byte)(e4[:64])
	*(*[16]byte)(b4[64:80]) = *(*[16]byte)(e4[64:80])
	p += int(e4[79]) & 127
	p &= 255

	// 5: date1900 inline
	*(*[32]byte)(buf[p:]) = *(*[32]byte)(skel[uint(f.s5)&scanSkeletonMask:])
	p += int(f.l5) & 31
	d := uint64(f.base5 + int32(off5) - 694020)
	cycle := (d * 2939745) >> 32
	packed := compactDateTail6[d-cycle*1461]
	yr := compactDateYearPrefix[cycle*4+(packed>>56)]
	binary.LittleEndian.PutUint64(buf[p:], yr|packed<<40)
	binary.LittleEndian.PutUint32(buf[p+8:], uint32(packed>>24))
	p += 12

	// 6: aligned dict32
	e6 := (*[32]byte)(skel[(uint(f.s6)+(uint(id6)<<5))&scanSkeletonMask:])
	*(*[32]byte)(buf[p:]) = *e6
	p += int(e6[31]) & 31

	// 7: aligned dict32 exact
	e7 := (*[32]byte)(skel[(uint(f.s7)+(uint(id7)<<5))&scanSkeletonMask:])
	*(*[32]byte)(buf[p:]) = *e7
	p += int(e7[31]) & 31

	// 8: FOR uint6 inline (fast < 1000 path; >= 1000 outlined so hot path stays compact)
	*(*[16]byte)(buf[p:]) = *(*[16]byte)(skel[uint(f.s8)&scanSkeletonMask:])
	p += int(f.l8) & 15
	val8 := uint64(f.base8 + int32(off8))
	if val8 < 1000 {
		pDigits := canonicalDigits1000[val8]
		binary.LittleEndian.PutUint32(buf[p:], pDigits)
		p += int(pDigits>>24) & 3
	} else {
		p += writeCanonicalUint6Overflow(buf, p, val8)
	}

	// 9: fused dict64 exact (max p before op9 <= 278, so p+64+2 <= 344 < 512)
	e9 := (*[65]byte)(skel[(uint(f.s9)+(uint(id9)<<6))&scanSkeletonMask:])
	*(*[64]byte)(buf[p:]) = *(*[64]byte)(e9[1:65])
	p += int(e9[0]) & 63

	// tail (2 bytes)
	binary.LittleEndian.PutUint16(buf[p:], binary.LittleEndian.Uint16(skel[uint(f.tailOff)&scanSkeletonMask:]))
	return p + 2, true
}

func (f *CompactPrimaryScanFast) emitCompiledRowFast(
	out []byte,
	pos int,
	plan *scanCompiledPlan,
	row, ordinal int,
	dictOL []uint32,
	frags, skel []byte,
) (int, bool) {
	ops := plan.ops[:plan.opCount]
	for i := range ops {
		op := &ops[i]
		switch op.kind {
		case cmpOpDict16Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			ol := dictOL[int(op.dFirst)+id]
			*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict32Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			ol := dictOL[int(op.dFirst)+id]
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict64Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			ol := dictOL[int(op.dFirst)+id]
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict128Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			ol := dictOL[int(op.dFirst)+id]
			fs := int(ol & 0xffff)
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(frags[fs:])
			*(*[64]byte)(out[pos+64:]) = *(*[64]byte)(frags[fs+64:])
			pos += int(ol >> 16)
		case cmpOpDict16:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			ol := dictOL[int(op.dFirst)+id]
			*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict32:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			ol := dictOL[int(op.dFirst)+id]
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict64:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			ol := dictOL[int(op.dFirst)+id]
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(frags[ol&0xffff:])
			pos += int(ol >> 16)
		case cmpOpDict128:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			ol := dictOL[int(op.dFirst)+id]
			fs := int(ol & 0xffff)
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(frags[fs:])
			*(*[64]byte)(out[pos+64:]) = *(*[64]byte)(frags[fs+64:])
			pos += int(ol >> 16)
		case cmpOpFusedDict16Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			p := int(op.staticOff) + id*16
			*(*[16]byte)(out[pos:]) = *(*[16]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict32Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			p := int(op.staticOff) + id*32
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict64Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			p := int(op.staticOff) + id*64
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict128Exact:
			bitPos := ordinal * int(op.width)
			id := int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
			p := int(op.staticOff) + id*128
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(skel[p+1:])
			*(*[64]byte)(out[pos+64:]) = *(*[64]byte)(skel[p+65:])
			pos += int(skel[p])
		case cmpOpFusedDict16:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			p := int(op.staticOff) + id*16
			*(*[16]byte)(out[pos:]) = *(*[16]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict32:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			p := int(op.staticOff) + id*32
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict64:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			p := int(op.staticOff) + id*64
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(skel[p+1:])
			pos += int(skel[p])
		case cmpOpFusedDict128:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			p := int(op.staticOff) + id*128
			*(*[64]byte)(out[pos:]) = *(*[64]byte)(skel[p+1:])
			*(*[64]byte)(out[pos+64:]) = *(*[64]byte)(skel[p+65:])
			pos += int(skel[p])
		case cmpOpDictVar:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			ol := dictOL[int(op.dFirst)+id]
			fs, fl := int(ol&0xffff), int(ol>>16)
			pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
		case cmpOpDictRef:
			id := 0
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				id = int((binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask)
				if id >= int(op.dCount) {
					return pos, false
				}
			}
			f.refDict[op.extra] = uint32(id)
			ol := dictOL[int(op.dFirst)+id]
			fs, fl := int(ol&0xffff), int(ol>>16)
			if fl <= 16 && fs+16 <= len(frags) {
				*(*[16]byte)(out[pos:]) = *(*[16]byte)(frags[fs:])
				pos += fl
			} else if fl <= 32 && fs+32 <= len(frags) {
				*(*[32]byte)(out[pos:]) = *(*[32]byte)(frags[fs:])
				pos += fl
			} else {
				pos += scanCopyFast(out[pos:], frags[fs:fs+fl])
			}
		case cmpOpFOR:
			var offset uint64
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				offset = (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
			}
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			pos += writeCanonicalIntFast(out[pos:], op.base+int64(offset))
		case cmpOpFOR1000:
			var offset uint64
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				offset = (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
			}
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			pDigits := canonicalDigits1000[op.base+int64(offset)]
			binary.LittleEndian.PutUint32(out[pos:], pDigits)
			pos += int(pDigits >> 24)
		case cmpOpFORUint6:
			var offset uint64
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				offset = (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
			}
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			pos += writeCanonicalUint6Fast(out[pos:], uint64(op.base+int64(offset)))
		case cmpOpDate:
			var offset uint64
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				offset = (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
			}
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			writeCompactDate12Fast(out[pos:], int32(op.base)+int32(offset))
			pos += 12
		case cmpOpDate1900:
			var offset uint64
			if op.width != 0 {
				bitPos := ordinal * int(op.width)
				offset = (binary.LittleEndian.Uint64(op.data[bitPos>>3:]) >> uint(bitPos&7)) & op.mask
			}
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			d := uint64(int32(op.base) + int32(offset) - 694020)
			cycle := (d * 2939745) >> 32
			packed := compactDateTail6[d-cycle*1461]
			yr := compactDateYearPrefix[cycle*4+(packed>>56)]
			binary.LittleEndian.PutUint64(out[pos:], yr|packed<<40)
			binary.LittleEndian.PutUint32(out[pos+8:], uint32(packed>>24))
			pos += 12
		case cmpOpRankAffine:
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			pos += writeCanonicalUint6Fast(out[pos:], uint64(op.base+op.step*int64(row)))
			if op.extra == 1 {
				out[pos] = byte(op.extraOff)
				pos++
			}
		case cmpOpRankAffinePad8:
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			writeFixedUint8Fast(out[pos:], uint32(op.base+op.step*int64(row)))
			pos += 8
			if op.extra == 1 {
				out[pos] = byte(op.extraOff)
				pos++
			}
		case cmpOpPrefixIntLinear:
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			pos += writeCanonicalUint6Fast(out[pos:], uint64(op.base+op.step*int64(ordinal)))
			if op.extra == 1 {
				out[pos] = byte(op.extraOff)
				pos++
			}
		case cmpOpPrefixIntLinearPad8:
			*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[op.staticOff:])
			pos += int(op.staticLen)
			writeFixedUint8Fast(out[pos:], uint32(op.base+op.step*int64(ordinal)))
			pos += 8
			if op.extra == 1 {
				out[pos] = byte(op.extraOff)
				pos++
			}
		case cmpOpCrossFD16, cmpOpCrossFD32, cmpOpCrossFD64:
			excCount := int(op.dCount)
			mapWidth := int(op.width)
			var bID int
			foundExc := false
			if excCount != 0 {
				stride := 2 + mapWidth
				excData := op.data
				lo, hi := 0, excCount
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					if int(binary.LittleEndian.Uint16(excData[mid*stride:])) < ordinal {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				if lo < excCount && int(binary.LittleEndian.Uint16(excData[lo*stride:])) == ordinal {
					if mapWidth == 1 {
						bID = int(excData[lo*stride+2])
					} else {
						bID = int(binary.LittleEndian.Uint16(excData[lo*stride+2:]))
					}
					foundExc = true
				}
			}
			if !foundExc {
				refID := int(f.refDict[op.dFirst])
				if refID >= int(op.extra) {
					return pos, false
				}
				if mapWidth == 1 {
					bID = int(op.aux[refID])
				} else {
					bID = int(binary.LittleEndian.Uint16(op.aux[refID*2:]))
				}
			}
			switch op.kind {
			case cmpOpCrossFD16:
				p := int(op.staticOff) + bID*16
				*(*[16]byte)(out[pos:]) = *(*[16]byte)(skel[p+1:])
				pos += int(skel[p])
			case cmpOpCrossFD32:
				p := int(op.staticOff) + bID*32
				*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[p+1:])
				pos += int(skel[p])
			default:
				p := int(op.staticOff) + bID*64
				*(*[64]byte)(out[pos:]) = *(*[64]byte)(skel[p+1:])
				pos += int(skel[p])
			}
		}
	}
	if plan.tailLen == 1 {
		out[pos] = plan.tailByte
		pos++
	} else if plan.tailLen == 2 {
		binary.LittleEndian.PutUint16(out[pos:], binary.LittleEndian.Uint16(skel[plan.tailOff:]))
		pos += 2
	} else if plan.tailLen != 0 {
		*(*[32]byte)(out[pos:]) = *(*[32]byte)(skel[plan.tailOff:])
		pos += int(plan.tailLen)
	}
	return pos, true
}
