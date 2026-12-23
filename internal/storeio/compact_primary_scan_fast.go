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

// writeCompactDate12Fast writes exact 12 bytes "\"YYYY-MM-DD\"" into dst[:12].
func writeCompactDate12Fast(dst []byte, ordinal int32) {
	_ = dst[11]
	if ordinal >= 694020 && ordinal < 767009 {
		// 1900-03-01..2099-12-31 has an exact 1461-day 4-year cycle (2000 is leap)
		// and century in {19, 20}. 2939745 == floor(2^32 / 1461) + 1 is exact.
		d := uint64(ordinal - 694020)
		cycle := (d * 2939745) >> 32
		packed := compactDateTail6[d-cycle*1461]
		year := uint(1900 + cycle*4 + (packed >> 56))
		cent := uint(19)
		suf := year - 1900
		if year >= 2000 {
			cent = 20
			suf = year - 2000
		}
		dst[0] = '"'
		binary.LittleEndian.PutUint16(dst[1:], canonicalDecimalPairU16[cent])
		binary.LittleEndian.PutUint16(dst[3:], canonicalDecimalPairU16[suf])
		binary.LittleEndian.PutUint32(dst[5:], uint32(packed))
		binary.LittleEndian.PutUint16(dst[9:], uint16(packed>>32))
		dst[11] = '"'
		return
	}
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
	q := v / 1000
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
	if v >= 0 {
		if v < 1_000_000 {
			return writeCanonicalUint6Fast(dst, uint64(v))
		}
		return writeCanonicalIntSlow(dst, v)
	}
	if v > -1_000_000 {
		dst[0] = '-'
		return 1 + writeCanonicalUint6Fast(dst[1:], uint64(-v))
	}
	return writeCanonicalIntSlow(dst, v)
}

func writeCanonicalIntSlow(dst []byte, v int64) int {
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
	scanSkeletonBytes     = 8 << 10
	scanSkeletonMaxShapes = compactPrimaryScanShapes
	scanSkeletonMaxHoles  = compactPrimaryScanHoles
)

// CompactPrimaryScanFast holds pre-rendered fixed-offset template skeletons,
// packed dictionary offset+length tables, and extended hole descriptors
// (prefixInt and alphabet) outside CompactPrimaryScanDecoder so the pinned
// CompactPrimaryScanDecoder footprint stays unchanged (55,848 B). Callers pool
// it alongside CompactPrimaryScanDecoder and invoke ClearBorrowed before
// returning it.
type CompactPrimaryScanFast struct {
	bucket      BucketID
	generation  uint64
	prepared    bool
	keyArith    bool
	maxRowBytes int
	fixedMask   uint64
	extMask     uint64
	extDynMask  uint64
	shapesUsed  uint8
	opsUsed     uint8
	extOpsUsed  uint8
	extSeqUsed  uint8
	skelLen     [scanSkeletonMaxShapes]uint16
	skelOff     [scanSkeletonMaxShapes]uint16
	fixedHoles  [scanSkeletonMaxShapes]uint8
	extHoles    [scanSkeletonMaxShapes]uint8
	extRefNeed  [scanSkeletonMaxShapes]uint16
	shapeSeen   [compactPrimaryScanShapes]uint8
	dictOL      [compactPrimaryScanDictionaryBounds]uint32
	refInt      [vccMaxRefHoles]int64
	refDict     [vccMaxRefHoles]uint32
	skelBuf     [scanSkeletonBytes]byte
	fixedOps    [scanSkeletonMaxShapes * scanSkeletonMaxHoles]scanSkeletonHole
	extOps      [scanSkeletonMaxShapes * scanSkeletonMaxHoles]scanExtHole
	extState    [compactPrimaryScanStreams]scanExtStreamState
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
	f.maxRowBytes = 0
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
	need := keyEnd + f.maxRowBytes + 32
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
	keyVal := firstKey
	keyStep := d.keyStep
	row := startRow
	singleShape := shapeCount == 1
	fastShape2 := shapeWidth == 2
	shapeMask := uint64(1<<uint(shapeWidth)) - 1
	var rankBase [compactPrimaryScanShapes]uint16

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
			if keyDigits == 8 {
				writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
			} else {
				writeFixedUint9Fast(out[kpLen:], uint32(keyVal))
			}
			if ksLen != 0 {
				scanCopyFast(out[kpLen+keyDigits:], ks)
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
