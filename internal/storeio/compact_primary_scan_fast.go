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

// writeCompactDate12Fast writes exact 12 bytes "\"YYYY-MM-DD\"" into dst[:12].
func writeCompactDate12Fast(dst []byte, ordinal int32) {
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
	q := v / 1000
	p := canonicalDigits1000[q]
	n := int(p >> 24)
	binary.LittleEndian.PutUint32(dst, p)
	binary.LittleEndian.PutUint32(dst[n:], canonicalDigits1000Pad3[v-q*1000])
	return n + 3
}

func writeCanonicalIntFast(dst []byte, v int64) int {
	if v >= 0 {
		if v < 1_000_000 {
			return writeCanonicalUint6Fast(dst, uint64(v))
		}
		return len(strconv.AppendUint(dst[:0], uint64(v), 10))
	}
	if v > -1_000_000 {
		dst[0] = '-'
		return 1 + writeCanonicalUint6Fast(dst[1:], uint64(-v))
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
	scanSkeletonBytes     = 8 << 10
	scanSkeletonMaxShapes = compactPrimaryScanShapes
	scanSkeletonMaxHoles  = compactPrimaryScanHoles
)

// CompactPrimaryScanFast holds pre-rendered fixed-offset template skeletons and
// packed dictionary offset+length tables outside CompactPrimaryScanDecoder so
// the pinned CompactPrimaryScanDecoder footprint stays unchanged (55,848 B).
// Callers pool it alongside CompactPrimaryScanDecoder and invoke ClearBorrowed
// before returning it.
type CompactPrimaryScanFast struct {
	bucket      BucketID
	generation  uint64
	prepared    bool
	keyArith    bool
	maxRowBytes int
	fixedMask   uint64
	shapesUsed  uint8
	opsUsed     uint8
	skelLen     [scanSkeletonMaxShapes]uint16
	skelOff     [scanSkeletonMaxShapes]uint16
	fixedHoles  [scanSkeletonMaxShapes]uint8
	shapeSeen   [compactPrimaryScanShapes]uint8
	dictOL      [compactPrimaryScanDictionaryBounds]uint32
	skelBuf     [scanSkeletonBytes]byte
	fixedOps    [scanSkeletonMaxShapes * scanSkeletonMaxHoles]scanSkeletonHole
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
	f.maxRowBytes = 0
	if f.opsUsed != 0 {
		clear(f.fixedOps[:f.opsUsed])
		f.opsUsed = 0
	}
	if f.shapesUsed != 0 {
		clear(f.skelLen[:f.shapesUsed])
		clear(f.skelOff[:f.shapesUsed])
		clear(f.fixedHoles[:f.shapesUsed])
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
	f.maxRowBytes = 0
	f.keyArith = d.keyArith && d.keyPad && d.keyWidth == 8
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
		// Build a pre-rendered fixed-offset skeleton when every hole in shape s
		// has an exact constant byte width.
		if need == 0 || holes > scanSkeletonMaxHoles || s >= 64 {
			continue
		}
		baseOff := skelUsed
		pos := baseOff
		opsBase := s * scanSkeletonMaxHoles
		if opsBase+holes > len(f.fixedOps) {
			continue
		}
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
	if firstKey < 0 || lastKey < 0 || firstKey >= 100_000_000 || lastKey >= 100_000_000 {
		return dst, startRow, false, nil
	}
	for s := range v.shapeCount {
		if d.shapeMaxRow[s] == 0 {
			return dst, startRow, false, nil
		}
	}
	kp := d.keyPrefix
	ks := d.keySuffix
	kpLen := len(kp)
	ksLen := len(ks)
	keyEnd := kpLen + 8 + ksLen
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
	curBlock := -1
	row := startRow
	singleShape := shapeCount == 1
	fastShape2 := shapeWidth == 2
	shapeMask := uint64(1<<uint(shapeWidth)) - 1

	for ; row < limit; row++ {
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
			block := row >> 6
			if block != curBlock {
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
				curBlock = block
			}
			seen := f.shapeSeen[shape]
			f.shapeSeen[shape] = seen + 1
			ordinal = int(binary.LittleEndian.Uint16(rankTable[(block*shapeCount+shape)*2:])) + int(seen)
		}
		if ordinal >= int(d.shapeRows[shape]) {
			d.keyState.next = row
			d.lastRow = row - 1
			return out, row, false, nil
		}

		if kpLen == 4 {
			binary.LittleEndian.PutUint32(out, binary.LittleEndian.Uint32(kp))
		} else if kpLen != 0 {
			scanCopyFast(out, kp)
		}
		writeFixedUint8Fast(out[kpLen:], uint32(keyVal))
		if ksLen != 0 {
			scanCopyFast(out[kpLen+8:], ks)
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
				}
			}
			pos = keyEnd + sl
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
	d.keyState.value = keyVal - keyStep
	d.keyState.next = row
	d.lastRow = row - 1
	return out, row, true, nil
}
