package storeio

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// BitWeavingOp identifies a predicate evaluated vertically in BitWeaving/V.
type BitWeavingOp uint8

const (
	BitWeavingEq BitWeavingOp = iota
	BitWeavingNe
	BitWeavingLt
	BitWeavingLe
	BitWeavingGt
	BitWeavingGe
	BitWeavingBetween
)

// BitWeavingStats records vertical scan telemetry proving early-stop savings.
type BitWeavingStats struct {
	BitsRead       uint64
	WordsEvaluated uint64
}

// AvgBitsPerRow returns the average number of bit-slices read per 64-row word.
func (s BitWeavingStats) AvgBitsPerRow() float64 {
	if s.WordsEvaluated == 0 {
		return 0
	}
	return float64(s.BitsRead) / float64(s.WordsEvaluated)
}

func (v *BitWeavingView) prepareOrderedBounds(op BitWeavingOp, loU, hiU uint64) (
	normOp BitWeavingOp, loOff, hiOff uint64, all, none bool,
) {
	colLo := v.base
	colHi := uint64(math.MaxUint64)
	if maxOff := bwvMask(v.bitWidth); maxOff <= math.MaxUint64-colLo {
		colHi = colLo + maxOff
	}
	switch op {
	case BitWeavingEq:
		if loU < colLo || loU > colHi {
			return op, 0, 0, false, true
		}
		if v.bitWidth == 0 {
			return op, 0, 0, true, false
		}
		return BitWeavingEq, loU - colLo, loU - colLo, false, false
	case BitWeavingNe:
		if loU < colLo || loU > colHi {
			return op, 0, 0, true, false
		}
		if v.bitWidth == 0 {
			return op, 0, 0, false, true
		}
		return BitWeavingNe, loU - colLo, loU - colLo, false, false
	case BitWeavingLt:
		if loU <= colLo {
			return op, 0, 0, false, true
		}
		if loU > colHi {
			return op, 0, 0, true, false
		}
		return BitWeavingLt, loU - colLo, 0, false, false
	case BitWeavingLe:
		if loU < colLo {
			return op, 0, 0, false, true
		}
		if loU >= colHi {
			return op, 0, 0, true, false
		}
		return BitWeavingLe, loU - colLo, 0, false, false
	case BitWeavingGt:
		if loU >= colHi {
			return op, 0, 0, false, true
		}
		if loU < colLo {
			return op, 0, 0, true, false
		}
		return BitWeavingGt, loU - colLo, 0, false, false
	case BitWeavingGe:
		if loU > colHi {
			return op, 0, 0, false, true
		}
		if loU <= colLo {
			return op, 0, 0, true, false
		}
		return BitWeavingGe, loU - colLo, 0, false, false
	case BitWeavingBetween:
		if loU > hiU || hiU < colLo || loU > colHi {
			return op, 0, 0, false, true
		}
		cLo := max(loU, colLo)
		cHi := min(hiU, colHi)
		if cLo == colLo && cHi == colHi {
			return op, 0, 0, true, false
		}
		if cLo == cHi {
			return BitWeavingEq, cLo - colLo, cLo - colLo, false, false
		}
		return BitWeavingBetween, cLo - colLo, cHi - colLo, false, false
	default:
		return op, 0, 0, false, true
	}
}

// evalWord executes the MSB-first early-stop BitWeaving/V kernel for one
// 64-row word and returns the exact matching 64-bit mask plus slices read.
func (v *BitWeavingView) evalWord(
	groupBaseWord, gw, localWord int,
	valid uint64,
	op BitWeavingOp,
	loOff, hiOff uint64,
) (mask uint64, readBits uint64) {
	if valid == 0 {
		return 0, 0
	}
	bw := int(v.bitWidth)
	switch op {
	case BitWeavingEq:
		eq := valid
		for s := range bw {
			col := v.sliceWord(groupBaseWord, gw, s, localWord)
			readBits++
			if (loOff>>uint(bw-1-s))&1 != 0 {
				eq &= col
			} else {
				eq &^= col
			}
			if eq == 0 {
				return 0, readBits
			}
		}
		return eq, readBits

	case BitWeavingNe:
		eq := valid
		for s := range bw {
			col := v.sliceWord(groupBaseWord, gw, s, localWord)
			readBits++
			if (loOff>>uint(bw-1-s))&1 != 0 {
				eq &= col
			} else {
				eq &^= col
			}
			if eq == 0 {
				return valid, readBits
			}
		}
		return valid &^ eq, readBits

	case BitWeavingLt:
		eq := valid
		var lt uint64
		for s := range bw {
			col := v.sliceWord(groupBaseWord, gw, s, localWord)
			readBits++
			if (loOff>>uint(bw-1-s))&1 != 0 {
				lt |= eq &^ col
				eq &= col
			} else {
				eq &^= col
			}
			if eq == 0 {
				return lt, readBits
			}
		}
		return lt, readBits

	case BitWeavingLe:
		eq := valid
		var lt uint64
		for s := range bw {
			col := v.sliceWord(groupBaseWord, gw, s, localWord)
			readBits++
			if (loOff>>uint(bw-1-s))&1 != 0 {
				lt |= eq &^ col
				eq &= col
			} else {
				eq &^= col
			}
			if eq == 0 {
				return lt, readBits
			}
		}
		return lt | eq, readBits

	case BitWeavingGt:
		eq := valid
		var gt uint64
		for s := range bw {
			col := v.sliceWord(groupBaseWord, gw, s, localWord)
			readBits++
			if (loOff>>uint(bw-1-s))&1 != 0 {
				eq &= col
			} else {
				gt |= eq & col
				eq &^= col
			}
			if eq == 0 {
				return gt, readBits
			}
		}
		return gt, readBits

	case BitWeavingGe:
		eq := valid
		var gt uint64
		for s := range bw {
			col := v.sliceWord(groupBaseWord, gw, s, localWord)
			readBits++
			if (loOff>>uint(bw-1-s))&1 != 0 {
				eq &= col
			} else {
				gt |= eq & col
				eq &^= col
			}
			if eq == 0 {
				return gt, readBits
			}
		}
		return gt | eq, readBits

	case BitWeavingBetween:
		alive := valid
		eqLo := valid
		eqHi := valid
		for s := range bw {
			col := v.sliceWord(groupBaseWord, gw, s, localWord)
			readBits++
			shift := uint(bw - 1 - s)
			if (loOff>>shift)&1 != 0 {
				alive &^= eqLo &^ col
				eqLo &= col
			} else {
				eqLo &^= col
			}
			if (hiOff>>shift)&1 != 0 {
				eqHi &= col
			} else {
				alive &^= eqHi & col
				eqHi &^= col
			}
			if alive == 0 {
				return 0, readBits
			}
			eqLo &= alive
			eqHi &= alive
			if (eqLo | eqHi) == 0 {
				return alive, readBits
			}
		}
		return alive, readBits

	default:
		return 0, 0
	}
}

// evalGroup16 evaluates a full non-null 16-word (1,024-row) group slice-by-slice
// so every bit-slice is read sequentially (128 B = 1 cache line on Apple Silicon)
// with per-word early exit and exact BitsRead telemetry.
func (v *BitWeavingView) evalGroup16(
	groupBaseWord int,
	op BitWeavingOp,
	loOff, hiOff uint64,
	out *[bwvGroupWords]uint64,
) uint64 {
	const gw = bwvGroupWords
	const stride = gw * 8
	const allOnes = ^uint64(0)
	bw := int(v.bitWidth)
	grp := v.slices[groupBaseWord*bw*8 : (groupBaseWord+gw)*bw*8]
	var bitsRead uint64
	active := uint16(0xffff)

	switch op {
	case BitWeavingEq:
		var eq [gw]uint64
		for i := range eq {
			eq[i] = allOnes
		}
		for s := range bw {
			if active == 0 {
				break
			}
			row := grp[s*stride : s*stride+stride]
			bitSet := (loOff>>uint(bw-1-s))&1 != 0
			if active == 0xffff {
				bitsRead += gw
				if bitSet {
					for lw := range gw {
						e := eq[lw] & binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
					}
				} else {
					for lw := range gw {
						e := eq[lw] &^ binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
					}
				}
			} else {
				bitsRead += uint64(bits.OnesCount16(active))
				m := active
				if bitSet {
					for m != 0 {
						lw := bits.TrailingZeros16(m)
						e := eq[lw] & binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
						m &= m - 1
					}
				} else {
					for m != 0 {
						lw := bits.TrailingZeros16(m)
						e := eq[lw] &^ binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
						m &= m - 1
					}
				}
			}
		}
		*out = eq
		return bitsRead

	case BitWeavingNe:
		var eq [gw]uint64
		for i := range eq {
			eq[i] = allOnes
		}
		for s := range bw {
			if active == 0 {
				break
			}
			row := grp[s*stride : s*stride+stride]
			bitSet := (loOff>>uint(bw-1-s))&1 != 0
			if active == 0xffff {
				bitsRead += gw
				if bitSet {
					for lw := range gw {
						e := eq[lw] & binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
					}
				} else {
					for lw := range gw {
						e := eq[lw] &^ binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
					}
				}
			} else {
				bitsRead += uint64(bits.OnesCount16(active))
				m := active
				if bitSet {
					for m != 0 {
						lw := bits.TrailingZeros16(m)
						e := eq[lw] & binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
						m &= m - 1
					}
				} else {
					for m != 0 {
						lw := bits.TrailingZeros16(m)
						e := eq[lw] &^ binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
						m &= m - 1
					}
				}
			}
		}
		for lw := range gw {
			out[lw] = ^eq[lw]
		}
		return bitsRead

	case BitWeavingLt, BitWeavingLe:
		var eq, lt [gw]uint64
		for i := range eq {
			eq[i] = allOnes
		}
		for s := range bw {
			if active == 0 {
				break
			}
			row := grp[s*stride : s*stride+stride]
			bitSet := (loOff>>uint(bw-1-s))&1 != 0
			if active == 0xffff {
				bitsRead += gw
				if bitSet {
					for lw := range gw {
						col := binary.LittleEndian.Uint64(row[lw*8:])
						e := eq[lw]
						lt[lw] |= e &^ col
						e &= col
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
					}
				} else {
					for lw := range gw {
						e := eq[lw] &^ binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
					}
				}
			} else {
				bitsRead += uint64(bits.OnesCount16(active))
				m := active
				if bitSet {
					for m != 0 {
						lw := bits.TrailingZeros16(m)
						col := binary.LittleEndian.Uint64(row[lw*8:])
						e := eq[lw]
						lt[lw] |= e &^ col
						e &= col
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
						m &= m - 1
					}
				} else {
					for m != 0 {
						lw := bits.TrailingZeros16(m)
						e := eq[lw] &^ binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
						m &= m - 1
					}
				}
			}
		}
		if op == BitWeavingLe {
			for lw := range gw {
				out[lw] = lt[lw] | eq[lw]
			}
		} else {
			*out = lt
		}
		return bitsRead

	case BitWeavingGt, BitWeavingGe:
		var eq, gt [gw]uint64
		for i := range eq {
			eq[i] = allOnes
		}
		for s := range bw {
			if active == 0 {
				break
			}
			row := grp[s*stride : s*stride+stride]
			bitSet := (loOff>>uint(bw-1-s))&1 != 0
			if active == 0xffff {
				bitsRead += gw
				if bitSet {
					for lw := range gw {
						e := eq[lw] & binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
					}
				} else {
					for lw := range gw {
						col := binary.LittleEndian.Uint64(row[lw*8:])
						e := eq[lw]
						gt[lw] |= e & col
						e &^= col
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
					}
				}
			} else {
				bitsRead += uint64(bits.OnesCount16(active))
				m := active
				if bitSet {
					for m != 0 {
						lw := bits.TrailingZeros16(m)
						e := eq[lw] & binary.LittleEndian.Uint64(row[lw*8:])
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
						m &= m - 1
					}
				} else {
					for m != 0 {
						lw := bits.TrailingZeros16(m)
						col := binary.LittleEndian.Uint64(row[lw*8:])
						e := eq[lw]
						gt[lw] |= e & col
						e &^= col
						eq[lw] = e
						if e == 0 {
							active &^= uint16(1) << uint(lw)
						}
						m &= m - 1
					}
				}
			}
		}
		if op == BitWeavingGe {
			for lw := range gw {
				out[lw] = gt[lw] | eq[lw]
			}
		} else {
			*out = gt
		}
		return bitsRead

	case BitWeavingBetween:
		var alive, eqLo, eqHi [gw]uint64
		for i := range alive {
			alive[i] = allOnes
			eqLo[i] = allOnes
			eqHi[i] = allOnes
		}
		for s := range bw {
			if active == 0 {
				break
			}
			row := grp[s*stride : s*stride+stride]
			shift := uint(bw - 1 - s)
			loSet := (loOff>>shift)&1 != 0
			hiSet := (hiOff>>shift)&1 != 0
			if active == 0xffff {
				bitsRead += gw
				for lw := range gw {
					col := binary.LittleEndian.Uint64(row[lw*8:])
					al := alive[lw]
					el := eqLo[lw]
					eh := eqHi[lw]
					if loSet {
						al &^= el &^ col
						el &= col
					} else {
						el &^= col
					}
					if hiSet {
						eh &= col
					} else {
						al &^= eh & col
						eh &^= col
					}
					el &= al
					eh &= al
					alive[lw] = al
					eqLo[lw] = el
					eqHi[lw] = eh
					if al == 0 || (el|eh) == 0 {
						active &^= uint16(1) << uint(lw)
					}
				}
			} else {
				bitsRead += uint64(bits.OnesCount16(active))
				m := active
				for m != 0 {
					lw := bits.TrailingZeros16(m)
					col := binary.LittleEndian.Uint64(row[lw*8:])
					al := alive[lw]
					el := eqLo[lw]
					eh := eqHi[lw]
					if loSet {
						al &^= el &^ col
						el &= col
					} else {
						el &^= col
					}
					if hiSet {
						eh &= col
					} else {
						al &^= eh & col
						eh &^= col
					}
					el &= al
					eh &= al
					alive[lw] = al
					eqLo[lw] = el
					eqHi[lw] = eh
					if al == 0 || (el|eh) == 0 {
						active &^= uint16(1) << uint(lw)
					}
					m &= m - 1
				}
			}
		}
		*out = alive
		return bitsRead

	default:
		clear(out[:])
		return 0
	}
}

func (v *BitWeavingView) scanBitmap(dst []uint64, op BitWeavingOp, loU, hiU uint64, stats *BitWeavingStats) ([]uint64, error) {
	if cap(dst) < v.numWords {
		dst = make([]uint64, v.numWords)
	} else {
		dst = dst[:v.numWords]
	}
	if stats != nil {
		*stats = BitWeavingStats{}
	}
	if v.rows == 0 {
		return dst, nil
	}
	normOp, loOff, hiOff, all, none := v.prepareOrderedBounds(op, loU, hiU)
	if none {
		clear(dst)
		return dst, nil
	}
	if all {
		for w := range v.numWords {
			dst[w] = v.validWord(w)
		}
		return dst, nil
	}
	var bitsRead uint64
	hasTail := (v.rows & 63) != 0
	for g := range v.numGroups {
		gBase := g * bwvGroupWords
		gw := bwvGroupWordCount(v.numWords, g)
		if !v.hasNulls && gw == bwvGroupWords && (g < v.numGroups-1 || !hasTail) {
			bitsRead += v.evalGroup16(gBase, normOp, loOff, hiOff, (*[bwvGroupWords]uint64)(dst[gBase:gBase+bwvGroupWords]))
			continue
		}
		for lw := range gw {
			w := gBase + lw
			m, rb := v.evalWord(gBase, gw, lw, v.validWord(w), normOp, loOff, hiOff)
			dst[w] = m
			bitsRead += rb
		}
	}
	if stats != nil {
		stats.BitsRead = bitsRead
		stats.WordsEvaluated = uint64(v.numWords)
	}
	return dst, nil
}

func (v *BitWeavingView) scanCount(op BitWeavingOp, loU, hiU uint64, stats *BitWeavingStats) (int, error) {
	if stats != nil {
		*stats = BitWeavingStats{}
	}
	if v.rows == 0 {
		return 0, nil
	}
	normOp, loOff, hiOff, all, none := v.prepareOrderedBounds(op, loU, hiU)
	if none {
		return 0, nil
	}
	if all {
		total := 0
		for w := range v.numWords {
			total += bits.OnesCount64(v.validWord(w))
		}
		return total, nil
	}
	total := 0
	var bitsRead uint64
	hasTail := (v.rows & 63) != 0
	var grpOut [bwvGroupWords]uint64
	for g := range v.numGroups {
		gBase := g * bwvGroupWords
		gw := bwvGroupWordCount(v.numWords, g)
		if !v.hasNulls && gw == bwvGroupWords && (g < v.numGroups-1 || !hasTail) {
			bitsRead += v.evalGroup16(gBase, normOp, loOff, hiOff, &grpOut)
			for _, m := range grpOut {
				total += bits.OnesCount64(m)
			}
			continue
		}
		for lw := range gw {
			w := gBase + lw
			m, rb := v.evalWord(gBase, gw, lw, v.validWord(w), normOp, loOff, hiOff)
			total += bits.OnesCount64(m)
			bitsRead += rb
		}
	}
	if stats != nil {
		stats.BitsRead = bitsRead
		stats.WordsEvaluated = uint64(v.numWords)
	}
	return total, nil
}

func (v *BitWeavingView) scanSel(dst []uint32, op BitWeavingOp, loU, hiU uint64, stats *BitWeavingStats) ([]uint32, error) {
	if stats != nil {
		*stats = BitWeavingStats{}
	}
	if v.rows == 0 {
		return dst, nil
	}
	normOp, loOff, hiOff, all, none := v.prepareOrderedBounds(op, loU, hiU)
	if none {
		return dst, nil
	}
	if all {
		for w := range v.numWords {
			m := v.validWord(w)
			baseRow := uint32(w * 64)
			for m != 0 {
				tz := bits.TrailingZeros64(m)
				dst = append(dst, baseRow+uint32(tz))
				m &= m - 1
			}
		}
		return dst, nil
	}
	var bitsRead uint64
	hasTail := (v.rows & 63) != 0
	var grpOut [bwvGroupWords]uint64
	for g := range v.numGroups {
		gBase := g * bwvGroupWords
		gw := bwvGroupWordCount(v.numWords, g)
		if !v.hasNulls && gw == bwvGroupWords && (g < v.numGroups-1 || !hasTail) {
			bitsRead += v.evalGroup16(gBase, normOp, loOff, hiOff, &grpOut)
			for lw, m := range grpOut {
				baseRow := uint32((gBase + lw) * 64)
				for m != 0 {
					tz := bits.TrailingZeros64(m)
					dst = append(dst, baseRow+uint32(tz))
					m &= m - 1
				}
			}
			continue
		}
		for lw := range gw {
			w := gBase + lw
			m, rb := v.evalWord(gBase, gw, lw, v.validWord(w), normOp, loOff, hiOff)
			bitsRead += rb
			baseRow := uint32(w * 64)
			for m != 0 {
				tz := bits.TrailingZeros64(m)
				dst = append(dst, baseRow+uint32(tz))
				m &= m - 1
			}
		}
	}
	if stats != nil {
		stats.BitsRead = bitsRead
		stats.WordsEvaluated = uint64(v.numWords)
	}
	return dst, nil
}

// FilterUint64BitmapInto evaluates an unsigned predicate into a 64-row word bitmap.
func (v *BitWeavingView) FilterUint64BitmapInto(dst []uint64, op BitWeavingOp, lo, hi uint64, stats *BitWeavingStats) ([]uint64, error) {
	if v == nil || v.isSigned {
		return nil, ErrBitWeavingCorrupt
	}
	return v.scanBitmap(dst, op, lo, hi, stats)
}

// FilterInt64BitmapInto evaluates a signed predicate into a 64-row word bitmap.
func (v *BitWeavingView) FilterInt64BitmapInto(dst []uint64, op BitWeavingOp, lo, hi int64, stats *BitWeavingStats) ([]uint64, error) {
	if v == nil || !v.isSigned {
		return nil, ErrBitWeavingCorrupt
	}
	return v.scanBitmap(dst, op, bwvInt64ToOrdered(lo), bwvInt64ToOrdered(hi), stats)
}

// CountUint64 counts rows matching an unsigned predicate with zero materialization.
func (v *BitWeavingView) CountUint64(op BitWeavingOp, lo, hi uint64, stats *BitWeavingStats) (int, error) {
	if v == nil || v.isSigned {
		return 0, ErrBitWeavingCorrupt
	}
	return v.scanCount(op, lo, hi, stats)
}

// CountInt64 counts rows matching a signed predicate with zero materialization.
func (v *BitWeavingView) CountInt64(op BitWeavingOp, lo, hi int64, stats *BitWeavingStats) (int, error) {
	if v == nil || !v.isSigned {
		return 0, ErrBitWeavingCorrupt
	}
	return v.scanCount(op, bwvInt64ToOrdered(lo), bwvInt64ToOrdered(hi), stats)
}

// FilterUint64Into appends matching row IDs for an unsigned predicate to dst.
func (v *BitWeavingView) FilterUint64Into(dst []uint32, op BitWeavingOp, lo, hi uint64, stats *BitWeavingStats) ([]uint32, error) {
	if v == nil || v.isSigned {
		return nil, ErrBitWeavingCorrupt
	}
	return v.scanSel(dst, op, lo, hi, stats)
}

// FilterInt64Into appends matching row IDs for a signed predicate to dst.
func (v *BitWeavingView) FilterInt64Into(dst []uint32, op BitWeavingOp, lo, hi int64, stats *BitWeavingStats) ([]uint32, error) {
	if v == nil || !v.isSigned {
		return nil, ErrBitWeavingCorrupt
	}
	return v.scanSel(dst, op, bwvInt64ToOrdered(lo), bwvInt64ToOrdered(hi), stats)
}
