package columnbatch

type scalarDictPred interface {
	match(c uint32) bool
}

type dictSinglePred struct{ code uint32 }

func (p dictSinglePred) match(c uint32) bool { return c == p.code }

type dictDualPred struct{ c0, c1 uint32 }

func (p dictDualPred) match(c uint32) bool { return c == p.c0 || c == p.c1 }

type dictRangePred struct{ lo, span uint32 }

func (p dictRangePred) match(c uint32) bool { return c-p.lo <= p.span }

type dictIn4Pred struct{ c0, c1, c2, c3 uint32 }

func (p dictIn4Pred) match(c uint32) bool {
	return c == p.c0 || c == p.c1 || c == p.c2 || c == p.c3
}

func filterDictCodeDenseScalar[P scalarDictPred](col *Column, p P, selOut []uint16) []uint16 {
	codes := col.DictCodes[:col.Rows]
	n := len(codes)
	if n == 0 {
		return selOut[:0]
	}
	dst := growScratch(selOut, n)
	pos := 0
	hasNulls := col.hasNulls
	nulls := col.Nulls
	i := 0
	for ; i+8 <= n; i += 8 {
		cw := codes[i : i+8 : i+8]
		var mask uint8
		if p.match(cw[0]) {
			mask |= 1
		}
		if p.match(cw[1]) {
			mask |= 2
		}
		if p.match(cw[2]) {
			mask |= 4
		}
		if p.match(cw[3]) {
			mask |= 8
		}
		if p.match(cw[4]) {
			mask |= 16
		}
		if p.match(cw[5]) {
			mask |= 32
		}
		if p.match(cw[6]) {
			mask |= 64
		}
		if p.match(cw[7]) {
			mask |= 128
		}
		if hasNulls {
			mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
		}
		if mask != 0 {
			pos = emitMask8U16(dst, pos, uint16(i), mask)
		}
	}
	for ; i < n; i++ {
		if p.match(codes[i]) && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterDictCodeSingleDenseScalar(code uint32, selOut []uint16) []uint16 {
	return filterDictCodeDenseScalar(col, dictSinglePred{code}, selOut)
}

func (col *Column) filterDictCodeDualDenseScalar(c0, c1 uint32, selOut []uint16) []uint16 {
	return filterDictCodeDenseScalar(col, dictDualPred{c0, c1}, selOut)
}

func (col *Column) filterDictCodeRangeDenseScalar(lo, hi uint32, selOut []uint16) []uint16 {
	return filterDictCodeDenseScalar(col, dictRangePred{lo, hi - lo}, selOut)
}

func (col *Column) filterDictCodeIn4DenseScalar(c0, c1, c2, c3 uint32, selOut []uint16) []uint16 {
	return filterDictCodeDenseScalar(col, dictIn4Pred{c0, c1, c2, c3}, selOut)
}

// sumInt64ByDictBitsetDenseScalar computes fused masked SUM and COUNT over
// dictionary codes and an accepted-code uint64 bitset without decoding strings.
func sumInt64ByDictBitsetDenseScalar(codes []uint32, vals []int64, mask []uint64) (sum int64, count int64, overflow bool) {
	n := len(codes)
	if n == 0 || len(mask) == 0 {
		return 0, 0, false
	}
	if len(vals) < n {
		return 0, 0, true
	}
	// Fast branchless chunked path when dictionary fits in one uint64 word.
	if len(mask) == 1 {
		m0 := mask[0]
		const chunk = 16384
		for start := 0; start < n; start += chunk {
			end := min(start+chunk, n)
			var s0, s1, s2, s3 int64
			var c0, c1, c2, c3 int64
			var mag uint64
			i := start
			for ; i+4 <= end; i += 4 {
				cw := codes[i : i+4 : i+4]
				vw := vals[i : i+4 : i+4]
				v0, v1, v2, v3 := vw[0], vw[1], vw[2], vw[3]
				mag |= uint64(v0^(v0>>63)) | uint64(v1^(v1>>63)) | uint64(v2^(v2>>63)) | uint64(v3^(v3>>63))
				h0 := (m0 >> (cw[0] & 63)) & 1
				h1 := (m0 >> (cw[1] & 63)) & 1
				h2 := (m0 >> (cw[2] & 63)) & 1
				h3 := (m0 >> (cw[3] & 63)) & 1
				s0 += v0 & -int64(h0)
				s1 += v1 & -int64(h1)
				s2 += v2 & -int64(h2)
				s3 += v3 & -int64(h3)
				c0 += int64(h0)
				c1 += int64(h1)
				c2 += int64(h2)
				c3 += int64(h3)
			}
			if (mag>>48) == 0 && (uint64(sum^(sum>>63))>>61) == 0 {
				chunkSum := s0 + s1 + s2 + s3
				var ov bool
				sum, ov = addInt64Checked(sum, chunkSum)
				if ov {
					return 0, count, true
				}
				count += c0 + c1 + c2 + c3
				for ; i < end; i++ {
					if (m0>>(codes[i]&63))&1 != 0 {
						sum, ov = addInt64Checked(sum, vals[i])
						if ov {
							return 0, count, true
						}
						count++
					}
				}
				continue
			}
			for j := start; j < end; j++ {
				if (m0>>(codes[j]&63))&1 != 0 {
					var ov bool
					sum, ov = addInt64Checked(sum, vals[j])
					if ov {
						return 0, count, true
					}
					count++
				}
			}
		}
		return sum, count, false
	}
	ml := uint32(len(mask) << 6)
	for i, c := range codes {
		if c >= ml || (mask[c>>6]>>(c&63))&1 == 0 {
			continue
		}
		var ov bool
		sum, ov = addInt64Checked(sum, vals[i])
		if ov {
			return 0, count, true
		}
		count++
	}
	return sum, count, false
}
