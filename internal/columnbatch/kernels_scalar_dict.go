package columnbatch

func (col *Column) filterDictCodeSingleDenseScalar(code uint32, selOut []uint16) []uint16 {
	codes := col.DictCodes[:col.Rows]
	n := len(codes)
	if n == 0 {
		return selOut[:0]
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	pos := 0
	hasNulls := col.hasNulls
	nulls := col.Nulls
	i := 0
	for ; i+8 <= n; i += 8 {
		cw := codes[i : i+8 : i+8]
		var mask uint8
		if cw[0] == code {
			mask |= 1
		}
		if cw[1] == code {
			mask |= 2
		}
		if cw[2] == code {
			mask |= 4
		}
		if cw[3] == code {
			mask |= 8
		}
		if cw[4] == code {
			mask |= 16
		}
		if cw[5] == code {
			mask |= 32
		}
		if cw[6] == code {
			mask |= 64
		}
		if cw[7] == code {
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
		if codes[i] == code && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterDictCodeDualDenseScalar(c0, c1 uint32, selOut []uint16) []uint16 {
	codes := col.DictCodes[:col.Rows]
	n := len(codes)
	if n == 0 {
		return selOut[:0]
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	pos := 0
	hasNulls := col.hasNulls
	nulls := col.Nulls
	i := 0
	for ; i+8 <= n; i += 8 {
		cw := codes[i : i+8 : i+8]
		var mask uint8
		if cw[0] == c0 || cw[0] == c1 {
			mask |= 1
		}
		if cw[1] == c0 || cw[1] == c1 {
			mask |= 2
		}
		if cw[2] == c0 || cw[2] == c1 {
			mask |= 4
		}
		if cw[3] == c0 || cw[3] == c1 {
			mask |= 8
		}
		if cw[4] == c0 || cw[4] == c1 {
			mask |= 16
		}
		if cw[5] == c0 || cw[5] == c1 {
			mask |= 32
		}
		if cw[6] == c0 || cw[6] == c1 {
			mask |= 64
		}
		if cw[7] == c0 || cw[7] == c1 {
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
		c := codes[i]
		if (c == c0 || c == c1) && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterDictCodeRangeDenseScalar(lo, hi uint32, selOut []uint16) []uint16 {
	codes := col.DictCodes[:col.Rows]
	n := len(codes)
	if n == 0 {
		return selOut[:0]
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	pos := 0
	span := hi - lo
	hasNulls := col.hasNulls
	nulls := col.Nulls
	i := 0
	for ; i+8 <= n; i += 8 {
		cw := codes[i : i+8 : i+8]
		var mask uint8
		if cw[0]-lo <= span {
			mask |= 1
		}
		if cw[1]-lo <= span {
			mask |= 2
		}
		if cw[2]-lo <= span {
			mask |= 4
		}
		if cw[3]-lo <= span {
			mask |= 8
		}
		if cw[4]-lo <= span {
			mask |= 16
		}
		if cw[5]-lo <= span {
			mask |= 32
		}
		if cw[6]-lo <= span {
			mask |= 64
		}
		if cw[7]-lo <= span {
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
		if codes[i]-lo <= span && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
}

func (col *Column) filterDictCodeIn4DenseScalar(c0, c1, c2, c3 uint32, selOut []uint16) []uint16 {
	codes := col.DictCodes[:col.Rows]
	n := len(codes)
	if n == 0 {
		return selOut[:0]
	}
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	pos := 0
	hasNulls := col.hasNulls
	nulls := col.Nulls
	i := 0
	for ; i+8 <= n; i += 8 {
		cw := codes[i : i+8 : i+8]
		var mask uint8
		if v := cw[0]; v == c0 || v == c1 || v == c2 || v == c3 {
			mask |= 1
		}
		if v := cw[1]; v == c0 || v == c1 || v == c2 || v == c3 {
			mask |= 2
		}
		if v := cw[2]; v == c0 || v == c1 || v == c2 || v == c3 {
			mask |= 4
		}
		if v := cw[3]; v == c0 || v == c1 || v == c2 || v == c3 {
			mask |= 8
		}
		if v := cw[4]; v == c0 || v == c1 || v == c2 || v == c3 {
			mask |= 16
		}
		if v := cw[5]; v == c0 || v == c1 || v == c2 || v == c3 {
			mask |= 32
		}
		if v := cw[6]; v == c0 || v == c1 || v == c2 || v == c3 {
			mask |= 64
		}
		if v := cw[7]; v == c0 || v == c1 || v == c2 || v == c3 {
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
		v := codes[i]
		if (v == c0 || v == c1 || v == c2 || v == c3) && (!hasNulls || (nulls[i>>6]>>(uint(i)&63))&1 == 0) {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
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
