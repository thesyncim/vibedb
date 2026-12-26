package columnbatch

import (
	"encoding/binary"
	"math"
	"math/bits"
)

func addInt64Checked(a, b int64) (int64, bool) {
	sum := a + b
	// Signed overflow occurs iff a and b have the same sign and sum has the opposite sign.
	if ((a ^ sum) & (b ^ sum)) < 0 {
		return 0, true
	}
	return sum, false
}

func filterInt64DenseScalar(op CompareOp, col *Column, target int64, selOut []uint16) []uint16 {
	out := selOut[:0]
	vals := col.I64[:col.Rows]
	if !col.hasNulls {
		switch op {
		case OpEQ:
			for i, v := range vals {
				if v == target {
					out = append(out, uint16(i))
				}
			}
		case OpNE:
			for i, v := range vals {
				if v != target {
					out = append(out, uint16(i))
				}
			}
		case OpLT:
			for i, v := range vals {
				if v < target {
					out = append(out, uint16(i))
				}
			}
		case OpLE:
			for i, v := range vals {
				if v <= target {
					out = append(out, uint16(i))
				}
			}
		case OpGT:
			for i, v := range vals {
				if v > target {
					out = append(out, uint16(i))
				}
			}
		case OpGE:
			for i, v := range vals {
				if v >= target {
					out = append(out, uint16(i))
				}
			}
		}
		return out
	}

	nulls := col.Nulls
	switch op {
	case OpEQ:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v == target {
				out = append(out, uint16(i))
			}
		}
	case OpNE:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v != target {
				out = append(out, uint16(i))
			}
		}
	case OpLT:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v < target {
				out = append(out, uint16(i))
			}
		}
	case OpLE:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v <= target {
				out = append(out, uint16(i))
			}
		}
	case OpGT:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v > target {
				out = append(out, uint16(i))
			}
		}
	case OpGE:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v >= target {
				out = append(out, uint16(i))
			}
		}
	}
	return out
}

func filterInt64SelScalar(op CompareOp, col *Column, target int64, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	vals := col.I64
	if !col.hasNulls {
		switch op {
		case OpEQ:
			for _, r := range selIn {
				if vals[r] == target {
					out = append(out, r)
				}
			}
		case OpNE:
			for _, r := range selIn {
				if vals[r] != target {
					out = append(out, r)
				}
			}
		case OpLT:
			for _, r := range selIn {
				if vals[r] < target {
					out = append(out, r)
				}
			}
		case OpLE:
			for _, r := range selIn {
				if vals[r] <= target {
					out = append(out, r)
				}
			}
		case OpGT:
			for _, r := range selIn {
				if vals[r] > target {
					out = append(out, r)
				}
			}
		case OpGE:
			for _, r := range selIn {
				if vals[r] >= target {
					out = append(out, r)
				}
			}
		}
		return out
	}

	nulls := col.Nulls
	switch op {
	case OpEQ:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] == target {
				out = append(out, r)
			}
		}
	case OpNE:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] != target {
				out = append(out, r)
			}
		}
	case OpLT:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] < target {
				out = append(out, r)
			}
		}
	case OpLE:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] <= target {
				out = append(out, r)
			}
		}
	case OpGT:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] > target {
				out = append(out, r)
			}
		}
	case OpGE:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] >= target {
				out = append(out, r)
			}
		}
	}
	return out
}

func filterFloat64DenseScalar(op CompareOp, col *Column, target float64, selOut []uint16) []uint16 {
	out := selOut[:0]
	vals := col.F64[:col.Rows]
	if !col.hasNulls {
		switch op {
		case OpEQ:
			for i, v := range vals {
				if v == target {
					out = append(out, uint16(i))
				}
			}
		case OpNE:
			for i, v := range vals {
				if v != target {
					out = append(out, uint16(i))
				}
			}
		case OpLT:
			for i, v := range vals {
				if v < target {
					out = append(out, uint16(i))
				}
			}
		case OpLE:
			for i, v := range vals {
				if v <= target {
					out = append(out, uint16(i))
				}
			}
		case OpGT:
			for i, v := range vals {
				if v > target {
					out = append(out, uint16(i))
				}
			}
		case OpGE:
			for i, v := range vals {
				if v >= target {
					out = append(out, uint16(i))
				}
			}
		}
		return out
	}

	nulls := col.Nulls
	switch op {
	case OpEQ:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v == target {
				out = append(out, uint16(i))
			}
		}
	case OpNE:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v != target {
				out = append(out, uint16(i))
			}
		}
	case OpLT:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v < target {
				out = append(out, uint16(i))
			}
		}
	case OpLE:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v <= target {
				out = append(out, uint16(i))
			}
		}
	case OpGT:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v > target {
				out = append(out, uint16(i))
			}
		}
	case OpGE:
		for i, v := range vals {
			if (nulls[i>>6]>>(uint(i)&63))&1 == 0 && v >= target {
				out = append(out, uint16(i))
			}
		}
	}
	return out
}

func filterFloat64SelScalar(op CompareOp, col *Column, target float64, selIn, selOut []uint16) []uint16 {
	out := selOut[:0]
	vals := col.F64
	if !col.hasNulls {
		switch op {
		case OpEQ:
			for _, r := range selIn {
				if vals[r] == target {
					out = append(out, r)
				}
			}
		case OpNE:
			for _, r := range selIn {
				if vals[r] != target {
					out = append(out, r)
				}
			}
		case OpLT:
			for _, r := range selIn {
				if vals[r] < target {
					out = append(out, r)
				}
			}
		case OpLE:
			for _, r := range selIn {
				if vals[r] <= target {
					out = append(out, r)
				}
			}
		case OpGT:
			for _, r := range selIn {
				if vals[r] > target {
					out = append(out, r)
				}
			}
		case OpGE:
			for _, r := range selIn {
				if vals[r] >= target {
					out = append(out, r)
				}
			}
		}
		return out
	}

	nulls := col.Nulls
	switch op {
	case OpEQ:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] == target {
				out = append(out, r)
			}
		}
	case OpNE:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] != target {
				out = append(out, r)
			}
		}
	case OpLT:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] < target {
				out = append(out, r)
			}
		}
	case OpLE:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] <= target {
				out = append(out, r)
			}
		}
	case OpGT:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] > target {
				out = append(out, r)
			}
		}
	case OpGE:
		for _, r := range selIn {
			if (nulls[r>>6]>>(uint(r)&63))&1 == 0 && vals[r] >= target {
				out = append(out, r)
			}
		}
	}
	return out
}

func sumInt64DenseScalar(col *Column) (sum int64, count int64, overflow bool) {
	vals := col.I64[:col.Rows]
	if !col.hasNulls {
		for _, v := range vals {
			var ov bool
			sum, ov = addInt64Checked(sum, v)
			if ov {
				return 0, count, true
			}
			count++
		}
		return sum, count, false
	}
	nulls := col.Nulls
	for i, v := range vals {
		if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		var ov bool
		sum, ov = addInt64Checked(sum, v)
		if ov {
			return 0, count, true
		}
		count++
	}
	return sum, count, false
}

func sumInt64SelScalar(col *Column, sel []uint16) (sum int64, count int64, overflow bool) {
	vals := col.I64
	if !col.hasNulls {
		for _, r := range sel {
			var ov bool
			sum, ov = addInt64Checked(sum, vals[r])
			if ov {
				return 0, count, true
			}
			count++
		}
		return sum, count, false
	}
	nulls := col.Nulls
	for _, r := range sel {
		if (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
			continue
		}
		var ov bool
		sum, ov = addInt64Checked(sum, vals[r])
		if ov {
			return 0, count, true
		}
		count++
	}
	return sum, count, false
}

func minMaxInt64DenseScalar(col *Column) (minVal, maxVal int64, count int64) {
	vals := col.I64[:col.Rows]
	if !col.hasNulls {
		if len(vals) == 0 {
			return 0, 0, 0
		}
		minVal = vals[0]
		maxVal = vals[0]
		for _, v := range vals[1:] {
			if v < minVal {
				minVal = v
			}
			if v > maxVal {
				maxVal = v
			}
		}
		return minVal, maxVal, int64(len(vals))
	}
	nulls := col.Nulls
	minVal = math.MaxInt64
	maxVal = math.MinInt64
	for i, v := range vals {
		if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
		count++
	}
	if count == 0 {
		return 0, 0, 0
	}
	return minVal, maxVal, count
}

func minMaxInt64SelScalar(col *Column, sel []uint16) (minVal, maxVal int64, count int64) {
	vals := col.I64
	minVal = math.MaxInt64
	maxVal = math.MinInt64
	if !col.hasNulls {
		for _, r := range sel {
			v := vals[r]
			if v < minVal {
				minVal = v
			}
			if v > maxVal {
				maxVal = v
			}
			count++
		}
		if count == 0 {
			return 0, 0, 0
		}
		return minVal, maxVal, count
	}
	nulls := col.Nulls
	for _, r := range sel {
		if (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
			continue
		}
		v := vals[r]
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
		count++
	}
	if count == 0 {
		return 0, 0, 0
	}
	return minVal, maxVal, count
}

func sumFloat64DenseScalar(col *Column) (sum float64, count int64) {
	vals := col.F64[:col.Rows]
	if !col.hasNulls {
		for _, v := range vals {
			sum += v
		}
		return sum, int64(len(vals))
	}
	nulls := col.Nulls
	for i, v := range vals {
		if (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		sum += v
		count++
	}
	return sum, count
}

func sumFloat64SelScalar(col *Column, sel []uint16) (sum float64, count int64) {
	vals := col.F64
	if !col.hasNulls {
		for _, r := range sel {
			sum += vals[r]
		}
		return sum, int64(len(sel))
	}
	nulls := col.Nulls
	for _, r := range sel {
		if (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
			continue
		}
		sum += vals[r]
		count++
	}
	return sum, count
}

func hashInt64DenseScalar(vals []int64, hashesOut []uint64) {
	for i, v := range vals {
		hashesOut[i] = mixHash64(hashesOut[i], uint64(v))
	}
}

func fillSeqUint16Scalar(n int, selOut []uint16) []uint16 {
	var dst []uint16
	if cap(selOut) >= n {
		dst = selOut[:n]
	} else {
		dst = make([]uint16, n)
	}
	for i := 0; i < n; i++ {
		dst[i] = uint16(i)
	}
	return dst
}

func filterBitsetDenseScalar(words []uint64, rows int, invertBits bool, selOut []uint16) []uint16 {
	if rows == 0 {
		return selOut[:0]
	}
	var dst []uint16
	if cap(selOut) >= rows {
		dst = selOut[:rows]
	} else {
		dst = make([]uint16, rows)
	}
	pos := 0
	fullWords := rows >> 6
	for w := 0; w < fullWords; w++ {
		word := words[w]
		if invertBits {
			word = ^word
		}
		if word == 0 {
			continue
		}
		base := uint16(w << 6)
		if word == ^uint64(0) {
			d := dst[pos : pos+64 : pos+64]
			for k := uint16(0); k < 64; k++ {
				d[k] = base + k
			}
			pos += 64
			continue
		}
		for word != 0 {
			tz := uint16(bits.TrailingZeros64(word))
			dst[pos] = base + tz
			pos++
			word &= word - 1
		}
	}
	if rem := rows & 63; rem != 0 {
		word := words[fullWords]
		if invertBits {
			word = ^word
		}
		word &= (uint64(1) << uint(rem)) - 1
		base := uint16(fullWords << 6)
		for word != 0 {
			tz := uint16(bits.TrailingZeros64(word))
			dst[pos] = base + tz
			pos++
			word &= word - 1
		}
	}
	return dst[:pos]
}

func emitMask8U16(dst []uint16, pos int, base uint16, mask uint8) int {
	if mask == 0xFF {
		d := dst[pos : pos+8 : pos+8]
		d[0] = base
		d[1] = base + 1
		d[2] = base + 2
		d[3] = base + 3
		d[4] = base + 4
		d[5] = base + 5
		d[6] = base + 6
		d[7] = base + 7
		return pos + 8
	}
	for mask != 0 {
		tz := uint16(bits.TrailingZeros8(mask))
		dst[pos] = base + tz
		pos++
		mask &= mask - 1
	}
	return pos
}

func filterDictCodeSingleDenseScalar(col *Column, code uint32, selOut []uint16) []uint16 {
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

func filterDictCodeDualDenseScalar(col *Column, c0, c1 uint32, selOut []uint16) []uint16 {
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

func filterDictCodeRangeDenseScalar(col *Column, lo, hi uint32, selOut []uint16) []uint16 {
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

func filterDictCodeIn4DenseScalar(col *Column, c0, c1, c2, c3 uint32, selOut []uint16) []uint16 {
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
	// Fast branchless path when dictionary fits in one uint64 word and values cannot overflow.
	if len(mask) == 1 && n <= 16384 {
		m0 := mask[0]
		var s0, s1, s2, s3 int64
		var c0, c1, c2, c3 int64
		var mag uint64
		i := 0
		for ; i+4 <= n; i += 4 {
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
		if (mag >> 48) == 0 {
			sum = s0 + s1 + s2 + s3
			count = c0 + c1 + c2 + c3
			for ; i < n; i++ {
				if (m0>>(codes[i]&63))&1 != 0 {
					var ov bool
					sum, ov = addInt64Checked(sum, vals[i])
					if ov {
						return 0, count, true
					}
					count++
				}
			}
			return sum, count, false
		}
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

func analyzeInt64StatsDenseScalar(vals []int64) (minV, maxV, deltaMin, deltaMax int64, runs int) {
	if len(vals) == 0 {
		return 0, 0, 0, 0, 0
	}
	if len(vals) == 1 {
		return vals[0], vals[0], 0, 0, 1
	}
	v0, v1 := vals[0], vals[1]
	minV, maxV = v0, v0
	if v1 < minV {
		minV = v1
	} else if v1 > maxV {
		maxV = v1
	}
	d0 := int64(uint64(v1) - uint64(v0))
	deltaMin, deltaMax = d0, d0
	runs = 1
	if v1 != v0 {
		runs = 2
	}
	prev := v1
	for _, v := range vals[2:] {
		if v < minV {
			minV = v
		} else if v > maxV {
			maxV = v
		}
		d := int64(uint64(v) - uint64(prev))
		if d < deltaMin {
			deltaMin = d
		} else if d > deltaMax {
			deltaMax = d
		}
		if v != prev {
			runs++
			prev = v
		}
	}
	return minV, maxV, deltaMin, deltaMax, runs
}

func unpackFORInt64BW4Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	fullBytes := n >> 1
	if fullBytes > 0 {
		_ = packed[fullBytes-1]
		for bi := 0; bi < fullBytes; bi++ {
			b := uint64(packed[bi])
			j := bi << 1
			d := dst[j : j+2 : j+2]
			d[0] = int64(baseU + (b & 0x0f))
			d[1] = int64(baseU + (b >> 4))
		}
	}
	if n&1 != 0 {
		dst[n-1] = int64(baseU + uint64(packed[fullBytes]&0x0f))
	}
}

func unpackFORInt64BW10Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	groups := n >> 3
	if groups > 0 {
		_ = packed[groups*10-1]
		_ = dst[groups*8-1]
		for g := 0; g < groups; g++ {
			p := packed[g*10 : g*10+10 : g*10+10]
			lo := binary.LittleEndian.Uint64(p[0:8])
			hi := uint64(binary.LittleEndian.Uint16(p[8:10]))
			d := dst[g*8 : g*8+8 : g*8+8]
			d[0] = int64(baseU + (lo & 0x3ff))
			d[1] = int64(baseU + ((lo >> 10) & 0x3ff))
			d[2] = int64(baseU + ((lo >> 20) & 0x3ff))
			d[3] = int64(baseU + ((lo >> 30) & 0x3ff))
			d[4] = int64(baseU + ((lo >> 40) & 0x3ff))
			d[5] = int64(baseU + ((lo >> 50) & 0x3ff))
			d[6] = int64(baseU + (((lo >> 60) | (hi << 4)) & 0x3ff))
			d[7] = int64(baseU + ((hi >> 6) & 0x3ff))
		}
	}
	if rem := n & 7; rem != 0 {
		i := groups * 8
		bitPos := 0
		p := packed[groups*10:]
		for k := 0; k < rem; k++ {
			byteIdx := bitPos >> 3
			bitOff := uint(bitPos & 7)
			var u uint64
			for b := 0; b < 3 && byteIdx+b < len(p); b++ {
				u |= uint64(p[byteIdx+b]) << (b * 8)
			}
			dst[i+k] = int64(baseU + ((u >> bitOff) & 0x3ff))
			bitPos += 10
		}
	}
}

func unpackFORInt64BW12Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	groups := n >> 3
	if groups > 0 {
		_ = packed[groups*12-1]
		_ = dst[groups*8-1]
		for g := 0; g < groups; g++ {
			p := packed[g*12 : g*12+12 : g*12+12]
			lo := binary.LittleEndian.Uint64(p[0:8])
			hi := uint64(binary.LittleEndian.Uint32(p[8:12]))
			d := dst[g*8 : g*8+8 : g*8+8]
			d[0] = int64(baseU + (lo & 0xfff))
			d[1] = int64(baseU + ((lo >> 12) & 0xfff))
			d[2] = int64(baseU + ((lo >> 24) & 0xfff))
			d[3] = int64(baseU + ((lo >> 36) & 0xfff))
			d[4] = int64(baseU + ((lo >> 48) & 0xfff))
			d[5] = int64(baseU + (((lo >> 60) | (hi << 4)) & 0xfff))
			d[6] = int64(baseU + ((hi >> 8) & 0xfff))
			d[7] = int64(baseU + ((hi >> 20) & 0xfff))
		}
	}
	if rem := n & 7; rem != 0 {
		i := groups * 8
		bitPos := 0
		p := packed[groups*12:]
		for k := 0; k < rem; k++ {
			byteIdx := bitPos >> 3
			bitOff := uint(bitPos & 7)
			var u uint64
			for b := 0; b < 3 && byteIdx+b < len(p); b++ {
				u |= uint64(p[byteIdx+b]) << (b * 8)
			}
			dst[i+k] = int64(baseU + ((u >> bitOff) & 0xfff))
			bitPos += 12
		}
	}
}

func unpackFORInt64BW8Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	for i, b := range packed[:n] {
		dst[i] = int64(baseU + uint64(b))
	}
}

func unpackFORInt64BW16Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = packed[n*2-1]
	for i := range dst {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2])))
	}
}

func unpackFORInt64BW32Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = packed[n*4-1]
	for i := range dst {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint32(packed[i*4:i*4+4])))
	}
}

func unpackUint32BW4Scalar(dst []uint32, packed []byte) {
	n := len(dst)
	i := 0
	if n >= 16 {
		groups := n >> 4
		_ = packed[groups*8-1]
		_ = dst[groups*16-1]
		for g := 0; g < groups; g++ {
			w := binary.LittleEndian.Uint64(packed[g*8 : g*8+8])
			d := dst[g*16 : g*16+16 : g*16+16]
			d[0] = uint32(w & 0x0f)
			d[1] = uint32((w >> 4) & 0x0f)
			d[2] = uint32((w >> 8) & 0x0f)
			d[3] = uint32((w >> 12) & 0x0f)
			d[4] = uint32((w >> 16) & 0x0f)
			d[5] = uint32((w >> 20) & 0x0f)
			d[6] = uint32((w >> 24) & 0x0f)
			d[7] = uint32((w >> 28) & 0x0f)
			d[8] = uint32((w >> 32) & 0x0f)
			d[9] = uint32((w >> 36) & 0x0f)
			d[10] = uint32((w >> 40) & 0x0f)
			d[11] = uint32((w >> 44) & 0x0f)
			d[12] = uint32((w >> 48) & 0x0f)
			d[13] = uint32((w >> 52) & 0x0f)
			d[14] = uint32((w >> 56) & 0x0f)
			d[15] = uint32(w >> 60)
		}
		i = groups << 4
	}
	for ; i+1 < n; i += 2 {
		b := uint32(packed[i>>1])
		dst[i] = b & 0x0f
		dst[i+1] = b >> 4
	}
	if i < n {
		dst[i] = uint32(packed[i>>1] & 0x0f)
	}
}

func unpackUint32BW8Scalar(dst []uint32, packed []byte) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	p := packed[:n]
	i := 0
	for ; i+4 <= n; i += 4 {
		d := dst[i : i+4 : i+4]
		s := p[i : i+4 : i+4]
		d[0] = uint32(s[0])
		d[1] = uint32(s[1])
		d[2] = uint32(s[2])
		d[3] = uint32(s[3])
	}
	for ; i < n; i++ {
		dst[i] = uint32(p[i])
	}
}

func unpackUint32BW16Scalar(dst []uint32, packed []byte) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = packed[n*2-1]
	i := 0
	for ; i+4 <= n; i += 4 {
		d := dst[i : i+4 : i+4]
		s := packed[i*2 : i*2+8 : i*2+8]
		d[0] = uint32(binary.LittleEndian.Uint16(s[0:2]))
		d[1] = uint32(binary.LittleEndian.Uint16(s[2:4]))
		d[2] = uint32(binary.LittleEndian.Uint16(s[4:6]))
		d[3] = uint32(binary.LittleEndian.Uint16(s[6:8]))
	}
	for ; i < n; i++ {
		dst[i] = uint32(binary.LittleEndian.Uint16(packed[i*2 : i*2+2]))
	}
}

func maxUint32SliceScalar(vals []uint32) uint32 {
	var mx uint32
	for _, v := range vals {
		if v > mx {
			mx = v
		}
	}
	return mx
}
