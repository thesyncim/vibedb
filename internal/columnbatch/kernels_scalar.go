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
	vals := col.I64[:col.Rows]
	n := len(vals)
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
	switch op {
	case OpEQ:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			var mask uint8
			if w[0] == target {
				mask |= 1
			}
			if w[1] == target {
				mask |= 2
			}
			if w[2] == target {
				mask |= 4
			}
			if w[3] == target {
				mask |= 8
			}
			if w[4] == target {
				mask |= 16
			}
			if w[5] == target {
				mask |= 32
			}
			if w[6] == target {
				mask |= 64
			}
			if w[7] == target {
				mask |= 128
			}
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				pos = emitMask8U16(dst, pos, uint16(i), mask)
			}
		}
	case OpNE:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			var mask uint8
			if w[0] != target {
				mask |= 1
			}
			if w[1] != target {
				mask |= 2
			}
			if w[2] != target {
				mask |= 4
			}
			if w[3] != target {
				mask |= 8
			}
			if w[4] != target {
				mask |= 16
			}
			if w[5] != target {
				mask |= 32
			}
			if w[6] != target {
				mask |= 64
			}
			if w[7] != target {
				mask |= 128
			}
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				pos = emitMask8U16(dst, pos, uint16(i), mask)
			}
		}
	case OpLT:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			var mask uint8
			if w[0] < target {
				mask |= 1
			}
			if w[1] < target {
				mask |= 2
			}
			if w[2] < target {
				mask |= 4
			}
			if w[3] < target {
				mask |= 8
			}
			if w[4] < target {
				mask |= 16
			}
			if w[5] < target {
				mask |= 32
			}
			if w[6] < target {
				mask |= 64
			}
			if w[7] < target {
				mask |= 128
			}
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				pos = emitMask8U16(dst, pos, uint16(i), mask)
			}
		}
	case OpLE:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			var mask uint8
			if w[0] <= target {
				mask |= 1
			}
			if w[1] <= target {
				mask |= 2
			}
			if w[2] <= target {
				mask |= 4
			}
			if w[3] <= target {
				mask |= 8
			}
			if w[4] <= target {
				mask |= 16
			}
			if w[5] <= target {
				mask |= 32
			}
			if w[6] <= target {
				mask |= 64
			}
			if w[7] <= target {
				mask |= 128
			}
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				pos = emitMask8U16(dst, pos, uint16(i), mask)
			}
		}
	case OpGT:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			var mask uint8
			if w[0] > target {
				mask |= 1
			}
			if w[1] > target {
				mask |= 2
			}
			if w[2] > target {
				mask |= 4
			}
			if w[3] > target {
				mask |= 8
			}
			if w[4] > target {
				mask |= 16
			}
			if w[5] > target {
				mask |= 32
			}
			if w[6] > target {
				mask |= 64
			}
			if w[7] > target {
				mask |= 128
			}
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				pos = emitMask8U16(dst, pos, uint16(i), mask)
			}
		}
	case OpGE:
		for ; i+8 <= n; i += 8 {
			w := vals[i : i+8 : i+8]
			var mask uint8
			if w[0] >= target {
				mask |= 1
			}
			if w[1] >= target {
				mask |= 2
			}
			if w[2] >= target {
				mask |= 4
			}
			if w[3] >= target {
				mask |= 8
			}
			if w[4] >= target {
				mask |= 16
			}
			if w[5] >= target {
				mask |= 32
			}
			if w[6] >= target {
				mask |= 64
			}
			if w[7] >= target {
				mask |= 128
			}
			if hasNulls {
				mask &^= uint8(nulls[i>>6] >> (uint(i) & 63))
			}
			if mask != 0 {
				pos = emitMask8U16(dst, pos, uint16(i), mask)
			}
		}
	}
	for ; i < n; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		v := vals[i]
		var match bool
		switch op {
		case OpEQ:
			match = v == target
		case OpNE:
			match = v != target
		case OpLT:
			match = v < target
		case OpLE:
			match = v <= target
		case OpGT:
			match = v > target
		case OpGE:
			match = v >= target
		}
		if match {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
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
	n := len(vals)
	if !col.hasNulls {
		if n >= 8 && n <= MaxBatchRows {
			var s0, s1, s2, s3 int64
			var mag uint64
			i := 0
			for ; i+4 <= n; i += 4 {
				w := vals[i : i+4 : i+4]
				v0, v1, v2, v3 := w[0], w[1], w[2], w[3]
				s0 += v0
				s1 += v1
				s2 += v2
				s3 += v3
				mag |= uint64(v0^(v0>>63)) | uint64(v1^(v1>>63)) | uint64(v2^(v2>>63)) | uint64(v3^(v3>>63))
			}
			if (mag >> 50) == 0 {
				sum = s0 + s1 + s2 + s3
				count = int64(i)
				for ; i < n; i++ {
					var ov bool
					sum, ov = addInt64Checked(sum, vals[i])
					if ov {
						return 0, count, true
					}
					count++
				}
				return sum, count, false
			}
		}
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
		n := len(vals)
		if n == 0 {
			return 0, 0, 0
		}
		if n >= 8 {
			mn0, mn1, mn2, mn3 := vals[0], vals[1], vals[2], vals[3]
			mx0, mx1, mx2, mx3 := mn0, mn1, mn2, mn3
			i := 4
			for ; i+4 <= n; i += 4 {
				w := vals[i : i+4 : i+4]
				v0, v1, v2, v3 := w[0], w[1], w[2], w[3]
				if v0 < mn0 {
					mn0 = v0
				}
				if v0 > mx0 {
					mx0 = v0
				}
				if v1 < mn1 {
					mn1 = v1
				}
				if v1 > mx1 {
					mx1 = v1
				}
				if v2 < mn2 {
					mn2 = v2
				}
				if v2 > mx2 {
					mx2 = v2
				}
				if v3 < mn3 {
					mn3 = v3
				}
				if v3 > mx3 {
					mx3 = v3
				}
			}
			minVal = min(min(mn0, mn1), min(mn2, mn3))
			maxVal = max(max(mx0, mx1), max(mx2, mx3))
			for ; i < n; i++ {
				v := vals[i]
				if v < minVal {
					minVal = v
				}
				if v > maxVal {
					maxVal = v
				}
			}
			return minVal, maxVal, int64(n)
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
		return minVal, maxVal, int64(n)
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
		var s0, s1, s2, s3 float64
		i := 0
		n := len(vals)
		for ; i+4 <= n; i += 4 {
			w := vals[i : i+4 : i+4]
			s0 += w[0]
			s1 += w[1]
			s2 += w[2]
			s3 += w[3]
		}
		sum = (s0 + s1) + (s2 + s3)
		for ; i < n; i++ {
			sum += vals[i]
		}
		return sum, int64(n)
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
	n := len(vals)
	if len(hashesOut) < n {
		return
	}
	i := 0
	for ; i+4 <= n; i += 4 {
		vw := vals[i : i+4 : i+4]
		hw := hashesOut[i : i+4 : i+4]
		h0 := mixHash64(hw[0], uint64(vw[0]))
		h1 := mixHash64(hw[1], uint64(vw[1]))
		h2 := mixHash64(hw[2], uint64(vw[2]))
		h3 := mixHash64(hw[3], uint64(vw[3]))
		hw[0] = h0
		hw[1] = h1
		hw[2] = h2
		hw[3] = h3
	}
	for ; i < n; i++ {
		hashesOut[i] = mixHash64(hashesOut[i], uint64(vals[i]))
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
	if pos+8 <= len(dst) {
		off := &compressOffsets8[mask]
		d := dst[pos : pos+8 : pos+8]
		d[0] = base + off[0]
		d[1] = base + off[1]
		d[2] = base + off[2]
		d[3] = base + off[3]
		d[4] = base + off[4]
		d[5] = base + off[5]
		d[6] = base + off[6]
		d[7] = base + off[7]
		return pos + int(compressCount8[mask])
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
	i := 0
	if n >= 16 {
		groups := n >> 4
		_ = packed[groups*8-1]
		_ = dst[groups*16-1]
		for g := 0; g < groups; g++ {
			w := binary.LittleEndian.Uint64(packed[g*8 : g*8+8])
			d := dst[g*16 : g*16+16 : g*16+16]
			d[0] = int64(baseU + (w & 0x0f))
			d[1] = int64(baseU + ((w >> 4) & 0x0f))
			d[2] = int64(baseU + ((w >> 8) & 0x0f))
			d[3] = int64(baseU + ((w >> 12) & 0x0f))
			d[4] = int64(baseU + ((w >> 16) & 0x0f))
			d[5] = int64(baseU + ((w >> 20) & 0x0f))
			d[6] = int64(baseU + ((w >> 24) & 0x0f))
			d[7] = int64(baseU + ((w >> 28) & 0x0f))
			d[8] = int64(baseU + ((w >> 32) & 0x0f))
			d[9] = int64(baseU + ((w >> 36) & 0x0f))
			d[10] = int64(baseU + ((w >> 40) & 0x0f))
			d[11] = int64(baseU + ((w >> 44) & 0x0f))
			d[12] = int64(baseU + ((w >> 48) & 0x0f))
			d[13] = int64(baseU + ((w >> 52) & 0x0f))
			d[14] = int64(baseU + ((w >> 56) & 0x0f))
			d[15] = int64(baseU + (w >> 60))
		}
		i = groups << 4
	}
	for ; i+1 < n; i += 2 {
		b := uint64(packed[i>>1])
		dst[i] = int64(baseU + (b & 0x0f))
		dst[i+1] = int64(baseU + (b >> 4))
	}
	if i < n {
		dst[i] = int64(baseU + uint64(packed[i>>1]&0x0f))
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
	_ = packed[n-1]
	i := 0
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(packed[i : i+8])
		d := dst[i : i+8 : i+8]
		d[0] = int64(baseU + (w & 0xff))
		d[1] = int64(baseU + ((w >> 8) & 0xff))
		d[2] = int64(baseU + ((w >> 16) & 0xff))
		d[3] = int64(baseU + ((w >> 24) & 0xff))
		d[4] = int64(baseU + ((w >> 32) & 0xff))
		d[5] = int64(baseU + ((w >> 40) & 0xff))
		d[6] = int64(baseU + ((w >> 48) & 0xff))
		d[7] = int64(baseU + (w >> 56))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(packed[i]))
	}
}

func unpackFORInt64BW16Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = packed[n*2-1]
	_ = dst[n-1]
	i := 0
	for ; i+4 <= n; i += 4 {
		w := binary.LittleEndian.Uint64(packed[i*2 : i*2+8])
		d := dst[i : i+4 : i+4]
		d[0] = int64(baseU + (w & 0xffff))
		d[1] = int64(baseU + ((w >> 16) & 0xffff))
		d[2] = int64(baseU + ((w >> 32) & 0xffff))
		d[3] = int64(baseU + (w >> 48))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2])))
	}
}

func unpackFORInt64BW32Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = packed[n*4-1]
	_ = dst[n-1]
	i := 0
	for ; i+2 <= n; i += 2 {
		w := binary.LittleEndian.Uint64(packed[i*4 : i*4+8])
		d := dst[i : i+2 : i+2]
		d[0] = int64(baseU + (w & 0xffffffff))
		d[1] = int64(baseU + (w >> 32))
	}
	if i < n {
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
	_ = packed[n-1]
	i := 0
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(packed[i : i+8])
		d := dst[i : i+8 : i+8]
		d[0] = uint32(w & 0xff)
		d[1] = uint32((w >> 8) & 0xff)
		d[2] = uint32((w >> 16) & 0xff)
		d[3] = uint32((w >> 24) & 0xff)
		d[4] = uint32((w >> 32) & 0xff)
		d[5] = uint32((w >> 40) & 0xff)
		d[6] = uint32((w >> 48) & 0xff)
		d[7] = uint32(w >> 56)
	}
	for ; i < n; i++ {
		dst[i] = uint32(packed[i])
	}
}

func unpackUint32BW16Scalar(dst []uint32, packed []byte) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = packed[n*2-1]
	_ = dst[n-1]
	i := 0
	for ; i+4 <= n; i += 4 {
		w := binary.LittleEndian.Uint64(packed[i*2 : i*2+8])
		d := dst[i : i+4 : i+4]
		d[0] = uint32(w & 0xffff)
		d[1] = uint32((w >> 16) & 0xffff)
		d[2] = uint32((w >> 32) & 0xffff)
		d[3] = uint32(w >> 48)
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
