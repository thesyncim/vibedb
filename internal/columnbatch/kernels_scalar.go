package columnbatch

import (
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

func (col *Column) filterInt64DenseScalar(op CompareOp, target int64, selOut []uint16) []uint16 {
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

func (col *Column) filterInt64SelScalar(op CompareOp, target int64, selIn, selOut []uint16) []uint16 {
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

func (col *Column) filterFloat64DenseScalar(op CompareOp, target float64, selOut []uint16) []uint16 {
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

func (col *Column) filterFloat64SelScalar(op CompareOp, target float64, selIn, selOut []uint16) []uint16 {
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

func (col *Column) sumInt64DenseScalar() (sum int64, count int64, overflow bool) {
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

func (col *Column) sumInt64SelScalar(sel []uint16) (sum int64, count int64, overflow bool) {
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

func (col *Column) minMaxInt64DenseScalar() (minVal, maxVal int64, count int64) {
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

func (col *Column) minMaxInt64SelScalar(sel []uint16) (minVal, maxVal int64, count int64) {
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

func (col *Column) sumFloat64DenseScalar() (sum float64, count int64) {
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

func (col *Column) sumFloat64SelScalar(sel []uint16) (sum float64, count int64) {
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

func maxUint32SliceScalar(vals []uint32) uint32 {
	var mx uint32
	for _, v := range vals {
		if v > mx {
			mx = v
		}
	}
	return mx
}
