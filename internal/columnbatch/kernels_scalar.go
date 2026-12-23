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
	if !col.hasNulls {
		for i, c := range codes {
			if c == code {
				dst[pos] = uint16(i)
				pos++
			}
		}
		return dst[:pos]
	}
	nulls := col.Nulls
	for i, c := range codes {
		if c == code && (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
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
	if !col.hasNulls {
		for i, c := range codes {
			if c == c0 || c == c1 {
				dst[pos] = uint16(i)
				pos++
			}
		}
		return dst[:pos]
	}
	nulls := col.Nulls
	for i, c := range codes {
		if (c == c0 || c == c1) && (nulls[i>>6]>>(uint(i)&63))&1 == 0 {
			dst[pos] = uint16(i)
			pos++
		}
	}
	return dst[:pos]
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
	fullBytes := n >> 1
	if fullBytes > 0 {
		_ = packed[fullBytes-1]
		for bi := 0; bi < fullBytes; bi++ {
			b := uint32(packed[bi])
			j := bi << 1
			d := dst[j : j+2 : j+2]
			d[0] = b & 0x0f
			d[1] = b >> 4
		}
	}
	if n&1 != 0 {
		dst[n-1] = uint32(packed[fullBytes] & 0x0f)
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
