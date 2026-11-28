package columnbatch

import "math"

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
