package olapbench

import (
	"math/bits"

	"github.com/thesyncim/vibedb/query"
)

func vecDictEqAndGroupSumU32(
	dcol, gcol []uint32,
	vcol []int64,
	dnulls, gnulls, vnulls []uint64,
	offset int,
	target uint32,
	noFilter bool,
	groupSums []int64,
	groupCounts []uint64,
	maxUsed int,
) (int, error) {
	n := len(gcol)
	gcap := uint32(min(len(groupSums), len(groupCounts)))
	if gcap > 0 {
		groupSums = groupSums[:gcap]
		groupCounts = groupCounts[:gcap]
	}
	var maxCode uint32
	if maxUsed > 0 {
		maxCode = uint32(maxUsed - 1)
	}
	if noFilter && gnulls == nil && vnulls == nil {
		if n > 0 {
			_ = gcol[n-1]
			_ = vcol[n-1]
		}
		i := 0
		for ; i+4 <= n; i += 4 {
			g0, g1, g2, g3 := gcol[i], gcol[i+1], gcol[i+2], gcol[i+3]
			if (g0 | g1 | g2 | g3) >= gcap {
				return maxUsed, ErrVecVMGroupDomainExceeded
			}
			maxCode = max(maxCode, g0, g1, g2, g3)
			groupSums[g0] += vcol[i]
			groupCounts[g0]++
			groupSums[g1] += vcol[i+1]
			groupCounts[g1]++
			groupSums[g2] += vcol[i+2]
			groupCounts[g2]++
			groupSums[g3] += vcol[i+3]
			groupCounts[g3]++
		}
		for ; i < n; i++ {
			g := gcol[i]
			if g >= gcap {
				return maxUsed, ErrVecVMGroupDomainExceeded
			}
			maxCode = max(maxCode, g)
			groupSums[g] += vcol[i]
			groupCounts[g]++
		}
		if n > 0 && int(maxCode)+1 > maxUsed {
			maxUsed = int(maxCode) + 1
		}
		return maxUsed, nil
	}
	if !noFilter && dnulls == nil && gnulls == nil && vnulls == nil {
		if n > 0 {
			_ = dcol[n-1]
			_ = gcol[n-1]
			_ = vcol[n-1]
		}
		hasAny := maxUsed > 0
		i := 0
		for ; i+8 <= n; i += 8 {
			d := dcol[i : i+8]
			m := vecBoolU64(d[0] == target) | (vecBoolU64(d[1] == target) << 1) |
				(vecBoolU64(d[2] == target) << 2) | (vecBoolU64(d[3] == target) << 3) |
				(vecBoolU64(d[4] == target) << 4) | (vecBoolU64(d[5] == target) << 5) |
				(vecBoolU64(d[6] == target) << 6) | (vecBoolU64(d[7] == target) << 7)
			if m == 0 {
				continue
			}
			for m != 0 {
				lane := bits.TrailingZeros64(m)
				m &= m - 1
				ri := i + lane
				g := gcol[ri]
				if g >= gcap {
					return maxUsed, ErrVecVMGroupDomainExceeded
				}
				maxCode = max(maxCode, g)
				hasAny = true
				groupSums[g] += vcol[ri]
				groupCounts[g]++
			}
		}
		for ; i < n; i++ {
			if dcol[i] != target {
				continue
			}
			g := gcol[i]
			if g >= gcap {
				return maxUsed, ErrVecVMGroupDomainExceeded
			}
			maxCode = max(maxCode, g)
			hasAny = true
			groupSums[g] += vcol[i]
			groupCounts[g]++
		}
		if hasAny && int(maxCode)+1 > maxUsed {
			maxUsed = int(maxCode) + 1
		}
		return maxUsed, nil
	}
	for i := range n {
		if !noFilter && ((dnulls != nil && vecIsNull(dnulls, offset+i)) || dcol[i] != target) {
			continue
		}
		if (gnulls != nil && vecIsNull(gnulls, offset+i)) || (vnulls != nil && vecIsNull(vnulls, offset+i)) {
			continue
		}
		g := gcol[i]
		if g >= gcap {
			return maxUsed, ErrVecVMGroupDomainExceeded
		}
		maxUsed = max(maxUsed, int(g)+1)
		groupSums[g] += vcol[i]
		groupCounts[g]++
	}
	return maxUsed, nil
}

func (vm *VecVM) execFilterAndTopKI64(op query.VecCmpOp, fcol, vcol []int64, fnulls, vnulls []uint64, offset int, target int64, k int, isMin bool) {
	n := min(len(fcol), len(vcol))
	if fnulls == nil && vnulls == nil {
		fcol, vcol = fcol[:n], vcol[:n]
		h := vm.topKHeap
		full := len(h) == k
		var cutVal int64
		if full {
			cutVal = h[0].Val
		}
		// Since rows arrive in strictly ascending RowID order (offset+i) and
		// ties break by ascending RowID, any candidate equal to the current
		// worst root value is strictly worse and can be rejected in registers.
		i := 0
		if !full {
			for ; i < n && len(h) < k; i++ {
				if vecCmpI64(op, fcol[i], target) {
					e := VecTopKEntry{Val: vcol[i], RowID: int64(offset + i)}
					h = append(h, e)
					j := len(h) - 1
					for j > 0 {
						p := (j - 1) >> 1
						if !vecTopKWorse(h[j], h[p], isMin) {
							break
						}
						h[j], h[p] = h[p], h[j]
						j = p
					}
				}
			}
			vm.topKHeap = h
			if len(h) == k {
				full = true
				cutVal = h[0].Val
			}
		}
		if !full || i >= n {
			return
		}
		replaceRoot := func(val, rowID int64) {
			e := VecTopKEntry{Val: val, RowID: rowID}
			h[0] = e
			j := 0
			for {
				l := (j << 1) + 1
				if l >= k {
					break
				}
				worst := l
				if r := l + 1; r < k && vecTopKWorse(h[r], h[l], isMin) {
					worst = r
				}
				if !vecTopKWorse(h[worst], e, isMin) {
					break
				}
				h[j] = h[worst]
				j = worst
			}
			h[j] = e
			cutVal = h[0].Val
		}
		if !isMin {
			switch op {
			case query.VecCmpGT:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] > target {
						replaceRoot(v, int64(offset+i))
					}
				}
			case query.VecCmpGE:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] >= target {
						replaceRoot(v, int64(offset+i))
					}
				}
			case query.VecCmpLT:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] < target {
						replaceRoot(v, int64(offset+i))
					}
				}
			case query.VecCmpLE:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] <= target {
						replaceRoot(v, int64(offset+i))
					}
				}
			case query.VecCmpEQ:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] == target {
						replaceRoot(v, int64(offset+i))
					}
				}
			case query.VecCmpNE:
				for ; i < n; i++ {
					v := vcol[i]
					if v > cutVal && fcol[i] != target {
						replaceRoot(v, int64(offset+i))
					}
				}
			}
			return
		}
		switch op {
		case query.VecCmpGT:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] > target {
					replaceRoot(v, int64(offset+i))
				}
			}
		case query.VecCmpGE:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] >= target {
					replaceRoot(v, int64(offset+i))
				}
			}
		case query.VecCmpLT:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] < target {
					replaceRoot(v, int64(offset+i))
				}
			}
		case query.VecCmpLE:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] <= target {
					replaceRoot(v, int64(offset+i))
				}
			}
		case query.VecCmpEQ:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] == target {
					replaceRoot(v, int64(offset+i))
				}
			}
		case query.VecCmpNE:
			for ; i < n; i++ {
				v := vcol[i]
				if v < cutVal && fcol[i] != target {
					replaceRoot(v, int64(offset+i))
				}
			}
		}
		return
	}
	for i := range n {
		if (fnulls != nil && vecIsNull(fnulls, offset+i)) || (vnulls != nil && vecIsNull(vnulls, offset+i)) {
			continue
		}
		if vecCmpI64(op, fcol[i], target) {
			vm.topKPush(vcol[i], int64(offset+i), k, isMin)
		}
	}
}
