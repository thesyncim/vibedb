package storeio

import (
	"errors"
	"math"
)

// Kth returns the exact 0-based k-th smallest non-null value matching mask
// using O(bitWidth) NEON/AVX2 CountAnd calls with ZERO sorting, ZERO row
// decoding, and 0 B/op, 0 allocs/op warm.
// Returns (0, false, nil) when no rows match or k >= matched count.
func (v *BSIView) Kth(mask *RoaringView, k uint64, sc *BSIScratch) (val int64, ok bool, err error) {
	if v == nil || v.ebm.Count() == 0 {
		return 0, false, nil
	}
	if sc == nil {
		sc = &BSIScratch{}
	}
	cur, err := v.activeMask(mask, sc)
	if err != nil {
		return 0, false, err
	}
	curCnt := cur.Count()
	if curCnt == 0 || k >= curCnt {
		return 0, false, nil
	}
	if v.bitWidth == 0 {
		return v.minVal, true, nil
	}
	if k == 0 {
		return v.Min(mask, sc)
	}
	if k == curCnt-1 {
		return v.Max(mask, sc)
	}

	var u uint64
	rem := k
	useA := true
	for b := int(v.bitWidth) - 1; b >= 0; b-- {
		curCnt = cur.Count()
		withB := CountAnd(cur, &v.slices[b])
		if curCnt == 1 {
			if withB > 0 {
				u |= uint64(1) << uint(b)
			}
			continue
		}
		zeros := curCnt - withB
		if rem < zeros {
			// k-th smallest has bit b == 0.
			if withB > 0 {
				if cur, err = sc.pingPong(useA, cur, &v.slices[b], vrpOpAndNot); err != nil {
					return 0, false, err
				}
				useA = !useA
			}
		} else {
			// k-th smallest has bit b == 1.
			rem -= zeros
			u |= uint64(1) << uint(b)
			if zeros > 0 {
				if cur, err = sc.pingPong(useA, cur, &v.slices[b], vrpOpAnd); err != nil {
					return 0, false, err
				}
				useA = !useA
			}
		}
	}
	return int64(uint64(v.minVal) + u), true, nil
}

// Quantile returns the exact nearest-rank quantile at p in [0, 1]
// (p=0.5 median, p=0.95, p=0.99) with zero sorting and zero row decoding.
func (v *BSIView) Quantile(mask *RoaringView, p float64, sc *BSIScratch) (val int64, ok bool, err error) {
	if v == nil || v.ebm.Count() == 0 {
		return 0, false, nil
	}
	if math.IsNaN(p) {
		return 0, false, errors.New("storeio: Quantile p is NaN")
	}
	if p < 0 {
		p = 0
	} else if p > 1 {
		p = 1
	}
	cnt := v.Count(mask)
	if cnt == 0 {
		return 0, false, nil
	}
	idx := uint64(math.Floor(p * float64(cnt-1)))
	if idx >= cnt {
		idx = cnt - 1
	}
	return v.Kth(mask, idx, sc)
}

// InSortedInto evaluates WHERE col IN (sortedValues...) using a recursive
// top-down MSB prefix-shared walk over VRP1+EF16 bit-slices so shared high-bit
// prefixes across hundreds or thousands of values are computed ONCE.
// Fails closed if sortedValues is not in non-decreasing order.
func (v *BSIView) InSortedInto(dst []byte, sortedValues []int64, mask *RoaringView, sc *BSIScratch) ([]byte, error) {
	if sc == nil {
		sc = &BSIScratch{}
	}
	// Validate sorted order strictly even when empty/disjoint.
	for i := 1; i < len(sortedValues); i++ {
		if sortedValues[i] < sortedValues[i-1] {
			return dst, errors.New("storeio: InSortedInto values not sorted")
		}
	}
	if v == nil || v.ebm.Count() == 0 || len(sortedValues) == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	keys := appendMappedInKeys(sc.inKeys, sortedValues, v.minVal, v.maxVal, true)
	sc.inKeys = keys
	if len(keys) == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	if len(keys) == 1 {
		return v.EqInto(dst, int64(uint64(v.minVal)+keys[0]), mask, sc)
	}
	active, err := v.activeMask(mask, sc)
	if err != nil {
		return dst, err
	}
	if active.Count() == 0 {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}

	var acc *RoaringView
	useAccA := true
	addLeaf := func(leaf *RoaringView) error {
		if leaf.Count() == 0 {
			return nil
		}
		if acc == nil {
			var err error
			if sc.inAccA, err = setTrustedVRP1(sc.inAccA, &sc.vInAccA, leaf.Raw()); err != nil {
				return err
			}
			acc = &sc.vInAccA
			useAccA = false
			return nil
		}
		var err error
		if useAccA {
			acc, err = sc.applyVRP1Op(&sc.inAccA, &sc.vInAccA, acc, leaf, vrpOpOr)
		} else {
			acc, err = sc.applyVRP1Op(&sc.inAccB, &sc.vInAccB, acc, leaf, vrpOpOr)
		}
		if err != nil {
			return err
		}
		useAccA = !useAccA
		return nil
	}

	if err := v.inRecurse(keys, active, int(v.bitWidth)-1, sc, addLeaf); err != nil {
		return dst, err
	}
	if acc == nil {
		return finalizeVRP1(dst, 0, 0, nil, nil), nil
	}
	return append(dst, acc.Raw()...), nil
}

func (v *BSIView) inRecurse(keys []uint64, cur *RoaringView, b int, sc *BSIScratch, addLeaf func(*RoaringView) error) error {
	if len(keys) == 0 || cur.Count() == 0 {
		return nil
	}
	if b < 0 {
		return addLeaf(cur)
	}
	mid := splitKeysByBit(keys, b)

	// Compute bit-b intersection count once when either branch needs it.
	var withB uint64
	if mid > 0 || mid < len(keys) {
		withB = CountAnd(cur, &v.slices[b])
	}
	// Left branch: bit b == 0.
	if mid > 0 && withB < cur.Count() {
		next := cur
		if withB > 0 {
			var err error
			if next, err = sc.splitLevelBit(cur, b, &v.slices[b], false); err != nil {
				return err
			}
		}
		if err := v.inRecurse(keys[:mid], next, b-1, sc, addLeaf); err != nil {
			return err
		}
	}
	// Right branch: bit b == 1.
	if mid < len(keys) && withB > 0 {
		next := cur
		if withB < cur.Count() {
			var err error
			if next, err = sc.splitLevelBit(cur, b, &v.slices[b], true); err != nil {
				return err
			}
		}
		if err := v.inRecurse(keys[mid:], next, b-1, sc, addLeaf); err != nil {
			return err
		}
	}
	return nil
}

// GroupByCountSum performs hash-table-free, zero-decode GROUP BY over v
// (optional agg column for exact SUM) using recursive top-down MSB partitioning
// with instant empty-subtree pruning. Groups are emitted in strictly ascending
// key order. Stops early if emit returns false. Zero heap allocations warm.
func (v *BSIView) GroupByCountSum(
	mask *RoaringView,
	agg *BSIView,
	sc *BSIScratch,
	emit func(key int64, count uint64, sum int64, sumNonNull, sumOK bool) bool,
) error {
	if v == nil || emit == nil || v.ebm.Count() == 0 {
		return nil
	}
	if sc == nil {
		sc = &BSIScratch{}
	}
	var root *RoaringView
	var err error
	if mask == nil {
		root = &v.ebm
	} else if root, err = sc.applyVRP1Op(&sc.groupTmp, &sc.groupV, &v.ebm, mask, vrpOpAnd); err != nil {
		return err
	}
	if root.Count() == 0 {
		return nil
	}
	if v.bitWidth == 0 {
		var s int64
		var nn, ok bool
		if agg != nil {
			s, nn, ok, err = agg.Sum(root, sc)
			if err != nil {
				return err
			}
		}
		emit(v.minVal, root.Count(), s, nn, ok)
		return nil
	}
	_, err = v.groupRecurse(root, 0, int(v.bitWidth)-1, agg, sc, emit)
	return err
}

func (v *BSIView) groupRecurse(
	cur *RoaringView,
	prefix uint64,
	b int,
	agg *BSIView,
	sc *BSIScratch,
	emit func(key int64, count uint64, sum int64, sumNonNull, sumOK bool) bool,
) (bool, error) {
	curCnt := cur.Count()
	if curCnt == 0 {
		return true, nil
	}
	if b < 0 {
		var s int64
		var nn, ok bool
		var err error
		if agg != nil {
			s, nn, ok, err = agg.Sum(cur, sc)
			if err != nil {
				return false, err
			}
		}
		return emit(int64(uint64(v.minVal)+prefix), curCnt, s, nn, ok), nil
	}
	withB := CountAnd(cur, &v.slices[b])
	// Left subtree: bit b == 0.
	if withB < curCnt {
		next := cur
		if withB > 0 {
			var err error
			if next, err = sc.splitLevelBit(cur, b, &v.slices[b], false); err != nil {
				return false, err
			}
		}
		cont, err := v.groupRecurse(next, prefix, b-1, agg, sc, emit)
		if err != nil || !cont {
			return false, err
		}
	}
	// Right subtree: bit b == 1.
	if withB > 0 {
		next := cur
		if withB < curCnt {
			var err error
			if next, err = sc.splitLevelBit(cur, b, &v.slices[b], true); err != nil {
				return false, err
			}
		}
		cont, err := v.groupRecurse(next, prefix|(uint64(1)<<uint(b)), b-1, agg, sc, emit)
		if err != nil || !cont {
			return false, err
		}
	}
	return true, nil
}
