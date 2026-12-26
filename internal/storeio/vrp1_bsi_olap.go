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
				if useA {
					sc.ppA, err = AndNotInto(sc.ppA[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppA, &sc.vA); err != nil {
						return 0, false, err
					}
					cur = &sc.vA
				} else {
					sc.ppB, err = AndNotInto(sc.ppB[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppB, &sc.vB); err != nil {
						return 0, false, err
					}
					cur = &sc.vB
				}
				useA = !useA
			}
		} else {
			// k-th smallest has bit b == 1.
			rem -= zeros
			u |= uint64(1) << uint(b)
			if zeros > 0 {
				if useA {
					sc.ppA, err = AndInto(sc.ppA[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppA, &sc.vA); err != nil {
						return 0, false, err
					}
					cur = &sc.vA
				} else {
					sc.ppB, err = AndInto(sc.ppB[:0], cur, &v.slices[b], &sc.rp)
					if err != nil {
						return 0, false, err
					}
					if err := openVRP1TrustedInto(sc.ppB, &sc.vB); err != nil {
						return 0, false, err
					}
					cur = &sc.vB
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
	keys := sc.inKeys[:0]
	for i, val := range sortedValues {
		if i > 0 && val == sortedValues[i-1] {
			continue
		}
		if val < v.minVal || val > v.maxVal {
			continue
		}
		keys = append(keys, uint64(val)-uint64(v.minVal))
	}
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
			sc.inAccA = append(sc.inAccA[:0], leaf.Raw()...)
			if err := openVRP1TrustedInto(sc.inAccA, &sc.vInAccA); err != nil {
				return err
			}
			acc = &sc.vInAccA
			useAccA = false
			return nil
		}
		var err error
		if useAccA {
			sc.inAccA, err = OrInto(sc.inAccA[:0], acc, leaf, &sc.rp)
			if err != nil {
				return err
			}
			if err := openVRP1TrustedInto(sc.inAccA, &sc.vInAccA); err != nil {
				return err
			}
			acc = &sc.vInAccA
		} else {
			sc.inAccB, err = OrInto(sc.inAccB[:0], acc, leaf, &sc.rp)
			if err != nil {
				return err
			}
			if err := openVRP1TrustedInto(sc.inAccB, &sc.vInAccB); err != nil {
				return err
			}
			acc = &sc.vInAccB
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
	bit := uint64(1) << uint(b)
	// Binary search split between keys with bit b == 0 and bit b == 1.
	lo, hi := 0, len(keys)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if keys[mid]&bit == 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	mid := lo

	// Compute bit-b intersection count once when either branch needs it.
	var withB uint64
	if mid > 0 || mid < len(keys) {
		withB = CountAnd(cur, &v.slices[b])
	}
	// Left branch: bit b == 0.
	if mid > 0 {
		if withB < cur.Count() {
			next := cur
			if withB > 0 {
				var err error
				sc.levelBuf[b], err = AndNotInto(sc.levelBuf[b][:0], cur, &v.slices[b], &sc.rp)
				if err != nil {
					return err
				}
				if err := openVRP1TrustedInto(sc.levelBuf[b], &sc.levelView[b]); err != nil {
					return err
				}
				next = &sc.levelView[b]
			}
			if err := v.inRecurse(keys[:mid], next, b-1, sc, addLeaf); err != nil {
				return err
			}
		}
	}
	// Right branch: bit b == 1.
	if mid < len(keys) {
		if withB > 0 {
			next := cur
			if withB < cur.Count() {
				var err error
				sc.levelBuf[b], err = AndInto(sc.levelBuf[b][:0], cur, &v.slices[b], &sc.rp)
				if err != nil {
					return err
				}
				if err := openVRP1TrustedInto(sc.levelBuf[b], &sc.levelView[b]); err != nil {
					return err
				}
				next = &sc.levelView[b]
			}
			if err := v.inRecurse(keys[mid:], next, b-1, sc, addLeaf); err != nil {
				return err
			}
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
	} else {
		sc.groupTmp, err = AndInto(sc.groupTmp[:0], &v.ebm, mask, &sc.rp)
		if err != nil {
			return err
		}
		if err := openVRP1TrustedInto(sc.groupTmp, &sc.groupV); err != nil {
			return err
		}
		root = &sc.groupV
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
			sc.levelBuf[b], err = AndNotInto(sc.levelBuf[b][:0], cur, &v.slices[b], &sc.rp)
			if err != nil {
				return false, err
			}
			if err := openVRP1TrustedInto(sc.levelBuf[b], &sc.levelView[b]); err != nil {
				return false, err
			}
			next = &sc.levelView[b]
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
			sc.levelBuf[b], err = AndInto(sc.levelBuf[b][:0], cur, &v.slices[b], &sc.rp)
			if err != nil {
				return false, err
			}
			if err := openVRP1TrustedInto(sc.levelBuf[b], &sc.levelView[b]); err != nil {
				return false, err
			}
			next = &sc.levelView[b]
		}
		cont, err := v.groupRecurse(next, prefix|(uint64(1)<<uint(b)), b-1, agg, sc, emit)
		if err != nil || !cont {
			return false, err
		}
	}
	return true, nil
}
