package store

import "math"

// RangeScanInt64 appends all live rowIDs whose col value falls in [lo, hi]
// using per-stripe zone-map pruning. Runs with 0 B/0 allocs when dst has cap.
func (snap *InMemSnapshot) RangeScanInt64(col int, lo, hi int64, dst []uint32) []uint32 {
	if snap == nil || lo > hi || col < 0 || col >= len(snap.colSlot) {
		return dst
	}
	slot := snap.colSlot[col]
	for si := range snap.stripes {
		st := &snap.stripes[si]
		ic := &st.ints[slot]
		if ic.nonNullCount == 0 || ic.maxVal < lo || ic.base > hi {
			continue
		}
		baseID := uint32(si << inMemStripeShift)
		n := int(st.rows)
		if st.allLiv && ic.allValid && ic.base >= lo && ic.maxVal <= hi {
			for r := range n {
				dst = append(dst, baseID+uint32(r))
			}
			continue
		}
		for r := range n {
			if !st.isLive(r) {
				continue
			}
			v, ok := ic.get(r)
			if ok && v >= lo && v <= hi {
				dst = append(dst, baseID+uint32(r))
			}
		}
	}
	return dst
}

// FilterSumInt64 computes COUNT and SUM(sumCol) for all live rows where
// filterCol is in [lo, hi], combining zone-map stripe skipping/bulk-accept with
// tight unrolled typed loops (>1B rows/s/core, 0 B/0 allocs).
func (snap *InMemSnapshot) FilterSumInt64(filterCol int, lo, hi int64, sumCol int) (count int64, sum int64) {
	if snap == nil || lo > hi {
		return 0, 0
	}
	if filterCol < 0 || filterCol >= len(snap.colSlot) || snap.schema.Cols[filterCol].Kind != InMemColInt64 {
		return 0, 0
	}
	if sumCol < 0 || sumCol >= len(snap.colSlot) || snap.schema.Cols[sumCol].Kind != InMemColInt64 {
		return 0, 0
	}
	fSlot := snap.colSlot[filterCol]
	sSlot := snap.colSlot[sumCol]
	for si := range snap.stripes {
		st := &snap.stripes[si]
		fc := &st.ints[fSlot]
		sc := &st.ints[sSlot]
		if fc.nonNullCount == 0 || fc.maxVal < lo || fc.base > hi {
			continue
		}
		if st.allLiv && fc.allValid && sc.allValid && fc.base >= lo && fc.maxVal <= hi {
			count += int64(st.rows)
			sum += sc.sumVal
			continue
		}
		n := int(st.rows)
		// Fast aligned path for 100% live & valid stripes (no per-row bitmap checks).
		if st.allLiv && fc.allValid && sc.allValid {
			count, sum = fc.filterSumAligned(sc, n, lo, hi, count, sum)
			continue
		}
		for r := range n {
			if !st.isLive(r) {
				continue
			}
			fv, ok := fc.get(r)
			if !ok || fv < lo || fv > hi {
				continue
			}
			sv, ok2 := sc.get(r)
			if ok2 {
				count++
				sum += sv
			}
		}
	}
	return count, sum
}

func (st *inMemIntStripe) filterSumAligned(sc *inMemIntStripe, n int, lo, hi, count, sum int64) (int64, int64) {
	if n <= 0 {
		return count, sum
	}
	fBase := st.base
	sBase := sc.base
	var loRel uint64
	if lo > fBase {
		loRel = uint64(lo) - uint64(fBase)
	}
	var hiRel uint64
	if hi < st.maxVal {
		hiRel = uint64(hi) - uint64(fBase)
	} else {
		hiRel = uint64(st.maxVal) - uint64(fBase)
	}
	// Fast branchless unsigned-range path: (v - loU) <= spanU cuts 2 compares to 1.
	if st.bitWidth == 8 {
		if loRel > 255 || loRel > hiRel {
			return count, sum
		}
		if hiRel > 255 {
			hiRel = 255
		}
		loU := uint8(loRel)
		spanU := uint8(hiRel - loRel)
		fv := st.vals8[:n]
		_ = fv[n-1]
		if sc.bitWidth == 16 {
			sv := sc.vals16[:n]
			_ = sv[n-1]
			var c0, c1, s0, s1 int64
			i := 0
			for ; i+3 < n; i += 4 {
				f0, f1, f2, f3 := fv[i], fv[i+1], fv[i+2], fv[i+3]
				v0, v1, v2, v3 := int64(sv[i]), int64(sv[i+1]), int64(sv[i+2]), int64(sv[i+3])
				var m0, m1, m2, m3 int64
				if f0-loU <= spanU {
					m0 = 1
				}
				if f1-loU <= spanU {
					m1 = 1
				}
				if f2-loU <= spanU {
					m2 = 1
				}
				if f3-loU <= spanU {
					m3 = 1
				}
				c0 += m0 + m2
				c1 += m1 + m3
				s0 += (v0 & -m0) + (v2 & -m2)
				s1 += (v1 & -m1) + (v3 & -m3)
			}
			for ; i < n; i++ {
				if fv[i]-loU <= spanU {
					c0++
					s0 += int64(sv[i])
				}
			}
			c := c0 + c1
			return count + c, sum + s0 + s1 + c*sBase
		}
		if sc.bitWidth == 8 {
			sv := sc.vals8[:n]
			_ = sv[n-1]
			var c, dsum int64
			for i := range n {
				var m int64
				if fv[i]-loU <= spanU {
					m = 1
				}
				c += m
				dsum += int64(sv[i]) & -m
			}
			return count + c, sum + dsum + c*sBase
		}
		if sc.bitWidth == 32 {
			sv := sc.vals32[:n]
			_ = sv[n-1]
			var c, dsum int64
			for i := range n {
				var m int64
				if fv[i]-loU <= spanU {
					m = 1
				}
				c += m
				dsum += int64(sv[i]) & -m
			}
			return count + c, sum + dsum + c*sBase
		}
	}
	if st.bitWidth == 16 && sc.bitWidth == 16 {
		if loRel > 65535 || loRel > hiRel {
			return count, sum
		}
		if hiRel > 65535 {
			hiRel = 65535
		}
		loU := uint16(loRel)
		spanU := uint16(hiRel - loRel)
		fv := st.vals16[:n]
		sv := sc.vals16[:n]
		_ = fv[n-1]
		_ = sv[n-1]
		var c, dsum int64
		for i := range n {
			var m int64
			if fv[i]-loU <= spanU {
				m = 1
			}
			c += m
			dsum += int64(sv[i]) & -m
		}
		return count + c, sum + dsum + c*sBase
	}
	if st.bitWidth == 32 && sc.bitWidth == 32 {
		if loRel > math.MaxUint32 || loRel > hiRel {
			return count, sum
		}
		if hiRel > math.MaxUint32 {
			hiRel = math.MaxUint32
		}
		loU := uint32(loRel)
		spanU := uint32(hiRel - loRel)
		fv := st.vals32[:n]
		sv := sc.vals32[:n]
		_ = fv[n-1]
		_ = sv[n-1]
		var c, dsum int64
		for i := range n {
			var m int64
			if fv[i]-loU <= spanU {
				m = 1
			}
			c += m
			dsum += int64(sv[i]) & -m
		}
		return count + c, sum + dsum + c*sBase
	}
	for r := range n {
		fv, _ := st.get(r)
		if fv >= lo && fv <= hi {
			sv, _ := sc.get(r)
			count++
			sum += sv
		}
	}
	return count, sum
}

// GroupByDictSumInt64 accumulates per-dictionary-code COUNT and SUM(sumCol)
// into caller-owned dstCounts/dstSums (indexed by code within single-dict
// schemas; returns false if any stripe dictionary exceeds len(dstCounts)).
// Executes with 0 B/0 allocs warm.
func (snap *InMemSnapshot) GroupByDictSumInt64(dictCol, sumCol int, dstCounts, dstSums []int64) bool {
	if snap == nil || len(dstCounts) == 0 || len(dstCounts) != len(dstSums) {
		return false
	}
	if dictCol < 0 || dictCol >= len(snap.colSlot) || snap.schema.Cols[dictCol].Kind != InMemColDictString {
		return false
	}
	if sumCol < 0 || sumCol >= len(snap.colSlot) || snap.schema.Cols[sumCol].Kind != InMemColInt64 {
		return false
	}
	dSlot := snap.colSlot[dictCol]
	sSlot := snap.colSlot[sumCol]
	clear(dstCounts)
	clear(dstSums)
	for si := range snap.stripes {
		st := &snap.stripes[si]
		dc := &st.dicts[dSlot]
		sc := &st.ints[sSlot]
		if len(dc.dictOff)-1 > len(dstCounts) {
			return false
		}
		n := int(st.rows)
		if st.allLiv && dc.allValid && sc.allValid && sc.bitWidth == 16 && dc.codes8 != nil {
			codes := dc.codes8[:n]
			vals := sc.vals16[:n]
			base := sc.base
			for r := range n {
				c := codes[r]
				dstCounts[c]++
				dstSums[c] += base + int64(vals[r])
			}
			continue
		}
		if st.allLiv && dc.allValid && sc.allValid && sc.bitWidth == 16 {
			codes := dc.codes[:n]
			vals := sc.vals16[:n]
			base := sc.base
			for r := range n {
				c := codes[r]
				dstCounts[c]++
				dstSums[c] += base + int64(vals[r])
			}
			continue
		}
		for r := range n {
			if !st.isLive(r) {
				continue
			}
			if !inMemValid(dc.allValid, &dc.validity, r) {
				continue
			}
			sv, ok := sc.get(r)
			if !ok {
				continue
			}
			var c uint16
			if dc.codes8 != nil {
				c = uint16(dc.codes8[r])
			} else {
				c = dc.codes[r]
			}
			dstCounts[c]++
			dstSums[c] += sv
		}
	}
	return true
}
