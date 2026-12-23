package pipe

import (
	"math/bits"
)

const (
	fastParts    = 1 << 8 // 256 L1-friendly WCB buckets (32 KiB total WCBs)
	fastShift    = 64 - 8
	fastWCBSlots = 8 // 8 x 8B = 64B cacheline burst per bucket
)

// fastHash64 is a single-multiply SplitMix64 finalizer step with strong bit
// avalanche across both top radix bits and low table index bits.
func fastHash64(k int64) uint64 {
	x := uint64(k)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	return x ^ (x >> 27)
}

// fastAggSlot keeps all fields for one group in a single 40-byte AoS entry so
// every duplicate probe hit touches 1 cache line instead of 4 separate arrays.
// All fields are scalar (zero GC pointers).
type fastAggSlot struct {
	key   int64
	sum   int64
	min   int64
	max   int64
	count int64
}

// FastRadixPartScratch holds a single reusable, cache-resident inline SWAR
// aggregation table. Callers may give each worker its own FastRadixPartScratch
// to aggregate disjoint partitions concurrently with zero locks and
// 0 B/op, 0 allocs/op warm.
type FastRadixPartScratch struct {
	ctrl     []uint64
	slots    []fastAggSlot
	growCtrl []uint64
	growSlot []fastAggSlot
}

// FastRadixScratch holds 256-way L1 cacheline write-combining scatter buffers,
// output Groups slice, and a default single-threaded FastRadixPartScratch.
// Not safe for concurrent use on the same instance.
type FastRadixScratch struct {
	counts      [fastParts]int
	offsets     [fastParts]int
	cursors     [fastParts]int
	wcbLen      [fastParts]uint8
	wcbKeys     [fastParts][fastWCBSlots]int64
	wcbVals     [fastParts][fastWCBSlots]int64
	partKeys    []int64
	partVals    []int64
	partScratch FastRadixPartScratch
	Groups      []GroupAgg
}

// PartitionCount returns the number of disjoint partitions (256) produced by
// ScatterInto for lock-free caller-driven parallel aggregation.
func (sc *FastRadixScratch) PartitionCount() int {
	return fastParts
}

// PartitionSize returns the row count residing in partition p.
func (sc *FastRadixScratch) PartitionSize(p int) int {
	if p < 0 || p >= fastParts {
		return 0
	}
	return sc.counts[p]
}

// ScatterInto performs a 4-way loop-unrolled 256-way L1 cacheline write-combining
// radix scatter over keys and vals. Once ScatterInto returns, callers may
// aggregate disjoint partitions via AggregatePartitionInto concurrently with zero
// locks. Allocates 0 B/op, 0 allocs/op warm.
func (sc *FastRadixScratch) ScatterInto(keys, vals []int64) int {
	n := min(len(keys), len(vals))
	if n == 0 {
		clear(sc.counts[:])
		clear(sc.offsets[:])
		return 0
	}
	if cap(sc.partKeys) < n {
		sc.partKeys = make([]int64, n)
		sc.partVals = make([]int64, n)
	} else {
		sc.partKeys = sc.partKeys[:n]
		sc.partVals = sc.partVals[:n]
	}

	clear(sc.counts[:])
	// 4-way unrolled histogram pass.
	i := 0
	for ; i+3 < n; i += 4 {
		sc.counts[fastHash64(keys[i])>>fastShift]++
		sc.counts[fastHash64(keys[i+1])>>fastShift]++
		sc.counts[fastHash64(keys[i+2])>>fastShift]++
		sc.counts[fastHash64(keys[i+3])>>fastShift]++
	}
	for ; i < n; i++ {
		sc.counts[fastHash64(keys[i])>>fastShift]++
	}

	off := 0
	for p := range fastParts {
		sc.offsets[p] = off
		sc.cursors[p] = off
		sc.wcbLen[p] = 0
		off += sc.counts[p]
	}

	// 4-way unrolled 64B cacheline WCB scatter pass.
	i = 0
	for ; i+3 < n; i += 4 {
		sc.push(keys[i], vals[i])
		sc.push(keys[i+1], vals[i+1])
		sc.push(keys[i+2], vals[i+2])
		sc.push(keys[i+3], vals[i+3])
	}
	for ; i < n; i++ {
		sc.push(keys[i], vals[i])
	}
	for p := range fastParts {
		if wl := int(sc.wcbLen[p]); wl > 0 {
			dst := sc.cursors[p]
			copy(sc.partKeys[dst:dst+wl], sc.wcbKeys[p][:wl])
			copy(sc.partVals[dst:dst+wl], sc.wcbVals[p][:wl])
			sc.cursors[p] = dst + wl
			sc.wcbLen[p] = 0
		}
	}
	return n
}

func (sc *FastRadixScratch) push(k, v int64) {
	p := int(fastHash64(k) >> fastShift)
	wl := sc.wcbLen[p]
	sc.wcbKeys[p][wl] = k
	sc.wcbVals[p][wl] = v
	wl++
	if wl == fastWCBSlots {
		dst := sc.cursors[p]
		copy(sc.partKeys[dst:dst+fastWCBSlots], sc.wcbKeys[p][:])
		copy(sc.partVals[dst:dst+fastWCBSlots], sc.wcbVals[p][:])
		sc.cursors[p] = dst + fastWCBSlots
		wl = 0
	}
	sc.wcbLen[p] = wl
}

func (psc *FastRadixPartScratch) ensureTable(capSlots int) int {
	slots := nextPow2(capSlots)
	groups := slots >> 3
	if cap(psc.ctrl) < groups {
		psc.ctrl = make([]uint64, groups)
		psc.slots = make([]fastAggSlot, slots)
	} else {
		psc.ctrl = psc.ctrl[:groups]
		psc.slots = psc.slots[:slots]
	}
	clear(psc.ctrl)
	return slots
}

func (psc *FastRadixPartScratch) growTable(oldSlots int) int {
	newSlots := oldSlots * 2
	oldGroups := oldSlots >> 3
	if cap(psc.growCtrl) < oldGroups {
		psc.growCtrl = make([]uint64, oldGroups)
		psc.growSlot = make([]fastAggSlot, oldSlots)
	} else {
		psc.growCtrl = psc.growCtrl[:oldGroups]
		psc.growSlot = psc.growSlot[:oldSlots]
	}
	copy(psc.growCtrl, psc.ctrl)
	copy(psc.growSlot, psc.slots)

	psc.ensureTable(newSlots)
	gMask := uint64(len(psc.ctrl) - 1)
	for g := range oldGroups {
		c := psc.growCtrl[g]
		for slot := range 8 {
			tag := uint8(c >> uint(slot*8))
			if tag == 0 {
				continue
			}
			entry := psc.growSlot[g*8+slot]
			ng := fastHash64(entry.key) & gMask
			for {
				if em := swarMatchEmpty(psc.ctrl[ng]); em != 0 {
					tz := bits.TrailingZeros64(em) >> 3
					ns := int(ng)*8 + tz
					setCtrlByte(psc.ctrl, ns, tag)
					psc.slots[ns] = entry
					break
				}
				ng = (ng + 1) & gMask
			}
		}
	}
	return len(psc.slots)
}

func (psc *FastRadixPartScratch) aggregateSub(keys, vals []int64, dst []GroupAgg) []GroupAgg {
	n := len(keys)
	if n == 0 {
		return dst
	}
	slots := psc.ensureTable(max(128, n))
	gMask := uint64((slots >> 3) - 1)
	used := 0
	limit := slots - (slots >> 2) // 75% load factor

	for i, k := range keys {
		v := vals[i]
		if used >= limit {
			slots = psc.growTable(slots)
			gMask = uint64((slots >> 3) - 1)
			limit = slots - (slots >> 2)
		}
		h := fastHash64(k)
		tag := swarTag(h)
		g := h & gMask
		for {
			cw := psc.ctrl[g]
			m := swarMatchTag(cw, tag)
			for m != 0 {
				tz := bits.TrailingZeros64(m) >> 3
				idx := int(g)*8 + tz
				s := &psc.slots[idx]
				if s.key == k {
					s.count++
					s.sum += v
					if v < s.min {
						s.min = v
					}
					if v > s.max {
						s.max = v
					}
					goto nextRow
				}
				m &= m - 1
			}
			if em := swarMatchEmpty(cw); em != 0 {
				tz := bits.TrailingZeros64(em) >> 3
				idx := int(g)*8 + tz
				setCtrlByte(psc.ctrl, idx, tag)
				psc.slots[idx] = fastAggSlot{
					key:   k,
					sum:   v,
					min:   v,
					max:   v,
					count: 1,
				}
				used++
				break
			}
			g = (g + 1) & gMask
		}
	nextRow:
	}

	// Sequential drain of occupied slots into caller's output slice.
	for g, cw := range psc.ctrl {
		for cw != 0 {
			tz := bits.TrailingZeros64(cw) >> 3
			s := psc.slots[g*8+tz]
			dst = append(dst, GroupAgg{
				Key:   s.key,
				Count: s.count,
				Sum:   s.sum,
				Min:   s.min,
				Max:   s.max,
			})
			cw &^= uint64(0xff) << uint(tz*8)
		}
	}
	return dst
}

// AggregatePartitionInto aggregates partition p using a caller-owned
// FastRadixPartScratch and appends the exact GroupAgg entries to dst.
// Safe to call concurrently for distinct partition indices p with distinct psc
// and dst slices (zero locks, zero goroutines, 0 B/op, 0 allocs/op warm).
func (sc *FastRadixScratch) AggregatePartitionInto(p int, dst []GroupAgg, psc *FastRadixPartScratch) []GroupAgg {
	if p < 0 || p >= fastParts {
		return dst
	}
	cnt := sc.counts[p]
	if cnt == 0 {
		return dst
	}
	off := sc.offsets[p]
	return psc.aggregateSub(sc.partKeys[off:off+cnt], sc.partVals[off:off+cnt], dst)
}

// FastRadixGroupSumInto computes exact COUNT/SUM/MIN/MAX per distinct int64 key
// using 256-way L1 cacheline write-combining radix partitioning and an inline
// cache-resident AoS carry-free SWAR Swiss-tag table (single scatter pass,
// 1 cacheline per hit, sequential output drain). Allocates 0 B/op, 0 allocs/op warm.
func FastRadixGroupSumInto(keys, vals []int64, sc *FastRadixScratch) []GroupAgg {
	n := min(len(keys), len(vals))
	sc.Groups = sc.Groups[:0]
	if n == 0 {
		return sc.Groups
	}
	if n <= radixSmallGate {
		sc.Groups = sc.partScratch.aggregateSub(keys[:n], vals[:n], sc.Groups)
		return sc.Groups
	}
	sc.ScatterInto(keys[:n], vals[:n])
	for p := range fastParts {
		sc.Groups = sc.AggregatePartitionInto(p, sc.Groups, &sc.partScratch)
	}
	return sc.Groups
}
