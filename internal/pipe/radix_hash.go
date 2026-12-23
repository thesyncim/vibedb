package pipe

import (
	"math/bits"
)

const (
	radixBits      = 8
	radixParts     = 1 << radixBits // 256 L1-friendly partitions
	radixShift     = 64 - radixBits
	radixWCBSlots  = 8 // 8 x 8B = 64B cacheline burst per bucket
	radixSmallGate = 2048

	swarLo uint64 = 0x0101010101010101
	swar7F uint64 = 0x7f7f7f7f7f7f7f7f
)

// radixHash64 computes a fast, well-avalanched 64-bit hash using two multiplies.
func radixHash64(k int64) uint64 {
	x := uint64(k)
	x ^= x >> 30
	x *= 0xd6e8feb86659fd93
	x ^= x >> 32
	x *= 0xd6e8feb86659fd93
	x ^= x >> 32
	return x
}

// swarTag returns a non-zero 7-bit fingerprint in [1, 127].
func swarTag(h uint64) uint8 {
	return uint8((h>>48)&0x7f) | 1
}

// swarMatchTag returns bit 7 set in each byte of ctrl equal to tag (tag in 1..127).
// Because every byte in ctrl and tag has bit 7 == 0, adding swar7F never carries
// across byte boundaries: false positives and false negatives are impossible.
func swarMatchTag(ctrl uint64, tag uint8) uint64 {
	x := ctrl ^ (uint64(tag) * swarLo)
	return ^((x + swar7F) | x | swar7F)
}

// swarMatchEmpty returns bit 7 set in each empty (0x00) byte of ctrl.
func swarMatchEmpty(ctrl uint64) uint64 {
	return ^((ctrl + swar7F) | ctrl | swar7F)
}

func setCtrlByte(ctrl []uint64, slot int, tag uint8) {
	w := slot >> 3
	sh := uint((slot & 7) << 3)
	ctrl[w] = (ctrl[w] &^ (uint64(0xff) << sh)) | (uint64(tag) << sh)
}

func nextPow2(n int) int {
	if n < 8 {
		return 8
	}
	return 1 << bits.Len(uint(n-1))
}

// GroupAgg holds the aggregated COUNT/SUM/MIN/MAX for one distinct int64 group key.
// All fields are scalar (zero GC pointers).
type GroupAgg struct {
	Key   int64
	Count int64
	Sum   int64
	Min   int64
	Max   int64
}

// JoinPair identifies one matched (BuildRow, ProbeRow) index pair from an equi-join.
type JoinPair struct {
	BuildRow uint32
	ProbeRow uint32
}

// RadixGroupScratch holds reusable, pointer-free write-combining buffers,
// partition scatter slabs, and an L2-resident Swiss-tag hash table.
// Reusing a RadixGroupScratch across calls yields 0 B/op, 0 allocs/op warm.
// Not safe for concurrent use by multiple goroutines.
type RadixGroupScratch struct {
	counts   [radixParts]int
	offsets  [radixParts]int
	cursors  [radixParts]int
	wcbLen   [radixParts]uint8
	wcbKeys  [radixParts][radixWCBSlots]int64
	wcbVals  [radixParts][radixWCBSlots]int64
	partKeys []int64
	partVals []int64

	ctrl    []uint64
	tabKeys []int64
	tabOut  []int32 // index into Groups
	Groups  []GroupAgg
}

func (sc *RadixGroupScratch) ensureScatter(n int) {
	if cap(sc.partKeys) < n {
		sc.partKeys = make([]int64, n)
		sc.partVals = make([]int64, n)
	} else {
		sc.partKeys = sc.partKeys[:n]
		sc.partVals = sc.partVals[:n]
	}
}

func (sc *RadixGroupScratch) ensureTable(capSlots int) int {
	// Ensure at least 8 slots per control word and <= 50% load factor.
	slots := nextPow2(capSlots * 2)
	groups := slots >> 3
	if cap(sc.ctrl) < groups {
		sc.ctrl = make([]uint64, groups)
		sc.tabKeys = make([]int64, slots)
		sc.tabOut = make([]int32, slots)
	} else {
		sc.ctrl = sc.ctrl[:groups]
		sc.tabKeys = sc.tabKeys[:slots]
		sc.tabOut = sc.tabOut[:slots]
	}
	clear(sc.ctrl)
	return slots
}

func (sc *RadixGroupScratch) growTable(oldSlots int) int {
	newSlots := oldSlots * 2
	oldGroups := oldSlots >> 3
	oldCtrl := make([]uint64, oldGroups)
	copy(oldCtrl, sc.ctrl)
	oldKeys := make([]int64, oldSlots)
	copy(oldKeys, sc.tabKeys)
	oldOut := make([]int32, oldSlots)
	copy(oldOut, sc.tabOut)

	sc.ensureTable(newSlots / 2)
	mask := uint64(len(sc.ctrl) - 1)
	for g := range oldGroups {
		c := oldCtrl[g]
		for slot := range 8 {
			tag := uint8(c >> uint(slot*8))
			if tag == 0 {
				continue
			}
			idx := g*8 + slot
			k := oldKeys[idx]
			out := oldOut[idx]
			ng := radixHash64(k) & mask
			for {
				em := swarMatchEmpty(sc.ctrl[ng])
				if em != 0 {
					tz := bits.TrailingZeros64(em) >> 3
					ns := int(ng)*8 + tz
					setCtrlByte(sc.ctrl, ns, tag)
					sc.tabKeys[ns] = k
					sc.tabOut[ns] = out
					break
				}
				ng = (ng + 1) & mask
			}
		}
	}
	return len(sc.tabKeys)
}

func (sc *RadixGroupScratch) aggregatePartition(keys, vals []int64) {
	if len(keys) == 0 {
		return
	}
	slots := sc.ensureTable(len(keys))
	gMask := uint64((slots >> 3) - 1)
	used := 0
	limit := slots >> 1

	for i, k := range keys {
		v := vals[i]
		if used >= limit {
			slots = sc.growTable(slots)
			gMask = uint64((slots >> 3) - 1)
			limit = slots >> 1
		}
		h := radixHash64(k)
		tag := swarTag(h)
		g := h & gMask
		for {
			cw := sc.ctrl[g]
			m := swarMatchTag(cw, tag)
			for m != 0 {
				tz := bits.TrailingZeros64(m) >> 3
				slot := int(g)*8 + tz
				if sc.tabKeys[slot] == k {
					ga := &sc.Groups[sc.tabOut[slot]]
					ga.Count++
					ga.Sum += v
					if v < ga.Min {
						ga.Min = v
					}
					if v > ga.Max {
						ga.Max = v
					}
					goto nextRow
				}
				m &= m - 1
			}
			if em := swarMatchEmpty(cw); em != 0 {
				tz := bits.TrailingZeros64(em) >> 3
				slot := int(g)*8 + tz
				setCtrlByte(sc.ctrl, slot, tag)
				sc.tabKeys[slot] = k
				sc.tabOut[slot] = int32(len(sc.Groups))
				sc.Groups = append(sc.Groups, GroupAgg{
					Key:   k,
					Count: 1,
					Sum:   v,
					Min:   v,
					Max:   v,
				})
				used++
				break
			}
			g = (g + 1) & gMask
		}
	nextRow:
	}
}

// RadixGroupSumInto computes exact COUNT/SUM/MIN/MAX per distinct int64 key
// using a 256-way L1 cacheline write-combining radix scatter followed by an
// L2-resident 8-way SWAR Swiss-tag hash table. Allocates 0 B/op, 0 allocs/op warm.
func RadixGroupSumInto(keys, vals []int64, sc *RadixGroupScratch) []GroupAgg {
	n := min(len(keys), len(vals))
	sc.Groups = sc.Groups[:0]
	if n == 0 {
		return sc.Groups
	}
	if n <= radixSmallGate {
		sc.aggregatePartition(keys[:n], vals[:n])
		return sc.Groups
	}

	sc.ensureScatter(n)
	clear(sc.counts[:])
	for i := range n {
		p := radixHash64(keys[i]) >> radixShift
		sc.counts[p]++
	}
	off := 0
	for p := range radixParts {
		sc.offsets[p] = off
		sc.cursors[p] = off
		sc.wcbLen[p] = 0
		off += sc.counts[p]
	}

	// Pass 1: 8-slot (64B) cacheline write-combining scatter into 256 partitions.
	for i := range n {
		k := keys[i]
		v := vals[i]
		p := int(radixHash64(k) >> radixShift)
		wl := sc.wcbLen[p]
		sc.wcbKeys[p][wl] = k
		sc.wcbVals[p][wl] = v
		wl++
		if wl == radixWCBSlots {
			dst := sc.cursors[p]
			copy(sc.partKeys[dst:dst+radixWCBSlots], sc.wcbKeys[p][:])
			copy(sc.partVals[dst:dst+radixWCBSlots], sc.wcbVals[p][:])
			sc.cursors[p] = dst + radixWCBSlots
			wl = 0
		}
		sc.wcbLen[p] = wl
	}
	// Flush partial write-combining buffers.
	for p := range radixParts {
		if wl := int(sc.wcbLen[p]); wl > 0 {
			dst := sc.cursors[p]
			copy(sc.partKeys[dst:dst+wl], sc.wcbKeys[p][:wl])
			copy(sc.partVals[dst:dst+wl], sc.wcbVals[p][:wl])
			sc.cursors[p] = dst + wl
			sc.wcbLen[p] = 0
		}
	}

	// Pass 2: aggregate each L2-resident partition independently.
	for p := range radixParts {
		cnt := sc.counts[p]
		if cnt == 0 {
			continue
		}
		s := sc.offsets[p]
		sc.aggregatePartition(sc.partKeys[s:s+cnt], sc.partVals[s:s+cnt])
	}
	return sc.Groups
}

// RadixJoinScratch holds reusable, pointer-free buffers for cache-resident
// 256-way WCB radix-partitioned SWAR equi-joins.
// Reusing RadixJoinScratch across calls yields 0 B/op, 0 allocs/op warm.
// Not safe for concurrent use by multiple goroutines.
type RadixJoinScratch struct {
	bCounts   [radixParts]int
	bOffsets  [radixParts]int
	bCursors  [radixParts]int
	pCounts   [radixParts]int
	pOffsets  [radixParts]int
	pCursors  [radixParts]int
	wcbLen    [radixParts]uint8
	wcbKeys   [radixParts][radixWCBSlots]int64
	wcbRows   [radixParts][radixWCBSlots]uint32
	buildKeys []int64
	buildRows []uint32
	probeKeys []int64
	probeRows []uint32

	ctrl    []uint64
	tabKeys []int64
	tabRows []uint32
	Pairs   []JoinPair
}

func (sc *RadixJoinScratch) ensureJoinTable(capSlots int) int {
	slots := nextPow2(capSlots * 2)
	groups := slots >> 3
	if cap(sc.ctrl) < groups {
		sc.ctrl = make([]uint64, groups)
		sc.tabKeys = make([]int64, slots)
		sc.tabRows = make([]uint32, slots)
	} else {
		sc.ctrl = sc.ctrl[:groups]
		sc.tabKeys = sc.tabKeys[:slots]
		sc.tabRows = sc.tabRows[:slots]
	}
	clear(sc.ctrl)
	return slots
}

func (sc *RadixJoinScratch) scatterSide(keys []int64, counts, offsets, cursors *[radixParts]int, dstKeys *[]int64, dstRows *[]uint32) {
	n := len(keys)
	if cap(*dstKeys) < n {
		*dstKeys = make([]int64, n)
		*dstRows = make([]uint32, n)
	} else {
		*dstKeys = (*dstKeys)[:n]
		*dstRows = (*dstRows)[:n]
	}
	clear(counts[:])
	for i := range n {
		counts[radixHash64(keys[i])>>radixShift]++
	}
	off := 0
	for p := range radixParts {
		offsets[p] = off
		cursors[p] = off
		sc.wcbLen[p] = 0
		off += counts[p]
	}
	dk := *dstKeys
	dr := *dstRows
	for i := range n {
		k := keys[i]
		p := int(radixHash64(k) >> radixShift)
		wl := sc.wcbLen[p]
		sc.wcbKeys[p][wl] = k
		sc.wcbRows[p][wl] = uint32(i)
		wl++
		if wl == radixWCBSlots {
			dst := cursors[p]
			copy(dk[dst:dst+radixWCBSlots], sc.wcbKeys[p][:])
			copy(dr[dst:dst+radixWCBSlots], sc.wcbRows[p][:])
			cursors[p] = dst + radixWCBSlots
			wl = 0
		}
		sc.wcbLen[p] = wl
	}
	for p := range radixParts {
		if wl := int(sc.wcbLen[p]); wl > 0 {
			dst := cursors[p]
			copy(dk[dst:dst+wl], sc.wcbKeys[p][:wl])
			copy(dr[dst:dst+wl], sc.wcbRows[p][:wl])
			cursors[p] = dst + wl
			sc.wcbLen[p] = 0
		}
	}
}

func (sc *RadixJoinScratch) joinPartition(bKeys []int64, bRows []uint32, pKeys []int64, pRows []uint32, emit bool) int64 {
	if len(bKeys) == 0 || len(pKeys) == 0 {
		return 0
	}
	slots := sc.ensureJoinTable(len(bKeys))
	gMask := uint64((slots >> 3) - 1)

	for i, k := range bKeys {
		h := radixHash64(k)
		tag := swarTag(h)
		g := h & gMask
		var row uint32
		if bRows != nil {
			row = bRows[i]
		} else {
			row = uint32(i)
		}
		for {
			if em := swarMatchEmpty(sc.ctrl[g]); em != 0 {
				tz := bits.TrailingZeros64(em) >> 3
				slot := int(g)*8 + tz
				setCtrlByte(sc.ctrl, slot, tag)
				sc.tabKeys[slot] = k
				sc.tabRows[slot] = row
				break
			}
			g = (g + 1) & gMask
		}
	}

	var matched int64
	for i, k := range pKeys {
		h := radixHash64(k)
		tag := swarTag(h)
		g := h & gMask
		var pRow uint32
		if pRows != nil {
			pRow = pRows[i]
		} else {
			pRow = uint32(i)
		}
		for {
			cw := sc.ctrl[g]
			m := swarMatchTag(cw, tag)
			for m != 0 {
				tz := bits.TrailingZeros64(m) >> 3
				slot := int(g)*8 + tz
				if sc.tabKeys[slot] == k {
					matched++
					if emit {
						sc.Pairs = append(sc.Pairs, JoinPair{
							BuildRow: sc.tabRows[slot],
							ProbeRow: pRow,
						})
					}
				}
				m &= m - 1
			}
			if swarMatchEmpty(cw) != 0 {
				break
			}
			g = (g + 1) & gMask
		}
	}
	return matched
}

// HashJoinInto executes a cache-resident inner equi-join on int64 keys using
// 256-way WCB radix partitioning and 8-way SWAR Swiss-tag probing.
// Allocates 0 B/op, 0 allocs/op warm when sc.Pairs has sufficient capacity.
func HashJoinInto(buildKeys, probeKeys []int64, sc *RadixJoinScratch) []JoinPair {
	sc.Pairs = sc.Pairs[:0]
	if len(buildKeys) == 0 || len(probeKeys) == 0 {
		return sc.Pairs
	}
	if len(buildKeys) <= radixSmallGate && len(probeKeys) <= radixSmallGate {
		sc.joinPartition(buildKeys, nil, probeKeys, nil, true)
		return sc.Pairs
	}
	sc.scatterSide(buildKeys, &sc.bCounts, &sc.bOffsets, &sc.bCursors, &sc.buildKeys, &sc.buildRows)
	sc.scatterSide(probeKeys, &sc.pCounts, &sc.pOffsets, &sc.pCursors, &sc.probeKeys, &sc.probeRows)
	for p := range radixParts {
		bc, pc := sc.bCounts[p], sc.pCounts[p]
		if bc == 0 || pc == 0 {
			continue
		}
		bo, po := sc.bOffsets[p], sc.pOffsets[p]
		sc.joinPartition(sc.buildKeys[bo:bo+bc], sc.buildRows[bo:bo+bc], sc.probeKeys[po:po+pc], sc.probeRows[po:po+pc], true)
	}
	return sc.Pairs
}

// HashJoinCountInto executes the same radix-partitioned SWAR equi-join while
// returning only the exact match count (zero pair materialization overhead).
func HashJoinCountInto(buildKeys, probeKeys []int64, sc *RadixJoinScratch) int64 {
	if len(buildKeys) == 0 || len(probeKeys) == 0 {
		return 0
	}
	if len(buildKeys) <= radixSmallGate && len(probeKeys) <= radixSmallGate {
		return sc.joinPartition(buildKeys, nil, probeKeys, nil, false)
	}
	sc.scatterSide(buildKeys, &sc.bCounts, &sc.bOffsets, &sc.bCursors, &sc.buildKeys, &sc.buildRows)
	sc.scatterSide(probeKeys, &sc.pCounts, &sc.pOffsets, &sc.pCursors, &sc.probeKeys, &sc.probeRows)
	var total int64
	for p := range radixParts {
		bc, pc := sc.bCounts[p], sc.pCounts[p]
		if bc == 0 || pc == 0 {
			continue
		}
		bo, po := sc.bOffsets[p], sc.pOffsets[p]
		total += sc.joinPartition(sc.buildKeys[bo:bo+bc], sc.buildRows[bo:bo+bc], sc.probeKeys[po:po+pc], sc.probeRows[po:po+pc], false)
	}
	return total
}
