package vgraph

import (
	"math/bits"
	"slices"
)

type pushPPRSlot struct {
	nodePlusOne uint32 // 0 = empty; otherwise node + 1 (valid nodes < MaxUint32)
	p           uint32 // accumulated Q30 mass in [0, 1<<30]
	r           uint32 // residual Q30 mass in [0, 1<<30]
	degFlags    uint32 // low 28 bits = degPlusOne (0=unknown), high 4 bits = flags
}

// PushPPRScratch holds reusable sparse O(1/(alpha*epsilon)) flat-hash working
// memory for PushPPRInto. Reset clears only the touched 16-byte slots (never
// O(N)), guaranteeing 0 B/op and 0 allocs/op after warmup independent of N.
type PushPPRScratch struct {
	slots        []pushPPRSlot
	touchedSlots []uint32
	queue        []uint32
	neighBuf     []uint32
	weightBuf    []uint32
	edgeBuf      []CSREdge
	scores       []PPRScore
	lastStats    PPRStats
}

// Prepare pre-sizes sparse flat-hash scratch buffers for queries expected to
// touch up to expectedTouched distinct nodes so every subsequent PushPPRInto
// call performs zero heap allocations without allocating O(N) arrays.
func (s *PushPPRScratch) Prepare(expectedTouched int) {
	if expectedTouched < 64 {
		expectedTouched = 64
	}
	sCap := nextPow2Int(expectedTouched * 2)
	if len(s.slots) < sCap {
		s.slots = make([]pushPPRSlot, sCap)
	}
	if cap(s.touchedSlots) < expectedTouched {
		s.touchedSlots = make([]uint32, 0, expectedTouched)
	}
	qCap := nextPow2Int(expectedTouched + 1)
	if len(s.queue) < qCap {
		s.queue = make([]uint32, qCap)
	}
	if cap(s.neighBuf) < 256 {
		s.neighBuf = make([]uint32, 0, 256)
	}
	if cap(s.weightBuf) < 256 {
		s.weightBuf = make([]uint32, 0, 256)
	}
	if cap(s.edgeBuf) < 256 {
		s.edgeBuf = make([]CSREdge, 0, 256)
	}
	if cap(s.scores) < max(256, min(expectedTouched, 4096)) {
		s.scores = make([]PPRScore, 0, max(256, min(expectedTouched, 4096)))
	}
}

// LastStats returns the exact fixed-point conservation and push diagnostics
// from the most recent PushPPRInto invocation using this scratch.
func (s *PushPPRScratch) LastStats() PPRStats {
	if s == nil {
		return PPRStats{}
	}
	return s.lastStats
}

// ResetStats clears lastStats to the zero value.
func (s *PushPPRScratch) ResetStats() {
	if s != nil {
		s.lastStats = PPRStats{}
	}
}

func (s *PushPPRScratch) ensureInit() {
	if len(s.slots) == 0 {
		s.slots = make([]pushPPRSlot, 256)
	}
	if len(s.queue) == 0 {
		s.queue = make([]uint32, 128)
	}
}

func (s *PushPPRScratch) clearTouched() {
	slots := s.slots
	for _, si := range s.touchedSlots {
		slots[si] = pushPPRSlot{}
	}
	s.touchedSlots = s.touchedSlots[:0]
	s.scores = s.scores[:0]
}

// callHubLookupSafe invokes user-supplied HubLookup while ensuring that any
// panic immediately clears all touched slots in scratch so subsequent calls
// never observe dirty hash table entries.
func (sc *PushPPRScratch) callHubLookupSafe(
	slots []pushPPRSlot,
	touched []uint32,
	fn HubLookupFunc,
	u uint32,
) (res []HubVectorEntry, ok bool) {
	sc.slots = slots
	sc.touchedSlots = touched
	completed := false
	defer func() {
		if !completed {
			sc.clearTouched()
		}
	}()
	res, ok = fn(u)
	completed = true
	return res, ok
}

// pushFIFO holds the cursors for the ring owned by PushPPRScratch. It is
// passed by value when handing off the seeded queue to the CSR kernel.
type pushFIFO struct {
	head, tail, count, mask uint32
}

func (f *pushFIFO) enqueue(s *PushPPRScratch, slots []pushPPRSlot, i uint32) {
	if f.count == uint32(len(s.queue)) {
		f.grow(s)
	}
	slots[i].degFlags |= pprFlagQueued
	s.queue[f.tail] = i
	f.tail = (f.tail + 1) & f.mask
	f.count++
}

// pop returns the next slot from a nonempty ring.
func (f *pushFIFO) pop(queue []uint32) uint32 {
	i := queue[f.head]
	f.head = (f.head + 1) & f.mask
	f.count--
	return i
}

//go:noinline
func (f *pushFIFO) grow(s *PushPPRScratch) {
	queue, qHead, qCount := s.queue, f.head, f.count
	newCap := len(queue) * 2
	if newCap < 128 {
		newCap = 128
	}
	newQ := make([]uint32, newCap)
	first := len(queue) - int(qHead)
	if first >= int(qCount) {
		copy(newQ, queue[qHead:qHead+qCount])
	} else {
		copy(newQ, queue[qHead:])
		copy(newQ[first:], queue[:int(qCount)-first])
	}
	s.queue = newQ
	f.mask, f.head, f.tail = uint32(newCap-1), 0, qCount
}

// pushProbe describes the current power-of-two table. Growth invalidates
// slot indices, so the active node and the FIFO must be remapped together.
type pushProbe struct {
	mask, shift uint32
	limit       int
}

func newPushProbe(size int) pushProbe {
	return pushProbe{mask: uint32(size - 1), shift: uint32(32 - bits.TrailingZeros(uint(size))), limit: size / 2}
}

func (p pushProbe) find(slots []pushPPRSlot, node uint32) uint32 {
	h := ((node ^ (node >> 16)) * 0x7feb352d) >> p.shift
	for {
		key := slots[h].nodePlusOne
		if key == 0 || key == node+1 {
			return h
		}
		h = (h + 1) & p.mask
	}
}

// A queued node already has a turn. Hubs, dangling nodes and nodes whose
// degree is still unknown use the unscaled epsilon threshold.
func (s pushPPRSlot) ready(eps, maxHubDeg uint64) bool {
	if uint64(s.r) < eps || s.degFlags&pprFlagQueued != 0 {
		return false
	}
	d := s.degFlags & pprDegMask
	if d <= 1 || s.degFlags&pprFlagHub != 0 {
		return true
	}
	degree := uint64(d - 1)
	return (maxHubDeg > 0 && degree > maxHubDeg) || uint64(s.r) >= degree*eps
}

// growPushPPRSlots doubles the flat hash table during warmup while preserving exact
// FIFO queue order by remapping queued slot indices and returning the new
// slot index corresponding to trackedIdx (if trackedIdx != InvalidNodeID).
//
//go:noinline
func growPushPPRSlots(
	oldSlots []pushPPRSlot,
	touched []uint32,
	queue []uint32, fifo pushFIFO,
	trackedIdx uint32,
) ([]pushPPRSlot, []uint32, pushProbe, uint32) {
	newCap := len(oldSlots) * 2
	if newCap < 256 {
		newCap = 256
	}
	newSlots := make([]pushPPRSlot, newCap)
	probe := newPushProbe(newCap)
	remap := make([]uint32, len(oldSlots))
	newTouched := touched[:0]
	for _, oldIdx := range touched {
		sl := oldSlots[oldIdx]
		node := sl.nodePlusOne - 1
		h := probe.find(newSlots, node)
		newSlots[h] = sl
		remap[oldIdx] = h
		newTouched = append(newTouched, h)
	}
	for i := uint32(0); i < fifo.count; i++ {
		pos := (fifo.head + i) & fifo.mask
		queue[pos] = remap[queue[pos]]
	}
	if trackedIdx != InvalidNodeID {
		trackedIdx = remap[trackedIdx]
	}
	return newSlots, newTouched, probe, trackedIdx
}

// finishPush collects Q30 mass and ranks results in a single pass over
// touched slots. Untouched capacity never needs clearing.
func (scratch *PushPPRScratch) finishPush(slots []pushPPRSlot, touched []uint32, dst []PPRScore, topK int, stats PPRStats) []PPRScore {
	var massP, massR uint64
	scores := scratch.scores[:0]

	if topK > 0 {
		for _, si := range touched {
			sl := slots[si]
			slots[si] = pushPPRSlot{}
			pu := uint64(sl.p)
			massP += pu
			massR += uint64(sl.r)
			if pu == 0 {
				continue
			}
			cand := PPRScore{Node: sl.nodePlusOne - 1, Score: pu}
			if len(scores) < topK {
				scores = append(scores, cand)
				pprMinHeapSiftUp(scores, len(scores)-1)
			} else if pprScoreBetter(cand, scores[0]) {
				scores[0] = cand
				pprMinHeapSiftDown(scores, 0)
			}
		}
	} else {
		for _, si := range touched {
			sl := slots[si]
			slots[si] = pushPPRSlot{}
			pu := uint64(sl.p)
			massP += pu
			massR += uint64(sl.r)
			if pu > 0 {
				scores = append(scores, PPRScore{Node: sl.nodePlusOne - 1, Score: pu})
			}
		}
	}

	slices.SortFunc(scores, pprCompareDesc)
	dst = append(dst, scores...)
	scratch.slots = slots
	scratch.touchedSlots = touched[:0]
	scratch.scores = scores[:0]
	stats.Touched = len(touched)
	stats.MassP = massP
	stats.MassR = massR
	scratch.lastStats = stats
	return dst
}
