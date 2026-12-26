package vgraph

import (
	"math/bits"
	"slices"
)

// HubVectorEntry is one precomputed PPR contribution (Node, WeightQ30) in a
// sealed hub-top-K table. WeightQ30 is expressed in Q34.30 fixed-point mass
// [0, PPRScale], with the sum across one hub's entries <= PPRScale.
type HubVectorEntry struct {
	Node      uint32
	WeightQ30 uint64
}

type hubTableIndex struct {
	node  uint32
	start uint32
	count uint32
}

// HubVectorTable is an immutable, zero-allocation sorted lookup table mapping
// high-degree hub NodeIDs to their precomputed sparse top-K PPR vectors.
// Lookups run in O(log H) time with 0 B/op and 0 map probes.
type HubVectorTable struct {
	index   []hubTableIndex
	entries []HubVectorEntry
}

// HubVectorInput pairs a hub NodeID with its precomputed sparse top-K vector
// for building a sealed HubVectorTable.
type HubVectorInput struct {
	Node    uint32
	Entries []HubVectorEntry
}

// NewHubVectorTable builds an immutable, sorted HubVectorTable from hubs.
// Duplicate hub NodeIDs are deduplicated by keeping the last entry.
// Each entry's WeightQ30 is clamped to [0, PPRScale] so fixed-point
// multiplication (r[u] * WeightQ30) can never overflow uint64.
func NewHubVectorTable(hubs []HubVectorInput) *HubVectorTable {
	if len(hubs) == 0 {
		return &HubVectorTable{}
	}
	sorted := make([]HubVectorInput, len(hubs))
	copy(sorted, hubs)
	slices.SortStableFunc(sorted, func(a, b HubVectorInput) int {
		if a.Node < b.Node {
			return -1
		}
		if a.Node > b.Node {
			return 1
		}
		return 0
	})
	uniq := sorted[:0]
	for i := range sorted {
		if i+1 < len(sorted) && sorted[i+1].Node == sorted[i].Node {
			continue
		}
		uniq = append(uniq, sorted[i])
	}
	totalEntries := 0
	for i := range uniq {
		totalEntries += len(uniq[i].Entries)
	}
	idx := make([]hubTableIndex, len(uniq))
	entries := make([]HubVectorEntry, 0, totalEntries)
	for i := range uniq {
		start := uint32(len(entries))
		for _, e := range uniq[i].Entries {
			if e.WeightQ30 > PPRScale {
				e.WeightQ30 = PPRScale
			}
			entries = append(entries, e)
		}
		idx[i] = hubTableIndex{
			node:  uniq[i].Node,
			start: start,
			count: uint32(len(uniq[i].Entries)),
		}
	}
	return &HubVectorTable{
		index:   idx,
		entries: entries[:len(entries):len(entries)],
	}
}

// Lookup returns the precomputed sparse PPR vector for hub node in O(log H)
// time with zero heap allocations.
func (t *HubVectorTable) Lookup(node uint32) ([]HubVectorEntry, bool) {
	if t == nil || len(t.index) == 0 {
		return nil, false
	}
	idx := t.index
	lo, hi := 0, len(idx)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if idx[mid].node < node {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(idx) || idx[lo].node != node {
		return nil, false
	}
	s := idx[lo].start
	e := s + idx[lo].count
	return t.entries[s:e:e], true
}

// HubLookupFunc optionally supplies a precomputed sparse top-K PPR vector for
// high-degree hub nodes. When (entries, true) is returned, PushPPRInto
// substitutes residual r[u] directly into p[entry.Node] in O(K) time without
// scanning u's adjacency list, accounting any truncated tail in HubMass/Lost.
type HubLookupFunc func(node uint32) ([]HubVectorEntry, bool)

// PushPPRConfig controls O(1/(alpha*epsilon)) deterministic fixed-point Q30
// FIFO Forward-Push Personalized PageRank with closed-form dangling absorption,
// optional per-edge-type weights, hub-vector substitution, and bounded-degree
// hub protection.
type PushPPRConfig struct {
	// Alpha is the teleport probability in [1, PPRScale]. Zero uses DefaultPPRAlpha.
	Alpha uint64

	// Epsilon is the per-degree residual push threshold in [1, PPRScale].
	// Zero uses DefaultPPREpsilon. Seeds whose initial share (PPRScale/numSeeds)
	// is strictly below Epsilon are not enqueued and remain in MassR.
	Epsilon uint64

	// MaxPushes caps total forward-push steps. <= 0 uses DefaultPPRMaxPushes.
	MaxPushes int

	// TopK caps the number of ranked results appended to dst. <= 0 returns all
	// touched nodes with Score > 0.
	TopK int

	// Dir selects edge traversal direction. Zero defaults to DirOut.
	Dir Direction

	// Filter restricts traversed edges without closure allocations.
	Filter EdgeFilter

	// TypeWeights optionally assigns a non-negative integer weight per Edge.Type
	// (0..255). When nil, all matching edges have uniform weight 1.
	// When non-nil, any edge with TypeWeights[e.Type] == 0 is skipped completely
	// (for example, excluding high-fanout containment edges from diffusion).
	TypeWeights *[256]uint32

	// HubTable optionally supplies a zero-allocation sealed table of precomputed
	// top-K hub PPR vectors substituted in O(K) time when a hub is popped.
	HubTable *HubVectorTable

	// HubLookup optionally supplies a custom hub-vector substitution callback
	// checked after HubTable when non-nil.
	HubLookup HubLookupFunc

	// MaxHubDegree, when > 0, caps the active degree expanded directly by a
	// single push. Unpushed seed nodes are exempt on their initial anti-starvation
	// push so seeding a high-degree hub still diffuses one hop; subsequent pushes
	// and non-seed hubs with active degree > MaxHubDegree absorb their teleport
	// credit (alpha * r[u]) into p[u] and account the unexpanded diffusion mass
	// in Stats.HubMass and Stats.Lost, preserving exact conservation
	// MassP + MassR + Lost == PPRScale.
	MaxHubDegree uint32
}

// Compact 16-byte flat open-addressing slot (4 slots per 64-byte cache line).
// Because PPRScale = 1<<30 < 2^32, both p and r fit natively in uint32 without
// overflow, eliminating secondary indirection and keeping hot working sets in L1/L2.
const (
	pprDegMask    uint32 = (1 << 28) - 1
	pprMaxDegStor uint64 = uint64(pprDegMask) - 1
	pprFlagQueued uint32 = 1 << 28
	pprFlagSeed   uint32 = 1 << 29
	pprFlagPushed uint32 = 1 << 30
	pprFlagHub    uint32 = 1 << 31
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

// hashNodeID is a fast, deterministic, architecture-independent bijective 32-bit
// finalizer (lowbias32) used for sparse open-addressing tables across 32-bit and
// 64-bit platforms.
func hashNodeID(x uint32) uint32 {
	x ^= x >> 16
	x *= 0x7feb352d
	x ^= x >> 15
	x *= 0x846ca68b
	x ^= x >> 16
	return x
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
func callHubLookupSafe(
	sc *PushPPRScratch,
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

//go:noinline
func growPushPPRQueue(queue []uint32, qHead, qCount uint32) ([]uint32, uint32, uint32, uint32) {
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
	return newQ, uint32(newCap - 1), 0, qCount
}

// growSlots doubles the flat hash table during warmup while preserving exact
// FIFO queue order by remapping queued slot indices and returning the new
// slot index corresponding to trackedIdx (if trackedIdx != InvalidNodeID).
//
//go:noinline
func growPushPPRSlots(
	oldSlots []pushPPRSlot,
	touched []uint32,
	queue []uint32,
	qHead, qCount, qMask uint32,
	trackedIdx uint32,
) ([]pushPPRSlot, []uint32, uint32, uint32) {
	newCap := len(oldSlots) * 2
	if newCap < 256 {
		newCap = 256
	}
	newSlots := make([]pushPPRSlot, newCap)
	shift := uint(32 - bits.TrailingZeros(uint(newCap)))
	mask := uint32(newCap - 1)
	remap := make([]uint32, len(oldSlots))
	newTouched := touched[:0]
	for _, oldIdx := range touched {
		sl := oldSlots[oldIdx]
		node := sl.nodePlusOne - 1
		h := ((node ^ (node >> 16)) * 0x7feb352d) >> shift
		for newSlots[h].nodePlusOne != 0 {
			h = (h + 1) & mask
		}
		newSlots[h] = sl
		remap[oldIdx] = h
		newTouched = append(newTouched, h)
	}
	for i := uint32(0); i < qCount; i++ {
		pos := (qHead + i) & qMask
		queue[pos] = remap[queue[pos]]
	}
	if trackedIdx != InvalidNodeID {
		trackedIdx = remap[trackedIdx]
	}
	return newSlots, newTouched, uint32(shift), trackedIdx
}

// PushPPRInto computes deterministic fixed-point Q30 (1<<30) FIFO Forward-Push
// Personalized PageRank in O(1/(alpha*epsilon)) time and space independent of N.
//
// Dangling nodes (zero active incident weight) are absorbed in closed form
// (p[u] += r[u]; r[u] = 0). High-degree hubs are protected against starvation
// and integer q == 0 livelock via optional HubTable/HubLookup substitution,
// optional MaxHubDegree capping, seed first-push protection, and explicit
// q == 0 skipping.
//
// Exact mass conservation holds at termination:
//
//	LastStats().MassP + LastStats().MassR + LastStats().Lost == PPRScale
//
// Results are appended to dst sorted by Score descending, tie-breaking by Node
// ascending (identical across GOEXPERIMENT=simd, non-SIMD, and GOARCH=386).
// With a prepared or reused PushPPRScratch and pre-sized dst, this allocates
// 0 B/op and 0 heap mallocs.
func (r *Reader) PushPPRInto(
	seeds []uint32,
	cfg PushPPRConfig,
	scratch *PushPPRScratch,
	dst []PPRScore,
) []PPRScore {
	if !r.Pin() {
		scratch.ResetStats()
		return dst
	}
	defer r.Unpin()
	return pushPPRInto(r, nil, seeds, cfg, scratch, dst, nil, nil)
}

func pushPPRInto(
	base *Reader,
	delta *DeltaOverlay,
	seeds []uint32,
	cfg PushPPRConfig,
	scratch *PushPPRScratch,
	dst []PPRScore,
	src PageSource,
	pageErr *error,
) []PPRScore {
	n := graphNodeCount(base, delta)
	if src != nil {
		n = src.NodeCount()
	}
	if n == 0 || len(seeds) == 0 {
		scratch.ResetStats()
		return dst
	}

	alpha := cfg.Alpha
	if alpha == 0 {
		alpha = DefaultPPRAlpha
	}
	if alpha > PPRScale {
		alpha = PPRScale
	}
	eps := cfg.Epsilon
	if eps == 0 {
		eps = DefaultPPREpsilon
	}
	if eps > PPRScale {
		eps = PPRScale
	}
	eps32 := uint32(eps)
	maxPushes := cfg.MaxPushes
	if maxPushes <= 0 {
		maxPushes = DefaultPPRMaxPushes
	}
	dir := cfg.Dir
	if dir == 0 {
		dir = DirOut
	}
	filter := cfg.Filter
	filterZero := filter.IsZero()
	typeWeights := cfg.TypeWeights
	hubTable := cfg.HubTable
	hubLookup := cfg.HubLookup
	hasHubHook := (hubTable != nil && len(hubTable.index) > 0) || hubLookup != nil
	maxHubDeg := uint64(cfg.MaxHubDegree)

	if scratch == nil {
		scratch = &PushPPRScratch{}
	}
	scratch.ensureInit()
	if len(scratch.touchedSlots) > 0 {
		scratch.clearTouched()
	}

	slots := scratch.slots
	touched := scratch.touchedSlots[:0]
	mask := uint32(len(slots) - 1)
	shift := uint32(32 - bits.TrailingZeros(uint(len(slots))))
	growLimit := len(slots) >> 1

	queue := scratch.queue
	qMask := uint32(len(queue) - 1)
	var qHead, qTail, qCount uint32

	enqueue := func(idx uint32) {
		if slots[idx].degFlags&pprFlagQueued != 0 {
			return
		}
		if qCount == uint32(len(queue)) {
			queue, qMask, qHead, qTail = growPushPPRQueue(queue, qHead, qCount)
			scratch.queue = queue
		}
		slots[idx].degFlags |= pprFlagQueued
		queue[qTail] = idx
		qTail = (qTail + 1) & qMask
		qCount++
	}

	// Insert unique valid seeds (recorded in touched[0..numSeeds-1]).
	var numSeeds uint64
	for _, s := range seeds {
		if s >= n {
			continue
		}
		key := s + 1
		h := ((s ^ (s >> 16)) * 0x7feb352d) >> shift
		for {
			curKey := slots[h].nodePlusOne
			if curKey == 0 {
				if len(touched) >= growLimit {
					slots, touched, shift, _ = growPushPPRSlots(slots, touched, queue, qHead, qCount, qMask, InvalidNodeID)
					mask = uint32(len(slots) - 1)
					growLimit = len(slots) >> 1
					h = ((s ^ (s >> 16)) * 0x7feb352d) >> shift
					for slots[h].nodePlusOne != 0 {
						h = (h + 1) & mask
					}
				}
				slots[h] = pushPPRSlot{nodePlusOne: key, degFlags: pprFlagSeed}
				touched = append(touched, h)
				numSeeds++
				break
			}
			if curKey == key {
				break
			}
			h = (h + 1) & mask
		}
	}
	if numSeeds == 0 {
		scratch.slots = slots
		scratch.touchedSlots = touched
		scratch.clearTouched()
		scratch.lastStats = PPRStats{}
		return dst
	}

	// Distribute unit mass (PPRScale = 1<<30) deterministically across unique valid seeds.
	baseSeedMass := PPRScale / numSeeds
	remSeedMass := PPRScale % numSeeds
	for i := uint64(0); i < numSeeds; i++ {
		m := baseSeedMass
		if i < remSeedMass {
			m++
		}
		si := touched[i]
		slots[si].r = uint32(m)
		if uint32(m) >= eps32 {
			enqueue(si)
		}
	}

	var pushes int
	var touches uint64
	var danglingAbsorbed uint64
	var hubMass uint64
	var lost uint64

	var outOffsets, inOffsets []uint64
	var outEdges, inEdges []CSREdge
	var baseNodeCount uint32
	if base != nil {
		outOffsets = base.outOffsets
		outEdges = base.outEdges
		inOffsets = base.inOffsets
		inEdges = base.inEdges
		baseNodeCount = base.header.NodeCount
	}

	// Dedicated 8-wide MLP-prefetched fast path for pure sealed CSR single-direction
	// (DirOut or DirIn) without EdgeFilter or hub-substitution hooks.
	// Peeking up to 8 queued FIFO items to issue parallel outOffsets and outEdges
	// loads hides DRAM latency on multi-million-node graphs while executing every
	// push in bit-for-bit identical FIFO order.
	if delta == nil && filterZero && !hasHubHook && (dir == DirOut || dir == DirIn) && base != nil {
		var csrOffsets []uint64
		var csrEdges []CSREdge
		if dir == DirOut {
			csrOffsets = outOffsets
			csrEdges = outEdges
		} else {
			csrOffsets = inOffsets
			csrEdges = inEdges
		}
		hasCSR := len(csrOffsets) > 0
		const batchCap = 8
		var bStart [batchCap]uint64
		var bEnd [batchCap]uint64
		var bFirst [batchCap]CSREdge
		var bNeed [batchCap]bool
		var wTargets [8]uint32
		var wWeights [8]uint32

		for qCount > 0 && pushes < maxPushes {
			batch := int(qCount)
			if batch > batchCap {
				batch = batchCap
			}
			// Phase 1: issue parallel CSR offset loads for next batch FIFO items.
			if hasCSR {
				for k := range batch {
					bNeed[k] = false
					si := queue[(qHead+uint32(k))&qMask]
					slk := &slots[si]
					ru := uint64(slk.r)
					u := slk.nodePlusOne - 1
					if ru >= eps && u < baseNodeCount {
						s := csrOffsets[u]
						e := csrOffsets[u+1]
						bStart[k] = s
						bEnd[k] = e
						deg := e - s
						isSeedUnpushed := (slk.degFlags&pprFlagSeed) != 0 && (slk.degFlags&pprFlagPushed) == 0
						if deg > 0 && (isSeedUnpushed || maxHubDeg == 0 || deg <= maxHubDeg) {
							if isSeedUnpushed || ru >= deg*eps {
								bNeed[k] = true
							}
						}
					} else if u < baseNodeCount {
						bStart[k] = csrOffsets[u]
						bEnd[k] = csrOffsets[u+1]
					} else {
						bStart[k] = 0
						bEnd[k] = 0
					}
				}
				// Phase 2: issue parallel first-edge loads ONLY for nodes likely to push.
				for k := range batch {
					if bNeed[k] {
						bFirst[k] = csrEdges[bStart[k]]
					}
				}
			} else {
				for k := range batch {
					bNeed[k] = false
					bStart[k] = 0
					bEnd[k] = 0
				}
			}

			// Phase 3: process each item in exact FIFO order.
			for k := 0; k < batch && pushes < maxPushes; k++ {
				uIdx := queue[qHead]
				qHead = (qHead + 1) & qMask
				qCount--

				sl := &slots[uIdx]
				df := sl.degFlags &^ pprFlagQueued
				sl.degFlags = df
				ru := uint64(sl.r)
				if ru < eps {
					continue
				}
				isSeedUnpushed := (df&pprFlagSeed) != 0 && (df&pprFlagPushed) == 0
				start := bStart[k]
				end := bEnd[k]
				edges := csrEdges[start:end]

				if typeWeights == nil {
					deg := end - start
					if deg <= pprMaxDegStor {
						df = (df &^ pprDegMask) | (uint32(deg) + 1)
						sl.degFlags = df
					}
					if deg == 0 {
						sl.p += uint32(ru)
						sl.r = 0
						sl.degFlags = df | pprFlagPushed
						danglingAbsorbed += ru
						pushes++
						continue
					}
					if !isSeedUnpushed && maxHubDeg > 0 && deg > maxHubDeg {
						stay := (ru * alpha) >> pprShift
						if stay == 0 {
							stay = 1
						}
						sl.p += uint32(stay)
						sl.r = 0
						sl.degFlags = df | pprFlagPushed | pprFlagHub
						hubMass += ru
						lost += ru - stay
						pushes++
						continue
					}
					if !isSeedUnpushed && ru < deg*eps {
						continue
					}
					stay := (ru * alpha) >> pprShift
					if stay == 0 {
						stay = 1
					}
					rem := ru - stay
					q := rem / deg
					if q == 0 {
						if rem == 0 {
							sl.p += uint32(stay)
							sl.r = 0
							sl.degFlags = df | pprFlagPushed
							pushes++
						}
						continue
					}
					q32 := uint32(q)
					leftover := rem - q*deg
					sl.p += uint32(stay)
					sl.r = uint32(leftover)
					sl.degFlags = df | pprFlagPushed
					pushes++

					var selfHit bool
					for i := range edges {
						var v uint32
						if i == 0 && bNeed[k] {
							v = bFirst[k].Target
						} else {
							v = edges[i].Target
						}
						if v >= n {
							slots[uIdx].r += q32
							continue
						}
						vKey := v + 1
						h := (((v ^ (v >> 16)) * 0x7feb352d) >> shift) & mask
						for {
							ck := slots[h].nodePlusOne
							if ck == 0 {
								if len(touched) >= growLimit {
									slots, touched, shift, uIdx = growPushPPRSlots(slots, touched, queue, qHead, qCount, qMask, uIdx)
									mask = uint32(len(slots) - 1)
									growLimit = len(slots) >> 1
									h = (((v ^ (v >> 16)) * 0x7feb352d) >> shift) & mask
									for slots[h].nodePlusOne != 0 {
										h = (h + 1) & mask
									}
								}
								slots[h] = pushPPRSlot{nodePlusOne: vKey, r: q32}
								touched = append(touched, h)
								touches++
								if q32 >= eps32 {
									enqueue(h)
								}
								break
							}
							if ck == vKey {
								vsl := &slots[h]
								nr := vsl.r + q32
								vsl.r = nr
								touches++
								if h == uIdx {
									selfHit = true
								} else if nr >= eps32 && vsl.degFlags&pprFlagQueued == 0 {
									vdf := vsl.degFlags
									if vdf&pprFlagHub != 0 {
										enqueue(h)
									} else if vd1 := vdf & pprDegMask; vd1 == 0 {
										enqueue(h)
									} else {
										vd := uint64(vd1 - 1)
										if vd == 0 || (maxHubDeg > 0 && vd > maxHubDeg) || uint64(nr) >= vd*eps {
											enqueue(h)
										}
									}
								}
								break
							}
							h = (h + 1) & mask
						}
					}
					if selfHit {
						vsl := &slots[uIdx]
						if nr := uint64(vsl.r); nr >= eps && vsl.degFlags&pprFlagQueued == 0 {
							if (maxHubDeg > 0 && deg > maxHubDeg) || nr >= deg*eps {
								enqueue(uIdx)
							}
						}
					}
					continue
				}

				// Sealed single-direction weighted fast path.
				var deg, totalW, maxW uint64
				var minW uint64 = ^uint64(0)
				small := len(edges) <= len(wTargets)
				for i := range edges {
					var e CSREdge
					if i == 0 && bNeed[k] {
						e = bFirst[k]
					} else {
						e = edges[i]
					}
					w32 := typeWeights[e.Type]
					if w32 > 0 {
						if small {
							wTargets[deg] = e.Target
							wWeights[deg] = w32
						}
						w := uint64(w32)
						deg++
						totalW += w
						if w > maxW {
							maxW = w
						}
						if w < minW {
							minW = w
						}
					}
				}
				if deg <= pprMaxDegStor {
					df = (df &^ pprDegMask) | (uint32(deg) + 1)
					sl.degFlags = df
				}
				if deg == 0 || totalW == 0 {
					sl.p += uint32(ru)
					sl.r = 0
					sl.degFlags = df | pprFlagPushed
					danglingAbsorbed += ru
					pushes++
					continue
				}
				if !isSeedUnpushed && maxHubDeg > 0 && deg > maxHubDeg {
					stay := (ru * alpha) >> pprShift
					if stay == 0 {
						stay = 1
					}
					sl.p += uint32(stay)
					sl.r = 0
					sl.degFlags = df | pprFlagPushed | pprFlagHub
					hubMass += ru
					lost += ru - stay
					pushes++
					continue
				}
				if !isSeedUnpushed && ru < deg*eps {
					continue
				}
				stay := (ru * alpha) >> pprShift
				if stay == 0 {
					stay = 1
				}
				rem := ru - stay
				if rem == 0 {
					sl.p += uint32(stay)
					sl.r = 0
					sl.degFlags = df | pprFlagPushed
					pushes++
					continue
				}
				if (rem*maxW)/totalW == 0 {
					continue
				}
				sl.p += uint32(stay)
				sl.r = 0
				sl.degFlags = df | pprFlagPushed
				pushes++

				uniformW := minW == maxW
				var uniformShare uint64
				if uniformW {
					uniformShare = rem / deg
				}
				var distributed uint64
				var selfHit bool
				if small {
					for i := uint64(0); i < deg; i++ {
						var share uint64
						if uniformW {
							share = uniformShare
						} else {
							share = (rem * uint64(wWeights[i])) / totalW
						}
						if share == 0 {
							continue
						}
						v := wTargets[i]
						if v >= n {
							continue
						}
						distributed += share
						sh32 := uint32(share)
						vKey := v + 1
						h := (((v ^ (v >> 16)) * 0x7feb352d) >> shift) & mask
						for {
							ck := slots[h].nodePlusOne
							if ck == 0 {
								if len(touched) >= growLimit {
									slots, touched, shift, uIdx = growPushPPRSlots(slots, touched, queue, qHead, qCount, qMask, uIdx)
									mask = uint32(len(slots) - 1)
									growLimit = len(slots) >> 1
									h = (((v ^ (v >> 16)) * 0x7feb352d) >> shift) & mask
									for slots[h].nodePlusOne != 0 {
										h = (h + 1) & mask
									}
								}
								slots[h] = pushPPRSlot{nodePlusOne: vKey, r: sh32}
								touched = append(touched, h)
								touches++
								if sh32 >= eps32 {
									enqueue(h)
								}
								break
							}
							if ck == vKey {
								vsl := &slots[h]
								nr := vsl.r + sh32
								vsl.r = nr
								touches++
								if h == uIdx {
									selfHit = true
								} else if nr >= eps32 && vsl.degFlags&pprFlagQueued == 0 {
									vdf := vsl.degFlags
									if vdf&pprFlagHub != 0 {
										enqueue(h)
									} else if vd1 := vdf & pprDegMask; vd1 == 0 {
										enqueue(h)
									} else {
										vd := uint64(vd1 - 1)
										if vd == 0 || (maxHubDeg > 0 && vd > maxHubDeg) || uint64(nr) >= vd*eps {
											enqueue(h)
										}
									}
								}
								break
							}
							h = (h + 1) & mask
						}
					}
				} else {
					for i := range edges {
						var e CSREdge
						if i == 0 && bNeed[k] {
							e = bFirst[k]
						} else {
							e = edges[i]
						}
						w := uint64(typeWeights[e.Type])
						if w == 0 {
							continue
						}
						var share uint64
						if uniformW {
							share = uniformShare
						} else {
							share = (rem * w) / totalW
						}
						if share == 0 {
							continue
						}
						v := e.Target
						if v >= n {
							continue
						}
						distributed += share
						sh32 := uint32(share)
						vKey := v + 1
						h := (((v ^ (v >> 16)) * 0x7feb352d) >> shift) & mask
						for {
							ck := slots[h].nodePlusOne
							if ck == 0 {
								if len(touched) >= growLimit {
									slots, touched, shift, uIdx = growPushPPRSlots(slots, touched, queue, qHead, qCount, qMask, uIdx)
									mask = uint32(len(slots) - 1)
									growLimit = len(slots) >> 1
									h = (((v ^ (v >> 16)) * 0x7feb352d) >> shift) & mask
									for slots[h].nodePlusOne != 0 {
										h = (h + 1) & mask
									}
								}
								slots[h] = pushPPRSlot{nodePlusOne: vKey, r: sh32}
								touched = append(touched, h)
								touches++
								if sh32 >= eps32 {
									enqueue(h)
								}
								break
							}
							if ck == vKey {
								vsl := &slots[h]
								nr := vsl.r + sh32
								vsl.r = nr
								touches++
								if h == uIdx {
									selfHit = true
								} else if nr >= eps32 && vsl.degFlags&pprFlagQueued == 0 {
									vdf := vsl.degFlags
									if vdf&pprFlagHub != 0 {
										enqueue(h)
									} else if vd1 := vdf & pprDegMask; vd1 == 0 {
										enqueue(h)
									} else {
										vd := uint64(vd1 - 1)
										if vd == 0 || (maxHubDeg > 0 && vd > maxHubDeg) || uint64(nr) >= vd*eps {
											enqueue(h)
										}
									}
								}
								break
							}
							h = (h + 1) & mask
						}
					}
				}
				if leftover := rem - distributed; leftover > 0 {
					slots[uIdx].r += uint32(leftover)
				}
				if selfHit {
					vsl := &slots[uIdx]
					if nr := uint64(vsl.r); nr >= eps && vsl.degFlags&pprFlagQueued == 0 {
						if (maxHubDeg > 0 && deg > maxHubDeg) || nr >= deg*eps {
							enqueue(uIdx)
						}
					}
				}
			}
		}
	}

	for qCount > 0 && pushes < maxPushes {
		uIdx := queue[qHead]
		qHead = (qHead + 1) & qMask
		qCount--

		sl := &slots[uIdx]
		df := sl.degFlags &^ pprFlagQueued
		sl.degFlags = df
		ru := uint64(sl.r)
		if ru < eps {
			continue
		}
		u := sl.nodePlusOne - 1
		isSeedUnpushed := (df&pprFlagSeed) != 0 && (df&pprFlagPushed) == 0

		// Optional O(K) hub-vector substitution hook (checked BEFORE scanning hub edges).
		if hasHubHook {
			var hubVec []HubVectorEntry
			var isHub bool
			if hubTable != nil {
				hubVec, isHub = hubTable.Lookup(u)
			}
			if !isHub && hubLookup != nil {
				hubVec, isHub = callHubLookupSafe(scratch, slots, touched, hubLookup, u)
			}
			if isHub {
				sl.r = 0
				sl.degFlags = df | pprFlagPushed | pprFlagHub
				var applied uint64
				for i := range hubVec {
					hv := hubVec[i]
					if hv.Node >= n || hv.WeightQ30 == 0 {
						continue
					}
					w := hv.WeightQ30
					if w > PPRScale {
						w = PPRScale
					}
					add := (ru * w) >> pprShift
					if add == 0 {
						continue
					}
					if applied+add > ru {
						add = ru - applied
					}
					if add == 0 {
						break
					}
					v := hv.Node
					vKey := v + 1
					h := ((v ^ (v >> 16)) * 0x7feb352d) >> shift
					for {
						ck := slots[h].nodePlusOne
						if ck == 0 {
							if len(touched) >= growLimit {
								slots, touched, shift, uIdx = growPushPPRSlots(slots, touched, queue, qHead, qCount, qMask, uIdx)
								mask = uint32(len(slots) - 1)
								growLimit = len(slots) >> 1
								h = ((v ^ (v >> 16)) * 0x7feb352d) >> shift
								for slots[h].nodePlusOne != 0 {
									h = (h + 1) & mask
								}
							}
							slots[h] = pushPPRSlot{nodePlusOne: vKey, p: uint32(add)}
							touched = append(touched, h)
							break
						}
						if ck == vKey {
							slots[h].p += uint32(add)
							break
						}
						h = (h + 1) & mask
					}
					applied += add
					touches++
				}
				hubMass += ru
				lost += ru - applied
				pushes++
				continue
			}
		}

		if d1 := df & pprDegMask; d1 != 0 {
			d := uint64(d1 - 1)
			if d == 0 {
				sl.p += uint32(ru)
				sl.r = 0
				sl.degFlags = df | pprFlagPushed
				danglingAbsorbed += ru
				pushes++
				continue
			}
			if !isSeedUnpushed && maxHubDeg > 0 && d > maxHubDeg {
				stay := (ru * alpha) >> pprShift
				if stay == 0 {
					stay = 1
				}
				sl.p += uint32(stay)
				sl.r = 0
				sl.degFlags = df | pprFlagPushed | pprFlagHub
				hubMass += ru
				lost += ru - stay
				pushes++
				continue
			}
			if !isSeedUnpushed && ru < d*eps {
				continue
			}
		}

		// Fast path 1: pure sealed CSR single-direction (DirOut or DirIn) without EdgeFilter.
		if src == nil && filterZero && (dir == DirOut || dir == DirIn) && (delta == nil || !delta.nodeHasDelta(u)) {
			var edges []CSREdge
			if u < baseNodeCount {
				if dir == DirOut && len(outOffsets) > 0 {
					edges = outEdges[outOffsets[u]:outOffsets[u+1]]
				} else if dir == DirIn && len(inOffsets) > 0 {
					edges = inEdges[inOffsets[u]:inOffsets[u+1]]
				}
			}

			if typeWeights == nil {
				deg := uint64(len(edges))
				if deg <= pprMaxDegStor {
					df = (df &^ pprDegMask) | (uint32(deg) + 1)
					sl.degFlags = df
				}
				if deg == 0 {
					sl.p += uint32(ru)
					sl.r = 0
					sl.degFlags = df | pprFlagPushed
					danglingAbsorbed += ru
					pushes++
					continue
				}
				if !isSeedUnpushed && maxHubDeg > 0 && deg > maxHubDeg {
					stay := (ru * alpha) >> pprShift
					if stay == 0 {
						stay = 1
					}
					sl.p += uint32(stay)
					sl.r = 0
					sl.degFlags = df | pprFlagPushed | pprFlagHub
					hubMass += ru
					lost += ru - stay
					pushes++
					continue
				}
				if !isSeedUnpushed && ru < deg*eps {
					continue
				}
				stay := (ru * alpha) >> pprShift
				if stay == 0 {
					stay = 1
				}
				rem := ru - stay
				q := rem / deg
				if q == 0 {
					if rem == 0 {
						sl.p += uint32(stay)
						sl.r = 0
						sl.degFlags = df | pprFlagPushed
						pushes++
					}
					continue
				}
				q32 := uint32(q)
				leftover := rem - q*deg
				sl.p += uint32(stay)
				sl.r = uint32(leftover)
				sl.degFlags = df | pprFlagPushed
				pushes++

				var selfHit bool
				for i := range edges {
					v := edges[i].Target
					if v >= n {
						slots[uIdx].r += q32
						continue
					}
					vKey := v + 1
					h := ((v ^ (v >> 16)) * 0x7feb352d) >> shift
					for {
						ck := slots[h].nodePlusOne
						if ck == 0 {
							if len(touched) >= growLimit {
								slots, touched, shift, uIdx = growPushPPRSlots(slots, touched, queue, qHead, qCount, qMask, uIdx)
								mask = uint32(len(slots) - 1)
								growLimit = len(slots) >> 1
								h = ((v ^ (v >> 16)) * 0x7feb352d) >> shift
								for slots[h].nodePlusOne != 0 {
									h = (h + 1) & mask
								}
							}
							slots[h] = pushPPRSlot{nodePlusOne: vKey, r: q32}
							touched = append(touched, h)
							touches++
							if q32 >= eps32 {
								enqueue(h)
							}
							break
						}
						if ck == vKey {
							vsl := &slots[h]
							nr := vsl.r + q32
							vsl.r = nr
							touches++
							if h == uIdx {
								selfHit = true
							} else if nr >= eps32 && vsl.degFlags&pprFlagQueued == 0 {
								vdf := vsl.degFlags
								if vdf&pprFlagHub != 0 {
									enqueue(h)
								} else if vd1 := vdf & pprDegMask; vd1 == 0 {
									enqueue(h)
								} else {
									vd := uint64(vd1 - 1)
									if vd == 0 || (maxHubDeg > 0 && vd > maxHubDeg) || uint64(nr) >= vd*eps {
										enqueue(h)
									}
								}
							}
							break
						}
						h = (h + 1) & mask
					}
				}
				if selfHit {
					vsl := &slots[uIdx]
					if nr := uint64(vsl.r); nr >= eps && vsl.degFlags&pprFlagQueued == 0 {
						if deg == 0 || (maxHubDeg > 0 && deg > maxHubDeg) || nr >= deg*eps {
							enqueue(uIdx)
						}
					}
				}
				continue
			}

			// Sealed single-direction weighted fast path (2-pass over L1-resident CSR slice).
			var deg, totalW, maxW uint64
			for i := range edges {
				w := uint64(typeWeights[edges[i].Type])
				if w > 0 {
					deg++
					totalW += w
					if w > maxW {
						maxW = w
					}
				}
			}
			if deg <= pprMaxDegStor {
				df = (df &^ pprDegMask) | (uint32(deg) + 1)
				sl.degFlags = df
			}
			if deg == 0 || totalW == 0 {
				sl.p += uint32(ru)
				sl.r = 0
				sl.degFlags = df | pprFlagPushed
				danglingAbsorbed += ru
				pushes++
				continue
			}
			if !isSeedUnpushed && maxHubDeg > 0 && deg > maxHubDeg {
				stay := (ru * alpha) >> pprShift
				if stay == 0 {
					stay = 1
				}
				sl.p += uint32(stay)
				sl.r = 0
				sl.degFlags = df | pprFlagPushed | pprFlagHub
				hubMass += ru
				lost += ru - stay
				pushes++
				continue
			}
			if !isSeedUnpushed && ru < deg*eps {
				continue
			}
			stay := (ru * alpha) >> pprShift
			if stay == 0 {
				stay = 1
			}
			rem := ru - stay
			if rem == 0 {
				sl.p += uint32(stay)
				sl.r = 0
				sl.degFlags = df | pprFlagPushed
				pushes++
				continue
			}
			if (rem*maxW)/totalW == 0 {
				continue
			}
			sl.p += uint32(stay)
			sl.r = 0
			sl.degFlags = df | pprFlagPushed
			pushes++

			var distributed uint64
			var selfHit bool
			for i := range edges {
				e := edges[i]
				w := uint64(typeWeights[e.Type])
				if w == 0 {
					continue
				}
				share := (rem * w) / totalW
				if share == 0 {
					continue
				}
				v := e.Target
				if v >= n {
					continue
				}
				distributed += share
				sh32 := uint32(share)
				vKey := v + 1
				h := ((v ^ (v >> 16)) * 0x7feb352d) >> shift
				for {
					ck := slots[h].nodePlusOne
					if ck == 0 {
						if len(touched) >= growLimit {
							slots, touched, shift, uIdx = growPushPPRSlots(slots, touched, queue, qHead, qCount, qMask, uIdx)
							mask = uint32(len(slots) - 1)
							growLimit = len(slots) >> 1
							h = ((v ^ (v >> 16)) * 0x7feb352d) >> shift
							for slots[h].nodePlusOne != 0 {
								h = (h + 1) & mask
							}
						}
						slots[h] = pushPPRSlot{nodePlusOne: vKey, r: sh32}
						touched = append(touched, h)
						touches++
						if sh32 >= eps32 {
							enqueue(h)
						}
						break
					}
					if ck == vKey {
						vsl := &slots[h]
						nr := vsl.r + sh32
						vsl.r = nr
						touches++
						if h == uIdx {
							selfHit = true
						} else if nr >= eps32 && vsl.degFlags&pprFlagQueued == 0 {
							vdf := vsl.degFlags
							if vdf&pprFlagHub != 0 {
								enqueue(h)
							} else if vd1 := vdf & pprDegMask; vd1 == 0 {
								enqueue(h)
							} else {
								vd := uint64(vd1 - 1)
								if vd == 0 || (maxHubDeg > 0 && vd > maxHubDeg) || uint64(nr) >= vd*eps {
									enqueue(h)
								}
							}
						}
						break
					}
					h = (h + 1) & mask
				}
			}
			if leftover := rem - distributed; leftover > 0 {
				slots[uIdx].r += uint32(leftover)
			}
			if selfHit {
				vsl := &slots[uIdx]
				if nr := uint64(vsl.r); nr >= eps && vsl.degFlags&pprFlagQueued == 0 {
					if deg == 0 || (maxHubDeg > 0 && deg > maxHubDeg) || nr >= deg*eps {
						enqueue(uIdx)
					}
				}
			}
			continue
		}

		// General path: EdgeFilter active, DirBoth, or node with DeltaOverlay edits.
		neigh := scratch.neighBuf[:0]
		weights := scratch.weightBuf[:0]
		var totalW, maxW uint64

		var remoteDegree uint64
		if src != nil {
			var skip uint64
			for {
				edges, next, err := src.Page(u, dir, skip)
				if err != nil {
					*pageErr = err
					scratch.slots = slots
					scratch.touchedSlots = touched
					scratch.clearTouched()
					scratch.ResetStats()
					return dst
				}
				for _, e := range edges {
					if !filter.Matches(e) {
						continue
					}
					if typeWeights != nil {
						w := uint64(typeWeights[e.Type])
						if w == 0 {
							continue
						}
						totalW += w
						maxW = max(maxW, w)
					}
					remoteDegree++
				}
				if next == 0 {
					break
				}
				skip = next
			}
		} else {
			if dir&DirOut != 0 {
				if delta == nil || !delta.nodeHasDelta(u) {
					if u < baseNodeCount && len(outOffsets) > 0 {
						neigh, weights, totalW, maxW = appendPushPPREdges(
							outEdges[outOffsets[u]:outOffsets[u+1]],
							filter, filterZero, typeWeights, neigh, weights, totalW, maxW,
						)
					}
				} else {
					scratch.edgeBuf = delta.outEdgesIntoUnpinned(u, filter, scratch.edgeBuf[:0])
					neigh, weights, totalW, maxW = appendPushPPREdges(
						scratch.edgeBuf,
						EdgeFilter{}, true, typeWeights, neigh, weights, totalW, maxW,
					)
				}
			}
			if dir&DirIn != 0 {
				if delta == nil || !delta.nodeHasDelta(u) {
					if u < baseNodeCount && len(inOffsets) > 0 {
						neigh, weights, totalW, maxW = appendPushPPREdges(
							inEdges[inOffsets[u]:inOffsets[u+1]],
							filter, filterZero, typeWeights, neigh, weights, totalW, maxW,
						)
					}
				} else {
					scratch.edgeBuf = delta.inEdgesIntoUnpinned(u, filter, scratch.edgeBuf[:0])
					neigh, weights, totalW, maxW = appendPushPPREdges(
						scratch.edgeBuf,
						EdgeFilter{}, true, typeWeights, neigh, weights, totalW, maxW,
					)
				}
			}
		}
		scratch.neighBuf = neigh
		scratch.weightBuf = weights

		deg := uint64(len(neigh)) + remoteDegree
		if deg <= pprMaxDegStor {
			df = (df &^ pprDegMask) | (uint32(deg) + 1)
			sl.degFlags = df
		}
		if deg == 0 || (typeWeights != nil && totalW == 0) {
			sl.p += uint32(ru)
			sl.r = 0
			sl.degFlags = df | pprFlagPushed
			danglingAbsorbed += ru
			pushes++
			continue
		}
		if !isSeedUnpushed && maxHubDeg > 0 && deg > maxHubDeg {
			stay := (ru * alpha) >> pprShift
			if stay == 0 {
				stay = 1
			}
			sl.p += uint32(stay)
			sl.r = 0
			sl.degFlags = df | pprFlagPushed | pprFlagHub
			hubMass += ru
			lost += ru - stay
			pushes++
			continue
		}
		if !isSeedUnpushed && ru < deg*eps {
			continue
		}
		stay := (ru * alpha) >> pprShift
		if stay == 0 {
			stay = 1
		}
		rem := ru - stay
		if rem == 0 {
			sl.p += uint32(stay)
			sl.r = 0
			sl.degFlags = df | pprFlagPushed
			pushes++
			continue
		}
		if typeWeights == nil {
			if rem/deg == 0 {
				continue
			}
		} else {
			if (rem*maxW)/totalW == 0 {
				continue
			}
		}

		sl.p += uint32(stay)
		sl.r = 0
		sl.degFlags = df | pprFlagPushed
		pushes++

		var distributed uint64
		var selfHit bool
		var cursor uint64
		for {
			if src != nil {
				edges, next, err := src.Page(u, dir, cursor)
				if err != nil {
					*pageErr = err
					scratch.slots = slots
					scratch.touchedSlots = touched
					scratch.clearTouched()
					scratch.ResetStats()
					return dst
				}
				cursor = next
				neigh, weights, _, _ = appendPushPPREdges(edges, filter, filterZero, typeWeights, neigh[:0], weights[:0], 0, 0)
				scratch.neighBuf, scratch.weightBuf = neigh, weights
			}
			var uniformShare uint64
			if typeWeights == nil {
				uniformShare = rem / deg
			}
			for i, v := range neigh {
				var share uint64
				if typeWeights == nil {
					share = uniformShare
				} else {
					share = (rem * uint64(weights[i])) / totalW
				}
				if share == 0 || v >= n {
					continue
				}
				distributed += share
				sh32 := uint32(share)
				vKey := v + 1
				h := ((v ^ (v >> 16)) * 0x7feb352d) >> shift
				for {
					ck := slots[h].nodePlusOne
					if ck == 0 {
						if len(touched) >= growLimit {
							slots, touched, shift, uIdx = growPushPPRSlots(slots, touched, queue, qHead, qCount, qMask, uIdx)
							mask = uint32(len(slots) - 1)
							growLimit = len(slots) >> 1
							h = ((v ^ (v >> 16)) * 0x7feb352d) >> shift
							for slots[h].nodePlusOne != 0 {
								h = (h + 1) & mask
							}
						}
						slots[h] = pushPPRSlot{nodePlusOne: vKey, r: sh32}
						touched = append(touched, h)
						touches++
						if sh32 >= eps32 {
							enqueue(h)
						}
						break
					}
					if ck == vKey {
						vsl := &slots[h]
						nr := vsl.r + sh32
						vsl.r = nr
						touches++
						if h == uIdx {
							selfHit = true
						} else if nr >= eps32 && vsl.degFlags&pprFlagQueued == 0 {
							vdf := vsl.degFlags
							if vdf&pprFlagHub != 0 {
								enqueue(h)
							} else if vd1 := vdf & pprDegMask; vd1 == 0 {
								enqueue(h)
							} else {
								vd := uint64(vd1 - 1)
								if vd == 0 || (maxHubDeg > 0 && vd > maxHubDeg) || uint64(nr) >= vd*eps {
									enqueue(h)
								}
							}
						}
						break
					}
					h = (h + 1) & mask
				}
			}
			if cursor == 0 {
				break
			}
		}
		if leftover := rem - distributed; leftover > 0 {
			slots[uIdx].r += uint32(leftover)
		}
		if selfHit {
			vsl := &slots[uIdx]
			if nr := uint64(vsl.r); nr >= eps && vsl.degFlags&pprFlagQueued == 0 {
				if deg == 0 || (maxHubDeg > 0 && deg > maxHubDeg) || nr >= deg*eps {
					enqueue(uIdx)
				}
			}
		}
	}

	// Collect exact Q30 mass accounting, rank touched scores, and reset ONLY
	// touched slots in a single O(touched) pass!
	var massP, massR uint64
	topK := cfg.TopK
	scores := scratch.scores[:0]
	touchedCount := len(touched)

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
		slices.SortFunc(scores, pprCompareDesc)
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
		slices.SortFunc(scores, pprCompareDesc)
	}

	dst = append(dst, scores...)
	scratch.slots = slots
	scratch.touchedSlots = touched[:0]
	scratch.scores = scores[:0]
	scratch.lastStats = PPRStats{
		Pushes:           pushes,
		Touched:          touchedCount,
		Touches:          touches,
		DanglingAbsorbed: danglingAbsorbed,
		HubMass:          hubMass,
		Lost:             lost,
		MassP:            massP,
		MassR:            massR,
	}
	return dst
}

func appendPushPPREdges(
	edges []CSREdge,
	filter EdgeFilter,
	filterZero bool,
	typeWeights *[256]uint32,
	neigh []uint32,
	weights []uint32,
	totalW, maxW uint64,
) ([]uint32, []uint32, uint64, uint64) {
	if filterZero {
		if typeWeights == nil {
			for i := range edges {
				neigh = append(neigh, edges[i].Target)
			}
			return neigh, weights, totalW, maxW
		}
		for i := range edges {
			w := typeWeights[edges[i].Type]
			if w > 0 {
				neigh = append(neigh, edges[i].Target)
				weights = append(weights, w)
				wu := uint64(w)
				totalW += wu
				if wu > maxW {
					maxW = wu
				}
			}
		}
		return neigh, weights, totalW, maxW
	}
	if typeWeights == nil {
		for i := range edges {
			if filter.Matches(edges[i]) {
				neigh = append(neigh, edges[i].Target)
			}
		}
		return neigh, weights, totalW, maxW
	}
	for i := range edges {
		e := edges[i]
		w := typeWeights[e.Type]
		if w > 0 && filter.Matches(e) {
			neigh = append(neigh, e.Target)
			weights = append(weights, w)
			wu := uint64(w)
			totalW += wu
			if wu > maxW {
				maxW = wu
			}
		}
	}
	return neigh, weights, totalW, maxW
}
