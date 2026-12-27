package vgraph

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
	probe := newPushProbe(len(slots))
	fifo := pushFIFO{mask: uint32(len(scratch.queue) - 1)}

	// Insert unique valid seeds (recorded in touched[0..numSeeds-1]).
	var numSeeds uint64
	for _, s := range seeds {
		if s >= n {
			continue
		}
		h := probe.find(slots, s)
		if slots[h].nodePlusOne != 0 {
			continue
		}
		if len(touched) >= probe.limit {
			slots, touched, probe, _ = growPushPPRSlots(slots, touched, scratch.queue, fifo, InvalidNodeID)
			h = probe.find(slots, s)
		}
		slots[h] = pushPPRSlot{nodePlusOne: s + 1, degFlags: pprFlagSeed}
		touched = append(touched, h)
		numSeeds++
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
		if m >= eps {
			fifo.enqueue(scratch, slots, si)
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

	if delta == nil && filterZero && !hasHubHook && (dir == DirOut || dir == DirIn) && base != nil {
		offsets, edges := outOffsets, outEdges
		if dir == DirIn {
			offsets, edges = inOffsets, inEdges
		}
		return scratch.pushCSR(offsets, edges, baseNodeCount, n, slots, touched, probe, fifo, alpha, eps, maxPushes, &cfg, dst)
	}

	for fifo.count > 0 && pushes < maxPushes {
		uIdx := fifo.pop(scratch.queue)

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
					h := probe.find(slots, v)
					if slots[h].nodePlusOne == 0 {
						if len(touched) >= probe.limit {
							slots, touched, probe, uIdx = growPushPPRSlots(slots, touched, scratch.queue, fifo, uIdx)
							h = probe.find(slots, v)
						}
						slots[h] = pushPPRSlot{nodePlusOne: v + 1}
						touched = append(touched, h)
					}
					slots[h].p += uint32(add)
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
					h := probe.find(slots, v)
					if slots[h].nodePlusOne == 0 {
						if len(touched) >= probe.limit {
							slots, touched, probe, uIdx = growPushPPRSlots(slots, touched, scratch.queue, fifo, uIdx)
							h = probe.find(slots, v)
						}
						slots[h] = pushPPRSlot{nodePlusOne: v + 1}
						touched = append(touched, h)
					}
					slots[h].r += q32
					touches++
					if h == uIdx {
						selfHit = true
					} else if slots[h].ready(eps, maxHubDeg) {
						fifo.enqueue(scratch, slots, h)
					}
				}
				if selfHit {
					vsl := &slots[uIdx]
					if nr := uint64(vsl.r); nr >= eps && vsl.degFlags&pprFlagQueued == 0 {
						if deg == 0 || (maxHubDeg > 0 && deg > maxHubDeg) || nr >= deg*eps {
							fifo.enqueue(scratch, slots, uIdx)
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
				h := probe.find(slots, v)
				if slots[h].nodePlusOne == 0 {
					if len(touched) >= probe.limit {
						slots, touched, probe, uIdx = growPushPPRSlots(slots, touched, scratch.queue, fifo, uIdx)
						h = probe.find(slots, v)
					}
					slots[h] = pushPPRSlot{nodePlusOne: v + 1}
					touched = append(touched, h)
				}
				slots[h].r += sh32
				touches++
				if h == uIdx {
					selfHit = true
				} else if slots[h].ready(eps, maxHubDeg) {
					fifo.enqueue(scratch, slots, h)
				}
			}
			if leftover := rem - distributed; leftover > 0 {
				slots[uIdx].r += uint32(leftover)
			}
			if selfHit {
				vsl := &slots[uIdx]
				if nr := uint64(vsl.r); nr >= eps && vsl.degFlags&pprFlagQueued == 0 {
					if deg == 0 || (maxHubDeg > 0 && deg > maxHubDeg) || nr >= deg*eps {
						fifo.enqueue(scratch, slots, uIdx)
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
				h := probe.find(slots, v)
				if slots[h].nodePlusOne == 0 {
					if len(touched) >= probe.limit {
						slots, touched, probe, uIdx = growPushPPRSlots(slots, touched, scratch.queue, fifo, uIdx)
						h = probe.find(slots, v)
					}
					slots[h] = pushPPRSlot{nodePlusOne: v + 1}
					touched = append(touched, h)
				}
				slots[h].r += sh32
				touches++
				if h == uIdx {
					selfHit = true
				} else if slots[h].ready(eps, maxHubDeg) {
					fifo.enqueue(scratch, slots, h)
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
					fifo.enqueue(scratch, slots, uIdx)
				}
			}
		}
	}

	return scratch.finishPush(slots, touched, dst, cfg.TopK, PPRStats{
		Pushes: pushes, Touches: touches, DanglingAbsorbed: danglingAbsorbed,
		HubMass: hubMass, Lost: lost,
	})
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
