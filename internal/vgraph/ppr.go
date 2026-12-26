package vgraph

import (
	"math"
	"math/bits"
	"slices"
)

// Fixed-point constants for deterministic Personalized PageRank (Q34.30).
//
// Using 1<<30 as unit mass guarantees that (residual * alpha) <= 1<<60 < 1<<64,
// eliminating overflow and floating-point rounding drift so outputs are
// bit-identical across arm64, amd64, 386, GOEXPERIMENT=simd, and nosimd.
const (
	// PPRScale represents probability mass 1.0 in Q34.30 integer fixed-point.
	PPRScale uint64 = 1 << 30
	pprShift        = 30

	// DefaultPPRAlpha is the default teleportation probability (0.15).
	DefaultPPRAlpha uint64 = (15 * PPRScale) / 100

	// DefaultPPREpsilon is the default per-degree residual threshold (1e-4).
	DefaultPPREpsilon uint64 = PPRScale / 10000

	// DefaultPPRMaxPushes is the default push iteration cap.
	DefaultPPRMaxPushes = 65536
)

// PPRConfig controls deterministic fixed-point forward-push Personalized PageRank.
type PPRConfig struct {
	// Alpha is the teleport probability in [1, PPRScale]. Zero uses DefaultPPRAlpha.
	Alpha uint64

	// Epsilon is the per-degree residual push threshold in [1, PPRScale].
	// Zero uses DefaultPPREpsilon.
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
}

// PPRScore is one ranked Personalized PageRank output entry.
// Score is expressed in Q34.30 fixed-point mass in [0, PPRScale].
type PPRScore struct {
	Node  uint32
	Score uint64
}

// PPRStats records exact fixed-point accounting from the most recent PPRInto
// or PushPPRInto run. Exact mass conservation holds:
//   - PPRInto:     MassP + MassR == PPRScale
//   - PushPPRInto: MassP + MassR + Lost == PPRScale
type PPRStats struct {
	Pushes  int
	Touched int
	Touches uint64
	// DanglingLeak holds dangling-node mass redistributed back to teleport
	// seeds by PPRInto (zero in PushPPRInto).
	DanglingLeak uint64
	// DanglingAbsorbed holds dangling-node mass absorbed directly into p[u]
	// in closed form by PushPPRInto (zero in PPRInto).
	DanglingAbsorbed uint64
	HubMass          uint64
	Lost             uint64
	MassP            uint64
	MassR            uint64
}

// PPRScratch holds reusable uint32 epoch-stamped p/r working arrays and ring
// queue buffers for PPRInto. Incrementing epoch resets active state in O(1)
// without zeroing multi-MB arrays between queries.
type PPRScratch struct {
	epoch        uint32
	touchedEpoch []uint32
	queuedEpoch  []uint32
	p            []uint64
	r            []uint64
	touched      []uint32
	queue        []uint32
	seeds        []uint32
	neighBuf     []uint32
	edgeBuf      []CSREdge
	scores       []PPRScore
	lastStats    PPRStats
}

// Prepare pre-sizes scratch buffers for a graph of nodeCount nodes so every
// subsequent PPRInto call (including the first) performs zero heap allocations.
func (s *PPRScratch) Prepare(nodeCount uint32) {
	n := int(nodeCount)
	if len(s.touchedEpoch) < n {
		s.touchedEpoch = make([]uint32, n)
		s.queuedEpoch = make([]uint32, n)
		s.p = make([]uint64, n)
		s.r = make([]uint64, n)
	}
	if cap(s.touched) < n {
		s.touched = make([]uint32, 0, n)
	}
	qCap := nextPow2Int(max(16, n))
	if len(s.queue) < qCap {
		s.queue = make([]uint32, qCap)
	}
	if cap(s.seeds) < 64 {
		s.seeds = make([]uint32, 0, 64)
	}
	if cap(s.neighBuf) < 256 {
		s.neighBuf = make([]uint32, 0, 256)
	}
	if cap(s.edgeBuf) < 256 {
		s.edgeBuf = make([]CSREdge, 0, 256)
	}
	if cap(s.scores) < max(256, min(n, 4096)) {
		s.scores = make([]PPRScore, 0, max(256, min(n, 4096)))
	}
}

// LastStats returns the fixed-point conservation and push diagnostics from the
// most recent PPRInto invocation using this scratch.
func (s *PPRScratch) LastStats() PPRStats {
	if s == nil {
		return PPRStats{}
	}
	return s.lastStats
}

// ResetStats clears lastStats to the zero value (used on empty-seed early returns).
func (s *PPRScratch) ResetStats() {
	if s != nil {
		s.lastStats = PPRStats{}
	}
}

func (s *PPRScratch) nextEpoch(nodeCount uint32) uint32 {
	n := int(nodeCount)
	if len(s.touchedEpoch) < n || len(s.queuedEpoch) < n || len(s.p) < n || len(s.r) < n {
		s.Prepare(nodeCount)
		s.epoch = 1
		return 1
	}
	qCap := nextPow2Int(max(16, n))
	if len(s.queue) < qCap {
		s.queue = make([]uint32, qCap)
	}
	if s.epoch == math.MaxUint32 {
		// Clear full slices (not just [:n]) so reuse across varying graph sizes
		// can never observe stale MaxUint32 epochs.
		clear(s.touchedEpoch)
		clear(s.queuedEpoch)
		s.epoch = 1
		return 1
	}
	s.epoch++
	return s.epoch
}

func nextPow2Int(v int) int {
	if v <= 1 {
		return 1
	}
	return 1 << bits.Len(uint(v-1))
}

// PPRInto computes deterministic integer fixed-point forward-push Personalized
// PageRank from seeds, with explicit leak-to-teleport mass conservation for
// dangling (zero-degree or filtered-out) nodes.
//
// Results are appended to dst sorted by Score descending, tie-breaking by Node
// ascending. With a prepared/reused PPRScratch and sufficiently sized dst, this
// allocates 0 B/op and 0 heap mallocs.
func (r *Reader) PPRInto(
	seeds []uint32,
	cfg PPRConfig,
	scratch *PPRScratch,
	dst []PPRScore,
) []PPRScore {
	if !r.Pin() {
		scratch.ResetStats()
		return dst
	}
	defer r.Unpin()
	return pprInto(r, nil, seeds, cfg, scratch, dst)
}

// liveOutDegreeUnpinned returns the exact live unfiltered outgoing degree of v
// across base + delta in O(1) time with zero allocations.
func liveOutDegreeUnpinned(base *Reader, delta *DeltaOverlay, v uint32) uint64 {
	if delta == nil || !delta.nodeHasDelta(v) {
		if base != nil && v < base.header.NodeCount && len(base.outOffsets) > 0 {
			return base.outOffsets[v+1] - base.outOffsets[v]
		}
		return 0
	}
	return delta.liveOutDeg.get(v)
}

func pprInto(
	base *Reader,
	delta *DeltaOverlay,
	seeds []uint32,
	cfg PPRConfig,
	scratch *PPRScratch,
	dst []PPRScore,
) []PPRScore {
	n := graphNodeCount(base, delta)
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
	unfilteredOut := dir == DirOut && filterZero
	maxDegNoOverflow := uint64(math.MaxUint64) / eps

	if scratch == nil {
		scratch = &PPRScratch{}
	}
	epoch := scratch.nextEpoch(n)

	touchedEpoch := scratch.touchedEpoch
	queuedEpoch := scratch.queuedEpoch
	pArr := scratch.p
	rArr := scratch.r
	touched := scratch.touched[:0]
	queue := scratch.queue
	qMask := uint32(len(queue) - 1)
	var qHead, qTail, qCount uint32

	validSeeds := scratch.seeds[:0]
	for _, s := range seeds {
		if s >= n || touchedEpoch[s] == epoch {
			continue
		}
		touchedEpoch[s] = epoch
		pArr[s] = 0
		rArr[s] = 0
		touched = append(touched, s)
		validSeeds = append(validSeeds, s)
	}
	if len(validSeeds) == 0 {
		scratch.touched = touched[:0]
		scratch.seeds = validSeeds[:0]
		scratch.lastStats = PPRStats{}
		return dst
	}

	enqueue := func(v uint32) {
		if queuedEpoch[v] == epoch {
			return
		}
		queuedEpoch[v] = epoch
		queue[qTail] = v
		qTail = (qTail + 1) & qMask
		qCount++
	}

	// Unified enqueue predicate: for unfiltered DirOut, both sealed and delta
	// nodes use the exact same threshold (vDeg == 0 || rv/vDeg >= eps) so a
	// metadata-only delta bit never alters FIFO push order or scores.
	maybeEnqueue := func(v uint32, rv uint64) {
		if queuedEpoch[v] == epoch || rv < eps {
			return
		}
		if unfilteredOut {
			vDeg := liveOutDegreeUnpinned(base, delta, v)
			if vDeg == 0 || (vDeg <= maxDegNoOverflow && rv >= vDeg*eps) {
				enqueue(v)
			}
			return
		}
		enqueue(v)
	}

	// Distribute unit mass (PPRScale = 1<<30) deterministically across validSeeds.
	numSeeds := uint64(len(validSeeds))
	baseSeedMass := PPRScale / numSeeds
	remSeedMass := PPRScale % numSeeds
	for i, s := range validSeeds {
		m := baseSeedMass
		if uint64(i) < remSeedMass {
			m++
		}
		rArr[s] = m
		maybeEnqueue(s, m)
	}

	var pushes int
	var danglingLeak uint64

	distributeDangling := func(u uint32, ru uint64) {
		rArr[u] = 0
		stay := (ru * alpha) >> pprShift
		if stay == 0 && ru > 0 {
			stay = 1
		}
		pArr[u] += stay
		leak := ru - stay
		if leak > 0 {
			danglingLeak += leak
			lBase := leak / numSeeds
			lRem := leak % numSeeds
			for i, s := range validSeeds {
				add := lBase
				if uint64(i) < lRem {
					add++
				}
				if add == 0 {
					continue
				}
				rArr[s] += add
				maybeEnqueue(s, rArr[s])
			}
		}
		pushes++
	}

	var outOffsets []uint64
	var outEdges []CSREdge
	var baseNodeCount uint32
	if base != nil {
		outOffsets = base.outOffsets
		outEdges = base.outEdges
		baseNodeCount = base.header.NodeCount
	}

	for qCount > 0 && pushes < maxPushes {
		u := queue[qHead]
		qHead = (qHead + 1) & qMask
		qCount--
		queuedEpoch[u] = 0

		ru := rArr[u]
		if ru < eps {
			continue
		}

		if unfilteredOut && (delta == nil || !delta.nodeHasDelta(u)) && u < baseNodeCount && len(outOffsets) > 0 {
			start := outOffsets[u]
			end := outOffsets[u+1]
			deg := end - start
			if deg == 0 {
				distributeDangling(u, ru)
				continue
			}
			if deg > maxDegNoOverflow || ru < deg*eps {
				continue
			}
			stay := (ru * alpha) >> pprShift
			if stay == 0 {
				stay = 1
			}
			pArr[u] += stay
			rem := ru - stay
			perEdge := rem / deg
			rArr[u] = rem - perEdge*deg
			pushes++
			if perEdge == 0 {
				continue
			}

			if delta == nil {
				for pos := start; pos < end; pos++ {
					v := outEdges[pos].Target
					var rv uint64
					if touchedEpoch[v] != epoch {
						touchedEpoch[v] = epoch
						pArr[v] = 0
						rv = perEdge
						rArr[v] = rv
						touched = append(touched, v)
					} else {
						rv = rArr[v] + perEdge
						rArr[v] = rv
					}
					if queuedEpoch[v] != epoch && rv >= eps {
						var vDeg uint64
						if v < baseNodeCount {
							vOff := outOffsets[v : v+2]
							vDeg = vOff[1] - vOff[0]
						}
						if vDeg == 0 || (vDeg <= maxDegNoOverflow && rv >= vDeg*eps) {
							queuedEpoch[v] = epoch
							queue[qTail] = v
							qTail = (qTail + 1) & qMask
							qCount++
						}
					}
				}
				continue
			}

			for pos := start; pos < end; pos++ {
				v := outEdges[pos].Target
				if touchedEpoch[v] != epoch {
					touchedEpoch[v] = epoch
					pArr[v] = 0
					rArr[v] = perEdge
					touched = append(touched, v)
				} else {
					rArr[v] += perEdge
				}
				maybeEnqueue(v, rArr[v])
			}
			continue
		}

		// General path (filtered edges, DirIn/DirBoth, or node with DeltaOverlay edits).
		neigh := scratch.neighBuf[:0]
		if dir&DirOut != 0 {
			if delta == nil || !delta.nodeHasDelta(u) {
				if u < baseNodeCount && len(outOffsets) > 0 {
					edges := outEdges[outOffsets[u]:outOffsets[u+1]]
					if filterZero {
						for i := range edges {
							neigh = append(neigh, edges[i].Target)
						}
					} else {
						for i := range edges {
							if filter.Matches(edges[i]) {
								neigh = append(neigh, edges[i].Target)
							}
						}
					}
				}
			} else {
				scratch.edgeBuf = delta.outEdgesIntoUnpinned(u, filter, scratch.edgeBuf[:0])
				for i := range scratch.edgeBuf {
					neigh = append(neigh, scratch.edgeBuf[i].Target)
				}
			}
		}
		if dir&DirIn != 0 {
			if delta == nil || !delta.nodeHasDelta(u) {
				if base != nil && u < baseNodeCount && len(base.inOffsets) > 0 {
					edges := base.inEdges[base.inOffsets[u]:base.inOffsets[u+1]]
					if filterZero {
						for i := range edges {
							neigh = append(neigh, edges[i].Target)
						}
					} else {
						for i := range edges {
							if filter.Matches(edges[i]) {
								neigh = append(neigh, edges[i].Target)
							}
						}
					}
				}
			} else {
				scratch.edgeBuf = delta.inEdgesIntoUnpinned(u, filter, scratch.edgeBuf[:0])
				for i := range scratch.edgeBuf {
					neigh = append(neigh, scratch.edgeBuf[i].Target)
				}
			}
		}
		scratch.neighBuf = neigh

		deg := uint64(len(neigh))
		if deg == 0 {
			distributeDangling(u, ru)
			continue
		}
		if deg > maxDegNoOverflow || ru < deg*eps {
			continue
		}
		stay := (ru * alpha) >> pprShift
		if stay == 0 {
			stay = 1
		}
		pArr[u] += stay
		rem := ru - stay
		perEdge := rem / deg
		rArr[u] = rem - perEdge*deg
		pushes++
		if perEdge == 0 {
			continue
		}
		for _, v := range neigh {
			if v >= n {
				continue
			}
			if touchedEpoch[v] != epoch {
				touchedEpoch[v] = epoch
				pArr[v] = 0
				rArr[v] = perEdge
				touched = append(touched, v)
			} else {
				rArr[v] += perEdge
			}
			maybeEnqueue(v, rArr[v])
		}
	}

	// Collect exact accounting stats and rank non-zero scores deterministically.
	var massP, massR uint64
	topK := cfg.TopK
	scores := scratch.scores[:0]

	if topK > 0 {
		for _, u := range touched {
			pu := pArr[u]
			massP += pu
			massR += rArr[u]
			if pu == 0 {
				continue
			}
			cand := PPRScore{Node: u, Score: pu}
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
		for _, u := range touched {
			pu := pArr[u]
			massP += pu
			massR += rArr[u]
			if pu > 0 {
				scores = append(scores, PPRScore{Node: u, Score: pu})
			}
		}
		slices.SortFunc(scores, pprCompareDesc)
	}

	dst = append(dst, scores...)

	scratch.touched = touched[:0]
	scratch.seeds = validSeeds[:0]
	scratch.scores = scores[:0]
	scratch.lastStats = PPRStats{
		Pushes:       pushes,
		Touched:      len(touched),
		DanglingLeak: danglingLeak,
		MassP:        massP,
		MassR:        massR,
	}
	return dst
}

func pprScoreBetter(a, b PPRScore) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return a.Node < b.Node
}

func pprCompareDesc(a, b PPRScore) int {
	if a.Score > b.Score {
		return -1
	}
	if a.Score < b.Score {
		return 1
	}
	if a.Node < b.Node {
		return -1
	}
	if a.Node > b.Node {
		return 1
	}
	return 0
}

func pprMinHeapSiftUp(h []PPRScore, i int) {
	for i > 0 {
		p := (i - 1) >> 1
		if !pprScoreBetter(h[p], h[i]) {
			break
		}
		h[p], h[i] = h[i], h[p]
		i = p
	}
}

func pprMinHeapSiftDown(h []PPRScore, i int) {
	n := len(h)
	for {
		l := (i << 1) + 1
		if l >= n {
			break
		}
		worst := l
		r := l + 1
		if r < n && pprScoreBetter(h[l], h[r]) {
			worst = r
		}
		if !pprScoreBetter(h[i], h[worst]) {
			break
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}
