package codec

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// Table-level MDL Bayes-net conditional code domain model (in-degree <= 2,
// depth <= 3). Unifies strict functional dependencies (rank == 0, b* == 0)
// and soft statistical correlations under a single deterministic, epoch-scoped
// rank-arena representation protected by Castagnoli CRC32C.
const (
	cmdlMagic             = "CMDL"
	cmdlVersion     uint8 = 1
	cmdlMaxInDegree       = 2
	cmdlMaxDepth          = 3
	cmdlHeaderLen         = 24
	cmdlMaxCols           = 256
	cmdlMaxArena          = 1 << 22
	cmdlNoParent          = ^uint32(0)
)

var (
	// ErrCondCorrupt reports a corrupt or invalid conditional model or column frame.
	ErrCondCorrupt = errors.New("codec: corrupt conditional code domain frame")
	// ErrCondCycle reports a cycle in the conditional dependency DAG.
	ErrCondCycle = errors.New("codec: conditional dependency DAG contains a cycle")
	// ErrCondDepth reports a DAG edge exceeding the maximum depth (3).
	ErrCondDepth = errors.New("codec: conditional dependency DAG exceeds maximum depth")
	// ErrCondInvalid reports invalid caller input or mismatched dimensions.
	ErrCondInvalid = errors.New("codec: invalid conditional code domain input")
)

// CondLearnOptions configures MDL conditional DAG learning.
type CondLearnOptions struct {
	Epoch           uint64    // epoch identifier stamped into serialized models
	MinSupport      int       // minimum context frequency before backing off to marginal (default 8)
	QueryHeatPenBit []float64 // optional per-column penalty in bits/row keeping hot filter cols marginal
	MaxInDegree     int       // clamped to [1, 2]; default 2
	MaxDepth        int       // clamped to [1, 3]; default 3
}

func (o CondLearnOptions) normalized() CondLearnOptions {
	if o.MinSupport <= 0 {
		o.MinSupport = 8
	}
	if o.MaxInDegree <= 0 || o.MaxInDegree > cmdlMaxInDegree {
		o.MaxInDegree = cmdlMaxInDegree
	}
	if o.MaxDepth <= 0 || o.MaxDepth > cmdlMaxDepth {
		o.MaxDepth = cmdlMaxDepth
	}
	return o
}

// CondEdge describes one column's learned conditional rank domain.
// When ParentCount == 0, the column stays marginal (no conditioning).
type CondEdge struct {
	Child       uint32
	ParentCount uint8
	Parent0     uint32
	Parent1     uint32
	Parent0Card uint32
	Parent1Card uint32
	ChildCard   uint32
	BitWidth    uint8
	MinSupport  uint32
	NumContexts uint32
	RankOff     []uint32 // len == NumContexts; offset into Arena for each context
	Arena       []uint32 // flattened context-sorted code lists (length ChildCard per unique list)
	MDLGainBits float64  // positive net MDL gain when ParentCount > 0
}

// CondModel holds the deterministic epoch-scoped conditional DAG for a table.
// Immutable once learned or opened; safe for concurrent read-only use.
type CondModel struct {
	Epoch uint64
	Cols  uint32
	Edges []CondEdge
	Depth []uint8
}

// SelectOptimalBitWidth returns the bitwidth b* in [0, ceil(log2(cardY))] that
// minimizes expected per-row cost:
//
//	b + eps(b) * (ceil(log2(cardY)) + ceil(log2(n)))
//
// where eps(b) is the fraction of rows whose context-sorted rank >= 2^b.
func SelectOptimalBitWidth(rankHist []uint32, n int, cardY uint32) (bestB uint8, bestCost float64, eps float64) {
	if n <= 0 || cardY <= 1 {
		return 0, 0, 0
	}
	maxB := uint8(bits.Len32(cardY - 1))
	patchCost := float64(maxB) + float64(bits.Len32(uint32(max(n-1, 1))))
	bestB = maxB
	bestCost = float64(maxB)
	eps = 0

	// Prefix sum of rows with rank < 2^b.
	prefix := uint64(0)
	limit := uint32(1)
	for b := uint8(0); b <= maxB; b++ {
		if b == 0 {
			if len(rankHist) > 0 {
				prefix = uint64(rankHist[0])
			}
		} else {
			prev := uint32(1) << (b - 1)
			limit = uint32(1) << b
			if limit > cardY {
				limit = cardY
			}
			for r := prev; r < limit && int(r) < len(rankHist); r++ {
				prefix += uint64(rankHist[r])
			}
		}
		overflow := float64(uint64(n)-prefix) / float64(n)
		cost := float64(b) + overflow*patchCost
		if cost < bestCost {
			bestCost = cost
			bestB = b
			eps = overflow
		}
	}
	return bestB, bestCost, eps
}

type condLearnScratch struct {
	margEnt     []float64
	margOrder   []uint32
	counts      []uint32
	used        []bool
	ctxCounts   []uint32
	tbl         []uint32
	arena       []uint32
	rankOff     []uint32
	bestArena   []uint32
	bestRankOff []uint32
	inv         []uint32
	rankHist    []uint32
	sortTmp     []uint32
}

// Limit each uint32 buffer to one full candidate contingency table.
const condPoolMaxCodes = 1 << 20

var condLearnPool = memlife.NewPool(nil, (*condLearnScratch).resetForPool)

func (sc *condLearnScratch) resetForPool() bool {
	sc.margEnt = memlife.ReuseCap(sc.margEnt, cmdlMaxCols)
	sc.used = memlife.ReuseCap(sc.used, cmdlMaxCols)
	sc.margOrder = memlife.ReuseCap(sc.margOrder, condPoolMaxCodes)
	sc.counts = memlife.ReuseCap(sc.counts, condPoolMaxCodes)
	sc.ctxCounts = memlife.ReuseCap(sc.ctxCounts, condPoolMaxCodes)
	sc.tbl = memlife.ReuseCap(sc.tbl, condPoolMaxCodes)
	sc.arena = memlife.ReuseCap(sc.arena, condPoolMaxCodes)
	sc.rankOff = memlife.ReuseCap(sc.rankOff, condPoolMaxCodes)
	sc.bestArena = memlife.ReuseCap(sc.bestArena, condPoolMaxCodes)
	sc.bestRankOff = memlife.ReuseCap(sc.bestRankOff, condPoolMaxCodes)
	sc.inv = memlife.ReuseCap(sc.inv, condPoolMaxCodes)
	sc.rankHist = memlife.ReuseCap(sc.rankHist, condPoolMaxCodes)
	sc.sortTmp = memlife.ReuseCap(sc.sortTmp, condPoolMaxCodes)
	return true
}

func growU32Zero(s []uint32, n int) []uint32 {
	if cap(s) < n {
		return make([]uint32, n)
	}
	out := s[:n]
	clear(out)
	return out
}

func copyU32Into(dst, src []uint32) []uint32 {
	if len(src) == 0 {
		return dst[:0]
	}
	if cap(dst) < len(src) {
		dst = make([]uint32, len(src))
	} else {
		dst = dst[:len(src)]
	}
	copy(dst, src)
	return dst
}

// LearnCondModel learns a table-level MDL Bayes-net DAG over dictionary-coded
// columns. All columns must have identical row length n.
func LearnCondModel(cols [][]uint32, cards []uint32, opts CondLearnOptions) (*CondModel, error) {
	model := &CondModel{}
	if err := model.Learn(cols, cards, opts); err != nil {
		return nil, err
	}
	return model, nil
}

// Learn fits a table-level MDL Bayes-net DAG into dst, reusing
// dst.Edges, dst.Depth, and edge RankOff/Arena backing arrays so warm calls
// allocate zero heap bytes. All columns must have identical row length n.
func (dst *CondModel) Learn(cols [][]uint32, cards []uint32, opts CondLearnOptions) error {
	if dst == nil {
		return ErrCondInvalid
	}
	mCols := len(cols)
	if mCols == 0 || mCols > cmdlMaxCols || len(cards) != mCols {
		return ErrCondInvalid
	}
	n := len(cols[0])
	for c := range mCols {
		if len(cols[c]) != n {
			return ErrCondInvalid
		}
		if cards[c] == 0 {
			var mx uint32
			for _, v := range cols[c] {
				if v > mx {
					mx = v
				}
			}
			if n > 0 {
				cards[c] = mx + 1
			}
		}
	}
	opts = opts.normalized()
	if cap(dst.Edges) < mCols {
		dst.Edges = make([]CondEdge, mCols)
	} else {
		dst.Edges = dst.Edges[:mCols]
	}
	if cap(dst.Depth) < mCols {
		dst.Depth = make([]uint8, mCols)
	} else {
		dst.Depth = dst.Depth[:mCols]
		clear(dst.Depth)
	}
	dst.Epoch = opts.Epoch
	dst.Cols = uint32(mCols)
	model := dst

	// Initialize every column as marginal while retaining nested slice capacity.
	for c := range mCols {
		cardY := cards[c]
		var bw uint8
		if cardY > 1 {
			bw = uint8(bits.Len32(cardY - 1))
		}
		rankOff := model.Edges[c].RankOff[:0]
		arena := model.Edges[c].Arena[:0]
		model.Edges[c] = CondEdge{
			Child:      uint32(c),
			Parent0:    cmdlNoParent,
			Parent1:    cmdlNoParent,
			ChildCard:  cardY,
			BitWidth:   bw,
			MinSupport: uint32(opts.MinSupport),
			RankOff:    rankOff,
			Arena:      arena,
		}
	}
	if n == 0 {
		return nil
	}

	sc := condLearnPool.Get()
	defer condLearnPool.Put(sc)

	// Precompute marginal entropy & ordering per column using pooled scratch.
	if cap(sc.margEnt) < mCols {
		sc.margEnt = make([]float64, mCols)
	} else {
		sc.margEnt = sc.margEnt[:mCols]
	}
	// Keep the column views on the stack. The pool owns only flat codes.
	var total uint64
	for _, card := range cards {
		total += uint64(card)
	}
	if total > math.MaxInt/4 {
		return ErrCondInvalid
	}
	if cap(sc.margOrder) < int(total) {
		sc.margOrder = make([]uint32, int(total))
	}
	remaining := sc.margOrder[:int(total)]
	var margOrder [cmdlMaxCols][]uint32

	if cap(sc.used) < mCols {
		sc.used = make([]bool, mCols)
	} else {
		sc.used = sc.used[:mCols]
		clear(sc.used)
	}
	margEnt := sc.margEnt
	used := sc.used
	for c := range mCols {
		sc.counts = growU32Zero(sc.counts, int(cards[c]))
		for _, v := range cols[c] {
			if v < cards[c] {
				sc.counts[v]++
			}
		}
		margEnt[c] = shannonEntropy(sc.counts, n)
		width := len(sc.counts)
		margOrder[c] = sortedCodesByCountInto(remaining[:width:width], sc.counts)
		remaining = remaining[width:]
	}

	// Greedy edge selection sorted by positive net MDL gain while maintaining
	// acyclicity and depth <= MaxDepth.
	for range mCols {
		bestChild := -1
		var bestEdge CondEdge
		bestGain := 0.0
		for child := range mCols {
			if used[child] || cards[child] <= 1 {
				continue
			}
			heat := 0.0
			if child < len(opts.QueryHeatPenBit) {
				heat = opts.QueryHeatPenBit[child]
			}
			baseBits := float64(n) * float64(bits.Len32(cards[child]-1))

			// Try 1-parent candidates.
			for p0 := range mCols {
				if p0 == child || cards[p0] <= 1 {
					continue
				}
				if cards[p0] > 4096 || model.wouldCreateCycleOrExceedDepth(child, p0, -1, opts.MaxDepth) {
					continue
				}
				cand, gain := sc.evalCandidateEdge(cols, cards, child, p0, -1, margEnt[child], margOrder[child], opts.MinSupport, heat, baseBits)
				if gain > 0 && (bestChild < 0 ||
					(cand.BitWidth == 0 && bestEdge.BitWidth > 0 && gain >= bestGain*0.98) ||
					(!(bestEdge.BitWidth == 0 && cand.BitWidth > 0 && bestGain >= gain*0.98) && gain > bestGain)) {
					bestGain = gain
					bestChild = child
					sc.bestRankOff = copyU32Into(sc.bestRankOff, cand.RankOff)
					sc.bestArena = copyU32Into(sc.bestArena, cand.Arena)
					cand.RankOff = nil
					cand.Arena = nil
					bestEdge = cand
				}
			}

			// Try 2-parent candidates when allowed.
			if opts.MaxInDegree >= 2 {
				for p0 := range mCols {
					if p0 == child || cards[p0] <= 1 || cards[p0] > 256 {
						continue
					}
					for p1 := p0 + 1; p1 < mCols; p1++ {
						if p1 == child || cards[p1] <= 1 || cards[p1] > 256 {
							continue
						}
						if uint64(cards[p0])*uint64(cards[p1]) > 4096 {
							continue
						}
						if model.wouldCreateCycleOrExceedDepth(child, p0, p1, opts.MaxDepth) {
							continue
						}
						cand, gain := sc.evalCandidateEdge(cols, cards, child, p0, p1, margEnt[child], margOrder[child], opts.MinSupport, heat, baseBits)
						if gain > bestGain {
							bestGain = gain
							bestChild = child
							sc.bestRankOff = copyU32Into(sc.bestRankOff, cand.RankOff)
							sc.bestArena = copyU32Into(sc.bestArena, cand.Arena)
							cand.RankOff = nil
							cand.Arena = nil
							bestEdge = cand
						}
					}
				}
			}
		}
		if bestChild < 0 {
			break
		}
		used[bestChild] = true
		bestEdge.RankOff = copyU32Into(model.Edges[bestChild].RankOff, sc.bestRankOff)
		bestEdge.Arena = copyU32Into(model.Edges[bestChild].Arena, sc.bestArena)
		model.Edges[bestChild] = bestEdge
		model.recomputeDepths()
	}
	return nil
}

func (sc *condLearnScratch) evalCandidateEdge(
	cols [][]uint32,
	cards []uint32,
	child, p0, p1 int,
	margEntropy float64,
	margOrder []uint32,
	minSupport int,
	heatPenBit float64,
	baseFlatBits float64,
) (CondEdge, float64) {
	n := len(cols[child])
	cardY := cards[child]
	p0Card := cards[p0]
	p1Card := uint32(1)
	pCount := uint8(1)
	if p1 >= 0 {
		p1Card = cards[p1]
		pCount = 2
	}
	nCtx := int(uint64(p0Card) * uint64(p1Card))
	// Single flat contingency table [nCtx * cardY].
	if uint64(nCtx)*uint64(cardY) > 1<<20 {
		return CondEdge{}, -1
	}
	ctxCounts := growU32Zero(sc.ctxCounts, nCtx)
	tbl := growU32Zero(sc.tbl, nCtx*int(cardY))
	sc.ctxCounts = ctxCounts
	sc.tbl = tbl
	for r := range n {
		ctx := int(cols[p0][r])
		if p1 >= 0 {
			ctx = ctx*int(p1Card) + int(cols[p1][r])
		}
		y := cols[child][r]
		ctxCounts[ctx]++
		tbl[ctx*int(cardY)+int(y)]++
	}

	// Build arena with marginal backoff at offset 0 for low-support contexts.
	arena := append(sc.arena[:0], margOrder...)
	rankOff := growU32Zero(sc.rankOff, nCtx)
	sc.rankOff = rankOff
	supported := 0
	condH := 0.0
	for ctx := range nCtx {
		cnt := ctxCounts[ctx]
		if int(cnt) < minSupport {
			rankOff[ctx] = 0
			condH += (float64(cnt) / float64(n)) * margEntropy
			continue
		}
		supported++
		rowCounts := tbl[ctx*int(cardY) : (ctx+1)*int(cardY)]
		condH += (float64(cnt) / float64(n)) * shannonEntropy(rowCounts, int(cnt))
		off := uint32(len(arena))
		rankOff[ctx] = off
		sc.sortTmp = sortedCodesByCountInto(sc.sortTmp, rowCounts)
		arena = append(arena, sc.sortTmp...)
	}
	sc.arena = arena
	if supported == 0 {
		return CondEdge{}, -1
	}

	// Build inverse rank map for computing rank histogram across all rows.
	inv := growU32Zero(sc.inv, nCtx*int(cardY))
	sc.inv = inv
	for ctx := range nCtx {
		off := rankOff[ctx]
		list := arena[off : off+cardY]
		base := ctx * int(cardY)
		for rk, code := range list {
			inv[base+int(code)] = uint32(rk)
		}
	}
	rankHist := growU32Zero(sc.rankHist, int(cardY))
	sc.rankHist = rankHist
	for r := range n {
		ctx := int(cols[p0][r])
		if p1 >= 0 {
			ctx = ctx*int(p1Card) + int(cols[p1][r])
		}
		rk := inv[ctx*int(cardY)+int(cols[child][r])]
		rankHist[rk]++
	}

	bestB, bestPerRow, _ := SelectOptimalBitWidth(rankHist, n, cardY)
	storedPerCtx := min(int(cardY), 1<<bestB)
	if bestB == 0 {
		storedPerCtx = 1
	}
	codeBits := float64(bits.Len32(cardY - 1))
	modelBits := 64.0 + float64(supported)*float64(storedPerCtx)*codeBits + float64(nCtx)*16.0
	heatBits := heatPenBit * float64(n)
	entropyGain := float64(n)*(margEntropy-condH) - modelBits - heatBits
	wireCost := float64(n)*bestPerRow + modelBits + heatBits
	if entropyGain <= 0 || wireCost >= baseFlatBits {
		return CondEdge{}, -1
	}

	edge := CondEdge{
		Child:       uint32(child),
		ParentCount: pCount,
		Parent0:     uint32(p0),
		Parent1:     cmdlNoParent,
		Parent0Card: p0Card,
		Parent1Card: 0,
		ChildCard:   cardY,
		BitWidth:    bestB,
		MinSupport:  uint32(minSupport),
		NumContexts: uint32(nCtx),
		RankOff:     rankOff,
		Arena:       arena,
		MDLGainBits: entropyGain,
	}
	if p1 >= 0 {
		edge.Parent1 = uint32(p1)
		edge.Parent1Card = p1Card
	}
	return edge, entropyGain
}

func shannonEntropy(counts []uint32, total int) float64 {
	if total <= 0 {
		return 0
	}
	inv := 1.0 / float64(total)
	h := 0.0
	for _, c := range counts {
		if c == 0 {
			continue
		}
		p := float64(c) * inv
		h -= p * math.Log2(p)
	}
	return h
}

func sortedCodesByCountInto(dst, counts []uint32) []uint32 {
	n := len(counts)
	if cap(dst) < n {
		dst = make([]uint32, n)
	} else {
		dst = dst[:n]
	}
	for i := range n {
		dst[i] = uint32(i)
	}
	// Deterministic zero-alloc shellsort (descending count, ascending code).
	// Avoids sort.Slice's reflectlite.Swapper allocation on every call.
	for gap := n >> 1; gap > 0; gap >>= 1 {
		for i := gap; i < n; i++ {
			v := dst[i]
			cv := counts[v]
			j := i
			for j >= gap {
				prev := dst[j-gap]
				cp := counts[prev]
				if cp > cv || (cp == cv && prev < v) {
					break
				}
				dst[j] = prev
				j -= gap
			}
			dst[j] = v
		}
	}
	return dst
}

func (m *CondModel) wouldCreateCycleOrExceedDepth(child, p0, p1, maxDepth int) bool {
	saved := m.Edges[child]
	m.Edges[child].ParentCount = 1
	m.Edges[child].Parent0 = uint32(p0)
	m.Edges[child].Parent1 = cmdlNoParent
	if p1 >= 0 {
		m.Edges[child].ParentCount = 2
		m.Edges[child].Parent1 = uint32(p1)
	}
	err := validateDAG(m.Edges, maxDepth)
	m.Edges[child] = saved
	return err != nil
}

func validateDAG(edges []CondEdge, maxDepth int) error {
	n := len(edges)
	var stateBuf [64]uint8
	var depthBuf [64]int
	var state []uint8
	var depth []int
	if n <= len(stateBuf) {
		state = stateBuf[:n]
		depth = depthBuf[:n]
	} else {
		state = make([]uint8, n)
		depth = make([]int, n)
	}
	for i := range n {
		if _, err := condValidateDFS(i, edges, state, depth, maxDepth); err != nil {
			return err
		}
	}
	return nil
}

func condValidateDFS(u int, edges []CondEdge, state []uint8, depth []int, maxDepth int) (int, error) {
	n := len(edges)
	if state[u] == 1 {
		return 0, ErrCondCycle
	}
	if state[u] == 2 {
		return depth[u], nil
	}
	state[u] = 1
	e := &edges[u]
	if e.ParentCount > cmdlMaxInDegree {
		return 0, ErrCondCorrupt
	}
	d := 0
	if e.ParentCount >= 1 {
		if int(e.Parent0) >= n || int(e.Parent0) == u {
			return 0, ErrCondCycle
		}
		pd, err := condValidateDFS(int(e.Parent0), edges, state, depth, maxDepth)
		if err != nil {
			return 0, err
		}
		if pd+1 > d {
			d = pd + 1
		}
	}
	if e.ParentCount == 2 {
		if int(e.Parent1) >= n || int(e.Parent1) == u {
			return 0, ErrCondCycle
		}
		pd, err := condValidateDFS(int(e.Parent1), edges, state, depth, maxDepth)
		if err != nil {
			return 0, err
		}
		if pd+1 > d {
			d = pd + 1
		}
	}
	if d > maxDepth {
		return 0, ErrCondDepth
	}
	state[u] = 2
	depth[u] = d
	return d, nil
}

func (m *CondModel) recomputeDepths() {
	n := len(m.Edges)
	if cap(m.Depth) < n {
		m.Depth = make([]uint8, n)
	} else {
		m.Depth = m.Depth[:n]
	}
	for i := range n {
		m.Depth[i] = condCalcDepth(i, m.Edges)
	}
}

func condCalcDepth(u int, edges []CondEdge) uint8 {
	e := &edges[u]
	var d uint8
	if e.ParentCount >= 1 {
		if pd := condCalcDepth(int(e.Parent0), edges) + 1; pd > d {
			d = pd
		}
	}
	if e.ParentCount == 2 {
		if pd := condCalcDepth(int(e.Parent1), edges) + 1; pd > d {
			d = pd
		}
	}
	return d
}

// MarshalModelInto serializes m into a deterministic Castagnoli CRC32C frame.
func (m *CondModel) MarshalModelInto(dst []byte) ([]byte, error) {
	if m == nil || len(m.Edges) != int(m.Cols) || m.Cols > cmdlMaxCols {
		return nil, ErrCondInvalid
	}
	if err := validateDAG(m.Edges, cmdlMaxDepth); err != nil {
		return nil, err
	}
	start := len(dst)
	dst = append(dst, cmdlMagic[0], cmdlMagic[1], cmdlMagic[2], cmdlMagic[3], cmdlVersion, 0, cmdlMaxInDegree, cmdlMaxDepth)
	dst = binary.LittleEndian.AppendUint64(dst, m.Epoch)
	dst = binary.LittleEndian.AppendUint32(dst, m.Cols)
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	for i := range m.Edges {
		e := &m.Edges[i]
		dst = binary.LittleEndian.AppendUint32(dst, e.Child)
		dst = append(dst, e.ParentCount, e.BitWidth, 0, 0)
		dst = binary.LittleEndian.AppendUint32(dst, e.Parent0)
		dst = binary.LittleEndian.AppendUint32(dst, e.Parent1)
		dst = binary.LittleEndian.AppendUint32(dst, e.Parent0Card)
		dst = binary.LittleEndian.AppendUint32(dst, e.Parent1Card)
		dst = binary.LittleEndian.AppendUint32(dst, e.ChildCard)
		dst = binary.LittleEndian.AppendUint32(dst, e.MinSupport)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(e.RankOff)))
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(e.Arena)))
		for _, off := range e.RankOff {
			dst = binary.LittleEndian.AppendUint32(dst, off)
		}
		for _, code := range e.Arena {
			dst = binary.LittleEndian.AppendUint32(dst, code)
		}
	}
	return appendFrameCRC(dst, start), nil
}

// OpenCondModel validates a CMDL model frame (magic, version, CRC32C, cycles,
// depth > 3, and out-of-bounds arena indices) and returns an immutable CondModel.
func OpenCondModel(src []byte) (*CondModel, error) {
	m := &CondModel{}
	if err := m.Open(src); err != nil {
		return nil, err
	}
	return m, nil
}

// Open validates a CMDL model frame and populates dst, reusing
// dst.Edges and nested slices for 0 B/op, 0 allocs/op warm opens.
func (dst *CondModel) Open(src []byte) error {
	if dst == nil || len(src) < cmdlHeaderLen+frameCRCLen {
		return ErrCondCorrupt
	}
	if string(src[:4]) != cmdlMagic || src[4] != cmdlVersion || src[5] != 0 || src[6] != cmdlMaxInDegree || src[7] != cmdlMaxDepth {
		return ErrCondCorrupt
	}
	if !validCRC(src) {
		return ErrCondCorrupt
	}
	epoch := binary.LittleEndian.Uint64(src[8:])
	nCols := binary.LittleEndian.Uint32(src[16:])
	reserved := binary.LittleEndian.Uint32(src[20:])
	if nCols == 0 || nCols > cmdlMaxCols || reserved != 0 {
		return ErrCondCorrupt
	}
	body := src[cmdlHeaderLen : len(src)-frameCRCLen]
	pos := 0
	edges := dst.Edges
	if cap(edges) < int(nCols) {
		edges = make([]CondEdge, nCols)
	} else {
		edges = edges[:nCols]
	}
	for i := range int(nCols) {
		if pos+40 > len(body) {
			return ErrCondCorrupt
		}
		child := binary.LittleEndian.Uint32(body[pos:])
		pCount := body[pos+4]
		bw := body[pos+5]
		if body[pos+6] != 0 || body[pos+7] != 0 || child != uint32(i) || pCount > cmdlMaxInDegree || bw > 32 {
			return ErrCondCorrupt
		}
		p0 := binary.LittleEndian.Uint32(body[pos+8:])
		p1 := binary.LittleEndian.Uint32(body[pos+12:])
		p0Card := binary.LittleEndian.Uint32(body[pos+16:])
		p1Card := binary.LittleEndian.Uint32(body[pos+20:])
		childCard := binary.LittleEndian.Uint32(body[pos+24:])
		minSup := binary.LittleEndian.Uint32(body[pos+28:])
		nOff := binary.LittleEndian.Uint32(body[pos+32:])
		nArena := binary.LittleEndian.Uint32(body[pos+36:])
		pos += 40
		if nArena > cmdlMaxArena || uint64(pos)+(uint64(nOff)+uint64(nArena))*4 > uint64(len(body)) {
			return ErrCondCorrupt
		}
		rankOff := edges[i].RankOff
		if cap(rankOff) < int(nOff) {
			rankOff = make([]uint32, nOff)
		} else {
			rankOff = rankOff[:nOff]
		}
		for j := range int(nOff) {
			off := binary.LittleEndian.Uint32(body[pos:])
			pos += 4
			if uint64(off)+uint64(childCard) > uint64(nArena) {
				return ErrCondCorrupt
			}
			rankOff[j] = off
		}
		arena := edges[i].Arena
		if cap(arena) < int(nArena) {
			arena = make([]uint32, nArena)
		} else {
			arena = arena[:nArena]
		}
		for j := range int(nArena) {
			code := binary.LittleEndian.Uint32(body[pos:])
			pos += 4
			if code >= childCard {
				return ErrCondCorrupt
			}
			arena[j] = code
		}
		if pCount >= 1 && nOff != p0Card*max(p1Card, 1) {
			return ErrCondCorrupt
		}
		edges[i] = CondEdge{
			Child:       child,
			ParentCount: pCount,
			Parent0:     p0,
			Parent1:     p1,
			Parent0Card: p0Card,
			Parent1Card: p1Card,
			ChildCard:   childCard,
			BitWidth:    bw,
			MinSupport:  minSup,
			NumContexts: nOff,
			RankOff:     rankOff,
			Arena:       arena,
		}
	}
	if pos != len(body) {
		return ErrCondCorrupt
	}
	if err := validateDAG(edges, cmdlMaxDepth); err != nil {
		return err
	}
	dst.Epoch = epoch
	dst.Cols = nCols
	dst.Edges = edges
	dst.recomputeDepths()
	return nil
}
