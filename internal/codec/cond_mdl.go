package codec

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"math/bits"
	"sort"
)

// Table-level MDL Bayes-net conditional code domain model (in-degree <= 2,
// depth <= 3). Unifies strict functional dependencies (rank == 0, b* == 0)
// and soft statistical correlations under a single deterministic, epoch-scoped
// rank-arena representation protected by Castagnoli CRC32C.
const (
	cmdlMagic0 = 'C'
	cmdlMagic1 = 'M'
	cmdlMagic2 = 'D'
	cmdlMagic3 = 'L'

	cmdlVersion     uint8 = 1
	cmdlMaxInDegree       = 2
	cmdlMaxDepth          = 3
	cmdlHeaderLen         = 24
	cmdlTrailerLen        = 4
	cmdlMaxCols           = 256
	cmdlMaxArena          = 1 << 22
	cmdlNoParent          = ^uint32(0)
)

var (
	condCRCTable = crc32c.Table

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

func (o CondLearnOptions) normalized(nCols int) CondLearnOptions {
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

// LearnCondModel learns a table-level MDL Bayes-net DAG over dictionary-coded
// columns. All columns must have identical row length n.
func LearnCondModel(cols [][]uint32, cards []uint32, opts CondLearnOptions) (*CondModel, error) {
	mCols := len(cols)
	if mCols == 0 || mCols > cmdlMaxCols || len(cards) != mCols {
		return nil, ErrCondInvalid
	}
	n := len(cols[0])
	for c := range mCols {
		if len(cols[c]) != n {
			return nil, ErrCondInvalid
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
	opts = opts.normalized(mCols)
	model := &CondModel{
		Epoch: opts.Epoch,
		Cols:  uint32(mCols),
		Edges: make([]CondEdge, mCols),
		Depth: make([]uint8, mCols),
	}
	// Initialize every column as marginal.
	for c := range mCols {
		cardY := cards[c]
		var bw uint8
		if cardY > 1 {
			bw = uint8(bits.Len32(cardY - 1))
		}
		model.Edges[c] = CondEdge{
			Child:      uint32(c),
			Parent0:    cmdlNoParent,
			Parent1:    cmdlNoParent,
			ChildCard:  cardY,
			BitWidth:   bw,
			MinSupport: uint32(opts.MinSupport),
		}
	}
	if n == 0 {
		return model, nil
	}

	// Precompute marginal entropy & ordering per column.
	margEnt := make([]float64, mCols)
	margOrder := make([][]uint32, mCols)
	for c := range mCols {
		counts := make([]uint32, cards[c])
		for _, v := range cols[c] {
			if v < cards[c] {
				counts[v]++
			}
		}
		margEnt[c] = shannonEntropy(counts, n)
		margOrder[c] = sortedCodesByCount(counts)
	}

	// Greedy edge selection sorted by positive net MDL gain while maintaining
	// acyclicity and depth <= MaxDepth.
	used := make([]bool, mCols)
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
				if cards[p0] > 4096 || wouldCreateCycleOrExceedDepth(model, child, p0, -1, opts.MaxDepth) {
					continue
				}
				cand, gain := evalCandidateEdge(cols, cards, child, p0, -1, margEnt[child], margOrder[child], opts.MinSupport, heat, baseBits)
				if gain > 0 && (bestChild < 0 ||
					(cand.BitWidth == 0 && bestEdge.BitWidth > 0 && gain >= bestGain*0.98) ||
					(!(bestEdge.BitWidth == 0 && cand.BitWidth > 0 && bestGain >= gain*0.98) && gain > bestGain)) {
					bestGain = gain
					bestChild = child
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
						if wouldCreateCycleOrExceedDepth(model, child, p0, p1, opts.MaxDepth) {
							continue
						}
						cand, gain := evalCandidateEdge(cols, cards, child, p0, p1, margEnt[child], margOrder[child], opts.MinSupport, heat, baseBits)
						if gain > bestGain {
							bestGain = gain
							bestChild = child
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
		model.Edges[bestChild] = bestEdge
		recomputeDepths(model)
	}
	return model, nil
}

func evalCandidateEdge(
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
	ctxCounts := make([]uint32, nCtx)
	tbl := make([]uint32, nCtx*int(cardY))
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
	arena := make([]uint32, 0, int(cardY)*4)
	arena = append(arena, margOrder...)
	rankOff := make([]uint32, nCtx)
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
		arena = append(arena, sortedCodesByCount(rowCounts)...)
	}
	if supported == 0 {
		return CondEdge{}, -1
	}

	// Build inverse rank map for computing rank histogram across all rows.
	inv := make([]uint32, nCtx*int(cardY))
	for ctx := range nCtx {
		off := rankOff[ctx]
		list := arena[off : off+cardY]
		base := ctx * int(cardY)
		for rk, code := range list {
			inv[base+int(code)] = uint32(rk)
		}
	}
	rankHist := make([]uint32, cardY)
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

func sortedCodesByCount(counts []uint32) []uint32 {
	out := make([]uint32, len(counts))
	for i := range counts {
		out[i] = uint32(i)
	}
	sort.Slice(out, func(i, j int) bool {
		ci, cj := counts[out[i]], counts[out[j]]
		if ci != cj {
			return ci > cj
		}
		return out[i] < out[j]
	})
	return out
}

func wouldCreateCycleOrExceedDepth(m *CondModel, child, p0, p1, maxDepth int) bool {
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

func recomputeDepths(m *CondModel) {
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
	dst = append(dst, cmdlMagic0, cmdlMagic1, cmdlMagic2, cmdlMagic3, cmdlVersion, 0, cmdlMaxInDegree, cmdlMaxDepth)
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
	crc := crc32.Checksum(dst[start:], condCRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, nil
}

// OpenCondModel validates and decodes a serialized CMDL frame, rejecting
// corruption, truncation, cycles, depth > 3, and out-of-bounds arena indices.
// OpenCondModel validates a CMDL model frame and returns an immutable CondModel.
func OpenCondModel(src []byte) (*CondModel, error) {
	m := &CondModel{}
	if err := OpenCondModelInto(m, src); err != nil {
		return nil, err
	}
	return m, nil
}

// OpenCondModelInto validates a CMDL model frame and populates dst, reusing
// dst.Edges and nested slices for 0 B/op, 0 allocs/op warm opens.
func OpenCondModelInto(dst *CondModel, src []byte) error {
	if dst == nil || len(src) < cmdlHeaderLen+cmdlTrailerLen {
		return ErrCondCorrupt
	}
	if src[0] != cmdlMagic0 || src[1] != cmdlMagic1 || src[2] != cmdlMagic2 || src[3] != cmdlMagic3 {
		return ErrCondCorrupt
	}
	if src[4] != cmdlVersion || src[5] != 0 || src[6] != cmdlMaxInDegree || src[7] != cmdlMaxDepth {
		return ErrCondCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[len(src)-cmdlTrailerLen:])
	if crc32.Checksum(src[:len(src)-cmdlTrailerLen], condCRCTable) != wantCRC {
		return ErrCondCorrupt
	}
	epoch := binary.LittleEndian.Uint64(src[8:])
	nCols := binary.LittleEndian.Uint32(src[16:])
	reserved := binary.LittleEndian.Uint32(src[20:])
	if nCols == 0 || nCols > cmdlMaxCols || reserved != 0 {
		return ErrCondCorrupt
	}
	body := src[cmdlHeaderLen : len(src)-cmdlTrailerLen]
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
	recomputeDepths(dst)
	return nil
}
