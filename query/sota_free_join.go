package query

import (
	"errors"
	"math/bits"
	"slices"
)

const (
	// Free Join hard bounds keep recursion frames and scratch tables strictly
	// stack-allocated with zero Go pointers in hot slabs.
	freeJoinMaxVars       = 8
	freeJoinMaxRels       = 8
	freeJoinHashThreshold = 16
)

// ErrInvalidFreeJoin reports invalid variable mappings or relation definitions.
var ErrInvalidFreeJoin = errors.New("query: invalid free join specification")

// FreeJoinRelation binds a column-major table of int64 tuples to global join
// variable IDs in [0, numVars). Cols[c] corresponds to Vars[c] and has length
// RowCount.
type FreeJoinRelation struct {
	Vars     []int
	Cols     [][]int64
	RowCount int
}

// FreeJoinStats records work counters for WCOJ evaluation.
type FreeJoinStats struct {
	OutputRows       uint64
	ResultTuples     uint64
	ProbedKeys       uint64
	PrunedKeys       uint64
	IntermediateRows uint64
}

// freeJoinNode describes one contiguous trie node at a level. All fields are
// plain integers (0 Go pointers — completely invisible to GC).
type freeJoinNode struct {
	keyStart   uint32
	keyCount   uint32
	groupStart uint32 // start offset in level.ctrl / level.slots (0 when unhashed)
	groupMask  uint32 // power-of-two - 1 (0 when unhashed)
	hasHash    uint32 // 1 if SwissTable index built, 0 for direct scan
	_          uint32
}

// freeJoinLevel stores every trie node at one depth in flat, pointer-free
// contiguous slabs (0 Go pointers across arbitrarily large relations).
type freeJoinLevel struct {
	nodes []freeJoinNode
	keys  []int64
	child []uint32 // next-level node index (internal) or exact multiplicity (leaf)
	ctrl  [][16]byte
	slots []uint32 // maps hash slot -> key offset relative to node.keyStart
}

func (l *freeJoinLevel) reset() {
	l.nodes = l.nodes[:0]
	l.keys = l.keys[:0]
	l.child = l.child[:0]
	l.ctrl = l.ctrl[:0]
	l.slots = l.slots[:0]
}

// freeJoinTrie is a flat, pointer-free CSR Hash-Trie for one relation ordered
// by the query's global variable order.
type freeJoinTrie struct {
	depthCount int
	varDepth   [freeJoinMaxVars]int8 // maps global var -> depth in this trie (-1 if absent)
	levels     [freeJoinMaxVars]freeJoinLevel
}

func (t *freeJoinTrie) reset() {
	for d := range t.depthCount {
		t.levels[d].reset()
	}
	t.depthCount = 0
	for v := range t.varDepth {
		t.varDepth[v] = -1
	}
}

// FreeJoinScratch owns reusable flat, pointer-free tries and sort buffers so
// steady-state Build + Execute runs perform 0 B/op and 0 allocs/op warm.
type FreeJoinScratch struct {
	tries      [freeJoinMaxRels]freeJoinTrie
	orderBuf   []uint32
	curNodes   []uint32
	nextNodes  []uint32
	tupleBuf   [freeJoinMaxVars]int64
	varOrder   [freeJoinMaxVars]int
	numVars    int
	numRels    int
	depthRels  [freeJoinMaxVars][freeJoinMaxRels]uint8
	depthCount [freeJoinMaxVars]uint8
	depthTrieD [freeJoinMaxVars][freeJoinMaxRels]uint8
	nodeCursor [freeJoinMaxVars][freeJoinMaxRels]uint32
	keyCols    [freeJoinMaxVars][]int64
}

// buildTrie constructs a flat pointer-free CSR Hash-Trie for relation rel
// ordered according to global varOrder[:numVars].
func (s *FreeJoinScratch) buildTrie(
	trieIdx int,
	rel FreeJoinRelation,
	activeRows []uint32,
	varOrder []int,
) {
	trie := &s.tries[trieIdx]
	trie.reset()

	// Collect this relation's bound variables in global varOrder.
	dCount := 0
	for _, gv := range varOrder {
		for localIdx, rv := range rel.Vars {
			if rv == gv {
				s.keyCols[dCount] = rel.Cols[localIdx]
				trie.varDepth[gv] = int8(dCount)
				dCount++
				break
			}
		}
	}
	trie.depthCount = dCount
	if dCount == 0 {
		return
	}

	n := rel.RowCount
	if activeRows != nil {
		n = len(activeRows)
	}
	if n == 0 {
		// Still add an empty root node so level 0 lookups return 0 keys cleanly.
		trie.levels[0].nodes = append(trie.levels[0].nodes, freeJoinNode{})
		return
	}

	if cap(s.orderBuf) < n {
		s.orderBuf = make([]uint32, n)
	} else {
		s.orderBuf = s.orderBuf[:n]
	}
	if activeRows != nil {
		copy(s.orderBuf, activeRows)
	} else {
		for i := range n {
			s.orderBuf[i] = uint32(i)
		}
	}

	// Sort row indices lexicographically by (keyCols[0], keyCols[1], ...).
	// Wait: use slices.SortFunc over plain uint32 indices — zero allocations
	// and handles negative int64 / MinInt64 / MaxInt64 accurately.
	cols := s.keyCols[:dCount]
	slices.SortFunc(s.orderBuf, func(a, b uint32) int {
		for d := range cols {
			ka := cols[d][a]
			kb := cols[d][b]
			if ka < kb {
				return -1
			}
			if ka > kb {
				return 1
			}
		}
		return 0
	})

	// Build flat CSR levels top-down using (rowStart, rowEnd) spans stored in
	// reusable uint32 slices (curNodes / nextNodes) with zero heap allocations.
	if cap(s.curNodes) < n*2 {
		s.curNodes = make([]uint32, 0, n*2)
	}
	if cap(s.nextNodes) < n*2 {
		s.nextNodes = make([]uint32, 0, n*2)
	}

	curSpans := s.curNodes[:2]
	curSpans[0] = 0
	curSpans[1] = uint32(n)

	order := s.orderBuf
	for d := range dCount {
		lvl := &trie.levels[d]
		lvl.reset()
		col := cols[d]
		nextSpans := s.nextNodes[:0]
		isLeaf := d == dCount-1

		numParent := len(curSpans) / 2
		for p := range numParent {
			pStart := curSpans[p*2]
			pEnd := curSpans[p*2+1]
			keyStart := uint32(len(lvl.keys))
			pos := pStart
			for pos < pEnd {
				k := col[order[pos]]
				runEnd := pos + 1
				for runEnd < pEnd && col[order[runEnd]] == k {
					runEnd++
				}
				lvl.keys = append(lvl.keys, k)
				if isLeaf {
					// Store exact multiplicity for bag semantics.
					lvl.child = append(lvl.child, runEnd-pos)
				} else {
					childNodeIdx := uint32(len(nextSpans) / 2)
					lvl.child = append(lvl.child, childNodeIdx)
					nextSpans = append(nextSpans, pos, runEnd)
				}
				pos = runEnd
			}
			keyCount := uint32(len(lvl.keys)) - keyStart
			node := freeJoinNode{
				keyStart: keyStart,
				keyCount: keyCount,
			}
			if keyCount >= freeJoinHashThreshold {
				lvl.attachSwissIndex(&node)
			}
			lvl.nodes = append(lvl.nodes, node)
		}

		if !isLeaf {
			// Swap span buffers without allocating.
			s.curNodes, s.nextNodes = nextSpans, curSpans[:0]
			curSpans = s.curNodes
		}
	}
}

func (l *freeJoinLevel) attachSwissIndex(node *freeJoinNode) {
	n := int(node.keyCount)
	wantSlots := n*swissMaxLoadDen/swissMaxLoadNum + 16
	numGroups := 1
	for numGroups*swissGroupWidth < wantSlots {
		numGroups <<= 1
	}
	groupStart := uint32(len(l.ctrl))
	totalSlots := numGroups * swissGroupWidth
	slotBase := int(groupStart) * swissGroupWidth

	// Grow flat slabs.
	needGroups := int(groupStart) + numGroups
	if cap(l.ctrl) < needGroups {
		newCap := max(needGroups, cap(l.ctrl)*2)
		grown := make([][16]byte, needGroups, newCap)
		copy(grown, l.ctrl)
		l.ctrl = grown
	} else {
		l.ctrl = l.ctrl[:needGroups]
	}
	needSlots := slotBase + totalSlots
	if cap(l.slots) < needSlots {
		newCap := max(needSlots, cap(l.slots)*2)
		grown := make([]uint32, needSlots, newCap)
		copy(grown, l.slots)
		l.slots = grown
	} else {
		l.slots = l.slots[:needSlots]
	}

	empty := [16]byte{
		swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
		swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
		swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
		swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty, swissCtrlEmpty,
	}
	for g := int(groupStart); g < needGroups; g++ {
		l.ctrl[g] = empty
	}

	mask := uint32(numGroups - 1)
	nodeKeys := l.keys[node.keyStart : node.keyStart+node.keyCount]
	for off, k := range nodeKeys {
		h := swissHashInt64(k, swissDefaultSeed)
		h2 := byte(h & 0x7f)
		g := uint32(h>>7) & mask
		for {
			emptyMask := swissMatchEmpty(&l.ctrl[int(groupStart)+int(g)])
			if emptyMask != 0 {
				lane := trailingZeros16(emptyMask)
				l.ctrl[int(groupStart)+int(g)][lane] = h2
				l.slots[slotBase+int(g)*swissGroupWidth+lane] = uint32(off)
				break
			}
			g = (g + 1) & mask
		}
	}
	node.groupStart = groupStart
	node.groupMask = mask
	node.hasHash = 1
}

// find returns (childOrMult, true) if key exists in nodeIdx, or (0, false).
func (l *freeJoinLevel) find(nodeIdx uint32, key int64) (uint32, bool) {
	node := &l.nodes[nodeIdx]
	n := node.keyCount
	if n == 0 {
		return 0, false
	}
	start := node.keyStart
	keys := l.keys[start : start+n]
	if node.hasHash != 0 {
		gStart := int(node.groupStart)
		mask := node.groupMask
		slotBase := gStart * swissGroupWidth
		h := swissHashInt64(key, swissDefaultSeed)
		h2 := byte(h & 0x7f)
		g := uint32(h>>7) & mask
		for {
			matchMask := swissMatchH2(&l.ctrl[gStart+int(g)], h2)
			for matchMask != 0 {
				lane := bits.TrailingZeros16(matchMask)
				off := l.slots[slotBase+int(g)*swissGroupWidth+lane]
				if keys[off] == key {
					return l.child[start+off], true
				}
				matchMask &= matchMask - 1
			}
			if swissMatchEmpty(&l.ctrl[gStart+int(g)]) != 0 {
				return 0, false
			}
			g = (g + 1) & mask
		}
	}
	// Small node: linear scan over contiguous sorted keys beats hashing.
	for i, k := range keys {
		if k == key {
			return l.child[start+uint32(i)], true
		}
		if k > key {
			return 0, false
		}
	}
	return 0, false
}

// ExecuteFreeJoin evaluates a general multi-way (cyclic or acyclic) equi-join
// using a flat, pointer-free CSR Hash-Trie Worst-Case Optimal Free Join.
//
// Bag semantics are preserved exactly: duplicate tuples in base relations
// contribute exact multiplicative counts to every matching output tuple.
// When emit is nil, ExecuteFreeJoin counts exact output tuples without calling
// any closure per row.
//
// When scratch is reused on steady-state inputs, Build + Execute perform
// 0 B/op and 0 allocs/op.
func ExecuteFreeJoin(
	numVars int,
	varOrder []int,
	relations []FreeJoinRelation,
	activeRows [][]uint32,
	scratch *FreeJoinScratch,
	emit func(tuple []int64, mult uint64),
) (FreeJoinStats, error) {
	var stats FreeJoinStats
	if scratch == nil || numVars <= 0 || numVars > freeJoinMaxVars ||
		len(varOrder) != numVars || len(relations) == 0 || len(relations) > freeJoinMaxRels {
		return stats, ErrInvalidFreeJoin
	}
	if activeRows != nil && len(activeRows) != len(relations) {
		return stats, ErrInvalidFreeJoin
	}
	var seenVar [freeJoinMaxVars]bool
	for i, v := range varOrder {
		if v < 0 || v >= numVars || seenVar[v] {
			return stats, ErrInvalidFreeJoin
		}
		seenVar[v] = true
		scratch.varOrder[i] = v
	}
	for _, rel := range relations {
		if len(rel.Vars) == 0 || len(rel.Vars) != len(rel.Cols) || rel.RowCount < 0 {
			return stats, ErrInvalidFreeJoin
		}
		var relSeen [freeJoinMaxVars]bool
		for c, v := range rel.Vars {
			if v < 0 || v >= numVars || relSeen[v] || len(rel.Cols[c]) < rel.RowCount {
				return stats, ErrInvalidFreeJoin
			}
			relSeen[v] = true
		}
	}

	scratch.numVars = numVars
	scratch.numRels = len(relations)

	// Build flat pointer-free tries in global variable order.
	for r, rel := range relations {
		var rows []uint32
		if activeRows != nil {
			rows = activeRows[r]
		}
		scratch.buildTrie(r, rel, rows, varOrder)
		if scratch.tries[r].depthCount > 0 && len(scratch.tries[r].levels[0].nodes) == 1 &&
			scratch.tries[r].levels[0].nodes[0].keyCount == 0 {
			// Empty relation short-circuits the entire inner join.
			return stats, nil
		}
	}

	// Precompute participating relations per variable depth.
	for d, gv := range varOrder {
		cnt := uint8(0)
		for r := range relations {
			td := scratch.tries[r].varDepth[gv]
			if td >= 0 {
				scratch.depthRels[d][cnt] = uint8(r)
				scratch.depthTrieD[d][cnt] = uint8(td)
				cnt++
			}
		}
		scratch.depthCount[d] = cnt
		if cnt == 0 {
			return stats, ErrInvalidFreeJoin
		}
	}

	// Initialize root cursor (node 0) for every relation.
	for r := range relations {
		scratch.nodeCursor[0][r] = 0
	}

	scratch.freeJoinRecurse(0, 1, emit, &stats)
	return stats, nil
}

func (s *FreeJoinScratch) freeJoinRecurse(
	depth int,
	parentMult uint64,
	emit func(tuple []int64, mult uint64),
	stats *FreeJoinStats,
) {
	partCount := int(s.depthCount[depth])
	rels := s.depthRels[depth][:partCount]
	trieDs := s.depthTrieD[depth][:partCount]

	// Pick the participating relation with the minimum active key count
	// (the WCOJ / Leapfrog min-cardinality step).
	leadSlot := 0
	leadRel := int(rels[0])
	leadTrieD := int(trieDs[0])
	leadNode := s.nodeCursor[depth][leadRel]
	leadCount := s.tries[leadRel].levels[leadTrieD].nodes[leadNode].keyCount
	for i := 1; i < partCount; i++ {
		r := int(rels[i])
		td := int(trieDs[i])
		n := s.nodeCursor[depth][r]
		c := s.tries[r].levels[td].nodes[n].keyCount
		if c < leadCount {
			leadCount = c
			leadSlot = i
			leadRel = r
			leadTrieD = td
			leadNode = n
		}
	}
	if leadCount == 0 {
		return
	}

	leadLvl := &s.tries[leadRel].levels[leadTrieD]
	leadInfo := &leadLvl.nodes[leadNode]
	leadKeys := leadLvl.keys[leadInfo.keyStart : leadInfo.keyStart+leadInfo.keyCount]
	leadChild := leadLvl.child[leadInfo.keyStart : leadInfo.keyStart+leadInfo.keyCount]
	leadIsLeaf := leadTrieD == s.tries[leadRel].depthCount-1
	isLastDepth := depth == s.numVars-1
	gv := s.varOrder[depth]

	// Propagate non-participating relation cursors to next depth once.
	if !isLastDepth {
		for r := range s.numRels {
			s.nodeCursor[depth+1][r] = s.nodeCursor[depth][r]
		}
	}

	for idx, key := range leadKeys {
		mult := parentMult
		if leadIsLeaf {
			mult *= uint64(leadChild[idx])
		} else if !isLastDepth {
			s.nodeCursor[depth+1][leadRel] = leadChild[idx]
		}

		matched := true
		for i := range partCount {
			if i == leadSlot {
				continue
			}
			r := int(rels[i])
			td := int(trieDs[i])
			n := s.nodeCursor[depth][r]
			stats.ProbedKeys++
			val, ok := s.tries[r].levels[td].find(n, key)
			if !ok {
				stats.PrunedKeys++
				matched = false
				break
			}
			if td == s.tries[r].depthCount-1 {
				mult *= uint64(val)
			} else if !isLastDepth {
				s.nodeCursor[depth+1][r] = val
			}
		}
		if !matched {
			continue
		}

		s.tupleBuf[gv] = key
		if isLastDepth {
			stats.OutputRows += mult
			stats.ResultTuples++
			if emit != nil {
				emit(s.tupleBuf[:s.numVars], mult)
			}
		} else {
			s.freeJoinRecurse(depth+1, mult, emit, stats)
		}
	}
}
