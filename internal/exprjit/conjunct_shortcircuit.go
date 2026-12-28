package exprjit

// conjunctTest represents one short-circuitable predicate in a conjunctive
// FilterNode chain. When all conjuncts pass, the row reaches the sink.
type conjunctTest struct {
	node   int  // node whose boolean value is tested (or probe node when bitset is true)
	negate bool // true when wrapped in a single-use OpNot (skip on nonzero)
	bitset bool // true when node is a single-use OpBitsetLookup or OpBitsetSlot
}

// conjunctPlan holds a sound, topologically ordered short-circuit schedule
// for programs whose FilterNode is a pure conjunctive OpAnd chain of >= 2
// predicates. Every shared node is scheduled in the earliest phase that needs
// it so linear execution with forward skip jumps preserves exact semantics.
type conjunctPlan struct {
	spineMask    []bool         // true for collapsed OpAnd, single-use OpNot, and inline bitset nodes
	conjuncts    []conjunctTest // ordered left-to-right tests
	phaseOf      []int          // phase index [0..len(conjuncts)] for each live non-spine node
	sched        [][]int        // nodes emitted in each phase, strictly increasing DAG index
	live         []bool
	refCount     []int
	usedCols     [MaxCols]bool
	liveBuf      [MaxOps]bool
	refCountBuf  [MaxOps]int
	spineMaskBuf [MaxOps]bool
	phaseOfBuf   [MaxOps]int
	conjunctBuf  [MaxOps]conjunctTest
	schedFlat    [MaxOps]int
	schedBuf     [MaxOps + 1][]int
}

// buildConjunctPlan extracts a conjunctive short-circuit schedule for p when
// FilterNode is an OpAnd chain of at least 2 predicates and the sink supports
// skipping false rows cleanly. Returns nil when the program should stay on the
// existing branchless emitter.
func (p *Program) buildConjunctPlan() *conjunctPlan {
	if p == nil || p.FilterNode < 0 || p.FilterNode >= len(p.Nodes) {
		return nil
	}
	if p.Nodes[p.FilterNode].Op != OpAnd {
		return nil
	}
	switch p.Sink {
	case SinkCount, SinkSumI64, SinkMinMaxSumCount, SinkFilterIndices, SinkGroupCodeSum, SinkGroupMinMaxSumCount:
	default:
		return nil
	}

	nodes := p.Nodes
	nNodes := len(nodes)
	if nNodes > MaxOps {
		return nil
	}
	cp := new(conjunctPlan)
	live := cp.liveBuf[:nNodes]
	refCount := cp.refCountBuf[:nNodes]
	var usedCols [MaxCols]bool

	var mark func(idx int)
	mark = func(idx int) {
		if idx < 0 || idx >= nNodes {
			return
		}
		refCount[idx]++
		if live[idx] {
			return
		}
		live[idx] = true
		n := nodes[idx]
		if n.Op == OpColRef {
			usedCols[n.Col] = true
		}
		switch opMeta[n.Op].Arity {
		case 1:
			mark(int(n.A))
		case 2:
			mark(int(n.A))
			mark(int(n.B))
		case 3:
			mark(int(n.A))
			mark(int(n.B))
			mark(int(n.C))
		}
	}

	mark(p.FilterNode)
	usesVal := p.ValueNode >= 0 && (p.Sink == SinkSumI64 || p.Sink == SinkMinMaxSumCount || p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount)
	if usesVal {
		mark(p.ValueNode)
	}
	if (p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount) && p.GroupCol >= 0 {
		usedCols[p.GroupCol] = true
	}

	spineMask := cp.spineMaskBuf[:nNodes]
	var rawBuf [MaxOps]int
	rawLeaves := rawBuf[:0]
	var flatten func(idx int, isRoot bool)
	flatten = func(idx int, isRoot bool) {
		if idx < 0 || idx >= nNodes {
			return
		}
		if nodes[idx].Op == OpAnd && (isRoot || refCount[idx] == 1) {
			spineMask[idx] = true
			flatten(int(nodes[idx].A), false)
			flatten(int(nodes[idx].B), false)
			return
		}
		rawLeaves = append(rawLeaves, idx)
	}
	flatten(p.FilterNode, true)
	if len(rawLeaves) < 2 {
		return nil
	}

	conjuncts := cp.conjunctBuf[:len(rawLeaves)]
	for k, leaf := range rawLeaves {
		ct := conjunctTest{node: leaf}
		if nodes[leaf].Op == OpNot && refCount[leaf] == 1 {
			spineMask[leaf] = true
			ct.node = int(nodes[leaf].A)
			ct.negate = true
		}
		if (nodes[ct.node].Op == OpBitsetLookup || nodes[ct.node].Op == OpBitsetSlot) && refCount[ct.node] == 1 {
			s := int(nodes[ct.node].Imm)
			if nodes[ct.node].Op == OpBitsetLookup || (s >= 0 && s < MaxBitsets) {
				spineMask[ct.node] = true
				ct.bitset = true
			}
		}
		conjuncts[k] = ct
	}

	nPhases := len(conjuncts) + 1 // last phase holds ValueNode-only computation
	phaseOf := cp.phaseOfBuf[:nNodes]
	for i := range phaseOf {
		phaseOf[i] = nPhases
	}

	var assignPhase func(idx, ph int)
	assignPhase = func(idx, ph int) {
		if idx < 0 || idx >= nNodes || spineMask[idx] {
			return
		}
		if phaseOf[idx] <= ph {
			return
		}
		phaseOf[idx] = ph
		n := nodes[idx]
		switch opMeta[n.Op].Arity {
		case 1:
			assignPhase(int(n.A), ph)
		case 2:
			assignPhase(int(n.A), ph)
			assignPhase(int(n.B), ph)
		case 3:
			assignPhase(int(n.A), ph)
			assignPhase(int(n.B), ph)
			assignPhase(int(n.C), ph)
		}
	}

	for k, ct := range conjuncts {
		if ct.bitset {
			assignPhase(int(nodes[ct.node].A), k)
		} else {
			assignPhase(ct.node, k)
		}
	}
	if usesVal {
		assignPhase(p.ValueNode, len(conjuncts))
	}

	var counts [MaxOps + 1]int
	for i := range nNodes {
		if !live[i] || spineMask[i] || phaseOf[i] >= nPhases {
			continue
		}
		counts[phaseOf[i]]++
	}
	sched := cp.schedBuf[:nPhases]
	off := 0
	for ph := range nPhases {
		sched[ph] = cp.schedFlat[off : off : off+counts[ph]]
		off += counts[ph]
	}
	for i := range nNodes {
		if !live[i] || spineMask[i] || phaseOf[i] >= nPhases {
			continue
		}
		ph := phaseOf[i]
		sched[ph] = append(sched[ph], i)
	}

	cp.spineMask = spineMask
	cp.conjuncts = conjuncts
	cp.phaseOf = phaseOf
	cp.sched = sched
	cp.live = live
	cp.refCount = refCount
	cp.usedCols = usedCols
	return cp
}
