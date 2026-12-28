package gateway

import (
	"slices"
	"time"
)

// Compile-time checks verifying every distributed operator implements the
// unified DistPlan and DistExplain interfaces.
var (
	_ DistPlan    = (*DistTopKMerge)(nil)
	_ DistExplain = (*DistTopKMerge)(nil)
	_ DistPlan    = (*DistSemiAntiJoin)(nil)
	_ DistExplain = (*DistSemiAntiJoin)(nil)
	_ DistPlan    = (*DistPartitionTopN)(nil)
	_ DistExplain = (*DistPartitionTopN)(nil)
)

// DistJoinStrategy identifies the physical execution strategy chosen for a
// distributed Semi/Anti-Join.
type DistJoinStrategy uint8

const (
	DistJoinAuto DistJoinStrategy = iota
	DistJoinCoLocated
	DistJoinBroadcastBitmap
	DistJoinRepartitionHash
)

func (s DistJoinStrategy) String() string {
	switch s {
	case DistJoinCoLocated:
		return "CoLocated"
	case DistJoinBroadcastBitmap:
		return "BroadcastBitmap"
	case DistJoinRepartitionHash:
		return "RepartitionHash"
	default:
		return "Auto"
	}
}

// DistSemiJoinKind selects SemiJoin (IN / EXISTS) or AntiJoin (NOT IN / NOT EXISTS).
type DistSemiJoinKind uint8

const (
	DistJoinSemi DistSemiJoinKind = iota
	DistJoinAnti
)

// DistSemiJoinParams configures cost-based strategy selection and SQL NULL semantics.
type DistSemiJoinParams struct {
	Kind                   DistSemiJoinKind
	NullSafeNotIn          bool // true = SQL NOT IN 3VL (any right NULL -> empty); false = NOT EXISTS
	IsColocated            bool // true = left and right share hash partitioning across shards
	BroadcastThresholdRows int  // default 4096 when <= 0
	ForceStrategy          DistJoinStrategy
}

// distGenKeySet is a pointer-free, generation-stamped open-addressed int64 set
// with O(1) reset and 0 B/op, 0 allocs/op warm.
type distGenKeySet struct {
	keys []int64
	gens []uint32
	mask uint64
	gen  uint32
}

func newDistGenKeySet(capHint int) distGenKeySet {
	sz := 1
	for need := max(capHint, 64) * 2; sz < need; {
		sz <<= 1
	}
	return distGenKeySet{
		keys: make([]int64, sz),
		gens: make([]uint32, sz),
		mask: uint64(sz - 1),
		gen:  1,
	}
}

func (s *distGenKeySet) reset() {
	s.gen++
	if s.gen == 0 {
		clear(s.gens)
		s.gen = 1
	}
}

func (s *distGenKeySet) ensureCap(expected int) {
	if expected*2 <= len(s.keys) {
		return
	}
	sz := max(len(s.keys), 64)
	for sz < expected*2 {
		sz <<= 1
	}
	s.keys = make([]int64, sz)
	s.gens = make([]uint32, sz)
	s.mask = uint64(sz - 1)
	s.gen = 1
}

func (s *distGenKeySet) insert(k int64) {
	idx := distHashInt64(k) & s.mask
	for {
		if s.gens[idx] != s.gen {
			s.gens[idx] = s.gen
			s.keys[idx] = k
			return
		}
		if s.keys[idx] == k {
			return
		}
		idx = (idx + 1) & s.mask
	}
}

func (s *distGenKeySet) insertNonNull(rows []DistRow) {
	for i := range rows {
		if !rows[i].NullKey {
			s.insert(rows[i].Key)
		}
	}
}

func (s *distGenKeySet) contains(k int64) bool {
	idx := distHashInt64(k) & s.mask
	for {
		if s.gens[idx] != s.gen {
			return false
		}
		if s.keys[idx] == k {
			return true
		}
		idx = (idx + 1) & s.mask
	}
}

// DistSemiAntiJoin executes distributed SemiJoin and AntiJoin with cost-based
// strategy selection (CoLocated / BroadcastBitmap / RepartitionHash) and
// strict SQL 3VL NULL safety. Allocates 0 B/op, 0 allocs/op warm.
// Not safe for concurrent use by multiple goroutines.
type DistSemiAntiJoin struct {
	keySet       distGenKeySet
	leftBuckets  [][]DistRow
	rightBuckets [][]DistRow
	distOutput
}

// NewDistSemiAntiJoin creates a reusable DistSemiAntiJoin operator.
func NewDistSemiAntiJoin(expectedRightKeys, numPartitions, outCap int) *DistSemiAntiJoin {
	if numPartitions < 2 {
		numPartitions = 8
	}
	outCap = max(outCap, 64)
	lb := make([][]DistRow, numPartitions)
	rb := make([][]DistRow, numPartitions)
	for i := range numPartitions {
		lb[i] = make([]DistRow, 0, 16)
		rb[i] = make([]DistRow, 0, 16)
	}
	return &DistSemiAntiJoin{
		keySet:       newDistGenKeySet(expectedRightKeys),
		leftBuckets:  lb,
		rightBuckets: rb,
		distOutput:   distOutput{out: make([]DistRow, 0, outCap)},
	}
}

// Name implements DistPlan.
func (j *DistSemiAntiJoin) Name() string {
	if j.lastReport.Operator != "" {
		return j.lastReport.Operator
	}
	return "DistSemiAntiJoin"
}

// Reset implements DistPlan.
func (j *DistSemiAntiJoin) Reset() {
	j.keySet.reset()
	for i := range j.leftBuckets {
		j.leftBuckets[i] = j.leftBuckets[i][:0]
		j.rightBuckets[i] = j.rightBuckets[i][:0]
	}
	j.resetOutput()
}

// ExecutePlan implements DistPlan.
func (j *DistSemiAntiJoin) ExecutePlan(input DistExecInput) ([]DistRow, DistExplainReport) {
	return j.Execute(input.Shards, input.RightShards, input.JoinParams)
}

// ChooseStrategy selects the lowest-wire-cost strategy for (leftShards, rightShards).
func (j *DistSemiAntiJoin) ChooseStrategy(
	leftShards, rightShards []DistShardRows,
	params DistSemiJoinParams,
) DistJoinStrategy {
	if strategy := params.fixedStrategy(len(leftShards), len(rightShards)); strategy != DistJoinAuto {
		return strategy
	}
	return params.costStrategy(len(leftShards), distRowCount(leftShards), distRowCount(rightShards))
}

func distRowCount(shards []DistShardRows) (rows int64) {
	for i := range shards {
		rows += int64(len(shards[i].Rows))
	}
	return rows
}

func (params DistSemiJoinParams) fixedStrategy(left, right int) DistJoinStrategy {
	if params.ForceStrategy != DistJoinAuto {
		return params.ForceStrategy
	}
	if params.IsColocated && left > 0 && left == right {
		return DistJoinCoLocated
	}
	return DistJoinAuto
}

func (params DistSemiJoinParams) costStrategy(leftShards int, leftRows, rightRows int64) DistJoinStrategy {
	thresh := params.BroadcastThresholdRows
	if thresh <= 0 {
		thresh = 4096
	}
	broadcastBytes := rightRows * distKeyWireBytes * int64(max(leftShards, 1))
	repartBytes := leftRows*distRowWireBytes + rightRows*distKeyWireBytes
	if rightRows <= int64(thresh) || broadcastBytes <= repartBytes {
		return DistJoinBroadcastBitmap
	}
	return DistJoinRepartitionHash
}

// Execute runs the distributed SemiJoin or AntiJoin and returns matched left
// rows (preserving duplicates on the left and emitting each matching left row
// at most once) plus EXPLAIN attribution. Allocates 0 B/op, 0 allocs/op warm.
func (j *DistSemiAntiJoin) Execute(
	leftShards, rightShards []DistShardRows,
	params DistSemiJoinParams,
) ([]DistRow, DistExplainReport) {
	start := time.Now()
	opName := "DistSemiJoin"
	if params.Kind == DistJoinAnti {
		opName = "DistAntiJoin"
	}
	rep := DistExplainReport{
		Operator:    opName,
		ShardsTotal: len(leftShards) + len(rightShards),
	}
	j.out = j.out[:0]

	leftRows := distRowCount(leftShards)
	var rightRows int64
	for i := range rightShards {
		rs := rightShards[i].Rows
		rightRows += int64(len(rs))
		for k := range rs {
			if rs[k].NullKey {
				rep.NullsSeen++
			}
		}
	}
	strat := params.fixedStrategy(len(leftShards), len(rightShards))
	if strat == DistJoinAuto {
		strat = params.costStrategy(len(leftShards), leftRows, rightRows)
	}
	rep.Strategy = strat.String()
	rep.InputRows = leftRows + rightRows
	rep.BaselineWireBytes = rep.InputRows * distRowWireBytes
	rep.ShardsScanned = rep.ShardsTotal

	// SQL 3VL NOT IN short-circuit: any NULL on the right yields the empty set.
	if params.Kind == DistJoinAnti && params.NullSafeNotIn && rep.NullsSeen > 0 {
		rep.ShardsPruned = len(leftShards)
		rep.ShardsScanned = len(rightShards)
		rep.ActualWireBytes = rightRows * distKeyWireBytes
		rep.EarlyStops++
		j.finish(start, &rep)
		return j.out, rep
	}

	switch strat {
	case DistJoinCoLocated:
		for s := range leftShards {
			j.keySet.reset()
			rs := rightShards[s].Rows
			j.keySet.ensureCap(len(rs))
			j.keySet.insertNonNull(rs)
			j.probeRows(leftShards[s].Rows, params, &rep)
		}
		rep.ActualWireBytes = 0

	case DistJoinBroadcastBitmap:
		j.keySet.reset()
		j.keySet.ensureCap(int(rightRows))
		for s := range rightShards {
			j.keySet.insertNonNull(rightShards[s].Rows)
		}
		for s := range leftShards {
			j.probeRows(leftShards[s].Rows, params, &rep)
		}
		rep.ActualWireBytes = rightRows * distKeyWireBytes * int64(max(len(leftShards), 1))
		if rep.ActualWireBytes > rep.BaselineWireBytes {
			rep.ActualWireBytes = rightRows * distKeyWireBytes
		}

	case DistJoinRepartitionHash:
		numParts := len(j.leftBuckets)
		for p := range numParts {
			j.leftBuckets[p] = j.leftBuckets[p][:0]
			j.rightBuckets[p] = j.rightBuckets[p][:0]
		}
		for s := range rightShards {
			rs := rightShards[s].Rows
			for k := range rs {
				if !rs[k].NullKey {
					p := int(distHashInt64(rs[k].Key) % uint64(numParts))
					j.rightBuckets[p] = append(j.rightBuckets[p], rs[k])
				}
			}
		}
		for s := range leftShards {
			ls := leftShards[s].Rows
			for k := range ls {
				p := int(distHashInt64(ls[k].Key) % uint64(numParts))
				j.leftBuckets[p] = append(j.leftBuckets[p], ls[k])
			}
		}
		for p := range numParts {
			j.keySet.reset()
			rs := j.rightBuckets[p]
			j.keySet.ensureCap(len(rs))
			for k := range rs {
				j.keySet.insert(rs[k].Key)
			}
			j.probeRows(j.leftBuckets[p], params, &rep)
		}
		rep.ActualWireBytes = leftRows*distRowWireBytes + rightRows*distKeyWireBytes
	}

	j.finish(start, &rep)
	return j.out, rep
}

func (j *DistSemiAntiJoin) probeRows(rows []DistRow, params DistSemiJoinParams, rep *DistExplainReport) {
	for i := range rows {
		r := &rows[i]
		if r.NullKey {
			rep.NullsSeen++
			// SQL 3VL: NULL matches nothing in IN/EXISTS and is dropped in NOT IN,
			// but kept in NOT EXISTS because no matching right row exists.
			if params.Kind == DistJoinAnti && !params.NullSafeNotIn {
				j.out = append(j.out, *r)
			}
			continue
		}
		matched := j.keySet.contains(r.Key)
		if (params.Kind == DistJoinSemi && matched) || (params.Kind == DistJoinAnti && !matched) {
			j.out = append(j.out, *r)
		}
	}
}

type distPartBucket struct {
	partKey int64
	gen     uint32
	slot    int
}

// DistPartitionTopN executes two-phase distributed DISTINCT ON (topN=1) and
// PARTITION BY ... ORDER BY ... Top-N pushdown across shards.
// Uses generation-stamped open addressing and flat inline row slots (0 B/op warm).
// Not safe for concurrent use by multiple goroutines.
type DistPartitionTopN struct {
	buckets    []distPartBucket
	mask       uint64
	gen        uint32
	partCounts []int
	partRows   []DistRow // flat [slot * topN + i]
	localBuf   []DistRow
	distOutput
}

// NewDistPartitionTopN constructs a reusable DistPartitionTopN operator.
func NewDistPartitionTopN(expectedPartitions, topN int) *DistPartitionTopN {
	expectedPartitions = max(expectedPartitions, 32)
	topN = max(topN, 1)
	sz := 1
	for sz < expectedPartitions*2 {
		sz <<= 1
	}
	return &DistPartitionTopN{
		buckets:    make([]distPartBucket, sz),
		mask:       uint64(sz - 1),
		gen:        1,
		partCounts: make([]int, 0, expectedPartitions),
		partRows:   make([]DistRow, 0, expectedPartitions*topN),
		localBuf:   make([]DistRow, 0, expectedPartitions*topN),
		distOutput: distOutput{out: make([]DistRow, 0, expectedPartitions*topN)},
	}
}

// Name implements DistPlan.
func (p *DistPartitionTopN) Name() string { return "DistPartitionTopN" }

// Reset implements DistPlan.
func (p *DistPartitionTopN) Reset() {
	p.resetTable()
	p.localBuf = p.localBuf[:0]
	p.resetOutput()
}

// ExecutePlan implements DistPlan.
func (p *DistPartitionTopN) ExecutePlan(input DistExecInput) ([]DistRow, DistExplainReport) {
	return p.Execute(input.Shards, input.TopN, input.Desc)
}

func (p *DistPartitionTopN) resetTable() {
	p.gen++
	if p.gen == 0 {
		for i := range p.buckets {
			p.buckets[i].gen = 0
		}
		p.gen = 1
	}
	p.partCounts = p.partCounts[:0]
	p.partRows = p.partRows[:0]
}

func (p *DistPartitionTopN) growTable() {
	old := p.buckets
	newSz := len(old) * 2
	p.buckets = make([]distPartBucket, newSz)
	p.mask = uint64(newSz - 1)
	for i := range old {
		if old[i].gen != p.gen {
			continue
		}
		idx := distHashInt64(old[i].partKey) & p.mask
		for p.buckets[idx].gen == p.gen {
			idx = (idx + 1) & p.mask
		}
		p.buckets[idx] = old[i]
	}
}

func (p *DistPartitionTopN) insertRow(r *DistRow, topN int, desc bool) {
	if (len(p.partCounts)+1)*2 >= len(p.buckets) {
		p.growTable()
	}
	idx := distHashInt64(r.PartitionKey) & p.mask
	var slot int
	for {
		b := &p.buckets[idx]
		if b.gen != p.gen {
			slot = len(p.partCounts)
			p.partCounts = append(p.partCounts, 0)
			need := (slot + 1) * topN
			if cap(p.partRows) < need {
				grown := make([]DistRow, need, max(need*2, 64))
				copy(grown, p.partRows)
				p.partRows = grown
			} else {
				p.partRows = p.partRows[:need]
			}
			b.partKey = r.PartitionKey
			b.gen = p.gen
			b.slot = slot
			break
		}
		if b.partKey == r.PartitionKey {
			slot = b.slot
			break
		}
		idx = (idx + 1) & p.mask
	}

	base := slot * topN
	cnt := p.partCounts[slot]
	if cnt == topN && !distSortBefore(r, &p.partRows[base+cnt-1], desc) {
		return
	}
	pos := cnt
	if pos == topN {
		pos = topN - 1
	} else {
		p.partCounts[slot] = cnt + 1
	}
	for pos > 0 && distSortBefore(r, &p.partRows[base+pos-1], desc) {
		p.partRows[base+pos] = p.partRows[base+pos-1]
		pos--
	}
	p.partRows[base+pos] = *r
}

func (p *DistPartitionTopN) flushPartitions(dst []DistRow, topN int) []DistRow {
	for slot := range len(p.partCounts) {
		base := slot * topN
		dst = append(dst, p.partRows[base:base+p.partCounts[slot]]...)
	}
	return dst
}

// Execute runs shard-local Top-N reduction followed by coordinator merge,
// returning rows ordered by (PartitionKey ASC, SortKey DESC/ASC, Key ASC, NULLS LAST).
// topN=1 implements exact distributed DISTINCT ON (PartitionKey).
// Allocates 0 B/op, 0 allocs/op warm.
func (p *DistPartitionTopN) Execute(shards []DistShardRows, topN int, desc bool) ([]DistRow, DistExplainReport) {
	start := time.Now()
	rep := DistExplainReport{
		Operator:    p.Name(),
		Strategy:    "PartitionedTopNPushdown",
		ShardsTotal: len(shards),
	}
	p.out = p.out[:0]
	if len(shards) == 0 || topN <= 0 {
		p.finish(start, &rep)
		return p.out, rep
	}

	// Phase 1: push local per-partition Top-N reduction onto each shard.
	p.localBuf = p.localBuf[:0]
	var totalInput int64
	for s := range shards {
		rows := shards[s].Rows
		if len(rows) == 0 {
			rep.ShardsPruned++
			continue
		}
		rep.ShardsScanned++
		totalInput += int64(len(rows))
		p.resetTable()
		for i := range rows {
			if rows[i].NullSort {
				rep.NullsSeen++
			}
			p.insertRow(&rows[i], topN, desc)
		}
		p.localBuf = p.flushPartitions(p.localBuf, topN)
	}
	rep.InputRows = totalInput
	rep.BaselineWireBytes = totalInput * distRowWireBytes
	rep.ActualWireBytes = int64(len(p.localBuf)) * distRowWireBytes

	// Phase 2: coordinator merge across pushed-down shard winners.
	p.resetTable()
	for i := range p.localBuf {
		p.insertRow(&p.localBuf[i], topN, desc)
	}
	p.out = p.flushPartitions(p.out, topN)
	slices.SortFunc(p.out, func(a, b DistRow) int {
		return distComparePartitionRows(a, b, desc)
	})

	p.finish(start, &rep)
	return p.out, rep
}
