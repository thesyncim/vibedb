package gateway

import (
	"slices"
	"strconv"
	"time"
)

const (
	// Wire size accounting constants used for cost selection and EXPLAIN attribution.
	distRowWireBytes int64 = 32 // 4 * int64 (key, sort_key, partition_key, payload)
	distKeyWireBytes int64 = 8  // 1 * int64 key
)

// DistRow is a flat, pointer-free (noscan) tuple exchanged across distributed
// complex SQL kernels (Top-K, Semi/Anti-Join, Partition Top-N / DISTINCT ON).
type DistRow struct {
	Key          int64
	SortKey      int64
	PartitionKey int64
	Payload      int64
	NullKey      bool
	NullSort     bool
}

// DistShardZoneMap describes shard-level range and layout metadata used for
// threshold-pruned Top-K, placement-aware joins, and EXPLAIN attribution.
type DistShardZoneMap struct {
	ShardID     int
	MinSort     int64
	MaxSort     int64
	RowCount    int
	HasNullSort bool
	SortedDesc  bool
	IsColocated bool
}

// DistShardRows holds one shard's zone-map summary and tuple batch.
type DistShardRows struct {
	Zone DistShardZoneMap
	Rows []DistRow
}

// DistExplainReport captures structured EXPLAIN (ANALYZE, BUFFERS) telemetry
// for a distributed complex operator execution.
type DistExplainReport struct {
	Operator          string
	Strategy          string
	ShardsTotal       int
	ShardsScanned     int
	ShardsPruned      int
	InputRows         int64
	OutputRows        int64
	BaselineWireBytes int64
	ActualWireBytes   int64
	WireBytesSaved    int64
	WireSavedPct      float64
	NullsSeen         int64
	EarlyStops        int64
	DurationNs        int64
}

func (r *DistExplainReport) finalize(start time.Time) {
	r.DurationNs = time.Since(start).Nanoseconds()
	if r.BaselineWireBytes > r.ActualWireBytes {
		r.WireBytesSaved = r.BaselineWireBytes - r.ActualWireBytes
		r.WireSavedPct = float64(r.WireBytesSaved) * 100.0 / float64(r.BaselineWireBytes)
	} else {
		r.WireBytesSaved = 0
		r.WireSavedPct = 0
	}
}

// FormatInto appends a compact PostgreSQL-style EXPLAIN (ANALYZE, BUFFERS)
// summary line into dst with zero heap allocations when dst has capacity.
func (r *DistExplainReport) FormatInto(dst []byte) []byte {
	dst = append(dst, r.Operator...)
	dst = append(dst, " (strategy="...)
	dst = append(dst, r.Strategy...)
	dst = append(dst, ", shards="...)
	dst = strconv.AppendInt(dst, int64(r.ShardsScanned), 10)
	dst = append(dst, '/')
	dst = strconv.AppendInt(dst, int64(r.ShardsTotal), 10)
	dst = append(dst, ", pruned="...)
	dst = strconv.AppendInt(dst, int64(r.ShardsPruned), 10)
	dst = append(dst, ", in_rows="...)
	dst = strconv.AppendInt(dst, r.InputRows, 10)
	dst = append(dst, ", out_rows="...)
	dst = strconv.AppendInt(dst, r.OutputRows, 10)
	dst = append(dst, ", wire_bytes="...)
	dst = strconv.AppendInt(dst, r.ActualWireBytes, 10)
	dst = append(dst, ", saved_bytes="...)
	dst = strconv.AppendInt(dst, r.WireBytesSaved, 10)
	dst = append(dst, ", early_stops="...)
	dst = strconv.AppendInt(dst, r.EarlyStops, 10)
	dst = append(dst, ", nulls="...)
	dst = strconv.AppendInt(dst, r.NullsSeen, 10)
	dst = append(dst, ", time_ns="...)
	dst = strconv.AppendInt(dst, r.DurationNs, 10)
	dst = append(dst, ')')
	return dst
}

// distSortBefore reports whether a strictly precedes b under (desc, Key ASC, NULLS LAST).
func distSortBefore(a, b DistRow, desc bool) bool {
	if a.NullSort != b.NullSort {
		return !a.NullSort
	}
	if !a.NullSort && a.SortKey != b.SortKey {
		if desc {
			return a.SortKey > b.SortKey
		}
		return a.SortKey < b.SortKey
	}
	return a.Key < b.Key
}

func distHashInt64(k int64) uint64 {
	x := uint64(k)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// ============================================================================
// 1. DistTopKMerge: Zone-Map / Watermark Pruning + O(log S) Loser-Tree Merge
// ============================================================================

// DistTopKMerge performs a threshold-pruned cross-shard Top-K merge using
// shard zone-map bounds and an O(log S) tournament loser tree.
// All backing buffers are pointer-free and reused across calls for 0 B/op warm.
type DistTopKMerge struct {
	shardOrder []int
	activeIdx  []int
	pos        []int
	tree       []int
	curRow     []DistRow
	exhausted  []bool
	out        []DistRow
}

// NewDistTopKMerge constructs a reusable DistTopKMerge operator pre-sized for
// maxShards shards and limit output rows.
func NewDistTopKMerge(maxShards, limit int) *DistTopKMerge {
	if maxShards < 4 {
		maxShards = 4
	}
	if limit < 16 {
		limit = 16
	}
	return &DistTopKMerge{
		shardOrder: make([]int, 0, maxShards),
		activeIdx:  make([]int, 0, maxShards),
		pos:        make([]int, 0, maxShards),
		tree:       make([]int, 0, maxShards),
		curRow:     make([]DistRow, 0, maxShards),
		exhausted:  make([]bool, 0, maxShards),
		out:        make([]DistRow, 0, limit),
	}
}

func (m *DistTopKMerge) ensureShardCap(n int) {
	if cap(m.shardOrder) < n {
		m.shardOrder = make([]int, n)
	} else {
		m.shardOrder = m.shardOrder[:n]
	}
	if cap(m.activeIdx) < n {
		m.activeIdx = make([]int, n)
	} else {
		m.activeIdx = m.activeIdx[:0]
	}
	if cap(m.pos) < n {
		m.pos = make([]int, n)
	} else {
		m.pos = m.pos[:n]
	}
	if cap(m.tree) < n {
		m.tree = make([]int, n)
	} else {
		m.tree = m.tree[:n]
	}
	if cap(m.curRow) < n {
		m.curRow = make([]DistRow, n)
	} else {
		m.curRow = m.curRow[:n]
	}
	if cap(m.exhausted) < n {
		m.exhausted = make([]bool, n)
	} else {
		m.exhausted = m.exhausted[:n]
	}
}

// Execute merges pre-sorted shard streams (ordered by desc, Key ASC, NULLS LAST)
// and returns up to limit rows plus structured EXPLAIN attribution.
// Allocates 0 B/op, 0 allocs/op warm.
func (m *DistTopKMerge) Execute(shards []DistShardRows, limit int, desc bool) ([]DistRow, DistExplainReport) {
	start := time.Now()
	rep := DistExplainReport{
		Operator:    "DistTopKMerge",
		Strategy:    "ZonePrunedLoserTree",
		ShardsTotal: len(shards),
	}
	if cap(m.out) < max(limit, 1) {
		m.out = make([]DistRow, 0, max(limit, 1))
	} else {
		m.out = m.out[:0]
	}
	if len(shards) == 0 || limit <= 0 {
		rep.finalize(start)
		return m.out, rep
	}

	nShards := len(shards)
	m.ensureShardCap(nShards)

	var totalInput int64
	for i := range nShards {
		m.shardOrder[i] = i
		totalInput += int64(len(shards[i].Rows))
	}
	rep.InputRows = totalInput
	rep.BaselineWireBytes = totalInput * distRowWireBytes

	// Order shard indices by best zone-map bound so the watermark tightens immediately.
	for i := 1; i < nShards; i++ {
		cur := m.shardOrder[i]
		j := i - 1
		for j >= 0 && shardBoundBetter(shards[cur].Zone, shards[m.shardOrder[j]].Zone, desc) {
			m.shardOrder[j+1] = m.shardOrder[j]
			j--
		}
		m.shardOrder[j+1] = cur
	}

	// Derive initial watermark from the best-bounded shard when it alone can
	// supply `limit` non-null rows (tight threshold pruning before wire transfer).
	hasWatermark := false
	var watermark DistRow
	if first := &shards[m.shardOrder[0]]; len(first.Rows) >= limit {
		cand := first.Rows[limit-1]
		if !cand.NullSort {
			watermark = cand
			hasWatermark = true
		}
	}

	var wireRows int64
	for _, si := range m.shardOrder {
		sh := &shards[si]
		if len(sh.Rows) == 0 {
			rep.ShardsPruned++
			continue
		}
		if hasWatermark && shardCanPrune(sh.Zone, watermark, desc) {
			rep.ShardsPruned++
			continue
		}
		slot := len(m.activeIdx)
		m.activeIdx = append(m.activeIdx, si)
		m.pos[slot] = 0
		m.curRow[slot] = sh.Rows[0]
		m.exhausted[slot] = false
		rep.ShardsScanned++
		wireRows++
		if sh.Rows[0].NullSort {
			rep.NullsSeen++
		}
	}

	k := len(m.activeIdx)
	if k == 0 {
		rep.ActualWireBytes = wireRows * distRowWireBytes
		rep.finalize(start)
		return m.out, rep
	}

	// Single active shard fast path: direct copy up to limit.
	if k == 1 {
		rows := shards[m.activeIdx[0]].Rows
		take := min(limit, len(rows))
		m.out = append(m.out, rows[:take]...)
		if take < len(rows) {
			rep.EarlyStops++
		}
		rep.OutputRows = int64(len(m.out))
		rep.ActualWireBytes = int64(take) * distRowWireBytes
		rep.finalize(start)
		return m.out, rep
	}

	// Build tournament loser tree over the k active shards in O(k).
	m.buildLoserTree(k, desc)

	for len(m.out) < limit {
		win := m.tree[0]
		if m.exhausted[win] {
			break
		}
		best := m.curRow[win]
		m.out = append(m.out, best)

		// Advance winning shard cursor.
		m.pos[win]++
		rows := shards[m.activeIdx[win]].Rows
		if m.pos[win] >= len(rows) {
			m.exhausted[win] = true
		} else {
			next := rows[m.pos[win]]
			m.curRow[win] = next
			wireRows++
			if next.NullSort {
				rep.NullsSeen++
			}
		}
		m.adjustLoserTree(win, k, desc)
	}

	// Count shards stopped early before reaching EOF.
	for slot := range k {
		rows := shards[m.activeIdx[slot]].Rows
		if !m.exhausted[slot] && m.pos[slot] < len(rows) {
			rep.EarlyStops++
		}
	}

	rep.OutputRows = int64(len(m.out))
	rep.ActualWireBytes = wireRows * distRowWireBytes
	rep.finalize(start)
	return m.out, rep
}

func shardBoundBetter(a, b DistShardZoneMap, desc bool) bool {
	if a.RowCount == 0 && b.RowCount > 0 {
		return false
	}
	if b.RowCount == 0 && a.RowCount > 0 {
		return true
	}
	if desc {
		return a.MaxSort > b.MaxSort
	}
	return a.MinSort < b.MinSort
}

func shardCanPrune(z DistShardZoneMap, watermark DistRow, desc bool) bool {
	if z.HasNullSort {
		// Nulls sort last, so when we already have `limit` non-null rows, a
		// shard whose non-null range is strictly worse can still be pruned.
		if z.RowCount == 0 {
			return true
		}
	}
	if desc {
		return z.MaxSort < watermark.SortKey
	}
	return z.MinSort > watermark.SortKey
}

func (m *DistTopKMerge) slotWins(a, b int, desc bool) bool {
	ea, eb := m.exhausted[a], m.exhausted[b]
	if ea != eb {
		return !ea
	}
	if ea {
		return a < b
	}
	return distSortBefore(m.curRow[a], m.curRow[b], desc)
}

func (m *DistTopKMerge) buildLoserTree(k int, desc bool) {
	// Store winners in tree[0] and losers in tree[1..k-1] using standard
	// heap-indexed tournament with size k (handles arbitrary k >= 2).
	for i := range k {
		m.tree[i] = -1
	}
	for i := k - 1; i >= 0; i-- {
		m.adjustLoserTree(i, k, desc)
	}
}

func (m *DistTopKMerge) adjustLoserTree(slot, k int, desc bool) {
	cur := slot
	p := (slot + k) >> 1
	for p > 0 {
		if m.tree[p] == -1 {
			m.tree[p] = cur
			return
		}
		if !m.slotWins(cur, m.tree[p], desc) {
			cur, m.tree[p] = m.tree[p], cur
		}
		p >>= 1
	}
	m.tree[0] = cur
}

// ============================================================================
// 2. DistSemiAntiJoin: Cost-Based CoLocated / BroadcastBitmap / RepartitionHash
//    with Strict SQL 3VL NULL Semantics
// ============================================================================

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
	NullSafeNotIn          bool // true = SQL NOT IN 3VL (any right NULL -> empty result); false = NOT EXISTS
	IsColocated            bool // true = left and right share hash partitioning across shards
	BroadcastThresholdRows int  // default 4096 when 0
	ForceStrategy          DistJoinStrategy
}

// distGenKeySet is a pointer-free, generation-stamped open-addressed int64 set
// with O(1) Reset() and 0 B/op, 0 allocs/op warm.
type distGenKeySet struct {
	keys []int64
	gens []uint32
	mask uint64
	gen  uint32
}

func newDistGenKeySet(capHint int) distGenKeySet {
	if capHint < 64 {
		capHint = 64
	}
	sz := 1
	for sz < capHint*2 {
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
	sz := len(s.keys)
	if sz < 64 {
		sz = 64
	}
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
type DistSemiAntiJoin struct {
	keySet       distGenKeySet
	leftBuckets  [][]DistRow
	rightBuckets [][]DistRow
	out          []DistRow
}

// NewDistSemiAntiJoin creates a reusable DistSemiAntiJoin operator.
func NewDistSemiAntiJoin(expectedRightKeys, numPartitions, outCap int) *DistSemiAntiJoin {
	if numPartitions < 2 {
		numPartitions = 8
	}
	if outCap < 64 {
		outCap = 64
	}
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
		out:          make([]DistRow, 0, outCap),
	}
}

// ChooseStrategy selects the lowest-wire-cost strategy for (leftShards, rightShards).
func (j *DistSemiAntiJoin) ChooseStrategy(
	leftShards, rightShards []DistShardRows,
	params DistSemiJoinParams,
) DistJoinStrategy {
	if params.ForceStrategy != DistJoinAuto {
		return params.ForceStrategy
	}
	if params.IsColocated && len(leftShards) > 0 && len(leftShards) == len(rightShards) {
		return DistJoinCoLocated
	}
	var leftRows, rightRows int64
	for i := range leftShards {
		leftRows += int64(len(leftShards[i].Rows))
	}
	for i := range rightShards {
		rightRows += int64(len(rightShards[i].Rows))
	}
	thresh := params.BroadcastThresholdRows
	if thresh <= 0 {
		thresh = 4096
	}
	broadcastBytes := rightRows * distKeyWireBytes * int64(max(len(leftShards), 1))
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
	strat := j.ChooseStrategy(leftShards, rightShards, params)
	opName := "DistSemiJoin"
	if params.Kind == DistJoinAnti {
		opName = "DistAntiJoin"
	}
	rep := DistExplainReport{
		Operator:    opName,
		Strategy:    strat.String(),
		ShardsTotal: len(leftShards) + len(rightShards),
	}
	j.out = j.out[:0]

	var leftRows, rightRows int64
	var rightHasNull bool
	for i := range leftShards {
		leftRows += int64(len(leftShards[i].Rows))
	}
	for i := range rightShards {
		rs := rightShards[i].Rows
		rightRows += int64(len(rs))
		for k := range rs {
			if rs[k].NullKey {
				rightHasNull = true
				rep.NullsSeen++
			}
		}
	}
	rep.InputRows = leftRows + rightRows
	rep.BaselineWireBytes = leftRows*distRowWireBytes + rightRows*distRowWireBytes
	rep.ShardsScanned = rep.ShardsTotal

	// SQL 3VL NOT IN short-circuit: any NULL on the right yields the empty set.
	if params.Kind == DistJoinAnti && params.NullSafeNotIn && rightHasNull {
		rep.ShardsPruned = len(leftShards)
		rep.ShardsScanned = len(rightShards)
		rep.ActualWireBytes = rightRows * distKeyWireBytes
		rep.EarlyStops++
		rep.finalize(start)
		return j.out, rep
	}

	switch strat {
	case DistJoinCoLocated:
		for s := range leftShards {
			j.keySet.reset()
			rs := rightShards[s].Rows
			j.keySet.ensureCap(len(rs))
			for k := range rs {
				if !rs[k].NullKey {
					j.keySet.insert(rs[k].Key)
				}
			}
			j.probeRows(leftShards[s].Rows, params, &rep)
		}
		// Co-located execution performs zero cross-shard shuffle bytes.
		rep.ActualWireBytes = 0

	case DistJoinBroadcastBitmap:
		j.keySet.reset()
		j.keySet.ensureCap(int(rightRows))
		for s := range rightShards {
			rs := rightShards[s].Rows
			for k := range rs {
				if !rs[k].NullKey {
					j.keySet.insert(rs[k].Key)
				}
			}
		}
		for s := range leftShards {
			j.probeRows(leftShards[s].Rows, params, &rep)
		}
		// Ship compact right-key set to every left shard (left stays local).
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

	rep.OutputRows = int64(len(j.out))
	rep.finalize(start)
	return j.out, rep
}

func (j *DistSemiAntiJoin) probeRows(rows []DistRow, params DistSemiJoinParams, rep *DistExplainReport) {
	for i := range rows {
		r := rows[i]
		if r.NullKey {
			rep.NullsSeen++
			// SQL 3VL: NULL matches nothing in IN/EXISTS and is UNKNOWN (dropped) in NOT IN,
			// but is KEPT in NOT EXISTS because no matching right row exists.
			if params.Kind == DistJoinAnti && !params.NullSafeNotIn {
				j.out = append(j.out, r)
			}
			continue
		}
		matched := j.keySet.contains(r.Key)
		if (params.Kind == DistJoinSemi && matched) || (params.Kind == DistJoinAnti && !matched) {
			j.out = append(j.out, r)
		}
	}
}

// ============================================================================
// 3. DistPartitionTopN: Distributed DISTINCT ON / PARTITION BY Top-N Pushdown
// ============================================================================

type distPartBucket struct {
	partKey int64
	gen     uint32
	slot    int
}

// DistPartitionTopN executes two-phase distributed DISTINCT ON (topN=1) and
// PARTITION BY ... ORDER BY ... Top-N pushdown across shards.
// Uses generation-stamped open addressing and flat inline row slots (0 B/op warm).
type DistPartitionTopN struct {
	buckets    []distPartBucket
	mask       uint64
	gen        uint32
	partKeys   []int64
	partCounts []int
	partRows   []DistRow // flat [slot * topN + i]
	partCap    int
	localBuf   []DistRow
	out        []DistRow
}

// NewDistPartitionTopN constructs a reusable DistPartitionTopN operator.
func NewDistPartitionTopN(expectedPartitions, topN int) *DistPartitionTopN {
	if expectedPartitions < 32 {
		expectedPartitions = 32
	}
	if topN < 1 {
		topN = 1
	}
	sz := 1
	for sz < expectedPartitions*2 {
		sz <<= 1
	}
	return &DistPartitionTopN{
		buckets:    make([]distPartBucket, sz),
		mask:       uint64(sz - 1),
		gen:        1,
		partKeys:   make([]int64, 0, expectedPartitions),
		partCounts: make([]int, 0, expectedPartitions),
		partRows:   make([]DistRow, 0, expectedPartitions*topN),
		partCap:    topN,
		localBuf:   make([]DistRow, 0, expectedPartitions*topN),
		out:        make([]DistRow, 0, expectedPartitions*topN),
	}
}

func (p *DistPartitionTopN) resetTable(topN int) {
	p.partCap = topN
	p.gen++
	if p.gen == 0 {
		for i := range p.buckets {
			p.buckets[i].gen = 0
		}
		p.gen = 1
	}
	p.partKeys = p.partKeys[:0]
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

func (p *DistPartitionTopN) insertRow(r DistRow, topN int, desc bool) {
	if (len(p.partKeys)+1)*2 >= len(p.buckets) {
		p.growTable()
	}
	idx := distHashInt64(r.PartitionKey) & p.mask
	var slot int
	for {
		b := &p.buckets[idx]
		if b.gen != p.gen {
			slot = len(p.partKeys)
			p.partKeys = append(p.partKeys, r.PartitionKey)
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
	if cnt == topN {
		// Fast reject when incoming row is worse than the current worst retained row.
		if !distSortBefore(r, p.partRows[base+cnt-1], desc) {
			return
		}
	}
	// Insertion sort into the retained Top-N slice for this partition.
	pos := cnt
	if pos == topN {
		pos = topN - 1
	} else {
		p.partCounts[slot] = cnt + 1
	}
	for pos > 0 && distSortBefore(r, p.partRows[base+pos-1], desc) {
		p.partRows[base+pos] = p.partRows[base+pos-1]
		pos--
	}
	p.partRows[base+pos] = r
}

// Execute runs shard-local Top-N reduction followed by coordinator merge,
// returning rows ordered by (PartitionKey ASC, SortKey DESC/ASC, Key ASC, NULLS LAST).
// topN=1 implements exact distributed DISTINCT ON (PartitionKey).
// Allocates 0 B/op, 0 allocs/op warm.
func (p *DistPartitionTopN) Execute(shards []DistShardRows, topN int, desc bool) ([]DistRow, DistExplainReport) {
	start := time.Now()
	rep := DistExplainReport{
		Operator:    "DistPartitionTopN",
		Strategy:    "PartitionedTopNPushdown",
		ShardsTotal: len(shards),
	}
	p.out = p.out[:0]
	if len(shards) == 0 || topN <= 0 {
		rep.finalize(start)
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
		p.resetTable(topN)
		for i := range rows {
			if rows[i].NullSort {
				rep.NullsSeen++
			}
			p.insertRow(rows[i], topN, desc)
		}
		for slot := range len(p.partKeys) {
			base := slot * topN
			cnt := p.partCounts[slot]
			p.localBuf = append(p.localBuf, p.partRows[base:base+cnt]...)
		}
	}
	rep.InputRows = totalInput
	rep.BaselineWireBytes = totalInput * distRowWireBytes
	rep.ActualWireBytes = int64(len(p.localBuf)) * distRowWireBytes

	// Phase 2: coordinator merge across pushed-down shard winners.
	p.resetTable(topN)
	for i := range p.localBuf {
		p.insertRow(p.localBuf[i], topN, desc)
	}
	for slot := range len(p.partKeys) {
		base := slot * topN
		cnt := p.partCounts[slot]
		p.out = append(p.out, p.partRows[base:base+cnt]...)
	}
	slices.SortFunc(p.out, func(a, b DistRow) int {
		if a.PartitionKey != b.PartitionKey {
			if a.PartitionKey < b.PartitionKey {
				return -1
			}
			return 1
		}
		if distSortBefore(a, b, desc) {
			return -1
		}
		if distSortBefore(b, a, desc) {
			return 1
		}
		return 0
	})

	rep.OutputRows = int64(len(p.out))
	rep.finalize(start)
	return p.out, rep
}
