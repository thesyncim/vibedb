package gateway

import (
	"strconv"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

const (
	// Wire size accounting constants used for cost selection and EXPLAIN attribution.
	distRowWireBytes int64 = 32 // 4 * int64 (key, sort_key, partition_key, payload)
	distKeyWireBytes int64 = 8  // 1 * int64 key
)

// DistPlan is the unified execution contract implemented by reusable distributed
// query operators (Top-K merge, Semi/Anti-Join, and Partition Top-N).
//
// Implementations are designed for single-goroutine reuse: all scratch buffers
// are pointer-free (noscan) and retained across Reset/ExecutePlan calls so warm
// execution allocates 0 B/op. Callers must not invoke the same instance
// concurrently from multiple goroutines.
type DistPlan interface {
	Name() string
	Reset()
	ExecutePlan(input DistExecInput) ([]DistRow, DistExplainReport)
}

// DistExplain exposes structured EXPLAIN (ANALYZE, BUFFERS) telemetry and
// zero-allocation formatting for a distributed operator's most recent run.
type DistExplain interface {
	Explain() DistExplainReport
	FormatExplainInto(dst []byte) []byte
}

// DistExecInput carries the typed inputs for executing any DistPlan operator
// through the unified ExecutePlan entry point without interface boxing.
type DistExecInput struct {
	Shards      []DistShardRows
	RightShards []DistShardRows
	Limit       int
	TopN        int
	Desc        bool
	JoinParams  DistSemiJoinParams
}

// DistRow is a flat, pointer-free (noscan) tuple exchanged across distributed
// SQL operators (Top-K, Semi/Anti-Join, and Partition Top-N / DISTINCT ON).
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
// for a distributed operator execution.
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

func distCompareRows(a, b DistRow, desc bool) int {
	if distSortBefore(a, b, desc) {
		return -1
	}
	if distSortBefore(b, a, desc) {
		return 1
	}
	return 0
}

func distComparePartitionRows(a, b DistRow, desc bool) int {
	if a.PartitionKey != b.PartitionKey {
		if a.PartitionKey < b.PartitionKey {
			return -1
		}
		return 1
	}
	return distCompareRows(a, b, desc)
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

func distResetSlice[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

// mergeDistributedTopKOwned routes multi-shard ORDER BY ... LIMIT K [OFFSET M]
// merges through the pointer-free (noscan) k-way loser-tree merger while
// transferring ownership of materialized column slices to the caller.
// All tree, run, pick, headVals, and shardCols scratch arrays stay pooled
// across calls with zero cross-request aliasing.
func mergeDistributedTopKOwned(
	results []*shardservice.ShardResponse,
	order []OrderKey,
	offset, limit int,
	hasLimit bool,
) ([]shardservice.Column, colwire.Rows, error) {
	sc := acquireDistributedTopKScratch()
	var out colwire.Rows
	cols, err := MergeDistributedTopKInto(&out, results, order, offset, limit, hasLimit, sc)
	// Detach materialized output slices from pooled scratch so Result.Rows owns
	// them safely under concurrent execution while all tree state stays pooled.
	clear(sc.outCols)
	sc.outCols = sc.outCols[:0]
	releaseDistributedTopKScratch(sc)
	return cols, out, err
}

// applyDistributedTopKPushdown rewrites multi-shard scatter-gather SELECT plans
// with ORDER BY ... LIMIT K [OFFSET M] to push shard-local LIMIT (K+M) when no
// prepared limitOffset rewrite is already present. Single-shard, aggregate,
// grouped, DISTINCT, FTS, and coordinator plans are left untouched.
func applyDistributedTopKPushdown(
	stmt *sqlast.SelectStmt,
	q *Query,
	pl *plan,
	p Profile,
) {
	if stmt == nil || q == nil || pl == nil || len(pl.calls) <= 1 {
		return
	}
	if len(pl.order) == 0 || !pl.hasLimit || pl.offset <= 0 ||
		len(pl.aggregates) != 0 || len(pl.groupKeys) != 0 ||
		pl.fts != nil || pl.apart || pl.repartition {
		return
	}
	topKPlan, ok := PlanDistributedTopK(stmt, "")
	if !ok {
		return
	}
	shardSQL, params, paramTypes, rOK := topKPlan.ResolveShardSQL(
		q, pl.limit, pl.offset, p.withDefaults().PerShardRows,
	)
	if !rOK {
		return
	}
	for i := range pl.calls {
		if pl.calls[i].req == nil {
			continue
		}
		if pl.calls[i].req.SQL == q.SQL {
			pl.calls[i].req.SQL = shardSQL
			pl.calls[i].req.Params = params
			pl.calls[i].req.ParamTypes = paramTypes
		}
	}
}

// DistTopKMerge performs a threshold-pruned cross-shard Top-K merge using
// shard zone-map bounds and an O(log S) tournament loser tree.
// All backing buffers are pointer-free and reused across calls for 0 B/op warm.
// Not safe for concurrent use by multiple goroutines.
type DistTopKMerge struct {
	shardOrder []int
	activeIdx  []int
	pos        []int
	tree       []int
	curRow     []DistRow
	exhausted  []bool
	out        []DistRow
	lastReport DistExplainReport
}

// NewDistTopKMerge constructs a reusable DistTopKMerge operator pre-sized for
// maxShards shards and limit output rows.
func NewDistTopKMerge(maxShards, limit int) *DistTopKMerge {
	maxShards = max(maxShards, 4)
	limit = max(limit, 16)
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

// Name implements DistPlan.
func (m *DistTopKMerge) Name() string { return "DistTopKMerge" }

// Reset implements DistPlan by clearing per-run state while retaining buffers.
func (m *DistTopKMerge) Reset() {
	m.activeIdx = m.activeIdx[:0]
	m.out = m.out[:0]
	m.lastReport = DistExplainReport{}
}

// Explain implements DistExplain.
func (m *DistTopKMerge) Explain() DistExplainReport { return m.lastReport }

// FormatExplainInto implements DistExplain.
func (m *DistTopKMerge) FormatExplainInto(dst []byte) []byte { return m.lastReport.FormatInto(dst) }

// ExecutePlan implements DistPlan.
func (m *DistTopKMerge) ExecutePlan(input DistExecInput) ([]DistRow, DistExplainReport) {
	return m.Execute(input.Shards, input.Limit, input.Desc)
}

func (m *DistTopKMerge) ensureShardCap(n int) {
	m.shardOrder = distResetSlice(m.shardOrder, n)
	if cap(m.activeIdx) < n {
		m.activeIdx = make([]int, 0, n)
	} else {
		m.activeIdx = m.activeIdx[:0]
	}
	m.pos = distResetSlice(m.pos, n)
	m.tree = distResetSlice(m.tree, n)
	m.curRow = distResetSlice(m.curRow, n)
	m.exhausted = distResetSlice(m.exhausted, n)
}

// Execute merges pre-sorted shard streams (ordered by desc, Key ASC, NULLS LAST)
// and returns up to limit rows plus structured EXPLAIN attribution.
// Allocates 0 B/op, 0 allocs/op warm.
func (m *DistTopKMerge) Execute(shards []DistShardRows, limit int, desc bool) ([]DistRow, DistExplainReport) {
	start := time.Now()
	rep := DistExplainReport{
		Operator:    m.Name(),
		Strategy:    "ZonePrunedLoserTree",
		ShardsTotal: len(shards),
	}
	needOut := max(limit, 1)
	if cap(m.out) < needOut {
		m.out = make([]DistRow, 0, needOut)
	} else {
		m.out = m.out[:0]
	}
	if len(shards) == 0 || limit <= 0 {
		rep.finalize(start)
		m.lastReport = rep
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

	for i := 1; i < nShards; i++ {
		cur := m.shardOrder[i]
		j := i - 1
		for j >= 0 && shardBoundBetter(shards[cur].Zone, shards[m.shardOrder[j]].Zone, desc) {
			m.shardOrder[j+1] = m.shardOrder[j]
			j--
		}
		m.shardOrder[j+1] = cur
	}

	hasWatermark := false
	var watermark DistRow
	if first := &shards[m.shardOrder[0]]; len(first.Rows) >= limit {
		if cand := first.Rows[limit-1]; !cand.NullSort {
			watermark = cand
			hasWatermark = true
		}
	}

	var wireRows int64
	for _, si := range m.shardOrder {
		sh := &shards[si]
		if len(sh.Rows) == 0 || (hasWatermark && shardCanPrune(sh.Zone, watermark, desc)) {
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
		m.lastReport = rep
		return m.out, rep
	}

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
		m.lastReport = rep
		return m.out, rep
	}

	m.buildLoserTree(k, desc)
	for len(m.out) < limit {
		win := m.tree[0]
		if m.exhausted[win] {
			break
		}
		m.out = append(m.out, m.curRow[win])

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

	for slot := range k {
		rows := shards[m.activeIdx[slot]].Rows
		if !m.exhausted[slot] && m.pos[slot] < len(rows) {
			rep.EarlyStops++
		}
	}

	rep.OutputRows = int64(len(m.out))
	rep.ActualWireBytes = wireRows * distRowWireBytes
	rep.finalize(start)
	m.lastReport = rep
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
	if z.HasNullSort && z.RowCount == 0 {
		return true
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
