package statstatements

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultMaxStatements is the default maximum number of distinct
	// (QueryID, DBName, UserName) statement entries retained by a Registry.
	DefaultMaxStatements = 5000

	// NumShards is the number of lock-sharded buckets used when capacity >= 64.
	NumShards = 64
)

// LatencyBucketBoundsUS matches VibeDB gateway latency histogram bounds in microseconds.
var LatencyBucketBoundsUS = [...]uint64{
	50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000,
	25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 5_000_000,
}

// LatencyBucketCount is the number of cumulative histogram buckets including +Inf.
const LatencyBucketCount = len(LatencyBucketBoundsUS) + 1

// SortOrder controls ordering of StatementStat snapshots.
type SortOrder string

const (
	SortByTotalTime SortOrder = "total_time"
	SortByMeanTime  SortOrder = "mean_time"
	SortByCalls     SortOrder = "calls"
	SortByRows      SortOrder = "rows"
	SortByErrors    SortOrder = "errors"
	SortByMaxTime   SortOrder = "max_time"
)

// ParseSortOrder validates a sort query parameter.
func ParseSortOrder(raw string) (SortOrder, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "total_time":
		return SortByTotalTime, nil
	case "mean_time":
		return SortByMeanTime, nil
	case "calls":
		return SortByCalls, nil
	case "rows":
		return SortByRows, nil
	case "errors":
		return SortByErrors, nil
	case "max_time":
		return SortByMaxTime, nil
	default:
		return "", fmt.Errorf("statstatements: invalid sort order %q", raw)
	}
}

// Observation describes a single completed SQL execution recorded into Registry.
type Observation struct {
	SQL             string
	DBName          string
	UserName        string
	ExecTimeNs      int64
	Rows            int64
	Err             bool
	SharedBlksHit   int64
	SharedBlksRead  int64
	TempBlksWritten int64
	ObservedAt      time.Time
}

// StatementStat is an immutable snapshot of per-query execution statistics.
type StatementStat struct {
	QueryID          uint64    `json:"query_id"`
	NormalizedQuery  string    `json:"query"`
	DBName           string    `json:"db_name"`
	UserName         string    `json:"user_name"`
	Calls            uint64    `json:"calls"`
	Errors           uint64    `json:"errors"`
	TotalExecTimeNs  int64     `json:"total_exec_time_ns"`
	MinExecTimeNs    int64     `json:"min_exec_time_ns"`
	MaxExecTimeNs    int64     `json:"max_exec_time_ns"`
	MeanExecTimeNs   float64   `json:"mean_exec_time_ns"`
	StdDevExecTimeNs float64   `json:"stddev_exec_time_ns"`
	M2               float64   `json:"m2"`
	Rows             int64     `json:"rows"`
	SharedBlksHit    int64     `json:"shared_blks_hit"`
	SharedBlksRead   int64     `json:"shared_blks_read"`
	TempBlksWritten  int64     `json:"temp_blks_written"`
	LastSeenAt       time.Time `json:"last_seen_at"`
	Nodes            []string  `json:"nodes,omitempty"`
}

// SnapshotOptions configures filtering, sorting, and truncation of Snapshot results.
type SnapshotOptions struct {
	SortBy   SortOrder
	Limit    int
	DBName   string
	UserName string
}

// RegistrySummary holds lock-free process-level counters suitable for Prometheus.
type RegistrySummary struct {
	Tracked         int64
	MaxStatements   int
	Evictions       uint64
	CallsTotal      uint64
	ErrorsTotal     uint64
	RowsTotal       int64
	ExecTimeNsTotal uint64
	LatencyBuckets  [LatencyBucketCount]uint64
	LatencyCount    uint64
	LatencySumUS    uint64
}

type statKey struct {
	queryID  uint64
	dbName   string
	userName string
}

type statEntry struct {
	key             statKey
	normalizedQuery string
	calls           uint64
	errors          uint64
	totalExecNs     int64
	minExecNs       int64
	maxExecNs       int64
	meanExecNs      float64
	m2              float64 // sum of squared deviations from mean (Welford)
	rows            int64
	sharedBlksHit   int64
	sharedBlksRead  int64
	tempBlksWritten int64
	lastSeenAt      time.Time

	// Intrusive doubly-linked LRU pointers (head = MRU, tail = LRU).
	prev *statEntry
	next *statEntry
}

func (e *statEntry) update(obs Observation, ts time.Time) {
	execNs := max(obs.ExecTimeNs, 0)
	e.calls++
	if obs.Err {
		e.errors++
	}
	e.totalExecNs += execNs
	if e.calls == 1 || execNs < e.minExecNs {
		e.minExecNs = execNs
	}
	if e.calls == 1 || execNs > e.maxExecNs {
		e.maxExecNs = execNs
	}

	// Welford's online algorithm for numerically stable mean and variance.
	x := float64(execNs)
	delta := x - e.meanExecNs
	e.meanExecNs += delta / float64(e.calls)
	delta2 := x - e.meanExecNs
	e.m2 += delta * delta2

	if obs.Rows > 0 {
		e.rows += obs.Rows
	}
	if obs.SharedBlksHit > 0 {
		e.sharedBlksHit += obs.SharedBlksHit
	}
	if obs.SharedBlksRead > 0 {
		e.sharedBlksRead += obs.SharedBlksRead
	}
	if obs.TempBlksWritten > 0 {
		e.tempBlksWritten += obs.TempBlksWritten
	}
	if ts.After(e.lastSeenAt) {
		e.lastSeenAt = ts
	}
}

func (e *statEntry) snapshot() StatementStat {
	stddev := 0.0
	if e.calls > 0 && e.m2 > 0 {
		stddev = math.Sqrt(e.m2 / float64(e.calls))
	}
	return StatementStat{
		QueryID:          e.key.queryID,
		NormalizedQuery:  e.normalizedQuery,
		DBName:           e.key.dbName,
		UserName:         e.key.userName,
		Calls:            e.calls,
		Errors:           e.errors,
		TotalExecTimeNs:  e.totalExecNs,
		MinExecTimeNs:    e.minExecNs,
		MaxExecTimeNs:    e.maxExecNs,
		MeanExecTimeNs:   e.meanExecNs,
		StdDevExecTimeNs: stddev,
		M2:               e.m2,
		Rows:             e.rows,
		SharedBlksHit:    e.sharedBlksHit,
		SharedBlksRead:   e.sharedBlksRead,
		TempBlksWritten:  e.tempBlksWritten,
		LastSeenAt:       e.lastSeenAt,
	}
}

type statShard struct {
	mu       sync.Mutex
	capacity int
	entries  map[statKey]*statEntry
	head     *statEntry // MRU
	tail     *statEntry // LRU
	_        [32]byte   // pad to reduce false sharing across adjacent shards
}

func (s *statShard) moveToFront(e *statEntry) {
	if s.head == e {
		return
	}
	s.unlink(e)
	s.pushFront(e)
}

func (s *statShard) pushFront(e *statEntry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	} else {
		s.tail = e
	}
	s.head = e
}

func (s *statShard) unlink(e *statEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (s *statShard) evictLRU() bool {
	if s.tail == nil {
		return false
	}
	victim := s.tail
	s.unlink(victim)
	delete(s.entries, victim.key)
	return true
}

// Registry tracks bounded per-statement SQL execution statistics across 64
// lock-sharded buckets with O(1) LRU eviction when capacity is reached.
type Registry struct {
	maxStatements int
	activeShards  int
	shards        [NumShards]statShard
	clock         func() time.Time

	tracked         atomic.Int64
	evictions       atomic.Uint64
	callsTotal      atomic.Uint64
	errorsTotal     atomic.Uint64
	rowsTotal       atomic.Int64
	execTimeNsTotal atomic.Uint64
	latencyCount    atomic.Uint64
	latencySumUS    atomic.Uint64
	latencyBuckets  [LatencyBucketCount]atomic.Uint64
}

// NewRegistry creates a Registry retaining at most maxStatements distinct
// normalized queries. Values <= 0 default to DefaultMaxStatements (5000).
func NewRegistry(maxStatements int) *Registry {
	if maxStatements <= 0 {
		maxStatements = DefaultMaxStatements
	}
	r := &Registry{
		maxStatements: maxStatements,
		clock:         time.Now,
	}
	if maxStatements < NumShards {
		// Exact global LRU for small capacities (commonly used in tests).
		r.activeShards = 1
		r.shards[0].capacity = maxStatements
		r.shards[0].entries = make(map[statKey]*statEntry, maxStatements)
	} else {
		r.activeShards = NumShards
		base := maxStatements / NumShards
		rem := maxStatements % NumShards
		for i := 0; i < NumShards; i++ {
			capI := base
			if i < rem {
				capI++
			}
			r.shards[i].capacity = capI
			r.shards[i].entries = make(map[statKey]*statEntry, min(capI, 64))
		}
	}
	return r
}

// MaxStatements returns the configured upper bound on retained statements.
func (r *Registry) MaxStatements() int {
	if r == nil {
		return 0
	}
	return r.maxStatements
}

// Record normalizes obs.SQL, updates top-level atomic metrics and the sharded
// statement entry, and returns the deterministic 64-bit QueryID.
func (r *Registry) Record(obs Observation) uint64 {
	if r == nil || obs.SQL == "" {
		return 0
	}
	normalized, qid := NormalizeSQL(obs.SQL)
	if qid == 0 {
		return 0
	}
	ts := obs.ObservedAt
	if ts.IsZero() {
		ts = r.clock()
	}

	execNs := max(obs.ExecTimeNs, 0)
	r.callsTotal.Add(1)
	if obs.Err {
		r.errorsTotal.Add(1)
	}
	if obs.Rows > 0 {
		r.rowsTotal.Add(obs.Rows)
	}
	r.execTimeNsTotal.Add(uint64(execNs))
	r.observeLatency(uint64(execNs) / 1000)

	shardIdx := 0
	if r.activeShards == NumShards {
		shardIdx = int(qid & (NumShards - 1))
	}
	shard := &r.shards[shardIdx]
	key := statKey{
		queryID:  qid,
		dbName:   obs.DBName,
		userName: obs.UserName,
	}

	shard.mu.Lock()
	entry, ok := shard.entries[key]
	if ok {
		entry.update(obs, ts)
		shard.moveToFront(entry)
		shard.mu.Unlock()
		return qid
	}

	var evicted bool
	if len(shard.entries) >= shard.capacity {
		evicted = shard.evictLRU()
	}
	entry = &statEntry{
		key:             key,
		normalizedQuery: normalized,
	}
	entry.update(obs, ts)
	shard.entries[key] = entry
	shard.pushFront(entry)
	shard.mu.Unlock()

	if evicted {
		r.evictions.Add(1)
	} else {
		r.tracked.Add(1)
	}
	return qid
}

// RecordQuery is a convenience wrapper around Record.
func (r *Registry) RecordQuery(dbName, userName, sql string, d time.Duration, rows int64, err error) uint64 {
	return r.Record(Observation{
		SQL:        sql,
		DBName:     dbName,
		UserName:   userName,
		ExecTimeNs: d.Nanoseconds(),
		Rows:       rows,
		Err:        err != nil,
	})
}

func (r *Registry) observeLatency(us uint64) {
	r.latencyCount.Add(1)
	r.latencySumUS.Add(us)
	bucket := LatencyBucketCount - 1
	for i, bound := range LatencyBucketBoundsUS {
		if us <= bound {
			bucket = i
			break
		}
	}
	r.latencyBuckets[bucket].Add(1)
}

// Snapshot returns a sorted, optionally filtered and limited slice of
// StatementStat entries across all shards.
func (r *Registry) Snapshot(opts SnapshotOptions) []StatementStat {
	if r == nil {
		return nil
	}
	out := make([]StatementStat, 0, max(int(r.tracked.Load()), 0))
	for i := 0; i < r.activeShards; i++ {
		shard := &r.shards[i]
		shard.mu.Lock()
		for _, e := range shard.entries {
			if opts.DBName != "" && e.key.dbName != opts.DBName {
				continue
			}
			if opts.UserName != "" && e.key.userName != opts.UserName {
				continue
			}
			out = append(out, e.snapshot())
		}
		shard.mu.Unlock()
	}
	return sortAndLimitStatements(out, opts)
}

// SummarySnapshot returns O(1) lock-free aggregate counters for Prometheus metrics.
func (r *Registry) SummarySnapshot() RegistrySummary {
	if r == nil {
		return RegistrySummary{}
	}
	s := RegistrySummary{
		Tracked:         r.tracked.Load(),
		MaxStatements:   r.maxStatements,
		Evictions:       r.evictions.Load(),
		CallsTotal:      r.callsTotal.Load(),
		ErrorsTotal:     r.errorsTotal.Load(),
		RowsTotal:       r.rowsTotal.Load(),
		ExecTimeNsTotal: r.execTimeNsTotal.Load(),
		LatencyCount:    r.latencyCount.Load(),
		LatencySumUS:    r.latencySumUS.Load(),
	}
	for i := range s.LatencyBuckets {
		s.LatencyBuckets[i] = r.latencyBuckets[i].Load()
	}
	return s
}

// Reset clears all tracked statement statistics and resets counters.
func (r *Registry) Reset() {
	if r == nil {
		return
	}
	for i := 0; i < r.activeShards; i++ {
		shard := &r.shards[i]
		shard.mu.Lock()
		clear(shard.entries)
		shard.head = nil
		shard.tail = nil
		shard.mu.Unlock()
	}
	r.tracked.Store(0)
	r.evictions.Store(0)
	r.callsTotal.Store(0)
	r.errorsTotal.Store(0)
	r.rowsTotal.Store(0)
	r.execTimeNsTotal.Store(0)
	r.latencyCount.Store(0)
	r.latencySumUS.Store(0)
	for i := range r.latencyBuckets {
		r.latencyBuckets[i].Store(0)
	}
}

func sortAndLimitStatements(items []StatementStat, opts SnapshotOptions) []StatementStat {
	sortBy := opts.SortBy
	if sortBy == "" {
		sortBy = SortByTotalTime
	}
	slices.SortFunc(items, func(a, b StatementStat) int {
		var cmp int
		switch sortBy {
		case SortByMeanTime:
			cmp = cmpFloatDesc(a.MeanExecTimeNs, b.MeanExecTimeNs)
		case SortByCalls:
			cmp = cmpUint64Desc(a.Calls, b.Calls)
		case SortByRows:
			cmp = cmpInt64Desc(a.Rows, b.Rows)
		case SortByErrors:
			cmp = cmpUint64Desc(a.Errors, b.Errors)
		case SortByMaxTime:
			cmp = cmpInt64Desc(a.MaxExecTimeNs, b.MaxExecTimeNs)
		default: // SortByTotalTime
			cmp = cmpInt64Desc(a.TotalExecTimeNs, b.TotalExecTimeNs)
		}
		if cmp != 0 {
			return cmp
		}
		if a.QueryID < b.QueryID {
			return -1
		}
		if a.QueryID > b.QueryID {
			return 1
		}
		if c := strings.Compare(a.DBName, b.DBName); c != 0 {
			return c
		}
		return strings.Compare(a.UserName, b.UserName)
	})
	if opts.Limit > 0 && len(items) > opts.Limit {
		items = items[:opts.Limit]
	}
	return items
}

func cmpInt64Desc(a, b int64) int {
	if a > b {
		return -1
	}
	if a < b {
		return 1
	}
	return 0
}

func cmpUint64Desc(a, b uint64) int {
	if a > b {
		return -1
	}
	if a < b {
		return 1
	}
	return 0
}

func cmpFloatDesc(a, b float64) int {
	if a > b {
		return -1
	}
	if a < b {
		return 1
	}
	return 0
}
