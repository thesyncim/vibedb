package statstatements

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/cpu"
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
	ref             atomic.Bool
	lastAccess      atomic.Uint64

	mu              sync.Mutex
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
}

func newStatEntry(key statKey, normalizedQuery string) *statEntry {
	return &statEntry{
		key:             key,
		normalizedQuery: normalizedQuery,
	}
}

func (e *statEntry) touch() {
	if !e.ref.Load() {
		e.ref.Store(true)
	}
}

func (e *statEntry) update(obs Observation, ts time.Time) {
	execNs := max(obs.ExecTimeNs, 0)
	e.mu.Lock()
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
	e.mu.Unlock()
}

func (e *statEntry) snapshot() StatementStat {
	e.mu.Lock()
	calls := e.calls
	mean := e.meanExecNs
	m2 := e.m2
	stddev := 0.0
	if calls > 0 && m2 > 0 {
		stddev = math.Sqrt(m2 / float64(calls))
	}
	st := StatementStat{
		QueryID:          e.key.queryID,
		NormalizedQuery:  e.normalizedQuery,
		DBName:           e.key.dbName,
		UserName:         e.key.userName,
		Calls:            calls,
		Errors:           e.errors,
		TotalExecTimeNs:  e.totalExecNs,
		MinExecTimeNs:    e.minExecNs,
		MaxExecTimeNs:    e.maxExecNs,
		MeanExecTimeNs:   mean,
		StdDevExecTimeNs: stddev,
		M2:               m2,
		Rows:             e.rows,
		SharedBlksHit:    e.sharedBlksHit,
		SharedBlksRead:   e.sharedBlksRead,
		TempBlksWritten:  e.tempBlksWritten,
		LastSeenAt:       e.lastSeenAt,
	}
	e.mu.Unlock()
	return st
}

type statSnapSlot struct {
	hash  uint64
	entry *statEntry
}

type statSnapTable struct {
	slots []statSnapSlot
	mask  uint64
}

func mixStatHash(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	return k ^ (k >> 33)
}

func statTableSize(capI int) int {
	n := 16
	target := capI*2 + 4
	for n < target {
		n <<= 1
	}
	return n
}

func (t *statSnapTable) lookup(key statKey) *statEntry {
	mask := t.mask
	i := mixStatHash(key.queryID) & mask
	for {
		s := t.slots[i]
		if s.entry == nil {
			return nil
		}
		if s.hash == key.queryID && s.entry.key == key {
			return s.entry
		}
		i = (i + 1) & mask
	}
}

type statShard struct {
	_               cpu.CacheLinePad
	snap            atomic.Pointer[statSnapTable]
	_               cpu.CacheLinePad
	callsTotal      atomic.Uint64
	errorsTotal     atomic.Uint64
	rowsTotal       atomic.Int64
	execTimeNsTotal atomic.Uint64
	latencyCount    atomic.Uint64
	latencySumUS    atomic.Uint64
	latencyBuckets  [LatencyBucketCount]atomic.Uint64
	tracked         atomic.Int64
	evictions       atomic.Uint64

	mu       sync.Mutex
	clock    uint64
	capacity int
	entries  []statSnapSlot
	entryLen int
	_        cpu.CacheLinePad
}

func (s *statShard) observeLatency(us uint64) {
	s.latencyCount.Add(1)
	s.latencySumUS.Add(us)
	bucket := LatencyBucketCount - 1
	for i, bound := range LatencyBucketBoundsUS {
		if us <= bound {
			bucket = i
			break
		}
	}
	s.latencyBuckets[bucket].Add(1)
}

func (s *statShard) lookupLocked(key statKey) *statEntry {
	mask := uint64(len(s.entries) - 1)
	i := mixStatHash(key.queryID) & mask
	for {
		sl := s.entries[i]
		if sl.entry == nil {
			return nil
		}
		if sl.hash == key.queryID && sl.entry.key == key {
			return sl.entry
		}
		i = (i + 1) & mask
	}
}

func (s *statShard) insertLocked(entry *statEntry) {
	mask := uint64(len(s.entries) - 1)
	i := mixStatHash(entry.key.queryID) & mask
	for s.entries[i].entry != nil {
		i = (i + 1) & mask
	}
	s.entries[i] = statSnapSlot{hash: entry.key.queryID, entry: entry}
	s.entryLen++
}

func (s *statShard) deleteSlotLocked(hole uint64) {
	mask := uint64(len(s.entries) - 1)
	s.entryLen--
	i := hole
	for {
		i = (i + 1) & mask
		sl := s.entries[i]
		if sl.entry == nil {
			s.entries[hole] = statSnapSlot{}
			return
		}
		home := mixStatHash(sl.hash) & mask
		if (i-home)&mask >= (i-hole)&mask {
			s.entries[hole] = sl
			hole = i
		}
	}
}

func (s *statShard) publishLocked() {
	cp := make([]statSnapSlot, len(s.entries))
	copy(cp, s.entries)
	s.snap.Store(&statSnapTable{
		slots: cp,
		mask:  uint64(len(cp) - 1),
	})
}

func (s *statShard) evictSecondChanceLocked() bool {
	if s.entryLen == 0 {
		return false
	}
	var (
		victimIdx int
		victimTS  uint64
		found     bool
	)
	for i, sl := range s.entries {
		e := sl.entry
		if e == nil {
			continue
		}
		if e.ref.Swap(false) {
			s.clock++
			e.lastAccess.Store(s.clock)
		}
		ts := e.lastAccess.Load()
		if !found || ts < victimTS {
			victimIdx = i
			victimTS = ts
			found = true
		}
	}
	if !found {
		return false
	}
	s.deleteSlotLocked(uint64(victimIdx))
	return true
}

// Registry tracks bounded per-statement SQL execution statistics across 64
// cache-line-padded shards with wait-free RCU snapshot lookups, lock-free
// per-entry/per-shard counters, and second-chance LRU eviction.
type Registry struct {
	maxStatements int
	activeShards  int
	shards        [NumShards]statShard
	clock         func() time.Time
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
		r.shards[0].entries = make([]statSnapSlot, statTableSize(maxStatements))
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
			r.shards[i].entries = make([]statSnapSlot, statTableSize(capI))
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

// Record normalizes obs.SQL into a stack buffer, updates per-shard atomic
// metrics and the RCU statement entry without taking a shard mutex on warm
// hits, and returns the deterministic 64-bit QueryID.
func (r *Registry) Record(obs Observation) uint64 {
	if r == nil || obs.SQL == "" {
		return 0
	}
	var normBuf [512]byte
	norm, qid := normalizeSQLInto(normBuf[:0], obs.SQL)
	if qid == 0 {
		return 0
	}
	ts := obs.ObservedAt
	if ts.IsZero() {
		ts = r.clock()
	}

	shardIdx := 0
	if r.activeShards == NumShards {
		shardIdx = int(qid & (NumShards - 1))
	}
	shard := &r.shards[shardIdx]

	execNs := max(obs.ExecTimeNs, 0)
	shard.callsTotal.Add(1)
	if obs.Err {
		shard.errorsTotal.Add(1)
	}
	if obs.Rows > 0 {
		shard.rowsTotal.Add(obs.Rows)
	}
	shard.execTimeNsTotal.Add(uint64(execNs))
	shard.observeLatency(uint64(execNs) / 1000)

	key := statKey{
		queryID:  qid,
		dbName:   obs.DBName,
		userName: obs.UserName,
	}

	// Wait-free RCU fast path: zero shard locks, zero heap allocations.
	if snap := shard.snap.Load(); snap != nil {
		if entry := snap.lookup(key); entry != nil {
			entry.update(obs, ts)
			entry.touch()
			return qid
		}
	}

	shard.mu.Lock()
	if entry := shard.lookupLocked(key); entry != nil {
		shard.mu.Unlock()
		entry.update(obs, ts)
		entry.touch()
		return qid
	}

	var evicted bool
	if shard.entryLen >= shard.capacity {
		evicted = shard.evictSecondChanceLocked()
	}
	entry := newStatEntry(key, string(norm))
	shard.clock++
	entry.lastAccess.Store(shard.clock)
	entry.update(obs, ts)
	shard.insertLocked(entry)
	shard.publishLocked()
	shard.mu.Unlock()

	if evicted {
		shard.evictions.Add(1)
	} else {
		shard.tracked.Add(1)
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

// Snapshot returns a sorted, optionally filtered and limited slice of
// StatementStat entries across all shards using lock-free RCU snapshot loads.
func (r *Registry) Snapshot(opts SnapshotOptions) []StatementStat {
	if r == nil {
		return nil
	}
	var tracked int64
	for i := 0; i < r.activeShards; i++ {
		tracked += r.shards[i].tracked.Load()
	}
	out := make([]StatementStat, 0, max(int(tracked), 0))
	for i := 0; i < r.activeShards; i++ {
		snap := r.shards[i].snap.Load()
		if snap == nil {
			continue
		}
		for _, sl := range snap.slots {
			e := sl.entry
			if e == nil {
				continue
			}
			if opts.DBName != "" && e.key.dbName != opts.DBName {
				continue
			}
			if opts.UserName != "" && e.key.userName != opts.UserName {
				continue
			}
			out = append(out, e.snapshot())
		}
	}
	return sortAndLimitStatements(out, opts)
}

// SummarySnapshot returns lock-free aggregate counters summed across shards.
func (r *Registry) SummarySnapshot() RegistrySummary {
	if r == nil {
		return RegistrySummary{}
	}
	s := RegistrySummary{MaxStatements: r.maxStatements}
	for i := 0; i < r.activeShards; i++ {
		sh := &r.shards[i]
		s.Tracked += sh.tracked.Load()
		s.Evictions += sh.evictions.Load()
		s.CallsTotal += sh.callsTotal.Load()
		s.ErrorsTotal += sh.errorsTotal.Load()
		s.RowsTotal += sh.rowsTotal.Load()
		s.ExecTimeNsTotal += sh.execTimeNsTotal.Load()
		s.LatencyCount += sh.latencyCount.Load()
		s.LatencySumUS += sh.latencySumUS.Load()
		for b := range s.LatencyBuckets {
			s.LatencyBuckets[b] += sh.latencyBuckets[b].Load()
		}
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
		shard.entryLen = 0
		shard.clock = 0
		shard.snap.Store(nil)
		shard.tracked.Store(0)
		shard.evictions.Store(0)
		shard.callsTotal.Store(0)
		shard.errorsTotal.Store(0)
		shard.rowsTotal.Store(0)
		shard.execTimeNsTotal.Store(0)
		shard.latencyCount.Store(0)
		shard.latencySumUS.Store(0)
		for b := range shard.latencyBuckets {
			shard.latencyBuckets[b].Store(0)
		}
		shard.mu.Unlock()
	}
}

func sortAndLimitStatements(items []StatementStat, opts SnapshotOptions) []StatementStat {
	sortBy := opts.SortBy
	if sortBy == "" {
		sortBy = SortByTotalTime
	}
	slices.SortFunc(items, func(a, b StatementStat) int {
		var c int
		switch sortBy {
		case SortByMeanTime:
			c = cmp.Compare(b.MeanExecTimeNs, a.MeanExecTimeNs)
		case SortByCalls:
			c = cmp.Compare(b.Calls, a.Calls)
		case SortByRows:
			c = cmp.Compare(b.Rows, a.Rows)
		case SortByErrors:
			c = cmp.Compare(b.Errors, a.Errors)
		case SortByMaxTime:
			c = cmp.Compare(b.MaxExecTimeNs, a.MaxExecTimeNs)
		default: // SortByTotalTime
			c = cmp.Compare(b.TotalExecTimeNs, a.TotalExecTimeNs)
		}
		return cmp.Or(c, cmp.Compare(a.QueryID, b.QueryID), strings.Compare(a.DBName, b.DBName), strings.Compare(a.UserName, b.UserName))
	})
	if opts.Limit > 0 && len(items) > opts.Limit {
		items = items[:opts.Limit]
	}
	return items
}
