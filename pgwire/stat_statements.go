package pgwire

import (
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibekit/pgstat"
)

const (
	// DefaultMaxStatementStats bounds the number of distinct normalized SQL
	// fingerprints retained by pg_stat_statements per Server.
	// Memory is allocated lazily, so workloads with fewer distinct statements
	// pay zero overhead while 5,000+ distinct queries avoid eviction storms.
	DefaultMaxStatementStats = 8192

	// DisableStatementStats opts out of pg_stat_statements collection when set
	// on Options.MaxStatementStats.
	DisableStatementStats = pgstat.Disabled

	stmtStatsShards     = 16
	stmtStatsTableCount = 64
	stmtStatsMaxQuery   = 4096
	stmtStatsRawCacheN  = 256
	fnvOffset64         = 14695981039346656037
	fnvPrime64          = 1099511628211
)

// stmtStatsTable is a generation pointer identity token stored on prepared
// statements and sharedStatBind to detect resets and per-shard evictions.
// The non-zero field guarantees distinct heap addresses (avoiding runtime.zerobase).
type stmtStatsTable struct {
	gen uint64
}

var stmtStatsGenSeq atomic.Uint64

func nextStmtStatsTok() *stmtStatsTable {
	return &stmtStatsTable{gen: stmtStatsGenSeq.Add(1)}
}

type stmtStatKey struct {
	database string
	user     string
	queryID  int64
}

type stmtStatsCounters struct {
	calls      atomic.Uint64
	totalNanos atomic.Uint64
	minNanos   atomic.Uint64
	maxNanos   atomic.Uint64
	rows       atomic.Int64
}

func (c *stmtStatsCounters) record(nanos uint64, rows int64) {
	c.calls.Add(1)
	c.totalNanos.Add(nanos)
	if rows > 0 {
		c.rows.Add(rows)
	}
	for old := c.minNanos.Load(); nanos < old && !c.minNanos.CompareAndSwap(old, nanos); old = c.minNanos.Load() {
	}
	for old := c.maxNanos.Load(); nanos > old && !c.maxNanos.CompareAndSwap(old, nanos); old = c.maxNanos.Load() {
	}
}

// stmtStatsStripe pads counters to 128 bytes to eliminate cross-core false sharing.
type stmtStatsStripe struct {
	stmtStatsCounters
	_ [88]byte
}

type stmtStatsEntry struct {
	key      stmtStatKey
	query    string
	resetTok *stmtStatsTable
	evicted  atomic.Bool
	inline   stmtStatsCounters
	shards   atomic.Pointer[[stmtStatsShards]stmtStatsStripe]
}

func (e *stmtStatsEntry) ensureShards() *[stmtStatsShards]stmtStatsStripe {
	if sp := e.shards.Load(); sp != nil {
		return sp
	}
	next := new([stmtStatsShards]stmtStatsStripe)
	for i := range next {
		next[i].minNanos.Store(math.MaxUint64)
	}
	if e.shards.CompareAndSwap(nil, next) {
		return next
	}
	return e.shards.Load()
}

func (e *stmtStatsEntry) RecordShard(shardIdx uint64, dur time.Duration, rows int64) {
	var nanos uint64
	if dur > 0 {
		nanos = uint64(dur.Nanoseconds())
	}
	if sp := e.shards.Load(); sp != nil {
		sp[shardIdx&(stmtStatsShards-1)].record(nanos, rows)
		return
	}
	if shardIdx != 0 {
		sp := e.ensureShards()
		sp[shardIdx&(stmtStatsShards-1)].record(nanos, rows)
		return
	}
	e.inline.record(nanos, rows)
}

func (e *stmtStatsEntry) totals() (calls, totalNanos, minNanos, maxNanos uint64, rows int64) {
	calls = e.inline.calls.Load()
	totalNanos = e.inline.totalNanos.Load()
	minNanos = e.inline.minNanos.Load()
	maxNanos = e.inline.maxNanos.Load()
	rows = e.inline.rows.Load()
	if sp := e.shards.Load(); sp != nil {
		for i := range sp {
			st := &sp[i]
			c := st.calls.Load()
			if c == 0 {
				continue
			}
			calls += c
			totalNanos += st.totalNanos.Load()
			rows += st.rows.Load()
			if mn := st.minNanos.Load(); mn < minNanos {
				minNanos = mn
			}
			if mx := st.maxNanos.Load(); mx > maxNanos {
				maxNanos = mx
			}
		}
	}
	if calls == 0 || minNanos == math.MaxUint64 {
		minNanos = 0
	}
	return calls, totalNanos, minNanos, maxNanos, rows
}

type rawStatCacheSlot struct {
	raw     string
	queryID int64
	ok      bool
}

type stmtStatsShard struct {
	mu      sync.RWMutex
	entries map[stmtStatKey]*stmtStatsEntry
	cap     int
	genTok  *stmtStatsTable
	_       [64]byte
}

type stmtStatsSnapshot struct {
	queryID       int64
	datname       string
	usename       string
	calls         uint64
	totalNanos    uint64
	totalExecTime float64 // milliseconds
	minExecTime   float64 // milliseconds
	maxExecTime   float64 // milliseconds
	meanExecTime  float64 // milliseconds
	rows          int64
	query         string
}

type stmtStatsRegistry struct {
	maxEntries int
	shardMask  uint64
	shards     []stmtStatsShard
	resetToken atomic.Pointer[stmtStatsTable]
	rawCache   [stmtStatsRawCacheN]atomic.Pointer[rawStatCacheSlot]
}

func newStmtStatsRegistry(maxEntries int) *stmtStatsRegistry {
	if maxEntries <= 0 {
		return nil
	}
	nShards := stmtStatsTableCount
	if maxEntries < nShards {
		nShards = 1
	}
	initTok := nextStmtStatsTok()
	r := &stmtStatsRegistry{
		maxEntries: maxEntries,
		shardMask:  uint64(nShards - 1),
		shards:     make([]stmtStatsShard, nShards),
	}
	r.resetToken.Store(initTok)
	base := maxEntries / nShards
	rem := maxEntries % nShards
	for i := range r.shards {
		c := base
		if i < rem {
			c++
		}
		r.shards[i].cap = c
		r.shards[i].genTok = initTok
		r.shards[i].entries = make(map[stmtStatKey]*stmtStatsEntry)
	}
	return r
}

func hashStmtStatKey(k stmtStatKey) uint64 {
	x := uint64(k.queryID)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x ^= x >> 31
	for i := range len(k.database) {
		x ^= uint64(k.database[i])
		x *= fnvPrime64
	}
	x ^= 0xff
	for i := range len(k.user) {
		x ^= uint64(k.user[i])
		x *= fnvPrime64
	}
	return x ^ (x >> 32)
}

func rawStatCacheIdx(s string) uint64 {
	n := len(s)
	if n == 0 {
		return 0
	}
	h := uint64(n) * 0x9e3779b97f4a7c15
	h ^= uint64(s[0])<<8 | uint64(s[n-1])
	h ^= uint64(s[n>>1]) << 16
	h ^= h >> 32
	return h & (stmtStatsRawCacheN - 1)
}

func truncateUTF8StatBytes(b []byte, maxBytes int) string {
	if len(b) <= maxBytes {
		return string(b)
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(b[n]) {
		n--
	}
	if n < len(b) && utf8.FullRune(b[n:]) {
		_, size := utf8.DecodeRune(b[n:])
		if n+size <= maxBytes {
			n += size
		}
	}
	return string(b[:n])
}

func (r *stmtStatsRegistry) record(database, user, rawSQL string, dur time.Duration, rows int64) {
	_, _ = r.recordShard(database, user, rawSQL, 0, dur, rows, true)
}

func (r *stmtStatsRegistry) recordBorrowed(database, user, rawSQL string, dur time.Duration, rows int64) {
	_, _ = r.recordShard(database, user, rawSQL, 0, dur, rows, false)
}

func (r *stmtStatsRegistry) recordShard(
	database, user, rawSQL string,
	shardIdx uint64,
	dur time.Duration,
	rows int64,
	useRawCache bool,
) (*stmtStatsTable, *stmtStatsEntry) {
	if r == nil || r.maxEntries <= 0 || rawSQL == "" {
		return nil, nil
	}
	var (
		queryID int64
		ok      bool
	)
	if useRawCache {
		idx := rawStatCacheIdx(rawSQL)
		if cs := r.rawCache[idx].Load(); cs != nil && cs.raw == rawSQL {
			queryID, ok = cs.queryID, cs.ok
		} else {
			queryID, ok = pgstat.HashNormalizedSQL(rawSQL)
			r.rawCache[idx].Store(&rawStatCacheSlot{raw: rawSQL, queryID: queryID, ok: ok})
		}
	} else {
		queryID, ok = pgstat.HashNormalizedSQL(rawSQL)
	}
	if !ok {
		return nil, nil
	}
	return r.recordQuery(stmtStatKey{database: database, user: user, queryID: queryID}, rawSQL, shardIdx, dur, rows)
}

func (r *stmtStatsRegistry) recordQuery(
	k stmtStatKey,
	rawSQL string,
	shardIdx uint64,
	dur time.Duration,
	rows int64,
) (*stmtStatsTable, *stmtStatsEntry) {
	sh := &r.shards[hashStmtStatKey(k)&r.shardMask]
	sh.mu.RLock()
	if e := sh.entries[k]; e != nil {
		e.RecordShard(shardIdx, dur, rows)
		tok := sh.genTok
		sh.mu.RUnlock()
		return tok, e
	}
	sh.mu.RUnlock()

	var stack [256]byte
	_, norm := pgstat.NormalizeSQL(stack[:0], rawSQL)

	sh.mu.Lock()
	if e := sh.entries[k]; e != nil {
		e.RecordShard(shardIdx, dur, rows)
		tok := sh.genTok
		sh.mu.Unlock()
		return tok, e
	}
	if len(sh.entries) >= sh.cap && sh.cap > 0 {
		var victim *stmtStatsEntry
		var victimCalls uint64 = math.MaxUint64
		var victimTotal uint64 = math.MaxUint64
		first := true
		for _, e := range sh.entries {
			c, tot, _, _, _ := e.totals()
			if first || c < victimCalls || (c == victimCalls && (tot < victimTotal || (tot == victimTotal && e.key.queryID < victim.key.queryID))) {
				first = false
				victim = e
				victimCalls = c
				victimTotal = tot
			}
		}
		if victim != nil {
			delete(sh.entries, victim.key)
			victim.evicted.Store(true)
			sh.genTok = nextStmtStatsTok()
		}
	}
	entry := &stmtStatsEntry{
		key:      k,
		query:    truncateUTF8StatBytes(norm, stmtStatsMaxQuery),
		resetTok: r.resetToken.Load(),
	}
	entry.inline.minNanos.Store(math.MaxUint64)
	entry.RecordShard(shardIdx, dur, rows)
	sh.entries[k] = entry
	tok := sh.genTok
	sh.mu.Unlock()
	return tok, entry
}

func (r *stmtStatsRegistry) recordForPrepared(stmt *prepared, database, user string, dur time.Duration, rows int64) {
	r.recordForPreparedShard(stmt, database, user, 0, dur, rows)
}

func (r *stmtStatsRegistry) recordForPreparedShard(stmt *prepared, database, user string, shardIdx uint64, dur time.Duration, rows int64) {
	if r == nil || r.maxEntries <= 0 || stmt == nil || stmt.sql == "" {
		return
	}
	if e := stmt.statEntry; e != nil &&
		!e.evicted.Load() &&
		e.resetTok == r.resetToken.Load() &&
		stmt.statDB == database &&
		stmt.statUser == user {
		e.RecordShard(shardIdx, dur, rows)
		if stmt.sharedMeta != nil && stmt.sharedMeta.statBind.Load() == nil {
			stmt.sharedMeta.statBind.Store(&sharedStatBind{tbl: e.resetTok, entry: e, db: database, user: user})
		}
		return
	}
	tok, entry := r.recordShard(database, user, stmt.sql, shardIdx, dur, rows, true)
	stmt.statTable = tok
	stmt.statEntry = entry
	stmt.statDB = database
	stmt.statUser = user
	if stmt.sharedMeta != nil && entry != nil {
		stmt.sharedMeta.statBind.Store(&sharedStatBind{tbl: entry.resetTok, entry: entry, db: database, user: user})
	}
}

func (r *stmtStatsRegistry) recordForSharedMeta(meta *sharedWireMeta, database, user string, shardIdx uint64, dur time.Duration, rows int64) {
	if r == nil || r.maxEntries <= 0 || meta == nil || meta.sql == "" {
		return
	}
	if b := meta.statBind.Load(); b != nil &&
		!b.entry.evicted.Load() &&
		b.tbl == r.resetToken.Load() &&
		b.db == database &&
		b.user == user {
		b.entry.RecordShard(shardIdx, dur, rows)
		return
	}
	_, entry := r.recordShard(database, user, meta.sql, shardIdx, dur, rows, true)
	if entry != nil {
		meta.statBind.Store(&sharedStatBind{tbl: entry.resetTok, entry: entry, db: database, user: user})
	}
}

func (r *stmtStatsRegistry) reset() {
	if r == nil {
		return
	}
	nextTok := nextStmtStatsTok()
	r.resetToken.Store(nextTok)
	for i := range r.shards {
		sh := &r.shards[i]
		sh.mu.Lock()
		for _, e := range sh.entries {
			e.evicted.Store(true)
		}
		clear(sh.entries)
		sh.genTok = nextTok
		sh.mu.Unlock()
	}
	for i := range r.rawCache {
		r.rawCache[i].Store(nil)
	}
}

func (r *stmtStatsRegistry) snapshot() []stmtStatsSnapshot {
	if r == nil {
		return nil
	}
	var out []stmtStatsSnapshot
	for i := range r.shards {
		sh := &r.shards[i]
		sh.mu.RLock()
		for _, e := range sh.entries {
			calls, totalNanos, minNanos, maxNanos, rows := e.totals()
			if calls == 0 {
				continue
			}
			totalMs := float64(totalNanos) / 1e6
			out = append(out, stmtStatsSnapshot{
				queryID:       e.key.queryID,
				datname:       e.key.database,
				usename:       e.key.user,
				calls:         calls,
				totalNanos:    totalNanos,
				totalExecTime: totalMs,
				minExecTime:   float64(minNanos) / 1e6,
				maxExecTime:   float64(maxNanos) / 1e6,
				meanExecTime:  totalMs / float64(calls),
				rows:          rows,
				query:         e.query,
			})
		}
		sh.mu.RUnlock()
	}
	if len(out) == 0 {
		return nil
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].totalNanos != out[j].totalNanos {
			return out[i].totalNanos > out[j].totalNanos
		}
		if out[i].calls != out[j].calls {
			return out[i].calls > out[j].calls
		}
		return out[i].queryID < out[j].queryID
	})
	return out
}
