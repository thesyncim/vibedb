package pgwire

import (
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const (
	// DefaultMaxStatementStats bounds the number of distinct normalized SQL
	// fingerprints retained by pg_stat_statements per Server.
	DefaultMaxStatementStats = 1024

	// DisableStatementStats opts out of pg_stat_statements collection when set
	// on Options.MaxStatementStats.
	DisableStatementStats = -1

	// maxStatementStatQueryBytes caps the retained normalized SQL text per
	// fingerprint so oversized ad-hoc statements cannot inflate memory.
	maxStatementStatQueryBytes = 4096

	// rawSQLCacheSize bounds the lock-free direct-mapped rawSQL -> queryID
	// cache used to skip scan on repeated prepared statements.
	rawSQLCacheSize = 64

	// stmtStatsShards is the number of 128-byte cache-line-isolated stripes
	// lazily allocated for multi-session hot entries.
	stmtStatsShards = 16

	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

type stmtRawCacheSlot struct {
	raw     string
	queryID int64
	ok      bool
}

func rawSQLCacheIndex(s string) uint64 {
	n := len(s)
	if n == 0 {
		return 0
	}
	h := uint64(n) * 0x9e3779b97f4a7c15
	h ^= uint64(s[0])<<8 | uint64(s[n-1])
	h ^= uint64(s[n>>1]) << 16
	h ^= h >> 32
	return h & (rawSQLCacheSize - 1)
}

type stmtStatsKey struct {
	database string
	user     string
	queryID  int64
}

// stmtStatsStripe holds one shard's execution counters padded to 128 bytes
// (Apple Silicon / server cache-line size) to eliminate cross-core false sharing.
type stmtStatsStripe struct {
	calls      atomic.Uint64
	totalNanos atomic.Uint64
	minNanos   atomic.Uint64
	maxNanos   atomic.Uint64
	rows       atomic.Int64
	_          [88]byte // 5*8 + 88 = 128 bytes
}

func (s *stmtStatsStripe) record(nanos uint64, rows int64) {
	s.calls.Add(1)
	s.totalNanos.Add(nanos)
	if rows > 0 {
		s.rows.Add(rows)
	}
	for {
		old := s.minNanos.Load()
		if nanos >= old {
			break
		}
		if s.minNanos.CompareAndSwap(old, nanos) {
			break
		}
	}
	for {
		old := s.maxNanos.Load()
		if nanos <= old {
			break
		}
		if s.maxNanos.CompareAndSwap(old, nanos) {
			break
		}
	}
}

type stmtStatsEntry struct {
	key   stmtStatsKey
	query string

	// Inline counters serve single-session and cold 1-hit entries with zero
	// extra allocation. Once shards is lazily installed, all subsequent updates
	// go exclusively to shards[shardIdx&(stmtStatsShards-1)]; totals() and
	// snapshot() aggregate inline plus every shard.
	calls      atomic.Uint64
	totalNanos atomic.Uint64
	minNanos   atomic.Uint64
	maxNanos   atomic.Uint64
	rows       atomic.Int64
	shards     atomic.Pointer[[stmtStatsShards]stmtStatsStripe]
	_          [56]byte // prevent false sharing across hot entries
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

func (e *stmtStatsEntry) recordShard(shardIdx uint64, dur time.Duration, rows int64) {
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
	e.calls.Add(1)
	e.totalNanos.Add(nanos)
	if rows > 0 {
		e.rows.Add(rows)
	}
	for {
		old := e.minNanos.Load()
		if nanos >= old {
			break
		}
		if e.minNanos.CompareAndSwap(old, nanos) {
			break
		}
	}
	for {
		old := e.maxNanos.Load()
		if nanos <= old {
			break
		}
		if e.maxNanos.CompareAndSwap(old, nanos) {
			break
		}
	}
}

func (e *stmtStatsEntry) totals() (calls, totalNanos, minNanos, maxNanos uint64, rows int64) {
	calls = e.calls.Load()
	totalNanos = e.totalNanos.Load()
	minNanos = e.minNanos.Load()
	maxNanos = e.maxNanos.Load()
	rows = e.rows.Load()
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

type stmtStatsSlot struct {
	hash  uint64
	entry *stmtStatsEntry
}

type stmtStatsTable struct {
	slots []stmtStatsSlot
	count int
}

func hashStmtStatsKey(k stmtStatsKey) uint64 {
	h := pgMix64(uint64(k.queryID))
	if k.database != "" {
		h = pgMixString(h, k.database)
	}
	h ^= 0xff
	if k.user != "" {
		h = pgMixString(h, k.user)
	}
	return pgMix64(h)
}

func (t *stmtStatsTable) lookup(key stmtStatsKey, h uint64) *stmtStatsEntry {
	if t == nil || len(t.slots) == 0 {
		return nil
	}
	mask := len(t.slots) - 1
	idx := int(h) & mask
	for {
		s := t.slots[idx]
		if s.entry == nil {
			return nil
		}
		if s.hash == h && s.entry.key == key {
			return s.entry
		}
		idx = (idx + 1) & mask
	}
}

func (t *stmtStatsTable) insert(h uint64, entry *stmtStatsEntry) {
	mask := len(t.slots) - 1
	idx := int(h) & mask
	for t.slots[idx].entry != nil {
		idx = (idx + 1) & mask
	}
	t.slots[idx] = stmtStatsSlot{hash: h, entry: entry}
	t.count++
}

// stmtStatsRegistry maintains bounded, per-fingerprint SQL execution
// statistics for pg_stat_statements. Steady-state recording of known
// fingerprints is completely lock-free and allocation-free (1 atomic pointer
// load + map lookup + atomic counter updates). Cold-path insertions,
// evictions, and resets publish a new copy-on-write snapshot under mu.
type stmtStatsRegistry struct {
	table      atomic.Pointer[stmtStatsTable]
	rawCache   [rawSQLCacheSize]atomic.Pointer[stmtRawCacheSlot]
	mu         sync.Mutex
	maxEntries int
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

func newStmtStatsRegistry(maxEntries int) *stmtStatsRegistry {
	if maxEntries <= 0 {
		return nil
	}
	r := &stmtStatsRegistry{maxEntries: maxEntries}
	r.table.Store(&stmtStatsTable{})
	return r
}

func (r *stmtStatsRegistry) recordForPrepared(stmt *prepared, database, user string, dur time.Duration, rows int64) {
	r.recordForPreparedShard(stmt, database, user, 0, dur, rows)
}

func (r *stmtStatsRegistry) recordForPreparedShard(stmt *prepared, database, user string, shardIdx uint64, dur time.Duration, rows int64) {
	if r == nil || r.maxEntries <= 0 || stmt == nil {
		return
	}
	rawSQL := stmt.sql
	if rawSQL == "" {
		return
	}
	if tbl := r.table.Load(); tbl != nil &&
		stmt.statTable == tbl &&
		stmt.statEntry != nil &&
		stmt.statEntry.key.database == database &&
		stmt.statEntry.key.user == user {
		stmt.statEntry.recordShard(shardIdx, dur, rows)
		return
	}
	tbl, entry := r.recordAndGetShard(database, user, rawSQL, shardIdx, dur, rows)
	stmt.statTable = tbl
	stmt.statEntry = entry
}

func (r *stmtStatsRegistry) record(database, user, rawSQL string, dur time.Duration, rows int64) {
	_, _ = r.recordAndGetShard(database, user, rawSQL, 0, dur, rows)
}

// recordBorrowed is record for text in a reused read buffer. A single-use
// statement with literals never repeats, so its raw text is not cached.
func (r *stmtStatsRegistry) recordBorrowed(database, user, rawSQL string, dur time.Duration, rows int64) {
	if r == nil || r.maxEntries <= 0 || rawSQL == "" {
		return
	}
	if queryID, ok := hashNormalizedSQL(rawSQL); ok {
		r.recordQuery(stmtStatsKey{database: database, user: user, queryID: queryID}, rawSQL, 0, dur, rows)
	}
}

func (r *stmtStatsRegistry) recordAndGetShard(database, user, rawSQL string, shardIdx uint64, dur time.Duration, rows int64) (*stmtStatsTable, *stmtStatsEntry) {
	if r == nil || r.maxEntries <= 0 || rawSQL == "" {
		return nil, nil
	}
	var queryID int64
	var ok bool
	cacheable := len(rawSQL) <= maxStatementStatQueryBytes
	var cacheIdx uint64
	if cacheable {
		cacheIdx = rawSQLCacheIndex(rawSQL)
		if slot := r.rawCache[cacheIdx].Load(); slot != nil && slot.raw == rawSQL {
			queryID, ok = slot.queryID, slot.ok
		} else {
			queryID, ok = hashNormalizedSQL(rawSQL)
			r.rawCache[cacheIdx].Store(&stmtRawCacheSlot{
				raw:     rawSQL,
				queryID: queryID,
				ok:      ok,
			})
		}
	} else {
		queryID, ok = hashNormalizedSQL(rawSQL)
	}
	if !ok {
		return nil, nil
	}
	return r.recordQuery(stmtStatsKey{database: database, user: user, queryID: queryID}, rawSQL, shardIdx, dur, rows)
}

func (r *stmtStatsRegistry) recordQuery(key stmtStatsKey, rawSQL string, shardIdx uint64, dur time.Duration, rows int64) (*stmtStatsTable, *stmtStatsEntry) {
	h := hashStmtStatsKey(key)
	// Lock-free, zero-allocation fast path for known statement fingerprints
	// regardless of SQL length.
	if tbl := r.table.Load(); tbl != nil {
		if entry := tbl.lookup(key, h); entry != nil {
			entry.recordShard(shardIdx, dur, rows)
			return tbl, entry
		}
	}

	// Cold path: materialize normalized SQL text (capped) and insert new
	// fingerprint via copy-on-write flat table publication.
	var stack [256]byte
	_, norm := normalizeSQLForStatsCapped(stack[:0], rawSQL, maxStatementStatQueryBytes+utf8.UTFMax)

	r.mu.Lock()
	defer r.mu.Unlock()

	cur := r.table.Load()
	if cur != nil {
		if entry := cur.lookup(key, h); entry != nil {
			entry.recordShard(shardIdx, dur, rows)
			return cur, entry
		}
	}

	curCount := 0
	if cur != nil {
		curCount = cur.count
	}
	var victim *stmtStatsEntry
	evict := curCount >= r.maxEntries
	if evict && cur != nil {
		var victimCalls uint64 = math.MaxUint64
		var victimTotal uint64 = math.MaxUint64
		first := true
		for i := range cur.slots {
			e := cur.slots[i].entry
			if e == nil {
				continue
			}
			c, tot, _, _, _ := e.totals()
			if first || c < victimCalls || (c == victimCalls && (tot < victimTotal || (tot == victimTotal && e.key.queryID < victim.key.queryID))) {
				first = false
				victim = e
				victimCalls = c
				victimTotal = tot
			}
		}
	}

	nextCount := curCount + 1
	if evict {
		nextCount = curCount
	}
	nextTable := &stmtStatsTable{
		slots: make([]stmtStatsSlot, pgNextPow2(nextCount*2)),
	}
	if cur != nil {
		for i := range cur.slots {
			s := cur.slots[i]
			if s.entry == nil || (evict && s.entry == victim) {
				continue
			}
			nextTable.insert(s.hash, s.entry)
		}
	}

	entry := &stmtStatsEntry{
		key:   key,
		query: truncateUTF8Bytes(norm, maxStatementStatQueryBytes),
	}
	entry.minNanos.Store(math.MaxUint64)
	entry.recordShard(shardIdx, dur, rows)
	nextTable.insert(h, entry)
	r.table.Store(nextTable)
	return nextTable, entry
}

func (r *stmtStatsRegistry) reset() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.table.Store(&stmtStatsTable{})
	for i := range r.rawCache {
		r.rawCache[i].Store(nil)
	}
	r.mu.Unlock()
}

func (r *stmtStatsRegistry) snapshot() []stmtStatsSnapshot {
	if r == nil {
		return nil
	}
	tbl := r.table.Load()
	if tbl == nil || tbl.count == 0 {
		return nil
	}
	out := make([]stmtStatsSnapshot, 0, tbl.count)
	for i := range tbl.slots {
		e := tbl.slots[i].entry
		if e == nil {
			continue
		}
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

type sqlNormSink struct {
	buf        []byte
	collect    bool
	maxCollect int
	h          uint64
	count      int
	trimH      uint64
	trimCount  int
}

func (s *sqlNormSink) writeByte(b byte) {
	if s.collect && (s.maxCollect <= 0 || len(s.buf) < s.maxCollect) {
		s.buf = append(s.buf, b)
	}
	s.h ^= uint64(b)
	s.h *= fnvPrime64
	s.count++
	if b != ';' && b != ' ' {
		s.trimH = s.h
		s.trimCount = s.count
	}
}

func (s *sqlNormSink) writePlaceholder() {
	s.writeByte('$')
	s.writeByte('?')
}

func (s *sqlNormSink) writeString(str string) {
	for i := 0; i < len(str); i++ {
		s.writeByte(str[i])
	}
}

// hashNormalizedSQL computes the pg_stat_statements FNV-1a queryID in a single
// streaming pass with zero allocations regardless of SQL length. It produces
// the exact same queryID as normalizeSQLForStats.
func hashNormalizedSQL(raw string) (int64, bool) {
	sink := sqlNormSink{h: fnvOffset64}
	sink.scan(raw)
	if sink.trimCount == 0 {
		return 0, false
	}
	id := int64(sink.trimH)
	if id == 0 {
		id = 1
	}
	return id, true
}

// normalizeSQLForStats normalizes SQL text for pg_stat_statements fingerprinting:
//   - strips line (-- ...) and nested block (/* ... */) comments
//   - collapses runs of whitespace to a single ASCII space
//   - replaces single-quoted strings, E'...' strings, dollar-quoted strings,
//     and standalone numeric literals with "$?"
//   - preserves double-quoted identifiers and positional parameters ($1, $2, ?)
//   - trims leading/trailing whitespace and trailing semicolons
//
// It appends into dst and returns a non-zero 64-bit FNV-1a queryID.
func normalizeSQLForStats(dst []byte, raw string) (int64, []byte) {
	return normalizeSQLForStatsCapped(dst, raw, 0)
}

func normalizeSQLForStatsCapped(dst []byte, raw string, maxCollect int) (int64, []byte) {
	baseLen := len(dst)
	sink := sqlNormSink{
		buf:        dst,
		collect:    true,
		maxCollect: maxCollect,
		h:          fnvOffset64,
	}
	sink.scan(raw)
	if sink.trimCount == 0 {
		return 0, sink.buf[:baseLen]
	}
	if maxLen := baseLen + sink.trimCount; maxLen < len(sink.buf) {
		sink.buf = sink.buf[:maxLen]
	}
	id := int64(sink.trimH)
	if id == 0 {
		id = 1
	}
	return id, sink.buf
}

func (sink *sqlNormSink) scan(raw string) {
	n := len(raw)
	i := 0
	pendingSpace := false
	prevWasIdent := false

	emitSpace := func() {
		if sink.count > 0 {
			pendingSpace = true
		}
		prevWasIdent = false
	}
	flushSpace := func() {
		if pendingSpace && sink.count > 0 {
			sink.writeByte(' ')
			pendingSpace = false
		}
	}

	for i < n {
		c := raw[i]

		// Whitespace
		if isSQLSpace(c) {
			emitSpace()
			i++
			continue
		}

		// Line comment: -- ...\n
		if c == '-' && i+1 < n && raw[i+1] == '-' {
			emitSpace()
			i += 2
			for i < n && raw[i] != '\n' {
				i++
			}
			continue
		}

		// Block comment (supports PostgreSQL nesting): /* ... */
		if c == '/' && i+1 < n && raw[i+1] == '*' {
			emitSpace()
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if raw[i] == '/' && i+1 < n && raw[i+1] == '*' {
					depth++
					i += 2
				} else if raw[i] == '*' && i+1 < n && raw[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			continue
		}

		// Escaped string literal: E'...' or e'...'
		if (c == 'E' || c == 'e') && !prevWasIdent && i+1 < n && raw[i+1] == '\'' {
			flushSpace()
			sink.writePlaceholder()
			i += 2
			for i < n {
				if raw[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if raw[i] == '\'' {
					i++
					if i < n && raw[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			prevWasIdent = false
			continue
		}

		// Single-quoted string literal: '...'
		if c == '\'' {
			flushSpace()
			sink.writePlaceholder()
			i++
			for i < n {
				if raw[i] == '\'' {
					i++
					if i < n && raw[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			prevWasIdent = false
			continue
		}

		// Double-quoted identifier: "..."
		if c == '"' {
			flushSpace()
			start := i
			i++
			for i < n {
				if raw[i] == '"' {
					i++
					if i < n && raw[i] == '"' {
						i++
						continue
					}
					break
				}
				i++
			}
			sink.writeString(raw[start:i])
			prevWasIdent = true
			continue
		}

		// Dollar-quoted string ($tag$...$tag$) or positional parameter ($1)
		if c == '$' {
			if endTag, ok := matchDollarQuoteTag(raw, i); ok {
				tag := raw[i:endTag]
				flushSpace()
				sink.writePlaceholder()
				i = endTag
				for i < n {
					if raw[i] == '$' && i+len(tag) <= n && raw[i:i+len(tag)] == tag {
						i += len(tag)
						break
					}
					i++
				}
				prevWasIdent = false
				continue
			}
			flushSpace()
			sink.writeByte('$')
			i++
			for i < n && raw[i] >= '0' && raw[i] <= '9' {
				sink.writeByte(raw[i])
				i++
			}
			prevWasIdent = true
			continue
		}

		// Standalone numeric literal (not part of an identifier such as col1).
		if !prevWasIdent && ((c >= '0' && c <= '9') || (c == '.' && i+1 < n && raw[i+1] >= '0' && raw[i+1] <= '9')) {
			flushSpace()
			sink.writePlaceholder()
			i = skipSQLNumber(raw, i)
			prevWasIdent = false
			continue
		}

		// Identifier or keyword character
		if isIdentChar(c) {
			flushSpace()
			sink.writeByte(c)
			i++
			prevWasIdent = true
			continue
		}

		// Punctuation / operator
		flushSpace()
		sink.writeByte(c)
		i++
		prevWasIdent = false
	}
}

func isIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c >= 0x80
}

func matchDollarQuoteTag(s string, pos int) (int, bool) {
	n := len(s)
	if pos >= n || s[pos] != '$' {
		return 0, false
	}
	if pos+1 < n && s[pos+1] == '$' {
		return pos + 2, true
	}
	j := pos + 1
	if j >= n || !((s[j] >= 'a' && s[j] <= 'z') || (s[j] >= 'A' && s[j] <= 'Z') || s[j] == '_') {
		return 0, false
	}
	j++
	for j < n && isIdentChar(s[j]) {
		j++
	}
	if j < n && s[j] == '$' {
		return j + 1, true
	}
	return 0, false
}

func skipSQLNumber(s string, i int) int {
	n := len(s)
	// Hexadecimal literal 0x...
	if i+1 < n && s[i] == '0' && (s[i+1] == 'x' || s[i+1] == 'X') {
		i += 2
		for i < n && ((s[i] >= '0' && s[i] <= '9') || (s[i] >= 'a' && s[i] <= 'f') || (s[i] >= 'A' && s[i] <= 'F') || s[i] == '_') {
			i++
		}
		return i
	}
	for i < n && ((s[i] >= '0' && s[i] <= '9') || s[i] == '_') {
		i++
	}
	if i < n && s[i] == '.' {
		i++
		for i < n && ((s[i] >= '0' && s[i] <= '9') || s[i] == '_') {
			i++
		}
	}
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		j := i + 1
		if j < n && (s[j] == '+' || s[j] == '-') {
			j++
		}
		if j < n && s[j] >= '0' && s[j] <= '9' {
			i = j + 1
			for i < n && ((s[i] >= '0' && s[i] <= '9') || s[i] == '_') {
				i++
			}
		}
	}
	return i
}

func truncateUTF8Bytes(b []byte, maxBytes int) string {
	if len(b) <= maxBytes {
		return string(b)
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(b[end]) {
		end--
	}
	return string(b[:end])
}
