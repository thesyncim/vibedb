package requestledger

import (
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultLedgerMaxEntries is the default maximum number of retained entries
	// across all shards of a Ledger.
	DefaultLedgerMaxEntries = 65536

	// DefaultLedgerMaxBytes is the default maximum accounted memory retained
	// across all shards of a Ledger (64 MiB).
	DefaultLedgerMaxBytes int64 = 64 << 20

	// DefaultLedgerInFlightTTL bounds how long an abandoned in-flight request
	// may remain pinned before deterministic expiration.
	DefaultLedgerInFlightTTL = 30 * time.Second

	// DefaultLedgerCompletedTTL bounds how long a completed terminal result is
	// retained before becoming eligible for time-based expiration.
	DefaultLedgerCompletedTTL = 5 * time.Minute

	// DefaultLedgerMaxEvictSteps bounds inline per-admission eviction work so
	// hot admissions never stall behind a stop-the-world sweep.
	DefaultLedgerMaxEvictSteps = 16

	// LedgerEntryOverheadBytes is the fixed memory overhead accounted per
	// resident entry in addition to its cached result payload bytes.
	LedgerEntryOverheadBytes int64 = 192

	ledgerShardCount = 64
	ledgerCacheLine  = 128

	// Cap retained per-slot result buffer capacity on Ack/delete so a single
	// unusually large payload never stays pinned inside a recycled slab slot.
	ledgerMaxRetainedResultCap = 4096
	ledgerQuotaBatchEntries    = 64
	ledgerQuotaBatchBytes      = ledgerQuotaBatchEntries * LedgerEntryOverheadBytes
)

var (
	// ErrLedgerFull is returned when admitting or committing an entry would
	// exceed MaxEntries or MaxBytes and all remaining capacity is pinned by
	// live, non-expired in-flight requests.
	ErrLedgerFull = errors.New("request ledger capacity exceeded by live in-flight requests")

	// ErrRequestDigestConflict is returned when an existing active or retained
	// request identity is reused with a different RequestDigest.
	ErrRequestDigestConflict = errors.New("request ledger key reused with conflicting request digest")
)

// EntryStatus describes the lifecycle state of an entry in Ledger.
type EntryStatus uint8

const (
	EntryNotFound EntryStatus = iota
	EntryInFlight
	EntryCommitted
	EntryAborted
	EntryAcked
	EntryRetiredByHighwater
)

// LedgerConfig configures a memory-bounded, sharded in-memory request ledger.
type LedgerConfig struct {
	MaxEntries    int
	MaxBytes      int64
	InFlightTTL   time.Duration
	CompletedTTL  time.Duration
	MaxEvictSteps int
}

// EntrySnapshot is a value copy of an entry's metadata (excluding result bytes)
// returned on lookups and duplicate checks without heap allocation.
type EntrySnapshot struct {
	KeyDigest     Digest
	RequestDigest Digest
	Status        EntryStatus
	Outcome       Outcome
	AffectedRows  int64
	ResultBytes   int
	ExpiresAt     int64
}

// BeginResult describes the atomic outcome of Ledger.Begin or Ledger.BeginInto.
type BeginResult struct {
	Snapshot EntrySnapshot
	// Duplicate is true when an existing non-expired entry or issuer highwater
	// satisfied the request instead of admitting a new in-flight execution.
	Duplicate bool
	// Done is closed when an existing EntryInFlight completes or aborts.
	// It is only populated when Duplicate is true and Snapshot.Status == EntryInFlight.
	Done <-chan struct{}
}

// LedgerStats is a lock-free observability snapshot of Ledger retention and activity.
type LedgerStats struct {
	Entries     int64
	Bytes       int64
	InFlight    int64
	Committed   int64
	Acked       int64
	Hits        uint64
	Evictions   uint64
	Expirations uint64
	Aborts      uint64
	Rejections  uint64
}

type ledgerEntry struct {
	keyDigest     Digest
	requestDigest Digest
	status        EntryStatus
	outcome       Outcome
	affectedRows  int64
	result        []byte
	bytes         int64
	expiresAt     int64
	done          chan struct{}

	// Intrusive doubly-linked list links (1-based slab index; 0 means nil).
	prevPlusOne int32
	nextPlusOne int32
	slot        int32
}

type ledgerList struct {
	headPlusOne int32
	tailPlusOne int32
}

func (l *ledgerList) pushBack(slab []ledgerEntry, e *ledgerEntry) {
	idx := e.slot + 1
	e.prevPlusOne = l.tailPlusOne
	e.nextPlusOne = 0
	if l.tailPlusOne != 0 {
		slab[l.tailPlusOne-1].nextPlusOne = idx
	} else {
		l.headPlusOne = idx
	}
	l.tailPlusOne = idx
}

func (l *ledgerList) remove(slab []ledgerEntry, e *ledgerEntry) {
	idx := e.slot + 1
	if e.prevPlusOne != 0 {
		slab[e.prevPlusOne-1].nextPlusOne = e.nextPlusOne
	} else if l.headPlusOne == idx {
		l.headPlusOne = e.nextPlusOne
	}
	if e.nextPlusOne != 0 {
		slab[e.nextPlusOne-1].prevPlusOne = e.prevPlusOne
	} else if l.tailPlusOne == idx {
		l.tailPlusOne = e.prevPlusOne
	}
	e.prevPlusOne = 0
	e.nextPlusOne = 0
}

type ledgerShard struct {
	mu         sync.Mutex
	slab       []ledgerEntry
	index      []int32 // 0 = empty, >0 = 1-based slab index; backward-shift delete
	indexLen   int
	freeHead   int32 // 0 = empty, >0 = 1-based slab index
	inFlight   ledgerList
	acked      ledgerList
	completed  ledgerList
	highwaters map[Digest]uint64
	quotaE     int64
	quotaB     int64

	// Single-writer counters updated under mu via Store(Load()+delta) so Stats
	// stays lock-free and hot paths avoid atomic RMW instructions and cross-core
	// cache-line bouncing.
	entries        atomic.Int64
	bytes          atomic.Int64
	inFlightCount  atomic.Int64
	committedCount atomic.Int64
	ackedCount     atomic.Int64
	hits           atomic.Uint64
	evictions      atomic.Uint64
	expirations    atomic.Uint64
	aborts         atomic.Uint64
	rejections     atomic.Uint64

	_ [ledgerCacheLine]byte
}

func addShardInt64(c *atomic.Int64, delta int64) {
	c.Store(c.Load() + delta)
}

func addShardUint64(c *atomic.Uint64, delta uint64) {
	c.Store(c.Load() + delta)
}

func digestHash(d Digest) uint64 {
	return binary.LittleEndian.Uint64(d[0:8])*0x9e3779b97f4a7c15 ^ binary.LittleEndian.Uint64(d[8:16])
}

func (s *ledgerShard) find(key Digest) *ledgerEntry {
	if len(s.index) == 0 {
		return nil
	}
	mask := uint64(len(s.index) - 1)
	pos := digestHash(key) & mask
	for {
		v := s.index[pos]
		if v == 0 {
			return nil
		}
		e := &s.slab[v-1]
		if e.keyDigest == key {
			return e
		}
		pos = (pos + 1) & mask
	}
}

func (s *ledgerShard) growIndex() {
	newCap := len(s.index) * 2
	if newCap == 0 {
		newCap = 16
	}
	newIdx := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for _, v := range s.index {
		if v == 0 {
			continue
		}
		pos := digestHash(s.slab[v-1].keyDigest) & mask
		for newIdx[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newIdx[pos] = v
	}
	s.index = newIdx
}

func (s *ledgerShard) indexInsert(e *ledgerEntry) {
	if (s.indexLen+1)*10 > len(s.index)*7 {
		s.growIndex()
	}
	mask := uint64(len(s.index) - 1)
	pos := digestHash(e.keyDigest) & mask
	for s.index[pos] != 0 {
		pos = (pos + 1) & mask
	}
	s.index[pos] = e.slot + 1
	s.indexLen++
}

func (s *ledgerShard) indexDelete(key Digest) {
	if len(s.index) == 0 {
		return
	}
	mask := uint64(len(s.index) - 1)
	pos := digestHash(key) & mask
	for {
		v := s.index[pos]
		if v == 0 {
			return
		}
		if s.slab[v-1].keyDigest == key {
			break
		}
		pos = (pos + 1) & mask
	}
	// Backward-shift deletion avoids tombstones permanently.
	empty := pos
	for {
		pos = (pos + 1) & mask
		v := s.index[pos]
		if v == 0 {
			s.index[empty] = 0
			s.indexLen--
			return
		}
		home := digestHash(s.slab[v-1].keyDigest) & mask
		if (empty < pos && (home <= empty || home > pos)) ||
			(empty > pos && (home <= empty && home > pos)) {
			s.index[empty] = v
			empty = pos
		}
	}
}

func (s *ledgerShard) allocEntry() *ledgerEntry {
	if s.freeHead != 0 {
		idx := s.freeHead - 1
		e := &s.slab[idx]
		s.freeHead = e.nextPlusOne
		e.nextPlusOne = 0
		e.prevPlusOne = 0
		e.slot = idx
		return e
	}
	idx := int32(len(s.slab))
	s.slab = append(s.slab, ledgerEntry{slot: idx})
	return &s.slab[idx]
}

func (s *ledgerShard) freeEntry(e *ledgerEntry) {
	if cap(e.result) > ledgerMaxRetainedResultCap {
		e.result = nil
	} else if e.result != nil {
		e.result = e.result[:0]
	}
	e.keyDigest = Digest{}
	e.requestDigest = Digest{}
	e.status = EntryNotFound
	e.outcome = 0
	e.affectedRows = 0
	e.bytes = 0
	e.expiresAt = 0
	e.done = nil
	e.prevPlusOne = 0
	e.nextPlusOne = s.freeHead
	s.freeHead = e.slot + 1
}

// Ledger is a 64-way cache-line-sharded, strictly memory-bounded in-memory
// idempotency ledger supporting fast duplicate detection, concurrent replay,
// deterministic in-flight TTL expiration, O(1) incremental eviction without
// stop-the-world locks, issuer-highwater anti-resurrection, and zero-leak
// cleanup on canceled or aborted requests.
type Ledger struct {
	maxEntries    int64
	maxBytes      int64
	inFlightTTL   int64
	completedTTL  int64
	maxEvictSteps int

	_ [ledgerCacheLine]byte

	// Global reserved quota pools. Steady-state shard operations satisfy
	// capacity locally from shard.quotaE/quotaB with zero global atomics.
	reservedEntries atomic.Int64
	reservedBytes   atomic.Int64

	_ [ledgerCacheLine]byte

	// Rare off-shard counters (invalid-argument rejections, highwater hits).
	globalHits       atomic.Uint64
	globalRejections atomic.Uint64

	_ [ledgerCacheLine]byte

	shards [ledgerShardCount]ledgerShard
}

// NewLedger constructs a strictly bounded sharded Ledger.
func NewLedger(cfg LedgerConfig) *Ledger {
	if cfg.MaxEntries <= 0 {
		cfg.MaxEntries = DefaultLedgerMaxEntries
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = DefaultLedgerMaxBytes
	}
	if cfg.InFlightTTL <= 0 {
		cfg.InFlightTTL = DefaultLedgerInFlightTTL
	}
	if cfg.CompletedTTL <= 0 {
		cfg.CompletedTTL = DefaultLedgerCompletedTTL
	}
	if cfg.MaxEvictSteps <= 0 {
		cfg.MaxEvictSteps = DefaultLedgerMaxEvictSteps
	}
	return &Ledger{
		maxEntries:    int64(cfg.MaxEntries),
		maxBytes:      cfg.MaxBytes,
		inFlightTTL:   int64(cfg.InFlightTTL),
		completedTTL:  int64(cfg.CompletedTTL),
		maxEvictSteps: cfg.MaxEvictSteps,
	}
}

func ledgerShardIndex(digest Digest) uint32 {
	return uint32(digest[0]) & (ledgerShardCount - 1)
}

func (l *Ledger) Stats() LedgerStats {
	stats := LedgerStats{
		Hits:       l.globalHits.Load(),
		Rejections: l.globalRejections.Load(),
	}
	for i := range l.shards {
		s := &l.shards[i]
		stats.Entries += s.entries.Load()
		stats.Bytes += s.bytes.Load()
		stats.InFlight += s.inFlightCount.Load()
		stats.Committed += s.committedCount.Load()
		stats.Acked += s.ackedCount.Load()
		stats.Hits += s.hits.Load()
		stats.Evictions += s.evictions.Load()
		stats.Expirations += s.expirations.Load()
		stats.Aborts += s.aborts.Load()
		stats.Rejections += s.rejections.Load()
	}
	return stats
}

// AdvanceHighwater monotonically raises the retired sequence watermark for an
// issuer lane. Any subsequent BeginKey or LookupKey for that lane at or below
// sequence immediately returns EntryRetiredByHighwater without retaining a
// per-request entry.
func (l *Ledger) AdvanceHighwater(identity IssuerIdentity, sequence uint64) error {
	if !identity.Valid() || sequence == 0 {
		return ErrInvalidKey
	}
	issuerDigest, err := IssuerDigest(identity)
	if err != nil {
		return err
	}
	shard := &l.shards[ledgerShardIndex(issuerDigest)]
	shard.mu.Lock()
	if shard.highwaters == nil {
		shard.highwaters = make(map[Digest]uint64)
	}
	if sequence > shard.highwaters[issuerDigest] {
		shard.highwaters[issuerDigest] = sequence
	}
	shard.mu.Unlock()
	return nil
}

func (l *Ledger) isCoveredByHighwater(key RequestKey) (bool, error) {
	if key.IssuerEpoch == 0 {
		return false, nil
	}
	identity, err := IssuerIdentityFor(key)
	if err != nil {
		return false, err
	}
	issuerDigest, err := IssuerDigest(identity)
	if err != nil {
		return false, err
	}
	shard := &l.shards[ledgerShardIndex(issuerDigest)]
	shard.mu.Lock()
	hw := shard.highwaters[issuerDigest]
	shard.mu.Unlock()
	return key.IssuerSequence <= hw, nil
}

// LookupInto checks keyDigest at nowUnixNano and copies any cached result bytes
// into dst[:0], enabling zero-allocation hot duplicate checks when dst has
// sufficient capacity.
func (l *Ledger) LookupInto(dst []byte, keyDigest Digest, nowUnixNano int64) (EntrySnapshot, []byte, bool) {
	if !nonzeroDigest(keyDigest) {
		return EntrySnapshot{}, dst[:0], false
	}
	shard := &l.shards[ledgerShardIndex(keyDigest)]
	shard.mu.Lock()
	entry := shard.find(keyDigest)
	if entry == nil {
		shard.mu.Unlock()
		return EntrySnapshot{}, dst[:0], false
	}
	if entry.expiresAt > 0 && nowUnixNano >= entry.expiresAt {
		l.deleteEntryLocked(shard, entry, true)
		shard.mu.Unlock()
		return EntrySnapshot{}, dst[:0], false
	}
	snap := entry.snapshot()
	out := dst[:0]
	if len(entry.result) > 0 {
		out = append(out, entry.result...)
	}
	if entry.status == EntryCommitted || entry.status == EntryAborted {
		shard.completed.remove(shard.slab, entry)
		shard.completed.pushBack(shard.slab, entry)
	}
	addShardUint64(&shard.hits, 1)
	shard.mu.Unlock()
	return snap, out, true
}

// LookupView inspects keyDigest at nowUnixNano and invokes fn with a direct
// read-only view of the cached result slice while holding only the key's shard
// lock, performing zero allocations and zero payload copies. fn must not retain
// the slice or call back into Ledger.
func (l *Ledger) LookupView(keyDigest Digest, nowUnixNano int64, fn func(EntrySnapshot, []byte)) bool {
	if !nonzeroDigest(keyDigest) {
		return false
	}
	shard := &l.shards[ledgerShardIndex(keyDigest)]
	shard.mu.Lock()
	entry := shard.find(keyDigest)
	if entry == nil {
		shard.mu.Unlock()
		return false
	}
	if entry.expiresAt > 0 && nowUnixNano >= entry.expiresAt {
		l.deleteEntryLocked(shard, entry, true)
		shard.mu.Unlock()
		return false
	}
	snap := entry.snapshot()
	if entry.status == EntryCommitted || entry.status == EntryAborted {
		shard.completed.remove(shard.slab, entry)
		shard.completed.pushBack(shard.slab, entry)
	}
	addShardUint64(&shard.hits, 1)
	if fn != nil {
		fn(snap, entry.result)
	}
	shard.mu.Unlock()
	return true
}

// LookupKey checks a full RequestKey (including issuer-highwater anti-resurrection)
// and copies any cached result into dst[:0].
func (l *Ledger) LookupKey(dst []byte, key RequestKey, nowUnixNano int64) (EntrySnapshot, []byte, bool, error) {
	if !key.Valid() {
		return EntrySnapshot{}, dst[:0], false, ErrInvalidKey
	}
	covered, err := l.isCoveredByHighwater(key)
	if err != nil {
		return EntrySnapshot{}, dst[:0], false, err
	}
	keyDigest, err := KeyDigest(key)
	if err != nil {
		return EntrySnapshot{}, dst[:0], false, err
	}
	if covered {
		l.globalHits.Add(1)
		return EntrySnapshot{
			KeyDigest: keyDigest,
			Status:    EntryRetiredByHighwater,
		}, dst[:0], true, nil
	}
	snap, out, ok := l.LookupInto(dst, keyDigest, nowUnixNano)
	return snap, out, ok, nil
}

// BeginKey admits a new request or replays an existing entry for key.
func (l *Ledger) BeginKey(dst []byte, key RequestKey, requestDigest Digest, nowUnixNano int64) (BeginResult, []byte, error) {
	if !key.Valid() {
		return BeginResult{}, dst[:0], ErrInvalidKey
	}
	covered, err := l.isCoveredByHighwater(key)
	if err != nil {
		return BeginResult{}, dst[:0], err
	}
	keyDigest, err := KeyDigest(key)
	if err != nil {
		return BeginResult{}, dst[:0], err
	}
	if covered {
		l.globalHits.Add(1)
		return BeginResult{
			Snapshot: EntrySnapshot{
				KeyDigest:     keyDigest,
				RequestDigest: requestDigest,
				Status:        EntryRetiredByHighwater,
			},
			Duplicate: true,
		}, dst[:0], nil
	}
	return l.BeginInto(dst, keyDigest, requestDigest, nowUnixNano)
}

// Begin admits keyDigest as EntryInFlight or returns an existing duplicate entry.
func (l *Ledger) Begin(keyDigest, requestDigest Digest, nowUnixNano int64) (BeginResult, []byte, error) {
	return l.BeginInto(nil, keyDigest, requestDigest, nowUnixNano)
}

// BeginInto admits keyDigest as EntryInFlight or replays any existing entry
// into dst[:0] without unnecessary allocations on the hot duplicate path.
func (l *Ledger) BeginInto(dst []byte, keyDigest, requestDigest Digest, nowUnixNano int64) (BeginResult, []byte, error) {
	if !nonzeroDigest(keyDigest) || !nonzeroDigest(requestDigest) {
		return BeginResult{}, dst[:0], ErrInvalidKey
	}
	if LedgerEntryOverheadBytes > l.maxBytes || l.maxEntries < 1 {
		l.globalRejections.Add(1)
		return BeginResult{}, dst[:0], ErrLedgerFull
	}

	shardIdx := ledgerShardIndex(keyDigest)
	shard := &l.shards[shardIdx]

	shard.mu.Lock()
	if res, out, hit, err := l.checkExistingForBeginLocked(shard, dst, keyDigest, requestDigest, nowUnixNano); hit || err != nil {
		shard.mu.Unlock()
		return res, out, err
	}

	// Fast path: satisfy capacity from this shard's local quota pool (0 global atomics),
	// borrowing a batch only on growth or cold start.
	reserved := l.tryReserveShardLocked(shard, 1, LedgerEntryOverheadBytes)
	if !reserved {
		// Reclaim expired and oldest evictable entries from this shard first.
		l.evictFromShardLocked(shard, nowUnixNano, 1, LedgerEntryOverheadBytes, l.maxEvictSteps)
		reserved = l.tryReserveShardLocked(shard, 1, LedgerEntryOverheadBytes)
	}
	if reserved {
		entry := l.insertInFlightLocked(shard, keyDigest, requestDigest, nowUnixNano)
		snap := entry.snapshot()
		shard.mu.Unlock()
		return BeginResult{Snapshot: snap, Duplicate: false}, dst[:0], nil
	}
	shard.mu.Unlock()

	// Slow path: reclaim unused quota and evict neighboring shards one at a time.
	if !l.evictAcrossShardsAndReserve(shardIdx, nowUnixNano, 1, LedgerEntryOverheadBytes) {
		l.globalRejections.Add(1)
		return BeginResult{}, dst[:0], ErrLedgerFull
	}

	// Re-acquire target shard lock and verify no concurrent admission raced us.
	shard.mu.Lock()
	shard.quotaE += 1
	shard.quotaB += LedgerEntryOverheadBytes
	if res, out, hit, err := l.checkExistingForBeginLocked(shard, dst, keyDigest, requestDigest, nowUnixNano); hit || err != nil {
		shard.mu.Unlock()
		return res, out, err
	}
	entry := l.insertInFlightLocked(shard, keyDigest, requestDigest, nowUnixNano)
	snap := entry.snapshot()
	shard.mu.Unlock()
	return BeginResult{Snapshot: snap, Duplicate: false}, dst[:0], nil
}

// Commit transitions an active EntryInFlight to EntryCommitted or EntryAborted,
// caching result bytes strictly within MaxBytes and waking any waiting duplicate callers.
func (l *Ledger) Commit(
	keyDigest, requestDigest Digest,
	outcome Outcome,
	affectedRows int64,
	result []byte,
	nowUnixNano int64,
) error {
	if !nonzeroDigest(keyDigest) || !nonzeroDigest(requestDigest) || !outcome.Valid() {
		return ErrInvalidState
	}
	addBytes := int64(len(result))
	if LedgerEntryOverheadBytes+addBytes > l.maxBytes {
		// Result alone exceeds the entire ledger byte budget; clean up the
		// in-flight entry so it never leaks.
		l.Abort(keyDigest, requestDigest)
		l.globalRejections.Add(1)
		return ErrTooLarge
	}

	shardIdx := ledgerShardIndex(keyDigest)
	shard := &l.shards[shardIdx]

	shard.mu.Lock()
	entry := shard.find(keyDigest)
	if entry == nil || entry.status != EntryInFlight {
		shard.mu.Unlock()
		return ErrInvalidState
	}
	if entry.requestDigest != requestDigest {
		shard.mu.Unlock()
		return ErrRequestDigestConflict
	}

	reserved := addBytes == 0 || l.tryReserveShardLocked(shard, 0, addBytes)
	if !reserved {
		l.evictFromShardLocked(shard, nowUnixNano, 0, addBytes, l.maxEvictSteps)
		reserved = l.tryReserveShardLocked(shard, 0, addBytes)
	}
	if reserved {
		l.finishCommitLocked(shard, entry, outcome, affectedRows, result, nowUnixNano)
		shard.mu.Unlock()
		return nil
	}
	shard.mu.Unlock()

	if !l.evictAcrossShardsAndReserve(shardIdx, nowUnixNano, 0, addBytes) {
		l.globalRejections.Add(1)
		return ErrLedgerFull
	}

	shard.mu.Lock()
	shard.quotaB += addBytes
	entry = shard.find(keyDigest)
	if entry == nil || entry.status != EntryInFlight || entry.requestDigest != requestDigest {
		shard.mu.Unlock()
		return ErrInvalidState
	}
	l.finishCommitLocked(shard, entry, outcome, affectedRows, result, nowUnixNano)
	shard.mu.Unlock()
	return nil
}

// Abort immediately removes a canceled or failed in-flight request, releasing
// 100% of its accounted bytes and entry slot and waking any duplicate waiters.
func (l *Ledger) Abort(keyDigest, requestDigest Digest) bool {
	if !nonzeroDigest(keyDigest) || !nonzeroDigest(requestDigest) {
		return false
	}
	shard := &l.shards[ledgerShardIndex(keyDigest)]
	shard.mu.Lock()
	entry := shard.find(keyDigest)
	if entry == nil || entry.status != EntryInFlight || entry.requestDigest != requestDigest {
		shard.mu.Unlock()
		return false
	}
	l.deleteEntryLocked(shard, entry, false)
	addShardUint64(&shard.aborts, 1)
	shard.mu.Unlock()
	return true
}

// Ack marks a completed entry as acknowledged, immediately freeing its cached
// result payload bytes while retaining a compact tombstone until expiry or LRU eviction.
func (l *Ledger) Ack(keyDigest Digest, nowUnixNano int64) bool {
	if !nonzeroDigest(keyDigest) {
		return false
	}
	shard := &l.shards[ledgerShardIndex(keyDigest)]
	shard.mu.Lock()
	entry := shard.find(keyDigest)
	if entry == nil || (entry.status != EntryCommitted && entry.status != EntryAborted) {
		shard.mu.Unlock()
		return false
	}
	freed := int64(len(entry.result))
	if cap(entry.result) > ledgerMaxRetainedResultCap {
		entry.result = nil
	} else if entry.result != nil {
		entry.result = entry.result[:0]
	}
	entry.bytes -= freed
	entry.status = EntryAcked
	if nowUnixNano > 0 && l.completedTTL > 0 {
		entry.expiresAt = addInt64Sat(nowUnixNano, l.completedTTL)
	}
	shard.completed.remove(shard.slab, entry)
	shard.acked.pushBack(shard.slab, entry)
	if freed > 0 {
		addShardInt64(&shard.bytes, -freed)
	}
	addShardInt64(&shard.committedCount, -1)
	addShardInt64(&shard.ackedCount, 1)
	shard.mu.Unlock()
	return true
}

// EvictExpired performs an incremental, lock-minimal sweep across all shards,
// reclaiming up to maxPerShard expired in-flight, acked, and completed entries
// per shard without holding more than one shard lock at a time.
func (l *Ledger) EvictExpired(nowUnixNano int64, maxPerShard int) int {
	if maxPerShard <= 0 {
		maxPerShard = l.maxEvictSteps
	}
	scanLimit := maxPerShard * 4
	total := 0
	for i := range l.shards {
		shard := &l.shards[i]
		shard.mu.Lock()
		evicted := 0
		for evicted < maxPerShard && shard.inFlight.headPlusOne != 0 {
			head := &shard.slab[shard.inFlight.headPlusOne-1]
			if head.expiresAt <= 0 || nowUnixNano < head.expiresAt {
				break
			}
			l.deleteEntryLocked(shard, head, true)
			evicted++
		}
		for evicted < maxPerShard && shard.acked.headPlusOne != 0 {
			head := &shard.slab[shard.acked.headPlusOne-1]
			if head.expiresAt <= 0 || nowUnixNano < head.expiresAt {
				break
			}
			l.deleteEntryLocked(shard, head, true)
			evicted++
		}
		// completed is LRU-ordered; scan a bounded prefix from head so
		// expired entries behind recently accessed items are still reaped.
		scanned := 0
		for curIdx := shard.completed.headPlusOne; curIdx != 0 && evicted < maxPerShard && scanned < scanLimit; scanned++ {
			cur := &shard.slab[curIdx-1]
			nextIdx := cur.nextPlusOne
			if cur.expiresAt > 0 && nowUnixNano >= cur.expiresAt {
				l.deleteEntryLocked(shard, cur, true)
				evicted++
			}
			curIdx = nextIdx
		}
		shard.mu.Unlock()
		total += evicted
	}
	return total
}

func (e *ledgerEntry) snapshot() EntrySnapshot {
	return EntrySnapshot{
		KeyDigest:     e.keyDigest,
		RequestDigest: e.requestDigest,
		Status:        e.status,
		Outcome:       e.outcome,
		AffectedRows:  e.affectedRows,
		ResultBytes:   len(e.result),
		ExpiresAt:     e.expiresAt,
	}
}

func (l *Ledger) checkExistingForBeginLocked(
	shard *ledgerShard,
	dst []byte,
	keyDigest, requestDigest Digest,
	nowUnixNano int64,
) (BeginResult, []byte, bool, error) {
	entry := shard.find(keyDigest)
	if entry == nil {
		return BeginResult{}, dst[:0], false, nil
	}
	if entry.expiresAt > 0 && nowUnixNano >= entry.expiresAt {
		l.deleteEntryLocked(shard, entry, true)
		return BeginResult{}, dst[:0], false, nil
	}
	if entry.requestDigest != requestDigest {
		return BeginResult{}, dst[:0], false, ErrRequestDigestConflict
	}
	addShardUint64(&shard.hits, 1)
	res := BeginResult{
		Snapshot:  entry.snapshot(),
		Duplicate: true,
	}
	out := dst[:0]
	if entry.status == EntryInFlight {
		if entry.done == nil {
			entry.done = make(chan struct{})
		}
		res.Done = entry.done
		return res, out, true, nil
	}
	if len(entry.result) > 0 {
		out = append(out, entry.result...)
	}
	// Touch LRU for committed/aborted entries.
	if entry.status == EntryCommitted || entry.status == EntryAborted {
		shard.completed.remove(shard.slab, entry)
		shard.completed.pushBack(shard.slab, entry)
	}
	return res, out, true, nil
}

func (l *Ledger) insertInFlightLocked(
	shard *ledgerShard,
	keyDigest, requestDigest Digest,
	nowUnixNano int64,
) *ledgerEntry {
	entry := shard.allocEntry()
	entry.keyDigest = keyDigest
	entry.requestDigest = requestDigest
	entry.status = EntryInFlight
	entry.bytes = LedgerEntryOverheadBytes
	entry.expiresAt = addInt64Sat(nowUnixNano, l.inFlightTTL)
	shard.indexInsert(entry)
	shard.inFlight.pushBack(shard.slab, entry)
	addShardInt64(&shard.entries, 1)
	addShardInt64(&shard.bytes, LedgerEntryOverheadBytes)
	addShardInt64(&shard.inFlightCount, 1)
	return entry
}

func (l *Ledger) finishCommitLocked(
	shard *ledgerShard,
	entry *ledgerEntry,
	outcome Outcome,
	affectedRows int64,
	result []byte,
	nowUnixNano int64,
) {
	shard.inFlight.remove(shard.slab, entry)
	if len(result) > 0 {
		entry.result = append(entry.result[:0], result...)
		n := int64(len(result))
		entry.bytes += n
		addShardInt64(&shard.bytes, n)
	} else {
		entry.result = entry.result[:0]
	}
	entry.outcome = outcome
	entry.affectedRows = affectedRows
	if outcome == OutcomeCommitted {
		entry.status = EntryCommitted
	} else {
		entry.status = EntryAborted
	}
	entry.expiresAt = addInt64Sat(nowUnixNano, l.completedTTL)
	shard.completed.pushBack(shard.slab, entry)
	if entry.done != nil {
		close(entry.done)
		entry.done = nil
	}
	addShardInt64(&shard.inFlightCount, -1)
	addShardInt64(&shard.committedCount, 1)
}

func (l *Ledger) deleteEntryLocked(shard *ledgerShard, entry *ledgerEntry, expired bool) {
	shard.indexDelete(entry.keyDigest)
	switch entry.status {
	case EntryInFlight:
		shard.inFlight.remove(shard.slab, entry)
		addShardInt64(&shard.inFlightCount, -1)
		if entry.done != nil {
			close(entry.done)
			entry.done = nil
		}
	case EntryAcked:
		shard.acked.remove(shard.slab, entry)
		addShardInt64(&shard.ackedCount, -1)
	default:
		shard.completed.remove(shard.slab, entry)
		addShardInt64(&shard.committedCount, -1)
	}
	freed := entry.bytes
	addShardInt64(&shard.entries, -1)
	addShardInt64(&shard.bytes, -freed)
	if expired {
		addShardUint64(&shard.expirations, 1)
	}
	shard.freeEntry(entry)
}

func (l *Ledger) evictFromShardLocked(
	shard *ledgerShard,
	nowUnixNano int64,
	needEntries, needBytes int64,
	maxSteps int,
) (int64, int64) {
	var freedEntries, freedBytes int64
	steps := 0

	// 1. Reclaim expired in-flight entries first (head is oldest).
	for steps < maxSteps && shard.inFlight.headPlusOne != 0 {
		head := &shard.slab[shard.inFlight.headPlusOne-1]
		if head.expiresAt <= 0 || nowUnixNano < head.expiresAt {
			break
		}
		b := head.bytes
		l.deleteEntryLocked(shard, head, true)
		freedEntries++
		freedBytes += b
		steps++
		if freedEntries >= needEntries && freedBytes >= needBytes {
			return freedEntries, freedBytes
		}
	}

	// 2. Reclaim acked tombstones ahead of un-acked completed entries.
	for steps < maxSteps && shard.acked.headPlusOne != 0 {
		head := &shard.slab[shard.acked.headPlusOne-1]
		b := head.bytes
		expired := head.expiresAt > 0 && nowUnixNano >= head.expiresAt
		l.deleteEntryLocked(shard, head, expired)
		if !expired {
			addShardUint64(&shard.evictions, 1)
		}
		freedEntries++
		freedBytes += b
		steps++
		if freedEntries >= needEntries && freedBytes >= needBytes {
			return freedEntries, freedBytes
		}
	}

	// 3. Reclaim oldest LRU completed/aborted entries.
	for steps < maxSteps && shard.completed.headPlusOne != 0 {
		head := &shard.slab[shard.completed.headPlusOne-1]
		b := head.bytes
		expired := head.expiresAt > 0 && nowUnixNano >= head.expiresAt
		l.deleteEntryLocked(shard, head, expired)
		if !expired {
			addShardUint64(&shard.evictions, 1)
		}
		freedEntries++
		freedBytes += b
		steps++
		if freedEntries >= needEntries && freedBytes >= needBytes {
			return freedEntries, freedBytes
		}
	}

	return freedEntries, freedBytes
}

func (l *Ledger) tryReserveShardLocked(shard *ledgerShard, addEntries, addBytes int64) bool {
	curE := shard.entries.Load()
	curB := shard.bytes.Load()
	needE := curE + addEntries - shard.quotaE
	needB := curB + addBytes - shard.quotaB
	if needE <= 0 && needB <= 0 {
		return true
	}
	if needE < 0 {
		needE = 0
	}
	if needB < 0 {
		needB = 0
	}
	// Try borrowing a small batch first so growth amortizes global atomic ops.
	wantE := needE
	if wantE > 0 {
		batchE := max(min(l.maxEntries/ledgerShardCount, ledgerQuotaBatchEntries), needE)
		wantE = batchE
	}
	wantB := needB
	if wantB > 0 {
		batchB := max(min(l.maxBytes/ledgerShardCount, ledgerQuotaBatchBytes), needB)
		wantB = batchB
	}
	if l.tryReserveGlobal(wantE, wantB) {
		shard.quotaE += wantE
		shard.quotaB += wantB
		return true
	}
	if (wantE != needE || wantB != needB) && l.tryReserveGlobal(needE, needB) {
		shard.quotaE += needE
		shard.quotaB += needB
		return true
	}
	return false
}

func (l *Ledger) releaseUnusedQuotaLocked(shard *ledgerShard) {
	if freeE := shard.quotaE - shard.entries.Load(); freeE > 0 {
		shard.quotaE -= freeE
		l.reservedEntries.Add(-freeE)
	}
	if freeB := shard.quotaB - shard.bytes.Load(); freeB > 0 {
		shard.quotaB -= freeB
		l.reservedBytes.Add(-freeB)
	}
}

func (l *Ledger) evictAcrossShardsAndReserve(startShard uint32, nowUnixNano int64, needEntries, needBytes int64) bool {
	stepsPerShard := l.maxEvictSteps
	if est := int(needBytes/LedgerEntryOverheadBytes) + 1; est > stepsPerShard {
		stepsPerShard = min(est, 256)
	}
	// First reclaim any unused reserved quota without evicting live entries,
	// starting with startShard itself so local slack is returned before touching
	// any live idempotency entry.
	for probe := uint32(0); probe < ledgerShardCount; probe++ {
		idx := (startShard + probe) & (ledgerShardCount - 1)
		shard := &l.shards[idx]
		shard.mu.Lock()
		l.releaseUnusedQuotaLocked(shard)
		shard.mu.Unlock()
		if l.tryReserveGlobal(needEntries, needBytes) {
			return true
		}
	}
	// Next evict incrementally across shards, holding at most one shard lock at a time.
	for probe := uint32(0); probe < ledgerShardCount; probe++ {
		idx := (startShard + probe) & (ledgerShardCount - 1)
		shard := &l.shards[idx]
		shard.mu.Lock()
		l.evictFromShardLocked(shard, nowUnixNano, needEntries, needBytes, stepsPerShard)
		l.releaseUnusedQuotaLocked(shard)
		shard.mu.Unlock()
		if l.tryReserveGlobal(needEntries, needBytes) {
			return true
		}
	}
	return false
}

func (l *Ledger) tryReserveGlobal(addEntries, addBytes int64) bool {
	if addEntries > 0 {
		for {
			cur := l.reservedEntries.Load()
			if cur+addEntries > l.maxEntries {
				return false
			}
			if l.reservedEntries.CompareAndSwap(cur, cur+addEntries) {
				break
			}
		}
	}
	if addBytes > 0 {
		for {
			cur := l.reservedBytes.Load()
			if cur+addBytes > l.maxBytes {
				if addEntries > 0 {
					l.reservedEntries.Add(-addEntries)
				}
				return false
			}
			if l.reservedBytes.CompareAndSwap(cur, cur+addBytes) {
				break
			}
		}
	}
	return true
}

func addInt64Sat(base, delta int64) int64 {
	if delta <= 0 {
		return base
	}
	const maxInt64 = int64(^uint64(0) >> 1)
	if base > maxInt64-delta {
		return maxInt64
	}
	return base + delta
}
