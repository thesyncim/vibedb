package distributedtxn

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/cpu"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
)

type mvccKeyState struct {
	chain           hlc.VersionChain[[]byte]
	latestCommitted hlc.Timestamp
	lastReadTS      hlc.Timestamp
	activeIntentTxn uint64
	activeIntentTS  hlc.Timestamp
}

type stagedIntentRef struct {
	key []byte
	ts  hlc.Timestamp
}

type memoryGroupStore struct {
	mu           sync.RWMutex
	keys         *bytemap.Table[*mvccKeyState]
	scanIndex    []scanEntry
	scanKeyArena []byte
	scanID       uint64
	txnIntents   map[uint64][]stagedIntentRef
	refsPool     [][]stagedIntentRef
	absentReadTS hlc.Timestamp
	locks        atomic.Pointer[memRowLockTable]
	valSlab      []byte
}

const (
	memIntentRefsPoolMax = 128
	memIntentRefsCapMax  = 64
)

func (g *memoryGroupStore) acquireRefsLocked(hint int) []stagedIntentRef {
	var refs []stagedIntentRef
	if n := len(g.refsPool); n > 0 {
		refs = g.refsPool[n-1]
		g.refsPool[n-1] = nil
		g.refsPool = g.refsPool[:n-1]
		refs = refs[:0]
	}
	if cap(refs) < hint {
		refs = slices.Grow(refs, hint)
	}
	return refs
}

func (g *memoryGroupStore) releaseRefsLocked(refs []stagedIntentRef) {
	if cap(refs) == 0 || cap(refs) > memIntentRefsCapMax || len(g.refsPool) >= memIntentRefsPoolMax {
		return
	}
	clear(refs)
	g.refsPool = append(g.refsPool, refs[:0])
}

const (
	mvccValSlabBytes    = 64 << 10
	mvccValSlabMaxEntry = 1 << 10
)

func (g *memoryGroupStore) cloneValueLocked(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	if len(src) > mvccValSlabMaxEntry {
		return bytes.Clone(src)
	}
	if len(g.valSlab)+len(src) > cap(g.valSlab) {
		g.valSlab = make([]byte, 0, mvccValSlabBytes)
	}
	start := len(g.valSlab)
	g.valSlab = append(g.valSlab, src...)
	return g.valSlab[start:len(g.valSlab):len(g.valSlab)]
}

// MemoryParticipantStore is a thread-safe multi-group MVCC ParticipantStore
// built on internal/hlc.VersionChain.
type MemoryParticipantStore struct {
	groupsSnap atomic.Pointer[map[uint64]*memoryGroupStore]
	_          cpu.CacheLinePad
	mu         sync.Mutex
	groups     map[uint64]*memoryGroupStore
}

// NewMemoryParticipantStore constructs a new MemoryParticipantStore.
func NewMemoryParticipantStore() *MemoryParticipantStore {
	snap := make(map[uint64]*memoryGroupStore)
	s := &MemoryParticipantStore{
		groups: make(map[uint64]*memoryGroupStore),
	}
	s.groupsSnap.Store(&snap)
	return s
}

func (s *MemoryParticipantStore) getGroup(groupID uint64) *memoryGroupStore {
	m := s.groupsSnap.Load()
	if m == nil {
		return nil
	}
	return (*m)[groupID]
}

func (s *MemoryParticipantStore) getOrCreateGroup(groupID uint64) *memoryGroupStore {
	if g := s.getGroup(groupID); g != nil {
		return g
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if g := s.groups[groupID]; g != nil {
		return g
	}
	g := &memoryGroupStore{
		keys:       bytemap.NewTable[*mvccKeyState](0),
		txnIntents: make(map[uint64][]stagedIntentRef),
	}
	s.groups[groupID] = g
	cp := make(map[uint64]*memoryGroupStore, len(s.groups))
	for k, v := range s.groups {
		cp[k] = v
	}
	s.groupsSnap.Store(&cp)
	return g
}

func (g *memoryGroupStore) getOrCreateKeyLocked(key []byte) *mvccKeyState {
	ks, _ := g.keys.Get(key)
	if ks == nil {
		ks = &mvccKeyState{}
		g.indexKey(key, ks)
	}
	return ks
}

// DirectPut inserts a committed MVCC version directly into groupID at ts.
// Intended for initial state seeding and fault/concurrency testing.
func (s *MemoryParticipantStore) DirectPut(groupID uint64, key, value []byte, ts hlc.Timestamp) {
	g := s.getOrCreateGroup(groupID)
	g.mu.Lock()
	defer g.mu.Unlock()
	ks := g.getOrCreateKeyLocked(key)
	ks.chain.Put(ts, g.cloneValueLocked(value))
	if ks.latestCommitted.Less(ts) {
		ks.latestCommitted = ts
	}
}

// DirectDelete inserts a committed MVCC tombstone directly into groupID at ts.
func (s *MemoryParticipantStore) DirectDelete(groupID uint64, key []byte, ts hlc.Timestamp) {
	g := s.getOrCreateGroup(groupID)
	g.mu.Lock()
	defer g.mu.Unlock()
	ks := g.getOrCreateKeyLocked(key)
	ks.chain.Delete(ts)
	if ks.latestCommitted.Less(ts) {
		ks.latestCommitted = ts
	}
}

// GC prunes shadowed committed versions at or before safeTS in groupID and
// reclaims empty key-state entries whose versions and tombstones have been
// fully collected (propagating lastReadTS into absentReadTS first so
// timestamp-cache guarantees remain intact).
func (s *MemoryParticipantStore) GC(groupID uint64, safeTS hlc.Timestamp) int {
	g := s.getGroup(groupID)
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	pruned := 0
	live := g.scanIndex[:0]
	writeOff := uint32(0)
	for _, e := range g.scanIndex {
		k := g.scanKeyArena[e.keyOff : e.keyOff+e.keyLen]
		ks, ok := g.keys.Get(k)
		if !ok || ks == nil {
			continue
		}
		pruned += ks.chain.GC(safeTS)
		if ks.chain.Len() == 0 && ks.activeIntentTxn == 0 &&
			ks.latestCommitted.LessEq(safeTS) && ks.lastReadTS.LessEq(safeTS) {
			if g.absentReadTS.Less(ks.lastReadTS) {
				g.absentReadTS = ks.lastReadTS
			}
			g.keys.Delete(k)
			continue
		}
		if e.keyOff != writeOff {
			copy(g.scanKeyArena[writeOff:], k)
			e.keyOff = writeOff
		}
		writeOff += e.keyLen
		live = append(live, e)
	}
	clear(g.scanIndex[len(live):])
	if len(live) < cap(live)/4 {
		live = slices.Clone(live)
	}
	g.scanIndex = live
	g.scanKeyArena = g.scanKeyArena[:writeOff]
	if len(g.scanKeyArena) < cap(g.scanKeyArena)/4 {
		g.scanKeyArena = bytes.Clone(g.scanKeyArena)
	}
	if g.keys.Len() == 0 {
		g.valSlab = g.valSlab[:0]
	}
	return pruned
}

// KeyCount returns the number of distinct key-state entries currently tracked on groupID.
func (s *MemoryParticipantStore) KeyCount(groupID uint64) int {
	g := s.getGroup(groupID)
	if g == nil {
		return 0
	}
	g.mu.RLock()
	n := g.keys.Len()
	g.mu.RUnlock()
	return n
}

// PendingIntentCount returns the number of unresolved write intents currently
// held on groupID. Useful for verifying zero leaked intents after commit/abort/recovery.
func (s *MemoryParticipantStore) PendingIntentCount(groupID uint64) int {
	g := s.getGroup(groupID)
	if g == nil {
		return 0
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	total := 0
	for _, refs := range g.txnIntents {
		total += len(refs)
	}
	return total
}

// ReadMVCC implements ParticipantStore.
func (s *MemoryParticipantStore) ReadMVCC(ctx context.Context, groupID uint64, key []byte, cut hlc.ReadCut, readerTxnID uint64) (ParticipantReadResult, error) {
	if err := ctx.Err(); err != nil {
		return ParticipantReadResult{}, err
	}
	g := s.getOrCreateGroup(groupID)

	g.mu.Lock()
	result := g.readMVCCLocked(key, cut, readerTxnID, nil)
	g.mu.Unlock()
	return result, nil
}

// readMVCCLocked updates the timestamp cache and detaches visible values
// while the caller still owns the group lock. When scratch is non-nil, visible
// bytes are appended directly into scratch.valueArena with a single copy.
func (g *memoryGroupStore) readMVCCLocked(key []byte, cut hlc.ReadCut, readerTxnID uint64, scratch *ScanScratch) ParticipantReadResult {
	ks, _ := g.keys.Get(key)
	if ks == nil {
		if g.absentReadTS.Less(cut.ReadTS) {
			g.absentReadTS = cut.ReadTS
		}
		return ParticipantReadResult{Decision: hlc.ReadVisible, Found: false}
	}
	res := ks.chain.Read(cut, readerTxnID)
	if res.Decision == hlc.ReadVisible && !res.IntentConflict && ks.lastReadTS.Less(cut.ReadTS) {
		ks.lastReadTS = cut.ReadTS
	}
	var valCopy []byte
	if res.Found && len(res.Entry.Value) > 0 {
		valCopy = scratch.AppendValue(res.Entry.Value)
	}

	return ParticipantReadResult{
		Decision:       res.Decision,
		Value:          valCopy,
		VersionTS:      res.Entry.TS,
		Found:          res.Found,
		IntentConflict: res.IntentConflict,
		ConflictTxnID:  res.Entry.TxnID,
	}
}

// ReadMVCCBatch implements ParticipantBatchReader, acquiring the group lock
// once for the entire batch instead of once per key.
func (s *MemoryParticipantStore) ReadMVCCBatch(ctx context.Context, groupID uint64, keys [][]byte, cut hlc.ReadCut, readerTxnID uint64) ([]ParticipantReadResult, error) {
	return s.ReadMVCCBatchInto(ctx, groupID, keys, cut, readerTxnID, nil)
}

// ReadMVCCBatchInto implements ParticipantBatchScratchReader, acquiring the
// group lock once and writing visible values directly into scratch.
func (s *MemoryParticipantStore) ReadMVCCBatchInto(ctx context.Context, groupID uint64, keys [][]byte, cut hlc.ReadCut, readerTxnID uint64, scratch *ScanScratch) ([]ParticipantReadResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, nil
	}
	g := s.getOrCreateGroup(groupID)
	var out []ParticipantReadResult
	if scratch != nil {
		out = scratch.AllocBatchResults(len(keys))
	} else {
		out = make([]ParticipantReadResult, len(keys))
	}

	g.mu.Lock()
	for i, key := range keys {
		out[i] = g.readMVCCLocked(key, cut, readerTxnID, scratch)
	}
	g.mu.Unlock()
	return out, nil
}

// writeKeyCache reuses the first few lookups between validation and apply
// under the same group lock. An earlier write in the batch may have inserted
// a missing key, so only positive lookups can skip a second probe.
type writeKeyCache [8]*mvccKeyState

func (cache *writeKeyCache) keyLocked(g *memoryGroupStore, i int, key []byte) *mvccKeyState {
	if i < len(cache) && cache[i] != nil {
		return cache[i]
	}
	return g.getOrCreateKeyLocked(key)
}

// Both staging and single-group commit validate the complete write set
// before adding any keys, intents, or committed versions.
func (g *memoryGroupStore) validateWritesLocked(
	groupID, txnID uint64, readTS, commitTS hlc.Timestamp, intents []WriteIntent, cachedKS *writeKeyCache,
) error {
	for i := range intents {
		if !intents[i].Op.valid() {
			return ErrInvalidState
		}
		ks, _ := g.keys.Get(intents[i].Key)
		if i < len(cachedKS) {
			cachedKS[i] = ks
		}
		if ks == nil {
			if commitTS.LessEq(g.absentReadTS) {
				return &WriteConflictError{
					GroupID:           groupID,
					Key:               bytes.Clone(intents[i].Key),
					ConflictTS:        g.absentReadTS,
					ReadTimestampOnly: true,
				}
			}
			continue
		}
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
			return &WriteConflictError{
				GroupID:       groupID,
				Key:           bytes.Clone(intents[i].Key),
				ConflictTxnID: ks.activeIntentTxn,
				ConflictTS:    ks.activeIntentTS,
			}
		}
		if readTS.Less(ks.latestCommitted) || commitTS.LessEq(ks.latestCommitted) {
			return &WriteConflictError{
				GroupID:    groupID,
				Key:        bytes.Clone(intents[i].Key),
				ConflictTS: ks.latestCommitted,
			}
		}
		// Timestamp-cache check: never stage a write at or before a timestamp
		// already observed by a reader on this key (prevents fractured reads and
		// lost updates across shards).
		if commitTS.LessEq(ks.lastReadTS) {
			return &WriteConflictError{
				GroupID:           groupID,
				Key:               bytes.Clone(intents[i].Key),
				ConflictTS:        ks.lastReadTS,
				ReadTimestampOnly: true,
			}
		}
	}
	return nil
}

// StageIntents implements ParticipantStore.
func (s *MemoryParticipantStore) StageIntents(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, intents []WriteIntent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == 0 {
		return ErrInvalidState
	}
	if len(intents) == 0 {
		return nil
	}
	if err := s.gateMemoryRowLocks(ctx, groupID, txnID, readTS, intents); err != nil {
		return err
	}

	g := s.getOrCreateGroup(groupID)
	g.mu.Lock()
	defer g.mu.Unlock()

	// Phase 1: Validate all keys and operations before mutating any state.
	var cachedKS writeKeyCache
	if err := g.validateWritesLocked(groupID, txnID, readTS, commitTS, intents, &cachedKS); err != nil {
		return err
	}

	// Phase 2: Stage intents atomically on this group.
	refs := g.txnIntents[txnID]
	if len(refs) == 0 {
		refs = g.acquireRefsLocked(len(intents))
	}
	for i := range intents {
		ks := cachedKS.keyLocked(g, i, intents[i].Key)
		wasActiveOnTxn := ks.activeIntentTxn == txnID
		if wasActiveOnTxn {
			// Idempotent retry: replace existing intent if timestamp differs.
			if !ks.activeIntentTS.Equal(commitTS) {
				ks.chain.ResolveIntent(ks.activeIntentTS, txnID, false)
			}
		}
		switch intents[i].Op {
		case WriteOpPut:
			ks.chain.PutIntent(commitTS, txnID, g.cloneValueLocked(intents[i].Value))
		case WriteOpDelete:
			ks.chain.DeleteIntent(commitTS, txnID)
		default:
			if len(refs) == 0 {
				g.releaseRefsLocked(refs)
			} else {
				g.txnIntents[txnID] = refs
			}
			return ErrInvalidState
		}
		ks.activeIntentTxn = txnID
		ks.activeIntentTS = commitTS
		updated := false
		if wasActiveOnTxn {
			for j := range refs {
				if bytes.Equal(refs[j].key, intents[i].Key) {
					refs[j].ts = commitTS
					updated = true
					break
				}
			}
		}
		if !updated {
			refs = append(refs, stagedIntentRef{key: g.cloneValueLocked(intents[i].Key), ts: commitTS})
		}
	}
	g.txnIntents[txnID] = refs
	return nil
}

// ValidateReads implements ParticipantStore.
func (s *MemoryParticipantStore) ValidateReads(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(readKeys) == 0 {
		return nil
	}
	g := s.getGroup(groupID)
	if g == nil {
		return nil
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	return g.validateReadsLocked(groupID, txnID, readTS, readKeys)
}

func (g *memoryGroupStore) validateReadsLocked(groupID, txnID uint64, readTS hlc.Timestamp, readKeys [][]byte) error {
	for _, key := range readKeys {
		ks, _ := g.keys.Get(key)
		if ks == nil {
			continue
		}
		// Another transaction has an active intent on a key we read.
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
			return &SerializationFailureError{
				GroupID:       groupID,
				Key:           bytes.Clone(key),
				ConflictTxnID: ks.activeIntentTxn,
				ConflictTS:    ks.activeIntentTS,
			}
		}
		// A committed version newer than our readTS appeared on a key we read.
		if readTS.Less(ks.latestCommitted) {
			return &SerializationFailureError{
				GroupID:    groupID,
				Key:        bytes.Clone(key),
				ConflictTS: ks.latestCommitted,
			}
		}
	}
	return nil
}

// ResolveIntent implements ParticipantStore.
func (s *MemoryParticipantStore) ResolveIntent(ctx context.Context, groupID uint64, txnID uint64, commitTS hlc.Timestamp, commit bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g := s.getGroup(groupID)
	if g == nil {
		return nil
	}

	var releaseLT *memRowLockTable
	defer func() {
		if releaseLT != nil && releaseLT.active.Load() > 0 {
			releaseLT.releaseAll(txnID)
		}
	}()
	g.mu.Lock()
	defer g.mu.Unlock()
	releaseLT = g.locks.Load()

	refs, ok := g.txnIntents[txnID]
	if !ok {
		return nil
	}
	for _, ref := range refs {
		ks, _ := g.keys.Get(ref.key)
		if ks == nil {
			continue
		}
		resolved := ks.chain.ResolveIntent(ref.ts, txnID, commit)
		if !resolved && !ref.ts.Equal(commitTS) {
			resolved = ks.chain.ResolveIntent(commitTS, txnID, commit)
		}
		if resolved && commit {
			effectiveTS := ref.ts
			if effectiveTS.Less(commitTS) {
				effectiveTS = commitTS
			}
			if ks.latestCommitted.Less(effectiveTS) {
				ks.latestCommitted = effectiveTS
			}
		}
		if ks.activeIntentTxn == txnID {
			ks.activeIntentTxn = 0
			ks.activeIntentTS = hlc.Timestamp{}
		}
	}
	delete(g.txnIntents, txnID)
	g.releaseRefsLocked(refs)
	return nil
}

// CommitSingleGroup implements SingleGroupCommitter for zero-overhead single-shard commits.
func (s *MemoryParticipantStore) CommitSingleGroup(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte, intents []WriteIntent) error {
	return s.commitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, nil, intents)
}

// CommitSingleGroupSpans implements SingleGroupSpanCommitter: the spans
// validate under the same group lock as the keys and the writes.
func (s *MemoryParticipantStore) CommitSingleGroupSpans(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte, spans ReadSpanSet, intents []WriteIntent) error {
	return s.commitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, spans, intents)
}

func (s *MemoryParticipantStore) commitSingleGroup(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte, spans ReadSpanSet, intents []WriteIntent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if txnID == 0 {
		return ErrInvalidState
	}
	if err := s.gateMemoryRowLocks(ctx, groupID, txnID, readTS, intents); err != nil {
		return err
	}
	g := s.getOrCreateGroup(groupID)
	var releaseLT *memRowLockTable
	defer func() {
		if releaseLT != nil && releaseLT.active.Load() > 0 {
			releaseLT.releaseAll(txnID)
		}
	}()
	g.mu.Lock()
	defer g.mu.Unlock()

	// Validate read set (serializable check) if provided.
	if err := g.validateReadsLocked(groupID, txnID, readTS, readKeys); err != nil {
		return err
	}

	if spans != nil {
		if err := spans.Range(func(sp ReadSpan) error {
			return g.validateSpanLocked(groupID, txnID, readTS, sp)
		}); err != nil {
			return err
		}
	}

	// Validate write set (operations + write-write conflict + timestamp-cache check).
	var cachedKS writeKeyCache
	if err := g.validateWritesLocked(groupID, txnID, readTS, commitTS, intents, &cachedKS); err != nil {
		return err
	}

	// Commit directly in one atomic step under group lock.
	for i := range intents {
		ks := cachedKS.keyLocked(g, i, intents[i].Key)
		switch intents[i].Op {
		case WriteOpPut:
			ks.chain.Put(commitTS, g.cloneValueLocked(intents[i].Value))
		case WriteOpDelete:
			ks.chain.Delete(commitTS)
		default:
			return ErrInvalidState
		}
		if ks.latestCommitted.Less(commitTS) {
			ks.latestCommitted = commitTS
		}
	}
	releaseLT = g.locks.Load()
	return nil
}
