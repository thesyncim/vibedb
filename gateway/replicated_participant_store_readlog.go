package gateway

import (
	"bytes"
	"crypto/sha256"
	"hash/maphash"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/replication"
)

type observedKeySnapshot struct {
	length uint64
	hash   [32]byte
	found  bool
	locked bool
	// written marks a key the transaction also writes on this group; a
	// read span exempts it, as the shard exempts the writer's own keys.
	written bool
}

type txnReadEntry struct {
	keyOff  uint32
	keyLen  uint32
	keyHash uint64
	obs     observedKeySnapshot
}

// txnReadLog stores one transaction's observed key snapshots on a shard group
// in a pooled flat pointer-free slice + byte arena + open-addressed index slab.
// Small OLTP transactions (<= 16 keys) scan linearly; larger transactions
// lazily materialize an O(1) pointer-free hash index with zero Go pointers and
// zero per-key heap string allocations.
type txnReadLog struct {
	entries []txnReadEntry
	keyBuf  []byte
	// index is a power-of-two open-addressed table holding 1-based entry indices
	// (0 = empty). Pointer-free so the entire read log is invisible to GC.
	index      []uint32
	lastAccess int64
	// spill holds the log once it outgrows the heap form; entries, keyBuf
	// and index are then empty. A borrowed log shares another's spill and
	// never closes it.
	spill      *txnReadSpill
	borrowed   bool
	scratchDir string
	// noLockedChecks stops buildTargetMutations from adding locked keys;
	// a streamed stage adds them once itself.
	noLockedChecks bool
}

// err reports a scratch-file failure; a failed log has lost observations
// and must not be used to build checks.
func (l *txnReadLog) err() error {
	if l == nil || l.spill == nil {
		return nil
	}
	return l.spill.err
}

// forEachLocked visits every key recorded under a row lock.
func (l *txnReadLog) forEachLocked(fn func([]byte)) {
	if l == nil {
		return
	}
	if l.spill != nil {
		l.spill.lockedKeys(fn)
		return
	}
	for i := range l.entries {
		if e := &l.entries[i]; e.obs.locked {
			fn(l.keyBuf[e.keyOff : e.keyOff+e.keyLen : e.keyOff+e.keyLen])
		}
	}
}

var txnReadLogPool = memlife.NewPool(func() *txnReadLog {
	return &txnReadLog{entries: make([]txnReadEntry, 0, 8), keyBuf: make([]byte, 0, 256)}
}, nil)

func (log *txnReadLog) release() {
	if log == nil || log.borrowed {
		return
	}
	if log.spill != nil {
		log.spill.close()
		log.spill = nil
	}
	*log = txnReadLog{
		entries: memlife.ReuseCap(log.entries, txnReadLogMaxPoolEntries),
		keyBuf:  memlife.ReuseBytes(log.keyBuf, txnReadLogMaxPoolKeyBytes),
		index:   memlife.ResetSlice(log.index, txnReadLogMaxPoolIndex*4),
	}
	txnReadLogPool.Put(log)
}

func txnReadHash(key []byte) uint64 {
	return maphash.Bytes(txnReadSpillSeed, key)
}

func (l *txnReadLog) indexInsert(entryIdx uint32, h uint64) {
	mask := uint64(len(l.index) - 1)
	slot := h & mask
	for l.index[slot] != 0 {
		slot = (slot + 1) & mask
	}
	l.index[slot] = entryIdx + 1
}

func (l *txnReadLog) indexRebuild() {
	size := 64
	for size < len(l.entries)*2 {
		size <<= 1
	}
	if cap(l.index) >= size {
		l.index = l.index[:size]
		clear(l.index)
	} else {
		l.index = make([]uint32, size)
	}
	for i := range l.entries {
		l.indexInsert(uint32(i), l.entries[i].keyHash)
	}
}

func (l *txnReadLog) findEntry(key []byte) (int, uint64, bool) {
	if len(l.index) != 0 {
		h := txnReadHash(key)
		mask := uint64(len(l.index) - 1)
		slot := h & mask
		for {
			raw := l.index[slot]
			if raw == 0 {
				return -1, h, false
			}
			idx := raw - 1
			e := &l.entries[idx]
			if e.keyHash == h && int(e.keyLen) == len(key) &&
				bytes.Equal(l.keyBuf[e.keyOff:e.keyOff+e.keyLen], key) {
				return int(idx), h, true
			}
			slot = (slot + 1) & mask
		}
	}
	for i := range l.entries {
		e := &l.entries[i]
		if int(e.keyLen) == len(key) &&
			bytes.Equal(l.keyBuf[e.keyOff:e.keyOff+e.keyLen], key) {
			return i, 0, true
		}
	}
	return -1, 0, false
}

func (l *txnReadLog) len() int {
	if l == nil {
		return 0
	}
	if l.spill != nil {
		return l.spill.len()
	}
	return len(l.entries)
}

func (l *txnReadLog) lookup(key []byte) (observedKeySnapshot, bool) {
	if l != nil && l.spill != nil {
		return l.spill.lookup(key)
	}
	if l == nil || len(l.entries) == 0 {
		return observedKeySnapshot{}, false
	}
	if idx, _, ok := l.findEntry(key); ok {
		return l.entries[idx].obs, true
	}
	return observedKeySnapshot{}, false
}

func (l *txnReadLog) appendEntry(key []byte, h uint64, snap observedKeySnapshot) {
	if len(l.index) != 0 && h == 0 {
		h = txnReadHash(key)
	}
	off := uint32(len(l.keyBuf))
	l.keyBuf = append(l.keyBuf, key...)
	idx := uint32(len(l.entries))
	l.entries = append(l.entries, txnReadEntry{
		keyOff:  off,
		keyLen:  uint32(len(key)),
		keyHash: h,
		obs:     snap,
	})
	if len(l.index) != 0 {
		if len(l.entries)*2 > len(l.index) {
			l.indexRebuild()
		} else {
			l.indexInsert(idx, h)
		}
	} else if len(l.entries) > txnReadLogLinearThreshold {
		for i := range l.entries {
			e := &l.entries[i]
			e.keyHash = txnReadHash(l.keyBuf[e.keyOff : e.keyOff+e.keyLen])
		}
		l.indexRebuild()
	}
}

func (l *txnReadLog) record(key []byte, found bool, val []byte, nowNano int64) {
	l.lastAccess = nowNano
	if l.spill != nil {
		l.spill.put(key, makeObservedKeySnapshot(found, val), false)
		return
	}
	if len(l.entries) >= txnReadLogSpillEntries {
		l.spillLocked()
		if l.spill != nil {
			l.spill.put(key, makeObservedKeySnapshot(found, val), false)
			return
		}
	}
	_, h, exists := l.findEntry(key)
	if exists {
		return
	}
	l.appendEntry(key, h, makeObservedKeySnapshot(found, val))
}

func (l *txnReadLog) clonePooled() *txnReadLog {
	if l != nil && l.spill != nil {
		// A spilled log is too large to copy; the clone borrows it.
		return &txnReadLog{spill: l.spill, borrowed: true, lastAccess: l.lastAccess}
	}
	if l == nil || len(l.entries) == 0 {
		return nil
	}
	dst := txnReadLogPool.Get()
	dst.entries = append(dst.entries[:0], l.entries...)
	dst.keyBuf = append(dst.keyBuf[:0], l.keyBuf...)
	dst.lastAccess = l.lastAccess
	if len(dst.entries) > txnReadLogLinearThreshold {
		dst.indexRebuild()
	}
	return dst
}

func makeObservedKeySnapshot(found bool, val []byte) observedKeySnapshot {
	if !found {
		return observedKeySnapshot{}
	}
	return observedKeySnapshot{
		found:  true,
		length: uint64(len(val)),
		hash:   sha256.Sum256(val),
	}
}

func (o observedKeySnapshot) matches(found bool, val []byte) bool {
	if o.found != found {
		return false
	}
	if !found {
		return true
	}
	return o.length == uint64(len(val)) && o.hash == sha256.Sum256(val)
}

func (o observedKeySnapshot) canUseDigestCheck() bool {
	return o.found &&
		o.length > 0 &&
		o.length <= replication.MaxMutationValueBytes &&
		o.hash != ([32]byte{})
}

func (g *replicatedParticipantGroup) pruneChainLocked(ks *replicatedMVCCKeyState) {
	if !g.gcCutoff.IsEmpty() && ks.chain.Len() > 1 {
		ks.chain.GC(g.gcCutoff)
	}
}

type txnReadSlot struct {
	txnID uint64
	reads *txnReadLog
}

type txnReadTable struct {
	slots []txnReadSlot
	count int
}

func (t *txnReadTable) len() int { return t.count }

func (t *txnReadTable) get(txnID uint64) (*txnReadLog, bool) {
	if t.count == 0 || len(t.slots) == 0 {
		return nil, false
	}
	mask := uint64(len(t.slots) - 1)
	for at := participantHashU64(txnID) & mask; ; at = (at + 1) & mask {
		s := t.slots[at]
		if s.reads == nil {
			return nil, false
		}
		if s.txnID == txnID {
			return s.reads, true
		}
	}
}

func (t *txnReadTable) rehash(size int) {
	old := t.slots
	if size == 0 {
		t.slots = nil
		t.count = 0
		return
	}
	t.slots = make([]txnReadSlot, size)
	mask := uint64(size - 1)
	for _, s := range old {
		if s.reads == nil {
			continue
		}
		at := participantHashU64(s.txnID) & mask
		for t.slots[at].reads != nil {
			at = (at + 1) & mask
		}
		t.slots[at] = s
	}
}

func (t *txnReadTable) set(txnID uint64, reads *txnReadLog) *txnReadLog {
	if reads == nil {
		prev, _ := t.delete(txnID)
		return prev
	}
	if len(t.slots) == 0 {
		t.rehash(16)
	} else if (t.count+1)*4 > len(t.slots)*3 {
		t.rehash(len(t.slots) * 2)
	}
	mask := uint64(len(t.slots) - 1)
	for at := participantHashU64(txnID) & mask; ; at = (at + 1) & mask {
		s := t.slots[at]
		if s.reads == nil {
			t.slots[at] = txnReadSlot{txnID: txnID, reads: reads}
			t.count++
			return nil
		}
		if s.txnID == txnID {
			prev := s.reads
			t.slots[at].reads = reads
			return prev
		}
	}
}

func (t *txnReadTable) delete(txnID uint64) (*txnReadLog, bool) {
	if t.count == 0 || len(t.slots) == 0 {
		return nil, false
	}
	mask := uint64(len(t.slots) - 1)
	at := participantHashU64(txnID) & mask
	for {
		s := t.slots[at]
		if s.reads == nil {
			return nil, false
		}
		if s.txnID == txnID {
			break
		}
		at = (at + 1) & mask
	}
	prev := t.slots[at].reads
	t.count--
	hole := at
	for {
		at = (at + 1) & mask
		s := t.slots[at]
		if s.reads == nil {
			t.slots[hole] = txnReadSlot{}
			return prev, true
		}
		ideal := participantHashU64(s.txnID) & mask
		if (hole <= at && (ideal <= hole || ideal > at)) ||
			(hole > at && (ideal <= hole && ideal > at)) {
			t.slots[hole] = s
			hole = at
		}
	}
}

func (g *replicatedParticipantGroup) ensureTxnReadsLocked(txnID uint64) *txnReadLog {
	if reads, ok := g.txnReads.get(txnID); ok {
		return reads
	}
	reads := txnReadLogPool.Get()
	reads.scratchDir = g.scratchDir
	g.txnReads.set(txnID, reads)
	if g.txnReads.len() > g.txnReadsHighWater {
		g.txnReadsHighWater = g.txnReads.len()
	}
	return reads
}

func (g *replicatedParticipantGroup) recordTxnReadLocked(txnID uint64, key []byte, found bool, val []byte, nowNano int64) {
	if txnID == 0 {
		return
	}
	g.ensureTxnReadsLocked(txnID).record(key, found, val, nowNano)
}

func (g *replicatedParticipantGroup) txnReadLocked(txnID uint64, key []byte) (observedKeySnapshot, bool) {
	if txnID == 0 {
		return observedKeySnapshot{}, false
	}
	reads, _ := g.txnReads.get(txnID)
	return reads.lookup(key)
}

// takeTxnReadsLocked detaches and hands off txnID's pooled read log directly
// without cloning. Caller owns the returned *txnReadLog and must release it
// via release.
func (g *replicatedParticipantGroup) takeTxnReadsLocked(txnID uint64) *txnReadLog {
	if txnID == 0 {
		return nil
	}
	reads, ok := g.txnReads.delete(txnID)
	if !ok {
		return nil
	}
	if reads.len() == 0 {
		reads.release()
		return nil
	}
	return reads
}

// cloneTxnReadsLocked copies txnID's read log into a pooled *txnReadLog while
// keeping g.txnReads[txnID] intact (used by 2PC StageIntents before ValidateReads).
func (g *replicatedParticipantGroup) cloneTxnReadsLocked(txnID uint64) *txnReadLog {
	if txnID == 0 {
		return nil
	}
	reads, _ := g.txnReads.get(txnID)
	return reads.clonePooled()
}

// restoreTxnReadsLocked puts back a read log taken by takeTxnReadsLocked.
func (g *replicatedParticipantGroup) restoreTxnReadsLocked(txnID uint64, reads *txnReadLog) {
	if txnID == 0 || reads == nil {
		return
	}
	if prior := g.txnReads.set(txnID, reads); prior != nil && prior != reads {
		prior.release()
	}
}

func (g *replicatedParticipantGroup) clearTxnReadsLocked(txnID uint64) {
	if txnID == 0 {
		return
	}
	if reads, ok := g.txnReads.delete(txnID); ok {
		reads.release()
	}
}

func (g *replicatedParticipantGroup) sweepStaleTxnReadsLocked(cutoffNano int64) int {
	if g.txnReads.len() == 0 {
		return 0
	}
	swept := 0
	for i := 0; i < len(g.txnReads.slots); {
		s := g.txnReads.slots[i]
		if s.reads == nil {
			i++
			continue
		}
		if _, staged := g.stagedTxns[s.txnID]; staged {
			i++
			continue
		}
		if s.reads.lastAccess <= cutoffNano {
			reads, _ := g.txnReads.delete(s.txnID)
			reads.release()
			swept++
			// Backward-shift may move an unvisited entry into slot i.
			continue
		}
		i++
	}
	if g.txnReadsHighWater > participantTxnReadsCompactMinSize && g.txnReads.len()*4 < g.txnReadsHighWater {
		if g.txnReads.len() == 0 {
			g.txnReads.rehash(0)
			g.txnReadsHighWater = 0
		} else {
			size := 64
			for size < g.txnReads.len()*2 {
				size <<= 1
			}
			g.txnReads.rehash(size)
			g.txnReadsHighWater = g.txnReads.len()
		}
	}
	return swept
}

// floorRestartLocked returns the restart for a read whose snapshot predates
// the group's commit floor: the history it needs was not kept.
func (g *replicatedParticipantGroup) floorRestartLocked(cut hlc.ReadCut) (distributedtxn.ParticipantReadResult, bool) {
	if g.commitFloor.IsEmpty() || cut.Classify(g.commitFloor) == hlc.ReadVisible {
		return distributedtxn.ParticipantReadResult{}, false
	}
	return distributedtxn.ParticipantReadResult{
		Decision:  hlc.ReadUncertainRestart,
		VersionTS: g.commitFloor,
	}, true
}

// raiseCommitFloorLocked records a commit this gateway does not track per key.
func (g *replicatedParticipantGroup) raiseCommitFloorLocked(ts hlc.Timestamp) {
	if g.commitFloor.Less(ts) {
		g.commitFloor = ts
	}
}

func (g *replicatedParticipantGroup) lookupKey(key []byte) *replicatedMVCCKeyState {
	if idx, ok := g.keyIdx.Get(key); ok {
		return &g.keyStates[idx]
	}
	return nil
}

// readKeyStateLocked is the state a read of key consults. A read creates
// none: validation compares values on the shard, so a read needs no
// timestamp-cache entry, and a scan or read of any size costs the group no
// tracked keys. A key the gateway does not track reads as a fresh state
// that is never stored.
func (g *replicatedParticipantGroup) readKeyStateLocked(key []byte, readTS hlc.Timestamp) *replicatedMVCCKeyState {
	ks := g.lookupKey(key)
	if ks == nil {
		return nil
	}
	if ks.lastReadTS.Less(readTS) {
		ks.lastReadTS = readTS
	}
	return ks
}

// maxParticipantKeyStates bounds the keys one group tracks locally. Past it
// the group forgets keys, folding their last commit into the commit floor,
// so a transaction that reads or writes millions of keys costs this
// gateway a fixed amount of memory.
const maxParticipantKeyStates = 1 << 16

func (g *replicatedParticipantGroup) getOrCreateKey(key []byte) *replicatedMVCCKeyState {
	if idx, ok := g.keyIdx.Get(key); ok {
		return &g.keyStates[idx]
	}
	if g.keyIdx.Len() >= maxParticipantKeyStates {
		g.evictKeyStatesLocked()
	}
	var idx uint32
	if n := len(g.freeKeySlots); n > 0 {
		idx = g.freeKeySlots[n-1]
		g.freeKeySlots = g.freeKeySlots[:n-1]
		g.keyStates[idx] = replicatedMVCCKeyState{}
	} else {
		idx = uint32(len(g.keyStates))
		g.keyStates = append(g.keyStates, replicatedMVCCKeyState{})
	}
	g.keyStates[idx].history.key = string(key)
	g.keyIdx.Put(key, idx)
	if g.keyIdx.Len() > g.keyIdxHighWater {
		g.keyIdxHighWater = g.keyIdx.Len()
	}
	return &g.keyStates[idx]
}

// evictKeyStatesLocked forgets an eighth of the tracked keys. Keys with
// only read state go first; a key with commit history raises the commit
// floor to its last commit. Keys under an active intent stay. Callers hold
// no key-state pointer across it.
func (g *replicatedParticipantGroup) evictKeyStatesLocked() {
	target := maxParticipantKeyStates - maxParticipantKeyStates/8
	for pass := 0; pass < 2 && g.keyIdx.Len() > target; pass++ {
		g.keyIdx.Iterate(func(k []byte, idx uint32) bool {
			if g.keyIdx.Len() <= target {
				return false
			}
			ks := &g.keyStates[idx]
			if ks.activeIntentTxn != 0 || (pass == 0 && !ks.latestCommitted.IsEmpty()) {
				return true
			}
			g.raiseCommitFloorLocked(ks.latestCommitted)
			g.deleteKeyLocked(k, idx)
			return g.keyIdx.Len() > target
		})
	}
}

func (g *replicatedParticipantGroup) deleteKeyLocked(key []byte, idx uint32) {
	g.indexHistory(&g.keyStates[idx], false)
	g.keyIdx.Delete(key)
	g.keyStates[idx] = replicatedMVCCKeyState{}
	g.freeKeySlots = append(g.freeKeySlots, idx)
}

// maybeCompactKeyStatesLocked shrinks g.keyStates, g.freeKeySlots, and g.keyIdx
// after a traffic burst whenever live occupancy drops below 25% of high-water
// above participantKeyCompactMinSlots. Must only be called while holding g.mu.Lock
// and when no *replicatedMVCCKeyState pointers are retained across the call.
func (g *replicatedParticipantGroup) maybeCompactKeyStatesLocked() bool {
	live := g.keyIdx.Len()
	highWater := max(cap(g.keyStates), g.keyIdxHighWater)
	if highWater <= participantKeyCompactMinSlots || live*4 >= highWater {
		if len(g.freeKeySlots) == 0 && cap(g.freeKeySlots) > participantKeyCompactMinSlots {
			g.freeKeySlots = nil
		}
		return false
	}
	if live == 0 {
		g.keyStates = nil
		g.freeKeySlots = nil
		_ = g.keyIdx.Close()
		g.keyIdxHighWater = 0
		return true
	}
	newCap := max(live*2, 64)
	newStates := make([]replicatedMVCCKeyState, 0, newCap)
	var newIdx bytemap.Table[uint32]
	newIdx.Reserve(newCap)
	g.keyIdx.Iterate(func(k []byte, oldIdx uint32) bool {
		newIdx.Put(k, uint32(len(newStates)))
		newStates = append(newStates, g.keyStates[oldIdx])
		return true
	})
	g.remapHistory(newStates, &newIdx)
	g.keyStates = newStates
	g.freeKeySlots = nil
	g.keyIdx = newIdx
	g.keyIdxHighWater = len(newStates)
	return true
}
