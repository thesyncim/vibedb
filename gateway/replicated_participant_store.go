package gateway

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	defaultReplicatedParticipantMaxScanRows  = 100000
	defaultReplicatedParticipantMaxScanBytes = int64(shardservice.MaxReplicatedSQLResultBytes)
	replicatedParticipantTxnIDDomain         = "vibedb/interactive-rf3-txn-id\x00"
	replicatedParticipantReadValTxnIDDomain  = "vibedb/interactive-rf3-readval-id\x00"
	replicatedParticipantPinDomain           = "vibedb/interactive-rf3-pin\x00"
	replicatedParticipantRetryDomain         = "vibedb/interactive-rf3-retry\x00"
	maxRetainedResolvedTxns                  = 4096
	// Leave headroom below replication.MaxCommandBytes for command headers,
	// transaction control metadata, relation batch headers, and checksum.
	maxTargetBatchEstimatedBytes      = replication.MaxCommandBytes - (64 << 10)
	defaultParticipantMVCCRetention   = 5 * time.Minute
	defaultParticipantTxnReadMaxAge   = 5 * time.Minute
	participantKeyCompactMinSlots     = 4096
	participantTxnReadsCompactMinSize = 4096
	maxParticipantScanSQLCacheEntries = 1024
	txnReadLogLinearThreshold         = 16
	txnReadLogMaxPoolEntries          = 128
	txnReadLogMaxPoolKeyBytes         = 8 << 10
	txnReadLogMaxPoolIndex            = 64
)

// ReplicatedShardParticipantStoreOptions configures a live RF3 shardservice RPC
// ParticipantStore + SingleGroupCommitter + ParticipantKeyScanner backed by
// gateway.ReplicatedExecutor.
type ReplicatedShardParticipantStoreOptions struct {
	Catalog   *CatalogHolder
	Executor  *ReplicatedExecutor
	Refresh   RefreshFunc
	Authority serviceauthz.Authority
	// RecoveryAuthority reads transaction recovery records, which a resolve
	// of a paged target it did not stage needs. It must carry
	// CapabilityTransactionRecovery; when zero, Authority is used.
	RecoveryAuthority serviceauthz.Authority
	// ScratchDir holds the scratch files of streamed commits (os.TempDir
	// when empty). They are unlinked on creation.
	ScratchDir   string
	Tenant       []byte
	MaxScanRows  int
	MaxScanBytes int64
	// InstanceSalt deterministically binds coordinator TxnIDs to RF3 shard
	// transaction IDs across process restarts so crash recovery resolves the
	// exact staged intents left by a previous gateway incarnation. When zero,
	// a fresh cryptographically random salt is generated (ephemeral mode).
	InstanceSalt [16]byte
	// RecoveryInterval is the least time between two inline recovery
	// passes that intent conflicts trigger
	// (DefaultInteractiveRecoveryInterval when zero).
	RecoveryInterval time.Duration
	// Clock is the gateway's HLC. A reclaim floor that refuses one of the
	// store's creations is absorbed into it, so later transactions begin
	// above that floor. Nil skips the ratchet.
	Clock *hlc.Clock
}

type scanSQLKey struct {
	table string
	pkCol string
}

type replicatedParticipantTableInfo struct {
	profile  ReplicatedTableProfile
	spec     distribution.DistributionSpec
	manifest *distribution.Manifest
}

type replicatedParticipantCatalogIndex struct {
	generation uint64
	routes     map[uint64]ReplicatedRoute
	// groups maps a route's replica group identity back to its group key,
	// so a target's coordinator group names its anchor.
	groups   map[[16]byte]uint64
	profiles map[string]replicatedParticipantTableInfo
}

type replicatedPointBatchQuery struct {
	key        []byte
	table      string
	pk         string
	orderedKey []byte
	hint       replicatedKeyKind
}

type replicatedPointBatchAnswer struct {
	pt             ReplicatedPointResult
	discoveredKind replicatedKeyKind
}

type participantProposeHook func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte)

// ReplicatedShardParticipantStore implements distributedtxn.ParticipantStore,
// distributedtxn.SingleGroupCommitter, and distributedtxn.ParticipantKeyScanner
// over real RF3 shardservice RPCs via ReplicatedExecutor.
type ReplicatedShardParticipantStore struct {
	catalog       *CatalogHolder
	executor      *ReplicatedExecutor
	refresh       RefreshFunc
	authority     serviceauthz.Authority
	recovery      serviceauthz.Authority
	tenant        []byte
	maxScanRows   int
	maxScanBytes  int64
	instanceSalt  [16]byte
	scratchDir    string
	txnReadMaxAge time.Duration
	nowFn         func() time.Time
	clock         *hlc.Clock
	catalogIndex  atomic.Pointer[replicatedParticipantCatalogIndex]
	beforePropose atomic.Pointer[participantProposeHook]
	// txnRecords publishes the anchor group of each interactive
	// transaction whose decision lives in a replicated record.
	txnRecords atomic.Pointer[ReplicatedDecisionStore]
	gcHorizon  atomic.Pointer[func(time.Duration) hlc.Timestamp]
	// recoveryInterval bounds how often intent conflicts run an inline
	// recovery pass (recoveryGate).
	recoveryInterval time.Duration
	recoveryGate     interactiveRecoveryGate
	// ownerBackoff spaces the targeted recoveries that intent conflicts
	// run for one owner while its record is live.
	ownerBackoff intentOwnerBackoff
	// anchorTouches paces the settling that rides on this gateway's own
	// record commands (settleOnAnchorTouch).
	anchorTouches anchorTouches

	mu           sync.RWMutex
	groups       map[uint64]*replicatedParticipantGroup
	scanSQLCache map[scanSQLKey]string
}

type replicatedKeyKind uint8

const (
	replicatedKeyKindUnknown replicatedKeyKind = iota
	replicatedKeyKindString
	replicatedKeyKindNumber
)

type replicatedMVCCKeyState struct {
	history         historyNode
	chain           hlc.VersionChain[[]byte]
	latestCommitted hlc.Timestamp
	lastReadTS      hlc.Timestamp
	activeIntentTxn uint64
	activeIntentTS  hlc.Timestamp
	scalarKind      replicatedKeyKind
	seeded          bool
	historyHeight   uint8 // zero when absent (including negative point lookups)
}

type replicatedPreImage struct {
	found bool
	value []byte
}

type replicatedStagedTxn struct {
	prepareTS hlc.Timestamp
	txnID     uint64
	commitTS  hlc.Timestamp
	stagedRPC bool
	// paged marks a target staged over several commands; its release and
	// abort run page by page from the durable counters.
	paged    bool
	progress pagedTargetProgress
	// streamed marks a paged target staged from a write set the store never
	// held: it has no intents, pre-images or kinds, and its commit raises
	// the group's commit floor instead of publishing keys.
	streamed   bool
	intents    []distributedtxn.WriteIntent
	preImages  map[string]replicatedPreImage
	scalarKind map[string]replicatedKeyKind
}

type observedKeySnapshot struct {
	length     uint64
	hash       [32]byte
	found      bool
	scalarKind replicatedKeyKind
	locked     bool
	// written marks a key the transaction also writes on this group; a
	// read span exempts it, as the shard exempts the writer's own keys.
	written bool
}

type txnReadEntry struct {
	keyOff uint32
	keyLen uint32
	obs    observedKeySnapshot
}

// txnReadLog stores one transaction's observed key snapshots on a shard group
// in a pooled flat slice + byte arena. Small OLTP transactions (<= 16 keys)
// avoid map allocations and per-read string conversions completely; larger
// transactions lazily materialize an O(1) lookup index.
type txnReadLog struct {
	entries    []txnReadEntry
	keyBuf     []byte
	index      map[string]uint32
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

var txnReadLogPool = sync.Pool{
	New: func() any {
		return &txnReadLog{
			entries: make([]txnReadEntry, 0, 8),
			keyBuf:  make([]byte, 0, 256),
		}
	},
}

func acquireTxnReadLog() *txnReadLog {
	log := txnReadLogPool.Get().(*txnReadLog)
	log.entries = log.entries[:0]
	log.keyBuf = log.keyBuf[:0]
	if log.index != nil {
		clear(log.index)
	}
	log.lastAccess = 0
	log.spill, log.borrowed, log.scratchDir, log.noLockedChecks = nil, false, "", false
	return log
}

func releaseTxnReadLog(log *txnReadLog) {
	if log == nil || log.borrowed {
		return
	}
	if log.spill != nil {
		log.spill.close()
		log.spill = nil
	}
	if cap(log.entries) > txnReadLogMaxPoolEntries {
		log.entries = nil
	} else {
		log.entries = log.entries[:0]
	}
	if cap(log.keyBuf) > txnReadLogMaxPoolKeyBytes {
		log.keyBuf = nil
	} else {
		log.keyBuf = log.keyBuf[:0]
	}
	if log.index != nil {
		if len(log.index) > txnReadLogMaxPoolIndex {
			log.index = nil
		} else {
			clear(log.index)
		}
	}
	log.lastAccess = 0
	txnReadLogPool.Put(log)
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
	if l.index != nil {
		if idx, ok := l.index[string(key)]; ok {
			return l.entries[idx].obs, true
		}
		return observedKeySnapshot{}, false
	}
	for i := range l.entries {
		e := &l.entries[i]
		if int(e.keyLen) == len(key) &&
			bytes.Equal(l.keyBuf[e.keyOff:e.keyOff+e.keyLen], key) {
			return e.obs, true
		}
	}
	return observedKeySnapshot{}, false
}

func (l *txnReadLog) record(key []byte, found bool, val []byte, scalarKind replicatedKeyKind, nowNano int64) {
	l.lastAccess = nowNano
	if l.spill != nil {
		l.spill.put(key, makeObservedKeySnapshot(found, val, scalarKind), false)
		return
	}
	if len(l.entries) >= txnReadLogSpillEntries {
		l.spillLocked()
		if l.spill != nil {
			l.spill.put(key, makeObservedKeySnapshot(found, val, scalarKind), false)
			return
		}
	}
	if _, exists := l.lookup(key); exists {
		return
	}
	off := uint32(len(l.keyBuf))
	l.keyBuf = append(l.keyBuf, key...)
	idx := uint32(len(l.entries))
	l.entries = append(l.entries, txnReadEntry{
		keyOff: off,
		keyLen: uint32(len(key)),
		obs:    makeObservedKeySnapshot(found, val, scalarKind),
	})
	if l.index != nil {
		l.index[string(key)] = idx
	} else if len(l.entries) > txnReadLogLinearThreshold {
		l.index = make(map[string]uint32, len(l.entries)*2)
		for i := range l.entries {
			e := &l.entries[i]
			l.index[string(l.keyBuf[e.keyOff:e.keyOff+e.keyLen])] = uint32(i)
		}
	}
}

func (l *txnReadLog) clonePooled() *txnReadLog {
	if l != nil && l.spill != nil {
		// A spilled log is too large to copy; the clone borrows it.
		return &txnReadLog{spill: l.spill, borrowed: true, lastAccess: l.lastAccess}
	}
	if l == nil || len(l.entries) == 0 {
		return nil
	}
	dst := acquireTxnReadLog()
	dst.entries = append(dst.entries[:0], l.entries...)
	dst.keyBuf = append(dst.keyBuf[:0], l.keyBuf...)
	dst.lastAccess = l.lastAccess
	if len(dst.entries) > txnReadLogLinearThreshold {
		if dst.index == nil {
			dst.index = make(map[string]uint32, len(dst.entries)*2)
		}
		for i := range dst.entries {
			e := &dst.entries[i]
			dst.index[string(dst.keyBuf[e.keyOff:e.keyOff+e.keyLen])] = uint32(i)
		}
	}
	return dst
}

func makeObservedKeySnapshot(found bool, val []byte, scalarKind replicatedKeyKind) observedKeySnapshot {
	if !found {
		return observedKeySnapshot{found: false, scalarKind: scalarKind}
	}
	return observedKeySnapshot{
		found:      true,
		length:     uint64(len(val)),
		hash:       sha256.Sum256(val),
		scalarKind: scalarKind,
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

type replicatedParticipantGroup struct {
	historyRoot       uint32
	scratchDir        string
	historyScratch    []byte
	pageOrder         []byte // bounded seek-key scratch, protected by mu
	mu                sync.RWMutex
	keyIdx            map[string]uint32
	keyStates         []replicatedMVCCKeyState
	freeKeySlots      []uint32
	keyIdxHighWater   int
	stagedTxns        map[uint64]*replicatedStagedTxn
	txnReads          map[uint64]*txnReadLog
	txnReadsHighWater int
	resolvedTxns      map[uint64]bool
	// commitFloor bounds what this gateway no longer tracks per key: a
	// commit at or below it may have changed any key of the group. A
	// streamed target's commit raises it; snapshots older than it restart
	// instead of reading history the group did not keep.
	commitFloor   hlc.Timestamp
	resolvedRing  [maxRetainedResolvedTxns]uint64
	resolvedHead  int
	resolvedCount int
	gcCounter     uint64
	// gcCutoff is the coordinator's GC horizon as of this group's last
	// amortized pass: every commit prunes the written key's chain below
	// it, so a hot key's history stays short with no ticker. It only
	// trails the true horizon, which is safe.
	gcCutoff hlc.Timestamp
}

// pruneChainLocked drops the versions of ks no active transaction can
// read: those older than the newest one at or below gcCutoff.
func (g *replicatedParticipantGroup) pruneChainLocked(ks *replicatedMVCCKeyState) {
	if !g.gcCutoff.IsEmpty() && ks.chain.Len() > 1 {
		ks.chain.GC(g.gcCutoff)
	}
}

func (g *replicatedParticipantGroup) recordTxnReadLocked(txnID uint64, key []byte, found bool, val []byte, scalarKind replicatedKeyKind, nowNano int64) {
	if txnID == 0 {
		return
	}
	if g.txnReads == nil {
		g.txnReads = make(map[uint64]*txnReadLog)
	}
	reads := g.txnReads[txnID]
	if reads == nil {
		reads = acquireTxnReadLog()
		reads.scratchDir = g.scratchDir
		g.txnReads[txnID] = reads
		if len(g.txnReads) > g.txnReadsHighWater {
			g.txnReadsHighWater = len(g.txnReads)
		}
	}
	reads.record(key, found, val, scalarKind, nowNano)
}

func (g *replicatedParticipantGroup) txnReadLocked(txnID uint64, key []byte) (observedKeySnapshot, bool) {
	if txnID == 0 || g.txnReads == nil {
		return observedKeySnapshot{}, false
	}
	return g.txnReads[txnID].lookup(key)
}

// takeTxnReadsLocked detaches and hands off txnID's pooled read log directly
// without cloning. Caller owns the returned *txnReadLog and must release it
// via releaseTxnReadLog.
func (g *replicatedParticipantGroup) takeTxnReadsLocked(txnID uint64) *txnReadLog {
	if txnID == 0 || g.txnReads == nil {
		return nil
	}
	reads, ok := g.txnReads[txnID]
	if !ok {
		return nil
	}
	delete(g.txnReads, txnID)
	if reads.len() == 0 {
		releaseTxnReadLog(reads)
		return nil
	}
	return reads
}

// cloneTxnReadsLocked copies txnID's read log into a pooled *txnReadLog while
// keeping g.txnReads[txnID] intact (used by 2PC StageIntents before ValidateReads).
func (g *replicatedParticipantGroup) cloneTxnReadsLocked(txnID uint64) *txnReadLog {
	if txnID == 0 || g.txnReads == nil {
		return nil
	}
	return g.txnReads[txnID].clonePooled()
}

// restoreTxnReadsLocked puts back a read log taken by takeTxnReadsLocked.
func (g *replicatedParticipantGroup) restoreTxnReadsLocked(txnID uint64, reads *txnReadLog) {
	if txnID == 0 || reads == nil {
		return
	}
	if g.txnReads == nil {
		g.txnReads = make(map[uint64]*txnReadLog)
	}
	if prior, ok := g.txnReads[txnID]; ok && prior != reads {
		releaseTxnReadLog(prior)
	}
	g.txnReads[txnID] = reads
}

func (g *replicatedParticipantGroup) clearTxnReadsLocked(txnID uint64) {
	if txnID == 0 || g.txnReads == nil {
		return
	}
	if reads, ok := g.txnReads[txnID]; ok {
		delete(g.txnReads, txnID)
		releaseTxnReadLog(reads)
	}
}

func (g *replicatedParticipantGroup) sweepStaleTxnReadsLocked(cutoffNano int64) int {
	if len(g.txnReads) == 0 {
		return 0
	}
	swept := 0
	for txnID, reads := range g.txnReads {
		if _, staged := g.stagedTxns[txnID]; staged {
			continue
		}
		if reads == nil || reads.lastAccess <= cutoffNano {
			delete(g.txnReads, txnID)
			releaseTxnReadLog(reads)
			swept++
		}
	}
	if g.txnReadsHighWater > participantTxnReadsCompactMinSize && len(g.txnReads)*4 < g.txnReadsHighWater {
		if len(g.txnReads) == 0 {
			g.txnReads = nil
			g.txnReadsHighWater = 0
		} else {
			next := make(map[uint64]*txnReadLog, max(len(g.txnReads)*2, 64))
			for txnID, reads := range g.txnReads {
				next[txnID] = reads
			}
			g.txnReads = next
			g.txnReadsHighWater = len(next)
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
	if idx, ok := g.keyIdx[string(key)]; ok {
		return &g.keyStates[idx]
	}
	return nil
}

// readKeyStateLocked is the state a read of key consults. A read creates
// none: validation compares values on the shard, so a read needs no
// timestamp-cache entry, and a scan or read of any size costs the group no
// tracked keys. A key the gateway does not track reads as a fresh state
// that carries the kind the read discovered and is never stored.
func (g *replicatedParticipantGroup) readKeyStateLocked(key []byte, kind replicatedKeyKind, readTS hlc.Timestamp) *replicatedMVCCKeyState {
	ks := g.lookupKey(key)
	if ks == nil {
		return &replicatedMVCCKeyState{scalarKind: kind}
	}
	if kind != replicatedKeyKindUnknown {
		g.setScalarKind(ks, kind)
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
	if idx, ok := g.keyIdx[string(key)]; ok {
		return &g.keyStates[idx]
	}
	if len(g.keyIdx) >= maxParticipantKeyStates {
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
	kstr := string(key)
	g.keyStates[idx].history.key = kstr
	g.keyIdx[kstr] = idx
	if len(g.keyIdx) > g.keyIdxHighWater {
		g.keyIdxHighWater = len(g.keyIdx)
	}
	return &g.keyStates[idx]
}

// evictKeyStatesLocked forgets an eighth of the tracked keys. Keys with
// only read state go first; a key with commit history raises the commit
// floor to its last commit. Keys under an active intent stay. Callers hold
// no key-state pointer across it.
func (g *replicatedParticipantGroup) evictKeyStatesLocked() {
	target := maxParticipantKeyStates - maxParticipantKeyStates/8
	for pass := 0; pass < 2 && len(g.keyIdx) > target; pass++ {
		for kstr, idx := range g.keyIdx {
			if len(g.keyIdx) <= target {
				break
			}
			ks := &g.keyStates[idx]
			if ks.activeIntentTxn != 0 || (pass == 0 && !ks.latestCommitted.IsEmpty()) {
				continue
			}
			g.raiseCommitFloorLocked(ks.latestCommitted)
			g.deleteKeyLocked(kstr, idx)
		}
	}
}

func (g *replicatedParticipantGroup) deleteKeyLocked(kstr string, idx uint32) {
	g.indexHistory(&g.keyStates[idx], false)
	delete(g.keyIdx, kstr)
	g.keyStates[idx] = replicatedMVCCKeyState{}
	g.freeKeySlots = append(g.freeKeySlots, idx)
}

// maybeCompactKeyStatesLocked shrinks g.keyStates, g.freeKeySlots, and g.keyIdx
// after a traffic burst whenever live occupancy drops below 25% of high-water
// above participantKeyCompactMinSlots. Must only be called while holding g.mu.Lock
// and when no *replicatedMVCCKeyState pointers are retained across the call.
func (g *replicatedParticipantGroup) maybeCompactKeyStatesLocked() bool {
	live := len(g.keyIdx)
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
		g.keyIdx = make(map[string]uint32)
		g.keyIdxHighWater = 0
		return true
	}
	newCap := max(live*2, 64)
	newStates := make([]replicatedMVCCKeyState, 0, newCap)
	newIdx := make(map[string]uint32, newCap)
	for kstr, oldIdx := range g.keyIdx {
		newIdx[kstr] = uint32(len(newStates))
		newStates = append(newStates, g.keyStates[oldIdx])
	}
	g.remapHistory(newStates, newIdx)
	g.keyStates = newStates
	g.freeKeySlots = nil
	g.keyIdx = newIdx
	g.keyIdxHighWater = len(newStates)
	return true
}

// NewReplicatedShardParticipantStore constructs a live RF3 shardservice RPC
// participant store for distributedtxn.InteractiveCoordinator.
func NewReplicatedShardParticipantStore(opts ReplicatedShardParticipantStoreOptions) (*ReplicatedShardParticipantStore, error) {
	if opts.Catalog == nil || opts.Executor == nil {
		return nil, distributedtxn.ErrInvalidConfig
	}
	tenant := bytes.Clone(opts.Tenant)
	if len(tenant) == 0 {
		tenant = []byte("default")
	}
	maxScanRows := opts.MaxScanRows
	if maxScanRows <= 0 {
		maxScanRows = defaultReplicatedParticipantMaxScanRows
	}
	maxScanBytes := opts.MaxScanBytes
	if maxScanBytes <= 0 {
		maxScanBytes = defaultReplicatedParticipantMaxScanBytes
	}
	salt := opts.InstanceSalt
	if salt == ([16]byte{}) {
		if _, err := rand.Read(salt[:]); err != nil {
			return nil, fmt.Errorf("gateway: generate participant salt: %w", err)
		}
	}
	return &ReplicatedShardParticipantStore{
		catalog:          opts.Catalog,
		executor:         opts.Executor,
		refresh:          opts.Refresh,
		authority:        opts.Authority,
		recovery:         cmp.Or(opts.RecoveryAuthority, opts.Authority),
		tenant:           tenant,
		maxScanRows:      maxScanRows,
		maxScanBytes:     maxScanBytes,
		instanceSalt:     salt,
		scratchDir:       opts.ScratchDir,
		clock:            opts.Clock,
		recoveryInterval: cmp.Or(max(opts.RecoveryInterval, 0), DefaultInteractiveRecoveryInterval),
		groups:           make(map[uint64]*replicatedParticipantGroup),
	}, nil
}

func (s *ReplicatedShardParticipantStore) getGroup(groupID uint64) *replicatedParticipantGroup {
	s.mu.RLock()
	g := s.groups[groupID]
	s.mu.RUnlock()
	return g
}

func (s *ReplicatedShardParticipantStore) getOrCreateGroup(groupID uint64) *replicatedParticipantGroup {
	if g := s.getGroup(groupID); g != nil {
		return g
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if g := s.groups[groupID]; g != nil {
		return g
	}
	g := &replicatedParticipantGroup{
		scratchDir:   s.scratchDir,
		keyIdx:       make(map[string]uint32),
		stagedTxns:   make(map[uint64]*replicatedStagedTxn),
		resolvedTxns: make(map[uint64]bool),
	}
	s.groups[groupID] = g
	return g
}

// txnCreationBegin is the creation begin an interactive transaction's
// creating commands carry. A transaction with a replicated record uses the
// record's begin, which every creation follows and every cold fence reads
// after the decision; it starts at the provisional commit timestamp and
// rises only by raiseTxnCreationBegin. Any other transaction (a single-group
// commit, which writes no record) uses its commit timestamp's wall, which
// its local fence also uses. Both are taken at commit, not at the read
// timestamp, so a transaction that ran for a long time before committing is
// not refused for its age by a group's reclaim floor.
func (s *ReplicatedShardParticipantStore) txnCreationBegin(id distributedtxn.ID, commitTS hlc.Timestamp) int64 {
	if records := s.txnRecords.Load(); records != nil {
		if begin, ok := records.beginWallFor(id); ok {
			return begin
		}
	}
	return max(commitTS.WallTime, 0)
}

// observeReclaimFloor absorbs a reclaim floor that refused one of this
// store's creations into the gateway clock, so transactions this gateway
// begins later start above it, and returns a begin wall at or above it.
func (s *ReplicatedShardParticipantStore) observeReclaimFloor(floor int64) int64 {
	now := s.nowNano()
	if s.clock != nil {
		now = max(now, s.clock.Absorb(hlc.Timestamp{WallTime: floor}).WallTime)
	}
	return max(now, floor)
}

// raiseTxnCreationBegin handles a creation of transaction id that a reclaim
// floor refused. It ratchets the clock and, when the transaction holds a
// staging record here, raises the record's begin past the floor and reports
// true: the creation is reissued with txnCreationBegin. It reports false
// when the transaction has no record (the caller retries at a later commit
// timestamp) and an error when the record has left staging.
func (s *ReplicatedShardParticipantStore) raiseTxnCreationBegin(
	ctx context.Context,
	id distributedtxn.ID,
	floor int64,
) (bool, error) {
	now := s.observeReclaimFloor(floor)
	records := s.txnRecords.Load()
	if records == nil {
		return false, nil
	}
	if _, ok := records.beginWallFor(id); !ok {
		return false, nil
	}
	if _, err := records.raiseBegin(ctx, id, floor, now); err != nil {
		return false, err
	}
	return true, nil
}

func (s *ReplicatedShardParticipantStore) nowNano() int64 {
	if s != nil && s.nowFn != nil {
		return s.nowFn().UnixNano()
	}
	return time.Now().UnixNano()
}

func (s *ReplicatedShardParticipantStore) effectiveTxnReadMaxAge() time.Duration {
	if s != nil && s.txnReadMaxAge > 0 {
		return s.txnReadMaxAge
	}
	return defaultParticipantTxnReadMaxAge
}

func (s *ReplicatedShardParticipantStore) cachedScanSQL(table string, pkCols []string) string {
	pkKey := ""
	if len(pkCols) == 1 {
		pkKey = pkCols[0]
	} else {
		pkKey = strings.Join(pkCols, "\x00")
	}
	key := scanSQLKey{table: table, pkCol: pkKey}
	s.mu.RLock()
	if s.scanSQLCache != nil {
		if q, ok := s.scanSQLCache[key]; ok {
			s.mu.RUnlock()
			return q
		}
	}
	s.mu.RUnlock()
	var q string
	if len(pkCols) == 1 {
		q = "SELECT " + pkCols[0] + " FROM " + table
	} else {
		var sb strings.Builder
		sb.WriteString("SELECT ")
		for i, col := range pkCols {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(quoteSQLIdentifier(col))
		}
		sb.WriteString(" FROM ")
		sb.WriteString(quoteSQLIdentifier(table))
		q = sb.String()
	}
	s.mu.Lock()
	if s.scanSQLCache != nil {
		if existing, ok := s.scanSQLCache[key]; ok {
			s.mu.Unlock()
			return existing
		}
	}
	if s.scanSQLCache == nil || len(s.scanSQLCache) >= maxParticipantScanSQLCacheEntries {
		// Reallocate on overflow so dropped/split tables never retain unbounded
		// SQL strings or oversized map bucket arrays.
		s.scanSQLCache = make(map[scanSQLKey]string, 16)
	}
	s.scanSQLCache[key] = q
	s.mu.Unlock()
	return q
}

// PendingIntentCount returns the number of locally tracked unresolved write
// intents on groupID.
func (s *ReplicatedShardParticipantStore) PendingIntentCount(groupID uint64) int {
	g := s.getGroup(groupID)
	if g == nil {
		return 0
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	total := 0
	for _, st := range g.stagedTxns {
		total += len(st.intents)
	}
	return total
}

func (s *ReplicatedShardParticipantStore) withAuthority(ctx context.Context) (context.Context, error) {
	if ctx == nil {
		return nil, ErrReplicatedUnauthorized
	}
	if _, ok := serviceauthz.FromContext(ctx); ok {
		return ctx, nil
	}
	if s.authority != (serviceauthz.Authority{}) {
		return serviceauthz.WithAuthority(ctx, s.authority)
	}
	return ctx, nil
}

func (s *ReplicatedShardParticipantStore) deriveTxnID(txnID uint64) distributedtxn.ID {
	return s.deriveDomainTxnID(replicatedParticipantTxnIDDomain, txnID)
}

func (s *ReplicatedShardParticipantStore) deriveReadValidateTxnID(txnID uint64) distributedtxn.ID {
	return s.deriveDomainTxnID(replicatedParticipantReadValTxnIDDomain, txnID)
}

func (s *ReplicatedShardParticipantStore) deriveDomainTxnID(domain string, txnID uint64) distributedtxn.ID {
	var stackBuf [64]byte
	var buf []byte
	if need := len(domain) + 16 + 8; need <= len(stackBuf) {
		buf = stackBuf[:need]
	} else {
		buf = make([]byte, need)
	}
	off := copy(buf, domain)
	off += copy(buf[off:], s.instanceSalt[:])
	binary.LittleEndian.PutUint64(buf[off:], txnID)
	sum := sha256.Sum256(buf)
	var id distributedtxn.ID
	copy(id[:], sum[:])
	if id.IsZero() {
		id[0] = 1
	}
	return id
}

// SetGCHorizon gives the store the coordinator's MVCC GC horizon, which
// must not settle or call back into the store: the store calls it with a
// group lock held, from the write path, every 1024 operations of a group.
// That amortized pass is the store's only version GC; there is no ticker.
func (s *ReplicatedShardParticipantStore) SetGCHorizon(horizon func(retention time.Duration) hlc.Timestamp) {
	if horizon == nil {
		s.gcHorizon.Store(nil)
		return
	}
	s.gcHorizon.Store(&horizon)
}

func (s *ReplicatedShardParticipantStore) setTxnRecords(records *ReplicatedDecisionStore) {
	s.txnRecords.Store(records)
}

// RenewTxnRecordIfDue renews the lease of transaction id's interactive
// record inline when a third of the lease has passed since its last
// renewal. Staging paths call it on every command they send, so a long
// phase 1 keeps its lease from its own traffic, with no timer. It is a map
// probe and a clock read when nothing is due.
func (s *ReplicatedShardParticipantStore) RenewTxnRecordIfDue(ctx context.Context, id distributedtxn.ID) {
	if records := s.txnRecords.Load(); records != nil {
		records.renewIfDue(ctx, id)
	}
}

// targetCoordinator returns the route a target of transaction id names as
// its coordinator: the anchor group holding its interactive record, or the
// target's own group when the decision is not replicated (single-group and
// fast paths).
func (s *ReplicatedShardParticipantStore) targetCoordinator(
	snap *Snapshot,
	id distributedtxn.ID,
	route ReplicatedRoute,
	groupID uint64,
) (ReplicatedRoute, error) {
	records := s.txnRecords.Load()
	if records == nil {
		return route, nil
	}
	anchor, ok := records.anchorFor(id)
	if !ok || anchor == groupID {
		return route, nil
	}
	return s.resolveRoute(snap, anchor)
}

func (s *ReplicatedShardParticipantStore) setBeforeProposeHook(hook participantProposeHook) {
	if hook == nil {
		s.beforePropose.Store(nil)
		return
	}
	s.beforePropose.Store(&hook)
}

func (s *ReplicatedShardParticipantStore) invokeBeforePropose(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
	if hook := s.beforePropose.Load(); hook != nil && *hook != nil {
		(*hook)(op, groupID, cmd)
	}
}

func (s *ReplicatedShardParticipantStore) deriveExecutionPinDigest(id distributedtxn.ID) distributedtxn.Digest {
	var buf [len(replicatedParticipantPinDomain) + len(distributedtxn.ID{})]byte
	off := copy(buf[:], replicatedParticipantPinDomain)
	copy(buf[off:], id[:])
	sum := sha256.Sum256(buf[:])
	if sum == ([sha256.Size]byte{}) {
		sum[0] = 1
	}
	return distributedtxn.Digest(sum)
}

func (s *ReplicatedShardParticipantStore) deriveRetryHome(id distributedtxn.ID, op distributedtxn.ReplicatedOperation) replication.RetryHome {
	var buf [len(replicatedParticipantRetryDomain) + len(distributedtxn.ID{}) + 1]byte
	off := copy(buf[:], replicatedParticipantRetryDomain)
	off += copy(buf[off:], id[:])
	buf[off] = byte(op)
	sum := sha256.Sum256(buf[:])
	var home replication.RetryHome
	copy(home[:], sum[:len(home)])
	return home
}

func (s *ReplicatedShardParticipantStore) catalogIndexFor(snap *Snapshot) *replicatedParticipantCatalogIndex {
	if snap == nil {
		return nil
	}
	gen := snap.Generation()
	if cur := s.catalogIndex.Load(); cur != nil && cur.generation == gen {
		return cur
	}
	count := snap.ReplicatedRouteCount()
	routes := make(map[uint64]ReplicatedRoute, count)
	groups := make(map[[16]byte]uint64, count)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	for i := 0; i < count; i++ {
		route, ok := snap.ReplicatedRouteAt(i, replicas[:0])
		if !ok {
			continue
		}
		route.Replicas = slices.Clone(route.Replicas)
		key := DistributedShardGroupID(route.Distribution, route.Shard)
		routes[key] = route
		groups[route.Group.GroupID] = key
	}
	rawProfiles := snap.replicatedTableProfiles()
	profiles := make(map[string]replicatedParticipantTableInfo, len(rawProfiles))
	for _, profile := range rawProfiles {
		if _, spec, manifest, ok := snap.plannerTableFor(profile.Table); ok && manifest != nil {
			profiles[profile.Table] = replicatedParticipantTableInfo{
				profile:  profile,
				spec:     spec,
				manifest: manifest,
			}
		}
	}
	next := &replicatedParticipantCatalogIndex{
		generation: gen,
		routes:     routes,
		groups:     groups,
		profiles:   profiles,
	}
	s.catalogIndex.Store(next)
	return next
}

func (s *ReplicatedShardParticipantStore) resolveRoute(snap *Snapshot, groupID uint64) (ReplicatedRoute, error) {
	if snap == nil {
		return ReplicatedRoute{}, ErrNoCatalog
	}
	if idx := s.catalogIndexFor(snap); idx != nil {
		if route, ok := idx.routes[groupID]; ok {
			return route, nil
		}
	}
	return ReplicatedRoute{}, fmt.Errorf("%w: group %d not found in catalog", ErrReplicatedRoute, groupID)
}

func (s *ReplicatedShardParticipantStore) resolveTableProfile(snap *Snapshot, table string) (ReplicatedTableProfile, distribution.DistributionSpec, *distribution.Manifest, error) {
	if snap == nil {
		return ReplicatedTableProfile{}, distribution.DistributionSpec{}, nil, ErrNoCatalog
	}
	if idx := s.catalogIndexFor(snap); idx != nil {
		if info, ok := idx.profiles[table]; ok {
			return info.profile, info.spec, info.manifest, nil
		}
	}
	return ReplicatedTableProfile{}, distribution.DistributionSpec{}, nil, fmt.Errorf("%w: table %q has no replicated profile", ErrReplicatedTableRoute, table)
}

func (s *ReplicatedShardParticipantStore) maybeRefresh(ctx context.Context, staleSnap *Snapshot, err error) (*Snapshot, bool) {
	if s.refresh == nil || staleSnap == nil || !isStaleReplicatedFenceError(err) {
		return nil, false
	}
	next, refreshErr := s.refresh(ctx, staleSnap.Generation())
	if refreshErr != nil || next == nil || next.Generation() <= staleSnap.Generation() {
		return nil, false
	}
	return next, true
}

func isStaleReplicatedFenceError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrStaleGeneration) || errors.Is(err, raftservice.ErrServingFence) {
		return true
	}
	var refusal *ReplicatedRefusalError
	if errors.As(err, &refusal) {
		return refusal.Code == shardservice.ReplicatedRefusalStaleFence
	}
	return false
}

// isReplicatedResourceRefusal reports a state-free memory, disk or frame
// budget refusal. The shard refused the command before admission, so a
// one-phase commit it carried definitely did not commit.
func isReplicatedResourceRefusal(err error) bool {
	var refusal *ReplicatedRefusalError
	return errors.As(err, &refusal) && refusal.Code.ResourcePressure()
}

func isReplicatedWriteConflictRefusal(err error) bool {
	var refusal *ReplicatedRefusalError
	if !errors.As(err, &refusal) {
		return false
	}
	return refusal.Code == shardservice.ReplicatedRefusalDeterministic &&
		(refusal.Outcome.Code == raftserve.OutcomeCompletionNotFound ||
			refusal.Outcome.Code == raftserve.OutcomeRequestConflict)
}

func (s *ReplicatedShardParticipantStore) resolveScalarForKey(
	spec distribution.DistributionSpec,
	manifest *distribution.Manifest,
	route ReplicatedRoute,
	pk string,
	hint replicatedKeyKind,
) (primary distribution.Scalar, fallback *distribution.Scalar, err error) {
	if hint == replicatedKeyKindString {
		return distribution.NewString(pk), nil, nil
	}
	numScalar, numErr := distribution.NewNumber(pk)
	if hint == replicatedKeyKindNumber && numErr == nil {
		return numScalar, nil, nil
	}
	strScalar := distribution.NewString(pk)
	if numErr != nil {
		return strScalar, nil, nil
	}
	// pk is syntactically a valid number, so disambiguate using shard routing.
	mapper := distribution.NewNativeMapperWithBucketBits(spec.Arity, spec.EffectiveBucketBits())
	numRoutes := scalarRoutesToShard(mapper, manifest, numScalar, route.Shard)
	strRoutes := scalarRoutesToShard(mapper, manifest, strScalar, route.Shard)
	if numRoutes && !strRoutes {
		return numScalar, nil, nil
	}
	if strRoutes && !numRoutes {
		return strScalar, nil, nil
	}
	return numScalar, &strScalar, nil
}

func scalarRoutesToShard(
	mapper *distribution.NativeMapper,
	manifest *distribution.Manifest,
	scalar distribution.Scalar,
	shard distribution.ShardID,
) bool {
	var tuple [1]distribution.Scalar
	tuple[0] = scalar
	point, err := mapper.PointFor(tuple[:])
	if err != nil {
		return false
	}
	target, ok := manifest.ResolvePointTarget(point)
	return ok && target.Shard == shard
}

// A batch keeps encoded keys in bounded blocks. Returned slices remain
// valid when the next block is allocated and cannot grow into a neighbor.
type scalarKeyBlock []byte

func (block *scalarKeyBlock) encode(scalar distribution.Scalar) ([]byte, error) {
	var buf [replication.MaxMutationKeyBytes]byte
	key, ok := appendReplicatedSQLScalarKey(buf[:0], scalar)
	if !ok || len(key) == 0 {
		return nil, ErrReplicatedTransaction
	}
	if block == nil {
		return bytes.Clone(key), nil
	}
	if len(*block) < len(key) {
		*block = make([]byte, max(1024, len(key)))
	}
	out := (*block)[:len(key):len(key)]
	copy(out, key)
	*block = (*block)[len(key):]
	return out, nil
}

func encodeOrderedScalarKey(scalar distribution.Scalar) ([]byte, error) {
	return (*scalarKeyBlock)(nil).encode(scalar)
}

func (s *ReplicatedShardParticipantStore) readPointFromShard(
	ctx context.Context,
	groupID uint64,
	table string,
	pk string,
	orderedKeyArg []byte,
	hint replicatedKeyKind,
) (pt ReplicatedPointResult, discoveredKind replicatedKeyKind, err error) {
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return ReplicatedPointResult{}, replicatedKeyKindUnknown, err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return ReplicatedPointResult{}, replicatedKeyKindUnknown, ErrNoCatalog
	}
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return ReplicatedPointResult{}, replicatedKeyKindUnknown, routeErr
		}
		profile, spec, manifest, profErr := s.resolveTableProfile(snap, table)
		if profErr != nil {
			return ReplicatedPointResult{}, replicatedKeyKindUnknown, profErr
		}
		if len(orderedKeyArg) > 0 {
			res, readErr := s.executor.ReadPoint(authCtx, route, ReplicatedPointRead{
				Relation:       profile.Relation,
				Key:            orderedKeyArg,
				MinimumApplied: 1,
				MaxValueBytes:  profile.MaxDocumentBytes,
				Linearizable:   true,
			})
			if readErr != nil {
				if next, ok := s.maybeRefresh(authCtx, snap, readErr); ok {
					snap = next
					continue
				}
				return ReplicatedPointResult{}, replicatedKeyKindUnknown, readErr
			}
			return res, replicatedKeyKindUnknown, nil
		}
		primary, fallback, scErr := s.resolveScalarForKey(spec, manifest, route, pk, hint)
		if scErr != nil {
			return ReplicatedPointResult{}, replicatedKeyKindUnknown, scErr
		}
		orderedKey, keyErr := encodeOrderedScalarKey(primary)
		if keyErr != nil {
			return ReplicatedPointResult{}, replicatedKeyKindUnknown, keyErr
		}
		res, readErr := s.executor.ReadPoint(authCtx, route, ReplicatedPointRead{
			Relation:       profile.Relation,
			Key:            orderedKey,
			MinimumApplied: 1,
			MaxValueBytes:  profile.MaxDocumentBytes,
			Linearizable:   true,
		})
		if readErr != nil {
			if next, ok := s.maybeRefresh(authCtx, snap, readErr); ok {
				snap = next
				continue
			}
			return ReplicatedPointResult{}, replicatedKeyKindUnknown, readErr
		}
		if res.Found {
			kind := replicatedKeyKindString
			if primary.Kind() == distribution.KindNumber {
				kind = replicatedKeyKindNumber
			}
			return res, kind, nil
		}
		if fallback != nil {
			fbKey, fbErr := encodeOrderedScalarKey(*fallback)
			if fbErr == nil {
				fbRes, fbReadErr := s.executor.ReadPoint(authCtx, route, ReplicatedPointRead{
					Relation:       profile.Relation,
					Key:            fbKey,
					MinimumApplied: 1,
					MaxValueBytes:  profile.MaxDocumentBytes,
					Linearizable:   true,
				})
				if fbReadErr != nil {
					if next, ok := s.maybeRefresh(authCtx, snap, fbReadErr); ok {
						snap = next
						continue
					}
					return ReplicatedPointResult{}, replicatedKeyKindUnknown, fbReadErr
				}
				if fbRes.Found {
					return fbRes, replicatedKeyKindString, nil
				}
			}
		}
		return res, hint, nil
	}
	return ReplicatedPointResult{}, replicatedKeyKindUnknown, ErrStaleGeneration
}

// ReadMVCC implements distributedtxn.ParticipantStore by executing a live RF3
// leader point read and evaluating global HLC MVCC visibility and active intent
// conflicts.
func (s *ReplicatedShardParticipantStore) ReadMVCC(
	ctx context.Context,
	groupID uint64,
	key []byte,
	cut hlc.ReadCut,
	readerTxnID uint64,
) (distributedtxn.ParticipantReadResult, error) {
	if err := ctx.Err(); err != nil {
		return distributedtxn.ParticipantReadResult{}, err
	}
	isGidx := isDistributedGlobalIndexKey(key)
	table, raw, isOrdered, ok := DecodeDistributedKeyAny(key)
	if !ok && !isGidx {
		return distributedtxn.ParticipantReadResult{}, fmt.Errorf("gateway: invalid distributed key %q", key)
	}
	g := s.getOrCreateGroup(groupID)

	var hint replicatedKeyKind
	g.mu.RLock()
	if ks := g.lookupKey(key); ks != nil {
		hint = ks.scalarKind
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != readerTxnID {
			if cut.Classify(ks.activeIntentTS) != hlc.ReadInvisible {
				conflictTxn := ks.activeIntentTxn
				conflictTS := ks.activeIntentTS
				g.mu.RUnlock()
				return distributedtxn.ParticipantReadResult{
					IntentConflict: true,
					ConflictTxnID:  conflictTxn,
					VersionTS:      conflictTS,
				}, nil
			}
		}
	}
	g.mu.RUnlock()

	var (
		pt             ReplicatedPointResult
		discoveredKind replicatedKeyKind
		err            error
	)
	if isGidx {
		pt, err = s.readPointGlobalIndexFromShard(ctx, groupID, key)
	} else if isOrdered {
		pt, discoveredKind, err = s.readPointFromShard(ctx, groupID, table, "", raw, hint)
	} else {
		pt, discoveredKind, err = s.readPointFromShard(ctx, groupID, table, string(raw), nil, hint)
	}
	if err != nil {
		if errors.Is(err, ErrReplicatedReadIntentActive) {
			s.settleIntentConflict(ctx, groupID, err)
			var conflictTxn uint64
			var conflictTS hlc.Timestamp
			g.mu.RLock()
			if ks := g.lookupKey(key); ks != nil && ks.activeIntentTxn != 0 {
				conflictTxn = ks.activeIntentTxn
				conflictTS = ks.activeIntentTS
			}
			g.mu.RUnlock()
			return distributedtxn.ParticipantReadResult{
				IntentConflict: true,
				ConflictTxnID:  conflictTxn,
				VersionTS:      conflictTS,
			}, nil
		}
		return distributedtxn.ParticipantReadResult{}, err
	}

	nowNano := s.nowNano()
	g.mu.Lock()
	defer func() {
		s.maybeAmortizedGCLocked(g)
		g.mu.Unlock()
	}()
	ks := g.readKeyStateLocked(key, discoveredKind, cut.ReadTS)
	if restart, ok := g.floorRestartLocked(cut); ok {
		return restart, nil
	}
	if ks.activeIntentTxn != 0 && ks.activeIntentTxn != readerTxnID {
		if cut.Classify(ks.activeIntentTS) != hlc.ReadInvisible {
			return distributedtxn.ParticipantReadResult{
				IntentConflict: true,
				ConflictTxnID:  ks.activeIntentTxn,
				VersionTS:      ks.activeIntentTS,
			}, nil
		}
	}
	if !ks.latestCommitted.IsEmpty() {
		decision := cut.Classify(ks.latestCommitted)
		if decision == hlc.ReadUncertainRestart {
			return distributedtxn.ParticipantReadResult{
				Decision:  hlc.ReadUncertainRestart,
				VersionTS: ks.latestCommitted,
			}, nil
		}
		if decision == hlc.ReadInvisible {
			// A newer transaction committed after cut.ReadTS; serve the historical
			// snapshot version visible at cut.
			res := ks.chain.Read(cut, readerTxnID)
			if res.Decision == hlc.ReadUncertainRestart {
				return distributedtxn.ParticipantReadResult{
					Decision:  hlc.ReadUncertainRestart,
					VersionTS: res.Entry.TS,
				}, nil
			}
			if !res.Found {
				g.recordTxnReadLocked(readerTxnID, key, false, nil, ks.scalarKind, nowNano)
				return distributedtxn.ParticipantReadResult{
					Decision:  hlc.ReadVisible,
					Found:     false,
					VersionTS: res.Entry.TS,
				}, nil
			}
			g.recordTxnReadLocked(readerTxnID, key, true, res.Entry.Value, ks.scalarKind, nowNano)
			return distributedtxn.ParticipantReadResult{
				Decision:  hlc.ReadVisible,
				Found:     true,
				Value:     bytes.Clone(res.Entry.Value),
				VersionTS: res.Entry.TS,
			}, nil
		}
	}
	if !pt.Found {
		g.recordTxnReadLocked(readerTxnID, key, false, nil, ks.scalarKind, nowNano)
		return distributedtxn.ParticipantReadResult{
			Decision: hlc.ReadVisible,
			Found:    false,
		}, nil
	}
	g.recordTxnReadLocked(readerTxnID, key, true, pt.Value, ks.scalarKind, nowNano)
	return distributedtxn.ParticipantReadResult{
		Decision: hlc.ReadVisible,
		Found:    true,
		Value:    bytes.Clone(pt.Value),
	}, nil
}

// ReadMVCCBatch implements distributedtxn.ParticipantBatchReader by batching
// multiple keys in one group through ReadPointBatch instead of N+1 point RPCs.
func (s *ReplicatedShardParticipantStore) ReadMVCCBatch(
	ctx context.Context,
	groupID uint64,
	keys [][]byte,
	cut hlc.ReadCut,
	readerTxnID uint64,
) ([]distributedtxn.ParticipantReadResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) == 1 {
		res, err := s.ReadMVCC(ctx, groupID, keys[0], cut, readerTxnID)
		if err != nil {
			return nil, err
		}
		return []distributedtxn.ParticipantReadResult{res}, nil
	}
	g := s.getOrCreateGroup(groupID)
	results := make([]distributedtxn.ParticipantReadResult, len(keys))
	queries := make([]replicatedPointBatchQuery, 0, len(keys))
	queryIdx := make([]int, 0, len(keys))

	g.mu.RLock()
	for i, key := range keys {
		table, raw, isOrdered, ok := DecodeDistributedKeyAny(key)
		if !ok && !isDistributedGlobalIndexKey(key) {
			g.mu.RUnlock()
			return nil, fmt.Errorf("gateway: invalid distributed key %q", key)
		}
		var hint replicatedKeyKind
		if ks := g.lookupKey(key); ks != nil {
			hint = ks.scalarKind
			if ks.activeIntentTxn != 0 && ks.activeIntentTxn != readerTxnID &&
				cut.Classify(ks.activeIntentTS) != hlc.ReadInvisible {
				results[i] = distributedtxn.ParticipantReadResult{
					IntentConflict: true,
					ConflictTxnID:  ks.activeIntentTxn,
					VersionTS:      ks.activeIntentTS,
				}
				continue
			}
		}
		q := replicatedPointBatchQuery{key: key, table: table, hint: hint}
		if isOrdered {
			q.orderedKey = raw
		} else {
			q.pk = string(raw)
		}
		queries = append(queries, q)
		queryIdx = append(queryIdx, i)
	}
	g.mu.RUnlock()

	if len(queries) == 0 {
		return results, nil
	}
	answers, err := s.readPointsBatchFromShard(ctx, groupID, queries)
	if err != nil {
		if errors.Is(err, ErrReplicatedReadIntentActive) {
			s.settleIntentConflict(ctx, groupID, err)
			// Signal intent conflict on unresolved keys so caller falls back per-key.
			for _, idx := range queryIdx {
				results[idx] = distributedtxn.ParticipantReadResult{IntentConflict: true}
			}
			return results, nil
		}
		return nil, err
	}

	nowNano := s.nowNano()
	g.mu.Lock()
	defer func() {
		s.maybeAmortizedGCLocked(g)
		g.mu.Unlock()
	}()
	for j, ans := range answers {
		idx := queryIdx[j]
		key := keys[idx]
		ks := g.readKeyStateLocked(key, ans.discoveredKind, cut.ReadTS)
		if restart, ok := g.floorRestartLocked(cut); ok {
			results[idx] = restart
			continue
		}
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != readerTxnID &&
			cut.Classify(ks.activeIntentTS) != hlc.ReadInvisible {
			results[idx] = distributedtxn.ParticipantReadResult{
				IntentConflict: true,
				ConflictTxnID:  ks.activeIntentTxn,
				VersionTS:      ks.activeIntentTS,
			}
			continue
		}
		if !ks.latestCommitted.IsEmpty() {
			decision := cut.Classify(ks.latestCommitted)
			if decision == hlc.ReadUncertainRestart {
				results[idx] = distributedtxn.ParticipantReadResult{
					Decision:  hlc.ReadUncertainRestart,
					VersionTS: ks.latestCommitted,
				}
				continue
			}
			if decision == hlc.ReadInvisible {
				res := ks.chain.Read(cut, readerTxnID)
				if res.Decision == hlc.ReadUncertainRestart {
					results[idx] = distributedtxn.ParticipantReadResult{
						Decision:  hlc.ReadUncertainRestart,
						VersionTS: res.Entry.TS,
					}
					continue
				}
				if !res.Found {
					g.recordTxnReadLocked(readerTxnID, key, false, nil, ks.scalarKind, nowNano)
					results[idx] = distributedtxn.ParticipantReadResult{
						Decision:  hlc.ReadVisible,
						Found:     false,
						VersionTS: res.Entry.TS,
					}
					continue
				}
				g.recordTxnReadLocked(readerTxnID, key, true, res.Entry.Value, ks.scalarKind, nowNano)
				results[idx] = distributedtxn.ParticipantReadResult{
					Decision:  hlc.ReadVisible,
					Found:     true,
					Value:     bytes.Clone(res.Entry.Value),
					VersionTS: res.Entry.TS,
				}
				continue
			}
		}
		if !ans.pt.Found {
			g.recordTxnReadLocked(readerTxnID, key, false, nil, ks.scalarKind, nowNano)
			results[idx] = distributedtxn.ParticipantReadResult{
				Decision: hlc.ReadVisible,
				Found:    false,
			}
			continue
		}
		g.recordTxnReadLocked(readerTxnID, key, true, ans.pt.Value, ks.scalarKind, nowNano)
		results[idx] = distributedtxn.ParticipantReadResult{
			Decision: hlc.ReadVisible,
			Found:    true,
			Value:    bytes.Clone(ans.pt.Value),
		}
	}
	return results, nil
}

type participantScan struct {
	table  string
	pkCols []string
	resp   *shardservice.ShardResponse
}

func (s *ReplicatedShardParticipantStore) scanParticipant(ctx context.Context, groupID uint64, prefix, after []byte, limit int) (participantScan, error) {
	if err := ctx.Err(); err != nil {
		return participantScan{}, err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return participantScan{}, err
	}
	table := strings.TrimSuffix(string(prefix), "\x00")
	if table == "" {
		return participantScan{}, fmt.Errorf("gateway: invalid table scan prefix %q", prefix)
	}
	snap := s.catalog.Current()
	if snap == nil {
		return participantScan{}, ErrNoCatalog
	}

	var (
		resp   *shardservice.ShardResponse
		pkCols []string
	)
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return participantScan{}, routeErr
		}
		profile, _, _, profErr := s.resolveTableProfile(snap, table)
		if profErr != nil {
			return participantScan{}, profErr
		}
		pkCols = tablePrimaryKeyColumns(profile.PrimaryKeys)
		if len(pkCols) == 0 {
			pkCols = []string{"id"}
		}
		req := &shardservice.ShardRequest{
			Distribution:         route.Distribution,
			Shard:                route.Shard,
			AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
			OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
			ExecutionMode:        shardservice.ExecutionReadOnly,
			ReadPolicy:           shardservice.ReadStrong,
			SQL:                  s.cachedScanSQL(table, pkCols),
			MaxRows:              uint64(s.maxScanRows),
			MaxResultBytes:       uint64(s.maxScanBytes),
		}
		// A page runs against the statement's deadline (statement_timeout),
		// or none, like a routed read: the shard bounds its execution, and
		// the attempt timeout bounds only transport and admission around
		// it, so a page still making progress on a loaded shard is never
		// cut at a fixed age and retried from the start.
		req.Deadline, _ = statementDeadline(ctx)
		if limit > 0 {
			if err := bindParticipantPage(req, table, pkCols, after, limit); err != nil {
				return participantScan{}, err
			}
		}
		var queryErr error
		resp, queryErr = s.executor.QuerySQL(authCtx, route, req)
		if queryErr != nil {
			if next, ok := s.maybeRefresh(authCtx, snap, queryErr); ok {
				snap = next
				continue
			}
			if errors.Is(queryErr, ErrReplicatedReadIntentActive) {
				s.settleIntentConflict(ctx, groupID, queryErr)
				return participantScan{}, &distributedtxn.WriteConflictError{
					GroupID: groupID,
					Key:     bytes.Clone(prefix),
				}
			}
			return participantScan{}, queryErr
		}
		break
	}
	if resp == nil {
		return participantScan{}, ErrStaleGeneration
	}
	if resp.Kind == shardservice.ResponseError {
		return participantScan{}, shardError(resp)
	}

	return participantScan{table, pkCols, resp}, nil
}
func tablePrimaryKeyColumn(pkPointer string) string {
	if pkPointer == "" {
		return "id"
	}
	col := strings.TrimPrefix(pkPointer, "/")
	if strings.Contains(col, "~") {
		col = strings.ReplaceAll(strings.ReplaceAll(col, "~1", "/"), "~0", "~")
	}
	return col
}

func decodeJSONPrimaryKeyCell(raw []byte) (string, replicatedKeyKind, error) {
	var entries [8]vibejson.IndexEntry
	idx, err := vibejson.BuildIndex(raw, entries[:])
	if err != nil {
		return "", replicatedKeyKindUnknown, err
	}
	val := idx.Root().Raw()
	switch val.Kind() {
	case jsondoc.String:
		if b, ok := val.StringBytes(); ok {
			return string(b), replicatedKeyKindString, nil
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			return "", replicatedKeyKindUnknown, fmt.Errorf("gateway: invalid string primary key cell")
		}
		return string(decoded), replicatedKeyKindString, nil
	case jsondoc.Number:
		if text, ok := val.NumberText(); ok {
			return text, replicatedKeyKindNumber, nil
		}
		return "", replicatedKeyKindUnknown, fmt.Errorf("gateway: invalid numeric primary key cell")
	default:
		return "", replicatedKeyKindUnknown, fmt.Errorf("gateway: unsupported primary key cell kind %v", val.Kind())
	}
}

type targetMutationBuildMeta struct {
	hasReadChecks          bool
	hasObservedWriteChecks bool
	hasObservedAbsentPut   bool
	fallbackReadKeys       [][]byte
}

type relationBatchKey struct {
	rel replication.RelationID
	key string
}

func estimatedMutationWireBytes(mut replication.Mutation) int {
	const mutationHeaderWireBytes = 8
	n := mutationHeaderWireBytes + len(mut.Key) + len(mut.Value)
	switch mut.Kind {
	case replication.MutationCheckDigestEqual, replication.MutationDeleteDigestEqual, replication.MutationPutDigestEqual:
		n += replication.MutationDigestCompareBytes
	}
	return n
}

func canAddIntentBuckets(
	scopes []distributedtxn.IntentScope,
	seenBuckets map[uint32]struct{},
	buckets []uint32,
) bool {
	newCount := 0
	for i, b := range buckets {
		if _, exists := seenBuckets[b]; exists {
			continue
		}
		dup := false
		for j := 0; j < i; j++ {
			if buckets[j] == b {
				dup = true
				break
			}
		}
		if !dup {
			newCount++
		}
	}
	if newCount == 0 || len(seenBuckets)+newCount <= distributedtxn.MaxIntentScopes {
		return true
	}
	candidate := make([]distributedtxn.IntentScope, len(scopes), len(scopes)+newCount)
	copy(candidate, scopes)
	for _, b := range buckets {
		if _, exists := seenBuckets[b]; !exists {
			candidate = append(candidate, distributedtxn.IntentScope{Start: b, End: b + 1})
		}
	}
	return len(coalesceIntentScopes(candidate)) <= distributedtxn.MaxIntentScopes
}

// The returned mutations and scalar-kind map borrow immutable intent
// bytes. Streamed callers serialize before chunk reuse. StageIntents
// owns the entire batch through resolution.
func (s *ReplicatedShardParticipantStore) buildTargetMutations(
	snap *Snapshot,
	groupID uint64,
	route ReplicatedRoute,
	intents []distributedtxn.WriteIntent,
	readKeys [][]byte,
	txnReads *txnReadLog,
	g *replicatedParticipantGroup,
	preImages map[string]replicatedPreImage,
) ([]replication.RelationMutationBatch, []distributedtxn.IntentScope, uint8, map[string]replicatedKeyKind, targetMutationBuildMeta, error) {
	if err := txnReads.err(); err != nil {
		return nil, nil, 0, nil, targetMutationBuildMeta{}, err
	}
	byRelation := make(map[replication.RelationID][]replication.Mutation)
	scopes := make([]distributedtxn.IntentScope, 0, len(intents)+len(readKeys))
	seenBuckets := make(map[uint32]struct{}, len(intents)+len(readKeys))
	scalarKinds := make(map[string]replicatedKeyKind, len(intents))
	checkKeys := readKeys
	if txnReads != nil && !txnReads.noLockedChecks {
		txnReads.forEachLocked(func(key []byte) {
			if len(checkKeys) == len(readKeys) {
				checkKeys = make([][]byte, len(readKeys), len(readKeys)+4)
				copy(checkKeys, readKeys)
			}
			checkKeys = append(checkKeys, bytes.Clone(key))
		})
	}
	// Only read assertions need relation deduplication. Deletes also
	// need multiplicities before an observed miss can become a check.
	var seenRelKeys map[relationBatchKey]struct{}
	if len(checkKeys) != 0 {
		seenRelKeys = make(map[relationBatchKey]struct{}, len(intents)+len(checkKeys))
	}
	var writeCounts map[string]int
	for _, intent := range intents {
		if len(checkKeys) != 0 || intent.Op == distributedtxn.WriteOpDelete {
			writeCounts = make(map[string]int, len(intents))
			for _, write := range intents {
				writeCounts[string(write.Key)]++
			}
			break
		}
	}
	var (
		bucketBits     uint8
		haveBits       bool
		totalMutations int
		estimatedBytes int
		meta           targetMutationBuildMeta
	)

	// A scalar is consumed by key encoding and routing before the next
	// iteration. Reuse its index and the last compiled path across the batch.
	var entries [64]vibejson.IndexEntry
	var pointer vibejson.CompiledPointer
	var path string
	var compiled bool
	var keys *scalarKeyBlock
	if len(intents) > 1 {
		keys = new(scalarKeyBlock)
	}
	for _, intent := range intents {
		if isDistributedGlobalIndexKey(intent.Key) {
			var gidxReads map[string]observedKeySnapshot
			if obs, hasObs := txnReads.lookup(intent.Key); hasObs {
				gidxReads = map[string]observedKeySnapshot{string(intent.Key): obs}
			}
			rel, mut, b32, bits, observedCheck, gErr := s.buildGlobalIndexTargetMutation(snap, intent, gidxReads, preImages)
			if gErr != nil {
				return nil, nil, 0, nil, targetMutationBuildMeta{}, gErr
			}
			if !haveBits {
				bucketBits = bits
				haveBits = true
			} else if bucketBits != bits {
				return nil, nil, 0, nil, targetMutationBuildMeta{}, ErrReplicatedTransaction
			}
			scopes = append(scopes, distributedtxn.IntentScope{Start: b32, End: b32 + 1})
			seenBuckets[b32] = struct{}{}
			byRelation[rel] = append(byRelation[rel], mut)
			if seenRelKeys != nil {
				seenRelKeys[relationBatchKey{rel: rel, key: string(mut.Key)}] = struct{}{}
			}
			totalMutations++
			estimatedBytes += estimatedMutationWireBytes(mut)
			if observedCheck {
				meta.hasObservedWriteChecks = true
			}
			continue
		}
		table, raw, isOrdered, ok := splitDistributedKey(intent.Key)
		if !ok {
			return nil, nil, 0, nil, targetMutationBuildMeta{}, fmt.Errorf("gateway: invalid distributed intent key %q", intent.Key)
		}
		profile, spec, manifest, err := s.resolveTableProfile(snap, table)
		if err != nil {
			return nil, nil, 0, nil, targetMutationBuildMeta{}, err
		}
		bits := spec.EffectiveBucketBits()
		if !haveBits {
			bucketBits = bits
			haveBits = true
		} else if bucketBits != bits {
			return nil, nil, 0, nil, targetMutationBuildMeta{}, ErrReplicatedTransaction
		}

		keyStr := byteview.String(intent.Key)
		obs, hasObs := txnReads.lookup(intent.Key)

		var (
			orderedKey []byte
			point      distribution.KeyspacePoint
		)
		if isOrdered {
			orderedKey = bytes.Clone(raw)
			if intent.Op == distributedtxn.WriteOpPut && len(intent.Value) > 0 {
				_, docOrderedKey, _, pkErr := extractDistributedPrimaryTuple(intent.Value, profile.PrimaryKeys)
				if pkErr != nil {
					return nil, nil, 0, nil, targetMutationBuildMeta{}, pkErr
				}
				if len(docOrderedKey) > 0 {
					orderedKey = docOrderedKey
				}
			}
			var ptErr error
			point, ptErr = pointForOrderedCompositeKey(orderedKey, spec.Arity, bits)
			if ptErr != nil {
				return nil, nil, 0, nil, targetMutationBuildMeta{}, ptErr
			}
		} else {
			pk := byteview.String(raw)
			var scalar distribution.Scalar
			var kind replicatedKeyKind
			if intent.Op == distributedtxn.WriteOpPut && len(intent.Value) > 0 && len(profile.PrimaryKeys) == 1 {
				if !compiled || path != profile.PrimaryKeys[0] {
					path = profile.PrimaryKeys[0]
					pointer, err = vibejson.CompilePointer(path)
					if err != nil {
						return nil, nil, 0, nil, targetMutationBuildMeta{}, err
					}
					compiled = true
				}
				sc, _, pkErr := extractScalarKey(intent.Value, path, pointer, entries[:])
				if pkErr != nil {
					return nil, nil, 0, nil, targetMutationBuildMeta{}, pkErr
				}
				scalar = sc
				if sc.Kind() == distribution.KindNumber {
					kind = replicatedKeyKindNumber
				} else {
					kind = replicatedKeyKindString
				}
			} else {
				hint := obs.scalarKind
				if hint == replicatedKeyKindUnknown {
					g.mu.RLock()
					if ks := g.lookupKey(intent.Key); ks != nil {
						hint = ks.scalarKind
					}
					g.mu.RUnlock()
				}
				sc, _, scErr := s.resolveScalarForKey(spec, manifest, route, pk, hint)
				if scErr != nil {
					return nil, nil, 0, nil, targetMutationBuildMeta{}, scErr
				}
				scalar = sc
				if sc.Kind() == distribution.KindNumber {
					kind = replicatedKeyKindNumber
				} else {
					kind = replicatedKeyKindString
				}
			}
			scalarKinds[keyStr] = kind

			var keyErr error
			orderedKey, keyErr = keys.encode(scalar)
			if keyErr != nil {
				return nil, nil, 0, nil, targetMutationBuildMeta{}, keyErr
			}
			mapper := distribution.NewNativeMapperWithBucketBits(spec.Arity, bits)
			var tuple [1]distribution.Scalar
			tuple[0] = scalar
			var ptErr error
			point, ptErr = mapper.PointFor(tuple[:])
			if ptErr != nil {
				return nil, nil, 0, nil, targetMutationBuildMeta{}, ptErr
			}
		}
		bucket, bucketOK := distribution.VirtualBucketForPoint(point, bits)
		if !bucketOK {
			return nil, nil, 0, nil, targetMutationBuildMeta{}, ErrReplicatedTransaction
		}
		b32 := uint32(bucket)
		scopes = append(scopes, distributedtxn.IntentScope{Start: b32, End: b32 + 1})
		seenBuckets[b32] = struct{}{}

		var mut replication.Mutation
		switch intent.Op {
		case distributedtxn.WriteOpPut:
			if hasObs && obs.found && obs.canUseDigestCheck() {
				mut = replication.Mutation{
					Kind:                replication.MutationPutDigestEqual,
					Key:                 orderedKey,
					Value:               intent.Value,
					ExpectedValueLength: obs.length,
					ExpectedValueDigest: replication.Digest(obs.hash),
				}
				meta.hasObservedWriteChecks = true
			} else if hasObs && !obs.found {
				mut = replication.Mutation{
					Kind:  replication.MutationPutAbsent,
					Key:   orderedKey,
					Value: intent.Value,
				}
				meta.hasObservedWriteChecks = true
				meta.hasObservedAbsentPut = true
			} else {
				mut = replication.Mutation{
					Kind:  replication.MutationPut,
					Key:   orderedKey,
					Value: intent.Value,
				}
			}
		case distributedtxn.WriteOpDelete:
			if hasObs && obs.found && obs.canUseDigestCheck() {
				mut = replication.Mutation{
					Kind:                replication.MutationDeleteDigestEqual,
					Key:                 orderedKey,
					ExpectedValueLength: obs.length,
					ExpectedValueDigest: replication.Digest(obs.hash),
				}
				meta.hasObservedWriteChecks = true
			} else if hasObs && !obs.found && writeCounts[keyStr] == 1 {
				mut = replication.Mutation{
					Kind: replication.MutationCheckAbsent,
					Key:  orderedKey,
				}
				meta.hasObservedWriteChecks = true
			} else {
				mut = replication.Mutation{
					Kind: replication.MutationDelete,
					Key:  orderedKey,
				}
			}
		default:
			return nil, nil, 0, nil, targetMutationBuildMeta{}, ErrReplicatedTransaction
		}
		byRelation[profile.Relation] = append(byRelation[profile.Relation], mut)
		if seenRelKeys != nil {
			seenRelKeys[relationBatchKey{rel: profile.Relation, key: string(orderedKey)}] = struct{}{}
		}
		totalMutations++
		estimatedBytes += estimatedMutationWireBytes(mut)
	}

	// Attach atomic shard-side read assertions (MutationCheckDigestEqual /
	// MutationCheckAbsent) for serializable read-only keys and locked preimages
	// (protecting against silent lost updates across Raft leader failover) that
	// fit within the shard's MaxDistinctMutations and command bounds. Any key
	// that was also written in this batch is already checked by its write
	// mutation above and must never be paired with a separate check mutation on
	// the same key.
	if len(checkKeys) > 0 {
		seenReadKeys := make(map[string]struct{}, len(checkKeys))
		for _, rk := range checkKeys {
			rkStr := string(rk)
			if writeCounts[rkStr] > 0 {
				continue
			}
			if _, dup := seenReadKeys[rkStr]; dup {
				continue
			}
			seenReadKeys[rkStr] = struct{}{}

			obs, hasObs := txnReads.lookup(rk)
			if !hasObs || (obs.found && !obs.canUseDigestCheck()) {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			if isDistributedGlobalIndexKey(rk) {
				rel, mut, b32, bits, ok := s.buildGlobalIndexReadCheckMutation(snap, rk, obs)
				if !ok || (haveBits && bits != bucketBits) {
					meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
					continue
				}
				if _, exists := seenRelKeys[relationBatchKey{rel: rel, key: string(mut.Key)}]; exists {
					continue
				}
				candBytes := estimatedMutationWireBytes(mut)
				// No count or byte bound: a target larger than one command is
				// staged as pages, so every check stays atomic.
				_, relExists := byRelation[rel]
				if (!relExists && len(byRelation) >= replication.MaxRelationsPerBundle) ||
					!canAddIntentBuckets(scopes, seenBuckets, []uint32{b32}) {
					meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
					continue
				}
				if !haveBits {
					bucketBits = bits
					haveBits = true
				}
				byRelation[rel] = append(byRelation[rel], mut)
				seenRelKeys[relationBatchKey{rel: rel, key: string(mut.Key)}] = struct{}{}
				scopes = append(scopes, distributedtxn.IntentScope{Start: b32, End: b32 + 1})
				seenBuckets[b32] = struct{}{}
				totalMutations++
				estimatedBytes += candBytes
				meta.hasReadChecks = true
				continue
			}
			table, raw, isOrdered, ok := DecodeDistributedKeyAny(rk)
			if !ok {
				continue
			}
			profile, spec, manifest, err := s.resolveTableProfile(snap, table)
			if err != nil {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			bits := spec.EffectiveBucketBits()
			if haveBits && bits != bucketBits {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}

			var candMutsBuf [2]replication.Mutation
			candMuts := candMutsBuf[:0]
			var candBucketsBuf [2]uint32
			candBuckets := candBucketsBuf[:0]
			candBytes := 0
			candValid := true
			if isOrdered {
				orderedKey := bytes.Clone(raw)
				if len(orderedKey) > replication.MaxMutationKeyBytes ||
					(profile.MaxKeyBytes > 0 && len(orderedKey) > int(profile.MaxKeyBytes)) {
					candValid = false
				} else if _, exists := seenRelKeys[relationBatchKey{rel: profile.Relation, key: string(orderedKey)}]; !exists {
					point, ptErr := pointForOrderedCompositeKey(orderedKey, spec.Arity, bits)
					if ptErr != nil {
						candValid = false
					} else if bucket, bucketOK := distribution.VirtualBucketForPoint(point, bits); !bucketOK {
						candValid = false
					} else {
						var mut replication.Mutation
						if obs.found {
							mut = replication.Mutation{
								Kind:                replication.MutationCheckDigestEqual,
								Key:                 orderedKey,
								ExpectedValueLength: obs.length,
								ExpectedValueDigest: replication.Digest(obs.hash),
							}
						} else {
							mut = replication.Mutation{
								Kind: replication.MutationCheckAbsent,
								Key:  orderedKey,
							}
						}
						candMuts = append(candMuts, mut)
						candBuckets = append(candBuckets, uint32(bucket))
						candBytes += estimatedMutationWireBytes(mut)
					}
				}
			} else {
				pk := byteview.String(raw)
				hint := obs.scalarKind
				if hint == replicatedKeyKindUnknown {
					g.mu.RLock()
					if ks := g.lookupKey(rk); ks != nil {
						hint = ks.scalarKind
					}
					g.mu.RUnlock()
				}
				primary, fallback, scErr := s.resolveScalarForKey(spec, manifest, route, pk, hint)
				if scErr != nil {
					meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
					continue
				}
				if obs.found && fallback != nil {
					meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
					continue
				}

				var scalarsBuf [2]distribution.Scalar
				scalars := scalarsBuf[:1]
				scalars[0] = primary
				if !obs.found && fallback != nil {
					scalars = scalarsBuf[:2]
					scalars[1] = *fallback
				}

				mapper := distribution.NewNativeMapperWithBucketBits(spec.Arity, bits)
				for _, sc := range scalars {
					orderedKey, keyErr := encodeOrderedScalarKey(sc)
					if keyErr != nil || len(orderedKey) > replication.MaxMutationKeyBytes ||
						(profile.MaxKeyBytes > 0 && len(orderedKey) > int(profile.MaxKeyBytes)) {
						candValid = false
						break
					}
					if _, exists := seenRelKeys[relationBatchKey{rel: profile.Relation, key: string(orderedKey)}]; exists {
						continue
					}
					var tuple [1]distribution.Scalar
					tuple[0] = sc
					point, ptErr := mapper.PointFor(tuple[:])
					if ptErr != nil {
						candValid = false
						break
					}
					bucket, bucketOK := distribution.VirtualBucketForPoint(point, bits)
					if !bucketOK {
						candValid = false
						break
					}
					var mut replication.Mutation
					if obs.found {
						mut = replication.Mutation{
							Kind:                replication.MutationCheckDigestEqual,
							Key:                 orderedKey,
							ExpectedValueLength: obs.length,
							ExpectedValueDigest: replication.Digest(obs.hash),
						}
					} else {
						mut = replication.Mutation{
							Kind: replication.MutationCheckAbsent,
							Key:  orderedKey,
						}
					}
					candMuts = append(candMuts, mut)
					candBuckets = append(candBuckets, uint32(bucket))
					candBytes += estimatedMutationWireBytes(mut)
				}
			}
			if !candValid {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			if len(candMuts) == 0 {
				continue
			}
			_, relExists := byRelation[profile.Relation]
			if (!relExists && len(byRelation) >= replication.MaxRelationsPerBundle) ||
				!canAddIntentBuckets(scopes, seenBuckets, candBuckets) {
				meta.fallbackReadKeys = append(meta.fallbackReadKeys, rk)
				continue
			}
			if !haveBits {
				bucketBits = bits
				haveBits = true
			}
			for i, mut := range candMuts {
				byRelation[profile.Relation] = append(byRelation[profile.Relation], mut)
				seenRelKeys[relationBatchKey{rel: profile.Relation, key: string(mut.Key)}] = struct{}{}
				b32 := candBuckets[i]
				scopes = append(scopes, distributedtxn.IntentScope{Start: b32, End: b32 + 1})
				seenBuckets[b32] = struct{}{}
			}
			totalMutations += len(candMuts)
			estimatedBytes += candBytes
			meta.hasReadChecks = true
		}
	}

	if len(byRelation) == 0 {
		return nil, nil, 0, scalarKinds, meta, nil
	}

	batches := make([]replication.RelationMutationBatch, 0, len(byRelation))
	for rel, muts := range byRelation {
		slices.SortFunc(muts, func(a, b replication.Mutation) int {
			return bytes.Compare(a.Key, b.Key)
		})
		batches = append(batches, replication.RelationMutationBatch{
			Relation:  rel,
			Mutations: muts,
		})
	}
	slices.SortFunc(batches, func(a, b replication.RelationMutationBatch) int {
		if a.Relation < b.Relation {
			return -1
		}
		if a.Relation > b.Relation {
			return 1
		}
		return 0
	})
	scopes = coalesceIntentScopes(scopes)
	if !distributedtxn.ValidateIntentScopes(scopes, bucketBits) {
		return nil, nil, 0, nil, targetMutationBuildMeta{}, ErrReplicatedTransaction
	}
	return batches, scopes, bucketBits, scalarKinds, meta, nil
}

func (s *ReplicatedShardParticipantStore) validateFallbackReadKeys(
	ctx context.Context,
	groupID uint64,
	g *replicatedParticipantGroup,
	keys [][]byte,
	txnReads *txnReadLog,
) error {
	if len(keys) == 0 {
		return nil
	}
	queries := make([]replicatedPointBatchQuery, 0, len(keys))
	obsList := make([]observedKeySnapshot, 0, len(keys))
	hasObsList := make([]bool, 0, len(keys))
	g.mu.RLock()
	for _, key := range keys {
		table, raw, isOrdered, ok := DecodeDistributedKeyAny(key)
		if !ok && !isDistributedGlobalIndexKey(key) {
			continue
		}
		obs, hasObs := txnReads.lookup(key)
		hint := obs.scalarKind
		if hint == replicatedKeyKindUnknown {
			if ks := g.lookupKey(key); ks != nil {
				hint = ks.scalarKind
			}
		}
		q := replicatedPointBatchQuery{key: key, table: table, hint: hint}
		if isOrdered {
			q.orderedKey = raw
		} else {
			q.pk = byteview.String(raw)
		}
		queries = append(queries, q)
		obsList = append(obsList, obs)
		hasObsList = append(hasObsList, hasObs)
	}
	g.mu.RUnlock()
	if len(queries) == 0 {
		return nil
	}
	answers, err := s.readPointsBatchFromShard(ctx, groupID, queries)
	if err != nil {
		if errors.Is(err, ErrReplicatedReadIntentActive) {
			s.settleIntentConflict(ctx, groupID, err)
			return distributedtxn.ErrSerializationFailure
		}
		return err
	}
	for i, ans := range answers {
		if hasObsList[i] && !obsList[i].matches(ans.pt.Found, ans.pt.Value) {
			return distributedtxn.ErrSerializationFailure
		}
	}
	return nil
}

// settleWriteIntentConflict settles the transaction whose intent refused a
// stage on groupID. The stage outcome names no owner, so the stage's own
// keys are probed with one batched point read: the read is refused by the
// first key's intent and names its owner (settleIntentConflict). A probe
// that meets no intent settles nothing, since nothing blocks the retry.
func (s *ReplicatedShardParticipantStore) settleWriteIntentConflict(
	ctx context.Context,
	groupID uint64,
	g *replicatedParticipantGroup,
	intents []distributedtxn.WriteIntent,
) {
	if s.txnRecords.Load() == nil || len(intents) == 0 {
		return
	}
	queries := make([]replicatedPointBatchQuery, 0, len(intents))
	g.mu.RLock()
	for _, intent := range intents {
		table, raw, isOrdered, ok := splitDistributedKey(intent.Key)
		if !ok && !isDistributedGlobalIndexKey(intent.Key) {
			continue
		}
		q := replicatedPointBatchQuery{key: intent.Key, table: table}
		if ks := g.lookupKey(intent.Key); ks != nil {
			q.hint = ks.scalarKind
		}
		if isOrdered {
			q.orderedKey = raw
		} else {
			q.pk = byteview.String(raw)
		}
		queries = append(queries, q)
	}
	g.mu.RUnlock()
	if len(queries) == 0 {
		return
	}
	if _, err := s.readPointsBatchFromShard(ctx, groupID, queries); errors.Is(err, ErrReplicatedReadIntentActive) {
		s.settleIntentConflict(ctx, groupID, err)
	}
}

func (s *ReplicatedShardParticipantStore) encodeTargetCommand(
	route ReplicatedRoute,
	control distributedtxn.ReplicatedCommand,
	batches []replication.RelationMutationBatch,
) ([]byte, error) {
	controlBytes, err := distributedtxn.AppendReplicatedCommand(nil, control)
	if err != nil {
		return nil, err
	}
	seq, err := replication.TransactionClientSequence(controlBytes)
	if err != nil {
		return nil, err
	}
	outer := replicatedTransactionCommandHeader(
		route, s.tenant,
		s.deriveRetryHome(control.ID, control.Operation),
		replication.ID128(control.ID),
		uint64(control.Role),
		seq,
	)
	outer.Kind = replication.CommandTransaction
	outer.AuthorityClass = replication.CommandAuthorityMembershipStableData
	outer.Transaction = controlBytes
	outer.Batches = batches
	outer.Fingerprint = nativeCommandFingerprint(outer)
	return replication.AppendCommand(nil, outer)
}

func (s *ReplicatedShardParticipantStore) readPointsBatchFromShard(
	ctx context.Context,
	groupID uint64,
	queries []replicatedPointBatchQuery,
) ([]replicatedPointBatchAnswer, error) {
	if len(queries) == 0 {
		return nil, nil
	}
	if len(queries) == 1 {
		if isDistributedGlobalIndexKey(queries[0].key) {
			pt, err := s.readPointGlobalIndexFromShard(ctx, groupID, queries[0].key)
			if err != nil {
				return nil, err
			}
			return []replicatedPointBatchAnswer{{pt: pt}}, nil
		}
		pt, kind, err := s.readPointFromShard(ctx, groupID, queries[0].table, queries[0].pk, queries[0].orderedKey, queries[0].hint)
		if err != nil {
			return nil, err
		}
		return []replicatedPointBatchAnswer{{pt: pt, discoveredKind: kind}}, nil
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return nil, err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}
	answers := make([]replicatedPointBatchAnswer, len(queries))
	var keys scalarKeyBlock
	const maxBatchPoints = 64
	for offset := 0; offset < len(queries); offset += maxBatchPoints {
		end := min(offset+maxBatchPoints, len(queries))
		chunk := queries[offset:end]
		for attempt := 0; ; attempt++ {
			route, routeErr := s.resolveRoute(snap, groupID)
			if routeErr != nil {
				return nil, routeErr
			}
			points := make([]ReplicatedBatchPointRead, len(chunk))
			primaries := make([]distribution.Scalar, len(chunk))
			fallbacks := make([]*distribution.Scalar, len(chunk))
			relations := make([]replication.RelationID, len(chunk))
			for i, q := range chunk {
				if isDistributedGlobalIndexKey(q.key) {
					_, profile, _, entryKey, relErr := s.resolveGlobalIndexRelation(snap, q.key)
					if relErr != nil {
						return nil, relErr
					}
					points[i] = ReplicatedBatchPointRead{Relation: profile.Relation, Key: entryKey}
					relations[i] = profile.Relation
					continue
				}
				profile, spec, manifest, profErr := s.resolveTableProfile(snap, q.table)
				if profErr != nil {
					return nil, profErr
				}
				if len(q.orderedKey) > 0 {
					points[i] = ReplicatedBatchPointRead{Relation: profile.Relation, Key: q.orderedKey}
					relations[i] = profile.Relation
					continue
				}
				primary, fallback, scErr := s.resolveScalarForKey(spec, manifest, route, q.pk, q.hint)
				if scErr != nil {
					return nil, scErr
				}
				orderedKey, keyErr := keys.encode(primary)
				if keyErr != nil {
					return nil, keyErr
				}
				points[i] = ReplicatedBatchPointRead{Relation: profile.Relation, Key: orderedKey}
				primaries[i] = primary
				fallbacks[i] = fallback
				relations[i] = profile.Relation
			}
			res, batchErr := s.executor.ReadPointBatch(authCtx, route, ReplicatedBatchRead{
				Points:         points,
				MinimumApplied: 1,
				MaxResultBytes: replicatedstate.MaxPointReadBatchBytes,
			})
			if batchErr != nil {
				if attempt < defaultMaxRetries {
					if next, ok := s.maybeRefresh(authCtx, snap, batchErr); ok {
						snap = next
						continue
					}
				}
				return nil, batchErr
			}
			var fbIdx []int
			var fbPoints []ReplicatedBatchPointRead
			for i, q := range chunk {
				val, found, ok := res.Lookup(i)
				if !ok {
					return nil, ErrReplicatedRoute
				}
				if found {
					var kind replicatedKeyKind
					if !isDistributedGlobalIndexKey(q.key) && len(q.orderedKey) == 0 {
						kind = replicatedKeyKindString
						if primaries[i].Kind() == distribution.KindNumber {
							kind = replicatedKeyKindNumber
						}
					}
					answers[offset+i] = replicatedPointBatchAnswer{
						pt:             ReplicatedPointResult{Found: true, Value: bytes.Clone(val), Applied: res.Applied},
						discoveredKind: kind,
					}
					continue
				}
				answers[offset+i] = replicatedPointBatchAnswer{
					pt:             ReplicatedPointResult{Found: false, Applied: res.Applied},
					discoveredKind: q.hint,
				}
				if fallbacks[i] != nil {
					if fbKey, fbErr := keys.encode(*fallbacks[i]); fbErr == nil {
						fbIdx = append(fbIdx, i)
						fbPoints = append(fbPoints, ReplicatedBatchPointRead{Relation: relations[i], Key: fbKey})
					}
				}
			}
			if len(fbPoints) > 0 {
				fbRes, fbErr := s.executor.ReadPointBatch(authCtx, route, ReplicatedBatchRead{
					Points:         fbPoints,
					MinimumApplied: 1,
					MaxResultBytes: replicatedstate.MaxPointReadBatchBytes,
				})
				if fbErr != nil {
					if attempt < defaultMaxRetries {
						if next, ok := s.maybeRefresh(authCtx, snap, fbErr); ok {
							snap = next
							continue
						}
					}
					return nil, fbErr
				}
				for j, i := range fbIdx {
					if val, found, ok := fbRes.Lookup(j); ok && found {
						answers[offset+i] = replicatedPointBatchAnswer{
							pt:             ReplicatedPointResult{Found: true, Value: bytes.Clone(val), Applied: fbRes.Applied},
							discoveredKind: replicatedKeyKindString,
						}
					}
				}
			}
			break
		}
	}
	return answers, nil
}

// Map keys borrow the input keys for the lifetime of this batch.
func (s *ReplicatedShardParticipantStore) capturePreImages(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	g *replicatedParticipantGroup,
	intents []distributedtxn.WriteIntent,
) map[string]replicatedPreImage {
	preImages := make(map[string]replicatedPreImage, len(intents))
	queries := make([]replicatedPointBatchQuery, 0, len(intents))
	needSeed := make([]bool, 0, len(intents))
	g.mu.RLock()
	for _, intent := range intents {
		isGidx := isDistributedGlobalIndexKey(intent.Key)
		ks := g.lookupKey(intent.Key)
		alreadySeeded := ks != nil && ks.seeded
		var hint replicatedKeyKind
		if ks != nil {
			hint = ks.scalarKind
		}
		_, hasObs := g.txnReadLocked(txnID, intent.Key)
		if !isGidx && alreadySeeded && hint != replicatedKeyKindUnknown && !hasObs {
			continue
		}
		if isGidx {
			queries = append(queries, replicatedPointBatchQuery{key: intent.Key})
			needSeed = append(needSeed, true)
			continue
		}
		table, raw, isOrdered, ok := splitDistributedKey(intent.Key)
		if !ok {
			continue
		}
		q := replicatedPointBatchQuery{key: intent.Key, table: table, hint: hint}
		if isOrdered {
			q.orderedKey = raw
		} else {
			q.pk = byteview.String(raw)
		}
		queries = append(queries, q)
		needSeed = append(needSeed, !alreadySeeded || hasObs)
	}
	g.mu.RUnlock()
	if len(queries) == 0 {
		return preImages
	}
	answers, err := s.readPointsBatchFromShard(ctx, groupID, queries)
	if err != nil {
		// Fall back to best-effort per-key capture if batch read hits an error.
		for i, q := range queries {
			var (
				pt             ReplicatedPointResult
				discoveredKind replicatedKeyKind
				rErr           error
			)
			if isDistributedGlobalIndexKey(q.key) {
				pt, rErr = s.readPointGlobalIndexFromShard(ctx, groupID, q.key)
			} else {
				pt, discoveredKind, rErr = s.readPointFromShard(ctx, groupID, q.table, q.pk, q.orderedKey, q.hint)
			}
			if rErr != nil {
				continue
			}
			if needSeed[i] {
				preImages[byteview.String(q.key)] = replicatedPreImage{found: pt.Found, value: bytes.Clone(pt.Value)}
			}
			if discoveredKind != replicatedKeyKindUnknown {
				g.mu.Lock()
				if cur := g.lookupKey(q.key); cur != nil && cur.scalarKind == replicatedKeyKindUnknown {
					g.setScalarKind(cur, discoveredKind)
				}
				g.mu.Unlock()
			}
		}
		return preImages
	}
	var toUpdateKind []int
	for i, ans := range answers {
		if needSeed[i] {
			preImages[byteview.String(queries[i].key)] = replicatedPreImage{
				found: ans.pt.Found,
				value: bytes.Clone(ans.pt.Value),
			}
		}
		if ans.discoveredKind != replicatedKeyKindUnknown && queries[i].hint == replicatedKeyKindUnknown {
			toUpdateKind = append(toUpdateKind, i)
		}
	}
	if len(toUpdateKind) > 0 {
		g.mu.Lock()
		for _, i := range toUpdateKind {
			if cur := g.lookupKey(queries[i].key); cur != nil && cur.scalarKind == replicatedKeyKindUnknown {
				g.setScalarKind(cur, answers[i].discoveredKind)
			}
		}
		g.mu.Unlock()
	}
	return preImages
}

func cloneWriteIntents(intents []distributedtxn.WriteIntent) []distributedtxn.WriteIntent {
	var size int
	for _, w := range intents {
		size += len(w.Key) + len(w.Value)
	}
	chunk := intentChunk{
		intents: make([]distributedtxn.WriteIntent, 0, len(intents)),
		arena:   make([]byte, 0, size),
	}
	for _, w := range intents {
		chunk.add(w)
	}
	return chunk.intents
}

func reserveLocalIntents(
	snap *Snapshot,
	g *replicatedParticipantGroup,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	readKeys [][]byte,
	intents []distributedtxn.WriteIntent,
) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if readTS.Less(g.commitFloor) {
		if len(readKeys) > 0 {
			return distributedtxn.ErrSerializationFailure
		}
		return &distributedtxn.WriteConflictError{
			GroupID: groupID, Key: bytes.Clone(intents[0].Key), ConflictTS: g.commitFloor,
		}
	}
	for _, rk := range readKeys {
		if ks := g.lookupKey(rk); ks != nil {
			if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
				return distributedtxn.ErrSerializationFailure
			}
			if !ks.latestCommitted.IsEmpty() && readTS.Less(ks.latestCommitted) {
				if uqErr := checkLocalUniqueGlobalIndexConflictForIntents(snap, g, ks, txnID, rk, intents); uqErr != nil {
					return uqErr
				}
				return distributedtxn.ErrSerializationFailure
			}
		}
	}
	for _, intent := range intents {
		if ks := g.lookupKey(intent.Key); ks != nil {
			if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
				return &distributedtxn.WriteConflictError{
					GroupID:       groupID,
					Key:           bytes.Clone(intent.Key),
					ConflictTxnID: ks.activeIntentTxn,
					ConflictTS:    ks.activeIntentTS,
				}
			}
			if !ks.latestCommitted.IsEmpty() && readTS.Less(ks.latestCommitted) {
				if uqErr := checkLocalUniqueGlobalIndexConflict(snap, g, ks, txnID, intent); uqErr != nil {
					return uqErr
				}
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intent.Key),
					ConflictTS: ks.latestCommitted,
				}
			}
		}
	}
	for _, intent := range intents {
		ks := g.getOrCreateKey(intent.Key)
		g.indexHistory(ks, true)
		ks.activeIntentTxn = txnID
		ks.activeIntentTS = commitTS
	}
	return nil
}

func releaseLocalIntents(g *replicatedParticipantGroup, txnID uint64, intents []distributedtxn.WriteIntent) {
	g.mu.Lock()
	for _, intent := range intents {
		if ks := g.lookupKey(intent.Key); ks != nil && ks.activeIntentTxn == txnID {
			g.indexHistory(ks, ks.chain.Len() > 0)
			ks.activeIntentTxn = 0
			ks.activeIntentTS = hlc.Timestamp{}
		}
	}
	g.mu.Unlock()
}

// StageIntents implements distributedtxn.ParticipantStore by validating
// write-write conflicts and proposing ReplicatedStagePrepareTarget over real
// RF3 shardservice RPCs.
func (s *ReplicatedShardParticipantStore) StageIntents(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	intents []distributedtxn.WriteIntent,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(intents) == 0 {
		return nil
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	g := s.getOrCreateGroup(groupID)
	snap := s.catalog.Current()

	// Atomically validate local MVCC write-write conflicts and reserve local
	// in-flight intents before network round-trips to eliminate TOCTOU races.
	if err := reserveLocalIntents(snap, g, groupID, txnID, readTS, commitTS, nil, intents); err != nil {
		g.mu.Lock()
		g.stagedTxns[txnID] = &replicatedStagedTxn{txnID: txnID, stagedRPC: false}
		g.mu.Unlock()
		return err
	}

	abortLocalStage := func() {
		releaseLocalIntents(g, txnID, intents)
		g.mu.Lock()
		g.stagedTxns[txnID] = &replicatedStagedTxn{txnID: txnID, stagedRPC: false}
		g.mu.Unlock()
	}

	// Preimage and scalar-kind map keys share these bytes. Take ownership
	// once, outside the group lock, before building either map.
	intents = cloneWriteIntents(intents)
	preImages := s.capturePreImages(authCtx, groupID, txnID, g, intents)
	// Detect external writes (e.g., from another gateway or autocommit) that
	// modified a key between this transaction's read and its write stage.
	g.mu.RLock()
	for _, intent := range intents {
		if obs, hasObs := g.txnReadLocked(txnID, intent.Key); hasObs {
			if pre, hasPre := preImages[string(intent.Key)]; hasPre && !obs.matches(pre.found, pre.value) {
				g.mu.RUnlock()
				abortLocalStage()
				if uqErr := checkPreImageUniqueGlobalIndexConflict(snap, intent, obs, pre); uqErr != nil {
					return uqErr
				}
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intent.Key),
					ConflictTS: commitTS,
				}
			}
		}
	}
	txnReads := g.cloneTxnReadsLocked(txnID)
	g.mu.RUnlock()
	defer releaseTxnReadLog(txnReads)
	g.mu.Lock()
	g.markTxnWritesLocked(txnID, intents)
	g.mu.Unlock()

	if snap == nil {
		abortLocalStage()
		return ErrNoCatalog
	}
	id := s.deriveTxnID(txnID)
	pinDigest := s.deriveExecutionPinDigest(id)
	s.RenewTxnRecordIfDue(ctx, id)

	var scalarKinds map[string]replicatedKeyKind
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			abortLocalStage()
			return routeErr
		}
		batches, scopes, bucketBits, kinds, meta, buildErr := s.buildTargetMutations(snap, groupID, route, intents, nil, txnReads, g, preImages)
		if buildErr != nil {
			abortLocalStage()
			return buildErr
		}
		if len(meta.fallbackReadKeys) > 0 {
			if fbErr := s.validateFallbackReadKeys(authCtx, groupID, g, meta.fallbackReadKeys, txnReads); fbErr != nil {
				abortLocalStage()
				return fbErr
			}
		}
		scalarKinds = kinds
		mutationDigest, digErr := replication.TransactionMutationDigest(batches)
		if digErr != nil {
			abortLocalStage()
			return digErr
		}
		coordinator, coordErr := s.targetCoordinator(snap, id, route, groupID)
		if coordErr != nil {
			abortLocalStage()
			return coordErr
		}
		control := distributedtxn.ReplicatedCommand{
			Role:               distributedtxn.ReplicatedRoleTarget,
			Operation:          distributedtxn.ReplicatedStagePrepareTarget,
			ID:                 id,
			ExpectedRevision:   0,
			PayloadKind:        distributedtxn.ReplicatedPayloadTargetStage,
			ControllerEpoch:    1,
			ExecutionPinDigest: pinDigest,
			BeginWall:          s.txnCreationBegin(id, commitTS),
			Target: distributedtxn.TransactionTargetStage{
				CoordinatorGroup:            distributedtxn.ID(coordinator.Group.GroupID),
				CoordinatorShardIncarnation: distributedtxn.ID(coordinator.Group.ShardIncarnation),
				CoordinatorAllocation:       coordinator.AllocationGeneration,
				BucketBits:                  bucketBits,
				IntentScopes:                scopes,
				MutationDigest:              mutationDigest,
			},
		}
		pages, splitErr := splitTargetPages(batches)
		if splitErr != nil {
			abortLocalStage()
			return splitErr
		}
		var (
			code     uint32
			vote     replicatedstate.TransactionCompletionResult
			stageErr error
		)
		var progress pagedTargetProgress
		retainStaged := func() {
			g.mu.Lock()
			g.stagedTxns[txnID] = &replicatedStagedTxn{
				txnID:      txnID,
				commitTS:   commitTS,
				stagedRPC:  true,
				paged:      len(pages) > 1,
				progress:   progress,
				intents:    intents,
				preImages:  preImages,
				scalarKind: scalarKinds,
			}
			g.mu.Unlock()
		}
		if len(pages) > 1 {
			// The write set exceeds one command: stage it page by page. Every
			// command binds the page chain's root, not one page's digest.
			root, rootErr := targetPageRoot(id, pages)
			if rootErr != nil {
				abortLocalStage()
				return rootErr
			}
			control.Target.MutationDigest = root
			code, vote, progress, stageErr = s.stagePagedTarget(authCtx, snap, groupID, control, uint64(len(pages)), func(i uint64) ([]replication.RelationMutationBatch, error) { return pages[i], nil })
			if stageErr != nil {
				if isReplicatedRowLockRefusal(stageErr) || isReplicatedWriteConflictRefusal(stageErr) {
					// Earlier pages may be durable: remove them before the
					// local stage is dropped.
					if _, abortErr := s.resolvePagedTarget(authCtx, snap, groupID, pagedResolveBase(control), false, &progress); abortErr != nil {
						retainStaged()
						return errors.Join(stageErr, abortErr)
					}
					abortLocalStage()
					if isReplicatedRowLockRefusal(stageErr) {
						return mapReplicatedRowLockError(stageErr)
					}
					return &distributedtxn.WriteConflictError{
						GroupID: groupID, Key: bytes.Clone(intents[0].Key), ConflictTS: commitTS,
					}
				}
				// Ambiguous: pages may be durable, so ResolveIntent(abort)
				// must run the paged abort.
				retainStaged()
				return stageErr
			}
			if code != replicatedstate.ResultApplied {
				// A no vote after page 0 leaves the earlier pages staged.
				if _, abortErr := s.resolvePagedTarget(authCtx, snap, groupID, pagedResolveBase(control), false, &progress); abortErr != nil {
					retainStaged()
					return abortErr
				}
			}
		} else {
			cmd, encErr := s.encodeTargetCommand(route, control, batches)
			if encErr != nil {
				abortLocalStage()
				return encErr
			}
			s.invokeBeforePropose(control.Operation, groupID, cmd)
			proposal, propErr := s.executor.Propose(authCtx, route, cmd)
			if propErr != nil {
				if next, ok := s.maybeRefresh(authCtx, snap, propErr); ok {
					snap = next
					continue
				}
				if isReplicatedRowLockRefusal(propErr) {
					abortLocalStage()
					return mapReplicatedRowLockError(propErr)
				}
				if isReplicatedWriteConflictRefusal(propErr) {
					abortLocalStage()
					s.settleWriteIntentConflict(ctx, groupID, g, intents)
					return &distributedtxn.WriteConflictError{
						GroupID:    groupID,
						Key:        bytes.Clone(intents[0].Key),
						ConflictTS: commitTS,
					}
				}
				// Ambiguous RPC failure (e.g., timeout or transport reset): the RF3
				// shard may have durably staged the intent, so retain stagedRPC=true
				// so ResolveIntent(abort) sends ReplicatedAbortReleaseTarget.
				g.mu.Lock()
				g.stagedTxns[txnID] = &replicatedStagedTxn{
					txnID:      txnID,
					commitTS:   commitTS,
					stagedRPC:  true,
					intents:    intents,
					preImages:  preImages,
					scalarKind: scalarKinds,
				}
				g.mu.Unlock()
				return propErr
			}
			var compErr error
			code, vote, compErr = durableDistributedCompletion(cmd, control, proposal.Completion)
			if compErr != nil {
				g.mu.Lock()
				g.stagedTxns[txnID] = &replicatedStagedTxn{
					txnID:      txnID,
					commitTS:   commitTS,
					stagedRPC:  true,
					intents:    intents,
					preImages:  preImages,
					scalarKind: scalarKinds,
				}
				g.mu.Unlock()
				return compErr
			}
		}
		switch code {
		case replicatedstate.ResultApplied:
			// Record active intent in local MVCC tracker.
			g.mu.Lock()

			for _, intent := range intents {
				ks := g.getOrCreateKey(intent.Key)
				g.indexHistory(ks, true)
				ks.activeIntentTxn = txnID
				ks.activeIntentTS = commitTS
				if k := scalarKinds[string(intent.Key)]; k != replicatedKeyKindUnknown {
					g.setScalarKind(ks, k)
				}
			}
			g.stagedTxns[txnID] = &replicatedStagedTxn{
				txnID:      txnID,
				commitTS:   commitTS,
				stagedRPC:  true,
				paged:      len(pages) > 1,
				progress:   progress,
				prepareTS:  vote.Timestamp,
				intents:    intents,
				preImages:  preImages,
				scalarKind: scalarKinds,
			}
			g.mu.Unlock()
			return nil
		case replicatedstate.ResultIntentBusy,
			replicatedstate.ResultIndexConflict,
			replicatedstate.ResultTransactionConflict:
			abortLocalStage()
			if code != replicatedstate.ResultTransactionConflict {
				// Busy, or a no vote that a foreign intent may have cast.
				s.settleWriteIntentConflict(ctx, groupID, g, intents)
			}
			return &distributedtxn.WriteConflictError{
				GroupID:    groupID,
				Key:        bytes.Clone(intents[0].Key),
				ConflictTS: commitTS,
			}
		case replicatedstate.ResultTransactionReclaimed:
			// The group reclaimed controls newer than this transaction's
			// creation begin and wrote nothing. A transaction whose record
			// is still staging moves its begin past the floor and stages
			// again: a live transaction is never refused for its age.
			raised, raiseErr := s.raiseTxnCreationBegin(ctx, id, vote.Timestamp.WallTime)
			if raiseErr == nil && raised {
				continue
			}
			abortLocalStage()
			return errors.Join(distributedtxn.ErrSerializationFailure, raiseErr)
		case replicatedstate.ResultKeyExists:
			abortLocalStage()
			if meta.hasObservedAbsentPut {
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intents[0].Key),
					ConflictTS: commitTS,
				}
			}
			return replicatedParticipantDataRefusal(code)
		case replicatedstate.ResultUniqueIndexViolation,
			replicatedstate.ResultNotNullViolation, replicatedstate.ResultTypeViolation:
			abortLocalStage()
			return replicatedParticipantDataRefusalForIntents(code, snap, intents)
		default:
			abortLocalStage()
			return fmt.Errorf("%w: unexpected stage result code %d", ErrReplicatedTransaction, code)
		}
	}
	abortLocalStage()
	return ErrStaleGeneration
}

// ValidateReads implements distributedtxn.ParticipantStore by verifying that no
// read key in groupID was modified or intent-locked by another transaction
// after readTS. For observed serializable read keys that fit within the shard
// mutation limits, assertions (MutationCheckDigestEqual / MutationCheckAbsent)
// are evaluated atomically inside Raft Apply via a check-only
// ReplicatedApplySingleTarget command; uncovered or overflow keys fall back to
// linearizable point-batch validation.
func (s *ReplicatedShardParticipantStore) ValidateReads(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	readKeys [][]byte,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(readKeys) == 0 {
		return nil
	}
	g := s.getOrCreateGroup(groupID)
	var txnReads *txnReadLog
	readsTaken := false
	defer func() {
		if readsTaken {
			releaseTxnReadLog(txnReads)
			return
		}
		g.mu.Lock()
		g.clearTxnReadsLocked(txnID)
		g.mu.Unlock()
	}()

	var remoteCheck [][]byte
	g.mu.Lock()
	if readTS.Less(g.commitFloor) {
		g.clearTxnReadsLocked(txnID)
		readsTaken = true
		g.mu.Unlock()
		return distributedtxn.ErrSerializationFailure
	}
	for _, key := range readKeys {
		ks := g.lookupKey(key)
		if ks != nil {
			if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
				g.clearTxnReadsLocked(txnID)
				readsTaken = true
				g.mu.Unlock()
				return distributedtxn.ErrSerializationFailure
			}
			if !ks.latestCommitted.IsEmpty() && readTS.Less(ks.latestCommitted) {
				g.clearTxnReadsLocked(txnID)
				readsTaken = true
				g.mu.Unlock()
				return distributedtxn.ErrSerializationFailure
			}
			if ks.activeIntentTxn == txnID {
				// Already intent-locked and CAS-verified by this transaction on the RF3 shard.
				continue
			}
		}
		remoteCheck = append(remoteCheck, key)
	}
	txnReads = g.takeTxnReadsLocked(txnID)
	readsTaken = true
	g.mu.Unlock()

	if len(remoteCheck) == 0 {
		return nil
	}

	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	snap := s.catalog.Current()
	if snap == nil {
		return ErrNoCatalog
	}
	baseID := s.deriveReadValidateTxnID(txnID)
	// Check-only validation has no writes to keep atomic with, so a read set
	// larger than one command validates as a sequence of check-only
	// commands, each under its own derived identity. validated counts the
	// commands already applied, so a refresh retry resumes after them.
	validated := 0

	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return routeErr
		}
		batches, scopes, bucketBits, _, meta, buildErr := s.buildTargetMutations(snap, groupID, route, nil, remoteCheck, txnReads, g, nil)
		if buildErr != nil {
			return buildErr
		}
		if len(meta.fallbackReadKeys) > 0 {
			if fbErr := s.validateFallbackReadKeys(authCtx, groupID, g, meta.fallbackReadKeys, txnReads); fbErr != nil {
				return fbErr
			}
		}
		if len(batches) == 0 {
			return nil
		}
		pages, splitErr := splitTargetPages(batches)
		if splitErr != nil {
			return splitErr
		}
		refreshed := false
		for ; validated < len(pages); validated++ {
			retry, pageErr := s.validateReadPage(authCtx, &snap, groupID, route, s.deriveTxnID(txnID), baseID, validated, commitTS, scopes, bucketBits, pages[validated], nil)
			if pageErr != nil {
				return pageErr
			}
			if retry {
				refreshed = true
				break
			}
		}
		if !refreshed {
			return nil
		}
	}
	return ErrStaleGeneration
}

// readValidatePageID is the identity of check-only validation command
// index; command 0 keeps the transaction's read-validation identity.
func readValidatePageID(base distributedtxn.ID, begin int64, index int) distributedtxn.ID {
	var buf [len(base) + 16]byte
	copy(buf[:], base[:])
	binary.BigEndian.PutUint64(buf[len(base):], uint64(begin))
	binary.BigEndian.PutUint64(buf[len(base)+8:], uint64(index))
	sum := sha256.Sum256(buf[:])
	var id distributedtxn.ID
	copy(id[:], sum[:])
	if id.IsZero() {
		id[0] = 1
	}
	return id
}

// settleReclaimedCreation handles a creation of transaction owner that a
// reclaim floor refused. It reports true when the creation is reissued
// with a raised creation begin (the transaction holds a staging record).
// Otherwise it returns the error to surface: a read-timestamp-only conflict
// at the floor for a transaction without a record, so its single-group
// commit retries at a commit timestamp above the floor, or a serialization
// failure when the record has left staging.
func (s *ReplicatedShardParticipantStore) settleReclaimedCreation(
	ctx context.Context,
	owner distributedtxn.ID,
	floor int64,
	groupID uint64,
	key []byte,
) (bool, error) {
	raised, err := s.raiseTxnCreationBegin(ctx, owner, floor)
	switch {
	case err != nil:
		return false, errors.Join(distributedtxn.ErrSerializationFailure, err)
	case raised:
		return true, nil
	}
	return false, &distributedtxn.WriteConflictError{
		GroupID: groupID, Key: bytes.Clone(key),
		ConflictTS: hlc.Timestamp{WallTime: floor}, ReadTimestampOnly: true,
	}
}

// validateReadPage applies one check-only command. It reports retry when
// the catalog refreshed and the caller must rebuild against the new route.
func (s *ReplicatedShardParticipantStore) validateReadPage(
	authCtx context.Context,
	snapRef **Snapshot,
	groupID uint64,
	route ReplicatedRoute,
	owner distributedtxn.ID,
	base distributedtxn.ID,
	index int,
	commitTS hlc.Timestamp,
	scopes []distributedtxn.IntentScope,
	bucketBits uint8,
	batches []replication.RelationMutationBatch,
	rangeChecks []byte,
) (bool, error) {
	// The page carries the transaction's creation begin, which is also in
	// its identity: a page reissued under a raised begin is a new command.
	beginWall := s.txnCreationBegin(owner, commitTS)
	id := readValidatePageID(base, beginWall, index)
	pinDigest := s.deriveExecutionPinDigest(id)
	{
		mutationDigest := replication.TransactionEmptyMutationDigest()
		if len(batches) != 0 {
			var digErr error
			if mutationDigest, digErr = replication.TransactionMutationDigest(batches); digErr != nil {
				return false, digErr
			}
		}
		control := distributedtxn.ReplicatedCommand{
			Role:               distributedtxn.ReplicatedRoleTarget,
			Operation:          distributedtxn.ReplicatedApplySingleTarget,
			ID:                 id,
			ExpectedRevision:   1,
			PayloadKind:        distributedtxn.ReplicatedPayloadTargetStage,
			ControllerEpoch:    1,
			ExecutionPinDigest: pinDigest,
			BeginWall:          beginWall,
			Target: distributedtxn.TransactionTargetStage{
				CoordinatorGroup:            distributedtxn.ID(route.Group.GroupID),
				CoordinatorShardIncarnation: distributedtxn.ID(route.Group.ShardIncarnation),
				CoordinatorAllocation:       route.AllocationGeneration,
				BucketBits:                  bucketBits,
				IntentScopes:                scopes,
				MutationDigest:              mutationDigest,
			},
			Payload: rangeChecks,
		}
		cmd, encErr := s.encodeTargetCommand(route, control, batches)
		if encErr != nil {
			return false, encErr
		}
		s.invokeBeforePropose(control.Operation, groupID, cmd)
		proposal, propErr := s.executor.Propose(authCtx, route, cmd)
		if propErr != nil {
			if next, ok := s.maybeRefresh(authCtx, *snapRef, propErr); ok {
				*snapRef = next
				return true, nil
			}
			if isReplicatedWriteConflictRefusal(propErr) {
				return false, distributedtxn.ErrSerializationFailure
			}
			return false, propErr
		}
		code, result, compErr := durableDistributedCompletion(cmd, control, proposal.Completion)
		if compErr != nil {
			return false, compErr
		}
		switch code {
		case replicatedstate.ResultApplied:
			return false, nil
		case replicatedstate.ResultTransactionReclaimed:
			// A check-only page writes nothing, so it is reissued under a
			// raised begin regardless of earlier attempts.
			return s.settleReclaimedCreation(authCtx, owner, result.Timestamp.WallTime, groupID, nil)
		case replicatedstate.ResultIntentBusy,
			replicatedstate.ResultIndexConflict,
			replicatedstate.ResultTransactionConflict,
			replicatedstate.ResultWrongShard:
			return false, distributedtxn.ErrSerializationFailure
		default:
			return false, fmt.Errorf("%w: unexpected read-validation result code %d", ErrReplicatedTransaction, code)
		}
	}
}

// PreparedTimestamp returns the validated Raft prepare vote without another RPC.
func (s *ReplicatedShardParticipantStore) PreparedTimestamp(groupID, txnID uint64) (hlc.Timestamp, error) {
	g := s.getOrCreateGroup(groupID)
	g.mu.RLock()
	defer g.mu.RUnlock()
	stage := g.stagedTxns[txnID]
	if stage == nil || stage.prepareTS.IsEmpty() {
		return hlc.Timestamp{}, ErrReplicatedTransaction
	}
	return stage.prepareTS, nil
}

// ResolveIntent implements distributedtxn.ParticipantStore by proposing
// ReplicatedApplyReleaseTarget (commit=true) or ReplicatedAbortReleaseTarget
// (commit=false) over real RF3 shardservice RPCs and updating local MVCC state.
func (s *ReplicatedShardParticipantStore) ResolveIntent(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	commitTS hlc.Timestamp,
	commit bool,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	g := s.getOrCreateGroup(groupID)

	g.mu.RLock()
	if prevCommit, resolved := g.resolvedTxns[txnID]; resolved && prevCommit == commit {
		g.mu.RUnlock()
		return nil
	}
	staged := g.stagedTxns[txnID]
	g.mu.RUnlock()

	if staged != nil && !staged.stagedRPC {
		// StageIntents was deterministically rejected before/at Propose on this
		// shard, so no durable RF3 intent was created.
		if !commit {
			g.mu.Lock()
			delete(g.stagedTxns, txnID)
			s.recordResolvedLocked(g, txnID, false)
			g.clearTxnReadsLocked(txnID)
			g.mu.Unlock()
			return nil
		}
	}

	// A fence for an absent target needs a begin wall no lower than any
	// creation of the transaction carried: the staged or decided commit
	// timestamp, or the record's begin when a reclaim floor raised it.
	id := s.deriveTxnID(txnID)
	fenceBegin := max(cmp.Or(stagedCommitTS(staged), commitTS).WallTime, s.txnCreationBegin(id, hlc.Timestamp{}))
	return s.resolveTarget(authCtx, g, groupID, txnID, true, staged, id, commitTS, commit, fenceBegin)
}

// resolveTargetByID releases the target id on groupID from a durable
// decision, on a gateway that may not have staged it: the recovery of
// another gateway's interactive record. It keeps no per-transaction local
// state; a commit raises the group's local commit floor instead.
//
// A target in any state is handled:
//   - Prepared, paged or not: released from its durable counters.
//   - Absent on abort (never prepared, a stage still in flight, or
//     reclaimed): the abort-release at revision zero is a creation that
//     fences the ID, so a late prepare meets a released target and stages
//     nothing (resolvePagedTarget's fence).
//   - Absent on commit: a committed record proves every participant voted
//     yes first, and a prepared target leaves only by its release, so an
//     absent target was released and then reclaimed. A target found
//     released by an abort under a committed record is corruption.
func (s *ReplicatedShardParticipantStore) resolveTargetByID(
	ctx context.Context,
	groupID uint64,
	id distributedtxn.ID,
	commitTS hlc.Timestamp,
	commit bool,
	beginWall int64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	return s.resolveTarget(authCtx, s.getOrCreateGroup(groupID), groupID, 0, false, nil, id, commitTS, commit, beginWall)
}

// resolveTarget releases target id on groupID. local reports that txnID is
// this gateway's transaction, whose local MVCC state is published; staged
// is its local stage, nil for a cold resolver.
func (s *ReplicatedShardParticipantStore) resolveTarget(
	authCtx context.Context,
	g *replicatedParticipantGroup,
	groupID uint64,
	txnID uint64,
	local bool,
	staged *replicatedStagedTxn,
	id distributedtxn.ID,
	commitTS hlc.Timestamp,
	commit bool,
	fenceBegin int64,
) error {
	if staged != nil {
		return s.resolveTargetOnce(authCtx, g, groupID, txnID, local, staged, id, commitTS, commit, fenceBegin)
	}
	// A replacement gateway knows the decision but has no local stage.
	// Retry from a fresh durable target read, never from an assumed page.
	return s.executor.retryDecidedRelease(authCtx, func(ctx context.Context) error {
		return s.resolveTargetOnce(ctx, g, groupID, txnID, local, nil, id, commitTS, commit, fenceBegin)
	})
}

// A recovery read can exhaust its immediate RPC attempts before an election
// settles. Only wait on explicit unavailability. Unknown outcomes, authority
// failures and stale or malformed evidence must still reach the caller.
func (executor *ReplicatedExecutor) retryDecidedRelease(ctx context.Context, release func(context.Context) error) error {
	err := release(ctx)
	if !transientReleaseFailure(err) {
		return err
	}
	retryCtx, cancel := executor.failoverContext(ctx)
	defer cancel()
	for attempt := 0; ; attempt++ {
		if waitErr := waitReplicatedFailoverRetry(retryCtx, attempt); waitErr != nil {
			return errors.Join(err, waitErr)
		}
		if cause := context.Cause(retryCtx); cause != nil {
			return errors.Join(err, cause)
		}
		err = release(retryCtx)
		if !transientReleaseFailure(err) {
			return err
		}
	}
}

func transientReleaseFailure(err error) bool {
	switch e := err.(type) {
	case *ReplicatedRefusalError:
		return e.Code == shardservice.ReplicatedRefusalUnavailable && e.Outcome == (raftserve.Outcome{})
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		for _, child := range children {
			if !transientReleaseFailure(child) {
				return false
			}
		}
		return len(children) > 0
	default:
		return err == ErrReplicatedLeader
	}
}

func (s *ReplicatedShardParticipantStore) resolveTargetOnce(
	authCtx context.Context,
	g *replicatedParticipantGroup,
	groupID uint64,
	txnID uint64,
	local bool,
	staged *replicatedStagedTxn,
	id distributedtxn.ID,
	commitTS hlc.Timestamp,
	commit bool,
	fenceBegin int64,
) error {
	op := distributedtxn.ReplicatedApplyReleaseTarget
	if !commit {
		op = distributedtxn.ReplicatedAbortReleaseTarget
	}
	pinDigest := s.deriveExecutionPinDigest(id)
	finish := func(raiseFloor bool) {
		if raiseFloor && commit {
			// No per-key state was kept for this target.
			g.mu.Lock()
			g.raiseCommitFloorLocked(cmp.Or(commitTS, stagedCommitTS(staged)))
			g.mu.Unlock()
		}
		if local {
			s.finishResolvedLocal(g, txnID, commitTS, commit)
		}
	}

	snap := s.catalog.Current()
	if snap == nil {
		return ErrNoCatalog
	}
	if staged == nil || staged.paged {
		// A paged target, or one this gateway did not stage (a cold
		// resolver), is resolved from its durable counters.
		base := distributedtxn.ReplicatedCommand{
			Role: distributedtxn.ReplicatedRoleTarget, ID: id,
			ControllerEpoch: 1, ExecutionPinDigest: pinDigest,
			BeginWall: max(fenceBegin, 0),
		}
		if commit {
			base.CommitTimestamp = commitTS
		}
		var progress pagedTargetProgress
		if staged != nil {
			progress = staged.progress
		}
		paged, pagedErr := s.resolvePagedTarget(authCtx, snap, groupID, base, commit, &progress)
		if staged != nil {
			g.mu.Lock()
			staged.progress = progress
			g.mu.Unlock()
		}
		if pagedErr != nil {
			return pagedErr
		}
		if paged {
			finish(staged == nil || staged.streamed)
			return nil
		}
	}
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return routeErr
		}
		control := distributedtxn.ReplicatedCommand{
			Role:               distributedtxn.ReplicatedRoleTarget,
			Operation:          op,
			ID:                 id,
			ExpectedRevision:   2,
			PayloadKind:        distributedtxn.ReplicatedPayloadNone,
			ControllerEpoch:    1,
			ExecutionPinDigest: pinDigest,
		}
		if commit {
			// Recovery uses the same durable decision even with a cold gateway.
			control.CommitTimestamp = commitTS
		}
		cmd, encErr := s.encodeTargetCommand(route, control, nil)
		if encErr != nil {
			return encErr
		}
		s.invokeBeforePropose(control.Operation, groupID, cmd)
		proposal, propErr := s.executor.Propose(authCtx, route, cmd)
		var code uint32
		if propErr != nil {
			if next, ok := s.maybeRefresh(authCtx, snap, propErr); ok {
				snap = next
				continue
			}
			if !commit && isReplicatedWriteConflictRefusal(propErr) {
				// Already aborted or never staged on the RF3 shard; treat as idempotent abort.
				code = replicatedstate.ResultApplied
			} else if staged == nil && commit {
				if released, readErr := s.coldCommitReleased(authCtx, snap, groupID, id); readErr != nil || !released {
					return errors.Join(propErr, readErr)
				}
				code = replicatedstate.ResultApplied
			} else {
				return propErr
			}
		} else {
			var compErr error
			code, _, compErr = durableDistributedCompletion(cmd, control, proposal.Completion)
			if compErr != nil {
				return compErr
			}
			if code != replicatedstate.ResultApplied &&
				(!commit && code == replicatedstate.ResultTransactionConflict) {
				code = replicatedstate.ResultApplied
			}
		}
		if code != replicatedstate.ResultApplied && staged == nil && commit {
			released, readErr := s.coldCommitReleased(authCtx, snap, groupID, id)
			if readErr != nil {
				return readErr
			}
			if released {
				code = replicatedstate.ResultApplied
			}
		}
		if code != replicatedstate.ResultApplied {
			return fmt.Errorf("%w: unexpected resolve result code %d", ErrReplicatedTransaction, code)
		}

		finish(staged == nil)
		return nil
	}
	return ErrStaleGeneration
}

// coldCommitReleased reports whether a target a cold commit-release could
// not release is already released by a commit: found released with valid
// affected rows, or absent (released and reclaimed; see resolveTargetByID).
func (s *ReplicatedShardParticipantStore) coldCommitReleased(
	ctx context.Context,
	snap *Snapshot,
	groupID uint64,
	id distributedtxn.ID,
) (bool, error) {
	record, found, err := s.readTargetRecovery(ctx, snap, groupID, id)
	switch {
	case err != nil:
		return false, err
	case !found:
		return true, nil
	case record.State != uint8(distributedtxn.TargetReleased):
		return false, nil
	case !record.AffectedRowsValid:
		return false, fmt.Errorf("%w: target released by an abort under a commit decision", ErrReplicatedTransaction)
	default:
		return true, nil
	}
}

func stagedCommitTS(staged *replicatedStagedTxn) hlc.Timestamp {
	if staged == nil {
		return hlc.Timestamp{}
	}
	return staged.commitTS
}

// finishResolvedLocal publishes a resolved target into the local MVCC
// tracker and clears the transaction's local state.
func (s *ReplicatedShardParticipantStore) finishResolvedLocal(
	g *replicatedParticipantGroup,
	txnID uint64,
	commitTS hlc.Timestamp,
	commit bool,
) {
	g.mu.Lock()
	if staged := g.stagedTxns[txnID]; staged != nil {
		ts := commitTS
		if ts.IsEmpty() {
			ts = staged.commitTS
		}
		for _, intent := range staged.intents {
			ks := g.getOrCreateKey(intent.Key)
			if commit {
				if !ks.seeded {
					if pre, hasPre := staged.preImages[string(intent.Key)]; hasPre {
						if pre.found {
							ks.chain.Put(hlc.Timestamp{WallTime: 1}, bytes.Clone(pre.value))
						} else {
							ks.chain.Delete(hlc.Timestamp{WallTime: 1})
						}
						ks.seeded = true
					}
				}
				if intent.Op == distributedtxn.WriteOpPut {
					ks.chain.Put(ts, bytes.Clone(intent.Value))
				} else {
					ks.chain.Delete(ts)
				}
				g.pruneChainLocked(ks)
				g.indexHistory(ks, true)
				if ks.latestCommitted.Less(ts) {
					ks.latestCommitted = ts
				}
			}
			if ks.activeIntentTxn == txnID {
				g.indexHistory(ks, ks.chain.Len() > 0)
				ks.activeIntentTxn = 0
				ks.activeIntentTS = hlc.Timestamp{}
			}
		}
		delete(g.stagedTxns, txnID)
	}
	s.recordResolvedLocked(g, txnID, commit)
	g.clearTxnReadsLocked(txnID)
	g.mu.Unlock()
}

// CommitSingleGroup implements distributedtxn.SingleGroupCommitter by
// validating conflicts and proposing ReplicatedApplySingleTarget (1PC) in a
// single RF3 Raft consensus round over shardservice RPC.
func (s *ReplicatedShardParticipantStore) CommitSingleGroup(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	readKeys [][]byte,
	intents []distributedtxn.WriteIntent,
) error {
	return s.commitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, nil, intents)
}

// commitSingleGroup is the one-phase commit, with the range checks of spans
// in its command when spans is not nil.
func (s *ReplicatedShardParticipantStore) commitSingleGroup(
	ctx context.Context,
	groupID uint64,
	txnID uint64,
	readTS hlc.Timestamp,
	commitTS hlc.Timestamp,
	readKeys [][]byte,
	spans distributedtxn.ReadSpanSet,
	intents []distributedtxn.WriteIntent,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(intents) == 0 {
		return nil
	}
	if len(intents)+len(readKeys) > replicatedstate.MaxDistinctMutations {
		// More rows than one command page holds: the paged two-phase path
		// commits it. Deciding before any reservation or pre-image read keeps
		// a large write set from paying for both paths.
		return distributedtxn.ErrSingleGroupNeedsTwoPhase
	}
	authCtx, err := s.withAuthority(ctx)
	if err != nil {
		return err
	}
	g := s.getOrCreateGroup(groupID)
	snap := s.catalog.Current()

	// Atomically validate local MVCC conflicts and reserve local in-flight
	// intents before network round-trips to eliminate TOCTOU lost-update races.
	if err := reserveLocalIntents(snap, g, groupID, txnID, readTS, commitTS, readKeys, intents); err != nil {
		return err
	}
	committed := false
	handOff := false
	var txnReads *txnReadLog
	readsTaken := false
	defer func() {
		if !committed {
			releaseLocalIntents(g, txnID, intents)
		}
		if handOff {
			// The two-phase path validates the same reads.
			g.mu.Lock()
			g.restoreTxnReadsLocked(txnID, txnReads)
			g.mu.Unlock()
			return
		}
		if readsTaken {
			releaseTxnReadLog(txnReads)
			return
		}
		g.mu.Lock()
		g.clearTxnReadsLocked(txnID)
		g.mu.Unlock()
	}()

	preImages := s.capturePreImages(authCtx, groupID, txnID, g, intents)
	g.mu.Lock()
	txnReads = g.takeTxnReadsLocked(txnID)
	readsTaken = true
	g.mu.Unlock()
	for _, intent := range intents {
		if obs, hasObs := txnReads.lookup(intent.Key); hasObs {
			if pre, hasPre := preImages[string(intent.Key)]; hasPre && !obs.matches(pre.found, pre.value) {
				if uqErr := checkPreImageUniqueGlobalIndexConflict(snap, intent, obs, pre); uqErr != nil {
					return uqErr
				}
				if len(readKeys) > 0 {
					return distributedtxn.ErrSerializationFailure
				}
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intent.Key),
					ConflictTS: commitTS,
				}
			}
		}
	}

	if snap == nil {
		return ErrNoCatalog
	}
	id := s.deriveTxnID(txnID)
	pinDigest := s.deriveExecutionPinDigest(id)

	var scalarKinds map[string]replicatedKeyKind
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		route, routeErr := s.resolveRoute(snap, groupID)
		if routeErr != nil {
			return routeErr
		}
		batches, scopes, bucketBits, kinds, meta, buildErr := s.buildTargetMutations(snap, groupID, route, intents, readKeys, txnReads, g, preImages)
		if buildErr != nil {
			return buildErr
		}
		if len(meta.fallbackReadKeys) > 0 {
			if fbErr := s.validateFallbackReadKeys(authCtx, groupID, g, meta.fallbackReadKeys, txnReads); fbErr != nil {
				return fbErr
			}
		}
		scalarKinds = kinds
		var rangeChecks []byte
		if spans != nil && spans.Len() != 0 {
			writes := make(map[string]struct{}, len(intents))
			for i := range intents {
				writes[string(intents[i].Key)] = struct{}{}
			}
			var onePhase rangeCheckOnePhase
			checkErr := s.streamRangeChecks(snap, route, g, txnReads, spans, id,
				func(key []byte, _ observedKeySnapshot) bool {
					_, ok := writes[string(key)]
					return ok
				}, &onePhase)
			if errors.Is(checkErr, errRangeChecksStop) {
				// The checks exceed one command's work: they cannot all
				// apply atomically with the commit.
				handOff = true
				return distributedtxn.ErrSingleGroupNeedsTwoPhase
			}
			if checkErr != nil {
				return checkErr
			}
			if rangeChecks, checkErr = onePhase.batch.encode(); checkErr != nil {
				return checkErr
			}
			// A failed range check is a read conflict.
			meta.hasReadChecks = true
		}
		if pages, splitErr := splitTargetPages(batches); splitErr != nil {
			return splitErr
		} else if len(pages) > 1 {
			// A one-round apply is one command; a larger write set goes
			// through the paged two-phase path.
			handOff = true
			return distributedtxn.ErrSingleGroupNeedsTwoPhase
		}
		mutationDigest, digErr := replication.TransactionMutationDigest(batches)
		if digErr != nil {
			return digErr
		}
		control := distributedtxn.ReplicatedCommand{
			Role:               distributedtxn.ReplicatedRoleTarget,
			Operation:          distributedtxn.ReplicatedApplySingleTarget,
			ID:                 id,
			ExpectedRevision:   1,
			PayloadKind:        distributedtxn.ReplicatedPayloadTargetStage,
			ControllerEpoch:    1,
			ExecutionPinDigest: pinDigest,
			// A single-group commit writes no record: its begin is its
			// commit timestamp's wall, fixed for every retry at that
			// timestamp.
			BeginWall: s.txnCreationBegin(id, commitTS),
			Target: distributedtxn.TransactionTargetStage{
				CoordinatorGroup:            distributedtxn.ID(route.Group.GroupID),
				CoordinatorShardIncarnation: distributedtxn.ID(route.Group.ShardIncarnation),
				CoordinatorAllocation:       route.AllocationGeneration,
				BucketBits:                  bucketBits,
				IntentScopes:                scopes,
				MutationDigest:              mutationDigest,
			},
			Payload: rangeChecks,
		}
		cmd, encErr := s.encodeTargetCommand(route, control, batches)
		if encErr != nil {
			return encErr
		}
		s.invokeBeforePropose(control.Operation, groupID, cmd)
		proposal, propErr := s.executor.Propose(authCtx, route, cmd)
		if propErr != nil {
			if next, ok := s.maybeRefresh(authCtx, snap, propErr); ok {
				snap = next
				continue
			}
			if isReplicatedRowLockRefusal(propErr) {
				return mapReplicatedRowLockError(propErr)
			}
			if isReplicatedWriteConflictRefusal(propErr) {
				if meta.hasReadChecks || (len(readKeys) > 0 && meta.hasObservedWriteChecks) {
					return distributedtxn.ErrSerializationFailure
				}
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intents[0].Key),
					ConflictTS: commitTS,
				}
			}
			if !errors.Is(propErr, ErrReplicatedUnauthorized) &&
				!errors.Is(propErr, ErrUnauthorized) &&
				!errors.Is(propErr, ErrReplicatedRoute) &&
				!errors.Is(propErr, ErrStaleGeneration) &&
				!isReplicatedResourceRefusal(propErr) {
				return errors.Join(distributedtxn.ErrCommitOutcomeUnknown, propErr)
			}
			return propErr
		}
		code, result, compErr := durableDistributedCompletion(cmd, control, proposal.Completion)
		if compErr != nil {
			return compErr
		}
		switch code {
		case replicatedstate.ResultApplied:
			g.mu.Lock()
			for _, intent := range intents {
				ks := g.getOrCreateKey(intent.Key)
				if !ks.seeded {
					if pre, hasPre := preImages[string(intent.Key)]; hasPre {
						if pre.found {
							ks.chain.Put(hlc.Timestamp{WallTime: 1}, bytes.Clone(pre.value))
						} else {
							ks.chain.Delete(hlc.Timestamp{WallTime: 1})
						}
						ks.seeded = true
					}
				}
				if intent.Op == distributedtxn.WriteOpPut {
					ks.chain.Put(commitTS, bytes.Clone(intent.Value))
				} else {
					ks.chain.Delete(commitTS)
				}
				g.pruneChainLocked(ks)
				g.indexHistory(ks, true)
				if ks.latestCommitted.Less(commitTS) {
					ks.latestCommitted = commitTS
				}
				if k := scalarKinds[string(intent.Key)]; k != replicatedKeyKindUnknown {
					g.setScalarKind(ks, k)
				}
				if ks.activeIntentTxn == txnID {
					g.indexHistory(ks, ks.chain.Len() > 0)
					ks.activeIntentTxn = 0
					ks.activeIntentTS = hlc.Timestamp{}
				}
			}
			committed = true
			s.maybeAmortizedGCLocked(g)
			g.mu.Unlock()
			return nil
		case replicatedstate.ResultIntentBusy,
			replicatedstate.ResultIndexConflict,
			replicatedstate.ResultTransactionConflict:
			if meta.hasReadChecks || (len(readKeys) > 0 && meta.hasObservedWriteChecks) {
				return distributedtxn.ErrSerializationFailure
			}
			return &distributedtxn.WriteConflictError{
				GroupID:    groupID,
				Key:        bytes.Clone(intents[0].Key),
				ConflictTS: commitTS,
			}
		case replicatedstate.ResultKeyExists:
			if meta.hasObservedAbsentPut {
				if len(readKeys) > 0 {
					return distributedtxn.ErrSerializationFailure
				}
				return &distributedtxn.WriteConflictError{
					GroupID:    groupID,
					Key:        bytes.Clone(intents[0].Key),
					ConflictTS: commitTS,
				}
			}
			return replicatedParticipantDataRefusal(code)
		case replicatedstate.ResultUniqueIndexViolation,
			replicatedstate.ResultNotNullViolation, replicatedstate.ResultTypeViolation:
			return replicatedParticipantDataRefusalForIntents(code, snap, intents)
		case replicatedstate.ResultTransactionReclaimed:
			if proposal.Retries > 0 {
				// An earlier attempt may have applied and been reclaimed
				// since: the outcome is unknown.
				return errors.Join(distributedtxn.ErrCommitOutcomeUnknown, ErrReplicatedTransaction)
			}
			// The only attempt was refused and recorded nothing: retry at a
			// commit timestamp above the floor, whose begin clears it.
			s.observeReclaimFloor(result.Timestamp.WallTime)
			return &distributedtxn.WriteConflictError{
				GroupID: groupID, Key: bytes.Clone(intents[0].Key),
				ConflictTS: hlc.Timestamp{WallTime: result.Timestamp.WallTime}, ReadTimestampOnly: true,
			}
		default:
			return fmt.Errorf("%w: unexpected single-group commit result code %d", ErrReplicatedTransaction, code)
		}
	}
	return ErrStaleGeneration
}

// GC prunes MVCC version history older than safeTS across all tracked shard
// groups and evicts idle key entries that have no active intent and no
// remaining version history.
func (s *ReplicatedShardParticipantStore) GC(safeTS hlc.Timestamp) int {
	if safeTS.IsEmpty() {
		return 0
	}
	s.mu.RLock()
	if len(s.groups) == 0 {
		s.mu.RUnlock()
		return 0
	}
	groups := make([]*replicatedParticipantGroup, 0, len(s.groups))
	for _, g := range s.groups {
		groups = append(groups, g)
	}
	s.mu.RUnlock()

	pruned := 0
	txnReadCutoff := s.nowNano() - s.effectiveTxnReadMaxAge().Nanoseconds()
	for _, g := range groups {
		g.mu.Lock()
		for kstr, idx := range g.keyIdx {
			ks := &g.keyStates[idx]
			pruned += ks.chain.GC(safeTS)
			// The authoritative committed value resides on the RF3 shard; once
			// safeTS has passed latestCommitted and no active intent remains,
			// the chain holds at most a single redundant anchor and the entry
			// can be evicted completely so bursts never leak memory.
			if ks.activeIntentTxn == 0 && ks.chain.Len() <= 1 &&
				(ks.latestCommitted.IsEmpty() || !safeTS.Less(ks.latestCommitted)) {
				g.deleteKeyLocked(kstr, idx)
			}
		}
		g.sweepStaleTxnReadsLocked(txnReadCutoff)
		g.maybeCompactKeyStatesLocked()
		g.mu.Unlock()
	}
	return pruned
}

// InvalidateTable drops idle cached MVCC entries for table across all tracked
// shard groups so subsequent distributed reads observe external auto-commit
// writes (such as ON CONFLICT DO UPDATE) directly from the RF3 shards.
func (s *ReplicatedShardParticipantStore) InvalidateTable(table string) {
	if table == "" {
		return
	}
	prefix := string(EncodeDistributedTablePrefix(table))
	gidxPrefix := string(EncodeDistributedGlobalIndexTablePrefix(table))
	s.mu.RLock()
	if len(s.groups) == 0 {
		s.mu.RUnlock()
		return
	}
	groups := make([]*replicatedParticipantGroup, 0, len(s.groups))
	for _, g := range s.groups {
		groups = append(groups, g)
	}
	s.mu.RUnlock()

	for _, g := range groups {
		g.mu.Lock()
		for kstr, idx := range g.keyIdx {
			ks := &g.keyStates[idx]
			if ks.activeIntentTxn == 0 && (strings.HasPrefix(kstr, prefix) || strings.HasPrefix(kstr, gidxPrefix)) {
				g.deleteKeyLocked(kstr, idx)
			}
		}
		g.maybeCompactKeyStatesLocked()
		g.mu.Unlock()
	}
}

func (s *ReplicatedShardParticipantStore) recordResolvedLocked(g *replicatedParticipantGroup, txnID uint64, commit bool) {
	if _, exists := g.resolvedTxns[txnID]; !exists {
		if g.resolvedCount >= maxRetainedResolvedTxns {
			evict := g.resolvedRing[g.resolvedHead]
			delete(g.resolvedTxns, evict)
			g.resolvedRing[g.resolvedHead] = txnID
			g.resolvedHead = (g.resolvedHead + 1) % maxRetainedResolvedTxns
		} else {
			tail := (g.resolvedHead + g.resolvedCount) % maxRetainedResolvedTxns
			g.resolvedRing[tail] = txnID
			g.resolvedCount++
		}
	}
	g.resolvedTxns[txnID] = commit
	s.maybeAmortizedGCLocked(g)
}

// maybeAmortizedGCLocked performs bounded amortized MVCC pruning, key-slab
// compaction, and stale orphaned txnReads sweeping across read/1PC/2PC paths
// without requiring a dedicated background goroutine.
func (s *ReplicatedShardParticipantStore) maybeAmortizedGCLocked(g *replicatedParticipantGroup) {
	g.gcCounter++
	if g.gcCounter&1023 != 0 {
		return
	}
	if horizon := s.gcHorizon.Load(); horizon != nil {
		g.gcCutoff = (*horizon)(0)
	}
	needKeyGC := len(g.keyIdx) > participantKeyCompactMinSlots || cap(g.keyStates) > participantKeyCompactMinSlots
	needTxnReadGC := len(g.txnReads) > 0
	if !needKeyGC && !needTxnReadGC {
		return
	}
	nowNano := s.nowNano()
	cutoff := hlc.Timestamp{WallTime: nowNano - defaultParticipantMVCCRetention.Nanoseconds()}
	if horizon := s.gcHorizon.Load(); horizon != nil && needKeyGC {
		// History an active transaction may still read stays: the
		// coordinator's horizon is at or below every active ReadTS, and
		// empty while one has none yet.
		cutoff = (*horizon)(defaultParticipantMVCCRetention)
		needKeyGC = !cutoff.IsEmpty()
	}
	if needKeyGC {
		for kstr, idx := range g.keyIdx {
			ks := &g.keyStates[idx]
			ks.chain.GC(cutoff)
			if ks.activeIntentTxn == 0 && ks.chain.Len() <= 1 &&
				ks.latestCommitted.Less(cutoff) && ks.lastReadTS.Less(cutoff) {
				g.deleteKeyLocked(kstr, idx)
			}
		}
		g.maybeCompactKeyStatesLocked()
	}
	if needTxnReadGC {
		g.sweepStaleTxnReadsLocked(nowNano - s.effectiveTxnReadMaxAge().Nanoseconds())
	}
}

// CleanupTxn releases any retained per-transaction SSI read-tracking state for
// txnID across all tracked shard groups. It is invoked when a transaction
// finishes without calling ResolveIntent or CommitSingleGroup (for example on
// read-only commit, rollback, or coordinator expiration reaping).
func (s *ReplicatedShardParticipantStore) CleanupTxn(txnID uint64) {
	if s == nil || txnID == 0 {
		return
	}
	s.mu.RLock()
	if len(s.groups) == 0 {
		s.mu.RUnlock()
		return
	}
	groups := make([]*replicatedParticipantGroup, 0, len(s.groups))
	for _, g := range s.groups {
		groups = append(groups, g)
	}
	s.mu.RUnlock()

	for _, g := range groups {
		g.mu.Lock()
		g.clearTxnReadsLocked(txnID)
		s.maybeAmortizedGCLocked(g)
		g.mu.Unlock()
	}
}

// Ensure interface conformance at compile time.
var (
	_ distributedtxn.ParticipantStore       = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.SingleGroupCommitter   = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.ParticipantKeyPager    = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.ParticipantBatchReader = (*ReplicatedShardParticipantStore)(nil)
	_ distributedtxn.ParticipantTxnCleaner  = (*ReplicatedShardParticipantStore)(nil)
)
