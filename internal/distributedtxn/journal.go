package distributedtxn

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

var (
	ErrJournalClosed                   = errors.New("distributed transaction journal is closed")
	ErrJournalConflict                 = errors.New("distributed transaction journal identity conflicts with durable state")
	ErrJournalNotFound                 = errors.New("distributed transaction journal identity was not found")
	ErrJournalBusy                     = errors.New("distributed transaction journal has another active participant")
	ErrOutcomeUnknown                  = errors.New("distributed transaction journal durability outcome is unknown")
	journalEntryMagic                  = [4]byte{'V', 'T', 'J', '1'}
	compactedCoordinatorTombstoneMagic = [4]byte{'V', 'T', 'C', 'T'}
	compactedTargetTombstoneMagic      = [4]byte{'V', 'T', 'T', 'T'}
)

const (
	journalEntryHeaderBytes            = 40
	compactedCoordinatorTombstoneBytes = 4 + 1 + 32
	compactedTargetTombstoneBytes      = 4 + 32 + 32
	maxRetainedJournalBufBytes         = 256 << 10
	maxRetainedJournalOps              = 256
	journalPreallocChunkBytes          = int64(1 << 20)
	journalGroupCommitMaxBatch         = 256
	journalGroupCommitBurstWait        = 200 * time.Microsecond
	// maxGroupCommitBatchBytes keeps every coalesced Write within the single-entry
	// torn-EOF-tail recovery bound (isTornEOFTail) and avoids 32-bit int overflow.
	maxGroupCommitBatchBytes = uint64(journalEntryHeaderBytes) + MaxTargetRecordBytes + 4

	// MaxRetainedJournalBytes is one live journal generation's finite on-disk
	// admission bound. Appends stay within the generation until canonical
	// compaction atomically replaces it and reclaims superseded transitions and
	// retired manifest pages. Data admission reserves the exact worst-case
	// decision/retirement bytes for every active record, so reaching the ceiling
	// cannot strand admitted work. This is a byte bound, never a transaction or
	// target-count bound.
	MaxRetainedJournalBytes = uint64(8 << 30)

	// MaxActiveManifestBytes bounds exact resident segmented-page bytes across
	// all non-retired coordinators in one journal. Retiring a coordinator drops
	// its pages immediately while retaining its fixed tombstone/status.
	MaxActiveManifestBytes = uint64(512 << 20)
)

type journalEntryKind uint8

const (
	journalCoordinatorStage journalEntryKind = iota + 1
	journalTargetStage
	journalCoordinatorTransition
	journalTargetTransition
	journalTargetFence
	journalManifestSegment
	journalManifestCoordinatorStage
	journalManifestCoordinatorSeal
	journalCompactedCoordinator
	journalCompactedTarget
	// journalRetiredPulse is the slot of the retired logical recovery pulse;
	// a journal holding one is refused at replay.
	journalRetiredPulse
	journalInteractiveDecision
	journalInteractiveDecisionResolved
)

type RecordRole uint8

const (
	RoleInvalid RecordRole = iota
	RoleCoordinator
	RoleTarget
)

// Status is the allocation-free result of a journal lookup or transition.
// Exactly one typed state is populated according to Role.
type Status struct {
	Role             RecordRole
	ID               ID
	Revision         uint64
	CoordinatorState CoordinatorState
	TargetState      TargetState
	MutationDigest   Digest
}

type journalRecord struct {
	status Status
	// recoveryExpiry is when a staging coordinator's recovery lease ends,
	// in Unix nanoseconds of this process's clock. Staging the coordinator
	// and each later step of its owner (a manifest segment, the seal) move
	// it to now + RecoveryLease. It is not journaled: replay starts a full
	// lease, which only delays recovery of a coordinator found staging.
	recoveryExpiry int64
	stage          []byte
	stageDigest    Digest
	stageDigested  bool
	bucketBits     uint8
	scopes         []IntentScope
	manifest       ManifestDescriptor
	hasManifest    bool
}

func (r *journalRecord) matchesStage(raw []byte) bool {
	if len(r.stage) > 0 {
		return bytes.Equal(r.stage, raw)
	}
	if r.stageDigested {
		return r.stageDigest == sha256.Sum256(raw)
	}
	return false
}

func (r *journalRecord) hasStage() bool {
	return len(r.stage) > 0 || r.stageDigested
}

func (r *journalRecord) stageHash() (Digest, bool) {
	if len(r.stage) > 0 {
		return sha256.Sum256(r.stage), true
	}
	return r.stageDigest, r.stageDigested
}

type journalManifest struct {
	segments            [][]byte
	targetCount         uint64
	encodedBytes        uint64
	chain               Digest
	lastDistribution    [MaxShardIdentityBytes]byte
	lastShard           [MaxShardIdentityBytes]byte
	lastDistributionLen uint8
	lastShardLen        uint8
}

type barrierScope struct {
	start uint32
	end   uint32
	id    ID
}

type journalCommitBatch struct {
	done chan struct{}
	lead chan struct{}
	err  error
}

const journalInFlightLinearCap = 32

type inFlightIDEntry struct {
	id   ID
	done chan struct{}
}

type inFlightTargetScope struct {
	id         ID
	bucketBits uint8
	scopes     []IntentScope
	done       chan struct{}
}

type journalDecisionRecord struct {
	raw      []byte
	status   TxnDecisionStatus
	resolved bool
	reserve  uint64
}

type journalCommitOp struct {
	kind       journalEntryKind
	id         ID
	entryBytes uint64
	reserve    uint64
	manifest   uint64

	status         Status
	raw            []byte
	bucketBits     uint8
	scopes         []IntentScope
	manifestDesc   ManifestDescriptor
	coordNext      CoordinatorState
	targetNext     TargetState
	decisionTxnID  uint64
	decisionStatus TxnDecisionStatus

	segIndex       uint32
	segTargetCount uint32
	segDigest      Digest
	lastDist       [MaxShardIdentityBytes]byte
	lastShard      [MaxShardIdentityBytes]byte
	lastDistLen    uint8
	lastShardLen   uint8
}

type idSlot[V any] struct {
	key  ID
	val  V
	used bool
}

// idTable is a flat, open-addressed hash table keyed by 16-byte ID with Knuth
// Algorithm R backward-shift deletion.
type idTable[V any] struct {
	slots []idSlot[V]
	n     int
}

func idHash(id ID) uint64 {
	lo := uint64(id[0]) | uint64(id[1])<<8 | uint64(id[2])<<16 | uint64(id[3])<<24 |
		uint64(id[4])<<32 | uint64(id[5])<<40 | uint64(id[6])<<48 | uint64(id[7])<<56
	hi := uint64(id[8]) | uint64(id[9])<<8 | uint64(id[10])<<16 | uint64(id[11])<<24 |
		uint64(id[12])<<32 | uint64(id[13])<<40 | uint64(id[14])<<48 | uint64(id[15])<<56
	return u64Hash(lo ^ u64Hash(hi*0x9e3779b97f4a7c15))
}

func (t *idTable[V]) len() int { return t.n }

func (t *idTable[V]) reset() {
	if len(t.slots) > 0 {
		clear(t.slots)
	}
	t.n = 0
}

func (t *idTable[V]) grow(newCap int) {
	old := t.slots
	t.slots = make([]idSlot[V], newCap)
	mask := uint64(newCap - 1)
	for i := range old {
		if !old[i].used {
			continue
		}
		pos := idHash(old[i].key) & mask
		for t.slots[pos].used {
			pos = (pos + 1) & mask
		}
		t.slots[pos] = old[i]
	}
}

func (t *idTable[V]) getOrZero(key ID) V {
	if len(t.slots) == 0 {
		var zero V
		return zero
	}
	mask := uint64(len(t.slots) - 1)
	pos := idHash(key) & mask
	for {
		s := &t.slots[pos]
		if !s.used {
			var zero V
			return zero
		}
		if s.key == key {
			return s.val
		}
		pos = (pos + 1) & mask
	}
}

func (t *idTable[V]) set(key ID, val V) {
	if len(t.slots) == 0 {
		t.slots = make([]idSlot[V], 16)
	} else if (t.n+1)*2 > len(t.slots) {
		t.grow(len(t.slots) * 2)
	}
	mask := uint64(len(t.slots) - 1)
	pos := idHash(key) & mask
	for {
		s := &t.slots[pos]
		if !s.used {
			s.key = key
			s.val = val
			s.used = true
			t.n++
			return
		}
		if s.key == key {
			s.val = val
			return
		}
		pos = (pos + 1) & mask
	}
}

func (t *idTable[V]) delete(key ID) bool {
	if t.n == 0 || len(t.slots) == 0 {
		return false
	}
	mask := uint64(len(t.slots) - 1)
	pos := idHash(key) & mask
	for {
		s := &t.slots[pos]
		if !s.used {
			return false
		}
		if s.key == key {
			break
		}
		pos = (pos + 1) & mask
	}
	t.n--
	i := pos
	j := i
	for {
		j = (j + 1) & mask
		if !t.slots[j].used {
			break
		}
		k := idHash(t.slots[j].key) & mask
		if i <= j {
			if i < k && k <= j {
				continue
			}
		} else {
			if i < k || k <= j {
				continue
			}
		}
		t.slots[i] = t.slots[j]
		i = j
	}
	var zero idSlot[V]
	t.slots[i] = zero
	return true
}

// Journal is one shard-local, append-only transaction journal. Stage payloads
// are written once; state changes append fixed-size deltas. Concurrent appends
// coalesce via flat-combining group commit into a single Write + fsync. The
// in-memory index is published only after fsync succeeds, and a sync failure
// poisons the handle for every waiter in the batch and all subsequent callers.
type Journal struct {
	mu                  sync.RWMutex
	file                *os.File
	coordinators        idTable[*journalRecord]
	targets             idTable[*journalRecord]
	manifests           idTable[*journalManifest]
	decisions           u64Table[*journalDecisionRecord]
	unresolvedDecisions u64Table[struct{}]
	maxDecisionTxnID    uint64
	retainedBytes       uint64
	manifestBytes       uint64
	controlReserve      uint64
	sticky              error
	closed              bool
	closing             bool
	draining            bool
	barriers            int
	globalBarriers      int
	barrierBits         uint8
	barrierIndex        []barrierScope
	barrierChanged      chan struct{}
	path                string

	// Group-commit flat-combining state (protected by mu).
	flushing              bool
	inFlightOps           int
	pendingRetainedBytes  uint64
	pendingManifestBytes  uint64
	pendingControlReserve uint64
	inFlightIDs           []inFlightIDEntry
	inFlightIDMap         idTable[chan struct{}]
	inFlightTargets       []inFlightTargetScope
	pendingBatch          *journalCommitBatch
	pendingBuf            []byte
	flushBuf              []byte
	pendingOps            []journalCommitOp
	flushOps              []journalCommitOp
	directBuf             []byte
	drainCh               chan struct{}
	compactDone           chan struct{}
	syncHook              func(*os.File) error

	// Preallocation tracking (protected by mu; tracks j.file identity so
	// atomic compaction swaps automatically refresh offset/preallocEnd).
	preallocFile *os.File
	fileOffset   int64
	preallocEnd  int64

	// Zero-goroutine wave-coalescing group-commit state and counters.
	lastBatchSize atomic.Int32
	pendingLen    atomic.Int32
	closingFlag   atomic.Bool
	gcBatches     atomic.Uint64
	gcOps         atomic.Uint64
	gcSyncs       atomic.Uint64
	gcMaxBatch    atomic.Uint64
}

// JournalGroupCommitStats summarizes coalesced fsync group-commit activity.
type JournalGroupCommitStats struct {
	Batches  uint64
	Ops      uint64
	Syncs    uint64
	MaxBatch uint64
}

// GroupCommitStats returns a snapshot of the journal's leader-follower group
// commit counters.
func (j *Journal) GroupCommitStats() JournalGroupCommitStats {
	if j == nil {
		return JournalGroupCommitStats{}
	}
	return JournalGroupCommitStats{
		Batches:  j.gcBatches.Load(),
		Ops:      j.gcOps.Load(),
		Syncs:    j.gcSyncs.Load(),
		MaxBatch: j.gcMaxBatch.Load(),
	}
}

// JournalUsage is an exact byte-accounting snapshot. ControlReserveBytes is
// already unavailable to new data: it is held for decisions and retirement of
// admitted records.
type JournalUsage struct {
	RetainedBytes       uint64
	ActiveManifestBytes uint64
	ControlReserveBytes uint64
}

func journalEncodedEntryBytes(payloadBytes int) uint64 {
	return uint64(journalEntryHeaderBytes) + uint64(payloadBytes) + 4
}

func (state CoordinatorState) controlReserve(manifest bool) uint64 {
	const transition = uint64(journalEntryHeaderBytes + 4)
	switch state {
	case CoordinatorStaging:
		if manifest {
			return journalEncodedEntryBytes(manifestDescriptorBytes) + transition
		}
		return transition * 2
	case CoordinatorCommitted, CoordinatorAborted:
		return transition
	default:
		return 0
	}
}

// journalNow is the journal's lease clock, in Unix nanoseconds.
var journalNow = func() int64 { return time.Now().UnixNano() }

// coordinatorStageLease is the recovery lease of a coordinator stage
// record. Both stage formats carry it at bytes 24..32.
func coordinatorStageLease(stage []byte) int64 {
	if len(stage) < 32 {
		return 0
	}
	return int64(binary.LittleEndian.Uint64(stage[24:32]))
}

// renewRecoveryLocked moves a staging coordinator's recovery expiry to now
// plus its lease, never lowering it.
func (record *journalRecord) renewRecoveryLocked(now int64) {
	if record == nil || record.status.CoordinatorState != CoordinatorStaging {
		return
	}
	lease := coordinatorStageLease(record.stage)
	expiry := now + lease
	if lease > 0 && expiry < now {
		expiry = math.MaxInt64
	}
	record.recoveryExpiry = max(record.recoveryExpiry, expiry)
}

func (state TargetState) controlReserve() uint64 {
	const transition = uint64(journalEntryHeaderBytes + 4)
	switch state {
	case TargetStaged:
		return transition * 3
	case TargetPrepared:
		return transition * 2
	case TargetApplied:
		return transition
	default:
		return 0
	}
}

func (j *Journal) admitsDataLocked(payloadBytes int, additionalReserve uint64) bool {
	entryBytes := journalEncodedEntryBytes(payloadBytes)
	retained := j.retainedBytes + j.pendingRetainedBytes
	reserve := j.controlReserve + j.pendingControlReserve
	if retained < j.retainedBytes || reserve < j.controlReserve ||
		retained > MaxRetainedJournalBytes ||
		reserve > MaxRetainedJournalBytes-retained {
		return false
	}
	available := MaxRetainedJournalBytes - retained - reserve
	return entryBytes <= available && additionalReserve <= available-entryBytes
}

func (j *Journal) replaceControlReserveLocked(old, next uint64) {
	if old > j.controlReserve {
		// Preserve fail-closed admission if a future internal caller violates
		// the accounting invariant after its control entry is already durable.
		j.controlReserve = MaxRetainedJournalBytes + 1
		return
	}
	j.controlReserve = j.controlReserve - old + next
}

func (j *Journal) rebuildControlReserveLocked() error {
	var reserve uint64
	add := func(bytes uint64) bool {
		if bytes > MaxRetainedJournalBytes-reserve {
			return false
		}
		reserve += bytes
		return true
	}
	for i := range j.coordinators.slots {
		if !j.coordinators.slots[i].used {
			continue
		}
		record := j.coordinators.slots[i].val
		if !add(record.status.CoordinatorState.controlReserve(record.hasManifest)) {
			return ErrTooLarge
		}
	}
	for i := range j.targets.slots {
		if !j.targets.slots[i].used {
			continue
		}
		record := j.targets.slots[i].val
		if !add(record.status.TargetState.controlReserve()) {
			return ErrTooLarge
		}
	}
	ok := true
	j.decisions.forEach(func(_ uint64, record *journalDecisionRecord) bool {
		if !add(record.reserve) {
			ok = false
			return false
		}
		return true
	})
	if !ok {
		return ErrTooLarge
	}
	if j.retainedBytes > MaxRetainedJournalBytes ||
		reserve > MaxRetainedJournalBytes-j.retainedBytes {
		return ErrTooLarge
	}
	j.controlReserve = reserve
	return nil
}

// OpenJournal opens or creates path, recovers every checksummed entry, and
// removes only a torn final write. Corruption before the tail fails closed.
func OpenJournal(path string) (*Journal, error) {
	if path == "" {
		return nil, errors.New("distributed transaction journal path is empty")
	}
	_, statErr := os.Stat(path)
	created := errors.Is(statErr, os.ErrNotExist)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if created {
		_ = storeio.PreallocateFile(file, journalPreallocChunkBytes)
		dir, openErr := os.Open(filepath.Dir(path))
		if openErr != nil {
			_ = file.Close()
			return nil, openErr
		}
		err = pageio.DataSync(dir)
		err = errors.Join(err, dir.Close())
		if err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	var initPrealloc int64
	if created {
		initPrealloc = journalPreallocChunkBytes
	} else if st, serr := file.Stat(); serr == nil {
		initPrealloc = st.Size()
	}
	j := &Journal{
		file:           file,
		barrierChanged: make(chan struct{}), path: path,
		pendingBuf:   make([]byte, 0, 4096),
		flushBuf:     make([]byte, 0, 4096),
		preallocFile: file,
		preallocEnd:  initPrealloc,
	}
	if err := j.recover(); err != nil {
		_ = file.Close()
		return nil, err
	}
	if st, serr := file.Stat(); serr == nil {
		j.fileOffset = st.Size()
		if j.fileOffset > j.preallocEnd {
			j.preallocEnd = j.fileOffset
		}
	}
	// A compaction temporary is never authoritative: before rename the current
	// journal is authoritative, and after rename the temporary name is absent.
	// Reclaim a crash-left workspace only after the primary recovered cleanly.
	if err := removeStaleJournalCompaction(path); err != nil {
		_ = file.Close()
		return nil, err
	}
	return j, nil
}

func (j *Journal) Usage() JournalUsage {
	if j == nil {
		return JournalUsage{}
	}
	j.mu.RLock()
	defer j.mu.RUnlock()
	return JournalUsage{
		RetainedBytes:       j.retainedBytes,
		ActiveManifestBytes: j.manifestBytes,
		ControlReserveBytes: j.controlReserve,
	}
}

// CoordinatorStatus returns only the coordinator role for id. A coordinator
// shard may also be a data target for the same transaction, so protocol
// callers must not use the compatibility Status lookup when the role matters.

func (j *Journal) Close() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closing = true
	j.closingFlag.Store(true)
	j.drainInFlightLocked()
	if j.closed {
		return nil
	}
	j.closed = true
	close(j.barrierChanged)
	return j.file.Close()
}
