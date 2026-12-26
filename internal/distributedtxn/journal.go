package distributedtxn

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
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

// Journal is one shard-local, append-only transaction journal. Stage payloads
// are written once; state changes append fixed-size deltas. Concurrent appends
// coalesce via flat-combining group commit into a single Write + fsync. The
// in-memory index is published only after fsync succeeds, and a sync failure
// poisons the handle for every waiter in the batch and all subsequent callers.
type Journal struct {
	mu                  sync.RWMutex
	file                *os.File
	coordinators        map[ID]*journalRecord
	targets             map[ID]*journalRecord
	manifests           map[ID]*journalManifest
	decisions           map[uint64]*journalDecisionRecord
	unresolvedDecisions map[uint64]struct{}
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
	inFlightIDMap         map[ID]chan struct{}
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

func coordinatorControlReserve(state CoordinatorState, manifest bool) uint64 {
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

func coordinatorStatusControlReserve(status Status, manifest bool) uint64 {
	return coordinatorControlReserve(status.CoordinatorState, manifest)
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
func renewRecoveryLocked(record *journalRecord, now int64) {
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

func targetControlReserve(state TargetState) uint64 {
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
	for _, record := range j.coordinators {
		if !add(coordinatorStatusControlReserve(record.status, record.hasManifest)) {
			return ErrTooLarge
		}
	}
	for _, record := range j.targets {
		if !add(targetControlReserve(record.status.TargetState)) {
			return ErrTooLarge
		}
	}
	for _, record := range j.decisions {
		if !add(record.reserve) {
			return ErrTooLarge
		}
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
		file: file, coordinators: make(map[ID]*journalRecord),
		targets: make(map[ID]*journalRecord), manifests: make(map[ID]*journalManifest),
		decisions:           make(map[uint64]*journalDecisionRecord),
		unresolvedDecisions: make(map[uint64]struct{}),
		barrierChanged:      make(chan struct{}), path: path,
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

func appendJournalEntry(dst []byte, kind journalEntryKind, state byte, revision uint64, id ID, payload []byte) []byte {
	entryBytes := int(journalEncodedEntryBytes(len(payload)))
	start := len(dst)
	dst = slices.Grow(dst, entryBytes)
	dst = dst[:start+entryBytes]
	entry := dst[start:]
	copy(entry[:4], journalEntryMagic[:])
	entry[4], entry[5] = byte(kind), state
	entry[6], entry[7] = 0, 0
	binary.LittleEndian.PutUint32(entry[8:12], uint32(len(payload)))
	binary.LittleEndian.PutUint64(entry[12:20], revision)
	copy(entry[20:36], id[:])
	binary.LittleEndian.PutUint32(entry[36:40], crc32.Checksum(entry[:36], castagnoli))
	copy(entry[journalEntryHeaderBytes:], payload)
	binary.LittleEndian.PutUint32(entry[len(entry)-4:], crc32.Checksum(entry[:len(entry)-4], castagnoli))
	return dst
}

func encodeJournalEntry(kind journalEntryKind, state byte, revision uint64, id ID, payload []byte) []byte {
	return appendJournalEntry(nil, kind, state, revision, id, payload)
}

func validJournalEntryHeader(header []byte) (int64, bool, bool) {
	if len(header) < journalEntryHeaderBytes ||
		!equal4(header[:4], journalEntryMagic) ||
		binary.LittleEndian.Uint16(header[6:8]) != 0 ||
		binary.LittleEndian.Uint32(header[36:40]) != crc32.Checksum(header[:36], castagnoli) {
		return 0, false, false
	}
	payloadBytes := int64(binary.LittleEndian.Uint32(header[8:12]))
	if payloadBytes < 0 || payloadBytes > MaxTargetRecordBytes {
		return payloadBytes, true, false
	}
	return payloadBytes, true, true
}

func (j *Journal) isTornEOFTail(offset, size int64) bool {
	remaining := size - offset
	// Allow up to one 64 KiB filesystem block of EOF-extension slack beyond
	// the maximum valid entry size.
	const maxTornEOFTailBytes = int64(journalEntryHeaderBytes) + MaxTargetRecordBytes + 4 + (64 << 10)
	if remaining <= 0 || remaining > maxTornEOFTailBytes {
		return false
	}
	// A torn EOF tail cannot precede any subsequent valid committed entry.
	// Scan [offset+1, size) for any valid VTJ1 entry; if one exists, the
	// corruption at offset is mid-log bit-rot and must fail closed.
	const scanChunkBytes = 64 << 10
	buf := make([]byte, scanChunkBytes)
	var candHeader [journalEntryHeaderBytes]byte
	var candBuf []byte
	pos := offset + 1
	for pos < size {
		toRead := min(int64(len(buf)), size-pos)
		n, err := j.file.ReadAt(buf[:toRead], pos)
		if n <= 0 {
			return false
		}
		window := buf[:n]
		search := 0
		for search < len(window) {
			idx := bytes.Index(window[search:], journalEntryMagic[:])
			if idx < 0 {
				break
			}
			cand := pos + int64(search+idx)
			if size-cand >= journalEntryHeaderBytes {
				if _, readErr := j.file.ReadAt(candHeader[:], cand); readErr == nil {
					payloadBytes, _, ok := validJournalEntryHeader(candHeader[:])
					if ok {
						entryBytes := int64(journalEntryHeaderBytes) + payloadBytes + 4
						if cand+entryBytes <= size {
							var candEntry []byte
							if entryBytes <= 1<<20 {
								if int64(cap(candBuf)) < entryBytes {
									candBuf = make([]byte, entryBytes)
								}
								candEntry = candBuf[:entryBytes]
							} else {
								candEntry = make([]byte, entryBytes)
							}
							if _, readErr := j.file.ReadAt(candEntry, cand); readErr == nil &&
								binary.LittleEndian.Uint32(candEntry[len(candEntry)-4:]) ==
									crc32.Checksum(candEntry[:len(candEntry)-4], castagnoli) {
								return false
							}
						}
					}
				}
			}
			search += idx + 1
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return false
		}
		if pos+int64(n) >= size {
			break
		}
		// Overlap by 3 bytes so a 4-byte magic spanning chunk boundaries is not missed.
		step := int64(n) - 3
		if step <= 0 {
			break
		}
		pos += step
	}
	return true
}

func (j *Journal) recover() error {
	info, err := j.file.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	if size < 0 || uint64(size) > MaxRetainedJournalBytes {
		return ErrTooLarge
	}
	var offset int64
	var header [journalEntryHeaderBytes]byte
	var entryScratch []byte
	var targetScratch []TransactionTargetRef
	var identityScratch []byte
	for offset < size {
		remaining := size - offset
		if remaining < journalEntryHeaderBytes {
			return j.truncateTornTail(offset)
		}
		if _, err := j.file.ReadAt(header[:], offset); err != nil {
			return err
		}
		payloadBytes, headerCRCValid, sizeValid := validJournalEntryHeader(header[:])
		if headerCRCValid && !sizeValid {
			return ErrTooLarge
		}
		if !headerCRCValid {
			if j.isTornEOFTail(offset, size) {
				return j.truncateTornTail(offset)
			}
			return ErrCorrupt
		}
		entryBytes := int64(journalEntryHeaderBytes) + payloadBytes + 4
		if entryBytes > remaining {
			if j.isTornEOFTail(offset, size) {
				return j.truncateTornTail(offset)
			}
			return ErrCorrupt
		}
		var entry []byte
		if entryBytes <= 1<<20 {
			if int64(cap(entryScratch)) < entryBytes {
				entryScratch = make([]byte, entryBytes)
			}
			entry = entryScratch[:entryBytes]
		} else {
			entry = make([]byte, entryBytes)
		}
		if _, err := j.file.ReadAt(entry, offset); err != nil {
			return err
		}
		if binary.LittleEndian.Uint32(entry[len(entry)-4:]) !=
			crc32.Checksum(entry[:len(entry)-4], castagnoli) {
			if entryBytes == remaining || j.isTornEOFTail(offset, size) {
				return j.truncateTornTail(offset)
			}
			return ErrCorrupt
		}
		if journalEntryKind(entry[4]) == journalManifestSegment && targetScratch == nil {
			targetScratch = make([]TransactionTargetRef, MaxManifestPageTargets)
			identityScratch = make([]byte, MaxManifestPageTargets*MaxShardIdentityBytes*2)
		}
		if err := j.replayEntry(entry, targetScratch, identityScratch); err != nil {
			return err
		}
		offset += entryBytes
	}
	j.retainedBytes = uint64(offset)
	if err := j.rebuildControlReserveLocked(); err != nil {
		return err
	}
	_, err = j.file.Seek(0, io.SeekEnd)
	return err
}

func (j *Journal) truncateTornTail(offset int64) error {
	if err := j.file.Truncate(offset); err != nil {
		return err
	}
	if err := pageio.DataSync(j.file); err != nil {
		return err
	}
	j.retainedBytes = uint64(offset)
	if err := j.rebuildControlReserveLocked(); err != nil {
		return err
	}
	_, err := j.file.Seek(0, io.SeekEnd)
	return err
}

func (j *Journal) replayEntry(
	entry []byte,
	targetScratch []TransactionTargetRef, identityScratch []byte,
) error {
	kind := journalEntryKind(entry[4])
	state := entry[5]
	revision := binary.LittleEndian.Uint64(entry[12:20])
	var id ID
	copy(id[:], entry[20:36])
	payload := entry[journalEntryHeaderBytes : len(entry)-4]
	switch kind {
	case journalCoordinatorStage:
		record, err := OpenCoordinator(payload)
		if err != nil || record.ID != id || record.Revision != revision || byte(record.State) != state {
			return ErrCorrupt
		}
		return j.replayCoordinatorStage(payload, record)
	case journalTargetStage:
		var scopes [MaxIntentScopes]IntentScope
		record, err := OpenTargetInto(payload, scopes[:])
		if err != nil || record.ID != id || record.Revision != revision || byte(record.State) != state {
			return ErrCorrupt
		}
		return j.replayTargetStage(payload, record)
	case journalCoordinatorTransition:
		if len(payload) != 0 {
			return ErrCorrupt
		}
		return j.replayCoordinatorTransition(id, revision, CoordinatorState(state))
	case journalTargetTransition:
		if len(payload) != 0 {
			return ErrCorrupt
		}
		return j.replayTargetTransition(id, revision, TargetState(state))
	case journalTargetFence:
		if len(payload) != 0 || TargetState(state) != TargetAborted || revision != 2 {
			return ErrCorrupt
		}
		return j.replayTargetFence(id)
	case journalManifestSegment:
		if state != 0 || revision == 0 {
			return ErrCorrupt
		}
		page, err := OpenManifestSegment(payload, targetScratch, identityScratch)
		if err != nil || uint64(page.Segment.Index)+1 != revision {
			return ErrCorrupt
		}
		return j.replayManifestSegment(id, payload, page)
	case journalManifestCoordinatorStage:
		record, err := OpenManifestCoordinator(payload)
		if err != nil || record.ID != id || record.Revision != revision || byte(record.State) != state {
			return ErrCorrupt
		}
		return j.replayManifestCoordinatorStage(payload, record)
	case journalManifestCoordinatorSeal:
		if len(payload) != manifestDescriptorBytes {
			return ErrCorrupt
		}
		descriptor := openManifestDescriptor(payload)
		if !descriptor.valid() {
			return ErrCorrupt
		}
		return j.replayManifestCoordinatorSeal(id, revision, CoordinatorState(state), descriptor)
	case journalCompactedCoordinator:
		return j.replayCompactedCoordinator(id, revision, CoordinatorState(state), payload)
	case journalCompactedTarget:
		return j.replayCompactedTarget(id, revision, TargetState(state), payload)
	case journalInteractiveDecision:
		return j.replayInteractiveDecision(id, revision, TxnDecisionStatus(state), payload)
	case journalInteractiveDecisionResolved:
		if len(payload) != 0 || state != 0 {
			return ErrCorrupt
		}
		return j.replayInteractiveDecisionResolved(id, revision)
	default:
		return ErrUnsupported
	}
}

// replayCompactedCoordinator restores a retired coordinator tombstone without
// replaying its (potentially very large) segmented target manifest or full stage.
func (j *Journal) replayCompactedCoordinator(
	id ID,
	revision uint64,
	state CoordinatorState,
	raw []byte,
) error {
	if id.IsZero() || revision != 3 || state != CoordinatorRetired || j.coordinators[id] != nil {
		return ErrCorrupt
	}
	if len(raw) == compactedCoordinatorTombstoneBytes && equal4(raw[:4], compactedCoordinatorTombstoneMagic) {
		flags := raw[4]
		if flags > 1 {
			return ErrCorrupt
		}
		var stageDigest Digest
		copy(stageDigest[:], raw[5:37])
		j.coordinators[id] = &journalRecord{
			status: Status{
				Role: RoleCoordinator, ID: id, Revision: revision, CoordinatorState: state,
			},
			stageDigest:   stageDigest,
			stageDigested: true,
			hasManifest:   flags == 1,
		}
		return nil
	}
	if len(raw) >= 4 && equal4(raw[:4], coordinatorMagic) {
		var scratch [MaxInlineTargets]TransactionTargetRef
		record, err := OpenCoordinatorInto(raw, scratch[:])
		if err != nil || record.ID != id || record.Revision != 1 ||
			record.State != CoordinatorStaging {
			return ErrCorrupt
		}
		j.coordinators[id] = &journalRecord{status: Status{
			Role: RoleCoordinator, ID: id, Revision: revision, CoordinatorState: state,
		}, stage: bytes.Clone(raw)}
		return nil
	}
	record, err := OpenManifestCoordinator(raw)
	if err != nil || record.ID != id || record.Revision != 1 ||
		record.State != CoordinatorStaging {
		return ErrCorrupt
	}
	j.coordinators[id] = &journalRecord{status: Status{
		Role: RoleCoordinator, ID: id, Revision: revision, CoordinatorState: state,
	}, stage: bytes.Clone(raw), manifest: record.Manifest, hasManifest: true}
	return nil
}

// replayCompactedTarget restores a terminal target tombstone in one compact entry.
func (j *Journal) replayCompactedTarget(
	id ID,
	revision uint64,
	state TargetState,
	raw []byte,
) error {
	if id.IsZero() || j.targets[id] != nil ||
		(state != TargetAborted && state != TargetReleased) {
		return ErrCorrupt
	}
	if len(raw) == 0 {
		if state != TargetAborted || revision != 2 {
			return ErrCorrupt
		}
		j.targets[id] = &journalRecord{status: Status{
			Role: RoleTarget, ID: id, Revision: revision, TargetState: state,
		}}
		return nil
	}
	if len(raw) == compactedTargetTombstoneBytes && equal4(raw[:4], compactedTargetTombstoneMagic) {
		if (state == TargetAborted && (revision < 2 || revision > 3)) ||
			(state == TargetReleased && (revision < 3 || revision > 4)) {
			return ErrCorrupt
		}
		var stageDigest, mutationDigest Digest
		copy(stageDigest[:], raw[4:36])
		copy(mutationDigest[:], raw[36:68])
		j.targets[id] = &journalRecord{
			status: Status{
				Role: RoleTarget, ID: id, Revision: revision,
				TargetState: state, MutationDigest: mutationDigest,
			},
			stageDigest:   stageDigest,
			stageDigested: true,
		}
		return nil
	}
	var scopes [MaxIntentScopes]IntentScope
	record, err := OpenTargetInto(raw, scopes[:])
	if err != nil || record.ID != id || record.Revision != 1 ||
		record.State != TargetStaged ||
		(state == TargetAborted && (revision < 2 || revision > 3)) ||
		(state == TargetReleased && (revision < 3 || revision > 4)) {
		return ErrCorrupt
	}
	j.targets[id] = &journalRecord{status: Status{
		Role: RoleTarget, ID: id, Revision: revision,
		TargetState: state, MutationDigest: record.MutationDigest,
	}, stage: bytes.Clone(raw), bucketBits: record.BucketBits,
		scopes: append([]IntentScope(nil), record.IntentScopes...)}
	return nil
}

func (j *Journal) replayTargetFence(id ID) error {
	if id.IsZero() || j.targets[id] != nil {
		return ErrCorrupt
	}
	j.targets[id] = &journalRecord{status: Status{
		Role: RoleTarget, ID: id, Revision: 2, TargetState: TargetAborted,
	}}
	return nil
}

func (j *Journal) replayCoordinatorStage(raw []byte, record CoordinatorRecord) error {
	if record.State != CoordinatorStaging {
		return ErrCorrupt
	}
	if prior := j.coordinators[record.ID]; prior != nil {
		if !bytes.Equal(prior.stage, raw) {
			return ErrJournalConflict
		}
		return nil
	}
	j.coordinators[record.ID] = &journalRecord{
		status: Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
			CoordinatorState: record.State},
		stage: bytes.Clone(raw),
	}
	renewRecoveryLocked(j.coordinators[record.ID], journalNow())
	return nil
}

func (j *Journal) replayManifestSegment(id ID, raw []byte, page ManifestPage) error {
	if id.IsZero() {
		return ErrCorrupt
	}
	coordinator := j.coordinators[id]
	if coordinator == nil || !coordinator.hasManifest ||
		coordinator.status.CoordinatorState != CoordinatorStaging {
		return ErrCorrupt
	}
	manifest := j.manifests[id]
	if manifest == nil {
		manifest = &journalManifest{}
		j.manifests[id] = manifest
	}
	index := uint64(page.Segment.Index)
	segmentCount := uint64(len(manifest.segments))
	if index < segmentCount {
		if !bytes.Equal(manifest.segments[int(index)], raw) {
			return ErrJournalConflict
		}
		return nil
	}
	if index != segmentCount ||
		page.Segment.FirstTarget != manifest.targetCount ||
		!manifestPageWithinDescriptor(manifest, page, len(raw), coordinator.manifest) {
		return ErrCorrupt
	}
	if j.manifestBytes > MaxActiveManifestBytes ||
		uint64(len(raw)) > MaxActiveManifestBytes-j.manifestBytes {
		return ErrTooLarge
	}
	first := &page.Targets[0]
	if manifest.targetCount != 0 && compareIdentityBytes(
		manifest.lastDistribution[:manifest.lastDistributionLen],
		manifest.lastShard[:manifest.lastShardLen],
		first.Distribution, first.Shard,
	) >= 0 {
		return ErrCorrupt
	}
	last := &page.Targets[len(page.Targets)-1]
	copy(manifest.lastDistribution[:], last.Distribution)
	copy(manifest.lastShard[:], last.Shard)
	manifest.lastDistributionLen = uint8(len(last.Distribution))
	manifest.lastShardLen = uint8(len(last.Shard))
	manifest.chain = appendManifestChain(manifest.chain, page.Segment.Index, page.Segment.Digest)
	manifest.targetCount += uint64(page.Segment.TargetCount)
	manifest.encodedBytes += uint64(len(raw))
	manifest.segments = append(manifest.segments, bytes.Clone(raw))
	j.manifestBytes += uint64(len(raw))
	return nil
}

func (j *Journal) replayManifestCoordinatorStage(
	raw []byte,
	record ManifestCoordinatorRecord,
) error {
	if record.State != CoordinatorStaging {
		return ErrCorrupt
	}
	if prior := j.coordinators[record.ID]; prior != nil {
		if !prior.hasManifest || !bytes.Equal(prior.stage, raw) {
			return ErrJournalConflict
		}
		return nil
	}
	j.coordinators[record.ID] = &journalRecord{
		status: Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
			CoordinatorState: record.State},
		stage: bytes.Clone(raw), manifest: record.Manifest, hasManifest: true,
	}
	renewRecoveryLocked(j.coordinators[record.ID], journalNow())
	if j.manifests[record.ID] == nil {
		j.manifests[record.ID] = &journalManifest{}
	}
	return nil
}

func (j *Journal) replayManifestCoordinatorSeal(
	id ID,
	revision uint64,
	next CoordinatorState,
	descriptor ManifestDescriptor,
) error {
	record := j.coordinators[id]
	if record == nil || !record.hasManifest || record.manifest != descriptor ||
		revision != record.status.Revision+1 ||
		(next != CoordinatorCommitted && next != CoordinatorAborted) ||
		!record.status.CoordinatorState.CanTransitionTo(next) {
		return ErrCorrupt
	}
	if next == CoordinatorCommitted && j.manifestDescriptor(id) != descriptor {
		return ErrCorrupt
	}
	record.status.Revision = revision
	record.status.CoordinatorState = next
	return nil
}

func (j *Journal) manifestDescriptor(id ID) ManifestDescriptor {
	manifest := j.manifests[id]
	if manifest == nil || manifest.targetCount == 0 || len(manifest.segments) == 0 ||
		uint64(len(manifest.segments)) > uint64(^uint32(0)) {
		return ManifestDescriptor{}
	}
	descriptor := ManifestDescriptor{
		TargetCount:  manifest.targetCount,
		EncodedBytes: manifest.encodedBytes,
		SegmentCount: uint32(len(manifest.segments)),
	}
	descriptor.Root = finishManifestRoot(manifest.chain, descriptor)
	return descriptor
}

func (j *Journal) replayTargetStage(raw []byte, record TargetRecord) error {
	if record.State != TargetStaged {
		return ErrCorrupt
	}
	if prior := j.targets[record.ID]; prior != nil {
		if !bytes.Equal(prior.stage, raw) {
			return ErrJournalConflict
		}
		return nil
	}
	j.targets[record.ID] = &journalRecord{
		status: Status{Role: RoleTarget, ID: record.ID, Revision: record.Revision,
			TargetState: record.State, MutationDigest: record.MutationDigest},
		stage: bytes.Clone(raw), bucketBits: record.BucketBits,
		scopes: append([]IntentScope(nil), record.IntentScopes...),
	}
	j.addBarrierLocked(record.ID, record.BucketBits, record.IntentScopes)
	return nil
}

func (j *Journal) replayCoordinatorTransition(id ID, revision uint64, next CoordinatorState) error {
	record := j.coordinators[id]
	if record == nil || revision != record.status.Revision+1 ||
		!record.status.CoordinatorState.CanTransitionTo(next) {
		return ErrCorrupt
	}
	record.status.Revision = revision
	record.status.CoordinatorState = next
	if next == CoordinatorRetired {
		j.releaseManifestLocked(id)
	}
	return nil
}

func (j *Journal) releaseManifestLocked(id ID) {
	manifest := j.manifests[id]
	if manifest == nil {
		return
	}
	if manifest.encodedBytes <= j.manifestBytes {
		j.manifestBytes -= manifest.encodedBytes
	} else {
		// Recovery and staging preserve this invariant. Keep future admission
		// fail-closed if an internal caller ever violates it.
		j.manifestBytes = MaxActiveManifestBytes + 1
	}
	clear(manifest.segments)
	delete(j.manifests, id)
}

func (j *Journal) replayTargetTransition(id ID, revision uint64, next TargetState) error {
	record := j.targets[id]
	if record == nil || revision != record.status.Revision+1 ||
		!record.status.TargetState.CanTransitionTo(next) {
		return ErrCorrupt
	}
	record.status.Revision = revision
	record.status.TargetState = next
	if next == TargetAborted || next == TargetReleased {
		j.removeBarrierLocked(id)
	}
	return nil
}

func (j *Journal) addBarrierLocked(id ID, bucketBits uint8, scopes []IntentScope) {
	j.barriers++
	if len(scopes) == 0 {
		j.globalBarriers++
		return
	}
	j.barrierBits = bucketBits
	for i := range scopes {
		start := scopes[i].Start
		lo, hi := 0, len(j.barrierIndex)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if j.barrierIndex[mid].start < start {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		position := lo
		j.barrierIndex = append(j.barrierIndex, barrierScope{})
		copy(j.barrierIndex[position+1:], j.barrierIndex[position:])
		j.barrierIndex[position] = barrierScope{
			start: start, end: scopes[i].End, id: id,
		}
	}
}

func (j *Journal) removeBarrierLocked(id ID) {
	if j.barriers <= 0 {
		return
	}
	record := j.targets[id]
	if record != nil && len(record.scopes) == 0 {
		if j.globalBarriers > 0 {
			j.globalBarriers--
		}
	} else {
		write := 0
		for i := range j.barrierIndex {
			if j.barrierIndex[i].id == id {
				continue
			}
			j.barrierIndex[write] = j.barrierIndex[i]
			write++
		}
		clear(j.barrierIndex[write:])
		j.barrierIndex = j.barrierIndex[:write]
		if len(j.barrierIndex) == 0 {
			j.barrierBits = 0
		}
	}
	j.barriers--
	close(j.barrierChanged)
	j.barrierChanged = make(chan struct{})
}

func writeAndSyncJournalBuf(file *os.File, buf []byte, syncHook func(*os.File) error) error {
	n, err := file.Write(buf)
	if err == nil && n != len(buf) {
		err = io.ErrShortWrite
	}
	if err == nil {
		if syncHook != nil {
			err = syncHook(file)
		} else {
			err = pageio.DataSync(file)
		}
	}
	return err
}

func (j *Journal) writeEntryLocked(kind journalEntryKind, state byte, revision uint64, id ID, payload []byte) error {
	if j.closed || j.closing {
		return ErrJournalClosed
	}
	if j.sticky != nil {
		return j.sticky
	}
	payloadBytes := uint64(len(payload))
	entryBytes := uint64(journalEntryHeaderBytes) + payloadBytes + 4
	if j.retainedBytes > MaxRetainedJournalBytes ||
		entryBytes > MaxRetainedJournalBytes-j.retainedBytes ||
		entryBytes > uint64(^uint(0)>>1) || payloadBytes > MaxTargetRecordBytes {
		return ErrTooLarge
	}
	j.directBuf = appendJournalEntry(j.directBuf[:0], kind, state, revision, id, payload)
	written := int64(len(j.directBuf))
	j.ensurePreallocLocked(j.file, len(j.directBuf))
	err := writeAndSyncJournalBuf(j.file, j.directBuf, j.syncHook)
	if cap(j.directBuf) > maxRetainedJournalBufBytes {
		j.directBuf = nil
	}
	if err != nil {
		j.sticky = errors.Join(ErrOutcomeUnknown, err)
		return j.sticky
	}
	j.fileOffset += written
	j.retainedBytes += entryBytes
	return nil
}

func (j *Journal) waitForWriteGateLocked(id ID, entryBytes uint64) error {
	for {
		if j.closed || j.closing {
			return ErrJournalClosed
		}
		if j.sticky != nil {
			return j.sticky
		}
		if j.draining {
			ch := j.compactDone
			if ch == nil {
				ch = make(chan struct{})
				j.compactDone = ch
			}
			j.mu.Unlock()
			<-ch
			j.mu.Lock()
			continue
		}
		if ch := j.inFlightChanLocked(id); ch != nil {
			j.mu.Unlock()
			<-ch
			j.mu.Lock()
			continue
		}
		if j.pendingBatch != nil && len(j.pendingBuf) > 0 &&
			(uint64(len(j.pendingBuf)) >= maxGroupCommitBatchBytes ||
				entryBytes > maxGroupCommitBatchBytes-uint64(len(j.pendingBuf))) {
			ch := j.pendingBatch.done
			j.mu.Unlock()
			<-ch
			j.mu.Lock()
			continue
		}
		return nil
	}
}

func (j *Journal) waitForTargetStageGateLocked(id ID, entryBytes uint64, bucketBits uint8, scopes []IntentScope) error {
	for {
		if err := j.waitForWriteGateLocked(id, entryBytes); err != nil {
			return err
		}
		if ch := j.inFlightTargetConflictLocked(bucketBits, scopes); ch != nil {
			j.mu.Unlock()
			<-ch
			j.mu.Lock()
			continue
		}
		return nil
	}
}

func (j *Journal) inFlightTargetConflictLocked(bucketBits uint8, access []IntentScope) chan struct{} {
	for i := range j.inFlightTargets {
		t := &j.inFlightTargets[i]
		if len(t.scopes) == 0 || len(access) == 0 || t.bucketBits != bucketBits {
			return t.done
		}
		if scopesOverlap(t.scopes, access) {
			return t.done
		}
	}
	return nil
}

func scopesOverlap(a, b []IntentScope) bool {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if a[i].End <= b[j].Start {
			i++
		} else if b[j].End <= a[i].Start {
			j++
		} else {
			return true
		}
	}
	return false
}

func (j *Journal) inFlightChanLocked(id ID) chan struct{} {
	if j.inFlightIDMap != nil {
		return j.inFlightIDMap[id]
	}
	for i := range j.inFlightIDs {
		if j.inFlightIDs[i].id == id {
			return j.inFlightIDs[i].done
		}
	}
	return nil
}

func (j *Journal) addInFlightIDLocked(id ID, done chan struct{}) {
	if j.inFlightIDMap != nil {
		j.inFlightIDMap[id] = done
		return
	}
	j.inFlightIDs = append(j.inFlightIDs, inFlightIDEntry{id: id, done: done})
	if len(j.inFlightIDs) > journalInFlightLinearCap {
		m := make(map[ID]chan struct{}, len(j.inFlightIDs)*2)
		for i := range j.inFlightIDs {
			m[j.inFlightIDs[i].id] = j.inFlightIDs[i].done
		}
		j.inFlightIDMap = m
		clear(j.inFlightIDs)
		j.inFlightIDs = j.inFlightIDs[:0]
	}
}

func (j *Journal) removeInFlightIDsLocked(ops []journalCommitOp) {
	if j.inFlightOps <= 0 {
		if len(j.inFlightIDs) > 0 {
			clear(j.inFlightIDs)
			j.inFlightIDs = j.inFlightIDs[:0]
		}
		if j.inFlightIDMap != nil {
			clear(j.inFlightIDMap)
			j.inFlightIDMap = nil
		}
		return
	}
	if j.inFlightIDMap != nil {
		for i := range ops {
			delete(j.inFlightIDMap, ops[i].id)
		}
		return
	}
	if len(j.inFlightIDs) == 0 || len(ops) == 0 {
		return
	}
	// Each flushed batch sits as a prefix or subset of inFlightIDs.
	write := 0
	for i := range j.inFlightIDs {
		id := j.inFlightIDs[i].id
		removed := false
		for k := range ops {
			if ops[k].id == id {
				removed = true
				break
			}
		}
		if !removed {
			j.inFlightIDs[write] = j.inFlightIDs[i]
			write++
		}
	}
	clear(j.inFlightIDs[write:])
	j.inFlightIDs = j.inFlightIDs[:write]
}

func (j *Journal) removeInFlightTargetsLocked(done chan struct{}) {
	if len(j.inFlightTargets) == 0 {
		return
	}
	write := 0
	for i := range j.inFlightTargets {
		if j.inFlightTargets[i].done == done {
			continue
		}
		j.inFlightTargets[write] = j.inFlightTargets[i]
		write++
	}
	clear(j.inFlightTargets[write:])
	j.inFlightTargets = j.inFlightTargets[:write]
}

func (j *Journal) drainInFlightLocked() {
	for j.flushing || j.inFlightOps > 0 || j.pendingBatch != nil {
		ch := j.drainCh
		if ch == nil {
			ch = make(chan struct{})
			j.drainCh = ch
		}
		j.mu.Unlock()
		<-ch
		j.mu.Lock()
	}
}

func (j *Journal) commitOpAndUnlock(
	op journalCommitOp,
	state byte,
	revision uint64,
	payload []byte,
) error {
	payloadBytes := uint64(len(payload))
	entryBytes := uint64(journalEntryHeaderBytes) + payloadBytes + 4
	totalRetained := j.retainedBytes + j.pendingRetainedBytes
	if totalRetained < j.retainedBytes ||
		totalRetained > MaxRetainedJournalBytes ||
		entryBytes > MaxRetainedJournalBytes-totalRetained ||
		entryBytes > uint64(^uint(0)>>1) ||
		payloadBytes > MaxTargetRecordBytes {
		j.mu.Unlock()
		return ErrTooLarge
	}
	op.entryBytes = entryBytes

	batch := j.pendingBatch
	isFirstInBatch := false
	if batch == nil {
		batch = &journalCommitBatch{
			done: make(chan struct{}),
		}
		if j.flushing {
			batch.lead = make(chan struct{}, 1)
		}
		j.pendingBatch = batch
		isFirstInBatch = true
	}

	j.pendingBuf = appendJournalEntry(j.pendingBuf, op.kind, state, revision, op.id, payload)
	j.pendingOps = append(j.pendingOps, op)
	j.pendingLen.Store(int32(len(j.pendingOps)))

	j.inFlightOps++
	j.pendingRetainedBytes += entryBytes
	j.pendingControlReserve += op.reserve
	j.pendingManifestBytes += op.manifest
	j.addInFlightIDLocked(op.id, batch.done)
	if op.kind == journalTargetStage {
		j.inFlightTargets = append(j.inFlightTargets, inFlightTargetScope{
			id:         op.id,
			bucketBits: op.bucketBits,
			scopes:     op.scopes,
			done:       batch.done,
		})
	}

	if !j.flushing {
		j.flushing = true
		return j.flushPendingAsLeaderLocked()
	}

	j.mu.Unlock()
	if isFirstInBatch {
		<-batch.lead
		j.mu.Lock()
		return j.flushPendingAsLeaderLocked()
	}
	<-batch.done
	return batch.err
}

func (j *Journal) ensurePreallocLocked(file *os.File, writeBytes int) {
	if file == nil || writeBytes <= 0 {
		return
	}
	if j.preallocFile != file {
		j.preallocFile = file
		if st, err := file.Stat(); err == nil {
			j.fileOffset = st.Size()
			j.preallocEnd = st.Size()
		} else {
			return
		}
	}
	need := j.fileOffset + int64(writeBytes)
	if need <= j.preallocEnd {
		return
	}
	target := ((need + journalPreallocChunkBytes - 1) / journalPreallocChunkBytes) * journalPreallocChunkBytes
	if err := storeio.PreallocateFile(file, target); err == nil {
		j.preallocEnd = target
	}
}

func (j *Journal) waitGroupCommitBurst(targetFollowers int) {
	if targetFollowers <= 0 || j.closingFlag.Load() || int(j.pendingLen.Load()) >= targetFollowers {
		return
	}
	deadline := time.Now().Add(journalGroupCommitBurstWait)
	for spin := 0; ; spin++ {
		if j.closingFlag.Load() || int(j.pendingLen.Load()) >= targetFollowers || !time.Now().Before(deadline) {
			return
		}
		if spin < 32 {
			runtime.Gosched()
		} else {
			time.Sleep(20 * time.Microsecond)
		}
	}
}

func (j *Journal) flushPendingAsLeaderLocked() error {
	// After a multi-writer wave, wait briefly (no background goroutine) so
	// staggered siblings join this single F_FULLFSYNC batch. Adds zero delay
	// on single-writer workloads where lastBatchSize < 2.
	if prev := int(j.lastBatchSize.Load()); prev >= 2 && !j.closing && !j.closed && j.sticky == nil {
		target := prev
		if target > journalGroupCommitMaxBatch {
			target = journalGroupCommitMaxBatch
		}
		j.mu.Unlock()
		j.waitGroupCommitBurst(target)
		j.mu.Lock()
	}

	batch := j.pendingBatch
	j.pendingBatch = nil
	j.flushBuf, j.pendingBuf = j.pendingBuf, j.flushBuf[:0]
	j.flushOps, j.pendingOps = j.pendingOps, j.flushOps[:0]
	j.pendingLen.Store(0)
	batchLen := len(j.flushOps)

	var err error
	if j.sticky != nil {
		err = j.sticky
	} else {
		file := j.file
		syncHook := j.syncHook
		buf := j.flushBuf
		j.ensurePreallocLocked(file, len(buf))
		j.mu.Unlock()

		err = writeAndSyncJournalBuf(file, buf, syncHook)

		j.mu.Lock()
		if err != nil {
			j.sticky = errors.Join(ErrOutcomeUnknown, err)
			err = j.sticky
		} else {
			j.fileOffset += int64(len(buf))
			j.gcSyncs.Add(1)
		}
	}

	if batchLen > 0 {
		j.gcBatches.Add(1)
		j.gcOps.Add(uint64(batchLen))
		for {
			cur := j.gcMaxBatch.Load()
			if uint64(batchLen) <= cur || j.gcMaxBatch.CompareAndSwap(cur, uint64(batchLen)) {
				break
			}
		}
		if batchLen >= 2 {
			j.lastBatchSize.Store(int32(batchLen))
		} else {
			j.lastBatchSize.Store(0)
		}
	}

	ops := j.flushOps
	var batchRetained, batchReserve, batchManifest uint64
	for i := range ops {
		batchRetained += ops[i].entryBytes
		batchReserve += ops[i].reserve
		batchManifest += ops[i].manifest
	}
	j.inFlightOps -= len(ops)
	j.removeInFlightIDsLocked(ops)
	j.pendingRetainedBytes -= batchRetained
	j.pendingControlReserve -= batchReserve
	j.pendingManifestBytes -= batchManifest
	j.removeInFlightTargetsLocked(batch.done)

	if err != nil {
		batch.err = err
	} else {
		j.retainedBytes += batchRetained
		for i := range ops {
			j.applyCommittedOpLocked(&ops[i])
		}
	}

	clear(j.flushOps)
	j.flushOps = j.flushOps[:0]
	if cap(j.flushOps) > maxRetainedJournalOps {
		j.flushOps = nil
	}
	if cap(j.flushBuf) > maxRetainedJournalBufBytes {
		j.flushBuf = nil
	}

	close(batch.done)

	if next := j.pendingBatch; next != nil {
		next.lead <- struct{}{}
	} else {
		j.flushing = false
		if j.inFlightOps == 0 && j.drainCh != nil {
			close(j.drainCh)
			j.drainCh = nil
		}
	}

	j.mu.Unlock()
	return batch.err
}

func (j *Journal) applyCommittedOpLocked(op *journalCommitOp) {
	switch op.kind {
	case journalCoordinatorStage:
		j.coordinators[op.id] = &journalRecord{
			status: op.status,
			stage:  bytes.Clone(op.raw),
		}
		renewRecoveryLocked(j.coordinators[op.id], journalNow())
		j.controlReserve += op.reserve
	case journalManifestSegment:
		manifest := j.manifests[op.id]
		if manifest == nil {
			manifest = &journalManifest{}
			j.manifests[op.id] = manifest
		}
		copy(manifest.lastDistribution[:], op.lastDist[:op.lastDistLen])
		copy(manifest.lastShard[:], op.lastShard[:op.lastShardLen])
		manifest.lastDistributionLen = op.lastDistLen
		manifest.lastShardLen = op.lastShardLen
		manifest.chain = appendManifestChain(manifest.chain, op.segIndex, op.segDigest)
		manifest.targetCount += uint64(op.segTargetCount)
		manifest.encodedBytes += op.manifest
		manifest.segments = append(manifest.segments, bytes.Clone(op.raw))
		j.manifestBytes += op.manifest
		// A segment is its owner's progress.
		renewRecoveryLocked(j.coordinators[op.id], journalNow())
	case journalManifestCoordinatorStage:
		j.coordinators[op.id] = &journalRecord{
			status: op.status, stage: bytes.Clone(op.raw),
			manifest: op.manifestDesc, hasManifest: true,
		}
		renewRecoveryLocked(j.coordinators[op.id], journalNow())
		j.manifests[op.id] = &journalManifest{}
		j.controlReserve += op.reserve
	case journalManifestCoordinatorSeal:
		record := j.coordinators[op.id]
		j.replaceControlReserveLocked(
			coordinatorStatusControlReserve(record.status, true),
			coordinatorControlReserve(op.coordNext, true),
		)
		record.status.Revision++
		record.status.CoordinatorState = op.coordNext
		renewRecoveryLocked(record, journalNow())
	case journalTargetStage:
		j.targets[op.id] = &journalRecord{
			status: op.status, stage: bytes.Clone(op.raw),
			bucketBits: op.bucketBits, scopes: op.scopes,
		}
		j.controlReserve += op.reserve
		j.addBarrierLocked(op.id, op.bucketBits, op.scopes)
	case journalCoordinatorTransition:
		record := j.coordinators[op.id]
		j.replaceControlReserveLocked(
			coordinatorStatusControlReserve(record.status, record.hasManifest),
			coordinatorControlReserve(op.coordNext, record.hasManifest),
		)
		record.status.Revision++
		record.status.CoordinatorState = op.coordNext
		if op.coordNext == CoordinatorRetired {
			j.releaseManifestLocked(op.id)
		}
	case journalTargetTransition:
		record := j.targets[op.id]
		j.replaceControlReserveLocked(
			targetControlReserve(record.status.TargetState),
			targetControlReserve(op.targetNext),
		)
		record.status.Revision++
		record.status.TargetState = op.targetNext
		if op.targetNext == TargetAborted || op.targetNext == TargetReleased {
			j.removeBarrierLocked(op.id)
		}
	case journalTargetFence:
		j.targets[op.id] = &journalRecord{status: op.status}
	case journalInteractiveDecision:
		j.applyInteractiveDecisionLocked(op)
	case journalInteractiveDecisionResolved:
		j.applyInteractiveDecisionResolvedLocked(op)
	}
}

func (j *Journal) StageCoordinator(raw []byte) (Status, error) {
	var arena [MaxInlineTargets]TransactionTargetRef
	record, err := OpenCoordinatorInto(raw, arena[:])
	if err != nil || record.State != CoordinatorStaging {
		return Status{}, errors.Join(ErrCorrupt, err)
	}
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(record.ID, journalEncodedEntryBytes(len(raw))); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	if prior := j.coordinators[record.ID]; prior != nil {
		status := prior.status
		ok := !prior.hasManifest && prior.matchesStage(raw)
		j.mu.Unlock()
		if ok {
			return status, nil
		}
		return Status{}, ErrJournalConflict
	}
	reserve := coordinatorControlReserve(record.State, false)
	if !j.admitsDataLocked(len(raw), reserve) {
		j.mu.Unlock()
		return Status{}, ErrTooLarge
	}
	status := Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
		CoordinatorState: record.State}
	err = j.commitOpAndUnlock(journalCommitOp{
		kind:    journalCoordinatorStage,
		id:      record.ID,
		reserve: reserve,
		status:  status,
		raw:     raw,
	}, byte(record.State), record.Revision, raw)
	if err != nil {
		return Status{}, err
	}
	return status, nil
}

// StageManifestSegment durably appends one canonical manifest page. Pages must
// arrive in order; retries of the exact page are idempotent. targets and
// identities are caller scratch and may be reused immediately after return.
func (j *Journal) StageManifestSegment(
	id ID,
	raw []byte,
	targets []TransactionTargetRef, identities []byte,
) (ManifestSegment, error) {
	if id.IsZero() {
		return ManifestSegment{}, ErrCorrupt
	}
	page, err := OpenManifestSegment(raw, targets, identities)
	if err != nil {
		return ManifestSegment{}, err
	}
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(len(raw))); err != nil {
		j.mu.Unlock()
		return ManifestSegment{}, err
	}
	coordinator := j.coordinators[id]
	if coordinator == nil || !coordinator.hasManifest ||
		coordinator.status.CoordinatorState != CoordinatorStaging {
		j.mu.Unlock()
		return ManifestSegment{}, ErrJournalConflict
	}
	manifest := j.manifests[id]
	if manifest == nil {
		manifest = &journalManifest{}
		j.manifests[id] = manifest
	}
	index := uint64(page.Segment.Index)
	segmentCount := uint64(len(manifest.segments))
	if index < segmentCount {
		match := bytes.Equal(manifest.segments[int(index)], raw)
		j.mu.Unlock()
		if match {
			return page.Segment, nil
		}
		return ManifestSegment{}, ErrJournalConflict
	}
	if index != segmentCount || page.Segment.FirstTarget != manifest.targetCount ||
		!manifestPageWithinDescriptor(manifest, page, len(raw), coordinator.manifest) {
		j.mu.Unlock()
		return ManifestSegment{}, ErrJournalConflict
	}
	if !j.admitsDataLocked(len(raw), 0) {
		j.mu.Unlock()
		return ManifestSegment{}, ErrTooLarge
	}
	usedManifest := j.manifestBytes + j.pendingManifestBytes
	if usedManifest < j.manifestBytes || usedManifest > MaxActiveManifestBytes ||
		uint64(len(raw)) > MaxActiveManifestBytes-usedManifest {
		j.mu.Unlock()
		return ManifestSegment{}, ErrTooLarge
	}
	first := &page.Targets[0]
	if manifest.targetCount != 0 && compareIdentityBytes(
		manifest.lastDistribution[:manifest.lastDistributionLen],
		manifest.lastShard[:manifest.lastShardLen],
		first.Distribution, first.Shard,
	) >= 0 {
		j.mu.Unlock()
		return ManifestSegment{}, ErrCorrupt
	}
	last := &page.Targets[len(page.Targets)-1]
	op := journalCommitOp{
		kind:           journalManifestSegment,
		id:             id,
		manifest:       uint64(len(raw)),
		raw:            raw,
		segIndex:       page.Segment.Index,
		segTargetCount: page.Segment.TargetCount,
		segDigest:      page.Segment.Digest,
		lastDistLen:    uint8(len(last.Distribution)),
		lastShardLen:   uint8(len(last.Shard)),
	}
	copy(op.lastDist[:], last.Distribution)
	copy(op.lastShard[:], last.Shard)
	if err := j.commitOpAndUnlock(op, 0, uint64(page.Segment.Index)+1, raw); err != nil {
		return ManifestSegment{}, err
	}
	return page.Segment, nil
}

func manifestPageWithinDescriptor(
	manifest *journalManifest,
	page ManifestPage,
	rawBytes int,
	descriptor ManifestDescriptor,
) bool {
	if manifest == nil || !descriptor.valid() || rawBytes <= 0 ||
		page.Segment.Index >= descriptor.SegmentCount {
		return false
	}
	nextTargets := manifest.targetCount + uint64(page.Segment.TargetCount)
	nextBytes := manifest.encodedBytes + uint64(rawBytes)
	nextSegments64 := uint64(len(manifest.segments)) + 1
	if nextTargets > descriptor.TargetCount || nextBytes > descriptor.EncodedBytes ||
		nextSegments64 > uint64(descriptor.SegmentCount) {
		return false
	}
	nextSegments := uint32(nextSegments64)
	if nextSegments == descriptor.SegmentCount {
		if nextTargets != descriptor.TargetCount || nextBytes != descriptor.EncodedBytes {
			return false
		}
		candidate := ManifestDescriptor{
			TargetCount:  nextTargets,
			EncodedBytes: nextBytes,
			SegmentCount: nextSegments,
		}
		candidate.Root = finishManifestRoot(
			appendManifestChain(manifest.chain, page.Segment.Index, page.Segment.Digest),
			candidate,
		)
		return candidate == descriptor
	}
	return nextTargets < descriptor.TargetCount && nextBytes < descriptor.EncodedBytes
}

// StageManifestCoordinator durably begins a segmented coordinator with its
// exact descriptor and recovery deadline. Ordered pages may be appended only
// while this coordinator remains staging; commit is refused until the page set
// exactly matches the descriptor.
func (j *Journal) StageManifestCoordinator(raw []byte) (Status, error) {
	record, err := OpenManifestCoordinator(raw)
	if err != nil || record.State != CoordinatorStaging {
		return Status{}, errors.Join(ErrCorrupt, err)
	}
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(record.ID, journalEncodedEntryBytes(len(raw))); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	if prior := j.coordinators[record.ID]; prior != nil {
		status := prior.status
		ok := prior.hasManifest && prior.matchesStage(raw)
		j.mu.Unlock()
		if ok {
			return status, nil
		}
		return Status{}, ErrJournalConflict
	}
	if manifest := j.manifests[record.ID]; manifest != nil && len(manifest.segments) != 0 {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	reserve := coordinatorControlReserve(record.State, true)
	if !j.admitsDataLocked(len(raw), reserve) {
		j.mu.Unlock()
		return Status{}, ErrTooLarge
	}
	status := Status{Role: RoleCoordinator, ID: record.ID, Revision: record.Revision,
		CoordinatorState: record.State}
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:         journalManifestCoordinatorStage,
		id:           record.ID,
		reserve:      reserve,
		status:       status,
		raw:          raw,
		manifestDesc: record.Manifest,
	}, byte(record.State), record.Revision, raw); err != nil {
		return Status{}, err
	}
	return status, nil
}

// SealManifestCoordinator writes the commit/abort decision together with the
// exact manifest descriptor. A detached or substituted page set therefore
// cannot acquire a valid coordinator decision.
func (j *Journal) SealManifestCoordinator(
	id ID,
	expected uint64,
	next CoordinatorState,
) (Status, error) {
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(manifestDescriptorBytes)); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	record := j.coordinators[id]
	if record == nil || !record.hasManifest {
		j.mu.Unlock()
		return Status{}, ErrJournalNotFound
	}
	if next == CoordinatorCommitted && j.manifestDescriptor(id) != record.manifest {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	if record.status.Revision == expected+1 && record.status.CoordinatorState == next {
		status := record.status
		j.mu.Unlock()
		return status, nil
	}
	if record.status.Revision != expected ||
		(next != CoordinatorCommitted && next != CoordinatorAborted) ||
		!record.status.CoordinatorState.CanTransitionTo(next) {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	var descBuf [manifestDescriptorBytes]byte
	payload, err := appendManifestDescriptor(descBuf[:0], record.manifest)
	if err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	nextStatus := record.status
	nextStatus.Revision++
	nextStatus.CoordinatorState = next
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:      journalManifestCoordinatorSeal,
		id:        id,
		coordNext: next,
	}, byte(next), expected+1, payload); err != nil {
		return Status{}, err
	}
	return nextStatus, nil
}

func (j *Journal) StageTarget(raw []byte) (Status, error) {
	var scopes [MaxIntentScopes]IntentScope
	record, err := OpenTargetInto(raw, scopes[:])
	if err != nil || record.State != TargetStaged {
		return Status{}, errors.Join(ErrCorrupt, err)
	}
	j.mu.Lock()
	if err := j.waitForTargetStageGateLocked(record.ID, journalEncodedEntryBytes(len(raw)), record.BucketBits, record.IntentScopes); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	if prior := j.targets[record.ID]; prior != nil {
		status := prior.status
		ok := prior.matchesStage(raw)
		j.mu.Unlock()
		if ok {
			return status, nil
		}
		return Status{}, ErrJournalConflict
	}
	// Overlapping participants fail fast instead of waiting and forming a
	// cross-shard deadlock. Disjoint bucket intervals may prepare concurrently.
	if j.scopeConflictLocked(record.BucketBits, record.IntentScopes) {
		j.mu.Unlock()
		return Status{}, ErrJournalBusy
	}
	reserve := targetControlReserve(record.State)
	if !j.admitsDataLocked(len(raw), reserve) {
		j.mu.Unlock()
		return Status{}, ErrTooLarge
	}
	status := Status{Role: RoleTarget, ID: record.ID, Revision: record.Revision,
		TargetState: record.State, MutationDigest: record.MutationDigest}
	scopesClone := append([]IntentScope(nil), record.IntentScopes...)
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:       journalTargetStage,
		id:         record.ID,
		reserve:    reserve,
		status:     status,
		raw:        raw,
		bucketBits: record.BucketBits,
		scopes:     scopesClone,
	}, byte(record.State), record.Revision, raw); err != nil {
		return Status{}, err
	}
	return status, nil
}

func (j *Journal) Status(id ID) (Status, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets[id]
	if record == nil {
		record = j.coordinators[id]
	}
	if record == nil {
		return Status{}, false
	}
	return record.status, true
}

// Usage reports exact retained, resident manifest, and reserved control bytes.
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
func (j *Journal) CoordinatorStatus(id ID) (Status, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators[id]
	if record == nil {
		return Status{}, false
	}
	return record.status, true
}

// TargetStatus returns only the target role for id. Coordinator and
// target records have independent revisions and may coexist on one shard.
func (j *Journal) TargetStatus(id ID) (Status, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets[id]
	if record == nil {
		return Status{}, false
	}
	return record.status, true
}

func (j *Journal) TransitionCoordinator(id ID, expected uint64, next CoordinatorState) (Status, error) {
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(0)); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	record := j.coordinators[id]
	if record == nil {
		j.mu.Unlock()
		return Status{}, ErrJournalNotFound
	}
	if record.status.Revision == expected+1 && record.status.CoordinatorState == next {
		status := record.status
		j.mu.Unlock()
		return status, nil
	}
	if record.hasManifest && record.status.CoordinatorState == CoordinatorStaging &&
		(next == CoordinatorCommitted || next == CoordinatorAborted) {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	if record.status.Revision != expected || !record.status.CoordinatorState.CanTransitionTo(next) {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	nextStatus := record.status
	nextStatus.Revision++
	nextStatus.CoordinatorState = next
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:      journalCoordinatorTransition,
		id:        id,
		coordNext: next,
	}, byte(next), expected+1, nil); err != nil {
		return Status{}, err
	}
	return nextStatus, nil
}

// RecoveryExpired reports whether staging coordinator id at revision
// expected has outlived its recovery lease. It writes nothing: a recoverer
// that finds the lease live retries later, and one that finds it expired
// aborts through the ordinary coordinator transition, which still loses to
// the owner's decision if that lands first.
func (j *Journal) RecoveryExpired(id ID, expected uint64) (Status, bool, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.sticky != nil {
		return Status{}, false, j.sticky
	}
	record := j.coordinators[id]
	if record == nil {
		return Status{}, false, ErrJournalNotFound
	}
	if record.status.Revision != expected || record.status.CoordinatorState != CoordinatorStaging ||
		coordinatorStageLease(record.stage) <= 0 {
		return Status{}, false, ErrJournalConflict
	}
	return record.status, journalNow() > record.recoveryExpiry, nil
}

func (j *Journal) TransitionTarget(id ID, expected uint64, next TargetState) (Status, error) {
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(0)); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	record := j.targets[id]
	if record == nil {
		j.mu.Unlock()
		return Status{}, ErrJournalNotFound
	}
	if record.status.Revision == expected+1 && record.status.TargetState == next {
		status := record.status
		j.mu.Unlock()
		return status, nil
	}
	if record.status.Revision != expected || !record.status.TargetState.CanTransitionTo(next) {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	nextStatus := record.status
	nextStatus.Revision++
	nextStatus.TargetState = next
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:       journalTargetTransition,
		id:         id,
		targetNext: next,
	}, byte(next), expected+1, nil); err != nil {
		return Status{}, err
	}
	return nextStatus, nil
}

// AbortTarget aborts an existing staged/prepared target or durably
// installs an ABORTED tombstone for a missing initial revision. The tombstone
// fences a delayed StageTarget after recovery has chosen abort.
func (j *Journal) AbortTarget(id ID, expected uint64) (Status, error) {
	j.mu.Lock()
	if err := j.waitForWriteGateLocked(id, journalEncodedEntryBytes(0)); err != nil {
		j.mu.Unlock()
		return Status{}, err
	}
	record := j.targets[id]
	if record == nil {
		if id.IsZero() || expected != 1 {
			j.mu.Unlock()
			return Status{}, ErrJournalNotFound
		}
		status := Status{
			Role: RoleTarget, ID: id, Revision: expected + 1,
			TargetState: TargetAborted,
		}
		if err := j.commitOpAndUnlock(journalCommitOp{
			kind:   journalTargetFence,
			id:     id,
			status: status,
		}, byte(TargetAborted), expected+1, nil); err != nil {
			return Status{}, err
		}
		return status, nil
	}
	if record.status.Revision == expected+1 && record.status.TargetState == TargetAborted {
		status := record.status
		j.mu.Unlock()
		return status, nil
	}
	if record.status.Revision != expected ||
		!record.status.TargetState.CanTransitionTo(TargetAborted) {
		j.mu.Unlock()
		return Status{}, ErrJournalConflict
	}
	nextStatus := record.status
	nextStatus.Revision++
	nextStatus.TargetState = TargetAborted
	if err := j.commitOpAndUnlock(journalCommitOp{
		kind:       journalTargetTransition,
		id:         id,
		targetNext: TargetAborted,
	}, byte(TargetAborted), expected+1, nil); err != nil {
		return Status{}, err
	}
	return nextStatus, nil
}

// WaitNoTargetBarrier waits only for active target scopes that
// intersect access. An absent access scope is the fail-safe whole-shard form.
// Transaction commands bypass this gate so recovery can always make progress.
func (j *Journal) WaitNoTargetBarrier(
	ctx context.Context,
	bucketBits uint8,
	access []IntentScope,
) error {
	for {
		j.mu.RLock()
		if j.closed {
			j.mu.RUnlock()
			return ErrJournalClosed
		}
		if !j.scopeConflictLocked(bucketBits, access) {
			j.mu.RUnlock()
			return nil
		}
		changed := j.barrierChanged
		j.mu.RUnlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// TargetBarrierConflict is the non-blocking form used while assembling a
// distributed read cut. A caller must first hold its shard-local read gate so a
// target cannot appear between this check and fence publication.
func (j *Journal) TargetBarrierConflict(
	bucketBits uint8,
	access []IntentScope,
) (bool, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.closed {
		return false, ErrJournalClosed
	}
	return j.scopeConflictLocked(bucketBits, access), nil
}

func (j *Journal) scopeConflictLocked(bucketBits uint8, access []IntentScope) bool {
	if j.barriers == 0 {
		return false
	}
	if j.globalBarriers != 0 || len(access) == 0 || bucketBits != j.barrierBits {
		return true
	}
	for i := range access {
		start := access[i].Start
		lo, hi := 0, len(j.barrierIndex)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if j.barrierIndex[mid].end <= start {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < len(j.barrierIndex) && j.barrierIndex[lo].start < access[i].End {
			return true
		}
	}
	return false
}

// Target returns a decoded immutable view of the stage payload. Its byte
// slices remain valid until Journal.Close and must not be modified.
func (j *Journal) Target(id ID) (TargetRecord, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets[id]
	if record == nil || len(record.stage) == 0 {
		return TargetRecord{}, ErrJournalNotFound
	}
	return OpenTarget(record.stage)
}

// TransactionTargetStage returns the immutable checksummed target stage bytes.
func (j *Journal) TransactionTargetStage(id ID) ([]byte, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.targets[id]
	if record == nil {
		return nil, ErrJournalNotFound
	}
	if len(record.stage) == 0 {
		return nil, nil
	}
	return record.stage, nil
}

// Coordinator returns a decoded immutable view of the coordinator stage
// payload. Target slices alias journal-owned storage and remain valid
// until Close.
func (j *Journal) Coordinator(id ID) (CoordinatorRecord, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators[id]
	if record == nil || len(record.stage) == 0 {
		return CoordinatorRecord{}, ErrJournalNotFound
	}
	return OpenCoordinator(record.stage)
}

// ManifestCoordinator returns the fixed-size segmented coordinator stage.
func (j *Journal) ManifestCoordinator(id ID) (ManifestCoordinatorRecord, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators[id]
	if record == nil || !record.hasManifest || len(record.stage) == 0 {
		return ManifestCoordinatorRecord{}, ErrJournalNotFound
	}
	return OpenManifestCoordinator(record.stage)
}

// ManifestPage decodes one persisted page into caller-owned scratch. Recovery
// can iterate [0, SegmentCount) without materializing the aggregate manifest.
func (j *Journal) ManifestPage(
	id ID,
	index uint32,
	targets []TransactionTargetRef, identities []byte,
) (ManifestPage, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators[id]
	manifest := j.manifests[id]
	if record == nil || !record.hasManifest || manifest == nil ||
		uint64(index) >= uint64(len(manifest.segments)) {
		return ManifestPage{}, ErrJournalNotFound
	}
	return OpenManifestSegment(manifest.segments[int(index)], targets, identities)
}

// CoordinatorStage returns the immutable checksummed stage bytes for id. The
// returned slice aliases journal-owned memory and remains valid until Close.
func (j *Journal) CoordinatorStage(id ID) ([]byte, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	record := j.coordinators[id]
	if record == nil {
		return nil, ErrJournalNotFound
	}
	return record.stage, nil
}

// NextCoordinator returns the smallest non-retired coordinator identity after
// the exclusive cursor. It scans the bounded active index without allocating;
// recovery is cold-path work and does not impose a sorted structure on stage
// or status hot paths.
func (j *Journal) NextCoordinator(after ID) (Status, []byte, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	var (
		selected ID
		found    bool
	)
	for id, record := range j.coordinators {
		if record.status.CoordinatorState == CoordinatorRetired ||
			slices.Compare(id[:], after[:]) <= 0 {
			continue
		}
		if !found || slices.Compare(id[:], selected[:]) < 0 {
			selected, found = id, true
		}
	}
	if !found {
		return Status{}, nil, false
	}
	record := j.coordinators[selected]
	return record.status, record.stage, true
}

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
