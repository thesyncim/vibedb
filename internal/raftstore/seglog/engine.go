package seglog

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"os"
	"sync"
	"sync/atomic"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

var (
	ErrWaveConflict = errors.New("seglog: wave ID reused with different payload")
	ErrRaftState    = errors.New("seglog: illegal Raft durable state")
	ErrBackpressure = fmt.Errorf("%w: durability capacity maintenance pending", ErrBounds)
)

const engineWaveGroup = ^uint64(0)

type WaveID [16]byte

type Entry struct {
	Index, Term                         uint64
	Type                                pb.EntryType
	Data                                []byte
	ExtentID, ExtentOffset, ExtentBytes uint64
	DataOffset, DataBytes               uint64
	dataOffset                          uint64
}
type HardState struct{ Term, Vote, Commit uint64 }
type Checkpoint struct {
	ID          [16]byte
	Index, Term uint64
}
type ReadyBatch struct {
	GroupID                  uint64
	BeginIncarnation         uint64
	NodeIncarnation, ReadyID uint64
	// ReadySpan is the number of consecutive Ready messages represented by
	// this batch. Zero and one are canonicalized to one. A span greater than
	// one is encoded only alongside the final ReadyID and ReadyDigest using
	// the versioned identity extension in the frame grammar.
	ReadySpan                   uint64
	ReadyDigest                 [16]byte
	ReplaceFrom                 uint64
	Entries                     []Entry
	Hard                        *HardState
	TruncateIndex, TruncateTerm uint64
	Checkpoint                  *Checkpoint
}

const (
	// MaximumReadySpan matches the fixed node submission lane. Keeping this
	// bound small makes the composite identity an exact scalar transition and
	// prevents malformed frames from manufacturing an unbounded logical loop.
	MaximumReadySpan uint64 = 16
	maxReadySpan            = MaximumReadySpan
	readySpanVersion uint64 = 1
)

func canonicalReadySpan(span uint64) uint64 {
	if span <= 1 {
		return 1
	}
	return span
}

func checkedReadySpan(span uint64) (uint64, error) {
	span = canonicalReadySpan(span)
	if span > maxReadySpan {
		return 0, ErrBounds
	}
	return span, nil
}

type Wave struct {
	ID      WaveID
	Batches []ReadyBatch
	// Blob is the wave-shared sequence of independently authenticated,
	// entry-aligned extents. Entry extent offsets are relative to Blob.
	Blob []byte
}

type EntryLocation struct {
	SegmentID, Offset, Bytes, Index, Term uint64
	Type                                  pb.EntryType
	DataOffset, DataBytes                 uint64
	BatchID                               WaveID
	ExtentID                              uint64
}
type GroupState struct {
	Hard                        HardState
	TruncateIndex, TruncateTerm uint64
	Checkpoint                  Checkpoint
	Entries                     []EntryLocation
	NodeIncarnation, ReadyID    uint64
	ReadyDigest                 [16]byte
	ReadyWaveID                 WaveID
}

type GroupSummary struct {
	LastIndex                uint64
	NodeIncarnation, ReadyID uint64
	ReadyDigest              [16]byte
}

type GroupMetadata struct {
	Hard                        HardState
	TruncateIndex, TruncateTerm uint64
	Checkpoint                  Checkpoint
	FirstIndex, LastIndex       uint64
	NodeIncarnation, ReadyID    uint64
	ReadyDigest                 [16]byte
}

type segmentReaderState uint8

const (
	segmentReaderEmpty segmentReaderState = iota
	segmentReaderAccepting
	segmentReaderDetached
)

type segmentReader struct {
	id         uint64
	generation uint64
	file       *os.File
	routesMu   sync.Mutex
	routes     *LazyRouteReader
	leases     atomic.Uint32
	detached   atomic.Bool
	state      segmentReaderState
}

// ReadLease pins one cached segment reader across a Lookup/Read gap. It is a
// small copyable handle: all copies share the pointer-backed release state and
// Close is idempotent.
type ReadLease struct{ state *readLeaseState }

type readLeaseState struct {
	reader   *segmentReader
	engine   *Engine
	released atomic.Bool
}

type sealRequest struct {
	base    metadataState
	pending SegmentMeta
	events  []segmentEvent
	hook    func(RotationPhase) error
	build   *segmentBuildArena
}

type segmentGroupBuild struct {
	GroupID uint64
	Final   sealedRunSummary
}

type segmentBuildArena struct {
	groups       []segmentGroupBuild
	lastSequence uint64
}

func groupSealSummary(group *engineGroup) sealedRunSummary {
	lastIndex, lastTerm := durableLast(group), group.lastTerm
	if len(group.Entries) != 0 {
		lastTerm = group.Entries[len(group.Entries)-1].Term
	} else if lastIndex == group.Checkpoint.Index {
		lastTerm = group.Checkpoint.Term
	} else if lastIndex == group.TruncateIndex {
		lastTerm = group.TruncateTerm
	}
	return sealedRunSummary{LastIndex: lastIndex, LastTerm: lastTerm, Hard: group.Hard, TruncateIndex: group.TruncateIndex, TruncateTerm: group.TruncateTerm, Checkpoint: group.Checkpoint, NodeIncarnation: group.NodeIncarnation, ReadyID: group.ReadyID, ReadyDigest: group.ReadyDigest, ReadyWaveID: group.ReadyWaveID, LatestWaveID: group.latestWaveID, LatestWaveDigest: group.latestWaveDigest, LatestWaveSequence: group.latestWaveSequence}
}

func (arena *segmentBuildArena) touch(group *engineGroup, segmentID uint64) bool {
	if group.buildSegmentID == segmentID {
		return group.buildSlot >= 0 && group.buildSlot < len(arena.groups)
	}
	if len(arena.groups) == cap(arena.groups) {
		return false
	}
	group.buildSegmentID, group.buildSlot = segmentID, len(arena.groups)
	arena.groups = append(arena.groups, segmentGroupBuild{GroupID: group.id, Final: groupSealSummary(group)})
	return true
}

func (arena *segmentBuildArena) update(group *engineGroup, segmentID uint64) bool {
	if group.buildSegmentID != segmentID || group.buildSlot < 0 || group.buildSlot >= len(arena.groups) {
		return false
	}
	arena.groups[group.buildSlot].Final = groupSealSummary(group)
	return true
}

func (arena *segmentBuildArena) clear() {
	arena.groups = arena.groups[:0]
	arena.lastSequence = 0
}

type Engine struct {
	// persistMu serializes disk writes and syncData on the active segment
	// (PersistWave, Rotate, Reserve, ReserveGroup, and final Close). Read-only
	// paths never acquire persistMu, so reads never stall during fdatasync.
	persistMu sync.Mutex
	// metaMu protects fast in-memory metadata publication and read lookups.
	// It is never held across PersistWave's writeAt/syncData or across
	// background metadataStore.prepareAndSync fsyncs.
	// Lock order: persistMu -> metadataMu -> metaMu -> readerMu.
	metaMu sync.RWMutex
	// metadataMu serializes all metadataStore disk publications (Rotate,
	// sealer, maintenance, reclaim, and cleanup) so prepareAndSync disk I/O
	// runs outside metaMu without racing concurrent metadata slot writers.
	metadataMu          sync.Mutex
	sealRequests        chan sealRequest
	reclaimRequests     chan reclaimRequest
	cleanupRequests     chan *reclaimTicket
	cleanupStop         chan struct{}
	cleanupDone         chan struct{}
	cleanupTicket       *reclaimTicket
	cleanupErr          error
	reclaimMinSegments  int
	reclaimMaxSegments  int
	sealCond            *sync.Cond
	sealGen             uint64
	sealErr             error
	sealStop            chan struct{}
	sealerDone          chan struct{}
	sealPending         bool
	maintenanceBusy     bool
	closing             bool
	activeBuild         *segmentBuildArena
	spareBuild          *segmentBuildArena
	sealBuildHookTest   func()
	sealOpenHookTest    func(string)
	log                 *Log
	groups              map[uint64]*engineGroup
	waves               map[WaveID]waveState
	waveLimit           int
	sealHeadroom        uint64
	sequence            uint64
	lastAppendGroups    int
	frameBuf            []byte
	eventScratch        []segmentEvent
	syncData            func(*os.File) error
	writeAt             func(*os.File, []byte, int64) (int, error)
	readerMu            sync.Mutex
	readerCond          *sync.Cond
	readerWaiters       atomic.Int32
	activeReader        *segmentReader
	readers             []*segmentReader
	detachedReaders     []*segmentReader
	readerNext          int
	logID               [16]byte
	authMAC             hash.Hash
	authKey             [32]byte
	authContext         [40]byte
	authSum             [32]byte
	sealSummaryOverride map[uint64]sealedRunSummary
	recoveryIO          *recoveryIOCounters
	liveSealed          map[uint64]uint32
	reclaimAfter        []uint64
	sealedSummaries     map[uint64]sealedRunSummary
	sealedSummaryOrder  []uint64
	sealedSequence      uint64
	applySequence       uint64
	entryArenas         [2][]EntryLocation
	entryArenaActive    uint8
	entryArenaReady     bool
	groupsSnap          atomic.Pointer[seglogGroupTable]
	logReady            atomic.Bool
}

func (e *Engine) usableRCU() bool {
	return e != nil && e.logReady.Load() && e.log != nil && e.log.publishedFailure.Load() == nil
}

type waveState struct {
	digest   [32]byte
	sequence uint64
	refs     uint32
}

type recoveryIOCounters struct {
	pendingPayloadBytes                                       uint64
	activeScanBytes                                           uint64
	sealedMetadataBytes, sealedMetadataReads                  uint64
	pendingSealBytes                                          uint64
	pendingPromotions                                         uint64
	maintenanceReserveAttempts, maintenanceCheckpointAttempts uint64
}

func CreateEngineAuthenticated(dir string, logID [16]byte, authKey [32]byte, segmentCapacity uint64) (*Engine, error) {
	if logID == ([16]byte{}) || authKey == ([32]byte{}) || segmentCapacity < segmentHeaderBytes || segmentCapacity >= 1<<32 {
		return nil, ErrBounds
	}
	l, err := createLog(dir, logID, authKey, segmentCapacity)
	if err != nil {
		return nil, err
	}
	e := &Engine{log: l, logID: logID, groups: make(map[uint64]*engineGroup), waves: make(map[WaveID]waveState), liveSealed: make(map[uint64]uint32), reclaimAfter: make([]uint64, len(l.state.Segments), cap(l.state.Segments)), sealedSummaries: make(map[uint64]sealedRunSummary), reclaimMinSegments: reclaimMinSegments, reclaimMaxSegments: reclaimMaxSegments, syncData: syncActiveData, writeAt: func(f *os.File, b []byte, off int64) (int, error) { return f.WriteAt(b, off) }, authMAC: hmac.New(sha256.New, authKey[:]), authKey: authKey}
	e.readerCond = sync.NewCond(&e.readerMu)
	if l.active != nil {
		e.activeReader = &segmentReader{id: l.state.ActiveID, generation: l.state.ActiveGeneration, file: l.active, state: segmentReaderAccepting}
	}
	e.publishAllMetaLocked()
	e.logReady.Store(l.active != nil)
	e.startSealer()
	return e, nil
}

func (e *Engine) startSealer() {
	e.sealRequests = make(chan sealRequest, 1)
	e.reclaimRequests = make(chan reclaimRequest, 1)
	e.cleanupRequests = make(chan *reclaimTicket, 1)
	e.cleanupStop = make(chan struct{})
	e.cleanupDone = make(chan struct{})
	e.sealCond = sync.NewCond(&e.metaMu)
	e.sealStop = make(chan struct{})
	e.sealerDone = make(chan struct{})
	go e.runCleanupWorker()
	go func() {
		defer close(e.sealerDone)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		handleSeal := func(request sealRequest) {
			err := e.finishFrozenSeal(request.base, request.pending, request.events, request.build, request.hook, false)
			e.metaMu.Lock()
			if err != nil {
				e.log.poison(err)
			}
			e.sealErr = err
			e.sealPending = false
			e.sealCond.Broadcast()
			e.metaMu.Unlock()
		}
		for {
			// Prioritize any queued seal before reclaim/maintenance so a queued
			// reclaim request does not fail with errBoundsReclaimSealPending
			// when its prerequisite seal is already ready on this lane.
			select {
			case request := <-e.sealRequests:
				handleSeal(request)
				continue
			default:
			}
			select {
			case request := <-e.sealRequests:
				handleSeal(request)
			case request := <-e.reclaimRequests:
				ticket, err := e.beginReclaim()
				if err != nil || ticket == nil {
					if request.result != nil {
						request.result <- err
					}
					continue
				}
				if request.result != nil {
					go func(result chan error, ticket *reclaimTicket) {
						result <- <-ticket.done
					}(request.result, ticket)
				}
			case <-ticker.C:
				e.runMetadataMaintenance()
			case <-e.sealStop:
				return
			}
		}
	}()
}

func (e *Engine) waveDigest(payload []byte, sequence uint64, id WaveID) [32]byte {
	// The nil-state path is restricted to the internal encode-only sizing seam;
	// every creatable/openable Engine installs the keyed MAC and a Log.
	if e.authMAC == nil || e.log == nil {
		return sha256.Sum256(payload)
	}
	e.authMAC.Reset()
	copy(e.authContext[:16], e.log.state.LogID[:])
	binary.LittleEndian.PutUint64(e.authContext[16:24], sequence)
	copy(e.authContext[24:40], id[:])
	_, _ = e.authMAC.Write(e.authContext[:])
	_, _ = e.authMAC.Write(payload)
	_ = e.authMAC.Sum(e.authSum[:0])
	return e.authSum
}

func (e *Engine) Close() error {
	var err error
	e.metaMu.Lock()
	if e.closing {
		e.metaMu.Unlock()
		return nil
	}
	e.closing = true
	if e.sealPending {
		for e.sealPending {
			e.sealCond.Wait()
		}
		err = e.sealErr
	}
	e.metaMu.Unlock()
	if e.sealStop != nil {
		close(e.sealStop)
		<-e.sealerDone
		e.sealStop = nil
	}
	if e.cleanupStop != nil {
		close(e.cleanupStop)
		<-e.cleanupDone
		e.cleanupStop = nil
	}
	// Stop new reader acquisitions before waiting for the existing leases. Do
	// not hold metaMu while waiting: a reader release only needs readerMu.
	e.readerMu.Lock()
	e.ensureReaderCondLocked()
	if e.activeReader != nil && e.activeReader.state == segmentReaderAccepting {
		e.activeReader.state = segmentReaderEmpty
	}
	for _, reader := range e.readers {
		if reader != nil && reader.state == segmentReaderAccepting {
			reader.state = segmentReaderEmpty
		}
	}
	for _, reader := range e.detachedReaders {
		if reader != nil && reader.state == segmentReaderAccepting {
			reader.state = segmentReaderEmpty
		}
	}
	e.readerWaiters.Add(1)
	for e.readersHaveLeasesLocked() {
		e.readerCond.Wait()
	}
	e.readerWaiters.Add(-1)
	if e.activeReader != nil {
		e.activeReader.file = nil
		e.activeReader = nil
	}
	for _, reader := range e.readers {
		err = errors.Join(err, e.closeReaderLocked(reader))
	}
	for _, reader := range e.detachedReaders {
		err = errors.Join(err, e.closeReaderLocked(reader))
	}
	e.readers = nil
	e.detachedReaders = nil
	e.readerMu.Unlock()

	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	e.logReady.Store(false)
	if e.log == nil {
		return err
	}
	return errors.Join(err, e.log.Close())
}

func (e *Engine) readersHaveLeasesLocked() bool {
	if e.activeReader != nil && e.activeReader.leases.Load() != 0 {
		return true
	}
	for _, reader := range e.readers {
		if reader != nil && reader.leases.Load() != 0 {
			return true
		}
	}
	for _, reader := range e.detachedReaders {
		if reader != nil && reader.leases.Load() != 0 {
			return true
		}
	}
	return false
}

// WaitSeal is a control-plane fence for rotation tests, shutdown, and callers
// that need the frozen segment published before reclamation. PersistWave does
// not wait for it.
func (e *Engine) WaitSeal() error {
	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	if !e.sealPending {
		return e.log.usable()
	}
	target := e.sealGen
	for e.sealPending && e.sealGen == target {
		e.sealCond.Wait()
	}
	var err error
	if e.sealGen == target {
		err = e.sealErr
	}
	if err == nil {
		err = e.log.usable()
	}
	return err
}

// MaintenanceRetryNeeded reports durable metadata work that a node-level
// coordinator should retry after the serial maintenance lane becomes idle.
func (e *Engine) MaintenanceRetryNeeded() bool {
	if e == nil {
		return false
	}
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	if e.log == nil || e.log.metadata == nil {
		return false
	}
	if e.maintenanceBusy {
		return true
	}
	slot := e.log.metadata.slot
	return slot.HasPending || slot.ReclaimPhase != reclaimNone || slot.RetiredCheckpointCount != 0
}

func (e *Engine) Sequence() uint64 {
	sequence, _ := e.AppendWitness()
	return sequence
}

// AppendWitness returns the append sequence and the group count in its last
// successfully applied frame. It is safe to sample during persistence and
// background sealing. The group count is zero for a recovered sequence until
// this handle appends a new frame; an exact retry leaves both values unchanged.
//
// These values witness completed PersistWave data-sync fences, not every
// device sync. Rotation, checkpoint and sealer syncs are excluded. An unusable
// handle returns zero values, so a post-sync failure can hide an append rather
// than provide evidence of its durability.
func (e *Engine) AppendWitness() (sequence uint64, groups int) {
	if e == nil {
		return 0, 0
	}
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	if e.log == nil || e.log.usable() != nil {
		return 0, 0
	}
	return e.sequence, e.lastAppendGroups
}

func (e *Engine) LogID() [16]byte {
	if e.logID != ([16]byte{}) {
		return e.logID
	}
	return e.log.state.LogID
}

// SetReclaimMinSegments configures the minimum number of dead sealed segments
// required before physical WAL segment reclamation runs. Values <= 0 are ignored.
func (e *Engine) SetReclaimMinSegments(minSegments int) {
	if e == nil || minSegments <= 0 {
		return
	}
	e.metaMu.Lock()
	e.reclaimMinSegments = minSegments
	e.metaMu.Unlock()
}

// FatalError reports whether an ambiguous storage mutation poisoned the
// handle. A nil result means a returned operation error was pre-mutation.
func (e *Engine) FatalError() error {
	if e == nil || e.log == nil {
		return os.ErrClosed
	}
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	return e.log.usable()
}

// PublishedFailure is a concurrent, read-only failure fence for serving copies
// of durable metadata. A nil value grants no access to mutable engine state;
// callers still own their lifecycle and coordinate publication protocol.
func (e *Engine) PublishedFailure() error {
	if e == nil || e.log == nil {
		return os.ErrClosed
	}
	if failure := e.log.publishedFailure.Load(); failure != nil {
		return failure.err
	}
	return nil
}

// SetDataSyncForTesting installs a deterministic durability fault seam.
func (e *Engine) SetDataSyncForTesting(sync func(*os.File) error) {
	e.metaMu.Lock()
	e.syncData = sync
	e.metaMu.Unlock()
}
