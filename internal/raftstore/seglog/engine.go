package seglog

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"os"
	"runtime"
	"slices"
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

type engineGroup struct {
	GroupState
	entryLimit          int
	sealed              []sealedRunRef
	lastIndex, lastTerm uint64
	buildSegmentID      uint64
	buildSlot           int
	owner               *Engine
	id                  uint64
	latestWaveID        WaveID
	latestWaveDigest    [32]byte
	latestWaveSequence  uint64
	meta                engineGroupMetaWords
}

// engineGroupMetaWords is an inline, pointer-free, atomic-word seqlock snapshot
// served to wait-free Summary, Metadata, and compacted-base Lookup readers.
// Because every field is an atomic.Uint64, PersistWave performs zero heap
// allocations and Go's -race detector observes zero data races.
type engineGroupMetaWords struct {
	seq             atomic.Uint64 // 0 = unpublished, odd = updating, even >= 2 = stable
	hardTerm        atomic.Uint64
	hardVote        atomic.Uint64
	hardCommit      atomic.Uint64
	truncateIndex   atomic.Uint64
	truncateTerm    atomic.Uint64
	cpID0           atomic.Uint64
	cpID1           atomic.Uint64
	cpIndex         atomic.Uint64
	cpTerm          atomic.Uint64
	firstIndex      atomic.Uint64
	lastIndex       atomic.Uint64
	nodeIncarnation atomic.Uint64
	readyID         atomic.Uint64
	readyDigest0    atomic.Uint64
	readyDigest1    atomic.Uint64
}

func (m *engineGroupMetaWords) loadSummary() (GroupSummary, bool) {
	for {
		s1 := m.seq.Load()
		if s1 == 0 {
			return GroupSummary{}, false
		}
		if s1&1 != 0 {
			runtime.Gosched()
			continue
		}
		var digest [16]byte
		binary.LittleEndian.PutUint64(digest[0:8], m.readyDigest0.Load())
		binary.LittleEndian.PutUint64(digest[8:16], m.readyDigest1.Load())
		out := GroupSummary{
			LastIndex:       m.lastIndex.Load(),
			NodeIncarnation: m.nodeIncarnation.Load(),
			ReadyID:         m.readyID.Load(),
			ReadyDigest:     digest,
		}
		if m.seq.Load() == s1 {
			return out, true
		}
	}
}

func (m *engineGroupMetaWords) loadMetadata() (GroupMetadata, bool) {
	for {
		s1 := m.seq.Load()
		if s1 == 0 {
			return GroupMetadata{}, false
		}
		if s1&1 != 0 {
			runtime.Gosched()
			continue
		}
		var cpID [16]byte
		binary.LittleEndian.PutUint64(cpID[0:8], m.cpID0.Load())
		binary.LittleEndian.PutUint64(cpID[8:16], m.cpID1.Load())
		var digest [16]byte
		binary.LittleEndian.PutUint64(digest[0:8], m.readyDigest0.Load())
		binary.LittleEndian.PutUint64(digest[8:16], m.readyDigest1.Load())
		out := GroupMetadata{
			Hard:            HardState{Term: m.hardTerm.Load(), Vote: m.hardVote.Load(), Commit: m.hardCommit.Load()},
			TruncateIndex:   m.truncateIndex.Load(),
			TruncateTerm:    m.truncateTerm.Load(),
			Checkpoint:      Checkpoint{ID: cpID, Index: m.cpIndex.Load(), Term: m.cpTerm.Load()},
			FirstIndex:      m.firstIndex.Load(),
			LastIndex:       m.lastIndex.Load(),
			NodeIncarnation: m.nodeIncarnation.Load(),
			ReadyID:         m.readyID.Load(),
			ReadyDigest:     digest,
		}
		if m.seq.Load() == s1 {
			return out, true
		}
	}
}

type seglogGroupSlot struct {
	id    uint64
	group *engineGroup
}

// seglogGroupTable is an immutable open-addressed power-of-2 group directory
// plus sorted IDs for wait-free GroupIDs().
type seglogGroupTable struct {
	slots []seglogGroupSlot
	ids   []uint64
}

func seglogGroupHash(id uint64) uint64 {
	h := id ^ 0x9e3779b97f4a7c15
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	return h ^ (h >> 31)
}

func (g *engineGroup) publishMetaLocked() {
	last := durableLast(g)
	base := max(g.Checkpoint.Index, g.TruncateIndex)
	m := &g.meta
	seq := m.seq.Load()
	m.seq.Store(seq + 1) // odd = updating
	m.hardTerm.Store(g.Hard.Term)
	m.hardVote.Store(g.Hard.Vote)
	m.hardCommit.Store(g.Hard.Commit)
	m.truncateIndex.Store(g.TruncateIndex)
	m.truncateTerm.Store(g.TruncateTerm)
	m.cpID0.Store(binary.LittleEndian.Uint64(g.Checkpoint.ID[0:8]))
	m.cpID1.Store(binary.LittleEndian.Uint64(g.Checkpoint.ID[8:16]))
	m.cpIndex.Store(g.Checkpoint.Index)
	m.cpTerm.Store(g.Checkpoint.Term)
	m.firstIndex.Store(base + 1)
	m.lastIndex.Store(last)
	m.nodeIncarnation.Store(g.NodeIncarnation)
	m.readyID.Store(g.ReadyID)
	m.readyDigest0.Store(binary.LittleEndian.Uint64(g.ReadyDigest[0:8]))
	m.readyDigest1.Store(binary.LittleEndian.Uint64(g.ReadyDigest[8:16]))
	m.seq.Store(seq + 2) // even >= 2 = stable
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

func (e *Engine) lookupGroupRCU(group uint64) *engineGroup {
	tab := e.groupsSnap.Load()
	if tab == nil || len(tab.slots) == 0 {
		return nil
	}
	mask := uint64(len(tab.slots) - 1)
	for at := seglogGroupHash(group) & mask; ; at = (at + 1) & mask {
		s := tab.slots[at]
		if s.group == nil {
			return nil
		}
		if s.id == group {
			return s.group
		}
	}
}

func (e *Engine) publishGroupsLocked() {
	if len(e.groups) == 0 {
		e.groupsSnap.Store(&seglogGroupTable{})
		return
	}
	size := 16
	for size < len(e.groups)*2 {
		size <<= 1
	}
	slots := make([]seglogGroupSlot, size)
	ids := make([]uint64, 0, len(e.groups))
	mask := uint64(size - 1)
	for id, g := range e.groups {
		ids = append(ids, id)
		at := seglogGroupHash(id) & mask
		for slots[at].group != nil {
			at = (at + 1) & mask
		}
		slots[at] = seglogGroupSlot{id: id, group: g}
	}
	slices.Sort(ids)
	e.groupsSnap.Store(&seglogGroupTable{slots: slots, ids: ids})
}

func (e *Engine) publishAllMetaLocked() {
	for _, g := range e.groups {
		g.publishMetaLocked()
	}
	e.publishGroupsLocked()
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

// ReserveReaders fixes the maximum number of retained sealed descriptors.
// Cache misses are explicit control-plane operations through PrepareSegment.
func (e *Engine) ReserveReaders(count int) error {
	if count < 0 {
		return ErrBounds
	}
	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	if e.log == nil {
		return ErrRaftState
	}
	if err := e.log.usable(); err != nil {
		return err
	}
	if e.closing {
		return os.ErrClosed
	}
	e.readerMu.Lock()
	defer e.readerMu.Unlock()
	e.ensureReaderCondLocked()
	for i := count; i < len(e.readers); i++ {
		reader := e.readers[i]
		if reader != nil && reader.file != nil && reader.leases.Load() != 0 {
			return ErrBackpressure
		}
	}
	var err error
	for i := count; i < len(e.readers); i++ {
		err = errors.Join(err, e.closeReaderLocked(e.readers[i]))
	}
	if count != len(e.readers) {
		updated := newReaderSlots(count)
		copy(updated, e.readers[:min(count, len(e.readers))])
		e.readers = updated
		if count == 0 {
			e.readerNext = 0
		} else {
			e.readerNext %= count
		}
	}
	return err
}

// Reserve moves every unbounded allocation off the steady PersistWave path.
func (e *Engine) Reserve(frameBytes, events, waveIDs int) error {
	return e.reserve(frameBytes, events, waveIDs, nil)
}

// ReserveWithFrameArena installs caller-owned frame scratch. This is intended
// for fused storage stacks that can reuse plaintext after encryption instead
// of retaining a third maximum-wave buffer solely for log framing. The caller
// must keep the arena alive and must not use it concurrently with PersistWave.
func (e *Engine) ReserveWithFrameArena(frame []byte, events, waveIDs int) error {
	if cap(frame) < 72 {
		return ErrBounds
	}
	return e.reserve(cap(frame), events, waveIDs, frame[:0])
}

func (e *Engine) reserve(frameBytes, events, waveIDs int, frame []byte) error {
	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	if err := e.log.usable(); err != nil {
		return err
	}
	if frameBytes < 72 || events < len(e.eventScratch) || events < len(e.log.events) || waveIDs < len(e.waves) {
		return ErrBounds
	}
	// The seal/index bound is charged before accepting any append. Route
	// descriptors, compact payload, top directory, and footer are conservatively
	// bounded here; actual seal geometry is checked again before publication.
	headroom := uint64(sealedIndexHeaderBytes+segmentFooterBytes) + uint64(events)*96 + 4096
	if headroom < e.sealHeadroom && e.log.activeOffset > segmentHeaderBytes {
		return ErrBounds
	}
	if uint64(frameBytes) > e.log.state.SegmentCapacity-segmentHeaderBytes || headroom >= e.log.state.SegmentCapacity-segmentHeaderBytes || uint64(frameBytes)+headroom > e.log.state.SegmentCapacity-segmentHeaderBytes {
		return ErrBounds
	}
	e.sealHeadroom = headroom
	if frame != nil {
		e.frameBuf = frame
	} else if frameBytes > cap(e.frameBuf) {
		e.frameBuf = make([]byte, 0, frameBytes)
	}
	if events > cap(e.eventScratch) {
		e.eventScratch = make([]segmentEvent, 0, events)
	}
	if err := e.log.ReserveEvents(events); err != nil {
		return err
	}
	if events > len(e.entryArenas[0]) {
		first := make([]EntryLocation, events)
		second := make([]EntryLocation, events)
		e.entryArenas = [2][]EntryLocation{first, second}
		e.entryArenaActive = 0
		e.entryArenaReady = false
		if !e.repackEntryArena(Wave{}) {
			return ErrBounds
		}
	}
	if err := e.reserveBuildGroups(min(len(e.groups), events)); err != nil {
		return err
	}
	if waveIDs > len(e.waves) {
		replacement := make(map[WaveID]waveState, waveIDs)
		for id, state := range e.waves {
			replacement[id] = state
		}
		e.waves = replacement
	}
	e.waveLimit = waveIDs
	return nil
}

// reserveBuildGroups sizes seal summaries by registered groups, not segment
// events. Each group occupies at most one summary slot in a segment regardless
// of how many entries or metadata events it appends.
func (e *Engine) reserveBuildGroups(groups int) error {
	if groups < 0 || e.log == nil || groups > cap(e.log.events) {
		return ErrBounds
	}
	capacity := entryArenaCapacity(groups, cap(e.log.events))
	if e.activeBuild == nil || cap(e.activeBuild.groups) < groups {
		// Rebuilding the active arena must also move the per-group slot tags.
		// A tag points into one concrete arena, so retaining it while replacing
		// that arena would silently omit the group from the frozen summary.
		for i := range e.log.events {
			if e.log.events[i].GroupID == engineWaveGroup {
				continue
			}
			if group := e.groups[e.log.events[i].GroupID]; group != nil && group.buildSegmentID == e.log.state.ActiveID {
				group.buildSegmentID = 0
				group.buildSlot = 0
			}
		}
		e.activeBuild = &segmentBuildArena{groups: make([]segmentGroupBuild, 0, capacity)}
		for i := range e.log.events {
			if e.log.events[i].GroupID == engineWaveGroup {
				continue
			}
			group := e.groups[e.log.events[i].GroupID]
			if group != nil && group.buildSegmentID != e.log.state.ActiveID {
				if !e.activeBuild.touch(group, e.log.state.ActiveID) {
					return ErrBounds
				}
			}
		}
	}
	if e.spareBuild == nil || cap(e.spareBuild.groups) < groups {
		e.spareBuild = &segmentBuildArena{groups: make([]segmentGroupBuild, 0, capacity)}
	}
	return nil
}

func (e *Engine) ReserveGroup(group uint64, entries int) error {
	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	e.metaMu.Lock()
	defer e.metaMu.Unlock()
	if err := e.log.usable(); err != nil {
		return err
	}
	if group == 0 || group == engineWaveGroup || entries < 0 {
		return ErrBounds
	}
	g := e.groups[group]
	if g == nil {
		buildGroups := min(len(e.groups)+1, cap(e.log.events))
		if err := e.reserveBuildGroups(buildGroups); err != nil {
			return err
		}
		g = &engineGroup{entryLimit: entries, owner: e, id: group}
		g.publishMetaLocked()
		e.groups[group] = g
		e.publishGroupsLocked()
		return nil
	}
	if entries < len(g.Entries) {
		return ErrBounds
	}
	g.entryLimit = entries
	return nil
}

func waveGroupEntryNeed(group *engineGroup, wave Wave) (int, bool) {
	if group == nil {
		return 0, false
	}
	for index := range wave.Batches {
		batch := &wave.Batches[index]
		if batch.GroupID != group.id {
			continue
		}
		return len(group.Entries) - replacementCount(group.Entries, batch.ReplaceFrom) + len(batch.Entries), true
	}
	return len(group.Entries), false
}

func entryArenaCapacity(needed, limit int) int {
	if needed <= 0 {
		return 0
	}
	capacity := 1
	for capacity < needed && capacity <= limit/2 {
		capacity *= 2
	}
	if capacity < needed || capacity > limit {
		return needed
	}
	return capacity
}

// repackEntryArena moves every active-segment location between two fixed
// node-wide arenas. The arenas are bounded by the segment event reservation;
// no group receives its worst-case slice until it actually becomes hot.
func (e *Engine) repackEntryArena(wave Wave) bool {
	if len(e.entryArenas[0]) == 0 || len(e.entryArenas[1]) != len(e.entryArenas[0]) {
		return false
	}
	total := 0
	for _, group := range e.groups {
		needed, targeted := waveGroupEntryNeed(group, wave)
		if targeted && (group.entryLimit == 0 || needed > group.entryLimit) {
			return false
		}
		capacity := len(group.Entries)
		if e.entryArenaReady {
			capacity = cap(group.Entries)
		}
		if targeted && capacity < needed {
			capacity = entryArenaCapacity(needed, group.entryLimit)
		}
		if capacity > len(e.entryArenas[0])-total {
			total = len(e.entryArenas[0]) + 1
			break
		}
		total += capacity
	}
	compact := total > len(e.entryArenas[0])
	if compact {
		total = 0
		for _, group := range e.groups {
			needed, targeted := waveGroupEntryNeed(group, wave)
			capacity := len(group.Entries)
			if targeted && capacity < needed {
				capacity = entryArenaCapacity(needed, group.entryLimit)
			}
			if capacity > len(e.entryArenas[0])-total {
				return false
			}
			total += capacity
		}
	}
	target := e.entryArenaActive ^ 1
	arena, cursor := e.entryArenas[target], 0
	for _, group := range e.groups {
		needed, targeted := waveGroupEntryNeed(group, wave)
		capacity := len(group.Entries)
		if e.entryArenaReady && !compact {
			capacity = cap(group.Entries)
		}
		if targeted && capacity < needed {
			capacity = entryArenaCapacity(needed, group.entryLimit)
		}
		copy(arena[cursor:cursor+len(group.Entries)], group.Entries)
		group.Entries = arena[cursor : cursor+len(group.Entries) : cursor+capacity]
		cursor += capacity
	}
	e.entryArenaActive, e.entryArenaReady = target, true
	return true
}

func (e *Engine) ensureWaveEntryCapacity(wave Wave) bool {
	allFit := true
	for index := range wave.Batches {
		group := e.groups[wave.Batches[index].GroupID]
		needed, _ := waveGroupEntryNeed(group, wave)
		if group == nil || group.entryLimit == 0 || needed > group.entryLimit {
			return false
		}
		allFit = allFit && needed <= cap(group.Entries)
	}
	return allFit || e.repackEntryArena(wave)
}

func (e *Engine) Group(group uint64) (GroupState, bool) {
	if e == nil {
		return GroupState{}, false
	}
	for attempt := 0; attempt < 3; attempt++ {
		e.metaMu.RLock()
		if e.log == nil || e.log.usable() != nil {
			e.metaMu.RUnlock()
			return GroupState{}, false
		}
		g, ok := e.groups[group]
		if !ok {
			e.metaMu.RUnlock()
			return GroupState{}, false
		}
		result := g.GroupState
		sealedRuns := slices.Clone(g.sealed)
		activeEntries := slices.Clone(g.Entries)
		e.metaMu.RUnlock()

		base := max(result.Checkpoint.Index, result.TruncateIndex)
		sealedEntries := 0
		for i := range sealedRuns {
			run := sealedRuns[i]
			first := run.First
			if base != ^uint64(0) && first <= base {
				first = base + 1
			}
			if first <= run.Last && base != ^uint64(0) {
				sealedEntries += int(run.Last - first + 1)
			}
		}
		result.Entries = make([]EntryLocation, 0, sealedEntries+len(activeEntries))
		retry := false
		for i := range sealedRuns {
			run := sealedRuns[i]
			if base == ^uint64(0) {
				continue
			}
			start := run.First
			if start <= base {
				start = base + 1
			}
			if start > run.Last {
				continue
			}
			reader, _, prepErr := e.prepareAndAcquireReader(run.SegmentID, true)
			if prepErr != nil {
				if errors.Is(prepErr, errBoundsReclaimedSegment) {
					retry = true
					break
				}
				e.metaMu.Lock()
				_ = e.log.poison(prepErr)
				e.metaMu.Unlock()
				return GroupState{}, false
			}
			if reader == nil {
				retry = true
				break
			}
			var routeErr error
			reader.routesMu.Lock()
			for index := start; index <= run.Last; index++ {
				route, err := reader.routes.Point(run, index)
				if err != nil {
					routeErr = err
					break
				}
				result.Entries = append(result.Entries, EntryLocation{
					SegmentID:  run.SegmentID,
					Offset:     route.ExtentOffset,
					Bytes:      route.ExtentBytes,
					Index:      index,
					Term:       route.Term,
					Type:       pb.EntryType(route.Type),
					DataOffset: route.DataOffset,
					DataBytes:  route.DataBytes,
					BatchID:    route.BatchID,
					ExtentID:   route.ExtentID,
				})
				if index == ^uint64(0) {
					break
				}
			}
			reader.routesMu.Unlock()
			e.releaseReaderLease(reader)
			if routeErr != nil {
				e.metaMu.Lock()
				_ = e.log.poison(routeErr)
				e.metaMu.Unlock()
				return GroupState{}, false
			}
		}
		if retry {
			continue
		}
		result.Entries = append(result.Entries, activeEntries...)
		return result, true
	}
	return GroupState{}, false
}

// Summary returns the mutation admission cursor without cloning entry indexes.
func (e *Engine) Summary(group uint64) (GroupSummary, bool) {
	if !e.usableRCU() {
		return GroupSummary{}, false
	}
	g := e.lookupGroupRCU(group)
	if g == nil {
		return GroupSummary{}, false
	}
	return g.meta.loadSummary()
}

func (e *Engine) Metadata(group uint64) (GroupMetadata, bool) {
	if !e.usableRCU() {
		return GroupMetadata{}, false
	}
	g := e.lookupGroupRCU(group)
	if g == nil {
		return GroupMetadata{}, false
	}
	return g.meta.loadMetadata()
}

// GroupIDs returns recovered group IDs in canonical order. The allocation is
// confined to the Open/control path.
func (e *Engine) GroupIDs() []uint64 {
	if e == nil {
		return nil
	}
	if tab := e.groupsSnap.Load(); tab != nil {
		return slices.Clone(tab.ids)
	}
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	ids := make([]uint64, 0, len(e.groups))
	for id := range e.groups {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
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
