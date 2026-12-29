package raftstore

import (
	"bytes"
	"cmp"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftstore/seglog"
	"github.com/thesyncim/vibedb/internal/storeio"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	nodeMetaName        = "NODEMETA"
	nodeLockName        = "LOCK"
	nodeLogDir          = "log"
	nodeCheckpointDir   = "checkpoints"
	nodeMetaHeaderBytes = 48

	DefaultNodeSegmentBytes       = 24 << 20
	DefaultNodeMaxWaveBytes       = raftmodel.MaxProposalBytes + 1<<20
	DefaultNodeMaxSegmentEvents   = 64 << 10
	DefaultNodeReclaimMinSegments = 2
	DefaultNodeRecentWaves        = 4 << 10
	DefaultNodeMaxEntriesPerGroup = raftmodel.MaxMessageEntries
	DefaultNodeReaderSlots        = 32
	DefaultNodeMaxGroups          = 4 << 10
)

var nodeMetaMagic = [8]byte{'V', 'D', 'B', 'N', 'O', 'D', 'E', 0}

// NodeStoreOptions is the complete immutable node-log geometry. Zero values
// select the exported defaults. SegmentBytes controls only one physical log
// segment; it is deliberately independent from maximum wave, index, cache,
// and group capacities so reserve space cannot silently scale with a legacy
// per-group WAL bound.
type NodeStoreOptions struct {
	SegmentBytes, MaxWaveBytes, MaxSegmentEvents, RecentWaves int
	MaxEntriesPerGroup, ReaderSlots, MaxGroups                int
}

type NodeIdentity struct {
	ClusterID, ClusterIncarnation, NodeID [16]byte
}

// GroupDescriptor contains only placement/member coordinates that vary by
// Raft group. LogKey is an immutable, monotonically allocated local identity.
type GroupDescriptor struct {
	LogKey, TopologyRecoveryEpoch, AllocationGeneration, MemberID uint64
	GroupID, ShardIncarnation, StoreID                            [16]byte
	Distribution, Shard                                           string
}

type NodeBootstrap struct {
	Descriptor GroupDescriptor
	Snapshot   *pb.Snapshot
	HardState  *pb.HardState
}

type NodeReady struct {
	GroupID uint64
	Batch   raftmodel.PersistBatch
	// series and seriesCount are populated only by the submission sequencer or
	// PersistReadySeries. They are deliberately private: a public NodeReady
	// always describes one logical Ready, while one outer seglog batch may carry
	// a bounded contiguous series of logical Readies.
	series      [MaxReadySeries]raftmodel.PersistBatch
	seriesCount uint8
}

// MaxReadySeries bounds the number of contiguous Ready values represented by
// one physical node-log batch. The bound is deliberately independent from the
// node-wide MaxPersistGroupBatches wave bound: a wave may contain at most one
// series for each group, and each series may contain at most sixteen logical
// Readies.
const MaxReadySeries = int(seglog.MaximumReadySpan)

// Keep the node lane's fixed array geometry exactly aligned with the log
// grammar. A mismatch would silently create a span the engine cannot encode or
// replay, so make it a compile-time failure rather than a runtime branch.
const readySeriesExpected = 16

var (
	_ [MaxReadySeries - readySeriesExpected]struct{}
	_ [readySeriesExpected - MaxReadySeries]struct{}
)

type GroupIncarnation struct {
	GroupID, Incarnation uint64
}

const (
	nodeDataExtentBytes        = 32 << 10
	nodeExtentCodecRaw         = 0
	nodeExtentCodecLZ4         = 1
	nodeExtentHeaderRawBytes   = 5
	nodeExtentHeaderLZ4Bytes   = 9
	nodeExtentMinCompressBytes = 16
)

var nodeExtentMagic = [4]byte{0x00, 'V', 'Z', '4'}

type nodeReadWorkspace struct {
	cryptoWork    objectCryptoWorkspace
	aad           [40]byte
	nonce         [12]byte
	locsBuf       [128]seglog.EntryLocation
	lease         seglog.ReadLease
	cipherBuf     []byte
	plainBuf      []byte
	lz4Buf        []byte
	cachedBatch   seglog.WaveID
	cachedSegment uint64
	cachedOffset  uint64
	cachedExtent  uint64
	cacheValid    bool
}

type pageEntryRef struct{ batch, entry uint32 }

type CheckpointPhase uint8

const (
	CheckpointTempWritten CheckpointPhase = iota + 1
	CheckpointFileSynced
	CheckpointRenamed
	CheckpointDirectorySynced
	CheckpointBeforeLogReference
)

type NodeStore struct {
	commitHints                          map[uint64]nodeCommitHint
	pendingEntryPayloads                 [MaxPersistGroupBatches][nodeRecentTerms]nodeTermCoordinate
	entryCacheArena                      []byte
	entryCacheWriteCursor                uint64
	coordinateMu                         sync.RWMutex
	coordinates                          map[uint64]nodeLogCoordinates
	coordinateFailure                    atomic.Pointer[nodeCoordinateFailure]
	mu                                   sync.Mutex
	stateMu                              sync.RWMutex
	catalogMu                            sync.Mutex
	checkpointGCMu                       sync.Mutex
	checkpointMu                         sync.Mutex
	inFlightCheckpoints                  map[groupCheckpointKey]int
	checkpointPublishSeq                 uint64
	maintenance                          sync.WaitGroup
	dir                                  string
	identity                             NodeIdentity
	descriptors                          []GroupDescriptor
	descriptorOrder                      []uint32
	retiredLogKeys                       []uint64
	nextLogKey                           uint64
	key                                  Key
	bounds                               nodeStoreBounds
	engine                               *seglog.Engine
	lock                                 *os.File
	pinnedDir, metaFile                  *os.File
	metaSize                             int64
	dirPathNUL, metaNameNUL              string
	crypto                               fileCrypto
	cryptoWork                           objectCryptoWorkspace
	groupAAD                             [40]byte
	groupNonce                           [12]byte
	plainArena, packedArena, cipherArena []byte
	lz4Scratch                           []byte
	lz4Compressor                        *lz4.Compressor
	readSlots                            chan *nodeReadWorkspace
	readyDigest                          readyDigestWorkspace
	cacheValid                           bool
	waveBatches                          [MaxPersistGroupBatches]seglog.ReadyBatch
	waveEntryArena                       []seglog.Entry
	// aggregateReadySeriesInto uses this fixed scratch row while preflighting one
	// logical series. The aggregate is copied into seriesEntryArena before the
	// next group is preflighted, so cached batches never alias this row.
	seriesEntryPtrs                   [MaxReadyEntries]*pb.Entry
	seriesEntryArena                  []*pb.Entry
	waveHard                          [MaxPersistGroupBatches]seglog.HardState
	waveCheckpoint                    [MaxPersistGroupBatches]seglog.Checkpoint
	pageRefs                          []pageEntryRef
	persistWaveTest                   func(seglog.Wave) error
	namespaceProofTest                func() error
	checkpointHookTest                func(CheckpointPhase) error
	checkpointLeaveTempTest           bool
	descriptorCheckpointHookTest      func(DescriptorCheckpointPhase) error
	descriptorCheckpointLeaveTempTest bool
	sequencer                         *NodeSubmissionSequencer
	closing                           bool
	closeDone                         chan struct{}
	closeErr                          error
	closeInit                         sync.Once
	closingFlag                       atomic.Bool
	closed                            bool
	poisoned                          error
	stateSnap                         atomic.Pointer[nodeStateSnapshot]
}

// nodeStateSnapshot is the immutable RCU descriptor/lifecycle view published
// under s.stateMu.Lock. Retired log keys live in a sorted pointer-free slice so
// hot reads never lock s.stateMu or probe a Go map.
type nodeStateSnapshot struct {
	closedOrClosing bool
	descriptors     []GroupDescriptor
	descriptorOrder []uint32
	views           []GroupView // immutable preallocated views indexed by descriptor slot
	nextLogKey      uint64
	retiredLogKeys  []uint64
}

func (s *NodeStore) publishStateSnapshotLocked() {
	descs := slices.Clone(s.descriptors)
	var views []GroupView
	if len(descs) != 0 {
		views = make([]GroupView, len(descs))
		for i, d := range descs {
			views[i] = GroupView{store: s, group: d.LogKey}
		}
	}
	s.stateSnap.Store(&nodeStateSnapshot{
		closedOrClosing: s.closed || s.closing,
		descriptors:     descs,
		descriptorOrder: slices.Clone(s.descriptorOrder),
		views:           views,
		nextLogKey:      s.nextLogKey,
		retiredLogKeys:  s.retiredLogKeys,
	})
}

func (s *NodeStore) usableReadRCU() (*nodeStateSnapshot, error) {
	snap := s.stateSnap.Load()
	if snap == nil || snap.closedOrClosing {
		return nil, ErrClosed
	}
	if failure := s.coordinateFailure.Load(); failure != nil {
		return nil, failure.err
	}
	return snap, nil
}

func (snap *nodeStateSnapshot) descriptorForLogKey(group uint64) (GroupDescriptor, bool) {
	if group == 0 || group >= snap.nextLogKey || group > uint64(len(snap.descriptors)) {
		return GroupDescriptor{}, false
	}
	if len(snap.retiredLogKeys) != 0 {
		if _, retired := slices.BinarySearch(snap.retiredLogKeys, group); retired {
			return GroupDescriptor{}, false
		}
	}
	d := snap.descriptors[group-1]
	if isRetiredGroupDescriptor(d) {
		return GroupDescriptor{}, false
	}
	return d, d.LogKey == group
}

type GroupView struct {
	store *NodeStore
	group uint64
}

var _ raftmodel.StableStore = (*GroupView)(nil)

// BorrowedEntry aliases the caller-provided plaintext buffer passed to
// ReadEntryInto. Data remains valid until that buffer is reused or modified.
type BorrowedEntry struct {
	Index, Term uint64
	Type        pb.EntryType
	Data        []byte
}

func defaultNodeOptions(options NodeStoreOptions) (NodeStoreOptions, error) {
	if options.SegmentBytes == 0 {
		options.SegmentBytes = DefaultNodeSegmentBytes
	}
	if options.MaxWaveBytes == 0 {
		options.MaxWaveBytes = DefaultNodeMaxWaveBytes
	}
	if options.MaxSegmentEvents == 0 {
		options.MaxSegmentEvents = DefaultNodeMaxSegmentEvents
	}
	if options.RecentWaves == 0 {
		options.RecentWaves = DefaultNodeRecentWaves
	}
	if options.MaxEntriesPerGroup == 0 {
		options.MaxEntriesPerGroup = DefaultNodeMaxEntriesPerGroup
	}
	if options.ReaderSlots == 0 {
		options.ReaderSlots = DefaultNodeReaderSlots
	}
	if options.MaxGroups == 0 {
		options.MaxGroups = DefaultNodeMaxGroups
	}
	if options.SegmentBytes < 1<<20 || uint64(options.SegmentBytes) >= 1<<32 ||
		options.MaxWaveBytes < 72 || options.MaxWaveBytes > seglog.MaximumWaveBytes ||
		options.MaxSegmentEvents < 1 || uint64(options.MaxSegmentEvents) > AbsoluteMaxEntries ||
		options.RecentWaves < 1 || uint64(options.RecentWaves) > AbsoluteMaxRecords ||
		options.MaxEntriesPerGroup < 1 || options.MaxEntriesPerGroup > MaxReadyEntries ||
		options.MaxEntriesPerGroup > options.MaxSegmentEvents ||
		options.ReaderSlots < 0 || uint64(options.ReaderSlots) > math.MaxUint32 ||
		options.MaxGroups < 1 || uint64(options.MaxGroups) > math.MaxUint32 {
		return options, ErrBounds
	}
	return options, nil
}

func nodeBoundsFromOptions(options NodeStoreOptions) nodeStoreBounds {
	return nodeStoreBounds{
		segmentBytes: uint64(options.SegmentBytes), maxWaveBytes: uint64(options.MaxWaveBytes),
		maxSegmentEvents: uint64(options.MaxSegmentEvents), recentWaves: uint64(options.RecentWaves),
		maxEntriesPerGroup: uint64(options.MaxEntriesPerGroup), readerSlots: uint64(options.ReaderSlots),
		maxGroups: uint64(options.MaxGroups),
	}
}

func CreateNodeStore(dir string, identity NodeIdentity, key Key, bootstraps []NodeBootstrap, options NodeStoreOptions) (*NodeStore, error) {
	options, err := defaultNodeOptions(options)
	if err != nil {
		return nil, err
	}
	if err = validateNodeIdentity(identity); err != nil {
		return nil, err
	}
	if err = validateKey(key, false); err != nil {
		return nil, err
	}
	bootstraps, descriptors, order, err := canonicalInitialDescriptors(bootstraps)
	if err != nil || len(bootstraps) >= MaxPersistGroupBatches || len(bootstraps) > options.MaxGroups {
		return nil, ErrInvalid
	}
	if err = os.Mkdir(dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, nodeLockName), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err = storeio.LockWriter(lock); err != nil {
		_ = lock.Close()
		return nil, errors.Join(ErrLocked, err)
	}
	fail := func(cause error) (*NodeStore, error) {
		_ = storeio.UnlockWriter(lock)
		_ = lock.Close()
		return nil, cause
	}
	if err = os.Mkdir(filepath.Join(dir, nodeLogDir), 0o700); err != nil {
		return fail(err)
	}
	if err = os.Mkdir(filepath.Join(dir, nodeCheckpointDir), 0o700); err != nil {
		return fail(err)
	}
	var logID [16]byte
	if _, err = rand.Read(logID[:]); err != nil || logID == ([16]byte{}) {
		return fail(errors.Join(ErrInvalid, err))
	}
	cryptoState, err := makeFileCrypto(key, logID)
	if err != nil {
		return fail(err)
	}
	authKey := deriveFileSecret(key.Material, logID, "seglog-auth-key")
	engine, err := seglog.CreateEngineAuthenticated(filepath.Join(dir, nodeLogDir), logID, authKey, uint64(options.SegmentBytes))
	if err != nil {
		return fail(err)
	}
	engine.SetReclaimMinSegments(DefaultNodeReclaimMinSegments)
	storedDescriptors := make([]GroupDescriptor, len(descriptors), options.MaxGroups)
	copy(storedDescriptors, descriptors)
	storedOrder := make([]uint32, len(order), options.MaxGroups)
	copy(storedOrder, order)
	bounds := nodeBoundsFromOptions(options)
	key.Wrapped = bytes.Clone(key.Wrapped)
	store := &NodeStore{
		dir: dir, identity: identity, key: key, bounds: bounds, engine: engine, lock: lock,
		descriptors: storedDescriptors, descriptorOrder: storedOrder, nextLogKey: uint64(len(descriptors)) + 1,
		crypto: cryptoState, cryptoWork: newObjectCryptoWorkspace(cryptoState.dataKey, cryptoState.nonceKey),
	}
	if err = store.reserve(options, bootstraps); err != nil {
		_ = store.Close()
		return nil, err
	}
	if err = store.bootstrap(bootstraps); err != nil {
		_ = store.Close()
		return nil, err
	}
	if err = writeNodeMeta(dir, identity, key, engine.LogID(), bounds, cryptoState); err != nil {
		_ = store.Close()
		return nil, err
	}
	if err = store.bindNamespace(); err != nil {
		_ = store.Close()
		return nil, err
	}
	store.publishStateSnapshotLocked()
	return store, nil
}

// OpenNodeStore authenticates node metadata before exposing recovered group
// state. Engine Open performs its startup durability sync before this returns.
func OpenNodeStore(dir string, expected NodeIdentity, key Key, options NodeStoreOptions) (*NodeStore, error) {
	options, err := defaultNodeOptions(options)
	if err != nil {
		return nil, err
	}
	if err = validateNodeIdentity(expected); err != nil {
		return nil, err
	}
	if err = validateKey(key, false); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, nodeLockName), os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	if err = storeio.LockWriter(lock); err != nil {
		_ = lock.Close()
		return nil, errors.Join(ErrLocked, err)
	}
	fail := func(engine *seglog.Engine, cause error) (*NodeStore, error) {
		if engine != nil {
			_ = engine.Close()
		}
		_ = storeio.UnlockWriter(lock)
		_ = lock.Close()
		return nil, cause
	}
	meta, err := os.ReadFile(filepath.Join(dir, nodeMetaName))
	if err != nil {
		return fail(nil, err)
	}
	bounds := nodeBoundsFromOptions(options)
	identity, logID, err := openNodeMeta(meta, expected, key, bounds)
	if err != nil {
		return fail(nil, err)
	}
	// openNodeMeta authenticated the entire header and validated these bounds.
	// Retain a detached copy even when the caller supplied expected metadata:
	// command startup may clear its temporary key after handing off ownership.
	wrappedStart := nodeMetaHeaderBytes + len(key.ID)
	wrappedEnd := wrappedStart + int(binary.LittleEndian.Uint16(meta[12:14]))
	key.Wrapped = bytes.Clone(meta[wrappedStart:wrappedEnd])
	cryptoState, err := makeFileCrypto(key, logID)
	if err != nil {
		return fail(nil, err)
	}
	authKey := deriveFileSecret(key.Material, logID, "seglog-auth-key")
	engine, err := seglog.OpenEngineAuthenticated(filepath.Join(dir, nodeLogDir), logID, authKey)
	if err != nil {
		return fail(nil, err)
	}
	if engine.LogID() != logID {
		return fail(engine, ErrIdentityMismatch)
	}
	engine.SetReclaimMinSegments(DefaultNodeReclaimMinSegments)
	store := &NodeStore{
		dir: dir, identity: identity, key: key, bounds: bounds, engine: engine, lock: lock,
		crypto: cryptoState, cryptoWork: newObjectCryptoWorkspace(cryptoState.dataKey, cryptoState.nonceKey),
	}
	if err := store.restoreNode(options); err != nil {
		_ = store.Close()
		return nil, err
	}
	store.publishStateSnapshotLocked()
	return store, nil
}

// restoreNode runs after the engine's startup sync. Check the descriptor log
// against the recovered groups before binding the namespace or reclaiming files.
func (s *NodeStore) restoreNode(options NodeStoreOptions) error {
	if err := s.reserveEngine(options); err != nil {
		return err
	}
	if err := s.engine.ReserveGroup(nodeDescriptorGroup, options.MaxGroups); err != nil {
		return err
	}
	for _, group := range s.engine.GroupIDs() {
		if group == nodeDescriptorGroup {
			continue
		}
		if err := s.engine.ReserveGroup(group, options.MaxEntriesPerGroup); err != nil {
			return err
		}
	}
	s.initNodeWorkspaces(options)
	if err := s.rebuildDescriptors(options.MaxGroups); err != nil {
		return err
	}
	ids := s.engine.GroupIDs()
	for _, descriptor := range s.descriptors {
		if isRetiredGroupDescriptor(descriptor) {
			continue
		}
		if len(ids) == 0 || ids[0] != descriptor.LogKey {
			return ErrCorrupt
		}
		ids = ids[1:]
	}
	if len(ids) != 1 || ids[0] != nodeDescriptorGroup {
		return ErrCorrupt
	}
	if err := s.bindNamespace(); err != nil {
		return err
	}
	if err := s.reclaimCheckpointsOnce(); err != nil {
		return err
	}
	var keepCatalog [16]byte
	if descMeta, ok := s.engine.Metadata(nodeDescriptorGroup); ok {
		keepCatalog = descMeta.Checkpoint.ID
	}
	return s.removeUnreferencedDescriptorCatalogs(keepCatalog)
}

func (s *NodeStore) reserveEngine(options NodeStoreOptions) error {
	s.plainArena = make([]byte, 0, options.MaxWaveBytes)
	if err := s.engine.ReserveWithFrameArena(s.plainArena, options.MaxSegmentEvents, options.RecentWaves); err != nil {
		return err
	}
	return s.engine.ReserveReaders(options.ReaderSlots)
}

func (s *NodeStore) reserve(options NodeStoreOptions, bootstraps []NodeBootstrap) error {
	if err := s.reserveEngine(options); err != nil {
		return err
	}
	for _, b := range bootstraps {
		if err := s.engine.ReserveGroup(b.Descriptor.LogKey, options.MaxEntriesPerGroup); err != nil {
			return err
		}
	}
	if err := s.engine.ReserveGroup(nodeDescriptorGroup, options.MaxGroups); err != nil {
		return err
	}
	s.initNodeWorkspaces(options)
	return nil
}

func (s *NodeStore) initNodeWorkspaces(options NodeStoreOptions) {
	s.cipherArena = make([]byte, 0, options.MaxWaveBytes)
	s.readyDigest = newReadyDigestWorkspace()
	s.pageRefs = make([]pageEntryRef, 0, options.MaxSegmentEvents)
	s.waveEntryArena = make([]seglog.Entry, options.MaxSegmentEvents)
	s.seriesEntryArena = make([]*pb.Entry, options.MaxSegmentEvents)
	s.packedArena = make([]byte, 0, options.MaxWaveBytes)
	s.lz4Scratch = make([]byte, lz4.CompressBlockBound(nodeDataExtentBytes))
	slots := int(min(s.bounds.readerSlots, uint64(DefaultNodeReaderSlots*4)))
	if slots < 1 {
		slots = DefaultNodeReaderSlots
	}
	s.readSlots = make(chan *nodeReadWorkspace, slots)
	s.readSlots <- &nodeReadWorkspace{
		cryptoWork: newObjectCryptoWorkspace(s.crypto.dataKey, s.crypto.nonceKey),
	}
}

func (s *NodeStore) getReadWorkspace() *nodeReadWorkspace {
	select {
	case ws := <-s.readSlots:
		return ws
	default:
		return &nodeReadWorkspace{
			cryptoWork: newObjectCryptoWorkspace(s.crypto.dataKey, s.crypto.nonceKey),
		}
	}
}

const maxRetainedReadWorkspaceBufBytes = 256 << 10

func (s *NodeStore) putReadWorkspace(ws *nodeReadWorkspace) {
	ws.lease.Close()
	ws.cacheValid = false
	if cap(ws.cipherBuf) > maxRetainedReadWorkspaceBufBytes {
		ws.cipherBuf = nil
	}
	if cap(ws.plainBuf) > maxRetainedReadWorkspaceBufBytes {
		ws.plainBuf = nil
	}
	if cap(ws.lz4Buf) > maxRetainedReadWorkspaceBufBytes {
		ws.lz4Buf = nil
	}
	select {
	case s.readSlots <- ws:
	default:
	}
}

func (s *NodeStore) poisonWithStateLock(err error) {
	s.stateMu.Lock()
	s.poisonLocked(err)
	s.stateMu.Unlock()
}

func (s *NodeStore) usableReadLocked() error {
	if s.closed || s.closing {
		return ErrClosed
	}
	if s.poisoned != nil {
		return errors.Join(ErrPersistenceUnknown, s.poisoned)
	}
	if failure := s.coordinateFailure.Load(); failure != nil {
		return failure.err
	}
	return nil
}

func (s *NodeStore) Group(group uint64) *GroupView { return &GroupView{store: s, group: group} }

func (s *NodeStore) NodeIdentity() NodeIdentity { return s.identity }

// GroupDescriptors returns the current authenticated descriptor catalog in
// log-key order. The snapshot is detached while the store lock is held so a
// physical-node source resolver can discover a newly adopted catalog group
// without retaining a mutable descriptor reference or racing registration.
func (s *NodeStore) GroupDescriptors() ([]GroupDescriptor, error) {
	if s == nil {
		return nil, ErrInvalid
	}
	snap, err := s.usableReadRCU()
	if err != nil {
		return nil, err
	}
	active := make([]GroupDescriptor, 0, len(snap.descriptorOrder))
	for _, index := range snap.descriptorOrder {
		active = append(active, snap.descriptors[index])
	}
	slices.SortFunc(active, func(a, b GroupDescriptor) int {
		return cmp.Compare(a.LogKey, b.LogKey)
	})
	return active, nil
}

// SetCheckpointPhaseHookForTesting installs a seam at each group checkpoint
// publication phase; a non-nil return ends that attempt with the error. Nil
// removes it.
func (s *NodeStore) SetCheckpointPhaseHookForTesting(hook func(CheckpointPhase) error) {
	s.mu.Lock()
	s.checkpointHookTest = hook
	s.mu.Unlock()
}

func (s *NodeStore) SetDataSyncForTesting(sync func(*os.File) error) {
	s.engine.SetDataSyncForTesting(sync)
}

func (s *NodeStore) descriptorForLogKey(group uint64) (GroupDescriptor, bool) {
	if group == 0 || group >= s.nextLogKey || group > uint64(len(s.descriptors)) {
		return GroupDescriptor{}, false
	}
	if len(s.retiredLogKeys) != 0 {
		if _, retired := slices.BinarySearch(s.retiredLogKeys, group); retired {
			return GroupDescriptor{}, false
		}
	}
	d := s.descriptors[group-1]
	if isRetiredGroupDescriptor(d) {
		return GroupDescriptor{}, false
	}
	return d, d.LogKey == group
}

// activeGroupLocked returns the descriptor op may act on for log key group.
// A log key that was retired, or whose group was since registered under a new
// log key, is superseded; a log key the store never issued is invalid.
// superseded is the refusal class for the first two: a checkpoint is merely
// declined, while an incarnation on a fenced log key is invalid.
func findDescriptorOrder(descriptors []GroupDescriptor, order []uint32, groupID [16]byte) (int, bool) {
	return slices.BinarySearchFunc(order, groupID, func(index uint32, target [16]byte) int {
		return bytes.Compare(descriptors[index].GroupID[:], target[:])
	})
}

func (s *NodeStore) activeGroupLocked(op string, group uint64, superseded error) (GroupDescriptor, error) {
	descriptor, registered := s.descriptorForLogKey(group)
	if registered {
		position, found := findDescriptorOrder(s.descriptors, s.descriptorOrder, descriptor.GroupID)
		if found && s.descriptors[s.descriptorOrder[position]].LogKey == group {
			return descriptor, nil
		}
		return GroupDescriptor{}, groupRefusal(op, group, superseded, "log key was replaced")
	}
	if len(s.retiredLogKeys) != 0 {
		if _, retired := slices.BinarySearch(s.retiredLogKeys, group); retired {
			return GroupDescriptor{}, groupRefusal(op, group, superseded, "log key was retired")
		}
	}
	return GroupDescriptor{}, groupRefusal(op, group, ErrInvalid, "log key is not registered (next %d)", s.nextLogKey)
}

// groupRefusal names the refused store operation, the group log key and the
// state that refused it, keeping class as the error's identity.
func groupRefusal(op string, group uint64, class error, format string, args ...any) error {
	return fmt.Errorf("raftstore: %s: log key %d: %s: %w", op, group, fmt.Sprintf(format, args...), class)
}

func (s *NodeStore) GroupByID(groupID [16]byte) (*GroupView, bool) {
	snap := s.stateSnap.Load()
	if snap == nil {
		return nil, false
	}
	order := snap.descriptorOrder
	descs := snap.descriptors
	lo, hi := 0, len(order)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cmp := bytes.Compare(descs[order[mid]].GroupID[:], groupID[:])
		if cmp < 0 {
			lo = mid + 1
		} else if cmp > 0 {
			hi = mid
		} else {
			return &snap.views[order[mid]], true
		}
	}
	return nil, false
}

func (v *GroupView) Descriptor() (GroupDescriptor, error) {
	snap, err := v.store.usableReadRCU()
	if err != nil {
		return GroupDescriptor{}, err
	}
	d, ok := snap.descriptorForLogKey(v.group)
	if !ok {
		return GroupDescriptor{}, ErrInvalid
	}
	return d, nil
}

func (v *GroupView) NodeIncarnation() (uint64, error) {
	if _, err := v.store.usableReadRCU(); err != nil {
		return 0, err
	}
	state, ok := v.store.engine.Summary(v.group)
	if !ok || state.NodeIncarnation == 0 {
		return 0, ErrInvalid
	}
	return state.NodeIncarnation, nil
}

// ReadyCursor returns the authenticated persistence sequence for the current
// incarnation. A recovered runtime that retains that certified incarnation
// must continue after this cursor instead of reusing ReadyID one.
func (v *GroupView) ReadyCursor() (incarnation, readyID uint64, err error) {
	v.store.stateMu.RLock()
	defer v.store.stateMu.RUnlock()
	if err := v.store.usableReadLocked(); err != nil {
		return 0, 0, err
	}
	state, ok := v.store.engine.Summary(v.group)
	if !ok || state.NodeIncarnation == 0 {
		return 0, 0, ErrInvalid
	}
	readyID = state.ReadyID
	if hint, ok := v.store.commitHints[v.group]; ok {
		readyID = max(readyID, hint.readyID)
	}
	return state.NodeIncarnation, readyID, nil
}

// NodeIdentity returns the immutable physical-node identity authenticated by
// this group view's owning node log.
func (v *GroupView) NodeIdentity() (NodeIdentity, error) {
	snap, err := v.store.usableReadRCU()
	if err != nil {
		return NodeIdentity{}, err
	}
	if _, ok := snap.descriptorForLogKey(v.group); !ok {
		return NodeIdentity{}, ErrInvalid
	}
	return v.store.identity, nil
}

// CapacityProfile returns the authenticated immutable checkpoint base and the
// exact per-group entry-index capacity sealed into NODEMETA.
func (v *GroupView) CapacityProfile() (CapacityProfile, error) {
	if _, err := v.store.usableReadRCU(); err != nil {
		return CapacityProfile{}, err
	}
	state, ok := v.store.engine.Metadata(v.group)
	if !ok || state.Checkpoint.Index == 0 {
		return CapacityProfile{}, ErrCorrupt
	}
	return CapacityProfile{
		Format: CapacityFormatSegmentedNode, LogBaseIndex: state.Checkpoint.Index,
		MaxEntries: v.store.bounds.maxEntriesPerGroup,
	}, nil
}

func (s *NodeStore) usable() error {
	if s.closed || s.closing {
		return ErrClosed
	}
	if s.poisoned != nil {
		return errors.Join(ErrPersistenceUnknown, s.poisoned)
	}
	return nil
}

func (s *NodeStore) Close() error {
	s.closeInit.Do(func() { s.closeDone = make(chan struct{}) })
	done := s.closeDone
	if !s.closingFlag.CompareAndSwap(false, true) {
		<-done
		return s.closeErr
	}
	s.mu.Lock()
	s.stateMu.Lock()
	if s.closed {
		s.stateMu.Unlock()
		s.mu.Unlock()
		close(done)
		return s.closeErr
	}
	s.closing = true
	s.publishStateSnapshotLocked()
	sequencer := s.sequencer
	s.stateMu.Unlock()
	s.mu.Unlock()
	var err error
	if sequencer != nil {
		err = sequencer.Close()
	}
	s.maintenance.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.poisoned == nil {
		err = errors.Join(err, s.flushAllCommitHintsDecoupledLocked())
	}
	s.stateMu.Lock()
	s.closed = true
	s.closing = false
	s.publishStateSnapshotLocked()
	engine := s.engine
	s.stateMu.Unlock()
	if engine != nil {
		err = errors.Join(err, engine.Close())
	}
	if s.metaFile != nil {
		err = errors.Join(err, s.metaFile.Close())
		s.metaFile = nil
	}
	if s.pinnedDir != nil {
		err = errors.Join(err, s.pinnedDir.Close())
		s.pinnedDir = nil
	}
	if s.lock != nil {
		err = errors.Join(err, storeio.UnlockWriter(s.lock), s.lock.Close())
		s.lock = nil
	}
	s.plainArena = nil
	s.entryCacheArena = nil
	s.closeErr = err
	close(done)
	return err
}

// classifyPersistWaveError maps a PersistWave failure to its store-level
// error class while poisoning the store if seglog reported a fatal error.
// Callers must hold s.mu and must not hold s.stateMu.
func (s *NodeStore) classifyPersistWaveError(op string, wave seglog.Wave, err error) error {
	if fatal := s.engine.FatalError(); fatal != nil {
		s.poisonWithStateLock(fatal)
		return errors.Join(ErrPersistenceUnknown, err, fatal)
	}
	if errors.Is(err, seglog.ErrBackpressure) {
		return errors.Join(ErrDurabilityBackpressure, err)
	}
	return s.rejectedWave(op, wave, err)
}

// rejectedWave classifies a deterministic append rejection as ErrInvalid and
// names the store operation and the engine state behind a bounds rejection.
func (s *NodeStore) rejectedWave(op string, wave seglog.Wave, err error) error {
	return errors.Join(ErrInvalid, s.describeRejectedWave(op, wave, err))
}

// describeRejectedWave runs only after PersistWave rejected wave. A bounds
// rejection is annotated with the operation, the seglog site that rejected it,
// each batch's requested range, and the group cuts and reservations it was
// checked against; other errors are returned unchanged.
func (s *NodeStore) describeRejectedWave(op string, wave seglog.Wave, err error) error {
	if !errors.Is(err, seglog.ErrBounds) {
		return err
	}
	return fmt.Errorf("raftstore: %s: %w [%s]", op, err, s.engine.DescribeWave(wave))
}
