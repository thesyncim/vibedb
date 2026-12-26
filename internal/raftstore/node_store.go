package raftstore

import (
	"bytes"
	"cmp"
	"crypto/rand"
	"crypto/sha256"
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
	"github.com/thesyncim/vibedb/internal/pageio"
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
	commitHints                               map[uint64]nodeCommitHint
	pendingEntryPayloads                      [MaxPersistGroupBatches][nodeRecentTerms]nodeTermCoordinate
	entryCacheArena                           []byte
	entryCacheWriteCursor                     uint64
	coordinateMu                              sync.RWMutex
	coordinates                               map[uint64]nodeLogCoordinates
	coordinateFailure                         atomic.Pointer[nodeCoordinateFailure]
	mu                                        sync.Mutex
	stateMu                                   sync.RWMutex
	catalogMu                                 sync.Mutex
	checkpointGCMu                            sync.Mutex
	checkpointMu                              sync.Mutex
	inFlightCheckpoints                       map[groupCheckpointKey]int
	checkpointPublishSeq                      uint64
	maintenance                               sync.WaitGroup
	dir                                       string
	identity                                  NodeIdentity
	descriptors                               []GroupDescriptor
	descriptorOrder                           []uint32
	retiredLogKeys                            map[uint64]struct{}
	nextLogKey                                uint64
	key                                       Key
	bounds                                    nodeStoreBounds
	engine                                    *seglog.Engine
	lock                                      *os.File
	pinnedDir, metaFile                       *os.File
	metaSize                                  int64
	dirPathNUL, metaNameNUL                   string
	crypto                                    fileCrypto
	cryptoWork                                objectCryptoWorkspace
	groupAAD                                  [40]byte
	groupNonce                                [12]byte
	plainArena, packedArena, cipherArena      []byte
	lz4Scratch                                []byte
	lz4Compressor                             *lz4.Compressor
	readSlots                                 chan *nodeReadWorkspace
	readPlain                                 []byte
	readyDigest                               readyDigestWorkspace
	cachedBatch                               seglog.WaveID
	cachedSegment, cachedOffset, cachedExtent uint64
	cacheValid                                bool
	waveBatches                               [MaxPersistGroupBatches]seglog.ReadyBatch
	waveEntryArena                            []seglog.Entry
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
	var retired []uint64
	if len(s.retiredLogKeys) != 0 {
		retired = make([]uint64, 0, len(s.retiredLogKeys))
		for k := range s.retiredLogKeys {
			retired = append(retired, k)
		}
		slices.Sort(retired)
	}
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
		retiredLogKeys:  retired,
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

func descriptorForLogKeySnap(snap *nodeStateSnapshot, group uint64) (GroupDescriptor, bool) {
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
	store := &NodeStore{dir: dir, identity: identity, descriptors: storedDescriptors, descriptorOrder: storedOrder, nextLogKey: uint64(len(descriptors)) + 1, key: key, bounds: bounds, engine: engine, lock: lock, crypto: cryptoState, cryptoWork: newObjectCryptoWorkspace(cryptoState.dataKey, cryptoState.nonceKey)}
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
	store := &NodeStore{dir: dir, identity: identity, key: key, bounds: bounds, engine: engine, lock: lock, crypto: cryptoState, cryptoWork: newObjectCryptoWorkspace(cryptoState.dataKey, cryptoState.nonceKey)}
	store.plainArena = make([]byte, 0, options.MaxWaveBytes)
	if err = engine.ReserveWithFrameArena(store.plainArena, options.MaxSegmentEvents, options.RecentWaves); err == nil {
		err = engine.ReserveReaders(options.ReaderSlots)
	}
	if err == nil {
		err = engine.ReserveGroup(nodeDescriptorGroup, options.MaxGroups)
	}
	if err == nil {
		for _, group := range engine.GroupIDs() {
			if group == nodeDescriptorGroup {
				continue
			}
			if err = engine.ReserveGroup(group, options.MaxEntriesPerGroup); err != nil {
				break
			}
		}
	}
	if err == nil {
		store.cipherArena = make([]byte, 0, options.MaxWaveBytes)
		store.initReadAndCompressWorkspaces(options.MaxWaveBytes)
		store.readyDigest = newReadyDigestWorkspace()
		store.pageRefs = make([]pageEntryRef, 0, options.MaxSegmentEvents)
		store.waveEntryArena = make([]seglog.Entry, options.MaxSegmentEvents)
		store.seriesEntryArena = make([]*pb.Entry, options.MaxSegmentEvents)
		if err = store.rebuildDescriptors(options.MaxGroups); err == nil {
			ids := engine.GroupIDs()
			expectedIDs := 0
			for i := range store.descriptors {
				if !isRetiredGroupDescriptor(store.descriptors[i]) {
					expectedIDs++
				}
			}
			if len(ids) != expectedIDs+1 || ids[len(ids)-1] != nodeDescriptorGroup {
				err = ErrCorrupt
			} else {
				cursor := 0
				for i := range store.descriptors {
					if isRetiredGroupDescriptor(store.descriptors[i]) {
						continue
					}
					if ids[cursor] != store.descriptors[i].LogKey {
						err = ErrCorrupt
						break
					}
					cursor++
				}
			}
			if err == nil {
				err = store.bindNamespace()
			}
			if err == nil {
				err = store.reclaimCheckpointsOnce()
			}
			if err == nil {
				var keepCatalog [16]byte
				if descMeta, ok := engine.Metadata(nodeDescriptorGroup); ok {
					keepCatalog = descMeta.Checkpoint.ID
				}
				err = store.removeUnreferencedDescriptorCatalogs(keepCatalog)
			}
		}
	}
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	store.publishStateSnapshotLocked()
	return store, nil
}

func openNodeMeta(data []byte, expected NodeIdentity, key Key, bounds nodeStoreBounds) (NodeIdentity, [16]byte, error) {
	var zero [16]byte
	if len(data) < nodeMetaHeaderBytes+16 || !bytes.Equal(data[:8], nodeMetaMagic[:]) ||
		binary.LittleEndian.Uint16(data[8:10]) != 1 || !allZero(data[14:16]) || !allZero(data[44:48]) {
		return NodeIdentity{}, zero, ErrCorrupt
	}
	keyIDBytes := int(binary.LittleEndian.Uint16(data[10:12]))
	wrappedBytes := int(binary.LittleEndian.Uint16(data[12:14]))
	headerBytes := nodeMetaHeaderBytes + keyIDBytes + wrappedBytes
	if headerBytes > len(data)-16 || !bytes.Equal(data[nodeMetaHeaderBytes:nodeMetaHeaderBytes+keyIDBytes], []byte(key.ID)) ||
		(key.Wrapped != nil && !bytes.Equal(data[nodeMetaHeaderBytes+keyIDBytes:headerBytes], key.Wrapped)) {
		return NodeIdentity{}, zero, ErrIdentityMismatch
	}
	var logID [16]byte
	copy(logID[:], data[16:32])
	cryptoState, err := makeFileCrypto(key, logID)
	if err != nil {
		return NodeIdentity{}, zero, err
	}
	nonce := deriveNonce(cryptoState.nonceKey, "node-meta", 0)
	if !bytes.Equal(data[32:44], nonce[:]) {
		return NodeIdentity{}, zero, ErrCorrupt
	}
	plain, err := cryptoState.aead.Open(nil, nonce[:], data[headerBytes:], data[:headerBytes])
	if err != nil {
		return NodeIdentity{}, zero, ErrCorrupt
	}
	identity, storedBounds, err := unmarshalNodeIdentity(plain)
	if err != nil {
		return NodeIdentity{}, zero, err
	}
	if identity != expected || storedBounds != bounds {
		return NodeIdentity{}, zero, ErrIdentityMismatch
	}
	return identity, logID, nil
}

func (s *NodeStore) reserve(options NodeStoreOptions, bootstraps []NodeBootstrap) error {
	s.plainArena = make([]byte, 0, options.MaxWaveBytes)
	if err := s.engine.ReserveWithFrameArena(s.plainArena, options.MaxSegmentEvents, options.RecentWaves); err != nil {
		return err
	}
	if err := s.engine.ReserveReaders(options.ReaderSlots); err != nil {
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
	s.cipherArena = make([]byte, 0, options.MaxWaveBytes)
	s.initReadAndCompressWorkspaces(options.MaxWaveBytes)
	s.readyDigest = newReadyDigestWorkspace()
	s.pageRefs = make([]pageEntryRef, 0, options.MaxSegmentEvents)
	s.waveEntryArena = make([]seglog.Entry, options.MaxSegmentEvents)
	s.seriesEntryArena = make([]*pb.Entry, options.MaxSegmentEvents)
	return nil
}

func (s *NodeStore) initReadAndCompressWorkspaces(maxWaveBytes int) {
	s.packedArena = make([]byte, 0, maxWaveBytes)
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

// flushCommitHintsDecoupledLocked flushes pending commit hints while holding
// s.mu (the persist mutex) WITHOUT holding s.stateMu across disk fdatasync.
// s.stateMu is acquired only for fast in-memory map reads/deletes and poison
// publication.
func (s *NodeStore) flushCommitHintsDecoupledLocked(groups []uint64) error {
	if len(groups) == 0 {
		return nil
	}
	if len(groups) > MaxPersistGroupBatches {
		return ErrBounds
	}
	var batches [MaxPersistGroupBatches]seglog.ReadyBatch
	var hard [MaxPersistGroupBatches]seglog.HardState
	var canonical [32 + MaxPersistGroupBatches*40]byte
	offset := copy(canonical[:], "vibedb/node-commit-hints/v1")
	count := 0
	s.stateMu.RLock()
	if len(s.commitHints) == 0 {
		s.stateMu.RUnlock()
		return nil
	}
	for _, group := range groups {
		hint, ok := s.commitHints[group]
		if !ok {
			continue
		}
		state, ok := s.engine.Summary(group)
		if !ok || state.NodeIncarnation != hint.incarnation || hint.readyID <= state.ReadyID || hint.readyID-state.ReadyID >= seglog.MaximumReadySpan {
			s.stateMu.RUnlock()
			return groupRefusal("flush commit hints", group, ErrInvalid,
				"hint incarnation %d ready %d against durable incarnation %d ready %d (summary %t)",
				hint.incarnation, hint.readyID, state.NodeIncarnation, state.ReadyID, ok)
		}
		hard[count] = hint.hard
		batches[count] = seglog.ReadyBatch{GroupID: group, NodeIncarnation: hint.incarnation, ReadyID: hint.readyID, ReadySpan: hint.readyID - state.ReadyID, ReadyDigest: hint.digest, Hard: &hard[count]}
		binary.LittleEndian.PutUint64(canonical[offset:], group)
		binary.LittleEndian.PutUint64(canonical[offset+8:], hint.incarnation)
		binary.LittleEndian.PutUint64(canonical[offset+16:], hint.readyID)
		copy(canonical[offset+24:], hint.digest[:])
		offset += 40
		count++
	}
	s.stateMu.RUnlock()
	if count == 0 {
		return nil
	}
	if err := s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return errors.Join(ErrPersistenceUnknown, err)
	}
	digest := sha256.Sum256(canonical[:offset])
	var id seglog.WaveID
	copy(id[:], digest[:16])
	wave := seglog.Wave{ID: id, Batches: batches[:count]}
	var err error
	if s.persistWaveTest != nil {
		err = s.persistWaveTest(wave)
	} else {
		err = s.engine.PersistWave(wave)
	}
	if err != nil {
		return s.classifyPersistWaveError("flush commit hints", wave, err)
	}
	if err = s.proveNamespace(); err != nil {
		s.poisonWithStateLock(err)
		return errors.Join(ErrPersistenceUnknown, err)
	}
	s.stateMu.Lock()
	for _, batch := range batches[:count] {
		delete(s.commitHints, batch.GroupID)
		s.publishCoordinatesLocked(batch.GroupID, nil, nil)
	}
	s.stateMu.Unlock()
	return nil
}

func (s *NodeStore) flushAllCommitHintsDecoupledLocked() error {
	for {
		var groups [MaxPersistGroupBatches]uint64
		count := 0
		s.stateMu.RLock()
		for group := range s.commitHints {
			groups[count] = group
			count++
			if count == len(groups) {
				break
			}
		}
		s.stateMu.RUnlock()
		if count == 0 {
			return nil
		}
		slices.Sort(groups[:count])
		if err := s.flushCommitHintsDecoupledLocked(groups[:count]); err != nil {
			return err
		}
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

func (s *NodeStore) bootstrap(bootstraps []NodeBootstrap) error {
	if !slices.IsSortedFunc(bootstraps, func(a, b NodeBootstrap) int { return cmp.Compare(a.Descriptor.LogKey, b.Descriptor.LogKey) }) {
		return ErrInvalid
	}
	batches := make([]seglog.ReadyBatch, len(bootstraps)+1)
	pinned := make([]groupCheckpointKey, 0, len(bootstraps))
	defer func() {
		for _, key := range pinned {
			s.unpinCheckpoint(key.group, key.id)
		}
	}()
	for i, b := range bootstraps {
		if err := validateSnapshotBase(b.Snapshot, b.Descriptor.MemberID); err != nil {
			return err
		}
		checkpoint, err := s.publishCheckpointPinnedKey(b.Descriptor.LogKey, b.Snapshot)
		if err != nil {
			return err
		}
		pinned = append(pinned, groupCheckpointKey{group: b.Descriptor.LogKey, id: checkpoint.ID})
		h := b.HardState
		if h == nil {
			h = &pb.HardState{}
			h.Term = uint64Pointer(checkpoint.Term)
			h.Commit = uint64Pointer(checkpoint.Index)
		}
		batches[i] = seglog.ReadyBatch{GroupID: b.Descriptor.LogKey, Checkpoint: &checkpoint, Hard: &seglog.HardState{Term: h.GetTerm(), Vote: h.GetVote(), Commit: h.GetCommit()}}
	}
	s.plainArena = s.plainArena[:0]
	descriptorEntries := make([]seglog.Entry, 0, len(bootstraps))
	for i := range bootstraps {
		start := len(s.plainArena)
		var err error
		s.plainArena, err = appendGroupDescriptor(s.plainArena, bootstraps[i].Descriptor)
		if err != nil {
			return err
		}
		descriptorEntries = append(descriptorEntries, seglog.Entry{Index: uint64(i + 1), Term: 1, DataOffset: uint64(start), DataBytes: uint64(len(s.plainArena) - start)})
	}
	descriptorHard := seglog.HardState{Term: 1, Commit: uint64(len(descriptorEntries))}
	batches[len(bootstraps)] = seglog.ReadyBatch{GroupID: nodeDescriptorGroup, Entries: descriptorEntries, Hard: &descriptorHard}
	id := bootstrapWaveID(batches)
	copy(s.waveBatches[:], batches)
	if err := s.packWaveExtents(id, len(batches)); err != nil {
		return err
	}
	return s.engine.PersistWave(seglog.Wave{ID: id, Batches: s.waveBatches[:len(batches)], Blob: s.cipherArena})
}

func (s *NodeStore) bindNamespace() error {
	directory, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	meta, err := os.Open(filepath.Join(s.dir, nodeMetaName))
	if err != nil {
		_ = directory.Close()
		return err
	}
	stat, err := meta.Stat()
	if err != nil {
		_ = meta.Close()
		_ = directory.Close()
		return err
	}
	s.pinnedDir, s.metaFile, s.metaSize = directory, meta, stat.Size()
	s.dirPathNUL, s.metaNameNUL = s.dir+"\x00", nodeMetaName+"\x00"
	return s.proveNamespace()
}

func (s *NodeStore) proveNamespace() error {
	if s.namespaceProofTest != nil {
		return s.namespaceProofTest()
	}
	return provePinnedNamedFile(s.pinnedDir, s.dirPathNUL, s.metaNameNUL, s.metaFile, s.metaSize)
}

func bootstrapWaveID(batches []seglog.ReadyBatch) seglog.WaveID {
	h := sha256.New()
	var word [8]byte
	for i := range batches {
		binary.LittleEndian.PutUint64(word[:], batches[i].GroupID)
		_, _ = h.Write(word[:])
		if batches[i].Checkpoint != nil {
			_, _ = h.Write(batches[i].Checkpoint.ID[:])
		} else {
			binary.LittleEndian.PutUint64(word[:], uint64(len(batches[i].Entries)))
			_, _ = h.Write(word[:])
		}
	}
	var id seglog.WaveID
	copy(id[:], h.Sum(nil))
	return id
}

func checkpointWaveID(group uint64, checkpoint seglog.Checkpoint) seglog.WaveID {
	var canonical [48]byte
	copy(canonical[:16], []byte("node-checkpoint\x00"))
	binary.LittleEndian.PutUint64(canonical[16:24], group)
	copy(canonical[24:40], checkpoint.ID[:])
	binary.LittleEndian.PutUint64(canonical[40:48], checkpoint.Index)
	digest := sha256.Sum256(canonical[:])
	var id seglog.WaveID
	copy(id[:], digest[:])
	return id
}

// Checkpoint ciphertext authenticates the group as well as the content. Equal
// application snapshots in different groups must not share a physical object.
func nodeCheckpointName(group uint64, id [16]byte) string {
	return fmt.Sprintf("%016x-%x.chk", group, id)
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
	if _, retired := s.retiredLogKeys[group]; retired {
		return GroupDescriptor{}, false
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
func (s *NodeStore) activeGroupLocked(op string, group uint64, superseded error) (GroupDescriptor, error) {
	descriptor, registered := s.descriptorForLogKey(group)
	if registered {
		position, found := slices.BinarySearchFunc(s.descriptorOrder, descriptor.GroupID, func(index uint32, target [16]byte) int {
			return bytes.Compare(s.descriptors[index].GroupID[:], target[:])
		})
		if found && s.descriptors[s.descriptorOrder[position]].LogKey == group {
			return descriptor, nil
		}
		return GroupDescriptor{}, groupRefusal(op, group, superseded, "log key was replaced")
	}
	if _, retired := s.retiredLogKeys[group]; retired {
		return GroupDescriptor{}, groupRefusal(op, group, superseded, "log key was retired")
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
	d, ok := descriptorForLogKeySnap(snap, v.group)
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
	if _, ok := descriptorForLogKeySnap(snap, v.group); !ok {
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

func (s *NodeStore) rebuildDescriptors(limit int) error {
	metadata, ok := s.engine.Metadata(nodeDescriptorGroup)
	if !ok || metadata.LastIndex > uint64(limit) || metadata.Hard.Term != 1 || metadata.Hard.Vote != 0 || metadata.Hard.Commit != metadata.LastIndex {
		return ErrCorrupt
	}
	// A prepared capacity node has a durable descriptor-group hard state but
	// no descriptors until its first enrollment. Accept only that exact genesis
	// state; an absent or partially truncated descriptor catalog is corruption.
	if metadata.LastIndex == 0 && metadata != (seglog.GroupMetadata{Hard: seglog.HardState{Term: 1}, FirstIndex: 1}) {
		return ErrCorrupt
	}
	descriptors := make([]GroupDescriptor, 0, limit)
	order := make([]uint32, 0, limit)
	first := uint64(1)
	if metadata.Checkpoint != (seglog.Checkpoint{}) {
		if metadata.Checkpoint.Index != metadata.TruncateIndex || metadata.Checkpoint.Term != 1 || metadata.TruncateTerm != 1 || metadata.FirstIndex != metadata.Checkpoint.Index+1 {
			return ErrCorrupt
		}
		var err error
		descriptors, err = s.readDescriptorCatalog(metadata.Checkpoint, limit)
		if err != nil {
			return err
		}
		for index := range descriptors {
			order = append(order, uint32(index))
		}
		first = metadata.Checkpoint.Index + 1
	} else if metadata.FirstIndex != 1 || metadata.TruncateIndex != 0 {
		return ErrCorrupt
	}
	for index := first; index <= metadata.LastIndex; index++ {
		location, _, compacted, found, err := s.engine.LookupExact(nodeDescriptorGroup, index)
		if err != nil || compacted || !found {
			return ErrCorrupt
		}
		entry, err := s.readEntry(nodeDescriptorGroup, location)
		if err != nil {
			return err
		}
		descriptor, err := decodeGroupDescriptor(entry.GetData())
		if err != nil || descriptor.LogKey != index {
			return ErrCorrupt
		}
		if descriptor.LogKey != uint64(len(descriptors))+1 {
			return ErrCorrupt
		}
		descriptors = append(descriptors, descriptor)
		order = append(order, uint32(len(descriptors)-1))
	}
	// Every replica keeps its immutable log. The latest authenticated
	// descriptor for each group is the only current lookup target.
	order = order[:0]
	var retiredLogKeys map[uint64]struct{}
	for index, descriptor := range descriptors {
		if isRetiredGroupDescriptor(descriptor) {
			retiredKey := retiredDescriptorLogKey(descriptor)
			position, found := slices.BinarySearchFunc(order, descriptor.GroupID, func(i uint32, group [16]byte) int {
				return bytes.Compare(descriptors[i].GroupID[:], group[:])
			})
			if !found || descriptors[order[position]].LogKey != retiredKey || descriptors[order[position]].StoreID != descriptor.StoreID {
				return ErrCorrupt
			}
			order = slices.Delete(order, position, position+1)
			if retiredLogKeys == nil {
				retiredLogKeys = make(map[uint64]struct{})
			}
			retiredLogKeys[retiredKey] = struct{}{}
			continue
		}
		position, found := slices.BinarySearchFunc(order, descriptor.GroupID, func(i uint32, group [16]byte) int {
			return bytes.Compare(descriptors[i].GroupID[:], group[:])
		})
		if found {
			if !replacementDescriptor(descriptors[order[position]], descriptor) {
				return ErrCorrupt
			}
			for _, prior := range descriptors[:index] {
				if isRetiredGroupDescriptor(prior) {
					continue
				}
				if prior.GroupID == descriptor.GroupID && (prior.MemberID == descriptor.MemberID || prior.StoreID == descriptor.StoreID) {
					return ErrCorrupt
				}
			}
		} else {
			order = append(order, 0)
			copy(order[position+1:], order[position:len(order)-1])
		}
		order[position] = uint32(index)
	}
	s.descriptors, s.descriptorOrder, s.retiredLogKeys, s.nextLogKey = descriptors, order, retiredLogKeys, uint64(len(descriptors))+1
	s.publishStateSnapshotLocked()
	return nil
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

func writeNodeMeta(dir string, identity NodeIdentity, key Key, logID [16]byte, bounds nodeStoreBounds, cryptoState fileCrypto) error {
	plain, err := marshalNodeIdentity(identity, bounds)
	if err != nil {
		return err
	}
	if len(key.ID) > math.MaxUint16 || len(key.Wrapped) > math.MaxUint16 {
		return ErrBounds
	}
	header := make([]byte, nodeMetaHeaderBytes+len(key.ID)+len(key.Wrapped))
	copy(header[:8], nodeMetaMagic[:])
	binary.LittleEndian.PutUint16(header[8:10], 1)
	binary.LittleEndian.PutUint16(header[10:12], uint16(len(key.ID)))
	binary.LittleEndian.PutUint16(header[12:14], uint16(len(key.Wrapped)))
	copy(header[16:32], logID[:])
	nonce := deriveNonce(cryptoState.nonceKey, "node-meta", 0)
	copy(header[32:44], nonce[:])
	copy(header[nodeMetaHeaderBytes:], key.ID)
	copy(header[nodeMetaHeaderBytes+len(key.ID):], key.Wrapped)
	ciphertext := cryptoState.aead.Seal(nil, nonce[:], plain, header)
	path := filepath.Join(dir, nodeMetaName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(header); err == nil {
		_, err = f.Write(ciphertext)
	}
	if err == nil {
		err = pageio.DataSync(f)
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(pageio.DataSync(directory), directory.Close())
}

func replacementDescriptor(previous, next GroupDescriptor) bool {
	if previous.MemberID == next.MemberID || previous.StoreID == next.StoreID {
		return false
	}
	next.LogKey, next.MemberID, next.StoreID = previous.LogKey, previous.MemberID, previous.StoreID
	return next == previous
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
