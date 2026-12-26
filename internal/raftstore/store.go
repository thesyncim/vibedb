package raftstore

import (
	"errors"
	"math"
	"os"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/storeio"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Store is one locked, preallocated Raft WAL. All values returned through the
// raft.Storage interface are detached from its mutable recovery image.
type Store struct {
	mu sync.RWMutex

	path           string
	logicalPath    string
	parentPath     string
	base           string
	logicalBase    string
	root           *os.Root
	directoryInfo  os.FileInfo
	file           *os.File
	fileInfo       os.FileInfo
	proofDirectory *os.File
	proofParentNUL string
	proofBaseNUL   string
	locked         bool

	options    normalizedOptions
	header     headerState
	current    currentState
	image      logImage
	generation generationRecovery
	family     *familyManifest

	poisoned             error
	poisonUnknown        bool
	closed               bool
	recoveredTornSlot    bool
	activationPending    bool
	syncCount            uint64
	begun                bool
	observedReadyID      uint64
	observedReadyDigest  [32]byte
	attemptedReady       retryKey
	attemptedReadyDigest [32]byte
	pending              *pendingMutation
	pendingState         pendingMutation
	groupEntriesScratch  []*pb.Entry
	unsynced             bool
	recordEncode         recordEncodeWorkspace
	recordArena          []byte
	payloadArena         []byte
	admission            readyAdmission
	// writing marks a Ready-group durable write in flight with mu released
	// (see settlePendingLocked). Readers keep serving the committed image;
	// every mutator waits in lockMutation until writeIdle closes.
	writing   bool
	writeIdle chan struct{}
	readSnap  atomic.Pointer[storeReadSnapshot]
}

// storeReadSnapshot is the immutable RCU view served to standalone (non-family)
// Store readers with zero lock acquisition and zero cache-line writes.
type storeReadSnapshot struct {
	closed                bool
	usableErr             error
	recoveredTornSlot     bool
	syncCount             uint64
	currentCommit         uint64
	recordSequence        uint64
	walEnd                int64
	liveBytes             int64
	first                 uint64
	last                  uint64
	baseTerm              uint64
	hardTerm              uint64
	hardVote              uint64
	hardCommit            uint64
	entries               []*pb.Entry // immutable capped CoW slice
	snapshot              *pb.Snapshot
	confState             *pb.ConfState
	snapshotIndex         uint64
	identity              Identity
	wrapped               []byte
	topologyRecoveryEpoch uint64
}

func (store *Store) publishReadSnapshotLocked() {
	if store == nil {
		return
	}
	if store.family != nil {
		// Family-attached stores can transition in generation_activate.go /
		// generation_adopt.go; keep those on store.mu.RLock().
		store.readSnap.Store(nil)
		return
	}
	var usableErr error
	if store.closed || store.file == nil {
		usableErr = ErrClosed
	} else if store.poisoned != nil {
		if store.poisonUnknown {
			usableErr = errors.Join(ErrPersistenceUnknown, store.poisoned)
		} else {
			usableErr = store.poisoned
		}
	} else if store.activationPending {
		usableErr = ErrGenerationActivationPending
	} else if store.pending != nil && !store.writing {
		usableErr = ErrPersistenceUnknown
	}
	entries := store.image.entries
	if len(entries) > 0 {
		entries = entries[:len(entries):len(entries)]
	}
	var snap *pb.Snapshot
	var conf *pb.ConfState
	var snapIdx uint64
	if store.header.snapshot != nil {
		snap = store.header.snapshot
		conf = snap.GetMetadata().GetConfState()
		snapIdx = snap.GetMetadata().GetIndex()
	}
	hardTerm, hardVote, hardCommit := store.image.hard.GetTerm(), store.image.hard.GetVote(), store.image.hard.GetCommit()
	currentCommit := store.current.hard.GetCommit()
	if prev := store.readSnap.Load(); prev != nil &&
		prev.closed == store.closed &&
		prev.usableErr == usableErr &&
		prev.recoveredTornSlot == store.recoveredTornSlot &&
		prev.syncCount == store.syncCount &&
		prev.currentCommit == currentCommit &&
		prev.recordSequence == store.current.recordSequence &&
		prev.walEnd == store.current.walEnd &&
		prev.liveBytes == store.image.liveBytes &&
		prev.first == store.image.first &&
		prev.last == store.image.last &&
		prev.baseTerm == store.image.baseTerm &&
		prev.hardTerm == hardTerm &&
		prev.hardVote == hardVote &&
		prev.hardCommit == hardCommit &&
		len(prev.entries) == len(entries) {
		return
	}
	store.readSnap.Store(&storeReadSnapshot{
		closed:                store.closed,
		usableErr:             usableErr,
		recoveredTornSlot:     store.recoveredTornSlot,
		syncCount:             store.syncCount,
		currentCommit:         currentCommit,
		recordSequence:        store.current.recordSequence,
		walEnd:                store.current.walEnd,
		liveBytes:             store.image.liveBytes,
		first:                 store.image.first,
		last:                  store.image.last,
		baseTerm:              store.image.baseTerm,
		hardTerm:              hardTerm,
		hardVote:              hardVote,
		hardCommit:            hardCommit,
		entries:               entries,
		snapshot:              snap,
		confState:             conf,
		snapshotIndex:         snapIdx,
		identity:              store.header.identity,
		wrapped:               store.header.wrapped,
		topologyRecoveryEpoch: store.header.topologyRecoveryEpoch,
	})
}

// lockMutation acquires the store for a state transition. It waits out a
// Ready-group durable write that runs with the lock released, so the write's
// file, arenas, and pending mutation are never touched concurrently.
func (store *Store) lockMutation() {
	store.mu.Lock()
	for store.writing {
		idle := store.writeIdle
		store.mu.Unlock()
		<-idle
		store.mu.Lock()
	}
}

type pendingKind uint8

const (
	pendingBegin pendingKind = iota + 1
	pendingPersist
	pendingPersistGroup
)

// MaxPersistGroupBatches bounds one append-lane durability group. The caller
// may submit fewer; the fixed bound keeps retry state independent of load.
const MaxPersistGroupBatches = 16

type pendingMutation struct {
	kind             pendingKind
	key              retryKey
	semanticDigest   [32]byte
	currentAttempted bool
	currentBytes     []byte
	currentOffset    int64
	next             currentState
	delta            imageDelta
	groupCount       int
	groupKeys        [MaxPersistGroupBatches]retryKey
	groupDigests     [MaxPersistGroupBatches][32]byte
	groupDeltas      [MaxPersistGroupBatches]imageDelta
	groupRecords     [MaxPersistGroupBatches][]byte
	groupPublish     [MaxPersistGroupBatches]bool
	groupRecordBytes []byte
	groupRecordStart int64
	mustSync         bool
}

var _ raftmodel.StableStore = (*Store)(nil)

func (store *Store) checkBaseLocked() error {
	if store == nil || store.closed || store.file == nil {
		return ErrClosed
	}
	if store.poisoned != nil {
		if store.poisonUnknown {
			return errors.Join(ErrPersistenceUnknown, store.poisoned)
		}
		return store.poisoned
	}
	if store.family != nil && store.family.recoveredTorn {
		return ErrGenerationFamilyQuarantined
	}
	if store.activationPending {
		return ErrGenerationActivationPending
	}
	return nil
}

func (store *Store) checkLocked() error {
	if err := store.checkBaseLocked(); err != nil {
		return err
	}
	// An in-flight Ready-group write is not outcome-unknown yet: until it
	// returns, readers observe the last committed image and cut.
	if store.pending != nil && !store.writing {
		return ErrPersistenceUnknown
	}
	return nil
}

// BeginIncarnation durably mints the never-reused process-lifetime identity to
// pass to raftmodel.NewNode. A caller must not invent incarnation values.
func (store *Store) BeginIncarnation() (uint64, error) {
	store.lockMutation()
	defer store.mu.Unlock()
	defer store.publishReadSnapshotLocked()
	defer store.publishAdmissionLocked()
	if err := store.checkBaseLocked(); err != nil {
		return 0, err
	}
	if store.pending != nil {
		if store.pending.kind != pendingBegin {
			return 0, ErrPersistenceUnknown
		}
		if err := store.settlePendingLocked(); err != nil {
			return 0, err
		}
		return store.current.currentIncarnation, nil
	}
	if store.begun {
		return 0, persistenceError("begin incarnation", false, ErrInvalid)
	}
	if store.current.currentIncarnation == math.MaxUint64 || store.current.generation == math.MaxUint64 {
		return 0, persistenceError("begin incarnation", false, ErrBounds)
	}
	if err := store.proveCurrentNamespace(); err != nil {
		store.poisonNamespace(err, false)
		return 0, persistenceError("prove WAL before incarnation", false, err)
	}
	if store.image.tornTailBytes > 0 {
		if err := store.clearTornReady(); err != nil {
			return 0, persistenceError("clear incomplete Ready", false, err)
		}
	}
	next := store.current
	next.generation++
	next.activeSlot = 1 - store.current.activeSlot
	next.currentIncarnation++
	next.retryPresent = false
	next.retry = retryKey{}
	next.retryDigest = [32]byte{}
	data, _, err := marshalCurrentSlot(next, next.activeSlot, store.header)
	if err != nil {
		return 0, persistenceError("encode incarnation slot", false, err)
	}
	store.pending = &pendingMutation{kind: pendingBegin, currentBytes: data, currentOffset: int64(StaticHeaderBytes + next.activeSlot*CurrentSlotBytes), next: next}
	if err := store.settlePendingLocked(); err != nil {
		return 0, err
	}
	return store.current.currentIncarnation, nil
}

// A shorter replacement must not leave ciphertext that looks like a
// successor. Clear the body before the prefix so another crash during repair
// leaves either the original incomplete record or a clean tail. This path
// runs under the writer lock only after replay ruled out an interior hole.
func (store *Store) clearTornReady() error {
	ops := store.options.ops
	start := store.current.walEnd
	zeros := make([]byte, min(store.image.tornTailBytes, 64<<10))
	for pos := recordPrefixBytes; pos < store.image.tornTailBytes; {
		n := min(len(zeros), store.image.tornTailBytes-pos)
		if err := writeExactAt(ops, store.file, zeros[:n], start+int64(pos)); err != nil {
			return err
		}
		pos += n
	}
	if err := ops.sync(store.file); err != nil {
		return err
	}
	if err := writeExactAt(ops, store.file, zeros[:recordPrefixBytes], start); err != nil {
		return err
	}
	if err := ops.sync(store.file); err != nil {
		return err
	}
	store.image.tornTailBytes = 0
	return nil
}

// CurrentIncarnation reports the last durably selected incarnation. Normal
// process startup must call BeginIncarnation rather than reuse this value; it is
// exposed as diagnostic recovery evidence. After Open resolves the selected
// image, BeginIncarnation must mint a fresh value before constructing a Node.
func (store *Store) CurrentIncarnation() uint64 {
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store == nil || store.closed {
		return 0
	}
	return store.current.currentIncarnation
}

// ResumePristineIncarnation reclaims an already minted incarnation only while
// the authenticated WAL proves that incarnation never persisted a Ready or
// changed the immutable snapshot-base image. This narrow activation-retry seam
// is safe because no Raft output can be emitted before its Ready is persisted.
// Ordinary process restart must use BeginIncarnation and may never call this.
func (store *Store) ResumePristineIncarnation(expected uint64) error {
	store.lockMutation()
	defer store.mu.Unlock()
	defer store.publishReadSnapshotLocked()
	defer store.publishAdmissionLocked()
	if err := store.checkBaseLocked(); err != nil {
		return err
	}
	base := bootstrapImage(store.header.snapshot)
	if expected == 0 || expected == math.MaxUint64 || store.begun || store.pending != nil ||
		store.generation.present || store.recoveredTornSlot ||
		store.current.currentIncarnation != expected ||
		store.current.generation != expected+1 ||
		store.current.recordSequence != 1 || store.current.retryPresent ||
		store.current.retry != (retryKey{}) || store.current.retryDigest != ([32]byte{}) ||
		store.current.first != store.header.reference.index+1 ||
		store.current.last != store.header.reference.index ||
		len(store.image.entries) != 0 || store.image.liveBytes != 0 ||
		!proto.Equal(store.current.hard, base.hard) || !proto.Equal(store.image.hard, base.hard) {
		return persistenceError("resume pristine incarnation", false, ErrInvalid)
	}
	store.begun = true
	store.observedReadyID = 0
	store.observedReadyDigest = [32]byte{}
	store.attemptedReady = retryKey{}
	store.attemptedReadyDigest = [32]byte{}
	return nil
}

// Close releases the writer lease. A poisoned handle may always be closed and
// then reopened to resolve its selected current slot.
func (store *Store) Close() error {
	if store == nil {
		return nil
	}
	store.lockMutation()
	defer store.mu.Unlock()
	defer store.publishReadSnapshotLocked()
	defer store.publishAdmissionLocked()
	if store.closed {
		return nil
	}
	var flushErr error
	if store.file != nil && store.unsynced && store.pending == nil && store.poisoned == nil {
		if err := store.proveCurrentNamespace(); err != nil {
			flushErr = persistenceError("prove WAL before close sync", false, err)
		} else if err := recordDurabilityBarrier(store.options.ops, store.file); err != nil {
			flushErr = persistenceError("sync Ready tail on close", true, err)
		} else {
			store.syncCount++
			store.unsynced = false
		}
	}
	store.closed = true
	var unlockErr error
	if store.locked {
		unlockErr = storeio.UnlockWriter(store.file)
		store.locked = false
	}
	var closeErr error
	if store.file != nil {
		closeErr = store.file.Close()
		store.file = nil
	}
	var proofDirectoryErr error
	if store.proofDirectory != nil {
		proofDirectoryErr = store.proofDirectory.Close()
		store.proofDirectory = nil
	}
	familyErr := store.family.close()
	store.family = nil
	var rootErr error
	if store.root != nil {
		rootErr = store.root.Close()
		store.root = nil
	}
	return errors.Join(flushErr, unlockErr, closeErr, proofDirectoryErr, familyErr, rootErr)
}
