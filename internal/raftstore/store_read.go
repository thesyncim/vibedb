package raftstore

import (
	"bytes"
	"math"
	"strings"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Metrics is a detached fixed-width view of live WAL retention and durable
// synchronization work. It exposes no path or mutable storage authority.
type Metrics struct {
	LiveBytes uint64
	Entries   uint64
	Syncs     uint64
}

func (store *Store) Metrics() Metrics {
	if store == nil {
		return Metrics{}
	}
	if snap := store.readSnap.Load(); snap != nil {
		if snap.closed {
			return Metrics{}
		}
		live := snap.liveBytes
		if live < 0 {
			live = 0
		}
		return Metrics{LiveBytes: uint64(live), Entries: uint64(len(snap.entries)), Syncs: snap.syncCount}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return Metrics{}
	}
	entries := uint64(len(store.image.entries))
	live := store.image.liveBytes
	if live < 0 {
		live = 0
	}
	return Metrics{LiveBytes: uint64(live), Entries: entries, Syncs: store.syncCount}
}

// CapacityProfile returns the authenticated static-base and sealed live-entry
// bound used by higher-level admission proofs. It neither reserves WAL space
// nor predicts whether ReserveReady will succeed for the next input.
func (store *Store) CapacityProfile() (CapacityProfile, error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return CapacityProfile{}, snap.usableErr
			}
			return CapacityProfile{
				Format:       CapacityFormatImmutableBase,
				LogBaseIndex: snap.snapshotIndex,
				MaxEntries:   store.options.maxEntries,
			}, nil
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return CapacityProfile{}, err
	}
	return CapacityProfile{
		Format:       CapacityFormatImmutableBase,
		LogBaseIndex: store.header.snapshot.GetMetadata().GetIndex(),
		MaxEntries:   store.options.maxEntries,
	}, nil
}

// ReserveReady checks proposal or inbound-append admission headroom for one
// worst-case durable Ready. Drivers must still capture and drain already
// available Ready work; empty Ready batches remain zero-write/zero-sync even
// when full (they still perform read-only namespace fencing).
func (store *Store) ReserveReady() error {
	_, err := store.ReserveReadyCount(1)
	return err
}

// ReserveReadyCount returns a conservative number of future worst-case Ready
// records that fit the current immutable generation, up to limit. It performs
// no mutation. A pipelined owner uses the returned count as local admission
// credits so it does not contend on Store.mu with every in-flight fdatasync.
// Consuming each credit at most once preserves every physical, logical-entry,
// live-byte, and record-count bound even when actual Ready records are smaller.
func reserveReadyCount(
	options normalizedOptions,
	recordSequence uint64,
	walEnd, liveBytes int64,
	entryCount, limit int,
) (int, error) {
	requiredLiveBytes := int64(MinimumReadyLiveBytes)
	if options.maxLiveBytes < requiredLiveBytes {
		requiredLiveBytes = options.maxLiveBytes
	}
	requiredEntries := uint64(MaxReadyEntries)
	if options.maxEntries < requiredEntries {
		requiredEntries = options.maxEntries
	}
	var availableRecords uint64
	if options.maxRecords > recordSequence {
		availableRecords = options.maxRecords - recordSequence
	}
	var availableBytes uint64
	if remaining := options.maxFileBytes - walEnd; remaining > 0 {
		availableBytes = uint64(remaining) / uint64(options.maxRecordBytes)
	}
	var availableLive uint64
	if liveBytes >= 0 && liveBytes <= options.maxLiveBytes && requiredLiveBytes > 0 {
		availableLive = uint64(options.maxLiveBytes-liveBytes) / uint64(requiredLiveBytes)
	}
	var availableEntries uint64
	if options.maxEntries > uint64(entryCount) && requiredEntries > 0 {
		availableEntries = (options.maxEntries - uint64(entryCount)) / requiredEntries
	}
	count := min(uint64(limit), availableRecords, availableBytes, availableLive, availableEntries)
	if count == 0 {
		return 0, ErrFull
	}
	return int(count), nil
}

func (store *Store) ReserveReadyCount(limit int) (int, error) {
	if limit <= 0 {
		return 0, ErrInvalid
	}
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return 0, snap.usableErr
			}
			return reserveReadyCount(store.options, snap.recordSequence, snap.walEnd, snap.liveBytes, len(snap.entries), limit)
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return 0, err
	}
	return reserveReadyCount(store.options, store.current.recordSequence, store.current.walEnd, store.image.liveBytes, len(store.image.entries), limit)
}

// RemainingBytes reports the unused portion of the fixed physical allocation.
func (store *Store) RemainingBytes() int64 {
	if store == nil {
		return 0
	}
	if snap := store.readSnap.Load(); snap != nil {
		if snap.closed {
			return 0
		}
		return store.options.maxFileBytes - snap.walEnd
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return 0
	}
	return store.options.maxFileBytes - store.current.walEnd
}

// Both storage implementations return a detached configuration alongside
// the caller-owned HardState.
func initialState(hard *pb.HardState, conf *pb.ConfState) (*pb.HardState, *pb.ConfState, error) {
	detached := raftmodel.CloneConfState(conf)
	normalizeStoredConfState(detached)
	return hard, detached, nil
}

// InitialState implements raft.Storage.
func (store *Store) InitialState() (*pb.HardState, *pb.ConfState, error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return nil, nil, snap.usableErr
			}
			return initialState(newHardState(snap.hardTerm, snap.hardVote, snap.hardCommit), snap.confState)
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return nil, nil, err
	}
	return initialState(cloneHardState(store.image.hard), store.header.snapshot.GetMetadata().GetConfState())
}

// DurableCommit returns the exact persisted HardState commit index without
// cloning protobuf state. It is safe for bounded control-plane qualification.
func (store *Store) DurableCommit() (uint64, error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return 0, snap.usableErr
			}
			return snap.currentCommit, nil
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return 0, err
	}
	return store.current.hard.GetCommit(), nil
}

// LogBounds returns the Raft-visible last index and commit under one lock,
// without cloning protobuf state. Like InitialState, commit includes live
// commit-only knowledge; use DurableCommit for the persisted commit floor.
func (store *Store) LogBounds() (last, commit uint64, err error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return 0, 0, snap.usableErr
			}
			return snap.last, snap.hardCommit, nil
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return 0, 0, err
	}
	return store.image.last, store.image.hard.GetCommit(), nil
}

// Entries implements raft.Storage and returns an immutable borrowed pointer
// slice, matching raft.MemoryStorage. Entry objects and their Data must not be
// mutated. A full-slice expression prevents append from modifying the
// Store-owned pointer vector; conflicting suffix publication uses copy-on-write
// so a reader may safely retain the returned slice.
func selectStoreEntries(first, last uint64, entries []*pb.Entry, lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	if first == 0 || lo < first {
		return nil, raft.ErrCompacted
	}
	if hi < lo || hi-1 > last {
		return nil, raft.ErrUnavailable
	}
	if lo == hi {
		return nil, nil
	}
	start, end := lo-first, hi-first
	if end > uint64(len(entries)) {
		return nil, raft.ErrUnavailable
	}
	selected := entries[int(start):int(end)]
	if maxSize == math.MaxUint64 {
		return selected[:len(selected):len(selected)], nil
	}
	limit := 1
	size := uint64(proto.Size(selected[0]))
	for limit < len(selected) {
		next := uint64(proto.Size(selected[limit]))
		if size > math.MaxUint64-next || size+next > maxSize {
			break
		}
		size += next
		limit++
	}
	return selected[:limit:limit], nil
}

func (store *Store) Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return nil, snap.usableErr
			}
			return selectStoreEntries(snap.first, snap.last, snap.entries, lo, hi, maxSize)
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return nil, err
	}
	return selectStoreEntries(store.image.first, store.image.last, store.image.entries, lo, hi, maxSize)
}

func selectStoreTerm(first, last, baseTerm uint64, entries []*pb.Entry, index uint64) (uint64, error) {
	if first == 0 {
		return 0, raft.ErrCompacted
	}
	base := first - 1
	if index == base {
		return baseTerm, nil
	}
	if index < base {
		return 0, raft.ErrCompacted
	}
	if index > last {
		return 0, raft.ErrUnavailable
	}
	offset := index - first
	if offset >= uint64(len(entries)) {
		return 0, raft.ErrUnavailable
	}
	return entries[offset].GetTerm(), nil
}

// Term implements raft.Storage.
func (store *Store) Term(index uint64) (uint64, error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return 0, snap.usableErr
			}
			return selectStoreTerm(snap.first, snap.last, snap.baseTerm, snap.entries, index)
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return 0, err
	}
	return selectStoreTerm(store.image.first, store.image.last, store.image.baseTerm, store.image.entries, index)
}

// LastIndex implements raft.Storage.
func (store *Store) LastIndex() (uint64, error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return 0, snap.usableErr
			}
			return snap.last, nil
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return 0, err
	}
	return store.image.last, nil
}

// FrozenLogView returns the current Raft-visible stable log as an immutable
// view for raftmodel.Node.FreezeStorage. The entry vector is the store's
// published copy-on-write vector capped at its length, so later appends and
// generation adoption never mutate what the view holds.
func (store *Store) FrozenLogView() (raftmodel.FrozenLog, error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return raftmodel.FrozenLog{}, snap.usableErr
			}
			return raftmodel.FrozenLog{
				First: snap.first, Last: snap.last, BaseTerm: snap.baseTerm,
				Entries: snap.entries,
			}, nil
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return raftmodel.FrozenLog{}, err
	}
	entries := store.image.entries
	return raftmodel.FrozenLog{
		First: store.image.first, Last: store.image.last, BaseTerm: store.image.baseTerm,
		Entries: entries[:len(entries):len(entries)],
	}, nil
}

// FirstIndex implements raft.Storage.
func (store *Store) FirstIndex() (uint64, error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return 0, snap.usableErr
			}
			return snap.first, nil
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return 0, err
	}
	return store.image.first, nil
}

// Snapshot implements raft.Storage and returns the detached immutable base
// sealed into this WAL generation.
func (store *Store) Snapshot() (*pb.Snapshot, error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return nil, snap.usableErr
			}
			return cloneSnapshot(snap.snapshot), nil
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return nil, err
	}
	return cloneSnapshot(store.header.snapshot), nil
}

// SnapshotIndex returns the base index of the sealed immutable snapshot without
// cloning its payload.
func (store *Store) SnapshotIndex() (uint64, error) {
	if store != nil {
		if snap := store.readSnap.Load(); snap != nil {
			if snap.usableErr != nil {
				return 0, snap.usableErr
			}
			return snap.snapshotIndex, nil
		}
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return 0, err
	}
	return store.header.snapshot.GetMetadata().GetIndex(), nil
}

// Identity returns a detached copy of the sealed immutable identity.
func (store *Store) Identity() Identity {
	if store == nil {
		return Identity{}
	}
	if snap := store.readSnap.Load(); snap != nil {
		result := snap.identity
		result.Distribution = strings.Clone(result.Distribution)
		result.Shard = strings.Clone(result.Shard)
		return result
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	result := store.header.identity
	result.Distribution = strings.Clone(result.Distribution)
	result.Shard = strings.Clone(result.Shard)
	return result
}

// WrappedKeyMetadata returns detached opaque provider metadata.
func (store *Store) WrappedKeyMetadata() []byte {
	if store == nil {
		return nil
	}
	if snap := store.readSnap.Load(); snap != nil {
		return append([]byte(nil), snap.wrapped...)
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return append([]byte(nil), store.header.wrapped...)
}

// AuthenticatedWrappedKeyMetadata returns the retained provider metadata only
// when key opens this exact live WAL. This is the same constant-time key proof
// used by generation rollover. A child WAL can reuse an existing provider key
// without inventing wrapped metadata or retaining another plaintext key copy.
func (store *Store) AuthenticatedWrappedKeyMetadata(key Key) ([]byte, error) {
	if store == nil {
		return nil, ErrClosed
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if err := store.checkLocked(); err != nil {
		return nil, err
	}
	if err := validateGenerationKey(key, store.header); err != nil {
		return nil, err
	}
	return bytes.Clone(store.header.wrapped), nil
}

func (store *Store) TopologyRecoveryEpoch() uint64 {
	if store == nil {
		return 0
	}
	if snap := store.readSnap.Load(); snap != nil {
		return snap.topologyRecoveryEpoch
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.header.topologyRecoveryEpoch
}

// RecoveredTornCurrentSlot reports that Open selected one authenticated slot
// while the other was checksum-invalid or unexpectedly all zero. This format cannot
// distinguish a local in-flight tear from post-ack media damage; callers must
// emit high-severity telemetry and quarantine the member before serving or
// topology rejoin.
func (store *Store) RecoveredTornCurrentSlot() bool {
	if store == nil {
		return false
	}
	if snap := store.readSnap.Load(); snap != nil {
		return snap.recoveredTornSlot
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.recoveredTornSlot
}

func (store *Store) SyncCount() uint64 {
	if store == nil {
		return 0
	}
	if snap := store.readSnap.Load(); snap != nil {
		return snap.syncCount
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.syncCount
}
