package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// DefaultInteractiveTxnLease is the lease of an interactive transaction
// record. The owner renews it from its own staging traffic once a third of
// the lease has passed; another gateway may push-abort a record whose lease
// expired at the anchor leader's clock.
const DefaultInteractiveTxnLease = 5 * time.Second

const replicatedDecisionShards = 64

// ReplicatedDecisionStore is the distributedtxn.DecisionStore of an RF3
// gateway. A multi-group interactive transaction's decision lives in the
// replicated interactive record in its anchor group (the lowest participant
// group), not on the gateway: when the gateway is lost, any other gateway
// finds the record when one of its intents blocks a read or write, pushes it
// to abort after its lease expires or rolls its decision forward, and
// releases its targets (RecoverInteractiveRecords, run inline).
//
// The store keeps only the transactions this gateway is running. It does
// not enumerate decisions, so InteractiveCoordinator.Recover is a no-op; a
// starting gateway runs one paged recovery pass itself.
type ReplicatedDecisionStore struct {
	participants *ReplicatedShardParticipantStore
	lease        time.Duration
	shards       [replicatedDecisionShards]replicatedDecisionShard
}

type replicatedDecisionShard struct {
	mu      sync.Mutex
	entries map[distributedtxn.ID]*replicatedDecisionEntry
}

// replicatedDecisionEntry is one transaction's record as this gateway last
// saw it. mu serializes the record commands of the transaction, so the
// tracked revision is exact.
type replicatedDecisionEntry struct {
	mu           sync.Mutex
	txnID        uint64
	id           distributedtxn.ID
	anchor       uint64
	revision     uint64
	participants []uint64
	status       distributedtxn.TxnDecisionStatus
	commitTS     hlc.Timestamp
	// renewedAt is the wall time (ns) of the last begin or renewal.
	renewedAt atomic.Int64
	// beginWall is the record's begin: the creation begin every creating
	// command of the transaction carries. It starts at the provisional
	// commit timestamp and rises only by a heartbeat that raised the
	// record's begin (raiseBegin).
	beginWall atomic.Int64
	// orphaned marks a transaction whose decision this gateway could not
	// confirm: it stops renewing the lease, so the record is pushed and
	// settled by the recovery scan like a lost gateway's.
	orphaned bool
}

// ReplicatedDecisionStoreOptions configures a ReplicatedDecisionStore.
type ReplicatedDecisionStoreOptions struct {
	Participants *ReplicatedShardParticipantStore
	// Lease is the interactive record lease; zero uses
	// DefaultInteractiveTxnLease.
	Lease time.Duration
}

// NewReplicatedDecisionStore returns a decision store over the participant
// store's anchor groups and publishes its anchors to the participant store,
// so staged targets name the anchor as their coordinator.
func NewReplicatedDecisionStore(opts ReplicatedDecisionStoreOptions) (*ReplicatedDecisionStore, error) {
	if opts.Participants == nil || opts.Lease < 0 {
		return nil, distributedtxn.ErrInvalidConfig
	}
	store := &ReplicatedDecisionStore{
		participants: opts.Participants,
		lease:        cmpOrDuration(opts.Lease, DefaultInteractiveTxnLease),
	}
	for i := range store.shards {
		store.shards[i].entries = make(map[distributedtxn.ID]*replicatedDecisionEntry)
	}
	opts.Participants.setTxnRecords(store)
	return store, nil
}

func cmpOrDuration(value, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}
	return fallback
}

// Lease reports the interactive record lease.
func (s *ReplicatedDecisionStore) Lease() time.Duration { return s.lease }

func (s *ReplicatedDecisionStore) shard(id distributedtxn.ID) *replicatedDecisionShard {
	return &s.shards[id[0]%replicatedDecisionShards]
}

func (s *ReplicatedDecisionStore) entry(id distributedtxn.ID) *replicatedDecisionEntry {
	shard := s.shard(id)
	shard.mu.Lock()
	entry := shard.entries[id]
	shard.mu.Unlock()
	return entry
}

func (s *ReplicatedDecisionStore) forget(id distributedtxn.ID) {
	shard := s.shard(id)
	shard.mu.Lock()
	delete(shard.entries, id)
	shard.mu.Unlock()
}

// anchorFor reports the anchor group of a transaction this gateway runs.
func (s *ReplicatedDecisionStore) anchorFor(id distributedtxn.ID) (uint64, bool) {
	if entry := s.entry(id); entry != nil {
		return entry.anchor, true
	}
	return 0, false
}

// ownsLive reports whether this gateway is still running the staging
// transaction id and renewing its lease.
func (s *ReplicatedDecisionStore) ownsLive(id distributedtxn.ID) bool {
	entry := s.entry(id)
	if entry == nil {
		return false
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.status == distributedtxn.TxnDecisionPending && !entry.orphaned
}

// PutDecision begins the record (Pending) or decides it (Committed or
// Aborted) by compare-and-set on its revision. ErrDecisionConflict reports
// a record already decided the other way, such as by a push.
func (s *ReplicatedDecisionStore) PutDecision(ctx context.Context, rec distributedtxn.DecisionRecord) error {
	id := s.participants.deriveTxnID(rec.TxnID)
	switch rec.Status {
	case distributedtxn.TxnDecisionPending:
		return s.begin(ctx, id, rec)
	case distributedtxn.TxnDecisionCommitted, distributedtxn.TxnDecisionAborted:
	default:
		return fmt.Errorf("%w: decision status %d", distributedtxn.ErrInvalidConfig, rec.Status)
	}
	entry := s.entry(id)
	if entry == nil {
		return fmt.Errorf("%w: no interactive record for transaction %d", ErrReplicatedTransaction, rec.TxnID)
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.status != distributedtxn.TxnDecisionPending {
		if entry.status == rec.Status && (rec.Status == distributedtxn.TxnDecisionAborted || entry.commitTS == rec.CommitTS) {
			return nil
		}
		return distributedtxn.ErrDecisionConflict
	}
	commit := rec.Status == distributedtxn.TxnDecisionCommitted
	revision, err := s.participants.decideTxnRecord(ctx, entry.anchor, id, entry.revision,
		len(entry.participants), commit, rec.CommitTS)
	switch {
	case err == nil:
		entry.revision, entry.status, entry.commitTS, entry.orphaned = revision, rec.Status, rec.CommitTS, false
		return nil
	case errors.Is(err, distributedtxn.ErrDecisionConflict):
		// Decided the other way first; GetDecision reads which.
		entry.revision, entry.orphaned = revision, true
		return err
	default:
		entry.orphaned = true
		return err
	}
}

func (s *ReplicatedDecisionStore) begin(ctx context.Context, id distributedtxn.ID, rec distributedtxn.DecisionRecord) error {
	if len(rec.Participants) == 0 || !slices.IsSorted(rec.Participants) {
		return fmt.Errorf("%w: interactive participants must be sorted and nonempty", distributedtxn.ErrInvalidConfig)
	}
	shard := s.shard(id)
	shard.mu.Lock()
	if existing := shard.entries[id]; existing != nil {
		shard.mu.Unlock()
		if slices.Equal(existing.participants, rec.Participants) {
			return nil
		}
		return distributedtxn.ErrDecisionConflict
	}
	entry := &replicatedDecisionEntry{
		txnID: rec.TxnID, id: id, anchor: rec.Participants[0],
		participants: slices.Clone(rec.Participants),
		status:       distributedtxn.TxnDecisionPending,
	}
	// Hold the entry while the record is begun so no command races it.
	entry.mu.Lock()
	shard.entries[id] = entry
	shard.mu.Unlock()
	// The record's begin wall is the provisional commit timestamp: never
	// below the transaction's read timestamp, which every participant
	// stages with after this record exists.
	beginWall := rec.CommitTS.WallTime
	if beginWall <= 0 {
		beginWall = s.participants.nowNano()
	}
	revision, err := s.participants.beginTxnRecord(ctx, entry.anchor, id, entry.participants, s.lease, beginWall)
	if err != nil {
		entry.mu.Unlock()
		s.forget(id)
		return err
	}
	entry.revision = revision
	entry.beginWall.Store(beginWall)
	entry.renewedAt.Store(time.Now().UnixNano())
	entry.mu.Unlock()
	return nil
}

// beginWallFor returns the creation begin of transaction id when this
// gateway holds its staging record.
func (s *ReplicatedDecisionStore) beginWallFor(id distributedtxn.ID) (int64, bool) {
	entry := s.entry(id)
	if entry == nil {
		return 0, false
	}
	begin := entry.beginWall.Load()
	return begin, begin > 0
}

// raiseBegin moves transaction id's creation begin to at least floor, a
// reclaim floor that refused one of its creations, and returns the begin to
// stage with. It raises the record's begin with a heartbeat first, so the
// raise holds only while the record is staging: a pushed or decided record
// returns errTxnRecordDecided and the transaction aborts. Recovery fences
// with the begin it reads once the record is decided, which is at least
// every begin a creation of the transaction ever carried.
//
// The refused creation wrote nothing, and while the record is staging no
// fence can exist for the transaction, so the creation was never applied:
// reissuing it with the raised begin is safe even after an ambiguous
// attempt. The old command can never apply, since its begin stays below the
// floor, which only rises.
func (s *ReplicatedDecisionStore) raiseBegin(ctx context.Context, id distributedtxn.ID, floor, now int64) (int64, error) {
	entry := s.entry(id)
	if entry == nil {
		return 0, errTxnRecordDecided
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.status != distributedtxn.TxnDecisionPending || entry.orphaned || entry.revision == 0 {
		return 0, errTxnRecordDecided
	}
	if begin := entry.beginWall.Load(); begin >= floor {
		// A concurrent stage already raised it past this floor.
		return begin, nil
	}
	begin := max(now, floor)
	revision, err := s.participants.raiseTxnRecordBegin(ctx, entry.anchor, entry.id,
		entry.revision, len(entry.participants), begin)
	if err != nil {
		if errors.Is(err, errTxnRecordDecided) {
			entry.orphaned = true
		}
		return 0, err
	}
	entry.revision = revision
	entry.beginWall.Store(begin)
	entry.renewedAt.Store(time.Now().UnixNano())
	return begin, nil
}

// GetDecision reports a running transaction's decision. A live staging
// transaction answers from local state; any other reads its record.
func (s *ReplicatedDecisionStore) GetDecision(ctx context.Context, txnID uint64) (distributedtxn.DecisionRecord, bool, error) {
	id := s.participants.deriveTxnID(txnID)
	entry := s.entry(id)
	if entry == nil {
		return distributedtxn.DecisionRecord{}, false, nil
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.status == distributedtxn.TxnDecisionPending && entry.orphaned {
		state, err := s.participants.lookupTxnRecord(ctx, entry.anchor, id, len(entry.participants), nil)
		if err != nil {
			return distributedtxn.DecisionRecord{}, false, err
		}
		switch {
		case !state.Found:
			return distributedtxn.DecisionRecord{}, false, nil
		case state.Status == txnRecordPending:
			entry.revision = state.Revision
		case state.Status == txnRecordCommitted || (state.Status == txnRecordRetired && state.Committed):
			entry.status, entry.commitTS, entry.revision = distributedtxn.TxnDecisionCommitted, state.CommitTS, state.Revision
		default:
			entry.status, entry.revision = distributedtxn.TxnDecisionAborted, state.Revision
		}
	}
	return distributedtxn.DecisionRecord{
		TxnID: txnID, Status: entry.status, CommitTS: entry.commitTS,
		SharedClock:  entry.status == distributedtxn.TxnDecisionCommitted,
		Participants: entry.participants,
	}, true, nil
}

// MarkDecisionResolved retires the record once every participant target
// is released, and forgets the transaction.
func (s *ReplicatedDecisionStore) MarkDecisionResolved(ctx context.Context, txnID uint64) error {
	id := s.participants.deriveTxnID(txnID)
	entry := s.entry(id)
	if entry == nil {
		return nil
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.status == distributedtxn.TxnDecisionPending {
		return fmt.Errorf("%w: transaction %d is not decided", ErrReplicatedTransaction, txnID)
	}
	if err := s.participants.retireTxnRecord(ctx, entry.anchor, id, entry.revision,
		len(entry.participants), entry.status == distributedtxn.TxnDecisionCommitted); err != nil {
		return err
	}
	s.forget(id)
	// The anchor was just touched: settle what lost gateways left there.
	s.participants.settleOnAnchorTouch(ctx, entry.anchor)
	return nil
}

// ListUnresolvedDecisions is empty: the replicated records are recovered
// inline, by conflicts (settleIntentConflict), by touches of their anchor
// group (settleOnAnchorTouch), and by the gateway's startup pass.
func (s *ReplicatedDecisionStore) ListUnresolvedDecisions(context.Context) ([]distributedtxn.DecisionRecord, error) {
	return nil, nil
}

// MaxDecisionTxnID is zero: every gateway incarnation derives fresh record
// IDs from its own random salt, so coordinator IDs never collide with an
// earlier incarnation's records.
func (s *ReplicatedDecisionStore) MaxDecisionTxnID() uint64 { return 0 }

// Close releases nothing: the store runs no goroutine. Lease renewal rides
// on the transaction's own staging traffic (renewIfDue).
func (s *ReplicatedDecisionStore) Close() error { return nil }

// renewIfDue heartbeats id's record inline when a third of the lease has
// passed since its last renewal. A transaction busy with its own record
// command (begin or decision) is skipped: renewal never waits behind it.
func (s *ReplicatedDecisionStore) renewIfDue(ctx context.Context, id distributedtxn.ID) {
	entry := s.entry(id)
	if entry == nil {
		return
	}
	now := time.Now().UnixNano()
	if now-entry.renewedAt.Load() < int64(s.lease/3) {
		return
	}
	if !entry.mu.TryLock() {
		return
	}
	defer entry.mu.Unlock()
	if entry.status != distributedtxn.TxnDecisionPending || entry.orphaned || entry.revision == 0 {
		return
	}
	revision, err := s.participants.heartbeatTxnRecord(ctx, entry.anchor, entry.id,
		entry.revision, len(entry.participants))
	if err == nil {
		entry.revision = revision
		entry.renewedAt.Store(now)
	}
	// A pushed record (errTxnRecordDecided) is left as is: the owner's
	// decision loses its compare-and-set and settles from the record.
	// Other errors retry on the next staging command.
}

var (
	_ distributedtxn.DecisionStore           = (*ReplicatedDecisionStore)(nil)
	_ distributedtxn.DecisionResolutionStore = (*ReplicatedDecisionStore)(nil)
)
