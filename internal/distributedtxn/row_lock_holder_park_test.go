package distributedtxn

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// holderParkStore ends every blocking park on parkKey at the requested
// wait, moving the fake wall by that wait, and then answers as the shard
// would at that moment (a NOWAIT attempt). With remote set, a conflict
// names a holder of another gateway instead, which SettleRowLockHolder
// settles once the fake wall reaches remoteLease.
type holderParkStore struct {
	*MemoryParticipantStore
	wall    *fakeWallClock
	parkKey string

	mu          sync.Mutex
	waits       []time.Duration
	remote      ID
	remoteLease time.Time
	remoteHeld  bool
	settles     int
}

func (s *holderParkStore) AcquireRowLocks(ctx context.Context, groupID uint64, txnID uint64, ownerTS hlc.Timestamp, req RowLockAcquireRequest) (RowLockResult, error) {
	if len(req.Keys) != 1 || string(req.Keys[0]) != s.parkKey {
		return s.MemoryParticipantStore.AcquireRowLocks(ctx, groupID, txnID, ownerTS, req)
	}
	block := req.WaitMode == RowLockWaitBlock
	req.WaitMode = RowLockWaitNoWait
	res, err := s.tryKey(ctx, groupID, txnID, ownerTS, req)
	if err == nil || !block {
		return res, err
	}
	// Free rows are granted at once; a busy one parks for the wait.
	s.mu.Lock()
	s.waits = append(s.waits, req.WaitTimeout)
	s.mu.Unlock()
	s.wall.Advance(req.WaitTimeout)
	return s.tryKey(ctx, groupID, txnID, ownerTS, req)
}

func (s *holderParkStore) tryKey(ctx context.Context, groupID uint64, txnID uint64, ownerTS hlc.Timestamp, req RowLockAcquireRequest) (RowLockResult, error) {
	s.mu.Lock()
	held := s.remoteHeld
	s.mu.Unlock()
	if held {
		return RowLockResult{}, &RowLockHolderError{Remote: s.remote, Err: ErrRowLocked}
	}
	return s.MemoryParticipantStore.AcquireRowLocks(ctx, groupID, txnID, ownerTS, req)
}

func (s *holderParkStore) SettleRowLockHolder(_ context.Context, _ uint64, holder ID) (bool, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if holder != s.remote || !s.remoteHeld {
		return false, time.Time{}
	}
	if s.wall.Now().Before(s.remoteLease) {
		return false, s.remoteLease
	}
	s.remoteHeld = false
	s.settles++
	return true, time.Time{}
}

func newHolderParkCoordinator(t *testing.T, idle time.Duration) (*InteractiveCoordinator, *holderParkStore) {
	t.Helper()
	wall := newFakeWallClock(time.Unix(1_700_000_000, 0).UTC())
	store := &holderParkStore{MemoryParticipantStore: NewMemoryParticipantStore(), wall: wall, parkKey: "row"}
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock:        hlc.NewClock(func() int64 { return wall.Now().UnixNano() }, 50*time.Millisecond),
		Decisions:    NewMemoryDecisionStore(),
		Participants: store,
		IdleTimeout:  idle,
		Now:          wall.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return coord, store
}

// TestRowLockParkedWaiterWakesAtHolderIdleExpiry: the holder is live when
// the waiter parks, then goes idle. The waiter's park ends exactly when the
// holder's idle window does, not at its own lock timeout, so it settles the
// holder and takes the row then: one park, no poll.
func TestRowLockParkedWaiterWakesAtHolderIdleExpiry(t *testing.T) {
	ctx := context.Background()
	const idle = 5 * time.Second
	coord, store := newHolderParkCoordinator(t, idle)
	holder, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waiter, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	key := [][]byte{[]byte("row")}
	if _, err := holder.AcquireRowLocks(ctx, 1, key, RowLockStrengthUpdate, RowLockWaitNoWait, 0); err != nil {
		t.Fatal(err)
	}
	store.wall.Advance(2 * time.Second)
	if _, _, err := waiter.Read(ctx, 1, []byte("other")); err != nil {
		t.Fatal(err)
	}
	res, err := waiter.AcquireRowLocks(ctx, 1, key, RowLockStrengthUpdate, RowLockWaitBlock, time.Minute)
	if err != nil || res.AcquiredCount != 1 {
		t.Fatalf("acquire res=%+v err=%v", res, err)
	}
	if len(store.waits) == 0 || store.waits[0] != 3*time.Second {
		t.Fatalf("park waits = %v, want the first to end at the holder's idle expiry (3s)", store.waits)
	}
	if len(store.waits) > 2 {
		t.Fatalf("park waits = %v, want one park (plus at most a 1ms step past the boundary)", store.waits)
	}
	if !holder.Expired(ctx) {
		t.Fatal("holder not settled")
	}
	if waiter.Expired(ctx) {
		t.Fatal("waiter expired")
	}
}

// TestRowLockParkedWaiterSettlesRemoteHolderAtRecordLease: a holder of
// another gateway blocks the row. The waiter parks until that holder's
// record lease runs out, settles it through the participant, and takes the
// row, instead of waiting out its own lock timeout.
func TestRowLockParkedWaiterSettlesRemoteHolderAtRecordLease(t *testing.T) {
	ctx := context.Background()
	coord, store := newHolderParkCoordinator(t, 0)
	store.remote = ID{1, 2, 3}
	store.remoteHeld = true
	store.remoteLease = store.wall.Now().Add(7 * time.Second)
	waiter, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	res, err := waiter.AcquireRowLocks(ctx, 1, [][]byte{[]byte("row")}, RowLockStrengthUpdate, RowLockWaitBlock, time.Minute)
	if err != nil || res.AcquiredCount != 1 {
		t.Fatalf("acquire res=%+v err=%v", res, err)
	}
	if len(store.waits) != 1 || store.waits[0] != 7*time.Second {
		t.Fatalf("park waits = %v, want one park ending at the record lease (7s)", store.waits)
	}
	if store.settles != 1 {
		t.Fatalf("settles = %d, want 1", store.settles)
	}
}
