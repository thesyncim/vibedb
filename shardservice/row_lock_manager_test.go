package shardservice

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
)

func testRowLockGroup(salt byte) raftmember.GroupKey {
	var g raftmember.GroupKey
	g.ClusterID[0] = 1
	g.ClusterIncarnation[0] = 2
	g.TopologyRecoveryEpoch = 3
	g.ShardIncarnation[0] = 4 + salt
	g.GroupID[0] = 5 + salt
	return g
}

func testRowLockOwner(id byte) RowLockOwnerID {
	var o RowLockOwnerID
	o[0] = id
	o[15] = 0xAA
	return o
}

func testMutationCommandView(t testing.TB, rel replication.RelationID, keys ...[]byte) replication.CommandView {
	t.Helper()
	muts := make([]replication.Mutation, len(keys))
	for i, k := range keys {
		muts[i] = replication.Mutation{
			Kind:  replication.MutationPut,
			Key:   k,
			Value: []byte(`{"id":"x"}`),
		}
	}
	cmd := replication.Command{
		Kind:                   replication.CommandMutationBatch,
		ClusterID:              replication.ID128{1},
		ClusterIncarnation:     replication.ID128{2},
		TopologyRecoveryEpoch:  3,
		Distribution:           "data",
		Shard:                  "s1",
		AllocationGeneration:   1,
		ShardIncarnation:       replication.ID128{4},
		GroupID:                replication.ID128{5},
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: 1,
		ProtectionEpoch:        1,
		OwnershipEpoch:         1,
		SchemaGeneration:       1,
		RoutingVersion:         1,
		RouteGeneration:        1,
		Tenant:                 []byte("t"),
		ClientID:               replication.ID128{9},
		ClientEpoch:            1,
		ClientSequence:         1,
		Fingerprint:            replication.Digest{7},
		Batches: []replication.RelationMutationBatch{{
			Relation:  rel,
			Mutations: muts,
		}},
	}
	raw, err := replication.AppendCommand(nil, cmd)
	if err != nil {
		t.Fatalf("AppendCommand: %v", err)
	}
	view, err := replication.OpenCommand(raw)
	if err != nil {
		t.Fatalf("OpenCommand: %v", err)
	}
	return view
}

func TestRowLockManagerSharedExclusiveUpgradeAndReentrant(t *testing.T) {
	mgr := NewRowLockManager()
	group := testRowLockGroup(0)
	term := uint64(7)
	ctx := context.Background()

	owner1 := testRowLockOwner(1)
	owner2 := testRowLockOwner(2)
	key1 := ReplicatedRowLockKey{Relation: 1, Key: []byte("k1")}

	// Owner1 acquires FOR SHARE.
	res, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  owner1,
		OwnerTS:  100,
		Strength: RowLockStrengthShare,
		WaitMode: RowLockWaitNoWait,
		Keys:     []ReplicatedRowLockKey{key1},
	})
	if err != nil || !res.OwnerActive || res.AcquiredCount != 1 || !res.Acquired(0) {
		t.Fatalf("owner1 share acquire = %+v, %v", res, err)
	}

	// Owner2 also acquires FOR SHARE (compatible).
	res, err = mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  owner2,
		OwnerTS:  200,
		Strength: RowLockStrengthShare,
		WaitMode: RowLockWaitNoWait,
		Keys:     []ReplicatedRowLockKey{key1},
	})
	if err != nil || res.AcquiredCount != 1 {
		t.Fatalf("owner2 share acquire = %+v, %v", res, err)
	}

	// Owner1 upgrade to FOR UPDATE NOWAIT must fail while Owner2 holds share.
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  owner1,
		OwnerTS:  100,
		Strength: RowLockStrengthUpdate,
		WaitMode: RowLockWaitNoWait,
		Keys:     []ReplicatedRowLockKey{key1},
	}); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("upgrade with co-holder = %v, want ErrRowLocked", err)
	}

	// Owner2 releases; now Owner1 is sole holder and upgrades to FOR UPDATE.
	if _, err := mgr.Release(group, term, owner2, nil); err != nil {
		t.Fatalf("owner2 release: %v", err)
	}
	res, err = mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  owner1,
		OwnerTS:  100,
		Strength: RowLockStrengthUpdate,
		WaitMode: RowLockWaitNoWait,
		Keys:     []ReplicatedRowLockKey{key1},
	})
	if err != nil || res.AcquiredCount != 1 {
		t.Fatalf("owner1 upgrade = %+v, %v", res, err)
	}

	// Re-entrant weaker FOR SHARE by Owner1 keeps exclusive lock (Owner2 still blocked).
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  owner1,
		OwnerTS:  100,
		Strength: RowLockStrengthKeyShare,
		WaitMode: RowLockWaitNoWait,
		Keys:     []ReplicatedRowLockKey{key1},
	}); err != nil {
		t.Fatalf("re-entrant key share: %v", err)
	}
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  owner2,
		OwnerTS:  200,
		Strength: RowLockStrengthShare,
		WaitMode: RowLockWaitNoWait,
		Keys:     []ReplicatedRowLockKey{key1},
	}); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("owner2 share against exclusive = %v, want ErrRowLocked", err)
	}

	// Verify reports owner1 holds key1.
	ver, err := mgr.Verify(group, term, owner1, []ReplicatedRowLockKey{key1})
	if err != nil || !ver.OwnerActive || ver.AcquiredCount != 1 || !ver.Acquired(0) {
		t.Fatalf("verify owner1 = %+v, %v", ver, err)
	}

	// Release owner1 drops active count to 0.
	if _, err := mgr.Release(group, term, owner1, nil); err != nil {
		t.Fatalf("release owner1: %v", err)
	}
	if got := mgr.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount after release = %d, want 0", got)
	}
}

func TestRowLockManagerSkipLockedBatchAndPartialRelease(t *testing.T) {
	mgr := NewRowLockManager()
	group := testRowLockGroup(1)
	term := uint64(3)
	ctx := context.Background()

	owner1 := testRowLockOwner(1)
	owner2 := testRowLockOwner(2)
	k1 := ReplicatedRowLockKey{Relation: 1, Key: []byte("job-1")}
	k2 := ReplicatedRowLockKey{Relation: 1, Key: []byte("job-2")}
	k3 := ReplicatedRowLockKey{Relation: 1, Key: []byte("job-3")}

	// Owner1 locks job-2.
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  owner1,
		OwnerTS:  100,
		Strength: RowLockStrengthUpdate,
		WaitMode: RowLockWaitNoWait,
		Keys:     []ReplicatedRowLockKey{k2},
	}); err != nil {
		t.Fatalf("owner1 lock job-2: %v", err)
	}

	// Owner2 runs SKIP LOCKED on [job-3, job-2, job-1] (unsorted input order!).
	res, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  owner2,
		OwnerTS:  200,
		Strength: RowLockStrengthUpdate,
		WaitMode: RowLockWaitSkipLocked,
		Keys:     []ReplicatedRowLockKey{k3, k2, k1},
	})
	if err != nil {
		t.Fatalf("skip locked acquire: %v", err)
	}
	if res.AcquiredCount != 2 || !res.Acquired(0) || res.Acquired(1) || !res.Acquired(2) {
		t.Fatalf("skip locked result = %+v, want indices 0 and 2 acquired, 1 skipped", res)
	}

	// Partial release (SAVEPOINT rollback): Owner2 releases only job-3, keeps job-1.
	relRes, err := mgr.Release(group, term, owner2, []ReplicatedRowLockKey{k3})
	if err != nil || !relRes.OwnerActive {
		t.Fatalf("partial release = %+v, %v", relRes, err)
	}
	// Owner1 can now lock job-3, but NOT job-1.
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  owner1,
		OwnerTS:  100,
		Strength: RowLockStrengthUpdate,
		WaitMode: RowLockWaitNoWait,
		Keys:     []ReplicatedRowLockKey{k3},
	}); err != nil {
		t.Fatalf("owner1 lock released job-3: %v", err)
	}
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action:   RowLockActionAcquire,
		OwnerID:  owner1,
		OwnerTS:  100,
		Strength: RowLockStrengthUpdate,
		WaitMode: RowLockWaitNoWait,
		Keys:     []ReplicatedRowLockKey{k1},
	}); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("owner1 lock still-held job-1 = %v, want ErrRowLocked", err)
	}
}

func TestRowLockManagerLocalCycleAndWaitDie(t *testing.T) {
	mgr := NewRowLockManager()
	group := testRowLockGroup(2)
	term := uint64(4)
	ctx := context.Background()

	older := testRowLockOwner(1)
	younger := testRowLockOwner(2)
	k1 := ReplicatedRowLockKey{Relation: 1, Key: []byte("a")}
	k2 := ReplicatedRowLockKey{Relation: 1, Key: []byte("b")}

	// Older holds k1, younger holds k2.
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: older, OwnerTS: 100,
		Strength: RowLockStrengthUpdate, Keys: []ReplicatedRowLockKey{k1},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: younger, OwnerTS: 200,
		Strength: RowLockStrengthUpdate, Keys: []ReplicatedRowLockKey{k2},
	}); err != nil {
		t.Fatal(err)
	}

	// Older blocks waiting for k2 (older waits for younger).
	olderDone := make(chan error, 1)
	go func() {
		_, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
			Action: RowLockActionAcquire, OwnerID: older, OwnerTS: 100,
			Strength: RowLockStrengthUpdate, WaitMode: RowLockWaitBlock,
			HasPriorLocks: true, WaitTimeoutMs: 5000,
			Keys: []ReplicatedRowLockKey{k2},
		})
		olderDone <- err
	}()

	// Wait briefly so older registers its wait edge on k2.
	time.Sleep(15 * time.Millisecond)

	// Younger tries to lock k1 -> MUST immediately abort with ErrRowLockDeadlock (40P01).
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: younger, OwnerTS: 200,
		Strength: RowLockStrengthUpdate, WaitMode: RowLockWaitBlock,
		HasPriorLocks: true, WaitTimeoutMs: 5000,
		Keys: []ReplicatedRowLockKey{k1},
	}); !errors.Is(err, ErrRowLockDeadlock) {
		t.Fatalf("younger deadlock acquire = %v, want ErrRowLockDeadlock", err)
	}

	// Younger rolls back (releases k2) -> older immediately wakes and acquires k2!
	if _, err := mgr.Release(group, term, younger, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-olderDone:
		if err != nil {
			t.Fatalf("older acquire after younger rollback = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("older did not wake after younger released k2")
	}

	// Cross-shard Wait-Die: third younger txn holding a lock on ANOTHER shard
	// (HasPriorLocks=true, 0 local locks) requesting k1 held by older must die immediately!
	crossYounger := testRowLockOwner(3)
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: crossYounger, OwnerTS: 300,
		Strength: RowLockStrengthUpdate, WaitMode: RowLockWaitBlock,
		HasPriorLocks: true, WaitTimeoutMs: 5000,
		Keys: []ReplicatedRowLockKey{k1},
	}); !errors.Is(err, ErrRowLockDeadlock) {
		t.Fatalf("cross-shard younger Wait-Die = %v, want ErrRowLockDeadlock", err)
	}

	// First-lock younger txn (HasPriorLocks=false, 0 local locks) blocks cleanly
	// and succeeds once older releases k1!
	firstLockYounger := testRowLockOwner(4)
	firstDone := make(chan error, 1)
	go func() {
		_, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
			Action: RowLockActionAcquire, OwnerID: firstLockYounger, OwnerTS: 400,
			Strength: RowLockStrengthUpdate, WaitMode: RowLockWaitBlock,
			HasPriorLocks: false, WaitTimeoutMs: 5000,
			Keys: []ReplicatedRowLockKey{k1},
		})
		firstDone <- err
	}()
	time.Sleep(15 * time.Millisecond)
	if _, err := mgr.Release(group, term, older, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("first-lock younger acquire = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first-lock younger did not wake after older released k1")
	}
}

func TestRowLockManagerLeaseExpiryRenewAndTermDrop(t *testing.T) {
	mgr := NewRowLockManager()
	var clockMu sync.Mutex
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	mgr.SetClock(func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	})
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	group := testRowLockGroup(3)
	term := uint64(5)
	ctx := context.Background()
	owner1 := testRowLockOwner(1)
	owner2 := testRowLockOwner(2)
	k1 := ReplicatedRowLockKey{Relation: 1, Key: []byte("lease-k")}

	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: owner1, OwnerTS: 100,
		Strength: RowLockStrengthUpdate, LeaseTTLMs: 1000,
		Keys: []ReplicatedRowLockKey{k1},
	}); err != nil {
		t.Fatal(err)
	}

	// Advance 700ms and renew -> still active.
	advance(700 * time.Millisecond)
	renewRes, err := mgr.Renew(group, term, owner1, 1000)
	if err != nil || !renewRes.OwnerActive {
		t.Fatalf("renew = %+v, %v", renewRes, err)
	}
	advance(700 * time.Millisecond)
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: owner2, OwnerTS: 200,
		Strength: RowLockStrengthUpdate, WaitMode: RowLockWaitNoWait,
		Keys: []ReplicatedRowLockKey{k1},
	}); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("expected still locked after renew, got %v", err)
	}

	// Advance past renewed expiry -> lazy reap lets owner2 acquire immediately!
	advance(500 * time.Millisecond)
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: owner2, OwnerTS: 200,
		Strength: RowLockStrengthUpdate, WaitMode: RowLockWaitNoWait,
		Keys: []ReplicatedRowLockKey{k1},
	}); err != nil {
		t.Fatalf("acquire after lease expiry = %v", err)
	}

	// Term advance drops all old-term locks immediately!
	verOld, err := mgr.Verify(group, term+1, owner2, []ReplicatedRowLockKey{k1})
	if err != nil || verOld.OwnerActive || verOld.AcquiredCount != 0 {
		t.Fatalf("verify after term advance = %+v, %v", verOld, err)
	}
	if got := mgr.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount after term drop = %d, want 0", got)
	}
	// Stale term is rejected.
	if _, err := mgr.Verify(group, term, owner2, nil); !errors.Is(err, ErrRowLockStaleTerm) {
		t.Fatalf("stale term verify = %v, want ErrRowLockStaleTerm", err)
	}
}

func TestRowLockManagerReapExpiredCountsSlots(t *testing.T) {
	mgr := NewRowLockManager()
	group := testRowLockGroup(8)
	now := time.Unix(100, 0)
	mgr.SetClock(func() time.Time { return now })
	keys := []ReplicatedRowLockKey{
		{Relation: 1, Key: []byte("shared")},
		{Relation: 1, Key: []byte("other")},
	}
	acquire := func(owner byte, ttl uint32, keys []ReplicatedRowLockKey) {
		t.Helper()
		if _, err := mgr.Acquire(t.Context(), group, 1, ReplicatedRowLockRequest{
			Action: RowLockActionAcquire, OwnerID: testRowLockOwner(owner),
			Strength: RowLockStrengthShare, LeaseTTLMs: ttl, Keys: keys,
		}); err != nil {
			t.Fatal(err)
		}
	}
	acquire(1, 1000, keys)
	acquire(2, 2000, keys[:1])
	gt := mgr.getGroup(group)
	for _, want := range []int64{2, 1, 0} {
		mgr.ReapExpired(now)
		if groupCount, total := gt.activeCount.Load(), mgr.ActiveCount(); groupCount != want || total != want {
			t.Fatalf("group slots = %d, total slots = %d, want %d", groupCount, total, want)
		}
		now = now.Add(time.Second)
	}
}

func TestRowLockManagerGateWriteBlockingAndZeroAlloc(t *testing.T) {
	mgr := NewRowLockManager()
	group := testRowLockGroup(4)
	term := uint64(2)
	ctx := context.Background()

	owner1 := testRowLockOwner(1)
	viewLocked := testMutationCommandView(t, 1, []byte("row-1"))
	viewOther := testMutationCommandView(t, 1, []byte("row-2"))

	// 1. Unlocked fast path must allocate 0 B/op, 0 allocs/op.
	allocs := alloctest.PerRun(1000, func() {
		if err := mgr.GateWrite(ctx, group, term, RowLockOwnerID{}, viewLocked, time.Second); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("unlocked GateWrite allocs/op = %v, want 0", allocs)
	}

	// 2. Acquire lock on row-1 by owner1.
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: owner1, OwnerTS: 100,
		Strength: RowLockStrengthUpdate,
		Keys:     []ReplicatedRowLockKey{{Relation: 1, Key: []byte("row-1")}},
	}); err != nil {
		t.Fatal(err)
	}

	// 3. GateWrite on an UNLOCKED key in the same active group must STILL allocate 0!
	allocsOther := alloctest.PerRun(1000, func() {
		if err := mgr.GateWrite(ctx, group, term, RowLockOwnerID{}, viewOther, time.Second); err != nil {
			t.Fatal(err)
		}
	})
	if allocsOther != 0 {
		t.Fatalf("unlocked-key active-group GateWrite allocs/op = %v, want 0", allocsOther)
	}
	// A disjoint write still needs a current term, even on an empty shard.
	if err := mgr.GateWrite(ctx, group, term-1, RowLockOwnerID{}, viewOther, time.Second); !errors.Is(err, ErrRowLockStaleTerm) {
		t.Fatalf("stale disjoint GateWrite = %v, want ErrRowLockStaleTerm", err)
	}
	// A batch must check the locked second key even if the first is disjoint.
	batch := testMutationCommandView(t, 1, []byte("row-0"), []byte("row-1"))
	if err := mgr.GateWrite(ctx, group, term, RowLockOwnerID{}, batch, time.Millisecond); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("partially locked GateWrite = %v, want ErrRowLocked", err)
	}

	// 4. GateWrite by the lock owner itself passes with 0 allocs!
	allocsSelf := alloctest.PerRun(1000, func() {
		if err := mgr.GateWrite(ctx, group, term, owner1, viewLocked, time.Second); err != nil {
			t.Fatal(err)
		}
	})
	if allocsSelf != 0 {
		t.Fatalf("self-owner GateWrite allocs/op = %v, want 0", allocsSelf)
	}

	// 5. Autocommit write (zero owner) blocks until owner1 releases, or times out.
	if err := mgr.GateWrite(ctx, group, term, RowLockOwnerID{}, viewLocked, 25*time.Millisecond); !errors.Is(err, ErrRowLocked) {
		t.Fatalf("autocommit GateWrite timeout = %v, want ErrRowLocked", err)
	}

	gateDone := make(chan error, 1)
	go func() {
		gateDone <- mgr.GateWrite(ctx, group, term, RowLockOwnerID{}, viewLocked, 5*time.Second)
	}()
	time.Sleep(15 * time.Millisecond)
	mgr.ReleaseAll(group, term, owner1)
	select {
	case err := <-gateDone:
		if err != nil {
			t.Fatalf("autocommit GateWrite after release = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("autocommit GateWrite did not unblock after owner1 released")
	}
}

func TestReplicatedRowLockWireCodecRoundTrip(t *testing.T) {
	req := ReplicatedRowLockRequest{
		Action:        RowLockActionAcquire,
		OwnerID:       testRowLockOwner(7),
		OwnerTS:       123456789,
		Strength:      RowLockStrengthUpdate,
		WaitMode:      RowLockWaitSkipLocked,
		HasPriorLocks: true,
		LeaseTTLMs:    30000,
		WaitTimeoutMs: 500,
		Keys: []ReplicatedRowLockKey{
			{Relation: 1, Key: []byte("k1")},
			{Relation: 2, Key: []byte("k2")},
		},
	}
	raw, err := AppendReplicatedRowLockRequest(nil, req)
	if err != nil {
		t.Fatalf("AppendReplicatedRowLockRequest: %v", err)
	}
	got, err := OpenReplicatedRowLockRequest(raw)
	if err != nil {
		t.Fatalf("OpenReplicatedRowLockRequest: %v", err)
	}
	if got.Action != req.Action || got.OwnerID != req.OwnerID || got.OwnerTS != req.OwnerTS ||
		got.Strength != req.Strength || got.WaitMode != req.WaitMode ||
		got.HasPriorLocks != req.HasPriorLocks || got.LeaseTTLMs != req.LeaseTTLMs ||
		got.WaitTimeoutMs != req.WaitTimeoutMs || len(got.Keys) != 2 ||
		got.Keys[0].Relation != 1 || !bytes.Equal(got.Keys[0].Key, []byte("k1")) ||
		got.Keys[1].Relation != 2 || !bytes.Equal(got.Keys[1].Key, []byte("k2")) {
		t.Fatalf("decoded mismatch: got %+v, want %+v", got, req)
	}

	res := ReplicatedRowLockResultValue{
		OwnerActive:    true,
		Term:           9,
		KeyCount:       2,
		AcquiredCount:  1,
		AcquiredBitmap: []byte{0x01},
	}
	resRaw, err := AppendReplicatedRowLockResultValue(nil, res)
	if err != nil {
		t.Fatalf("AppendReplicatedRowLockResultValue: %v", err)
	}
	gotRes, err := OpenReplicatedRowLockResultValue(resRaw)
	if err != nil {
		t.Fatalf("OpenReplicatedRowLockResultValue: %v", err)
	}
	if !gotRes.OwnerActive || gotRes.Term != 9 || gotRes.KeyCount != 2 ||
		gotRes.AcquiredCount != 1 || !gotRes.Acquired(0) || gotRes.Acquired(1) {
		t.Fatalf("decoded result mismatch: %+v", gotRes)
	}
}

func TestRowLockManagerWaitDieIgnoresNonConflictingOlderHolder(t *testing.T) {
	mgr := NewRowLockManager()
	group := testRowLockGroup(9)
	term := uint64(2)
	ctx := context.Background()

	older := testRowLockOwner(1)
	middle := testRowLockOwner(2)
	younger := testRowLockOwner(3)
	key := []ReplicatedRowLockKey{{Relation: 1, Key: []byte("r1")}}

	// Older holds FOR KEY SHARE (compatible with FOR NO KEY UPDATE).
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: older, OwnerTS: 100,
		Strength: RowLockStrengthKeyShare, WaitMode: RowLockWaitNoWait, Keys: key,
	}); err != nil {
		t.Fatal(err)
	}
	// Younger holds FOR NO KEY UPDATE (conflicts with FOR NO KEY UPDATE).
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: younger, OwnerTS: 300,
		Strength: RowLockStrengthNoKeyUpdate, WaitMode: RowLockWaitNoWait, Keys: key,
	}); err != nil {
		t.Fatal(err)
	}

	// Middle (older than younger, younger than older) with HasPriorLocks=true
	// requests FOR NO KEY UPDATE. It conflicts ONLY with younger, NOT older,
	// so Wait-Die must NOT abort it.
	done := make(chan error, 1)
	go func() {
		_, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
			Action: RowLockActionAcquire, OwnerID: middle, OwnerTS: 200,
			Strength: RowLockStrengthNoKeyUpdate, WaitMode: RowLockWaitBlock,
			HasPriorLocks: true, WaitTimeoutMs: 2000, Keys: key,
		})
		done <- err
	}()
	time.Sleep(15 * time.Millisecond)
	if _, err := mgr.Release(group, term, younger, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("middle acquire = %v, want nil (older KeyShare does not conflict)", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("middle acquire did not succeed after younger released")
	}
}

func TestRowLockManagerAcquireDoesNotResurrectExpiredLease(t *testing.T) {
	mgr := NewRowLockManager()
	now := time.Unix(1000, 0)
	mgr.SetClock(func() time.Time { return now })
	group := testRowLockGroup(10)
	term := uint64(5)
	ctx := context.Background()

	owner := testRowLockOwner(1)
	k1 := ReplicatedRowLockKey{Relation: 1, Key: []byte("k1")}
	k2 := ReplicatedRowLockKey{Relation: 1, Key: []byte("k2")}

	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: owner, OwnerTS: 10,
		Strength: RowLockStrengthUpdate, WaitMode: RowLockWaitNoWait,
		LeaseTTLMs: 1000, Keys: []ReplicatedRowLockKey{k1},
	}); err != nil {
		t.Fatal(err)
	}

	// Advance past owner's lease expiration and acquire a disjoint key.
	now = now.Add(2 * time.Second)
	if _, err := mgr.Acquire(ctx, group, term, ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: owner, OwnerTS: 10,
		Strength: RowLockStrengthUpdate, WaitMode: RowLockWaitNoWait,
		LeaseTTLMs: 1000, Keys: []ReplicatedRowLockKey{k2},
	}); err != nil {
		t.Fatal(err)
	}

	ver, err := mgr.Verify(group, term, owner, []ReplicatedRowLockKey{k1, k2})
	if err != nil {
		t.Fatal(err)
	}
	if !ver.OwnerActive || ver.Acquired(0) || !ver.Acquired(1) {
		t.Fatalf("expired k1 must not be resurrected: active=%t k1=%t k2=%t",
			ver.OwnerActive, ver.Acquired(0), ver.Acquired(1))
	}
}

func TestRowLockWireZeroAlloc(t *testing.T) {
	req := ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: testRowLockOwner(1), HasPriorLocks: true,
		Strength: RowLockStrengthNoKeyUpdate, WaitMode: RowLockWaitSkipLocked,
		Keys: []ReplicatedRowLockKey{{Relation: 1, Key: []byte("row")}},
	}
	var buf [64]byte
	wire := ReplicatedRequest{Operation: ReplicatedRowLock, Fence: testReplicatedFence()}
	var keys [1]ReplicatedRowLockKey
	result := ReplicatedRowLockResultValue{
		Term: 1, OwnerActive: true, KeyCount: 9, AcquiredCount: 2, AcquiredBitmap: []byte{0x80, 1},
	}
	allocs := alloctest.PerRun(1000, func() {
		raw, err := AppendReplicatedRowLockRequest(buf[:0], req)
		if err != nil || len(raw) < 5 || !bytes.Equal(raw[:5], []byte{1, 1, 1, 3, 2}) {
			t.Fatalf("unexpected acquire header: %x, %v", raw, err)
		}
		wire.RowLock = raw
		if err := ValidateReplicatedRequest(&wire); err != nil {
			t.Fatal(err)
		}
		got, err := OpenReplicatedRowLockRequestInto(raw, keys[:0])
		if err != nil || got.Strength != req.Strength || got.WaitMode != req.WaitMode ||
			!got.Strength.ConflictsWith(RowLockStrengthShare) || got.Strength.ConflictsWith(RowLockStrengthKeyShare) {
			t.Fatalf("decoded acquire: %+v, %v", got, err)
		}
		raw, err = AppendReplicatedRowLockResultValue(buf[:0], result)
		if err != nil {
			t.Fatal(err)
		}
		res, err := OpenReplicatedRowLockResultValue(raw)
		if err != nil || !res.Acquired(7) || !res.Acquired(8) || res.Acquired(9) {
			t.Fatalf("decoded result: %+v, %v", res, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("row-lock codec allocs/op = %v, want 0", allocs)
	}
}

func TestRowLockWireRejectsInvalidRequests(t *testing.T) {
	req := ReplicatedRowLockRequest{
		Action: RowLockActionAcquire, OwnerID: testRowLockOwner(1), Strength: RowLockStrengthShare,
		Keys: []ReplicatedRowLockKey{{Relation: 1, Key: []byte("row")}},
	}
	raw, err := AppendReplicatedRowLockRequest(nil, req)
	if err != nil {
		t.Fatal(err)
	}
	check := func(b []byte) {
		t.Helper()
		wire := ReplicatedRequest{Operation: ReplicatedRowLock, Fence: testReplicatedFence(), RowLock: b}
		if wire.valid() {
			t.Fatalf("admitted invalid lock request %x", b)
		}
		if _, err := OpenReplicatedRowLockRequest(b); !errors.Is(err, ErrRowLockInvalid) {
			t.Fatalf("invalid lock request %x decoded with error %v", b, err)
		}
	}
	for i := range raw {
		check(raw[:i])
	}
	check(append(bytes.Clone(raw), 0))
	for _, change := range []struct {
		index int
		value byte
	}{
		{1, 0}, {1, byte(RowLockActionRelease)}, {2, 2}, // invalid action, release with strength, unknown flag
		{3, 0}, {3, 5}, {4, 3}, // invalid strength and wait bytes
		{rowLockRequestHeaderBytes + 1, 0}, // zero relation
		{rowLockRequestHeaderBytes + 3, 0}, // empty key
	} {
		b := bytes.Clone(raw)
		b[change.index] = change.value
		check(b)
	}
}
