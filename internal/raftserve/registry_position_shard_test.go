package raftserve

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

func TestPositionShardedHotGroupStressAndBatchSettle(t *testing.T) {
	const identities = 1024
	limits := Limits{
		MaxGroups:                  1,
		MaxOutstandingIdentities:   identities,
		MaxOutstandingAttempts:     identities * 2,
		MaxWaiters:                 identities * 2,
		MaxAttemptsPerIdentity:     4,
		MaxRetainedCompletionBytes: int64(identities) * int64(completionSlotBytes),
	}
	registry, err := NewRegistry(limits)
	if err != nil {
		t.Fatal(err)
	}
	if !registry.shardByPosition || len(registry.shards) < 16 {
		t.Fatalf("expected position sharding with >=16 shards, got byPos=%v shards=%d", registry.shardByPosition, len(registry.shards))
	}
	stats := registry.Stats()
	if stats.IdentityCapacity != identities || stats.AttemptCapacity != identities*2 ||
		stats.WaiterCapacity != identities*2 || stats.GroupCapacity != 1 {
		t.Fatalf("unexpected total capacity: %+v", stats)
	}

	group := testGroup(91)
	owner := raftmember.AppliedSourceOwner{
		Group:                group,
		AllocationGeneration: 1,
		MemberID:             1,
		StoreID:              [16]byte{0x91},
		NodeIncarnation:      1,
	}
	token, err := registry.claimAppliedSource(owner)
	if err != nil {
		t.Fatal(err)
	}
	if got := registry.Stats(); got.LiveSourceOwners != 1 {
		t.Fatalf("LiveSourceOwners = %d, want 1", got.LiveSourceOwners)
	}
	if err := registry.Close(); !errors.Is(err, ErrSourceOwnersLive) {
		t.Fatalf("Close with live owner = %v, want ErrSourceOwnersLive", err)
	}

	host := &shardedNoopHost{registry: registry, owner: owner, token: token}

	// 1. Multi-entry batch spanning multiple position sub-shards.
	const batchN = 32
	cmds := make([][]byte, batchN)
	waiters := make([]Waiter, batchN)
	dups := make([]Waiter, batchN)
	for i := range batchN {
		cmd := encodeTestCommand(t, testCommand(group, byte(i+1), uint64(2+i)))
		cmds[i] = cmd
		w, err := registry.Enqueue(host, group, cmd)
		if err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
		d, err := registry.Enqueue(host, group, cmd)
		if err != nil {
			t.Fatalf("Enqueue dup %d: %v", i, err)
		}
		waiters[i], dups[i] = w, d
	}
	if !registry.GroupHasPendingProposals(group) {
		t.Fatal("expected pending proposals")
	}
	batch := newTestAppliedBatch(group, 50, 7, cmds...)
	batch.source.AllocationGeneration = owner.AllocationGeneration
	batch.source.MemberID = owner.MemberID
	batch.source.StoreID = owner.StoreID
	batch.source.NodeIncarnation = owner.NodeIncarnation
	for i := range batchN {
		batch.lookups[i].lookup = testCompletion(t, group, cmds[i], uint64(50+i))
	}
	if err := settleAppliedBatchOwned(registry, batch, token); err != nil {
		t.Fatalf("settleAppliedBatchOwned: %v", err)
	}
	buf := make([]byte, 0, completionSlotBytes)
	for i := range batchN {
		if _, err := waiters[i].Wait(context.Background()); err != nil {
			t.Fatalf("Wait %d: %v", i, err)
		}
		if _, _, err := waiters[i].TakeCompletionInto(buf[:0]); err != nil {
			t.Fatalf("Take %d: %v", i, err)
		}
		if _, _, err := dups[i].TakeCompletionInto(buf[:0]); err != nil {
			t.Fatalf("Take dup %d: %v", i, err)
		}
	}

	// 2. High-concurrency register + dup + cancel + settle stress.
	const workers = 16
	const iters = 32
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			localBuf := make([]byte, 0, completionSlotBytes)
			for j := range iters {
				cmd := encodeTestCommand(t, testCommand(group, byte(1+(id*iters+j)%200), uint64(1000+id*iters+j)))
				w1, err := registry.Enqueue(host, group, cmd)
				if err != nil {
					errCh <- fmt.Errorf("w%d/%d enqueue: %w", id, j, err)
					return
				}
				w2, err := registry.Enqueue(host, group, cmd)
				if err != nil {
					errCh <- fmt.Errorf("w%d/%d dup: %w", id, j, err)
					return
				}
				if j%3 == 0 {
					w2.Cancel()
				}
				b := newTestAppliedBatch(group, uint64(500+id*iters+j), uint64(100+id*iters+j), cmd)
				b.source.AllocationGeneration = owner.AllocationGeneration
				b.source.MemberID = owner.MemberID
				b.source.StoreID = owner.StoreID
				b.source.NodeIncarnation = owner.NodeIncarnation
				b.lookups[0].lookup = testCompletion(t, group, cmd, uint64(500+id*iters+j))
				if err := settleAppliedBatchOwned(registry, b, token); err != nil {
					errCh <- fmt.Errorf("w%d/%d settle: %w", id, j, err)
					return
				}
				if _, _, err := w1.TakeCompletionInto(localBuf[:0]); err != nil {
					errCh <- fmt.Errorf("w%d/%d take w1: %w", id, j, err)
					return
				}
				if j%3 != 0 {
					if _, _, err := w2.TakeCompletionInto(localBuf[:0]); err != nil {
						errCh <- fmt.Errorf("w%d/%d take w2: %w", id, j, err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
	if registry.GroupHasPendingProposals(group) {
		t.Fatal("leaked pending proposals after stress test")
	}
	if err := registry.releaseAppliedSource(owner, token); err != nil {
		t.Fatalf("releaseAppliedSource: %v", err)
	}
	registry.settleProposalGroupTermination(multiraft.ProposalGroupTermination{
		Group: group, Reason: multiraft.ProposalGroupRemoved,
	})
	_ = raftmodel.Publication{}
	after := registry.Stats()
	if after.OutstandingIdentities != 0 || after.OutstandingAttempts != 0 ||
		after.Waiters != 0 || after.PendingGroups != 0 || after.LiveSourceOwners != 0 {
		t.Fatalf("leaked slots after stress: %+v", after)
	}
	if err := registry.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
