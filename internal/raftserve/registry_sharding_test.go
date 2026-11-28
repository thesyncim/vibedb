package raftserve

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

type shardedNoopHost struct {
	registry *Registry
	owner    raftmember.AppliedSourceOwner
	token    raftmember.AppliedSourceToken
}

func (host *shardedNoopHost) EnqueueTrackedProposal(
	group raftmember.GroupKey,
	_ []byte,
	proposalToken multiraft.ProposalToken,
) error {
	host.registry.settleProposalAdmission(multiraft.ProposalAdmission{
		Group:       group,
		Token:       proposalToken,
		Admitted:    true,
		SourceOwner: host.owner,
		SourceToken: host.token,
	})
	return nil
}

func testShardedRegistryLimits(groups int) Limits {
	identities := groups * 32
	attempts := groups * 64
	waiters := groups * 64
	return Limits{
		MaxGroups:                  groups,
		MaxOutstandingIdentities:   identities,
		MaxOutstandingAttempts:     attempts,
		MaxWaiters:                 waiters,
		MaxAttemptsPerIdentity:     4,
		MaxRetainedCompletionBytes: int64(identities) * int64(completionSlotBytes),
	}
}

func TestShardedRegistrySingleGroupRF3PreservesFullCapacity(t *testing.T) {
	// Production RF3 startup sets MaxGroups=64 (maxRF3ManifestGroups) with a
	// 1-group budget of 32 identities. Sharding must not split a 32-identity
	// budget into tiny per-shard buckets that reject concurrent single-group work.
	limits := Limits{
		MaxGroups:                  64,
		MaxOutstandingIdentities:   32,
		MaxOutstandingAttempts:     64,
		MaxWaiters:                 64,
		MaxAttemptsPerIdentity:     4,
		MaxRetainedCompletionBytes: 32 * int64(completionSlotBytes),
	}
	registry, err := NewRegistry(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = registry.Close() }()
	if len(registry.shards) != 0 {
		t.Fatalf("expected unsharded registry for 32-identity budget, got %d shards", len(registry.shards))
	}
	group := testGroup(1)
	owner := raftmember.AppliedSourceOwner{
		Group:                group,
		AllocationGeneration: 1,
		MemberID:             1,
		StoreID:              [16]byte{1, 0x11},
		NodeIncarnation:      1,
	}
	token, err := registry.claimAppliedSource(owner)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = registry.releaseAppliedSource(owner, token) }()

	host := &shardedNoopHost{registry: registry, owner: owner, token: token}
	waiters := make([]Waiter, 0, 32)
	for i := 0; i < 32; i++ {
		w, enqErr := registry.Enqueue(host, group, encodeTestCommand(t, testCommand(group, byte(i+1), 1)))
		if enqErr != nil {
			t.Fatalf("single-group enqueue %d failed: %v", i, enqErr)
		}
		waiters = append(waiters, w)
	}
	registry.settleProposalGroupTermination(multiraft.ProposalGroupTermination{
		Group:       group,
		Reason:      multiraft.ProposalGroupRemoved,
		SourceOwner: owner,
		SourceToken: token,
	})
	for _, w := range waiters {
		w.Cancel()
	}

	// Also verify remainder distribution preserves exact total capacities.
	oddLimits := Limits{
		MaxGroups:                  64,
		MaxOutstandingIdentities:   2053,
		MaxOutstandingAttempts:     4107,
		MaxWaiters:                 4109,
		MaxAttemptsPerIdentity:     4,
		MaxRetainedCompletionBytes: 2053 * int64(completionSlotBytes),
	}
	oddReg, err := NewRegistry(oddLimits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = oddReg.Close() }()
	if len(oddReg.shards) != maxRegistryShards {
		t.Fatalf("oddLimits shards = %d, want %d", len(oddReg.shards), maxRegistryShards)
	}
	stats := oddReg.Stats()
	if stats.IdentityCapacity != oddLimits.MaxOutstandingIdentities ||
		stats.AttemptCapacity != oddLimits.MaxOutstandingAttempts ||
		stats.WaiterCapacity != oddLimits.MaxWaiters {
		t.Fatalf("capacity mismatch: got %+v, want identities=%d attempts=%d waiters=%d",
			stats, oddLimits.MaxOutstandingIdentities, oddLimits.MaxOutstandingAttempts, oddLimits.MaxWaiters)
	}
}

func TestShardedRegistryMultiGroupLifecycleAndClose(t *testing.T) {
	const groups = 64
	registry, err := NewRegistry(testShardedRegistryLimits(groups))
	if err != nil {
		t.Fatal(err)
	}
	if len(registry.shards) != maxRegistryShards {
		t.Fatalf("shard count = %d, want %d", len(registry.shards), maxRegistryShards)
	}

	owners := make([]raftmember.AppliedSourceOwner, groups)
	tokens := make([]raftmember.AppliedSourceToken, groups)
	for i := 0; i < groups; i++ {
		group := testGroup(byte(i + 1))
		owner := raftmember.AppliedSourceOwner{
			Group:                group,
			AllocationGeneration: 1,
			MemberID:             uint64(i + 1),
			StoreID:              [16]byte{byte(i + 1), 0x42},
			NodeIncarnation:      1,
		}
		token, claimErr := registry.claimAppliedSource(owner)
		if claimErr != nil {
			t.Fatalf("group %d claim: %v", i, claimErr)
		}
		owners[i] = owner
		tokens[i] = token
	}

	if got := registry.Stats(); got.LiveSourceOwners != groups || got.GroupCapacity != groups {
		t.Fatalf("stats after claim = %+v", got)
	}
	if closeErr := registry.Close(); !errors.Is(closeErr, ErrSourceOwnersLive) {
		t.Fatalf("close with live owners = %v, want ErrSourceOwnersLive", closeErr)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, groups)
	for i := 0; i < groups; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			group := owners[i].Group
			host := &shardedNoopHost{registry: registry, owner: owners[i], token: tokens[i]}
			data := encodeTestCommand(t, testCommand(group, byte(i+1), 1))
			waiter, enqErr := registry.Enqueue(host, group, data)
			if enqErr != nil {
				errCh <- fmt.Errorf("group %d enqueue: %w", i, enqErr)
				return
			}
			if !registry.GroupHasPendingProposals(group) {
				errCh <- fmt.Errorf("group %d missing pending proposal", i)
				return
			}
			batch := newTestAppliedBatch(group, 10, 1, data)
			batch.source.AllocationGeneration = owners[i].AllocationGeneration
			batch.source.MemberID = owners[i].MemberID
			batch.source.StoreID = owners[i].StoreID
			batch.source.NodeIncarnation = owners[i].NodeIncarnation
			batch.lookups[0].lookup = testCompletion(t, group, data, 10)
			if settleErr := settleAppliedBatchOwned(registry.shardForGroup(group), batch, tokens[i]); settleErr != nil {
				errCh <- fmt.Errorf("group %d settle: %w", i, settleErr)
				return
			}
			outcome, waitErr := waiter.Wait(context.Background())
			if waitErr != nil || outcome.Code != OutcomeCompletion {
				errCh <- fmt.Errorf("group %d wait: outcome=%+v err=%v", i, outcome, waitErr)
				return
			}
			buf := make([]byte, 0, completionSlotBytes)
			if _, _, takeErr := waiter.TakeCompletionInto(buf); takeErr != nil {
				errCh <- fmt.Errorf("group %d take: %w", i, takeErr)
				return
			}
			if registry.GroupHasPendingProposals(group) {
				errCh <- fmt.Errorf("group %d retained pending proposal after settlement", i)
				return
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	for i := 0; i < groups; i++ {
		if relErr := registry.releaseAppliedSource(owners[i], tokens[i]); relErr != nil {
			t.Fatalf("group %d release: %v", i, relErr)
		}
	}
	if got := registry.Stats(); got.OutstandingGroups != 0 || got.OutstandingIdentities != 0 || got.LiveSourceOwners != 0 {
		t.Fatalf("stats after release = %+v", got)
	}
	if err := registry.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := registry.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	group0 := owners[0].Group
	if _, enqErr := registry.Enqueue(&shardedNoopHost{registry: registry}, group0, encodeTestCommand(t, testCommand(group0, 99, 1))); !errors.Is(enqErr, ErrRegistryClosed) {
		t.Fatalf("enqueue after close = %v, want ErrRegistryClosed", enqErr)
	}
}

func BenchmarkRegistryShardedMultiGroupParallel(b *testing.B) {
	const groups = 64
	for _, procs := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("procs=%d", procs), func(b *testing.B) {
			prev := runtime.GOMAXPROCS(procs)
			defer runtime.GOMAXPROCS(prev)

			registry, err := NewRegistry(testShardedRegistryLimits(groups))
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = registry.Close() }()

			type groupFixture struct {
				group raftmember.GroupKey
				owner raftmember.AppliedSourceOwner
				token raftmember.AppliedSourceToken
				host  shardedNoopHost
				data  []byte
				batch testAppliedBatch
			}
			fixtures := make([]groupFixture, groups)
			for i := 0; i < groups; i++ {
				group := testGroup(byte(i + 1))
				owner := raftmember.AppliedSourceOwner{
					Group:                group,
					AllocationGeneration: 1,
					MemberID:             uint64(i + 1),
					StoreID:              [16]byte{byte(i + 1), 0x77},
					NodeIncarnation:      1,
				}
				token, claimErr := registry.claimAppliedSource(owner)
				if claimErr != nil {
					b.Fatal(claimErr)
				}
				data := encodeTestCommand(b, testCommand(group, byte(i+1), 1))
				batch := newTestAppliedBatch(group, 10, 1, data)
				batch.source.AllocationGeneration = owner.AllocationGeneration
				batch.source.MemberID = owner.MemberID
				batch.source.StoreID = owner.StoreID
				batch.source.NodeIncarnation = owner.NodeIncarnation
				batch.lookups[0].lookup = testCompletion(b, group, data, 10)
				fixtures[i] = groupFixture{
					group: group,
					owner: owner,
					token: token,
					host:  shardedNoopHost{registry: registry, owner: owner, token: token},
					data:  data,
					batch: batch,
				}
			}
			defer func() {
				for i := range fixtures {
					_ = registry.releaseAppliedSource(fixtures[i].owner, fixtures[i].token)
				}
			}()

			var workerSeq atomic.Uint64
			b.SetParallelism(1)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				id := int(workerSeq.Add(1)-1) % groups
				fix := &fixtures[id]
				shard := registry.shardForGroup(fix.group)
				buf := make([]byte, 0, completionSlotBytes)
				for pb.Next() {
					waiter, enqErr := registry.Enqueue(&fix.host, fix.group, fix.data)
					if enqErr != nil {
						b.Error(enqErr)
						return
					}
					if settleErr := settleAppliedBatchOwned(shard, fix.batch, fix.token); settleErr != nil {
						b.Error(settleErr)
						return
					}
					if _, _, takeErr := waiter.TakeCompletionInto(buf[:0]); takeErr != nil {
						b.Error(takeErr)
						return
					}
				}
			})
		})
	}
}
