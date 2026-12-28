package raftserve

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

type parallelBenchHost struct {
	registry *Registry
}

func (h *parallelBenchHost) EnqueueTrackedProposal(
	group raftmember.GroupKey,
	_ []byte,
	token multiraft.ProposalToken,
) error {
	h.registry.settleProposalAdmission(multiraft.ProposalAdmission{
		Group: group, Token: token, Admitted: true,
	})
	return nil
}

func BenchmarkRegistryParallelHotGroup(b *testing.B) {
	const workers = 64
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
		b.Fatal(err)
	}
	defer func() { _ = registry.Close() }()
	host := &parallelBenchHost{registry: registry}
	group := testGroup(77)

	cmds := make([][]byte, workers)
	batches := make([]testAppliedBatch, workers)
	for i := range workers {
		cmd := encodeTestCommand(b, testCommand(group, byte(1+(i%200)), uint64(2+i)))
		cmds[i] = cmd
		batch := newTestAppliedBatch(group, uint64(100+i), uint64(1+i), cmd)
		batch.lookups[0].lookup = testCompletion(b, group, cmd, uint64(100+i))
		batches[i] = batch
	}

	var seq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := int(seq.Add(1)-1) % workers
		cmd := cmds[id]
		batch := batches[id]
		result := make([]byte, 0, completionSlotBytes)
		for pb.Next() {
			w, err := registry.Enqueue(host, group, cmd)
			if err != nil {
				b.Fatalf("Enqueue: %v", err)
			}
			if err := unownedBatch(batch).settle(registry); err != nil {
				b.Fatalf("settle applied batch: %v", err)
			}
			got, _, err := w.TakeCompletionInto(result[:0])
			if err != nil {
				b.Fatalf("TakeCompletionInto: %v", err)
			}
			result = got[:0]
		}
	})
}

func BenchmarkRegistryParallelMultiGroup(b *testing.B) {
	const groups = 64
	registry, err := NewRegistry(testShardedRegistryLimits(groups))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = registry.Close() }()
	host := &parallelBenchHost{registry: registry}

	cmds := make([][]byte, groups)
	gkeys := make([]raftmember.GroupKey, groups)
	batches := make([]testAppliedBatch, groups)
	for i := range groups {
		g := testGroup(byte(i + 1))
		gkeys[i] = g
		cmd := encodeTestCommand(b, testCommand(g, 12, uint64(2+i)))
		cmds[i] = cmd
		batch := newTestAppliedBatch(g, uint64(100+i), uint64(1+i), cmd)
		batch.lookups[0].lookup = testCompletion(b, g, cmd, uint64(100+i))
		batches[i] = batch
	}

	var seq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		id := int(seq.Add(1)-1) % groups
		g := gkeys[id]
		cmd := cmds[id]
		batch := batches[id]
		result := make([]byte, 0, completionSlotBytes)
		for pb.Next() {
			w, err := registry.Enqueue(host, g, cmd)
			if err != nil {
				b.Fatalf("Enqueue: %v", err)
			}
			if err := unownedBatch(batch).settle(registry); err != nil {
				b.Fatalf("settle applied batch: %v", err)
			}
			got, _, err := w.TakeCompletionInto(result[:0])
			if err != nil {
				b.Fatalf("TakeCompletionInto: %v", err)
			}
			result = got[:0]
		}
	})
}

func TestRegistryGCScanCostNoMaps(t *testing.T) {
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
	defer func() { _ = registry.Close() }()
	var ms1, ms2 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms1)
	runtime.GC()
	runtime.ReadMemStats(&ms2)
	if ms2.LastGC < ms1.LastGC {
		t.Fatalf("unexpected GC stats: %+v %+v", ms1, ms2)
	}
	_ = fmt.Sprintf("pause=%d", ms2.PauseNs[(ms2.NumGC+255)%256])
}
