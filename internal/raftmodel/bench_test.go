package raftmodel

import (
	"testing"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func driveAllReadyTB(tb testing.TB, node *Node) {
	tb.Helper()
	for range 32 {
		hasReady, err := node.HasReady()
		if err != nil {
			tb.Fatalf("HasReady() error = %v", err)
		}
		if !hasReady {
			return
		}
		captured, err := node.CaptureReady()
		if err != nil || !captured {
			tb.Fatalf("CaptureReady() = %v, %v", captured, err)
		}
		if err := node.PersistReady(); err != nil {
			tb.Fatalf("PersistReady() error = %v", err)
		}
		if err := node.DrainMessages(func(*pb.Message) error { return nil }); err != nil {
			tb.Fatalf("DrainMessages() error = %v", err)
		}
		if err := node.InstallSnapshot(); err != nil {
			tb.Fatalf("InstallSnapshot() error = %v", err)
		}
		if err := applyCommittedForTest(node); err != nil {
			tb.Fatalf("applyCommittedForTest() error = %v", err)
		}
		if _, err := node.RecordReadStates(); err != nil {
			tb.Fatalf("RecordReadStates() error = %v", err)
		}
		if err := node.AdvanceReady(); err != nil {
			tb.Fatalf("AdvanceReady() error = %v", err)
		}
	}
	tb.Fatal("Ready processing did not quiesce")
}

func electLeaderTB(tb testing.TB) *Node {
	tb.Helper()
	node, _, _ := newTestNode(tb, 1, []uint64{1})
	if err := node.Campaign(); err != nil {
		tb.Fatal(err)
	}
	driveAllReadyTB(tb, node)
	return node
}

func TestNodeScalarStatusAndReadZeroAllocs(t *testing.T) {
	node := electLeaderTB(t)

	if allocs := testing.AllocsPerRun(1000, func() {
		node.observeCommitAdvancement()
	}); allocs != 0 {
		t.Fatalf("observeCommitAdvancement allocated %.1f times, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		_ = node.CurrentTermCommitted()
		_ = node.CurrentTermCommittedReadOnly()
		_ = node.PendingConfiguration()
		_ = node.PendingConfigurationReadOnly()
	}); allocs != 0 {
		t.Fatalf("scalar predicates allocated %.1f times, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if status := node.raw.ScalarStatus(); status.RaftState != raft.StateLeader {
			t.Fatalf("unexpected state %v", status.RaftState)
		}
	}); allocs != 0 {
		t.Fatalf("ScalarStatus allocated %.1f times, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		_, _ = node.Progress(1)
	}); allocs != 0 {
		t.Fatalf("Progress allocated %.1f times, want 0", allocs)
	}
}

func TestNodeProposeSmallAllocBudget(t *testing.T) {
	node := electLeaderTB(t)
	payload := []byte("small-payload-bytes-0123456789")
	// Warm up stamp projection and raftcore unstable.syncBase (AllocsPerRun(1)
	// invokes the closure twice back-to-back: once warm, once measured).
	if err := node.Propose(payload); err != nil {
		t.Fatal(err)
	}
	if err := node.Propose(payload); err != nil {
		t.Fatal(err)
	}
	driveAllReadyTB(t, node)

	var propAllocs float64
	for range 10 {
		propAllocs += testing.AllocsPerRun(1, func() {
			if err := node.Propose(payload); err != nil {
				t.Fatal(err)
			}
		})
		driveAllReadyTB(t, node)
	}
	// Only raftcore's single immutable entryInlineSlab allocates.
	if avg := propAllocs / 10; avg != 1 {
		t.Fatalf("leader Node.Propose(small) avg allocs = %.1f, want 1", avg)
	}

	var tickAllocs float64
	for range 10 {
		tickAllocs += testing.AllocsPerRun(1, func() {
			if _, err := node.ProposeClockTick(); err != nil {
				t.Fatal(err)
			}
		})
		driveAllReadyTB(t, node)
	}
	if avg := tickAllocs / 10; avg != 1 {
		t.Fatalf("leader Node.ProposeClockTick() avg allocs = %.1f, want 1", avg)
	}
}

func BenchmarkNodeLeaderProposeSmall(b *testing.B) {
	node := electLeaderTB(b)
	payload := []byte("small-payload-bytes-0123456789")
	if err := node.Propose(payload); err != nil {
		b.Fatal(err)
	}
	driveAllReadyTB(b, node)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := node.Propose(payload); err != nil {
			b.Fatal(err)
		}
		driveAllReadyTB(b, node)
	}
}

func BenchmarkNodeCurrentTermCommitted(b *testing.B) {
	node := electLeaderTB(b)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !node.CurrentTermCommittedReadOnly() {
			b.Fatal("expected current-term commit")
		}
	}
}
