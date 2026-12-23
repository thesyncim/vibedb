package raftservice

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

func newBenchOwner(ingressCap int) *Owner {
	owner := &Owner{
		ingress: make(chan ownerRequest, ingressCap),
		done:    make(chan struct{}),
		state:   ownerRunning,
		limits: Limits{
			MaxIngressItems: ingressCap,
			MaxIngressBytes: 1 << 30,
		},
	}
	owner.stateAtomic.Store(uint32(ownerRunning))
	return owner
}

func TestOwnerPublishGateCloseStress(t *testing.T) {
	for range 25 {
		owner := newBenchOwner(4096)
		var wg sync.WaitGroup
		var stopped atomic.Bool
		for g := range 16 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				var slot ownerReplySlot
				req := ownerRequest{kind: requestKind(id % 4), reply: &slot}
				req.group.GroupID[0] = byte(id)
				for !stopped.Load() {
					err := owner.publish(req)
					if err == nil {
						<-owner.ingress
						owner.release(0)
					}
				}
			}(g)
		}
		time.Sleep(time.Millisecond)
		owner.mu.Lock()
		owner.state = ownerClosed
		owner.stateAtomic.Store(uint32(ownerClosed))
		close(owner.done)
		owner.mu.Unlock()
		owner.closePublishGate()
		stopped.Store(true)
		wg.Wait()
		if len(owner.ingress) != 0 {
			// Drain is expected to leave only items published before closePublishGate finished.
			for len(owner.ingress) > 0 {
				<-owner.ingress
			}
		}
		var slot ownerReplySlot
		if err := owner.publish(ownerRequest{reply: &slot}); err == nil {
			t.Fatal("publish succeeded after closePublishGate")
		}
	}
}

func TestRCUHotPathsZeroAllocsWarm(t *testing.T) {
	var watch LeaderWatch
	watch.Arm(func() {})
	var group raftmember.GroupKey
	group.GroupID[0] = 7
	status := raftmember.RuntimeStatus{LeaderID: 2, Term: 5}
	watch.observe(status, group)
	watchAllocs := testing.AllocsPerRun(200, func() {
		watch.observe(status, group)
	})
	if watchAllocs != 0 {
		t.Fatalf("warm LeaderWatch.observe allocs = %v, want 0", watchAllocs)
	}

	var local, p1, p2 rafttransport.NodeID
	local[0], p1[0], p2[0] = 1, 2, 3
	liveness := newPeerLiveness(local, 100*time.Millisecond, []rafttransport.NodeID{local, p1, p2}, nil)
	liveness.observe(p1, 1)
	liveAllocs := testing.AllocsPerRun(200, func() {
		liveness.observe(p1, 0)
	})
	if liveAllocs != 0 {
		t.Fatalf("warm peerLiveness.observe allocs = %v, want 0", liveAllocs)
	}

	owner := newBenchOwner(1024)
	var slot ownerReplySlot
	req := ownerRequest{kind: 1, reply: &slot}
	req.group.GroupID[0] = 3
	pubAllocs := testing.AllocsPerRun(200, func() {
		if err := owner.publish(req); err != nil {
			t.Fatal(err)
		}
		<-owner.ingress
		owner.release(0)
	})
	if pubAllocs != 0 {
		t.Fatalf("warm Owner.publish allocs = %v, want 0", pubAllocs)
	}
}

func BenchmarkOwnerPublishParallel(b *testing.B) {
	owner := newBenchOwner(65536)
	var drainDone atomic.Bool
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		for !drainDone.Load() || len(owner.ingress) > 0 {
			select {
			case <-owner.ingress:
				owner.release(0)
			default:
			}
		}
	}()
	defer func() {
		drainDone.Store(true)
		drainWG.Wait()
	}()
	b.ReportAllocs()
	var workerID atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		id := workerID.Add(1)
		var slot ownerReplySlot
		req := ownerRequest{kind: requestKind(id % 4), reply: &slot}
		req.group.GroupID[0] = byte(id)
		req.group.GroupID[15] = byte(id >> 8)
		for pb.Next() {
			if err := owner.publish(req); err == nil {
				continue
			}
		}
	})
}

func BenchmarkLeaderWatchObserveParallel(b *testing.B) {
	var watch LeaderWatch
	watch.Arm(func() {})
	var group raftmember.GroupKey
	group.GroupID[0] = 7
	status := raftmember.RuntimeStatus{LeaderID: 2, Term: 5}
	watch.observe(status, group)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			watch.observe(status, group)
		}
	})
}

func BenchmarkPeerLivenessSeenParallel(b *testing.B) {
	var local, p1, p2 rafttransport.NodeID
	local[0], p1[0], p2[0] = 1, 2, 3
	liveness := newPeerLiveness(local, 100*time.Millisecond, []rafttransport.NodeID{local, p1, p2}, nil)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if liveness.seen(p2) == nil {
				b.Fatal("nil peer")
			}
		}
	})
}
