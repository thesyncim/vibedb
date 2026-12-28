package multiraft

import (
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

func TestExecutionLanesMeshCrossLaneRouting(t *testing.T) {
	set, err := NewExecutionLanes(4, testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer set.Close()

	src := runtimeForLane(t, set, 0, 1)
	dst := runtimeForLane(t, set, 2, 17)
	if err := set.addRuntime(src); err != nil {
		t.Fatal(err)
	}
	if err := set.addRuntime(dst); err != nil {
		t.Fatal(err)
	}
	// Drain initial idle probes.
	_, _, _ = set.RunOne(0)
	_, _, _ = set.RunOne(2)

	owner0, err := set.OwnerLane(0)
	if err != nil {
		t.Fatal(err)
	}
	owner2, err := set.OwnerLane(2)
	if err != nil {
		t.Fatal(err)
	}

	owner2.SetSleeping(true)
	if owner2.MeshPending() != 0 {
		t.Fatalf("pending = %d, want 0", owner2.MeshPending())
	}

	sent, err := owner0.RouteTick(dst.identity.Group)
	if err != nil || !sent {
		t.Fatalf("RouteTick = (%t, %v), want (true, nil)", sent, err)
	}
	select {
	case <-owner2.AsyncNotify():
	case <-time.After(time.Second):
		t.Fatal("sleeping target lane was not woken by cross-lane RouteTick")
	}
	owner2.SetSleeping(false)

	if owner2.MeshPending() != 1 {
		t.Fatalf("pending after RouteTick = %d, want 1", owner2.MeshPending())
	}
	progress, done, err := owner2.RunOne()
	if err != nil || !done || progress.Kind != ProgressTick || progress.Group != dst.identity.Group {
		t.Fatalf("RunOne after RouteTick = (%+v, %t, %v)", progress, done, err)
	}
	if owner2.MeshPending() != 0 {
		t.Fatalf("pending after drain = %d, want 0", owner2.MeshPending())
	}

	from, to, term := dst.identity.MemberID+1, dst.identity.MemberID, uint64(1)
	msg := &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: &from, To: &to, Term: &term}
	if sent, err := owner0.RouteMessage(dst.identity.Group, msg, raftmember.QuiescenceMarker{}); err != nil || !sent {
		t.Fatalf("RouteMessage = (%t, %v), want (true, nil)", sent, err)
	}
	progress, done, err = owner2.RunOne()
	if err != nil || !done || progress.Kind != ProgressMessage || progress.Group != dst.identity.Group {
		t.Fatalf("RunOne after RouteMessage = (%+v, %t, %v)", progress, done, err)
	}

	if sent, err := owner0.RouteCampaign(dst.identity.Group); err != nil || !sent {
		t.Fatalf("RouteCampaign = (%t, %v), want (true, nil)", sent, err)
	}
	progress, done, err = owner2.RunOne()
	if err != nil || !done || progress.Kind != ProgressCampaign || progress.Group != dst.identity.Group {
		t.Fatalf("RunOne after RouteCampaign = (%+v, %t, %v)", progress, done, err)
	}

	if sent, err := owner0.RouteWake(dst.identity.Group); err != nil || !sent {
		t.Fatalf("RouteWake = (%t, %v), want (true, nil)", sent, err)
	}
	if _, _, err := owner2.RunOne(); err != nil {
		t.Fatalf("RunOne after RouteWake: %v", err)
	}
	if owner2.MeshPending() != 0 {
		t.Fatalf("pending after RouteWake drain = %d, want 0", owner2.MeshPending())
	}
}

func TestExecutionLanesMeshConcurrentBackpressureAndClose(t *testing.T) {
	set, err := NewExecutionLanes(4, testHostLimits())
	if err != nil {
		t.Fatal(err)
	}
	dst := runtimeForLane(t, set, 3, 29)
	if err := set.addRuntime(dst); err != nil {
		t.Fatal(err)
	}
	_, _, _ = set.RunOne(3)

	owner3, err := set.OwnerLane(3)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for srcIdx := range 3 {
		owner, err := set.OwnerLane(srcIdx)
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			for range 64 {
				_, _ = owner.RouteTick(dst.identity.Group)
			}
		})
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	for {
		select {
		case <-done:
			if err := set.Close(); err != nil {
				t.Fatal(err)
			}
			if owner3.MeshPending() != 0 {
				t.Fatalf("pending after Close = %d, want 0", owner3.MeshPending())
			}
			return
		default:
			_, _, _ = owner3.RunOne()
		}
	}
}
