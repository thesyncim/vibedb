package raftservice

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func TestRF3ExecutionPinScanIsLeaderOnlyAndRecoveryAuthorized(t *testing.T) {
	cluster := newTransactionRF3Cluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := cluster.owners[0].Campaign(ctx, cluster.group); err != nil {
		t.Fatal(err)
	}
	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.group)
	state := mustRF3State(t, ctx, cluster.owners[leader], cluster.group)
	request := ExecutionPinScanRequest{
		Fence: state.Fence(), Capability: serviceauthz.CapabilityTransactionRecovery,
		Limit: 4, MinimumApplied: max(uint64(1), state.Status.Applied),
	}
	for _, capability := range []serviceauthz.Capability{
		serviceauthz.CapabilityExecutionPin,
		serviceauthz.CapabilityRequestLedger,
		serviceauthz.CapabilityDataRead,
		serviceauthz.CapabilityExecutionPin | serviceauthz.CapabilityTransactionRecovery,
	} {
		denied := request
		denied.Capability = capability
		if result, lease, err := cluster.owners[leader].ScanExecutionPins(ctx, denied); !errors.Is(err, ErrTransactionRecoveryUnauthorized) ||
			lease != nil || len(result.Records) != 0 {
			t.Fatalf("capability %x scan=%+v lease=%T err=%v", capability, result, lease, err)
		}
	}
	for _, limit := range []int{0, replicatedstate.MaxExecutionPinActiveScanRows + 1} {
		bad := request
		bad.Limit = limit
		if _, lease, err := cluster.owners[leader].ScanExecutionPins(ctx, bad); !errors.Is(err, ErrInvalidOwner) || lease != nil {
			t.Fatalf("limit %d err=%v", limit, err)
		}
	}
	result, lease, err := cluster.owners[leader].ScanExecutionPins(ctx, request)
	if err != nil || lease == nil || result.Applied < request.MinimumApplied ||
		len(result.Records) != 0 || result.Next != (executionpin.PinID{}) {
		t.Fatalf("leader scan=%+v lease=%T err=%v", result, lease, err)
	}
	lease.Release()

	follower := (leader + 1) % len(cluster.owners)
	followerRequest := request
	followerRequest.Fence = mustRF3State(t, ctx, cluster.owners[follower], cluster.group).Fence()
	if result, lease, err := cluster.owners[follower].ScanExecutionPins(ctx, followerRequest); !errors.Is(err, raftmodel.ErrNotLeader) ||
		lease != nil || len(result.Records) != 0 {
		t.Fatalf("follower scan=%+v lease=%T err=%v", result, lease, err)
	}
	for index := range cluster.owners {
		if index != leader {
			cluster.stop(t, index)
		}
	}
	isolated, cancelRead := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelRead()
	// As for the route-gate read, an isolated leader either exhausts the read
	// deadline or observes its quorum-loss stepdown; neither completes.
	if result, lease, err := cluster.owners[leader].ScanExecutionPins(isolated, request); (!errors.Is(err, context.DeadlineExceeded) &&
		!errors.Is(err, raftmodel.ErrReadLeadershipLost) && !errors.Is(err, raftmodel.ErrNotLeader)) ||
		lease != nil || len(result.Records) != 0 {
		t.Fatalf("isolated scan=%+v lease=%T err=%v", result, lease, err)
	}
	if owner := cluster.owners[leader]; owner.pendingReadItems.Load() != 0 || owner.pendingReadBytes.Load() != 0 {
		t.Fatal("scan leaked pending-read budget")
	}
}
