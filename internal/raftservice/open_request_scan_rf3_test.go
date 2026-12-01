package raftservice_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// TestRF3OpenRequestScanIsLeaderOnlyAndRecoveryAuthorized creates real
// request heads on an RF3 ledger group and pages its open-request index
// through the owner: only the leader serves it, only under the
// transaction-recovery capability, and only for the group's range identity.
func TestRF3OpenRequestScanIsLeaderOnlyAndRecoveryAuthorized(t *testing.T) {
	cluster := newMultiGroupRF3Cluster(t, multiGroupRF3MaxGroups)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	group := multiGroupRF3LedgerGroup
	groupKey := cluster.groups[group].key
	if err := cluster.owners[0].Campaign(ctx, groupKey); err != nil {
		t.Fatal(err)
	}
	waitRF3Leader(t, ctx, cluster.owners[:], nil, groupKey)
	route := multiGroupRF3RequestLedgerRoute(cluster, group)
	holder, err := gateway.NewDurableRequestLedgerTopologyHolder(gateway.DurableRequestLedgerTopology{
		Generation: 1, Ranges: []gateway.DurableRequestLedgerRange{{Identity: route.RangeIdentity, Route: route}},
	})
	if err != nil {
		t.Fatal(err)
	}
	client := newMultiGroupRequestLedgerRF3RoundTripper(t, cluster)
	ledger := newMultiGroupRF3DurableLedger(t, client, serviceauthz.Authority{Node: [16]byte{0xa1}, Generation: 1})

	keys := []requestledger.RequestKey{multiGroupRF3RequestKey(1, 0x91), multiGroupRF3RequestKey(2, 0x92)}
	point, err := requestledger.Home(keys[0])
	if err != nil {
		t.Fatal(err)
	}
	home, _, ok := holder.Lookup(point)
	if !ok {
		t.Fatal("request-ledger topology did not cover the request home")
	}
	highwater, err := requestledger.NewIssuerHighwater(keys[0])
	if err != nil {
		t.Fatal(err)
	}
	opened, err := ledger.ApplyCAS(ctx, home, keys[0], gateway.DurableRequestLifecycleCAS{
		Operation: requestledger.OperationOpenIssuerLane, Revision: 1, IssuerOpen: highwater,
	})
	if err != nil || opened.Ledger.ResultCode != replicatedstate.ResultApplied {
		t.Fatalf("issuer open=%+v err=%v", opened, err)
	}
	var applied uint64
	want := make([]requestledger.OpenRequest, 0, len(keys))
	for _, key := range keys {
		head := multiGroupRF3RequestHead(t, key)
		created, err := ledger.ApplyCAS(ctx, home, key, gateway.DurableRequestLifecycleCAS{
			Operation: requestledger.OperationCreate, Revision: head.Revision, Head: head,
		})
		if err != nil || created.Ledger.ResultCode != replicatedstate.ResultApplied {
			t.Fatalf("create=%+v err=%v", created, err)
		}
		row, err := ledger.ReadRow(ctx, home, gateway.DurableRequestLifecycleRead{
			Key: key, Kind: replicatedstate.RequestLedgerReadHead, MinimumApplied: created.Applied,
		})
		if err != nil || !row.Found || row.Kind != replicatedstate.RequestLedgerReadHead {
			t.Fatalf("head read=%+v err=%v", row, err)
		}
		entry, err := requestledger.NewOpenRequest(row.Head)
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, entry)
		applied = created.Applied
	}
	slices.SortFunc(want, func(left, right requestledger.OpenRequest) int {
		order, _ := requestledger.CompareOpenRequestKeys(left.Key, right.Key)
		return order
	})
	waitRF3Applied(t, ctx, cluster.owners[:], nil, groupKey, applied)

	leader := waitRF3Leader(t, ctx, cluster.owners[:], nil, groupKey)
	state := mustRF3State(t, ctx, cluster.owners[leader], groupKey)
	request := raftservice.OpenRequestScanRequest{
		Fence: state.Fence(), Capability: serviceauthz.CapabilityTransactionRecovery,
		RangeIdentity: requestledger.Digest(route.RangeIdentity), Limit: 4, MinimumApplied: applied,
	}
	for _, capability := range []serviceauthz.Capability{
		serviceauthz.CapabilityRequestLedger,
		serviceauthz.CapabilityExecutionPin,
		serviceauthz.CapabilityDataRead,
		serviceauthz.CapabilityRequestLedger | serviceauthz.CapabilityTransactionRecovery,
	} {
		denied := request
		denied.Capability = capability
		if result, lease, err := cluster.owners[leader].ScanOpenRequests(ctx, denied); !errors.Is(err, raftservice.ErrTransactionRecoveryUnauthorized) ||
			lease != nil || len(result.Requests) != 0 {
			t.Fatalf("capability %x scan=%+v lease=%T err=%v", capability, result, lease, err)
		}
	}
	for _, limit := range []int{0, replicatedstate.MaxOpenRequestScanRows + 1} {
		bad := request
		bad.Limit = limit
		if _, lease, err := cluster.owners[leader].ScanOpenRequests(ctx, bad); !errors.Is(err, raftservice.ErrInvalidOwner) || lease != nil {
			t.Fatalf("limit %d err=%v", limit, err)
		}
	}
	foreign := request
	foreign.RangeIdentity[0] ^= 0xff
	if _, lease, err := cluster.owners[leader].ScanOpenRequests(ctx, foreign); !errors.Is(err, replicatedstate.ErrRequestLedgerRead) || lease != nil {
		t.Fatalf("foreign range identity err=%v", err)
	}

	// The leader pages the real index, one entry per page and all at once.
	for _, limit := range []int{1, 2, 3} {
		var got []requestledger.OpenRequest
		paged := request
		paged.Limit = limit
		for pages := 0; ; pages++ {
			if pages > len(want)+1 {
				t.Fatal("RF3 open-request scan did not terminate")
			}
			result, lease, err := cluster.owners[leader].ScanOpenRequests(ctx, paged)
			if err != nil || lease == nil || result.Applied < applied {
				t.Fatalf("leader scan limit %d=%+v lease=%T err=%v", limit, result, lease, err)
			}
			lease.Release()
			got = append(got, result.Requests...)
			if result.Next == (requestledger.RequestKey{}) {
				break
			}
			paged.After = result.Next
		}
		if !slices.Equal(got, want) {
			t.Fatalf("limit %d scanned %+v, want %+v", limit, got, want)
		}
	}

	follower := (leader + 1) % len(cluster.owners)
	followerRequest := request
	followerRequest.Fence = mustRF3State(t, ctx, cluster.owners[follower], groupKey).Fence()
	if result, lease, err := cluster.owners[follower].ScanOpenRequests(ctx, followerRequest); !errors.Is(err, raftmodel.ErrNotLeader) ||
		lease != nil || len(result.Requests) != 0 {
		t.Fatalf("follower scan=%+v lease=%T err=%v", result, lease, err)
	}
	cluster.network.isolate(leader)
	isolated, cancelRead := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelRead()
	// An isolated leader either exhausts the read deadline or observes its
	// quorum-loss stepdown; neither completes with a page.
	if result, lease, err := cluster.owners[leader].ScanOpenRequests(isolated, request); (!errors.Is(err, context.DeadlineExceeded) &&
		!errors.Is(err, raftmodel.ErrReadLeadershipLost) && !errors.Is(err, raftmodel.ErrNotLeader)) ||
		lease != nil || len(result.Requests) != 0 {
		t.Fatalf("isolated scan=%+v lease=%T err=%v", result, lease, err)
	}
	cluster.network.heal(leader)
}
