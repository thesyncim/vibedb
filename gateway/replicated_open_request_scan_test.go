package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// scanOpenRequestClient serves one fixed open-request page and records the
// scan request the executor sent.
type scanOpenRequestClient struct {
	route   ReplicatedRoute
	entries []requestledger.OpenRequest
	scans   []shardservice.ReplicatedRequest
}

func (c *scanOpenRequestClient) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	state := shardservice.ReplicatedMemberState{Fence: shardservice.ReplicatedFence{
		Group: c.route.Group, AllocationGeneration: c.route.AllocationGeneration, Command: c.route.Command,
		MemberID: endpoint.Member, StoreID: endpoint.StoreID, NodeIncarnation: endpoint.NodeIncarnation, Term: 1,
	}, LeaderID: endpoint.Member, Applied: 10, Commit: 10, CheckpointApplied: 1}
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	case shardservice.ReplicatedOpenRequestScan:
		c.scans = append(c.scans, *request)
		value, err := shardservice.AppendReplicatedOpenRequestScanValue(nil,
			shardservice.ReplicatedOpenRequestScanValue{Requests: c.entries})
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedOpenRequestScanResult,
			HasState: true, State: state, ReadApplied: 10, Value: value}, err
	default:
		return nil, errors.New("unexpected request")
	}
}

// replayPinRecorder stops at pin acquisition and records which request the
// service reached it for.
type replayPinRecorder struct {
	keys []DurableRequestLedgerKey
}

func (pins *replayPinRecorder) AcquireOrRecover(
	_ context.Context,
	execution DurableRequestTypedExecutionContext,
) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
	pins.keys = append(pins.keys, execution.Key)
	return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, errTypedServicePin
}

// TestScannedOpenRequestReplaysItsAbandonedHead abandons a request between
// Create and pin acquisition, where no execution pin exists to discover it.
// The open-request entry for its head is enough to replay it: the rebuilt
// key reopens the same head and resumes at the pin step without a second
// Create.
func TestScannedOpenRequestReplaysItsAbandonedHead(t *testing.T) {
	targets := durableFaultTargets(t)
	request := durableFaultRequest(t, targets)
	ledger := new(typedServiceLedger)
	pins := new(replayPinRecorder)
	service, err := newDurableRequestService(
		durableFaultTopology(t, targets), ledger, typedServiceRunnerStop{}, pins,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.Execute(t.Context(), request); !errors.Is(err, errTypedServicePin) {
		t.Fatalf("execute error=%v", err)
	}
	abandoned := ledger.head
	if ledger.applies != 1 || abandoned.Phase != requestledger.PhaseSealed || len(pins.keys) != 1 {
		t.Fatalf("applies=%d phase=%d pins=%d", ledger.applies, abandoned.Phase, len(pins.keys))
	}

	// The ledger group's scan projects the abandoned head.
	entry, err := requestledger.NewOpenRequest(abandoned)
	if err != nil {
		t.Fatal(err)
	}
	_, _, route := lifecycleRunnerFixture(t)
	client := &scanOpenRequestClient{route: route, entries: []requestledger.OpenRequest{entry}}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: [16]byte{7}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	identity := requestledger.Digest{0x91}
	page, err := executor.ScanOpenRequests(ctx, route, ReplicatedOpenRequestScan{
		RangeIdentity: identity, Limit: 4, MinimumApplied: 1,
	})
	if err != nil || len(page.Requests) != 1 || page.Requests[0] != entry ||
		page.Next != (requestledger.RequestKey{}) || page.Applied != 10 {
		t.Fatalf("scan page=%+v err=%v", page, err)
	}
	if len(client.scans) != 1 || client.scans[0].Capability != serviceauthz.CapabilityTransactionRecovery ||
		client.scans[0].OpenRequestScan.RangeIdentity != identity || client.scans[0].OpenRequestScan.Limit != 4 {
		t.Fatalf("scan request=%+v", client.scans)
	}

	rebuilt, err := DurableRequestLedgerKeyFromOpenRequest(page.Requests[0])
	if err != nil || rebuilt != request.Key {
		t.Fatalf("rebuilt key=%+v err=%v want=%+v", rebuilt, err, request.Key)
	}
	reads := ledger.reads
	if _, _, err = service.Replay(t.Context(), rebuilt); !errors.Is(err, errTypedServicePin) {
		t.Fatalf("replay error=%v", err)
	}
	if current, _ := requestledger.NewOpenRequest(ledger.head); ledger.applies != 1 || ledger.reads <= reads ||
		current != entry || len(pins.keys) != 2 || pins.keys[1] != request.Key {
		t.Fatalf("replay applies=%d reads=%d->%d pins=%+v head=%+v",
			ledger.applies, reads, ledger.reads, pins.keys, current)
	}

	// Refusals: a foreign-group page, a bad request, and an entry whose key is
	// not a durable ledger key.
	for _, scan := range []ReplicatedOpenRequestScan{
		{RangeIdentity: identity, Limit: 0, MinimumApplied: 1},
		{RangeIdentity: identity, Limit: shardservice.MaxReplicatedOpenRequestScanRows + 1, MinimumApplied: 1},
		{RangeIdentity: identity, Limit: 1},
		{Limit: 1, MinimumApplied: 1},
	} {
		if _, err = executor.ScanOpenRequests(ctx, route, scan); !errors.Is(err, ErrReplicatedRoute) {
			t.Fatalf("scan %+v err=%v", scan, err)
		}
	}
	unsequenced := entry
	unsequenced.Key.IssuerEpoch, unsequenced.Key.IssuerSequence, unsequenced.Key.IssuerLane = 0, 0, requestledger.IssuerLane{}
	if _, err = DurableRequestLedgerKeyFromOpenRequest(unsequenced); !errors.Is(err, ErrDurableRequestConflict) {
		t.Fatalf("unsequenced key err=%v", err)
	}
	// A page above the cursor's order is refused by the client check.
	client.entries = []requestledger.OpenRequest{entry}
	if _, err = executor.ScanOpenRequests(ctx, route, ReplicatedOpenRequestScan{
		RangeIdentity: identity, After: entry.Key, Limit: 4, MinimumApplied: 1,
	}); err == nil {
		t.Fatal("scan accepted an entry at or below its cursor")
	}
}
