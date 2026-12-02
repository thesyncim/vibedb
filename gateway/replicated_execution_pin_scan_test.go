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

// scanPinClient serves one fixed active-pin page and records the scan
// request the executor sent.
type scanPinClient struct {
	route   ReplicatedRoute
	records []executionpin.Record
	scans   []shardservice.ReplicatedRequest
}

func (c *scanPinClient) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	state := shardservice.ReplicatedMemberState{Fence: shardservice.ReplicatedFence{
		Group: c.route.Group, AllocationGeneration: c.route.AllocationGeneration, Command: c.route.Command,
		MemberID: endpoint.Member, StoreID: endpoint.StoreID, NodeIncarnation: endpoint.NodeIncarnation, Term: 1,
	}, LeaderID: endpoint.Member, Applied: 10, Commit: 10, CheckpointApplied: 1}
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	case shardservice.ReplicatedExecutionPinScan:
		c.scans = append(c.scans, *request)
		value, err := shardservice.AppendReplicatedExecutionPinScanValue(nil,
			shardservice.ReplicatedExecutionPinScanValue{Records: c.records})
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedExecutionPinScanResult,
			HasState: true, State: state, ReadApplied: 10, Value: value}, err
	default:
		return nil, errors.New("unexpected request")
	}
}

func TestScannedExecutionPinRebuildsTheLedgerKeyOfItsRequest(t *testing.T) {
	key, program := durableLogicalStreamFixture(t, 3, 3)
	measurement, _ := durableLogicalStreamBuild(t, key, program)
	execution := typedExecutionFixture(t)
	if execution.Key != key {
		t.Fatal("typed execution fixture does not name the logical-stream request")
	}
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)

	// The original request creates its ledger head under the full key.
	ledger := newDurableFaultMemoryLedger()
	created, err := ledger.CreateSealed(t.Context(), execution.Home, key,
		program.Identity.CatalogGeneration, measurement.descriptor())
	if err != nil || created.State != DurableRequestLedgerSealed {
		t.Fatalf("create head=%+v err=%v", created, err)
	}

	// Its execution pin is acquired from the production binding.
	binding, err := BuildDurableRequestExecutionPinBinding(execution)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := executionpin.DerivePinID(binding)
	if err != nil {
		t.Fatal(err)
	}
	acquired := executionpin.Apply(executionpin.Record{}, false, executionpin.Command{
		Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
		AuthorityNode: executionpin.ID{7}, AuthorityGeneration: 1,
		NextController: executionpin.ID{7}, NextControllerEpoch: 1, NextLeaseExpiry: 100,
	}, 5, testPinClock(5), executionpin.Digest{1}, executionpin.Digest{2})
	if acquired.Reason != executionpin.ReasonApplied {
		t.Fatalf("acquire=%+v", acquired)
	}

	client := &scanPinClient{route: route, records: []executionpin.Record{acquired.Record}}
	executor, err := NewReplicatedExecutor(client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: [16]byte{7}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	page, err := executor.ScanExecutionPins(ctx, route, ReplicatedExecutionPinScan{Limit: 4, MinimumApplied: 1})
	if err != nil || len(page.Records) != 1 || page.Next != (executionpin.PinID{}) || page.Applied != 10 {
		t.Fatalf("scan page=%+v err=%v", page, err)
	}
	if len(client.scans) != 1 || client.scans[0].Capability != serviceauthz.CapabilityTransactionRecovery ||
		client.scans[0].ExecutionPinScan.Limit != 4 {
		t.Fatalf("scan request=%+v", client.scans)
	}

	rebuilt, err := DurableRequestLedgerKeyFromExecutionPin(page.Records[0])
	if err != nil || rebuilt != key {
		t.Fatalf("rebuilt key=%+v err=%v want=%+v", rebuilt, err, key)
	}
	home, err := requestledger.Home(rebuilt.RequestKey)
	if err != nil || home != execution.Home.Point {
		t.Fatalf("rebuilt key homes at %x, request homes at %x (%v)", home, execution.Home.Point, err)
	}
	keyDigest, err := requestledger.KeyDigest(rebuilt.RequestKey)
	if err != nil || [32]byte(keyDigest) != [32]byte(execution.Recipe.KeyDigest) {
		t.Fatalf("rebuilt key digest=%x want=%x (%v)", keyDigest, execution.Recipe.KeyDigest, err)
	}
	opened, err := ledger.Lookup(t.Context(), execution.Home, rebuilt)
	if err != nil || opened.State != DurableRequestLedgerSealed || opened.Revision != created.Revision ||
		opened.Digest != created.Digest || !equalDurableRequestDescriptor(opened.Plan, created.Plan) {
		t.Fatalf("rebuilt key opened %+v err=%v, created %+v", opened, err, created)
	}

	// A page for another group is refused rather than trusted.
	foreign := route
	foreign.Group.GroupID[0] ^= 0xff
	client.route = foreign
	if _, err = executor.ScanExecutionPins(ctx, foreign, ReplicatedExecutionPinScan{Limit: 4, MinimumApplied: 1}); err == nil {
		t.Fatal("scan accepted pins homed on another group")
	}
	for _, scan := range []ReplicatedExecutionPinScan{
		{Limit: 0, MinimumApplied: 1},
		{Limit: shardservice.MaxReplicatedExecutionPinScanRows + 1, MinimumApplied: 1},
		{Limit: 1},
	} {
		if _, err = executor.ScanExecutionPins(ctx, route, scan); !errors.Is(err, ErrReplicatedRoute) {
			t.Fatalf("scan %+v err=%v", scan, err)
		}
	}
}
