package gateway

import (
	"context"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

type recoveryReadClient struct {
	states   map[string]shardservice.ReplicatedMemberState
	probes   [3]shardservice.ReplicatedResponse
	reply    shardservice.ReplicatedResponse
	requests int
	stale    bool
}

func (c *recoveryReadClient) DoReplicated(_ context.Context, ep ReplicatedEndpoint, r *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	if r.Operation == shardservice.ReplicatedProbe {
		return &c.probes[ep.Member-1], nil
	}
	if ep.Member != 2 || r.Capability != serviceauthz.CapabilityTransactionRecovery || r.Operation != shardservice.ReplicatedExecutionPinScan || r.Fence != c.states[ep.Address].Fence {
		return nil, ErrReplicatedRoute
	}
	c.requests++
	c.reply.ReadApplied = 8
	if c.stale && c.requests == 1 {
		c.reply.ReadApplied = 6
	}
	return &c.reply, nil
}
func recoveryReadFixture(t testing.TB) (*ReplicatedExecutor, ReplicatedRoute, *recoveryReadClient) {
	t.Helper()
	route, _, states := testReplicatedRouteCommand(t)
	value, err := shardservice.AppendReplicatedExecutionPinScanValue(nil, shardservice.ReplicatedExecutionPinScanValue{})
	if err != nil {
		t.Fatal(err)
	}
	c := &recoveryReadClient{states: states, reply: shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedExecutionPinScanResult, HasState: true, State: states["m2"], Value: value}}
	for i, ep := range route.Replicas {
		c.probes[i] = shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: states[ep.Address]}
	}
	e, err := NewReplicatedExecutor(c, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return e, route, c
}
func TestRecoveryReadScan(t *testing.T) {
	e, r, c := recoveryReadFixture(t)
	c.stale = true
	scan := ReplicatedExecutionPinScan{Limit: 1, MinimumApplied: 7}
	got, err := e.ScanExecutionPins(t.Context(), r, scan)
	if err != nil || got.Retries != 1 || got.Applied != 8 || c.requests != 2 {
		t.Fatal(got, err, c.requests)
	}
	c.reply.Kind = shardservice.ReplicatedRefusal
	c.reply.Refusal = shardservice.ReplicatedRefusalUnauthorized
	c.reply.Value = nil
	if _, err = e.ScanExecutionPins(t.Context(), r, scan); err == nil || c.requests != 3 {
		t.Fatal(err, c.requests)
	}
}
func BenchmarkRecoveryReadScan(b *testing.B) {
	e, r, _ := recoveryReadFixture(b)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := e.ScanExecutionPins(ctx, r, ReplicatedExecutionPinScan{Limit: 1, MinimumApplied: 7}); err != nil {
			b.Fatal(err)
		}
	}
}
