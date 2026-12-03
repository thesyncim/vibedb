package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// kernelPinClient serves one execution pin through the real transition
// kernel. Its commit clock is the test's fake wall clock, so every apply is
// judged on the clock the test sets.
type kernelPinClient struct {
	mu         sync.Mutex
	route      ReplicatedRoute
	record     executionpin.Record
	found      bool
	applied    uint64
	clock      int64
	operations [8]int
	reads      int
	// admit, when set, judges each proposal before it is applied, as the
	// shard's admission does: a nonzero refusal is answered instead of an
	// apply. It runs under the client's lock and may change the pin.
	admit func(c *kernelPinClient, nested executionpin.Command) shardservice.ReplicatedRefusalCode
	// unknown answers that many next proposals with an unknown outcome and
	// applies none of them, as a lost reply does.
	unknown int
}

func (c *kernelPinClient) setClock(wall int64) {
	c.mu.Lock()
	c.clock = wall
	c.mu.Unlock()
}

func (c *kernelPinClient) counts() [8]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.operations
}

func (c *kernelPinClient) pin() executionpin.Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.record
}

func (c *kernelPinClient) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	state := shardservice.ReplicatedMemberState{Fence: shardservice.ReplicatedFence{Group: c.route.Group, AllocationGeneration: c.route.AllocationGeneration, Command: c.route.Command, MemberID: endpoint.Member, StoreID: endpoint.StoreID, NodeIncarnation: endpoint.NodeIncarnation, Term: 1}, LeaderID: endpoint.Member, Applied: c.applied, Commit: c.applied, CheckpointApplied: 1}
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	case shardservice.ReplicatedExecutionPinRead:
		c.reads++
		value, err := shardservice.AppendReplicatedExecutionPinReadValue(nil, shardservice.ReplicatedExecutionPinReadValue{
			Found: c.found, Record: c.record, CommitClock: hlc.Timestamp{WallTime: c.clock},
		})
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedExecutionPinReadResult, HasState: true, State: state, ReadApplied: c.applied, Value: value}, err
	case shardservice.ReplicatedPropose:
	default:
		return nil, errors.New("unexpected operation")
	}
	command, err := replication.OpenCommand(request.Command)
	if err != nil {
		return nil, err
	}
	nested, err := command.OpenExecutionPin()
	if err != nil {
		return nil, err
	}
	authorityDigest, ok := replication.ExecutionPinAuthorityDigest(command)
	if !ok {
		return nil, errors.New("pin command without authority")
	}
	if c.unknown > 0 {
		c.unknown--
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedOutcomeUnknown, HasState: true, State: state}, nil
	}
	if c.admit != nil {
		if refusal := c.admit(c, nested); refusal != shardservice.ReplicatedRefusalNone {
			return &shardservice.ReplicatedResponse{
				Kind: shardservice.ReplicatedRefusal, Refusal: refusal, HasState: true, State: state,
			}, nil
		}
	}
	c.applied++
	c.operations[nested.Operation]++
	state.Applied, state.Commit = c.applied, c.applied
	transition := executionpin.Apply(c.record, c.found, nested, c.applied, hlc.Timestamp{WallTime: c.clock},
		executionpin.Digest(authorityDigest), executionpin.Digest(replicatedstate.LogicalCommandDigest(command)))
	code := uint32(replicatedstate.ResultIntentBusy)
	proof, err := executionpin.RefusalCompletion(nested.Operation)
	if transition.Reason == executionpin.ReasonApplied {
		c.record, c.found = transition.Record, true
		code = replicatedstate.ResultApplied
		proof, err = executionpin.CompletionFromApplied(nested, c.record, executionpin.Digest(authorityDigest), c.applied)
	}
	if err != nil {
		return nil, err
	}
	raw, err := executionpin.AppendCompletion(nil, proof)
	if err != nil {
		return nil, err
	}
	completion := replication.CompletionBytes{
		ClusterID: command.ClusterID, ClusterIncarnation: command.ClusterIncarnation, TopologyRecoveryEpoch: command.TopologyRecoveryEpoch,
		Distribution: command.Distribution, Shard: command.Shard, AllocationGeneration: command.AllocationGeneration, ShardIncarnation: command.ShardIncarnation, GroupID: command.GroupID,
		ReplicaSetVersion: command.ReplicaSetVersion, ActivePolicyGeneration: command.ActivePolicyGeneration, ProtectionEpoch: command.ProtectionEpoch, RoutingVersion: command.RoutingVersion, RouteGeneration: command.RouteGeneration,
		Tenant: command.Tenant, ClientID: command.ClientID, ClientEpoch: command.ClientEpoch, ClientSequence: command.ClientSequence, Fingerprint: command.Fingerprint, RetryHome: command.RetryHome, AppliedSequence: c.applied,
		ResultCode: code, ResultFormat: replicatedstate.ResultFormatExecutionPin, Storage: replication.CompletionInline,
		ResultLength: uint64(len(raw)), InlineResult: raw,
	}
	completion.ResultDigest = replication.CompletionResultDigest(completion.ResultCode, completion.ResultFormat, completion.InlineResult)
	encoded, err := replication.AppendCompletionBytes(nil, completion)
	if err != nil {
		return nil, err
	}
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedCompletion, HasState: true, State: state,
		RequestDigest: replicatedRequestDigest(request.Command), Completion: encoded,
		Outcome: raftserve.Outcome{
			Code: raftserve.OutcomeCompletion, AppliedIndex: c.applied,
			CompletionAppliedSequence: c.applied, CompletionBytes: len(encoded),
		},
	}, nil
}

// renewerFixture is one gateway's pin authority over the kernel client, with
// a fake wall clock shared by the gateway hint and the replicated clock.
type renewerFixture struct {
	execution DurableRequestTypedExecutionContext
	client    *kernelPinClient
	authority *NativeDurableRequestExecutionPinAuthority
	now       int64
}

func newRenewerFixture(t *testing.T) *renewerFixture {
	t.Helper()
	execution := typedExecutionFixture(t)
	_, _, route := lifecycleRunnerFixture(t)
	execution, _ = bindTypedExecutionPin(t, execution, route)
	f := &renewerFixture{execution: execution, client: &kernelPinClient{route: route, applied: 1}}
	executor, err := NewReplicatedExecutor(f.client, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session, err := NewNativeSession(NativeSessionOptions{Executor: executor, Route: route, Distribution: string(route.Distribution), Shard: string(route.Shard), Tenant: execution.Recipe.Tenant,
		ClientID: replication.ID128{3}, RetryHome: execution.Recipe.Identity.RetryHome, Resolver: BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityExecutionPin, ScopedCoordination: true})
	if err != nil {
		t.Fatal(err)
	}
	session.phase, session.epoch, session.nextSequence = nativeSessionActive, 1, 2
	principal := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
	f.authority, err = NewNativeDurableRequestExecutionPinAuthority(executor, pendingPinSessionFactory{session: session, principal: principal})
	if err != nil {
		t.Fatal(err)
	}
	f.authority.now = func() int64 { return f.now }
	f.advance(10 * time.Second)
	return f
}

func (f *renewerFixture) advance(to time.Duration) {
	f.now = int64(to)
	f.client.setClock(f.now)
}

func (f *renewerFixture) acquire(t *testing.T) DurableRequestTypedExecutionContext {
	t.Helper()
	route, acquire, lease, err := f.authority.AcquireOrRecover(t.Context(), f.execution)
	if err != nil {
		t.Fatal(err)
	}
	execution, err := BindDurableRequestExecutionPin(f.execution, route, acquire, lease)
	if err != nil {
		t.Fatal(err)
	}
	return execution
}

// pass runs one scheduler pass at the fixture's clock, renewing every hold
// that is due, and returns how many it renewed.
func (f *renewerFixture) pass() int {
	ready, _, _ := f.authority.renewer.collect(f.now)
	for _, hold := range ready {
		f.authority.renewer.renewOne(hold)
	}
	return len(ready)
}

// A request whose one wave is held longer than the whole lease term keeps
// its lease and its epoch: the gateway's renewal driver renews it on the
// request's own schedule, not at wave fence points. The pin starts on the
// short initial term and the first renewal extends it to the full term, with
// no takeover. Releasing the hold, as a finished or cancelled request does,
// stops renewals; the lease then lapses and the next acquisition recovers it
// with a new epoch.
func TestDurableRequestPinRenewerKeepsALongWaveLeaseUntilReleased(t *testing.T) {
	f := newRenewerFixture(t)
	execution := f.acquire(t)
	first := execution.ExecutionPinLease
	if first.ControllerEpoch != 1 || first.Revision != 1 || first.LeaseExpiry != uint64(15*time.Second) {
		t.Fatalf("acquired lease = %+v, want the 5 s initial term", first)
	}
	hold := f.authority.HoldExecutionPin()
	// Drive the scheduler by hand: mark it running so Update starts no
	// background loop.
	f.authority.renewer.running = true
	hold.Update(execution)

	// Nothing is due before half the 5 s initial term remains.
	f.advance(12 * time.Second)
	if renewed := f.pass(); renewed != 0 {
		t.Fatalf("renewed %d holds with more than half the initial term left", renewed)
	}
	// The first renewal asks for the full 20 s term.
	f.advance(12600 * time.Millisecond)
	if renewed := f.pass(); renewed != 1 {
		t.Fatalf("renewed %d holds once the initial lease was due", renewed)
	}
	if record := f.client.pin(); record.ControllerEpoch != 1 || record.LeaseRevision != 2 ||
		record.LeaseExpiry != uint64(12600*time.Millisecond+DurableRequestExecutionPinTerm) {
		t.Fatalf("first renewal = %+v, want the full term at the same epoch", record)
	}
	// Nothing is due before half the full term remains.
	f.advance(22 * time.Second)
	if renewed := f.pass(); renewed != 0 {
		t.Fatalf("renewed %d holds with more than half the full term left", renewed)
	}
	// The wave stays in flight from 10 s to 50 s, well past the initial 15 s
	// expiry and the full 20 s term.
	for _, at := range []time.Duration{22700 * time.Millisecond, 32800 * time.Millisecond, 42900 * time.Millisecond, 50 * time.Second} {
		f.advance(at)
		f.pass()
		record := f.client.pin()
		lease, ok := record.LeaseCertificate()
		if !ok || record.ControllerEpoch != 1 || !executionpin.LeaseLive(hlc.Timestamp{WallTime: f.now}, record.LeaseExpiry) ||
			executionpin.ValidateSideEffectFence(lease, record, f.client.applied, hlc.Timestamp{WallTime: f.now}) != nil {
			t.Fatalf("at %v the lease lapsed or changed epoch: %+v", at, record)
		}
	}
	counts := f.client.counts()
	if counts[executionpin.OperationAcquire] != 1 || counts[executionpin.OperationRecover] != 0 ||
		counts[executionpin.OperationRenew] != 4 {
		t.Fatalf("pin proposals = %v, want one acquire and four renewals", counts)
	}
	// When the wave resumes, the request's refresh finds its own live lease
	// at the same epoch and proposes nothing.
	resumed := f.acquire(t)
	if resumed.ExecutionPinLease.ControllerEpoch != 1 || resumed.ExecutionPinLease.Revision != 5 ||
		f.client.counts() != counts {
		t.Fatalf("resumed lease = %+v proposals = %v", resumed.ExecutionPinLease, f.client.counts())
	}

	// Release stops renewals: no later pass proposes anything.
	hold.Release()
	f.advance(62 * time.Second)
	if renewed := f.pass(); renewed != 0 || f.client.counts() != counts {
		t.Fatalf("released hold renewed: %d, proposals = %v", renewed, f.client.counts())
	}
	f.advance(100 * time.Second)
	f.pass()
	if f.client.counts() != counts {
		t.Fatalf("released hold renewed later: %v", f.client.counts())
	}
	// The lease has lapsed; the next acquisition recovers it with a new epoch.
	recovered := f.acquire(t)
	if recovered.ExecutionPinLease.ControllerEpoch != 2 || f.client.counts()[executionpin.OperationRecover] != 1 {
		t.Fatalf("recovered lease = %+v proposals = %v", recovered.ExecutionPinLease, f.client.counts())
	}
}

// An applied Acquire or Renew returns the lease from its own completion
// proof: the gateway reads the pin once before proposing and not again.
func TestDurableRequestPinTransitionReturnsItsProofLease(t *testing.T) {
	f := newRenewerFixture(t)
	execution := f.acquire(t)
	f.client.mu.Lock()
	reads := f.client.reads
	record := f.client.record
	f.client.mu.Unlock()
	if reads != 1 || execution.ExecutionPinLease != mustLease(t, record) {
		t.Fatalf("acquire read the pin %d times; lease %+v", reads, execution.ExecutionPinLease)
	}
	f.advance(13 * time.Second)
	lease, err := f.authority.RenewIfDue(t.Context(), execution)
	f.client.mu.Lock()
	reads = f.client.reads
	record = f.client.record
	f.client.mu.Unlock()
	if err != nil || reads != 2 || lease != mustLease(t, record) || lease.Revision != 2 {
		t.Fatalf("renewal read the pin %d times in all; lease %+v err %v", reads, lease, err)
	}
}

func mustLease(t *testing.T, record executionpin.Record) executionpin.LeaseCertificate {
	t.Helper()
	lease, ok := record.LeaseCertificate()
	if !ok {
		t.Fatal("record has no lease")
	}
	return lease
}

// A renewal that finds the lease already lapsed does not resurrect it: the
// driver drops the hold and leaves the takeover, with its new epoch, to the
// request's next acquisition.
func TestDurableRequestPinRenewerDropsALapsedLease(t *testing.T) {
	f := newRenewerFixture(t)
	execution := f.acquire(t)
	hold := f.authority.HoldExecutionPin()
	f.authority.renewer.running = true
	hold.Update(execution)
	f.advance(31 * time.Second) // past the 30 s expiry
	if renewed := f.pass(); renewed != 1 {
		t.Fatalf("renewal rounds = %d", renewed)
	}
	if counts := f.client.counts(); counts[executionpin.OperationRenew] != 0 || counts[executionpin.OperationRecover] != 0 {
		t.Fatalf("lapsed lease renewed or recovered by the driver: %v", counts)
	}
	f.authority.renewer.mu.Lock()
	held := len(f.authority.renewer.holds)
	f.authority.renewer.mu.Unlock()
	if held != 0 {
		t.Fatal("driver kept renewing a lapsed lease")
	}
	if recovered := f.acquire(t); recovered.ExecutionPinLease.ControllerEpoch != 2 {
		t.Fatalf("lapsed lease fallback = %+v", recovered.ExecutionPinLease)
	}
	hold.Release()
}

// The scheduler goroutine runs only while some pin is held and exits once
// the last hold is released.
func TestDurableRequestPinRenewerStopsWhenNothingIsHeld(t *testing.T) {
	f := newRenewerFixture(t)
	execution := f.acquire(t)
	hold := f.authority.HoldExecutionPin()
	hold.Update(execution)
	renewer := f.authority.renewer
	renewer.mu.Lock()
	running := renewer.running
	renewer.mu.Unlock()
	if !running {
		t.Fatal("holding a pin did not start the renewal driver")
	}
	hold.Release()
	deadline := time.Now().Add(5 * time.Second)
	for {
		renewer.mu.Lock()
		running = renewer.running
		renewer.mu.Unlock()
		if !running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("renewal driver kept running with nothing held")
		}
		time.Sleep(time.Millisecond)
	}
	if counts := f.client.counts(); counts[executionpin.OperationRenew] != 0 {
		t.Fatalf("driver renewed a lease that was not due: %v", counts)
	}
}
