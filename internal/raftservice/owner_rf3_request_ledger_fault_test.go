package raftservice_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// A gateway lost right after one wave's PutPending, Advance, or payload
// cleanup applied leaves the wave's ledger rows at exactly that cut. A
// replacement gateway resumes the request from it: a wave lost after
// PutPending proposes its participant command and advances, one lost after
// Advance moves on from the settled continuation and cleans up the payload,
// and one lost after cleanup starts the next wave.
func TestTwoGatewayDurableSQLRF3RecoversUnfinishedWaveWithDefaultPinSpan(t *testing.T) {
	for _, lost := range []struct {
		name      string
		operation requestledger.Operation
	}{
		{"after PutPending", requestledger.OperationPutPending},
		{"after Advance", requestledger.OperationAdvance},
		{"after payload cleanup", requestledger.OperationCleanupPayload},
	} {
		t.Run(lost.name, func(t *testing.T) { testTwoGatewayRecoversUnfinishedWave(t, lost.operation) })
	}
}

func testTwoGatewayRecoversUnfinishedWave(t *testing.T, lost requestledger.Operation) {
	cluster := newMultiGroupRF3Cluster(t, multiGroupRF3MaxGroups)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	for group := range cluster.groupCount {
		if err := cluster.owners[0].Campaign(ctx, cluster.groups[group].key); err != nil {
			t.Fatal(err)
		}
		waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	}
	fixture := multiGroupRF3DurableCatalog(t, cluster)
	// Permit bounded production-style leader rediscovery during the many real
	// quorum rounds. The armed lost caller stays disconnected across every
	// attempt, so ordinary election retries cannot hide the intended fault.
	gatewayA := newMultiGroupRF3DurableGatewayWithAttempts(t, cluster, fixture.Snapshot, fixture.AckKey,
		serviceauthz.Authority{Node: [16]byte{0xa2}, Generation: 1}, 16)
	gatewayB := newMultiGroupRF3DurableGatewayWithAttempts(t, cluster, fixture.Snapshot, fixture.AckKey,
		serviceauthz.Authority{Node: [16]byte{0xb2}, Generation: 1}, 16)
	tenant := []byte("tenant")
	key := requestledger.RequestKey{
		Scope: requestledger.ScopeAuthenticated, TenantDigest: requestledger.Digest(sha256.Sum256(tenant)),
		Principal: requestledger.PrincipalID{0xc1}, Request: requestledger.RequestID{0xd2},
		IssuerEpoch: 11, IssuerSequence: 1, IssuerLane: requestledger.IssuerLane{0xe1},
	}
	ctx = multiGroupRF3DurableCallerContext(t, ctx, key, cluster.route(0).Command.ActivePolicyGeneration)
	point, err := requestledger.Home(key)
	if err != nil {
		t.Fatal(err)
	}
	home, _, ok := gatewayA.topology.Lookup(point)
	if !ok {
		t.Fatal("missing ledger home")
	}
	highwater, err := requestledger.NewIssuerHighwater(key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = gatewayA.ledger.ApplyCAS(ctx, home, key, gateway.DurableRequestLifecycleCAS{
		Operation: requestledger.OperationOpenIssuerLane, Revision: 1, IssuerOpen: highwater,
	}); err != nil {
		t.Fatal(err)
	}
	queries := []gateway.Query{
		{SQL: `INSERT INTO orders_a VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"unfinished-a","group":0}`)}},
		{SQL: `INSERT INTO orders_b VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"unfinished-b","group":1}`)}},
	}
	// A lawful election can also occur during the many durable recovery
	// rounds. Resume only that explicit availability failure with the exact
	// same request identity and queries, under the original bounded context.
	// The injected disconnected caller must return immediately, and every
	// other error remains a test failure.
	execute := func(client multiGroupRF3DurableGateway, removed map[int]bool) (gateway.DurableSQLRequestResult, error) {
		for {
			result, err := client.sql.Execute(ctx, key, tenant, queries)
			if !errors.Is(err, gateway.ErrReplicatedLeader) || client.client.callerDisconnected() || ctx.Err() != nil {
				return result, err
			}
			waitRequestLedgerRF3GroupsReady(t, ctx, cluster, removed)
		}
	}
	// Lose the caller after the selected wave step applied, before a
	// terminal result exists. The replacement has a distinct controller and no
	// copy of the old gateway's journals. No unrelated workload advances leases.
	waitRequestLedgerRF3GroupsReady(t, ctx, cluster, nil)
	gatewayA.client.armLostResponse(lost)
	_, err = execute(gatewayA, nil)
	if err == nil || !gatewayA.client.callerDisconnected() {
		gatewayA.client.logRecentSettlements(t)
		t.Fatalf("did not lose unfinished caller: %v", err)
	}
	isolated := gatewayA.client.hiddenMember
	removed := map[int]bool{isolated: true}
	for group := range cluster.groupCount {
		if err := cluster.owners[(isolated+1)%multiGroupRF3Voters].Campaign(ctx, cluster.groups[group].key); err != nil {
			t.Fatal(err)
		}
		waitRF3Leader(t, ctx, cluster.owners[:], removed, cluster.groups[group].key)
	}
	waitRequestLedgerRF3GroupsReady(t, ctx, cluster, removed)
	head, err := gatewayB.ledger.ReadRow(ctx, home, gateway.DurableRequestLifecycleRead{
		Key: key, Kind: replicatedstate.RequestLedgerReadHead, MinimumApplied: 1,
	})
	if err != nil || !head.Found || head.Head.Phase != requestledger.PhaseSealed {
		t.Fatalf("fault must leave a sealed unfinished request: %+v err=%v", head, err)
	}
	recovered, err := execute(gatewayB, removed)
	if err != nil || recovered.Result == nil || recovered.TerminalRevision == 0 ||
		recovered.Result.RowsAffected != 2 || recovered.Result.ShardsFanned != 2 {
		gatewayB.client.logRecentSettlements(t)
		t.Fatalf("replacement unfinished recovery=%+v err=%v", recovered, err)
	}
	replayed, found, err := gatewayB.sql.Replay(ctx, recovered.Key)
	if err != nil || !found || replayed.ResultDigest != recovered.ResultDigest || replayed.AckToken != recovered.AckToken {
		t.Fatalf("replacement exact terminal replay=%+v found=%t err=%v", replayed, found, err)
	}
}

// The gateway is intended to lose the explicitly selected committed response.
// A status-only election observation can precede the
// leader's first committed entry reaching the other voters, particularly
// while strict-allocation tests compete for disk time. Verify every group in
// one readiness pass so an unrelated startup election cannot consume the
// caller before its armed fault. This advances no request or lease state.
func waitRequestLedgerRF3GroupsReady(t testing.TB, ctx context.Context, cluster *multiGroupTransactionRF3Cluster, removed map[int]bool) {
	t.Helper()
	for ctx.Err() == nil {
		var leaders [multiGroupRF3MaxGroups]int
		var terms [multiGroupRF3MaxGroups]uint64
		ready := true
		for group := range cluster.groupCount {
			key := cluster.groups[group].key
			leader := waitRF3Leader(t, ctx, cluster.owners[:], removed, key)
			state, err := cluster.owners[leader].Probe(ctx, key)
			if err != nil || state.Status.LeaderID != state.Status.MemberID || state.Status.Commit <= 1 {
				ready = false
				break
			}
			leaders[group], terms[group] = leader, state.Status.Term
			for member, owner := range cluster.owners {
				if removed[member] {
					continue
				}
				voter, err := owner.Probe(ctx, key)
				if err != nil || voter.Status.LeaderID != state.Status.MemberID ||
					voter.Status.Term != state.Status.Term || voter.Status.Applied < state.Status.Commit {
					ready = false
					break
				}
			}
			if !ready {
				break
			}
		}
		if ready {
			for group := range cluster.groupCount {
				state, err := cluster.owners[leaders[group]].Probe(ctx, cluster.groups[group].key)
				if err != nil || state.Status.MemberID != state.Status.LeaderID || state.Status.Term != terms[group] {
					ready = false
					break
				}
			}
			if ready {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("request-ledger RF3 group readiness: %v", context.Cause(ctx))
}

func TestRequestLedgerRF3LostCallerStaysDisconnectedAcrossRetries(t *testing.T) {
	client := &multiGroupRequestLedgerRF3RoundTripper{hiddenMember: -1}
	client.armLostResponse(requestledger.OperationCreate)
	trace := multiGroupRequestLedgerRF3Trace{member: 1, operation: requestledger.OperationCreate}
	if client.recordProposal(trace, &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedNotLeader}) || client.callerDisconnected() {
		t.Fatal("fault fired before committed response")
	}
	other := trace
	other.operation = requestledger.OperationOpenIssuerLane
	if client.recordProposal(other, &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedCompletion}) || client.callerDisconnected() {
		t.Fatal("fault fired on another operation")
	}
	if !client.recordProposal(trace, &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedCompletion}) || !client.callerDisconnected() {
		t.Fatal("lost committed response did not disconnect caller")
	}
	// No cluster is installed: every production retry must fail before touching
	// another endpoint, rather than silently resolving the simulated lost call.
	for range 8 {
		if response, err := client.DoReplicated(context.Background(), gateway.ReplicatedEndpoint{}, nil); response != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("disconnected retry reached cluster: %v %v", response, err)
		}
	}
	client.reconnectCaller()
	if client.callerDisconnected() || client.recordProposal(trace, &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedCompletion}) {
		t.Fatal("explicit reconnect reinjected already-consumed fault")
	}
	if client.hiddenMember != 1 {
		t.Fatal("lost original committing member")
	}
}

func TestRequestLedgerRF3NativeDiagnosticsRetainBoundedRecentResults(t *testing.T) {
	client := &multiGroupRequestLedgerRF3RoundTripper{}
	const count = 3*multiGroupRF3NativeTraceLimit + 5
	for index := 0; index < count; index++ {
		response := &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedNotLeader, HasState: true, ReadApplied: uint64(index),
			State: shardservice.ReplicatedMemberState{
				LeaderID: 2, Applied: uint64(index), Commit: uint64(index + 1),
				Fence: shardservice.ReplicatedFence{Term: 3},
			},
		}
		client.recordNativeResult(2, 1, shardservice.ReplicatedRequestLedgerRead, response, io.ErrUnexpectedEOF)
		response.State.Applied = 0 // Recorded metadata must not alias the response.
	}
	if client.nativeCount != multiGroupRF3NativeTraceLimit || client.nativeNext != count%multiGroupRF3NativeTraceLimit {
		t.Fatalf("unbounded native diagnostics count=%d next=%d", client.nativeCount, client.nativeNext)
	}
	for ordinal := 0; ordinal < client.nativeCount; ordinal++ {
		index := (client.nativeNext - client.nativeCount + ordinal + len(client.nativeTrace)) % len(client.nativeTrace)
		trace := client.nativeTrace[index]
		want := uint64(count - multiGroupRF3NativeTraceLimit + ordinal)
		if trace.group != 2 || trace.member != 1 || trace.operation != shardservice.ReplicatedRequestLedgerRead ||
			trace.kind != shardservice.ReplicatedNotLeader || !trace.hasState || trace.leader != 2 || trace.term != 3 ||
			trace.applied != want || trace.commit != want+1 || trace.readApplied != want || !errors.Is(trace.err, io.ErrUnexpectedEOF) {
			t.Fatalf("diagnostic ordinal=%d trace=%+v want_applied=%d", ordinal, trace, want)
		}
	}
	client.recordNativeResult(2, 1, shardservice.ReplicatedProbe, nil, io.ErrUnexpectedEOF)
	last := client.nativeTrace[(client.nativeNext-1+len(client.nativeTrace))%len(client.nativeTrace)]
	if last.hasState || last.kind != 0 || last.applied != 0 || !errors.Is(last.err, io.ErrUnexpectedEOF) {
		t.Fatalf("failed native probe inherited a successful response: %+v", last)
	}
}

func TestRequestLedgerRF3SequenceFixtureFitsOrdinaryCapacity(t *testing.T) {
	key1, key2 := multiGroupRF3RequestKey(1, 0x81), multiGroupRF3RequestKey(2, 0x82)
	head1, head2 := multiGroupRF3RequestHead(t, key1), multiGroupRF3RequestHead(t, key2)
	highwater, err := requestledger.NewIssuerHighwater(key1)
	if err != nil {
		t.Fatal(err)
	}
	lane, err := requestledger.AppendIssuerHighwater(nil, highwater)
	if err != nil {
		t.Fatal(err)
	}
	consumed := uint64(len(requestledger.AppendIssuerHighwaterKey(nil, highwater.Home, highwater.IssuerDigest)) + len(lane))
	defaultConsumed := consumed
	for _, head := range []requestledger.HeadRecord{head1, head2} {
		raw, encodeErr := requestledger.AppendHead(nil, head)
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		if _, openErr := requestledger.OpenHead(raw); openErr != nil {
			t.Fatal(openErr)
		}
		resident, reserved, reservationErr := requestledger.Reservation(head)
		if reservationErr != nil {
			t.Fatal(reservationErr)
		}
		consumed += resident + reserved
		defaults, defaultErr := requestledger.NewHeadWithContract(head.Key, head.RequestDigest, head.TerminalContractDigest, head.InlinePlan)
		if defaultErr != nil {
			t.Fatal(defaultErr)
		}
		resident, reserved, reservationErr = requestledger.Reservation(defaults)
		if reservationErr != nil {
			t.Fatal(reservationErr)
		}
		defaultConsumed += resident + reserved
	}
	const ordinary = multiGroupRF3LedgerCapacityBytes - multiGroupRF3LedgerCleanupReserveBytes
	if consumed > ordinary || defaultConsumed <= ordinary {
		t.Fatalf("fixture reservation=%d default=%d ordinary=%d", consumed, defaultConsumed, ordinary)
	}
	// Capacity correction must not bypass the contiguous issuer contract.
	if _, err := requestledger.AdmitIssuerSequence(highwater, key2, head2.RequestDigest, highwater.Revision+1); err == nil {
		t.Fatal("issuer gap accepted")
	}
	highwater, err = requestledger.AdmitIssuerSequence(highwater, key1, head1.RequestDigest, highwater.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := requestledger.AdmitIssuerSequence(highwater, key2, head2.RequestDigest, highwater.Revision+1); err != nil {
		t.Fatalf("contiguous second request rejected: %v", err)
	}
}

// The reply of a fused Create-and-Acquire is lost after it committed. The same
// gateway's retry builds the fused command again with a later lease expiry;
// the ledger answers it as Create's exact duplicate, so the retry's Begin
// costs one entry, and the gateway uses the pin the lost entry acquired as its
// own live lease. It opens no pin session and takes nothing over, and the
// request commits once.
func TestDurableSQLRF3LostCreateAcquireReplyRetriesOnItsOwnPin(t *testing.T) {
	cluster := newMultiGroupRF3Cluster(t, multiGroupRF3MaxGroups)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	for group := range cluster.groupCount {
		if err := cluster.owners[0].Campaign(ctx, cluster.groups[group].key); err != nil {
			t.Fatal(err)
		}
		waitRF3Leader(t, ctx, cluster.owners[:], nil, cluster.groups[group].key)
	}
	fixture := multiGroupRF3DurableCatalog(t, cluster)
	gatewayA := newMultiGroupRF3DurableGatewayWithAttempts(t, cluster, fixture.Snapshot, fixture.AckKey,
		serviceauthz.Authority{Node: [16]byte{0xa3}, Generation: 1}, 16)
	tenant := []byte("tenant")
	key := requestledger.RequestKey{
		Scope: requestledger.ScopeAuthenticated, TenantDigest: requestledger.Digest(sha256.Sum256(tenant)),
		Principal: requestledger.PrincipalID{0xc1}, Request: requestledger.RequestID{0xd3},
		IssuerEpoch: 11, IssuerSequence: 1, IssuerLane: requestledger.IssuerLane{0xe3},
	}
	ctx = multiGroupRF3DurableCallerContext(t, ctx, key, cluster.route(0).Command.ActivePolicyGeneration)
	point, err := requestledger.Home(key)
	if err != nil {
		t.Fatal(err)
	}
	home, _, ok := gatewayA.topology.Lookup(point)
	if !ok {
		t.Fatal("missing ledger home")
	}
	highwater, err := requestledger.NewIssuerHighwater(key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = gatewayA.ledger.ApplyCAS(ctx, home, key, gateway.DurableRequestLifecycleCAS{
		Operation: requestledger.OperationOpenIssuerLane, Revision: 1, IssuerOpen: highwater,
	}); err != nil {
		t.Fatal(err)
	}
	queries := []gateway.Query{
		{SQL: `INSERT INTO orders_a VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"lost-create-a","group":0}`)}},
		{SQL: `INSERT INTO orders_b VALUES (?)`, Class: gateway.ClassInteractive,
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"lost-create-b","group":1}`)}},
	}
	execute := func(removed map[int]bool) (gateway.DurableSQLRequestResult, error) {
		for {
			result, err := gatewayA.sql.Execute(ctx, key, tenant, queries)
			if !errors.Is(err, gateway.ErrReplicatedLeader) || gatewayA.client.callerDisconnected() || ctx.Err() != nil {
				return result, err
			}
			waitRequestLedgerRF3GroupsReady(t, ctx, cluster, removed)
		}
	}
	waitRequestLedgerRF3GroupsReady(t, ctx, cluster, nil)
	gatewayA.client.armLostResponse(requestledger.OperationCreateAcquireExecutionPin)
	if _, err = execute(nil); err == nil || !gatewayA.client.callerDisconnected() {
		gatewayA.client.logRecentSettlements(t)
		t.Fatalf("did not lose the Create-and-Acquire reply: %v", err)
	}
	isolated := gatewayA.client.hiddenMember
	removed := map[int]bool{isolated: true}
	for group := range cluster.groupCount {
		if err := cluster.owners[(isolated+1)%multiGroupRF3Voters].Campaign(ctx, cluster.groups[group].key); err != nil {
			t.Fatal(err)
		}
		waitRF3Leader(t, ctx, cluster.owners[:], removed, cluster.groups[group].key)
	}
	waitRequestLedgerRF3GroupsReady(t, ctx, cluster, removed)
	gatewayA.client.reconnectCaller()
	gatewayA.client.countedPinOperations()
	gatewayA.client.mu.Lock()
	traced := len(gatewayA.client.trace)
	gatewayA.client.mu.Unlock()
	recovered, err := execute(removed)
	if err != nil || recovered.Result == nil || recovered.TerminalRevision == 0 || recovered.Result.RowsAffected != 2 {
		gatewayA.client.logRecentSettlements(t)
		t.Fatalf("retry after the lost reply=%+v err=%v", recovered, err)
	}
	// The leader failover can outlast half the short initial term, so the
	// retry may renew its own lease; it never acquires or takes a pin over.
	if pins := gatewayA.client.countedPinOperations(); pins[executionpin.OperationAcquire] != 0 ||
		pins[executionpin.OperationRecover] != 0 {
		t.Fatalf("retry proposed pin-session commands %v instead of using the acquired pin", pins)
	}
	gatewayA.client.mu.Lock()
	var creates []multiGroupRequestLedgerRF3Trace
	for _, trace := range gatewayA.client.trace[traced:] {
		if trace.operation == requestledger.OperationCreate ||
			trace.operation == requestledger.OperationCreateAcquireExecutionPin {
			creates = append(creates, trace)
		}
	}
	gatewayA.client.mu.Unlock()
	if len(creates) != 1 || creates[0].operation != requestledger.OperationCreateAcquireExecutionPin ||
		creates[0].result.ResultCode != replicatedstate.ResultApplied || !creates[0].result.ExactDuplicate {
		t.Fatalf("the retry's Begin made %d Create entries (%+v), want one exact duplicate", len(creates), creates)
	}
	replayed, found, err := gatewayA.sql.Replay(ctx, recovered.Key)
	if err != nil || !found || replayed.ResultDigest != recovered.ResultDigest || replayed.AckToken != recovered.AckToken {
		t.Fatalf("exact terminal replay=%+v found=%t err=%v", replayed, found, err)
	}
}
