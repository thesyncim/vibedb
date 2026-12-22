package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

// routeStepClient is one RF3 group whose replicas have applied command. A
// probe answers with that command; a read or proposal addressed to any other
// command is refused as a stale fence carrying it, exactly as a replica that
// applied an ownership step answers a gateway whose catalog predates it.
type routeStepClient struct {
	t         testing.TB
	mu        sync.Mutex
	group     ReplicatedRoute
	command   raftservice.CommandFence
	document  []byte
	probes    int
	reads     int
	proposals int
	refusals  int
	// lagging, when set, is a member that has not applied command yet and
	// still serves laggingCommand; leader names the member that leads.
	lagging        uint64
	laggingCommand raftservice.CommandFence
	leader         uint64
}

func (client *routeStepClient) roundTrips() int {
	client.mu.Lock()
	defer client.mu.Unlock()
	return client.probes + client.reads + client.proposals
}

func (client *routeStepClient) DoReplicated(
	_ context.Context, endpoint ReplicatedEndpoint, request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	client.mu.Lock()
	defer client.mu.Unlock()
	command, leader := client.command, client.leader
	if client.lagging != 0 && endpoint.Member == client.lagging {
		command = client.laggingCommand
	}
	if leader == 0 {
		leader = client.group.Replicas[0].Member
	}
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group: client.group.Group, AllocationGeneration: client.group.AllocationGeneration,
			Command: command, MemberID: endpoint.Member, StoreID: endpoint.StoreID,
			NodeIncarnation: endpoint.NodeIncarnation, Term: 1,
		},
		LeaderID: leader, Commit: 10, Applied: 10, CheckpointApplied: 10,
	}
	switch request.Operation {
	case shardservice.ReplicatedProbe:
		client.probes++
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedHandshake, HasState: true, State: state,
		}, nil
	case shardservice.ReplicatedReadLeader, shardservice.ReplicatedReadFollower:
		client.reads++
		if request.Fence.Command != command {
			client.refusals++
			return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal,
				Refusal: shardservice.ReplicatedRefusalStaleFence, HasState: true, State: state}, nil
		}
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedReadFound, HasState: true, State: state,
			ReadApplied: state.Applied, Value: client.document,
		}, nil
	}
	client.proposals++
	if request.Fence.Command != command {
		client.refusals++
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedRefusal,
			Refusal: shardservice.ReplicatedRefusalStaleFence, HasState: true, State: state}, nil
	}
	view, err := replication.OpenCommand(request.Command)
	if err != nil {
		return nil, err
	}
	control, err := distributedtxn.OpenReplicatedCommand(view.TransactionBytes())
	if err != nil {
		return nil, err
	}
	var result [36]byte
	result[0] = byte(distributedtxn.ReplicatedRoleTarget)
	result[1] = byte(distributedtxn.ReplicatedApplySingleTarget)
	result[2] = 3
	binary.LittleEndian.PutUint64(result[8:16], control.ExpectedRevision)
	binary.LittleEndian.PutUint64(result[16:24], 1)
	completionView := appendNativeTransactionCompletion(client.t, view, replicatedstate.ResultApplied, result[:])
	completion := bytes.Clone(completionView.Bytes())
	state.Commit, state.Applied, state.CheckpointApplied = 11, 11, 11
	return &shardservice.ReplicatedResponse{
		Kind: shardservice.ReplicatedCompletion, HasState: true, State: state,
		RequestDigest: replicatedRequestDigest(request.Command), Completion: completion,
		Outcome: raftserve.Outcome{
			Code: raftserve.OutcomeCompletion, AppliedIndex: 11,
			CompletionAppliedSequence: completionView.AppliedSequence, CompletionBytes: len(completion),
		},
	}, nil
}

// routeStepCatalogs returns the catalog before a split's ownership step, a
// later generation that does not change the shard's route, and the
// generation that publishes the step.
func routeStepCatalogs(t *testing.T) (before, unrelated, stepped *Snapshot) {
	t.Helper()
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	build := func(generation uint64, config distribution.ClusterConfig, descriptor ReplicatedShardDescriptor) *Snapshot {
		snapshot, err := NewSnapshotWithReplicatedTableMetadata(
			config, endpoints, generation, nil, nil, []ReplicatedShardDescriptor{descriptor},
			[]ReplicatedTableProfile{profile},
		)
		if err != nil {
			t.Fatal(err)
		}
		return snapshot
	}
	before = build(1, config, descriptor)
	unrelated = build(2, config, descriptor)
	steppedConfig := cloneConfig(config)
	shard, ok := steppedConfig.Manifests[0].ShardInfo(0)
	if !ok {
		t.Fatal("test manifest has no shard")
	}
	shard.Epoch++
	manifest, err := distribution.NewManifest(
		steppedConfig.Manifests[0].Distribution(), steppedConfig.Manifests[0].Version()+1,
		[]distribution.Shard{shard},
	)
	if err != nil {
		t.Fatal(err)
	}
	steppedConfig.Manifests[0] = manifest
	steppedDescriptor := descriptor
	steppedDescriptor.Command.OwnershipEpoch++
	steppedDescriptor.Command.RoutingVersion++
	steppedDescriptor.Command.RouteGeneration++
	return before, unrelated, build(3, steppedConfig, steppedDescriptor)
}

type routeStepFixture struct {
	holder   *CatalogHolder
	topology *DurableRequestLedgerTopologyHolder
	client   *routeStepClient
	executor *DurableSQLRequestExecutor
	ledger   *typedServiceLedger
	catalogs [3]*Snapshot
}

func newRouteStepFixture(t *testing.T, pins DurableRequestExecutionPinAuthority) *routeStepFixture {
	t.Helper()
	before, unrelated, stepped := routeStepCatalogs(t)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := stepped.ResolveReplicatedRoute("data", "all", replicas[:0])
	if !ok {
		t.Fatal("missing stepped route")
	}
	route.Replicas = append([]ReplicatedEndpoint(nil), route.Replicas...)
	client := &routeStepClient{t: t, group: route, command: route.Command,
		document: []byte(`{"id":"message-1","n":1}`)}
	data, err := NewReplicatedExecutor(client, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	holder := NewCatalogHolder(before)
	planner := NewExecutor(nil, holder, Options{})
	topology := durableFaultTopology(t, durableFaultTargets(t))
	if topology.Current().Generation != before.Generation() {
		t.Fatalf("ledger directory generation %d, catalog %d", topology.Current().Generation, before.Generation())
	}
	ledger := new(typedServiceLedger)
	service, err := newDurableRequestService(topology, ledger, typedServiceRunnerStop{}, pins)
	if err != nil {
		t.Fatal(err)
	}
	executor, err := NewDurableSQLRequestExecutor(DurableSQLRequestExecutorOptions{
		Planner: planner, ReplicatedData: data, Requests: service,
		RecoveryLease: time.Second, PlanningLeaseSpan: 64, SingleTargetFastPath: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &routeStepFixture{holder: holder, topology: topology, client: client,
		executor: executor, ledger: ledger, catalogs: [3]*Snapshot{before, unrelated, stepped}}
}

// publish installs snapshot as the catalog does: the request-ledger directory
// reaches the generation no later than the catalog that names it.
func (fixture *routeStepFixture) publish(t *testing.T, snapshot *Snapshot) {
	t.Helper()
	current := fixture.topology.Current()
	current.Generation = snapshot.Generation()
	if err := fixture.topology.Publish(*current); err != nil {
		t.Fatal(err)
	}
	if !fixture.holder.PublishNewer(snapshot) {
		t.Fatalf("publish generation %d", snapshot.Generation())
	}
}

// awaitWaiter returns once a request waits on the holder's next publication.
func (fixture *routeStepFixture) awaitWaiter(t *testing.T, done <-chan struct{}) {
	t.Helper()
	for {
		fixture.holder.leaseMu.Lock()
		waiting := fixture.holder.published != nil
		fixture.holder.leaseMu.Unlock()
		if waiting {
			return
		}
		select {
		case <-done:
			t.Fatal("request returned before waiting for the catalog")
		case <-time.After(time.Millisecond):
		}
	}
}

func routeStepRequest(t *testing.T, sequence uint64) (context.Context, requestledger.RequestKey, []byte, []Query) {
	t.Helper()
	tenant := []byte("route-step-tenant")
	key := requestledger.RequestKey{
		Scope: requestledger.ScopeAuthenticated, Principal: requestledger.PrincipalID{0x61},
		Request: requestledger.RequestID{0x62, byte(sequence)}, TenantDigest: requestledger.Digest(sha256.Sum256(tenant)),
		IssuerEpoch: 7, IssuerLane: requestledger.IssuerLane{0x63}, IssuerSequence: sequence,
	}
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{Node: [16]byte{7}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	return ctx, key, tenant, []Query{{
		SQL: `UPDATE messages SET n = ? WHERE id = ?`, Class: ClassInteractive,
		Params: []shardservice.Param{shardservice.NumberParam("2"), shardservice.StringParam("message-1")},
	}}
}

// A write planned against a catalog one ownership step behind the replicas is
// refused by the planning read with the replica's applied command. The request
// waits for the publication that covers that command, sending nothing while it
// waits (an unrelated publication wakes it without a round trip), then plans
// again and is admitted against the covering generation. The stub execution
// after admission is the only error left.
func TestDurableSQLWritePlannedBehindAnOwnershipStepWaitsForThePublication(t *testing.T) {
	fixture := newRouteStepFixture(t, new(typedServicePinStop))
	ctx, key, tenant, queries := routeStepRequest(t, 1)
	done := make(chan struct{})
	var err error
	go func() {
		defer close(done)
		_, err = fixture.executor.ExecuteMode(ctx, key, tenant, queries, DurableSQLCoordinated)
	}()
	fixture.awaitWaiter(t, done)
	waiting := fixture.client.roundTrips()
	// Leader discovery's first authenticated answer already carries the
	// replica's newer command; nothing else is sent before the wait.
	if fixture.client.probes != 1 || fixture.client.reads != 0 || fixture.client.proposals != 0 ||
		fixture.ledger.applies != 0 {
		t.Fatalf("before the publication: probes=%d reads=%d proposals=%d applies=%d",
			fixture.client.probes, fixture.client.reads, fixture.client.proposals, fixture.ledger.applies)
	}
	// A generation that leaves the refused route unchanged is no reason to
	// plan again: the request goes back to waiting without any round trip.
	fixture.publish(t, fixture.catalogs[1])
	fixture.awaitWaiter(t, done)
	if trips := fixture.client.roundTrips(); trips != waiting || fixture.ledger.applies != 0 {
		t.Fatalf("an unrelated publication cost %d round trips, %d admissions",
			trips-waiting, fixture.ledger.applies)
	}
	fixture.publish(t, fixture.catalogs[2])
	<-done
	if !errors.Is(err, errTypedServicePin) || errors.Is(err, raftservice.ErrServingFence) {
		t.Fatalf("write after the covering publication: %v", err)
	}
	if fixture.ledger.applies != 1 || fixture.ledger.head.CatalogGeneration != fixture.catalogs[2].Generation() ||
		fixture.client.reads != 1 || fixture.client.refusals != 0 {
		t.Fatalf("applies=%d catalog generation=%d reads=%d refusals=%d", fixture.ledger.applies,
			fixture.ledger.head.CatalogGeneration, fixture.client.reads, fixture.client.refusals)
	}
}

// A direct write's preparation (the PostgreSQL autocommit path) meets the
// same refusal and the same barrier, and prepares against the covering
// generation without proposing anything.
func TestDirectWritePreparedBehindAnOwnershipStepWaitsForThePublication(t *testing.T) {
	fixture := newRouteStepFixture(t, new(typedServicePinStop))
	ctx, key, tenant, queries := routeStepRequest(t, 1)
	done := make(chan struct{})
	var plan *DurableSQLDirectPlan
	var err error
	go func() {
		defer close(done)
		plan, err = fixture.executor.PrepareDirect(ctx, key, tenant, queries)
	}()
	fixture.awaitWaiter(t, done)
	fixture.publish(t, fixture.catalogs[2])
	<-done
	if err != nil || plan == nil || plan.CatalogGeneration != fixture.catalogs[2].Generation() ||
		fixture.client.proposals != 0 {
		t.Fatalf("plan=%+v err=%v proposals=%d", plan, err, fixture.client.proposals)
	}
}

// When the covering publication does not arrive before the request's
// deadline, the client gets the retryable class: nothing was admitted, so
// the statement may be retried unchanged (SQLSTATE 40001).
func TestDurableSQLWritePlannedBehindAnOwnershipStepFailsRetryablyAtItsDeadline(t *testing.T) {
	fixture := newRouteStepFixture(t, new(typedServicePinStop))
	ctx, key, tenant, queries := routeStepRequest(t, 1)
	ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err := fixture.executor.ExecuteMode(ctx, key, tenant, queries, DurableSQLCoordinated)
	var state interface{ SQLState() string }
	if !errors.Is(err, ErrReplicatedRouteNotConverged) || !errors.Is(err, ErrDurableSQLNotAdmitted) ||
		!errors.Is(err, raftservice.ErrServingFence) || !errors.As(err, &state) || state.SQLState() != "40001" {
		t.Fatalf("deadline error=%v", err)
	}
	if fixture.client.proposals != 0 || fixture.ledger.applies != 0 {
		t.Fatalf("a refused plan reached admission: proposals=%d applies=%d",
			fixture.client.proposals, fixture.ledger.applies)
	}
	// The same error returned by a durable write reaches the client as 40001
	// through the PostgreSQL backend's own classification. The outbox-level
	// contract (a 40001 leaves no retained recipe) is
	// gatewayruntime.TestPostgreSQLBarrierDeadlineRefusalRetainsNoRecipe.
	server, client := newWriteClassPGServer(t, func(Query) error { return err }, false, false)
	client.mu.Lock()
	client.leader = 2
	client.mu.Unlock()
	session := openSQLDiagnosticWireSession(t, server)
	if fields := sqlDiagnosticErrorFields(t, session.query(t, `UPDATE messages SET body = 'x' WHERE id = 'a'`)); fields['C'] != "40001" {
		t.Fatalf("PostgreSQL class=%q", fields)
	}
}

// catalogBehindPins refuses the admitted request's first execution step with
// the same proof a planning read would carry.
type catalogBehindPins struct{ refusal error }

func (pins catalogBehindPins) AcquireOrRecover(
	context.Context, DurableRequestTypedExecutionContext,
) (ReplicatedRoute, executionpin.AcquireCertificate, executionpin.LeaseCertificate, error) {
	return ReplicatedRoute{}, executionpin.AcquireCertificate{}, executionpin.LeaseCertificate{}, pins.refusal
}

// After admission a stale route is the durable request's own concern: the
// statement is neither waited on nor planned again, and the error does not
// claim that nothing was admitted.
func TestDurableSQLAdmittedRequestDoesNotReplanOnAStaleRoute(t *testing.T) {
	before, _, stepped := routeStepCatalogs(t)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, _ := before.ResolveReplicatedRoute("data", "all", replicas[:0])
	steppedRoute, _ := stepped.ResolveReplicatedRoute("data", "all", make([]ReplicatedEndpoint, 0, ServingReplicaCount))
	refusal := replicatedStaleRoute(route, steppedRoute.Command)
	fixture := newRouteStepFixture(t, catalogBehindPins{refusal: refusal})
	fixture.client.command = route.Command // planning succeeds on the pinned catalog
	ctx, key, tenant, queries := routeStepRequest(t, 1)
	_, err := fixture.executor.ExecuteMode(ctx, key, tenant, queries, DurableSQLCoordinated)
	if !errors.Is(err, raftservice.ErrServingFence) || errors.Is(err, ErrDurableSQLNotAdmitted) ||
		errors.Is(err, ErrReplicatedRouteNotConverged) {
		t.Fatalf("admitted error=%v", err)
	}
	fixture.holder.leaseMu.Lock()
	waited := fixture.holder.published != nil
	fixture.holder.leaseMu.Unlock()
	if waited || fixture.ledger.applies != 1 || fixture.client.reads != 1 {
		t.Fatalf("admitted request waited=%t applies=%d planning reads=%d",
			waited, fixture.ledger.applies, fixture.client.reads)
	}
}

// The mirror window: the catalog already publishes the step and a replica
// has not applied it. Its refusal proves nothing about a pending publication,
// so it never waits on the catalog.
func TestReplicaBehindTheCatalogIsNotACatalogWait(t *testing.T) {
	before, _, stepped := routeStepCatalogs(t)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, _ := stepped.ResolveReplicatedRoute("data", "all", replicas[:0])
	beforeRoute, _ := before.ResolveReplicatedRoute("data", "all", make([]ReplicatedEndpoint, 0, ServingReplicaCount))
	behind := replicatedStaleRoute(route, beforeRoute.Command)
	ahead := replicatedStaleRoute(beforeRoute, route.Command)
	mixedCommand := route.Command
	mixedCommand.ProtectionEpoch = beforeRoute.Command.ProtectionEpoch - 1
	mixed := replicatedStaleRoute(beforeRoute, mixedCommand)
	if provesCatalogBehind(behind) || provesCatalogBehind(mixed) || !provesCatalogBehind(errors.Join(errors.New("x"), ahead)) {
		t.Fatal("catalog-behind proof misclassified")
	}
	holder := NewCatalogHolder(stepped)
	if handled, err := awaitReplicatedRouteConvergence(t.Context(), holder, nil, behind); handled || err != nil {
		t.Fatalf("replica-behind refusal waited: handled=%t err=%v", handled, err)
	}
	if handled, err := awaitReplicatedRouteConvergence(t.Context(), holder, nil, ahead); !handled || err != nil {
		t.Fatalf("a catalog that already covers the replica must not wait: handled=%t err=%v", handled, err)
	}
}

// The mirror window: this gateway's catalog already publishes the step and
// the first member it asks has not applied it yet. That member's answer proves
// nothing about the catalog; discovery goes on to the leader, which has
// applied the step, and the write is admitted with no wait and no error from
// the lagging member.
func TestDurableSQLWriteSkipsAMemberBehindTheCatalog(t *testing.T) {
	fixture := newRouteStepFixture(t, new(typedServicePinStop))
	fixture.publish(t, fixture.catalogs[2])
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	before, _ := fixture.catalogs[0].ResolveReplicatedRoute("data", "all", replicas[:0])
	fixture.client.lagging, fixture.client.laggingCommand = before.Replicas[0].Member, before.Command
	fixture.client.leader = before.Replicas[1].Member
	ctx, key, tenant, queries := routeStepRequest(t, 1)
	_, err := fixture.executor.ExecuteMode(ctx, key, tenant, queries, DurableSQLCoordinated)
	if !errors.Is(err, errTypedServicePin) || errors.Is(err, raftservice.ErrServingFence) {
		t.Fatalf("write with a lagging member: %v", err)
	}
	fixture.holder.leaseMu.Lock()
	waited := fixture.holder.published != nil
	fixture.holder.leaseMu.Unlock()
	if waited || fixture.ledger.applies != 1 || fixture.client.refusals != 0 || fixture.client.probes < 2 {
		t.Fatalf("waited=%t applies=%d refusals=%d probes=%d", waited, fixture.ledger.applies,
			fixture.client.refusals, fixture.client.probes)
	}
}
