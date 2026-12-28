package gatewayruntime

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/frontenddrain"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestPublishedFrontendDrainSourceOwnsGrantEvidence(t *testing.T) {
	grant := serviceauthz.CommittedFrontendContinuationGrant{
		AcceptedConnectionTokens:    []serviceauthz.FrontendConnToken{{1}},
		AcceptedConnectionProtocols: []serviceauthz.FrontendContinuationScope{serviceauthz.FrontendScopeNative},
	}
	cut := gateway.FrontendDrainRuntimeCut{
		DrainRecords:       []gateway.FrontendDrainRecord{{ContinuationGrant: &grant}},
		ContinuationGrants: []serviceauthz.CommittedFrontendContinuationGrant{grant},
	}
	cached := makePublishedFrontendDrainSource(cut, 7)
	if !cached.matches(cut, 7) || cached.matches(cut, 8) {
		t.Fatal("published cut did not match exactly one authorization generation")
	}
	grant.Revision++
	if cached.matches(cut, 7) {
		t.Fatal("nested grant revision aliased the reader")
	}
	grant.Revision--
	grant.AcceptedConnectionTokens[0][0]++
	if cached.matches(cut, 7) {
		t.Fatal("accepted token aliased the reader")
	}
	grant.AcceptedConnectionTokens[0][0]--
	cut.ContinuationGrants[0].AcceptedConnectionProtocols = []serviceauthz.FrontendContinuationScope{serviceauthz.FrontendScopePostgreSQL}
	if cached.matches(cut, 7) {
		t.Fatal("updated continuation scope matched")
	}
	cut.ContinuationGrants[0] = grant
	cut.DrainFences = []serviceauthz.CommittedFrontendDrainFence{}
	if cached.matches(cut, 7) {
		t.Fatal("absent and explicitly empty fence lists matched")
	}
}

func TestRefreshLiveControlDirectoryCancellationWhileWaitingForRound(t *testing.T) {
	runtime := new(Runtime)
	held, run, err := runtime.controlDirectoryRefresh.acquire(t.Context())
	if err != nil || !run {
		t.Fatalf("hold prior round: run=%t err=%v", run, err)
	}
	defer held.release(errors.New("prior round still running"))

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	started := time.Now()
	err = runtime.refreshLiveControlDirectory(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("refresh waiting on prior round err=%v, want deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("refresh cancellation took %s while waiting on prior round", elapsed)
	}
}

// refreshDedupRuntimeCutReader is a complete source-cut reader whose current
// cut can be advanced by the test between refresh ticks.  The runtime must
// derive the service cut, certified catalog image, and receiver roster from
// each value returned here as one epoch.
type refreshDedupRuntimeCutReader struct {
	gateway.DirectoryReader
	mu  sync.Mutex
	cut gateway.FrontendDrainRuntimeCut
}

func (reader *refreshDedupRuntimeCutReader) ReadFrontendDrainRuntimeCut(
	context.Context,
) (gateway.FrontendDrainRuntimeCut, error) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return reader.cut, nil
}

func (reader *refreshDedupRuntimeCutReader) set(cut gateway.FrontendDrainRuntimeCut) {
	reader.mu.Lock()
	reader.cut = cut
	reader.mu.Unlock()
}

// refreshDedupPreparedAckOpener terminates the real shard-control wire for
// each physical receiver and counts opens.  It can fail a complete round to
// prove that an unfinished publication does not leave a successful digest
// cached for the next retry.
type refreshDedupPreparedAckOpener struct {
	mu                sync.Mutex
	profile           *rafttransport.PeerTLS
	receiverKey       [32]byte
	receiverNode      rafttransport.NodeID
	refuseNode        rafttransport.NodeID
	failNode          rafttransport.NodeID
	timeoutNode       rafttransport.NodeID
	timeoutsRemaining int
	fail              bool
	calls             int
	onOpen            func(endpoint gateway.ReplicatedEndpoint)
}

type preparedAckTimeoutError struct{}

func (preparedAckTimeoutError) Error() string {
	return "read tcp 127.0.0.1:1->127.0.0.1:2: i/o timeout"
}
func (preparedAckTimeoutError) Timeout() bool   { return true }
func (preparedAckTimeoutError) Temporary() bool { return true }

func (opener *refreshDedupPreparedAckOpener) OpenShardControlEndpoint(
	ctx context.Context, endpoint gateway.ReplicatedEndpoint,
) (rafttransport.PeerConnection, error) {
	opener.mu.Lock()
	opener.calls++
	fail := opener.fail
	profile := opener.profile
	refuseNode := opener.refuseNode
	failNode := opener.failNode
	timeout := opener.timeoutNode != (rafttransport.NodeID{}) &&
		endpoint.Node == opener.timeoutNode && opener.timeoutsRemaining > 0
	if timeout {
		opener.timeoutsRemaining--
	}
	onOpen := opener.onOpen
	receiverNode := endpoint.Node
	receiverKey := opener.receiverKey
	if receiverNode != opener.receiverNode {
		receiverKey = [32]byte{100 + receiverNode[0]}
	}
	opener.mu.Unlock()
	if onOpen != nil {
		onOpen(endpoint)
	}
	if refuseNode != (rafttransport.NodeID{}) && endpoint.Node == refuseNode {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	}
	if timeout {
		return nil, preparedAckTimeoutError{}
	}
	if fail || failNode != (rafttransport.NodeID{}) && endpoint.Node == failNode {
		return nil, errors.New("injected prepared-ack receiver failure")
	}
	clientRaw, serverRaw := net.Pipe()
	client := &preparedAckWirePeer{
		Conn: clientRaw,
		peer: rafttransport.PeerIdentity{TrustDomain: profile.LocalIdentity().TrustDomain, Node: receiverNode},
		key:  receiverKey, class: rafttransport.TrafficShardControl,
	}
	server := &preparedAckWirePeer{
		Conn: serverRaw,
		peer: rafttransport.PeerIdentity{TrustDomain: profile.LocalIdentity().TrustDomain, Node: profile.LocalIdentity().Node},
		key:  profile.LocalServiceKeyDigest(), class: rafttransport.TrafficShardControl,
	}
	service, err := shardservice.NewFrontendDrainPreparedAckService(shardservice.FrontendDrainPreparedAckServiceOptions{
		Reader: preparedAckServiceReaderTest{}, Installer: &preparedAckGateInstallerTest{},
		TrustDomain: profile.LocalIdentity().TrustDomain,
		Authorize: func(peer rafttransport.PeerIdentity, request frontenddrain.PreparedAckRequest) bool {
			return peer.Node == profile.LocalIdentity().Node &&
				request.SourcePrincipal == profile.LocalIdentity().Node &&
				request.SourcePrincipalKeyDigest == profile.LocalServiceKeyDigest() &&
				request.ReceiverNode == receiverNode &&
				request.ReceiverServiceKeyDigest == receiverKey
		},
		ReadDeadline:  func() time.Time { return time.Now().Add(time.Second) },
		WriteDeadline: func() time.Time { return time.Now().Add(time.Second) },
	})
	if err != nil {
		_ = clientRaw.Close()
		_ = serverRaw.Close()
		return nil, err
	}
	go func() { _ = service.Serve(ctx, server) }()
	return client, nil
}

func (opener *refreshDedupPreparedAckOpener) callsObserved() int {
	opener.mu.Lock()
	defer opener.mu.Unlock()
	return opener.calls
}

func (opener *refreshDedupPreparedAckOpener) setFail(fail bool) {
	opener.mu.Lock()
	opener.fail = fail
	opener.mu.Unlock()
}

func newRefreshDedupRuntime(
	t *testing.T, source gateway.FrontendDrainRuntimeCut, reader *refreshDedupRuntimeCutReader,
	opener *refreshDedupPreparedAckOpener, profile *rafttransport.PeerTLS, policy *serviceauthz.Policy,
) *Runtime {
	t.Helper()
	snapshot, err := frontendDrainRuntimeCutSnapshot(source)
	if err != nil {
		t.Fatalf("source snapshot: %v", err)
	}
	directory, err := gateway.NewReplicatedControlDirectory(snapshot)
	if err != nil {
		t.Fatalf("control directory: %v", err)
	}
	serviceCut, err := runtimeServiceDirectoryCutFromFrontendDrainRuntimeCut(
		t.Context(), source, profile, policy.Generation(),
	)
	if err != nil {
		t.Fatalf("service cut: %v", err)
	}
	serviceDirectory, err := serviceauthz.NewServiceDirectoryGate(serviceCut)
	if err != nil {
		t.Fatalf("service directory: %v", err)
	}
	return &Runtime{
		config: Config{
			ControlDirectory: reader, TLSProfile: profile, Authorization: policy,
		},
		controlDirectory: directory, serviceDirectory: serviceDirectory,
		preparedAckPhysicalOpener: opener,
	}
}

func refreshDedupExpandedSource(t *testing.T) (
	source gateway.FrontendDrainRuntimeCut, profile *rafttransport.PeerTLS, policy *serviceauthz.Policy, grantNode gateway.NodeRecord,
) {
	t.Helper()
	_, _, source, _, _ = frontendDrainSourceTestFixture(t)
	profiles, _ := runtimeControlTLSFixture(t, []serviceauthz.Entry{{
		Node: rafttransport.NodeID{9}, Capabilities: serviceauthz.AllCapabilities,
	}})
	profile = profiles[0]
	// Use a gateway principal distinct from route member three.  This keeps
	// the complete source projection's physical and gateway bindings uniquely
	// addressable while retaining the catalog route's canonical RF3 members.
	source.Nodes.Nodes[0].Gateway.NodeID = profile.LocalIdentity().Node
	source.Nodes.Nodes[0].Gateway.ServiceKeyDigest = replication.Digest(profile.LocalServiceKeyDigest())
	for index := range source.ContinuationGrants {
		grant := source.ContinuationGrants[index]
		grant.GatewayServiceID = profile.LocalIdentity().Node
		grant.PeerKeyDigest = profile.LocalServiceKeyDigest()
		grant, reboundErr := serviceauthz.NewCommittedFrontendContinuationGrant(grant)
		if reboundErr != nil {
			t.Fatalf("rebind continuation grant: %v", reboundErr)
		}
		source.ContinuationGrants[index] = grant
	}
	grantNode = source.Nodes.Nodes[0]
	// The fixture's catalog route has the canonical RF3 members one, two, and
	// three while its continuation grant names physical receiver four.  Build
	// the complete serving roster so this test exercises both route receivers
	// and the active storage-only receiver discovered from the service cut.
	routeNodes := []gateway.NodeRecord{
		preparedAckRosterNode(1, 21, gateway.NodeActive, gateway.NodeRoleStorage),
		preparedAckRosterNode(2, 22, gateway.NodeActive, gateway.NodeRoleStorage),
		preparedAckRosterNode(3, 23, gateway.NodeActive, gateway.NodeRoleStorage),
		grantNode,
	}
	routeNodes[0].DataEndpoint, routeNodes[0].NativeEndpoint, routeNodes[0].ControlEndpoint = "one", "one-native", "one-control"
	routeNodes[0].DataAddress, routeNodes[0].NativeAddress, routeNodes[0].ControlAddress = "127.0.0.1:7001", "127.0.0.1:9101", "127.0.0.1:7201"
	routeNodes[1].DataEndpoint, routeNodes[1].NativeEndpoint, routeNodes[1].ControlEndpoint = "two", "two-native", "two-control"
	routeNodes[1].DataAddress, routeNodes[1].NativeAddress, routeNodes[1].ControlAddress = "127.0.0.1:7002", "127.0.0.1:7102", "127.0.0.1:7202"
	routeNodes[2].DataEndpoint, routeNodes[2].NativeEndpoint, routeNodes[2].ControlEndpoint = "three", "three-native", "three-control"
	routeNodes[2].DataAddress, routeNodes[2].NativeAddress, routeNodes[2].ControlAddress = "127.0.0.1:7003", "127.0.0.1:7103", "127.0.0.1:7203"
	source.Nodes.Nodes = routeNodes
	source.Nodes.Revision = 30
	if !source.Nodes.Valid() {
		t.Fatalf("expanded source node cut invalid: rev=%d digest=%x nodes=%+v", source.Nodes.Revision, source.Nodes.Digest, source.Nodes.Nodes)
	}
	var err error
	policy, err = serviceauthz.NewPolicy(1, []serviceauthz.Entry{{
		Node: profile.LocalIdentity().Node, Capabilities: serviceauthz.AllCapabilities,
	}})
	if err != nil {
		t.Fatalf("test policy: %v", err)
	}
	return source, profile, policy, grantNode
}

func TestRefreshLiveControlDirectoryFanoutDedupAndInvalidation(t *testing.T) {
	source, profile, policy, node := refreshDedupExpandedSource(t)
	reader := &refreshDedupRuntimeCutReader{cut: source}
	opener := &refreshDedupPreparedAckOpener{
		profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest),
	}
	runtime := newRefreshDedupRuntime(t, source, reader, opener, profile, policy)

	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("initial publication: %v", err)
	}
	if got := opener.callsObserved(); got != 4 {
		t.Fatalf("initial receiver fanout=%d, want route RF3 plus storage-only receiver (4)", got)
	}
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("unchanged refresh: %v", err)
	}
	if got := opener.callsObserved(); got != 4 {
		t.Fatalf("unchanged-tick receiver fanout=%d, want no additional opens (4 total)", got)
	}

	changedHead := source
	changedHead.CatalogHeadDigest[0]++
	reader.set(changedHead)
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("catalog-head publication: %v", err)
	}
	if got := opener.callsObserved(); got != 8 {
		t.Fatalf("one-head-change fanout=%d, want one additional four-receiver round (8 total)", got)
	}

	changedRoster := changedHead
	changedRoster.Nodes.Nodes = append([]gateway.NodeRecord(nil), source.Nodes.Nodes...)
	changedRoster.Nodes.Nodes = append(changedRoster.Nodes.Nodes,
		preparedAckRosterNode(5, 25, gateway.NodeActive, gateway.NodeRoleStorage))
	changedRoster.Nodes.Revision++
	changedRoster.Nodes.Digest = replication.Digest{39}
	changedRoster.ServiceDirectoryRevision++
	reader.set(changedRoster)
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("roster publication: %v", err)
	}
	if got := opener.callsObserved(); got != 13 {
		t.Fatalf("roster-change fanout=%d, want five-receiver round after node addition (13 total)", got)
	}

	// A new Runtime models a restart: the prior successful digest is not
	// carried across lifecycle ownership, so the same certified cut is sent
	// once to the receiver again.
	restartedOpener := &refreshDedupPreparedAckOpener{
		profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest),
	}
	restarted := newRefreshDedupRuntime(t, changedRoster, reader, restartedOpener, profile, policy)
	if err := restarted.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("restart publication: %v", err)
	}
	if got := restartedOpener.callsObserved(); got != 5 {
		t.Fatalf("restart fanout=%d, want one five-receiver round", got)
	}

	// A failed round invalidates the in-memory success marker.  Retrying after
	// the receiver recovers must re-run the physical barrier for the same cut.
	failedOpener := &refreshDedupPreparedAckOpener{
		profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest), fail: true,
	}
	failed := newRefreshDedupRuntime(t, changedRoster, reader, failedOpener, profile, policy)
	failureErr := failed.refreshLiveControlDirectory(t.Context())
	if failureErr == nil {
		t.Fatalf("failed publication unexpectedly succeeded (receiver opens=%d)", failedOpener.callsObserved())
	}
	if failed.publishedFrontendDrainCutValid {
		t.Fatal("failed publication cached a successful cut digest")
	}
	failedOpener.setFail(false)
	if err := failed.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("retry after failed publication: %v", err)
	}
	if got := failedOpener.callsObserved(); got != 6 {
		t.Fatalf("retry fanout=%d, want one failed receiver plus recovered five-receiver round", got)
	}
}

func TestFrontendDrainPreparedAckReceiverUnreachable(t *testing.T) {
	if !frontendDrainPreparedAckReceiverUnreachable(&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}) {
		t.Fatal("connection refused must be unreachable")
	}
	if frontendDrainPreparedAckReceiverUnreachable(syscall.ECONNRESET) ||
		frontendDrainPreparedAckReceiverUnreachable(io.EOF) {
		t.Fatal("reset/EOF is a protocol close, not an unreachable peer")
	}
	if frontendDrainPreparedAckReceiverUnreachable(errors.New("injected prepared-ack receiver failure")) {
		t.Fatal("injected protocol failure must not be skipped")
	}
}

func TestRefreshLiveControlDirectorySkipsUnreachableRecoveryReceiver(t *testing.T) {
	source, profile, policy, node := refreshDedupExpandedSource(t)
	reader := &refreshDedupRuntimeCutReader{cut: source}
	opener := &refreshDedupPreparedAckOpener{
		profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest),
		refuseNode: rafttransport.NodeID{1},
	}
	runtime := newRefreshDedupRuntime(t, source, reader, opener, profile, policy)
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("publication with one unreachable receiver: %v", err)
	}
	if !runtime.publishedFrontendDrainCutValid {
		t.Fatal("reachable receiver barrier did not cache the cut")
	}
	if got := opener.callsObserved(); got != 4 {
		t.Fatalf("fanout=%d, want one four-receiver round including the refused peer", got)
	}
}

// A round that fails on one receiver is retried on the next tick. Receivers
// that already installed the same cut must not be contacted again, so retry
// traffic scales with the outstanding receivers, not the whole roster.
func TestRefreshLiveControlDirectoryRetriesOnlyOutstandingReceivers(t *testing.T) {
	source, profile, policy, node := refreshDedupExpandedSource(t)
	reader := &refreshDedupRuntimeCutReader{cut: source}
	opener := &refreshDedupPreparedAckOpener{
		profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest),
		failNode: rafttransport.NodeID{3},
	}
	runtime := newRefreshDedupRuntime(t, source, reader, opener, profile, policy)
	if err := runtime.refreshLiveControlDirectory(t.Context()); err == nil {
		t.Fatal("round with a failing receiver succeeded")
	}
	first := opener.callsObserved()
	ackedFirst := first - 1
	opener.mu.Lock()
	opener.failNode = rafttransport.NodeID{}
	opener.mu.Unlock()
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("retry after receiver recovered: %v", err)
	}
	if retry := opener.callsObserved() - first; retry != 4-ackedFirst {
		t.Fatalf("retry contacted %d receivers, want only the %d outstanding (first round acked %d)",
			retry, 4-ackedFirst, ackedFirst)
	}
	// A new cut resets the acknowledgement set: every receiver installs it.
	changed := source
	changed.CatalogHeadDigest[0]++
	reader.set(changed)
	before := opener.callsObserved()
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("new cut publication: %v", err)
	}
	if got := opener.callsObserved() - before; got != 4 {
		t.Fatalf("new cut contacted %d receivers, want all 4", got)
	}
}

func TestRefreshLiveControlDirectoryRetriesTransientPreparedAckTimeout(t *testing.T) {
	source, profile, policy, node := refreshDedupExpandedSource(t)
	reader := &refreshDedupRuntimeCutReader{cut: source}
	opener := &refreshDedupPreparedAckOpener{
		profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest),
		timeoutNode: rafttransport.NodeID{3}, timeoutsRemaining: 2,
	}
	runtime := newRefreshDedupRuntime(t, source, reader, opener, profile, policy)

	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("transient prepared-ack timeout should converge via bounded retry: %v", err)
	}
	if !runtime.publishedFrontendDrainCutValid {
		t.Fatal("converged publication did not cache the cut digest")
	}
	// 4 receivers total + 2 retries of the single timed-out receiver = 6 opens.
	// Receivers that already acked in round 0 must not be re-contacted.
	if got := opener.callsObserved(); got != 6 {
		t.Fatalf("receiver opens=%d, want 6 (4 initial + 2 retries of timed-out peer only)", got)
	}

	// Exhausting all publication rounds on persistent timeouts returns an error
	// without caching the failed cut.
	changed := source
	changed.CatalogHeadDigest[0]++
	reader.set(changed)
	opener.mu.Lock()
	opener.timeoutsRemaining = 10
	opener.mu.Unlock()
	if err := runtime.refreshLiveControlDirectory(t.Context()); err == nil {
		t.Fatal("persistent timeout unexpectedly succeeded")
	}
	if runtime.publishedFrontendDrainCutValid {
		t.Fatal("failed timeout publication cached a successful cut digest")
	}
}

type fusedCutRevisionConflictTransport struct {
	runtimeFullServiceCutTransportTest
	localNode rafttransport.NodeID
	mu        sync.Mutex
	onInstall func(cut frontenddrain.PreparedAckCut)
}

func (transport *fusedCutRevisionConflictTransport) LocalNodeID() rafttransport.NodeID {
	return transport.localNode
}

func (transport *fusedCutRevisionConflictTransport) InstallFrontendDrainServiceCut(
	ctx context.Context, cut frontenddrain.PreparedAckCut,
) (uint64, error) {
	transport.mu.Lock()
	hook := transport.onInstall
	transport.mu.Unlock()
	if hook != nil {
		hook(cut)
	}
	return transport.runtimeFullServiceCutTransportTest.InstallFrontendDrainServiceCut(ctx, cut)
}

func TestRefreshLiveControlDirectoryRetriesConcurrentFusedCutRevisionConflict(t *testing.T) {
	source, profile, policy, node := refreshDedupExpandedSource(t)
	reader := &refreshDedupRuntimeCutReader{cut: source}
	opener := &refreshDedupPreparedAckOpener{
		profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest),
	}
	runtime := newRefreshDedupRuntime(t, source, reader, opener, profile, policy)

	advanced := source
	advanced.Nodes.Revision++
	advanced.Nodes.Digest = replication.Digest{41}
	advanced.ServiceDirectoryRevision++
	advancedServiceCut, err := runtimeServiceDirectoryCutFromFrontendDrainRuntimeCut(
		t.Context(), advanced, profile, policy.Generation(),
	)
	if err != nil {
		t.Fatalf("advanced service cut: %v", err)
	}
	advancedFullCut, err := frontendDrainPreparedAckCutFromRuntimeCut(advanced, advancedServiceCut)
	if err != nil {
		t.Fatalf("advanced full cut: %v", err)
	}

	transport := &fusedCutRevisionConflictTransport{localNode: node.NodeID}
	// Pre-install initial cut so the transport has a bound service directory gate.
	initialServiceCut, err := runtimeServiceDirectoryCutFromFrontendDrainRuntimeCut(
		t.Context(), source, profile, policy.Generation(),
	)
	if err != nil {
		t.Fatalf("initial service cut: %v", err)
	}
	initialFullCut, err := frontendDrainPreparedAckCutFromRuntimeCut(source, initialServiceCut)
	if err != nil {
		t.Fatalf("initial full cut: %v", err)
	}
	if _, err := transport.runtimeFullServiceCutTransportTest.InstallFrontendDrainServiceCut(t.Context(), initialFullCut); err != nil {
		t.Fatalf("seed transport cut: %v", err)
	}
	runtime.serviceDirectory = transport.ServiceDirectoryGate()
	runtime.config.Transport = transport

	// On the second InstallFrontendDrainServiceCut call (when round 0's local
	// fused prepared-ack receiver attempts to install initialFullCut after
	// applyLiveControlDirectoryProjection succeeded), simulate a concurrent
	// refresh advancing both the authority and the local fused shardservice
	// installer to advancedFullCut. That forces ErrServiceDirectoryStale on the
	// local fused receiver path and verifies bounded CAS retry convergence.
	var (
		installCalls int
		installErr   error
	)
	transport.mu.Lock()
	transport.onInstall = func(cut frontenddrain.PreparedAckCut) {
		installCalls++
		if installCalls == 2 && cut.Digest() == initialFullCut.Digest() {
			reader.set(advanced)
			_, installErr = transport.runtimeFullServiceCutTransportTest.InstallFrontendDrainServiceCut(t.Context(), advancedFullCut)
		}
	}
	transport.mu.Unlock()

	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("concurrent fused cut revision conflict should converge cleanly: %v", err)
	}
	if installErr != nil {
		t.Fatalf("simulated concurrent install failed: %v", installErr)
	}
	if !runtime.publishedFrontendDrainCutValid {
		t.Fatal("converged publication did not mark publishedFrontendDrainCutValid")
	}
	if runtime.publishedFrontendDrainCutDigest != advancedFullCut.Digest() {
		t.Fatalf("cached published digest=%x, want advanced cut digest=%x",
			runtime.publishedFrontendDrainCutDigest, advancedFullCut.Digest())
	}
	// A subsequent refresh at the same advanced cut must be a deduped no-op.
	before := opener.callsObserved()
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("subsequent unchanged refresh: %v", err)
	}
	if got := opener.callsObserved() - before; got != 0 {
		t.Fatalf("unchanged refresh after converged retry contacted %d receivers, want 0", got)
	}
}

func TestRefreshLiveControlDirectoryRetriesApplyRevisionConflict(t *testing.T) {
	source, profile, policy, node := refreshDedupExpandedSource(t)
	buildFullCut := func(cut gateway.FrontendDrainRuntimeCut) frontenddrain.PreparedAckCut {
		t.Helper()
		serviceCut, err := runtimeServiceDirectoryCutFromFrontendDrainRuntimeCut(
			t.Context(), cut, profile, policy.Generation(),
		)
		if err != nil {
			t.Fatalf("service cut: %v", err)
		}
		fullCut, err := frontendDrainPreparedAckCutFromRuntimeCut(cut, serviceCut)
		if err != nil {
			t.Fatalf("full cut: %v", err)
		}
		return fullCut
	}

	cut1 := source
	full1 := buildFullCut(cut1)

	cut2 := cut1
	cut2.Nodes.Revision++
	cut2.Nodes.Digest = replication.Digest{42}
	cut2.ServiceDirectoryRevision++
	full2 := buildFullCut(cut2)

	cut3 := cut2
	cut3.Nodes.Revision++
	cut3.Nodes.Digest = replication.Digest{43}
	cut3.ServiceDirectoryRevision++
	full3 := buildFullCut(cut3)

	t.Run("initial-apply-conflict", func(t *testing.T) {
		reader := &refreshDedupRuntimeCutReader{cut: cut1}
		opener := &refreshDedupPreparedAckOpener{
			profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest),
		}
		runtime := newRefreshDedupRuntime(t, cut1, reader, opener, profile, policy)
		transport := &fusedCutRevisionConflictTransport{localNode: node.NodeID}
		if _, err := transport.runtimeFullServiceCutTransportTest.InstallFrontendDrainServiceCut(t.Context(), full1); err != nil {
			t.Fatalf("seed transport cut: %v", err)
		}
		runtime.serviceDirectory = transport.ServiceDirectoryGate()
		runtime.config.Transport = transport

		var (
			installCalls int
			installErr   error
		)
		transport.mu.Lock()
		transport.onInstall = func(cut frontenddrain.PreparedAckCut) {
			installCalls++
			if installCalls == 1 && cut.Digest() == full1.Digest() {
				reader.set(cut2)
				_, installErr = transport.runtimeFullServiceCutTransportTest.InstallFrontendDrainServiceCut(t.Context(), full2)
			}
		}
		transport.mu.Unlock()

		if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
			t.Fatalf("initial apply conflict should converge cleanly: %v", err)
		}
		if installErr != nil {
			t.Fatalf("simulated concurrent install failed: %v", installErr)
		}
		if !runtime.publishedFrontendDrainCutValid || runtime.publishedFrontendDrainCutDigest != full2.Digest() {
			t.Fatalf("cached digest valid=%v digest=%x, want %x",
				runtime.publishedFrontendDrainCutValid, runtime.publishedFrontendDrainCutDigest, full2.Digest())
		}
		// Only remote receivers for C2 should be contacted (3 remote peers; local node uses fast path).
		if got := opener.callsObserved(); got != 3 {
			t.Fatalf("remote receiver opens=%d, want 3 (only for C2, never for stale C1)", got)
		}
	})

	t.Run("mid-publication-apply-conflict-does-not-resend-stale-cut", func(t *testing.T) {
		reader := &refreshDedupRuntimeCutReader{cut: cut1}
		opener := &refreshDedupPreparedAckOpener{
			profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest),
		}
		runtime := newRefreshDedupRuntime(t, cut1, reader, opener, profile, policy)
		transport := &fusedCutRevisionConflictTransport{localNode: node.NodeID}
		if _, err := transport.runtimeFullServiceCutTransportTest.InstallFrontendDrainServiceCut(t.Context(), full1); err != nil {
			t.Fatalf("seed transport cut: %v", err)
		}
		runtime.serviceDirectory = transport.ServiceDirectoryGate()
		runtime.config.Transport = transport

		var (
			installCalls int
			installErr   error
		)
		transport.mu.Lock()
		transport.onInstall = func(cut frontenddrain.PreparedAckCut) {
			installCalls++
			switch {
			case installCalls == 2 && cut.Digest() == full1.Digest():
				// Round 0 local fused receiver fails with stale because C2 landed.
				reader.set(cut2)
				_, installErr = transport.runtimeFullServiceCutTransportTest.InstallFrontendDrainServiceCut(t.Context(), full2)
			case installCalls == 3 && cut.Digest() == full2.Digest():
				// Mid-publication applyLiveControlDirectoryProjection(C2) races with C3.
				reader.set(cut3)
				_, installErr = transport.runtimeFullServiceCutTransportTest.InstallFrontendDrainServiceCut(t.Context(), full3)
			}
		}
		transport.mu.Unlock()

		if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
			t.Fatalf("mid-publication apply conflict (C1->C2->C3) should converge cleanly: %v", err)
		}
		if installErr != nil {
			t.Fatalf("simulated concurrent install failed: %v", installErr)
		}
		if !runtime.publishedFrontendDrainCutValid || runtime.publishedFrontendDrainCutDigest != full3.Digest() {
			t.Fatalf("cached digest valid=%v digest=%x, want %x",
				runtime.publishedFrontendDrainCutValid, runtime.publishedFrontendDrainCutDigest, full3.Digest())
		}
		if installCalls != 5 {
			t.Fatalf("local installer calls=%d, want 5 (apply C1, recv C1->stale, apply C2->stale, apply C3, recv C3; must not retry stale C1)", installCalls)
		}
		// Round 0 may contact 0..3 remote peers before hitting the local fused receiver,
		// then round 1 must contact only the 3 remote peers for C3 (never re-running round 0 for C1).
		// Total remote opens must be <= 6 (at most 3 from round 0 before local receiver + 3 from round 1 for C3).
		if got := opener.callsObserved(); got > 6 {
			t.Fatalf("remote receiver opens=%d, want <= 6 (must not re-run stale C1 after mid-publication apply conflict)", got)
		}
	})
}

func TestRefreshLiveControlDirectoryConvergesPastSixConcurrentCatalogGenerationMoves(t *testing.T) {
	source, profile, policy, node := refreshDedupExpandedSource(t)
	reader := &refreshDedupRuntimeCutReader{cut: source}

	// Advance CatalogGeneration 7 consecutive times (exceeding the legacy
	// maxPublicationRounds=5 cap) right after each round starts contacting a
	// physical receiver, modeling concurrent replica moves during drain/scale.
	const concurrentMoves = 7
	var movesMu sync.Mutex
	movesRemaining := concurrentMoves
	currentSource := source
	var lastDigest [32]byte
	computeDigest := func(cut gateway.FrontendDrainRuntimeCut) [32]byte {
		t.Helper()
		sc, err := runtimeServiceDirectoryCutFromFrontendDrainRuntimeCut(t.Context(), cut, profile, policy.Generation())
		if err != nil {
			t.Fatalf("service cut: %v", err)
		}
		fc, err := frontendDrainPreparedAckCutFromRuntimeCut(cut, sc)
		if err != nil {
			t.Fatalf("full cut: %v", err)
		}
		return fc.Digest()
	}

	opener := &refreshDedupPreparedAckOpener{
		profile: profile, receiverNode: node.NodeID, receiverKey: [32]byte(node.ServiceKeyDigest),
		onOpen: func(endpoint gateway.ReplicatedEndpoint) {
			if endpoint.Node != (rafttransport.NodeID{1}) {
				return
			}
			movesMu.Lock()
			defer movesMu.Unlock()
			if movesRemaining <= 0 {
				return
			}
			movesRemaining--
			nextGen := currentSource.Nodes.CatalogGeneration + 1
			next := currentSource
			next.Catalog = catalogRouteSeedSnapshot(t, nextGen, "127.0.0.1:9101")
			next.Nodes = currentSource.Nodes
			next.Nodes.CatalogGeneration = nextGen
			next.Nodes.Revision++
			next.Nodes.Digest[0]++
			next.CatalogHeadDigest[0]++
			next.ServiceDirectoryRevision++
			currentSource = next
			lastDigest = computeDigest(next)
			reader.set(next)
		},
	}
	runtime := newRefreshDedupRuntime(t, source, reader, opener, profile, policy)
	if err := runtime.refreshLiveControlDirectory(t.Context()); err != nil {
		t.Fatalf("publication under %d concurrent catalog moves failed: %v", concurrentMoves, err)
	}
	if !runtime.publishedFrontendDrainCutValid || runtime.publishedFrontendDrainCutDigest != lastDigest {
		t.Fatalf("cached digest valid=%v digest=%x want=%x",
			runtime.publishedFrontendDrainCutValid, runtime.publishedFrontendDrainCutDigest, lastDigest)
	}
}
