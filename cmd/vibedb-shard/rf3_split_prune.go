package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"net"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/splitcapture"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type rf3RetainedPruneFactory struct {
	tls       *rafttransport.PeerTLS
	authority serviceauthz.Authority
	lease     *splitcontroller.RuntimeStoreLease
	source    rf3SplitSourceCut
	transport rf3SplitTopologyTransportFactory
}

// rf3SplitSourceCut reads the source replica's coherent replicated cut. The
// release sub-steps decide only from the session headers and activation row
// it exposes.
type rf3SplitSourceCut interface {
	RangeSplitSnapshot() (*replicatedstate.ReadSnapshot, error)
}

var _ rf3SplitSourceCut = (*sqldriver.ReplicatedApply)(nil)

type rf3SplitTopologyTransport interface {
	gateway.ReplicatedRoundTripper
	ProbeReplicated(context.Context, gateway.ReplicatedRoute, gateway.ReplicatedEndpoint, serviceauthz.Capability) (*shardservice.ReplicatedResponse, error)
	Close() error
}

type rf3SplitTopologyTransportFactory func(context.Context) (rf3SplitTopologyTransport, error)

func (factory *rf3RetainedPruneFactory) RetireSourceCaptureActivationSession(ctx context.Context, plan *splitcontroller.Plan, observed splitcontroller.Observation) error {
	if factory == nil || factory.source == nil || plan == nil || observed.Catalog == nil {
		return errRF3Serving
	}
	cut, err := factory.source.RangeSplitSnapshot()
	if err != nil {
		return err
	}
	defer cut.Close()
	activation, found, err := cut.SplitCaptureActivation()
	if err != nil || !found || activation.Command.Operation != [32]byte(plan.OperationID()) {
		return errors.Join(err, splitcontroller.ErrSourceCaptureActivation)
	}
	if err := cut.Close(); err != nil {
		return err
	}
	return factory.settleRF3TopologySession(ctx, observed.Catalog,
		splitcontroller.SourceCaptureClientID(plan.OperationID()), splitcontroller.SourceCaptureTenant(plan.OperationID()),
		[]byte("vibedb/split-capture/retry-home\x00"))
}

// SettleSourceTopologySessions retires and releases the operation's
// retained-prune session and then its capture-activation session on the
// source. Each settles from its replicated session header, so a source replica
// that never held the local journal finishes what another began, and an
// already released session is a no-op. The prune session carries the capture
// retirement, so it is settled only after that retirement has committed.
func (factory *rf3RetainedPruneFactory) SettleSourceTopologySessions(
	ctx context.Context, plan *splitcontroller.Plan, observed splitcontroller.Observation,
) error {
	if plan == nil {
		return errRF3Serving
	}
	return factory.settleOperationTopologySessions(ctx, plan.OperationID(), observed.Catalog)
}

func (factory *rf3RetainedPruneFactory) settleOperationTopologySessions(
	ctx context.Context, operation splitcontroller.OperationID, catalog *gateway.Snapshot,
) error {
	if factory == nil || factory.source == nil || ctx == nil || catalog == nil {
		return errRF3Serving
	}
	if err := factory.settleRF3TopologySession(ctx, catalog,
		splitcontroller.RetainedPruneClientID(operation), splitcontroller.RetainedPruneTenant(operation),
		[]byte("vibedb/split-prune/retry-home\x00")); err != nil {
		return err
	}
	return factory.settleRF3TopologySession(ctx, catalog,
		splitcontroller.SourceCaptureClientID(operation), splitcontroller.SourceCaptureTenant(operation),
		[]byte("vibedb/split-capture/retry-home\x00"))
}

// settleRF3TopologySession retires and releases one operation-owned topology
// session on the source from its replicated header at the current cut.
func (factory *rf3RetainedPruneFactory) settleRF3TopologySession(
	ctx context.Context, catalog *gateway.Snapshot,
	client replication.ID128, tenant, retryDomain []byte,
) error {
	cleanup, authorized, release, err := factory.openRF3TopologySessionCleanup(ctx, catalog, client, tenant, retryDomain)
	if err != nil {
		return err
	}
	return errors.Join(cleanup.Run(authorized), release())
}

// openRF3TopologySessionCleanup rebuilds one operation-owned topology session
// from its replicated header at the current source cut. The route carries the
// destination incarnations the replicas currently report, as a proxied gateway
// requires. No journal is opened, so nothing pending is replayed.
func (factory *rf3RetainedPruneFactory) openRF3TopologySessionCleanup(
	ctx context.Context, catalog *gateway.Snapshot,
	client replication.ID128, tenant, retryDomain []byte,
) (*gateway.NativeTopologySessionCleanup, context.Context, func() error, error) {
	cut, err := factory.source.RangeSplitSnapshot()
	if err != nil {
		return nil, nil, nil, err
	}
	defer cut.Close()
	state := cut.State()
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	route, found := catalog.ResolveReplicatedRoute(distribution.DistributionName(state.Binding.Distribution), distribution.ShardID(state.Binding.Shard), replicas[:0])
	if !found {
		return nil, nil, nil, errRF3Serving
	}
	pool, executor, err := openRF3SplitTopologyTransport(ctx, factory.tls, factory.transport)
	if err != nil {
		return nil, nil, nil, err
	}
	release := func() error { return pool.Close() }
	authorized, err := serviceauthz.WithAuthority(ctx, factory.authority)
	if err != nil {
		return nil, nil, nil, errors.Join(err, release())
	}
	probeRF3RouteIncarnations(authorized, pool, &route)
	cleanup, err := gateway.NewNativeTopologySessionCleanup(gateway.NativeSessionOptions{
		Executor: executor, Route: route, Distribution: state.Binding.Distribution, Shard: state.Binding.Shard,
		Tenant: tenant, ClientID: client,
		RetryHome: rf3SplitTopologyRetryHome(retryDomain, client),
		Resolver:  gateway.BaseRelationResolver{Relation: 1}, ProposalCapability: serviceauthz.CapabilityTopology,
		MaxRelationBatches: 1, MaxMutations: 1, InitialCommandBytes: 4 << 10, MaxCommandBytes: 4 << 10,
	}, cut)
	if err != nil {
		return nil, nil, nil, errors.Join(err, release())
	}
	if err := cut.Close(); err != nil {
		return nil, nil, nil, errors.Join(err, release())
	}
	return cleanup, authorized, release, nil
}

// probeRF3RouteIncarnations binds the catalog's stable member/store identities
// to the process incarnations the replicas currently report; incarnations
// advance on restart. An unreachable replica keeps its catalog incarnation.
func probeRF3RouteIncarnations(ctx context.Context, pool rf3SplitTopologyTransport, route *gateway.ReplicatedRoute) {
	for index, endpoint := range route.Replicas {
		attempt, cancel := context.WithTimeout(ctx, rf3NetworkTimeout)
		probe, probeErr := pool.ProbeReplicated(attempt, *route, endpoint, serviceauthz.CapabilityTopology)
		cancel()
		if probeErr == nil && probe != nil && probe.HasState {
			route.Replicas[index].NodeIncarnation = probe.State.Fence.NodeIncarnation
		}
	}
}

func (factory *rf3RetainedPruneFactory) OpenSourceCaptureActivationProposer(
	ctx context.Context, plan *splitcontroller.Plan, observed splitcontroller.Observation,
) (splitcontroller.SourceCaptureActivationProposer, func() error, error) {
	if factory == nil || ctx == nil || factory.tls == nil || factory.lease == nil ||
		plan == nil || observed.Catalog == nil {
		return nil, nil, errRF3Serving
	}
	session, release, err := openRF3SplitTopologySession(
		ctx, observed.Catalog, observed.SourceState.Binding,
		factory.tls, factory.authority, factory.lease,
		splitcontroller.SourceCaptureClientID(plan.OperationID()),
		splitcontroller.SourceCaptureTenant(plan.OperationID()),
		[]byte("vibedb/split-capture/retry-home\x00"), true, nil, factory.transport,
	)
	if err != nil {
		return nil, nil, err
	}
	proposer, err := splitcontroller.NewRF3SourceCaptureActivationProposer(
		plan.OperationID(), session,
	)
	if err != nil {
		return nil, release, errors.Join(err, release())
	}
	return rf3AuthorizedSourceCaptureActivationProposer{
		authority: factory.authority, proposer: proposer,
	}, release, nil
}

func (factory *rf3RetainedPruneFactory) OpenRetainedPruneProposer(
	ctx context.Context, plan *splitcontroller.Plan, observed splitcontroller.Observation,
) (splitcontroller.RetainedPruneProposer, func() error, error) {
	if factory == nil || ctx == nil || factory.tls == nil || factory.lease == nil ||
		plan == nil || observed.Catalog == nil || observed.Certificate == nil {
		return nil, nil, errRF3Serving
	}
	session, release, err := openRF3SplitTopologySession(
		ctx, observed.Catalog, observed.SourceState.Binding,
		factory.tls, factory.authority, factory.lease,
		splitcontroller.RetainedPruneClientID(plan.OperationID()),
		splitcontroller.RetainedPruneTenant(plan.OperationID()),
		[]byte("vibedb/split-prune/retry-home\x00"), false, plan.IndexRelations(), factory.transport,
	)
	if err != nil {
		return nil, nil, err
	}
	proposer, err := splitcontroller.NewRF3RetainedPruneProposerForPlan(
		plan, observed, session, plan.RetainedPruneKeyLimit(),
		rangesplit.DefaultRetainedPruneKeyBytes,
	)
	if err != nil {
		return nil, release, errors.Join(err, release())
	}
	return rf3AuthorizedRetainedPruneProposer{authority: factory.authority, proposer: proposer}, release, nil
}

// OpenSourceCaptureRetireProposer binds the retirement to the operation's
// retained-prune session as its replicated header describes it. That session
// is bound to the sealed source binding and carried the prune; the retirement
// is the last command it carries before settlement.
func (factory *rf3RetainedPruneFactory) OpenSourceCaptureRetireProposer(
	ctx context.Context, plan *splitcontroller.Plan, observed splitcontroller.Observation,
) (splitcontroller.SourceCaptureRetireProposer, func() error, error) {
	if plan == nil {
		return nil, nil, errRF3Serving
	}
	return factory.openOperationCaptureRetireProposer(ctx, plan.OperationID(), observed.Catalog)
}

func (factory *rf3RetainedPruneFactory) openOperationCaptureRetireProposer(
	ctx context.Context, operation splitcontroller.OperationID, catalog *gateway.Snapshot,
) (splitcontroller.SourceCaptureRetireProposer, func() error, error) {
	if factory == nil || factory.source == nil || ctx == nil || catalog == nil {
		return nil, nil, errRF3Serving
	}
	cleanup, _, release, err := factory.openRF3TopologySessionCleanup(ctx, catalog,
		splitcontroller.RetainedPruneClientID(operation), splitcontroller.RetainedPruneTenant(operation),
		[]byte("vibedb/split-prune/retry-home\x00"))
	if err != nil {
		return nil, nil, err
	}
	return rf3SourceCaptureRetireProposer{authority: factory.authority, operation: operation, cleanup: cleanup}, release, nil
}

func openRF3SplitTopologySession(
	ctx context.Context,
	catalog *gateway.Snapshot,
	binding replicatedstate.Binding,
	tls *rafttransport.PeerTLS,
	authority serviceauthz.Authority,
	lease *splitcontroller.RuntimeStoreLease,
	clientID replication.ID128,
	tenant []byte,
	retryDomain []byte,
	capture bool,
	indexRelations []replication.RelationID,
	transport rf3SplitTopologyTransportFactory,
) (*gateway.NativeSession, func() error, error) {
	if ctx == nil || catalog == nil || tls == nil || lease == nil ||
		clientID == (replication.ID128{}) || len(tenant) == 0 || len(retryDomain) == 0 {
		return nil, nil, errRF3Serving
	}
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	route, ok := catalog.ResolveReplicatedRoute(
		distribution.DistributionName(binding.Distribution), distribution.ShardID(binding.Shard), replicas[:0],
	)
	if !ok {
		return nil, nil, errRF3Serving
	}
	journalPath, err := lease.TopologySessionJournalPath()
	if capture {
		journalPath, err = lease.CaptureSessionJournalPath()
	}
	if err != nil {
		return nil, nil, err
	}
	pool, executor, err := openRF3SplitTopologyTransport(ctx, tls, transport)
	if err != nil {
		return nil, nil, err
	}
	release := func() error { return pool.Close() }
	authorized, err := serviceauthz.WithAuthority(ctx, authority)
	if err != nil {
		return nil, release, errors.Join(err, release())
	}
	// Bind control-session checks to authenticated current observations; never
	// relax NativeSessionMatchesControlBinding's exact fence.
	probeRF3RouteIncarnations(authorized, pool, &route)
	retryHome := rf3SplitTopologyRetryHome(retryDomain, clientID)
	journalBinding, err := gateway.NativeSessionJournalBinding(
		route, string(binding.Distribution), string(binding.Shard), tenant, 1,
		serviceauthz.CapabilityTopology,
	)
	if err != nil {
		return nil, release, errors.Join(err, release())
	}
	journal, err := gateway.OpenNativeSessionJournal(gateway.NativeSessionJournalOptions{
		Path: journalPath, ClientID: clientID, RetryHome: retryHome,
		MaxCommandBytes: replication.MaxCommandBytes, Binding: journalBinding,
	})
	if err != nil {
		return nil, release, errors.Join(err, release())
	}
	// A retained prune deletes moved rows from every relation the split moved,
	// so its session resolves exactly the base relation plus the plan's
	// global-index relations; capture activation touches only the base.
	var resolver gateway.BundleResolver = gateway.BaseRelationResolver{Relation: 1}
	if len(indexRelations) != 0 {
		resolver = gateway.ExactRelationResolver{Base: 1, Relations: indexRelations}
	}
	session, err := gateway.NewNativeSession(gateway.NativeSessionOptions{
		Executor: executor, Route: route,
		Distribution: string(binding.Distribution), Shard: string(binding.Shard),
		Tenant: tenant, ClientID: clientID, RetryHome: retryHome,
		Resolver: resolver, Journal: journal,
		ProposalCapability: serviceauthz.CapabilityTopology,
		MaxRelationBatches: 1 + len(indexRelations), MaxMutations: replication.MaxMutations,
		InitialCommandBytes: 4 << 10, MaxCommandBytes: replication.MaxCommandBytes,
	})
	if err != nil {
		return nil, release, errors.Join(err, release())
	}
	if session.Status().Pending {
		_, err = session.RetryPending(authorized)
	}
	if err == nil && !session.Status().Active {
		_, err = session.Open(authorized, math.MaxInt64)
	}
	if err != nil {
		return nil, release, errors.Join(err, release())
	}
	return session, release, nil
}

func openRF3SplitTopologyTransport(ctx context.Context, tls *rafttransport.PeerTLS,
	factory rf3SplitTopologyTransportFactory,
) (rf3SplitTopologyTransport, *gateway.ReplicatedExecutor, error) {
	if factory == nil {
		return newRF3SplitTopologyTransport(tls)
	}
	transport, err := factory(ctx)
	if err != nil {
		return nil, nil, err
	}
	if transport == nil {
		return nil, nil, errRF3Serving
	}
	executor, err := gateway.NewReplicatedExecutor(transport, 3, rf3RequestTimeout)
	if err != nil {
		return nil, nil, errors.Join(err, transport.Close())
	}
	return transport, executor, nil
}

func newRF3SplitTopologyTransport(tls *rafttransport.PeerTLS) (*gateway.AuthenticatedReplicatedClient, *gateway.ReplicatedExecutor, error) {
	pool, err := gateway.NewAuthenticatedReplicatedClient(gateway.AuthenticatedReplicatedClientOptions{
		TLS: tls,
		Dial: func(ctx context.Context, address string) (net.Conn, error) {
			return (&net.Dialer{Timeout: rf3NetworkTimeout}).DialContext(ctx, "tcp", address)
		},
		HandshakeDeadline: func() time.Time { return time.Now().Add(rf3NetworkTimeout) },
		MaxConnections:    4, MaxPerEndpoint: 2, MaxIdlePerEndpoint: 1, MaxHandshakes: 2,
		MaxWaiters: 4, MaxIdleAge: 30 * time.Second, MaxLifetime: 10 * time.Minute,
	})
	if err != nil {
		return nil, nil, err
	}
	executor, err := gateway.NewReplicatedExecutor(pool, 3, rf3RequestTimeout)
	if err != nil {
		return nil, nil, errors.Join(err, pool.Close())
	}
	return pool, executor, nil
}

func rf3SplitTopologyRetryHome(retryDomain []byte, clientID replication.ID128) replication.RetryHome {
	retryInput := make([]byte, 0, len(retryDomain)+len(clientID))
	retryInput = append(retryInput, retryDomain...)
	retryInput = append(retryInput, clientID[:]...)
	retryDigest := sha256.Sum256(retryInput)
	var retryHome replication.RetryHome
	copy(retryHome[:], retryDigest[:len(retryHome)])
	return retryHome
}

type rf3AuthorizedRetainedPruneProposer struct {
	authority serviceauthz.Authority
	proposer  splitcontroller.RetainedPruneProposer
}

type rf3AuthorizedSourceCaptureActivationProposer struct {
	authority serviceauthz.Authority
	proposer  splitcontroller.SourceCaptureActivationProposer
}

func (proposer rf3AuthorizedSourceCaptureActivationProposer) ProposeSourceCaptureActivation(
	ctx context.Context,
	operation splitcontroller.OperationID,
	fence raftservice.ServingFence,
	body []byte,
) error {
	authorized, err := serviceauthz.WithAuthority(ctx, proposer.authority)
	if err != nil {
		return err
	}
	return proposer.proposer.ProposeSourceCaptureActivation(
		authorized, operation, fence, body,
	)
}

// rf3SourceCaptureRetireProposer proposes the canonical retirement through the
// header-rebuilt retained-prune session. The retirement is accepted only when
// it applied; an index conflict (a later activation replaced the row) is an
// error the next wave replays as a no-op.
type rf3SourceCaptureRetireProposer struct {
	authority serviceauthz.Authority
	operation splitcontroller.OperationID
	cleanup   *gateway.NativeTopologySessionCleanup
}

func (proposer rf3SourceCaptureRetireProposer) ProposeSourceCaptureRetire(
	ctx context.Context, operation splitcontroller.OperationID, body []byte,
) error {
	retire, err := splitcapture.OpenRetire(body)
	if ctx == nil || proposer.cleanup == nil || operation != proposer.operation || err != nil ||
		retire.Operation != [32]byte(operation) {
		return errors.Join(errRF3Serving, err)
	}
	authorized, err := serviceauthz.WithAuthority(ctx, proposer.authority)
	if err != nil {
		return err
	}
	result, err := proposer.cleanup.SplitCaptureRetire(authorized, body)
	if err != nil {
		return err
	}
	if result.Completion.ResultCode != replicatedstate.ResultApplied || result.Outcome.AppliedIndex == 0 {
		return splitcontroller.ErrTopologyConflict
	}
	return nil
}

func (proposer rf3AuthorizedRetainedPruneProposer) ProposeRetainedPrune(
	ctx context.Context, operation splitcontroller.OperationID,
	fence raftservice.ServingFence, batch rangesplit.RetainedPruneBatch,
) error {
	authorized, err := serviceauthz.WithAuthority(ctx, proposer.authority)
	if err != nil {
		return err
	}
	return proposer.proposer.ProposeRetainedPrune(authorized, operation, fence, batch)
}

var _ splitcontroller.RetainedPruneProposerFactory = (*rf3RetainedPruneFactory)(nil)
var _ splitcontroller.SourceCaptureActivationProposerFactory = (*rf3RetainedPruneFactory)(nil)
var _ splitcontroller.SourceCaptureRetireProposerFactory = (*rf3RetainedPruneFactory)(nil)
