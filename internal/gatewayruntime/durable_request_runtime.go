package gatewayruntime

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

var durableRequestServiceTenant = [...]byte{
	'v', 'i', 'b', 'e', 'd', 'b', '/', 's', 'y', 's', 't', 'e', 'm', '/',
	'r', 'e', 'q', 'u', 'e', 's', 't', '-', 'l', 'e', 'd', 'g', 'e', 'r', 0,
}

// ReceiptOpener borrows an authenticated stream from the gateway control pool.
type ReceiptOpener func(context.Context, gateway.ReplicatedEndpoint, time.Time) (rafttransport.PeerConnection, error)

type replicatedDurableRuntimeOptions struct {
	AbortLookup    gateway.SplitAbortLookup
	LocalCommit    gateway.DirectCommitLookup
	Planner        *gateway.Executor
	Catalog        *gateway.CatalogHolder
	CatalogControl *gateway.ReplicatedCatalogAuthority
	Replicated     *gateway.ReplicatedExecutor
	Authority      serviceauthz.Authority
	AckKey         gateway.DurableRequestAckDerivationKey
	JournalBase    string
	Logf           func(string, ...any)
}

// newReplicatedDurableRuntime builds the single shipped RF3 request path. All
// components share one authenticated ledger topology and one journal-backed
// execution-pin authority; a missing input aborts startup instead of enabling
// the legacy in-memory transaction path.
func newReplicatedDurableRuntime(
	options replicatedDurableRuntimeOptions,
) (*replicatedDurableRequestService, error) {
	if options.Planner == nil || options.Catalog == nil || options.CatalogControl == nil ||
		options.Replicated == nil || !options.Authority.Valid() ||
		options.AckKey == (gateway.DurableRequestAckDerivationKey{}) || options.JournalBase == "" {
		return nil, errInvalidDurableRequestAdapter
	}
	topologyHolder, err := options.CatalogControl.RequestLedgerDirectory()
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	rf3, err := gateway.NewReplicatedRequestLedgerRF3(gateway.ReplicatedRequestLedgerRF3Options{
		Executor: options.Replicated, Service: options.Authority,
		ServiceTenant: durableRequestServiceTenant[:],
	})
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	ledger, err := gateway.NewDurableRequestLedgerRF3(rf3)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	resolver, err := gateway.NewArchivedRequestRouteResolver(options.Catalog, options.AbortLookup)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	waves, err := gateway.NewDurableRequestLifecycleRunner(ledger, resolver, options.Replicated, options.Authority)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	payloads, err := gateway.NewDurableRequestDynamicPayloadStore(ledger)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	sessions, err := gateway.NewJournaledDurableRequestExecutionPinSessionFactory(
		options.Replicated, filepath.Clean(options.JournalBase)+".durable-pins", options.Authority,
	)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	pins, err := gateway.NewNativeDurableRequestExecutionPinAuthority(options.Replicated, sessions)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	terminal, err := gateway.NewDurableRequestTerminalCoordinator(
		ledger, options.Replicated, options.Authority,
	)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	terminalAuthority, err := gateway.NewNativeDurableRequestTerminalAuthorityProvider(
		options.AckKey, options.Authority,
	)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	runner, err := gateway.NewDurableRequestDistributedRunner(
		ledger, resolver, waves, payloads, terminal, terminalAuthority, pins,
	)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	requests, err := gateway.NewDurableRequestService(topologyHolder, ledger, runner, pins)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	issuers, err := gateway.NewReplicatedIssuerAuthority(
		options.CatalogControl, topologyHolder, ledger, authenticatedIssuerTenantResolver{},
	)
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	sql, err := gateway.NewDurableSQLRequestExecutor(gateway.DurableSQLRequestExecutorOptions{
		LocalCommit: bindDirectCommitTenant(options.LocalCommit),
		Planner:     options.Planner, ReplicatedData: options.Replicated, Requests: requests,
		RecoveryLease:        gateway.DefaultInteractiveTxnLease,
		PlanningLeaseSpan:    requestledger.MaxPlanningLeaseSpan,
		SingleTargetFastPath: true,
	})
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	service, err := newReplicatedDurableRequestService(issuers, sql)
	if err != nil {
		return nil, err
	}
	recovery, err := gateway.NewDurableRequestRecovery(gateway.DurableRequestRecoveryOptions{
		Topology: topologyHolder, Requests: requests,
		Scanner: options.Replicated, Pins: options.Replicated,
		RoutingVersion: func() uint64 {
			if snapshot := options.Catalog.Current(); snapshot != nil {
				return snapshot.Generation()
			}
			return 0
		},
		Logf: options.Logf,
	})
	if err != nil {
		return nil, errors.Join(err, errInvalidDurableRequestAdapter)
	}
	service.requests = requests
	service.recovery = recovery
	return service, nil
}

// Bind the retained command to the same authenticated tenant used for the
// issuer check. The shard separately enforces the active DataWrite policy.
func bindDirectCommitTenant(lookup gateway.DirectCommitLookup) gateway.DirectCommitLookup {
	if lookup == nil {
		return nil
	}
	return func(ctx context.Context, view replication.CommandView, manifest [32]byte, peer gateway.ReplicatedEndpoint) (int64, bool) {
		auth, ok := serviceauthz.FromContext(ctx)
		if !ok {
			return 0, false
		}
		tenant, err := authenticatedIssuerTenantFor(auth)
		if err != nil || !bytes.Equal(tenant[:], view.Tenant) {
			return 0, false
		}
		return lookup(ctx, view, manifest, peer)
	}
}
