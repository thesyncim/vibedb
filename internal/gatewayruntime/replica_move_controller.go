package gatewayruntime

import (
	"context"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rebalance"
	"github.com/thesyncim/vibedb/internal/rebalanceexec"
)

// gatewayReplicaMoveControls names only shard-control capabilities which do
// not yet have shipped clients. The catalog journal, membership proposal path,
// and catalog publication are concrete gateway services. Cluster catalog drain
// is an authenticated fanout capability and must be supplied explicitly; a
// local CatalogHolder is never sufficient move-completion authority.
type gatewayReplicaMoveControls struct {
	Observer rebalance.ReplicatedMoveObserver
	// HealthObservations is the authenticated shard-control client shared with
	// the failure scheduler. It only supplies current liveness/donor cuts.
	HealthObservations gatewayReplicaObservationClient
	// Capacity is the authenticated, one-shot physical accounting client used
	// by the scaling planner. It is kept separate from health observations so a
	// liveness success can never be interpreted as zero demand.
	Capacity       scalingCapacityReader
	GrantInstaller gatewayMembershipGrantInstaller
	Enroller       gatewayMembershipEnrollmentInstaller
	Routes         rebalanceexec.MoveRouteResolver
	Membership     rebalanceexec.MembershipClient
	Snapshots      rebalanceexec.SnapshotSource
	Bootstrap      rebalanceexec.SnapshotBootstrapClient
	Awaiter        rebalanceexec.MoveAwaiter
	Ownership      rebalanceexec.OwnershipProposer
	Drainer        rebalanceexec.CatalogDrainCertifier
	Retirement     rebalanceexec.SourceRetirer
}

func newGatewayReplicaMoveController(
	authority *gateway.ReplicatedCatalogAuthority,
	replicated *gateway.ReplicatedExecutor,
	controls gatewayReplicaMoveControls,
) (*rebalanceexec.Controller, error) {
	if authority == nil || replicated == nil || controls.Observer == nil ||
		controls.Membership == nil ||
		controls.Drainer == nil {
		return nil, rebalanceexec.ErrControllerConfig
	}
	executor, err := rebalanceexec.New(rebalanceexec.Options{
		Directory: authority, Observer: controls.Observer,
		Routes: controls.Routes, Grants: authority, Membership: controls.Membership,
		Snapshots: controls.Snapshots, Bootstrap: controls.Bootstrap,
		Awaiter: controls.Awaiter, Ownership: controls.Ownership,
		Catalog: authority, Drainer: controls.Drainer, Retirer: controls.Retirement,
	})
	if err != nil {
		return nil, err
	}
	controller, err := rebalanceexec.NewController(authority, authority, controls.Observer, executor)
	if err != nil {
		return nil, err
	}
	if source, ok := controls.Snapshots.(rebalanceexec.SnapshotAbandonmentClient); ok {
		controller.InstallAbandonmentScheduler(&rebalanceexec.AbandonmentScheduler{
			Directory: authority, Authority: rebalanceexec.CatalogAbandonmentAuthority{Journal: authority},
			Source: source, MaxRecords: 64, MaxBytes: 4 << 30,
		})
	}
	return controller, nil
}

type replicaMovePassRunner interface {
	RunPass(context.Context) (rebalanceexec.ControllerPass, error)
}
