package rf3cluster

import (
	"context"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

type gatewayStack struct {
	decisions    *gateway.ReplicatedDecisionStore
	participants *gateway.ReplicatedShardParticipantStore
	coord        *distributedtxn.InteractiveCoordinator
	clock        *hlc.Clock
}

func (c *Cluster) buildCatalogSnapshotLocked() (*gateway.Snapshot, error) {
	gen := c.catalogGeneration.Add(1)
	cfg := distribution.ClusterConfig{
		Distributions: make([]distribution.DistributionSpec, 0, len(c.tableOrder)),
		Placements:    make([]distribution.TablePlacement, 0, len(c.tableOrder)),
		Manifests:     make([]*distribution.Manifest, 0, len(c.tableOrder)),
	}
	endpoints := make(map[distribution.EndpointID]string)
	descriptors := make([]gateway.ReplicatedShardDescriptor, 0)
	profiles := make([]gateway.ReplicatedTableProfile, 0, len(c.tableOrder))
	indexes := make([]gateway.IndexDescriptor, 0, len(c.tableOrder))

	for _, tableName := range c.tableOrder {
		tidx, _ := c.tableIdx.GetString(tableName)
		topo := c.tableTopos[tidx]
		spec := topo.spec
		cfg.Distributions = append(cfg.Distributions, distribution.DistributionSpec{
			Name:          spec.distribution,
			Arity:         1,
			MapperVersion: distribution.NativeMapperVersion,
		})
		cfg.Placements = append(cfg.Placements, distribution.TablePlacement{
			Table:        spec.name,
			Distribution: spec.distribution,
			Columns:      []string{"/id"},
		})

		shards := make([]distribution.Shard, 0, len(topo.ranges))
		for _, r := range topo.ranges {
			leaders := make([]distribution.EndpointID, rf3Voters)
			for m := 0; m < rf3Voters; m++ {
				rep := r.descriptor.Replicas[m]
				leaders[m] = rep.Endpoint
				endpoints[rep.Endpoint] = fmt.Sprintf("fixture-data/%s-n%d", r.shardID, m+1)
				endpoints[rep.NativeEndpoint] = logicalRPCAddr(m)
				endpoints[rep.ControlEndpoint] = fmt.Sprintf("fixture-control/%s-n%d", r.shardID, m+1)
			}
			shards = append(shards, distribution.Shard{
				ID:                   r.shardID,
				AllocationGeneration: distribution.ShardAllocationGeneration(r.allocGen),
				Range:                r.keyRange,
				Leaders:              leaders,
				Epoch:                distribution.OwnershipEpoch(r.descriptor.Command.OwnershipEpoch),
			})
			descriptors = append(descriptors, r.descriptor)
		}
		manifest, err := distribution.NewManifest(spec.distribution, distribution.RoutingVersion(17+gen-1), shards)
		if err != nil {
			return nil, fmt.Errorf("NewManifest(%s): %w", spec.name, err)
		}
		cfg.Manifests = append(cfg.Manifests, manifest)

		auth0 := defaultAuthorityProfile()
		profiles = append(profiles, gateway.ReplicatedTableProfile{
			Table:               spec.name,
			Relation:            1,
			PrimaryKeys:         []string{"/id"},
			SchemaGeneration:    auth0.SchemaGeneration,
			LogicalSchemaDigest: spec.logicalSchema,
			MaxKeyBytes:         256,
			MaxDocumentBytes:    4 << 20,
		})
		indexes = append(indexes, spec.indexDesc)
	}

	return gateway.NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, gen, indexes, nil, descriptors, profiles,
	)
}

// gatewayLease is the interactive record lease of the cluster's gateway.
const gatewayLease = 2 * time.Second

// openGatewayStack opens one gateway incarnation. Each draws a fresh random
// salt and keeps its decisions in replicated records, so a replacement
// shares nothing with the gateway it replaces.
func (c *Cluster) openGatewayStack() (*gatewayStack, error) {
	clock := hlc.NewClock(nil, 50*time.Millisecond)
	store, err := gateway.NewReplicatedShardParticipantStore(gateway.ReplicatedShardParticipantStoreOptions{
		Catalog:   c.holder,
		Executor:  c.replicatedExec,
		Authority: c.userAuth,
		Clock:     clock,
	})
	if err != nil {
		return nil, fmt.Errorf("NewReplicatedShardParticipantStore: %w", err)
	}
	decisions, err := gateway.NewReplicatedDecisionStore(gateway.ReplicatedDecisionStoreOptions{
		Participants: store, Lease: gatewayLease,
	})
	if err != nil {
		return nil, fmt.Errorf("NewReplicatedDecisionStore: %w", err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:         clock,
		Decisions:     decisions,
		Participants:  store,
		Isolation:     distributedtxn.IsolationSerializable,
		PendingTxnTTL: -1,
	})
	if err != nil {
		return nil, fmt.Errorf("NewInteractiveCoordinator: %w", err)
	}
	return &gatewayStack{
		decisions:    decisions,
		participants: store,
		coord:        coord,
		clock:        clock,
	}, nil
}

// stop abandons the stack without resolving anything, as a lost gateway
// does: its leases are no longer renewed by its traffic.
func (st *gatewayStack) stop() error {
	if st == nil {
		return nil
	}
	return st.decisions.Close()
}

func (c *Cluster) currentGateway() *gatewayStack {
	c.gwMu.RLock()
	st := c.gw
	c.gwMu.RUnlock()
	return st
}

func (c *Cluster) authContext(ctx context.Context) (context.Context, error) {
	return serviceauthz.WithAuthority(ctx, c.userAuth)
}
