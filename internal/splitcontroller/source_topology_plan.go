package splitcontroller

import (
	"math"

	"github.com/thesyncim/vibedb/gateway"
)

// openSourceTopologyPlan consumes only a catalog-committed intent and action
// witness. Global publications for other distributions do not invalidate an
// accepted action. Its affected distribution and every source command fence
// must still agree with the original immutable split authority.
func openSourceTopologyPlan(raw []byte, current *gateway.Snapshot, payload remoteStepPayload, observed Observation) (*Plan, error) {
	plan, err := OpenPlanIntent(raw, current)
	if err != nil || plan.sourceAuthority == nil {
		return nil, ErrSourceTopology
	}
	sourceGen := plan.originCurrent
	if sourceGen == 0 {
		sourceGen, _ = plan.CatalogGeneration()
	}
	if sourceGen == 0 || sourceGen == math.MaxUint64 ||
		payload.Catalog < sourceGen || current.Generation() < payload.Catalog {
		return nil, ErrSourceTopology
	}
	manifest, ok := current.Manifest(plan.source.Distribution)
	if !ok {
		return nil, ErrSourceTopology
	}
	published := manifest.Version() != plan.source.RoutingVersion
	if published && payload.Catalog < sourceGen+1 {
		return nil, ErrSourceTopology
	}
	authority := plan.sourceAuthority
	var epBuf [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	route, ok := current.ResolveReplicatedRoute(plan.source.Distribution, plan.source.Shard, epBuf[:0])
	if !ok || route.Group != authority.Group || route.AllocationGeneration != uint64(plan.source.AllocationGeneration) ||
		route.LogicalSchemaDigest != authority.LogicalSchemaDigest || route.Command != observed.SourceServing.Command ||
		route.Command.ReplicaSetVersion != authority.Command.ReplicaSetVersion ||
		route.Command.ActivePolicyGeneration != authority.Command.ActivePolicyGeneration ||
		route.Command.ProtectionEpoch != authority.Command.ProtectionEpoch ||
		route.Command.SchemaGeneration != authority.Command.SchemaGeneration ||
		route.Command.RelationManifestDigest != authority.Command.RelationManifestDigest {
		return nil, ErrSourceTopology
	}
	if !published && route.Command != authority.Command {
		return nil, ErrSourceTopology
	}
	if published && (route.Command.OwnershipEpoch != uint64(plan.children[plan.retained].OwnershipEpoch) ||
		route.Command.RoutingVersion != uint64(plan.targetManifest.Version()) ||
		route.Command.RouteGeneration != plan.planTargetRouteGeneration()) {
		return nil, ErrSourceTopology
	}
	return plan, nil
}

func (plan *Plan) validSourceTopologyPruneCertificate(payload remoteStepPayload, observed Observation, certificate gateway.RetainedPruneCertificate) bool {
	if observed.Certificate == nil || payload.Catalog < plan.planTargetRouteGeneration() || plan.partitioner.VerifyCutoverCertificate(*observed.Certificate) != nil ||
		plan.partitioner.ValidateRetainedPruneAuthority(plan.targetManifest, plan.planTargetRouteGeneration(), *observed.Certificate) != nil {
		return false
	}
	manifestDigest, err := gateway.DistributionManifestDigest(plan.targetManifest)
	if err != nil {
		return false
	}
	retained := plan.children[plan.retained].Range
	binding := gateway.RetainedPruneCertificateBinding{Generation: payload.Catalog, Operation: [32]byte(plan.operation), PlanDigest: plan.partitioner.Digest(), CutoverDigest: observed.Certificate.Digest(), TargetManifestDigest: manifestDigest,
		RetainedRange: retained, RetainedRangeLineage: gateway.RetainedRangeLineageDigest(manifestDigest, retained)}
	return certificate.ValidFor(binding) && certificate.CatalogDrain().ValidFor(clusterPlanCatalogDrainRequest(plan.catalogDrainRequestAt(payload.Catalog, payload.CatalogDigest)))
}
