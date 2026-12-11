package splitcontroller

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rangesplit"
)

type ClusterCatalogDrainCertifier interface {
	CertifyClusterCatalogDrain(
		context.Context, gateway.ClusterCatalogDrainRequest,
	) (gateway.ClusterCatalogDrainCertificate, error)
}

// ClusterPlanCatalogDrainAuthority adapts the gateway roster's authenticated
// drain protocol to split reconciliation. The complete certificate, rather
// than a process-local boolean, crosses the gateway-to-shard authority boundary.
type ClusterPlanCatalogDrainAuthority struct{ Certifier ClusterCatalogDrainCertifier }

func (authority ClusterPlanCatalogDrainAuthority) ObservePlanCatalogDrain(
	ctx context.Context, request PlanCatalogDrainRequest,
) (PlanCatalogDrainProof, error) {
	if authority.Certifier == nil || ctx == nil || request.RequestDigest == ([sha256.Size]byte{}) {
		return PlanCatalogDrainProof{}, fmt.Errorf("%w: drain request invalid", ErrPlanObservation)
	}
	clusterRequest := clusterPlanCatalogDrainRequest(request)
	certificate, err := authority.Certifier.CertifyClusterCatalogDrain(ctx, clusterRequest)
	if err != nil {
		return PlanCatalogDrainProof{}, fmt.Errorf("%w: catalog drain certification: %w", ErrPlanObservation, err)
	}
	if !certificate.ValidFor(clusterRequest) {
		return PlanCatalogDrainProof{}, fmt.Errorf("%w: catalog drain certificate invalid for request", ErrPlanObservation)
	}
	return PlanCatalogDrainProof{RequestDigest: request.RequestDigest, Certificate: certificate}, nil
}

func validCatalogDrainCertificate(
	plan *Plan, catalog *gateway.Snapshot, certificate gateway.ClusterCatalogDrainCertificate,
) bool {
	if plan == nil || catalog == nil {
		return false
	}
	stage, err := plan.catalogStage(catalog)
	if err != nil || stage != catalogTarget {
		return false
	}
	digest, err := gateway.CatalogSnapshotDigest(catalog)
	if err != nil {
		return false
	}
	request := planCatalogDrainRequestAt(plan, catalog.Generation(), digest)
	return certificate.ValidFor(clusterPlanCatalogDrainRequest(request))
}

func retainedPruneCertificateBinding(
	plan *Plan, catalog *gateway.Snapshot, cutover rangesplit.CutoverCertificate,
) (gateway.RetainedPruneCertificateBinding, error) {
	return retainedPruneCertificateBindingAt(plan, catalog, catalog.Generation(), cutover)
}

func retainedPruneCertificateBindingAt(
	plan *Plan, catalog *gateway.Snapshot, generation uint64, cutover rangesplit.CutoverCertificate,
) (gateway.RetainedPruneCertificateBinding, error) {
	if plan == nil || catalog == nil || generation < plan.planTargetRouteGeneration() ||
		generation > catalog.Generation() || plan.partitioner == nil ||
		plan.partitioner.VerifyCutoverCertificate(cutover) != nil {
		return gateway.RetainedPruneCertificateBinding{}, ErrTopologyConflict
	}
	stage, err := plan.catalogStage(catalog)
	if err != nil || stage != catalogTarget {
		return gateway.RetainedPruneCertificateBinding{}, ErrTopologyConflict
	}
	manifest, ok := catalog.Manifest(plan.source.Distribution)
	if !ok || plan.partitioner.ValidateRetainedPruneAuthority(manifest, plan.planTargetRouteGeneration(), cutover) != nil {
		return gateway.RetainedPruneCertificateBinding{}, ErrTopologyConflict
	}
	manifestDigest, err := gateway.DistributionManifestDigest(manifest)
	if err != nil {
		return gateway.RetainedPruneCertificateBinding{}, errors.Join(ErrTopologyConflict, err)
	}
	retained := plan.children[plan.retained].Range
	return gateway.RetainedPruneCertificateBinding{
		Generation: generation, Operation: [sha256.Size]byte(plan.operation),
		PlanDigest: plan.partitioner.Digest(), CutoverDigest: cutover.Digest(),
		TargetManifestDigest: manifestDigest, RetainedRange: retained,
		RetainedRangeLineage: gateway.RetainedRangeLineageDigest(manifestDigest, retained),
	}, nil
}

func deriveRetainedPruneCertificate(
	plan *Plan, catalog *gateway.Snapshot, cutover rangesplit.CutoverCertificate,
	drain gateway.ClusterCatalogDrainCertificate,
) (gateway.RetainedPruneCertificate, error) {
	if !validCatalogDrainCertificate(plan, catalog, drain) {
		return gateway.RetainedPruneCertificate{}, ErrTopologyConflict
	}
	binding, err := retainedPruneCertificateBinding(plan, catalog, cutover)
	if err != nil {
		return gateway.RetainedPruneCertificate{}, err
	}
	certificate, err := gateway.NewRetainedPruneCertificate(binding, drain)
	if err != nil {
		return gateway.RetainedPruneCertificate{}, errors.Join(ErrTopologyConflict, err)
	}
	return certificate, nil
}

func validRetainedPruneCertificate(
	plan *Plan, catalog *gateway.Snapshot, cutover rangesplit.CutoverCertificate,
	certificate gateway.RetainedPruneCertificate,
) bool {
	if plan == nil || catalog == nil {
		return false
	}
	certGen := certificate.Binding().Generation
	if certGen == catalog.Generation() {
		binding, err := retainedPruneCertificateBinding(plan, catalog, cutover)
		if err != nil || !certificate.ValidFor(binding) ||
			!validCatalogDrainCertificate(plan, catalog, certificate.CatalogDrain()) {
			return false
		}
		raw, err := gateway.AppendRetainedPruneCertificate(nil, certificate)
		if err != nil {
			return false
		}
		opened, err := gateway.OpenRetainedPruneCertificate(raw)
		return err == nil && opened.ValidFor(binding) && opened.Digest() == certificate.Digest()
	}
	if certGen < plan.planTargetRouteGeneration() || certGen > catalog.Generation() {
		return false
	}
	binding, err := retainedPruneCertificateBindingAt(plan, catalog, certGen, cutover)
	if err != nil || !certificate.ValidFor(binding) {
		return false
	}
	drain := certificate.CatalogDrain()
	request := planCatalogDrainRequestAt(plan, certGen, drain.Request.CatalogDigest)
	if !drain.ValidFor(clusterPlanCatalogDrainRequest(request)) {
		return false
	}
	raw, err := gateway.AppendRetainedPruneCertificate(nil, certificate)
	if err != nil {
		return false
	}
	opened, err := gateway.OpenRetainedPruneCertificate(raw)
	return err == nil && opened.ValidFor(binding) && opened.Digest() == certificate.Digest()
}
