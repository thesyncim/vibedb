package gateway

import "context"

// CatalogDurableRequestRouteResolver resolves a sealed logical target
// against the currently published physical RF3 allocation. It accepts endpoint
// and leader movement only when every immutable logical authority witness still
// matches the recipe; schema or lineage drift fails closed before proposal.
type CatalogDurableRequestRouteResolver struct {
	catalog *CatalogHolder
	archive SplitAbortLookup
}

// NewArchivedRequestRouteResolver also permits read-only split receipt lookups.
func NewArchivedRequestRouteResolver(catalog *CatalogHolder, archive SplitAbortLookup) (*CatalogDurableRequestRouteResolver, error) {
	r, err := NewCatalogDurableRequestRouteResolver(catalog)
	if err == nil {
		r.archive = archive
	}
	return r, err
}

func NewCatalogDurableRequestRouteResolver(
	catalog *CatalogHolder,
) (*CatalogDurableRequestRouteResolver, error) {
	if catalog == nil || catalog.Current() == nil {
		return nil, ErrDurableRequest
	}
	return &CatalogDurableRequestRouteResolver{catalog: catalog}, nil
}

func (resolver *CatalogDurableRequestRouteResolver) ResolveDurableRequestTarget(
	ctx context.Context,
	target DurableRequestLogicalTarget,
) (ReplicatedRoute, error) {
	route, err := resolver.resolveRecoveryGroup(ctx, target, nil)
	if err != nil {
		return ReplicatedRoute{}, err
	}
	if !durableRequestRouteMatchesTarget(route, target) {
		return ReplicatedRoute{}, ErrDurableRequestRouteMismatch
	}
	return route, nil
}

// resolveRecoveryGroup locates the original Raft state machine for a
// read-only transaction lookup. A retained shard can have new ownership
// fences after a split. A replacement group cannot attest to its history.
func (resolver *CatalogDurableRequestRouteResolver) resolveRecoveryGroup(
	ctx context.Context,
	target DurableRequestLogicalTarget,
	dst []ReplicatedEndpoint,
) (ReplicatedRoute, error) {
	if resolver == nil || resolver.catalog == nil || ctx == nil {
		return ReplicatedRoute{}, ErrDurableRequest
	}
	if err := ctx.Err(); err != nil {
		return ReplicatedRoute{}, err
	}
	snapshot := resolver.catalog.Current()
	if snapshot == nil {
		return ReplicatedRoute{}, ErrDurableRequestUnavailable
	}
	entry, ok := snapshot.replicatedShardAt(target.Distribution, target.Shard)
	if !ok || entry.group != target.Group {
		return ReplicatedRoute{}, ErrDurableRequestRouteMismatch
	}
	route, ok := snapshot.replicatedRouteFromEntry(entry, dst)
	if !ok || !validReplicatedRoute(route) {
		return ReplicatedRoute{}, ErrDurableRequestRouteMismatch
	}
	return route, nil
}

var _ DurableRequestRouteResolver = (*CatalogDurableRequestRouteResolver)(nil)
