package gateway

import (
	"context"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// SplitAbortLookup reads a verified, positive receipt from local storage
// (empty endpoint) or a certified child voter. A miss never proves release.
type SplitAbortLookup func(context.Context, ReplicatedEndpoint, raftmember.GroupKey, replicatedstate.SplitReceiptChallenge) (int64, bool)

func archivedAbort(ctx context.Context, resolver DurableRequestRouteResolver, t DurableRequestLogicalTarget, recipe DurableRequestRecipe, coord ReplicatedRoute, ordinal uint32) bool {
	r, ok := resolver.(*CatalogDurableRequestRouteResolver)
	if !ok || r == nil || r.archive == nil || r.catalog == nil || ctx.Err() != nil {
		return false
	}
	s := r.catalog.Current()
	if s == nil {
		return false
	}
	if current, present := s.replicatedShardAt(t.Distribution, t.Shard); present && current.group == t.Group {
		return false
	}
	old := ReplicatedRoute{Group: t.Group, RangeIdentity: t.RangeIdentity, LineageDigest: t.LineageDigest, ForwardingRuleDigest: t.ForwardingRuleDigest}
	old.Command.RelationManifestDigest = t.RelationManifestDigest
	e := replicatedstate.SplitAbortEvidence{Pin: distributedtxn.Digest(recipe.Contract.PinDigest), Mutation: t.MutationDigest}
	if e.Pin == (distributedtxn.Digest{}) || e.Mutation == (distributedtxn.Digest{}) || uint64(ordinal) >= recipe.TargetCount {
		return false
	}
	if ordinal == recipe.Identity.CoordinatorOrdinal {
		e.TargetCount = recipe.TargetCount
	} else {
		e.Coordinator = coord.Group.GroupID
		e.Incarnation = coord.Group.ShardIncarnation
		e.Allocation = coord.AllocationGeneration
		if e.Allocation == 0 {
			return false
		}
	}
	var seen receiptPeers
	var previous replicatedstate.SplitReceiptChallenge
	for i := range s.replicatedShards {
		leaf := &s.replicatedShards[i]
		o := leaf.splitOrigin
		if o == nil || s.config.Manifests[leaf.manifest].Distribution() != t.Distribution || o.SchemaGeneration != t.SchemaGeneration || leaf.command.SchemaGeneration != t.SchemaGeneration ||
			o.Creation.Fence.ProtectionEpoch != leaf.command.ProtectionEpoch || o.Creation.Fence.ActivePolicyGeneration != leaf.command.ActivePolicyGeneration {
			continue
		}
		hints, ok := o.receiptAuthority(old, leaf)
		if !ok {
			continue
		}
		b := replicatedstate.Binding{ClusterID: t.Group.ClusterID, ClusterIncarnation: t.Group.ClusterIncarnation, TopologyRecoveryEpoch: t.Group.TopologyRecoveryEpoch,
			ShardIncarnation: t.Group.ShardIncarnation, GroupID: t.Group.GroupID, Distribution: string(t.Distribution), Shard: string(t.Shard), SchemaGeneration: t.SchemaGeneration,
			ProtectionEpoch: leaf.command.ProtectionEpoch, ActivePolicyGeneration: leaf.command.ActivePolicyGeneration}
		q := e.Challenge(b, t.RelationManifestDigest, recipe.Identity.ID)
		// Sibling ranges often share all their voters. A lookup is keyed
		// by parent and challenge, not by the child that led us there.
		if q != previous {
			seen.count = 0
			previous = q
		}
		var verified bool
		visit := func(peer ReplicatedEndpoint) bool {
			if ctx.Err() != nil || r.catalog.Current() != s {
				return true // Stop looking without accepting a stale result.
			}
			if !seen.first(peer) {
				return false
			}
			scalar, ok := r.archive(ctx, peer, t.Group, q)
			verified = ok && (scalar == 0 || scalar == int64(ordinal)+1)
			return verified
		}
		if visit(ReplicatedEndpoint{}) || s.visitReceiptHolders(hints, visit) {
			return verified && ctx.Err() == nil && r.catalog.Current() == s
		}
		for _, v := range s.replicatedReplicas[leaf.replicaBase : int(leaf.replicaBase)+int(leaf.replicaCount)] {
			if visit(v) {
				return verified && ctx.Err() == nil && r.catalog.Current() == s
			}
		}
	}
	return false
}
