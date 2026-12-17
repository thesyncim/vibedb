package gateway

import (
	"context"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/routegate"
)

// RequestLedgerSplit names two pre-enrolled private RF3 groups. Their
// addresses and fences must match the certified catalog exactly.
type RequestLedgerSplit struct {
	Parent      replication.Digest
	Left, Right DurableRequestLedgerRange
	Epoch       uint64
}

func ledgerStateRange(r DurableRequestLedgerRange) replicatedstate.RequestLedgerRange {
	return replicatedstate.RequestLedgerRange{Start: r.Start, End: r.End, Identity: requestledger.Digest(r.Identity)}
}

func ledgerBinding(s *Snapshot, r ReplicatedRoute) (replicatedstate.Binding, error) {
	manifest, ok := s.Manifest(r.Distribution)
	if !ok {
		return replicatedstate.Binding{}, ErrReplicatedCatalog
	}
	i, meta := manifestShardOrdinal(manifest, r.Shard)
	if i < 0 {
		return replicatedstate.Binding{}, ErrReplicatedCatalog
	}
	return replicatedstate.Binding{ClusterID: r.Group.ClusterID, ClusterIncarnation: r.Group.ClusterIncarnation,
		TopologyRecoveryEpoch: r.Group.TopologyRecoveryEpoch, Distribution: string(r.Distribution), Shard: string(r.Shard),
		AllocationGeneration: r.AllocationGeneration, ShardIncarnation: r.Group.ShardIncarnation, GroupID: r.Group.GroupID,
		ActivePolicyGeneration: r.Command.ActivePolicyGeneration, ProtectionEpoch: r.Command.ProtectionEpoch, OwnershipEpoch: r.Command.OwnershipEpoch,
		SchemaGeneration: r.Command.SchemaGeneration, RoutingVersion: r.Command.RoutingVersion, RouteGeneration: r.Command.RouteGeneration, OwnedRange: meta.Range}, nil
}

type ledgerTransfer struct {
	parent   DurableRequestLedgerRange
	bindings [3]replicatedstate.Binding
	freeze   routegate.Command
	next     *Snapshot
}

func (p RequestLedgerSplit) prepare(base *Snapshot) (ledgerTransfer, error) {
	var t ledgerTransfer
	if base == nil || base.durableRequestLedgerTopology == nil || base.tableRetirement != nil || p.Epoch == 0 {
		return t, ErrReplicatedCatalog
	}
	ranges := base.durableRequestLedgerTopology.Ranges
	pos := -1
	for i, r := range ranges {
		if r.Identity == p.Parent {
			t.parent = r
			pos = i
		}
	}
	if pos < 0 {
		return t, ErrReplicatedCatalog
	}
	for i, r := range ranges {
		if (i != pos && r.Route.Group.GroupID == t.parent.Route.Group.GroupID) ||
			r.Route.Group.GroupID == p.Left.Route.Group.GroupID ||
			r.Route.Group.GroupID == p.Right.Route.Group.GroupID {
			return t, ErrReplicatedCatalog
		}
	}
	if p.Left.Route.Group.GroupID == p.Right.Route.Group.GroupID {
		return t, ErrReplicatedCatalog
	}
	// Construct the only permitted change here. No caller-supplied catalog
	// document can use this path to bypass another transition check.
	next := snapshotWithCatalogLineage(base, base.indexIDHighWater, base.shardGenerationHighWaters)
	next.generation++
	next.planCache.Store(nil)
	updated := make([]DurableRequestLedgerRange, 0, len(ranges)+1)
	updated = append(updated, ranges[:pos]...)
	updated = append(updated, p.Left, p.Right)
	updated = append(updated, ranges[pos+1:]...)
	if err := next.attachDurableRequestLedgerTopology(DurableRequestLedgerTopology{Generation: next.generation, Ranges: updated}); err != nil {
		return t, err
	}
	for i, r := range [...]ReplicatedRoute{t.parent.Route, p.Left.Route, p.Right.Route} {
		b, err := ledgerBinding(base, r)
		if err != nil || b.ClusterID != t.parent.Route.Group.ClusterID ||
			b.ClusterIncarnation != t.parent.Route.Group.ClusterIncarnation || b.TopologyRecoveryEpoch != t.parent.Route.Group.TopologyRecoveryEpoch {
			return t, ErrReplicatedCatalog
		}
		t.bindings[i] = b
	}
	cmd, err := replicatedstate.RequestLedgerSplitFreeze(
		ledgerStateRange(t.parent), ledgerStateRange(p.Left), ledgerStateRange(p.Right),
		replicatedstate.SplitCaptureBindingDigest(t.bindings[1]),
		replicatedstate.SplitCaptureBindingDigest(t.bindings[2]), p.Epoch,
	)
	if err != nil {
		return t, err
	}
	if err = validateCommittedCatalogAdvance(base, next); err != nil {
		return t, err
	}
	t.next, t.freeze = next, cmd
	return t, nil
}

// FreezeRequestLedgerSplit permanently fences the parent after every outstanding
// request drains. Retain the plan before calling. Retry pending session commands
// with their original bytes and re-read the gate after an ambiguous reply.
func (a *ReplicatedCatalogAuthority) FreezeRequestLedgerSplit(ctx context.Context, session *NativeSession, p RequestLedgerSplit) error {
	return a.freezeRequestLedgerSplit(ctx, session, p, splitLeaseGuard{})
}

func (a *ReplicatedCatalogAuthority) freezeRequestLedgerSplit(ctx context.Context, session *NativeSession, p RequestLedgerSplit, guard splitLeaseGuard) error {
	ctx, err := a.authorizedContext(ctx)
	if err != nil {
		return err
	}
	base, err := a.Read(ctx)
	if err != nil {
		return err
	}
	t, err := p.prepare(base)
	if err != nil {
		return err
	}
	if session == nil || !sameReplicatedCatalogRoute(session.route, t.parent.Route) {
		return ErrReplicatedCatalog
	}
	if err = guard.check(ctx); err != nil {
		return err
	}
	if _, err = session.RouteGate(ctx, t.freeze); err != nil {
		return err
	}
	return t.verifyFreeze(ctx, a.executor, 1)
}

func (t *ledgerTransfer) verifyFreeze(ctx context.Context, e *ReplicatedExecutor, minApplied uint64) error {
	observed, err := e.ReadRouteGate(ctx, t.parent.Route, minApplied)
	if err != nil {
		return err
	}
	if observed.Status.Drain != t.drain() || observed.Status.ActivePins != 0 || observed.Status.HeldTransactions != 0 {
		return ErrReplicatedCatalogConflict
	}
	return nil
}

func (t *ledgerTransfer) drain() routegate.DrainRecord {
	return routegate.DrainRecord{Identity: t.freeze.Identity, Binding: t.freeze.Binding, Epoch: t.freeze.Epoch, State: routegate.DrainActive}
}

// RequestLedgerSplitRoots holds one verified private bootstrap per serving
// member, in catalog roster order. The provisioning controller owns the
// mapping from local durable files to voter slots and must keep it fenced.
type RequestLedgerSplitRoots [2][ServingReplicaCount]replicatedstate.RequestLedgerBootstrapProof

func (t *ledgerTransfer) verifyRoots(p RequestLedgerSplit, roots *RequestLedgerSplitRoots) error {
	if roots == nil {
		return ErrReplicatedCatalog
	}
	for side, r := range [...]*DurableRequestLedgerRange{&p.Left, &p.Right} {
		if len(r.Route.Replicas) != ServingReplicaCount {
			return ErrReplicatedCatalog
		}
		for i := range roots[side] {
			proof := roots[side][i]
			if !proof.Valid() || proof.Drain() != t.drain() ||
				proof.BindingDigest() != replicatedstate.SplitCaptureBindingDigest(t.bindings[1+side]) {
				return ErrReplicatedCatalogConflict
			}
			image := proof.Image()
			if image.Parent != ledgerStateRange(t.parent) ||
				image.Child != ledgerStateRange(*r) ||
				image.Fence.Binding != t.bindings[0] ||
				image.Fence.ReplicaSetVersion != t.parent.Route.Command.ReplicaSetVersion ||
				image.Fence.RelationManifestDigest != t.parent.Route.Command.RelationManifestDigest ||
				image.Fence != roots[0][0].Image().Fence || image != roots[side][0].Image() {
				return ErrReplicatedCatalogConflict
			}
			// Do not accept one durable store in two voter slots, even across children.
			for j := 0; j < side*ServingReplicaCount+i; j++ {
				if proof.SameReplica(roots[j/ServingReplicaCount][j%ServingReplicaCount]) {
					return ErrReplicatedCatalogConflict
				}
			}
		}
	}
	return nil
}

// PublishRequestLedgerSplit requires six durable roots and linearizable reads
// of all three groups. Only the witnessed catalog CAS changes request routing.
func (a *ReplicatedCatalogAuthority) PublishRequestLedgerSplit(ctx context.Context, p RequestLedgerSplit, roots *RequestLedgerSplitRoots) error {
	return a.publishRequestLedgerSplit(ctx, p, roots, splitLeaseGuard{})
}

func (a *ReplicatedCatalogAuthority) publishRequestLedgerSplit(ctx context.Context, p RequestLedgerSplit, roots *RequestLedgerSplitRoots, guard splitLeaseGuard) error {
	if err := guard.check(ctx); err != nil {
		return err
	}
	ctx, err := a.authorizedContext(ctx)
	if err != nil {
		return err
	}
	base, err := a.Read(ctx)
	if err != nil {
		return err
	}
	t, err := p.prepare(base)
	if err != nil {
		return err
	}
	if err = t.verifyRoots(p, roots); err != nil {
		return err
	}
	if err = t.verifyFreeze(ctx, a.executor, roots[0][0].Image().Fence.Applied); err != nil {
		return err
	}
	for side, r := range [...]ReplicatedRoute{p.Left.Route, p.Right.Route} {
		read, err := a.executor.ReadRouteGate(ctx, r, 1)
		if err != nil {
			return err
		}
		if read.Status != roots[side][0].GateStatus() {
			return ErrReplicatedCatalogConflict
		}
	}
	if err = guard.check(ctx); err != nil {
		return err
	}
	return a.publishCatalogHead(ctx, base.Generation(), t.next, base, &p)
}
