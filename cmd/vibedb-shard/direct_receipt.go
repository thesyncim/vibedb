package main

import (
	"context"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// Resolve each attempt through the live schema directory. Retired replicas
// leave this path without pinned handles. A local archive can still supply
// positive evidence for the sealed parent.
func rf3DirectCommitLookup(gate *serviceauthz.Gate, schemas *rf3SchemaActivator, registry *rafttransport.StaticRegistry, restored map[raftmember.GroupKey][32]byte, inventory *rf3AdoptedGroupInventory, tls *rafttransport.PeerTLS, open gatewayruntime.ReceiptOpener) gateway.DirectCommitLookup {
	return func(ctx context.Context, command replication.CommandView, manifest [32]byte, peer gateway.ReplicatedEndpoint) (int64, bool) {
		authority, ok := serviceauthz.FromContext(ctx)
		if !ok || gate == nil || schemas == nil || registry == nil || gate.CheckAuthority(authority, serviceauthz.CapabilityDataWrite) != serviceauthz.DecisionAllow {
			return 0, false
		}
		group := raftmember.GroupKey{ClusterID: command.ClusterID, ClusterIncarnation: command.ClusterIncarnation, TopologyRecoveryEpoch: command.TopologyRecoveryEpoch, ShardIncarnation: command.ShardIncarnation, GroupID: command.GroupID}
		if _, found := restored[group]; found {
			return 0, false
		}
		if peer != (gateway.ReplicatedEndpoint{}) {
			return remoteReceiptLookup(ctx, tls, open, peer, group, command, manifest)
		}
		schemas.mu.RLock()
		g := schemas.groups[group]
		schemas.mu.RUnlock()
		if g == nil || !g.mu.TryLock() {
			return inventory.splitCommitReceipt(group, command, manifest)
		}

		schemas.mu.RLock()
		live := schemas.groups[group] == g
		schemas.mu.RUnlock()
		if !live || g.quiesced || g.identity.Group != group || g.identity.AllocationGeneration != command.AllocationGeneration {
			g.mu.Unlock()
			return inventory.splitCommitReceipt(group, command, manifest)
		}
		version, _, found := registry.ReplicaSetVoterCount(group)
		role, err := registry.Role(group, g.identity.MemberID)
		if !found || version != command.ReplicaSetVersion || err != nil || role != rafttransport.MemberVoter {
			g.mu.Unlock()
			return inventory.splitCommitReceipt(group, command, manifest)
		}
		rows, ok := g.apply.DirectCommitReceipt(command, manifest)
		g.mu.Unlock()
		if ok {
			return rows, true
		}
		return inventory.splitCommitReceipt(group, command, manifest)
	}
}

func rf3AbortLookup(gate *serviceauthz.Gate, authority serviceauthz.Authority, restored map[raftmember.GroupKey][32]byte, inventory *rf3AdoptedGroupInventory, tls *rafttransport.PeerTLS, open gatewayruntime.ReceiptOpener) gateway.SplitAbortLookup {
	return func(ctx context.Context, peer gateway.ReplicatedEndpoint, group raftmember.GroupKey, q replicatedstate.SplitReceiptChallenge) (int64, bool) {
		if _, found := restored[group]; found || ctx.Err() != nil || gate == nil || gate.CheckAuthority(authority, serviceauthz.CapabilityTransactionRecovery) != serviceauthz.DecisionAllow {
			return 0, false
		}
		if peer != (gateway.ReplicatedEndpoint{}) {
			return remoteReceiptQuery(ctx, tls, open, peer, group, q)
		}
		buf := receiptBuffers.Get().(*receiptLookupBuffers)
		defer receiptBuffers.Put(buf)
		return inventory.lookupReceipt(group, q, &buf.proof)
	}
}
