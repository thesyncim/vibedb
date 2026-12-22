package gateway

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
)

// durableRequestWaveProposal returns the bytes a staged transaction wave is
// proposed with on route.
//
// The ledger seals a wave's command once, with the serving fences its target
// group had when the wave was staged. A topology step the group applies
// before the wave (a split's seal or cutover on the retained group, a replica
// move's ownership step) moves those fences. The group then refuses the
// sealed bytes as a stale fence, and because every fence only moves forward,
// it will refuse them forever. The wave is proposed instead with its envelope
// carrying the group's current fences and nothing else changed: the
// transaction body, its controller epoch and every mutation are the sealed
// ones.
//
// The group answers that delivery as the same wave. A transaction control
// records the logical digest of the command that wrote it, which leaves out
// the envelope fences, and a wave's fingerprint leaves them out too
// (durableRequestWaveFingerprint). If an earlier
// delivery of the sealed bytes applied before the step, its control is there
// and the new delivery gets the retained result. If none applied, none ever
// can, and the new delivery applies the wave once. The same holds for any
// number of gateways driving the request, whatever fences each one sends.
//
// A route whose fences do not cover the sealed ones (the gateway's catalog is
// behind the command it staged, or the group's identity changed) is refused
// with ErrDurableRequestRouteMismatch; nothing is proposed.
func durableRequestWaveProposal(exact []byte, route ReplicatedRoute) ([]byte, error) {
	view, err := replication.OpenCommand(exact)
	if err != nil {
		return nil, ErrDurableRequestRouteMismatch
	}
	if commandViewMatchesRoute(view, route) {
		return exact, nil
	}
	if view.Kind() != replication.CommandTransaction ||
		!commandViewIdentityMatchesRoute(view, route) {
		return nil, ErrDurableRequestRouteMismatch
	}
	sealed := raftservice.CommandFence{
		ReplicaSetVersion:      view.ReplicaSetVersion,
		ActivePolicyGeneration: view.ActivePolicyGeneration,
		ProtectionEpoch:        view.ProtectionEpoch,
		OwnershipEpoch:         view.OwnershipEpoch,
		SchemaGeneration:       view.SchemaGeneration,
		// The logical target pins the schema generation and the relation
		// manifest, so the envelope's schema never changes here.
		RelationManifestDigest: route.Command.RelationManifestDigest,
		RoutingVersion:         view.RoutingVersion,
		RouteGeneration:        view.RouteGeneration,
	}
	if view.SchemaGeneration != route.Command.SchemaGeneration ||
		!commandFenceCovers(route.Command, sealed) {
		return nil, ErrDurableRequestRouteMismatch
	}
	command, err := durableRequestCommandFromView(view)
	if err != nil {
		return nil, err
	}
	// Re-encoding the sealed command unchanged must give its exact bytes, and
	// its fingerprint must leave the fences out; anything else is a command
	// the group would not answer as the same wave.
	sealedBytes, err := replication.AppendCommand(nil, command)
	if err != nil || !bytes.Equal(sealedBytes, exact) ||
		command.Fingerprint != durableRequestWaveFingerprint(command) {
		return nil, ErrDurableRequestRouteMismatch
	}
	command.ReplicaSetVersion = route.Command.ReplicaSetVersion
	command.ActivePolicyGeneration = route.Command.ActivePolicyGeneration
	command.ProtectionEpoch = route.Command.ProtectionEpoch
	command.OwnershipEpoch = route.Command.OwnershipEpoch
	command.RoutingVersion = route.Command.RoutingVersion
	command.RouteGeneration = route.Command.RouteGeneration
	proposal, err := replication.AppendCommand(nil, command)
	if err != nil || !commandMatchesRoute(proposal, route) {
		return nil, ErrDurableRequestRouteMismatch
	}
	return proposal, nil
}

// durableRequestWaveCompletionMatches reports that completion answers the
// staged wave: delivered as sealed, or delivered under newer fences by
// durableRequestWaveProposal. A re-fenced delivery's completion carries the
// fences it was proposed under, each no lower than the sealed one; every
// other field must match the sealed command exactly, fingerprint included.
func durableRequestWaveCompletionMatches(staged replication.CommandView, completion replication.CompletionView) bool {
	if nativeCompletionMatches(staged, completion) {
		return true
	}
	if staged.Kind() != replication.CommandTransaction ||
		completion.ReplicaSetVersion < staged.ReplicaSetVersion ||
		completion.ActivePolicyGeneration < staged.ActivePolicyGeneration ||
		completion.ProtectionEpoch < staged.ProtectionEpoch ||
		completion.RoutingVersion < staged.RoutingVersion ||
		completion.RouteGeneration < staged.RouteGeneration {
		return false
	}
	refenced := staged
	refenced.ReplicaSetVersion = completion.ReplicaSetVersion
	refenced.ActivePolicyGeneration = completion.ActivePolicyGeneration
	refenced.ProtectionEpoch = completion.ProtectionEpoch
	refenced.RoutingVersion = completion.RoutingVersion
	refenced.RouteGeneration = completion.RouteGeneration
	return nativeCompletionMatches(refenced, completion)
}

// commandViewIdentityMatchesRoute compares the immutable group identity of a
// command with route's, leaving out the serving fences.
func commandViewIdentityMatchesRoute(view replication.CommandView, route ReplicatedRoute) bool {
	return view.ClusterID == route.Group.ClusterID &&
		view.ClusterIncarnation == route.Group.ClusterIncarnation &&
		view.TopologyRecoveryEpoch == route.Group.TopologyRecoveryEpoch &&
		string(view.Distribution) == string(route.Distribution) &&
		string(view.Shard) == string(route.Shard) &&
		view.ShardIncarnation == route.Group.ShardIncarnation &&
		view.GroupID == route.Group.GroupID &&
		view.AllocationGeneration == route.AllocationGeneration
}

// durableRequestCommandFromView rebuilds the encoder input of a validated
// transaction command. The caller proves the round trip.
func durableRequestCommandFromView(view replication.CommandView) (replication.Command, error) {
	command := replication.Command{
		Kind: view.Kind(), AuthorityClass: view.AuthorityClass,
		ClusterID: view.ClusterID, ClusterIncarnation: view.ClusterIncarnation,
		TopologyRecoveryEpoch: view.TopologyRecoveryEpoch,
		Distribution:          string(view.Distribution), Shard: string(view.Shard),
		AllocationGeneration: view.AllocationGeneration,
		ShardIncarnation:     view.ShardIncarnation, GroupID: view.GroupID,
		ReplicaSetVersion:      view.ReplicaSetVersion,
		ActivePolicyGeneration: view.ActivePolicyGeneration,
		ProtectionEpoch:        view.ProtectionEpoch, OwnershipEpoch: view.OwnershipEpoch,
		SchemaGeneration: view.SchemaGeneration, RoutingVersion: view.RoutingVersion,
		RouteGeneration: view.RouteGeneration,
		Tenant:          bytes.Clone(view.Tenant), ClientID: view.ClientID,
		ClientEpoch: view.ClientEpoch, ClientSequence: view.ClientSequence,
		AckThrough: view.AckThrough, Fingerprint: view.Fingerprint, RetryHome: view.RetryHome,
		ExpectedDeadlineUnixNano: view.ExpectedDeadlineUnixNano,
		NextDeadlineUnixNano:     view.NextDeadlineUnixNano,
		Transaction:              bytes.Clone(view.TransactionBytes()),
	}
	relations := view.RelationBatches()
	for relations.Next() {
		relation := relations.Batch()
		batch := replication.RelationMutationBatch{
			Relation:  relation.Relation,
			Mutations: make([]replication.Mutation, 0, relation.MutationCount()),
		}
		mutations := relation.Mutations()
		for mutations.Next() {
			mutation := mutations.Mutation()
			batch.Mutations = append(batch.Mutations, replication.Mutation{
				Kind: mutation.Kind, Key: bytes.Clone(mutation.Key),
				Value:               bytes.Clone(mutation.Value),
				Times:               cloneStatementTimes(mutation.Times),
				ExpectedValueLength: mutation.ExpectedValueLength,
				ExpectedValueDigest: mutation.ExpectedValueDigest,
			})
		}
		command.Batches = append(command.Batches, batch)
	}
	return command, nil
}

func cloneStatementTimes(times *hlc.StatementTimes) *hlc.StatementTimes {
	if times == nil {
		return nil
	}
	owned := *times
	return &owned
}
