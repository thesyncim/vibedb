package gateway

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

// refenceWave is one staged request wave: a participant stage-prepare of one
// row, encoded the way the request runner encodes it.
type refenceWave struct {
	id        distributedtxn.ID
	operation distributedtxn.ReplicatedOperation
	revision  uint64
	home      byte
	key       string
	value     string
}

func (wave refenceWave) encode(t testing.TB, route ReplicatedRoute) []byte {
	t.Helper()
	batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
		Kind: replication.MutationPut, Key: []byte(wave.key), Value: []byte(wave.value),
	}}}}
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	control := distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleTarget, Operation: wave.operation,
		ID: wave.id, ExpectedRevision: wave.revision,
		PayloadKind:     distributedtxn.ReplicatedPayloadTargetStage,
		ControllerEpoch: 7, ExecutionPinDigest: distributedtxn.Digest{0x19},
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(route.Group.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(route.Group.ShardIncarnation),
			CoordinatorAllocation:       route.AllocationGeneration,
			BucketBits:                  8,
			IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 256}},
			MutationDigest:              digest,
		},
	}
	if wave.operation != distributedtxn.ReplicatedStagePrepareTarget {
		control.PayloadKind, control.Target = distributedtxn.ReplicatedPayloadNone, distributedtxn.TransactionTargetStage{}
		batches = nil
	}
	encoder := replicatedTransactionCommandEncoder{tenant: []byte("tenant")}
	exact, err := encoder.appendExact(nil, replication.RetryHome{wave.home}, route, control, batches)
	if err != nil {
		t.Fatal(err)
	}
	return exact
}

func refenceView(t testing.TB, exact []byte) replication.CommandView {
	t.Helper()
	view, err := replication.OpenCommand(exact)
	if err != nil {
		t.Fatal(err)
	}
	return view
}

// steppedRoute is route after one ownership step: ownership, routing and
// route generations one higher, the group's identity unchanged.
func steppedRoute(route ReplicatedRoute) ReplicatedRoute {
	route.Command.OwnershipEpoch++
	route.Command.RoutingVersion++
	route.Command.RouteGeneration++
	return route
}

// TestDurableRequestWaveFingerprintSeparatesEveryLogicalWave attacks the
// fence-free fingerprint: the same wave under other fences shares its
// fingerprint and its group-side command digest, and a wave that differs in
// anything else (key, value, transaction, operation, revision or retry
// home) never does.
func TestDurableRequestWaveFingerprintSeparatesEveryLogicalWave(t *testing.T) {
	route, _, _ := testReplicatedRouteCommand(t)
	base := refenceWave{id: distributedtxn.ID{0x91}, operation: distributedtxn.ReplicatedStagePrepareTarget,
		home: 3, key: "row", value: `{"id":"row","v":1}`}
	staged := refenceView(t, base.encode(t, route))
	refenced := refenceView(t, base.encode(t, steppedRoute(route)))
	if staged.Fingerprint != refenced.Fingerprint ||
		replicatedstate.LogicalCommandDigest(staged) != replicatedstate.LogicalCommandDigest(refenced) {
		t.Fatal("the same wave under newer fences is not the same command")
	}
	variants := map[string]refenceWave{}
	for name, mutate := range map[string]func(*refenceWave){
		"key":         func(wave *refenceWave) { wave.key = "other-row" },
		"value":       func(wave *refenceWave) { wave.value = `{"id":"row","v":2}` },
		"transaction": func(wave *refenceWave) { wave.id = distributedtxn.ID{0x92} },
		"retry home":  func(wave *refenceWave) { wave.home++ },
		"operation": func(wave *refenceWave) {
			wave.operation, wave.revision = distributedtxn.ReplicatedAbortReleaseTarget, 1
		},
		"revision": func(wave *refenceWave) {
			wave.operation, wave.revision = distributedtxn.ReplicatedAbortReleaseTarget, 2
		},
	} {
		variant := base
		mutate(&variant)
		variants[name] = variant
	}
	seen := map[[32]byte]string{replicatedstate.LogicalCommandDigest(staged): "base"}
	for name, variant := range variants {
		for _, through := range []ReplicatedRoute{route, steppedRoute(route)} {
			view := refenceView(t, variant.encode(t, through))
			if view.Fingerprint == staged.Fingerprint {
				t.Fatalf("%s variant shares the base wave's fingerprint", name)
			}
			digest := replicatedstate.LogicalCommandDigest(view)
			if other, ok := seen[digest]; ok && other != name {
				t.Fatalf("%s variant shares the command digest of %s", name, other)
			}
			seen[digest] = name
		}
	}
	if !sameDurableRequestWaveIdentity(base.encode(t, route), base.encode(t, steppedRoute(route))) {
		t.Fatal("the same wave under newer fences lost its identity")
	}
	for name, variant := range variants {
		if sameDurableRequestWaveIdentity(base.encode(t, route), variant.encode(t, steppedRoute(route))) {
			t.Fatalf("a staged wave adopts a rebuild that differs in its %s", name)
		}
	}
}

// TestDurableRequestWaveProposalRefencesOnlyACoveredRouteOfTheSameGroup
// attacks the re-fence precondition: a staged wave is proposed under a
// route's fences only when the route names the wave's group, shard and
// allocation with fences that cover the sealed ones, every one no lower.
func TestDurableRequestWaveProposalRefencesOnlyACoveredRouteOfTheSameGroup(t *testing.T) {
	route, _, _ := testReplicatedRouteCommand(t)
	wave := refenceWave{id: distributedtxn.ID{0x93}, operation: distributedtxn.ReplicatedStagePrepareTarget,
		home: 4, key: "row", value: `{"id":"row"}`}
	exact := wave.encode(t, route)
	if proposal, err := durableRequestWaveProposal(exact, route); err != nil || string(proposal) != string(exact) {
		t.Fatalf("the sealed route proposes %v, %v; want the sealed bytes", proposal, err)
	}
	stepped := steppedRoute(route)
	proposal, err := durableRequestWaveProposal(exact, stepped)
	if err != nil || !commandMatchesRoute(proposal, stepped) ||
		refenceView(t, proposal).Fingerprint != refenceView(t, exact).Fingerprint {
		t.Fatalf("covered route: %v; want the wave under the route's fences", err)
	}
	for name, mutate := range map[string]func(*ReplicatedRoute){
		"group":      func(route *ReplicatedRoute) { route.Group.GroupID[0] ^= 0xff },
		"shard":      func(route *ReplicatedRoute) { route.Shard = "0000-7fff" },
		"allocation": func(route *ReplicatedRoute) { route.AllocationGeneration++ },
		"schema":     func(route *ReplicatedRoute) { route.Command.SchemaGeneration++ },
		"older ownership": func(route *ReplicatedRoute) {
			route.Command.OwnershipEpoch -= 2
		},
		"mixed directions": func(route *ReplicatedRoute) {
			route.Command.ReplicaSetVersion--
		},
		"older route generation": func(route *ReplicatedRoute) {
			route.Command.RouteGeneration -= 2
		},
	} {
		other := stepped
		mutate(&other)
		if _, err := durableRequestWaveProposal(exact, other); !errors.Is(err, ErrDurableRequestRouteMismatch) {
			t.Fatalf("%s: re-fence = %v, want a route mismatch", name, err)
		}
	}
}

// TestDurableRequestWaveCompletionMatchesOnlyTheStagedWave: a settled wave
// read back from the ledger accepts a completion of the staged wave
// delivered as sealed or under covering fences, and nothing else.
func TestDurableRequestWaveCompletionMatchesOnlyTheStagedWave(t *testing.T) {
	older, _, _ := testReplicatedRouteCommand(t)
	route := steppedRoute(older)
	wave := refenceWave{id: distributedtxn.ID{0x94}, operation: distributedtxn.ReplicatedStagePrepareTarget,
		home: 5, key: "row", value: `{"id":"row"}`}
	staged := refenceView(t, wave.encode(t, route))
	result := transactionOrchestratorResult(distributedtxn.ReplicatedRoleTarget,
		distributedtxn.ReplicatedStagePrepareTarget, 1, -1)
	completionOf := func(command replication.CommandView) replication.CompletionView {
		completion, err := replication.OpenCompletion(
			appendTransactionOrchestratorCompletion(command, replicatedstate.ResultApplied, result[:], 9))
		if err != nil {
			t.Fatal(err)
		}
		return completion
	}
	if !durableRequestWaveCompletionMatches(staged, completionOf(staged)) {
		t.Fatal("the sealed delivery's completion was refused")
	}
	if !durableRequestWaveCompletionMatches(staged, completionOf(refenceView(t, wave.encode(t, steppedRoute(route))))) {
		t.Fatal("the re-fenced delivery's completion was refused")
	}
	if durableRequestWaveCompletionMatches(staged, completionOf(refenceView(t, wave.encode(t, older)))) {
		t.Fatal("a completion under older fences was accepted")
	}
	other := wave
	other.value = `{"id":"row","v":2}`
	if durableRequestWaveCompletionMatches(staged, completionOf(refenceView(t, other.encode(t, steppedRoute(route))))) {
		t.Fatal("another wave's completion was accepted")
	}
}
