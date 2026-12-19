package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

// A transaction wave takes no route-gate pin, so nothing outside the
// participant group stops a prepare that was routed before a schema change,
// table retirement, split, or replica move from reaching the group after the
// change completed. These tests show the participant machine refuses every
// such prepare by itself and applies nothing, and that a command addressed to
// the wrong physical group never enters the group's log.

// staleTransactionCommand encodes a transaction command whose header carries
// binding's coordinates at replicaSetVersion under class, as a gateway that
// resolved its route before a transition would send it.
func staleTransactionCommand(
	t *testing.T,
	binding Binding,
	replicaSetVersion uint64,
	class replication.CommandAuthorityClass,
	control distributedtxn.ReplicatedCommand,
	batches []replication.RelationMutationBatch,
) []byte {
	t.Helper()
	if control.ControllerEpoch == 0 {
		control.ControllerEpoch = 7
	}
	control.ExecutionPinDigest = transactionCodecDigest(19)
	transaction, err := distributedtxn.AppendReplicatedCommand(nil, control)
	if err != nil {
		t.Fatal(err)
	}
	sequence, err := replication.TransactionClientSequence(transaction)
	if err != nil {
		t.Fatal(err)
	}
	return encodeCommand(t, replication.Command{
		Kind: replication.CommandTransaction, AuthorityClass: class,
		ClusterID: binding.ClusterID, ClusterIncarnation: binding.ClusterIncarnation,
		TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
		Distribution:          binding.Distribution, Shard: binding.Shard,
		AllocationGeneration: binding.AllocationGeneration,
		ShardIncarnation:     binding.ShardIncarnation, GroupID: binding.GroupID,
		ReplicaSetVersion: replicaSetVersion, ActivePolicyGeneration: binding.ActivePolicyGeneration,
		ProtectionEpoch: binding.ProtectionEpoch, OwnershipEpoch: binding.OwnershipEpoch,
		SchemaGeneration: binding.SchemaGeneration, RoutingVersion: binding.RoutingVersion,
		RouteGeneration: binding.RouteGeneration,
		Tenant:          []byte("tenant"), ClientID: replication.ID128(control.ID),
		ClientEpoch: uint64(control.Role), ClientSequence: sequence,
		Fingerprint: sha256.Sum256(transaction), Transaction: transaction, Batches: batches,
	})
}

func stalePrepareControl(
	t *testing.T, binding Binding, id distributedtxn.ID, batches []replication.RelationMutationBatch,
) distributedtxn.ReplicatedCommand {
	t.Helper()
	digest, err := replication.TransactionMutationDigest(batches)
	if err != nil {
		t.Fatal(err)
	}
	return distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleTarget, Operation: distributedtxn.ReplicatedStagePrepareTarget,
		ID: id, PayloadKind: distributedtxn.ReplicatedPayloadTargetStage,
		Target: distributedtxn.TransactionTargetStage{
			CoordinatorGroup:            distributedtxn.ID(binding.GroupID),
			CoordinatorShardIncarnation: distributedtxn.ID(binding.ShardIncarnation),
			CoordinatorAllocation:       binding.AllocationGeneration,
			BucketBits:                  8,
			IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 256}},
			MutationDigest:              digest,
		},
	}
}

func targetControlFound(t *testing.T, machine *Machine, system TableTarget, id distributedtxn.ID) bool {
	t.Helper()
	key, err := TransactionControlStorageKey(distributedtxn.ReplicatedRoleTarget, id)
	if err != nil {
		t.Fatal(err)
	}
	_, found, err := system.Table.AppendRaw(nil, key[:])
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// requireStaleFenceAppliesNothing admits and applies command and requires
// the machine to refuse it as stale at admission and publish a stale-fence
// completion at apply, with no rows, no transaction control, and no prepared
// transaction.
func requireStaleFenceAppliesNothing(
	t *testing.T,
	name string,
	machine *Machine,
	index uint64,
	command []byte,
	user TableTarget,
	system TableTarget,
	id distributedtxn.ID,
) {
	t.Helper()
	rows := user.Table.Len()
	active := machine.state.ActiveTransactionCount
	if err := machine.AdmitCommand(command); !errors.Is(err, ErrStaleCommand) {
		t.Fatalf("%s: admission = %v, want ErrStaleCommand", name, err)
	}
	if _, err := machine.ApplyNormal(normalMeta(index), command); err != nil {
		t.Fatalf("%s: apply = %v", name, err)
	}
	lookup, err := machine.LookupCompletion(command)
	if err != nil {
		t.Fatalf("%s: completion lookup = %v", name, err)
	}
	completion, err := replication.OpenCompletion(lookup.Bytes)
	if err != nil || completion.ResultCode != ResultStaleFence {
		t.Fatalf("%s: result = %d, %v, want ResultStaleFence", name, completion.ResultCode, err)
	}
	if after := user.Table.Len(); after != rows {
		t.Fatalf("%s: relation rows %d -> %d", name, rows, after)
	}
	if machine.state.ActiveTransactionCount != active || targetControlFound(t, machine, system, id) {
		t.Fatalf("%s: stale prepare left active=%d (was %d) or a transaction control",
			name, machine.state.ActiveTransactionCount, active)
	}
}

// A schema change bumps the group's schema generation; the group reopens
// under the new bundle. A prepare built against the old generation is refused
// as stale, and the same prepare built against the new one applies.
func TestTransactionPrepareWithPreSchemaChangeCoordinatesIsStale(t *testing.T) {
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	toBinding := fixture.binding
	toBinding.SchemaGeneration++
	relationSpecs := []RelationTable{{Relation: 1, Kind: RelationJSON, Name: "docs", Target: fixture.user}}
	toRelations, toManifest, err := prepareRelationTables(toBinding, relationSpecs)
	if err != nil {
		t.Fatal(err)
	}
	options := fixture.machine.options
	toContract, err := bundleApplyContractDigest(
		toManifest, toRelations, options.MaxSessions, options.RetryWindow,
		options.RequestLedgerCapacityBytes, options.RequestLedgerCleanupReserveBytes,
		options.RequestLedgerRange, routeGateRecordLimit(),
	)
	if err != nil {
		t.Fatal(err)
	}
	transition := testSchemaTransition(fixture.binding, fixture.machine.manifestDigest, fixture.machine.applyContract,
		toManifest, toContract, fixture.machine.state.ReplicaSetVersion)
	encoded, err := AppendSchemaTransition(nil, transition)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.machine.ApplyNormal(normalMeta(2), encoded); err != nil ||
		fixture.machine.state.LastKind != RecordSchema {
		t.Fatalf("schema transition = %v, last kind %d", err, fixture.machine.state.LastKind)
	}
	targetOptions := options
	targetOptions.SchemaTransition = encoded
	targetOptions.SchemaMembershipWitness = durable.CheckpointMembershipWitness{
		Sequence: transition.MembershipSequence,
		Source:   transition.MembershipSource, Target: transition.MembershipTarget,
	}
	targetOptions.SchemaAuthorizationDigest = transition.AuthorizationDigest
	targetOptions.SchemaCatalogCASDigest = transition.CatalogCASDigest
	target, err := OpenBundle(toBinding, fixture.bootstrap, fixture.system, relationSpecs, fixture.log, targetOptions)
	if err != nil {
		t.Fatalf("open target schema: %v", err)
	}
	batches := drainTestBatches("schema-stale")
	id := transactionCodecID(201)
	stale := staleTransactionCommand(t, fixture.binding, target.state.ReplicaSetVersion,
		replication.CommandAuthorityMembershipStableData, stalePrepareControl(t, fixture.binding, id, batches), batches)
	requireStaleFenceAppliesNothing(t, "prepare under the old schema generation", target, 3, stale,
		fixture.user, fixture.system, id)

	current := staleTransactionCommand(t, toBinding, target.state.ReplicaSetVersion,
		replication.CommandAuthorityMembershipStableData, stalePrepareControl(t, toBinding, transactionCodecID(202), batches), batches)
	if code, _, err := applyTransactionCommandCode(t, target, 4, current); err != nil || code != ResultApplied {
		t.Fatalf("prepare under the new schema generation = %d, %v", code, err)
	}
}

// Table retirement keeps every old shard's exclusive drain active after the
// catalog cut: a committed DROP TABLE never releases its gates (the gateway
// runtime releases them only when the retirement did not commit), and the
// supervisor then removes the group from its inventory. Retirement changes no
// group fence, so the active drain is what refuses late work, as the shared
// pin's BlockedByDrain did before. A prepare or a single-group
// direct apply that still resolves the retired table's route reaches a group
// whose drain is active and votes no; nothing applies.
func TestTransactionPrepareAfterTableRetirementVotesNo(t *testing.T) {
	participant := newDrainParticipant(t)
	participant.beginDrain(t)
	requireDrainActive(t, "the retirement's drain on an idle group", participant)
	rows := participant.fixture.base.Table.Len()
	for _, operation := range []distributedtxn.ReplicatedOperation{
		distributedtxn.ReplicatedStagePrepareTarget, distributedtxn.ReplicatedApplySingleTarget,
	} {
		id := transactionCodecID(203 + byte(operation))
		batches := drainTestBatches("retired-" + string('a'+byte(operation)))
		expected := uint64(0)
		if operation == distributedtxn.ReplicatedApplySingleTarget {
			expected = 1
		}
		control := fusedTargetControl(t, participant.fixture, id, operation, expected, batches)
		command := transactionCompletionCommand(t, participant.fixture.binding, control, batches)
		// A leader refuses a new direct apply before proposal; an entry
		// already in the log still applies as the drain's no vote.
		admitErr := participant.machine.AdmitCommand(command)
		if operation == distributedtxn.ReplicatedApplySingleTarget && !errors.Is(admitErr, ErrRouteGateDraining) ||
			operation != distributedtxn.ReplicatedApplySingleTarget && admitErr != nil {
			t.Fatalf("admit operation %d after retirement = %v", operation, admitErr)
		}
		code, _, err := applyProposedTransactionCommandCode(t, participant.machine, participant.index(), command)
		if err != nil || code != ResultIndexConflict {
			t.Fatalf("operation %d after retirement = %d, %v, want a no vote", operation, code, err)
		}
		// A refused command keeps its no vote, so a retry reads the same
		// answer, and releases itself in the same entry: it holds no intent and
		// adds no held transaction, so the drain stays active.
		stored := readTargetControl(t, participant, id)
		if distributedtxn.TargetState(stored.State) != distributedtxn.TargetReleased ||
			operation == distributedtxn.ReplicatedStagePrepareTarget && stored.PrepareResultCode != ResultIndexConflict {
			t.Fatalf("refused stage-prepare left state %d vote %d", stored.State, stored.PrepareResultCode)
		}
		requireDrainActive(t, "after the refused stage-prepare", participant)
	}
	if after := participant.fixture.base.Table.Len(); after != rows {
		t.Fatalf("refused commands changed the relation from %d to %d rows", rows, after)
	}
	requireDrainActive(t, "after the refused commands", participant)
}

// Every ownership step (a split's seal, which also narrows the owned range,
// and a replica move's ownership hand-off, shown here) bumps the group's
// ownership epoch, routing version, and route generation. A prepare built
// under the old ownership fails that comparison before any key or range is
// read, and is refused as stale.
func TestTransactionPrepareWithPreOwnershipStepCoordinatesIsStale(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	machine := fixture.machine
	promoteSecondVoter(t, machine, 3)
	before := machine.binding
	transition, err := AppendOwnershipTransition(nil, testOwnershipTransition(before, 3))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := machine.ApplyNormal(normalMeta(4), transition); err != nil ||
		machine.state.LastKind != RecordOwnership {
		t.Fatalf("ownership transition = %v, last kind %d", err, machine.state.LastKind)
	}
	batches := drainTestBatches("split-stale")
	id := transactionCodecID(210)
	stale := staleTransactionCommand(t, before, 3, replication.CommandAuthorityMembershipStableData,
		stalePrepareControl(t, before, id, batches), batches)
	requireStaleFenceAppliesNothing(t, "prepare under the pre-split ownership", machine, 5, stale,
		fixture.base, fixture.system, id)
}

// A replica move changes the group's membership, not its logical ownership:
// the data stays in the same group's replicated state, and every member
// applies the same log. A membership-stable transaction command routed
// before the move therefore applies to that one state machine, which is the
// only place it can apply, whichever current member proposed it. A command
// naming a future membership, or a membership-exact command naming an older
// one, is refused as stale. A transaction prepared before the move still
// releases after it.
func TestTransactionCommandsAcrossReplicaMoveApplyOnlyToTheGroup(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	machine := fixture.machine
	stable := replication.CommandAuthorityMembershipStableData
	preparedID := transactionCodecID(220)
	prepared := drainTestBatches("move-prepared")
	command := staleTransactionCommand(t, fixture.binding, 1, stable,
		stalePrepareControl(t, fixture.binding, preparedID, prepared), prepared)
	if code, _, err := applyTransactionCommandCode(t, machine, 3, command); err != nil || code != ResultApplied {
		t.Fatalf("prepare before the move = %d, %v", code, err)
	}
	if _, err := machine.ApplyConfiguration(raftmodel.ApplyMeta{Index: 4, Term: 2, Type: pb.EntryConfChange},
		&pb.ConfState{Voters: []uint64{1, 3, 4}}); err != nil {
		t.Fatal(err)
	}
	if machine.state.ReplicaSetVersion <= 1 {
		t.Fatalf("membership change left replica set version %d", machine.state.ReplicaSetVersion)
	}
	next := uint64(5)
	for _, test := range []struct {
		name    string
		version uint64
		class   replication.CommandAuthorityClass
	}{
		{"membership-exact command under the old membership", 1, replication.CommandAuthorityData},
		{"command naming a future membership", machine.state.ReplicaSetVersion + 1, stable},
	} {
		id := transactionCodecID(221 + byte(next))
		batches := drainTestBatches("move-stale-" + string('a'+byte(next)))
		stale := staleTransactionCommand(t, fixture.binding, test.version, test.class,
			stalePrepareControl(t, fixture.binding, id, batches), batches)
		requireStaleFenceAppliesNothing(t, test.name, machine, next, stale, fixture.base, fixture.system, id)
		next++
	}
	moved := drainTestBatches("move-after")
	movedID := transactionCodecID(230)
	command = staleTransactionCommand(t, fixture.binding, 1, stable,
		stalePrepareControl(t, fixture.binding, movedID, moved), moved)
	if code, _, err := applyTransactionCommandCode(t, machine, next, command); err != nil || code != ResultApplied {
		t.Fatalf("membership-stable prepare routed before the move = %d, %v", code, err)
	}
	next++
	release := staleTransactionCommand(t, fixture.binding, 1, stable, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleTarget, Operation: distributedtxn.ReplicatedApplyReleaseTarget,
		ID: preparedID, ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadNone,
	}, nil)
	if code, _, err := applyTransactionCommandCode(t, machine, next, release); err != nil || code != ResultApplied {
		t.Fatalf("apply-release of the transaction prepared before the move = %d, %v", code, err)
	}
	if machine.state.ActiveTransactionCount != 1 {
		t.Fatalf("active transactions = %d, want only the one prepared after the move",
			machine.state.ActiveTransactionCount)
	}
}

// Every proposal passes the proposing member's admission, which compares the
// command's immutable group identity with the group's binding. A transaction
// command addressed to another physical group, a reallocated shard, or a
// recreated incarnation is rejected before it can enter the log.
func TestTransactionCommandForAnotherGroupIsRejectedAtAdmission(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	machine := fixture.machine
	for _, test := range []struct {
		name   string
		change func(*Binding)
	}{
		{"group", func(b *Binding) { b.GroupID[0] ^= 1 }},
		{"shard incarnation", func(b *Binding) { b.ShardIncarnation[0] ^= 1 }},
		{"allocation generation", func(b *Binding) { b.AllocationGeneration++ }},
		{"shard", func(b *Binding) { b.Shard += "-other" }},
		{"distribution", func(b *Binding) { b.Distribution += "-other" }},
	} {
		binding := fixture.binding
		test.change(&binding)
		batches := drainTestBatches("wrong-group")
		command := staleTransactionCommand(t, binding, 1, replication.CommandAuthorityMembershipStableData,
			stalePrepareControl(t, fixture.binding, transactionCodecID(240), batches), batches)
		if err := machine.AdmitCommand(command); !errors.Is(err, ErrWrongBinding) {
			t.Fatalf("%s: admission = %v, want ErrWrongBinding", test.name, err)
		}
	}
	if err := machine.poisonError(); err != nil {
		t.Fatalf("rejected admission poisoned the machine: %v", err)
	}
}

func readTargetControl(t *testing.T, participant *drainParticipant, id distributedtxn.ID) TransactionControl {
	t.Helper()
	key, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleTarget, id)
	raw, found, err := participant.fixture.system.Table.AppendRaw(nil, key[:])
	if err != nil || !found {
		t.Fatalf("read participant control: found=%v err=%v", found, err)
	}
	control, err := OpenTransactionControl(raw)
	if err != nil {
		t.Fatal(err)
	}
	return control.TransactionControl
}
