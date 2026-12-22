package replicatedstate

import (
	"errors"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

// transitionedFixture applies a schema transition at index 2, leaving the
// source machine permanently fenced until its target is activated.
func transitionedFixture(t *testing.T) machineFixture {
	t.Helper()
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	toBinding := fixture.binding
	toBinding.SchemaGeneration++
	toRelations, toManifest, err := prepareRelationTables(toBinding, []RelationTable{{
		Relation: 1, Kind: RelationJSON, Name: "docs", Target: fixture.user,
	}})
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
	encoded, err := AppendSchemaTransition(nil, testSchemaTransition(
		fixture.binding, fixture.machine.manifestDigest, fixture.machine.applyContract,
		toManifest, toContract, fixture.machine.state.ReplicaSetVersion,
	))
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.machine.AdmitCommand(encoded); err != nil {
		t.Fatalf("admit schema transition: %v", err)
	}
	if _, err := fixture.machine.ApplyNormal(normalMeta(2), encoded); err != nil {
		t.Fatal(err)
	}
	return fixture
}

// A leader elected while a member's source is fenced but not yet replaced
// commits an empty entry. The source must defer it without any state change,
// so the activated target applies it at the same index.
func TestSchemaFencedSourceDefersOnlyHarmlessNextEntry(t *testing.T) {
	fixture := transitionedFixture(t)
	machine := fixture.machine
	before := machine.Published()
	beforeState := machine.state
	noop := raftmodel.ApplyMeta{Index: 3, Term: 3, Type: pb.EntryNormal}

	assertUnchanged := func(label string) {
		t.Helper()
		if machine.poisonError() != nil {
			t.Fatalf("%s poisoned the source: %v", label, machine.poisonError())
		}
		if machine.Applied() != 2 || !reflect.DeepEqual(machine.Published(), before) ||
			!reflect.DeepEqual(machine.state, beforeState) {
			t.Fatalf("%s changed source state", label)
		}
	}
	for attempt := 0; attempt < 3; attempt++ {
		publication, err := machine.ApplyNormal(noop, nil)
		if !errors.Is(err, raftmodel.ErrApplyDeferred) || !errors.Is(err, ErrSchemaTransitionPending) ||
			publication != (raftmodel.Publication{}) {
			t.Fatalf("attempt %d: deferred apply = %+v, %v", attempt, publication, err)
		}
		assertUnchanged("single deferral")
	}
	witnesses := make([][32]byte, 1)
	witnesses[0][0] = 1
	applied, publication, err := machine.ApplyNormalBatch(
		[]raftmodel.NormalApply{{Meta: noop}}, witnesses,
	)
	if applied != 0 || publication != (raftmodel.Publication{}) ||
		!errors.Is(err, raftmodel.ErrApplyDeferred) || witnesses[0] != ([32]byte{}) {
		t.Fatalf("batch deferral = %d, %+v, %v, witness %x", applied, publication, err, witnesses[0])
	}
	assertUnchanged("batch deferral")
	// Another copy of the applied transition waits for the target as well.
	again := testSchemaTransition(fixture.binding, [32]byte{1}, [32]byte{2}, [32]byte{3}, [32]byte{4}, 1)
	copied, err := AppendSchemaTransition(nil, again)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := machine.ApplyNormal(noop, copied); !errors.Is(err, raftmodel.ErrApplyDeferred) {
		t.Fatalf("second transition = %v, want deferral", err)
	}
	if applied, _, err := machine.ApplyNormalBatch([]raftmodel.NormalApply{{Meta: noop, Data: copied}}, witnesses); applied != 0 ||
		!errors.Is(err, raftmodel.ErrApplyDeferred) {
		t.Fatalf("second transition in a batch = %d, %v, want deferral", applied, err)
	}
	assertUnchanged("second transition deferral")
	if allocs := testing.AllocsPerRun(100, func() {
		_, _ = machine.ApplyNormal(noop, nil)
	}); allocs != 0 {
		t.Fatalf("deferral allocates %.1f", allocs)
	}

	refused := []struct {
		name string
		meta raftmodel.ApplyMeta
		data []byte
	}{
		{"command", noop, []byte{1}},
		{"gap", raftmodel.ApplyMeta{Index: 4, Term: 3, Type: pb.EntryNormal}, nil},
		{"replayed index", raftmodel.ApplyMeta{Index: 2, Term: 3, Type: pb.EntryNormal}, nil},
		{"older term", raftmodel.ApplyMeta{Index: 3, Term: 1, Type: pb.EntryNormal}, nil},
		{"zero term", raftmodel.ApplyMeta{Index: 3, Type: pb.EntryNormal}, nil},
		{"conf type", raftmodel.ApplyMeta{Index: 3, Term: 3, Type: pb.EntryConfChange}, nil},
	}
	for _, refusal := range refused {
		_, err := machine.ApplyNormal(refusal.meta, refusal.data)
		if !errors.Is(err, ErrSchemaTransitionPending) || errors.Is(err, raftmodel.ErrApplyDeferred) {
			t.Fatalf("%s after transition = %v, want fatal refusal", refusal.name, err)
		}
		_, _, err = machine.ApplyNormalBatch(
			[]raftmodel.NormalApply{{Meta: refusal.meta, Data: refusal.data}}, make([][32]byte, 1),
		)
		if err == nil || errors.Is(err, raftmodel.ErrApplyDeferred) {
			t.Fatalf("%s batch after transition = %v, want refusal", refusal.name, err)
		}
		assertUnchanged(refusal.name)
	}
}

// Before a transition the deferral path is unreachable: an empty entry applies.
func TestUnfencedMachineNeverDefers(t *testing.T) {
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.machine.ApplyNormal(normalMeta(2), nil); err != nil {
		t.Fatalf("empty entry before transition: %v", err)
	}
	if fixture.machine.Applied() != 2 {
		t.Fatalf("applied = %d", fixture.machine.Applied())
	}
}
