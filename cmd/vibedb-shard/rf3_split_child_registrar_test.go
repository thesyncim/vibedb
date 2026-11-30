package main

import (
	"errors"
	"os"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// rf3SplitChildRegistrarFixture is a split child whose adoption was
// durably checkpointed but whose execution group is not yet registered.
type rf3SplitChildRegistrarFixture struct {
	template  rf3DynamicTemplateFixture
	inventory *rf3AdoptedGroupInventory
	schemas   *rf3SchemaActivator
	owner     *dynamicSchemaOwner
	log       *raftstore.GroupView
	apply     *sqldriver.ReplicatedApply
	identity  raftmember.RuntimeIdentity
	group     raftservice.ExecutionGroup
	local     rafttransport.NodeID
	store     *raftstore.NodeStore
}

func newRF3SplitChildRegistrarFixture(t *testing.T) rf3SplitChildRegistrarFixture {
	t.Helper()
	node := newRF3NodeRecoveryFixture(t)
	// The child's SQL catalog is a real replicated catalog for table docs.
	catalog, err := os.ReadFile(node.paths[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.store.BeginIncarnations([]uint64{1}); err != nil {
		t.Fatal(err)
	}
	log, _ := node.store.GroupByID(node.boots[0].Descriptor.GroupID)
	db, apply, err := openRF3SelectedLog(node.paths[0], log, node.bases[0], node.applies[0])
	if err != nil {
		t.Fatal(err)
	}
	owner := &dynamicSchemaOwner{log: log, db: db, apply: apply, identity: dynamicSchemaIdentity(t, apply, 1)}
	t.Cleanup(func() { _ = owner.apply.Close(); _ = owner.db.Close() })
	schemas, err := newRF3SchemaActivator(owner, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	fixture := testRF3DynamicTemplateFixture(t)
	fixture.manifest.SplitControl.MaxOperations = 2
	inventory, err := openRF3AdoptedGroupInventory(fixture.manifest)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inventory.Close() })
	if _, err := inventory.templates.Publish(fixture.preparation, fixture.source, fixture.registry, fixture.bootstrap, fixture.peers); err != nil {
		t.Fatal(err)
	}
	receipt := writeRF3DynamicTemplateReceipt(t, fixture, fixture.preparation)
	paths, err := fixture.registry.childPaths(receipt.Operation, receipt.Child)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.Database, catalog, 0o600); err != nil {
		t.Fatal(err)
	}
	target := fixture.preparation.ReplicaTarget()
	binding := target.SQL.Binding
	identity := raftmember.RuntimeIdentity{Group: groupFromBinding(binding), Distribution: binding.Distribution,
		Shard: binding.Shard, AllocationGeneration: binding.AllocationGeneration, MemberID: target.Member,
		StoreID: target.StoreID, NodeIncarnation: target.NodeIncarnation,
		RelationManifestDigest: fixture.preparation.Target().RelationManifestDigest}
	entry := rf3AdoptedGroupEntry{operation: receipt.Operation, receipt: receipt.ReceiptDigest, plan: [32]byte{1},
		certificate: target.CertificateDigest, cutover: [32]byte{2}, group: rf3DynamicTemplateSlot, child: uint64(receipt.Child)}
	inventory.mu.Lock()
	err = inventory.recordNativeChild(entry, rf3AdoptedRuntime{identity: identity, apply: apply, log: log})
	inventory.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	return rf3SplitChildRegistrarFixture{template: fixture, inventory: inventory, schemas: schemas, owner: owner,
		log: log, apply: apply, identity: identity, local: target.Node, store: node.store,
		group: raftservice.ExecutionGroup{Identity: identity, Read: apply, Recovery: apply}}
}

type rf3RecordingRegistrar struct {
	t       *testing.T
	schemas *rf3SchemaActivator
	donors  *rf3RecordingDonors
	err     error
	calls   int
	// passThrough expects a group the inventory never checkpointed, which
	// receives neither a schema generation nor donor services.
	passThrough bool
}

func (registrar *rf3RecordingRegistrar) RegisterExecutionGroup(_ []rafttransport.Member, group raftservice.ExecutionGroup) error {
	registrar.calls++
	registrar.schemas.mu.RLock()
	published := registrar.schemas.groups[group.Identity.Group] != nil
	registrar.schemas.mu.RUnlock()
	if !registrar.passThrough && (!published || registrar.donors.registered[group.Identity.Group] == 0) {
		registrar.t.Error("execution published before schema generation and donor services")
	}
	return registrar.err
}

type rf3RecordingDonors struct {
	t            *testing.T
	schemas      *rf3SchemaActivator
	registered   map[raftmember.GroupKey]int
	unregistered []raftmember.RuntimeIdentity
	err          error
}

func (donors *rf3RecordingDonors) Register(group raftmember.GroupKey) error {
	donors.schemas.mu.RLock()
	published := donors.schemas.groups[group] != nil
	donors.schemas.mu.RUnlock()
	if !published {
		donors.t.Error("donor services registered before the schema generation")
	}
	if donors.err != nil {
		return donors.err
	}
	donors.registered[group]++
	return nil
}

func (donors *rf3RecordingDonors) Unregister(identity raftmember.RuntimeIdentity) error {
	donors.unregistered = append(donors.unregistered, identity)
	return nil
}

func newRF3RecordingSplitChildRegistrar(t *testing.T, fixture rf3SplitChildRegistrarFixture) (*rf3SplitChildRegistrar, *rf3RecordingRegistrar, *rf3RecordingDonors) {
	t.Helper()
	donors := &rf3RecordingDonors{t: t, schemas: fixture.schemas, registered: make(map[raftmember.GroupKey]int)}
	node := &rf3RecordingRegistrar{t: t, schemas: fixture.schemas, donors: donors}
	registrar, err := newRF3SplitChildRegistrar(node, fixture.inventory, fixture.schemas, donors, fixture.local)
	if err != nil {
		t.Fatal(err)
	}
	return registrar, node, donors
}

func TestRF3SplitChildRegistrarPublishesRestartGeneration(t *testing.T) {
	fixture := newRF3SplitChildRegistrarFixture(t)
	registrar, node, donors := newRF3RecordingSplitChildRegistrar(t, fixture)
	if err := registrar.RegisterExecutionGroup(nil, fixture.group); err != nil {
		t.Fatal(err)
	}
	if node.calls != 1 || donors.registered[fixture.identity.Group] != 1 || len(donors.unregistered) != 0 {
		t.Fatalf("registration order: execution=%d donors=%v withdrawn=%d", node.calls, donors.registered, len(donors.unregistered))
	}
	state, err := fixture.schemas.generation(schemainstall.Request{Group: fixture.identity.Group})
	if err != nil {
		t.Fatal(err)
	}

	// Restart recovery of the same durable entry: recovery bundle, both
	// startup manifest derivations, then the activator's construction.
	recovered, err := fixture.inventory.recoveryGroups(fixture.local)
	if err != nil || len(recovered) != 1 {
		t.Fatalf("restart recovery: groups=%d err=%v", len(recovered), err)
	}
	entry := recovered[0]
	single, err := rf3HostedGroupManifest(fixture.inventory.manifest, entry.bundle, entry.base, entry.apply)
	if err == nil {
		single, err = refreshRF3HostedGroupManifest(single, entry.base, entry.apply)
	}
	if err != nil {
		t.Fatal(err)
	}
	restart, err := newRF3SchemaActivator(fixture.owner, []preparedRF3Group{{manifest: single, base: entry.base,
		applyIdentity: entry.apply, nodeLog: fixture.log, apply: fixture.apply}}, []raftmember.RuntimeIdentity{fixture.identity})
	if err != nil {
		t.Fatal(err)
	}
	want := restart.groups[fixture.identity.Group]
	if !reflect.DeepEqual(state.manifest, want.manifest) || state.identity != want.identity || state.path != want.path ||
		!state.base.Equal(want.base) || !reflect.DeepEqual(state.base, want.base) || !reflect.DeepEqual(state.applyID, want.applyID) {
		t.Fatalf("runtime adoption generation differs from restart recovery:\nruntime=%+v\nrestart=%+v", state, want)
	}
	if log, ok := state.wal.(*raftstore.GroupView); !ok || log != fixture.log || want.wal != state.wal {
		t.Fatal("runtime adoption generation lost the adopted recovery log")
	}
	if state.apply != fixture.apply || want.apply != state.apply || state.preparation != nil || state.verified != nil || state.quiesced {
		t.Fatal("runtime adoption generation lost the live apply handle or became a learner")
	}
	if state.manifest.Route.MemberRoot != fixture.template.preparation.ReplicaTarget().RuntimeRoot ||
		state.path != fixture.template.preparation.ReplicaTarget().SQLPath {
		t.Fatal("runtime adoption generation is not rooted at the child's own paths")
	}

	// The retained split source path now finds the same live runtime, and the
	// child is not mistaken for an adopted learner.
	retained, found, err := fixture.schemas.lookupRetainedSplitRuntime(fixture.identity.Group)
	if err != nil || !found || retained.identity != fixture.identity || retained.apply != fixture.apply {
		t.Fatalf("retained split runtime: found=%v err=%v", found, err)
	}
	if _, found, err := fixture.schemas.lookupHostedSplitSource(fixture.identity.Group); err != nil || found {
		t.Fatalf("split child treated as hosted learner source: found=%v err=%v", found, err)
	}

	// A second registration of the same group is refused without
	// withdrawing the serving generation.
	if err := registrar.RegisterExecutionGroup(nil, fixture.group); err == nil {
		t.Fatal("duplicate child registration accepted")
	}
	if current, err := fixture.schemas.generation(schemainstall.Request{Group: fixture.identity.Group}); err != nil || current != state ||
		len(donors.unregistered) != 0 {
		t.Fatal("refused duplicate registration withdrew the serving child")
	}

	// Retirement withdraws the runtime child exactly as a restart child.
	removed, err := fixture.schemas.RemoveRetired(fixture.identity)
	if err != nil || !removed {
		t.Fatalf("retire runtime-adopted child: removed=%v err=%v", removed, err)
	}
}

func TestRF3SplitChildRegistrarRollsBackFailedRegistration(t *testing.T) {
	for _, stage := range []string{"execution", "donors"} {
		t.Run(stage, func(t *testing.T) {
			fixture := newRF3SplitChildRegistrarFixture(t)
			registrar, node, donors := newRF3RecordingSplitChildRegistrar(t, fixture)
			failure := errors.New("injected " + stage + " failure")
			wantExecution, wantWithdrawn := 1, 1
			if stage == "execution" {
				node.err = failure
			} else {
				donors.err = failure
				wantExecution, wantWithdrawn = 0, 0
			}
			if err := registrar.RegisterExecutionGroup(nil, fixture.group); !errors.Is(err, failure) {
				t.Fatalf("registration error = %v", err)
			}
			if _, err := fixture.schemas.generation(schemainstall.Request{Group: fixture.identity.Group}); err == nil {
				t.Fatal("failed registration left a schema generation holding the apply handle")
			}
			if node.calls != wantExecution || len(donors.unregistered) != wantWithdrawn {
				t.Fatalf("execution calls=%d donor withdrawals=%d", node.calls, len(donors.unregistered))
			}
			for _, identity := range donors.unregistered {
				if identity != fixture.identity {
					t.Fatal("rollback withdrew a different donor identity")
				}
			}
			// The rolled-back child cannot supply a later split's source.
			replica := rf3SplitChildGrandchildReplica(t, fixture)
			resources := rf3SplitChildRegistrarResources(t, fixture)
			if _, err := resources.hostedSource([32]byte{0x77}, 0, replica); !errors.Is(err, splitcontroller.ErrChildPreparation) {
				t.Fatalf("rolled-back child selected as split source: %v", err)
			}
		})
	}
}

func TestRF3SplitChildRegistrarPassesThroughUnadoptedGroups(t *testing.T) {
	fixture := newRF3SplitChildRegistrarFixture(t)
	registrar, node, donors := newRF3RecordingSplitChildRegistrar(t, fixture)
	node.passThrough = true
	other := fixture.group
	other.Identity.Group.GroupID[0]++
	if err := registrar.RegisterExecutionGroup(nil, other); err != nil {
		t.Fatal(err)
	}
	if node.calls != 1 || len(donors.registered) != 0 {
		t.Fatal("unadopted group did not pass straight through")
	}
	if _, err := fixture.schemas.generation(schemainstall.Request{Group: other.Identity.Group}); err == nil {
		t.Fatal("pass-through published a schema generation")
	}
	changed := fixture.group
	changed.Identity.NodeIncarnation++
	if err := registrar.RegisterExecutionGroup(nil, changed); err == nil || node.calls != 1 {
		t.Fatal("registration of a different runtime for a checkpointed child accepted")
	}
}

// A split of a runtime-adopted child selects that child's live generation as
// its source, the selection PrepareResources makes before reading the source
// template.
func TestRF3SplitChildRegistrarChildIsSplitSource(t *testing.T) {
	fixture := newRF3SplitChildRegistrarFixture(t)
	registrar, _, _ := newRF3RecordingSplitChildRegistrar(t, fixture)
	resources := rf3SplitChildRegistrarResources(t, fixture)
	replica := rf3SplitChildGrandchildReplica(t, fixture)
	if _, err := resources.hostedSource([32]byte{0x77}, 0, replica); !errors.Is(err, splitcontroller.ErrChildPreparation) {
		t.Fatalf("unregistered child selected as split source: %v", err)
	}
	if err := registrar.RegisterExecutionGroup(nil, fixture.group); err != nil {
		t.Fatal(err)
	}
	selected, err := resources.hostedSource([32]byte{0x77}, 0, replica)
	if err != nil {
		t.Fatal(err)
	}
	if selected.identity != fixture.identity || selected.apply != fixture.apply {
		t.Fatal("split selected a source other than the runtime-adopted child")
	}
}

func rf3SplitChildGrandchildReplica(t *testing.T, fixture rf3SplitChildRegistrarFixture) splitcontroller.ChildReplicaTarget {
	t.Helper()
	root := splitcontroller.SplitChildRegistryRoot(fixture.template.preparation.ReplicaTarget().RuntimeRoot)
	paths, err := (rf3ManifestSplitChildRegistry{Root: root}).childPaths([32]byte{0x77}, 0)
	if err != nil {
		t.Fatal(err)
	}
	return splitcontroller.ChildReplicaTarget{RuntimeRoot: paths.Root, SQLPath: paths.Database, WALPath: paths.WAL}
}

func rf3SplitChildRegistrarResources(t *testing.T, fixture rf3SplitChildRegistrarFixture) *rf3DynamicChildResources {
	t.Helper()
	registry, err := rafttransport.NewStaticRegistry(fixture.local, []rafttransport.Member{{Group: fixture.identity.Group,
		MemberID: fixture.identity.MemberID, Node: fixture.local, Role: rafttransport.MemberVoter, ReplicaSetVersion: 1}},
		rafttransport.Limits{MaxGroups: 1, MaxMembers: 1})
	if err != nil {
		t.Fatal(err)
	}
	resources, err := newRF3DynamicChildResources(fixture.inventory.manifest, &rf3NodeOwner{store: fixture.store},
		fixture.schemas, &rf3AdoptedTestOwner{}, registry, fixture.inventory.templates)
	if err != nil {
		t.Fatal(err)
	}
	return resources
}
