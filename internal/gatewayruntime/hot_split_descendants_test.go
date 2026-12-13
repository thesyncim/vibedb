package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hotshard"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/internal/topologyscheduler"
)

type gatewayHotSplitTestJournal struct{ pending map[[32]byte]bool }

func (journal gatewayHotSplitTestJournal) ReadOperation(_ context.Context, id [32]byte) (gateway.ReplicatedOperationRecord, error) {
	if journal.pending[id] {
		return gateway.ReplicatedOperationRecord{}, nil
	}
	return gateway.ReplicatedOperationRecord{}, gateway.ErrReplicatedOperationMissing
}

type gatewayHotSplitDescendantCase struct {
	manifest  gatewayReplicaControlManifest
	root      *gateway.Snapshot
	published *gateway.Snapshot
	plan      *splitcontroller.Plan
	operation [32]byte
	parent    gateway.ReplicatedShardDescriptor
	retained  gateway.ReplicatedShardDescriptor
	child     gateway.ReplicatedShardDescriptor
	profile   gateway.ReplicatedTableProfile
}

// gatewayHotSplitDescendantFixture plans one hot split through the shipped
// factory and publishes its children.
func gatewayHotSplitDescendantFixture(t *testing.T, nested bool) gatewayHotSplitDescendantCase {
	t.Helper()
	catalog, source, profile, work := gatewayHotSplitFactoryFixture(t)
	manifest := gatewayHotSplitDescendantManifest(t, catalog, source, profile, nested)
	factory, err := newGatewayHotSplitFactory(manifest, catalog)
	if err != nil {
		t.Fatal(err)
	}
	published, plan, retained, child := publishGatewayHotSplit(t, factory, catalog, [32]byte{0xd1}, work)
	return gatewayHotSplitDescendantCase{manifest: manifest, root: catalog, published: published, plan: plan,
		operation: [32]byte(plan.OperationID()), parent: source, retained: retained, child: child, profile: profile}
}

// publishGatewayHotSplit plans one split of work's source and publishes it
// exactly as the certified projection does: the retained child keeps its group
// and advances its fence, and the new child carries its origin and the plan's
// own creation checkpoint.
func publishGatewayHotSplit(t *testing.T, factory *gatewayHotSplitFactory, current *gateway.Snapshot,
	admission [32]byte, work hotshard.SplitWork,
) (*gateway.Snapshot, *splitcontroller.Plan, gateway.ReplicatedShardDescriptor, gateway.ReplicatedShardDescriptor) {
	t.Helper()
	plan, err := factory.BuildHotSplitPlan(t.Context(), current, admission, work)
	if err != nil {
		t.Fatal(err)
	}
	descriptors := current.ReplicatedShardDescriptors()
	parentIndex := -1
	for index := range descriptors {
		if descriptors[index].Group == work.Group {
			parentIndex = index
		}
	}
	if parentIndex < 0 {
		t.Fatal("split parent missing")
	}
	source := descriptors[parentIndex]
	split, err := factory.allocateSplit(current, admission, work, source)
	if err != nil {
		t.Fatal(err)
	}
	operation := [32]byte(plan.OperationID())
	target, found := plan.Target(1)
	if !found {
		t.Fatal("non-retained child target missing")
	}
	childGeometry, err := plan.ChildDescriptor(1)
	if err != nil {
		t.Fatal(err)
	}
	retainedGeometry, err := plan.ChildDescriptor(0)
	if err != nil {
		t.Fatal(err)
	}
	creation, err := plan.ReplicatedChildCreation(1)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := splitcontroller.AppendPlanIntent(nil, current, plan)
	if err != nil {
		t.Fatal(err)
	}
	_, next := plan.CatalogGeneration()
	rootGroup := source.Group
	if source.SplitOrigin != nil {
		rootGroup = source.SplitOrigin.RootGroup
	}
	retained := &descriptors[parentIndex]
	retained.Command.OwnershipEpoch = uint64(retainedGeometry.OwnershipEpoch)
	retained.Command.RoutingVersion, retained.Command.RouteGeneration = uint64(split.Manifest().Version()), next
	child := gateway.ReplicatedShardDescriptor{Distribution: source.Distribution, Shard: childGeometry.Shard,
		Group: gatewayHotSplitChildGroup(source.Group, operation, 1), AllocationGeneration: childGeometry.AllocationGeneration,
		LogicalSchemaDigest: source.LogicalSchemaDigest, Command: creation.Fence,
		RangeIdentity:        replication.Digest(sha256.Sum256(append([]byte("range"), operation[:]...))),
		LineageDigest:        replication.Digest(sha256.Sum256(append([]byte("lineage"), operation[:]...))),
		ForwardingRuleDigest: replication.Digest(sha256.Sum256(append([]byte("forwarding"), operation[:]...))),
		SplitOrigin: &gateway.ReplicatedSplitOrigin{RootGroup: rootGroup, ParentGroup: source.Group,
			Operation: operation, PlanDigest: sha256.Sum256(intent), CutoverDigest: [32]byte{9},
			SchemaGeneration: source.Command.SchemaGeneration, RelationManifestDigest: source.Command.RelationManifestDigest,
			Child: 1, Creation: creation}}
	for _, replica := range target.Replicas {
		child.Replicas = append(child.Replicas, gateway.ReplicatedReplicaDescriptor{Member: replica.Member, Node: replica.Node,
			StoreID: replica.StoreID, NodeIncarnation: replica.NodeIncarnation, Endpoint: replica.Endpoint,
			NativeEndpoint: replica.NativeEndpoint, ControlEndpoint: replica.ControlEndpoint})
	}
	published, err := gateway.BuildManifestTransitionsWithReplicatedMetadata(current,
		[]*distribution.Manifest{split.Manifest()}, next, append(descriptors, child))
	if err != nil {
		t.Fatal(err)
	}
	return published, plan, *retained, child
}

func gatewayHotSplitDescendantManifest(t *testing.T, catalog *gateway.Snapshot, source gateway.ReplicatedShardDescriptor,
	profile gateway.ReplicatedTableProfile, nested bool,
) gatewayReplicaControlManifest {
	t.Helper()
	entry := gatewaySplitSourceFixture(t, source, profile)
	entry.NestedDescendants = nested
	manifest := gatewayReplicaControlManifest{SplitSources: []gatewaySplitSource{entry},
		SplitSnapshots: []string{"127.0.0.1:9301", "127.0.0.1:9302", "127.0.0.1:9303"}}
	for index, replica := range source.Replicas {
		address, err := catalog.Address(replica.ControlEndpoint)
		if err != nil {
			t.Fatal(err)
		}
		manifest.Shards = append(manifest.Shards, gateway.ReplicatedEndpoint{Node: source.Replicas[index].Node, ControlAddress: address})
	}
	return manifest
}

func (fixture gatewayHotSplitDescendantCase) factory(t *testing.T, journal gatewayHotSplitOperationReader) *gatewayHotSplitFactory {
	t.Helper()
	factory, err := newGatewayHotSplitFactory(fixture.manifest, fixture.root)
	if err != nil {
		t.Fatal(err)
	}
	if journal != nil && !factory.BindOperationJournal(journal) {
		t.Fatal("journal binding refused")
	}
	return factory
}

func gatewayHotSplitDescendantWork(descriptor gateway.ReplicatedShardDescriptor, catalog *gateway.Snapshot,
	childRange distribution.KeyRange, boundary distribution.KeyspacePoint,
) hotshard.SplitWork {
	manifest, _ := catalog.Manifest(descriptor.Distribution)
	shard, _ := manifest.ShardMetadataForRange(childRange)
	return hotshard.SplitWork{Group: descriptor.Group, Candidate: topologyscheduler.SplitCandidate{
		CatalogGeneration: catalog.Generation(), Recommendation: autosplit.Recommendation{
			Source: autosplit.SourceIdentity{Distribution: descriptor.Distribution, Shard: descriptor.Shard,
				AllocationGeneration: descriptor.AllocationGeneration, Range: childRange,
				BucketBits: distribution.DefaultVirtualBucketBits, RoutingVersion: manifest.Version(),
				OwnershipEpoch: shard.Epoch},
			WindowSequence: 1, Kind: autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{boundary}, BoundaryCount: 1, CandidateBin: 32,
			CurrentPressurePPM: 1_100_000, BenefitPPM: 200_000,
		},
	}}
}

// gatewayHotSplitMidpointWork recommends splitting descriptor's current range
// at bin 32, its exact midpoint.
func gatewayHotSplitMidpointWork(t *testing.T, descriptor gateway.ReplicatedShardDescriptor, catalog *gateway.Snapshot) hotshard.SplitWork {
	t.Helper()
	manifest, _ := catalog.Manifest(descriptor.Distribution)
	for index := 0; index < manifest.ShardCount(); index++ {
		shard, _ := manifest.ShardMetadataAt(index)
		if shard.ID != descriptor.Shard {
			continue
		}
		start := binary.BigEndian.Uint64(shard.Range.Start[:])
		end := uint64(0) // a Max end is 2^64, which wraps to zero
		if !shard.Range.End.Max {
			end = binary.BigEndian.Uint64(shard.Range.End.Point[:])
		}
		var boundary distribution.KeyspacePoint
		binary.BigEndian.PutUint64(boundary[:], start+(end-start)/2)
		return gatewayHotSplitDescendantWork(descriptor, catalog, shard.Range, boundary)
	}
	t.Fatal("descriptor shard missing from manifest")
	return hotshard.SplitWork{}
}

// The checkpoint exists for exactly this: after a non-retained child is
// itself split, its live fence and range advance, yet it and its own child
// still derive from committed creation state, and both split again.
func TestGatewayHotSplitDerivesAcrossRepeatedSplits(t *testing.T) {
	fixture := gatewayHotSplitDescendantFixture(t, true)
	journal := gatewayHotSplitTestJournal{}
	factory := fixture.factory(t, journal)
	first, err := factory.resolveSource(t.Context(), fixture.published, fixture.child)
	if err != nil {
		t.Fatal(err)
	}
	second, plan, child, grandchild := publishGatewayHotSplit(t, factory, fixture.published, [32]byte{0xe1},
		gatewayHotSplitMidpointWork(t, fixture.child, fixture.published))
	if child.Command == fixture.child.Command || child.Group != fixture.child.Group {
		t.Fatal("retained child did not advance its fence in place")
	}
	again, err := factory.resolveSource(t.Context(), second, child)
	if err != nil {
		t.Fatalf("retained child after its own split: %v", err)
	}
	if !reflect.DeepEqual(again.SQL, first.SQL) || !again.Placement.Equal(first.Placement) || again.Replicas != first.Replicas {
		t.Fatal("retained child derivation followed its live state instead of its creation checkpoint")
	}
	derived, err := factory.resolveSource(t.Context(), second, grandchild)
	if err != nil {
		t.Fatalf("grandchild at depth two: %v", err)
	}
	target, _ := plan.Target(1)
	if !reflect.DeepEqual(derived.SQL, target.SQL) {
		t.Fatal("grandchild binding differs from its creating plan")
	}
	for index, replica := range derived.Replicas {
		want := splitcontroller.SplitChildRegistryRoot(splitcontroller.SplitChildRuntimeRoot(
			first.Replicas[index].Root, [32]byte(plan.OperationID()), 1))
		if replica.Root != want {
			t.Fatalf("grandchild replica[%d] root=%s want %s", index, replica.Root, want)
		}
	}
	for name, descriptor := range map[string]gateway.ReplicatedShardDescriptor{"retained child": child, "grandchild": grandchild} {
		if _, err := factory.BuildHotSplitPlan(t.Context(), second, [32]byte{0xe2},
			gatewayHotSplitMidpointWork(t, descriptor, second)); err != nil {
			t.Fatalf("third-level split of %s: %v", name, err)
		}
	}
}

// Walking past gatewayMaxSplitLineageDepth committed origins is refused
// before any derivation or allocation.
func TestGatewayHotSplitRefusesLineageBeyondDepthBound(t *testing.T) {
	catalog, source, profile, work := gatewayHotSplitFactoryFixture(t)
	manifest := gatewayHotSplitDescendantManifest(t, catalog, source, profile, true)
	// Short roots keep every level inside the path bound, so only depth fails.
	for index := range manifest.SplitSources[0].Replicas {
		manifest.SplitSources[0].Replicas[index].Root = "/" + string(rune('a'+index))
	}
	factory, err := newGatewayHotSplitFactory(manifest, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if !factory.BindOperationJournal(gatewayHotSplitTestJournal{}) {
		t.Fatal("journal binding refused")
	}
	current := catalog
	var leaf gateway.ReplicatedShardDescriptor
	for level := 1; level <= gatewayMaxSplitLineageDepth+1; level++ {
		if level > 1 {
			work = gatewayHotSplitMidpointWork(t, leaf, current)
		}
		current, _, _, leaf = publishGatewayHotSplit(t, factory, current, [32]byte{0xf0, byte(level)}, work)
		_, err := factory.resolveSource(t.Context(), current, leaf)
		if level <= gatewayMaxSplitLineageDepth && err != nil {
			t.Fatalf("level %d: %v", level, err)
		}
		if level > gatewayMaxSplitLineageDepth && !errors.Is(err, errGatewayHotSplitLineageDepth) {
			t.Fatalf("level %d past the bound: %v", level, err)
		}
	}
}

func TestGatewayHotSplitDerivesNonRetainedChildSourceFromCatalog(t *testing.T) {
	fixture := gatewayHotSplitDescendantFixture(t, true)
	journal := gatewayHotSplitTestJournal{}
	factory := fixture.factory(t, journal)
	derived, err := factory.resolveSource(t.Context(), fixture.published, fixture.child)
	if err != nil {
		t.Fatal(err)
	}
	target, _ := fixture.plan.Target(1)
	if !reflect.DeepEqual(derived.SQL, target.SQL) || derived.RelationManifestDigest != target.RelationManifestDigest ||
		!derived.Placement.Equal(target.Replicas[0].Apply.Placement) || !reflect.DeepEqual(derived.Template, fixture.manifest.SplitSources[0].Template) {
		t.Fatalf("derived source differs from the creating plan's child binding")
	}
	operation := hex.EncodeToString(fixture.operation[:])
	for index, replica := range derived.Replicas {
		want := filepath.Join(fixture.manifest.SplitSources[0].Replicas[index].Root, operation, "child-1", "split-children")
		if replica.Node != fixture.manifest.SplitSources[0].Replicas[index].Node || replica.Root != want ||
			replica.Snapshot != fixture.manifest.SplitSnapshots[index] {
			t.Fatalf("replica[%d]=%+v want root %s", index, replica, want)
		}
	}
	// Derivation is computed on demand and never registered.
	if _, found := factory.sourceForDescriptor(fixture.child); found {
		t.Fatal("derived source was cached as registered authority")
	}

	childRange := distribution.KeyRange{Start: distribution.KeyspacePoint{0x80}, End: distribution.KeyspaceEnd{Max: true}}
	childWork := gatewayHotSplitDescendantWork(fixture.child, fixture.published, childRange, distribution.KeyspacePoint{0xc0})
	second, err := factory.BuildHotSplitPlan(t.Context(), fixture.published, [32]byte{0xd2}, childWork)
	if err != nil {
		t.Fatalf("second-level split of the non-retained child: %v", err)
	}
	grandchild, _ := second.Target(1)
	secondOperation := second.OperationID()
	for index, replica := range grandchild.Replicas {
		if replica.RuntimeRoot != splitcontroller.SplitChildRuntimeRoot(derived.Replicas[index].Root, [32]byte(secondOperation), 1) {
			t.Fatalf("grandchild replica[%d] root=%s", index, replica.RuntimeRoot)
		}
	}
	retainedRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x80}}}
	retainedWork := gatewayHotSplitDescendantWork(fixture.retained, fixture.published, retainedRange, distribution.KeyspacePoint{0x40})
	if _, err := factory.BuildHotSplitPlan(t.Context(), fixture.published, [32]byte{0xd3}, retainedWork); err != nil {
		t.Fatalf("second-level split of the retained parent: %v", err)
	}

	// A second gateway, or this one after restart, derives identical bytes
	// from the same inventory and snapshot.
	other := fixture.factory(t, journal)
	again, err := other.BuildHotSplitPlan(t.Context(), fixture.published, [32]byte{0xd2}, childWork)
	if err != nil {
		t.Fatal(err)
	}
	left, err := splitcontroller.AppendPlanIntent(nil, fixture.published, second)
	if err != nil {
		t.Fatal(err)
	}
	right, err := splitcontroller.AppendPlanIntent(nil, fixture.published, again)
	if err != nil || !bytes.Equal(left, right) {
		t.Fatalf("plan intents diverged across factories: %v", err)
	}
}

func TestGatewayHotSplitRefusesUnprovableDescendantSources(t *testing.T) {
	fixture := gatewayHotSplitDescendantFixture(t, true)
	mutateLeaf := func(mutate func(*gateway.ReplicatedShardDescriptor)) gateway.ReplicatedShardDescriptor {
		leaf := fixture.child
		origin := *leaf.SplitOrigin
		leaf.SplitOrigin = &origin
		leaf.Replicas = append([]gateway.ReplicatedReplicaDescriptor(nil), leaf.Replicas...)
		mutate(&leaf)
		return leaf
	}
	unopted := gatewayHotSplitDescendantFixture(t, false)
	unregistered := fixture
	unregistered.manifest.SplitSources = nil
	longRoots := fixture
	longRoots.manifest.SplitSources = []gatewaySplitSource{fixture.manifest.SplitSources[0]}
	for index := range longRoots.manifest.SplitSources[0].Replicas {
		longRoots.manifest.SplitSources[0].Replicas[index].Root = filepath.Join(t.TempDir(), strings.Repeat("r", gatewayMaxDescendantRootBytes))
	}
	for _, test := range []struct {
		name    string
		fixture gatewayHotSplitDescendantCase
		journal gatewayHotSplitOperationReader
		leaf    gateway.ReplicatedShardDescriptor
		want    error
	}{
		{name: "wrong checkpoint digest", leaf: mutateLeaf(func(d *gateway.ReplicatedShardDescriptor) {
			d.SplitOrigin.Creation.Fence.RelationManifestDigest[0]++
		}), want: errGatewayHotSplitCreationMismatch},
		{name: "wrong checkpoint member", leaf: mutateLeaf(func(d *gateway.ReplicatedShardDescriptor) {
			d.SplitOrigin.Creation.Member++
		}), want: errGatewayHotSplitCreationMismatch},
		{name: "forged group", leaf: mutateLeaf(func(d *gateway.ReplicatedShardDescriptor) {
			d.Group.GroupID[0]++
		}), want: errGatewayHotSplitCreationMismatch},
		{name: "parent absent", leaf: mutateLeaf(func(d *gateway.ReplicatedShardDescriptor) {
			d.SplitOrigin.ParentGroup.GroupID[0] ^= 0xff
		}), want: errGatewayHotSplitParentMissing},
		{name: "parent unregistered", fixture: unregistered, want: errGatewayHotSplitParentUnregistered},
		{name: "creating operation journaled",
			journal: gatewayHotSplitTestJournal{pending: map[[32]byte]bool{fixture.operation: true}},
			want:    errGatewayHotSplitCreationPending},
		{name: "unbound journal", journal: nil, want: errGatewayHotSplitJournalUnbound},
		{name: "no nested opt-in", fixture: unopted, want: errGatewayHotSplitNotNested},
		{name: "moved replica", leaf: mutateLeaf(func(d *gateway.ReplicatedShardDescriptor) {
			d.Replicas[1].StoreID[0]++
			d.Replicas[1].Node[0] = 0x99
		}), want: errGatewayHotSplitReplicaMoved},
		{name: "creation replica without root", leaf: mutateLeaf(func(d *gateway.ReplicatedShardDescriptor) {
			d.Replicas[2].Node[0] = 0x99
		}), want: errGatewayHotSplitReplicaRootMissing},
		{name: "schema advanced", leaf: mutateLeaf(func(d *gateway.ReplicatedShardDescriptor) {
			d.Command.SchemaGeneration++
			d.Command.RelationManifestDigest[0]++
		}), want: errGatewayHotSplitSchemaAdvanced},
		{name: "over-long path", fixture: longRoots, want: errGatewayHotSplitPathBound},
		{name: "lineage cycle", leaf: mutateLeaf(func(d *gateway.ReplicatedShardDescriptor) {
			d.SplitOrigin.ParentGroup = d.Group
		}), want: errGatewayHotSplitLineageCycle},
		{name: "unlisted without origin", leaf: mutateLeaf(func(d *gateway.ReplicatedShardDescriptor) {
			d.SplitOrigin = nil
		}), want: errGatewayHotSplitSourceUnregistered},
	} {
		t.Run(test.name, func(t *testing.T) {
			selected := test.fixture
			if selected.published == nil {
				selected = fixture
			}
			journal := test.journal
			if journal == nil && test.want != errGatewayHotSplitJournalUnbound {
				journal = gatewayHotSplitTestJournal{}
			}
			leaf := test.leaf
			if leaf.SplitOrigin == nil && test.want != errGatewayHotSplitSourceUnregistered {
				leaf = selected.child
			}
			_, err := selected.factory(t, journal).resolveSource(t.Context(), selected.published, leaf)
			if !errors.Is(err, test.want) {
				t.Fatalf("resolve=%v want %v", err, test.want)
			}
		})
	}
	// The planning entry point refuses before allocating anything.
	childRange := distribution.KeyRange{Start: distribution.KeyspacePoint{0x80}, End: distribution.KeyspaceEnd{Max: true}}
	work := gatewayHotSplitDescendantWork(fixture.child, fixture.published, childRange, distribution.KeyspacePoint{0xc0})
	pending := gatewayHotSplitTestJournal{pending: map[[32]byte]bool{fixture.operation: true}}
	if _, err := fixture.factory(t, pending).BuildHotSplitPlan(t.Context(), fixture.published, [32]byte{0xd4}, work); !errors.Is(err, errGatewayHotSplitCreationPending) {
		t.Fatalf("plan before collection=%v", err)
	}
}
