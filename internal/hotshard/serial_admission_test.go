package hotshard

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/internal/topologyscheduler"
)

// An unsplittable hot source is nominated for replica moves only at
// power-of-two streaks, and its windows are counted for observability.
func TestControllerBacksOffUnsplittableMoveNominations(t *testing.T) {
	catalog, source, nodes := hotCatalog(t)
	controller, err := New(hotPolicy())
	if err != nil {
		t.Fatal(err)
	}
	sink := &admissionSink{}
	var nominated []uint64
	for revision := uint64(1); revision <= 9; revision++ {
		view := hotView(source, nodes, revision)
		view.Reports[0].Recommendation = autosplit.Recommendation{Source: source, WindowSequence: revision,
			Kind: autosplit.RecommendationUnsplittableBucket, CurrentPressurePPM: 950_000}
		view.Reports[0].Demand[autosplit.ResourceLiveBytes] = 300
		admission, err := controller.Process(context.Background(), catalog, view, sink)
		if err != nil || admission.SplitCount != 0 {
			t.Fatalf("revision %d admission=%+v err=%v", revision, admission, err)
		}
		if admission.MoveCount != 0 {
			nominated = append(nominated, revision)
		}
	}
	if want := []uint64{1, 2, 4, 8}; !slices.Equal(nominated, want) {
		t.Fatalf("move nominations at streaks %v, want %v", nominated, want)
	}
	if sources, windows := controller.Unsplittable(); sources != 1 || windows != 9 {
		t.Fatalf("unsplittable sources=%d windows=%d", sources, windows)
	}
	// A refused cut rolls back and is retried byte-identically, so its
	// window is not counted twice. The evidence gap restarts the streak at
	// one, which nominates a move the failing sink then refuses.
	view := hotView(source, nodes, 10)
	view.Reports[0].Recommendation = autosplit.Recommendation{Source: source, WindowSequence: 16,
		Kind: autosplit.RecommendationUnsplittableBucket, CurrentPressurePPM: 950_000}
	view.Reports[0].Demand[autosplit.ResourceLiveBytes] = 300
	sink.fail = true
	for attempt := 0; attempt < 2; attempt++ {
		_, _ = controller.Process(context.Background(), catalog, view, sink)
	}
	if _, windows := controller.Unsplittable(); windows != 9 {
		t.Fatalf("rolled-back cut counted: windows=%d", windows)
	}
	sink.fail = false
	if _, err := controller.Process(context.Background(), catalog, view, sink); err != nil {
		t.Fatal(err)
	}
	if _, windows := controller.Unsplittable(); windows != 10 {
		t.Fatalf("settled cut windows=%d", windows)
	}
	// A later authority revision replaying the same evidence window does not
	// extend the streak or the window count.
	view.AuthorityRevision = 11
	if _, err := controller.Process(context.Background(), catalog, view, sink); err != nil {
		t.Fatal(err)
	}
	if sources, windows := controller.Unsplittable(); sources != 1 || windows != 10 {
		t.Fatalf("replayed window counted: sources=%d windows=%d", sources, windows)
	}
}

// A streak longer than the tracker's width is not silenced: it renominates
// at the fold point and then backs off for a full period again.
func TestControllerRenominatesStreakPastTrackerWidth(t *testing.T) {
	catalog, source, nodes := hotCatalog(t)
	policy := hotPolicy()
	unsplittableView := func(revision uint64) View {
		view := hotView(source, nodes, revision)
		view.Reports[0].Recommendation = autosplit.Recommendation{Source: source, WindowSequence: revision,
			Kind: autosplit.RecommendationUnsplittableBucket, CurrentPressurePPM: 950_000}
		view.Reports[0].Demand[autosplit.ResourceLiveBytes] = 300
		return view
	}
	controller, err := New(policy)
	if err != nil {
		t.Fatal(err)
	}
	sink := &admissionSink{}
	if _, err := controller.Process(context.Background(), catalog, unsplittableView(1), sink); err != nil {
		t.Fatal(err)
	}
	checkpoint := controller.Checkpoint()
	for index := range checkpoint.Entries {
		if checkpoint.Entries[index].Used {
			checkpoint.Entries[index].Tracker.Unsplittable = ^uint16(0)
		}
	}
	restored, err := Restore(policy, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	folded, err := restored.Process(context.Background(), catalog, unsplittableView(2), sink)
	if err != nil || folded.MoveCount != 1 {
		t.Fatalf("folded streak admission=%+v err=%v", folded, err)
	}
	next, err := restored.Process(context.Background(), catalog, unsplittableView(3), sink)
	if err != nil || next.MoveCount != 0 {
		t.Fatalf("streak after fold admission=%+v err=%v", next, err)
	}
}

var errRecordedSplit = errors.New("recorded split")

type recordingSplitFactory struct{ sources []autosplit.SourceIdentity }

func (factory *recordingSplitFactory) BuildHotSplitPlan(
	_ context.Context, _ *gateway.Snapshot, _ [32]byte, work SplitWork,
) (*splitcontroller.Plan, error) {
	factory.sources = append(factory.sources, work.Candidate.Recommendation.Source)
	return nil, errRecordedSplit
}

// unusedJournal satisfies the sink's binding check; the recording factory
// refuses before any journal method is reached.
type unusedJournal struct {
	splitcontroller.ReplicatedOperationJournal
}

// Two sources qualifying in one pressure cut must reach the shipped serial
// sink as one split, with the other deferred to a later cut instead of
// wedging every cut on a multi-operation admission.
func TestOperationSinkPolicyAdmitsOneOfTwoHotSourcesPerCut(t *testing.T) {
	catalog, sources, nodes := twoHotCatalog(t)
	policy := OperationSinkPolicy(hotPolicy())
	controller, err := New(policy)
	if err != nil {
		t.Fatal(err)
	}
	factory := &recordingSplitFactory{}
	sink := OperationSink{Catalog: catalog, Splits: factory, Journal: unusedJournal{}}
	if admission, err := controller.Process(context.Background(), catalog,
		twoHotView(sources, nodes, 1), sink); err != nil || !admission.Empty() {
		t.Fatalf("first window admission=%+v err=%v", admission, err)
	}
	for revision := uint64(2); revision <= 3; revision++ {
		admission, err := controller.Process(context.Background(), catalog,
			twoHotView(sources, nodes, revision), sink)
		if admission.SplitCount != 1 || admission.MoveCount != 0 ||
			!errors.Is(err, errRecordedSplit) || len(factory.sources) != int(revision-1) {
			t.Fatalf("revision %d splits=%d moves=%d factory=%d err=%v",
				revision, admission.SplitCount, admission.MoveCount, len(factory.sources), err)
		}
		// The recording factory refuses, so the cut rolls back and retries
		// byte-identically. Settle it through an accepting sink instead.
		settled, err := controller.Process(context.Background(), catalog,
			twoHotView(sources, nodes, revision), &admissionSink{})
		if err != nil || settled.ID != admission.ID {
			t.Fatalf("revision %d settle=%+v err=%v", revision, settled, err)
		}
	}
	if factory.sources[0] == factory.sources[1] {
		t.Fatalf("second cut re-admitted %+v instead of the deferred source", factory.sources[0])
	}
}

func twoHotCatalog(t testing.TB) (*gateway.Snapshot, [2]autosplit.SourceIdentity, []topologyscheduler.NodeCapacity) {
	t.Helper()
	_, _, nodes := hotCatalog(t)
	var manifests []*distribution.Manifest
	var sources [2]autosplit.SourceIdentity
	for index, name := range []distribution.DistributionName{"data", "data2"} {
		manifest, err := distribution.NewManifest(name, 7, []distribution.Shard{{
			ID: "shard", AllocationGeneration: 3,
			Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
			Leaders: []distribution.EndpointID{"source", "follower"}, Epoch: 5,
		}})
		if err != nil {
			t.Fatal(err)
		}
		manifests = append(manifests, manifest)
		sources[index] = autosplit.SourceIdentity{Distribution: name, Shard: "shard",
			AllocationGeneration: 3, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
			BucketBits: distribution.DefaultVirtualBucketBits, RoutingVersion: 7, OwnershipEpoch: 5}
	}
	catalog, err := gateway.NewSnapshot(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "data2", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "docs", Distribution: "data", Columns: []string{"/id"}},
			{Table: "docs2", Distribution: "data2", Columns: []string{"/id"}},
		},
		Manifests: manifests,
	}, map[distribution.EndpointID]string{"source": "source:1", "follower": "follower:1", "target": "target:1"}, 10)
	if err != nil {
		t.Fatal(err)
	}
	return catalog, sources, nodes
}

func twoHotView(sources [2]autosplit.SourceIdentity, nodes []topologyscheduler.NodeCapacity, revision uint64) View {
	view := hotView(sources[0], nodes, revision)
	second := hotView(sources[1], nodes, revision).Reports[0]
	second.Group = hotGroup(2)
	view.Reports = append(view.Reports, second)
	return view
}
