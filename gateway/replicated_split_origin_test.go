package gateway

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
)

func TestReplicatedSplitCreationRoundTripMandatoryAndImmutable(t *testing.T) {
	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	withCreation := testReplicatedSplitOrigin(config, descriptor)
	open := func(origin ReplicatedSplitOrigin, generation uint64) (*Snapshot, error) {
		candidate := descriptor
		candidate.SplitOrigin = &origin
		return NewSnapshotWithReplicatedMetadata(config, endpoints, generation, nil, nil, []ReplicatedShardDescriptor{candidate})
	}
	current, err := open(withCreation, 5)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "catalog.vibejson")
	if err = SaveSnapshot(path, current); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadSnapshot(path)
	if err != nil || loaded.ReplicatedShardDescriptors()[0].SplitOrigin.Creation != withCreation.Creation {
		t.Fatalf("creation checkpoint did not round trip: %v", err)
	}
	if cloned := cloneTransitionDescriptor(current.ReplicatedShardDescriptors()[0]); cloned.SplitOrigin.Creation != withCreation.Creation {
		t.Fatal("descriptor clone dropped creation")
	}
	// A split origin without its creation checkpoint is not a valid catalog,
	// whether constructed or decoded.
	missing := withCreation
	missing.Creation = ReplicatedSplitCreation{}
	if _, err := open(missing, 5); err == nil {
		t.Fatal("split origin without a creation checkpoint accepted")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	stripped := regexp.MustCompile(`,\s*"creation":\s*\{[^}]*\}`).ReplaceAll(raw, nil)
	if bytes.Equal(stripped, raw) {
		t.Fatal("persisted origin has no creation object")
	}
	if err = os.WriteFile(path, stripped, 0o600); err != nil {
		t.Fatal(err)
	}
	var catalogErr *CatalogError
	if _, err = LoadSnapshot(path); !errors.As(err, &catalogErr) {
		t.Fatalf("decoded split origin without creation checkpoint: %v", err)
	}
	for name, origin := range map[string]ReplicatedSplitOrigin{
		"rewritten member": func() ReplicatedSplitOrigin {
			changed := withCreation
			changed.Creation.Member++
			return changed
		}(),
		"rewritten range": func() ReplicatedSplitOrigin {
			changed := withCreation
			changed.Creation.Range.Start[0]++
			return changed
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			next, err := open(origin, 6)
			if err != nil {
				t.Fatal(err)
			}
			if err = validateReplicatedCatalogTransition(current, next); err == nil {
				t.Fatal("allocation creation checkpoint rewritten")
			}
		})
	}
	for name, mutate := range map[string]func(*ReplicatedSplitCreation){
		"empty range":    func(c *ReplicatedSplitCreation) { c.Range = distribution.KeyRange{} },
		"zero member":    func(c *ReplicatedSplitCreation) { c.Member = 0 },
		"invalid fence":  func(c *ReplicatedSplitCreation) { c.Fence.RouteGeneration = 0 },
		"foreign schema": func(c *ReplicatedSplitCreation) { c.Fence.SchemaGeneration++ },
		"future fence":   func(c *ReplicatedSplitCreation) { c.Fence.RoutingVersion++ },
	} {
		t.Run(name, func(t *testing.T) {
			origin := withCreation
			mutate(&origin.Creation)
			if _, err := open(origin, 5); err == nil {
				t.Fatal("invalid creation checkpoint accepted")
			}
		})
	}
}

// testReplicatedSplitOrigin is a valid origin for descriptor whose creation
// checkpoint is the descriptor's own range, fence and replica-0 member.
func testReplicatedSplitOrigin(config distribution.ClusterConfig, descriptor ReplicatedShardDescriptor) ReplicatedSplitOrigin {
	parent := descriptor.Group
	parent.GroupID[0]++
	shard, _ := config.Manifests[0].ShardInfo(0)
	return ReplicatedSplitOrigin{RootGroup: parent, ParentGroup: parent, Operation: [32]byte{1},
		PlanDigest: [32]byte{2}, CutoverDigest: [32]byte{3}, SchemaGeneration: descriptor.Command.SchemaGeneration,
		RelationManifestDigest: descriptor.Command.RelationManifestDigest, Child: 1,
		Creation: ReplicatedSplitCreation{Range: shard.Range, Fence: descriptor.Command, Member: descriptor.Replicas[0].Member}}
}

func TestReplicatedSplitOriginRoundTripDetachedAndImmutable(t *testing.T) {
	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	value := testReplicatedSplitOrigin(config, descriptor)
	origin := &value
	descriptor.SplitOrigin = origin
	snapshot, err := NewSnapshotWithReplicatedMetadata(config, endpoints, 5, nil, nil, []ReplicatedShardDescriptor{descriptor})
	if err != nil {
		t.Fatal(err)
	}
	origin.Operation[0]++
	if snapshot.ReplicatedShardDescriptors()[0].SplitOrigin.Operation == origin.Operation {
		t.Fatal("caller alias changed live origin")
	}
	path := filepath.Join(t.TempDir(), "catalog.vibejson")
	if err = SaveSnapshot(path, snapshot); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(snapshot.ReplicatedShardDescriptors(), loaded.ReplicatedShardDescriptors()) {
		t.Fatal("origin changed on reopen")
	}
	changed := loaded.ReplicatedShardDescriptors()
	changed[0].SplitOrigin.PlanDigest[0]++
	next, err := NewSnapshotWithReplicatedMetadata(config, endpoints, 6, nil, nil, changed)
	if err != nil {
		t.Fatal(err)
	}
	if err = validateReplicatedCatalogTransition(snapshot, next); err == nil {
		t.Fatal("existing allocation provenance rewritten")
	}
	for name, mutate := range map[string]func(*ReplicatedSplitOrigin){
		"foreign cluster": func(o *ReplicatedSplitOrigin) { o.RootGroup.ClusterID[0]++ },
		"same group":      func(o *ReplicatedSplitOrigin) { o.ParentGroup = descriptor.Group },
		"zero operation":  func(o *ReplicatedSplitOrigin) { o.Operation = [32]byte{} },
		"future schema":   func(o *ReplicatedSplitOrigin) { o.SchemaGeneration = descriptor.Command.SchemaGeneration + 1 },
	} {
		t.Run(name, func(t *testing.T) {
			copy := *snapshot.ReplicatedShardDescriptors()[0].SplitOrigin
			mutate(&copy)
			descriptor.SplitOrigin = &copy
			if _, err := NewSnapshotWithReplicatedMetadata(config, endpoints, 5, nil, nil, []ReplicatedShardDescriptor{descriptor}); err == nil {
				t.Fatal("invalid origin accepted")
			}
		})
	}
}

func TestReplicatedCatalogNativeLeaderRetainsPeerAndRejectsCrossReplicaAlias(t *testing.T) {
	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	first, _ := config.Manifests[0].ShardInfo(0)
	second, _ := config.Manifests[0].ShardInfo(1)
	for i := range first.Leaders {
		first.Leaders[i] = descriptor.Replicas[i].NativeEndpoint
	}
	manifest, err := distribution.NewManifest(descriptor.Distribution, config.Manifests[0].Version(), []distribution.Shard{first, second})
	if err != nil {
		t.Fatal(err)
	}
	config.Manifests[0] = manifest
	snapshot, err := NewSnapshotWithReplicatedMetadata(config, endpoints, 5, nil, nil, []ReplicatedShardDescriptor{descriptor})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(snapshot.ReplicatedShardDescriptors()[0].Replicas, descriptor.Replicas) {
		t.Fatal("peer/native coordinates swapped during projection")
	}
	bad := descriptor
	bad.Replicas = append([]ReplicatedReplicaDescriptor(nil), descriptor.Replicas...)
	bad.Replicas[0].NativeEndpoint = bad.Replicas[1].NativeEndpoint
	if _, err := NewSnapshotWithReplicatedMetadata(config, endpoints, 5, nil, nil, []ReplicatedShardDescriptor{bad}); err == nil {
		t.Fatal("cross-replica alias accepted")
	}
	bad = descriptor
	bad.Replicas = append([]ReplicatedReplicaDescriptor(nil), descriptor.Replicas...)
	bad.Replicas[0].Endpoint, bad.Replicas[0].NativeEndpoint = bad.Replicas[0].NativeEndpoint, bad.Replicas[0].Endpoint
	next, err := NewSnapshotWithReplicatedMetadata(config, endpoints, 6, nil, nil, []ReplicatedShardDescriptor{bad})
	if err != nil {
		t.Fatal(err)
	}
	if err = validateReplicatedCatalogTransition(snapshot, next); err == nil {
		t.Fatal("peer/native role swap accepted during reload")
	}
}

func TestReplicatedCatalogManifestAdvanceDoesNotInventShardFence(t *testing.T) {
	config, endpoints, descriptor := testReplicatedCatalogInput(t)
	current, err := NewSnapshotWithReplicatedMetadata(config, endpoints, 5, nil, nil, []ReplicatedShardDescriptor{descriptor})
	if err != nil {
		t.Fatal(err)
	}
	first, _ := config.Manifests[0].ShardInfo(0)
	second, _ := config.Manifests[0].ShardInfo(1)
	nextManifest, err := distribution.NewManifest(descriptor.Distribution, config.Manifests[0].Version()+1, []distribution.Shard{first, second})
	if err != nil {
		t.Fatal(err)
	}
	next, err := BuildManifestTransition(current, nextManifest, 6)
	if err != nil {
		t.Fatal(err)
	}
	if next.ReplicatedShardDescriptors()[0].Command != descriptor.Command {
		t.Fatal("manifest advance invented an applied shard fence")
	}
	bad := descriptor
	bad.Command.RoutingVersion = uint64(nextManifest.Version() + 1)
	config.Manifests[0] = nextManifest
	if _, err := NewSnapshotWithReplicatedMetadata(config, endpoints, 6, nil, nil, []ReplicatedShardDescriptor{bad}); err == nil {
		t.Fatal("future shard fence accepted")
	}
}
