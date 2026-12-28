package gateway

import (
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
)

type indexedTableAdditionInput struct {
	config      distribution.ClusterConfig
	endpoints   map[distribution.EndpointID]string
	descriptor  ReplicatedShardDescriptor
	profiles    []ReplicatedTableProfile
	indexes     []IndexDescriptor
	declaration ReplicatedTableDeclaration
}

// indexedTableAdditionFixture is one provisioned distribution holding the base
// table, a local index, and the hidden colocated relation of a unique global
// index; mutate selects the shapes under test before snapshot construction.
func indexedTableAdditionFixture(t *testing.T, mutate func(*indexedTableAdditionInput)) (*Snapshot, error) {
	t.Helper()
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	manifest, err := distribution.NewManifest("added", 3, []distribution.Shard{{
		ID: "all", AllocationGeneration: 1, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		Leaders: []distribution.EndpointID{"peer-a", "peer-b", "peer-c"}, Epoch: 7,
	}})
	if err != nil {
		t.Fatal(err)
	}
	config.Distributions[0].Name, config.Manifests[0] = "added", manifest
	config.Placements = []distribution.TablePlacement{
		{Table: "added_table", Distribution: "added", Columns: []string{"/id"}},
		{Table: "added_table__by_email", Distribution: "added", Columns: []string{"/email"}},
	}
	descriptor.Distribution = "added"
	descriptor.Group.GroupID[0] ^= 0x80
	descriptor.Group.ShardIncarnation[0] ^= 0x80
	profile.Table = "added_table"
	relation := profile
	relation.Table, relation.Relation, relation.PrimaryKeys = "added_table__by_email", 2, []string{"/email"}
	input := indexedTableAdditionInput{
		config: config, endpoints: endpoints, descriptor: descriptor,
		profiles: []ReplicatedTableProfile{profile, relation},
		indexes: []IndexDescriptor{
			{IndexID: 1<<32 | 1, Incarnation: 1, Table: "added_table", Name: "by_kind",
				Paths: []string{"/kind"}, Flags: IndexLocal, Lifecycle: IndexReady},
			{IndexID: 1<<32 | 2, Incarnation: 1, Table: "added_table", Name: "by_email",
				Relation: "added_table__by_email", Paths: []string{"/email"}, LocatorPaths: []string{"/id"},
				PrimaryPaths: []string{"/id"}, Flags: IndexGlobal | IndexUnique | IndexOrdered, Lifecycle: IndexReady},
		},
		declaration: ReplicatedTableDeclaration{Table: "added_table", CreateTable: "CREATE TABLE added_table (id TEXT PRIMARY KEY, email TEXT, kind TEXT)"},
	}
	if mutate != nil {
		mutate(&input)
	}
	return NewSnapshotWithReplicatedTableMetadata(input.config, input.endpoints, 1, input.indexes, nil,
		[]ReplicatedShardDescriptor{input.descriptor}, input.profiles, []ReplicatedTableDeclaration{input.declaration})
}

func indexedTableAdditionCurrent(t *testing.T, indexes []IndexDescriptor) *Snapshot {
	t.Helper()
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	current, err := NewSnapshotWithReplicatedTableMetadata(config, endpoints, 5, indexes, nil,
		[]ReplicatedShardDescriptor{descriptor}, []ReplicatedTableProfile{profile},
		[]ReplicatedTableDeclaration{{Table: "messages", CreateTable: "CREATE TABLE messages (id TEXT PRIMARY KEY)"}})
	if err != nil {
		t.Fatal(err)
	}
	current, err = current.initialCatalogState()
	if err != nil {
		t.Fatal(err)
	}
	return current
}

func TestReplicatedTableAdditionAcceptsOneDistributionWithItsOwnIndexes(t *testing.T) {
	nonUnique := func(input *indexedTableAdditionInput) { input.indexes[1].Flags &^= IndexUnique }
	baseOnly := func(input *indexedTableAdditionInput) {
		input.config.Placements, input.profiles, input.indexes = input.config.Placements[:1], input.profiles[:1], nil
	}
	localOnly := func(input *indexedTableAdditionInput) {
		input.config.Placements, input.profiles, input.indexes = input.config.Placements[:1], input.profiles[:1], input.indexes[:1]
	}
	for name, mutate := range map[string]func(*indexedTableAdditionInput){
		"base": baseOnly, "local": localOnly, "local-unique-global": nil, "local-nonunique-global": nonUnique,
	} {
		t.Run(name, func(t *testing.T) {
			addition, err := indexedTableAdditionFixture(t, mutate)
			if err != nil {
				t.Fatal(err)
			}
			current := indexedTableAdditionCurrent(t, nil)
			next, err := BuildReplicatedTableAddition(current, addition)
			if err != nil {
				t.Fatal(err)
			}
			if next.Generation() != current.Generation()+1 {
				t.Fatalf("generation=%d", next.Generation())
			}
			for _, placement := range addition.config.Placements {
				got, ok := next.Placement(placement.Table)
				if !ok || got.Distribution != "added" {
					t.Fatalf("relation %q placement=%+v ok=%t", placement.Table, got, ok)
				}
			}
			if got, want := next.Indexes("added_table").Len(), len(addition.indexDescriptors()); got != want {
				t.Fatalf("indexes=%d want %d", got, want)
			}
			if len(addition.indexDescriptors()) == 2 {
				if _, err := next.CompileGlobalIndex("added_table", "by_email"); err != nil {
					t.Fatalf("colocated global index does not compile: %v", err)
				}
			}
			highest := uint64(0)
			for _, index := range addition.indexDescriptors() {
				highest = max(highest, index.IndexID)
			}
			if id, ok := next.NextIndexID(); !ok || id <= highest {
				t.Fatal("index high-water did not advance past the provisioned IDs")
			}
			again, err := BuildReplicatedTableAddition(next, addition)
			if err != nil || again != next {
				t.Fatalf("identical resume=%p want %p err=%v", again, next, err)
			}
		})
	}
}

func TestReplicatedTableAdditionRejectsForeignRelationsAndReusedIndexIDs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*indexedTableAdditionInput)
		current []IndexDescriptor
		reason  string
	}{
		{name: "second-base-table", reason: "is not one global index", mutate: func(input *indexedTableAdditionInput) {
			input.indexes = input.indexes[:1]
		}},
		{name: "two-global-indexes-one-relation", reason: "", mutate: func(input *indexedTableAdditionInput) {
			second := input.indexes[1]
			second.IndexID, second.Name = 1<<32|3, "by_email_again"
			input.indexes = append(input.indexes, second)
		}},
		{name: "reused-index-id", reason: "reused below the lifetime high-water", current: []IndexDescriptor{
			{IndexID: 2 << 32, Incarnation: 1, Table: "messages", Name: "by_other", Paths: []string{"/other"}, Flags: IndexLocal, Lifecycle: IndexReady},
		}},
		{name: "relation-name-taken", reason: "relation name already exists", mutate: func(input *indexedTableAdditionInput) {
			input.config.Placements[1].Table, input.profiles[1].Table, input.indexes[1].Relation = "messages", "messages", "messages"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addition, err := indexedTableAdditionFixture(t, tc.mutate)
			if err != nil {
				// A shape the snapshot grammar already refuses can never be offered.
				if tc.reason != "" {
					t.Fatalf("fixture refused before addition: %v", err)
				}
				return
			}
			_, err = BuildReplicatedTableAddition(indexedTableAdditionCurrent(t, tc.current), addition)
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("err=%v want reason %q", err, tc.reason)
			}
		})
	}
	addition, err := indexedTableAdditionFixture(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	next, err := BuildReplicatedTableAddition(indexedTableAdditionCurrent(t, nil), addition)
	if err != nil {
		t.Fatal(err)
	}
	changed, err := indexedTableAdditionFixture(t, func(input *indexedTableAdditionInput) {
		input.indexes[0].Paths = []string{"/other"}
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BuildReplicatedTableAddition(next, changed); err == nil || !strings.Contains(err.Error(), "index declaration differs on resume") {
		t.Fatalf("changed index on resume err=%v", err)
	}
	moved, err := indexedTableAdditionFixture(t, func(input *indexedTableAdditionInput) {
		input.config.Placements[1].Columns, input.profiles[1].PrimaryKeys = []string{"/key"}, []string{"/key"}
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BuildReplicatedTableAddition(next, moved); err == nil || !strings.Contains(err.Error(), "conflicts with an existing table") {
		t.Fatalf("moved relation placement on resume err=%v", err)
	}
}
