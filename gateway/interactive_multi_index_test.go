package gateway

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

type multiIndexSpec struct {
	name, path string
	unique     bool
	relation   replication.RelationID
}

// multiIndexSnapshot places table accounts on one data group and one global
// index per spec, each in its own distribution and group.
func multiIndexSnapshot(t *testing.T, specs []multiIndexSpec) *Snapshot {
	t.Helper()
	config, endpoints, baseDesc, _ := testReplicatedTableInput(t)
	manifest := func(name string, shard string, version, epoch uint64, leaders ...distribution.EndpointID) *distribution.Manifest {
		m, err := distribution.NewManifest(distribution.DistributionName(name), distribution.RoutingVersion(version), []distribution.Shard{{
			ID: distribution.ShardID(shard), AllocationGeneration: 1, Epoch: distribution.OwnershipEpoch(epoch), Leaders: leaders,
			Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	config.Distributions = []distribution.DistributionSpec{{Name: "data", Arity: 1, MapperVersion: distribution.NativeMapperVersion}}
	config.Manifests = []*distribution.Manifest{manifest("data", "all", 3, 7, "peer-a", "peer-b", "peer-c")}
	config.Placements = []distribution.TablePlacement{{Table: "accounts", Distribution: "data", Columns: []string{"/id"}}}
	dataDesc := baseDesc
	dataDesc.Distribution, dataDesc.Shard, dataDesc.AllocationGeneration = "data", "all", 1
	descriptors := []ReplicatedShardDescriptor{dataDesc}
	profiles := []ReplicatedTableProfile{{Table: "accounts", Relation: 1, PrimaryKey: "/id", SchemaGeneration: 8,
		LogicalSchemaDigest: replication.Digest{10}, MaxKeyBytes: 256, MaxDocumentBytes: 4 << 20}}
	var indexes []IndexDescriptor
	for ordinal, spec := range specs {
		dist := fmt.Sprintf("ix%d", ordinal+1)
		relationTable := "accounts_" + strings.TrimPrefix(spec.path, "/")
		var leaders []distribution.EndpointID
		for i, letter := range []string{"a", "b", "c"} {
			base := 16100 + 1000*ordinal
			for _, kind := range []string{"", "native-", "control-"} {
				endpoints[distribution.EndpointID(dist+"-"+kind+letter)] = fmt.Sprintf("127.0.0.1:%d", base+i+map[string]int{"": 0, "native-": 100, "control-": 200}[kind])
			}
			leaders = append(leaders, distribution.EndpointID(dist+"-"+letter))
		}
		config.Distributions = append(config.Distributions, distribution.DistributionSpec{
			Name: distribution.DistributionName(dist), Arity: 1, MapperVersion: distribution.NativeMapperVersion})
		config.Manifests = append(config.Manifests, manifest(dist, dist+"-all", 1, 1, leaders...))
		config.Placements = append(config.Placements, distribution.TablePlacement{
			Table: relationTable, Distribution: distribution.DistributionName(dist), Columns: []string{spec.path}})
		d := baseDesc
		d.Replicas = append([]ReplicatedReplicaDescriptor(nil), baseDesc.Replicas...)
		d.Distribution, d.Shard, d.AllocationGeneration = distribution.DistributionName(dist), distribution.ShardID(dist+"-all"), 1
		d.Command.RoutingVersion, d.Command.OwnershipEpoch = 1, 1
		d.Group.GroupID[0], d.Group.ShardIncarnation[0] = byte(3+ordinal), byte(3+ordinal)
		for i, letter := range []string{"a", "b", "c"} {
			d.Replicas[i].Endpoint = distribution.EndpointID(dist + "-" + letter)
			d.Replicas[i].NativeEndpoint = distribution.EndpointID(dist + "-native-" + letter)
			d.Replicas[i].ControlEndpoint = distribution.EndpointID(dist + "-control-" + letter)
			d.Replicas[i].StoreID[0] += byte(40 * (ordinal + 1))
		}
		descriptors = append(descriptors, d)
		profiles = append(profiles, ReplicatedTableProfile{Table: relationTable, Relation: spec.relation,
			PrimaryKey: spec.path, SchemaGeneration: 8, LogicalSchemaDigest: replication.Digest{10},
			MaxKeyBytes: 256, MaxDocumentBytes: 4 << 20})
		flags := IndexGlobal | IndexOrdered
		if spec.unique {
			flags |= IndexUnique
		}
		indexes = append(indexes, IndexDescriptor{IndexID: uint64(19 + ordinal), Incarnation: 1, Table: "accounts",
			Name: spec.name, Relation: relationTable, Paths: []string{spec.path},
			LocatorPaths: []string{"/id"}, PrimaryPath: "/id", Flags: flags, Lifecycle: IndexReady})
	}
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(config, endpoints, 7, indexes, nil, descriptors, profiles,
		[]ReplicatedTableDeclaration{{Table: "accounts",
			CreateTable: `CREATE TABLE accounts (id TEXT PRIMARY KEY, tier TEXT, active BOOLEAN, email TEXT, n INTEGER)`}})
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

// expectedIndexMutations routes each document through each index on its own
// workspace: the entries an exact lowering must write.
func expectedIndexMutations(t *testing.T, snapshot *Snapshot, specs []multiIndexSpec, docs []string) map[string]bool {
	t.Helper()
	want := map[string]bool{}
	for _, doc := range docs {
		for _, spec := range specs {
			program, err := snapshot.compileGlobalIndex("accounts", spec.name, false)
			if err != nil {
				t.Fatal(err)
			}
			var workspace GlobalIndexWorkspace
			route, err := program.RouteDocument([]byte(doc), &workspace)
			if err != nil {
				t.Fatal(err)
			}
			want[fmt.Sprintf("%d|%x|%x", spec.relation, route.EntryKey, route.LocatorValue)] = true
		}
	}
	return want
}

func loweredIndexMutations(t *testing.T, targets []ReplicatedTransactionTarget) map[string]bool {
	t.Helper()
	got := map[string]bool{}
	for _, target := range targets {
		for _, batch := range target.Batches {
			if batch.Relation == 1 {
				continue
			}
			for _, mutation := range batch.Mutations {
				if mutation.Kind == replication.MutationDeleteDigestEqual {
					continue
				}
				got[fmt.Sprintf("%d|%x|%x", batch.Relation, mutation.Key, mutation.Value)] = true
			}
		}
	}
	return got
}

func putEntries(t *testing.T, docs []string, preimages []string) []distributedtxn.CommitEntry {
	t.Helper()
	entries := make([]distributedtxn.CommitEntry, len(docs))
	for i, doc := range docs {
		key, err := interactiveScalarKey("accounts", distribution.NewString(fmt.Sprintf("row-%d", i+1)))
		if err != nil {
			t.Fatal(err)
		}
		entries[i] = distributedtxn.CommitEntry{Key: key, Op: distributedtxn.WriteOpPut, Value: []byte(doc)}
		if preimages != nil {
			entries[i].Preimage = distributedtxn.Preimage{Found: true, Value: []byte(preimages[i])}
		}
	}
	return entries
}

// Lowering a block on a table with two or three global indexes writes, for
// every index, exactly the entries that index routes on its own: one
// index's routing never overwrites another's entry key or locator.
func TestInteractiveLoweringWithSeveralGlobalIndexes(t *testing.T) {
	for _, specs := range [][]multiIndexSpec{
		{{"by_email", "/email", true, 4}, {"by_tier", "/tier", false, 5}},
		{{"by_email", "/email", true, 4}, {"by_tier", "/tier", false, 5}, {"by_n", "/n", true, 6}},
	} {
		t.Run(fmt.Sprintf("%dIndexes", len(specs)), func(t *testing.T) {
			snapshot := multiIndexSnapshot(t, specs)
			profile := DefaultProfiles()[ClassBatch]
			// Distinct unique values, one shared non-unique value, and keys
			// of different lengths, so a stale or overwritten entry shows.
			docs := []string{
				`{"id":"row-1","tier":"gold","email":"a-much-longer-email-address@example.com","n":1}`,
				`{"id":"row-2","tier":"gold","email":"e@x","n":22}`,
				`{"id":"row-3","tier":"platinum-tier-value-long","email":"third@example.com","n":333}`,
			}
			targets, err := lowerInteractiveCommit(snapshot, putEntries(t, docs, nil), profile)
			if err != nil {
				t.Fatalf("insert of three rows: %v", err)
			}
			if want, got := expectedIndexMutations(t, snapshot, specs, docs), loweredIndexMutations(t, targets); !sameSet(want, got) {
				t.Fatalf("index mutations\n got %v\nwant %v", got, want)
			}

			// One update that moves two indexed values of each row.
			moved := []string{
				`{"id":"row-1","tier":"silver","email":"moved-one@example.com","n":7}`,
				`{"id":"row-2","tier":"bronze","email":"moved-two@x","n":8}`,
				`{"id":"row-3","tier":"platinum-tier-value-long","email":"third@example.com","n":333}`,
			}
			targets, err = lowerInteractiveCommit(snapshot, putEntries(t, moved, docs), profile)
			if err != nil {
				t.Fatalf("update moving indexed values: %v", err)
			}
			if want, got := expectedIndexMutations(t, snapshot, specs, moved[:2]), loweredIndexMutations(t, targets); !sameSet(want, got) {
				t.Fatalf("index mutations of the update\n got %v\nwant %v", got, want)
			}

			// The tracker agrees: it accepts the same block.
			var tracker interactiveLimitTracker
			tracker.reset(snapshot, new(interactiveRouteCache))
			for _, entry := range putEntries(t, moved, docs) {
				if err := tracker.update(entry.Key, entry, true); err != nil {
					t.Fatal(err)
				}
			}
			if !tracker.fits(profile) {
				t.Fatal("the tracker refused a block the exact lowering accepts")
			}

			// Two rows claiming one unique entry are refused; sharing a
			// non-unique value is not.
			dup := []string{
				`{"id":"row-1","tier":"gold","email":"same@x","n":1}`,
				`{"id":"row-2","tier":"gold","email":"same@x","n":2}`,
			}
			if _, err := lowerInteractiveCommit(snapshot, putEntries(t, dup, nil), profile); !errors.Is(err, driver.ErrUniqueConstraint) {
				t.Fatalf("two rows with one unique email: err=%v", err)
			}
		})
	}
}

// An index entry over the index relation's key bound is refused at the
// statement by the tracker, as COMMIT would refuse it.
func TestInteractiveTrackerRefusesAnOversizedIndexEntry(t *testing.T) {
	specs := []multiIndexSpec{{"by_email", "/email", true, 4}, {"by_tier", "/tier", false, 5}}
	snapshot := multiIndexSnapshot(t, specs)
	doc := fmt.Sprintf(`{"id":"row-1","tier":"t","email":%q,"n":1}`, strings.Repeat("e", 300)+"@x")
	entry := putEntries(t, []string{doc}, nil)[0]
	var tracker interactiveLimitTracker
	tracker.reset(snapshot, new(interactiveRouteCache))
	trackerErr := tracker.update(entry.Key, entry, true)
	_, exactErr := lowerInteractiveCommit(snapshot, []distributedtxn.CommitEntry{entry}, DefaultProfiles()[ClassBatch])
	if !interactiveSizeError(trackerErr) || !interactiveSizeError(exactErr) {
		t.Fatalf("tracker err=%v exact err=%v, want both size refusals", trackerErr, exactErr)
	}
}

func sameSet(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for key := range a {
		if !b[key] {
			return false
		}
	}
	return true
}
