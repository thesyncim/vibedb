package gatewayruntime

import (
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

// The provisioning bundle `vibedb cluster dev --table-schema` writes for an
// indexed table has this exact shape: one distribution holding the base
// table plus each global index's hidden relation placed by its one index
// path, Ready descriptors, a split source carrying local_indexes, and the
// nested descendant opt-in. The source must survive the canonical persisted
// grammar, register against its fragment, and yield a split plan whose child
// SQL reproduces the full bundle.
func TestGatewayHotSplitDevIndexedSourceRegistersAndPlans(t *testing.T) {
	initial, source, profile, work := gatewayHotSplitFactoryFixture(t)
	entry := gatewaySplitSourceFixture(t, source, profile)
	const relationTable = "messages__by_email"
	locals := []store.IndexDefinition{{Name: "by_kind", Paths: []string{"/kind"}}}
	globals := []clusterdriver.ReplicatedGlobalIndexRelation{{Relation: 2, Table: relationTable, IndexID: 3<<32 | 2, Incarnation: 1,
		LocatorCount: 1, Unique: true, KeyEncoding: clusterdriver.ReplicatedRelationKeyCanonicalTuple, KeyArity: 1,
		TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
		BucketBits: distribution.DefaultVirtualBucketBits}}
	statements := []string{"CREATE INDEX by_kind ON messages (kind)", "CREATE TABLE " + relationTable + " (PRIMARY KEY (key))"}
	const createTable = "CREATE TABLE messages (id TEXT PRIMARY KEY, email TEXT NOT NULL, kind TEXT NOT NULL)"
	options := rf3testfixture.MemberOptions{Root: t.TempDir(), Table: profile.Table, CreateTable: createTable,
		SchemaStatements: statements, GlobalIndexes: globals,
		Identity: raftstore.Identity{ClusterID: source.Group.ClusterID, ClusterIncarnation: source.Group.ClusterIncarnation,
			ShardIncarnation: source.Group.ShardIncarnation, GroupID: source.Group.GroupID, Distribution: string(source.Distribution),
			Shard: string(source.Shard), AllocationGeneration: uint64(source.AllocationGeneration), MemberID: source.Replicas[0].Member, StoreID: source.Replicas[0].StoreID},
		Authority: entry.SQL.Binding.Authority, Bootstrap: rf3testfixture.InitialBootstrap([]uint64{1, 2, 3}),
		WAL: rf3testfixture.DurableGatewayWALOptions(), Key: raftstore.Key{ID: "dev-indexed-key", Wrapped: []byte("wrapped")},
		Apply: clusterdriver.ReplicatedApplyOptions{MaxSessions: entry.Template.MaxSessions, RetryWindow: entry.Template.RetryWindow,
			TxnLimits: entry.Template.TxnLimits, Placement: clusterdriver.ReplicatedPlacementProfile{Format: entry.Template.Format,
				ShardKeys: []string{"/id"}, TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
				Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}}}}
	options.Bootstrap.TopologyRecoveryEpoch = source.Group.TopologyRecoveryEpoch
	options.Key.Material[0] = 7
	prepared, err := rf3testfixture.PrepareMember(options)
	if errors.Is(err, storeio.ErrStrictAllocationUnsupported) || errors.Is(err, raftstore.ErrPlatformUnsupported) {
		t.Skipf("RF3 strict durable allocation unsupported: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	entry.SQL = prepared.Base.Clone()
	entry.LocalIndexes, entry.NestedDescendants = locals, true
	entry.RelationManifestDigest, err = clusterdriver.ReplicatedSchemaManifest(entry.SQL, entry.Placement, locals)
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatal(err)
	}
	entry.Template.MaxBatchDocuments, entry.Template.MaxBatchBytes = entry.SQL.UserLimits.MaxBatchDocuments, entry.SQL.UserLimits.MaxBatchBytes
	logical, err := clusterdriver.ReplicatedRelationManifestDigest(entry.SQL)
	if err != nil {
		t.Fatal(err)
	}
	source.Command.RelationManifestDigest = entry.RelationManifestDigest
	source.LogicalSchemaDigest, profile.LogicalSchemaDigest = replication.Digest(logical), replication.Digest(logical)
	profile.MaxKeyBytes, profile.MaxDocumentBytes = uint16(entry.SQL.UserLimits.MaxKeyBytes), uint32(entry.SQL.UserLimits.MaxDocumentBytes)
	relation := entry.SQL.Relations[1]
	spec, _ := initial.Spec(source.Distribution)
	placement, _ := initial.Placement(profile.Table)
	route, _ := initial.Manifest(source.Distribution)
	config := distribution.ClusterConfig{Distributions: []distribution.DistributionSpec{spec}, Manifests: []*distribution.Manifest{route},
		Placements: []distribution.TablePlacement{placement, {Table: relationTable, Distribution: source.Distribution, Columns: []string{"/email"}}}}
	profiles := []gateway.ReplicatedTableProfile{profile, {Table: relationTable, Relation: 2, PrimaryKeys: []string{"/email"},
		SchemaGeneration: profile.SchemaGeneration, LogicalSchemaDigest: profile.LogicalSchemaDigest,
		MaxKeyBytes: uint16(relation.Limits.MaxKeyBytes), MaxDocumentBytes: uint32(relation.Limits.MaxDocumentBytes)}}
	indexes := []gateway.IndexDescriptor{
		{IndexID: 3<<32 | 1, Incarnation: 1, Table: profile.Table, Name: "by_kind", Paths: []string{"/kind"},
			Flags: gateway.IndexLocal, Lifecycle: gateway.IndexReady},
		{IndexID: 3<<32 | 2, Incarnation: 1, Table: profile.Table, Name: "by_email", Relation: relationTable,
			Paths: []string{"/email"}, LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"},
			Flags: gateway.IndexGlobal | gateway.IndexUnique | gateway.IndexOrdered, Lifecycle: gateway.IndexReady},
	}
	addresses := make(map[distribution.EndpointID]string)
	for _, replica := range source.Replicas {
		for _, endpoint := range []distribution.EndpointID{replica.Endpoint, replica.NativeEndpoint, replica.ControlEndpoint} {
			if addresses[endpoint], err = initial.Address(endpoint); err != nil {
				t.Fatal(err)
			}
		}
	}
	catalog, err := gateway.NewSnapshotWithReplicatedTableMetadata(config, addresses, initial.Generation(), indexes, nil,
		[]gateway.ReplicatedShardDescriptor{source}, profiles)
	if err != nil {
		t.Fatal(err)
	}

	encoded := persistedGatewaySplitSource{ClusterID: entry.Group.ClusterID, ClusterIncarnation: entry.Group.ClusterIncarnation,
		TopologyRecoveryEpoch: entry.Group.TopologyRecoveryEpoch, ShardIncarnation: entry.Group.ShardIncarnation, GroupID: entry.Group.GroupID,
		SchemaGeneration: entry.SchemaGeneration, RelationManifestDigest: entry.RelationManifestDigest, Table: entry.Table, SQL: entry.SQL,
		Placement: persistGatewaySplitPlacement(entry.Placement), Template: entry.Template,
		LocalIndexes:    []persistedGatewaySplitIndex{{Name: "by_kind", Paths: []string{"/kind"}}},
		DescendantRoots: gatewaySplitDescendantRootsNested}
	for _, replica := range entry.Replicas {
		encoded.Replicas = append(encoded.Replicas, persistedGatewaySplitReplica{Node: hex.EncodeToString(replica.Node[:]), ChildRoot: replica.Root})
	}
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := openGatewayProvisionedSplitSource(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !opened.NestedDescendants || len(opened.LocalIndexes) != 1 || opened.SQL.RelationCount != 2 {
		t.Fatalf("persisted source lost its index or descendant grammar: %+v", opened)
	}
	manifest := gatewayReplicaControlManifest{}
	for i, replica := range source.Replicas {
		manifest.Shards = append(manifest.Shards, gateway.ReplicatedEndpoint{Node: replica.Node,
			ControlAddress: "127.0.0.1:" + strconv.Itoa(21+i)})
		manifest.SplitSnapshots = append(manifest.SplitSnapshots, "127.0.0.1:"+strconv.Itoa(9301+i))
	}
	factory, err := newGatewayHotSplitFactory(manifest, catalog, gatewayProvisionedSplitSource{Fragment: catalog, Source: opened})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := factory.BuildHotSplitPlan(t.Context(), catalog, [32]byte{0x51}, work)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := splitcontroller.AppendPlanIntent(nil, catalog, plan)
	if err != nil {
		t.Fatal(err)
	}
	if reopened, err := splitcontroller.OpenPlanIntent(intent, catalog); err != nil || reopened.OperationID() != plan.OperationID() {
		t.Fatalf("plan intent reopen: %v", err)
	}
	children := 0
	for child := uint8(0); child < 8; child++ {
		target, ok := plan.Target(child)
		if !ok {
			continue
		}
		children++
		for _, replica := range target.Replicas {
			if replica.SQL.RelationCount != 2 || !slices.EqualFunc(replica.SQL.Relations[1:], entry.SQL.Relations[1:],
				func(a, b clusterdriver.ReplicatedShardRelationIdentity) bool {
					return a.Kind == b.Kind && a.Table == b.Table && a.IndexID == b.IndexID && a.Unique == b.Unique
				}) {
				t.Fatal("split child lost its global relation")
			}
			if err := clusterdriver.ValidateReplicatedChildSchema(replica.SQL, createTable, statements, globals); err != nil {
				t.Fatalf("split child schema: %v", err)
			}
		}
	}
	if children == 0 {
		t.Fatal("plan has no prepared child target")
	}
	// A source whose local-index list disagrees with its sealed digest is
	// refused before it can authorize any split.
	encoded.LocalIndexes = nil
	if raw, err = vibejson.Marshal(&encoded); err != nil {
		t.Fatal(err)
	}
	if _, err := openGatewayProvisionedSplitSource(raw); err == nil {
		t.Fatal("source without its local index proof accepted")
	}
}
