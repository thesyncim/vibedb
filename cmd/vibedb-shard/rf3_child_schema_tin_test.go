package main

import (
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// TestRF3SplitChildSchemaRefreshKeepsTinIndex pins that restart recovery
// rebuilds a full-text local index into the split-child template as
// USING tin. Online DDL adds the index to the retained SQL catalog only, so
// the refresh is the sole place the template learns of it; rendering it as
// an exact index made the template disagree with the retained local index
// digest and the node refused to serve the group after a restart.
func TestRF3SplitChildSchemaRefreshKeepsTinIndex(t *testing.T) {
	options := rf3testfixture.DurableGatewayMemberProfiles()[rf3testfixture.DurableGatewayDataAGroup]
	const tinIndex = `CREATE INDEX by_note ON orders_a (note) USING tin`
	options.SchemaStatements, options.GlobalIndexes = []string{tinIndex}, nil
	options.Root = t.TempDir()
	options.Identity = raftstore.Identity{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
		ShardIncarnation: [16]byte{3}, GroupID: [16]byte{4}, Distribution: "orders", Shard: "source",
		AllocationGeneration: 1, MemberID: 1, StoreID: [16]byte{5}}
	options.Bootstrap = rf3testfixture.InitialBootstrap([]uint64{1, 2, 3})
	options.WAL, options.Key = rf3testfixture.DurableGatewayWALOptions(), raftstore.Key{ID: "child-test-key", Wrapped: []byte("wrapped")}
	options.Key.Material[0] = 9
	prepared, err := rf3testfixture.PrepareMember(options)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	description, err := sqldriver.DescribeReplicatedSchemaCatalog(prepared.SQLPath)
	if err != nil {
		t.Fatal(err)
	}
	// The generation-zero template predates the online index.
	registry, err := refreshRF3SplitChildSchema(rf3ManifestSplitChildRegistry{
		Table: options.Table, CreateTable: options.CreateTable,
	}, description)
	if err != nil {
		t.Fatalf("refresh child schema with a tin index: %v", err)
	}
	want := `CREATE INDEX "by_note" ON "orders_a" ("note") USING tin`
	if !slices.Contains(registry.SchemaStatements, want) {
		t.Fatalf("refreshed statements = %q, want %q", registry.SchemaStatements, want)
	}
	if !rf3SplitChildSchemaMatchesRetained(registry, prepared.Base) {
		t.Fatal("refreshed tin template does not match the retained identity")
	}
}
