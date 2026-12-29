//go:build !norepl

package main

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/pkg/storeio"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const devIndexedTestSchema = `-- creation-time indexes
CREATE TABLE dev_indexed (id TEXT PRIMARY KEY, email TEXT NOT NULL, team TEXT NOT NULL, kind TEXT NOT NULL);
CREATE INDEX by_kind ON dev_indexed (kind);
CREATE UNIQUE INDEX by_email ON dev_indexed (email);
CREATE INDEX by_team ON dev_indexed (team);
`

func TestDevTableSchemaGrammarDerivesLocalAndGlobalIndexes(t *testing.T) {
	table, err := declareDevTableSchema(devIndexedTestSchema, []string{"by_team"})
	if err != nil {
		t.Fatal(err)
	}
	if table.Table != "dev_indexed" || !slices.Equal(table.PrimaryKeys, []string{"/id"}) ||
		table.CreateTable != "CREATE TABLE dev_indexed (id TEXT PRIMARY KEY, email TEXT NOT NULL, team TEXT NOT NULL, kind TEXT NOT NULL)" ||
		len(table.Indexes) != 3 || !slices.Equal(table.GlobalIndexes, []string{"by_team"}) {
		t.Fatalf("declaration=%+v", table)
	}
	table.PlacementOrdinal = 4
	schema, err := devTableSchemaOf(table)
	if err != nil {
		t.Fatal(err)
	}
	wantStatements := []string{"CREATE INDEX by_kind ON dev_indexed (kind)",
		"CREATE TABLE dev_indexed__by_email (PRIMARY KEY (key))", "CREATE TABLE dev_indexed__by_team (PRIMARY KEY (key))"}
	if !slices.Equal(schema.statements, wantStatements) {
		t.Fatalf("statements=%q", schema.statements)
	}
	relations := schema.globalRelations(len(table.PrimaryKeys))
	if len(relations) != 2 || relations[0].Relation != 2 || relations[0].Table != "dev_indexed__by_email" || !relations[0].Unique ||
		relations[0].IndexID != devTableIndexID(4, 1) || relations[1].Relation != 3 || relations[1].Unique ||
		relations[1].IndexID != devTableIndexID(4, 2) || relations[1].BucketBits != distribution.DefaultVirtualBucketBits {
		t.Fatalf("relations=%+v", relations)
	}
	descriptors := schema.indexDescriptors(table)
	if len(descriptors) != 3 || descriptors[0].Flags != gateway.IndexLocal || descriptors[0].IndexID != devTableIndexID(4, 0) ||
		descriptors[1].Flags != gateway.IndexGlobal|gateway.IndexOrdered|gateway.IndexUnique || descriptors[1].Relation != "dev_indexed__by_email" ||
		descriptors[2].Flags != gateway.IndexGlobal|gateway.IndexOrdered || !slices.Equal(descriptors[2].LocatorPaths, []string{"/id"}) {
		t.Fatalf("descriptors=%+v", descriptors)
	}
	for _, descriptor := range descriptors {
		if descriptor.Lifecycle != gateway.IndexReady {
			t.Fatalf("creation-time descriptor is not ready: %+v", descriptor)
		}
	}
	// Flag order cannot change a declaration; a missing flag on restart is
	// another declaration.
	again, err := declareDevTableSchema(devIndexedTestSchema, []string{"by_team"})
	if err != nil || !sameDevTableDeclaration(table, again) {
		t.Fatalf("redeclaration differs: %v", err)
	}
	unselected, err := declareDevTableSchema(devIndexedTestSchema, nil)
	if err != nil || sameDevTableDeclaration(table, unselected) {
		t.Fatalf("dropping --global-index must change the declaration: %v", err)
	}
	// Later placement ordinals stay above every earlier table's IDs and the
	// 2^31 online allocations that may follow them.
	if devTableIndexID(5, 0) <= devTableIndexID(4, 0)+1<<31 {
		t.Fatal("index ID blocks overlap")
	}
	plain, err := declareDevTableSchema("CREATE TABLE plain (id TEXT PRIMARY KEY)", nil)
	if err != nil || plain.CreateTable != "CREATE TABLE plain (id TEXT PRIMARY KEY)" || len(plain.Indexes) != 0 {
		t.Fatalf("PK-only declaration=%+v err=%v", plain, err)
	}
}

func TestDevTableSchemaGrammarRefusesPreciseShapes(t *testing.T) {
	base := "CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT);"
	for _, tc := range []struct {
		source  string
		globals []string
		reason  string
	}{
		{base + "DELETE FROM t", nil, "only CREATE [UNIQUE] INDEX may follow"},
		{base + "CREATE TABLE u (id TEXT PRIMARY KEY)", nil, "only CREATE [UNIQUE] INDEX may follow"},
		{base + "CREATE INDEX ON t (a)", nil, "explicit lowercase name"},
		{base + "CREATE INDEX IF NOT EXISTS i ON t (a)", nil, "explicit lowercase name"},
		{base + "CREATE INDEX i ON other (a)", nil, `names table "other"`},
		{base + "CREATE INDEX i ON t (a); CREATE INDEX i ON t (b)", nil, "declared twice"},
		{base + "CREATE INDEX i ON t USING tin (a)", nil, `access method "tin"`},
		{base + "CREATE UNIQUE INDEX i ON t (id)", nil, "repeats the primary key"},
		{base + "CREATE INDEX i ON t (a)", []string{"j"}, `--global-index "j" names no index`},
		{base + "CREATE UNIQUE INDEX i ON t (a)", []string{"i"}, "UNIQUE and therefore already global"},
		{base + "CREATE INDEX i ON t (a)", []string{"i", "i"}, "repeated"},
		{base + "CREATE UNIQUE INDEX " + strings.Repeat("x", 61) + " ON t (a)", nil, "63-byte table name bound"},
		{base + ";", nil, "empty statement"},
	} {
		if _, err := declareDevTableSchema(tc.source, tc.globals); err == nil || !errors.Is(err, errDevCluster) || !strings.Contains(err.Error(), tc.reason) {
			t.Fatalf("%q globals=%q err=%v want %q", tc.source, tc.globals, err, tc.reason)
		}
	}
	// The live /create-table grammar stays PK-only: no index statement can
	// ride along, whether as a second statement or by itself.
	for _, source := range []string{
		"CREATE TABLE t (id TEXT PRIMARY KEY); CREATE INDEX i ON t (a)",
		"CREATE TABLE t (id TEXT PRIMARY KEY); CREATE UNIQUE INDEX i ON t (a)",
		"CREATE UNIQUE INDEX i ON t (a)",
	} {
		if _, _, err := parseDevTableDDL(source); err == nil {
			t.Fatalf("live DDL accepted %q", source)
		}
	}
}

// Every declaration provisioned through --table-schema or the live
// /create-table grammar passes the cluster DDL validator's provisioning
// profile: what online DDL refuses because no cluster write enforces it is
// refused here by the same name, and only the provisioning-only UNIQUE index
// (a unique global relation every write checks) is accepted beyond it.
func TestDevTableSchemaRefusesWhatTheClusterDoesNotEnforce(t *testing.T) {
	// Cluster tables accept literal/expression DEFAULT and CHECK constraints,
	// enforcing defaults on gateway inserts and CHECK predicates on replicated apply.
	for _, accepted := range []string{
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT DEFAULT 'x')",
		"CREATE TABLE t (id TEXT PRIMARY KEY, a INTEGER DEFAULT nextval('s'))",
		"CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER CHECK (n > 0))",
		"CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER DEFAULT 10, CHECK (n > 0))",
		"CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER, g INTEGER GENERATED ALWAYS AS (n * 2) STORED)",
		"CREATE TABLE t (id SERIAL PRIMARY KEY, v TEXT)",
		"CREATE TABLE t (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v TEXT)",
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT REFERENCES other (id) ON DELETE CASCADE)",
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT UNIQUE)",
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, UNIQUE (a))",
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, UNIQUE (a, b))",
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, c TEXT, UNIQUE (a, b, c))",
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, FOREIGN KEY (a, b) REFERENCES other (x, y) ON DELETE CASCADE)",
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT, b TEXT, FOREIGN KEY (a, b) REFERENCES other (x, y) ON DELETE SET DEFAULT)",
		"CREATE TABLE t (a TEXT, b TEXT, PRIMARY KEY (a, b))",
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT) USING columnar",
	} {
		if _, err := declareDevTableSchema(accepted, nil); err != nil {
			t.Fatalf("expected %q to be accepted, got %v", accepted, err)
		}
		if _, _, err := parseDevTableDDL(accepted); err != nil {
			t.Fatalf("live /create-table %q err=%v", accepted, err)
		}
	}
	for _, tc := range []struct {
		source string
		reason string
	}{
		{"CREATE TABLE t (id TEXT PRIMARY KEY, a INTEGER DEFAULT currval('s'))", "sequence-backed column DEFAULT"},
		{"CREATE TABLE t (a TEXT, b BOOLEAN, PRIMARY KEY (a, b))", "must be a string or numeric type"},
		{"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT) USING hash", "CREATE TABLE ... USING hash is not supported"},
		{"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT); CREATE UNIQUE INDEX i ON t (a) WHERE a IS NOT NULL", "no access method, WHERE, or INCLUDE"},
	} {
		_, err := declareDevTableSchema(tc.source, nil)
		var unsupported *sqlast.FeatureNotSupportedError
		if err == nil || !errors.Is(err, errDevCluster) || !errors.As(err, &unsupported) || !strings.Contains(err.Error(), tc.reason) {
			t.Fatalf("%q err=%v want a named refusal %q", tc.source, err, tc.reason)
		}
		if !strings.Contains(tc.source, "INDEX") {
			if _, _, err := parseDevTableDDL(tc.source); err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("live /create-table %q err=%v want %q", tc.source, err, tc.reason)
			}
		}
	}
	// The shard preparer, which every provisioning path (dev, serve manifests,
	// the operator) reaches, requires UNIQUE to be lowered into global index
	// relations rather than passed raw to a shard's local CREATE TABLE.
	err := clusterdriver.ValidateReplicatedChildSchemaDefinition("t", []string{"/id"},
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT UNIQUE)", nil, nil)
	if err == nil || !errors.Is(err, sqldriver.ErrReplicatedShardStoreProfile) || !strings.Contains(err.Error(), "global index relation") {
		t.Fatalf("preparer accepted an unlowered inline UNIQUE constraint: %v", err)
	}
	if err := clusterdriver.ValidateReplicatedChildSchemaDefinition("t", []string{"/id"},
		"CREATE TABLE t (id TEXT PRIMARY KEY, a TEXT DEFAULT 'x', n INTEGER CHECK (n > 0))", nil, nil); err != nil {
		t.Fatalf("preparer refused enforced DEFAULT/CHECK: %v", err)
	}
	// Both online DDL and provisioning accept 1..4-column exact scalar CREATE
	// UNIQUE INDEX and refuse >4 columns or partial/INCLUDE/method unique indexes.
	for _, ddl := range []string{
		"CREATE UNIQUE INDEX i ON t (a)",
		"CREATE UNIQUE INDEX i ON t (a, b)",
		"CREATE UNIQUE INDEX i ON t (a, b, c, d)",
	} {
		unique, err := sqlast.ParseStatement(ddl)
		if err != nil {
			t.Fatal(err)
		}
		if err := gateway.ValidateClusterDDL(ddl, unique); err != nil {
			t.Fatalf("online DDL refused %q: %v", ddl, err)
		}
		if err := sqldriver.ValidateClusterSchemaStatement(ddl, unique, sqldriver.ClusterSchemaProvisioning); err != nil {
			t.Fatalf("provisioning refused %q: %v", ddl, err)
		}
	}
	fiveColUnique := &sqlast.Statement{
		Kind: sqlast.KindCreateIndex,
		CreateIndex: &sqlast.CreateIndexStmt{
			Name:   "i",
			Table:  "t",
			Unique: true,
			Paths: []*sqlast.PathExpr{
				{Segments: []sqlast.Segment{{Key: "a"}}},
				{Segments: []sqlast.Segment{{Key: "b"}}},
				{Segments: []sqlast.Segment{{Key: "c"}}},
				{Segments: []sqlast.Segment{{Key: "d"}}},
				{Segments: []sqlast.Segment{{Key: "e"}}},
			},
		},
	}
	if err := gateway.ValidateClusterDDL("CREATE UNIQUE INDEX i ON t (a, b, c, d, e)", fiveColUnique); err == nil {
		t.Fatal("online DDL accepted 5-column CREATE UNIQUE INDEX")
	}
}

func TestDevTableSchemaInlineUniqueLowersToGlobalUniqueIndex(t *testing.T) {
	source := `CREATE TABLE accounts (id TEXT PRIMARY KEY, email TEXT UNIQUE, handle TEXT, UNIQUE (handle))`
	table, err := declareDevTableSchema(source, nil)
	if err != nil {
		t.Fatalf("declareDevTableSchema: %v", err)
	}
	if len(table.Indexes) != 2 {
		t.Fatalf("expected 2 synthesized unique indexes, got %q", table.Indexes)
	}
	// Re-declaring the lowered declaration must be strictly idempotent.
	again, err := declareDevTable(table.CreateTable, table.Indexes, table.GlobalIndexes)
	if err != nil || !sameDevTableDeclaration(table, again) {
		t.Fatalf("redeclaration not idempotent: err=%v first=%+v second=%+v", err, table, again)
	}
	table.PlacementOrdinal = 7
	schema, err := devTableSchemaOf(table)
	if err != nil {
		t.Fatalf("devTableSchemaOf: %v", err)
	}
	if len(schema.globals) != 2 || !schema.globals[0].Unique || !schema.globals[1].Unique {
		t.Fatalf("expected 2 unique global relations, got %+v", schema.globals)
	}
	descriptors := schema.indexDescriptors(table)
	if len(descriptors) != 2 ||
		descriptors[0].Flags != gateway.IndexGlobal|gateway.IndexOrdered|gateway.IndexUnique ||
		descriptors[1].Flags != gateway.IndexGlobal|gateway.IndexOrdered|gateway.IndexUnique {
		t.Fatalf("descriptors = %+v", descriptors)
	}
	// Explicit CREATE UNIQUE INDEX on the same column must not duplicate.
	dedup, err := declareDevTableSchema(
		`CREATE TABLE accounts (id TEXT PRIMARY KEY, email TEXT UNIQUE); CREATE UNIQUE INDEX by_email ON accounts (email);`,
		nil,
	)
	if err != nil {
		t.Fatalf("dedup declareDevTableSchema: %v", err)
	}
	if len(dedup.Indexes) != 1 {
		t.Fatalf("expected deduplicated 1 index, got %q", dedup.Indexes)
	}
}

func TestDevTableSchemaMultiColumnUniqueLoweringAndProofs(t *testing.T) {
	source := `CREATE TABLE accounts (
		id TEXT PRIMARY KEY,
		tenant_id TEXT NOT NULL,
		email TEXT NOT NULL,
		a TEXT,
		b TEXT,
		c TEXT,
		UNIQUE (tenant_id, email),
		UNIQUE (a, b, c)
	)`
	table, err := declareDevTableSchema(source, nil)
	if err != nil {
		t.Fatalf("declareDevTableSchema: %v", err)
	}
	if len(table.Indexes) != 2 {
		t.Fatalf("expected 2 synthesized multi-column unique indexes, got %q", table.Indexes)
	}
	// Re-declaring the lowered declaration must be strictly idempotent.
	again, err := declareDevTable(table.CreateTable, table.Indexes, table.GlobalIndexes)
	if err != nil || !sameDevTableDeclaration(table, again) {
		t.Fatalf("redeclaration not idempotent: err=%v first=%+v second=%+v", err, table, again)
	}
	table.PlacementOrdinal = 9
	schema, err := devTableSchemaOf(table)
	if err != nil {
		t.Fatalf("devTableSchemaOf: %v", err)
	}
	if len(schema.globals) != 2 ||
		!slices.Equal(schema.globals[0].Paths, []string{"/tenant_id", "/email"}) ||
		!slices.Equal(schema.globals[1].Paths, []string{"/a", "/b", "/c"}) {
		t.Fatalf("globals = %+v", schema.globals)
	}
	relations := schema.globalRelations(len(table.PrimaryKeys))
	if len(relations) != 2 || relations[0].KeyArity != 2 || relations[1].KeyArity != 3 {
		t.Fatalf("relations = %+v, want KeyArity 2 and 3", relations)
	}
	descriptors := schema.indexDescriptors(table)
	if len(descriptors) != 2 ||
		!slices.Equal(descriptors[0].Paths, []string{"/tenant_id", "/email"}) ||
		!slices.Equal(descriptors[1].Paths, []string{"/a", "/b", "/c"}) {
		t.Fatalf("descriptors = %+v", descriptors)
	}

	// Explicit multi-column CREATE UNIQUE INDEX deduplicates against UNIQUE (tenant_id, email).
	dedup, err := declareDevTableSchema(
		`CREATE TABLE accounts (id TEXT PRIMARY KEY, tenant_id TEXT, email TEXT, UNIQUE (tenant_id, email)); CREATE UNIQUE INDEX by_te ON accounts (tenant_id, email);`,
		nil,
	)
	if err != nil {
		t.Fatalf("dedup multi-column declareDevTableSchema: %v", err)
	}
	if len(dedup.Indexes) != 1 {
		t.Fatalf("expected deduplicated 1 multi-column index, got %q", dedup.Indexes)
	}

	// Composite UNIQUE including PK (multi-tenant FK target pattern) is accepted.
	withPK, err := declareDevTableSchema(
		`CREATE TABLE parents (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, UNIQUE (id, tenant_id))`,
		nil,
	)
	if err != nil || len(withPK.Indexes) != 1 {
		t.Fatalf("composite UNIQUE (id, tenant_id): err=%v indexes=%q", err, withPK.Indexes)
	}

	// Full prepared RF3 member proof with 2-column and 3-column global unique indexes.
	fixture := newDevIndexedTestFixture(t, source, nil)
	live, err := buildDevPhysicalTableProvision(fixture.table, fixture.members, fixture.group, false)
	if err != nil {
		t.Fatalf("buildDevPhysicalTableProvision(live): %v", err)
	}
	sealed, err := buildDevPhysicalTableProvision(fixture.table, fixture.members, fixture.group, true)
	if err != nil || !bytes.Equal(live, sealed) {
		t.Fatalf("restart provision proof differs from prepared stores: %v", err)
	}
	addition, err := gateway.OpenReplicatedTableProvision(sealed)
	if err != nil {
		t.Fatalf("OpenReplicatedTableProvision: %v", err)
	}
	fxSchema, err := devTableSchemaOf(fixture.table)
	if err != nil {
		t.Fatal(err)
	}
	for _, global := range fxSchema.globals {
		placement, ok := addition.Placement(global.Relation)
		if !ok || !placement.Colocated || !slices.Equal(placement.Columns, global.Paths) {
			t.Fatalf("relation %q placement=%+v ok=%t, want colocated placement on %q", global.Relation, placement, ok, global.Paths)
		}
		if _, err := addition.CompileGlobalIndex(fixture.table.Table, global.Name); err != nil {
			t.Fatalf("CompileGlobalIndex(%q): %v", global.Name, err)
		}
	}
}

func TestDevGlobalIndexFlagsBindToExactlyOneSchema(t *testing.T) {
	directory := t.TempDir()
	first, second := filepath.Join(directory, "a.sql"), filepath.Join(directory, "b.sql")
	if err := os.WriteFile(first, []byte(devIndexedTestSchema), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(second, []byte("CREATE TABLE other (id TEXT PRIMARY KEY, team TEXT); CREATE INDEX by_team ON other (team); CREATE INDEX by_other ON other (team)"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := partitionDevGlobalIndexes([]string{first, second}, []string{"by_other", "by_kind"})
	if err != nil || !slices.Equal(got[0], []string{"by_kind"}) || !slices.Equal(got[1], []string{"by_other"}) {
		t.Fatalf("partition=%q err=%v", got, err)
	}
	if _, err := partitionDevGlobalIndexes([]string{first, second}, []string{"by_team"}); err == nil || !strings.Contains(err.Error(), "more than one --table-schema") {
		t.Fatalf("ambiguous name err=%v", err)
	}
	if _, err := partitionDevGlobalIndexes([]string{first}, []string{"by_missing"}); err == nil || !strings.Contains(err.Error(), "names no index in any") {
		t.Fatalf("unknown name err=%v", err)
	}
	if _, err := partitionDevGlobalIndexes(nil, []string{"by_kind"}); err == nil {
		t.Fatal("--global-index without --table-schema accepted")
	}
	owner, err := declareDevTableSchema(devIndexedTestSchema, nil)
	if err != nil {
		t.Fatal(err)
	}
	clash, err := declareDevTableSchema("CREATE TABLE dev_indexed__by_email (id TEXT PRIMARY KEY)", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkDevTableRelationNames(devTableInventory{Tables: []devTableProvision{owner}}, clash); err == nil {
		t.Fatal("table aliasing a global relation accepted")
	}
	if err := checkDevTableRelationNames(devTableInventory{Tables: []devTableProvision{clash}}, owner); err == nil {
		t.Fatal("global relation aliasing a table accepted")
	}
}

type devIndexedTestFixture struct {
	root    string
	table   devTableProvision
	members []devClusterMember
	group   raftmember.GroupKey
}

// newDevIndexedTestFixture prepares three real member stores with the exact
// statements and relations the launcher derives, plus the preparation records
// it would have written, without starting any process.
func newDevIndexedTestFixture(t *testing.T, source string, globals []string) devIndexedTestFixture {
	t.Helper()
	root := t.TempDir()
	declared, err := declareDevTableSchema(source, globals)
	if err != nil {
		t.Fatal(err)
	}
	identity := func(seed byte) string { return hex.EncodeToString(bytes.Repeat([]byte{seed}, 16)) }
	table := declared
	table.PlacementOrdinal, table.ProvisionBundleFormat = 2, gateway.ReplicatedTableProvisionBundleFormat
	table.GroupID, table.ShardIncarnation = identity(0x41), identity(0x42)
	table.Distribution = "table-" + table.Table + "-" + table.GroupID[:12]
	group := raftmember.GroupKey{TopologyRecoveryEpoch: 1}
	group.ClusterID, group.ClusterIncarnation = [16]byte(bytes.Repeat([]byte{0x11}, 16)), [16]byte(bytes.Repeat([]byte{0x12}, 16))
	group.GroupID, group.ShardIncarnation = [16]byte(bytes.Repeat([]byte{0x41}, 16)), [16]byte(bytes.Repeat([]byte{0x42}, 16))
	schema, err := devTableSchemaOf(table)
	if err != nil {
		t.Fatal(err)
	}
	members := make([]devClusterMember, devClusterRF3)
	for index := range members {
		table.Stores[index] = identity(byte(0x51 + index))
		members[index] = devClusterMember{Member: uint64(index + 1), Node: identity(byte(0x61 + index)), Store: table.Stores[index],
			GroupRoot: filepath.Join(root, fmt.Sprintf("node-%d", index+1), "group-1"),
			Peer:      fmt.Sprintf("127.0.0.1:%d", 7101+index), Native: fmt.Sprintf("127.0.0.1:%d", 7201+index),
			Control: fmt.Sprintf("127.0.0.1:%d", 7301+index)}
	}
	authority := clusterdriver.ReplicatedAuthorityProfile{ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1,
		SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1}
	for index, member := range members {
		if err := os.MkdirAll(member.GroupRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		store, err := decodeDev16(member.Store)
		if err != nil {
			t.Fatal(err)
		}
		key := raftstore.Key{ID: "dev-indexed-key", Wrapped: []byte("opaque")}
		for i := range key.Material {
			key.Material[i] = byte(i + index + 1)
		}
		bootstrap := rf3testfixture.InitialBootstrap([]uint64{1, 2, 3})
		bootstrap.TopologyRecoveryEpoch = group.TopologyRecoveryEpoch
		prepared, err := rf3testfixture.PrepareMember(rf3testfixture.MemberOptions{
			Root: member.GroupRoot, Table: table.Table, CreateTable: table.CreateTable,
			SchemaStatements: schema.statements, GlobalIndexes: schema.globalRelations(len(table.PrimaryKeys)),
			Identity: raftstore.Identity{ClusterID: group.ClusterID, ClusterIncarnation: group.ClusterIncarnation,
				Distribution: table.Distribution, Shard: "all", AllocationGeneration: 1, ShardIncarnation: group.ShardIncarnation,
				GroupID: group.GroupID, MemberID: member.Member, StoreID: store},
			Key: key, WAL: minimumDevTestWALOptions(), Bootstrap: bootstrap, Authority: authority,
			Apply: clusterdriver.ReplicatedApplyOptions{MaxSessions: 128, RetryWindow: 8,
				TxnLimits: durable.TxnLimits{MaxTables: 16, MaxDocuments: 4096, MaxBytes: 384 << 20},
				Placement: clusterdriver.ReplicatedPlacementProfile{Format: clusterdriver.ReplicatedPlacementProfileFormat, ShardKeys: table.PrimaryKeys,
					TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
					Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}}},
		})
		if errors.Is(err, storeio.ErrStrictAllocationUnsupported) || errors.Is(err, raftstore.ErrPlatformUnsupported) {
			t.Skipf("RF3 strict durable allocation unsupported: %v", err)
		}
		if err != nil {
			t.Fatal(err)
		}
		baseRaw, baseErr := vibejson.Marshal(&prepared.Base)
		applyRaw, applyErr := vibejson.Marshal(&prepared.ApplyIdentity)
		if err := errors.Join(baseErr, applyErr, prepared.Close()); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(member.GroupRoot, "sql-identity.vibejson"), baseRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(member.GroupRoot, "apply-identity.vibejson"), applyRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		prepare := devPrepareManifest{Root: member.GroupRoot, Distribution: table.Distribution, Shard: "all",
			ClusterID: hex.EncodeToString(group.ClusterID[:]), ClusterIncarnation: hex.EncodeToString(group.ClusterIncarnation[:]),
			TopologyRecoveryEpoch: group.TopologyRecoveryEpoch, AllocationGeneration: 1,
			ShardIncarnation: table.ShardIncarnation, GroupID: table.GroupID, MemberID: member.Member, StoreID: member.Store,
			Table: table.Table, CreateTable: table.CreateTable, SchemaStatements: schema.statements, GlobalIndexes: schema.globalRelations(len(table.PrimaryKeys)),
			Authority: devPrepareAuthority{ActivePolicyGeneration: 1, ProtectionEpoch: 1, OwnershipEpoch: 1, SchemaGeneration: 1,
				RoutingVersion: 1, RouteGeneration: 1},
			Apply: devPrepareApplyProfile(table.PrimaryKeys, [32]byte{})}
		for _, peer := range members {
			prepare.Members = append(prepare.Members, devPrepareMember{MemberID: peer.Member, NodeID: peer.Node, PeerAddress: peer.Peer})
		}
		raw, err := vibejson.Marshal(&prepare)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, fmt.Sprintf("prepare-%s-member-%d.vibejson", table.artifactStem(), index+1))
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return devIndexedTestFixture{root: root, table: table, members: members, group: group}
}

// A local-only table has a pure restart builder; it must agree with the
// prepared stores exactly as the sealed bundle route does.
func TestDevLocalIndexedTableRestartProofMatchesPreparedStores(t *testing.T) {
	fixture := newDevIndexedTestFixture(t,
		"CREATE TABLE dev_local (id TEXT PRIMARY KEY, kind TEXT NOT NULL); CREATE INDEX by_kind ON dev_local (kind)", nil)
	live, err := buildDevPhysicalTableProvision(fixture.table, fixture.members, fixture.group, false)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := buildDevPhysicalTableProvision(fixture.table, fixture.members, fixture.group, true)
	if err != nil || !bytes.Equal(live, sealed) {
		t.Fatalf("pure restart proof differs from prepared stores: %v", err)
	}
	source, err := buildDevPhysicalTableSplitSource(fixture.root, fixture.table, fixture.members, fixture.group, true, true)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := gateway.AppendReplicatedTableProvisionBundle(nil, sealed, source)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateDevPhysicalTableSplitSource(fixture.root, bundle, fixture.table, fixture.members, fixture.group, true); err != nil {
		t.Fatal(err)
	}
}

func TestDevIndexedTableWritersEmitExactDeterministicProofs(t *testing.T) {
	fixture := newDevIndexedTestFixture(t, devIndexedTestSchema, []string{"by_team"})
	table, members, group := fixture.table, fixture.members, fixture.group
	// The live-store route and the sealed-identity restart route must yield
	// the same bytes: restart validates the retained proof byte for byte.
	proof, err := inspectDevPhysicalTableProof(table, members, group, false)
	if err != nil {
		t.Fatal(err)
	}
	live, err := proof.provision(table, group)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := buildDevPhysicalTableProvision(table, members, group, true)
	if err != nil || !bytes.Equal(live, sealed) {
		t.Fatalf("restart provision proof differs from prepared stores: %v", err)
	}
	again, err := buildDevPhysicalTableProvision(table, members, group, true)
	if err != nil || !bytes.Equal(sealed, again) {
		t.Fatalf("provision is not deterministic: %v", err)
	}
	liveSource, err := proof.splitSource(fixture.root, table, members, group, true)
	if err != nil {
		t.Fatal(err)
	}
	sealedSource, err := buildDevPhysicalTableSplitSource(fixture.root, table, members, group, true, true)
	if err != nil || !bytes.Equal(liveSource, sealedSource) {
		t.Fatalf("restart split source differs from prepared stores: %v", err)
	}

	addition, err := gateway.OpenReplicatedTableProvision(sealed)
	if err != nil {
		t.Fatal(err)
	}
	schema, err := devTableSchemaOf(table)
	if err != nil {
		t.Fatal(err)
	}
	profiles := addition.ReplicatedTableProfiles()
	if len(profiles) != 3 {
		t.Fatalf("profiles=%+v", profiles)
	}
	for _, global := range schema.globals {
		placement, ok := addition.Placement(global.Relation)
		if !ok || placement.Distribution != distribution.DistributionName(table.Distribution) || !slices.Equal(placement.Columns, []string{global.Paths[0]}) {
			t.Fatalf("relation %q placement=%+v ok=%t", global.Relation, placement, ok)
		}
		if _, err := addition.CompileGlobalIndex(table.Table, global.Name); err != nil {
			t.Fatalf("global index %q: %v", global.Name, err)
		}
	}
	indexes := addition.Indexes(table.Table)
	if indexes.Len() != 3 {
		t.Fatalf("index descriptors=%d", indexes.Len())
	}
	for ordinal := 0; ordinal < indexes.Len(); ordinal++ {
		if metadata, _ := indexes.At(ordinal); !metadata.Ready() {
			t.Fatalf("index %q is not ready", metadata.Name)
		}
	}

	var source devReplicaSplitSource
	if err := vibejson.Unmarshal(sealedSource, &source); err != nil {
		t.Fatal(err)
	}
	if source.SQL.RelationCount != 3 || source.DescendantRoots != "nested" ||
		len(source.LocalIndexes) != 1 || source.LocalIndexes[0].Name != "by_kind" || !slices.Equal(source.LocalIndexes[0].Paths, []string{"/kind"}) {
		t.Fatalf("split source relations=%d descendants=%q local=%+v", source.SQL.RelationCount, source.DescendantRoots, source.LocalIndexes)
	}
	bundle, err := gateway.AppendReplicatedTableProvisionBundle(nil, sealed, sealedSource)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateDevPhysicalTableSplitSource(fixture.root, bundle, table, members, group, true); err != nil {
		t.Fatal(err)
	}
	if err := validateDevPhysicalTableSplitSource(fixture.root, bundle, table, members, group, false); err == nil {
		t.Fatal("bundle accepted with a different descendant opt-in")
	}
	for _, mutate := range []func(*devReplicaSplitSource){
		func(source *devReplicaSplitSource) { source.LocalIndexes = nil },
		func(source *devReplicaSplitSource) { source.LocalIndexes[0].Paths = []string{"/team"} },
	} {
		var tampered devReplicaSplitSource
		if err := vibejson.Unmarshal(sealedSource, &tampered); err != nil {
			t.Fatal(err)
		}
		mutate(&tampered)
		raw, err := vibejson.Marshal(&tampered)
		if err != nil {
			t.Fatal(err)
		}
		bad, err := gateway.AppendReplicatedTableProvisionBundle(nil, sealed, raw)
		if err != nil {
			t.Fatal(err)
		}
		if err := validateDevPhysicalTableSplitSource(fixture.root, bad, table, members, group, true); err == nil {
			t.Fatal("tampered local index proof accepted")
		}
	}
	// The retained declaration is the only schema authority: a selection that
	// differs from the prepared bundle cannot reuse its proof.
	unselected := table
	unselected.GlobalIndexes = nil
	if _, err := buildDevPhysicalTableProvision(unselected, members, group, true); err == nil {
		t.Fatal("provision built from a declaration the stores were not prepared with")
	}
	// A shared route inspection must never substitute for the durable member proof.
	if err := os.WriteFile(filepath.Join(devMemberRoot(members[1]), "sql-identity.vibejson"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := proof.splitSource(fixture.root, table, members, group, true); err == nil {
		t.Fatal("shared route accepted a changed member identity")
	}
}

func TestDevNonphysicalTablesRefuseCreationTimeIndexes(t *testing.T) {
	root := t.TempDir()
	cluster, err := initializeDevCluster(
		devClusterOptions{root: root, replicas: devClusterRF3, shardBinary: "/usr/bin/true"},
		filepath.Join(root, "cluster.vibejson"),
	)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected unmaterialized base cluster: %v", err)
	}
	schemaPath := filepath.Join(root, "indexed.sql")
	if err := os.WriteFile(schemaPath, []byte(devIndexedTestSchema), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ensureDevTables(root, "/usr/bin/true", &cluster, schemaPath, nil); err == nil || !strings.Contains(err.Error(), "require physical-node RF3") {
		t.Fatalf("nonphysical indexed table err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "tables.vibejson")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused declaration left a table plan: %v", err)
	}
	if err := ensureDevTables(root, "/usr/bin/true", &cluster, "", []string{"by_team"}); err == nil {
		t.Fatal("--global-index without a schema accepted")
	}
}
