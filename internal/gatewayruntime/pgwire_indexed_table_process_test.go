//go:build linux || darwin

package gatewayruntime

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/hotshard"
	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/topologyscheduler"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// devIndexedTableSchema declares a local index, a unique global index and a
// non-unique global index on one creation-time table. The non-unique global
// index is selected by --global-index; UNIQUE is always global.
const devIndexedTableSchema = `CREATE TABLE dev_indexed (id TEXT PRIMARY KEY, email TEXT NOT NULL, team TEXT NOT NULL, kind TEXT NOT NULL);
CREATE INDEX by_kind ON dev_indexed (kind);
CREATE UNIQUE INDEX by_email ON dev_indexed (email);
CREATE INDEX by_team ON dev_indexed (team);
`

// The launcher provisions the indexes at creation time, so the first write
// already maintains the colocated global relations. Uniqueness is observable
// on the wire: a duplicate is refused, an UPDATE frees the old value and
// takes the new one, and a DELETE frees its value. Lookups by the indexed
// columns must return exact rows before and after a supervisor restart.
func TestPostgreSQLDevIndexedTableSchemaMaintainsIndexesAcrossRestart(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "vdb-idx-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	vibedbBinary, _ := buildDevClusterBinaries(t, root)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	schemaPath := filepath.Join(root, "dev-indexed.sql")
	if err := os.WriteFile(schemaPath, []byte(devIndexedTableSchema), 0o600); err != nil {
		t.Fatal(err)
	}
	address, err := loopbackport.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(root, "state")
	args := []string{"cluster", "dev", "--root", state, "--pg-listen", address, "--diagnostics-on-exit",
		"--table-schema", schemaPath, "--global-index", "by_team"}
	stopCluster := func(process *rf3testfixture.ExternalProcess) error {
		stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return process.Stop(stopCtx)
	}
	start := func() *rf3testfixture.ExternalProcess {
		process := &rf3testfixture.ExternalProcess{Binary: vibedbBinary, Args: args}
		if err := process.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := stopCluster(process); err != nil {
				t.Errorf("cluster cleanup: %v", err)
			}
			if t.Failed() {
				t.Log(process.Diagnostics())
			}
		})
		if err := process.WaitReady(ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
			t.Fatalf("startup: %v\n%s", err, process.Diagnostics())
		}
		return process
	}
	process := start()
	bundles, err := filepath.Glob(filepath.Join(state, "table-dev_indexed-*-split-source.vibejson"))
	if err != nil || len(bundles) != 1 {
		t.Fatalf("indexed table bundle paths=%v err=%v", bundles, err)
	}
	bundleBefore, err := os.ReadFile(bundles[0])
	if err != nil {
		t.Fatal(err)
	}
	devIndexedBundlePlansSplit(t, bundles[0])
	connection := openDDLWire(t, ctx, address)
	defer connection.Close()
	exec := func(connection net.Conn, sql, tag string) {
		t.Helper()
		var result ddlWireResult
		for deadline := time.Now().Add(15 * time.Second); ; {
			result = ddlWireQuery(t, connection, sql, true)
			if !retryablePostRestartDDLLeaderResult(result) || time.Now().After(deadline) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if result.code != "" || result.tag != tag {
			t.Fatalf("%s: %+v want %s", sql, result, tag)
		}
	}
	refuse := func(connection net.Conn, sql, code string) {
		t.Helper()
		if result := ddlWireQuery(t, connection, sql, true); result.code != code {
			t.Fatalf("%s: %+v want SQLSTATE %s", sql, result, code)
		}
	}
	// A unique-entry collision is a data refusal the shard reports as such:
	// 23505 naming the table's one unique index as PostgreSQL does, never a
	// retryable 40001.
	duplicate := func(connection net.Conn, sql string) {
		t.Helper()
		result := ddlWireQuery(t, connection, sql, true)
		if result.code != "23505" || !strings.Contains(result.message, `unique constraint "by_email"`) {
			t.Fatalf("%s: %+v want SQLSTATE 23505 naming by_email", sql, result)
		}
	}
	rows := func(connection net.Conn, sql string, want ...string) {
		t.Helper()
		result := ddlWireQuery(t, connection, sql, true)
		got := make([]string, len(result.rows))
		for i, row := range result.rows {
			got[i] = strings.Join(row, "|")
		}
		if result.code != "" || strings.Join(got, ";") != strings.Join(want, ";") {
			t.Fatalf("%s rows=%q code=%s message=%s want %q", sql, got, result.code, result.message, want)
		}
	}
	exec(connection, `INSERT INTO dev_indexed (id,email,team,kind) VALUES ('u-1','one@example.com','red','a')`, "INSERT 0 1")
	exec(connection, `INSERT INTO dev_indexed (id,email,team,kind) VALUES ('u-2','two@example.com','red','b'),('u-3','three@example.com','blue','a')`, "INSERT 0 2")
	// A duplicate unique value is refused whatever its primary key.
	duplicate(connection, `INSERT INTO dev_indexed (id,email,team,kind) VALUES ('u-4','one@example.com','blue','c')`)
	check := func(connection net.Conn) {
		t.Helper()
		rows(connection, `SELECT id,team FROM dev_indexed WHERE email='two@example.com'`, `"u-2"|"red"`)
		rows(connection, `SELECT id FROM dev_indexed WHERE team='red' ORDER BY id`, `"u-1"`, `"u-2"`)
		rows(connection, `SELECT id FROM dev_indexed WHERE kind='a' ORDER BY id`, `"u-1"`, `"u-3"`)
		rows(connection, `SELECT id FROM dev_indexed WHERE id='u-4'`)
	}
	check(connection)
	// UPDATE moves the unique entry: the old value becomes free, the new one
	// is taken. DELETE frees its value.
	// One UPDATE moves both global entries.
	exec(connection, `UPDATE dev_indexed SET email='moved@example.com', team='green' WHERE id='u-3'`, "UPDATE 1")
	rows(connection, `SELECT id FROM dev_indexed WHERE team='green'`, `"u-3"`)
	exec(connection, `UPDATE dev_indexed SET team='blue' WHERE id='u-3'`, "UPDATE 1")
	duplicate(connection, `INSERT INTO dev_indexed (id,email,team,kind) VALUES ('u-5','moved@example.com','blue','c')`)
	exec(connection, `INSERT INTO dev_indexed (id,email,team,kind) VALUES ('u-5','three@example.com','green','c')`, "INSERT 0 1")
	exec(connection, `DELETE FROM dev_indexed WHERE id='u-5'`, "DELETE 1")
	exec(connection, `INSERT INTO dev_indexed (id,email,team,kind) VALUES ('u-6','three@example.com','green','c')`, "INSERT 0 1")
	rows(connection, `SELECT id FROM dev_indexed WHERE email='moved@example.com'`, `"u-3"`)
	rows(connection, `SELECT id FROM dev_indexed WHERE email='three@example.com'`, `"u-6"`)
	// Online CREATE UNIQUE INDEX validates existing rows before publishing the
	// index: duplicate kind='a' values (u-1, u-3) fail deterministically with
	// 23505, while partial unique indexes remain refused with 0A000.
	refuse(connection, `CREATE UNIQUE INDEX by_kind_unique ON dev_indexed (kind)`, "23505")
	refuse(connection, `CREATE UNIQUE INDEX by_kind_partial_unique ON dev_indexed (kind) WHERE team = 'red'`, "0A000")
	// The table's distribution also holds its global relations, which table
	// retirement refuses to remove; the table and its inventory survive.
	if result := ddlWireQuery(t, connection, `DROP TABLE dev_indexed`, true); result.code == "" {
		t.Fatalf("DROP TABLE of an indexed table was accepted: %+v", result)
	} else {
		t.Logf("DROP TABLE refused: code=%s message=%s", result.code, result.message)
	}
	rows(connection, `SELECT id FROM dev_indexed WHERE email='moved@example.com'`, `"u-3"`)
	if err := connection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := stopCluster(process); err != nil {
		t.Fatalf("cluster shutdown before restart: %v\n%s", err, process.Diagnostics())
	}
	start()
	connection = openDDLWire(t, ctx, address)
	defer connection.Close()
	exec(connection, `UPDATE dev_indexed SET team='blue' WHERE id='u-6'`, "UPDATE 1")
	check(connection)
	duplicate(connection, `INSERT INTO dev_indexed (id,email,team,kind) VALUES ('u-7','moved@example.com','blue','c')`)
	bundleAfter, err := os.ReadFile(bundles[0])
	if err != nil || string(bundleAfter) != string(bundleBefore) {
		t.Fatalf("restart rewrote the indexed table bundle: %v", err)
	}
	// Online CREATE INDEX ... INCLUDE builds a covering global index over the
	// existing rows through the rollout, backfill and promotion.
	exec(connection, `INSERT INTO dev_indexed (id,email,team,kind) VALUES ('w-1','w1@example.com','violet','w'),('w-2','w2@example.com','violet','w')`, "INSERT 0 2")
	exec(connection, `CREATE INDEX by_kind_cover ON dev_indexed (kind) INCLUDE (team)`, "CREATE INDEX")
	written := []string{`"w-1"`, `"w-2"`}
	refuse(connection, `CREATE INDEX by_kind_partial_cover ON dev_indexed (kind) INCLUDE (team) WHERE team = 'red'`, "0A000")
	rows(connection, `SELECT id FROM dev_indexed WHERE kind='w' ORDER BY id`, written...)
	rows(connection, `SELECT id FROM dev_indexed WHERE kind='a' ORDER BY id`, `"u-1"`, `"u-3"`)
	exec(connection, `UPDATE dev_indexed SET kind='a' WHERE id='u-6'`, "UPDATE 1")
	rows(connection, `SELECT id FROM dev_indexed WHERE kind='a' ORDER BY id`, `"u-1"`, `"u-3"`, `"u-6"`)
	exec(connection, `DROP INDEX by_kind_cover`, "DROP INDEX")
	rows(connection, `SELECT id FROM dev_indexed WHERE kind='a' ORDER BY id`, `"u-1"`, `"u-3"`, `"u-6"`)
}

// devIndexedBundlePlansSplit opens the launcher's own retained bundle bytes,
// registers its split source against its fragment exactly as gateway startup
// does, and builds a split plan whose children reproduce the full bundle.
func devIndexedBundlePlansSplit(t *testing.T, path string) {
	t.Helper()
	registration, err := openGatewayTableCatalog(path)
	if err != nil || registration.Source == nil {
		t.Fatalf("open launcher bundle: %v", err)
	}
	source, fragment := *registration.Source, registration.Addition
	if !source.NestedDescendants || source.SQL.RelationCount != 3 || len(source.LocalIndexes) != 1 ||
		source.LocalIndexes[0].Name != "by_kind" || !slices.Equal(source.LocalIndexes[0].Paths, []string{"/kind"}) {
		t.Fatalf("launcher split source: nested=%t relations=%d local=%+v", source.NestedDescendants, source.SQL.RelationCount, source.LocalIndexes)
	}
	descriptors := fragment.ReplicatedShardDescriptors()
	if len(descriptors) != 1 {
		t.Fatalf("fragment descriptors=%d", len(descriptors))
	}
	descriptor := descriptors[0]
	replicas := slices.Clone(descriptor.Replicas)
	slices.SortFunc(replicas, func(a, b gateway.ReplicatedReplicaDescriptor) int { return bytes.Compare(a.Node[:], b.Node[:]) })
	manifest := gatewayReplicaControlManifest{}
	for i, replica := range replicas {
		address, err := fragment.Address(replica.ControlEndpoint)
		if err != nil {
			t.Fatal(err)
		}
		manifest.Shards = append(manifest.Shards, gateway.ReplicatedEndpoint{Node: replica.Node, ControlAddress: address})
		manifest.SplitSnapshots = append(manifest.SplitSnapshots, "127.0.0.1:"+strconv.Itoa(9301+i))
	}
	factory, err := newGatewayHotSplitFactory(manifest, fragment, gatewayProvisionedSplitSource{Fragment: fragment, Source: source})
	if err != nil {
		t.Fatalf("register launcher split source: %v", err)
	}
	routes, _ := fragment.Manifest(descriptor.Distribution)
	full := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	work := hotshard.SplitWork{Group: descriptor.Group, Candidate: topologyscheduler.SplitCandidate{
		CatalogGeneration: fragment.Generation(), Recommendation: autosplit.Recommendation{
			Source: autosplit.SourceIdentity{Distribution: descriptor.Distribution, Shard: descriptor.Shard,
				AllocationGeneration: descriptor.AllocationGeneration, Range: full, BucketBits: distribution.DefaultVirtualBucketBits,
				RoutingVersion: routes.Version(), OwnershipEpoch: distribution.OwnershipEpoch(descriptor.Command.OwnershipEpoch)},
			WindowSequence: 1, Kind: autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{{0x80}}, BoundaryCount: 1, CandidateBin: 32,
			CurrentPressurePPM: 1_100_000, BenefitPPM: 200_000,
		},
	}}
	plan, err := factory.BuildHotSplitPlan(t.Context(), fragment, [32]byte{0x61}, work)
	if err != nil {
		t.Fatalf("plan from launcher bundle: %v", err)
	}
	globals := make([]sqldriver.ReplicatedGlobalIndexRelation, 0, 2)
	for _, relation := range source.SQL.Relations[1:] {
		globals = append(globals, sqldriver.ReplicatedGlobalIndexRelation{Relation: relation.Relation, Table: relation.Table,
			IndexID: relation.IndexID, Incarnation: relation.Incarnation, LocatorCount: relation.LocatorCount, Unique: relation.Unique,
			KeyEncoding: relation.KeyEncoding, KeyArity: relation.KeyArity, TupleVersion: relation.TupleVersion,
			MapperVersion: relation.MapperVersion, BucketBits: relation.BucketBits})
	}
	declarations := fragment.ReplicatedTableDeclarations()
	statements := []string{"CREATE INDEX by_kind ON dev_indexed (kind)",
		"CREATE TABLE dev_indexed__by_email (PRIMARY KEY (key))", "CREATE TABLE dev_indexed__by_team (PRIMARY KEY (key))"}
	children := 0
	for child := uint8(0); child < 8; child++ {
		target, ok := plan.Target(child)
		if !ok {
			continue
		}
		children++
		for _, replica := range target.Replicas {
			if err := sqldriver.ValidateReplicatedChildSchema(replica.SQL, declarations[0].CreateTable, statements, globals); err != nil {
				t.Fatalf("launcher split child schema: %v", err)
			}
		}
	}
	if children == 0 || len(declarations) != 1 {
		t.Fatalf("plan children=%d declarations=%d", children, len(declarations))
	}
}
