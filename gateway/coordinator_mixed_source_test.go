package gateway

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
)

// Two tables on different shards, one read whole and one projected, must come
// back as one result. This is the read a DELETE or UPDATE with a subquery runs.
func TestCoordinatorReadsWholeAndProjectedTablesFromDifferentShards(t *testing.T) {
	ctx := context.Background()
	nodes := make(map[string]shardNode)
	var config distribution.ClusterConfig
	endpoints := make(map[distribution.EndpointID]string)
	for _, table := range []string{"orders", "blocked"} {
		name := distribution.DistributionName(table + "_data")
		endpoint := distribution.EndpointID("ep-" + table)
		manifest, err := distribution.NewManifest(name, 1, []distribution.Shard{{
			ID: "all", Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
			AllocationGeneration: 1, Leaders: []distribution.EndpointID{endpoint}, Epoch: 1,
		}})
		if err != nil {
			t.Fatal(err)
		}
		own := shardservice.Ownership{Distribution: name, Shard: "all", AllocationGeneration: 1, Epoch: 1, RoutingVersion: 1}
		db, err := clusterdriver.InitializeShardStore(filepath.Join(t.TempDir(), table+".vdb"), clusterdriver.ShardStoreBinding{
			Distribution: name, Shard: "all", AllocationGeneration: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		srv, err := shardservice.NewServer(db, own, shardservice.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		nodes[table] = shardNode{address: table, own: own, server: srv}
		endpoints[endpoint] = table
		config.Distributions = append(config.Distributions, distribution.DistributionSpec{Name: name, Arity: 1, MapperVersion: 1})
		config.Placements = append(config.Placements, distribution.TablePlacement{Table: table, Distribution: name, Columns: []string{"/id"}})
		config.Manifests = append(config.Manifests, manifest)
	}
	client := NewClient(dialer(nodes))
	t.Cleanup(func() { _ = client.Close() })
	seed(t, client, nodes["orders"],
		seedStmt{sql: `CREATE TABLE orders (PRIMARY KEY (id))`},
		seedStmt{sql: `INSERT INTO orders VALUES ('{"id":1,"n":5}'), ('{"id":2,"n":42}'), ('{"id":3,"n":7}')`})
	seed(t, client, nodes["blocked"],
		seedStmt{sql: `CREATE TABLE blocked (PRIMARY KEY (id))`},
		seedStmt{sql: `INSERT INTO blocked VALUES ('{"id":2,"n":42}'), ('{"id":9,"n":7}')`})
	snap, err := NewSnapshot(config, endpoints, 1)
	if err != nil {
		t.Fatal(err)
	}
	exec := NewExecutor(client, NewCatalogHolder(snap), Options{})
	for _, tc := range []struct{ where, ids string }{
		{`id IN (SELECT id FROM blocked)`, "2"},
		{`id NOT IN (SELECT id FROM blocked)`, "1 3"},
		{`EXISTS (SELECT 1 FROM blocked b WHERE b.n = orders.n)`, "2 3"},
		{`NOT EXISTS (SELECT 1 FROM blocked b WHERE b.n = orders.n)`, "1"},
		{`n = (SELECT max(n) FROM blocked)`, "2"},
	} {
		for _, columns := range []string{`"$doc"`, `*`, `id`} {
			res, err := exec.Query(ctx, Query{SQL: `SELECT ` + columns + ` FROM orders WHERE ` + tc.where, Class: ClassBatch})
			if err != nil {
				t.Errorf("SELECT %s WHERE %s: %v", columns, tc.where, err)
				continue
			}
			var ids []string
			for _, row := range shardtest.JSONRows(&res.Rows) {
				id := string(row[0].Bytes)
				if rest, whole := strings.CutPrefix(id, `{"id":`); whole {
					id, _, _ = strings.Cut(rest, ",")
				}
				ids = append(ids, id)
			}
			slices.Sort(ids)
			if got := strings.Join(ids, " "); got != tc.ids {
				t.Errorf("SELECT %s WHERE %s: ids %q, want %q", columns, tc.where, got, tc.ids)
			}
		}
	}
	// Joined tables name different columns, and some have no counterpart.
	for sql, want := range map[string]string{
		`SELECT o.id, b.n FROM orders o JOIN blocked b ON o.id = b.id`:                       "2 42",
		`SELECT o.id, b.id FROM orders o LEFT JOIN blocked b ON o.n = b.n ORDER BY o.id`:     "1  2 2 3 9",
		`SELECT COUNT(*), MAX(b.id) FROM orders o JOIN blocked b ON o.n = b.n WHERE b.n < 9`: "1 9",
	} {
		res, err := exec.Query(ctx, Query{SQL: sql, Class: ClassBatch})
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		var got []string
		for _, row := range shardtest.JSONRows(&res.Rows) {
			for _, cell := range row {
				got = append(got, string(cell.Bytes))
			}
		}
		if got := strings.Join(got, " "); got != want {
			t.Errorf("%s: %q, want %q", sql, got, want)
		}
	}
}
