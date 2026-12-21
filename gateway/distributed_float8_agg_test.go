package gateway

import (
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/shardservice"
)

// TestClusterFloat8SumAvgOverWire pins SUM and AVG over float8 on the
// cluster endpoint to PostgreSQL 16: shard partials combine by float8pl, as
// a parallel PostgreSQL plan combines them, so shards holding 0.1 and 0.2
// answer 0.30000000000000004 and 0.15000000000000002 as float8 (OID 701),
// not the exact decimal 0.3.
func TestClusterFloat8SumAvgOverWire(t *testing.T) {
	c := newAnalyzeMultiShardCluster(t, []struct {
		name      string
		pk        string
		createSQL string
	}{{
		name: "fl", pk: "id",
		createSQL: `CREATE TABLE fl (id TEXT PRIMARY KEY, g INTEGER, x FLOAT8)`,
	}}, nil)
	for shard, v := range []string{"0.1", "0.2"} {
		key := c.keysForShard(t, shard, 1)[0]
		c.seedShard(t, shard, `INSERT INTO fl (id, g, x) VALUES (?, ?, ?)`, []shardservice.Param{
			shardservice.StringParam(key), shardservice.NumberParam("1"), shardservice.NumberParam(v),
		})
	}
	ws := openSQLDiagnosticWireSession(t, c.pgServer)
	for _, q := range []string{`SELECT sum(x), avg(x) FROM fl`, `SELECT sum(x), avg(x) FROM fl GROUP BY g`} {
		msgs := ws.query(t, q)
		if got, want := wireColumnOIDs(t, msgs), []uint32{701, 701}; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: OIDs = %v, want %v", q, got, want)
		}
		if got, want := wireRows(t, msgs), [][]string{{"0.30000000000000004", "0.15000000000000002"}}; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: rows = %q, want %q", q, got, want)
		}
	}
}
