package gateway

import (
	"context"
	"encoding/binary"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

// declaredParityTables is the catalog a gateway holds for the parity
// tables once their DDL has gone through it.
func declaredParityTables() []replicatedTableDeclaration {
	text := sqlast.TypeString | sqlast.TypeNull
	numeric := driver.ColumnInfo{SQLType: "NUMERIC", Types: sqlast.TypeNumber | sqlast.TypeInteger | sqlast.TypeNull}
	column := func(path string, c driver.ColumnInfo) driver.ColumnInfo { c.Path = path; return c }
	table := func(name string, columns ...driver.ColumnInfo) replicatedTableDeclaration {
		return replicatedTableDeclaration{
			declaration: ReplicatedTableDeclaration{Table: name},
			info:        driver.TableInfo{Name: name, Columns: columns},
		}
	}
	return []replicatedTableDeclaration{
		table("empty_items",
			column("/tenant_id", driver.ColumnInfo{Types: text}), column("/grp", driver.ColumnInfo{Types: text}),
			column("/score", numeric)),
		table("items",
			column("/tenant_id", driver.ColumnInfo{Types: text}), column("/grp", driver.ColumnInfo{Types: text}),
			column("/score", numeric), column("/weight", numeric), column("/null_col", numeric)),
	}
}

// TestDistributedTypedMinMaxParity merges shard-local MIN and MAX over text
// columns at the gateway, ungrouped and grouped, and matches a single-node
// ground truth.
func TestDistributedTypedMinMaxParity(t *testing.T) {
	rows, _ := buildRichParityDataset(t)
	env := newThreeShardParityEnv(t, rows, nil)
	env.snap.replicatedTableDeclarations = declaredParityTables()
	executor := NewExecutor(env.recorder, NewCatalogHolder(env.snap), Options{})
	for _, sqlText := range []string{
		`SELECT MIN(grp), MAX(grp), MIN(tenant_id), MAX(tenant_id) FROM items`,
		`SELECT grp, MIN(tenant_id), MAX(tenant_id), MIN(score) FROM items GROUP BY grp ORDER BY grp ASC NULLS LAST`,
		`SELECT MIN(grp), MAX(grp) FROM empty_items`,
	} {
		wantCols, wantRows := groundQueryRows(t, env.groundDB, sqlText, nil)
		exp, err := executor.Explain(context.Background(), Query{SQL: sqlText, Class: ClassBatch})
		if err != nil {
			t.Fatalf("Explain(%q): %v", sqlText, err)
		}
		if strings.Contains(exp.PhysicalPlan, "CoordinatorQuery") {
			t.Fatalf("%q fell back to the coordinator:\n%s", sqlText, exp.PhysicalPlan)
		}
		res, err := executor.Query(context.Background(), Query{SQL: sqlText, Class: ClassBatch})
		if err != nil {
			t.Fatalf("Query(%q): %v", sqlText, err)
		}
		gotCols, gotRows := distResultStrings(res)
		if !reflect.DeepEqual(gotCols, wantCols) || !reflect.DeepEqual(gotRows, wantRows) {
			t.Fatalf("%q:\ngot  %v %v\nwant %v %v", sqlText, gotCols, gotRows, wantCols, wantRows)
		}
	}
}

// wireColumnOIDs decodes the type OIDs of a RowDescription.
func wireColumnOIDs(t *testing.T, msgs map[byte][][]byte) []uint32 {
	t.Helper()
	if len(msgs['E']) != 0 {
		t.Fatalf("unexpected error: %+v", sqlDiagnosticErrorFields(t, msgs))
	}
	if len(msgs['T']) == 0 {
		t.Fatal("missing RowDescription")
	}
	body := msgs['T'][0]
	n := int(binary.BigEndian.Uint16(body[:2]))
	pos := 2
	oids := make([]uint32, 0, n)
	for range n {
		pos += strings.IndexByte(string(body[pos:]), 0) + 1
		oids = append(oids, binary.BigEndian.Uint32(body[pos+6:]))
		pos += 18
	}
	return oids
}

// TestClusterTypedMinMaxOverWire declares typed columns through CREATE
// TABLE, spreads rows over four shards and reads MIN and MAX through the
// gateway's PostgreSQL endpoint: result OIDs, PostgreSQL text and 42883
// for a type with no min all match PostgreSQL 16.
func TestClusterTypedMinMaxOverWire(t *testing.T) {
	c := newAnalyzeMultiShardCluster(t, []struct {
		name      string
		pk        string
		createSQL string
	}{{
		name: "ev", pk: "id",
		createSQL: `CREATE TABLE ev (id TEXT PRIMARY KEY, g INTEGER, s TEXT, tz TIMESTAMPTZ, iv INTERVAL, ttz TIMETZ, n NUMERIC(12,2), u UUID)`,
	}}, nil)
	rows := [][]string{
		{"B", "2024-01-02 03:04:05+00", "1 day", "10:00:00+02", "1.50", "00000000-0000-0000-0000-000000000002"},
		{"a", "2024-01-02 05:04:05+03", "25 hours", "09:00:00+01", "20.00", "00000000-0000-0000-0000-000000000001"},
		{"é", "1999-01-01 00:00:00+00", "10 days", "08:00:00+00", "3.25", "ffffffff-0000-0000-0000-000000000001"},
		{"Z", "2030-06-01 12:00:00-05", "2 mons", "09:00:00+00", "-4.00", "00000000-0000-0000-0000-000000000003"},
	}
	for shard, r := range rows {
		key := c.keysForShard(t, shard, 1)[0]
		params := []shardservice.Param{shardservice.StringParam(key), shardservice.NumberParam(fmt.Sprint(shard % 2))}
		for i, v := range r {
			if i == 4 {
				params = append(params, shardservice.NumberParam(v))
			} else {
				params = append(params, shardservice.StringParam(v))
			}
		}
		c.seedShard(t, shard, `INSERT INTO ev (id, g, s, tz, iv, ttz, n, u) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, params)
	}
	ws := openSQLDiagnosticWireSession(t, c.pgServer)
	wireRequireOK(t, ws.query(t, `SET TimeZone = 'UTC'`), 'I')

	msgs := ws.query(t, `SELECT min(s), max(s), min(tz), max(tz), min(iv), max(iv), min(ttz), max(ttz), min(n), max(n) FROM ev`)
	if got, want := wireColumnOIDs(t, msgs), []uint32{25, 25, 1184, 1184, 1186, 1186, 1266, 1266, 1700, 1700}; !reflect.DeepEqual(got, want) {
		t.Fatalf("OIDs = %v, want %v", got, want)
	}
	if got, want := wireRows(t, msgs), [][]string{{"B", "é", "1999-01-01 00:00:00+00", "2030-06-01 17:00:00+00",
		"1 day", "2 mons", "10:00:00+02", "09:00:00+00", "-4.00", "20.00"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %q, want %q", got, want)
	}
	grouped := ws.query(t, `SELECT g, min(s), max(iv), min(ttz) FROM ev GROUP BY g ORDER BY g`)
	if got, want := wireRows(t, grouped), [][]string{{"0", "B", "10 days", "10:00:00+02"}, {"1", "Z", "2 mons", "09:00:00+01"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("grouped rows = %q, want %q", got, want)
	}
	if code := wireErrorCode(t, ws.query(t, `SELECT min(u) FROM ev`)); code != "42883" {
		t.Fatalf("min(uuid) SQLSTATE = %q, want 42883", code)
	}
}

// TestClusterIntegerWidthsOverWire pins PostgreSQL 16's integer widths on
// the cluster endpoint: SUM over
// int2/int4 is int8 and over int8 is numeric (exact past int8 after the
// gateway merges shard partials), AVG over an integer is numeric, and
// int2 arithmetic past int2 is 22003.
func TestClusterIntegerWidthsOverWire(t *testing.T) {
	c := newAnalyzeMultiShardCluster(t, []struct {
		name      string
		pk        string
		createSQL string
	}{{
		name: "iw", pk: "id",
		createSQL: `CREATE TABLE iw (id TEXT PRIMARY KEY, a SMALLINT, b INTEGER, c BIGINT)`,
	}}, nil)
	for shard := range 3 {
		key := c.keysForShard(t, shard, 1)[0]
		c.seedShard(t, shard, `INSERT INTO iw (id, a, b, c) VALUES (?, ?, ?, ?)`, []shardservice.Param{
			shardservice.StringParam(key), shardservice.NumberParam("32767"),
			shardservice.NumberParam("2147483647"), shardservice.NumberParam("9223372036854775807"),
		})
	}
	ws := openSQLDiagnosticWireSession(t, c.pgServer)
	msgs := ws.query(t, `SELECT sum(a), sum(b), sum(c), avg(a) FROM iw`)
	if got, want := wireColumnOIDs(t, msgs), []uint32{20, 20, 1700, 1700}; !reflect.DeepEqual(got, want) {
		t.Fatalf("aggregate OIDs = %v, want %v", got, want)
	}
	if got, want := wireRows(t, msgs), [][]string{{"98301", "6442450941", "27670116110564327421", "32767.000000000000"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("aggregate rows = %q, want %q", got, want)
	}
	if code := wireErrorCode(t, ws.query(t, `SELECT a + a FROM iw`)); code != "22003" {
		t.Fatalf("int2 + int2 overflow SQLSTATE = %q, want 22003", code)
	}
}
