package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

type inspectingShardTransport struct {
	inner ShardTransport

	mu         sync.Mutex
	sqls       []string
	params     [][]shardservice.Param
	cellBytes  atomic.Int64
	rowCount   atomic.Int64
	rpcCount   atomic.Int64
	skipRecord bool
}

func (t *inspectingShardTransport) reset() {
	t.mu.Lock()
	t.sqls = nil
	t.params = nil
	t.mu.Unlock()
	t.cellBytes.Store(0)
	t.rowCount.Store(0)
	t.rpcCount.Store(0)
}

func (t *inspectingShardTransport) recordedSQLs() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.sqls)
}

func (t *inspectingShardTransport) recordReq(req *shardservice.ShardRequest) {
	if req == nil || t.skipRecord {
		return
	}
	t.rpcCount.Add(1)
	t.mu.Lock()
	t.sqls = append(t.sqls, req.SQL)
	t.params = append(t.params, slices.Clone(req.Params))
	t.mu.Unlock()
}

func (t *inspectingShardTransport) recordResp(resp *shardservice.ShardResponse) {
	if resp == nil || t.skipRecord {
		return
	}
	var bytes int64
	for _, row := range shardtest.JSONRows(&resp.Rows) {
		for _, cell := range row {
			bytes += int64(len(cell.Bytes))
		}
	}
	t.cellBytes.Add(bytes)
	t.rowCount.Add(int64(resp.Rows.Len()))
}

func (t *inspectingShardTransport) Do(ctx context.Context, addr string, req *shardservice.ShardRequest) (*shardservice.ShardResponse, error) {
	t.recordReq(req)
	resp, err := t.inner.Do(ctx, addr, req)
	if err == nil {
		t.recordResp(resp)
	}
	return resp, err
}

func (t *inspectingShardTransport) DoBatches(ctx context.Context, addr string, req *shardservice.ShardRequest, consume func(*shardservice.ShardResponse) error) error {
	t.recordReq(req)
	return t.inner.DoBatches(ctx, addr, req, func(resp *shardservice.ShardResponse) error {
		t.recordResp(resp)
		return consume(resp)
	})
}

func TestCoordinatorLiveColumnsExhaustive(t *testing.T) {
	cases := []struct {
		name         string
		sql          string
		wantCols     map[string][]string // key present => must project to exact cols; absent => must be wildcard
		wantWildcard []string            // tables that MUST NOT be in liveColumns (fall back to SELECT *)
	}{
		{
			name:     "narrow_projection_wide_table",
			sql:      `SELECT id, score FROM wide WHERE active = true`,
			wantCols: map[string][]string{"wide": {"active", "id", "score"}},
		},
		{
			name:     "count_star_zero_columns",
			sql:      `SELECT COUNT(*) FROM wide`,
			wantCols: map[string][]string{"wide": {}},
		},
		{
			name:     "constant_projection_zero_columns",
			sql:      `SELECT 1 FROM wide`,
			wantCols: map[string][]string{"wide": {}},
		},
		{
			name:         "select_star_wildcard",
			sql:          `SELECT * FROM wide`,
			wantWildcard: []string{"wide"},
		},
		{
			name:         "qualified_star_wildcard",
			sql:          `SELECT w.* FROM wide AS w`,
			wantWildcard: []string{"wide"},
		},
		{
			name:         "whole_doc_pseudocolumn_wildcard",
			sql:          `SELECT "$doc" FROM wide`,
			wantWildcard: []string{"wide"},
		},
		{
			name:     "doc_arrow_extract_projects_top_level",
			sql:      `SELECT "$doc"->>'id' FROM wide`,
			wantCols: map[string][]string{"wide": {"id"}},
		},
		{
			name:         "dollar_key_wildcard",
			sql:          `SELECT "$key" FROM wide`,
			wantWildcard: []string{"wide"},
		},
		{
			name:         "self_join_one_wildcard_stays_wildcard",
			sql:          `SELECT a.*, b.n FROM wide AS a JOIN wide AS b ON a.id = b.id`,
			wantWildcard: []string{"wide"},
		},
		{
			name:         "mixed_join_one_wildcard_one_projected",
			sql:          `SELECT a.*, b.name FROM wide AS a JOIN users AS b ON a.id = b.a_id`,
			wantCols:     map[string][]string{"users": {"a_id", "name"}},
			wantWildcard: []string{"wide"},
		},
		{
			name:     "order_by_unprojected_col_and_scalar",
			sql:      `SELECT id FROM wide ORDER BY sort_key DESC, -tie_break`,
			wantCols: map[string][]string{"wide": {"id", "sort_key", "tie_break"}},
		},
		{
			name:     "group_by_scalar_and_having_and_agg_filter",
			sql:      `SELECT COUNT(*) FILTER (WHERE active = true), SUM(amt) FROM wide GROUP BY LOWER(cat) HAVING SUM(amt) > 10`,
			wantCols: map[string][]string{"wide": {"active", "amt", "cat"}},
		},
		{
			name:     "window_functions_and_named_window",
			sql:      `SELECT id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC), SUM(bonus) OVER w FROM wide WINDOW w AS (PARTITION BY team ORDER BY hired_at)`,
			wantCols: map[string][]string{"wide": {"bonus", "dept", "hired_at", "id", "salary", "team"}},
		},
		{
			name:     "distinct_on",
			sql:      `SELECT DISTINCT ON (tenant_id) id FROM wide ORDER BY tenant_id, ts DESC`,
			wantCols: map[string][]string{"wide": {"id", "tenant_id", "ts"}},
		},
		{
			name:     "nested_json_paths_and_expressions",
			sql:      `SELECT meta.author.name, tags[0], COALESCE(CASE WHEN flag THEN LOWER(code) ELSE to_json(extra) END, 'x') FROM wide WHERE payload->'x'->>'y' = 'z'`,
			wantCols: map[string][]string{"wide": {"code", "extra", "flag", "meta", "payload", "tags"}},
		},
		{
			name:     "cte_used_and_unused_wildcard_cte",
			sql:      `WITH unused AS (SELECT * FROM wide), c AS (SELECT tenant_id, n FROM wide) SELECT SUM(n) FROM c WHERE tenant_id = 'a'`,
			wantCols: map[string][]string{"wide": {"n", "tenant_id"}},
		},
		{
			name:     "recursive_cte",
			sql:      `WITH RECURSIVE r AS (SELECT id, parent_id FROM nodes WHERE parent_id IS NULL UNION ALL SELECT n.id, n.parent_id FROM nodes AS n JOIN r ON n.parent_id = r.id) SELECT id FROM r`,
			wantCols: map[string][]string{"nodes": {"id", "parent_id"}},
		},
		{
			name:     "derived_table_outer_star_still_projects_inner",
			sql:      `SELECT d.* FROM (SELECT id, n FROM wide) AS d ORDER BY d.n`,
			wantCols: map[string][]string{"wide": {"id", "n"}},
		},
		{
			name:         "derived_table_inner_star_stays_wildcard",
			sql:          `SELECT d.id FROM (SELECT * FROM wide) AS d`,
			wantWildcard: []string{"wide"},
		},
		{
			name:     "union_all_merges_live_columns",
			sql:      `SELECT a FROM wide WHERE x = 1 UNION ALL SELECT b FROM wide WHERE y = 2`,
			wantCols: map[string][]string{"wide": {"a", "b", "x", "y"}},
		},
		{
			name:         "set_table_operand_stays_wildcard",
			sql:          `TABLE wide UNION ALL SELECT * FROM wide`,
			wantWildcard: []string{"wide"},
		},
		{
			name:     "correlated_exists_and_in_subquery",
			sql:      `SELECT w.id FROM wide AS w WHERE EXISTS (SELECT 1 FROM users AS u WHERE u.uid = w.owner_id AND u.active = true) AND w.cat IN (SELECT c.name FROM cats AS c)`,
			wantCols: map[string][]string{"wide": {"cat", "id", "owner_id"}, "users": {"active", "uid"}, "cats": {"name"}},
		},
		{
			name:         "exists_distinct_offset_wildcard_stays_conservative",
			sql:          `SELECT w.id FROM wide AS w WHERE EXISTS (SELECT DISTINCT * FROM users AS u WHERE u.uid = w.owner_id OFFSET 1)`,
			wantCols:     map[string][]string{"wide": {"id", "owner_id"}},
			wantWildcard: []string{"users"},
		},
		{
			name:     "lateral_join_correlated",
			sql:      `SELECT a.n, d.total FROM wide AS a LEFT JOIN LATERAL (SELECT SUM(a.weight) AS total FROM wide AS b WHERE b.k = a.k) AS d ON TRUE`,
			wantCols: map[string][]string{"wide": {"k", "n", "weight"}},
		},
		{
			name:     "join_using",
			sql:      `SELECT tenant_id, a.n, b.name FROM wide AS a JOIN users AS b USING (tenant_id)`,
			wantCols: map[string][]string{"wide": {"n", "tenant_id"}, "users": {"name", "tenant_id"}},
		},
		{
			name:         "is_missing_falls_back_to_wildcard",
			sql:          `SELECT id FROM wide WHERE note IS MISSING`,
			wantWildcard: []string{"wide"},
		},
		{
			name:         "scalar_is_missing_falls_back_to_wildcard",
			sql:          `SELECT id, note IS NOT MISSING FROM wide`,
			wantWildcard: []string{"wide"},
		},
		{
			name:         "derived_is_missing_fails_closed",
			sql:          `SELECT d.id FROM (SELECT id, note FROM wide) AS d WHERE d.note IS MISSING`,
			wantWildcard: []string{"wide"},
		},
		{
			name:     "contains_non_null_json_projects",
			sql:      `SELECT id FROM wide WHERE meta @> '{"a":1}'`,
			wantCols: map[string][]string{"wide": {"id", "meta"}},
		},
		{
			name:         "contains_null_json_falls_back_to_wildcard",
			sql:          `SELECT id FROM wide WHERE meta @> 'null'`,
			wantWildcard: []string{"wide"},
		},
		{
			name:         "contains_param_falls_back_to_wildcard",
			sql:          `SELECT id FROM wide WHERE meta @> ?`,
			wantWildcard: []string{"wide"},
		},
		{
			name:     "special_quoted_column_names",
			sql:      `SELECT "a'b", "a""b", "a.b", "a/b", "select", "length" FROM wide`,
			wantCols: map[string][]string{"wide": {"a\"b", "a'b", "a.b", "a/b", "length", "select"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			got := coordinatorLiveColumns(stmt)
			for table, want := range tc.wantCols {
				cols, ok := lookupCoordinatorLiveTable(got, table)
				if !ok {
					t.Fatalf("table %q omitted (treated as wildcard), want projected %v; got=%v", table, want, got)
				}
				if !slices.Equal(cols, want) {
					t.Fatalf("table %q liveCols = %v, want %v", table, cols, want)
				}
				sources := newCoordinatorSources([]string{table}, got)
				frag := sources.fragment(table, 0)
				quoted := []string{"0 AS __source"}
				if len(want) != 0 {
					quoted = quoted[:0]
				}
				for _, col := range want {
					quoted = append(quoted, quoteSQLIdentifier(col))
				}
				if wantSQL := "SELECT " + strings.Join(quoted, ",") + " FROM " + quoteSQLIdentifier(table); frag != wantSQL {
					t.Fatalf("table %q fragment = %q, want %q", table, frag, wantSQL)
				}
				// Every generated shard projection fragment MUST parse cleanly in VibeDB SQL.
				if _, parseErr := sqlast.Parse(frag); parseErr != nil {
					t.Fatalf("generated shard fragment %q failed to parse: %v", frag, parseErr)
				}
			}
			for _, table := range tc.wantWildcard {
				if cols, ok := lookupCoordinatorLiveTable(got, table); ok {
					t.Fatalf("table %q unexpectedly projected to %v, must read the full document", table, cols)
				}
				sources := newCoordinatorSources([]string{table}, got)
				if frag := sources.fragment(table, 0); frag != `SELECT "$doc" FROM `+quoteSQLIdentifier(table) {
					t.Fatalf("table %q wildcard fragment = %q, want a full document", table, frag)
				}
			}
		})
	}
}

func newWideTwoShardCluster(tb testing.TB, rowsPerShard int, payloadBytes int) (*Client, *Snapshot, map[string]shardNode) {
	tb.Helper()
	manifest := testManifest(tb, 3)
	mapper := distribution.NewNativeMapper(1)
	pickKeys := func(want distribution.ShardID, prefix string, count int) []string {
		out := make([]string, 0, count)
		for i := 0; len(out) < count; i++ {
			k := fmt.Sprintf("%s-%04d", prefix, i)
			p, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(k)})
			if err != nil {
				tb.Fatalf("PointFor: %v", err)
			}
			if id, ok := manifest.ResolvePoint(p); ok && id == want {
				out = append(out, k)
			}
		}
		return out
	}

	makeNode := func(addr string, own shardservice.Ownership) shardNode {
		db, err := sqldriver.InitializeShardStore(filepath.Join(tb.TempDir(), addr+".vdb"), sqldriver.ShardStoreBinding{
			Distribution:         own.Distribution,
			Shard:                own.Shard,
			AllocationGeneration: own.AllocationGeneration,
		})
		if err != nil {
			tb.Fatalf("InitializeShardStore %s: %v", addr, err)
		}
		tb.Cleanup(func() { _ = db.Close() })
		srv, err := shardservice.NewServer(db, own, shardservice.Options{})
		if err != nil {
			tb.Fatalf("NewServer %s: %v", addr, err)
		}
		tb.Cleanup(func() { _ = srv.Close() })
		return shardNode{address: addr, own: own, server: srv}
	}

	nodes := map[string]shardNode{
		"shard-a": makeNode("shard-a", shardservice.Ownership{Distribution: "tenant_data", Shard: "-80", AllocationGeneration: 1, Epoch: 7, RoutingVersion: 3}),
		"shard-b": makeNode("shard-b", shardservice.Ownership{Distribution: "tenant_data", Shard: "80-", AllocationGeneration: 2, Epoch: 9, RoutingVersion: 3}),
	}
	client := NewClient(dialer(nodes))
	tb.Cleanup(func() { _ = client.Close() })

	execOn := func(node shardNode, sqlText string, params ...shardservice.Param) {
		req := &shardservice.ShardRequest{
			SQL:                  sqlText,
			Params:               params,
			Distribution:         node.own.Distribution,
			Shard:                node.own.Shard,
			AllocationGeneration: node.own.AllocationGeneration,
			RoutingVersion:       node.own.RoutingVersion,
			OwnershipEpoch:       node.own.Epoch,
			ExecutionMode:        shardservice.ExecutionReadWrite,
		}
		resp, err := client.Do(context.Background(), node.address, req)
		if err != nil {
			tb.Fatalf("seed %q on %s: %v", sqlText, node.address, err)
		}
		if resp.Kind == shardservice.ResponseError {
			tb.Fatalf("seed %q on %s error: %s", sqlText, node.address, resp.ErrorMessage)
		}
	}

	keysA := pickKeys("-80", "ta", rowsPerShard)
	keysB := pickKeys("80-", "tb", rowsPerShard)
	blob := strings.Repeat("W", payloadBytes)

	seedShard := func(node shardNode, keys []string, offset int) {
		execOn(node, `CREATE TABLE wide_items (PRIMARY KEY (tenant_id))`)
		execOn(node, `CREATE TABLE users (PRIMARY KEY (tenant_id))`)
		for i, k := range keys {
			id := offset + i
			docMap := map[string]any{
				"tenant_id": k,
				"id":        id,
				"n":         id + 1,
				"score":     (id % 10) * 5,
				"cat":       fmt.Sprintf("cat-%d", id%4),
				"sort_key":  (rowsPerShard*2 - id) * 3,
				"active":    id%2 == 0,
				"meta":      map[string]any{"nested": map[string]any{"k": id % 5}, "ver": 1},
				"tags":      []any{fmt.Sprintf("t%d", id%3), "common"},
				"mixed":     []any{id % 2, fmt.Sprintf("m\"%d", id%2), id%2 == 0, map[string]any{"v": 1}, []any{1, "x"}, 1.5}[id%6],
				"a'b":       fmt.Sprintf("sq-%d", id),
				`a"b`:       fmt.Sprintf("dq-%d", id),
				"a.b":       id * 2,
				"col01":     blob[:min(len(blob), 128)],
				"col02":     blob[:min(len(blob), 128)],
				"col03":     blob[:min(len(blob), 128)],
				"col04":     blob[:min(len(blob), 128)],
				"col05":     blob[:min(len(blob), 128)],
				"col06":     blob[:min(len(blob), 128)],
				"payload":   blob,
			}
			// Distinguish absent key ("note" omitted on i%3==0), explicit null (i%3==1), and string (i%3==2).
			switch id % 3 {
			case 1:
				docMap["note"] = nil
			case 2:
				docMap["note"] = fmt.Sprintf("note-%d", id)
			}
			raw, err := json.Marshal(docMap)
			if err != nil {
				tb.Fatal(err)
			}
			execOn(node, `INSERT INTO wide_items VALUES (?)`, shardservice.DocumentParam(string(raw)))

			if i%2 == 0 {
				userDoc := fmt.Sprintf(`{"tenant_id":%q,"uid":%d,"name":"user-%d","tier":"%s","bio":%q}`,
					k, id, id, func() string {
						if id%4 == 0 {
							return "pro"
						}
						return "free"
					}(), blob)
				execOn(node, `INSERT INTO users VALUES (?)`, shardservice.DocumentParam(userDoc))
			}
		}
	}
	seedShard(nodes["shard-a"], keysA, 0)
	seedShard(nodes["shard-b"], keysB, rowsPerShard)

	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "tenant_data", Arity: 1, MapperVersion: 1}},
		Placements: []distribution.TablePlacement{
			{Table: "wide_items", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
			{Table: "users", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
		},
		Manifests: []*distribution.Manifest{manifest},
	}
	snap, err := NewSnapshot(cfg, map[distribution.EndpointID]string{"ep-a": "shard-a", "ep-b": "shard-b"}, 1)
	if err != nil {
		tb.Fatal(err)
	}
	return client, snap, nodes
}

// Values collected from two shards take the ORDER BY of the whole statement and
// keep their NULLs, as PostgreSQL 16 does.
func TestCoordinatorOrderedAggregatesAcrossShards(t *testing.T) {
	client, snap, _ := newWideTwoShardCluster(t, 6, 16)
	exec := NewExecutor(client, NewCatalogHolder(snap), Options{})
	for _, tc := range []struct {
		sql  string
		want []string
	}{
		{`SELECT string_agg(id::text, ',' ORDER BY n DESC) FROM wide_items`, []string{`"11,10,9,8,7,6,5,4,3,2,1,0"`}},
		{`SELECT string_agg(id::text, ',' ORDER BY n % 2, n DESC) FROM wide_items`, []string{`"11,9,7,5,3,1,10,8,6,4,2,0"`}},
		{`SELECT json_agg(n * 2 ORDER BY active, sort_key) FROM wide_items`, []string{`[24,20,16,12,8,4,22,18,14,10,6,2]`}},
		{`SELECT cat, array_agg(note ORDER BY n DESC), string_agg(note, ',' ORDER BY n DESC) FROM wide_items GROUP BY cat ORDER BY cat`, []string{
			`"cat-0"|["note-8",null,null]|"note-8"`, `"cat-1"|[null,"note-5",null]|"note-5"`,
			`"cat-2"|[null,null,"note-2"]|"note-2"`, `"cat-3"|["note-11",null,null]|"note-11"`}},
		{`SELECT array_agg(n ORDER BY n), string_agg(note, ',') FROM wide_items WHERE n > 100`, []string{`null|null`}},
	} {
		res, err := exec.Query(context.Background(), Query{SQL: tc.sql, Class: ClassBatch})
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		var got []string
		for _, row := range shardtest.JSONRows(&res.Rows) {
			got = append(got, joinedSQLCells(row))
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s =\n%q, want\n%q", tc.sql, got, tc.want)
		}
	}
}

// A subquery reads the whole table in every clause, also when the statement
// around it reads one shard.
func TestCoordinatorSubqueriesReadEveryShard(t *testing.T) {
	client, snap, _ := newWideTwoShardCluster(t, 6, 16)
	exec := NewExecutor(client, NewCatalogHolder(snap), Options{})
	run := func(sql string) string {
		res, err := exec.Query(context.Background(), Query{SQL: sql, Class: ClassBatch})
		if err != nil {
			return "error: " + err.Error()
		}
		var got []string
		for _, row := range shardtest.JSONRows(&res.Rows) {
			got = append(got, joinedSQLCells(row))
		}
		return strings.Join(got, ";")
	}
	// Row 0 is on the first shard; the greatest n, 12, is on the second.
	pin := " WHERE tenant_id = '" + strings.Trim(run(`SELECT tenant_id FROM wide_items WHERE id = 0`), `"`) + "'"
	two := " WHERE tenant_id IN (" + strings.ReplaceAll(strings.ReplaceAll(run(`SELECT tenant_id FROM wide_items WHERE id < 2`), `"`, "'"), ";", ",") + ")"
	const most = `(SELECT MAX(n) FROM wide_items)`
	for _, tc := range []struct{ sql, want string }{
		{`SELECT n + ` + most + ` FROM wide_items` + pin, "13"},
		{`SELECT sum(n + ` + most + `) OVER () FROM wide_items` + pin, "13"},
		{`SELECT sum(n) OVER (PARTITION BY n + ` + most + `) FROM wide_items` + pin, "1"},
		{`SELECT DISTINCT ON (n + ` + most + `) n + ` + most + ` FROM wide_items` + pin, "13"},
		{`SELECT count(*) FROM wide_items` + pin + ` GROUP BY n + ` + most, "1"},
		{`SELECT string_agg((n + ` + most + `)::text, ',' ORDER BY n + ` + most + `) FROM wide_items` + pin, `"13"`},
		{`SELECT count(*) FILTER (WHERE n + ` + most + ` = 13) FROM wide_items` + pin, "1"},
		// Rows 0 and 1 are on the first shard, where the greatest n is 6.
		{`SELECT n, row_number() OVER (ORDER BY CASE WHEN n + ` + most + ` > 12 THEN 0 - n ELSE n END) FROM wide_items` + two + ` ORDER BY n`, "1|2;2|1"},
		{`SELECT n, sum(n) OVER w FROM wide_items` + two + ` WINDOW w AS (PARTITION BY CASE WHEN n + ` + most + ` > 12 THEN 0 ELSE n END) ORDER BY n`, "1|3;2|3"},
		{`SELECT count(*) FROM wide_items` + two + ` GROUP BY CASE WHEN n + ` + most + ` > 12 THEN 0 ELSE n END`, "2"},
		{`SELECT DISTINCT ON (CASE WHEN n + ` + most + ` > 12 THEN 0 ELSE n END) 1 FROM wide_items` + two, "1"},
		{`SELECT string_agg(n::text, ',' ORDER BY CASE WHEN n + ` + most + ` > 12 THEN 0 - n ELSE n END) FROM wide_items` + two, `"2,1"`},
		{`SELECT n FROM wide_items` + two + ` ORDER BY CASE WHEN n + ` + most + ` > 12 THEN 0 - n ELSE n END`, "2;1"},
		// Every shard: each must not use its own rows for the subquery.
		{`SELECT count(*) FILTER (WHERE n + ` + most + ` > 12) FROM wide_items`, "12"},
		{`SELECT count(*) FROM wide_items GROUP BY CASE WHEN n + ` + most + ` > 12 THEN 0 ELSE n END`, "12"},
		{`SELECT max(n + ` + most + `) FROM wide_items`, "24"},
		{`SELECT DISTINCT sum(n + ` + most + `) OVER () FROM wide_items`, "222"},
	} {
		if got := run(tc.sql); got != tc.want {
			t.Errorf("%s = %s, want %s", tc.sql, got, tc.want)
		}
	}
}

func TestCoordinatorWideTableProjectionPushdownEndToEnd(t *testing.T) {
	client, snap, _ := newWideTwoShardCluster(t, 12, 2048)
	projTransport := &inspectingShardTransport{inner: client}
	starTransport := &inspectingShardTransport{inner: client}

	projExec := NewExecutor(projTransport, NewCatalogHolder(snap), Options{})
	starExec := NewExecutor(starTransport, NewCatalogHolder(snap), Options{})
	starExec.wholeDocuments = true

	queries := []struct {
		name           string
		sql            string
		expectProj     bool
		expectStar     bool
		expectColumns  bool // the join reads the received columns
		expectContains []string
		expectAbsent   []string
	}{
		{
			name:           "wide_two_col_scalar_order",
			sql:            `SELECT id, n FROM wide_items ORDER BY -n LIMIT 10`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"id","n"`},
			expectAbsent:   []string{`payload`, `col01`},
		},
		{
			name:           "count_star_with_scalar_where",
			sql:            `SELECT COUNT(*) FROM wide_items WHERE COALESCE(n, 0) >= 0 HAVING COUNT(*) > 0`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"n"`},
			expectAbsent:   []string{`payload`},
		},
		{
			name:           "pure_count_star_zero_cols",
			sql:            `SELECT COUNT(*) FROM wide_items HAVING COUNT(*) > 0`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`SELECT 0 AS __source FROM "wide_items"`},
			expectAbsent:   []string{`payload`, `tenant_id`},
		},
		{
			name:           "order_by_unprojected_column",
			sql:            `SELECT id FROM wide_items ORDER BY -sort_key LIMIT 8`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"id"`, `"sort_key"`},
			expectAbsent:   []string{`payload`},
		},
		{
			name:           "group_by_having_agg_filter",
			sql:            `SELECT cat, COUNT(*) FILTER (WHERE active = true), SUM(score) FROM wide_items GROUP BY cat HAVING SUM(score) >= 0 ORDER BY cat`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"active"`, `"cat"`, `"score"`},
			expectAbsent:   []string{`payload`},
		},
		{
			name:           "aggregate_expression_arguments_and_filter",
			sql:            `SELECT cat, SUM(score*2) FILTER (WHERE active = true), COUNT(DISTINCT n%2), MAX(n-1) FROM wide_items GROUP BY cat HAVING SUM(n*2) >= 0 ORDER BY cat`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"active"`, `"cat"`, `"n"`, `"score"`},
			expectAbsent:   []string{`payload`},
		},
		{
			name:           "aggregate_ordered_expression_argument",
			sql:            `SELECT cat, string_agg(cat || '!', ',' ORDER BY sort_key) FROM wide_items GROUP BY cat ORDER BY cat`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"cat"`, `"sort_key"`},
			expectAbsent:   []string{`payload`},
		},
		{
			name:           "window_function",
			sql:            `SELECT id, ROW_NUMBER() OVER (PARTITION BY cat ORDER BY sort_key DESC) AS rn FROM wide_items ORDER BY id`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"cat"`, `"id"`, `"sort_key"`},
			expectAbsent:   []string{`payload`},
		},
		{
			name:           "distinct_on",
			sql:            `SELECT DISTINCT ON (cat) id, cat FROM wide_items ORDER BY cat, sort_key DESC`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"cat"`, `"id"`, `"sort_key"`},
			expectAbsent:   []string{`payload`},
		},
		{
			name:           "inner_join_projects_both_tables",
			sql:            `SELECT w.id, u.name FROM wide_items AS w INNER JOIN users AS u ON w.id = u.uid ORDER BY w.id`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"id"`, `"name" AS c0,"uid" AS c1`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "left_join_preserves_unmatched_rows",
			sql:            `SELECT w.id, u.name FROM wide_items AS w LEFT JOIN users AS u ON w.id = u.uid ORDER BY w.id`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"id"`, `"name" AS c0,"uid" AS c1`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "join_mixed_types_missing_and_null",
			sql:            `SELECT w.id, w.mixed, w.note, w.meta, w.tags, w.score / 3 FROM wide_items AS w JOIN users AS u ON w.id = u.uid ORDER BY w.id`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"mixed"`, `"note"`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "join_on_missing_and_null",
			sql:            `SELECT a.id, b.id FROM wide_items AS a JOIN wide_items AS b ON a.note = b.note ORDER BY a.id, b.id`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"id","note"`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "join_paths_inside_json",
			sql:            `SELECT w.meta.nested.k, w.tags[0], COUNT(*) FROM wide_items AS w JOIN users AS u ON w.id = u.uid GROUP BY w.meta.nested.k, w.tags[0] ORDER BY 1, 2`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"meta"`, `"tags"`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "join_group_having",
			sql:            `SELECT u.tier, SUM(w.score), MIN(w.note), COUNT(w.note) FROM users AS u RIGHT JOIN wide_items AS w ON w.id = u.uid GROUP BY u.tier HAVING COUNT(*) > 1 ORDER BY u.tier`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"tier" AS c0,"uid" AS c1`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "full_join_self",
			sql:            `SELECT a.id, b.id FROM wide_items AS a FULL JOIN wide_items AS b ON a.id = b.score ORDER BY a.id, b.id`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"id","score"`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "join_without_columns",
			sql:            `SELECT COUNT(*) FROM wide_items AS w CROSS JOIN users AS u`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`AS __source`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "join_distinct_on",
			sql:            `SELECT DISTINCT ON (w.cat) w.cat, u.name FROM wide_items AS w JOIN users AS u ON w.id = u.uid ORDER BY w.cat, w.sort_key`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"cat"`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "join_window",
			sql:            `SELECT w.id, ROW_NUMBER() OVER (PARTITION BY w.cat ORDER BY w.id) FROM wide_items AS w JOIN users AS u ON w.id = u.uid ORDER BY w.id`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"cat"`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "join_ordered_aggregate",
			sql:            `SELECT w.cat, string_agg(u.name, ',' ORDER BY w.sort_key) FROM wide_items AS w JOIN users AS u ON w.id = u.uid GROUP BY w.cat ORDER BY w.cat`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"sort_key"`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "mixed_wildcard_and_projected_union_all_on_same_shard",
			sql:            `SELECT w.*, u.name FROM wide_items AS w INNER JOIN users AS u ON w.id = u.uid ORDER BY w.id LIMIT 5`,
			expectProj:     true,
			expectStar:     true,
			expectContains: []string{`SELECT "$doc" AS c0,NULL AS c1,1 AS __source FROM "wide_items"`, `"name" AS c0,"uid" AS c1`},
			expectAbsent:   []string{`bio`},
		},
		{
			name:           "select_star_full_row_fallback",
			sql:            `SELECT * FROM wide_items ORDER BY -id LIMIT 3`,
			expectStar:     true,
			expectContains: []string{`SELECT "$doc" FROM "wide_items"`},
		},
		{
			name:           "nested_json_and_contains_and_expressions",
			sql:            `SELECT id, meta.nested.k, tags[0], CASE WHEN active THEN LOWER(cat) ELSE 'off' END FROM wide_items WHERE meta @> '{"ver":1}' ORDER BY -id`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"active"`, `"cat"`, `"id"`, `"meta"`, `"tags"`},
			expectAbsent:   []string{`payload`},
		},
		{
			name:           "correlated_exists_subquery",
			sql:            `SELECT w.id FROM wide_items AS w WHERE EXISTS (SELECT 1 FROM users AS u WHERE u.uid = w.id AND u.tier = 'pro') ORDER BY w.id`,
			expectProj:     true,
			expectContains: []string{`"id"`, `"tier"`, `"uid"`},
			expectAbsent:   []string{`payload`, `bio`},
		},
		{
			name:           "cte_and_union_all",
			sql:            `WITH c AS (SELECT id, n FROM wide_items WHERE n <= 5) SELECT id FROM c UNION ALL SELECT id FROM wide_items WHERE n >= 20 ORDER BY 1`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"id","n"`},
			expectAbsent:   []string{`payload`},
		},
		{
			name:           "is_missing_preserves_absent_vs_explicit_null",
			sql:            `SELECT id FROM wide_items WHERE note IS MISSING ORDER BY -id`,
			expectStar:     true,
			expectContains: []string{`SELECT "$doc" FROM "wide_items"`},
		},
		{
			name:           "is_not_missing_preserves_explicit_null",
			sql:            `SELECT id FROM wide_items WHERE note IS NOT MISSING AND note IS NULL ORDER BY -id`,
			expectStar:     true,
			expectContains: []string{`SELECT "$doc" FROM "wide_items"`},
		},
		{
			name:           "special_quoted_columns",
			sql:            `SELECT id, "a'b", "a""b", "a.b" FROM wide_items ORDER BY -id LIMIT 6`,
			expectProj:     true,
			expectColumns:  true,
			expectContains: []string{`"a'b"`, `"a""b"`, `"a.b"`},
			expectAbsent:   []string{`payload`},
		},
	}

	var savedWideBytes, fullWideBytes int64
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			projTransport.reset()
			starTransport.reset()

			q := Query{SQL: tc.sql, Class: ClassBatch}
			gotRes, err := projExec.Query(t.Context(), q)
			if err != nil {
				t.Fatalf("projected Query(%q): %v", tc.sql, err)
			}
			exp, err := projExec.Explain(t.Context(), q)
			if err != nil {
				t.Fatalf("Explain(%q): %v", tc.sql, err)
			}
			if exp.PlanFingerprint != gotRes.PlanFingerprint || exp.Shards != gotRes.ShardsFanned || exp.RouteKind != gotRes.RouteKind {
				t.Fatalf("EXPLAIN/execution mismatch: explain=%+v res=%+v", exp, gotRes)
			}
			if tc.expectProj && !strings.Contains(exp.PhysicalPlan, "projection=[") {
				t.Fatalf("expected projection=[...] in EXPLAIN:\n%s", exp.PhysicalPlan)
			}
			if tc.expectStar && !strings.Contains(exp.PhysicalPlan, "projection=*") {
				t.Fatalf("expected projection=* in EXPLAIN:\n%s", exp.PhysicalPlan)
			}

			stmt, err := sqlast.Parse(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			sources := projExec.coordinatorSources(stmt)
			compiled, err := query.PrepareTableBatchJoin(tc.sql, stmt, nil, sources.joinColumns())
			if err != nil {
				t.Fatal(err)
			}
			if got := compiled.ReadsTableBatches(); got != tc.expectColumns {
				t.Fatalf("reads received columns: %t", got)
			}
			compiled.Release()

			sqls := strings.Join(projTransport.recordedSQLs(), "\n")
			for _, want := range tc.expectContains {
				if !strings.Contains(sqls, want) {
					t.Fatalf("shard SQL missing %q:\n%s", want, sqls)
				}
			}
			for _, forbid := range tc.expectAbsent {
				if strings.Contains(sqls, forbid) {
					t.Fatalf("shard SQL unexpectedly contained dropped column %q:\n%s", forbid, sqls)
				}
			}

			wantRes, err := starExec.Query(t.Context(), q)
			if err != nil {
				t.Fatalf("reference SELECT* Query(%q): %v", tc.sql, err)
			}
			if !reflect.DeepEqual(gotRes.Columns, wantRes.Columns) {
				t.Fatalf("columns mismatch: got=%+v want=%+v", gotRes.Columns, wantRes.Columns)
			}
			var gotRows, wantRows []string
			for _, r := range shardtest.JSONRows(&gotRes.Rows) {
				gotRows = append(gotRows, joinedSQLCells(r))
			}
			for _, r := range shardtest.JSONRows(&wantRes.Rows) {
				wantRows = append(wantRows, joinedSQLCells(r))
			}
			if !reflect.DeepEqual(gotRows, wantRows) {
				t.Fatalf("result mismatch:\ngot:  %v\nwant: %v", gotRows, wantRows)
			}

			if tc.name == "wide_two_col_scalar_order" {
				savedWideBytes = projTransport.cellBytes.Load()
				fullWideBytes = starTransport.cellBytes.Load()
				if savedWideBytes*10 >= fullWideBytes {
					t.Fatalf("expected >=10x shard wire byte reduction on wide table: projected=%d full=%d", savedWideBytes, fullWideBytes)
				}
			}
		})
	}
	t.Logf("wide_two_col_scalar_order shard payload bytes: projected=%d vs full=%d (%.1f%% reduction)",
		savedWideBytes, fullWideBytes, 100.0*(1.0-float64(savedWideBytes)/float64(fullWideBytes)))
}

func TestCoordinatorJoinOrderingAndFilterPropagation(t *testing.T) {
	// 1. Test 2-way build-side swap + 3-way & 4-way join reordering + mixed outer joins
	//    against a reference store.Database execution without OptimizeJoins.
	var factRows, dimRows, grpRows, extraRows [][]shardservice.Cell
	for i := 0; i < 6; i++ {
		grpRows = append(grpRows, []shardservice.Cell{
			{Bytes: fmt.Appendf(nil, `{"id":%d,"gname":"grp-%d","vip":%t}`, i, i, i == 2)},
			{Bytes: []byte("2")},
		})
	}
	for i := 0; i < 40; i++ {
		dimRows = append(dimRows, []shardservice.Cell{
			{Bytes: fmt.Appendf(nil, `{"id":%d,"grp_id":%d,"dlabel":"dim-%d"}`, i, i%6, i)},
			{Bytes: []byte("0")},
		})
	}
	for i := 0; i < 400; i++ {
		factRows = append(factRows, []shardservice.Cell{
			{Bytes: fmt.Appendf(nil, `{"id":%d,"dim_id":%d,"val":%d}`, i, i%40, i*3)},
			{Bytes: []byte("1")},
		})
	}
	for i := 0; i < 20; i++ {
		extraRows = append(extraRows, []shardservice.Cell{
			{Bytes: fmt.Appendf(nil, `{"fid":%d,"note":"extra-%d"}`, i*10, i)},
			{Bytes: []byte("3")},
		})
	}

	buildRefDB := func(tables []string, rows [][]shardservice.Cell) store.DatabaseSnapshot {
		var db store.Database
		cols := make([]*store.Table, len(tables))
		for i, name := range tables {
			c, err := db.CreateTable(name, store.Options{})
			if err != nil {
				t.Fatal(err)
			}
			cols[i] = c
		}
		for ord, row := range rows {
			idx, ok := sourceIndex(row[1], len(tables))
			if !ok {
				t.Fatalf("bad source idx %q", row[1].Bytes)
			}
			if _, err := cols[idx].Put(fmt.Sprintf("%d", ord), row[0].Bytes); err != nil {
				t.Fatal(err)
			}
		}
		return db.Snapshot()
	}

	runParity := func(t *testing.T, sqlText string, tables []string, rows [][]shardservice.Cell, checkCompiled func(*testing.T, *query.Statement)) {
		t.Helper()
		parsed, err := sqlast.Parse(sqlText)
		if err != nil {
			t.Fatal(err)
		}
		optCompiled, err := query.PrepareParsedStatementWithParameterTypes(sqlText, parsed, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer optCompiled.Release()

		refCompiled, err := query.PrepareParsedStatementWithParameterTypes(sqlText, parsed, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer refCompiled.Release()

		var cancel query.CancelFlag
		gotRows, err := evalCoordinatorRows(t.Context(), optCompiled, parsed, tables, rowsOfJSON(rows), DefaultProfiles()[ClassBatch], nil, &cancel, nil)
		if err != nil {
			t.Fatalf("evalCoordinatorRows: %v", err)
		}
		if checkCompiled != nil {
			checkCompiled(t, optCompiled)
		}

		// Reference: unoptimized execution in authored FROM order.
		var refExec query.Exec
		defer refExec.Release()
		cur, err := refCompiled.RunInto(&refExec, query.FromDatabase(buildRefDB(tables, rows), refCompiled.Table()), nil)
		if err != nil {
			t.Fatalf("ref RunInto: %v", err)
		}
		if !slices.Equal(optCompiled.Columns(), refCompiled.Columns()) {
			t.Fatalf("output column names mismatch: got=%v want=%v", optCompiled.Columns(), refCompiled.Columns())
		}
		var gotStrs, wantStrs []string
		for _, r := range shardtest.JSONRows(&gotRows) {
			gotStrs = append(gotStrs, joinedSQLCells(r))
		}
		for cur.Next() {
			cells := make([]shardservice.Cell, len(refCompiled.Columns()))
			for i := range cells {
				c := cur.Cell(i)
				cells[i] = shardservice.Cell{Null: c.IsNull()}
				if !c.IsNull() {
					cells[i].Bytes = c.AppendJSON(nil)
				}
			}
			wantStrs = append(wantStrs, joinedSQLCells(cells))
		}
		if !reflect.DeepEqual(gotStrs, wantStrs) {
			t.Fatalf("join output mismatch:\ngot (%d):  %v\nwant (%d): %v", len(gotStrs), gotStrs[:min(len(gotStrs), 5)], len(wantStrs), wantStrs[:min(len(wantStrs), 5)])
		}
	}

	t.Run("two_way_small_join_big_builds_small", func(t *testing.T) {
		tables := []string{"dim", "fact"}
		var rows [][]shardservice.Cell
		rows = append(rows, dimRows...)
		rows = append(rows, factRows...)
		runParity(t,
			`SELECT d.dlabel, f.id, f.val FROM dim AS d INNER JOIN fact AS f ON d.id = f.dim_id ORDER BY f.id`,
			tables, rows,
			func(t *testing.T, s *query.Statement) {
				plan, err := s.Explain()
				if err != nil || !strings.Contains(string(plan), `"build_side":"left"`) {
					t.Fatalf("small INNER JOIN big does not build small: %s, %v", plan, err)
				}
			},
		)
	})

	parseExplainJoins := func(t *testing.T, s *query.Statement) []string {
		t.Helper()
		exp, err := s.Explain()
		if err != nil {
			t.Fatal(err)
		}
		var env struct {
			Plan struct {
				Joins []struct {
					Table string `json:"table"`
				} `json:"joins"`
			} `json:"plan"`
		}
		if err := json.Unmarshal([]byte(exp), &env); err != nil {
			t.Fatalf("unmarshal Explain: %v\n%s", err, exp)
		}
		out := make([]string, len(env.Plan.Joins))
		for i, j := range env.Plan.Joins {
			out[i] = j.Table
		}
		return out
	}

	t.Run("three_way_inner_join_reorders_huge_fact_last", func(t *testing.T) {
		tables := []string{"dim", "fact", "grp"}
		var rows [][]shardservice.Cell
		rows = append(rows, factRows...)
		rows = append(rows, dimRows...)
		rows = append(rows, grpRows...)
		runParity(t,
			`SELECT f.id, d.dlabel, g.gname FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id INNER JOIN grp AS g ON d.grp_id = g.id WHERE g.vip = true ORDER BY f.id`,
			tables, rows,
			func(t *testing.T, s *query.Statement) {
				got := parseExplainJoins(t, s)
				// Reordered stages must join dim and grp first, then probe fact last.
				if !slices.Equal(got, []string{"grp", "fact"}) {
					t.Fatalf("reordered 3-way join stages = %v, want [grp fact]", got)
				}
			},
		)
	})

	t.Run("four_way_inner_prefix_with_trailing_left_join", func(t *testing.T) {
		tables := []string{"dim", "fact", "grp", "extra"}
		var rows [][]shardservice.Cell
		rows = append(rows, factRows...)
		rows = append(rows, dimRows...)
		rows = append(rows, grpRows...)
		rows = append(rows, extraRows...)
		runParity(t,
			`SELECT f.id, d.dlabel, g.gname, e.note FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id INNER JOIN grp AS g ON d.grp_id = g.id LEFT JOIN extra AS e ON f.id = e.fid WHERE g.vip = true ORDER BY f.id`,
			tables, rows,
			func(t *testing.T, s *query.Statement) {
				got := parseExplainJoins(t, s)
				// Leading 3-way INNER prefix is reordered while trailing LEFT JOIN stays last.
				if !slices.Equal(got, []string{"grp", "fact", "extra"}) {
					t.Fatalf("reordered 4-way join stages = %v, want [grp fact extra]", got)
				}
			},
		)
	})

	t.Run("left_right_full_cross_joins_preserve_exact_semantics", func(t *testing.T) {
		tables := []string{"dim", "fact", "grp", "extra"}
		var rows [][]shardservice.Cell
		rows = append(rows, dimRows[:10]...)
		rows = append(rows, factRows[:20]...)
		rows = append(rows, grpRows...)
		rows = append(rows, extraRows[:5]...)
		for _, q := range []string{
			`SELECT d.id, e.note FROM dim AS d LEFT JOIN extra AS e ON d.id = e.fid ORDER BY d.id`,
			`SELECT d.id, e.note FROM dim AS d RIGHT JOIN extra AS e ON d.id = e.fid ORDER BY e.fid, d.id`,
			`SELECT d.id, e.fid FROM dim AS d FULL JOIN extra AS e ON d.id = e.fid ORDER BY COALESCE(d.id, 999), COALESCE(e.fid, 999)`,
			`SELECT d.id, g.id FROM dim AS d LEFT JOIN extra AS e ON d.id = e.fid INNER JOIN grp AS g ON d.grp_id = g.id ORDER BY d.id, g.id`,
			`SELECT g.id, e.fid FROM grp AS g CROSS JOIN extra AS e WHERE g.id < 2 ORDER BY g.id, e.fid`,
		} {
			runParity(t, q, tables, rows, nil)
		}
	})

	t.Run("equijoin_and_left_join_constant_filter_propagation_to_shards", func(t *testing.T) {
		client, snap, _ := newWideTwoShardCluster(t, 10, 512)
		transport := &inspectingShardTransport{inner: client}
		refTransport := &inspectingShardTransport{inner: client}
		exec := NewExecutor(transport, NewCatalogHolder(snap), Options{})
		refExec := NewExecutor(refTransport, NewCatalogHolder(snap), Options{})
		refExec.wholeDocuments = true

		// Neither `id` nor `uid` is the shard key (`/tenant_id`).
		// INNER JOIN: `w.id = 4` AND `w.id = u.uid` must push `"uid" = ?` onto `users` shard scan!
		innerSQL := `SELECT w.id, u.name FROM wide_items AS w INNER JOIN users AS u ON w.id = u.uid WHERE w.id = 4 ORDER BY w.id`
		transport.reset()
		gotInner, err := exec.Query(t.Context(), Query{SQL: innerSQL, Class: ClassBatch})
		if err != nil {
			t.Fatal(err)
		}
		sqls := strings.Join(transport.recordedSQLs(), "\n")
		if !strings.Contains(sqls, `FROM "users" WHERE "uid" = ?`) {
			t.Fatalf("expected propagated join-key filter on users shard scan, got:\n%s", sqls)
		}
		wantInner, err := refExec.Query(t.Context(), Query{SQL: innerSQL, Class: ClassBatch})
		if err != nil {
			t.Fatal(err)
		}
		if gotInner.Rows.Len() != 1 || joinedSQLCells(shardtest.JSONRow(&gotInner.Rows, 0)) != joinedSQLCells(shardtest.JSONRow(&wantInner.Rows, 0)) {
			t.Fatalf("inner join propagated filter mismatch: got=%v want=%v", gotInner.Rows, wantInner.Rows)
		}

		// LEFT JOIN with unmatched left row (id=5 has no matching user since users only seeded even i):
		// `w.id = 5` propagates `"uid" = ?` to `users` AND still preserves unmatched left row with NULL u.name!
		leftUnmatchedSQL := `SELECT w.id, u.name FROM wide_items AS w LEFT JOIN users AS u ON w.id = u.uid WHERE w.id = 5`
		transport.reset()
		gotLeft, err := exec.Query(t.Context(), Query{SQL: leftUnmatchedSQL, Class: ClassBatch})
		if err != nil {
			t.Fatal(err)
		}
		leftSQLs := strings.Join(transport.recordedSQLs(), "\n")
		if !strings.Contains(leftSQLs, `FROM "users" WHERE "uid" = ?`) {
			t.Fatalf("expected directional LEFT JOIN filter on users shard scan, got:\n%s", leftSQLs)
		}
		if gotLeft.Rows.Len() != 1 || joinedSQLCells(shardtest.JSONRow(&gotLeft.Rows, 0)) != "5|null" {
			t.Fatalf("LEFT JOIN unmatched row = %v, want [5|null]", gotLeft.Rows)
		}

		// LEFT JOIN anti-join (`AND u.name IS NULL`) with matched row (id=4): must still return 0 rows!
		leftAntiMatchedSQL := `SELECT w.id FROM wide_items AS w LEFT JOIN users AS u ON w.id = u.uid WHERE w.id = 4 AND u.name IS NULL`
		gotAnti, err := exec.Query(t.Context(), Query{SQL: leftAntiMatchedSQL, Class: ClassBatch})
		if err != nil {
			t.Fatal(err)
		}
		if gotAnti.Rows.Len() != 0 {
			t.Fatalf("LEFT JOIN anti-join matched row should return 0 rows, got %v", gotAnti.Rows)
		}
	})

	t.Run("planCoordinator_explain_includes_dphyp_order_and_projection", func(t *testing.T) {
		client, _ := newTwoShardCluster(t, 3)
		t.Cleanup(func() { _ = client.Close() })
		cfg := testConfig(t)
		cfg.Placements = append(cfg.Placements,
			distribution.TablePlacement{Table: "dim", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
			distribution.TablePlacement{Table: "grp", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
		)
		stats := []TableStatistics{
			{Table: "messages", Rows: queryplanner.ExactEstimate(100000), RowBytes: queryplanner.ExactEstimate(256), Columns: []ColumnStatistics{{Path: "/dim_id", Distinct: queryplanner.ExactEstimate(100)}}},
			{Table: "dim", Rows: queryplanner.ExactEstimate(100), RowBytes: queryplanner.ExactEstimate(64), Columns: []ColumnStatistics{{Path: "/id", Distinct: queryplanner.ExactEstimate(100)}, {Path: "/grp_id", Distinct: queryplanner.ExactEstimate(5)}}},
			{Table: "grp", Rows: queryplanner.ExactEstimate(5), RowBytes: queryplanner.ExactEstimate(32), Columns: []ColumnStatistics{{Path: "/id", Distinct: queryplanner.ExactEstimate(5)}}},
		}
		snap, err := NewSnapshotWithPlannerMetadata(cfg, testEndpoints(), 9, nil, stats)
		if err != nil {
			t.Fatal(err)
		}
		exec := NewExecutor(client, NewCatalogHolder(snap), Options{})
		sqlText := `SELECT m.n, d.label, g.name FROM messages AS m INNER JOIN dim AS d ON m.dim_id = d.id INNER JOIN grp AS g ON d.grp_id = g.id`
		prep, err := snap.Prepare(t.Context(), sqlText)
		if err != nil {
			t.Fatal(err)
		}
		sp, err := exec.planCoordinator(t.Context(), snap, Query{SQL: sqlText, Class: ClassBatch}, prep, DefaultProfiles()[ClassBatch], nil)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(sp.explanation.PhysicalPlan, "JoinPlan algorithm=dphyp") ||
			!strings.Contains(sp.explanation.PhysicalPlan, "order=[") ||
			!strings.Contains(sp.explanation.PhysicalPlan, "projection=[dim_id,n]") ||
			!strings.Contains(sp.explanation.PhysicalPlan, "projection=[grp_id,id,label]") ||
			!strings.Contains(sp.explanation.PhysicalPlan, "projection=[id,name]") {
			t.Fatalf("unexpected EXPLAIN plan:\n%s", sp.explanation.PhysicalPlan)
		}
	})
}

func TestLiveRF3CoordinatorProjectionAndJoinOrder(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(t.Context(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}

	// Seed wide rows spanning both RF3 shard groups ("left" and "right") using
	// 2 KiB payload blobs plus missing vs explicit-null optional fields via pgwire.
	writer := openSQLDiagnosticWireSession(t, h.server)
	blob := strings.Repeat("R", 2048)
	seedDocs := []struct {
		id     string
		n      int
		grp    int
		sortK  int
		hasN   bool
		isNull bool
	}{
		{h.leftKey, 10, 1, 40, false, false},
		{h.leftKey2, 20, 2, 30, true, true},
		{h.rightKey, 30, 1, 20, true, false},
		{h.rightKey2, 40, 2, 10, false, false},
	}
	for _, d := range seedDocs {
		doc := map[string]any{
			"id":      d.id,
			"n":       d.n,
			"grp":     d.grp,
			"sort_k":  d.sortK,
			"payload": blob,
		}
		if d.hasN {
			if d.isNull {
				doc["note"] = nil
			} else {
				doc["note"] = "present-" + d.id
			}
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		insSQL := fmt.Sprintf(`INSERT INTO messages VALUES ('%s')`, strings.ReplaceAll(string(raw), "'", "''"))
		wireRequireOK(t, writer.query(t, insSQL), 'I')
	}

	cases := []struct {
		name       string
		sql        string
		wantRows   []string
		wantExpSub string
	}{
		{
			name:       "rf3_wide_projected_order_by_unprojected",
			sql:        `SELECT n FROM messages ORDER BY -sort_k LIMIT 3`,
			wantRows:   []string{"10", "20", "30"},
			wantExpSub: `projection=[n,sort_k]`,
		},
		{
			name:       "rf3_count_star_zero_col_projection",
			sql:        `SELECT COUNT(*) FROM messages HAVING COUNT(*) > 0`,
			wantRows:   []string{"4"},
			wantExpSub: `projection=[]`,
		},
		{
			name:       "rf3_group_by_and_window",
			sql:        `SELECT grp, SUM(n), ROW_NUMBER() OVER (ORDER BY grp) FROM messages GROUP BY grp ORDER BY grp`,
			wantRows:   []string{"1|40|1", "2|60|2"},
			wantExpSub: `projection=[grp,n]`,
		},
		{
			name:       "rf3_three_way_self_join_ordered",
			sql:        `SELECT a.n, b.grp, c.n FROM messages AS a INNER JOIN messages AS b ON a.id = b.id INNER JOIN messages AS c ON b.n = c.n WHERE c.n >= 30 ORDER BY a.n`,
			wantRows:   []string{"30|1|30", "40|2|40"},
			wantExpSub: `JoinPlan algorithm=dphyp`,
		},
		{
			name:       "rf3_is_missing_wildcard_fallback",
			sql:        `SELECT n FROM messages WHERE note IS MISSING ORDER BY -n`,
			wantRows:   []string{"40", "10"},
			wantExpSub: `projection=*`,
		},
		{
			name:       "rf3_select_star_preserves_full_row",
			sql:        `SELECT COUNT(*) FROM (SELECT * FROM messages WHERE n >= 20) AS d`,
			wantRows:   []string{"3"},
			wantExpSub: `projection=*`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := Query{SQL: tc.sql, Class: ClassBatch}
			exp, err := h.executor.Explain(ctx, q)
			if err != nil {
				t.Fatalf("Explain: %v", err)
			}
			if !strings.Contains(exp.PhysicalPlan, tc.wantExpSub) {
				t.Fatalf("EXPLAIN missing %q:\n%s", tc.wantExpSub, exp.PhysicalPlan)
			}
			res, err := h.executor.Query(ctx, q)
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			if res.PlanFingerprint != exp.PlanFingerprint || res.ShardsFanned != 2 {
				t.Fatalf("EXPLAIN/result mismatch: exp=%+v res=%+v", exp, res)
			}
			var got []string
			for _, r := range shardtest.JSONRows(&res.Rows) {
				got = append(got, joinedSQLCells(r))
			}
			if !reflect.DeepEqual(got, tc.wantRows) {
				t.Fatalf("got %v, want %v", got, tc.wantRows)
			}
		})
	}
}

func BenchmarkCoordinatorWideTableProjectionPushdown(b *testing.B) {
	// 256 rows total (128 per shard), ~4 KiB payload per row (~1 MiB raw table).
	client, snap, _ := newWideTwoShardCluster(b, 128, 3584)
	q := Query{
		SQL:   `SELECT id, n FROM wide_items ORDER BY -n LIMIT 20`,
		Class: ClassBatch,
	}

	b.Run("before_full_row_select_star", func(b *testing.B) {
		tr := &inspectingShardTransport{inner: client}
		exec := NewExecutor(tr, NewCatalogHolder(snap), Options{})
		exec.wholeDocuments = true
		// Warm up once and measure exact per-op shard wire payload bytes.
		tr.reset()
		if res, err := exec.Query(context.Background(), q); err != nil || res.Rows.Len() != 20 {
			b.Fatalf("warmup: res=%v err=%v", res, err)
		}
		wireBytes := float64(tr.cellBytes.Load())
		tr.skipRecord = true

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			res, err := exec.Query(context.Background(), q)
			if err != nil || res.Rows.Len() != 20 {
				b.Fatalf("Query: err=%v", err)
			}
		}
		b.ReportMetric(wireBytes, "shard_bytes/op")
	})

	b.Run("after_projection_pushdown", func(b *testing.B) {
		tr := &inspectingShardTransport{inner: client}
		exec := NewExecutor(tr, NewCatalogHolder(snap), Options{})
		tr.reset()
		if res, err := exec.Query(context.Background(), q); err != nil || res.Rows.Len() != 20 {
			b.Fatalf("warmup: res=%v err=%v", res, err)
		}
		wireBytes := float64(tr.cellBytes.Load())
		tr.skipRecord = true

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			res, err := exec.Query(context.Background(), q)
			if err != nil || res.Rows.Len() != 20 {
				b.Fatalf("Query: err=%v", err)
			}
		}
		b.ReportMetric(wireBytes, "shard_bytes/op")
	})
}

func buildBenchNamedSnapshots(b *testing.B, tables []string, inputRows [][]shardservice.Cell) ([]query.NamedSnapshot, []int) {
	b.Helper()
	tableCounts := make([]int, len(tables))
	builders := make([]*store.Builder, len(tables))
	collections := make([]*store.Table, len(tables))
	for _, row := range inputRows {
		idx, _ := sourceIndex(row[1], len(tables))
		tableCounts[idx]++
	}
	for i := range tables {
		if tableCounts[i] > coordinatorBuilderThreshold {
			var err error
			builders[i], err = store.NewBuilder(store.Options{})
			if err != nil {
				b.Fatal(err)
			}
		} else {
			collections[i] = &store.Table{}
		}
	}
	var keyBuf [24]byte
	for ord, row := range inputRows {
		idx, _ := sourceIndex(row[1], len(tables))
		key := byteview.String(strconv.AppendInt(keyBuf[:0], int64(ord), 10))
		if bld := builders[idx]; bld != nil {
			if err := bld.Append(key, row[0].Bytes); err != nil {
				b.Fatal(err)
			}
		} else if _, err := collections[idx].Put(key, row[0].Bytes); err != nil {
			b.Fatal(err)
		}
	}
	named := make([]query.NamedSnapshot, len(tables))
	for i, table := range tables {
		col := collections[i]
		if builders[i] != nil {
			var err error
			col, err = builders[i].Build()
			if err != nil {
				b.Fatal(err)
			}
		}
		snap, err := col.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		named[i] = query.NamedSnapshot{Name: table, Snapshot: snap}
	}
	return named, tableCounts
}

func BenchmarkCoordinatorMultiWayJoinOrder(b *testing.B) {
	ctx := context.Background()
	profile := DefaultProfiles()[ClassBatch]

	// 3-way join: fact (4000 rows) JOIN dim (200 rows) JOIN grp (1 post-filter row).
	// Authored order materializes 4000 (fact x dim) intermediate tuples;
	// cost-based order joins dim x grp first (20 tuples) then probes fact (400 rows).
	threeWaySQL := `SELECT f.id, d.label, g.name FROM fact AS f INNER JOIN dim AS d ON f.dim_id = d.id INNER JOIN grp AS g ON d.grp_id = g.id`
	threeWayParsed, err := sqlast.Parse(threeWaySQL)
	if err != nil {
		b.Fatal(err)
	}
	threeWayTables := coordinatorPhysicalTables(threeWayParsed)
	threeWayInput := makeBenchThreeWayJoinInput(4000, 200, 10)
	threeWayNamed, threeWayCounts := buildBenchNamedSnapshots(b, threeWayTables, threeWayInput)

	b.Run("three_way_exec_before_authored_order", func(b *testing.B) {
		compiled, err := query.PrepareParsedStatementWithParameterTypes(threeWaySQL, threeWayParsed, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer compiled.Release()
		src := query.FromNamedSnapshots(threeWayNamed, compiled.Table())
		var exec query.Exec
		defer exec.Release()
		exec.Options.ResultRows = int(min(profile.MaxAggregateRows, uint64(^uint(0)>>1)))
		exec.Options.ResultBytes = int64(profile.MaxAggregateBytes)
		exec.Options.IntermediateBytes = exec.Options.ResultBytes

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			cur, err := compiled.RunInto(&exec, src, nil)
			if err != nil {
				b.Fatal(err)
			}
			rows, err := ownCursorRows(context.Background(), nil, &cur, len(compiled.Columns()))
			runtime.KeepAlive(src)
			if err != nil || rows.Len() != 400 {
				b.Fatalf("authored 3-way join: len=%d err=%v", rows.Len(), err)
			}
		}
	})

	b.Run("three_way_exec_after_cost_based_order", func(b *testing.B) {
		compiled, err := query.PrepareParsedStatementWithParameterTypes(threeWaySQL, threeWayParsed, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer compiled.Release()
		if err := optimizeCoordinatorStatementJoins(compiled, nil, threeWayTables, threeWayCounts, nil); err != nil {
			b.Fatal(err)
		}
		src := query.FromNamedSnapshots(threeWayNamed, compiled.Table())
		var exec query.Exec
		defer exec.Release()
		exec.Options.ResultRows = int(min(profile.MaxAggregateRows, uint64(^uint(0)>>1)))
		exec.Options.ResultBytes = int64(profile.MaxAggregateBytes)
		exec.Options.IntermediateBytes = exec.Options.ResultBytes

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			cur, err := compiled.RunInto(&exec, src, nil)
			if err != nil {
				b.Fatal(err)
			}
			rows, err := ownCursorRows(context.Background(), nil, &cur, len(compiled.Columns()))
			runtime.KeepAlive(src)
			if err != nil || rows.Len() != 400 {
				b.Fatalf("optimized 3-way join: len=%d err=%v", rows.Len(), err)
			}
		}
	})

	b.Run("three_way_full_ingest_before_authored", func(b *testing.B) {
		compiled, err := query.PrepareParsedStatementWithParameterTypes(threeWaySQL, threeWayParsed, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer compiled.Release()

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			rows, err := evalCoordinatorRowsNoJoinOptBench(ctx, compiled, threeWayTables, threeWayInput, profile)
			if err != nil || rows.Len() != 400 {
				b.Fatalf("authored 3-way join: len=%d err=%v", rows.Len(), err)
			}
		}
	})

	b.Run("three_way_full_ingest_after_cost_based", func(b *testing.B) {
		compiled, err := query.PrepareParsedStatementWithParameterTypes(threeWaySQL, threeWayParsed, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer compiled.Release()

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var cancel query.CancelFlag
			rows, err := evalCoordinatorRows(ctx, compiled, threeWayParsed, threeWayTables, rowsOfJSON(threeWayInput), profile, nil, &cancel, nil)
			if err != nil || rows.Len() != 400 {
				b.Fatalf("optimized 3-way join: len=%d err=%v", rows.Len(), err)
			}
		}
	})

	// 2-way selective join: small (16 rows, id 0..15) INNER JOIN big (4096 rows, sid 0..4095).
	// Authored order builds a 4096-row hash table on big;
	// cost-based swap builds a 16-row hash table on small and probes big.
	twoWaySQL := `SELECT s.label, b.id, b.val FROM small_t AS s INNER JOIN big_t AS b ON s.id = b.sid`
	twoWayParsed, err := sqlast.Parse(twoWaySQL)
	if err != nil {
		b.Fatal(err)
	}
	twoWayTables := coordinatorPhysicalTables(twoWayParsed)
	twoWayInput := makeBenchTwoWayJoinInput(16, 4096)
	twoWayNamed, twoWayCounts := buildBenchNamedSnapshots(b, twoWayTables, twoWayInput)

	b.Run("two_way_exec_before_authored_build_big", func(b *testing.B) {
		compiled, err := query.PrepareParsedStatementWithParameterTypes(twoWaySQL, twoWayParsed, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer compiled.Release()
		src := query.FromNamedSnapshots(twoWayNamed, compiled.Table())
		var exec query.Exec
		defer exec.Release()
		exec.Options.ResultRows = int(min(profile.MaxAggregateRows, uint64(^uint(0)>>1)))
		exec.Options.ResultBytes = int64(profile.MaxAggregateBytes)
		exec.Options.IntermediateBytes = exec.Options.ResultBytes

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			cur, err := compiled.RunInto(&exec, src, nil)
			if err != nil {
				b.Fatal(err)
			}
			rows, err := ownCursorRows(context.Background(), nil, &cur, len(compiled.Columns()))
			runtime.KeepAlive(src)
			if err != nil || rows.Len() != 16 {
				b.Fatalf("authored 2-way join: len=%d err=%v", rows.Len(), err)
			}
		}
	})

	b.Run("two_way_exec_after_cost_based_build_small", func(b *testing.B) {
		compiled, err := query.PrepareParsedStatementWithParameterTypes(twoWaySQL, twoWayParsed, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer compiled.Release()
		if err := optimizeCoordinatorStatementJoins(compiled, nil, twoWayTables, twoWayCounts, nil); err != nil {
			b.Fatal(err)
		}
		src := query.FromNamedSnapshots(twoWayNamed, compiled.Table())
		var exec query.Exec
		defer exec.Release()
		exec.Options.ResultRows = int(min(profile.MaxAggregateRows, uint64(^uint(0)>>1)))
		exec.Options.ResultBytes = int64(profile.MaxAggregateBytes)
		exec.Options.IntermediateBytes = exec.Options.ResultBytes

		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			cur, err := compiled.RunInto(&exec, src, nil)
			if err != nil {
				b.Fatal(err)
			}
			rows, err := ownCursorRows(context.Background(), nil, &cur, len(compiled.Columns()))
			runtime.KeepAlive(src)
			if err != nil || rows.Len() != 16 {
				b.Fatalf("optimized 2-way join: len=%d err=%v", rows.Len(), err)
			}
		}
	})

	runtime.KeepAlive(threeWayNamed)
	runtime.KeepAlive(twoWayNamed)
}

func makeBenchThreeWayJoinInput(nFact, nDim, nGrpDomain int) [][]shardservice.Cell {
	// Alphabetical coordinatorPhysicalTables order: ["dim"=0, "fact"=1, "grp"=2].
	// grp contains 1 surviving row (simulating shard-side selective filter pushdown
	// out of nGrpDomain distinct groups), matching 10% of dim and fact.
	rows := make([][]shardservice.Cell, 0, nFact+nDim+1)
	for i := range nDim {
		rows = append(rows, []shardservice.Cell{
			{Bytes: fmt.Appendf(nil, `{"id":%d,"grp_id":%d,"label":"d-%03d"}`, i, i%nGrpDomain, i)},
			{Bytes: []byte("0")},
		})
	}
	for i := range nFact {
		rows = append(rows, []shardservice.Cell{
			{Bytes: fmt.Appendf(nil, `{"id":%d,"dim_id":%d,"val":%d}`, i, i%nDim, i*7)},
			{Bytes: []byte("1")},
		})
	}
	rows = append(rows, []shardservice.Cell{
		{Bytes: []byte(`{"id":0,"name":"g-00","vip":true}`)},
		{Bytes: []byte("2")},
	})
	return rows
}

func makeBenchTwoWayJoinInput(nSmall, nBig int) [][]shardservice.Cell {
	// Alphabetical coordinatorPhysicalTables order: ["big_t"=0, "small_t"=1].
	// Selective 1:1 foreign-key match on ids 0..nSmall-1 out of nBig rows.
	rows := make([][]shardservice.Cell, 0, nSmall+nBig)
	for i := range nBig {
		rows = append(rows, []shardservice.Cell{
			{Bytes: fmt.Appendf(nil, `{"id":%d,"sid":%d,"val":%d}`, i, i, i*3)},
			{Bytes: []byte("0")},
		})
	}
	for i := range nSmall {
		rows = append(rows, []shardservice.Cell{
			{Bytes: fmt.Appendf(nil, `{"id":%d,"label":"s-%02d"}`, i, i)},
			{Bytes: []byte("1")},
		})
	}
	return rows
}

// evalCoordinatorRowsNoJoinOptBench mirrors pre-optimization evalCoordinatorRows
// (exact same snapshot ingestion + arena output, without OptimizeJoins) so the
// benchmark isolates the exact gain from cost-based join ordering.
func evalCoordinatorRowsNoJoinOptBench(
	ctx context.Context,
	compiled *query.Statement,
	tables []string,
	inputRows [][]shardservice.Cell,
	profile Profile,
) (colwire.Rows, error) {
	builders := make([]*store.Builder, len(tables))
	collections := make([]*store.Table, len(tables))
	tableCounts := make([]int, len(tables))
	for _, row := range inputRows {
		idx, _ := sourceIndex(row[1], len(tables))
		tableCounts[idx]++
	}
	for i := range tables {
		if tableCounts[i] > coordinatorBuilderThreshold {
			var err error
			builders[i], err = store.NewBuilder(store.Options{})
			if err != nil {
				return colwire.Rows{}, err
			}
		} else {
			collections[i] = &store.Table{}
		}
	}
	var keyBuf [24]byte
	for ord, row := range inputRows {
		idx, _ := sourceIndex(row[1], len(tables))
		key := byteview.String(strconv.AppendInt(keyBuf[:0], int64(ord), 10))
		if b := builders[idx]; b != nil {
			if err := b.Append(key, row[0].Bytes); err != nil {
				return colwire.Rows{}, err
			}
		} else {
			if _, err := collections[idx].Put(key, row[0].Bytes); err != nil {
				return colwire.Rows{}, err
			}
		}
	}
	named := make([]query.NamedSnapshot, len(tables))
	for i, table := range tables {
		col := collections[i]
		if builders[i] != nil {
			var err error
			col, err = builders[i].Build()
			if err != nil {
				return colwire.Rows{}, err
			}
		}
		snap, err := col.Snapshot()
		if err != nil {
			return colwire.Rows{}, err
		}
		named[i] = query.NamedSnapshot{Name: table, Snapshot: snap}
	}
	src := query.FromNamedSnapshots(named, compiled.Table())
	var exec query.Exec
	defer exec.Release()
	exec.Options.ResultRows = int(min(profile.MaxAggregateRows, uint64(^uint(0)>>1)))
	exec.Options.ResultBytes = int64(profile.MaxAggregateBytes)
	exec.Options.IntermediateBytes = exec.Options.ResultBytes
	cur, err := compiled.RunInto(&exec, src, nil)
	if err != nil {
		return colwire.Rows{}, err
	}
	rows, err := ownCursorRows(context.Background(), nil, &cur, len(compiled.Columns()))
	runtime.KeepAlive(src)
	return rows, err
}

// sourceIndex reads a source row's table ordinal.
func sourceIndex(cell shardservice.Cell, tables int) (int, bool) {
	n, err := strconv.Atoi(string(cell.Bytes))
	return n, err == nil && n >= 0 && n < tables
}
