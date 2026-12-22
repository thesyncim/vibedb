package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type countingShardTransport struct {
	inner ShardTransport

	mu     sync.Mutex
	calls  int
	shards []string
	sqls   []string
}

func (c *countingShardTransport) Do(
	ctx context.Context,
	address string,
	req *shardservice.ShardRequest,
) (*shardservice.ShardResponse, error) {
	if req != nil && req.SQL != "" {
		c.mu.Lock()
		c.calls++
		c.shards = append(c.shards, string(req.Shard))
		c.sqls = append(c.sqls, req.SQL)
		c.mu.Unlock()
	}
	return c.inner.Do(ctx, address, req)
}

func (c *countingShardTransport) DoBatches(
	ctx context.Context,
	address string,
	req *shardservice.ShardRequest,
	fn func(*shardservice.ShardResponse) error,
) error {
	if req != nil && req.SQL != "" {
		c.mu.Lock()
		c.calls++
		c.shards = append(c.shards, string(req.Shard))
		c.sqls = append(c.sqls, req.SQL)
		c.mu.Unlock()
	}
	return c.inner.DoBatches(ctx, address, req, fn)
}

func (c *countingShardTransport) reset() {
	c.mu.Lock()
	c.calls = 0
	c.shards = c.shards[:0]
	c.sqls = c.sqls[:0]
	c.mu.Unlock()
}

func (c *countingShardTransport) snapshot() (int, []string, []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	shards := append([]string(nil), c.shards...)
	sqls := append([]string(nil), c.sqls...)
	return c.calls, shards, sqls
}

type viewTestCluster struct {
	executor  *Executor
	transport *countingShardTransport
	client    *Client
}

func newFourShardUsersCluster(tb testing.TB, rowCount int) *viewTestCluster {
	tb.Helper()
	const version distribution.RoutingVersion = 3
	b1 := distribution.KeyspacePoint{0x40}
	b2 := distribution.KeyspacePoint{0x80}
	b3 := distribution.KeyspacePoint{0xc0}
	manifest, err := distribution.NewManifest("users_dist", version, []distribution.Shard{
		{
			ID: "-40", AllocationGeneration: 1, Epoch: 1,
			Leaders: []distribution.EndpointID{"ep-0"},
			Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Point: b1}},
		},
		{
			ID: "40-80", AllocationGeneration: 2, Epoch: 1,
			Leaders: []distribution.EndpointID{"ep-1"},
			Range:   distribution.KeyRange{Start: b1, End: distribution.KeyspaceEnd{Point: b2}},
		},
		{
			ID: "80-c0", AllocationGeneration: 3, Epoch: 1,
			Leaders: []distribution.EndpointID{"ep-2"},
			Range:   distribution.KeyRange{Start: b2, End: distribution.KeyspaceEnd{Point: b3}},
		},
		{
			ID: "c0-", AllocationGeneration: 4, Epoch: 1,
			Leaders: []distribution.EndpointID{"ep-3"},
			Range:   distribution.KeyRange{Start: b3, End: distribution.KeyspaceEnd{Max: true}},
		},
	})
	if err != nil {
		tb.Fatalf("NewManifest: %v", err)
	}

	type shardSpec struct {
		addr string
		own  shardservice.Ownership
	}
	specs := []shardSpec{
		{addr: "shard-0", own: shardservice.Ownership{Distribution: "users_dist", Shard: "-40", AllocationGeneration: 1, Epoch: 1, RoutingVersion: version}},
		{addr: "shard-1", own: shardservice.Ownership{Distribution: "users_dist", Shard: "40-80", AllocationGeneration: 2, Epoch: 1, RoutingVersion: version}},
		{addr: "shard-2", own: shardservice.Ownership{Distribution: "users_dist", Shard: "80-c0", AllocationGeneration: 3, Epoch: 1, RoutingVersion: version}},
		{addr: "shard-3", own: shardservice.Ownership{Distribution: "users_dist", Shard: "c0-", AllocationGeneration: 4, Epoch: 1, RoutingVersion: version}},
	}

	nodes := make(map[string]shardNode, len(specs))
	byShard := make(map[distribution.ShardID]shardNode, len(specs))
	dir := tb.TempDir()
	for _, spec := range specs {
		db, err := sqldriver.InitializeShardStore(
			filepath.Join(dir, spec.addr+".vdb"),
			sqldriver.ShardStoreBinding{
				Distribution:         spec.own.Distribution,
				Shard:                spec.own.Shard,
				AllocationGeneration: spec.own.AllocationGeneration,
			},
		)
		if err != nil {
			tb.Fatalf("InitializeShardStore %s: %v", spec.addr, err)
		}
		tb.Cleanup(func() { _ = db.Close() })
		srv, err := shardservice.NewServer(db, spec.own, shardservice.Options{})
		if err != nil {
			tb.Fatalf("NewServer %s: %v", spec.addr, err)
		}
		tb.Cleanup(func() { _ = srv.Close() })
		node := shardNode{address: spec.addr, own: spec.own, server: srv}
		nodes[spec.addr] = node
		byShard[spec.own.Shard] = node
	}

	client := NewClient(dialer(nodes))
	tb.Cleanup(func() { _ = client.Close() })

	execSeed := func(node shardNode, sqlText string, params ...shardservice.Param) {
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
		if _, err := client.Do(context.Background(), node.address, req); err != nil {
			tb.Fatalf("seed %q on %s: %v", sqlText, node.address, err)
		}
	}

	usersDDL := `CREATE TABLE users (
		id INTEGER PRIMARY KEY,
		name STRING NOT NULL,
		tenant_id STRING NOT NULL,
		status STRING NOT NULL,
		tier STRING NOT NULL,
		price INTEGER NOT NULL,
		secret STRING NOT NULL
	)`
	ordersDDL := `CREATE TABLE orders (
		id INTEGER PRIMARY KEY,
		user_id INTEGER NOT NULL,
		total INTEGER NOT NULL
	)`
	for _, spec := range specs {
		node := nodes[spec.addr]
		execSeed(node, usersDDL)
		execSeed(node, ordersDDL)
	}

	mapper := distribution.NewNativeMapper(1)
	statuses := []string{"active", "inactive", "x", "trial"}
	tiers := []string{"gold", "pro", "free"}
	tenants := []string{"t1", "t2", "t3"}
	shardHits := make(map[distribution.ShardID]int)

	for id := 1; id <= rowCount; id++ {
		scalar, err := distribution.NewNumber(strconv.Itoa(id))
		if err != nil {
			tb.Fatalf("NewNumber(%d): %v", id, err)
		}
		point, err := mapper.PointFor([]distribution.Scalar{scalar})
		if err != nil {
			tb.Fatalf("PointFor(%d): %v", id, err)
		}
		shardID, ok := manifest.ResolvePoint(point)
		if !ok {
			tb.Fatalf("ResolvePoint(%d): unresolved", id)
		}
		shardHits[shardID]++
		node := byShard[shardID]

		status := statuses[id%len(statuses)]
		tier := tiers[id%len(tiers)]
		tenant := tenants[id%len(tenants)]
		if id == 42 {
			// Pin id=42 to active + gold so point-lookup tests have a deterministic live row.
			status = "active"
			tier = "gold"
			tenant = "t1"
		}
		execSeed(
			node,
			`INSERT INTO users (id, name, tenant_id, status, tier, price, secret) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			shardservice.NumberParam(strconv.Itoa(id)),
			shardservice.StringParam(fmt.Sprintf("user-%d", id)),
			shardservice.StringParam(tenant),
			shardservice.StringParam(status),
			shardservice.StringParam(tier),
			shardservice.NumberParam(strconv.Itoa(id*10)),
			shardservice.StringParam(fmt.Sprintf("sec-%d", id)),
		)
		if id <= 12 {
			execSeed(
				node,
				`INSERT INTO orders (id, user_id, total) VALUES (?, ?, ?)`,
				shardservice.NumberParam(strconv.Itoa(id)),
				shardservice.NumberParam(strconv.Itoa(id)),
				shardservice.NumberParam(strconv.Itoa(id*100)),
			)
		}
	}
	if rowCount >= 40 && len(shardHits) < 4 {
		tb.Fatalf("expected rows across all 4 shards, got %v", shardHits)
	}

	config := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "users_dist", Arity: 1, MapperVersion: 1}},
		Placements: []distribution.TablePlacement{
			{Table: "users", Distribution: "users_dist", Columns: []string{"/id"}},
			{Table: "orders", Distribution: "users_dist", Columns: []string{"/id"}},
		},
		Manifests: []*distribution.Manifest{manifest},
	}
	snap, err := NewSnapshot(config, map[distribution.EndpointID]string{
		"ep-0": "shard-0",
		"ep-1": "shard-1",
		"ep-2": "shard-2",
		"ep-3": "shard-3",
	}, 1)
	if err != nil {
		tb.Fatalf("NewSnapshot: %v", err)
	}
	counting := &countingShardTransport{inner: client}
	executor := NewExecutor(counting, NewCatalogHolder(snap), Options{})
	return &viewTestCluster{
		executor:  executor,
		transport: counting,
		client:    client,
	}
}

func newViewTestBackend(executor *Executor) *PostgreSQLBackend {
	return &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return serviceauthz.Authority{Node: rafttransport.NodeID{1}, Generation: 1}, nil
		},
	}
}

// cteViewSession reads views the way PostgreSQL defines them: every view is a
// WITH query in front of the statement. It is the oracle for expansion.
type cteViewSession struct {
	pgwire.BackendSession
	with string
}

func newCTEViewSession(session pgwire.BackendSession, ddls ...string) cteViewSession {
	views := make([]string, len(ddls))
	for i, ddl := range ddls {
		name, body, _ := strings.Cut(strings.TrimPrefix(ddl, "CREATE VIEW "), " AS ")
		views[i] = name + " AS (" + body + ")"
	}
	return cteViewSession{BackendSession: session, with: "WITH " + strings.Join(views, ", ") + " "}
}

func (s cteViewSession) Prepare(ctx context.Context, text string) (pgwire.BackendStatement, error) {
	if query, ok := strings.CutPrefix(text, "EXPLAIN "); ok {
		return s.BackendSession.Prepare(ctx, "EXPLAIN "+s.with+query)
	}
	return s.BackendSession.Prepare(ctx, s.with+text)
}

// expandViewText expands the views that a statement's text names.
func expandViewText(text string, expand func(*sqlast.SelectStmt) (string, bool, error)) (string, bool, error) {
	parsed, err := sqlast.ParseStatement(text)
	if err != nil {
		return "", false, err
	}
	expanded, viewed, err := expand(parsed.Select)
	return explainPrefix(parsed) + expanded, viewed, err
}

func createViewsOnSession(tb testing.TB, session pgwire.BackendSession, ddls ...string) {
	tb.Helper()
	for _, ddl := range ddls {
		stmt, err := session.Prepare(context.Background(), ddl)
		if err != nil {
			tb.Fatalf("Prepare(%q): %v", ddl, err)
		}
		if _, err := stmt.Exec(context.Background(), nil); err != nil {
			_ = stmt.Close()
			tb.Fatalf("Exec(%q): %v", ddl, err)
		}
		_ = stmt.Close()
	}
}

type queryResultSnapshot struct {
	columns []string
	rows    [][]string
}

func runSessionQuery(
	tb testing.TB,
	session pgwire.BackendSession,
	sqlText string,
	args []any,
) (queryResultSnapshot, error) {
	tb.Helper()
	stmt, err := session.Prepare(context.Background(), sqlText)
	if err != nil {
		return queryResultSnapshot{}, err
	}
	defer stmt.Close()

	var rows pgwire.BackendRows
	if err := stmt.QueryInto(context.Background(), args, &rows); err != nil {
		return queryResultSnapshot{}, err
	}

	cols := append([]string(nil), stmt.Columns()...)
	var out [][]string
	for rows.Next() {
		row := make([]string, len(cols))
		for i := range cols {
			cell := rows.Cell(i)
			if cell.IsNull() {
				row[i] = "<NULL>"
			} else {
				row[i] = string(cell.JSON())
			}
		}
		out = append(out, row)
	}
	if err := rows.Close(); err != nil {
		return queryResultSnapshot{}, err
	}
	return queryResultSnapshot{columns: cols, rows: out}, nil
}

func TestTransparentViewInlineRewriteUnit(t *testing.T) {
	reg := newDistributedViewRegistry(nil)
	reg.views = map[string]sqldriver.ViewInfo{
		"active_users": {
			Name:  "active_users",
			Query: `SELECT id, name, tenant_id, status, tier FROM users WHERE status = 'active'`,
		},
		"all_users": {
			Name:  "all_users",
			Query: `SELECT * FROM users WHERE status = 'active'`,
		},
		"or_users": {
			Name:  "or_users",
			Query: `SELECT id, name, status, tier FROM users WHERE status = 'active' OR status = 'x'`,
		},
		"aliased_source_view": {
			Name:  "aliased_source_view",
			Query: `SELECT u.id, u.name, u.tier FROM users AS u WHERE u.status = 'active'`,
		},
		"active_gold": {
			Name:  "active_gold",
			Query: `SELECT id, name FROM active_users WHERE tier = 'gold'`,
		},
		"tier3_view": {
			Name:  "tier3_view",
			Query: `SELECT id FROM active_gold WHERE id > 10`,
		},
		"renamed_view": {
			Name:    "renamed_view",
			Columns: []string{"uid", "uname"},
			Query:   `SELECT id, name FROM users WHERE status = 'active'`,
		},
		"grouped_view": {
			Name:  "grouped_view",
			Query: `SELECT tenant_id, COUNT(*) AS cnt FROM users GROUP BY tenant_id`,
		},
		"limited_view": {
			Name:  "limited_view",
			Query: `SELECT id, name FROM users ORDER BY id LIMIT 5`,
		},
		"distinct_view": {
			Name:  "distinct_view",
			Query: `SELECT DISTINCT tenant_id FROM users`,
		},
		"distinct_on_view": {
			Name:  "distinct_on_view",
			Query: `SELECT DISTINCT ON (tenant_id) tenant_id, id FROM users ORDER BY tenant_id, id`,
		},
		"joined_view": {
			Name:  "joined_view",
			Query: `SELECT u.id, o.total FROM users u JOIN orders o ON u.id = o.user_id`,
		},
		"computed_view": {
			Name:  "computed_view",
			Query: `SELECT id, price * 2 AS doubled FROM users`,
		},
		"union_view": {
			Name:  "union_view",
			Query: `SELECT id FROM users WHERE status = 'active' UNION ALL SELECT id FROM users WHERE tier = 'gold'`,
		},
		"window_view": {
			Name:  "window_view",
			Query: `SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM users`,
		},
		"cyc_a": {
			Name:  "cyc_a",
			Query: `SELECT id FROM cyc_b`,
		},
		"cyc_b": {
			Name:  "cyc_b",
			Query: `SELECT id FROM cyc_a`,
		},
	}

	for _, tc := range []struct{ name, sql, want string }{
		{"point_lookup_explicit_view",
			`SELECT id, name FROM active_users WHERE id = 42`,
			`SELECT "id", "name" FROM "users" WHERE "status" = 'active' AND "id" = 42`},
		{"select_star_explicit_view_expands_columns",
			`SELECT * FROM active_users WHERE id = 42`,
			`SELECT "id", "name", "tenant_id", "status", "tier" FROM "users" WHERE "status" = 'active' AND "id" = 42`},
		{"select_star_wildcard_view_keeps_star",
			`SELECT * FROM all_users WHERE id = 42`,
			`SELECT * FROM "users" WHERE "status" = 'active' AND "id" = 42`},
		{"or_precedence_with_alias",
			`SELECT a.id FROM or_users AS a WHERE a.status = 'x' OR a.tier = 'gold'`,
			`SELECT "id" FROM "users" WHERE ("status" = 'active' OR "status" = 'x') AND ("status" = 'x' OR "tier" = 'gold')`},
		{"view_internal_alias_remapped_to_outer_alias",
			`SELECT x.id, x.name FROM aliased_source_view x WHERE x.tier = 'gold'`,
			`SELECT "id", "name" FROM "users" WHERE "status" = 'active' AND "tier" = 'gold'`},
		{"nested_2_level_transparent_view",
			`SELECT id, name FROM active_gold WHERE id = 42`,
			`SELECT "id", "name" FROM "users" WHERE "status" = 'active' AND "tier" = 'gold' AND "id" = 42`},
		{"nested_3_level_transparent_view_no_outer_where",
			`SELECT * FROM tier3_view ORDER BY id LIMIT 3`,
			`SELECT "id" FROM "users" WHERE "status" = 'active' AND "tier" = 'gold' AND "id" > 10 ORDER BY "users"."id" LIMIT 3`},
		{"parameterized_query_preserves_placeholders",
			`SELECT id, name FROM active_users WHERE id = ? AND tier = ?`,
			`SELECT "id", "name" FROM "users" WHERE "status" = 'active' AND "id" = ? AND "tier" = ?`},
		{"explain_and_analyze_preserved",
			`EXPLAIN ANALYZE SELECT id, name FROM active_users WHERE id = 42`,
			`EXPLAIN ANALYZE SELECT "id", "name" FROM "users" WHERE "status" = 'active' AND "id" = 42`},
		{"as_of_system_time_without_outer_where",
			`SELECT id FROM active_users AS OF SYSTEM TIME '-5s' ORDER BY id LIMIT 2`,
			`SELECT "id" FROM "users" AS OF SYSTEM TIME '-5s' WHERE "status" = 'active' ORDER BY "users"."id" LIMIT 2`},
		{"as_of_system_time_with_outer_where",
			`SELECT id FROM active_users AS OF SYSTEM TIME '-5s' WHERE id = 42`,
			`SELECT "id" FROM "users" AS OF SYSTEM TIME '-5s' WHERE "status" = 'active' AND "id" = 42`},
		{"trailing_line_comments_safe",
			"SELECT id FROM active_users WHERE id = 42 -- keep comment",
			`SELECT "id" FROM "users" WHERE "status" = 'active' AND "id" = 42`},
		{"trailing_line_comment_no_outer_where",
			"SELECT id FROM active_users -- keep comment",
			`SELECT "id" FROM "users" WHERE "status" = 'active'`},
		{"string_literal_with_clause_keywords_in_where",
			`SELECT id FROM active_users WHERE name = 'ORDER BY GROUP LIMIT' ORDER BY id LIMIT 1`,
			`SELECT "id" FROM "users" WHERE "status" = 'active' AND "name" = 'ORDER BY GROUP LIMIT' ORDER BY "users"."id" LIMIT 1`},
		{"select_star_on_renamed_view_preserves_aliases",
			`SELECT * FROM renamed_view`,
			`SELECT "id" AS "uid", "name" AS "uname" FROM "users" WHERE "status" = 'active'`},
		{"grouped_view",
			`SELECT tenant_id, cnt FROM grouped_view`,
			`SELECT "grouped_view"."tenant_id", "grouped_view"."cnt" FROM (SELECT "tenant_id", count(*) AS "cnt" FROM "users" GROUP BY "users"."tenant_id") AS "grouped_view"`},
		{"limited_view",
			`SELECT id FROM limited_view`,
			`SELECT "limited_view"."id" FROM (SELECT "id", "name" FROM "users" ORDER BY "users"."id" LIMIT 5) AS "limited_view"`},
		{"distinct_view",
			`SELECT tenant_id FROM distinct_view`,
			`SELECT "distinct_view"."tenant_id" FROM (SELECT DISTINCT "tenant_id" FROM "users") AS "distinct_view"`},
		{"distinct_on_view",
			`SELECT tenant_id, id FROM distinct_on_view`,
			`SELECT "distinct_on_view"."tenant_id", "distinct_on_view"."id" FROM (SELECT DISTINCT ON ("users"."tenant_id") "tenant_id", "id" FROM "users" ORDER BY "users"."tenant_id", "users"."id") AS "distinct_on_view"`},
		{"joined_view",
			`SELECT id, total FROM joined_view`,
			`SELECT "joined_view"."id", "joined_view"."total" FROM (SELECT "u"."id", "o"."total" FROM "users" AS "u" JOIN "orders" AS "o" ON "u"."id" = "o"."user_id") AS "joined_view"`},
		{"computed_view",
			`SELECT id, doubled FROM computed_view`,
			`SELECT "computed_view"."id", "computed_view"."doubled" FROM (SELECT "id", "price" * 2 AS "doubled" FROM "users") AS "computed_view"`},
		{"union_view",
			`SELECT id FROM union_view`,
			`SELECT "union_view"."id" FROM (SELECT "id" FROM "users" WHERE "status" = 'active' UNION ALL SELECT "id" FROM "users" WHERE "tier" = 'gold') AS "union_view"`},
		{"window_view",
			`SELECT id, rn FROM window_view`,
			`SELECT "window_view"."id", "window_view"."rn" FROM (SELECT "id", row_number() OVER (ORDER BY "id") AS "rn" FROM "users") AS "window_view"`},
		{"unprojected_column_access",
			`SELECT secret FROM active_users WHERE id = 42`,
			`SELECT "active_users"."secret" FROM (SELECT "id", "name", "tenant_id", "status", "tier" FROM "users" WHERE "status" = 'active') AS "active_users" WHERE "active_users"."id" = 42`},
		{"renamed_column_referenced_in_outer",
			`SELECT uid FROM renamed_view WHERE uid = 42`,
			`SELECT "id" AS "uid" FROM "users" WHERE "status" = 'active' AND "id" = 42`},
		{"outer_join",
			`SELECT a.id, o.total FROM active_users a JOIN orders o ON a.id = o.user_id`,
			`SELECT "a"."id", "o"."total" FROM (SELECT "id", "name", "tenant_id", "status", "tier" FROM "users" WHERE "status" = 'active') AS "a" JOIN "orders" AS "o" ON "a"."id" = "o"."user_id"`},
		{"outer_with",
			`WITH x AS (SELECT id FROM orders) SELECT id FROM active_users`,
			`WITH "x" AS (SELECT "id" FROM "orders") SELECT "id" FROM "users" WHERE "status" = 'active'`},
		{"outer_union",
			`SELECT id FROM active_users UNION ALL SELECT id FROM active_users`,
			`WITH "active_users" AS (SELECT "id", "name", "tenant_id", "status", "tier" FROM "users" WHERE "status" = 'active') SELECT "active_users"."id" FROM "active_users" AS "active_users" UNION ALL SELECT "active_users"."id" FROM "active_users" AS "active_users"`},
		{"table_command",
			`TABLE all_users`,
			`SELECT * FROM "users" WHERE "status" = 'active'`},
		{"table_command_in_union",
			`SELECT id FROM orders UNION ALL TABLE tier3_view`,
			`SELECT "id" FROM "orders" UNION ALL SELECT "id" FROM "users" WHERE "status" = 'active' AND "tier" = 'gold' AND "id" > 10`},
		{"outer_subquery",
			`SELECT id FROM active_users WHERE id IN (SELECT user_id FROM orders)`,
			`SELECT "active_users"."id" FROM (SELECT "id", "name", "tenant_id", "status", "tier" FROM "users" WHERE "status" = 'active') AS "active_users" WHERE "active_users"."id" IN (SELECT "orders"."user_id" FROM "orders")`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expanded, changed, err := expandViewText(tc.sql, reg.expandViews)
			if err != nil || !changed || expanded != tc.want {
				t.Fatalf("expand %q = %v, %v\ngot  %s\nwant %s", tc.sql, changed, err, expanded, tc.want)
			}
			if _, err := sqlast.ParseStatement(expanded); err != nil {
				t.Fatalf("%s: %v", expanded, err)
			}
		})
	}
	if _, _, err := expandViewText(`SELECT id FROM cyc_a`, reg.expandViews); !errors.Is(err, query.ErrSQLViewCycle) {
		t.Fatalf("cyclic views = %v", err)
	}
}

func TestTransparentViewExecutionEquivalenceAgainstCTE(t *testing.T) {
	cluster := newFourShardUsersCluster(t, 60)

	inlinedBackend := newViewTestBackend(cluster.executor)
	cteBackend := newViewTestBackend(cluster.executor)

	inlinedSession, err := inlinedBackend.NewSession(context.Background(), pgwire.SessionIdentity{User: "local"})
	if err != nil {
		t.Fatalf("NewSession(inlined): %v", err)
	}
	defer inlinedSession.Close()

	plainSession, err := cteBackend.NewSession(context.Background(), pgwire.SessionIdentity{User: "local"})
	if err != nil {
		t.Fatalf("NewSession(cte): %v", err)
	}
	defer plainSession.Close()

	viewDDLs := []string{
		`CREATE VIEW active_users AS SELECT id, name, tenant_id, status, tier FROM users WHERE status = 'active'`,
		`CREATE VIEW all_active_users AS SELECT * FROM users WHERE status = 'active'`,
		`CREATE VIEW active_or_x_users AS SELECT id, name, tenant_id, status, tier FROM users WHERE status = 'active' OR status = 'x'`,
		`CREATE VIEW active_gold_users AS SELECT id, name, tenant_id FROM active_users WHERE tier = 'gold'`,
		`CREATE VIEW deep_users AS SELECT id, name FROM active_gold_users WHERE id >= 20`,
		`CREATE VIEW aliased_u_view AS SELECT u.id, u.name, u.tier FROM users AS u WHERE u.status = 'active'`,
		`CREATE VIEW renamed_users (uid, uname) AS SELECT id, name FROM users WHERE status = 'active'`,
		// Non-transparent views that must fall back cleanly to WITH CTE expansion:
		`CREATE VIEW grouped_tenants AS SELECT tenant_id, COUNT(*) AS cnt FROM users GROUP BY tenant_id`,
		`CREATE VIEW top5_users AS SELECT id, name FROM users ORDER BY id LIMIT 5`,
		`CREATE VIEW distinct_tiers AS SELECT DISTINCT tier FROM users`,
		`CREATE VIEW joined_users AS SELECT a.id AS id, b.name AS name FROM users a JOIN users b ON a.id = b.id WHERE a.id <= 5`,
		`CREATE VIEW doubled_prices AS SELECT id, price * 2 AS doubled FROM users`,
	}
	createViewsOnSession(t, inlinedSession, viewDDLs...)
	cteSession := newCTEViewSession(plainSession, viewDDLs...)

	cases := []struct {
		name         string
		sql          string
		args         []any
		expectInline bool
	}{
		{
			name:         "select_star_explicit_col_view",
			sql:          `SELECT * FROM active_users ORDER BY id LIMIT 10`,
			expectInline: true,
		},
		{
			name:         "select_alias_star_explicit_col_view",
			sql:          `SELECT a.* FROM active_users AS a WHERE a.id = 42`,
			expectInline: true,
		},
		{
			name:         "select_star_wildcard_view",
			sql:          `SELECT * FROM all_active_users WHERE id = 42`,
			expectInline: true,
		},
		{
			name:         "point_lookup_id_42",
			sql:          `SELECT id, name FROM active_users WHERE id = 42`,
			expectInline: true,
		},
		{
			name:         "or_precedence_outer_or_with_view_where",
			sql:          `SELECT a.id, a.status, a.tier FROM active_users AS a WHERE a.status = 'x' OR a.tier = 'gold' ORDER BY a.id`,
			expectInline: true,
		},
		{
			name:         "or_precedence_view_or_and_outer_or",
			sql:          `SELECT a.id, a.status, a.tier FROM active_or_x_users AS a WHERE a.status = 'x' OR a.tier = 'gold' ORDER BY a.id`,
			expectInline: true,
		},
		{
			name:         "nested_2_level_view",
			sql:          `SELECT id, name FROM active_gold_users ORDER BY id`,
			expectInline: true,
		},
		{
			name:         "nested_3_level_view",
			sql:          `SELECT * FROM deep_users ORDER BY id`,
			expectInline: true,
		},
		{
			name:         "internal_view_alias_with_different_outer_alias",
			sql:          `SELECT x.id, x.name FROM aliased_u_view AS x WHERE x.tier = 'gold' ORDER BY x.id`,
			expectInline: true,
		},
		{
			name:         "parameterized_point_lookup",
			sql:          `SELECT id, name FROM active_users WHERE id = ?`,
			args:         []any{int64(42)},
			expectInline: true,
		},
		{
			name:         "parameterized_range_and_limit",
			sql:          `SELECT id, name FROM active_users WHERE id >= ? ORDER BY id DESC LIMIT ?`,
			args:         []any{int64(20), int64(5)},
			expectInline: true,
		},
		{
			name:         "order_by_limit_offset",
			sql:          `SELECT id, name FROM active_users ORDER BY id DESC LIMIT 4 OFFSET 2`,
			expectInline: true,
		},
		{
			name:         "count_star_over_transparent_view",
			sql:          `SELECT COUNT(*) FROM active_users`,
			expectInline: true,
		},
		{
			name:         "group_by_count_having_order_over_transparent_view",
			sql:          `SELECT tenant_id, COUNT(*) AS c FROM active_users GROUP BY tenant_id HAVING COUNT(*) > 0 ORDER BY tenant_id`,
			expectInline: true,
		},
		{
			name:         "distinct_over_transparent_view",
			sql:          `SELECT DISTINCT tier FROM active_users ORDER BY tier`,
			expectInline: true,
		},
		{
			name:         "select_renamed_col",
			sql:          `SELECT uid, uname FROM renamed_users WHERE uid = 42`,
			expectInline: true,
		},
		{
			name:         "non_transparent_group_by_view",
			sql:          `SELECT tenant_id, cnt FROM grouped_tenants ORDER BY tenant_id`,
			expectInline: false,
		},
		{
			name:         "non_transparent_limit_view",
			sql:          `SELECT id, name FROM top5_users ORDER BY id`,
			expectInline: false,
		},
		{
			name:         "non_transparent_distinct_view",
			sql:          `SELECT tier FROM distinct_tiers ORDER BY tier`,
			expectInline: false,
		},
		{
			name:         "non_transparent_join_view",
			sql:          `SELECT id, name FROM joined_users ORDER BY id`,
			expectInline: false,
		},
		{
			name:         "non_transparent_computed_expr_view",
			sql:          `SELECT id, doubled FROM doubled_prices WHERE id <= 5 ORDER BY id`,
			expectInline: false,
		},
		{
			name:         "outer_self_join_over_transparent_view_fallback",
			sql:          `SELECT a.id, b.name FROM active_users a JOIN active_users b ON a.id = b.id ORDER BY a.id LIMIT 5`,
			expectInline: false,
		},
	}

	// Verify expandViewSQL classification and exact row+header equivalence on every case.
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expanded, changed, err := expandViewText(tc.sql, inlinedBackend.viewRegistry().expandViews)
			if err != nil || !changed {
				t.Fatalf("expand %q = %q, %v, %v", tc.sql, expanded, changed, err)
			}
			if merged := strings.Count(expanded, "SELECT") == 1; merged != tc.expectInline {
				t.Fatalf("merged = %v: %s", merged, expanded)
			}

			cluster.transport.reset()
			gotInline, errInline := runSessionQuery(t, inlinedSession, tc.sql, tc.args)
			calls, _, sqls := cluster.transport.snapshot()
			cluster.transport.reset()
			gotCTE, errCTE := runSessionQuery(t, cteSession, tc.sql, tc.args)
			if cteCalls, _, cteSQLs := cluster.transport.snapshot(); calls > cteCalls {
				t.Fatalf("%d shard calls, as WITH queries %d\n%q\n%q", calls, cteCalls, sqls, cteSQLs)
			} else {
				_ = sqls
			}
			if errInline != nil || errCTE != nil {
				t.Fatalf("errors differ or unexpected: inline=%v cte=%v (expanded=%s)", errInline, errCTE, expanded)
			}
			if !reflect.DeepEqual(gotInline.columns, gotCTE.columns) {
				t.Fatalf("columns mismatch:\ninline=%v\ncte   =%v\nexpanded=%s", gotInline.columns, gotCTE.columns, expanded)
			}
			if !reflect.DeepEqual(gotInline.rows, gotCTE.rows) {
				t.Fatalf("rows mismatch:\ninline=%v\ncte   =%v\nexpanded=%s", gotInline.rows, gotCTE.rows, expanded)
			}
		})
	}

	// Verify SELECT * over renamed view without outer WHERE/positional ORDER BY inlines and preserves headers.
	t.Run("select_star_over_renamed_view_inlined", func(t *testing.T) {
		sqlText := `SELECT * FROM renamed_users`
		expanded, changed, err := expandViewText(sqlText, inlinedBackend.viewRegistry().expandViews)
		if err != nil || !changed || strings.HasPrefix(strings.ToUpper(strings.TrimSpace(expanded)), "WITH ") {
			t.Fatalf("expected transparent inline for %q, got: %s", sqlText, expanded)
		}
		gotInline, err := runSessionQuery(t, inlinedSession, sqlText, nil)
		if err != nil {
			t.Fatalf("inlined query failed: %v", err)
		}
		gotCTE, err := runSessionQuery(t, cteSession, sqlText, nil)
		if err != nil {
			t.Fatalf("CTE query failed: %v", err)
		}
		if !reflect.DeepEqual(gotInline.columns, []string{"uid", "uname"}) || !reflect.DeepEqual(gotInline.columns, gotCTE.columns) {
			t.Fatalf("columns = inline %v / cte %v, want [uid uname]", gotInline.columns, gotCTE.columns)
		}
		if len(gotInline.rows) != len(gotCTE.rows) {
			t.Fatalf("row count mismatch: inline=%d cte=%d", len(gotInline.rows), len(gotCTE.rows))
		}
	})

	// Security / visibility soundness: querying an unprojected column (`secret`)
	// through active_users MUST fail with RelationColumnError (not leak base table column!).
	t.Run("unprojected_column_rejected", func(t *testing.T) {
		for _, badSQL := range []string{
			`SELECT secret FROM active_users WHERE id = 42`,
			`SELECT id FROM active_users WHERE secret = 'sec-42'`,
		} {
			_, errInline := runSessionQuery(t, inlinedSession, badSQL, nil)
			_, errCTE := runSessionQuery(t, cteSession, badSQL, nil)
			if !errors.Is(errInline, query.ErrUndefinedColumn) || !errors.Is(errCTE, query.ErrUndefinedColumn) {
				t.Fatalf("%s: want ErrUndefinedColumn for both, got inline=%v cte=%v", badSQL, errInline, errCTE)
			}
		}
	})
}

func TestTransparentViewShardPruningProof(t *testing.T) {
	cluster := newFourShardUsersCluster(t, 60)

	inlinedBackend := newViewTestBackend(cluster.executor)
	cteBackend := newViewTestBackend(cluster.executor)

	inlinedSession, err := inlinedBackend.NewSession(context.Background(), pgwire.SessionIdentity{User: "local"})
	if err != nil {
		t.Fatalf("NewSession(inlined): %v", err)
	}
	defer inlinedSession.Close()

	plainSession, err := cteBackend.NewSession(context.Background(), pgwire.SessionIdentity{User: "local"})
	if err != nil {
		t.Fatalf("NewSession(cte): %v", err)
	}
	defer plainSession.Close()

	viewDDLs := []string{
		`CREATE VIEW active_users AS SELECT id, name, tenant_id, status, tier FROM users WHERE status = 'active'`,
		`CREATE VIEW active_gold_users AS SELECT id, name FROM active_users WHERE tier = 'gold'`,
		`CREATE VIEW user_42_only AS SELECT id, name FROM users WHERE id = 42`,
	}
	createViewsOnSession(t, inlinedSession, viewDDLs...)
	cteSession := newCTEViewSession(plainSession, viewDDLs...)

	prunedCases := []struct {
		name string
		sql  string
		args []any
	}{
		{
			name: "point_lookup_through_view",
			sql:  `SELECT id, name FROM active_users WHERE id = 42`,
		},
		{
			name: "select_star_point_lookup_through_view",
			sql:  `SELECT * FROM active_users WHERE id = 42`,
		},
		{
			name: "nested_view_point_lookup",
			sql:  `SELECT id, name FROM active_gold_users WHERE id = 42`,
		},
		{
			name: "parameterized_point_lookup",
			sql:  `SELECT id, name FROM active_users WHERE id = ?`,
			args: []any{int64(42)},
		},
		{
			name: "shard_key_in_view_definition_predicate",
			sql:  `SELECT id, name FROM user_42_only`,
		},
	}

	for _, tc := range prunedCases {
		t.Run(tc.name, func(t *testing.T) {
			cluster.transport.reset()
			gotInline, err := runSessionQuery(t, inlinedSession, tc.sql, tc.args)
			if err != nil {
				t.Fatalf("inlined query %q: %v", tc.sql, err)
			}
			inlineCalls, inlineShards, inlineSQLs := cluster.transport.snapshot()
			if inlineCalls != 1 {
				t.Fatalf("inlined %q hit %d shards (%v, sqls=%v), want EXACTLY 1 shard",
					tc.sql, inlineCalls, inlineShards, inlineSQLs)
			}
			// Inlined execution must dispatch directly to the shard (NO coordinator
			// materialization wrapper `SELECT *, 0 AS __source`).
			if strings.Contains(inlineSQLs[0], "__source") {
				t.Fatalf("inlined %q unexpectedly used coordinator materialization: %s", tc.sql, inlineSQLs[0])
			}
			if len(gotInline.rows) != 1 {
				t.Fatalf("inlined %q returned %d rows (%v), want 1 row for id=42", tc.sql, len(gotInline.rows), gotInline.rows)
			}

			cluster.transport.reset()
			gotCTE, err := runSessionQuery(t, cteSession, tc.sql, tc.args)
			if err != nil {
				t.Fatalf("CTE query %q: %v", tc.sql, err)
			}
			_, _, cteSQLs := cluster.transport.snapshot()
			if len(cteSQLs) == 0 || !strings.Contains(cteSQLs[0], "__source") {
				t.Fatalf("expected CTE baseline %q to materialize via CoordinatorQuery (__source), got sqls=%v", tc.sql, cteSQLs)
			}
			if !reflect.DeepEqual(gotInline, gotCTE) {
				t.Fatalf("result mismatch: inline=%+v cte=%+v", gotInline, gotCTE)
			}
		})
	}

	// Verify non-key predicate + ORDER BY/LIMIT and COUNT(*) pushdown:
	// Inlined pushes view + outer predicates and COUNT/LIMIT directly to shards,
	// whereas CTE fallback issues unpruned `SELECT *, 0 AS __source FROM "users"` to all 4 shards.
	t.Run("non_key_filter_and_aggregate_pushdown_vs_cte_full_scan", func(t *testing.T) {
		for _, sqlText := range []string{
			`SELECT COUNT(*) FROM active_users`,
			`SELECT id, name FROM active_users WHERE tier = 'gold' ORDER BY id LIMIT 3`,
		} {
			cluster.transport.reset()
			gotInline, err := runSessionQuery(t, inlinedSession, sqlText, nil)
			if err != nil {
				t.Fatalf("inlined %q: %v", sqlText, err)
			}
			_, _, inlineSQLs := cluster.transport.snapshot()
			for _, shardSQL := range inlineSQLs {
				if strings.Contains(shardSQL, "__source") {
					t.Fatalf("inlined %q fell back to coordinator materialization: %s", sqlText, shardSQL)
				}
				if !strings.Contains(shardSQL, "'active'") {
					t.Fatalf("inlined %q did not push view predicate to shard: %s", sqlText, shardSQL)
				}
			}

			cluster.transport.reset()
			gotCTE, err := runSessionQuery(t, cteSession, sqlText, nil)
			if err != nil {
				t.Fatalf("CTE %q: %v", sqlText, err)
			}
			cteCalls, _, cteSQLs := cluster.transport.snapshot()
			if cteCalls != 4 {
				t.Fatalf("CTE %q contacted %d shards, want 4", sqlText, cteCalls)
			}
			for _, shardSQL := range cteSQLs {
				if !strings.Contains(shardSQL, "__source") || strings.Contains(shardSQL, "'active'") {
					t.Fatalf("expected CTE baseline %q to run unpushed coordinator scan, got: %s", sqlText, shardSQL)
				}
			}
			if !reflect.DeepEqual(gotInline, gotCTE) {
				t.Fatalf("%q result mismatch: inline=%+v cte=%+v", sqlText, gotInline, gotCTE)
			}
		}
	})

	// Verify contradiction pruning: user_42_only (WHERE id = 42) AND id = 99 hits 0 shards when inlined!
	t.Run("contradiction_prunes_to_zero_shards", func(t *testing.T) {
		const contraSQL = `SELECT id, name FROM user_42_only WHERE id = 99`
		cluster.transport.reset()
		gotInline, err := runSessionQuery(t, inlinedSession, contraSQL, nil)
		if err != nil {
			t.Fatalf("inlined contradiction: %v", err)
		}
		if len(gotInline.rows) != 0 {
			t.Fatalf("expected 0 rows, got %v", gotInline.rows)
		}
		if calls, shards, _ := cluster.transport.snapshot(); calls != 0 {
			t.Fatalf("inlined contradiction contacted %d shards (%v), want 0", calls, shards)
		}
	})

	// Verify EXPLAIN confirms single-shard direct routing (NO CoordinatorQuery materialization),
	// contrasting directly against CTE EXPLAIN which uses CoordinatorQuery.
	t.Run("explain_shows_single_shard_direct_route_vs_cte_coordinator", func(t *testing.T) {
		cluster.transport.reset()
		explainInline, err := runSessionQuery(t, inlinedSession, `EXPLAIN SELECT id, name FROM active_users WHERE id = 42`, nil)
		if err != nil {
			t.Fatalf("EXPLAIN inlined: %v", err)
		}
		var planLines []string
		for _, r := range explainInline.rows {
			planLines = append(planLines, strings.Join(r, " "))
		}
		planText := strings.Join(planLines, "\n")
		lowerPlan := strings.ToLower(planText)
		if !strings.Contains(lowerPlan, "single") {
			t.Fatalf("expected EXPLAIN to show single-shard route, got:\n%s", planText)
		}
		if strings.Contains(lowerPlan, "coordinatorquery") || strings.Contains(lowerPlan, "scatter") {
			t.Fatalf("expected inlined EXPLAIN to bypass CoordinatorQuery/scatter, got:\n%s", planText)
		}
		if calls, shards, _ := cluster.transport.snapshot(); calls != 0 {
			t.Fatalf("EXPLAIN contacted %d shards (%v), want 0", calls, shards)
		}

		explainCTE, err := runSessionQuery(t, cteSession, `EXPLAIN SELECT id, name FROM active_users WHERE id = 42`, nil)
		if err != nil {
			t.Fatalf("EXPLAIN CTE: %v", err)
		}
		var cteLines []string
		for _, r := range explainCTE.rows {
			cteLines = append(cteLines, strings.Join(r, " "))
		}
		ctePlanText := strings.Join(cteLines, "\n")
		if !strings.Contains(ctePlanText, "CoordinatorQuery") {
			t.Fatalf("expected CTE EXPLAIN to show CoordinatorQuery materialization, got:\n%s", ctePlanText)
		}
	})

	// Verify live pgwire extended protocol ($1 parameter) prunes to 1 shard.
	t.Run("pgwire_dollar_param_prunes_to_1_shard", func(t *testing.T) {
		server, err := pgwire.NewServerWithBackend(inlinedBackend, pgwire.Options{
			Auth:     pgwire.Trust(),
			Database: "app",
		})
		if err != nil {
			t.Fatalf("NewServerWithBackend: %v", err)
		}
		defer server.Close()

		wire := openSQLDiagnosticWireSession(t, server)
		cluster.transport.reset()

		parse := typedProtocolCString(nil, "view_pt")
		parse = typedProtocolCString(parse, `SELECT id, name FROM active_users WHERE id = $1`)
		parse = append(parse, 0, 0) // let server infer parameter OID

		paramVal := "42"
		bind := typedProtocolCString(nil, "")
		bind = typedProtocolCString(bind, "view_pt")
		bind = binary.BigEndian.AppendUint16(bind, 0) // default text param formats
		bind = binary.BigEndian.AppendUint16(bind, 1) // 1 parameter value
		bind = binary.BigEndian.AppendUint32(bind, uint32(len(paramVal)))
		bind = append(bind, paramVal...)
		bind = binary.BigEndian.AppendUint16(bind, 0) // default text result formats

		execute := typedProtocolCString(nil, "")
		execute = binary.BigEndian.AppendUint32(execute, 0) // all rows

		typedProtocolPipeline(
			wire.conn,
			typedProtocolFrame('P', parse),
			typedProtocolFrame('B', bind),
			typedProtocolFrame('E', execute),
			typedProtocolFrame('S', nil),
		)
		messages := typedProtocolMessages(t, wire.conn, wire.reader)
		if len(messages['E']) != 0 {
			t.Fatalf("pgwire error: %q", messages['E'])
		}
		if len(messages['D']) != 1 {
			t.Fatalf("pgwire DataRow count = %d, want 1", len(messages['D']))
		}
		if !strings.Contains(string(messages['D'][0]), "user-42") {
			t.Fatalf("pgwire DataRow = %q, want user-42", messages['D'][0])
		}
		calls, shards, sqls := cluster.transport.snapshot()
		if calls != 1 {
			t.Fatalf("pgwire $1 point lookup through view hit %d shards (%v, sqls=%v), want 1",
				calls, shards, sqls)
		}
		if strings.Contains(sqls[0], "__source") {
			t.Fatalf("pgwire $1 point lookup unexpectedly materialized via coordinator: %s", sqls[0])
		}
	})
}

func TestStarOfAnAliasReadsTheWholeDocument(t *testing.T) {
	cluster := newFourShardUsersCluster(t, 8)
	backend := newViewTestBackend(cluster.executor)
	session, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{User: "local"})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	createViewsOnSession(t, session, `CREATE VIEW everyone AS SELECT * FROM users`)
	want, err := runSessionQuery(t, session, `SELECT * FROM users ORDER BY id`, nil)
	if err != nil || len(want.rows) != 8 {
		t.Fatalf("SELECT * = %v, %v", want, err)
	}
	for _, text := range []string{
		`SELECT u.* FROM users u ORDER BY u.id`,
		`SELECT "u".* FROM "users" AS "u" ORDER BY id`,
		`SELECT * FROM everyone ORDER BY id`,
		`SELECT e.* FROM everyone e ORDER BY e.id`,
	} {
		if got, err := runSessionQuery(t, session, text, nil); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %v, %v, want %v", text, got, err, want)
		}
	}
}

func BenchmarkDistributedViewPointLookup(b *testing.B) {
	cluster := newFourShardUsersCluster(b, 400)
	// Use unwrapped client for clean steady-state benchmark measurements.
	benchExec := NewExecutor(cluster.client, cluster.executor.catalog, Options{})

	const viewDDL = `CREATE VIEW active_users AS SELECT id, name, tenant_id, status, tier FROM users WHERE status = 'active'`
	const querySQL = `SELECT id, name FROM active_users WHERE id = ?`

	b.Run("Inlined", func(b *testing.B) {
		backend := newViewTestBackend(benchExec)
		session, err := backend.NewSession(b.Context(), pgwire.SessionIdentity{User: "bench"})
		if err != nil {
			b.Fatalf("NewSession: %v", err)
		}
		defer session.Close()
		createViewsOnSession(b, session, viewDDL)

		stmt, err := session.Prepare(b.Context(), querySQL)
		if err != nil {
			b.Fatalf("Prepare: %v", err)
		}
		defer stmt.Close()

		args := []any{int64(42)}
		var rows pgwire.BackendRows
		run := func() {
			if err := stmt.QueryInto(b.Context(), args, &rows); err != nil {
				b.Fatalf("QueryInto: %v", err)
			}
			count := 0
			for rows.Next() {
				_ = rows.Cell(0)
				_ = rows.Cell(1)
				count++
			}
			if err := rows.Close(); err != nil {
				b.Fatalf("rows.Close: %v", err)
			}
			if count != 1 {
				b.Fatalf("row count = %d, want 1", count)
			}
		}
		run()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			run()
		}
	})
}

func BenchmarkDistributedViewFilteredTopK(b *testing.B) {
	cluster := newFourShardUsersCluster(b, 400)
	benchExec := NewExecutor(cluster.client, cluster.executor.catalog, Options{})

	const viewDDL = `CREATE VIEW active_users AS SELECT id, name, tenant_id, status, tier FROM users WHERE status = 'active'`
	const querySQL = `SELECT id, name FROM active_users WHERE tier = 'gold' ORDER BY id LIMIT 3`

	b.Run("Inlined", func(b *testing.B) {
		backend := newViewTestBackend(benchExec)
		session, err := backend.NewSession(b.Context(), pgwire.SessionIdentity{User: "bench"})
		if err != nil {
			b.Fatalf("NewSession: %v", err)
		}
		defer session.Close()
		createViewsOnSession(b, session, viewDDL)

		stmt, err := session.Prepare(b.Context(), querySQL)
		if err != nil {
			b.Fatalf("Prepare: %v", err)
		}
		defer stmt.Close()

		var rows pgwire.BackendRows
		run := func() {
			if err := stmt.QueryInto(b.Context(), nil, &rows); err != nil {
				b.Fatalf("QueryInto: %v", err)
			}
			count := 0
			for rows.Next() {
				_ = rows.Cell(0)
				_ = rows.Cell(1)
				count++
			}
			if err := rows.Close(); err != nil {
				b.Fatalf("rows.Close: %v", err)
			}
			if count != 3 {
				b.Fatalf("row count = %d, want 3", count)
			}
		}
		run()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			run()
		}
	})
}

func BenchmarkExpandViewSQLTransparentInline(b *testing.B) {
	reg := newDistributedViewRegistry(nil)
	reg.views = map[string]sqldriver.ViewInfo{
		"active_users": {
			Name:  "active_users",
			Query: `SELECT id, name, tenant_id, status, tier FROM users WHERE status = 'active'`,
		},
		"active_gold": {
			Name:  "active_gold",
			Query: `SELECT id, name FROM active_users WHERE tier = 'gold'`,
		},
	}
	const q = `SELECT id, name FROM active_gold WHERE id = ?`
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		expanded, ok, err := expandViewText(q, reg.expandViews)
		if err != nil || !ok || expanded == "" {
			b.Fatal("expected inline expansion")
		}
	}
}
