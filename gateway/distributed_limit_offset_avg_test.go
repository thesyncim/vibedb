package gateway

import (
	"context"
	"fmt"
	"math"
	"net"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// recordingShardTransport wraps a ShardTransport to record every shard RPC's
// SQL, parameter count, and returned row count for pushdown assertions.
type recordedShardCall struct {
	address string
	sql     string
	params  int
	partial bool
	rows    int
}

type recordingShardTransport struct {
	base  ShardTransport
	mu    sync.Mutex
	calls []recordedShardCall
}

func (r *recordingShardTransport) Do(
	ctx context.Context,
	address string,
	req *shardservice.ShardRequest,
) (*shardservice.ShardResponse, error) {
	resp, err := r.base.Do(ctx, address, req)
	if req.SQL != "" {
		rows := 0
		if resp != nil {
			rows = resp.Rows.Len()
		}
		r.mu.Lock()
		r.calls = append(r.calls, recordedShardCall{
			address: address,
			sql:     req.SQL,
			params:  len(req.Params),
			partial: req.PartialAggregate,
			rows:    rows,
		})
		r.mu.Unlock()
	}
	return resp, err
}

func (r *recordingShardTransport) DoBatches(
	ctx context.Context,
	address string,
	req *shardservice.ShardRequest,
	onBatch func(*shardservice.ShardResponse) error,
) error {
	totalRows := 0
	err := r.base.DoBatches(ctx, address, req, func(batch *shardservice.ShardResponse) error {
		if batch != nil {
			totalRows += batch.Rows.Len()
		}
		return onBatch(batch)
	})
	if req.SQL != "" {
		r.mu.Lock()
		r.calls = append(r.calls, recordedShardCall{
			address: address,
			sql:     req.SQL,
			params:  len(req.Params),
			partial: req.PartialAggregate,
			rows:    totalRows,
		})
		r.mu.Unlock()
	}
	return err
}

func (r *recordingShardTransport) reset() {
	r.mu.Lock()
	r.calls = r.calls[:0]
	r.mu.Unlock()
}

func (r *recordingShardTransport) snapshot() []recordedShardCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]recordedShardCall, len(r.calls))
	copy(out, r.calls)
	return out
}

type parityRow struct {
	tenantID string
	grp      *string
	score    *string // exact SQL number literal or nil for NULL
	weight   *string
	nullCol  *string
}

type threeShardParityEnv struct {
	executor  *Executor
	recorder  *recordingShardTransport
	groundDB  *sqldriver.Database
	snap      *Snapshot
	shardKeys [3][]string
}

func threeShardManifest(t testing.TB, version distribution.RoutingVersion) *distribution.Manifest {
	t.Helper()
	b1 := distribution.KeyspacePoint{0x55}
	b2 := distribution.KeyspacePoint{0xAA}
	man, err := distribution.NewManifest("tenant_data", version, []distribution.Shard{
		{
			ID: "-55", AllocationGeneration: 1, Epoch: 1,
			Range:   distribution.KeyRange{Start: distribution.KeyspacePoint{}, End: distribution.KeyspaceEnd{Point: b1}},
			Leaders: []distribution.EndpointID{"ep-0"},
		},
		{
			ID: "55-aa", AllocationGeneration: 2, Epoch: 1,
			Range:   distribution.KeyRange{Start: b1, End: distribution.KeyspaceEnd{Point: b2}},
			Leaders: []distribution.EndpointID{"ep-1"},
		},
		{
			ID: "aa-", AllocationGeneration: 3, Epoch: 1,
			Range:   distribution.KeyRange{Start: b2, End: distribution.KeyspaceEnd{Max: true}},
			Leaders: []distribution.EndpointID{"ep-2"},
		},
	})
	if err != nil {
		t.Fatalf("NewManifest: %v", err)
	}
	return man
}

func pickKeysPerShard(t testing.TB, man *distribution.Manifest, perShard int) [3][]string {
	t.Helper()
	mapper := distribution.NewNativeMapper(1)
	wantShards := [3]distribution.ShardID{"-55", "55-aa", "aa-"}
	var out [3][]string
	for i := 0; len(out[0]) < perShard || len(out[1]) < perShard || len(out[2]) < perShard; i++ {
		key := fmt.Sprintf("tenant-%05d", i)
		p, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(key)})
		if err != nil {
			t.Fatalf("PointFor: %v", err)
		}
		id, ok := man.ResolvePoint(p)
		if !ok {
			continue
		}
		for s := range wantShards {
			if id == wantShards[s] && len(out[s]) < perShard {
				out[s] = append(out[s], key)
			}
		}
	}
	return out
}

func newThreeShardParityEnv(t testing.TB, rows []parityRow, stats []TableStatistics) *threeShardParityEnv {
	t.Helper()
	const version distribution.RoutingVersion = 1
	man := threeShardManifest(t, version)
	addrs := [3]string{"shard-0", "shard-1", "shard-2"}
	shardIDs := [3]distribution.ShardID{"-55", "55-aa", "aa-"}
	nodes := make(map[string]shardNode, 3)
	servers := make(map[string]*shardservice.Server, 3)
	for i := range addrs {
		own := shardservice.Ownership{
			Distribution:         "tenant_data",
			Shard:                shardIDs[i],
			AllocationGeneration: distribution.ShardAllocationGeneration(i + 1),
			Epoch:                1,
			RoutingVersion:       version,
		}
		db, err := clusterdriver.InitializeShardStore(
			filepath.Join(t.TempDir(), addrs[i]+".vdb"),
			clusterdriver.ShardStoreBinding{
				Distribution:         own.Distribution,
				Shard:                own.Shard,
				AllocationGeneration: own.AllocationGeneration,
			},
		)
		if err != nil {
			t.Fatalf("InitializeShardStore %s: %v", addrs[i], err)
		}
		t.Cleanup(func() { _ = db.Close() })
		srv, err := shardservice.NewServer(db, own, shardservice.Options{
			ExchangeDial: func(_ context.Context, address []byte) (net.Conn, error) {
				peer := servers[string(address)]
				if peer == nil {
					return nil, fmt.Errorf("no exchange peer at %q", string(address))
				}
				c, s := net.Pipe()
				go peer.ServeConn(s)
				return c, nil
			},
		})
		if err != nil {
			t.Fatalf("NewServer %s: %v", addrs[i], err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		servers[addrs[i]] = srv
		nodes[addrs[i]] = shardNode{address: addrs[i], own: own, server: srv}
	}
	client := NewClient(dialer(nodes))
	t.Cleanup(func() { _ = client.Close() })

	seedNode := func(node shardNode, stmts ...seedStmt) {
		for _, s := range stmts {
			req := &shardservice.ShardRequest{
				SQL: s.sql, Params: s.params,
				Distribution:         node.own.Distribution,
				Shard:                node.own.Shard,
				AllocationGeneration: node.own.AllocationGeneration,
				RoutingVersion:       node.own.RoutingVersion,
				OwnershipEpoch:       node.own.Epoch,
				ExecutionMode:        shardservice.ExecutionReadWrite,
			}
			if _, err := client.Do(context.Background(), node.address, req); err != nil {
				t.Fatalf("seed %q on %s: %v", s.sql, node.address, err)
			}
		}
	}

	// Ground-truth single-node VibeDB.
	groundDB, err := sqldriver.Open(filepath.Join(t.TempDir(), "ground.vdb"))
	if err != nil {
		t.Fatalf("sqldriver.Open ground: %v", err)
	}
	t.Cleanup(func() { _ = groundDB.Close() })
	groundSession, err := groundDB.NewSession(context.Background())
	if err != nil {
		t.Fatalf("ground NewSession: %v", err)
	}
	defer func() { _ = groundSession.Close() }()
	execGround := func(sqlText string) {
		st, err := groundSession.Prepare(context.Background(), sqlText)
		if err != nil {
			t.Fatalf("ground Prepare(%q): %v", sqlText, err)
		}
		_, execErr := st.Exec(context.Background(), nil)
		closeErr := st.Close()
		if execErr != nil || closeErr != nil {
			t.Fatalf("ground Exec(%q): exec=%v close=%v", sqlText, execErr, closeErr)
		}
	}

	const ddlItems = `CREATE TABLE items (tenant_id STRING PRIMARY KEY, grp STRING, score NUMERIC, weight NUMERIC, null_col NUMERIC)`
	const ddlEmpty = `CREATE TABLE empty_items (tenant_id STRING PRIMARY KEY, grp STRING, score NUMERIC)`
	execGround(ddlItems)
	execGround(ddlEmpty)
	for i, addr := range addrs {
		seedNode(nodes[addr],
			seedStmt{sql: ddlItems},
			seedStmt{sql: ddlEmpty},
			seedStmt{sql: fmt.Sprintf(`INSERT INTO empty_items (tenant_id, grp, score) VALUES ('tmp-%d', 'g', 1)`, i)},
			seedStmt{sql: fmt.Sprintf(`DELETE FROM empty_items WHERE tenant_id = 'tmp-%d'`, i)},
		)
	}

	mapper := distribution.NewNativeMapper(1)
	var byShard [3][]seedStmt
	for _, row := range rows {
		p, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(row.tenantID)})
		if err != nil {
			t.Fatalf("PointFor(%q): %v", row.tenantID, err)
		}
		sid, ok := man.ResolvePoint(p)
		if !ok {
			t.Fatalf("ResolvePoint(%q) missed", row.tenantID)
		}
		grpExpr := "NULL"
		if row.grp != nil {
			grpExpr = "'" + *row.grp + "'"
		}
		scoreExpr := "NULL"
		if row.score != nil {
			scoreExpr = *row.score
		}
		weightExpr := "NULL"
		if row.weight != nil {
			weightExpr = *row.weight
		}
		nullExpr := "NULL"
		if row.nullCol != nil {
			nullExpr = *row.nullCol
		}
		ins := fmt.Sprintf(
			`INSERT INTO items (tenant_id, grp, score, weight, null_col) VALUES ('%s', %s, %s, %s, %s)`,
			row.tenantID, grpExpr, scoreExpr, weightExpr, nullExpr,
		)
		execGround(ins)
		idx := 0
		switch sid {
		case "55-aa":
			idx = 1
		case "aa-":
			idx = 2
		}
		byShard[idx] = append(byShard[idx], seedStmt{sql: ins})
	}
	for i, stmts := range byShard {
		if len(stmts) > 0 {
			seedNode(nodes[addrs[i]], stmts...)
		}
	}

	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "tenant_data", Arity: 1, MapperVersion: 1}},
		Placements: []distribution.TablePlacement{
			{Table: "items", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
			{Table: "empty_items", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
		},
		Manifests: []*distribution.Manifest{man},
	}
	endpoints := map[distribution.EndpointID]string{
		"ep-0": "shard-0", "ep-1": "shard-1", "ep-2": "shard-2",
	}
	var snap *Snapshot
	if len(stats) > 0 {
		snap, err = NewSnapshotWithPlannerMetadata(cfg, endpoints, 1, nil, stats)
	} else {
		snap, err = NewSnapshot(cfg, endpoints, 1)
	}
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	recorder := &recordingShardTransport{base: client}
	exec := NewExecutor(recorder, NewCatalogHolder(snap), Options{})
	return &threeShardParityEnv{
		executor:  exec,
		recorder:  recorder,
		groundDB:  groundDB,
		snap:      snap,
		shardKeys: pickKeysPerShard(t, man, 5),
	}
}

func groundQueryRows(t testing.TB, db *sqldriver.Database, sqlText string, params []shardservice.Param) ([]string, []string) {
	t.Helper()
	args, err := queryRuntimeArgs(params)
	if err != nil {
		t.Fatalf("queryRuntimeArgs: %v", err)
	}
	session, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatalf("ground NewSession: %v", err)
	}
	defer func() { _ = session.Close() }()
	st, err := session.Prepare(context.Background(), sqlText)
	if err != nil {
		t.Fatalf("ground Prepare(%q): %v", sqlText, err)
	}
	defer func() { _ = st.Close() }()
	rows, err := st.Query(context.Background(), args)
	if err != nil {
		t.Fatalf("ground Query(%q): %v", sqlText, err)
	}
	defer func() { _ = rows.Close() }()
	cols := append([]string(nil), rows.Columns()...)
	var out []string
	for rows.Next() {
		var sb strings.Builder
		for i := range cols {
			if i > 0 {
				sb.WriteByte('|')
			}
			cell := rows.Cell(i)
			if cell.IsNull() {
				sb.WriteString("null")
			} else {
				sb.Write(cell.AppendJSON(nil))
			}
		}
		out = append(out, sb.String())
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("ground rows.Close: %v", err)
	}
	return cols, out
}

func (res *Result) distStrings() ([]string, []string) {
	cols := make([]string, len(res.Columns))
	for i, c := range res.Columns {
		cols[i] = c.Name
	}
	var rows []string
	for _, row := range shardtest.JSONRows(&res.Rows) {
		rows = append(rows, joinedSQLCells(row))
	}
	return cols, rows
}

func strPtr(s string) *string { return &s }

func buildRichParityDataset(t testing.TB) ([]parityRow, [3][]string) {
	t.Helper()
	man := threeShardManifest(t, 1)
	keys := pickKeysPerShard(t, man, 30)

	// Spread rows across all 3 shards with integers, decimals, negatives,
	// repeating-decimal denominators, NULL scores, an all-NULL group ("null_grp"),
	// a NULL group key, and duplicates for tie-breaking / AVG(DISTINCT).
	rows := make([]parityRow, 0, 90)
	add := func(shard, idx int, grp, score, weight *string) {
		rows = append(rows, parityRow{
			tenantID: keys[shard][idx],
			grp:      grp,
			score:    score,
			weight:   weight,
			nullCol:  nil,
		})
	}
	// Group "alpha": scores across 3 shards -> 10, 20, 30, NULL, 10 -> SUM=70, CNT=4, AVG=17.5, DISTINCT AVG=20
	add(0, 0, strPtr("alpha"), strPtr("10"), strPtr("1.5"))
	add(1, 0, strPtr("alpha"), strPtr("20"), strPtr("2.25"))
	add(2, 0, strPtr("alpha"), strPtr("30"), strPtr("-0.125"))
	add(0, 1, strPtr("alpha"), nil, strPtr("4"))
	add(1, 1, strPtr("alpha"), strPtr("10"), nil)

	// Group "beta": repeating decimal 4/3 across 3 shards -> 1, 1, 2
	add(0, 2, strPtr("beta"), strPtr("1"), strPtr("100"))
	add(1, 2, strPtr("beta"), strPtr("1"), strPtr("200"))
	add(2, 2, strPtr("beta"), strPtr("2"), strPtr("300"))

	// Group "gamma": repeating decimal 5/3 and negatives -> -2, -2, -1 => -5/3
	add(0, 3, strPtr("gamma"), strPtr("-2"), strPtr("-0.5"))
	add(1, 3, strPtr("gamma"), strPtr("-2"), strPtr("0.5"))
	add(2, 3, strPtr("gamma"), strPtr("-1"), strPtr("0"))

	// Group "zero_sum": -15 + 15 = 0 -> AVG=0
	add(0, 4, strPtr("zero_sum"), strPtr("-15"), strPtr("0.1"))
	add(2, 4, strPtr("zero_sum"), strPtr("15"), strPtr("0.2"))

	// Group "null_grp": all NULL scores across 2 shards -> AVG=NULL, COUNT(*)=2
	add(0, 5, strPtr("null_grp"), nil, nil)
	add(1, 5, strPtr("null_grp"), nil, nil)

	// Group "big": > 2^53 integers across shards to verify exact big decimal arithmetic
	add(0, 6, strPtr("big"), strPtr("10000000000000000001"), strPtr("0.125"))
	add(1, 6, strPtr("big"), strPtr("10000000000000000002"), strPtr("0.375"))
	add(2, 6, strPtr("big"), strPtr("10000000000000000003"), strPtr("0.5"))

	// Group NULL: rows with NULL group key across shards
	add(0, 7, nil, strPtr("7"), strPtr("1"))
	add(1, 7, nil, strPtr("8"), strPtr("2"))

	// Additional ordered rows across all 3 shards for rich LIMIT+OFFSET tests
	for s := 0; s < 3; s++ {
		for k := 8; k < 30; k++ {
			g := fmt.Sprintf("bulk_%d", k%4)
			var sc *string
			if k%7 != 0 { // mix in NULLs
				val := fmt.Sprintf("%d.%d", (k*13+s*5)-150, (k+s)%10)
				sc = &val
			}
			w := fmt.Sprintf("%d", k*10+s)
			add(s, k, &g, sc, &w)
		}
	}
	return rows, keys
}

func TestDistributedLimitOffsetPushdownParityAndRowReduction(t *testing.T) {
	rows, keys := buildRichParityDataset(t)
	env := newThreeShardParityEnv(t, rows, nil)

	cases := []struct {
		name            string
		sql             string
		params          []shardservice.Param
		paramTypes      []sqldriver.ParamType
		wantMaxPerShard int // >= 0 asserts every shard returns <= wantMaxPerShard rows
		wantPushed      bool
		wantNoOffset    bool
	}{
		{
			name:            "order_asc_limit_offset",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score ASC, tenant_id ASC LIMIT 5 OFFSET 4`,
			wantMaxPerShard: 9,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "order_desc_limit_offset",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC LIMIT 6 OFFSET 7`,
			wantMaxPerShard: 13,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "nulls_first_asc",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score ASC NULLS FIRST, tenant_id ASC LIMIT 8 OFFSET 5`,
			wantMaxPerShard: 13,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "nulls_last_asc",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score ASC NULLS LAST, tenant_id ASC LIMIT 8 OFFSET 5`,
			wantMaxPerShard: 13,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "nulls_first_desc",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC NULLS FIRST, tenant_id ASC LIMIT 8 OFFSET 5`,
			wantMaxPerShard: 13,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "nulls_last_desc",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC NULLS LAST, tenant_id ASC LIMIT 8 OFFSET 5`,
			wantMaxPerShard: 13,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "offset_before_limit",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC OFFSET 3 LIMIT 4`,
			wantMaxPerShard: 7,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "sql_standard_offset_fetch",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC OFFSET 3 ROWS FETCH NEXT 4 ROWS ONLY`,
			wantMaxPerShard: 7,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "limit_zero_offset_nonzero",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC LIMIT 0 OFFSET 10`,
			wantMaxPerShard: 0,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "limit_nonzero_offset_zero",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC LIMIT 5 OFFSET 0`,
			wantMaxPerShard: 5,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "offset_past_end",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score ASC, tenant_id ASC LIMIT 5 OFFSET 500`,
			wantMaxPerShard: 30, // total rows per shard is 30
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "unbounded_offset_without_limit",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC OFFSET 75`,
			wantMaxPerShard: -1,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "parameterized_limit_and_offset",
			sql:             `SELECT tenant_id, score FROM items WHERE grp = ? ORDER BY score DESC, tenant_id ASC LIMIT ? OFFSET ?`,
			params:          []shardservice.Param{shardservice.StringParam("bulk_0"), shardservice.NumberParam("4"), shardservice.NumberParam("3")},
			paramTypes:      []sqldriver.ParamType{sqldriver.ParamTypeText, sqldriver.ParamTypeOther, sqldriver.ParamTypeOther},
			wantMaxPerShard: 7,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "parameterized_limit_zero_offset",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC LIMIT ? OFFSET ?`,
			params:          []shardservice.Param{shardservice.NumberParam("0"), shardservice.NumberParam("15")},
			wantMaxPerShard: 0,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "parameterized_offset_only_with_literal_limit",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC LIMIT 4 OFFSET ?`,
			params:          []shardservice.Param{shardservice.NumberParam("5")},
			wantMaxPerShard: 9,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "parameterized_limit_only_with_literal_offset",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC LIMIT ? OFFSET 5`,
			params:          []shardservice.Param{shardservice.NumberParam("4")},
			wantMaxPerShard: 9,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "parameterized_offset_without_limit",
			sql:             `SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC OFFSET ?`,
			params:          []shardservice.Param{shardservice.NumberParam("80")},
			paramTypes:      []sqldriver.ParamType{sqldriver.ParamTypeOther},
			wantMaxPerShard: -1,
			wantPushed:      true,
			wantNoOffset:    true,
		},
		{
			name:            "order_by_expression_falls_back_cleanly",
			sql:             `SELECT tenant_id, score FROM items WHERE score IS NOT NULL ORDER BY -score ASC, tenant_id ASC LIMIT 4 OFFSET 2`,
			wantMaxPerShard: -1,
			wantPushed:      false,
		},
		{
			name:            "ungrouped_aggregate_offset_falls_back_cleanly",
			sql:             `SELECT COUNT(*) FROM items OFFSET 1`,
			wantMaxPerShard: -1,
			wantPushed:      false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantCols, wantRows := groundQueryRows(t, env.groundDB, tc.sql, tc.params)

			exp, err := env.executor.Explain(context.Background(), Query{
				SQL: tc.sql, Params: tc.params, ParamTypes: tc.paramTypes, Class: ClassBatch,
			})
			if err != nil {
				t.Fatalf("Explain: %v", err)
			}
			isCoord := strings.Contains(exp.PhysicalPlan, "CoordinatorQuery")
			if tc.wantPushed && isCoord {
				t.Fatalf("expected pushed-down Top-N plan, got CoordinatorQuery:\n%s", exp.PhysicalPlan)
			}
			if !tc.wantPushed && !isCoord {
				t.Fatalf("expected CoordinatorQuery fallback, got:\n%s", exp.PhysicalPlan)
			}

			env.recorder.reset()
			res, err := env.executor.Query(context.Background(), Query{
				SQL: tc.sql, Params: tc.params, ParamTypes: tc.paramTypes, Class: ClassBatch,
			})
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			gotCols, gotRows := res.distStrings()
			if !reflect.DeepEqual(gotCols, wantCols) {
				t.Fatalf("columns = %v, want %v", gotCols, wantCols)
			}
			if !reflect.DeepEqual(gotRows, wantRows) {
				t.Fatalf("rows mismatch:\ngot:  %v\nwant: %v", gotRows, wantRows)
			}
			if exp.PlanFingerprint == "" || exp.PlanFingerprint != res.PlanFingerprint {
				t.Fatalf("EXPLAIN fingerprint %q != execution fingerprint %q", exp.PlanFingerprint, res.PlanFingerprint)
			}

			calls := env.recorder.snapshot()
			if tc.wantPushed {
				if len(calls) != 3 {
					t.Fatalf("shard calls = %d, want 3", len(calls))
				}
				for i, c := range calls {
					if tc.wantNoOffset && strings.Contains(strings.ToUpper(c.sql), "OFFSET") {
						t.Fatalf("shard %d unexpectedly received OFFSET in SQL: %q", i, c.sql)
					}
					if tc.wantMaxPerShard >= 0 && c.rows > tc.wantMaxPerShard {
						t.Fatalf("shard %d returned %d rows, want <= %d (SQL=%q)", i, c.rows, tc.wantMaxPerShard, c.sql)
					}
				}
			}
		})
	}

	// Single-shard query must preserve original LIMIT L OFFSET O directly on the shard
	// without fetching extra rows.
	t.Run("single_shard_keeps_offset_verbatim", func(t *testing.T) {
		sqlText := `SELECT tenant_id, score FROM items WHERE tenant_id = ? ORDER BY score LIMIT 1 OFFSET 1`
		params := []shardservice.Param{shardservice.StringParam(keys[0][0])}
		env.recorder.reset()
		res, err := env.executor.Query(context.Background(), Query{
			SQL: sqlText, Params: params, Class: ClassInteractive,
		})
		if err != nil {
			t.Fatalf("single-shard Query: %v", err)
		}
		if res.Rows.Len() != 0 {
			t.Fatalf("single-shard rows = %d, want 0", res.Rows.Len())
		}
		calls := env.recorder.snapshot()
		if len(calls) != 1 || calls[0].sql != sqlText {
			t.Fatalf("single-shard calls = %+v, want verbatim SQL %q", calls, sqlText)
		}
	})

	// Overflow and shard-cap fallback checks.
	t.Run("shard_cap_and_overflow_fallback", func(t *testing.T) {
		// Direct unit check on int64 overflow in resolveShardRequest.
		prepared, err := env.snap.Prepare(context.Background(),
			`SELECT tenant_id, score FROM items ORDER BY score LIMIT ? OFFSET ?`)
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		if prepared.limitOffset == nil {
			t.Fatal("expected prepared.limitOffset != nil")
		}
		dummyQ := &Query{Params: []shardservice.Param{shardservice.NumberParam("1"), shardservice.NumberParam("1")}}
		if _, _, _, ok := prepared.limitOffset.resolveShardRequest(dummyQ, math.MaxInt, 1, 0); ok {
			t.Fatal("expected overflow (MaxInt + 1) to be rejected")
		}
		if _, _, _, ok := prepared.limitOffset.resolveShardRequest(dummyQ, 15, 15, 20); ok {
			t.Fatal("expected limit+offset (30) > PerShardRows (20) to be rejected")
		}
		// LIMIT 0 OFFSET 1000 must still succeed even under tight PerShardRows.
		if _, _, _, ok := prepared.limitOffset.resolveShardRequest(dummyQ, 0, 1000, 20); !ok {
			t.Fatal("expected LIMIT 0 OFFSET 1000 to stay pushed down")
		}

		// End-to-end cap fallback: with PerShardRows = 50, LIMIT 30 OFFSET 30 (60 > 50)
		// falls back cleanly to CoordinatorQuery (and succeeds since each shard only has 30 rows).
		tightProfiles := DefaultProfiles()
		batch := tightProfiles[ClassBatch]
		batch.PerShardRows = 50
		tightProfiles[ClassBatch] = batch
		tightExec := NewExecutor(env.recorder, NewCatalogHolder(env.snap), Options{Profiles: tightProfiles})

		sqlText := `SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC LIMIT 30 OFFSET 30`
		exp, err := tightExec.Explain(context.Background(), Query{SQL: sqlText, Class: ClassBatch})
		if err != nil {
			t.Fatalf("tight Explain: %v", err)
		}
		if !strings.Contains(exp.PhysicalPlan, "CoordinatorQuery") {
			t.Fatalf("expected CoordinatorQuery fallback when LIMIT+OFFSET > PerShardRows, got:\n%s", exp.PhysicalPlan)
		}
		wantCols, wantRows := groundQueryRows(t, env.groundDB, sqlText, nil)
		res, err := tightExec.Query(context.Background(), Query{SQL: sqlText, Class: ClassBatch})
		if err != nil {
			t.Fatalf("tight Query: %v", err)
		}
		gotCols, gotRows := res.distStrings()
		if !reflect.DeepEqual(gotCols, wantCols) || !reflect.DeepEqual(gotRows, wantRows) {
			t.Fatalf("tight fallback parity mismatch:\ngot=%v/%v\nwant=%v/%v", gotCols, gotRows, wantCols, wantRows)
		}
	})
}

func TestDistributedAVGPushdownParityAndRewrite(t *testing.T) {
	rows, keys := buildRichParityDataset(t)
	env := newThreeShardParityEnv(t, rows, nil)

	cases := []struct {
		name            string
		sql             string
		params          []shardservice.Param
		paramTypes      []sqldriver.ParamType
		wantPushed      bool
		wantShards      int
		wantMaxPerShard int // >= 0 checks bounded shard rows (1 for ungrouped, etc.)
	}{
		{
			name:            "ungrouped_avg",
			sql:             `SELECT AVG(score) FROM items`,
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 1,
		},
		{
			name:            "ungrouped_mixed_aggs_and_alias",
			sql:             `SELECT COUNT(*), SUM(score), AVG(score) AS avg_score, MIN(score), MAX(score) FROM items`,
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 1,
		},
		{
			name:            "ungrouped_multiple_avgs",
			sql:             `SELECT AVG(score) AS avg_s, AVG(weight) AS avg_w FROM items`,
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 1,
		},
		{
			name:            "ungrouped_avg_with_where_param",
			sql:             `SELECT COUNT(*), AVG(score) FROM items WHERE grp = ?`,
			params:          []shardservice.Param{shardservice.StringParam("beta")},
			paramTypes:      []sqldriver.ParamType{sqldriver.ParamTypeText},
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 1,
		},
		{
			name:            "ungrouped_avg_all_null_column",
			sql:             `SELECT COUNT(*), SUM(null_col), AVG(null_col) AS avg_null FROM items`,
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 1,
		},
		{
			name:            "ungrouped_avg_empty_table",
			sql:             `SELECT COUNT(*), SUM(score), AVG(score) FROM empty_items`,
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 1,
		},
		{
			name:            "ungrouped_avg_empty_route",
			sql:             `SELECT COUNT(*), AVG(score) AS avg_s FROM items WHERE tenant_id = 'a' AND tenant_id = 'b'`,
			wantPushed:      true,
			wantShards:      0,
			wantMaxPerShard: 0,
		},
		{
			name:            "grouped_nonlocal_all_aggs",
			sql:             `SELECT grp, COUNT(*), SUM(score), AVG(score) AS avg_score, MIN(score), MAX(score) FROM items GROUP BY grp ORDER BY grp ASC NULLS LAST`,
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 12,
		},
		{
			name:            "grouped_ordered_by_avg_alias_limit_offset",
			sql:             `SELECT grp, COUNT(*), AVG(score) AS avg_score, AVG(weight) AS avg_w FROM items GROUP BY grp ORDER BY avg_score DESC NULLS LAST, grp ASC LIMIT 4 OFFSET 2`,
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 12,
		},
		{
			name:            "grouped_parameterized_limit_offset",
			sql:             `SELECT grp, AVG(score) AS avg_score FROM items WHERE weight IS NOT NULL GROUP BY grp ORDER BY avg_score ASC NULLS FIRST, grp ASC LIMIT ? OFFSET ?`,
			params:          []shardservice.Param{shardservice.NumberParam("3"), shardservice.NumberParam("1")},
			paramTypes:      []sqldriver.ParamType{sqldriver.ParamTypeOther, sqldriver.ParamTypeOther},
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 12,
		},
		{
			name:            "grouped_avg_first_positional_group_by",
			sql:             `SELECT AVG(score) AS avg_score, grp FROM items GROUP BY 2 ORDER BY grp ASC NULLS LAST`,
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 12,
		},
		{
			name:            "grouped_shard_local_group_by_tenant",
			sql:             `SELECT tenant_id, COUNT(*), AVG(score) AS avg_score FROM items GROUP BY tenant_id ORDER BY tenant_id LIMIT 10 OFFSET 5`,
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 30,
		},
		{
			name:            "grouped_empty_table",
			sql:             `SELECT grp, AVG(score) AS avg_score FROM empty_items GROUP BY grp ORDER BY grp`,
			wantPushed:      true,
			wantShards:      3,
			wantMaxPerShard: 0,
		},
		{
			name:            "grouped_empty_route",
			sql:             `SELECT grp, AVG(score) AS avg_score FROM items WHERE tenant_id = 'a' AND tenant_id = 'b' GROUP BY grp`,
			wantPushed:      true,
			wantShards:      0,
			wantMaxPerShard: 0,
		},
		{
			name:            "avg_distinct_falls_back_to_coordinator",
			sql:             `SELECT AVG(DISTINCT score) FROM items WHERE grp = 'alpha'`,
			wantPushed:      false,
			wantShards:      3,
			wantMaxPerShard: -1,
		},
		{
			name:            "grouped_avg_distinct_falls_back_to_coordinator",
			sql:             `SELECT grp, AVG(DISTINCT score) FROM items GROUP BY grp ORDER BY grp ASC NULLS LAST`,
			wantPushed:      false,
			wantShards:      3,
			wantMaxPerShard: -1,
		},
		{
			name:            "avg_filter_falls_back_to_coordinator",
			sql:             `SELECT AVG(score) FILTER (WHERE score > 0) FROM items`,
			wantPushed:      false,
			wantShards:      3,
			wantMaxPerShard: -1,
		},
		{
			name:            "avg_having_falls_back_to_coordinator",
			sql:             `SELECT grp, AVG(score) FROM items GROUP BY grp HAVING AVG(score) > 0 ORDER BY grp`,
			wantPushed:      false,
			wantShards:      3,
			wantMaxPerShard: -1,
		},
		{
			name:            "avg_expression_falls_back_to_coordinator",
			sql:             `SELECT AVG(score) + 1 FROM items WHERE grp = 'alpha'`,
			wantPushed:      false,
			wantShards:      3,
			wantMaxPerShard: -1,
		},
		{
			name:            "grouped_order_by_avg_call_falls_back_to_coordinator",
			sql:             `SELECT grp, AVG(score) FROM items GROUP BY grp ORDER BY AVG(score) DESC NULLS LAST, grp ASC`,
			wantPushed:      false,
			wantShards:      3,
			wantMaxPerShard: -1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantCols, wantRows := groundQueryRows(t, env.groundDB, tc.sql, tc.params)

			exp, err := env.executor.Explain(context.Background(), Query{
				SQL: tc.sql, Params: tc.params, ParamTypes: tc.paramTypes, Class: ClassBatch,
			})
			if err != nil {
				t.Fatalf("Explain: %v", err)
			}
			isCoord := strings.Contains(exp.PhysicalPlan, "CoordinatorQuery")
			if tc.wantPushed && isCoord {
				t.Fatalf("expected pushed-down AVG plan, got CoordinatorQuery:\n%s", exp.PhysicalPlan)
			}
			if !tc.wantPushed && !isCoord {
				t.Fatalf("expected CoordinatorQuery fallback, got:\n%s", exp.PhysicalPlan)
			}

			env.recorder.reset()
			res, err := env.executor.Query(context.Background(), Query{
				SQL: tc.sql, Params: tc.params, ParamTypes: tc.paramTypes, Class: ClassBatch,
			})
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			if res.ShardsFanned != tc.wantShards {
				t.Fatalf("ShardsFanned = %d, want %d", res.ShardsFanned, tc.wantShards)
			}
			gotCols, gotRows := res.distStrings()
			if !reflect.DeepEqual(gotCols, wantCols) {
				t.Fatalf("columns = %v, want %v", gotCols, wantCols)
			}
			if !reflect.DeepEqual(gotRows, wantRows) {
				t.Fatalf("rows mismatch:\ngot:  %v\nwant: %v", gotRows, wantRows)
			}
			if exp.PlanFingerprint == "" || exp.PlanFingerprint != res.PlanFingerprint {
				t.Fatalf("EXPLAIN fingerprint %q != execution fingerprint %q", exp.PlanFingerprint, res.PlanFingerprint)
			}

			calls := env.recorder.snapshot()
			if tc.wantPushed && tc.wantShards > 1 {
				if len(calls) != tc.wantShards {
					t.Fatalf("shard calls = %d, want %d", len(calls), tc.wantShards)
				}
				for i, c := range calls {
					upper := strings.ToUpper(c.sql)
					if !strings.Contains(upper, "SUM(") || !strings.Contains(upper, "COUNT(") {
						t.Fatalf("shard %d SQL missing SUM/COUNT lowering: %q", i, c.sql)
					}
					if strings.Contains(upper, "AVG(") {
						t.Fatalf("shard %d SQL unexpectedly still contains AVG(: %q", i, c.sql)
					}
					if tc.wantMaxPerShard >= 0 && c.rows > tc.wantMaxPerShard {
						t.Fatalf("shard %d returned %d rows, want <= %d (SQL=%q)", i, c.rows, tc.wantMaxPerShard, c.sql)
					}
				}
			}
		})
	}

	// Verify SQL EXPLAIN and EXPLAIN ANALYZE work cleanly with pushed-down
	// LIMIT+OFFSET and AVG plans (and never fall back to CoordinatorQuery).
	t.Run("sql_explain_and_explain_analyze", func(t *testing.T) {
		for _, sqlText := range []string{
			`EXPLAIN SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC LIMIT 5 OFFSET 3`,
			`EXPLAIN ANALYZE SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC LIMIT 5 OFFSET 3`,
			`EXPLAIN SELECT AVG(score) FROM items`,
			`EXPLAIN ANALYZE SELECT AVG(score) FROM items`,
			`EXPLAIN SELECT grp, AVG(score) AS avg_score FROM items GROUP BY grp ORDER BY avg_score DESC LIMIT 3 OFFSET 1`,
			`EXPLAIN ANALYZE SELECT grp, AVG(score) AS avg_score FROM items GROUP BY grp ORDER BY avg_score DESC LIMIT 3 OFFSET 1`,
		} {
			res, err := env.executor.Query(context.Background(), Query{SQL: sqlText, Class: ClassBatch})
			if err != nil {
				t.Fatalf("Query(%q): %v", sqlText, err)
			}
			_, lines := res.distStrings()
			joined := strings.Join(lines, "\n")
			if strings.Contains(joined, "CoordinatorQuery") {
				t.Fatalf("Query(%q) unexpectedly used CoordinatorQuery:\n%s", sqlText, joined)
			}
			if !strings.Contains(joined, "remote-query") {
				t.Fatalf("Query(%q) missing remote-query:\n%s", sqlText, joined)
			}
		}
	})

	// Single-shard AVG keeps the original SQL verbatim without rewriting.
	t.Run("single_shard_avg_no_rewrite", func(t *testing.T) {
		sqlText := `SELECT AVG(score) FROM items WHERE tenant_id = ?`
		params := []shardservice.Param{shardservice.StringParam(keys[0][0])}
		wantCols, wantRows := groundQueryRows(t, env.groundDB, sqlText, params)

		env.recorder.reset()
		res, err := env.executor.Query(context.Background(), Query{
			SQL: sqlText, Params: params, Class: ClassInteractive,
		})
		if err != nil {
			t.Fatalf("single-shard AVG Query: %v", err)
		}
		gotCols, gotRows := res.distStrings()
		if !reflect.DeepEqual(gotCols, wantCols) || !reflect.DeepEqual(gotRows, wantRows) {
			t.Fatalf("single-shard AVG mismatch: got=%v/%v want=%v/%v", gotCols, gotRows, wantCols, wantRows)
		}
		calls := env.recorder.snapshot()
		if len(calls) != 1 || calls[0].sql != sqlText {
			t.Fatalf("single-shard calls = %+v, want verbatim SQL %q", calls, sqlText)
		}
	})
}

func TestDistributedAVGWithWorkerRepartitionExchange(t *testing.T) {
	rows, _ := buildRichParityDataset(t)
	// Publish high-cardinality group stats and tight coordinator memory so the
	// optimizer selects OpRepartition for grouped AVG.
	stats := []TableStatistics{{
		Table:    "items",
		Rows:     Estimate{Value: 750_000, Lower: 600_000, Upper: 750_000, Confidence: 0.9},
		RowBytes: Estimate{Value: 128, Lower: 128, Upper: 128, Confidence: 0.9},
		Partitions: []PartitionStatistics{
			{Partition: "-55", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
			{Partition: "55-aa", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
			{Partition: "aa-", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
		},
		Groups: []GroupStatistics{{
			Paths:    []string{"/grp"},
			Distinct: queryplanner.ExactEstimate(40_000),
		}},
	}}
	env := newThreeShardParityEnv(t, rows, stats)

	profiles := DefaultProfiles()
	batch := profiles[ClassBatch]
	batch.MaxAggregateBytes = 32 << 20
	batch.MaxWorkerAggregateBytes = 20 << 20
	profiles[ClassBatch] = batch
	repartExec := NewExecutor(env.recorder, NewCatalogHolder(env.snap), Options{Profiles: profiles})

	sqlText := `SELECT grp, COUNT(*), AVG(score) AS avg_score FROM items GROUP BY grp ORDER BY avg_score DESC NULLS LAST, grp ASC LIMIT 4 OFFSET 1`
	exp, err := repartExec.Explain(context.Background(), Query{SQL: sqlText, Class: ClassBatch})
	if err != nil {
		t.Fatalf("Explain repartition AVG: %v", err)
	}
	if !strings.Contains(exp.PhysicalPlan, "repartition") {
		t.Fatalf("expected repartition plan, got:\n%s", exp.PhysicalPlan)
	}

	wantCols, wantRows := groundQueryRows(t, env.groundDB, sqlText, nil)
	res, err := repartExec.Query(context.Background(), Query{SQL: sqlText, Class: ClassBatch})
	if err != nil {
		t.Fatalf("Query repartition AVG: %v", err)
	}
	gotCols, gotRows := res.distStrings()
	if !reflect.DeepEqual(gotCols, wantCols) || !reflect.DeepEqual(gotRows, wantRows) {
		t.Fatalf("repartition AVG mismatch:\ngot:  %v %v\nwant: %v %v", gotCols, gotRows, wantCols, wantRows)
	}
}

// TestComputeExactAVGCellEdgeCases pins the merged AVG against PostgreSQL
// 16's numeric division of the merged sum by the merged count.
func TestComputeExactAVGCellEdgeCases(t *testing.T) {
	cases := []struct {
		name     string
		sum      shardservice.Cell
		count    shardservice.Cell
		wantNull bool
		want     string
	}{
		{"zero_count", shardservice.Cell{Null: true}, shardservice.Cell{Bytes: []byte("0")}, true, ""},
		{"null_sum_nonzero_count", shardservice.Cell{Null: true}, shardservice.Cell{Bytes: []byte("3")}, true, ""},
		{"zero_sum", shardservice.Cell{Bytes: []byte("0")}, shardservice.Cell{Bytes: []byte("5")}, false, "0.00000000000000000000"},
		{"negative_zero_sum", shardservice.Cell{Bytes: []byte("-0.00")}, shardservice.Cell{Bytes: []byte("3")}, false, "0.00000000000000000000"},
		{"exact_int", shardservice.Cell{Bytes: []byte("9")}, shardservice.Cell{Bytes: []byte("3")}, false, "3.0000000000000000"},
		{"finite_decimal", shardservice.Cell{Bytes: []byte("10")}, shardservice.Cell{Bytes: []byte("4")}, false, "2.5000000000000000"},
		{"negative_finite", shardservice.Cell{Bytes: []byte("-7")}, shardservice.Cell{Bytes: []byte("2")}, false, "-3.5000000000000000"},
		{"repeating_one_third", shardservice.Cell{Bytes: []byte("1")}, shardservice.Cell{Bytes: []byte("3")}, false, "0.33333333333333333333"},
		{"repeating_two_thirds", shardservice.Cell{Bytes: []byte("2")}, shardservice.Cell{Bytes: []byte("3")}, false, "0.66666666666666666667"},
		{"min_int64_div_1", shardservice.Cell{Bytes: []byte("-9223372036854775808")}, shardservice.Cell{Bytes: []byte("1")}, false, "-9223372036854775808"},
		{"min_int64_div_2", shardservice.Cell{Bytes: []byte("-9223372036854775808")}, shardservice.Cell{Bytes: []byte("2")}, false, "-4611686018427387904"},
		{"scientific_small", shardservice.Cell{Bytes: []byte("4e-20")}, shardservice.Cell{Bytes: []byte("2")}, false, "0.000000000000000000020000000000000000"},
		{"huge_scientific_exponent", shardservice.Cell{Bytes: []byte("1e10000")}, shardservice.Cell{Bytes: []byte("2")}, false, "5e9999"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sum, count := cellOfJSON(tc.sum), cellOfJSON(tc.count)
			got, err := computeExactAVGCell(&sum, &count, 1<<20)
			if err != nil {
				t.Fatalf("computeExactAVGCell: %v", err)
			}
			if got.IsNull() != tc.wantNull {
				t.Fatalf("null = %v, want %v (%s)", got.IsNull(), tc.wantNull, got)
			}
			if !tc.wantNull && got.String() != tc.want {
				t.Fatalf("AVG = %s, want %s", got, tc.want)
			}
		})
	}
}

func BenchmarkDistributedLimitOffsetAndAVGPushdown(b *testing.B) {
	man := threeShardManifest(b, 1)
	const perShard = 300
	keys := pickKeysPerShard(b, man, perShard)
	rows := make([]parityRow, 0, perShard*3)
	for s := 0; s < 3; s++ {
		for i := 0; i < perShard; i++ {
			g := fmt.Sprintf("g%d", i%10)
			sc := fmt.Sprintf("%d", i*3+s)
			w := fmt.Sprintf("%d.5", i)
			rows = append(rows, parityRow{tenantID: keys[s][i], grp: &g, score: &sc, weight: &w})
		}
	}
	env := newThreeShardParityEnv(b, rows, nil)
	ctx := context.Background()

	b.Run("LimitOffsetPushdown_900rows_L10_O20", func(b *testing.B) {
		q := Query{SQL: `SELECT tenant_id, score FROM items ORDER BY score DESC, tenant_id ASC LIMIT 10 OFFSET 20`, Class: ClassBatch}
		env.recorder.reset()
		if _, err := env.executor.Query(ctx, q); err != nil {
			b.Fatal(err)
		}
		var shardRows int
		for _, c := range env.recorder.snapshot() {
			shardRows += c.rows
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			env.recorder.reset()
			if _, err := env.executor.Query(ctx, q); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(shardRows), "shard-rows/op")
	})

	b.Run("LimitOffsetCoordinatorBaseline_900rows_L10_O20", func(b *testing.B) {
		q := Query{SQL: `SELECT tenant_id, score FROM items ORDER BY -score ASC, tenant_id ASC LIMIT 10 OFFSET 20`, Class: ClassBatch}
		env.recorder.reset()
		if _, err := env.executor.Query(ctx, q); err != nil {
			b.Fatal(err)
		}
		var shardRows int
		for _, c := range env.recorder.snapshot() {
			shardRows += c.rows
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			env.recorder.reset()
			if _, err := env.executor.Query(ctx, q); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(shardRows), "shard-rows/op")
	})

	b.Run("AVGUngroupedPushdown_900rows", func(b *testing.B) {
		q := Query{SQL: `SELECT AVG(score) FROM items`, Class: ClassBatch}
		env.recorder.reset()
		if _, err := env.executor.Query(ctx, q); err != nil {
			b.Fatal(err)
		}
		var shardRows int
		for _, c := range env.recorder.snapshot() {
			shardRows += c.rows
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			env.recorder.reset()
			if _, err := env.executor.Query(ctx, q); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(shardRows), "shard-rows/op")
	})

	b.Run("AVGGroupedPushdown_900rows_10groups", func(b *testing.B) {
		q := Query{SQL: `SELECT grp, COUNT(*), SUM(score), AVG(score) AS avg_s FROM items GROUP BY grp ORDER BY avg_s DESC`, Class: ClassBatch}
		env.recorder.reset()
		if _, err := env.executor.Query(ctx, q); err != nil {
			b.Fatal(err)
		}
		var shardRows int
		for _, c := range env.recorder.snapshot() {
			shardRows += c.rows
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			env.recorder.reset()
			if _, err := env.executor.Query(ctx, q); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(shardRows), "shard-rows/op")
	})

	b.Run("AVGCoordinatorBaseline_900rows", func(b *testing.B) {
		q := Query{SQL: `SELECT AVG(score) + 0 FROM items`, Class: ClassBatch}
		env.recorder.reset()
		if _, err := env.executor.Query(ctx, q); err != nil {
			b.Fatal(err)
		}
		var shardRows int
		for _, c := range env.recorder.snapshot() {
			shardRows += c.rows
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			env.recorder.reset()
			if _, err := env.executor.Query(ctx, q); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(shardRows), "shard-rows/op")
	})
}
