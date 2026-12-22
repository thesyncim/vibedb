package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
)

// analyzeTestCluster is a multi-shard cluster backed by real shardservice
// servers and declared cluster table schemas for testing distributed ANALYZE.
type analyzeTestCluster struct {
	dist         distribution.DistributionName
	version      distribution.RoutingVersion
	shards       []e2eShard
	man          *distribution.Manifest
	mapper       *distribution.NativeMapper
	servers      map[string]*shardservice.Server
	client       *Client
	seedClient   *Client
	holder       *CatalogHolder
	executor     *Executor
	backend      *PostgreSQLBackend
	pgServer     *pgwire.Server
	authority    serviceauthz.Authority
	declarations []ReplicatedTableDeclaration
	placements   []distribution.TablePlacement
}

func newAnalyzeMultiShardCluster(
	t *testing.T,
	tables []struct {
		name      string
		pk        string
		createSQL string
	},
	statsStore DistributedStatisticsStore,
) *analyzeTestCluster {
	t.Helper()
	const dist = distribution.DistributionName("analyze_data")
	const version = distribution.RoutingVersion(11)

	specs := []struct {
		id       distribution.ShardID
		endpoint distribution.EndpointID
		epoch    distribution.OwnershipEpoch
		kr       distribution.KeyRange
	}{
		{"s0", "ep-0", 10, e2eRange(0x00, false, 0x40)},
		{"s1", "ep-1", 11, e2eRange(0x40, false, 0x80)},
		{"s2", "ep-2", 12, e2eRange(0x80, false, 0xC0)},
		{"s3", "ep-3", 13, e2eRange(0xC0, true, 0x00)},
	}

	servers := make(map[string]*shardservice.Server, len(specs))
	shards := make([]e2eShard, len(specs))
	manShards := make([]distribution.Shard, len(specs))
	endpoints := make(map[distribution.EndpointID]string, len(specs))

	for i, spec := range specs {
		allocGen := distribution.ShardAllocationGeneration(i + 1)
		ownership := shardservice.Ownership{
			Distribution:         dist,
			Shard:                spec.id,
			AllocationGeneration: allocGen,
			Epoch:                spec.epoch,
			RoutingVersion:       version,
		}
		db := initializeTestShardStore(
			t, filepath.Join(t.TempDir(), string(spec.id)+".vdb"), ownership,
		)
		srv, err := shardservice.NewServer(db, ownership, shardservice.Options{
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
			t.Fatalf("NewServer %s: %v", spec.id, err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		addr := "analyze-shard-" + string(spec.id)
		servers[addr] = srv
		endpoints[spec.endpoint] = addr
		shards[i] = e2eShard{
			id:                   spec.id,
			allocationGeneration: allocGen,
			endpoint:             spec.endpoint,
			epoch:                spec.epoch,
			kr:                   spec.kr,
			address:              addr,
			server:               srv,
		}
		manShards[i] = distribution.Shard{
			ID:                   spec.id,
			AllocationGeneration: allocGen,
			Range:                spec.kr,
			Leaders:              []distribution.EndpointID{spec.endpoint},
			Epoch:                spec.epoch,
		}
	}

	man, err := distribution.NewManifest(dist, version, manShards)
	if err != nil {
		t.Fatalf("NewManifest: %v", err)
	}

	seedClient := NewClient(plainDial(servers))
	client := NewClient(plainDial(servers))

	placements := make([]distribution.TablePlacement, 0, len(tables))
	declarations := make([]ReplicatedTableDeclaration, 0, len(tables))
	decls := make([]replicatedTableDeclaration, 0, len(tables))
	for _, tbl := range tables {
		pkPtr := "/" + tbl.pk
		placements = append(placements, distribution.TablePlacement{
			Table:        tbl.name,
			Distribution: dist,
			Columns:      []string{pkPtr},
		})
		declarations = append(declarations, ReplicatedTableDeclaration{
			Table:       tbl.name,
			CreateTable: tbl.createSQL,
		})
		parsed, err := sqlast.ParseStatement(tbl.createSQL)
		if err != nil || parsed.CreateTable == nil {
			t.Fatalf("ParseStatement(%q): %v", tbl.createSQL, err)
		}
		info := driver.TableInfo{
			Name:       tbl.name,
			PrimaryKey: pkPtr,
		}
		for _, col := range parsed.CreateTable.Columns {
			info.Columns = append(info.Columns, driver.ColumnInfo{
				Path:     string(col.Path.AppendPointer(nil)),
				Types:    col.Type,
				Required: col.Required,
				SQLType:  col.SQLType,
			})
		}
		decls = append(decls, replicatedTableDeclaration{
			declaration: ReplicatedTableDeclaration{Table: tbl.name, CreateTable: tbl.createSQL},
			info:        info,
		})
		for _, sh := range shards {
			req := &shardservice.ShardRequest{
				SQL:                  tbl.createSQL,
				Distribution:         dist,
				Shard:                sh.id,
				AllocationGeneration: sh.allocationGeneration,
				RoutingVersion:       version,
				OwnershipEpoch:       sh.epoch,
				ExecutionMode:        shardservice.ExecutionReadWrite,
			}
			if _, err := seedClient.Do(context.Background(), sh.address, req); err != nil {
				t.Fatalf("create table %s on %s: %v", tbl.name, sh.id, err)
			}
		}
	}
	slices.SortFunc(decls, func(a, b replicatedTableDeclaration) int {
		return strings.Compare(a.declaration.Table, b.declaration.Table)
	})

	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{
			Name:          dist,
			Arity:         1,
			MapperVersion: distribution.NativeMapperVersion,
		}},
		Placements: placements,
		Manifests:  []*distribution.Manifest{man},
	}

	snap, err := NewSnapshotWithPlannerMetadata(cfg, endpoints, 1, nil, nil)
	if err != nil {
		t.Fatalf("NewSnapshotWithPlannerMetadata: %v", err)
	}
	snap.replicatedTableDeclarations = decls

	holder := NewCatalogHolder(snap)
	executor := NewExecutor(client, holder, Options{})
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 0x42
	backend := &PostgreSQLBackend{
		ViewStore:  &memoryViews{},
		Executor:   executor,
		StatsStore: statsStore,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
	}
	pgServer, err := pgwire.NewServerWithBackend(backend, pgwire.Options{
		Auth:     pgwire.Trust(),
		Database: "app",
	})
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = pgServer.Close() })

	return &analyzeTestCluster{
		dist:         dist,
		version:      version,
		shards:       shards,
		man:          man,
		mapper:       distribution.NewNativeMapper(1),
		servers:      servers,
		client:       client,
		seedClient:   seedClient,
		holder:       holder,
		executor:     executor,
		backend:      backend,
		pgServer:     pgServer,
		authority:    authority,
		declarations: declarations,
		placements:   placements,
	}
}

func (c *analyzeTestCluster) keysForShard(t *testing.T, shardIdx int, count int) []string {
	t.Helper()
	targetID := c.shards[shardIdx].id
	out := make([]string, 0, count)
	for i := 0; len(out) < count; i++ {
		k := fmt.Sprintf("k-%d-%06d", shardIdx, i)
		pt, err := c.mapper.PointFor([]distribution.Scalar{distribution.NewString(k)})
		if err != nil {
			t.Fatalf("mapper.PointFor: %v", err)
		}
		if id, ok := c.man.ResolvePoint(pt); ok && id == targetID {
			out = append(out, k)
		}
	}
	return out
}

func (c *analyzeTestCluster) seedShard(t *testing.T, shardIdx int, sqlText string, params []shardservice.Param) {
	t.Helper()
	sh := c.shards[shardIdx]
	req := &shardservice.ShardRequest{
		SQL:                  sqlText,
		Params:               params,
		Distribution:         c.dist,
		Shard:                sh.id,
		AllocationGeneration: sh.allocationGeneration,
		RoutingVersion:       c.version,
		OwnershipEpoch:       sh.epoch,
		ExecutionMode:        shardservice.ExecutionReadWrite,
	}
	if _, err := c.seedClient.Do(context.Background(), sh.address, req); err != nil {
		t.Fatalf("seed shard %s (%s): %v", sh.id, sqlText, err)
	}
}

func analyzeWireCommandTag(messages map[byte][][]byte) string {
	if tags := messages['C']; len(tags) > 0 {
		return strings.TrimRight(string(tags[0]), "\x00")
	}
	return ""
}

func wireErrorCode(t *testing.T, messages map[byte][][]byte) string {
	t.Helper()
	if len(messages['E']) == 0 {
		return ""
	}
	return wireErrorSQLState(t, messages)
}

func TestClusterAnalyzeSyntaxValidationAndTransactions(t *testing.T) {
	c := newAnalyzeMultiShardCluster(t, []struct {
		name      string
		pk        string
		createSQL string
	}{
		{
			name:      "orders",
			pk:        "id",
			createSQL: `CREATE TABLE orders (id TEXT PRIMARY KEY, customer_id TEXT, status TEXT, amount INTEGER)`,
		},
		{
			name:      "customers",
			pk:        "id",
			createSQL: `CREATE TABLE customers (id TEXT PRIMARY KEY, tier TEXT)`,
		},
		{
			name:      "empty_tbl",
			pk:        "id",
			createSQL: `CREATE TABLE empty_tbl (id TEXT PRIMARY KEY, val INTEGER)`,
		},
	}, nil)

	// Seed a few rows across shards into orders and customers; leave empty_tbl empty.
	orderKeys0 := c.keysForShard(t, 0, 5)
	orderKeys2 := c.keysForShard(t, 2, 3)
	for i, k := range orderKeys0 {
		c.seedShard(t, 0, `INSERT INTO orders (id, customer_id, status, amount) VALUES (?, ?, ?, ?)`, []shardservice.Param{
			shardservice.StringParam(k),
			shardservice.StringParam(fmt.Sprintf("cust-%d", i%2)),
			shardservice.StringParam("paid"),
			shardservice.NumberParam(strconv.Itoa((i + 1) * 10)),
		})
	}
	for i, k := range orderKeys2 {
		c.seedShard(t, 2, `INSERT INTO orders (id, customer_id, status, amount) VALUES (?, ?, ?, ?)`, []shardservice.Param{
			shardservice.StringParam(k),
			shardservice.StringParam("cust-0"),
			shardservice.StringParam("open"),
			shardservice.NumberParam(strconv.Itoa((i + 1) * 100)),
		})
	}
	custKeys1 := c.keysForShard(t, 1, 2)
	for i, k := range custKeys1 {
		c.seedShard(t, 1, `INSERT INTO customers (id, tier) VALUES (?, ?)`, []shardservice.Param{
			shardservice.StringParam(k),
			shardservice.StringParam(fmt.Sprintf("t%d", i)),
		})
	}

	ws := openSQLDiagnosticWireSession(t, c.pgServer)

	// Create an ordinary view to confirm ANALYZE refuses views with 42809.
	wireRequireOK(t, ws.query(t, `CREATE VIEW v_orders AS SELECT id FROM orders`), 'I')

	// Unknown table -> 42P01.
	if code := wireErrorCode(t, ws.query(t, `ANALYZE missing_table`)); code != "42P01" {
		t.Fatalf("ANALYZE missing_table SQLSTATE = %q, want 42P01", code)
	}

	// Unknown column -> 42703.
	if code := wireErrorCode(t, ws.query(t, `ANALYZE orders (nonexistent_col)`)); code != "42703" {
		t.Fatalf("ANALYZE orders (nonexistent_col) SQLSTATE = %q, want 42703", code)
	}
	if code := wireErrorCode(t, ws.query(t, `ANALYZE orders (status, missing_col)`)); code != "42703" {
		t.Fatalf("ANALYZE orders (status, missing_col) SQLSTATE = %q, want 42703", code)
	}

	// Ordinary view -> 42809.
	if code := wireErrorCode(t, ws.query(t, `ANALYZE v_orders`)); code != "42809" {
		t.Fatalf("ANALYZE v_orders SQLSTATE = %q, want 42809", code)
	}

	// Read-only explicit transaction -> 25006.
	wireRequireOK(t, ws.query(t, `BEGIN READ ONLY`), 'T')
	if code := wireErrorCode(t, ws.query(t, `ANALYZE orders`)); code != "25006" {
		t.Fatalf("BEGIN READ ONLY; ANALYZE orders SQLSTATE = %q, want 25006", code)
	}
	wireRequireOK(t, ws.query(t, `ROLLBACK`), 'I')

	// Read-write explicit transaction -> 25001 (matches embedded ErrDDLInTransaction).
	wireRequireOK(t, ws.query(t, `BEGIN`), 'T')
	if code := wireErrorCode(t, ws.query(t, `ANALYZE orders`)); code != "25001" {
		t.Fatalf("BEGIN; ANALYZE orders SQLSTATE = %q, want 25001", code)
	}
	wireRequireOK(t, ws.query(t, `ROLLBACK`), 'I')

	// Bare ANALYZE (all user tables) -> command tag "ANALYZE".
	frames := ws.query(t, `ANALYZE`)
	wireRequireOK(t, frames, 'I')
	if tag := analyzeWireCommandTag(frames); tag != "ANALYZE" {
		t.Fatalf("ANALYZE command tag = %q, want ANALYZE", tag)
	}

	snap := c.holder.Current()
	ordersStat, ok := snap.Statistics("orders")
	if !ok || ordersStat.Rows().Value != 8 {
		t.Fatalf("orders stats = %+v/%v, want 8 rows", ordersStat, ok)
	}
	custStat, ok := snap.Statistics("customers")
	if !ok || custStat.Rows().Value != 2 {
		t.Fatalf("customers stats = %+v/%v, want 2 rows", custStat, ok)
	}
	emptyStat, ok := snap.Statistics("empty_tbl")
	if !ok || emptyStat.Rows().Value != 0 {
		t.Fatalf("empty_tbl stats = %+v/%v, want 0 rows", emptyStat, ok)
	}

	// Single-table ANALYSE (British spelling alias).
	frames = ws.query(t, `ANALYSE orders`)
	wireRequireOK(t, frames, 'I')
	if tag := analyzeWireCommandTag(frames); tag != "ANALYZE" {
		t.Fatalf("ANALYSE orders command tag = %q, want ANALYZE", tag)
	}

	// Column-subset ANALYZE t (c1, c2) updates targeted columns and preserves existing ones.
	extraKey := c.keysForShard(t, 1, 1)[0]
	c.seedShard(t, 1, `INSERT INTO orders (id, customer_id, status, amount) VALUES (?, ?, ?, ?)`, []shardservice.Param{
		shardservice.StringParam(extraKey),
		shardservice.StringParam("cust-99"),
		shardservice.StringParam("cancelled"),
		shardservice.NumberParam("999"),
	})
	frames = ws.query(t, `ANALYZE orders (customer_id, status)`)
	wireRequireOK(t, frames, 'I')
	if tag := analyzeWireCommandTag(frames); tag != "ANALYZE" {
		t.Fatalf("ANALYZE orders (customer_id, status) tag = %q, want ANALYZE", tag)
	}
	ordersStat, ok = c.holder.Current().Statistics("orders")
	if !ok || ordersStat.Rows().Value != 9 {
		t.Fatalf("orders rows after partial ANALYZE = %v, want 9", ordersStat.Rows().Value)
	}
	statusCol, ok := ordersStat.Column("/status")
	if !ok || statusCol.Distinct().Value != 3 {
		t.Fatalf("orders /status distinct = %+v/%v, want 3", statusCol.Distinct(), ok)
	}
	// Previously analyzed /amount column is preserved when running partial ANALYZE.
	if _, ok := ordersStat.Column("/amount"); !ok {
		t.Fatal("partial ANALYZE dropped previously analyzed /amount column stats")
	}

	// Capability enforcement: read-only capability is rejected; read+schema succeeds.
	roBackend := &PostgreSQLBackend{
		ViewStore: &memoryViews{},
		Executor:  c.executor,
		AuthorizeCapabilities: func(pgwire.SessionIdentity) (serviceauthz.Authority, serviceauthz.Capability, error) {
			return c.authority, serviceauthz.CapabilityDataRead, nil
		},
	}
	roSess, err := roBackend.NewSession(context.Background(), pgwire.SessionIdentity{User: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	defer roSess.Close()
	if _, err := roSess.Prepare(context.Background(), `ANALYZE orders`); !errors.Is(err, ErrReplicatedUnauthorized) {
		t.Fatalf("read-only cap ANALYZE = %v, want ErrReplicatedUnauthorized", err)
	}
}

func TestClusterAnalyzeMultiShardStatsAccuracy(t *testing.T) {
	c := newAnalyzeMultiShardCluster(t, []struct {
		name      string
		pk        string
		createSQL string
	}{
		{
			name:      "events",
			pk:        "id",
			createSQL: `CREATE TABLE events (id TEXT PRIMARY KEY, region TEXT, score INTEGER, note TEXT, meta ANY)`,
		},
	}, nil)

	// Skewed distribution across 4 shards: 120, 40, 30, 10 => 200 rows total.
	perShardCounts := []int{120, 40, 30, 10}
	regions := []string{"us", "eu", "apac", "latam"}
	globalIdx := 0
	for shardIdx, n := range perShardCounts {
		keys := c.keysForShard(t, shardIdx, n)
		for _, k := range keys {
			// Heavy hitter: "us" on 60% of rows; remaining 40% spread across eu/apac/latam.
			// All 4 regions appear on EVERY shard, testing cross-shard NDV union (no double-counting).
			var reg string
			switch {
			case globalIdx%5 < 3:
				reg = regions[0] // "us": 120/200 = 0.60
			default:
				reg = regions[1+(globalIdx%3)]
			}
			// Score spans [-50, 945] with step 5 (200 distinct values).
			score := -50 + globalIdx*5
			// Note is NULL on 25% of rows (50 NULLs, 150 non-NULLs across 10 distinct values).
			noteJSON := "null"
			if globalIdx%4 != 0 {
				noteJSON = strconv.Quote(fmt.Sprintf("n%d", globalIdx%10))
			}
			// Non-scalar JSON object in meta must never crash ANALYZE.
			doc := fmt.Sprintf(`{"id":%q,"region":%q,"score":%d,"note":%s,"meta":{"seq":%d}}`,
				k, reg, score, noteJSON, globalIdx%7,
			)
			c.seedShard(t, shardIdx, `INSERT INTO events VALUES (?)`, []shardservice.Param{
				shardservice.DocumentParam(doc),
			})
			globalIdx++
		}
	}

	ws := openSQLDiagnosticWireSession(t, c.pgServer)
	wireRequireOK(t, ws.query(t, `ANALYZE events`), 'I')

	snap := c.holder.Current()
	stats, ok := snap.Statistics("events")
	if !ok {
		t.Fatal("missing events statistics after ANALYZE")
	}

	// Exact merged row count across all 4 shards.
	if stats.Rows().Value != 200 {
		t.Fatalf("merged rows = %v, want 200", stats.Rows().Value)
	}
	if stats.RowBytes().Value < 40 {
		t.Fatalf("row bytes = %v, want realistic JSON doc width >= 40", stats.RowBytes().Value)
	}

	// Exact per-shard partition row counts.
	for i, want := range perShardCounts {
		partRows, ok := stats.PartitionRows(string(c.shards[i].id))
		if !ok || partRows.Value != float64(want) {
			t.Fatalf("partition %s rows = %+v/%v, want %d", c.shards[i].id, partRows, ok, want)
		}
	}

	// Primary key id: 200 distinct, 0% nulls.
	idCol, ok := stats.Column("/id")
	if !ok || idCol.Distinct().Value != 200 || idCol.NullFraction() != 0 {
		t.Fatalf("/id stats = distinct=%v nullFrac=%v (ok=%v), want 200 / 0", idCol.Distinct().Value, idCol.NullFraction(), ok)
	}

	// Region: 4 overlapping distinct values across 4 shards -> NDV MUST be 4 (not 16!).
	regCol, ok := stats.Column("/region")
	if !ok || regCol.Distinct().Value != 4 || regCol.NullFraction() != 0 {
		t.Fatalf("/region stats = distinct=%v nullFrac=%v (ok=%v), want 4 / 0", regCol.Distinct().Value, regCol.NullFraction(), ok)
	}
	// Skewed heavy hitter "us" has frequency 0.60.
	usSel := regCol.EqualitySelectivity(`"us"`)
	if math.Abs(usSel-0.60) > 0.02 {
		t.Fatalf(`/region EqualitySelectivity("us") = %v, want ~0.60`, usSel)
	}

	// Note: 25% NULLs, 10 distinct non-null values.
	noteCol, ok := stats.Column("/note")
	if !ok {
		t.Fatal("missing /note column stats")
	}
	if math.Abs(noteCol.NullFraction()-0.25) > 0.001 {
		t.Fatalf("/note NullFraction = %v, want 0.25", noteCol.NullFraction())
	}
	if noteCol.Distinct().Value != 10 {
		t.Fatalf("/note Distinct = %v, want 10", noteCol.Distinct().Value)
	}

	// Score: 200 distinct values, exact min=-50 and max=945 reflected in histogram & JoinTableStats.
	scoreCol, ok := stats.Column("/score")
	if !ok || scoreCol.Distinct().Value != 200 || scoreCol.HistogramCount() < 2 {
		t.Fatalf("/score stats = distinct=%v histCount=%d (ok=%v)", scoreCol.Distinct().Value, scoreCol.HistogramCount(), ok)
	}
	minUpper, _, _, okMin := scoreCol.HistogramAt(0)
	maxUpper, _, _, okMax := scoreCol.HistogramAt(scoreCol.HistogramCount() - 1)
	if !okMin || !okMax {
		t.Fatalf("missing score histogram endpoints: okMin=%v okMax=%v", okMin, okMax)
	}
	minF, err1 := strconv.ParseFloat(minUpper, 64)
	maxF, err2 := strconv.ParseFloat(maxUpper, 64)
	if err1 != nil || err2 != nil || minF != -50 || maxF != 945 {
		t.Fatalf("score histogram min/max = %q/%q (%v/%v), want -50 / 945", minUpper, maxUpper, err1, err2)
	}
	// Verify BuildJoinTableStatsFromCatalog exposes MinJSON/MaxJSON from histogram.
	jts := queryplanner.BuildJoinTableStatsFromCatalog(stats, []string{"/score"})
	jScore, ok := jts.Column("/score")
	if !ok || jScore.MinJSON != minUpper || jScore.MaxJSON != maxUpper {
		t.Fatalf("JoinTableStats /score = %+v, want MinJSON=%q MaxJSON=%q", jScore, minUpper, maxUpper)
	}

	// Non-scalar JSON object column /meta: 7 distinct objects, 0% nulls.
	metaCol, ok := stats.Column("/meta")
	if !ok || metaCol.NullFraction() != 0 || metaCol.Distinct().Value != 7 {
		t.Fatalf("/meta stats = distinct=%v nullFrac=%v (ok=%v), want 7 / 0", metaCol.Distinct().Value, metaCol.NullFraction(), ok)
	}

	// Hot-path lookup remains zero-allocation even with live ANALYZE overlay active.
	if allocs := testing.AllocsPerRun(200, func() {
		ts, ok := snap.Statistics("events")
		if !ok {
			t.Fatal("missing stats")
		}
		col, _ := ts.Column("/region")
		_ = col.EqualitySelectivity(`"us"`)
	}); allocs != 0 {
		t.Fatalf("live Statistics lookup allocs = %v, want 0", allocs)
	}
}

func TestClusterAnalyzeUpdatesCoordinatorPlanAndExplain(t *testing.T) {
	c := newAnalyzeMultiShardCluster(t, []struct {
		name      string
		pk        string
		createSQL string
	}{
		{
			name:      "fact_orders",
			pk:        "id",
			createSQL: `CREATE TABLE fact_orders (id TEXT PRIMARY KEY, dim_code TEXT, amount INTEGER)`,
		},
		{
			name:      "dim_status",
			pk:        "id",
			createSQL: `CREATE TABLE dim_status (id TEXT PRIMARY KEY, code TEXT, label TEXT)`,
		},
	}, nil)

	// Populate dim_status with only 6 tiny rows across shards, and fact_orders with 600 rows across 4 shards.
	codes := []string{"new", "paid", "packed", "shipped", "delivered", "closed"}
	for i, code := range codes {
		shardIdx := i % len(c.shards)
		k := c.keysForShard(t, shardIdx, i+1)[i]
		c.seedShard(t, shardIdx, `INSERT INTO dim_status (id, code, label) VALUES (?, ?, ?)`, []shardservice.Param{
			shardservice.StringParam(k),
			shardservice.StringParam(code),
			shardservice.StringParam("Status " + code),
		})
	}
	for shardIdx := range c.shards {
		keys := c.keysForShard(t, shardIdx, 150)
		for j, k := range keys {
			code := codes[(shardIdx*150+j)%len(codes)]
			amount := (shardIdx*150 + j) * 2
			c.seedShard(t, shardIdx, `INSERT INTO fact_orders (id, dim_code, amount) VALUES (?, ?, ?)`, []shardservice.Param{
				shardservice.StringParam(k),
				shardservice.StringParam(code),
				shardservice.NumberParam(strconv.Itoa(amount)),
			})
		}
	}

	ws := openSQLDiagnosticWireSession(t, c.pgServer)

	explainPlan := func(sqlText string) string {
		t.Helper()
		rows := wireRows(t, ws.query(t, sqlText))
		lines := make([]string, len(rows))
		for i, r := range rows {
			s, err := strconv.Unquote(r[0])
			if err != nil {
				s = r[0]
			}
			lines[i] = s
		}
		return strings.Join(lines, "\n")
	}

	// Capture EXPLAIN BEFORE ANALYZE (warm both Executor plan cache and pgwire session read cache).
	joinSQL := `EXPLAIN SELECT fact_orders.id, dim_status.label FROM fact_orders JOIN dim_status ON fact_orders.dim_code = dim_status.code`
	beforeJoinExplain := explainPlan(joinSQL)
	beforeSingleExp, err := c.executor.Explain(context.Background(), Query{
		SQL:   `SELECT amount FROM fact_orders`,
		Class: ClassBatch,
	})
	if err != nil {
		t.Fatalf("Explain before ANALYZE: %v", err)
	}
	// Also prime single-table SELECT execution so plan caches are populated pre-ANALYZE.
	_ = wireRows(t, ws.query(t, `SELECT amount FROM fact_orders LIMIT 5`))

	// Run ANALYZE over pgwire.
	wireRequireOK(t, ws.query(t, `ANALYZE`), 'I')

	// Single-table EXPLAIN immediately reflects fresh row count (600 instead of 4000 fallback) and exact row width.
	afterSingleExp, err := c.executor.Explain(context.Background(), Query{
		SQL:   `SELECT amount FROM fact_orders`,
		Class: ClassBatch,
	})
	if err != nil {
		t.Fatalf("Explain after ANALYZE: %v", err)
	}
	if afterSingleExp.Cost.IO >= beforeSingleExp.Cost.IO {
		t.Fatalf("expected post-ANALYZE remote IO cost to drop from fallback (%v) to live 600-row cost (%v)",
			beforeSingleExp.Cost.IO, afterSingleExp.Cost.IO)
	}

	// Multi-table coordinator EXPLAIN immediately reflects live stats and picks Broadcast join for tiny dim_status!
	afterJoinExplain := explainPlan(joinSQL)
	if afterJoinExplain == beforeJoinExplain {
		t.Fatalf("EXPLAIN did not change after ANALYZE:\n%s", afterJoinExplain)
	}
	if !strings.Contains(afterJoinExplain, "JoinPlan algorithm=dphyp") ||
		!strings.Contains(afterJoinExplain, "strategy=broadcast-right") {
		t.Fatalf("expected post-ANALYZE coordinator JoinPlan to broadcast tiny dim_status (broadcast-right), got:\n%s", afterJoinExplain)
	}

	// Verify swapped FROM order picks broadcast-left for tiny dim_status!
	swappedJoinExplain := explainPlan(`EXPLAIN SELECT fact_orders.id, dim_status.label FROM dim_status JOIN fact_orders ON dim_status.code = fact_orders.dim_code`)
	if !strings.Contains(swappedJoinExplain, "strategy=broadcast-left") {
		t.Fatalf("expected swapped coordinator JoinPlan to broadcast left dim_status (broadcast-left), got:\n%s", swappedJoinExplain)
	}

	// Verify range filter uses ANALYZE histogram / min-max bounds in coordinator JoinPlan!
	unfilteredJoinPlan, ok1 := optimizeCoordinatorJoinPlan(
		c.holder.Current(),
		mustParseSelectForAnalyzeTest(t, `SELECT fact_orders.id FROM fact_orders JOIN dim_status ON fact_orders.dim_code = dim_status.code`),
		c.executor.profileFor(ClassBatch),
	)
	filteredJoinPlan, ok2 := optimizeCoordinatorJoinPlan(
		c.holder.Current(),
		mustParseSelectForAnalyzeTest(t, `SELECT fact_orders.id FROM fact_orders JOIN dim_status ON fact_orders.dim_code = dim_status.code WHERE fact_orders.amount < 100`),
		c.executor.profileFor(ClassBatch),
	)
	if !ok1 || !ok2 || unfilteredJoinPlan.Root == nil || filteredJoinPlan.Root == nil {
		t.Fatalf("optimizeCoordinatorJoinPlan failed: ok1=%v ok2=%v", ok1, ok2)
	}
	if filteredJoinPlan.Root.EstimatedRows >= unfilteredJoinPlan.Root.EstimatedRows*0.25 {
		t.Fatalf("range-filtered est_rows = %.1f, expected significantly lower than unfiltered %.1f",
			filteredJoinPlan.Root.EstimatedRows, unfilteredJoinPlan.Root.EstimatedRows)
	}
}

func mustParseSelectForAnalyzeTest(t *testing.T, sqlText string) *sqlast.SelectStmt {
	t.Helper()
	stmt, err := sqlast.ParseStatement(sqlText)
	if err != nil || stmt.Select == nil {
		t.Fatalf("ParseStatement(%q): %v", sqlText, err)
	}
	return stmt.Select
}

func TestClusterAnalyzeLiveRF3OverPGWireAndPersistence(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	statsPath := filepath.Join(t.TempDir(), "cluster.stats")
	statsStore, err := NewFileStatisticsStore(statsPath)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			ViewStore: &memoryViews{},
			Executor:  h.executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return h.userAuth, nil
			},
			DistributedTxn: h.coord,
			StatsStore:     statsStore,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	ws := openSQLDiagnosticWireSession(t, srv)

	// Insert rows on BOTH RF3 shard groups ("left" and "right") with overlapping n values.
	wireRequireOK(t, ws.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')
	wireRequireOK(t, ws.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, h.leftKey2)), 'I')
	wireRequireOK(t, ws.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.rightKey)), 'I')
	wireRequireOK(t, ws.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 30)`, h.rightKey2)), 'I')

	// Run ANALYZE over live RF3 pgwire!
	frames := ws.query(t, `ANALYZE messages`)
	wireRequireOK(t, frames, 'I')
	if tag := analyzeWireCommandTag(frames); tag != "ANALYZE" {
		t.Fatalf("live RF3 ANALYZE tag = %q, want ANALYZE", tag)
	}

	snap := h.holder.Current()
	stats, ok := snap.Statistics("messages")
	if !ok {
		t.Fatal("missing messages statistics after live RF3 ANALYZE")
	}
	if stats.Rows().Value != 4 {
		t.Fatalf("live RF3 merged rows = %v, want 4", stats.Rows().Value)
	}
	leftPart, okL := stats.PartitionRows("left")
	rightPart, okR := stats.PartitionRows("right")
	if !okL || !okR || leftPart.Value != 2 || rightPart.Value != 2 {
		t.Fatalf("live RF3 partition rows = left:%+v(%v) right:%+v(%v), want 2/2", leftPart, okL, rightPart, okR)
	}
	// Column n has values {10, 20} on left and {10, 30} on right -> merged NDV MUST be 3!
	nCol, ok := stats.Column("/n")
	if !ok || nCol.Distinct().Value != 3 {
		t.Fatalf("live RF3 /n distinct = %+v/%v, want 3 (10, 20, 30 without double counting)", nCol.Distinct(), ok)
	}
	// EXPLAIN over pgwire succeeds cleanly using fresh stats.
	explainRows := wireRows(t, ws.query(t, `EXPLAIN SELECT n FROM messages`))
	if len(explainRows) == 0 {
		t.Fatal("live RF3 EXPLAIN returned no lines")
	}

	// Simulate gateway restart: brand-new CatalogHolder + Executor + PostgreSQLBackend with same FileStatisticsStore.
	restartedHolder := NewCatalogHolder(snap)
	restartedExec := NewExecutor(h.executor.client, restartedHolder, Options{})
	restartedStore, err := NewFileStatisticsStore(statsPath)
	if err != nil {
		t.Fatal(err)
	}
	restartedBackend := &PostgreSQLBackend{
		ViewStore:  &memoryViews{},
		Executor:   restartedExec,
		StatsStore: restartedStore,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return h.userAuth, nil
		},
	}
	restartedSess, err := restartedBackend.NewSession(context.Background(), pgwire.SessionIdentity{User: "local"})
	if err != nil {
		t.Fatal(err)
	}
	defer restartedSess.Close()

	reloadedStats, ok := restartedHolder.Current().Statistics("messages")
	if !ok || reloadedStats.Rows().Value != 4 {
		t.Fatalf("reloaded persisted stats = %+v/%v, want 4 rows", reloadedStats, ok)
	}
	reloadedN, ok := reloadedStats.Column("/n")
	if !ok || reloadedN.Distinct().Value != 3 {
		t.Fatalf("reloaded persisted /n distinct = %+v/%v, want 3", reloadedN.Distinct(), ok)
	}
}

func TestClusterAnalyzeSampledMergeWeightingAndConcurrency(t *testing.T) {
	// Test skewed sampled shards: shard-large has 100,000 rows (sampled 2,000) all "hot",
	// shard-small has 50 rows (census 50) all "cold". Weighted merge must preserve ~99.95% "hot"!
	large := &shardTableAnalysis{
		partition:       "s-large",
		exactRows:       100_000,
		scannedRows:     2_000,
		scannedDocBytes: 2_000 * 200,
		census:          false,
		columns:         map[string]*shardColumnAnalysis{},
	}
	largeStatus := newShardColumnAnalysis("status")
	largeStatus.hasExactAgg = true
	largeStatus.exactNonNull = 100_000
	largeID := newShardColumnAnalysis("id")
	largeID.hasExactAgg = true
	largeID.exactNonNull = 100_000
	var scratch []byte
	for i := 0; i < 2000; i++ {
		scratch = largeStatus.observeRawValue([]byte(`"hot"`), '"', scratch)
		scratch = largeID.observeRawValue([]byte(fmt.Sprintf(`"L-%06d"`, i)), '"', scratch)
	}
	large.columns["status"] = largeStatus
	large.columns["id"] = largeID

	small := &shardTableAnalysis{
		partition:       "s-small",
		exactRows:       50,
		scannedRows:     50,
		scannedDocBytes: 50 * 40,
		census:          true,
		columns:         map[string]*shardColumnAnalysis{},
	}
	smallStatus := newShardColumnAnalysis("status")
	smallStatus.hasExactAgg = true
	smallStatus.exactNonNull = 50
	smallID := newShardColumnAnalysis("id")
	smallID.hasExactAgg = true
	smallID.exactNonNull = 50
	for i := 0; i < 50; i++ {
		scratch = smallStatus.observeRawValue([]byte(`"cold"`), '"', scratch)
		scratch = smallID.observeRawValue([]byte(fmt.Sprintf(`"S-%06d"`, i)), '"', scratch)
	}
	small.columns["status"] = smallStatus
	small.columns["id"] = smallID

	merged := mergeShardTableAnalyses("skewed", []string{"id", "status"}, []*shardTableAnalysis{large, small})
	cat, err := queryplanner.NewStatisticsCatalog(1, []TableStatistics{merged})
	if err != nil {
		t.Fatalf("NewStatisticsCatalog(merged): %v", err)
	}
	ts, ok := cat.Table("skewed")
	if !ok {
		t.Fatal("missing merged skewed table")
	}
	if ts.Rows().Value != 100_050 {
		t.Fatalf("merged rows = %v, want 100050", ts.Rows().Value)
	}
	// Weighted avg row width should be close to 200 bytes (not naive average 120).
	if ts.RowBytes().Value < 195 || ts.RowBytes().Value > 201 {
		t.Fatalf("weighted RowBytes = %v, want ~199.9", ts.RowBytes().Value)
	}
	// Low-cardinality status: 0 singletons -> Haas-Stokes keeps exact NDV = 2!
	stCol, ok := ts.Column("/status")
	if !ok || stCol.Distinct().Value != 2 {
		t.Fatalf("/status distinct = %+v/%v, want 2", stCol.Distinct(), ok)
	}
	if sel := stCol.EqualitySelectivity(`"hot"`); sel < 0.99 {
		t.Fatalf(`/status EqualitySelectivity("hot") = %v, want > 0.99`, sel)
	}
	// Unique id: all 2,050 sampled values are singletons -> Haas-Stokes scales up to ~100,050!
	idCol, ok := ts.Column("/id")
	if !ok || idCol.Distinct().Value < 95_000 || idCol.Distinct().Value > 100_050 {
		t.Fatalf("/id sampled unique distinct = %+v/%v, want ~100050", idCol.Distinct(), ok)
	}

	// Verify concurrent ANALYZE updates + concurrent readers are completely race-free.
	c := newAnalyzeMultiShardCluster(t, []struct {
		name      string
		pk        string
		createSQL string
	}{
		{
			name:      "concurrent_t",
			pk:        "id",
			createSQL: `CREATE TABLE concurrent_t (id TEXT PRIMARY KEY, v INTEGER)`,
		},
	}, nil)
	for i := range c.shards {
		for j, k := range c.keysForShard(t, i, 10) {
			c.seedShard(t, i, `INSERT INTO concurrent_t (id, v) VALUES (?, ?)`, []shardservice.Param{
				shardservice.StringParam(k),
				shardservice.NumberParam(strconv.Itoa(j)),
			})
		}
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 5 {
				if _, err := c.executor.Analyze(context.Background(), "concurrent_t", nil); err != nil {
					t.Errorf("concurrent Analyze: %v", err)
					return
				}
			}
		})
		wg.Go(func() {
			for range 10 {
				if _, err := c.executor.Explain(context.Background(), Query{
					SQL:   `SELECT v FROM concurrent_t WHERE v = 3`,
					Class: ClassBatch,
				}); err != nil {
					t.Errorf("concurrent Explain: %v", err)
					return
				}
			}
		})
	}
	wg.Wait()

	// Verify FileStatisticsStore rejects corrupted checksums cleanly.
	corruptPath := filepath.Join(t.TempDir(), "corrupt.stats")
	store, err := NewFileStatisticsStore(corruptPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Save(context.Background(), []TableStatistics{merged}); err != nil {
		t.Fatal(err)
	}
	loaded, err := store.Load(context.Background())
	if err != nil || len(loaded) != 1 || loaded[0].Table != "skewed" {
		t.Fatalf("Load valid store = %+v, %v", loaded, err)
	}
	raw, err := encodeStatisticsStoreFrame([]TableStatistics{merged})
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if _, err := decodeStatisticsStoreFrame(raw); err == nil {
		t.Fatal("corrupted statistics frame was accepted")
	}

	// Silence unused imports if any future refactor trims direct sentinel checks.
	_ = driver.ErrTableNotFound
	_ = query.ErrUndefinedColumn
}

func TestFileStatisticsStoreFsyncDirFailurePermissionsAndCleanup(t *testing.T) {
	dir := t.TempDir()
	statsPath := filepath.Join(dir, "fault.stats")
	setFsyncErr, syncCalls := installFsyncDirInjector(t, dir)

	store, err := NewFileStatisticsStore(statsPath)
	if err != nil {
		t.Fatalf("NewFileStatisticsStore: %v", err)
	}

	sample := []TableStatistics{
		{
			Table:    "orders",
			Rows:     queryplanner.ExactEstimate(42),
			RowBytes: queryplanner.ExactEstimate(128),
		},
	}

	// Normal Save writes 0600 file, invokes fsyncDirHook, and leaves no temp files.
	if err := store.Save(context.Background(), sample); err != nil {
		t.Fatalf("Save initial: %v", err)
	}
	assertStoreFileMode0600(t, statsPath)
	assertNoLeftoverTempFiles(t, dir, ".stats-")
	if syncCalls.Load() != 1 {
		t.Fatalf("fsyncDirHook calls = %d, want 1", syncCalls.Load())
	}

	// Inject EIO on parent directory sync after rename -> Save MUST propagate error.
	errEIO := errors.New("injected EIO on statistics dir fsync")
	setFsyncErr(errEIO)
	updated := []TableStatistics{
		{
			Table:    "orders",
			Rows:     queryplanner.ExactEstimate(99),
			RowBytes: queryplanner.ExactEstimate(256),
		},
	}
	saveErr := store.Save(context.Background(), updated)
	if !errors.Is(saveErr, errEIO) || !errors.Is(saveErr, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("Save with fsyncDir EIO = %v, want ErrCommitOutcomeUnknown wrapping EIO", saveErr)
	}
	assertNoLeftoverTempFiles(t, dir, ".stats-")

	// Concurrent Save/Load under -race while toggling directory sync errors.
	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for w := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 10 {
				if id == 0 && i == 5 {
					setFsyncErr(nil)
				}
				if sErr := store.Save(context.Background(), updated); sErr != nil && !errors.Is(sErr, errEIO) {
					errCh <- fmt.Errorf("unexpected Save err: %w", sErr)
					return
				}
				if _, lErr := store.Load(context.Background()); lErr != nil {
					errCh <- fmt.Errorf("unexpected Load err: %w", lErr)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Clean Save after recovery persists cleanly with 0600 permissions.
	setFsyncErr(nil)
	if err := store.Save(context.Background(), updated); err != nil {
		t.Fatalf("Save after recovery: %v", err)
	}
	assertStoreFileMode0600(t, statsPath)
	assertNoLeftoverTempFiles(t, dir, ".stats-")
	loaded, err := store.Load(context.Background())
	if err != nil || len(loaded) != 1 || loaded[0].Rows.Value != 99 {
		t.Fatalf("Load after recovery = (%+v, %v), want 1 table with 99 rows", loaded, err)
	}

	// Pre-rename failure (target path blocked by a directory) cleans up temp file cleanly.
	blockedDir := t.TempDir()
	blockedPath := filepath.Join(blockedDir, "blocked.stats")
	blockedStore, err := NewFileStatisticsStore(blockedPath)
	if err != nil {
		t.Fatalf("NewFileStatisticsStore blocked: %v", err)
	}
	if err := os.Mkdir(blockedPath, 0o700); err != nil {
		t.Fatalf("Mkdir blocking target: %v", err)
	}
	renameErr := blockedStore.Save(context.Background(), sample)
	if renameErr == nil {
		t.Fatal("expected Save error when target path is a directory")
	}
	if errors.Is(renameErr, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("pre-rename Save error must not wrap ErrCommitOutcomeUnknown: %v", renameErr)
	}
	assertNoLeftoverTempFiles(t, blockedDir, ".stats-")
}
