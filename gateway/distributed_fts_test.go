package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
)

type ftsTestDoc struct {
	id   string
	body string
	cat  string
}

type ftsTestCluster struct {
	dist    distribution.DistributionName
	version distribution.RoutingVersion
	shards  []e2eShard
	man     *distribution.Manifest
	mapper  *distribution.NativeMapper
	dialer  *e2eDialer
	client  *Client
	exec    *Executor
}

func newFTSTestCluster(tb testing.TB, nShards int, docs []ftsTestDoc, perShardDocs [][]ftsTestDoc) *ftsTestCluster {
	tb.Helper()
	const dist = distribution.DistributionName("fts_docs")
	const version = distribution.RoutingVersion(1)

	servers := make(map[string]*shardservice.Server, nShards)
	shards := make([]e2eShard, nShards)
	manShards := make([]distribution.Shard, nShards)

	step := 256 / nShards
	for i := 0; i < nShards; i++ {
		id := distribution.ShardID(fmt.Sprintf("s%d", i))
		ep := distribution.EndpointID(fmt.Sprintf("ep-%d", i))
		epoch := distribution.OwnershipEpoch(10 + i)
		allocGen := distribution.ShardAllocationGeneration(i + 1)

		var kr distribution.KeyRange
		start := byte(i * step)
		if i == nShards-1 {
			kr = e2eRange(start, true, 0x00)
		} else {
			kr = e2eRange(start, false, byte((i+1)*step))
		}

		ownership := shardservice.Ownership{
			Distribution:         dist,
			Shard:                id,
			AllocationGeneration: allocGen,
			Epoch:                epoch,
			RoutingVersion:       version,
		}
		db, err := sqldriver.InitializeShardStore(
			filepath.Join(tb.TempDir(), string(id)+".vdb"),
			sqldriver.ShardStoreBinding{
				Distribution:         ownership.Distribution,
				Shard:                ownership.Shard,
				AllocationGeneration: ownership.AllocationGeneration,
			},
		)
		if err != nil {
			tb.Fatalf("InitializeShardStore %s: %v", id, err)
		}
		tb.Cleanup(func() { _ = db.Close() })
		srv, err := shardservice.NewServer(db, ownership, shardservice.Options{})
		if err != nil {
			tb.Fatalf("NewServer %s: %v", id, err)
		}
		tb.Cleanup(func() { _ = srv.Close() })

		addr := "fts-shard-" + string(id)
		servers[addr] = srv
		shards[i] = e2eShard{
			id:                   id,
			allocationGeneration: allocGen,
			endpoint:             ep,
			epoch:                epoch,
			kr:                   kr,
			address:              addr,
			server:               srv,
		}
		manShards[i] = distribution.Shard{
			ID:                   id,
			AllocationGeneration: allocGen,
			Range:                kr,
			Leaders:              []distribution.EndpointID{ep},
			Epoch:                epoch,
		}
	}

	man, err := distribution.NewManifest(dist, version, manShards)
	if err != nil {
		tb.Fatalf("NewManifest: %v", err)
	}

	dialer := newE2EDialer(servers)
	client := NewClient(dialer.dial)
	seedClient := NewClient(plainDial(servers))
	mapper := distribution.NewNativeMapper(1)

	seedSQL := func(sh e2eShard, sqlText string, params []shardservice.Param) {
		tb.Helper()
		resp, err := seedClient.Do(context.Background(), sh.address, &shardservice.ShardRequest{
			SQL:                  sqlText,
			Params:               params,
			Distribution:         dist,
			Shard:                sh.id,
			AllocationGeneration: sh.allocationGeneration,
			RoutingVersion:       version,
			OwnershipEpoch:       sh.epoch,
			ReadPolicy:           shardservice.ReadStrong,
			ExecutionMode:        shardservice.ExecutionReadWrite,
			Deadline:             5 * time.Second,
			MaxRows:              10000,
			MaxResultBytes:       16 << 20,
		})
		if err != nil {
			tb.Fatalf("seed %s (%q): %v", sh.id, sqlText, err)
		}
		if resp.Kind == shardservice.ResponseError {
			tb.Fatalf("seed %s (%q) error: %s", sh.id, sqlText, resp.ErrorMessage)
		}
	}

	for _, sh := range shards {
		seedSQL(sh, `CREATE TABLE docs (id STRING PRIMARY KEY, body STRING NOT NULL, cat STRING NOT NULL)`, nil)
		seedSQL(sh, `CREATE INDEX docs_body_tin ON docs (body) USING tin`, nil)
	}

	if perShardDocs != nil {
		for s, sdocs := range perShardDocs {
			for _, d := range sdocs {
				seedSQL(shards[s], `INSERT INTO docs (id, body, cat) VALUES (?, ?, ?)`, []shardservice.Param{
					shardservice.StringParam(d.id),
					shardservice.StringParam(d.body),
					shardservice.StringParam(d.cat),
				})
			}
		}
	} else {
		shardByID := make(map[distribution.ShardID]e2eShard, nShards)
		for _, sh := range shards {
			shardByID[sh.id] = sh
		}
		for _, d := range docs {
			pt, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(d.id)})
			if err != nil {
				tb.Fatalf("PointFor %q: %v", d.id, err)
			}
			target, ok := man.ResolvePointTarget(pt)
			if !ok {
				tb.Fatalf("ResolvePointTarget %q failed", d.id)
			}
			sh := shardByID[target.Shard]
			seedSQL(sh, `INSERT INTO docs (id, body, cat) VALUES (?, ?, ?)`, []shardservice.Param{
				shardservice.StringParam(d.id),
				shardservice.StringParam(d.body),
				shardservice.StringParam(d.cat),
			})
		}
	}

	endpoints := make(map[distribution.EndpointID]string, nShards)
	for _, sh := range shards {
		endpoints[sh.endpoint] = sh.address
	}
	config := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: dist, Arity: 1, MapperVersion: 1}},
		Placements:    []distribution.TablePlacement{{Table: "docs", Distribution: dist, Columns: []string{"/id"}}},
		Manifests:     []*distribution.Manifest{man},
	}
	snap, err := NewSnapshot(config, endpoints, 1)
	if err != nil {
		tb.Fatalf("NewSnapshot: %v", err)
	}
	holder := NewCatalogHolder(snap)

	prof := DefaultProfiles()[ClassInteractive]
	prof.Policy = distribution.NewRoutePolicy(distribution.AdmissionAllowScatter, distribution.RouteLimits{})
	prof.MaxConcurrency = max(4, nShards)
	prof.PerShardRows = 10000
	prof.MaxAggregateRows = 100000
	prof.PerShardBytes = 16 << 20
	prof.MaxAggregateBytes = 64 << 20
	prof.PerShardDeadline = 5 * time.Second
	prof.GlobalDeadline = 10 * time.Second

	exec := NewExecutor(client, holder, Options{
		Profiles: map[OperationClass]Profile{
			ClassInteractive: prof,
		},
	})
	return &ftsTestCluster{
		dist:    dist,
		version: version,
		shards:  shards,
		man:     man,
		mapper:  mapper,
		dialer:  dialer,
		client:  client,
		exec:    exec,
	}
}

func makeFTSCorpus() []ftsTestDoc {
	return []ftsTestDoc{
		{id: "d01", cat: "physics", body: "quantum lattice dynamics and quantum entanglement in optical crystals"},
		{id: "d02", cat: "physics", body: "quantum computing uses qubits and quantum gates for fast simulation"},
		{id: "d03", cat: "optics", body: "photonics waveguides and laser cavities enable integrated silicon photonics"},
		{id: "d04", cat: "physics", body: "superconducting lattice resonators couple to quantum spin ensembles"},
		{id: "d05", cat: "physics", body: "quantum lattice models describe strongly correlated fermions"},
		{id: "d06", cat: "optics", body: "quantum photonics combines single photon sources with waveguide interferometers"},
		{id: "d07", cat: "systems", body: "distributed consensus protocols replicate state machines across shards"},
		{id: "d08", cat: "systems", body: "full text inverted index compression with block max wand top k pruning"},
		{id: "d09", cat: "physics", body: "lattice gauge theory on a discrete spacetime lattice simulates quarks"},
		{id: "d10", cat: "optics", body: "nonlinear photonics crystals generate entangled photon pairs"},
		{id: "d11", cat: "physics", body: "quantum lattice quantum lattice quantum lattice repeated phrase boost"},
		{id: "d12", cat: "systems", body: "sharded storage engines scatter gather queries with global bm25 scoring"},
		{id: "d13", cat: "physics", body: "cold atoms trapped in an optical lattice form a quantum simulator"},
		{id: "d14", cat: "optics", body: "integrated photonics chips route light through microscopic silicon rings"},
		{id: "d15", cat: "physics", body: "topological quantum error correction protects logical qubits on a lattice"},
		{id: "d16", cat: "systems", body: "zero allocation network codecs minimize garbage collector pause latency"},
		{id: "d17", cat: "physics", body: "quantum mechanics explains wave particle duality and tunneling"},
		{id: "d18", cat: "optics", body: "photonics sensors measure tiny refractive index shifts in real time"},
		{id: "d19", cat: "physics", body: "quantum lattice vibrations called phonons scatter conduction electrons"},
		{id: "d20", cat: "systems", body: "deterministic tie breaking ensures reproducible distributed search rankings"},
		{id: "d21", cat: "physics", body: "short quantum"},
		{id: "d22", cat: "physics", body: "quantum"},
		{id: "d23", cat: "optics", body: "photonics"},
		{id: "d24", cat: "physics", body: "a very long document about many unrelated topics in classical mechanics thermodynamics fluid dynamics electromagnetism and finally one mention of quantum at the very end"},
	}
}

func decodeJSONStringCell(t *testing.T, cell shardservice.Cell) string {
	t.Helper()
	if cell.Null {
		return "<NULL>"
	}
	v, err := vibejson.Parse(cell.Bytes)
	if err != nil {
		t.Fatalf("parse JSON string cell %q: %v", string(cell.Bytes), err)
	}
	s, ok := v.Text()
	if !ok {
		t.Fatalf("expected string cell, got %q", string(cell.Bytes))
	}
	return s
}

func decodeFloatCell(t *testing.T, cell shardservice.Cell) float64 {
	t.Helper()
	if cell.Null {
		t.Fatalf("unexpected NULL score cell")
	}
	f, err := strconv.ParseFloat(string(cell.Bytes), 64)
	if err != nil {
		t.Fatalf("parse score float %q: %v", string(cell.Bytes), err)
	}
	return f
}

func assertFTSParity(t *testing.T, name string, want, got *Result, scoreCol int) {
	t.Helper()
	if len(got.Columns) != len(want.Columns) {
		t.Fatalf("%s: column count got=%d want=%d (got=%+v want=%+v)", name, len(got.Columns), len(want.Columns), got.Columns, want.Columns)
	}
	for i := range want.Columns {
		if got.Columns[i].Name != want.Columns[i].Name {
			t.Fatalf("%s: col[%d] name got=%q want=%q", name, i, got.Columns[i].Name, want.Columns[i].Name)
		}
	}
	if got.Rows.Len() != want.Rows.Len() {
		t.Fatalf("%s: row count got=%d want=%d", name, got.Rows.Len(), want.Rows.Len())
	}
	for i := range want.Rows.Len() {
		if scoreCol >= 0 {
			ws := decodeFloatCell(t, shardtest.JSONRow(&want.Rows, i)[scoreCol])
			gs := decodeFloatCell(t, shardtest.JSONRow(&got.Rows, i)[scoreCol])
			if math.Abs(ws-gs) > 1e-12 {
				t.Fatalf("%s: row %d score mismatch: got=%.15g want=%.15g (gotRow=%+v wantRow=%+v)",
					name, i, gs, ws, shardtest.JSONRow(&got.Rows, i), shardtest.JSONRow(&want.Rows, i))
			}
		}
		for c := range shardtest.JSONRow(&want.Rows, i) {
			if c == scoreCol {
				continue
			}
			if string(shardtest.JSONRow(&got.Rows, i)[c].Bytes) != string(shardtest.JSONRow(&want.Rows, i)[c].Bytes) || shardtest.JSONRow(&got.Rows, i)[c].Null != shardtest.JSONRow(&want.Rows, i)[c].Null {
				t.Fatalf("%s: row %d col %d mismatch: got=%q want=%q",
					name, i, c, string(shardtest.JSONRow(&got.Rows, i)[c].Bytes), string(shardtest.JSONRow(&want.Rows, i)[c].Bytes))
			}
		}
	}
}

func TestGatewayDistributedFTSExactParity(t *testing.T) {
	corpus := makeFTSCorpus()
	oracle := newFTSTestCluster(t, 1, corpus, nil)

	queries := []struct {
		name     string
		sql      string
		params   []shardservice.Param
		scoreCol int
	}{
		{
			name:     "OpTerm",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
		{
			name:     "OpTermPureOrder",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC LIMIT 5`,
			scoreCol: 1,
		},
		{
			name:     "OpAnd",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum AND lattice' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
		{
			name:     "OpOr",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum OR photonics' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
		{
			name:     "OpPhrase",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> '"quantum lattice"' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
		{
			name:     "ParamQuery",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> ? ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			params:   []shardservice.Param{shardservice.StringParam("quantum AND lattice")},
			scoreCol: 1,
		},
		{
			name:     "ExtraWherePredicate",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' AND cat = 'optics' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
		{
			name:     "ScoreAlias",
			sql:      `SELECT id, SCORE() AS rel FROM docs WHERE body ==> 'quantum' ORDER BY rel DESC, id ASC LIMIT 5`,
			scoreCol: 1,
		},
		{
			name:     "ScoreOnlyInOrderBy",
			sql:      `SELECT id FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC, id ASC LIMIT 5`,
			scoreCol: -1,
		},
		{
			name:     "ProjectedBodyNoStrip",
			sql:      `SELECT id, body, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC, id ASC LIMIT 5`,
			scoreCol: 2,
		},
		{
			name:     "LimitAndOffset",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum OR lattice' ORDER BY SCORE() DESC, id ASC LIMIT 5 OFFSET 3`,
			scoreCol: 1,
		},
		{
			name:     "LimitZero",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC LIMIT 0`,
			scoreCol: 1,
		},
		{
			name:     "ZeroMatches",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'nonexistenttermxyz' ORDER BY SCORE() DESC LIMIT 10`,
			scoreCol: 1,
		},
	}

	for _, nShards := range []int{2, 4, 8} {
		t.Run(fmt.Sprintf("%d_shards", nShards), func(t *testing.T) {
			cluster := newFTSTestCluster(t, nShards, corpus, nil)
			ctx := context.Background()

			for _, tc := range queries {
				t.Run(tc.name, func(t *testing.T) {
					q := Query{SQL: tc.sql, Params: tc.params}
					want, err := oracle.exec.Query(ctx, q)
					if err != nil {
						t.Fatalf("oracle query failed: %v", err)
					}
					got, err := cluster.exec.Query(ctx, q)
					if err != nil {
						t.Fatalf("distributed query (%d shards) failed: %v", nShards, err)
					}
					if got.ShardsFanned != nShards {
						t.Fatalf("ShardsFanned got=%d want=%d", got.ShardsFanned, nShards)
					}
					assertFTSParity(t, tc.name, want, got, tc.scoreCol)
				})
			}
		})
	}
}

func TestGatewayDistributedFTSSkewedAndEmptyShards(t *testing.T) {
	// Construct a heavily skewed 4-shard distribution where shard-local IDF
	// would invert the ranking between "rare" and "common":
	//   - Shard 0: completely empty (0 documents)
	//   - Shard 1: 2 documents, both containing "rare" (local df=2, N=2 -> tiny local IDF)
	//              plus target doc "skew-rare" ("rare signal")
	//   - Shard 2: 1 document "skew-common" ("common signal") (local df=1, N=1)
	//   - Shard 3: 30 documents all containing "common" (global df("common")=31 vs global df("rare")=3!)
	// Under global BM25, "rare" has much higher IDF than "common", so "skew-rare"
	// MUST outrank "skew-common" with exact monolithic BM25 scores!
	var perShard [4][]ftsTestDoc
	perShard[0] = nil // empty shard!
	perShard[1] = []ftsTestDoc{
		{id: "skew-rare", cat: "t", body: "rare signal"},
		{id: "s1-fill-1", cat: "t", body: "rare filler document alpha"},
		{id: "s1-fill-2", cat: "t", body: "rare filler document beta"},
	}
	perShard[2] = []ftsTestDoc{
		{id: "skew-common", cat: "t", body: "common signal"},
	}
	for i := 0; i < 30; i++ {
		perShard[3] = append(perShard[3], ftsTestDoc{
			id:   fmt.Sprintf("s3-fill-%02d", i),
			cat:  "t",
			body: fmt.Sprintf("common filler document number %d with extra length words to shift average document length", i),
		})
	}

	var allDocs []ftsTestDoc
	for _, s := range perShard {
		allDocs = append(allDocs, s...)
	}

	oracle := newFTSTestCluster(t, 1, allDocs, nil)
	cluster := newFTSTestCluster(t, 4, nil, perShard[:])

	ctx := context.Background()
	q := Query{
		SQL: `SELECT id, SCORE() FROM docs WHERE body ==> 'rare OR common' ORDER BY SCORE() DESC, id ASC LIMIT 5`,
	}
	want, err := oracle.exec.Query(ctx, q)
	if err != nil {
		t.Fatalf("oracle query: %v", err)
	}
	got, err := cluster.exec.Query(ctx, q)
	if err != nil {
		t.Fatalf("distributed skewed query: %v", err)
	}
	assertFTSParity(t, "SkewedAndEmptyShards", want, got, 1)

	if got.Rows.Len() < 2 {
		t.Fatalf("expected at least 2 rows, got %d", got.Rows.Len())
	}
	topID := decodeJSONStringCell(t, shardtest.JSONRow(&got.Rows, 0)[0])
	if topID != "skew-rare" {
		t.Fatalf("expected skew-rare to rank #1 under global BM25, got %q", topID)
	}
}

func TestGatewayDistributedFTSErrorFailClosedAndBounds(t *testing.T) {
	corpus := makeFTSCorpus()

	t.Run("FailClosedOnShardError", func(t *testing.T) {
		cluster := newFTSTestCluster(t, 4, corpus, nil)
		// Blackhole shard 2 so Phase 1 fails; must fail closed, never return partial rows.
		cluster.dialer.blackhole(cluster.shards[2].address)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		res, err := cluster.exec.Query(ctx, Query{
			SQL: `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC LIMIT 10`,
		})
		if err == nil {
			t.Fatalf("expected error on blackholed shard, got %d rows", res.Rows.Len())
		}
	})

	t.Run("ContextCanceled", func(t *testing.T) {
		cluster := newFTSTestCluster(t, 4, corpus, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := cluster.exec.Query(ctx, Query{
			SQL: `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC LIMIT 10`,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("RowLimitEnforced", func(t *testing.T) {
		cluster := newFTSTestCluster(t, 4, corpus, nil)
		prof := cluster.exec.profileFor(ClassInteractive)
		prof.MaxAggregateRows = 2
		res, err := cluster.exec.queryWithProfile(context.Background(), Query{
			SQL: `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC`,
		}, prof)
		if !errors.Is(err, ErrResultLimit) {
			t.Fatalf("expected ErrResultLimit, got res=%+v err=%v", res, err)
		}
	})

	t.Run("ByteLimitEnforced", func(t *testing.T) {
		cluster := newFTSTestCluster(t, 4, corpus, nil)
		prof := cluster.exec.profileFor(ClassInteractive)
		prof.PerShardBytes = 64
		res, err := cluster.exec.queryWithProfile(context.Background(), Query{
			SQL: `SELECT id, body, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC`,
		}, prof)
		var se *ShardError
		if !errors.Is(err, ErrResultLimit) && (!errors.As(err, &se) || se.Kind != shardservice.ErrorResourceLimit) {
			t.Fatalf("expected resource/result limit error, got res=%+v err=%v", res, err)
		}
	})
}

func TestGatewayDistributedFTSEdgeCases(t *testing.T) {
	corpus := makeFTSCorpus()
	oracle := newFTSTestCluster(t, 1, corpus, nil)
	cluster := newFTSTestCluster(t, 4, corpus, nil)
	ctx := context.Background()

	cases := []struct {
		name     string
		sql      string
		params   []shardservice.Param
		scoreCol int
	}{
		{
			name:     "SelectStarWithScoreOnly",
			sql:      `SELECT *, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC LIMIT 5`,
			scoreCol: 1,
		},
		{
			name:     "FetchFirstWithOrderBy",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC, id ASC FETCH FIRST 3 ROWS ONLY`,
			scoreCol: 1,
		},
		{
			name:     "TableAlias",
			sql:      `SELECT d.id, SCORE() FROM docs AS d WHERE d.body ==> 'quantum' ORDER BY SCORE() DESC, d.id ASC LIMIT 5`,
			scoreCol: 1,
		},
		{
			name:     "OrderByScoreAsc",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() ASC, id ASC LIMIT 5`,
			scoreCol: 1,
		},
		{
			name:     "OrderByIdThenScoreDesc",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY id ASC, SCORE() DESC LIMIT 5`,
			scoreCol: 1,
		},
		{
			name:     "OffsetWithoutLimit",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY SCORE() DESC, id ASC OFFSET 3`,
			scoreCol: 1,
		},
		{
			name:     "ParamLimitOffset",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> ? ORDER BY SCORE() DESC, id ASC LIMIT ? OFFSET ?`,
			params:   []shardservice.Param{shardservice.StringParam("quantum"), shardservice.NumberParam("4"), shardservice.NumberParam("2")},
			scoreCol: 1,
		},
		{
			name:     "PhraseWithSlop",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> '"quantum entanglement"~2' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
		{
			name:     "OpAndNot",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum AND NOT lattice' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
		{
			name:     "BoostedOr",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum^2 OR photonics' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
		{
			name:     "BoostedAnd",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum^2 AND lattice' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
		{
			name:     "NestedBool",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> '(quantum OR photonics) AND lattice' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
		{
			name:     "DisjunctiveWhereWithMatch",
			sql:      `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum' OR cat = 'systems' ORDER BY SCORE() DESC, id ASC LIMIT 10`,
			scoreCol: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := Query{SQL: tc.sql, Params: tc.params}
			want, err := oracle.exec.Query(ctx, q)
			if err != nil {
				t.Fatalf("oracle failed: %v", err)
			}
			got, err := cluster.exec.Query(ctx, q)
			if err != nil {
				t.Fatalf("distributed failed: %v", err)
			}
			assertFTSParity(t, tc.name, want, got, tc.scoreCol)
		})
	}

	t.Run("DistinctOnDeclinedByPlanner", func(t *testing.T) {
		snap := cluster.exec.catalog.Current()
		pp, err := snap.Prepare(ctx, `SELECT DISTINCT ON (cat) id, cat, SCORE() FROM docs WHERE body ==> 'quantum' ORDER BY cat, SCORE() DESC`)
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		if pp.fts != nil {
			t.Fatalf("expected planDistributedFTS to decline DISTINCT ON, got %+v", pp.fts)
		}
	})

	t.Run("RewriteHandlesFetchAndQuotedPath", func(t *testing.T) {
		snap := cluster.exec.catalog.Current()
		for _, sqlText := range []string{
			`SELECT id, meta."from", SCORE() FROM docs WHERE body ==> 'quantum' AND meta."limit" = 1 FETCH FIRST 3 ROWS ONLY`,
			`SELECT id, SCORE() FROM docs WHERE meta."full-text" ==> 'quantum' ORDER BY SCORE() DESC LIMIT 5`,
		} {
			pp, err := snap.Prepare(ctx, sqlText)
			if err != nil {
				t.Fatalf("Prepare(%q): %v", sqlText, err)
			}
			if pp.fts == nil {
				t.Fatalf("expected planDistributedFTS to admit %q", sqlText)
			}
			if strings.Contains(strings.ToUpper(pp.fts.shardSQL), "FETCH") ||
				strings.Contains(strings.ToUpper(pp.fts.shardSQL), "ORDER BY") {
				t.Fatalf("shardSQL leaked tail clause: %q", pp.fts.shardSQL)
			}
		}
	})
}

func TestGatewayDistributedFTSMergeZeroAlloc(t *testing.T) {
	// Verify that warm coordinator Top-K merging via tin.DistributedTopKMerger
	// + ftsMergeScratch performs 0 allocations inside the merger core.
	const nShards = 8
	const perShard = 16
	results := make([]*shardservice.ShardResponse, nShards)
	for s := 0; s < nShards; s++ {
		rows := make([][]shardservice.Cell, perShard)
		for r := 0; r < perShard; r++ {
			sc := float64(100-r*3) - float64(s)*0.1
			rows[r] = []shardservice.Cell{
				{Bytes: []byte(fmt.Sprintf(`"s%d-r%d"`, s, r))},
				{Bytes: strconv.AppendFloat(nil, sc, 'f', -1, 64)},
			}
		}
		results[s] = shardservice.RowsResponse(
			[]shardservice.Column{{Name: "id", TypeOID: 114}, {Name: "score", TypeOID: 114}},
			rowsOfJSON(rows),
		)
	}

	scratch := getFTSMergeScratch(nShards)
	defer putFTSMergeScratch(scratch)

	// Warm up buffers.
	_, err := mergeFTSTopK(scratch, results, 1, 0, 10, true)
	if err != nil {
		t.Fatalf("warmup mergeFTSTopK: %v", err)
	}

	// Verify the tin.DistributedTopKMerger.Merge step itself allocates 0.
	allocs := testing.AllocsPerRun(200, func() {
		scratch.hits = scratch.merger.Merge(scratch.shardResults, 10, scratch.hits[:0])
	})
	if allocs != 0 {
		t.Fatalf("warm DistributedTopKMerger.Merge allocated %.1f allocs/op, want 0", allocs)
	}

	// Verify ShardStats + GlobalStats merge allocates 0 when warm.
	var ss [nShards]tin.ShardStats
	for i := range ss {
		ss[i] = tin.ShardStats{
			ShardID:     uint32(i),
			DocCount:    100,
			TotalDocLen: 1200,
			TermDFs:     []tin.TermDF{{Term: 1, DF: 10}, {Term: 2, DF: 5}},
		}
	}
	tin.MergeGlobalStats(ss[:], &scratch.gs)
	scratch.gsBuf = scratch.gs.AppendEncode(scratch.gsBuf[:0])
	statsAllocs := testing.AllocsPerRun(200, func() {
		tin.MergeGlobalStats(ss[:], &scratch.gs)
		scratch.gsBuf = scratch.gs.AppendEncode(scratch.gsBuf[:0])
	})
	if statsAllocs != 0 {
		t.Fatalf("warm MergeGlobalStats+AppendEncode allocated %.1f allocs/op, want 0", statsAllocs)
	}
}

func BenchmarkGatewayDistributedFTS(b *testing.B) {
	// Build a 4-shard cluster with 400 documents across shards.
	docs := make([]ftsTestDoc, 0, 400)
	base := makeFTSCorpus()
	for i := 0; i < 400; i++ {
		src := base[i%len(base)]
		docs = append(docs, ftsTestDoc{
			id:   fmt.Sprintf("doc-%04d", i),
			cat:  src.cat,
			body: src.body + " " + strings.Repeat("token ", (i%5)+1),
		})
	}
	cluster := newFTSTestCluster(b, 4, docs, nil)
	ctx := context.Background()
	q := Query{
		SQL: `SELECT id, SCORE() FROM docs WHERE body ==> 'quantum AND lattice' ORDER BY SCORE() DESC LIMIT 10`,
	}

	// Warm caches and connections.
	if _, err := cluster.exec.Query(ctx, q); err != nil {
		b.Fatalf("warmup query failed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cluster.exec.Query(ctx, q)
		if err != nil {
			b.Fatalf("query failed: %v", err)
		}
		if res.Rows.Len() != 10 {
			b.Fatalf("got %d rows, want 10", res.Rows.Len())
		}
	}
}

var _ net.Conn

func TestSearchDistributedBP128TopKParityAndZeroAllocs(t *testing.T) {
	vocab := []string{
		"quantum", "lattice", "storage", "columnar", "durable", "raft",
		"consensus", "vector", "search", "posting", "bitmap", "index",
	}
	const numShards = 3
	const totalDocs = 300
	type docIDRef struct {
		shard uint32
		docID uint32
	}
	singleBuilder := pgfts.NewBP128Builder(pgfts.ConfigEnglish)
	shardBuilders := make([]*pgfts.BP128Builder, numShards)
	for s := range numShards {
		shardBuilders[s] = pgfts.NewBP128Builder(pgfts.ConfigEnglish)
	}
	globalToShard := make([]docIDRef, totalDocs)
	shardToGlobal := make([][]uint32, numShards)
	for i := range totalDocs {
		w1 := vocab[(i*3)%len(vocab)]
		w2 := vocab[(i*5+1)%len(vocab)]
		w3 := vocab[(i*7+2)%len(vocab)]
		extra := ""
		if i%9 == 0 {
			extra = " quantum quantum lattice"
		}
		if i%13 == 0 {
			extra += " raft consensus"
		}
		body := fmt.Sprintf("%s %s %s doc %d%s", w1, w2, w3, i, extra)
		gID := singleBuilder.AddDocBytes([]byte(body))
		s := i % numShards
		sID := shardBuilders[s].AddDocBytes([]byte(body))
		globalToShard[gID] = docIDRef{shard: uint32(s), docID: sID}
		shardToGlobal[s] = append(shardToGlobal[s], gID)
	}
	single := singleBuilder.Build()
	shards := make([]*pgfts.BP128Index, numShards)
	for s := range numShards {
		shards[s] = shardBuilders[s].Build()
	}

	var singleSc pgfts.BP128Scratch
	sc := acquireBP128MergeScratch(numShards)
	defer releaseBP128MergeScratch(sc)
	dst := make([]tin.ShardHit, 0, 15)

	for _, expr := range []string{
		"quantum | lattice",
		"quantum & lattice",
		"quantum & !raft",
		"(storage | columnar) & !bitmap",
	} {
		var q pgfts.TSQuery
		if err := pgfts.ToTSQueryInto(&q, pgfts.ConfigEnglish, expr); err != nil {
			t.Fatal(err)
		}
		for _, win := range []struct{ off, lim int }{{0, 10}, {3, 7}} {
			got, handled, err := SearchDistributedBP128TopKInto(shards, &q, win.off, win.lim, dst[:0], sc)
			if err != nil || !handled {
				t.Fatalf("query %q [%d:%d]: handled=%v err=%v", expr, win.off, win.lim, handled, err)
			}
			wantAll, _, err := single.SearchBM25ExactInto(&q, win.off+win.lim, nil, &singleSc)
			if err != nil {
				t.Fatal(err)
			}
			if win.off >= len(wantAll) {
				wantAll = nil
			} else {
				wantAll = wantAll[win.off:]
				if len(wantAll) > win.lim {
					wantAll = wantAll[:win.lim]
				}
			}
			if len(got) != len(wantAll) {
				t.Fatalf("query %q [%d:%d] len=%d want %d", expr, win.off, win.lim, len(got), len(wantAll))
			}
			for i := range wantAll {
				gotGlobal := shardToGlobal[got[i].ShardID][got[i].Doc]
				if gotGlobal != wantAll[i].DocID || math.Abs(got[i].Score-float64(wantAll[i].Score)) > 1e-4 {
					t.Fatalf("query %q [%d:%d] rank %d: got (g=%d sc=%.6f) want (g=%d sc=%.6f)",
						expr, win.off, win.lim, i, gotGlobal, got[i].Score, wantAll[i].DocID, wantAll[i].Score)
				}
			}
		}
	}

	// Nil shard or phrase query fails closed (handled=false).
	var qOk, qPhrase pgfts.TSQuery
	_ = pgfts.ToTSQueryInto(&qOk, pgfts.ConfigEnglish, "quantum & lattice")
	_ = pgfts.ToTSQueryInto(&qPhrase, pgfts.ConfigEnglish, "quantum <-> lattice")
	badShards := []*pgfts.BP128Index{shards[0], nil, shards[2]}
	if _, handled, err := SearchDistributedBP128TopKInto(badShards, &qOk, 0, 10, dst[:0], sc); err != nil || handled {
		t.Fatalf("expected fallback on nil shard, got handled=%v err=%v", handled, err)
	}
	if _, handled, err := SearchDistributedBP128TopKInto(shards, &qPhrase, 0, 10, dst[:0], sc); err != nil || handled {
		t.Fatalf("expected fallback on phrase query, got handled=%v err=%v", handled, err)
	}

	// Warm zero-alloc gate.
	dst = make([]tin.ShardHit, 0, 10)
	run := func() {
		var ok bool
		var err error
		dst, ok, err = SearchDistributedBP128TopKInto(shards, &qOk, 0, 10, dst, sc)
		if err != nil || !ok {
			t.Fatalf("warm distributed BP128 failed: ok=%v err=%v", ok, err)
		}
	}
	for range 4 {
		run()
	}
	if allocs := testing.AllocsPerRun(50, run); allocs != 0 {
		t.Fatalf("SearchDistributedBP128TopKInto warm allocs=%v, want 0", allocs)
	}
}

func BenchmarkSearchDistributedBP128TopK(b *testing.B) {
	vocab := []string{
		"quantum", "lattice", "storage", "columnar", "durable", "raft",
		"consensus", "vector", "search", "posting", "bitmap", "index",
	}
	const numShards = 4
	const totalDocs = 2000
	shardBuilders := make([]*pgfts.BP128Builder, numShards)
	for s := range numShards {
		shardBuilders[s] = pgfts.NewBP128Builder(pgfts.ConfigEnglish)
	}
	for i := range totalDocs {
		body := fmt.Sprintf("%s %s %s doc %d", vocab[(i*3)%len(vocab)], vocab[(i*5+1)%len(vocab)], vocab[(i*7+2)%len(vocab)], i)
		if i%11 == 0 {
			body += " quantum quantum lattice"
		}
		shardBuilders[i%numShards].AddDocBytes([]byte(body))
	}
	shards := make([]*pgfts.BP128Index, numShards)
	for s := range numShards {
		shards[s] = shardBuilders[s].Build()
	}
	var q pgfts.TSQuery
	_ = pgfts.ToTSQueryInto(&q, pgfts.ConfigEnglish, "quantum & lattice")
	sc := acquireBP128MergeScratch(numShards)
	defer releaseBP128MergeScratch(sc)
	dst := make([]tin.ShardHit, 0, 10)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var ok bool
		var err error
		dst, ok, err = SearchDistributedBP128TopKInto(shards, &q, 0, 10, dst, sc)
		if err != nil || !ok {
			b.Fatalf("ok=%v err=%v", ok, err)
		}
	}
}

func TestSearchDistributedBP128BMWParityAndZeroAllocs(t *testing.T) {
	vocab := []string{
		"quantum", "lattice", "storage", "columnar", "durable", "raft",
		"consensus", "vector", "search", "posting", "bitmap", "index",
	}
	const numShards = 4
	const totalDocs = 1024
	shardBuilders := make([]*pgfts.BP128Builder, numShards)
	for s := range numShards {
		shardBuilders[s] = pgfts.NewBP128Builder(pgfts.ConfigEnglish)
	}
	for i := range totalDocs {
		body := fmt.Sprintf("%s %s %s doc %d", vocab[(i*3)%len(vocab)], vocab[(i*5+1)%len(vocab)], vocab[(i*7+2)%len(vocab)], i)
		if i%17 == 0 {
			body += " quantum quantum lattice"
		}
		shardBuilders[i%numShards].AddDocBytes([]byte(body))
	}
	rawShards := make([]*pgfts.BP128Index, numShards)
	bmwShards := make([]*pgfts.BP128BMWIndex, numShards)
	for s := range numShards {
		rawShards[s] = shardBuilders[s].Build()
		bmwShards[s] = pgfts.BuildBP128BMW(rawShards[s])
	}
	sc := acquireBP128MergeScratch(numShards)
	defer releaseBP128MergeScratch(sc)
	var dstBMW, dstRaw []tin.ShardHit

	// 1. Multi-shard bit-exact parity vs SearchDistributedBP128TopKInto.
	for _, expr := range []string{"quantum", "quantum | lattice", "quantum & lattice"} {
		var q pgfts.TSQuery
		_ = pgfts.ToTSQueryInto(&q, pgfts.ConfigEnglish, expr)
		for _, win := range []struct{ off, lim int }{{0, 10}, {3, 5}, {0, 0}, {5000, 10}} {
			var okB, okR bool
			var errB, errR error
			dstBMW, okB, errB = SearchDistributedBP128BMWTopKInto(bmwShards, &q, win.off, win.lim, dstBMW[:0], sc)
			dstRaw, okR, errR = SearchDistributedBP128TopKInto(rawShards, &q, win.off, win.lim, dstRaw[:0], sc)
			if errB != nil || errR != nil || okB != okR || len(dstBMW) != len(dstRaw) {
				t.Fatalf("multi-shard %q [%d:%d]: bmw=(%d,%v,%v) raw=(%d,%v,%v)",
					expr, win.off, win.lim, len(dstBMW), okB, errB, len(dstRaw), okR, errR)
			}
			for i := range dstRaw {
				if dstBMW[i].ShardID != dstRaw[i].ShardID || dstBMW[i].Doc != dstRaw[i].Doc ||
					math.Float64bits(dstBMW[i].Score) != math.Float64bits(dstRaw[i].Score) {
					t.Fatalf("multi-shard %q [%d:%d] rank %d: got %+v want %+v",
						expr, win.off, win.lim, i, dstBMW[i], dstRaw[i])
				}
			}
		}
	}

	// 2. Single-shard BMW fast path bit-exact parity + block skipping + 0 allocs warm.
	oneRaw := []*pgfts.BP128Index{rawShards[0]}
	oneBMW := []*pgfts.BP128BMWIndex{bmwShards[0]}
	var qSingle pgfts.TSQuery
	_ = pgfts.ToTSQueryInto(&qSingle, pgfts.ConfigEnglish, "quantum | lattice")
	sc.bmwScratch.RecordStats = true
	var okB, okR bool
	var errB, errR error
	dstBMW, okB, errB = SearchDistributedBP128BMWTopKInto(oneBMW, &qSingle, 0, 10, dstBMW[:0], sc)
	dstRaw, okR, errR = SearchDistributedBP128TopKInto(oneRaw, &qSingle, 0, 10, dstRaw[:0], sc)
	if errB != nil || errR != nil || !okB || !okR || len(dstBMW) != len(dstRaw) {
		t.Fatalf("single-shard mismatch: bmw=(%d,%v,%v) raw=(%d,%v,%v)",
			len(dstBMW), okB, errB, len(dstRaw), okR, errR)
	}
	for i := range dstRaw {
		if dstBMW[i].ShardID != dstRaw[i].ShardID || dstBMW[i].Doc != dstRaw[i].Doc ||
			math.Float64bits(dstBMW[i].Score) != math.Float64bits(dstRaw[i].Score) {
			t.Fatalf("single-shard rank %d: got %+v want %+v", i, dstBMW[i], dstRaw[i])
		}
	}
	t.Logf("single-shard BMW blocks: total=%d decoded=%d skipped=%d docsScored=%d",
		sc.bmwScratch.Stats.BlocksTotal, sc.bmwScratch.Stats.BlocksDecoded,
		sc.bmwScratch.Stats.BlocksSkipped, sc.bmwScratch.Stats.DocsScored)
	sc.bmwScratch.RecordStats = false

	// 3. Phrase/nil fail-closed fallback.
	var qPhrase pgfts.TSQuery
	_ = pgfts.ToTSQueryInto(&qPhrase, pgfts.ConfigEnglish, "quantum <-> lattice")
	if _, handled, err := SearchDistributedBP128BMWTopKInto(bmwShards, &qPhrase, 0, 10, dstBMW[:0], sc); err != nil || handled {
		t.Fatalf("expected fallback on phrase query, got handled=%v err=%v", handled, err)
	}
	if _, handled, err := SearchDistributedBP128BMWTopKInto([]*pgfts.BP128BMWIndex{bmwShards[0], nil}, &qSingle, 0, 10, dstBMW[:0], sc); err != nil || handled {
		t.Fatalf("expected fallback on nil shard, got handled=%v err=%v", handled, err)
	}

	// 4. Warm 0 B/op, 0 allocs/op gate (both single-shard BMW and multi-shard).
	dstBMW = make([]tin.ShardHit, 0, 10)
	if allocs := testing.AllocsPerRun(50, func() {
		var ok bool
		var err error
		dstBMW, ok, err = SearchDistributedBP128BMWTopKInto(oneBMW, &qSingle, 0, 10, dstBMW, sc)
		if err != nil || !ok {
			t.Fatalf("warm single-shard BMW failed: ok=%v err=%v", ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("single-shard BMW warm allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		var ok bool
		var err error
		dstBMW, ok, err = SearchDistributedBP128BMWTopKInto(bmwShards, &qSingle, 0, 10, dstBMW, sc)
		if err != nil || !ok {
			t.Fatalf("warm multi-shard BMW failed: ok=%v err=%v", ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("multi-shard BMW warm allocs=%v, want 0", allocs)
	}
}

func BenchmarkSearchDistributedBP128BMWVsExhaustive(b *testing.B) {
	vocab := []string{
		"quantum", "lattice", "storage", "columnar", "durable", "raft",
		"consensus", "vector", "search", "posting", "bitmap", "index",
		"photon", "electron", "boson", "fermion", "entropy", "gauge",
	}
	const docs = 8192
	bd := pgfts.NewBP128Builder(pgfts.ConfigEnglish)
	for i := range docs {
		body := fmt.Sprintf("%s %s %s doc %d", vocab[i%len(vocab)], vocab[(i*5+1)%len(vocab)], vocab[(i*7+2)%len(vocab)], i)
		if i%23 == 0 {
			body += " quantum quantum lattice"
		}
		bd.AddDocBytes([]byte(body))
	}
	raw := bd.Build()
	bmw := pgfts.BuildBP128BMW(raw)
	rawOne := []*pgfts.BP128Index{raw}
	bmwOne := []*pgfts.BP128BMWIndex{bmw}
	sc := acquireBP128MergeScratch(1)
	defer releaseBP128MergeScratch(sc)
	dst := make([]tin.ShardHit, 0, 10)
	for _, expr := range []string{"quantum", "quantum | lattice", "quantum & lattice"} {
		var q pgfts.TSQuery
		_ = pgfts.ToTSQueryInto(&q, pgfts.ConfigEnglish, expr)
		b.Run(expr+"/exhaustive_bp128", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var ok bool
				var err error
				dst, ok, err = SearchDistributedBP128TopKInto(rawOne, &q, 0, 10, dst[:0], sc)
				if err != nil || !ok {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
			}
		})
		b.Run(expr+"/bmw_live", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var ok bool
				var err error
				dst, ok, err = SearchDistributedBP128BMWTopKInto(bmwOne, &q, 0, 10, dst[:0], sc)
				if err != nil || !ok {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
			}
		})
	}
}
