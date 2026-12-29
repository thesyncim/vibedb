package gateway

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/orderedkey"
)

func TestLiveRF3CompositePrimaryKey2ColEndToEnd(t *testing.T) {
	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{51, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{52, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x55}
	userNode := rafttransport.NodeID{0x65}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}

	boundary := distribution.KeyspacePoint{0x80}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}

	edgesDDL := `CREATE TABLE edges (src TEXT NOT NULL, dst INTEGER NOT NULL, label TEXT, weight INTEGER DEFAULT 1, code TEXT, PRIMARY KEY (src, dst))`
	codeGlobalRel := []clusterdriver.ReplicatedGlobalIndexRelation{{
		Relation:      2,
		Table:         "edges__uq_code",
		IndexID:       201,
		Incarnation:   1,
		LocatorCount:  2,
		Unique:        true,
		KeyEncoding:   clusterdriver.ReplicatedRelationKeyCanonicalTuple,
		KeyArity:      1,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    distribution.DefaultVirtualBucketBits,
	}}

	left := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "edges-data",
		shard:         "left",
		allocGen:      1,
		keyRange:      leftRange,
		baseTable:     "edges",
		baseCreateSQL: edgesDDL,
		globalIndexes: codeGlobalRel,
		nodeBase:      0x10,
		groupSalt:     0x31,
		endpointPref:  "eleft",
	})
	right := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "edges-data",
		shard:         "right",
		allocGen:      2,
		keyRange:      rightRange,
		baseTable:     "edges",
		baseCreateSQL: edgesDDL,
		globalIndexes: codeGlobalRel,
		nodeBase:      0x20,
		groupSalt:     0x32,
		endpointPref:  "eright",
	})

	manifest, err := distribution.NewManifest("edges-data", 17, []distribution.Shard{
		{ID: "left", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"eleft-a", "eleft-b", "eleft-c"}, Range: leftRange},
		{ID: "right", AllocationGeneration: 2, Epoch: 11, Leaders: []distribution.EndpointID{"eright-a", "eright-b", "eright-c"}, Range: rightRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "edges-data", Arity: 2, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "edges", Distribution: "edges-data", Columns: []string{"/src", "/dst"}},
			{Table: "edges__uq_code", Distribution: "edges-data", Columns: []string{"/code"}, Colocated: true},
		},
		Manifests: []*distribution.Manifest{manifest},
	}
	// Keep placeholder addresses distinct from the native listeners on
	// 127.0.0.1 even when the OS assigns one of these ephemeral ports.
	endpoints := map[distribution.EndpointID]string{
		"eleft-a":         "127.0.0.2:37101",
		"eleft-b":         "127.0.0.2:37102",
		"eleft-c":         "127.0.0.2:37103",
		"eleft-native-a":  left.rpcAddrs[0],
		"eleft-native-b":  left.rpcAddrs[1],
		"eleft-native-c":  left.rpcAddrs[2],
		"eleft-control-a": "127.0.0.2:37301",
		"eleft-control-b": "127.0.0.2:37302",
		"eleft-control-c": "127.0.0.2:37303",

		"eright-a":         "127.0.0.2:38101",
		"eright-b":         "127.0.0.2:38102",
		"eright-c":         "127.0.0.2:38103",
		"eright-native-a":  right.rpcAddrs[0],
		"eright-native-b":  right.rpcAddrs[1],
		"eright-native-c":  right.rpcAddrs[2],
		"eright-control-a": "127.0.0.2:38301",
		"eright-control-b": "127.0.0.2:38302",
		"eright-control-c": "127.0.0.2:38303",
	}

	uqCodeProfile := left.profile
	uqCodeProfile.Table = "edges__uq_code"
	uqCodeProfile.Relation = 2
	uqCodeProfile.PrimaryKeys = []string{"/code"}

	indexes := []IndexDescriptor{{
		IndexID:      201,
		Incarnation:  1,
		Table:        "edges",
		Name:         "uq_code",
		Relation:     "edges__uq_code",
		Paths:        []string{"/code"},
		LocatorPaths: []string{"/src", "/dst"},
		PrimaryPaths: []string{"/src", "/dst"},
		Flags:        IndexGlobal | IndexUnique | IndexOrdered,
		Lifecycle:    IndexReady,
	}}
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, indexes, nil,
		[]ReplicatedShardDescriptor{left.descriptor, right.descriptor},
		[]ReplicatedTableProfile{left.profile, uqCodeProfile},
		[]ReplicatedTableDeclaration{{Table: "edges", CreateTable: edgesDDL}},
	)
	if err != nil {
		t.Fatal(err)
	}

	// Verify router populates composite PrimaryKeyRead.PrimaryPaths for full-PK equality.
	routeExec := NewExecutor(nil, NewCatalogHolder(snapshot), Options{})
	pl, err := routeSQL(t, routeExec, snapshot, `SELECT label FROM edges WHERE src = 'doc-a' AND dst = 10`, ClassBatch)
	if err != nil {
		t.Fatalf("route composite PK point read: %v", err)
	}
	if len(pl.calls) != 1 || len(pl.calls[0].req.PrimaryKeyRead.PrimaryPaths) != 2 ||
		string(pl.calls[0].req.PrimaryKeyRead.PrimaryPaths[0]) != "/src" ||
		string(pl.calls[0].req.PrimaryKeyRead.PrimaryPaths[1]) != "/dst" ||
		len(pl.calls[0].req.PrimaryKeyRead.Keys) != 1 {
		t.Fatalf("composite PK point read route = %+v, want 1 call with PrimaryPaths [/src /dst] and 1 key", pl.calls)
	}

	_, _, _, _, server := openLiveRF3BundleGateway(t, tlsAuth, domain, gatewayNode, userAuth, snapshot)
	c := openSQLDiagnosticWireSession(t, server)
	q := func(sqlText string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, c, sqlText, 20*time.Second)
	}

	// Discover composite keys landing on both shards for prefix 'alpha' so cross-shard prefix scans are exercised.
	mapper := distribution.NewNativeMapper(2)
	var leftDsts, rightDsts []int
	for dst := 1; len(leftDsts) < 3 || len(rightDsts) < 3; dst++ {
		n, _ := distribution.NewNumber(strconv.Itoa(dst))
		pt, err := mapper.PointFor([]distribution.Scalar{distribution.NewString("alpha"), n})
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Compare(pt[:], boundary[:]) < 0 {
			if len(leftDsts) < 3 {
				leftDsts = append(leftDsts, dst)
			}
		} else if len(rightDsts) < 3 {
			rightDsts = append(rightDsts, dst)
		}
	}
	l1, l2 := leftDsts[0], leftDsts[1]
	r1, r2 := rightDsts[0], rightDsts[1]

	// 1. Single-row & multi-row INSERT spanning BOTH shards (with DEFAULT weight).
	wireRequireOK(t, q(fmt.Sprintf(
		`INSERT INTO edges (src, dst, label, code) VALUES ('alpha', %d, 'L1', 'C-L1'), ('alpha', %d, 'R1', 'C-R1'), ('beta', %d, 'B1', 'C-B1')`,
		l1, r1, l2,
	)), 'I')
	wireRequireOK(t, q(fmt.Sprintf(
		`INSERT INTO edges (src, dst, label, weight, code) VALUES ('alpha', %d, 'L2', 5, 'C-L2'), ('alpha', %d, 'R2', 9, 'C-R2')`,
		l2, r2,
	)), 'I')

	// 2. Duplicate composite PK fails with SQLSTATE 23505.
	if code := sqlDiagnosticErrorFields(t, q(fmt.Sprintf(
		`INSERT INTO edges (src, dst, label, code) VALUES ('alpha', %d, 'DUP', 'C-UNIQ-1')`, l1,
	)))['C']; code != "23505" {
		t.Fatalf("duplicate composite PK SQLSTATE = %q, want 23505", code)
	}

	// 3. Colocated global UNIQUE (code) fails with 23505 on duplicate code & resolves composite PK on lookup!
	if code := sqlDiagnosticErrorFields(t, q(fmt.Sprintf(
		`INSERT INTO edges (src, dst, label, code) VALUES ('gamma', 77, 'DUPCODE', 'C-R1')`,
	)))['C']; code != "23505" {
		t.Fatalf("duplicate global UNIQUE on composite PK table SQLSTATE = %q, want 23505", code)
	}
	rows := wireRows(t, q(`SELECT src, dst, label FROM edges WHERE code = 'C-R1'`))
	if len(rows) != 1 || rows[0][0] != `"alpha"` || rows[0][1] != strconv.Itoa(r1) || rows[0][2] != `"R1"` {
		t.Fatalf("global UNIQUE lookup on composite PK table = %v, want [[\"alpha\" %d \"R1\"]]", rows, r1)
	}

	// 4. Full composite PK point reads (both shards + miss).
	rows = wireRows(t, q(fmt.Sprintf(`SELECT src, dst, label, weight FROM edges WHERE src = 'alpha' AND dst = %d`, l1)))
	if len(rows) != 1 || rows[0][0] != `"alpha"` || rows[0][1] != strconv.Itoa(l1) || rows[0][2] != `"L1"` || rows[0][3] != "1" {
		t.Fatalf("left full-PK point read = %v, want [[\"alpha\" %d \"L1\" 1]]", rows, l1)
	}
	rows = wireRows(t, q(fmt.Sprintf(`SELECT src, dst, label, weight FROM edges WHERE src = 'alpha' AND dst = %d`, r2)))
	if len(rows) != 1 || rows[0][0] != `"alpha"` || rows[0][1] != strconv.Itoa(r2) || rows[0][2] != `"R2"` || rows[0][3] != "9" {
		t.Fatalf("right full-PK point read = %v, want [[\"alpha\" %d \"R2\" 9]]", rows, r2)
	}
	rows = wireRows(t, q(`SELECT src, dst FROM edges WHERE src = 'alpha' AND dst = 999999`))
	if len(rows) != 0 {
		t.Fatalf("missing composite PK point read = %v, want 0 rows", rows)
	}

	// 5. Leading-prefix range scans across shards: WHERE src = 'alpha' and WHERE src = 'alpha' AND dst >= min.
	rows = wireRows(t, q(`SELECT dst, label FROM edges WHERE src = 'alpha' ORDER BY dst`))
	if len(rows) != 4 {
		t.Fatalf("leading-prefix scan count = %d (%v), want 4", len(rows), rows)
	}
	cutoff := max(l1, r1)
	rows = wireRows(t, q(fmt.Sprintf(`SELECT dst FROM edges WHERE src = 'alpha' AND dst >= %d ORDER BY dst`, cutoff)))
	wantCount := 0
	for _, d := range []int{l1, l2, r1, r2} {
		if d >= cutoff {
			wantCount++
		}
	}
	if len(rows) != wantCount {
		t.Fatalf("prefix+range scan dst >= %d = %v (count=%d), want %d", cutoff, rows, len(rows), wantCount)
	}

	// 6. UPDATE non-PK column succeeds; UPDATE changing a PK column moves the row.
	wireRequireOK(t, q(fmt.Sprintf(`UPDATE edges SET label = 'L1-MOD', weight = 42 WHERE src = 'alpha' AND dst = %d`, l1)), 'I')
	rows = wireRows(t, q(fmt.Sprintf(`SELECT label, weight FROM edges WHERE src = 'alpha' AND dst = %d`, l1)))
	if len(rows) != 1 || rows[0][0] != `"L1-MOD"` || rows[0][1] != "42" {
		t.Fatalf("after UPDATE = %v, want [[\"L1-MOD\" 42]]", rows)
	}
	// A primary-key change moves the row (possibly to another shard), like
	// PostgreSQL; moving it back restores the original key.
	wireRequireOK(t, q(fmt.Sprintf(`UPDATE edges SET dst = 8888 WHERE src = 'alpha' AND dst = %d`, l1)), 'I')
	rows = wireRows(t, q(`SELECT label FROM edges WHERE src = 'alpha' AND dst = 8888`))
	if len(rows) != 1 || rows[0][0] != `"L1-MOD"` {
		t.Fatalf("after primary-key move = %v, want [[\"L1-MOD\"]]", rows)
	}
	wireRequireOK(t, q(fmt.Sprintf(`UPDATE edges SET dst = %d WHERE src = 'alpha' AND dst = 8888`, l1)), 'I')
	rows = wireRows(t, q(`SELECT dst FROM edges WHERE src = 'alpha' AND dst = 8888`))
	if len(rows) != 0 {
		t.Fatalf("moved-back key 8888 still present: %v", rows)
	}

	// 7. ON CONFLICT (src, dst) DO NOTHING and DO UPDATE.
	wireRequireOK(t, q(fmt.Sprintf(
		`INSERT INTO edges (src, dst, label, weight, code) VALUES ('alpha', %d, 'IGNORED', 99, 'C-IGN') ON CONFLICT (src, dst) DO NOTHING`, l1,
	)), 'I')
	rows = wireRows(t, q(fmt.Sprintf(`SELECT label, weight FROM edges WHERE src = 'alpha' AND dst = %d`, l1)))
	if len(rows) != 1 || rows[0][0] != `"L1-MOD"` || rows[0][1] != "42" {
		t.Fatalf("after ON CONFLICT DO NOTHING = %v, want [[\"L1-MOD\" 42]]", rows)
	}
	wireRequireOK(t, q(fmt.Sprintf(
		`INSERT INTO edges (src, dst, label, weight, code) VALUES ('alpha', %d, 'UPSERTED', 77, 'C-L1') ON CONFLICT (src, dst) DO UPDATE SET label = EXCLUDED.label, weight = EXCLUDED.weight`, l1,
	)), 'I')
	rows = wireRows(t, q(fmt.Sprintf(`SELECT label, weight FROM edges WHERE src = 'alpha' AND dst = %d`, l1)))
	if len(rows) != 1 || rows[0][0] != `"UPSERTED"` || rows[0][1] != "77" {
		t.Fatalf("after ON CONFLICT DO UPDATE = %v, want [[\"UPSERTED\" 77]]", rows)
	}

	// 8. Interactive BEGIN ... SELECT FOR UPDATE ... UPDATE ... COMMIT and ROLLBACK.
	wireRequireOK(t, q(`BEGIN`), 'T')
	rows = wireRows(t, q(fmt.Sprintf(`SELECT label FROM edges WHERE src = 'alpha' AND dst = %d FOR UPDATE`, r1)))
	if len(rows) != 1 || rows[0][0] != `"R1"` {
		t.Fatalf("SELECT FOR UPDATE on composite PK = %v, want [[\"R1\"]]", rows)
	}
	wireRequireOK(t, q(fmt.Sprintf(`UPDATE edges SET label = 'R1-TXN' WHERE src = 'alpha' AND dst = %d`, r1)), 'T')
	wireRequireOK(t, q(`INSERT INTO edges (src, dst, label, weight, code) VALUES ('txn', 1, 'COMMITTED', 3, 'C-TX1')`), 'T')
	wireRequireOK(t, q(`COMMIT`), 'I')

	rows = wireRows(t, q(fmt.Sprintf(`SELECT label FROM edges WHERE src = 'alpha' AND dst = %d`, r1)))
	if len(rows) != 1 || rows[0][0] != `"R1-TXN"` {
		t.Fatalf("after COMMIT = %v, want [[\"R1-TXN\"]]", rows)
	}
	wireRequireOK(t, q(`BEGIN`), 'T')
	wireRequireOK(t, q(`INSERT INTO edges (src, dst, label, weight, code) VALUES ('txn', 2, 'ABORTED', 4, 'C-TX2')`), 'T')
	wireRequireOK(t, q(`ROLLBACK`), 'I')
	rows = wireRows(t, q(`SELECT label FROM edges WHERE src = 'txn' AND dst = 2`))
	if len(rows) != 0 {
		t.Fatalf("rolled-back composite PK row visible = %v", rows)
	}

	// 9. Point DELETE and leading-prefix multi-row DELETE.
	wireRequireOK(t, q(fmt.Sprintf(`DELETE FROM edges WHERE src = 'alpha' AND dst = %d`, l1)), 'I')
	rows = wireRows(t, q(fmt.Sprintf(`SELECT dst FROM edges WHERE src = 'alpha' AND dst = %d`, l1)))
	if len(rows) != 0 {
		t.Fatalf("point deleted composite PK still exists = %v", rows)
	}
	wireRequireOK(t, q(`DELETE FROM edges WHERE src = 'alpha'`), 'I')
	rows = wireRows(t, q(`SELECT dst FROM edges WHERE src = 'alpha'`))
	if len(rows) != 0 {
		t.Fatalf("prefix deleted composite PK rows still exist = %v", rows)
	}
	// Unrelated prefix rows survived.
	rows = wireRows(t, q(`SELECT src, dst FROM edges ORDER BY src, dst`))
	if len(rows) != 2 {
		t.Fatalf("remaining rows after alpha delete = %v, want 2 (beta + txn)", rows)
	}
}

func TestLiveRF3CompositePrimaryKey3And4ColEndToEnd(t *testing.T) {
	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{53, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{54, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x56}
	userNode := rafttransport.NodeID{0x66}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}

	ddl3 := `CREATE TABLE cites3 (org TEXT NOT NULL, region TEXT NOT NULL, seq BIGINT NOT NULL, note TEXT, PRIMARY KEY (org, region, seq))`
	ddl4 := `CREATE TABLE graph4 (a TEXT NOT NULL, b INTEGER NOT NULL, c TEXT NOT NULL, d BIGINT NOT NULL, score INTEGER DEFAULT 0, PRIMARY KEY (a, b, c, d))`

	g3 := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "cites3-data", shard: "all", allocGen: 1, keyRange: fullRange,
		baseTable: "cites3", baseCreateSQL: ddl3, nodeBase: 0x10, groupSalt: 0x41, endpointPref: "c3",
	})
	g4 := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "graph4-data", shard: "all", allocGen: 2, keyRange: fullRange,
		baseTable: "graph4", baseCreateSQL: ddl4, nodeBase: 0x20, groupSalt: 0x42, endpointPref: "g4",
	})

	m3, err := distribution.NewManifest("cites3-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"c3-a", "c3-b", "c3-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	m4, err := distribution.NewManifest("graph4-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 2, Epoch: 11, Leaders: []distribution.EndpointID{"g4-a", "g4-b", "g4-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "cites3-data", Arity: 3, MapperVersion: distribution.NativeMapperVersion},
			{Name: "graph4-data", Arity: 4, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "cites3", Distribution: "cites3-data", Columns: []string{"/org", "/region", "/seq"}},
			{Table: "graph4", Distribution: "graph4-data", Columns: []string{"/a", "/b", "/c", "/d"}},
		},
		Manifests: []*distribution.Manifest{m3, m4},
	}
	endpoints := map[distribution.EndpointID]string{
		"c3-a": "127.0.0.2:39101", "c3-b": "127.0.0.2:39102", "c3-c": "127.0.0.2:39103",
		"c3-native-a": g3.rpcAddrs[0], "c3-native-b": g3.rpcAddrs[1], "c3-native-c": g3.rpcAddrs[2],
		"c3-control-a": "127.0.0.2:39301", "c3-control-b": "127.0.0.2:39302", "c3-control-c": "127.0.0.2:39303",
		"g4-a": "127.0.0.2:39401", "g4-b": "127.0.0.2:39402", "g4-c": "127.0.0.2:39403",
		"g4-native-a": g4.rpcAddrs[0], "g4-native-b": g4.rpcAddrs[1], "g4-native-c": g4.rpcAddrs[2],
		"g4-control-a": "127.0.0.2:39601", "g4-control-b": "127.0.0.2:39602", "g4-control-c": "127.0.0.2:39603",
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{g3.descriptor, g4.descriptor},
		[]ReplicatedTableProfile{g3.profile, g4.profile},
		[]ReplicatedTableDeclaration{
			{Table: "cites3", CreateTable: ddl3},
			{Table: "graph4", CreateTable: ddl4},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	_, _, _, _, server := openLiveRF3BundleGateway(t, tlsAuth, domain, gatewayNode, userAuth, snap)
	c := openSQLDiagnosticWireSession(t, server)
	q := func(sqlText string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, c, sqlText, 20*time.Second)
	}

	// 3-column PK checks.
	wireRequireOK(t, q(`INSERT INTO cites3 (org, region, seq, note) VALUES ('acme', 'eu', 1, 'n1'), ('acme', 'eu', 2, 'n2'), ('acme', 'us', 1, 'n3')`), 'I')
	if code := sqlDiagnosticErrorFields(t, q(`INSERT INTO cites3 (org, region, seq, note) VALUES ('acme', 'eu', 1, 'dup')`))['C']; code != "23505" {
		t.Fatalf("3-col duplicate PK SQLSTATE = %q, want 23505", code)
	}
	rows := wireRows(t, q(`SELECT note FROM cites3 WHERE org = 'acme' AND region = 'eu' AND seq = 2`))
	if len(rows) != 1 || rows[0][0] != `"n2"` {
		t.Fatalf("3-col full-PK read = %v, want [[\"n2\"]]", rows)
	}
	rows = wireRows(t, q(`SELECT seq, note FROM cites3 WHERE org = 'acme' AND region = 'eu' ORDER BY seq`))
	if len(rows) != 2 || rows[0][1] != `"n1"` || rows[1][1] != `"n2"` {
		t.Fatalf("3-col 2-column prefix scan = %v", rows)
	}
	wireRequireOK(t, q(`INSERT INTO cites3 (org, region, seq, note) VALUES ('acme', 'eu', 1, 'n1-up') ON CONFLICT (org, region, seq) DO UPDATE SET note = EXCLUDED.note`), 'I')
	rows = wireRows(t, q(`SELECT note FROM cites3 WHERE org = 'acme' AND region = 'eu' AND seq = 1`))
	if len(rows) != 1 || rows[0][0] != `"n1-up"` {
		t.Fatalf("3-col ON CONFLICT DO UPDATE = %v, want [[\"n1-up\"]]", rows)
	}

	// 4-column PK checks.
	wireRequireOK(t, q(`INSERT INTO graph4 (a, b, c, d, score) VALUES ('x', 10, 'p', 100, 5), ('x', 10, 'q', 200, 8)`), 'I')
	if code := sqlDiagnosticErrorFields(t, q(`INSERT INTO graph4 (a, b, c, d, score) VALUES ('x', 10, 'p', 100, 99)`))['C']; code != "23505" {
		t.Fatalf("4-col duplicate PK SQLSTATE = %q, want 23505", code)
	}
	rows = wireRows(t, q(`SELECT score FROM graph4 WHERE a = 'x' AND b = 10 AND c = 'q' AND d = 200`))
	if len(rows) != 1 || rows[0][0] != "8" {
		t.Fatalf("4-col full-PK read = %v, want [[8]]", rows)
	}
	wireRequireOK(t, q(`UPDATE graph4 SET score = 88 WHERE a = 'x' AND b = 10 AND c = 'q' AND d = 200`), 'I')
	rows = wireRows(t, q(`SELECT score FROM graph4 WHERE a = 'x' AND b = 10 AND c = 'q' AND d = 200`))
	if len(rows) != 1 || rows[0][0] != "88" {
		t.Fatalf("4-col UPDATE = %v, want [[88]]", rows)
	}
	wireRequireOK(t, q(`DELETE FROM graph4 WHERE a = 'x' AND b = 10 AND c = 'p' AND d = 100`), 'I')
	rows = wireRows(t, q(`SELECT c FROM graph4 WHERE a = 'x' AND b = 10`))
	if len(rows) != 1 || rows[0][0] != `"q"` {
		t.Fatalf("4-col remaining after DELETE = %v, want [[\"q\"]]", rows)
	}
}

func TestCompositePrimaryKeyShardSplitPartitioner(t *testing.T) {
	full := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}
	current, err := distribution.NewManifest("edges-split", 22, []distribution.Shard{{
		ID: "source", AllocationGeneration: 4, Range: full,
		Leaders: []distribution.EndpointID{"node-a"}, Epoch: 9,
	}})
	if err != nil {
		t.Fatal(err)
	}
	boundary := distribution.KeyspacePoint{0x80}
	plan, err := autosplit.PlanSplit(current, autosplit.SplitRequest{
		Recommendation: autosplit.Recommendation{
			Source: autosplit.SourceIdentity{
				Distribution: "edges-split", Shard: "source", AllocationGeneration: 4,
				Range: full, BucketBits: distribution.DefaultVirtualBucketBits,
				RoutingVersion: 22, OwnershipEpoch: 9,
			},
			Kind:       autosplit.RecommendationBinarySplit,
			Boundaries: [2]distribution.KeyspacePoint{boundary}, BoundaryCount: 1,
			CandidateBin: 32, BenefitPPM: 1,
		},
		RetainChild: 0, NextRoutingVersion: 23, AllocationHighWater: 4,
		Destinations: []autosplit.Destination{{
			Shard: "right", AllocationGeneration: 5,
			Leaders: []distribution.EndpointID{"node-b"}, OwnershipEpoch: 17,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	partitioner, err := rangesplit.NewPartitioner(
		plan, "edges", []string{"/src", "/dst"}, distribution.DefaultVirtualBucketBits,
	)
	if err != nil {
		t.Fatalf("NewPartitioner(composite PK): %v", err)
	}
	mapper := distribution.NewNativeMapper(2)
	var docWS distribution.DocumentPointWorkspace
	leftChild, _ := plan.Child(0)
	rightChild, _ := plan.Child(1)

	leftCount, rightCount := 0, 0
	for i := 1; i <= 40; i++ {
		src := fmt.Sprintf("node-%02d", i%5)
		dst := i
		doc := []byte(fmt.Sprintf(`{"src":%q,"dst":%d,"weight":%d}`, src, dst, i*10))
		key, ok := orderedkey.AppendString(nil, []byte(src), orderedkey.Ascending)
		if !ok {
			t.Fatal("encode src")
		}
		key, ok = orderedkey.AppendNumber(key, []byte(strconv.Itoa(dst)), orderedkey.Ascending)
		if !ok {
			t.Fatal("encode dst")
		}
		partPt, err := partitioner.RelationPoint(1, key, doc, &docWS)
		if err != nil {
			t.Fatalf("RelationPoint(%q, %d): %v", src, dst, err)
		}
		numScalar, _ := distribution.NewNumber(strconv.Itoa(dst))
		pt, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(src), numScalar})
		if err != nil {
			t.Fatal(err)
		}
		if partPt != pt {
			t.Fatalf("composite key (%q, %d) RelationPoint=%x != mapper.PointFor=%x", src, dst, partPt, pt)
		}
		switch {
		case leftChild.Range.Contains(partPt):
			leftCount++
		case rightChild.Range.Contains(partPt):
			rightCount++
		default:
			t.Fatalf("composite key (%q, %d) point %x fell outside both child ranges", src, dst, partPt)
		}
	}
	if leftCount == 0 || rightCount == 0 {
		t.Fatalf("expected composite keys on both sides of split, got left=%d right=%d", leftCount, rightCount)
	}
}

func TestLiveRF3ClusterCreateTableUsingColumnarVCSB(t *testing.T) {
	// Unknown USING engine must be refused with 0A000.
	badStmt, err := sqlast.ParseStatement(`CREATE TABLE bad (id TEXT PRIMARY KEY) USING bogus_engine`)
	if err != nil {
		t.Fatalf("parse bad USING: %v", err)
	}
	if err := sqldriver.ValidateClusterSchemaStatement(
		`CREATE TABLE bad (id TEXT PRIMARY KEY) USING bogus_engine`,
		badStmt,
		sqldriver.ClusterSchemaOnline,
	); err == nil || !strings.Contains(err.Error(), "USING bogus_engine") {
		t.Fatalf("unknown USING engine err = %v, want 0A000 refusal", err)
	}

	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{55, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{56, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x57}
	userNode := rafttransport.NodeID{0x67}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}

	metricsDDL := `CREATE TABLE metrics (id TEXT PRIMARY KEY, region TEXT NOT NULL, score DOUBLE PRECISION NOT NULL, active BOOLEAN) USING columnar`
	g := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "metrics-data", shard: "all", allocGen: 1, keyRange: fullRange,
		baseTable: "metrics", baseCreateSQL: metricsDDL, nodeBase: 0x10, groupSalt: 0x51, endpointPref: "met",
	})

	// Confirm all 3 replicated shard members bound metrics as Columnar == true (which validates VCSB durable table).
	for member := 0; member < 3; member++ {
		if len(g.bases[member].Relations) == 0 || !g.bases[member].Relations[0].Columnar {
			t.Fatalf("member %d replicated base relation Columnar = false, want true (relations=%+v)", member, g.bases[member].Relations)
		}
	}

	manifest, err := distribution.NewManifest("metrics-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"met-a", "met-b", "met-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "metrics-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "metrics", Distribution: "metrics-data", Columns: []string{"/id"}},
		},
		Manifests: []*distribution.Manifest{manifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"met-a": "127.0.0.2:40101", "met-b": "127.0.0.2:40102", "met-c": "127.0.0.2:40103",
		"met-native-a": g.rpcAddrs[0], "met-native-b": g.rpcAddrs[1], "met-native-c": g.rpcAddrs[2],
		"met-control-a": "127.0.0.2:40301", "met-control-b": "127.0.0.2:40302", "met-control-c": "127.0.0.2:40303",
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{g.descriptor},
		[]ReplicatedTableProfile{g.profile},
		[]ReplicatedTableDeclaration{{Table: "metrics", CreateTable: metricsDDL}},
	)
	if err != nil {
		t.Fatal(err)
	}

	_, _, _, _, server := openLiveRF3BundleGateway(t, tlsAuth, domain, gatewayNode, userAuth, snap)
	c := openSQLDiagnosticWireSession(t, server)
	q := func(sqlText string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, c, sqlText, 20*time.Second)
	}

	wireRequireOK(t, q(`INSERT INTO metrics (id, region, score, active) VALUES ('m1', 'eu', 12.5, true), ('m2', 'us', 99.25, false), ('m3', 'eu', 40.0, true)`), 'I')
	rows := wireRows(t, q(`SELECT id, region, score, active FROM metrics WHERE id = 'm2'`))
	if len(rows) != 1 || rows[0][0] != `"m2"` || rows[0][1] != `"us"` || rows[0][2] != "99.25" || rows[0][3] != "false" {
		t.Fatalf("columnar point read = %v, want [[\"m2\" \"us\" 99.25 false]]", rows)
	}
	rows = wireRows(t, q(`SELECT id FROM metrics WHERE region = 'eu' ORDER BY id`))
	if len(rows) != 2 || rows[0][0] != `"m1"` || rows[1][0] != `"m3"` {
		t.Fatalf("columnar scan = %v, want [[\"m1\"] [\"m3\"]]", rows)
	}
	wireRequireOK(t, q(`UPDATE metrics SET score = 55.5, active = false WHERE id = 'm1'`), 'I')
	rows = wireRows(t, q(`SELECT score, active FROM metrics WHERE id = 'm1'`))
	if len(rows) != 1 || rows[0][0] != "55.5" || rows[0][1] != "false" {
		t.Fatalf("columnar after UPDATE = %v, want [[55.5 false]]", rows)
	}
	wireRequireOK(t, q(`INSERT INTO metrics (id, region, score, active) VALUES ('m3', 'ap', 77.0, false) ON CONFLICT (id) DO UPDATE SET region = EXCLUDED.region, score = EXCLUDED.score`), 'I')
	rows = wireRows(t, q(`SELECT region, score FROM metrics WHERE id = 'm3'`))
	if len(rows) != 1 || rows[0][0] != `"ap"` || (rows[0][1] != "77.0" && rows[0][1] != "77") {
		t.Fatalf("columnar after ON CONFLICT DO UPDATE = %v, want [[\"ap\" 77.0]]", rows)
	}
	wireRequireOK(t, q(`DELETE FROM metrics WHERE id = 'm2'`), 'I')
	rows = wireRows(t, q(`SELECT id FROM metrics ORDER BY id`))
	if len(rows) != 2 || rows[0][0] != `"m1"` || rows[1][0] != `"m3"` {
		t.Fatalf("columnar after DELETE = %v, want [[\"m1\"] [\"m3\"]]", rows)
	}
}

func TestLiveRF3ClusterAlterTableAddColumnDefault(t *testing.T) {
	itemsDDL := `CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT NOT NULL)`
	ordersDDL := `CREATE TABLE orders (id TEXT PRIMARY KEY, item_id TEXT REFERENCES items (id))`
	c := newLiveRF3AlterCluster(t, itemsDDL, ordersDDL)

	// Discover keys landing on both shards.
	snap := c.holder.Current()
	var leftKeys, rightKeys []string
	for i := 0; i < 400 && (len(leftKeys) < 3 || len(rightKeys) < 3); i++ {
		k := fmt.Sprintf("def-item-%03d", i)
		shard, ok := snap.routeSingleKeyShard("items", distribution.NewString(k))
		if !ok {
			continue
		}
		if shard == "left" && len(leftKeys) < 3 {
			leftKeys = append(leftKeys, k)
		} else if shard == "right" && len(rightKeys) < 3 {
			rightKeys = append(rightKeys, k)
		}
	}
	if len(leftKeys) < 3 || len(rightKeys) < 3 {
		t.Fatalf("failed to discover left/right keys: left=%v right=%v", leftKeys, rightKeys)
	}
	l1, l2, l3 := leftKeys[0], leftKeys[1], leftKeys[2]
	r1, r2 := rightKeys[0], rightKeys[1]

	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(sqlText string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, sqlText, 30*time.Second)
	}

	// 1. Seed pre-ALTER rows across BOTH shards.
	wireRequireOK(t, q(fmt.Sprintf(`INSERT INTO items (id, name) VALUES ('%s', 'pre-left'), ('%s', 'pre-right')`, l1, r1)), 'I')

	// 2. ALTER TABLE ADD COLUMN ... NOT NULL without DEFAULT must still be refused with 0A000!
	if code := sqlDiagnosticErrorFields(t, q(`ALTER TABLE items ADD COLUMN bad INTEGER NOT NULL`))['C']; code != "0A000" {
		t.Fatalf("ADD COLUMN NOT NULL without DEFAULT SQLSTATE = %q, want 0A000", code)
	}

	// 3. ALTER TABLE ADD COLUMN ... NOT NULL DEFAULT 'active' and nullable DEFAULT 7 across both shards!
	wireRequireOK(t, q(`ALTER TABLE items ADD COLUMN status TEXT NOT NULL DEFAULT 'active'`), 'I')
	wireRequireOK(t, q(`ALTER TABLE items ADD COLUMN priority INTEGER DEFAULT 7`), 'I')

	// 4. Pre-ALTER rows on BOTH shards read back their backfilled DEFAULT values!
	for _, tc := range []struct {
		id, name string
	}{
		{l1, `"pre-left"`},
		{r1, `"pre-right"`},
	} {
		rows := wireRows(t, q(fmt.Sprintf(`SELECT name, status, priority FROM items WHERE id = '%s'`, tc.id)))
		if len(rows) != 1 || rows[0][0] != tc.name || rows[0][1] != `"active"` || rows[0][2] != "7" {
			t.Fatalf("pre-ALTER row %s = %v, want [[%s \"active\" 7]]", tc.id, rows, tc.name)
		}
	}

	// 5. Subsequent INSERTs omitting status & priority on BOTH shards apply DEFAULTs cleanly!
	wireRequireOK(t, q(fmt.Sprintf(`INSERT INTO items (id, name) VALUES ('%s', 'post-left'), ('%s', 'post-right')`, l2, r2)), 'I')
	for _, tc := range []struct {
		id, name string
	}{
		{l2, `"post-left"`},
		{r2, `"post-right"`},
	} {
		rows := wireRows(t, q(fmt.Sprintf(`SELECT name, status, priority FROM items WHERE id = '%s'`, tc.id)))
		if len(rows) != 1 || rows[0][0] != tc.name || rows[0][1] != `"active"` || rows[0][2] != "7" {
			t.Fatalf("post-ALTER omitted-default row %s = %v, want [[%s \"active\" 7]]", tc.id, rows, tc.name)
		}
	}

	// 6. Explicit values override defaults, and explicit NULL on NOT NULL column fails with 23502!
	wireRequireOK(t, q(fmt.Sprintf(`INSERT INTO items (id, name, status, priority) VALUES ('%s', 'explicit', 'archived', 99)`, l3)), 'I')
	rows := wireRows(t, q(fmt.Sprintf(`SELECT status, priority FROM items WHERE id = '%s'`, l3)))
	if len(rows) != 1 || rows[0][0] != `"archived"` || rows[0][1] != "99" {
		t.Fatalf("explicit override row = %v, want [[\"archived\" 99]]", rows)
	}
	if code := sqlDiagnosticErrorFields(t, q(`INSERT INTO items (id, name, status) VALUES ('null-status', 'bad', NULL)`))['C']; code != "23502" {
		t.Fatalf("explicit NULL on added NOT NULL DEFAULT column SQLSTATE = %q, want 23502", code)
	}
}
