package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/sql/driver"
)

const liveCities = "CREATE TABLE cities (id BIGINT PRIMARY KEY, label TEXT)"
const liveEdges = "CREATE TABLE services (id BIGINT PRIMARY KEY, origin BIGINT NOT NULL REFERENCES cities(id), destination BIGINT NOT NULL REFERENCES cities(id))"
const liveRail = "CREATE TEMP PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)"
const liveDistance = "SELECT graph_distance('rail', ?, ?)"

// Three independent Raft groups, each backed by three WALs and connected
// through the authenticated transport. Split the edges by service ID so
// neither the client nor the vertex owner can answer from a local graph.
func openLiveGraph(t testing.TB) (*SQLSession, *CatalogHolder) {
	return openGraphWithEdges(t, liveEdges, false)
}
func openGraphWithEdges(t testing.TB, edgeDDL string, authority bool) (*SQLSession, *CatalogHolder) {
	return openGraph(t, edgeDDL, authority, nil, false)
}

// adjacency names the locator of a non-unique global index on the edge
// source, placed by origin alone. It is bundled with the edge groups, or with
// the vertex group when onVertices is set.
func openGraph(t testing.TB, edgeDDL string, authority bool, adjacency []string, onVertices bool) (*SQLSession, *CatalogHolder) {
	t.Helper()
	db, holder, _ := openGraphCatalog(t, edgeDDL, authority, adjacency, onVertices, true)
	return db, holder
}

// graphCatalog keeps the parts of an opened graph cluster's catalog so a test
// can publish a later generation with different index metadata.
type graphCatalog struct {
	cfg          distribution.ClusterConfig
	endpoints    map[distribution.EndpointID]string
	descriptors  []ReplicatedShardDescriptor
	profiles     []ReplicatedTableProfile
	declarations []ReplicatedTableDeclaration
	indexes      []IndexDescriptor
	// The bundled relation's placement and profile, published with the
	// first extra descriptor as online DDL does.
	placement distribution.TablePlacement
	profile   ReplicatedTableProfile
}

func (c graphCatalog) snapshot(t testing.TB, generation uint64, extra ...IndexDescriptor) *Snapshot {
	t.Helper()
	cfg, profiles := c.cfg, c.profiles
	if len(extra) != 0 && c.placement.Table != "" {
		cfg.Placements = append(slices.Clone(cfg.Placements), c.placement)
		profiles = append(slices.Clone(profiles), c.profile)
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(cfg, c.endpoints, generation, append(slices.Clone(c.indexes), extra...), nil, c.descriptors, profiles, c.declarations)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

// openGraphCatalog bundles an empty adjacency relation when adjacency is set.
// Its descriptor is published as ready only when describe is set. Otherwise
// the catalog names no adjacency until the test publishes one.
func openGraphCatalog(t testing.TB, edgeDDL string, authority bool, adjacency []string, onVertices, describe bool) (*SQLSession, *CatalogHolder, graphCatalog) {
	t.Helper()
	tls := newGatewayTLSAuthority(t)
	guest := graphGuestConfig(t, tls)
	domain := rafttransport.TrustDomain{ClusterID: [16]byte{13, 2}, ClusterIncarnation: [16]byte{16, 3}}
	gatewayNode, user := rafttransport.NodeID{0x53}, rafttransport.NodeID{0x63}
	auth := serviceauthz.Authority{Node: user, Generation: 1}
	boundary := distribution.KeyspacePoint{0x80}
	specs := []liveRF3BundleShardSpec{
		{dist: "cities-data", shard: "all", allocGen: 1, keyRange: distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}, baseTable: "cities", baseCreateSQL: liveCities, nodeBase: 0x10, groupSalt: 0x41, endpointPref: "cities"},
		{dist: "services-data", shard: "left", allocGen: 2, keyRange: distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}, baseTable: "services", baseCreateSQL: edgeDDL, nodeBase: 0x20, groupSalt: 0x42, endpointPref: "sl"},
		{dist: "services-data", shard: "right", allocGen: 3, keyRange: distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}, baseTable: "services", baseCreateSQL: edgeDDL, nodeBase: 0x30, groupSalt: 0x43, endpointPref: "sr"},
	}
	var descriptors []ReplicatedShardDescriptor
	var profiles []ReplicatedTableProfile
	var pendingProfile ReplicatedTableProfile
	endpoints := make(map[distribution.EndpointID]string)
	var shards []distribution.Shard
	for i, spec := range specs {
		spec.readAuthority = authority
		spec.guest = guest
		if i != 0 {
			spec.localIndexSQL = "CREATE INDEX outgoing ON services(origin)"
		}
		bundled := adjacency != nil && (i == 0) == onVertices
		if bundled {
			spec.globalIndexes = []clusterdriver.ReplicatedGlobalIndexRelation{{
				Relation: 2, Table: "services__adjacency", IndexID: 302, Incarnation: 1,
				LocatorCount: uint8(len(adjacency)), KeyEncoding: clusterdriver.ReplicatedRelationKeyCanonicalTuple,
				KeyArity: 1, TupleVersion: distribution.CurrentTupleVersion,
				MapperVersion: distribution.NativeMapperVersion, BucketBits: distribution.DefaultVirtualBucketBits,
			}}
		}
		group := startLiveRF3BundleShardGroup(t, tls, domain, gatewayNode, user, spec)
		descriptors = append(descriptors, group.descriptor)
		if i < 2 {
			profiles = append(profiles, group.profile)
		}
		// One profile describes the bundled relation for all its groups.
		if bundled && i < 2 {
			index := group.profile
			index.Table, index.Relation, index.PrimaryKeys = "services__adjacency", 2, []string{"/origin"}
			if describe {
				profiles = append(profiles, index)
			} else {
				pendingProfile = index
			}
		}
		sh := distribution.Shard{ID: spec.shard, AllocationGeneration: distribution.ShardAllocationGeneration(spec.allocGen), Range: spec.keyRange, Epoch: 11}
		for j, letter := range []string{"a", "b", "c"} {
			pref := spec.endpointPref
			ep := distribution.EndpointID(pref + "-" + letter)
			sh.Leaders = append(sh.Leaders, ep)
			endpoints[ep] = fmt.Sprintf("127.0.0.1:%d", 31001+i*200+j)
			endpoints[distribution.EndpointID(pref+"-native-"+letter)] = group.rpcAddrs[j]
			endpoints[distribution.EndpointID(pref+"-control-"+letter)] = fmt.Sprintf("127.0.0.1:%d", 31101+i*200+j)
		}
		shards = append(shards, sh)
	}
	if guest != nil {
		guest.rendezvous(t, authority)
		if guest.member != 0 {
			return nil, nil, graphCatalog{}
		}
	}
	var cfg distribution.ClusterConfig
	for i, set := range [][]distribution.Shard{shards[:1], shards[1:]} {
		spec := specs[i]
		m, err := distribution.NewManifest(spec.dist, 17, set)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Manifests = append(cfg.Manifests, m)
		cfg.Distributions = append(cfg.Distributions, distribution.DistributionSpec{Name: spec.dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion})
		cfg.Placements = append(cfg.Placements, distribution.TablePlacement{Table: spec.baseTable, Distribution: spec.dist, Columns: []string{"/id"}})
	}
	var pendingPlacement distribution.TablePlacement
	indexes := []IndexDescriptor{{IndexID: 301, Incarnation: 1, Table: "services", Name: "outgoing", Paths: []string{"/origin"}, Flags: IndexLocal, Lifecycle: IndexReady}}
	declarations := []ReplicatedTableDeclaration{{Table: "cities", CreateTable: liveCities}, {Table: "services", CreateTable: edgeDDL}}
	if adjacency != nil {
		adjacencyDist := specs[1].dist
		if onVertices {
			adjacencyDist = specs[0].dist
		}
		placement := distribution.TablePlacement{Table: "services__adjacency", Distribution: adjacencyDist, Columns: []string{"/origin"}}
		if describe {
			cfg.Placements = append(cfg.Placements, placement)
			indexes = append(indexes, IndexDescriptor{IndexID: 302, Incarnation: 1, Table: "services", Name: "adjacency", Relation: "services__adjacency",
				Paths: []string{"/origin"}, LocatorPaths: adjacency, PrimaryPaths: []string{"/id"}, Flags: IndexGlobal | IndexOrdered, Lifecycle: IndexReady})
			declarations = append(declarations, ReplicatedTableDeclaration{Table: "services__adjacency", CreateTable: "CREATE TABLE services__adjacency (origin BIGINT PRIMARY KEY)"})
		} else {
			// Online DDL places the relation with the edge table.
			placement.Colocated = true
			pendingPlacement = placement
		}
	}
	parts := graphCatalog{cfg: cfg, endpoints: endpoints, descriptors: descriptors, profiles: profiles, declarations: declarations, indexes: indexes,
		placement: pendingPlacement, profile: pendingProfile}
	snap := parts.snapshot(t, 5)
	holder, _, exec, coord, _ := openLiveRF3BundleGateway(t, tls, domain, gatewayNode, auth, snap)
	backend := &PostgreSQLBackend{Executor: exec, Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return auth, nil }, DistributedTxn: coord}
	db, err := backend.OpenSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db, holder, parts
}

func liveExec(t testing.TB, db vibedb.DB, sql string) {
	t.Helper()
	if _, err := db.Exec(t.Context(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// Interrupt a real read at its validation barrier or remove a required group.
type graphFault struct {
	ReplicatedRoundTripper
	failBarrier   bool
	barriers      atomic.Int32
	floored       atomic.Int32
	strong        atomic.Int32
	vertices      atomic.Int32
	beforeBarrier func()
	missing       distribution.ShardID
	continuations atomic.Int32
}

func (f *graphFault) DoReplicated(ctx context.Context, ep ReplicatedEndpoint, r *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	if r.Operation == shardservice.ReplicatedReadBarrier {
		f.barriers.Add(1)
	}
	if f.failBarrier && r.Operation == shardservice.ReplicatedReadBarrier {
		return nil, ErrReplicatedDial
	}
	if r.Operation == shardservice.ReplicatedReadBarrier && f.beforeBarrier != nil {
		run := f.beforeBarrier
		f.beforeBarrier = nil
		run()
	}
	if r.Operation == shardservice.ReplicatedQueryLeader {
		inner, err := shardservice.DecodeRequest(bytes.NewReader(r.Query))
		if err != nil {
			return nil, err
		}
		if inner.GraphRead.Present() && inner.GraphRead.Source == 0 {
			f.vertices.Add(1)
		}
		if inner.GraphRead.Source != 0 && inner.ReadPolicy == shardservice.ReadStrong && inner.ReadAppliedFloor == 0 {
			f.strong.Add(1)
		}
		if inner.GraphRead.Present() && inner.ReadAppliedFloor != 0 {
			f.floored.Add(1)
		}
		if len(inner.GraphRead.Start) > 0 {
			f.continuations.Add(1)
		}
		if inner.Shard == f.missing {
			return nil, ErrReplicatedDial
		}
	}
	return f.ReplicatedRoundTripper.DoReplicated(ctx, ep, r)
}

// Choose service IDs on opposite owners so both probes are necessary.
func splitServices(t testing.TB, db *SQLSession) (int, int) {
	t.Helper()
	var e *replicatedTableResolvePrep
	if db.session.liveGraphs != nil && db.session.liveGraphs.plan.edge.manifest != nil {
		e = &db.session.liveGraphs.plan.edge
	} else {
		prep, ok := db.session.backend.Executor.catalog.Current().replicatedTableResolvePrepFor([]byte("services"))
		if !ok || prep.manifest == nil {
			t.Fatal("services route unavailable")
		}
		e = &prep
	}
	var left, right int
	for n := 1; n <= 256; n++ {
		v, err := distribution.NewNumber(strconv.Itoa(n))
		if err != nil {
			t.Fatal(err)
		}
		point, err := e.mapper.PointFor([]distribution.Scalar{v})
		if err != nil {
			t.Fatal(err)
		}
		dest, ok := e.manifest.ResolvePointTarget(point)
		if !ok {
			t.Fatal("unroutable edge")
		}
		if dest.Shard == "left" {
			left = n
		} else {
			right = n
		}
		if left != 0 && right != 0 {
			return left, right
		}
	}
	t.Fatal("no split")
	return 0, 0
}

// Exercise PostgreSQL's extended protocol against a transactional gateway
// without a separate autocommit writer. It normally wraps Execute in BEGIN.
func liveWirePath(t *testing.T, db *SQLSession) func(string, string) {
	t.Helper()
	server, err := pgwire.NewServerWithBackend(db.session.backend, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	c := openSQLDiagnosticWireSession(t, server)
	wireRequireOK(t, c.extendedQuery(t, liveRail), 'I')
	typedProtocolPipeline(c.conn, wireParseFrame("path", "SELECT graph_distance('rail',$1,$2)"), typedProtocolFrame('S', nil))
	wireRequireOK(t, sqlDiagnosticProtocolMessages(t, c.conn, c.reader), 'I')
	exec := func(to string) map[byte][][]byte {
		typedProtocolPipeline(c.conn, wireExtendedBindParamsFrame("", "path", [][]byte{[]byte("0"), []byte(to)}),
			wireExecuteFrame("", 0), typedProtocolFrame('S', nil))
		return sqlDiagnosticProtocolMessages(t, c.conn, c.reader)
	}
	wireRequireOK(t, c.query(t, "BEGIN"), 'T')
	if code := wireErrorSQLState(t, exec("3")); code != "25001" {
		t.Fatalf("explicit transaction SQLSTATE %s", code)
	}
	wireRequireOK(t, c.query(t, "ROLLBACK"), 'I')
	return func(to, want string) {
		t.Helper()
		msg := exec(to)
		wireRequireOK(t, msg, 'I')
		rows := wireRows(t, msg)
		if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != want {
			t.Fatalf("wire path to %s returned %v, want %s", to, rows, want)
		}
	}
}

func TestLiveRF3Graph(t *testing.T) {
	db, _ := openLiveGraph(t)
	ctx := t.Context()
	liveExec(t, db, liveRail)
	liveExec(t, db, "INSERT INTO cities (id,label) VALUES (0,'A'),(2,'B'),(3,'C'),(4294967295,'D')")
	left, right := splitServices(t, db)
	liveExec(t, db, fmt.Sprintf("INSERT INTO services (id,origin,destination) VALUES (%d,0,2),(%d,2,3),(300,3,0)", left, right))
	p, err := db.Prepare(ctx, liveDistance)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	check := func(from, to, want int64) {
		t.Helper()
		var rows vibedb.Cursor
		if err := p.QueryInto(ctx, []any{from, to}, &rows); err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		if !rows.Next() {
			t.Fatal("no row")
		}
		if got, ok := rows.Cell(0).Int64(); want < 0 && !rows.Cell(0).IsNull() || want >= 0 && (!ok || got != want) {
			t.Fatalf("%d -> %d got %d,%t want %d", from, to, got, ok, want)
		}
	}
	check(0, 3, 2)
	wirePath := liveWirePath(t, db)
	wirePath("3", "2")
	check(9, 9, -1)
	check(4294967295, 4294967295, 0)
	g := db.session.liveGraphs
	original := g.data
	fault := &graphFault{ReplicatedRoundTripper: original.client}
	g.data, err = NewReplicatedExecutor(fault, 1, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	other, err := db.session.backend.OpenSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	fault.beforeBarrier = func() { liveExec(t, other, "INSERT INTO cities (id,label) VALUES (8,'E')") }
	var rejected vibedb.Cursor
	if err := p.QueryInto(ctx, []any{0, 3}, &rejected); !errors.Is(err, driver.ErrTransactionConflict) || fault.beforeBarrier != nil {
		t.Fatalf("mixed reads: %v", err)
	}
	fault.missing = "right"
	if err := p.QueryInto(ctx, []any{0, 3}, &rejected); err == nil {
		t.Fatal("missing edge owner reported as unreachable")
	}
	g.data = original
	check(0, 3, 2)
	if err := db.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := p.QueryInto(ctx, []any{0, 3}, &rejected); err == nil {
		t.Fatal("ignored pending transaction")
	}
	if err := db.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	liveExec(t, db, fmt.Sprintf("UPDATE services SET destination=4294967295 WHERE id=%d", right))
	check(0, 3, -1)
	check(0, 4294967295, 2)
	wirePath("4294967295", "2")
	liveExec(t, db, fmt.Sprintf("DELETE FROM services WHERE id=%d", left))
	check(0, 4294967295, -1)
	wirePath("4294967295", "<NULL>")
	var rows vibedb.Cursor
	if err := db.QueryInto(ctx, "SELECT graph_node_count('rail'),graph_reachable('rail',2,4294967295)", nil, &rows); err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal("no count")
	}
	if n, ok := rows.Cell(0).Int64(); !ok || n != 5 {
		t.Fatal(n, ok)
	}
	if yes, ok := rows.Cell(1).Bool(); !ok || !yes {
		t.Fatal(yes, ok)
	}
	rows.Close()
	if err := other.QueryInto(ctx, liveDistance, []any{2, int64(4294967295)}, &rows); err == nil {
		t.Fatal("session graph leaked")
	}
	// Reuse the native wire client against the same three live groups.
	a, b := net.Pipe()
	done := make(chan error, 1)
	go func() { done <- vibedb.ServeRemote(context.Background(), a, other) }()
	remote, err := vibedb.OpenRemote(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	liveExec(t, remote, liveRail)
	if err := remote.QueryInto(ctx, liveDistance, []any{2, int64(4294967295)}, &rows); err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal("no remote row")
	}
	if got, ok := rows.Cell(0).Int64(); !ok || got != 1 {
		t.Fatal(got, ok)
	}
	rows.Close()
	remote.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// Force a continuation across TLS. The only useful edge follows 48
	// parallel self loops on the same owner. The first page fills exactly.
	var batch strings.Builder
	batch.WriteString("INSERT INTO services (id,origin,destination) VALUES ")
	for id, n := 400, 0; n < 49 && id < 2000; id++ {
		v, err := distribution.NewNumber(strconv.Itoa(id))
		if err != nil {
			t.Fatal(err)
		}
		point, err := g.plan.edge.mapper.PointFor([]distribution.Scalar{v})
		if err != nil {
			t.Fatal(err)
		}
		owner, ok := g.plan.edge.manifest.ResolvePointTarget(point)
		if !ok {
			t.Fatal("owner")
		}
		if owner.Shard != "left" {
			continue
		}
		if n != 0 {
			batch.WriteByte(',')
		}
		dst := int64(8)
		if n == 48 {
			dst = 4294967295
		}
		fmt.Fprintf(&batch, "(%d,8,%d)", id, dst)
		n++
	}
	liveExec(t, db, batch.String())
	fault.missing = ""
	g.data, err = NewReplicatedExecutor(fault, 1, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetIntermediateLimit(g.plan.routeBytes + 1024); err != nil {
		t.Fatal(err)
	}
	check(8, 4294967295, 1)
	if fault.continuations.Load() == 0 {
		t.Fatal("no resume request")
	}
	if err := db.SetIntermediateLimit(0); err != nil {
		t.Fatal(err)
	}
	g.data = original
	liveExec(t, db, "DROP PROPERTY GRAPH rail")
	if err := p.QueryInto(ctx, []any{0, 3}, &rows); err == nil {
		t.Fatal("dropped graph is still accessible")
	}
}

func BenchmarkLiveRF3Graph(b *testing.B) {
	db, _ := openLiveGraph(b)
	liveExec(b, db, liveRail)
	liveExec(b, db, "INSERT INTO cities (id,label) VALUES (0,'A'),(2,'B'),(3,'C')")
	left, right := splitServices(b, db)
	liveExec(b, db, fmt.Sprintf("INSERT INTO services (id,origin,destination) VALUES (%d,0,2),(%d,2,3)", left, right))
	ctx := b.Context()
	p, err := db.Prepare(ctx, liveDistance)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	var rows vibedb.Cursor
	args := []any{0, 3}
	run := func() {
		if err := p.QueryInto(ctx, args, &rows); err != nil {
			b.Fatal(err)
		}
		if !rows.Next() {
			b.Fatal("no row")
		}
		if v, ok := rows.Cell(0).Int64(); !ok || v != 2 {
			b.Fatal(v, ok)
		}
		rows.Close()
	}
	run()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		run()
	}
}

func publishPersistentRail(t testing.TB, holder *CatalogHolder) {
	t.Helper()
	cur := holder.Current()
	set, err := newCatalogPropertyGraphs([]persistedCatalogPropertyGraph{{
		Name:     "rail",
		Vertices: "cities",
		Edges:    "services",
		Source:   "/origin",
		Target:   "/destination",
	}})
	if err != nil {
		t.Fatal(err)
	}
	next := cur.withCatalogPropertyGraphs(set, cur.Generation()+1)
	if !holder.Publish(next) {
		t.Fatal("failed to publish catalog with persistent property graph")
	}
}

func TestLiveRF3PersistentPropertyGraph(t *testing.T) {
	db, holder := openLiveGraph(t)
	publishPersistentRail(t, holder)
	liveExec(t, db, "INSERT INTO cities (id,label) VALUES (0,'A'),(2,'B'),(3,'C')")
	left, right := splitServices(t, db)
	liveExec(t, db, fmt.Sprintf("INSERT INTO services (id,origin,destination) VALUES (%d,0,2),(%d,2,3)", left, right))

	// Query persistent graph directly without CREATE TEMP.
	if got := liveQueryRow(t, db, "SELECT graph_distance('rail', 0, 3)"); got != "2|" {
		t.Fatalf("persistent graph_distance = %s, want 2|", got)
	}
	// Shared Snapshot plan cache: second query hits cached liveGraphPlan.
	snap := holder.Current()
	if cached := snap.graphPlans.Load(); cached == nil || len(cached.ready) == 0 || !cached.ready[0] {
		t.Fatal("expected Snapshot.graphPlans cache to be populated after lookup")
	}
	// Fresh session sees persistent graph immediately without CREATE TEMP.
	s2, err := db.session.backend.NewSession(t.Context(), pgwire.SessionIdentity{Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	p, err := s2.Prepare(t.Context(), "SELECT graph_distance('rail', 0, 3)")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var rows pgwire.BackendRows
	if err := p.QueryInto(t.Context(), nil, &rows); err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal("missing row from fresh session")
	}
	if v, ok := rows.Cell(0).Int64(); !ok || v != 2 {
		t.Fatalf("fresh session graph_distance = %d,%t, want 2", v, ok)
	}
	_ = rows.Close()

	// Creating a TEMP graph in the same session after querying a persistent graph
	// must not panic on a nil names map, must shadow the persistent graph, and
	// dropping the TEMP graph must uncover the persistent graph again.
	liveExec(t, db, `CREATE TEMP PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services WHERE origin = 999 SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)`)
	if got := liveQueryRow(t, db, "SELECT graph_distance('rail', 0, 3)"); got != "null|" {
		t.Fatalf("shadowed temp graph_distance = %s, want null|", got)
	}
	liveExec(t, db, `DROP PROPERTY GRAPH rail`)
	if got := liveQueryRow(t, db, "SELECT graph_distance('rail', 0, 3)"); got != "2|" {
		t.Fatalf("uncovered persistent graph_distance = %s, want 2|", got)
	}
}

func BenchmarkLiveRF3PersistentGraph(b *testing.B) {
	db, holder := openLiveGraph(b)
	publishPersistentRail(b, holder)
	liveExec(b, db, "INSERT INTO cities (id,label) VALUES (0,'A'),(2,'B'),(3,'C')")
	left, right := splitServices(b, db)
	liveExec(b, db, fmt.Sprintf("INSERT INTO services (id,origin,destination) VALUES (%d,0,2),(%d,2,3)", left, right))
	ctx := b.Context()
	p, err := db.Prepare(ctx, liveDistance)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	var rows vibedb.Cursor
	args := []any{0, 3}
	run := func() {
		if err := p.QueryInto(ctx, args, &rows); err != nil {
			b.Fatal(err)
		}
		if !rows.Next() {
			b.Fatal("no row")
		}
		if v, ok := rows.Cell(0).Int64(); !ok || v != 2 {
			b.Fatal(v, ok)
		}
		rows.Close()
	}
	run()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		run()
	}
}

func liveAirport(t testing.TB, authority bool) *SQLSession {
	db, _ := openGraphWithEdges(t, airportEdges, authority)
	liveExec(t, db, liveRail)
	liveExec(t, db, "INSERT INTO cities (id,label) VALUES (1,'Harbor'),(2,'Market'),(3,'Central'),(4,'Airport')")
	a, b := splitServices(t, db)
	liveExec(t, db, fmt.Sprintf("INSERT INTO services (id,origin,destination,minutes,mode) VALUES (%d,1,2,4,'metro'),(%d,2,3,4,'metro'),(300,3,4,4,'metro'),(301,1,4,25,'ferry')", a, b))
	return db
}

var airportEdges = strings.TrimSuffix(liveEdges, ")") + ", minutes INTEGER NOT NULL, mode TEXT NOT NULL)"

const airportSQL = "SELECT graph_path('rail',1,4,'minutes','mode',?),graph_cost('rail',1,4,'minutes','mode',?)"

func TestLiveRF3Route(t *testing.T) {
	db := liveAirport(t, false)
	ctx := t.Context()
	p, err := db.Prepare(ctx, airportSQL)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	check := func(mode, path string, cost int64) {
		t.Helper()
		var rows vibedb.Cursor
		if err := p.QueryInto(ctx, []any{mode, mode}, &rows); err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		if !rows.Next() || string(rows.Cell(0).JSON()) != path {
			t.Fatal(rows.Cell(0).String(), path)
		}
		if n, ok := rows.Cell(1).Int64(); cost < 0 && !rows.Cell(1).IsNull() || cost >= 0 && (!ok || n != cost) {
			t.Fatal(n, cost)
		}
	}
	check("metro", "[1,2,3,4]", 12)
	g := db.session.liveGraphs
	original := g.data
	g.data, err = NewReplicatedExecutor(&graphFault{ReplicatedRoundTripper: original.client, failBarrier: true}, 1, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var denied vibedb.Cursor
	if err = p.QueryInto(ctx, []any{"metro", "metro"}, &denied); err == nil {
		denied.Close()
		t.Fatal("served a remembered route without a fresh barrier")
	}
	g.data = original
	check("metro", "[1,2,3,4]", 12)
	// A changed filter must issue new probes under the freshly checked cut.
	counted := &graphFault{ReplicatedRoundTripper: original.client}
	g.data, err = NewReplicatedExecutor(counted, 1, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	check("ferry", "[1,4]", 25)
	if counted.barriers.Load() != 1 || counted.strong.Load() != 2 || counted.floored.Load() != 0 || counted.vertices.Load() != 0 {
		t.Fatalf("changing route: barriers=%d strong=%d floored probes=%d vertex probes=%d", counted.barriers.Load(), counted.strong.Load(), counted.floored.Load(), counted.vertices.Load())
	}
	for _, mode := range []string{"metro", "ferry"} {
		before := counted.floored.Load()
		barriers := counted.barriers.Load()
		if mode == "metro" {
			check(mode, "[1,2,3,4]", 12)
		} else {
			check(mode, "[1,4]", 25)
		}
		if counted.strong.Load() != 2 || counted.floored.Load() != before || counted.barriers.Load() != barriers+3 {
			t.Fatalf("mode=%s barriers=%d probes=%d prior=%d", mode, counted.barriers.Load()-barriers, counted.floored.Load()-before, g.answer.prior)
		}
	}
	// Force a new multi-hop walk. Each later hop must read both owners
	// at the original floor, even if one of them has no outgoing edges.
	g.answer.prior = 0
	counted.missing = g.plan.groups[g.plan.edgeBase].Shard
	if err := p.QueryInto(ctx, []any{"metro", "metro"}, &denied); err == nil {
		denied.Close()
		t.Fatal("served a route with an unavailable edge owner")
	}
	counted.missing = ""
	before, strong := counted.barriers.Load(), counted.strong.Load()
	check("metro", "[1,2,3,4]", 12)
	if counted.barriers.Load() != before+1 || counted.strong.Load() != strong+2 || counted.floored.Load() != 4 || counted.vertices.Load() != 0 {
		t.Fatalf("multi-hop: barriers=%d strong=%d floored=%d vertex=%d", counted.barriers.Load()-before, counted.strong.Load()-strong, counted.floored.Load(), counted.vertices.Load())
	}
	// Shrinking the budget must release the lanes and use serial pages.
	if err := db.SetIntermediateLimit(g.plan.routeBytes + 8192); err != nil {
		t.Fatal(err)
	}
	g.answer.prior = 0
	before = counted.barriers.Load()
	check("ferry", "[1,4]", 25)
	if counted.barriers.Load() != before+3 || g.answer.lanes[g.plan.edgeBase] != nil {
		t.Fatal("parallel lanes retained under reduced statement budget")
	}
	if err := db.SetIntermediateLimit(0); err != nil {
		t.Fatal(err)
	}
	g.data = original
	check("bus", "null", -1)
	// Ferry is no longer the most recent answer. Mutating a single
	// owner must invalidate every route that depended on the old cut.
	liveExec(t, db, "UPDATE services SET minutes=26 WHERE id=301")
	check("ferry", "[1,4]", 26)
	check("metro", "[1,2,3,4]", 12)
	liveExec(t, db, "UPDATE services SET minutes=25 WHERE id=301")
	check("ferry", "[1,4]", 25)
	server, err := pgwire.NewServerWithBackend(db.session.backend, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	c := openSQLDiagnosticWireSession(t, server)
	wireRequireOK(t, c.extendedQuery(t, liveRail), 'I')
	msg := c.extendedQuery(t, "SELECT graph_path('rail',1,4,'minutes','mode','metro'),graph_cost('rail',1,4,'minutes')")
	wireRequireOK(t, msg, 'I')
	if got := wireRows(t, msg); len(got) != 1 || len(got[0]) != 2 || got[0][0] != "[1,2,3,4]" || got[0][1] != "12" {
		t.Fatal(got)
	}
	a, b := splitServices(t, db)
	liveExec(t, db, "CREATE TEMP PROPERTY GRAPH short_legs VERTEX TABLES (cities) EDGE TABLES (services WHERE mode IN ('metro','bus') AND minutes <= 10 SOURCE KEY (origin) REFERENCES cities DESTINATION KEY (destination) REFERENCES cities)")
	edges := func(name, want string) {
		t.Helper()
		var rows vibedb.Cursor
		if err := db.QueryInto(ctx, "SELECT graph_path('"+name+"',1,4,'minutes'),graph_edges('"+name+"',1,4,'minutes')", nil, &rows); err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		if !rows.Next() || string(rows.Cell(1).JSON()) != want {
			t.Fatal(rows.Cell(1).String(), want)
		}
	}
	edges("short_legs", fmt.Sprintf("[%d,%d,300]", a, b))
	edges("rail", fmt.Sprintf("[%d,%d,300]", a, b))
	edges("rail", fmt.Sprintf("[%d,%d,300]", a, b))
	liveExec(t, db, fmt.Sprintf("UPDATE services SET destination=3,minutes=10,mode='bus' WHERE id=%d", a))
	edges("rail", fmt.Sprintf("[%d,300]", a))
	edges("short_legs", fmt.Sprintf("[%d,300]", a))
	check("metro", "null", -1)
	var rows vibedb.Cursor
	if err := db.QueryInto(ctx, "SELECT graph_path('rail',1,4,'minutes'),graph_cost('rail',1,4,'minutes'),graph_path('rail',1,4)", nil, &rows); err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() || string(rows.Cell(0).JSON()) != "[1,3,4]" || string(rows.Cell(1).JSON()) != "14" || string(rows.Cell(2).JSON()) != "[1,4]" {
		t.Fatal("wrong weekend route")
	}
	rows.Close()

	// Put the only matching airport departure after more than one 2 KiB
	// page of self loops. The continuation must keep the original floor.
	var batch strings.Builder
	batch.WriteString("INSERT INTO services (id,origin,destination,minutes,mode) VALUES ")
	for id := 1000; id < 1400; id++ {
		fmt.Fprintf(&batch, "(%d,1,1,1,'night'),", id)
	}
	batch.WriteString("(1400,1,4,10,'night')")
	liveExec(t, db, batch.String())
	check("ferry", "[1,4]", 25)
	g.data, err = NewReplicatedExecutor(counted, 1, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { g.data = original }()
	prev := counted.continuations.Load()
	strong = counted.strong.Load()
	check("night", "[1,4]", 10)
	if counted.continuations.Load() == prev || counted.strong.Load() != strong+2 {
		t.Fatal("expected a strong first page per owner followed by a continuation")
	}
}

func BenchmarkLiveRF3Route(b *testing.B) {
	benchmarkRF3Route(b, false, false)
}
func BenchmarkLiveRF3RouteAuthority(b *testing.B)         { benchmarkRF3Route(b, true, false) }
func BenchmarkLiveRF3RouteChanging(b *testing.B)          { benchmarkRF3Route(b, false, true) }
func BenchmarkLiveRF3RouteChangingAuthority(b *testing.B) { benchmarkRF3Route(b, true, true) }
func BenchmarkLiveRF3RouteSearch(b *testing.B)            { benchmarkRF3RouteMode(b, false, true, true) }
func BenchmarkLiveRF3RouteSearchAuthority(b *testing.B)   { benchmarkRF3RouteMode(b, true, true, true) }
func benchmarkRF3Route(b *testing.B, authority, changing bool) {
	benchmarkRF3RouteMode(b, authority, changing, false)
}
func benchmarkRF3RouteMode(b *testing.B, authority, changing, search bool) {
	db := liveAirport(b, authority)
	ctx := b.Context()
	p, err := db.Prepare(ctx, airportSQL)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	var rows vibedb.Cursor
	args := []any{"metro", "metro"}
	run := func() {
		want, minutes := "[1,2,3,4]", int64(12)
		if changing {
			// Drop older answers so each alternating filter has to search.
			// Keep the most recent answer for endpoint and floor revalidation.
			if search {
				db.session.liveGraphs.answer.prior = 0
			}
			if args[0] == "metro" {
				args[0], args[1] = "ferry", "ferry"
				want, minutes = "[1,4]", 25
			} else {
				args[0], args[1] = "metro", "metro"
			}
		}
		if err := p.QueryInto(ctx, args, &rows); err != nil {
			b.Fatal(err)
		}
		if !rows.Next() || string(rows.Cell(0).Payload()) != want {
			b.Fatal("bad path")
		}
		if n, ok := rows.Cell(1).Int64(); !ok || n != minutes {
			b.Fatal(n)
		}
		if err := rows.Close(); err != nil {
			b.Fatal(err)
		}
	}
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

// The fixture never restarts or suspends. This clock is for comparing
// real quorum exchanges in a single process, not deployment qualification.
type graphBenchClock struct{ start time.Time }

func (c graphBenchClock) Now() (time.Duration, error) { return time.Since(c.start), nil }
func configureGraphAuthority(t testing.TB, members [3]*raftmember.Runtime) {
	policy := raftauthority.ReadAuthorityPolicy{Enabled: true, PolicyVersion: 1, MaxGrant: time.Second, ClockRatePPM: 100000, RoundingMargin: time.Millisecond, Voters: []uint64{1, 2, 3}}
	var boots [3]uint64
	for i, m := range members {
		boots[i] = 1
		if m != nil {
			boots[i] = m.Identity().NodeIncarnation
		}
		policy.Capabilities = append(policy.Capabilities, raftauthority.VoterCapability{MemberID: uint64(i + 1), PolicyVersion: 1, Enabled: true})
	}
	for _, m := range members {
		if m == nil {
			continue
		}
		clock, err := raftauthority.NewQualifiedElapsedClock()
		if err != nil {
			clock = graphBenchClock{time.Now()}
		}
		if err := m.ConfigureReadAuthority(raftmember.ReadAuthorityOptions{Policy: policy, Clock: raftauthority.NewCheckedClock(clock), LeaderIncarnation: func(id uint64) (uint64, bool, error) {
			if id == 0 || id > 3 {
				return 0, false, nil
			}
			return boots[id-1], true, nil
		}}); err != nil {
			t.Fatal(err)
		}
	}
}
