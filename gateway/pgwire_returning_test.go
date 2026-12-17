package gateway

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestPostgresWriteStatementReturningProjection(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	image := []byte(`{"id":"k1","n":42}`)
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return serviceauthz.Authority{Node: rafttransport.NodeID{1}, Generation: 1}, nil
		},
		Write: func(_ context.Context, _ serviceauthz.Authority, q Query) (*Result, error) {
			return &Result{
				Kind:          shardservice.ResponseCompletion,
				RowsAffected:  1,
				ReturningDocs: [][]byte{image},
			}, nil
		},
	}
	session, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{User: "local"})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer session.Close()

	stmt, err := session.Prepare(context.Background(), `INSERT INTO messages (id, n) VALUES ('k1', 42) RETURNING id, n + 1 AS next_n`)
	if err != nil {
		t.Fatalf("Prepare RETURNING: %v", err)
	}
	defer stmt.Close()
	if !stmt.ReturnsRows() {
		t.Fatal("expected ReturnsRows() == true")
	}
	cols := stmt.Columns()
	if len(cols) != 2 || cols[0] != "id" || cols[1] != "next_n" {
		t.Fatalf("Columns = %v, want [id next_n]", cols)
	}
	var rows pgwire.BackendRows
	if err := stmt.QueryInto(context.Background(), nil, &rows); err != nil {
		t.Fatalf("QueryInto RETURNING: %v", err)
	}
	defer rows.Close()
	// A second result must not recycle a workspace borrowed by the first.
	for _, key := range []string{"k2", "k3"} {
		image = []byte(fmt.Sprintf(`{"id":"%s","n":11}`, key))
		var other pgwire.BackendRows
		if err := stmt.QueryInto(t.Context(), nil, &other); err != nil {
			t.Fatal(err)
		}
		if !other.Next() || string(other.Cell(0).AppendJSON(nil)) != fmt.Sprintf("%q", key) || other.Next() {
			t.Fatalf("unexpected second result for %q", key)
		}
		if err := other.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if !rows.Next() {
		t.Fatal("expected 1 returning row")
	}
	gotID := string(rows.Cell(0).AppendJSON(nil))
	gotNext := string(rows.Cell(1).AppendJSON(nil))
	if gotID != `"k1"` || (gotNext != `43` && gotNext != `4.3e1`) {
		t.Fatalf("got (%s, %s), want (\"k1\", 43)", gotID, gotNext)
	}
	if rows.Next() {
		t.Fatal("expected only 1 returning row")
	}
	_ = driver.SessionIdle
}

func TestPostgresStandaloneReturningWithUniqueGlobalIndex(t *testing.T) {
	// Build a table `users (id INT PRIMARY KEY, email TEXT UNIQUE)` backed by a
	// global unique index relation `users_email`, with BOTH Write (replicated
	// SQL transaction path) AND DistributedTxn (which rejects global-index writes
	// with ErrGlobalIndexMaintenanceUnsupported, matching production).
	config, endpoints, baseDesc, baseProf := testReplicatedTableInput(t)
	usersManifest, err := distribution.NewManifest("users-data", 1, []distribution.Shard{{
		ID: "all", AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"peer-a", "peer-b", "peer-c"},
		Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	idxManifest, err := distribution.NewManifest("users-email", 1, []distribution.Shard{{
		ID: "all", AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"idx-a", "idx-b", "idx-c"},
		Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for i, letter := range []string{"a", "b", "c"} {
		endpoints[distribution.EndpointID("idx-"+letter)] = fmt.Sprintf("127.0.0.1:%d", 16100+i)
		endpoints[distribution.EndpointID("idx-native-"+letter)] = fmt.Sprintf("127.0.0.1:%d", 16200+i)
		endpoints[distribution.EndpointID("idx-control-"+letter)] = fmt.Sprintf("127.0.0.1:%d", 16300+i)
	}
	config.Distributions = []distribution.DistributionSpec{
		{Name: "users-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		{Name: "users-email", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
	}
	config.Manifests = []*distribution.Manifest{usersManifest, idxManifest}
	config.Placements = []distribution.TablePlacement{
		{Table: "users", Distribution: "users-data", Columns: []string{"/id"}},
		{Table: "users_email", Distribution: "users-email", Columns: []string{"/email"}},
	}
	usersDesc := baseDesc
	usersDesc.Distribution = "users-data"
	usersDesc.Shard = "all"
	usersDesc.AllocationGeneration = 1
	usersDesc.Command.RoutingVersion = 1
	usersDesc.Command.OwnershipEpoch = 1
	usersDesc.Group.GroupID[0] = 0x31
	usersDesc.Group.ShardIncarnation[0] = 0x31

	idxDesc := baseDesc
	idxDesc.Replicas = append([]ReplicatedReplicaDescriptor(nil), baseDesc.Replicas...)
	idxDesc.Distribution = "users-email"
	idxDesc.Shard = "all"
	idxDesc.AllocationGeneration = 1
	idxDesc.Command.RoutingVersion = 1
	idxDesc.Command.OwnershipEpoch = 1
	idxDesc.Group.GroupID[0] = 0x32
	idxDesc.Group.ShardIncarnation[0] = 0x32
	for i, letter := range []string{"a", "b", "c"} {
		idxDesc.Replicas[i].Endpoint = distribution.EndpointID("idx-" + letter)
		idxDesc.Replicas[i].NativeEndpoint = distribution.EndpointID("idx-native-" + letter)
		idxDesc.Replicas[i].ControlEndpoint = distribution.EndpointID("idx-control-" + letter)
		idxDesc.Replicas[i].StoreID[0] += 40
	}

	usersProf := baseProf
	usersProf.Table = "users"
	usersProf.Relation = 1
	usersProf.PrimaryKeys = []string{"/id"}
	idxProf := baseProf
	idxProf.Table = "users_email"
	idxProf.Relation = 2
	idxProf.PrimaryKeys = []string{"/email"}

	indexes := []IndexDescriptor{{
		IndexID: 1, Incarnation: 1, Table: "users", Name: "users_email_key",
		Relation: "users_email", Paths: []string{"/email"},
		LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"},
		Flags: IndexGlobal | IndexUnique | IndexOrdered, Lifecycle: IndexReady,
	}}
	decls := []ReplicatedTableDeclaration{
		{Table: "users", CreateTable: `CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT)`},
		{Table: "users_email", CreateTable: `CREATE TABLE users_email (email TEXT PRIMARY KEY)`},
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, 1, indexes, nil,
		[]ReplicatedShardDescriptor{usersDesc, idxDesc},
		[]ReplicatedTableProfile{usersProf, idxProf},
		decls,
	)
	if err != nil {
		t.Fatal(err)
	}

	cluster := &rf3DMLCluster{
		t:          t,
		snapshot:   snap,
		routes:     make(map[raftmember.GroupKey]ReplicatedRoute),
		servers:    make(map[raftmember.GroupKey]*shardservice.Server),
		owners:     make(map[raftmember.GroupKey]shardservice.Ownership),
		kv:         make(map[raftmember.GroupKey]map[replication.RelationID]map[string][]byte),
		groupTable: make(map[raftmember.GroupKey]map[replication.RelationID]string),
	}
	for _, s := range []struct {
		dist distribution.DistributionName
		rel  replication.RelationID
		tbl  string
	}{
		{"users-data", 1, "users"},
		{"users-email", 2, "users_email"},
	} {
		route, ok := snap.ResolveReplicatedRoute(s.dist, "all", nil)
		if !ok {
			t.Fatalf("missing route for %s", s.dist)
		}
		cluster.routes[route.Group] = route
		cluster.kv[route.Group] = map[replication.RelationID]map[string][]byte{s.rel: make(map[string][]byte)}
		cluster.groupTable[route.Group] = map[replication.RelationID]string{s.rel: s.tbl}
		own := shardservice.Ownership{
			Distribution:         s.dist,
			Shard:                "all",
			AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
			Epoch:                distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
		}
		db := initializeTestShardStore(t, filepath.Join(t.TempDir(), s.tbl+".vdb"), own)
		srv, err := shardservice.NewServer(db, own, shardservice.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		for _, decl := range decls {
			resp, err := doShardServerRequest(context.Background(), srv, &shardservice.ShardRequest{
				SQL: decl.CreateTable, Distribution: own.Distribution, Shard: own.Shard,
				AllocationGeneration: own.AllocationGeneration, RoutingVersion: own.RoutingVersion,
				OwnershipEpoch: own.Epoch, ExecutionMode: shardservice.ExecutionReadWrite,
			})
			if err != nil || resp.Kind == shardservice.ResponseError {
				t.Fatalf("exec DDL %s: err=%v resp=%+v", decl.Table, err, resp)
			}
		}
		cluster.owners[route.Group] = own
		cluster.servers[route.Group] = srv
	}
	data, err := NewReplicatedExecutor(cluster, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cluster.data = data
	cluster.planner = NewExecutor(&ReplicatedSQLTransport{Executor: data}, NewCatalogHolder(snap), Options{})

	// Configure a DistributedTxn coordinator whose participant store refuses
	// global-index writes with ErrGlobalIndexMaintenanceUnsupported (0A000),
	// mirroring production ReplicatedShardParticipantStore.
	distAdapter := NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore())
	distAdapter.OnCommitSingleGroup = func(context.Context, uint64, uint64, hlc.Timestamp, hlc.Timestamp, [][]byte, []distributedtxn.WriteIntent) error {
		return ErrGlobalIndexMaintenanceUnsupported
	}
	distAdapter.OnStageIntents = func(context.Context, uint64, uint64, hlc.Timestamp, hlc.Timestamp, []distributedtxn.WriteIntent) error {
		return ErrGlobalIndexMaintenanceUnsupported
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: distAdapter,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}

	authority := serviceauthz.Authority{Node: rafttransport.NodeID{7}, Generation: 1}
	replicatedWriteCalls := 0
	server, err := pgwire.NewServerWithBackend(&PostgreSQLBackend{
		Executor: cluster.planner,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(ctx context.Context, auth serviceauthz.Authority, q Query) (*Result, error) {
			replicatedWriteCalls++
			authCtx, err := serviceauthz.WithAuthority(ctx, auth)
			if err != nil {
				return nil, err
			}
			targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
				authCtx, snap, []Query{q}, cluster.planner.profileFor(q.Class), data,
			)
			if err != nil {
				return nil, err
			}
			if !handled {
				return nil, ErrReplicatedSQLTransactionUnsupported
			}
			affected, err := cluster.applyTargets(targets)
			if err != nil {
				return nil, err
			}
			var retDocs [][]byte
			if len(targets) > 0 {
				retDocs = targets[0].ReturningDocs
			}
			return &Result{
				Kind:          shardservice.ResponseCompletion,
				RowsAffected:  affected,
				ReturningDocs: retDocs,
			}, nil
		},
		DistributedTxn: coord,
	}, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	c := openSQLDiagnosticWireSession(t, server)

	// 1. Standalone INSERT ... VALUES ... RETURNING on table with UNIQUE global index!
	insRows := wireRows(t, c.query(t, `INSERT INTO users (id, email) VALUES (1, 'alice@example.com'), (2, 'bob@example.com') RETURNING id, email`))
	if len(insRows) != 2 || insRows[0][0] != "1" || insRows[0][1] != `"alice@example.com"` || insRows[1][0] != "2" || insRows[1][1] != `"bob@example.com"` {
		t.Fatalf("INSERT ... RETURNING with UNIQUE global index = %v, want [[1 alice@example.com] [2 bob@example.com]]", insRows)
	}

	// 2. Standalone exact-PK UPDATE ... RETURNING on table with UNIQUE global index!
	updRows := wireRows(t, c.query(t, `UPDATE users SET email = 'alice2@example.com' WHERE id = 1 RETURNING id, email`))
	if len(updRows) != 1 || updRows[0][0] != "1" || updRows[0][1] != `"alice2@example.com"` {
		t.Fatalf("UPDATE ... RETURNING with UNIQUE global index = %v, want [[1 alice2@example.com]]", updRows)
	}

	// 3. Exact-PK UPDATE ... RETURNING matching 0 rows returns 0 rows cleanly!
	missRows := wireRows(t, c.query(t, `UPDATE users SET email = 'ghost@example.com' WHERE id = 999 RETURNING id, email`))
	if len(missRows) != 0 {
		t.Fatalf("missing-key UPDATE ... RETURNING = %v, want empty", missRows)
	}

	if replicatedWriteCalls != 3 {
		t.Fatalf("replicatedWriteCalls = %d, want 3 (all routed via replicated_sql_transaction.go)", replicatedWriteCalls)
	}
}
