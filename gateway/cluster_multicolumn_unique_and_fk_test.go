package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/schemainstall"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
)

func openLiveRF3BundleGateway(
	t testing.TB,
	tlsAuth *gatewayTLSAuthority,
	domain rafttransport.TrustDomain,
	gatewayNode rafttransport.NodeID,
	userAuth serviceauthz.Authority,
	snapshot *Snapshot,
) (*CatalogHolder, *ReplicatedExecutor, *Executor, *distributedtxn.InteractiveCoordinator, *pgwire.Server) {
	t.Helper()
	holder := NewCatalogHolder(snapshot)
	gatewayProfile := tlsAuth.profile(t, rafttransport.PeerIdentity{
		TrustDomain: domain, Node: gatewayNode,
	})
	dialer := &net.Dialer{}
	muxClient, err := NewAuthenticatedReplicatedClient(AuthenticatedReplicatedClientOptions{
		TLS:                      gatewayProfile,
		Dial:                     func(ctx context.Context, addr string) (net.Conn, error) { return dialer.DialContext(ctx, "tcp", addr) },
		HandshakeDeadline:        func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:           16,
		MaxPerEndpoint:           2,
		MaxIdlePerEndpoint:       2,
		MaxHandshakes:            8,
		MaxWaiters:               32,
		MaxIdleAge:               time.Minute,
		MaxLifetime:              time.Hour,
		MaxInFlightPerConnection: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = muxClient.Close() })

	replicatedExec, err := NewReplicatedExecutor(muxClient, 5, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	exec := NewExecutor(&ReplicatedSQLTransport{Executor: replicatedExec}, holder, Options{})
	participants, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:           holder,
		Executor:          replicatedExec,
		Authority:         userAuth,
		RecoveryAuthority: serviceauthz.Authority{Node: liveRF3InternalNode, Generation: 1},
		Tenant:            []byte("multicolumn-tenant"),
	})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Participants: participants,
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	server, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: exec,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return userAuth, nil
			},
			DistributedTxn: coord,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return holder, replicatedExec, exec, coord, server
}

func TestLiveRF3MultiColumnUniqueConstraintOnConflictAndIndexedRead(t *testing.T) {
	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{41, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{42, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x51}
	userNode := rafttransport.NodeID{0x61}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}

	boundary := distribution.KeyspacePoint{0x80}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}

	accountsDDL := `CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant_id TEXT, email TEXT, a TEXT, b TEXT, c TEXT, note TEXT)`
	globalRels := []clusterdriver.ReplicatedGlobalIndexRelation{
		{
			Relation:      2,
			Table:         "accounts__uq_tenant_email",
			IndexID:       101,
			Incarnation:   1,
			LocatorCount:  1,
			Unique:        true,
			KeyEncoding:   clusterdriver.ReplicatedRelationKeyCanonicalTuple,
			KeyArity:      2,
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			BucketBits:    distribution.DefaultVirtualBucketBits,
		},
		{
			Relation:      3,
			Table:         "accounts__uq_abc",
			IndexID:       102,
			Incarnation:   1,
			LocatorCount:  1,
			Unique:        true,
			KeyEncoding:   clusterdriver.ReplicatedRelationKeyCanonicalTuple,
			KeyArity:      3,
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			BucketBits:    distribution.DefaultVirtualBucketBits,
		},
	}

	left := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "accounts-data",
		shard:         "left",
		allocGen:      1,
		keyRange:      leftRange,
		baseTable:     "accounts",
		baseCreateSQL: accountsDDL,
		globalIndexes: globalRels,
		nodeBase:      0x10,
		groupSalt:     0x21,
		endpointPref:  "aleft",
	})
	right := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist:          "accounts-data",
		shard:         "right",
		allocGen:      2,
		keyRange:      rightRange,
		baseTable:     "accounts",
		baseCreateSQL: accountsDDL,
		globalIndexes: globalRels,
		nodeBase:      0x20,
		groupSalt:     0x22,
		endpointPref:  "aright",
	})

	manifest, err := distribution.NewManifest("accounts-data", 17, []distribution.Shard{
		{ID: "left", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"aleft-a", "aleft-b", "aleft-c"}, Range: leftRange},
		{ID: "right", AllocationGeneration: 2, Epoch: 11, Leaders: []distribution.EndpointID{"aright-a", "aright-b", "aright-c"}, Range: rightRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "accounts-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "accounts", Distribution: "accounts-data", Columns: []string{"/id"}},
			{Table: "accounts__uq_tenant_email", Distribution: "accounts-data", Columns: []string{"/tenant_id"}},
			{Table: "accounts__uq_abc", Distribution: "accounts-data", Columns: []string{"/a"}},
		},
		Manifests: []*distribution.Manifest{manifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"aleft-a":         "127.0.0.1:27101",
		"aleft-b":         "127.0.0.1:27102",
		"aleft-c":         "127.0.0.1:27103",
		"aleft-native-a":  left.rpcAddrs[0],
		"aleft-native-b":  left.rpcAddrs[1],
		"aleft-native-c":  left.rpcAddrs[2],
		"aleft-control-a": "127.0.0.1:27301",
		"aleft-control-b": "127.0.0.1:27302",
		"aleft-control-c": "127.0.0.1:27303",

		"aright-a":         "127.0.0.1:28101",
		"aright-b":         "127.0.0.1:28102",
		"aright-c":         "127.0.0.1:28103",
		"aright-native-a":  right.rpcAddrs[0],
		"aright-native-b":  right.rpcAddrs[1],
		"aright-native-c":  right.rpcAddrs[2],
		"aright-control-a": "127.0.0.1:28301",
		"aright-control-b": "127.0.0.1:28302",
		"aright-control-c": "127.0.0.1:28303",
	}
	uqTEProfile := left.profile
	uqTEProfile.Table = "accounts__uq_tenant_email"
	uqTEProfile.Relation = 2
	uqTEProfile.PrimaryKeys = []string{"/tenant_id"}
	uqABCProfile := left.profile
	uqABCProfile.Table = "accounts__uq_abc"
	uqABCProfile.Relation = 3
	uqABCProfile.PrimaryKeys = []string{"/a"}

	indexes := []IndexDescriptor{
		{
			IndexID:      101,
			Incarnation:  1,
			Table:        "accounts",
			Name:         "uq_tenant_email",
			Relation:     "accounts__uq_tenant_email",
			Paths:        []string{"/tenant_id", "/email"},
			LocatorPaths: []string{"/id"},
			PrimaryPaths: []string{"/id"},
			Flags:        IndexGlobal | IndexUnique | IndexOrdered,
			Lifecycle:    IndexReady,
		},
		{
			IndexID:      102,
			Incarnation:  1,
			Table:        "accounts",
			Name:         "uq_abc",
			Relation:     "accounts__uq_abc",
			Paths:        []string{"/a", "/b", "/c"},
			LocatorPaths: []string{"/id"},
			PrimaryPaths: []string{"/id"},
			Flags:        IndexGlobal | IndexUnique | IndexOrdered,
			Lifecycle:    IndexReady,
		},
	}
	decls := []ReplicatedTableDeclaration{
		{Table: "accounts", CreateTable: accountsDDL},
	}
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, indexes, nil,
		[]ReplicatedShardDescriptor{left.descriptor, right.descriptor},
		[]ReplicatedTableProfile{left.profile, uqTEProfile, uqABCProfile},
		decls,
	)
	if err != nil {
		t.Fatalf("NewSnapshotWithReplicatedTableMetadata: %v", err)
	}

	_, _, exec, coord, server := openLiveRF3BundleGateway(t, tlsAuth, domain, gatewayNode, userAuth, snapshot)
	var leftIDs, rightIDs []int
	dtx, err := exec.BeginDistributedTxInto(context.Background(), coord, sqldriver.TxOptions{ReadOnly: true}, new(DistributedTxWorkspace))
	if err != nil {
		t.Fatal(err)
	}
	for id := 1; len(leftIDs) < 8 || len(rightIDs) < 8; id++ {
		numScalar, _ := distribution.NewNumber(strconv.Itoa(id))
		_, shard, err := snapshot.routeTableScalar("accounts", numScalar)
		if err != nil {
			t.Fatal(err)
		}
		if shard == "left" && len(leftIDs) < 8 {
			leftIDs = append(leftIDs, id)
		} else if shard == "right" && len(rightIDs) < 8 {
			rightIDs = append(rightIDs, id)
		}
	}
	_ = dtx.Rollback(context.Background())

	c := openSQLDiagnosticWireSession(t, server)

	// 1. Insert distinct 2-col and 3-col tuples across left and right shards.
	wireRequireOK(t, c.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tenant_id, email, a, b, c, note) VALUES (%d, 't1', 'alice@x.com', 'a1', 'b1', 'c1', 'init1'), (%d, 't1', 'bob@x.com', 'a1', 'b1', 'c2', 'init2'), (%d, 't2', 'alice@x.com', 'a1', 'b2', 'c1', 'init3')`,
		leftIDs[0], rightIDs[0], rightIDs[1],
	)), 'I')

	// 2. Duplicate 2-col (tenant_id, email) across shards -> 23505!
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tenant_id, email, a, b, c, note) VALUES (%d, 't1', 'alice@x.com', 'a9', 'b9', 'c9', 'dup2')`,
		rightIDs[2],
	))); code != "23505" {
		t.Fatalf("duplicate 2-col UNIQUE SQLSTATE = %q, want 23505", code)
	}

	// 3. Duplicate 3-col (a, b, c) across shards -> 23505!
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tenant_id, email, a, b, c, note) VALUES (%d, 't9', 'z@x.com', 'a1', 'b1', 'c2', 'dup3')`,
		leftIDs[1],
	))); code != "23505" {
		t.Fatalf("duplicate 3-col UNIQUE SQLSTATE = %q, want 23505", code)
	}

	// 4. SQL NULLS DISTINCT: multiple ('t1', NULL), (NULL, 'alice@x.com'), and ('a1', 'b1', NULL) ALL succeed!
	wireRequireOK(t, c.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tenant_id, email, a, b, c, note) VALUES (%d, 't1', NULL, 'a1', 'b1', NULL, 'n1'), (%d, 't1', NULL, 'a1', 'b1', NULL, 'n2'), (%d, NULL, 'alice@x.com', NULL, 'b1', 'c1', 'n3'), (%d, NULL, 'alice@x.com', NULL, 'b1', 'c1', 'n4')`,
		leftIDs[2], rightIDs[2], leftIDs[3], rightIDs[3],
	)), 'I')

	// 5. Indexed equality reads prune via the 2-col and 3-col global unique indexes (NOT scatter!).
	authCtx, err := serviceauthz.WithAuthority(context.Background(), userAuth)
	if err != nil {
		t.Fatal(err)
	}
	res2, err := exec.Query(authCtx, Query{
		SQL:    `SELECT id, note FROM accounts WHERE tenant_id = ? AND email = ?`,
		Params: []shardservice.Param{shardservice.StringParam("t1"), shardservice.StringParam("bob@x.com")},
		Class:  ClassInteractive,
	})
	if err != nil {
		t.Fatalf("indexed 2-col query: %v", err)
	}
	if res2.RouteKind == distribution.RouteScatter || res2.Rows.Len() != 1 || string(shardtest.JSONRow(&res2.Rows, 0)[0].Bytes) != strconv.Itoa(rightIDs[0]) {
		t.Fatalf("2-col indexed read route=%v rows=%v, want non-scatter row id=%d", res2.RouteKind, res2.Rows, rightIDs[0])
	}
	res3, err := exec.Query(authCtx, Query{
		SQL:    `SELECT id, note FROM accounts WHERE a = ? AND b = ? AND c = ?`,
		Params: []shardservice.Param{shardservice.StringParam("a1"), shardservice.StringParam("b2"), shardservice.StringParam("c1")},
		Class:  ClassInteractive,
	})
	if err != nil {
		t.Fatalf("indexed 3-col query: %v", err)
	}
	if res3.RouteKind == distribution.RouteScatter || res3.Rows.Len() != 1 || string(shardtest.JSONRow(&res3.Rows, 0)[0].Bytes) != strconv.Itoa(rightIDs[1]) {
		t.Fatalf("3-col indexed read route=%v rows=%v, want non-scatter row id=%d", res3.RouteKind, res3.Rows, rightIDs[1])
	}

	// 6. Standalone ON CONFLICT (tenant_id, email) DO NOTHING and DO UPDATE ... RETURNING (including reversed column order!).
	stNothing := c.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tenant_id, email, note) VALUES (%d, 't1', 'alice@x.com', 'ignored'), (%d, 't3', 'new@x.com', 'fresh') ON CONFLICT (tenant_id, email) DO NOTHING RETURNING id, note`,
		rightIDs[4], leftIDs[4],
	))
	wireRequireOK(t, stNothing, 'I')
	if rows := wireRows(t, stNothing); len(rows) != 1 || rows[0][0] != strconv.Itoa(leftIDs[4]) || rows[0][1] != `"fresh"` {
		t.Fatalf("standalone ON CONFLICT (tenant_id, email) DO NOTHING rows = %v", rows)
	}
	stUpsert := c.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tenant_id, email, note) VALUES (%d, 't1', 'alice@x.com', 'upserted-1') ON CONFLICT (email, tenant_id) DO UPDATE SET note = EXCLUDED.note RETURNING id, tenant_id, email, note`,
		rightIDs[5],
	))
	wireRequireOK(t, stUpsert, 'I')
	if rows := wireRows(t, stUpsert); len(rows) != 1 || rows[0][0] != strconv.Itoa(leftIDs[0]) || rows[0][3] != `"upserted-1"` {
		t.Fatalf("standalone ON CONFLICT (email, tenant_id) DO UPDATE RETURNING rows = %v", rows)
	}

	// 7. UPDATE changing one column of the 2-col unique tuple frees old tuple and claims new tuple.
	wireRequireOK(t, c.query(t, fmt.Sprintf(`UPDATE accounts SET email = 'alice-moved@x.com' WHERE id = %d`, leftIDs[0])), 'I')
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(
		`UPDATE accounts SET email = 'alice-moved@x.com' WHERE id = %d`, rightIDs[0],
	))); code != "23505" {
		t.Fatalf("UPDATE colliding on 2-col UNIQUE SQLSTATE = %q, want 23505", code)
	}
	// Old tuple ('t1', 'alice@x.com') is now free!
	wireRequireOK(t, c.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tenant_id, email, note) VALUES (%d, 't1', 'alice@x.com', 'reclaimed')`, rightIDs[5],
	)), 'I')

	// 8. Interactive BEGIN ... ON CONFLICT (tenant_id, email) DO NOTHING / DO UPDATE ... RETURNING ... COMMIT.
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	txUpsert := c.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tenant_id, email, note) VALUES (%d, 't1', 'alice@x.com', 'tx-updated') ON CONFLICT (tenant_id, email) DO UPDATE SET note = EXCLUDED.note RETURNING id, note`,
		leftIDs[5],
	))
	wireRequireOK(t, txUpsert, 'T')
	if rows := wireRows(t, txUpsert); len(rows) != 1 || rows[0][0] != strconv.Itoa(rightIDs[5]) || rows[0][1] != `"tx-updated"` {
		t.Fatalf("interactive ON CONFLICT (tenant_id, email) DO UPDATE rows = %v", rows)
	}
	txNothing := c.query(t, fmt.Sprintf(
		`INSERT INTO accounts (id, tenant_id, email, note) VALUES (%d, 't1', 'alice@x.com', 'skip') ON CONFLICT (tenant_id, email) DO NOTHING RETURNING id`,
		leftIDs[6],
	))
	wireRequireOK(t, txNothing, 'T')
	if rows := wireRows(t, txNothing); len(rows) != 0 {
		t.Fatalf("interactive ON CONFLICT (tenant_id, email) DO NOTHING rows = %v, want empty", rows)
	}
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	// Verify final state through indexed read.
	finalRows := wireRows(t, c.query(t, `SELECT id, note FROM accounts WHERE tenant_id = 't1' AND email = 'alice@x.com'`))
	if len(finalRows) != 1 || finalRows[0][0] != strconv.Itoa(rightIDs[5]) || finalRows[0][1] != `"tx-updated"` {
		t.Fatalf("final indexed read = %v, want [%d, tx-updated]", finalRows, rightIDs[5])
	}

	// 9. MERGE INTO maintains multi-column unique indexes (updates + inserts + 23505 on collision).
	wireRequireOK(t, c.query(t, fmt.Sprintf(
		`MERGE INTO accounts AS tgt USING (VALUES (%d, 't1', 'alice-merged@x.com', 'merged-upd'), (%d, 't4', 'dana@x.com', 'merged-ins')) AS src(id, tenant_id, email, note) ON tgt.id = src.id WHEN MATCHED THEN UPDATE SET email = src.email, note = src.note WHEN NOT MATCHED THEN INSERT (id, tenant_id, email, note) VALUES (src.id, src.tenant_id, src.email, src.note)`,
		rightIDs[5], leftIDs[6],
	)), 'I')
	mergedRows := wireRows(t, c.query(t, `SELECT id, note FROM accounts WHERE tenant_id = 't4' AND email = 'dana@x.com'`))
	if len(mergedRows) != 1 || mergedRows[0][0] != strconv.Itoa(leftIDs[6]) || mergedRows[0][1] != `"merged-ins"` {
		t.Fatalf("MERGE INTO inserted indexed read = %v, want [%d, merged-ins]", mergedRows, leftIDs[6])
	}
	if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(
		`MERGE INTO accounts AS tgt USING (VALUES (%d, 't4', 'dana@x.com', 'dup')) AS src(id, tenant_id, email, note) ON tgt.id = src.id WHEN NOT MATCHED THEN INSERT (id, tenant_id, email, note) VALUES (src.id, src.tenant_id, src.email, src.note)`,
		rightIDs[6],
	))); code != "23505" {
		t.Fatalf("MERGE INTO colliding 2-col UNIQUE SQLSTATE = %q, want 23505", code)
	}
}

func TestLiveRF3OnlineCreateMultiColumnUniqueIndexBackfillAndRollback(t *testing.T) {
	runCase := func(t *testing.T, injectDuplicate bool) {
		tlsAuth := newGatewayTLSAuthority(t)
		domain := rafttransport.TrustDomain{
			ClusterID:          [16]byte{51, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
			ClusterIncarnation: [16]byte{52, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
		}
		if injectDuplicate {
			domain.ClusterID[0] = 53
		}
		gatewayNode := rafttransport.NodeID{0x52}
		userNode := rafttransport.NodeID{0x62}
		userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}

		boundary := distribution.KeyspacePoint{0x80}
		leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
		rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}

		itemsDDL := `CREATE TABLE items (id INTEGER PRIMARY KEY, a TEXT, b TEXT, tag TEXT)`
		idxRel := []clusterdriver.ReplicatedGlobalIndexRelation{{
			Relation:      2,
			Table:         "items__idx_ab",
			IndexID:       201,
			Incarnation:   1,
			LocatorCount:  1,
			Unique:        true,
			KeyEncoding:   clusterdriver.ReplicatedRelationKeyCanonicalTuple,
			KeyArity:      2,
			TupleVersion:  distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			BucketBits:    distribution.DefaultVirtualBucketBits,
		}}

		left := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
			dist:          "items-data",
			shard:         "left",
			allocGen:      1,
			keyRange:      leftRange,
			baseTable:     "items",
			baseCreateSQL: itemsDDL,
			globalIndexes: idxRel,
			nodeBase:      0x10,
			groupSalt:     0x31,
			endpointPref:  "ileft",
		})
		right := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
			dist:          "items-data",
			shard:         "right",
			allocGen:      2,
			keyRange:      rightRange,
			baseTable:     "items",
			baseCreateSQL: itemsDDL,
			globalIndexes: idxRel,
			nodeBase:      0x20,
			groupSalt:     0x32,
			endpointPref:  "iright",
		})

		manifest, err := distribution.NewManifest("items-data", 17, []distribution.Shard{
			{ID: "left", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"ileft-a", "ileft-b", "ileft-c"}, Range: leftRange},
			{ID: "right", AllocationGeneration: 2, Epoch: 11, Leaders: []distribution.EndpointID{"iright-a", "iright-b", "iright-c"}, Range: rightRange},
		})
		if err != nil {
			t.Fatal(err)
		}
		cfg := distribution.ClusterConfig{
			Distributions: []distribution.DistributionSpec{
				{Name: "items-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			},
			Placements: []distribution.TablePlacement{
				{Table: "items", Distribution: "items-data", Columns: []string{"/id"}},
				{Table: "items__idx_ab", Distribution: "items-data", Columns: []string{"/a"}},
			},
			Manifests: []*distribution.Manifest{manifest},
		}
		endpoints := map[distribution.EndpointID]string{
			"ileft-a":         "127.0.0.1:27401",
			"ileft-b":         "127.0.0.1:27402",
			"ileft-c":         "127.0.0.1:27403",
			"ileft-native-a":  left.rpcAddrs[0],
			"ileft-native-b":  left.rpcAddrs[1],
			"ileft-native-c":  left.rpcAddrs[2],
			"ileft-control-a": "127.0.0.1:27501",
			"ileft-control-b": "127.0.0.1:27502",
			"ileft-control-c": "127.0.0.1:27503",

			"iright-a":         "127.0.0.1:28401",
			"iright-b":         "127.0.0.1:28402",
			"iright-c":         "127.0.0.1:28403",
			"iright-native-a":  right.rpcAddrs[0],
			"iright-native-b":  right.rpcAddrs[1],
			"iright-native-c":  right.rpcAddrs[2],
			"iright-control-a": "127.0.0.1:28501",
			"iright-control-b": "127.0.0.1:28502",
			"iright-control-c": "127.0.0.1:28503",
		}
		idxProfile := left.profile
		idxProfile.Table = "items__idx_ab"
		idxProfile.Relation = 2
		idxProfile.PrimaryKeys = []string{"/a"}

		// Pre-index snapshot (before Stage 1) to populate historical base rows without index entries.
		preCfg := distribution.ClusterConfig{
			Distributions: cfg.Distributions,
			Placements:    []distribution.TablePlacement{{Table: "items", Distribution: "items-data", Columns: []string{"/id"}}},
			Manifests:     cfg.Manifests,
		}
		preSnap, err := NewSnapshotWithReplicatedTableMetadata(
			preCfg, endpoints, 1, nil, nil,
			[]ReplicatedShardDescriptor{left.descriptor, right.descriptor},
			[]ReplicatedTableProfile{left.profile},
			[]ReplicatedTableDeclaration{{Table: "items", CreateTable: itemsDDL}},
		)
		if err != nil {
			t.Fatal(err)
		}
		holder, replicatedExec, exec, coord, server := openLiveRF3BundleGateway(t, tlsAuth, domain, gatewayNode, userAuth, preSnap)

		var leftIDs, rightIDs []int
		dtx, err := exec.BeginDistributedTxInto(context.Background(), coord, sqldriver.TxOptions{ReadOnly: true}, new(DistributedTxWorkspace))
		if err != nil {
			t.Fatal(err)
		}
		for id := 1; len(leftIDs) < 6 || len(rightIDs) < 6; id++ {
			numScalar, _ := distribution.NewNumber(strconv.Itoa(id))
			_, shard, err := preSnap.routeTableScalar("items", numScalar)
			if err != nil {
				t.Fatal(err)
			}
			if shard == "left" && len(leftIDs) < 6 {
				leftIDs = append(leftIDs, id)
			} else if shard == "right" && len(rightIDs) < 6 {
				rightIDs = append(rightIDs, id)
			}
		}
		_ = dtx.Rollback(context.Background())

		c := openSQLDiagnosticWireSession(t, server)
		// Seed historical rows across BOTH shards, including partial-NULL tuples (SQL NULLS DISTINCT).
		wireRequireOK(t, c.query(t, fmt.Sprintf(
			`INSERT INTO items (id, a, b, tag) VALUES (%d, 'k1', 'v1', 'l1'), (%d, 'k1', NULL, 'l_null'), (%d, 'k2', 'v2', 'r1'), (%d, 'k1', NULL, 'r_null'), (%d, NULL, 'v1', 'r_null2')`,
			leftIDs[0], leftIDs[1], rightIDs[0], rightIDs[1], rightIDs[2],
		)), 'I')
		if injectDuplicate {
			// Cross-shard duplicate ('k1', 'v1') on right shard!
			wireRequireOK(t, c.query(t, fmt.Sprintf(
				`INSERT INTO items (id, a, b, tag) VALUES (%d, 'k1', 'v1', 'dup_right')`,
				rightIDs[3],
			)), 'I')
		}

		// Publish Stage-1 IndexBuilding catalog for multi-column unique index (a, b).
		buildingIdx := IndexDescriptor{
			IndexID:      201,
			Incarnation:  1,
			Table:        "items",
			Name:         "idx_ab",
			Relation:     "items__idx_ab",
			Paths:        []string{"/a", "/b"},
			LocatorPaths: []string{"/id"},
			PrimaryPaths: []string{"/id"},
			Flags:        IndexGlobal | IndexUnique | IndexOrdered,
			Lifecycle:    IndexBuilding,
		}
		buildingSnap, err := NewSnapshotWithReplicatedTableMetadata(
			cfg, endpoints, 2, []IndexDescriptor{buildingIdx}, nil,
			[]ReplicatedShardDescriptor{left.descriptor, right.descriptor},
			[]ReplicatedTableProfile{left.profile, idxProfile},
			[]ReplicatedTableDeclaration{{Table: "items", CreateTable: itemsDDL}},
		)
		if err != nil {
			t.Fatalf("Stage-1 IndexBuilding snapshot: %v", err)
		}
		if !holder.PublishNewer(buildingSnap) {
			t.Fatal("failed to publish Stage-1 IndexBuilding snapshot")
		}

		// Stage 2: ExecuteReplicatedGlobalIndexBackfill across both RF3 shards.
		authCtx, err := serviceauthz.WithAuthority(context.Background(), userAuth)
		if err != nil {
			t.Fatal(err)
		}
		backfillErr := ExecuteReplicatedGlobalIndexBackfill(authCtx, buildingSnap, replicatedExec, "items", "idx_ab", Profile{})
		if injectDuplicate {
			if backfillErr == nil {
				t.Fatal("backfill succeeded on cross-shard duplicate (a, b)")
			}
			var refusal *ReplicatedDataRefusalError
			if !errors.As(backfillErr, &refusal) || refusal.SQLState() != "23505" || !errors.Is(backfillErr, sqldriver.ErrUniqueConstraint) {
				t.Fatalf("duplicate backfill err = %T %v, want 23505 / ErrUniqueConstraint", backfillErr, backfillErr)
			}
			// Stage 3a: Clean rollback removes incomplete IndexBuilding descriptor and placement.
			aborted, abortErr := buildingSnap.BuildGlobalIndexAbortTransition("items", "idx_ab")
			if abortErr != nil {
				t.Fatalf("BuildGlobalIndexAbortTransition: %v", abortErr)
			}
			if aborted.Indexes("items").Len() != 0 {
				t.Fatalf("dangling index remained after abort: %d", aborted.Indexes("items").Len())
			}
			if _, placed := aborted.Placement("items__idx_ab"); placed {
				t.Fatal("dangling global index placement remained after abort")
			}
			return
		}

		if backfillErr != nil {
			t.Fatalf("ExecuteReplicatedGlobalIndexBackfill: %v", backfillErr)
		}
		// Stage 3b: Promote IndexBuilding -> IndexReady.
		readySnap, err := BuildGlobalIndexLifecycleTransition(buildingSnap, "items", "idx_ab", IndexReady)
		if err != nil {
			t.Fatalf("BuildGlobalIndexLifecycleTransition: %v", err)
		}
		if !holder.PublishNewer(readySnap) {
			t.Fatal("failed to publish IndexReady snapshot")
		}

		// Historical rows are now readable through the multi-column global unique index.
		res, err := exec.Query(authCtx, Query{
			SQL:    `SELECT id, tag FROM items WHERE a = ? AND b = ?`,
			Params: []shardservice.Param{shardservice.StringParam("k1"), shardservice.StringParam("v1")},
			Class:  ClassInteractive,
		})
		if err != nil {
			t.Fatalf("post-backfill indexed read: %v", err)
		}
		if res.RouteKind == distribution.RouteScatter || res.Rows.Len() != 1 || string(shardtest.JSONRow(&res.Rows, 0)[0].Bytes) != strconv.Itoa(leftIDs[0]) {
			t.Fatalf("post-backfill indexed read route=%v rows=%v", res.RouteKind, res.Rows)
		}
		// Duplicate (a, b) now fails with 23505, while partial-NULL ('k1', NULL) still succeeds.
		if code := wireErrorSQLState(t, c.query(t, fmt.Sprintf(
			`INSERT INTO items (id, a, b, tag) VALUES (%d, 'k1', 'v1', 'dup')`, rightIDs[4],
		))); code != "23505" {
			t.Fatalf("post-backfill duplicate SQLSTATE = %q, want 23505", code)
		}
		wireRequireOK(t, c.query(t, fmt.Sprintf(
			`INSERT INTO items (id, a, b, tag) VALUES (%d, 'k1', NULL, 'more_null')`, leftIDs[4],
		)), 'I')
	}

	t.Run("DistinctAndNullsSucceed", func(t *testing.T) { runCase(t, false) })
	t.Run("CrossShardDuplicateRollsBackWith23505", func(t *testing.T) { runCase(t, true) })
}

func TestMultiColumnUniqueOnlineDDLPlanBuildAlterAndDropDependencies(t *testing.T) {
	// 1. Real shard BuildReplicatedSchemaDDLTarget + BuildReplicatedSchemaDDLPlan for CREATE UNIQUE INDEX (a, b).
	config, endpoints, descriptor, profile := testReplicatedTableInput(t)
	createSQL := `CREATE TABLE messages (id TEXT PRIMARY KEY, a TEXT, b TEXT, c TEXT, extra TEXT)`
	descriptor.Replicas[0].StoreID = [16]byte{1}
	descriptor.Replicas[1].StoreID = [16]byte{2}
	descriptor.Replicas[2].StoreID = [16]byte{3}

	manifest := config.Manifests[0]
	_, shard := manifestShardOrdinal(manifest, descriptor.Shard)
	applies := make([]*clusterdriver.ReplicatedApply, ServingReplicaCount)
	for j := range ServingReplicaCount {
		r := descriptor.Replicas[j]
		dir := t.TempDir()
		db, err := clusterdriver.InitializeShardStore(filepath.Join(dir, "schema.vdb"), clusterdriver.ShardStoreBinding{
			Distribution: descriptor.Distribution, Shard: descriptor.Shard, AllocationGeneration: descriptor.AllocationGeneration,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		sess, err := db.NewSession(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		st, err := sess.Prepare(t.Context(), createSQL)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Exec(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(st.Close(), sess.Close()); err != nil {
			t.Fatal(err)
		}
		c := descriptor.Command
		binding := clusterdriver.ReplicatedShardStoreBinding{
			ClusterID: descriptor.Group.ClusterID, ClusterIncarnation: descriptor.Group.ClusterIncarnation,
			TopologyRecoveryEpoch: descriptor.Group.TopologyRecoveryEpoch,
			Distribution:          string(descriptor.Distribution), Shard: string(descriptor.Shard),
			AllocationGeneration: uint64(descriptor.AllocationGeneration),
			ShardIncarnation:     descriptor.Group.ShardIncarnation, GroupID: descriptor.Group.GroupID,
			MemberID: r.Member, StoreID: r.StoreID,
			Authority: clusterdriver.ReplicatedAuthorityProfile{
				ActivePolicyGeneration: c.ActivePolicyGeneration, ProtectionEpoch: c.ProtectionEpoch,
				OwnershipEpoch: c.OwnershipEpoch, SchemaGeneration: c.SchemaGeneration,
				RoutingVersion: c.RoutingVersion, RouteGeneration: c.RouteGeneration,
			},
		}
		base, err := db.BindReplicatedShardStore(binding, "messages")
		if err != nil {
			t.Fatal(err)
		}
		idxVal, termVal := uint64(1), uint64(1)
		bootstrap := &pb.Snapshot{
			Data:     []byte("mc-uq-plan"),
			Metadata: &pb.SnapshotMetadata{Index: &idxVal, Term: &termVal, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}},
		}
		apply, _, err := db.OpenReplicatedApply(base, bootstrap, clusterdriver.ReplicatedApplyOptions{
			MaxSessions: 96, RetryWindow: 8,
			TxnLimits: durable.TxnLimits{MaxTables: 16, MaxDocuments: 2048, MaxBytes: 256 << 20},
			Placement: clusterdriver.ReplicatedPlacementProfile{
				Format: clusterdriver.ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"},
				TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
				Range: shard.Range,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = apply.Close() })
		if _, err := apply.InstallSnapshot(bootstrap); err != nil {
			t.Fatal(err)
		}
		if j == 0 {
			logical, err := clusterdriver.ReplicatedRelationManifestDigest(base)
			if err != nil {
				t.Fatal(err)
			}
			manifestDigest, err := clusterdriver.ReplicatedSchemaManifest(base, clusterdriver.ReplicatedPlacementProfile{
				Format: clusterdriver.ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"},
				TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion,
				Range: shard.Range,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			descriptor.Command.RelationManifestDigest = manifestDigest
			descriptor.LogicalSchemaDigest = logical
			profile.LogicalSchemaDigest = logical
			profile.MaxKeyBytes = uint16(base.UserLimits.MaxKeyBytes)
			profile.MaxDocumentBytes = uint32(base.UserLimits.MaxDocumentBytes)
		}
		applies[j] = apply
	}
	baseSnap, err := NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, 5, nil, nil,
		[]ReplicatedShardDescriptor{descriptor}, []ReplicatedTableProfile{profile},
		[]ReplicatedTableDeclaration{{Table: "messages", CreateTable: createSQL}},
	)
	if err != nil {
		t.Fatal(err)
	}
	rawDDL := `CREATE UNIQUE INDEX uq_ab ON messages (a, b)`
	formatted, uniqueName, err := FormatReplicatedSchemaDDLSQL(baseSnap, "messages", rawDDL)
	if err != nil || uniqueName != "uq_ab" {
		t.Fatalf("FormatReplicatedSchemaDDLSQL: name=%q err=%v", uniqueName, err)
	}
	ddlOp := [32]byte{0x77}
	builds := make([]SchemaDDLReplicaBuild, ServingReplicaCount)
	for j := range ServingReplicaCount {
		replica := descriptor.Replicas[j]
		applied := applies[j].Applied()
		target, err := applies[j].BuildReplicatedSchemaDDLTarget(context.Background(), applied, formatted)
		if err != nil {
			t.Fatalf("member %d BuildReplicatedSchemaDDLTarget: %v", replica.Member, err)
		}
		req := schemainstall.BuildRequest{
			Operation:                  ddlOp,
			Group:                      descriptor.Group,
			AllocationGeneration:       descriptor.AllocationGeneration,
			FromSchemaGeneration:       descriptor.Command.SchemaGeneration,
			FromRelationManifestDigest: replication.Digest(descriptor.Command.RelationManifestDigest),
			SourceApplied:              applied,
			SQLBytes:                   uint64(len(formatted)),
			SQLDigest:                  sha256.Sum256([]byte(formatted)),
		}
		builds[j] = SchemaDDLReplicaBuild{Node: replica.Node, Member: replica.Member, Request: req, Target: target}
	}
	nextSnap, plans, err := BuildReplicatedSchemaDDLPlan(baseSnap, ddlOp, "messages", formatted, builds)
	if err != nil || len(plans) != 3 {
		t.Fatalf("BuildReplicatedSchemaDDLPlan: plans=%d err=%v", len(plans), err)
	}
	idxMeta, ok := nextSnap.Index("messages", "uq_ab")
	if !ok || idxMeta.Lifecycle != IndexBuilding || idxMeta.PathCount != 2 ||
		idxMeta.Paths[0] != "/a" || idxMeta.Paths[1] != "/b" {
		t.Fatalf("planned multi-column unique index = %+v ok=%t", idxMeta, ok)
	}
	relPlacement, ok := nextSnap.Placement(idxMeta.Relation)
	if !ok || !relPlacement.Colocated || !slices.Equal(relPlacement.Columns, []string{"/a", "/b"}) {
		t.Fatalf("global index placement = %+v ok=%t, want colocated Columns=[/a /b]", relPlacement, ok)
	}
	readySnap, err := BuildGlobalIndexLifecycleTransition(nextSnap, "messages", "uq_ab", IndexReady)
	if err != nil {
		t.Fatalf("BuildGlobalIndexLifecycleTransition: %v", err)
	}

	// 2. ALTER TABLE RENAME COLUMN / DROP COLUMN / ALTER COLUMN TYPE refuse BOTH columns of uq_ab (2BP01),
	//    while unindexed column 'extra' succeeds!
	for _, col := range []string{"a", "b"} {
		for _, ddl := range []string{
			fmt.Sprintf(`ALTER TABLE messages RENAME COLUMN %s TO %s_renamed`, col, col),
			fmt.Sprintf(`ALTER TABLE messages DROP COLUMN %s`, col),
			fmt.Sprintf(`ALTER TABLE messages ALTER COLUMN %s TYPE INTEGER`, col),
		} {
			if _, _, err := readySnap.schemaDDLPlanDeclarations("messages", ddl); !errors.Is(err, sqldriver.ErrDependentObjects) {
				t.Fatalf("%q err = %v, want ErrDependentObjects (2BP01)", ddl, err)
			}
		}
	}
	if _, _, err := readySnap.schemaDDLPlanDeclarations("messages", `ALTER TABLE messages RENAME COLUMN extra TO extra2`); err != nil {
		t.Fatalf("RENAME unindexed column err = %v", err)
	}

	// 3. ValidateClusterCreateTableForeignKeys checks parent multi-column UNIQUE backing (including reversed order).
	for _, validChild := range []string{
		`CREATE TABLE child_ok (id TEXT PRIMARY KEY, x TEXT, y TEXT, FOREIGN KEY (x, y) REFERENCES messages (a, b) ON DELETE CASCADE)`,
		`CREATE TABLE child_rev (id TEXT PRIMARY KEY, x TEXT, y TEXT, FOREIGN KEY (x, y) REFERENCES messages (b, a) ON DELETE RESTRICT)`,
		`CREATE TABLE self_ok (id TEXT PRIMARY KEY, k1 TEXT, k2 TEXT, p1 TEXT, p2 TEXT, UNIQUE (k1, k2), FOREIGN KEY (p1, p2) REFERENCES self_ok (k1, k2))`,
	} {
		st, pErr := sqlast.ParseStatement(validChild)
		if pErr != nil {
			t.Fatalf("parse %q: %v", validChild, pErr)
		}
		if err := ValidateClusterCreateTableForeignKeys(readySnap, st.CreateTable); err != nil {
			t.Fatalf("ValidateClusterCreateTableForeignKeys(%q) = %v, want nil", validChild, err)
		}
	}
	for _, invalidChild := range []string{
		`CREATE TABLE child_bad1 (id TEXT PRIMARY KEY, x TEXT, y TEXT, FOREIGN KEY (x, y) REFERENCES messages (a, c))`,
		`CREATE TABLE child_bad2 (id TEXT PRIMARY KEY, x TEXT, FOREIGN KEY (x) REFERENCES messages (a))`,
		`CREATE TABLE self_bad (id TEXT PRIMARY KEY, k1 TEXT, k2 TEXT, p1 TEXT, p2 TEXT, FOREIGN KEY (p1, p2) REFERENCES self_bad (k1, k2))`,
	} {
		st, pErr := sqlast.ParseStatement(invalidChild)
		if pErr != nil {
			t.Fatalf("parse %q: %v", invalidChild, pErr)
		}
		if err := ValidateClusterCreateTableForeignKeys(readySnap, st.CreateTable); !errors.Is(err, sqldriver.ErrInvalidForeignKey) {
			t.Fatalf("ValidateClusterCreateTableForeignKeys(%q) = %v, want ErrInvalidForeignKey (42830)", invalidChild, err)
		}
	}

	// 4. DROP INDEX uq_ab is blocked with ErrDependentObjects (2BP01) when a child table's FK references (a, b)!
	fkCfg := cloneConfig(readySnap.config)
	fkCfg.Distributions = append(fkCfg.Distributions, distribution.DistributionSpec{
		Name: "child-dist", Arity: 1, MapperVersion: distribution.NativeMapperVersion,
	})
	baseManifest, _ := readySnap.Manifest(descriptor.Distribution)
	sh0, _ := baseManifest.ShardInfo(0)
	childManifest, err := distribution.NewManifest("child-dist", baseManifest.Version(), []distribution.Shard{sh0})
	if err != nil {
		t.Fatal(err)
	}
	fkCfg.Manifests = append(fkCfg.Manifests, childManifest)
	fkCfg.Placements = append(fkCfg.Placements, distribution.TablePlacement{Table: "child_fk", Distribution: "child-dist", Columns: []string{"/id"}})
	childDesc := readySnap.replicatedDescriptors()[0]
	childDesc.Distribution = "child-dist"
	childDesc.Group.GroupID[0] ^= 0xff
	childProf := profile
	childProf.Table = "child_fk"
	childProf.SchemaGeneration = readySnap.replicatedDescriptors()[0].Command.SchemaGeneration
	childProf.LogicalSchemaDigest = readySnap.replicatedDescriptors()[0].LogicalSchemaDigest
	childDecl := ReplicatedTableDeclaration{
		Table:       "child_fk",
		CreateTable: `CREATE TABLE child_fk (id TEXT PRIMARY KEY, x TEXT, y TEXT, FOREIGN KEY (x, y) REFERENCES messages (a, b))`,
	}
	withFKSnap, err := NewSnapshotWithReplicatedTableMetadata(
		fkCfg, readySnap.endpoints, readySnap.Generation()+1,
		readySnap.indexDescriptors(), nil,
		append(readySnap.replicatedDescriptors(), childDesc),
		append(readySnap.replicatedTableProfiles(), childProf),
		append(readySnap.ReplicatedTableDeclarations(), childDecl),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := withFKSnap.schemaDDLPlanIndexes("messages", `DROP INDEX uq_ab ON messages`); !errors.Is(err, sqldriver.ErrDependentObjects) {
		t.Fatalf("DROP INDEX uq_ab with referencing FK err = %v, want ErrDependentObjects (2BP01)", err)
	}
	if _, err := ValidateReplicatedSchemaDDL(withFKSnap, "messages", `TRUNCATE messages CASCADE`); !errors.Is(err, sqldriver.ErrDependentObjects) {
		t.Fatalf("TRUNCATE of a referenced table: %v, want ErrDependentObjects", err)
	}
	if _, err := ValidateReplicatedSchemaDDL(withFKSnap, "child_fk", `TRUNCATE child_fk`); err != nil {
		t.Fatalf("TRUNCATE of the referencing table: %v", err)
	}
	if err := withFKSnap.checkReferencedTable("messages", true); !errors.Is(err, sqldriver.ErrDependentObjects) {
		t.Fatalf("DROP TABLE of a referenced table: %v, want ErrDependentObjects", err)
	}
	if err := withFKSnap.checkReferencedTablesExist("child_fk"); err != nil {
		t.Fatal(err)
	}
	// noParent places no table, as a catalog whose parent was dropped while the
	// child was being created.
	noParent := &Snapshot{replicatedTables: withFKSnap.replicatedTables, replicatedTableDeclarations: withFKSnap.replicatedTableDeclarations}
	if err := noParent.checkReferencedTablesExist("child_fk"); !errors.Is(err, sqldriver.ErrTableNotFound) {
		t.Fatalf("child of a dropped parent = %v, want ErrTableNotFound", err)
	}
}

// newLiveRF3ForeignKeyCluster starts a parent table on two shards and three
// child tables that reference its two-column unique key, and returns a function
// that opens another gateway over them.
func newLiveRF3ForeignKeyCluster(t *testing.T) (func() (*ReplicatedExecutor, *Executor, *distributedtxn.InteractiveCoordinator, *pgwire.Server), serviceauthz.Authority) {
	t.Helper()
	tlsAuth := newGatewayTLSAuthority(t)
	domain := rafttransport.TrustDomain{
		ClusterID:          [16]byte{61, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		ClusterIncarnation: [16]byte{62, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36},
	}
	gatewayNode := rafttransport.NodeID{0x53}
	userNode := rafttransport.NodeID{0x63}
	userAuth := serviceauthz.Authority{Node: userNode, Generation: 1}

	boundary := distribution.KeyspacePoint{0x80}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}
	fullRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}}

	parentsDDL := `CREATE TABLE parents (id INTEGER PRIMARY KEY, tenant_id TEXT, code TEXT, label TEXT)`
	cascadeDDL := `CREATE TABLE cascade_children (id INTEGER PRIMARY KEY, tenant_id TEXT, user_code TEXT, CONSTRAINT fk_cas FOREIGN KEY (tenant_id, user_code) REFERENCES parents (tenant_id, code) ON DELETE CASCADE ON UPDATE CASCADE)`
	setNullDDL := `CREATE TABLE setnull_children (id INTEGER PRIMARY KEY, tenant_id TEXT, user_code TEXT, CONSTRAINT fk_sn FOREIGN KEY (tenant_id, user_code) REFERENCES parents (tenant_id, code) ON DELETE SET NULL ON UPDATE SET NULL)`
	// Reversed referenced column order (code, tenant_id) referencing UNIQUE (tenant_id, code)!
	strictDDL := `CREATE TABLE strict_children (id INTEGER PRIMARY KEY, user_code TEXT, tenant_id TEXT, CONSTRAINT fk_st FOREIGN KEY (user_code, tenant_id) REFERENCES parents (code, tenant_id) ON DELETE RESTRICT ON UPDATE RESTRICT)`

	parentUqRel := []clusterdriver.ReplicatedGlobalIndexRelation{{
		Relation:      2,
		Table:         "parents__uq_tenant_code",
		IndexID:       301,
		Incarnation:   1,
		LocatorCount:  1,
		Unique:        true,
		KeyEncoding:   clusterdriver.ReplicatedRelationKeyCanonicalTuple,
		KeyArity:      2,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    distribution.DefaultVirtualBucketBits,
	}}
	childUqRel := []clusterdriver.ReplicatedGlobalIndexRelation{{
		Relation:      2,
		Table:         "cascade_children__uq_tenant_user",
		IndexID:       302,
		Incarnation:   1,
		LocatorCount:  1,
		Unique:        true,
		KeyEncoding:   clusterdriver.ReplicatedRelationKeyCanonicalTuple,
		KeyArity:      2,
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    distribution.DefaultVirtualBucketBits,
	}}

	pLeft := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "parents-data", shard: "left", allocGen: 1, keyRange: leftRange,
		baseTable: "parents", baseCreateSQL: parentsDDL, globalIndexes: parentUqRel,
		nodeBase: 0x10, groupSalt: 0x41, endpointPref: "pleft",
	})
	pRight := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "parents-data", shard: "right", allocGen: 2, keyRange: rightRange,
		baseTable: "parents", baseCreateSQL: parentsDDL, globalIndexes: parentUqRel,
		nodeBase: 0x20, groupSalt: 0x42, endpointPref: "pright",
	})
	casAll := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "cascade-data", shard: "all", allocGen: 3, keyRange: fullRange,
		baseTable: "cascade_children", baseCreateSQL: cascadeDDL, globalIndexes: childUqRel,
		nodeBase: 0x30, groupSalt: 0x43, endpointPref: "cas",
	})
	snAll := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "setnull-data", shard: "all", allocGen: 4, keyRange: fullRange,
		baseTable: "setnull_children", baseCreateSQL: setNullDDL,
		nodeBase: 0x40, groupSalt: 0x44, endpointPref: "sn",
	})
	stAll := startLiveRF3BundleShardGroup(t, tlsAuth, domain, gatewayNode, userNode, liveRF3BundleShardSpec{
		dist: "strict-data", shard: "all", allocGen: 5, keyRange: fullRange,
		baseTable: "strict_children", baseCreateSQL: strictDDL,
		nodeBase: 0x70, groupSalt: 0x45, endpointPref: "st",
	})

	pMan, err := distribution.NewManifest("parents-data", 17, []distribution.Shard{
		{ID: "left", AllocationGeneration: 1, Epoch: 11, Leaders: []distribution.EndpointID{"pleft-a", "pleft-b", "pleft-c"}, Range: leftRange},
		{ID: "right", AllocationGeneration: 2, Epoch: 11, Leaders: []distribution.EndpointID{"pright-a", "pright-b", "pright-c"}, Range: rightRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	casMan, err := distribution.NewManifest("cascade-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 3, Epoch: 11, Leaders: []distribution.EndpointID{"cas-a", "cas-b", "cas-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	snMan, err := distribution.NewManifest("setnull-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 4, Epoch: 11, Leaders: []distribution.EndpointID{"sn-a", "sn-b", "sn-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}
	stMan, err := distribution.NewManifest("strict-data", 17, []distribution.Shard{
		{ID: "all", AllocationGeneration: 5, Epoch: 11, Leaders: []distribution.EndpointID{"st-a", "st-b", "st-c"}, Range: fullRange},
	})
	if err != nil {
		t.Fatal(err)
	}

	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "parents-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "cascade-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "setnull-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "strict-data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "parents", Distribution: "parents-data", Columns: []string{"/id"}},
			{Table: "parents__uq_tenant_code", Distribution: "parents-data", Columns: []string{"/tenant_id"}},
			{Table: "cascade_children", Distribution: "cascade-data", Columns: []string{"/id"}},
			{Table: "cascade_children__uq_tenant_user", Distribution: "cascade-data", Columns: []string{"/tenant_id"}},
			{Table: "setnull_children", Distribution: "setnull-data", Columns: []string{"/id"}},
			{Table: "strict_children", Distribution: "strict-data", Columns: []string{"/id"}},
		},
		Manifests: []*distribution.Manifest{pMan, casMan, snMan, stMan},
	}
	endpoints := map[distribution.EndpointID]string{}
	addGroupEndpoints := func(pref string, basePort int, rpcAddrs [3]string) {
		for i, suf := range []string{"a", "b", "c"} {
			endpoints[distribution.EndpointID(pref+"-"+suf)] = fmt.Sprintf("127.0.0.1:%d", basePort+i)
			endpoints[distribution.EndpointID(pref+"-native-"+suf)] = rpcAddrs[i]
			endpoints[distribution.EndpointID(pref+"-control-"+suf)] = fmt.Sprintf("127.0.0.1:%d", basePort+100+i)
		}
	}
	addGroupEndpoints("pleft", 31001, pLeft.rpcAddrs)
	addGroupEndpoints("pright", 31201, pRight.rpcAddrs)
	addGroupEndpoints("cas", 31401, casAll.rpcAddrs)
	addGroupEndpoints("sn", 31601, snAll.rpcAddrs)
	addGroupEndpoints("st", 31801, stAll.rpcAddrs)

	pIdxProf := pLeft.profile
	pIdxProf.Table = "parents__uq_tenant_code"
	pIdxProf.Relation = 2
	pIdxProf.PrimaryKeys = []string{"/tenant_id"}
	casIdxProf := casAll.profile
	casIdxProf.Table = "cascade_children__uq_tenant_user"
	casIdxProf.Relation = 2
	casIdxProf.PrimaryKeys = []string{"/tenant_id"}

	indexes := []IndexDescriptor{
		{
			IndexID: 301, Incarnation: 1, Table: "parents", Name: "uq_tenant_code",
			Relation: "parents__uq_tenant_code", Paths: []string{"/tenant_id", "/code"},
			LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"},
			Flags: IndexGlobal | IndexUnique | IndexOrdered, Lifecycle: IndexReady,
		},
		{
			IndexID: 302, Incarnation: 1, Table: "cascade_children", Name: "uq_tenant_user",
			Relation: "cascade_children__uq_tenant_user", Paths: []string{"/tenant_id", "/user_code"},
			LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"},
			Flags: IndexGlobal | IndexUnique | IndexOrdered, Lifecycle: IndexReady,
		},
	}
	decls := []ReplicatedTableDeclaration{
		{Table: "parents", CreateTable: parentsDDL},
		{Table: "cascade_children", CreateTable: cascadeDDL},
		{Table: "setnull_children", CreateTable: setNullDDL},
		{Table: "strict_children", CreateTable: strictDDL},
	}
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 5, indexes, nil,
		[]ReplicatedShardDescriptor{pLeft.descriptor, pRight.descriptor, casAll.descriptor, snAll.descriptor, stAll.descriptor},
		[]ReplicatedTableProfile{pLeft.profile, pIdxProf, casAll.profile, casIdxProf, snAll.profile, stAll.profile},
		decls,
	)
	if err != nil {
		t.Fatalf("NewSnapshotWithReplicatedTableMetadata: %v", err)
	}

	return func() (*ReplicatedExecutor, *Executor, *distributedtxn.InteractiveCoordinator, *pgwire.Server) {
		_, data, executor, coord, server := openLiveRF3BundleGateway(t, tlsAuth, domain, gatewayNode, userAuth, snapshot)
		return data, executor, coord, server
	}, userAuth
}

func TestLiveRF3MultiColumnForeignKeyReferencingMultiColumnUnique(t *testing.T) {
	open, _ := newLiveRF3ForeignKeyCluster(t)
	_, _, _, server := open()
	c := openSQLDiagnosticWireSession(t, server)

	// 1. Seed parents + children in an interactive transaction (seeing uncommitted parent multi-column UNIQUE!).
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO parents (id, tenant_id, code, label) VALUES (1, 't1', 'C1', 'alpha'), (2, 't1', 'C2', 'beta'), (3, 't2', 'C1', 'gamma')`), 'T')
	// Valid multi-column child rows referencing uncommitted parent tuples (including reversed column order on strict_children!).
	wireRequireOK(t, c.query(t, `INSERT INTO cascade_children (id, tenant_id, user_code) VALUES (10, 't1', 'C1'), (11, 't2', 'C1')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO setnull_children (id, tenant_id, user_code) VALUES (20, 't1', 'C1'), (21, 't2', 'C1')`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO strict_children (id, user_code, tenant_id) VALUES (30, 'C2', 't1')`), 'T')
	// MATCH SIMPLE partial-NULL bypass: ('t1', NULL), (NULL, 'NO_SUCH'), (NULL, NULL) ALL succeed!
	wireRequireOK(t, c.query(t, `INSERT INTO cascade_children (id, tenant_id, user_code) VALUES (12, 't1', NULL), (13, NULL, 'MISSING'), (14, NULL, NULL)`), 'T')
	wireRequireOK(t, c.query(t, `INSERT INTO setnull_children (id, tenant_id, user_code) VALUES (22, 't1', NULL)`), 'T')
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')

	// 2. Partial match (tenant_id matches, code doesn't; or code matches, tenant_id doesn't) -> 23503!
	if code := wireErrorSQLState(t, c.query(t, `INSERT INTO cascade_children (id, tenant_id, user_code) VALUES (99, 't1', 'WRONG')`)); code != "23503" {
		t.Fatalf("standalone mismatched code SQLSTATE = %q, want 23503", code)
	}
	if code := wireErrorSQLState(t, c.query(t, `INSERT INTO strict_children (id, user_code, tenant_id) VALUES (98, 'C2', 't2')`)); code != "23503" {
		t.Fatalf("standalone mismatched reversed tenant_id SQLSTATE = %q, want 23503", code)
	}
	// Standalone MATCH SIMPLE partial-NULL INSERT & UPDATE succeed!
	wireRequireOK(t, c.query(t, `INSERT INTO strict_children (id, user_code, tenant_id) VALUES (31, NULL, 'nonexistent_tenant')`), 'I')
	wireRequireOK(t, c.query(t, `UPDATE strict_children SET user_code = 'NO_MATCH', tenant_id = NULL WHERE id = 31`), 'I')

	// 3. Parent DELETE / UPDATE blocked by ON DELETE RESTRICT / ON UPDATE RESTRICT (with reversed column order!).
	if code := wireErrorSQLState(t, c.query(t, `DELETE FROM parents WHERE id = 2`)); code != "23503" {
		t.Fatalf("DELETE parent referenced by RESTRICT child SQLSTATE = %q, want 23503", code)
	}
	if code := wireErrorSQLState(t, c.query(t, `UPDATE parents SET code = 'C2_MOVED' WHERE id = 2`)); code != "23503" {
		t.Fatalf("UPDATE parent referenced by RESTRICT child SQLSTATE = %q, want 23503", code)
	}
	// Updating non-referenced column on parent 2 succeeds.
	wireRequireOK(t, c.query(t, `UPDATE parents SET label = 'beta2' WHERE id = 2`), 'I')

	// 4. Parent UPDATE on (t1, C1) -> (t1, C1_NEW) CASCADEs to cascade_children (updating its global unique index!)
	//    and SET NULLs BOTH (tenant_id, user_code) on setnull_children!
	wireRequireOK(t, c.query(t, `UPDATE parents SET code = 'C1_NEW' WHERE id = 1`), 'I')
	casRows := wireRows(t, c.query(t, `SELECT id, tenant_id, user_code FROM cascade_children WHERE id = 10`))
	if len(casRows) != 1 || casRows[0][1] != `"t1"` || casRows[0][2] != `"C1_NEW"` {
		t.Fatalf("cascade_children after ON UPDATE CASCADE = %v, want [10 t1 C1_NEW]", casRows)
	}
	snRows := wireRows(t, c.query(t, `SELECT id, tenant_id, user_code FROM setnull_children WHERE id = 20`))
	if len(snRows) != 1 || snRows[0][1] != "<NULL>" || snRows[0][2] != "<NULL>" {
		t.Fatalf("setnull_children after ON UPDATE SET NULL = %v, want [20 <NULL> <NULL>]", snRows)
	}
	// Because cascade_children(10) moved its unique index entry to ('t1', 'C1_NEW'), inserting duplicate ('t1', 'C1_NEW') fails with 23505!
	if code := wireErrorSQLState(t, c.query(t, `INSERT INTO cascade_children (id, tenant_id, user_code) VALUES (97, 't1', 'C1_NEW')`)); code != "23505" {
		t.Fatalf("duplicate after ON UPDATE CASCADE SQLSTATE = %q, want 23505", code)
	}

	// 5. Parent DELETE on (t1, C1_NEW) CASCADEs deletion of cascade_children(10) (cleaning up its global unique index!)
	//    while leaving partial-NULL rows (12, 13, 14) untouched, and parent DELETE on (t2, C1) SET NULLs setnull_children(21)!
	wireRequireOK(t, c.query(t, `DELETE FROM parents WHERE id = 1`), 'I')
	wireRequireOK(t, c.query(t, `DELETE FROM parents WHERE id = 3`), 'I')
	remainingCas := wireRows(t, c.query(t, `SELECT id FROM cascade_children ORDER BY id`))
	if len(remainingCas) != 3 || remainingCas[0][0] != "12" || remainingCas[1][0] != "13" || remainingCas[2][0] != "14" {
		t.Fatalf("cascade_children after ON DELETE CASCADE = %v, want only partial-NULL rows [12, 13, 14]", remainingCas)
	}
	sn21 := wireRows(t, c.query(t, `SELECT id, tenant_id, user_code FROM setnull_children WHERE id = 21`))
	if len(sn21) != 1 || sn21[0][1] != "<NULL>" || sn21[0][2] != "<NULL>" {
		t.Fatalf("setnull_children(21) after ON DELETE SET NULL = %v, want [21 <NULL> <NULL>]", sn21)
	}
	// Re-inserting parent ('t1', 'C1_NEW') and child ('t1', 'C1_NEW') now succeeds cleanly because cascade DELETE cleaned child's global unique index!
	wireRequireOK(t, c.query(t, `INSERT INTO parents (id, tenant_id, code, label) VALUES (4, 't1', 'C1_NEW', 'reborn')`), 'I')
	wireRequireOK(t, c.query(t, `INSERT INTO cascade_children (id, tenant_id, user_code) VALUES (15, 't1', 'C1_NEW')`), 'I')
}

func TestClusterMultiColumnForeignKeyAutocommitBatched(t *testing.T) {
	_, snap := buildFKTestSnapshot(t, []struct {
		name string
		ddl  string
	}{
		{"parents", `CREATE TABLE parents (id TEXT PRIMARY KEY, tenant_id TEXT, code TEXT, UNIQUE (tenant_id, code))`},
		{"children", `CREATE TABLE children (id TEXT PRIMARY KEY, tenant_id TEXT, user_code TEXT, FOREIGN KEY (tenant_id, user_code) REFERENCES parents (tenant_id, code) ON DELETE RESTRICT ON UPDATE RESTRICT)`},
	}, true)

	routes := make(map[raftmember.GroupKey]ReplicatedRoute)
	for _, rd := range snap.replicatedDescriptors() {
		if r, ok := snap.ResolveReplicatedRoute(rd.Distribution, rd.Shard, nil); ok {
			routes[r.Group] = r
		}
	}
	p1Key, _ := appendReplicatedSQLScalarKey(nil, distribution.NewString("p1"))
	transport := &fkBatchingTransport{
		routes: routes,
		pointDocs: map[string][]byte{
			string(p1Key): []byte(`{"code":"C1","id":"p1","tenant_id":"t1"}`),
		},
	}
	exec := NewExecutor(nil, NewCatalogHolder(snap), Options{})
	data, err := NewReplicatedExecutor(transport, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := serviceauthz.WithAuthority(context.Background(), serviceauthz.Authority{Node: [16]byte{0x49}, Generation: 1})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Multi-row INSERT with 2 complete tuples + 2 partial-NULL (MATCH SIMPLE) rows batches into ONE composite lookup!
	transport.queryHandler = func(sql string, _ []shardservice.Param) [][]shardservice.Cell {
		if strings.Contains(sql, `"parents"`) {
			return [][]shardservice.Cell{
				{{Bytes: []byte(`"t1"`)}, {Bytes: []byte(`"C1"`)}},
				{{Bytes: []byte(`"t2"`)}, {Bytes: []byte(`"C2"`)}},
			}
		}
		return nil
	}
	_, handled, err := exec.planReplicatedSQLTransactionWithData(
		ctx, snap,
		[]Query{{
			SQL:   `INSERT INTO children (id, tenant_id, user_code) VALUES ('c1', 't1', 'C1'), ('c2', 't2', 'C2'), ('c3', 't1', NULL), ('c4', NULL, 'MISSING')`,
			Class: ClassBatch,
		}},
		exec.profileFor(ClassBatch), data,
	)
	if err != nil || !handled {
		t.Fatalf("batched multi-column FK INSERT err=%v handled=%v", err, handled)
	}
	if len(transport.querySQLs) != 1 || len(transport.queryParams[0]) != 4 {
		t.Fatalf("multi-col FK queries = %d (sql=%q params=%v), want 1 batched composite query with 4 params", len(transport.querySQLs), transport.querySQLs, transport.queryParams)
	}

	// 2. Autocommit parent UPDATE changing one column of (tenant_id, code) rejects when child references old tuple.
	transport.querySQLs = nil
	transport.queryParams = nil
	transport.queryHandler = func(sql string, _ []shardservice.Param) [][]shardservice.Cell {
		if strings.Contains(sql, `FROM "children"`) {
			return [][]shardservice.Cell{{{Bytes: []byte(`"c1"`)}}}
		}
		return nil
	}
	_, _, err = exec.planReplicatedSQLTransactionWithData(
		ctx, snap,
		[]Query{{SQL: `UPDATE parents SET code = 'C1_NEW' WHERE id = 'p1'`, Class: ClassBatch}},
		exec.profileFor(ClassBatch), data,
	)
	if !errors.Is(err, sqldriver.ErrForeignKeyViolation) {
		t.Fatalf("autocommit parent UPDATE changing composite ref col err = %v, want ErrForeignKeyViolation", err)
	}
}
