package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	vibejson "github.com/thesyncim/vibejson"
)

// rf3DMLCluster is an in-process multi-shard RF3 test cluster backed by real
// store/mem + shardservice.Server instances for linearizable SQL Phase-1 reads
// and a CAS-enforcing atomic apply oracle for Phase-2 replicated batches.
type rf3DMLCluster struct {
	t        *testing.T
	mu       sync.Mutex
	snapshot *Snapshot
	planner  *Executor
	data     *ReplicatedExecutor

	// per-group SQL query servers and KV maps
	routes        map[raftmember.GroupKey]ReplicatedRoute
	servers       map[raftmember.GroupKey]*shardservice.Server
	owners        map[raftmember.GroupKey]shardservice.Ownership
	kv            map[raftmember.GroupKey]map[replication.RelationID]map[string][]byte
	groupTable    map[raftmember.GroupKey]map[replication.RelationID]string
	onAfterPhase1 func()
	queryCount    int
	applyCount    int
}

func newRF3DMLCluster(t *testing.T) (*rf3DMLCluster, [2]string) {
	t.Helper()
	config, endpoints, baseDesc, _ := testReplicatedTableInput(t)
	boundary := distribution.KeyspacePoint{0x80}
	// Split "data" across 2 shards: "left" and "right"
	dataManifest, err := distribution.NewManifest("data", 3, []distribution.Shard{
		{
			ID: "left", AllocationGeneration: 1, Epoch: 7,
			Leaders: []distribution.EndpointID{"peer-a", "peer-b", "peer-c"},
			Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}},
		},
		{
			ID: "right", AllocationGeneration: 2, Epoch: 7,
			Leaders: []distribution.EndpointID{"peer-a", "peer-b", "peer-c"},
			Range:   distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Global index distribution for accounts.email -> accounts_email
	idxManifest, err := distribution.NewManifest("accounts-email", 1, []distribution.Shard{
		{
			ID: "accounts-email-all", AllocationGeneration: 1, Epoch: 1,
			Leaders: []distribution.EndpointID{"idx-a", "idx-b", "idx-c"},
			Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Global index distribution for archive.email -> archive_email
	arcIdxManifest, err := distribution.NewManifest("archive-email", 1, []distribution.Shard{
		{
			ID: "archive-email-all", AllocationGeneration: 1, Epoch: 1,
			Leaders: []distribution.EndpointID{"arcidx-a", "arcidx-b", "arcidx-c"},
			Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	config.Distributions = []distribution.DistributionSpec{
		{Name: "data", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		{Name: "accounts-email", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		{Name: "archive-email", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
	}
	config.Manifests = []*distribution.Manifest{dataManifest, idxManifest, arcIdxManifest}
	config.Placements = []distribution.TablePlacement{
		{Table: "accounts", Distribution: "data", Columns: []string{"/id"}},
		{Table: "archive", Distribution: "data", Columns: []string{"/id"}},
		{Table: "archive_noidx", Distribution: "data", Columns: []string{"/id"}},
		{Table: "accounts_email", Distribution: "accounts-email", Columns: []string{"/email"}},
		{Table: "archive_email", Distribution: "archive-email", Columns: []string{"/email"}},
	}

	for i, letter := range []string{"a", "b", "c"} {
		endpoints[distribution.EndpointID("idx-"+letter)] = fmt.Sprintf("127.0.0.1:%d", 14100+i)
		endpoints[distribution.EndpointID("idx-native-"+letter)] = fmt.Sprintf("127.0.0.1:%d", 14200+i)
		endpoints[distribution.EndpointID("idx-control-"+letter)] = fmt.Sprintf("127.0.0.1:%d", 14300+i)
		endpoints[distribution.EndpointID("arcidx-"+letter)] = fmt.Sprintf("127.0.0.1:%d", 15100+i)
		endpoints[distribution.EndpointID("arcidx-native-"+letter)] = fmt.Sprintf("127.0.0.1:%d", 15200+i)
		endpoints[distribution.EndpointID("arcidx-control-"+letter)] = fmt.Sprintf("127.0.0.1:%d", 15300+i)
	}

	leftDesc := baseDesc
	leftDesc.Distribution = "data"
	leftDesc.Shard = "left"
	leftDesc.AllocationGeneration = 1

	rightDesc := baseDesc
	rightDesc.Distribution = "data"
	rightDesc.Shard = "right"
	rightDesc.AllocationGeneration = 2
	rightDesc.Group.GroupID[0] = 2
	rightDesc.Group.ShardIncarnation[0] = 2

	idxDesc := baseDesc
	idxDesc.Replicas = append([]ReplicatedReplicaDescriptor(nil), baseDesc.Replicas...)
	idxDesc.Distribution = "accounts-email"
	idxDesc.Shard = "accounts-email-all"
	idxDesc.AllocationGeneration = 1
	idxDesc.Command.RoutingVersion = 1
	idxDesc.Command.OwnershipEpoch = 1
	idxDesc.Group.GroupID[0] = 3
	idxDesc.Group.ShardIncarnation[0] = 3
	for i, letter := range []string{"a", "b", "c"} {
		idxDesc.Replicas[i].Endpoint = distribution.EndpointID("idx-" + letter)
		idxDesc.Replicas[i].NativeEndpoint = distribution.EndpointID("idx-native-" + letter)
		idxDesc.Replicas[i].ControlEndpoint = distribution.EndpointID("idx-control-" + letter)
		idxDesc.Replicas[i].StoreID[0] += 40
	}

	arcIdxDesc := baseDesc
	arcIdxDesc.Replicas = append([]ReplicatedReplicaDescriptor(nil), baseDesc.Replicas...)
	arcIdxDesc.Distribution = "archive-email"
	arcIdxDesc.Shard = "archive-email-all"
	arcIdxDesc.AllocationGeneration = 1
	arcIdxDesc.Command.RoutingVersion = 1
	arcIdxDesc.Command.OwnershipEpoch = 1
	arcIdxDesc.Group.GroupID[0] = 4
	arcIdxDesc.Group.ShardIncarnation[0] = 4
	for i, letter := range []string{"a", "b", "c"} {
		arcIdxDesc.Replicas[i].Endpoint = distribution.EndpointID("arcidx-" + letter)
		arcIdxDesc.Replicas[i].NativeEndpoint = distribution.EndpointID("arcidx-native-" + letter)
		arcIdxDesc.Replicas[i].ControlEndpoint = distribution.EndpointID("arcidx-control-" + letter)
		arcIdxDesc.Replicas[i].StoreID[0] += 80
	}

	profiles := []ReplicatedTableProfile{
		{
			Table: "accounts", Relation: 1, PrimaryKeys: []string{"/id"}, SchemaGeneration: 8,
			LogicalSchemaDigest: replication.Digest{10}, MaxKeyBytes: 256, MaxDocumentBytes: 4 << 20,
		},
		{
			Table: "archive", Relation: 2, PrimaryKeys: []string{"/id"}, SchemaGeneration: 8,
			LogicalSchemaDigest: replication.Digest{10}, MaxKeyBytes: 256, MaxDocumentBytes: 4 << 20,
		},
		{
			Table: "archive_noidx", Relation: 3, PrimaryKeys: []string{"/id"}, SchemaGeneration: 8,
			LogicalSchemaDigest: replication.Digest{10}, MaxKeyBytes: 256, MaxDocumentBytes: 4 << 20,
		},
		{
			Table: "accounts_email", Relation: 4, PrimaryKeys: []string{"/email"}, SchemaGeneration: 8,
			LogicalSchemaDigest: replication.Digest{10}, MaxKeyBytes: 256, MaxDocumentBytes: 4 << 20,
		},
		{
			Table: "archive_email", Relation: 5, PrimaryKeys: []string{"/email"}, SchemaGeneration: 8,
			LogicalSchemaDigest: replication.Digest{10}, MaxKeyBytes: 256, MaxDocumentBytes: 4 << 20,
		},
	}

	indexes := []IndexDescriptor{
		{
			IndexID: 19, Incarnation: 1, Table: "accounts", Name: "idx_accounts_email",
			Relation: "accounts_email", Paths: []string{"/email"},
			LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"},
			Flags: IndexGlobal | IndexUnique | IndexOrdered, Lifecycle: IndexReady,
		},
		{
			IndexID: 20, Incarnation: 1, Table: "archive", Name: "idx_archive_email",
			Relation: "archive_email", Paths: []string{"/email"},
			LocatorPaths: []string{"/id"}, PrimaryPaths: []string{"/id"},
			Flags: IndexGlobal | IndexUnique | IndexOrdered, Lifecycle: IndexReady,
		},
	}

	declarations := []ReplicatedTableDeclaration{
		{
			Table:       "accounts",
			CreateTable: `CREATE TABLE accounts (id TEXT PRIMARY KEY, tier TEXT, active BOOLEAN, email TEXT, n INTEGER)`,
		},
		{
			Table:       "archive",
			CreateTable: `CREATE TABLE archive (id TEXT PRIMARY KEY, tier TEXT, email TEXT)`,
		},
		{
			Table:       "archive_noidx",
			CreateTable: `CREATE TABLE archive_noidx (id TEXT PRIMARY KEY, n INTEGER)`,
		},
	}

	snapshot, err := NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, 7, indexes, nil,
		[]ReplicatedShardDescriptor{leftDesc, rightDesc, idxDesc, arcIdxDesc},
		profiles, declarations,
	)
	if err != nil {
		t.Fatal(err)
	}

	cluster := &rf3DMLCluster{
		t:          t,
		snapshot:   snapshot,
		routes:     make(map[raftmember.GroupKey]ReplicatedRoute),
		servers:    make(map[raftmember.GroupKey]*shardservice.Server),
		owners:     make(map[raftmember.GroupKey]shardservice.Ownership),
		kv:         make(map[raftmember.GroupKey]map[replication.RelationID]map[string][]byte),
		groupTable: make(map[raftmember.GroupKey]map[replication.RelationID]string),
	}

	type shardSetup struct {
		dist  distribution.DistributionName
		shard distribution.ShardID
		rels  map[replication.RelationID]string
	}
	setups := []shardSetup{
		{"data", "left", map[replication.RelationID]string{1: "accounts", 2: "archive", 3: "archive_noidx"}},
		{"data", "right", map[replication.RelationID]string{1: "accounts", 2: "archive", 3: "archive_noidx"}},
		{"accounts-email", "accounts-email-all", map[replication.RelationID]string{4: "accounts_email"}},
		{"archive-email", "archive-email-all", map[replication.RelationID]string{5: "archive_email"}},
	}
	for _, s := range setups {
		route, ok := snapshot.ResolveReplicatedRoute(s.dist, s.shard, nil)
		if !ok {
			t.Fatalf("missing route for %s/%s", s.dist, s.shard)
		}
		cluster.routes[route.Group] = route
		cluster.kv[route.Group] = make(map[replication.RelationID]map[string][]byte)
		cluster.groupTable[route.Group] = s.rels
		for rel := range s.rels {
			cluster.kv[route.Group][rel] = make(map[string][]byte)
		}
		own := shardservice.Ownership{
			Distribution:         s.dist,
			Shard:                s.shard,
			AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
			RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
			Epoch:                distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
		}
		db := initializeTestShardStore(t, filepath.Join(t.TempDir(), string(s.shard)+".vdb"), own)
		srv, err := shardservice.NewServer(db, own, shardservice.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		for _, decl := range declarations {
			resp, err := doShardServerRequest(context.Background(), srv, &shardservice.ShardRequest{
				SQL:                  decl.CreateTable,
				Distribution:         own.Distribution,
				Shard:                own.Shard,
				AllocationGeneration: own.AllocationGeneration,
				RoutingVersion:       own.RoutingVersion,
				OwnershipEpoch:       own.Epoch,
				ExecutionMode:        shardservice.ExecutionReadWrite,
			})
			if err != nil {
				t.Fatalf("exec DDL %s: %v", decl.Table, err)
			}
			if resp.Kind == shardservice.ResponseError {
				t.Fatalf("exec DDL %s: %s", decl.Table, resp.ErrorMessage)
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
	cluster.planner = NewExecutor(
		&ReplicatedSQLTransport{Executor: data},
		NewCatalogHolder(snapshot),
		Options{},
	)

	// Find two keys that map to left and right shards respectively.
	var leftKey, rightKey string
	mapper := distribution.NewNativeMapperWithBucketBits(1, 12)
	for i := 0; i < 1000 && (leftKey == "" || rightKey == ""); i++ {
		candidate := fmt.Sprintf("acct-%03d", i)
		pt, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(candidate)})
		if err != nil {
			t.Fatal(err)
		}
		tgt, ok := dataManifest.ResolvePointTarget(pt)
		if !ok {
			t.Fatal("point outside manifest")
		}
		if tgt.Shard == "left" && leftKey == "" {
			leftKey = candidate
		} else if tgt.Shard == "right" && rightKey == "" {
			rightKey = candidate
		}
	}
	if leftKey == "" || rightKey == "" {
		t.Fatalf("failed to find split keys: left=%q right=%q", leftKey, rightKey)
	}
	return cluster, [2]string{leftKey, rightKey}
}

func (c *rf3DMLCluster) findKeysOnShard(shard distribution.ShardID, prefix string, count int) []string {
	c.t.Helper()
	manifest, ok := c.snapshot.Manifest("data")
	if !ok {
		c.t.Fatal("missing data manifest")
	}
	mapper := distribution.NewNativeMapperWithBucketBits(1, 12)
	keys := make([]string, 0, count)
	for i := 0; i < 5000 && len(keys) < count; i++ {
		candidate := fmt.Sprintf("%s-%03d", prefix, i)
		pt, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(candidate)})
		if err != nil {
			c.t.Fatal(err)
		}
		tgt, ok := manifest.ResolvePointTarget(pt)
		if !ok {
			c.t.Fatal("point outside manifest")
		}
		if tgt.Shard == shard {
			keys = append(keys, candidate)
		}
	}
	if len(keys) != count {
		c.t.Fatalf("found %d keys on %s, want %d", len(keys), shard, count)
	}
	return keys
}

func (c *rf3DMLCluster) DoReplicated(
	ctx context.Context,
	endpoint ReplicatedEndpoint,
	req *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	c.mu.Lock()
	route, ok := c.routes[req.Fence.Group]
	if !ok {
		c.mu.Unlock()
		return nil, ErrReplicatedRoute
	}
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group:                route.Group,
			AllocationGeneration: route.AllocationGeneration,
			Command:              route.Command,
			MemberID:             endpoint.Member,
			StoreID:              endpoint.StoreID,
			NodeIncarnation:      endpoint.NodeIncarnation,
			Term:                 3,
		},
		LeaderID: 2, Applied: 20, Commit: 20, CheckpointApplied: 1,
	}
	if req.Operation == shardservice.ReplicatedProbe {
		c.mu.Unlock()
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedHandshake, HasState: true, State: state,
		}, nil
	}
	if endpoint.Member != 2 {
		c.mu.Unlock()
		return nil, ErrReplicatedRoute
	}
	switch req.Operation {
	case shardservice.ReplicatedReadLeader, shardservice.ReplicatedReadFollower:
		val, found := c.kv[route.Group][req.Relation][string(req.Key)]
		c.mu.Unlock()
		if !found {
			return &shardservice.ReplicatedResponse{
				Kind: shardservice.ReplicatedReadMissing, HasState: true, State: state,
				ReadApplied: 20,
			}, nil
		}
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedReadFound, HasState: true, State: state,
			ReadApplied: 20, Value: bytes.Clone(val),
		}, nil
	case shardservice.ReplicatedQueryLeader:
		srv := c.servers[route.Group]
		c.queryCount++
		c.mu.Unlock()
		inner, err := shardservice.DecodeRequest(bytes.NewReader(req.Query))
		if err != nil {
			return nil, err
		}
		resp, err := doShardServerRequest(ctx, srv, inner)
		if err != nil {
			return nil, err
		}
		var encoded bytes.Buffer
		if err := shardservice.EncodeResponse(&encoded, resp); err != nil {
			return nil, err
		}
		return &shardservice.ReplicatedResponse{
			Kind: shardservice.ReplicatedQueryResult, HasState: true, State: state,
			ReadApplied: 20, Value: encoded.Bytes(),
		}, nil
	default:
		c.mu.Unlock()
		return nil, ErrReplicatedRoute
	}
}

// applyTargets atomically validates every CAS precondition across all targets
// (simulating 2PC prepare+commit) before mutating any shard's KV or SQL DB.
func (c *rf3DMLCluster) applyTargets(targets []ReplicatedTransactionTarget) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.onAfterPhase1 != nil {
		hook := c.onAfterPhase1
		c.onAfterPhase1 = nil
		c.mu.Unlock()
		hook()
		c.mu.Lock()
	}
	c.applyCount++

	// Phase A: Validate ALL preconditions atomically across all targets.
	for _, target := range targets {
		relMap, ok := c.kv[target.Route.Group]
		if !ok {
			return 0, ErrReplicatedRoute
		}
		for _, batch := range target.Batches {
			kv := relMap[batch.Relation]
			for _, m := range batch.Mutations {
				existing, exists := kv[string(m.Key)]
				switch m.Kind {
				case replication.MutationPutAbsent:
					if exists {
						return 0, ErrReplicatedTransactionConflict
					}
				case replication.MutationPutAbsentOrEqual:
					if exists && !bytes.Equal(existing, m.Value) {
						return 0, ErrReplicatedTransactionConflict
					}
				case replication.MutationPutPresent:
					// allowed whether exists or not (0 rows if missing)
				case replication.MutationPutDigestEqual:
					if !exists || uint64(len(existing)) != m.ExpectedValueLength ||
						replication.Digest(sha256.Sum256(existing)) != m.ExpectedValueDigest {
						return 0, ErrReplicatedTransactionConflict
					}
				case replication.MutationDeleteDigestEqual, replication.MutationCheckDigestEqual:
					if !exists || uint64(len(existing)) != m.ExpectedValueLength ||
						replication.Digest(sha256.Sum256(existing)) != m.ExpectedValueDigest {
						return 0, ErrReplicatedTransactionConflict
					}
				case replication.MutationCheckAbsent:
					if exists {
						return 0, ErrReplicatedTransactionConflict
					}
				case replication.MutationPut, replication.MutationPutIfAbsent,
					replication.MutationPutConflict, replication.MutationDelete:
					// always admissible
				default:
					return 0, fmt.Errorf("unexpected mutation kind %v", m.Kind)
				}
			}
		}
	}

	// Phase B: Commit all mutations to both KV and shard SQL DBs.
	var affected int64
	for _, target := range targets {
		relMap := c.kv[target.Route.Group]
		srv := c.servers[target.Route.Group]
		own := c.owners[target.Route.Group]
		tableMap := c.groupTable[target.Route.Group]
		for _, batch := range target.Batches {
			kv := relMap[batch.Relation]
			tableName := tableMap[batch.Relation]
			isBase := tableName == "accounts" || tableName == "archive" || tableName == "archive_noidx"
			for _, m := range batch.Mutations {
				_, exists := kv[string(m.Key)]
				switch m.Kind {
				case replication.MutationPutAbsent, replication.MutationPut,
					replication.MutationPutAbsentOrEqual, replication.MutationPutDigestEqual:
					kv[string(m.Key)] = bytes.Clone(m.Value)
					if isBase {
						c.syncSQLUpsert(srv, own, tableName, m.Value)
						affected++
					}
				case replication.MutationPutIfAbsent:
					if !exists {
						kv[string(m.Key)] = bytes.Clone(m.Value)
						if isBase {
							c.syncSQLUpsert(srv, own, tableName, m.Value)
							affected++
						}
					}
				case replication.MutationPutPresent:
					if exists {
						kv[string(m.Key)] = bytes.Clone(m.Value)
						if isBase {
							c.syncSQLUpsert(srv, own, tableName, m.Value)
							affected++
						}
					}
				case replication.MutationPutConflict:
					if isBase {
						affected++
					}
				case replication.MutationDelete, replication.MutationDeleteDigestEqual:
					if exists {
						oldDoc := kv[string(m.Key)]
						delete(kv, string(m.Key))
						if isBase {
							c.syncSQLDelete(srv, own, tableName, oldDoc)
							affected++
						}
					}
				case replication.MutationCheckDigestEqual, replication.MutationCheckAbsent:
					// read-only precondition check: 0 affected rows
				}
			}
		}
	}
	return affected, nil
}

func doShardServerRequest(ctx context.Context, srv *shardservice.Server, req *shardservice.ShardRequest) (*shardservice.ShardResponse, error) {
	cConn, sConn := net.Pipe()
	go func() {
		defer sConn.Close()
		srv.ServeConn(sConn)
	}()
	defer cConn.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = cConn.SetDeadline(dl)
	}
	if err := shardservice.EncodeRequest(cConn, req); err != nil {
		return nil, err
	}
	return shardservice.DecodeResponse(cConn)
}

func (c *rf3DMLCluster) execShardSQL(srv *shardservice.Server, own shardservice.Ownership, query string, params ...shardservice.Param) {
	c.t.Helper()
	resp, err := doShardServerRequest(context.Background(), srv, &shardservice.ShardRequest{
		SQL:                  query,
		Params:               params,
		Distribution:         own.Distribution,
		Shard:                own.Shard,
		AllocationGeneration: own.AllocationGeneration,
		RoutingVersion:       own.RoutingVersion,
		OwnershipEpoch:       own.Epoch,
		ExecutionMode:        shardservice.ExecutionReadWrite,
	})
	if err != nil {
		c.t.Fatalf("execShardSQL %q: %v", query, err)
	}
	if resp.Kind == shardservice.ResponseError {
		c.t.Fatalf("execShardSQL %q: %s", query, resp.ErrorMessage)
	}
}

func (c *rf3DMLCluster) syncSQLUpsert(srv *shardservice.Server, own shardservice.Ownership, table string, doc []byte) {
	c.t.Helper()
	raw, ok, err := vibejson.GetRaw(doc, "/id")
	if err != nil || !ok {
		c.t.Fatalf("missing /id in %s: %v", doc, err)
	}
	id, isText, err := raw.Text()
	if err != nil || !isText {
		c.t.Fatalf("non-text /id in %s: %v", doc, err)
	}
	c.execShardSQL(srv, own, `DELETE FROM `+table+` WHERE id = ?`, shardservice.StringParam(id))
	c.execShardSQL(srv, own, `INSERT INTO `+table+` VALUES (?)`, shardservice.DocumentBytesParam(doc))
}

func (c *rf3DMLCluster) syncSQLDelete(srv *shardservice.Server, own shardservice.Ownership, table string, oldDoc []byte) {
	c.t.Helper()
	raw, ok, err := vibejson.GetRaw(oldDoc, "/id")
	if err != nil || !ok {
		return
	}
	id, isText, err := raw.Text()
	if err != nil || !isText {
		return
	}
	c.execShardSQL(srv, own, `DELETE FROM `+table+` WHERE id = ?`, shardservice.StringParam(id))
}

func (c *rf3DMLCluster) seedAccount(ctx context.Context, id, tier, email string, active bool, n int) {
	c.t.Helper()
	doc := fmt.Sprintf(`{"active":%t,"email":%q,"id":%q,"n":%d,"tier":%q}`, active, email, id, n, tier)
	targets, handled, err := c.planner.planReplicatedSQLTransactionWithData(
		ctx, c.snapshot, []Query{{
			SQL:    `INSERT INTO accounts VALUES (?)`,
			Params: []shardservice.Param{shardservice.DocumentParam(doc)},
			Class:  ClassBatch,
		}}, c.planner.profileFor(ClassBatch), c.data,
	)
	if err != nil || !handled || len(targets) == 0 {
		c.t.Fatalf("seedAccount %s: handled=%v targets=%d err=%v", id, handled, len(targets), err)
	}
	if _, err := c.applyTargets(targets); err != nil {
		c.t.Fatalf("seedAccount apply %s: %v", id, err)
	}
}

func (c *rf3DMLCluster) globalIndexCount(dist distribution.DistributionName, shard distribution.ShardID, rel replication.RelationID) int {
	c.t.Helper()
	route, ok := c.snapshot.ResolveReplicatedRoute(dist, shard, nil)
	if !ok {
		c.t.Fatalf("missing route %s/%s", dist, shard)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.kv[route.Group][rel])
}

func (c *rf3DMLCluster) hasGlobalIndexKey(table, indexName string, dist distribution.DistributionName, shard distribution.ShardID, rel replication.RelationID, email, id string) bool {
	c.t.Helper()
	route, ok := c.snapshot.ResolveReplicatedRoute(dist, shard, nil)
	if !ok {
		c.t.Fatalf("missing route %s/%s", dist, shard)
	}
	prog, err := c.snapshot.compileGlobalIndex(table, indexName, false)
	if err != nil {
		c.t.Fatalf("compileGlobalIndex %s.%s: %v", table, indexName, err)
	}
	var ws GlobalIndexWorkspace
	idxRoute, err := prog.RouteScalars(
		[]distribution.Scalar{distribution.NewString(email)},
		[]distribution.Scalar{distribution.NewString(id)},
		&ws,
	)
	if err != nil {
		c.t.Fatalf("RouteScalars %s/%s: %v", email, id, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, exists := c.kv[route.Group][rel][string(idxRoute.EntryKey)]
	return exists
}

func rf3TestAuthContext(t testing.TB) context.Context {
	t.Helper()
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{
		Node: [16]byte{0x77}, Generation: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	return ctx
}

func TestRF3DistributedDMLNonPKUpdateOrderLimitReturningAndGlobalIndex(t *testing.T) {
	cluster, _ := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)

	leftKeys := cluster.findKeysOnShard("left", "acc", 2)
	rightKeys := cluster.findKeysOnShard("right", "acc", 2)
	allFree := []string{leftKeys[0], leftKeys[1], rightKeys[0]}
	sort.Strings(allFree)

	cluster.seedAccount(ctx, leftKeys[0], "free", leftKeys[0]+"@ex.com", true, 10)
	cluster.seedAccount(ctx, leftKeys[1], "free", leftKeys[1]+"@ex.com", true, 20)
	cluster.seedAccount(ctx, rightKeys[0], "free", rightKeys[0]+"@ex.com", true, 30)
	cluster.seedAccount(ctx, rightKeys[1], "pro", rightKeys[1]+"@ex.com", true, 40)

	if got := cluster.globalIndexCount("accounts-email", "accounts-email-all", 4); got != 4 {
		t.Fatalf("initial global index entries = %d, want 4", got)
	}

	// Non-PK WHERE + computed SET + ORDER BY + LIMIT + RETURNING across 2 shards + global index!
	q := Query{
		SQL:    `UPDATE accounts SET active = FALSE, email = email || '.old' WHERE tier = ? ORDER BY id LIMIT 2 RETURNING id`,
		Params: []shardservice.Param{shardservice.StringParam("free")},
		Class:  ClassBatch,
	}
	targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{q}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled {
		t.Fatalf("plan non-PK UPDATE: handled=%v err=%v", handled, err)
	}
	if len(targets) == 0 {
		t.Fatal("expected non-empty targets for non-PK UPDATE")
	}

	// Verify EVERY base mutation is CAS-guarded with MutationPutDigestEqual.
	baseMutations := 0
	for _, target := range targets {
		for _, batch := range target.Batches {
			if batch.Relation == 1 {
				for _, m := range batch.Mutations {
					baseMutations++
					if m.Kind != replication.MutationPutDigestEqual || m.ExpectedValueLength == 0 || m.ExpectedValueDigest == (replication.Digest{}) {
						t.Fatalf("base mutation not CAS-fenced: %+v", m)
					}
				}
			}
		}
	}
	if baseMutations != 2 {
		t.Fatalf("baseMutations = %d, want 2", baseMutations)
	}

	// Verify RETURNING docs are in exact ORDER BY id order (top 2 of allFree).
	if len(targets[0].ReturningDocs) != 2 {
		t.Fatalf("ReturningDocs len = %d, want 2", len(targets[0].ReturningDocs))
	}
	for i, wantID := range allFree[:2] {
		raw, ok, err := vibejson.GetRaw(targets[0].ReturningDocs[i], "/id")
		if err != nil || !ok {
			t.Fatalf("returning doc %d missing /id: %s", i, targets[0].ReturningDocs[i])
		}
		gotID, _, _ := raw.Text()
		if gotID != wantID {
			t.Fatalf("returning[%d].id = %q, want %q", i, gotID, wantID)
		}
	}

	affected, err := cluster.applyTargets(targets)
	if err != nil || affected != 2 {
		t.Fatalf("applyTargets: affected=%d err=%v", affected, err)
	}

	// Verify global index was atomically updated: old emails gone, new emails present!
	if got := cluster.globalIndexCount("accounts-email", "accounts-email-all", 4); got != 4 {
		t.Fatalf("post-update global index count = %d, want 4", got)
	}
	for _, updatedID := range allFree[:2] {
		if cluster.hasGlobalIndexKey("accounts", "idx_accounts_email", "accounts-email", "accounts-email-all", 4, updatedID+"@ex.com", updatedID) {
			t.Fatalf("stale global index entry still present for %s", updatedID)
		}
		if !cluster.hasGlobalIndexKey("accounts", "idx_accounts_email", "accounts-email", "accounts-email-all", 4, updatedID+"@ex.com.old", updatedID) {
			t.Fatalf("new global index entry missing for %s", updatedID)
		}
	}
	// 3rd free row and pro row must remain untouched.
	if !cluster.hasGlobalIndexKey("accounts", "idx_accounts_email", "accounts-email", "accounts-email-all", 4, allFree[2]+"@ex.com", allFree[2]) {
		t.Fatalf("3rd free row index unexpectedly modified")
	}
	if !cluster.hasGlobalIndexKey("accounts", "idx_accounts_email", "accounts-email", "accounts-email-all", 4, rightKeys[1]+"@ex.com", rightKeys[1]) {
		t.Fatalf("pro row index unexpectedly modified")
	}
}

func TestRF3DistributedDMLNonPKDeleteOrderLimitReturningAndGlobalIndex(t *testing.T) {
	cluster, _ := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)

	leftKeys := cluster.findKeysOnShard("left", "del", 2)
	rightKeys := cluster.findKeysOnShard("right", "del", 2)
	allFree := []string{leftKeys[0], leftKeys[1], rightKeys[0]}
	sort.Strings(allFree)

	cluster.seedAccount(ctx, leftKeys[0], "free", leftKeys[0]+"@ex.com", true, 1)
	cluster.seedAccount(ctx, leftKeys[1], "free", leftKeys[1]+"@ex.com", true, 2)
	cluster.seedAccount(ctx, rightKeys[0], "free", rightKeys[0]+"@ex.com", true, 3)
	cluster.seedAccount(ctx, rightKeys[1], "pro", rightKeys[1]+"@ex.com", true, 4)

	q := Query{
		SQL:    `DELETE FROM accounts WHERE tier = ? ORDER BY id DESC LIMIT 2 RETURNING id`,
		Params: []shardservice.Param{shardservice.StringParam("free")},
		Class:  ClassBatch,
	}
	targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{q}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled {
		t.Fatalf("plan non-PK DELETE: handled=%v err=%v", handled, err)
	}

	// Verify EVERY base mutation is CAS-fenced with MutationDeleteDigestEqual.
	baseMutations := 0
	for _, target := range targets {
		for _, batch := range target.Batches {
			if batch.Relation == 1 {
				for _, m := range batch.Mutations {
					baseMutations++
					if m.Kind != replication.MutationDeleteDigestEqual || m.ExpectedValueLength == 0 || m.ExpectedValueDigest == (replication.Digest{}) {
						t.Fatalf("delete mutation not CAS-fenced: %+v", m)
					}
				}
			}
		}
	}
	if baseMutations != 2 {
		t.Fatalf("baseMutations = %d, want 2", baseMutations)
	}

	// ORDER BY id DESC LIMIT 2 -> top 2 descending are allFree[2], allFree[1].
	wantOrder := []string{allFree[2], allFree[1]}
	if len(targets[0].ReturningDocs) != 2 {
		t.Fatalf("ReturningDocs len = %d, want 2", len(targets[0].ReturningDocs))
	}
	for i, wantID := range wantOrder {
		raw, ok, _ := vibejson.GetRaw(targets[0].ReturningDocs[i], "/id")
		if !ok {
			t.Fatalf("missing /id in returning[%d]", i)
		}
		gotID, _, _ := raw.Text()
		if gotID != wantID {
			t.Fatalf("returning[%d].id = %q, want %q", i, gotID, wantID)
		}
	}

	affected, err := cluster.applyTargets(targets)
	if err != nil || affected != 2 {
		t.Fatalf("applyTargets: affected=%d err=%v", affected, err)
	}

	// Global index entries for BOTH deleted rows must be atomically cleaned up.
	if got := cluster.globalIndexCount("accounts-email", "accounts-email-all", 4); got != 2 {
		t.Fatalf("post-delete global index count = %d, want 2", got)
	}
	for _, deletedID := range wantOrder {
		if cluster.hasGlobalIndexKey("accounts", "idx_accounts_email", "accounts-email", "accounts-email-all", 4, deletedID+"@ex.com", deletedID) {
			t.Fatalf("deleted row %s still present in global index", deletedID)
		}
	}
	if !cluster.hasGlobalIndexKey("accounts", "idx_accounts_email", "accounts-email", "accounts-email-all", 4, allFree[0]+"@ex.com", allFree[0]) {
		t.Fatalf("surviving free row %s missing from global index", allFree[0])
	}
}

func TestRF3DistributedDMLZeroRowShortCircuitNoRaftProposals(t *testing.T) {
	cluster, keys := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)
	cluster.seedAccount(ctx, keys[0], "pro", keys[0]+"@ex.com", true, 1)

	ledger := new(typedServiceLedger)
	pins := new(typedServicePinStop)
	topology := durableFaultTopology(t, durableFaultTargets(t))
	current := topology.Current()
	current.Generation = 7
	if err := topology.Publish(*current); err != nil {
		t.Fatal(err)
	}
	service, err := newDurableRequestService(topology, ledger, typedServiceRunnerStop{}, pins)
	if err != nil {
		t.Fatal(err)
	}
	durableExec, err := NewDurableSQLRequestExecutor(DurableSQLRequestExecutorOptions{
		Planner:           cluster.planner,
		ReplicatedData:    cluster.data,
		Requests:          service,
		RecoveryLease:     time.Second,
		PlanningLeaseSpan: 64,
	})
	if err != nil {
		t.Fatal(err)
	}

	tenant := []byte("zero-row-tenant")
	cases := []struct {
		name  string
		query Query
	}{
		{
			name:  "non-PK UPDATE 0 rows",
			query: Query{SQL: `UPDATE accounts SET active = FALSE WHERE tier = 'missing'`, Class: ClassBatch},
		},
		{
			name:  "non-PK DELETE 0 rows",
			query: Query{SQL: `DELETE FROM accounts WHERE tier = 'missing'`, Class: ClassBatch},
		},
		{
			name:  "INSERT SELECT 0 rows",
			query: Query{SQL: `INSERT INTO archive (id, tier, email) SELECT id, tier, email FROM accounts WHERE tier = 'missing'`, Class: ClassBatch},
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reqKey := requestledger.RequestKey{
				Scope:          requestledger.ScopeAuthenticated,
				Principal:      requestledger.PrincipalID{0x51},
				Request:        requestledger.RequestID{byte(i + 1)},
				TenantDigest:   requestledger.Digest(sha256.Sum256(tenant)),
				IssuerEpoch:    1,
				IssuerLane:     requestledger.IssuerLane{0x52},
				IssuerSequence: uint64(i + 1),
			}
			res, execErr := durableExec.Execute(ctx, reqKey, tenant, []Query{tc.query})
			if execErr != nil {
				t.Fatalf("Execute error = %v, want nil", execErr)
			}
			if res.Result == nil || res.Result.RowsAffected != 0 || res.Result.Kind != shardservice.ResponseCompletion {
				t.Fatalf("unexpected result = %+v", res.Result)
			}
			if ledger.applies != 0 || pins.called != 0 {
				t.Fatalf("zero-row DML triggered Raft proposals: ledger.applies=%d pins=%d", ledger.applies, pins.called)
			}
		})
	}
}

func TestRF3DistributedDMLCASConflictOnConcurrentModification(t *testing.T) {
	cluster, keys := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)
	cluster.seedAccount(ctx, keys[0], "free", keys[0]+"@ex.com", true, 10)
	cluster.seedAccount(ctx, keys[1], "free", keys[1]+"@ex.com", true, 20)

	// Plan non-PK UPDATE across both shards.
	targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   `UPDATE accounts SET active = FALSE WHERE tier = 'free'`,
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(targets) != 2 {
		t.Fatalf("plan UPDATE: handled=%v targets=%d err=%v", handled, len(targets), err)
	}

	// Simulate a concurrent modification to keys[0] between Phase 1 and Phase 2!
	cluster.onAfterPhase1 = func() {
		concurrentTargets, _, concErr := cluster.planner.planReplicatedSQLTransactionWithData(
			ctx, cluster.snapshot, []Query{{
				SQL:    `UPDATE accounts SET tier = 'pro' WHERE id = ?`,
				Params: []shardservice.Param{shardservice.StringParam(keys[0])},
				Class:  ClassBatch,
			}}, cluster.planner.profileFor(ClassBatch), cluster.data,
		)
		if concErr != nil {
			t.Fatalf("concurrent update plan: %v", concErr)
		}
		if _, err := cluster.applyTargets(concurrentTargets); err != nil {
			t.Fatalf("concurrent update apply: %v", err)
		}
	}

	// Phase 2 MUST fail closed with CAS conflict!
	if _, err := cluster.applyTargets(targets); !errors.Is(err, ErrReplicatedTransactionConflict) {
		t.Fatalf("Phase 2 apply err = %v, want ErrReplicatedTransactionConflict", err)
	}

	// Verify neither keys[0] (now 'pro', active=true) nor keys[1] (still active=true) was clobbered!
	res, err := cluster.planner.Query(ctx, Query{
		SQL: `SELECT id, tier, active FROM accounts ORDER BY id`, Class: ClassBatch,
	})
	if err != nil || res.Rows.Len() != 2 {
		t.Fatalf("post-conflict read: rows=%d err=%v", res.Rows.Len(), err)
	}
	for _, row := range shardservice.JSONRows(&res.Rows) {
		if string(row[2].Bytes) != "true" {
			t.Fatalf("row %s had active=%s after aborted CAS transaction, want true", row[0].Bytes, row[2].Bytes)
		}
	}

	// Also verify CAS conflict for non-PK DELETE!
	delTargets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   `DELETE FROM accounts WHERE tier = 'free'`,
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(delTargets) != 2 {
		t.Fatalf("plan DELETE: handled=%v targets=%d err=%v", handled, len(delTargets), err)
	}
	cluster.onAfterPhase1 = func() {
		concurrentTargets, _, concErr := cluster.planner.planReplicatedSQLTransactionWithData(
			ctx, cluster.snapshot, []Query{{
				SQL:    `UPDATE accounts SET tier = 'enterprise' WHERE id = ?`,
				Params: []shardservice.Param{shardservice.StringParam(keys[1])},
				Class:  ClassBatch,
			}}, cluster.planner.profileFor(ClassBatch), cluster.data,
		)
		if concErr != nil {
			t.Fatalf("concurrent update plan: %v", concErr)
		}
		if _, err := cluster.applyTargets(concurrentTargets); err != nil {
			t.Fatalf("concurrent update apply: %v", err)
		}
	}
	if _, err := cluster.applyTargets(delTargets); !errors.Is(err, ErrReplicatedTransactionConflict) {
		t.Fatalf("DELETE Phase 2 apply err = %v, want ErrReplicatedTransactionConflict", err)
	}
}

func TestRF3DistributedDMLInsertSelectCrossTableOnConflictAndReturning(t *testing.T) {
	cluster, keys := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)

	cluster.seedAccount(ctx, keys[0], "free", keys[0]+"@ex.com", true, 10)
	cluster.seedAccount(ctx, keys[1], "free", keys[1]+"@ex.com", true, 20)

	// 1. Cross-table INSERT INTO archive (cols...) SELECT ... ORDER BY ... RETURNING id (with global index on archive.email!)
	targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:    `INSERT INTO archive (id, tier, email) SELECT id, tier, email FROM accounts WHERE tier = ? ORDER BY id RETURNING id`,
			Params: []shardservice.Param{shardservice.StringParam("free")},
			Class:  ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled {
		t.Fatalf("plan INSERT SELECT with global index + RETURNING: handled=%v err=%v", handled, err)
	}
	if len(targets[0].ReturningDocs) != 2 {
		t.Fatalf("ReturningDocs len = %d, want 2", len(targets[0].ReturningDocs))
	}
	affected, err := cluster.applyTargets(targets)
	if err != nil || affected != 2 {
		t.Fatalf("apply INSERT SELECT: affected=%d err=%v", affected, err)
	}
	if got := cluster.globalIndexCount("archive-email", "archive-email-all", 5); got != 2 {
		t.Fatalf("archive global index count = %d, want 2", got)
	}
	for _, k := range keys {
		if !cluster.hasGlobalIndexKey("archive", "idx_archive_email", "archive-email", "archive-email-all", 5, k+"@ex.com", k) {
			t.Fatalf("archive global index missing %s", k)
		}
	}

	// 2. Cross-table INSERT ... SELECT ... ON CONFLICT (id) DO NOTHING
	nothingTargets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   `INSERT INTO archive_noidx (id, n) SELECT id, n FROM accounts WHERE tier = 'free' ON CONFLICT (id) DO NOTHING`,
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(nothingTargets) == 0 {
		t.Fatalf("plan INSERT SELECT ON CONFLICT DO NOTHING: handled=%v targets=%d err=%v", handled, len(nothingTargets), err)
	}
	for _, tgt := range nothingTargets {
		for _, batch := range tgt.Batches {
			for _, m := range batch.Mutations {
				if m.Kind != replication.MutationPutIfAbsent {
					t.Fatalf("ON CONFLICT DO NOTHING mutation kind = %v, want MutationPutIfAbsent", m.Kind)
				}
			}
		}
	}
	affected, err = cluster.applyTargets(nothingTargets)
	if err != nil || affected != 2 {
		t.Fatalf("first DO NOTHING apply: affected=%d err=%v", affected, err)
	}
	// Re-applying same DO NOTHING batch should affect 0 rows!
	affected, err = cluster.applyTargets(nothingTargets)
	if err != nil || affected != 0 {
		t.Fatalf("second DO NOTHING apply: affected=%d err=%v, want 0", affected, err)
	}

	// 3. Whole-document INSERT ... SELECT "$doc" ... ON CONFLICT DO NOTHING
	wholeTargets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   `INSERT INTO archive_noidx SELECT "$doc" FROM accounts WHERE tier = 'free' ON CONFLICT DO NOTHING`,
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(wholeTargets) == 0 {
		t.Fatalf("plan whole-doc INSERT SELECT ON CONFLICT DO NOTHING: handled=%v targets=%d err=%v", handled, len(wholeTargets), err)
	}
	wholeCount := 0
	for _, tgt := range wholeTargets {
		for _, batch := range tgt.Batches {
			for _, m := range batch.Mutations {
				if m.Kind != replication.MutationPutIfAbsent {
					t.Fatalf("whole-doc ON CONFLICT DO NOTHING kind = %v, want MutationPutIfAbsent", m.Kind)
				}
				wholeCount++
			}
		}
	}
	if wholeCount != 2 {
		t.Fatalf("wholeCount = %d, want 2", wholeCount)
	}
}

func TestRF3DistributedDMLBoundedCapsFailClosed(t *testing.T) {
	cluster, _ := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)

	leftKeys := cluster.findKeysOnShard("left", "cap", 2)
	rightKeys := cluster.findKeysOnShard("right", "cap", 2)
	cluster.seedAccount(ctx, leftKeys[0], "free", leftKeys[0]+"@ex.com", true, 1)
	cluster.seedAccount(ctx, leftKeys[1], "free", leftKeys[1]+"@ex.com", true, 2)
	cluster.seedAccount(ctx, rightKeys[0], "free", rightKeys[0]+"@ex.com", true, 3)

	// Tight row cap: 2 mutations max, 3 rows match -> fail closed with ErrTransactionMutationLimit!
	tightRowProfile := cluster.planner.profileFor(ClassBatch)
	tightRowProfile.MaxTransactionMutations = 2

	for _, sqlText := range []string{
		`UPDATE accounts SET active = FALSE WHERE tier = 'free'`,
		`DELETE FROM accounts WHERE tier = 'free'`,
		`INSERT INTO archive_noidx (id, n) SELECT id, n FROM accounts WHERE tier = 'free'`,
	} {
		targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
			ctx, cluster.snapshot, []Query{{SQL: sqlText, Class: ClassBatch}}, tightRowProfile, cluster.data,
		)
		if !handled || !errors.Is(err, ErrTransactionMutationLimit) || len(targets) != 0 {
			t.Fatalf("row cap %q: handled=%v targets=%d err=%v, want ErrTransactionMutationLimit", sqlText, handled, len(targets), err)
		}
	}

	// Tight byte cap: 32 bytes max -> fail closed with ErrTransactionByteLimit!
	tightByteProfile := cluster.planner.profileFor(ClassBatch)
	tightByteProfile.MaxTransactionBytes = 32

	for _, sqlText := range []string{
		`UPDATE accounts SET active = FALSE WHERE tier = 'free'`,
		`DELETE FROM accounts WHERE tier = 'free'`,
		`INSERT INTO archive_noidx (id, n) SELECT id, n FROM accounts WHERE tier = 'free'`,
	} {
		targets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
			ctx, cluster.snapshot, []Query{{SQL: sqlText, Class: ClassBatch}}, tightByteProfile, cluster.data,
		)
		if !handled || !errors.Is(err, ErrTransactionByteLimit) || len(targets) != 0 {
			t.Fatalf("byte cap %q: handled=%v targets=%d err=%v, want ErrTransactionByteLimit", sqlText, handled, len(targets), err)
		}
	}
}

func TestRF3DistributedDMLPrimaryKeyMoveAndUnfilteredAndDirectEligibility(t *testing.T) {
	cluster, keys := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)
	cluster.seedAccount(ctx, keys[0], "free", keys[0]+"@ex.com", true, 1)

	// 1. Primary key move in non-PK UPDATE must fail closed with ErrWriteShardKeyMove.
	_, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   `UPDATE accounts SET id = 'moved-key' WHERE tier = 'free'`,
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if !handled || !errors.Is(err, ErrWriteShardKeyMove) {
		t.Fatalf("PK move err = %v (handled=%v), want ErrWriteShardKeyMove", err, handled)
	}

	// 2. Non-PK UPDATE matching 1 row on 1 shard must NOT be preparedDirectEligible!
	oneRowTargets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   `UPDATE accounts SET active = FALSE WHERE tier = 'free'`,
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(oneRowTargets) != 1 {
		t.Fatalf("single-row non-PK UPDATE plan: handled=%v targets=%d err=%v", handled, len(oneRowTargets), err)
	}
	if preparedDirectEligibleWithSnapshot(
		cluster.snapshot,
		[]Query{{SQL: `UPDATE accounts SET active = FALSE WHERE tier = 'free'`, Class: ClassBatch}},
		oneRowTargets,
	) {
		t.Fatal("non-PK UPDATE must not be preparedDirectEligible")
	}

	// 3. Unfiltered UPDATE (no WHERE) works with CAS fencing.
	unfilteredUpdate, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   `UPDATE accounts SET active = FALSE`,
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(unfilteredUpdate) != 1 {
		t.Fatalf("unfiltered UPDATE plan: handled=%v targets=%d err=%v", handled, len(unfilteredUpdate), err)
	}
	if affected, err := cluster.applyTargets(unfilteredUpdate); err != nil || affected != 1 {
		t.Fatalf("unfiltered UPDATE apply: affected=%d err=%v", affected, err)
	}

	// 4. Unfiltered DELETE (no WHERE) works with CAS fencing and cleans up global index.
	unfilteredDelete, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   `DELETE FROM accounts`,
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(unfilteredDelete) != 2 {
		t.Fatalf("unfiltered DELETE plan: handled=%v targets=%d err=%v", handled, len(unfilteredDelete), err)
	}
	if affected, err := cluster.applyTargets(unfilteredDelete); err != nil || affected != 1 {
		t.Fatalf("unfiltered DELETE apply: affected=%d err=%v", affected, err)
	}
	if got := cluster.globalIndexCount("accounts-email", "accounts-email-all", 4); got != 0 {
		t.Fatalf("global index count after unfiltered DELETE = %d, want 0", got)
	}
	// Verify sqlast import used if needed
	_ = sqlast.KindSelect
}

func TestRF3DistributedDMLZeroRowReplayPreservesCommittedOutcome(t *testing.T) {
	cluster, keys := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)
	cluster.seedAccount(ctx, keys[0], "pro", keys[0]+"@ex.com", true, 1)

	tenant := []byte("replay-zero-row-tenant")
	query := Query{SQL: `DELETE FROM accounts WHERE tier = 'free'`, Class: ClassBatch}
	reqKey := requestledger.RequestKey{
		Scope:          requestledger.ScopeAuthenticated,
		Principal:      requestledger.PrincipalID{0x61},
		Request:        requestledger.RequestID{0x62},
		TenantDigest:   requestledger.Digest(sha256.Sum256(tenant)),
		IssuerEpoch:    1,
		IssuerLane:     requestledger.IssuerLane{0x63},
		IssuerSequence: 9,
	}
	reqDigest := requestledger.Digest(replicatedSQLTransactionRequestDigest([]Query{query}))
	termContract := replication.Digest{0x11}
	resultRaw, err := AppendDurableRequestResult(nil, DurableRequestResult{
		Committed:               true,
		CommitTimestamp:         testTransactionTimestamp,
		AffectedRows:            5,
		Transaction:             distributedtxn.ID{0x15},
		CatalogGeneration:       7,
		ShardsFanned:            2,
		TransitionTag:           1,
		TerminalStateDigest:     replication.Digest{0x13},
		TerminalContractDigest:  termContract,
		RetirementWitnessDigest: replication.Digest{0x14},
		Payload:                 []byte("retained-result"),
	})
	if err != nil {
		t.Fatal(err)
	}
	keyDigest, err := requestledger.KeyDigest(reqKey)
	if err != nil {
		t.Fatal(err)
	}
	ledger := &typedServiceLedger{
		head: requestledger.HeadRecord{
			Key:           reqKey,
			RequestDigest: reqDigest,
			PlanRoot:      requestledger.Digest{2},
			Revision:      9,
			Phase:         requestledger.PhaseTerminal,
		},
		terminal: requestledger.TerminalRecord{
			KeyDigest:              keyDigest,
			RequestDigest:          reqDigest,
			PlanRoot:               requestledger.Digest{2},
			Revision:               9,
			Result:                 resultRaw,
			ResultDigest:           requestledger.ResultDigest(resultRaw),
			CatalogGeneration:      7,
			TerminalContractDigest: requestledger.Digest(termContract),
			AckToken:               requestledger.AckToken{1},
		},
	}
	pins := new(typedServicePinStop)
	topology := durableFaultTopology(t, durableFaultTargets(t))
	current := topology.Current()
	current.Generation = 7
	if err := topology.Publish(*current); err != nil {
		t.Fatal(err)
	}
	service, err := newDurableRequestService(topology, ledger, typedServiceRunnerStop{}, pins)
	if err != nil {
		t.Fatal(err)
	}
	durableExec, err := NewDurableSQLRequestExecutor(DurableSQLRequestExecutorOptions{
		Planner:           cluster.planner,
		ReplicatedData:    cluster.data,
		Requests:          service,
		RecoveryLease:     time.Second,
		PlanningLeaseSpan: 64,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Phase 1 now matches 0 rows (e.g. previous execution already deleted them),
	// so Execute MUST replay the retained terminal ledger record (RowsAffected=5)
	// rather than falsely returning RowsAffected=0.
	res, execErr := durableExec.Execute(ctx, reqKey, tenant, []Query{query})
	if execErr != nil {
		t.Fatalf("Execute replay error = %v, want nil", execErr)
	}
	if res.Result == nil || res.Result.RowsAffected != 5 {
		t.Fatalf("replayed RowsAffected = %+v, want 5", res.Result)
	}
	if ledger.applies != 0 || pins.called != 0 {
		t.Fatalf("replay triggered Raft proposals: applies=%d pins=%d", ledger.applies, pins.called)
	}
}

func TestRF3DistributedDMLEdgeCasesCommentsReturningParamsMultiStmtAndOffset(t *testing.T) {
	cluster, _ := newRF3DMLCluster(t)
	ctx := rf3TestAuthContext(t)
	leftKeys := cluster.findKeysOnShard("left", "edge", 2)
	rightKeys := cluster.findKeysOnShard("right", "edge", 2)
	cluster.seedAccount(ctx, leftKeys[0], "free", leftKeys[0]+"@ex.com", true, 10)
	cluster.seedAccount(ctx, leftKeys[1], "free", leftKeys[1]+"@ex.com", true, 20)
	cluster.seedAccount(ctx, rightKeys[0], "free", rightKeys[0]+"@ex.com", true, 30)
	cluster.seedAccount(ctx, rightKeys[1], "pro", rightKeys[1]+"@ex.com", true, 40)

	// 1. UPDATE & DELETE with multiple SET/WHERE/LIMIT '?' parameters + RETURNING.
	updRetTargets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL: `UPDATE accounts SET active = ?, n = n + ? WHERE tier = ? ORDER BY id LIMIT ? RETURNING id`,
			Params: []shardservice.Param{
				shardservice.BoolParam(false),
				shardservice.NumberParam("5"),
				shardservice.StringParam("free"),
				shardservice.NumberParam("1"),
			},
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(updRetTargets) == 0 || len(updRetTargets[0].ReturningDocs) != 1 {
		t.Fatalf("UPDATE with multi params + LIMIT ? + RETURNING: handled=%v targets=%d err=%v", handled, len(updRetTargets), err)
	}
	delRetTargets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL: `DELETE FROM accounts WHERE tier = ? ORDER BY id LIMIT ? RETURNING id`,
			Params: []shardservice.Param{
				shardservice.StringParam("free"),
				shardservice.NumberParam("1"),
			},
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(delRetTargets) == 0 || len(delRetTargets[0].ReturningDocs) != 1 {
		t.Fatalf("DELETE with WHERE/LIMIT ? + RETURNING: handled=%v targets=%d err=%v", handled, len(delRetTargets), err)
	}

	// 2. Leading/inline SQL comments containing '?' and keywords must not break UPDATE rewrite.
	commentTargets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL: "/* batch? SET WHERE */ UPDATE accounts SET active = ? -- trailing? comment\n WHERE tier = ? ORDER BY id LIMIT 1",
			Params: []shardservice.Param{
				shardservice.BoolParam(false),
				shardservice.StringParam("free"),
			},
			Class: ClassBatch,
		}}, cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(commentTargets) == 0 {
		t.Fatalf("UPDATE with SQL comments: handled=%v targets=%d err=%v", handled, len(commentTargets), err)
	}

	// 3. Unsupported blind ON CONFLICT DO NOTHING + global index (without RETURNING)
	// must fail closed BEFORE executing any Phase-1 distributed scatter reads (even on 0-row WHERE).
	beforeQueries := cluster.queryCount
	for _, badSQL := range []string{
		`INSERT INTO archive (id, tier, email) SELECT id, tier, email FROM accounts WHERE tier = 'missing' ON CONFLICT (id) DO NOTHING`,
	} {
		_, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
			ctx, cluster.snapshot, []Query{{SQL: badSQL, Class: ClassBatch}},
			cluster.planner.profileFor(ClassBatch), cluster.data,
		)
		if !handled || !errors.Is(err, ErrReplicatedSQLTransactionUnsupported) {
			t.Fatalf("unsupported %q: handled=%v err=%v, want ErrReplicatedSQLTransactionUnsupported", badSQL, handled, err)
		}
	}
	if cluster.queryCount != beforeQueries {
		t.Fatalf("unsupported INSERT ... SELECT performed %d Phase-1 queries, want 0", cluster.queryCount-beforeQueries)
	}
	// INSERT ... SELECT ... ON CONFLICT (id) DO NOTHING RETURNING id succeeds cleanly
	// and returns 0 targets/rows when the source SELECT produces 0 rows.
	emptyConflictRetTargets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   `INSERT INTO archive_noidx (id, n) SELECT id, n FROM accounts WHERE tier = 'missing' ON CONFLICT (id) DO NOTHING RETURNING id`,
			Class: ClassBatch,
		}},
		cluster.planner.profileFor(ClassBatch), cluster.data,
	)
	if err != nil || !handled || len(emptyConflictRetTargets) != 0 {
		t.Fatalf("0-row INSERT ... SELECT ON CONFLICT DO NOTHING RETURNING: handled=%v targets=%d err=%v", handled, len(emptyConflictRetTargets), err)
	}

	// 4. Multi-statement batch: prior fixed INSERT consumes mutation budget so Phase-1 UPDATE fails closed.
	tightMulti := cluster.planner.profileFor(ClassBatch)
	tightMulti.MaxTransactionMutations = 2
	_, handled, err = cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{
			{
				SQL: `INSERT INTO archive_noidx VALUES (?), (?)`,
				Params: []shardservice.Param{
					shardservice.DocumentParam(`{"id":"fixed-1","n":1}`),
					shardservice.DocumentParam(`{"id":"fixed-2","n":2}`),
				},
				Class: ClassBatch,
			},
			{
				SQL:   `UPDATE accounts SET active = FALSE WHERE tier = 'free'`,
				Class: ClassBatch,
			},
		}, tightMulti, cluster.data,
	)
	if !handled || !errors.Is(err, ErrTransactionMutationLimit) {
		t.Fatalf("multi-statement mutation budget: handled=%v err=%v, want ErrTransactionMutationLimit", handled, err)
	}

	// 5. INSERT ... SELECT with ORDER BY ... LIMIT 1 OFFSET 1 must succeed when MaxTransactionMutations == 1!
	offsetProfile := cluster.planner.profileFor(ClassBatch)
	offsetProfile.MaxTransactionMutations = 1
	offsetTargets, handled, err := cluster.planner.planReplicatedSQLTransactionWithData(
		ctx, cluster.snapshot, []Query{{
			SQL:   `INSERT INTO archive_noidx (id, n) SELECT id, n FROM accounts WHERE tier = 'free' ORDER BY id LIMIT 1 OFFSET 1`,
			Class: ClassBatch,
		}}, offsetProfile, cluster.data,
	)
	if err != nil || !handled || len(offsetTargets) != 1 {
		t.Fatalf("INSERT SELECT LIMIT 1 OFFSET 1 with cap=1: handled=%v targets=%d err=%v", handled, len(offsetTargets), err)
	}
	if affected, err := cluster.applyTargets(offsetTargets); err != nil || affected != 1 {
		t.Fatalf("apply INSERT SELECT LIMIT 1 OFFSET 1: affected=%d err=%v", affected, err)
	}
}
